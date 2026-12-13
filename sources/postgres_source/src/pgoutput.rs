// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use iggy_connector_sdk::{Error, ProducedMessage};
use pges_replication::pgoutput::{KeyColumn, Message, OldRow, Relation, RelationId, Tuple, Value};
use serde::ser::{Error as _, SerializeMap};
use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use sqlx::PgConnection;
use sqlx::postgres::types::Oid;
use uuid::Uuid;

use super::PostgresSource;

impl PostgresSource {
    pub(super) async fn peek_pgoutput(
        &self,
        connection: &mut PgConnection,
        batch_size: i32,
        identity: Uuid,
        watermark: &str,
    ) -> Result<(Vec<ProducedMessage>, Option<String>, bool), sqlx::Error> {
        let publication = self
            .publication()
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        let mut raw_json_types = HashSet::from([Oid(114), Oid(3802)]);
        raw_json_types.extend(
            self.vector_types
                .iter()
                .filter_map(|(oid, name)| (name != "sparsevec").then_some(*oid)),
        );
        let mut decoder = Decoder {
            source: self,
            identity,
            raw_json_types,
            relations: HashMap::new(),
            transaction: None,
            last_commit: None,
            messages: Vec::new(),
        };
        let mut frames = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT data FROM pg_logical_slot_peek_binary_changes($1, $4::text::pg_lsn, $2, \
             'proto_version', '1', 'publication_names', quote_ident($3))",
        )
        .bind(self.replication_slot())
        .bind(batch_size)
        .bind(publication)
        .bind(watermark)
        .fetch(connection);
        let mut count = 0usize;
        while let Some(bytes) = frames.try_next().await? {
            let message = Message::decode(bytes.into())
                .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
            decoder
                .accept(message)
                .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
            count += 1;
        }
        if decoder.transaction.is_some() {
            return Err(sqlx::Error::Protocol(
                "Incomplete pgoutput transaction".into(),
            ));
        }
        Ok((
            decoder.messages,
            decoder.last_commit,
            count >= batch_size.cast_unsigned() as usize,
        ))
    }
}

struct Decoder<'a> {
    source: &'a PostgresSource,
    identity: Uuid,
    raw_json_types: HashSet<Oid>,
    relations: HashMap<RelationId, Option<Relation>>,
    transaction: Option<Transaction>,
    last_commit: Option<String>,
    messages: Vec<ProducedMessage>,
}

struct Transaction {
    id: u32,
    commit_lsn: String,
    namespace: Uuid,
    timestamp: DateTime<Utc>,
    next_index: u64,
}

#[derive(Serialize)]
struct Event<'a> {
    table_name: &'a str,
    schema_name: &'a str,
    operation_type: &'static str,
    timestamp: DateTime<Utc>,
    transaction_id: u32,
    commit_lsn: &'a str,
    transaction_event_index: u64,
    data: Row<'a>,
    old_data: Option<Row<'a>>,
}

struct Row<'a> {
    relation: &'a Relation,
    tuple: Option<(&'a Tuple, bool)>,
    raw_json_types: &'a HashSet<Oid>,
}

impl Decoder<'_> {
    fn accept(&mut self, message: Message) -> Result<(), Error> {
        match message {
            Message::Begin(begin) if self.transaction.is_none() => {
                self.transaction = Some(Transaction {
                    id: begin.xid().get(),
                    commit_lsn: begin.final_lsn().to_string(),
                    namespace: Uuid::new_v5(&self.identity, &begin.final_lsn().get().to_be_bytes()),
                    timestamp: begin.commit_time().into(),
                    next_index: 0,
                });
            }
            Message::Commit(commit) => {
                let transaction = self.transaction.take().ok_or(Error::InvalidState)?;
                if transaction.commit_lsn != commit.commit_lsn().to_string() {
                    return Err(Error::InvalidRecordValue(
                        "pgoutput commit LSN differs from BEGIN".into(),
                    ));
                }
                self.last_commit = Some(commit.end_lsn().to_string());
            }
            Message::Relation(relation) => {
                let tables = &self.source.config.tables;
                let included = tables.is_empty()
                    || tables.iter().any(|table| match table.split_once('.') {
                        Some((schema, name)) => {
                            schema == relation.namespace() && name == relation.name()
                        }
                        None => table == relation.name(),
                    });
                let _: Option<_> = self
                    .relations
                    .insert(relation.id(), included.then_some(relation));
            }
            Message::Insert(insert) => self.emit(
                insert.relation(),
                "INSERT",
                Some((insert.new_row(), false)),
                None,
            )?,
            Message::Update(update) => self.emit(
                update.relation(),
                "UPDATE",
                Some((update.new_row(), false)),
                update.old_row().map(identity_tuple).transpose()?,
            )?,
            Message::Delete(delete) => self.emit(
                delete.relation(),
                "DELETE",
                Some(identity_tuple(delete.old_row())?),
                None,
            )?,
            Message::Truncate(truncate) => {
                for relation in truncate.relations() {
                    self.emit(*relation, "TRUNCATE", None, None)?;
                }
            }
            Message::Type(ty) => {
                if matches!(ty.namespace(), "" | "pg_catalog")
                    && matches!(ty.name(), "json" | "jsonb")
                {
                    let _: bool = self.raw_json_types.insert(Oid(ty.id().get()));
                }
            }
            Message::Origin(_) => {}
            Message::Begin(_) | Message::Logical(_) | _ => {
                return Err(Error::InvalidRecordValue(
                    "Unexpected pgoutput protocol v1 message".into(),
                ));
            }
        }
        Ok(())
    }

    fn emit(
        &mut self,
        relation_id: RelationId,
        operation: &'static str,
        data: Option<(&Tuple, bool)>,
        old: Option<(&Tuple, bool)>,
    ) -> Result<(), Error> {
        let transaction = self.transaction.as_mut().ok_or(Error::InvalidState)?;
        let index = transaction.next_index;
        transaction.next_index += 1;
        let relation = self.relations.get(&relation_id).ok_or_else(|| {
            Error::InvalidRecordValue(format!("Missing pgoutput relation {relation_id}"))
        })?;
        let Some(relation) = relation else {
            return Ok(());
        };
        let included = self
            .source
            .config
            .capture_operations
            .as_ref()
            .map_or(operation != "TRUNCATE", |ops| {
                ops.iter().any(|op| op == operation)
            });
        if !included {
            if operation == "TRUNCATE" {
                tracing::error!(
                    connector_id = self.source.id,
                    schema = relation.namespace(),
                    table = relation.name(),
                    "Dropped TRUNCATE excluded by capture_operations"
                );
            }
            return Ok(());
        }
        let event = Event {
            schema_name: relation.namespace(),
            table_name: relation.name(),
            operation_type: operation,
            timestamp: transaction.timestamp,
            transaction_id: transaction.id,
            commit_lsn: &transaction.commit_lsn,
            transaction_event_index: index,
            data: Row {
                relation,
                tuple: data,
                raw_json_types: &self.raw_json_types,
            },
            old_data: old.map(|tuple| Row {
                relation,
                tuple: Some(tuple),
                raw_json_types: &self.raw_json_types,
            }),
        };
        let payload =
            serde_json::to_vec(&event).map_err(|error| Error::Serialization(error.to_string()))?;
        let micros = u64::try_from(transaction.timestamp.timestamp_micros()).map_err(|_| {
            Error::InvalidRecordValue("Unsupported pre-epoch commit timestamp".into())
        })?;
        self.messages.push(ProducedMessage {
            id: Some(Uuid::new_v5(&transaction.namespace, &index.to_be_bytes()).as_u128()),
            headers: None,
            checksum: None,
            timestamp: Some(micros),
            origin_timestamp: Some(micros),
            payload,
        });
        Ok(())
    }
}

fn identity_tuple(old: &OldRow) -> Result<(&Tuple, bool), Error> {
    match old {
        OldRow::Key(key) => Ok((key, true)),
        OldRow::Full(row) => Ok((row, false)),
        _ => Err(Error::InvalidRecordValue(
            "Unknown pgoutput replica identity".into(),
        )),
    }
}

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_map(None)?;
        let Some((tuple, keys_only)) = self.tuple else {
            return fields.end();
        };
        if tuple.len() != self.relation.columns().len() {
            return Err(S::Error::custom(
                "pgoutput tuple width differs from relation metadata",
            ));
        }
        for (column, field) in self.relation.columns().iter().zip(tuple) {
            if keys_only && column.key() != KeyColumn::Key {
                continue;
            }
            let name = column.name();
            match field {
                Value::UnchangedToast => {}
                Value::Null => fields.serialize_entry(name, &())?,
                Value::Text(bytes) => {
                    let text = std::str::from_utf8(bytes).map_err(S::Error::custom)?;
                    let oid = column.type_id().get();
                    match oid {
                        16 => {
                            let value = match text {
                                "t" => true,
                                "f" => false,
                                _ => return Err(S::Error::custom("Invalid pgoutput boolean")),
                            };
                            fields.serialize_entry(name, &value)?;
                        }
                        20 | 21 | 23 | 26 => fields.serialize_entry(
                            name,
                            &text.parse::<i64>().map_err(S::Error::custom)?,
                        )?,
                        700 | 701 => {
                            let value = text.parse::<f64>().map_err(S::Error::custom)?;
                            if value.is_finite() {
                                fields.serialize_entry(name, &value)?;
                            } else {
                                fields.serialize_entry(name, text)?;
                            }
                        }
                        _ if self.raw_json_types.contains(&Oid(oid)) => {
                            let raw: &RawValue =
                                serde_json::from_str(text).map_err(S::Error::custom)?;
                            fields.serialize_entry(name, raw)?;
                        }
                        _ => fields.serialize_entry(name, text)?,
                    }
                }
                Value::Binary(_) | _ => {
                    return Err(S::Error::custom(
                        "Unexpected binary pgoutput column in text mode",
                    ));
                }
            }
        }
        fields.end()
    }
}
