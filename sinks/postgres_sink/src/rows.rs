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

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Payload, TopicMetadata};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;
use sqlx::{Connection, Executor, PgConnection, Pool, Postgres, SqlSafeStr};

use crate::{
    PostgresSink, PostgresSinkConfig, WriteMode, execute_write, finish_write, quote_identifier,
};

type Fields<'a> = BTreeMap<String, &'a RawValue>;

#[derive(Debug)]
pub struct RowWriter {
    insert: Arc<str>,
    cdc: Option<CdcWriter>,
    json_columns: HashSet<String>,
}

#[derive(sqlx::FromRow)]
struct ColumnDefinition {
    name: String,
    declaration: String,
    domain: bool,
    raw_json: bool,
    always_identity: bool,
}

struct RowDocument<'a> {
    fields: &'a Fields<'a>,
    json_columns: &'a HashSet<String>,
}

impl Serialize for RowDocument<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.fields.len()))?;
        for (name, value) in self.fields {
            if self.json_columns.contains(name) && value.get() != "null" {
                map.serialize_entry(name, value.get())?;
            } else {
                map.serialize_entry(name, value)?;
            }
        }
        map.end()
    }
}

#[derive(Debug)]
struct CdcWriter {
    insert: Arc<str>,
    target: String,
    repeated_keys: Arc<str>,
    update: Arc<str>,
    delete: Arc<str>,
    reserve: Arc<str>,
    checkpoint: Arc<str>,
}

#[derive(Debug, Deserialize)]
struct Change<'a> {
    schema_name: Option<String>,
    table_name: String,
    operation_type: Operation,
    #[serde(borrow)]
    data: Fields<'a>,
    old_data: Option<Fields<'a>>,
    commit_lsn: Option<String>,
    transaction_event_index: Option<i64>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
enum Operation {
    Select,
    Insert,
    Update,
    Delete,
}

struct CdcRow {
    offset: i64,
    action: Operation,
    data: String,
    key: String,
    position: WalPosition,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WalPosition {
    lsn: u64,
    index: i64,
}

impl WalPosition {
    fn from_parts(lsn: Option<&str>, index: Option<i64>) -> Result<Option<Self>, Error> {
        match (lsn, index) {
            (None, None) => Ok(None),
            (Some(lsn), Some(index)) if index >= 0 => {
                let position = lsn
                    .split_once('/')
                    .and_then(|(high, low)| {
                        Some(
                            (u64::from(u32::from_str_radix(high, 16).ok()?) << 32)
                                | u64::from(u32::from_str_radix(low, 16).ok()?),
                        )
                    })
                    .ok_or_else(|| {
                        Error::InvalidRecordValue(
                            "invalid commit_lsn in PostgreSQL CDC position".into(),
                        )
                    })?;
                Ok(Some(Self {
                    lsn: position,
                    index,
                }))
            }
            _ => Err(Error::InvalidRecordValue(
                "CDC commit_lsn and transaction_event_index must occur together".into(),
            )),
        }
    }

    fn lsn_text(self) -> String {
        format!("{:X}/{:X}", self.lsn >> 32, self.lsn & u64::from(u32::MAX))
    }
}

impl RowWriter {
    pub(crate) fn validate_config(config: &PostgresSinkConfig) -> Result<(), Error> {
        let keys = &config.key_columns;
        let mode = config.write_mode;
        if mode != WriteMode::Insert && keys.is_empty() {
            return Err(Error::InvalidConfigValue(
                "configure key_columns for ignore, upsert or cdc writes to an application table"
                    .into(),
            ));
        }
        if keys.iter().any(|key| !config.columns.contains(key)) {
            return Err(Error::InvalidConfigValue(
                "each key column must appear in columns".into(),
            ));
        }
        if mode == WriteMode::Insert && !keys.is_empty() {
            return Err(Error::InvalidConfigValue(
                "key_columns applies to ignore, upsert and cdc writes".into(),
            ));
        }
        let _: Vec<String> = quoted(&config.columns)?;
        let _: Vec<String> = quoted(keys)?;
        if mode == WriteMode::Cdc {
            let ledger_name = config
                .checkpoint_table
                .as_deref()
                .ok_or_else(|| Error::InvalidConfigValue("cdc requires checkpoint_table".into()))?;
            if ledger_name == config.target_table {
                return Err(Error::InvalidConfigValue(
                    "checkpoint_table and target_table must be distinct".into(),
                ));
            }
            let _: String = config.table(ledger_name)?;
        }
        Ok(())
    }

    pub(crate) async fn open(
        config: &PostgresSinkConfig,
        table: &str,
        pool: &Pool<Postgres>,
    ) -> Result<Self, Error> {
        let keys = &config.key_columns;
        let mode = config.write_mode;
        let columns = quoted(&config.columns)?;
        let key_names = quoted(keys)?;
        let column_types = record_definitions(pool, table, &config.columns).await?;
        let definitions: Vec<_> = column_types
            .iter()
            .map(|column| column.declaration.as_str())
            .collect();
        let row_definition = definitions.join(", ");
        if !keys.is_empty() {
            validate_unique_index(pool, table, keys, mode != WriteMode::Ignore).await?;
        }
        let conflict = conflict_clause(config, &columns, &key_names);
        let selected = columns
            .iter()
            .zip(&column_types)
            .map(|(name, column)| {
                if column.raw_json {
                    format!("r.{name}::json")
                } else {
                    format!("r.{name}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");

        let input = input_for(&row_definition);
        let select = if mode == WriteMode::Upsert {
            let typed_keys = typed_keys(&key_names);
            format!(
                "SELECT DISTINCT ON ({typed_keys}) {selected} {input} ORDER BY {typed_keys}, input.ord DESC"
            )
        } else {
            format!("SELECT {selected} {input} ORDER BY input.ord")
        };
        let insert: Arc<str> = format!(
            "INSERT INTO {table} ({}) {select}{conflict}",
            columns.join(", ")
        )
        .into();
        let cdc = if mode == WriteMode::Cdc {
            Some(
                CdcWriter::open(
                    config,
                    pool,
                    table,
                    &columns,
                    &key_names,
                    &column_types,
                    insert.clone(),
                )
                .await?,
            )
        } else {
            None
        };
        let json_columns = column_types
            .into_iter()
            .filter(|column| column.raw_json)
            .map(|column| column.name)
            .collect();
        let writer = Self {
            insert,
            cdc,
            json_columns,
        };
        writer.validate(pool).await?;
        Ok(writer)
    }

    async fn validate(&self, pool: &Pool<Postgres>) -> Result<(), Error> {
        let mut statements = vec![self.insert.clone()];
        if let Some(cdc) = &self.cdc {
            statements.extend([
                cdc.repeated_keys.clone(),
                cdc.update.clone(),
                cdc.delete.clone(),
                cdc.reserve.clone(),
                cdc.checkpoint.clone(),
            ]);
        }
        let mut connection = pool
            .acquire()
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
        for sql in statements {
            let _: sqlx::postgres::PgStatement = connection
                .prepare(sqlx::AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|error| {
                    Error::InitError(format!("Invalid PostgreSQL destination schema: {error}"))
                })?;
        }
        Ok(())
    }

    pub(crate) async fn write(
        &self,
        sink: &PostgresSink,
        pool: &Pool<Postgres>,
        topic: &TopicMetadata,
        metadata: &MessagesMetadata,
        messages: &mut [ConsumedMessage],
    ) -> Result<(), Error> {
        if let Some(cdc) = &self.cdc {
            let changes = self.changes(&sink.config, messages)?;
            return sink
                .write_with_retry(|| async {
                    let mut connection = pool.acquire().await?;
                    let result = cdc
                        .apply(&mut connection, topic, metadata.partition_id, &changes)
                        .await;
                    finish_write(connection, result)
                })
                .await;
        }
        let mut rows = Vec::with_capacity(messages.len());
        for message in messages {
            let bytes = take_bytes(message)?;
            let mut fields: Fields = serde_json::from_slice(&bytes).map_err(|error| {
                Error::InvalidRecordValue(format!(
                    "expected a JSON object at offset {}: {error}",
                    message.offset
                ))
            })?;
            check_keys(&fields, &sink.config.key_columns, message.offset)?;
            fields.retain(|name, _| sink.config.columns.contains(name));
            rows.push(self.encode_row(&fields)?);
        }
        sink.write_with_retry(|| async {
            let query = sqlx::query(sqlx::AssertSqlSafe(self.insert.clone())).bind(&rows);
            execute_write(query, pool).await
        })
        .await
    }

    fn encode_row(&self, fields: &Fields) -> Result<String, Error> {
        let document = RowDocument {
            fields,
            json_columns: &self.json_columns,
        };
        serde_json::to_string(&document).map_err(|_| Error::InvalidJsonPayload)
    }

    fn changes(
        &self,
        config: &PostgresSinkConfig,
        messages: &mut [ConsumedMessage],
    ) -> Result<Vec<CdcRow>, Error> {
        let source = config.source_table.as_ref().unwrap_or(&config.target_table);
        let mut changes = Vec::with_capacity(messages.len());
        for message in messages {
            let bytes = take_bytes(message)?;
            let mut change: Change = serde_json::from_slice(&bytes).map_err(|error| {
                Error::InvalidRecordValue(format!(
                    "invalid CDC envelope at offset {}: {error}",
                    message.offset
                ))
            })?;
            if change.table_name != *source
                || config
                    .source_schema
                    .as_ref()
                    .is_some_and(|schema| Some(schema) != change.schema_name.as_ref())
            {
                return Err(Error::InvalidRecordValue(format!(
                    "unexpected CDC source {:?}.{} at offset {}, expected {:?}.{source} (configure source_schema separately)",
                    change.schema_name, change.table_name, message.offset, config.source_schema
                )));
            }
            let offset = i64::try_from(message.offset)
                .map_err(|_| Error::InvalidRecordValue("CDC offset exceeds BIGINT".into()))?;
            let key = if change.operation_type == Operation::Update {
                change.old_data.as_ref().unwrap_or(&change.data)
            } else {
                &change.data
            };
            check_keys(key, &config.key_columns, message.offset)?;
            let key = config
                .key_columns
                .iter()
                .map(|name| (name, key[name]))
                .collect::<BTreeMap<_, _>>();
            let key = serde_json::to_string(&key).map_err(|_| Error::InvalidJsonPayload)?;
            let data = if change.operation_type == Operation::Delete {
                String::new()
            } else {
                change.data.retain(|name, _| config.columns.contains(name));
                self.encode_row(&change.data)?
            };
            changes.push(CdcRow {
                offset,
                action: change.operation_type,
                data,
                key,
                position: WalPosition::from_parts(
                    change.commit_lsn.as_deref(),
                    change.transaction_event_index,
                ).map_err(|error| Error::InvalidRecordValue(format!("CDC offset {offset}: {error}")))?.ok_or_else(|| Error::InvalidRecordValue(format!("CDC offset {offset} requires a pgoutput commit_lsn and transaction_event_index")))?,
            });
        }
        Ok(changes)
    }
}

impl CdcWriter {
    async fn open(
        config: &PostgresSinkConfig,
        pool: &Pool<Postgres>,
        table: &str,
        columns: &[String],
        key_names: &[String],
        column_types: &[ColumnDefinition],
        insert: Arc<str>,
    ) -> Result<Self, Error> {
        let keys = &config.key_columns;
        let typed_keys = typed_keys(key_names);
        let ledger = config.table(
            config
                .checkpoint_table
                .as_deref()
                .ok_or(Error::InvalidConfig)?,
        )?;
        validate_unique_index(
            pool,
            &ledger,
            &["stream", "topic", "partition_id", "target_table"],
            true,
        )
        .await?;
        let key_definition = column_types
            .iter()
            .zip(&config.columns)
            .filter(|(_, name)| keys.contains(name))
            .map(|(column, _)| column.declaration.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let key_input = input_for(&key_definition);
        let matches_key = key_names
            .iter()
            .map(|key| format!("__iggy_dest.{key} = prior.{key}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let update = update_statement(table, columns, column_types, &key_definition, &matches_key);
        let target = sqlx::query_scalar(
                "SELECT pg_catalog.format('%I.%I', ns.nspname, rel.relname)
                 FROM pg_catalog.pg_class rel JOIN pg_catalog.pg_namespace ns ON ns.oid = rel.relnamespace
                 WHERE rel.oid = pg_catalog.to_regclass($1)",
            ).bind(table).fetch_one(pool).await.map_err(|error| Error::InitError(error.to_string()))?;
        Ok(Self {
                insert,
                target,
                repeated_keys: format!(
                    "SELECT ord, previous FROM (SELECT input.ord, lag(input.ord) OVER (PARTITION BY {typed_keys} ORDER BY input.ord) AS previous {key_input}) AS keys WHERE previous IS NOT NULL ORDER BY ord"
                ).into(),
                update: update.into(),
                delete: format!(
                    "DELETE FROM {table} AS __iggy_dest USING unnest($1::text[]) AS input(doc) CROSS JOIN LATERAL jsonb_to_record(input.doc::jsonb) AS prior({key_definition}) WHERE {matches_key}"
                ).into(),
                reserve: format!(
                    "WITH existing AS (
                       SELECT last_offset, last_commit_lsn::text, last_event_index FROM {ledger}
                       WHERE stream = $1 AND topic = $2 AND partition_id = $3 AND target_table = $4 FOR UPDATE
                     ), inserted AS (
                       INSERT INTO {ledger} (stream, topic, partition_id, target_table, last_offset)
                       SELECT $1, $2, $3, $4, -1 WHERE NOT EXISTS (SELECT FROM existing)
                       ON CONFLICT (stream, topic, partition_id, target_table) DO NOTHING
                       RETURNING last_offset, last_commit_lsn::text, last_event_index
                     ) SELECT * FROM existing UNION ALL SELECT * FROM inserted"
                ).into(),
                checkpoint: format!(
                    "UPDATE {ledger} SET last_offset = $4, last_commit_lsn = $5::text::pg_lsn, last_event_index = $6 WHERE stream = $1 AND topic = $2 AND partition_id = $3 AND target_table = $7"
                ).into(),
            })
    }

    async fn apply(
        &self,
        connection: &mut PgConnection,
        topic: &TopicMetadata,
        partition: u32,
        changes: &[CdcRow],
    ) -> Result<(), sqlx::Error> {
        let mut tx = connection.begin().await?;
        let _: sqlx::postgres::PgQueryResult = sqlx::raw_sql(
            "SET LOCAL lock_timeout = '5s'; SET LOCAL idle_in_transaction_session_timeout = '30s'",
        )
        .execute(&mut *tx)
        .await?;
        let partition = i64::from(partition);
        let reserve = || {
            sqlx::query_as(sqlx::AssertSqlSafe(self.reserve.clone()))
                .bind(&topic.stream)
                .bind(&topic.topic)
                .bind(partition)
                .bind(&self.target)
        };
        let (last, lsn, index): (i64, Option<String>, Option<i64>) =
            match reserve().fetch_optional(&mut *tx).await? {
                Some(checkpoint) => checkpoint,
                None => reserve().fetch_one(&mut *tx).await?,
            };
        let mut applied = WalPosition::from_parts(lsn.as_deref(), index)
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        if last >= 0 && applied.is_none() {
            return Err(sqlx::Error::Protocol(format!(
                "CDC checkpoint for {} at offset {last} has no WAL position",
                self.target
            )));
        }
        let mut fresh = Vec::with_capacity(changes.len());
        let mut previous_offset = last;
        let mut skipped = None;
        for change in changes {
            if change.offset > previous_offset.saturating_add(1) {
                tracing::warn!(
                    target_table = self.target,
                    previous_offset,
                    offset = change.offset,
                    "Gap in PostgreSQL CDC offsets"
                );
            }
            previous_offset = change.offset;
            if applied.is_some_and(|prior| prior >= change.position) {
                let range = skipped.get_or_insert((change.offset, change.offset));
                range.1 = change.offset;
                continue;
            }
            applied = Some(change.position);
            fresh.push(change);
        }
        if let Some((first_offset, last_offset)) = skipped {
            tracing::warn!(
                target_table = self.target,
                first_offset,
                last_offset,
                "Skipped previously applied PostgreSQL WAL positions"
            );
        }
        self.apply_runs(&mut tx, &fresh).await?;
        if let Some(change) = changes
            .last()
            .filter(|change| !fresh.is_empty() || change.offset > last)
        {
            let _: sqlx::postgres::PgQueryResult =
                sqlx::query(sqlx::AssertSqlSafe(self.checkpoint.clone()))
                    .bind(&topic.stream)
                    .bind(&topic.topic)
                    .bind(partition)
                    .bind(change.offset)
                    .bind(applied.map(WalPosition::lsn_text))
                    .bind(applied.map(|position| position.index))
                    .bind(&self.target)
                    .execute(&mut *tx)
                    .await?;
        }
        tx.commit().await
    }

    async fn apply_runs(
        &self,
        connection: &mut PgConnection,
        fresh: &[&CdcRow],
    ) -> Result<(), sqlx::Error> {
        for run in fresh.chunk_by(|a, b| a.action == b.action) {
            match run[0].action {
                Operation::Select | Operation::Insert => self.insert_run(connection, run).await?,
                Operation::Delete => {
                    let keys: Vec<_> = run.iter().map(|change| change.key.as_str()).collect();
                    let _: sqlx::postgres::PgQueryResult =
                        sqlx::query(sqlx::AssertSqlSafe(self.delete.clone()))
                            .bind(keys)
                            .execute(&mut *connection)
                            .await?;
                }
                Operation::Update => {
                    for change in run {
                        let result = sqlx::query(sqlx::AssertSqlSafe(self.update.clone()))
                            .bind(&change.data)
                            .bind(&change.key)
                            .execute(&mut *connection)
                            .await?;
                        if result.rows_affected() != 1 {
                            return Err(sqlx::Error::Protocol(format!(
                                "CDC UPDATE at offset {} requires one matching destination row. Seed the destination before applying changes.",
                                change.offset
                            )));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn insert_run(
        &self,
        connection: &mut PgConnection,
        changes: &[&CdcRow],
    ) -> Result<(), sqlx::Error> {
        let rows: Vec<_> = changes.iter().map(|change| change.data.as_str()).collect();
        // PostgreSQL forbids an upsert from modifying a row twice in one statement.
        // Compare keys after PostgreSQL type conversion, which can equate distinct JSON values.
        let repeated: Vec<(i64, i64)> = if rows.len() > 1 {
            sqlx::query_as(sqlx::AssertSqlSafe(self.repeated_keys.clone()))
                .bind(
                    changes
                        .iter()
                        .map(|change| change.key.as_str())
                        .collect::<Vec<_>>(),
                )
                .fetch_all(&mut *connection)
                .await?
        } else {
            Vec::new()
        };
        let mut start = 0;
        for (ordinal, previous) in repeated {
            if usize::try_from(previous)
                .map_err(|error| sqlx::Error::Protocol(error.to_string()))?
                <= start
            {
                continue;
            }
            let end = usize::try_from(ordinal)
                .map_err(|error| sqlx::Error::Protocol(error.to_string()))?
                - 1;
            let _: sqlx::postgres::PgQueryResult =
                sqlx::query(sqlx::AssertSqlSafe(self.insert.clone()))
                    .bind(&rows[start..end])
                    .execute(&mut *connection)
                    .await?;
            start = end;
        }
        let _: sqlx::postgres::PgQueryResult =
            sqlx::query(sqlx::AssertSqlSafe(self.insert.clone()))
                .bind(&rows[start..])
                .execute(&mut *connection)
                .await?;
        Ok(())
    }
}

fn typed_keys(key_names: &[String]) -> String {
    key_names
        .iter()
        .map(|name| format!("r.{name}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn input_for(fields: &str) -> String {
    format!(
        "FROM unnest($1::text[]) WITH ORDINALITY AS input(doc, ord) CROSS JOIN LATERAL jsonb_to_record(input.doc::jsonb) AS r({fields})"
    )
}

fn conflict_clause(
    config: &PostgresSinkConfig,
    columns: &[String],
    key_names: &[String],
) -> String {
    let keys = &config.key_columns;
    let mode = config.write_mode;
    if keys.is_empty() {
        String::new()
    } else {
        let updates = config
            .columns
            .iter()
            .zip(columns)
            .filter(|(name, _)| !keys.contains(name))
            .map(|(_, column)| format!("{column} = EXCLUDED.{column}"))
            .collect::<Vec<_>>()
            .join(", ");
        let action = if mode == WriteMode::Ignore || updates.is_empty() {
            "NOTHING".into()
        } else {
            format!("UPDATE SET {updates}")
        };
        format!(" ON CONFLICT ({}) DO {action}", key_names.join(", "))
    }
}

fn update_statement(
    table: &str,
    columns: &[String],
    column_types: &[ColumnDefinition],
    key_definition: &str,
    matches_key: &str,
) -> String {
    let mut ordinary = Vec::new();
    let mut assignments = Vec::with_capacity(columns.len());
    for (column, field) in columns.iter().zip(column_types) {
        let literal = field.name.replace('\'', "''").replace('\\', "\\\\");
        let definition = &field.declaration;
        let value = if field.domain && !field.raw_json {
            format!("(SELECT d.{column} FROM jsonb_to_record(patch.doc) AS d({definition}))")
        } else {
            ordinary.push(definition.as_str());
            if field.raw_json {
                format!("patched.{column}::json")
            } else {
                format!("patched.{column}")
            }
        };
        assignments.push(format!("{column} = CASE WHEN patch.doc ? E'{literal}' THEN {value} ELSE __iggy_dest.{column} END"));
    }
    let patch_row = if ordinary.is_empty() {
        String::new()
    } else {
        format!(
            " CROSS JOIN LATERAL jsonb_to_record(patch.doc) AS patched({})",
            ordinary.join(", ")
        )
    };
    format!(
        "UPDATE {table} AS __iggy_dest SET {} FROM (SELECT $1::text::jsonb AS doc) AS patch{patch_row}, jsonb_to_record($2::text::jsonb) AS prior({key_definition}) WHERE {matches_key}",
        assignments.join(", ")
    )
}

async fn validate_unique_index(
    pool: &Pool<Postgres>,
    table: &str,
    keys: &[impl AsRef<str> + Sync],
    compare_keys: bool,
) -> Result<(), Error> {
    let keys: Vec<_> = keys.iter().map(AsRef::as_ref).collect();
    let columns = keys
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Result<Vec<_>, _>>()?;
    let explain = format!(
        "EXPLAIN (FORMAT JSON) INSERT INTO {table} ({}) VALUES (DEFAULT) ON CONFLICT ({}) DO NOTHING",
        columns[0],
        columns.join(", ")
    );
    let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(explain))
        .fetch_one(pool)
        .await
        .map_err(|error| {
            Error::InitError(format!(
                "Invalid unique index on {} for {table}: {error}",
                keys.join(", ")
            ))
        })?;
    let valid: bool = sqlx::query_scalar(
        "WITH RECURSIVE key_types(attnum, coll_id, type_id) AS (
            SELECT attnum, attcollation, atttypid FROM pg_catalog.pg_attribute
            WHERE attrelid = pg_catalog.to_regclass($1) AND attnum > 0 AND NOT attisdropped
            UNION ALL
            SELECT k.attnum, k.coll_id, t.typbasetype FROM key_types k
            JOIN pg_catalog.pg_type t ON t.oid = k.type_id WHERE t.typtype = 'd'
         ), key_classes AS (
            SELECT k.attnum, k.coll_id, (
                SELECT CASE WHEN count(*) = 1 THEN min(c.oid) END
                FROM pg_catalog.pg_opclass c
                JOIN pg_catalog.pg_type input ON input.oid = c.opcintype
                JOIN pg_catalog.pg_am am ON am.oid = c.opcmethod AND am.amname = 'btree'
                WHERE c.opcdefault AND (
                    input.oid = t.oid OR EXISTS (
                        SELECT FROM pg_catalog.pg_cast WHERE castsource = t.oid AND casttarget = input.oid
                        AND castmethod = 'b' AND castcontext = 'i'
                    ) OR input.oid = CASE
                        WHEN t.typelem <> 0 AND t.typlen = -1 THEN 'anyarray'::regtype
                        WHEN t.typtype = 'e' THEN 'anyenum'::regtype
                        WHEN t.typtype = 'r' THEN 'anyrange'::regtype
                        WHEN t.typtype = 'm' THEN pg_catalog.to_regtype('pg_catalog.anymultirange')
                        WHEN t.typtype = 'c' THEN 'record'::regtype END
                )
                GROUP BY CASE WHEN input.oid = t.oid THEN 0
                    WHEN input.typcategory = t.typcategory AND input.typispreferred THEN 1 ELSE 2 END
                ORDER BY CASE WHEN input.oid = t.oid THEN 0
                    WHEN input.typcategory = t.typcategory AND input.typispreferred THEN 1 ELSE 2 END
                LIMIT 1
            ) AS default_class
            FROM key_types k JOIN pg_catalog.pg_type t ON t.oid = k.type_id WHERE t.typtype <> 'd'
         ), arbiters AS (
            SELECT i.* FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
            WHERE i.indrelid = pg_catalog.to_regclass($1)
              AND idx.relname::text IN (SELECT pg_catalog.jsonb_array_elements_text($2::jsonb->0->'Plan'->'Conflict Arbiter Indexes'))
         )
         SELECT coalesce(bool_and(i.indimmediate AND (NOT $3 OR NOT EXISTS (
            SELECT FROM unnest(i.indkey, i.indclass, i.indcollation) WITH ORDINALITY AS k(num, class, coll_id, ord)
            WHERE k.ord <= i.indnkeyatts AND NOT EXISTS (
                SELECT FROM key_classes expected
                JOIN pg_catalog.pg_opclass normal ON normal.oid = expected.default_class
                JOIN pg_catalog.pg_opclass actual ON actual.oid = k.class AND actual.opcmethod = normal.opcmethod
                JOIN pg_catalog.pg_amop eq ON eq.amopfamily = normal.opcfamily AND eq.amopstrategy = 3
                    AND eq.amoplefttype = normal.opcintype AND eq.amoprighttype = normal.opcintype
                JOIN pg_catalog.pg_amop idx ON idx.amopfamily = actual.opcfamily AND idx.amopstrategy = 3
                    AND idx.amoplefttype = actual.opcintype AND idx.amoprighttype = actual.opcintype
                    AND idx.amopopr = eq.amopopr
                WHERE expected.attnum = k.num AND expected.coll_id = k.coll_id
            )
         ))), false) FROM arbiters i",
    )
    .bind(table)
    .bind(plan)
    .bind(compare_keys)
    .fetch_one(pool)
    .await
    .map_err(|error| Error::InitError(error.to_string()))?;
    if !valid {
        return Err(Error::InitError(format!(
            "Table {table} requires an immediate, unconditional unique index on {}. All matching indexes must use the columns' collation and equality",
            keys.join(", ")
        )));
    }
    Ok(())
}

async fn record_definitions(
    pool: &Pool<Postgres>,
    table: &str,
    columns: &[String],
) -> Result<Vec<ColumnDefinition>, Error> {
    let definitions: Vec<ColumnDefinition> = sqlx::query_as(
        "WITH RECURSIVE json_types(oid) AS (
             VALUES ('pg_catalog.json'::regtype::oid)
             UNION ALL SELECT t.oid FROM pg_catalog.pg_type t
             JOIN json_types parent ON t.typbasetype = parent.oid
         )
         SELECT wanted.name, CASE WHEN j.oid IS NOT NULL THEN pg_catalog.format('%I text', attr.attname)
             ELSE pg_catalog.format('%I %s%s', attr.attname,
                    pg_catalog.format_type(attr.atttypid, attr.atttypmod),
                    CASE WHEN attr.attcollation <> typ.typcollation
                         THEN pg_catalog.format(' COLLATE %I.%I', ns.nspname, coll.collname)
                         ELSE '' END) END AS declaration, typ.typtype = 'd' AS domain,
                j.oid IS NOT NULL AS raw_json, attr.attidentity = 'a' AS always_identity
         FROM pg_catalog.unnest($2::text[]) WITH ORDINALITY AS wanted(name, position)
         JOIN pg_catalog.pg_attribute attr ON attr.attrelid = pg_catalog.to_regclass($1)
             AND attr.attname = wanted.name AND attr.attnum > 0 AND NOT attr.attisdropped
         JOIN pg_catalog.pg_type typ ON typ.oid = attr.atttypid
         LEFT JOIN json_types j ON j.oid = typ.oid
         LEFT JOIN pg_catalog.pg_collation coll ON coll.oid = attr.attcollation
         LEFT JOIN pg_catalog.pg_namespace ns ON ns.oid = coll.collnamespace
         ORDER BY wanted.position",
    )
    .bind(table)
    .bind(columns)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        Error::InitError(format!("Failed to read destination column types: {error}"))
    })?;
    if definitions.len() != columns.len() {
        let exists: bool = sqlx::query_scalar("SELECT pg_catalog.to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(pool)
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
        if !exists {
            return Err(Error::InitError(format!(
                "Destination table {table} does not exist. Set target_schema separately from target_table"
            )));
        }
        let missing: Vec<_> = columns
            .iter()
            .filter(|name| !definitions.iter().any(|found| found.name == **name))
            .map(String::as_str)
            .collect();
        return Err(Error::InitError(format!(
            "Missing columns on {table}: {}",
            missing.join(", ")
        )));
    }
    if let Some(column) = definitions.iter().find(|column| column.always_identity) {
        return Err(Error::InitError(format!(
            "Destination column {table}.{} uses GENERATED ALWAYS AS IDENTITY. Use GENERATED BY DEFAULT AS IDENTITY to write source values, or omit the column to generate destination values",
            quote_identifier(&column.name)?
        )));
    }
    Ok(definitions)
}

fn quoted(names: &[String]) -> Result<Vec<String>, Error> {
    let mut seen = HashSet::with_capacity(names.len());
    names
        .iter()
        .map(|name| {
            if !seen.insert(name) {
                return Err(Error::InvalidConfigValue(format!(
                    "duplicate column '{name}'"
                )));
            }
            quote_identifier(name)
        })
        .collect()
}

fn check_keys(fields: &Fields, keys: &[String], offset: u64) -> Result<(), Error> {
    for key in keys {
        if fields.get(key).is_none_or(|value| value.get() == "null") {
            return Err(Error::InvalidRecordValue(format!(
                "missing or null PostgreSQL key column '{key}' at offset {offset}"
            )));
        }
    }
    Ok(())
}

fn take_bytes(message: &mut ConsumedMessage) -> Result<Vec<u8>, Error> {
    std::mem::replace(&mut message.payload, Payload::Raw(Vec::new()))
        .try_into_vec()
        .map_err(|error| {
            Error::InvalidRecordValue(format!(
                "invalid payload at offset {}: {error}",
                message.offset
            ))
        })
}
