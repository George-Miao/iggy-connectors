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

use std::sync::Arc;

use iggy_common::{DateTime, Utc};
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Payload, TopicMetadata};
use sqlx::{Pool, Postgres};

use crate::{
    PayloadFormat, PostgresSink, PostgresSinkConfig, WriteMode, execute_write, parse_timestamp,
};

#[derive(Debug)]
pub struct EnvelopeWriter {
    sql: Arc<str>,
    format: PayloadFormat,
    metadata: bool,
    checksum: bool,
    origin: bool,
    pub(crate) batch_size: usize,
}

impl EnvelopeWriter {
    pub(crate) fn new(config: &PostgresSinkConfig, table: &str) -> Self {
        let format = PayloadFormat::from_config(config.payload_format.as_deref());
        let metadata = config.include_metadata.unwrap_or(true);
        let checksum = config.include_checksum.unwrap_or(true);
        let origin = config.include_origin_timestamp.unwrap_or(true);
        let mut columns = vec!["id"];
        let mut types = vec!["text"];
        let mut select = vec!["r.id::numeric".to_owned()];
        for (enabled, column, pg_type) in [
            (metadata, "iggy_offset", "bigint"),
            (metadata, "iggy_timestamp", "timestamptz"),
            (checksum, "iggy_checksum", "bigint"),
            (origin, "iggy_origin_timestamp", "timestamptz"),
            (
                true,
                "payload",
                if format == PayloadFormat::Bytea {
                    "bytea"
                } else {
                    "text"
                },
            ),
        ] {
            if enabled {
                columns.push(column);
                types.push(pg_type);
                select.push(if column == "payload" && format == PayloadFormat::Json {
                    "r.payload::jsonb".to_owned()
                } else {
                    format!("r.{column}")
                });
            }
        }
        let aliases = columns.join(", ");
        let arrays = types
            .iter()
            .enumerate()
            .map(|(index, ty)| format!("unnest(${}::{ty}[])", index + 1))
            .collect::<Vec<_>>()
            .join(", ");
        if metadata {
            for (name, pg_type) in [
                ("iggy_stream", "text"),
                ("iggy_topic", "text"),
                ("iggy_partition_id", "integer"),
            ] {
                columns.push(name);
                select.push(format!("${}::{pg_type}", select.len() + 1));
            }
        }
        let conflict = if config.write_mode == WriteMode::Ignore {
            " ON CONFLICT (id) DO NOTHING"
        } else {
            ""
        };
        let sql = format!(
            "INSERT INTO {table} ({}) SELECT {} FROM (SELECT {arrays}) AS r({aliases}){conflict}",
            columns.join(", "),
            select.join(", ")
        );
        // Keep the historical chunk boundary for operators relying on partial-batch failure isolation.
        let batch_size = (config.batch_size.unwrap_or(100).max(1) as usize)
            .min(u16::MAX as usize / columns.len());
        Self {
            sql: sql.into(),
            format,
            metadata,
            checksum,
            origin,
            batch_size,
        }
    }

    pub(crate) async fn write(
        &self,
        sink: &PostgresSink,
        pool: &Pool<Postgres>,
        topic: &TopicMetadata,
        metadata: &MessagesMetadata,
        messages: &mut [ConsumedMessage],
    ) -> Result<(), Error> {
        let count = messages.len();
        let mut ids = Vec::with_capacity(count);
        let mut offsets = Vec::with_capacity(if self.metadata { count } else { 0 });
        let mut timestamps: Vec<DateTime<Utc>> = Vec::with_capacity(offsets.capacity());
        let mut checksums = Vec::with_capacity(if self.checksum { count } else { 0 });
        let mut origins = Vec::with_capacity(if self.origin { count } else { 0 });
        let mut binary = Vec::with_capacity(if self.format == PayloadFormat::Bytea {
            count
        } else {
            0
        });
        let mut text = Vec::with_capacity(if self.format == PayloadFormat::Bytea {
            0
        } else {
            count
        });
        for message in messages {
            ids.push(message.id.to_string());
            if self.metadata {
                offsets.push(message.offset.cast_signed());
                timestamps.push(parse_timestamp(message.timestamp));
            }
            if self.checksum {
                checksums.push(message.checksum.cast_signed());
            }
            if self.origin {
                origins.push(parse_timestamp(message.origin_timestamp));
            }
            let payload = std::mem::replace(&mut message.payload, Payload::Raw(Vec::new()));
            let json = matches!(payload, Payload::Json(_));
            let bytes = payload.try_into_vec()?;
            if self.format == PayloadFormat::Bytea {
                binary.push(bytes);
            } else {
                if self.format == PayloadFormat::Json && !json {
                    let _: serde::de::IgnoredAny =
                        serde_json::from_slice::<serde::de::IgnoredAny>(&bytes)
                            .map_err(|_| Error::InvalidJsonPayload)?;
                }
                text.push(String::from_utf8(bytes).map_err(|_| Error::InvalidTextPayload)?);
            }
        }
        sink.write_with_retry(|| async {
            let mut query = sqlx::query(sqlx::AssertSqlSafe(self.sql.clone())).bind(&ids);
            if self.metadata {
                query = query.bind(&offsets).bind(&timestamps);
            }
            if self.checksum {
                query = query.bind(&checksums);
            }
            if self.origin {
                query = query.bind(&origins);
            }
            query = if self.format == PayloadFormat::Bytea {
                query.bind(&binary)
            } else {
                query.bind(&text)
            };
            if self.metadata {
                query = query
                    .bind(&topic.stream)
                    .bind(&topic.topic)
                    .bind(metadata.partition_id.cast_signed());
            }
            execute_write(query, pool).await
        })
        .await
    }
}
