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

use super::schema::{TableSchema, read_schema_version};
use super::sqlite_error;
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, TopicMetadata};
use rusqlite::types::ToSqlOutput;
use rusqlite::{Connection, ErrorCode, TransactionBehavior, params_from_iter};
use std::fmt::{self, Display};
use std::iter::from_fn;
use std::num::NonZeroUsize;
use std::ops::RangeInclusive;
use std::sync::{Mutex, PoisonError};

#[derive(Debug)]
pub struct OpenDatabase {
    writer: Mutex<DatabaseWriter>,
    schema: TableSchema,
}

impl OpenDatabase {
    pub(super) const fn new(
        connection: Connection,
        schema: TableSchema,
        schema_version: i64,
    ) -> Self {
        Self {
            writer: Mutex::new(DatabaseWriter {
                connection,
                schema_version,
            }),
            schema,
        }
    }

    /// Each call to `next` processes one chunk and yields its failures after releasing the writer lock.
    pub(super) fn write_chunks<'a>(
        &'a self,
        batch_size: NonZeroUsize,
        topic_metadata: &'a TopicMetadata,
        messages_metadata: &'a MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> impl Iterator<Item = Vec<WriteFailure>> + 'a {
        let batch_size = batch_size.get();
        let mut messages = messages.into_iter();
        let mut chunk = Chunk::with_capacity(&self.schema, batch_size.min(messages.len()));

        from_fn(move || {
            if messages.as_slice().is_empty() {
                return None;
            }

            chunk.clear();
            let mut failures: Vec<_> = messages
                .by_ref()
                .take(batch_size)
                .filter_map(|message| chunk.push(message, topic_metadata, messages_metadata).err())
                .collect();

            if let Some(offsets) = chunk.offsets() {
                match self.write_chunk(&chunk) {
                    Ok(rejected) => failures.extend(rejected),
                    Err(error) => failures.push(WriteFailure {
                        scope: FailureScope::Chunk {
                            messages: chunk.len(),
                            offsets,
                        },
                        error,
                    }),
                }
            }

            Some(failures)
        })
    }

    pub(super) fn close(self) -> rusqlite::Result<()> {
        let writer = self
            .writer
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);

        writer.connection.close().map_err(|(_, error)| error)
    }

    #[cfg(test)]
    pub(super) fn connection_mut(&mut self) -> &mut Connection {
        &mut self
            .writer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .connection
    }

    fn write_chunk(&self, chunk: &Chunk<'_>) -> Result<Vec<WriteFailure>, Error> {
        // A panic in `consume` aborts at the FFI boundary, so no later call sees the lock poisoned.
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);

        if !writer.connection.is_autocommit() {
            writer
                .connection
                .execute_batch("ROLLBACK")
                .map_err(write_error(
                    "Failed to roll back the previous SQLite transaction",
                ))?;
        }

        writer.write_batch(chunk)
    }
}

pub struct WriteReport {
    received: usize,
    failures: Option<FailedWrites>,
}

struct FailedWrites {
    count: usize,
    last_error: Error,
}

impl WriteReport {
    // Count the messages reported as successful by the write path.
    pub(super) fn written(&self) -> usize {
        self.received - self.failed()
    }

    pub(super) fn failed(&self) -> usize {
        self.failures.as_ref().map_or(0, |failures| failures.count)
    }

    pub(super) fn into_result(self) -> Result<(), Error> {
        self.failures
            .map_or(Ok(()), |failures| Err(failures.last_error))
    }

    pub(super) const fn new(received: usize) -> Self {
        Self {
            received,
            failures: None,
        }
    }

    pub(super) fn record_failure(&mut self, failure: WriteFailure) {
        self.failures = Some(FailedWrites {
            count: self.failed() + failure.scope.messages(),
            last_error: failure.error,
        });
    }
}

pub struct WriteFailure {
    pub(super) scope: FailureScope,
    pub(super) error: Error,
}

pub enum FailureScope {
    /// A failure attributed to one message.
    Message { offset: u64 },
    /// The chunk could not be written.
    Chunk {
        messages: usize,
        offsets: RangeInclusive<u64>,
    },
}

impl FailureScope {
    const fn messages(&self) -> usize {
        match self {
            Self::Message { .. } => 1,
            Self::Chunk { messages, .. } => *messages,
        }
    }
}

impl Display for FailureScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message { offset } => {
                write!(
                    formatter,
                    "Failed to write SQLite message at offset: {offset}"
                )
            }
            Self::Chunk { messages, offsets } => write!(
                formatter,
                "Failed to write SQLite chunk of {messages} messages, first_offset: {}, last_offset: {}",
                offsets.start(),
                offsets.end()
            ),
        }
    }
}

#[derive(Debug)]
struct DatabaseWriter {
    connection: Connection,
    schema_version: i64,
}

impl DatabaseWriter {
    fn write_batch(&mut self, chunk: &Chunk<'_>) -> Result<Vec<WriteFailure>, Error> {
        let schema = chunk.schema;
        // Reserve the write lock before checking the schema so DDL cannot race the insert.
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(write_error("Failed to begin SQLite transaction"))?;

        let schema_version = read_schema_version(&transaction)
            .map_err(write_error("Failed to read SQLite schema version"))?;

        if schema_version != self.schema_version {
            schema.validate(&transaction, Error::CannotStoreData)?;
            self.schema_version = schema_version;
        }

        let mut rejected = Vec::new();
        {
            let mut insert = transaction
                .prepare_cached(schema.insert_sql())
                .map_err(write_error("Failed to prepare SQLite insert"))?;
            debug_assert_eq!(insert.parameter_count(), schema.parameter_count());

            for (&PendingRow { id, offset }, row_values) in chunk.rows() {
                let error = match insert.execute(params_from_iter(row_values)) {
                    Ok(1) => continue,
                    Ok(inserted) => Error::InvalidRecordValue(format!(
                        "SQLite insert affected {inserted} rows for message {id}"
                    )),
                    Err(error) if is_rejected_row(&error) => Error::InvalidRecordValue(format!(
                        "Failed to insert SQLite message {id}: {error}"
                    )),
                    Err(error) => {
                        return Err(write_error(format_args!(
                            "Failed to insert SQLite message {id}"
                        ))(error));
                    }
                };
                // A conflict clause or trigger can roll back the whole transaction.
                if transaction.is_autocommit() {
                    return Err(error);
                }

                rejected.push(WriteFailure {
                    scope: FailureScope::Message { offset },
                    error,
                });
            }
        }
        transaction
            .commit()
            .map_err(write_error("Failed to commit SQLite transaction"))?;
        Ok(rejected)
    }
}

// Row `i` owns `values[i * width..(i + 1) * width]`, where `width` is the schema's parameter count.
struct Chunk<'a> {
    schema: &'a TableSchema,
    rows: Vec<PendingRow>,
    values: Vec<ToSqlOutput<'a>>,
}

impl<'a> Chunk<'a> {
    fn with_capacity(schema: &'a TableSchema, rows: usize) -> Self {
        Self {
            schema,
            rows: Vec::with_capacity(rows),
            values: Vec::with_capacity(rows * schema.parameter_count()),
        }
    }

    fn push(
        &mut self,
        message: ConsumedMessage,
        topic_metadata: &'a TopicMetadata,
        messages_metadata: &MessagesMetadata,
    ) -> Result<(), WriteFailure> {
        let row = PendingRow {
            id: message.id,
            offset: message.offset,
        };
        let row_start = self.values.len();
        match self
            .schema
            .prepare_row(message, topic_metadata, messages_metadata, &mut self.values)
        {
            Ok(()) => {
                self.rows.push(row);
                Ok(())
            }
            Err(error) => {
                self.values.truncate(row_start);
                Err(WriteFailure {
                    scope: FailureScope::Message { offset: row.offset },
                    error,
                })
            }
        }
    }

    /// The offsets of the first and last row, or `None` when no row of the chunk was prepared.
    fn offsets(&self) -> Option<RangeInclusive<u64>> {
        Some(self.rows.first()?.offset..=self.rows.last()?.offset)
    }

    fn rows(&self) -> impl Iterator<Item = (&PendingRow, &[ToSqlOutput<'a>])> {
        self.rows
            .iter()
            .zip(self.values.chunks_exact(self.schema.parameter_count()))
    }

    const fn len(&self) -> usize {
        self.rows.len()
    }

    fn clear(&mut self) {
        self.rows.clear();
        self.values.clear();
    }
}

struct PendingRow {
    id: u128,
    offset: u64,
}

fn write_error(context: impl Display) -> impl FnOnce(rusqlite::Error) -> Error {
    sqlite_error(Error::CannotStoreData, context)
}

fn is_rejected_row(error: &rusqlite::Error) -> bool {
    matches!(
        error.sqlite_error_code(),
        Some(ErrorCode::ConstraintViolation | ErrorCode::TooBig)
    )
}
