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

//! Writes batches to a SQLite table in transactions with a configured message limit.

mod config;
mod schema;
mod write;

pub use config::{
    BusyTimeout, CreationPolicy, DatabasePath, JournalMode, PayloadFormat, SqliteSinkConfig,
    Synchronous, TableName,
};
use schema::{TableSchema, read_schema_version};
use write::{OpenDatabase, WriteFailure, WriteReport};

use async_trait::async_trait;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::{debug, error, info};

sink_connector!(SqliteSink);

/// Writes message batches to a persistent SQLite database.
#[derive(Debug)]
pub struct SqliteSink {
    id: u32,
    config: SqliteSinkConfig,
    database: Option<OpenDatabase>,
    messages_processed: AtomicU64,
    insertion_errors: AtomicU64,
}

impl SqliteSink {
    /// Creates a sink that opens the database on [`Sink::open`].
    ///
    /// ```
    /// use iggy_connector_sqlite_sink::{CreationPolicy, SqliteSink, SqliteSinkConfig};
    ///
    /// let config: SqliteSinkConfig = serde_json::from_str(
    ///     r#"{"database_path":"events.db","target_table":"events"}"#,
    /// )?;
    /// assert_eq!(config.creation, CreationPolicy::ExistingOnly);
    /// let sink = SqliteSink::new(1, config);
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    #[must_use]
    pub const fn new(id: u32, config: SqliteSinkConfig) -> Self {
        Self {
            id,
            config,
            database: None,
            messages_processed: AtomicU64::new(0),
            insertion_errors: AtomicU64::new(0),
        }
    }
}

#[async_trait]
impl Sink for SqliteSink {
    async fn open(&mut self) -> Result<(), Error> {
        if self.database.is_some() {
            return Err(Error::InvalidState);
        }

        info!(
            "Opening SQLite sink connector with ID: {}. Database: {}, target table: {}",
            self.id,
            self.config.database_path.as_path().display(),
            self.config.target_table.as_str()
        );

        let database = self.initialize_database().inspect_err(|error| {
            error!(
                "Failed to open SQLite sink connector with ID: {}, error: {error}",
                self.id
            );
        })?;
        self.database = Some(database);

        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let database = self.database.as_ref().ok_or(Error::InvalidState)?;
        if messages.is_empty() {
            return Ok(());
        }

        let mut report = WriteReport::new(messages.len());
        for failures in database.write_chunks(
            self.config.batch_size,
            topic_metadata,
            &messages_metadata,
            messages,
        ) {
            for failure in failures {
                self.log_write_failure(&failure, topic_metadata, messages_metadata.partition_id);
                report.record_failure(failure);
            }
        }

        self.record_totals(&report);
        report.into_result()
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!("Closing SQLite sink connector with ID: {}", self.id);

        let closed = self
            .database
            .take()
            .map_or(Ok(()), OpenDatabase::close)
            .map_err(|error| {
                Error::Connection(format!(
                    "Failed to close SQLite sink connector with ID: {}, error: {error}",
                    self.id
                ))
            });

        info!(
            "SQLite sink ID: {} processed {} messages with {} errors",
            self.id,
            self.messages_processed.load(Ordering::Relaxed),
            self.insertion_errors.load(Ordering::Relaxed)
        );
        closed
    }
}

impl SqliteSink {
    fn initialize_database(&self) -> Result<OpenDatabase, Error> {
        let mut connection = self.open_connection()?;
        self.configure_connection(&mut connection)?;

        let schema = TableSchema::new(&self.config);
        schema.ensure_table(&connection, self.config.creation)?;

        let transaction = connection
            .transaction()
            .map_err(init_error("Failed to start SQLite schema validation"))?;

        let schema_version = read_schema_version(&transaction)
            .map_err(init_error("Failed to read SQLite schema version"))?;

        schema.validate(&transaction, Error::InitError)?;
        transaction
            .commit()
            .map_err(init_error("Failed to finish SQLite schema validation"))?;

        self.configure_durability(&connection)?;
        verify_database_write(&mut connection).map_err(init_error(format_args!(
            "Failed to verify SQLite writes to '{}'",
            self.config.database_path.as_path().display(),
        )))?;
        Ok(OpenDatabase::new(connection, schema, schema_version))
    }

    fn open_connection(&self) -> Result<Connection, Error> {
        let path = self.config.database_path.as_path();
        let creates_database = self.config.creation.creates_database();
        let mut flags = OpenFlags::default();
        flags.set(OpenFlags::SQLITE_OPEN_CREATE, creates_database);

        let connection = Connection::open_with_flags(path, flags).map_err(|error| {
            // `try_exists`, because `exists` reports a permission error as a missing file.
            if !creates_database && matches!(path.try_exists(), Ok(false)) {
                Error::InitError(format!(
                    "SQLite database '{}' does not exist and auto_create_db is disabled",
                    path.display()
                ))
            } else {
                init_error(format_args!(
                    "Failed to open SQLite database '{}'",
                    path.display()
                ))(error)
            }
        })?;

        let is_read_only = connection
            .is_readonly("main")
            .map_err(init_error("Failed to check SQLite write access"))?;

        if is_read_only {
            return Err(Error::InitError(format!(
                "SQLite database '{}' is read-only",
                path.display()
            )));
        }

        Ok(connection)
    }

    fn configure_connection(&self, connection: &mut Connection) -> Result<(), Error> {
        connection
            .busy_timeout(self.config.busy_timeout.duration())
            .map_err(init_error("Failed to set SQLite busy timeout"))?;

        if self.config.sql_logging {
            let id = self.id;
            connection
                .trace_v2(
                    TraceEventCodes::SQLITE_TRACE_STMT,
                    Some(move |event: TraceEvent<'_>| {
                        if let TraceEvent::Stmt(_, sql) = event {
                            info!("SQLite sink ID: {id} SQL: {sql}");
                        }
                    }),
                )
                .map_err(init_error("Failed to enable SQLite SQL logging"))?;
        }

        Ok(())
    }

    fn configure_durability(&self, connection: &Connection) -> Result<(), Error> {
        if let Some(mode) = self.config.journal_mode {
            set_journal_mode(connection, mode)?;
        }

        if let Some(level) = self.config.synchronous {
            let value = level.pragma_value();

            connection
                .pragma_update(None, "synchronous", value)
                .map_err(init_error(format_args!(
                    "Failed to set SQLite synchronous level to '{value}'"
                )))?;
        }

        Ok(())
    }

    // Offsets are stored on read, so this log identifies the lost messages.
    fn log_write_failure(
        &self,
        WriteFailure { scope, error }: &WriteFailure,
        topic_metadata: &TopicMetadata,
        partition_id: u32,
    ) {
        let table = self.config.target_table.as_str();
        let (stream, topic) = (&topic_metadata.stream, &topic_metadata.topic);
        error!(
            "{scope} for connector ID: {}, stream: {stream}, topic: {topic}, partition_id: {partition_id}, table: {table}, error: {error}",
            self.id
        );
    }

    fn record_totals(&self, report: &WriteReport) {
        let _: u64 = self
            .messages_processed
            .fetch_add(report.written() as u64, Ordering::Relaxed);
        let _: u64 = self
            .insertion_errors
            .fetch_add(report.failed() as u64, Ordering::Relaxed);

        let table = self.config.target_table.as_str();
        if self.config.verbose_logging {
            info!(
                "SQLite sink ID: {} wrote {} messages to table '{table}'",
                self.id,
                report.written()
            );
        } else {
            debug!(
                "SQLite sink ID: {} wrote {} messages to table '{table}'",
                self.id,
                report.written()
            );
        }
    }
}

fn verify_database_write(connection: &mut Connection) -> rusqlite::Result<()> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // Writing the current header value exercises the journal without touching user tables.
    let version: i32 =
        transaction.pragma_query_value(Some("main"), "user_version", |row| row.get(0))?;
    transaction.pragma_update(Some("main"), "user_version", version)?;
    // A rollback can succeed even when SQLite cannot remove an existing journal on commit.
    transaction.commit()
}

fn set_journal_mode(connection: &Connection, mode: JournalMode) -> Result<(), Error> {
    let requested = mode.pragma_value();

    let actual: String = connection
        .pragma_update_and_check(None, "journal_mode", requested, |row| row.get(0))
        .map_err(init_error(format_args!(
            "Failed to set SQLite journal mode to '{requested}'"
        )))?;

    if actual != requested {
        return Err(Error::InitError(format!(
            "Requested SQLite journal mode '{requested}', but SQLite selected '{actual}'"
        )));
    }
    Ok(())
}

fn init_error(context: impl Display) -> impl FnOnce(rusqlite::Error) -> Error {
    sqlite_error(Error::InitError, context)
}

fn sqlite_error(
    error_kind: fn(String) -> Error,
    context: impl Display,
) -> impl FnOnce(rusqlite::Error) -> Error {
    move |error| error_kind(format!("{context}: {error}"))
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "Tests repeat setup with fresh connections and inspect the resulting rows"
)]
mod tests {
    use super::config::{BusyTimeout, CreationPolicy, PayloadFormat};
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::io::ErrorKind;
    use std::num::NonZeroUsize;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use iggy_connector_sdk::{Payload, Schema, get_runtime};
    use serde_json::json;

    use super::*;

    fn test_config(database_path: &Path) -> SqliteSinkConfig {
        serde_json::from_value(json!({
            "database_path": database_path,
            "target_table": "messages",
            "include_metadata": false,
            "include_checksum": false,
            "include_origin_timestamp": false,
            "auto_create_db": true,
            "auto_create_table": true
        }))
        .expect("valid SQLite sink config")
    }

    fn test_messages(records: &[(u128, &[u8])]) -> Vec<ConsumedMessage> {
        records
            .iter()
            .enumerate()
            .map(|(offset, &(id, payload))| ConsumedMessage {
                id,
                offset: offset as u64,
                checksum: u64::MAX,
                timestamp: 123,
                origin_timestamp: 42,
                headers: None,
                payload: Payload::Raw(payload.to_vec()),
            })
            .collect()
    }

    async fn consume(sink: &SqliteSink, records: &[(u128, &[u8])]) -> Result<(), Error> {
        consume_messages(sink, test_messages(records)).await
    }

    async fn consume_messages(
        sink: &SqliteSink,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let topic = TopicMetadata {
            stream: "test".to_owned(),
            topic: "messages".to_owned(),
        };
        let metadata = MessagesMetadata {
            partition_id: 3,
            current_offset: 10,
            schema: Schema::Raw,
        };

        sink.consume(&topic, metadata, messages).await
    }

    fn read_rows(path: &Path) -> Vec<(String, Vec<u8>)> {
        let reader = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("reopen SQLite database for reading");

        let mut query = reader
            .prepare("SELECT id, payload FROM messages ORDER BY id")
            .expect("prepare query for stored rows");

        query
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .expect("query stored rows")
            .collect::<rusqlite::Result<Vec<_>>>()
            .expect("read stored rows")
    }

    #[test]
    fn given_sqlite_settings_when_opened_should_apply_them_to_the_sink_connection() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");

        // FULL can be SQLite's default, so also verify a different level.
        for (synchronous, expected_level) in [("full", 2), ("extra", 3)] {
            let config = serde_json::from_value(json!({
                "database_path": path,
                "target_table": "messages",
                "auto_create_db": true,
                "auto_create_table": true,
                "journal_mode": "wal",
                "synchronous": synchronous
            }))
            .expect("parse SQLite sink config");
            let mut sink = SqliteSink::new(1, config);

            get_runtime().block_on(async {
                sink.open().await.expect("open SQLite sink");
                {
                    let database = sink.database.as_mut().expect("open database");
                    let connection = database.connection_mut();

                    let journal_mode: String = connection
                        .pragma_query_value(None, "journal_mode", |row| row.get(0))
                        .expect("read journal mode");
                    let level: i32 = connection
                        .pragma_query_value(None, "synchronous", |row| row.get(0))
                        .expect("read synchronous level");
                    assert_eq!(journal_mode, "wal");
                    assert_eq!(level, expected_level);
                }
                sink.close().await.expect("close SQLite sink");
            });
        }
    }

    #[cfg(unix)]
    #[test]
    fn given_unwritable_parent_without_journal_when_opening_should_fail() {
        assert_open_rejects_unwritable_journal(false);
    }

    #[cfg(unix)]
    #[test]
    fn given_unwritable_parent_with_existing_journal_when_opening_should_fail() {
        assert_open_rejects_unwritable_journal(true);
    }

    #[cfg(unix)]
    fn assert_open_rejects_unwritable_journal(existing_journal: bool) {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch(
                "PRAGMA journal_mode = DELETE;
                 CREATE TABLE messages (id TEXT NOT NULL, payload BLOB NOT NULL)",
            )
            .expect("create target table in delete mode");
        if existing_journal {
            fs::File::create_new(directory.path().join("messages.db-journal"))
                .expect("create an empty rollback journal");
        }

        let permissions = fs::metadata(directory.path())
            .expect("read temporary directory metadata")
            .permissions();
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o500))
            .expect("make temporary directory unwritable");
        let permission_check = fs::File::create_new(directory.path().join("permission-check"));
        let mut sink = SqliteSink::new(1, test_config(&path));
        let result = if matches!(&permission_check, Err(error) if error.kind() == ErrorKind::PermissionDenied)
        {
            Some(get_runtime().block_on(sink.open()))
        } else {
            None
        };
        fs::set_permissions(directory.path(), permissions).expect("restore directory permissions");

        let Some(result) = result else {
            // Privileged test runners can write to the directory regardless of its mode.
            permission_check.expect("check temporary directory permissions");
            return;
        };
        assert!(matches!(result, Err(Error::InitError(_))), "{result:?}");
    }

    #[test]
    fn given_locked_database_when_consuming_should_try_each_chunk_once() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut config = test_config(&path);
        config.batch_size = NonZeroUsize::MIN;
        let mut sink = SqliteSink::new(1, config);
        let attempts = Arc::new(AtomicUsize::new(0));

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            let counter = Arc::clone(&attempts);
            sink.database
                .as_mut()
                .expect("open database")
                .connection_mut()
                .busy_handler(Some(move |_| {
                    counter.fetch_add(1, Ordering::Relaxed);
                    // Force SQLite to report contention on the first attempt.
                    false
                }))
                .expect("install test busy handler");

            let mut writer = Connection::open(&path).expect("open competing writer");
            let lock = writer
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .expect("hold SQLite write lock");
            assert!(matches!(
                consume(&sink, &[(1, b"first"), (2, b"second")]).await,
                Err(Error::CannotStoreData(_))
            ));
            assert_eq!(
                attempts.load(Ordering::Relaxed),
                2,
                "one busy attempt per chunk, with no retry of its own"
            );
            assert_eq!(sink.insertion_errors.load(Ordering::Relaxed), 2);
            lock.rollback().expect("release SQLite write lock");
            sink.close().await.expect("close SQLite sink");
        });
    }

    #[test]
    fn given_table_name_with_spaces_and_quotes_when_opening_should_create_and_write_the_table() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut config = test_config(&path);
        config.target_table =
            r#"my "events" table"#.to_owned().try_into().expect("valid table name");
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            sink.open().await.expect("create quoted table");
            consume(&sink, &[(1, b"payload")])
                .await
                .expect("insert into quoted table");
            sink.close().await.expect("close SQLite sink");
        });

        let connection = Connection::open(&path).expect("open SQLite reader");
        let row: (String, Vec<u8>) = connection
            .query_row(
                r#"SELECT id, payload FROM "my ""events"" table""#,
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read from quoted table");
        assert_eq!(row, ("1".to_owned(), b"payload".to_vec()));
    }

    #[test]
    fn given_existing_only_policy_when_table_is_missing_should_reject_open() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let connection = Connection::open(&path).expect("create SQLite file without a table");
        let mut config = test_config(&path);
        config.creation = CreationPolicy::ExistingOnly;
        let mut sink = SqliteSink::new(1, config);

        let error = get_runtime()
            .block_on(sink.open())
            .expect_err("reject missing table");
        assert!(
            matches!(error, Error::InitError(message) if message.contains("auto_create_table is disabled"))
        );
        assert!(
            !connection
                .table_exists(Some("main"), "messages")
                .expect("check target table")
        );
    }

    #[test]
    fn given_create_table_policy_when_opening_should_require_a_file_and_create_the_table() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut config = test_config(&path);
        config.creation = CreationPolicy::CreateTable;
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            assert!(matches!(
                sink.open().await,
                Err(Error::InitError(message)) if message.contains("auto_create_db is disabled")
            ));
            assert!(
                !path.exists(),
                "create-table policy must leave a missing file absent"
            );

            Connection::open(&path)
                .expect("create SQLite file")
                .close()
                .expect("close fixture connection");
            sink.open().await.expect("create table in existing file");
            sink.close().await.expect("close SQLite sink");
        });

        assert_eq!(read_rows(&path), []);
    }

    #[test]
    fn given_optional_columns_when_disabled_should_leave_them_null() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut config = test_config(&path);
        config.include_metadata = true;
        config.include_checksum = true;
        config.include_origin_timestamp = true;
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            sink.open().await.expect("create table with metadata");
            consume(&sink, &[(1, b"first"), (2, b"second")])
                .await
                .expect("write two messages with metadata");
            sink.close().await.expect("close SQLite sink");

            let mut sink = SqliteSink::new(1, test_config(&path));
            sink.open()
                .await
                .expect("open the wider table with metadata disabled");
            consume(&sink, &[(3, b"third")])
                .await
                .expect("write without metadata");
            sink.close().await.expect("close SQLite sink");
        });

        let connection = Connection::open(&path).expect("read stored metadata");
        let mut statement = connection
            .prepare(
                "SELECT iggy_offset, iggy_timestamp, iggy_stream, iggy_topic, iggy_partition_id,
                        iggy_checksum, iggy_origin_timestamp
             FROM messages ORDER BY id",
            )
            .expect("prepare metadata query");
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Option<i64>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, Option<i64>>(6)?,
                ))
            })
            .expect("query metadata")
            .collect::<rusqlite::Result<Vec<_>>>()
            .expect("read metadata");

        assert_eq!(
            rows,
            [
                (
                    Some(0),
                    Some(123),
                    Some("test".to_owned()),
                    Some("messages".to_owned()),
                    Some(3),
                    Some(-1),
                    Some(42),
                ),
                (
                    Some(1),
                    Some(123),
                    Some("test".to_owned()),
                    Some("messages".to_owned()),
                    Some(3),
                    Some(-1),
                    Some(42),
                ),
                (None, None, None, None, None, None, None),
            ]
        );
    }

    #[test]
    fn given_table_created_without_metadata_when_enabled_should_reject_reopen() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("create table without metadata");
            consume(&sink, &[(1, b"first")])
                .await
                .expect("write without metadata");
            sink.close().await.expect("close SQLite sink");

            let mut config = test_config(&path);
            config.include_metadata = true;
            let mut sink = SqliteSink::new(1, config);
            let error = sink
                .open()
                .await
                .expect_err("reject missing metadata columns");
            assert!(
                matches!(error, Error::SchemaMismatch(ref message) if message.contains("iggy_offset")),
                "{error}"
            );
        });

        assert_eq!(read_rows(&path), [("1".to_owned(), b"first".to_vec())]);
    }

    #[test]
    fn given_text_or_json_format_when_consuming_should_store_valid_text_and_skip_invalid_messages()
    {
        for (format, valid, invalid) in [
            (PayloadFormat::Text, "café", &b"\xff"[..]),
            (
                PayloadFormat::Json,
                r#"{ "number": 1e309 }"#,
                &b"not JSON"[..],
            ),
        ] {
            let directory = tempfile::tempdir().expect("create temporary directory");
            let path = directory.path().join("messages.db");
            let mut config = test_config(&path);
            config.payload_format = format;
            let mut sink = SqliteSink::new(1, config);

            get_runtime().block_on(async {
                sink.open().await.expect("create table");
                consume(&sink, &[(1, valid.as_bytes())])
                    .await
                    .expect("write valid payload");
                assert!(matches!(
                    consume(
                        &sink,
                        &[(2, valid.as_bytes()), (3, invalid), (4, valid.as_bytes())]
                    )
                    .await,
                    Err(Error::InvalidRecordValue(_))
                ));
                sink.close().await.expect("close SQLite sink");
            });

            let connection = Connection::open(&path).expect("read stored payloads");
            let mut statement = connection
                .prepare("SELECT id, payload FROM messages ORDER BY id")
                .expect("prepare stored payload query");
            let rows = statement
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .expect("query stored payloads")
                .collect::<rusqlite::Result<Vec<_>>>()
                .expect("read stored payloads");
            let expected: Vec<_> = ["1", "2", "4"]
                .map(|id| (id.to_owned(), valid.to_owned()))
                .into();
            assert_eq!(rows, expected);
        }
    }

    #[test]
    fn given_payload_format_when_creating_the_table_should_declare_the_documented_column_type() {
        for (format, expected) in [
            (PayloadFormat::Blob, "BLOB"),
            (PayloadFormat::Json, "TEXT"),
            (PayloadFormat::Text, "TEXT"),
        ] {
            let directory = tempfile::tempdir().expect("create temporary directory");
            let path = directory.path().join("messages.db");
            let mut config = test_config(&path);
            config.payload_format = format;
            let mut sink = SqliteSink::new(1, config);

            get_runtime().block_on(async {
                sink.open().await.expect("create table");
                sink.close().await.expect("close SQLite sink");
            });

            let declared: String = Connection::open(&path)
                .expect("open SQLite reader")
                .query_row(
                    "SELECT type FROM pragma_table_xinfo('messages') WHERE name = 'payload'",
                    [],
                    |row| row.get(0),
                )
                .expect("read payload column type");
            assert_eq!(declared, expected, "{format:?}");
        }
    }

    #[test]
    fn given_incompatible_column_types_when_opening_should_reject_existing_table() {
        for (declarations, column, expected, actual) in [
            (
                "id INTEGER, payload TEXT, iggy_checksum INTEGER",
                "id",
                "TEXT",
                "INTEGER",
            ),
            (
                "id TEXT, payload NUMERIC, iggy_checksum INTEGER",
                "payload",
                "TEXT",
                "NUMERIC",
            ),
            (
                "id TEXT, payload TEXT, iggy_checksum REAL",
                "iggy_checksum",
                "INTEGER",
                "REAL",
            ),
        ] {
            let directory = tempfile::tempdir().expect("create temporary directory");
            let path = directory.path().join("messages.db");
            Connection::open(&path)
                .expect("open SQLite fixture")
                .execute_batch(&format!("CREATE TABLE messages ({declarations})"))
                .expect("create table with incompatible type");
            let mut config = test_config(&path);
            config.creation = CreationPolicy::ExistingOnly;
            config.include_checksum = true;
            config.payload_format = PayloadFormat::Text;
            let mut sink = SqliteSink::new(1, config);

            let error = get_runtime()
                .block_on(sink.open())
                .expect_err("reject incompatible table");
            assert!(matches!(
                error, Error::SchemaMismatch(message)
                    if message.contains(&format!("column '{column}' must be declared {expected}, found '{actual}'"))
            ));
        }
    }

    #[test]
    fn given_existing_table_with_compatible_types_when_consuming_should_preserve_id_and_payload() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let connection = Connection::open(&path).expect("open SQLite fixture");
        connection
            .execute_batch(
                "CREATE TABLE messages (id text, payload text, iggy_checksum integer) STRICT;
                 CREATE INDEX messages_by_checksum ON messages (iggy_checksum)",
            )
            .expect("create compatible table");
        let mut config = test_config(&path);
        config.creation = CreationPolicy::ExistingOnly;
        config.include_checksum = true;
        config.payload_format = PayloadFormat::Text;
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            sink.open().await.expect("open compatible table");
            consume(&sink, &[(u128::MAX, b"00042")])
                .await
                .expect("write exact values");
            sink.close().await.expect("close SQLite sink");
        });

        let row: (String, String, i64) = connection
            .query_row(
                "SELECT id, payload, iggy_checksum FROM messages",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("read stored values");
        assert_eq!(row, (u128::MAX.to_string(), "00042".to_owned(), -1));
    }

    #[test]
    fn given_generated_payload_column_when_opening_should_reject_schema() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch(
                "CREATE TABLE messages (
                    id TEXT NOT NULL,
                    payload BLOB GENERATED ALWAYS AS (X'00') STORED
                )",
            )
            .expect("create table with an unwritable payload column");
        let mut config = test_config(&path);
        config.creation = CreationPolicy::ExistingOnly;
        let mut sink = SqliteSink::new(1, config);

        assert!(matches!(
            get_runtime().block_on(sink.open()),
            Err(Error::SchemaMismatch(_))
        ));
    }

    #[test]
    fn given_open_sink_when_consuming_empty_batch_should_leave_table_empty() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            consume(&sink, &[]).await.expect("accept empty batch");
            sink.close().await.expect("close SQLite sink");
        });

        assert_eq!(read_rows(&path), []);
    }

    #[test]
    fn given_offset_outside_sqlite_integer_range_when_consuming_should_reject_the_record() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut config = test_config(&path);
        config.include_metadata = true;
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            let message = ConsumedMessage {
                id: 1,
                offset: u64::MAX,
                checksum: 0,
                timestamp: 0,
                origin_timestamp: 0,
                headers: None,
                payload: Payload::Raw(vec![42]),
            };
            let error = consume_messages(&sink, vec![message])
                .await
                .expect_err("reject offset larger than i64::MAX");
            assert!(
                matches!(error, Error::InvalidRecordValue(message) if message.contains("iggy_offset"))
            );
            sink.close().await.expect("close SQLite sink");
        });

        assert_eq!(read_rows(&path), []);
    }

    #[test]
    fn given_open_sink_when_opened_again_should_reject_and_keep_connection() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            assert!(matches!(sink.open().await, Err(Error::InvalidState)));
            consume(&sink, &[(1, b"first")])
                .await
                .expect("write after rejected open");
            sink.close().await.expect("close SQLite sink");

            sink.open().await.expect("reopen SQLite sink");
            sink.close().await.expect("close reopened SQLite sink");
        });

        assert_eq!(read_rows(&path), [("1".to_owned(), b"first".to_vec())]);
    }

    #[test]
    fn given_committed_messages_when_database_reopens_should_read_the_same_rows() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            consume(&sink, &[(u128::MAX, b"\x00\xff"), (1, b"first")])
                .await
                .expect("commit two messages");
            sink.close().await.expect("close SQLite sink");
            assert!(matches!(
                consume(&sink, &[(2, b"closed")]).await,
                Err(Error::InvalidState)
            ));
        });

        assert_eq!(
            read_rows(&path),
            [
                ("1".to_owned(), b"first".to_vec()),
                (
                    "340282366920938463463374607431768211455".to_owned(),
                    vec![0, 255],
                ),
            ]
        );
    }

    #[test]
    fn given_constraint_failure_when_consuming_should_skip_only_the_rejected_row() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch(
                "CREATE TABLE messages (
                    id TEXT NOT NULL CHECK (id <> '2'),
                    payload BLOB NOT NULL
                )",
            )
            .expect("create table that rejects message 2");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("open existing SQLite table");
            let error = consume(&sink, &[(1, b"first"), (2, b"rejected"), (3, b"third")])
                .await
                .expect_err("consume reports the rejected row");
            assert!(
                matches!(error, Error::InvalidRecordValue(ref message) if message.contains("message 2")),
                "{error}"
            );
            consume(&sink, &[(4, b"later")])
                .await
                .expect("commit after the rejected row");
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 3);
            assert_eq!(sink.insertion_errors.load(Ordering::Relaxed), 1);
            sink.close().await.expect("close SQLite sink");
        });

        let ids: Vec<_> = read_rows(&path).into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, ["1", "3", "4"]);
    }

    #[test]
    fn given_a_chunk_with_a_rejected_row_when_written_should_yield_before_writing_the_next_chunk() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch(
                "CREATE TABLE messages (
                    id TEXT NOT NULL CHECK (id <> '2'),
                    payload BLOB NOT NULL
                )",
            )
            .expect("create table that rejects message 2");
        let mut sink = SqliteSink::new(1, test_config(&path));
        get_runtime()
            .block_on(sink.open())
            .expect("open SQLite sink");

        let topic = TopicMetadata {
            stream: "test".to_owned(),
            topic: "messages".to_owned(),
        };
        let metadata = MessagesMetadata {
            partition_id: 3,
            current_offset: 2,
            schema: Schema::Raw,
        };
        let database = sink.database.as_ref().expect("open database");
        let mut chunks = database.write_chunks(
            NonZeroUsize::new(2).expect("nonzero batch size"),
            &topic,
            &metadata,
            test_messages(&[(1, b"first"), (2, b"rejected"), (3, b"later")]),
        );

        assert_eq!(read_rows(&path), Vec::<(String, Vec<u8>)>::new());
        let failures = chunks.next().expect("first chunk");
        assert!(matches!(
            failures.as_slice(),
            [WriteFailure {
                scope: crate::write::FailureScope::Message { offset: 1 },
                error: Error::InvalidRecordValue(_),
            }]
        ));
        assert_eq!(read_rows(&path), [("1".to_owned(), b"first".to_vec())]);

        assert!(chunks.next().expect("second chunk").is_empty());
        assert!(chunks.next().is_none());
        assert_eq!(
            read_rows(&path),
            [
                ("1".to_owned(), b"first".to_vec()),
                ("3".to_owned(), b"later".to_vec()),
            ]
        );
    }

    #[test]
    fn given_conflict_clause_rolling_back_the_transaction_when_consuming_should_lose_only_that_chunk()
     {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch(
                "CREATE TABLE messages (
                    id TEXT NOT NULL UNIQUE ON CONFLICT ROLLBACK,
                    payload BLOB NOT NULL
                )",
            )
            .expect("create table that rolls back on a duplicate ID");
        let mut config = test_config(&path);
        config.batch_size = NonZeroUsize::new(3).expect("nonzero batch size");
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            let error = consume(
                &sink,
                &[
                    (1, b"rolled back"),
                    (1, b"duplicate"),
                    (2, b"after the rollback"),
                    (5, b"later chunk"),
                ],
            )
            .await
            .expect_err("consume reports the lost chunk");
            assert!(
                matches!(error, Error::InvalidRecordValue(ref message) if message.contains("message 1")),
                "{error}"
            );
            sink.close().await.expect("close SQLite sink");
        });

        let ids: Vec<_> = read_rows(&path).into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, ["5"]);
    }

    #[test]
    fn given_custom_columns_the_insert_can_omit_when_consuming_should_let_sqlite_fill_them() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch(
                "CREATE TABLE messages (
                    seq INTEGER PRIMARY KEY,
                    id TEXT NOT NULL,
                    payload BLOB NOT NULL,
                    tenant TEXT,
                    imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    tag TEXT NOT NULL DEFAULT (('NULL')),
                    size INTEGER GENERATED ALWAYS AS (length(payload))
                )",
            )
            .expect("create table with custom columns");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("accept omittable custom columns");
            consume(&sink, &[(1, b"first"), (2, b"second")])
                .await
                .expect("write rows around the custom columns");
            sink.close().await.expect("close SQLite sink");
        });

        let reader = Connection::open(&path).expect("open SQLite reader");
        let filled: Vec<(i64, String, Option<String>, bool, i64)> = reader
            .prepare(
                "SELECT seq, id, tenant, imported_at IS NOT NULL, size FROM messages ORDER BY seq",
            )
            .expect("prepare query for custom columns")
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .expect("query custom columns")
            .collect::<rusqlite::Result<_>>()
            .expect("read custom columns");
        assert_eq!(
            filled,
            [
                (1, "1".to_owned(), None, true, 5),
                (2, "2".to_owned(), None, true, 6)
            ]
        );
        let tags: Vec<String> = reader
            .prepare("SELECT tag FROM messages ORDER BY seq")
            .expect("prepare query for the quoted default")
            .query_map([], |row| row.get(0))
            .expect("query stored defaults")
            .collect::<rusqlite::Result<_>>()
            .expect("read stored defaults");
        assert_eq!(tags, ["NULL", "NULL"]);
    }

    #[test]
    fn given_required_custom_columns_or_incompatible_disabled_metadata_when_opening_should_reject_table()
     {
        let nested_null = format!(
            "tenant TEXT NOT NULL DEFAULT {}NULL{}",
            "(".repeat(80),
            ")".repeat(80),
        );
        for (name, declaration) in [
            ("tenant", "tenant TEXT NOT NULL"),
            ("tenant", "tenant TEXT NOT NULL DEFAULT NULL"),
            ("tenant", "tenant TEXT NOT NULL DEFAULT ((NULL))"),
            (
                "tenant",
                "tenant TEXT NOT NULL DEFAULT ((/* comment */ -NULL))",
            ),
            ("tenant", "tenant TEXT NOT NULL DEFAULT ((\u{feff}NULL))"),
            ("tenant", nested_null.as_str()),
            ("tenant", "tenant TEXT NOT NULL PRIMARY KEY"),
            ("iggy_offset", "iggy_offset TEXT"),
            ("iggy_offset", "iggy_offset INTEGER NOT NULL"),
            ("iggy_offset", "iggy_offset INTEGER DEFAULT 42"),
            ("iggy_offset", "iggy_offset INTEGER PRIMARY KEY"),
            (
                "iggy_offset",
                "iggy_offset INTEGER GENERATED ALWAYS AS (length(payload))",
            ),
        ] {
            let directory = tempfile::tempdir().expect("create temporary directory");
            let path = directory.path().join("messages.db");
            Connection::open(&path)
                .expect("open SQLite fixture")
                .execute_batch(&format!(
                    "CREATE TABLE messages (id TEXT, payload BLOB, {declaration})"
                ))
                .expect("create target table");
            let mut sink = SqliteSink::new(1, test_config(&path));
            let error = get_runtime()
                .block_on(sink.open())
                .expect_err("reject a column that the INSERT cannot leave out");
            assert!(
                matches!(error, Error::SchemaMismatch(ref message) if message.contains(name)),
                "{declaration}: {error}"
            );
        }
    }

    #[test]
    fn given_a_view_as_target_when_opening_or_after_replacement_should_reject_it() {
        const CREATE_VIEW: &str = "CREATE VIEW messages AS SELECT id, payload FROM backing;
            CREATE TRIGGER messages_insert INSTEAD OF INSERT ON messages
            BEGIN INSERT INTO backing VALUES (NEW.id, NEW.payload); END;";

        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let connection = Connection::open(&path).expect("open SQLite fixture");
        connection
            .execute_batch("CREATE TABLE backing (id TEXT, payload BLOB)")
            .expect("create backing table");
        connection
            .execute_batch(CREATE_VIEW)
            .expect("create writable view");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            assert!(matches!(
                sink.open().await,
                Err(Error::SchemaMismatch(message)) if message.contains("view")
            ));
            connection
                .execute_batch("DROP VIEW messages")
                .expect("remove view");
            sink.open().await.expect("create an ordinary target table");

            connection
                .execute_batch("DROP TABLE messages")
                .expect("remove table");
            connection
                .execute_batch(CREATE_VIEW)
                .expect("replace target with view");
            assert!(matches!(
                consume(&sink, &[(1, b"payload")]).await,
                Err(Error::SchemaMismatch(message)) if message.contains("view")
            ));
            let count: i64 = connection
                .query_row("SELECT COUNT(*) FROM backing", [], |row| row.get(0))
                .expect("count rows in backing table");
            assert_eq!(count, 0);
        });
    }

    #[test]
    fn given_a_table_named_pragma_table_xinfo_when_opening_should_still_use_target_table() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        Connection::open(&path)
            .expect("open SQLite fixture")
            .execute_batch("CREATE TABLE pragma_table_xinfo (name TEXT, type TEXT)")
            .expect("create a table that shadows the pragma function");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("open using direct PRAGMA");
            consume(&sink, &[(1, b"payload")])
                .await
                .expect("write to target");
        });
        assert_eq!(read_rows(&path), [("1".to_owned(), b"payload".to_vec())]);
    }

    #[test]
    fn given_live_schema_changes_when_consuming_should_revalidate_before_writing() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut sink = SqliteSink::new(1, test_config(&path));

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            consume(&sink, &[(u128::MAX, b"before")])
                .await
                .expect("write original ID");
            let writer = Connection::open(&path).expect("open second connection");
            writer
                .execute_batch("CREATE TABLE unrelated (id TEXT)")
                .expect("change unrelated schema");
            consume(&sink, &[(u128::MAX, b"after")])
                .await
                .expect("write after unrelated DDL");
            writer
                .execute_batch(
                    "DROP TABLE messages; CREATE TABLE messages (id INTEGER, payload BLOB)",
                )
                .expect("replace target with incompatible schema");
            assert!(matches!(
                consume(&sink, &[(u128::MAX, b"rejected")]).await,
                Err(Error::SchemaMismatch(message)) if message.contains("must be declared TEXT")
            ));
            assert_eq!(read_rows(&path), []);
        });
    }

    #[test]
    fn given_reader_blocking_commit_when_consuming_should_roll_back_chunk_and_allow_a_later_write()
    {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("messages.db");
        let mut config = test_config(&path);
        let timeout = Duration::from_millis(30);
        config.busy_timeout = BusyTimeout::try_from(timeout).expect("valid timeout");
        config.journal_mode = Some(JournalMode::Delete);
        let mut sink = SqliteSink::new(1, config);

        get_runtime().block_on(async {
            sink.open().await.expect("open SQLite sink");
            let mut reader = Connection::open(&path).expect("open competing reader");
            let lock = reader.transaction().expect("start read transaction");
            lock.query_row("SELECT count(*) FROM messages", [], |row| row.get::<_, i64>(0))
                .expect("hold SQLite read lock");

            let started = Instant::now();
            let error = consume(&sink, &[(1, b"blocked"), (2, b"also rolled back")])
                .await
                .expect_err("reader prevents the chunk from committing");
            assert!(
                matches!(error, Error::CannotStoreData(ref message) if message.contains("Failed to commit")),
                "{error}"
            );
            assert!(started.elapsed() >= timeout, "SQLite should wait for the reader");
            assert_eq!(read_rows(&path), []);

            lock.rollback().expect("release SQLite write lock");
            consume(&sink, &[(2, b"retry later")])
                .await
                .expect("write after contention");
            sink.close().await.expect("close SQLite sink");
        });

        assert_eq!(
            read_rows(&path),
            [("2".to_owned(), b"retry later".to_vec())]
        );
    }
}
