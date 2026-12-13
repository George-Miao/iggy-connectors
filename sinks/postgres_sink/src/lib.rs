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

//! PostgreSQL sink for message envelopes, relational rows and CDC events.

mod envelope;
mod rows;

use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use envelope::EnvelopeWriter;
use humantime::Duration as HumanDuration;
use iggy_common::{DateTime, Utc};
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use rows::RowWriter;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgArguments, PgPoolOptions};
use sqlx::query::Query;
use sqlx::{Pool, Postgres};
use tracing::{debug, error, info, warn};

sink_connector!(PostgresSink);

const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_RETRY_DELAY: &str = "1s";
#[derive(Debug)]
enum Writer {
    Envelope(EnvelopeWriter),
    Rows(RowWriter),
}

/// How the sink applies each batch to the destination table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    /// Insert every row and fail on conflicts.
    #[default]
    Insert,
    /// Skip rows that conflict with an existing key.
    Ignore,
    /// Update the matching row on a key conflict.
    Upsert,
    /// Apply change events and record their positions in the same transaction.
    Cdc,
}

/// Writes message batches to a PostgreSQL table.
#[derive(Debug)]
pub struct PostgresSink {
    /// Plugin instance identifier assigned by the runtime.
    pub id: u32,
    pool: Option<Pool<Postgres>>,
    config: PostgresSinkConfig,
    writer: Option<Writer>,
    at_least_once: bool,
    messages_processed: AtomicU64,
    insertion_errors: AtomicU64,
    verbose: bool,
    retry_delay: Duration,
}

/// Connection, destination and write options deserialized from connector settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresSinkConfig {
    /// PostgreSQL connection string for the destination pool.
    #[serde(serialize_with = "iggy_common::serde_secret::serialize_secret")]
    pub connection_string: SecretString,
    /// Single table identifier. Dots are part of the name.
    pub target_table: String,
    /// Destination schema, or the connection's search path if absent.
    pub target_schema: Option<String>,
    /// How to handle inserts, conflicts and change events.
    #[serde(default)]
    pub write_mode: WriteMode,
    /// Destination columns populated from JSON. An empty list selects the message envelope.
    #[serde(default)]
    pub columns: Vec<String>,
    /// Columns that identify a row for conflict resolution or change events.
    #[serde(default)]
    pub key_columns: Vec<String>,
    /// Expected table in change events. Defaults to the target table.
    pub source_table: Option<String>,
    /// Expected schema in change events, if set.
    pub source_schema: Option<String>,
    /// Table in the target schema that tracks applied change events.
    pub checkpoint_table: Option<String>,
    /// Maximum messages per chunk. Zero selects one message.
    pub batch_size: Option<u32>,
    /// Connection limit for the pool.
    pub max_connections: Option<u32>,
    /// Create the destination table if it does not exist.
    pub auto_create_table: Option<bool>,
    /// Include Iggy metadata columns in the message envelope.
    pub include_metadata: Option<bool>,
    /// Include the message checksum in the envelope.
    pub include_checksum: Option<bool>,
    /// Include the original message timestamp in the envelope.
    pub include_origin_timestamp: Option<bool>,
    /// Envelope payload format. Accepts `bytea`, `json`, `jsonb` or `text`.
    pub payload_format: Option<String>,
    /// Log batch details at info level.
    pub verbose_logging: Option<bool>,
    /// Total write attempts for transient failures, with a minimum of one.
    pub max_retries: Option<u32>,
    /// Base duration for the delay between write attempts.
    pub retry_delay: Option<String>,
}

/// PostgreSQL storage type for the message envelope payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PayloadFormat {
    /// Store the original bytes in a `BYTEA` column.
    #[default]
    Bytea,
    /// Store a JSON document in a `JSONB` column.
    Json,
    /// Store UTF-8 data in a `TEXT` column.
    Text,
}

impl PayloadFormat {
    fn from_config(s: Option<&str>) -> Self {
        match s.map(str::to_lowercase).as_deref() {
            Some("json" | "jsonb") => Self::Json,
            Some("text") => Self::Text,
            _ => Self::Bytea,
        }
    }

    const fn sql_type(self) -> &'static str {
        match self {
            Self::Bytea => "BYTEA",
            Self::Json => "JSONB",
            Self::Text => "TEXT",
        }
    }
}

impl PostgresSink {
    /// Creates a disconnected sink for the runtime to open.
    ///
    /// ```
    /// use iggy_connector_postgres_sink::{PostgresSink, PostgresSinkConfig, WriteMode};
    ///
    /// let config: PostgresSinkConfig = serde_json::from_str(
    ///     r#"{"connection_string":"postgres://localhost/events","target_table":"events"}"#,
    /// )?;
    /// let sink = PostgresSink::new(1, PostgresSinkConfig {
    ///     write_mode: WriteMode::Ignore,
    ///     ..config
    /// });
    /// assert_eq!(sink.id, 1);
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    #[must_use]
    pub fn new(id: u32, config: PostgresSinkConfig) -> Self {
        let verbose = config.verbose_logging.unwrap_or(false);
        let delay_str = config.retry_delay.as_deref().unwrap_or(DEFAULT_RETRY_DELAY);
        let retry_delay = HumanDuration::from_str(delay_str)
            .map_or_else(|_| Duration::from_secs(1), std::convert::Into::into);
        Self {
            id,
            pool: None,
            config,
            writer: None,
            at_least_once: false,
            messages_processed: AtomicU64::default(),
            insertion_errors: AtomicU64::default(),
            verbose,
            retry_delay,
        }
    }
}

#[async_trait]
impl Sink for PostgresSink {
    async fn open(&mut self) -> Result<(), Error> {
        info!(
            "Opening PostgreSQL sink connector with ID: {}. Target table: {}",
            self.id, self.config.target_table
        );
        self.config.validate()?;
        self.connect().await?;
        self.ensure_table_exists().await?;
        self.writer = Some(self.config.writer(self.get_pool()?).await?);
        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        if self.config.write_mode == WriteMode::Cdc && !self.at_least_once {
            return Err(Error::InvalidConfigValue(
                "PostgreSQL CDC requires at_least_once delivery".into(),
            ));
        }
        self.process_messages(topic_metadata, &messages_metadata, messages)
            .await
    }

    fn requires_at_least_once(&self) -> bool {
        self.config.write_mode == WriteMode::Cdc
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        if self.config.write_mode == WriteMode::Insert {
            return Err(Error::Unsupported("PostgreSQL strict inserts can conflict on redelivery. Configure write_mode as ignore, upsert or cdc.".into()));
        }
        self.at_least_once = true;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!("Closing PostgreSQL sink connector with ID: {}", self.id);

        if let Some(pool) = self.pool.take() {
            pool.close().await;
            info!(
                "PostgreSQL connection pool closed for sink connector ID: {}",
                self.id
            );
        }

        info!(
            "PostgreSQL sink ID: {} processed {} messages with {} errors",
            self.id,
            self.messages_processed.load(Ordering::Relaxed),
            self.insertion_errors.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

impl PostgresSink {
    async fn connect(&mut self) -> Result<(), Error> {
        let max_connections = self.config.max_connections.unwrap_or(10);

        info!(
            "Connecting PostgreSQL sink connector ID: {} with max {max_connections} connections",
            self.id
        );

        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(self.config.connection_string.expose_secret())
            .await
            .map_err(|e| Error::InitError(format!("Failed to connect to PostgreSQL: {e}")))?;

        let _: sqlx::postgres::PgQueryResult = sqlx::query("SELECT 1")
            .execute(&pool)
            .await
            .map_err(|e| Error::InitError(format!("Database connectivity test failed: {e}")))?;

        self.pool = Some(pool);
        info!("Connected to PostgreSQL database with {max_connections} max connections");
        Ok(())
    }

    async fn ensure_table_exists(&self) -> Result<(), Error> {
        if !self.config.auto_create_table.unwrap_or(false) {
            return Ok(());
        }

        let pool = self.get_pool()?;
        let table_name = &self.config.target_table;
        let quoted_table = self.config.table(table_name)?;
        let include_metadata = self.config.include_metadata.unwrap_or(true);
        let include_checksum = self.config.include_checksum.unwrap_or(true);
        let include_origin_timestamp = self.config.include_origin_timestamp.unwrap_or(true);
        let payload_type =
            PayloadFormat::from_config(self.config.payload_format.as_deref()).sql_type();

        let mut sql = format!("CREATE TABLE IF NOT EXISTS {quoted_table} (");
        sql.push_str("id DECIMAL(39, 0) PRIMARY KEY");

        if include_metadata {
            sql.push_str(", iggy_offset BIGINT");
            sql.push_str(", iggy_timestamp TIMESTAMP WITH TIME ZONE");
            sql.push_str(", iggy_stream TEXT");
            sql.push_str(", iggy_topic TEXT");
            sql.push_str(", iggy_partition_id INTEGER");
        }

        if include_checksum {
            sql.push_str(", iggy_checksum BIGINT");
        }

        if include_origin_timestamp {
            sql.push_str(", iggy_origin_timestamp TIMESTAMP WITH TIME ZONE");
        }

        sql.push_str(", payload ");
        sql.push_str(payload_type);
        sql.push_str(", created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW())");

        let _: sqlx::postgres::PgQueryResult = sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(pool)
            .await
            .map_err(|e| Error::InitError(format!("Failed to create table '{table_name}': {e}")))?;

        info!("Ensured table '{table_name}' exists with payload type {payload_type}");
        Ok(())
    }

    async fn process_messages(
        &self,
        topic: &TopicMetadata,
        metadata: &MessagesMetadata,
        mut messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let pool = self.get_pool()?;
        let writer = self.writer.as_ref().ok_or(Error::InvalidState)?;
        let chunk_size = match writer {
            Writer::Envelope(writer) => writer.batch_size,
            Writer::Rows(_) => self.config.batch_size.unwrap_or(100).max(1) as usize,
        };
        if self.config.write_mode == WriteMode::Cdc
            && messages
                .windows(2)
                .any(|pair| pair[0].offset >= pair[1].offset)
        {
            return Err(Error::InvalidRecordValue(
                "CDC offsets must increase within each partition batch".into(),
            ));
        }
        let mut last_error = None;
        let mut processed = 0;
        for chunk in messages.chunks_mut(chunk_size) {
            let result = match writer {
                Writer::Envelope(writer) => writer.write(self, pool, topic, metadata, chunk).await,
                Writer::Rows(writer) => writer.write(self, pool, topic, metadata, chunk).await,
            };
            match result {
                Ok(()) => processed += chunk.len() as u64,
                Err(error) => {
                    let _: u64 = self
                        .insertion_errors
                        .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                    error!(
                        first_offset = chunk[0].offset,
                        last_offset = chunk[chunk.len() - 1].offset,
                        "PostgreSQL sink connector ID: {} failed to write chunk: {error}",
                        self.id
                    );
                    if last_error
                        .as_ref()
                        .is_none_or(|previous: &Error| !previous.is_permanent())
                    {
                        last_error = Some(error);
                    }
                    if self.at_least_once {
                        break;
                    }
                }
            }
        }
        let _: u64 = self
            .messages_processed
            .fetch_add(processed, Ordering::Relaxed);
        if self.verbose {
            info!(
                "PostgreSQL sink connector ID: {} processed {processed} messages",
                self.id
            );
        } else {
            debug!(
                "PostgreSQL sink connector ID: {} processed {processed} messages",
                self.id
            );
        }
        last_error.map_or(Ok(()), Err)
    }

    async fn write_with_retry<F, T>(&self, mut write: F) -> Result<(), Error>
    where
        F: FnMut() -> T,
        T: Future<Output = Result<(), sqlx::Error>>,
    {
        let mut attempt = 1;
        loop {
            match write().await {
                Ok(()) => return Ok(()),
                Err(error) if is_transient_error(&error) => {
                    if attempt >= self.get_max_retries() {
                        return Err(Error::CannotStoreData(format!(
                            "PostgreSQL write failed after {attempt} attempts: {error}"
                        )));
                    }
                    warn!(
                        "PostgreSQL sink connector ID: {} retrying after attempt {attempt}: {error}",
                        self.id
                    );
                    tokio::time::sleep(self.retry_delay.saturating_mul(attempt)).await;
                    attempt += 1;
                }
                Err(error) => {
                    return Err(Error::InvalidRecordValue(format!(
                        "PostgreSQL rejected write: {error}"
                    )));
                }
            }
        }
    }

    fn get_pool(&self) -> Result<&Pool<Postgres>, Error> {
        self.pool
            .as_ref()
            .ok_or_else(|| Error::InitError("Database not connected".into()))
    }

    fn get_max_retries(&self) -> u32 {
        self.config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES)
    }
}

impl PostgresSinkConfig {
    async fn writer(&self, pool: &Pool<Postgres>) -> Result<Writer, Error> {
        let table = self.table(&self.target_table)?;
        if self.columns.is_empty() {
            Ok(Writer::Envelope(EnvelopeWriter::new(self, &table)))
        } else {
            Ok(Writer::Rows(RowWriter::open(self, &table, pool).await?))
        }
    }

    fn validate(&self) -> Result<(), Error> {
        let _: String = self.table(&self.target_table)?;
        if self.max_connections == Some(0) {
            return Err(Error::InvalidConfigValue(
                "max_connections must be positive".into(),
            ));
        }
        if self.write_mode != WriteMode::Cdc
            && (self.source_table.is_some()
                || self.source_schema.is_some()
                || self.checkpoint_table.is_some())
        {
            return Err(Error::InvalidConfigValue(
                "source_table, source_schema and checkpoint_table require write_mode = cdc".into(),
            ));
        }
        if self.columns.is_empty() {
            if !self.key_columns.is_empty()
                || matches!(self.write_mode, WriteMode::Cdc | WriteMode::Upsert)
            {
                return Err(Error::InvalidConfigValue(
                    "key_columns, cdc and upsert require a nonempty columns list".into(),
                ));
            }
            return Ok(());
        }
        if self.auto_create_table == Some(true) {
            return Err(Error::InvalidConfigValue(
                "provision the destination table before configuring columns".into(),
            ));
        }
        RowWriter::validate_config(self)
    }

    fn table(&self, name: &str) -> Result<String, Error> {
        let quoted = quote_identifier(name)?;
        match &self.target_schema {
            Some(schema) => Ok(format!("{}.{quoted}", quote_identifier(schema)?)),
            None => Ok(quoted),
        }
    }
}

fn parse_timestamp(micros: u64) -> DateTime<Utc> {
    i64::try_from(micros)
        .ok()
        .and_then(DateTime::from_timestamp_micros)
        .unwrap_or_else(Utc::now)
}

async fn execute_write(
    query: Query<'_, Postgres, PgArguments>,
    pool: &Pool<Postgres>,
) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    let result = query.execute(&mut *connection).await.map(|_| ());
    finish_write(connection, result)
}

fn finish_write(
    mut connection: PoolConnection<Postgres>,
    result: Result<(), sqlx::Error>,
) -> Result<(), sqlx::Error> {
    if result.as_ref().is_err_and(reconnect_after_error) {
        connection.close_on_drop();
    }
    result
}

fn reconnect_after_error(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Io(_))
        || error
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::code)
            .is_some_and(|code| {
                code.starts_with("08")
                    || matches!(
                        code.as_ref(),
                        "25006" | "25P03" | "57P01" | "57P02" | "57P03"
                    )
            })
}

fn is_transient_error(e: &sqlx::Error) -> bool {
    if reconnect_after_error(e) || matches!(e, sqlx::Error::PoolTimedOut) {
        return true;
    }
    let sqlx::Error::Database(db_err) = e else {
        return false;
    };
    db_err.code().is_some_and(|code| {
        code.starts_with("53")
            || code.starts_with("58")
            || matches!(code.as_ref(), "40001" | "40P01" | "55P03" | "57014")
    })
}

fn quote_identifier(name: &str) -> Result<String, Error> {
    if name.is_empty() {
        return Err(Error::InitError(
            "PostgreSQL identifier cannot be empty".to_string(),
        ));
    }
    if name.contains('\0') {
        return Err(Error::InitError(
            "PostgreSQL identifier cannot contain null characters".to_string(),
        ));
    }
    let escaped = name.replace('"', "\"\"");
    Ok(format!("\"{escaped}\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_cdc_sink_when_opened_without_delivery_guarantee_should_refuse_before_connecting() {
        extern "C" fn log(
            _level: u8,
            _target: *const u8,
            _len: usize,
            _message: *const u8,
            _message_len: usize,
        ) {
        }
        let config =
            br#"{"connection_string":"invalid","target_table":"items","write_mode":"cdc"}"#;
        let mut container = iggy_connector_sdk::sink::SinkContainer::new(1);
        #[expect(
            unsafe_code,
            reason = "The config buffer outlives the synchronous FFI call"
        )]
        let status =
            unsafe { container.open(1, config.as_ptr(), config.len(), log, PostgresSink::new) };
        assert_eq!(
            status,
            iggy_connector_sdk::sink::SinkCallStatus::PermanentFailure.code()
        );
    }

    fn test_config() -> PostgresSinkConfig {
        PostgresSinkConfig {
            connection_string: SecretString::from("postgres://localhost/db"),
            target_table: "messages".to_string(),
            target_schema: None,
            write_mode: WriteMode::Insert,
            columns: Vec::new(),
            key_columns: Vec::new(),
            source_table: None,
            source_schema: None,
            checkpoint_table: None,
            batch_size: Some(100),
            max_connections: None,
            auto_create_table: None,
            include_metadata: None,
            include_checksum: None,
            include_origin_timestamp: None,
            payload_format: None,
            verbose_logging: None,
            max_retries: None,
            retry_delay: None,
        }
    }

    #[test]
    fn given_invalid_json_when_consumed_should_report_failure_without_counting_success() {
        let runtime = tokio::runtime::Runtime::new().expect("Failed to create test runtime");
        runtime.block_on(async {
            let mut config = test_config();
            config.payload_format = Some("json".to_string());
            let pool = PgPoolOptions::new()
                .connect_lazy(config.connection_string.expose_secret())
                .expect("Failed to configure lazy test pool");
            let mut sink = PostgresSink::new(1, config);
            sink.pool = Some(pool);
            sink.writer = Some(sink.config.writer(sink.get_pool().unwrap()).await.unwrap());
            let result = sink
                .consume(
                    &TopicMetadata {
                        stream: "events".to_string(),
                        topic: "messages".to_string(),
                    },
                    MessagesMetadata {
                        partition_id: 0,
                        current_offset: 0,
                        schema: iggy_connector_sdk::Schema::Raw,
                    },
                    vec![ConsumedMessage {
                        id: 1,
                        offset: 0,
                        checksum: 0,
                        timestamp: 0,
                        origin_timestamp: 0,
                        headers: None,
                        payload: iggy_connector_sdk::Payload::Raw(b"invalid JSON".to_vec()),
                    }],
                )
                .await;
            assert!(
                matches!(result, Err(Error::InvalidJsonPayload)),
                "{result:?}"
            );

            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 0);
            assert_eq!(sink.insertion_errors.load(Ordering::Relaxed), 1);
        });
    }

    #[test]
    fn given_zero_batch_size_should_consume_empty_batch() {
        let runtime = tokio::runtime::Runtime::new().expect("Failed to create test runtime");
        runtime.block_on(async {
            let mut config = test_config();
            config.batch_size = Some(0);
            let pool = PgPoolOptions::new()
                .connect_lazy(config.connection_string.expose_secret())
                .expect("Failed to configure lazy test pool");
            let mut sink = PostgresSink::new(1, config);
            sink.pool = Some(pool);
            sink.writer = Some(sink.config.writer(sink.get_pool().unwrap()).await.unwrap());

            sink.consume(
                &TopicMetadata {
                    stream: "events".to_string(),
                    topic: "messages".to_string(),
                },
                MessagesMetadata {
                    partition_id: 0,
                    current_offset: 0,
                    schema: iggy_connector_sdk::Schema::Raw,
                },
                Vec::new(),
            )
            .await
            .expect("An empty batch must succeed with a zero batch-size setting");
        });
    }

    #[test]
    fn given_json_format_should_return_json() {
        assert_eq!(
            PayloadFormat::from_config(Some("json")),
            PayloadFormat::Json
        );
        assert_eq!(
            PayloadFormat::from_config(Some("jsonb")),
            PayloadFormat::Json
        );
        assert_eq!(
            PayloadFormat::from_config(Some("JSON")),
            PayloadFormat::Json
        );
    }

    #[test]
    fn given_text_format_should_return_text() {
        assert_eq!(
            PayloadFormat::from_config(Some("text")),
            PayloadFormat::Text
        );
        assert_eq!(
            PayloadFormat::from_config(Some("TEXT")),
            PayloadFormat::Text
        );
    }

    #[test]
    fn given_bytea_or_unknown_format_should_return_bytea() {
        assert_eq!(
            PayloadFormat::from_config(Some("bytea")),
            PayloadFormat::Bytea
        );
        assert_eq!(
            PayloadFormat::from_config(Some("unknown")),
            PayloadFormat::Bytea
        );
        assert_eq!(PayloadFormat::from_config(None), PayloadFormat::Bytea);
    }

    #[test]
    fn given_payload_format_should_return_correct_sql_type() {
        assert_eq!(PayloadFormat::Bytea.sql_type(), "BYTEA");
        assert_eq!(PayloadFormat::Json.sql_type(), "JSONB");
        assert_eq!(PayloadFormat::Text.sql_type(), "TEXT");
    }

    #[test]
    fn given_microseconds_should_parse_timestamp_correctly() {
        let micros: u64 = 1_767_225_600_000_000; // 2026-01-01 00:00:00 UTC
        let dt = parse_timestamp(micros);

        assert_eq!(dt.timestamp(), 1_767_225_600);
    }

    #[test]
    fn given_default_config_should_use_default_retries() {
        let sink = PostgresSink::new(1, test_config());
        assert_eq!(sink.get_max_retries(), DEFAULT_MAX_RETRIES);
    }

    #[test]
    fn given_custom_retries_should_use_custom_value() {
        let mut config = test_config();
        config.max_retries = Some(5);
        let sink = PostgresSink::new(1, config);
        assert_eq!(sink.get_max_retries(), 5);
    }

    #[test]
    fn given_default_config_should_use_default_retry_delay() {
        let sink = PostgresSink::new(1, test_config());
        assert_eq!(sink.retry_delay, Duration::from_secs(1));
    }

    #[test]
    fn given_custom_retry_delay_should_parse_humantime() {
        let mut config = test_config();
        config.retry_delay = Some("500ms".to_string());
        let sink = PostgresSink::new(1, config);
        assert_eq!(sink.retry_delay, Duration::from_millis(500));
    }

    #[test]
    fn given_verbose_logging_enabled_should_set_verbose_flag() {
        let mut config = test_config();
        config.verbose_logging = Some(true);
        let sink = PostgresSink::new(1, config);
        assert!(sink.verbose);
    }

    #[test]
    fn given_verbose_logging_disabled_should_not_set_verbose_flag() {
        let sink = PostgresSink::new(1, test_config());
        assert!(!sink.verbose);
    }

    #[test]
    fn given_invalid_row_configuration_when_opening_should_fail_before_database_access() {
        let config = test_config();
        for patch in [
            serde_json::json!({"max_connections":0}),
            serde_json::json!({"write_mode":"upsert"}),
            serde_json::json!({"columns":["id"],"write_mode":"upsert"}),
            serde_json::json!({"columns":["a","a"]}),
            serde_json::json!({"columns":["id"],"key_columns":["missing"],"write_mode":"ignore"}),
            serde_json::json!({"columns":["id"],"auto_create_table":true}),
            serde_json::json!({"source_schema":"public"}),
            serde_json::json!({"write_mode":"cdc","columns":["id"],"key_columns":["id"]}),
        ] {
            let mut value = serde_json::to_value(&config).unwrap();
            value
                .as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            let candidate: PostgresSinkConfig = serde_json::from_value(value).unwrap();
            assert!(candidate.validate().is_err(), "{patch}");
        }
    }

    #[test]
    fn given_target_schema_when_quoting_should_keep_each_identifier_literal() {
        let mut config = test_config();
        config.target_schema = Some("schema.with.dots".to_owned());
        assert_eq!(config.table("a.b").unwrap(), "\"schema.with.dots\".\"a.b\"");
    }

    #[test]
    fn given_strict_insert_when_enabling_at_least_once_should_explain_conflict_behavior() {
        let mut sink = PostgresSink::new(1, test_config());
        assert!(matches!(
            sink.enable_at_least_once(),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn given_special_chars_in_identifier_should_escape() {
        let result = quote_identifier("table\"name").expect("Failed to quote");
        assert_eq!(result, "\"table\"\"name\"");
    }

    #[test]
    fn given_empty_identifier_should_fail() {
        let result = quote_identifier("");
        assert!(result.is_err());
    }

    #[test]
    fn given_null_char_in_identifier_should_fail() {
        let result = quote_identifier("table\0name");
        assert!(result.is_err());
    }

    #[test]
    fn given_normal_identifier_should_quote() {
        let result = quote_identifier("my_table").expect("Failed to quote");
        assert_eq!(result, "\"my_table\"");
    }

    #[test]
    fn given_identifier_with_spaces_should_quote() {
        let result = quote_identifier("my table").expect("Failed to quote");
        assert_eq!(result, "\"my table\"");
    }

    #[test]
    fn given_identifier_with_sql_injection_should_escape() {
        let result = quote_identifier("messages\"; DROP TABLE users; --").expect("Failed to quote");
        assert_eq!(result, "\"messages\"\"; DROP TABLE users; --\"");
    }
}
