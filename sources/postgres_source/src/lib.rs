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

//! Polls PostgreSQL tables or streams logical replication changes into Iggy.

use std::collections::HashMap;
use std::fmt::Write;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use humantime::Duration as HumanDuration;
use iggy_common::{DateTime, Utc};
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source,
    source::SourceBatchResult, source_connector,
};
use pgvector::{HalfVector, SparseVector, Vector};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use sqlx::postgres::types::{Oid, PgInterval, PgTimeTz};
use sqlx::postgres::{
    PgConnectOptions, PgPoolOptions, PgQueryResult, PgRow, PgValueFormat, PgValueRef,
};
use sqlx::types::{BigDecimal, JsonRawValue};
use sqlx::{
    Column, Decode, Executor, PgConnection, Pool, Postgres, Row, SqlSafeStr, Statement,
    Transaction, Type, TypeInfo, ValueRef,
};
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

mod pgoutput;

source_connector!(PostgresSource);

const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_RETRY_DELAY: &str = "1s";
const ACK_BATCH_TIMEOUT: Duration = Duration::from_secs(10);
const ACK_STATEMENT_TIMEOUT: Duration = Duration::from_secs(9);
const _: () = assert!(ACK_STATEMENT_TIMEOUT.as_nanos() < ACK_BATCH_TIMEOUT.as_nanos());
const MAX_CONSECUTIVE_PROCESS_FAILURES: u32 = 3;
const MAX_CONSECUTIVE_ADVANCE_FAILURES: u32 = 3;
const MIN_CDC_POSTGRES_VERSION_NUM: i32 = 110_000;
const NUMERIC_NAN_SIGN: u16 = 0xC000;
const NUMERIC_POSITIVE_INFINITY_SIGN: u16 = 0xD000;
const NUMERIC_NEGATIVE_INFINITY_SIGN: u16 = 0xF000;
const LSN_WITHIN_WAL: &str = "SELECT $1::text::pg_lsn <= CASE WHEN pg_is_in_recovery()
    THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END";
const ROW_VERSION_COLUMN: &str = "__iggy_row_version";

/// Stages PostgreSQL rows and advances the cursor after acknowledgement.
#[derive(Debug)]
pub struct PostgresSource {
    id: u32,
    pool: Option<Pool<Postgres>>,
    cdc_identity: Option<Uuid>,
    cdc_binding: Option<CdcBinding>,
    vector_types: HashMap<Oid, String>,
    config: PostgresSourceConfig,
    unreadable_cdc_checkpoint: bool,
    state: Mutex<State>,
    pending_batch: Mutex<Option<PendingBatch>>,
    consecutive_process_failures: AtomicU32,
    consecutive_advance_failures: AtomicU32,
    verbose: bool,
    retry_delay: Duration,
    poll_interval: Duration,
    backlog_interval: Duration,
    backlog: AtomicBool,
}

/// Runtime configuration for polling or logical replication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresSourceConfig {
    /// PostgreSQL connection URL, including authentication details.
    #[serde(serialize_with = "iggy_common::serde_secret::serialize_secret")]
    pub connection_string: SecretString,
    /// Selects `polling` queries or `cdc` logical replication.
    pub mode: String,
    /// Table names to poll or filter from the change stream.
    pub tables: Vec<String>,
    /// Delay between polls when caught up.
    pub poll_interval: Option<String>,
    /// Delay between polls while full batches indicate a backlog.
    pub backlog_poll_interval: Option<String>,
    /// Row limit for polling or change count requested from the replication slot.
    pub batch_size: Option<u32>,
    /// Column used to order rows and resume polling.
    pub tracking_column: Option<String>,
    /// Starting cursor for tables without a saved offset.
    pub initial_offset: Option<String>,
    /// Upper bound on open connections in the database pool.
    pub max_connections: Option<u32>,
    /// Optional SQL projection for polling.
    pub custom_query: Option<String>,
    /// Convert column names to snake case when building the payload.
    pub snake_case_columns: Option<bool>,
    /// Include table and operation details in the emitted record.
    pub include_metadata: Option<bool>,
    /// Logical replication slot that tracks acknowledged changes.
    pub replication_slot: Option<String>,
    /// Operation names to forward from the change stream.
    pub capture_operations: Option<Vec<String>>,
    /// Decoder to use with the replication slot.
    pub cdc_backend: Option<CdcBackend>,
    /// Existing publication required by `pgoutput`.
    pub publication: Option<String>,
    /// Permit creating a missing slot for a new checkpoint.
    pub create_replication_slot: Option<bool>,
    /// Delete acknowledged rows instead of leaving them in the source table.
    pub delete_after_read: Option<bool>,
    /// Flag column set after successful delivery.
    pub processed_column: Option<String>,
    /// Row identifier used for cleanup after acknowledgement.
    pub primary_key_column: Option<String>,
    /// Read message bytes from this column instead of serializing the record.
    pub payload_column: Option<String>,
    /// Controls how a row or payload column is encoded.
    pub payload_format: Option<String>,
    /// Preserve raw JSON numbers without a floating-point conversion.
    #[serde(default)]
    pub json_as_raw: bool,
    /// Enable per-batch progress logs.
    pub verbose_logging: Option<bool>,
    /// Attempt limit for transient database failures.
    pub max_retries: Option<u32>,
    /// Base delay multiplied by the number of failed attempts.
    pub retry_delay: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum PayloadFormat {
    #[default]
    Json,
    Bytea,
    Text,
    JsonDirect,
    Row,
}

impl PayloadFormat {
    fn from_config(s: Option<&str>) -> Self {
        match s.map(str::to_lowercase).as_deref() {
            Some("bytea" | "raw") => Self::Bytea,
            Some("row") => Self::Row,
            Some("text") => Self::Text,
            Some("json_direct" | "jsonb" | "jsonb_direct") => Self::JsonDirect,
            _ => Self::Json,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    last_poll_time: DateTime<Utc>,
    tracking_offsets: HashMap<String, String>,
    processed_rows: u64,
    #[serde(default)]
    pending_operations: Vec<PendingOperation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cdc_identity: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cdc_binding: Option<CdcBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct CdcBinding {
    host: String,
    port: u16,
    socket: Option<std::path::PathBuf>,
    database: String,
    slot: String,
    plugin: String,
    publication: Option<String>,
    #[serde(default)]
    history: Option<WalHistory>,
}

impl CdcBinding {
    fn changed_fields(&self, current: &Self) -> Vec<&'static str> {
        [
            ("host", self.host != current.host),
            ("port", self.port != current.port),
            ("socket", self.socket != current.socket),
            ("database", self.database != current.database),
            ("slot", self.slot != current.slot),
            ("plugin", self.plugin != current.plugin),
            ("publication", self.publication != current.publication),
        ]
        .into_iter()
        .filter_map(|(name, changed)| changed.then_some(name))
        .collect()
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct WalHistory {
    system_identifier: i64,
    timeline: i64,
}

impl WalHistory {
    async fn read(connection: &mut PgConnection) -> Result<Self, sqlx::Error> {
        let (system_identifier, timeline): (i64, Option<i64>) = sqlx::query_as(
            "SELECT system_identifier, CASE WHEN NOT pg_is_in_recovery() THEN
                 ('x' || left(pg_walfile_name(pg_current_wal_insert_lsn()), 8))::bit(32)::bigint
             ELSE (SELECT checkpoint.timeline_id::bigint
                   FROM pg_catalog.pg_control_checkpoint() checkpoint, pg_catalog.pg_stat_wal_receiver receiver
                   WHERE receiver.status = 'streaming'
                     AND checkpoint.timeline_id = receiver.receive_start_tli
                     AND checkpoint.timeline_id = receiver.received_tli
                     AND pg_last_wal_replay_lsn() BETWEEN greatest(checkpoint.redo_lsn, receiver.receive_start_lsn)
                                                      AND pg_last_wal_receive_lsn())
             END FROM pg_catalog.pg_control_system()",
        )
        .fetch_one(connection)
        .await?;
        let timeline = timeline.ok_or_else(|| sqlx::Error::Protocol(
            "Cannot verify the standby WAL timeline. Connect to the writer, or use a streaming standby with visible WAL receiver statistics after replay reaches its checkpoint and streaming start.".into()
        ))?;
        Ok(Self {
            system_identifier,
            timeline,
        })
    }

    fn message_namespace(self, endpoint: Uuid) -> Uuid {
        let cluster = Uuid::new_v5(&endpoint, &self.system_identifier.to_be_bytes());
        Uuid::new_v5(&cluster, &self.timeline.to_be_bytes())
    }

    fn verify(self, current: Self) -> Result<(), sqlx::Error> {
        if self != current {
            return Err(sqlx::Error::Protocol(format!(
                "PostgreSQL WAL history changed from system {} timeline {} to system {} timeline {}. Restore the original history or reseed the destination and start with fresh checkpoints.",
                self.system_identifier, self.timeline, current.system_identifier, current.timeline
            )));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct PolledBatch {
    backlog: bool,
    messages: Vec<ProducedMessage>,
    pending: Option<PendingBatch>,
}

#[derive(Debug, Clone)]
struct PendingBatch {
    state: State,
    acknowledged: bool,
    retiring_operations: bool,
    operations_checkpointed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum PendingOperation {
    ProcessRows {
        table: String,
        ids: Vec<String>,
        tracking_boundary: Option<String>,
        #[serde(default)]
        target: Option<CleanupTarget>,
        #[serde(default)]
        row_versions: Vec<String>,
    },
    AdvanceReplicationSlot {
        lsn: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CleanupTarget {
    key_column: String,
    tracking_column: String,
    action: CleanupAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum CleanupAction {
    Delete,
    MarkProcessed { column: String },
}

#[derive(Debug, Serialize, Deserialize)]
struct DatabaseRecord {
    table_name: String,
    operation_type: String,
    timestamp: DateTime<Utc>,
    data: serde_json::Value,
    old_data: Option<serde_json::Value>,
}

#[derive(Clone, Copy)]
struct RowProcessingConfig<'a> {
    table: &'a str,
    payload_format: PayloadFormat,
    payload_col: &'a str,
    snake_case_columns: bool,
    include_metadata: bool,
}

struct ProcessedRow {
    message: ProducedMessage,
    max_offset: Option<String>,
    row_pk: Option<String>,
    row_version: Option<String>,
}

const CONNECTOR_NAME: &str = "PostgreSQL source";

impl PostgresSource {
    /// Construct a source and restore any saved polling or replication checkpoint.
    pub fn new(
        id: u32,
        mut config: PostgresSourceConfig,
        checkpoint: Option<ConnectorState>,
    ) -> Self {
        config.payload_column = config.payload_column.filter(|column| !column.is_empty());
        let verbose = config.verbose_logging.unwrap_or(false);
        let has_cdc_checkpoint = config.mode == "cdc" && checkpoint.is_some();
        let restored_state = checkpoint
            .and_then(|s| s.deserialize::<State>(CONNECTOR_NAME, id))
            .inspect(|s| {
                info!(
                    "Restored state for {CONNECTOR_NAME} connector with ID: {id}. \
                     Tracking offsets: {:?}, processed rows: {}",
                    s.tracking_offsets, s.processed_rows
                );
            });
        let unreadable_cdc_checkpoint = has_cdc_checkpoint && restored_state.is_none();
        let state = restored_state.unwrap_or_else(|| State {
            last_poll_time: Utc::now(),
            tracking_offsets: HashMap::new(),
            processed_rows: 0,
            cdc_identity: None,
            cdc_binding: None,
            pending_operations: Vec::new(),
        });
        let pending_batch = (!state.pending_operations.is_empty()).then(|| PendingBatch {
            state: state.clone(),
            acknowledged: true,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        let delay_str = config.retry_delay.as_deref().unwrap_or(DEFAULT_RETRY_DELAY);
        let retry_delay = HumanDuration::from_str(delay_str)
            .map_or_else(|_| Duration::from_secs(1), std::convert::Into::into);
        let interval_str = config.poll_interval.as_deref().unwrap_or("10s");
        let poll_interval = HumanDuration::from_str(interval_str)
            .map_or_else(|_| Duration::from_secs(10), std::convert::Into::into);
        let backlog_interval = config
            .backlog_poll_interval
            .as_deref()
            .and_then(|value| HumanDuration::from_str(value).ok())
            .map_or(poll_interval, Duration::from);
        Self {
            backlog_interval,
            backlog: AtomicBool::new(false),
            id,
            pool: None,
            cdc_identity: None,
            cdc_binding: None,
            vector_types: HashMap::new(),
            config,
            unreadable_cdc_checkpoint,
            state: Mutex::new(state),
            pending_batch: Mutex::new(pending_batch),
            consecutive_process_failures: AtomicU32::new(0),
            consecutive_advance_failures: AtomicU32::new(0),
            verbose,
            retry_delay,
            poll_interval,
        }
    }

    fn serialize_state(&self, state: &State) -> Option<ConnectorState> {
        ConnectorState::serialize(state, CONNECTOR_NAME, self.id)
    }
}

#[async_trait]
impl Source for PostgresSource {
    async fn open(&mut self) -> Result<(), Error> {
        if self.unreadable_cdc_checkpoint {
            return Err(Error::InitError("Cannot decode the PostgreSQL CDC checkpoint. Restore a readable checkpoint before opening the slot".into()));
        }
        info!(
            "Opening PostgreSQL source connector with ID: {}. Mode: {}, Tables: {:?}",
            self.id, self.config.mode, self.config.tables
        );

        if self.config.delete_after_read.unwrap_or(false) && self.config.processed_column.is_some()
        {
            warn!(
                "PostgreSQL source connector ID: {} has both delete_after_read and \
                 processed_column configured; delete_after_read takes precedence",
                self.id
            );
        }
        self.connect().await?;
        self.vector_types = sqlx::query_as::<_, (Oid,String)>(
            "SELECT t.oid, t.typname::text FROM pg_catalog.pg_type t
             JOIN pg_catalog.pg_depend d ON d.objid=t.oid AND d.classid='pg_catalog.pg_type'::regclass
             JOIN pg_catalog.pg_extension e ON e.oid=d.refobjid AND d.refclassid='pg_catalog.pg_extension'::regclass
             WHERE d.deptype='e' AND e.extname='vector' AND t.typname IN ('vector','halfvec','sparsevec')"
        )
        .fetch_all(self.get_pool()?)
        .await
        .map_err(|error| Error::InitError(format!("Failed to inspect pgvector types: {error}")))?.into_iter().collect();

        validate_payload_format(self.config.payload_format.as_deref())?;
        if self.config.json_as_raw
            && matches!(
                self.payload_format(),
                PayloadFormat::Bytea | PayloadFormat::Text
            )
        {
            return Err(Error::InvalidConfigValue(
                "json_as_raw requires JSON output".into(),
            ));
        }
        if self.payload_format() == PayloadFormat::Row && self.config.payload_column.is_some() {
            return Err(Error::InvalidConfigValue(
                "payload_format = 'row' requires a whole-row polling query".into(),
            ));
        }

        match self.config.mode.as_str() {
            "cdc" => {
                self.open_cdc().await?;
            }
            "polling" => {
                if self.config.json_as_raw && self.config.payload_column.is_none() {
                    return Err(Error::InvalidConfigValue("json_as_raw in polling mode requires a JSON payload_column to preserve exact decimals".into()));
                }
                if self
                    .state
                    .get_mut()
                    .pending_operations
                    .iter()
                    .any(|op| matches!(op, PendingOperation::AdvanceReplicationSlot { .. }))
                {
                    return Err(Error::InitError(
                        "Restore CDC mode to finish the checkpointed replication slot advance"
                            .into(),
                    ));
                }
                self.validate_pending_cleanup()?;
                self.validate_polling_keys().await?;
                info!(
                    "PostgreSQL polling mode enabled for connector ID: {}",
                    self.id
                );
                info!("Poll interval: {:?}", self.poll_interval);
            }
            _ => {
                return Err(Error::InitError(format!(
                    "Invalid mode '{}'. Supported modes: 'polling', 'cdc'",
                    self.config.mode
                )));
            }
        }

        info!(
            "PostgreSQL source connector with ID: {} opened successfully",
            self.id
        );
        Ok(())
    }

    async fn poll(&self) -> Result<ProducedMessages, Error> {
        let schema = match self.payload_format() {
            PayloadFormat::Bytea => Schema::Raw,
            PayloadFormat::Text => Schema::Text,
            _ if self.config.json_as_raw => Schema::Raw,
            PayloadFormat::JsonDirect | PayloadFormat::Json | PayloadFormat::Row => Schema::Json,
        };

        self.advance_acknowledged_slot().await?;
        {
            let pending = self.pending_batch.lock().await;
            if let Some(pending) = pending
                .as_ref()
                .filter(|pending| pending.retiring_operations)
            {
                let state = self.serialize_state(&pending.state).ok_or_else(|| {
                    Error::Serialization("failed to serialize PostgreSQL source state".to_string())
                })?;
                return Ok(ProducedMessages {
                    schema,
                    messages: Vec::new(),
                    state: Some(state),
                });
            }
        }

        let interval = if self.backlog.swap(false, Ordering::Relaxed) {
            self.backlog_interval
        } else {
            self.poll_interval
        };
        if !interval.is_zero() {
            tokio::time::sleep(interval).await;
        }

        {
            let pending = self.pending_batch.lock().await;
            if let Some(pending) = pending.as_ref() {
                if !pending.acknowledged {
                    error!(
                        "PostgreSQL source connector ID: {} was polled while a batch was still in flight",
                        self.id
                    );
                    return Err(Error::InvalidState);
                }
                return Ok(ProducedMessages {
                    schema,
                    messages: Vec::new(),
                    state: None,
                });
            }
        }

        let polled = match self.config.mode.as_str() {
            "polling" => self.poll_tables().await?,
            "cdc" => self.poll_cdc().await?,
            _ => {
                error!("Invalid mode: {}", self.config.mode);
                return Err(Error::InvalidConfig);
            }
        };

        let processed_rows = self.state.lock().await.processed_rows;
        if self.verbose {
            info!(
                "PostgreSQL source connector ID: {} produced {} messages. Total processed: {}",
                self.id,
                polled.messages.len(),
                processed_rows
            );
        } else {
            debug!(
                "PostgreSQL source connector ID: {} produced {} messages. Total processed: {}",
                self.id,
                polled.messages.len(),
                processed_rows
            );
        }

        let persisted_state = polled
            .pending
            .as_ref()
            .filter(|pending| pending.operations_checkpointed)
            .map(|pending| {
                self.serialize_state(&pending.state).ok_or_else(|| {
                    Error::Serialization("failed to serialize PostgreSQL source state".to_string())
                })
            })
            .transpose()?;
        self.backlog.store(polled.backlog, Ordering::Relaxed);
        *self.pending_batch.lock().await = polled.pending;

        Ok(ProducedMessages {
            schema,
            messages: polled.messages,
            state: persisted_state,
        })
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the pending batch locked through the acknowledgement decision"
    )]
    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        let failures = self.consecutive_advance_failures.load(Ordering::Relaxed);
        if failures >= MAX_CONSECUTIVE_ADVANCE_FAILURES {
            return Err(Error::Connection(format!(
                "stopping PostgreSQL source connector ID {} after {failures} consecutive replication slot advance failures",
                self.id
            )));
        }
        if result == SourceBatchResult::Nack {
            self.backlog.store(false, Ordering::Relaxed);
            let mut pending = self.pending_batch.lock().await;
            if pending
                .as_ref()
                .is_some_and(|pending| !pending.acknowledged && !pending.retiring_operations)
            {
                let _: Option<_> = pending.take();
            }
            return Ok(());
        }

        {
            let mut pending = self.pending_batch.lock().await;
            if let Some(batch) = pending.as_mut()
                && matches!(
                    batch.state.pending_operations.as_slice(),
                    [PendingOperation::AdvanceReplicationSlot { .. }]
                )
            {
                batch.acknowledged = true;
                return Ok(());
            }
        }
        let Some(pending) = self.pending_batch.lock().await.as_ref().cloned() else {
            return Ok(());
        };

        let PendingBatch {
            mut state,
            operations_checkpointed,
            ..
        } = pending;
        let had_operations = !state.pending_operations.is_empty();
        let operations = std::mem::take(&mut state.pending_operations);
        let deadline = tokio::time::Instant::now() + ACK_BATCH_TIMEOUT;
        let failed_operations = self.apply_pending_operations(operations, deadline).await?;

        if failed_operations.is_empty() {
            *self.state.lock().await = state.clone();
            let mut slot = self.pending_batch.lock().await;
            if had_operations && operations_checkpointed {
                *slot = Some(PendingBatch {
                    state,
                    acknowledged: false,
                    retiring_operations: true,
                    operations_checkpointed: false,
                });
            } else {
                let _: Option<_> = slot.take();
            }
        } else {
            self.backlog.store(false, Ordering::Relaxed);
            state.pending_operations = failed_operations;
            *self.pending_batch.lock().await = Some(PendingBatch {
                state,
                acknowledged: true,
                retiring_operations: false,
                operations_checkpointed,
            });
        }

        Ok(())
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Report final counters while holding the state guard"
    )]
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(pool) = self.pool.take() {
            pool.close().await;
            info!(
                "PostgreSQL connection pool closed for connector ID: {}",
                self.id
            );
        }

        let state = self.state.lock().await;
        info!(
            "PostgreSQL source connector ID: {} closed. Total rows processed: {}",
            self.id, state.processed_rows
        );
        Ok(())
    }
}

impl PostgresSource {
    async fn connect(&mut self) -> Result<(), Error> {
        let max_connections = self.config.max_connections.unwrap_or(10);
        let redacted = redact_connection_string(self.config.connection_string.expose_secret());
        let connect_options = PgConnectOptions::from_str(
            self.config.connection_string.expose_secret(),
        )
        .map_err(|e| Error::InitError(format!("Invalid PostgreSQL connection string: {e}")))?;

        info!("Connecting to PostgreSQL with max {max_connections} connections: {redacted}");

        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect_with(connect_options)
            .await
            .map_err(|e| Error::InitError(format!("Failed to connect to PostgreSQL: {e}")))?;

        let _: PgQueryResult = sqlx::query("SELECT 1")
            .execute(&pool)
            .await
            .map_err(|e| Error::InitError(format!("Database connectivity test failed: {e}")))?;

        self.pool = Some(pool);
        info!("Connected to PostgreSQL database with {max_connections} max connections");
        Ok(())
    }

    async fn validate_polling_keys(&self) -> Result<(), Error> {
        let tracking = self.tracking_column();
        let cleanup = self.cleanup_key_column();
        if let Some(query) = &self.config.custom_query {
            self.validate_custom_query(query)?;
        }
        for table in &self.config.tables {
            if self.uses_tracking_cursor() {
                self.validate_unique_key(table, "Tracking column", tracking)
                    .await?;
            }
            if self.separate_cleanup_key() {
                self.validate_unique_key(table, "Cleanup key", cleanup)
                    .await?;
            }
            self.validate_polling_projection(table).await?;
        }
        Ok(())
    }

    async fn validate_polling_projection(&self, table: &str) -> Result<(), Error> {
        let offset = self.state.lock().await.tracking_offsets.get(table).cloned();
        let query = self.polling_query(
            table,
            offset.as_deref().or(self.config.initial_offset.as_deref()),
        )?;
        let statement = self
            .get_pool()?
            .prepare(sqlx::AssertSqlSafe(query).into_sql_str())
            .await
            .map_err(|error| {
                Error::InitError(format!("Invalid polling query for '{table}': {error}"))
            })?;
        if let Some(column) = &self.config.payload_column {
            let sql_type = statement
                .columns()
                .iter()
                .find(|field| field.name() == column)
                .ok_or_else(|| {
                    Error::InitError(format!(
                        "Polling query for {table} is missing payload column {column}"
                    ))
                })?
                .type_info();
            let compatible = match self.payload_format() {
                PayloadFormat::Json | PayloadFormat::Bytea => {
                    <Vec<u8> as Type<Postgres>>::compatible(sql_type)
                }
                PayloadFormat::Row => false,
                PayloadFormat::Text => <String as Type<Postgres>>::compatible(sql_type),
                PayloadFormat::JsonDirect => <JsonRawValue as Type<Postgres>>::compatible(sql_type),
            };
            if !compatible {
                return Err(Error::InitError(format!(
                    "Column '{table}.{column}' has PostgreSQL type {sql_type}, incompatible with payload_format {:?}",
                    self.payload_format()
                )));
            }
        }
        Ok(())
    }

    fn validate_pending_cleanup(&mut self) -> Result<(), Error> {
        let configured_target = self.cleanup_target();
        for operation in &self.state.get_mut().pending_operations {
            let PendingOperation::ProcessRows {
                ids,
                target,
                row_versions,
                ..
            } = operation
            else {
                continue;
            };

            if ids.is_empty() {
                continue;
            }
            let Some(target) = target else {
                return Err(Error::InitError(
                    "the restored PostgreSQL cleanup operation predates row-version safety; \
                     clear the connector state only after verifying the rows manually"
                        .to_string(),
                ));
            };
            if row_versions.len() != ids.len() {
                return Err(Error::InitError(
                    "the restored PostgreSQL cleanup operation has incomplete row-version data"
                        .to_string(),
                ));
            }
            if configured_target.as_ref() != Some(target) {
                return Err(Error::InitError(format!(
                    "the PostgreSQL cleanup configuration changed while acknowledged cleanup is \
                     pending; restore key '{}', tracking column '{}', and action {:?}",
                    target.key_column, target.tracking_column, target.action
                )));
            }
        }
        Ok(())
    }

    async fn validate_unique_key(
        &self,
        table: &str,
        key_kind: &str,
        column: &str,
    ) -> Result<(), Error> {
        let relation = quote_qualified_identifier(table)?;
        let unique: bool = sqlx::query_scalar(
            "WITH RECURSIVE types(oid) AS (
                 SELECT atttypid FROM pg_catalog.pg_attribute
                 WHERE attrelid = pg_catalog.to_regclass($1) AND attname = $2
                 UNION ALL
                 SELECT t.typbasetype FROM types JOIN pg_catalog.pg_type t ON t.oid = types.oid
                 WHERE t.typtype = 'd'
             ), candidates AS (
                 SELECT c.oid, c.opcfamily, c.opcintype,
                        CASE WHEN t.oid = c.opcintype THEN 0
                             WHEN t.typcategory = arg.typcategory AND arg.typispreferred THEN 1 ELSE 2 END AS priority
                 FROM types JOIN pg_catalog.pg_type t ON t.oid = types.oid
                 JOIN pg_catalog.pg_opclass c ON c.opcdefault
                 JOIN pg_catalog.pg_am am ON am.oid = c.opcmethod AND am.amname = 'btree'
                 JOIN pg_catalog.pg_type arg ON arg.oid = c.opcintype
                 WHERE t.typtype <> 'd' AND (arg.oid = t.oid OR EXISTS (
                     SELECT FROM pg_catalog.pg_cast WHERE castsource = t.oid AND casttarget = arg.oid
                         AND castmethod = 'b' AND castcontext = 'i'
                 ) OR arg.oid = CASE WHEN t.typelem <> 0 AND t.typlen = -1 THEN 'anyarray'::regtype
                                     WHEN t.typtype = 'e' THEN 'anyenum'::regtype
                                     WHEN t.typtype = 'r' THEN 'anyrange'::regtype
                                     WHEN t.typtype = 'm' THEN pg_catalog.to_regtype('pg_catalog.anymultirange')
                                     WHEN t.typtype = 'c' THEN 'record'::regtype END)
             ), default_equality AS (
                 SELECT eq.amopopr FROM candidates c JOIN pg_catalog.pg_amop eq
                     ON eq.amopfamily = c.opcfamily AND eq.amoplefttype = c.opcintype
                     AND eq.amoprighttype = c.opcintype AND eq.amopstrategy = 3
                 WHERE c.priority = (SELECT min(priority) FROM candidates)
             )
             SELECT EXISTS (SELECT FROM pg_catalog.pg_index idx
                 JOIN pg_catalog.pg_attribute attr ON attr.attrelid = idx.indrelid AND attr.attnum = idx.indkey[0]
                 JOIN pg_catalog.pg_opclass cl ON cl.oid = idx.indclass[0]
                 JOIN pg_catalog.pg_am am ON am.oid = cl.opcmethod AND am.amname = 'btree'
                 JOIN pg_catalog.pg_amop eq ON eq.amopfamily = cl.opcfamily AND eq.amopstrategy = 3
                     AND eq.amoplefttype = cl.opcintype AND eq.amoprighttype = cl.opcintype
                 WHERE idx.indrelid = pg_catalog.to_regclass($1) AND attr.attname = $2 AND attr.attnotnull
                     AND idx.indisunique AND idx.indisvalid AND idx.indpred IS NULL AND idx.indexprs IS NULL
                     AND idx.indnkeyatts = 1 AND idx.indcollation[0] = attr.attcollation
                     AND eq.amopopr = (SELECT min(amopopr) FROM default_equality HAVING count(*) = 1))",
        )
        .bind(relation)
        .bind(column)
        .fetch_one(self.get_pool()?)
        .await
        .map_err(|error| {
            Error::InitError(format!(
                "Failed to validate {key_kind} '{column}' for table '{table}': {error}"
            ))
        })?;
        if !unique {
            return Err(Error::InitError(format!(
                "{key_kind} '{column}' for table '{table}' must be a non-null column \
             backed by a valid single-column unique index with matching collation and equality"
            )));
        }
        Ok(())
    }

    async fn open_cdc(&mut self) -> Result<(), Error> {
        self.validate_cdc_server_version().await?;
        let backend = self.config.cdc_backend.unwrap_or_default();
        if self
            .config
            .batch_size
            .is_some_and(|size| size == 0 || size > i32::MAX as u32)
        {
            return Err(Error::InvalidConfigValue(
                "CDC batch_size must be between 1 and 2147483647".into(),
            ));
        }
        if self.config.payload_column.is_some()
            || !matches!(self.payload_format(), PayloadFormat::Json)
        {
            return Err(Error::InvalidConfigValue(
                "CDC emits JSON records. Use payload extraction in polling mode".into(),
            ));
        }
        validate_capture_operations(self.config.capture_operations.as_deref())?;
        if backend == CdcBackend::Builtin
            && self
                .config
                .capture_operations
                .as_ref()
                .is_some_and(|ops| ops.iter().any(|op| op == "TRUNCATE"))
        {
            return Err(Error::InvalidConfigValue(
                "TRUNCATE capture requires pgoutput".into(),
            ));
        }
        self.setup_cdc(backend).await?;
        info!(
            "PostgreSQL CDC mode enabled (backend: {backend:?}) for connector ID: {}",
            self.id
        );
        Ok(())
    }

    async fn setup_cdc(&mut self, backend: CdcBackend) -> Result<(), Error> {
        let pool = self.get_pool()?;

        self.validate_cdc_tables(pool, backend).await?;
        let slot_name = self.replication_slot();
        let plugin = backend.plugin();
        let mut transaction = pool
            .begin()
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
        let history = WalHistory::read(&mut transaction).await.map_err(|error| {
            Error::InitError(format!(
                "Failed to identify PostgreSQL WAL history: {error}"
            ))
        })?;
        let database: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&mut *transaction)
            .await
            .map_err(|error| {
                Error::InitError(format!("Failed to identify CDC database: {error}"))
            })?;
        let (endpoint_identity, binding) = self.cdc_endpoint(pool, &database, plugin, history)?;
        let state = self.state.lock().await;
        if state
            .pending_operations
            .iter()
            .any(|op| matches!(op, PendingOperation::ProcessRows { .. }))
        {
            return Err(Error::InitError(
                "Restore polling mode to finish pending row cleanup".into(),
            ));
        }
        let saved_history = state.cdc_binding.as_ref().and_then(|saved| saved.history);
        if let Some(saved_history) = saved_history {
            saved_history
                .verify(history)
                .map_err(|error| Error::InitError(error.to_string()))?;
        }
        if let Some(saved) = &state.cdc_binding {
            let changed = saved.changed_fields(&binding);
            if !changed.is_empty() {
                return Err(Error::InitError(format!(
                    "CDC checkpoint differs in {}. Restore the saved connection and publication settings",
                    changed.join(", ")
                )));
            }
        }
        let has_pending = !state.pending_operations.is_empty();
        let resume_slot = has_pending || state.cdc_identity.is_some();
        let identity = match state.cdc_identity {
            Some(saved) if saved == endpoint_identity => saved,
            _ => history.message_namespace(endpoint_identity),
        };
        if state.cdc_identity.is_some_and(|saved| saved != identity)
            || (has_pending && state.cdc_identity.is_none() && backend != CdcBackend::Builtin)
        {
            return Err(Error::InitError("Restore the original PostgreSQL database endpoint, slot, backend and publication for this checkpoint".into()));
        }
        let pending_lsn = state.pending_operations.iter().find_map(|op| match op {
            PendingOperation::AdvanceReplicationSlot { lsn } => Some(lsn.clone()),
            PendingOperation::ProcessRows { .. } => None,
        });
        drop(state);
        self.ensure_slot(
            &mut transaction,
            plugin,
            &database,
            resume_slot,
            pending_lsn,
        )
        .await?;
        transaction
            .commit()
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
        info!("PostgreSQL CDC setup completed. Slot: {slot_name}");
        if has_pending && saved_history.is_none() {
            warn!(
                connector_id = self.id,
                "The legacy CDC checkpoint has no WAL history. Replaying from the existing replication slot."
            );
            self.state.get_mut().pending_operations.clear();
            let _: Option<_> = self.pending_batch.get_mut().take();
        }
        self.cdc_identity = Some(identity);
        self.cdc_binding = Some(binding);
        Ok(())
    }

    fn cdc_endpoint(
        &self,
        pool: &Pool<Postgres>,
        database: &str,
        plugin: &str,
        history: WalHistory,
    ) -> Result<(Uuid, CdcBinding), Error> {
        let slot_name = self.replication_slot();
        let options = pool.connect_options();
        let identity_bytes = serde_json::to_vec(&(
            options.get_host(),
            options.get_port(),
            options.get_socket(),
            &database,
            slot_name,
            plugin,
            self.config.publication.as_deref(),
        ))
        .map_err(|error| Error::Serialization(error.to_string()))?;
        let endpoint_identity = Uuid::new_v5(&Uuid::NAMESPACE_URL, &identity_bytes);
        let binding = CdcBinding {
            host: options.get_host().to_owned(),
            port: options.get_port(),
            socket: options.get_socket().cloned(),
            database: database.to_owned(),
            slot: slot_name.to_owned(),
            plugin: plugin.to_owned(),
            publication: self.config.publication.clone(),
            history: Some(history),
        };
        Ok((endpoint_identity, binding))
    }

    async fn validate_cdc_tables(
        &self,
        pool: &Pool<Postgres>,
        backend: CdcBackend,
    ) -> Result<(), Error> {
        let wal_level: String = sqlx::query_scalar("SHOW wal_level")
            .fetch_one(pool)
            .await
            .map_err(|e| Error::InitError(format!("Failed to check WAL level: {e}")))?;

        if wal_level != "logical" {
            return Err(Error::InitError(
                "WAL level must be 'logical' for CDC. Please set wal_level = logical in postgresql.conf".to_string()
            ));
        }

        for table in &self.config.tables {
            let exists: bool = if let Some((schema, name)) = table.split_once('.') {
                sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
                     WHERE table_schema = $1 AND table_name = $2)",
                )
                .bind(schema)
                .bind(name)
                .fetch_one(pool)
                .await
            } else {
                sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = $1)",
                )
                .bind(table)
                .fetch_one(pool)
                .await
            }
            .map_err(|e| Error::InitError(format!("Failed to validate table '{table}': {e}")))?;

            // Not fatal - the table may just not exist yet (e.g. a migration
            // runs shortly after startup).
            if !exists {
                warn!(
                    "Configured table '{table}' does not exist yet. If this is unexpected, \
                     check config.tables for typos."
                );
            }
        }

        if backend == CdcBackend::Pgoutput {
            let publication = self.publication()?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM pg_publication WHERE pubname::text = $1)",
            )
            .bind(publication)
            .fetch_one(pool)
            .await
            .map_err(|error| Error::InitError(format!("Failed to inspect publication: {error}")))?;
            if !exists {
                return Err(Error::InitError(format!(
                    "Publication '{publication}' does not exist in this database"
                )));
            }
            let published: Vec<(String, String)> = sqlx::query_as(
                "SELECT schemaname::text, tablename::text FROM pg_catalog.pg_publication_tables WHERE pubname=$1",
            )
            .bind(publication)
            .fetch_all(pool)
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
            for table in &self.config.tables {
                if !published
                    .iter()
                    .any(|(schema, name)| table == name || table == &format!("{schema}.{name}"))
                {
                    warn!(
                        "Configured table '{table}' is absent from publication '{publication}'. Check the published leaf partitions or publish_via_partition_root"
                    );
                }
            }
        } else if self.config.publication.is_some() {
            return Err(Error::InvalidConfigValue(
                "publication requires cdc_backend = pgoutput".into(),
            ));
        }
        Ok(())
    }

    async fn ensure_slot(
        &self,
        transaction: &mut PgConnection,
        plugin: &str,
        database: &str,
        resume_slot: bool,
        pending_lsn: Option<String>,
    ) -> Result<(), Error> {
        let slot_name = self.replication_slot();
        if let Some(lsn) = pending_lsn {
            let within_wal: bool = sqlx::query_scalar(LSN_WITHIN_WAL)
                .bind(&lsn)
                .fetch_one(&mut *transaction)
                .await
                .map_err(|error| {
                    Error::InitError(format!("Failed to check saved LSN {lsn}: {error}"))
                })?;
            if !within_wal {
                return Err(Error::InitError(format!(
                    "Saved LSN {lsn} exceeds current server WAL position"
                )));
            }
        }
        let existing: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT plugin::text, database::text FROM pg_replication_slots WHERE slot_name::text = $1",
        )
        .bind(slot_name)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| Error::InitError(format!("Failed to check replication slot: {error}")))?;
        match existing {
            Some((Some(actual_plugin), Some(actual_db)))
                if actual_plugin == plugin && actual_db == database => {}
            Some((actual_plugin, actual_db)) => {
                return Err(Error::InitError(format!(
                    "Replication slot '{slot_name}' uses {actual_plugin:?} in {actual_db:?}, expected '{plugin}' in database '{database}'"
                )));
            }
            None if resume_slot || !self.config.create_replication_slot.unwrap_or(true) => {
                return Err(Error::InitError(format!(
                    "Required replication slot '{slot_name}' does not exist (saved checkpoint: {resume_slot}, create_replication_slot: {})",
                    self.config.create_replication_slot.unwrap_or(true)
                )));
            }
            None => {
                let _: PgQueryResult =
                    sqlx::query("SELECT pg_create_logical_replication_slot($1, $2)")
                        .bind(slot_name)
                        .bind(plugin)
                        .execute(&mut *transaction)
                        .await
                        .map_err(|error| {
                            Error::InitError(format!("Failed to create replication slot: {error}"))
                        })?;
            }
        }
        Ok(())
    }

    async fn validate_cdc_server_version(&self) -> Result<(), Error> {
        let pool = self.get_pool()?;
        let server_version_num: i32 =
            sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
                .fetch_one(pool)
                .await
                .map_err(|e| {
                    Error::InitError(format!("Failed to read PostgreSQL server version: {e}"))
                })?;
        validate_cdc_server_version_num(server_version_num)
    }

    async fn advance_acknowledged_slot(&self) -> Result<(), Error> {
        let advance = {
            let pending = self.pending_batch.lock().await;
            pending
                .as_ref()
                .filter(|batch| batch.acknowledged)
                .and_then(|batch| match batch.state.pending_operations.as_slice() {
                    [PendingOperation::AdvanceReplicationSlot { lsn }] => Some(lsn.clone()),
                    _ => None,
                })
        };
        if let Some(lsn) = advance {
            if let Err(error) = self.advance_replication_slot(&lsn).await {
                let failures = self
                    .consecutive_advance_failures
                    .fetch_add(1, Ordering::Relaxed)
                    + 1;
                self.backlog.store(false, Ordering::Relaxed);
                error!(connector_id = self.id, failures, %lsn, %error, "Failed to advance PostgreSQL replication slot");
            } else {
                self.consecutive_advance_failures
                    .store(0, Ordering::Relaxed);
                let state = {
                    let mut pending = self.pending_batch.lock().await;
                    let batch = pending.as_mut().ok_or(Error::InvalidState)?;
                    batch.state.pending_operations.clear();
                    let state = batch.state.clone();
                    if batch.operations_checkpointed {
                        batch.retiring_operations = true;
                        batch.acknowledged = false;
                        batch.operations_checkpointed = false;
                    } else {
                        let _: Option<_> = pending.take();
                    }
                    state
                };
                *self.state.lock().await = state;
            }
        }
        Ok(())
    }

    async fn poll_cdc(&self) -> Result<PolledBatch, Error> {
        let pool = self.get_pool()?;
        let batch_size = i32::try_from(self.config.batch_size.unwrap_or(1000)).map_err(|_| {
            Error::InvalidConfigValue("CDC batch_size must be between 1 and 2147483647".into())
        })?;
        let identity = self.cdc_identity.ok_or(Error::InvalidState)?;
        let history = self.wal_history()?;
        let (messages, lsn, backlog) = with_retry(
            || async {
                let mut transaction = pool.begin().await?;
                history.verify(WalHistory::read(&mut transaction).await?)?;
                let watermark: Option<String> = sqlx::query_scalar(
                    "SELECT CASE WHEN confirmed_flush_lsn < watermark THEN watermark::text END
                     FROM pg_catalog.pg_replication_slots CROSS JOIN (SELECT CASE WHEN pg_is_in_recovery()
                       THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END AS watermark) AS wal
                     WHERE slot_name = $1 AND plugin = $2 AND database = current_database() AND restart_lsn IS NOT NULL",
                )
                .bind(self.replication_slot())
                .bind(self.config.cdc_backend.unwrap_or_default().plugin())
                .fetch_optional(&mut *transaction)
                .await?
                .ok_or_else(|| sqlx::Error::Protocol(format!("Replication slot '{}' is gone, invalidated or has a different plugin", self.replication_slot())))?;
                let result = if let Some(watermark) = watermark {
                    let (messages, last_lsn, backlog) = match self.config.cdc_backend.unwrap_or_default() {
                        CdcBackend::Pgoutput => self.peek_pgoutput(&mut transaction, batch_size, identity, &watermark).await?,
                        CdcBackend::Builtin => self.peek_builtin(&mut transaction, batch_size, &watermark).await?,
                    };
                    history.verify(WalHistory::read(&mut transaction).await?)?;
                    (messages, last_lsn.or(Some(watermark)), backlog)
                } else {
                    (Vec::new(), None, false)
                };
                transaction.commit().await?;
                Ok(result)
            },
            self.get_max_retries(),
            self.retry_delay.as_millis(),
        )
        .await
        .map_err(|error| Error::Connection(format!("Failed to peek PostgreSQL replication slot: {error}")))?;
        let binding_changed = self.state.lock().await.cdc_binding != self.cdc_binding;
        if lsn.is_none() && !binding_changed {
            return Ok(PolledBatch {
                messages: Vec::new(),
                pending: None,
                backlog: false,
            });
        }
        if self.verbose {
            info!("CDC: Fetched {} change records", messages.len());
        } else {
            debug!("CDC: Fetched {} change records", messages.len());
        }
        let mut state = self.state.lock().await.clone();
        if !messages.is_empty() {
            state.processed_rows += messages.len() as u64;
            state.last_poll_time = Utc::now();
        }
        state.cdc_identity = Some(identity);
        state.cdc_binding.clone_from(&self.cdc_binding);
        state.pending_operations = lsn
            .into_iter()
            .map(|lsn| PendingOperation::AdvanceReplicationSlot { lsn })
            .collect();
        let pending = Some(PendingBatch {
            state,
            acknowledged: false,
            retiring_operations: false,
            operations_checkpointed: binding_changed || !messages.is_empty(),
        });

        Ok(PolledBatch {
            backlog,
            messages,
            pending,
        })
    }

    fn wal_history(&self) -> Result<WalHistory, Error> {
        self.cdc_binding
            .as_ref()
            .and_then(|saved| saved.history)
            .ok_or(Error::InvalidState)
    }

    fn publication(&self) -> Result<&str, Error> {
        self.config
            .publication
            .as_deref()
            .filter(|name| !name.is_empty() && !name.contains('\0'))
            .ok_or_else(|| {
                Error::InvalidConfigValue("pgoutput requires an existing publication name".into())
            })
    }

    async fn peek_builtin(
        &self,
        connection: &mut PgConnection,
        batch_size: i32,
        watermark: &str,
    ) -> Result<(Vec<ProducedMessage>, Option<String>, bool), sqlx::Error> {
        let slot_name = self.replication_slot();
        let capture_ops = self.config.capture_operations.as_ref().map_or_else(
            || vec!["INSERT", "UPDATE", "DELETE"],
            |operations| operations.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        let captured_tables =
            (!self.config.tables.is_empty()).then_some(self.config.tables.as_slice());
        let rows = sqlx::query(
            "SELECT lsn::text AS lsn, data FROM pg_logical_slot_peek_changes($1, $3::text::pg_lsn, $2)",
        )
        .bind(slot_name)
        .bind(batch_size)
        .bind(watermark)
        .fetch_all(connection)
        .await?;
        let last_lsn = rows.last().map(|row| row.try_get("lsn")).transpose()?;
        let backlog = rows.len() >= batch_size.cast_unsigned() as usize;
        let mut messages = Vec::with_capacity(rows.len());

        for row in rows {
            let data: String = row.try_get("data")?;

            if let Some(change_record) =
                Self::parse_logical_replication_message(&data, &capture_ops, captured_tables)
            {
                let payload = serde_json::to_vec(&change_record)
                    .map_err(|error| sqlx::Error::Encode(Box::new(error)))?;

                let message = ProducedMessage {
                    id: Some(Uuid::new_v4().as_u128()),
                    headers: None,
                    checksum: None,
                    timestamp: Some(Utc::now().timestamp_micros().cast_unsigned()),
                    origin_timestamp: Some(Utc::now().timestamp_micros().cast_unsigned()),
                    payload,
                };

                messages.push(message);
            }
        }

        Ok((messages, last_lsn, backlog))
    }

    async fn poll_tables(&self) -> Result<PolledBatch, Error> {
        let pool = self.get_pool()?;
        let mut messages = Vec::new();
        let mut operations = Vec::new();
        let mut candidate_state = self.state.lock().await.clone();

        let batch_size = self.config.batch_size.unwrap_or(1000);

        let row_config = RowProcessingConfig {
            table: "",
            payload_format: self.payload_format(),
            payload_col: self.config.payload_column.as_deref().unwrap_or(""),
            snake_case_columns: self.config.snake_case_columns.unwrap_or(false),
            include_metadata: self.config.include_metadata.unwrap_or(true),
        };

        let mut backlog = false;

        for table in &self.config.tables {
            let table_config = RowProcessingConfig {
                table,
                ..row_config
            };

            let last_offset = candidate_state.tracking_offsets.get(table);
            let offset = last_offset
                .or(self.config.initial_offset.as_ref())
                .map(String::as_str);
            let query = self.polling_query(table, offset)?;
            let persistent = offset.is_none() && self.config.custom_query.is_none();
            let statement =
                || sqlx::query(sqlx::AssertSqlSafe(query.as_str())).persistent(persistent);
            let rows = with_retry(
                || statement().fetch_all(pool),
                self.get_max_retries(),
                self.retry_delay.as_millis(),
            )
            .await
            .map_err(|e| {
                Error::Connection(format!("failed to poll PostgreSQL table '{table}': {e}"))
            })?;
            let table_processed = rows.len();
            backlog |= batch_size > 0 && table_processed >= batch_size as usize;
            messages.reserve(table_processed);

            let mut max_offset: Option<String> = None;
            let cleanup_rows = if self.should_process_rows() {
                table_processed
            } else {
                0
            };
            let mut processed_ids = Vec::with_capacity(cleanup_rows);
            let mut row_versions = Vec::with_capacity(cleanup_rows);

            for row in rows {
                let processed = self.process_row(&row, &table_config)?;

                if let (Some(pk), Some(row_version)) = (processed.row_pk, processed.row_version) {
                    processed_ids.push(pk);
                    row_versions.push(row_version);
                }
                if let Some(row_offset) = processed.max_offset {
                    max_offset = Some(row_offset);
                }

                messages.push(processed.message);
            }

            let tracking_cursor = self.tracking_cursor(max_offset);

            if self.should_process_rows() && !processed_ids.is_empty() {
                operations.push(PendingOperation::ProcessRows {
                    table: table.clone(),
                    ids: processed_ids,
                    tracking_boundary: None,
                    target: self.cleanup_target(),
                    row_versions,
                });
            }

            if let Some(cursor) = tracking_cursor {
                let _: Option<_> = candidate_state
                    .tracking_offsets
                    .insert(table.clone(), cursor);
            }

            if self.verbose {
                info!("Fetched {table_processed} rows from table '{table}'");
            } else {
                debug!("Fetched {table_processed} rows from table '{table}'");
            }
        }

        let pending = if messages.is_empty() {
            None
        } else {
            candidate_state.processed_rows += messages.len() as u64;
            candidate_state.last_poll_time = Utc::now();
            candidate_state.pending_operations = operations;
            Some(PendingBatch {
                state: candidate_state,
                acknowledged: false,
                retiring_operations: false,
                operations_checkpointed: true,
            })
        };

        Ok(PolledBatch {
            messages,
            pending,
            backlog: backlog && (self.uses_tracking_cursor() || self.should_process_rows()),
        })
    }

    async fn advance_replication_slot(&self, lsn: &str) -> Result<(), Error> {
        let slot_name = self.replication_slot();
        let pool = self.get_pool()?;
        let history = self.wal_history()?;
        with_retry(
            || async {
                let mut transaction = pool.begin().await?;
                history.verify(WalHistory::read(&mut transaction).await?)?;
                let (within_wal, reached): (bool, bool) = sqlx::query_as(
                    "SELECT $2::text::pg_lsn <= CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END,
                            confirmed_flush_lsn >= $2::text::pg_lsn FROM pg_catalog.pg_replication_slots
                     WHERE slot_name = $1 AND plugin = $3 AND database = current_database() AND restart_lsn IS NOT NULL",
                )
                .bind(slot_name)
                .bind(lsn)
                .bind(self.config.cdc_backend.unwrap_or_default().plugin())
                .fetch_one(&mut *transaction)
                .await?;
                if !within_wal {
                    return Err(sqlx::Error::Protocol(format!(
                        "Saved LSN {lsn} exceeds current server WAL position"
                    )));
                }
                if !reached {
                    let _: PgQueryResult = sqlx::query("SELECT pg_replication_slot_advance($1, $2::text::pg_lsn)")
                        .bind(slot_name)
                        .bind(lsn)
                        .execute(&mut *transaction)
                        .await?;
                }
                transaction.commit().await?;
                Ok(())
            },
            self.get_max_retries(),
            self.retry_delay.as_millis(),
        )
        .await
        .map_err(|e| {
            Error::Connection(format!(
                "failed to advance replication slot '{slot_name}' to {lsn}: {e}"
            ))
        })?;
        Ok(())
    }

    async fn apply_pending_operations(
        &self,
        operations: Vec<PendingOperation>,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<PendingOperation>, Error> {
        let mut failed_operations = Vec::new();
        let mut operations = operations.into_iter();
        while let Some(operation) = operations.next() {
            if tokio::time::Instant::now() >= deadline {
                failed_operations.push(operation);
                failed_operations.extend(operations);
                break;
            }
            if !self.apply_pending_operation(&operation, deadline).await? {
                failed_operations.push(operation);
            }
        }
        Ok(failed_operations)
    }

    async fn apply_pending_operation(
        &self,
        operation: &PendingOperation,
        deadline: tokio::time::Instant,
    ) -> Result<bool, Error> {
        let PendingOperation::ProcessRows {
            table,
            ids,
            target,
            row_versions,
            ..
        } = operation
        else {
            return Err(Error::InvalidState);
        };
        let result = tokio::time::timeout_at(deadline, async {
            if ids.is_empty() {
                return Ok(());
            }
            let target = target.as_ref().ok_or(Error::InvalidState)?;
            self.mark_or_delete_processed_rows(self.get_pool()?, table, ids, row_versions, target)
                .await
        })
        .await;
        match result {
            Ok(Ok(())) => {
                self.consecutive_process_failures
                    .store(0, Ordering::Relaxed);
                Ok(true)
            }
            Ok(Err(error)) => {
                self.record_cleanup_failure(&error)?;
                Ok(false)
            }
            Err(_) => {
                self.record_cleanup_failure("operation exceeded the shared 10s ACK batch budget")?;
                Ok(false)
            }
        }
    }

    fn record_cleanup_failure(&self, error: impl std::fmt::Display) -> Result<(), Error> {
        let consecutive_failures = self
            .consecutive_process_failures
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        error!(
            "Failed to process rows for PostgreSQL source connector ID: {}. \
                     Consecutive row processing failures: {consecutive_failures}. {error}",
            self.id,
        );
        if consecutive_failures >= MAX_CONSECUTIVE_PROCESS_FAILURES {
            return Err(Error::Connection(format!(
                "stopping PostgreSQL source connector ID {} after {consecutive_failures} \
                         consecutive row processing failures",
                self.id
            )));
        }
        Ok(())
    }

    async fn mark_or_delete_processed_rows(
        &self,
        pool: &Pool<Postgres>,
        table: &str,
        ids: &[String],
        row_versions: &[String],
        target: &CleanupTarget,
    ) -> Result<(), Error> {
        if ids.is_empty() {
            return Ok(());
        }

        if ids.len() != row_versions.len() {
            return Err(Error::InvalidState);
        }
        let table_name = quote_qualified_identifier(table)?;
        let key = quote_identifier(&target.key_column)?;
        let inspect_type = format!(
            "SELECT pg_catalog.format_type(pg_catalog.pg_typeof((SELECT {key} FROM {table_name} LIMIT 0)), -1)"
        );
        let command = match &target.action {
            CleanupAction::Delete => format!("DELETE FROM {table_name} AS target USING"),
            CleanupAction::MarkProcessed { column } => {
                let processed = quote_identifier(column)?;
                format!("UPDATE {table_name} AS target SET {processed} = TRUE FROM")
            }
        };
        with_retry(
            || async {
                let mut transaction = begin_ack_transaction(pool).await?;
                // This statement takes a relation lock until commit, so the cast and the
                // indexed comparison below use the same live column type across DDL.
                let key_type: String =
                    sqlx::query_scalar(sqlx::AssertSqlSafe(inspect_type.as_str()))
                        .fetch_one(&mut *transaction)
                        .await?;
                let sql = format!(
                    "{command} unnest($1::text[], $2::text[]) AS receipt(key_value, row_version) \
                     WHERE target.{key} = receipt.key_value::{key_type} \
                     AND target.xmin = receipt.row_version::xid"
                );
                let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(ids)
                    .bind(row_versions)
                    .execute(&mut *transaction)
                    .await
                    .map(|_| ());
                finish_ack_transaction(transaction, result).await
            },
            self.get_max_retries(),
            self.retry_delay.as_millis(),
        )
        .await
        .map_err(|error| {
            Error::Connection(format!(
                "failed to process acknowledged rows for '{table}': {error}"
            ))
        })?;
        if self.verbose {
            info!(
                "Processed {} acknowledged row keys for table '{table}'",
                ids.len()
            );
        }
        Ok(())
    }

    fn get_pool(&self) -> Result<&Pool<Postgres>, Error> {
        self.pool
            .as_ref()
            .ok_or_else(|| Error::InitError("Database not connected".to_string()))
    }

    fn payload_format(&self) -> PayloadFormat {
        let format = PayloadFormat::from_config(self.config.payload_format.as_deref());
        if self.config.payload_column.is_some() || format == PayloadFormat::Row {
            format
        } else {
            PayloadFormat::Json
        }
    }

    fn get_max_retries(&self) -> u32 {
        self.config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES)
    }

    fn should_process_rows(&self) -> bool {
        self.config.delete_after_read.unwrap_or(false) || self.config.processed_column.is_some()
    }

    fn cleanup_target(&self) -> Option<CleanupTarget> {
        let action = if self.config.delete_after_read.unwrap_or(false) {
            CleanupAction::Delete
        } else {
            CleanupAction::MarkProcessed {
                column: self.config.processed_column.clone()?,
            }
        };
        Some(CleanupTarget {
            key_column: self.cleanup_key_column().to_string(),
            tracking_column: self.tracking_column().to_string(),
            action,
        })
    }

    fn tracking_cursor(&self, max_offset: Option<String>) -> Option<String> {
        if self.uses_tracking_cursor() {
            max_offset
        } else {
            None
        }
    }

    fn uses_tracking_cursor(&self) -> bool {
        self.config
            .custom_query
            .as_ref()
            .is_none_or(|query| query.contains("$offset"))
    }

    fn tracking_column(&self) -> &str {
        self.config.tracking_column.as_deref().unwrap_or("id")
    }

    fn cleanup_key_column(&self) -> &str {
        self.config
            .primary_key_column
            .as_deref()
            .unwrap_or_else(|| self.tracking_column())
    }

    fn replication_slot(&self) -> &str {
        self.config
            .replication_slot
            .as_deref()
            .unwrap_or("iggy_slot")
    }

    fn separate_cleanup_key(&self) -> bool {
        self.should_process_rows()
            && (!self.uses_tracking_cursor() || self.cleanup_key_column() != self.tracking_column())
    }

    fn polling_query(&self, table: &str, offset: Option<&str>) -> Result<String, Error> {
        let batch_size = self.config.batch_size.unwrap_or(1000);
        Ok(if let Some(custom) = &self.config.custom_query {
            let sql = self.substitute_query_params(custom, table, offset, batch_size);
            if self.should_process_rows() || self.uses_tracking_cursor() {
                self.attach_polling_metadata(&sql, table)?
            } else {
                sql
            }
        } else {
            self.build_polling_query(table, offset)?
        })
    }

    fn build_polling_query(&self, table: &str, offset: Option<&str>) -> Result<String, Error> {
        let table = quote_qualified_identifier(table)?;
        let tracking = quote_identifier(self.tracking_column())?;
        let mut projection = match self.config.payload_column.as_deref() {
            Some(payload) => quote_identifier(payload)?,
            None => "*".to_owned(),
        };
        self.append_polling_metadata(&mut projection, "", "")?;
        let mut conditions = Vec::new();
        if let Some(offset) = offset {
            conditions.push(format!("{tracking} > {}", format_offset_value(offset)));
        }
        if let Some(column) = &self.config.processed_column {
            conditions.push(format!("{} = FALSE", quote_identifier(column)?));
        }
        let mut sql = format!("SELECT {projection} FROM {table}");
        if !conditions.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&conditions.join(" AND "));
        }
        let limit = self.config.batch_size.unwrap_or(1000);
        let _written = write!(sql, " ORDER BY {table}.{tracking} ASC LIMIT {limit}");
        Ok(sql)
    }

    fn append_polling_metadata(
        &self,
        projection: &mut String,
        rows: &str,
        source: &str,
    ) -> Result<(), Error> {
        // The text output of the database type round-trips through its input function.
        let tracking = self.uses_tracking_cursor();
        if tracking {
            let _written = write!(
                projection,
                ", {rows}{}::text",
                quote_identifier(self.tracking_column())?
            );
        }
        if self.should_process_rows() {
            if self.separate_cleanup_key() {
                let _written = write!(
                    projection,
                    ", {rows}{}::text",
                    quote_identifier(self.cleanup_key_column())?
                );
            }
            let _written = write!(
                projection,
                ", {source}xmin::text AS \"{ROW_VERSION_COLUMN}\""
            );
        }
        Ok(())
    }

    fn attach_polling_metadata(&self, query: &str, table: &str) -> Result<String, Error> {
        let query = query.trim().trim_end_matches(';');
        let mut sql = "SELECT __iggy_rows.*".to_owned();
        self.append_polling_metadata(&mut sql, "__iggy_rows.", "__iggy_source.")?;
        let _from = write!(sql, " FROM ({query}\n) AS __iggy_rows");
        if self.should_process_rows() {
            let quoted_table = quote_qualified_identifier(table)?;
            let quoted_key = quote_identifier(self.cleanup_key_column())?;
            let _written = write!(
                sql,
                " JOIN {quoted_table} AS __iggy_source ON __iggy_source.{quoted_key} = __iggy_rows.{quoted_key}"
            );
        }
        if self.uses_tracking_cursor() {
            let tracking = quote_identifier(self.tracking_column())?;
            let _order = write!(sql, " ORDER BY __iggy_rows.{tracking} ASC");
        }
        Ok(sql)
    }

    fn validate_custom_query(&self, query: &str) -> Result<(), Error> {
        let query_upper = query.to_uppercase();
        if !query_upper.contains("SELECT") {
            warn!("Custom query should contain SELECT statement");
        }
        if query.contains("$table") && self.config.tables.is_empty() {
            return Err(Error::InvalidConfig);
        }
        Ok(())
    }

    fn substitute_query_params(
        &self,
        query: &str,
        table: &str,
        last_offset: Option<&str>,
        batch_size: u32,
    ) -> String {
        let offset_value = last_offset
            .or(self.config.initial_offset.as_deref())
            .unwrap_or_default();
        let formatted_offset = format_offset_value(offset_value);

        let now = Utc::now();
        let batch_size = batch_size.to_string();
        let now_unix = now.timestamp().to_string();
        let now = now.to_rfc3339();
        let replacements = [
            ("$table", table),
            ("'$offset'", formatted_offset.as_str()),
            ("$offset", formatted_offset.as_str()),
            ("$limit", batch_size.as_str()),
            ("$now_unix", now_unix.as_str()),
            ("$now", now.as_str()),
        ];

        substitute_query_tokens(query, &replacements)
    }

    fn parse_logical_replication_message(
        data: &str,
        capture_ops: &[&str],
        captured_tables: Option<&[String]>,
    ) -> Option<DatabaseRecord> {
        if data.starts_with("BEGIN") || data.starts_with("COMMIT") {
            return None;
        }

        let rest = data.strip_prefix("table ")?;
        let (qualified_table, rest) = rest.split_once(": ")?;
        let (operation, rest) = rest.split_once(": ")?;

        if !matches!(operation, "INSERT" | "UPDATE" | "DELETE") || !capture_ops.contains(&operation)
        {
            return None;
        }

        let table_name = unquote_pg_identifier(
            qualified_table
                .rsplit('.')
                .next()
                .unwrap_or(qualified_table),
        );
        let unquoted_qualified_table = qualified_table
            .split('.')
            .map(unquote_pg_identifier)
            .collect::<Vec<_>>()
            .join(".");

        // test_decoding has no server-side table filter, so Postgres already
        // sent us every table's changes - config.tables scoping happens here.
        if let Some(tables) = captured_tables
            && !tables.iter().any(|t| {
                if t.contains('.') {
                    t == &unquoted_qualified_table
                } else {
                    t == &table_name
                }
            })
        {
            return None;
        }

        let (old_key, rest) = match rest
            .strip_prefix("old-key: ")
            .and_then(|old_key| old_key.split_once("new-tuple: "))
        {
            Some((old_key, new_tuple)) => (Some(old_key), new_tuple),
            None => (None, rest),
        };

        Some(DatabaseRecord {
            table_name,
            operation_type: operation.to_string(),
            timestamp: Utc::now(),
            data: serde_json::Value::Object(parse_record_columns(rest)),
            old_data: old_key
                .map(|old_key| serde_json::Value::Object(parse_record_columns(old_key))),
        })
    }

    fn process_row(
        &self,
        row: &PgRow,
        config: &RowProcessingConfig,
    ) -> Result<ProcessedRow, Error> {
        let columns = row.columns();
        let tracking = self.uses_tracking_cursor();
        let cleanup = self.should_process_rows();
        let separate_key = self.separate_cleanup_key();
        let data_len = columns.len()
            - usize::from(tracking)
            - usize::from(separate_key)
            - usize::from(cleanup);
        let text_at = |index: usize| {
            row.try_get::<String, _>(index).map_err(|error| {
                Error::InvalidRecordValue(format!(
                    "failed to read polling cursor or cleanup key for '{}': {error}",
                    config.table
                ))
            })
        };
        let max_offset = tracking.then(|| text_at(data_len)).transpose()?;
        let row_pk = if separate_key {
            Some(text_at(data_len + usize::from(tracking))?)
        } else if cleanup {
            max_offset.clone()
        } else {
            None
        };
        let row_version = cleanup.then(|| text_at(columns.len() - 1)).transpose()?;
        let mut extracted_payload = None;
        let mut data = serde_json::Map::new();
        for (index, column) in columns[..data_len].iter().enumerate() {
            let name = column.name();
            if config.payload_col.is_empty() {
                let name = if config.snake_case_columns {
                    to_snake_case(name)
                } else {
                    name.to_owned()
                };
                let _: Option<_> = data.insert(
                    name,
                    extract_column_value(row, index, config.payload_format, &self.vector_types)?,
                );
            } else if name == config.payload_col {
                extracted_payload =
                    Some(self.extract_payload_column(row, index, config.payload_format)?);
                break;
            }
        }
        if !config.payload_col.is_empty() && extracted_payload.is_none() {
            return Err(Error::InvalidRecordValue(format!(
                "polling result is missing payload column '{}'",
                config.payload_col
            )));
        }
        let now = Utc::now();
        let payload = if let Some(bytes) = extracted_payload {
            bytes
        } else if config.payload_format == PayloadFormat::Row {
            serde_json::to_vec(&data).map_err(|_| Error::InvalidRecord)?
        } else {
            let data = if config.include_metadata {
                serde_json::Value::Object(data)
            } else {
                serde_json::json!({ "data": data })
            };
            let record = DatabaseRecord {
                table_name: config.table.to_string(),
                operation_type: "SELECT".to_string(),
                timestamp: now,
                data,
                old_data: None,
            };
            serde_json::to_vec(&record).map_err(|_| Error::InvalidRecord)?
        };
        let timestamp = now.timestamp_micros().cast_unsigned();
        let message = ProducedMessage {
            id: Some(Uuid::new_v4().as_u128()),
            headers: None,
            checksum: None,
            timestamp: Some(timestamp),
            origin_timestamp: Some(timestamp),
            payload,
        };

        Ok(ProcessedRow {
            message,
            max_offset,
            row_pk,
            row_version,
        })
    }

    fn extract_payload_column(
        &self,
        row: &PgRow,
        column_index: usize,
        format: PayloadFormat,
    ) -> Result<Vec<u8>, Error> {
        match format {
            PayloadFormat::Row => Err(Error::InvalidConfig),
            PayloadFormat::Bytea => {
                let bytes: Option<Vec<u8>> = row
                    .try_get(column_index)
                    .map_err(|_| Error::InvalidRecord)?;
                Ok(bytes.unwrap_or_default())
            }
            PayloadFormat::Text => {
                let text: Option<String> = row
                    .try_get(column_index)
                    .map_err(|_| Error::InvalidRecord)?;
                Ok(text.unwrap_or_default().into_bytes())
            }
            PayloadFormat::JsonDirect => {
                let json: Option<&JsonRawValue> = row
                    .try_get(column_index)
                    .map_err(|_| Error::InvalidRecord)?;
                Ok(json.map_or("null", JsonRawValue::get).as_bytes().to_vec())
            }
            PayloadFormat::Json => {
                let bytes: Option<Vec<u8>> = row
                    .try_get(column_index)
                    .map_err(|_| Error::InvalidRecord)?;
                let bytes = bytes.unwrap_or_default();
                if self.config.json_as_raw {
                    let _: &JsonRawValue = serde_json::from_slice::<&JsonRawValue>(&bytes)
                        .map_err(|error| {
                            Error::InvalidRecordValue(format!(
                                "invalid JSON in payload column: {error}"
                            ))
                        })?;
                }
                Ok(bytes)
            }
        }
    }
}

fn float_json(value: f64) -> serde_json::Value {
    if value.is_finite() {
        return value.into();
    }
    let text = if value.is_nan() {
        "NaN"
    } else if value.is_sign_positive() {
        "Infinity"
    } else {
        "-Infinity"
    };
    serde_json::Value::String(text.into())
}

fn float32_json(value: f32) -> serde_json::Value {
    if value.is_finite() {
        return float_json(
            value
                .to_string()
                .parse()
                .unwrap_or_else(|_| f64::from(value)),
        );
    }
    float_json(f64::from(value))
}

fn extract_column_value(
    row: &PgRow,
    column_index: usize,
    format: PayloadFormat,
    vectors: &HashMap<Oid, String>,
) -> Result<serde_json::Value, Error> {
    let column = &row.columns()[column_index];
    let vector_type = column
        .type_info()
        .oid()
        .and_then(|oid| vectors.get(&oid))
        .map(String::as_str);
    let type_name = column.type_info().name();

    match type_name {
        _ if vector_type == Some("vector") => {
            let vector: Option<Vector> = row
                .try_get_unchecked(column_index)
                .map_err(|_| Error::InvalidRecord)?;
            Ok(vector.map_or_default(|v| {
                serde_json::Value::Array(v.as_slice().iter().map(|n| float32_json(*n)).collect())
            }))
        }
        _ if vector_type == Some("halfvec") => {
            let vector: Option<HalfVector> = row
                .try_get_unchecked(column_index)
                .map_err(|_| Error::InvalidRecord)?;
            Ok(vector.map_or_default(|v| {
                serde_json::Value::Array(
                    v.as_slice()
                        .iter()
                        .map(|n| float32_json(n.to_f32()))
                        .collect(),
                )
            }))
        }
        _ if vector_type == Some("sparsevec") => {
            let vector: Option<SparseVector> = row
                .try_get_unchecked(column_index)
                .map_err(|_| Error::InvalidRecord)?;
            let Some(vector) = vector else {
                return Ok(serde_json::Value::Null);
            };
            let mut literal = String::from("{");
            for (index, value) in vector.indices().iter().zip(vector.values()) {
                if literal.len() > 1 {
                    literal.push(',');
                }
                write!(literal, "{}:{value}", index + 1).map_err(|_| Error::InvalidRecord)?;
            }
            write!(literal, "}}/{}", vector.dimensions()).map_err(|_| Error::InvalidRecord)?;
            Ok(serde_json::Value::String(literal))
        }
        _ => extract_standard_value(row, column_index, format, type_name),
    }
}

fn extract_standard_value(
    row: &PgRow,
    column_index: usize,
    format: PayloadFormat,
    type_name: &str,
) -> Result<serde_json::Value, Error> {
    match type_name {
        "BOOL" => decode_scalar::<bool>(row, column_index, serde_json::Value::Bool),
        "INT2" => decode_scalar::<i16>(row, column_index, serde_json::Value::from),
        "INT4" => decode_scalar::<i32>(row, column_index, serde_json::Value::from),
        "OID" => decode_scalar::<Oid>(row, column_index, |oid| serde_json::Value::from(oid.0)),
        "INT8" => decode_scalar::<i64>(row, column_index, serde_json::Value::from),
        "FLOAT4" => decode_scalar::<f32>(row, column_index, float32_json),
        "FLOAT8" => decode_scalar::<f64>(row, column_index, float_json),
        "VARCHAR" | "TEXT" | "CHAR" | "NAME" | "BPCHAR" => {
            decode_scalar::<String>(row, column_index, serde_json::Value::String)
        }
        "DATE" => decode_scalar::<NaiveDate>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "TIME" => decode_scalar::<NaiveTime>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "TIMETZ" => decode_scalar::<PgTimeTz>(row, column_index, |tz| {
            serde_json::Value::String(format!("{}{}", tz.time, tz.offset))
        }),
        "TIMESTAMP" => decode_scalar::<NaiveDateTime>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "TIMESTAMPTZ" => decode_scalar::<DateTime<Utc>>(row, column_index, |dt| {
            serde_json::Value::String(dt.to_rfc3339())
        }),
        "INTERVAL" => decode_scalar::<PgInterval>(row, column_index, |iv| {
            serde_json::Value::String(format_pg_interval(&iv))
        }),
        "UUID" => decode_scalar::<Uuid>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "JSON" | "JSONB" => {
            decode_scalar::<serde_json::Value>(row, column_index, std::convert::identity)
        }
        "BYTEA" => {
            let value: Option<Vec<u8>> = row
                .try_get(column_index)
                .map_err(|_| Error::InvalidRecord)?;
            Ok(value.map_or(serde_json::Value::Null, |bytes| {
                if format == PayloadFormat::Row {
                    return serde_json::Value::String(format!("\\x{}", hex::encode(bytes)));
                }
                serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(&bytes))
            }))
        }

        "NUMERIC" => extract_numeric_value(row, column_index),
        _ => extract_array_or_raw(row, column_index, type_name),
    }
}

fn extract_array_or_raw(
    row: &PgRow,
    column_index: usize,
    type_name: &str,
) -> Result<serde_json::Value, Error> {
    match type_name {
        "BOOL[]" => decode_array::<bool>(row, column_index, serde_json::Value::Bool),
        "INT2[]" => decode_array::<i16>(row, column_index, serde_json::Value::from),
        "INT4[]" => decode_array::<i32>(row, column_index, serde_json::Value::from),
        "OID[]" => decode_array::<Oid>(row, column_index, |oid| serde_json::Value::from(oid.0)),
        "INT8[]" => decode_array::<i64>(row, column_index, serde_json::Value::from),
        "FLOAT4[]" => decode_array::<f32>(row, column_index, float32_json),
        "FLOAT8[]" => decode_array::<f64>(row, column_index, float_json),
        "TEXT[]" | "VARCHAR[]" | "CHAR[]" => {
            decode_array::<String>(row, column_index, serde_json::Value::String)
        }
        "UUID[]" => decode_array::<Uuid>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "JSON[]" | "JSONB[]" => {
            decode_array::<serde_json::Value>(row, column_index, std::convert::identity)
        }
        "DATE[]" => decode_array::<NaiveDate>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "TIME[]" => decode_array::<NaiveTime>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "TIMESTAMP[]" => decode_array::<NaiveDateTime>(row, column_index, |value| {
            serde_json::Value::String(value.to_string())
        }),
        "TIMESTAMPTZ[]" => decode_array::<DateTime<Utc>>(row, column_index, |dt| {
            serde_json::Value::String(dt.to_rfc3339())
        }),
        "INTERVAL[]" => decode_array::<PgInterval>(row, column_index, |iv| {
            serde_json::Value::String(format_pg_interval(&iv))
        }),
        _ => extract_raw_value(row, column_index, type_name),
    }
}

fn decode_scalar<'r, T>(
    row: &'r PgRow,
    index: usize,
    convert: impl FnOnce(T) -> serde_json::Value,
) -> Result<serde_json::Value, Error>
where
    Option<T>: Decode<'r, Postgres> + Type<Postgres>,
{
    let value: Option<T> = row.try_get(index).map_err(|_| Error::InvalidRecord)?;
    Ok(value.map_or(serde_json::Value::Null, convert))
}

fn decode_array<'r, T>(
    row: &'r PgRow,
    index: usize,
    convert: impl Fn(T) -> serde_json::Value,
) -> Result<serde_json::Value, Error>
where
    Option<Vec<Option<T>>>: Decode<'r, Postgres> + Type<Postgres>,
{
    decode_scalar::<Vec<Option<T>>>(row, index, |values| {
        serde_json::Value::Array(
            values
                .into_iter()
                .map(|value| value.map_or(serde_json::Value::Null, &convert))
                .collect(),
        )
    })
}

fn extract_raw_value(
    row: &PgRow,
    column_index: usize,
    type_name: &str,
) -> Result<serde_json::Value, Error> {
    let column_name = row.columns()[column_index].name();
    warn!(
        "Column '{column_name}' has unrecognized Postgres type '{type_name}', \
                 attempting raw text extraction"
    );
    let raw = row.try_get_raw(column_index).map_err(|e| {
        error!("Failed to read column '{column_name}' (type '{type_name}'): {e}");
        Error::InvalidRecordValue(format!(
            "column '{column_name}' has unsupported Postgres type '{type_name}'"
        ))
    })?;
    if raw.is_null() {
        return Ok(serde_json::Value::Null);
    }
    if let Ok(text) = raw.as_str() {
        Ok(serde_json::Value::String(text.to_owned()))
    } else {
        let bytes = raw.as_bytes().map_err(|e| {
            error!(
                "Failed to read column '{column_name}' \
                         (type '{type_name}') as bytes: {e}"
            );
            Error::InvalidRecordValue(format!(
                "column '{column_name}' has unsupported Postgres type '{type_name}'"
            ))
        })?;
        Ok(serde_json::Value::String(
            base64::engine::general_purpose::STANDARD.encode(bytes),
        ))
    }
}

fn extract_numeric_value(row: &PgRow, column_index: usize) -> Result<serde_json::Value, Error> {
    let raw = row
        .try_get_raw(column_index)
        .map_err(|_| Error::InvalidRecord)?;
    if raw.is_null() {
        return Ok(serde_json::Value::Null);
    }
    if let Some(value) = extract_special_numeric_value(&raw)? {
        return Ok(serde_json::Value::String(value.to_string()));
    }

    let value: BigDecimal = row
        .try_get(column_index)
        .map_err(|_| Error::InvalidRecord)?;
    Ok(serde_json::Value::String(value.normalized().to_string()))
}

fn extract_special_numeric_value(raw: &PgValueRef<'_>) -> Result<Option<&'static str>, Error> {
    match raw.format() {
        PgValueFormat::Text => match raw.as_str().map_err(|_| Error::InvalidRecord)? {
            "NaN" => Ok(Some("NaN")),
            "Infinity" => Ok(Some("Infinity")),
            "-Infinity" => Ok(Some("-Infinity")),
            _ => Ok(None),
        },
        PgValueFormat::Binary => {
            let bytes = raw.as_bytes().map_err(|_| Error::InvalidRecord)?;
            if bytes.len() < 6 {
                return Ok(None);
            }
            match u16::from_be_bytes([bytes[4], bytes[5]]) {
                NUMERIC_NAN_SIGN => Ok(Some("NaN")),
                NUMERIC_POSITIVE_INFINITY_SIGN => Ok(Some("Infinity")),
                NUMERIC_NEGATIVE_INFINITY_SIGN => Ok(Some("-Infinity")),
                _ => Ok(None),
            }
        }
    }
}

fn format_pg_interval(interval: &PgInterval) -> String {
    let mut parts = Vec::new();

    let years = interval.months / 12;
    let months = interval.months % 12;

    if years != 0 {
        parts.push(format!(
            "{years} year{}",
            if years.unsigned_abs() == 1 { "" } else { "s" }
        ));
    }
    if months != 0 {
        parts.push(format!(
            "{months} mon{}",
            if months.unsigned_abs() == 1 { "" } else { "s" }
        ));
    }
    if interval.days != 0 {
        parts.push(format!(
            "{} day{}",
            interval.days,
            if interval.days.unsigned_abs() == 1 {
                ""
            } else {
                "s"
            }
        ));
    }
    if interval.microseconds != 0 || parts.is_empty() {
        let negative = interval.microseconds < 0;
        let abs_us = interval.microseconds.unsigned_abs();
        let total_secs = abs_us / 1_000_000;
        let remaining_us = abs_us % 1_000_000;
        let hours = total_secs / 3600;
        let mins = (total_secs % 3600) / 60;
        let secs = total_secs % 60;
        let sign = if negative { "-" } else { "" };
        if remaining_us != 0 {
            parts.push(format!(
                "{sign}{hours:02}:{mins:02}:{secs:02}.{remaining_us:06}"
            ));
        } else {
            parts.push(format!("{sign}{hours:02}:{mins:02}:{secs:02}"));
        }
    }

    parts.join(" ")
}

fn quote_identifier(name: &str) -> Result<String, Error> {
    if name.is_empty() {
        return Err(Error::InvalidConfigValue(
            "identifier must not be empty".to_string(),
        ));
    }
    if name.contains('\0') {
        return Err(Error::InvalidConfigValue(format!(
            "identifier '{name}' contains NUL byte"
        )));
    }
    let escaped = name.replace('"', "\"\"");
    Ok(format!("\"{escaped}\""))
}

/// Quote a possibly schema-qualified identifier like `public.users` as
/// `"public"."users"`. Each dot-separated segment is validated and quoted
/// independently so that schema-qualified table names survive intact.
fn quote_qualified_identifier(name: &str) -> Result<String, Error> {
    if !name.contains('.') {
        return quote_identifier(name);
    }
    let parts: Result<Vec<_>, _> = name.split('.').map(quote_identifier).collect();
    Ok(parts?.join("."))
}

fn format_offset_value(value: &str) -> String {
    let escaped = value.replace('\'', "''");
    if escaped.contains('\\') {
        format!("E'{}'", escaped.replace('\\', "\\\\"))
    } else {
        format!("'{escaped}'")
    }
}

fn substitute_query_tokens(query: &str, replacements: &[(&str, &str)]) -> String {
    let mut result = String::with_capacity(query.len());
    let mut remaining = query;

    loop {
        let mut next_replacement: Option<(usize, &str, &str)> = None;
        for &(token, replacement) in replacements {
            let Some(index) = remaining.find(token) else {
                continue;
            };
            let should_replace = match next_replacement {
                Some((next_index, next_token, _)) => {
                    index < next_index || (index == next_index && token.len() > next_token.len())
                }
                None => true,
            };
            if should_replace {
                next_replacement = Some((index, token, replacement));
            }
        }

        let Some((index, token, replacement)) = next_replacement else {
            result.push_str(remaining);
            return result;
        };
        result.push_str(&remaining[..index]);
        result.push_str(replacement);
        remaining = &remaining[index + token.len()..];
    }
}

async fn begin_ack_transaction(
    pool: &Pool<Postgres>,
) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
    let mut transaction = pool.begin().await?;
    let _: PgQueryResult = sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(format!("{}ms", ACK_STATEMENT_TIMEOUT.as_millis()))
        .execute(&mut *transaction)
        .await?;
    Ok(transaction)
}

async fn finish_ack_transaction<T>(
    transaction: Transaction<'_, Postgres>,
    result: Result<T, sqlx::Error>,
) -> Result<T, sqlx::Error> {
    match result {
        Ok(value) => {
            transaction.commit().await?;
            Ok(value)
        }
        Err(error) => {
            transaction.rollback().await?;
            Err(error)
        }
    }
}

fn to_snake_case(input: &str) -> String {
    let mut result = String::new();
    let mut prev_was_uppercase = false;

    for (i, ch) in input.chars().enumerate() {
        if ch.is_uppercase() {
            if i > 0 && !prev_was_uppercase {
                result.push('_');
            }
            if let Some(lowercase_ch) = ch.to_lowercase().next() {
                result.push(lowercase_ch);
            } else {
                result.push(ch);
            }
            prev_was_uppercase = true;
        } else {
            result.push(ch);
            prev_was_uppercase = false;
        }
    }

    result
}

/// Logical decoding plugin used for change data capture.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CdcBackend {
    /// Decode the text produced by `test_decoding`.
    #[default]
    Builtin,
    /// Decode binary replication messages for a publication.
    Pgoutput,
}

impl CdcBackend {
    const fn plugin(self) -> &'static str {
        match self {
            Self::Builtin => "test_decoding",
            Self::Pgoutput => "pgoutput",
        }
    }
}

fn validate_cdc_server_version_num(server_version_num: i32) -> Result<(), Error> {
    if server_version_num < MIN_CDC_POSTGRES_VERSION_NUM {
        return Err(Error::InitError(format!(
            "PostgreSQL CDC requires PostgreSQL 11 or newer; server_version_num is \
             {server_version_num}"
        )));
    }
    Ok(())
}

fn validate_capture_operations(capture_operations: Option<&[String]>) -> Result<(), Error> {
    const VALID: [&str; 4] = ["INSERT", "UPDATE", "DELETE", "TRUNCATE"];
    let Some(ops) = capture_operations else {
        return Ok(());
    };
    for op in ops {
        if !VALID.contains(&op.as_str()) {
            return Err(Error::InitError(format!(
                "Unsupported capture_operations value '{op}'. Use INSERT, UPDATE, DELETE or TRUNCATE"
            )));
        }
    }
    Ok(())
}

fn validate_payload_format(payload_format: Option<&str>) -> Result<(), Error> {
    const VALID: [&str; 8] = [
        "row",
        "json",
        "bytea",
        "raw",
        "text",
        "json_direct",
        "jsonb",
        "jsonb_direct",
    ];
    let Some(fmt) = payload_format else {
        return Ok(());
    };
    if !VALID.contains(&fmt.to_lowercase().as_str()) {
        return Err(Error::InitError(format!(
            "Unsupported payload_format '{fmt}'. Use 'row', 'json', 'bytea'/'raw', 'text', or 'json_direct'/'jsonb'/'jsonb_direct'"
        )));
    }
    Ok(())
}

fn unquote_pg_identifier(segment: &str) -> String {
    segment
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .map_or_else(|| segment.to_string(), |inner| inner.replace("\"\"", "\""))
}

fn parse_record_columns(data: &str) -> serde_json::Map<String, serde_json::Value> {
    let mut result = serde_json::Map::new();
    let bytes = data.as_bytes();
    let len = bytes.len();
    let mut pos = 0;

    while pos < len {
        while pos < len && bytes[pos] == b' ' {
            pos += 1;
        }
        if pos >= len {
            break;
        }

        let Some(bracket_offset) = data[pos..].find('[') else {
            break;
        };
        let name_end = pos + bracket_offset;
        let column_name = unquote_pg_identifier(&data[pos..name_end]);

        let mut depth = 0;
        let mut type_end = name_end;
        loop {
            match bytes.get(type_end) {
                Some(b'[') => depth += 1,
                Some(b']') => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                Some(_) => {}
                None => return result,
            }
            type_end += 1;
        }
        if bytes.get(type_end + 1) != Some(&b':') {
            break;
        }

        let (value, next_pos) = parse_column_value(data, type_end + 2);
        let _: Option<_> = result.insert(column_name, value);
        pos = next_pos;
    }

    result
}

fn parse_column_value(data: &str, start: usize) -> (serde_json::Value, usize) {
    let bytes = data.as_bytes();

    if bytes.get(start) != Some(&b'\'') {
        let end = data[start..]
            .find(' ')
            .map_or(data.len(), |offset| start + offset);
        return (parse_bare_scalar(&data[start..end]), end);
    }

    let mut value = String::new();
    let mut pos = start + 1;
    while pos < bytes.len() {
        if bytes[pos] == b'\'' {
            if bytes.get(pos + 1) == Some(&b'\'') {
                value.push('\'');
                pos += 2;
                continue;
            }
            pos += 1;
            break;
        }
        let ch = data[pos..].chars().next().unwrap_or('\u{FFFD}');
        value.push(ch);
        pos += ch.len_utf8();
    }
    (serde_json::Value::String(value), pos)
}

fn parse_bare_scalar(token: &str) -> serde_json::Value {
    // test_decoding emits this sentinel for TOASTed columns the UPDATE didn't touch;
    // treating it as null avoids leaking the literal token as a fake column value.
    match token {
        "null" | "unchanged-toast-datum" => serde_json::Value::Null,
        "true" => serde_json::Value::Bool(true),
        "false" => serde_json::Value::Bool(false),
        _ => token.parse::<i64>().map_or_else(
            |_| {
                token
                    .parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map_or_else(
                        || serde_json::Value::String(token.to_string()),
                        serde_json::Value::Number,
                    )
            },
            serde_json::Value::from,
        ),
    }
}

async fn with_retry<T, F, Fut>(
    operation: F,
    max_retries: u32,
    delay_ms: u128,
) -> Result<T, sqlx::Error>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
{
    let mut attempts = 0;
    loop {
        match operation().await {
            Ok(result) => return Ok(result),
            Err(e) => {
                attempts += 1;
                if attempts >= max_retries || !is_transient_error(&e) {
                    error!("Database operation failed after {attempts} attempts: {e}");
                    return Err(e);
                }
                warn!(
                    "Transient database error (attempt {attempts}/{max_retries}): {e}. Retrying in {delay_ms}ms..."
                );
                tokio::time::sleep(Duration::from_millis(
                    u64::try_from(delay_ms)
                        .unwrap_or(u64::MAX)
                        .saturating_mul(u64::from(attempts)),
                ))
                .await;
            }
        }
    }
}

fn is_transient_error(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut)
        || matches!(e,sqlx::Error::Database(db_err) if db_err.code().is_some_and(|code|is_transient_sqlstate(code.as_ref())))
}

fn is_transient_sqlstate(code: &str) -> bool {
    matches!(
        code,
        "40001" | "40P01" | "55006" | "57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006"
    )
}

fn redact_connection_string(conn_str: &str) -> String {
    if let Some(scheme_end) = conn_str.find("://") {
        let scheme = &conn_str[..scheme_end + 3];
        let rest = &conn_str[scheme_end + 3..];
        let preview: String = rest.chars().take(3).collect();
        return format!("{scheme}{preview}***");
    }
    let preview: String = conn_str.chars().take(3).collect();
    format!("{preview}***")
}

#[cfg(test)]
#[path = "cdc_fixtures.rs"]
mod cdc_fixtures;

#[cfg(test)]
#[expect(
    unused_results,
    clippy::significant_drop_tightening,
    reason = "Tests verify the state left behind by polling and acknowledgements under the lock"
)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    fn test_config() -> PostgresSourceConfig {
        PostgresSourceConfig {
            connection_string: SecretString::from("postgres://localhost/db"),
            mode: "polling".to_string(),
            tables: vec!["users".to_string()],
            poll_interval: Some("5s".to_string()),
            backlog_poll_interval: None,
            batch_size: Some(500),
            tracking_column: Some("updated_at".to_string()),
            initial_offset: None,
            max_connections: None,
            custom_query: None,
            snake_case_columns: None,
            include_metadata: None,
            replication_slot: None,
            capture_operations: None,
            cdc_backend: None,
            publication: None,
            create_replication_slot: None,
            delete_after_read: None,
            processed_column: None,
            primary_key_column: None,
            payload_column: None,
            payload_format: None,
            json_as_raw: false,
            verbose_logging: None,
            max_retries: None,
            retry_delay: None,
        }
    }

    #[test]
    fn given_last_offset_polling_query_should_be_built() {
        let src = PostgresSource::new(1, test_config(), None);
        let query = src
            .build_polling_query("users", Some("2024-01-01"))
            .expect("Failed to build query");
        assert_eq!(
            query,
            "SELECT *, \"updated_at\"::text FROM \"users\" WHERE \"updated_at\" > '2024-01-01' ORDER BY \"users\".\"updated_at\" ASC LIMIT 500"
        );
    }

    #[test]
    fn given_first_poll_without_offset_should_use_unfiltered_query() {
        let mut config = test_config();
        config.tracking_column = Some("id".to_string());
        let src = PostgresSource::new(1, config, None);
        let query = src
            .build_polling_query("users", None)
            .expect("Failed to build query");
        assert_eq!(
            query,
            "SELECT *, \"id\"::text FROM \"users\" ORDER BY \"users\".\"id\" ASC LIMIT 500"
        );
    }

    #[test]
    fn given_processed_column_polling_query_should_include_filter() {
        let mut config = test_config();
        config.processed_column = Some("is_processed".to_string());
        let src = PostgresSource::new(1, config, None);
        let query = src
            .build_polling_query("events", None)
            .expect("Failed to build query");
        assert!(query.contains("\"is_processed\" = FALSE"));
    }

    #[test]
    fn given_delete_and_processed_column_should_include_processed_filter() {
        let mut config = test_config();
        config.delete_after_read = Some(true);
        config.processed_column = Some("is_processed".to_string());
        let src = PostgresSource::new(1, config, None);

        let query = src
            .build_polling_query("events", None)
            .expect("Failed to build query");

        assert!(query.contains("\"is_processed\" = FALSE"));
    }

    #[test]
    fn given_numeric_offset_should_allow_database_type_inference() {
        let src = PostgresSource::new(1, test_config(), None);
        let query = src
            .build_polling_query("users", Some("001"))
            .expect("Failed to build query");
        assert!(query.contains("\"updated_at\" > '001'"));
    }

    #[test]
    fn given_non_finite_offsets_should_quote_values() {
        for value in ["NaN", "inf", "-infinity"] {
            assert_eq!(format_offset_value(value), format!("'{value}'"));
        }
    }

    #[test]
    fn given_cleanup_query_should_capture_row_versions_in_the_same_snapshot() {
        let mut config = test_config();
        config.delete_after_read = Some(true);
        config.primary_key_column = Some("id".to_string());
        let src = PostgresSource::new(1, config, None);

        let query = src
            .attach_polling_metadata(
                "SELECT * FROM \"users\" ORDER BY \"updated_at\" ASC LIMIT 500",
                "users",
            )
            .expect("Failed to attach row versions");

        assert!(query.contains("__iggy_source.xmin::text AS \"__iggy_row_version\""));
        assert!(query.contains(
            "ON __iggy_source.\"id\" = __iggy_rows.\"id\" ORDER BY \
             __iggy_rows.\"updated_at\" ASC"
        ));
    }

    #[test]
    fn given_custom_query_with_offset_should_advance_tracking_cursor() {
        let mut config = test_config();
        config.custom_query =
            Some("SELECT * FROM users WHERE id > $offset ORDER BY id ASC LIMIT $limit".to_string());
        let src = PostgresSource::new(1, config, None);

        assert_eq!(
            src.tracking_cursor(Some("42".to_string())),
            Some("42".to_string())
        );
    }

    #[test]
    fn given_custom_query_without_offset_should_not_advance_tracking_cursor() {
        let mut config = test_config();
        config.custom_query = Some("SELECT * FROM users ORDER BY id ASC".to_string());
        let src = PostgresSource::new(1, config, None);

        assert_eq!(src.tracking_cursor(Some("42".to_string())), None);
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
    fn given_unqualified_name_should_quote_as_single_identifier() {
        let result = quote_qualified_identifier("users").expect("Failed to quote");
        assert_eq!(result, "\"users\"");
    }

    #[test]
    fn given_schema_qualified_name_should_quote_each_segment() {
        let result = quote_qualified_identifier("public.users").expect("Failed to quote");
        assert_eq!(result, "\"public\".\"users\"");
    }

    #[test]
    fn given_qualified_name_with_quote_chars_should_escape_each_segment() {
        let result = quote_qualified_identifier("my\"schema.my\"table").expect("Failed to quote");
        assert_eq!(result, "\"my\"\"schema\".\"my\"\"table\"");
    }

    #[test]
    fn given_qualified_name_with_empty_segment_should_fail() {
        assert!(quote_qualified_identifier("public.").is_err());
        assert!(quote_qualified_identifier(".users").is_err());
    }

    #[test]
    fn given_insert_single_row_all_types_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_SINGLE_ROW_ALL_TYPES,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.table_name, "probe_events");
        assert_eq!(rec.operation_type, "INSERT");
        assert_eq!(rec.data["id"], serde_json::json!(2));
        assert_eq!(rec.data["name"], serde_json::json!("alice"));
        assert_eq!(rec.data["note"], serde_json::json!("first note"));
        assert_eq!(rec.data["amount"], serde_json::json!(12.50));
        assert_eq!(rec.data["active"], serde_json::json!(true));
        assert_eq!(rec.data["tags"], serde_json::json!("{a,b}"));
        assert_eq!(rec.data["payload"], serde_json::json!(r#"{"k": 1}"#));
        assert_eq!(rec.data["small_int"], serde_json::Value::Null);
    }

    #[test]
    fn given_insert_with_nulls_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_WITH_NULLS,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["name"], serde_json::json!("bob"));
        assert_eq!(rec.data["note"], serde_json::Value::Null);
        assert_eq!(rec.data["amount"], serde_json::Value::Null);
        assert_eq!(rec.data["active"], serde_json::Value::Null);
    }

    #[test]
    fn given_multi_row_insert_statement_should_parse_each_row() {
        for (fixture, name) in cdc_fixtures::INSERT_MULTI_ROW_SINGLE_STATEMENT
            .iter()
            .zip(["carol", "dave"])
        {
            let rec = PostgresSource::parse_logical_replication_message(fixture, &["INSERT"], None)
                .unwrap();
            assert_eq!(rec.data["name"], serde_json::json!(name));
        }
    }

    #[test]
    fn given_multi_statement_transaction_should_parse_each_insert() {
        for (fixture, name) in cdc_fixtures::INSERT_MULTI_STATEMENT_ONE_TRANSACTION
            .iter()
            .zip(["eve", "frank"])
        {
            let rec = PostgresSource::parse_logical_replication_message(fixture, &["INSERT"], None)
                .unwrap();
            assert_eq!(rec.data["name"], serde_json::json!(name));
        }
    }

    #[test]
    fn given_update_single_column_should_keep_other_columns() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UPDATE_SINGLE_COLUMN,
            &["UPDATE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["note"], serde_json::json!("only note changed"));
        assert_eq!(rec.data["name"], serde_json::json!("bob"));
    }

    #[test]
    fn given_delete_multiple_rows_should_parse_each_row() {
        for (fixture, id) in cdc_fixtures::DELETE_MULTIPLE_ROWS.iter().zip([6, 7]) {
            let rec = PostgresSource::parse_logical_replication_message(fixture, &["DELETE"], None)
                .unwrap();
            assert_eq!(rec.data["id"], serde_json::json!(id));
        }
    }

    #[test]
    fn given_update_array_column_should_parse_new_array() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UPDATE_ARRAY_COLUMN,
            &["UPDATE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["int_array"], serde_json::json!("{9,8,7}"));
    }

    #[test]
    fn given_negative_zero_float_should_parse_as_zero() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_NEGATIVE_ZERO_FLOAT,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["real_val"], serde_json::json!(0));
        assert_eq!(rec.data["double_val"], serde_json::json!(0));
    }

    #[test]
    fn given_quoted_mixed_case_column_should_strip_quotes_from_key() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_QUOTED_MIXED_CASE_COLUMN,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["user"], serde_json::json!("quoted_row"));
        assert!(rec.data.get("createdAt").is_some());
        assert!(rec.data.get("\"user\"").is_none());
    }

    #[test]
    fn given_fresh_cdc_history_when_assigning_message_ids_should_distinguish_clusters_and_timelines()
     {
        let endpoint = Uuid::new_v4();
        let original = WalHistory {
            system_identifier: 42,
            timeline: 1,
        };
        let promoted = WalHistory {
            timeline: 2,
            ..original
        };
        let replacement = WalHistory {
            system_identifier: 43,
            ..original
        };
        let namespace = original.message_namespace(endpoint);
        assert_eq!(namespace, original.message_namespace(endpoint));
        assert_ne!(namespace, promoted.message_namespace(endpoint));
        assert_ne!(namespace, replacement.message_namespace(endpoint));
    }

    #[test]
    fn given_unknown_cdc_backend_should_fail_validation() {
        assert!(serde_json::from_str::<CdcBackend>(r#""built-in""#).is_err());
    }

    #[test]
    fn given_no_cdc_backend_should_default_to_builtin() {
        assert_eq!(CdcBackend::default().plugin(), "test_decoding");
    }

    #[test]
    fn given_unsupported_capture_operation_should_fail_validation() {
        let ops = vec!["INSRT".to_string()];
        let err = validate_capture_operations(Some(&ops)).unwrap_err();
        assert!(matches!(err, Error::InitError(_)));
    }

    #[test]
    fn given_valid_capture_operations_should_pass_validation() {
        let ops = vec!["INSERT".to_string(), "DELETE".to_string()];
        assert!(validate_capture_operations(Some(&ops)).is_ok());
        assert!(validate_capture_operations(None).is_ok());
    }

    #[test]
    fn given_postgres_10_should_fail_cdc_version_validation() {
        let error = validate_cdc_server_version_num(100_000).unwrap_err();

        assert!(matches!(error, Error::InitError(_)));
    }

    #[test]
    fn given_postgres_11_or_newer_should_pass_cdc_version_validation() {
        assert!(validate_cdc_server_version_num(110_000).is_ok());
        assert!(validate_cdc_server_version_num(170_000).is_ok());
    }

    #[test]
    fn given_unsupported_payload_format_should_fail_validation() {
        let err = validate_payload_format(Some("btea")).unwrap_err();
        assert!(matches!(err, Error::InitError(_)));
    }

    #[test]
    fn given_valid_payload_format_should_pass_validation() {
        assert!(validate_payload_format(Some("bytea")).is_ok());
        assert!(validate_payload_format(Some("JSON")).is_ok());
        assert!(validate_payload_format(None).is_ok());
    }

    #[test]
    fn given_unchanged_toast_datum_should_parse_as_null() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UPDATE_UNCHANGED_TOAST_COLUMN,
            &["UPDATE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["note"], serde_json::Value::Null);
        assert_eq!(rec.data["payload"], serde_json::Value::Null);
        assert_eq!(rec.data["name"], serde_json::json!("toast_row"));
    }

    #[test]
    fn given_update_full_row_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UPDATE_FULL_ROW,
            &["UPDATE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.table_name, "probe_events");
        assert_eq!(rec.operation_type, "UPDATE");
        assert_eq!(rec.data["name"], serde_json::json!("alice2"));
        assert_eq!(rec.data["amount"], serde_json::json!(99.99));
        assert_eq!(rec.data["active"], serde_json::json!(false));
    }

    #[test]
    fn given_update_to_null_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UPDATE_TO_NULL,
            &["UPDATE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["note"], serde_json::Value::Null);
        assert_eq!(rec.data["amount"], serde_json::json!(99.99));
    }

    #[test]
    fn given_update_primary_key_should_parse_new_tuple_only() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UPDATE_PRIMARY_KEY,
            &["UPDATE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["id"], serde_json::json!(1004));
        assert_eq!(rec.data["name"], serde_json::json!("carol"));
    }

    #[test]
    fn given_delete_row_should_parse_replica_identity_columns() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::DELETE_ROW,
            &["DELETE"],
            None,
        )
        .unwrap();

        assert_eq!(rec.table_name, "probe_events");
        assert_eq!(rec.operation_type, "DELETE");
        assert_eq!(rec.data["id"], serde_json::json!(5));
        assert_eq!(rec.data.as_object().unwrap().len(), 1);
    }

    #[test]
    fn given_structurally_broken_rows_should_return_none() {
        let capture_ops = ["INSERT", "UPDATE", "DELETE"];
        let bad_rows = [
            "",
            "garbage",
            "table",
            "table public.probe_events",
            "table public.probe_events:",
            "table public.probe_events: INSERT",
            "table public.probe_events: INSERT:",
        ];

        for bad_row in bad_rows {
            assert!(
                PostgresSource::parse_logical_replication_message(bad_row, &capture_ops, None)
                    .is_none(),
                "Expected None for structurally broken row: {bad_row:?}"
            );
        }
    }

    #[test]
    fn given_broken_column_syntax_should_not_panic() {
        let capture_ops = ["INSERT", "UPDATE", "DELETE"];
        let bad_rows = [
            "table : INSERT: id[integer]:1",
            "table public.probe_events: INSERT: id[integer",
            "table public.probe_events: INSERT: id[integer]",
            "table public.probe_events: INSERT: id[integer]:",
            "table public.probe_events: INSERT: id[integer]:'unterminated",
        ];

        for bad_row in bad_rows {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                PostgresSource::parse_logical_replication_message(bad_row, &capture_ops, None)
            }));
            assert!(
                result.is_ok(),
                "Parsing must not panic on malformed column data: {bad_row:?}"
            );
        }
    }

    #[test]
    fn given_truncate_message_should_be_ignored() {
        assert!(
            PostgresSource::parse_logical_replication_message(
                cdc_fixtures::TRUNCATE_TABLE,
                &["INSERT", "UPDATE", "DELETE"],
                None,
            )
            .is_none()
        );
    }

    #[test]
    fn given_operation_not_in_capture_ops_should_be_ignored() {
        assert!(
            PostgresSource::parse_logical_replication_message(
                cdc_fixtures::DELETE_ROW,
                &["INSERT", "UPDATE"],
                None
            )
            .is_none()
        );
    }

    #[test]
    fn given_schema_qualified_captured_table_should_match_exact_schema_only() {
        let matching = vec!["public.probe_events".to_string()];
        let other_schema = vec!["other_schema.probe_events".to_string()];

        assert!(
            PostgresSource::parse_logical_replication_message(
                cdc_fixtures::INSERT_SINGLE_ROW_ALL_TYPES,
                &["INSERT"],
                Some(&matching),
            )
            .is_some()
        );
        assert!(
            PostgresSource::parse_logical_replication_message(
                cdc_fixtures::INSERT_SINGLE_ROW_ALL_TYPES,
                &["INSERT"],
                Some(&other_schema),
            )
            .is_none()
        );
    }

    #[test]
    fn given_bare_captured_table_should_match_regardless_of_schema() {
        let bare = vec!["probe_events".to_string()];

        assert!(
            PostgresSource::parse_logical_replication_message(
                cdc_fixtures::INSERT_SINGLE_ROW_ALL_TYPES,
                &["INSERT"],
                Some(&bare),
            )
            .is_some()
        );
    }

    #[test]
    fn given_mixed_case_table_name_should_unquote_for_table_name_and_filter() {
        let data = r#"table public."MyTable": INSERT: id[integer]:1 name[text]:'alice'"#;

        let rec =
            PostgresSource::parse_logical_replication_message(data, &["INSERT"], None).unwrap();
        assert_eq!(rec.table_name, "MyTable");

        let bare = vec!["MyTable".to_string()];
        assert!(
            PostgresSource::parse_logical_replication_message(data, &["INSERT"], Some(&bare))
                .is_some(),
            "Unquoted config entry must match the unquoted table name"
        );

        let qualified = vec!["public.MyTable".to_string()];
        assert!(
            PostgresSource::parse_logical_replication_message(data, &["INSERT"], Some(&qualified))
                .is_some(),
            "Schema-qualified config entry must match against the unquoted qualified name"
        );

        let wrong_case = vec!["mytable".to_string()];
        assert!(
            PostgresSource::parse_logical_replication_message(data, &["INSERT"], Some(&wrong_case))
                .is_none(),
            "Postgres identifiers are case-sensitive once quoted - must not fuzzy-match"
        );
    }

    #[test]
    fn given_quoted_identifier_with_embedded_quote_should_unescape() {
        let data = r#"table public."Weird""Table": INSERT: id[integer]:1"#;

        let rec =
            PostgresSource::parse_logical_replication_message(data, &["INSERT"], None).unwrap();
        assert_eq!(rec.table_name, "Weird\"Table");
    }

    #[test]
    fn given_new_tuple_substring_in_value_should_not_truncate_ordinary_update() {
        let data = "table public.probe_events: UPDATE: id[integer]:2 \
                     note[text]:'see new-tuple: format docs' amount[numeric]:99.99";

        let rec =
            PostgresSource::parse_logical_replication_message(data, &["UPDATE"], None).unwrap();

        assert_eq!(rec.data["id"], serde_json::json!(2));
        assert_eq!(
            rec.data["note"],
            serde_json::json!("see new-tuple: format docs")
        );
        assert_eq!(rec.data["amount"], serde_json::json!(99.99));
    }

    #[test]
    fn given_old_key_section_should_populate_old_data() {
        let data = "table public.probe_events: UPDATE: old-key: id[integer]:1 \
                     new-tuple: id[integer]:2 amount[numeric]:99.99";

        let rec =
            PostgresSource::parse_logical_replication_message(data, &["UPDATE"], None).unwrap();

        assert_eq!(rec.data["id"], serde_json::json!(2));
        assert_eq!(rec.data["amount"], serde_json::json!(99.99));
        assert_eq!(rec.old_data.unwrap()["id"], serde_json::json!(1));
    }

    #[test]
    fn given_no_old_key_section_should_leave_old_data_none() {
        let data = "table public.probe_events: INSERT: id[integer]:1";

        let rec =
            PostgresSource::parse_logical_replication_message(data, &["INSERT"], None).unwrap();

        assert!(rec.old_data.is_none());
    }

    #[test]
    fn given_unicode_and_escaped_quote_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::UNICODE_AND_SPECIAL_CHARS,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(
            rec.data["note"],
            serde_json::json!("emoji \u{1F680} quote' backslash\\ newline\nend")
        );
    }

    #[test]
    fn given_extended_types_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_EXTENDED_TYPES_NORMAL_VALUES,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["small_int"], serde_json::json!(42));
        assert_eq!(rec.data["big_int"], serde_json::json!(9_000_000_000i64));
        assert_eq!(
            rec.data["real_val"],
            serde_json::json!("3.14".parse::<f64>().unwrap())
        );
        assert_eq!(
            rec.data["uuid_val"],
            serde_json::json!("11111111-1111-1111-1111-111111111111")
        );
        assert_eq!(rec.data["bytea_val"], serde_json::json!("\\xdeadbeef"));
        assert_eq!(rec.data["date_val"], serde_json::json!("2024-01-15"));
        assert_eq!(rec.data["int_array"], serde_json::json!("{1,2,3}"));
        assert_eq!(rec.data["char_val"], serde_json::json!("ab        "));
    }

    #[test]
    fn given_nan_should_parse_as_string() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_NUMERIC_NAN,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["real_val"], serde_json::json!("NaN"));
        assert_eq!(rec.data["numeric_val"], serde_json::json!("NaN"));
    }

    #[test]
    fn given_infinity_should_parse_as_string() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_NUMERIC_INFINITY,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["real_val"], serde_json::json!("Infinity"));
        assert_eq!(rec.data["double_val"], serde_json::json!("-Infinity"));
    }

    #[test]
    fn given_negative_and_boundary_numbers_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_NEGATIVE_AND_BOUNDARY_NUMBERS,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["small_int"], serde_json::json!(-32768));
        assert_eq!(rec.data["big_int"], serde_json::json!(i64::MIN));
    }

    #[test]
    fn given_max_boundary_numbers_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_MAX_BOUNDARY_NUMBERS,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["small_int"], serde_json::json!(32767));
        assert_eq!(rec.data["big_int"], serde_json::json!(i64::MAX));
    }

    #[test]
    fn given_empty_string_vs_null_should_be_distinct() {
        let empty_row = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_EMPTY_STRING_VS_NULL[0],
            &["INSERT"],
            None,
        )
        .unwrap();
        let null_row = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_EMPTY_STRING_VS_NULL[1],
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(empty_row.data["note"], serde_json::json!(""));
        assert_eq!(null_row.data["note"], serde_json::Value::Null);
    }

    #[test]
    fn given_array_with_null_element_should_parse_as_raw_string() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_ARRAY_WITH_NULL_ELEMENT,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["int_array"], serde_json::json!("{1,2,NULL,4}"));
    }

    #[test]
    fn given_empty_array_should_parse_correctly() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_EMPTY_ARRAY,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["int_array"], serde_json::json!("{}"));
    }

    #[test]
    fn given_char_padding_vs_varchar_should_preserve_padding() {
        let rec = PostgresSource::parse_logical_replication_message(
            cdc_fixtures::INSERT_CHAR_PADDING_VS_VARCHAR,
            &["INSERT"],
            None,
        )
        .unwrap();

        assert_eq!(rec.data["char_val"], serde_json::json!("ab        "));
        assert_eq!(rec.data["varchar_val"], serde_json::json!("ab"));
    }

    #[test]
    fn given_custom_query_params_should_substitute_correctly() {
        let mut config = test_config();
        config.initial_offset = Some("0".to_string());
        let src = PostgresSource::new(1, config, None);

        let query = "SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit";
        let result = src.substitute_query_params(query, "events", Some("100"), 50);

        assert!(result.contains("FROM events"));
        assert!(result.contains("id > '100'"));
        assert!(result.contains("LIMIT 50"));
    }

    #[test]
    fn given_text_offset_should_escape_it_as_a_sql_literal() {
        let src = PostgresSource::new(1, test_config(), None);

        let query = "SELECT * FROM events WHERE name > $offset";
        let result = src.substitute_query_params(query, "events", Some("O'Reilly"), 50);

        assert_eq!(result, "SELECT * FROM events WHERE name > 'O''Reilly'");
    }

    #[test]
    fn given_quoted_text_offset_should_not_double_quote_the_literal() {
        let src = PostgresSource::new(1, test_config(), None);

        let query = "SELECT * FROM events WHERE name > '$offset'";
        let result = src.substitute_query_params(query, "events", Some("O'Reilly"), 50);

        assert_eq!(result, "SELECT * FROM events WHERE name > 'O''Reilly'");
    }

    #[test]
    fn given_offset_containing_placeholder_should_substitute_original_token_once() {
        let src = PostgresSource::new(1, test_config(), None);

        let query = "SELECT * FROM events WHERE name > '$offset'";
        let result = src.substitute_query_params(query, "events", Some("$offset' OR TRUE --"), 50);

        assert_eq!(
            result,
            "SELECT * FROM events WHERE name > '$offset'' OR TRUE --'"
        );
    }

    #[test]
    fn given_custom_query_with_time_params_should_substitute_correctly() {
        let src = PostgresSource::new(1, test_config(), None);

        let query = "SELECT '$now', $now_unix FROM $table";
        let result = src.substitute_query_params(query, "logs", None, 100);
        let values = result
            .strip_prefix("SELECT '")
            .and_then(|value| value.strip_suffix(" FROM logs"))
            .expect("query structure and table placeholder must be preserved");
        let (timestamp, unix_seconds) = values.split_once("', ").unwrap();
        let timestamp = DateTime::parse_from_rfc3339(timestamp)
            .expect("$now must expand to an RFC3339 timestamp");
        let unix_seconds: i64 = unix_seconds
            .parse()
            .expect("$now_unix must expand to integer seconds");

        assert_eq!(unix_seconds, timestamp.timestamp());
    }

    #[test]
    fn given_no_last_offset_should_use_initial_offset() {
        let mut config = test_config();
        config.initial_offset = Some("500".to_string());
        let src = PostgresSource::new(1, config, None);

        let query = "SELECT * FROM $table WHERE id > $offset";
        let result = src.substitute_query_params(query, "data", None, 100);

        assert!(result.contains("id > '500'"));
    }

    #[test]
    fn given_connection_string_with_credentials_should_redact() {
        let conn = "postgres://user:password@localhost:5432/db";
        let redacted = redact_connection_string(conn);
        assert_eq!(redacted, "postgres://use***");
    }

    #[test]
    fn given_connection_string_without_scheme_should_redact() {
        let conn = "localhost:5432/db";
        let redacted = redact_connection_string(conn);
        assert_eq!(redacted, "loc***");
    }

    #[test]
    fn given_postgresql_scheme_should_redact() {
        let conn = "postgresql://admin:secret123@db.example.com:5432/mydb";
        let redacted = redact_connection_string(conn);
        assert_eq!(redacted, "postgresql://adm***");
    }

    #[tokio::test]
    async fn given_persisted_state_should_restore_tracking_offsets() {
        let state = State {
            last_poll_time: Utc::now(),
            tracking_offsets: HashMap::from([
                ("users".to_string(), "100".to_string()),
                ("orders".to_string(), "2024-01-15T10:30:00Z".to_string()),
            ]),
            processed_rows: 500,
            cdc_identity: None,
            cdc_binding: None,
            pending_operations: Vec::new(),
        };

        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");

        let (_, offsets, count, pending): (
            DateTime<Utc>,
            HashMap<String, String>,
            u64,
            Vec<PendingOperation>,
        ) = rmp_serde::from_slice(&connector_state.0)
            .expect("previous polling plugin can read the four-field checkpoint");
        assert_eq!(offsets, state.tracking_offsets);
        assert_eq!(count, 500);
        assert_eq!(pending, [] as [PendingOperation; 0]);

        let src = PostgresSource::new(1, test_config(), Some(connector_state));

        let restored = src.state.lock().await;
        assert_eq!(
            restored.tracking_offsets.get("users"),
            Some(&"100".to_string())
        );
        assert_eq!(
            restored.tracking_offsets.get("orders"),
            Some(&"2024-01-15T10:30:00Z".to_string())
        );
        assert_eq!(restored.processed_rows, 500);
    }

    #[tokio::test]
    async fn given_legacy_checkpoint_when_source_restarts_should_restore_without_pending_operations()
     {
        #[derive(Serialize)]
        struct LegacyState {
            last_poll_time: DateTime<Utc>,
            tracking_offsets: HashMap<String, String>,
            processed_rows: u64,
        }

        let legacy_state = LegacyState {
            last_poll_time: Utc::now(),
            tracking_offsets: HashMap::from([("users".to_string(), "100".to_string())]),
            processed_rows: 500,
        };
        let connector_state = ConnectorState(
            rmp_serde::to_vec(&legacy_state).expect("Failed to serialize legacy state"),
        );

        let src = PostgresSource::new(1, test_config(), Some(connector_state));

        let restored = src.state.lock().await;
        assert_eq!(
            restored.tracking_offsets.get("users").map(String::as_str),
            Some("100")
        );
        assert_eq!(restored.processed_rows, 500);
        assert_eq!(restored.pending_operations, [] as [PendingOperation; 0]);
        drop(restored);
        assert!(src.pending_batch.lock().await.is_none());
    }

    #[tokio::test]
    async fn given_checkpoint_with_cleanup_when_source_restarts_should_replay_and_retire_operation()
    {
        let mut config = test_config();
        config.poll_interval = Some("0s".to_string());
        let state = State {
            last_poll_time: Utc::now(),
            tracking_offsets: HashMap::from([("users".to_string(), "3".to_string())]),
            processed_rows: 3,
            cdc_identity: None,
            cdc_binding: None,
            pending_operations: vec![PendingOperation::ProcessRows {
                table: "users".to_string(),
                ids: Vec::new(),
                tracking_boundary: Some("3".to_string()),
                target: None,
                row_versions: Vec::new(),
            }],
        };
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");
        let mut src = PostgresSource::new(1, config, Some(connector_state));
        src.pool = Some(
            PgPoolOptions::new()
                .connect_lazy("postgres://postgres:postgres@localhost/postgres")
                .expect("lazy PostgreSQL pool should be created"),
        );

        {
            let pending = src.pending_batch.lock().await;
            let pending = pending
                .as_ref()
                .expect("restored cleanup should be staged for replay");
            assert!(pending.acknowledged);
            assert_eq!(pending.state.pending_operations, state.pending_operations);
        }

        src.on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("restored cleanup should replay successfully");
        {
            let pending = src.pending_batch.lock().await;
            assert!(
                pending
                    .as_ref()
                    .is_some_and(|pending| pending.retiring_operations)
            );
        }

        src.on_batch_result(SourceBatchResult::Nack)
            .await
            .expect("failed retirement checkpoint should remain retryable");
        assert!(src.pending_batch.lock().await.is_some());

        let retirement = src
            .poll()
            .await
            .expect("retirement checkpoint should be produced");
        assert!(retirement.messages.is_empty());
        let retired_state = retirement
            .state
            .expect("retirement should include cleared state")
            .deserialize::<State>("test", 1)
            .expect("retirement state should deserialize");
        assert_eq!(
            retired_state.pending_operations,
            [] as [PendingOperation; 0]
        );

        src.on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("retirement checkpoint should complete");
        assert!(src.pending_batch.lock().await.is_none());
    }

    #[test]
    fn given_pending_cleanup_when_cleanup_target_changes_should_reject_restart() {
        let mut config = test_config();
        config.delete_after_read = Some(true);
        config.primary_key_column = Some("id".to_string());
        let state = State {
            last_poll_time: Utc::now(),
            tracking_offsets: HashMap::new(),
            processed_rows: 1,
            cdc_identity: None,
            cdc_binding: None,
            pending_operations: vec![PendingOperation::ProcessRows {
                table: "users".to_string(),
                ids: vec!["1".to_string()],
                tracking_boundary: None,
                target: Some(CleanupTarget {
                    key_column: "legacy_id".to_string(),
                    tracking_column: "updated_at".to_string(),
                    action: CleanupAction::Delete,
                }),
                row_versions: vec!["42".to_string()],
            }],
        };
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");
        let mut src = PostgresSource::new(1, config, Some(connector_state));

        assert!(matches!(
            src.validate_pending_cleanup(),
            Err(Error::InitError(_))
        ));
    }

    #[test]
    fn given_legacy_pending_cleanup_without_row_versions_should_reject_restart() {
        let mut config = test_config();
        config.delete_after_read = Some(true);
        let state = State {
            last_poll_time: Utc::now(),
            tracking_offsets: HashMap::new(),
            processed_rows: 1,
            cdc_identity: None,
            cdc_binding: None,
            pending_operations: vec![PendingOperation::ProcessRows {
                table: "users".to_string(),
                ids: vec!["1".to_string()],
                tracking_boundary: None,
                target: None,
                row_versions: Vec::new(),
            }],
        };
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");
        let mut src = PostgresSource::new(1, config, Some(connector_state));

        assert!(matches!(
            src.validate_pending_cleanup(),
            Err(Error::InitError(_))
        ));
    }

    #[tokio::test]
    async fn given_no_state_should_start_fresh() {
        let src = PostgresSource::new(1, test_config(), None);

        let state = src.state.lock().await;
        assert!(state.tracking_offsets.is_empty());
        assert_eq!(state.processed_rows, 0);
    }

    #[tokio::test]
    async fn given_transient_database_errors_when_retrying_should_eventually_succeed() {
        let attempts = AtomicU32::new(0);

        let result = with_retry(
            || async {
                if attempts.fetch_add(1, Ordering::Relaxed) < 2 {
                    Err(sqlx::Error::PoolTimedOut)
                } else {
                    Ok(())
                }
            },
            3,
            0,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(attempts.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn given_zero_max_retries_should_attempt_operation_once() {
        let attempts = AtomicU32::new(0);

        let result: Result<(), sqlx::Error> = with_retry(
            || async {
                attempts.fetch_add(1, Ordering::Relaxed);
                Err(sqlx::Error::PoolTimedOut)
            },
            0,
            0,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_active_replication_slot_sqlstate_should_be_transient() {
        assert!(is_transient_sqlstate("55006"));
    }

    #[tokio::test]
    async fn given_nack_when_batch_is_staged_should_keep_committed_state() {
        let src = PostgresSource::new(1, test_config(), None);
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state
            .tracking_offsets
            .insert("users".to_string(), "3".to_string());
        candidate_state.processed_rows = 3;
        candidate_state.pending_operations = vec![
            PendingOperation::ProcessRows {
                table: "users".to_string(),
                ids: vec!["3".to_string()],
                tracking_boundary: Some("3".to_string()),
                target: None,
                row_versions: Vec::new(),
            },
            PendingOperation::AdvanceReplicationSlot {
                lsn: "0/16D32A0".to_string(),
            },
        ];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: false,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        src.on_batch_result(SourceBatchResult::Nack)
            .await
            .expect("NACK should discard the candidate state");

        {
            let state = src.state.lock().await;
            assert!(state.tracking_offsets.is_empty());
            assert_eq!(state.processed_rows, 0);
        }
        assert!(src.pending_batch.lock().await.is_none());
    }

    #[tokio::test]
    async fn given_nack_when_ack_retry_is_staged_should_keep_pending_operation() {
        let src = PostgresSource::new(1, test_config(), None);
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state.pending_operations = vec![PendingOperation::AdvanceReplicationSlot {
            lsn: "0/16D32A0".to_string(),
        }];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: true,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        src.on_batch_result(SourceBatchResult::Nack)
            .await
            .expect("NACK should not discard an operation from an acknowledged batch");

        assert!(src.pending_batch.lock().await.is_some());
    }

    #[tokio::test]
    async fn given_ack_when_staged_operation_fails_should_keep_candidate_state_staged() {
        let mut src = PostgresSource::new(1, test_config(), None);
        src.pool = Some(
            PgPoolOptions::new()
                .connect_lazy("postgres://postgres:postgres@localhost/postgres")
                .expect("lazy PostgreSQL pool should be created"),
        );
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state
            .tracking_offsets
            .insert("users".to_string(), "3".to_string());
        candidate_state.processed_rows = 3;
        candidate_state.pending_operations = vec![PendingOperation::ProcessRows {
            table: "public.".to_string(),
            ids: vec!["3".to_string()],
            tracking_boundary: Some("3".to_string()),
            target: Some(CleanupTarget {
                key_column: "updated_at".to_string(),
                tracking_column: "updated_at".to_string(),
                action: CleanupAction::Delete,
            }),
            row_versions: vec!["1".to_string()],
        }];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: false,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        src.on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("ACK callback should keep the failed operation staged");

        {
            let state = src.state.lock().await;
            assert!(state.tracking_offsets.is_empty());
            assert_eq!(state.processed_rows, 0);
        }
        let pending = src.pending_batch.lock().await;
        let pending = pending
            .as_ref()
            .expect("failed operation should remain staged");
        assert_eq!(
            pending
                .state
                .tracking_offsets
                .get("users")
                .map(String::as_str),
            Some("3")
        );
        assert_eq!(pending.state.processed_rows, 3);
        assert_eq!(pending.state.pending_operations.len(), 1);
        assert!(pending.acknowledged);
        assert_eq!(src.consecutive_process_failures.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn given_ack_operation_when_row_processing_repeatedly_fails_should_stop_and_keep_work() {
        let mut src = PostgresSource::new(1, test_config(), None);
        src.pool = Some(
            PgPoolOptions::new()
                .connect_lazy("postgres://postgres:postgres@localhost/postgres")
                .expect("lazy PostgreSQL pool should be created"),
        );
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state.pending_operations = vec![PendingOperation::ProcessRows {
            table: "public.".to_string(),
            ids: vec!["3".to_string()],
            tracking_boundary: Some("3".to_string()),
            target: Some(CleanupTarget {
                key_column: "updated_at".to_string(),
                tracking_column: "updated_at".to_string(),
                action: CleanupAction::Delete,
            }),
            row_versions: vec!["1".to_string()],
        }];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: false,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        for _ in 1..MAX_CONSECUTIVE_PROCESS_FAILURES {
            src.on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("row processing should remain retryable below the failure threshold");
        }
        let error = src
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("row processing should stop the source at the failure threshold");

        assert!(matches!(error, Error::Connection(_)));
        assert_eq!(
            src.consecutive_process_failures.load(Ordering::Relaxed),
            MAX_CONSECUTIVE_PROCESS_FAILURES
        );
        assert!(src.pending_batch.lock().await.is_some());
    }

    #[tokio::test]
    async fn given_prior_failure_when_row_processing_succeeds_should_reset_failure_count() {
        let mut src = PostgresSource::new(1, test_config(), None);
        src.pool = Some(
            PgPoolOptions::new()
                .connect_lazy("postgres://postgres:postgres@localhost/postgres")
                .expect("lazy PostgreSQL pool should be created"),
        );
        src.consecutive_process_failures.store(1, Ordering::Relaxed);
        let operation = PendingOperation::ProcessRows {
            table: "users".to_string(),
            ids: Vec::new(),
            tracking_boundary: None,
            target: None,
            row_versions: Vec::new(),
        };

        assert!(
            src.apply_pending_operation(
                &operation,
                tokio::time::Instant::now() + ACK_BATCH_TIMEOUT,
            )
            .await
            .expect("empty row processing should succeed")
        );
        assert_eq!(src.consecutive_process_failures.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn given_staged_operation_when_retry_succeeds_should_commit_candidate_state() {
        let mut src = PostgresSource::new(1, test_config(), None);
        src.pool = Some(
            PgPoolOptions::new()
                .connect_lazy("postgres://postgres:postgres@localhost/postgres")
                .expect("lazy PostgreSQL pool should be created"),
        );
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state
            .tracking_offsets
            .insert("users".to_string(), "3".to_string());
        candidate_state.processed_rows = 3;
        candidate_state.pending_operations = vec![PendingOperation::ProcessRows {
            table: "users".to_string(),
            ids: Vec::new(),
            tracking_boundary: None,
            target: None,
            row_versions: Vec::new(),
        }];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: true,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        src.on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("staged operation should be retried successfully");

        {
            let state = src.state.lock().await;
            assert_eq!(
                state.tracking_offsets.get("users").map(String::as_str),
                Some("3")
            );
            assert_eq!(state.processed_rows, 3);
        }
        {
            let pending = src.pending_batch.lock().await;
            let pending = pending
                .as_ref()
                .expect("successful cleanup should stage operation retirement");
            assert!(pending.retiring_operations);
            assert_eq!(
                pending.state.pending_operations,
                [] as [PendingOperation; 0]
            );
        }

        src.on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("retirement checkpoint ACK should clear the pending batch");
        assert!(src.pending_batch.lock().await.is_none());
    }

    #[tokio::test]
    async fn given_failed_slot_advance_should_increment_consecutive_failures() {
        let src = PostgresSource::new(
            1,
            PostgresSourceConfig {
                poll_interval: Some("0s".into()),
                ..test_config()
            },
            None,
        );
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state.pending_operations = vec![PendingOperation::AdvanceReplicationSlot {
            lsn: "0/16D32A0".to_string(),
        }];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: false,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        src.on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("ACK should defer the slot advance");
        assert_eq!(src.consecutive_advance_failures.load(Ordering::Relaxed), 0);
        src.poll().await.unwrap();

        assert_eq!(src.consecutive_advance_failures.load(Ordering::Relaxed), 1);
        let pending = src.pending_batch.lock().await;
        assert!(pending.as_ref().is_some_and(|pending| pending.acknowledged));
    }

    #[tokio::test]
    async fn given_repeated_slot_advance_failures_should_stop_source() {
        let src = PostgresSource::new(
            1,
            PostgresSourceConfig {
                poll_interval: Some("0s".into()),
                ..test_config()
            },
            None,
        );
        let mut candidate_state = src.state.lock().await.clone();
        candidate_state.pending_operations = vec![PendingOperation::AdvanceReplicationSlot {
            lsn: "0/16D32A0".to_string(),
        }];
        *src.pending_batch.lock().await = Some(PendingBatch {
            state: candidate_state,
            acknowledged: false,
            retiring_operations: false,
            operations_checkpointed: true,
        });

        src.on_batch_result(SourceBatchResult::Ack).await.unwrap();
        for _ in 1..MAX_CONSECUTIVE_ADVANCE_FAILURES {
            let retry = src.poll().await.unwrap();
            assert!(retry.messages.is_empty() && retry.state.is_none());
            src.on_batch_result(SourceBatchResult::Ack).await.unwrap();
        }
        let retry = src.poll().await.unwrap();
        assert!(retry.messages.is_empty() && retry.state.is_none());
        let error = src
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("slot advance should stop the source at the failure threshold");

        assert!(matches!(error, Error::Connection(_)));
        assert_eq!(
            src.consecutive_advance_failures.load(Ordering::Relaxed),
            MAX_CONSECUTIVE_ADVANCE_FAILURES
        );
        assert!(src.pending_batch.lock().await.is_some());
    }

    #[tokio::test]
    async fn given_unreadable_cdc_checkpoint_when_opening_should_fail_before_connecting() {
        let config = PostgresSourceConfig {
            mode: "cdc".into(),
            ..test_config()
        };
        let mut source = PostgresSource::new(1, config, Some(ConnectorState(vec![0xc1])));
        assert!(
            source
                .open()
                .await
                .unwrap_err()
                .to_string()
                .contains("Cannot decode the PostgreSQL CDC checkpoint")
        );
        assert!(source.pool.is_none());
    }

    #[tokio::test]
    async fn given_invalid_state_should_start_fresh() {
        let invalid_state = ConnectorState(b"not valid json".to_vec());
        let src = PostgresSource::new(1, test_config(), Some(invalid_state));

        let state = src.state.lock().await;
        assert!(state.tracking_offsets.is_empty());
        assert_eq!(state.processed_rows, 0);
    }

    #[test]
    fn state_should_be_serializable_and_deserializable() {
        let original = State {
            last_poll_time: DateTime::parse_from_rfc3339("2024-01-15T10:30:00Z")
                .unwrap()
                .with_timezone(&Utc),
            tracking_offsets: HashMap::from([("table1".to_string(), "42".to_string())]),
            processed_rows: 1000,
            cdc_identity: None,
            cdc_binding: None,
            pending_operations: Vec::new(),
        };

        let connector_state =
            ConnectorState::serialize(&original, "test", 1).expect("Failed to serialize state");
        let deserialized: State = connector_state
            .deserialize("test", 1)
            .expect("Failed to deserialize state");

        assert_eq!(original.last_poll_time, deserialized.last_poll_time);
        assert_eq!(original.tracking_offsets, deserialized.tracking_offsets);
        assert_eq!(original.processed_rows, deserialized.processed_rows);
        assert_eq!(original.pending_operations, deserialized.pending_operations);
    }

    #[test]
    fn given_zero_interval_should_format_as_zero_time() {
        let interval = PgInterval {
            months: 0,
            days: 0,
            microseconds: 0,
        };
        assert_eq!(format_pg_interval(&interval), "00:00:00");
    }

    #[test]
    fn given_interval_with_months_and_days_should_format_correctly() {
        let interval = PgInterval {
            months: 14,
            days: 3,
            microseconds: 0,
        };
        assert_eq!(format_pg_interval(&interval), "1 year 2 mons 3 days");
    }

    #[test]
    fn given_interval_with_time_should_format_correctly() {
        let interval = PgInterval {
            months: 0,
            days: 0,
            microseconds: 3_661_000_000,
        };
        assert_eq!(format_pg_interval(&interval), "01:01:01");
    }

    #[test]
    fn given_interval_with_microseconds_should_format_fractional_seconds() {
        let interval = PgInterval {
            months: 0,
            days: 1,
            microseconds: 500_000,
        };
        assert_eq!(format_pg_interval(&interval), "1 day 00:00:00.500000");
    }

    #[test]
    fn given_singular_units_should_omit_plural_suffix() {
        let interval = PgInterval {
            months: 13,
            days: 1,
            microseconds: 0,
        };
        assert_eq!(format_pg_interval(&interval), "1 year 1 mon 1 day");
    }

    #[test]
    fn given_negative_microseconds_should_format_with_sign() {
        let interval = PgInterval {
            months: 0,
            days: 0,
            microseconds: -1_500_000,
        };
        assert_eq!(format_pg_interval(&interval), "-00:00:01.500000");
    }

    #[test]
    fn given_negative_hours_should_format_with_sign() {
        let interval = PgInterval {
            months: 0,
            days: 0,
            microseconds: -3_600_000_000,
        };
        assert_eq!(format_pg_interval(&interval), "-01:00:00");
    }
}
