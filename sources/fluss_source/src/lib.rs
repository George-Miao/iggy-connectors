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

//! Reads an Apache Fluss log table bucket by bucket and produces each row as a JSON message.

mod mapping;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat};
use fluss::client::{FlussConnection, LogScanner};
use fluss::config::Config;
use fluss::metadata::{DataField, RowType, TableInfo, TablePath};
use fluss::record::ScanRecords;
use fluss::row::InternalRow;
use fluss::rpc::message::OffsetSpec;
use futures::future::join_all;
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source,
    retry::exponential_backoff, source::SourceBatchResult, source_connector,
};
use secrecy::{ExposeSecret, SecretString};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, PoisonError, Weak};
use std::time::Duration;
use tokio::net::lookup_host;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, timeout};
use tracing::{debug, error, info, warn};

source_connector!(FlussSource);

const CONNECTOR_NAME: &str = "Apache Fluss source";
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The client adds `poll_timeout` to the current instant and the connector adds the two limits
/// together. Both additions panic on overflow, which this cap keeps out of reach.
const MAX_TIMEOUT: Duration = Duration::from_hours(24);
const MIN_PAUSE_AFTER_FAILED_POLL: Duration = Duration::from_secs(1);
/// The wait before connecting again doubles up to this. Every client replaced while a server
/// stays silent is kept in memory by fluss-rs 1.0, so the attempts have to thin out.
const MAX_WAIT_BEFORE_RECONNECT: Duration = Duration::from_mins(5);
/// Replaced clients that still wait on the cluster, at which a due reconnect checks the client
/// in place instead of replacing it.
/// fluss-rs 1.0 lets a fetch or an offset request outlive its client, and on a connection that
/// stays silent it never ends, so without a cap every reconnect would leave its sockets behind.
const MAX_REPLACED_CLIENTS_WAITING: usize = 3;
/// What an operator can do about a bucket that is set aside, for the error of the poll and for
/// the reports after it.
const SET_ASIDE_ADVICE: &str = "A bucket past its end is read again when the table reaches its \
    offset. One before its earliest offset stays unread until the saved state is removed and the \
    connector starts again from a starting_offset that the table holds";
const LOG_TABLE_TYPE: &str = "log";
const JSON_PAYLOAD_FORMAT: &str = "json";
const METADATA_BUCKET: &str = "_fluss_bucket";
const METADATA_OFFSET: &str = "_fluss_offset";
const METADATA_TIMESTAMP: &str = "_fluss_timestamp";
const METADATA_PREFIX: &str = "_fluss_";
/// `ProducedMessage::origin_timestamp` is in microseconds, and Fluss record timestamps are in
/// milliseconds.
const MICROS_PER_MILLI: u64 = 1_000;
const INITIAL_PAYLOAD_CAPACITY: usize = 128;
/// Set on every message id. Sending replaces a zero id with a random one, which bucket 0,
/// offset 0 would otherwise get on every delivery.
const MESSAGE_ID_TAG: u128 = 1 << 127;

/// Deliberately not `Serialize`. The runtime hands plugin configuration over as raw JSON and
/// never serializes this struct, so leaving it out keeps `sasl_password` unserializable.
#[derive(Debug, Deserialize)]
pub struct FlussSourceConfig {
    /// Coordinator server addresses, separated by commas.
    pub bootstrap_servers: String,
    /// Database of the table.
    pub database: String,
    /// Log table to read.
    pub table: String,
    /// Only `log` is accepted today. A primary-key table streams a changelog whose change
    /// types need their own mapping onto messages, so the value is validated rather than
    /// silently ignored.
    pub table_type: Option<String>,
    /// `earliest` (default), `latest`, or an explicit numeric offset applied to every bucket.
    pub starting_offset: Option<StartingOffsetValue>,
    /// Columns written to each message. Omit to write every column. An empty list or a repeated
    /// name is rejected. The runtime encodes each JSON object again, so the order is not kept.
    pub columns: Option<Vec<String>>,
    /// Delay before each poll, `1s` by default. It never runs past a planned reconnect.
    pub poll_interval: Option<String>,
    /// How long one poll waits on the server for records, `5s` by default.
    pub poll_timeout: Option<String>,
    /// How long the cluster may take to answer, when the connector opens and while it reads,
    /// `30s` by default.
    pub request_timeout: Option<String>,
    /// Most records one poll returns, 500 by default.
    pub batch_size: Option<u32>,
    /// Only `json` is accepted today. `arrow_ipc` needs the batch scanner and a different
    /// offset-tracking path, so it is rejected rather than quietly downgraded.
    pub payload_format: Option<String>,
    /// Adds the bucket, offset and timestamp of each row under the `_fluss_` prefix, so a column
    /// under that prefix is rejected while it is on. Off by default.
    pub include_metadata: Option<bool>,
    /// Turns SASL/PLAIN on together with `sasl_password`.
    pub sasl_username: Option<String>,
    /// Password for SASL/PLAIN.
    #[serde(default, deserialize_with = "deserialize_password")]
    pub sasl_password: Option<SecretString>,
    /// Logs the count of each batch at info instead of debug. Off by default.
    pub verbose_logging: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct State {
    /// Next offset to read per bucket. It holds every bucket the table had when it was saved.
    bucket_offsets: HashMap<i32, i64>,
    messages_produced: u64,
    /// The table the offsets were read from, set by `open()` before anything is saved.
    table: Option<TableIdentity>,
    /// Unconvertible rows this run dropped, reported when the connector closes. It moves with
    /// the offsets on ACK, so rows read again after a NACK are not counted twice, and it is
    /// not persisted.
    #[serde(skip)]
    rows_skipped: u64,
}

/// Offsets only mean something for the table they were read from. A table dropped and created
/// again under the same name gets a new id. Ids start over in every cluster, so a table of that
/// name on another cluster can have the same id, and its creation time tells the two apart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TableIdentity {
    database: String,
    table: String,
    table_id: i64,
    /// Milliseconds since the Unix epoch, as the cluster reports them.
    created_time: i64,
}

impl TableIdentity {
    fn new(table_path: &TablePath, table_info: &TableInfo) -> Self {
        Self {
            database: table_path.database().to_owned(),
            table: table_path.table().to_owned(),
            table_id: table_info.get_table_id(),
            created_time: table_info.get_created_time(),
        }
    }
}

impl std::fmt::Display for TableIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "'{}.{}' (id {}, created at ",
            self.database, self.table, self.table_id
        )?;
        match DateTime::from_timestamp_millis(self.created_time) {
            Some(created) => write!(
                formatter,
                "{})",
                created.to_rfc3339_opts(SecondsFormat::Millis, true)
            ),
            None => write!(formatter, "{} ms)", self.created_time),
        }
    }
}

/// What the connector asks of an open table. The cluster answers in production. The unit tests
/// put a scripted table behind it, since a real scanner cannot be made to fail after it moved
/// past rows or to stop answering.
#[async_trait]
trait TableClient: Send + Sync {
    async fn poll(&self, timeout: Duration) -> fluss::error::Result<ScanRecords>;

    /// Points the scanner at these offsets. A bucket that is left out keeps its position.
    async fn seek(&self, offsets: &HashMap<i32, i64>) -> fluss::error::Result<()>;

    /// Stops fetching a bucket.
    async fn unsubscribe(&self, bucket: i32) -> fluss::error::Result<()>;

    async fn list_offsets(
        &self,
        buckets: &[i32],
        offset_spec: OffsetSpec,
    ) -> fluss::error::Result<HashMap<i32, i64>>;

    /// The table that goes by the name now, which is another one once it was created again.
    async fn current_table(&self) -> fluss::error::Result<TableIdentity>;

    /// What every fetch and offset request of the client holds on to while it waits. fluss-rs
    /// 1.0 does not cancel them when the client is dropped, so a replaced client has let go of
    /// its connections once this is gone.
    fn waiting(&self) -> Weak<dyn Send + Sync>;
}

/// The scanner and the connection it reads through. The connection is kept for the offset
/// requests.
struct ClusterTable {
    connection: FlussConnection,
    scanner: LogScanner,
    table_path: TablePath,
}

#[async_trait]
impl TableClient for ClusterTable {
    async fn poll(&self, timeout: Duration) -> fluss::error::Result<ScanRecords> {
        self.scanner.poll(timeout).await
    }

    async fn seek(&self, offsets: &HashMap<i32, i64>) -> fluss::error::Result<()> {
        self.scanner.subscribe_buckets(offsets).await
    }

    async fn unsubscribe(&self, bucket: i32) -> fluss::error::Result<()> {
        self.scanner.unsubscribe(bucket).await
    }

    async fn list_offsets(
        &self,
        buckets: &[i32],
        offset_spec: OffsetSpec,
    ) -> fluss::error::Result<HashMap<i32, i64>> {
        self.connection
            .get_admin()?
            .list_offsets(&self.table_path, buckets, offset_spec)
            .await
    }

    async fn current_table(&self) -> fluss::error::Result<TableIdentity> {
        let table_info = self
            .connection
            .get_admin()?
            .get_table_info(&self.table_path)
            .await?;
        Ok(TableIdentity::new(&self.table_path, &table_info))
    }

    fn waiting(&self) -> Weak<dyn Send + Sync> {
        let connections: Arc<dyn Send + Sync> = self.connection.get_connections();
        Arc::downgrade(&connections)
    }
}

struct Reader {
    client: Box<dyn TableClient>,
    /// When the cluster last answered the check that it still does. `None` before the first
    /// check, which the first poll of a reader therefore makes.
    checked_at: Option<Instant>,
    /// The end offset of each bucket at that check. A bucket only grows, so a reader that is
    /// short of one has rows waiting, however old the check is.
    end_offsets: HashMap<i32, i64>,
    /// Buckets this reader no longer fetches, because their offset lies outside what they
    /// hold. In fluss-rs 1.0 the error of one fetch ends the poll and drops the records that
    /// the poll had collected from other buckets, so a bucket that fails every fetch can keep
    /// the rows of every other bucket from ever arriving.
    set_aside: HashSet<i32>,
    /// The bootstrap servers the client got, by name and address.
    bootstrap: Vec<BootstrapServer>,
}

impl Reader {
    fn new(client: impl TableClient + 'static, bootstrap: Vec<BootstrapServer>) -> Self {
        Self {
            client: Box::new(client),
            checked_at: None,
            end_offsets: HashMap::new(),
            set_aside: HashSet::new(),
            bootstrap,
        }
    }
}

/// A configured bootstrap server and the address that the client got for it.
#[derive(Debug)]
struct BootstrapServer {
    name: String,
    address: SocketAddr,
}

impl std::fmt::Display for BootstrapServer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} ({})", self.name, self.address)
    }
}

/// A batch handed to the runtime and not acknowledged yet, kept with the records it was built
/// from so that a rejected batch can be built again from the same rows.
struct StagedBatch {
    state: State,
    records: ScanRecords,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartingOffset {
    Earliest,
    Latest,
    Explicit(i64),
}

/// `starting_offset` as written in the configuration. A TOML integer, or an environment
/// override made of digits, reaches the connector as a number rather than a string.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum StartingOffsetValue {
    /// An offset given as a number.
    Offset(i64),
    /// `earliest`, `latest`, or an offset given as text.
    Name(String),
}

impl FromStr for StartingOffset {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "earliest" => Ok(Self::Earliest),
            "latest" => Ok(Self::Latest),
            other => other
                .parse::<i64>()
                .map_err(|_| invalid_starting_offset(other))
                .and_then(Self::try_from),
        }
    }
}

impl TryFrom<i64> for StartingOffset {
    type Error = Error;

    fn try_from(offset: i64) -> Result<Self, Self::Error> {
        if offset >= 0 {
            Ok(Self::Explicit(offset))
        } else {
            Err(invalid_starting_offset(offset))
        }
    }
}

impl TryFrom<&StartingOffsetValue> for StartingOffset {
    type Error = Error;

    fn try_from(value: &StartingOffsetValue) -> Result<Self, Self::Error> {
        match value {
            StartingOffsetValue::Offset(offset) => Self::try_from(*offset),
            StartingOffsetValue::Name(name) => name.parse(),
        }
    }
}

fn invalid_starting_offset(value: impl std::fmt::Display) -> Error {
    Error::InitError(format!(
        "invalid starting_offset '{value}' for {CONNECTOR_NAME}, expected 'earliest', 'latest' or \
         a non-negative offset"
    ))
}

/// The runtime turns an environment value that reads as a number, a boolean or a bracketed list
/// into that JSON type, and serde's type error quotes the value it rejects, which the SDK logs.
/// The error here leaves the value out.
fn deserialize_password<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SecretString>, D::Error> {
    Option::<String>::deserialize(deserializer)
        .map(|password| password.map(SecretString::from))
        .map_err(|_| D::Error::custom("sasl_password must be a string"))
}

/// Reads one Apache Fluss log table for one connector instance.
pub struct FlussSource {
    id: u32,
    config: FlussSourceConfig,
    table_path: TablePath,
    poll_interval: Duration,
    poll_timeout: Duration,
    request_timeout: Duration,
    /// The most records one scanner poll returns, `batch_size` or the client default.
    max_poll_records: usize,
    include_metadata: bool,
    verbose_logging: bool,
    /// Set when a saved state was handed over but could not be decoded, or has a flaw that
    /// `saved_state_flaw` finds.
    /// `open()` refuses to resolve start offsets without it, since starting over from `latest`
    /// would skip whatever arrived after the last acknowledged batch. Every state the connector
    /// saves names its table, and offsets without one could have been read from another table.
    unreadable_state: bool,
    reader: Mutex<Option<Reader>>,
    columns: Vec<mapping::Column>,
    state: Mutex<State>,
    staged: Mutex<Option<StagedBatch>>,
    /// Records of a batch the runtime rejected, or of one whose state could not be staged. The
    /// next poll builds its batch from them instead of reading the scanner. Rewinding the scanner
    /// instead is not safe here: a fetch response is credited to the bucket's position when it
    /// lands, so one requested before the rewind would pass for the rewound fetch and skip the
    /// rejected rows.
    replay: Mutex<Option<ScanRecords>>,
    /// Set from the start of a scanner poll until the poll hands over its records. A poll that
    /// fails, or gets no answer and is dropped, can leave the scanner past records it had
    /// collected, so the next poll points it back at the committed offsets before reading.
    rewind_required: AtomicBool,
    /// When the client is replaced by one that connects again at the committed offsets. It is
    /// set once a request gets no answer within its limit: fluss-rs 1.0 puts no deadline on a
    /// request, so a connection that stays open without answering is never given up, and the
    /// scanner keeps waiting on it. Until that time the reader in place is still polled, so
    /// the buckets whose servers do answer keep delivering.
    ///
    /// The guard never spans an await, hence the `std::sync::Mutex`.
    reconnect_at: StdMutex<Option<Instant>>,
    /// Clients replaced by a reconnect that may still wait on the cluster. See
    /// [`MAX_REPLACED_CLIENTS_WAITING`].
    replaced_clients: StdMutex<Vec<Weak<dyn Send + Sync>>>,
    /// How many reconnects in a row were planned without an answer from the cluster in
    /// between. The wait before connecting again doubles with it, and an answered request for
    /// the end offsets clears it.
    unanswered: AtomicU32,
    /// Set when `replace_or_check` fails, as a reconnect or a check without an answer does. The
    /// next read polls the scanner in place before it connects or checks again. The pause after
    /// a failed read is at least `poll_interval`, so with a long one the next attempt would always
    /// be due by then, and the buckets that still answer would never be read.
    poll_owed: AtomicBool,
    /// Set while the last read failed. See [`Self::pause_before_poll`].
    read_failed: AtomicBool,
    /// Why the table can no longer be read by a client made after `open()`. No retry clears it,
    /// so once set every poll returns it without connecting.
    refusal: OnceLock<String>,
    /// Set when the last scanner poll returned `max_poll_records` records.
    full_batch_read: AtomicBool,
    /// Set when more rows are likely waiting, so the next poll reads without waiting for
    /// `poll_interval`. See [`Self::note_read`].
    backlog_likely: AtomicBool,
    /// Set when `open()` resolved start offsets that are not on disk yet. Polls send them alone,
    /// without reading, until a batch is acknowledged, so a restart does not resolve `latest`
    /// again and skip what was written in between.
    start_offsets_unsaved: AtomicBool,
}

/// `LogScanner` and `ScanRecords` do not implement `Debug`, so the derive is replaced by a
/// hand-written one that reports whether the source is open instead of client internals.
impl std::fmt::Debug for FlussSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FlussSource")
            .field("id", &self.id)
            .field("table_path", &self.table_path)
            .field("poll_interval", &self.poll_interval)
            .field("poll_timeout", &self.poll_timeout)
            .field("include_metadata", &self.include_metadata)
            .field("columns", &self.columns.len())
            .field("request_timeout", &self.request_timeout)
            .field(
                "opened",
                &self.reader.try_lock().is_ok_and(|reader| reader.is_some()),
            )
            .finish_non_exhaustive()
    }
}

impl FlussSource {
    /// Builds the source from its configuration and the state an earlier run saved. Nothing
    /// connects before `open()`.
    #[must_use]
    pub fn new(id: u32, config: FlussSourceConfig, state: Option<ConnectorState>) -> Self {
        let poll_interval = parse_duration(
            config.poll_interval.as_deref(),
            DEFAULT_POLL_INTERVAL,
            "poll_interval",
            id,
        );
        let poll_timeout = parse_duration(
            config.poll_timeout.as_deref(),
            DEFAULT_POLL_TIMEOUT,
            "poll_timeout",
            id,
        );
        let request_timeout = parse_duration(
            config.request_timeout.as_deref(),
            DEFAULT_REQUEST_TIMEOUT,
            "request_timeout",
            id,
        );
        let max_poll_records = config.batch_size.map_or_else(
            || Config::default().scanner_log_max_poll_records,
            |batch_size| batch_size as usize,
        );
        let include_metadata = config.include_metadata.unwrap_or(false);
        let verbose_logging = config.verbose_logging.unwrap_or(false);
        let table_path = TablePath::new(config.database.clone(), config.table.clone());

        let state_handed_over = state.is_some();
        let restored_state = state
            .and_then(|state| state.deserialize::<State>(CONNECTOR_NAME, id))
            .filter(|state| {
                let flaw = saved_state_flaw(state);
                if let Some(flaw) = flaw {
                    warn!("{CONNECTOR_NAME} connector with ID: {id} got a saved state that {flaw}");
                }
                flaw.is_none()
            })
            .inspect(|state| {
                info!(
                    "Restored state for {CONNECTOR_NAME} connector with ID: {id}. \
                     Buckets tracked: {}, messages produced: {}",
                    state.bucket_offsets.len(),
                    state.messages_produced
                );
            });
        let unreadable_state = state_handed_over && restored_state.is_none();

        Self {
            id,
            config,
            table_path,
            poll_interval,
            poll_timeout,
            request_timeout,
            max_poll_records,
            include_metadata,
            verbose_logging,
            unreadable_state,
            reader: Mutex::new(None),
            columns: Vec::new(),
            state: Mutex::new(restored_state.unwrap_or_default()),
            staged: Mutex::new(None),
            replay: Mutex::new(None),
            rewind_required: AtomicBool::new(false),
            reconnect_at: StdMutex::new(None),
            replaced_clients: StdMutex::new(Vec::new()),
            unanswered: AtomicU32::new(0),
            poll_owed: AtomicBool::new(false),
            read_failed: AtomicBool::new(false),
            refusal: OnceLock::new(),
            full_batch_read: AtomicBool::new(false),
            backlog_likely: AtomicBool::new(false),
            start_offsets_unsaved: AtomicBool::new(false),
        }
    }

    /// After a failed read `poll()` waits at least [`MIN_PAUSE_AFTER_FAILED_POLL`]. The SDK
    /// polls again as soon as `poll()` returns an error, so with a zero `poll_interval` an error
    /// that repeats, such as a cluster that cannot be reached again, would be retried at
    /// network speed.
    ///
    /// While more rows are likely waiting it reads again at once, since waiting `poll_interval`
    /// there would cap the source at one fetch response per interval. An idle table still waits
    /// on the server for up to `poll_timeout`. Start offsets that are not on disk yet go out
    /// at once too, since nothing is read until they are.
    ///
    /// No pause runs past a planned reconnect. After a failed attempt the read in between polls
    /// the scanner, and a full pause after it would put the attempt up to one interval later
    /// than planned. After a failed read the pause still lasts at least
    /// [`MIN_PAUSE_AFTER_FAILED_POLL`]. A refusal keeps the full pause, since no reconnect clears
    /// it.
    fn pause_before_poll(&self) -> Duration {
        let read_failed = self.read_failed.load(Ordering::Acquire);
        let pause = if read_failed {
            self.pause_after_failure()
        } else if self.start_offsets_unsaved.load(Ordering::Acquire)
            || self.backlog_likely.load(Ordering::Acquire)
        {
            Duration::ZERO
        } else {
            self.poll_interval
        };
        let Some(reconnect_at) = *self.lock_reconnect_at() else {
            return pause;
        };
        if self.refusal.get().is_some() {
            return pause;
        }
        let floor = if read_failed {
            MIN_PAUSE_AFTER_FAILED_POLL
        } else {
            Duration::ZERO
        };
        pause.min(
            reconnect_at
                .saturating_duration_since(Instant::now())
                .max(floor),
        )
    }

    fn pause_after_failure(&self) -> Duration {
        self.poll_interval.max(MIN_PAUSE_AFTER_FAILED_POLL)
    }

    /// Records what the scanner returned. More rows are waiting after a full batch, since the
    /// rest of the response is still buffered. They also are after a read that returned rows
    /// and either follows a full batch or left a bucket it read short of its known end. The
    /// first is the tail of a response, read while the next response is already on its way.
    /// The second is what a backlog of wide rows looks like: the client fetches at most 1 MiB
    /// per bucket, which is fewer rows than a full batch once a row passes about 2 KiB at the
    /// default `batch_size`. A read without rows always pauses, so nothing here can turn into a
    /// loop.
    fn note_read(&self, count: usize, behind_known_end: bool) {
        let full = count >= self.max_poll_records;
        let after_full = self.full_batch_read.swap(full, Ordering::AcqRel);
        self.backlog_likely.store(
            full || (count > 0 && (after_full || behind_known_end)),
            Ordering::Release,
        );
    }

    /// Keeps a refusal that no retry can clear, so later polls do not connect to find it again.
    fn remember_refusal(&self, checked: Result<(), Error>) -> Result<(), Error> {
        if let Err(Error::InitError(reason)) = &checked {
            let _: &String = self.refusal.get_or_init(|| reason.clone());
        }
        checked
    }

    /// The client configuration, with the addresses that the bootstrap servers resolved to.
    fn client_config(&self, bootstrap: &[BootstrapServer]) -> Config {
        let addresses: Vec<String> = bootstrap
            .iter()
            .map(|server| server.address.to_string())
            .collect();
        let mut config = Config {
            bootstrap_servers: addresses.join(","),
            ..Config::default()
        };
        config.scanner_log_max_poll_records = self.max_poll_records;
        if let (Some(username), Some(password)) =
            (&self.config.sasl_username, &self.config.sasl_password)
        {
            "sasl".clone_into(&mut config.security_protocol);
            "PLAIN".clone_into(&mut config.security_sasl_mechanism);
            config.security_sasl_username.clone_from(username);
            password
                .expose_secret()
                .clone_into(&mut config.security_sasl_password);
        }
        config
    }

    /// Connects a new client. fluss-rs 1.0 resolves each bootstrap server with the blocking
    /// `to_socket_addrs`, inside the poll of its future, so no timeout can cut a slow DNS lookup
    /// short and `open()` or a reconnect would wait past `request_timeout`. The names are
    /// resolved here instead, where that limit applies, and fluss-rs gets the addresses. They
    /// come back with the client, since fluss-rs dials them again after it lost every server.
    async fn connect(&self) -> Result<(FlussConnection, Vec<BootstrapServer>), Error> {
        let bootstrap = self.resolve_bootstrap_servers().await?;
        debug!(
            "{CONNECTOR_NAME} connector with ID: {} connects to the bootstrap servers {}",
            self.id,
            bootstrap
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let connection = FlussConnection::new(self.client_config(&bootstrap))
            .await
            .map_err(connection_error)?;
        Ok((connection, bootstrap))
    }

    /// Like fluss-rs, it takes the first IPv4 address of a server, or else its first IPv6 one,
    /// and skips a server that does not resolve as long as another one does.
    async fn resolve_bootstrap_servers(&self) -> Result<Vec<BootstrapServer>, Error> {
        let mut resolved = Vec::new();
        let mut unresolved = Vec::new();
        for (name, lookup) in self.look_up_bootstrap_servers().await {
            match lookup.map(preferred_address) {
                Ok(Some(address)) => resolved.push(BootstrapServer { name, address }),
                Ok(None) => unresolved.push(format!("{name}: no address")),
                Err(error) => unresolved.push(format!("{name}: {error}")),
            }
        }
        if resolved.is_empty() {
            return Err(Error::Connection(format!(
                "no Apache Fluss bootstrap server resolves: {}",
                unresolved.join("; ")
            )));
        }
        if !unresolved.is_empty() {
            warn!(
                "{CONNECTOR_NAME} connector with ID: {} tries the bootstrap servers that resolve, \
                 since these do not: {}",
                self.id,
                unresolved.join("; ")
            );
        }
        Ok(resolved)
    }

    /// Looks up every bootstrap server at once, each for at most half of `request_timeout`, so
    /// a name without an answer holds up no other name, and the connection keeps half of the
    /// limit. The servers keep the order they are configured in.
    async fn look_up_bootstrap_servers(&self) -> Vec<(String, Result<Vec<SocketAddr>, String>)> {
        let limit = self.request_timeout / 2;
        join_all(self.bootstrap_names().map(|name| async move {
            let addresses = match timeout(limit, lookup_host(name)).await {
                Ok(Ok(addresses)) => Ok(addresses.collect()),
                Ok(Err(error)) => Err(error.to_string()),
                Err(_) => Err(format!("no answer within {limit:?}")),
            };
            (name.to_owned(), addresses)
        }))
        .await
    }

    /// fluss-rs 1.0 keeps the bootstrap addresses it got and dials them again once every server
    /// it knew went away. A check that the cluster answered with errors alone looks every
    /// configured name up again, and plans a reconnect when `bootstrap_moved` finds a name that
    /// a new client would dial at another address, as when the coordinator came back elsewhere.
    /// A name without an address now changes nothing, and a cluster that is down at the same
    /// addresses is left to the client, which finds it again by itself.
    async fn reconnect_if_bootstrap_moved(&self, reader: &Reader) {
        let looked_up = self.look_up_bootstrap_servers().await;
        if let Some(reason) = bootstrap_moved(&looked_up, &reader.bootstrap) {
            let wait = self.plan_reconnect();
            warn!(
                "{CONNECTOR_NAME} connector with ID: {} connects again in {wait:?}, since {reason}",
                self.id
            );
        }
    }

    /// The names in `bootstrap_servers`, without blanks.
    fn bootstrap_names(&self) -> impl Iterator<Item = &str> {
        self.config
            .bootstrap_servers
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
    }

    fn validate_config(&self) -> Result<StartingOffset, Error> {
        if self.bootstrap_names().next().is_none() {
            return Err(Error::InitError(format!(
                "bootstrap_servers for {CONNECTOR_NAME} lists no server"
            )));
        }
        for (field, value) in [
            ("database", &self.config.database),
            ("table", &self.config.table),
        ] {
            if value.trim().is_empty() {
                return Err(Error::InitError(format!(
                    "{field} for {CONNECTOR_NAME} must not be empty"
                )));
            }
        }

        let table_type = self.config.table_type.as_deref().unwrap_or(LOG_TABLE_TYPE);
        if table_type != LOG_TABLE_TYPE {
            return Err(Error::InitError(format!(
                "{CONNECTOR_NAME} supports only table_type '{LOG_TABLE_TYPE}', got '{table_type}'. \
                 Primary-key changelog tables are not supported yet"
            )));
        }

        let payload_format = self
            .config
            .payload_format
            .as_deref()
            .unwrap_or(JSON_PAYLOAD_FORMAT);
        if payload_format != JSON_PAYLOAD_FORMAT {
            return Err(Error::InitError(format!(
                "{CONNECTOR_NAME} supports only payload_format '{JSON_PAYLOAD_FORMAT}', got '{payload_format}'"
            )));
        }

        if let Some(columns) = &self.config.columns {
            if columns.is_empty() {
                return Err(Error::InitError(format!(
                    "columns for {CONNECTOR_NAME} must name at least one column, or be left out to \
                     read every column"
                )));
            }
            let mut seen = HashSet::with_capacity(columns.len());
            if let Some(duplicate) = columns.iter().find(|column| !seen.insert(column.as_str())) {
                return Err(Error::InitError(format!(
                    "column '{duplicate}' is listed more than once in columns for {CONNECTOR_NAME}"
                )));
            }
        }

        // The client accepts a zero limit, which makes every poll come back empty.
        if self.config.batch_size == Some(0) {
            return Err(Error::InitError(format!(
                "batch_size for {CONNECTOR_NAME} must be greater than 0"
            )));
        }
        // One without the other would connect without SASL and only fail at the server.
        if self.config.sasl_username.is_some() != self.config.sasl_password.is_some() {
            return Err(Error::InitError(format!(
                "sasl_username and sasl_password for {CONNECTOR_NAME} must be set together"
            )));
        }
        // With neither a pause before the poll nor a server-side wait, an idle table would be
        // polled in a tight loop.
        if self.poll_interval.is_zero() && self.poll_timeout.is_zero() {
            return Err(Error::InitError(format!(
                "poll_interval and poll_timeout for {CONNECTOR_NAME} cannot both be zero"
            )));
        }

        // A zero limit would count every request as unanswered.
        if self.request_timeout.is_zero() {
            return Err(Error::InitError(format!(
                "request_timeout for {CONNECTOR_NAME} must be greater than 0"
            )));
        }
        for (field, value) in [
            ("poll_timeout", self.poll_timeout),
            ("request_timeout", self.request_timeout),
        ] {
            if value > MAX_TIMEOUT {
                return Err(Error::InitError(format!(
                    "{field} for {CONNECTOR_NAME} must not exceed {}",
                    humantime::format_duration(MAX_TIMEOUT)
                )));
            }
        }

        self.config
            .starting_offset
            .as_ref()
            .map_or(Ok(StartingOffset::Earliest), StartingOffset::try_from)
    }

    /// Asks the cluster where each bucket the restored state does not hold starts, unless an
    /// explicit offset says so. `earliest` is resolved too, rather than saved as the client's
    /// placeholder: from the placeholder, a restart after retention removed rows that were never
    /// read starts past them without a word, while a saved offset is reported as out of range.
    async fn resolve_start_offsets(
        &self,
        connection: &FlussConnection,
        bucket_count: i32,
        start: StartingOffset,
        tracked: &HashMap<i32, i64>,
    ) -> Result<HashMap<i32, i64>, Error> {
        let untracked: Vec<i32> = (0..bucket_count)
            .filter(|bucket| !tracked.contains_key(bucket))
            .collect();
        let starts = match start {
            _ if untracked.is_empty() => HashMap::new(),
            StartingOffset::Explicit(offset) => {
                untracked.iter().map(|bucket| (*bucket, offset)).collect()
            }
            StartingOffset::Earliest | StartingOffset::Latest => {
                let offset_spec = if start == StartingOffset::Earliest {
                    OffsetSpec::Earliest
                } else {
                    OffsetSpec::Latest
                };
                connection
                    .get_admin()
                    .map_err(connection_error)?
                    .list_offsets(&self.table_path, &untracked, offset_spec)
                    .await
                    .map_err(connection_error)?
            }
        };
        start_offsets(bucket_count, tracked, &starts, &self.table_path)
    }

    /// A row that cannot be converted fails the same way on every read, so failing the batch
    /// would read it again forever. That includes a failed column read, since the scanner hands
    /// rows over already decoded in memory. Such a row is dropped and logged with its position
    /// instead, and the offsets still move past it.
    async fn build_batch(
        &self,
        records: ScanRecords,
    ) -> Result<(Vec<ProducedMessage>, Option<ConnectorState>), Error> {
        let buckets = records.records_by_buckets();
        let mut messages = Vec::with_capacity(records.count());
        let mut skipped = 0;
        // Rows of one table come out at about the same size, so each payload starts at the size
        // of the one before it instead of growing from serde_json's 128 bytes.
        let mut payload_capacity = INITIAL_PAYLOAD_CAPACITY;
        for (bucket, bucket_records) in buckets {
            let bucket_id = bucket.bucket_id();
            for record in bucket_records {
                match self.build_message(
                    bucket_id,
                    record.offset(),
                    record.timestamp(),
                    record.row(),
                    payload_capacity,
                ) {
                    Ok(message) => {
                        payload_capacity = message.payload.len();
                        messages.push(message);
                    }
                    Err(error) => {
                        skipped += 1;
                        error!(
                            "{CONNECTOR_NAME} connector with ID: {} skipped the row at bucket \
                             {bucket_id}, offset {}, which it cannot convert: {error}",
                            self.id,
                            record.offset()
                        );
                    }
                }
            }
        }

        match self
            .stage_batch_state(next_offsets(&records), messages.len(), skipped)
            .await
        {
            Ok(Some((state, persisted))) => {
                *self.staged.lock().await = Some(StagedBatch { state, records });
                Ok((messages, Some(persisted)))
            }
            Ok(None) => Ok((messages, None)),
            Err(error) => {
                // The scanner is already past these records, so they are built again on the
                // next poll rather than skipped along with the error.
                if !records.is_empty() {
                    *self.replay.lock().await = Some(records);
                }
                Err(error)
            }
        }
    }

    fn build_message<R: InternalRow>(
        &self,
        bucket: i32,
        offset: i64,
        timestamp_millis: i64,
        row: &R,
        payload_capacity: usize,
    ) -> Result<ProducedMessage, Error> {
        let record_metadata = [
            (METADATA_BUCKET, i64::from(bucket)),
            (METADATA_OFFSET, offset),
            (METADATA_TIMESTAMP, timestamp_millis),
        ];
        let metadata: &[(&str, i64)] = if self.include_metadata {
            &record_metadata
        } else {
            &[]
        };

        let mut payload = Vec::with_capacity(payload_capacity);
        serde_json::to_writer(
            &mut payload,
            &mapping::JsonRow::new(row, &self.columns, metadata),
        )
        .map_err(|error| Error::InvalidRecordValue(error.to_string()))?;

        Ok(ProducedMessage {
            id: Some(message_id(bucket, offset)),
            headers: None,
            checksum: None,
            timestamp: None,
            origin_timestamp: origin_timestamp_micros(timestamp_millis),
            payload,
        })
    }

    /// Builds the state a polled batch would leave behind, to be committed once the runtime
    /// acknowledges the batch. A poll that read no rows changes no offset, so it carries no state
    /// unless the start offsets from `open()` still have to reach disk. A poll whose rows were
    /// all skipped still moves the offsets past them.
    async fn stage_batch_state(
        &self,
        polled_offsets: impl IntoIterator<Item = (i32, i64)>,
        produced: usize,
        skipped: usize,
    ) -> Result<Option<(State, ConnectorState)>, Error> {
        let mut polled_offsets = polled_offsets.into_iter().peekable();
        if polled_offsets.peek().is_none() && !self.start_offsets_unsaved.load(Ordering::Acquire) {
            return Ok(None);
        }

        let mut candidate = self.state.lock().await.clone();
        candidate.bucket_offsets.extend(polled_offsets);
        candidate.messages_produced += produced as u64;
        candidate.rows_skipped += skipped as u64;
        let persisted =
            ConnectorState::serialize(&candidate, CONNECTOR_NAME, self.id).ok_or_else(|| {
                Error::Serialization(format!(
                    "failed to serialize state for {CONNECTOR_NAME} connector with ID: {}",
                    self.id
                ))
            })?;
        Ok(Some((candidate, persisted)))
    }

    /// Reads the next records. Before that it replaces or checks the client, unless the read
    /// before failed there, and points the scanner back at the committed offsets if its last
    /// poll failed or was dropped at its limit. fluss-rs 1.0 loses the records a poll collected
    /// in two ways: a later fetch in the same poll fails, which ends the collection at once, or
    /// sending the next fetches fails. Either way the scanner is already past them. A poll that
    /// is dropped can have collected records too, and then it was waiting to send the next
    /// fetches. The rewind is safe in all three: the scanner never fetches a bucket that still
    /// has buffered records, and sends nothing between collecting them and failing, so no fetch
    /// is in flight for those buckets.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "The read keeps the reader locked through the borrow it takes from the guard"
    )]
    async fn read(&self) -> Result<ScanRecords, Error> {
        if let Some(refusal) = self.refusal.get() {
            return Err(Error::InitError(refusal.clone()));
        }
        let mut reader = self.reader.lock().await;
        let Some(reader) = reader.as_mut() else {
            return Err(Error::InitError(format!(
                "{CONNECTOR_NAME} connector with ID: {} polled before it was opened",
                self.id
            )));
        };
        if !self.poll_owed.swap(false, Ordering::AcqRel) {
            self.replace_or_check(reader)
                .await
                .inspect_err(|_| self.poll_owed.store(true, Ordering::Release))?;
        }

        if self.rewind_required.load(Ordering::Acquire) {
            let committed = self.committed_offsets(reader, false).await;
            if !committed.is_empty() {
                self.answered(
                    "the rewind of its scanner",
                    self.request_timeout,
                    reader.client.seek(&committed),
                )
                .await?
                .map_err(|error| {
                    Error::Connection(format!(
                        "failed to rewind the Apache Fluss scanner to the last acknowledged \
                         offsets: {error}"
                    ))
                })?;
                info!(
                    "{CONNECTOR_NAME} connector with ID: {} rewound its scanner to the last \
                     acknowledged offsets",
                    self.id
                );
            }
        }

        // Set for every way out of the poll but the one that hands over its records.
        self.rewind_required.store(true, Ordering::Release);
        // An idle table answers after `poll_timeout`, so the limit starts where that ends.
        let polled = self
            .answered(
                "a poll",
                self.poll_timeout + self.request_timeout,
                reader.client.poll(self.poll_timeout),
            )
            .await?;
        match polled {
            Ok(records) => {
                self.rewind_required.store(false, Ordering::Release);
                let count = records.count();
                let behind_known_end = (1..self.max_poll_records).contains(&count)
                    && is_behind(&reader.end_offsets, next_offsets(&records));
                self.note_read(count, behind_known_end);
                Ok(records)
            }
            Err(error) => {
                let out_of_range = self.set_aside_buckets_out_of_range(reader).await;
                Err(Error::Connection(format!(
                    "failed to poll Apache Fluss: {error}{out_of_range}"
                )))
            }
        }
    }

    /// Replaces the client when that is due, or at the cap keeps it. Then, unless a reconnect is
    /// planned, it checks the reader it has, at most once per `request_timeout`.
    async fn replace_or_check(&self, reader: &mut Reader) -> Result<(), Error> {
        if self.take_due_reconnect() {
            let waiting = self.replaced_clients_waiting();
            if waiting >= MAX_REPLACED_CLIENTS_WAITING {
                // No reconnect is planned now, so the check below asks the reader in place. Its
                // offset request also brings the client's leaders up to date, so a bucket whose
                // leader moved off a silent server is read again, and one without an answer
                // plans the next attempt.
                warn!(
                    "{CONNECTOR_NAME} connector with ID: {} keeps its client, since {waiting} \
                     clients it replaced still wait on Apache Fluss, and checks the one in place",
                    self.id
                );
            } else {
                // The reader in place is kept until the new one is there, so after an attempt
                // that fails the buckets that still answer are read on.
                let connected = self
                    .answered(
                        "the new connection",
                        self.request_timeout,
                        self.connect_at_committed_offsets(),
                    )
                    .await?;
                let replaced = std::mem::replace(
                    reader,
                    connected.inspect_err(|_| {
                        let _: Duration = self.plan_reconnect();
                    })?,
                );
                self.lock_replaced_clients().push(replaced.client.waiting());
                self.rewind_required.store(false, Ordering::Release);
                info!(
                    "{CONNECTOR_NAME} connector with ID: {} connected again and reads on from \
                     the last acknowledged offsets",
                    self.id
                );
            }
        }
        // A reader that is about to be replaced already left a request unanswered, and asking
        // it again would only wait out the limit once more.
        if !self.reconnect_planned() {
            self.ensure_cluster_answers(reader).await?;
        }
        Ok(())
    }

    /// Waits for `call` up to `limit`. Past it the client is due for a reconnect, or for a check
    /// at the cap.
    async fn answered<T>(
        &self,
        request: &str,
        limit: Duration,
        call: impl Future<Output = T>,
    ) -> Result<T, Error> {
        timeout(limit, call).await.map_err(|_| {
            let wait = self.plan_reconnect();
            let when = if wait.is_zero() {
                "at the next poll".to_owned()
            } else {
                format!("in {wait:?}")
            };
            let next = if self.replaced_clients_waiting() >= MAX_REPLACED_CLIENTS_WAITING {
                "checks its client again"
            } else {
                "connects again"
            };
            Error::Connection(format!(
                "Apache Fluss did not answer {request} within {limit:?}, so the connector {next} \
                 {when}"
            ))
        })
    }

    /// Sets the time of the next connection, unless it is set already, and returns how long
    /// until then, in whole seconds once it is under way. The first wait is the pause after
    /// any failed read. It doubles with each further reconnect that is planned before the
    /// cluster answered, up to [`MAX_WAIT_BEFORE_RECONNECT`] or a longer `poll_interval`.
    fn plan_reconnect(&self) -> Duration {
        let mut reconnect_at = self.lock_reconnect_at();
        let now = Instant::now();
        if let Some(reconnect_at) = *reconnect_at {
            let left = reconnect_at.saturating_duration_since(now);
            return Duration::from_secs(left.as_secs() + u64::from(left.subsec_nanos() > 0));
        }
        let planned_before = self.unanswered.fetch_add(1, Ordering::AcqRel);
        let first = self.pause_after_failure();
        let wait = exponential_backoff(first, planned_before, MAX_WAIT_BEFORE_RECONNECT.max(first));
        *reconnect_at = Some(now + wait);
        wait
    }

    /// Whether the client is to be replaced now. Taking the time leaves the next request
    /// without an answer free to set a later one.
    fn take_due_reconnect(&self) -> bool {
        self.lock_reconnect_at()
            .take_if(|reconnect_at| *reconnect_at <= Instant::now())
            .is_some()
    }

    fn reconnect_planned(&self) -> bool {
        self.lock_reconnect_at().is_some()
    }

    fn lock_reconnect_at(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.reconnect_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// How many replaced clients still wait on the cluster. The ones that let go are dropped.
    fn replaced_clients_waiting(&self) -> usize {
        let mut replaced = self.lock_replaced_clients();
        replaced.retain(|client| client.strong_count() > 0);
        replaced.len()
    }

    fn lock_replaced_clients(&self) -> std::sync::MutexGuard<'_, Vec<Weak<dyn Send + Sync>>> {
        self.replaced_clients
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Asks every bucket leader for its end offset, with the first poll of a reader and then
    /// once per `request_timeout`. The scanner cannot tell an idle table from a connection that
    /// went silent, since both give empty polls, and rows of one bucket can keep arriving while
    /// the leader of another is silent. A request that fails was answered, or failed on a
    /// connection the client replaces by itself, so only one that gets no answer counts. When
    /// both requests fail, the bootstrap servers are looked up again in case they moved.
    ///
    /// It also asks the coordinator which table goes by the name now, so a silent coordinator
    /// counts too. The scanner reads the table by its id and fluss-rs 1.0 ignores the error for
    /// a table that is gone, so after the table was created again every poll would come back
    /// empty while the end offsets came from the new table.
    async fn ensure_cluster_answers(&self, reader: &mut Reader) -> Result<(), Error> {
        if reader
            .checked_at
            .is_some_and(|checked_at| checked_at.elapsed() < self.request_timeout)
        {
            return Ok(());
        }
        let buckets: Vec<i32> = {
            let state = self.state.lock().await;
            state.bucket_offsets.keys().copied().collect()
        };
        // Both requests are awaited, so one that fails fast cannot hide the other going
        // unanswered. The table is compared as soon as its answer comes, so a leader that does
        // not answer cannot hold back the refusal of another table.
        let check_table = async {
            let current_table = reader.client.current_table().await?;
            let opened_table = self.state.lock().await.table.clone();
            Ok::<_, fluss::error::Error>(
                self.remember_refusal(ensure_same_table(opened_table.as_ref(), &current_table)),
            )
        };
        let (end_offsets, table_checked) = self
            .answered(
                "a request for its end offsets and table id",
                self.request_timeout,
                async {
                    tokio::join!(
                        reader.client.list_offsets(&buckets, OffsetSpec::Latest),
                        check_table,
                    )
                },
            )
            .await?;
        self.unanswered.store(0, Ordering::Release);
        reader.checked_at = Some(Instant::now());
        let only_errors = end_offsets.is_err() && table_checked.is_err();
        match table_checked {
            Ok(checked) => checked?,
            Err(error) => warn!(
                "{CONNECTOR_NAME} connector with ID: {} could not read the id of table '{}': \
                 {error}",
                self.id, self.table_path
            ),
        }
        match end_offsets {
            Ok(end_offsets) => {
                reader.end_offsets = end_offsets;
                self.review_buckets_set_aside(reader).await;
            }
            Err(error) => {
                warn!(
                    "{CONNECTOR_NAME} connector with ID: {} could not read the end offsets of \
                     table '{}': {error}",
                    self.id, self.table_path
                );
                let set_aside = self.committed_offsets(reader, true).await;
                self.report_set_aside_unreviewed(&set_aside);
            }
        }
        if only_errors {
            self.reconnect_if_bootstrap_moved(reader).await;
        }
        Ok(())
    }

    /// The committed offsets of the buckets the reader fetches, or of the ones it set aside.
    async fn committed_offsets(&self, reader: &Reader, set_aside: bool) -> HashMap<i32, i64> {
        let state = self.state.lock().await;
        state
            .bucket_offsets
            .iter()
            .filter(|(bucket, _)| reader.set_aside.contains(bucket) == set_aside)
            .map(|(bucket, offset)| (*bucket, *offset))
            .collect()
    }

    /// After a failed poll, stops fetching the buckets whose offset lies outside what they
    /// hold and names them for the error. The client reports such an offset without its
    /// bucket, and the fetch fails the same way until an operator steps in. Buckets set aside
    /// before are named again: the client can still hold a failed fetch of each, and that one
    /// fails a poll of its own. The requests for the ranges only add to an error that is
    /// reported either way, so when they fail the poll fails again and the next attempt asks
    /// again.
    ///
    /// fluss-rs 1.0 keeps waiting on an offset request after the connector gives up on it, so
    /// one without an answer plans a reconnect like any other, and a reader that is about to be
    /// replaced is not asked at all. Otherwise each failed poll would leave one more request
    /// waiting on a silent server.
    async fn set_aside_buckets_out_of_range(&self, reader: &mut Reader) -> String {
        if self.reconnect_planned() {
            return String::new();
        }
        let positions = { self.state.lock().await.bucket_offsets.clone() };
        let buckets: Vec<i32> = positions.keys().copied().collect();
        // Both requests are awaited, so one that fails fast cannot hide the other going
        // unanswered.
        let ranges = self
            .answered(
                "a request for the offsets its buckets hold",
                self.request_timeout,
                async {
                    tokio::join!(
                        reader.client.list_offsets(&buckets, OffsetSpec::Earliest),
                        reader.client.list_offsets(&buckets, OffsetSpec::Latest),
                    )
                },
            )
            .await;
        let (earliest, latest) = match ranges {
            Ok((Ok(earliest), Ok(latest))) => (earliest, latest),
            Ok(_) => return String::new(),
            Err(Error::Connection(no_answer)) => return format!(". {no_answer}"),
            Err(no_answer) => return format!(". {no_answer}"),
        };
        let outside = out_of_range(&positions, &earliest, &latest);
        if outside.is_empty() {
            return String::new();
        }
        for bucket in &outside {
            if reader.set_aside.contains(&bucket.bucket) {
                continue;
            }
            match reader.client.unsubscribe(bucket.bucket).await {
                Ok(()) => {
                    let _: bool = reader.set_aside.insert(bucket.bucket);
                }
                Err(error) => warn!(
                    "{CONNECTOR_NAME} connector with ID: {} could not stop fetching bucket {}: \
                     {error}",
                    self.id, bucket.bucket
                ),
            }
        }
        format!(
            ". Out of range: {}. Such a bucket is set aside and the others are read on. \
             {SET_ASIDE_ADVICE}",
            names(&outside)
        )
    }

    /// Looks at the buckets set aside again, with the end offsets just read. One whose offset
    /// the bucket holds by now is fetched again, which happens when a table grows up to a
    /// `starting_offset` past its end. The others are reported, since nothing else shows that
    /// a bucket is not read: polls no longer fail on it and the status stays `running`.
    async fn review_buckets_set_aside(&self, reader: &mut Reader) {
        if reader.set_aside.is_empty() {
            return;
        }
        let positions = self.committed_offsets(reader, true).await;
        let buckets: Vec<i32> = positions.keys().copied().collect();
        let earliest = self
            .answered(
                "a request for the earliest offsets",
                self.request_timeout,
                reader.client.list_offsets(&buckets, OffsetSpec::Earliest),
            )
            .await;
        let unreviewed = |reason: &dyn std::fmt::Display| {
            warn!(
                "{CONNECTOR_NAME} connector with ID: {} could not read the earliest offsets of \
                 table '{}': {reason}",
                self.id, self.table_path
            );
            self.report_set_aside_unreviewed(&positions);
        };
        let earliest = match earliest {
            Ok(Ok(earliest)) => earliest,
            Ok(Err(error)) => return unreviewed(&error),
            Err(no_answer) => return unreviewed(&no_answer),
        };
        let outside = out_of_range(&positions, &earliest, &reader.end_offsets);
        let mut back_in_range = positions;
        for bucket in &outside {
            let _: Option<i64> = back_in_range.remove(&bucket.bucket);
        }
        if !back_in_range.is_empty() {
            match timeout(self.request_timeout, reader.client.seek(&back_in_range)).await {
                Ok(Ok(())) => {
                    reader
                        .set_aside
                        .retain(|bucket| !back_in_range.contains_key(bucket));
                    info!(
                        "{CONNECTOR_NAME} connector with ID: {} reads on from {back_in_range:?} \
                         (bucket and offset), which the table holds again",
                        self.id
                    );
                }
                Ok(Err(error)) => warn!(
                    "{CONNECTOR_NAME} connector with ID: {} could not fetch {back_in_range:?} \
                     (bucket and offset) again and tries at the next check: {error}",
                    self.id
                ),
                Err(_) => warn!(
                    "{CONNECTOR_NAME} connector with ID: {} got no answer when it fetched \
                     {back_in_range:?} (bucket and offset) again and tries at the next check",
                    self.id
                ),
            }
        }
        if !outside.is_empty() {
            error!(
                "{CONNECTOR_NAME} connector with ID: {} does not read {} of table '{}', which \
                 it set aside. {SET_ASIDE_ADVICE}",
                self.id,
                names(&outside),
                self.table_path
            );
        }
    }

    /// Reports the buckets set aside when the cluster did not say what they hold now, so that a
    /// check without that answer does not pass in silence.
    fn report_set_aside_unreviewed(&self, set_aside: &HashMap<i32, i64>) {
        if set_aside.is_empty() {
            return;
        }
        let mut buckets: Vec<(&i32, &i64)> = set_aside.iter().collect();
        buckets.sort_unstable();
        error!(
            "{CONNECTOR_NAME} connector with ID: {} does not read the buckets {buckets:?} (bucket \
             and offset) of table '{}', which it set aside, and could not read what they hold \
             now. {SET_ASIDE_ADVICE}",
            self.id, self.table_path
        );
    }

    /// Builds a new client and subscribes it at the committed offsets. The columns chosen by
    /// `open()` stay in use, so the table has to be the one it opened, with those columns still
    /// in place. A column added since then stays out, as it does without a reconnect.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "The scanner moves into the reader it returns"
    )]
    async fn connect_at_committed_offsets(&self) -> Result<Reader, Error> {
        let (connection, bootstrap) = self.connect().await?;
        let (committed, opened_table) = {
            let state = self.state.lock().await;
            (state.bucket_offsets.clone(), state.table.clone())
        };
        let scanner = {
            let table = connection
                .get_table(&self.table_path)
                .await
                .map_err(connection_error)?;
            let table_info = table.get_table_info();
            self.remember_refusal(ensure_same_table(
                opened_table.as_ref(),
                &TableIdentity::new(&self.table_path, table_info),
            ))?;
            self.remember_refusal(ensure_same_columns(
                &self.columns,
                table_info.get_row_type(),
                &self.table_path,
            ))?;
            table.new_scan().create_log_scanner().map_err(|error| {
                Error::Connection(format!("failed to create log scanner: {error}"))
            })?
        };
        scanner
            .subscribe_buckets(&committed)
            .await
            .map_err(connection_error)?;
        Ok(Reader::new(
            ClusterTable {
                connection,
                scanner,
                table_path: self.table_path.clone(),
            },
            bootstrap,
        ))
    }

    async fn open_inner(&mut self) -> Result<(), Error> {
        let start = self.validate_config()?;
        if self.unreadable_state {
            return Err(Error::InitError(
                "the saved state cannot be decoded, does not name its table or holds no usable \
                 offsets. Starting over could skip rows that were never delivered, and offsets \
                 read from another table could skip rows of this one, so remove the saved state \
                 to start again from starting_offset"
                    .to_owned(),
            ));
        }

        let (connection, bootstrap) = self.connect().await?;

        // The scanner aligns every row to the schema it was created with, so the columns used to
        // decode rows come from the same table snapshot rather than from a second lookup that a
        // schema change could land between.
        let (scanner, columns, bucket_count, table) = {
            let table = connection
                .get_table(&self.table_path)
                .await
                .map_err(connection_error)?;
            let table_info = table.get_table_info();
            let columns = self.readable_columns(table_info)?;

            let scanner = table.new_scan().create_log_scanner().map_err(|error| {
                Error::InitError(format!("failed to create log scanner: {error}"))
            })?;
            (
                scanner,
                columns,
                table_info.get_num_buckets(),
                TableIdentity::new(&self.table_path, table_info),
            )
        };

        let (restored, restored_table) = {
            let state = self.state.lock().await;
            (state.bucket_offsets.clone(), state.table.clone())
        };
        ensure_same_table(restored_table.as_ref(), &table)?;
        let mut missing_buckets: Vec<i32> = restored
            .keys()
            .copied()
            .filter(|bucket| !(0..bucket_count).contains(bucket))
            .collect();
        if !missing_buckets.is_empty() {
            missing_buckets.sort_unstable();
            warn!(
                "{CONNECTOR_NAME} connector with ID: {} ignores the saved offsets of buckets \
                 {missing_buckets:?}, which table '{}' no longer has",
                self.id, self.table_path
            );
        }
        let offsets = self
            .resolve_start_offsets(
                &connection,
                bucket_count,
                start_for_untracked_buckets(start, &restored),
                &restored,
            )
            .await?;
        scanner
            .subscribe_buckets(&offsets)
            .await
            .map_err(connection_error)?;

        self.start_offsets_unsaved.store(
            offsets != restored || restored_table.is_none(),
            Ordering::Release,
        );
        {
            let mut state = self.state.lock().await;
            state.bucket_offsets = offsets;
            state.table = Some(table);
        }

        self.columns = columns;
        *self.reader.get_mut() = Some(Reader::new(
            ClusterTable {
                connection,
                scanner,
                table_path: self.table_path.clone(),
            },
            bootstrap,
        ));

        info!(
            "Opened {CONNECTOR_NAME} connector with ID: {}, table: {}, buckets: {bucket_count}, \
             columns: {}, poll interval: {:?}",
            self.id,
            self.table_path,
            self.columns.len(),
            self.poll_interval
        );
        Ok(())
    }

    /// Checks that the connector can read the table and picks the columns it writes.
    ///
    /// `columns` is applied here rather than pushed down to the server. A projected scan in
    /// fluss-rs 1.0 decodes every remote batch with the schema it started with, so a batch
    /// tiered before a column was added fails on every poll. A full scan aligns each batch to
    /// that schema instead, and the columns are picked from the result.
    fn readable_columns(&self, table_info: &TableInfo) -> Result<Vec<mapping::Column>, Error> {
        if table_info.has_primary_key() {
            return Err(Error::InitError(format!(
                "table '{}' is a primary-key table. {CONNECTOR_NAME} supports log tables only",
                self.table_path
            )));
        }
        if table_info.is_partitioned() {
            return Err(Error::InitError(format!(
                "table '{}' is partitioned, which {CONNECTOR_NAME} does not support yet",
                self.table_path
            )));
        }

        let table_row_type = table_info.get_row_type();
        let positions = match self.config.columns.as_deref() {
            Some(columns) => projection_indices(table_row_type, columns, &self.table_path)?,
            None => (0..table_row_type.fields().len()).collect(),
        };
        let columns: Vec<mapping::Column> = positions
            .into_iter()
            .map(|position| mapping::Column {
                position,
                field: table_row_type.fields()[position].clone(),
            })
            .collect();
        mapping::ensure_supported_types(columns.iter().map(|column| &column.field))?;
        if self.include_metadata {
            ensure_no_metadata_collision(columns.iter().map(|column| &column.field))?;
        }
        Ok(columns)
    }
}

#[async_trait]
impl Source for FlussSource {
    async fn open(&mut self) -> Result<(), Error> {
        // Without the limit a server that accepts the connection and never answers would keep
        // `open()`, and with it the start of the whole runtime, waiting forever.
        let limit = self.request_timeout;
        timeout(limit, self.open_inner()).await.unwrap_or_else(|_| {
            Err(Error::Connection(format!(
                "Apache Fluss did not answer within {limit:?}"
            )))
        })
    }

    async fn poll(&self) -> Result<ProducedMessages, Error> {
        let pause = self.pause_before_poll();
        if !pause.is_zero() {
            sleep(pause).await;
        }

        // Unsaved start offsets go out alone, before any read, and again after each rejection
        // until a batch is acknowledged. A read that fails cannot hold them back, and a batch
        // without rows has nothing for the runtime to encode or send, so they reach disk even
        // when every row would be rejected. A restart then does not resolve `latest` again past
        // the rows written since `open()`.
        let records = if self.start_offsets_unsaved.load(Ordering::Acquire) {
            ScanRecords::empty()
        } else {
            let replayed = self.replay.lock().await.take();
            if let Some(records) = replayed {
                records
            } else {
                let read = self.read().await;
                self.read_failed.store(read.is_err(), Ordering::Release);
                read?
            }
        };
        let (messages, state) = self.build_batch(records).await?;

        let produced = messages.len();
        if produced > 0 {
            if self.verbose_logging {
                info!(
                    "{CONNECTOR_NAME} connector with ID: {} produced {produced} messages from table: {}",
                    self.id, self.table_path
                );
            } else {
                debug!(
                    "{CONNECTOR_NAME} connector with ID: {} produced {produced} messages from table: {}",
                    self.id, self.table_path
                );
            }
        }

        Ok(ProducedMessages {
            schema: Schema::Json,
            messages,
            state,
        })
    }

    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        let Some(staged) = self.staged.lock().await.take() else {
            return Ok(());
        };
        match result {
            SourceBatchResult::Ack => {
                *self.state.lock().await = staged.state;
                self.start_offsets_unsaved.store(false, Ordering::Release);
            }
            SourceBatchResult::Nack => {
                // A batch of start offsets alone has no rows to send again. The offsets still
                // ride the next poll while they are unsaved.
                if !staged.records.is_empty() {
                    warn!(
                        "{CONNECTOR_NAME} connector with ID: {} will send a rejected batch of {} \
                         rows again",
                        self.id,
                        staged.records.count()
                    );
                    *self.replay.lock().await = Some(staged.records);
                }
            }
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        // `FlussConnection::close` only drains the writer client, which a source never creates,
        // so dropping the scanner and the connection is what releases the client.
        *self.reader.get_mut() = None;
        let (produced, skipped) = {
            let state = self.state.lock().await;
            (state.messages_produced, state.rows_skipped)
        };
        info!(
            "Closed {CONNECTOR_NAME} connector with ID: {}, total messages produced: {produced}, \
             rows skipped: {skipped}",
            self.id
        );
        Ok(())
    }
}

/// Buckets are per-table and offsets are per-bucket, so the pair is unique within a table and
/// stable across restarts. A consumer can use it to spot a record replayed after an
/// at-least-once redelivery. The Apache Iggy server does not dedupe on it. The offset fills the
/// low 64 bits, the bucket the next 32, and [`MESSAGE_ID_TAG`] keeps the id from being zero.
fn message_id(bucket: i32, offset: i64) -> u128 {
    MESSAGE_ID_TAG | (u128::from(bucket.cast_unsigned()) << 64) | u128::from(offset.cast_unsigned())
}

/// The offset after the last record of each bucket that has records.
fn next_offsets(records: &ScanRecords) -> impl Iterator<Item = (i32, i64)> + '_ {
    records
        .records_by_buckets()
        .iter()
        .filter_map(|(bucket, bucket_records)| {
            bucket_records
                .last()
                .map(|last| (bucket.bucket_id(), last.offset() + 1))
        })
}

/// Whether a bucket that the last read returned rows of is short of the end offset the cluster
/// reported for it. Other buckets do not count: one that returns nothing may be unable to, and
/// would then keep the source from ever pausing.
fn is_behind(end_offsets: &HashMap<i32, i64>, read: impl IntoIterator<Item = (i32, i64)>) -> bool {
    read.into_iter().any(|(bucket, next)| {
        end_offsets
            .get(&bucket)
            .is_some_and(|end_offset| next < *end_offset)
    })
}

/// A bucket whose next offset the cluster cannot serve.
#[derive(Debug, PartialEq, Eq)]
struct OutOfRange {
    bucket: i32,
    offset: i64,
    earliest: i64,
    latest: i64,
}

impl std::fmt::Display for OutOfRange {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "bucket {} at offset {} (earliest {}, end {})",
            self.bucket, self.offset, self.earliest, self.latest
        )
    }
}

fn names(buckets: &[OutOfRange]) -> String {
    let buckets: Vec<String> = buckets.iter().map(ToString::to_string).collect();
    buckets.join(", ")
}

/// The buckets positioned before their earliest or after their latest offset, in bucket order.
fn out_of_range(
    positions: &HashMap<i32, i64>,
    earliest: &HashMap<i32, i64>,
    latest: &HashMap<i32, i64>,
) -> Vec<OutOfRange> {
    let mut outside: Vec<OutOfRange> = positions
        .iter()
        .filter_map(|(bucket, offset)| {
            let (earliest, latest) = (*earliest.get(bucket)?, *latest.get(bucket)?);
            (!(earliest..=latest).contains(offset)).then_some(OutOfRange {
                bucket: *bucket,
                offset: *offset,
                earliest,
                latest,
            })
        })
        .collect();
    outside.sort_unstable_by_key(|bucket| bucket.bucket);
    outside
}

fn origin_timestamp_micros(timestamp_millis: i64) -> Option<u64> {
    u64::try_from(timestamp_millis)
        .ok()
        .and_then(|millis| millis.checked_mul(MICROS_PER_MILLI))
}

/// `new()` cannot fail (the FFI macro fixes its signature), so an unparsable duration falls
/// back to the default. It is logged at warn so a typo does not silently change the cadence.
fn parse_duration(value: Option<&str>, default: Duration, field: &str, id: u32) -> Duration {
    let Some(raw) = value else {
        return default;
    };
    match humantime::Duration::from_str(raw) {
        Ok(duration) => *duration,
        Err(error) => {
            warn!(
                "Invalid {field} '{raw}' for {CONNECTOR_NAME} connector with ID: {id}, \
                 falling back to {default:?}. {error}"
            );
            default
        }
    }
}

/// The first IPv4 address, or else the first IPv6 one, which is the address fluss-rs takes.
fn preferred_address(addresses: impl IntoIterator<Item = SocketAddr>) -> Option<SocketAddr> {
    addresses.into_iter().min_by_key(SocketAddr::is_ipv6)
}

/// Why the client is to be replaced, if a name now resolves first to an address other than the
/// one the client has for it, or resolves now but did not when the client connected. A new
/// client takes the preferred address of each name, so an old address that is still listed
/// behind a new one does not keep the client in place.
fn bootstrap_moved(
    looked_up: &[(String, Result<Vec<SocketAddr>, String>)],
    in_use: &[BootstrapServer],
) -> Option<String> {
    looked_up.iter().find_map(|(name, addresses)| {
        let preferred = preferred_address(addresses.as_ref().ok()?.iter().copied())?;
        match in_use.iter().find(|server| server.name == *name) {
            Some(server) if server.address == preferred => None,
            Some(server) => Some(format!(
                "bootstrap server {name} now resolves first to {preferred}, not {}",
                server.address
            )),
            None => Some(format!("bootstrap server {name} resolves now")),
        }
    })
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Passed to map_err, which hands the error over by value"
)]
fn connection_error(error: fluss::error::Error) -> Error {
    Error::Connection(format!("Apache Fluss client failure: {error}"))
}

/// Resolves the configured names to their positions in the table's rows, in the order they
/// are listed.
fn projection_indices(
    row_type: &RowType,
    columns: &[String],
    table_path: &TablePath,
) -> Result<Vec<usize>, Error> {
    columns
        .iter()
        .map(|column| {
            row_type.get_field_index(column).ok_or_else(|| {
                Error::InitError(format!(
                    "column '{column}' from columns does not exist in table '{table_path}'"
                ))
            })
        })
        .collect()
}

/// Offsets saved for another table, or for a table dropped and created again under the same
/// name, would start this one past rows it never delivered, so they are refused before any
/// bucket is subscribed. A state without a table has not been saved yet, since `open()` refuses
/// a saved one that names no table.
fn ensure_same_table(saved: Option<&TableIdentity>, current: &TableIdentity) -> Result<(), Error> {
    match saved {
        Some(saved) if saved != current => Err(Error::InitError(format!(
            "the saved state was read from table {saved}, not from table {current}. Its offsets \
             could skip rows of this table, so remove the saved state to start again from \
             starting_offset"
        ))),
        _ => Ok(()),
    }
}

/// What makes a saved state unusable, if anything. The connector saves the table together with
/// an offset for each of its buckets, and a table has at least one bucket. A state without
/// offsets would take `starting_offset` again, and `latest` would skip the rows that were never
/// delivered. A negative offset is no position, and fluss-rs takes -2 for the earliest one.
fn saved_state_flaw(state: &State) -> Option<&'static str> {
    if state.table.is_none() {
        Some("names no table")
    } else if state.bucket_offsets.is_empty() {
        Some("holds no offsets")
    } else if state.bucket_offsets.values().any(|offset| *offset < 0) {
        Some("holds a negative offset")
    } else {
        None
    }
}

/// `starting_offset` is for the first start. Once offsets are saved they hold every bucket the
/// table had, so a bucket they do not hold was added later and all of its rows are new.
fn start_for_untracked_buckets(
    configured: StartingOffset,
    restored: &HashMap<i32, i64>,
) -> StartingOffset {
    if restored.is_empty() {
        configured
    } else {
        StartingOffset::Earliest
    }
}

/// Only the table's current buckets are subscribed. A bucket the restored state holds keeps its
/// offset and every other one takes its start, so a widened bucket count does not rewind buckets
/// that were already consumed, and an offset saved for a bucket the table no longer has is
/// dropped.
fn start_offsets(
    bucket_count: i32,
    tracked: &HashMap<i32, i64>,
    starts: &HashMap<i32, i64>,
    table_path: &TablePath,
) -> Result<HashMap<i32, i64>, Error> {
    (0..bucket_count)
        .map(|bucket| {
            let offset = tracked
                .get(&bucket)
                .or_else(|| starts.get(&bucket))
                .copied()
                .ok_or_else(|| {
                    Error::InitError(format!(
                        "Apache Fluss returned no start offset for bucket {bucket} of table \
                         '{table_path}'"
                    ))
                })?;
            Ok((bucket, offset))
        })
        .collect()
}

/// Rows are decoded by the positions and types the columns had when the connector opened, so a
/// scanner made later is only usable while each of them is still there.
fn ensure_same_columns(
    opened: &[mapping::Column],
    current: &RowType,
    table_path: &TablePath,
) -> Result<(), Error> {
    let fields = current.fields();
    opened
        .iter()
        .find(|column| {
            fields.get(column.position).is_none_or(|field| {
                field.name() != column.field.name() || field.data_type() != column.field.data_type()
            })
        })
        .map_or(Ok(()), |column| {
            Err(Error::InitError(format!(
                "column '{}' of table '{table_path}' changed since the connector opened. Restart \
                 the connector to read the table as it is now",
                column.field.name()
            )))
        })
}

/// `include_metadata` writes its fields into the same object as the columns, so a column under
/// the reserved prefix would be overwritten.
fn ensure_no_metadata_collision<'a>(
    fields: impl IntoIterator<Item = &'a DataField>,
) -> Result<(), Error> {
    fields
        .into_iter()
        .find(|field| field.name().starts_with(METADATA_PREFIX))
        .map_or(Ok(()), |field| {
            Err(Error::InitError(format!(
                "column '{}' starts with '{METADATA_PREFIX}', which include_metadata reserves for \
                 its own fields. Rename the column, leave it out of columns, or turn \
                 include_metadata off",
                field.name()
            )))
        })
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    reason = "Tests drive the source through scripted tables and then look at what it kept"
)]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    reason = "Test offsets, counts and instants stay within the types they are cast to"
)]
mod tests {
    use super::*;
    use fluss::metadata::{DataType, DataTypes, Schema as TableSchema, TableBucket};
    use fluss::record::{ArrowReader, ChangeType, RowAppendRecordBatchBuilder, ScanRecord};
    use fluss::row::{Date, GenericRow};
    use serde_json::Value;
    use std::collections::VecDeque;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, AtomicUsize};
    use std::thread;

    /// Far past the request timeout under test, so a hang fails the test instead of stalling it.
    const SILENT_SERVER_LIMIT: Duration = Duration::from_secs(30);

    fn test_config() -> FlussSourceConfig {
        FlussSourceConfig {
            bootstrap_servers: "localhost:9123".to_owned(),
            database: "analytics".to_owned(),
            table: "events".to_owned(),
            table_type: None,
            starting_offset: None,
            columns: None,
            poll_interval: Some("100ms".to_owned()),
            poll_timeout: Some("1s".to_owned()),
            request_timeout: None,
            batch_size: Some(500),
            payload_format: None,
            include_metadata: None,
            sasl_username: None,
            sasl_password: None,
            verbose_logging: None,
        }
    }

    fn config_with_timeout(field: &str, value: &str) -> FlussSourceConfig {
        let mut config = test_config();
        let value = Some(value.to_owned());
        match field {
            "poll_timeout" => config.poll_timeout = value,
            "request_timeout" => config.request_timeout = value,
            other => panic!("{other} is not a timeout setting"),
        }
        config
    }

    fn state_with(offsets: &[(i32, i64)], produced: u64) -> State {
        State {
            bucket_offsets: offsets.iter().copied().collect(),
            messages_produced: produced,
            ..State::default()
        }
    }

    fn staged_without_rows(state: State) -> StagedBatch {
        StagedBatch {
            state,
            records: ScanRecords::empty(),
        }
    }

    /// Records for a table with a single `id` column, decoded from Arrow the way the scanner
    /// hands them over.
    fn scan_records(bucket: i32, first_offset: i64, ids: &[i32]) -> ScanRecords {
        scan_records_in(&[(bucket, first_offset, ids.to_vec())])
    }

    /// The same records spread over several buckets, each given as its id, the offset of its
    /// first row and the ids of its rows.
    fn scan_records_in(buckets: &[(i32, i64, Vec<i32>)]) -> ScanRecords {
        let row_type = RowType::new(vec![field("id")]);
        let records = buckets
            .iter()
            .map(|(bucket, first_offset, ids)| {
                let rows: Vec<GenericRow> = ids
                    .iter()
                    .map(|id| {
                        let mut row = GenericRow::new(1);
                        row.set_field(0, *id);
                        row
                    })
                    .collect();
                (
                    TableBucket::new(1, *bucket),
                    bucket_records(&row_type, *first_offset, &rows),
                )
            })
            .collect();
        ScanRecords::new(records)
    }

    fn bucket_records(
        row_type: &RowType,
        first_offset: i64,
        rows: &[GenericRow<'_>],
    ) -> Vec<ScanRecord> {
        let mut builder =
            RowAppendRecordBatchBuilder::new(row_type).expect("Failed to create batch builder");
        for row in rows {
            builder.append(row).expect("Failed to append row");
        }
        let batch = builder
            .build_arrow_record_batch()
            .expect("Failed to build record batch");
        let reader =
            ArrowReader::new(batch, Arc::new(row_type.clone())).expect("Failed to read batch");
        (0..rows.len())
            .map(|row_id| {
                ScanRecord::new(
                    reader.read(row_id),
                    first_offset + row_id as i64,
                    1_700_000_000_000,
                    ChangeType::AppendOnly,
                )
            })
            .collect()
    }

    const CREATED_TIME: i64 = 1_700_000_000_000;

    fn events_table(table_id: i64) -> TableIdentity {
        table_identity("events", table_id, CREATED_TIME)
    }

    fn table_identity(table: &str, table_id: i64, created_time: i64) -> TableIdentity {
        TableIdentity {
            database: "analytics".to_owned(),
            table: table.to_owned(),
            table_id,
            created_time,
        }
    }

    enum ScriptedPoll {
        Rows(usize),
        /// Moves past this many rows and then fails, which is how fluss-rs 1.0 loses the
        /// records a poll collected before a later fetch failed.
        FailsAfter(usize),
        /// Moves past this many rows and then never answers.
        SilentAfter(usize),
    }

    /// What the connector asked of a scripted table, kept for the test to look at.
    #[derive(Default)]
    struct Requests {
        seeks: std::sync::Mutex<Vec<HashMap<i32, i64>>>,
        unsubscribed: std::sync::Mutex<Vec<i32>>,
        offset_lookups: AtomicUsize,
    }

    /// Bucket 0 of a table, standing in for the client. It keeps a position the way the scanner
    /// does, so a test sees which rows a poll hands over after the ones before it were lost.
    struct ScriptedTable {
        position: AtomicI64,
        polls: std::sync::Mutex<VecDeque<ScriptedPoll>>,
        /// `None` fails the request for the earliest offsets.
        earliest: Option<i64>,
        /// `None` leaves the request for the end offsets without an answer.
        latest: Option<Arc<AtomicI64>>,
        /// Fails the request for the end offsets at once.
        latest_fails: bool,
        /// The table that goes by the name, `events` with id 1 unless a test replaces it. `None`
        /// fails the request at once.
        current_table: Option<TableIdentity>,
        requests: Arc<Requests>,
        /// Stands in for what the client's requests hold. A test that keeps a clone plays a
        /// request that is still waiting.
        waiting: Arc<()>,
    }

    impl ScriptedTable {
        fn new(position: i64, latest: Option<i64>, polls: Vec<ScriptedPoll>) -> Self {
            Self {
                position: AtomicI64::new(position),
                polls: std::sync::Mutex::new(polls.into()),
                earliest: Some(0),
                latest: latest.map(|latest| Arc::new(AtomicI64::new(latest))),
                latest_fails: false,
                current_table: Some(events_table(1)),
                requests: Arc::default(),
                waiting: Arc::default(),
            }
        }
    }

    #[async_trait]
    impl TableClient for ScriptedTable {
        async fn poll(&self, _timeout: Duration) -> fluss::error::Result<ScanRecords> {
            let next = self.polls.lock().expect("poisoned script").pop_front();
            match next {
                None => Ok(ScanRecords::empty()),
                Some(ScriptedPoll::Rows(count)) => {
                    let first = self.position.fetch_add(count as i64, Ordering::AcqRel);
                    Ok(scan_records(0, first, &vec![7; count]))
                }
                Some(ScriptedPoll::FailsAfter(count)) => {
                    let offset = self.position.fetch_add(count as i64, Ordering::AcqRel);
                    Err(scripted_failure(format!(
                        "The fetching offset {offset} is out of range"
                    )))
                }
                Some(ScriptedPoll::SilentAfter(count)) => {
                    self.position.fetch_add(count as i64, Ordering::AcqRel);
                    std::future::pending().await
                }
            }
        }

        async fn seek(&self, offsets: &HashMap<i32, i64>) -> fluss::error::Result<()> {
            if let Some(offset) = offsets.get(&0) {
                self.position.store(*offset, Ordering::Release);
            }
            self.requests
                .seeks
                .lock()
                .expect("poisoned requests")
                .push(offsets.clone());
            Ok(())
        }

        async fn unsubscribe(&self, bucket: i32) -> fluss::error::Result<()> {
            self.requests
                .unsubscribed
                .lock()
                .expect("poisoned requests")
                .push(bucket);
            Ok(())
        }

        async fn list_offsets(
            &self,
            _buckets: &[i32],
            offset_spec: OffsetSpec,
        ) -> fluss::error::Result<HashMap<i32, i64>> {
            self.requests.offset_lookups.fetch_add(1, Ordering::AcqRel);
            match offset_spec {
                OffsetSpec::Latest if self.latest_fails => {
                    Err(scripted_failure("no end offsets".to_owned()))
                }
                OffsetSpec::Latest => match &self.latest {
                    Some(latest) => Ok(HashMap::from([(0, latest.load(Ordering::Acquire))])),
                    None => std::future::pending().await,
                },
                OffsetSpec::Earliest | OffsetSpec::Timestamp(_) => self
                    .earliest
                    .map(|earliest| HashMap::from([(0, earliest)]))
                    .ok_or_else(|| scripted_failure("no earliest offset".to_owned())),
            }
        }

        async fn current_table(&self) -> fluss::error::Result<TableIdentity> {
            self.current_table
                .clone()
                .ok_or_else(|| scripted_failure("no table".to_owned()))
        }

        fn waiting(&self) -> Weak<dyn Send + Sync> {
            let waiting: Arc<dyn Send + Sync> = self.waiting.clone();
            Arc::downgrade(&waiting)
        }
    }

    fn scripted_failure(message: String) -> fluss::error::Error {
        fluss::error::Error::UnexpectedError {
            message,
            source: None,
        }
    }

    /// A source that reads `table` with bucket 0 committed at `committed`.
    fn source_reading(
        table: ScriptedTable,
        config: FlussSourceConfig,
        committed: i64,
    ) -> FlussSource {
        let mut source = FlussSource::new(1, config, None);
        source.state.get_mut().bucket_offsets = HashMap::from([(0, committed)]);
        *source.reader.get_mut() = Some(Reader::new(table, Vec::new()));
        source
    }

    fn first_offset(records: &ScanRecords) -> Option<i64> {
        records
            .records_by_buckets()
            .values()
            .flatten()
            .map(ScanRecord::offset)
            .min()
    }

    #[test]
    fn given_persisted_state_should_restore_bucket_offsets() {
        let mut state = state_with(&[(0, 42), (1, 7)], 500);
        state.table = Some(events_table(3));
        let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");

        let source = FlussSource::new(1, test_config(), Some(ConnectorState(serialized)));

        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");
        runtime.block_on(async {
            let restored = source.state.lock().await;
            assert_eq!(restored.messages_produced, 500);
            assert_eq!(restored.bucket_offsets.get(&0), Some(&42));
            assert_eq!(restored.bucket_offsets.get(&1), Some(&7));
            assert_eq!(restored.table, Some(events_table(3)));
        });
    }

    #[test]
    fn given_no_state_should_start_fresh() {
        let source = FlussSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");
        runtime.block_on(async {
            let state = source.state.lock().await;
            assert_eq!(state.messages_produced, 0);
            assert!(state.bucket_offsets.is_empty());
        });
    }

    /// The state is a per-bucket cursor, but starting over without it is not always a repeat.
    /// With `latest` it resumes at the tail and skips whatever arrived after the last
    /// acknowledged batch, so an unreadable state stops the source before it resolves offsets.
    #[test]
    fn given_invalid_state_should_refuse_to_open() {
        let invalid = ConnectorState(b"not valid msgpack".to_vec());
        let mut config = test_config();
        config.starting_offset = Some(StartingOffsetValue::Name("latest".to_owned()));

        let mut source = FlussSource::new(1, config, Some(invalid));

        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");
        let error = runtime
            .block_on(source.open())
            .expect_err("An unreadable state should keep the source from opening");
        assert!(
            matches!(&error, Error::InitError(message) if message.contains("cannot be decoded")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn state_should_be_serializable_and_deserializable() {
        let mut original = state_with(&[(0, 100), (3, 250)], 1000);
        original.table = Some(events_table(7));

        let serialized = rmp_serde::to_vec(&original).expect("Failed to serialize");
        let deserialized: State =
            rmp_serde::from_slice(&serialized).expect("Failed to deserialize");

        assert_eq!(original.messages_produced, deserialized.messages_produced);
        assert_eq!(original.bucket_offsets, deserialized.bucket_offsets);
        assert_eq!(original.table, deserialized.table);
    }

    #[test]
    fn given_state_saved_for_the_same_table_should_accept_it() {
        assert!(ensure_same_table(Some(&events_table(3)), &events_table(3)).is_ok());
    }

    #[test]
    fn given_state_not_saved_yet_should_accept_any_table() {
        assert!(ensure_same_table(None, &events_table(3)).is_ok());
    }

    #[test]
    fn given_state_saved_for_a_table_created_again_under_the_same_name_should_refuse_it() {
        let error = ensure_same_table(Some(&events_table(3)), &events_table(4))
            .expect_err("Offsets of the dropped table should be refused");

        assert!(
            matches!(&error, Error::InitError(message)
                if message.contains("'analytics.events' (id 3, ")
                    && message.contains("'analytics.events' (id 4, ")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_state_saved_for_another_table_should_refuse_it() {
        let other = table_identity("orders", 3, CREATED_TIME);

        let error = ensure_same_table(Some(&other), &events_table(3))
            .expect_err("Offsets of another table should be refused");

        assert!(
            matches!(&error, Error::InitError(message) if message.contains("'analytics.orders'")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_state_saved_for_a_table_of_the_same_id_on_another_cluster_should_refuse_it() {
        let elsewhere = table_identity("events", 3, CREATED_TIME + 1);

        let error = ensure_same_table(Some(&events_table(3)), &elsewhere)
            .expect_err("Offsets of a table created at another time should be refused");

        assert!(
            matches!(&error, Error::InitError(message)
                if message.contains("(id 3, created at 2023-11-14T22:13:20.000Z)")
                    && message.contains("(id 3, created at 2023-11-14T22:13:20.001Z)")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_default_config_should_accept_log_table_and_earliest_offset() {
        let source = FlussSource::new(1, test_config(), None);

        let start = source
            .validate_config()
            .expect("Default config should be valid");

        assert!(matches!(start, StartingOffset::Earliest));
    }

    #[test]
    fn given_primary_key_table_type_should_be_rejected() {
        let mut config = test_config();
        config.table_type = Some("primary_key".to_owned());
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("Primary key tables are not supported yet");

        assert!(matches!(error, Error::InitError(message) if message.contains("primary_key")));
    }

    #[test]
    fn given_arrow_ipc_payload_format_should_be_rejected() {
        let mut config = test_config();
        config.payload_format = Some("arrow_ipc".to_owned());
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("arrow_ipc is not supported yet");

        assert!(matches!(error, Error::InitError(message) if message.contains("arrow_ipc")));
    }

    #[test]
    fn given_latest_starting_offset_should_be_parsed() {
        let mut config = test_config();
        config.starting_offset = Some(StartingOffsetValue::Name("latest".to_owned()));
        let source = FlussSource::new(1, config, None);

        let start = source.validate_config().expect("latest should be accepted");

        assert!(matches!(start, StartingOffset::Latest));
    }

    #[test]
    fn given_explicit_starting_offset_should_be_parsed() {
        let mut config = test_config();
        config.starting_offset = Some(StartingOffsetValue::Name("128".to_owned()));
        let source = FlussSource::new(1, config, None);

        let start = source
            .validate_config()
            .expect("Explicit offset should parse");

        assert!(matches!(start, StartingOffset::Explicit(128)));
    }

    #[test]
    fn given_unparsable_starting_offset_should_be_rejected() {
        let mut config = test_config();
        config.starting_offset = Some(StartingOffsetValue::Name("beginning".to_owned()));
        let source = FlussSource::new(1, config, None);

        assert!(source.validate_config().is_err());
    }

    #[test]
    fn given_negative_starting_offset_should_be_rejected() {
        let mut config = test_config();
        config.starting_offset = Some(StartingOffsetValue::Name("-1".to_owned()));
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("A negative offset should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("-1")));
    }

    /// The runtime hands plugin configuration over as JSON, where a TOML integer and an
    /// environment override made of digits both become numbers.
    fn config_with_starting_offset(starting_offset: &Value) -> FlussSourceConfig {
        serde_json::from_value(serde_json::json!({
            "bootstrap_servers": "localhost:9123",
            "database": "analytics",
            "table": "events",
            "starting_offset": starting_offset,
        }))
        .expect("The configuration should deserialize")
    }

    #[test]
    fn given_numeric_starting_offset_should_be_parsed() {
        let source = FlussSource::new(1, config_with_starting_offset(&Value::from(128)), None);

        let start = source
            .validate_config()
            .expect("A numeric offset should be accepted");

        assert!(matches!(start, StartingOffset::Explicit(128)));
    }

    #[test]
    fn given_negative_numeric_starting_offset_should_be_rejected() {
        let source = FlussSource::new(1, config_with_starting_offset(&Value::from(-5)), None);

        let error = source
            .validate_config()
            .expect_err("A negative offset should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("-5")));
    }

    #[test]
    fn given_named_starting_offset_in_json_should_be_parsed() {
        let source = FlussSource::new(1, config_with_starting_offset(&Value::from("latest")), None);

        let start = source.validate_config().expect("latest should be accepted");

        assert!(matches!(start, StartingOffset::Latest));
    }

    #[test]
    fn given_zero_batch_size_should_be_rejected() {
        let mut config = test_config();
        config.batch_size = Some(0);
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("A zero batch size should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("batch_size")));
    }

    #[test]
    fn given_sasl_username_without_password_should_be_rejected() {
        let mut config = test_config();
        config.sasl_username = Some("user".to_owned());
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("Half of the SASL credentials should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("sasl_password")));
    }

    #[test]
    fn given_sasl_password_without_username_should_be_rejected() {
        let mut config = test_config();
        config.sasl_password = Some(SecretString::from("secret"));
        let source = FlussSource::new(1, config, None);

        assert!(source.validate_config().is_err());
    }

    #[test]
    fn given_sasl_credentials_should_build_a_client_config_the_client_accepts() {
        let mut config = test_config();
        config.sasl_username = Some("user".to_owned());
        config.sasl_password = Some(SecretString::from("secret"));
        let source = FlussSource::new(1, config, None);

        let client_config = source.client_config(&[]);

        assert!(client_config.is_sasl_enabled());
        assert_eq!(client_config.validate_security(), Ok(()));
        assert_eq!(client_config.security_sasl_username, "user");
        assert_eq!(client_config.scanner_log_max_poll_records, 500);
    }

    #[test]
    fn given_no_sasl_credentials_should_build_a_plaintext_client_config() {
        let source = FlussSource::new(1, test_config(), None);

        assert!(!source.client_config(&[]).is_sasl_enabled());
    }

    /// A log table with these columns, as the cluster describes it.
    fn log_table(columns: &[(&str, DataType)]) -> TableInfo {
        let schema = columns
            .iter()
            .fold(TableSchema::builder(), |schema, (name, data_type)| {
                schema.column(*name, data_type.clone())
            })
            .build()
            .expect("Failed to build the schema");
        TableInfo::new(
            events_path(),
            1,
            1,
            schema,
            Vec::new(),
            Arc::from(Vec::new()),
            1,
            HashMap::new(),
            HashMap::new(),
            None,
            0,
            0,
        )
    }

    /// The mapping cannot write a nested type, but only the columns that `columns` picks are
    /// read, so such a column is a problem only once it is picked.
    #[test]
    fn given_unsupported_column_should_be_rejected_only_when_selected() {
        let table = log_table(&[
            ("id", DataTypes::int()),
            ("tags", DataTypes::array(DataTypes::string())),
        ]);
        for (case, columns, accepted) in [
            ("left out", Some(vec!["id".to_owned()]), true),
            (
                "selected",
                Some(vec!["id".to_owned(), "tags".to_owned()]),
                false,
            ),
            ("every column", None, false),
        ] {
            let mut config = test_config();
            config.columns = columns;
            let source = FlussSource::new(1, config, None);

            assert_eq!(source.readable_columns(&table).is_ok(), accepted, "{case}");
        }
    }

    /// The metadata names are added only while `include_metadata` is on, so only then can a
    /// column of the table clash with them.
    #[test]
    fn given_column_named_like_metadata_should_be_rejected_only_with_metadata_on() {
        let table = log_table(&[
            ("id", DataTypes::int()),
            ("_fluss_offset", DataTypes::bigint()),
        ]);
        for (case, include_metadata, accepted) in
            [("metadata off", false, true), ("metadata on", true, false)]
        {
            let mut config = test_config();
            config.include_metadata = Some(include_metadata);
            let source = FlussSource::new(1, config, None);

            assert_eq!(source.readable_columns(&table).is_ok(), accepted, "{case}");
        }
    }

    #[test]
    fn given_ipv4_and_ipv6_addresses_should_prefer_the_first_ipv4_one() {
        let ipv4: SocketAddr = "127.0.0.1:9123".parse().expect("Failed to parse address");
        let other_ipv4: SocketAddr = "127.0.0.2:9123".parse().expect("Failed to parse address");
        let ipv6: SocketAddr = "[::1]:9123".parse().expect("Failed to parse address");
        let other_ipv6: SocketAddr = "[::2]:9123".parse().expect("Failed to parse address");

        assert_eq!(preferred_address([ipv6, ipv4, other_ipv4]), Some(ipv4));
        assert_eq!(preferred_address([ipv6, other_ipv6]), Some(ipv6));
        assert_eq!(preferred_address([]), None);
    }

    /// A name without a port fails before any DNS lookup, so the test needs no network.
    #[test]
    fn given_bootstrap_servers_should_hand_fluss_the_addresses_of_those_that_resolve() {
        let mut config = test_config();
        config.bootstrap_servers = "127.0.0.1:9123, no-port, [::1]:9124,".to_owned();
        let source = FlussSource::new(1, config, None);
        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");

        let resolved = runtime
            .block_on(source.resolve_bootstrap_servers())
            .expect("The servers that resolve should be kept");
        let named: Vec<String> = resolved.iter().map(ToString::to_string).collect();

        assert_eq!(
            named,
            ["127.0.0.1:9123 (127.0.0.1:9123)", "[::1]:9124 ([::1]:9124)"]
        );
        assert_eq!(
            source.client_config(&resolved).bootstrap_servers,
            "127.0.0.1:9123,[::1]:9124"
        );
    }

    /// fluss-rs dials the bootstrap addresses it got, so only a new client finds a coordinator
    /// that came back elsewhere under the same name. A check that the cluster answers with
    /// errors alone looks every configured name up again. A name without an address now, or a
    /// check that got an answer, leaves the client in place.
    #[test]
    fn given_check_with_only_errors_should_connect_again_once_a_bootstrap_server_moved() {
        for (case, servers, in_use, table_answers, moved) in [
            (
                "same address",
                "127.0.0.1:9123",
                ("127.0.0.1:9123", "127.0.0.1:9123"),
                false,
                false,
            ),
            (
                "moved",
                "127.0.0.1:9123",
                ("127.0.0.1:9123", "127.0.0.2:9123"),
                false,
                true,
            ),
            (
                "left out at connect",
                "127.0.0.1:9123, 127.0.0.1:9124",
                ("127.0.0.1:9123", "127.0.0.1:9123"),
                false,
                true,
            ),
            (
                "no address now",
                "no-port",
                ("no-port", "127.0.0.2:9123"),
                false,
                false,
            ),
            (
                "table answered",
                "127.0.0.1:9123",
                ("127.0.0.1:9123", "127.0.0.2:9123"),
                true,
                false,
            ),
        ] {
            let mut table = ScriptedTable::new(5, Some(5), Vec::new());
            table.latest_fails = true;
            if !table_answers {
                table.current_table = None;
            }
            let mut config = test_config();
            config.bootstrap_servers = servers.to_owned();
            let mut source = source_reading(table, config, 5);
            if let Some(reader) = source.reader.get_mut().as_mut() {
                reader.bootstrap = vec![BootstrapServer {
                    name: in_use.0.to_owned(),
                    address: in_use.1.parse().expect("Failed to parse address"),
                }];
            }
            let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");

            let Ok(_) = runtime.block_on(source.read()) else {
                panic!("{case}: the reader in place should be read");
            };

            assert_eq!(source.reconnect_planned(), moved, "{case}");
        }
    }

    /// A new client takes the preferred address of each name, so a client is replaced once that
    /// address is another one, even while its own address is still listed.
    #[test]
    fn given_name_that_now_resolves_first_elsewhere_should_count_as_moved() {
        let old: SocketAddr = "127.0.0.1:9123".parse().expect("Failed to parse address");
        let new: SocketAddr = "127.0.0.2:9123".parse().expect("Failed to parse address");
        let ipv6: SocketAddr = "[::1]:9123".parse().expect("Failed to parse address");
        let in_use = [BootstrapServer {
            name: "fluss:9123".to_owned(),
            address: old,
        }];
        for (case, now, moved) in [
            ("same address", Ok(vec![old]), false),
            (
                "old address listed behind a new one",
                Ok(vec![new, old]),
                true,
            ),
            ("old address still first", Ok(vec![old, new]), false),
            ("IPv6 address listed first", Ok(vec![ipv6, old]), false),
            ("no address", Ok(Vec::new()), false),
            ("lookup failed", Err("no answer".to_owned()), false),
        ] {
            let looked_up = [("fluss:9123".to_owned(), now)];

            assert_eq!(
                bootstrap_moved(&looked_up, &in_use).is_some(),
                moved,
                "{case}"
            );
        }
    }

    #[test]
    fn given_no_bootstrap_server_that_resolves_should_fail_to_connect() {
        let mut config = test_config();
        config.bootstrap_servers = "no-port, other-without-port".to_owned();
        let source = FlussSource::new(1, config, None);
        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");

        let error = runtime
            .block_on(source.connect())
            .err()
            .expect("Servers that do not resolve should fail the connection");

        assert!(
            matches!(&error, Error::Connection(message)
                if message.contains("no-port: ") && message.contains("other-without-port: ")),
            "unexpected error: {error}"
        );
    }

    fn events_path() -> TablePath {
        TablePath::new("analytics", "events")
    }

    #[test]
    fn given_tracked_buckets_should_keep_their_offsets_and_fill_the_rest() {
        let tracked = HashMap::from([(0, 42)]);
        let starts = HashMap::from([(0, 7), (1, 3), (2, 0)]);

        let offsets = start_offsets(3, &tracked, &starts, &events_path())
            .expect("Every bucket should have an offset");

        assert_eq!(offsets, HashMap::from([(0, 42), (1, 3), (2, 0)]));
    }

    #[test]
    fn given_untracked_bucket_without_a_start_should_refuse_to_open() {
        let tracked = HashMap::from([(0, 42)]);
        let starts = HashMap::from([(1, 3)]);

        let error = start_offsets(3, &tracked, &starts, &events_path())
            .expect_err("A bucket without an offset should be refused");

        assert!(matches!(error, Error::InitError(message) if message.contains("bucket 2")));
    }

    #[test]
    fn given_explicit_start_should_apply_to_untracked_buckets_only() {
        let tracked = HashMap::from([(1, 900)]);

        let offsets = start_offsets(2, &tracked, &HashMap::from([(0, 50)]), &events_path())
            .expect("Every bucket should have an offset");

        assert_eq!(offsets[&0], 50);
        assert_eq!(offsets[&1], 900);
    }

    #[test]
    fn message_id_should_be_unique_per_bucket_and_offset() {
        assert_ne!(message_id(0, 1), message_id(1, 0));
        assert_ne!(message_id(0, 1), message_id(0, 2));
        assert_eq!(message_id(2, 5), message_id(2, 5));
        assert_eq!(message_id(2, 5), (1 << 127) | (2 << 64) | 5);
    }

    #[test]
    fn given_first_row_of_first_bucket_should_get_a_nonzero_message_id() {
        assert_ne!(message_id(0, 0), 0);
    }

    #[test]
    fn origin_timestamp_should_convert_milliseconds_to_microseconds() {
        assert_eq!(
            origin_timestamp_micros(1_785_655_133_842),
            Some(1_785_655_133_842_000)
        );
        assert_eq!(origin_timestamp_micros(0), Some(0));
        assert_eq!(origin_timestamp_micros(-1), None);
    }

    #[test]
    fn given_invalid_duration_should_fall_back_to_default() {
        assert_eq!(
            parse_duration(Some("nonsense"), DEFAULT_POLL_INTERVAL, "poll_interval", 1),
            DEFAULT_POLL_INTERVAL
        );
        assert_eq!(
            parse_duration(None, DEFAULT_POLL_TIMEOUT, "poll_timeout", 1),
            DEFAULT_POLL_TIMEOUT
        );
        assert_eq!(
            parse_duration(Some("250ms"), DEFAULT_POLL_INTERVAL, "poll_interval", 1),
            Duration::from_millis(250)
        );
    }

    #[test]
    fn given_ack_when_batch_is_staged_should_commit_candidate_state() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.staged.lock().await = Some(staged_without_rows(state_with(&[(0, 42)], 42)));

            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");

            let state = source.state.lock().await;
            assert_eq!(state.messages_produced, 42);
            assert_eq!(state.bucket_offsets.get(&0), Some(&42));
            assert!(source.staged.lock().await.is_none());
        });
    }

    #[test]
    fn given_nack_when_batch_is_staged_should_keep_committed_state() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.staged.lock().await = Some(staged_without_rows(state_with(&[(0, 42)], 42)));

            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("NACK should be applied");

            let state = source.state.lock().await;
            assert_eq!(state.messages_produced, 0);
            assert!(state.bucket_offsets.is_empty());
            assert!(source.staged.lock().await.is_none());
            assert!(
                source.replay.lock().await.is_none(),
                "A batch without rows has nothing to send again"
            );
        });
    }

    #[test]
    fn given_empty_poll_when_start_offsets_are_saved_should_carry_no_state() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 42)], 42);

            let state = source
                .stage_batch_state(HashMap::new(), 0, 0)
                .await
                .expect("An empty batch should stage");

            assert!(state.is_none());
        });
    }

    #[test]
    fn given_empty_poll_when_start_offsets_are_unsaved_should_stage_them() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 42)], 0);
            source.start_offsets_unsaved.store(true, Ordering::Release);

            let state = source
                .stage_batch_state(HashMap::new(), 0, 0)
                .await
                .expect("An empty batch should stage");

            let persisted = state
                .and_then(|(_, state)| state.deserialize::<State>(CONNECTOR_NAME, 1))
                .expect("Unsaved start offsets should ride the empty batch");
            assert_eq!(persisted.bucket_offsets.get(&0), Some(&42));
        });
    }

    #[test]
    fn given_polled_records_should_stage_advanced_offsets_without_committing_them() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 42), (1, 7)], 42);

            let state = source
                .stage_batch_state(HashMap::from([(0, 45)]), 3, 0)
                .await
                .expect("A polled batch should stage");

            let persisted = state
                .and_then(|(_, state)| state.deserialize::<State>(CONNECTOR_NAME, 1))
                .expect("A batch with rows should carry state");
            assert_eq!(persisted.bucket_offsets.get(&0), Some(&45));
            assert_eq!(persisted.bucket_offsets.get(&1), Some(&7));
            assert_eq!(persisted.messages_produced, 45);

            let committed = source.state.lock().await;
            assert_eq!(committed.bucket_offsets.get(&0), Some(&42));
            assert_eq!(committed.messages_produced, 42);
        });
    }

    #[test]
    fn given_unsaved_start_offsets_should_stay_unsaved_until_a_batch_is_acked() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            source.start_offsets_unsaved.store(true, Ordering::Release);

            *source.staged.lock().await = Some(staged_without_rows(state_with(&[(0, 42)], 0)));
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("NACK should be applied");
            assert!(source.start_offsets_unsaved.load(Ordering::Acquire));

            *source.staged.lock().await = Some(staged_without_rows(state_with(&[(0, 42)], 0)));
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");
            assert!(!source.start_offsets_unsaved.load(Ordering::Acquire));
        });
    }

    /// A read that keeps failing, or rows the runtime keeps rejecting under a `raw` stream
    /// schema, must not keep the start offsets off disk until the source stops.
    #[test]
    fn given_unsaved_start_offsets_when_the_table_fails_reads_should_send_them_without_reading() {
        let table = ScriptedTable::new(10, Some(13), vec![ScriptedPoll::FailsAfter(0)]);
        let mut config = test_config();
        config.poll_interval = Some("1h".to_owned());
        let source = source_reading(table, config, 10);
        source.start_offsets_unsaved.store(true, Ordering::Release);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            for result in [SourceBatchResult::Nack, SourceBatchResult::Ack] {
                let batch = timeout(Duration::from_secs(5), source.poll())
                    .await
                    .expect("The start offsets should go out without waiting for poll_interval")
                    .expect("The start offsets should go out without a read");
                assert!(batch.messages.is_empty());
                let staged = batch
                    .state
                    .and_then(|state| state.deserialize::<State>(CONNECTOR_NAME, 1))
                    .expect("The start offsets should be staged");
                assert_eq!(staged.bucket_offsets.get(&0), Some(&10));
                source
                    .on_batch_result(result)
                    .await
                    .expect("The batch result should be applied");
            }
            assert!(!source.start_offsets_unsaved.load(Ordering::Acquire));

            assert!(
                source.read().await.is_err(),
                "The scripted read should fail once the offsets are saved"
            );
        });
    }

    #[test]
    fn given_skipped_rows_sent_again_after_a_nack_should_count_them_once() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let (state, _) = source
                .stage_batch_state(HashMap::from([(0, 3)]), 1, 2)
                .await
                .expect("A batch with skipped rows should stage")
                .expect("A batch with rows should carry state");
            *source.staged.lock().await = Some(staged_without_rows(state));
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("NACK should be applied");
            assert_eq!(source.state.lock().await.rows_skipped, 0);

            let (state, _) = source
                .stage_batch_state(HashMap::from([(0, 3)]), 1, 2)
                .await
                .expect("The rejected batch should stage again")
                .expect("A batch with rows should carry state");
            *source.staged.lock().await = Some(staged_without_rows(state));
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");
            assert_eq!(source.state.lock().await.rows_skipped, 2);
        });
    }

    /// Rewinding the scanner after a NACK could let a fetch requested before the rewind skip
    /// the rejected rows, so the source keeps them and builds the same batch again.
    #[test]
    fn given_nack_when_batch_has_rows_should_send_the_same_rows_again() {
        let (source, _) = source_with_id_column(true);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 10)], 10);

            let (rejected, _) = source
                .build_batch(scan_records(0, 10, &[1, 2, 3]))
                .await
                .expect("The batch should build");
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("NACK should be applied");
            assert_eq!(source.state.lock().await.bucket_offsets.get(&0), Some(&10));

            let replayed = source
                .poll()
                .await
                .expect("The rejected rows should be polled again");
            let summary = |messages: &[ProducedMessage]| {
                messages
                    .iter()
                    .map(|message| (message.id, message.payload.clone()))
                    .collect::<Vec<_>>()
            };
            assert_eq!(summary(&replayed.messages), summary(&rejected));
            assert!(replayed.state.is_some());

            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");
            let committed = source.state.lock().await;
            assert_eq!(committed.bucket_offsets.get(&0), Some(&13));
            assert_eq!(committed.messages_produced, 13);
        });
    }

    #[test]
    fn given_failed_poll_when_poll_interval_is_zero_should_pause_before_the_next() {
        let mut config = test_config();
        config.poll_interval = Some("0s".to_owned());
        let source = FlussSource::new(1, config, None);
        assert_eq!(source.pause_before_poll(), Duration::ZERO);

        source.read_failed.store(true, Ordering::Release);

        assert_eq!(source.pause_before_poll(), MIN_PAUSE_AFTER_FAILED_POLL);
    }

    #[test]
    fn given_full_batch_should_read_again_without_pausing() {
        let source = FlussSource::new(1, test_config(), None);
        source.note_read(source.max_poll_records, false);

        assert_eq!(source.pause_before_poll(), Duration::ZERO);

        source.read_failed.store(true, Ordering::Release);
        assert_eq!(source.pause_before_poll(), MIN_PAUSE_AFTER_FAILED_POLL);
    }

    #[test]
    fn given_no_batch_size_should_count_a_full_batch_at_the_client_default() {
        let mut config = test_config();
        config.batch_size = None;
        let source = FlussSource::new(1, config, None);

        assert_eq!(
            source.max_poll_records,
            Config::default().scanner_log_max_poll_records
        );
        assert_eq!(
            source.client_config(&[]).scanner_log_max_poll_records,
            source.max_poll_records
        );
    }

    #[test]
    fn given_read_that_fails_should_pause_before_the_next_poll_until_one_works() {
        let table = ScriptedTable::new(
            0,
            Some(100),
            vec![ScriptedPoll::FailsAfter(0), ScriptedPoll::Rows(1)],
        );
        let mut config = test_config();
        config.poll_interval = Some("0s".to_owned());
        let source = source_reading(table, config, 0);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        runtime
            .block_on(source.poll())
            .expect_err("The scripted poll should fail");
        assert_eq!(source.pause_before_poll(), MIN_PAUSE_AFTER_FAILED_POLL);

        runtime
            .block_on(source.poll())
            .expect("The second poll should work");
        assert_eq!(source.pause_before_poll(), Duration::ZERO);
    }

    /// fluss-rs 1.0 ignores the error a scanner gets for a table that is gone, so nothing but
    /// the check would show that the name now leads to another table.
    #[test]
    fn given_table_created_again_while_reading_should_refuse_it_at_the_next_check() {
        let mut table = ScriptedTable::new(0, Some(100), vec![ScriptedPoll::Rows(1)]);
        table.current_table = Some(events_table(2));
        let mut source = source_reading(table, test_config(), 0);
        source.state.get_mut().table = Some(events_table(1));
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let Err(error) = runtime.block_on(source.read()) else {
            panic!("A table created again should be refused");
        };

        assert!(
            matches!(&error, Error::InitError(message) if message.contains("not from table")),
            "unexpected error: {error}"
        );
        assert!(source.refusal.get().is_some());
    }

    /// The table id and the end offsets are asked for under one limit, and a leader that does
    /// not answer must not hold back the refusal of a table that already answered.
    #[test]
    fn given_leader_without_an_answer_should_still_refuse_a_table_created_again() {
        let mut table = ScriptedTable::new(0, None, vec![ScriptedPoll::Rows(1)]);
        table.current_table = Some(events_table(2));
        let mut config = test_config();
        config.request_timeout = Some("50ms".to_owned());
        let mut source = source_reading(table, config, 0);
        source.state.get_mut().table = Some(events_table(1));
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The end offsets should get no answer");
        let refused = runtime
            .block_on(source.read())
            .err()
            .expect("The next read should be refused");

        assert!(
            matches!(&error, Error::Connection(message) if message.contains("did not answer")),
            "unexpected error: {error}"
        );
        assert!(
            matches!(&refused, Error::InitError(message) if message.contains("not from table")),
            "unexpected error: {refused}"
        );
    }

    /// fluss-rs 1.0 keeps waiting on an offset request the connector gave up on, so a silent
    /// leader would collect one more with every failed poll. The request for the end offsets
    /// goes unanswered here, while the one for the earliest offsets answers or fails at once.
    #[test]
    fn given_ranges_without_an_answer_should_not_ask_again_before_connecting_again() {
        for (case, earliest) in [("earliest answered", Some(0)), ("earliest failed", None)] {
            let mut table = ScriptedTable::new(
                5,
                None,
                vec![ScriptedPoll::FailsAfter(0), ScriptedPoll::FailsAfter(0)],
            );
            table.earliest = earliest;
            let requests = Arc::clone(&table.requests);
            let mut config = test_config();
            config.request_timeout = Some("50ms".to_owned());
            let mut source = source_reading(table, config, 5);
            if let Some(reader) = source.reader.get_mut().as_mut() {
                reader.checked_at = Some(Instant::now());
            }
            let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

            let Err(first) = runtime.block_on(source.read()) else {
                panic!("{case}: the scripted poll should fail");
            };
            assert!(
                first
                    .to_string()
                    .contains("did not answer a request for the offsets its buckets hold"),
                "{case}: unexpected error: {first}"
            );
            assert_eq!(
                first.to_string().matches("Connection error:").count(),
                1,
                "{case}: the error should carry one prefix: {first}"
            );
            assert!(source.reconnect_planned(), "{case}");
            let asked = requests.offset_lookups.load(Ordering::Acquire);

            let Err(_) = runtime.block_on(source.read()) else {
                panic!("{case}: the second scripted poll should fail");
            };
            assert_eq!(
                requests.offset_lookups.load(Ordering::Acquire),
                asked,
                "{case}"
            );
        }
    }

    /// A source at the cap with a due reconnect, reading `table` with bucket 0 at offset 0. The
    /// returned handles play replaced clients that still wait, so keep them alive.
    fn source_at_the_cap(
        table: ScriptedTable,
        config: FlussSourceConfig,
    ) -> (FlussSource, Vec<Arc<dyn Send + Sync>>, Instant) {
        let source = source_reading(table, config, 0);
        let waiting: Vec<Arc<dyn Send + Sync>> = (0..MAX_REPLACED_CLIENTS_WAITING)
            .map(|_| Arc::new(()) as Arc<dyn Send + Sync>)
            .collect();
        source
            .lock_replaced_clients()
            .extend(waiting.iter().map(Arc::downgrade));
        let due = Instant::now();
        *source.lock_reconnect_at() = Some(due);
        (source, waiting, due)
    }

    /// Each replaced client that a silent server keeps waiting holds its sockets, so at the cap
    /// a due reconnect checks the reader in place instead. An answer means it can read on.
    #[test]
    fn given_replaced_clients_still_waiting_at_the_cap_should_read_on_once_the_check_answers() {
        let table = ScriptedTable::new(0, Some(100), vec![ScriptedPoll::Rows(1)]);
        let (source, waiting, _) = source_at_the_cap(table, test_config());
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let Ok(records) = runtime.block_on(source.read()) else {
            panic!("The reader in place should be read");
        };

        assert_eq!(records.count(), 1);
        assert!(!source.reconnect_planned());
        drop(waiting);
    }

    /// The check of the reader in place keeps running at the cap, so a table created again is
    /// still refused.
    #[test]
    fn given_replaced_clients_still_waiting_at_the_cap_should_still_check_the_table() {
        let mut table = ScriptedTable::new(0, Some(100), vec![ScriptedPoll::Rows(1)]);
        table.current_table = Some(events_table(2));
        let (mut source, waiting, _) = source_at_the_cap(table, test_config());
        source.state.get_mut().table = Some(events_table(1));
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let Err(error) = runtime.block_on(source.read()) else {
            panic!("A table created again should be refused at the cap");
        };

        assert!(
            matches!(&error, Error::InitError(message) if message.contains("not from table")),
            "unexpected error: {error}"
        );
        drop(waiting);
    }

    #[test]
    fn given_replaced_clients_still_waiting_at_the_cap_when_the_reader_is_silent_should_plan_the_next_check()
     {
        let table = ScriptedTable::new(0, None, vec![ScriptedPoll::Rows(1)]);
        let mut config = test_config();
        config.request_timeout = Some("50ms".to_owned());
        let (source, waiting, due) = source_at_the_cap(table, config);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let Err(error) = runtime.block_on(source.read()) else {
            panic!("A silent reader should fail the check");
        };

        assert!(
            error
                .to_string()
                .contains("did not answer a request for its end offsets and table id"),
            "unexpected error: {error}"
        );
        assert!(
            error
                .to_string()
                .contains("so the connector checks its client again in"),
            "At the cap the next due time checks the client in place: {error}"
        );
        assert!(
            source
                .lock_reconnect_at()
                .is_some_and(|reconnect_at| reconnect_at > due),
            "The next attempt should be planned"
        );
        drop(waiting);
    }

    #[test]
    fn given_replaced_clients_that_let_go_should_not_count() {
        let source = FlussSource::new(1, test_config(), None);
        let waiting: Arc<dyn Send + Sync> = Arc::new(());
        let released: Arc<dyn Send + Sync> = Arc::new(());
        source
            .lock_replaced_clients()
            .extend([Arc::downgrade(&waiting), Arc::downgrade(&released)]);
        drop(released);

        assert_eq!(source.replaced_clients_waiting(), 1);
        assert_eq!(source.lock_replaced_clients().len(), 1);
    }

    /// A coordinator that refuses connections fails the table request at once, which must not
    /// end the check before a silent leader is noticed.
    #[test]
    fn given_table_request_that_fails_fast_should_still_wait_for_the_end_offsets() {
        let mut table = ScriptedTable::new(0, None, vec![ScriptedPoll::Rows(1)]);
        table.current_table = None;
        let mut config = test_config();
        config.request_timeout = Some("50ms".to_owned());
        let source = source_reading(table, config, 0);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let Err(error) = runtime.block_on(source.read()) else {
            panic!("A silent leader should fail the check");
        };

        assert!(
            error
                .to_string()
                .contains("did not answer a request for its end offsets and table id"),
            "unexpected error: {error}"
        );
        assert!(source.reconnect_planned());
    }

    #[test]
    fn given_failed_poll_when_poll_interval_is_longer_should_keep_it() {
        let mut config = test_config();
        config.poll_interval = Some("5s".to_owned());
        let source = FlussSource::new(1, config, None);

        source.read_failed.store(true, Ordering::Release);

        assert_eq!(source.pause_before_poll(), Duration::from_secs(5));
    }

    fn field(name: &str) -> DataField {
        DataField::new(name, DataTypes::int(), None)
    }

    fn source_with_id_column(include_metadata: bool) -> (FlussSource, GenericRow<'static>) {
        let mut config = test_config();
        config.include_metadata = Some(include_metadata);
        let mut source = FlussSource::new(1, config, None);
        source.columns = vec![mapping::Column {
            position: 0,
            field: field("id"),
        }];
        let mut row = GenericRow::new(1);
        row.set_field(0, 7i32);
        (source, row)
    }

    #[test]
    fn given_empty_connection_setting_should_be_rejected() {
        let mut blank_servers = test_config();
        blank_servers.bootstrap_servers.clear();
        let mut blank_database = test_config();
        blank_database.database = "  ".to_owned();
        let mut blank_table = test_config();
        blank_table.table.clear();
        let mut only_commas = test_config();
        only_commas.bootstrap_servers = " , ,".to_owned();

        for (setting, config) in [
            ("bootstrap_servers", blank_servers),
            ("bootstrap_servers", only_commas),
            ("database", blank_database),
            ("table", blank_table),
        ] {
            let source = FlussSource::new(1, config, None);

            let error = source
                .validate_config()
                .expect_err("An empty connection setting should be rejected");

            assert!(
                matches!(&error, Error::InitError(message) if message.contains(setting)),
                "{setting}: {error:?}"
            );
        }
    }

    #[test]
    fn given_empty_columns_should_be_rejected() {
        let mut config = test_config();
        config.columns = Some(Vec::new());
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("An empty projection should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("columns")));
    }

    #[test]
    fn given_repeated_column_should_be_rejected() {
        let mut config = test_config();
        config.columns = Some(vec!["id".to_owned(), "payload".to_owned(), "id".to_owned()]);
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("A repeated column should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("'id'")));
    }

    #[test]
    fn given_zero_poll_interval_and_timeout_should_be_rejected() {
        let mut config = test_config();
        config.poll_interval = Some("0s".to_owned());
        config.poll_timeout = Some("0s".to_owned());
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("A tight poll loop should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("poll_timeout")));
    }

    #[test]
    fn given_zero_request_timeout_should_be_rejected() {
        let mut config = test_config();
        config.request_timeout = Some("0s".to_owned());
        let source = FlussSource::new(1, config, None);

        let error = source
            .validate_config()
            .expect_err("A limit that no request can meet should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("request_timeout")));
    }

    #[test]
    fn given_timeout_above_the_limit_should_be_rejected() {
        // The second value overflows both additions the cap protects.
        for value in ["1day 1ms", "18446744073709551615s"] {
            for field in ["poll_timeout", "request_timeout"] {
                let source = FlussSource::new(1, config_with_timeout(field, value), None);

                let error = source
                    .validate_config()
                    .expect_err("A timeout above the limit should be rejected");

                assert!(
                    matches!(&error, Error::InitError(message) if message.contains(field) && message.contains("1day")),
                    "{field} = {value}: {error}"
                );
            }
        }
    }

    #[test]
    fn given_timeout_at_the_limit_should_be_accepted() {
        for field in ["poll_timeout", "request_timeout"] {
            let source = FlussSource::new(1, config_with_timeout(field, "1day"), None);

            assert!(source.validate_config().is_ok(), "{field}");
        }
    }

    #[test]
    fn given_request_timeout_should_use_it_in_place_of_the_default() {
        let mut config = test_config();
        config.request_timeout = Some("45s".to_owned());

        let source = FlussSource::new(1, config, None);

        assert_eq!(source.request_timeout, Duration::from_secs(45));
    }

    /// A server that takes every connection and never writes back. It runs on the test's
    /// runtime, so the listener and the connections it holds close when the test drops it.
    fn silent_server(runtime: &tokio::runtime::Runtime) -> u16 {
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("Failed to listen");
        let port = listener
            .local_addr()
            .expect("Failed to read the listener's address")
            .port();
        drop(runtime.spawn(async move {
            #[expect(
                clippy::collection_is_never_read,
                reason = "Holding each connection keeps it open without an answer"
            )]
            let mut connections = Vec::new();
            while let Ok((connection, _)) = listener.accept().await {
                connections.push(connection);
            }
        }));
        port
    }

    #[test]
    fn given_reconnect_attempt_without_an_answer_should_keep_the_reader_and_wait_longer() {
        let table = ScriptedTable::new(0, Some(100), vec![ScriptedPoll::Rows(2)]);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        let mut config = test_config();
        config.bootstrap_servers = format!("127.0.0.1:{}", silent_server(&runtime));
        config.request_timeout = Some("300ms".to_owned());
        let source = source_reading(table, config, 0);
        // Four reconnects were planned before, so the next wait is long enough for a slow
        // machine not to reach the attempt after this one.
        source.unanswered.store(4, Ordering::Release);
        *source.lock_reconnect_at() = Some(Instant::now());

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The attempt should get no answer");
        assert!(
            matches!(&error, Error::Connection(message)
                if message.contains("did not answer the new connection within 300ms")
                    && message.ends_with("connects again in 16s")),
            "unexpected error: {error}"
        );

        let records = runtime
            .block_on(source.read())
            .expect("The reader in place should still be read");
        assert_eq!(records.count(), 2);
    }

    #[test]
    fn given_server_that_never_answers_should_fail_to_open_after_the_request_timeout() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        let mut config = test_config();
        config.bootstrap_servers = format!("127.0.0.1:{}", silent_server(&runtime));
        config.request_timeout = Some("300ms".to_owned());
        let mut source = FlussSource::new(1, config, None);

        let opened = runtime.block_on(async { timeout(SILENT_SERVER_LIMIT, source.open()).await });

        let Ok(Err(error)) = opened else {
            panic!("open() should fail by itself, got {opened:?}");
        };
        assert!(
            matches!(&error, Error::Connection(message) if message.contains("did not answer within 300ms")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_short_batch_after_a_full_one_should_read_again_without_pausing() {
        let source = FlussSource::new(1, test_config(), None);
        source.note_read(source.max_poll_records, false);
        source.note_read(1, false);

        assert_eq!(source.pause_before_poll(), Duration::ZERO);

        // The next short batch is not the tail of a full response any more.
        source.note_read(1, false);
        assert_eq!(source.pause_before_poll(), source.poll_interval);
    }

    #[test]
    fn given_short_read_that_leaves_a_bucket_behind_its_end_should_read_again_without_pausing() {
        let source = FlussSource::new(1, test_config(), None);

        source.note_read(1, true);
        assert_eq!(source.pause_before_poll(), Duration::ZERO);

        source.note_read(1, false);
        assert_eq!(source.pause_before_poll(), source.poll_interval);
    }

    #[test]
    fn given_read_without_rows_should_pause_even_behind_a_known_end() {
        let source = FlussSource::new(1, test_config(), None);

        source.note_read(0, true);

        assert_eq!(source.pause_before_poll(), source.poll_interval);
    }

    #[test]
    fn given_bucket_read_short_of_its_end_offset_should_count_as_behind() {
        let end_offsets = HashMap::from([(0, 10), (1, 10)]);

        assert!(is_behind(&end_offsets, HashMap::from([(1, 6)])));
        assert!(is_behind(&end_offsets, HashMap::from([(0, 10), (1, 9)])));
        assert!(!is_behind(&end_offsets, HashMap::from([(0, 10), (1, 10)])));
        // A bucket can be read past the end offset of an older check.
        assert!(!is_behind(&end_offsets, HashMap::from([(0, 12)])));
    }

    #[test]
    fn given_bucket_that_returned_no_rows_should_not_count_as_behind() {
        let end_offsets = HashMap::from([(0, 10), (1, 10)]);

        assert!(!is_behind(&end_offsets, HashMap::new()));
        // Bucket 1 is not known to the last check.
        assert!(!is_behind(
            &HashMap::from([(0, 10)]),
            HashMap::from([(1, 3)])
        ));
    }

    #[test]
    fn given_wide_rows_short_of_the_end_offset_should_read_on_without_pausing_until_the_end() {
        let table = ScriptedTable::new(
            0,
            Some(6),
            vec![ScriptedPoll::Rows(3), ScriptedPoll::Rows(3)],
        );
        let source = source_reading(table, test_config(), 0);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let first = runtime
            .block_on(source.read())
            .expect("The read should work");
        assert_eq!(first.count(), 3);
        assert_eq!(
            source.pause_before_poll(),
            Duration::ZERO,
            "Three rows of six are a backlog, however few rows fit into a response"
        );

        runtime
            .block_on(source.read())
            .expect("The read should work");
        assert_eq!(source.pause_before_poll(), source.poll_interval);

        runtime
            .block_on(source.read())
            .expect("The read should work");
        assert_eq!(source.pause_before_poll(), source.poll_interval);
    }

    #[test]
    fn given_poll_that_fails_after_moving_past_rows_should_read_them_again() {
        let table = ScriptedTable::new(
            5,
            Some(100),
            vec![ScriptedPoll::FailsAfter(3), ScriptedPoll::Rows(2)],
        );
        let source = source_reading(table, test_config(), 5);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The scripted poll should fail");
        assert!(
            matches!(&error, Error::Connection(message) if message.starts_with("failed to poll Apache Fluss")),
            "unexpected error: {error}"
        );

        let records = runtime
            .block_on(source.read())
            .expect("The poll after the rewind should work");
        assert_eq!(
            first_offset(&records),
            Some(5),
            "The rows the failed poll moved past should be read again"
        );
    }

    #[test]
    fn given_failed_poll_with_a_bucket_out_of_range_should_name_it_and_set_it_aside() {
        let mut table = ScriptedTable::new(
            5,
            Some(45),
            vec![ScriptedPoll::FailsAfter(0), ScriptedPoll::FailsAfter(0)],
        );
        table.earliest = Some(20);
        let requests = Arc::clone(&table.requests);
        let source = source_reading(table, test_config(), 5);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        // The second failure stands for the poll that fails on the buffered error of another
        // bucket out of range. It names this bucket again and does not unsubscribe it twice.
        for _ in 0..2 {
            let error = runtime
                .block_on(source.read())
                .err()
                .expect("The scripted poll should fail");

            assert!(
                matches!(&error, Error::Connection(message)
                    if message.contains("The fetching offset 5 is out of range")
                        && message
                            .contains("Out of range: bucket 0 at offset 5 (earliest 20, end 45)")
                        && message.contains("until the saved state is removed")),
                "unexpected error: {error}"
            );
            assert_eq!(*requests.unsubscribed.lock().expect("poisoned"), vec![0]);
        }

        runtime
            .block_on(source.read())
            .expect("The poll without the bucket should work");
        assert!(
            requests.seeks.lock().expect("poisoned").is_empty(),
            "A bucket that is set aside should not be pointed at its offset again"
        );
    }

    #[test]
    fn given_bucket_set_aside_when_the_table_grows_up_to_its_offset_should_read_it_again() {
        let table = ScriptedTable::new(
            50,
            Some(45),
            vec![
                ScriptedPoll::FailsAfter(0),
                ScriptedPoll::Rows(0),
                ScriptedPoll::Rows(2),
            ],
        );
        let (requests, end_offset) = (
            Arc::clone(&table.requests),
            Arc::clone(table.latest.as_ref().expect("an end offset")),
        );
        let mut config = test_config();
        config.request_timeout = Some("50ms".to_owned());
        let source = source_reading(table, config, 50);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        assert!(
            runtime.block_on(source.read()).is_err(),
            "Offset 50 is past the end at 45"
        );
        assert_eq!(*requests.unsubscribed.lock().expect("poisoned"), vec![0]);

        // The next check still finds the bucket short of the offset.
        thread::sleep(Duration::from_millis(60));
        runtime
            .block_on(source.read())
            .expect("The read should work");
        assert!(requests.seeks.lock().expect("poisoned").is_empty());

        end_offset.store(52, Ordering::Release);
        thread::sleep(Duration::from_millis(60));
        let records = runtime
            .block_on(source.read())
            .expect("The read should work");

        assert_eq!(
            *requests.seeks.lock().expect("poisoned"),
            vec![HashMap::from([(0, 50)])]
        );
        assert_eq!(first_offset(&records), Some(50));

        // The bucket is an ordinary one again, so later checks leave its position alone.
        thread::sleep(Duration::from_millis(60));
        runtime
            .block_on(source.read())
            .expect("The read should work");
        assert_eq!(requests.seeks.lock().expect("poisoned").len(), 1);
    }

    #[test]
    fn given_poll_without_an_answer_after_moving_past_rows_should_read_them_again() {
        let table = ScriptedTable::new(
            5,
            Some(100),
            vec![ScriptedPoll::SilentAfter(3), ScriptedPoll::Rows(2)],
        );
        let requests = Arc::clone(&table.requests);
        let mut config = test_config();
        config.poll_timeout = Some("10ms".to_owned());
        config.request_timeout = Some("50ms".to_owned());
        // Far enough ahead that a slow machine does not reach the reconnect.
        config.poll_interval = Some("1h".to_owned());
        let source = source_reading(table, config, 5);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("A poll that never ends should time out");
        assert!(
            matches!(&error, Error::Connection(message)
                if message.contains("did not answer a poll within 60ms")),
            "unexpected error: {error}"
        );

        // The reconnect is not due yet, so the same reader is read again.
        let records = runtime
            .block_on(source.read())
            .expect("The reader in place should still be read");
        assert_eq!(
            *requests.seeks.lock().expect("poisoned"),
            vec![HashMap::from([(0, 5)])]
        );
        assert_eq!(first_offset(&records), Some(5));
    }

    #[test]
    fn given_failed_poll_within_range_should_not_blame_an_offset() {
        let table = ScriptedTable::new(5, Some(45), vec![ScriptedPoll::FailsAfter(0)]);
        let source = source_reading(table, test_config(), 5);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The scripted poll should fail");

        assert!(
            matches!(&error, Error::Connection(message) if !message.contains("Out of range")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_failed_poll_when_the_ranges_cannot_be_read_should_still_report_the_poll() {
        let mut table = ScriptedTable::new(5, Some(45), vec![ScriptedPoll::FailsAfter(0)]);
        table.earliest = None;
        let requests = Arc::clone(&table.requests);
        let source = source_reading(table, test_config(), 5);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The scripted poll should fail");

        assert!(
            matches!(&error, Error::Connection(message)
                if message.contains("The fetching offset 5 is out of range")
                    && !message.contains("Out of range:")),
            "unexpected error: {error}"
        );
        assert!(requests.unsubscribed.lock().expect("poisoned").is_empty());
    }

    #[test]
    fn given_offsets_outside_what_buckets_hold_should_list_those_buckets_in_order() {
        let positions = HashMap::from([(3, 10), (2, 5), (1, 40), (0, 5)]);
        let earliest = HashMap::from([(0, 20), (1, 0), (2, 0), (3, 0)]);
        let latest = HashMap::from([(0, 45), (1, 30), (2, 9), (3, 10)]);

        let outside = out_of_range(&positions, &earliest, &latest);

        assert_eq!(
            outside,
            vec![
                OutOfRange {
                    bucket: 0,
                    offset: 5,
                    earliest: 20,
                    latest: 45
                },
                OutOfRange {
                    bucket: 1,
                    offset: 40,
                    earliest: 0,
                    latest: 30
                },
            ],
            "A bucket at its end and one that still resolves its start are in range"
        );
    }

    /// Plans a reconnect and takes the plan away again, so that the next call makes a new one.
    fn wait_planned(source: &FlussSource) -> Duration {
        let wait = source.plan_reconnect();
        *source.lock_reconnect_at() = None;
        wait
    }

    #[test]
    fn given_reconnects_planned_without_an_answer_should_double_the_wait() {
        let source = FlussSource::new(1, test_config(), None);

        for seconds in [1, 2, 4, 8] {
            assert_eq!(wait_planned(&source), Duration::from_secs(seconds));
        }
        source.unanswered.store(8, Ordering::Release);
        assert_eq!(wait_planned(&source), Duration::from_secs(256));
        assert_eq!(wait_planned(&source), MAX_WAIT_BEFORE_RECONNECT);
        source.unanswered.store(u32::MAX, Ordering::Release);
        assert_eq!(wait_planned(&source), MAX_WAIT_BEFORE_RECONNECT);
    }

    #[test]
    fn given_poll_interval_above_the_longest_wait_should_keep_it_before_connecting_again() {
        let mut config = test_config();
        config.poll_interval = Some("10m".to_owned());
        let source = FlussSource::new(1, config, None);

        assert_eq!(wait_planned(&source), Duration::from_secs(600));
        assert_eq!(wait_planned(&source), Duration::from_secs(600));
    }

    #[test]
    fn given_planned_reconnect_when_more_requests_get_no_answer_should_keep_its_time() {
        let source = FlussSource::new(1, test_config(), None);

        assert_eq!(source.plan_reconnect(), Duration::from_secs(1));
        let planned = *source.lock_reconnect_at();

        assert_eq!(source.plan_reconnect(), Duration::from_secs(1));
        assert_eq!(*source.lock_reconnect_at(), planned);
        assert_eq!(source.unanswered.load(Ordering::Acquire), 1);
    }

    #[test]
    fn given_request_without_an_answer_should_plan_a_reconnect_and_say_when() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        let unanswered = || {
            runtime
                .block_on(source.answered(
                    "a request",
                    Duration::from_millis(10),
                    std::future::pending::<()>(),
                ))
                .expect_err("A request that never ends should time out")
        };

        for wait in ["in 1s", "in 2s"] {
            let error = unanswered();
            assert!(
                matches!(&error, Error::Connection(message)
                    if message.ends_with(&format!("connects again {wait}"))),
                "unexpected error: {error}"
            );
            assert!(
                !source.take_due_reconnect(),
                "The reconnect is planned for later, not at once"
            );
            *source.lock_reconnect_at() = None;
        }

        *source.lock_reconnect_at() = Some(Instant::now());
        let error = unanswered();
        assert!(
            matches!(&error, Error::Connection(message)
                if message.ends_with("connects again at the next poll")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_reconnect_that_is_not_due_should_be_left_in_place() {
        let source = FlussSource::new(1, test_config(), None);

        assert!(!source.take_due_reconnect());
        source.plan_reconnect();
        assert!(!source.take_due_reconnect());
        assert!(source.reconnect_planned());

        *source.lock_reconnect_at() = Some(Instant::now());
        assert!(source.take_due_reconnect());
        assert!(!source.reconnect_planned());
    }

    #[test]
    fn given_cluster_that_answers_should_start_the_wait_before_reconnect_over() {
        let table = ScriptedTable::new(0, Some(0), Vec::new());
        let source = source_reading(table, test_config(), 0);
        source.unanswered.store(4, Ordering::Release);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        runtime
            .block_on(source.read())
            .expect("The read should work");

        assert_eq!(source.unanswered.load(Ordering::Acquire), 0);
    }

    #[test]
    fn given_leader_that_does_not_answer_should_plan_a_reconnect_and_keep_reading_until_then() {
        let table = ScriptedTable::new(0, None, vec![ScriptedPoll::Rows(1)]);
        let mut config = test_config();
        config.request_timeout = Some("50ms".to_owned());
        // Far enough ahead that a slow machine does not reach the reconnect.
        config.poll_interval = Some("1h".to_owned());
        let source = source_reading(table, config, 0);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The first check of a reader should not get an answer");
        assert!(
            matches!(&error, Error::Connection(message)
                if message.contains("did not answer a request for its end offsets and table id within 50ms")),
            "unexpected error: {error}"
        );
        assert_eq!(source.unanswered.load(Ordering::Acquire), 1);
        assert!(
            source.reconnect_planned() && !source.take_due_reconnect(),
            "The client should be due for replacement later"
        );

        // Buckets whose servers answer are still read, without asking for the end offsets
        // again, which would wait out the limit once more.
        let records = runtime
            .block_on(source.read())
            .expect("The reader in place should still be read");
        assert_eq!(records.count(), 1);
    }

    /// The pause after a failed read is `poll_interval`, so with one past the longest wait the
    /// reconnect is always due by the next read. Each read after a failed attempt still polls the
    /// scanner in place, so the buckets that answer are read between the attempts.
    #[test]
    fn given_long_poll_interval_when_attempts_get_no_answer_should_poll_between_them() {
        let table = ScriptedTable::new(0, None, vec![ScriptedPoll::Rows(1), ScriptedPoll::Rows(2)]);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        let mut config = test_config();
        config.bootstrap_servers = format!("127.0.0.1:{}", silent_server(&runtime));
        config.request_timeout = Some("50ms".to_owned());
        config.poll_interval = Some("10m".to_owned());
        let source = source_reading(table, config, 0);
        let come_due = || *source.lock_reconnect_at() = Some(Instant::now());

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The first check of a reader should not get an answer");
        assert!(
            error
                .to_string()
                .contains("did not answer a request for its end offsets"),
            "unexpected error: {error}"
        );
        come_due();
        let records = runtime
            .block_on(source.read())
            .expect("The read after the failed check should poll the scanner");
        assert_eq!(records.count(), 1);

        let error = runtime
            .block_on(source.read())
            .err()
            .expect("The read after the poll should connect again");
        assert!(
            error
                .to_string()
                .contains("did not answer the new connection"),
            "unexpected error: {error}"
        );
        come_due();
        let records = runtime
            .block_on(source.read())
            .expect("The read after the failed connection should poll the scanner");
        assert_eq!(records.count(), 2);
    }

    /// The read after a failed attempt polls the scanner, and no pause after it runs past the
    /// reconnect that is planned. A failed read still pauses at least the minimum, and a refusal,
    /// which no reconnect clears, the whole pause.
    #[test]
    fn given_planned_reconnect_should_pause_no_longer_than_until_then() {
        let mut config = test_config();
        config.poll_interval = Some("10m".to_owned());
        let source = FlussSource::new(1, config, None);
        assert_eq!(source.pause_before_poll(), source.poll_interval);

        *source.lock_reconnect_at() = Some(Instant::now() + Duration::from_secs(60));
        let pause = source.pause_before_poll();
        assert!(
            pause <= Duration::from_secs(60) && pause > Duration::from_secs(50),
            "The pause should end at the reconnect, got {pause:?}"
        );

        *source.lock_reconnect_at() = Some(Instant::now());
        assert_eq!(source.pause_before_poll(), Duration::ZERO);

        source.read_failed.store(true, Ordering::Release);
        assert_eq!(source.pause_before_poll(), MIN_PAUSE_AFTER_FAILED_POLL);

        source
            .refusal
            .set("refused".to_owned())
            .expect("No refusal should be set yet");
        assert_eq!(source.pause_before_poll(), source.pause_after_failure());
    }

    #[test]
    fn given_empty_read_after_a_full_batch_should_pause() {
        let source = FlussSource::new(1, test_config(), None);
        source.note_read(source.max_poll_records, false);
        source.note_read(0, false);

        assert_eq!(source.pause_before_poll(), source.poll_interval);
    }

    #[test]
    fn given_no_saved_offsets_should_start_untracked_buckets_as_configured() {
        let restored = HashMap::new();

        for configured in [
            StartingOffset::Earliest,
            StartingOffset::Latest,
            StartingOffset::Explicit(7),
        ] {
            assert_eq!(
                start_for_untracked_buckets(configured, &restored),
                configured
            );
        }
    }

    #[test]
    fn given_saved_offsets_should_start_a_bucket_they_do_not_hold_at_its_beginning() {
        let restored = HashMap::from([(0, 42)]);

        for configured in [
            StartingOffset::Earliest,
            StartingOffset::Latest,
            StartingOffset::Explicit(7),
        ] {
            assert_eq!(
                start_for_untracked_buckets(configured, &restored),
                StartingOffset::Earliest
            );
        }
    }

    /// Nothing answers at the bootstrap address, so a poll that connected would be seen there.
    #[test]
    fn given_refusal_should_fail_later_polls_without_connecting() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to listen");
        listener
            .set_nonblocking(true)
            .expect("Failed to make the listener non-blocking");
        let port = listener
            .local_addr()
            .expect("Failed to read the listener's address")
            .port();
        let mut config = test_config();
        config.bootstrap_servers = format!("127.0.0.1:{port}");
        let source = FlussSource::new(1, config, None);
        *source.lock_reconnect_at() = Some(Instant::now());
        source
            .remember_refusal(Err(Error::InitError("the table changed".to_owned())))
            .expect_err("The refusal should be passed on");
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        for _ in 0..2 {
            let error = runtime
                .block_on(source.read())
                .err()
                .expect("A refused source should not read");
            assert!(
                matches!(&error, Error::InitError(message) if message == "the table changed"),
                "unexpected error: {error}"
            );
        }

        let accepted = listener.accept();
        assert!(
            matches!(&accepted, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "The source should not have connected, got {accepted:?}"
        );
    }

    #[test]
    fn given_error_that_a_retry_can_clear_should_not_be_remembered() {
        let source = FlussSource::new(1, test_config(), None);

        source
            .remember_refusal(Err(Error::Connection("the cluster is away".to_owned())))
            .expect_err("The error should be passed on");
        source
            .remember_refusal(Ok(()))
            .expect("A passed check should stay passed");

        assert!(source.refusal.get().is_none());
    }

    fn opened_columns(fields: &[DataField]) -> Vec<mapping::Column> {
        fields
            .iter()
            .cloned()
            .enumerate()
            .map(|(position, field)| mapping::Column { position, field })
            .collect()
    }

    #[test]
    fn given_column_added_since_open_should_keep_the_opened_columns_usable() {
        let table_path = TablePath::new("analytics", "events");
        let opened = opened_columns(&[field("id"), field("amount")]);

        for current in [
            RowType::new(vec![field("id"), field("amount")]),
            RowType::new(vec![field("id"), field("amount"), field("added")]),
        ] {
            ensure_same_columns(&opened, &current, &table_path)
                .expect("The opened columns are still in place");
        }
    }

    #[test]
    fn given_opened_column_that_changed_should_refuse_the_new_scanner() {
        let table_path = TablePath::new("analytics", "events");
        let opened = opened_columns(&[field("id"), field("amount")]);

        for (reason, current) in [
            ("dropped", RowType::new(vec![field("id")])),
            ("renamed", RowType::new(vec![field("id"), field("total")])),
            (
                "of another type",
                RowType::new(vec![
                    field("id"),
                    DataField::new("amount", DataTypes::string(), None),
                ]),
            ),
            (
                "moved",
                RowType::new(vec![field("added"), field("id"), field("amount")]),
            ),
        ] {
            let error = ensure_same_columns(&opened, &current, &table_path)
                .expect_err("A changed column should be refused");

            assert!(
                matches!(&error, Error::InitError(message) if message.contains("changed since the connector opened")),
                "column {reason}: unexpected error: {error}"
            );
        }
    }

    #[test]
    fn given_zero_poll_interval_with_a_server_wait_should_be_accepted() {
        let mut config = test_config();
        config.poll_interval = Some("0s".to_owned());
        let source = FlussSource::new(1, config, None);

        assert!(source.validate_config().is_ok());
    }

    #[test]
    fn given_saved_offset_for_a_bucket_the_table_no_longer_has_should_drop_it() {
        let tracked = HashMap::from([(0, 42), (5, 9)]);

        let starts = HashMap::from([(1, 0)]);

        let offsets = start_offsets(2, &tracked, &starts, &events_path())
            .expect("Every bucket should have an offset");

        assert_eq!(offsets, HashMap::from([(0, 42), (1, 0)]));
    }

    #[test]
    fn given_projected_columns_should_resolve_positions_in_the_requested_order() {
        let row_type = RowType::new(vec![field("id"), field("payload"), field("amount")]);
        let columns = vec!["amount".to_owned(), "id".to_owned()];

        let indices = projection_indices(&row_type, &columns, &TablePath::new("db", "events"))
            .expect("Known columns should resolve");

        assert_eq!(indices, vec![2, 0]);
    }

    #[test]
    fn given_unknown_projected_column_should_be_rejected() {
        let row_type = RowType::new(vec![field("id")]);
        let columns = vec!["missing".to_owned()];

        let error = projection_indices(&row_type, &columns, &TablePath::new("db", "events"))
            .expect_err("An unknown column should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("'missing'")));
    }

    #[test]
    fn given_include_metadata_should_add_bucket_offset_and_timestamp() {
        let (source, row) = source_with_id_column(true);

        let message = source
            .build_message(2, 41, 1_700_000_000_123, &row, INITIAL_PAYLOAD_CAPACITY)
            .expect("The row should build");

        let payload: Value =
            serde_json::from_slice(&message.payload).expect("The payload should be JSON");
        assert_eq!(
            payload,
            serde_json::json!({
                "id": 7,
                "_fluss_bucket": 2,
                "_fluss_offset": 41,
                "_fluss_timestamp": 1_700_000_000_123_i64,
            })
        );
        assert_eq!(message.id, Some(message_id(2, 41)));
        assert_eq!(message.origin_timestamp, Some(1_700_000_000_123_000));
    }

    #[test]
    fn given_metadata_left_off_should_emit_only_the_columns() {
        let (source, row) = source_with_id_column(false);

        let message = source
            .build_message(2, 41, 1_700_000_000_123, &row, INITIAL_PAYLOAD_CAPACITY)
            .expect("The row should build");

        let payload: Value =
            serde_json::from_slice(&message.payload).expect("The payload should be JSON");
        assert_eq!(payload, serde_json::json!({ "id": 7 }));
    }

    #[test]
    fn given_column_under_the_metadata_prefix_should_be_rejected() {
        let fields = [field("id"), field("_fluss_offset")];

        let error = ensure_no_metadata_collision(&fields)
            .expect_err("A column under the reserved prefix should be rejected");

        assert!(matches!(error, Error::InitError(message) if message.contains("_fluss_offset")));
    }

    #[test]
    fn given_columns_outside_the_metadata_prefix_should_be_accepted() {
        let fields = [field("id"), field("fluss_offset")];

        assert!(ensure_no_metadata_collision(&fields).is_ok());
    }

    #[test]
    fn metadata_fields_should_sit_under_the_reserved_prefix() {
        for name in [METADATA_BUCKET, METADATA_OFFSET, METADATA_TIMESTAMP] {
            assert!(name.starts_with(METADATA_PREFIX), "{name}");
        }
    }

    #[test]
    fn given_polled_rows_that_were_all_skipped_should_still_stage_the_offsets_past_them() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 42)], 42);

            let (candidate, persisted) = source
                .stage_batch_state(HashMap::from([(0, 45)]), 0, 3)
                .await
                .expect("A batch of skipped rows should stage")
                .expect("Offsets past skipped rows should be staged");

            let persisted = persisted
                .deserialize::<State>(CONNECTOR_NAME, 1)
                .expect("The staged state should decode");
            assert_eq!(persisted.bucket_offsets.get(&0), Some(&45));
            assert_eq!(persisted.messages_produced, 42);
            assert_eq!(candidate.rows_skipped, 3);
        });
    }

    #[test]
    fn given_poll_before_open_should_fail() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");

        let Err(error) = runtime.block_on(source.poll()) else {
            panic!("A source that was never opened should not poll");
        };

        assert!(
            matches!(&error, Error::InitError(message) if message.contains("before it was opened")),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn given_batch_result_when_nothing_is_staged_should_change_nothing() {
        let source = FlussSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 42)], 42);
            source.start_offsets_unsaved.store(true, Ordering::Release);

            for result in [SourceBatchResult::Ack, SourceBatchResult::Nack] {
                source
                    .on_batch_result(result)
                    .await
                    .expect("The batch result should be applied");

                let state = source.state.lock().await;
                assert_eq!(state.bucket_offsets, HashMap::from([(0, 42)]));
                assert_eq!(state.messages_produced, 42);
                assert!(source.replay.lock().await.is_none());
                assert!(source.start_offsets_unsaved.load(Ordering::Acquire));
            }
        });
    }

    #[test]
    fn given_batch_rejected_several_times_should_send_the_same_rows_each_time() {
        let (source, _) = source_with_id_column(true);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 10)], 10);
            let summary = |messages: &[ProducedMessage]| {
                messages
                    .iter()
                    .map(|message| (message.id, message.payload.clone()))
                    .collect::<Vec<_>>()
            };

            let (rejected, _) = source
                .build_batch(scan_records(0, 10, &[1, 2, 3]))
                .await
                .expect("The batch should build");
            for _ in 0..3 {
                source
                    .on_batch_result(SourceBatchResult::Nack)
                    .await
                    .expect("NACK should be applied");
                let replayed = source
                    .poll()
                    .await
                    .expect("The rejected rows should be polled again");
                assert_eq!(summary(&replayed.messages), summary(&rejected));
                let committed = source.state.lock().await;
                assert_eq!(committed.bucket_offsets.get(&0), Some(&10));
                assert_eq!(committed.messages_produced, 10);
            }

            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");
            let committed = source.state.lock().await;
            assert_eq!(committed.bucket_offsets.get(&0), Some(&13));
            assert_eq!(committed.messages_produced, 13);
            assert!(source.replay.lock().await.is_none());
        });
    }

    #[test]
    fn given_rows_of_several_buckets_should_stage_the_next_offset_of_each() {
        let (source, _) = source_with_id_column(true);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 10), (1, 20), (2, 30)], 0);

            let (messages, persisted) = source
                .build_batch(scan_records_in(&[
                    (0, 10, vec![1, 2]),
                    (2, 30, vec![3, 4, 5]),
                ]))
                .await
                .expect("The batch should build");

            let positions: HashSet<(i64, i64)> = messages
                .iter()
                .map(|message| {
                    let payload: Value = serde_json::from_slice(&message.payload)
                        .expect("The payload should be JSON");
                    let bucket = payload[METADATA_BUCKET]
                        .as_i64()
                        .expect("The bucket should be a number");
                    let offset = payload[METADATA_OFFSET]
                        .as_i64()
                        .expect("The offset should be a number");
                    assert_eq!(message.id, Some(message_id(bucket as i32, offset)));
                    (bucket, offset)
                })
                .collect();
            assert_eq!(
                positions,
                HashSet::from([(0, 10), (0, 11), (2, 30), (2, 31), (2, 32)])
            );
            let persisted = persisted
                .and_then(|state| state.deserialize::<State>(CONNECTOR_NAME, 1))
                .expect("A batch with rows should carry state");
            assert_eq!(
                persisted.bucket_offsets,
                HashMap::from([(0, 12), (1, 20), (2, 33)])
            );
            assert_eq!(persisted.messages_produced, 5);
        });
    }

    #[test]
    fn given_row_that_cannot_be_converted_between_good_rows_should_skip_only_that_row() {
        let row_type = RowType::new(vec![
            field("id"),
            DataField::new("day", DataTypes::date(), None),
        ]);
        let mut source = FlussSource::new(1, test_config(), None);
        source.columns = row_type
            .fields()
            .iter()
            .enumerate()
            .map(|(position, field)| mapping::Column {
                position,
                field: field.clone(),
            })
            .collect();
        let rows: Vec<GenericRow> = [(0, 19_782), (1, i32::MAX), (2, 19_783)]
            .into_iter()
            .map(|(id, days)| {
                let mut row = GenericRow::new(2);
                row.set_field(0, id);
                row.set_field(1, Date::new(days));
                row
            })
            .collect();
        let records = ScanRecords::new(HashMap::from([(
            TableBucket::new(1, 0),
            bucket_records(&row_type, 5, &rows),
        )]));

        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            *source.state.lock().await = state_with(&[(0, 5)], 5);

            let (messages, persisted) = source
                .build_batch(records)
                .await
                .expect("The batch should build");

            let ids: Vec<Option<u128>> = messages.iter().map(|message| message.id).collect();
            assert_eq!(
                ids,
                vec![Some(message_id(0, 5)), Some(message_id(0, 7))],
                "The rows around the unconvertible one should be kept"
            );
            let persisted = persisted
                .and_then(|state| state.deserialize::<State>(CONNECTOR_NAME, 1))
                .expect("A batch with rows should carry state");
            assert_eq!(persisted.bucket_offsets, HashMap::from([(0, 8)]));
            assert_eq!(persisted.messages_produced, 7);

            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");
            assert_eq!(source.state.lock().await.rows_skipped, 1);
        });
    }

    /// Each of these would otherwise start over from `starting_offset`.
    #[test]
    fn given_state_that_does_not_fit_the_layout_should_refuse_to_open() {
        let mut complete = state_with(&[(0, 42)], 500);
        complete.table = Some(events_table(3));
        let complete = rmp_serde::to_vec(&complete).expect("Failed to serialize state");
        let without_table = rmp_serde::to_vec(&(HashMap::from([(0i32, 42i64)]), 500u64))
            .expect("Failed to serialize state");
        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");

        for (case, bytes) in [
            ("empty", Vec::new()),
            ("cut short", complete[..complete.len() / 2].to_vec()),
            ("without the table", without_table),
        ] {
            let mut source = FlussSource::new(1, test_config(), Some(ConnectorState(bytes)));

            let error = runtime
                .block_on(source.open())
                .expect_err("A state that does not decode should keep the source from opening");

            assert!(
                matches!(&error, Error::InitError(message) if message.contains("cannot be decoded")),
                "{case}: {error}"
            );
        }
    }

    /// Offsets without a table could have been read from another one, and `ensure_same_table`
    /// has nothing to compare. A state without offsets would take `starting_offset` again, and a
    /// negative offset is no position.
    #[test]
    fn given_saved_state_without_a_table_or_usable_offsets_should_refuse_to_open() {
        let runtime = tokio::runtime::Runtime::new().expect("Failed to build runtime");
        for (case, offsets, table) in [
            ("without a table", vec![(0, 42)], None),
            ("without offsets", Vec::new(), Some(events_table(3))),
            (
                "with a negative offset",
                vec![(0, 42), (1, -2)],
                Some(events_table(3)),
            ),
        ] {
            let saved = State {
                bucket_offsets: offsets.into_iter().collect(),
                messages_produced: 500,
                table,
                rows_skipped: 0,
            };
            let bytes = rmp_serde::to_vec(&saved).expect("Failed to serialize state");
            let mut source = FlussSource::new(1, test_config(), Some(ConnectorState(bytes)));

            let error = runtime
                .block_on(source.open())
                .expect_err("The saved state should keep the source from opening");

            assert!(
                matches!(&error, Error::InitError(message)
                    if message.contains("does not name its table or holds no usable offsets")),
                "{case}: {error}"
            );
        }
    }

    #[test]
    fn given_largest_bucket_and_offset_should_keep_both_in_the_message_id() {
        let id = message_id(i32::MAX, i64::MAX);

        assert_eq!(id >> 127, 1);
        assert_eq!((id >> 64) as u32, i32::MAX as u32);
        assert_eq!(id as u64, i64::MAX as u64);
        assert_ne!(message_id(1, 0), message_id(0, i64::MAX));
    }

    #[test]
    fn given_timestamp_too_large_for_microseconds_should_leave_the_origin_timestamp_unset() {
        let largest = (u64::MAX / MICROS_PER_MILLI) as i64;

        assert_eq!(
            origin_timestamp_micros(largest),
            Some(largest as u64 * MICROS_PER_MILLI)
        );
        assert_eq!(origin_timestamp_micros(largest + 1), None);
        assert_eq!(origin_timestamp_micros(i64::MAX), None);
        assert_eq!(origin_timestamp_micros(i64::MIN), None);
    }

    /// The shipped configurations are what users copy, so each has to pass the same checks as
    /// a configuration the runtime hands over.
    #[test]
    fn given_shipped_configurations_should_deserialize_and_validate() {
        for (name, raw) in [
            ("config.toml", include_str!("../config.toml")),
            (
                "example_config/fluss_source.toml",
                include_str!("../../../runtime/example_config/connectors/fluss_source.toml"),
            ),
        ] {
            let document: toml::Value =
                toml::from_str(raw).unwrap_or_else(|error| panic!("{name} must parse: {error}"));
            let plugin_config = document
                .get("plugin_config")
                .unwrap_or_else(|| panic!("{name} must carry a plugin_config table"))
                .clone();
            let config: FlussSourceConfig = plugin_config
                .try_into()
                .unwrap_or_else(|error| panic!("{name} plugin_config must deserialize: {error}"));

            FlussSource::new(1, config, None)
                .validate_config()
                .unwrap_or_else(|error| panic!("{name} must pass validation: {error}"));
        }
    }

    fn connection_settings() -> Value {
        serde_json::json!({
            "bootstrap_servers": "localhost:9123",
            "database": "analytics",
            "table": "events",
        })
    }

    #[test]
    fn given_only_the_connection_settings_should_use_the_defaults() {
        let config: FlussSourceConfig = serde_json::from_value(connection_settings())
            .expect("The connection settings alone should deserialize");

        let source = FlussSource::new(1, config, None);

        assert_eq!(source.poll_interval, DEFAULT_POLL_INTERVAL);
        assert_eq!(source.poll_timeout, DEFAULT_POLL_TIMEOUT);
        assert_eq!(source.request_timeout, DEFAULT_REQUEST_TIMEOUT);
        assert_eq!(
            source.max_poll_records,
            Config::default().scanner_log_max_poll_records
        );
        assert!(!source.include_metadata);
        assert!(!source.client_config(&[]).is_sasl_enabled());
        assert!(matches!(
            source.validate_config(),
            Ok(StartingOffset::Earliest)
        ));
    }

    #[test]
    fn given_missing_connection_setting_should_fail_to_deserialize() {
        for missing in ["bootstrap_servers", "database", "table"] {
            let mut config = connection_settings();
            config
                .as_object_mut()
                .expect("The settings should be an object")
                .remove(missing);

            assert!(
                serde_json::from_value::<FlussSourceConfig>(config).is_err(),
                "{missing}"
            );
        }
    }

    /// The SDK logs the parse error of the configuration, which it reads with `from_str`.
    #[test]
    fn given_sasl_password_that_is_not_a_string_should_fail_without_quoting_it() {
        for password in [
            serde_json::json!(918_273_645),
            serde_json::json!(-918_273_645),
            serde_json::json!(9182.7365),
            serde_json::json!(true),
        ] {
            let mut config = connection_settings();
            config["sasl_username"] = Value::from("iggy");
            config["sasl_password"] = password.clone();

            let error = serde_json::from_str::<FlussSourceConfig>(&config.to_string())
                .expect_err("A password that is not a string should be rejected")
                .to_string();

            assert!(error.contains("sasl_password must be a string"), "{error}");
            assert!(!error.contains(&password.to_string()), "{error}");
        }
    }

    #[test]
    fn given_sasl_password_string_should_deserialize() {
        let mut config = connection_settings();
        config["sasl_username"] = Value::from("iggy");
        config["sasl_password"] = Value::from("918273645");

        let config: FlussSourceConfig = serde_json::from_str(&config.to_string())
            .expect("A string password should deserialize");

        assert_eq!(
            config
                .sasl_password
                .as_ref()
                .map(ExposeSecret::expose_secret),
            Some("918273645")
        );
    }

    #[test]
    fn given_setting_of_the_wrong_type_should_fail_to_deserialize() {
        for (setting, value) in [
            ("starting_offset", serde_json::json!(1.5)),
            ("starting_offset", serde_json::json!(true)),
            ("starting_offset", serde_json::json!(u64::MAX)),
            ("batch_size", serde_json::json!(-1)),
            ("batch_size", serde_json::json!("many")),
            ("batch_size", serde_json::json!(u64::MAX)),
            ("columns", serde_json::json!("id")),
            ("include_metadata", serde_json::json!("yes")),
        ] {
            let mut config = connection_settings();
            config[setting] = value.clone();

            assert!(
                serde_json::from_value::<FlussSourceConfig>(config).is_err(),
                "{setting} = {value}"
            );
        }
    }
}
