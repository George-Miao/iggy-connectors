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

//! Streams Oracle changes from an `XStream` outbound server.

mod config;
mod event;
mod oci;
mod state;
mod stream;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use iggy_common::{HeaderKey, HeaderValue};
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source, source_connector,
};
use tokio::sync::{Mutex, oneshot};
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, warn};

pub use config::OracleSourceConfig;
use config::Settings;
use event::{StagedMessage, build_message};
use oci::{Client, Session};
use state::{STATE_VERSION, State};
use stream::{Change, Drained, LcrStream, Limits, StreamError, TableFilter, drain_batch};

source_connector!(OracleSource);

const CONNECTOR_NAME: &str = "Oracle source";
const HEADER_TABLE: &str = "table";
const HEADER_OPERATION: &str = "op";
/// A receive blocked on a dead connection never ends, so `close` stops waiting for it after this long. The limit is
/// above the detach drain limit of the session, so a receive that is merely finishing is still awaited.
const CLOSE_WAIT_TIMEOUT: Duration = Duration::from_secs(30);
type BoxedStream = Box<dyn LcrStream>;

/// Stages committed Oracle changes until the runtime acknowledges the batch.
pub struct OracleSource {
    id: u32,
    config: Arc<OracleSourceConfig>,
    settings: Result<Settings, Error>,
    filter: Arc<TableFilter>,
    state: Mutex<State>,
    /// A saved state was handed over but could not be decoded, so `state` is a fresh one.
    state_unreadable: bool,
    staged: Mutex<Option<Staged>>,
    session: Arc<Mutex<Option<BoxedStream>>>,
    /// Held by a receive task for as long as it runs, even when the poll that started it was cancelled, so that
    /// `close` can wait for it.
    receiving: Arc<Mutex<()>>,
    fatal: Mutex<Option<Error>>,
    receive_failures: AtomicU32,
    close_wait: Duration,
    client: Option<Arc<Client>>,
}

impl std::fmt::Debug for OracleSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OracleSource")
            .field("id", &self.id)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// A batch handed to the runtime and not yet acknowledged. It is kept so that a NACK can send the same batch again
/// without detaching from the outbound server, which would restart the server's capture pipeline.
struct Staged {
    messages: Vec<StagedMessage>,
    candidate: State,
    /// The state to save, present only when the batch moves the position. A batch that ends inside a transaction
    /// leaves the saved position where it is, so the runtime has nothing new to write.
    persisted: Option<Vec<u8>>,
    commit_position: Option<Vec<u8>>,
}

impl OracleSource {
    /// Restores the last acknowledged position, or starts at the outbound server position.
    #[must_use]
    pub fn new(id: u32, config: OracleSourceConfig, state: Option<ConnectorState>) -> Self {
        let state_given = state.is_some();
        let restored = state
            .and_then(|stored| stored.deserialize::<State>(CONNECTOR_NAME, id))
            .inspect(|restored| {
                info!(
                    "Restored state for {CONNECTOR_NAME} ID: {id}, server: {}, position: {}",
                    restored.server_name,
                    restored
                        .last_acked_position
                        .as_deref()
                        .map_or_else(|| "none".to_owned(), hex::encode_upper)
                );
            });
        let fresh = State::new(&config.outbound_server);
        Self {
            id,
            state_unreadable: state_given && restored.is_none(),
            settings: config.settings(),
            filter: Arc::new(TableFilter::new(config.tables.as_deref().unwrap_or(&[]))),
            state: Mutex::new(restored.unwrap_or(fresh)),
            config: Arc::new(config),
            staged: Mutex::new(None),
            session: Arc::new(Mutex::new(None)),
            receiving: Arc::new(Mutex::new(())),
            fatal: Mutex::new(None),
            receive_failures: AtomicU32::new(0),
            close_wait: CLOSE_WAIT_TIMEOUT,
            client: None,
        }
    }

    fn settings(&self) -> Result<&Settings, Error> {
        self.settings.as_ref().map_err(Clone::clone)
    }

    /// A fresh state always passes, so only a restored or an undecodable one can fail.
    fn validate_state(&mut self) -> Result<(), Error> {
        if self.state_unreadable {
            if !self.settings()?.allow_position_reset {
                return Err(Error::InitError(
                    "the saved state cannot be decoded. Set allow_position_reset = true to start from the \
                     outbound server's own position, which replays everything after its processed low position"
                        .to_owned(),
                ));
            }
            warn!(
                "The saved state of {CONNECTOR_NAME} ID: {} cannot be decoded, starting from the outbound server's position",
                self.id
            );
        }
        let state = self.state.get_mut();
        if state.version != STATE_VERSION {
            return Err(Error::InitError(format!(
                "saved state has version {}, this connector reads version {STATE_VERSION}",
                state.version
            )));
        }
        if state.server_name != self.config.outbound_server {
            return Err(Error::InitError(format!(
                "saved state belongs to outbound server {}, but {} is configured",
                state.server_name, self.config.outbound_server
            )));
        }
        Ok(())
    }

    #[expect(
        clippy::significant_drop_in_scrutinee,
        reason = "The slot stays locked until the session is taken"
    )]
    async fn take_session(&self) -> Result<BoxedStream, Error> {
        if let Some(session) = self.session.lock().await.take() {
            return Ok(session);
        }
        self.connect().await
    }

    /// A saved position below the server's processed low position stops the connector, because resuming from the
    /// server's own start skips the changes in between. `allow_position_reset` accepts that skip.
    /// Every other failure is retried with a backoff, because a restarting database, a stale session or a stopped
    /// outbound server all clear by themselves. A rejected login is not retried: it cannot succeed and can lock the
    /// account.
    async fn connect(&self) -> Result<BoxedStream, Error> {
        let settings = self.settings()?;
        let Some(client) = &self.client else {
            return Err(Error::InitError("the source is not open".to_owned()));
        };
        let (mut position, database) = {
            let state = self.state.lock().await;
            (
                state.last_acked_position.clone(),
                state.source_database.clone(),
            )
        };
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let (client, config, from, database) = (
                Arc::clone(client),
                Arc::clone(&self.config),
                position.clone(),
                database.clone(),
            );
            let outcome = blocking("attach", move || {
                Session::connect(client, &config, from.as_deref(), database.as_deref())
            })
            .await?;
            let error = match outcome {
                Ok(session) => return Ok(Box::new(session)),
                Err(error) => error,
            };
            if error.is_position_below_low_position() && position.is_some() {
                if !settings.allow_position_reset {
                    return Err(Error::Connection(format!(
                        "the saved position is below the processed low position of the outbound server, so the \
                         changes in between are no longer available. Set allow_position_reset = true to resume \
                         from the server's position and skip them: {error}"
                    )));
                }
                warn!(
                    "Saved position is below the processed low position of {CONNECTOR_NAME} ID: {}, \
                     resuming from the server's position: {error}",
                    self.id
                );
                position = None;
                continue;
            }
            if !error.is_login_rejected() && attempt < settings.max_reattach_attempts {
                warn!(
                    "Attach attempt {attempt} of {CONNECTOR_NAME} ID: {} failed, retrying in {:?}: {error}",
                    self.id, settings.reattach_backoff
                );
                sleep(settings.reattach_backoff).await;
                continue;
            }
            return Err(Error::Connection(error.to_string()));
        }
    }

    async fn stage(&self, drained: Drained) -> Result<ProducedMessages, Error> {
        let Drained {
            changes,
            last_commit,
            ..
        } = drained;
        if changes.is_empty() && last_commit.is_none() {
            return Ok(produced(Vec::new(), None));
        }
        let first_database = changes.first().map(|change| match change {
            Change::Row(row) => row.source_database.clone(),
            Change::Ddl(ddl) => ddl.source_database.clone(),
        });
        let messages = changes
            .into_iter()
            .map(build_message)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| Error::Serialization(format!("failed to build a message: {error}")))?;
        let mut candidate = self.state.lock().await.clone();
        candidate.messages_produced += messages.len() as u64;
        if candidate.source_database.is_none() {
            candidate.source_database = first_database;
        }
        if let Some(position) = &last_commit {
            candidate.last_acked_position = Some(position.clone());
        }
        let persisted = match &last_commit {
            Some(_) => Some(
                ConnectorState::serialize(&candidate, CONNECTOR_NAME, self.id)
                    .ok_or_else(|| {
                        Error::Serialization("failed to serialize source state".to_owned())
                    })?
                    .0,
            ),
            None => None,
        };
        let staged = Staged {
            messages,
            candidate,
            persisted,
            commit_position: last_commit,
        };
        let batch = staged.to_produced();
        *self.staged.lock().await = Some(staged);
        Ok(batch)
    }

    async fn try_open(&mut self) -> Result<(), Error> {
        let _: &Settings = self.settings()?;
        self.validate_state()?;
        let client = Client::load(self.config.oci_library_path.as_deref())
            .map_err(|error| Error::InitError(error.to_string()))?;
        self.client = Some(Arc::new(client));
        let session = self
            .connect()
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
        *self.session.lock().await = Some(session);
        info!(
            "Opened {CONNECTOR_NAME} connector ID: {}, server: {}, tables: {:?}",
            self.id, self.config.outbound_server, self.config.tables
        );
        Ok(())
    }

    async fn set_low_position(&self, position: Vec<u8>) {
        let Some(mut session) = self.session.lock().await.take() else {
            return;
        };
        let outcome = blocking("low position", move || {
            let result = session.set_processed_low_position(&position);
            (session, result)
        })
        .await;
        match outcome {
            Ok((updated, Ok(()))) => *self.session.lock().await = Some(updated),
            Ok((failed, Err(error))) => {
                warn!(
                    "Failed to set the processed low position of {CONNECTOR_NAME} ID: {}, \
                     Oracle keeps the redo until a later acknowledgement moves it: {error}",
                    self.id
                );
                drop_blocking(failed).await;
            }
            Err(error) => warn!("{CONNECTOR_NAME} ID: {} {error}", self.id),
        }
    }
}

impl Staged {
    fn to_produced(&self) -> ProducedMessages {
        produced(
            self.messages.iter().map(to_produced_message).collect(),
            self.persisted.clone().map(ConnectorState),
        )
    }
}

#[async_trait]
impl Source for OracleSource {
    async fn open(&mut self) -> Result<(), Error> {
        let opened = self.try_open().await;
        if let Err(error) = &opened {
            error!("{CONNECTOR_NAME} ID: {} failed to open: {error}", self.id);
        }
        opened
    }

    #[expect(
        clippy::significant_drop_in_scrutinee,
        reason = "The session slot stays locked through disposal of a failed session"
    )]
    async fn poll(&self) -> Result<ProducedMessages, Error> {
        let settings = self.settings()?;
        if let Some(staged) = self.staged.lock().await.as_ref() {
            return Ok(staged.to_produced());
        }
        if let Some(error) = self.fatal.lock().await.clone() {
            return Err(error);
        }
        let session = match self.take_session().await {
            Ok(session) => session,
            Err(error) => {
                warn!(
                    "{CONNECTOR_NAME} ID: {} could not attach and will stop after this empty batch is acknowledged: {error}",
                    self.id
                );
                *self.fatal.lock().await = Some(error);
                return Ok(produced(Vec::new(), None));
            }
        };
        let limits = Limits {
            max_events: settings.max_batch_events,
            budget: settings.poll_budget,
        };
        let filter = Arc::clone(&self.filter);
        let receiving = Arc::clone(&self.receiving).lock_owned().await;
        let slot = Arc::clone(&self.session);
        let (reply, result) = oneshot::channel();
        drop(tokio::task::spawn_blocking(move || {
            let _receiving = receiving;
            let mut session = session;
            let outcome = drain_batch(session.as_mut(), limits, &filter);
            // A live session is stored here, never sent through the channel: when shutdown cancels the poll, a
            // session still in the channel would be dropped on an async thread, which makes network calls. `close`
            // finds the stored session and detaches it. Nothing was acknowledged, so the rows are dropped.
            if outcome.is_ok() {
                *slot.blocking_lock() = Some(session);
            }
            drop(reply.send(outcome));
        }));
        let outcome = result.await.unwrap_or_else(|_| {
            Err(StreamError::Protocol(
                "the receive task ended without a result".to_owned(),
            ))
        });
        match outcome {
            Ok(drained) => {
                self.receive_failures.store(0, Ordering::Relaxed);
                if let Some(blocked) = &drained.blocked {
                    let error = Error::SchemaMismatch(blocked.to_string());
                    warn!(
                        "{CONNECTOR_NAME} ID: {} will stop after this batch is acknowledged: {error}",
                        self.id
                    );
                    *self.fatal.lock().await = Some(error);
                }
                if settings.verbose {
                    info!(
                        "{CONNECTOR_NAME} ID: {} drained {} changes, last commit: {}",
                        self.id,
                        drained.changes.len(),
                        drained.last_commit.is_some()
                    );
                }
                let batch = match self.stage(drained).await {
                    Ok(batch) => batch,
                    Err(error) => {
                        // The rows are drained and cannot be sent. Dropping the session makes the next attach replay
                        // them from the saved position, and the stop keeps a later Ack from moving past them.
                        warn!(
                            "{CONNECTOR_NAME} ID: {} could not stage a batch and will stop after this empty batch is acknowledged: {error}",
                            self.id
                        );
                        if let Some(failed) = self.session.lock().await.take() {
                            drop_blocking(failed).await;
                        }
                        let _: &mut Error = self.fatal.lock().await.get_or_insert(error);
                        return Ok(produced(Vec::new(), None));
                    }
                };
                if batch.messages.is_empty() && batch.state.is_none() {
                    sleep(settings.poll_interval).await;
                }
                Ok(batch)
            }
            Err(error) => {
                let failures = self.receive_failures.fetch_add(1, Ordering::Relaxed) + 1;
                warn!(
                    "Receive failed for {CONNECTOR_NAME} ID: {} ({failures} of {} in a row): {error}",
                    self.id, settings.max_reattach_attempts
                );
                let error = Error::Connection(error.to_string());
                if failures >= settings.max_reattach_attempts {
                    *self.fatal.lock().await = Some(error);
                    return Ok(produced(Vec::new(), None));
                }
                sleep(settings.reattach_backoff).await;
                Err(error)
            }
        }
    }

    #[expect(
        clippy::significant_drop_in_scrutinee,
        reason = "The fatal status is read while processing the acknowledgement"
    )]
    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        match result {
            SourceBatchResult::Ack => {
                let staged = self.staged.lock().await.take();
                if let Some(staged) = staged {
                    *self.state.lock().await = staged.candidate;
                    if let Some(position) = staged.commit_position {
                        self.set_low_position(position).await;
                    }
                }
                if let Some(error) = self.fatal.lock().await.clone() {
                    return Err(error);
                }
            }
            SourceBatchResult::Nack => {
                debug!(
                    "Batch of {CONNECTOR_NAME} ID: {} was not delivered, it will be sent again",
                    self.id
                );
                let nothing_staged = self.staged.lock().await.is_none();
                let fatal = self.fatal.lock().await.clone();
                if let Some(error) = fatal.filter(|_| nothing_staged) {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    #[expect(
        clippy::significant_drop_in_scrutinee,
        clippy::significant_drop_tightening,
        reason = "Shutdown serializes detach and the final state report"
    )]
    async fn close(&mut self) -> Result<(), Error> {
        let Ok(_no_receive_in_flight) = timeout(self.close_wait, self.receiving.lock()).await
        else {
            warn!(
                "{CONNECTOR_NAME} ID: {} is still receiving after {:?}, closing without a detach. \
                 Set a network timeout so that a lost connection ends the receive",
                self.id, self.close_wait
            );
            return Ok(());
        };
        if let Some(mut session) = self.session.lock().await.take() {
            match blocking("detach", move || session.detach()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    warn!("Detach of {CONNECTOR_NAME} ID: {} failed: {error}", self.id);
                }
                Err(error) => warn!("{CONNECTOR_NAME} ID: {} {error}", self.id),
            }
        }
        let state = self.state.lock().await;
        info!(
            "Closed {CONNECTOR_NAME} connector ID: {}, total produced: {}",
            self.id, state.messages_produced
        );
        Ok(())
    }
}

const fn produced(
    messages: Vec<ProducedMessage>,
    state: Option<ConnectorState>,
) -> ProducedMessages {
    ProducedMessages {
        schema: Schema::Json,
        messages,
        state,
    }
}

fn to_produced_message(message: &StagedMessage) -> ProducedMessage {
    ProducedMessage {
        id: Some(message.id),
        checksum: None,
        timestamp: None,
        origin_timestamp: None,
        headers: headers(message),
        payload: message.payload.clone(),
    }
}

/// A header value is limited to 255 bytes, so a long `OWNER.TABLE` drops only its own header and the payload still
/// names the table.
fn headers(message: &StagedMessage) -> Option<BTreeMap<HeaderKey, HeaderValue>> {
    let entries = [
        (HEADER_TABLE, HeaderValue::try_from(message.table.as_str())),
        (HEADER_OPERATION, HeaderValue::try_from(message.op)),
    ];
    let headers: BTreeMap<_, _> = entries
        .into_iter()
        .filter_map(|(name, value)| Some((HeaderKey::try_from(name).ok()?, value.ok()?)))
        .collect();
    (!headers.is_empty()).then_some(headers)
}

/// OCI calls block, so they run off the async threads.
async fn blocking<T: Send + 'static>(
    task_name: &str,
    task: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Error> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|error| Error::Connection(format!("{task_name} task failed: {error}")))
}

async fn drop_blocking(session: BoxedStream) {
    if let Err(error) = blocking("release", move || drop(session)).await {
        warn!("{error}");
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "Each case sets up a source and checks its state after polling"
)]
mod tests {
    use super::*;
    use crate::stream::testing::{ProcessedPositions, ScriptedStream, commit, ddl, insert};
    use crate::stream::{Received, StreamError};
    use secrecy::SecretString;
    use std::time::Duration;

    fn test_config() -> OracleSourceConfig {
        OracleSourceConfig {
            connect_string: "localhost:1521/ORCLCDB".to_owned(),
            username: "c##xstrmadmin".to_owned(),
            password: SecretString::from("secret".to_owned()),
            outbound_server: "IGGY_XOUT".to_owned(),
            oci_library_path: None,
            tables: None,
            poll_interval: Some("1ms".to_owned()),
            poll_budget: Some("5s".to_owned()),
            max_batch_events: None,
            reattach_backoff: Some("1ms".to_owned()),
            max_reattach_attempts: Some(2),
            allow_position_reset: None,
            verbose_logging: None,
        }
    }

    fn state_with(
        version: u16,
        server: &str,
        position: Option<Vec<u8>>,
        produced: u64,
    ) -> ConnectorState {
        let state = State {
            version,
            server_name: server.to_owned(),
            last_acked_position: position,
            messages_produced: produced,
            source_database: None,
        };
        ConnectorState(rmp_serde::to_vec(&state).expect("serialize state"))
    }

    async fn source_with(
        script: Vec<Result<Received, StreamError>>,
    ) -> (OracleSource, ProcessedPositions) {
        let source = OracleSource::new(1, test_config(), None);
        let (stream, processed) = ScriptedStream::new(script);
        *source.session.lock().await = Some(Box::new(stream));
        (source, processed)
    }

    fn two_row_transaction() -> Vec<Result<Received, StreamError>> {
        vec![
            Ok(insert("APP.T", "1.1.1", 1)),
            Ok(insert("APP.T", "1.1.1", 2)),
            Ok(commit(7)),
        ]
    }

    #[tokio::test]
    async fn given_saved_state_when_opening_should_restore_position_and_counter() {
        let stored = state_with(STATE_VERSION, "IGGY_XOUT", Some(vec![1, 2, 3]), 500);
        let source = OracleSource::new(1, test_config(), Some(stored));
        let state = source.state.lock().await;
        assert_eq!(state.messages_produced, 500);
        assert_eq!(state.last_acked_position, Some(vec![1, 2, 3]));
    }

    #[tokio::test]
    async fn given_no_state_when_opening_should_start_fresh() {
        let source = OracleSource::new(1, test_config(), None);
        let state = source.state.lock().await;
        assert_eq!(*state, State::new("IGGY_XOUT"));
    }

    #[tokio::test]
    async fn given_invalid_state_when_opening_should_start_fresh() {
        let source = OracleSource::new(
            1,
            test_config(),
            Some(ConnectorState(b"not valid msgpack".to_vec())),
        );
        assert_eq!(*source.state.lock().await, State::new("IGGY_XOUT"));
    }

    #[test]
    fn given_undecodable_state_when_validating_should_fail_unless_position_reset_is_allowed() {
        let garbage = || Some(ConnectorState(b"not valid msgpack".to_vec()));
        let mut source = OracleSource::new(1, test_config(), garbage());
        let error = source.validate_state().expect_err("must fail");
        assert!(
            matches!(&error, Error::InitError(reason) if reason.contains("allow_position_reset")),
            "{error:?}"
        );
        let mut config = test_config();
        config.allow_position_reset = Some(true);
        let mut source = OracleSource::new(1, config, garbage());
        source.validate_state().expect("reset allowed");
    }

    #[test]
    fn given_no_state_when_validating_should_pass() {
        let mut source = OracleSource::new(1, test_config(), None);
        source.validate_state().expect("fresh state");
    }

    #[tokio::test]
    async fn given_first_changes_when_staging_should_bind_the_state_to_their_database() {
        let (source, _) = source_with(two_row_transaction()).await;
        let batch = source.poll().await.expect("poll");
        let staged = batch
            .state
            .expect("state")
            .deserialize::<State>(CONNECTOR_NAME, 1)
            .expect("state");
        assert_eq!(staged.source_database.as_deref(), Some("PDB1"));
    }

    #[test]
    fn given_state_saved_before_database_binding_when_restoring_should_decode_without_a_database() {
        #[derive(serde::Serialize)]
        struct StateWithoutDatabase {
            version: u16,
            server_name: String,
            last_acked_position: Option<Vec<u8>>,
            messages_produced: u64,
        }
        let old = StateWithoutDatabase {
            version: STATE_VERSION,
            server_name: "IGGY_XOUT".to_owned(),
            last_acked_position: Some(vec![1]),
            messages_produced: 5,
        };
        let stored = ConnectorState::serialize(&old, CONNECTOR_NAME, 1).expect("serialize");
        let restored = stored
            .deserialize::<State>(CONNECTOR_NAME, 1)
            .expect("an older state still decodes");
        assert_eq!(restored.source_database, None);
        assert_eq!(restored.messages_produced, 5);
    }

    #[test]
    fn given_state_when_serializing_should_round_trip() {
        let original = State {
            version: STATE_VERSION,
            server_name: "IGGY_XOUT".to_owned(),
            last_acked_position: Some(vec![0, 255, 2]),
            messages_produced: 1000,
            source_database: Some("PDB1".to_owned()),
        };
        let stored = ConnectorState::serialize(&original, CONNECTOR_NAME, 1).expect("serialize");
        assert_eq!(
            stored.deserialize::<State>(CONNECTOR_NAME, 1),
            Some(original)
        );
    }

    #[tokio::test]
    async fn given_other_state_version_when_opening_should_fail() {
        let stored = state_with(STATE_VERSION + 1, "IGGY_XOUT", None, 0);
        let mut source = OracleSource::new(1, test_config(), Some(stored));
        let error = source
            .open()
            .await
            .expect_err("version mismatch must fail open");
        assert!(
            matches!(&error, Error::InitError(reason) if reason.contains("version")),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn given_other_server_state_when_opening_should_fail() {
        let stored = state_with(STATE_VERSION, "OTHER_XOUT", None, 0);
        let mut source = OracleSource::new(1, test_config(), Some(stored));
        let error = source
            .open()
            .await
            .expect_err("server mismatch must fail open");
        assert!(
            matches!(&error, Error::InitError(reason) if reason.contains("OTHER_XOUT") && reason.contains("IGGY_XOUT")),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn given_invalid_config_when_opening_should_fail() {
        let mut config = test_config();
        config.max_batch_events = Some(0);
        let mut source = OracleSource::new(1, config, None);
        assert!(matches!(
            source.open().await,
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[tokio::test]
    async fn given_batch_ending_inside_a_transaction_when_polling_should_return_no_state_until_the_commit()
     {
        let mut config = test_config();
        config.max_batch_events = Some(2);
        let source = OracleSource::new(1, config, None);
        let script = vec![
            Ok(insert("APP.T", "1.1.1", 1)),
            Ok(insert("APP.T", "1.1.1", 2)),
            Ok(insert("APP.T", "1.1.1", 3)),
            Ok(commit(7)),
        ];
        let (stream, _) = ScriptedStream::new(script);
        *source.session.lock().await = Some(Box::new(stream));

        let first = source.poll().await.expect("first poll");
        assert_eq!(first.messages.len(), 2);
        assert!(first.state.is_none(), "no commit, so nothing new to save");
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("ack");

        let second = source.poll().await.expect("second poll");
        assert_eq!(second.messages.len(), 1);
        let persisted = second
            .state
            .expect("the commit moves the position")
            .deserialize::<State>(CONNECTOR_NAME, 1)
            .expect("state");
        assert_eq!(persisted.last_acked_position, Some(vec![7]));
        assert_eq!(persisted.messages_produced, 3);
    }

    #[tokio::test]
    async fn given_transaction_when_polling_should_stage_candidate_state() {
        let (source, _) = source_with(two_row_transaction()).await;
        let batch = source.poll().await.expect("poll");
        assert_eq!(batch.messages.len(), 2);
        assert!(
            batch
                .messages
                .iter()
                .all(|message| message.id.is_some() && message.headers.is_some())
        );
        let persisted = batch
            .state
            .expect("state")
            .deserialize::<State>(CONNECTOR_NAME, 1)
            .expect("state");
        assert_eq!(persisted.last_acked_position, Some(vec![7]));
        assert_eq!(persisted.messages_produced, 2);
        assert_eq!(
            source.state.lock().await.messages_produced,
            0,
            "polling must not commit state"
        );
    }

    #[tokio::test]
    async fn given_ack_when_batch_staged_should_commit_state_and_low_position() {
        let (source, processed) = source_with(two_row_transaction()).await;
        source.poll().await.expect("poll");
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("ack");
        let state = source.state.lock().await;
        assert_eq!(state.messages_produced, 2);
        assert_eq!(state.last_acked_position, Some(vec![7]));
        assert_eq!(*processed.lock().expect("lock"), vec![vec![7u8]]);
        assert!(source.staged.lock().await.is_none());
        assert!(
            source.session.lock().await.is_some(),
            "the session must survive an ack"
        );
    }

    #[tokio::test]
    async fn given_nack_when_polling_again_should_resend_same_batch() {
        let (source, processed) = source_with(two_row_transaction()).await;
        let first = source.poll().await.expect("poll");
        source
            .on_batch_result(SourceBatchResult::Nack)
            .await
            .expect("nack");
        let second = source.poll().await.expect("poll again");
        let ids = |batch: &ProducedMessages| {
            batch
                .messages
                .iter()
                .map(|message| message.id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&first), ids(&second));
        assert_eq!(
            first.state.map(|state| state.0),
            second.state.map(|state| state.0)
        );
        assert_eq!(source.state.lock().await.messages_produced, 0);
        assert!(
            processed.lock().expect("lock").is_empty(),
            "a nack must not move the low position"
        );
    }

    #[tokio::test]
    async fn given_empty_commit_when_polling_should_advance_position_on_ack() {
        let (source, processed) = source_with(vec![Ok(commit(9))]).await;
        let batch = source.poll().await.expect("poll");
        assert!(batch.messages.is_empty());
        assert!(batch.state.is_some());
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("ack");
        assert_eq!(source.state.lock().await.last_acked_position, Some(vec![9]));
        assert_eq!(*processed.lock().expect("lock"), vec![vec![9u8]]);
    }

    #[tokio::test]
    async fn given_idle_stream_when_polling_should_return_empty_batch() {
        let (source, _) = source_with(Vec::new()).await;
        let batch = source.poll().await.expect("poll");
        assert!(batch.messages.is_empty());
        assert!(batch.state.is_none());
    }

    #[tokio::test]
    async fn given_ddl_between_transactions_when_polling_should_emit_in_order() {
        let (source, processed) = source_with(vec![
            Ok(insert("APP.T", "1.1.1", 1)),
            Ok(commit(1)),
            Ok(ddl("APP.T", "ALTER TABLE", "2.2.2")),
            Ok(commit(2)),
            Ok(insert("APP.T", "3.3.3", 2)),
            Ok(commit(3)),
        ])
        .await;
        let batch = source.poll().await.expect("poll");
        let ops: Vec<String> = batch
            .messages
            .iter()
            .map(|message| {
                let event: serde_json::Value =
                    serde_json::from_slice(&message.payload).expect("json");
                event["op"].as_str().expect("op").to_owned()
            })
            .collect();
        assert_eq!(ops, vec!["insert", "ddl", "insert"]);
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("ack");
        assert_eq!(*processed.lock().expect("lock"), vec![vec![3u8]]);
    }

    #[tokio::test]
    async fn given_unsupported_type_when_polling_should_deliver_earlier_commits_then_stop_on_ack() {
        let mut row = insert("APP.T", "1.1.1", 1);
        if let Received::Row(change) = &mut row {
            change.new.push(crate::stream::testing::column(
                "BODY",
                crate::stream::Value::Unsupported,
            ));
        }
        let (source, processed) = source_with(vec![
            Ok(insert("APP.T", "1.1.1", 1)),
            Ok(commit(1)),
            Ok(row),
        ])
        .await;
        let batch = source
            .poll()
            .await
            .expect("the committed prefix is delivered");
        assert_eq!(batch.messages.len(), 1);
        source
            .on_batch_result(SourceBatchResult::Nack)
            .await
            .expect("a nack does not stop the source");
        let resent = source.poll().await.expect("the prefix is sent again");
        assert_eq!(resent.messages.len(), 1);
        let stop = source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("the ack stops the source");
        assert!(
            matches!(&stop, Error::SchemaMismatch(reason) if reason.contains("APP.T.BODY")),
            "{stop:?}"
        );
        assert_eq!(*processed.lock().expect("lock"), vec![vec![1u8]]);
    }

    #[tokio::test]
    async fn given_second_source_database_when_polling_should_deliver_earlier_commits_then_stop_on_ack()
     {
        let (source, processed) = source_with(vec![
            Ok(insert("APP.T", "1.1.1", 1)),
            Ok(commit(1)),
            Ok(Received::OtherDatabase {
                first: "PDB1".to_owned(),
                other: "PDB2".to_owned(),
            }),
        ])
        .await;
        let batch = source
            .poll()
            .await
            .expect("the committed prefix is delivered");
        assert_eq!(batch.messages.len(), 1);
        let stop = source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("the ack stops the source");
        assert!(
            matches!(&stop, Error::SchemaMismatch(reason) if reason.contains("PDB1") && reason.contains("PDB2")),
            "{stop:?}"
        );
        assert_eq!(*processed.lock().expect("lock"), vec![vec![1u8]]);
    }

    #[tokio::test]
    async fn given_unsupported_type_without_earlier_commit_when_acknowledging_should_stop() {
        let mut row = insert("APP.T", "1.1.1", 1);
        if let Received::Row(change) = &mut row {
            change.new.push(crate::stream::testing::column(
                "BODY",
                crate::stream::Value::Unsupported,
            ));
        }
        let (source, _) = source_with(vec![Ok(row)]).await;
        let batch = source.poll().await.expect("an empty batch");
        assert!(batch.messages.is_empty());
        let stop = source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("the ack stops the source");
        assert!(matches!(stop, Error::SchemaMismatch(_)), "{stop:?}");
        let later = source.poll().await.expect_err("later polls keep failing");
        assert!(matches!(later, Error::SchemaMismatch(_)), "{later:?}");
    }

    #[tokio::test]
    async fn given_attach_failure_when_polling_should_stop_the_source_on_ack() {
        let source = OracleSource::new(1, test_config(), None);
        let batch = source.poll().await.expect("an empty batch");
        assert!(batch.messages.is_empty());
        let stop = source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("the ack stops the source");
        assert!(matches!(stop, Error::InitError(_)), "{stop:?}");
        let later = source.poll().await.expect_err("later polls keep failing");
        assert_eq!(stop, later);
    }

    #[tokio::test]
    async fn given_repeated_receive_failures_when_polling_should_stop_the_source_on_ack() {
        let failure = || StreamError::Oci {
            operation: "OCIXStreamOutLCRReceive",
            code: 3113,
            message: "end-of-file on communication channel".to_owned(),
        };
        let (source, _) = source_with(vec![Err(failure())]).await;
        source.poll().await.expect_err("first failure is an error");
        let (stream, _) = ScriptedStream::new(vec![Err(failure())]);
        *source.session.lock().await = Some(Box::new(stream));
        let batch = source.poll().await.expect("the limit is reached");
        assert!(batch.messages.is_empty());
        let stop = source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect_err("the ack stops the source");
        assert!(matches!(stop, Error::Connection(_)), "{stop:?}");
    }

    #[tokio::test]
    async fn given_cancelled_poll_when_closing_should_wait_for_the_receive_and_detach() {
        let source = OracleSource::new(1, test_config(), None);
        let stream = ScriptedStream::new(Vec::new())
            .0
            .with_receive_delay(Duration::from_millis(200));
        let detached = stream.detached();
        *source.session.lock().await = Some(Box::new(stream));
        let cancelled = tokio::time::timeout(Duration::from_millis(20), source.poll()).await;
        assert!(cancelled.is_err(), "the poll must still be running");
        let mut source = source;
        source.close().await.expect("close");
        assert!(detached.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn given_poll_cancelled_after_the_receive_when_closing_should_find_the_session_and_detach()
     {
        let mut source = OracleSource::new(1, test_config(), None);
        let stream = ScriptedStream::new(two_row_transaction())
            .0
            .with_receive_delay(Duration::from_millis(50));
        let detached = stream.detached();
        *source.session.lock().await = Some(Box::new(stream));
        let cancelled = tokio::time::timeout(Duration::from_millis(10), source.poll()).await;
        assert!(
            cancelled.is_err(),
            "the poll must be cancelled after it started the receive"
        );
        drop(source.receiving.lock().await);
        assert!(
            source.session.lock().await.is_some(),
            "the receive task keeps the live session instead of handing it to a dropped receiver"
        );
        source.close().await.expect("close");
        assert!(detached.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn given_receive_that_does_not_return_when_closing_should_give_up_after_the_wait_limit() {
        let mut source = OracleSource::new(1, test_config(), None);
        source.close_wait = Duration::from_millis(50);
        let stream = ScriptedStream::new(Vec::new())
            .0
            .with_receive_delay(Duration::from_millis(600));
        let detached = stream.detached();
        *source.session.lock().await = Some(Box::new(stream));
        let cancelled = timeout(Duration::from_millis(10), source.poll()).await;
        assert!(cancelled.is_err(), "the poll must still be running");
        let started = std::time::Instant::now();
        source.close().await.expect("close");
        assert!(started.elapsed() < Duration::from_millis(400));
        assert!(
            !detached.load(Ordering::SeqCst),
            "the session is held by the blocked receive"
        );
    }

    #[tokio::test]
    async fn given_rows_when_polling_should_not_sleep_the_poll_interval() {
        let mut config = test_config();
        config.poll_interval = Some("30s".to_owned());
        let source = OracleSource::new(1, config, None);
        *source.session.lock().await = Some(Box::new(ScriptedStream::new(two_row_transaction()).0));
        let batch = tokio::time::timeout(Duration::from_secs(5), source.poll())
            .await
            .expect("a batch with rows is returned without waiting")
            .expect("batch");
        assert_eq!(batch.messages.len(), 2);
    }

    #[tokio::test]
    async fn given_commit_only_batch_when_polling_should_not_sleep_the_poll_interval() {
        let mut config = test_config();
        config.poll_interval = Some("30s".to_owned());
        config.tables = Some(vec!["APP.KEPT".to_owned()]);
        let source = OracleSource::new(1, config, None);
        let script = vec![Ok(insert("APP.OTHER", "1.1.1", 1)), Ok(commit(7))];
        *source.session.lock().await = Some(Box::new(ScriptedStream::new(script).0));
        let batch = tokio::time::timeout(Duration::from_secs(5), source.poll())
            .await
            .expect("a batch that carries state is returned without waiting")
            .expect("batch");
        assert!(batch.messages.is_empty());
        assert!(batch.state.is_some());
    }

    #[tokio::test]
    async fn given_stop_without_staged_batch_when_nacked_should_stop_the_source() {
        let source = OracleSource::new(1, test_config(), None);
        source.poll().await.expect("an empty batch");
        let stop = source.on_batch_result(SourceBatchResult::Nack).await;
        assert!(stop.is_err(), "{stop:?}");
    }

    #[test]
    fn given_table_name_over_the_header_limit_when_building_headers_should_keep_the_operation() {
        let message = StagedMessage {
            id: 1,
            table: "A".repeat(300),
            op: "insert",
            payload: Vec::new(),
        };
        let headers = headers(&message).expect("the operation header");
        assert_eq!(headers.len(), 1);
    }

    #[tokio::test]
    async fn given_receive_error_when_polling_should_drop_session_and_fail() {
        let failure = StreamError::Oci {
            operation: "OCIXStreamOutLCRReceive",
            code: 3113,
            message: "end-of-file on communication channel".to_owned(),
        };
        let (source, _) = source_with(vec![Err(failure)]).await;
        let error = source.poll().await.expect_err("receive failure");
        assert!(
            matches!(error, Error::Connection(ref reason) if reason.contains("3113")),
            "{error:?}"
        );
        assert!(
            source.session.lock().await.is_none(),
            "the next poll must re-attach"
        );
    }

    #[tokio::test]
    async fn given_table_filter_when_polling_should_forward_only_listed_tables() {
        let mut config = test_config();
        config.tables = Some(vec!["APP.T".to_owned()]);
        let source = OracleSource::new(1, config, None);
        let script = vec![
            Ok(insert("APP.OTHER", "1.1.1", 1)),
            Ok(commit(1)),
            Ok(insert("APP.T", "2.2.2", 2)),
            Ok(commit(2)),
        ];
        let (stream, _) = ScriptedStream::new(script);
        *source.session.lock().await = Some(Box::new(stream));
        let batch = source.poll().await.expect("poll");
        assert_eq!(batch.messages.len(), 1);
    }
}
