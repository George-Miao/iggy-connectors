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

#![expect(
    clippy::panic,
    clippy::expect_used,
    unused_results,
    clippy::shadow_unrelated,
    reason = "Live tests stop on failed setup or an unexpected Oracle response"
)]

//! Behavior of the source against a real `XStream` outbound server that the smoke test does not cover. Every test is
//! ignored by default: it needs a licensed Oracle database, Instant Client, an outbound server created for that test
//! alone, and SQL run in another session while the test waits. The SQL and the settings each test needs are in its
//! doc comment. Connection settings are the `ORACLE_XSTREAM_*` variables of the smoke test.

use std::collections::{HashMap, HashSet};
use std::env;
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::{OracleSource, OracleSourceConfig};
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Error, Source};
use serde_json::{Value, json};

const DEFAULT_DEADLINE: Duration = Duration::from_secs(180);
const NO_REPLAY_OBSERVATION: Duration = Duration::from_secs(20);
const SPLIT_BATCH_EVENTS: usize = 100;
/// Polls in a row that return nothing, which show that the stream has no more records to read.
const QUIET_POLLS: u32 = 2;
/// A poll that only skips rows must end near its budget, never after the whole excluded transaction.
const LONGEST_SKIPPING_POLL: Duration = Duration::from_secs(8);

fn setting(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("set {name}, see the README"))
}

/// `SCENARIO_ROWS`: number of rows the SQL of the test writes.
fn expected_rows() -> usize {
    setting("SCENARIO_ROWS")
        .parse()
        .expect("SCENARIO_ROWS is a number")
}

fn config(max_batch_events: Option<usize>, tables: Option<&[&str]>) -> OracleSourceConfig {
    let mut value = json!({
        "connect_string": setting("ORACLE_XSTREAM_CONNECT"),
        "username": setting("ORACLE_XSTREAM_USER"),
        "password": setting("ORACLE_XSTREAM_PASSWORD"),
        "outbound_server": setting("ORACLE_XSTREAM_SERVER"),
        "oci_library_path": setting("ORACLE_XSTREAM_LIBRARY"),
        "poll_interval": "50ms",
        "poll_budget": "1s",
    });
    if let Some(max_batch_events) = max_batch_events {
        value["max_batch_events"] = json!(max_batch_events);
    }
    if let Some(tables) = tables {
        value["tables"] = json!(tables);
    }
    serde_json::from_value(value).expect("valid source configuration")
}

fn row_id(payload: &[u8]) -> i64 {
    let event: Value = serde_json::from_slice(payload).expect("json payload");
    event["after"]["ID"].as_i64().expect("numeric ID column")
}

async fn acknowledge(source: &OracleSource) {
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .expect("acknowledgement");
}

/// A batch that fills with the last row ends before the commit record is read, and only a later batch checkpoints the
/// transaction. Polling until the stream is quiet makes the test independent of the row count.
async fn settle(source: &OracleSource, state: &mut Option<ConnectorState>) {
    let mut quiet = 0;
    while quiet < QUIET_POLLS {
        let batch = source.poll().await.expect("poll");
        let nothing = batch.messages.is_empty() && batch.state.is_none();
        quiet = if nothing { quiet + 1 } else { 0 };
        *state = batch.state.or_else(|| state.take());
        acknowledge(source).await;
    }
}

/// One transaction of `SCENARIO_ROWS` rows with a numeric `ID` column, for example 350 rows inserted by a PL/SQL
/// loop and committed once, into a table the outbound server captures.
///
/// The transaction must arrive in order across several batches, each row once. After the last acknowledgement a
/// restarted source must not deliver any of it again.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_large_transaction_when_restarting_after_it_should_not_replay_any_row() {
    let expected = expected_rows();
    let mut source = OracleSource::new(1, config(Some(SPLIT_BATCH_EVENTS), None), None);
    source.open().await.expect("open");
    let (mut ids, mut rows, mut batches) = (HashSet::new(), Vec::new(), 0);
    let mut state = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while ids.len() < expected && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        batches += usize::from(!batch.messages.is_empty());
        for message in &batch.messages {
            assert!(
                ids.insert(message.id.expect("message id")),
                "duplicate id in one run"
            );
            rows.push(row_id(&message.payload));
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert_eq!(ids.len(), expected);
    settle(&source, &mut state).await;
    assert!(batches > 1, "the transaction was not split across batches");
    assert!(
        rows.windows(2).all(|pair| pair[0] < pair[1]),
        "rows out of order"
    );
    source.close().await.expect("close");

    let mut restarted = OracleSource::new(1, config(Some(SPLIT_BATCH_EVENTS), None), state);
    restarted.open().await.expect("reopen");
    let until = Instant::now() + NO_REPLAY_OBSERVATION;
    while Instant::now() < until {
        let batch = restarted.poll().await.expect("poll");
        for message in &batch.messages {
            assert!(
                !ids.contains(&message.id.expect("message id")),
                "a row was replayed after the final acknowledgement"
            );
        }
        acknowledge(&restarted).await;
    }
    restarted.close().await.expect("close");
}

/// The same transaction as above. The test stops after its first batch and starts again from the saved state, which
/// is before the open transaction.
///
/// Oracle replays the whole transaction. Every row must arrive, and a row delivered before the restart must come
/// back with the same message id.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_restart_in_the_middle_of_a_transaction_when_replaying_should_keep_the_message_ids() {
    let expected = expected_rows();
    let mut source = OracleSource::new(1, config(Some(SPLIT_BATCH_EVENTS), None), None);
    source.open().await.expect("open");
    let mut first = Vec::new();
    let mut state = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while first.is_empty() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        for message in &batch.messages {
            first.push((row_id(&message.payload), message.id.expect("message id")));
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert!(!first.is_empty(), "no batch arrived");
    source.close().await.expect("close");

    let mut restarted = OracleSource::new(1, config(Some(SPLIT_BATCH_EVENTS), None), state);
    restarted.open().await.expect("reopen");
    let mut second: HashMap<i64, u128> = HashMap::new();
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while second.len() < expected && Instant::now() < deadline {
        let batch = restarted.poll().await.expect("poll");
        for message in &batch.messages {
            second.insert(row_id(&message.payload), message.id.expect("message id"));
        }
        acknowledge(&restarted).await;
    }
    assert_eq!(second.len(), expected, "rows missing after the restart");
    for (row, id) in &first {
        assert_eq!(
            second.get(row),
            Some(id),
            "row {row} came back with another id"
        );
    }
    let distinct: HashSet<&u128> = second.values().collect();
    assert_eq!(distinct.len(), expected, "two rows share an id");
    restarted.close().await.expect("close");
}

/// Config: `tables = ["APP.KEPT"]`. SQL: insert about 20,000 rows into another table and one row into `APP.KEPT`,
/// all in one transaction.
///
/// The kept row must arrive, and no poll may last much longer than its budget while the other rows are skipped.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_large_excluded_transaction_when_polling_should_stay_within_the_budget() {
    let kept_table = setting("SCENARIO_TABLE");
    let mut source = OracleSource::new(1, config(None, Some(&[kept_table.as_str()])), None);
    source.open().await.expect("open");
    let mut longest = Duration::ZERO;
    let mut delivered = false;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while !delivered && Instant::now() < deadline {
        let started = Instant::now();
        let batch = source.poll().await.expect("poll");
        longest = longest.max(started.elapsed());
        delivered = !batch.messages.is_empty();
        acknowledge(&source).await;
    }
    assert!(delivered, "the forwarded row never arrived");
    assert!(longest < LONGEST_SKIPPING_POLL, "a poll lasted {longest:?}");
    source.close().await.expect("close");
}

/// SQL: insert a row into a table with a CLOB column, then a row into a plain table, in separate transactions, with
/// the plain row committed first.
///
/// The commit before the CLOB row must be delivered, then the source must stop with an error that names the column.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_unsupported_column_when_polling_should_deliver_earlier_commits_then_stop() {
    let mut source = OracleSource::new(1, config(None, None), None);
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (0, None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        delivered += batch.messages.len();
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message) if message.contains("unsupported column")),
        "{stop:?}"
    );
    assert!(
        delivered > 0,
        "the commit before the unsupported row was not delivered"
    );
}

/// SQL: insert one row into a captured table.
///
/// A saved state that belongs to another database must stop the source with an error, before it delivers the row.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_state_of_another_database_when_polling_should_stop_without_delivering() {
    #[derive(serde::Serialize)]
    struct SavedState {
        version: u16,
        server_name: String,
        last_acked_position: Option<Vec<u8>>,
        messages_produced: u64,
        source_database: Option<String>,
    }
    let saved = SavedState {
        version: 1,
        server_name: setting("ORACLE_XSTREAM_SERVER"),
        last_acked_position: None,
        messages_produced: 0,
        source_database: Some("NOT_THIS_DATABASE".to_owned()),
    };
    let state = ConnectorState::serialize(&saved, "Oracle source", 1).expect("serialize");
    let mut source = OracleSource::new(1, config(None, None), Some(state));
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (0, None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        delivered += batch.messages.len();
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message) if message.contains("NOT_THIS_DATABASE")),
        "{stop:?}"
    );
    assert_eq!(delivered, 0, "a row of the wrong database was delivered");
}

/// SQL: insert one row and wait for it, then insert a second row.
///
/// With the state saved after the first row, a restart finds that position below the server's processed low
/// position. It must fail unless `allow_position_reset` is set, and then it must attach.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_saved_position_below_the_low_position_when_opening_should_need_allow_position_reset()
{
    let mut source = OracleSource::new(1, config(None, None), None);
    source.open().await.expect("open");
    let (mut rows, mut first_state) = (0, None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while rows < 2 && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        if !batch.messages.is_empty() {
            rows += batch.messages.len();
            first_state = first_state.or(batch.state);
        }
        acknowledge(&source).await;
    }
    assert_eq!(rows, 2, "both rows must arrive");
    source.close().await.expect("close");
    let first_state = first_state.expect("state of the first batch");

    let saved = || Some(ConnectorState(first_state.0.clone()));
    let mut refused = OracleSource::new(1, config(None, None), saved());
    let error = refused.open().await.expect_err("the position is gone");
    assert!(
        error.to_string().contains("allow_position_reset"),
        "{error}"
    );

    let mut allowed_config = config(None, None);
    allowed_config.allow_position_reset = Some(true);
    let mut allowed = OracleSource::new(1, allowed_config, saved());
    allowed
        .open()
        .await
        .expect("open with allow_position_reset");
    allowed.close().await.expect("close");
}

/// SQL: insert one row into a table with `NVARCHAR2`, `NCHAR` and `VARCHAR2` columns, for example
/// `INSERT INTO app.names VALUES (1, UNISTR('h\00e9llo \2603 \65e5\672c'), UNISTR('\00e9\00e8\65e5'), UNISTR('na\00efve'))`,
/// on a database whose national character set is AL16UTF16.
///
/// The text of the national columns must arrive as readable UTF-8, with `NCHAR` padded to its length.
#[tokio::test]
#[ignore = "needs a licensed Oracle with an XStream outbound server, see the README"]
async fn given_national_character_columns_when_polling_should_deliver_readable_text() {
    let mut source = OracleSource::new(1, config(None, None), None);
    source.open().await.expect("open");
    let mut after = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while after.is_none() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        if let Some(message) = batch.messages.first() {
            let event: Value = serde_json::from_slice(&message.payload).expect("json payload");
            after = Some(event["after"].clone());
        }
        acknowledge(&source).await;
    }
    source.close().await.expect("close");
    let after = after.expect("the row never arrived");
    assert_eq!(after["NV"], "héllo ☃ 日本");
    assert_eq!(after["NC"], "éè日     ");
    assert_eq!(after["V"], "naïve");
}
