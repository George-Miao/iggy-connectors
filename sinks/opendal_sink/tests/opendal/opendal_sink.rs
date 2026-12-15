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

use std::{fs, time::Duration};

use bytes::Bytes;
use iggy::prelude::{
    IggyClient, IggyMessage, Partitioning, StreamClient, StreamCreateOptions, TopicClient,
    TopicCreateOptions,
};
use iggy_common::{Durability, Identifier, MessageClient};
use iggy_connector_sdk::api::{ConnectorRuntimeStats, ConnectorStatus, SinkInfoResponse};
use integration::{
    harness::{TestHarness, seeds},
    iggy_harness,
};
use reqwest::Client;
use tokio::time::{sleep, timeout};
use wiremock::Request;

use crate::fixtures::{
    OpenDalControlledS3SinkFixture, OpenDalS3SinkFixture, OpenDalShippedConfigSinkFixture,
    OpenDalSinkFixture, S3ProbeResponse,
};

type OpenDalDelayedS3SinkFixture = OpenDalControlledS3SinkFixture<2>;

const EXAMPLE_STREAM: &str = "example_stream";
const EXAMPLE_TOPIC: &str = "example_topic";

const EXPECTED_JSON_LINES: &[u8] = br#"{"payload":{"id":1}}
{"payload":{"id":2}}
"#;
const FIRST_JSON_LINE: &[u8] = b"{\"payload\":{\"id\":1}}\n";

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_json_batch_when_consumed_should_write_single_json_lines_object_to_fs(
    harness: &TestHarness,
    fixture: OpenDalSinkFixture,
) {
    send_json_batch(harness).await;

    fixture
        .wait_for_object(0, 1, EXPECTED_JSON_LINES)
        .await
        .expect("OpenDAL batch object should contain the expected payload");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_env_only_s3_options_when_consumed_should_write_single_json_lines_object(
    harness: &TestHarness,
    fixture: OpenDalS3SinkFixture,
) {
    assert!(
        fixture.list_objects().await.is_empty(),
        "startup probe should not leave objects in the bucket"
    );

    send_json_batch(harness).await;

    wait_for_sink_stats(harness, 2, 2, 0).await;
    let keys = fixture.list_objects().await;
    let key = "iggy/messages/test_stream/test_topic/\
               00000-00000000000000000000-00000000000000000001.jsonl";
    assert_eq!(keys, [key]);
    let payload = fixture
        .bucket
        .get_object(key)
        .await
        .expect("OpenDAL batch object should be readable");
    assert_eq!(payload.as_slice(), EXPECTED_JSON_LINES);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = example_stream
)]
async fn given_shipped_config_when_consumed_should_archive_json_with_metadata_on_disk(
    harness: &TestHarness,
    fixture: OpenDalShippedConfigSinkFixture,
) {
    send_json_to(harness, EXAMPLE_STREAM, EXAMPLE_TOPIC, 2).await;
    wait_for_sink_stats(harness, 2, 2, 0).await;

    let root = fixture.object_root();
    assert!(root.join(".iggy-opendal-tmp").is_dir());
    let mut directory = root
        .join("iggy/messages")
        .join(EXAMPLE_STREAM)
        .join(EXAMPLE_TOPIC);
    for component in ["date", "hour"] {
        let mut entries = fs::read_dir(&directory).expect("archive directory should exist");
        directory = entries
            .next()
            .expect(component)
            .expect("read directory entry")
            .path();
        assert!(
            entries.next().is_none(),
            "expected one {component} directory"
        );
    }
    let payload =
        fs::read_to_string(directory.join("00000-00000000000000000000-00000000000000000001.jsonl"))
            .expect("stored batch should be readable");
    let mut records = payload.lines();
    for offset in 0..2 {
        let record: serde_json::Value =
            serde_json::from_str(records.next().expect("expected an archived record"))
                .expect("each line should be JSON");
        assert_eq!(record["offset"], offset);
        assert_eq!(record["stream"], EXAMPLE_STREAM);
        assert_eq!(record["topic"], EXAMPLE_TOPIC);
        assert_eq!(record["payload"], serde_json::json!({"id": offset + 1}));
    }
    assert!(records.next().is_none());
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_s3_bucket_removed_when_consumed_should_report_write_failure(
    harness: &TestHarness,
    fixture: OpenDalS3SinkFixture,
) {
    let api_url = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();
    let http_client = Client::new();
    let sinks: Vec<SinkInfoResponse> = http_client
        .get(format!("{api_url}/sinks"))
        .send()
        .await
        .expect("sink request should complete")
        .error_for_status()
        .expect("sink endpoint should succeed")
        .json()
        .await
        .expect("sink response should decode");
    let sink = sinks
        .iter()
        .find(|sink| sink.key == "opendal")
        .expect("OpenDAL sink should be reported");
    assert_eq!(sink.status, ConnectorStatus::Running);

    let status = fixture
        .bucket
        .delete()
        .await
        .expect("empty bucket should be deleted after startup");
    assert_eq!(status, 204);

    send_json_batch(harness).await;

    wait_for_sink_stats(harness, 2, 0, 1).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_temporary_s3_errors_when_consumed_should_recover_on_the_final_allowed_attempt(
    harness: &TestHarness,
    fixture: OpenDalControlledS3SinkFixture,
) {
    fixture.fail_next_writes(2);
    send_json_messages(harness, 1).await;

    wait_for_sink_stats(harness, 1, 1, 0).await;
    assert_object_requests(&fixture.take_object_requests(), 0, 0, 3);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_temporary_s3_errors_when_attempts_are_exhausted_should_report_write_failure(
    harness: &TestHarness,
    fixture: OpenDalControlledS3SinkFixture,
) {
    fixture.fail_next_writes(3);
    send_json_messages(harness, 1).await;

    wait_for_sink_stats(harness, 1, 0, 1).await;
    assert_object_requests(&fixture.take_object_requests(), 0, 0, 3);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_permanent_s3_error_when_consumed_should_report_failure_without_retrying(
    harness: &TestHarness,
    fixture: OpenDalControlledS3SinkFixture,
) {
    fixture.deny_writes();
    send_json_messages(harness, 1).await;

    wait_for_sink_stats(harness, 1, 0, 1).await;
    assert_object_requests(&fixture.take_object_requests(), 0, 0, 1);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_split_batch_when_backend_delays_should_share_one_write_budget_and_fail_the_tail(
    harness: &TestHarness,
    fixture: OpenDalDelayedS3SinkFixture,
) {
    fixture.delay_writes(Duration::from_secs(60));
    send_json_messages(harness, 32).await;

    // The 15-second outer bound allows deadline and abort cleanup, but not a
    // separate two-second write budget for each of the 32 single-record objects.
    wait_for_sink_stats(harness, 32, 0, 1).await;
    let requests = fixture.take_object_requests();
    let first = requests
        .first()
        .expect("the first split object should reach the backend");
    assert_eq!(first.body.as_slice(), FIRST_JSON_LINE);
    for request in &requests {
        assert_eq!(
            request.url.path(),
            first.url.path(),
            "tail objects should not receive new write budgets after expiry"
        );
        assert_eq!(request.body, first.body);
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_backend_denies_probe_write_when_restarted_should_not_start_the_sink(
    harness: &TestHarness,
    fixture: OpenDalControlledS3SinkFixture,
) {
    fixture.on_restart(S3ProbeResponse::DeniedWrite);

    restart_sink(harness)
        .await
        .error_for_status()
        .expect_err("the sink must not start after a probe write fails");
    assert!(
        fixture
            .take_probe_attempts()
            .iter()
            .any(|attempt| attempt.status == 403),
        "startup should fail after the backend rejects the probe write"
    );
    assert_eq!(sink_info(harness).await.status, ConnectorStatus::Stopped);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_backend_denies_delete_when_restarted_should_run_with_conditional_probe_residue(
    harness: &TestHarness,
    fixture: OpenDalControlledS3SinkFixture,
) {
    fixture.on_restart(S3ProbeResponse::DeniedDelete);

    restart_sink(harness)
        .await
        .error_for_status()
        .expect("a write-only backend should permit startup");
    assert_eq!(sink_info(harness).await.status, ConnectorStatus::Running);

    let attempts = fixture.take_probe_attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].path, attempts[1].path);
    assert!(attempts.iter().all(|attempt| attempt.conditional));
    assert_eq!(attempts[0].status, 200);
    assert_eq!(attempts[1].status, 412);
    fixture.assert_retained_probe(&attempts[0].path);

    send_json_messages(harness, 1).await;
    wait_for_sink_stats(harness, 1, 1, 0).await;
    assert_object_requests(&fixture.take_object_requests(), 0, 0, 1);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opendal/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_backend_accepts_duplicate_probe_when_restarted_should_reject_if_not_exists(
    harness: &TestHarness,
    fixture: OpenDalControlledS3SinkFixture,
) {
    fixture.on_restart(S3ProbeResponse::AcceptDuplicate);

    restart_sink(harness)
        .await
        .error_for_status()
        .expect_err("the sink must not start if a conditional write replaces the probe");
    assert_eq!(sink_info(harness).await.status, ConnectorStatus::Stopped);

    let attempts = fixture.take_probe_attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].path, attempts[1].path);
    assert!(attempts.iter().all(|attempt| attempt.conditional));
    assert!(attempts.iter().all(|attempt| attempt.status == 200));
}

async fn restart_sink(harness: &TestHarness) -> reqwest::Response {
    let api_url = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();
    Client::new()
        .post(format!("{api_url}/sinks/opendal/restart"))
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .expect("sink restart request should complete")
}

async fn sink_info(harness: &TestHarness) -> SinkInfoResponse {
    let api_url = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();
    Client::new()
        .get(format!("{api_url}/sinks/opendal"))
        .send()
        .await
        .expect("sink request should complete")
        .error_for_status()
        .expect("sink endpoint should succeed")
        .json()
        .await
        .expect("sink response should decode")
}

fn assert_object_requests(
    requests: &[Request],
    offset_start: u64,
    offset_end: u64,
    attempts: usize,
) {
    assert_eq!(
        requests.len(),
        attempts,
        "unexpected number of S3 object PUTs"
    );
    let path = format!(
        "/iggy-opendal-test/iggy/messages/test_stream/test_topic/\
         00000-{offset_start:020}-{offset_end:020}.jsonl"
    );
    for request in requests {
        assert_eq!(request.url.path(), path);
        assert_eq!(request.body.as_slice(), FIRST_JSON_LINE);
    }
}

async fn wait_for_sink_stats(
    harness: &TestHarness,
    expected_consumed: u64,
    expected_processed: u64,
    expected_errors: u64,
) {
    let api_url = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();
    let http_client = Client::new();
    let sink = timeout(Duration::from_secs(15), async {
        loop {
            let snapshot: ConnectorRuntimeStats = http_client
                .get(format!("{api_url}/stats"))
                .send()
                .await
                .expect("stats request should complete")
                .error_for_status()
                .expect("stats endpoint should succeed")
                .json()
                .await
                .expect("stats response should decode");
            let sink = snapshot
                .connectors
                .into_iter()
                .find(|sink| sink.key == "opendal")
                .expect("OpenDAL sink stats should be reported");
            if sink
                .messages_consumed
                .is_some_and(|count| count >= expected_consumed)
                && sink
                    .messages_processed
                    .is_some_and(|count| count >= expected_processed)
                && sink.errors >= expected_errors
            {
                break sink;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("OpenDAL batch outcome should reach the runtime");

    assert_eq!(sink.messages_consumed, Some(expected_consumed));
    assert_eq!(sink.messages_processed, Some(expected_processed));
    assert_eq!(sink.errors, expected_errors);
}

async fn example_stream(client: &IggyClient) -> Result<(), seeds::SeedError> {
    client
        .create_stream(EXAMPLE_STREAM, &StreamCreateOptions::default())
        .await?;
    client
        .create_topic(
            &EXAMPLE_STREAM.try_into()?,
            EXAMPLE_TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;
    Ok(())
}

async fn send_json_batch(harness: &TestHarness) {
    send_json_messages(harness, 2).await;
}

async fn send_json_messages(harness: &TestHarness, count: u128) {
    send_json_to(harness, seeds::names::STREAM, seeds::names::TOPIC, count).await;
}

async fn send_json_to(harness: &TestHarness, stream: &str, topic: &str, count: u128) {
    let client = harness.root_client().await.expect("client should connect");
    let stream_id: Identifier = stream
        .try_into()
        .expect("stream identifier should be valid");
    let topic_id: Identifier = topic.try_into().expect("topic identifier should be valid");
    let mut messages: Vec<IggyMessage> = (1..=count)
        .map(|id| {
            IggyMessage::builder()
                .id(id)
                .payload(Bytes::from(format!(r#"{{"id":{id}}}"#)))
                .build()
                .expect("message should build")
        })
        .collect();

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("messages should be sent");
}
