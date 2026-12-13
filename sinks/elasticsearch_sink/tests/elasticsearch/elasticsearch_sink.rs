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

use super::TEST_MESSAGE_COUNT;
use crate::fixtures::ElasticsearchSinkFixture;
use bytes::Bytes;
use iggy::prelude::{IggyMessage, Partitioning};
use iggy_common::Identifier;
use iggy_common::MessageClient;
use iggy_common::{HeaderKey, HeaderValue};
use iggy_connector_sdk::api::ConnectorRuntimeStats;
use iggy_connector_testing::create_test_messages;
use integration::harness::seeds;
use integration::iggy_harness;
use reqwest::Client;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const STATS_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const STATS_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn elasticsearch_sink_stores_json_messages(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let messages_data = create_test_messages(TEST_MESSAGE_COUNT);
    let mut messages: Vec<IggyMessage> = messages_data
        .iter()
        .enumerate()
        .map(|(i, msg)| {
            let payload = serde_json::to_vec(msg).expect("Failed to serialize message");
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(payload))
                .build()
                .expect("Failed to build message")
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
        .expect("Failed to send messages");

    fixture
        .wait_for_documents(TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to wait for documents");

    fixture
        .refresh_index()
        .await
        .expect("Failed to refresh index");

    let search_result = fixture
        .search_documents()
        .await
        .expect("Failed to search documents");

    assert_eq!(
        search_result.hits.total.value, TEST_MESSAGE_COUNT,
        "Expected {TEST_MESSAGE_COUNT} documents in Elasticsearch"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn elasticsearch_sink_handles_bulk_messages(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let bulk_count = 50;

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let messages_data = create_test_messages(bulk_count);
    let mut messages: Vec<IggyMessage> = messages_data
        .iter()
        .enumerate()
        .map(|(i, msg)| {
            let payload = serde_json::to_vec(msg).expect("Failed to serialize message");
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(payload))
                .build()
                .expect("Failed to build message")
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
        .expect("Failed to send messages");

    fixture
        .wait_for_documents(bulk_count)
        .await
        .expect("Failed to wait for documents");

    let doc_count = fixture
        .get_document_count()
        .await
        .expect("Failed to get document count");

    assert!(
        doc_count >= bulk_count,
        "Expected at least {bulk_count} documents, got {doc_count}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn elasticsearch_sink_preserves_json_structure(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let complex_messages: Vec<serde_json::Value> = vec![
        serde_json::json!({
            "user": {"name": "Alice", "age": 30},
            "tags": ["rust", "iggy"],
            "active": true
        }),
        serde_json::json!({
            "nested": {"deep": {"value": 42}},
            "array": [1, 2, 3],
            "nullable": null
        }),
        serde_json::json!({
            "float": 1.2345,
            "negative": -100,
            "empty_object": {},
            "empty_array": []
        }),
    ];

    let mut messages: Vec<IggyMessage> = complex_messages
        .iter()
        .enumerate()
        .map(|(i, msg)| {
            let payload = serde_json::to_vec(msg).expect("Failed to serialize message");
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(payload))
                .build()
                .expect("Failed to build message")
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
        .expect("Failed to send messages");

    fixture
        .wait_for_documents(complex_messages.len())
        .await
        .expect("Failed to wait for documents");

    fixture
        .refresh_index()
        .await
        .expect("Failed to refresh index");

    let search_result = fixture
        .search_documents()
        .await
        .expect("Failed to search documents");

    assert_eq!(
        search_result.hits.total.value,
        complex_messages.len(),
        "Expected {} documents",
        complex_messages.len()
    );
}

/// Elasticsearch rejects a document that repeats a key, so the sink must send the last value only.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn json_message_with_a_repeated_key_is_indexed_with_its_last_value(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.expect("root client");
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream ID");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic ID");
    // Raw bytes, because serde_json would drop the first copy before the message reaches Iggy.
    let mut message = IggyMessage::builder()
        .id(1)
        .payload(Bytes::from_static(
            br#"{"env":"staging","msg":"login","env":"prod"}"#,
        ))
        .build()
        .expect("message with a repeated key");
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            std::slice::from_mut(&mut message),
        )
        .await
        .expect("send message with a repeated key");

    fixture
        .wait_for_documents(1)
        .await
        .expect("Elasticsearch must index the document");
    let search_result = fixture
        .search_documents()
        .await
        .expect("Failed to search documents");

    let source = &search_result.hits.hits[0].source;
    assert_eq!(source["env"], "prod");
    assert_eq!(source["msg"], "login");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn rejected_document_reports_runtime_error(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.expect("root client");
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream ID");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic ID");
    let mut message = IggyMessage::builder()
        .id(1)
        .payload(Bytes::from_static(b"[1,2]"))
        .build()
        .expect("array payload message");
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            std::slice::from_mut(&mut message),
        )
        .await
        .expect("send rejected document");

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let stats_url = format!("{}/stats", runtime.http_url());
    let http_client = Client::new();
    let sink = timeout(STATS_WAIT_TIMEOUT, async {
        loop {
            let snapshot: ConnectorRuntimeStats = http_client
                .get(&stats_url)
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
                .find(|connector| connector.key == "elasticsearch")
                .expect("Elasticsearch sink should be reported");
            if sink.errors > 0 {
                break sink;
            }
            sleep(STATS_POLL_INTERVAL).await;
        }
    })
    .await
    .expect("rejected bulk write should reach runtime error statistics");

    assert_eq!(sink.errors, 1);
    assert_eq!(sink.messages_consumed, Some(1));
    assert_eq!(sink.messages_processed, Some(0));
    let (stdout, stderr) = runtime.collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    assert!(logs.contains("Document indexing error:"), "{logs}");
    assert_eq!(
        fixture.get_document_count().await.expect("document count"),
        0,
        "Elasticsearch must reject the non-object document"
    );
    assert!(
        !logs.contains("Successfully indexed"),
        "a rejected bulk write must not be logged as successful: {logs}"
    );
}

fn message_with_header(id: u64, key: &str, value: &str) -> IggyMessage {
    let headers = BTreeMap::from([(
        HeaderKey::try_from(key).expect("valid header key"),
        HeaderValue::try_from(value).expect("valid header value"),
    )]);
    message_with_headers(id, headers)
}

fn message_with_headers(id: u64, headers: BTreeMap<HeaderKey, HeaderValue>) -> IggyMessage {
    IggyMessage::builder()
        .id(u128::from(id))
        .payload(Bytes::from(
            serde_json::to_vec(&serde_json::json!({"id": id})).expect("serialize payload"),
        ))
        .user_headers(headers)
        .build()
        .expect("build message with header")
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn elasticsearch_sink_stores_user_headers(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.expect("root client");
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream ID");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic ID");
    let headers = BTreeMap::from([
        (
            HeaderKey::try_from("a").expect("valid header key"),
            HeaderValue::try_from("b").expect("valid header value"),
        ),
        (HeaderKey::from(1i32), HeaderValue::from(2i32)),
    ]);
    let mut messages = vec![message_with_headers(1, headers)];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send message with header");

    fixture
        .wait_for_documents(1)
        .await
        .expect("wait for the document");
    let search_result = fixture.search_documents().await.expect("search documents");

    assert_eq!(
        search_result.hits.hits[0].source["_iggy_headers"],
        serde_json::json!({
            "a": {"data": "b", "data_encoding": "utf8"},
            "~int32:1": {"data": "2", "data_encoding": "utf8"}
        })
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/elasticsearch/sink.toml")),
    seed = seeds::connector_stream
)]
async fn elasticsearch_sink_indexes_date_like_text_and_dotted_header_values(
    harness: &TestHarness,
    fixture: ElasticsearchSinkFixture,
) {
    let client = harness.root_client().await.expect("root client");
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream ID");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic ID");
    // Without the keyword template, the first value maps the field as a date
    // and Elasticsearch rejects the second document.
    // A key ending in `.data` expands to an object on the template's path, which
    // a template without `match_mapping_type` maps as keyword and rejects.
    let mut messages = vec![
        message_with_header(1, "when", "2024-01-01"),
        message_with_header(2, "when", "not a date"),
        message_with_header(3, "x.data", "v"),
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send messages with headers");

    fixture
        .wait_for_documents(3)
        .await
        .expect("every document must index");
}
