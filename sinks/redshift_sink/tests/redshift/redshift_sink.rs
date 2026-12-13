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
use crate::fixtures::{
    RedshiftSinkCaseSensitiveFixture, RedshiftSinkDefaultSchemaFixture, RedshiftSinkFixture,
    RedshiftSinkFoldedFixture, RedshiftSinkIdentifierFixture, RedshiftSinkJsonFixture,
    RedshiftSinkNoArchiveFixture, RedshiftSinkVarbyteFixture,
};
use bytes::Bytes;
use iggy::prelude::{IggyMessage, Partitioning};
use iggy_common::Identifier;
use iggy_common::MessageClient;
use iggy_connector_sdk::{Error, Sink, api::SinkInfoResponse};
use iggy_connector_testing::{TestMessage, create_test_messages};
use integration::harness::{TestFixture, seeds};
use integration::iggy_harness;

use reqwest::Client;

const SINK_TABLE: &str = "iggy_messages";
const API_KEY: &str = "test-api-key";
const REDSHIFT_SINK_KEY: &str = "redshift";

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn quoted_table_without_target_schema_uses_non_public_search_path(
    harness: &TestHarness,
    fixture: RedshiftSinkDefaultSchemaFixture,
) {
    assert_identifier_ingestion(harness, &fixture).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn folded_names_outside_search_path_store_messages(
    harness: &TestHarness,
    fixture: RedshiftSinkFoldedFixture,
) {
    assert_identifier_ingestion(harness, &fixture).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn case_sensitive_names_outside_search_path_store_messages(
    harness: &TestHarness,
    fixture: RedshiftSinkCaseSensitiveFixture,
) {
    assert_identifier_ingestion(harness, &fixture).await;
}

#[tokio::test]
async fn incomplete_target_in_explicit_schema_rejects_complete_namesake() {
    assert_missing_columns_not_borrowed::<true>().await;
}

#[tokio::test]
async fn incomplete_target_in_default_schema_rejects_complete_namesake() {
    assert_missing_columns_not_borrowed::<false>().await;
}

async fn assert_missing_columns_not_borrowed<const EXPLICIT_SCHEMA: bool>() {
    let fixture = RedshiftSinkIdentifierFixture::<false, EXPLICIT_SCHEMA>::setup()
        .await
        .expect("Failed to set up fixture");
    let postgres = fixture
        .target_pool()
        .await
        .expect("Failed to connect to PostgreSQL");
    let target = RedshiftSinkIdentifierFixture::<false, EXPLICIT_SCHEMA>::qualified_table(false);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {target} (id VARCHAR(40), created_at VARCHAR)",
    )))
    .execute(&postgres)
    .await
    .expect("Failed to create incomplete target");
    sqlx::query("CREATE SCHEMA other_schema")
        .execute(&postgres)
        .await
        .expect("Failed to create namesake schema");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE other_schema.\"{}\" (id VARCHAR(40), payload TEXT, created_at VARCHAR)",
        RedshiftSinkIdentifierFixture::<false, EXPLICIT_SCHEMA>::table_name().replace('"', "\"\""),
    )))
    .execute(&postgres)
    .await
    .expect("Failed to create complete namesake");
    let schema =
        EXPLICIT_SCHEMA.then(RedshiftSinkIdentifierFixture::<false, EXPLICIT_SCHEMA>::schema_name);
    let mut sink = fixture.create_sink(
        schema,
        RedshiftSinkIdentifierFixture::<false, EXPLICIT_SCHEMA>::table_name(),
    );

    let result = sink.open().await;
    sink.close().await.expect("Failed to close sink");
    match result {
        Err(Error::InitError(message)) => assert!(
            message.contains(&format!("{target}: missing column 'payload'")),
            "Expected missing payload error, got: {message}"
        ),
        other => panic!("Expected missing payload error, got: {other:?}"),
    }

    // Repair only the target. A valid target must open with the same namesake present.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {target} ADD COLUMN payload TEXT",
    )))
    .execute(&postgres)
    .await
    .expect("Failed to repair target");
    sink.open().await.expect("Repaired target must open");
    sink.close().await.expect("Failed to close repaired sink");
}

#[tokio::test]
async fn trailing_space_table_names_cannot_supply_missing_columns() {
    assert_trailing_space_names_not_borrowed(false, false).await;
}

#[tokio::test]
async fn trailing_space_schema_names_cannot_supply_missing_columns() {
    assert_trailing_space_names_not_borrowed(true, false).await;
}

#[tokio::test]
async fn incomplete_staging_table_rejects_trailing_space_namesake() {
    assert_trailing_space_names_not_borrowed(false, true).await;
}

#[tokio::test]
async fn incomplete_staging_table_in_trailing_space_schema_rejects_namesake() {
    assert_trailing_space_names_not_borrowed(true, true).await;
}

async fn assert_trailing_space_names_not_borrowed(vary_schema: bool, staging: bool) {
    let fixture = RedshiftSinkFixture::setup()
        .await
        .expect("Failed to set up fixture");
    let postgres = fixture
        .target_pool()
        .await
        .expect("Failed to connect to PostgreSQL");
    for schema in ["data", "data "] {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
            .execute(&postgres)
            .await
            .expect("Failed to create schema");
    }
    // Test both directions: the incomplete target can have the shorter or longer name.
    for target_has_space in [false, true] {
        let suffix = if target_has_space { " " } else { "" };
        let other_suffix = if target_has_space { "" } else { " " };
        let schema = format!("data{}", if vary_schema { suffix } else { "" });
        let other_schema = format!("data{}", if vary_schema { other_suffix } else { "" });
        let table = format!("events{}", if vary_schema { "" } else { suffix });
        let other_table = format!("events{}", if vary_schema { "" } else { other_suffix });
        let prefix = if staging { "staging_" } else { "" };
        let target = format!("\"{schema}\".\"{prefix}{table}\"");
        let namesake = format!("\"{other_schema}\".\"{prefix}{other_table}\"");
        for (relation, columns) in [
            (&target, "id VARCHAR(40), created_at VARCHAR"),
            (
                &namesake,
                "id VARCHAR(40), created_at VARCHAR, payload TEXT",
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE {relation} ({columns})"
            )))
            .execute(&postgres)
            .await
            .expect("Failed to create catalog collision");
        }
        let mut sink = fixture.create_sink(Some(&schema), &table);
        let result = sink.open().await;
        sink.close().await.expect("Failed to close sink");
        assert!(
            matches!(result, Err(Error::InitError(ref message))
            if message.contains(&format!("{target}: missing column 'payload'"))),
            "Expected the target's missing payload error, got: {result:?}"
        );
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {target} ADD COLUMN payload TEXT"
        )))
        .execute(&postgres)
        .await
        .expect("Failed to repair target");
        sink.open()
            .await
            .expect("Repaired target must open with trailing-space namesake present");
        sink.close().await.expect("Failed to close repaired sink");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE {target}, {namesake}"
        )))
        .execute(&postgres)
        .await
        .expect("Failed to remove collision tables");
    }
}

#[tokio::test]
async fn oversized_identifiers_fail_before_creating_tables() {
    let fixture = RedshiftSinkFixture::setup()
        .await
        .expect("Failed to set up fixture");
    let postgres = fixture
        .target_pool()
        .await
        .expect("Failed to connect to PostgreSQL");
    for (schema, table, kind) in [
        ("public".to_string(), "a".repeat(120), "Table"),
        ("a".repeat(128), "events".to_string(), "Schema"),
    ] {
        let mut sink = fixture.create_sink(Some(&schema), &table);
        let result = sink.open().await;
        sink.close().await.expect("Failed to close sink");
        assert!(
            matches!(result, Err(Error::InitError(ref message))
            if message.contains(&format!("{kind} name exceeds Redshift's 127-byte limit"))),
            "Expected length validation before DDL, got: {result:?}"
        );
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'",
    )
    .fetch_one(&postgres)
    .await
    .expect("Failed to inspect tables");
    assert_eq!(
        count, 0,
        "Rejected names must not leave target or staging tables behind"
    );
}

#[tokio::test]
async fn missing_current_schema_without_target_schema_fails_startup() {
    let fixture = RedshiftSinkFixture::setup()
        .await
        .expect("Failed to set up fixture");
    let postgres = fixture
        .target_pool()
        .await
        .expect("Failed to connect to PostgreSQL");
    // The mock opens its backend connection later, so it inherits this search path.
    sqlx::query("ALTER ROLE postgres SET search_path TO nonexistent_schema")
        .execute(&postgres)
        .await
        .expect("Failed to configure an empty schema search path");
    let mut sink = fixture.create_sink(None, "messages");

    let result = sink.open().await;
    sink.close().await.expect("Failed to close sink");

    assert!(matches!(
        result,
        Err(Error::InitError(message))
            if message == "No current schema is available, set target_schema"
    ));
}

async fn assert_identifier_ingestion<const CASE_SENSITIVE: bool, const EXPLICIT_SCHEMA: bool>(
    harness: &integration::harness::TestHarness,
    fixture: &RedshiftSinkIdentifierFixture<CASE_SENSITIVE, EXPLICIT_SCHEMA>,
) {
    let client = harness
        .root_client()
        .await
        .expect("Failed to create Iggy client");
    let pool = fixture
        .target_pool()
        .await
        .expect("Failed to connect to PostgreSQL");
    let stream: Identifier = seeds::names::STREAM.try_into().expect("Invalid stream");
    let topic: Identifier = seeds::names::TOPIC.try_into().expect("Invalid topic");
    let payload = serde_json::json!({"message": "Keep Mixed Case and 'quotes' intact"});
    let mut messages = vec![
        IggyMessage::builder()
            .id(1_u128)
            .payload(Bytes::from(payload.to_string()))
            .build()
            .expect("Failed to build message"),
    ];
    client
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("Failed to send message");
    let query = format!(
        "SELECT payload FROM {}",
        RedshiftSinkIdentifierFixture::<CASE_SENSITIVE, EXPLICIT_SCHEMA>::qualified_table(false)
    );
    let rows: Vec<(String,)> = fixture
        .fetch_rows_as(&pool, &query, 1)
        .await
        .expect("Message did not reach the configured table");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&rows[0].0).expect("Invalid payload"),
        payload
    );

    let cleanup_query = format!(
        "SELECT COUNT(*) FROM {}",
        RedshiftSinkIdentifierFixture::<CASE_SENSITIVE, EXPLICIT_SCHEMA>::qualified_table(true)
    );
    let mut cleaned = false;
    for _ in 0..100 {
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(cleanup_query.as_str()))
            .fetch_one(&pool)
            .await
            .expect("Failed to inspect staging table");
        if count == 0 {
            cleaned = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(cleaned, "Staging rows were not cleared after ingestion");
}

type SinkRow = (String, String, String, String, String);
type SinkRawRow = (String, String, String, String, String);
type SinkJsonRow = (String, String, String);

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn redshift_sink_initializes_and_runs(harness: &TestHarness, fixture: RedshiftSinkFixture) {
    let api_address = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();

    let http_client = Client::new();

    let response = http_client
        .get(format!("{api_address}/sinks"))
        .header("api-key", API_KEY)
        .send()
        .await
        .expect("Failed to get sinks");

    assert_eq!(response.status(), 200);
    let sinks: Vec<SinkInfoResponse> = response.json().await.expect("Failed to parse sinks");

    assert_eq!(sinks.len(), 1);
    assert_eq!(sinks[0].key, REDSHIFT_SINK_KEY);
    assert!(sinks[0].enabled);

    drop(fixture);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn json_messages_sink_stores_as_text(
    harness: &TestHarness,
    fixture: RedshiftSinkJsonFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture
        .target_pool()
        .await
        .expect("Failed to create target postgres pool");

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

    let query = format!(
        "SELECT iggy_offset, iggy_stream, iggy_topic, payload, created_at FROM {SINK_TABLE} ORDER BY iggy_offset"
    );
    let rows: Vec<SinkRow> = fixture
        .fetch_rows_as(&pool, &query, TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to fetch rows");

    assert_eq!(
        rows.len(),
        TEST_MESSAGE_COUNT,
        "Expected {TEST_MESSAGE_COUNT} rows in PostgreSQL table"
    );

    for (i, (offset, stream, topic, payload, _)) in rows.iter().enumerate() {
        assert_eq!(*offset, i.to_string(), "Offset mismatch at row {i}");
        assert_eq!(stream, seeds::names::STREAM, "Stream mismatch at row {i}");
        assert_eq!(topic, seeds::names::TOPIC, "Topic mismatch at row {i}");

        let stored: TestMessage =
            serde_json::from_str(payload).expect("Failed to deserialize stored payload");
        assert_eq!(stored, messages_data[i], "Message data mismatch at row {i}");
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn binary_messages_sink_stores_as_bytea(
    harness: &TestHarness,
    fixture: RedshiftSinkVarbyteFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture.target_pool().await.expect("Failed to create pool");

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let raw_payloads: Vec<Vec<u8>> = vec![
        b"plain text message".to_vec(),
        vec![0x00, 0x01, 0x02, 0xFF, 0xFE, 0xFD],
        vec![0xDE, 0xAD, 0xBE, 0xEF],
    ];

    let mut messages: Vec<IggyMessage> = raw_payloads
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(payload.clone()))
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

    // For live redshift
    // "SELECT iggy_offset, iggy_stream, iggy_topic, FROM_VARBYTE(payload, 'hex') AS payload, created_at FROM {SINK_TABLE} ORDER BY iggy_offset"
    let query = format!(
        "SELECT iggy_offset, iggy_stream, iggy_topic, ENCODE(payload::BYTEA, 'hex') AS payload, created_at FROM {SINK_TABLE} ORDER BY iggy_offset"
    );
    let rows: Vec<SinkRawRow> = fixture
        .fetch_rows_as(&pool, &query, TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to fetch rows");

    assert_eq!(
        rows.len(),
        TEST_MESSAGE_COUNT,
        "Expected {TEST_MESSAGE_COUNT} rows in PostgreSQL table"
    );

    for (i, (offset, _, _, payload, _)) in rows.iter().enumerate() {
        assert_eq!(*offset, i.to_string(), "Offset mismatch at row {i}");
        assert_eq!(
            &hex::decode(payload).expect("Failed to decode payload"),
            &raw_payloads[i],
            "Payload mismatch at row {i}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn json_messages_sink_stores_as_json(
    harness: &TestHarness,
    fixture: RedshiftSinkJsonFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture.target_pool().await.expect("Failed to create pool");

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let json_payloads: Vec<serde_json::Value> = vec![
        serde_json::json!({"name": "Alice", "age": 30}),
        serde_json::json!({"items": [1, 2, 3], "active": true}),
        serde_json::json!({"nested": {"key": "value"}, "count": 42}),
    ];

    let mut messages: Vec<IggyMessage> = json_payloads
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            let bytes = serde_json::to_vec(payload).expect("Failed to serialize json");
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(bytes))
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

    let query =
        format!("SELECT iggy_offset, payload, created_at FROM {SINK_TABLE} ORDER BY iggy_offset");
    let rows: Vec<SinkJsonRow> = fixture
        .fetch_rows_as(&pool, &query, TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to fetch rows");

    assert_eq!(
        rows.len(),
        TEST_MESSAGE_COUNT,
        "Expected {TEST_MESSAGE_COUNT} rows in PostgreSQL table"
    );

    for (i, (offset, payload, _)) in rows.iter().enumerate() {
        assert_eq!(*offset, i.to_string(), "Offset mismatch at row {i}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(payload)
                .expect("Failed to parse JSON string"),
            json_payloads[i],
            "JSON payload mismatch at row {i}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn json_messages_sink_stores_as_bytea(
    harness: &TestHarness,
    fixture: RedshiftSinkVarbyteFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture.target_pool().await.expect("Failed to create pool");

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let json_payloads: Vec<serde_json::Value> = vec![
        serde_json::json!({"name": "Alice", "age": 30}),
        serde_json::json!({"items": [1, 2, 3], "active": true}),
        serde_json::json!({"nested": {"key": "value"}, "count": 42}),
    ];

    let mut messages: Vec<IggyMessage> = json_payloads
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            let bytes = serde_json::to_vec(payload).expect("Failed to serialize json");
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(bytes))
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

    // For live redshift
    // "SELECT iggy_offset, iggy_stream, iggy_topic, FROM_VARBYTE(payload, 'hex') AS payload, created_at FROM {SINK_TABLE} ORDER BY iggy_offset"
    let query = format!(
        "SELECT iggy_offset, iggy_stream, iggy_topic, ENCODE(payload::BYTEA, 'hex') AS payload, created_at FROM \"{SINK_TABLE}\" ORDER BY iggy_offset"
    );
    tracing::info!("Query: {}", query);

    let rows: Vec<SinkRawRow> = fixture
        .fetch_rows_as(&pool, &query, TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to fetch rows");

    assert_eq!(
        rows.len(),
        TEST_MESSAGE_COUNT,
        "Expected {TEST_MESSAGE_COUNT} rows in PostgreSQL table"
    );

    for (i, (offset, _, _, payload, _)) in rows.iter().enumerate() {
        assert_eq!(*offset, i.to_string(), "Offset mismatch at row {i}");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &hex::decode(payload).expect("Failed to decode payload")
            )
            .expect("Failed to parse bytes"),
            json_payloads[i],
            "Payload mismatch at row {i}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redshift/sink.toml")),
    seed = seeds::connector_stream
)]
async fn sink_with_no_archive_deletes_s3_artefact(
    harness: &TestHarness,
    fixture: RedshiftSinkNoArchiveFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture.target_pool().await.expect("Failed to create pool");

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let json_payloads: Vec<serde_json::Value> = vec![
        serde_json::json!({"name": "Alice", "age": 30}),
        serde_json::json!({"items": [1, 2, 3], "active": true}),
        serde_json::json!({"nested": {"key": "value"}, "count": 42}),
    ];

    let mut messages: Vec<IggyMessage> = json_payloads
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            let bytes = serde_json::to_vec(payload).expect("Failed to serialize json");
            IggyMessage::builder()
                .id((i + 1) as u128)
                .payload(Bytes::from(bytes))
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

    let query =
        format!("SELECT iggy_offset, payload, created_at FROM {SINK_TABLE} ORDER BY iggy_offset");
    let rows: Vec<SinkJsonRow> = fixture
        .fetch_rows_as(&pool, &query, TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to fetch rows");

    assert_eq!(
        rows.len(),
        TEST_MESSAGE_COUNT,
        "Expected {TEST_MESSAGE_COUNT} rows in PostgreSQL table"
    );

    for (i, (offset, payload, _)) in rows.iter().enumerate() {
        assert_eq!(*offset, i.to_string(), "Offset mismatch at row {i}");
        assert_eq!(
            payload,
            &json_payloads[i].to_string(),
            "JSON payload mismatch at row {i}"
        );

        assert!(
            fixture
                .confirm_empty_bucket()
                .await
                .expect("Failed to read empty bucket")
        );
    }
}
