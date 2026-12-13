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

use std::collections::HashMap;

use iggy_connector_postgres_source::{PostgresSource, PostgresSourceConfig};
use iggy_connector_sdk::{ConnectorState, Source, source::SourceBatchResult};
use iggy_connector_testing::postgres::PostgresContainer;
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Pool, Postgres};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use uuid::Uuid;

#[tokio::test]
async fn given_pgoutput_transaction_when_replayed_should_keep_ids_and_advance_only_on_ack() {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        r#"CREATE DOMAIN product_details AS jsonb;
           CREATE TABLE products (id bigint PRIMARY KEY, label text, price numeric, details product_details);
           ALTER TABLE products ALTER COLUMN label SET STORAGE EXTERNAL;
           CREATE TABLE ignored (id bigint PRIMARY KEY);
           CREATE PUBLICATION "Product Events" FOR TABLE products;"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "connection_string": postgres.connection_string, "tables": [], "mode": "cdc", "cdc_backend": "pgoutput",
        "publication": "Product Events", "replication_slot": "products_slot", "batch_size": 1, "poll_interval": "1ms"
    })).unwrap();
    let mut source = PostgresSource::new(1, config.clone(), None);
    source.open().await.unwrap();
    let slot_lsn = || {
        sqlx::query_scalar::<_, String>(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='products_slot'",
    ).fetch_one(&pool)
    };
    let initial_lsn = slot_lsn().await.unwrap();
    let mut legacy_config = config.clone();
    legacy_config.cdc_backend = None;
    legacy_config.publication = None;
    let mut restored = PostgresSource::new(
        1,
        legacy_config,
        Some(legacy_pending_advance("FFFFFFFF/FFFFFFFF")),
    );
    assert!(
        restored
            .open()
            .await
            .unwrap_err()
            .to_string()
            .contains("exceeds current server WAL")
    );
    assert_eq!(slot_lsn().await.unwrap(), initial_lsn);

    write_product_transaction(&pool).await;
    let first = source.poll().await.unwrap();
    let records = assert_product_records(&first);
    source
        .on_batch_result(SourceBatchResult::Nack)
        .await
        .unwrap();
    assert_eq!(slot_lsn().await.unwrap(), initial_lsn);
    let replay = source.poll().await.unwrap();
    assert_eq!(first.messages.len(), replay.messages.len());
    for (first, replay) in first.messages.iter().zip(&replay.messages) {
        assert_eq!(first.id, replay.id);
        assert_eq!(first.payload, replay.payload);
        assert_eq!(first.timestamp, replay.timestamp);
    }
    assert_ne!(replay.messages[0].id, replay.messages[1].id);
    source.close().await.unwrap();
    assert_legacy_replay(&pool, &config, &records[0], first.messages[0].id).await;
    let mut wrong_config = config.clone();
    wrong_config.replication_slot = Some("other_slot".into());
    let mut wrong = PostgresSource::new(
        1,
        wrong_config,
        replay
            .state
            .as_ref()
            .map(|state| ConnectorState(state.0.clone())),
    );
    assert!(
        wrong
            .open()
            .await
            .unwrap_err()
            .to_string()
            .contains("differs in slot")
    );
    let mut restarted = PostgresSource::new(1, config.clone(), replay.state);
    restarted.open().await.unwrap();
    let retirement = restarted.poll().await.unwrap();
    assert_ne!(slot_lsn().await.unwrap(), initial_lsn);
    assert!(retirement.messages.is_empty());
    assert!(retirement.state.is_some());
    restarted
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    assert!(restarted.poll().await.unwrap().messages.is_empty());
    restarted.close().await.unwrap();
    sqlx::query("SELECT pg_drop_replication_slot('products_slot')")
        .execute(&pool)
        .await
        .unwrap();
    let mut missing = PostgresSource::new(1, config, retirement.state);
    assert!(
        missing.open().await.is_err(),
        "a saved source cannot start from a fresh slot"
    );
}

async fn write_product_transaction(pool: &Pool<Postgres>) {
    sqlx::raw_sql(
        r#"BEGIN;
           INSERT INTO products VALUES (7, repeat('x', 50000), 12345678901234567890.1234, '{"count":42, "exact":0.12345678901234567890123456789}');
           INSERT INTO ignored VALUES (8);
           UPDATE products SET id=9 WHERE id=7;
           UPDATE products SET label=NULL WHERE id=9;
           DELETE FROM products WHERE id=9;
           COMMIT;"#,
    ).execute(pool).await.unwrap();
}

fn assert_product_records(first: &iggy_connector_sdk::ProducedMessages) -> Vec<Value> {
    let records = first
        .messages
        .iter()
        .map(|message| serde_json::from_slice::<Value>(&message.payload).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 4);
    assert_eq!(records[0]["data"]["price"], "12345678901234567890.1234");
    assert_eq!(records[0]["data"]["details"]["count"], 42);
    assert!(
        std::str::from_utf8(&first.messages[0].payload)
            .unwrap()
            .contains("0.12345678901234567890123456789")
    );
    assert_eq!(records[1]["old_data"], json!({"id":7}));
    assert_eq!(records[1]["data"]["id"], 9);
    assert!(records[1]["data"].get("label").is_none());
    assert_eq!(records[2]["data"].get("label"), Some(&Value::Null));
    assert_eq!(records[3]["data"], json!({"id":9}));
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record["commit_lsn"], records[0]["commit_lsn"]);
        assert_eq!(record["transaction_event_index"], index);
        assert_eq!(record["schema_name"], "public");
        assert_eq!(record["table_name"], "products");
    }
    records
}

async fn assert_legacy_replay(
    pool: &Pool<Postgres>,
    config: &PostgresSourceConfig,
    first_record: &Value,
    first_id: Option<u128>,
) {
    let options = pool.connect_options();
    let endpoint = serde_json::to_vec(&(
        options.get_host(),
        options.get_port(),
        options.get_socket(),
        "postgres",
        "products_slot",
        "pgoutput",
        "Product Events",
    ))
    .unwrap();
    let old_namespace = Uuid::new_v5(&Uuid::NAMESPACE_URL, &endpoint);
    let old_state = ConnectorState::serialize(
        &(
            chrono::Utc::now(),
            json!({}),
            0u64,
            Vec::<String>::new(),
            old_namespace,
        ),
        "PostgreSQL",
        1,
    );
    let mut upgraded = PostgresSource::new(1, config.clone(), old_state);
    upgraded.open().await.unwrap();
    let legacy_replay = upgraded.poll().await.unwrap();
    let (high, low) = first_record["commit_lsn"]
        .as_str()
        .unwrap()
        .split_once('/')
        .unwrap();
    let lsn =
        (u64::from_str_radix(high, 16).unwrap() << 32) | u64::from_str_radix(low, 16).unwrap();
    let old_transaction = Uuid::new_v5(&old_namespace, &lsn.to_be_bytes());
    assert_eq!(
        legacy_replay.messages[0].id,
        Some(Uuid::new_v5(&old_transaction, &0u64.to_be_bytes()).as_u128())
    );
    assert_ne!(legacy_replay.messages[0].id, first_id);
    upgraded.close().await.unwrap();
}

#[tokio::test]
async fn given_published_tables_when_schema_changes_should_refresh_columns_and_filter_by_schema() {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA app;
         CREATE TABLE app.events(id int PRIMARY KEY, label text);
         ALTER TABLE app.events REPLICA IDENTITY FULL;
         CREATE TABLE public.events (id int PRIMARY KEY);
         CREATE PUBLICATION events FOR TABLE app.events, public.events",
    )
    .execute(&pool)
    .await
    .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "connection_string": postgres.connection_string, "tables":["app.events"], "mode":"cdc",
        "cdc_backend":"pgoutput", "publication":"events", "replication_slot":"events_slot",
        "create_replication_slot":false, "poll_interval":"1ms", "max_connections":1,
        "capture_operations":["INSERT", "UPDATE", "TRUNCATE"]
    }))
    .unwrap();
    let mut source = PostgresSource::new(1, config, None);
    assert!(source.open().await.is_err());
    sqlx::query("SELECT pg_create_logical_replication_slot('events_slot','pgoutput')")
        .execute(&pool)
        .await
        .unwrap();
    source.open().await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO public.events VALUES (2); INSERT INTO app.events VALUES (1,'before');",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE DOMAIN app.document AS jsonb;
         CREATE DOMAIN app.details AS app.document;
         ALTER TABLE app.events ADD COLUMN available boolean, ADD COLUMN details app.details",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(r#"UPDATE app.events SET available=true, details='{"count":3}' WHERE id=1"#)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("TRUNCATE app.events, public.events")
        .execute(&pool)
        .await
        .unwrap();
    let batch = source.poll().await.unwrap();
    let records = batch
        .messages
        .iter()
        .map(|message| serde_json::from_slice::<Value>(&message.payload).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["data"], json!({"id":1, "label":"before"}));
    assert_eq!(
        records[1]["data"],
        json!({"id":1, "label":"before", "available":true, "details":{"count":3}})
    );
    assert_eq!(
        records[1]["old_data"],
        json!({"id":1, "label":"before", "available":null, "details":null})
    );
    assert_eq!(records[2]["operation_type"], "TRUNCATE");
    assert_eq!(records[2]["data"], json!({}));
    assert!(records.iter().all(|record| record["schema_name"] == "app"));
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    source.close().await.unwrap();
}

#[tokio::test]
async fn given_fresh_idle_slot_when_checkpointed_should_refuse_to_recreate_it_after_loss() {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql("CREATE TABLE idle_items(id integer PRIMARY KEY); CREATE PUBLICATION idle_items_pub FOR TABLE idle_items").execute(&pool).await.unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "connection_string": postgres.connection_string, "tables": [], "mode":"cdc", "cdc_backend":"pgoutput",
        "publication":"idle_items_pub", "replication_slot":"idle_items_slot", "poll_interval":"0s"
    })).unwrap();
    let mut source = PostgresSource::new(1, config.clone(), None);
    source.open().await.unwrap();
    let batch = source.poll().await.unwrap();
    assert!(batch.messages.is_empty());
    let saved = batch
        .state
        .expect("the first idle poll must persist the slot binding");
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    source.close().await.unwrap();
    sqlx::query("SELECT pg_drop_replication_slot('idle_items_slot')")
        .execute(&pool)
        .await
        .unwrap();
    let mut restarted = PostgresSource::new(1, config, Some(saved));
    assert!(
        restarted
            .open()
            .await
            .unwrap_err()
            .to_string()
            .contains("does not exist")
    );
}

#[tokio::test]
async fn given_live_endpoint_switch_when_cdc_peeks_or_advances_should_preserve_the_other_slot() {
    let source_db = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let replacement_db = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let source_pool = source_db.create_pool().await.unwrap();
    let replacement_pool = replacement_db.create_pool().await.unwrap();
    prepare_overlapping_slots(&source_pool, &replacement_pool).await;
    let slot_lsn = || {
        sqlx::query_scalar::<_, String>(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='history_slot'",
    ).fetch_one(&replacement_pool)
    };
    let initial_lsn = slot_lsn().await.unwrap();

    for result in [SourceBatchResult::Ack, SourceBatchResult::Nack] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let original = source_db
            .connection_string
            .split_once('@')
            .unwrap()
            .1
            .to_owned();
        let replacement = replacement_db
            .connection_string
            .split_once('@')
            .unwrap()
            .1
            .to_owned();
        let (switch, switch_requested) = oneshot::channel::<()>();
        let (ready, switched) = oneshot::channel();
        let proxy = tokio::spawn(async move {
            tokio::select! {
                () = relay_connections(&listener, &original) => {}
                _ = switch_requested => {}
            }
            ready.send(()).unwrap();
            relay_connections(&listener, &replacement).await;
        });
        let config: PostgresSourceConfig = serde_json::from_value(json!({
            "connection_string": format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
            "tables":[], "mode":"cdc", "cdc_backend":"pgoutput", "publication":"history_items_pub",
            "replication_slot":"history_slot", "create_replication_slot":false, "max_connections":1,
            "poll_interval":"0s", "retry_delay":"1ms"
        }))
        .unwrap();
        let mut source = PostgresSource::new(1, config.clone(), None);
        source.open().await.unwrap();
        let batch = source.poll().await.unwrap();
        assert_eq!(batch.messages.len(), 1);
        source.on_batch_result(result).await.unwrap();
        switch.send(()).unwrap();
        switched.await.unwrap();
        if result == SourceBatchResult::Ack {
            for _ in 0..2 {
                assert!(source.poll().await.unwrap().messages.is_empty());
                source
                    .on_batch_result(SourceBatchResult::Ack)
                    .await
                    .unwrap();
            }
            assert!(source.poll().await.unwrap().messages.is_empty());
            assert!(
                source
                    .on_batch_result(SourceBatchResult::Ack)
                    .await
                    .is_err()
            );
        } else {
            assert!(
                source
                    .poll()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("WAL history changed")
            );
        }
        source.close().await.unwrap();
        let mut restarted = PostgresSource::new(1, config, batch.state);
        assert!(
            restarted
                .open()
                .await
                .unwrap_err()
                .to_string()
                .contains("WAL history changed")
        );
        assert_eq!(slot_lsn().await.unwrap(), initial_lsn);
        proxy.abort();
    }
}

async fn prepare_overlapping_slots(
    source_pool: &Pool<Postgres>,
    replacement_pool: &Pool<Postgres>,
) {
    for pool in [source_pool, replacement_pool] {
        sqlx::raw_sql(
            "CREATE TABLE history_items(id integer PRIMARY KEY);
             CREATE PUBLICATION history_items_pub FOR TABLE history_items",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("SELECT pg_create_logical_replication_slot('history_slot','pgoutput')")
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT pg_logical_emit_message(false,'padding',repeat('x', 1048576))")
        .execute(source_pool)
        .await
        .unwrap();
    for pool in [source_pool, replacement_pool] {
        sqlx::query("INSERT INTO history_items VALUES (1)")
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("SELECT pg_logical_emit_message(false,'padding',repeat('x', 3145728))")
        .execute(replacement_pool)
        .await
        .unwrap();
    let target: String = sqlx::query_scalar("SELECT pg_current_wal_flush_lsn()::text")
        .fetch_one(source_pool)
        .await
        .unwrap();
    let overlaps: bool = sqlx::query_scalar("SELECT confirmed_flush_lsn < $1::text::pg_lsn AND pg_current_wal_flush_lsn() >= $1::text::pg_lsn FROM pg_replication_slots WHERE slot_name='history_slot'")
        .bind(target).fetch_one(replacement_pool).await.unwrap();
    assert!(overlaps);
}

async fn relay_connections(listener: &TcpListener, address: &str) {
    loop {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(address).await.unwrap();
        let _ = copy_bidirectional(&mut client, &mut server).await;
    }
}

#[tokio::test]
async fn given_legacy_pending_advance_when_restarted_should_replay_from_the_slot() {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::query("CREATE TABLE legacy_items(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("SELECT pg_create_logical_replication_slot('legacy_slot','test_decoding')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO legacy_items VALUES (1)")
        .execute(&pool)
        .await
        .unwrap();
    let target: String = sqlx::query_scalar("SELECT pg_current_wal_flush_lsn()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "connection_string":postgres.connection_string, "tables":["legacy_items"], "mode":"cdc",
        "replication_slot":"legacy_slot", "max_connections":1, "poll_interval":"0s"
    }))
    .unwrap();
    let mut source = PostgresSource::new(1, config, Some(legacy_pending_advance(&target)));
    source.open().await.unwrap();
    let batch = source.poll().await.unwrap();
    assert_eq!(batch.messages.len(), 1);
    let payload: Value = serde_json::from_slice(&batch.messages[0].payload).unwrap();
    assert_eq!(payload["data"]["id"], 1);
    assert!(batch.state.is_some());
    source.close().await.unwrap();
}

fn legacy_pending_advance(lsn: &str) -> ConnectorState {
    #[derive(Serialize)]
    enum LegacyPendingOperation<'a> {
        AdvanceReplicationSlot { lsn: &'a str },
    }

    let state = (
        chrono::Utc::now(),
        HashMap::<String, String>::new(),
        0u64,
        [LegacyPendingOperation::AdvanceReplicationSlot { lsn }],
    );
    ConnectorState::serialize(&state, "PostgreSQL", 1).expect("legacy checkpoint should serialize")
}

#[tokio::test]
async fn given_filtered_transaction_when_replayed_should_keep_original_event_indexes_and_float_values()
 {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql("CREATE TABLE readings(id int PRIMARY KEY, value float8); CREATE TABLE noise(id int PRIMARY KEY); CREATE PUBLICATION telemetry FOR TABLE readings, noise").execute(&pool).await.unwrap();
    let config = serde_json::from_value(json!({
        "connection_string": postgres.connection_string, "tables":["readings"], "mode":"cdc", "cdc_backend":"pgoutput",
        "publication":"telemetry", "replication_slot":"readings_slot", "poll_interval":"0s", "capture_operations":["INSERT"]
    })).unwrap();
    let mut source = PostgresSource::new(1, config, None);
    source.open().await.unwrap();
    sqlx::raw_sql("BEGIN; INSERT INTO noise VALUES(1); INSERT INTO readings VALUES(1, 'Infinity'); UPDATE readings SET value=1 WHERE id=1; INSERT INTO readings VALUES(2, '-Infinity'), (3, 'NaN'), (4, 0.125); COMMIT").execute(&pool).await.unwrap();
    let batch = source.poll().await.unwrap();
    let records: Vec<Value> = batch
        .messages
        .iter()
        .map(|message| serde_json::from_slice(&message.payload).unwrap())
        .collect();
    let positions: Vec<_> = records
        .iter()
        .map(|record| record["transaction_event_index"].as_u64().unwrap())
        .collect();
    let values: Vec<_> = records
        .iter()
        .map(|record| record["data"]["value"].clone())
        .collect();
    assert_eq!(positions, [1, 3, 4, 5]);
    assert_eq!(
        values,
        [
            json!("Infinity"),
            json!("-Infinity"),
            json!("NaN"),
            json!(0.125)
        ]
    );
    source
        .on_batch_result(SourceBatchResult::Nack)
        .await
        .unwrap();
    let replay = source.poll().await.unwrap();
    assert_eq!(batch.messages.len(), replay.messages.len());
    for (first, replayed) in batch.messages.iter().zip(replay.messages) {
        assert_eq!(first.id, replayed.id);
        assert_eq!(first.payload, replayed.payload);
    }
    source.close().await.unwrap();
}
