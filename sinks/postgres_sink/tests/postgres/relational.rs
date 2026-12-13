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

use iggy_connector_postgres_sink::{PostgresSink, PostgresSinkConfig};
use iggy_connector_sdk::{ConsumedMessage, MessagesMetadata, Payload, Schema, Sink, TopicMetadata};
use iggy_connector_testing::postgres::PostgresContainer;
use serde::Serialize;
use serde_json::{Value, json};

#[tokio::test]
async fn given_vector_rows_when_upsert_repeats_a_key_should_keep_last_typed_row() {
    let postgres = PostgresContainer::start_with_pgvector().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE EXTENSION vector;
         CREATE SCHEMA target;
         CREATE DOMAIN target.required_boolean AS boolean NOT NULL;
         CREATE TABLE target.items (tenant text COLLATE \"C\", id int, embedding vector(3), included target.required_boolean DEFAULT true, PRIMARY KEY (tenant,id))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut sink = open(
        &postgres,
        json!({
            "write_mode":"upsert", "target_schema":"target", "target_table":"items",
            "columns":["tenant","id","embedding"], "key_columns":["tenant","id"]
        }),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    let rows = [
        json!({"tenant":"a","id":1,"embedding":[1,2,3]}),
        json!({"tenant":"b","id":1,"embedding":[3,2,1]}),
        json!({"tenant":"a","id":1,"embedding":[4,5,6],"included":false}),
    ];
    for _ in 0..2 {
        send(&sink, 0, &rows).await.unwrap();
    }
    let stored: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT tenant, embedding::text, included FROM target.items ORDER BY tenant",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        [
            ("a".to_owned(), "[4,5,6]".to_owned(), true),
            ("b".to_owned(), "[3,2,1]".to_owned(), true)
        ]
    );
    let error = send(&sink, 3, &[json!({"tenant":"a","id":2,"embedding":[1,2]})])
        .await
        .unwrap_err();
    assert!(error.is_permanent());
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_cdc_batch_when_replayed_should_keep_key_changes_and_checkpoint_atomic() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE DOMAIN required_text AS text NOT NULL;
         CREATE TABLE items (id int PRIMARY KEY, label text, detail required_text DEFAULT 'unknown', extra required_text DEFAULT 'defaulted');
         CREATE TABLE offsets (stream text, topic text, target_table text NOT NULL, partition_id bigint, last_offset bigint NOT NULL, last_commit_lsn pg_lsn, last_event_index bigint, PRIMARY KEY (stream,topic,partition_id,target_table))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut sink = open(
        &postgres,
        json!({
            "write_mode":"cdc","target_table":"items","columns":["id","label","detail"],
            "key_columns":["id"],"checkpoint_table":"offsets","source_schema":"public"
        }),
    )
    .await;
    let no_position = event("INSERT", json!({"id": 9}), Value::Null);
    assert!(
        send(&sink, 0, std::slice::from_ref(&no_position))
            .await
            .unwrap_err()
            .to_string()
            .contains("at_least_once")
    );
    sink.enable_at_least_once().unwrap();
    assert!(
        send(&sink, 0, &[no_position])
            .await
            .unwrap_err()
            .to_string()
            .contains("commit_lsn")
    );
    let mut changes = [
        event(
            "INSERT",
            json!({"id":1,"label":"original","detail":"large"}),
            Value::Null,
        ),
        event("UPDATE", json!({"id":2,"label":null}), json!({"id":1})),
        event(
            "INSERT",
            json!({"id":1,"label":"other","detail":"replacement"}),
            Value::Null,
        ),
    ];
    for (index, change) in changes.iter_mut().enumerate() {
        change["commit_lsn"] = json!("2/AB");
        change["transaction_event_index"] = json!(index);
    }
    send(&sink, 0, &changes).await.unwrap();
    let checkpoint_version =
        || sqlx::query_scalar::<_, String>("SELECT ctid::text FROM offsets").fetch_one(&pool);
    let before_replay = checkpoint_version().await.unwrap();
    send(&sink, 0, &changes).await.unwrap();
    assert_eq!(checkpoint_version().await.unwrap(), before_replay);
    send(&sink, 3, &changes).await.unwrap();
    let stored: Vec<(i32, Option<String>, String)> =
        sqlx::query_as("SELECT id,label,detail FROM items ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored,
        [
            (1, Some("other".to_owned()), "replacement".to_owned()),
            (2, None, "large".to_owned())
        ]
    );
    check_failed_update(&pool, &sink).await;
    check_repeated_inserts(&pool, &sink).await;
    let mut patch = event("UPDATE", json!({"label":"recreated"}), json!({"id":2}));
    patch["commit_lsn"] = json!("10/3");
    patch["transaction_event_index"] = json!(0);
    send(&sink, 0, &[patch]).await.unwrap();
    let result: (String, i64) =
        sqlx::query_as("SELECT label, last_offset FROM items, offsets WHERE id=2")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(result, ("recreated".into(), 0));
    sqlx::query("CREATE TABLE items_copy (LIKE items INCLUDING ALL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut other = open(&postgres, json!({
        "write_mode":"cdc","source_table":"items","target_table":"items_copy","columns":["id","label","detail"],
        "key_columns":["id"],"checkpoint_table":"offsets","source_schema":"public"
    })).await;
    other.enable_at_least_once().unwrap();
    send(&other, 0, &changes).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM items_copy")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 2);
    other.close().await.unwrap();
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_ignored_envelope_conflicts_when_replayed_should_preserve_new_ids() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    let mut sink = open(
        &postgres,
        json!({
            "write_mode": "ignore",
            "auto_create_table": true,
            "target_schema": "public",
            "target_table": "item.logs",
            "payload_format": "json"
        }),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    send(&sink, 0, &[json!("first")]).await.unwrap();
    send(&sink, 0, &[json!("duplicate"), json!("new")])
        .await
        .unwrap();
    let stored: Vec<(Value, String, i32)> = sqlx::query_as(
        "SELECT payload,iggy_topic,iggy_partition_id FROM public.\"item.logs\" ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        [
            (json!("first"), "changes".to_owned(), 7),
            (json!("new"), "changes".to_owned(), 7)
        ]
    );
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_read_only_session_when_writer_recovers_should_reconnect_and_retry() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE items (id numeric PRIMARY KEY, payload bytea);
         CREATE ROLE sink_writer LOGIN PASSWORD 'test_writer';
         GRANT INSERT, SELECT ON items TO sink_writer;
         ALTER ROLE sink_writer SET default_transaction_read_only = on",
    )
    .execute(&pool)
    .await
    .unwrap();
    let writer_url =
        postgres
            .connection_string
            .replacen("postgres:postgres@", "sink_writer:test_writer@", 1);
    let options = json!({
        "connection_string":format!("{writer_url}/postgres"),"target_table":"items","write_mode":"ignore",
        "include_metadata":false,"include_checksum":false,"include_origin_timestamp":false,
        "max_connections":1,"retry_delay":"1ms"
    });
    let config: PostgresSinkConfig = serde_json::from_value(options).unwrap();
    let mut sink = PostgresSink::new(1, config);
    sink.open().await.unwrap();
    let initial: i32 =
        sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE usename='sink_writer'")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("ALTER ROLE sink_writer RESET default_transaction_read_only")
        .execute(&pool)
        .await
        .unwrap();
    send(&sink, 0, &[json!("delivered")]).await.unwrap();
    let (writer_pid, count): (i32, i64) = sqlx::query_as(
        "SELECT pid, (SELECT count(*) FROM items)
         FROM pg_stat_activity WHERE usename = 'sink_writer' AND pid <> $1",
    )
    .bind(initial)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_ne!(writer_pid, initial);
    assert_eq!(count, 1);
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_missing_unique_key_when_opening_upsert_should_identify_invalid_table() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::query("CREATE TABLE items (id integer)")
        .execute(&pool)
        .await
        .unwrap();
    let options = json!({"connection_string": postgres.connection_string, "target_table":"items","write_mode":"upsert","columns":["id"],"key_columns":["id"]});
    let mut sink = PostgresSink::new(1, serde_json::from_value(options).unwrap());
    assert!(
        sink.open()
            .await
            .unwrap_err()
            .to_string()
            .contains("unique index on id")
    );
}

#[tokio::test]
async fn given_conflict_indexes_when_opening_sink_should_accept_only_compatible_arbiters() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE EXTENSION citext;
         CREATE DOMAIN short_name AS varchar(32);
         CREATE TABLE compatible (id short_name);
         CREATE UNIQUE INDEX normal_names ON compatible (id DESC);
         CREATE UNIQUE INDEX pattern_names ON compatible (id text_pattern_ops);
         CREATE TABLE collations (id text PRIMARY KEY);
         CREATE UNIQUE INDEX other_collation ON collations (id COLLATE \"C\");
         CREATE TABLE classes (id citext PRIMARY KEY);
         CREATE UNIQUE INDEX other_equality ON classes (id, id text_ops) WHERE true;
         CREATE TABLE deferred (id int PRIMARY KEY, UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = |table, mode| {
        json!({"connection_string":postgres.connection_string, "target_table":table,
        "write_mode":mode, "columns":["id"], "key_columns":["id"]})
    };
    let mut compatible = open(&postgres, options("compatible", "upsert")).await;
    send(
        &compatible,
        0,
        &[json!({"id":"first"}), json!({"id":"first"})],
    )
    .await
    .unwrap();
    compatible.close().await.unwrap();
    for (table, mode) in [
        ("classes", "upsert"),
        ("collations", "upsert"),
        ("deferred", "ignore"),
    ] {
        let mut sink = PostgresSink::new(1, serde_json::from_value(options(table, mode)).unwrap());
        let error = sink.open().await.unwrap_err();
        assert!(
            error.to_string().contains("unique index"),
            "{table}: {error}"
        );
    }
    let mut ignore = open(&postgres, options("classes", "ignore")).await;
    send(&ignore, 0, &[json!({"id":"ONE"}), json!({"id":"one"})])
        .await
        .unwrap();
    ignore.close().await.unwrap();
}

#[tokio::test]
async fn given_ignore_chunk_failure_when_replayed_should_keep_first_value() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::query("CREATE TABLE items (id int PRIMARY KEY, label text CONSTRAINT reject_first CHECK (label <> 'first'))")
        .execute(&pool).await.unwrap();
    let mut sink = open(
        &postgres,
        json!({"target_table":"items","write_mode":"ignore",
        "columns":["id","label"],"key_columns":["id"],"batch_size":1}),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    let rows = [
        json!({"id":7,"label":"first"}),
        json!({"id":7,"label":"later"}),
    ];
    assert!(send(&sink, 0, &rows).await.is_err());
    sqlx::query("ALTER TABLE items DROP CONSTRAINT reject_first")
        .execute(&pool)
        .await
        .unwrap();
    send(&sink, 0, &rows).await.unwrap();
    let label: String = sqlx::query_scalar("SELECT label FROM items")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(label, "first");
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_incomplete_replay_checkpoint_when_consuming_should_leave_destination_and_offset_unchanged()
 {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    let mut sink = open_checkpointed_items(&postgres, &pool).await;
    sqlx::query("INSERT INTO offsets VALUES('events','changes',7,'public.items',12,NULL,NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut insert = event("INSERT", json!({"id":1}), Value::Null);
    insert["commit_lsn"] = json!("2/AB");
    insert["transaction_event_index"] = json!(0);
    let error = send(&sink, 13, &[insert]).await.unwrap_err();
    assert!(error.is_permanent() && error.to_string().contains("has no WAL position"));
    let state: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM items), last_offset FROM offsets")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(state, (0, 12));
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_invalid_cdc_event_when_delivered_after_a_valid_insert_should_reject_the_whole_chunk()
{
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    let mut sink = open_checkpointed_items(&postgres, &pool).await;
    let mut first = event("INSERT", json!({"id":1}), Value::Null);
    first["commit_lsn"] = json!("2/AB");
    first["transaction_event_index"] = json!(0);
    let mut second = first.clone();
    second["data"]["id"] = json!(2);
    second["transaction_event_index"] = json!(1);
    for (field, invalid, expected) in [
        ("commit_lsn", json!("1/100000000"), "invalid commit_lsn"),
        (
            "transaction_event_index",
            Value::Null,
            "must occur together",
        ),
        ("schema_name", json!("other"), "unexpected CDC source"),
        ("data", json!({"id":null}), "missing or null"),
        ("data", json!("broken"), "invalid CDC envelope"),
    ] {
        let mut bad = second.clone();
        bad[field] = invalid;
        let error = send(&sink, 20, &[first.clone(), bad]).await.unwrap_err();
        assert!(error.is_permanent(), "{error}");
        let message = error.to_string();
        assert!(
            message.contains(expected) && message.contains("offset 21"),
            "{message}"
        );
        let counts: (i64, i64) =
            sqlx::query_as("SELECT (SELECT count(*) FROM items),(SELECT count(*) FROM offsets)")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(counts, (0, 0));
    }
    send(&sink, 20, &[first, second]).await.unwrap();
    let result: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM items),last_offset FROM offsets")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(result, (2, 21));
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_concurrent_first_checkpoint_when_writer_commits_should_use_the_winning_wal_position()
{
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    let mut sink = open_checkpointed_items(&postgres, &pool).await;
    let mut winner = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *winner)
        .await
        .unwrap();
    sqlx::raw_sql(
        "INSERT INTO items VALUES (1);
                   INSERT INTO offsets VALUES ('events','changes',7,'public.items',8,'2/AB',0)",
    )
    .execute(&mut *winner)
    .await
    .unwrap();
    let mut replay = event("DELETE", json!({"id":1}), Value::Null);
    replay["commit_lsn"] = json!("2/AA");
    replay["transaction_event_index"] = json!(0);
    let events = [replay];
    let observer = postgres.create_pool().await.unwrap();
    let release_winner = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))")
                    .bind(pid).fetch_one(&observer).await.unwrap();
                if waiting { break; }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.expect("the sink must contend for the uncommitted checkpoint");
        winner.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(send(&sink, 9, &events), release_winner);
    result.unwrap();
    let stored: (i64, i64, String) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM items), last_offset, last_commit_lsn::text FROM offsets",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (1, 9, "2/AB".into()));
    sink.close().await.unwrap();
}

async fn check_failed_update(pool: &sqlx::PgPool, sink: &PostgresSink) {
    let mut invalid = [
        event("DELETE", json!({"id":1}), Value::Null),
        event(
            "UPDATE",
            json!({"id":20,"label":"no such row"}),
            Value::Null,
        ),
    ];
    for (index, change) in invalid.iter_mut().enumerate() {
        change["commit_lsn"] = json!("10/1");
        change["transaction_event_index"] = json!(index);
    }
    assert!(send(sink, 6, &invalid).await.unwrap_err().is_permanent());
    let saved: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM items),last_offset FROM offsets")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(saved, (2, 5));
    send(sink, 6, &invalid[..1]).await.unwrap();
    send(sink, 6, &invalid[..1]).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM items")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

async fn check_repeated_inserts(pool: &sqlx::PgPool, sink: &PostgresSink) {
    sqlx::raw_sql(
        "CREATE TABLE audit(seq bigint GENERATED ALWAYS AS IDENTITY, label text);
         CREATE TABLE insert_statements(id int);
         CREATE FUNCTION audit_insert() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO insert_statements VALUES (1);
             RETURN NULL;
         END $$;
         CREATE TRIGGER record_insert AFTER INSERT ON items FOR EACH STATEMENT EXECUTE FUNCTION audit_insert();
         CREATE FUNCTION audit_label() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO audit(label) VALUES (NEW.label);
             RETURN NEW;
         END $$;
         CREATE TRIGGER record_label AFTER INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION audit_label()",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut run = (0..100)
        .map(|index| {
            let mut change = event(
                "INSERT",
                json!({"id":index%50+10,"label":index.to_string(),"detail":"present"}),
                Value::Null,
            );
            change["commit_lsn"] = json!("10/2");
            change["transaction_event_index"] = json!(index);
            change
        })
        .collect::<Vec<_>>();
    run[50]["data"]["id"] = json!("010");
    send(sink, 7, &run).await.unwrap();
    let statements: i64 = sqlx::query_scalar("SELECT count(*) FROM insert_statements")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(statements, 2);
    let labels: Vec<String> = sqlx::query_scalar("SELECT label FROM audit ORDER BY seq")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(
        labels,
        (0..100).map(|index| index.to_string()).collect::<Vec<_>>()
    );
}

async fn open_checkpointed_items(
    postgres: &PostgresContainer,
    pool: &sqlx::PgPool,
) -> PostgresSink {
    sqlx::raw_sql(
        "CREATE TABLE items(id int PRIMARY KEY);
        CREATE TABLE offsets(stream text, topic text, partition_id bigint, target_table text,
            last_offset bigint NOT NULL, last_commit_lsn pg_lsn, last_event_index bigint,
            PRIMARY KEY(stream,topic,partition_id,target_table))",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut sink = open(
        postgres,
        json!({
            "write_mode":"cdc","target_table":"items","source_schema":"public",
            "columns":["id"],"key_columns":["id"],"checkpoint_table":"offsets"
        }),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    sink
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Test events are built from temporary JSON values"
)]
fn event(operation: &str, data: Value, old: Value) -> Value {
    json!({"table_name":"items","schema_name":"public","operation_type":operation,"data":data,"old_data":old})
}

pub async fn open(postgres: &PostgresContainer, mut options: Value) -> PostgresSink {
    options["connection_string"] = Value::String(postgres.connection_string.clone());
    let config: PostgresSinkConfig = serde_json::from_value(options).unwrap();
    let mut sink = PostgresSink::new(1, config);
    sink.open().await.unwrap();
    sink
}

pub async fn send(
    sink: &PostgresSink,
    offset: u64,
    rows: &[impl Serialize + Sync],
) -> Result<(), iggy_connector_sdk::Error> {
    let messages = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let offset = offset + index as u64;
            ConsumedMessage {
                id: u128::from(offset) + 1,
                offset,
                checksum: 0,
                timestamp: 0,
                origin_timestamp: 0,
                headers: None,
                payload: Payload::Raw(serde_json::to_vec(row).unwrap()),
            }
        })
        .collect();
    sink.consume(
        &TopicMetadata {
            stream: "events".into(),
            topic: "changes".into(),
        },
        MessagesMetadata {
            partition_id: 7,
            current_offset: offset,
            schema: Schema::Json,
        },
        messages,
    )
    .await
}
