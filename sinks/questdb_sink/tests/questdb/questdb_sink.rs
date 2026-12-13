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

use bytes::Bytes;
use iggy::prelude::{HeaderKey, HeaderKind, HeaderValue, IggyClient, IggyMessage, Partitioning};
use iggy_common::{Identifier, IggyTimestamp, MessageClient};
use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;

use super::{POLL_ATTEMPTS, POLL_INTERVAL_MS, TEST_MESSAGE_COUNT};
use crate::fixtures::{
    OVERSIZED_FRAME_CAP, QuestDbOps, QuestDbSinkAtLeastOnceFixture,
    QuestDbSinkAtLeastOnceOversizedFixture, QuestDbSinkAtLeastOnceRejectionFixture,
    QuestDbSinkAtLeastOnceSplitFixture, QuestDbSinkCoercionFixture,
    QuestDbSinkCustomTimestampFixture, QuestDbSinkDedupFixture, QuestDbSinkFixture,
    QuestDbSinkHeadersFixture, QuestDbSinkLocalDurableFixture, QuestDbSinkOriginTimestampFixture,
    QuestDbSinkOutageFixture, QuestDbSinkOversizedFixture, QuestDbSinkPayloadTimestampFixture,
    QuestDbSinkRawFixture, QuestDbSinkServerRejectionFixture,
    QuestDbSinkServerRejectionSmallBatchFixture, QuestDbSinkServerRejectionStoreAndForwardFixture,
    QuestDbSinkServerTimestampFixture, QuestDbSinkSmallBatchFixture, QuestDbSinkSplitFixture,
    QuestDbSinkStoreAndForwardFixture, QuestDbSinkTextFixture, QuestDbSinkTypedFixture,
    QuestDbSinkTypedNumbersFixture, QuestDbSinkWindowedFixture,
};

fn message(id: u128, payload: &serde_json::Value) -> IggyMessage {
    IggyMessage::builder()
        .id(id)
        .payload(Bytes::from(
            serde_json::to_vec(payload).expect("Failed to serialize"),
        ))
        .build()
        .expect("Failed to build message")
}

/// `TestHarness` is injected into the annotated test bodies by the macro, so
/// this shared helper takes the already-built client instead.
async fn send(client: &IggyClient, mut messages: Vec<IggyMessage>) {
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::balanced(),
            &mut messages,
        )
        .await
        .expect("Failed to send messages");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_json_messages_when_consumed_should_write_rows(
    harness: &TestHarness,
    fixture: QuestDbSinkFixture,
) {
    let messages = (1..=u32::try_from(TEST_MESSAGE_COUNT).unwrap())
        .map(|i| {
            message(
                u128::from(i),
                &json!({"sensor_id": i, "temp": 20.0 + f64::from(i)}),
            )
        })
        .collect();
    send(&harness.root_client().await.unwrap(), messages).await;

    fixture
        .wait_for_rows(TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to wait for QuestDB rows");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_typed_payload_when_consumed_should_map_questdb_column_types(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedFixture,
) {
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(
            1,
            &json!({
                "side": "buy",
                "price": 2615.54,
                "amount": 7,
                "active": true,
                "note": "hello",
                "trade_id": "123e4567-e89b-12d3-a456-426614174000",
                "embedding": [1.5, 2.5, 3.5],
                "matrix": [[1.0, 2.0], [3.0, 4.0]],
                "meta": {"venue": "nyse"},
                "empty": [],
                "empty_nested": [[], []],
                "missing": null,
            }),
        )],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(columns.get("side").map(String::as_str), Some("SYMBOL"));
    assert_eq!(columns.get("price").map(String::as_str), Some("DOUBLE"));
    // `amount` is in integer_columns, so it stays LONG while every other number
    // takes the default DOUBLE.
    assert_eq!(columns.get("amount").map(String::as_str), Some("LONG"));
    assert_eq!(columns.get("active").map(String::as_str), Some("BOOLEAN"));
    assert_eq!(columns.get("note").map(String::as_str), Some("VARCHAR"));
    assert_eq!(columns.get("trade_id").map(String::as_str), Some("UUID"));
    assert_eq!(
        columns.get("embedding").map(String::as_str),
        Some("DOUBLE[]")
    );
    assert_eq!(
        columns.get("matrix").map(String::as_str),
        Some("DOUBLE[][]")
    );
    // A nested object has no QuestDB type, so it is stored as JSON text.
    assert_eq!(columns.get("meta").map(String::as_str), Some("VARCHAR"));
    // A null field and an empty array must not create a column at all.
    assert!(
        ["missing", "empty", "empty_nested"]
            .iter()
            .all(|name| !columns.contains_key(*name)),
        "a null field or an empty array created a column: {columns:?}"
    );
    // The message source carries microseconds, so the designated timestamp
    // is a `TIMESTAMP`, while the payload source test pins `TIMESTAMP_NS`.
    assert_eq!(
        columns.get("timestamp").map(String::as_str),
        Some("TIMESTAMP"),
        "{columns:?}"
    );
    // Metadata columns requested by this fixture.
    assert_eq!(
        columns.get("iggy_partition_id").map(String::as_str),
        Some("LONG")
    );
    assert_eq!(columns.get("iggy_offset").map(String::as_str), Some("LONG"));
    assert_eq!(
        columns.get("iggy_stream").map(String::as_str),
        Some("SYMBOL")
    );
    assert_eq!(
        columns.get("iggy_topic").map(String::as_str),
        Some("SYMBOL")
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_uuid_column_when_consumed_should_round_trip_canonical_form(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedFixture,
) {
    let fixture = &fixture.0;
    // Pins the lo/hi split. Getting it backwards yields a byte-reversed UUID
    // with no error anywhere, so only a round-trip catches it.
    let expected = "123e4567-e89b-12d3-a456-426614174000";
    send(
        &harness.root_client().await.unwrap(),
        vec![message(1, &json!({"side": "buy", "trade_id": expected}))],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let values = fixture.column_values("trade_id").await.expect("no values");
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].as_str(), Some(expected));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_nested_numeric_arrays_when_consumed_should_preserve_values(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedFixture,
) {
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(
            1,
            &json!({"side": "buy", "embedding": [1.5, 2.5, 3.5]}),
        )],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let values = fixture.column_values("embedding").await.expect("no values");
    assert_eq!(values.len(), 1);
    assert_eq!(values[0], json!([1.5, 2.5, 3.5]));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_integer_array_when_consumed_should_widen_to_double_array(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedFixture,
) {
    // QuestDB stores only DOUBLE arrays and rejects a LONG[] frame outright,
    // so the sink must widen rather than pass integers through.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(1, &json!({"side": "buy", "embedding": [1, 2, 3]}))],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(
        columns.get("embedding").map(String::as_str),
        Some("DOUBLE[]")
    );
    let values = fixture.column_values("embedding").await.expect("no values");
    assert_eq!(values[0], json!([1.0, 2.0, 3.0]));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_invalid_record_in_batch_when_consumed_should_write_the_rest(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedFixture,
) {
    // The middle record carries a malformed UUID, which validation refuses
    // before anything is written, so its siblings are unaffected.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![
            message(1, &json!({"side": "buy", "price": 1.0, "trade_id": "123e4567-e89b-12d3-a456-426614174000"})),
            message(2, &json!({"side": "sell", "price": 2.0, "trade_id": "definitely-not-a-uuid"})),
            message(3, &json!({"side": "buy", "price": 3.0, "trade_id": "00000000-0000-0000-0000-000000000002"})),
        ],
    )
    .await;

    fixture
        .wait_for_rows(2)
        .await
        .expect("the malformed record must be the only one dropped");

    let prices = fixture.column_values("price").await.expect("no values");
    let mut prices: Vec<f64> = prices
        .iter()
        .filter_map(serde_json::Value::as_f64)
        .collect();
    prices.sort_by(f64::total_cmp);
    assert_eq!(prices, vec![1.0, 3.0]);

    // The README calls the log line the only trace of a rejected record, so the
    // line has to carry what it takes to find that record again.
    let runtime = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available");
    let (stdout, stderr) = runtime.collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    let rejection = logs
        .lines()
        .find(|line| line.contains("rejected message"))
        .expect("no rejection was logged");
    assert!(
        rejection.contains("offset: 1") && rejection.contains("message_id: 2"),
        "the rejection must name the record: {rejection}"
    );
    assert!(
        rejection.contains("not a valid UUID"),
        "the rejection must give the reason: {rejection}"
    );
    // The fixture turns the payload preview on, so the line carries it too.
    assert!(
        rejection.contains("payload:"),
        "log_rejected_payload is on, so the preview must appear: {rejection}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_the_default_when_consumed_should_write_both_mixed_records(
    harness: &TestHarness,
    fixture: QuestDbSinkFixture,
) {
    // JSON writes 20.0 as 20, so a field arriving whole and fractional is
    // ordinary data. The default has to take both against a real server, not
    // only in a unit test, and the column has to end up a DOUBLE.
    send(
        &harness.root_client().await.unwrap(),
        vec![
            message(1, &json!({"sensor_id": 1, "temp": 20})),
            message(2, &json!({"sensor_id": 2, "temp": 20.5})),
        ],
    )
    .await;

    fixture
        .wait_for_rows(2)
        .await
        .expect("both records must survive the mixed number types");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(
        columns.get("temp").map(String::as_str),
        Some("DOUBLE"),
        "the whole-number record must not pin the column to LONG: {columns:?}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_declared_table_when_consumed_should_coerce_both_number_directions(
    harness: &TestHarness,
    fixture: QuestDbSinkCoercionFixture,
) {
    // The README's claim that `numbers_as_double` is safe below 2^53 rests on
    // QuestDB coercing an incoming value to the column's declared type in both
    // directions. The fixture declares the columns opposite to what the
    // connector sends, so one record tests both, and `big` pins the loss above
    // 2^53 that the README documents as the reason `integer_columns` exists.
    let fixture = &fixture.0;
    let past_precision = 9_007_199_254_740_993i64;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(
            1,
            &json!({"measured": 7, "counted": 42, "big": past_precision}),
        )],
    )
    .await;

    fixture
        .wait_for_rows(1)
        .await
        .expect("a declared table must accept the record");

    // `measured` is in integer_columns, so the connector sent a LONG into a
    // DOUBLE column: widening.
    let measured = fixture.column_values("measured").await.expect("no values");
    assert_eq!(
        measured
            .iter()
            .filter_map(serde_json::Value::as_f64)
            .collect::<Vec<_>>(),
        vec![7.0],
        "a LONG into a DOUBLE column must widen"
    );

    // `counted` took the default, so the connector sent a DOUBLE into a LONG
    // column: narrowing. This is the direction the README depends on and the
    // one that was never verified.
    let counted = fixture.column_values("counted").await.expect("no values");
    assert_eq!(
        counted
            .iter()
            .filter_map(serde_json::Value::as_i64)
            .collect::<Vec<_>>(),
        vec![42],
        "a whole DOUBLE into a LONG column must coerce back to the integer"
    );

    // `big` also took the default, so it was rounded in the connector before the
    // frame existed. The declared LONG column cannot recover the lost bit, which
    // is exactly why a column past 2^53 has to be declared in integer_columns.
    let big = fixture.column_values("big").await.expect("no values");
    let stored = big
        .iter()
        .filter_map(serde_json::Value::as_i64)
        .collect::<Vec<_>>();
    assert_eq!(
        stored,
        vec![past_precision - 1],
        "a value past 2^53 is rounded by the f64 cast, and the column type cannot undo it"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_integer_columns_when_consumed_should_keep_the_declared_column_exact(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedFixture,
) {
    // A DOUBLE holds integers exactly only below 2^53, which is the cost of the
    // default, so a value past it has to come back byte for byte from the
    // declared column.
    let fixture = &fixture.0;
    let exact = 9_007_199_254_740_993i64;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(1, &json!({"amount": exact, "price": 1.5}))],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let amounts = fixture.column_values("amount").await.expect("no values");
    assert_eq!(
        amounts
            .iter()
            .filter_map(serde_json::Value::as_i64)
            .collect::<Vec<_>>(),
        vec![exact],
        "the declared column must survive the round trip exactly"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_many_conflicting_records_when_consumed_should_write_every_other_one(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedNumbersFixture,
) {
    let fixture = &fixture.0;
    // JSON has one number type, so a producer alternating whole and fractional
    // values for one field makes every second record disagree with the column
    // type the first one pinned. The client refuses those records and rolls each
    // one back, so the sink keeps the buffer and loses only them. An earlier
    // version counted recoveries and failed the whole batch past a cap, which
    // dropped the rows already buffered and every later chunk.
    let total = 24u32;
    let mut messages = Vec::new();
    for i in 0..total {
        let temp = if i % 2 == 0 { json!(20) } else { json!(20.5) };
        messages.push(message(
            u128::from(i + 1),
            &json!({"sensor_id": i, "temp": temp}),
        ));
    }
    send(&harness.root_client().await.unwrap(), messages).await;

    // The records sharing the pinned type are exactly the even ones, so the
    // count is an equality rather than a floor, and every one of the twelve has
    // to arrive. A cap that failed the batch would leave far fewer.
    let expected = (total / 2) as usize;
    fixture
        .wait_for_rows(expected)
        .await
        .expect("every record matching the pinned column type must survive");

    let ids = fixture.column_values("sensor_id").await.expect("no values");
    let mut ids: Vec<i64> = ids.iter().filter_map(serde_json::Value::as_i64).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        (0..i64::from(total))
            .filter(|i| i % 2 == 0)
            .collect::<Vec<_>>(),
        "the surviving records must be exactly the ones that agree on the type"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_rejected_record_before_a_conflicting_one_when_consumed_should_write_the_rest(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedNumbersFixture,
) {
    // Two records in one batch are refused for different reasons: one by this
    // mapping before anything is written, one by the client after it rolled the
    // row back. Both must cost one record, and the records around them must
    // still be written, which is what this pins. `numbers_as_double` is off, so
    // the mixed numbers still conflict.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![
            message(1, &json!({"sensor_id": 1, "temp": 20.5})),
            message(2, &json!({"bad.name": 1})),
            message(3, &json!({"sensor_id": 3, "temp": 21})),
            message(4, &json!({"sensor_id": 4, "temp": 22.5})),
            message(5, &json!({"sensor_id": 5, "temp": 23.5})),
        ],
    )
    .await;

    fixture
        .wait_for_rows(3)
        .await
        .expect("only the rejected and the conflicting record should be dropped");

    let ids = fixture.column_values("sensor_id").await.expect("no values");
    let mut ids: Vec<i64> = ids.iter().filter_map(serde_json::Value::as_i64).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![1, 4, 5],
        "the records around the two dropped ones must survive"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_record_whose_column_type_conflicts_when_consumed_should_write_the_rest(
    harness: &TestHarness,
    fixture: QuestDbSinkTypedNumbersFixture,
) {
    // QuestDB pins one type per column for the lifetime of a buffer, so a
    // record disagreeing with a column an earlier record defined is refused by
    // the client rather than by validation: nothing about the record alone says
    // it conflicts. The client rolls the half-written row back itself, so the
    // buffer stays usable and only the offending record is lost. This is the
    // `numbers_as_double = false` path, which is what makes mixed numbers reach
    // it.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![
            message(1, &json!({"sensor_id": 1, "temp": 20.5})),
            message(2, &json!({"sensor_id": 2, "temp": 21})),
            message(3, &json!({"sensor_id": 3, "temp": 22.5})),
            message(4, &json!({"sensor_id": 4, "temp": 23.5})),
        ],
    )
    .await;

    fixture
        .wait_for_rows(3)
        .await
        .expect("only the conflicting record should be dropped, not the batch");

    let ids = fixture.column_values("sensor_id").await.expect("no values");
    let mut ids: Vec<i64> = ids.iter().filter_map(serde_json::Value::as_i64).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![1, 3, 4],
        "the records either side of the conflicting one must survive"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_payload_timestamp_source_when_consumed_should_use_the_field(
    harness: &TestHarness,
    fixture: QuestDbSinkPayloadTimestampFixture,
) {
    let fixture = &fixture.0;
    // 2026-09-04T12:00:00Z in microseconds.
    let event_time = 1_788_523_200_000_000i64;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(1, &json!({"event_time": event_time, "price": 1.5}))],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    // An auto-created designated timestamp is always named `timestamp`, and
    // the source field must not also appear as a data column. The payload
    // source converts through `timestamp_unit` to nanoseconds, so the column
    // type follows; the README documents the per-source resolution.
    assert_eq!(
        columns.get("timestamp").map(String::as_str),
        Some("TIMESTAMP_NS"),
        "{columns:?}"
    );
    assert!(
        !columns.contains_key("event_time"),
        "timestamp field must not double as a column: {columns:?}"
    );

    let values = fixture.column_values("timestamp").await.expect("no values");
    let rendered = values[0].as_str().expect("timestamp should be a string");
    assert!(
        rendered.starts_with("2026-09-04T12:00:00"),
        "unexpected timestamp: {rendered}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_bulk_messages_when_consumed_should_write_every_row(
    harness: &TestHarness,
    fixture: QuestDbSinkFixture,
) {
    let bulk_count = 500usize;
    let messages = (0..bulk_count)
        .map(|i| {
            message(
                (i + 1) as u128,
                &json!({"seq": i, "value": f64::from(u32::try_from(i).unwrap()) * 1.5}),
            )
        })
        .collect();
    send(&harness.root_client().await.unwrap(), messages).await;

    fixture
        .wait_for_rows(bulk_count)
        .await
        .expect("bulk messages did not land exactly once");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_store_and_forward_when_consumed_should_persist_a_slot_and_write_rows(
    harness: &TestHarness,
    fixture: QuestDbSinkStoreAndForwardFixture,
) {
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        (1..=5u32)
            .map(|i| message(u128::from(i), &json!({"seq": i})))
            .collect(),
    )
    .await;

    fixture.wait_for_rows(5).await.expect("no rows");

    // The client persists frames before sending, so a slot directory must
    // exist on disk rather than the batch living only in memory.
    // The slot directory existing is the claim: the client persisted frames
    // before sending them. Its name is the `sender_id` the fixture itself wrote
    // into the connect string, so asserting that would prove nothing.
    fixture.wait_for_sf_slot().await.expect("no sf slot");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_questdb_outage_when_consumed_should_buffer_and_replay_on_recovery(
    harness: &TestHarness,
    fixture: QuestDbSinkOutageFixture,
) {
    let fixture = &fixture.0;
    let client = harness.root_client().await.unwrap();

    // Land a first batch so the table exists and the slot is established.
    send(
        &client,
        (1..=5u32)
            .map(|i| message(u128::from(i), &json!({"seq": i})))
            .collect(),
    )
    .await;
    fixture.wait_for_rows(5).await.expect("first batch missing");
    let slot = fixture.wait_for_sf_slot().await.expect("no sf slot");

    // Freeze QuestDB. The sink keeps accepting batches from the runtime but
    // cannot deliver them.
    fixture.simulate_outage().await.expect("failed to pause");

    // The runtime has already committed the Apache Iggy offset for these, so
    // disk is the only thing standing between an outage and data loss.
    send(
        &client,
        (6..=15u32)
            .map(|i| message(u128::from(i), &json!({"seq": i})))
            .collect(),
    )
    .await;

    // Wait for the frames to be parked rather than for a fixed duration: the
    // sink has to poll, attempt delivery and fail before anything reaches disk,
    // and a loaded machine can take longer than any constant worth hard-coding.
    let mut parked = Vec::new();
    for _ in 0..POLL_ATTEMPTS {
        parked = QuestDbSinkFixture::sf_segments(&slot);
        if !parked.is_empty() {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(
        !parked.is_empty(),
        "no store-and-forward segments on disk during the outage: {slot:?}"
    );

    fixture.resume().await.expect("failed to unpause");

    // Everything sent during the outage must arrive once the server is back.
    fixture
        .wait_for_rows(15)
        .await
        .expect("rows sent during the outage did not land exactly once after replay");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_batch_size_below_message_count_when_consumed_should_write_every_chunk(
    harness: &TestHarness,
    fixture: QuestDbSinkSmallBatchFixture,
) {
    // batch_size is 7, so `consume` must drain in several chunks and the
    // final partial chunk must not be dropped.
    let fixture = &fixture.0;
    let total = 100usize;
    send(
        &harness.root_client().await.unwrap(),
        (0..total)
            .map(|i| message((i + 1) as u128, &json!({"seq": i})))
            .collect(),
    )
    .await;

    fixture
        .wait_for_rows(total)
        .await
        .expect("chunking lost or duplicated rows");

    // Offsets must be contiguous: an off-by-one in the drain loop would show
    // up as a gap rather than a count mismatch.
    let offsets = fixture
        .column_values("iggy_offset")
        .await
        .expect("no offsets");
    let mut offsets: Vec<i64> = offsets
        .iter()
        .filter_map(serde_json::Value::as_i64)
        .collect();
    offsets.sort_unstable();
    offsets.dedup();
    assert_eq!(offsets.len(), total, "offsets are not unique: {offsets:?}");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_many_rejections_across_chunks_when_consumed_should_write_every_valid_record(
    harness: &TestHarness,
    fixture: QuestDbSinkSmallBatchFixture,
) {
    // batch_size is 7, so the rejections are spread over several chunks. Every
    // odd record claims one column twice, which QuestDB resolves as one name, so
    // validation refuses it. The log cap is covered by a unit test, because how
    // many rejections share one runtime batch depends on poll timing.
    let fixture = &fixture.0;
    let total = 60usize;
    let rejected = total / 2;
    send(
        &harness.root_client().await.unwrap(),
        (0..total)
            .map(|i| {
                let payload = if i % 2 == 0 {
                    json!({"seq": i})
                } else {
                    json!({"seq": i, "SEQ": i})
                };
                message((i + 1) as u128, &payload)
            })
            .collect(),
    )
    .await;

    let expected = total - rejected;
    fixture
        .wait_for_rows(expected)
        .await
        .expect("every valid record must survive");

    // The surviving rows must be exactly the valid ones, so a rejection cannot
    // be quietly taking a neighbour with it. `seq` is a DOUBLE under the
    // default, so it comes back as a float.
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        (0..total)
            .filter(|i| i % 2 == 0)
            .map(|i| f64::from(u32::try_from(i).unwrap()))
            .collect::<Vec<_>>()
    );

    let runtime = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available");
    let (stdout, stderr) = runtime.collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    // However the batches fell, no rejection may go unreported, and the count
    // the connector reports has to match what actually went missing.
    let reported: usize = logs
        .lines()
        .filter_map(|line| {
            line.split_once("rejected ")
                .and_then(|(_, rest)| rest.split_once(" of "))
                .and_then(|(count, _)| count.parse::<usize>().ok())
        })
        .sum();
    assert_eq!(
        reported, rejected,
        "every rejected record must be reported once: {logs}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_origin_timestamp_source_when_consumed_should_stamp_from_the_producer(
    harness: &TestHarness,
    fixture: QuestDbSinkOriginTimestampFixture,
) {
    // The builder stamps `origin_timestamp` with the producer's clock, but the
    // header field is public, so the test overwrites it with a fixed past
    // instant. The wire carries a single message's value exactly, so the
    // stored timestamp has to be that instant: a sink that fell back to the
    // message or server clock would store "now" and fail here.
    let fixture = &fixture.0;
    // 2026-09-04T12:00:00Z in microseconds, the instant the payload test uses.
    let origin = 1_788_523_200_000_000u64;
    let mut sent = message(1, &json!({"price": 1.5}));
    sent.header.origin_timestamp = origin;
    send(&harness.root_client().await.unwrap(), vec![sent]).await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(
        columns.get("timestamp").map(String::as_str),
        Some("TIMESTAMP"),
        "the origin source carries microseconds: {columns:?}"
    );
    let values = fixture.column_values("timestamp").await.expect("no values");
    let stored = values[0].as_str().expect("timestamp is not a string");
    assert!(
        stored.starts_with("2026-09-04T12:00:00"),
        "the stored timestamp must be the producer's: {stored}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_server_timestamp_source_when_consumed_should_let_questdb_stamp_rows(
    harness: &TestHarness,
    fixture: QuestDbSinkServerTimestampFixture,
) {
    let fixture = &fixture.0;
    // Bound the stored timestamp to the window around the send. This catches a
    // regression to the Unix epoch, to a wrong unit, or to a payload field, all
    // of which land far outside the window. It cannot tell the server clock
    // apart from the message or origin timestamp, because every one of those is
    // also "about now" for a message sent here.
    let before = IggyTimestamp::now().to_utc_string("%Y-%m-%dT%H:%M:%S");
    send(
        &harness.root_client().await.unwrap(),
        vec![message(1, &json!({"seq": 1}))],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");
    let after = IggyTimestamp::now().to_utc_string("%Y-%m-%dT%H:%M:%S");

    let columns = fixture.column_types().await.expect("no columns");
    // With no designated timestamp in the frame, QuestDB stamps the row on
    // arrival and creates its default column type for it.
    assert_eq!(
        columns.get("timestamp").map(String::as_str),
        Some("TIMESTAMP"),
        "{columns:?}"
    );
    let values = fixture.column_values("timestamp").await.expect("no values");
    let stored = values[0].as_str().expect("timestamp is not a string");
    // ISO-8601 in a fixed layout sorts lexicographically, so comparing the
    // second-precision prefix orders the three instants correctly.
    let stored_seconds: String = stored.chars().take(before.len()).collect();
    assert!(
        stored_seconds.as_str() >= before.as_str() && stored_seconds.as_str() <= after.as_str(),
        "stored {stored} is outside the send window {before}..{after}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_text_schema_when_consumed_should_store_body_in_payload_column(
    harness: &TestHarness,
    fixture: QuestDbSinkTextFixture,
) {
    // A text payload has no field structure, so it lands whole in `payload`
    // rather than being dropped for not being a JSON object.
    let fixture = &fixture.0;
    let body = "plain text body";
    send(
        &harness.root_client().await.unwrap(),
        vec![
            IggyMessage::builder()
                .id(1)
                .payload(Bytes::from(body.as_bytes().to_vec()))
                .build()
                .expect("Failed to build message"),
        ],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(columns.get("payload").map(String::as_str), Some("VARCHAR"));
    let values = fixture.column_values("payload").await.expect("no values");
    assert_eq!(values[0].as_str(), Some(body));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_headers_enabled_when_consumed_should_write_prefixed_columns(
    harness: &TestHarness,
    fixture: QuestDbSinkHeadersFixture,
) {
    let fixture = &fixture.0;
    let mut headers = std::collections::BTreeMap::new();
    headers.insert(
        HeaderKey::from_raw(HeaderKind::String, b"source").unwrap(),
        HeaderValue::from_raw(HeaderKind::String, b"gateway").unwrap(),
    );
    // A string `1` and an integer `1` must land in two columns, not collide.
    headers.insert(
        HeaderKey::try_from("1").unwrap(),
        HeaderValue::try_from("string key").unwrap(),
    );
    headers.insert(
        HeaderKey::from(1i32),
        HeaderValue::try_from("int32 key").unwrap(),
    );
    // A raw value is written as base64, with a symbol that says so.
    headers.insert(
        HeaderKey::try_from("bin").unwrap(),
        HeaderValue::from_raw(HeaderKind::Raw, &[1, 2, 255]).unwrap(),
    );
    send(
        &harness.root_client().await.unwrap(),
        vec![
            IggyMessage::builder()
                .id(1)
                .payload(Bytes::from(serde_json::to_vec(&json!({"seq": 1})).unwrap()))
                .user_headers(headers)
                .build()
                .expect("Failed to build message"),
        ],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(
        columns.get("header_source").map(String::as_str),
        Some("VARCHAR"),
        "{columns:?}"
    );
    let values = fixture
        .column_values("header_source")
        .await
        .expect("no values");
    assert_eq!(values[0].as_str(), Some("gateway"));
    let values = fixture.column_values("header_1").await.expect("no values");
    assert_eq!(values[0].as_str(), Some("string key"));
    let values = fixture
        .column_values("header__int32_1")
        .await
        .expect("no values");
    assert_eq!(values[0].as_str(), Some("int32 key"));

    let values = fixture
        .column_values("header_bin")
        .await
        .expect("no values");
    assert_eq!(values[0].as_str(), Some("AQL/"));
    assert_eq!(
        columns.get("iggy_header_bin_encoding").map(String::as_str),
        Some("SYMBOL"),
        "{columns:?}"
    );
    let values = fixture
        .column_values("iggy_header_bin_encoding")
        .await
        .expect("no values");
    assert_eq!(values[0].as_str(), Some("base64"));
    // Text values add no encoding column.
    assert!(
        !columns.contains_key("iggy_header_source_encoding"),
        "{columns:?}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_mqtt_source_headers_when_consumed_should_write_every_one(
    harness: &TestHarness,
    fixture: QuestDbSinkHeadersFixture,
) {
    // The headers the MQTT source sets on every message. Each key has a `.`,
    // which QuestDB refuses in a column name, so before the keys were rewritten
    // every MQTT record was rejected.
    let fixture = &fixture.0;
    let mut headers = std::collections::BTreeMap::new();
    headers.insert(
        HeaderKey::try_from("mqtt.protocol").unwrap(),
        HeaderValue::try_from("mqtt5").unwrap(),
    );
    headers.insert(
        HeaderKey::try_from("mqtt.topic").unwrap(),
        HeaderValue::try_from("sensors/room1").unwrap(),
    );
    headers.insert(
        HeaderKey::try_from("mqtt.qos").unwrap(),
        HeaderValue::from(1u8),
    );
    headers.insert(
        HeaderKey::try_from("mqtt.dup").unwrap(),
        HeaderValue::from(false),
    );
    headers.insert(
        HeaderKey::try_from("mqtt.retain").unwrap(),
        HeaderValue::from(true),
    );
    send(
        &harness.root_client().await.unwrap(),
        vec![
            IggyMessage::builder()
                .id(1)
                .payload(Bytes::from(
                    serde_json::to_vec(&json!({"temp": 21.5})).unwrap(),
                ))
                .user_headers(headers)
                .build()
                .expect("Failed to build message"),
        ],
    )
    .await;

    fixture
        .wait_for_rows(1)
        .await
        .expect("an MQTT record must not be rejected for its header keys");

    for (column, expected) in [
        ("header_mqtt_protocol", "mqtt5"),
        ("header_mqtt_topic", "sensors/room1"),
        ("header_mqtt_qos", "1"),
        ("header_mqtt_dup", "false"),
        ("header_mqtt_retain", "true"),
    ] {
        let values = fixture.column_values(column).await.expect("no values");
        assert_eq!(values[0].as_str(), Some(expected), "{column}");
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_local_durable_acks_on_an_adaptive_commit_server_when_consumed_should_be_acknowledged(
    harness: &TestHarness,
    fixture: QuestDbSinkLocalDurableFixture,
) {
    // The rows land whether or not the acknowledgement arrives, so the proof
    // is in the log: the sink confirms each acknowledged flush, and warns
    // about a flush still unacknowledged after `flush_timeout`.
    let fixture = &fixture.0;
    let messages = (1..=u32::try_from(TEST_MESSAGE_COUNT).unwrap())
        .map(|i| message(u128::from(i), &json!({"seq": i})))
        .collect();
    send(&harness.root_client().await.unwrap(), messages).await;

    fixture
        .wait_for_rows(TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to wait for QuestDB rows");
    wait_for_runtime_log(harness, "ack_level: local_durable").await;
    wait_for_runtime_log(harness, "QuestDB acknowledged at ack_level local_durable").await;
    // Past the 3 s flush timeout, so a missing acknowledgement has been logged.
    sleep(Duration::from_secs(5)).await;

    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available")
        .collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    for needle in [
        "acknowledgement has not arrived yet",
        "QuestDB did not confirm writing",
    ] {
        assert!(!logs.contains(needle), "the sink logged {needle:?}: {logs}");
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/delete_fields.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_timestamp_payload_field_and_delete_fields_when_consumed_should_write_the_row(
    harness: &TestHarness,
    fixture: QuestDbSinkFixture,
) {
    // An auto-created table names its designated timestamp `timestamp`, so a
    // payload field of that name makes the server reject the flush. The README
    // tells users to remove the field with `delete_fields`, which this proves.
    send(
        &harness.root_client().await.unwrap(),
        vec![message(
            1,
            &json!({"timestamp": "2026-09-04", "price": 1.5}),
        )],
    )
    .await;

    fixture
        .wait_for_rows(1)
        .await
        .expect("delete_fields must remove the colliding field");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(
        columns.get("timestamp").map(String::as_str),
        Some("TIMESTAMP"),
        "the designated timestamp must keep its type: {columns:?}"
    );
    let prices = fixture.column_values("price").await.expect("no values");
    assert_eq!(prices[0].as_f64(), Some(1.5));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/delete_fields.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_reserved_payload_field_and_delete_fields_when_consumed_should_write_the_row(
    harness: &TestHarness,
    fixture: QuestDbSinkFixture,
) {
    // `iggy_stream` is reserved while `include_stream_column` is on, so the
    // connector rejects a record that carries it. The README tells users to
    // remove the field with `delete_fields`, which this proves.
    send(
        &harness.root_client().await.unwrap(),
        vec![message(1, &json!({"iggy_stream": "spoofed", "price": 1.5}))],
    )
    .await;

    fixture
        .wait_for_rows(1)
        .await
        .expect("delete_fields must remove the reserved field");

    let streams = fixture
        .column_values("iggy_stream")
        .await
        .expect("no values");
    assert_eq!(
        streams[0].as_str(),
        Some(seeds::names::STREAM),
        "the column must hold the stream name, not the deleted payload value"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_table_with_another_designated_timestamp_when_consumed_should_keep_the_timestamp_field(
    harness: &TestHarness,
    fixture: QuestDbSinkCustomTimestampFixture,
) {
    // The README's other fix for a payload field named `timestamp`: create
    // the table first with `timestamp(<name>)` for another column. The field
    // then lands as an ordinary column and keeps its data.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![message(
            1,
            &json!({"timestamp": "2026-09-04", "price": 1.5}),
        )],
    )
    .await;

    fixture
        .wait_for_rows(1)
        .await
        .expect("a table with another designated timestamp must accept the field");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(
        columns.get("timestamp").map(String::as_str),
        Some("VARCHAR"),
        "{columns:?}"
    );
    let values = fixture.column_values("timestamp").await.expect("no values");
    assert_eq!(values[0].as_str(), Some("2026-09-04"));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_raw_schema_when_consumed_should_store_bytes_in_payload_column(
    harness: &TestHarness,
    fixture: QuestDbSinkRawFixture,
) {
    // A raw payload has no field structure, so it lands whole in `payload`
    // rather than being rejected for not being a JSON object.
    let fixture = &fixture.0;
    let body = "raw binary-ish body";
    send(
        &harness.root_client().await.unwrap(),
        vec![
            IggyMessage::builder()
                .id(1)
                .payload(Bytes::from(body.as_bytes().to_vec()))
                .build()
                .expect("Failed to build message"),
        ],
    )
    .await;

    fixture.wait_for_rows(1).await.expect("no rows");

    let columns = fixture.column_types().await.expect("no columns");
    assert_eq!(columns.get("payload").map(String::as_str), Some("VARCHAR"));
    let values = fixture.column_values("payload").await.expect("no values");
    assert_eq!(values[0].as_str(), Some(body));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_dedup_table_when_duplicates_delivered_should_collapse_to_one_row(
    harness: &TestHarness,
    fixture: QuestDbSinkDedupFixture,
) {
    // Delivery is at-least-once, and the README tells operators to declare
    // DEDUP keys. This proves that `UPSERT` on a payload key collapses a replay:
    // the same logical rows are delivered twice as distinct Apache Iggy
    // messages, and the table must still hold one row per key.
    let fixture = &fixture.0;
    let client = harness.root_client().await.unwrap();
    let rows = |revision: i64| -> Vec<serde_json::Value> {
        (0..10u32)
            .map(|i| {
                json!({
                    "event_time": 1_788_523_200_000_000i64 + i64::from(i),
                    "seq": i,
                    "revision": revision,
                })
            })
            .collect()
    };

    send(
        &client,
        rows(1)
            .iter()
            .enumerate()
            .map(|(i, row)| message((i + 1) as u128, row))
            .collect(),
    )
    .await;
    fixture.wait_for_rows(10).await.expect("first delivery");

    // Same keys with a higher revision, as fresh Apache Iggy messages: a replay
    // from the sink's perspective.
    send(
        &client,
        rows(2)
            .iter()
            .enumerate()
            .map(|(i, row)| message((i + 100) as u128, row))
            .collect(),
    )
    .await;

    // Wait for the replay to be observable rather than for a fixed duration. A
    // row count alone cannot tell "the duplicates collapsed" apart from "the
    // duplicates never arrived", so wait until every row carries the second
    // revision, which only the replay can produce.
    let mut upserted = false;
    for _ in 0..POLL_ATTEMPTS {
        let revisions = fixture.column_values("revision").await.expect("no values");
        if revisions.len() == 10 && revisions.iter().all(|value| value.as_i64() == Some(2)) {
            upserted = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(upserted, "the replayed rows never reached the table");

    let count = fixture
        .count_rows(&fixture.table())
        .await
        .expect("count failed")
        .expect("table missing");
    assert_eq!(count, 10, "DEDUP did not collapse the replayed rows");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_large_payloads_when_consumed_should_write_every_row(
    harness: &TestHarness,
    fixture: QuestDbSinkFixture,
) {
    // Roughly 8 MiB across the batch, well past the client's per-frame target,
    // so the publication path has to span several frames without losing rows.
    let blob = "x".repeat(64 * 1024);
    let count = 128usize;
    send(
        &harness.root_client().await.unwrap(),
        (0..count)
            .map(|i| message((i + 1) as u128, &json!({"seq": i, "blob": blob})))
            .collect(),
    )
    .await;

    fixture
        .wait_for_rows(count)
        .await
        .expect("large payloads lost rows");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_terminal_server_rejection_when_consumed_should_fail_the_batch_and_write_the_next(
    harness: &TestHarness,
    fixture: QuestDbSinkServerRejectionFixture,
) {
    let fixture = &fixture.0;
    let client = send_record_the_server_refuses(harness).await;

    send(
        &client,
        vec![message(2, &json!({"reading": 2.5, "label": 7}))],
    )
    .await;
    fixture
        .wait_for_rows(1)
        .await
        .expect("the batch after the rejection must still land");
    let labels = fixture.column_values("label").await.expect("no values");
    assert_eq!(
        labels,
        vec![json!(7)],
        "only the valid record may reach the table"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_failed_chunk_when_consumed_at_most_once_should_end_the_batch_and_name_the_rest(
    harness: &TestHarness,
    fixture: QuestDbSinkServerRejectionSmallBatchFixture,
) {
    // batch_size is 2, so the six messages make three chunks, and the server
    // refuses the frame of the first one. At most once, the sink makes one
    // attempt: it does not write the chunks behind the failed one, and it
    // names them by offset, so that an operator can rewind to them.
    let fixture = &fixture.0;
    let client = harness.root_client().await.unwrap();
    let mut messages = vec![
        message(1, &json!({"reading": 1.5, "label": "not a number"})),
        message(2, &json!({"reading": 2.5})),
    ];
    messages.extend(
        (3..=6u32).map(|id| message(u128::from(id), &json!({"reading": 0.5, "label": id}))),
    );
    send(&client, messages).await;

    let needle = "not attempted, because an earlier chunk of this batch failed";
    let logs = wait_for_runtime_log(harness, needle).await;
    let failed = logs
        .lines()
        .find(|line| line.contains("QuestDB did not confirm writing"))
        .expect("the failed chunk was not logged");
    assert!(
        failed.contains("2 messages") && failed.contains("offsets: [0, 1]"),
        "the failed chunk must be named by offset: {failed}"
    );
    let skipped = logs
        .lines()
        .find(|line| line.contains(needle))
        .expect("the chunks behind the failed one were not logged");
    assert!(
        skipped.contains("4 messages") && skipped.contains("offsets: [2, 5]"),
        "the chunks behind the failed one must be named by offset: {skipped}"
    );

    // The next batch lands, and no row of the failed batch does.
    send(
        &client,
        vec![message(7, &json!({"reading": 7.5, "label": 7}))],
    )
    .await;
    fixture
        .wait_for_rows(1)
        .await
        .expect("only the batch after the failed one may land");
    let labels = fixture.column_values("label").await.expect("no values");
    assert_eq!(labels, vec![json!(7)]);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_store_and_forward_and_a_terminal_server_rejection_when_consumed_should_block_later_batches(
    harness: &TestHarness,
    fixture: QuestDbSinkServerRejectionStoreAndForwardFixture,
) {
    // This pins the current client behavior that the README documents. The
    // QWP nack policy makes a schema mismatch terminal, and the client keeps
    // the rejected frame in its slot directory and replays it first on every
    // reconnect. So every later batch fails until an operator deletes the
    // slot. If the clients change this, this test fails, and the README
    // section on rejected frames has to change with it.
    let fixture = &fixture.0;
    let client = send_record_the_server_refuses(harness).await;

    send(
        &client,
        vec![message(2, &json!({"reading": 2.5, "label": 7}))],
    )
    .await;
    // The next batch fails behind the replayed frame. Its log line is what an
    // operator rewinds from, so it has to name the offsets.
    let logs = wait_for_runtime_log(harness, "offsets: [1, 1]").await;
    assert!(
        logs.lines().any(
            |line| line.contains("did not confirm writing") && line.contains("offsets: [1, 1]")
        ),
        "the blocked batch must be logged with its offsets: {logs}"
    );
    let count = fixture
        .count_rows(&fixture.table())
        .await
        .expect("count failed");
    assert_eq!(
        count,
        Some(0),
        "no row may land while the rejected frame blocks the slot"
    );
    assert!(
        !fixture.sf_slots().is_empty(),
        "the rejected frame must still be in the slot directory"
    );
}

/// Sends a record the server must refuse and waits until its batch fails.
///
/// The client has no table schema, so only the server can refuse text in the
/// `LONG` column. That makes this the end-to-end path of a terminal rejection:
/// the handler logs it, and the runtime counts the batch as failed.
async fn send_record_the_server_refuses(harness: &TestHarness) -> IggyClient {
    let client = harness.root_client().await.unwrap();
    send(
        &client,
        vec![message(
            1,
            &json!({"reading": 1.5, "label": "not a number"}),
        )],
    )
    .await;
    let logs = wait_for_runtime_log(harness, "connection ended on a terminal error").await;
    assert!(
        logs.contains("Failed to consume"),
        "the runtime must count the rejected batch as failed: {logs}"
    );
    client
}

/// Polls the connectors runtime log until it holds `needle`, and returns it.
async fn wait_for_runtime_log(harness: &TestHarness, needle: &str) -> String {
    let runtime = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available");
    let mut logs = String::new();
    for _ in 0..POLL_ATTEMPTS {
        let (stdout, stderr) = runtime.collect_logs();
        logs = format!("{stdout}\n{stderr}");
        if logs.contains(needle) {
            return logs;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    panic!("the runtime never logged {needle:?}: {logs}");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_chunk_split_into_windows_when_consumed_should_acknowledge_every_window(
    harness: &TestHarness,
    fixture: QuestDbSinkWindowedFixture,
) {
    // Every row is a window of its own, and only the chunk's last `wait` asks
    // for an acknowledgement. Every row has to land, and the chunk has to be
    // confirmed with no window left unacknowledged.
    let fixture = &fixture.0;
    let messages = (1..=u32::try_from(TEST_MESSAGE_COUNT).unwrap())
        .map(|i| message(u128::from(i), &json!({"seq": i})))
        .collect();
    send(&harness.root_client().await.unwrap(), messages).await;

    fixture
        .wait_for_rows(TEST_MESSAGE_COUNT)
        .await
        .expect("Failed to wait for QuestDB rows");
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        (1..=TEST_MESSAGE_COUNT)
            .map(|i| f64::from(u32::try_from(i).unwrap()))
            .collect::<Vec<_>>()
    );
    wait_for_runtime_log(harness, "QuestDB acknowledged at ack_level ok").await;
    // Past the 3 s flush timeout, so a missing acknowledgement has been logged.
    sleep(Duration::from_secs(5)).await;

    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available")
        .collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    for needle in [
        "acknowledgement has not arrived yet",
        "QuestDB did not confirm writing",
    ] {
        assert!(!logs.contains(needle), "the sink logged {needle:?}: {logs}");
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_questdb_stalls_should_deliver_every_message_once(
    harness: &TestHarness,
    fixture: QuestDbSinkAtLeastOnceFixture,
) {
    // Without `sf_dir`, at-most-once delivery would hold the stalled rows only
    // in the client's memory queue. At least once, a batch that QuestDB does
    // not acknowledge fails, the runtime keeps its offsets and delivers it
    // again, and the DEDUP keys of the table keep one copy of each row.
    let fixture = &fixture.0;
    let client = harness.root_client().await.unwrap();
    send(
        &client,
        (1..=5u32)
            .map(|i| message(u128::from(i), &json!({"seq": i})))
            .collect(),
    )
    .await;
    fixture.wait_for_rows(5).await.expect("first batch missing");

    fixture.simulate_outage().await.expect("failed to pause");
    send(
        &client,
        (6..=15u32)
            .map(|i| message(u128::from(i), &json!({"seq": i})))
            .collect(),
    )
    .await;
    // Past the 2 s flush timeout, so the batch failed and was retried while
    // QuestDB did not answer.
    wait_for_runtime_log(
        harness,
        "QuestDB did not confirm writing, and the runtime delivers the batch again",
    )
    .await;
    fixture.resume().await.expect("failed to unpause");

    fixture
        .wait_for_rows(15)
        .await
        .expect("a message sent during the stall was lost");
    // Let any retried copy land before the count is final.
    sleep(Duration::from_secs(3)).await;
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        (1..=15).map(f64::from).collect::<Vec<_>>(),
        "every message must land exactly once"
    );
}

/// Four messages whose third is wider than the frame cap of the oversized
/// fixtures, so that it fails alone at offset 2.
fn messages_with_an_oversized_third() -> Vec<IggyMessage> {
    let wide = "x".repeat(OVERSIZED_FRAME_CAP as usize * 2);
    vec![
        message(1, &json!({"seq": 1})),
        message(2, &json!({"seq": 2})),
        message(3, &json!({"seq": 3, "blob": wide})),
        message(4, &json!({"seq": 4})),
    ]
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_message_wider_than_a_frame_when_written_should_lose_only_that_message(
    harness: &TestHarness,
    fixture: QuestDbSinkOversizedFixture,
) {
    // The rows in front of the wide message share its chunk. They must not
    // share its frame, which the client refuses.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        messages_with_an_oversized_third(),
    )
    .await;

    let logs = wait_for_runtime_log(harness, "rejected message,").await;
    let rejection = logs
        .lines()
        .find(|line| line.contains("rejected message,"))
        .expect("no rejection was logged");
    assert!(
        rejection.contains("offset: 2") && rejection.contains("per-frame cap"),
        "the rejection must name the wide message and why: {rejection}"
    );
    assert!(
        !logs.contains("did not take a window"),
        "the rows in front of the wide message must not share its frame"
    );
    fixture
        .wait_for_rows(3)
        .await
        .expect("the rows around the wide message are missing");
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(seqs, vec![1.0, 2.0, 4.0]);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_a_message_is_wider_than_a_frame_should_write_the_rows_before_it_and_stop(
    harness: &TestHarness,
    fixture: QuestDbSinkAtLeastOnceOversizedFixture,
) {
    // The wide message is a record that the sink cannot write. The rows in
    // front of it must land, and the stop must name its offset, so that the
    // recovery for a rejected record skips it alone.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        messages_with_an_oversized_third(),
    )
    .await;

    let logs = wait_for_runtime_log(
        harness,
        "the sink rejected a record, and the runtime stops the delivery at this batch",
    )
    .await;
    let rejection = logs
        .lines()
        .find(|line| line.contains("rejected message,"))
        .expect("no rejection was logged");
    assert!(
        rejection.contains("offset: 2"),
        "the rejection must name the offset to skip: {rejection}"
    );
    wait_for_runtime_log(harness, "rejected message at offset 2").await;
    fixture
        .wait_for_rows(2)
        .await
        .expect("the rows in front of the wide message are missing");
    // Give a wrongly continued delivery the time to write the last record.
    sleep(Duration::from_secs(3)).await;
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        vec![1.0, 2.0],
        "the delivery must stop at the wide message"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_frame_cap_below_max_flush_bytes_when_written_at_least_once_should_write_every_row(
    harness: &TestHarness,
    fixture: QuestDbSinkAtLeastOnceSplitFixture,
) {
    // Twelve rows of 16 KiB stay below `max_flush_bytes`, so they form one
    // window that the client refuses. Each row fits a frame, so the sink must
    // write all of them instead of stopping the delivery.
    let fixture = &fixture.0;
    let blob = "x".repeat(OVERSIZED_FRAME_CAP as usize / 4);
    let messages = (1..=12u32)
        .map(|seq| message(u128::from(seq), &json!({"seq": seq, "blob": blob})))
        .collect();
    send(&harness.root_client().await.unwrap(), messages).await;

    fixture
        .wait_for_rows(12)
        .await
        .expect("the rows of the refused window are missing");
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        (1..=12).map(f64::from).collect::<Vec<_>>(),
        "every message must land exactly once"
    );
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available")
        .collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    assert!(
        !logs.contains("rejected message,"),
        "no message is wider than a frame"
    );
    // The refused window lowers the flush size, so later frames fit, and
    // the operator learns that max_flush_bytes is above the cap.
    assert!(
        logs.contains("frame cap is below max_flush_bytes"),
        "the sink must say that it lowered its flush size: {logs}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_frame_cap_below_max_flush_bytes_and_a_rejected_record_when_written_should_lose_only_that_record(
    harness: &TestHarness,
    fixture: QuestDbSinkSplitFixture,
) {
    // The rejected record holds no row, so the window that the client refuses
    // holds fewer rows than messages. It must still be built again in halves,
    // and only the rejected record may be lost.
    let fixture = &fixture.0;
    let blob = "x".repeat(OVERSIZED_FRAME_CAP as usize / 4);
    let messages = (1..=12u32)
        .map(|seq| {
            let payload = if seq == 6 {
                json!({"seq": seq, "bad?name": 1})
            } else {
                json!({"seq": seq, "blob": blob})
            };
            message(u128::from(seq), &payload)
        })
        .collect();
    send(&harness.root_client().await.unwrap(), messages).await;

    let logs = wait_for_runtime_log(harness, "rejected message,").await;
    let rejection = logs
        .lines()
        .find(|line| line.contains("rejected message,"))
        .expect("no rejection was logged");
    assert!(
        rejection.contains("offset: 5"),
        "the rejection must name the record with the bad column: {rejection}"
    );
    fixture
        .wait_for_rows(11)
        .await
        .expect("the rows around the rejected record are missing");
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        (1..=12)
            .filter(|seq| *seq != 6)
            .map(f64::from)
            .collect::<Vec<_>>(),
        "only the rejected record may be lost"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/questdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_a_record_is_rejected_should_write_the_rows_before_it_and_stop(
    harness: &TestHarness,
    fixture: QuestDbSinkAtLeastOnceRejectionFixture,
) {
    // The runtime stops the delivery at a permanent error and stores no
    // offset for the batch. The rows in front of the record must still land,
    // so that skipping the record by its offset loses nothing else.
    let fixture = &fixture.0;
    send(
        &harness.root_client().await.unwrap(),
        vec![
            message(
                1,
                &json!({"seq": 1, "trade_id": "123e4567-e89b-12d3-a456-426614174000"}),
            ),
            message(
                2,
                &json!({"seq": 2, "trade_id": "00000000-0000-0000-0000-000000000002"}),
            ),
            message(3, &json!({"seq": 3, "trade_id": "definitely-not-a-uuid"})),
            message(
                4,
                &json!({"seq": 4, "trade_id": "00000000-0000-0000-0000-000000000004"}),
            ),
        ],
    )
    .await;

    let logs = wait_for_runtime_log(
        harness,
        "the sink rejected a record, and the runtime stops the delivery at this batch",
    )
    .await;
    let rejection = logs
        .lines()
        .find(|line| line.contains("rejected message"))
        .expect("no rejection was logged");
    assert!(
        rejection.contains("offset: 2"),
        "the rejection must name the offset to skip: {rejection}"
    );
    // The runtime's stop reason carries the error, which names the record
    // rather than the first message of the batch.
    wait_for_runtime_log(harness, "rejected message at offset 2").await;
    fixture
        .wait_for_rows(2)
        .await
        .expect("the rows in front of the rejected record are missing");
    // Give a wrongly continued delivery the time to write the last record.
    sleep(Duration::from_secs(3)).await;
    let seqs = fixture.column_values("seq").await.expect("no values");
    let mut seqs: Vec<f64> = seqs.iter().filter_map(serde_json::Value::as_f64).collect();
    seqs.sort_by(f64::total_cmp);
    assert_eq!(
        seqs,
        vec![1.0, 2.0],
        "the delivery must stop at the rejected record"
    );
}
