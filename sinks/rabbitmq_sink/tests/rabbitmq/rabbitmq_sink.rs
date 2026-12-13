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

use crate::fixtures::{
    RabbitMqOps, RabbitMqSinkDirectFixture, RabbitMqSinkFanoutFixture, RabbitMqSinkFixture,
    RabbitMqSinkHeadersFixture, RabbitMqSinkRawSchemaFixture, RabbitMqSinkUnroutableFixture,
    RabbitMqSinkWithoutMetadataFixture,
};
use bytes::Bytes;
use iggy::prelude::{HeaderKey, HeaderValue, IggyMessage, Partitioning};
use iggy_common::Identifier;
use iggy_common::MessageClient;
use iggy_connector_rabbitmq_sink::RabbitMQSink;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Payload, Schema, Sink, TopicMetadata,
};
use integration::harness::{TestFixture, seeds};
use integration::iggy_harness;
use lapin::types::{AMQPValue, ShortString};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

#[tokio::test]
async fn given_disconnected_sink_when_consuming_should_reconnect_and_publish() {
    const LIMITS: [u32; 3] = [0, 1, 3];
    let fixture = RabbitMqSinkFixture::setup().await.unwrap();
    for max_retries in LIMITS {
        let mut sink = fixture.disconnected_sink(max_retries);
        sink.open().await.unwrap();
        sink.close().await.unwrap();
        publish(&sink, &max_retries.to_le_bytes())
            .await
            .expect("reconnect before the first publish");
        sink.close().await.unwrap();
    }
    let delivered = fixture.consume_messages(LIMITS.len()).await.unwrap();
    assert_eq!(delivered.len(), LIMITS.len());
    for (message, limit) in delivered.iter().zip(LIMITS) {
        assert_eq!(message.data, limit.to_le_bytes());
    }
}

#[tokio::test]
async fn given_unroutable_messages_when_channel_clears_should_report_each_batch_as_permanent() {
    let fixture = RabbitMqSinkUnroutableFixture::setup().await.unwrap();
    let mut sink = fixture.unroutable_sink();
    sink.open().await.unwrap();
    for payload in [b"first".as_slice(), b"second"] {
        let error = publish(&sink, payload)
            .await
            .expect_err("the route has no queue");
        assert!(matches!(error, Error::InvalidRecordValue(_)), "{error}");
        assert!(error.is_permanent());
    }
    sink.close().await.unwrap();
}

async fn publish(sink: &RabbitMQSink, payload: &[u8]) -> Result<(), Error> {
    const RECONNECT_TIMEOUT: Duration = Duration::from_secs(10);
    let topic = TopicMetadata {
        stream: seeds::names::STREAM.into(),
        topic: seeds::names::TOPIC.into(),
    };
    let metadata = MessagesMetadata {
        partition_id: 0,
        current_offset: 0,
        schema: Schema::Raw,
    };
    let message = ConsumedMessage {
        id: 1,
        offset: 0,
        checksum: 0,
        timestamp: 0,
        origin_timestamp: 0,
        headers: None,
        payload: Payload::Raw(payload.to_vec()),
    };
    tokio::time::timeout(
        RECONNECT_TIMEOUT,
        sink.consume(&topic, metadata, vec![message]),
    )
    .await
    .expect("a disconnected publish must not block on the state lock")
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]

async fn json_messages_are_published_to_rabbitmq_exchange(
    harness: &TestHarness,
    fixture: RabbitMqSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let payloads = [
        serde_json::json!({"name": "Alice"}),
        serde_json::json!({"name": "Bob"}),
        serde_json::json!({"name": "Carol"}),
    ];
    let mut messages: Vec<IggyMessage> = payloads
        .iter()
        .enumerate()
        .map(|(idx, payload)| {
            IggyMessage::builder()
                .id((idx + 1) as u128)
                .payload(Bytes::from(serde_json::to_vec(payload).unwrap()))
                .build()
                .unwrap()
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
        .unwrap();

    let delivered = fixture.consume_messages(3).await.unwrap();
    assert_eq!(delivered.len(), 3);
    for (idx, delivery) in delivered.iter().enumerate() {
        let value: serde_json::Value = serde_json::from_slice(&delivery.data).unwrap();
        assert_eq!(value, payloads[idx]);
        assert_eq!(
            header_str(&delivery.headers, "iggy_stream").as_deref(),
            Some("test_stream")
        );
        assert_eq!(
            header_str(&delivery.headers, "iggy_topic").as_deref(),
            Some("test_topic")
        );
    }
}

fn header_str(headers: &lapin::types::FieldTable, key: &str) -> Option<String> {
    headers.inner().get(&ShortString::from(key)).and_then(|v| {
        if let AMQPValue::LongString(s) = v {
            Some(s.to_string())
        } else {
            None
        }
    })
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]

async fn given_direct_exchange_when_published_should_deliver_to_bound_queue(
    harness: &TestHarness,
    fixture: RabbitMqSinkDirectFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let payloads = [
        serde_json::json!({"name": "Alice"}),
        serde_json::json!({"name": "Bob"}),
        serde_json::json!({"name": "Carol"}),
    ];
    let mut messages: Vec<IggyMessage> = payloads
        .iter()
        .enumerate()
        .map(|(idx, payload)| {
            IggyMessage::builder()
                .id((idx + 1) as u128)
                .payload(Bytes::from(serde_json::to_vec(payload).unwrap()))
                .build()
                .unwrap()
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
        .unwrap();

    let delivered = fixture.consume_messages(3).await.unwrap();
    assert_eq!(delivered.len(), 3);
    for (idx, delivery) in delivered.iter().enumerate() {
        let value: serde_json::Value = serde_json::from_slice(&delivery.data).unwrap();
        assert_eq!(value, payloads[idx]);
        assert_eq!(
            header_str(&delivery.headers, "iggy_stream").as_deref(),
            Some("test_stream")
        );
        assert_eq!(
            header_str(&delivery.headers, "iggy_topic").as_deref(),
            Some("test_topic")
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_include_metadata_false_when_published_should_not_include_iggy_headers(
    harness: &TestHarness,
    fixture: RabbitMqSinkWithoutMetadataFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let payload = serde_json::json!({"name": "Alice"});
    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(serde_json::to_vec(&payload).unwrap()))
            .build()
            .unwrap(),
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();

    let delivered = fixture.consume_messages(1).await.unwrap();
    assert_eq!(delivered.len(), 1);
    let value: serde_json::Value = serde_json::from_slice(&delivered[0].data).unwrap();
    assert_eq!(value, payload);
    assert!(delivered[0].headers.inner().is_empty());
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_raw_schema_when_published_should_preserve_raw_payload_bytes(
    harness: &TestHarness,
    fixture: RabbitMqSinkRawSchemaFixture,
) {
    let client = harness.root_client().await.unwrap();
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
        .map(|(idx, payload)| {
            IggyMessage::builder()
                .id((idx + 1) as u128)
                .payload(Bytes::from(payload.clone()))
                .build()
                .unwrap()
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
        .unwrap();

    let delivered = fixture.consume_messages(3).await.unwrap();
    assert_eq!(delivered.len(), 3);
    for (idx, delivery) in delivered.iter().enumerate() {
        assert_eq!(delivery.data, raw_payloads[idx]);
        assert_eq!(
            header_str(&delivery.headers, "iggy_stream").as_deref(),
            Some("test_stream")
        );
        assert_eq!(
            header_str(&delivery.headers, "iggy_topic").as_deref(),
            Some("test_topic")
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_fanout_exchange_when_published_should_deliver_to_all_bound_queues(
    harness: &TestHarness,
    fixture: RabbitMqSinkFanoutFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let payload = serde_json::json!({"name": "Alice"});
    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(serde_json::to_vec(&payload).unwrap()))
            .build()
            .unwrap(),
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();

    assert_eq!(
        fixture.queue_names().len(),
        2,
        "fanout fixture should bind two queues"
    );
    for queue_name in fixture.queue_names() {
        let delivered = fixture.consume_messages_from(queue_name, 1).await.unwrap();
        assert_eq!(
            delivered.len(),
            1,
            "fanout exchange must deliver to every bound queue"
        );
        let value: serde_json::Value = serde_json::from_slice(&delivered[0].data).unwrap();
        assert_eq!(value, payload);
        assert_eq!(
            header_str(&delivered[0].headers, "iggy_stream").as_deref(),
            Some("test_stream")
        );
        assert_eq!(
            header_str(&delivered[0].headers, "iggy_topic").as_deref(),
            Some("test_topic")
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_predeclared_durable_exchange_when_published_should_deliver(
    harness: &TestHarness,
    fixture: RabbitMqSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let payload = serde_json::json!({"name": "Alice"});
    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(serde_json::to_vec(&payload).unwrap()))
            .build()
            .unwrap(),
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();

    let delivered = fixture.consume_messages(1).await.unwrap();
    assert_eq!(delivered.len(), 1);
    let value: serde_json::Value = serde_json::from_slice(&delivered[0].data).unwrap();
    assert_eq!(value, payload);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_unroutable_routing_key_when_published_should_not_deliver(
    harness: &TestHarness,
    fixture: RabbitMqSinkUnroutableFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let payload = serde_json::json!({"name": "Alice"});
    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(serde_json::to_vec(&payload).unwrap()))
            .build()
            .unwrap(),
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_secs(5)).await;
    let delivered = fixture
        .consume_messages_from_with_timeout(&fixture.queue_names()[0], 1, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        delivered.is_empty(),
        "unroutable mandatory publish must not reach any queue"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/rabbitmq/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_user_header_when_published_through_headers_exchange_should_route(
    harness: &TestHarness,
    fixture: RabbitMqSinkHeadersFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let user_headers = BTreeMap::from([(
        HeaderKey::from_str("x-user").unwrap(),
        HeaderValue::from_str("alice").unwrap(),
    )]);
    let payload = serde_json::json!({"name": "Alice"});
    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(serde_json::to_vec(&payload).unwrap()))
            .user_headers(user_headers)
            .build()
            .unwrap(),
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .unwrap();

    let delivered = fixture.consume_messages(1).await.unwrap();
    assert_eq!(delivered.len(), 1);
    let value: serde_json::Value = serde_json::from_slice(&delivered[0].data).unwrap();
    assert_eq!(value, payload);
    assert_eq!(
        header_str(&delivered[0].headers, "x-user").as_deref(),
        Some("alice"),
        "user header must survive to AMQP headers for headers-exchange routing"
    );
}
