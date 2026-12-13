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

//! Publishes Iggy messages to `RabbitMQ` exchanges with publisher confirms.

use async_trait::async_trait;
use iggy::prelude::HeaderKind;
use iggy_connector_sdk::retry::retry_backoff;
use iggy_connector_sdk::{
    ConsumedMessage, Error, HeaderName, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ExchangeKind,
    PublisherConfirm,
    options::{ConfirmSelectOptions, ExchangeDeclareOptions},
    types::{AMQPValue, ByteArray, FieldTable, ShortString},
    uri::AMQPUri,
};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tracing::{debug, info, warn};

sink_connector!(RabbitMQSink);

#[derive(Debug)]
struct RabbitMqState {
    connection: Connection,
    channel: Channel,
}

/// Serializes batches on a shared channel so confirmations stay with their publisher.
#[derive(Debug)]
pub struct RabbitMQSink {
    id: u32,
    amqp_url: SecretString,
    exchange: String,
    exchange_type: String,
    routing_key: String,
    include_metadata: bool,
    verbose: bool,
    durable_exchange: bool,
    delivery_mode: u8,
    timeout: Duration,
    state: Mutex<Option<RabbitMqState>>,
    publish_lock: Mutex<()>,
    max_retries: u32,
    retry_delay: Duration,
    max_retry_delay: Duration,
    messages_published: AtomicU64,
    publish_errors: AtomicU64,
    /// User headers skipped because their name exceeds the AMQP short-string
    /// limit. `build_headers` runs once per publish attempt, so a retried
    /// message counts again.
    skipped_header_names: AtomicU64,
    header_name_warned: AtomicBool,
}

/// Connection, exchange and delivery settings for the AMQP publisher.
#[derive(Debug, Serialize, Deserialize)]
pub struct RabbitMQSinkConfig {
    #[serde(
        default = "default_amqp_url",
        serialize_with = "iggy_common::serde_secret::serialize_secret"
    )]
    amqp_url: SecretString,
    #[serde(default)]
    exchange: Option<String>,
    #[serde(default = "default_exchange_type")]
    exchange_type: Option<String>,
    #[serde(default)]
    routing_key: Option<String>,
    #[serde(default = "default_true")]
    include_metadata: Option<bool>,
    #[serde(default)]
    verbose_logging: Option<bool>,
    #[serde(default = "default_max_retries")]
    max_retries: Option<u32>,
    #[serde(default = "default_retry_delay_secs")]
    retry_delay_secs: Option<u64>,
    #[serde(default = "default_max_retry_delay_secs")]
    max_retry_delay_secs: Option<u64>,
    #[serde(default = "default_true")]
    durable_exchange: Option<bool>,
    #[serde(default = "default_delivery_mode")]
    delivery_mode: Option<String>,
    #[serde(default = "default_timeout_secs")]
    timeout_secs: Option<u64>,
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
fn default_exchange_type() -> Option<String> {
    Some("topic".into())
}

fn default_amqp_url() -> SecretString {
    SecretString::from("amqp://guest:guest@localhost:5672")
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
fn default_delivery_mode() -> Option<String> {
    Some("persistent".into())
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
const fn default_timeout_secs() -> Option<u64> {
    Some(30)
}

fn append_connection_timeout(amqp_url: &SecretString, timeout_secs: u64) -> SecretString {
    let timeout_ms = timeout_secs * 1000;
    let url = amqp_url.expose_secret();
    let separator = if url.contains('?') { '&' } else { '?' };
    SecretString::from(format!("{url}{separator}connection_timeout={timeout_ms}"))
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
const fn default_true() -> Option<bool> {
    Some(true)
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
const fn default_max_retries() -> Option<u32> {
    Some(3)
}
#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
const fn default_retry_delay_secs() -> Option<u64> {
    Some(1)
}
#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde requires the default to match the optional configuration field"
)]
const fn default_max_retry_delay_secs() -> Option<u64> {
    Some(5)
}

impl RabbitMQSink {
    /// Builds a disconnected publisher from the runtime configuration.
    pub fn new(id: u32, config: RabbitMQSinkConfig) -> Self {
        let delivery_mode = match config.delivery_mode.as_deref() {
            Some("non_persistent") => 1,
            Some("persistent") | None => 2,
            Some(other) => {
                warn!(
                    "Unknown delivery_mode: {other}, defaulting to persistent for connector ID: {id}"
                );
                2
            }
        };
        let timeout_secs = match config.timeout_secs {
            Some(0) | None => {
                if config.timeout_secs == Some(0) {
                    warn!("timeout_secs must be >= 1, defaulting to 30 for connector ID: {id}");
                }
                30
            }
            Some(secs) => secs,
        };
        let amqp_url = append_connection_timeout(&config.amqp_url, timeout_secs);
        Self {
            id,
            amqp_url,
            exchange: config.exchange.unwrap_or_else(|| "iggy_events".into()),
            exchange_type: config.exchange_type.unwrap_or_else(|| "topic".into()),
            routing_key: config.routing_key.unwrap_or_else(|| "iggy.messages".into()),
            include_metadata: config.include_metadata.unwrap_or(true),
            verbose: config.verbose_logging.unwrap_or(false),
            durable_exchange: config.durable_exchange.unwrap_or(true),
            delivery_mode,
            timeout: Duration::from_secs(timeout_secs),
            state: Mutex::new(None),
            publish_lock: Mutex::new(()),
            max_retries: config.max_retries.unwrap_or(3),
            retry_delay: Duration::from_secs(config.retry_delay_secs.unwrap_or(1)),
            max_retry_delay: Duration::from_secs(config.max_retry_delay_secs.unwrap_or(5)),
            messages_published: AtomicU64::new(0),
            publish_errors: AtomicU64::new(0),
            skipped_header_names: AtomicU64::new(0),
            header_name_warned: AtomicBool::new(false),
        }
    }

    fn exchange_kind(&self) -> Result<ExchangeKind, Error> {
        match self.exchange_type.as_str() {
            "direct" => Ok(ExchangeKind::Direct),
            "topic" => Ok(ExchangeKind::Topic),
            "fanout" => Ok(ExchangeKind::Fanout),
            "headers" => Ok(ExchangeKind::Headers),
            other => Err(Error::InvalidConfigValue(format!(
                "unknown exchange_type: {other}. Valid: direct, topic, fanout, headers"
            ))),
        }
    }

    async fn publish_batch_with_retry(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        messages: &[ConsumedMessage],
    ) -> Result<u64, Error> {
        // The connectors runtime runs one consume task per (stream, topic) pair against a
        // single sink instance, so batches would otherwise interleave on the shared channel.
        // Serialize them: a Basic.Return staples to whichever confirm resolves next, and with
        // two publishers in flight it can land on the other task's confirm, letting this batch
        // count a returned message as delivered.
        let _publish_guard = self.publish_lock.lock().await;
        // Only a fully confirmed batch can return the channel for reuse.
        let mut previous = self.state.lock().await.take();
        let mut attempts = 0u32;
        let mut confirmed: usize = 0;

        loop {
            let state = match previous.take() {
                Some(state) => state,
                None => self.reconnect(messages.len() - confirmed).await?,
            };

            let mut last_error: Option<Error> = None;
            let mut last_retryable = false;
            let mut in_flight: Vec<PublisherConfirm> =
                Vec::with_capacity(messages.len() - confirmed);
            for message in &messages[confirmed..] {
                let body = match message.payload.try_to_bytes() {
                    Ok(body) => body,
                    Err(error) => {
                        self.record_publish_errors(messages.len() - confirmed);
                        return Err(error);
                    }
                };
                let props = self.properties(topic_metadata, messages_metadata, message);
                let confirm = match timeout(
                    self.timeout,
                    state.channel.basic_publish(
                        self.exchange.as_str().into(),
                        self.routing_key.as_str().into(),
                        lapin::options::BasicPublishOptions {
                            mandatory: true,
                            ..Default::default()
                        },
                        &body,
                        props,
                    ),
                )
                .await
                {
                    Ok(Ok(confirm)) => confirm,
                    Ok(Err(e)) => {
                        last_error = Some(Error::CannotStoreData(e.to_string()));
                        last_retryable = is_lapin_error_retryable(&e);
                        break;
                    }
                    Err(_) => {
                        last_error = Some(Error::CannotStoreData("publish timed out".into()));
                        last_retryable = true;
                        break;
                    }
                };
                in_flight.push(confirm);
            }

            // Confirms resolve in publish order over already-overlapped RTTs.
            // lapin staples a Basic.Return to whichever confirm resolves next, so under
            // multiple-ack the returned message is not attributable to a specific publish:
            // on any return the whole batch fails and the channel is cleared so a channel
            // with unresolved confirms is never reused (a later batch could otherwise
            // swallow the return and count the unroutable message as delivered).
            for confirm in in_flight {
                if let Err((error, retryable)) = self.await_confirmation(confirm).await {
                    last_error = Some(error);
                    last_retryable = retryable;
                    break;
                }
                confirmed += 1;
            }

            let Some(error) = last_error else {
                *self.state.lock().await = Some(state);
                return Ok(confirmed as u64);
            };
            drop(state);
            attempts += 1;

            if !last_retryable || attempts >= self.max_retries {
                self.record_publish_errors(messages.len() - confirmed);
                return Err(error);
            }

            let delay = retry_backoff(self.retry_delay, attempts, self.max_retry_delay);
            warn!(
                "Transient RabbitMQ publish error for connector ID: {} (attempt {attempts}/{}): {error}. Retrying in {:?}.",
                self.id, self.max_retries, delay
            );
            tokio::time::sleep(delay).await;
        }
    }

    fn properties(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        message: &ConsumedMessage,
    ) -> BasicProperties {
        let mut props = BasicProperties::default().with_delivery_mode(self.delivery_mode);
        let headers = self.build_headers(topic_metadata, messages_metadata, message);
        if !headers.inner().is_empty() {
            props = props.with_headers(headers);
        }

        props
    }

    async fn await_confirmation(&self, confirm: PublisherConfirm) -> Result<(), (Error, bool)> {
        match timeout(self.timeout, confirm).await {
            Ok(Ok(Confirmation::Ack(None))) => Ok(()),
            Ok(Ok(Confirmation::Ack(Some(_)))) => Err((
                Error::InvalidRecordValue("message returned as unroutable by RabbitMQ".into()),
                false,
            )),
            Ok(Ok(Confirmation::Nack(_))) => Err((
                Error::CannotStoreData("message nack'd by RabbitMQ".into()),
                true,
            )),
            Ok(Ok(Confirmation::NotRequested)) => Err((
                Error::CannotStoreData("publisher confirms not enabled".into()),
                false,
            )),
            Ok(Err(error)) => Err((
                Error::CannotStoreData(format!("publish rejected: {error}")),
                is_lapin_error_retryable(&error),
            )),
            Err(_) => Err((
                Error::CannotStoreData("publisher confirmation timed out".into()),
                true,
            )),
        }
    }

    fn build_headers(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        message: &ConsumedMessage,
    ) -> FieldTable {
        let mut headers = FieldTable::default();
        if let Some(user_headers) = &message.headers
            && !user_headers.is_empty()
        {
            for (key, value) in user_headers {
                let name = HeaderName(key).to_string();
                let name_len = name.len();
                let Ok(name) = ShortString::try_new(name) else {
                    self.skip_long_header_name(message.offset, name_len);
                    continue;
                };
                let amqp_value = if value.kind() == HeaderKind::String {
                    AMQPValue::LongString(value.to_string_value().into())
                } else {
                    AMQPValue::ByteArray(ByteArray::from(value.as_bytes()))
                };
                let _: &mut _ = headers.insert(name, amqp_value);
            }
        }
        if self.include_metadata {
            let _: &mut _ = headers.insert(
                "iggy_stream".into(),
                AMQPValue::LongString(topic_metadata.stream.clone().into()),
            );
            let _: &mut _ = headers.insert(
                "iggy_topic".into(),
                AMQPValue::LongString(topic_metadata.topic.clone().into()),
            );
            let _: &mut _ = headers.insert(
                "iggy_partition_id".into(),
                AMQPValue::LongUInt(messages_metadata.partition_id),
            );
            let _: &mut _ = headers.insert(
                "iggy_offset".into(),
                AMQPValue::LongLongInt(message.offset.cast_signed()),
            );
        }
        headers
    }

    fn skip_long_header_name(&self, offset: u64, name_len: usize) {
        let _: u64 = self.skipped_header_names.fetch_add(1, Ordering::Relaxed);
        if self.header_name_warned.swap(true, Ordering::Relaxed) {
            debug!(
                "RabbitMQ sink ID: {} skips a user header at offset: {offset}, name length: {name_len} bytes",
                self.id
            );
        } else {
            warn!(
                "RabbitMQ sink ID: {} skips a user header at offset: {offset}, because its name of {name_len} bytes exceeds the AMQP limit of 255. Later skips log at debug level, and the close summary counts them once per publish attempt.",
                self.id
            );
        }
    }

    fn record_publish_errors(&self, remaining: usize) {
        let _: u64 = self
            .publish_errors
            .fetch_add(remaining as u64, Ordering::Relaxed);
    }

    async fn reconnect(&self, remaining: usize) -> Result<RabbitMqState, Error> {
        warn!("Reconnecting RabbitMQ sink ID: {}", self.id);
        self.connect_with_timeout().await.map_err(|error| {
            self.record_publish_errors(remaining);
            Error::Connection(format!("failed to reconnect: {error}"))
        })
    }

    async fn connect_with_timeout(&self) -> Result<RabbitMqState, Error> {
        timeout(self.timeout, self.establish_connection())
            .await
            .map_err(|_| Error::Connection("connection setup timed out".into()))?
    }

    async fn establish_connection(&self) -> Result<RabbitMqState, Error> {
        // The parser's error can quote the whole URL, password included. The
        // parsed URI is a local only: its Debug and Display print the password.
        let uri: AMQPUri = self.amqp_url.expose_secret().parse().map_err(|_| {
            Error::InvalidConfigValue(
                "amqp_url is not a valid AMQP URL. Check that it has the form \
                 amqp://user:password@host:port/vhost and that reserved characters in the \
                 user name and password are percent-encoded"
                    .to_string(),
            )
        })?;
        let connection = Connection::connect_uri(uri, ConnectionProperties::default())
            .await
            .map_err(|e| Error::Connection(e.to_string()))?;
        let channel = connection
            .create_channel()
            .await
            .map_err(|e| Error::Connection(e.to_string()))?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .map_err(|e| Error::Connection(e.to_string()))?;
        let exchange_kind = self.exchange_kind()?;
        channel
            .exchange_declare(
                self.exchange.as_str().into(),
                exchange_kind,
                ExchangeDeclareOptions {
                    durable: self.durable_exchange,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|e| Error::Connection(e.to_string()))?;
        Ok(RabbitMqState {
            connection,
            channel,
        })
    }
}

#[async_trait]
impl Sink for RabbitMQSink {
    async fn open(&mut self) -> Result<(), Error> {
        let _: ExchangeKind = self.exchange_kind()?;
        let state = self.connect_with_timeout().await?;
        *self.state.get_mut() = Some(state);
        info!(
            "Opened RabbitMQ sink ID: {}, connected to exchange: {}",
            self.id, self.exchange
        );

        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let published = self
            .publish_batch_with_retry(topic_metadata, &messages_metadata, &messages)
            .await?;
        let _: u64 = self
            .messages_published
            .fetch_add(published, Ordering::Relaxed);
        if self.verbose {
            info!(
                "Published {published} messages to exchange: {}",
                self.exchange
            );
        } else {
            debug!(
                "Published {published} messages to exchange: {}",
                self.exchange
            );
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        let published = self.messages_published.load(Ordering::Relaxed);
        let errors = self.publish_errors.load(Ordering::Relaxed);
        let skipped_header_names = self.skipped_header_names.load(Ordering::Relaxed);
        info!(
            "RabbitMQ sink ID: {} processed {} messages with {} errors, skipped_header_names: {} (per publish attempt)",
            self.id, published, errors, skipped_header_names
        );

        if let Some(state) = self.state.get_mut().take() {
            state
                .channel
                .close(200, "OK".into())
                .await
                .map_err(|e| Error::Connection(e.to_string()))?;
            state
                .connection
                .close(200, "OK".into())
                .await
                .map_err(|e| Error::Connection(e.to_string()))?;
        }
        Ok(())
    }
}

fn is_lapin_error_retryable(error: &lapin::Error) -> bool {
    if let lapin::ErrorKind::ProtocolError(amqp_error) = error.kind() {
        return matches!(amqp_error.get_id(), 320 | 405);
    }
    matches!(
        error.kind(),
        lapin::ErrorKind::InvalidChannelState(..)
            | lapin::ErrorKind::InvalidConnectionState(_)
            | lapin::ErrorKind::IOError(_)
            | lapin::ErrorKind::MissingHeartbeatError
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy::prelude::{HeaderKey, HeaderValue};
    use iggy_connector_sdk::{Payload, Schema};
    use iggy_connector_testing::headers::{LONG_RAW_KEY_CASE, header_case_map, header_cases};
    use std::str::FromStr;

    fn test_config() -> RabbitMQSinkConfig {
        RabbitMQSinkConfig {
            amqp_url: SecretString::from("amqp://guest:guest@localhost:5672"),
            exchange: None,
            exchange_type: None,
            routing_key: None,
            include_metadata: Some(true),
            verbose_logging: Some(false),
            max_retries: Some(3),
            retry_delay_secs: Some(1),
            max_retry_delay_secs: Some(5),
            durable_exchange: None,
            delivery_mode: None,
            timeout_secs: None,
        }
    }

    fn test_sink(config: RabbitMQSinkConfig) -> RabbitMQSink {
        RabbitMQSink::new(1, config)
    }

    fn test_message(offset: u64) -> ConsumedMessage {
        ConsumedMessage {
            id: 1,
            offset,
            checksum: 0,
            timestamp: 0,
            origin_timestamp: 0,
            headers: None,
            payload: Payload::Text("payload".into()),
        }
    }

    #[test]
    fn given_offset_above_u32_max_when_build_headers_should_encode_full_value() {
        let sink = test_sink(test_config());
        let (topic, metadata) = header_test_metadata();
        let headers = sink.build_headers(&topic, &metadata, &test_message(u64::from(u32::MAX) + 1));
        match headers.inner().get(&ShortString::from("iggy_offset")) {
            Some(AMQPValue::LongLongInt(value)) => assert_eq!(*value, i64::from(u32::MAX) + 1),
            other => panic!("expected LongLongInt, got {other:?}"),
        }
    }

    #[test]
    fn given_user_headers_when_build_headers_should_preserve_string_and_binary() {
        let mut user_headers = std::collections::BTreeMap::new();
        let _: Option<_> = user_headers.insert(
            HeaderKey::from_str("content-type").unwrap(),
            HeaderValue::from_str("application/json").unwrap(),
        );
        let _: Option<_> = user_headers.insert(
            HeaderKey::from_str("trace-id").unwrap(),
            HeaderValue::try_from(vec![0xDE, 0xAD, 0xBE, 0xEF]).unwrap(),
        );
        let mut message = test_message(0);
        message.headers = Some(user_headers);

        let sink = test_sink(test_config());
        let (topic, metadata) = header_test_metadata();
        let headers = sink.build_headers(&topic, &metadata, &message);
        let inner = headers.inner();
        assert!(matches!(
            inner.get(&ShortString::from("content-type")),
            Some(AMQPValue::LongString(s)) if s.as_bytes() == b"application/json"
        ));
        assert!(matches!(
            inner.get(&ShortString::from("trace-id")),
            Some(AMQPValue::ByteArray(b)) if b.as_slice() == [0xDE, 0xAD, 0xBE, 0xEF]
        ));
    }

    fn header_test_metadata() -> (TopicMetadata, MessagesMetadata) {
        (
            TopicMetadata {
                stream: "test_stream".into(),
                topic: "test_topic".into(),
            },
            MessagesMetadata {
                partition_id: 0,
                current_offset: 0,
                schema: Schema::Json,
            },
        )
    }

    #[test]
    fn given_shared_header_cases_when_build_headers_should_name_them_and_skip_long_names() {
        let mut message = test_message(0);
        message.headers = Some(header_case_map());
        let mut config = test_config();
        config.include_metadata = Some(false);
        let sink = test_sink(config);
        let (topic, metadata) = header_test_metadata();

        let headers = sink.build_headers(&topic, &metadata, &message);

        let inner = headers.inner();
        let cases = header_cases();
        assert_eq!(inner.len(), cases.len() - 1);
        for case in cases.iter().filter(|case| case.label != LONG_RAW_KEY_CASE) {
            let name = ShortString::try_new(case.expected_name.clone()).unwrap();
            assert!(
                matches!(
                    inner.get(&name),
                    Some(AMQPValue::LongString(value)) if value.as_bytes() == case.label.as_bytes()
                ),
                "case {}",
                case.label
            );
        }
        assert_eq!(sink.skipped_header_names.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_raw_keys_at_the_amqp_limit_when_build_headers_should_keep_187_and_skip_188_bytes() {
        // `~raw:` plus unpadded base64url: 187 bytes give 255, 188 bytes give 256.
        let kept = HeaderKey::from_raw(HeaderKind::Raw, &[0u8; 187]).unwrap();
        let skipped = HeaderKey::from_raw(HeaderKind::Raw, &[1u8; 188]).unwrap();
        let mut message = test_message(0);
        message.headers = Some(std::collections::BTreeMap::from([
            (kept.clone(), HeaderValue::from_str("kept").unwrap()),
            (skipped, HeaderValue::from_str("skipped").unwrap()),
        ]));
        let mut config = test_config();
        config.include_metadata = Some(false);
        let sink = test_sink(config);
        let (topic, metadata) = header_test_metadata();

        let headers = sink.build_headers(&topic, &metadata, &message);

        let kept_name = HeaderName(&kept).to_string();
        assert_eq!(kept_name.len(), 255);
        assert_eq!(headers.inner().len(), 1);
        assert!(
            headers
                .inner()
                .contains_key(&ShortString::try_new(kept_name).unwrap())
        );
        assert_eq!(sink.skipped_header_names.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_escaped_string_keys_at_the_amqp_limit_when_build_headers_should_keep_255_byte_names() {
        // `~string_b64:` plus unpadded base64url: 182 bytes give 255, 183 bytes give 256.
        // `~string:` plus the key: 247 bytes give 255, 248 bytes give 256.
        let kept = [
            HeaderKey::from_raw(HeaderKind::String, &[0xffu8; 182]).unwrap(),
            HeaderKey::from_str(&format!("~{}", "k".repeat(246))).unwrap(),
        ];
        let skipped = [
            HeaderKey::from_raw(HeaderKind::String, &[0xfeu8; 183]).unwrap(),
            HeaderKey::from_str(&format!("~{}", "s".repeat(247))).unwrap(),
        ];
        let mut message = test_message(0);
        message.headers = Some(
            kept.iter()
                .chain(&skipped)
                .map(|key| (key.clone(), HeaderValue::from_str("value").unwrap()))
                .collect(),
        );
        let mut config = test_config();
        config.include_metadata = Some(false);
        let sink = test_sink(config);
        let (topic, metadata) = header_test_metadata();

        let headers = sink.build_headers(&topic, &metadata, &message);

        assert_eq!(headers.inner().len(), kept.len());
        for key in &kept {
            let name = HeaderName(key).to_string();
            assert_eq!(name.len(), 255, "name {name}");
            assert!(
                headers
                    .inner()
                    .contains_key(&ShortString::try_new(name).unwrap())
            );
        }
        assert_eq!(
            sink.skipped_header_names.load(Ordering::Relaxed),
            skipped.len() as u64
        );
    }

    #[test]
    fn given_user_header_named_like_metadata_when_build_headers_should_keep_metadata() {
        let mut message = test_message(0);
        message.headers = Some(std::collections::BTreeMap::from([(
            HeaderKey::from_str("iggy_stream").unwrap(),
            HeaderValue::from_str("user value").unwrap(),
        )]));
        let sink = test_sink(test_config());
        let (topic, metadata) = header_test_metadata();

        let headers = sink.build_headers(&topic, &metadata, &message);

        assert!(matches!(
            headers.inner().get(&ShortString::from("iggy_stream")),
            Some(AMQPValue::LongString(value)) if value.as_bytes() == b"test_stream"
        ));
    }

    #[test]
    fn given_persistent_delivery_mode_when_new_should_set_delivery_mode_2() {
        let sink = test_sink(test_config());
        assert_eq!(sink.delivery_mode, 2);
    }

    #[test]
    fn given_non_persistent_delivery_mode_when_new_should_set_delivery_mode_1() {
        let mut config = test_config();
        config.delivery_mode = Some("non_persistent".into());
        let sink = test_sink(config);
        assert_eq!(sink.delivery_mode, 1);
    }

    #[test]
    fn given_durable_exchange_when_new_should_default_to_true() {
        let sink = test_sink(test_config());
        assert!(sink.durable_exchange);
    }

    #[test]
    fn given_known_exchange_type_when_exchange_kind_should_map_to_lapin_kind() {
        let sink = test_sink(test_config());
        assert!(matches!(sink.exchange_kind(), Ok(ExchangeKind::Topic)));
    }

    #[test]
    fn given_unknown_exchange_type_when_exchange_kind_should_error() {
        let mut config = test_config();
        config.exchange_type = Some("mystery".into());
        let sink = test_sink(config);
        assert!(matches!(
            sink.exchange_kind(),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_transient_lapin_error_when_is_lapin_error_retryable_should_return_true() {
        let errors = [
            lapin::ErrorKind::InvalidChannelState(lapin::ChannelState::Closed, "basic_publish"),
            lapin::ErrorKind::InvalidConnectionState(lapin::ConnectionState::Error),
            lapin::ErrorKind::IOError(std::sync::Arc::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset by peer",
            ))),
            lapin::ErrorKind::MissingHeartbeatError,
            lapin::ErrorKind::ProtocolError(lapin::protocol::AMQPError::new(
                lapin::protocol::AMQPErrorKind::Soft(
                    lapin::protocol::AMQPSoftError::RESOURCELOCKED,
                ),
                "RESOURCE_LOCKED".into(),
            )),
        ];
        for error in errors {
            let error = error.into();
            assert!(
                is_lapin_error_retryable(&error),
                "expected {error:?} to be retryable"
            );
        }
    }

    #[test]
    fn given_permanent_lapin_error_when_is_lapin_error_retryable_should_return_false() {
        let errors = [
            lapin::ErrorKind::ProtocolError(lapin::protocol::AMQPError::new(
                lapin::protocol::AMQPErrorKind::Soft(
                    lapin::protocol::AMQPSoftError::PRECONDITIONFAILED,
                ),
                "PRECONDITION_FAILED".into(),
            )),
            lapin::ErrorKind::InvalidChannel(0),
        ];
        for error in errors {
            let error = error.into();
            assert!(
                !is_lapin_error_retryable(&error),
                "expected {error:?} to be permanent"
            );
        }
    }

    #[test]
    fn given_timeout_secs_when_new_should_set_timeout() {
        let mut config = test_config();
        config.timeout_secs = Some(7);
        let sink = test_sink(config);
        assert_eq!(sink.timeout, Duration::from_secs(7));
    }

    #[test]
    fn given_zero_timeout_secs_when_new_should_default_to_30() {
        let mut config = test_config();
        config.timeout_secs = Some(0);
        let sink = test_sink(config);
        assert_eq!(sink.timeout, Duration::from_secs(30));
        assert!(
            sink.amqp_url
                .expose_secret()
                .ends_with("connection_timeout=30000")
        );
    }

    #[test]
    fn given_minimal_config_when_deserialized_should_apply_defaults() {
        let config: RabbitMQSinkConfig = serde_json::from_str("{}").unwrap();
        let sink = RabbitMQSink::new(1, config);
        assert_eq!(
            sink.amqp_url.expose_secret(),
            "amqp://guest:guest@localhost:5672?connection_timeout=30000"
        );
        assert_eq!(sink.exchange, "iggy_events");
        assert_eq!(sink.exchange_type, "topic");
        assert_eq!(sink.routing_key, "iggy.messages");
        assert!(sink.include_metadata);
        assert!(sink.durable_exchange);
        assert_eq!(sink.delivery_mode, 2);
        assert_eq!(sink.max_retries, 3);
        assert_eq!(sink.retry_delay, Duration::from_secs(1));
        assert_eq!(sink.max_retry_delay, Duration::from_secs(5));
        assert_eq!(sink.timeout, Duration::from_secs(30));
    }

    #[test]
    fn given_unknown_delivery_mode_when_new_should_default_to_persistent() {
        let mut config = test_config();
        config.delivery_mode = Some("fancy".into());
        let sink = test_sink(config);
        assert_eq!(sink.delivery_mode, 2);
    }

    // Without `//` the URL cannot be a base, and the URI parser quotes the
    // whole input, password included, in its error.
    #[tokio::test]
    async fn given_url_without_slashes_when_opening_should_not_leak_credentials() {
        let mut config = test_config();
        config.amqp_url = SecretString::from("amqp:leakuser:leakpass@localhost:5672");
        let mut sink = test_sink(config);

        let error = sink
            .open()
            .await
            .expect_err("a URL that does not parse should fail open()")
            .to_string();

        assert!(
            !error.contains("leakuser") && !error.contains("leakpass"),
            "the error must not quote the credentials: {error}"
        );
    }
}
