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

//! Plugin interfaces, message codecs and transformations for Apache Iggy connectors.

use async_trait::async_trait;
use base64::{self, Engine};
use decoders::{
    avro::AvroStreamDecoder, flatbuffer::FlatBufferStreamDecoder, json::JsonStreamDecoder,
    proto::ProtoStreamDecoder, raw::RawStreamDecoder, text::TextStreamDecoder,
};
use encoders::{
    avro::AvroStreamEncoder, flatbuffer::FlatBufferStreamEncoder, json::JsonStreamEncoder,
    proto::ProtoStreamEncoder, raw::RawStreamEncoder, text::TextStreamEncoder,
};
use iggy::prelude::{HeaderKey, HeaderValue};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use strum_macros::{Display, IntoStaticStr};
use thiserror::Error;
use tokio::runtime::Runtime;

#[cfg(feature = "api")]
pub mod api;
pub mod convert;
/// Wire formats accepted by sink pipelines.
pub mod decoders;
/// Wire formats produced by source pipelines.
pub mod encoders;
pub mod headers;
pub mod json;
/// Forwarding plugin logs to the host.
pub mod log;
pub mod retry;
/// Sink plugin entry points and delivery callbacks.
pub mod sink;
/// Source plugin entry points and batch acknowledgments.
pub mod source;
/// Message transformations for source and sink pipelines.
pub mod transforms;

pub use convert::{owned_value_into_serde_json, owned_value_to_serde_json};
pub use headers::{HeaderName, JsonHeaders};
pub use log::LogCallback;
pub use transforms::Transform;

#[doc(hidden)]
pub mod connector_macro_support {
    pub use dashmap::DashMap;
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Return the Tokio runtime shared by this plugin's connector instances.
///
/// # Panics
/// Panics if Tokio cannot initialize the plugin runtime.
#[expect(
    clippy::expect_used,
    reason = "Plugin entry points require a shared runtime and this public accessor is infallible"
)]
pub fn get_runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| Runtime::new().expect("Failed to create Tokio runtime"))
}

/// Connector state wrapper holding serialized state bytes.
///
/// The inner bytes are serialized/deserialized using `MessagePack` via the helper methods.
/// Note: Serialize/Deserialize derives are required for FFI boundary (postcard serialization).
#[derive(Debug, Serialize, Deserialize)]
pub struct ConnectorState(pub Vec<u8>);

impl ConnectorState {
    /// Deserializes the connector state into the specified type using `MessagePack`.
    /// Returns `None` if deserialization fails, logging the error.
    #[must_use]
    pub fn deserialize<T: serde::de::DeserializeOwned>(
        self,
        connector_name: &str,
        connector_id: u32,
    ) -> Option<T> {
        rmp_serde::from_slice(&self.0)
            .inspect_err(|error| {
                tracing::warn!(
                    "Failed to deserialize state for {connector_name} connector with ID: {connector_id}. {error}"
                );
            })
            .ok()
    }

    /// Serializes the provided state into a `ConnectorState` using `MessagePack`.
    /// Returns `None` if serialization fails, logging the error.
    pub fn serialize<T: serde::Serialize>(
        state: &T,
        connector_name: &str,
        connector_id: u32,
    ) -> Option<Self> {
        rmp_serde::to_vec(state)
            .inspect_err(|error| {
                tracing::error!(
                    "Failed to serialize state for {connector_name} connector with ID: {connector_id}. {error}"
                );
            })
            .ok()
            .map(ConnectorState)
    }
}

/// The Source trait defines the interface for a source connector, responsible for producing the messages to the configured stream and topic.
///
/// Once the messages are produced (e.g. fetched from an external API), they will be sent further to the specified destination.
#[async_trait]
pub trait Source: Send + Sync {
    /// Invoked when the source is initialized, allowing it to perform any necessary setup.
    /// The SDK logs a returned error with the connector ID, so the source does not need
    /// to log it before returning it.
    async fn open(&mut self) -> Result<(), Error>;

    /// Controls whether repeated NACKs stop this source.
    ///
    /// The default stops after five consecutive NACKs. Sources that hold accepted input only in
    /// memory can disable that limit so a transient broker outage does not strand their input.
    /// The SDK reads this policy once after `open()`; later changes have no effect.
    fn batch_policy(&self) -> source::BatchPolicy {
        source::BatchPolicy::default()
    }

    /// Retrieves the next batch for the runtime to process and deliver.
    async fn poll(&self) -> Result<ProducedMessages, Error>;

    /// Invoked after the runtime has finished processing the most recently polled batch.
    ///
    /// Sources that track cursors or perform destructive operations should stage those changes
    /// in [`Source::poll`] and apply them only after receiving [`source::SourceBatchResult::Ack`].
    /// A [`source::SourceBatchResult::Nack`] means the staged changes must be discarded so the
    /// batch can be polled again. The SDK allows only one batch to be in flight at a time and
    /// stops polling if this method returns an error. The default no-op is suitable only for
    /// sources that have no staged cursor changes or destructive work.
    async fn on_batch_result(&self, _result: source::SourceBatchResult) -> Result<(), Error> {
        Ok(())
    }

    /// Invoked when the source is closed, allowing it to perform any necessary cleanup.
    async fn close(&mut self) -> Result<(), Error>;
}

/// The Sink trait defines the interface for a sink connector, responsible for consuming the messages from the configured topics.
///
/// Once the messages are consumed (and optionally transformed before), they should be sent further to the specified destination.
#[async_trait]
pub trait Sink: Send + Sync {
    /// Invoked when the sink is initialized, allowing it to perform any necessary setup.
    /// The SDK logs a returned error with the connector ID, so the sink does not need
    /// to log it before returning it.
    async fn open(&mut self) -> Result<(), Error>;

    /// Invoked for each run of messages polled from the configured stream(s) and topic(s).
    ///
    /// One poll can reach the plugin as more than one call. The runtime groups a batch into
    /// contiguous runs of a single payload variant and sends each run on its own, so a batch
    /// whose variant changes partway through arrives as several calls, every one of them
    /// repeating the same `messages_metadata.current_offset`. A batch that lost every message
    /// to the decoder or to a transform still arrives, as one call carrying no messages.
    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error>;

    /// Whether this sink must be opened with at-least-once delivery.
    fn requires_at_least_once(&self) -> bool {
        false
    }

    /// Called once after [`Sink::open`] when the sink is configured for at-least-once delivery.
    ///
    /// Returning `Ok` promises that, from now on, a successful [`Sink::consume`] never drops a
    /// message without failing the call, unless the sink's configuration explicitly tells it to
    /// skip messages it cannot write and it logs each one with its offset, and that a successful
    /// [`Sink::flush`] proves that the destination acknowledged every message of the covered
    /// partitions handed over so far.
    /// Return [`Error::Unsupported`] when the sink, or the configuration it was opened with,
    /// cannot keep that promise. The default does.
    ///
    /// # Errors
    /// Returns `Error::Unsupported` if the sink cannot meet the delivery contract.
    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        Err(Error::Unsupported(
            "this sink does not support at-least-once delivery".to_owned(),
        ))
    }

    /// Makes every message of `partitions` that [`Sink::consume`] accepted, up to and including
    /// each listed offset, durable at the destination. The runtime stores consumer offsets only
    /// after this returns `Ok`, and only calls it after [`Sink::enable_at_least_once`] succeeded.
    ///
    /// The runtime hands over again only the partitions of a failed call: the listed partitions
    /// after a failed flush, and the partition of its messages after a failed `consume`. A sink
    /// may drop what it buffered for those partitions, but must keep the
    /// buffers of every other partition. Clearing them all would let a later flush prove
    /// messages that were never written, and the runtime would store offsets past them.
    ///
    /// Every topic of the sink has a task of its own that calls the same instance, so `consume`
    /// and `flush` of different topics run concurrently. Key buffers by topic and partition.
    ///
    /// A sink that writes inside `consume` keeps the default, which has nothing left to do.
    async fn flush(
        &self,
        _topic_metadata: &TopicMetadata,
        _partitions: &[FlushPartition],
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Invoked when the sink is closed, allowing it to perform any necessary cleanup.
    async fn close(&mut self) -> Result<(), Error>;
}

/// Message content after decoding or transformation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Payload {
    /// A JSON document.
    Json(simd_json::OwnedValue),
    /// Uninterpreted bytes.
    Raw(Vec<u8>),
    /// UTF-8 text.
    Text(String),
    /// Text representation of a protobuf payload.
    Proto(String),
    /// A `FlatBuffers` buffer.
    FlatBuffer(Vec<u8>),
    /// Avro data.
    Avro(Vec<u8>),
}

impl Payload {
    /// The `Schema` describing this payload's variant.
    ///
    /// Not the same thing as `StreamDecoder::schema`, which names the wire
    /// format a decoder reads rather than the variant it hands back: the Avro
    /// and `FlatBuffer` decoders return `Payload::Json` whenever `extract_as_json`
    /// is set, and the Proto decoder returns `Payload::Json` or `Payload::Raw`
    /// depending on the path it takes. A transform may change the variant again
    /// after that. Anything tagging a payload for transport has to read the tag
    /// off the payload it actually holds.
    #[must_use]
    pub const fn schema(&self) -> Schema {
        match self {
            Self::Json(_) => Schema::Json,
            Self::Raw(_) => Schema::Raw,
            Self::Text(_) => Schema::Text,
            Self::Proto(_) => Schema::Proto,
            Self::FlatBuffer(_) => Schema::FlatBuffer,
            Self::Avro(_) => Schema::Avro,
        }
    }

    /// Rebuilds a payload from a tag produced by `Payload::schema`.
    ///
    /// The variant-preserving inverse of `Payload::schema`, and not the same
    /// thing as `Schema::try_into_payload`, which reads a tag naming the wire
    /// format a source plugin sent. The two disagree on `Schema::Proto`: it
    /// means protobuf wire bytes to a source and a `Payload::Proto` string
    /// here, so the sink path needs its own inverse to get its variant back.
    ///
    /// # Errors
    /// Returns an error for invalid JSON or invalid UTF-8 in a text variant.
    pub fn try_from_schema(schema: Schema, mut value: Vec<u8>) -> Result<Self, Error> {
        match schema {
            Schema::Json => Ok(Self::Json(
                crate::json::to_owned_value(&mut value).map_err(|_| Error::InvalidJsonPayload)?,
            )),
            Schema::Raw => Ok(Self::Raw(value)),
            Schema::Text => Ok(Self::Text(
                String::from_utf8(value).map_err(|_| Error::InvalidTextPayload)?,
            )),
            Schema::Proto => Ok(Self::Proto(
                String::from_utf8(value).map_err(|_| Error::InvalidProtobufPayload)?,
            )),
            Schema::FlatBuffer => Ok(Self::FlatBuffer(value)),
            Schema::Avro => Ok(Self::Avro(value)),
        }
    }

    /// The JSON document this payload holds, when it holds one.
    ///
    /// A `Payload::Json` is borrowed as it is. A `Payload::Proto` is parsed,
    /// because `proto_convert` puts the JSON text it was handed there whenever
    /// it has no descriptor or the encode fails, and puts arbitrary text there
    /// on its text and raw paths. The parse can therefore fail by design, and
    /// `None` means the text has to be treated as text. Every other variant is
    /// `None`.
    ///
    /// Proto text is parsed from a copy: `simd_json` mutates its buffer even when
    /// the parse fails, and the text has to survive for the fallback.
    pub fn json_document(&self) -> Option<Cow<'_, simd_json::OwnedValue>> {
        match self {
            Self::Json(value) => Some(Cow::Borrowed(value)),
            Self::Proto(text) => {
                let mut bytes = text.as_bytes().to_vec();
                crate::json::to_owned_value(&mut bytes).ok().map(Cow::Owned)
            }
            Self::Raw(_) | Self::Text(_) | Self::FlatBuffer(_) | Self::Avro(_) => None,
        }
    }

    /// The same payload, with proto text that holds a JSON document replaced by
    /// that document.
    ///
    /// The consuming counterpart to `json_document`, for a sink that wants the
    /// descriptor-less `proto_convert` fallback to take its existing JSON path.
    /// A `Payload::Json` already holds the document and is returned as it is,
    /// and proto text that is not JSON stays `Payload::Proto` for the sink's
    /// text handling. Every other variant is returned unchanged.
    #[must_use]
    pub fn into_json_document(self) -> Self {
        match self.json_document() {
            Some(Cow::Owned(document)) => Self::Json(document),
            _ => self,
        }
    }

    /// Consuming conversion — transfers ownership of inner buffers.
    ///
    /// # Errors
    /// Returns an error if JSON serialization fails.
    pub fn try_into_vec(self) -> Result<Vec<u8>, Error> {
        match self {
            Self::Json(value) => {
                Ok(simd_json::to_vec(&value).map_err(|_| Error::InvalidJsonPayload)?)
            }
            Self::Raw(value) | Self::FlatBuffer(value) | Self::Avro(value) => Ok(value),
            Self::Text(text) | Self::Proto(text) => Ok(text.into_bytes()),
        }
    }

    /// Borrowing serialisation — no clone, no ownership transfer.
    ///
    /// - Json: serialises the `OwnedValue` in place → one allocation
    ///   for the output `Vec<u8>`, zero clone of the value tree.
    /// - Raw: returns a copy of the inner bytes (unavoidable — caller
    ///   needs owned bytes and we only have a reference).
    /// - Text/Proto: copies the string bytes (same reasoning).
    /// - `FlatBuffer`: copies the buffer bytes.
    ///
    /// For `Json` this replaces a deep clone of the entire `OwnedValue` tree
    /// with a single serialisation pass — O(n) work either way, but the clone
    /// path does O(n) allocation + O(n) serialisation, while this path does
    /// only O(n) serialisation.
    ///
    /// Named `try_to_bytes` (not `try_as_bytes`) because it allocates and
    /// returns an owned `Vec<u8>` — following the Rust API guideline that
    /// `as_` implies a cheap borrowed view while `to_` implies an owned,
    /// potentially-allocating conversion.
    ///
    /// # Errors
    /// Returns an error if JSON serialization fails.
    pub fn try_to_bytes(&self) -> Result<Vec<u8>, Error> {
        match self {
            Self::Json(value) => simd_json::to_vec(value).map_err(|_| Error::InvalidJsonPayload),
            Self::Raw(value) | Self::FlatBuffer(value) | Self::Avro(value) => Ok(value.clone()),
            Self::Text(text) | Self::Proto(text) => Ok(text.as_bytes().to_vec()),
        }
    }
}

impl std::fmt::Display for Payload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json(value) => write!(
                f,
                "Json({})",
                simd_json::to_string_pretty(value).unwrap_or_default()
            ),
            Self::Raw(value) => write!(f, "Raw({value:#?})"),
            Self::Text(text) => write!(f, "Text({text})"),
            Self::Proto(text) => write!(f, "Proto({text})"),
            Self::FlatBuffer(value) => write!(f, "FlatBuffer({} bytes)", value.len()),
            Self::Avro(value) => write!(f, "Avro({} bytes)", value.len()),
        }
    }
}

#[repr(C)]
#[derive(
    Debug, Default, Copy, Clone, Eq, Hash, PartialEq, Serialize, Deserialize, Display, IntoStaticStr,
)]
/// Format tag for wire bytes or a decoded payload.
#[serde(rename_all = "snake_case")]
pub enum Schema {
    /// A JSON document.
    #[default]
    #[strum(to_string = "json")]
    Json,
    /// Uninterpreted bytes.
    #[strum(to_string = "raw")]
    Raw,
    /// UTF-8 text.
    #[strum(to_string = "text")]
    Text,
    /// Protobuf wire bytes on input or protobuf text in a decoded payload.
    #[strum(to_string = "proto")]
    Proto,
    /// A `FlatBuffers` buffer.
    #[strum(to_string = "flatbuffer")]
    FlatBuffer,
    /// Avro data.
    #[strum(to_string = "avro")]
    Avro,
}

impl Schema {
    /// Rebuilds a payload from a tag naming the wire format its bytes are in.
    ///
    /// Carries the source path, where a plugin sets `ProducedMessages::schema`
    /// to describe the bytes it produced. `Schema::Proto` therefore means
    /// protobuf wire bytes and is read as a `prost_types::Any`. Use
    /// `Payload::try_from_schema` to invert a tag that came from
    /// `Payload::schema` instead.
    ///
    /// # Errors
    /// Returns an error for invalid JSON or UTF-8 text.
    pub fn try_into_payload(self, value: Vec<u8>) -> Result<Payload, Error> {
        match self {
            Self::Proto => match prost_types::Any::decode(value.as_slice()) {
                Ok(any) => {
                    let json_value = simd_json::json!({
                        "type_url": any.type_url,
                        "value": base64::engine::general_purpose::STANDARD.encode(&any.value),
                    });
                    Ok(Payload::Json(json_value))
                }
                Err(_) => Ok(Payload::Raw(value)),
            },
            Self::Json | Self::Text | Self::Raw | Self::FlatBuffer | Self::Avro => {
                Payload::try_from_schema(self, value)
            }
        }
    }

    /// Create a decoder with the default settings for this schema.
    #[must_use]
    pub fn decoder(self) -> Arc<dyn StreamDecoder> {
        match self {
            Self::Json => Arc::new(JsonStreamDecoder),
            Self::Raw => Arc::new(RawStreamDecoder),
            Self::Text => Arc::new(TextStreamDecoder),
            Self::Proto => Arc::new(ProtoStreamDecoder::default()),
            Self::FlatBuffer => Arc::new(FlatBufferStreamDecoder::default()),
            Self::Avro => Arc::new(AvroStreamDecoder::default()),
        }
    }

    /// Create an encoder with the default settings for this schema.
    #[must_use]
    pub fn encoder(self) -> Arc<dyn StreamEncoder> {
        match self {
            Self::Json => Arc::new(JsonStreamEncoder),
            Self::Raw => Arc::new(RawStreamEncoder),
            Self::Text => Arc::new(TextStreamEncoder),
            Self::Proto => Arc::new(ProtoStreamEncoder::default()),
            Self::FlatBuffer => Arc::new(FlatBufferStreamEncoder::default()),
            Self::Avro => Arc::new(AvroStreamEncoder::default()),
        }
    }
}

/// Topic addressed by a sink call.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct TopicMetadata {
    /// Iggy stream identifier.
    pub stream: String,
    /// Topic identifier within the stream.
    pub topic: String,
}

/// Describes the run of messages carried by one `Sink::consume` call.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct MessagesMetadata {
    /// The partition the run was polled from.
    pub partition_id: u32,
    /// The partition's high-water offset at the time of the poll, not the offset of the last
    /// message in this run. Every call the poll produces repeats it, so a sink that keys a
    /// commit, a file name or a table version on it has to tolerate the repeat.
    pub current_offset: u64,
    /// The variant every `Payload` in this run holds, which is not always the stream's
    /// configured `schema`: a decoder may return a different form than the wire format it
    /// reads, and a transform may change the variant again. An empty run has no payload to
    /// read a variant from and carries the stream's configured schema instead.
    pub schema: Schema,
}

/// One partition of a [`Sink::flush`]: every message of it up to and including `offset` that
/// the sink accepted must be durable once the flush succeeds.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlushPartition {
    /// Partition whose writes must be flushed.
    pub partition_id: u32,
    /// Inclusive upper bound for this flush.
    pub offset: u64,
}

/// Message polled from Iggy before decoding.
#[repr(C)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReceivedMessage {
    /// Message identifier.
    pub id: u128,
    /// Position in the topic partition.
    pub offset: u64,
    /// Checksum of the message data.
    pub checksum: u64,
    /// Message timestamp in microseconds.
    pub timestamp: u64,
    /// Original producer timestamp in microseconds.
    pub origin_timestamp: u64,
    /// Application headers carried with the message.
    pub headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
    /// Message body.
    pub payload: Vec<u8>,
}

/// Batch returned by a single source poll.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct ProducedMessages {
    /// Format shared by the batch.
    pub schema: Schema,
    /// Messages in delivery order.
    pub messages: Vec<ProducedMessage>,
    /// Source checkpoint associated with this batch.
    pub state: Option<ConnectorState>,
}

/// Message supplied by a source before runtime processing.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct ProducedMessage {
    /// Message identifier.
    pub id: Option<u128>,
    /// Checksum of the message data.
    pub checksum: Option<u64>,
    /// Message timestamp in microseconds.
    pub timestamp: Option<u64>,
    /// Original producer timestamp in microseconds.
    pub origin_timestamp: Option<u64>,
    /// Application headers carried with the message.
    pub headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
    /// Message body.
    pub payload: Vec<u8>,
}

/// Message available to transforms between decoding and encoding.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct DecodedMessage {
    /// Message identifier.
    pub id: Option<u128>,
    /// Position in the topic partition.
    pub offset: Option<u64>,
    /// Checksum of the message data.
    pub checksum: Option<u64>,
    /// Message timestamp in microseconds.
    pub timestamp: Option<u64>,
    /// Original producer timestamp in microseconds.
    pub origin_timestamp: Option<u64>,
    /// Application headers carried with the message.
    pub headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
    /// Message body.
    pub payload: Payload,
}

/// Batch serialized for a sink plugin.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct RawMessages {
    /// Format shared by the batch.
    pub schema: Schema,
    /// Messages in delivery order.
    pub messages: Vec<RawMessage>,
}

/// Sink message with serialized headers and payload.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct RawMessage {
    /// Message identifier.
    pub id: u128,
    /// Position in the topic partition.
    pub offset: u64,
    /// Checksum of the message data.
    pub checksum: u64,
    /// Message timestamp in microseconds.
    pub timestamp: u64,
    /// Original producer timestamp in microseconds.
    pub origin_timestamp: u64,
    /// Serialized message headers.
    pub headers: Vec<u8>,
    /// Message body.
    pub payload: Vec<u8>,
}

/// Message handed to a sink after runtime processing.
#[repr(C)]
#[derive(Debug, Serialize, Deserialize)]
pub struct ConsumedMessage {
    /// Message identifier.
    pub id: u128,
    /// Position in the topic partition.
    pub offset: u64,
    /// Checksum of the message data.
    pub checksum: u64,
    /// Message timestamp in microseconds.
    pub timestamp: u64,
    /// Original producer timestamp in microseconds.
    pub origin_timestamp: u64,
    /// Application headers carried with the message.
    pub headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
    /// Message body.
    pub payload: Payload,
}

/// Reads a wire format into a payload for processing.
pub trait StreamDecoder: Send + Sync {
    /// Wire format used by this codec.
    fn schema(&self) -> Schema;
    /// Decode a message body using this schema.
    ///
    /// # Errors
    /// Returns an error if the decoder rejects the message body.
    fn decode(&self, payload: Vec<u8>) -> Result<Payload, Error>;
}

/// Writes a processed payload in a wire format.
pub trait StreamEncoder: Send + Sync {
    /// Wire format used by this codec.
    fn schema(&self) -> Schema;
    /// Serialize the payload using this schema.
    ///
    /// # Errors
    /// Returns an error if the codec cannot represent or serialize this payload.
    fn encode(&self, payload: Payload) -> Result<Vec<u8>, Error>;
}

/// Failures reported by plugins and the connector runtime.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Error)]
pub enum Error {
    /// The connector configuration is invalid.
    #[error("Invalid config")]
    InvalidConfig,
    /// A configuration value failed validation.
    #[error("Invalid config value: {0}")]
    InvalidConfigValue(String),
    /// The record does not match the expected structure.
    #[error("Invalid record")]
    InvalidRecord,
    /// A record contains an unsupported value.
    #[error("Invalid record value: {0}")]
    InvalidRecordValue(String),
    /// The requested transform could not be configured.
    #[error("Invalid transformer")]
    InvalidTransformer,
    /// An HTTP operation failed.
    #[error("HTTP request failed: {0}")]
    HttpRequestFailed(String),
    /// Connector initialization failed.
    #[error("Init error: {0}")]
    InitError(String),
    /// The operation does not accept this payload variant.
    #[error("Invalid payload type")]
    InvalidPayloadType,
    /// The JSON document could not be read or written.
    #[error("Invalid JSON payload.")]
    InvalidJsonPayload,
    /// The payload is not valid UTF-8 text.
    #[error("Invalid text payload.")]
    InvalidTextPayload,
    /// The decoder rejected data in the specified format.
    #[error("Cannot decode schema {0}")]
    CannotDecode(Schema),
    /// The storage backend reported an error.
    #[error("Storage error: {0}")]
    Storage(String),
    /// Conversion to or from a serialized representation failed.
    #[error("Serialization error: {0}")]
    Serialization(String),
    /// The payload is invalid for the protobuf codec.
    #[error("Invalid protobuf payload.")]
    InvalidProtobufPayload,
    /// The checkpoint file could not be opened.
    #[error("Cannot open state file")]
    CannotOpenStateFile,
    /// The checkpoint file could not be read.
    #[error("Cannot read state file")]
    CannotReadStateFile,
    /// The checkpoint file could not be written.
    #[error("Cannot write state file")]
    CannotWriteStateFile,
    /// The connector cannot use the supplied state.
    #[error("Invalid state")]
    InvalidState,
    /// Communication with an external service failed.
    #[error("Connection error: {0}")]
    Connection(String),
    /// The destination could not store the submitted data.
    #[error("Cannot store data: {0}")]
    CannotStoreData(String),
    /// A non-transient HTTP error (e.g. 400 Bad Request, 422 Unprocessable
    /// Entity) that retrying will not fix. Connectors use this variant to
    /// distinguish permanent data/schema issues from transient connectivity
    /// failures so that circuit breakers are not tripped by bad data.
    #[error("Permanent HTTP error: {0}")]
    PermanentHttpError(String),
    /// The source schema could not be mapped to the destination schema.
    /// Indicates a table definition or configuration problem.
    #[error("Schema mismatch: {0}")]
    SchemaMismatch(String),
    /// An I/O failure while writing data (e.g. Parquet serialization, file
    /// writer close). Distinct from record-level validation errors. May leave
    /// orphaned partial files on the object store; cleanup is caller-side.
    #[error("Write failure: {0}")]
    WriteFailure(String),
    /// In-memory transaction preparation failed (e.g. invalid partition spec,
    /// schema validation). Typically deterministic in the current Iceberg
    /// version; check the underlying Iceberg error to decide retryability.
    #[error("Transaction apply error: {0}")]
    TransactionApplyError(String),
    /// A catalog commit failed. `Transaction::commit()` consumes the
    /// transaction, so retrying requires rebuilding it from new data files.
    /// Retry is not idempotent: callers must verify via the catalog whether
    /// the original commit was applied before retrying, otherwise data may
    /// be duplicated.
    #[error("Catalog commit error: {0}")]
    CatalogCommitError(String),
    /// The state store is temporarily unavailable (5xx, timeout, connect
    /// failure) and bounded retries were exhausted. The operation may succeed
    /// later; the batch-ack path Nacks and the plugin re-polls.
    #[error("Transient state error: {0}")]
    TransientState(String),
    /// The state store rejected the operation in a way retrying cannot fix
    /// (version conflict, revoked authorization, protocol violation). No
    /// write from this process can be expected to succeed again.
    #[error("Permanent state error: {0}")]
    PermanentState(String),
    /// A previous save failed permanently, so the state provider refuses
    /// further saves without touching the network. Fail-fast marker, never
    /// retried.
    #[error("State provider latched after a permanent state error")]
    StateLatched,
    /// The sink cannot provide a capability the runtime asked for, such as at-least-once
    /// delivery. Retrying the same request will not change the answer.
    #[error("Unsupported: {0}")]
    Unsupported(String),
}

impl Error {
    /// Whether retrying the same messages cannot succeed. The runtime stops the delivery of an
    /// at-least-once sink on a permanent error and retries a transient one.
    #[must_use]
    pub const fn is_permanent(&self) -> bool {
        match self {
            Self::InvalidConfig
            | Self::InvalidConfigValue(_)
            | Self::InvalidRecord
            | Self::InvalidRecordValue(_)
            | Self::InvalidTransformer
            | Self::InvalidPayloadType
            | Self::InvalidJsonPayload
            | Self::InvalidTextPayload
            | Self::CannotDecode(_)
            | Self::Serialization(_)
            | Self::InvalidProtobufPayload
            | Self::InvalidState
            | Self::PermanentHttpError(_)
            | Self::SchemaMismatch(_)
            | Self::TransactionApplyError(_)
            | Self::PermanentState(_)
            | Self::StateLatched
            | Self::Unsupported(_) => true,
            Self::HttpRequestFailed(_)
            | Self::InitError(_)
            | Self::Storage(_)
            | Self::CannotOpenStateFile
            | Self::CannotReadStateFile
            | Self::CannotWriteStateFile
            | Self::Connection(_)
            | Self::CannotStoreData(_)
            | Self::WriteFailure(_)
            | Self::CatalogCommitError(_)
            | Self::TransientState(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all_payloads() -> Vec<(Payload, Schema)> {
        vec![
            (Payload::Json(simd_json::json!({"id": 1})), Schema::Json),
            (Payload::Json(simd_json::json!([1, 2, 3])), Schema::Json),
            (Payload::Json(simd_json::json!("scalar")), Schema::Json),
            (Payload::Json(simd_json::json!(null)), Schema::Json),
            (Payload::Raw(vec![1, 2, 3]), Schema::Raw),
            (Payload::Raw(Vec::new()), Schema::Raw),
            (Payload::Text("hello".to_owned()), Schema::Text),
            (Payload::Text(String::new()), Schema::Text),
            (Payload::Proto("proto text".to_owned()), Schema::Proto),
            (Payload::Proto(String::new()), Schema::Proto),
            (Payload::FlatBuffer(vec![4, 5, 6]), Schema::FlatBuffer),
            (Payload::FlatBuffer(Vec::new()), Schema::FlatBuffer),
            (Payload::Avro(vec![7, 8, 9]), Schema::Avro),
            (Payload::Avro(Vec::new()), Schema::Avro),
        ]
    }

    #[test]
    fn given_a_json_payload_when_the_document_is_read_should_borrow_it() {
        let payload = Payload::Json(simd_json::json!({"id": 1}));

        let document = payload
            .json_document()
            .expect("a JSON payload is a document");

        assert!(matches!(document, Cow::Borrowed(_)));
        assert_eq!(*document, simd_json::json!({"id": 1}));
    }

    #[test]
    fn given_proto_text_holding_json_when_the_document_is_read_should_parse_it() {
        let payload = Payload::Proto(r#"{"id": 1, "name": "row-1"}"#.to_owned());

        let document = payload
            .json_document()
            .expect("proto text holding JSON is a document");

        assert!(matches!(document, Cow::Owned(_)));
        assert_eq!(*document, simd_json::json!({"id": 1, "name": "row-1"}));
    }

    #[test]
    fn given_proto_text_that_is_not_json_when_the_document_is_read_should_leave_the_text_intact() {
        let text = r#"binary_data: "AQID""#;
        let payload = Payload::Proto(text.to_owned());

        assert!(payload.json_document().is_none());
        // simd_json overwrites its input buffer on a failed parse, so this
        // only holds because the parse ran on a copy.
        let Payload::Proto(kept) = &payload else {
            panic!("the variant must not change");
        };
        assert_eq!(kept, text);
    }

    #[test]
    fn given_a_payload_that_is_not_json_or_proto_when_the_document_is_read_should_return_none() {
        for payload in [
            Payload::Text(r#"{"id": 1}"#.to_owned()),
            Payload::Raw(br#"{"id": 1}"#.to_vec()),
            Payload::FlatBuffer(vec![1, 2, 3]),
            Payload::Avro(vec![1, 2, 3]),
        ] {
            assert!(
                payload.json_document().is_none(),
                "{payload} must not be read as a document"
            );
        }
    }

    #[test]
    fn given_proto_text_holding_json_when_converted_should_become_a_json_payload() {
        let payload = Payload::Proto(r#"{"id": 1, "name": "row-1"}"#.to_owned());

        let Payload::Json(document) = payload.into_json_document() else {
            panic!("proto text holding JSON becomes a JSON payload");
        };

        assert_eq!(document, simd_json::json!({"id": 1, "name": "row-1"}));
    }

    #[test]
    fn given_proto_text_that_is_not_json_when_converted_should_keep_the_text_intact() {
        let text = r#"binary_data: "AQID""#;

        let converted = Payload::Proto(text.to_owned()).into_json_document();

        // The text survives only because the parse ran on a copy; an in-place
        // parse would leave it overwritten here.
        let Payload::Proto(kept) = &converted else {
            panic!("the variant must not change");
        };
        assert_eq!(kept, text);
    }

    #[test]
    fn given_a_json_payload_when_converted_should_return_it_unchanged() {
        let payload = Payload::Json(simd_json::json!({"id": 1}));

        let Payload::Json(document) = payload.into_json_document() else {
            panic!("a JSON payload stays a JSON payload");
        };

        assert_eq!(document, simd_json::json!({"id": 1}));
    }

    #[test]
    fn given_a_payload_that_is_not_json_or_proto_when_converted_should_return_it_unchanged() {
        for payload in [
            Payload::Text(r#"{"id": 1}"#.to_owned()),
            Payload::Raw(br#"{"id": 1}"#.to_vec()),
            Payload::FlatBuffer(vec![1, 2, 3]),
            Payload::Avro(vec![1, 2, 3]),
        ] {
            let expected_schema = payload.schema();
            let expected_bytes = payload
                .clone()
                .try_into_vec()
                .expect("the payload should serialise");

            let converted = payload.into_json_document();

            assert_eq!(converted.schema(), expected_schema);
            assert_eq!(
                converted
                    .try_into_vec()
                    .expect("the payload should serialise"),
                expected_bytes,
                "the bytes must survive as well as the variant"
            );
        }
    }

    #[test]
    fn given_every_payload_variant_when_schema_is_read_should_name_that_variant() {
        for (payload, expected) in all_payloads() {
            assert_eq!(
                payload.schema(),
                expected,
                "wrong schema for {payload}, expected {expected}"
            );
        }
    }

    #[test]
    fn given_a_payload_when_round_tripped_through_its_own_schema_should_keep_the_variant_and_the_bytes()
     {
        // The JSON rows are small objects, arrays and scalars, so their
        // serialised bytes are stable. A row with many keys would need a value
        // comparison instead, because simd_json objects do not keep key order
        // past their small-map threshold.
        for (payload, schema) in all_payloads() {
            let bytes = payload
                .try_to_bytes()
                .unwrap_or_else(|error| panic!("failed to serialize {schema} payload: {error}"));
            let rebuilt = Payload::try_from_schema(schema, bytes.clone())
                .unwrap_or_else(|error| panic!("failed to rebuild {schema} payload: {error}"));

            assert_eq!(
                rebuilt.schema(),
                schema,
                "round trip through {schema} produced {rebuilt}"
            );
            assert_eq!(
                rebuilt
                    .try_to_bytes()
                    .unwrap_or_else(|error| panic!("failed to serialize {rebuilt}: {error}")),
                bytes,
                "round trip through {schema} changed the payload bytes"
            );
        }
    }

    #[test]
    fn given_proto_text_when_rebuilt_from_a_variant_tag_should_return_the_proto_payload() {
        let payload = Payload::Proto(r#"{"id":1}"#.to_owned());
        let bytes = payload.try_into_vec().expect("failed to serialize");
        let rebuilt = Payload::try_from_schema(Schema::Proto, bytes).expect("failed to rebuild");

        let Payload::Proto(text) = rebuilt else {
            panic!("expected a proto payload, got {rebuilt}");
        };
        assert_eq!(text, r#"{"id":1}"#);
    }

    #[test]
    fn given_non_utf8_bytes_when_rebuilt_as_proto_from_a_variant_tag_should_fail() {
        let error = Payload::try_from_schema(Schema::Proto, vec![0xff, 0xfe])
            .expect_err("non UTF-8 bytes cannot be a proto text payload");

        assert_eq!(error, Error::InvalidProtobufPayload);
    }

    #[test]
    fn given_protobuf_wire_bytes_when_rebuilt_from_a_wire_tag_should_stay_an_any_document() {
        // The source path keeps its own inverse: a plugin tagging
        // `Schema::Proto` really does send protobuf, so those bytes are read as
        // a `prost_types::Any` rather than as text.
        let any = prost_types::Any {
            type_url: "type.googleapis.com/test.Event".to_owned(),
            value: vec![1, 2, 3],
        };
        let rebuilt = Schema::Proto
            .try_into_payload(any.encode_to_vec())
            .expect("failed to rebuild");

        assert_eq!(rebuilt.schema(), Schema::Json);
    }

    #[test]
    fn given_bytes_that_are_not_an_any_when_rebuilt_from_a_wire_tag_should_fall_back_to_raw() {
        // The other half of the source arm. A plugin can tag `Schema::Proto`
        // and send something that is not an `Any`, and those bytes still have
        // to reach the sink rather than being dropped.
        let rebuilt = Schema::Proto
            .try_into_payload(b"not protobuf wire bytes".to_vec())
            .expect("failed to rebuild");

        assert_eq!(rebuilt.schema(), Schema::Raw);
    }
}
