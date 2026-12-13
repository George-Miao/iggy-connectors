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

mod add_fields;
/// Conversions between Avro and other payload formats.
pub mod avro_convert;
mod delete_fields;
mod filter_fields;
/// Conversions to and from `FlatBuffers`.
pub mod flatbuffer_convert;
/// Operations on JSON documents.
pub mod json;
/// Conversions to and from protobuf.
pub mod proto_convert;
mod unwrap_envelope;
mod update_fields;
use crate::{DecodedMessage, Error, TopicMetadata};
pub use add_fields::{AddFields, AddFieldsConfig, Field as AddField};
pub use avro_convert::{AvroConvert, AvroConvertConfig};
pub use delete_fields::{DeleteFields, DeleteFieldsConfig};
pub use filter_fields::{
    FilterFields, FilterFieldsConfig, FilterPattern, KeyPattern as FilterKeyPattern,
    ValuePattern as FilterValuePattern,
};
pub use flatbuffer_convert::{FlatBufferConvert, FlatBufferConvertConfig};
pub use proto_convert::{ProtoConvert, ProtoConvertConfig};
use serde::{Deserialize, Serialize};
use simd_json::OwnedValue;
use std::sync::Arc;
use strum_macros::{Display, IntoStaticStr};
pub use unwrap_envelope::{UnwrapEnvelope, UnwrapEnvelopeConfig};
pub use update_fields::{Field as UpdateField, UpdateCondition, UpdateFields, UpdateFieldsConfig};

/// The value of a field, either static or computed at runtime
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldValue {
    /// Use the same value for each message.
    Static(OwnedValue),
    /// Generate a fresh value for each message.
    Computed(ComputedValue),
}

/// Types of computed values that can be generated at runtime
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize, Display, IntoStaticStr)]
#[serde(rename_all = "snake_case")]
pub enum ComputedValue {
    /// Current time formatted as RFC 3339.
    #[strum(to_string = "date_time")]
    DateTime,
    /// Time since the Unix epoch in nanoseconds.
    #[strum(to_string = "timestamp_nanos")]
    TimestampNanos,
    /// Time since the Unix epoch in microseconds.
    #[strum(to_string = "timestamp_micros")]
    TimestampMicros,
    /// Time since the Unix epoch in milliseconds.
    #[strum(to_string = "timestamp_millis")]
    TimestampMillis,
    /// Time since the Unix epoch in seconds.
    #[strum(to_string = "timestamp_seconds")]
    TimestampSeconds,
    /// Random version 4 UUID.
    #[strum(to_string = "uuid_v4")]
    UuidV4,
    /// Time-ordered version 7 UUID.
    #[strum(to_string = "uuid_v7")]
    UuidV7,
}

/// One stage of a connector's message pipeline.
pub trait Transform: Send + Sync {
    /// Identify this transform's operation.
    fn r#type(&self) -> TransformType;
    /// Return the transformed message, or `None` to filter it out.
    ///
    /// # Errors
    /// Returns an error when the message cannot be transformed.
    fn transform(
        &self,
        metadata: &TopicMetadata,
        message: DecodedMessage,
    ) -> Result<Option<DecodedMessage>, Error>;
}

#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Hash, Serialize, Deserialize, Display, IntoStaticStr,
)]
/// Operation selected by a transform configuration.
#[serde(rename_all = "snake_case")]
pub enum TransformType {
    /// Insert fields into a document.
    AddFields,
    /// Remove selected fields.
    DeleteFields,
    /// Keep or remove fields by name and value.
    FilterFields,
    /// Apply conditional field updates.
    UpdateFields,
    /// Convert a protobuf payload.
    ProtoConvert,
    /// Convert a `FlatBuffers` payload.
    FlatBufferConvert,
    /// Convert an Avro payload.
    AvroConvert,
    /// Extract a nested document.
    UnwrapEnvelope,
}

/// Build the configured transform for the pipeline.
///
/// # Errors
/// Returns an error if the settings cannot be deserialized or validated.
pub fn from_config(
    transform: TransformType,
    raw: &serde_json::Value,
) -> Result<Arc<dyn Transform>, Error> {
    match transform {
        TransformType::AddFields => {
            let cfg: AddFieldsConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(AddFields::new(cfg)))
        }
        TransformType::DeleteFields => {
            let cfg: DeleteFieldsConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(DeleteFields::new(cfg)))
        }
        TransformType::FilterFields => {
            let cfg: FilterFieldsConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(FilterFields::new(cfg)?))
        }
        TransformType::UpdateFields => {
            let cfg: UpdateFieldsConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(UpdateFields::new(cfg)))
        }
        TransformType::ProtoConvert => {
            let cfg: proto_convert::ProtoConvertConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(proto_convert::ProtoConvert::new(cfg)))
        }
        TransformType::FlatBufferConvert => {
            let cfg: FlatBufferConvertConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(FlatBufferConvert::new(cfg)?))
        }
        TransformType::AvroConvert => {
            let cfg: AvroConvertConfig =
                serde_json::from_value(raw.clone()).map_err(|_| Error::InvalidConfig)?;
            Ok(Arc::new(AvroConvert::new(cfg)))
        }
        TransformType::UnwrapEnvelope => {
            let cfg: UnwrapEnvelopeConfig = serde_json::from_value(raw.clone())
                .map_err(|e| Error::InvalidConfigValue(format!("unwrap_envelope: {e}")))?;
            Ok(Arc::new(UnwrapEnvelope::new(cfg)?))
        }
    }
}
