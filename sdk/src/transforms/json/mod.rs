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

use iggy_common::IggyTimestamp;
use simd_json::OwnedValue;

use super::ComputedValue;

// JSON-specific implementations for transforms
/// Insert JSON fields.
pub mod add_fields;
/// Remove JSON fields.
pub mod delete_fields;
/// Evaluate filters against JSON fields.
pub mod filter_fields;
/// Extract an inner JSON document.
pub mod unwrap_envelope;
/// Update JSON fields conditionally.
pub mod update_fields;

/// Generate a value for the current message.
///
/// # Panics
/// Panics if nanoseconds since the Unix epoch exceed the signed 64-bit range.
#[must_use]
#[expect(
    clippy::expect_used,
    reason = "The SDK exposes signed JSON timestamps and the nanosecond range extends to 2262"
)]
pub fn compute_value(kind: &ComputedValue) -> OwnedValue {
    let now = IggyTimestamp::now();
    match kind {
        ComputedValue::DateTime => now.to_rfc3339_string().into(),
        ComputedValue::TimestampNanos => i64::try_from(now.as_nanos())
            .expect("Nanosecond timestamp overflow")
            .into(),
        ComputedValue::TimestampMicros => now.as_micros().cast_signed().into(),
        ComputedValue::TimestampMillis => now.as_millis().cast_signed().into(),
        ComputedValue::TimestampSeconds => now.to_secs().cast_signed().into(),
        ComputedValue::UuidV4 => uuid::Uuid::new_v4().to_string().into(),
        ComputedValue::UuidV7 => uuid::Uuid::now_v7().to_string().into(),
    }
}

#[cfg(test)]
pub(crate) mod test_utils;
