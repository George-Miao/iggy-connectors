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

use std::io::{self, Write};

use base64::{display::Base64Display, engine::general_purpose::STANDARD};
use chrono::{DateTime, SubsecRound, Utc};
use iggy_connector_sdk::{
    ConsumedMessage, Error, JsonHeaders, MessagesMetadata, Payload, TopicMetadata,
};
use serde::{Serialize, Serializer};

use crate::{config::OutputFormat, path::timestamp_to_datetime};

#[derive(Debug, Clone, Copy)]
pub struct Formatter {
    output_format: OutputFormat,
    include_metadata: bool,
    include_headers: bool,
}

impl Formatter {
    pub(crate) const fn new(
        output_format: OutputFormat,
        include_metadata: bool,
        include_headers: bool,
    ) -> Self {
        Self {
            output_format,
            include_metadata,
            include_headers,
        }
    }

    pub(crate) const fn output_format(self) -> OutputFormat {
        self.output_format
    }

    /// Returns the serialized object bytes and the number of input messages consumed.
    /// Raw output may take ownership of the first payload, leaving the suffix intact.
    /// `max_bytes` is a rotation target; one complete record may exceed it.
    pub(crate) fn format_chunk(
        self,
        messages: &mut [ConsumedMessage],
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        max_bytes: usize,
    ) -> Result<(Vec<u8>, usize), Error> {
        let capacity = self.chunk_capacity(messages, topic_metadata, max_bytes);
        let Some((first, rest)) = messages.split_first_mut() else {
            return Ok((Vec::new(), 0));
        };

        // Only the first record can exceed the rotation target.
        let array = self.output_format == OutputFormat::JsonArray;
        let bytes = if self.output_format == OutputFormat::Raw
            && !matches!(first.payload, Payload::Json(_))
        {
            let payload = std::mem::replace(&mut first.payload, Payload::Raw(Vec::new()));
            let mut bytes = payload.try_into_vec()?;
            bytes.reserve_exact(capacity.saturating_sub(bytes.len()));
            bytes
        } else {
            let mut bytes = Vec::with_capacity(capacity);
            if array {
                bytes.push(b'[');
            }
            self.write_message(&mut bytes, first, topic_metadata, messages_metadata, 0)
                .map_err(|error| {
                    Error::CannotStoreData(format!(
                        "Failed to serialize message at offset {}: {error}",
                        first.offset
                    ))
                })?;
            bytes
        };

        let limit = if array {
            max_bytes.saturating_sub(1)
        } else {
            max_bytes
        };
        let mut output = BoundedWriter { bytes, limit };
        let mut consumed = 1;
        for message in rest {
            let checkpoint = output.bytes.len();
            if checkpoint >= limit {
                break;
            }
            // A subsequent JSON record needs a comma or a newline. Leave variable
            // metadata and headers to the bounded writer, not the capacity estimate.
            if self.output_format != OutputFormat::Raw
                && let Payload::Raw(binary) | Payload::FlatBuffer(binary) | Payload::Avro(binary) =
                    &message.payload
                && base64::encoded_len(binary.len(), true).is_none_or(|len| {
                    len.saturating_add(br#"{"payload":""}"#.len() + 1) > limit - checkpoint
                })
            {
                break;
            }
            if self
                .write_message(
                    &mut output,
                    message,
                    topic_metadata,
                    messages_metadata,
                    consumed,
                )
                .is_err()
            {
                output.bytes.truncate(checkpoint);
                break;
            }
            consumed += 1;
        }

        if array {
            output.bytes.push(b']');
        }
        Ok((output.bytes, consumed))
    }

    fn write_message(
        self,
        output: &mut impl Write,
        message: &ConsumedMessage,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        index: usize,
    ) -> serde_json::Result<()> {
        match self.output_format {
            OutputFormat::Raw => return write_raw_payload(output, &message.payload),
            OutputFormat::JsonArray if index > 0 => {
                output.write_all(b",").map_err(serde_json::Error::io)?;
            }
            OutputFormat::JsonArray | OutputFormat::JsonLines => {}
        }

        let json_message = JsonMessage {
            offset: self.include_metadata.then_some(message.offset),
            timestamp: self.include_metadata.then(|| {
                timestamp_to_datetime(message.timestamp)
                    .unwrap_or(DateTime::UNIX_EPOCH)
                    .trunc_subsecs(0)
            }),
            stream: self
                .include_metadata
                .then_some(topic_metadata.stream.as_str()),
            topic: self
                .include_metadata
                .then_some(topic_metadata.topic.as_str()),
            partition_id: self
                .include_metadata
                .then_some(messages_metadata.partition_id),
            headers: message
                .headers
                .as_ref()
                .filter(|headers| self.include_headers && !headers.is_empty())
                .map(JsonHeaders),
            payload: JsonPayload(&message.payload),
        };

        serde_json::to_writer(&mut *output, &json_message)?;
        if self.output_format == OutputFormat::JsonLines {
            output.write_all(b"\n").map_err(serde_json::Error::io)?;
        }
        Ok(())
    }

    fn chunk_capacity(
        self,
        messages: &[ConsumedMessage],
        topic_metadata: &TopicMetadata,
        max_bytes: usize,
    ) -> usize {
        // An estimate can miss an entire JSON document or headers. Bound lookahead
        // so rotating after each record cannot rescan the whole remaining batch.
        const CAPACITY_SAMPLE: usize = 64;

        let raw = self.output_format == OutputFormat::Raw;
        let metadata_size = if raw {
            0
        } else if self.include_metadata {
            topic_metadata
                .stream
                .len()
                .saturating_add(topic_metadata.topic.len())
                .saturating_add(128)
        } else {
            16
        };

        let mut capacity = if raw { 0usize } else { 2 };
        for (index, message) in messages.iter().take(CAPACITY_SAMPLE).enumerate() {
            let payload_size = match &message.payload {
                Payload::Json(_) if raw => break,
                Payload::Json(_) => 0,
                Payload::Text(text) | Payload::Proto(text) => text.len(),
                Payload::Raw(bytes) | Payload::FlatBuffer(bytes) | Payload::Avro(bytes) => {
                    if raw {
                        bytes.len()
                    } else {
                        base64::encoded_len(bytes.len(), true).unwrap_or(usize::MAX)
                    }
                }
            };
            // Avoid reserving space for a payload likely to start the next object.
            if (raw || index > 0) && payload_size > max_bytes.saturating_sub(capacity) {
                break;
            }
            capacity = capacity
                .saturating_add(payload_size)
                .saturating_add(metadata_size);
            if capacity >= max_bytes {
                return max_bytes;
            }
        }
        capacity
    }
}

fn write_raw_payload(output: &mut impl Write, payload: &Payload) -> serde_json::Result<()> {
    let bytes = match payload {
        Payload::Json(value) => return serde_json::to_writer(output, value),
        Payload::Raw(bytes) | Payload::FlatBuffer(bytes) | Payload::Avro(bytes) => bytes.as_slice(),
        Payload::Text(text) | Payload::Proto(text) => text.as_bytes(),
    };
    output.write_all(bytes).map_err(serde_json::Error::io)
}

struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize)]
struct JsonMessage<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timestamp: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<JsonHeaders<'a>>,
    payload: JsonPayload<'a>,
}

struct JsonPayload<'a>(&'a Payload);

impl Serialize for JsonPayload<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self.0 {
            Payload::Json(value) => value.serialize(serializer),
            Payload::Text(text) => serializer.serialize_str(text),
            Payload::Proto(text) => match self.0.json_document() {
                Some(value) => value.serialize(serializer),
                None => serializer.serialize_str(text),
            },
            Payload::Raw(bytes) | Payload::FlatBuffer(bytes) | Payload::Avro(bytes) => {
                serializer.collect_str(&Base64Display::new(bytes, &STANDARD))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use base64::Engine;
    use iggy_common::{HeaderKey, HeaderKind, HeaderValue};
    use iggy_connector_sdk::{Schema, json::to_owned_value};
    use iggy_connector_testing::headers::{header_case_map, header_cases};
    use serde_json::{Value, json};

    use super::*;
    use crate::tests::test_message;

    const MAX_CHUNK_BYTES: usize = 4096;

    fn test_metadata() -> (TopicMetadata, MessagesMetadata) {
        (
            TopicMetadata {
                stream: "events".to_string(),
                topic: "orders".to_string(),
            },
            MessagesMetadata {
                partition_id: 3,
                current_offset: 9,
                schema: Schema::Json,
            },
        )
    }

    #[test]
    fn given_all_payload_variants_when_formatting_should_preserve_values() {
        let mut bytes = *br#"{"id":0,"id":1}"#;
        let document = to_owned_value(&mut bytes).expect("JSON payload should be valid");
        let mut messages = [
            test_message(0, Payload::Json(document)),
            test_message(1, Payload::Raw(br#"{"raw":true}"#.to_vec())),
            test_message(2, Payload::Raw(vec![0xFF])),
            test_message(3, Payload::Text("text".to_string())),
            test_message(4, Payload::Proto("proto".to_string())),
            test_message(5, Payload::FlatBuffer(vec![1, 2])),
            test_message(6, Payload::Avro(vec![3, 4])),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();

        let formatter = Formatter::new(OutputFormat::JsonArray, false, false);
        let (output, consumed) = formatter
            .format_chunk(
                &mut messages,
                &topic_metadata,
                &messages_metadata,
                MAX_CHUNK_BYTES,
            )
            .expect("payloads should serialize");

        assert_eq!(consumed, messages.len());
        assert_eq!(
            output,
            br#"[{"payload":{"id":1}},{"payload":"eyJyYXciOnRydWV9"},{"payload":"/w=="},{"payload":"text"},{"payload":"proto"},{"payload":"AQI="},{"payload":"AwQ="}]"#
        );

        let (raw, raw_count) = Formatter::new(OutputFormat::Raw, true, true)
            .format_chunk(
                &mut messages,
                &topic_metadata,
                &messages_metadata,
                MAX_CHUNK_BYTES,
            )
            .expect("raw output should concatenate payloads without framing");
        assert_eq!(raw_count, messages.len());
        assert_eq!(
            raw,
            b"{\"id\":1}{\"raw\":true}\xfftextproto\x01\x02\x03\x04"
        );
    }

    #[test]
    fn given_pretty_and_compact_raw_json_when_formatting_should_preserve_distinct_bytes() {
        let payloads = [
            b"{\n  \"value\": 1\n}\n".as_slice(),
            br#"{"value":1}"#.as_slice(),
        ];
        let mut messages = payloads
            .iter()
            .enumerate()
            .map(|(offset, payload)| test_message(offset as u64, Payload::Raw(payload.to_vec())))
            .collect::<Vec<_>>();
        let (topic_metadata, messages_metadata) = test_metadata();

        for output_format in [OutputFormat::JsonLines, OutputFormat::JsonArray] {
            let (output, consumed) = Formatter::new(output_format, false, false)
                .format_chunk(
                    &mut messages,
                    &topic_metadata,
                    &messages_metadata,
                    MAX_CHUNK_BYTES,
                )
                .expect("raw payloads should serialize");
            let records = match output_format {
                OutputFormat::JsonLines => std::str::from_utf8(&output)
                    .expect("JSON Lines should be UTF-8")
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).expect("valid JSON line"))
                    .collect::<Vec<_>>(),
                OutputFormat::JsonArray => serde_json::from_slice(&output).expect("valid array"),
                OutputFormat::Raw => unreachable!(),
            };

            assert_eq!(consumed, 2);
            assert_eq!(records.len(), 2);
            for (record, expected) in records.iter().zip(payloads) {
                let encoded = record["payload"]
                    .as_str()
                    .expect("raw payloads should be base64 strings");
                assert_eq!(STANDARD.decode(encoded).expect("valid base64"), expected);
            }
            assert_ne!(records[0]["payload"], records[1]["payload"]);
        }
    }

    #[test]
    fn given_proto_json_and_text_when_formatting_should_use_structured_json_or_text() {
        let mut messages = [
            test_message(
                0,
                Payload::Proto("{\n  \"value\": [true, null]\n}".to_string()),
            ),
            test_message(1, Payload::Proto("not JSON\ntext".to_string())),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();
        let cases = [
            (
                OutputFormat::JsonLines,
                b"{\"payload\":{\"value\":[true,null]}}\n{\"payload\":\"not JSON\\ntext\"}\n"
                    .as_slice(),
            ),
            (
                OutputFormat::JsonArray,
                br#"[{"payload":{"value":[true,null]}},{"payload":"not JSON\ntext"}]"#.as_slice(),
            ),
            (
                OutputFormat::Raw,
                b"{\n  \"value\": [true, null]\n}not JSON\ntext".as_slice(),
            ),
        ];

        for (output_format, expected) in cases {
            let (output, consumed) = Formatter::new(output_format, false, false)
                .format_chunk(
                    &mut messages,
                    &topic_metadata,
                    &messages_metadata,
                    MAX_CHUNK_BYTES,
                )
                .expect("Proto payloads should serialize");

            assert_eq!(consumed, 2);
            assert_eq!(output, expected);
        }
    }

    #[test]
    fn given_proto_json_when_rotating_raw_should_keep_delimiters_and_duplicate_keys() {
        let mut messages = [
            test_message(0, Payload::Proto("1\n".to_owned())),
            test_message(1, Payload::Proto("2\n".to_owned())),
            test_message(2, Payload::Proto("{\"x\":1,\"x\":2}\n".to_owned())),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();
        let formatter = Formatter::new(OutputFormat::Raw, false, false);

        let (first, consumed) = formatter
            .format_chunk(&mut messages, &topic_metadata, &messages_metadata, 4)
            .expect("two lines should fit");
        assert_eq!(consumed, 2);
        assert_eq!(first, b"1\n2\n");

        let (last, remaining) = formatter
            .format_chunk(
                &mut messages[consumed..],
                &topic_metadata,
                &messages_metadata,
                4,
            )
            .expect("the oversized line should remain intact");
        assert_eq!(remaining, 1);
        assert_eq!(last, b"{\"x\":1,\"x\":2}\n");
    }

    #[test]
    fn given_colliding_header_names_when_formatting_should_keep_each_typed_key() {
        let mut message = test_message(7, Payload::Text("text".to_owned()));
        message.headers = Some(header_case_map());
        let cases = header_cases();
        let (topic_metadata, messages_metadata) = test_metadata();

        for format in [OutputFormat::JsonLines, OutputFormat::JsonArray] {
            let (output, consumed) = Formatter::new(format, false, true)
                .format_chunk(
                    std::slice::from_mut(&mut message),
                    &topic_metadata,
                    &messages_metadata,
                    MAX_CHUNK_BYTES,
                )
                .expect("all header names should fit in one record");
            let document: Value = serde_json::from_slice(&output).expect("valid JSON");
            let record = match format {
                OutputFormat::JsonLines => &document,
                OutputFormat::JsonArray => &document[0],
                OutputFormat::Raw => unreachable!(),
            };
            let headers = record["headers"].as_object().expect("headers object");
            assert_eq!(consumed, 1);
            assert_eq!(record["payload"], "text");
            assert_eq!(headers.len(), cases.len());
            for case in &cases {
                assert_eq!(
                    headers[&case.expected_name],
                    json!({"data": case.label, "data_encoding": "utf8"}),
                    "{}",
                    case.label
                );
            }
        }
    }

    #[test]
    fn given_mixed_header_values_when_formatting_should_preserve_text_and_binary_data() {
        let mut message = test_message(7, Payload::Text("text".to_owned()));
        message.headers = Some(BTreeMap::from([
            (
                HeaderKey::try_from("quoted\"key").expect("string key"),
                HeaderValue::from(true),
            ),
            (
                HeaderKey::try_from("path\\key").expect("string key"),
                HeaderValue::from(7i32),
            ),
            (
                HeaderKey::try_from("unicode-\u{03BB}").expect("string key"),
                HeaderValue::try_from("value").expect("string value"),
            ),
            (HeaderKey::from(-2i8), HeaderValue::from(42i32)),
            (HeaderKey::from(true), HeaderValue::from(2.5f64)),
            (
                HeaderKey::from(7u32),
                HeaderValue::from_raw(HeaderKind::Raw, &[0, 0xff]).expect("raw value"),
            ),
            (
                HeaderKey::from(11u32),
                HeaderValue::from_raw(HeaderKind::String, &[0xff]).expect("non-UTF-8 value"),
            ),
        ]));
        let (topic_metadata, messages_metadata) = test_metadata();
        let (output, consumed) = Formatter::new(OutputFormat::JsonLines, false, true)
            .format_chunk(
                &mut [message],
                &topic_metadata,
                &messages_metadata,
                MAX_CHUNK_BYTES,
            )
            .expect("mixed headers should serialize");
        let record: Value = serde_json::from_slice(&output).expect("valid JSON line");
        assert_eq!(consumed, 1);
        assert_eq!(
            record["headers"],
            json!({
                "quoted\"key": {"data": "true", "data_encoding": "utf8"},
                "path\\key": {"data": "7", "data_encoding": "utf8"},
                "unicode-\u{03BB}": {"data": "value", "data_encoding": "utf8"},
                "~int8:-2": {"data": "42", "data_encoding": "utf8"},
                "~bool:true": {"data": "2.5", "data_encoding": "utf8"},
                "~uint32:7": {"data": "AP8=", "data_encoding": "base64"},
                "~uint32:11": {"data": "/w==", "data_encoding": "base64"},
            })
        );
    }

    #[test]
    fn given_empty_or_disabled_headers_when_formatting_should_omit_the_field() {
        let (topic_metadata, messages_metadata) = test_metadata();
        for (include_headers, headers) in [(true, BTreeMap::new()), (false, header_case_map())] {
            let mut message = test_message(7, Payload::Text("text".to_owned()));
            message.headers = Some(headers);
            let (output, consumed) =
                Formatter::new(OutputFormat::JsonArray, false, include_headers)
                    .format_chunk(
                        &mut [message],
                        &topic_metadata,
                        &messages_metadata,
                        MAX_CHUNK_BYTES,
                    )
                    .expect("message without headers should serialize");
            assert_eq!(consumed, 1);
            assert_eq!(output, br#"[{"payload":"text"}]"#);
        }
    }

    #[test]
    fn given_chunk_size_boundary_when_formatting_should_preserve_complete_messages() {
        let (topic_metadata, messages_metadata) = test_metadata();
        let cases = [
            (
                OutputFormat::JsonLines,
                b"{\"payload\":\"one\"}\n{\"payload\":\"two\"}\n".as_slice(),
                b"{\"payload\":\"three\"}\n".as_slice(),
            ),
            (
                OutputFormat::JsonArray,
                br#"[{"payload":"one"},{"payload":"two"}]"#.as_slice(),
                br#"[{"payload":"three"}]"#.as_slice(),
            ),
            (OutputFormat::Raw, b"onetwo".as_slice(), b"three".as_slice()),
        ];

        for (output_format, expected_first, expected_last) in cases {
            let formatter = Formatter::new(output_format, false, false);
            for max_bytes in [expected_first.len(), expected_first.len() + 1] {
                let mut messages = [
                    test_message(7, Payload::Text("one".to_string())),
                    test_message(8, Payload::Text("two".to_string())),
                    test_message(9, Payload::Text("three".to_string())),
                ];
                let (first, consumed) = formatter
                    .format_chunk(
                        &mut messages,
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("the first two messages should fit");
                let (last, remaining) = formatter
                    .format_chunk(
                        &mut messages[consumed..],
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("the final message should fit");

                assert_eq!(consumed, 2);
                assert_eq!(first, expected_first);
                assert_eq!(remaining, 1);
                assert_eq!(last, expected_last);
            }
        }
    }

    #[test]
    fn given_metadata_and_headers_when_formatting_should_include_them_in_rotation_target() {
        let mut message = test_message(7, Payload::Text("one".to_string()));
        message.timestamp = 1_001_999;
        message.headers = Some(BTreeMap::from([(
            HeaderKey::try_from("key").expect("string key"),
            HeaderValue::try_from("value").expect("string value"),
        )]));
        let mut second = test_message(8, Payload::Text("two".to_string()));
        second.timestamp = u64::MAX;
        second.headers.clone_from(&message.headers);
        let mut messages = [message, second];
        let expected = br#"[{"offset":7,"timestamp":"1970-01-01T00:00:01Z","stream":"events","topic":"orders","partition_id":3,"headers":{"key":{"data":"value","data_encoding":"utf8"}},"payload":"one"}]"#;
        let (topic_metadata, messages_metadata) = test_metadata();
        let formatter = Formatter::new(OutputFormat::JsonArray, true, true);

        // Two records share a comma in place of a closing and opening bracket.
        let just_under_two_records = 2 * expected.len() - 2;
        for max_bytes in [expected.len(), expected.len() - 1, just_under_two_records] {
            let (output, consumed) = formatter
                .format_chunk(
                    &mut messages,
                    &topic_metadata,
                    &messages_metadata,
                    max_bytes,
                )
                .expect("metadata and headers must stay with the complete record");

            assert_eq!(consumed, 1);
            assert_eq!(output, expected);

            let (last, remaining) = formatter
                .format_chunk(
                    &mut messages[consumed..],
                    &topic_metadata,
                    &messages_metadata,
                    max_bytes,
                )
                .expect("the second message should start a complete new array");
            let records: Value = serde_json::from_slice(&last).expect("valid JSON array");
            assert_eq!(remaining, 1);
            assert_eq!(records[0]["offset"], 8);
            assert_eq!(records[0]["timestamp"], "1970-01-01T00:00:00Z");
            assert_eq!(records[0]["headers"]["key"]["data"], "value");
            assert_eq!(records[0]["payload"], "two");
        }
    }

    #[test]
    fn given_large_rotation_target_when_formatting_small_records_should_keep_allocation_small() {
        let (topic_metadata, messages_metadata) = test_metadata();
        let mut messages = [
            test_message(7, Payload::Text("one".to_string())),
            test_message(8, Payload::Text("two".to_string())),
        ];
        let max_bytes = usize::try_from(5_000_u64 * 1024 * 1024).unwrap_or(usize::MAX);
        let cases = [
            (
                OutputFormat::JsonLines,
                b"{\"payload\":\"one\"}\n{\"payload\":\"two\"}\n".as_slice(),
            ),
            (
                OutputFormat::JsonArray,
                br#"[{"payload":"one"},{"payload":"two"}]"#.as_slice(),
            ),
            (OutputFormat::Raw, b"onetwo".as_slice()),
        ];

        for (output_format, expected) in cases {
            let (output, consumed) = Formatter::new(output_format, false, false)
                .format_chunk(
                    &mut messages,
                    &topic_metadata,
                    &messages_metadata,
                    max_bytes,
                )
                .expect("small records should fit a large rotation target");

            assert_eq!(consumed, 2);
            assert_eq!(output, expected);
            assert!(output.capacity() < 1024);
        }
    }

    #[test]
    fn given_raw_records_when_only_one_fits_should_reuse_its_buffer_and_keep_the_next() {
        let first = b"first".to_vec();
        let last = b"last".to_vec();
        let allocations = [first.as_ptr(), last.as_ptr()];
        let mut messages = [
            test_message(7, Payload::Raw(first)),
            test_message(8, Payload::Raw(last)),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();
        let formatter = Formatter::new(OutputFormat::Raw, false, false);

        for (index, expected) in [b"first".as_slice(), b"last"].into_iter().enumerate() {
            let (output, consumed) = formatter
                .format_chunk(
                    &mut messages[index..],
                    &topic_metadata,
                    &messages_metadata,
                    8,
                )
                .expect("each record should be written alone");
            assert_eq!(consumed, 1);
            assert_eq!(output, expected);
            assert_eq!(output.as_ptr(), allocations[index]);
        }
    }

    #[test]
    fn given_unknown_raw_size_when_rotating_should_not_reserve_for_the_next_record() {
        let mut bytes = *br#"{"x":1}"#;
        let document = to_owned_value(&mut bytes).expect("JSON payload should be valid");
        let mut messages = [
            test_message(7, Payload::Json(document)),
            test_message(8, Payload::Raw(vec![0; MAX_CHUNK_BYTES])),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();
        let (output, consumed) = Formatter::new(OutputFormat::Raw, false, false)
            .format_chunk(
                &mut messages,
                &topic_metadata,
                &messages_metadata,
                MAX_CHUNK_BYTES,
            )
            .expect("the document should be written alone");

        assert_eq!(consumed, 1);
        assert_eq!(output, br#"{"x":1}"#);
        assert!(output.capacity() < MAX_CHUNK_BYTES);
    }

    #[test]
    fn given_large_binary_record_when_rotating_should_store_it_alone_and_preserve_neighbors() {
        const LARGE_SIZE: usize = 1024 * 1024;

        let (topic_metadata, messages_metadata) = test_metadata();
        let cases = [
            (
                OutputFormat::JsonLines,
                b"{\"payload\":\"first\"}\n".as_slice(),
                b"{\"payload\":\"last\"}\n".as_slice(),
            ),
            (
                OutputFormat::JsonArray,
                br#"[{"payload":"first"}]"#.as_slice(),
                br#"[{"payload":"last"}]"#.as_slice(),
            ),
            (OutputFormat::Raw, b"first".as_slice(), b"last".as_slice()),
        ];

        for (output_format, expected_first, expected_last) in cases {
            let formatter = Formatter::new(output_format, false, false);
            for max_bytes in [1, 128] {
                let mut messages = [
                    test_message(7, Payload::Text("first".to_string())),
                    test_message(8, Payload::Raw(vec![0xFF; LARGE_SIZE])),
                    test_message(9, Payload::Text("last".to_string())),
                ];
                let (first, consumed) = formatter
                    .format_chunk(
                        &mut messages,
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("the valid prefix should survive rotation");
                assert_eq!(consumed, 1);
                assert_eq!(first, expected_first);

                let (large, large_count) = formatter
                    .format_chunk(
                        &mut messages[consumed..],
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("a large valid record must be stored alone");
                assert_eq!(large_count, 1);
                let payload = match output_format {
                    OutputFormat::Raw => large,
                    OutputFormat::JsonLines | OutputFormat::JsonArray => {
                        let document: Value = serde_json::from_slice(&large).expect("valid JSON");
                        let record = if output_format == OutputFormat::JsonArray {
                            assert_eq!(document.as_array().expect("array").len(), 1);
                            &document[0]
                        } else {
                            &document
                        };
                        let encoded = record["payload"].as_str().expect("base64 string");
                        STANDARD.decode(encoded).expect("valid base64")
                    }
                };
                assert_eq!(payload.len(), LARGE_SIZE);
                assert!(payload.iter().all(|&byte| byte == 0xFF));

                let (last, last_count) = formatter
                    .format_chunk(
                        &mut messages[consumed + large_count..],
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("records after a large record must remain intact");
                assert_eq!(last_count, 1);
                assert_eq!(last, expected_last);
            }
        }
    }

    #[test]
    fn given_binary_records_when_estimating_json_should_allow_for_padded_base64() {
        let mut messages = [
            test_message(7, Payload::Raw(vec![0; 48 * 1024])),
            test_message(8, Payload::FlatBuffer(vec![1; 1024])),
            test_message(9, Payload::Avro(vec![2; 1025])),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();

        for format in [OutputFormat::JsonLines, OutputFormat::JsonArray] {
            let formatter = Formatter::new(format, false, false);
            let capacity = formatter.chunk_capacity(&messages, &topic_metadata, usize::MAX);
            let (output, consumed) = formatter
                .format_chunk(
                    &mut messages,
                    &topic_metadata,
                    &messages_metadata,
                    usize::MAX,
                )
                .expect("all binary records should fit");

            assert_eq!(consumed, messages.len());
            assert!(capacity >= output.len());
        }
    }

    #[test]
    fn given_two_48_kib_records_when_rotating_at_128_kib_should_buffer_only_one_at_a_time() {
        const PAYLOAD_BYTES: usize = 48 * 1024;
        const MAX_BYTES: usize = 128 * 1024;

        let mut messages = [
            test_message(7, Payload::Raw(vec![0x55; PAYLOAD_BYTES])),
            test_message(8, Payload::Avro(vec![0xff; PAYLOAD_BYTES])),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();

        for format in [OutputFormat::JsonLines, OutputFormat::JsonArray] {
            let formatter = Formatter::new(format, true, false);
            for (index, expected) in [0x55, 0xff].into_iter().enumerate() {
                let (output, consumed) = formatter
                    .format_chunk(
                        &mut messages[index..],
                        &topic_metadata,
                        &messages_metadata,
                        MAX_BYTES,
                    )
                    .expect("each binary record should fit on its own");

                assert_eq!(consumed, 1);
                // Writing and rolling back the second Base64 string would grow
                // the first allocation to the rotation target or beyond.
                assert!(output.capacity() < MAX_BYTES);
                let document: Value = serde_json::from_slice(&output).expect("valid JSON");
                let record = if format == OutputFormat::JsonArray {
                    &document[0]
                } else {
                    &document
                };
                let encoded = record["payload"].as_str().expect("base64 string");
                let decoded = STANDARD.decode(encoded).expect("valid base64");
                assert_eq!(decoded.len(), PAYLOAD_BYTES);
                assert!(decoded.iter().all(|&byte| byte == expected));
            }
        }
    }

    #[test]
    fn given_base64_size_boundary_when_formatting_should_preserve_complete_payloads() {
        let mut messages = [
            test_message(7, Payload::Raw(vec![0, 1])),
            test_message(8, Payload::FlatBuffer(vec![2])),
        ];
        let (topic_metadata, messages_metadata) = test_metadata();
        let cases = [
            (
                OutputFormat::JsonLines,
                b"{\"payload\":\"AAE=\"}\n".as_slice(),
                b"{\"payload\":\"Ag==\"}\n".as_slice(),
                b"{\"payload\":\"AAE=\"}\n{\"payload\":\"Ag==\"}\n".as_slice(),
            ),
            (
                OutputFormat::JsonArray,
                br#"[{"payload":"AAE="}]"#.as_slice(),
                br#"[{"payload":"Ag=="}]"#.as_slice(),
                br#"[{"payload":"AAE="},{"payload":"Ag=="}]"#.as_slice(),
            ),
        ];

        for (output_format, expected_first, expected_last, expected_pair) in cases {
            let formatter = Formatter::new(output_format, false, false);
            for max_bytes in [expected_first.len(), expected_pair.len() - 1] {
                let (first, consumed) = formatter
                    .format_chunk(
                        &mut messages,
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("the first base64 payload should fit");
                let (last, remaining) = formatter
                    .format_chunk(
                        &mut messages[consumed..],
                        &topic_metadata,
                        &messages_metadata,
                        max_bytes,
                    )
                    .expect("the remaining base64 payload should fit");

                assert_eq!(consumed, 1);
                assert_eq!(first, expected_first);
                assert_eq!(remaining, 1);
                assert_eq!(last, expected_last);
            }

            let (pair, consumed) = formatter
                .format_chunk(
                    &mut messages,
                    &topic_metadata,
                    &messages_metadata,
                    expected_pair.len(),
                )
                .expect("both padded payloads should fit exactly");
            assert_eq!(consumed, 2);
            assert_eq!(pair, expected_pair);
        }
    }
}
