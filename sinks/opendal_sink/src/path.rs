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

use std::{borrow::Cow, path::Path};

use chrono::{DateTime, Utc};
use iggy_connector_sdk::Error;
use opendal::raw::normalize_path;

use crate::config::OutputFormat;

pub const MAX_SEGMENT_BYTES: usize = 255;

pub fn validate_prefix(prefix: &str) -> Result<(), Error> {
    validate_path(prefix, "path_prefix")
}

pub fn validate_template(template: &str) -> Result<(), Error> {
    validate_path(template, "path_template")?;
    let invalid_identity = || {
        Error::InvalidConfigValue(
            "path_template must contain {stream} and {topic} as complete, separate path segments"
                .to_string(),
        )
    };
    let mut has_stream_segment = false;
    let mut has_topic_segment = false;
    for segment in template.split('/') {
        match segment {
            "{stream}" => has_stream_segment = true,
            "{topic}" => has_topic_segment = true,
            _ if segment.contains("{stream}") || segment.contains("{topic}") => {
                return Err(invalid_identity());
            }
            _ => {}
        }
    }
    if !has_stream_segment || !has_topic_segment {
        return Err(invalid_identity());
    }
    Ok(())
}

pub fn validate_filesystem_paths(
    root: &Path,
    prefix: &str,
    template: &str,
    format: OutputFormat,
    name_max: usize,
    path_max: usize,
) -> Result<usize, Error> {
    // One byte keeps each identity segment separate during path normalization.
    // Expand all other variables at their widest.
    let mut context = PathContext::new("s", "t", u32::MAX, MAX_SEGMENT_BYTES);
    context.first_timestamp_micros = DateTime::<Utc>::MAX_UTC.timestamp_micros().unsigned_abs();
    let path = normalize_path(&object_path(prefix, template, &context, 0, 0, format, &[])?);
    if path.split('/').any(|segment| segment.len() > name_max) {
        return Err(Error::InvalidConfigValue(format!(
            "OpenDAL archive path component exceeds the filesystem limit of {name_max} bytes"
        )));
    }

    // The validated template contains both identities and can repeat either one.
    // PATH_MAX includes the terminating nul. Reserve space for a digest per name.
    let identities = template
        .split('/')
        .filter(|segment| matches!(*segment, "{stream}" | "{topic}"))
        .count();
    let fixed_bytes = root.join(path).as_os_str().len() - identities;
    let available = path_max.saturating_sub(fixed_bytes + 1) / identities;
    if available < 1 + 2 * blake3::OUT_LEN {
        return Err(Error::InvalidConfigValue(format!(
            "OpenDAL archive path cannot fit under the root within the filesystem limit of {path_max} bytes"
        )));
    }
    Ok(available.min(name_max).min(MAX_SEGMENT_BYTES))
}

pub struct PathContext<'a> {
    stream: Cow<'a, str>,
    topic: Cow<'a, str>,
    partition_id: u32,
    pub(crate) first_timestamp_micros: u64,
}

impl<'a> PathContext<'a> {
    pub(crate) fn new(stream: &'a str, topic: &'a str, partition_id: u32, limit: usize) -> Self {
        Self {
            stream: encode_path_segment(stream, limit),
            topic: encode_path_segment(topic, limit),
            partition_id,
            first_timestamp_micros: 0,
        }
    }
}

pub fn object_path(
    path_prefix: &str,
    path_template: &str,
    context: &PathContext<'_>,
    offset_start: u64,
    offset_end: u64,
    format: OutputFormat,
    bytes: &[u8],
) -> Result<String, Error> {
    let path_prefix = path_prefix.trim_matches('/');
    let separator = if path_prefix.is_empty() { "" } else { "/" };
    let rendered = render_template(path_template.trim_matches('/'), context)?;

    // A recreated topic can reuse the same partition and offsets.
    let digest = blake3::hash(bytes);
    Ok(format!(
        "{path_prefix}{separator}{rendered}/{:05}-{offset_start:020}-{offset_end:020}-{digest}.{}",
        context.partition_id,
        format.file_extension()
    ))
}

fn validate_path(path: &str, field: &str) -> Result<(), Error> {
    // Rooted paths and drive prefixes replace the configured root on Windows.
    let relative = path.trim_start_matches('/');
    if relative.starts_with('\\')
        || matches!(relative.as_bytes(), [drive, b':', ..] if drive.is_ascii_alphabetic())
    {
        return Err(Error::InvalidConfigValue(format!(
            "{field} must be a relative path"
        )));
    }

    // URL parsers also shorten paths containing mixed literal and escaped dots.
    for segment in path.split(['/', '\\']).map(str::trim) {
        if segment == ".."
            || segment.eq_ignore_ascii_case(".%2e")
            || segment.eq_ignore_ascii_case("%2e.")
            || segment.eq_ignore_ascii_case("%2e%2e")
        {
            return Err(Error::InvalidConfigValue(format!(
                "{field} must not contain parent directory segments"
            )));
        }
    }
    Ok(())
}

fn render_template(template: &str, context: &PathContext<'_>) -> Result<String, Error> {
    let first_message_time = timestamp_to_datetime(context.first_timestamp_micros)?;
    let utc_date = first_message_time.format("%Y-%m-%d").to_string();
    let utc_hour = first_message_time.format("%H").to_string();
    let timestamp_millis = (context.first_timestamp_micros / 1_000).to_string();

    Ok(template
        .replace("{stream}", &context.stream)
        .replace("{topic}", &context.topic)
        .replace("{partition}", &context.partition_id.to_string())
        .replace("{date}", &utc_date)
        .replace("{hour}", &utc_hour)
        .replace("{timestamp}", &timestamp_millis))
}

fn encode_path_segment(segment: &str, limit: usize) -> Cow<'_, str> {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";

    // Escape uppercase letters so case-insensitive volumes keep distinct names.
    let literal = |byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-');
    let escapes = segment.bytes().filter(|&byte| !literal(byte)).count();
    let encoded_len = segment.len() + 2 * escapes;
    if encoded_len > limit || matches!(segment, "." | "..") {
        // A literal '~' is always escaped. Even escaped dot segments can be
        // removed by URL normalization, so they use the same reserved form.
        let digest = blake3::hash(segment.as_bytes()).to_hex();
        let mut encoded = String::with_capacity(1 + digest.len());
        encoded.push('~');
        encoded.push_str(&digest);
        return Cow::Owned(encoded);
    }
    if escapes == 0 {
        return Cow::Borrowed(segment);
    }

    let mut encoded = String::with_capacity(encoded_len);
    for byte in segment.bytes() {
        if literal(byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
    Cow::Owned(encoded)
}

pub fn timestamp_to_datetime(micros: u64) -> Result<DateTime<Utc>, Error> {
    i64::try_from(micros)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_micros)
        .ok_or_else(|| {
            Error::InvalidRecordValue(format!(
                "Invalid message timestamp: {micros} micros is out of range"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_ambiguous_templates_when_validating_should_reject_them() {
        for template in [
            "{stream}{topic}",
            "{stream}-{topic}",
            "{date}/{stream}-{topic}/{hour}",
            "{stream}/{topic}-{partition}",
            "{stream}-{timestamp}/{topic}",
            "{stream}/{topic}/copy-{topic}",
            "{stream}/{topic}/{stream}{partition}",
            "{stream}/{date}",
            "{topic}/{date}",
        ] {
            assert!(matches!(
                validate_template(template),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_unsafe_paths_when_validating_should_reject_prefixes_and_templates() {
        for path in [
            "..",
            " ../archive",
            "archive/..",
            r"archive\..\daily",
            r"archive/..\daily",
            "archive/.%2e",
            r"archive\%2E.\daily",
            "archive/%2e%2E/daily",
            r"\archive",
            r"\\server\archive",
            "/C:/archive",
            "d:archive",
        ] {
            assert!(
                matches!(validate_prefix(path), Err(Error::InvalidConfigValue(_))),
                "{path}"
            );
            let template = format!("{path}/{{stream}}/{{topic}}");
            assert!(
                matches!(
                    validate_template(&template),
                    Err(Error::InvalidConfigValue(_))
                ),
                "{template}"
            );
        }
        for template in ["{stream}/../{topic}", "{stream}/{topic}/../archive"] {
            assert!(matches!(
                validate_template(template),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_filesystem_limit_when_validating_should_count_rendered_component_bytes() {
        let template = format!("{{stream}}/{{topic}}/{}{{hour}}", "é".repeat(99));
        let root = Path::new("/archive");
        assert_eq!(
            validate_filesystem_paths(root, "", &template, OutputFormat::JsonLines, 200, 4096)
                .expect("a 200-byte component should fit"),
            200
        );
        assert!(matches!(
            validate_filesystem_paths(root, "", &template, OutputFormat::JsonLines, 199, 4096),
            Err(Error::InvalidConfigValue(_))
        ));
        assert!(matches!(
            validate_filesystem_paths(
                root,
                &"a".repeat(201),
                "{stream}/{topic}",
                OutputFormat::Raw,
                200,
                4096
            ),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_short_name_limit_when_rendering_should_digest_only_oversized_identities() {
        let template = "{stream}/{topic}";
        let limit = validate_filesystem_paths(
            Path::new("/archive"),
            "",
            template,
            OutputFormat::Raw,
            143,
            4096,
        )
        .expect("archive filenames fit on this volume");
        let exact = "a".repeat(143);
        let oversized = "b".repeat(144);
        let context = PathContext::new(&exact, &oversized, 0, limit);
        assert_eq!(
            render_template(template, &context).expect("render template"),
            format!("{exact}/~{}", blake3::hash(oversized.as_bytes()))
        );
    }

    #[test]
    fn given_repeated_names_when_space_is_tight_should_reserve_each_digest_and_the_nul() {
        let root = Path::new("/archive");
        let template = "{stream}/{topic}/{stream}";
        let name = "a".repeat(150);
        let context = PathContext::new(&name, &name, u32::MAX, 65);
        let path = object_path(
            "prefix",
            template,
            &context,
            0,
            0,
            OutputFormat::Raw,
            b"abc",
        )
        .expect("archive path");
        let bytes = root.join(path).as_os_str().len();
        let limit =
            |max| validate_filesystem_paths(root, "prefix", template, OutputFormat::Raw, 255, max);
        assert_eq!(limit(bytes + 1).expect("exact fit"), 65);
        assert!(matches!(limit(bytes), Err(Error::InvalidConfigValue(_))));
    }

    #[test]
    fn given_outer_slashes_when_rendering_repeated_segments_should_keep_paths_relative() {
        const TEMPLATE: &str = "/{stream}/{topic}/{stream}/";
        validate_template(TEMPLATE).expect("complete segments may repeat");
        let context = PathContext::new("test_stream", "test_topic", 7, MAX_SEGMENT_BYTES);
        for (prefix, expected) in [("", ""), ("/archive..v1/", "archive..v1/")] {
            validate_prefix(prefix).expect("dots within a name are valid");
            let path = object_path(
                prefix,
                TEMPLATE,
                &context,
                42,
                84,
                OutputFormat::JsonLines,
                b"abc",
            )
            .expect("relative path should render");
            assert_eq!(
                path,
                format!(
                    "{expected}test_stream/test_topic/test_stream/\
                     00007-00000000000000000042-00000000000000000084-{}.jsonl",
                    blake3::hash(b"abc")
                )
            );
        }
    }

    #[test]
    fn given_separate_segments_when_rendering_should_keep_stream_topic_pairs_distinct() {
        const TEMPLATE: &str = "{stream}/{topic}";
        validate_template(TEMPLATE).expect("separate stream and topic segments should be valid");
        let cases = [
            ("ab", "c", "archive/ab/c"),
            ("a", "bc", "archive/a/bc"),
            ("a-b", "c", "archive/a-b/c"),
            ("a", "b-c", "archive/a/b-c"),
            ("a/b", "c", "archive/a%2Fb/c"),
            ("a%2Fb", "c", "archive/a%252%46b/c"),
            ("a", "b/c", "archive/a/b%2Fc"),
            ("a", "b%2Fc", "archive/a/b%252%46c"),
            ("Orders", "orders", "archive/%4Frders/orders"),
            ("orders", "Orders", "archive/orders/%4Frders"),
        ];
        for (stream_name, topic_name, expected_prefix) in cases {
            let path = object_path(
                "archive",
                TEMPLATE,
                &PathContext::new(stream_name, topic_name, 7, MAX_SEGMENT_BYTES),
                42,
                84,
                OutputFormat::JsonLines,
                b"abc",
            )
            .expect("a validated template should render distinct segments");
            assert_eq!(
                path,
                format!(
                    "{expected_prefix}/00007-00000000000000000042-00000000000000000084-{}.jsonl",
                    blake3::hash(b"abc")
                )
            );
        }
    }

    #[test]
    fn given_custom_template_when_building_path_should_render_and_sanitize_segments() {
        let mut context = PathContext::new("event stream", "orders/eu", 7, MAX_SEGMENT_BYTES);
        context.first_timestamp_micros = 1_710_597_600_000_000;

        let path = object_path(
            "archive",
            "{stream}/{topic}/{partition}/{date}/{hour}/{timestamp}",
            &context,
            42,
            84,
            OutputFormat::JsonLines,
            b"abc",
        )
        .expect("path should be rendered");

        assert_eq!(
            path,
            "archive/event%20stream/orders%2Feu/7/2024-03-16/14/1710597600000/\
             00007-00000000000000000042-00000000000000000084-\
             6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85.jsonl"
        );
    }

    #[test]
    fn given_distinct_path_segments_when_encoded_should_remain_distinct() {
        assert_eq!(encode_path_segment("a b", MAX_SEGMENT_BYTES), "a%20b");
        assert_eq!(encode_path_segment("a_b", MAX_SEGMENT_BYTES), "a_b");
    }

    #[test]
    fn given_traversal_segment_when_encoded_should_not_form_parent_path() {
        let current = encode_path_segment(".", MAX_SEGMENT_BYTES);
        let parent = encode_path_segment("..", MAX_SEGMENT_BYTES);
        assert!(current.starts_with('~'));
        assert!(parent.starts_with('~'));
        assert_ne!(current, parent);
        assert_eq!(
            encode_path_segment("../orders", MAX_SEGMENT_BYTES),
            "%2E%2E%2Forders"
        );
    }

    #[test]
    fn given_long_names_when_encoding_should_hash_only_oversized_segments() {
        let limit = "A".repeat(85);
        assert_eq!(
            encode_path_segment(&limit, MAX_SEGMENT_BYTES),
            "%41".repeat(85)
        );

        for name in [format!("{limit}a"), "é".repeat(86)] {
            let encoded = encode_path_segment(&name, MAX_SEGMENT_BYTES);
            assert_eq!(encoded.len(), 65);
            assert!(encoded.starts_with('~'));
            assert_ne!(encoded, encode_path_segment(&encoded, MAX_SEGMENT_BYTES));
            assert!(!encoded.eq_ignore_ascii_case(&encode_path_segment(
                &format!("{name}a"),
                MAX_SEGMENT_BYTES
            )));
        }
    }

    #[test]
    fn given_out_of_range_timestamp_when_building_path_should_return_error() {
        let mut context = PathContext::new("events", "orders", 7, MAX_SEGMENT_BYTES);
        context.first_timestamp_micros = u64::MAX;

        let error = object_path(
            "",
            "{stream}/{topic}/{date}/{hour}",
            &context,
            42,
            84,
            OutputFormat::JsonLines,
            b"abc",
        )
        .expect_err("timestamp should be rejected");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }
}
