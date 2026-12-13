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

//! JSON parsing for connectors.
//!
//! `simd_json::to_owned_value` and `simd_json::to_borrowed_value` keep every copy of a key that
//! repeats in an object of up to 32 keys, and only the last value in a larger object. Readers
//! then disagree: `get` returns the first copy, `serde_json` and most backends take the last, and
//! Elasticsearch rejects the document. `to_owned_value` parses with simd-json and then keeps the
//! last value of each repeated key.

use simd_json::{OwnedValue, owned};

/// Parse `json` in place. A key that repeats in an object keeps its last value, at the position
/// of that value.
///
/// # Errors
/// Returns a parse error if the input is not valid JSON.
pub fn to_owned_value(json: &mut [u8]) -> simd_json::Result<OwnedValue> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the pass below removes repeated keys"
    )]
    let mut value = simd_json::to_owned_value(json)?;
    keep_last_owned(&mut value);
    Ok(value)
}

// The serde path of simd-json keeps the last value too, but it recurses through several calls
// per nesting level. For 1024 nested objects, the deepest that simd-json accepts, a debug build
// needed more than 2 MiB of stack on that path and less than 1 MiB on the native one, in every
// run on aarch64 macOS, and a tokio worker thread has 2 MiB. This pass walks the value with a
// list on the heap, so its stack use does not grow with depth. This test guards it:
// `given_json_at_the_simd_json_depth_limit_should_parse_within_a_tokio_worker_stack`.
//
// The list holds one iterator for each open array or object, so it grows with depth and not with
// width. A container goes on the list only when it holds a nested array or object, so a document
// without nested arrays or objects never allocates the list.
fn keep_last_owned(root: &mut OwnedValue) {
    let mut open = Vec::new();
    let mut value = root;
    loop {
        let mut children = match value {
            OwnedValue::Array(items) => Children::Items(items.iter_mut()),
            OwnedValue::Object(fields) => {
                keep_last_fields(fields);
                Children::Fields(fields.values_mut())
            }
            OwnedValue::Static(_) | OwnedValue::String(_) => return,
        };
        value = match children.next_container() {
            Some(child) => {
                open.push(children);
                child
            }
            None => loop {
                let Some(parent) = open.last_mut() else {
                    return;
                };
                if let Some(child) = parent.next_container() {
                    break child;
                }
                let _: Option<_> = open.pop();
            },
        };
    }
}

/// The values of an open array or object. `F` is the iterator of halfbrown, the map of
/// simd-json's object, which simd-json does not export.
enum Children<'v, F> {
    Items(std::slice::IterMut<'v, OwnedValue>),
    Fields(F),
}

impl<'v, F: Iterator<Item = &'v mut OwnedValue>> Children<'v, F> {
    fn next_container(&mut self) -> Option<&'v mut OwnedValue> {
        match self {
            Children::Items(items) => items.find(|item| is_container(item)),
            Children::Fields(fields) => fields.find(|field| is_container(field)),
        }
    }
}

const fn is_container(value: &OwnedValue) -> bool {
    matches!(value, OwnedValue::Array(_) | OwnedValue::Object(_))
}

/// Keeps the last value of each repeated key, at the position of that value. A field mapping that
/// renames two keys to one name then keeps the value that comes last in the input. The last value
/// is also what simd-json keeps in an object of more than 32 keys.
fn keep_last_fields(fields: &mut owned::Object) {
    // Only an object on the vec backend can hold a repeated key, because simd-json inserts into a
    // hash-backed one with a check.
    if fields.len() < 2 || !fields.is_vec() || !repeats_a_key(fields.keys().map(String::as_str)) {
        return;
    }
    let mut entries: Vec<(String, OwnedValue)> = std::mem::take(fields).into_iter().collect();
    let mut unique = Vec::with_capacity(entries.len());
    while let Some((key, field)) = entries.pop() {
        if unique
            .iter()
            .all(|(kept, _): &(String, OwnedValue)| *kept != key)
        {
            unique.push((key, field));
        }
    }
    *fields = unique.into_iter().rev().collect();
}

/// How many keys `repeats_a_key` sorts on the stack. A vec-backed object holds at most 32, the
/// size of halfbrown's `HashMap`, which simd-json's object is. The size only affects speed.
const SORTED_KEYS: usize = 32;

/// Whether a key repeats. More keys than the buffer holds count as a repeat, so the object is
/// rebuilt, which leaves it unchanged when no key repeats.
fn repeats_a_key<'k>(keys: impl Iterator<Item = &'k str>) -> bool {
    let mut sorted = [""; SORTED_KEYS];
    let mut len = 0;
    for key in keys {
        let Some(slot) = sorted.get_mut(len) else {
            return true;
        };
        *slot = key;
        len += 1;
    }
    let sorted = &mut sorted[..len];
    // Keys of different lengths compare as integers, so mixed keys rarely compare their bytes.
    sorted.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
    sorted.windows(2).any(|pair| pair[0] == pair[1])
}

#[cfg(test)]
mod tests {
    use super::*;
    use simd_json::prelude::*;
    use std::fmt::Write as _;

    /// `env` twice, with `others` distinct keys between the two copies.
    fn repeated_env(others: usize) -> Vec<u8> {
        let mut fields = String::new();
        for i in 0..others {
            write!(fields, r#""k{i}":{i},"#).unwrap();
        }
        format!(r#"{{"env":"staging",{fields}"env":"prod"}}"#).into_bytes()
    }

    #[test]
    fn given_repeated_key_should_keep_the_last_value_at_any_object_size() {
        // 30 and 31 give 32 and 33 entries, either side of the size where simd-json switches to a
        // hash map, which keeps the last value by itself.
        for others in [1, 30, 31, 40] {
            let owned = to_owned_value(&mut repeated_env(others)).expect("valid JSON");

            assert_eq!(
                owned.as_object().map(simd_json::owned::Object::len),
                Some(others + 1),
                "{others}"
            );
            assert_eq!(owned.get_str("env"), Some("prod"), "{others}");
        }
    }

    fn keys(count: usize) -> Vec<String> {
        (0..count).map(|i| format!("key_{i:02}")).collect()
    }

    #[test]
    fn given_keys_within_the_sort_buffer_should_report_only_a_real_repeat() {
        let mut keys = keys(SORTED_KEYS);
        assert!(!repeats_a_key(keys.iter().map(String::as_str)));

        keys[SORTED_KEYS - 1] = keys[0].clone();
        assert!(repeats_a_key(keys.iter().map(String::as_str)));

        // Fewer keys leave slots of the buffer unused, and those must not count as empty keys.
        assert!(!repeats_a_key(["", "a", "ab", "b"].into_iter()));
        assert!(!repeats_a_key(std::iter::empty()));
        assert!(repeats_a_key(["", "a", ""].into_iter()));
    }

    // No parsed object reaches this case: a vec-backed object holds at most 32 keys.
    #[test]
    fn given_more_keys_than_the_sort_buffer_should_report_a_possible_repeat() {
        let mut keys = keys(SORTED_KEYS + 1);
        assert!(repeats_a_key(keys.iter().map(String::as_str)));

        keys[SORTED_KEYS] = keys[0].clone();
        assert!(repeats_a_key(keys.iter().map(String::as_str)));
    }

    #[test]
    fn given_repeated_key_should_keep_the_last_value_at_its_position() {
        for (json, expected) in [
            (
                r#"{"env":"staging","msg":"login","env":"prod"}"#,
                r#"{"msg":"login","env":"prod"}"#,
            ),
            (
                r#"{"a":1,"b":2,"a":3,"c":4,"a":5}"#,
                r#"{"b":2,"c":4,"a":5}"#,
            ),
            (
                r#"{"outer":{"k":1,"k":2},"list":[{"k":3,"k":4}]}"#,
                r#"{"outer":{"k":2},"list":[{"k":4}]}"#,
            ),
            (
                r#"{"a":{"x":1,"x":2},"b":1,"a":{"y":1,"y":2}}"#,
                r#"{"b":1,"a":{"y":2}}"#,
            ),
            // Siblings after a nested branch, so the walk returns to each open container.
            (
                r#"{"a":[{"k":1,"k":2},[{"k":3,"k":4}],5,{"k":6,"k":7}],"b":{"k":8,"k":9}}"#,
                r#"{"a":[{"k":2},[{"k":4}],5,{"k":7}],"b":{"k":9}}"#,
            ),
        ] {
            let value = to_owned_value(&mut json.as_bytes().to_vec()).expect("valid JSON");

            assert_eq!(
                simd_json::to_string(&value).expect("serialize"),
                expected,
                "{json}"
            );
        }
    }

    // Debug output names the variant, so `I64(1)` and `U64(1)` do not compare equal, and an
    // object of up to 32 keys prints in insertion order.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "compares the result with the parse that this module replaces"
    )]
    fn given_json_without_repeated_keys_should_parse_like_simd_json() {
        let documents = [
            r#"{"int":1,"neg":-2,"u64":18446744073709551615,"i64":-9223372036854775808}"#,
            r#"{"float":0.1,"exp":1.5e300,"true":true,"false":false,"null":null}"#,
            r#"{"text":"tab\tquote\"slash\\é\u00e9\ud83d\ude00","esc\"aped key":"",
                "empty":{},"none":[],"nested":[1,"two",{"three":[null,{"four":4}]}]}"#,
            r#""a string""#,
            "42",
            "-0.5",
            "[]",
            "null",
        ];
        for document in documents {
            let expected =
                simd_json::to_owned_value(&mut document.as_bytes().to_vec()).expect("valid JSON");
            let actual = to_owned_value(&mut document.as_bytes().to_vec()).expect("valid JSON");
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{document}");
        }
    }

    /// The runtime and the plugins parse on tokio worker threads, which have 2 MiB of stack.
    const WORKER_STACK_BYTES: usize = 2 * 1024 * 1024;

    // simd-json refuses more than 1024 levels, so this is the deepest message that gets parsed.
    #[test]
    fn given_json_at_the_simd_json_depth_limit_should_parse_within_a_tokio_worker_stack() {
        std::thread::Builder::new()
            .stack_size(WORKER_STACK_BYTES)
            .spawn(|| {
                let arrays = format!("{}{}", "[".repeat(1024), "]".repeat(1024));
                let objects = format!("{}null{}", r#"{"a":"#.repeat(1024), "}".repeat(1024));
                for document in [arrays, objects] {
                    let _: simd_json::OwnedValue =
                        to_owned_value(&mut document.into_bytes()).expect("valid JSON");
                }
            })
            .expect("spawn a thread with a worker stack")
            .join()
            .expect("the parse fits in a worker stack");
    }

    #[test]
    fn given_invalid_json_should_fail_like_simd_json() {
        for document in ["", "{", r#"{"a":}"#, "[1,]", "nul", r#"{"a":1}x"#] {
            assert!(
                to_owned_value(&mut document.as_bytes().to_vec()).is_err(),
                "{document}"
            );
        }
    }
}
