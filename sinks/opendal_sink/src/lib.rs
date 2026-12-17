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

//! Archives batches on filesystems and object stores through Apache `OpenDAL`.

use std::{
    fmt,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use async_trait::async_trait;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use opendal::{Buffer, ErrorKind, Operator, raw::get_parent};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::{
    config::{OpenDalSinkConfig, ValidatedConfig},
    filesystem::Filesystem,
    path::{MAX_SEGMENT_BYTES, PathContext, object_path},
};

mod config;
mod filesystem;
mod formatter;
mod path;

sink_connector!(OpenDalSink);

const CONNECTOR_NAME: &str = "OpenDAL sink";
const ABORT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct OpenDalSink {
    id: u32,
    config: OpenDalSinkConfig,
    running: Option<RunningSink>,
    messages_processed: AtomicU64,
    write_errors: AtomicU64,
}

#[derive(Debug)]
struct RunningSink {
    config: ValidatedConfig,
    operator: Operator,
    filesystem: Option<Filesystem>,
}

#[derive(Debug)]
enum WriteError {
    Deadline,
    Backend(opendal::Error),
}

impl fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deadline => formatter.write_str("write_timeout expired"),
            // Backend messages and context can contain credentials.
            Self::Backend(error) => error.kind().fmt(formatter),
        }
    }
}

impl OpenDalSink {
    const fn new(id: u32, config: OpenDalSinkConfig) -> Self {
        Self {
            id,
            config,
            running: None,
            messages_processed: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        }
    }

    fn log_batch(&self, topic: &TopicMetadata, batch: &MessagesMetadata, count: usize) {
        if self.config.verbose_logging.unwrap_or(false) {
            info!(
                "{CONNECTOR_NAME} connector ID: {} consuming {count} messages, stream: {}, topic: {}, \
                 partition_id: {}, current_offset: {}",
                self.id, topic.stream, topic.topic, batch.partition_id, batch.current_offset
            );
        }
    }
}

impl RunningSink {
    fn segment_limit(&self) -> usize {
        self.filesystem
            .as_ref()
            .map_or(MAX_SEGMENT_BYTES, |fs| fs.segment_limit)
    }

    async fn write_object(
        &self,
        id: u32,
        path: &str,
        buffer: Buffer,
        deadline: Instant,
    ) -> Result<(), WriteError> {
        let policy = self.config.retry_policy;
        for attempt in 1..=policy.max_attempts {
            match self.write_attempt(id, path, buffer.clone(), deadline).await {
                Err(WriteError::Backend(error))
                    if error.is_temporary() && attempt < policy.max_attempts =>
                {
                    warn!(
                        "{CONNECTOR_NAME} connector ID: {id} retrying object '{path}' after attempt {attempt}: {}",
                        error.kind()
                    );
                    timeout_at(deadline, sleep(policy.backoff(attempt)))
                        .await
                        .map_err(|_| WriteError::Deadline)?;
                }
                result => return result,
            }
        }
        unreachable!("validated retry policy permits at least one attempt")
    }

    async fn write_attempt(
        &self,
        id: u32,
        path: &str,
        buffer: Buffer,
        deadline: Instant,
    ) -> Result<(), WriteError> {
        let Some(filesystem) = &self.filesystem else {
            return self.write_buffer(id, path, buffer, deadline).await;
        };

        // OpenDAL's positional fs writer calls sync_all on the executor thread
        // and checks if_not_exists before an unconditional rename. Use its async
        // sequential writer on a fresh sibling, then publish the complete file.
        let staging = format!(
            "{}.iggy-stage-{}",
            get_parent(path).trim_start_matches('/'),
            Uuid::new_v4()
        );
        let result = async {
            self.write_buffer(id, &staging, buffer, deadline).await?;
            before_deadline(
                deadline,
                filesystem.publish(&staging, path, self.config.if_not_exists),
            )
            .await
        }
        .await;

        // A failed close can leave the stage in place after OpenDAL moved its temporary file.
        if result.is_err() || self.config.if_not_exists {
            self.delete_object(id, &staging).await;
        }
        result
    }

    async fn write_buffer(
        &self,
        id: u32,
        path: &str,
        buffer: Buffer,
        deadline: Instant,
    ) -> Result<(), WriteError> {
        let local = self.filesystem.is_some();
        let mut writer = before_deadline(
            deadline,
            self.operator
                .writer_with(path)
                .append(local)
                .if_not_exists(local || self.config.if_not_exists),
        )
        .await?;
        let result = before_deadline(deadline, async {
            writer.write(buffer).await?;
            let _: opendal::Metadata = writer.close().await?;
            Ok(())
        })
        .await;

        if result.is_err() {
            match timeout(ABORT_TIMEOUT, writer.abort()).await {
                Ok(Ok(())) => {}
                Ok(Err(abort_error)) => warn!(
                    "{CONNECTOR_NAME} connector ID: {id} could not abort object '{path}': {}",
                    abort_error.kind()
                ),
                Err(_) => {
                    warn!("{CONNECTOR_NAME} connector ID: {id} timed out aborting object '{path}'");
                }
            }
        }
        result
    }

    async fn check_access(&self, id: u32, path_prefix: &str) -> Result<(), Error> {
        let probe_name = format!(".iggy-write-probe-{}", Uuid::new_v4());
        let path = if path_prefix.is_empty() {
            probe_name
        } else {
            format!("{path_prefix}/{probe_name}")
        };
        let deadline = Instant::now() + self.config.write_timeout;
        let result = async {
            self.write_object(id, &path, Buffer::from("iggy"), deadline)
                .await
                .map_err(|error| {
                    Error::InitError(format!("OpenDAL write probe failed: {error}"))
                })?;
            if self.config.if_not_exists {
                match self
                    .write_object(id, &path, Buffer::from("iggy"), deadline)
                    .await
                {
                    Err(WriteError::Backend(error))
                        if matches!(
                            error.kind(),
                            ErrorKind::AlreadyExists | ErrorKind::ConditionNotMatch
                        ) => {}
                    Err(error) => {
                        return Err(Error::InitError(format!(
                            "OpenDAL conditional write probe failed: {error}"
                        )));
                    }
                    Ok(()) => {
                        return Err(Error::InitError(
                            "OpenDAL service replaced an existing conditional write probe"
                                .to_string(),
                        ));
                    }
                }
            }
            Ok(())
        }
        .await;
        self.delete_object(id, &path).await;
        result
    }

    async fn delete_object(&self, id: u32, path: &str) {
        if !self.operator.info().capability().delete {
            warn!("{CONNECTOR_NAME} connector ID: {id} cannot delete object '{path}'");
            return;
        }
        match timeout(ABORT_TIMEOUT, self.operator.delete(path)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(
                "{CONNECTOR_NAME} connector ID: {id} could not delete object '{path}': {}",
                error.kind()
            ),
            Err(_) => {
                warn!("{CONNECTOR_NAME} connector ID: {id} timed out deleting object '{path}'");
            }
        }
    }
}

#[async_trait]
impl Sink for OpenDalSink {
    async fn open(&mut self) -> Result<(), Error> {
        let sink = self.config.open().await?;
        sink.check_access(self.id, self.config.path_prefix())
            .await?;

        info!(
            "Opened {CONNECTOR_NAME} connector ID: {}, service: {}",
            self.id,
            sink.operator.info().scheme(),
        );
        self.running = Some(sink);
        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let Some(state) = &self.running else {
            return Err(Error::InitError(
                "OpenDAL sink is not initialized".to_string(),
            ));
        };
        if messages.is_empty() {
            return Ok(());
        }

        self.log_batch(topic_metadata, &messages_metadata, messages.len());
        let formatter = state.config.formatter;
        let path_prefix = self.config.path_prefix();
        let mut remaining = messages.into_iter();
        let mut last_error = None;
        let deadline = Instant::now() + state.config.write_timeout;
        let mut context = PathContext::new(
            &topic_metadata.stream,
            &topic_metadata.topic,
            messages_metadata.partition_id,
            state.segment_limit(),
        );
        while !remaining.as_slice().is_empty() {
            if Instant::now() >= deadline {
                let _: u64 = self
                    .write_errors
                    .fetch_add(remaining.len() as u64, Ordering::Relaxed);
                return Err(Error::CannotStoreData(format!(
                    "OpenDAL consume failed: {}",
                    WriteError::Deadline
                )));
            }
            let (data, count) = match formatter.format_chunk(
                remaining.as_mut_slice(),
                topic_metadata,
                &messages_metadata,
                state.config.max_file_size,
            ) {
                Ok(chunk) => chunk,
                Err(format_error) => {
                    let _: u64 = self.write_errors.fetch_add(1, Ordering::Relaxed);
                    error!(
                        "{CONNECTOR_NAME} connector ID: {} cannot format message at offset {}: {format_error}",
                        self.id,
                        remaining.as_slice()[0].offset
                    );
                    last_error = Some(format_error);
                    drop(remaining.next());
                    continue;
                }
            };
            let chunk = &remaining.as_slice()[..count];
            let offset_start = chunk[0].offset;
            let offset_end = chunk[count - 1].offset;
            context.first_timestamp_micros = chunk[0].timestamp;
            drop(remaining.nth(count - 1));
            let result = async {
                let path = object_path(
                    path_prefix,
                    &self.config.path_template,
                    &context,
                    offset_start,
                    offset_end,
                    formatter.output_format(),
                    &data,
                )?;
                state
                    .write_object(self.id, &path, Buffer::from(data), deadline)
                    .await
                    .map_err(|error| {
                        Error::CannotStoreData(format!(
                            "Failed to write OpenDAL object '{path}': {error}"
                        ))
                    })
            }
            .await;
            let message_count = count as u64;
            match result {
                Ok(()) => {
                    let _: u64 = self
                        .messages_processed
                        .fetch_add(message_count, Ordering::Relaxed);
                    debug!(
                        "{CONNECTOR_NAME} connector ID: {} uploaded one object with {} messages",
                        self.id, message_count
                    );
                }
                Err(write_error) => {
                    let _: u64 = self
                        .write_errors
                        .fetch_add(message_count, Ordering::Relaxed);
                    error!(
                        "{CONNECTOR_NAME} connector ID: {} failed to upload {} messages: {write_error}",
                        self.id, message_count
                    );
                    last_error = Some(write_error);
                }
            }
        }
        last_error.map_or(Ok(()), Err)
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.running = None;
        info!(
            "Closed {CONNECTOR_NAME} connector ID: {}, processed: {}, failed_messages: {}",
            self.id,
            self.messages_processed.load(Ordering::Relaxed),
            self.write_errors.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

async fn before_deadline<T>(
    deadline: Instant,
    operation: impl IntoFuture<Output = opendal::Result<T>>,
) -> Result<T, WriteError> {
    if Instant::now() >= deadline {
        return Err(WriteError::Deadline);
    }
    timeout_at(deadline, operation)
        .await
        .map_err(|_| WriteError::Deadline)?
        .map_err(WriteError::Backend)
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::MetadataExt;
    use std::{
        fs,
        future::pending,
        sync::{Arc, atomic::AtomicBool},
    };

    use iggy_connector_sdk::{Payload, Schema, Sink, json::to_owned_value};
    use opendal::{
        Capability, ErrorKind, Metadata, OperationContext,
        raw::{
            OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
            RpPresign, RpRename, RpStat, Service, ServiceInfo, oio,
        },
    };
    #[cfg(target_os = "linux")]
    use secrecy::SecretString;
    use tempfile::TempDir;

    use super::*;
    use crate::config::tests::test_config;

    pub fn test_message(offset: u64, payload: Payload) -> ConsumedMessage {
        ConsumedMessage {
            id: u128::from(offset),
            offset,
            checksum: 0,
            timestamp: 0,
            origin_timestamp: 0,
            headers: None,
            payload,
        }
    }

    fn archive_name(start: u64, end: u64, content: &[u8], extension: &str) -> String {
        format!(
            "00002-{start:020}-{end:020}-{}.{extension}",
            blake3::hash(content)
        )
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_atomic_directory_on_another_device_when_opening_should_reject_config() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("root should be created");
            let Ok(atomic_directory) = TempDir::new_in("/dev/shm") else {
                return;
            };
            if fs::metadata(root.path())
                .expect("root metadata should exist")
                .dev()
                == fs::metadata(atomic_directory.path())
                    .expect("atomic metadata should exist")
                    .dev()
            {
                return;
            }
            let mut config = test_config(&root.path().to_string_lossy());
            let _: Option<_> = config.options.insert(
                "atomic_write_dir".to_string(),
                SecretString::from(atomic_directory.path().to_string_lossy().into_owned()),
            );
            let error = OpenDalSink::new(1, config)
                .open()
                .await
                .expect_err("different devices cannot provide atomic rename");
            assert!(matches!(error, Error::InvalidConfigValue(_)));
            assert_eq!(
                fs::read_dir(atomic_directory.path())
                    .expect("atomic directory should exist")
                    .count(),
                0,
            );
        });
    }

    #[test]
    fn given_pending_abort_when_cleaning_up_should_preserve_write_error_and_drop_writer() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused runtime should start");
        runtime.block_on(async {
            let config = test_config("/tmp")
                .validate()
                .expect("write test configuration should be valid");
            let dropped = Arc::new(AtomicBool::new(false));
            let operator = Operator::from_parts(
                OperationContext::default(),
                Arc::new(StalledAbortService {
                    dropped: dropped.clone(),
                    fault: Fault::Denied,
                }),
            );
            let sink = RunningSink {
                config,
                operator,
                filesystem: None,
            };
            let started = Instant::now();

            let error = timeout(
                ABORT_TIMEOUT + Duration::from_secs(1),
                sink.write_attempt(
                    1,
                    "events/orders/object.bin",
                    Buffer::from("payload"),
                    Instant::now() + Duration::from_secs(1),
                ),
            )
            .await
            .expect("an abort that never completes should still be bounded")
            .expect_err("the original write should fail");

            assert!(matches!(error, WriteError::Backend(cause)
                if cause.kind() == ErrorKind::PermissionDenied && !cause.is_temporary()));
            assert!(started.elapsed() >= ABORT_TIMEOUT);
            assert!(started.elapsed() <= ABORT_TIMEOUT + Duration::from_millis(1));
            assert!(dropped.load(Ordering::Relaxed));

            let message = sink
                .check_access(1, "archive")
                .await
                .expect_err("denied probe")
                .to_string();
            assert!(message.contains("PermissionDenied"));
            assert!(!message.contains("test-signature"));
        });
    }

    #[test]
    fn given_split_batch_when_backend_stalls_should_bound_consume_and_count_the_tail() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("paused runtime should start");
        runtime.block_on(async {
            let mut settings = test_config("/tmp");
            settings.output_format = "raw".to_string();
            settings.max_file_size = Some("1B".to_string());
            settings.write_timeout = Some("100ms".to_string());
            let mut sink = OpenDalSink::new(1, settings);
            let config = sink
                .config
                .validate()
                .expect("configuration should be valid");
            let dropped = Arc::new(AtomicBool::new(false));
            let operator = Operator::from_parts(
                OperationContext::default(),
                Arc::new(StalledAbortService {
                    dropped: dropped.clone(),
                    fault: Fault::Stalled,
                }),
            );
            sink.running = Some(RunningSink {
                config,
                operator,
                filesystem: None,
            });
            let started = Instant::now();
            let error = timeout(
                ABORT_TIMEOUT + Duration::from_secs(1),
                sink.consume(
                    &TopicMetadata {
                        stream: "events".to_string(),
                        topic: "orders".to_string(),
                    },
                    MessagesMetadata {
                        partition_id: 2,
                        current_offset: 2,
                        schema: Schema::Raw,
                    },
                    vec![
                        test_message(0, Payload::Raw(vec![1])),
                        test_message(1, Payload::Raw(vec![2])),
                        test_message(2, Payload::Raw(vec![3])),
                    ],
                ),
            )
            .await
            .expect("one consume call must not use a timeout for each chunk")
            .expect_err("the write budget should expire");
            assert!(matches!(error, Error::CannotStoreData(_)));
            assert!(started.elapsed() <= ABORT_TIMEOUT + Duration::from_millis(101));
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 0);
            assert_eq!(sink.write_errors.load(Ordering::Relaxed), 3);
            assert!(dropped.load(Ordering::Relaxed));

            let running = sink.running.as_ref().expect("sink should be open");
            let probe = running
                .check_access(1, "")
                .await
                .expect_err("stalled probe");
            assert!(matches!(probe, Error::InitError(reason) if reason.contains("write_timeout")));
            let last = sink
                .consume(
                    &TopicMetadata {
                        stream: "events".to_owned(),
                        topic: "orders".to_owned(),
                    },
                    MessagesMetadata {
                        partition_id: 2,
                        current_offset: 3,
                        schema: Schema::Raw,
                    },
                    vec![test_message(3, Payload::Raw(vec![4]))],
                )
                .await
                .expect_err("stalled final object");
            assert!(
                matches!(last, Error::CannotStoreData(reason) if reason.contains("write_timeout"))
            );
            assert_eq!(sink.write_errors.load(Ordering::Relaxed), 4);
        });
    }

    #[test]
    fn given_unwritable_fs_service_when_consuming_should_return_storage_error() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let temp_dir = TempDir::new().expect("temp directory should be created");
            let root = temp_dir.path().to_path_buf();
            let config = test_config(&root.to_string_lossy());
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            fs::remove_dir_all(&root).expect("storage root should be removed");
            fs::write(&root, b"not a directory").expect("storage root should become a file");

            let topic_metadata = TopicMetadata {
                stream: "events".to_string(),
                topic: "orders".to_string(),
            };
            let messages_metadata = MessagesMetadata {
                partition_id: 2,
                current_offset: 4,
                schema: Schema::Raw,
            };
            let error = sink
                .consume(
                    &topic_metadata,
                    messages_metadata,
                    vec![
                        test_message(4, Payload::Raw(vec![1, 2, 3])),
                        test_message(5, Payload::Raw(vec![4, 5, 6])),
                    ],
                )
                .await
                .expect_err("unwritable storage should reject the message");

            assert!(matches!(error, Error::CannotStoreData(_)));
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 0);
            assert_eq!(sink.write_errors.load(Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn given_fs_service_when_consuming_batch_should_write_single_json_lines_object() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let temp_dir = TempDir::new().expect("temp directory should be created");
            let root = temp_dir.path().to_string_lossy();
            let mut config = test_config(&root);
            config.path_prefix = Some("/iggy/messages/".to_string());
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            assert!(
                temp_dir.path().join(".iggy-opendal-tmp").is_dir(),
                "filesystem writes should use the default atomic directory"
            );

            let topic_metadata = TopicMetadata {
                stream: "events".to_string(),
                topic: "orders".to_string(),
            };
            let messages_metadata = MessagesMetadata {
                partition_id: 2,
                current_offset: 5,
                schema: Schema::Json,
            };
            let mut first_json = br#"{"id":1}"#.to_vec();
            let first_payload =
                to_owned_value(&mut first_json).expect("JSON payload should be valid");
            let mut second_json = br#"{"id":2}"#.to_vec();
            let second_payload =
                to_owned_value(&mut second_json).expect("JSON payload should be valid");

            sink.consume(
                &topic_metadata,
                messages_metadata,
                vec![
                    test_message(4, Payload::Json(first_payload)),
                    test_message(5, Payload::Json(second_payload)),
                ],
            )
            .await
            .expect("batch should be written");
            sink.close().await.expect("sink should close");

            let expected = br#"{"payload":{"id":1}}
{"payload":{"id":2}}
"#;
            let path = temp_dir
                .path()
                .join("iggy/messages/events/orders/1970-01-01/00")
                .join(archive_name(4, 5, expected, "jsonl"));
            let stored = fs::read(path).expect("stored batch object should be readable");
            assert_eq!(stored, expected);
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn given_json_array_batch_when_consumed_should_write_single_object() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let temp_dir = TempDir::new().expect("temp directory should be created");
            let root = temp_dir.path().to_string_lossy();
            let mut config = test_config(&root);
            config.output_format = "json_array".to_string();
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            let topic_metadata = TopicMetadata {
                stream: "events".to_string(),
                topic: "orders".to_string(),
            };
            let mut messages = Vec::with_capacity(2);
            for (offset, id) in [(4, 1), (5, 2)] {
                let mut json = format!(r#"{{"id":{id}}}"#).into_bytes();
                let payload = to_owned_value(&mut json).expect("JSON payload should be valid");
                messages.push(test_message(offset, Payload::Json(payload)));
            }

            sink.consume(
                &topic_metadata,
                MessagesMetadata {
                    partition_id: 2,
                    current_offset: 4,
                    schema: Schema::Json,
                },
                messages,
            )
            .await
            .expect("batch should be uploaded");

            let expected = br#"[{"payload":{"id":1}},{"payload":{"id":2}}]"#;
            let path = temp_dir
                .path()
                .join("iggy/messages/events/orders/1970-01-01/00")
                .join(archive_name(4, 5, expected, "json"));
            let stored = fs::read(path).expect("stored batch object should be readable");
            assert_eq!(stored, expected);
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 2);
            sink.close().await.expect("sink should close");
        });
    }

    #[test]
    fn given_small_object_limit_when_consuming_should_split_at_message_offsets() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("root should be created");
            let mut config = test_config(&root.path().to_string_lossy());
            config.max_file_size = Some("3B".to_string());
            config.output_format = "raw".to_string();
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            sink.consume(
                &TopicMetadata {
                    stream: "events".to_string(),
                    topic: "orders".to_string(),
                },
                MessagesMetadata {
                    partition_id: 2,
                    current_offset: 20,
                    schema: Schema::Raw,
                },
                vec![
                    test_message(4, Payload::Raw(vec![1, 2])),
                    test_message(9, Payload::Raw(vec![3])),
                    test_message(20, Payload::Raw(vec![4, 5])),
                ],
            )
            .await
            .expect("chunks should be written");
            let directory = root
                .path()
                .join("iggy/messages/events/orders/1970-01-01/00");
            assert_eq!(
                fs::read(directory.join(archive_name(4, 9, &[1, 2, 3], "bin")))
                    .expect("first chunk should exist"),
                [1, 2, 3],
            );
            assert_eq!(
                fs::read(directory.join(archive_name(20, 20, &[4, 5], "bin")))
                    .expect("second chunk should exist"),
                [4, 5],
            );
            assert_eq!(
                fs::read_dir(directory)
                    .expect("object directory should exist")
                    .count(),
                2
            );
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 3);
            assert_eq!(sink.write_errors.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn given_oversized_message_when_consuming_should_store_it_alone_and_keep_other_messages() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("root should be created");
            let mut config = test_config(&root.path().to_string_lossy());
            config.max_file_size = Some("2B".to_string());
            config.output_format = "raw".to_string();
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            sink.consume(
                &TopicMetadata {
                    stream: "events".to_string(),
                    topic: "orders".to_string(),
                },
                MessagesMetadata {
                    partition_id: 2,
                    current_offset: 20,
                    schema: Schema::Raw,
                },
                vec![
                    test_message(4, Payload::Raw(vec![1])),
                    test_message(9, Payload::Raw(vec![2, 3, 4])),
                    test_message(20, Payload::Raw(vec![5])),
                ],
            )
            .await
            .expect("valid large messages should be stored");
            let directory = root
                .path()
                .join("iggy/messages/events/orders/1970-01-01/00");
            assert_eq!(
                fs::read(directory.join(archive_name(4, 4, &[1], "bin")))
                    .expect("first valid message should exist"),
                [1],
            );
            assert_eq!(
                fs::read(directory.join(archive_name(9, 9, &[2, 3, 4], "bin")))
                    .expect("large message should exist"),
                [2, 3, 4],
            );
            assert_eq!(
                fs::read(directory.join(archive_name(20, 20, &[5], "bin")))
                    .expect("last valid message should exist"),
                [5],
            );
            assert_eq!(sink.messages_processed.load(Ordering::Relaxed), 3);
            assert_eq!(sink.write_errors.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn given_recreated_topic_when_offsets_repeat_should_preserve_both_archives() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("test directory");
            let mut config = test_config(&root.path().to_string_lossy());
            config.output_format = "raw".to_owned();
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            let topic = TopicMetadata {
                stream: "events".to_string(),
                topic: "orders".to_string(),
            };
            for payload in ["first", "second", "first"] {
                sink.consume(
                    &topic,
                    MessagesMetadata {
                        partition_id: 0,
                        current_offset: 0,
                        schema: Schema::Raw,
                    },
                    vec![test_message(0, Payload::Raw(payload.as_bytes().to_vec()))],
                )
                .await
                .expect("archive should be written");
            }
            let directory = root
                .path()
                .join("iggy/messages/events/orders/1970-01-01/00");
            let mut contents: Vec<_> = fs::read_dir(directory)
                .expect("archive directory")
                .map(|entry| fs::read_to_string(entry.expect("entry").path()).expect("archive"))
                .collect();
            contents.sort_unstable();
            assert_eq!(contents, ["first", "second"]);
        });
    }

    #[test]
    fn given_failed_atomic_rename_when_consuming_should_remove_temporary_file() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("root should be created");
            let mut config = test_config(&root.path().to_string_lossy());
            config.output_format = "raw".to_owned();
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("sink should open");
            let directory = root
                .path()
                .join("iggy/messages/events/orders/1970-01-01/00");
            let target = directory.join(archive_name(4, 4, &[1, 2], "bin"));
            fs::create_dir_all(&target).expect("target should be blocked by a directory");
            let error = sink
                .consume(
                    &TopicMetadata {
                        stream: "events".to_string(),
                        topic: "orders".to_string(),
                    },
                    MessagesMetadata {
                        partition_id: 2,
                        current_offset: 4,
                        schema: Schema::Raw,
                    },
                    vec![test_message(4, Payload::Raw(vec![1, 2]))],
                )
                .await
                .expect_err("rename onto a directory should fail");
            assert!(matches!(error, Error::CannotStoreData(_)));
            assert!(target.is_dir());
            for entry in fs::read_dir(directory).expect("destination directory") {
                let name = entry.expect("directory entry").file_name();
                assert!(
                    !name.to_string_lossy().starts_with(".iggy-stage-"),
                    "leaked {name:?}"
                );
            }
            assert_eq!(
                fs::read_dir(root.path().join(".iggy-opendal-tmp"))
                    .expect("atomic directory should exist")
                    .count(),
                0,
            );
        });
    }

    #[test]
    fn given_competing_staged_files_when_publishing_should_keep_the_first_complete_archive() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("test directory");
            let mut config = test_config(&root.path().to_string_lossy());
            config.if_not_exists = Some(true);
            let mut sink = OpenDalSink::new(1, config);
            sink.open().await.expect("conditional write probe");
            let state = sink.running.as_ref().expect("running sink");
            fs::write(root.path().join("first"), b"first").expect("stage first");
            fs::write(root.path().join("second"), b"second").expect("stage second");
            let filesystem = state.filesystem.as_ref().expect("filesystem operator");
            let (first, second) = tokio::join!(
                filesystem.publish("first", "archive", true),
                filesystem.publish("second", "archive", true)
            );
            let (winner, rejected) = match (first, second) {
                (Ok(()), Err(error)) => ("first", error),
                (Err(error), Ok(())) => ("second", error),
                outcomes => panic!("expected one successful publication: {outcomes:?}"),
            };
            assert_eq!(rejected.kind(), ErrorKind::AlreadyExists);
            assert_eq!(
                fs::read_to_string(root.path().join("archive")).expect("archive"),
                winner
            );
            assert!(matches!(
                before_deadline(Instant::now(), filesystem.publish("first", "late", true)).await,
                Err(WriteError::Deadline)
            ));
            assert!(!root.path().join("late").exists());
        });
    }

    #[test]
    fn given_existing_object_when_replacement_is_disabled_should_keep_original_data() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("root should be created");
            let mut config = test_config(&root.path().to_string_lossy());
            config.output_format = "raw".to_string();
            config.if_not_exists = Some(true);
            let mut sink = OpenDalSink::new(1, config);
            sink.open()
                .await
                .expect("conditional write probe should succeed");
            let topic = TopicMetadata {
                stream: "events".to_string(),
                topic: "orders".to_string(),
            };
            for should_succeed in [true, false] {
                let result = sink
                    .consume(
                        &topic,
                        MessagesMetadata {
                            partition_id: 2,
                            current_offset: 4,
                            schema: Schema::Raw,
                        },
                        vec![test_message(4, Payload::Raw(vec![1, 2]))],
                    )
                    .await;
                if should_succeed {
                    result.expect("first write should succeed");
                } else {
                    assert!(matches!(result, Err(Error::CannotStoreData(_))));
                }
            }
            assert_eq!(
                fs::read(
                    root.path()
                        .join("iggy/messages/events/orders/1970-01-01/00")
                        .join(archive_name(4, 4, &[1, 2], "bin"))
                )
                .expect("original object should remain"),
                [1, 2],
            );
        });
    }

    #[test]
    fn given_close_failure_after_stage_rename_when_aborting_should_remove_the_private_file() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let root = TempDir::new().expect("test directory");
            let mut sink = test_config(&root.path().to_string_lossy()).open().await.expect("fs operator");
            let service = StalledAbortService {
                dropped: Arc::new(AtomicBool::new(false)),
                fault: Fault::AfterClose(sink.operator.clone()),
            };
            sink.operator = Operator::from_parts(OperationContext::default(), Arc::new(service));
            let result = sink.write_object(
                1, "archive", Buffer::from("payload"), Instant::now() + Duration::from_secs(5)
            ).await;
            assert!(matches!(result, Err(WriteError::Backend(error)) if error.kind() == ErrorKind::PermissionDenied));
            let entries: Vec<_> = fs::read_dir(root.path())
                .expect("archive directory")
                .map(|entry| entry.expect("directory entry").file_name())
                .collect();
            assert_eq!(entries, [".iggy-opendal-tmp"]);
        });
    }

    #[derive(Debug)]
    enum Fault {
        Denied,
        Stalled,
        AfterClose(Operator),
    }

    #[derive(Debug)]
    struct StalledAbortService {
        dropped: Arc<AtomicBool>,
        fault: Fault,
    }

    impl Service for StalledAbortService {
        type Reader = ();
        type Writer = StalledAbortWriter;
        type Lister = ();
        type Deleter = oio::Deleter;
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("stalled-abort-test")
        }

        fn capability(&self) -> Capability {
            if let Fault::AfterClose(operator) = &self.fault {
                return operator.info().capability();
            }
            Capability {
                write: true,
                write_can_multi: true,
                ..Default::default()
            }
        }

        fn write(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<Self::Writer> {
            let inner = match &self.fault {
                Fault::AfterClose(operator) => Some(operator.service().write(ctx, path, args)?),
                Fault::Denied | Fault::Stalled => None,
            };
            Ok(StalledAbortWriter {
                dropped: self.dropped.clone(),
                pending_write: matches!(self.fault, Fault::Stalled),
                inner,
            })
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> opendal::Result<RpCreateDir> {
            ().create_dir(ctx, path, args).await
        }

        async fn stat(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpStat,
        ) -> opendal::Result<RpStat> {
            ().stat(ctx, path, args).await
        }

        fn read(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpRead,
        ) -> opendal::Result<Self::Reader> {
            ().read(ctx, path, args)
        }

        fn delete(&self, ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
            if let Fault::AfterClose(operator) = &self.fault {
                return operator.service().delete(ctx);
            }
            Ok(Box::new(()))
        }

        fn list(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpList,
        ) -> opendal::Result<Self::Lister> {
            ().list(ctx, path, args)
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> opendal::Result<Self::Copier> {
            ().copy(ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> opendal::Result<RpRename> {
            ().rename(ctx, from, to, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> opendal::Result<RpPresign> {
            ().presign(ctx, path, args).await
        }
    }

    struct StalledAbortWriter {
        dropped: Arc<AtomicBool>,
        pending_write: bool,
        inner: Option<oio::Writer>,
    }

    impl oio::Write for StalledAbortWriter {
        async fn write(&mut self, buffer: Buffer) -> opendal::Result<()> {
            if let Some(inner) = &mut self.inner {
                return inner.write(buffer).await;
            }
            if self.pending_write {
                return pending().await;
            }
            Err(
                opendal::Error::new(ErrorKind::PermissionDenied, "backend write denied")
                    .with_context("url", "https://account.invalid/?sig=test-signature"),
            )
        }

        async fn close(&mut self) -> opendal::Result<Metadata> {
            if let Some(inner) = &mut self.inner {
                let _: Metadata = inner.close().await?;
                return Err(opendal::Error::new(
                    ErrorKind::PermissionDenied,
                    "metadata denied",
                ));
            }
            oio::Write::close(&mut ()).await
        }

        async fn abort(&mut self) -> opendal::Result<()> {
            if let Some(inner) = &mut self.inner {
                return inner.abort().await;
            }
            pending().await
        }
    }

    impl Drop for StalledAbortWriter {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Relaxed);
        }
    }
}
