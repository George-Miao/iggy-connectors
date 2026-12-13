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

use crate::benchmark;
use crate::configs::connectors::{
    DeliveryGuarantee, InvalidMessages, SinkConfig, StreamConsumerConfig,
};
use crate::context::RuntimeContext;
use crate::log::LOG_CALLBACK;
use crate::metrics::{ConnectorType, Metrics, SinkLabels};
use crate::sink_delivery::{self, Delivery};
use crate::stream::IggyClients;
use crate::{
    FailedPlugin, PLUGIN_ID, RuntimeError, SinkApi, SinkConnector, SinkConnectorConsumer,
    SinkConnectorPlugin, SinkConnectorWrapper, close_plugin_instance, resolve_plugin_path,
    transform,
};
use bytes::Bytes;
use dlopen2::wrapper::Container;
use futures::{Stream, StreamExt};
use iggy::prelude::{
    Checkpoint, Client, CommitPolicy, HeaderKey, HeaderValue, IggyClient, IggyConsumer,
    IggyConsumerState, IggyDuration, IggyError, IggyMessage, NonZeroIggyDuration, PollOptions,
    PollingStrategy, ReadError, UserClient,
};
use iggy_connector_sdk::decoders::avro::{AvroConfig, AvroStreamDecoder};
use iggy_connector_sdk::{
    DecodedMessage, MessagesMetadata, RawMessage, RawMessages, Schema, StreamDecoder,
    TopicMetadata,
    sink::{ConsumeCallback, SinkCallStatus},
    transforms::Transform,
};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    pin::Pin,
    str::FromStr,
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_blocking};
use tracing::{debug, error, info, warn};

const DEFAULT_BATCH_LENGTH: u32 = 1000;

/// Initializes all enabled sink connectors.
///
/// Per-connector failures (path resolution, dlopen, plugin init, client
/// connect, consumer/decoder/transform setup) are captured against the offending
/// connector and do not abort the runtime. Connectors that fail before their
/// FFI container can be loaded are returned in the second tuple element so
/// they remain visible in health/status output.
///
/// Only system-level errors that prevent any connector from running are
/// propagated as `Err`.
#[expect(
    clippy::significant_drop_tightening,
    reason = "The entry owns the loaded library throughout plugin initialization"
)]
pub async fn init(
    sink_configs: HashMap<String, SinkConfig>,
    iggy_clients: &IggyClients,
) -> Result<(HashMap<String, SinkConnector>, Vec<FailedPlugin>), RuntimeError> {
    let mut sink_connectors: HashMap<String, SinkConnector> = HashMap::new();
    let mut failed_plugins: Vec<FailedPlugin> = Vec::new();

    for (key, config) in sink_configs {
        let name = config.name.clone();
        if !config.enabled {
            warn!("Sink: {name} is disabled ({key})");
            continue;
        }

        let plugin_id = PLUGIN_ID.fetch_add(1, Ordering::SeqCst);

        let path = match resolve_plugin_path(&config.path) {
            Ok(path) => path,
            Err(error) => {
                let message = format!("Failed to resolve plugin path: {error}");
                error!("Sink: {name} ({key}) - {message}");
                failed_plugins.push(FailedPlugin::new(
                    plugin_id,
                    &key,
                    &name,
                    &config.path,
                    config.plugin_config_format,
                    config.enabled,
                    message,
                ));
                continue;
            }
        };

        info!(
            "Initializing sink container with name: {name} ({key}), config version: {}, plugin: {path}",
            &config.version
        );

        let connector = match sink_connectors.entry(path.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                info!("Sink container for plugin: {path} is already loaded.");
                entry.into_mut()
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                #[expect(
                    unsafe_code,
                    reason = "The configured plugin must implement the SDK ABI and remains loaded while callbacks are in use"
                )]
                let container = match unsafe { Container::<SinkApi>::load(&path) } {
                    Ok(container) => container,
                    Err(error) => {
                        let message = format!("Failed to load sink container from {path}: {error}");
                        error!("Sink: {name} ({key}) - {message}");
                        failed_plugins.push(FailedPlugin::new(
                            plugin_id,
                            &key,
                            &name,
                            &config.path,
                            config.plugin_config_format,
                            config.enabled,
                            message,
                        ));
                        continue;
                    }
                };
                info!("Sink container for plugin: {path} loaded successfully.");

                entry.insert(SinkConnector {
                    container,
                    plugins: Vec::new(),
                })
            }
        };
        let plugin =
            initialize_plugin(connector, plugin_id, &key, &path, &config, iggy_clients).await;
        connector.plugins.push(plugin);
    }

    Ok((sink_connectors, failed_plugins))
}

async fn initialize_plugin(
    connector: &SinkConnector,
    plugin_id: u32,
    key: &str,
    path: &str,
    config: &SinkConfig,
    iggy_clients: &IggyClients,
) -> SinkConnectorPlugin {
    let name = &config.name;
    let version = get_plugin_version(&connector.container);
    let init_error = init_sink(
        &connector.container,
        &config.plugin_config.clone().unwrap_or_default(),
        config.delivery.guarantee,
        plugin_id,
    )
    .err()
    .map(|error| error.to_string());

    let mut plugin = SinkConnectorPlugin {
        id: plugin_id,
        key: key.to_owned(),
        name: config.name.clone(),
        path: path.to_owned(),
        version,
        config_format: config.plugin_config_format,
        consumers: vec![],
        client: None,
        error: init_error.clone(),
        verbose: config.verbose,
        benchmark: config.benchmark,
        delivery: None,
    };

    if let Some(error) = init_error {
        error!("Failed to initialize sink container with name: {name} ({key}). {error}");
        return plugin;
    }

    let enabled = sink_delivery::enable(&connector.container, plugin_id, key, &config.delivery);
    let setup = async {
        // A delivery refusal names its own cause, so it is not reported as a consumer failure.
        let delivery = enabled.map_err(|error| error.to_string())?;
        let consumers_failed =
            |error: RuntimeError| format!("Failed to set up sink consumers: {error}");
        let client = iggy_clients
            .connect_sink_client()
            .await
            .map_err(consumers_failed)?;
        match setup_sink_consumers(key, config, &client).await {
            Ok(consumers) => Ok((client, consumers, delivery)),
            Err(error) => {
                release_sink_client(client, plugin_id).await;
                Err(consumers_failed(error))
            }
        }
    };
    match setup.await {
        Ok((client, consumers, delivery)) => {
            plugin.client = Some(client);
            plugin.delivery = delivery;
            for (consumer, decoder, batch_size, transforms) in consumers {
                plugin.consumers.push(SinkConnectorConsumer {
                    batch_size,
                    consumer,
                    decoder,
                    transforms,
                });
            }
            info!(
                "Sink container with name: {name} ({key}) initialized successfully with ID: {plugin_id}."
            );
        }
        Err(message) => {
            error!("Sink: {name} ({key}) - {message}");

            let close = connector.container.iggy_sink_close;
            close_plugin_instance(&|id| close(id), ConnectorType::Sink, plugin_id, key);
            plugin.error = Some(message);
        }
    }
    plugin
}

pub fn consume(
    sinks: Vec<SinkConnectorWrapper>,
    context: &Arc<RuntimeContext>,
) -> Vec<(String, watch::Sender<()>, Vec<JoinHandle<()>>)> {
    let mut handles = Vec::new();
    for sink in sinks {
        for plugin in sink.plugins {
            // Only a sink whose setup failed has no client, and its error says why.
            let Some(client) = plugin.client else {
                error!(
                    "Failed to initialize sink connector with ID: {}: {}. Skipping...",
                    plugin.id,
                    plugin.error.as_deref().unwrap_or_default(),
                );
                continue;
            };
            info!("Starting consume for sink with ID: {}...", plugin.id);
            let consumers = plugin
                .consumers
                .into_iter()
                .map(|c| (c.consumer, c.decoder, c.batch_size, c.transforms))
                .collect();
            let (shutdown_tx, task_handles) = spawn_consume_tasks(
                plugin.id,
                &plugin.key,
                consumers,
                client,
                sink.callback,
                plugin.delivery,
                plugin.verbose,
                plugin.benchmark,
                &context.metrics,
                context,
            );
            handles.push((plugin.key, shutdown_tx, task_handles));
        }
    }
    handles
}

/// Every task holds a reference to the `client` of this start, and the task
/// that ends last logs it out and shuts it down. A consumer shutdown can still
/// store offsets after a stop stops waiting for its task, so the client must
/// outlive it.
#[expect(
    clippy::type_complexity,
    clippy::too_many_arguments,
    reason = "Startup and restart supply one client and the consumer settings for each stream"
)]
pub fn spawn_consume_tasks(
    plugin_id: u32,
    plugin_key: &str,
    consumers: Vec<(
        IggyConsumer,
        Arc<dyn StreamDecoder>,
        u32,
        Vec<Arc<dyn Transform>>,
    )>,
    client: Arc<IggyClient>,
    callback: ConsumeCallback,
    delivery: Option<Delivery>,
    verbose: bool,
    benchmark: bool,
    metrics: &Arc<Metrics>,
    context: &Arc<RuntimeContext>,
) -> (watch::Sender<()>, Vec<JoinHandle<()>>) {
    if benchmark {
        info!(
            "Benchmark mode enabled for sink connector with ID: {plugin_id}, key: {plugin_key}. \
             Per-batch events on target 'iggy_connectors::benchmark'."
        );
    }
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    if consumers.is_empty() {
        // Without a task, nothing else shuts the client down.
        drop(tokio::spawn(release_sink_client(client, plugin_id)));
        return (shutdown_tx, Vec::new());
    }
    // Each task gets its own reference and none stays here, so the task that
    // ends last finds the client unshared.
    let clients = vec![client; consumers.len()];
    let mut task_handles = Vec::new();
    let labels = Arc::new(SinkLabels::new(plugin_key));
    for ((mut consumer, decoder, batch_size, transforms), task_client) in
        consumers.into_iter().zip(clients)
    {
        let plugin_key = plugin_key.to_string();
        let metrics = metrics.clone();
        let shutdown_rx = shutdown_rx.clone();
        let context = context.clone();
        let labels = labels.clone();
        let topic_metadata = TopicMetadata {
            stream: consumer.stream().to_string(),
            topic: consumer.topic().to_string(),
        };
        let handle = tokio::spawn(async move {
            let mut messages = ConsumerMessages {
                consumer: &mut consumer,
                client: &task_client,
            };
            let result = async {
                let task = SinkTask {
                    plugin_id,
                    plugin_key: plugin_key.clone(),
                    consume: callback,
                    decoder,
                    batch_size: batch_size as usize,
                    transforms,
                    topic_meta: serialize_topic_metadata(plugin_id, &topic_metadata)?,
                    topic_metadata,
                    verbose,
                    benchmark,
                    metrics: metrics.clone(),
                    labels: labels.clone(),
                };
                match delivery {
                    Some(delivery) => {
                        sink_delivery::deliver_messages(&task, delivery, &mut messages, shutdown_rx)
                            .await
                    }
                    None => consume_messages(&task, &mut messages, shutdown_rx).await,
                }
            }
            .await;
            if let Err(error) = result {
                error!(
                    "Failed to consume messages for sink connector with ID: {plugin_id}: {error}"
                );
                metrics.inc_errors_with_labels(&labels.counter);
                context
                    .sinks
                    .set_error(&plugin_key, &error.to_string(), Some(&metrics))
                    .await;
            }
            // At most once, the polls also committed the batches the consumer
            // still holds, and only a shutdown moves the offsets back over them.
            // At least once, the polls store no offset.
            if let Err(error) = consumer.shutdown().await {
                error!(
                    "Failed to shut down the consumer of sink connector with ID: {plugin_id}: {error}"
                );
            }
            release_sink_client(task_client, plugin_id).await;
        });
        task_handles.push(handle);
    }
    (shutdown_tx, task_handles)
}

/// Logs the client of a sink start out and shuts it down when the caller holds
/// its last reference. Each holder calls it once it is done with the client. A
/// closed connection alone keeps its session, and with it the group members,
/// until the session times out.
pub async fn release_sink_client(client: Arc<IggyClient>, plugin_id: u32) {
    let Some(client) = Arc::into_inner(client) else {
        return;
    };
    if let Err(error) = client.logout_user().await {
        warn!("Failed to log out the Iggy client of sink connector with ID: {plugin_id}: {error}");
    }
    if let Err(error) = client.shutdown().await {
        error!(
            "Failed to shut down the Iggy client of sink connector with ID: {plugin_id}: {error}"
        );
    }
}

/// The reads of a sink task, and the calls that resume a partition that its reader stopped.
pub trait SinkMessages:
    Stream<Item = Result<iggy::prelude::ReceivedMessage, ReadError>> + Unpin + Send + Sync
{
    type Offsets: SinkOffsets;

    fn abandon_operation(
        &mut self,
        operation: u64,
    ) -> impl Future<Output = Result<(), IggyError>> + Send;

    fn seek(
        &mut self,
        partition_id: u32,
        start: PollingStrategy,
    ) -> impl Future<Output = Result<(), IggyError>> + Send;

    /// A handle that stores the offsets of checkpoints that the reads yielded, from a task of
    /// its own while the reads go on.
    fn offsets(&self) -> Self::Offsets;
}

/// Stores the offsets of checkpoints that the reads of a sink task yielded.
pub trait SinkOffsets: Clone + Sync + Send + 'static {
    fn store(&self, checkpoint: Checkpoint) -> impl Future<Output = Result<(), IggyError>> + Send;
}

impl SinkOffsets for IggyConsumerState {
    fn store(&self, checkpoint: Checkpoint) -> impl Future<Output = Result<(), IggyError>> + Send {
        self.commit(checkpoint)
    }
}

pub async fn consume_messages(
    task: &SinkTask,
    messages: &mut impl SinkMessages,
    mut shutdown_rx: watch::Receiver<()>,
) -> Result<(), RuntimeError> {
    let SinkTask {
        plugin_id,
        batch_size,
        ref topic_metadata,
        ref metrics,
        ref labels,
        ..
    } = *task;
    info!("Started consuming messages for sink connector with ID: {plugin_id}");
    let mut batch = Vec::with_capacity(batch_size);
    // The partition of the batch and its current offset at the last poll. The
    // plugin learns one partition per batch, so another partition flushes it.
    let mut buffered = None;
    let mut next = None;

    loop {
        let message = if let Some(message) = next.take() {
            Some(message)
        } else {
            let message = tokio::select! {
                _ = shutdown_rx.changed() => {
                    info!("Sink connector with ID: {plugin_id} received shutdown signal");
                    None
                }
                msg = messages.next() => msg,
            };
            match message {
                Some(Ok(message)) => Some(message),
                Some(Err(error)) => {
                    metrics.inc_errors_with_labels(&labels.counter);
                    handle_read_error(messages, error, plugin_id, topic_metadata).await;
                    continue;
                }
                None => None,
            }
        };

        // The poll committed the batch held here, so a stop still hands it to
        // the plugin instead of dropping it.
        let stopping = message.is_none();
        if let Some(message) = message {
            if buffered.is_some_and(|(partition_id, _)| partition_id != message.partition_id) {
                next = Some(message);
            } else {
                let message_offset = message.message.header.offset;
                buffered = Some((message.partition_id, message.current_offset));
                batch.push(message.message);
                if message.current_offset != message_offset && batch.len() < batch_size {
                    continue;
                }
            }
        }
        let Some((partition_id, current_offset)) = buffered.take() else {
            if stopping {
                break;
            }
            continue;
        };

        let _: SinkBatchTiming = task
            .send_batch(
                partition_id,
                current_offset,
                &mut batch,
                BatchPolicy::AtMostOnce,
            )
            .await?;
        if stopping {
            break;
        }
    }
    info!("Stopped consuming messages for sink connector with ID: {plugin_id}");
    Ok(())
}

/// What every batch of one consume task shares.
pub struct SinkTask {
    pub(crate) plugin_id: u32,
    pub(crate) plugin_key: String,
    pub(crate) consume: ConsumeCallback,
    pub(crate) decoder: Arc<dyn StreamDecoder>,
    pub(crate) batch_size: usize,
    pub(crate) transforms: Vec<Arc<dyn Transform>>,
    pub(crate) topic_metadata: TopicMetadata,
    /// `topic_metadata` as every plugin call of the task carries it, serialized once.
    pub(crate) topic_meta: Bytes,
    pub(crate) verbose: bool,
    pub(crate) benchmark: bool,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) labels: Arc<SinkLabels>,
}

pub fn serialize_topic_metadata(
    plugin_id: u32,
    topic_metadata: &TopicMetadata,
) -> Result<Bytes, RuntimeError> {
    postcard::to_allocvec(topic_metadata)
        .map(Bytes::from)
        .map_err(|error| {
            error!(
                "Failed to serialize topic metadata for sink connector with ID: {plugin_id}. {error}"
            );
            RuntimeError::FailedToSerializeTopicMetadata
        })
}

impl SinkTask {
    /// Hands one batch of a partition to the plugin and records its metrics and benchmark
    /// event.
    pub(crate) async fn send_batch(
        &self,
        partition_id: u32,
        current_offset: u64,
        messages: &mut Vec<IggyMessage>,
        policy: BatchPolicy,
    ) -> Result<SinkBatchTiming, RuntimeError> {
        let plugin_id = self.plugin_id;
        let messages_count = messages.len();
        self.metrics
            .inc_messages_consumed_with_labels(&self.labels.counter, messages_count as u64);
        if self.verbose {
            info!("Processing {messages_count} messages for sink connector with ID: {plugin_id}");
        } else {
            debug!("Processing {messages_count} messages for sink connector with ID: {plugin_id}");
        }
        let start = Instant::now();
        let result = self
            .process_messages(partition_id, current_offset, messages, policy)
            .await;
        let elapsed = start.elapsed();
        // Total always records; sub-stages only on success (no 0-sample skew).
        self.metrics
            .observe_stage_with_labels(&self.labels.stage_total, elapsed);

        let (processed_count, runs, decode_us, prepare_us, ffi_us) =
            result.as_ref().map_or((0, 0, 0, 0, 0), |timing| {
                let prepare_elapsed = elapsed
                    .saturating_sub(timing.ffi_elapsed)
                    .saturating_sub(timing.decode_elapsed);
                self.metrics
                    .observe_stage_with_labels(&self.labels.stage_decode, timing.decode_elapsed);
                self.metrics
                    .observe_stage_with_labels(&self.labels.stage_prepare, prepare_elapsed);
                self.metrics
                    .observe_stage_with_labels(&self.labels.stage_ffi, timing.ffi_elapsed);
                (
                    timing.processed_count,
                    timing.runs,
                    benchmark::as_micros(timing.decode_elapsed),
                    benchmark::as_micros(prepare_elapsed),
                    benchmark::as_micros(timing.ffi_elapsed),
                )
            });

        if self.benchmark {
            benchmark::emit_sink_event(
                &self.plugin_key,
                &self.topic_metadata.stream,
                &self.topic_metadata.topic,
                partition_id,
                current_offset,
                messages_count,
                processed_count,
                runs,
                decode_us,
                prepare_us,
                ffi_us,
                benchmark::as_micros(elapsed),
            );
        }

        let timing = result.inspect_err(|error| {
            error!(
                "Failed to process {messages_count} messages for sink connector with ID: {plugin_id}. {error}",
            );
        })?;

        self.metrics
            .inc_messages_processed_with_labels(&self.labels.counter, processed_count as u64);
        if self.verbose {
            info!(
                "Consumed {messages_count} messages in {elapsed:#?} for sink connector with ID: {plugin_id}"
            );
        } else {
            debug!(
                "Consumed {messages_count} messages in {elapsed:#?} for sink connector with ID: {plugin_id}"
            );
        }
        Ok(timing)
    }
}

/// The reader stops a partition after a read with an unknown outcome, a message that does not
/// decode, a new partition history, or refusals in a row that a quick retry does not change.
/// Each would wait for a restart, so the sink resumes the partition. After an unknown outcome it
/// resumes after the stored offset. The abandoned request can still store its offset later, so
/// the sink can skip the messages of that request. A seek to `Next` stores nothing, so it
/// resumes a refused partition while the refusal lasts. The seek starts a new cycle of the
/// reader, so a partition that stays refused costs six reads with a doubling wait per cycle,
/// about half a minute at the default interval, plus one warning and one error count here. The
/// sink starts at `Next`, so `Next` is where it reads on. The reader retries any other error by
/// itself.
///
/// The report of a lost range comes before the batch after that range, and a seek drops that
/// batch. A seek to the `skip` of the report stores the offset before the batch, so the sink
/// reads it again. That seek writes an offset, which fails for a partition that the reader
/// stopped for refusals or a new history. The sink then resumes it at `Next` and loses the batch.
async fn handle_read_error(
    messages: &mut impl SinkMessages,
    error: ReadError,
    plugin_id: u32,
    topic_metadata: &TopicMetadata,
) {
    let TopicMetadata { stream, topic } = topic_metadata;
    let (partition_id, start) = match stopped_read(messages, &error, plugin_id, topic_metadata)
        .await
    {
        Some(StoppedRead::Abandoned(partition_id) | StoppedRead::Refused(partition_id)) => {
            (partition_id, PollingStrategy::next())
        }
        Some(StoppedRead::Lost { partition_id, skip }) => {
            if let Some(skip) = skip {
                match messages.seek(partition_id, skip).await {
                    Ok(()) => return,
                    Err(seek_error) => warn!(
                        "Failed to read on after the lost offsets of partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic}: {seek_error}. It resumes after its stored offset."
                    ),
                }
            }
            (partition_id, PollingStrategy::next())
        }
        Some(StoppedRead::Undecodable { partition_id, skip }) => {
            warn!(
                "Skipping a message that does not decode in partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic}. {}",
                error.error
            );
            (partition_id, skip)
        }
        Some(StoppedRead::NewHistory(partition_id)) => {
            warn!(
                "Partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic} has a new history. It resumes after its stored offset. {}",
                error.error
            );
            (partition_id, PollingStrategy::next())
        }
        None => return,
    };
    if let Err(seek_error) = messages.seek(partition_id, start).await {
        error!(
            "Failed to resume partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic}: {seek_error}"
        );
    }
}

/// A partition that the reader stopped, as [`stopped_read`] found it.
pub enum StoppedRead {
    /// A read with an unknown outcome blocked the partition, and its operation was abandoned.
    Abandoned(u32),
    /// The reader could not read again the messages that a lost read committed, and `skip`
    /// reads on after them. The report does not say whether the reader stopped the partition.
    Lost {
        partition_id: u32,
        skip: Option<PollingStrategy>,
    },
    /// The reader stopped at a message that does not decode, and `skip` reads on after it.
    Undecodable {
        partition_id: u32,
        skip: PollingStrategy,
    },
    /// The partition has a new history, so messages after its stored offset may be gone.
    NewHistory(u32),
    /// The reader stopped the partition after refusals in a row.
    Refused(u32),
}

/// Finds the partition that a read error stopped, for either delivery guarantee. It abandons
/// the operation that blocks a partition and logs what needs no decision of the caller. `None`
/// is an error that the reader retries by itself.
pub async fn stopped_read(
    messages: &mut impl SinkMessages,
    error: &ReadError,
    plugin_id: u32,
    topic_metadata: &TopicMetadata,
) -> Option<StoppedRead> {
    let TopicMetadata { stream, topic } = topic_metadata;
    // This report also carries `FetchProgressUncertain`, but the reader already abandoned its
    // operation.
    if let (Some(partition_id), Some(lost)) = (error.partition_id, &error.lost) {
        warn!(
            "Partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic} lost offsets: {} to {}, which a lost read committed and the reader could not read again. {}",
            lost.start(),
            lost.end(),
            error.error
        );
        return Some(StoppedRead::Lost {
            partition_id,
            skip: error.skip,
        });
    }
    match (error.partition_id, &error.error, error.skip) {
        (
            Some(partition_id),
            IggyError::FetchProgressUncertain(operation)
            | IggyError::PartitionLaneBlocked(_, operation),
            _,
        ) => {
            warn!(
                "Abandoning operation: {operation} with an unknown outcome, which blocks partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic}. The partition resumes after its stored offset. {}",
                error.error
            );
            match messages.abandon_operation(*operation).await {
                // The reader reports a lost fetch for each of its partitions, and the first
                // abandon frees the operation for all of them.
                Ok(()) | Err(IggyError::OperationNotRetained(_)) => {}
                Err(abandon_error) => warn!(
                    "Failed to abandon operation: {operation} of sink connector with ID: {plugin_id}: {abandon_error}"
                ),
            }
            Some(StoppedRead::Abandoned(partition_id))
        }
        (Some(partition_id), _, Some(skip)) => {
            Some(StoppedRead::Undecodable { partition_id, skip })
        }
        (Some(partition_id), IggyError::HistoryUnavailable, None) => {
            Some(StoppedRead::NewHistory(partition_id))
        }
        (Some(partition_id), _, None) if error.is_lasting_refusal() => {
            warn!(
                "Partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic} was stopped by the reader after refusals in a row. It resumes after its stored offset. {}",
                error.error
            );
            Some(StoppedRead::Refused(partition_id))
        }
        _ => {
            error!(
                "Failed to receive message for sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic}. {}",
                error.error
            );
            None
        }
    }
}

/// A sink consumer with the client that holds the operations of its reads.
struct ConsumerMessages<'a> {
    consumer: &'a mut IggyConsumer,
    client: &'a IggyClient,
}

impl Stream for ConsumerMessages<'_> {
    type Item = Result<iggy::prelude::ReceivedMessage, ReadError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.consumer.poll_next_unpin(cx)
    }
}

impl SinkMessages for ConsumerMessages<'_> {
    type Offsets = IggyConsumerState;

    async fn abandon_operation(&mut self, operation: u64) -> Result<(), IggyError> {
        self.client.abandon_operation(operation).await
    }

    async fn seek(&mut self, partition_id: u32, start: PollingStrategy) -> Result<(), IggyError> {
        self.consumer.seek(partition_id, start).await
    }

    fn offsets(&self) -> IggyConsumerState {
        self.consumer.state()
    }
}

#[expect(
    unsafe_code,
    reason = "The SDK exports a static NUL-terminated version string from the loaded library"
)]
fn get_plugin_version(container: &Container<SinkApi>) -> String {
    unsafe {
        let version_ptr = (container.iggy_sink_version)();
        std::ffi::CStr::from_ptr(version_ptr)
            .to_string_lossy()
            .into_owned()
    }
}

pub fn init_sink(
    container: &Container<SinkApi>,
    plugin_config: &serde_json::Value,
    guarantee: DeliveryGuarantee,
    id: u32,
) -> Result<(), RuntimeError> {
    let plugin_config = serde_json::to_string(plugin_config)
        .map_err(|_| RuntimeError::CannotConvertConfiguration)?;
    let open = match guarantee {
        DeliveryGuarantee::AtLeastOnce => container
            .iggy_sink_open_at_least_once
            .unwrap_or(container.iggy_sink_open),
        DeliveryGuarantee::AtMostOnce => container.iggy_sink_open,
    };
    let result = open(
        id,
        plugin_config.as_ptr(),
        plugin_config.len(),
        LOG_CALLBACK,
    );
    if result != 0 {
        let error = format!("Plugin initialization failed (ID: {id})");
        error!("{error}");
        Err(RuntimeError::InvalidConfiguration(error))
    } else {
        Ok(())
    }
}

pub async fn setup_sink_consumers(
    key: &str,
    config: &SinkConfig,
    iggy_client: &IggyClient,
) -> Result<
    Vec<(
        IggyConsumer,
        Arc<dyn StreamDecoder>,
        u32,
        Vec<Arc<dyn Transform>>,
    )>,
    RuntimeError,
> {
    let transforms = if let Some(transforms_config) = &config.transforms {
        let loaded = transform::load(transforms_config).map_err(|error| {
            RuntimeError::InvalidConfiguration(format!("Failed to load transforms: {error}"))
        })?;
        for t in &loaded {
            info!("Loaded transform: {:?} for sink: {key}", t.r#type());
        }
        loaded
    } else {
        vec![]
    };

    let mut consumers = Vec::new();
    for stream in &config.streams {
        let poll_options = poll_options(stream, config.delivery.guarantee)?;
        let default_consumer_group = format!("iggy-connect-sink-{key}");
        let consumer_group = stream
            .consumer_group
            .as_deref()
            .unwrap_or(&default_consumer_group);
        for topic in &stream.topics {
            let mut consumer = iggy_client
                .consumer_group(consumer_group, &stream.stream, topic)?
                .create_consumer_group_if_not_exists()
                .polling_strategy(PollingStrategy::next())
                .poll_options(poll_options)
                .build();
            consumer.init().await?;
            let decoder: Arc<dyn StreamDecoder> = match stream.schema {
                Schema::Avro => {
                    let avro_config = AvroConfig {
                        schema_json: stream.avro_schema_json.clone(),
                        schema_path: stream.avro_schema_path.clone(),
                        ..AvroConfig::default()
                    };
                    Arc::new(AvroStreamDecoder::try_new(avro_config).map_err(|error| {
                        RuntimeError::InvalidConfiguration(format!(
                            "Failed to create Avro decoder for stream '{}': {error}",
                            stream.stream
                        ))
                    })?)
                }
                other @ (Schema::Json
                | Schema::Raw
                | Schema::Text
                | Schema::Proto
                | Schema::FlatBuffer) => other.decoder(),
            };
            consumers.push((consumer, decoder, poll_options.count, transforms.clone()));
        }
    }
    Ok(consumers)
}

/// At most once, the server stores the offset of each reply as part of the read. While the
/// primary stays up the plugin gets each message at most once, and a failover before the
/// store replicates can deliver the last batch again. At least once, reads store nothing and
/// the sink commits what a flush proved. A stream without `max_wait` waits one second.
fn poll_options(
    stream: &StreamConsumerConfig,
    guarantee: DeliveryGuarantee,
) -> Result<PollOptions, RuntimeError> {
    if stream.poll_interval.is_some() {
        return Err(RuntimeError::UnsupportedPollInterval(stream.stream.clone()));
    }
    let commit = match guarantee {
        DeliveryGuarantee::AtMostOnce => CommitPolicy::OnRead,
        DeliveryGuarantee::AtLeastOnce => CommitPolicy::Manual,
    };
    let mut options = PollOptions {
        count: stream.batch_length.unwrap_or(DEFAULT_BATCH_LENGTH),
        commit,
        ..PollOptions::wait(IggyDuration::ONE_SECOND)
    };
    if let Some(max_wait) = stream.max_wait.as_deref() {
        // A zero wait answers at once, so an idle topic would be polled constantly.
        let max_wait = NonZeroIggyDuration::from_str(max_wait).map_err(|error| {
            RuntimeError::InvalidConfiguration(format!("Invalid max wait: {error}"))
        })?;
        options.max_wait = max_wait.into();
    }
    if let Some(min_count) = stream.min_count {
        options.min_count = min_count;
    }
    Ok(options)
}

/// How [`SinkTask::process_messages`] treats a message it cannot hand over and a failed plugin call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchPolicy {
    /// Count and skip what fails, and send every run.
    AtMostOnce,
    /// End the batch at the first failed call, and at an invalid message unless the policy
    /// skips it.
    AtLeastOnce(InvalidMessages),
}

/// Why an at-least-once batch ended before the plugin accepted all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchFailure {
    pub status: SinkCallStatus,
    /// The first message that the failure leaves incomplete.
    pub offset: u64,
    pub reason: String,
}

/// A message that cannot be handed to the plugin, with its offset when it still has one.
struct InvalidMessage {
    offset: Option<u64>,
    reason: String,
}

impl SinkTask {
    async fn process_messages(
        &self,
        partition_id: u32,
        current_offset: u64,
        messages: &mut Vec<IggyMessage>,
        policy: BatchPolicy,
    ) -> Result<SinkBatchTiming, RuntimeError> {
        let metrics = &self.metrics;
        let labels = &self.labels;
        let batch_offset = messages.first().map_or(0, |message| message.header.offset);
        let stop_on_invalid = policy == BatchPolicy::AtLeastOnce(InvalidMessages::Stop);

        // Per-message drops are accumulated and flushed once after the loops to
        // avoid a Family lookup per message under decode/transform/error storms.
        let mut error_count = 0u64;
        let mut filtered_count = 0u64;
        let mut failure = None;

        // Decode is timed separately from transform + serialize so the sink's
        // stage="decode" / stage="prepare" labels mean the same as the source's.
        let decode_start = Instant::now();

        let decoded = self.decode_batch(messages, stop_on_invalid, &mut error_count, &mut failure);
        let decode_elapsed = decode_start.elapsed();
        let mut runs = self.prepare_runs(
            decoded,
            batch_offset,
            stop_on_invalid,
            &mut error_count,
            &mut filtered_count,
            &mut failure,
        );
        metrics.inc_errors_by_with_labels(&labels.counter, error_count);
        if filtered_count > 0 {
            metrics.inc_messages_filtered_with_labels(&labels.counter, filtered_count);
        }
        if failure.is_some() {
            // The batch stops at the invalid message, so nothing of it reaches the plugin.
            return Ok(SinkBatchTiming {
                processed_count: 0,
                runs: 0,
                decode_elapsed,
                ffi_elapsed: Duration::ZERO,
                failure,
            });
        }

        // A batch that lost every message still reaches the sink, as it always has.
        // There is no payload to read a tag from, so it carries the stream's
        // configured schema. That is the decoder's wire format rather than a payload
        // variant, which is safe only because the run is empty: a tag is read back
        // once per message, so an empty run never has it interpreted. Anything that
        // starts branching on the tag for whole-batch behaviour has to revisit this.
        if runs.is_empty() {
            runs.push((self.decoder.schema(), Vec::new()));
        }

        self.call_runs(
            partition_id,
            current_offset,
            batch_offset,
            runs,
            policy,
            decode_elapsed,
        )
        .await
    }

    fn decode_batch(
        &self,
        messages: &mut Vec<IggyMessage>,
        stop_on_invalid: bool,
        error_count: &mut u64,
        failure: &mut Option<BatchFailure>,
    ) -> Vec<DecodedMessage> {
        let plugin_id = self.plugin_id;
        let mut decoded = Vec::with_capacity(messages.len());
        for message in messages.drain(..) {
            // Read before the payload moves out, but acted on only after the payload decodes: a
            // message whose payload fails is dropped anyway, and counting its headers too would
            // count one message twice.
            let headers = user_headers(&message);
            let IggyMessage {
                header, payload, ..
            } = message;
            let payload = match self.decoder.decode(payload.into()) {
                Ok(payload) => payload,
                Err(error) => {
                    error!(
                        "Failed to decode message payload (id: {}, offset: {}) for sink connector with ID: {plugin_id}. {error}",
                        header.id, header.offset
                    );
                    *error_count += 1;
                    if stop_on_invalid {
                        *failure = Some(BatchFailure::invalid(
                            header.offset,
                            format!("The payload does not decode: {error}"),
                        ));
                        break;
                    }
                    continue;
                }
            };
            let headers = match headers {
                Ok(headers) => headers,
                Err(reason) => {
                    // Core already warned about a failed wire check without naming the connector.
                    error!(
                        "Failed to decode user headers (id: {}, offset: {}) for sink connector with ID: {plugin_id}. {reason}",
                        header.id, header.offset
                    );
                    *error_count += 1;
                    if stop_on_invalid {
                        *failure = Some(BatchFailure::invalid(
                            header.offset,
                            format!("The user headers do not decode: {reason}"),
                        ));
                        break;
                    }
                    None
                }
            };
            decoded.push(DecodedMessage {
                id: Some(header.id),
                offset: Some(header.offset),
                checksum: Some(header.checksum),
                timestamp: Some(header.timestamp),
                origin_timestamp: Some(header.origin_timestamp),
                headers,
                payload,
            });
        }
        decoded
    }

    fn prepare_runs(
        &self,
        decoded: Vec<DecodedMessage>,
        batch_offset: u64,
        stop_on_invalid: bool,
        error_count: &mut u64,
        filtered_count: &mut u64,
        failure: &mut Option<BatchFailure>,
    ) -> Vec<(Schema, Vec<RawMessage>)> {
        let plugin_id = self.plugin_id;
        let topic_metadata = &self.topic_metadata;
        // One `Schema` tag covers a whole FFI call, so messages are grouped into
        // contiguous runs of the same payload variant and each run is sent on its
        // own. No decoder mixes variants within one configured instance, but a
        // transform can: `ProtoConvert` returns `Payload::Raw` when it can encode a
        // message against its descriptor and `Payload::Proto` when it cannot, which
        // turns on the message rather than the config. A uniform batch stays one run
        // and one call.
        let mut runs: Vec<(Schema, Vec<RawMessage>)> = Vec::with_capacity(1);
        let mut remaining = decoded.len();
        for input in decoded {
            if failure.is_some() {
                break;
            }
            remaining -= 1;
            let message_offset = input.offset.unwrap_or(batch_offset);
            let mut current_message = Some(input);
            let mut transform_failed = false;
            for transform in &self.transforms {
                let Some(input_message) = current_message.take() else {
                    break;
                };
                // Sink batches can deliver valid siblings after a transform failure.
                // Source batches instead reject the checkpoint for the entire batch.
                match transform.transform(topic_metadata, input_message) {
                    Ok(next) => current_message = next,
                    Err(error) => {
                        error!(
                            "Transform '{:?}' failed for sink connector with ID: {plugin_id}, stream: {}, topic: {}, offset: {message_offset}: {error}",
                            transform.r#type(),
                            topic_metadata.stream,
                            topic_metadata.topic
                        );
                        *error_count += 1;
                        transform_failed = true;
                        if stop_on_invalid {
                            *failure = Some(BatchFailure::invalid(
                                message_offset,
                                format!("Transform '{:?}' failed: {error}", transform.r#type()),
                            ));
                        }
                        break;
                    }
                }
            }
            if transform_failed {
                continue;
            }

            // Filter contract: transform returning Ok(None) is an intentional drop.
            let Some(message) = current_message else {
                *filtered_count += 1;
                continue;
            };

            let (schema, raw_message) = match to_raw_message(message, plugin_id) {
                Ok(raw) => raw,
                Err(invalid) => {
                    *error_count += 1;
                    if stop_on_invalid {
                        *failure = Some(BatchFailure::invalid(
                            invalid.offset.unwrap_or(message_offset),
                            invalid.reason,
                        ));
                    }
                    continue;
                }
            };
            match runs.last_mut() {
                Some((run_schema, run)) if *run_schema == schema => run.push(raw_message),
                _ => {
                    // Only the first run is sized to the batch. Reserving what is
                    // left for every run would cost O(n^2) slots on a batch that
                    // alternates variants, and any run after the first is rare
                    // enough to be worth growing on demand.
                    let mut run = if runs.is_empty() {
                        Vec::with_capacity(remaining + 1)
                    } else {
                        Vec::new()
                    };
                    run.push(raw_message);
                    runs.push((schema, run));
                }
            }
        }

        runs
    }

    async fn call_runs(
        &self,
        partition_id: u32,
        current_offset: u64,
        batch_offset: u64,
        runs: Vec<(Schema, Vec<RawMessage>)>,
        policy: BatchPolicy,
        decode_elapsed: Duration,
    ) -> Result<SinkBatchTiming, RuntimeError> {
        let plugin_id = self.plugin_id;
        let topic_metadata = &self.topic_metadata;
        let labels = &self.labels;
        let metrics = &self.metrics;
        let mut failure = None;
        let mut calls = 0usize;
        let mut processed_count = 0usize;

        let consume = self.consume;
        let mut ffi_elapsed = Duration::ZERO;
        for (schema, run) in runs {
            let run_offset = run.first().map_or(batch_offset, |message| message.offset);
            let messages_metadata = MessagesMetadata {
                partition_id,
                current_offset,
                schema,
            };
            let messages_meta = postcard::to_allocvec(&messages_metadata).map_err(|error| {
            error!(
                "Failed to serialize messages metadata for sink connector with ID: {plugin_id}. {error}"
            );
            RuntimeError::FailedToSerializeMessagesMetadata
        })?;

            let run_len = run.len();
            let messages = postcard::to_allocvec(&RawMessages {
                schema,
                messages: run,
            })
            .map_err(|error| {
                error!(
                    "Failed to serialize messages for sink connector with ID: {plugin_id}. {error}"
                );
                RuntimeError::FailedToSerializeRawMessages
            })?;

            let ffi_start = Instant::now();
            let topic_meta = self.topic_meta.clone();
            // The call holds its thread until the plugin returns, its own retries included, so it
            // runs on the blocking pool rather than on a worker that other connectors share.
            let result = spawn_blocking(move || {
            (consume)(
                plugin_id,
                topic_meta.as_ptr(),
                topic_meta.len(),
                messages_meta.as_ptr(),
                messages_meta.len(),
                messages.as_ptr(),
                messages.len(),
            )
        })
        .await
        .unwrap_or_else(|error| {
            error!(
                "The consume call of sink connector with ID: {plugin_id} did not complete. {error}"
            );
            -1
        });
            ffi_elapsed += ffi_start.elapsed();
            calls += 1;
            let status = SinkCallStatus::from(result);
            if status.is_success() {
                processed_count += run_len;
                continue;
            }
            error!(
                "Failed to consume {run_len} messages for sink connector with ID: {plugin_id}, stream: {}, topic: {}, schema: {schema}, status: {result}",
                topic_metadata.stream, topic_metadata.topic
            );
            metrics.inc_errors_with_labels(&labels.counter);
            if policy != BatchPolicy::AtMostOnce {
                failure = Some(BatchFailure {
                    status,
                    offset: run_offset,
                    reason: format!("The sink failed {run_len} messages with status: {result}"),
                });
                break;
            }
        }

        // Counted once every call has been made, so a serialisation failure above
        // cannot leave calls on the counter that never happened.
        metrics.inc_sink_runs_with_labels(&labels.counter, calls as u64);

        Ok(SinkBatchTiming {
            processed_count,
            runs: calls,
            decode_elapsed,
            ffi_elapsed,
            failure,
        })
    }
}

impl BatchFailure {
    const fn invalid(offset: u64, reason: String) -> Self {
        Self {
            status: SinkCallStatus::PermanentFailure,
            offset,
            reason,
        }
    }
}

/// The user headers of `message`, or why they do not decode.
///
/// `IggyMessage::user_headers_map` returns `Ok(None)` both for a message without headers and
/// for headers that fail the wire check, so a declared length tells the two apart.
fn user_headers(message: &IggyMessage) -> Result<Option<BTreeMap<HeaderKey, HeaderValue>>, String> {
    match message.user_headers_map() {
        Ok(None) if message.header.user_headers_length > 0 => Err(format!(
            "{} bytes of user headers fail the wire check",
            message.header.user_headers_length
        )),
        Ok(headers) => Ok(headers),
        Err(error) => Err(error.to_string()),
    }
}

/// Checks the fields a transform may have cleared and serializes the headers, logging the
/// reason for a message that cannot be handed over.
fn to_raw_message(
    message: DecodedMessage,
    plugin_id: u32,
) -> Result<(Schema, RawMessage), InvalidMessage> {
    let Some(id) = message.id else {
        error!(
            "ID should be present. Failed to process message for sink connector with ID: {plugin_id}"
        );
        return Err(InvalidMessage {
            offset: message.offset,
            reason: "A transform removed the message ID".to_owned(),
        });
    };

    let Some(offset) = message.offset else {
        error!(
            "Offset should be present. Failed to process message with ID: {id} for sink connector with ID: {plugin_id}"
        );
        return Err(InvalidMessage {
            offset: None,
            reason: format!("A transform removed the offset of the message with ID: {id}"),
        });
    };

    let invalid = |reason: &str| InvalidMessage {
        offset: Some(offset),
        reason: reason.to_owned(),
    };

    let Some(checksum) = message.checksum else {
        error!(
            "Checksum should be present. Failed to process message with ID: {id}, offset: {offset} for sink connector with ID: {plugin_id}"
        );
        return Err(invalid("A transform removed the message checksum"));
    };

    let Some(timestamp) = message.timestamp else {
        error!(
            "Timestamp should be present. Failed to process message with ID: {id}, offset: {offset} for sink connector with ID: {plugin_id}"
        );
        return Err(invalid("A transform removed the message timestamp"));
    };

    let Some(origin_timestamp) = message.origin_timestamp else {
        error!(
            "Origin timestamp should be present. Failed to process message with ID: {id}, offset: {offset} for sink connector with ID: {plugin_id}"
        );
        return Err(invalid("A transform removed the message origin timestamp"));
    };

    // Read the tag off the payload before `try_into_vec` consumes it. The
    // decoder's own schema names the format it reads, not the variant it
    // returned, and a transform may have changed the variant since.
    let schema = message.payload.schema();
    let Ok(payload) = message.payload.try_into_vec() else {
        error!(
            "Failed to get message payload for message with ID: {id}, offset: {offset} for sink connector with ID: {plugin_id}"
        );
        return Err(invalid("The payload cannot be converted to bytes"));
    };

    let headers = match message.headers {
        Some(headers) => match postcard::to_allocvec(&headers) {
            Ok(bytes) => bytes,
            Err(error) => {
                error!(
                    "Failed to serialize headers for message with ID: {id}, offset: {offset} for sink connector with ID: {plugin_id}. {error}"
                );
                return Err(invalid("The headers cannot be serialized"));
            }
        },
        None => vec![],
    };

    Ok((
        schema,
        RawMessage {
            id,
            offset,
            checksum,
            timestamp,
            origin_timestamp,
            headers,
            payload,
        },
    ))
}

pub struct SinkBatchTiming {
    pub(crate) processed_count: usize,
    /// FFI calls the batch was split into, one per contiguous payload variant. Fewer when an
    /// at-least-once batch stops at a failed call.
    pub(crate) runs: usize,
    pub(crate) decode_elapsed: Duration,
    /// Summed over every run, so one batch is one `stage_ffi` sample however
    /// many calls it took.
    pub(crate) ffi_elapsed: Duration,
    /// Always `None` under [`BatchPolicy::AtMostOnce`].
    pub(crate) failure: Option<BatchFailure>,
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use super::*;
    use dashmap::{DashMap, DashSet};
    use iggy::prelude::{Identifier, IggyMessageHeader};
    use iggy_connector_sdk::transforms::TransformType;
    use iggy_connector_sdk::transforms::{ProtoConvert, ProtoConvertConfig};
    use iggy_connector_sdk::{Error, Payload};
    use prost::Message as _;
    use std::ops::RangeInclusive;
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU32, AtomicUsize};
    use tracing::{Level, Subscriber};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt};
    use tracing_subscriber::registry::Registry;

    /// One entry per FFI call the stub sink received, keyed by plugin id so
    /// tests sharing the binary do not read each other's batches.
    static CONSUMED: LazyLock<DashMap<u32, Vec<ConsumedBatch>>> = LazyLock::new(DashMap::new);

    static TEST_PLUGIN_ID: AtomicU32 = AtomicU32::new(u32::MAX / 2);

    struct ConsumedBatch {
        partition_id: u32,
        metadata_schema: Schema,
        messages_schema: Schema,
        payloads: Vec<Vec<u8>>,
        offsets: Vec<u64>,
        /// Postcard-encoded user headers per message, empty when a message has none.
        headers: Vec<Vec<u8>>,
    }

    /// Runs the stub sink fails, keyed by plugin id and matched on the run's
    /// schema, so a test reads the failure off the run split rather than off
    /// a call counter.
    static FAILING_SCHEMAS: LazyLock<DashMap<u32, Schema>> = LazyLock::new(DashMap::new);

    /// High-water offset deliberately unrelated to any message offset in a
    /// batch: `current_offset` is the partition's head from the poll, and a
    /// helper that made it equal the last message's offset would let a test
    /// assert the wrong contract without failing.
    const TEST_CURRENT_OFFSET: u64 = 10_000;

    /// Records the batch the FFI call carried and returns its run schema.
    #[expect(
        unsafe_code,
        reason = "The runtime retains both serialized buffers throughout the test callback"
    )]
    fn capture_batch(
        plugin_id: u32,
        messages_meta_ptr: *const u8,
        messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> Schema {
        let messages_meta =
            unsafe { std::slice::from_raw_parts(messages_meta_ptr, messages_meta_len) };
        let messages = unsafe { std::slice::from_raw_parts(messages_ptr, messages_len) };
        let metadata = postcard::from_bytes::<MessagesMetadata>(messages_meta)
            .expect("failed to deserialize messages metadata");
        let raw = postcard::from_bytes::<RawMessages>(messages).expect("failed to deserialize");

        CONSUMED.entry(plugin_id).or_default().push(ConsumedBatch {
            partition_id: metadata.partition_id,
            metadata_schema: metadata.schema,
            messages_schema: raw.schema,
            offsets: raw.messages.iter().map(|message| message.offset).collect(),
            headers: raw
                .messages
                .iter()
                .map(|message| message.headers.clone())
                .collect(),
            payloads: raw
                .messages
                .into_iter()
                .map(|message| message.payload)
                .collect(),
        });
        metadata.schema
    }

    extern "C" fn capturing_consume(
        plugin_id: u32,
        _topic_meta_ptr: *const u8,
        _topic_meta_len: usize,
        messages_meta_ptr: *const u8,
        messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> i32 {
        capture_batch(
            plugin_id,
            messages_meta_ptr,
            messages_meta_len,
            messages_ptr,
            messages_len,
        );
        0
    }

    /// Captures like `capturing_consume`, then fails the run whose schema the
    /// test registered in `FAILING_SCHEMAS`.
    extern "C" fn selectively_failing_consume(
        plugin_id: u32,
        _topic_meta_ptr: *const u8,
        _topic_meta_len: usize,
        messages_meta_ptr: *const u8,
        messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> i32 {
        let schema = capture_batch(
            plugin_id,
            messages_meta_ptr,
            messages_meta_len,
            messages_ptr,
            messages_len,
        );
        match FAILING_SCHEMAS.get(&plugin_id) {
            Some(failing) if *failing == schema => 1,
            _ => 0,
        }
    }

    extern "C" fn always_failing_consume(
        plugin_id: u32,
        _topic_meta_ptr: *const u8,
        _topic_meta_len: usize,
        messages_meta_ptr: *const u8,
        messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> i32 {
        capture_batch(
            plugin_id,
            messages_meta_ptr,
            messages_meta_len,
            messages_ptr,
            messages_len,
        );
        1
    }

    /// Plugin ids whose `blocking_consume` call a task on the runtime has released.
    static RELEASED: LazyLock<DashSet<u32>> = LazyLock::new(DashSet::new);

    /// Holds its thread until a task on the runtime releases the plugin id, and fails after two
    /// seconds without it, so a call made on the runtime's only worker never sees the release.
    extern "C" fn blocking_consume(
        plugin_id: u32,
        _topic_meta_ptr: *const u8,
        _topic_meta_len: usize,
        _messages_meta_ptr: *const u8,
        _messages_meta_len: usize,
        _messages_ptr: *const u8,
        _messages_len: usize,
    ) -> i32 {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if RELEASED.contains(&plugin_id) {
                return 0;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        1
    }

    /// Rewrites every payload to the configured variant, standing in for a
    /// third-party transform that changes the payload type.
    struct RetaggingTransform {
        payloads: Vec<Payload>,
        next: std::sync::Mutex<usize>,
    }

    impl Transform for RetaggingTransform {
        fn r#type(&self) -> TransformType {
            TransformType::AvroConvert
        }

        fn transform(
            &self,
            _metadata: &TopicMetadata,
            mut message: DecodedMessage,
        ) -> Result<Option<DecodedMessage>, Error> {
            let mut next = self.next.lock().expect("transform counter was poisoned");
            message.payload = self.payloads[*next % self.payloads.len()].clone();
            *next += 1;
            Ok(Some(message))
        }
    }

    /// Drops every message, standing in for a filter transform that matches the
    /// whole batch.
    struct DroppingTransform;

    impl Transform for DroppingTransform {
        fn r#type(&self) -> TransformType {
            TransformType::AvroConvert
        }

        fn transform(
            &self,
            _metadata: &TopicMetadata,
            _message: DecodedMessage,
        ) -> Result<Option<DecodedMessage>, Error> {
            Ok(None)
        }
    }

    fn next_plugin_id() -> u32 {
        TEST_PLUGIN_ID.fetch_add(1, Ordering::Relaxed)
    }

    fn test_message(offset: u64, payload: Vec<u8>) -> IggyMessage {
        IggyMessage {
            header: IggyMessageHeader {
                checksum: 0,
                id: u128::from(offset) + 1,
                offset,
                timestamp: 0,
                origin_timestamp: 0,
                user_headers_length: 0,
                payload_length: u32::try_from(payload.len()).unwrap(),
                reserved: 0,
            },
            payload: payload.into(),
            user_headers: None,
        }
    }

    fn avro_schema() -> apache_avro::Schema {
        apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"Event","fields":[{"name":"id","type":"long"}]}"#,
        )
        .expect("failed to parse Avro schema")
    }

    fn avro_datum(schema: &apache_avro::Schema, id: i64) -> Vec<u8> {
        let record = apache_avro::types::Value::Record(vec![(
            "id".to_owned(),
            apache_avro::types::Value::Long(id),
        )]);
        apache_avro::writer::datum::GenericDatumWriter::builder(schema)
            .build()
            .expect("failed to build Avro writer")
            .write_value_to_vec(record)
            .expect("failed to encode Avro datum")
    }

    async fn run(
        plugin_id: u32,
        decoder: Arc<dyn StreamDecoder>,
        transforms: Vec<Arc<dyn Transform>>,
        messages: Vec<IggyMessage>,
    ) -> SinkBatchTiming {
        run_with(plugin_id, capturing_consume, decoder, transforms, messages)
            .await
            .0
    }

    /// Drives one batch through `process_messages` with the given stub sink
    /// and hands back the metrics it wrote, so a test can read counters.
    async fn run_with(
        plugin_id: u32,
        consume: ConsumeCallback,
        decoder: Arc<dyn StreamDecoder>,
        transforms: Vec<Arc<dyn Transform>>,
        messages: Vec<IggyMessage>,
    ) -> (SinkBatchTiming, Arc<Metrics>) {
        run_with_policy(
            plugin_id,
            consume,
            decoder,
            transforms,
            messages,
            BatchPolicy::AtMostOnce,
        )
        .await
    }

    async fn run_with_policy(
        plugin_id: u32,
        consume: ConsumeCallback,
        decoder: Arc<dyn StreamDecoder>,
        transforms: Vec<Arc<dyn Transform>>,
        mut messages: Vec<IggyMessage>,
        policy: BatchPolicy,
    ) -> (SinkBatchTiming, Arc<Metrics>) {
        let metrics = Arc::new(Metrics::init());
        let task = SinkTask {
            decoder,
            transforms,
            ..test_task(plugin_id, consume, &metrics)
        };
        let timing = task
            .process_messages(0, TEST_CURRENT_OFFSET, &mut messages, policy)
            .await
            .expect("processing the batch should succeed");
        (timing, metrics)
    }

    /// Four messages retagged `Text, Text, Raw, Text`, which the runtime
    /// splits into three runs.
    fn split_batch() -> (Arc<RetaggingTransform>, Vec<IggyMessage>) {
        let transform = Arc::new(RetaggingTransform {
            payloads: vec![
                Payload::Text("first".to_owned()),
                Payload::Text("second".to_owned()),
                Payload::Raw(vec![9]),
                Payload::Text("fourth".to_owned()),
            ],
            next: std::sync::Mutex::new(0),
        });
        let messages = (0..4)
            .map(|offset| test_message(offset, br#"{"id":1}"#.to_vec()))
            .collect();
        (transform, messages)
    }

    fn captured(plugin_id: u32) -> Vec<ConsumedBatch> {
        CONSUMED
            .remove(&plugin_id)
            .map_or_default(|(_, batches)| batches)
    }

    /// A recovery call of the sink loop.
    #[derive(Debug, PartialEq)]
    enum Recovery {
        Abandon(u64),
        Seek(u32, PollingStrategy),
    }

    /// Counts the warnings logged under its subscriber.
    struct Warnings(Arc<AtomicUsize>);

    impl<S: Subscriber> Layer<S> for Warnings {
        fn on_event(&self, event: &tracing::Event<'_>, _: LayerContext<'_, S>) {
            if *event.metadata().level() == Level::WARN {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Hands reads to the sink loop and records its recovery calls in order.
    struct FakeMessages<S> {
        reads: S,
        abandon: Result<(), IggyError>,
        seek: Result<(), IggyError>,
        calls: Vec<Recovery>,
    }

    impl<S> FakeMessages<S> {
        fn new(reads: S) -> Self {
            Self {
                reads,
                abandon: Ok(()),
                seek: Ok(()),
                calls: Vec::new(),
            }
        }
    }

    /// The at-most-once loop stores no offset, since the polls store them.
    #[derive(Clone)]
    struct NoOffsets;

    impl SinkOffsets for NoOffsets {
        fn store(
            &self,
            _checkpoint: Checkpoint,
        ) -> impl Future<Output = Result<(), IggyError>> + Send {
            std::future::ready(Err(IggyError::InvalidCommand))
        }
    }

    impl<S> Stream for FakeMessages<S>
    where
        S: Stream<Item = Result<iggy::prelude::ReceivedMessage, ReadError>> + Unpin + Send + Sync,
    {
        type Item = S::Item;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.reads.poll_next_unpin(cx)
        }
    }

    impl<S> SinkMessages for FakeMessages<S>
    where
        S: Stream<Item = Result<iggy::prelude::ReceivedMessage, ReadError>> + Unpin + Send + Sync,
    {
        type Offsets = NoOffsets;

        /// As the client does, the first abandon frees `operation`.
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "The in-memory reader completes the asynchronous consumer operation immediately"
        )]
        async fn abandon_operation(&mut self, operation: u64) -> Result<(), IggyError> {
            let abandoned = self.calls.contains(&Recovery::Abandon(operation));
            self.calls.push(Recovery::Abandon(operation));
            if abandoned {
                return Err(IggyError::OperationNotRetained(operation));
            }
            self.abandon.clone()
        }

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "The in-memory reader completes the asynchronous consumer operation immediately"
        )]
        async fn seek(
            &mut self,
            partition_id: u32,
            start: PollingStrategy,
        ) -> Result<(), IggyError> {
            self.calls.push(Recovery::Seek(partition_id, start));
            self.seek.clone()
        }

        fn offsets(&self) -> NoOffsets {
            NoOffsets
        }
    }

    /// A consume task of the stub sink `consume` over a JSON stream without transforms.
    fn test_task(plugin_id: u32, consume: ConsumeCallback, metrics: &Arc<Metrics>) -> SinkTask {
        // Larger than any batch here, so only a partition head or another partition sends one.
        const BATCH_SIZE: usize = 16;
        let topic_metadata = TopicMetadata {
            stream: "test_stream".to_owned(),
            topic: "test_topic".to_owned(),
        };
        SinkTask {
            plugin_id,
            plugin_key: "test_sink".to_owned(),
            consume,
            decoder: Schema::Json.decoder(),
            batch_size: BATCH_SIZE,
            transforms: Vec::new(),
            topic_meta: serialize_topic_metadata(plugin_id, &topic_metadata)
                .expect("the topic metadata should serialize"),
            topic_metadata,
            verbose: false,
            benchmark: false,
            metrics: metrics.clone(),
            labels: Arc::new(SinkLabels::new("test_sink")),
        }
    }

    /// Runs the sink loop until `messages` end, into the capturing stub sink.
    async fn consume_reads(
        plugin_id: u32,
        messages: &mut impl SinkMessages,
        metrics: &Arc<Metrics>,
    ) {
        let (_shutdown, shutdown_rx) = watch::channel(());
        consume_messages(
            &test_task(plugin_id, capturing_consume, metrics),
            messages,
            shutdown_rx,
        )
        .await
        .expect("consuming the stream should succeed");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn given_a_sink_call_that_blocks_when_consumed_should_leave_the_worker_to_other_tasks() {
        let plugin_id = next_plugin_id();
        let release = tokio::spawn(async move {
            RELEASED.insert(plugin_id);
        });

        let (timing, _) = run_with(
            plugin_id,
            blocking_consume,
            Schema::Json.decoder(),
            Vec::new(),
            vec![test_message(0, br#"{"id":1}"#.to_vec())],
        )
        .await;

        release.await.expect("the release task should finish");
        assert_eq!(
            timing.processed_count, 1,
            "the blocked call should see the release made by another task on the same worker"
        );
    }

    #[tokio::test]
    async fn given_an_avro_stream_when_batch_is_tagged_should_use_the_decoded_payload_schema() {
        let plugin_id = next_plugin_id();
        let schema = avro_schema();
        let decoder = Arc::new(
            AvroStreamDecoder::try_new(AvroConfig {
                schema_json: Some(schema.canonical_form()),
                ..AvroConfig::default()
            })
            .expect("failed to build the Avro decoder"),
        );
        let messages = vec![
            test_message(0, avro_datum(&schema, 1)),
            test_message(1, avro_datum(&schema, 2)),
        ];

        let timing = run(plugin_id, decoder, Vec::new(), messages).await;
        let batches = captured(plugin_id);

        assert_eq!(timing.processed_count, 2);
        assert_eq!(batches.len(), 1, "a uniform batch is one FFI call");
        // The decoder reads Avro but returns JSON, so JSON is what the sink is
        // told it has.
        assert_eq!(batches[0].metadata_schema, Schema::Json);
        assert_eq!(batches[0].messages_schema, Schema::Json);
        for payload in &batches[0].payloads {
            serde_json::from_slice::<serde_json::Value>(payload).expect("payload should be JSON");
        }
    }

    #[tokio::test]
    async fn given_a_transform_changing_the_variant_when_batch_is_tagged_should_follow_the_transform()
     {
        let plugin_id = next_plugin_id();
        let transform = Arc::new(RetaggingTransform {
            payloads: vec![Payload::Avro(vec![1, 2, 3])],
            next: std::sync::Mutex::new(0),
        });
        let messages = vec![test_message(0, br#"{"id":1}"#.to_vec())];

        run(plugin_id, Schema::Json.decoder(), vec![transform], messages).await;
        let batches = captured(plugin_id);

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].metadata_schema, Schema::Avro);
        assert_eq!(batches[0].messages_schema, Schema::Avro);
    }

    #[tokio::test]
    async fn given_replies_of_two_partitions_when_consumed_should_send_each_partition_in_its_own_batch()
     {
        let plugin_id = next_plugin_id();
        let received = |partition_id, offset, current_offset| {
            iggy::prelude::ReceivedMessage::new(
                test_message(offset, br#"{"id":1}"#.to_vec()),
                current_offset,
                partition_id,
                iggy::prelude::PartitionContext::default(),
            )
        };
        // Byte-limited replies stop each partition short of its head.
        let messages = futures::stream::iter([
            received(1, 0, 2),
            received(1, 1, 2),
            received(2, 0, 1),
            received(1, 2, 2),
            received(2, 1, 1),
        ])
        .map(Ok);
        let (_shutdown, shutdown_rx) = watch::channel(());

        consume_messages(
            &test_task(plugin_id, capturing_consume, &Arc::new(Metrics::init())),
            &mut FakeMessages::new(messages),
            shutdown_rx,
        )
        .await
        .expect("consuming the stream should succeed");

        let batches: Vec<_> = captured(plugin_id)
            .into_iter()
            .map(|batch| (batch.partition_id, batch.offsets))
            .collect();
        assert_eq!(
            batches,
            [(1, vec![0, 1]), (2, vec![0]), (1, vec![2]), (2, vec![1])]
        );
    }

    #[tokio::test]
    async fn given_a_batch_short_of_the_partition_head_when_shutdown_arrives_should_still_send_it()
    {
        const PARTITION_ID: u32 = 1;
        let plugin_id = next_plugin_id();
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let received = |offset| {
            iggy::prelude::ReceivedMessage::new(
                test_message(offset, br#"{"id":1}"#.to_vec()),
                TEST_CURRENT_OFFSET,
                PARTITION_ID,
                iggy::prelude::PartitionContext::default(),
            )
        };
        // A byte-limited reply ends short of the head, so the loop asks for
        // more. That poll parks, and the shutdown arrives while it waits.
        let messages = Box::pin(
            futures::stream::iter([received(0), received(1)])
                .map(Ok)
                .chain(futures::stream::once(async move {
                    shutdown_tx
                        .send(())
                        .expect("the sink loop should still listen for shutdown");
                    std::future::pending().await
                })),
        );

        consume_messages(
            &test_task(plugin_id, capturing_consume, &Arc::new(Metrics::init())),
            &mut FakeMessages::new(messages),
            shutdown_rx,
        )
        .await
        .expect("consuming the stream should succeed");

        let batches: Vec<_> = captured(plugin_id)
            .into_iter()
            .map(|batch| (batch.partition_id, batch.offsets))
            .collect();
        assert_eq!(
            batches,
            [(PARTITION_ID, vec![0, 1])],
            "the poll committed this batch, so a shutdown must not drop it"
        );
    }

    #[tokio::test]
    async fn given_reads_that_stop_a_partition_when_consumed_should_resume_each_partition() {
        const UNCERTAIN_OPERATION: u64 = 7;
        const BLOCKING_OPERATION: u64 = 8;
        const UNDECODED_OFFSET: u64 = 5;
        let plugin_id = next_plugin_id();
        let metrics = Arc::new(Metrics::init());
        let skip = PollingStrategy::offset(UNDECODED_OFFSET + 1);
        let stopped = |partition_id, error, skip| {
            let mut read_error = ReadError::new(Some(partition_id), error);
            read_error.skip = skip;
            read_error
        };
        let mut messages = FakeMessages::new(futures::stream::iter([
            Err(stopped(
                1,
                IggyError::FetchProgressUncertain(UNCERTAIN_OPERATION),
                None,
            )),
            Err(stopped(
                2,
                IggyError::PartitionLaneBlocked(2, BLOCKING_OPERATION),
                None,
            )),
            Err(stopped(3, IggyError::CannotDecryptData, Some(skip))),
            Err(stopped(4, IggyError::HistoryUnavailable, None)),
            Ok(iggy::prelude::ReceivedMessage::new(
                test_message(0, br#"{"id":1}"#.to_vec()),
                0,
                1,
                iggy::prelude::PartitionContext::default(),
            )),
        ]));

        consume_reads(plugin_id, &mut messages, &metrics).await;

        assert_eq!(
            messages.calls,
            [
                Recovery::Abandon(UNCERTAIN_OPERATION),
                Recovery::Seek(1, PollingStrategy::next()),
                Recovery::Abandon(BLOCKING_OPERATION),
                Recovery::Seek(2, PollingStrategy::next()),
                Recovery::Seek(3, skip),
                Recovery::Seek(4, PollingStrategy::next()),
            ]
        );
        assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 4);
        let batches: Vec<_> = captured(plugin_id)
            .into_iter()
            .map(|batch| (batch.partition_id, batch.offsets))
            .collect();
        assert_eq!(
            batches,
            [(1, vec![0])],
            "the loop reads on after it resumes a partition"
        );
    }

    #[tokio::test]
    async fn given_lasting_refusals_that_stop_a_partition_when_consumed_should_resume_it() {
        let plugin_id = next_plugin_id();
        let metrics = Arc::new(Metrics::init());
        let stream = Identifier::named("test_stream").expect("valid stream name");
        let topic = Identifier::named("test_topic").expect("valid topic name");
        let refusals = [
            IggyError::Unauthorized,
            IggyError::FeatureUnavailable,
            IggyError::InvalidCommand,
            IggyError::PartitionNotFound(3, stream.clone(), topic.clone()),
            IggyError::StreamIdNotFound(stream.clone()),
            IggyError::StreamNameNotFound("test_stream".to_owned()),
            IggyError::TopicIdNotFound(topic, stream),
            IggyError::TopicNameNotFound("test_topic".to_owned(), "test_stream".to_owned()),
        ];
        let count = refusals.len();
        let stops = (1..)
            .zip(refusals)
            .map(|(partition_id, error)| ReadError::new(Some(partition_id), error))
            .map(Err::<iggy::prelude::ReceivedMessage, _>);
        let mut messages = FakeMessages::new(futures::stream::iter(stops));

        consume_reads(plugin_id, &mut messages, &metrics).await;

        let resumed: Vec<_> = (1..)
            .take(count)
            .map(|partition_id| Recovery::Seek(partition_id, PollingStrategy::next()))
            .collect();
        assert_eq!(messages.calls, resumed);
        assert_eq!(
            metrics.get_errors("test_sink", ConnectorType::Sink),
            count as u64
        );
    }

    #[tokio::test]
    async fn given_a_read_error_that_the_reader_retries_when_consumed_should_only_count_it() {
        let plugin_id = next_plugin_id();
        let metrics = Arc::new(Metrics::init());
        let mut messages = FakeMessages::new(futures::stream::iter([
            Err(ReadError::new(None, IggyError::Disconnected)),
            Err(ReadError::new(Some(1), IggyError::TransientNotAccepted)),
            Err(ReadError::new(None, IggyError::Unauthorized)),
            Err(ReadError::new(
                Some(2),
                IggyError::ConsumerGroupPartitionNotOwned(1, 2),
            )),
        ]));

        consume_reads(plugin_id, &mut messages, &metrics).await;

        assert_eq!(messages.calls, []);
        assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 4);
    }

    #[tokio::test]
    async fn given_an_abandon_that_fails_when_resuming_should_still_seek_the_partition() {
        const OPERATION: u64 = 7;
        let plugin_id = next_plugin_id();
        let mut messages = FakeMessages {
            abandon: Err(IggyError::FeatureUnavailable),
            ..FakeMessages::new(futures::stream::iter([Err(ReadError::new(
                Some(1),
                IggyError::FetchProgressUncertain(OPERATION),
            ))]))
        };

        consume_reads(plugin_id, &mut messages, &Arc::new(Metrics::init())).await;

        assert_eq!(
            messages.calls,
            [
                Recovery::Abandon(OPERATION),
                Recovery::Seek(1, PollingStrategy::next())
            ],
            "the seek still tries to resume the partition"
        );
    }

    #[tokio::test]
    async fn given_a_lost_fetch_of_two_partitions_when_resuming_should_warn_once_per_partition() {
        const OPERATION: u64 = 7;
        let plugin_id = next_plugin_id();
        let lost = |partition_id| {
            ReadError::new(
                Some(partition_id),
                IggyError::FetchProgressUncertain(OPERATION),
            )
        };
        let mut messages = FakeMessages::new(futures::stream::iter([Err(lost(1)), Err(lost(2))]));
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(Warnings(Arc::clone(&warnings))),
        );

        consume_reads(plugin_id, &mut messages, &Arc::new(Metrics::init())).await;

        assert_eq!(
            messages.calls,
            [
                Recovery::Abandon(OPERATION),
                Recovery::Seek(1, PollingStrategy::next()),
                Recovery::Abandon(OPERATION),
                Recovery::Seek(2, PollingStrategy::next()),
            ]
        );
        assert_eq!(
            warnings.load(Ordering::Relaxed),
            2,
            "the second abandon finds the operation freed by the first, which is no failure"
        );
    }

    const LOST_OFFSETS: RangeInclusive<u64> = 5..=6;

    /// The report of [`LOST_OFFSETS`] of `partition_id`, which a lost read committed.
    fn lost_range(partition_id: u32, skip: Option<PollingStrategy>) -> ReadError {
        const OPERATION: u64 = 7;
        let mut read_error = ReadError::new(
            Some(partition_id),
            IggyError::FetchProgressUncertain(OPERATION),
        );
        read_error.lost = Some(LOST_OFFSETS);
        read_error.skip = skip;
        read_error
    }

    #[tokio::test]
    async fn given_a_lost_range_when_consumed_should_seek_its_skip_without_an_abandon() {
        let plugin_id = next_plugin_id();
        let metrics = Arc::new(Metrics::init());
        let skip = PollingStrategy::offset(LOST_OFFSETS.end() + 1);
        let mut messages =
            FakeMessages::new(futures::stream::iter([Err(lost_range(1, Some(skip)))]));

        consume_reads(plugin_id, &mut messages, &metrics).await;

        assert_eq!(
            messages.calls,
            [Recovery::Seek(1, skip)],
            "the reader abandoned the operation, and the seek reads the batch after the range again"
        );
        assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 1);
    }

    #[tokio::test]
    async fn given_a_lost_range_when_the_seek_to_its_skip_fails_should_resume_at_next() {
        let plugin_id = next_plugin_id();
        let skip = PollingStrategy::offset(LOST_OFFSETS.end() + 1);
        let mut messages = FakeMessages {
            seek: Err(IggyError::Unauthorized),
            ..FakeMessages::new(futures::stream::iter([Err(lost_range(1, Some(skip)))]))
        };

        consume_reads(plugin_id, &mut messages, &Arc::new(Metrics::init())).await;

        assert_eq!(
            messages.calls,
            [
                Recovery::Seek(1, skip),
                Recovery::Seek(1, PollingStrategy::next())
            ],
            "a seek to `Next` stores nothing, so it resumes a partition that the reader stopped"
        );
    }

    #[tokio::test]
    async fn given_a_lost_range_without_a_skip_when_consumed_should_resume_at_next() {
        let plugin_id = next_plugin_id();
        let mut messages = FakeMessages::new(futures::stream::iter([Err(lost_range(1, None))]));

        consume_reads(plugin_id, &mut messages, &Arc::new(Metrics::init())).await;

        assert_eq!(messages.calls, [Recovery::Seek(1, PollingStrategy::next())]);
    }

    #[tokio::test]
    async fn given_mixed_payload_variants_when_batch_is_processed_should_split_into_runs() {
        let plugin_id = next_plugin_id();
        let (transform, messages) = split_batch();

        let timing = run(plugin_id, Schema::Json.decoder(), vec![transform], messages).await;
        let batches = captured(plugin_id);

        assert_eq!(timing.processed_count, 4, "no message may be lost");
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].metadata_schema, Schema::Text);
        assert_eq!(batches[0].offsets, vec![0, 1]);
        assert_eq!(batches[1].metadata_schema, Schema::Raw);
        assert_eq!(batches[1].offsets, vec![2]);
        assert_eq!(batches[2].metadata_schema, Schema::Text);
        assert_eq!(batches[2].offsets, vec![3]);
    }

    #[tokio::test]
    async fn given_a_failing_run_when_a_batch_is_split_should_debit_only_that_run() {
        let plugin_id = next_plugin_id();
        FAILING_SCHEMAS.insert(plugin_id, Schema::Raw);
        let (transform, messages) = split_batch();

        let (timing, metrics) = run_with(
            plugin_id,
            selectively_failing_consume,
            Schema::Json.decoder(),
            vec![transform],
            messages,
        )
        .await;
        let batches = captured(plugin_id);

        assert_eq!(timing.processed_count, 3, "only the failing run is lost");
        assert_eq!(timing.runs, 3);
        assert_eq!(batches.len(), 3, "a failing run does not stop later runs");
        assert_eq!(batches[2].offsets, vec![3]);
        assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 1);
        assert_eq!(metrics.get_sink_runs("test_sink"), 3);
    }

    #[tokio::test]
    async fn given_every_run_failing_when_a_batch_is_split_should_report_no_processed_messages() {
        let plugin_id = next_plugin_id();
        let (transform, messages) = split_batch();

        let (timing, metrics) = run_with(
            plugin_id,
            always_failing_consume,
            Schema::Json.decoder(),
            vec![transform],
            messages,
        )
        .await;

        assert_eq!(timing.processed_count, 0);
        assert_eq!(captured(plugin_id).len(), 3, "every run is still attempted");
        assert_eq!(
            metrics.get_errors("test_sink", ConnectorType::Sink),
            3,
            "one error per failed run"
        );
    }

    /// A message whose user headers pass the wire check but carry the unknown kind code 99,
    /// which the domain decode rejects.
    fn message_with_unknown_header_kind(offset: u64) -> IggyMessage {
        let headers = vec![99, 1, 0, 0, 0, b'a', 2, 1, 0, 0, 0, b'b'];
        with_raw_user_headers(test_message(offset, br#"{"id":1}"#.to_vec()), headers)
    }

    /// A message whose user headers fail the wire check: kind code 0 is reserved.
    fn message_with_malformed_headers(offset: u64) -> IggyMessage {
        with_raw_user_headers(test_message(offset, br#"{"id":1}"#.to_vec()), vec![0])
    }

    fn with_raw_user_headers(mut message: IggyMessage, headers: Vec<u8>) -> IggyMessage {
        message.header.user_headers_length = u32::try_from(headers.len()).unwrap();
        message.user_headers = Some(headers.into());
        message
    }

    fn valid_headers() -> BTreeMap<HeaderKey, HeaderValue> {
        BTreeMap::from([(
            HeaderKey::try_from("a").expect("valid key"),
            HeaderValue::try_from("b").expect("valid value"),
        )])
    }

    fn message_with_valid_headers(offset: u64) -> IggyMessage {
        let mut message = IggyMessage::builder()
            .id(u128::from(offset) + 1)
            .payload(Bytes::from_static(br#"{"id":1}"#))
            .user_headers(valid_headers())
            .build()
            .expect("valid message");
        message.header.offset = offset;
        message
    }

    /// The user headers that the stub sink received, one entry per message.
    fn delivered_headers(batch: &ConsumedBatch) -> Vec<Option<BTreeMap<HeaderKey, HeaderValue>>> {
        batch
            .headers
            .iter()
            .map(|bytes| {
                (!bytes.is_empty())
                    .then(|| postcard::from_bytes(bytes).expect("headers deserialize"))
            })
            .collect()
    }

    fn undecodable_header_batch() -> Vec<IggyMessage> {
        vec![
            message_with_valid_headers(0),
            message_with_unknown_header_kind(1),
            message_with_malformed_headers(2),
        ]
    }

    #[tokio::test]
    async fn given_undecodable_user_headers_when_processed_should_deliver_without_them_and_count() {
        for policy in [
            BatchPolicy::AtMostOnce,
            BatchPolicy::AtLeastOnce(InvalidMessages::Skip),
        ] {
            let plugin_id = next_plugin_id();

            let (timing, metrics) = run_with_policy(
                plugin_id,
                capturing_consume,
                Schema::Json.decoder(),
                Vec::new(),
                undecodable_header_batch(),
                policy,
            )
            .await;
            let batches = captured(plugin_id);

            assert_eq!(timing.failure, None, "{policy:?}");
            assert_eq!(batches.len(), 1, "{policy:?}");
            assert_eq!(batches[0].offsets, vec![0, 1, 2], "{policy:?}");
            assert_eq!(
                delivered_headers(&batches[0]),
                vec![Some(valid_headers()), None, None],
                "{policy:?}"
            );
            assert_eq!(
                metrics.get_errors("test_sink", ConnectorType::Sink),
                2,
                "{policy:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_undecodable_headers_and_payload_when_processed_should_count_one_error() {
        let plugin_id = next_plugin_id();
        let mut message = message_with_unknown_header_kind(0);
        message.payload = Bytes::from_static(b"not json");
        message.header.payload_length = u32::try_from(message.payload.len()).unwrap();

        let (_, metrics) = run_with(
            plugin_id,
            capturing_consume,
            Schema::Json.decoder(),
            Vec::new(),
            vec![message],
        )
        .await;

        assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 1);
        assert_eq!(captured(plugin_id)[0].offsets, [] as [u64; 0]);
    }

    #[tokio::test]
    async fn given_undecodable_user_headers_when_policy_stops_should_end_the_batch_at_the_message()
    {
        // Each batch has its first undecodable message at offset 1: an unknown kind code,
        // then headers that fail the wire check.
        for messages in [
            undecodable_header_batch(),
            vec![
                test_message(0, br#"{"id":1}"#.to_vec()),
                message_with_malformed_headers(1),
            ],
        ] {
            let plugin_id = next_plugin_id();

            let (timing, metrics) = run_with_policy(
                plugin_id,
                capturing_consume,
                Schema::Json.decoder(),
                Vec::new(),
                messages,
                BatchPolicy::AtLeastOnce(InvalidMessages::Stop),
            )
            .await;

            let failure = timing.failure.expect("the batch must stop");
            assert_eq!(failure.offset, 1);
            assert!(captured(plugin_id).is_empty(), "nothing reaches the plugin");
            assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 1);
        }
    }

    #[tokio::test]
    async fn given_a_batch_that_lost_every_message_when_processed_should_still_be_one_run() {
        let plugin_id = next_plugin_id();
        let messages = (0..3)
            .map(|offset| test_message(offset, br#"{"id":1}"#.to_vec()))
            .collect();

        let timing = run(
            plugin_id,
            Schema::Json.decoder(),
            vec![Arc::new(DroppingTransform)],
            messages,
        )
        .await;
        let batches = captured(plugin_id);

        assert_eq!(timing.processed_count, 0);
        assert_eq!(timing.runs, 1, "an empty batch is still one FFI call");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].offsets, [] as [u64; 0]);
        // Nothing is left to read a variant from, so the run carries the
        // stream's configured schema rather than a payload's.
        assert_eq!(batches[0].metadata_schema, Schema::Json);
    }

    #[tokio::test]
    async fn given_a_uniform_batch_when_batch_is_processed_should_count_one_run() {
        let plugin_id = next_plugin_id();
        let messages = (0..3)
            .map(|offset| test_message(offset, br#"{"id":1}"#.to_vec()))
            .collect();

        let (timing, metrics) = run_with(
            plugin_id,
            capturing_consume,
            Schema::Json.decoder(),
            Vec::new(),
            messages,
        )
        .await;

        assert_eq!(timing.runs, 1);
        assert_eq!(metrics.get_sink_runs("test_sink"), 1);
        assert_eq!(captured(plugin_id).len(), 1);
    }

    #[tokio::test]
    async fn given_no_surviving_messages_when_batch_is_processed_should_still_call_the_sink_once() {
        let plugin_id = next_plugin_id();
        // An Avro decoder, so the fallback tag cannot be confused with
        // `Schema::default()`.
        let decoder = Arc::new(
            AvroStreamDecoder::try_new(AvroConfig {
                schema_json: Some(avro_schema().canonical_form()),
                ..AvroConfig::default()
            })
            .expect("failed to build the Avro decoder"),
        );
        let messages = vec![test_message(0, b"not an avro datum".to_vec())];

        let timing = run(plugin_id, decoder, Vec::new(), messages).await;
        let batches = captured(plugin_id);

        assert_eq!(timing.processed_count, 0);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].offsets, [] as [u64; 0]);
        // Nothing survived to read a tag from, so the stream's configured
        // schema stands in.
        assert_eq!(batches[0].metadata_schema, Schema::Avro);
    }

    #[tokio::test]
    async fn given_a_proto_convert_transform_when_a_batch_mixes_variants_should_split_into_runs() {
        // `ProtoConvert` encodes a top-level object against its descriptor and
        // falls back to proto text for anything else, so one configured
        // instance returns `Raw` for one message and `Proto` for the next.
        let plugin_id = next_plugin_id();
        let descriptor = protox_parse::parse(
            "record.proto",
            r#"syntax = "proto3";
            message StringRecord {
                string first = 1;
            }"#,
        )
        .expect("test schema must parse");
        let transform = Arc::new(ProtoConvert::new(ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Proto,
            message_type: Some("StringRecord".to_owned()),
            descriptor_set: Some(
                prost_types::FileDescriptorSet {
                    file: vec![descriptor],
                }
                .encode_to_vec(),
            ),
            ..ProtoConvertConfig::default()
        }));
        let messages = vec![
            test_message(0, br#"{"first":"encoded"}"#.to_vec()),
            test_message(1, br"[1,2,3]".to_vec()),
            test_message(2, br#"{"first":"encoded"}"#.to_vec()),
        ];

        let timing = run(plugin_id, Schema::Json.decoder(), vec![transform], messages).await;
        let batches = captured(plugin_id);

        assert_eq!(timing.processed_count, 3, "no message may be lost");
        assert_eq!(
            batches.len(),
            3,
            "each variant change starts a new FFI call"
        );
        assert_eq!(batches[0].metadata_schema, Schema::Raw);
        assert_eq!(batches[0].offsets, vec![0]);
        assert_eq!(batches[1].metadata_schema, Schema::Proto);
        assert_eq!(batches[1].offsets, vec![1]);
        assert_eq!(batches[2].metadata_schema, Schema::Raw);
        assert_eq!(batches[2].offsets, vec![2]);

        // The tag has to survive the trip back, or the sink sees a variant the
        // transform never produced.
        let rebuilt =
            Payload::try_from_schema(batches[1].messages_schema, batches[1].payloads[0].clone())
                .expect("the proto run must rebuild");
        assert_eq!(rebuilt.schema(), Schema::Proto);
    }

    #[test]
    fn given_max_wait_and_min_count_when_building_poll_options_should_wait_for_a_batch() {
        let unset = poll_options(
            &StreamConsumerConfig::default(),
            DeliveryGuarantee::AtMostOnce,
        )
        .expect("defaults are valid");
        assert_eq!(
            unset,
            PollOptions {
                count: DEFAULT_BATCH_LENGTH,
                commit: CommitPolicy::OnRead,
                ..PollOptions::wait(IggyDuration::ONE_SECOND)
            }
        );

        let stream = StreamConsumerConfig {
            batch_length: Some(2000),
            max_wait: Some("30s".to_owned()),
            min_count: Some(500),
            ..StreamConsumerConfig::default()
        };
        let options =
            poll_options(&stream, DeliveryGuarantee::AtMostOnce).expect("a 30 s wait is valid");

        assert_eq!(options.count, 2000);
        assert_eq!(options.max_wait.get_duration(), Duration::from_secs(30));
        assert_eq!(options.min_count, 500);
        assert_eq!(options.commit, CommitPolicy::OnRead);
        assert_eq!(options.validate(), Ok(()));
    }

    #[test]
    fn given_a_zero_max_wait_when_building_poll_options_should_refuse_it() {
        for max_wait in ["0", "unlimited"] {
            let stream = StreamConsumerConfig {
                max_wait: Some(max_wait.to_owned()),
                ..StreamConsumerConfig::default()
            };
            assert!(
                matches!(
                    poll_options(&stream, DeliveryGuarantee::AtMostOnce),
                    Err(RuntimeError::InvalidConfiguration(_))
                ),
                "max_wait {max_wait} would poll an idle topic constantly"
            );
        }
    }

    #[test]
    fn given_a_delivery_guarantee_when_building_poll_options_should_store_on_read_only_at_most_once()
     {
        let stream = StreamConsumerConfig::default();

        let at_most_once =
            poll_options(&stream, DeliveryGuarantee::AtMostOnce).expect("defaults are valid");
        let at_least_once =
            poll_options(&stream, DeliveryGuarantee::AtLeastOnce).expect("defaults are valid");

        assert_eq!(at_most_once.commit, CommitPolicy::OnRead);
        assert_eq!(at_least_once.commit, CommitPolicy::Manual);
    }

    #[test]
    fn given_a_poll_interval_when_building_poll_options_should_refuse_it() {
        let stream = StreamConsumerConfig {
            stream: "orders".to_owned(),
            poll_interval: Some("3s".to_owned()),
            max_wait: Some("3s".to_owned()),
            min_count: Some(500),
            ..StreamConsumerConfig::default()
        };

        let error = poll_options(&stream, DeliveryGuarantee::AtMostOnce)
            .expect_err("poll_interval is no longer supported");

        assert!(
            matches!(&error, RuntimeError::UnsupportedPollInterval(name) if name == "orders"),
            "unexpected error: {error}"
        );
        let message = error.to_string();
        assert!(
            message.contains("max_wait") && message.contains("min_count"),
            "the error must name the settings that replace poll_interval, got: {message}"
        );
    }
}
