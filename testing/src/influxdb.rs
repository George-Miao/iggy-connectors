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

use crate::unique_container_name;
use integration::harness::TestBinaryError;
use reqwest_middleware::ClientWithMiddleware as HttpClient;
use reqwest_retry::RetryTransientMiddleware;
use reqwest_retry::policies::ExponentialBackoff;
use testcontainers_modules::testcontainers::core::wait::HttpWaitStrategy;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tracing::info;

const INFLUXDB_IMAGE: &str = "docker.io/library/influxdb";
const INFLUXDB_TAG: &str = "2.7-alpine";
const INFLUXDB_PORT: u16 = 8086;

/// Organization provisioned at container startup.
pub const INFLUXDB_ORG: &str = "iggy-test-org";
/// Bucket provisioned at container startup.
pub const INFLUXDB_BUCKET: &str = "iggy-test-bucket";
/// Token shared by the connector and fixture HTTP clients.
pub const INFLUXDB_TOKEN: &str = "iggy-test-secret-token";
const INFLUXDB_USERNAME: &str = "iggy-admin";
const INFLUXDB_PASSWORD: &str = "iggy-password";

/// Number of attempts to poll `/ping` before giving up.
pub const HEALTH_CHECK_ATTEMPTS: usize = 60;
/// Milliseconds between each `/ping` attempt.
pub const HEALTH_CHECK_INTERVAL_MS: u64 = 1_000;

/// Iggy stream shared by the fixture and its connector.
pub const DEFAULT_TEST_STREAM: &str = "test_stream";
/// Topic where the fixture exchanges messages with the connector.
pub const DEFAULT_TEST_TOPIC: &str = "test_topic";

// ── env-var keys injected into the connectors runtime ────────────────────────

/// Runtime override for the source server API version.
pub const ENV_SOURCE_VERSION: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_VERSION";
/// Runtime override for the sink server API version.
pub const ENV_SINK_VERSION: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_VERSION";

/// Runtime override for the source HTTP endpoint.
pub const ENV_SOURCE_URL: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_URL";
/// Runtime override for the source organization name.
pub const ENV_SOURCE_ORG: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_ORG";
/// Runtime override for the source API token.
pub const ENV_SOURCE_TOKEN: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_TOKEN";
/// Runtime override for the source query used to fetch records.
pub const ENV_SOURCE_QUERY: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_QUERY";
/// Runtime override for the source delay between queries.
pub const ENV_SOURCE_POLL_INTERVAL: &str =
    "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_POLL_INTERVAL";
/// Runtime override for the source maximum batch size.
pub const ENV_SOURCE_BATCH_SIZE: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_BATCH_SIZE";
/// Runtime override for the source first Iggy stream name.
pub const ENV_SOURCE_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_STREAMS_0_STREAM";
/// Runtime override for the source output topic on the first stream.
pub const ENV_SOURCE_STREAMS_0_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_STREAMS_0_TOPIC";
/// Runtime override for the source message schema for the first stream.
pub const ENV_SOURCE_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_STREAMS_0_SCHEMA";
/// Runtime override for the source shared library path.
pub const ENV_SOURCE_PATH: &str = "IGGY_CONNECTORS_SOURCE_INFLUXDB_PATH";

/// Runtime override for the sink HTTP endpoint.
pub const ENV_SINK_URL: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_URL";
/// Runtime override for the sink organization name.
pub const ENV_SINK_ORG: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_ORG";
/// Runtime override for the sink API token.
pub const ENV_SINK_TOKEN: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_TOKEN";
/// Runtime override for the sink bucket to receive line protocol writes.
pub const ENV_SINK_BUCKET: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_BUCKET";
/// Runtime override for the sink first Iggy stream name.
pub const ENV_SINK_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_STREAMS_0_STREAM";
/// Runtime override for the sink input topics on the first stream.
pub const ENV_SINK_STREAMS_0_TOPICS: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_STREAMS_0_TOPICS";
/// Runtime override for the sink message schema for the first stream.
pub const ENV_SINK_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_STREAMS_0_SCHEMA";
/// Runtime override for the sink consumer group for the first stream.
pub const ENV_SINK_STREAMS_0_CONSUMER_GROUP: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_STREAMS_0_CONSUMER_GROUP";
/// Runtime override for the sink shared library path.
pub const ENV_SINK_PATH: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PATH";
/// Runtime override for the sink payload encoding.
pub const ENV_SINK_PAYLOAD_FORMAT: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_PAYLOAD_FORMAT";
/// Runtime override for the sink line protocol timestamp precision.
pub const ENV_SINK_PRECISION: &str = "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_PRECISION";
/// Runtime override for the sink message metadata fields.
pub const ENV_SINK_INCLUDE_METADATA: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_INCLUDE_METADATA";
/// Runtime override for the sink message checksum field.
pub const ENV_SINK_INCLUDE_CHECKSUM: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_INCLUDE_CHECKSUM";
/// Runtime override for the sink original message timestamp field.
pub const ENV_SINK_INCLUDE_ORIGIN_TIMESTAMP: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_INCLUDE_ORIGIN_TIMESTAMP";
/// Runtime override for the sink stream name tag.
pub const ENV_SINK_INCLUDE_STREAM_TAG: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_INCLUDE_STREAM_TAG";
/// Runtime override for the sink topic name tag.
pub const ENV_SINK_INCLUDE_TOPIC_TAG: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_INCLUDE_TOPIC_TAG";
/// Runtime override for the sink partition ID tag.
pub const ENV_SINK_INCLUDE_PARTITION_TAG: &str =
    "IGGY_CONNECTORS_SINK_INFLUXDB_PLUGIN_CONFIG_INCLUDE_PARTITION_TAG";
/// Runtime override for the source payload encoding.
pub const ENV_SOURCE_PAYLOAD_FORMAT: &str =
    "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_PAYLOAD_FORMAT";
/// Runtime override for the source column containing the message body.
pub const ENV_SOURCE_PAYLOAD_COLUMN: &str =
    "IGGY_CONNECTORS_SOURCE_INFLUXDB_PLUGIN_CONFIG_PAYLOAD_COLUMN";

// ── Container ────────────────────────────────────────────────────────────────

/// Keeps the `InfluxDB` 2.x service available to the fixture.
pub struct InfluxDbContainer {
    _container: ContainerAsync<GenericImage>,
    /// HTTP endpoint reachable from the host.
    pub base_url: String,
}

impl InfluxDbContainer {
    /// Bring up `InfluxDB` 2.x for connector tests.
    ///
    /// # Errors
    /// Returns an error if the container cannot start or become ready.
    pub async fn start() -> Result<Self, TestBinaryError> {
        let container: ContainerAsync<GenericImage> =
            GenericImage::new(INFLUXDB_IMAGE, INFLUXDB_TAG)
                .with_exposed_port(INFLUXDB_PORT.tcp())
                .with_wait_for(WaitFor::http(
                    HttpWaitStrategy::new("/ping")
                        .with_port(INFLUXDB_PORT.tcp())
                        .with_expected_status_code(204u16),
                ))
                .with_mapped_port(0, INFLUXDB_PORT.tcp())
                .with_env_var("DOCKER_INFLUXDB_INIT_MODE", "setup")
                .with_env_var("DOCKER_INFLUXDB_INIT_USERNAME", INFLUXDB_USERNAME)
                .with_env_var("DOCKER_INFLUXDB_INIT_PASSWORD", INFLUXDB_PASSWORD)
                .with_env_var("DOCKER_INFLUXDB_INIT_ORG", INFLUXDB_ORG)
                .with_env_var("DOCKER_INFLUXDB_INIT_BUCKET", INFLUXDB_BUCKET)
                .with_env_var("DOCKER_INFLUXDB_INIT_ADMIN_TOKEN", INFLUXDB_TOKEN)
                .with_container_name(unique_container_name("influxdb"))
                .start()
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "InfluxDbContainer".to_string(),
                    message: format!("Failed to start container: {e}"),
                })?;

        let ports = container
            .ports()
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "InfluxDbContainer".to_string(),
                message: format!("Failed to get ports: {e}"),
            })?;
        let mapped_port = ports
            .map_to_host_port_ipv4(INFLUXDB_PORT)
            .or_else(|| ports.map_to_host_port_ipv6(INFLUXDB_PORT))
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "InfluxDbContainer".to_string(),
                message: "No mapping for InfluxDB port".to_string(),
            })?;

        let base_url = format!("http://localhost:{mapped_port}");
        info!("InfluxDB container available at {base_url}");

        Ok(Self {
            _container: container,
            base_url,
        })
    }
}

// ── HTTP client ───────────────────────────────────────────────────────────────

/// Build the HTTP client used by fixture requests.
///
/// # Panics
/// Panics if the HTTP transport cannot initialize.
#[must_use]
pub fn create_http_client() -> HttpClient {
    let retry_policy = ExponentialBackoff::builder().build_with_max_retries(3);
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .expect("Failed to build HTTP client");
    reqwest_middleware::ClientBuilder::new(client)
        .with(RetryTransientMiddleware::new_with_policy(retry_policy))
        .build()
}

// ── Shared InfluxDB operations ────────────────────────────────────────────────

/// Shared setup and verification queries for `InfluxDB` 2.x fixtures.
pub trait InfluxDbOps: Sync {
    /// Access the service backing this fixture.
    fn container(&self) -> &InfluxDbContainer;
    /// Borrow the client used for setup and verification requests.
    fn http_client(&self) -> &HttpClient;

    /// Write line-protocol lines into the test bucket.
    fn write_lines(
        &self,
        lines: &[&str],
    ) -> impl std::future::Future<Output = Result<(), TestBinaryError>> + Send {
        async move {
            let url = format!(
                "{}/api/v2/write?org={}&bucket={}&precision=ns",
                self.container().base_url,
                INFLUXDB_ORG,
                INFLUXDB_BUCKET,
            );
            let body = lines.join("\n");

            let response = self
                .http_client()
                .post(&url)
                .header("Authorization", format!("Token {INFLUXDB_TOKEN}"))
                .header("Content-Type", "text/plain; charset=utf-8")
                .body(body)
                .send()
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "InfluxDbOps".to_string(),
                    message: format!("Failed to write lines: {e}"),
                })?;

            let status = response.status();
            if !status.is_success() && status.as_u16() != 204 {
                let response_text = response.text().await.unwrap_or_default();
                return Err(TestBinaryError::FixtureSetup {
                    fixture_type: "InfluxDbOps".to_string(),
                    message: format!("Write error: status={status}, body={response_text}"),
                });
            }

            Ok(())
        }
    }

    /// Read the count returned by a Flux aggregation.
    fn query_count(
        &self,
        flux: &str,
    ) -> impl std::future::Future<Output = Result<usize, TestBinaryError>> + Send {
        async move {
            let url = format!(
                "{}/api/v2/query?org={}",
                self.container().base_url,
                INFLUXDB_ORG
            );
            let body = serde_json::json!({ "query": flux, "type": "flux" });

            let response = self
                .http_client()
                .post(&url)
                .header("Authorization", format!("Token {INFLUXDB_TOKEN}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/csv")
                .json(&body)
                .send()
                .await
                .map_err(|e| TestBinaryError::InvalidState {
                    message: format!("Failed to query InfluxDB: {e}"),
                })?;

            let text = response.text().await.unwrap_or_default();
            // InfluxDB annotated CSV format:
            //   - Annotation rows start with '#'
            //   - Header row starts with ',result,table,...'  (empty first field)
            //   - Data rows start with an empty annotation field, e.g. ',_result,0,...'
            //     where the THIRD field (index 2) is the numeric table index.
            //   - Empty lines separate tables
            // Count lines whose third CSV field is a non-negative integer (data rows).
            let count = text
                .lines()
                .filter(|l| {
                    let mut fields = l.splitn(4, ',');
                    let annotation = fields.next().unwrap_or("");
                    // Data rows have an empty first field (the annotation column)
                    if !annotation.is_empty() {
                        return false;
                    }
                    let _: Option<_> = fields.next(); // skip _result
                    let table = fields.next().unwrap_or("");
                    table.parse::<u64>().is_ok()
                })
                .count();
            Ok(count)
        }
    }
}
