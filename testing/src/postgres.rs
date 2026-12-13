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

use integration::harness::TestBinaryError;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Pool, Postgres};

use crate::unique_container_name;
use testcontainers_modules::{
    postgres,
    testcontainers::{ContainerAsync, ContainerRequest, ImageExt, runners::AsyncRunner},
};

/// Container port mapped to the host for database clients.
pub const POSTGRES_PORT: u16 = 5432;
/// Maximum checks while waiting for rows to arrive.
pub const DEFAULT_POLL_ATTEMPTS: usize = 100;
/// Milliseconds between checks for delivered rows.
pub const DEFAULT_POLL_INTERVAL_MS: u64 = 50;

/// Runtime override for the sink database connection URL.
pub const ENV_SINK_CONNECTION_STRING: &str =
    "IGGY_CONNECTORS_SINK_POSTGRES_PLUGIN_CONFIG_CONNECTION_STRING";
/// Runtime override for the sink table to receive messages.
pub const ENV_SINK_TARGET_TABLE: &str = "IGGY_CONNECTORS_SINK_POSTGRES_PLUGIN_CONFIG_TARGET_TABLE";
/// Runtime override for the sink payload encoding.
pub const ENV_SINK_PAYLOAD_FORMAT: &str =
    "IGGY_CONNECTORS_SINK_POSTGRES_PLUGIN_CONFIG_PAYLOAD_FORMAT";
/// Runtime override for the sink first Iggy stream name.
pub const ENV_SINK_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SINK_POSTGRES_STREAMS_0_STREAM";
/// Runtime override for the sink input topics on the first stream.
pub const ENV_SINK_STREAMS_0_TOPICS: &str = "IGGY_CONNECTORS_SINK_POSTGRES_STREAMS_0_TOPICS";
/// Runtime override for the sink message schema for the first stream.
pub const ENV_SINK_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SINK_POSTGRES_STREAMS_0_SCHEMA";
/// Runtime override for the sink consumer group for the first stream.
pub const ENV_SINK_STREAMS_0_CONSUMER_GROUP: &str =
    "IGGY_CONNECTORS_SINK_POSTGRES_STREAMS_0_CONSUMER_GROUP";
/// Runtime override for the sink shared library path.
pub const ENV_SINK_PATH: &str = "IGGY_CONNECTORS_SINK_POSTGRES_PATH";

/// Runtime override for the source database connection URL.
pub const ENV_SOURCE_CONNECTION_STRING: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_CONNECTION_STRING";
/// Runtime override for the source tables to read.
pub const ENV_SOURCE_TABLES: &str = "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_TABLES";
/// Runtime override for the source polling cursor column.
pub const ENV_SOURCE_TRACKING_COLUMN: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_TRACKING_COLUMN";
/// Runtime override for the source first Iggy stream name.
pub const ENV_SOURCE_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SOURCE_POSTGRES_STREAMS_0_STREAM";
/// Runtime override for the source output topic on the first stream.
pub const ENV_SOURCE_STREAMS_0_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_POSTGRES_STREAMS_0_TOPIC";
/// Runtime override for the source message schema for the first stream.
pub const ENV_SOURCE_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_POSTGRES_STREAMS_0_SCHEMA";
/// Runtime override for the source delay between queries.
pub const ENV_SOURCE_POLL_INTERVAL: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_POLL_INTERVAL";
/// Runtime override for the source shared library path.
pub const ENV_SOURCE_PATH: &str = "IGGY_CONNECTORS_SOURCE_POSTGRES_PATH";
/// Runtime override for the source column containing the message body.
pub const ENV_SOURCE_PAYLOAD_COLUMN: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_PAYLOAD_COLUMN";
/// Runtime override for the source payload encoding.
pub const ENV_SOURCE_PAYLOAD_FORMAT: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_PAYLOAD_FORMAT";
/// Runtime override for the source deletion of acknowledged rows.
pub const ENV_SOURCE_DELETE_AFTER_READ: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_DELETE_AFTER_READ";
/// Runtime override for the source column identifying rows for cleanup.
pub const ENV_SOURCE_PRIMARY_KEY_COLUMN: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_PRIMARY_KEY_COLUMN";
/// Runtime override for the source flag marking acknowledged rows.
pub const ENV_SOURCE_PROCESSED_COLUMN: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_PROCESSED_COLUMN";
/// Runtime override for the source message metadata fields.
pub const ENV_SOURCE_INCLUDE_METADATA: &str =
    "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_INCLUDE_METADATA";
/// Runtime override for the source polling or replication mode.
pub const ENV_SOURCE_MODE: &str = "IGGY_CONNECTORS_SOURCE_POSTGRES_PLUGIN_CONFIG_MODE";

/// Iggy stream shared by the fixture and its connector.
pub const DEFAULT_TEST_STREAM: &str = "test_stream";
/// Topic where the fixture exchanges messages with the connector.
pub const DEFAULT_TEST_TOPIC: &str = "test_topic";
/// Table populated by the default sink configuration.
pub const DEFAULT_SINK_TABLE: &str = "iggy_messages";

/// Payload format for sink connector.
#[derive(Debug, Clone, Copy, Default)]
pub enum SinkPayloadFormat {
    /// Store the payload as binary data.
    #[default]
    Bytea,
    /// Store the decoded JSON document.
    Json,
}

/// Schema format for message encoding.
#[derive(Debug, Clone, Copy, Default)]
pub enum SinkSchema {
    /// Decode each message as JSON.
    #[default]
    Json,
    /// Deliver bytes without JSON decoding.
    Raw,
}

/// Trait for PostgreSQL fixtures with common container operations.
pub trait PostgresOps: Sync {
    /// Access the database owned by this fixture.
    fn container(&self) -> &PostgresContainer;

    /// Connect to the database through the mapped host port.
    fn create_pool(
        &self,
    ) -> impl std::future::Future<Output = Result<Pool<Postgres>, TestBinaryError>> + Send {
        self.container().create_pool()
    }
}

/// Extension of `PostgresOps` for source fixtures that operate on a specific table.
pub trait PostgresSourceOps: PostgresOps {
    /// Return the table used for source queries.
    fn table_name(&self) -> &str;

    /// Read the number of rows remaining after connector cleanup.
    fn count_rows<'a>(
        &'a self,
        pool: &'a Pool<Postgres>,
    ) -> impl std::future::Future<Output = i64> + Send + 'a {
        async move {
            let query = format!("SELECT COUNT(*) FROM {}", self.table_name());
            let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query))
                .fetch_one(pool)
                .await
                .unwrap_or_else(|e| panic!("Failed to count rows: {e}"));
            count.0
        }
    }
}

/// Base container management for PostgreSQL fixtures.
pub struct PostgresContainer {
    _container: ContainerAsync<postgres::Postgres>,
    /// Connection URL for clients running on the host.
    pub connection_string: String,
}

impl PostgresContainer {
    /// Start a PostgreSQL container.
    ///
    /// # Errors
    /// Returns an error if startup or port discovery fails.
    pub async fn start() -> Result<Self, TestBinaryError> {
        Self::start_with_image(postgres::Postgres::default().into()).await
    }

    /// Start a PostgreSQL container with `pgvector`.
    ///
    /// # Errors
    /// Returns an error if startup or port discovery fails.
    pub async fn start_with_pgvector() -> Result<Self, TestBinaryError> {
        Self::start_with_image(
            postgres::Postgres::default()
                .with_name("pgvector/pgvector")
                .with_tag("0.8.7-pg16-trixie")
                .with_cmd(["-c", "wal_level=logical"]),
        )
        .await
    }

    /// Start a PostgreSQL container with logical replication enabled.
    ///
    /// # Errors
    /// Returns an error if startup or port discovery fails.
    pub async fn start_with_logical_replication() -> Result<Self, TestBinaryError> {
        Self::start_with_image(postgres::Postgres::default().with_cmd([
            "-c",
            "wal_level=logical",
            "-c",
            "fsync=off",
        ]))
        .await
    }

    async fn start_with_image(
        image: ContainerRequest<postgres::Postgres>,
    ) -> Result<Self, TestBinaryError> {
        let container = image
            .with_container_name(unique_container_name("postgres"))
            .start()
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "PostgresContainer".to_string(),
                message: format!("Failed to start container: {e}"),
            })?;

        let host_port = container
            .get_host_port_ipv4(POSTGRES_PORT)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "PostgresContainer".to_string(),
                message: format!("Failed to get port: {e}"),
            })?;

        let connection_string = format!("postgres://postgres:postgres@localhost:{host_port}");

        Ok(Self {
            _container: container,
            connection_string,
        })
    }

    /// Open a connection pool for direct fixture queries.
    ///
    /// # Errors
    /// Returns an error if the database cannot be reached.
    pub async fn create_pool(&self) -> Result<Pool<Postgres>, TestBinaryError> {
        PgPoolOptions::new()
            .max_connections(1)
            .connect(&self.connection_string)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "PostgresContainer".to_string(),
                message: format!("Failed to connect: {e}"),
            })
    }
}
