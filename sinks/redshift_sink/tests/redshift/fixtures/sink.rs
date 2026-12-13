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

use std::{collections::HashMap, time::Duration};

use async_trait::async_trait;
use iggy_connector_redshift_sink::RedshiftSink;
use integration::harness::{TestBinaryError, TestFixture};
use s3::Bucket;
use sqlx::{Pool, Postgres};

use crate::fixtures::{
    PostgresContainer, RedshiftContainer,
    container::{
        AWS_IAM_ROLE, DEFAULT_POLL_ATTEMPTS, DEFAULT_POLL_INTERVAL_MS, DEFAULT_SINK_TABLE,
        DEFAULT_TEST_STREAM, DEFAULT_TEST_TOPIC, ENV_SINK_ARCHIVE, ENV_SINK_AWS_IAM_ROLE,
        ENV_SINK_CONNECTION_STRING, ENV_SINK_PATH, ENV_SINK_PAYLOAD_FORMAT, ENV_SINK_S3_BUCKET,
        ENV_SINK_S3_ENDPOINT, ENV_SINK_S3_PREFIX, ENV_SINK_STAGING_ACCESS_KEY,
        ENV_SINK_STAGING_REGION, ENV_SINK_STAGING_SECRET, ENV_SINK_STREAMS_0_CONSUMER_GROUP,
        ENV_SINK_STREAMS_0_SCHEMA, ENV_SINK_STREAMS_0_STREAM, ENV_SINK_STREAMS_0_TOPICS,
        ENV_SINK_TARGET_SCHEMA, ENV_SINK_TARGET_TABLE, STAGING_BUCKET, STAGING_PREFIX,
        STAGING_REGION, SinkPayloadFormat, SinkSchema,
    },
};
use iggy_connector_testing::{
    floci::{self, ACCESS_KEY, FlociContainer, SECRET_KEY},
    unique_container_name,
};

pub struct RedshiftSinkFixture {
    _floci: FlociContainer,
    redshift: RedshiftContainer,
    postgres: PostgresContainer,
    payload_format: SinkPayloadFormat,
    schema: SinkSchema,
    pub floci_endpoint: String,
}

impl RedshiftSinkFixture {
    pub fn create_sink(&self, schema: Option<&str>, table: &str) -> RedshiftSink {
        let config = serde_json::from_value(serde_json::json!({
            "connection_string": self.redshift_connection_string(),
            "target_schema": schema,
            "target_table": table,
            "include_metadata": false,
            "include_checksum": false,
            "include_origin_timestamp": false,
            "payload_format": "text",
            "aws_access_key_id": ACCESS_KEY,
            "aws_secret_access_key": SECRET_KEY,
            "aws_iam_role": AWS_IAM_ROLE,
            "s3_bucket": STAGING_BUCKET,
            "s3_prefix": STAGING_PREFIX,
            "s3_endpoint": self.floci_endpoint,
            "aws_region": STAGING_REGION
        }))
        .expect("Failed to deserialize sink configuration");
        RedshiftSink::new(1, config)
    }

    pub fn redshift_connection_string(&self) -> &str {
        &self.redshift.connection_string
    }

    /// Assertions read from here — never from `redshift`.
    pub async fn target_pool(&self) -> Result<sqlx::Pool<sqlx::Postgres>, TestBinaryError> {
        self.postgres.create_pool().await
    }

    /// Fetch rows from the sink table with polling until expected count is reached.
    ///
    /// Returns an error if the expected count is not reached within the poll attempts.
    pub async fn fetch_rows_as<T>(
        &self,
        pool: &Pool<Postgres>,
        query: &str,
        expected_count: usize,
    ) -> Result<Vec<T>, TestBinaryError>
    where
        T: Send + Unpin + for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow>,
    {
        let mut rows = Vec::new();
        for _ in 0..DEFAULT_POLL_ATTEMPTS {
            let result = sqlx::query_as::<_, T>(sqlx::AssertSqlSafe(query))
                .fetch_all(pool)
                .await;
            if let Ok(fetched) = result {
                rows = fetched;
                if rows.len() >= expected_count {
                    return Ok(rows);
                }
            } else if let Err(e) = result {
                tracing::error!("{e}");
            }

            tokio::time::sleep(Duration::from_millis(DEFAULT_POLL_INTERVAL_MS)).await;
        }

        Err(TestBinaryError::InvalidState {
            message: format!(
                "Expected {} rows but got {} after {} poll attempts",
                expected_count,
                rows.len(),
                DEFAULT_POLL_ATTEMPTS
            ),
        })
    }
}

impl RedshiftSinkFixture {
    async fn setup_with_case_sensitivity(case_sensitive: bool) -> Result<Self, TestBinaryError> {
        let postgres = PostgresContainer::start().await?;

        let floci_name = unique_container_name("floci-redshift");

        let floci = FlociContainer::start(None, &floci_name).await?;

        floci::create_bucket(&floci.endpoint, STAGING_BUCKET).await?;

        let redshift = RedshiftContainer::start_with_case_sensitivity(
            postgres.connection_string.clone(),
            floci.endpoint.clone(),
            case_sensitive,
        )
        .await?;

        Ok(Self {
            floci_endpoint: floci.endpoint.clone(),
            _floci: floci,
            redshift,
            postgres,
            payload_format: SinkPayloadFormat::default(),
            schema: SinkSchema::default(),
        })
    }
}

#[async_trait]
impl TestFixture for RedshiftSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Self::setup_with_case_sensitivity(false).await
    }

    fn connectors_runtime_envs(&self) -> std::collections::HashMap<String, String> {
        let mut envs = HashMap::new();

        envs.insert(
            ENV_SINK_CONNECTION_STRING.to_string(),
            self.redshift.connection_string.clone(),
        );
        envs.insert(
            ENV_SINK_TARGET_TABLE.to_string(),
            DEFAULT_SINK_TABLE.to_string(),
        );

        envs.insert(ENV_SINK_AWS_IAM_ROLE.to_string(), AWS_IAM_ROLE.to_string());

        envs.insert(
            ENV_SINK_STAGING_ACCESS_KEY.to_string(),
            ACCESS_KEY.to_string(),
        );

        envs.insert(ENV_SINK_STAGING_SECRET.to_string(), SECRET_KEY.to_string());

        envs.insert(ENV_SINK_S3_BUCKET.to_string(), STAGING_BUCKET.to_string());
        envs.insert(ENV_SINK_S3_PREFIX.to_string(), STAGING_PREFIX.to_string());

        envs.insert(
            ENV_SINK_S3_ENDPOINT.to_string(),
            self.floci_endpoint.clone(),
        );

        envs.insert(
            ENV_SINK_STAGING_REGION.to_string(),
            STAGING_REGION.to_string(),
        );

        envs.insert(
            ENV_SINK_STREAMS_0_STREAM.to_string(),
            DEFAULT_TEST_STREAM.to_string(),
        );
        envs.insert(
            ENV_SINK_STREAMS_0_TOPICS.to_string(),
            format!("[{DEFAULT_TEST_TOPIC}]"),
        );
        envs.insert(
            ENV_SINK_STREAMS_0_CONSUMER_GROUP.to_string(),
            "test".to_string(),
        );

        envs.insert(
            ENV_SINK_PATH.to_string(),
            "libiggy_connector_redshift_sink".to_string(),
        );

        let schema_str = match self.schema {
            SinkSchema::Json => "json",
            SinkSchema::Raw => "raw",
        };
        envs.insert(
            ENV_SINK_STREAMS_0_SCHEMA.to_string(),
            schema_str.to_string(),
        );

        let format_str = match self.payload_format {
            SinkPayloadFormat::Varbyte => "varbyte",
            SinkPayloadFormat::Text => "text",
        };
        envs.insert(ENV_SINK_PAYLOAD_FORMAT.to_string(), format_str.to_string());

        envs
    }
}

/// redshift sink fixture for bytea payload format.
pub struct RedshiftSinkVarbyteFixture {
    inner: RedshiftSinkFixture,
}

impl std::ops::Deref for RedshiftSinkVarbyteFixture {
    type Target = RedshiftSinkFixture;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for RedshiftSinkVarbyteFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let mut inner = RedshiftSinkFixture::setup_with_case_sensitivity(false).await?;
        inner.payload_format = SinkPayloadFormat::Varbyte;
        inner.schema = SinkSchema::Raw;
        Ok(Self { inner })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

/// redshift sink fixture for bytea payload format.
pub struct RedshiftSinkJsonFixture {
    inner: RedshiftSinkFixture,
}

impl std::ops::Deref for RedshiftSinkJsonFixture {
    type Target = RedshiftSinkFixture;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for RedshiftSinkJsonFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let mut inner = RedshiftSinkFixture::setup_with_case_sensitivity(false).await?;
        inner.payload_format = SinkPayloadFormat::Text;
        inner.schema = SinkSchema::Json;
        Ok(Self { inner })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

/// redshift sink fixture for bytea payload format.
pub struct RedshiftSinkNoArchiveFixture {
    inner: RedshiftSinkFixture,
    bucket: Box<Bucket>,
}

impl RedshiftSinkNoArchiveFixture {
    pub async fn confirm_empty_bucket(&self) -> Result<bool, TestBinaryError> {
        bucket_empty(&self.bucket).await
    }
}

impl std::ops::Deref for RedshiftSinkNoArchiveFixture {
    type Target = RedshiftSinkFixture;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for RedshiftSinkNoArchiveFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let postgres = PostgresContainer::start().await?;

        let floci_name = unique_container_name("floci-redshift");

        let floci = FlociContainer::start(None, &floci_name).await?;

        let bucket = floci::create_bucket(&floci.endpoint, STAGING_BUCKET).await?;

        let redshift =
            RedshiftContainer::start(postgres.connection_string.clone(), floci.endpoint.clone())
                .await?;

        Ok(Self {
            bucket,
            inner: RedshiftSinkFixture {
                floci_endpoint: floci.endpoint.clone(),
                _floci: floci,
                redshift,
                postgres,
                payload_format: SinkPayloadFormat::Text,
                schema: SinkSchema::Json,
            },
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();

        let schema_str = match self.schema {
            SinkSchema::Json => "json",
            SinkSchema::Raw => "raw",
        };
        envs.insert(
            ENV_SINK_STREAMS_0_SCHEMA.to_string(),
            schema_str.to_string(),
        );

        envs.insert(ENV_SINK_ARCHIVE.to_string(), false.to_string());

        let format_str = match self.payload_format {
            SinkPayloadFormat::Varbyte => "varbyte",
            SinkPayloadFormat::Text => "text",
        };

        envs.insert(ENV_SINK_PAYLOAD_FORMAT.to_string(), format_str.to_string());

        envs
    }
}

pub struct RedshiftSinkIdentifierFixture<const CASE_SENSITIVE: bool, const EXPLICIT_SCHEMA: bool> {
    inner: RedshiftSinkFixture,
}

impl<const CASE_SENSITIVE: bool, const EXPLICIT_SCHEMA: bool>
    RedshiftSinkIdentifierFixture<CASE_SENSITIVE, EXPLICIT_SCHEMA>
{
    pub const fn schema_name() -> &'static str {
        match (EXPLICIT_SCHEMA, CASE_SENSITIVE) {
            (false, _) => "connection_schema",
            (true, true) => "Connector_Schema",
            (true, false) => "connector_schema",
        }
    }

    pub const fn table_name() -> &'static str {
        if CASE_SENSITIVE {
            "Events'O\"Brien"
        } else {
            "events'o\"brien"
        }
    }

    pub fn qualified_table(staging: bool) -> String {
        let prefix = if staging { "staging_" } else { "" };
        format!(
            "\"{}\".\"{prefix}{}\"",
            Self::schema_name(),
            Self::table_name().replace('"', "\"\"")
        )
    }
}

impl<const CASE_SENSITIVE: bool, const EXPLICIT_SCHEMA: bool> std::ops::Deref
    for RedshiftSinkIdentifierFixture<CASE_SENSITIVE, EXPLICIT_SCHEMA>
{
    type Target = RedshiftSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl<const CASE_SENSITIVE: bool, const EXPLICIT_SCHEMA: bool> TestFixture
    for RedshiftSinkIdentifierFixture<CASE_SENSITIVE, EXPLICIT_SCHEMA>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let mut inner = RedshiftSinkFixture::setup_with_case_sensitivity(CASE_SENSITIVE).await?;
        inner.payload_format = SinkPayloadFormat::Text;
        let fixture = Self { inner };
        let pool = fixture.target_pool().await?;
        let schema_sql = format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", Self::schema_name());
        sqlx::query(sqlx::AssertSqlSafe(schema_sql))
            .execute(&pool)
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "RedshiftSinkIdentifierFixture".to_string(),
                message: error.to_string(),
            })?;
        if !EXPLICIT_SCHEMA {
            sqlx::query("ALTER ROLE postgres SET search_path TO connection_schema, public")
                .execute(&pool)
                .await
                .map_err(|error| TestBinaryError::FixtureSetup {
                    fixture_type: "RedshiftSinkIdentifierFixture".to_string(),
                    message: error.to_string(),
                })?;
        }
        Ok(fixture)
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_TARGET_TABLE.to_string(),
            "Events'O\"Brien".to_string(),
        );
        if EXPLICIT_SCHEMA {
            envs.insert(
                ENV_SINK_TARGET_SCHEMA.to_string(),
                "Connector_Schema".to_string(),
            );
        }
        envs
    }
}

pub type RedshiftSinkDefaultSchemaFixture = RedshiftSinkIdentifierFixture<false, false>;
pub type RedshiftSinkFoldedFixture = RedshiftSinkIdentifierFixture<false, true>;
pub type RedshiftSinkCaseSensitiveFixture = RedshiftSinkIdentifierFixture<true, true>;

async fn bucket_empty(bucket: &Bucket) -> Result<bool, TestBinaryError> {
    for _ in 0..DEFAULT_POLL_ATTEMPTS {
        let listings = bucket.list(String::new(), None).await.map_err(|error| {
            TestBinaryError::InvalidState {
                message: format!("Failed to list staging bucket: {error}"),
            }
        })?;
        if listings.iter().all(|listing| listing.contents.is_empty()) {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(DEFAULT_POLL_INTERVAL_MS)).await;
    }
    Ok(false)
}
