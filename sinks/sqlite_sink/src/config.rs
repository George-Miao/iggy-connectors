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

use iggy_connector_sdk::Error;
use serde::Deserialize;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

const DEFAULT_BATCH_SIZE: NonZeroU32 = NonZeroU32::new(100).unwrap();
const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Destination, transaction and payload options for the SQLite sink.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawSqliteSinkConfig")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "These settings are independent switches"
)]
pub struct SqliteSinkConfig {
    /// File to open for the lifetime of the sink.
    pub database_path: DatabasePath,
    /// Destination table, treated as a single identifier.
    pub target_table: TableName,

    /// SQLite journal mode. If omitted, keep the database's current mode.
    pub journal_mode: Option<JournalMode>,
    /// SQLite synchronous level. If omitted, use SQLite's initial level for the connection.
    pub synchronous: Option<Synchronous>,
    /// SQLite timeout for each locking event. Defaults to five seconds.
    pub busy_timeout: BusyTimeout,

    /// Database and table creation policy. Defaults to `CreationPolicy::ExistingOnly`.
    pub creation: CreationPolicy,
    /// Store the message offset, timestamp, stream, topic, and partition. Defaults to true.
    pub include_metadata: bool,
    /// Store the checksum as a signed 64-bit integer. Defaults to true.
    pub include_checksum: bool,
    /// Store the origin timestamp in microseconds since the Unix epoch. Defaults to true.
    pub include_origin_timestamp: bool,
    /// Store raw bytes by default, or store JSON or UTF-8 as text.
    pub payload_format: PayloadFormat,
    /// Log each call's write count at info level instead of debug. Defaults to false.
    pub verbose_logging: bool,
    /// Log SQL statements. Defaults to false.
    pub sql_logging: bool,

    /// Maximum messages per transaction. Defaults to 100 and must be positive.
    pub batch_size: NonZeroUsize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSqliteSinkConfig {
    database_path: DatabasePath,
    target_table: TableName,

    journal_mode: Option<JournalMode>,
    synchronous: Option<Synchronous>,
    busy_timeout: Option<BusyTimeout>,

    auto_create_db: Option<bool>,
    auto_create_table: Option<bool>,
    include_metadata: Option<bool>,
    include_checksum: Option<bool>,
    include_origin_timestamp: Option<bool>,
    payload_format: Option<PayloadFormat>,
    verbose_logging: Option<bool>,
    sql_logging: Option<bool>,

    batch_size: Option<NonZeroU32>,
}

impl TryFrom<RawSqliteSinkConfig> for SqliteSinkConfig {
    type Error = Error;

    fn try_from(raw: RawSqliteSinkConfig) -> Result<Self, Error> {
        let creation = CreationPolicy::from_flags(
            raw.auto_create_db.unwrap_or(false),
            raw.auto_create_table.unwrap_or(false),
        )?;

        let batch_size = raw.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
        let batch_size = NonZeroUsize::try_from(batch_size).map_err(|_| {
            Error::InvalidConfigValue("SQLite batch_size exceeds the supported range".to_owned())
        })?;

        Ok(Self {
            database_path: raw.database_path,
            target_table: raw.target_table,
            journal_mode: raw.journal_mode,
            synchronous: raw.synchronous,
            busy_timeout: raw.busy_timeout.unwrap_or_default(),
            creation,
            include_metadata: raw.include_metadata.unwrap_or(true),
            include_checksum: raw.include_checksum.unwrap_or(true),
            include_origin_timestamp: raw.include_origin_timestamp.unwrap_or(true),
            payload_format: raw.payload_format.unwrap_or_default(),
            verbose_logging: raw.verbose_logging.unwrap_or(false),
            sql_logging: raw.sql_logging.unwrap_or(false),
            batch_size,
        })
    }
}

/// A persistent file path that excludes SQLite URIs and in-memory databases.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "PathBuf")]
pub struct DatabasePath(PathBuf);

impl TryFrom<PathBuf> for DatabasePath {
    type Error = Error;

    fn try_from(path: PathBuf) -> Result<Self, Error> {
        let name = path.as_os_str();
        // Bundled SQLite is built with SQLITE_USE_URI, so it reads a `file:` name as a URI
        // whatever the open flags say. This check is the only guard.
        if name.is_empty() || name == ":memory:" || name.as_encoded_bytes().starts_with(b"file:") {
            return Err(Error::InvalidConfigValue(
                "database_path must be a persistent SQLite file path".to_owned(),
            ));
        }

        Ok(Self(path))
    }
}

impl DatabasePath {
    pub(super) fn as_path(&self) -> &Path {
        &self.0
    }
}

/// A nonempty SQLite table identifier without NUL characters.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct TableName(String);

impl TryFrom<String> for TableName {
    type Error = Error;

    fn try_from(name: String) -> Result<Self, Error> {
        if name.is_empty() || name.contains('\0') {
            return Err(Error::InvalidConfigValue(
                "target_table must be nonempty and contain no NUL characters".to_owned(),
            ));
        }

        Ok(Self(name))
    }
}

impl TableName {
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }

    pub(super) fn quoted(&self) -> String {
        let escaped = self.0.replace('"', "\"\"");
        format!("\"{escaped}\"")
    }
}

/// SQLite transaction journal mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalMode {
    /// Delete the rollback journal after each commit.
    Delete,
    /// Use a write-ahead log.
    Wal,
}

impl JournalMode {
    pub(super) const fn pragma_value(self) -> &'static str {
        match self {
            Self::Delete => "delete",
            Self::Wal => "wal",
        }
    }
}

/// SQLite synchronization policy for writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Synchronous {
    /// Use the normal synchronization points for the journal mode.
    Normal,
    /// Request full synchronization at commit.
    Full,
    /// Also sync the directory after deletion of the rollback journal.
    Extra,
}

impl Synchronous {
    pub(super) const fn pragma_value(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Full => "full",
            Self::Extra => "extra",
        }
    }
}

/// Lock wait time in whole milliseconds within SQLite's signed 32-bit range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct BusyTimeout(Duration);

impl TryFrom<String> for BusyTimeout {
    type Error = Error;

    fn try_from(raw: String) -> Result<Self, Error> {
        let timeout = humantime::parse_duration(&raw).map_err(|error| {
            Error::InvalidConfigValue(format!("Invalid SQLite busy_timeout '{raw}': {error}"))
        })?;

        Self::try_from(timeout)
    }
}

impl TryFrom<Duration> for BusyTimeout {
    type Error = Error;

    fn try_from(timeout: Duration) -> Result<Self, Error> {
        let millis = i32::try_from(timeout.as_millis()).map_err(|_| {
            Error::InvalidConfigValue(
                "SQLite busy_timeout exceeds the supported millisecond range".to_owned(),
            )
        })?;

        Ok(Self(Duration::from_millis(millis.cast_unsigned().into())))
    }
}

impl Default for BusyTimeout {
    fn default() -> Self {
        Self(DEFAULT_BUSY_TIMEOUT)
    }
}

impl BusyTimeout {
    pub(super) const fn duration(self) -> Duration {
        self.0
    }
}

/// Resources the sink can create when it opens the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CreationPolicy {
    /// Require both the database and table to exist.
    #[default]
    ExistingOnly,
    /// Create the table in an existing database if necessary.
    CreateTable,
    /// Create either the database or table if absent.
    CreateDbAndTable,
}

impl CreationPolicy {
    pub(super) const fn creates_database(self) -> bool {
        match self {
            Self::CreateDbAndTable => true,
            Self::ExistingOnly | Self::CreateTable => false,
        }
    }

    fn from_flags(auto_create_db: bool, auto_create_table: bool) -> Result<Self, Error> {
        match (auto_create_db, auto_create_table) {
            (false, false) => Ok(Self::ExistingOnly),
            (false, true) => Ok(Self::CreateTable),
            (true, true) => Ok(Self::CreateDbAndTable),
            (true, false) => Err(Error::InvalidConfigValue(
                "auto_create_db = true requires auto_create_table = true".to_owned(),
            )),
        }
    }
}

/// Representation of the message payload in SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadFormat {
    /// Store the raw bytes.
    #[default]
    Blob,
    /// Store a JSON document as text.
    Json,
    /// Store UTF-8 text.
    Text,
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "Each case deserializes a separate configuration"
)]
mod tests {
    use super::*;

    #[test]
    fn given_ephemeral_database_path_when_parsing_config_should_reject_it() {
        for path in ["", ":memory:", "file::memory:?cache=shared"] {
            let config = serde_json::json!({"database_path": path, "target_table": "messages"});
            let error = serde_json::from_value::<SqliteSinkConfig>(config).unwrap_err();
            assert!(error.to_string().contains("database_path"));
        }
    }

    #[test]
    fn given_empty_or_nul_containing_table_name_when_parsing_config_should_reject_it() {
        for name in ["", "foo\0bar"] {
            let input = serde_json::json!({"database_path": "events.db", "target_table": name});
            let error = serde_json::from_value::<SqliteSinkConfig>(input).unwrap_err();
            assert!(error.to_string().contains("target_table"));
        }
    }

    #[test]
    fn given_creation_flags_when_parsing_config_should_select_the_requested_policy() {
        let mut input = serde_json::json!({"database_path": "events.db", "target_table": "events"});

        let config: SqliteSinkConfig =
            serde_json::from_value(input.clone()).expect("parse config with no creation flags");
        assert_eq!(config.creation, CreationPolicy::ExistingOnly);

        input["auto_create_db"] = false.into();
        input["auto_create_table"] = true.into();
        let config: SqliteSinkConfig = serde_json::from_value(input.clone())
            .expect("parse config with table creation enabled");
        assert_eq!(config.creation, CreationPolicy::CreateTable);

        input["auto_create_db"] = true.into();
        let config: SqliteSinkConfig = serde_json::from_value(input)
            .expect("parse config with file and table creation enabled");
        assert_eq!(config.creation, CreationPolicy::CreateDbAndTable);
    }

    #[test]
    fn given_database_creation_without_table_creation_when_parsing_config_should_reject_it() {
        let mut input = serde_json::json!({
            "database_path": "events.db",
            "target_table": "events",
            "auto_create_db": true
        });
        let expected = "auto_create_db = true requires auto_create_table = true";

        let error = serde_json::from_value::<SqliteSinkConfig>(input.clone())
            .expect_err("reject config with table creation omitted");
        assert!(error.to_string().contains(expected), "{error}");

        input["auto_create_table"] = false.into();
        let error = serde_json::from_value::<SqliteSinkConfig>(input)
            .expect_err("reject config with table creation disabled");
        assert!(error.to_string().contains(expected), "{error}");
    }

    #[test]
    fn given_omitted_or_null_settings_when_parsing_config_should_resolve_defaults() {
        let base = serde_json::json!({"database_path": "events.db", "target_table": "events"});
        let mut nulls = base.clone();
        for key in [
            "batch_size",
            "busy_timeout",
            "verbose_logging",
            "sql_logging",
            "include_metadata",
            "include_checksum",
            "include_origin_timestamp",
            "payload_format",
        ] {
            nulls[key] = serde_json::Value::Null;
        }
        for input in [base, nulls] {
            let config: SqliteSinkConfig = serde_json::from_value(input).expect("parse defaults");
            assert_eq!(config.batch_size.get(), 100);
            assert_eq!(config.busy_timeout.duration(), Duration::from_secs(5));
            assert!(
                config.include_metadata
                    && config.include_checksum
                    && config.include_origin_timestamp
            );
            assert!(!config.verbose_logging && !config.sql_logging);
            assert!(matches!(config.payload_format, PayloadFormat::Blob));
        }
    }

    #[test]
    fn given_zero_batch_size_when_parsing_config_should_reject_it() {
        let input = serde_json::json!({
            "database_path": "events.db",
            "target_table": "events",
            "batch_size": 0
        });
        assert!(serde_json::from_value::<SqliteSinkConfig>(input).is_err());
    }

    #[test]
    fn given_misspelled_setting_when_parsing_config_should_reject_it_and_name_the_key() {
        for key in ["busy_timeouts", "auto_create_tables"] {
            let mut input = serde_json::json!({
                "database_path": "events.db",
                "target_table": "events"
            });
            input[key] = "true".into();
            let error = serde_json::from_value::<SqliteSinkConfig>(input).unwrap_err();
            assert!(error.to_string().contains("unknown field"));
            assert!(error.to_string().contains(key));
        }
    }

    #[test]
    fn given_busy_timeout_at_the_sqlite_limit_when_converting_should_reject_the_next_millisecond() {
        let max_millis = i32::MAX as u64;
        assert!(BusyTimeout::try_from(Duration::from_millis(max_millis)).is_ok());
        assert!(matches!(
            BusyTimeout::try_from(Duration::from_millis(max_millis + 1)),
            Err(Error::InvalidConfigValue(_))
        ));
    }
}
