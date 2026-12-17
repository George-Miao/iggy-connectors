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

use crate::configs::connectors::{
    ConnectorConfig, ConnectorConfigVersionInfo, ConnectorConfigVersions, ConnectorKey,
    ConnectorsConfig, ConnectorsConfigProvider, CreateSinkConfig, CreateSourceConfig, SinkConfig,
    SourceConfig,
};
use crate::error::RuntimeError;
use crate::metrics::ConnectorType;
use ::configs::{ConfigProvider, FileConfigProvider, PLUGIN_CONFIG_ENV_SEGMENT, TypedEnvProvider};
use async_trait::async_trait;
use dashmap::DashMap;
use figment::value::Dict;
use figment::{Metadata, Profile, Provider};
use iggy_common::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use tracing::{debug, info, warn};

const PLUGIN_CONFIG_FORMAT_ENV_SUFFIX: &str = "FORMAT";

#[derive(Eq, PartialEq, Hash, Clone, Debug)]
struct ConnectorId {
    key: String,
    version: u64,
}

impl ConnectorId {
    fn to_filename_key(&self) -> String {
        format!("{}_{}", self.key, self.version)
    }
}

impl From<&ConnectorConfig> for ConnectorId {
    fn from(value: &ConnectorConfig) -> Self {
        match value {
            ConnectorConfig::Sink(config) => Self {
                key: config.key.clone(),
                version: config.version,
            },
            ConnectorConfig::Source(config) => Self {
                key: config.key.clone(),
                version: config.version,
            },
        }
    }
}

#[derive(Clone)]
struct SinkConfigFile {
    config: SinkConfig,
    #[expect(
        dead_code,
        reason = "The version query exposes file creation time when the provider is inspected"
    )]
    created_at: DateTime<Utc>,
    path: String,
}

#[derive(Clone)]
struct SourceConfigFile {
    config: SourceConfig,
    #[expect(
        dead_code,
        reason = "The version query exposes file creation time when the provider is inspected"
    )]
    created_at: DateTime<Utc>,
    path: String,
}

#[derive(Default)]
struct ImportedConfigurations {
    sinks: DashMap<ConnectorId, SinkConfigFile>,
    sources: DashMap<ConnectorId, SourceConfigFile>,
}

impl ImportedConfigurations {
    const fn sinks(&self) -> &DashMap<ConnectorId, SinkConfigFile> {
        &self.sinks
    }

    fn sinks_grouped_by_key(&self) -> HashMap<String, Vec<SinkConfigFile>> {
        let mut grouped: HashMap<String, Vec<SinkConfigFile>> = HashMap::new();
        for entry in &self.sinks {
            let key = entry.key().key.clone();
            grouped.entry(key).or_default().push(entry.value().clone());
        }
        grouped
    }

    const fn sources(&self) -> &DashMap<ConnectorId, SourceConfigFile> {
        &self.sources
    }

    fn sources_grouped_by_key(&self) -> HashMap<String, Vec<SourceConfigFile>> {
        let mut grouped: HashMap<String, Vec<SourceConfigFile>> = HashMap::new();
        for entry in &self.sources {
            let key = entry.key().key.clone();
            grouped.entry(key).or_default().push(entry.value().clone());
        }
        grouped
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct ActiveConfigVersions {
    #[serde(default)]
    sinks: HashMap<String, u64>,
    #[serde(default)]
    sources: HashMap<String, u64>,
}

pub trait ProviderState {}

pub struct Created {}

impl ProviderState for Created {}

#[derive(Default)]
pub struct Initialized {
    connectors_config: ImportedConfigurations,
}

impl ProviderState for Initialized {}

pub struct LocalConnectorsConfigProvider<S: ProviderState> {
    config_dir: String,
    state: S,
}

impl LocalConnectorsConfigProvider<Created> {
    pub fn new(config_dir: &str) -> Self {
        Self {
            config_dir: config_dir.to_owned(),
            state: Created {},
        }
    }

    pub async fn init(&self) -> Result<LocalConnectorsConfigProvider<Initialized>, RuntimeError> {
        if self.config_dir.is_empty() {
            return Err(RuntimeError::InvalidConfiguration(
                "Connectors configuration directory not provided".to_string(),
            ));
        }
        if !std::fs::exists(&self.config_dir)? {
            warn!(
                "Connectors configuration directory does not exist: {}",
                self.config_dir
            );
            std::fs::create_dir_all(&self.config_dir)?;
            return Ok(LocalConnectorsConfigProvider {
                config_dir: self.config_dir.clone(),
                state: Initialized::default(),
            });
        }

        let sinks: DashMap<ConnectorId, SinkConfigFile> = DashMap::new();
        let sources: DashMap<ConnectorId, SourceConfigFile> = DashMap::new();
        let cwd = std::env::current_dir()
            .map_or_else(|_| "unknown".to_string(), |path| path.display().to_string());
        info!(
            "Loading connectors configuration from: {}, current directory: {cwd}",
            self.config_dir
        );
        let entries = std::fs::read_dir(&self.config_dir)?;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                if path.extension().and_then(|ext| ext.to_str()) != Some("toml") {
                    debug!("Skipping non-TOML file: {}", path.display());
                    continue;
                }

                if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
                    if file_name.starts_with('.') {
                        debug!("Skipping hidden file: {}", path.display());
                        continue;
                    }
                    let file_name_lower = file_name.to_lowercase();
                    if file_name_lower == "cargo.toml" {
                        debug!("Skipping Cargo.toml: {}", path.display());
                        continue;
                    }
                }

                Self::load_file(&entry, &path, &sinks, &sources).await?;
            }
        }
        Ok(LocalConnectorsConfigProvider {
            config_dir: self.config_dir.clone(),
            state: Initialized {
                connectors_config: ImportedConfigurations { sinks, sources },
            },
        })
    }

    async fn load_file(
        entry: &std::fs::DirEntry,
        path: &Path,
        sinks: &DashMap<ConnectorId, SinkConfigFile>,
        sources: &DashMap<ConnectorId, SourceConfigFile>,
    ) -> Result<(), RuntimeError> {
        info!("Loading connector configuration from: {}", path.display());
        let base_config = Self::read_base_config(path)?;
        debug!("Loaded base configuration: {:?}", base_config);
        let path = path
            .to_str()
            .ok_or_else(|| {
                RuntimeError::InvalidConfiguration(format!(
                    "Non-UTF8 connector config path: {}",
                    path.display()
                ))
            })?
            .to_string();
        let connector_config: ConnectorConfig =
            Self::create_file_config_provider(path.clone(), &base_config)
                .load_config()
                .await
                .map_err(|e| {
                    RuntimeError::InvalidConfiguration(format!(
                        "Failed to load connector configuration from '{path}': {e}"
                    ))
                })?;

        let metadata = entry.metadata()?;
        let created_at: DateTime<Utc> = metadata
            .created()
            .or_else(|_| metadata.modified())
            .map_or_else(
                |_| {
                    warn!(
                        "Could not read created or modified time for '{path}', using current time",
                    );
                    Utc::now()
                },
                Into::into,
            );
        let connector_id: ConnectorId = (&connector_config).into();
        let version = connector_config.version();
        Self::reject_conflicting_identity_overrides(&base_config, version, &path, |name| {
            std::env::var(name).ok()
        })?;

        match connector_config {
            ConnectorConfig::Sink(mut sink_config) => {
                Self::apply_plugin_config_env_overrides(
                    ConnectorType::Sink,
                    &sink_config.key,
                    sink_config.plugin_options_env,
                    &mut sink_config.plugin_config,
                );
                let _: Option<_> = sinks.insert(
                    connector_id,
                    SinkConfigFile {
                        config: sink_config,
                        created_at,
                        path,
                    },
                );
            }
            ConnectorConfig::Source(mut source_config) => {
                Self::apply_plugin_config_env_overrides(
                    ConnectorType::Source,
                    &source_config.key,
                    source_config.plugin_options_env,
                    &mut source_config.plugin_config,
                );
                let _: Option<_> = sources.insert(
                    connector_id,
                    SourceConfigFile {
                        config: source_config,
                        created_at,
                        path,
                    },
                );
            }
        }

        info!(
            "Loaded connector configuration with key: {}, version: {}, created at {}",
            base_config.key(),
            version,
            created_at.to_rfc3339()
        );
        Ok(())
    }
}

impl LocalConnectorsConfigProvider<Initialized> {
    fn active_versions_file_path(&self) -> String {
        format!("{}/.active_versions.toml", self.config_dir)
    }

    fn load_active_versions(&self) -> ActiveConfigVersions {
        let path = self.active_versions_file_path();
        if !Path::new(&path).exists() {
            return ActiveConfigVersions::default();
        }

        match std::fs::read(&path) {
            Ok(data) => toml::from_slice(&data).unwrap_or_else(|err| {
                warn!(
                    "Failed to parse active versions file '{}': {}",
                    path,
                    err.message()
                );
                ActiveConfigVersions::default()
            }),
            Err(err) => {
                warn!("Failed to read active versions file '{}': {}", path, err);
                ActiveConfigVersions::default()
            }
        }
    }

    fn save_active_versions(&self, versions: &ActiveConfigVersions) -> Result<(), RuntimeError> {
        let path = self.active_versions_file_path();
        let content = toml::to_string(versions).map_err(|err| {
            RuntimeError::InvalidConfiguration(format!(
                "Failed to serialize active versions: {err}"
            ))
        })?;
        std::fs::write(&path, content)?;
        Ok(())
    }
}

impl<S: ProviderState> LocalConnectorsConfigProvider<S> {
    fn create_file_config_provider(
        path: String,
        base_config: &BaseConnectorConfig,
    ) -> FileConfigProvider<ConnectorEnvProvider> {
        FileConfigProvider::new(
            path,
            ConnectorEnvProvider::with_connector_base_config(base_config),
            false,
            None,
        )
    }

    fn read_base_config(path: &Path) -> Result<BaseConnectorConfig, RuntimeError> {
        let config_data = std::fs::read(path)?;
        toml::from_slice(&config_data).map_err(|err| {
            RuntimeError::InvalidConfiguration(format!(
                "parsing TOML file '{}' raised an error: {}",
                path.display(),
                err.message()
            ))
        })
    }

    /// `KEY` and `VERSION` no longer come from the environment. An override that
    /// differs from the file would silently select another checkpoint (sources)
    /// or consumer group (sinks) on upgrade, so fail instead of ignoring it.
    fn reject_conflicting_identity_overrides(
        base_config: &BaseConnectorConfig,
        version: u64,
        path: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<(), RuntimeError> {
        let key = base_config.key();
        let prefix = connector_env_prefix(base_config.connector_type(), key);
        for (suffix, file_value) in [("KEY", key.to_owned()), ("VERSION", version.to_string())] {
            let name = format!("{prefix}{suffix}");
            if let Some(value) = env(&name)
                && value != file_value
            {
                return Err(RuntimeError::InvalidConfiguration(format!(
                    "Environment variable '{name}' is set to '{value}' but '{path}' defines {} '{file_value}'. \
                     Connector key and version can no longer be overridden from the environment: \
                     remove '{name}', or put the value in the config file (a new key or version \
                     starts without the previous state).",
                    suffix.to_lowercase()
                )));
            }
        }
        Ok(())
    }

    fn apply_plugin_config_env_overrides(
        connector_type: ConnectorType,
        key: &str,
        plugin_options_env: bool,
        plugin_config: &mut Option<serde_json::Value>,
    ) {
        let mut prefix = connector_env_prefix(connector_type, key);
        prefix.push_str(PLUGIN_CONFIG_ENV_SEGMENT);

        for (env_key, env_value) in std::env::vars() {
            let env_key_upper = env_key.to_uppercase();
            if !env_key_upper.starts_with(&prefix) {
                continue;
            }

            let field_path = &env_key_upper[prefix.len()..];
            // ConfigEnv handles plugin_config_format on the connector itself.
            if field_path == PLUGIN_CONFIG_FORMAT_ENV_SUFFIX {
                continue;
            }
            let config = plugin_config.get_or_insert_with(|| serde_json::json!({}));
            if let serde_json::Value::Object(map) = config {
                Self::apply_plugin_config_env_value(
                    map,
                    field_path.to_lowercase(),
                    env_value,
                    plugin_options_env,
                );
            }
        }
    }

    fn apply_plugin_config_env_value(
        config: &mut serde_json::Map<String, serde_json::Value>,
        field_name: String,
        env_value: String,
        plugin_options_env: bool,
    ) {
        // Declaring `options` does not rule out an optional flat `options_enabled`.
        if plugin_options_env
            && let Some(name) = field_name.strip_prefix("options_")
            && !name.is_empty()
            && !config.contains_key(&field_name)
            && let Some(serde_json::Value::Object(options)) = config.get_mut("options")
        {
            if let Some((_, value)) = options
                .iter_mut()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
            {
                *value = env_value.into();
            } else {
                let _: Option<_> = options.insert(name.to_owned(), env_value.into());
            }
            return;
        }

        let _: Option<_> =
            config.insert(field_name, ::configs::parse_env_value_to_json(&env_value));
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum BaseConnectorConfig {
    Sink { key: String },
    Source { key: String },
}

impl BaseConnectorConfig {
    fn key(&self) -> &str {
        match self {
            Self::Sink { key } | Self::Source { key } => key,
        }
    }

    const fn connector_type(&self) -> ConnectorType {
        match self {
            Self::Sink { .. } => ConnectorType::Sink,
            Self::Source { .. } => ConnectorType::Source,
        }
    }
}

pub fn connector_env_prefix(connector_type: ConnectorType, key: &str) -> String {
    format!(
        "{}{}_{key}_",
        crate::configs::runtime::ConnectorsRuntimeConfig::ENV_PREFIX,
        connector_type.as_label()
    )
    .to_uppercase()
}

#[async_trait]
impl ConnectorsConfigProvider for LocalConnectorsConfigProvider<Initialized> {
    async fn create_sink_config(
        &self,
        key: &ConnectorKey,
        cmd: CreateSinkConfig,
    ) -> Result<SinkConfig, RuntimeError> {
        let sinks = self.state.connectors_config.sinks();
        let next_version = sinks
            .iter()
            .filter(|entry| entry.key().key == key.as_str())
            .max_by_key(|entry| entry.config.version)
            .map_or(0, |entry| entry.config.version + 1);

        let mut config = cmd.into_sink_config(key, next_version);
        let connector_config = ConnectorConfig::Sink(config.clone());
        let connector_id: ConnectorId = (&connector_config).into();

        let path = format!(
            "{}/sink_{}.toml",
            self.config_dir,
            connector_id.to_filename_key()
        );
        std::fs::write(
            &path,
            toml::to_string(&connector_config)
                .map_err(|_| RuntimeError::CannotConvertConfiguration)?,
        )?;
        // Only the live version and the API response get environment credentials.
        Self::apply_plugin_config_env_overrides(
            ConnectorType::Sink,
            key,
            config.plugin_options_env,
            &mut config.plugin_config,
        );
        let _: Option<_> = sinks.insert(
            connector_id,
            SinkConfigFile {
                config: config.clone(),
                created_at: Utc::now(),
                path,
            },
        );

        Ok(config)
    }

    async fn create_source_config(
        &self,
        key: &ConnectorKey,
        cmd: CreateSourceConfig,
    ) -> Result<SourceConfig, RuntimeError> {
        let sources = &self.state.connectors_config.sources;
        let next_version = sources
            .iter()
            .filter(|entry| entry.key().key == key.as_str())
            .max_by_key(|entry| entry.config.version)
            .map_or(0, |entry| entry.config.version + 1);

        let mut config = cmd.into_source_config(key, next_version);
        let connector_config = ConnectorConfig::Source(config.clone());
        let connector_id: ConnectorId = (&connector_config).into();

        let path = format!(
            "{}/source_{}.toml",
            self.config_dir,
            connector_id.to_filename_key()
        );
        std::fs::write(
            &path,
            toml::to_string(&connector_config)
                .map_err(|_| RuntimeError::CannotConvertConfiguration)?,
        )?;
        Self::apply_plugin_config_env_overrides(
            ConnectorType::Source,
            key,
            config.plugin_options_env,
            &mut config.plugin_config,
        );
        let _: Option<_> = sources.insert(
            connector_id,
            SourceConfigFile {
                config: config.clone(),
                created_at: Utc::now(),
                path,
            },
        );

        Ok(config)
    }

    async fn get_active_configs(&self) -> Result<ConnectorsConfig, RuntimeError> {
        let all_configs = &self.state.connectors_config;
        let active_versions = self.load_active_versions();

        let sinks = all_configs
            .sinks_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                if config_files.is_empty() {
                    return None;
                }
                let active_config = if let Some(&version) = active_versions.sinks.get(key) {
                    config_files
                        .iter()
                        .find(|c| c.config.version == version)
                        .cloned()
                } else {
                    config_files
                        .iter()
                        .max_by_key(|c| c.config.version)
                        .cloned()
                };
                active_config.map(|config_file| (key.clone(), config_file.config))
            })
            .collect();

        let sources = all_configs
            .sources_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                if config_files.is_empty() {
                    return None;
                }
                let active_config = if let Some(&version) = active_versions.sources.get(key) {
                    config_files
                        .iter()
                        .find(|c| c.config.version == version)
                        .cloned()
                } else {
                    config_files
                        .iter()
                        .max_by_key(|c| c.config.version)
                        .cloned()
                };
                active_config.map(|config_file| (key.clone(), config_file.config))
            })
            .collect();

        Ok(ConnectorsConfig::new(sinks, sources))
    }

    async fn get_active_configs_versions(&self) -> Result<ConnectorConfigVersions, RuntimeError> {
        let all_configs = &self.state.connectors_config;
        let active_versions = self.load_active_versions();

        let sinks = all_configs
            .sinks_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                let latest_version = config_files.iter().map(|c| c.config.version).max()?;
                let active_version = active_versions
                    .sinks
                    .get(key)
                    .copied()
                    .unwrap_or(latest_version);

                config_files
                    .iter()
                    .find(|config_file| config_file.config.version == active_version)
                    .map(|config_file| ConnectorConfigVersionInfo {
                        version: config_file.config.version,
                        created_at: config_file.created_at,
                    })
                    .map(|config| (key.clone(), config))
            })
            .collect();

        let sources = all_configs
            .sources_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                let latest_version = config_files.iter().map(|c| c.config.version).max()?;
                let active_version = active_versions
                    .sources
                    .get(key)
                    .copied()
                    .unwrap_or(latest_version);

                config_files
                    .iter()
                    .find(|config_file| config_file.config.version == active_version)
                    .map(|config_file| ConnectorConfigVersionInfo {
                        version: config_file.config.version,
                        created_at: config_file.created_at,
                    })
                    .map(|config| (key.clone(), config))
            })
            .collect();

        Ok(ConnectorConfigVersions { sinks, sources })
    }

    async fn set_active_sink_version(&self, key: &str, version: u64) -> Result<(), RuntimeError> {
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        if self
            .state
            .connectors_config
            .sinks()
            .get(&connector_id)
            .is_none()
        {
            return Err(RuntimeError::SinkConfigNotFound(key.to_owned(), version));
        }

        let mut active_versions = self.load_active_versions();
        let _: Option<_> = active_versions.sinks.insert(key.to_owned(), version);
        self.save_active_versions(&active_versions)
    }

    async fn set_active_source_version(&self, key: &str, version: u64) -> Result<(), RuntimeError> {
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        if self
            .state
            .connectors_config
            .sources()
            .get(&connector_id)
            .is_none()
        {
            return Err(RuntimeError::SourceConfigNotFound(key.to_owned(), version));
        }

        let mut active_versions = self.load_active_versions();
        let _: Option<_> = active_versions.sources.insert(key.to_owned(), version);
        self.save_active_versions(&active_versions)
    }

    async fn get_sink_configs(&self, key: &str) -> Result<Vec<SinkConfig>, RuntimeError> {
        Ok(self
            .state
            .connectors_config
            .sinks_grouped_by_key()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|config_file| config_file.config)
            .collect())
    }

    async fn get_sink_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<Option<SinkConfig>, RuntimeError> {
        if let Some(version) = version {
            let connector_id = ConnectorId {
                key: key.to_owned(),
                version,
            };
            Ok(self
                .state
                .connectors_config
                .sinks()
                .get(&connector_id)
                .map(|entry| entry.config.clone()))
        } else {
            Ok(self
                .get_sink_configs(key)
                .await?
                .into_iter()
                .max_by_key(|config| config.version))
        }
    }

    async fn get_source_configs(&self, key: &str) -> Result<Vec<SourceConfig>, RuntimeError> {
        Ok(self
            .state
            .connectors_config
            .sources_grouped_by_key()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|config_file| config_file.config)
            .collect())
    }

    async fn get_source_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<Option<SourceConfig>, RuntimeError> {
        if let Some(version) = version {
            let connector_id = ConnectorId {
                key: key.to_owned(),
                version,
            };
            Ok(self
                .state
                .connectors_config
                .sources()
                .get(&connector_id)
                .map(|entry| entry.config.clone()))
        } else {
            Ok(self
                .get_source_configs(key)
                .await?
                .into_iter()
                .max_by_key(|config| config.version))
        }
    }

    async fn delete_sink_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<(), RuntimeError> {
        debug!("Deleting sink config: {}@{:?}", &key, &version);
        let sinks = self.state.connectors_config.sinks();
        let current_versions = self.load_active_versions();

        let version_to_delete = version
            .or_else(|| current_versions.sinks.get(key).copied())
            .ok_or_else(|| RuntimeError::SinkConfigNotFound(key.to_owned(), 0))?;

        let connector_id = ConnectorId {
            key: key.to_owned(),
            version: version_to_delete,
        };

        let config_file = {
            sinks
                .get(&connector_id)
                .ok_or_else(|| RuntimeError::SinkConfigNotFound(key.to_owned(), version_to_delete))?
                .value()
                .clone()
        };

        std::fs::remove_file(&config_file.path)?;
        let _: Option<_> = sinks.remove(&connector_id);

        let mut active_versions = self.load_active_versions();
        let latest_version = sinks
            .iter()
            .filter(|entry| entry.key().key == key)
            .map(|entry| entry.key().version)
            .max();
        match latest_version {
            None => {
                let _: Option<_> = active_versions.sinks.remove(key);
            }
            Some(latest_version)
                if Some(version_to_delete) == active_versions.sinks.get(key).copied() =>
            {
                let _: Option<_> = active_versions.sinks.insert(key.to_owned(), latest_version);
            }
            Some(_) => {}
        }

        self.save_active_versions(&active_versions)?;
        debug!("Deleted sink configuration: {}@{:?}", &key, &version);
        Ok(())
    }

    async fn delete_source_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<(), RuntimeError> {
        debug!("Deleting source config: {}@{:?}", &key, &version);
        let sources = self.state.connectors_config.sources();
        let current_versions = self.load_active_versions();

        let version_to_delete = version
            .or_else(|| current_versions.sources.get(key).copied())
            .ok_or_else(|| RuntimeError::SourceConfigNotFound(key.to_owned(), 0))?;

        let connector_id = ConnectorId {
            key: key.to_owned(),
            version: version_to_delete,
        };

        let config_file = {
            sources
                .get(&connector_id)
                .ok_or_else(|| {
                    RuntimeError::SourceConfigNotFound(key.to_owned(), version_to_delete)
                })?
                .value()
                .clone()
        };

        std::fs::remove_file(&config_file.path)?;
        let _: Option<_> = sources.remove(&connector_id);

        let mut active_versions = self.load_active_versions();
        let latest_version = sources
            .iter()
            .filter(|entry| entry.key().key == key)
            .map(|entry| entry.key().version)
            .max();
        match latest_version {
            None => {
                let _: Option<_> = active_versions.sources.remove(key);
            }
            Some(latest_version)
                if Some(version_to_delete) == active_versions.sources.get(key).copied() =>
            {
                let _: Option<_> = active_versions
                    .sources
                    .insert(key.to_owned(), latest_version);
            }
            Some(_) => {}
        }

        self.save_active_versions(&active_versions)?;
        debug!("Deleted source configuration: {}@{:?}", &key, &version);
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum ConnectorEnvProvider {
    Sink {
        connector_name: String,
        provider: TypedEnvProvider<SinkConfig>,
    },
    Source {
        connector_name: String,
        provider: TypedEnvProvider<SourceConfig>,
    },
}

impl ConnectorEnvProvider {
    fn with_connector_base_config(base_config: &BaseConnectorConfig) -> Self {
        let prefix = connector_env_prefix(base_config.connector_type(), base_config.key());
        let connector_name = base_config.key().to_owned();

        match base_config {
            BaseConnectorConfig::Sink { .. } => Self::Sink {
                connector_name,
                provider: TypedEnvProvider::with_runtime_prefix(&prefix, &[]),
            },
            BaseConnectorConfig::Source { .. } => Self::Source {
                connector_name,
                provider: TypedEnvProvider::with_runtime_prefix(&prefix, &[]),
            },
        }
    }
}

impl Provider for ConnectorEnvProvider {
    fn metadata(&self) -> Metadata {
        let name = match self {
            Self::Sink { connector_name, .. } | Self::Source { connector_name, .. } => {
                connector_name
            }
        };
        Metadata::named(format!("iggy-connectors-{name}-config"))
    }

    fn data(&self) -> Result<figment::value::Map<Profile, Dict>, figment::Error> {
        match self {
            Self::Sink { provider, .. } => provider
                .deserialize_with_runtime_prefix()
                .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}"))),
            Self::Source { provider, .. } => provider
                .deserialize_with_runtime_prefix()
                .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}"))),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use std::process::Command;

    use tempfile::TempDir;

    use super::*;
    use crate::configs::connectors::ConfigFormat;

    #[tokio::test]
    async fn given_valid_key_when_creating_source_config_should_write_prefixed_file() {
        let dir = TempDir::new().unwrap();
        let provider = LocalConnectorsConfigProvider::new(dir.path().to_str().unwrap())
            .init()
            .await
            .unwrap();
        let key: ConnectorKey = "random".parse().unwrap();

        let config = provider
            .create_source_config(&key, CreateSourceConfig::default())
            .await
            .unwrap();

        assert_eq!(config.key, "random");
        assert_eq!(config.version, 0);
        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["source_random_0.toml"]);
    }

    #[test]
    fn given_identity_env_overrides_when_checked_should_reject_only_conflicts() {
        let base_config = BaseConnectorConfig::Source {
            key: "stdout".to_owned(),
        };
        let check = |env: &[(&str, &str)]| {
            LocalConnectorsConfigProvider::<Initialized>::reject_conflicting_identity_overrides(
                &base_config,
                2,
                "source_stdout_2.toml",
                |name| {
                    env.iter()
                        .find(|(env_name, _)| *env_name == name)
                        .map(|(_, value)| (*value).to_owned())
                },
            )
        };

        assert!(check(&[]).is_ok());
        assert!(
            check(&[
                ("IGGY_CONNECTORS_SOURCE_STDOUT_KEY", "stdout"),
                ("IGGY_CONNECTORS_SOURCE_STDOUT_VERSION", "2"),
            ])
            .is_ok()
        );
        let key_error = check(&[("IGGY_CONNECTORS_SOURCE_STDOUT_KEY", "other")])
            .unwrap_err()
            .to_string();
        assert!(
            key_error.contains("IGGY_CONNECTORS_SOURCE_STDOUT_KEY"),
            "{key_error}"
        );
        assert!(key_error.contains("remove"), "{key_error}");
        assert!(check(&[("IGGY_CONNECTORS_SOURCE_STDOUT_VERSION", "3")]).is_err());
    }

    #[test]
    fn given_backend_options_when_overriding_should_preserve_literal_values_and_key_case() {
        for (mut config, root, access_key) in [
            (serde_json::json!({"options": {}}), "root", "access_key_id"),
            (
                serde_json::json!({"options": {"ROOT": "old", "Access_Key_Id": "file-key"}}),
                "ROOT",
                "Access_Key_Id",
            ),
        ] {
            let map = config
                .as_object_mut()
                .expect("plugin config should be a map");
            for (field, value) in [
                ("options_root", "/archive"),
                ("options_access_key_id", "000123"),
                ("options_secret_access_key", "[false,1]"),
                ("options_disable_config_load", "true"),
                ("options_enable_virtual_host_style", "false"),
            ] {
                LocalConnectorsConfigProvider::<Initialized>::apply_plugin_config_env_value(
                    map,
                    field.to_owned(),
                    value.to_owned(),
                    true,
                );
            }
            assert_eq!(
                config,
                serde_json::json!({"options": {
                    (root): "/archive",
                    (access_key): "000123",
                    "secret_access_key": "[false,1]",
                    "disable_config_load": "true",
                    "enable_virtual_host_style": "false"
                }})
            );
        }
    }

    #[test]
    fn given_flat_fields_when_overriding_should_not_infer_paths_from_existing_tables() {
        let mut config = serde_json::json!({
            "headers": {"Authorization": "original"},
            "options": {"enabled": "unchanged"},
            "options_enabled": false
        });
        let map = config
            .as_object_mut()
            .expect("plugin config should be a map");
        for (field, value) in [
            ("headers_authorization", "replacement"),
            ("options_enabled", "true"),
            ("max_attempts", "3"),
            ("format_options", r#"["compact","json"]"#),
        ] {
            LocalConnectorsConfigProvider::<Initialized>::apply_plugin_config_env_value(
                map,
                field.to_owned(),
                value.to_owned(),
                true,
            );
        }
        assert_eq!(
            config,
            serde_json::json!({
                "headers": {"Authorization": "original"},
                "headers_authorization": "replacement",
                "options": {"enabled": "unchanged"},
                "options_enabled": true,
                "max_attempts": 3,
                "format_options": ["compact", "json"]
            })
        );
    }

    const CHILD_PROCESS_ENV: &str = "IGGY_CONNECTORS_FORMAT_OVERRIDE_TEST";
    const CONNECTOR_KEY: &str = "format_override_test";
    const FORMAT_ONLY_KEY: &str = "format_only_test";

    fn run_override_test_in_child() {
        let mut command =
            Command::new(std::env::current_exe().expect("Test binary path should be available"));
        command
            .arg("--exact")
            .arg(
                std::thread::current()
                    .name()
                    .expect("Test thread should have a name"),
            )
            .env_clear()
            .env(CHILD_PROCESS_ENV, "1");
        for connector_type in ["SINK", "SOURCE"] {
            let prefix = format!(
                "IGGY_CONNECTORS_{connector_type}_{}_PLUGIN_CONFIG_",
                CONNECTOR_KEY.to_uppercase()
            );
            command
                .env(format!("{prefix}FORMAT"), "yaml")
                .env(format!("{prefix}URL"), "http://overridden.test")
                .env(format!("{prefix}OPTIONS_ENABLED"), "true")
                .env(format!("{prefix}FORMAT_OPTIONS"), r#"["compact","json"]"#)
                .env(
                    format!(
                        "IGGY_CONNECTORS_{connector_type}_{}_PLUGIN_CONFIG_FORMAT",
                        FORMAT_ONLY_KEY.to_uppercase()
                    ),
                    "yaml",
                );
        }
        let output = command.output().expect("Config override test should run");
        assert!(
            output.status.success(),
            "Config override test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test]
    async fn given_api_versions_when_activated_and_reloaded_should_override_only_live_options() {
        if std::env::var_os(CHILD_PROCESS_ENV).is_none() {
            run_override_test_in_child();
            return;
        }

        let dir = TempDir::new().unwrap();
        let provider = LocalConnectorsConfigProvider::new(dir.path().to_str().unwrap());
        let live = provider.init().await.unwrap();
        let key: ConnectorKey = CONNECTOR_KEY.parse().unwrap();
        let request = r#"{
            "enabled": true, "name": "test", "path": "unused", "streams": [],
            "plugin_options_env": true, "plugin_config": {"options": {}}
        }"#;
        let sink = live
            .create_sink_config(&key, serde_json::from_str(request).unwrap())
            .await
            .unwrap();
        let source = live
            .create_source_config(&key, serde_json::from_str(request).unwrap())
            .await
            .unwrap();
        let assert_effective = |config: serde_json::Value| {
            assert_eq!(config["plugin_options_env"], true);
            assert_eq!(
                config["plugin_config"],
                serde_json::json!({
                    "url": "http://overridden.test",
                    "options": {"enabled": "true"},
                    "format_options": ["compact", "json"]
                })
            );
        };
        for (kind, config) in [
            ("sink", serde_json::to_value(&sink).unwrap()),
            ("source", serde_json::to_value(&source).unwrap()),
        ] {
            assert_effective(config);
            let path = dir.path().join(format!("{kind}_{key}_0.toml"));
            let saved: serde_json::Value = toml::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(saved["plugin_options_env"], true);
            assert_eq!(saved["plugin_config"], serde_json::json!({"options": {}}));
        }

        live.set_active_sink_version(&key, sink.version)
            .await
            .unwrap();
        live.set_active_source_version(&key, source.version)
            .await
            .unwrap();
        let reloaded = provider.init().await.unwrap();
        for versions in [&live, &reloaded] {
            let active = versions.get_active_configs().await.unwrap();
            assert_effective(serde_json::to_value(&active.sinks()[CONNECTOR_KEY]).unwrap());
            assert_effective(serde_json::to_value(&active.sources()[CONNECTOR_KEY]).unwrap());
        }
    }

    #[test]
    fn given_runtime_format_env_when_loading_configs_should_preserve_plugin_overrides() {
        if std::env::var_os(CHILD_PROCESS_ENV).is_none() {
            // Environment overrides stay in a child process to avoid racing other tests.
            run_override_test_in_child();
            return;
        }

        let dir = TempDir::new().expect("Config directory should be created");
        for connector_type in ["sink", "source"] {
            for key in [CONNECTOR_KEY, FORMAT_ONLY_KEY] {
                let mut config = format!(
                    r#"
type = "{connector_type}"
key = "{key}"
enabled = true
version = 0
name = "format override test"
path = "unused"
streams = []
plugin_config_format = "json"
"#
                );
                if key == CONNECTOR_KEY {
                    config.push_str(
                        r#"
[plugin_config]
url = "http://original.test"
format_options = ["original"]
[plugin_config.headers]
content_type = "application/json"
[plugin_config.options]
enabled = "unchanged"
"#,
                    );
                }
                std::fs::write(
                    dir.path().join(format!("{connector_type}_{key}.toml")),
                    config,
                )
                .expect("Connector config should be written");
            }
        }

        let runtime = tokio::runtime::Runtime::new().expect("Test runtime should be created");
        runtime.block_on(async {
            let provider = LocalConnectorsConfigProvider::new(
                dir.path()
                    .to_str()
                    .expect("Config directory should be UTF-8"),
            )
            .init()
            .await
            .expect("Connector configs should load");

            for key in [CONNECTOR_KEY, FORMAT_ONLY_KEY] {
                let sink = provider
                    .get_sink_config(key, None)
                    .await
                    .expect("Sink config should be available")
                    .expect("Sink config should exist");
                let source = provider
                    .get_source_config(key, None)
                    .await
                    .expect("Source config should be available")
                    .expect("Source config should exist");
                let expected_plugin_config = (key == CONNECTOR_KEY).then(|| {
                    serde_json::json!({
                        "url": "http://overridden.test",
                        "options_enabled": true,
                        "options": {"enabled": "unchanged"},
                        "headers": {"content_type": "application/json"},
                        "format_options": ["compact", "json"]
                    })
                });
                for (connector_type, format, plugin_config) in [
                    ("sink", sink.plugin_config_format, sink.plugin_config),
                    ("source", source.plugin_config_format, source.plugin_config),
                ] {
                    assert_eq!(format, Some(ConfigFormat::Yaml), "{connector_type} {key}");
                    assert_eq!(
                        plugin_config, expected_plugin_config,
                        "{connector_type} {key}"
                    );
                }
            }
        });
    }
}
