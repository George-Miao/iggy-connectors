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

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    path::Path,
    time::{Duration, Instant},
};

use iggy_common::IggyDuration;
use iggy_connector_sdk::{
    Error,
    retry::{RetryPolicy, parse_duration},
};
use opendal::{HttpTransporter, Operator, OperatorUri};
use opendal_http_transport_reqwest::ReqwestTransport;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tokio::time::timeout;

use crate::{
    formatter::Formatter,
    path::{validate_prefix, validate_template},
};

const DEFAULT_PATH_TEMPLATE: &str = "{stream}/{topic}/{date}/{hour}";
const DEFAULT_MAX_ATTEMPTS: u32 = 3;
const DEFAULT_RETRY_DELAY: &str = "1s";
const DEFAULT_OUTPUT_FORMAT: &str = "json_lines";
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const DEFAULT_MAX_FILE_SIZE: &str = "8MiB";
const DEFAULT_WRITE_TIMEOUT: &str = "60s";
const MAX_OBJECT_SIZE: u64 = 5000 * 1024 * 1024;
const MAX_WRITE_TIMEOUT: Duration = Duration::from_hours(24);

#[derive(Debug, Deserialize)]
pub struct OpenDalSinkConfig {
    service: SecretString,

    #[serde(default)]
    pub(crate) path_prefix: Option<String>,

    #[serde(default = "default_path_template")]
    pub(crate) path_template: String,

    #[serde(default)]
    pub(crate) options: BTreeMap<String, SecretString>,

    #[serde(default = "default_output_format")]
    pub(crate) output_format: String,

    #[serde(default = "default_true")]
    include_metadata: bool,

    #[serde(default)]
    include_headers: bool,

    #[serde(default, alias = "max_retries")]
    max_attempts: Option<u32>,

    #[serde(default)]
    retry_delay: Option<String>,

    #[serde(default)]
    pub(crate) max_file_size: Option<String>,

    #[serde(default)]
    pub(crate) write_timeout: Option<String>,

    #[serde(default)]
    pub(crate) if_not_exists: Option<bool>,

    #[serde(default)]
    pub(crate) verbose_logging: Option<bool>,
}

#[derive(Debug)]
pub struct ValidatedConfig {
    pub(crate) formatter: Formatter,
    pub(crate) max_file_size: usize,
    pub(crate) retry_policy: RetryPolicy,
    pub(crate) write_timeout: Duration,
    pub(crate) if_not_exists: bool,
}

impl OpenDalSinkConfig {
    pub(crate) fn path_prefix(&self) -> &str {
        self.path_prefix
            .as_deref()
            .unwrap_or_default()
            .trim_matches('/')
    }

    pub(crate) fn validate(&self) -> Result<ValidatedConfig, Error> {
        validate_prefix(self.path_prefix())?;
        validate_template(&self.path_template)?;
        let max_file_size = self
            .max_file_size
            .as_deref()
            .unwrap_or(DEFAULT_MAX_FILE_SIZE)
            .parse::<byte_unit::Byte>()
            .map_err(|error| Error::InvalidConfigValue(format!("Invalid max_file_size: {error}")))?
            .as_u64();
        if max_file_size == 0 || max_file_size > MAX_OBJECT_SIZE {
            return Err(Error::InvalidConfigValue(
                "OpenDAL max_file_size must be between 1 byte and 5000 MiB".to_string(),
            ));
        }
        let max_file_size = usize::try_from(max_file_size).map_err(|_| {
            Error::InvalidConfigValue(
                "OpenDAL max_file_size exceeds addressable memory".to_string(),
            )
        })?;
        let write_timeout = self
            .write_timeout
            .as_deref()
            .unwrap_or(DEFAULT_WRITE_TIMEOUT)
            .parse::<IggyDuration>()
            .map_err(|_| {
                Error::InvalidConfigValue(
                    "OpenDAL write_timeout must be a duration greater than zero and at most 24h"
                        .to_string(),
                )
            })?
            .get_duration();
        if write_timeout.is_zero()
            || write_timeout > MAX_WRITE_TIMEOUT
            || Instant::now().checked_add(write_timeout).is_none()
        {
            return Err(Error::InvalidConfigValue(
                "OpenDAL write_timeout must be greater than zero, at most 24h, and fit a deadline"
                    .to_string(),
            ));
        }
        let output_format = OutputFormat::try_from(self.output_format.as_str())?;
        let retry_policy = RetryPolicy {
            max_attempts: self
                .max_attempts
                .unwrap_or(DEFAULT_MAX_ATTEMPTS)
                .clamp(1, DEFAULT_MAX_ATTEMPTS),
            base_delay: parse_duration(self.retry_delay.as_deref(), DEFAULT_RETRY_DELAY),
            max_delay: MAX_BACKOFF,
        };
        Ok(ValidatedConfig {
            formatter: Formatter::new(output_format, self.include_metadata, self.include_headers),
            max_file_size,
            retry_policy,
            write_timeout,
            if_not_exists: self.if_not_exists.unwrap_or(false),
        })
    }

    pub(crate) async fn build_operator(&self, config: &ValidatedConfig) -> Result<Operator, Error> {
        let mut uri = self.operator_uri()?;
        if matches!(uri.scheme(), "fs" | "file") {
            uri = filesystem_uri(uri, config.write_timeout).await?;
        }
        opendal::init_default_registry();
        let operator = Operator::from_uri(uri).map_err(|error| {
            // OpenDAL error context can include credentials from the service URI.
            Error::InitError(format!(
                "Failed to create OpenDAL operator: {}",
                error.kind()
            ))
        })?;
        let info = operator.info();
        let service = info.scheme();
        let capability = info.capability();
        if !capability.write {
            return Err(Error::InvalidConfigValue(format!(
                "OpenDAL service '{service}' does not support writes"
            )));
        }
        if config.if_not_exists && !capability.write_with_if_not_exists {
            return Err(Error::InvalidConfigValue(format!(
                "OpenDAL service '{service}' does not support if_not_exists"
            )));
        }
        if service == "fs" {
            return Ok(operator);
        }

        // The default transport constructs its client with Client::new on the
        // first request. A TLS setup failure must not panic across the FFI.
        let client = reqwest::Client::builder().build().map_err(|_| {
            Error::InitError("Failed to initialize the OpenDAL HTTP client".to_owned())
        })?;
        let context = operator
            .context()
            .with_http_transport(HttpTransporter::new(ReqwestTransport::new(client)));
        Ok(operator.with_context(context))
    }

    fn operator_uri(&self) -> Result<OperatorUri, Error> {
        let service = self.service.expose_secret().trim();
        if service.is_empty() {
            return Err(Error::InvalidConfigValue(
                "OpenDAL service cannot be empty".to_string(),
            ));
        }
        let mut names = HashSet::with_capacity(self.options.len());
        for name in self.options.keys() {
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(Error::InvalidConfigValue(format!(
                    "OpenDAL option '{name}' is specified more than once"
                )));
            }
        }
        let options = self
            .options
            .iter()
            .map(|(key, value)| (key.clone(), value.expose_secret().to_owned()));
        let uri = OperatorUri::new(service, options).map_err(|_| {
            Error::InvalidConfigValue("OpenDAL service URI or options are invalid".to_string())
        })?;
        if uri.scheme() == "memory" {
            return Err(Error::InvalidConfigValue(
                "OpenDAL memory storage does not preserve archived messages".to_string(),
            ));
        }
        Ok(uri)
    }
}

async fn filesystem_uri(uri: OperatorUri, write_timeout: Duration) -> Result<OperatorUri, Error> {
    if uri
        .authority()
        .is_some_and(|host| !host.eq_ignore_ascii_case("localhost"))
        || uri.username().is_some()
        || uri.password().is_some()
    {
        return Err(Error::InvalidConfigValue(
            "OpenDAL filesystem URIs must refer to the local host".to_owned(),
        ));
    }
    let root = uri
        .option("root")
        .map(Cow::Borrowed)
        .or_else(|| uri.root().map(|root| Cow::Owned(format!("/{root}"))))
        .filter(|root| !root.is_empty())
        .ok_or_else(|| {
            Error::InvalidConfigValue("OpenDAL fs requires a nonempty root".to_string())
        })?;
    let atomic_directory = match uri.option("atomic_write_dir") {
        Some("") => {
            return Err(Error::InvalidConfigValue(
                "OpenDAL atomic_write_dir cannot be empty".to_string(),
            ));
        }
        Some(directory) => Cow::Borrowed(directory),
        None => Cow::Owned(
            Path::new(root.as_ref())
                .join(".iggy-opendal-tmp")
                .to_string_lossy()
                .into_owned(),
        ),
    };
    timeout(write_timeout, async {
        tokio::fs::create_dir_all(root.as_ref())
            .await
            .map_err(|error| {
                Error::InitError(format!("Cannot create OpenDAL root: {}", error.kind()))
            })?;
        tokio::fs::create_dir_all(atomic_directory.as_ref())
            .await
            .map_err(|error| {
                Error::InitError(format!(
                    "Cannot create OpenDAL atomic directory: {}",
                    error.kind()
                ))
            })?;
        #[cfg(unix)]
        {
            let root_metadata = tokio::fs::metadata(root.as_ref()).await.map_err(|error| {
                Error::InitError(format!("Cannot read OpenDAL root: {}", error.kind()))
            })?;
            let atomic_metadata = tokio::fs::metadata(atomic_directory.as_ref())
                .await
                .map_err(|error| {
                    Error::InitError(format!(
                        "Cannot read OpenDAL atomic directory: {}",
                        error.kind()
                    ))
                })?;
            if root_metadata.dev() != atomic_metadata.dev() {
                return Err(Error::InvalidConfigValue(
                    "OpenDAL atomic_write_dir and root must use the same filesystem".to_string(),
                ));
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::InitError("OpenDAL filesystem check timed out".to_string()))??;

    // OperatorUri is immutable. Only supply a new fs config when adding the default.
    let Cow::Owned(directory) = atomic_directory else {
        return Ok(uri);
    };
    OperatorUri::new(
        "fs",
        [
            ("root".to_owned(), root.into_owned()),
            ("atomic_write_dir".to_owned(), directory),
        ],
    )
    .map_err(|_| Error::InvalidConfigValue("Invalid OpenDAL filesystem options".to_string()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    JsonLines,
    JsonArray,
    Raw,
}

impl TryFrom<&str> for OutputFormat {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value.to_lowercase().as_str() {
            "json_lines" | "jsonl" | "jsonlines" => Ok(Self::JsonLines),
            "json_array" => Ok(Self::JsonArray),
            "raw" => Ok(Self::Raw),
            other => Err(Error::InvalidConfigValue(format!(
                "Unknown output format: '{other}'. Expected: json_lines, json_array, or raw"
            ))),
        }
    }
}

impl OutputFormat {
    pub(crate) const fn file_extension(self) -> &'static str {
        match self {
            Self::JsonLines => "jsonl",
            Self::JsonArray => "json",
            Self::Raw => "bin",
        }
    }
}

fn default_path_template() -> String {
    DEFAULT_PATH_TEMPLATE.to_string()
}

fn default_output_format() -> String {
    DEFAULT_OUTPUT_FORMAT.to_string()
}

const fn default_true() -> bool {
    true
}

#[cfg(test)]
pub mod tests {
    use std::{collections::BTreeMap, fs, path::Path, time::Duration};

    use iggy_connector_sdk::Error;
    use opendal::Operator;
    use secrecy::SecretString;
    use tokio::runtime::Runtime;

    use super::{OpenDalSinkConfig, default_output_format, default_path_template};

    #[test]
    fn given_memory_service_or_uri_when_opening_should_reject_nondurable_storage() {
        for service in [
            "memory",
            "MeMoRy",
            " \tmemory ",
            "memory://",
            "MeMoRy:///archive?token=uri-secret",
        ] {
            let mut config = test_config("root");
            config.service = service.into();
            config.options.clear();

            assert!(matches!(
                config.operator_uri(),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_empty_or_malformed_service_when_parsing_should_reject_without_exposing_secrets() {
        for service in ["", " \t", "s3://[uri-secret", "file://[uri-secret"] {
            let mut config = test_config("root");
            config.service = service.into();

            let error = config.operator_uri().expect_err("invalid service");
            assert!(matches!(&error, Error::InvalidConfigValue(_)));
            assert!(!error.to_string().contains("uri-secret"));
        }
    }

    #[test]
    fn given_unknown_service_when_opening_should_fail_without_exposing_secrets() {
        let runtime = Runtime::new().expect("runtime should start");
        for service in [
            "unknown://user:uri-secret@bucket/path?token=uri-secret",
            "unknown:uri-secret",
        ] {
            let mut config = test_config("root");
            config.service = service.into();

            let error = runtime
                .block_on(build_operator(&config))
                .expect_err("unknown service");
            assert!(matches!(&error, Error::InitError(_)));
            assert!(!error.to_string().contains("uri-secret"));
        }
    }

    #[test]
    fn given_missing_or_ambiguous_identity_segments_when_validating_should_reject_template() {
        for template in [
            "{topic}/{partition_id}/{offset}",
            "{stream}/{partition_id}/{offset}",
            "{stream}{topic}/{partition_id}/{offset}",
            "{stream}-{topic}/{partition_id}/{offset}",
            "{stream}/{topic}{sequence}/{offset}",
            "{stream}-{sequence}/{topic}/{offset}",
        ] {
            let mut config = test_config("root");
            config.path_template = template.to_string();

            assert!(matches!(
                config.validate(),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_uri_and_option_credentials_when_deserializing_should_redact_debug_output() {
        let config: OpenDalSinkConfig = serde_json::from_value(serde_json::json!({
            "service": "s3://access:uri-secret@bucket/path?token=query-secret",
            "options": {"access_key_id": "option-secret"}
        }))
        .expect("URI and options should deserialize");
        let debug = format!("{config:?}");
        for secret in ["uri-secret", "query-secret", "option-secret"] {
            assert!(!debug.contains(secret));
        }
    }

    #[test]
    fn given_invalid_output_format_when_validating_should_reject_config() {
        let mut config = test_config("root");
        config.output_format = "unknown".to_owned();
        assert!(matches!(
            config.validate(),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_invalid_object_limit_when_validating_should_reject_config() {
        for limit in ["invalid", "0B", "5001MiB"] {
            let mut config = test_config("root");
            config.max_file_size = Some(limit.to_owned());
            assert!(matches!(
                config.validate(),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_invalid_write_timeout_when_validating_should_reject_config() {
        for timeout in [
            "",
            "not-a-duration",
            "60",
            "-1s",
            "0",
            "0s",
            "unlimited",
            "disabled",
            "none",
            "0ms",
            "24h1ns",
            "25h",
            "18446744073709551615s",
            "18446744073709551616s",
        ] {
            let mut config = test_config("root");
            config.write_timeout = Some(timeout.to_string());

            assert!(matches!(
                config.validate(),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_valid_write_timeout_when_validating_should_accept_boundaries_and_ordinary_settings() {
        for (timeout, expected) in [
            ("1ns", Duration::from_nanos(1)),
            ("60s", Duration::from_secs(60)),
            ("15m", Duration::from_mins(15)),
            ("24h", Duration::from_hours(24)),
        ] {
            let mut config = test_config("root");
            config.write_timeout = Some(timeout.to_string());

            assert_eq!(
                config.validate().expect("valid duration").write_timeout,
                expected
            );
        }
    }

    #[test]
    fn given_case_insensitive_duplicate_options_when_parsing_should_reject_ambiguous_values() {
        for (lowercase, uppercase) in [
            ("root", "ROOT"),
            ("access_key_id", "ACCESS_KEY_ID"),
            ("atomic_write_dir", "ATOMIC_WRITE_DIR"),
        ] {
            let mut config = test_config("root");
            let _: Option<_> = config.options.insert(
                lowercase.to_string(),
                SecretString::from("first-option-secret"),
            );
            let _: Option<_> = config.options.insert(
                uppercase.to_string(),
                SecretString::from("second-option-secret"),
            );

            let error = config.operator_uri().expect_err("duplicate option");
            assert!(matches!(&error, Error::InvalidConfigValue(_)));
            assert!(!error.to_string().contains("option-secret"));
        }
    }

    #[test]
    fn given_file_alias_and_uppercase_options_when_writing_should_use_custom_atomic_directory() {
        let directory = tempfile::tempdir().expect("test directory");
        let root = directory.path().join("archive");
        let atomic_directory = directory.path().join("custom-atomic-directory");
        let mut config = test_config("unused");
        config.service = " \tFiLe ".into();
        config.options = BTreeMap::from([
            (
                "ROOT".to_owned(),
                root.to_string_lossy().into_owned().into(),
            ),
            (
                "ATOMIC_WRITE_DIR".to_owned(),
                atomic_directory.to_string_lossy().into_owned().into(),
            ),
        ]);

        assert_filesystem_write(&config, &root);
        assert!(atomic_directory.is_dir());
        assert!(!root.join(".iggy-opendal-tmp").exists());
    }

    #[test]
    fn given_filesystem_name_or_uri_when_writing_should_use_atomic_storage_under_root() {
        for service in ["fs", "fs://", "file://"] {
            let directory = tempfile::tempdir().expect("test directory");
            let root = directory.path().join("Mixed Case Archive");
            let mut config = test_config(&root.to_string_lossy());
            if service.ends_with("://") {
                config.service = format!("{service}{}", root.display())
                    .replace(' ', "%20")
                    .into();
                config.options.clear();
            }

            assert_filesystem_write(&config, &root);
            assert!(root.join(".iggy-opendal-tmp").is_dir());
        }
    }

    #[test]
    fn given_filesystem_uri_and_explicit_options_when_writing_should_use_effective_option_paths() {
        let directory = tempfile::tempdir().expect("test directory");
        let uri_root = directory.path().join("UriRoot");
        let root = directory.path().join("OptionRoot");
        let atomic_directory = directory.path().join("AtomicDirectory");
        let mut config = test_config(&root.to_string_lossy());
        config.service = format!("file://{}?root=&atomic_write_dir=", uri_root.display()).into();
        let _: Option<_> = config.options.insert(
            "atomic_write_dir".to_string(),
            SecretString::from(atomic_directory.to_string_lossy().into_owned()),
        );

        assert_filesystem_write(&config, &root);
        assert!(atomic_directory.is_dir());
        assert!(!uri_root.exists());
    }

    #[test]
    fn given_a_remote_filesystem_uri_when_opening_should_not_write_to_a_local_directory() {
        let directory = tempfile::tempdir().expect("test directory");
        let root = directory.path().join("archive");
        let runtime = Runtime::new().expect("runtime should start");
        for scheme in ["fs", "file"] {
            let mut config = test_config(&root.to_string_lossy());
            config.service = format!("{scheme}://backup/archive").into();
            assert!(matches!(
                runtime.block_on(build_operator(&config)),
                Err(Error::InvalidConfigValue(_))
            ));
            assert!(!root.exists());
        }
    }

    #[test]
    fn given_filesystem_without_root_when_opening_should_reject_config() {
        let runtime = Runtime::new().expect("runtime should start");
        for service in ["fs", "fs://", "fs://archive", "file:///", "file://archive"] {
            let mut config = test_config("unused");
            config.service = service.into();
            config.options.clear();
            assert!(matches!(
                runtime.block_on(build_operator(&config)),
                Err(Error::InvalidConfigValue(_))
            ));
        }
    }

    #[test]
    fn given_empty_fs_option_when_opening_should_not_fall_back_to_the_uri_or_default() {
        let directory = tempfile::tempdir().expect("test directory");
        let root = directory.path().join("archive");
        let runtime = Runtime::new().expect("runtime should start");
        for option in ["ROOT", "ATOMIC_WRITE_DIR"] {
            for from_query in [false, true] {
                let mut config = test_config("unused");
                config.options.clear();
                config.service = if from_query {
                    format!("file://{}?{option}=", root.display())
                } else {
                    let _: Option<_> = config.options.insert(option.to_owned(), "".into());
                    format!("file://{}", root.display())
                }
                .into();

                assert!(matches!(
                    runtime.block_on(build_operator(&config)),
                    Err(Error::InvalidConfigValue(_))
                ));
                assert!(!root.exists());
            }
        }
    }

    #[test]
    fn given_atomic_directory_is_a_file_when_opening_should_reject_without_leaking_path() {
        let runtime = Runtime::new().expect("runtime should start");
        for use_uri in [false, true] {
            let directory = tempfile::tempdir().expect("test directory");
            let root = directory.path().join("archive");
            let atomic_directory = directory.path().join("atomic-option-secret");
            fs::write(&atomic_directory, b"not a directory").expect("blocking file");
            let mut config = test_config(&root.to_string_lossy());
            if use_uri {
                config.service = format!(
                    "fs://{}?atomic_write_dir={}",
                    root.display(),
                    atomic_directory.display()
                )
                .into();
                config.options.clear();
            } else {
                let _: Option<_> = config.options.insert(
                    "atomic_write_dir".to_string(),
                    SecretString::from(atomic_directory.to_string_lossy().into_owned()),
                );
            }

            let error = runtime
                .block_on(build_operator(&config))
                .expect_err("not a directory");
            assert!(matches!(&error, Error::InitError(_)));
            assert!(!error.to_string().contains("atomic-option-secret"));
            assert_eq!(
                fs::read(atomic_directory).expect("blocking file"),
                b"not a directory"
            );
        }
    }

    async fn build_operator(config: &OpenDalSinkConfig) -> Result<Operator, Error> {
        config.build_operator(&config.validate()?).await
    }

    fn assert_filesystem_write(config: &OpenDalSinkConfig, root: &Path) {
        let runtime = Runtime::new().expect("runtime should start");
        runtime.block_on(async {
            let operator = build_operator(config)
                .await
                .expect("filesystem should open");
            let _: opendal::Metadata = operator
                .write("archived.jsonl", r#"{"value":1}"#)
                .await
                .expect("archive should be written");
        });
        assert_eq!(
            fs::read(root.join("archived.jsonl")).expect("archived record"),
            br#"{"value":1}"#
        );
    }

    pub fn test_config(root: &str) -> OpenDalSinkConfig {
        OpenDalSinkConfig {
            service: "fs".into(),
            path_prefix: Some("iggy/messages".to_string()),
            path_template: default_path_template(),
            options: BTreeMap::from([("root".to_string(), SecretString::from(root.to_string()))]),
            output_format: default_output_format(),
            include_metadata: false,
            include_headers: false,
            max_attempts: Some(1),
            retry_delay: None,
            max_file_size: None,
            write_timeout: None,
            if_not_exists: None,
            verbose_logging: None,
        }
    }
}
