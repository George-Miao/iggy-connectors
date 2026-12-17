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

use std::{
    collections::{HashMap, HashSet},
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use iggy_connector_testing::{
    floci::{self, ACCESS_KEY, FlociContainer, REGION, SECRET_KEY},
    unique_container_name,
};
use integration::harness::{TestBinaryError, TestFixture};
use s3::Bucket;
use tempfile::TempDir;
use tokio::time::sleep;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate, matchers::method};

const CONFIG_DIR_ENV: &str = "IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR";
const PLUGIN: &str = "libiggy_connector_opendal_sink";
const TEST_BUCKET: &str = "iggy-opendal-test";
const POLL_ATTEMPTS: usize = 100;
const POLL_INTERVAL: Duration = Duration::from_millis(50);

pub struct OpenDalSinkFixture {
    config_dir: TempDir,
    object_root: PathBuf,
}

impl OpenDalSinkFixture {
    pub async fn wait_for_object(
        &self,
        offset_start: u64,
        offset_end: u64,
        expected: &[u8],
    ) -> Result<(), TestBinaryError> {
        let path = self
            .object_root
            .join(batch_key(offset_start, offset_end, expected));

        for _ in 0..POLL_ATTEMPTS {
            match tokio::fs::read(&path).await {
                Ok(payload) if payload == expected => return Ok(()),
                Ok(_) => sleep(POLL_INTERVAL).await,
                Err(error) if error.kind() == ErrorKind::NotFound => sleep(POLL_INTERVAL).await,
                Err(source) => return Err(TestBinaryError::FileSystemError { path, source }),
            }
        }

        Err(TestBinaryError::InvalidState {
            message: format!(
                "OpenDAL object did not contain the expected payload: {}",
                path.display()
            ),
        })
    }
}

pub fn batch_key(offset_start: u64, offset_end: u64, payload: &[u8]) -> String {
    format!(
        "iggy/messages/test_stream/test_topic/\
         00000-{offset_start:020}-{offset_end:020}-{}.jsonl",
        blake3::hash(payload)
    )
}

#[async_trait]
impl TestFixture for OpenDalSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let config_dir = TempDir::new()?;
        let object_root = config_dir.path().join("objects");
        fs::create_dir(&object_root)?;

        let root = toml::Value::String(object_root.display().to_string());
        write_config(
            config_dir.path(),
            "fs",
            &format!("[plugin_config.options]\nroot = {root}\n"),
            1,
        )?;

        Ok(Self {
            config_dir,
            object_root,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([(
            CONFIG_DIR_ENV.to_string(),
            self.config_dir.path().display().to_string(),
        )])
    }
}

pub struct OpenDalShippedConfigSinkFixture {
    directory: TempDir,
}

impl OpenDalShippedConfigSinkFixture {
    pub fn object_root(&self) -> PathBuf {
        self.directory.path().join("objects")
    }
}

#[async_trait]
impl TestFixture for OpenDalShippedConfigSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            directory: TempDir::new()?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([
            (
                "IGGY_CONNECTORS_SINK_OPENDAL_PATH".to_owned(),
                PLUGIN.to_owned(),
            ),
            (
                "IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_OPTIONS_ROOT".to_owned(),
                self.object_root().display().to_string(),
            ),
        ])
    }
}

pub struct OpenDalS3SinkFixture {
    floci: FlociContainer,
    pub bucket: Box<Bucket>,
    config_dir: TempDir,
}

impl OpenDalS3SinkFixture {
    pub async fn list_objects(&self) -> Vec<String> {
        self.bucket
            .list(String::new(), None)
            .await
            .expect("bucket should be readable")
            .into_iter()
            .flat_map(|page| page.contents)
            .map(|object| object.key)
            .collect()
    }
}

#[async_trait]
impl TestFixture for OpenDalS3SinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let floci = FlociContainer::start(None, &unique_container_name("floci-opendal")).await?;
        let bucket = floci::create_bucket(&floci.endpoint, TEST_BUCKET).await?;
        let config_dir = TempDir::new()?;
        write_config(config_dir.path(), "s3", "[plugin_config.options]\n", 3)?;
        Ok(Self {
            floci,
            bucket,
            config_dir,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = HashMap::from([(
            CONFIG_DIR_ENV.to_owned(),
            self.config_dir.path().display().to_string(),
        )]);
        for (name, value) in [
            ("ROOT", "/".to_string()),
            ("BUCKET", TEST_BUCKET.to_string()),
            ("REGION", REGION.to_string()),
            ("ENDPOINT", self.floci.endpoint.clone()),
            ("ACCESS_KEY_ID", ACCESS_KEY.to_string()),
            ("SECRET_ACCESS_KEY", SECRET_KEY.to_string()),
            ("DISABLE_CONFIG_LOAD", "true".to_string()),
            ("ENABLE_VIRTUAL_HOST_STYLE", "false".to_string()),
        ] {
            envs.insert(
                format!("IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_OPTIONS_{name}"),
                value,
            );
        }
        envs
    }
}

pub struct OpenDalControlledS3SinkFixture<const WRITE_TIMEOUT_SECS: u64 = 60> {
    _server: MockServer,
    state: Arc<Mutex<S3WriteState>>,
    config_dir: TempDir,
}

impl<const WRITE_TIMEOUT_SECS: u64> OpenDalControlledS3SinkFixture<WRITE_TIMEOUT_SECS> {
    pub fn fail_next_writes(&self, count: usize) {
        self.state.lock().expect("S3 state lock").response = S3WriteResponse::Temporary(count);
    }

    pub fn deny_writes(&self) {
        self.state.lock().expect("S3 state lock").response = S3WriteResponse::Permanent;
    }

    pub fn delay_writes(&self, delay: Duration) {
        self.state.lock().expect("S3 state lock").response = S3WriteResponse::Delayed(delay);
    }

    pub fn take_object_requests(&self) -> Vec<Request> {
        std::mem::take(&mut self.state.lock().expect("S3 state lock").requests)
    }

    pub fn on_restart(&self, response: S3ProbeResponse) {
        let mut state = self.state.lock().expect("S3 state lock");
        state.probe_attempts.clear();
        state.probe_response = response;
    }

    pub fn take_probe_attempts(&self) -> Vec<S3ProbeAttempt> {
        std::mem::take(&mut self.state.lock().expect("S3 state lock").probe_attempts)
    }

    pub fn assert_retained_probe(&self, path: &str) {
        let state = self.state.lock().expect("S3 state lock");
        assert_eq!(state.probes.len(), 1);
        assert!(state.probes.contains(path));
        assert_eq!(
            state
                .delete_attempts
                .last()
                .map(|(key, status)| (key.as_str(), *status)),
            Some((path, 403))
        );
    }
}

#[async_trait]
impl<const WRITE_TIMEOUT_SECS: u64> TestFixture
    for OpenDalControlledS3SinkFixture<WRITE_TIMEOUT_SECS>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let server = MockServer::start().await;
        let state = Arc::new(Mutex::new(S3WriteState::default()));
        Mock::given(method("PUT"))
            .respond_with(S3WriteResponder(Arc::clone(&state)))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .respond_with(S3DeleteResponder(Arc::clone(&state)))
            .mount(&server)
            .await;

        let config_dir = TempDir::new()?;
        let endpoint = toml::Value::String(server.uri());
        let options = format!(
            r#"[plugin_config.options]
bucket = "{TEST_BUCKET}"
region = "{REGION}"
endpoint = {endpoint}
access_key_id = "{ACCESS_KEY}"
secret_access_key = "{SECRET_KEY}"
"#
        );
        write_config(config_dir.path(), "s3", &options, 3)?;

        Ok(Self {
            _server: server,
            state,
            config_dir,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([
            (
                CONFIG_DIR_ENV.to_string(),
                self.config_dir.path().display().to_string(),
            ),
            (
                "IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_WRITE_TIMEOUT".to_owned(),
                format!("{WRITE_TIMEOUT_SECS}s"),
            ),
            (
                "IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_MAX_FILE_SIZE".to_string(),
                "1B".to_string(),
            ),
            (
                "IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_IF_NOT_EXISTS".to_string(),
                "true".to_string(),
            ),
        ])
    }
}

#[derive(Debug)]
pub struct S3ProbeAttempt {
    pub path: String,
    pub conditional: bool,
    pub status: u16,
}

#[derive(Default)]
struct S3WriteState {
    response: S3WriteResponse,
    requests: Vec<Request>,
    probe_response: S3ProbeResponse,
    probe_attempts: Vec<S3ProbeAttempt>,
    probes: HashSet<String>,
    delete_attempts: Vec<(String, u16)>,
}

#[derive(Default)]
enum S3WriteResponse {
    #[default]
    Success,
    Temporary(usize),
    Permanent,
    Delayed(Duration),
}

#[derive(Default)]
pub enum S3ProbeResponse {
    #[default]
    Normal,
    DeniedWrite,
    DeniedDelete,
    AcceptDuplicate,
}

struct S3WriteResponder(Arc<Mutex<S3WriteState>>);

impl Respond for S3WriteResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        self.0.lock().expect("S3 state lock").put(request)
    }
}

impl S3WriteState {
    fn put(&mut self, request: &Request) -> ResponseTemplate {
        let success = ResponseTemplate::new(200)
            .insert_header("ETag", "\"d41d8cd98f00b204e9800998ecf8427e\"");
        // Probe responses are independent of the object write failure plan.
        if request.url.path().contains("/.iggy-write-probe-") {
            let path = request.url.path().to_string();
            let conditional = request
                .headers
                .get("if-none-match")
                .is_some_and(|value| value == "*");
            let status = match self.probe_response {
                S3ProbeResponse::DeniedWrite => 403,
                S3ProbeResponse::AcceptDuplicate => 200,
                S3ProbeResponse::Normal | S3ProbeResponse::DeniedDelete => {
                    if conditional && self.probes.contains(&path) {
                        412
                    } else {
                        200
                    }
                }
            };
            self.probe_attempts.push(S3ProbeAttempt {
                path: path.clone(),
                conditional,
                status,
            });
            return match status {
                403 => s3_error(403, "AccessDenied", "Access Denied"),
                412 => s3_error(412, "PreconditionFailed", "Object already exists"),
                _ => {
                    self.probes.insert(path);
                    success
                }
            };
        }

        self.requests.push(request.clone());
        match &mut self.response {
            S3WriteResponse::Temporary(remaining) if *remaining > 0 => {
                *remaining -= 1;
                s3_error(503, "SlowDown", "Please reduce your request rate.")
            }
            S3WriteResponse::Permanent => s3_error(403, "AccessDenied", "Access Denied"),
            S3WriteResponse::Delayed(delay) => success.set_delay(*delay),
            S3WriteResponse::Success | S3WriteResponse::Temporary(_) => success,
        }
    }
}

struct S3DeleteResponder(Arc<Mutex<S3WriteState>>);

impl Respond for S3DeleteResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let mut state = self.0.lock().expect("S3 state lock");
        let path = request.url.path().to_string();
        let status = if matches!(state.probe_response, S3ProbeResponse::DeniedDelete) {
            403
        } else {
            state.probes.remove(&path);
            204
        };
        state.delete_attempts.push((path, status));
        drop(state);
        if status == 403 {
            s3_error(403, "AccessDenied", "Access Denied")
        } else {
            ResponseTemplate::new(204)
        }
    }
}

fn s3_error(status: u16, code: &str, message: &str) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_raw(
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{message}</Message><RequestId>iggy-opendal-test</RequestId></Error>"#
        ),
        "application/xml",
    )
}

fn write_config(
    config_dir: &Path,
    service: &str,
    options: &str,
    max_attempts: u32,
) -> Result<(), TestBinaryError> {
    let config = format!(
        r#"type = "sink"
key = "opendal"
enabled = true
version = 0
name = "OpenDAL sink"
path = "{PLUGIN}"
plugin_config_format = "toml"
plugin_options_env = true
verbose = false
benchmark = false

[[streams]]
stream = "test_stream"
topics = ["test_topic"]
schema = "json"
batch_length = 100
consumer_group = "opendal_sink_integration"

[plugin_config]
service = "{service}"
path_prefix = "iggy/messages"
path_template = "{{stream}}/{{topic}}"
output_format = "json_lines"
include_metadata = false
include_headers = false
max_attempts = {max_attempts}
retry_delay = "1ms"
verbose_logging = false

{options}"#
    );
    let config_path = config_dir.join("opendal.toml");
    fs::write(&config_path, config).map_err(|source| TestBinaryError::FileSystemError {
        path: config_path,
        source,
    })
}
