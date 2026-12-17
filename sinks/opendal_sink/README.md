# Apache Iggy OpenDAL Sink Connector

Writes Iggy messages to storage services supported by Apache OpenDAL.

## Configuration

```toml
type = "sink"
key = "opendal"
enabled = true
version = 0
name = "OpenDAL sink"
path = "libiggy_connector_opendal_sink"
plugin_config_format = "toml"
plugin_options_env = true
verbose = false
benchmark = false

[[streams]]
stream = "events"
topics = ["orders"]
schema = "json"
batch_length = 100
consumer_group = "opendal_sink"

[plugin_config]
service = "fs"
path_prefix = "archive"
path_template = "{stream}/{topic}/{date}/{hour}"
output_format = "json_lines"
include_metadata = true
include_headers = false
max_attempts = 3
retry_delay = "1s"
max_file_size = "8MiB"
write_timeout = "60s"
if_not_exists = false
verbose_logging = false

[plugin_config.options]
root = "/var/lib/iggy-objects"
```

### Plugin options

| Option             | Type     | Default                          | Description                                                                            |
| ------------------ | -------- | -------------------------------- | -------------------------------------------------------------------------------------- |
| `service`          | String   | **required**                     | OpenDAL service name or URI                                                            |
| `path_prefix`      | String   | empty                            | Prefix before the rendered object path                                                 |
| `path_template`    | String   | `{stream}/{topic}/{date}/{hour}` | Object directory template                                                              |
| `options`          | Map      | empty                            | Secret OpenDAL options as quoted TOML strings; values of other types will fail to load |
| `output_format`    | String   | `json_lines`                     | `json_lines` (also accepts `jsonl` or `jsonlines`), `json_array`, or `raw`             |
| `include_metadata` | Boolean  | `true`                           | Add message metadata to JSON output                                                    |
| `include_headers`  | Boolean  | `false`                          | Add message headers to JSON output                                                     |
| `max_attempts`     | Integer  | `3`                              | Total write attempts (`max_retries` alias)                                             |
| `retry_delay`      | Duration | `1s`                             | Delay before the first retry                                                           |
| `max_file_size`    | Size     | `8MiB`                           | Object rotation target, including JSON framing                                         |
| `write_timeout`    | Duration | `60s`                            | Shared write and retry time limit for one `consume()` call                             |
| `if_not_exists`    | Boolean  | `false`                          | Reject writes that would replace an existing object                                    |
| `verbose_logging`  | Boolean  | `false`                          | Log each consumed batch at info level                                                  |

The `service` option accepts a name or a URI, such as
`file:///var/lib/iggy-objects`. OpenDAL parses the URI. Values in `options`
replace URI query options.

### Filesystem atomic writes

The `fs` service (also available as `file`) writes to a temporary file, then
stages the complete file beside its destination. By default, temporary files go in
`<root>/.iggy-opendal-tmp`. Use `plugin_config.options.atomic_write_dir` to
choose another directory on the same filesystem as `root`.

A `root` option takes precedence over the filesystem URI path. If no `root`
option is set, the URI must include a path. Empty `root` and `atomic_write_dir`
options are invalid. Filesystem URIs must omit the host or use `localhost`.
At startup, the sink checks the full archive path under the resolved root
and the length of each component. It reserves space for each stream and
topic name and uses the maximum widths of time and partition variables.
If the path cannot fit, the sink rejects the configuration.

The sink publishes the staged file by rename. With `if_not_exists = true`,
it creates a hard link instead, so two writers cannot replace each other's
files. This requires hard link support. The startup probe checks it.

An operating system call already in progress can finish after a timeout.
Failed cleanup can leave temporary files or `.iggy-stage-*` siblings that
you need to remove manually. OpenDAL syncs the file before publication.
On Unix, the sink also syncs the destination directory and its ancestors
up to the archive root. A sync failure counts as a write failure even if
the file is already visible.

### Default services

The sink's default crate feature enables these OpenDAL services:

- Azure Blob Storage
- Filesystem
- Google Cloud Storage
- Amazon S3 and compatible stores

The `memory` service is not supported because it loses all data when the
operator stops.

Use `--no-default-features` when building to disable the four default services.

### Additional services

When building the sink directly, enable another OpenDAL service through Cargo's
feature syntax. For example, this command builds the sink with CompFS and
without the default services:

```bash
cargo build --release -p iggy_connector_opendal_sink \
    --no-default-features \
    --features opendal/services-compfs
```

See the [complete list of OpenDAL service features][opendal-service-features]
for other values accepted by `--features`.

[opendal-service-features]: https://github.com/apache/opendal/blob/main/core/Cargo.toml

### S3 example

```toml
[plugin_config]
service = "s3"
path_prefix = "archive"

# OpenDAL-specific options go into plugin_config.options
[plugin_config.options]
bucket = "iggy-events"
region = "us-east-1"
access_key_id = "..."
secret_access_key = "..."
# endpoint = "http://localhost:9000"
```

### Backend options from environment variables

With the local provider, set `plugin_options_env = true` at the top level
of the connector file, before `[[streams]]`, and declare `[plugin_config.options]`.
Leave the table empty to supply all options from the environment. For example:

```bash
export IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_OPTIONS_ENDPOINT="http://localhost:9000"
export IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_OPTIONS_ACCESS_KEY_ID="..."
export IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_OPTIONS_SECRET_ACCESS_KEY="..."
```

Names match existing options case-insensitively and retain underscores.
Values remain strings. For S3 and Google Cloud Storage, a bucket in the URI
takes precedence over the `bucket` option. The same applies to the Azure Blob
`container`. On all three services, a nonempty URI path overrides `options.root`.
For example, `s3://bucket/archive` keeps `archive` even if
`IGGY_CONNECTORS_SINK_OPENDAL_PLUGIN_CONFIG_OPTIONS_ROOT` specifies another directory.
Use a service name such as `s3` to set both the bucket and root from the environment.

### Object layout

Each object path contains an optional prefix, the rendered path template, and a
batch filename:

```text
{path_prefix}/{rendered_path_template}/{partition_id:05}-{offset_start:020}-{offset_end:020}-{digest}.{extension}
```

The digest is the 64-character lowercase BLAKE3 hash of the exact bytes
written to storage. If a topic is recreated and offsets restart, different
content gets a different key. Identical bytes at the same path and offsets
reuse the key, including on retries.

The default `{stream}/{topic}/{date}/{hour}` template produces paths such as:

```text
archive/events/orders/2024-03-16/14/00007-00000000000000000042-00000000000000000141-6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85.bin
```

A custom `path_template` must include both `{stream}` and `{topic}`.
Each occurrence must occupy a complete segment, as in `{stream}/{topic}`.
The `{partition}` variable is optional. The partition ID and offset range
are always present in the filename.
Outer slashes are ignored. Do not use parent directory components, Windows
roots or drive prefixes in `path_prefix` or `path_template`.

The sink keeps `a-z`, `0-9`, `_` and `-` in names. It percent-encodes other
UTF-8 bytes, including uppercase letters (`Orders` becomes `%4Frders`).
For `.` and `..`, or names longer than 255 bytes after encoding, the segment
is `~` followed by the BLAKE3 digest of the original name in lowercase hex.
The filesystem sink uses a lower threshold if the filesystem's name limit
or the space available per name in the full path is less than 255 bytes.

Output formats:

- `json_lines` writes one JSON object per line and uses `.jsonl`.
- `json_array` writes one JSON array and uses `.json`.
- `raw` concatenates payloads without separators and uses `.bin`. It preserves
  `Proto` text but reserializes decoded JSON. For the original wire bytes,
  use `schema = "raw"` without transforms that change the payload.

JSON output always includes `payload`. Two independent flags control the other fields:

- `include_metadata = true` adds `offset`, `timestamp`, `stream`, `topic`
  and `partition_id`. The sink truncates the message timestamp to whole
  seconds and writes it in UTC in RFC 3339 format.
- `include_headers = true` adds `headers` when the message has headers,
  even if `include_metadata = false`.

Raw output ignores both flags.

Headers use the SDK's JSON format. Each value has `data` and `data_encoding`
(`utf8` or `base64`). Ordinary string keys keep their names. Typed keys and
strings beginning with `~` have a prefix so that distinct headers stay
distinct. For example, string `"1"` and integer `1` of type `int32` appear as
`"1"` and `"~int32:1"`.

In JSON output, `Raw`, `FlatBuffer`, and `Avro` payloads become Base64 strings,
even if the bytes contain valid JSON. This preserves the original bytes and
keeps each JSON Lines record on one line. `Json` payloads stay as structured
JSON. `Proto` payloads also stay as structured JSON if they contain a JSON
document; otherwise, they become strings, as do `Text` payloads.

### Object limits and write timeouts

Each batch is written without keeping a buffer between `consume()` calls.
`max_file_size` is an object rotation target, including JSON brackets,
commas, and line endings. Larger batches are split at message boundaries.
The default is 8 MiB, with values from 1 byte to 5000 MiB allowed.
A valid message above the target is written alone, without loss of data.
`batch_length` limits the number of messages in a batch, not their total size.

`write_timeout` must be greater than zero and no more than 24 hours.
One `consume()` call shares this time limit across all object writes,
including writer creation, writing, closing, retries, and retry delays.
The limit does not increase with object size. Failed or timed-out writers
are aborted before a retry. Each abort or cleanup operation can take up to
5 more seconds.
`max_attempts` allows 1 to 3 attempts per object, including the first write.
All attempts use the same object key, so retries do not create duplicate objects.

The sink supports only `at_most_once` delivery. The runtime commits consumer offsets when it polls
messages, before the sink writes them. If all write attempts fail, the batch
is not replayed. This can leave permanent gaps in the archive.

### Startup access check

At startup, the sink writes a small object with a unique name under
`path_prefix`. If the write fails, the sink will not start. Use the final
service endpoint. The sink does not follow HTTP redirects.
With `if_not_exists = true`, it tries to write the same object again.
The backend must reject the second write because the object exists.

The sink tries to delete the probe, but deletion is not required for startup.
Write-only credentials can leave a probe object that you must remove manually.

### Path template variables

The first message in each object sets its time variables. A change of
hour or date does not split an object.

| Variable      | Value                                                    |
| ------------- | -------------------------------------------------------- |
| `{stream}`    | Stream name                                              |
| `{topic}`     | Topic name                                               |
| `{partition}` | Partition ID without padding                             |
| `{date}`      | Message timestamp date in UTC, formatted as `YYYY-MM-DD` |
| `{hour}`      | Message timestamp hour in UTC, formatted as `00` to `23` |
| `{timestamp}` | Message timestamp as Unix milliseconds                   |

File extensions are selected by `output_format`: `jsonl`, `json`, or `bin`.

## Building

Build the sink with its default services:

```bash
cargo build --release -p iggy_connector_opendal_sink
```

Build without the default services:

```bash
cargo build --release -p iggy_connector_opendal_sink --no-default-features
```

The plugin is created at `target/release/libiggy_connector_opendal_sink.{so,dylib,dll}`.
Run the runtime from the same build directory or set `path` to the plugin location.
