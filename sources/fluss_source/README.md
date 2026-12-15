# Apache Fluss source connector

Reads rows from an [Apache Fluss](https://fluss.apache.org/) log table and publishes them to an Apache Iggy stream as JSON.

Each Fluss row becomes one Apache Iggy message. Offsets are tracked per bucket and persisted through the runtime state API, so a restart resumes where the previous run stopped.
Offsets only advance once the runtime acknowledges a delivered batch. A rejected batch is kept and sent again on the next poll, and a poll that fails partway points the scanner back at the last acknowledged offsets before it reads on. The start position is saved on its own before anything is read, so a restart does not resolve `latest` again past rows written in between, even when reads fail or those rows are rejected.
After five rejected batches in a row the source stops and needs a manual connector restart.

## Configuration

| Field | Required | Default | Description |
| ----- | -------- | ------- | ----------- |
| `bootstrap_servers` | yes | | Coordinator server address, for example `localhost:9123`, or several of them separated by commas. The connector resolves the names itself each time it connects, each within half of `request_timeout`, and hands the client the addresses. When the check that runs once per `request_timeout` gets only errors back, and the address a name would get now (its first IPv4 address, or else its first IPv6 one) is not the one the client has, it connects again. |
| `database` | yes | | Apache Fluss database name. |
| `table` | yes | | Apache Fluss table name. |
| `table_type` | no | `log` | Only `log` is accepted. See [Limitations](#limitations). |
| `starting_offset` | no | `earliest` | `earliest`, `latest` (both resolved to offsets at startup), or an explicit non-negative offset such as `128`. Applies to the first start only, while no offsets are saved. An explicit offset is used as is for every bucket, so it suits a table whose bucket offsets you know, such as one with a single bucket. Once offsets are saved, a bucket they do not hold was added to the table later, and the next start reads it from its beginning. |
| `columns` | no | all columns | Columns written to each message. Must name at least one column, and no column twice. The order of the fields is not kept: the runtime decodes each JSON object and encodes it again, and an object of more than 32 fields comes out in another order. They are picked after the rows are read, so the server still sends every column: a projection pushed down to `fluss-rs` 1.0 fails on rows tiered to remote storage before a column was added. |
| `poll_interval` | no | `1s` | Delay before each poll. While rows are known to be waiting the next poll starts at once, see [Reading a backlog](#reading-a-backlog). After a failed poll the delay is at least `1s`, since the connector is polled again right after an error. The delay never runs past a planned reconnect. |
| `poll_timeout` | no | `5s` | How long a single server poll waits for records. It and `poll_interval` cannot both be zero. Must not exceed `1day`. |
| `request_timeout` | no | `30s` | How long the cluster may take to answer. Opening fails after that long without an answer. While reading, the connector asks each bucket leader for its end offset, and the coordinator for the table id, once per `request_timeout`. When either gets no answer in time it reports an error and connects again from the last acknowledged offsets. Must be greater than 0 and must not exceed `1day`. |
| `batch_size` | no | `500` | Maximum records returned per poll (`scanner.log.max-poll-records`). Must be greater than 0. |
| `payload_format` | no | `json` | Only `json` is accepted. See [Limitations](#limitations). |
| `include_metadata` | no | `false` | Adds `_fluss_bucket`, `_fluss_offset` and `_fluss_timestamp` (the record timestamp in epoch milliseconds) to each JSON object. While it is on, a column that `columns` selects is rejected at startup when its name starts with `_fluss_`, since it would be overwritten. A column left out of `columns` is not checked. |
| `sasl_username` | no | | Enables SASL/PLAIN together with `sasl_password`. Set both or neither. `fluss-rs` 1.0 has no TLS setting, so both cross the network in clear text. Use SASL only on a network you trust. |
| `sasl_password` | no | | The connector never logs it and `/stats` never shows it, but the runtime does not redact it: its config API returns the raw plugin config, such as `GET /sources/{key}/configs/plugin`. A password that an environment variable turns into a number, a boolean or a list, such as `12345`, `1.5`, `true` or one in brackets, has to be set in the configuration file, since the connector rejects a value that is not a string. |
| `verbose_logging` | no | `false` | Logs per-batch counts at info instead of debug. |

A `poll_interval`, `poll_timeout` or `request_timeout` that cannot be parsed is replaced by its default, with a warning in the runtime log.

### Reading a backlog

The connector reads again without the `poll_interval` delay in three cases:

- after a read of `batch_size` rows,
- after the short read right behind such a read,
- after a read that left one of its buckets short of the end offset the cluster reported.

The third case covers wide rows. `fluss-rs` fetches at most 1 MiB per bucket, which is fewer rows than the default `batch_size` once a row passes about 2 KiB, so a read of a backlog comes back short of a full batch.

The end offsets come from the request the connector sends with the first poll and then once per `request_timeout`. Rows written after that request count from the next one on, so a table that grows faster than one fetch per `poll_interval` is caught up once per `request_timeout`. A read that returns no rows waits `poll_interval`, or less when a reconnect is planned before it ends.

The last two cases need a `poll_timeout` above zero. With `0s` the next read does not wait for the fetch that is on its way, returns no rows and falls back to `poll_interval`.

## Example

```toml
type = "source"
key = "fluss"
enabled = true
version = 0
name = "Apache Fluss source"
path = "libiggy_connector_fluss_source"

[[streams]]
stream = "fluss_events"
topic = "events"
schema = "json"
batch_length = 100

[plugin_config]
bootstrap_servers = "localhost:9123"
database = "mydb"
table = "events"
poll_interval = "1s"
batch_size = 500
```

The connector produces JSON, so give each `[[streams]]` entry `schema = "json"` or another schema the runtime can encode JSON into. `raw` is not one: the runtime rejects every batch, and the source stops after five of them.

Bring up a local cluster with the [official Docker compose recipe](https://fluss.apache.org/docs/install-deploy/deploying-with-docker/) (ZooKeeper, one coordinator server, one tablet server), then start the connectors runtime. The runtime creates a missing stream and topic itself. A topic you create with the Apache Iggy CLI needs `--durability persisted`, since the runtime refuses a source topic with any other durability.

## Type mapping

| Apache Fluss type | JSON |
| ----------------- | ---- |
| `BOOLEAN` | boolean |
| `TINYINT`, `SMALLINT`, `INT` | number |
| `BIGINT` | number. A value beyond 2^53 loses precision in a consumer that reads JSON numbers as doubles, such as JavaScript |
| `FLOAT`, `DOUBLE` | number, `null` when not finite |
| `CHAR`, `STRING` | string |
| `DECIMAL` | string without an exponent, to keep the full precision, `0.00000012` |
| `DATE` | string, `2024-02-29` |
| `TIME` | string, `12:34:56.789`. A column of more than 3 fractional digits that `columns` selects is rejected at startup, since `fluss-rs` 1.0 reads `TIME` in milliseconds |
| `TIMESTAMP` | string without a timezone, `2023-11-14 22:13:20.123456` |
| `TIMESTAMP_LTZ` | string in UTC, RFC 3339, `2023-11-14T22:13:20.123456+00:00` |
| `BINARY`, `BYTES` | base64 string |
| `ARRAY`, `MAP`, `ROW` | not supported. A column of these types that `columns` selects is rejected at startup, and one left out of `columns` is not checked |

Timestamps keep every fractional digit the column holds, so the default `TIMESTAMP(6)` keeps its microseconds. They are formatted the same way the PostgreSQL source formats them: `TIMESTAMP` carries no timezone and is written without one, while `TIMESTAMP_LTZ` is an instant and is written in UTC.

Rows are decoded with the table schema read when the connector starts. A row written before a column was added carries `null` for it, and a column added after startup stays out of the output until the connector restarts.

Rows the cluster has already moved to remote storage are read from there, with the credentials the cluster hands out. The client reads remote storage on a local file system, S3 or OSS. Reading from a cluster that tiers to another store, such as HDFS, fails. The client downloads those segments into a `fluss-remote-logs*` directory under the system temp directory and removes it when the connector closes, so a runtime that is killed leaves the directory behind.

A client that was replaced while a server stayed silent keeps its directory as well, see [Limitations](#limitations).

Every message carries an `id` derived from its bucket and offset, so a consumer can spot a record replayed after an at-least-once redelivery (the Apache Iggy server does not deduplicate on it).
The id is unique within one table only. Another table, or the same table dropped and created again, produces the same ids, so deduplicate on it only in a topic that one table feeds.
The offset fills the low 64 bits, the bucket the next 32, and the top bit is always set, since a zero id would be replaced with a random one when the message is sent.

The connector also hands the runtime the Fluss record timestamp as `origin_timestamp`, in microseconds. Transforms can read it, but the runtime does not put it on the Apache Iggy message, so Apache Iggy stamps each message with its own time. Turn on `include_metadata` to keep the record timestamp in the payload as `_fluss_timestamp`.

## Limitations

These are limits of this connector, not of the `fluss-rs` client.

- **Primary-key tables are not supported yet.** `fluss-rs` 1.0 reads their changelog, but mapping its insert, update and delete records onto messages is left for a follow-up, so `table_type = "primary_key"` is rejected at startup.
- **`payload_format = "arrow_ipc"` is not implemented yet.** The client does expose an Arrow `RecordBatch` scanner, but it uses a different offset-tracking path, so it is left for a follow-up.
- **Partitioned tables are not supported.** They are detected and rejected at startup.
- **Do not set `exactly_once` for this source.** The runtime's [exactly-once mode](../../runtime/README.md#exactly-once-sources) needs the same messages from the same state, but after a restart the first poll from the saved offsets can return other rows than the batch in flight. A batch with another row count can land twice. On a table with several buckets, one with the same count passes as a duplicate, so its rows are dropped while the offsets move past them.
- **Rows that cannot be converted are skipped.** A value the JSON mapping cannot hold, such as a date beyond what `chrono` represents, fails the same way on every read. Such a row is dropped and logged at error level with its bucket and offset, the offsets move past it, and the number of skipped rows is logged when the connector closes.
- **A stop right after starting from `latest` can miss rows.** The resolved start offsets stay in memory until the batch that carries them alone is acknowledged. That batch is the first poll, sent before anything is read. If the connector crashes or is stopped in that window, the next start resolves `latest` again and misses the rows written in between.
- **A state file that cannot be written keeps that window open.** That batch carries no rows, so rejected rows cannot hold it back. A failed state save does: the runtime rejects the batch, and after five rejections in a row it stops the source with the start offsets still unsaved.
- **An unreadable saved state stops the connector at startup.** Starting over from `starting_offset` could skip rows that were never delivered, `latest` above all, so the connector refuses to open until the saved state is removed (the `source_<key>.state` file under the runtime's state path with the default file storage). A saved state that names no table, holds no offsets or holds a negative offset is refused the same way.
  An empty state file is not refused: the file storage reads it as no state, so the connector starts from `starting_offset` again, and from `latest` it skips what was not delivered yet.
- **A saved state only fits the table it was read from.** The state records the table name, its id and when it was created. The connector refuses to open over a state saved for another table, for a table dropped and created again under the same name, or for a table of that name on another cluster, until that state is removed.
- **The reason a start failed is only in the runtime log.** The runtime reports a failed start as a generic initialization error in `last_error`. The SDK logs the cause at error level, as `Failed to open source connector with ID: <id>. <error>`.
- **A cluster outage does not show in the connector status.** While the servers refuse connections, the `fluss-rs` client retries inside each poll and returns no rows, so the source stays `running` and counts no error. Only warnings in the runtime log show the outage. Reading resumes from the same offsets once the cluster is back.
- **A server that stops answering is noticed only after `request_timeout`.** `fluss-rs` 1.0 puts no deadline on a request, so a connection that stays open without answering would leave the scanner waiting on it. The check runs between polls, so it can take `poll_timeout` plus `poll_interval` plus twice `request_timeout` until the connector reports an error. It then connects again from the last acknowledged offsets, after the wait below.
- **The wait before connecting again grows.** It is `poll_interval` or at least `1s` at first and doubles with each further attempt that fails or gets no answer, up to `5m`, or `poll_interval` if that is longer. An answered request for the end offsets starts it over. The buckets of a silent server can lag its return by up to that wait and one more poll.
- **Reading goes on while the connector waits to connect again.** It keeps polling the client it has, so the buckets whose servers answer keep delivering. The read after an attempt or a check that fails polls that client before anything is tried again, so these buckets are read between attempts even when `poll_interval` is as long as the wait.
  An attempt itself holds every bucket for up to twice `request_timeout` while a server is still silent: once for the connection, and once for the end offsets that the new client is asked for before it is read. A check at the cap below holds every bucket for up to `request_timeout`, or three times that while buckets are set aside. A check that gets only errors back holds them for up to half of `request_timeout` more, while it looks up the bootstrap servers again.
- **Connecting again keeps what the connector opened with.** The new client reads the same table with the same columns. If the table was dropped and created again, or one of those columns was dropped, renamed or changed type, polls fail without connecting, and the status stays `running`. A restart reads the columns as they are now, but it refuses the saved state of a table that was created again until you remove that state.
- **A table created again is noticed at the next check.** `fluss-rs` 1.0 ignores the error a scanner gets for a dropped table and returns no rows, so with the end offsets the connector also asks which table goes by the name. The check runs once per `request_timeout`, but not while the connector waits to connect again, and the new client is refused then. Once it is another table, polls fail without connecting, as above.
- **A replaced client is not released while its server stays silent.** `fluss-rs` 1.0 neither cancels the fetch requests of a dropped client nor puts a deadline on them. The client stays in memory with its connections, its buffered fetch responses (up to about 1 MiB per bucket) and its `fluss-remote-logs*` directory, until the server closes them or the runtime stops.
  Once three replaced clients are still waiting, a reconnect that is due checks the client in place instead, and the next attempt follows the next wait, so a long silence holds at most three clients. That check also updates the leaders the client knows, so a bucket whose leader moved to another server is read again. A bucket whose leader stays silent is not read until one of the replaced clients lets go.
  Each check leaves one or two small requests waiting on each server that does not answer, so these requests grow by up to two per silent server for each wait. The wait grows to `5m`, or to `poll_interval` if that is longer. All connectors of the runtime share its file descriptors.
- **An offset outside a bucket's range is not reset.** A `starting_offset`, or an offset restored from the state after retention removed its rows, can fall outside what a bucket still holds. A poll fails on it, one for each such bucket.
  Unless it waits to connect again, the connector asks the cluster what every bucket holds, names the ones outside in the error and sets them aside: it stops fetching them, reads the others on and logs an error for them once per `request_timeout`. The status stays `running`.
- **A bucket set aside is read again when it holds its offset.** That happens when a table grows up to a `starting_offset` past its end. The connector looks once per `request_timeout`, and not while it waits to connect again. The connector sets a bucket aside because `fluss-rs` 1.0 ends a poll at the first fetch that fails and drops the rows it had collected from other buckets, so a bucket that fails every fetch could keep the rows of the others from ever arriving.
- **A reconnect fetches a bucket set aside once more.** The new client starts with every bucket, so a poll fails again for each bucket out of range before it is set aside again.
- **Any other fetch error that repeats on one bucket can hold every bucket back.** Only an offset out of range sets a bucket aside. A bucket whose fetch keeps failing for another reason, such as a corrupt batch or a denied read, fails poll after poll, and with `fluss-rs` 1.0 the rows collected from other buckets in such a poll are dropped and read again.
- **No setting changes a saved offset.** The connector does not move to the earliest or latest offset on its own. To get past an offset out of range, stop the connector, remove the saved state if one was written, and start again with a `starting_offset` that the table holds. Every bucket then starts from it: `earliest` sends again what was already delivered, and `latest` skips what was not read yet.

## Build and test

```bash
cargo build --release -p iggy_connector_fluss_source
cargo nextest run -p iggy_connector_fluss_source --lib
```

The integration tests need Docker. Testcontainers starts Apache Fluss 1.0.0, and each test starts the `iggy-server` that `./scripts/build-test-server.sh` builds.

```bash
cargo build -p iggy-connectors -p iggy_connector_fluss_source
cargo nextest run -p iggy_connector_fluss_source --test fluss
```
