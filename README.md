# GrooveMap MusicBrainz ingestion

`musicbrainz-ingestion` downloads MusicBrainz JSON dumps, verifies and extracts the
archives, enriches JSONL records, and publishes versioned events to RabbitMQ. This
repository owns the MusicBrainz producer, its event contract, generated bindings,
fixtures, state markers, container image, tests, and release artifacts.

```mermaid
flowchart LR
    M[MusicBrainz JSON dump] --> V[Archive verification]
    V --> P[Streaming JSONL parser]
    P --> E[MusicBrainz enrichment]
    E --> R[(groovemap-musicbrainz exchanges)]
    R --> G[MusicBrainz graph enricher]
    R --> S[MusicBrainz SQL loader]
```

The service publishes artists, labels, release groups, and releases. It is an
independent runtime: it does not poll Discogs health, acquire a cross-container lock,
or wait for Discogs ingestion. The two provider containers may ingest concurrently.

## Quick start

The service is for operators who run the MusicBrainz producer and developers who change
it. It needs a reachable RabbitMQ broker **with a queue bound to its exchanges**, and a
writable data directory.

**What a first run costs.** The first run downloads the MusicBrainz JSON dump archives
(artists, labels, release groups, releases; several GB compressed each for the larger
ones, and `release` is by far the biggest) and extracts them, so budget tens of GB of disk
under `MUSICBRAINZ_ROOT`, a long download, and hours of parsing and publishing rather than
minutes. Check the sizes in the dump index (`MUSICBRAINZ_DUMP_URL`) before you start; these
figures are guidance, not measurements. A stopped run resumes at the file it was on: finished
files are not sent again, but the interrupted file is sent again from its first record (see
[Stopping and broker outages](docs/extraction.md#stopping-and-broker-outages)).

**Get an image.** Each `v*` release tag publishes the image to GitHub Container Registry for
`linux/amd64` and `linux/arm64`. Pin it by digest; there is no `latest` tag. Take the newest
version from this repository's GitHub Releases (or its package page), then resolve its digest:

```bash
docker buildx imagetools inspect ghcr.io/groovemap-music/musicbrainz-ingestion:<version>   # prints Digest: sha256:...
export MUSICBRAINZ_INGESTION_IMAGE=ghcr.io/groovemap-music/musicbrainz-ingestion:<version>@sha256:<digest>
```

**No released image, or running your own change?** Build one from this checkout. It is an LTO
release build, so the first build is slow:

```bash
just image   # or, without just and mise: docker build --tag musicbrainz-ingestion:local .
export MUSICBRAINZ_INGESTION_IMAGE=musicbrainz-ingestion:local
```

Both starts below take whichever image `MUSICBRAINZ_INGESTION_IMAGE` names.

**Easiest start: Compose.** [`compose.yaml`](compose.yaml) starts a RabbitMQ broker with the
producer's user, the four exchanges and one bound queue, plus that image (it refuses to start
until `MUSICBRAINZ_INGESTION_IMAGE` is set):

```bash
docker compose up
curl http://localhost:8000/health
```

The broker's only user is the producer's default, `groovemap` / `groovemap`, defined in
[`deploy/rabbitmq-compose-user.json`](deploy/rabbitmq-compose-user.json). It is weak on purpose
and stays on your machine: AMQP is reachable only inside the Compose network, and the management
UI (`http://localhost:15672`, same login) and `/health` are published on loopback only. Change
the password in that file, and pass it to the producer as `RABBITMQ_PASSWORD`, before you
publish any of these ports further.

**Bring your own broker.** The producer publishes every message with the AMQP `mandatory`
flag to four fanout exchanges. An exchange with no bound queue returns each message as
unroutable, so the file fails and the run fails. So give the producer a user, then load
[`deploy/rabbitmq-definitions.json`](deploy/rabbitmq-definitions.json): the four exchanges
(with the arguments the producer declares), a `musicbrainz-events` queue, and its four bindings.
Choose the user's password and `export RABBITMQ_PASSWORD='<your password>'` first; the
`docker run` below passes it on. Run these where `rabbitmqctl` reaches your broker (RabbitMQ 4,
the version `compose.yaml` pins); for a broker in a container, put `docker exec -i <container>`
in front of each line:

```bash
rabbitmqctl add_user groovemap "$RABBITMQ_PASSWORD"
rabbitmqctl set_permissions -p / groovemap ".*" ".*" ".*"
rabbitmqctl set_user_tags groovemap management   # optional: lets the producer check the bindings early
rabbitmqctl import_definitions < deploy/rabbitmq-definitions.json
```

The `management` tag is optional. With it, and the broker's management plugin on
`RABBITMQ_MANAGEMENT_PORT`, the producer reads each exchange's bindings before it downloads
anything and waits up to `RABBITMQ_BINDING_WAIT_SECS` (300 by default) for a queue to be bound,
so a consumer that starts a little later does not fail the run. Past that wait it fails, naming
the exchange, still before the download. Without the tag, or when the management API cannot be
reached, the producer logs one warning that the check was skipped, and a missing binding shows
only after the download, when the first message comes back unroutable. `management` is the least
tag that works: it reads bindings and can change nothing.

Then run the image (skip `docker pull` for an image you built):

```bash
docker pull "$MUSICBRAINZ_INGESTION_IMAGE"
docker run --rm -p 127.0.0.1:8000:8000 \
  -e TRIGGER_TOKEN=change-me \
  -e RABBITMQ_PASSWORD \
  --add-host=host.docker.internal:host-gateway \
  -e RABBITMQ_HOST=host.docker.internal \
  -v musicbrainz-data:/musicbrainz-data \
  "$MUSICBRAINZ_INGESTION_IMAGE"
curl http://localhost:8000/health
```

`RABBITMQ_HOST` defaults to `rabbitmq`, a Compose service name, so the command above
overrides it to reach a broker on your machine. `--add-host` makes `host.docker.internal`
resolve on Linux, where it is the Docker bridge address: a broker installed on the host listens
there by default, but a broker in a container must publish `5672` on that address too (or put
both containers on one Docker network and set `RABBITMQ_HOST` to the broker's name). Docker
Desktop already provides `host.docker.internal`. To use another user, pass it as
`RABBITMQ_USERNAME`. RabbitMQ's built-in `guest` user only accepts loopback connections, so a
container cannot use it.

`/health` answers `200` with `"status":"healthy"`, and `503` with `"status":"unhealthy"` while the
last run is `failed` (the same words and codes as discogs-ingestion). The image health check probes
`HEALTH_PORT` (default `8000`).

**Both starts are tested.** `just quickstart-smoke` (CI runs it on every change, with the image
built from that commit) serves a small MusicBrainz-shaped dump from your machine, runs
`docker compose up`, then the bring-your-own-broker commands above against a plain broker of the
pinned version, and checks that every record and every completion event reaches the queue. It
contacts no live service. It tests `musicbrainz-ingestion:local` unless you name another image:
`just quickstart-smoke <image>`.

The service checks for a newer MusicBrainz dump when it starts and then every
`PERIODIC_CHECK_DAYS` days. A later run that fails is retried after 5 minutes, then
after longer waits up to 6 hours, until one succeeds (see [failed runs and
retries](docs/extraction.md#failed-runs-and-retries)). Use `POST /trigger` (with `Authorization: Bearer $TRIGGER_TOKEN`) to start a run on
demand. To change the
code, see [Development](#development).

## Configuration

All settings are environment variables; the service reads no configuration file. An unset or
blank setting uses its default; a number or address that cannot be parsed stops startup with the
setting's name and value. `musicbrainz-ingestion --help` lists every variable with its
default and a one-line meaning; a test fails when the source reads one that `--help` omits.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | `rabbitmq` / `5672` | Broker address. |
| `RABBITMQ_MANAGEMENT_PORT` | `15672` | Port of the broker's management API, on `RABBITMQ_HOST`, read with the broker credentials to check that a queue is bound to each exchange the run will publish to. If it cannot be read, the check is skipped with one warning. |
| `RABBITMQ_BINDING_WAIT_SECS` | `300` | How long a run waits, before it downloads, for a queue to be bound to each of those exchanges, so a first start of the whole stack can bring its consumers up after the producer. A whole number of seconds; `0` checks once. Past the wait the run fails and is retried as any failed run. |
| `RABBITMQ_USERNAME` / `RABBITMQ_PASSWORD` | `groovemap` / `groovemap` | Broker credentials. Set `<VAR>_FILE` to read the value from a file (for secrets). |
| `RABBITMQ_OUTAGE_LIMIT_SECS` | `600` | How long a run keeps publishing again, with backoff, while the broker takes no messages (a restart, a lost connection, a resource alarm) before the file fails. One outage is timed from its start across the whole run. A whole number of seconds, `0` fails on the first such error; any other value stops startup. See [Stopping and broker outages](docs/extraction.md#stopping-and-broker-outages). |
| `MUSICBRAINZ_ROOT` | `/musicbrainz-data` | Where dumps and state markers are stored. |
| `MUSICBRAINZ_DUMP_URL` | MetaBrainz JSON dump index | Source of dumps. |
| `MUSICBRAINZ_EXCHANGE_PREFIX` | `groovemap-musicbrainz` | Prefix of the RabbitMQ exchange names. |
| `PERIODIC_CHECK_DAYS` | `15` | Days between checks for a new dump. |
| `MUSICBRAINZ_KEEP_VERSIONS` | `1` | Dump versions kept on disk once a version is fully processed. A whole number of 1 or more (the version just processed counts); blank or unset means 1, and any other value stops startup with an error naming the setting and the value, before anything is downloaded or deleted. Older version directories are deleted; see [Disk budget](docs/extraction.md#disk-budget). |
| `FORCE_REPROCESS` | `false` | Reprocess the selected version (same as `--force-reprocess`). |
| `HEALTH_PORT` | `8000` | Port of the HTTP control server. |
| `HEALTH_BIND` | `127.0.0.1` (`0.0.0.0` in the image) | Address the control server listens on. Publish the image's port on loopback (`-p 127.0.0.1:8000:8000`) or behind a trusted proxy. |
| `TRIGGER_TOKEN` / `TRIGGER_TOKEN_FILE` | unset | Bearer token `POST /trigger` requires. Unset, `/trigger` answers 503 and starts nothing. |
| `BATCH_SIZE` | `100` | Records per AMQP batch. |
| `QUEUE_SIZE` | `5000` | Internal queue size. |
| `PROGRESS_LOG_INTERVAL` | `100000` | Records between progress log lines while a dump file is parsed. A positive integer; anything else logs a warning and uses the default. |
| `STATE_SAVE_INTERVAL` | `5000` | Records between state-marker checkpoints. |
| `MUSICBRAINZ_MAX_SKIPPED_LINES` | `0` | Dump lines that cannot be published (not valid JSON, not a record, or a record without its name or title) a file may have and still count as extracted. A file with more fails before any of it is published, so it is not announced complete; see [Lines that cannot be published](docs/extraction.md#lines-that-cannot-be-published). |
| `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT` | `10` | How far, in percent, an entity type's record count may fall below the last completed version's and still be announced. A larger drop, or a type with 0 records, is not announced complete; see [Record-count floor](docs/extraction.md#record-count-floor). |
| `MUSICBRAINZ_ACCEPT_RECORD_COUNTS` | unset | A dump version whose empty or dropped record counts the operator accepts. It applies to that version only. |
| `LOG_LEVEL` | `INFO` | Case-insensitive `DEBUG`, `INFO`, `WARNING` (or `WARN`), `ERROR`, `CRITICAL`. `CRITICAL` behaves like `ERROR`; unknown values fall back to `INFO`. |
| `FAILURE_COOLDOWN_SECS` | `600` | Seconds to sleep before exiting after a failed run, to avoid restart loops; `0` disables. During the cooldown `/health` stays up and reports `extraction_status: failed`, and SIGTERM or Ctrl+C exits at once. |
| `MUSICBRAINZ_XZ_THREADS` | `min(CPU count, 6)` | Threads for the xz re-encode of each downloaded dump file. Integer from 1 to 64; anything else logs a warning and uses the default. More threads is faster and uses more memory; see [XZ threads](docs/extraction.md#xz-threads). |
| `ENVIRONMENT` | `development` | Value of the `environment` log field; see below. |

This table covers the core settings. Telemetry uses the standard `OTEL_*` variables listed under
[Telemetry](#telemetry). For what each setting does during a run, see
[Extraction](docs/extraction.md).

## Structured logging

Every log line, including the startup banner, is one JSON object in the shared GrooveMap schema that the Python services
emit through `common.config.setup_logging`:

```json
{"environment":"production","event":"extraction started","level":"info","lineno":218,"logger":"extractor::runtime","service":"musicbrainz-ingestion","timestamp":"2026-11-04T16:21:52.984261Z"}
```

| Key | Value |
|-----|-------|
| `timestamp` | RFC 3339 UTC with a `Z` suffix |
| `level` | lowercase `debug`, `info`, `warning` or `error`; tracing `TRACE` is folded into `debug` and `WARN` becomes `warning` (Rust has no `critical`) |
| `logger` | the tracing target, i.e. the Rust module path |
| `lineno` | source line of the event |
| `event` | the log message |
| `service` | always `musicbrainz-ingestion` |
| `environment` | read once from `ENVIRONMENT` at startup; unset or non-Unicode values default to `development`, explicit values (including an empty string) are preserved |

Event fields (`info!(records = 7, "...")`) appear at the root beside those keys. The schema
keys always win: an event field named `timestamp`, `level`, `logger`, `lineno`, `event`,
`service`, `environment`, `span`, `spans` or `fields` is kept under a nested `fields` object
(`fields.environment`) so no value is lost. Span context stays nested as `span` (innermost)
and `spans` (root to leaf). Production Compose must set `ENVIRONMENT=production`. This
context is independent of `OTEL_RESOURCE_ATTRIBUTES`, and `LOG_LEVEL` filtering is unchanged.

## Telemetry

The extractor pushes OpenTelemetry metrics **and traces** over **OTLP/HTTP-protobuf** to
the collector. There is no gRPC transport and no Prometheus scrape endpoint, and the JSON
`/health`, `/metrics`, `/ready`, and `/trigger` endpoints are unchanged — they remain part
of the [ADR 0005](https://github.com/groovemap-music/design/blob/main/docs/adr/0005-source-owned-catalog-ingestion.md) HTTP contract. Only standard OTEL environment variables are read; there are
no GrooveMap-specific telemetry variables.

| Variable | Effect |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector base URL, e.g. `http://otel-collector:4318`. **Unset disables metrics entirely.** |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Per-signal override of the base URL. |
| `OTEL_METRICS_EXPORTER` | `otlp` (default) or `none` to disable export. |
| `OTEL_SERVICE_NAME` | `service.name`; the compose service key, e.g. `extractor-musicbrainz`. Defaults to `musicbrainz-ingestion`. |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, e.g. `service.namespace=groovemap,deployment.environment.name=dev`. |
| `OTEL_METRIC_EXPORT_INTERVAL` | Export period in milliseconds; the SDK default is 60000. |
| `OTEL_TRACES_EXPORTER` | `otlp` (default) or `none` to disable span export. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Per-signal override of the base URL for spans. |
| `OTEL_TRACES_SAMPLER` | Sampler name; defaults to `parentbased_traceidratio`. |
| `OTEL_TRACES_SAMPLER_ARG` | Sampling ratio, 0.0–1.0. Compose sets 1.0 in dev and 0.1 in the prod overlay. |

`service.version` is always set from the crate version. The `source` attribute on every
domain metric is the constant `musicbrainz` — this repository owns exactly one provider.

Telemetry never fails startup: with no endpoint configured the bootstrap logs once and
installs no-op providers. Metric export runs on a periodic reader and span export on a
batch span processor, each on its own thread off the extraction path, and both are flushed
on shutdown. With traces disabled the global propagator stays a no-op, so a published
message carries no trace headers and is byte-identical to one published before tracing
existed.

Instruments emitted:

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `groovemap.extraction.records` | counter | `source`, `entity` |
| `groovemap.extraction.files` | counter | `source`, `outcome` |
| `groovemap.extraction.file.progress` | gauge (0..1) | `source`, `entity` |
| `groovemap.extraction.download.bytes` | counter (`By`) | `source` |
| `groovemap.extraction.publish.confirm.duration` | histogram (`s`) | `source` |
| `groovemap.extraction.errors` | counter | `source`, `stage` |
| `messaging.client.sent.messages` | counter | `messaging.system`, `messaging.destination.name` |
| `groovemap.pipeline.reconnects` | counter | `system` |

Runtime instruments are observable: the SDK reads them on the exporter's own thread at
collection time, so nothing on the extraction path pays for them. The `process.*` family
reads `/proc/self` and needs no extra crate; off Linux those four instruments are not
registered at all, so the series is absent rather than a misleading zero. The tokio gauges
use only the stable `RuntimeMetrics` accessors — nothing behind `--cfg tokio_unstable`.

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `process.cpu.time` | counter (`s`), Linux only | `cpu.mode` (`user`, `system`) |
| `process.memory.usage` | gauge (`By`, RSS), Linux only | — |
| `process.thread.count` | gauge, Linux only | — |
| `process.open_file_descriptor.count` | gauge, Linux only | — |
| `groovemap.runtime.tokio.workers` | gauge | — |
| `groovemap.runtime.tokio.alive_tasks` | gauge | — |
| `groovemap.runtime.tokio.global_queue_depth` | gauge | — |

Spans emitted, all with low-cardinality names built only from the closed sets the metric
attributes already use. No file name, id, or byte count reaches a span name or attribute,
and no span carries a payload event.

| Span | Kind | Attributes |
| --- | --- | --- |
| `extract {source} {entity}` | internal, root | `source`, `entity` |
| `download` | internal | — |
| `parse` | internal | — |
| `publish {destination}` | producer | `messaging.system`, `messaging.destination.name`, `messaging.operation.name` |

Acquisition and processing are separate phases of a run — every entity's tarball is
downloaded, verified, and re-compressed before the first JSONL file is parsed — so an
entity gets one `extract` root for its download and a second for its parse and publishes,
rather than one root spanning both. A local file found damaged is downloaded again under a
new `extract` root of its own.

Every published message carries the producer span's `traceparent` (and `tracestate` when
one is in play) in its AMQP headers, so a consumer's `process` span joins the extractor's
trace.

## Development

```bash
mise install
just setup
just check
```

No mise? `just test`, `just lint`, `just format-check` and `just build-check` work with plain
cargo and the pinned Rust toolchain; only `just check` needs mise and the tools it installs.

Use `just contract` after changing `contracts/catalog-events/definitions/musicbrainz.json`.
`just image` builds `musicbrainz-ingestion:local`; `just release-dry-run` prepares local
release evidence without publishing, tagging, or pushing.

`just image` is not part of `just check`; it is the container build gate. Run it yourself
whenever you touch a compile-time include (such as `include_str!`/`include_bytes!` targets
under `contracts/`) to confirm the Dockerfile still copies what the build needs — the
reusable CI workflow builds the image on every push, but that feedback arrives after `just
check` has already passed locally.

### Compiler cache

Builds run `rustc` through [sccache](https://github.com/mozilla/sccache).
`just bootstrap` installs it with the other mise-managed tools, and
`.mise.toml` sets `RUSTC_WRAPPER=sccache` in its `[env]` table (mise must be
activated), so every local `cargo` invocation reuses previously compiled objects.

Locally the cache lives in sccache's default directory, `~/.cache/sccache` on
Linux and `~/Library/Caches/Mozilla.sccache` on macOS; set `SCCACHE_DIR` to move
it. Inside the image the cache lives at `/root/.cache/sccache`, backed by the
BuildKit cache mount `sccache-musicbrainz-ingestion`, so a second `just image`
reuses the first build's objects.

```bash
sccache --show-stats
```

Set `RUSTC_WRAPPER` to the empty string to build without the cache:

```bash
RUSTC_WRAPPER= just check
```

See the [documentation index](docs/README.md) and the [contract guide](contracts/catalog-events/README.md).
The project is licensed under the [MIT License](LICENSE).
