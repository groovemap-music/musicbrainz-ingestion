# MusicBrainz extraction

The `musicbrainz-ingestion` binary has one source: MusicBrainz. It discovers a dump
version, downloads and verifies the four JSON archives, parses their JSONL records, adds
MusicBrainz-specific derived fields, and publishes catalog events. There is no source
selection flag or extraction-rules configuration in this repository.

```mermaid
flowchart LR
    I[MetaBrainz JSON dump index] --> V[Latest version directory]
    V --> A[artist.tar.xz]
    V --> L[label.tar.xz]
    V --> G[release-group.tar.xz]
    V --> R[release.tar.xz]
    A --> D[Verify SHA-256 and extract JSONL]
    L --> D
    G --> D
    R --> D
    D --> P[MusicBrainz JSONL parsers]
    P --> H[Derived fields and content hash]
    H --> Q[(groovemap-musicbrainz exchanges)]
```

## Acquisition and restart behavior

`MUSICBRAINZ_DUMP_URL` defaults to the MetaBrainz JSON dump index and
`MUSICBRAINZ_ROOT` defaults to `/musicbrainz-data`. Versions use the upstream
`YYYYMMDD-HHMMSS` directory name. For each entity, the downloader streams the `.tar.xz`
response through SHA-256 verification, extracts only its expected `mbdump/<entity>`
entry, recompresses it as `.jsonl.xz`, and atomically exposes the final file after
verification. Partial `.tmp` files are not complete inputs. The SHA-256 of each `.jsonl.xz` it
writes is recorded in the state marker. Before a run reads a file it checks the file against
that checksum. A file that no longer matches, or that cannot be decoded, is deleted and
downloaded again in the same run (see
[local file checksums and repair](state-marker-system.md#local-file-checksums-and-repair)).

The service checks for a newer version every `PERIODIC_CHECK_DAYS` days (default 15).
Pass `--force-reprocess` or set `FORCE_REPROCESS=true` to reprocess the selected version.
Otherwise the [state marker](state-marker-system.md) skips completed files and resumes an
incomplete version at file granularity.

### XZ threads

The recompression to `.jsonl.xz` uses a multi-threaded xz encoder at preset 1. The thread
count is `MUSICBRAINZ_XZ_THREADS`, an integer from 1 to 64. Unset, it is `min(CPU count, 6)`.
A value that is not an integer in that range logs a warning and the default is used. Each
thread holds its own encoder state, so more threads is faster and uses more memory. The
setting changes only how quickly the download step runs; the output is a standard xz stream
whatever the count.

### Settings that do not exist

`MAX_WORKERS` is not a setting. The extractor handles one dump file at a time through a fixed
parser, batcher and publisher pipeline, so there is no worker pool to size. If it is still
set at startup, the service logs one warning and ignores it.


## Disk budget

Each version is downloaded into its own directory under `MUSICBRAINZ_ROOT`, as four
`.jsonl.xz` files (artist, label, release-group, release) plus the state marker. Once a version
is fully processed and announced, the service deletes the older version directories and keeps
the `MUSICBRAINZ_KEEP_VERSIONS` newest (default 1; the version just processed counts). The
setting must be a whole number of 1 or more. Unset or blank means 1; `0`, a negative number, or
any other text (`3x`, `three`) stops startup with an error that names the setting and the value,
before any dump is downloaded or deleted, so a typo never silently deletes dumps. Only directories named like a dump version
(`YYYYMMDD-HHMMSS`) are touched. A failed or interrupted run deletes nothing, so the previous
version stays as the fallback until the new one has finished.

Size the volume for `MUSICBRAINZ_KEEP_VERSIONS + 1` dumps: the kept versions plus the new one
while it downloads, before the older one is deleted. With the default that is two dumps. The
record-count baseline file in `MUSICBRAINZ_ROOT` is not part of a version directory and is
kept.

## Failed runs and retries

If the first run after the service starts fails, the process exits with status 1, after the
failure cooldown, so its restart policy runs it again. A later run that fails (a periodic
check, a `POST /trigger` run, or a retry) does not end the service. Its consumers would
otherwise hold a half-published version with no `extraction_complete` until the next check,
so the service retries the run instead of waiting `PERIODIC_CHECK_DAYS`:

| Failed runs in a row | Retry after |
| --- | --- |
| 1 | 5 minutes |
| 2 | 15 minutes |
| 3 | 1 hour |
| 4 | 3 hours |
| 5 or more | 6 hours each |

A retry never waits longer than `PERIODIC_CHECK_DAYS`. A retry resumes the failed version
from its [state marker](state-marker-system.md), so files already announced complete are not
published again. A run forced with `{"force_reprocess": true}` that failed before it started
reprocessing (for example, the broker refused the connection) is retried forced. Once a run
succeeds, the next check is `PERIODIC_CHECK_DAYS` later again.

While the service waits to retry, `GET /health` reports `extraction_status: failed` with `"status":"unhealthy"` and HTTP 503, and the log says when the
retry runs. `POST /trigger` still starts a run at once.

## Parsing and enrichment

While a file is parsed, the service logs a progress line every `PROGRESS_LOG_INTERVAL`
records (default 100000, a positive integer).

The published entities are `artists`, `labels`, `release-groups`, and `releases`. Each file
is [checked before it is published](#checked-before-publishing). For the artist file the same
read builds an MBID-to-Discogs-ID map used only to enrich MusicBrainz relationship targets; it
is skipped in a run that publishes no artists. Entity URL relations may add `discogs_artist_id`, `discogs_label_id`,
`discogs_master_id`, or `discogs_release_id`; records without those cross-references are
still published.

Each parser computes `sha256` from its final `data` payload immediately before creating
the event. Release events additionally include:

- `country`, the release's ISO country code, or `null` when the dump carries none;
- `release_events`, an array of `{date, area_name, area_mbid}` built from the dump's raw
  `release-events`; an entry with neither a date nor an area carries nothing and is
  dropped;
- `catalog_numbers`, an array of `{catalog_number, label_mbid, label_name}` built from
  the dump's raw `label-info`; an entry without a catalogue number is dropped;
- `media_raw`, a source-order copy of MusicBrainz medium metadata without track arrays;
- `media`, the canonical block mapped with the vendored
  [`media-taxonomy.json`](../contracts/catalog-events/vocab/media-taxonomy.json);
- `identifiers`, the canonical identifier block mapped from the release's `barcode` and
  each `label-info` catalogue number with the vendored
  [`identifier-types.json`](../contracts/catalog-events/vocab/identifier-types.json): the
  source-order `items`, the sorted `types` and `aliases` the release mints, and
  `unmapped.types`.

A release without a country, release events, or catalogue numbers still emits `country`
as `null` and `release_events`/`catalog_numbers` as empty arrays, and every release
carries an `identifiers` block — never a missing key. All four are computed before the
content hash, so a change to any of them changes `sha256`.

Every data event, of every entity kind, also carries `dump_version`: the dump version the
record was extracted from, the same value this extraction's `extraction_complete` carries
as `version`. It is set by the parser from the version the run resolved at download time and
is not part of the `sha256` content hash.

Unknown vocabulary values remain under `media.unmapped`. The mapping implementations are
`src/musicbrainz/media.rs` and `src/musicbrainz/identifiers.rs`, and their conformance
fixtures are under `src/musicbrainz/tests/fixtures/media/` and
`src/musicbrainz/tests/fixtures/identifiers/`. See the [catalog event
contract](../contracts/catalog-events/README.md) for the generated event schema and
fixture rules.

## Lines that cannot be published

A non-empty dump line that cannot be published is skipped, and never published, but it is not
silent. A record is a JSON object whose `id` is a string MBID, a UUID in its hyphenated
`8-4-4-4-12` hex form. So a line that is not valid JSON is skipped, and so is valid JSON that is
not a record: `42`, `[]`, an object with no `id`, or one whose `id` is not a string MBID. Such a
line has no identity to publish under, so it is never given a placeholder id.

A record is also skipped when it lacks its **essential field**: `name` for artists and labels,
`title` for releases and release groups (published as `name`). The field must be a string that
is not empty or only whitespace; a missing, `null`, blank, numeric or other value is skipped.
Without it, every consumer would overwrite a good row with a nameless one, and the record
floor would not notice, because the count is unchanged. MusicBrainz has no real record of
these types without one: the column is `NOT NULL`, the editor requires a value, and an untitled
or unnamed entity gets a placeholder such as `[untitled]` or `[unknown]`, which is published
like any other name. So a record without one means a damaged line or an upstream change of
shape, such as a renamed field, and the default limit of `0` fails the file.

The first five skipped lines of each file are logged at `warning`, each with its line number
and the full cause, then a `warning` summary with the count and those line numbers. The count
is also reported:

- in the [state marker](state-marker-system.md), per file as `skipped_lines` and
  `first_skipped_lines` under `processing_phase.progress_by_file`, and in total as
  `processing_phase.skipped_lines`;
- on `GET /health` as `skipped_lines` per entity, and on `GET /metrics` as
  `skipped_lines_total`;
- in `file_complete` as `skipped_lines`, and in `extraction_complete` as
  `skipped_line_counts` per entity, beside `total_processed` and `record_counts`.

## Published counts and errors

A message counts as published only when the broker confirms it: acked and routed. A nacked,
returned or timed-out message is not counted, and neither is anything after it in its batch
until it is sent again (see [Stopping and broker outages](#stopping-and-broker-outages)); an
unroutable one, and an outage longer than the limit, fail the file. Per file the [state marker](state-marker-system.md) keeps
`records_extracted` (records read), `messages_published` (messages confirmed) and
`batches_sent` (batches confirmed in full). A file is completed only when every record it read
was confirmed; a file that fails is marked `failed` with both counts, and the log says
`extraction failed: <confirmed> of <read> records published`.

Each error of a run (a file that cannot be read, a failed batcher or publish, an unconfirmed
`file_complete` or `extraction_complete`, a file or version refused by a limit) raises
`error_count` on `/health` and `/metrics` and is kept, newest 20, in `/health`'s `errors`. The
marker keeps the newest 20 causes per phase across the runs of a version: publish failures in
`publishing_phase.errors`, the rest in `processing_phase.errors`, download failures in
`download_phase.errors`.

A file with more skipped lines than `MUSICBRAINZ_MAX_SKIPPED_LINES` (default `0`) fails. It is
[checked before it is published](#checked-before-publishing), so none of its records are sent.
It publishes no `file_complete`, is not marked completed, records the reason in
`processing_phase.errors`, and the version publishes no `extraction_complete`, so the run
reports failure. This matters because consumers purge rows the extraction did not refresh
once `extraction_complete` arrives: a dropped line would otherwise become a deleted row
downstream. Raise the limit only after deciding those records may be lost; the skipped count
is still published with the completion events.

## Record-count floor

A dump can read cleanly and still be wrong: an upstream export with an empty entity file, or a
file that lost most of its lines. Consumers purge the rows a completed version did not refresh,
so announcing such a version would delete those rows downstream. Each entity type's record
count is therefore held to a floor:

- A type with **0 records** is never announced complete.
- A type whose count falls more than `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT` (default `10`,
  at most `100`) below the count the **last completed version** announced is refused.

A file that falls below the floor fails as a file with too many skipped lines does: it
publishes none of its records and no `file_complete`, is not marked completed, records the reason in
`processing_phase.errors`, and the version publishes no `extraction_complete`, so the run
reports failure. Before `extraction_complete` the whole version is checked again, so a type
with no dump file, or one completed in an earlier session, is held to the same floor.

The baseline is `{MUSICBRAINZ_ROOT}/.mb_last_completed_counts.json`: the version and the
`record_counts` of the last `extraction_complete` the broker confirmed. It is rewritten each
time a version is announced. Until the first version is announced there is no baseline, and
only the 0-record rule applies. A baseline that cannot be read fails the run; fix or delete
the file.

To announce a version anyway, after deciding its counts are right (MusicBrainz did remove those
records), set `MUSICBRAINZ_ACCEPT_RECORD_COUNTS` to that dump version, e.g.
`MUSICBRAINZ_ACCEPT_RECORD_COUNTS=20260101-000001`, and trigger a run. The refusal message
names the exact value. The override applies to that version only, so it cannot stay switched
on for the next dump; the accepted counts become the new baseline.

## Stopping and broker outages

**One SIGTERM or Ctrl+C stops a run within seconds**, inside a container runtime's 10-second
stop grace period, in every phase: while a file is downloaded, verified or checked, while it is
published, and while the broker is down. While publishing, the publisher stops after the batch
it is sending (that batch gets at most 2 seconds to be confirmed), and the batcher and parser
stop behind it. The file is left `in_progress` in the [state marker](state-marker-system.md),
with `records_extracted` and `messages_published` as far as they got, and the marker is saved.
A stop is not a failure: nothing is added to `errors` or `processing_phase.errors`, nothing is
remembered as a [refusal](#a-refusal-is-remembered), and no `file_complete` or
`extraction_complete` is sent for what was cut short. The log says
`🛑 Stopped MusicBrainz <type> extraction by shutdown: <confirmed> of <read> records read were confirmed by the broker`
and `🛑 musicbrainz-ingestion stopped by SIGTERM before the run finished; state marker saved, exiting with status 143`.
The exit status is 143 for SIGTERM and 130 for Ctrl+C when a run was cut short, and 0 when the
service was stopped between runs. A second signal exits at once with the same status.

**What the next start repeats.** It resumes the version: files already completed are skipped, a
download that was cut short is fetched again, and the interrupted file is read and sent again
from its first record, because the marker keeps counts, not a position in the file. The records
of that file that were confirmed before the stop are delivered a second time. Consumers keep one
row or node per MBID and skip a record whose content has not changed (brainztableinator upserts
by MBID; brainzgraphinator merges by id and counts records in a ledger keyed by id), and they
treat every completion event as a possible duplicate, so a repeated record changes nothing.

**A batch is sent whole, then confirmed together.** The producer writes every message of a batch
to the broker before it waits for any confirm, so a batch costs one round trip instead of one per
message. The confirms are then collected one by one. Each message is confirmed or not on its own: a
message the broker nacks, returns as unroutable or does not confirm in time is published again,
and the messages the broker did confirm are counted and not sent twice. Because of that, the
messages of a batch that are published again can reach a consumer after later messages of the
same batch; consumers key records by id, so the order inside a batch does not matter.

**A broker outage of a few minutes is waited out.** A lost connection, a closed channel, a
nack or a confirm that does not come back in time no longer fails the file. The messages of the
batch the broker did not confirm are published again, in order, once it takes messages again,
with backoff from 1 second doubling to 15 seconds, and nothing of the file is lost. The message
whose confirm was lost may reach a consumer twice, which, as above, changes nothing. The log
says `⚠️ The broker did not take <n> unconfirmed message(s) of <file> after <confirmed> confirmed: <cause>. Publishing again in <delay>`
and, once it is back, `✅ The broker is taking messages again after <time>`. `file_complete` and
`extraction_complete` are waited out the same way; after an outage `extraction_complete` is sent
again to every exchange.

**A longer outage fails clearly.** When the broker has taken nothing for
`RABBITMQ_OUTAGE_LIMIT_SECS` (default 600), the file fails with
`the broker took no messages for <time>, more than RABBITMQ_OUTAGE_LIMIT_SECS=<limit>: <cause>`
in the log, on `/health` and in `publishing_phase.errors`, and the run is [retried](#failed-runs-and-retries)
like any failed run. One outage is timed from its start across the whole run, so the files after
the one that gave up fail after a single attempt instead of waiting the limit again. A message
the broker returns as unroutable (no queue bound) is not waited out: it fails the file at once.

`scripts/broker_outage_smoke.py` checks all of this against a real RabbitMQ in a throwaway
container: it restarts the broker part-way through a file, stops the producer with one SIGTERM
part-way through a file and starts it again, and keeps the broker down for longer than the limit.

## Queue bindings are checked before the download

AMQP cannot list bindings, and any probe message would reach the consumers, so before it downloads
anything the producer reads each exchange's bindings from the broker's management API
(`GET /api/exchanges/<vhost>/<exchange>/bindings/source` on `RABBITMQ_MANAGEMENT_PORT`, with the
broker credentials, which needs the `management` tag; the bindings are still answered when the
management metrics collector is off, as the deployment has it). An exchange with no bound queue is
waited for, up to `RABBITMQ_BINDING_WAIT_SECS` (300 by default), because on a first start of the
whole stack the consumers may bind their queues seconds or minutes after the producer connects. The
wait is logged as a warning naming the exchanges, at most every 30 seconds. Past it, the run fails
before the download, naming the exchange and the consumer service that binds it, and is
[retried](#failed-runs-and-retries) like any failed run.

Only the exchanges the run is expected to publish to are checked: all of them on a first run or a
forced run, the unfinished types when the newest local version was left part-way, and none when
that version is complete (the run will most likely publish nothing). A newer dump version, found
only by the download, is not known yet. When the management API cannot be read (a refused login or
a user without the `management` tag, an unreachable port, no management plugin) one warning says the
check was skipped and why, and the `mandatory` flag on every publish stays the backstop: a missing
binding then shows after the download, as the first message returned as unroutable.

## Checked before publishing

Before a file's first record is published, the whole file is read once and counted: its
records, and its lines that cannot be published. Those counts are held to
`MUSICBRAINZ_MAX_SKIPPED_LINES` and the record floor. A file that fails either sends none of its
records, so a consumer never receives part of a file that will not be announced. The publishing
pass that follows decides each line with the same check, and a file whose second read counts
differently fails too. For the artist file the check is the same read that builds the
MBID-to-Discogs-ID map, so it adds no read.

The check costs about as much as decompressing the file. Measured on one core of an Apple M1
Pro, with a release build, on a synthetic release file shaped like the dump (100,000 releases
with 8 to 16 tracks each, credits and relations: 1.17 GB of JSON, 270 MB as `.jsonl.xz` at
preset 1), it reads about 75 MB of JSON a second, or about 6,400 releases a second, of which
plain `xz -dc` accounts for about 11.5 of the 15.5 seconds. MusicBrainz holds roughly 5 million
releases, so at that line size the release file takes about 13 minutes more, and the release
group file a minute or two. The time scales with the file's uncompressed size, so a dump whose
lines are half as long takes half as long. Publishing the same records costs far more: at the
650 to 900 records a second measured on a debug build against a local broker, the release file
takes 1.5 to 2 hours.

## A refusal is remembered

A file refused by the skip limit or the floor is recorded in the [state
marker](state-marker-system.md) under `processing_phase.refusals`, with the reason, the counts
it was found to hold, the checksum of its bytes and the limits it was held to:
`MUSICBRAINZ_MAX_SKIPPED_LINES`, `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT`, whether
`MUSICBRAINZ_ACCEPT_RECORD_COUNTS` names the version, and the last completed version's count
for the type. A refused version is [retried](#failed-runs-and-retries) like any failed run, but while
the bytes and every one of those limits are unchanged, a retry neither reads nor publishes the
file again. It logs `❌ Not publishing MusicBrainz <type>` and records, on `/health` in `errors`
and in `processing_phase.errors`,
`<file>: not read or published again; it was refused at <time> on the same bytes (sha256 <checksum>) under the same limits: <reason>`.
The run still fails, so `/health` stays `unhealthy` with HTTP 503 and the version is not
announced.

The file is judged again, from a fresh read, as soon as one of them changes: a new download of
the file with other bytes, a changed limit (after a restart with the new setting), the override
set for the version, or a new baseline. A forced run (`{"force_reprocess": true}`) also judges
every file again. A file that completes leaves no refusal behind.

## Publication and HTTP control

The default RabbitMQ prefix is `groovemap-musicbrainz`, overrideable with
`MUSICBRAINZ_EXCHANGE_PREFIX`. Each entity has a fanout exchange named
`{prefix}-{entity}`. A successful file publishes `file_complete` before its marker is
made durable as completed; a successful version publishes `extraction_complete` only
after all four files succeed and its counts pass the [record-count
floor](#record-count-floor).

The process listens on `HEALTH_BIND` (default loopback; `0.0.0.0` in the image) and `HEALTH_PORT`
(default `8000`). It answers no cross-origin (CORS) requests. It exposes:

- `GET /health` for lifecycle status (`200 healthy`; `503 unhealthy` while the last run is `failed`), per-entity progress, skipped lines, and the run's
  errors (`error_count` and `errors`, its newest 20 messages);
- `GET /metrics` for the legacy JSON counters, `error_count` among them;
- `GET /ready` for readiness;
- `POST /trigger` with optional `{"force_reprocess": true}` to request a run. It needs
  `Authorization: Bearer <TRIGGER_TOKEN>` (401 without it) and answers 503 while no
  `TRIGGER_TOKEN` is set, because a forced reprocess republishes the whole dump to every consumer.

RabbitMQ credentials, service addresses, mounted data roots, and container topology are
deployment concerns. This repository does not require or coordinate another ingestion
producer.
