# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## v0.7.0 (2026-12-27)

### Release notes

This corrects the v0.6.0 note that "a consumer that ignores unknown fields needs no change" for `skipped_lines` and `skipped_line_counts`. That holds only for a consumer that does not validate events against its vendored `event.schema.json`: the `file_complete` and `extraction_complete` schemas reject unknown properties, so a validating consumer on the schema vendored before v0.6.0 rejects both events, and the version never completes for it. The rollout order is in `contracts/catalog-events/README.md`.

`just contract-check` now fails when a closed event gains, loses or changes a property without a recorded version decision.

#### Upgrading from v0.6.1

1. **Stop v0.6.1 first, and expect it to take a while.** v0.6.1 looks for a stop only between files, while a file is downloaded and while files are verified. A SIGTERM in the middle of a file does not interrupt it: the service finishes that file, which for the releases dump can take hours, and exits only then, so a container stop ends in a kill when its grace period runs out. That is safe. v0.6.1 marks a file `in_progress` in the state marker before it reads it, and `Completed` only after its `file_complete` is sent, so a kill leaves the interrupted file `in_progress` and the version unfinished. v0.7.0 resumes that version: it skips the files marked completed, downloads again what is missing, and reads the interrupted file again from its first record. The records v0.6.1 had already confirmed for it are sent a second time; consumers key records by MBID, so a repeat changes nothing. To avoid the repeat, let v0.6.1 finish its current file before you stop it.
2. **Check the environment before you start v0.7.0.** A setting that cannot be parsed, or a control port that is taken, now stops startup (see Breaking changes). A restart policy keeps restarting the service until it is fixed.
3. **Nothing needs migrating.** The state marker keeps its format. A file refused by this release is recorded under `processing_phase.refusals`, a field the marker reader of v0.6.1 does not deny. Going back to v0.6.1 is safe, but v0.6.1 then publishes such a file up to its defect again, which this release no longer does. A refused file is remembered: it is not read or published again until its bytes change (a new download), a limit it was held to changes (`MUSICBRAINZ_MAX_SKIPPED_LINES`, `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT`, `MUSICBRAINZ_ACCEPT_RECORD_COUNTS` naming the version, or the last completed version's count), or you send a forced run (`POST /trigger` with `{"force_reprocess": true}`). After you raise a limit, restart the service with the new setting; the file is then judged again from a fresh read. See `docs/extraction.md#a-refusal-is-remembered`.
4. **Allow for the check pass.** Every file is read once, counted, and held to `MUSICBRAINZ_MAX_SKIPPED_LINES` and the record floor before its first record is published. The extra time is about the time it takes to decompress the file: roughly 13 minutes for the release file at today's size, measured on one core of an Apple M1 Pro (see `docs/extraction.md#checked-before-publishing`). The artist file adds no read.
5. **Give the producer the broker's management API if you can.** The queue-binding check reads it on `RABBITMQ_MANAGEMENT_PORT` (15672) of `RABBITMQ_HOST`. Without it, one warning says the check was skipped.
6. **Stopping v0.7.0 is quick.** One SIGTERM or Ctrl+C stops a run within seconds and exits 143 (130 for Ctrl+C), so a supervisor that treats a non-zero exit as a crash needs to accept both. The next start resumes the version and sends the interrupted file again from its first record; consumers key records by MBID, so a repeat changes nothing.
7. **The bundled `compose.yaml` broker runs as the image's `rabbitmq` user and loads its login from a definitions directory** (`deploy/rabbitmq-compose-user.json` holds the `groovemap` user; the topology file holds no user). Nothing needs doing for an existing quick-start: the broker keeps no data volume (only `musicbrainz-data` is a volume, and it is untouched), so `docker compose up` recreates the broker with the new settings and loads the same login and topology. A broker you bring keeps its own users.
8. **Consumers: none of the GrooveMap consumers has to change before this upgrade.** `musicbrainz-graph-enricher` and `musicbrainz-sql-loader` do not validate events at run time today. Anyone who does validate events against a vendored `event.schema.json` must promote the current `contracts/catalog-events/v1/schemas/event.schema.json` before the producer is deployed.

#### Breaking changes

These changes need action from existing deployments and consumers. Each item says what to do.

- **A file that fails its check publishes none of its records.** A file with more unparsable or nameless lines than `MUSICBRAINZ_MAX_SKIPPED_LINES` (default `0`), or whose counts fail the record floor, used to publish its records and then fail. Now none of them is sent, and no `file_complete` or `extraction_complete` follows. The refusal is remembered and the file is not read again until its bytes or the limits change, or a forced run (upgrade step 3). Fix or re-fetch the dump, or raise the limit knowing those records are lost.
- **A record without its name is skipped.** An artist or label needs a non-blank string `name`, a release or release group a non-blank `title`. Before, such a line was published with `"name": null`, and a consumer overwrote a good row with it. MusicBrainz keeps no such record (unnamed entities carry a placeholder such as `[untitled]`, which is published), so a line without one means a damaged dump or a renamed field. It counts toward `skipped_lines`, so with the default limit of `0` the file fails.
- **A setting that cannot be parsed stops startup.** Before, `PERIODIC_CHECK_DAYS`, `BATCH_SIZE`, `QUEUE_SIZE`, `STATE_SAVE_INTERVAL`, `MUSICBRAINZ_MAX_SKIPPED_LINES`, `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT`, `HEALTH_PORT` and `HEALTH_BIND` used their defaults when the value was not a number or an address (`BATCH_SIZE=1k`, `HEALTH_PORT=80000`, `HEALTH_BIND=all`), and `PROGRESS_LOG_INTERVAL` warned and used its default. Now the service logs `❌ Configuration error: <NAME> is not a valid value, got Some("<value>")` and exits with status 1 before anything is downloaded. Unset or blank still means the default; a `PROGRESS_LOG_INTERVAL` of `0` also stops startup. Fix the value: a restart policy keeps restarting the service until you do.
- **A control port that is taken stops startup.** The service exits with status 1 and `Cannot bind the control server to <address>: Address already in use`, instead of running a whole extraction with no `/health` and no `/trigger`. Free the port or change `HEALTH_PORT`.
- **Exit status 143 or 130 means a run was cut short.** It is not a failure and starts no failure cooldown. Alerting that fires on any non-zero exit needs to allow for these two.
- **A broker outage is waited out for `RABBITMQ_OUTAGE_LIMIT_SECS` (600) instead of failing the file at once.** Publishing resumes with backoff from 1 to 15 seconds. `0` fails on the first such error; a value that is not a whole number stops startup. A message the broker returns as unroutable still fails the file at once.

#### Behaviour changes

- **A missing queue binding is found before the download.** When the broker's management API can be read, the run waits up to `RABBITMQ_BINDING_WAIT_SECS` (300) for a queue to be bound to each exchange it will publish to, then fails before downloading anything, naming the exchange. New settings: `RABBITMQ_MANAGEMENT_PORT` (15672) and `RABBITMQ_BINDING_WAIT_SECS`. The broker user needs the `management` tag; without it, or with no management API, one warning says the check was skipped and the `mandatory` check at the first publish stays.
- **`/health` gives the reason for a failure before processing.** A broker that cannot be reached, a failed download or an index with no usable version now appears in `errors` and `error_count`, where it was only in the log. URL credentials are removed from every recorded error.

#### Other changes

- **A batch is confirmed together, not message by message.** Measured on a release build against a local RabbitMQ 4.4.2 in a container: about 1,200 messages a second before, 23,000 (batches of 100) to 29,000 (batches of 1,000) after, with the test publishing to a bound queue. A broker farther away gains more. Messages of a batch can reach consumers in a different order inside the batch when some are published again. Records the broker confirmed are not sent again; records it did not confirm are, so a consumer may see a repeat.
- `--help` shows the real default of `ENVIRONMENT` (`development`); a connection failure is no longer printed twice; `/metrics` `completed_files` counts the files an earlier run completed when a run resumes.
- **The console's extraction button (v0.6.0 note).** It works with catalog-api v0.20.0 or later, which sends the trigger token (`EXTRACTOR_MUSICBRAINZ_TRIGGER_TOKEN`), as checked in catalog-api's v0.20.0 changelog. The operations console reaches the producer only through catalog-api, so it needs no change of its own.

### Feat

- **contracts**: fail contract-check when a closed event changes without a version decision

### Fix

- **runtime**: say what is wrong early, confirm a batch together, and stop on settings that cannot be parsed
- **runtime**: stop publishing on SIGTERM and ride out a broker outage
- **compose**: run the broker and its health check as the rabbitmq user
- **extraction**: skip nameless records, check files before publishing
- **compose**: define the broker user the producer logs in as

## v0.6.1 (2026-12-26)

### Release notes

A `MUSICBRAINZ_KEEP_VERSIONS` value that is not a whole number of 1 or more now stops startup, instead of being read as 1. This corrects v0.6.0, whose notes said such a value means 1: with that behaviour a typo such as `3x` deleted every dump but the newest. Check the value before upgrading.

- **A mistyped value stops startup.** The service logs `❌ Configuration error: MUSICBRAINZ_KEEP_VERSIONS must be a whole number of 1 or more, got "3x"` and exits with status 1. The value is shown as it was set, quotes included. Nothing is downloaded or deleted first. Fix the value and start the service again; a restart policy keeps restarting it until the value is fixed.
- **Accepted values** are whole numbers of 1 or more. Spaces around the number are ignored, and a leading `+` is accepted. `0`, negative numbers and anything else (such as `1.5`, `2 3` or `three`) stop startup.
- **Unset or blank means 1.** Only the version just processed is kept. Setting nothing behaves exactly as before.
- **Older dumps are still deleted down to the kept count.** Deletion happens only after a version finishes and is announced with `extraction_complete`. Every older version directory under `MUSICBRAINZ_ROOT` is deleted until only the `MUSICBRAINZ_KEEP_VERSIONS` newest remain. A failed run deletes nothing.

### Fix

- **config**: refuse invalid MUSICBRAINZ_KEEP_VERSIONS at startup

## v0.6.0 (2026-12-26)

### Release notes

#### Breaking changes

These changes need action from existing deployments and callers. Each item says what to do.

- **`POST /trigger` needs a bearer token, and the operations console's extraction button stops working until it sends one.** The request needs `Authorization: Bearer <token>`, where the token is `TRIGGER_TOKEN` or the contents of the file `TRIGGER_TOKEN_FILE` names. It answers `401` with a wrong or missing token, and `503` while no token is set, in which case it starts nothing. Set a token, and send it from every caller. The console's extraction button needs a catalog-api that sends the token; until one ships and passes the same token, the button fails against this release. `GET /health`, `GET /ready` and `GET /metrics` need no token.
- **The control server binds `HEALTH_BIND`, loopback by default, and CORS is gone.** The default is `127.0.0.1`. The image sets `HEALTH_BIND=0.0.0.0` so a published port reaches it, so publish that port on loopback (`-p 127.0.0.1:8000:8000`) or behind a trusted proxy. A browser page can no longer call the endpoints, because the service answers no cross-origin requests. The compose file now publishes the broker admin port (`15672`) and the health port (`8000`) on `127.0.0.1` only; change the mappings if you reach them from another host.
- **Older dump versions are deleted once a version is processed.** After a version is fully processed and announced with `extraction_complete`, every version directory under `MUSICBRAINZ_ROOT` (named `YYYYMMDD-HHMMSS`) except the newest `MUSICBRAINZ_KEEP_VERSIONS` is deleted. The default is `1`, so only the version just processed is kept: every older dump directory is removed, and a directory newer than the one just processed is left alone. To keep more, set `MUSICBRAINZ_KEEP_VERSIONS` to a larger number, and copy out any older dump you need before upgrading. A value below `1` or that is not a whole number means `1`. A failed or interrupted run deletes nothing, so the previous version stays as the fallback until the new one finishes. Size the volume for `MUSICBRAINZ_KEEP_VERSIONS + 1` dumps, since the new dump downloads before the old one is deleted: two dumps at the default.
- **One unparsable dump line now fails its file.** `MUSICBRAINZ_MAX_SKIPPED_LINES` defaults to `0`. Before, a line that did not parse was skipped and the file still completed. Now a file with any such line sends no `file_complete`, is not marked completed, and the version sends no `extraction_complete`, so the run reports failure. A line counts as unparsable when it is not valid JSON or is not a record: an object whose `id` is missing or is not a UUID-form MBID. The first five line numbers are logged at `warning` and kept in the state marker; the count is on `GET /health` and `GET /metrics`. The default is `0` because a consumer purges the rows an extraction did not refresh once `extraction_complete` arrives, so a dropped line would become a deleted row downstream. Raise the limit only after deciding those records may be lost.
- **A version with a sharp drop in records, or an empty entity type, is no longer announced.** An entity type with 0 records, or whose count falls more than `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT` (default `10`) below the last completed version's count, fails its file and the version sends no `extraction_complete`. The last announced counts are kept in `.mb_last_completed_counts.json` in `MUSICBRAINZ_ROOT`; until a version has been announced there is no baseline, and only the 0-record rule applies. If the drop is genuine (MusicBrainz did remove those records), set `MUSICBRAINZ_ACCEPT_RECORD_COUNTS` to that dump version, for example `MUSICBRAINZ_ACCEPT_RECORD_COUNTS=20260101-000001`, and trigger a run. The refusal message names the exact value. It applies to that version only, and the accepted counts become the new baseline.
- **`GET /health` answers `503` after a failed run.** The body says `"status":"unhealthy"` and `extraction_status: failed`, and it stays so until the next attempt starts. It used to answer `200`. A container health check (the image's `HEALTHCHECK` curls `/health` on `HEALTH_PORT`) now reports the container unhealthy while a run is failing. The service does not exit for it: a failed run after the first is retried by the service itself after 5 minutes, then 15 minutes, 1 hour, 3 hours, and every 6 hours, and `POST /trigger` starts one at once. A restart policy therefore acts only on the process exiting, which happens when the first run after startup fails (exit status 1). Do not restart on an unhealthy status alone: a restart does not make the retry sooner. Alert on it instead. An idle service waiting for its next check is `200`.
- **`MAX_WORKERS` is removed and `PROGRESS_LOG_INTERVAL` is wired.** `MAX_WORKERS` did nothing; delete it from your environment. `PROGRESS_LOG_INTERVAL` now sets how many records pass between progress log lines (default `100000`, a positive integer; anything else logs a warning and uses the default).

#### Other changes

- **Record hashes and event shapes do not change for records that were published before, so consumers do not rewrite rows.** `sha256` is still computed over the record's final `data`, and `dump_version` sits outside the hash. The v1 contract gains two additive fields: `skipped_lines` on `file_complete` and `skipped_line_counts` (per entity type) on `extraction_complete`; a consumer that ignores unknown fields needs no change. Behaviour differs only for a line with no valid MBID `id`: it was published under the id `unknown`, and is now skipped and counted.
- The four dump files are processed in a fixed order: artists, labels, release groups, releases.
- A message counts as published only when the broker confirms it. A file is completed only when every record it read was confirmed; otherwise it is marked failed.
- A failed run is retried by the service after a backoff instead of waiting for the 15-day check interval; a damaged local dump file is detected and downloaded again; SIGTERM stops the service at once during the failure cooldown and mid-download.
- The service falls back to the newest complete dump version, and dump URLs are built from one normalised base.
- Security: `rustix` is patched, and the build moves off yanked and unmaintained crates; `cargo audit` now fails on warnings.

### Fix

- **security**: patch rustix memory-safety advisory (#32)
- **security**: update rustix to patched 1.1.6
- **musicbrainz**: build dump URLs from one normalised base
- **config**: wire PROGRESS_LOG_INTERVAL, drop the dead MAX_WORKERS, document MUSICBRAINZ_XZ_THREADS
- **health**: report a failed run as unhealthy (503) and probe HEALTH_PORT in the image check
- **deps**: move off yanked and unmaintained crates and fail the audit on warnings
- **runtime**: count a message as published only when the broker confirms it
- **cli**: list every environment variable in --help and log the banner as JSON
- **musicbrainz**: process dump files in the fixed dependency order
- **image**: build on the checked Rust toolchain and label Cargo.toml's version
- **logging**: log the full anyhow error chain, and check for plain {} on errors
- **musicbrainz**: fall back to the newest complete dump version
- **health**: require a token for /trigger, drop CORS, and listen on loopback by default
- **musicbrainz**: delete older dump versions once a version is processed
- **musicbrainz**: retry a failed run after a backoff instead of the 15-day check interval
- **musicbrainz**: verify local dump files and download damaged ones again
- **musicbrainz**: never announce an empty or sharply shrunken entity type
- **musicbrainz**: close the broker connection on every early return
- **musicbrainz**: contact the broker and declare exchanges before downloading the dump
- **quickstart**: pin images by digest and drop the unpublished latest tag
- **compose**: publish the broker admin and health ports on loopback only
- **shutdown**: exit at once on SIGTERM during the failure cooldown and mid-download
- **parser**: skip dump lines that are not a record instead of publishing id "unknown"
- **logging**: enable the binary's own tracing target in the log filter
- **parser**: count unparsable dump lines and fail the file past a limit

## v0.5.1 (2026-12-07)

### Release notes

Security patch release. The JSON serializer is upgraded to serde_json 1.0.157, which fixes RUSTSEC-2026-0649 and RUSTSEC-2026-0650; the SHA-2 dependency moves to 0.11.3, and the Rust build base image is pinned to a new digest. The image is still published as one `linux/amd64` and `linux/arm64` image index per version, so operators should pin the image index digest rather than a per-architecture digest.

### Fix

- **deps**: upgrade serde_json past RUSTSEC-2026-0649/0650

## v0.5.0 (2026-12-01)

### Release notes

Releases now publish a multi-platform image: one `linux/amd64` and `linux/arm64` image index per version. Operators should pin the image index digest rather than a per-architecture digest, so the same reference resolves on both platforms.

### Feat

- **release**: publish linux/amd64 and linux/arm64 images

### Fix

- **release**: keep breaking changes below 1.0 with major_version_zero

## v0.4.1 (2026-11-06)

### Release notes

The download step recompresses with a multi-threaded xz encoder, preset 1, about 30 times faster. The default is up to 6 threads; set MUSICBRAINZ_XZ_THREADS to change it. Output is about 30% larger, and files from older releases are still accepted.

### Perf

- **downloader**: re-encode entity dumps with multi-threaded xz

## v0.4.0 (2026-11-06)

### Release notes

Every data message carries `dump_version`, declared in catalog-events v1. Security advisories are patched.

### Feat

- **parser**: stamp dump_version on every MusicBrainz data message
- **contracts**: declare dump_version on catalog-events v1 data messages

### Fix

- **logging**: emit the shared GrooveMap JSON log schema
- **deps**: bump rustls-webpki and webpki-root-certs for RUSTSEC-2026-0382 and RUSTSEC-2026-0383 (gm-musicbrainz-ingestion-xar)
- **build**: move sccache wrapper out of committed cargo config (#9)
- **deps**: patch QUIC and TLS security vulnerabilities

### Refactor

- **types**: drop Discogs-only Masters from the MusicBrainz extractor

## v0.3.0 (2026-10-03)

### Feat

- **catalog**: normalize MusicBrainz release identifiers before hashing
- **contracts**: carry country, release events, and catalogue numbers in release fixtures and document them
- **parser**: carry country, release events, and catalogue numbers in release events
- **telemetry**: port the wave-2 runtime metrics and tracing module

### Fix

- **logging**: include deployment environment in JSON events
- **deps**: update rustls to clear RUSTSEC-2026-0285
- **deps**: refresh rust:1.98-slim digest and pin Python 3.14.7 (#3)
- **ci**: accept commitizen's no-eligible-commits bump-preview state

### Refactor

- **runtime**: remove dormant Discogs seams
- **runtime**: consolidate ingestion lifecycle seams

### Perf

- **build**: cache rustc output with sccache

## v0.2.1 (2026-09-04)

### Fix

- **image**: copy the vendored media taxonomy into the builder stage

## v0.2.0 (2026-09-04)

### Feat

- **contracts**: carry raw mediums and the media block in release fixtures and document them
- **media**: add the Rust media mapper and attach the canonical media block
- **contracts**: vendor the media taxonomy with a digest check
- **parser**: keep raw MusicBrainz mediums in release events
- **telemetry**: export OTLP metrics from the extraction pipeline

### Fix

- **parser**: compute the content hash for every MusicBrainz event
- **musicbrainz**: invalidate Docker library cache
- **musicbrainz**: seed Docker library target
- **musicbrainz**: validate provider repository metadata
- **toolchain**: bind pinned tools through mise
- **split**: freeze provider compatibility baseline

### Refactor

- **musicbrainz**: make repository provider-exclusive
- **musicbrainz**: make repository provider-exclusive
- **contracts**: generate source-owned v1 exports
- **runtime**: partition provider-owned modules

## v0.1.1 (2026-08-31)

### Fix

- **release**: use supported files-only flag
- **ci**: accept release-boundary bump states

## v0.1.0 (2026-08-31)

The `v0.1.0` workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.
