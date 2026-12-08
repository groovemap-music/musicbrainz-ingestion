# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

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
