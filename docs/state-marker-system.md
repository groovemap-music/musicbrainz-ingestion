# MusicBrainz state-marker system

For version `20260326-001001`, the marker lives at
`{MUSICBRAINZ_ROOT}/20260326-001001/.mb_extraction_status_20260326-001001.json`.
It records `download_phase`, `processing_phase`, `publishing_phase`, and `summary`;
statuses are `pending`, `in_progress`, `completed`, or `failed`.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> InProgress: phase starts
    InProgress --> Completed: required work succeeds
    InProgress --> Failed: phase error
    Failed --> InProgress: restart
    Completed --> InProgress: force reprocess
```

## Restart decisions

| Action | Trigger | Behavior |
| --- | --- | --- |
| Fresh run | Forced run, no marker, or unreadable marker | Build a fresh marker and process all four entity files. A forced run keeps the loaded marker's per-file checksums. |
| Reprocess | Downloading a damaged file again failed or was interrupted before any file completed | Replace the loaded marker, keeping its per-file checksums, and process all four entity files. |
| Continue | Processing is pending, in progress, or failed, or that download failed after a file completed | Skip completed files and process every other file from its beginning. |
| Skip | The version summary is completed | Publish nothing and wait for the next check or trigger. |

Every run first lets the downloader fetch any entity file that is missing from the version
directory, then records the files it wrote in `download_phase`. A run that reads files
verifies them before reading (see below). A skipped run reads nothing and verifies nothing.

Resume is file-granular. An `in_progress` or `failed` file is republished from record one; periodic
counts are operational checkpoints, not parser offsets. See [Periodic state-marker
checkpoints](state-marker-periodic-updates.md).

## Local file checksums and repair

`download_phase.downloads_by_file[file].checksum` is the SHA-256 of the local
`{entity}.jsonl.xz`, computed from the bytes as the downloader wrote them, and
`bytes_downloaded` is the file's size. The upstream `SHA256SUMS` proves the download was good.
This checksum shows whether the local file still is.

Before a run reads anything, it hashes every file that is not completed and compares the
result with the recorded checksum. That includes a file refused earlier: its checksum is what
tells whether the refusal still stands (see below). A file downloaded earlier in the same run was
hashed as it was written and is not hashed again. When a file:

- **does not match** its checksum, or cannot be opened or read, the run logs why, deletes the
  file, and downloads that entity again before processing starts;
- **has no recorded checksum** (it was written by a build that recorded none, or the marker was
  lost), the run records the hash of the bytes on disk. If those bytes are already damaged,
  reading them fails, and the next point applies;
- **cannot be decoded** while it is read (an xz stream cut short or corrupt), the run deletes
  it, downloads it again, and processes it again from its first record in the same run. The
  [check before publishing](extraction.md#checked-before-publishing) reads the whole file
  first, so this is found before any of it is published, unless the file is damaged between
  the two reads; then the records published before the error are published again. If the new file is still unreadable,
  that file fails and the version is not announced.

While a damaged file is downloaded again, the marker records the download phase as
`in_progress`, then as `completed`, or as `failed` with the cause in `download_phase.errors`.
A failed download fails the run. The next run fetches the missing file, as the restart table
above shows. Nobody has to delete a file by hand.

`processing_phase.progress_by_file[file].source_checksum` identifies the bytes used by a
processing attempt. If verified bytes change for the same filename, completed processing for
that file is invalidated and re-queued. Older markers without provenance remain loadable and
are not invalidated speculatively.

## Durable writes

Saves write and synchronize a temporary sibling, atomically rename it, and then attempt
to synchronize the parent directory. A corrupt or unreadable marker is logged and treated
as absent. Markers are runtime state in the mounted MusicBrainz root and must not be
committed.

## Completion signals

A file is marked complete only after its `file_complete` event is accepted by RabbitMQ.
The version is marked complete only after `extraction_complete` is accepted for all four
MusicBrainz exchanges. A restart therefore cannot skip a completion signal that was never
delivered.

Neither signal is sent for a type that falls below the [record-count
floor](extraction.md#record-count-floor): 0 records, or a drop past
`MUSICBRAINZ_MAX_RECORD_DROP_PERCENT` from the last completed version. The reason is kept in
`processing_phase.errors`. The counts of each announced version are written beside the
version directories, to `{MUSICBRAINZ_ROOT}/.mb_last_completed_counts.json`, as the baseline
the next version is held to. Like the markers it is runtime state and must not be committed.

A file refused that way, or by `MUSICBRAINZ_MAX_SKIPPED_LINES`, is refused before any of its
records are published, and the refusal is kept in `processing_phase.refusals[file]`: the
`reason`, the `records` and `skipped_lines` found, the `source_checksum` of the bytes judged,
the `limits` they were held to, and `refused_at`. While the file's recorded checksum and those
limits are unchanged, a later run of the version reports the refusal again without reading or
publishing the file. A file that completes, or a forced run, clears it. See [A refusal is
remembered](extraction.md#a-refusal-is-remembered).
