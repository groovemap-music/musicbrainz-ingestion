use anyhow::{Context, Result};
use serde_json::Value;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use xz2::read::XzDecoder;

use crate::musicbrainz::identifiers;
use crate::musicbrainz::media;
use crate::types::{DataMessage, DataType, calculate_content_hash};

/// Open a file for line-by-line reading, automatically handling both plain `.jsonl` and
/// XZ-compressed files based on the file extension.
///
/// - Files ending in `.jsonl` are read as plain text.
/// - All other files (including `.jsonl.xz`, no extension, etc.) are opened with XzDecoder.
///
/// `progress_entity` opts the reader into `groovemap.extraction.file.progress`, measured on
/// the compressed side of the stream. Only the main parse pass passes `Some`: the MBID-map
/// prepass reads the same file end to end, and reporting both would drive the gauge from 0 to
/// 1 twice per entity.
fn open_jsonl_reader(path: &Path, progress_entity: Option<&'static str>) -> Result<BufReader<Box<dyn Read + Send>>> {
    // `path` comes from operator-controlled config (CLI/config file), not HTTP input.
    let file = File::open(path).context(format!("Failed to open file: {:?}", path))?; // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
    let total_bytes = file.metadata().map(|m| m.len()).unwrap_or(0);
    let counted: Box<dyn Read + Send> = match progress_entity {
        Some(entity) => Box::new(crate::telemetry::progress_reader(file, total_bytes, entity)),
        None => Box::new(file),
    };
    let reader: Box<dyn Read + Send> = match path.extension().and_then(|e| e.to_str()) {
        Some("jsonl") => counted,
        _ => Box::new(XzDecoder::new(counted)),
    };
    Ok(BufReader::new(reader))
}

/// Extract a Discogs numeric ID from a Discogs URL of the form:
/// `https://www.discogs.com/{entity_type}/{id}` or
/// `https://www.discogs.com/{entity_type}/{id}-Some-Slug`
///
/// Returns `None` for non-Discogs URLs or when the ID segment is not a valid integer.
pub fn extract_discogs_id(url: &str, entity_type: &str) -> Option<i64> {
    let prefix = format!("https://www.discogs.com/{entity_type}/");
    let id_segment = url.strip_prefix(&prefix)?;
    // The segment may be just a number or `{id}-{slug}`
    let id_str = id_segment.split('-').next()?;
    id_str.parse::<i64>().ok()
}

/// Extract URL-type relationships from the unified `relations` array.
///
/// MusicBrainz JSON dumps store all relationships (artist-to-artist, artist-to-url, etc.)
/// in a single `relations` array. URL relationships are identified by `"target-type": "url"`.
/// This function filters for those entries only.
fn extract_url_rels(relations: &[Value]) -> Vec<Value> {
    relations.iter().filter(|rel| rel["target-type"].as_str() == Some("url")).cloned().collect()
}

/// Canonicalize a MusicBrainz entity-type string to the project's vocabulary.
///
/// MusicBrainz spells multi-word entity types inconsistently across its
/// serializers — `release_group` in ws/2 JSON dumps, `release-group` in the
/// project's queue/exchange names and every consumer's hardcoded literals.
/// Collapsing to the hyphenated form at the extractor boundary means all four
/// consumers see exactly one spelling.
pub fn canonical_entity_type(entity_type: &str) -> &str {
    match entity_type {
        "release_group" => "release-group",
        other => other,
    }
}

/// Extract entity-to-entity relationships from the unified `relations` array,
/// normalizing to a flat format with `target_mbid` and `target_type` fields.
///
/// URL-type relations are excluded (they're captured separately via
/// [`extract_url_rels`] → [`extract_external_links`]).
///
/// The MusicBrainz dump stores the target entity under a key matching
/// `target-type` (e.g., `rel["artist"]["id"]` for `target-type: "artist"`).
/// This function normalizes that to `target_mbid` for downstream consumers.
///
/// The emitted `target_type` is canonicalized to the project's hyphenated
/// vocabulary via [`canonical_entity_type`]: MusicBrainz's ws/2 JSON serializer
/// spells release groups `release_group`, while every consumer (and
/// [`enrich_relations`] below) keys off `release-group`. Emitting the raw
/// spelling split the entity-type vocabulary in two and defeated the
/// `(source_mbid, target_mbid, source_entity_type, target_entity_type,
/// relationship_type)` dedup key in `musicbrainz.relationships`.
fn extract_entity_rels(relations: &[Value]) -> Vec<Value> {
    relations
        .iter()
        .filter_map(|rel| {
            let target_type = rel["target-type"].as_str()?;
            if target_type == "url" {
                return None;
            }
            // The embedded entity object is keyed by the RAW target-type spelling,
            // so look it up before canonicalizing. Dumps have been observed using
            // both spellings for the nested key, so fall back to the alternate.
            let target_mbid = rel[target_type]["id"].as_str().or_else(|| rel[canonical_entity_type(target_type)]["id"].as_str()).unwrap_or("");
            Some(serde_json::json!({
                "type": rel["type"],
                "target_type": canonical_entity_type(target_type),
                "target_mbid": target_mbid,
                "direction": rel["direction"],
                "attributes": rel["attributes"],
                "begin_date": rel["begin"],
                "end_date": rel["end"],
                "ended": rel["ended"]
            }))
        })
        .collect()
}

/// Extract the raw MusicBrainz `media` array into a bounded list.
///
/// Keeps only the structural medium fields — `format`, `format-id`, `position`, `title`,
/// and `track-count` — normalized to snake_case with every key present (`null` when the
/// source field is absent). Entries stay in the dump's source order, which MusicBrainz
/// emits in position order; this function never re-sorts them, so `position` remains the
/// authority on medium order and a dump that ever broke that correlation would be visible
/// rather than silently reordered. The `tracks` array (and `discs`) is deliberately never
/// emitted: raw track listings would blow up payload size for large releases, and
/// per-track structure is out of scope here. This is a verbatim, additive capture of
/// what MusicBrainz sent; the canonical mapping onto the project's own taxonomy is the
/// separate `media` block that [`media::attach_media_block`] computes from it ([ADR 0007](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md)).
fn extract_media_raw(media: &[Value]) -> Vec<Value> {
    media
        .iter()
        .map(|m| {
            serde_json::json!({
                "format": m["format"],
                "format_id": m["format-id"],
                "position": m["position"],
                "title": m["title"],
                "track_count": m["track-count"]
            })
        })
        .collect()
}

/// Extract the raw MusicBrainz `release-events` array into a bounded list.
///
/// Each entry (`{"date": ..., "area": {"id": ..., "name": ...}}`) becomes
/// `{date, area_name, area_mbid}`. An entry whose date and area are both absent —
/// including one that isn't the expected object shape, since indexing a non-object
/// `Value` yields `Null` — carries no information and is dropped rather than emitted
/// as an all-null placeholder.
fn extract_release_events(release_events: &[Value]) -> Vec<Value> {
    release_events
        .iter()
        .filter_map(|event| {
            let date = event["date"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
            let area_name = event["area"]["name"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
            let area_mbid = event["area"]["id"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
            if date.is_null() && area_name.is_null() && area_mbid.is_null() {
                return None;
            }
            Some(serde_json::json!({
                "date": date,
                "area_name": area_name,
                "area_mbid": area_mbid
            }))
        })
        .collect()
}

/// Extract catalogue numbers from the raw MusicBrainz `label-info` array.
///
/// Each entry (`{"catalog-number": ..., "label": {"id": ..., "name": ...}}`) becomes
/// `{catalog_number, label_mbid, label_name}`. An entry without a catalogue number
/// carries no identifier worth publishing and is dropped.
fn extract_catalog_numbers(label_info: &[Value]) -> Vec<Value> {
    label_info
        .iter()
        .filter_map(|info| {
            let catalog_number = info["catalog-number"].as_str()?.to_string();
            let label_mbid = info["label"]["id"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
            let label_name = info["label"]["name"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
            Some(serde_json::json!({
                "catalog_number": catalog_number,
                "label_mbid": label_mbid,
                "label_name": label_name
            }))
        })
        .collect()
}

/// Filter URL-rel entries, returning non-Discogs ones as `{"service": ..., "url": ...}` objects.
pub fn extract_external_links(url_rels: &[Value]) -> Vec<Value> {
    url_rels
        .iter()
        .filter_map(|rel| {
            let rel_type = rel["type"].as_str()?;
            if rel_type == "discogs" {
                return None;
            }
            let resource = rel["url"]["resource"].as_str()?;
            Some(serde_json::json!({
                "service": rel_type,
                "url": resource
            }))
        })
        .collect()
}

/// Find and return the Discogs numeric ID from a slice of url-rel objects.
///
/// Scans `url_rels` for an entry with `"type": "discogs"` and extracts the
/// numeric ID from the `url.resource` field using [`extract_discogs_id`].
/// Returns `Value::Null` when no matching rel is found.
fn find_discogs_id(url_rels: &[Value], entity_type: &str) -> Value {
    url_rels
        .iter()
        .find_map(|rel| {
            if rel["type"].as_str() == Some("discogs") {
                extract_discogs_id(rel["url"]["resource"].as_str()?, entity_type)
            } else {
                None
            }
        })
        .map(Value::from)
        .unwrap_or(Value::Null)
}

/// Whether `id` has the shape of a MusicBrainz identifier (MBID): a UUID in its canonical
/// hyphenated form, `8-4-4-4-12` hexadecimal digits. Every entity in a MusicBrainz JSON dump is
/// keyed by one, so anything else is not a record's identity.
pub fn is_mbid(id: &str) -> bool {
    const GROUPS: [usize; 5] = [8, 4, 4, 4, 12];
    let mut parts = id.split('-');
    GROUPS
        .iter()
        .all(|&len| parts.next().is_some_and(|part| part.len() == len && part.bytes().all(|b| b.is_ascii_hexdigit())))
        && parts.next().is_none()
}

/// The JSON type name of `v`, for error messages.
fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// The MBID of a decoded dump line, or why the line is not a record.
///
/// A record is a JSON object whose `id` is a string MBID ([`is_mbid`]). Valid JSON that is not
/// one (`42`, `[]`, an object without an `id`, or with an `id` that is not an MBID) has no
/// identity to publish under, so it is rejected rather than given a placeholder id.
pub fn record_mbid(v: &Value) -> Result<String> {
    let Some(record) = v.as_object() else {
        anyhow::bail!("expected a JSON object, got a {}", json_kind(v));
    };
    match record.get("id") {
        None => anyhow::bail!("record has no \"id\""),
        Some(Value::String(id)) if is_mbid(id) => Ok(id.clone()),
        Some(Value::String(id)) => anyhow::bail!("record \"id\" {:?} is not an MBID (a UUID)", id.chars().take(64).collect::<String>()),
        Some(other) => anyhow::bail!("record \"id\" is a {}, not a string", json_kind(other)),
    }
}

/// The dump field a record of `data_type` is never published without: `name` for artists and
/// labels, `title` for releases and release groups. The parsers publish it as `name`.
///
/// MusicBrainz itself keeps no record of these four types without one: the column is `NOT NULL`
/// in its database, its editor requires a value, and its style guidelines give an untitled or
/// unnamed entity a placeholder such as `[untitled]` or `[unknown]`. A placeholder is a real
/// string and is published like any other name. So a dump line without the field, or with an
/// empty, blank or non-string one, is a damaged record or an upstream shape change (a renamed
/// field). Published, it would overwrite a good row downstream with a nameless one, so it is
/// skipped and counted like a line that is not a record, under `MUSICBRAINZ_MAX_SKIPPED_LINES`.
pub fn essential_field(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Artists | DataType::Labels => "name",
        DataType::Releases | DataType::ReleaseGroups => "title",
    }
}

/// Fails unless `record` carries [`essential_field`] for `data_type` as a non-blank string.
fn check_essential_field(record: &Value, data_type: DataType) -> Result<()> {
    let field = essential_field(data_type);
    match record.get(field) {
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(()),
        Some(Value::String(_)) => anyhow::bail!("record {field:?} is blank"),
        None => anyhow::bail!("record has no {field:?}"),
        Some(other) => anyhow::bail!("record {field:?} is a {}, not a string", json_kind(other)),
    }
}

/// The singular MusicBrainz name of `data_type`, for messages.
fn kind(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Artists => "artist",
        DataType::Labels => "label",
        DataType::Releases => "release",
        DataType::ReleaseGroups => "release-group",
    }
}

/// Decode one dump line of `data_type` and return it with its MBID; fails unless the line is a
/// record ([`record_mbid`]) that carries its [`essential_field`], so the caller counts it as
/// skipped instead of publishing it. Both passes over a file, [`survey_mb_jsonl_file`] and
/// [`parse_mb_jsonl_file`], decide with this one function, so they skip the same lines.
fn parse_record_line(line: &str, data_type: DataType) -> Result<(Value, String)> {
    let kind = kind(data_type);
    let v: Value = serde_json::from_str(line).with_context(|| format!("Failed to parse {kind} JSONL line"))?;
    let mbid = record_mbid(&v).with_context(|| format!("{kind} JSONL line is not a record"))?;
    check_essential_field(&v, data_type).with_context(|| format!("{kind} record {mbid} cannot be published"))?;
    Ok((v, mbid))
}

/// Parse a single MusicBrainz JSONL artist line into a [`DataMessage`].
///
/// `sha256` is [`calculate_content_hash`] of the final `data` value, computed
/// immediately before constructing the returned [`DataMessage`] — never left empty.
/// `dump_version` is stamped on the message as given and is not part of the hash.
pub fn parse_mb_artist_line(line: &str, dump_version: &str) -> Result<DataMessage> {
    let (v, mbid) = parse_record_line(line, DataType::Artists)?;

    let all_rels = v["relations"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    let url_rels = extract_url_rels(all_rels);
    let entity_rels = extract_entity_rels(all_rels);
    let discogs_artist_id = find_discogs_id(&url_rels, "artist");
    let external_links = extract_external_links(&url_rels);

    let life_span = &v["life-span"];
    let area_name = v["area"]["name"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
    let begin_area_name = v["begin-area"]["name"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);
    let end_area_name = v["end-area"]["name"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);

    let data = serde_json::json!({
        "discogs_artist_id": discogs_artist_id,
        "name": v["name"],
        "sort_name": v["sort-name"],
        "mb_type": v["type"],
        "gender": v["gender"],
        "life_span": {
            "begin": life_span["begin"],
            "end": life_span["end"],
            "ended": life_span["ended"]
        },
        "area": area_name,
        "begin_area": begin_area_name,
        "end_area": end_area_name,
        "disambiguation": v["disambiguation"],
        "aliases": v["aliases"],
        "tags": v["tags"],
        "relations": entity_rels,
        "external_links": external_links
    });

    let sha256 = calculate_content_hash(&data);

    Ok(DataMessage { id: mbid, sha256, dump_version: dump_version.to_string(), data })
}

/// Parse a single MusicBrainz JSONL label line into a [`DataMessage`].
///
/// `sha256` is [`calculate_content_hash`] of the final `data` value, computed
/// immediately before constructing the returned [`DataMessage`] — never left empty.
/// `dump_version` is stamped on the message as given and is not part of the hash.
pub fn parse_mb_label_line(line: &str, dump_version: &str) -> Result<DataMessage> {
    let (v, mbid) = parse_record_line(line, DataType::Labels)?;

    let all_rels = v["relations"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    let url_rels = extract_url_rels(all_rels);
    let entity_rels = extract_entity_rels(all_rels);
    let discogs_label_id = find_discogs_id(&url_rels, "label");
    let external_links = extract_external_links(&url_rels);

    let life_span = &v["life-span"];
    let area_name = v["area"]["name"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);

    let data = serde_json::json!({
        "discogs_label_id": discogs_label_id,
        "name": v["name"],
        "mb_type": v["type"],
        "label_code": v["label-code"],
        "life_span": {
            "begin": life_span["begin"],
            "end": life_span["end"],
            "ended": life_span["ended"]
        },
        "area": area_name,
        "disambiguation": v["disambiguation"],
        "relations": entity_rels,
        "external_links": external_links
    });

    let sha256 = calculate_content_hash(&data);

    Ok(DataMessage { id: mbid, sha256, dump_version: dump_version.to_string(), data })
}

/// Partition a flat `relations` array into URL-type relations (those with `"target-type": "url"`).
/// Parse a single MusicBrainz JSONL release line into a [`DataMessage`].
///
/// `sha256` is [`calculate_content_hash`] of the final `data` value, computed
/// immediately before constructing the returned [`DataMessage`] — never left empty.
/// `dump_version` is stamped on the message as given and is not part of the hash.
pub fn parse_mb_release_line(line: &str, dump_version: &str) -> Result<DataMessage> {
    let (v, mbid) = parse_record_line(line, DataType::Releases)?;

    let all_rels = v["relations"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    let url_rels = extract_url_rels(all_rels);
    let entity_rels = extract_entity_rels(all_rels);
    let discogs_release_id = find_discogs_id(&url_rels, "release");
    let external_links = extract_external_links(&url_rels);

    let release_group_mbid = v["release-group"]["id"].as_str().map(|s| Value::String(s.to_string())).unwrap_or(Value::Null);

    let media_raw = extract_media_raw(v["media"].as_array().map(|a| a.as_slice()).unwrap_or(&[]));
    let release_events = extract_release_events(v["release-events"].as_array().map(|a| a.as_slice()).unwrap_or(&[]));
    let catalog_numbers = extract_catalog_numbers(v["label-info"].as_array().map(|a| a.as_slice()).unwrap_or(&[]));

    let mut data = serde_json::json!({
        "discogs_release_id": discogs_release_id,
        "name": v["title"],
        "disambiguation": v["disambiguation"],
        "barcode": v["barcode"],
        "country": v["country"],
        "release_events": release_events,
        "catalog_numbers": catalog_numbers,
        "status": v["status"],
        "release_group_mbid": release_group_mbid,
        "aliases": v["aliases"],
        "tags": v["tags"],
        "relations": entity_rels,
        "external_links": external_links,
        "media_raw": media_raw
    });

    // Releases additionally carry the canonical media block ([ADR 0007](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md)), computed here —
    // once, at this producer's normalization boundary — from the raw medium list plus the
    // release status, packaging, and release-group types, all of which stay untouched as the
    // provenance record. It is attached before the hash so the hash covers it and consumers
    // detect a vocabulary-driven change.
    media::attach_media_block(&mut data, &v);
    identifiers::attach_identifiers_block(&mut data, &v);

    let sha256 = calculate_content_hash(&data);

    Ok(DataMessage { id: mbid, sha256, dump_version: dump_version.to_string(), data })
}

/// Parse a single MusicBrainz JSONL release-group line into a [`DataMessage`].
///
/// `sha256` is [`calculate_content_hash`] of the final `data` value, computed
/// immediately before constructing the returned [`DataMessage`] — never left empty.
/// `dump_version` is stamped on the message as given and is not part of the hash.
pub fn parse_mb_release_group_line(line: &str, dump_version: &str) -> Result<DataMessage> {
    let (v, mbid) = parse_record_line(line, DataType::ReleaseGroups)?;

    let all_rels = v["relations"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    let url_rels = extract_url_rels(all_rels);
    let entity_rels = extract_entity_rels(all_rels);
    let discogs_master_id = find_discogs_id(&url_rels, "master");
    let external_links = extract_external_links(&url_rels);

    let data = serde_json::json!({
        "discogs_master_id": discogs_master_id,
        "name": v["title"],
        "mb_type": v["primary-type"],
        "secondary_types": v["secondary-types"],
        "first_release_date": v["first-release-date"],
        "disambiguation": v["disambiguation"],
        "relations": entity_rels,
        "external_links": external_links
    });

    let sha256 = calculate_content_hash(&data);

    Ok(DataMessage { id: mbid, sha256, dump_version: dump_version.to_string(), data })
}

/// The Discogs ID a record's URL relations point at, for `entity_type` (`artist`, `label`, ...).
fn record_discogs_id(v: &Value, entity_type: &str) -> Option<i64> {
    let all_rels = v["relations"].as_array().map(|a| a.as_slice()).unwrap_or(&[]);
    extract_url_rels(all_rels).iter().find_map(|rel| {
        if rel["type"].as_str() == Some("discogs") {
            extract_discogs_id(rel["url"]["resource"].as_str()?, entity_type)
        } else {
            None
        }
    })
}

/// How often, in lines, [`survey_mb_jsonl_file`] checks for a shutdown request.
const SURVEY_SHUTDOWN_CHECK_LINES: usize = 10_000;

/// What [`survey_mb_jsonl_file`] found in one file, without publishing any of it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Survey {
    /// The records and skipped lines [`parse_mb_jsonl_file`] will find in the same bytes: both
    /// passes decide line by line with the same check.
    pub summary: ParseSummary,
    /// MBID → Discogs ID of every record whose URL relations name one. Built only when asked
    /// for (the artist file, whose relations are enriched with it), empty otherwise.
    pub discogs_map: HashMap<String, i64>,
}

/// Read a whole dump file and count what publishing it would publish and skip, publishing
/// nothing. The caller holds the counts to `MUSICBRAINZ_MAX_SKIPPED_LINES` and the record floor
/// BEFORE the file is published, so a file that fails them sends none of its records.
///
/// **Blocking:** This function performs synchronous I/O and must be run on a
/// blocking thread via `tokio::task::spawn_blocking`.
///
/// With `build_discogs_map`, the same read also builds the artist pass's MBID → Discogs ID map
/// (see [`enrich_relations`]), so the artist file is not read once more for it.
///
/// The first [`SKIPPED_LINE_SAMPLE`] lines that would be skipped are logged at `warn` with their
/// line number and cause. A file that cannot be read (its xz stream is cut short or corrupt) is
/// an error. Fails with [`super::downloader::DownloadInterrupted`] once `shutdown` is cancelled,
/// checked every few thousand lines, so a stop does not wait for a multi-GB file to be read.
pub fn survey_mb_jsonl_file(path: &Path, data_type: DataType, build_discogs_map: bool, shutdown: &CancellationToken) -> Result<Survey> {
    let reader = open_jsonl_reader(path, None).context(format!("Failed to open JSONL file to check it: {:?}", path))?;

    let mut survey = Survey::default();
    for (index, line_result) in reader.lines().enumerate() {
        if index % SURVEY_SHUTDOWN_CHECK_LINES == 0 && shutdown.is_cancelled() {
            return Err(super::downloader::DownloadInterrupted.into());
        }
        let line_number = index as u64 + 1;
        let line = match line_result {
            Ok(l) => l,
            // A read error from a compressed stream (XzDecoder) is *persistent*, not
            // transient: a corrupt/truncated `.jsonl.xz` returns the same `Err` on every
            // subsequent read, so `continue` here would busy-loop forever at 100% CPU.
            // Treat it as fatal so the caller can fail the run instead of wedging.
            Err(e) => {
                return Err(e).context(format!("Failed to read line while checking MusicBrainz JSONL {:?}", path));
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match parse_record_line(trimmed, data_type) {
            Ok((v, mbid)) => {
                survey.summary.records += 1;
                if build_discogs_map && let Some(discogs_id) = record_discogs_id(&v, "artist") {
                    survey.discogs_map.insert(mbid, discogs_id);
                }
            }
            Err(e) => {
                survey.summary.skipped_lines += 1;
                if survey.summary.first_skipped_lines.len() < SKIPPED_LINE_SAMPLE {
                    survey.summary.first_skipped_lines.push(line_number);
                    warn!("⚠️ {} line {} of {:?} cannot be published: {:#}", data_type, line_number, path, e);
                }
            }
        }
    }

    if build_discogs_map {
        info!("📊 Built MBID→Discogs map: {} entries from {:?}", survey.discogs_map.len(), path);
    }
    info!(
        "🔍 Checked {:?} before publishing it: {} {} records, {} line(s) that cannot be published",
        path, survey.summary.records, data_type, survey.summary.skipped_lines
    );
    Ok(survey)
}

/// Enrich relationship entries with Discogs IDs from a lookup map.
///
/// For each relation, looks up `target_mbid` in `discogs_map` only when
/// the relation's `target_type` matches the entity type being processed.
/// Non-matching relations are passed through unchanged since the map only
/// contains IDs for one entity type.
///
/// The inserted field name is derived from the entity type — e.g.,
/// `"target_discogs_artist_id"` for artists, `"target_discogs_label_id"` for
/// labels. Currently only called for artists; if extended to other entity
/// types, ensure downstream consumers (brainzgraphinator) handle the
/// corresponding field name.
///
/// `entity_type` uses plural form from `DataType::as_str()` (e.g., "artists").
/// Relation `target_type` uses singular MusicBrainz form (e.g., "artist").
///
/// Expects relations already normalized by [`extract_entity_rels`] with
/// `target_mbid` and `target_type` fields.
pub fn enrich_relations(relations: Vec<Value>, discogs_map: &HashMap<String, i64>, entity_type: &str) -> Vec<Value> {
    // entity_type is plural ("artists"), target_type in relations is singular ("artist")
    let singular = match entity_type {
        "artists" => "artist",
        "labels" => "label",
        "releases" => "release",
        "release-groups" => "release-group",
        other => other.strip_suffix('s').unwrap_or(other),
    };
    let field_name = format!("target_discogs_{}_id", singular.replace('-', "_"));
    relations
        .into_iter()
        .map(|mut rel| {
            // Only enrich relations whose target matches the entity type
            let target_type = rel["target_type"].as_str().unwrap_or("");
            if target_type != singular {
                return rel;
            }
            let target_mbid = rel["target_mbid"].as_str().map(|s| s.to_string());
            let target_discogs_id: Value =
                target_mbid.as_deref().and_then(|mbid| discogs_map.get(mbid)).copied().map(Value::from).unwrap_or(Value::Null);
            if let Some(obj) = rel.as_object_mut() {
                obj.insert(field_name.clone(), target_discogs_id);
            }
            rel
        })
        .collect()
}

/// How many skipped line numbers [`parse_mb_jsonl_file`] keeps, and logs one by one with their
/// cause. A corrupt file can have millions of bad lines; the count covers all of them, but only
/// this many are named, so the log and the state marker stay bounded.
pub const SKIPPED_LINE_SAMPLE: usize = 5;

/// What [`parse_mb_jsonl_file`] did with one file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParseSummary {
    /// Records parsed and sent downstream.
    pub records: u64,
    /// Non-empty lines that were never sent: lines that are not valid JSON, valid JSON that is
    /// not a record ([`record_mbid`]), and records without their [`essential_field`]. Blank
    /// lines are not counted.
    pub skipped_lines: u64,
    /// The 1-based line numbers of the first [`SKIPPED_LINE_SAMPLE`] skipped lines.
    pub first_skipped_lines: Vec<u64>,
    /// The parser stopped before the end of the file because the pipeline stopped taking
    /// records: a shutdown, or a failed batcher or publisher. `records` and `skipped_lines`
    /// then count only what it read. Always `false` from a survey, which fails instead.
    pub stopped_early: bool,
}

/// Parse an xz-compressed MusicBrainz JSONL file line by line.
///
/// **Blocking:** This function performs synchronous I/O and must be run on a
/// blocking thread via `tokio::task::spawn_blocking`. Calling it directly from
/// an async context will panic.
///
/// When `discogs_map` is `Some`, artist relation targets are enriched with
/// `target_discogs_artist_id` using the provided MBID→Discogs ID lookup map.
///
/// Every message is stamped with `dump_version`, the version of the dump `path` belongs to.
///
/// Sends each successfully parsed [`DataMessage`] through `sender`, and logs a progress line at
/// `info` every `progress_interval` records (`PROGRESS_LOG_INTERVAL`).
///
/// A non-empty line that does not parse into a record (invalid JSON, JSON that is not an object
/// with a string MBID `id`, or a record without its [`essential_field`]) is skipped, not fatal,
/// and is **counted**:
/// the returned [`ParseSummary`] carries how many lines were skipped and the line numbers of
/// the first few. The first [`SKIPPED_LINE_SAMPLE`] skips are each logged at `warn` with their
/// line number and full cause, and a file with any skips ends with a `warn` summary. Deciding
/// whether that many skips fails the file is the caller's policy, not the parser's.
pub fn parse_mb_jsonl_file(
    path: &Path,
    data_type: DataType,
    sender: mpsc::Sender<DataMessage>,
    discogs_map: Option<&HashMap<String, i64>>,
    dump_version: &str,
    progress_interval: u64,
) -> Result<ParseSummary> {
    // A zero interval would make `is_multiple_of` true only for 0; the config validates > 0,
    // and this keeps a direct caller from silencing the log or dividing by zero.
    let progress_interval = progress_interval.max(1);
    let reader = open_jsonl_reader(path, Some(data_type.as_str())).context(format!("Failed to open JSONL file: {:?}", path))?;

    let parse_fn: fn(&str, &str) -> Result<DataMessage> = match data_type {
        DataType::Artists => parse_mb_artist_line,
        DataType::Labels => parse_mb_label_line,
        DataType::Releases => parse_mb_release_line,
        DataType::ReleaseGroups => parse_mb_release_group_line,
    };

    let mut summary = ParseSummary::default();
    for (index, line_result) in reader.lines().enumerate() {
        // 1-based physical line number, counting blank lines, so it matches `sed -n Np`.
        let line_number = index as u64 + 1;
        let line = match line_result {
            Ok(l) => l,
            // A read error from a compressed stream (XzDecoder) is *persistent*, not
            // transient: a corrupt/truncated `.jsonl.xz` returns the same `Err` on every
            // subsequent read, so `continue` here would busy-loop forever at 100% CPU.
            // Treat it as fatal so the caller can fail the run instead of wedging.
            Err(e) => {
                return Err(e).context(format!("Failed to read line while parsing MusicBrainz JSONL from {:?}", path));
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match parse_fn(trimmed, dump_version) {
            Ok(mut msg) => {
                // Enrich relations with target Discogs IDs when a map is provided
                if let Some(map) = discogs_map
                    && let Some(relations) = msg.data.get("relations").and_then(|r| r.as_array()).cloned()
                {
                    let enriched = enrich_relations(relations, map, data_type.as_str());
                    if let Some(obj) = msg.data.as_object_mut() {
                        obj.insert("relations".to_string(), Value::Array(enriched));
                    }
                }
                if sender.blocking_send(msg).is_err() {
                    summary.stopped_early = true;
                    break;
                }
                summary.records += 1;
                if summary.records.is_multiple_of(progress_interval) {
                    info!("🔄 Parsed {} {} MusicBrainz records", summary.records, data_type);
                }
            }
            Err(e) => {
                crate::telemetry::record_error(crate::telemetry::Stage::Parse);
                summary.skipped_lines += 1;
                if summary.first_skipped_lines.len() < SKIPPED_LINE_SAMPLE {
                    summary.first_skipped_lines.push(line_number);
                    // `{:#}` prints the whole context chain, so the serde cause (column,
                    // expected token) is in the log, not just "Failed to parse ... line".
                    warn!("⚠️ Skipping {} line {} of {:?}, which cannot be published: {:#}", data_type, line_number, path, e);
                }
            }
        }
    }

    if summary.skipped_lines > 0 {
        warn!(
            "⚠️ Skipped {} {} line(s) that cannot be published in {:?}; first line number(s): {:?}",
            summary.skipped_lines, data_type, path, summary.first_skipped_lines
        );
    }
    if summary.stopped_early {
        warn!(
            "🛑 Stopped parsing {:?} after {} {} MusicBrainz records ({} line(s) skipped): the pipeline stopped taking records",
            path, summary.records, data_type, summary.skipped_lines
        );
    } else {
        info!(
            "✅ Finished parsing {} {} MusicBrainz records from {:?} ({} line(s) skipped)",
            summary.records, data_type, path, summary.skipped_lines
        );
    }
    Ok(summary)
}

#[cfg(test)]
#[path = "tests/jsonl_parser_tests.rs"]
mod tests;
