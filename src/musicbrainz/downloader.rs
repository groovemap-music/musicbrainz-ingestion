use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use tokio::fs;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info, warn};

use crate::polite_http::{PoliteClient, PoliteConfig};
use crate::types::DataType;

/// Known file name patterns for MusicBrainz JSONL dump files.
/// Each entry maps a DataType to a list of candidate file-name patterns.
const MB_FILE_PATTERNS: &[(DataType, &[&str])] = &[
    (DataType::Artists, &["artist.jsonl.xz", "mbdump-artist.jsonl.xz", "artist.jsonl"]),
    (DataType::Labels, &["label.jsonl.xz", "mbdump-label.jsonl.xz", "label.jsonl"]),
    (DataType::ReleaseGroups, &["release-group.jsonl.xz", "mbdump-release-group.jsonl.xz", "release-group.jsonl"]),
    (DataType::Releases, &["release.jsonl.xz", "mbdump-release.jsonl.xz", "release.jsonl"]),
];

/// Entity name used for fuzzy matching when none of the exact patterns hit.
pub(crate) fn entity_keyword(dt: DataType) -> &'static str {
    match dt {
        DataType::Artists => "artist",
        DataType::Labels => "label",
        DataType::ReleaseGroups => "release-group",
        DataType::Releases => "release",
    }
}

/// Map a dump tarball's entity keyword (`artist`, `release-group`, ...) back onto the
/// `entity` attribute value the metric and span catalogs use (`artists`, `release-groups`,
/// ...), so the singular tarball spelling never leaks into a span name.
fn entity_attribute(entity: &str) -> &'static str {
    DataType::musicbrainz().into_iter().find(|dt| entity_keyword(*dt) == entity).map(|dt| dt.as_str()).unwrap_or("unknown")
}

/// Discover available MusicBrainz JSONL dump files in the given directory.
/// Returns a map of DataType -> file path for each found dump file.
pub fn discover_mb_dump_files(root: &Path) -> Result<HashMap<DataType, PathBuf>> {
    let mut found: HashMap<DataType, PathBuf> = HashMap::new();

    // `root` comes from operator-controlled config (CLI/env var), not HTTP input.
    let read_dir_result = std::fs::read_dir(root); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path

    // A listing failure that is NOT "directory missing" is a genuine I/O error and must not
    // be reported to the caller as "no dump files" — process_musicbrainz_data treats an empty
    // map as a benign Completed run, so an EACCES/EIO/EMFILE would be durably misreported as
    // success on every cycle. It is remembered here rather than returned immediately because
    // the exact-name probing below needs no directory listing at all and still succeeds when
    // the directory is traversable but not listable.
    let mut listing_error: Option<std::io::Error> = None;

    let entries: Vec<_> = match read_dir_result {
        Ok(rd) => rd
            .filter_map(|entry| match entry {
                Ok(entry) => Some(entry),
                Err(e) => {
                    warn!("⚠️ Skipping unreadable entry in MusicBrainz dump directory {:?}: {:#}", root, e);
                    None
                }
            })
            .filter(|entry| match entry.file_type() {
                Ok(ft) => ft.is_file(),
                Err(e) => {
                    warn!("⚠️ Cannot stat {:?} in MusicBrainz dump directory: {:#}", entry.path(), e);
                    false
                }
            })
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // Genuinely absent directory — nothing has been downloaded yet. Benign.
            warn!("⚠️ MusicBrainz dump directory {:?} does not exist: {:#}", root, e);
            Vec::new()
        }
        Err(e) => {
            warn!("⚠️ Cannot list MusicBrainz dump directory {:?}: {:#} — falling back to exact-name probing", root, e);
            listing_error = Some(e);
            Vec::new()
        }
    };

    for (data_type, patterns) in MB_FILE_PATTERNS {
        // Try exact pattern matches first
        for pattern in *patterns {
            let candidate = root.join(pattern); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
            if candidate.exists() {
                info!("📋 Found MusicBrainz {} dump: {:?}", data_type, candidate);
                found.insert(*data_type, candidate);
                break;
            }
        }

        // If no exact match, try fuzzy: any file containing the entity name and ending in .jsonl.xz
        if !found.contains_key(data_type) {
            let keyword = entity_keyword(*data_type);
            for entry in &entries {
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                if name_str.contains(keyword)
                    && !(data_type == &DataType::Releases && name_str.contains("release-group"))
                    && (name_str.ends_with(".jsonl.xz") || name_str.ends_with(".jsonl"))
                {
                    let path = entry.path();
                    info!("📋 Found MusicBrainz {} dump (fuzzy match): {:?}", data_type, path);
                    found.insert(*data_type, path);
                    break;
                }
            }
        }
    }

    if found.is_empty() {
        // Exact-name probing recovered nothing, so the listing failure is the reason we
        // found no files. Surface it as an error instead of an empty (success) result.
        if let Some(e) = listing_error {
            return Err(e).context(format!("Failed to read MusicBrainz dump directory {root:?}"));
        }
        warn!("⚠️ No MusicBrainz dump files found in {:?}", root);
    } else {
        info!("📋 Discovered {} MusicBrainz dump file(s) in {:?}", found.len(), root);
        for (dt, path) in &found {
            debug!("📋   {} -> {:?}", dt, path);
        }
    }

    Ok(found)
}

/// Detect the version (date) of the dump from directory name or current date.
///
/// Tries to extract a YYYYMMDD date from the last component of the directory
/// path (e.g., `/data/20260322/` -> `"20260322"`).  Falls back to the current
/// date formatted as `YYYYMMDD`.
pub fn detect_mb_dump_version(root: &Path) -> String {
    if let Some(dir_name) = root.file_name().and_then(|n| n.to_str()) {
        // Check if the directory name looks like a YYYYMMDD date
        if dir_name.len() == 8 && dir_name.chars().all(|c| c.is_ascii_digit()) {
            info!("📋 Detected MusicBrainz dump version from directory name: {}", dir_name);
            return dir_name.to_string();
        }

        // Also try extracting a date from a longer name (e.g., "mbdump-20260322")
        for segment in dir_name.split(&['-', '_', '.'][..]) {
            if segment.len() == 8 && segment.chars().all(|c| c.is_ascii_digit()) {
                info!("📋 Detected MusicBrainz dump version from directory name segment: {}", segment);
                return segment.to_string();
            }
        }
    }

    let fallback = chrono::Utc::now().format("%Y%m%d").to_string();
    info!("📋 Using current date as MusicBrainz dump version: {}", fallback);
    fallback
}

/// Scan `root` for subdirectories matching the MusicBrainz version pattern
/// (YYYYMMDD-HHMMSS) and return the path to the most recent one.
pub fn find_latest_mb_directory(root: &Path) -> Option<PathBuf> {
    let version_pattern = regex::Regex::new(r"^\d{8}-\d{6}$").ok()?;

    let mut versions: Vec<String> = match std::fs::read_dir(root) {
        Ok(rd) => rd
            .filter_map(|e| e.ok())
            .filter(|e| e.file_type().map(|ft| ft.is_dir()).unwrap_or(false))
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                if version_pattern.is_match(&name) { Some(name) } else { None }
            })
            .collect(),
        Err(_) => return None,
    };

    versions.sort_by(|a, b| b.cmp(a));
    // `root` comes from operator-controlled config (CLI/env var), not HTTP input.
    versions.first().map(|v| root.join(v)) // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
}

/// Delete the version directories under `root` that a finished `current` version has replaced:
/// everything but the `keep` newest versions, `current` always among them. Returns the versions
/// deleted.
///
/// Only directories named like a dump version (`YYYYMMDD-HHMMSS`) are touched, symlinks are not
/// followed, and versions newer than `current` are left alone. A directory that cannot be
/// deleted is logged and skipped: the next finished version tries again.
pub fn prune_old_versions(root: &Path, current: &str, keep: usize) -> Vec<String> {
    let Ok(version_pattern) = regex::Regex::new(r"^\d{8}-\d{6}$") else {
        return Vec::new();
    };
    if !version_pattern.is_match(current) {
        return Vec::new();
    }
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut versions: Vec<String> = entries
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().map(|ft| ft.is_dir()).unwrap_or(false))
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|name| version_pattern.is_match(name))
        .collect();
    versions.sort_by(|a, b| b.cmp(a));

    let keep = keep.max(1);
    let mut removed = Vec::new();
    for (rank, version) in versions.iter().enumerate() {
        if rank < keep || version.as_str() >= current {
            continue;
        }
        let dir = root.join(version); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {
                info!("🧹 Deleted old MusicBrainz dump version {} (keeping the {} newest)", version, keep);
                removed.push(version.clone());
            }
            Err(e) => warn!("⚠️ Could not delete old MusicBrainz dump version {:?}: {:#}", dir, e),
        }
    }
    removed
}

/// MusicBrainz entity names for download (singular, matching tarball names)
const MB_ENTITIES: &[&str] = &["artist", "label", "release-group", "release"];

const MB_MAX_DOWNLOAD_RETRIES: u32 = 3;

// Post-connect transport-error retry. Rate-limit handling lives in `polite_http`.
#[cfg(not(test))]
const MB_RETRY_BASE_DELAY_MS: u64 = 2_000;
#[cfg(test)]
const MB_RETRY_BASE_DELAY_MS: u64 = 10;

fn entity_is_complete(version_dir: &Path, entity: &str) -> bool {
    // `version_dir` is derived from operator configuration and a validated upstream
    // version; `entity` comes from the closed MB_ENTITIES set.
    version_dir.join(format!("{entity}.jsonl")).exists() // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        || version_dir.join(format!("{entity}.jsonl.xz")).exists() // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
}

/// One `{entity}.jsonl.xz` this download wrote to disk, identified by the SHA-256 of the bytes
/// it wrote.
///
/// The upstream tarball's checksum proves the download was good; this one proves the local
/// file still is. The pipeline stores it in the state marker and checks every file against it
/// before reading it, so a file damaged on disk after the download is caught and downloaded
/// again instead of being trusted forever.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDumpFile {
    /// The file's name in the version directory, the key the state marker uses.
    pub file_name: String,
    /// The size of the file on disk.
    pub bytes: u64,
    /// Lower-case hex SHA-256 of the file on disk.
    pub sha256: String,
}

/// Result of a MusicBrainz download attempt
#[derive(Debug)]
pub enum MbDownloadResult {
    /// Every entity file was already on disk; nothing was fetched.
    AlreadyCurrent(String),
    /// At least one entity was fetched. The files written by this download are listed, each
    /// with the checksum of the bytes written.
    Downloaded(String, Vec<VerifiedDumpFile>),
}

impl MbDownloadResult {
    pub fn version(&self) -> &str {
        match self {
            MbDownloadResult::AlreadyCurrent(v) | MbDownloadResult::Downloaded(v, _) => v,
        }
    }

    /// The files this download wrote. Empty when the version was already on disk.
    pub fn fetched(&self) -> &[VerifiedDumpFile] {
        match self {
            MbDownloadResult::AlreadyCurrent(_) => &[],
            MbDownloadResult::Downloaded(_, files) => files,
        }
    }
}

/// The SHA-256 and size of the file at `path`, read in full.
///
/// **Blocking:** run it on a blocking thread. A dump file can be tens of gigabytes, so the read
/// gives up with [`DownloadInterrupted`] as soon as `shutdown` is cancelled.
pub fn sha256_file(path: &Path, shutdown: &CancellationToken) -> Result<(String, u64)> {
    // `path` is a dump file under the operator-configured root, found by discover_mb_dump_files.
    let file = std::fs::File::open(path).with_context(|| format!("Failed to open {path:?} to verify its checksum"))?; // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
    let mut reader = HashingReader::new(file);
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        if shutdown.is_cancelled() {
            return Err(DownloadInterrupted.into());
        }
        if reader.read(&mut buf).with_context(|| format!("Failed to read {path:?} to verify its checksum"))? == 0 {
            break;
        }
    }
    Ok(reader.finalize())
}

/// The download stopped because shutdown was requested. Any partial output was removed, so the
/// next run resumes from the last fully verified entity.
#[derive(Debug)]
pub struct DownloadInterrupted;

impl std::fmt::Display for DownloadInterrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MusicBrainz download interrupted by shutdown")
    }
}

impl std::error::Error for DownloadInterrupted {}

pub struct MbDownloader {
    output_directory: PathBuf,
    base_url: String,
    client: PoliteClient,
    shutdown: CancellationToken,
}

impl MbDownloader {
    pub fn new(output_directory: PathBuf, base_url: String) -> Self {
        let mut cfg = PoliteConfig::musicbrainz();
        if cfg!(test) {
            cfg.min_gap = std::time::Duration::from_millis(10);
        }
        // Constructing PoliteClient with the default user-agent should not fail under
        // normal conditions; if it does (e.g., reqwest TLS init failure on a misconfigured
        // host), we'd rather surface the error on first use than panic at startup, but
        // the existing API is non-fallible here, so we fall back to a best-effort default.
        let client = PoliteClient::new(cfg).expect("polite HTTP client init failed — TLS or system config broken");
        // The base is a directory: relative dump paths are joined onto it. Config validates the URL
        // at startup; this only makes a base passed in directly join the same way.
        let base_url = crate::config::with_single_trailing_slash(&base_url);
        Self { output_directory, base_url, client, shutdown: CancellationToken::new() }
    }

    /// The URL of `relative` under the dump base, joined with `Url::join` so that the base's
    /// trailing slash, or its absence, cannot change which path is requested.
    fn dump_url(&self, relative: &str) -> Result<String> {
        let base = url::Url::parse(&self.base_url).with_context(|| format!("invalid MusicBrainz dump URL {}", self.base_url))?;
        let joined = base.join(relative).with_context(|| format!("cannot join {relative:?} onto {}", self.base_url))?;
        Ok(joined.to_string())
    }

    /// Replace the HTTP client's pacing and retry policy. Tests use it to make the throttle
    /// retries (429/503, up to 30 minutes each by default) take milliseconds.
    #[cfg(test)]
    pub(crate) fn with_polite_config(mut self, cfg: PoliteConfig) -> Self {
        self.client = PoliteClient::new(cfg).expect("polite HTTP client init failed");
        self
    }

    /// Stop the download as soon as `shutdown` is cancelled: between body chunks, and during
    /// any request, rate-limit wait or retry backoff. The download then fails with
    /// [`DownloadInterrupted`]. Without this a SIGTERM waits out a multi-hour download.
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }

    /// Run `fut` to completion unless shutdown is requested first. The polite client's
    /// rate-limit waits (up to 30 minutes) happen inside these futures, so a stop must not
    /// wait them out.
    async fn unless_shutdown<T>(&self, fut: impl std::future::Future<Output = T>) -> Result<T> {
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => Err(DownloadInterrupted.into()),
            out = fut => Ok(out),
        }
    }

    /// Discover the latest MusicBrainz dump version and download it if not already present.
    pub async fn download_latest(&self) -> Result<MbDownloadResult> {
        // Step 1: Scrape index page for version directories
        info!("🌐 Fetching MusicBrainz dump index from {}...", self.base_url);
        let response = self.unless_shutdown(self.client.get(&self.base_url)).await?.context("Failed to fetch MusicBrainz dump index")?;
        if !response.status().is_success() {
            return Err(anyhow::anyhow!("MusicBrainz index returned HTTP {} for {}", response.status(), self.base_url));
        }
        let html = self.unless_shutdown(response.text()).await?.context("Failed to read index HTML")?;

        let versions = parse_version_directories(&html);
        if versions.is_empty() {
            return Err(anyhow::anyhow!("No version directories found at {}", self.base_url));
        }

        // Walk the index newest first and take the first version that is usable: already on
        // disk in full, or with a SHA256SUMS that lists every tarball. A directory MetaBrainz
        // has created but not filled yet must not fail the run (a first run would exit, a
        // periodic run would lose a whole cycle); the older complete dump is taken instead.
        let mut skipped: Vec<String> = Vec::new();
        for version in &versions {
            if self.is_version_complete(&self.output_directory.join(version)) {
                info!("📋 Latest usable MusicBrainz dump version: {} (already on disk)", version);
                return self.download_version(version).await;
            }
            match self.fetch_sha256sums(version).await? {
                Ok(checksums) => {
                    info!("📋 Latest usable MusicBrainz dump version: {}", version);
                    return self.download_with_checksums(version, &checksums).await;
                }
                Err(reason) => {
                    warn!("⏭️ Skipping MusicBrainz dump version {}: {}", version, reason);
                    skipped.push(format!("{version}: {reason}"));
                }
            }
        }
        Err(anyhow::anyhow!("No complete MusicBrainz dump version found at {} ({})", self.base_url, skipped.join("; ")))
    }

    /// Fetch and check the `SHA256SUMS` of `version`.
    ///
    /// The outer `Result` is a failure of the run (transport error, shutdown, an unexpected HTTP
    /// status). The inner one says whether the version is usable: `Err(reason)` means the
    /// directory is not published completely yet (`SHA256SUMS` is 404/410 or does not list all
    /// four tarballs), so the caller may fall back to an older version. Other HTTP statuses,
    /// such as a 5xx, fail the run instead: they say nothing about the version and silently
    /// moving to an older dump on a transient outage would be wrong.
    async fn fetch_sha256sums(&self, version: &str) -> Result<std::result::Result<HashMap<String, String>, String>> {
        let sha_url = self.dump_url(&format!("{version}/SHA256SUMS"))?;
        info!("⬇️ Fetching SHA256SUMS from {}...", sha_url);
        let sha_response = self.unless_shutdown(self.client.get(&sha_url)).await?.context("Failed to fetch SHA256SUMS")?;
        let status = sha_response.status();
        if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::GONE {
            return Ok(Err(format!("SHA256SUMS returned HTTP {status} for {sha_url}")));
        }
        if !status.is_success() {
            return Err(anyhow::anyhow!("MusicBrainz SHA256SUMS returned HTTP {} for {}", status, sha_url));
        }
        let sha_content = self.unless_shutdown(sha_response.text()).await?.context("Failed to read SHA256SUMS")?;
        let checksums = parse_sha256sums(&sha_content);
        // An entity already extracted by an earlier run needs no tarball line (see the per-entity
        // resume in `download_with_checksums`), so only the entities still to fetch must be listed.
        let version_dir = self.output_directory.join(version); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        for entity in MB_ENTITIES {
            let tarball_name = format!("{entity}.tar.xz");
            if !checksums.contains_key(&tarball_name) && !entity_is_complete(&version_dir, entity) {
                return Ok(Err(format!("No SHA256 checksum found for {tarball_name} in SHA256SUMS")));
            }
        }
        Ok(Ok(checksums))
    }

    /// Download every entity file of `version` that is not on disk yet.
    ///
    /// The pipeline calls this directly to replace a local file it found damaged and deleted:
    /// the version is already known, and asking the index again could switch to a newer one
    /// half-way through processing this one.
    pub async fn download_version(&self, version: &str) -> Result<MbDownloadResult> {
        // Step 2: Check if already downloaded
        let version_dir = self.output_directory.join(version); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        if self.is_version_complete(&version_dir) {
            info!("✅ MusicBrainz dump {} already downloaded", version);
            return Ok(MbDownloadResult::AlreadyCurrent(version.to_string()));
        }

        // Step 3: Download SHA256SUMS
        let checksums = match self.fetch_sha256sums(version).await? {
            Ok(checksums) => checksums,
            Err(reason) => return Err(anyhow::anyhow!("MusicBrainz dump {version} is not usable: {reason}")),
        };
        self.download_with_checksums(version, &checksums).await
    }

    async fn download_with_checksums(&self, version: &str, checksums: &HashMap<String, String>) -> Result<MbDownloadResult> {
        let version_dir = self.output_directory.join(version); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path

        // Step 4: Create version directory
        fs::create_dir_all(&version_dir).await.with_context(|| format!("Failed to create directory: {:?}", version_dir))?;

        // Step 5: Download, verify, and extract each entity — streamed end-to-end.
        // The .tar.xz bytes flow directly from the network through the xz decoder,
        // tar extractor, and xz encoder, landing on disk only as {entity}.jsonl.xz.
        // SHA256 is computed on the raw compressed bytes as they flow past.
        let mut fetched = Vec::new();
        for entity in MB_ENTITIES {
            let out_path = version_dir.join(format!("{}.jsonl.xz", entity)); // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path

            // Per-entity resume. A final `{entity}.jsonl(.xz)` can only exist because a previous
            // run fully extracted and SHA256-verified it (see `is_version_complete` — the download
            // path renames into place only after verification), so trusting it here is no weaker
            // an assumption than the version-level gate already makes for all four entities.
            // Without this skip, a run that dies on entity N re-downloads and re-extracts the
            // multi-GB tarballs of entities 1..N-1 on every retry. Both the compressed and bare
            // variants are honored, matching `is_version_complete` and `discover_mb_dump_files`.
            if entity_is_complete(&version_dir, entity) {
                info!("⏭️ MusicBrainz {} dump already extracted, skipping re-download", entity);
                continue;
            }

            // Looked up after the skip so an already-materialized entity does not fail the whole
            // run when its checksum line is absent from SHA256SUMS.
            let tarball_name = format!("{}.tar.xz", entity);
            let expected_hash = checksums
                .get(&tarball_name)
                .ok_or_else(|| anyhow::anyhow!("No SHA256 checksum found for {} in SHA256SUMS", tarball_name))?;

            let download_url = self.dump_url(&format!("{version}/{tarball_name}"))?;

            // Acquisition and processing are separate phases of the run, so an entity's
            // download cannot share a span with its parse — this loop has finished every
            // entity before the first one is parsed. The download therefore opens its own
            // `extract {source} {entity}` root, with `download` as its child, and the
            // processing phase opens a second one for the same entity.
            let extract_span = crate::telemetry::extract_span(entity_attribute(entity));
            let download_span = extract_span.in_scope(crate::telemetry::download_span);

            let written = self
                .stream_download_verify_extract(&download_url, entity, expected_hash, &out_path)
                .instrument(download_span)
                .instrument(extract_span)
                .await?;
            fetched.push(written);

            info!("✅ Successfully streamed MusicBrainz {} dump to jsonl.xz", entity);
        }

        info!("✅ MusicBrainz dump {} download complete", version);
        Ok(MbDownloadResult::Downloaded(version.to_string(), fetched))
    }

    /// Check whether a version directory contains all expected entity JSONL files.
    /// Recognizes both uncompressed `.jsonl` and compressed `.jsonl.xz` variants.
    ///
    /// Existence is a sufficient completeness signal *because* the download path never
    /// materializes a final `{entity}.jsonl.xz` until it is fully extracted and SHA256-verified:
    /// [`Self::stream_download_verify_extract`] streams to a `.tmp` sibling and atomically renames
    /// only on success. A crashed run leaves a `.tmp` (ignored here), never a truncated final file.
    pub(crate) fn is_version_complete(&self, version_dir: &Path) -> bool {
        if !version_dir.is_dir() {
            return false;
        }
        MB_ENTITIES.iter().all(|entity| entity_is_complete(version_dir, entity))
    }

    /// Stream a `.tar.xz` from `url` straight through xz decompression, tar extraction, and
    /// xz re-compression into `{entity}.jsonl.xz` without ever writing the source tarball to disk.
    ///
    /// The raw compressed bytes flow through a [`HashingReader`] so SHA256 is verified against
    /// the published checksum. Because the tar iterator may stop reading after the target entry,
    /// the caller drains the remainder of the stream post-extraction to ensure every byte is
    /// hashed. On any failure (network, checksum, extraction) the partial output file is removed
    /// and the attempt is retried up to [`MB_MAX_DOWNLOAD_RETRIES`] times with exponential backoff.
    ///
    /// Returns the written file with the SHA-256 of its own bytes, hashed as they were written.
    async fn stream_download_verify_extract(&self, url: &str, entity: &str, expected_sha256: &str, out_path: &Path) -> Result<VerifiedDumpFile> {
        use futures::StreamExt;
        use tokio_util::io::{StreamReader, SyncIoBridge};

        // Durability: never write the compressed output at its FINAL path while it is still
        // partial/unverified. Stream to a sibling `.tmp` and atomically rename to `out_path`
        // only after SHA256 passes. A hard crash (OOM/SIGKILL/power loss) mid-extraction then
        // leaves only a `{entity}.jsonl.xz.tmp` — which is_version_complete does NOT accept —
        // instead of a truncated `{entity}.jsonl.xz` that would be forever trusted as complete.
        //
        // Extending that guarantee from process kills to actual power loss needs two fsyncs,
        // because ordering between the data blocks and the directory entry is otherwise not
        // guaranteed: the `.tmp` file's data is fsynced before the rename (in
        // `extract_entity_from_reader`), and the parent directory is fsynced after it
        // (`sync_parent_dir`).
        let tmp_path = tmp_download_path(out_path);
        let mut last_error: Option<anyhow::Error> = None;

        for attempt in 1..=MB_MAX_DOWNLOAD_RETRIES {
            if attempt > 1 {
                if tmp_path.exists() {
                    let _ = fs::remove_file(&tmp_path).await;
                }
                let delay_ms = MB_RETRY_BASE_DELAY_MS * (1u64 << (attempt - 2));
                warn!("🔄 Retry {}/{} for {} (waiting {}ms)...", attempt - 1, MB_MAX_DOWNLOAD_RETRIES - 1, entity, delay_ms);
                self.unless_shutdown(tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms))).await?;
            }

            info!("⬇️ Streaming {} (attempt {}/{})...", entity, attempt, MB_MAX_DOWNLOAD_RETRIES);

            let response = match self.unless_shutdown(self.client.get(url)).await? {
                Ok(r) => r,
                Err(e) => {
                    let msg = format!("Failed to start download for {}: {:#}", entity, e);
                    warn!("⚠️ {}", msg);
                    last_error = Some(anyhow::anyhow!(msg));
                    continue;
                }
            };

            if !response.status().is_success() {
                let msg = format!("HTTP error downloading {}: {}", entity, response.status());
                warn!("⚠️ {}", msg);
                last_error = Some(anyhow::anyhow!(msg));
                continue;
            }

            // Bridge the async reqwest byte stream to a blocking Read and tee SHA256 on the way past.
            // Every chunk races the shutdown token, so a stop request ends the stream with an
            // error at once, even when the server is slow or stalled, instead of after the
            // whole (multi-hour) entity or a 120s read timeout.
            let shutdown = self.shutdown.clone();
            let byte_stream = futures::stream::unfold(Some(response.bytes_stream()), move |body| {
                let shutdown = shutdown.clone();
                async move {
                    let mut body = body?;
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => Some((Err(std::io::Error::other(DownloadInterrupted)), None)),
                        chunk = body.next() => chunk.map(|c| (c.map_err(std::io::Error::other), Some(body))),
                    }
                }
            });
            let async_read = StreamReader::new(Box::pin(byte_stream));
            let sync_read = SyncIoBridge::new(async_read);
            let hashing_reader = HashingReader::new(sync_read);

            let entity_owned = entity.to_string();
            let expected_hash_owned = expected_sha256.to_string();
            let out_path_owned = tmp_path.to_path_buf();
            let attempt_start = std::time::Instant::now();

            let extract_result = tokio::task::spawn_blocking(move || -> Result<(u64, u64, String)> {
                // Core extraction — reads bytes from the network through xz → tar → xz encoder.
                // Returns the recovered reader so we can drain remaining bytes through the hasher.
                let (mut recovered, written_sha256) = extract_entity_from_reader(hashing_reader, &entity_owned, &out_path_owned)?;

                // The tar iterator may stop as soon as the target entry is written, leaving some
                // compressed bytes unread. Drain them so SHA256 sees every byte before finalize().
                let mut discard = [0u8; 64 * 1024];
                loop {
                    match recovered.read(&mut discard) {
                        Ok(0) => break,
                        Ok(_) => continue,
                        Err(e) => return Err(anyhow::anyhow!("Failed to drain compressed stream: {:#}", e)),
                    }
                }

                let (actual_hash, total_bytes) = recovered.finalize();
                if actual_hash != expected_hash_owned {
                    let _ = std::fs::remove_file(&out_path_owned);
                    return Err(anyhow::anyhow!("SHA256 mismatch for {}: expected {}, got {}", entity_owned, expected_hash_owned, actual_hash));
                }
                let compressed_out = std::fs::metadata(&out_path_owned).map(|m| m.len()).unwrap_or(0);
                Ok((total_bytes, compressed_out, written_sha256))
            })
            .await
            .context("Streaming extraction task panicked")?;

            match extract_result {
                Ok((total_bytes, compressed_out, written_sha256)) => {
                    // SHA256 verified inside the blocking task — now atomically publish the
                    // fully-written, checksum-verified file at its final path.
                    if let Err(e) = fs::rename(&tmp_path, out_path).await {
                        let msg = format!("Failed to atomically rename {:?} -> {:?}: {:#}", tmp_path, out_path, e);
                        warn!("⚠️ {}", msg);
                        last_error = Some(anyhow::anyhow!(msg));
                        let _ = fs::remove_file(&tmp_path).await;
                        continue;
                    }
                    // Make the new directory entry itself durable; the file's own data was
                    // fsynced before the rename inside extract_entity_from_reader.
                    {
                        let out_path_for_sync = out_path.to_path_buf();
                        let _ = tokio::task::spawn_blocking(move || sync_parent_dir(&out_path_for_sync)).await;
                    }
                    // Bytes pulled over the network for this entity — the compressed tarball
                    // stream, counted once the download is known good (SHA256 verified).
                    crate::telemetry::record_download_bytes(total_bytes);
                    let elapsed = attempt_start.elapsed().as_secs_f64();
                    let speed = if elapsed > 0.0 { (total_bytes as f64 / 1_048_576.0) / elapsed } else { 0.0 };
                    info!(
                        "✅ Streamed {} ({:.1} MB in {:.1} MB .tar.xz → {:.1} MB .jsonl.xz in {:.1}s, {:.1} MB/s, SHA256 verified)",
                        entity,
                        total_bytes as f64 / 1_048_576.0,
                        total_bytes as f64 / 1_048_576.0,
                        compressed_out as f64 / 1_048_576.0,
                        elapsed,
                        speed
                    );
                    let file_name = out_path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                    return Ok(VerifiedDumpFile { file_name, bytes: compressed_out, sha256: written_sha256 });
                }
                Err(_) if self.shutdown.is_cancelled() => {
                    // The stream was cut by the shutdown token (or failed while stopping): no
                    // retry, and no partial file left behind for the next run to trip over.
                    if tmp_path.exists() {
                        let _ = fs::remove_file(&tmp_path).await;
                    }
                    info!("🛑 Shutdown requested, abandoning the {} download", entity);
                    return Err(DownloadInterrupted.into());
                }
                Err(e) => {
                    warn!("⚠️ Attempt {}/{} failed for {}: {:#}", attempt, MB_MAX_DOWNLOAD_RETRIES, entity, e);
                    last_error = Some(e);
                    if tmp_path.exists() {
                        let _ = fs::remove_file(&tmp_path).await;
                    }
                    continue;
                }
            }
        }

        error!("❌ Download failed after {} attempts for {}", MB_MAX_DOWNLOAD_RETRIES, entity);
        crate::telemetry::record_error(crate::telemetry::Stage::Download);
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("Download failed after {} attempts", MB_MAX_DOWNLOAD_RETRIES)))
    }
}

/// `Read` adapter that tees every byte through a SHA256 hasher while counting total bytes read.
/// The hash is available via [`HashingReader::finalize`] once all reads are complete.
struct HashingReader<R: Read> {
    inner: R,
    hasher: Sha256,
    bytes: u64,
}

impl<R: Read> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self { inner, hasher: Sha256::new(), bytes: 0 }
    }

    fn finalize(self) -> (String, u64) {
        (hex::encode(self.hasher.finalize()), self.bytes)
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0 {
            self.hasher.update(&buf[..n]);
            self.bytes += n as u64;
        }
        Ok(n)
    }
}

/// `Write` adapter that hashes every byte written through it with SHA-256.
struct HashingWriter<W: Write> {
    inner: W,
    hasher: Sha256,
}

impl<W: Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self { inner, hasher: Sha256::new() }
    }

    /// The inner writer and the lower-case hex SHA-256 of everything written.
    fn finalize(self) -> (W, String) {
        (self.inner, hex::encode(self.hasher.finalize()))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // Hash only what the inner writer accepted, so a short write is not hashed twice.
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Parse version directory names (YYYYMMDD-HHMMSS) from an HTML index page.
/// Returns them sorted descending (most recent first).
#[allow(dead_code)]
pub fn parse_version_directories(html: &str) -> Vec<String> {
    static VERSION_PATTERN: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r#"href="(\d{8}-\d{6})/?"#).expect("hardcoded regex is valid"));
    let pattern = &*VERSION_PATTERN;
    let mut versions: Vec<String> = pattern.captures_iter(html).filter_map(|cap| cap.get(1).map(|m| m.as_str().to_string())).collect();
    versions.sort_by(|a, b| b.cmp(a));
    versions.dedup();
    versions
}

/// Parse a SHA256SUMS file into a map of filename -> hex hash.
#[allow(dead_code)]
pub fn parse_sha256sums(content: &str) -> HashMap<String, String> {
    content
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.is_empty() {
                return None;
            }
            let mut parts = line.splitn(2, char::is_whitespace);
            let hash = parts.next()?.trim().to_string();
            let filename = parts.next()?.trim().trim_start_matches('*').to_string();
            Some((filename, hash))
        })
        .collect()
}

/// Derive the temporary staging path for a final `{entity}.jsonl.xz` output.
///
/// Appends a `.tmp` suffix so the in-progress file never matches the `.jsonl` / `.jsonl.xz`
/// existence check in [`MbDownloader::is_version_complete`]. A crash mid-write therefore leaves
/// a `.tmp` artifact that is correctly treated as incomplete, and the final path only ever
/// appears via an atomic rename after full extraction and (for the network path) SHA256 verification.
fn tmp_download_path(out_path: &Path) -> PathBuf {
    let mut name = out_path.as_os_str().to_os_string();
    name.push(".tmp");
    PathBuf::from(name)
}

/// fsync the directory that contains `path` so a rename into it survives power loss.
///
/// `rename(2)` is atomic with respect to what a running system observes, but on journaling
/// file systems the *new directory entry* only becomes durable once the parent directory is
/// itself fsynced. Without this, the rename can be persisted while the renamed file's data
/// blocks are not — the exact shape that leaves a truncated `{entity}.jsonl.xz` at a path
/// `is_version_complete` trusts forever.
///
/// Best-effort: on platforms where a directory cannot be opened for sync this warns rather
/// than failing an otherwise complete, checksum-verified download.
pub(crate) fn sync_parent_dir(path: &Path) {
    let Some(parent) = path.parent() else {
        return;
    };
    // `parent` is derived from operator-controlled config, not HTTP input.
    match std::fs::File::open(parent) {
        // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        Ok(dir) => {
            if let Err(e) = dir.sync_all() {
                warn!("⚠️ Failed to fsync directory {:?}: {:#}", parent, e);
            }
        }
        Err(e) => warn!("⚠️ Failed to open directory {:?} for fsync: {:#}", parent, e),
    }
}

/// Extract `mbdump/<entity>` from a `.tar.xz` file on disk into a compressed `.jsonl.xz`
/// output file. Thin wrapper around [`extract_entity_from_reader`] — kept as a stable public
/// entry point so existing disk-based tests and any standalone callers keep working.
///
/// Writes to a `.tmp` sibling and atomically renames to `out_path` only after extraction
/// completes, so an interrupted run never leaves a truncated file at the final path.
#[allow(dead_code)]
pub fn extract_entity_from_tarball(tar_path: &Path, entity: &str, out_path: &Path) -> Result<()> {
    // `tar_path` and `out_path` come from operator-controlled config (CLI/env var), not HTTP input.
    let file = std::fs::File::open(tar_path) // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
        .with_context(|| format!("Failed to open tarball: {:?}", tar_path))?;
    let tmp_path = tmp_download_path(out_path);
    extract_entity_from_reader(file, entity, &tmp_path)?;
    std::fs::rename(&tmp_path, out_path).with_context(|| format!("Failed to rename {:?} -> {:?}", tmp_path, out_path))?;
    sync_parent_dir(out_path);
    Ok(())
}

/// Environment variable that overrides the number of xz encoder threads.
pub const XZ_THREADS_ENV: &str = "MUSICBRAINZ_XZ_THREADS";
/// Default (and cap) for the xz encoder thread count when the env override is absent.
const DEFAULT_XZ_THREADS: u32 = 6;
/// xz preset for the re-encode. A low preset trades a little output size for a large speedup;
/// the data is only re-read once by the parser. See the bead measurements for the choice.
const XZ_PRESET: u32 = 1;

/// Largest accepted `MUSICBRAINZ_XZ_THREADS`. Each thread holds its own encoder state, so a
/// typo like `600` would otherwise ask for gigabytes of memory.
pub(crate) const MAX_XZ_THREADS: u32 = 64;

/// Resolve the encoder thread count: `MUSICBRAINZ_XZ_THREADS` if set to an integer from 1 to
/// [`MAX_XZ_THREADS`], otherwise `min(available cores, 6)`. A set but invalid value logs a
/// warning and falls back to that default. Never returns 0.
pub(crate) fn xz_threads() -> u32 {
    let value = std::env::var(XZ_THREADS_ENV).ok();
    let cores = std::thread::available_parallelism().map(|n| n.get() as u32).unwrap_or(1);
    let threads = resolve_xz_threads(value.as_deref(), cores);
    if let Some(v) = value.as_deref().map(str::trim).filter(|v| !v.is_empty())
        && v.parse::<u32>().ok().filter(|n| (1..=MAX_XZ_THREADS).contains(n)).is_none()
    {
        warn!("⚠️ {XZ_THREADS_ENV}={v:?} is not an integer from 1 to {MAX_XZ_THREADS}; using {threads}");
    }
    threads
}

pub(crate) fn resolve_xz_threads(env_value: Option<&str>, cores: u32) -> u32 {
    if let Some(n) = env_value.and_then(|v| v.trim().parse::<u32>().ok()).filter(|n| (1..=MAX_XZ_THREADS).contains(n)) {
        return n;
    }
    cores.clamp(1, DEFAULT_XZ_THREADS)
}

/// Multi-threaded xz encoder writing one standard multi-block `.xz` stream, readable by the
/// ordinary single-stream `XzDecoder` the parser uses.
fn new_mt_encoder<W: Write>(out: W, threads: u32) -> Result<xz2::write::XzEncoder<W>> {
    let stream = xz2::stream::MtStreamBuilder::new()
        .threads(threads)
        .preset(XZ_PRESET)
        .check(xz2::stream::Check::Crc64)
        .encoder()
        .context("Failed to initialise multi-threaded xz encoder")?;
    Ok(xz2::write::XzEncoder::new_stream(out, stream))
}

/// Core extraction: pull a `.tar.xz` byte stream through an XZ decoder, locate
/// `mbdump/<entity>` inside the tar archive, and re-encode it as `.jsonl.xz` at the given path.
///
/// Generic over any blocking `Read`, so the same code path handles both on-disk tarballs
/// (`File`) and live network streams (via `SyncIoBridge<StreamReader<…>>`). On success,
/// returns the inner reader so callers can drain any unread trailing bytes — necessary
/// when SHA256 is being computed on the way in, because the tar iterator typically stops
/// as soon as the target entry is written.
///
/// The bytes written are hashed on their way to disk, and their SHA-256 is returned with the
/// reader: it is the checksum later runs verify the local file against, and computing it here
/// spares a second read of a multi-gigabyte file.
///
/// On failure, the partial output file is removed so a retry can start from a clean slate.
fn extract_entity_from_reader<R: Read>(reader: R, entity: &str, out_path: &Path) -> Result<(R, String)> {
    let xz = xz2::read::XzDecoder::new(reader);
    let mut archive = tar::Archive::new(xz);
    let target_suffix = format!("mbdump/{}", entity);

    let mut found: Option<String> = None;

    for entry_result in archive.entries().context("Failed to read tar entries")? {
        let mut entry = entry_result.context("Failed to read tar entry")?;
        let is_target = {
            let path = entry.path().context("Failed to read entry path")?;
            path.ends_with(&target_suffix)
        };

        if !is_target {
            continue;
        }

        let out_file = std::fs::File::create(out_path) // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path
            .with_context(|| format!("Failed to create output file: {:?}", out_path))?;
        let mut encoder = new_mt_encoder(HashingWriter::new(out_file), xz_threads())?;

        // Stream with progress logging — xz decompression of large files can take 30+ minutes.
        let mut buf = [0u8; 256 * 1024]; // 256 KB buffer
        let mut total_read: u64 = 0;
        let extract_start = std::time::Instant::now();
        let mut last_progress_log = extract_start;

        let extract_result = (|| -> Result<String> {
            loop {
                let n = entry.read(&mut buf).with_context(|| format!("Failed to read {} from tarball", entity))?;
                if n == 0 {
                    break;
                }
                encoder.write_all(&buf[..n]).with_context(|| format!("Failed to write compressed {} to {:?}", entity, out_path))?;
                total_read += n as u64;

                let now = std::time::Instant::now();
                if now.duration_since(last_progress_log).as_secs() >= 10 {
                    let elapsed = extract_start.elapsed().as_secs_f64();
                    let speed = if elapsed > 0.0 { (total_read as f64 / 1_048_576.0) / elapsed } else { 0.0 };
                    info!("📦 {} — streaming+compressing: {:.1} MB processed ({:.1} MB/s)", entity, total_read as f64 / 1_048_576.0, speed);
                    last_progress_log = now;
                }
            }
            // Flush the XZ footer, then force the data to stable storage BEFORE the caller
            // renames this file into its final path. Without the fsync the rename can be
            // journaled while the data blocks are not, and a power loss leaves a truncated
            // `{entity}.jsonl.xz` at the final path — which `is_version_complete` trusts
            // forever, wedging extraction until an operator deletes the file by hand.
            let finished = encoder.finish().context("Failed to finalize XZ compression")?;
            let (file, written_sha256) = finished.finalize();
            file.sync_all().with_context(|| format!("Failed to fsync {:?}", out_path))?;
            Ok(written_sha256)
        })();

        let written_sha256 = match extract_result {
            Ok(sha256) => sha256,
            Err(e) => {
                let _ = std::fs::remove_file(out_path);
                return Err(e);
            }
        };

        let compressed_size = std::fs::metadata(out_path).map(|m| m.len()).unwrap_or(0);
        info!(
            "📋 Extracted+compressed {} ({:.1} MB uncompressed → {:.1} MB XZ)",
            entity,
            total_read as f64 / 1_048_576.0,
            compressed_size as f64 / 1_048_576.0,
        );
        found = Some(written_sha256);
        break;
    }

    let Some(written_sha256) = found else {
        let _ = std::fs::remove_file(out_path);
        return Err(anyhow::anyhow!("Entry '{}' not found in archive", target_suffix));
    };

    // Recover the underlying reader so the caller can continue consuming it (drain for hashing).
    Ok((archive.into_inner().into_inner(), written_sha256))
}

#[cfg(test)]
#[path = "tests/musicbrainz_downloader_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/downloader_reliability_contract_tests.rs"]
mod reliability_contract_tests;
