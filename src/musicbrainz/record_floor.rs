//! The record-count floor: the check that stops a version that lost records upstream from being
//! announced complete.
//!
//! A consumer answers `extraction_complete` by purging the rows the extraction did not refresh.
//! So a dump whose entity file is empty, or holds far fewer records than the last version did,
//! must not be announced: every row it is missing would be deleted downstream while every
//! light stays green. Two rules apply to each entity type:
//!
//! - **No empty type.** A type with 0 records never gets `file_complete`, and the version never
//!   gets `extraction_complete`.
//! - **No sudden drop.** A type whose count falls more than `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT`
//!   below the count the last completed version announced is refused the same way. That
//!   baseline is kept in [`CompletedCounts::FILE_NAME`] at the root of `MUSICBRAINZ_ROOT` and is
//!   rewritten each time a version is announced.
//!
//! The override is explicit and narrow: `MUSICBRAINZ_ACCEPT_RECORD_COUNTS=<dump version>` accepts
//! the counts of that one version, so it cannot stay switched on for the next dump by accident.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tracing::debug;

use crate::config::ExtractorConfig;
use crate::state_marker::FileLimits;
use crate::types::DataType;

/// The record counts of the last version announced with `extraction_complete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedCounts {
    pub version: String,
    pub completed_at: DateTime<Utc>,
    /// Records announced per entity type, keyed by [`DataType::as_str`].
    pub record_counts: HashMap<String, u64>,
}

impl CompletedCounts {
    /// The baseline's file name, directly under `MUSICBRAINZ_ROOT`.
    pub const FILE_NAME: &'static str = ".mb_last_completed_counts.json";

    pub fn path(musicbrainz_root: &Path) -> PathBuf {
        musicbrainz_root.join(Self::FILE_NAME)
    }

    /// Load the baseline. `None` when no version has been announced since this check existed.
    /// A baseline that exists but cannot be read is an error, not `None`: treating it as absent
    /// would silently switch the drop check off.
    pub async fn load(musicbrainz_root: &Path) -> Result<Option<Self>> {
        let path = Self::path(musicbrainz_root);
        let json = match fs::read_to_string(&path).await {
            Ok(json) => json,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("Cannot read the last completed record counts at {}", path.display())),
        };
        serde_json::from_str(&json)
            .map(Some)
            .with_context(|| format!("The last completed record counts at {} are not valid; fix or delete the file", path.display()))
    }

    /// Write the baseline durably: a synced temporary sibling, renamed over the old one.
    pub async fn save(&self, musicbrainz_root: &Path) -> Result<()> {
        let path = Self::path(musicbrainz_root);
        let json = serde_json::to_string_pretty(self).context("Failed to serialize the last completed record counts")?;
        let tmp_path = path.with_extension("json.tmp");
        {
            let mut tmp = fs::File::create(&tmp_path).await.with_context(|| format!("Failed to create {}", tmp_path.display()))?;
            tmp.write_all(json.as_bytes()).await.with_context(|| format!("Failed to write {}", tmp_path.display()))?;
            tmp.sync_all().await.with_context(|| format!("Failed to fsync {}", tmp_path.display()))?;
        }
        fs::rename(&tmp_path, &path)
            .await
            .with_context(|| format!("Failed to rename {} to {}", tmp_path.display(), path.display()))?;
        if let Ok(dir) = fs::File::open(musicbrainz_root).await
            && let Err(e) = dir.sync_all().await
        {
            debug!("⚠️ Could not fsync {}: {:#}", musicbrainz_root.display(), e);
        }
        Ok(())
    }
}

/// What the floor says about one type's count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CountVerdict {
    /// Within the floor.
    Pass,
    /// Below the floor, but the operator accepted this version's counts. Carries the reason it
    /// would otherwise have been refused.
    Accepted(String),
    /// Below the floor: the type must not be announced complete. Carries the reason.
    Refused(String),
}

/// The floor one run's counts are held to.
#[derive(Debug, Clone)]
pub struct RecordFloor {
    version: String,
    baseline: Option<CompletedCounts>,
    max_drop_percent: u64,
    accepted: bool,
}

impl RecordFloor {
    pub fn new(config: &ExtractorConfig, version: &str, baseline: Option<CompletedCounts>) -> Self {
        Self {
            version: version.to_string(),
            baseline,
            max_drop_percent: config.max_record_drop_percent.min(100),
            accepted: config.accept_record_counts_for.as_deref() == Some(version),
        }
    }

    /// The limits a file of `data_type` is held to: `max_skipped_lines`
    /// (`MUSICBRAINZ_MAX_SKIPPED_LINES`) and this floor as it applies to that type. A refusal is
    /// remembered against them ([`crate::state_marker::StateMarker::remember_refusal`]).
    pub fn limits(&self, data_type: DataType, max_skipped_lines: u64) -> FileLimits {
        FileLimits {
            max_skipped_lines,
            max_record_drop_percent: self.max_drop_percent,
            baseline_version: self.baseline.as_ref().map(|b| b.version.clone()),
            baseline_count: self.baseline.as_ref().and_then(|b| b.record_counts.get(data_type.as_str()).copied()),
            record_counts_accepted: self.accepted,
        }
    }

    /// Hold `count` records of `data_type` to the floor. `subject` names what is being checked
    /// (a file, or the type) in the reason.
    pub fn check(&self, subject: &str, data_type: DataType, count: u64) -> CountVerdict {
        let Some(reason) = self.violation(subject, data_type, count) else {
            return CountVerdict::Pass;
        };
        if self.accepted {
            CountVerdict::Accepted(format!("{reason}; accepted by MUSICBRAINZ_ACCEPT_RECORD_COUNTS={}", self.version))
        } else {
            CountVerdict::Refused(format!("{reason}; set MUSICBRAINZ_ACCEPT_RECORD_COUNTS={} to accept it", self.version))
        }
    }

    fn violation(&self, subject: &str, data_type: DataType, count: u64) -> Option<String> {
        if count == 0 {
            return Some(format!("{subject}: 0 {data_type} records; an empty entity type is never announced complete"));
        }
        let baseline = self.baseline.as_ref()?;
        let last = *baseline.record_counts.get(data_type.as_str())?;
        // count < last * (100 - max%) / 100, in integers so a large count cannot lose precision.
        let floor_exceeded = u128::from(count) * 100 < u128::from(last) * u128::from(100 - self.max_drop_percent);
        floor_exceeded.then(|| {
            let drop_percent = (last - count) as f64 * 100.0 / last as f64;
            format!(
                "{subject}: {count} {data_type} records, {drop_percent:.1}% fewer than the {last} of the last completed version {}, \
                 more than MUSICBRAINZ_MAX_RECORD_DROP_PERCENT={}",
                baseline.version, self.max_drop_percent
            )
        })
    }
}

#[cfg(test)]
#[path = "tests/record_floor_tests.rs"]
mod tests;
