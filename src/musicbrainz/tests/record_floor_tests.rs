//! Record-floor unit tests. The pipeline-level behaviour (what is and is not announced) is
//! covered by the harness in `pipeline_tests.rs`.

use super::*;
use tempfile::TempDir;

const VERSION: &str = "20260201-000001";

fn baseline(artists: u64) -> CompletedCounts {
    CompletedCounts {
        version: "20260101-000001".to_string(),
        completed_at: Utc::now(),
        record_counts: HashMap::from([("artists".to_string(), artists)]),
    }
}

fn floor(max_drop_percent: u64, accept: Option<&str>, baseline: Option<CompletedCounts>) -> RecordFloor {
    let config = ExtractorConfig {
        max_record_drop_percent: max_drop_percent,
        accept_record_counts_for: accept.map(str::to_string),
        ..ExtractorConfig::default()
    };
    RecordFloor::new(&config, VERSION, baseline)
}

fn refused(verdict: CountVerdict) -> String {
    match verdict {
        CountVerdict::Refused(reason) => reason,
        other => panic!("expected Refused, got {other:?}"),
    }
}

#[test]
fn test_zero_records_are_refused_with_or_without_a_baseline() {
    for baseline in [None, Some(baseline(100))] {
        let reason = refused(floor(10, None, baseline).check("artist.jsonl.xz", DataType::Artists, 0));
        assert!(reason.contains("artist.jsonl.xz: 0 artists records"), "{reason}");
        assert!(reason.contains(&format!("MUSICBRAINZ_ACCEPT_RECORD_COUNTS={VERSION}")), "the override must be named: {reason}");
    }
}

#[test]
fn test_without_a_baseline_any_nonzero_count_passes() {
    assert_eq!(floor(10, None, None).check("artists", DataType::Artists, 1), CountVerdict::Pass);
}

#[test]
fn test_a_drop_within_the_limit_passes_and_one_past_it_is_refused() {
    let floor = floor(10, None, Some(baseline(1000)));
    assert_eq!(floor.check("artists", DataType::Artists, 1000), CountVerdict::Pass);
    assert_eq!(floor.check("artists", DataType::Artists, 5000), CountVerdict::Pass, "growth always passes");
    assert_eq!(floor.check("artists", DataType::Artists, 900), CountVerdict::Pass, "exactly the limit passes");

    let reason = refused(floor.check("artists", DataType::Artists, 899));
    assert!(reason.contains("899 artists records, 10.1% fewer than the 1000 of the last completed version 20260101-000001"), "{reason}");
    assert!(reason.contains("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT=10"), "{reason}");
}

#[test]
fn test_a_type_missing_from_the_baseline_has_only_the_zero_floor() {
    assert_eq!(floor(10, None, Some(baseline(1000))).check("labels", DataType::Labels, 1), CountVerdict::Pass);
}

#[test]
fn test_the_limit_is_capped_at_100_percent() {
    let floor = floor(250, None, Some(baseline(1000)));
    assert_eq!(floor.check("artists", DataType::Artists, 1), CountVerdict::Pass);
    assert!(matches!(floor.check("artists", DataType::Artists, 0), CountVerdict::Refused(_)), "0 records is still refused");
}

#[test]
fn test_the_override_accepts_only_the_version_it_names() {
    let accepted = floor(10, Some(VERSION), Some(baseline(1000)));
    for count in [0, 10] {
        match accepted.check("artists", DataType::Artists, count) {
            CountVerdict::Accepted(reason) => {
                assert!(reason.contains(&format!("accepted by MUSICBRAINZ_ACCEPT_RECORD_COUNTS={VERSION}")), "{reason}")
            }
            other => panic!("expected Accepted, got {other:?}"),
        }
    }
    assert_eq!(accepted.check("artists", DataType::Artists, 1000), CountVerdict::Pass, "a count within the floor is not 'accepted'");

    let other_version = floor(10, Some("20260101-000001"), Some(baseline(1000)));
    refused(other_version.check("artists", DataType::Artists, 10));
}

#[tokio::test]
async fn test_completed_counts_round_trip_and_are_absent_until_saved() {
    let root = TempDir::new().unwrap();
    assert_eq!(CompletedCounts::load(root.path()).await.unwrap(), None);

    let counts = baseline(42);
    counts.save(root.path()).await.unwrap();
    assert_eq!(CompletedCounts::load(root.path()).await.unwrap(), Some(counts));
    assert!(root.path().join(CompletedCounts::FILE_NAME).exists());
    assert!(!root.path().join(".mb_last_completed_counts.json.tmp").exists(), "no temporary file is left behind");
}

#[tokio::test]
async fn test_unreadable_completed_counts_are_an_error_not_absent() {
    let root = TempDir::new().unwrap();
    std::fs::write(CompletedCounts::path(root.path()), "{ not json").unwrap();
    let err = CompletedCounts::load(root.path()).await.unwrap_err();
    assert!(format!("{err:#}").contains("fix or delete the file"), "{err:#}");
}

/// The limits a refusal is remembered against name every input of the verdict for that type.
#[test]
fn test_limits_name_every_input_of_the_verdict() {
    let limits = floor(150, Some(VERSION), Some(baseline(100))).limits(DataType::Artists, 3);
    assert_eq!(
        limits,
        FileLimits {
            max_skipped_lines: 3,
            max_record_drop_percent: 100,
            baseline_version: Some("20260101-000001".to_string()),
            baseline_count: Some(100),
            record_counts_accepted: true,
        }
    );
    let labels = floor(10, Some("another-version"), Some(baseline(100))).limits(DataType::Labels, 0);
    assert_eq!((labels.baseline_count, labels.record_counts_accepted), (None, false), "the baseline has no labels count");
    assert_eq!(floor(10, None, None).limits(DataType::Artists, 0).baseline_version, None);
}
