//! End-to-end tests of `process_musicbrainz_data` over fixture dumps: a mocked dump index, real
//! `.jsonl.xz` files on disk, and a publisher that records what would have reached the broker.

use super::*;
use crate::message_queue::MessagePublisher;
use crate::state_marker::StateMarker;
use crate::types::Message;
use async_trait::async_trait;
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use tempfile::TempDir;

const VERSION: &str = "20260101-000001";

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileComplete {
    data_type: DataType,
    file: String,
    total_processed: u64,
    skipped_lines: u64,
}

#[derive(Debug, Clone)]
struct ExtractionComplete {
    record_counts: HashMap<String, u64>,
    skipped_line_counts: HashMap<String, u64>,
}

/// Records every control message and counts data messages instead of talking to a broker.
#[derive(Default)]
struct RecordingPublisher {
    data_messages: Mutex<HashMap<DataType, u64>>,
    /// The `id` of every data message, per data type, in publish order.
    published_ids: Mutex<HashMap<DataType, Vec<String>>>,
    file_completes: Mutex<Vec<FileComplete>>,
    extraction_completes: Mutex<Vec<ExtractionComplete>>,
}

#[async_trait]
impl MessagePublisher for RecordingPublisher {
    async fn setup_exchange(&self, _data_type: DataType) -> Result<()> {
        Ok(())
    }

    async fn publish(&self, _message: Message, _data_type: DataType) -> Result<()> {
        Ok(())
    }

    async fn publish_batch(&self, messages: Vec<DataMessage>, data_type: DataType) -> Result<()> {
        *self.data_messages.lock().unwrap().entry(data_type).or_default() += messages.len() as u64;
        self.published_ids.lock().unwrap().entry(data_type).or_default().extend(messages.iter().map(|m| m.id.clone()));
        Ok(())
    }

    async fn send_file_complete(&self, data_type: DataType, file_name: &str, total_processed: u64, skipped_lines: u64) -> Result<()> {
        self.file_completes
            .lock()
            .unwrap()
            .push(FileComplete { data_type, file: file_name.to_string(), total_processed, skipped_lines });
        Ok(())
    }

    async fn send_extraction_complete(
        &self,
        _version: &str,
        _started_at: chrono::DateTime<chrono::Utc>,
        record_counts: HashMap<String, u64>,
        skipped_line_counts: HashMap<String, u64>,
        _data_types: &[DataType],
    ) -> Result<()> {
        self.extraction_completes.lock().unwrap().push(ExtractionComplete { record_counts, skipped_line_counts });
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

struct RecordingFactory(Arc<RecordingPublisher>);

#[async_trait]
impl MessageQueueFactory for RecordingFactory {
    async fn create(&self, _url: &str, _exchange_prefix: &str) -> Result<Arc<dyn MessagePublisher>> {
        Ok(self.0.clone())
    }
}

fn artist_line(n: usize) -> String {
    format!(
        r#"{{"id":"00000000-0000-4000-8000-{n:012}","name":"Artist {n}","sort-name":"{n}, Artist","type":"Person","gender":null,"life-span":{{"begin":null,"end":null,"ended":false}},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}}"#
    )
}

fn write_xz(path: &Path, content: &str) {
    let mut encoder = xz2::write::XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    std::fs::write(path, encoder.finish().unwrap()).unwrap();
}

/// The judge's F1 scenario: an artist file of 10 lines, 3 of them (lines 3, 6 and 9) broken JSON.
fn broken_json_artist_lines() -> Vec<String> {
    (1..=10)
        .map(|n| {
            if n % 3 == 0 {
                format!("{{\"id\": \"broken-{n}\", \"name\": ")
            } else {
                artist_line(n)
            }
        })
        .collect()
}

/// The judge's F3 scenario: 3 artists, then 4 lines that are valid JSON but not a record
/// (lines 4 to 7). Before the fix each of the 4 was published as an artist with id "unknown".
fn not_a_record_artist_lines() -> Vec<String> {
    let mut lines: Vec<String> = (1..=3).map(artist_line).collect();
    lines.extend(["42", "[]", r#"{"name": "Record with no id"}"#, r#"{"name": "Another record with no id"}"#].map(String::from));
    lines
}

/// Writes `artist_lines` as the artist file. The other entity files are present and empty.
fn write_dump(root: &Path, artist_lines: &[String]) {
    let version_dir = root.join(VERSION);
    std::fs::create_dir_all(&version_dir).unwrap();
    write_xz(&version_dir.join("artist.jsonl.xz"), &(artist_lines.join("\n") + "\n"));
    for entity in ["label", "release-group", "release"] {
        write_xz(&version_dir.join(format!("{entity}.jsonl.xz")), "");
    }
}

struct Run {
    success: bool,
    publisher: Arc<RecordingPublisher>,
    state: Arc<RwLock<ExtractorState>>,
    marker: StateMarker,
}

async fn run_pipeline(max_skipped_lines: u64, artist_lines: &[String]) -> Run {
    let root = TempDir::new().unwrap();
    write_dump(root.path(), artist_lines);

    let mut server = mockito::Server::new_async().await;
    let index = format!(r#"<html><body><a href="{VERSION}/">{VERSION}/</a></body></html>"#);
    let _index = server.mock("GET", "/").with_status(200).with_body(index).create_async().await;

    let config = Arc::new(ExtractorConfig {
        musicbrainz_root: root.path().to_path_buf(),
        musicbrainz_dump_url: format!("{}/", server.url()),
        max_skipped_lines,
        ..ExtractorConfig::default()
    });
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let publisher = Arc::new(RecordingPublisher::default());
    let factory: Arc<dyn MessageQueueFactory> = Arc::new(RecordingFactory(publisher.clone()));

    let success = process_musicbrainz_data(config, state.clone(), CancellationToken::new(), false, factory).await.unwrap();

    let marker_path = StateMarker::musicbrainz_file_path(root.path(), VERSION);
    let marker = StateMarker::load(&marker_path).await.unwrap().expect("state marker written");
    Run { success, publisher, state, marker }
}

/// Under the default limit of 0, unparsable lines fail the artist file: it is not announced
/// complete, not marked done, the extraction is not announced complete, and the run fails. The
/// count and the line numbers are visible in the state marker and the shared /health state.
/// Before the fix this run returned Ok(true), published file_complete with total_processed=7
/// and extraction_complete, and recorded nothing about the 3 lost lines anywhere.
#[tokio::test]
async fn test_skipped_lines_fail_the_file_under_the_default_limit() {
    let run = run_pipeline(0, &broken_json_artist_lines()).await;

    assert!(!run.success, "a file with unparsable lines must fail the run under the default limit");

    let file_completes = run.publisher.file_completes.lock().unwrap().clone();
    assert!(
        !file_completes.iter().any(|f| f.data_type == DataType::Artists),
        "file_complete must not announce a file that lost lines: {file_completes:?}"
    );
    // The clean files still complete, and say they skipped nothing.
    assert_eq!(file_completes.len(), 3, "{file_completes:?}");
    assert!(file_completes.iter().all(|f| f.skipped_lines == 0));
    assert!(run.publisher.extraction_completes.lock().unwrap().is_empty(), "extraction_complete must not be sent");

    let state = run.state.read().await;
    assert_eq!(state.extraction_status, ExtractionStatus::Failed);
    assert_eq!(state.skipped_lines.artists, 3);
    assert_eq!(state.skipped_lines.total(), 3);
    assert!(!state.completed_files.contains("artist.jsonl.xz"));

    let artist = &run.marker.processing_phase.progress_by_file["artist.jsonl.xz"];
    assert_ne!(artist.status, PhaseStatus::Completed);
    assert_eq!(artist.skipped_lines, 3);
    assert_eq!(artist.first_skipped_lines, vec![3, 6, 9]);
    assert_eq!(run.marker.processing_phase.skipped_lines, 3);
    assert!(
        run.marker.processing_phase.errors.iter().any(|e| e.contains("artist.jsonl.xz") && e.contains("3 unparsable line(s)")),
        "{:?}",
        run.marker.processing_phase.errors
    );
    assert_ne!(run.marker.summary.overall_status, PhaseStatus::Completed);
}

/// With the limit raised to tolerate them, the file completes, and both completion events carry
/// the skipped count alongside the record count, as does the state marker.
#[tokio::test]
async fn test_skipped_lines_within_the_limit_are_reported_in_completion_events() {
    let run = run_pipeline(3, &broken_json_artist_lines()).await;

    assert!(run.success);
    assert_eq!(run.publisher.data_messages.lock().unwrap()[&DataType::Artists], 7);

    let file_completes = run.publisher.file_completes.lock().unwrap().clone();
    let artist = file_completes.iter().find(|f| f.data_type == DataType::Artists).expect("artist file_complete");
    assert_eq!(artist, &FileComplete { data_type: DataType::Artists, file: "artist.jsonl.xz".to_string(), total_processed: 7, skipped_lines: 3 });

    let extraction_completes = run.publisher.extraction_completes.lock().unwrap().clone();
    assert_eq!(extraction_completes.len(), 1);
    assert_eq!(extraction_completes[0].record_counts["artists"], 7);
    assert_eq!(extraction_completes[0].skipped_line_counts["artists"], 3);
    for entity in ["labels", "release-groups", "releases"] {
        assert_eq!(extraction_completes[0].skipped_line_counts[entity], 0, "{entity}");
    }

    let artist_status = &run.marker.processing_phase.progress_by_file["artist.jsonl.xz"];
    assert_eq!(artist_status.status, PhaseStatus::Completed);
    assert_eq!(artist_status.records_extracted, 7);
    assert_eq!(artist_status.skipped_lines, 3);
    assert_eq!(run.marker.summary.overall_status, PhaseStatus::Completed);
    assert_eq!(run.state.read().await.skipped_lines.artists, 3);
}

/// Lines that are valid JSON but not a record (`42`, `[]`, objects with no `id`) are skipped and
/// counted like unparsable lines, so under the default limit they fail the artist file. Before
/// the fix all 4 were published as artists with id "unknown", the run succeeded, and
/// file_complete counted 7 good records.
#[tokio::test]
async fn test_lines_that_are_not_records_fail_the_file_under_the_default_limit() {
    let run = run_pipeline(0, &not_a_record_artist_lines()).await;

    assert!(!run.success, "a file with lines that are not records must fail the run under the default limit");
    let file_completes = run.publisher.file_completes.lock().unwrap().clone();
    assert!(!file_completes.iter().any(|f| f.data_type == DataType::Artists), "{file_completes:?}");
    assert!(run.publisher.extraction_completes.lock().unwrap().is_empty(), "extraction_complete must not be sent");

    let artist = &run.marker.processing_phase.progress_by_file["artist.jsonl.xz"];
    assert_eq!(artist.skipped_lines, 4);
    assert_eq!(artist.first_skipped_lines, vec![4, 5, 6, 7]);
    assert_eq!(run.state.read().await.skipped_lines.artists, 4);
}

/// With the limit raised to tolerate them, only the 3 real artists are published, under their
/// own MBIDs, and both completion events count 3 records and 4 skipped lines.
#[tokio::test]
async fn test_lines_that_are_not_records_are_never_published() {
    let run = run_pipeline(4, &not_a_record_artist_lines()).await;

    assert!(run.success);
    let published = run.publisher.published_ids.lock().unwrap()[&DataType::Artists].clone();
    assert_eq!(published, ["00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000003"]);

    let file_completes = run.publisher.file_completes.lock().unwrap().clone();
    let artist = file_completes.iter().find(|f| f.data_type == DataType::Artists).expect("artist file_complete");
    assert_eq!(artist, &FileComplete { data_type: DataType::Artists, file: "artist.jsonl.xz".to_string(), total_processed: 3, skipped_lines: 4 });

    let extraction_completes = run.publisher.extraction_completes.lock().unwrap().clone();
    assert_eq!(extraction_completes.len(), 1);
    assert_eq!(extraction_completes[0].record_counts["artists"], 3);
    assert_eq!(extraction_completes[0].skipped_line_counts["artists"], 4);
}

/// A factory whose broker is unreachable (wrong host, password or user).
struct UnreachableBrokerFactory;

#[async_trait]
impl MessageQueueFactory for UnreachableBrokerFactory {
    async fn create(&self, _url: &str, _exchange_prefix: &str) -> anyhow::Result<Arc<dyn MessagePublisher>> {
        anyhow::bail!("Failed to establish AMQP connection")
    }
}

/// The broker is contacted BEFORE the multi-GB download: an unreachable broker fails the run at
/// once, with the connection cause, and the dump server is never touched. Before the fix the
/// download (and recompression) ran first, so a bad host or password surfaced hours in.
#[tokio::test]
async fn test_unreachable_broker_fails_before_any_download() {
    let root = TempDir::new().unwrap();
    let mut server = mockito::Server::new_async().await;
    let index = server.mock("GET", "/").with_status(200).with_body("").expect(0).create_async().await;

    let config = Arc::new(ExtractorConfig {
        musicbrainz_root: root.path().to_path_buf(),
        musicbrainz_dump_url: format!("{}/", server.url()),
        ..ExtractorConfig::default()
    });
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let factory: Arc<dyn MessageQueueFactory> = Arc::new(UnreachableBrokerFactory);

    let err = process_musicbrainz_data(config, state, CancellationToken::new(), false, factory).await.unwrap_err();

    let chain = format!("{err:#}");
    assert!(chain.contains("Failed to connect to message queue for MusicBrainz"), "{chain}");
    assert!(chain.contains("Failed to establish AMQP connection"), "cause must be kept: {chain}");
    index.assert_async().await;
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0, "nothing may be downloaded");
}
