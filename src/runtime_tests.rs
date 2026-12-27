use super::*;

#[tokio::test]
async fn test_state_marker_file_tracking() {
    use crate::state_marker::{PhaseStatus, StateMarker};
    use tempfile::TempDir;

    let _temp_dir = TempDir::new().unwrap();
    let mut marker = StateMarker::new("20230101".to_string());

    // Test file start tracking
    marker.start_file_processing("artist.jsonl.xz");
    assert_eq!(marker.processing_phase.current_file, Some("artist.jsonl.xz".to_string()));

    // Test file completion
    marker.complete_file_processing("artist.jsonl.xz", 1000);
    let file_progress = marker.processing_phase.progress_by_file.get("artist.jsonl.xz");
    assert!(file_progress.is_some());
    let progress = file_progress.unwrap();
    assert_eq!(progress.status, PhaseStatus::Completed);
    assert_eq!(progress.records_extracted, 1000);
}

#[tokio::test]
async fn test_state_marker_periodic_updates() {
    use crate::state_marker::StateMarker;

    let mut marker = StateMarker::new("20230101".to_string());
    marker.start_file_processing("artist.jsonl.xz");

    // Simulate periodic record updates (records, messages, batches)
    for i in 1..=3 {
        marker.update_file_progress("artist.jsonl.xz", i * 1000, i * 1000, i * 10);
    }

    let file_progress = marker.processing_phase.progress_by_file.get("artist.jsonl.xz");
    assert!(file_progress.is_some());
    assert_eq!(file_progress.unwrap().records_extracted, 3000);
}

#[tokio::test]
async fn test_state_marker_save_load() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_20230101.json");

    // Create and save marker
    let mut marker = StateMarker::new("20230101".to_string());
    marker.start_file_processing("artist.jsonl.xz");
    marker.complete_file_processing("artist.jsonl.xz", 1500);
    marker.save(&marker_path).await.expect("Failed to save marker");

    // Load marker
    let loaded = StateMarker::load(&marker_path).await.expect("Failed to load marker");
    assert!(loaded.is_some());
    let loaded = loaded.unwrap();
    assert_eq!(loaded.current_version, "20230101");
    let file_progress = loaded.processing_phase.progress_by_file.get("artist.jsonl.xz");
    assert!(file_progress.is_some());
    assert_eq!(file_progress.unwrap().records_extracted, 1500);
}

#[test]
fn test_extractor_state_default() {
    let state = ExtractorState::default();

    assert_eq!(state.extraction_progress.total(), 0);
    assert!(state.last_extraction_time.is_empty());
    assert!(state.completed_files.is_empty());
    assert!(state.active_connections.is_empty());
    assert_eq!(state.error_count, 0);
}

#[tokio::test]
async fn test_message_batcher_basic() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(10);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_20230101.json");
    let state_marker = Arc::new(tokio::sync::Mutex::new(StateMarker::new("20230101".to_string())));

    for i in 0..5 {
        let message = DataMessage {
            sha256: format!("sha{}", i),
            data: serde_json::json!({ "test": format!("test{}", i) }),
            id: i.to_string(),
            dump_version: "20260101".to_string(),
        };
        parse_sender.send(message).await.unwrap();
    }
    drop(parse_sender);

    let batcher_config = BatcherConfig {
        batch_size: 3,
        data_type: DataType::Artists,
        state: state.clone(),
        state_marker,
        marker_path,
        file_name: "test_file.xml.gz".to_string(),
        state_save_interval: 5000,
        shutdown: CancellationToken::new(),
    };
    let batcher = message_batcher(parse_receiver, batch_sender, batcher_config);

    tokio::spawn(batcher);

    let mut total_messages = 0;
    while let Some(batch) = batch_receiver.recv().await {
        total_messages += batch.len();
    }

    assert_eq!(total_messages, 5);

    // Verify state was updated
    let s = state.read().await;
    assert_eq!(s.extraction_progress.artists, 5);
}

#[tokio::test]
async fn test_message_batcher_respects_batch_size() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(100);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(10);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_20230101.json");
    let state_marker = Arc::new(tokio::sync::Mutex::new(StateMarker::new("20230101".to_string())));

    // Send exactly batch_size messages
    let batch_size = 10;
    for i in 0..batch_size {
        let message = DataMessage {
            sha256: format!("sha{}", i),
            data: serde_json::json!({ "test": format!("test{}", i) }),
            id: i.to_string(),
            dump_version: "20260101".to_string(),
        };
        parse_sender.send(message).await.unwrap();
    }
    drop(parse_sender);

    let batcher_config = BatcherConfig {
        batch_size,
        data_type: DataType::Labels,
        state: state.clone(),
        state_marker,
        marker_path,
        file_name: "test_file.xml.gz".to_string(),
        state_save_interval: 5000,
        shutdown: CancellationToken::new(),
    };
    let batcher = message_batcher(parse_receiver, batch_sender, batcher_config);
    tokio::spawn(batcher);

    // Get first batch
    if let Some(batch) = batch_receiver.recv().await {
        assert_eq!(batch.len(), batch_size);
    }
}

#[tokio::test]
async fn test_message_batcher_timeout_flush() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(10);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_20230101.json");
    let state_marker = Arc::new(tokio::sync::Mutex::new(StateMarker::new("20230101".to_string())));

    // Send fewer messages than batch size
    for i in 0..3 {
        let message = DataMessage {
            sha256: format!("sha{}", i),
            data: serde_json::json!({ "test": format!("test{}", i) }),
            id: i.to_string(),
            dump_version: "20260101".to_string(),
        };
        parse_sender.send(message).await.unwrap();
    }

    // Run batcher with large batch size
    let batcher_config = BatcherConfig {
        batch_size: 100,
        data_type: DataType::Artists,
        state: state.clone(),
        state_marker,
        marker_path,
        file_name: "test_file.xml.gz".to_string(),
        state_save_interval: 5000,
        shutdown: CancellationToken::new(),
    };
    let batcher = message_batcher(parse_receiver, batch_sender, batcher_config);
    let batcher_handle = tokio::spawn(batcher);

    // Wait a bit for timeout flush
    tokio::time::sleep(Duration::from_millis(1200)).await;

    drop(parse_sender);

    // Should eventually flush despite not reaching batch size
    let batch = tokio::time::timeout(Duration::from_secs(5), batch_receiver.recv())
        .await
        .expect("Timeout waiting for batch")
        .expect("Channel closed without receiving batch");

    assert_eq!(batch.len(), 3);

    batcher_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_extractor_state_tracks_progress() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    {
        let mut s = state.write().await;
        s.extraction_progress.increment(DataType::Artists);
        s.extraction_progress.increment(DataType::Artists);
        s.extraction_progress.increment(DataType::Labels);
    }

    let s = state.read().await;
    assert_eq!(s.extraction_progress.artists, 2);
    assert_eq!(s.extraction_progress.labels, 1);
    assert_eq!(s.extraction_progress.total(), 3);
}

#[tokio::test]
async fn test_extractor_state_tracks_completed_files() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    {
        let mut s = state.write().await;
        s.completed_files.insert("file1.xml".to_string());
        s.completed_files.insert("file2.xml".to_string());
    }

    let s = state.read().await;
    assert_eq!(s.completed_files.len(), 2);
    assert!(s.completed_files.contains("file1.xml"));
}

#[tokio::test]
async fn test_extractor_state_tracks_active_connections() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    {
        let mut s = state.write().await;
        s.active_connections.insert(DataType::Artists, "processing_artists.xml".to_string());
        s.active_connections.insert(DataType::Labels, "processing_labels.xml".to_string());
    }

    let s = state.read().await;
    assert_eq!(s.active_connections.len(), 2);
    assert_eq!(s.active_connections.get(&DataType::Artists), Some(&"processing_artists.xml".to_string()));
}

#[tokio::test]
async fn test_extractor_state_tracks_errors() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    {
        let mut s = state.write().await;
        s.error_count += 1;
        s.error_count += 1;
    }

    let s = state.read().await;
    assert_eq!(s.error_count, 2);
}

#[tokio::test]
async fn test_extractor_state_last_extraction_time() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    {
        let mut s = state.write().await;
        s.last_extraction_time.insert(DataType::Artists, Instant::now());
        s.last_extraction_time.insert(DataType::Labels, Instant::now());
    }

    let s = state.read().await;
    assert!(s.last_extraction_time.contains_key(&DataType::Artists));
    assert!(s.last_extraction_time.contains_key(&DataType::Labels));
}

#[tokio::test(start_paused = true)]
async fn test_progress_reporter_immediate_shutdown() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_clone = shutdown.clone();

    let handle = tokio::spawn(async move {
        progress_reporter(state, shutdown_clone).await;
    });

    // Yield to allow the spawned task to enter the select!
    tokio::task::yield_now().await;

    // Signal shutdown before any timer fires
    shutdown.notify_waiters();
    tokio::task::yield_now().await;

    assert!(handle.is_finished());
    handle.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn test_progress_reporter_logs_on_timer_fire() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_progress.increment(DataType::Artists);
        s.extraction_progress.increment(DataType::Labels);
        s.completed_files.insert("artist.jsonl.xz".to_string());
        s.active_connections.insert(DataType::Labels, "label.jsonl.xz".to_string());
    }

    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_clone = shutdown.clone();
    let state_clone = state.clone();

    let handle = tokio::spawn(async move {
        progress_reporter(state_clone, shutdown_clone).await;
    });

    tokio::task::yield_now().await;

    // Advance past first 10-second report interval
    tokio::time::advance(Duration::from_secs(11)).await;
    // Allow the reporter to run through the logging code
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // Reporter should still be running (waiting for next interval)
    assert!(!handle.is_finished());

    shutdown.notify_waiters();
    tokio::task::yield_now().await;

    assert!(handle.is_finished());
    handle.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn test_progress_reporter_interval_increases_after_three_reports() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_clone = shutdown.clone();
    let state_clone = state.clone();

    let handle = tokio::spawn(async move {
        progress_reporter(state_clone, shutdown_clone).await;
    });

    tokio::task::yield_now().await;

    // Fire first 3 short intervals (10s each)
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
    }

    // Now on the 4th iteration the interval is 30s; 11s is not enough to fire
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;

    // Should still be running (30s interval, only 11s elapsed)
    assert!(!handle.is_finished());

    shutdown.notify_waiters();
    tokio::task::yield_now().await;
    handle.await.unwrap();
}

#[tokio::test]
async fn test_message_batcher_triggers_state_save() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(100);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(100);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_test.json");
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_file_processing("test_file.xml.gz");
    let state_marker = Arc::new(tokio::sync::Mutex::new(marker));

    // state_save_interval = 5, send exactly 5 messages to trigger a save
    let save_interval = 5usize;
    for i in 0..save_interval {
        let message =
            DataMessage { id: i.to_string(), sha256: format!("hash{i}"), data: serde_json::json!({}), dump_version: "20260101".to_string() };
        parse_sender.send(message).await.unwrap();
    }
    drop(parse_sender);

    let batcher_config = BatcherConfig {
        batch_size: 100,
        data_type: DataType::Artists,
        state: state.clone(),
        state_marker: state_marker.clone(),
        marker_path: marker_path.clone(),
        file_name: "test_file.xml.gz".to_string(),
        state_save_interval: save_interval,
        shutdown: CancellationToken::new(),
    };

    tokio::spawn(async move {
        message_batcher(parse_receiver, batch_sender, batcher_config).await.ok();
    });

    let mut total = 0;
    while let Some(batch) = batch_receiver.recv().await {
        total += batch.len();
    }
    assert_eq!(total, save_interval);

    // State marker file should have been created by the periodic save
    assert!(marker_path.exists(), "State marker file should be written on periodic save");
}

#[tokio::test(start_paused = true)]
async fn test_progress_reporter_stall_detection() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    // Set up state: Artists has a last_extraction_time but is NOT in completed_files
    {
        let mut s = state.write().await;
        s.last_extraction_time.insert(DataType::Artists, Instant::now());
        s.extraction_progress.increment(DataType::Artists);
    }

    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_clone = shutdown.clone();
    let state_clone = state.clone();

    let handle = tokio::spawn(async move {
        progress_reporter(state_clone, shutdown_clone).await;
    });

    tokio::task::yield_now().await;

    // Advance past the first 10s reporting interval
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // At this point, elapsed time for Artists is ~11s which is < 120s, no stall yet.
    // Advance well past 120s total to trigger stall detection
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // The reporter should have detected the stall (elapsed > 120s, file not completed).
    // We can't easily capture log output, but the code path is exercised.
    // Reporter should still be running.
    assert!(!handle.is_finished());

    shutdown.notify_waiters();
    tokio::task::yield_now().await;

    assert!(handle.is_finished());
    handle.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn test_progress_reporter_with_completed_files_and_active_connections() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    // Set up state with extraction progress, completed files, and active connections
    {
        let mut s = state.write().await;
        s.extraction_progress.artists = 1000;
        s.extraction_progress.labels = 500;
        s.extraction_progress.releases = 300;
        s.completed_files.insert("artist.jsonl.xz".to_string());
        s.active_connections.insert(DataType::Labels, "label.jsonl.xz".to_string());
    }

    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_clone = shutdown.clone();
    let state_clone = state.clone();

    let handle = tokio::spawn(async move {
        progress_reporter(state_clone, shutdown_clone).await;
    });

    tokio::task::yield_now().await;

    // Advance past the first 10s reporting interval to fire the timer
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // Reporter should still be running
    assert!(!handle.is_finished());

    // Shutdown
    shutdown.notify_waiters();
    tokio::task::yield_now().await;

    assert!(handle.is_finished());
    handle.await.unwrap();
}

#[tokio::test]
async fn test_message_batcher_multiple_batch_sizes() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(100);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(100);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_test.json");
    let state_marker = Arc::new(tokio::sync::Mutex::new(StateMarker::new("20260101".to_string())));

    // Send 25 messages with batch_size=10 => expect 3 batches (10, 10, 5)
    for i in 0..25 {
        let message = DataMessage {
            id: i.to_string(),
            sha256: format!("sha{}", i),
            data: serde_json::json!({ "test": format!("test{}", i) }),
            dump_version: "20260101".to_string(),
        };
        parse_sender.send(message).await.unwrap();
    }
    drop(parse_sender);

    let batcher_config = BatcherConfig {
        batch_size: 10,
        data_type: DataType::Releases,
        state: state.clone(),
        state_marker,
        marker_path,
        file_name: "test_file.xml.gz".to_string(),
        state_save_interval: 50000,
        shutdown: CancellationToken::new(),
    };

    tokio::spawn(async move {
        message_batcher(parse_receiver, batch_sender, batcher_config).await.ok();
    });

    // Collect all batches
    let mut batches = Vec::new();
    while let Some(batch) = batch_receiver.recv().await {
        batches.push(batch.len());
    }

    assert_eq!(batches.len(), 3, "Expected 3 batches, got {}: {:?}", batches.len(), batches);
    assert_eq!(batches[0], 10);
    assert_eq!(batches[1], 10);
    assert_eq!(batches[2], 5);
}

#[tokio::test]
async fn test_message_batcher_empty_input() {
    use crate::state_marker::StateMarker;
    use tempfile::TempDir;

    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(10);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(10);
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    let temp_dir = TempDir::new().unwrap();
    let marker_path = temp_dir.path().join(".extraction_status_test.json");
    let state_marker = Arc::new(tokio::sync::Mutex::new(StateMarker::new("20260101".to_string())));

    // Drop sender immediately - zero messages
    drop(parse_sender);

    let batcher_config = BatcherConfig {
        batch_size: 10,
        data_type: DataType::Artists,
        state: state.clone(),
        state_marker,
        marker_path,
        file_name: "test_file.xml.gz".to_string(),
        state_save_interval: 5000,
        shutdown: CancellationToken::new(),
    };

    let handle = tokio::spawn(async move { message_batcher(parse_receiver, batch_sender, batcher_config).await });

    // Should receive no batches
    let result = batch_receiver.recv().await;
    assert!(result.is_none(), "Should receive no batches for empty input");

    // Batcher should exit cleanly
    let batcher_result = handle.await.unwrap();
    assert!(batcher_result.is_ok(), "Batcher should exit cleanly with no input");
}

// ── message_validator tests ─────────────────────────────────────────

// ── failed-check status reset tests ────────────────────────

/// Regression: after a periodic/triggered extraction returns `Err`, the loop must
/// reset a stuck `Running` status to `Failed`. Without this the status set up-front in
/// `process_musicbrainz_data` survives an early-`?` error for the whole multi-day periodic sleep,
/// wedging `/trigger` recovery and misreporting `/health`.
#[tokio::test]
async fn test_reset_status_after_failed_check_clears_running() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));

    // Simulate the stuck state: process_musicbrainz_data set Running, then an early `?` propagated.
    state.write().await.extraction_status = ExtractionStatus::Running;

    reset_status_after_failed_check(&state).await;

    assert_eq!(state.read().await.extraction_status, ExtractionStatus::Failed, "a failed check must not leave the status stuck at Running");
}

/// The reset lands on `Failed` (not `Running`, not `Completed`) so downstream consumers treat it
/// as a terminal, recoverable state: health.rs stops returning 409 `already_running`, and
/// `/health` no longer misreports a stuck extraction as still `Running`.
#[tokio::test]
async fn test_reset_status_after_failed_check_is_not_running() {
    for start in [ExtractionStatus::Running, ExtractionStatus::Completed, ExtractionStatus::Waiting] {
        let state = Arc::new(RwLock::new(ExtractorState::default()));
        state.write().await.extraction_status = start;
        reset_status_after_failed_check(&state).await;
        let got = state.read().await.extraction_status;
        assert_eq!(got, ExtractionStatus::Failed);
        assert_ne!(got, ExtractionStatus::Running);
    }
}

/// A triggered run whose downloader cannot be constructed is LOST —
/// `wait_for_trigger` has already consumed the trigger flag — so the loop must record the
/// failure rather than `continue` with the status untouched. Left at `Waiting`, the
/// extractor is indistinguishable from "parked, finished, back on schedule", and the API's
/// extraction tracker records the phantom run as a success (stamped with the PREVIOUS
/// run's record counts, since extraction_progress is only reset inside process_*_data).
#[tokio::test]
async fn test_lost_trigger_leaves_a_terminal_failed_status_not_waiting() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    state.write().await.extraction_status = ExtractionStatus::Waiting;

    // What the trigger arm now does when Downloader::new returns Err.
    reset_status_after_failed_check(&state).await;

    let got = state.read().await.extraction_status;
    assert_eq!(got, ExtractionStatus::Failed);
    assert_ne!(got, ExtractionStatus::Waiting, "a parked status is read as success by the API tracker");
}

// ── initial-run outcome tests ──────────────────────────────

/// Regression: a between-files shutdown makes `process_musicbrainz_data` return
/// `Ok(false)`, indistinguishable from a real failure. The initial-run path used to promote that
/// to `Err`, sending main into the 600s failure cooldown + `exit(1)` on a clean operator shutdown.
/// `initial_run_outcome` must return `Ok(())` whenever a shutdown was requested, regardless of the
/// success flag — and only return `Err` for a genuine (non-shutdown) failure.
#[test]
fn test_initial_run_outcome_shutdown_is_not_failure() {
    // Genuine failure, no shutdown → Err (main applies cooldown as intended).
    assert!(initial_run_outcome(false, false, "MusicBrainz").is_err());

    // Shutdown with success == false (the between-files shutdown case) → Ok, NOT a failure.
    assert!(initial_run_outcome(false, true, "MusicBrainz").is_ok());

    // Shutdown with success == true → Ok.
    assert!(initial_run_outcome(true, true, "MusicBrainz").is_ok());

    // Clean success → Ok.
    assert!(initial_run_outcome(true, false, "MusicBrainz").is_ok());
}

// ── wait_for_trigger tests ──────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn test_wait_for_trigger_returns_when_triggered() {
    let trigger = Arc::new(tokio::sync::Mutex::new(None::<bool>));
    let trigger_clone = trigger.clone();

    let handle = tokio::spawn(async move { wait_for_trigger(&trigger_clone).await });

    // Advance past a few polling intervals — should NOT return yet
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(!handle.is_finished(), "should still be waiting");

    // Set the trigger with force_reprocess = true
    {
        let mut t = trigger.lock().await;
        *t = Some(true);
    }

    // Advance past one polling interval (500ms) and yield
    tokio::time::advance(Duration::from_millis(600)).await;
    tokio::task::yield_now().await;

    // Should have returned with the force_reprocess value
    let result = handle.await.unwrap();
    assert!(result, "should return true (force_reprocess)");
}

#[tokio::test(start_paused = true)]
async fn test_wait_for_trigger_clears_flag() {
    let trigger = Arc::new(tokio::sync::Mutex::new(Some(false)));

    let result = wait_for_trigger(&trigger).await;

    // Should return false (the force_reprocess value)
    assert!(!result, "should return false (force_reprocess)");

    // Mutex should be None after taking
    assert_eq!(*trigger.lock().await, None);
}

#[tokio::test(start_paused = true)]
async fn test_wait_for_trigger_only_fires_once() {
    let trigger = Arc::new(tokio::sync::Mutex::new(Some(false)));

    // First call should return immediately (trigger is already set)
    let result = wait_for_trigger(&trigger).await;
    assert!(!result, "first call should return false");
    assert_eq!(*trigger.lock().await, None);

    // Second call should block — spawn it and verify it doesn't complete
    let trigger_clone = trigger.clone();
    let handle = tokio::spawn(async move { wait_for_trigger(&trigger_clone).await });

    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(!handle.is_finished(), "second wait should block until re-triggered");

    // Re-trigger with force_reprocess = true
    {
        let mut t = trigger.lock().await;
        *t = Some(true);
    }
    tokio::time::advance(Duration::from_millis(600)).await;
    tokio::task::yield_now().await;
    let result = handle.await.unwrap();
    assert!(result, "second call should return true");
}

// ── extraction_status field in ExtractorState ────────────────────────

// The transitions themselves (Running during a run, Completed or Failed at its end, Waiting
// while the loop parks, Failed kept through the wait) are asserted on the real pipeline in
// src/musicbrainz/tests/pipeline_tests.rs.

#[test]
fn test_extractor_state_default_extraction_status() {
    let state = ExtractorState::default();
    assert_eq!(state.extraction_status, ExtractionStatus::Idle);
}

#[test]
fn test_extraction_status_as_str_all_variants() {
    assert_eq!(ExtractionStatus::Idle.as_str(), "idle");
    assert_eq!(ExtractionStatus::Running.as_str(), "running");
    assert_eq!(ExtractionStatus::Completed.as_str(), "completed");
    assert_eq!(ExtractionStatus::Waiting.as_str(), "waiting");
    assert_eq!(ExtractionStatus::Failed.as_str(), "failed");
}

/// Every recorded error is counted; only the newest `MAX_PHASE_ERRORS` messages are kept.
#[test]
fn test_record_error_counts_every_error_and_keeps_the_newest_messages() {
    let mut state = ExtractorState::default();
    for n in 0..MAX_PHASE_ERRORS + 3 {
        state.record_error(format!("error {n}"));
    }

    assert_eq!(state.error_count, (MAX_PHASE_ERRORS + 3) as u64);
    assert_eq!(state.recent_errors.len(), MAX_PHASE_ERRORS);
    assert_eq!(state.recent_errors.front(), Some(&"error 3".to_string()));
    assert_eq!(state.recent_errors.back(), Some(&format!("error {}", MAX_PHASE_ERRORS + 2)));
}

// ── stopping and broker outages ─────────────────────────────────────────────────────────────

use crate::message_queue::{BatchPublishError, Unroutable};
use crate::types::Message;

fn data_message(n: usize) -> DataMessage {
    DataMessage { id: format!("m{n}"), sha256: String::new(), data: serde_json::json!({"n": n}), dump_version: "20260101".to_string() }
}

/// How the scripted broker answers one `publish_batch` call.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// Confirm every message.
    Confirm,
    /// Confirm this many messages, then lose the connection.
    DropConnectionAfter(usize),
    /// Confirm this many messages, then return the next one as unroutable.
    UnroutableAfter(usize),
}

/// A broker that answers each `publish_batch` with the next scripted [`Answer`] (the last one is
/// repeated), and keeps every message it confirmed, in order.
struct ScriptedBroker {
    answers: std::sync::Mutex<VecDeque<Answer>>,
    confirmed: std::sync::Mutex<Vec<String>>,
    calls: std::sync::atomic::AtomicUsize,
    /// Each `publish_batch` takes this long before it answers.
    delay: Duration,
}

impl ScriptedBroker {
    fn new(answers: impl IntoIterator<Item = Answer>) -> Arc<Self> {
        Self::slow(answers, Duration::ZERO)
    }

    fn slow(answers: impl IntoIterator<Item = Answer>, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            answers: std::sync::Mutex::new(answers.into_iter().collect()),
            confirmed: Default::default(),
            calls: Default::default(),
            delay,
        })
    }

    fn confirmed(&self) -> Vec<String> {
        self.confirmed.lock().unwrap().clone()
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl MessagePublisher for ScriptedBroker {
    async fn setup_exchange(&self, _data_type: DataType) -> Result<()> {
        Ok(())
    }

    async fn publish(&self, _message: Message, _data_type: DataType) -> Result<()> {
        Ok(())
    }

    async fn publish_batch(&self, messages: Vec<DataMessage>, _data_type: DataType) -> std::result::Result<(), BatchPublishError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if !self.delay.is_zero() {
            sleep(self.delay).await;
        }
        let answer = {
            let mut answers = self.answers.lock().unwrap();
            if answers.len() > 1 { answers.pop_front() } else { answers.front().copied() }
        };
        let (keep, cause) = match answer.unwrap_or(Answer::Confirm) {
            Answer::Confirm => (messages.len(), None),
            Answer::DropConnectionAfter(n) => (n.min(messages.len()), Some(anyhow::anyhow!("Failed to publish message: connection reset by peer"))),
            Answer::UnroutableAfter(n) => (
                n.min(messages.len()),
                Some(anyhow::Error::new(Unroutable {
                    exchange: "groovemap-musicbrainz-artists".into(),
                    reply_code: 312,
                    reply_text: "NO_ROUTE".into(),
                })),
            ),
        };
        let mut messages = messages;
        let unsent = messages.split_off(keep);
        self.confirmed.lock().unwrap().extend(messages.into_iter().map(|m| m.id));
        match cause {
            Some(cause) => Err(BatchPublishError { confirmed: keep as u64, unsent, cause }),
            None => Ok(()),
        }
    }

    async fn send_file_complete(&self, _: DataType, _: &str, _: u64, _: u64) -> Result<()> {
        Ok(())
    }

    async fn send_extraction_complete(
        &self,
        _: &str,
        _: chrono::DateTime<chrono::Utc>,
        _: HashMap<String, u64>,
        _: HashMap<String, u64>,
        _: &[DataType],
    ) -> Result<()> {
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

/// A publisher run over `batches` of `batch_size` messages, numbered from 0.
struct PublisherRun {
    state: Arc<RwLock<ExtractorState>>,
    marker: Arc<tokio::sync::Mutex<StateMarker>>,
    _dir: tempfile::TempDir,
    sender: Option<mpsc::Sender<Vec<DataMessage>>>,
    handle: tokio::task::JoinHandle<Result<()>>,
}

const FILE: &str = "artist.jsonl.xz";

impl PublisherRun {
    async fn start(broker: &Arc<ScriptedBroker>, outage_limit: Duration, shutdown: &CancellationToken, batches: usize, batch_size: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(RwLock::new(ExtractorState::default()));
        let mut marker = StateMarker::new("20260101".to_string());
        marker.start_file_processing(FILE);
        let marker = Arc::new(tokio::sync::Mutex::new(marker));
        let (sender, receiver) = mpsc::channel(batches.max(1));
        for b in 0..batches {
            sender.send((b * batch_size..(b + 1) * batch_size).map(data_message).collect()).await.unwrap();
        }
        let config = PublisherConfig {
            data_type: DataType::Artists,
            state: state.clone(),
            state_marker: marker.clone(),
            marker_path: dir.path().join("marker.json"),
            file_name: FILE.to_string(),
            state_save_interval: 5000,
            shutdown: shutdown.clone(),
            outage_limit,
            outage_clock: OutageClock::default(),
        };
        let handle = tokio::spawn(message_publisher(receiver, broker.clone(), config));
        Self { state, marker, _dir: dir, sender: Some(sender), handle }
    }

    /// No more batches: the publisher ends once it has published the ones queued.
    fn close(&mut self) {
        self.sender.take();
    }

    async fn published(&self) -> u64 {
        self.marker.lock().await.processing_phase.progress_by_file[FILE].messages_published
    }

    async fn publishing_errors(&self) -> Vec<String> {
        self.marker.lock().await.publishing_phase.errors.clone()
    }
}

fn ids(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|n| format!("m{n}")).collect()
}

/// F4: a broker restart drops the connection part-way through a batch. The messages it had not
/// confirmed are published again once it is back, in order, and the file loses nothing.
#[tokio::test]
async fn test_publisher_publishes_the_unconfirmed_rest_of_a_batch_again_after_a_broker_restart() {
    let broker = ScriptedBroker::new([
        Answer::Confirm,
        Answer::DropConnectionAfter(2),
        // The broker is still down: nothing is confirmed on the first attempts to reconnect.
        Answer::DropConnectionAfter(0),
        Answer::DropConnectionAfter(0),
        Answer::Confirm,
    ]);
    let mut run = PublisherRun::start(&broker, Duration::from_secs(60), &CancellationToken::new(), 3, 5).await;
    run.close();

    (&mut run.handle).await.unwrap().expect("an outage shorter than the limit is waited out");

    assert_eq!(broker.confirmed(), ids(0..15), "every message once, in order");
    assert_eq!(run.published().await, 15);
    assert!(run.publishing_errors().await.is_empty(), "a broker restart that was waited out is not an error");
    assert_eq!(run.state.read().await.error_count, 0);
}

/// F4: an outage longer than `RABBITMQ_OUTAGE_LIMIT_SECS` fails the file, and says why.
#[tokio::test]
async fn test_publisher_fails_the_file_once_the_broker_has_been_down_for_the_limit() {
    let broker = ScriptedBroker::new([Answer::DropConnectionAfter(3), Answer::DropConnectionAfter(0)]);
    let mut run = PublisherRun::start(&broker, Duration::from_millis(60), &CancellationToken::new(), 2, 5).await;
    run.close();

    let err = (&mut run.handle).await.unwrap().expect_err("a broker that stays down fails the file");

    let text = format!("{err:#}");
    assert!(text.contains("more than RABBITMQ_OUTAGE_LIMIT_SECS=0"), "{text}");
    assert!(text.contains("connection reset by peer"), "the cause is kept: {text}");
    assert!(broker.calls() > 2, "it was retried with backoff before giving up");
    assert_eq!(run.published().await, 3, "only what the broker confirmed counts");
    let errors = run.publishing_errors().await;
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("publishing failed after 3 confirmed message(s)"), "{errors:?}");
    assert_eq!(run.state.read().await.error_count, 1);
}

/// A message returned as unroutable is not waited out: no queue gets bound by itself.
#[tokio::test]
async fn test_publisher_fails_at_once_on_an_unroutable_message() {
    let broker = ScriptedBroker::new([Answer::UnroutableAfter(1)]);
    let mut run = PublisherRun::start(&broker, Duration::from_secs(600), &CancellationToken::new(), 1, 5).await;
    run.close();

    let err = (&mut run.handle).await.unwrap().expect_err("unroutable fails the file");

    assert!(format!("{err:#}").contains("unroutable"), "{err:#}");
    assert_eq!(broker.calls(), 1, "not published again");
    assert_eq!(run.published().await, 1);
}

/// F4: SIGTERM while the broker is down ends the wait at once, with no error recorded.
#[tokio::test]
async fn test_publisher_stops_at_once_on_shutdown_while_waiting_for_the_broker() {
    let broker = ScriptedBroker::new([Answer::DropConnectionAfter(2), Answer::DropConnectionAfter(0)]);
    let shutdown = CancellationToken::new();
    let run = PublisherRun::start(&broker, Duration::from_secs(600), &shutdown, 3, 5).await;
    while broker.calls() < 3 {
        sleep(Duration::from_millis(5)).await;
    }

    shutdown.cancel();
    let result = tokio::time::timeout(Duration::from_secs(2), run.handle).await.expect("the publisher stops promptly");

    result.unwrap().expect("a stop is not a failure");
    assert_eq!(broker.confirmed(), ids(0..2));
    assert_eq!(run.marker.lock().await.processing_phase.progress_by_file[FILE].messages_published, 2);
    assert!(run.marker.lock().await.publishing_phase.errors.is_empty());
    assert_eq!(run.state.read().await.error_count, 0);
}

/// F4: SIGTERM stops the publisher after the batch it is publishing, not at the end of the file.
#[tokio::test]
async fn test_publisher_stops_between_batches_on_shutdown() {
    let broker = ScriptedBroker::slow([Answer::Confirm], Duration::from_millis(20));
    let shutdown = CancellationToken::new();
    let run = PublisherRun::start(&broker, Duration::from_secs(600), &shutdown, 50, 4).await;
    while broker.calls() < 2 {
        sleep(Duration::from_millis(2)).await;
    }

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), run.handle)
        .await
        .expect("the publisher stops promptly")
        .unwrap()
        .expect("a stop is Ok");

    let confirmed = broker.confirmed();
    assert!(confirmed.len() < 50 * 4, "it stopped before the end of the file: {} confirmed", confirmed.len());
    assert_eq!(confirmed, ids(0..confirmed.len()), "the batch under way was finished, nothing was skipped");
    assert_eq!(run.marker.lock().await.processing_phase.progress_by_file[FILE].messages_published, confirmed.len() as u64);
}

/// F4: on shutdown the batcher stops taking records and returns Ok, so the parser behind it stops.
#[tokio::test]
async fn test_message_batcher_stops_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let shutdown = CancellationToken::new();
    let (record_sender, record_receiver) = mpsc::channel::<DataMessage>(4);
    let (batch_sender, mut batch_receiver) = mpsc::channel::<Vec<DataMessage>>(1);
    let mut marker = StateMarker::new("20260101".to_string());
    marker.start_file_processing(FILE);
    let marker_path = dir.path().join("marker.json");
    let config = BatcherConfig {
        batch_size: 2,
        data_type: DataType::Artists,
        state: Arc::new(RwLock::new(ExtractorState::default())),
        state_marker: Arc::new(tokio::sync::Mutex::new(marker)),
        marker_path: marker_path.clone(),
        file_name: FILE.to_string(),
        state_save_interval: 5000,
        shutdown: shutdown.clone(),
    };
    let batcher = tokio::spawn(message_batcher(record_receiver, batch_sender, config));
    for n in 0..3 {
        record_sender.send(data_message(n)).await.unwrap();
    }
    assert_eq!(batch_receiver.recv().await.unwrap().len(), 2);

    shutdown.cancel();
    // The publisher stopped too: nothing takes batches any more.
    drop(batch_receiver);
    tokio::time::timeout(Duration::from_secs(2), batcher).await.expect("the batcher stops").unwrap().expect("a stop is Ok");

    assert!(record_sender.send(data_message(9)).await.is_err(), "the batcher dropped its receiver, so the parser stops at its next record");
    let saved = StateMarker::load(&marker_path).await.unwrap().expect("the marker was saved");
    assert_eq!(saved.processing_phase.progress_by_file[FILE].records_extracted, 3);
}

/// `file_complete` and `extraction_complete` wait out an outage too, and stop on shutdown.
#[tokio::test]
async fn test_deliver_through_outage_retries_transient_failures_only() {
    let shutdown = CancellationToken::new();
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let delivered =
        deliver_through_outage("file_complete of artist.jsonl.xz", Duration::from_secs(60), &OutageClock::default(), &shutdown, || async {
            match attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 | 1 => Err(anyhow::anyhow!("Failed to establish AMQP connection: connection refused")),
                _ => Ok("sent"),
            }
        })
        .await
        .unwrap();
    assert_eq!(delivered, Delivery::Done("sent"));
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);

    let unroutable = deliver_through_outage("extraction_complete", Duration::from_secs(60), &OutageClock::default(), &shutdown, || async {
        Err::<(), _>(
            anyhow::Error::new(Unroutable { exchange: "x".into(), reply_code: 312, reply_text: "NO_ROUTE".into() }).context("Failed to send"),
        )
    })
    .await;
    assert!(format!("{:#}", unroutable.unwrap_err()).contains("unroutable"));

    let gave_up = deliver_through_outage("extraction_complete", Duration::from_millis(30), &OutageClock::default(), &shutdown, || async {
        Err::<(), _>(anyhow::anyhow!("connection refused"))
    })
    .await;
    assert!(format!("{:#}", gave_up.unwrap_err()).contains("RABBITMQ_OUTAGE_LIMIT_SECS"));

    shutdown.cancel();
    let stopped = deliver_through_outage("extraction_complete", Duration::from_secs(600), &OutageClock::default(), &shutdown, || async {
        Err::<(), _>(anyhow::anyhow!("connection refused"))
    })
    .await
    .unwrap();
    assert_eq!(stopped, Delivery::Stopped);
}

/// A publish under way when the stop arrives may finish within the grace period; one that hangs
/// (a broker withholding confirms) is dropped once it is over.
#[tokio::test(start_paused = true)]
async fn test_finish_unless_stopped_bounds_a_hanging_publish() {
    let shutdown = CancellationToken::new();
    let quick = {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            finish_unless_stopped(
                async {
                    sleep(Duration::from_millis(500)).await;
                    "done"
                },
                &shutdown,
            )
            .await
        })
    };
    let hanging = {
        let shutdown = shutdown.clone();
        tokio::spawn(async move { finish_unless_stopped(std::future::pending::<()>(), &shutdown).await })
    };
    tokio::task::yield_now().await;
    shutdown.cancel();

    assert_eq!(quick.await.unwrap(), Some("done"));
    assert_eq!(hanging.await.unwrap(), None);
}

/// One outage is timed from its start across the whole run: once a file has given up on a broker
/// that is still down, the next publish gives up after one attempt instead of waiting the limit
/// again. A broker that is back resets the clock.
#[tokio::test]
async fn test_the_outage_clock_is_shared_by_every_publish_of_a_run() {
    let shutdown = CancellationToken::new();
    let clock = OutageClock::default();
    let limit = Duration::from_millis(40);
    let down = || async { Err::<(), _>(anyhow::anyhow!("Failed to establish AMQP connection: connection refused")) };

    let first = std::sync::atomic::AtomicUsize::new(0);
    let gave_up = deliver_through_outage("file_complete of artist.jsonl.xz", limit, &clock, &shutdown, || {
        first.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        down()
    })
    .await;
    assert!(gave_up.is_err());
    assert!(first.load(std::sync::atomic::Ordering::SeqCst) > 1, "the first publish waited out the limit");

    let second = std::sync::atomic::AtomicUsize::new(0);
    let gave_up = deliver_through_outage("file_complete of label.jsonl.xz", limit, &clock, &shutdown, || {
        second.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        down()
    })
    .await;
    assert!(format!("{:#}", gave_up.unwrap_err()).contains("RABBITMQ_OUTAGE_LIMIT_SECS"));
    assert_eq!(second.load(std::sync::atomic::Ordering::SeqCst), 1, "the same outage is not waited out twice");

    let back = deliver_through_outage("extraction_complete", limit, &clock, &shutdown, || async { Ok(()) }).await.unwrap();
    assert_eq!(back, Delivery::Done(()));
    let third = std::sync::atomic::AtomicUsize::new(0);
    let _ = deliver_through_outage("file_complete of release.jsonl.xz", limit, &clock, &shutdown, || {
        third.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        down()
    })
    .await;
    assert!(third.load(std::sync::atomic::Ordering::SeqCst) > 1, "a new outage gets the whole limit again");
}

#[test]
fn test_recorded_errors_carry_no_url_credentials() {
    let mut state = ExtractorState::default();
    state.record_error("download of https://user:s3cret@dumps.example/json-dumps/ failed: refused (see http://plain.example/x)".to_string());
    let message = &state.recent_errors[0];
    assert!(!message.contains("s3cret") && !message.contains("user:"), "{message}");
    assert!(message.contains("https://dumps.example/json-dumps/") && message.contains("http://plain.example/x"), "{message}");
}
