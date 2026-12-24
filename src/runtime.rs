//! Runtime services shared by the MusicBrainz acquisition and publication paths.
//!
//! Provider acquisition, parsing, transformation, and orchestration remain in the
//! `musicbrainz` module; this module owns lifecycle, batching, and state mechanics.

use anyhow::{Context, Result};
use async_trait::async_trait;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{RwLock, mpsc};
use tokio::time::{Duration, sleep};
use tracing::{debug, error, info, warn};

use crate::message_queue::{MessagePublisher, MessageQueue};
use crate::state_marker::{MAX_PHASE_ERRORS, StateMarker};
use crate::telemetry;
use crate::types::{DataMessage, DataType, ExtractionProgress};

/// Factory for creating MessagePublisher instances (enables DI for testing)
#[cfg_attr(feature = "test-support", mockall::automock)]
#[async_trait]
pub trait MessageQueueFactory: Send + Sync {
    async fn create(&self, url: &str, exchange_prefix: &str) -> Result<Arc<dyn MessagePublisher>>;
}

/// Default factory that creates real MessageQueue connections
pub struct DefaultMessageQueueFactory;

#[async_trait]
impl MessageQueueFactory for DefaultMessageQueueFactory {
    async fn create(&self, url: &str, exchange_prefix: &str) -> Result<Arc<dyn MessagePublisher>> {
        Ok(Arc::new(MessageQueue::new(url, 3, exchange_prefix).await?))
    }
}

/// State shared across the extractor
#[derive(Debug, Default)]
pub struct ExtractorState {
    pub extraction_progress: ExtractionProgress,
    pub last_extraction_time: HashMap<DataType, Instant>,
    pub completed_files: HashSet<String>,
    pub active_connections: HashMap<DataType, String>,
    /// Errors this run: failed parses, batches and publishes, and files or versions failed
    /// for any other reason. Raise it with [`ExtractorState::record_error`].
    pub error_count: u64,
    /// The newest error messages this run (at most [`MAX_PHASE_ERRORS`]), reported on `/health`.
    pub recent_errors: VecDeque<String>,
    /// Unparsable dump lines skipped this run, per entity type. Reported on `/health` and
    /// `/metrics` so dropped lines are visible without OpenTelemetry.
    pub skipped_lines: ExtractionProgress,
    pub extraction_status: ExtractionStatus,
}

impl ExtractorState {
    /// Count one error and keep its message among the run's recent errors.
    pub fn record_error(&mut self, message: String) {
        self.error_count += 1;
        if self.recent_errors.len() == MAX_PHASE_ERRORS {
            self.recent_errors.pop_front();
        }
        self.recent_errors.push_back(message);
    }
}

/// Lifecycle status of the extraction process.
///
/// Transitions:
/// - `Idle` — initial state before any extraction runs
/// - `Running` — actively processing a run (set at the top of `process_*_data`)
/// - `Completed` — transient success state set by `process_*_data` at the end of a run
/// - `Waiting` — set by `run_*_loop` right before the periodic sleep; the dominant observable
///   success state during the configured wait between checks. Downstream consumers (e.g. the admin
///   dashboard tracker) treat `waiting` as terminal success equivalent to `completed`.
/// - `Failed` — the last run failed; persists through the sleep window so operators can see it,
///   and is overwritten to `Running` when the next attempt begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExtractionStatus {
    #[default]
    Idle,
    Running,
    Completed,
    Waiting,
    Failed,
}

impl ExtractionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            ExtractionStatus::Idle => "idle",
            ExtractionStatus::Running => "running",
            ExtractionStatus::Completed => "completed",
            ExtractionStatus::Waiting => "waiting",
            ExtractionStatus::Failed => "failed",
        }
    }
}

/// Provider-neutral batching configuration.
pub struct BatcherConfig {
    pub batch_size: usize,
    pub data_type: DataType,
    pub state: Arc<RwLock<ExtractorState>>,
    pub state_marker: Arc<tokio::sync::Mutex<StateMarker>>,
    pub marker_path: PathBuf,
    pub file_name: String,
    pub state_save_interval: usize,
}

async fn flush_batch(batch: &mut Vec<DataMessage>, capacity: usize, sender: &mpsc::Sender<Vec<DataMessage>>, data_type: DataType) -> Result<bool> {
    if batch.is_empty() {
        return Ok(false);
    }

    let messages = std::mem::replace(batch, Vec::with_capacity(capacity));
    telemetry::record_records(data_type.as_str(), messages.len() as u64);
    sender.send(messages).await?;
    Ok(true)
}

/// Batch messages for efficient publishing
pub async fn message_batcher(mut receiver: mpsc::Receiver<DataMessage>, sender: mpsc::Sender<Vec<DataMessage>>, config: BatcherConfig) -> Result<()> {
    let BatcherConfig { batch_size, data_type, state, state_marker, marker_path, file_name, state_save_interval } = config;
    let mut batch = Vec::with_capacity(batch_size);
    let mut last_flush = Instant::now();
    let mut total_records = 0u64;
    let mut total_batches = 0u64;
    let mut last_state_save = 0u64;

    loop {
        // Try to receive with timeout
        match tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await {
            Ok(Some(message)) => {
                batch.push(message);
                total_records += 1;

                // Update progress
                {
                    let mut s = state.write().await;
                    s.extraction_progress.increment(data_type);
                    s.last_extraction_time.insert(data_type, Instant::now());
                }

                // Save state marker periodically
                if total_records.is_multiple_of(state_save_interval as u64) && total_records != last_state_save {
                    last_state_save = total_records;
                    let mut marker = state_marker.lock().await;
                    marker.update_file_records(&file_name, total_records);
                    if let Err(e) = marker.save(&marker_path).await {
                        warn!("⚠️ Failed to save state marker progress: {:#}", e);
                    } else {
                        debug!("💾 Saved state marker progress: {} records for {}", total_records, file_name);
                    }
                }

                // Send batch if full
                if batch.len() >= batch_size {
                    flush_batch(&mut batch, batch_size, &sender, data_type).await?;
                    total_batches += 1;
                    last_flush = Instant::now();
                }
            }
            Ok(None) => {
                if flush_batch(&mut batch, batch_size, &sender, data_type).await? {
                    total_batches += 1;
                }
                break;
            }
            Err(_) => {
                if !batch.is_empty() && last_flush.elapsed() > Duration::from_secs(1) {
                    flush_batch(&mut batch, batch_size, &sender, data_type).await?;
                    total_batches += 1;
                    last_flush = Instant::now();
                }
            }
        }
    }

    debug!("📦 Batched {} {} records into {} batches", total_records, data_type, total_batches);

    // Save the final record count. Published messages and batches are the publisher's to
    // record: only it knows what the broker confirmed.
    {
        let mut marker = state_marker.lock().await;
        marker.update_file_records(&file_name, total_records);
        if let Err(e) = marker.save(&marker_path).await {
            warn!("⚠️ Failed to save final state marker progress: {:#}", e);
        }
    }

    Ok(())
}

/// Where the publisher records what the broker confirmed.
pub struct PublisherConfig {
    pub data_type: DataType,
    pub state: Arc<RwLock<ExtractorState>>,
    pub state_marker: Arc<tokio::sync::Mutex<StateMarker>>,
    pub marker_path: PathBuf,
    pub file_name: String,
    pub state_save_interval: usize,
}

/// Publish provider batches through the message-publisher port.
///
/// After each batch the file's `messages_published` in the state marker is set to the number
/// of messages the broker has confirmed, and `batches_sent` to the batches it confirmed in
/// full; the marker is saved every `state_save_interval` confirmed messages. A batch that
/// fails part-way through counts only the messages confirmed before the failure, and ends
/// the publisher with an error.
pub async fn message_publisher(mut receiver: mpsc::Receiver<Vec<DataMessage>>, mq: Arc<dyn MessagePublisher>, config: PublisherConfig) -> Result<()> {
    let PublisherConfig { data_type, state, state_marker, marker_path, file_name, state_save_interval } = config;
    let save_interval = state_save_interval.max(1) as u64;
    let mut confirmed = 0u64;
    let mut batches = 0u64;
    let mut last_saved = 0u64;

    while let Some(batch) = receiver.recv().await {
        let size = batch.len() as u64;
        let failure = match mq.publish_batch(batch, data_type).await {
            Ok(()) => {
                confirmed += size;
                batches += 1;
                debug!("✅ Published batch to AMQP");
                None
            }
            Err(e) => {
                confirmed += e.confirmed.min(size);
                Some(e)
            }
        };

        {
            let mut marker = state_marker.lock().await;
            marker.record_published(&file_name, confirmed, batches);
            if let Some(e) = &failure {
                marker.record_publishing_error(format!("{file_name}: publishing failed after {confirmed} confirmed message(s): {:#}", e.cause));
            }
            if failure.is_none() && confirmed / save_interval > last_saved / save_interval {
                last_saved = confirmed;
                if let Err(e) = marker.save(&marker_path).await {
                    warn!("⚠️ Failed to save state marker progress: {:#}", e);
                } else {
                    debug!("💾 Saved state marker progress: {} confirmed messages, {} batches for {}", confirmed, batches, file_name);
                }
            }
        }

        if let Some(e) = failure {
            error!("❌ Failed to publish batch: {:#}", e);
            telemetry::record_error(telemetry::Stage::Publish);
            state.write().await.record_error(format!("{file_name}: publishing a batch failed: {e:#}"));
            return Err(anyhow::Error::new(e)).context("Failed to publish batch to AMQP");
        }
    }

    Ok(())
}

/// Progress reporter task
#[allow(dead_code)] // retained for runtime diagnostics tests; MusicBrainz reports per-file progress
pub(crate) async fn progress_reporter(state: Arc<RwLock<ExtractorState>>, shutdown: Arc<tokio::sync::Notify>) {
    let mut report_count = 0;

    loop {
        // Check for shutdown will be handled by select! below

        // Sleep interval
        let interval = if report_count < 3 { Duration::from_secs(10) } else { Duration::from_secs(30) };

        tokio::select! {
            _ = sleep(interval) => {},
            _ = shutdown.notified() => break,
        }

        report_count += 1;

        let s = state.read().await;
        let total = s.extraction_progress.total();

        // Check for stalled extractors
        let mut stalled = Vec::new();

        for (data_type, last_time) in &s.last_extraction_time {
            let is_completed = s.completed_files.iter().any(|f| f.contains(data_type.as_str()));
            if !is_completed && last_time.elapsed() > Duration::from_secs(120) {
                stalled.push(data_type.to_string());
            }
        }

        if !stalled.is_empty() {
            warn!("⚠️ Stalled extractors detected: {:?}", stalled);
        }

        // Log progress
        info!(
            // Every type total() sums over must be listed, otherwise the parts do not add
            // up to the printed total.
            "📊 Extraction Progress: {} total records (Artists: {}, Labels: {}, Release Groups: {}, Releases: {})",
            total, s.extraction_progress.artists, s.extraction_progress.labels, s.extraction_progress.release_groups, s.extraction_progress.releases
        );

        if !s.completed_files.is_empty() {
            info!("🎉 Completed files: {:?}", s.completed_files);
        }

        if !s.active_connections.is_empty() {
            info!("🔗 Active connections: {:?}", s.active_connections.keys().collect::<Vec<_>>());
        }
    }
}

/// Wait for the trigger to be set, consume it, and return its force flag.
pub(crate) async fn wait_for_trigger(trigger: &Arc<tokio::sync::Mutex<Option<bool>>>) -> bool {
    loop {
        {
            let mut t = trigger.lock().await;
            if let Some(force_reprocess) = t.take() {
                return force_reprocess;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Reset a stuck `Running` extraction status to `Failed` after a periodic or API-triggered
/// check returns `Err`.
///
/// `process_musicbrainz_data` sets the status to `Running` up-front but only resets it on its
/// fall-through tail; any early `?` error short-circuits before that reset,
/// leaving the status at `Running`. The periodic loops swallow the `Err` and sleep for
/// `periodic_check_days`, so without this backstop the status stays `Running` for the entire sleep —
/// wedging the manual `/trigger` recovery (health.rs returns 409 `already_running` before enqueuing
/// the trigger) and misreporting `/health`. `Failed` is a terminal, non-`Running` state that
/// the periodic loop preserves (it only rewrites `Completed` -> `Waiting`) until the next successful
/// run.
pub(crate) async fn reset_status_after_failed_check(state: &Arc<RwLock<ExtractorState>>) {
    let mut s = state.write().await;
    s.extraction_status = ExtractionStatus::Failed;
}

/// Decide the outcome of an initial (first-run) extraction from whether processing succeeded and
/// whether a shutdown was requested.
///
/// The processing functions collapse "interrupted by shutdown" and "processing error" into a single
/// `success: bool` — both surface as `Ok(false)`. Only the initial-run call sites promote `Ok(false)`
/// to `Err`, which sends main into `apply_failure_cooldown` (default 600s) + `exit(1)`. An
/// operator-requested SIGTERM would then be logged as a failure and hang ~10 min — long past Docker's
/// stop grace period, so the container is SIGKILLed instead of stopping cleanly, and orchestrators
/// that key on exit code may restart the service being stopped. A shutdown must therefore
/// short-circuit to `Ok(())` BEFORE the failure check.
pub(crate) fn initial_run_outcome(success: bool, shutdown_requested: bool, source_label: &str) -> Result<()> {
    if shutdown_requested {
        info!("🛑 Shutdown requested during initial {source_label} processing — exiting cleanly");
        return Ok(());
    }
    if !success {
        error!("❌ Initial {source_label} processing failed");
        return Err(anyhow::anyhow!("Initial {source_label} processing failed"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
