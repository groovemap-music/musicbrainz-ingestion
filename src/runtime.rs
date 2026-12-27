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
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::message_queue::{MessagePublisher, MessageQueue, is_transient};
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

/// `message` with the `user:password@` part of every `scheme://user:password@host` removed.
pub fn redact_url_credentials(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(at) = rest.find("://") {
        let (head, tail) = rest.split_at(at + 3);
        out.push_str(head);
        let authority_end = tail.find(|c: char| matches!(c, '/' | '?' | '#') || c.is_whitespace() || c == '"').unwrap_or(tail.len());
        let (authority, after) = tail.split_at(authority_end);
        out.push_str(authority.rsplit_once('@').map_or(authority, |(_, host)| host));
        rest = after;
    }
    out.push_str(rest);
    out
}

impl ExtractorState {
    /// Count one error and keep its message among the run's recent errors.
    pub fn record_error(&mut self, message: String) {
        // `/health` needs no token, so the credentials of a URL in an error never reach it.
        let message = redact_url_credentials(&message);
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
    /// Cancelled on SIGTERM or Ctrl+C: the batcher stops taking records, drops the batch it has
    /// not handed on, and saves the marker. The file is sent again from its first record on the
    /// next start, so nothing is gained by publishing the rest of the batch first.
    pub shutdown: CancellationToken,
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
///
/// On shutdown it returns `Ok` without handing on what it holds; so it does when the publisher
/// has stopped for the shutdown and no longer takes batches.
pub async fn message_batcher(mut receiver: mpsc::Receiver<DataMessage>, sender: mpsc::Sender<Vec<DataMessage>>, config: BatcherConfig) -> Result<()> {
    let BatcherConfig { batch_size, data_type, state, state_marker, marker_path, file_name, state_save_interval, shutdown } = config;
    let mut batch = Vec::with_capacity(batch_size);
    let mut last_flush = Instant::now();
    let mut total_records = 0u64;
    let mut total_batches = 0u64;
    let mut last_state_save = 0u64;
    // A failed hand-off is the batcher's error only while no shutdown was asked for: a publisher
    // that stopped for one drops its receiver, and then the hand-off fails by design.
    let stopped_or = |e: anyhow::Error| if shutdown.is_cancelled() { Ok(()) } else { Err(e) };

    loop {
        // Checked before every record and every 100 ms while none arrive.
        if shutdown.is_cancelled() {
            debug!("🛑 Shutdown requested, the {} batcher drops {} record(s) it has not handed on", data_type, batch.len());
            break;
        }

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
                    if let Err(e) = flush_batch(&mut batch, batch_size, &sender, data_type).await {
                        stopped_or(e)?;
                        break;
                    }
                    total_batches += 1;
                    last_flush = Instant::now();
                }
            }
            Ok(None) => {
                match flush_batch(&mut batch, batch_size, &sender, data_type).await {
                    Ok(true) => total_batches += 1,
                    Ok(false) => {}
                    Err(e) => stopped_or(e)?,
                }
                break;
            }
            Err(_) => {
                if !batch.is_empty() && last_flush.elapsed() > Duration::from_secs(1) {
                    if let Err(e) = flush_batch(&mut batch, batch_size, &sender, data_type).await {
                        stopped_or(e)?;
                        break;
                    }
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
    /// Cancelled on SIGTERM or Ctrl+C: the publisher stops between batches (see
    /// [`message_publisher`]).
    pub shutdown: CancellationToken,
    /// How long the publisher keeps publishing again while the broker takes no messages
    /// (`RABBITMQ_OUTAGE_LIMIT_SECS`).
    pub outage_limit: Duration,
    /// When the broker stopped taking messages, shared by every publish of the run.
    pub outage_clock: OutageClock,
}

/// The first wait before publishing again after the broker failed a publish. Each further failure
/// doubles it, up to [`OUTAGE_MAX_BACKOFF`]. Milliseconds under test.
#[cfg(not(test))]
const OUTAGE_FIRST_BACKOFF: Duration = Duration::from_secs(1);
#[cfg(test)]
const OUTAGE_FIRST_BACKOFF: Duration = Duration::from_millis(5);

/// The longest wait between two attempts while the broker is down, so a broker that is back is
/// used again within this long.
const OUTAGE_MAX_BACKOFF: Duration = Duration::from_secs(15);

/// How long a publish already under way may still finish once a shutdown is asked for. It keeps
/// the confirmed count exact in the usual case, where the broker confirms within milliseconds,
/// and bounds the stop when it does not (a resource alarm can withhold confirms for
/// `PUBLISH_CONFIRM_TIMEOUT`), well inside a container runtime's 10-second stop grace period.
const STOP_GRACE: Duration = Duration::from_secs(2);

/// Run `work` to completion, unless a shutdown is asked for meanwhile and `work` then takes longer
/// than [`STOP_GRACE`] to finish: `None` means it was dropped unfinished.
pub(crate) async fn finish_unless_stopped<F: std::future::Future>(work: F, shutdown: &CancellationToken) -> Option<F::Output> {
    tokio::pin!(work);
    tokio::select! {
        output = &mut work => Some(output),
        () = shutdown.cancelled() => tokio::time::timeout(STOP_GRACE, &mut work).await.ok(),
    }
}

/// What to do after the broker failed a publish in a way that can clear up.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OutageStep {
    /// Publish again: the backoff has been waited.
    Retry,
    /// The broker has taken nothing for longer than the limit: fail.
    GiveUp { waited: Duration },
    /// A shutdown was asked for while waiting.
    Stopped,
}

/// When the broker stopped taking messages, if it has: shared by every publish of one run, so an
/// outage is timed from its start however many files and completion events it spans. Without
/// it, each file of a run would wait out the whole limit again for a broker that is still down.
#[derive(Debug, Clone, Default)]
pub struct OutageClock(Arc<std::sync::Mutex<Option<Instant>>>);

impl OutageClock {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Paces publishing again while the broker takes no messages: exponential backoff from the first
/// failure, given up once the failures have gone on for the limit. A confirmed message ends the
/// outage and resets both.
pub(crate) struct OutageBackoff {
    limit: Duration,
    clock: OutageClock,
    next_delay: Duration,
}

impl OutageBackoff {
    pub(crate) fn new(limit: Duration, clock: OutageClock) -> Self {
        Self { limit, clock, next_delay: OUTAGE_FIRST_BACKOFF }
    }

    /// The broker confirmed a message: an outage, if there was one, is over.
    pub(crate) fn recovered(&mut self) {
        let ended = self.clock.lock().take();
        if let Some(started) = ended {
            info!("✅ The broker is taking messages again after {:.1?}", started.elapsed());
        }
        self.next_delay = OUTAGE_FIRST_BACKOFF;
    }

    /// After `cause` failed publishing `what`: wait the backoff, unless the failures have gone
    /// on for the limit already or a shutdown is asked for.
    pub(crate) async fn wait(&mut self, what: &str, cause: &anyhow::Error, shutdown: &CancellationToken) -> OutageStep {
        let started = *self.clock.lock().get_or_insert_with(Instant::now);
        let waited = started.elapsed();
        if waited >= self.limit {
            return OutageStep::GiveUp { waited };
        }
        let delay = self.next_delay.min(self.limit - waited);
        self.next_delay = (self.next_delay * 2).min(OUTAGE_MAX_BACKOFF);
        warn!(
            "⚠️ The broker did not take {}: {:#}. Publishing again in {:.1?} ({:.1?} of the {}s RABBITMQ_OUTAGE_LIMIT_SECS used)",
            what,
            cause,
            delay,
            waited,
            self.limit.as_secs()
        );
        tokio::select! {
            () = sleep(delay) => OutageStep::Retry,
            () = shutdown.cancelled() => OutageStep::Stopped,
        }
    }

    /// `cause`, explained as the end of an outage that lasted `waited`.
    pub(crate) fn give_up(&self, cause: anyhow::Error, waited: Duration) -> anyhow::Error {
        cause.context(format!("the broker took no messages for {:.0?}, more than RABBITMQ_OUTAGE_LIMIT_SECS={}", waited, self.limit.as_secs()))
    }
}

/// How a publish that may wait out a broker outage ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Delivery<T> {
    Done(T),
    /// A shutdown was asked for before it was done.
    Stopped,
}

/// Run `attempt`, and run it again with backoff while it fails in a way that clears up once the
/// broker is back (see [`crate::message_queue::is_transient`]), for at most `limit`. For the
/// single control messages (`file_complete`, `extraction_complete`): a broker restart at the end of
/// a file must not throw away the hours it took to publish it.
pub(crate) async fn deliver_through_outage<T, F, Fut>(
    what: &str,
    limit: Duration,
    clock: &OutageClock,
    shutdown: &CancellationToken,
    mut attempt: F,
) -> Result<Delivery<T>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut backoff = OutageBackoff::new(limit, clock.clone());
    loop {
        let Some(result) = finish_unless_stopped(attempt(), shutdown).await else { return Ok(Delivery::Stopped) };
        let cause = match result {
            Ok(value) => {
                backoff.recovered();
                return Ok(Delivery::Done(value));
            }
            Err(cause) if !is_transient(&cause) => return Err(cause),
            Err(cause) => cause,
        };
        match backoff.wait(what, &cause, shutdown).await {
            OutageStep::Retry => {}
            OutageStep::Stopped => return Ok(Delivery::Stopped),
            OutageStep::GiveUp { waited } => return Err(backoff.give_up(cause, waited)),
        }
    }
}

/// Publish provider batches through the message-publisher port.
///
/// After each batch the file's `messages_published` in the state marker is set to the number
/// of messages the broker has confirmed, and `batches_sent` to the batches it confirmed in
/// full; the marker is saved every `state_save_interval` confirmed messages.
///
/// A batch that fails part-way through counts only the messages confirmed before the failure.
/// When the failure can clear up (a lost connection, a nack, a confirm that timed out), the
/// unconfirmed rest of the batch is published again, in order, after a backoff, until the
/// broker has taken nothing for `outage_limit`; then, or at once for a message returned as
/// unroutable, the publisher ends with an error. The message that failed may have reached the
/// broker before its confirm was lost, so it can be delivered twice; consumers treat a record
/// they already hold as a no-op.
///
/// On shutdown it stops before the next batch, or at once while waiting out an outage, and
/// returns `Ok`. A batch already being published gets [`STOP_GRACE`] to finish; past that its
/// confirms are not counted. The caller tells the stop from a finished file by the shutdown token
/// and by what was confirmed.
pub async fn message_publisher(mut receiver: mpsc::Receiver<Vec<DataMessage>>, mq: Arc<dyn MessagePublisher>, config: PublisherConfig) -> Result<()> {
    let PublisherConfig { data_type, state, state_marker, marker_path, file_name, state_save_interval, shutdown, outage_limit, outage_clock } =
        config;
    let save_interval = state_save_interval.max(1) as u64;
    let mut confirmed = 0u64;
    let mut batches = 0u64;
    let mut last_saved = 0u64;
    let mut backoff = OutageBackoff::new(outage_limit, outage_clock);

    'batches: loop {
        let mut pending = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            batch = receiver.recv() => match batch {
                Some(batch) => batch,
                None => break,
            },
        };

        loop {
            let size = pending.len() as u64;
            let Some(result) = finish_unless_stopped(mq.publish_batch(pending, data_type), &shutdown).await else {
                debug!("🛑 Shutdown requested, a {} batch was still being published; its confirms are not counted", data_type);
                break 'batches;
            };
            let failure = match result {
                Ok(()) => {
                    confirmed += size;
                    batches += 1;
                    backoff.recovered();
                    debug!("✅ Published batch to AMQP");
                    None
                }
                Err(e) => {
                    confirmed += e.confirmed.min(size);
                    if e.confirmed > 0 {
                        backoff.recovered();
                    }
                    Some(e)
                }
            };

            {
                let mut marker = state_marker.lock().await;
                marker.record_published(&file_name, confirmed, batches);
                if failure.is_none() && confirmed / save_interval > last_saved / save_interval {
                    last_saved = confirmed;
                    if let Err(e) = marker.save(&marker_path).await {
                        warn!("⚠️ Failed to save state marker progress: {:#}", e);
                    } else {
                        debug!("💾 Saved state marker progress: {} confirmed messages, {} batches for {}", confirmed, batches, file_name);
                    }
                }
            }

            let Some(e) = failure else { break };
            let cause = if e.is_transient() {
                let what = format!("{} unconfirmed message(s) of {file_name} after {confirmed} confirmed", e.unsent.len());
                match backoff.wait(&what, &e.cause, &shutdown).await {
                    OutageStep::Retry => {
                        pending = e.unsent;
                        continue;
                    }
                    OutageStep::Stopped => break 'batches,
                    OutageStep::GiveUp { waited } => backoff.give_up(e.cause, waited),
                }
            } else {
                e.cause
            };

            state_marker
                .lock()
                .await
                .record_publishing_error(format!("{file_name}: publishing failed after {confirmed} confirmed message(s): {cause:#}"));
            error!("❌ Failed to publish batch: {} message(s) of {} confirmed, then: {:#}", confirmed, file_name, cause);
            telemetry::record_error(telemetry::Stage::Publish);
            state.write().await.record_error(format!("{file_name}: publishing a batch failed: {cause:#}"));
            return Err(cause).context("Failed to publish batch to AMQP");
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
