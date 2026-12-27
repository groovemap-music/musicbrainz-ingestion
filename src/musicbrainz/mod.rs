//! MusicBrainz-owned acquisition, JSONL enrichment, and orchestration.
//!
//! The provider capability depends only on shared runtime mechanics within this
//! repository. It has no cross-container ordering, health polling, or lock.

pub mod downloader;
pub mod identifiers;
pub mod jsonl_parser;
pub mod media;
pub mod record_floor;

use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, mpsc};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, error, info, warn};

use self::record_floor::{CompletedCounts, CountVerdict, RecordFloor};
use crate::config::ExtractorConfig;
use crate::message_queue::MessagePublisher;
use crate::runtime::{
    BatcherConfig, Delivery, ExtractionStatus, ExtractorState, MessageQueueFactory, OutageClock, PublisherConfig, deliver_through_outage,
    initial_run_outcome, message_batcher, message_publisher, reset_status_after_failed_check, wait_for_trigger,
};
use crate::state_marker::{PhaseStatus, ProcessingDecision, StateMarker};
use crate::telemetry;
use crate::types::{DataMessage, DataType, ExtractionProgress};

/// How [`run_musicbrainz_loop`] ended, when it ended without an error: always on a shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopEnd {
    /// No run was cut short: the service was waiting for its next check or retry, or the run in
    /// progress had finished.
    Idle,
    /// The shutdown stopped a run part-way through. The version is not finished; the state
    /// marker is saved and the next start resumes it.
    Interrupted,
}

/// `shutdown` is level-triggered: once cancelled it stays cancelled, so every check below (and
/// in [`process_musicbrainz_data`] and the downloader) sees a signal no matter when it arrived.
pub async fn run_musicbrainz_loop(
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: CancellationToken,
    force_reprocess: bool,
    mq_factory: Arc<dyn MessageQueueFactory>,
    trigger: Arc<tokio::sync::Mutex<Option<bool>>>,
) -> Result<LoopEnd> {
    info!("🎵 Starting MusicBrainz extraction...");

    // `process_musicbrainz_data` returns Ok(false) for BOTH a real failure and a shutdown part-way
    // through; only this initial path promoted Ok(false) to Err. Short-circuit shutdown to Ok
    // so an operator-requested SIGTERM does not trigger the 600s failure cooldown + exit(1).
    let outcome = process_musicbrainz_data(config.clone(), state.clone(), shutdown.clone(), force_reprocess, mq_factory.clone()).await;
    let interrupted = matches!(outcome, Ok(false)) && shutdown.is_cancelled();
    // A failure before any file was processed (broker unreachable, download failed) has no
    // per-file error, so without this `/health` says "unhealthy" with an empty `errors` list.
    // A run that ended with `Ok(false)` already recorded its own errors.
    let failure = outcome.as_ref().err().map(|e| format!("{e:#}"));
    let outcome = outcome.and_then(|success| initial_run_outcome(success, shutdown.is_cancelled(), "MusicBrainz"));
    if outcome.is_err() {
        // An early `?` leaves the status at Running. main keeps /health up through the failure
        // cooldown, so it must report what actually happened.
        if let Some(message) = failure {
            state.write().await.record_error(message);
        }
        reset_status_after_failed_check(&state).await;
    }
    outcome?;
    if interrupted {
        return Ok(LoopEnd::Interrupted);
    }

    info!("✅ Initial MusicBrainz processing completed successfully");

    // A failed run is retried after a backoff (minutes, then hours) instead of waiting the full
    // `PERIODIC_CHECK_DAYS`: until a run succeeds, consumers hold a half-published version with
    // no `extraction_complete`. `retry` is None while the last run succeeded.
    let mut retry: Option<Retry> = None;

    loop {
        if shutdown.is_cancelled() {
            info!("🛑 Shutdown detected, exiting MusicBrainz periodic check loop");
            return Ok(LoopEnd::Idle);
        }

        // Transition Completed → Waiting before sleeping so observers can distinguish
        // a successful idle period from an active extraction. A failed run's status stays
        // Failed through the wait for its retry.
        {
            let mut s = state.write().await;
            if s.extraction_status == ExtractionStatus::Completed {
                s.extraction_status = ExtractionStatus::Waiting;
            }
        }

        let wait = match &retry {
            Some(r) => {
                let delay = config.retry_delay(r.consecutive_failures);
                warn!(
                    "⏳ Retrying MusicBrainz extraction in {:?} ({} failed run(s) in a row; next periodic check would be in {} days)",
                    delay, r.consecutive_failures, config.periodic_check_days
                );
                delay
            }
            None => {
                info!("⏰ Waiting {} days before next MusicBrainz check...", config.periodic_check_days);
                config.periodic_check_interval()
            }
        };

        let (label, requested_force) = tokio::select! {
            _ = sleep(wait) => {
                if retry.is_some() {
                    info!("🔄 Retrying the failed MusicBrainz extraction...");
                    ("Retried", false)
                } else {
                    info!("🔄 Starting periodic check for new MusicBrainz dumps...");
                    ("Periodic", false)
                }
            }
            trigger_force_reprocess = wait_for_trigger(&trigger) => {
                info!("🔄 MusicBrainz extraction triggered via API (force_reprocess={})...", trigger_force_reprocess);
                ("Triggered", trigger_force_reprocess)
            }
            _ = shutdown.cancelled() => {
                info!("🛑 Shutdown requested, stopping MusicBrainz periodic checks");
                return Ok(LoopEnd::Idle);
            }
        };

        // A forced run that failed before it started its new state marker has not reprocessed
        // anything yet, so whatever runs next is still owed the force.
        let force_reprocess = requested_force || retry.as_ref().is_some_and(|r| r.force_reprocess);
        let start = Instant::now();
        let mut forced_marker_saved = false;
        let result =
            process_run(config.clone(), state.clone(), shutdown.clone(), force_reprocess, mq_factory.clone(), &mut forced_marker_saved).await;
        match result {
            Ok(true) => {
                info!("✅ {} MusicBrainz extraction completed successfully in {:?}", label, start.elapsed());
                retry = None;
                continue;
            }
            Ok(false) if shutdown.is_cancelled() => {
                info!("🛑 {} MusicBrainz extraction stopped by shutdown", label);
                return Ok(LoopEnd::Interrupted);
            }
            Ok(false) => {
                error!("❌ {} MusicBrainz extraction completed with errors", label);
            }
            Err(e) => {
                error!("❌ {} MusicBrainz extraction failed: {:#}", label, e);
                state.write().await.record_error(format!("{e:#}"));
                reset_status_after_failed_check(&state).await;
            }
        }
        let consecutive_failures = retry.as_ref().map_or(0, |r| r.consecutive_failures) + 1;
        retry = Some(Retry { consecutive_failures, force_reprocess: force_reprocess && !forced_marker_saved });
    }
}

/// The retry owed after a failed run.
struct Retry {
    /// Failed runs in a row, periodic, triggered or retried; 1 after the first.
    consecutive_failures: u32,
    /// The failed run was forced and stopped before its new state marker was saved, so the
    /// retry must be forced too. Once the marker is saved, a plain run resumes it.
    force_reprocess: bool,
}

/// Process MusicBrainz JSONL dump files and publish records to AMQP.
///
/// Pipeline per file: blocking JSONL parser -> async batcher -> async publisher
pub async fn process_musicbrainz_data(
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: CancellationToken,
    force_reprocess: bool,
    mq_factory: Arc<dyn MessageQueueFactory>,
) -> Result<bool> {
    process_run(config, state, shutdown, force_reprocess, mq_factory, &mut false).await
}

/// [`process_musicbrainz_data`], also reporting through `forced_marker_saved` whether a forced
/// run got as far as saving its new state marker. Until it has, the run has not started
/// reprocessing, and a retry of it must be forced as well.
async fn process_run(
    config: Arc<ExtractorConfig>,
    state: Arc<RwLock<ExtractorState>>,
    shutdown: CancellationToken,
    force_reprocess: bool,
    mq_factory: Arc<dyn MessageQueueFactory>,
    forced_marker_saved: &mut bool,
) -> Result<bool> {
    let extraction_started_at = chrono::Utc::now();

    // Never start a new run under shutdown: the prelude below (multi-GB download, dump
    // discovery, AMQP setup, full artist.jsonl.xz scan) has no natural exit point, and
    // the first per-file check comes far too late for any stop grace period.
    if shutdown.is_cancelled() {
        info!("🛑 Shutdown requested, not starting MusicBrainz extraction");
        return Ok(false);
    }

    // Reset progress for new run
    {
        let mut s = state.write().await;
        s.extraction_progress = ExtractionProgress::default();
        s.last_extraction_time.clear();
        s.completed_files.clear();
        s.active_connections.clear();
        s.error_count = 0;
        s.recent_errors.clear();
        s.skipped_lines = ExtractionProgress::default();
        s.extraction_status = ExtractionStatus::Running;
    }

    // Reach the broker BEFORE the download: a wrong host, password or user must fail in the
    // first seconds with its cause, not hours later after a multi-GB download.
    let mq = mq_factory
        .create(&config.amqp_connection, &config.musicbrainz_exchange_prefix)
        .await
        .context("Failed to connect to message queue for MusicBrainz")?;

    // Everything from here on runs with the connection open. It is closed on EVERY way out,
    // including the early returns (a failed download, a shutdown, an I/O error on the state
    // marker), not only after a full pass: a connection left open holds a broker slot and a
    // channel until the process exits, and the loop opens a new one on every check.
    let outcome = run_with_connection(&config, &state, &shutdown, force_reprocess, &mq, extraction_started_at, forced_marker_saved).await;
    if let Err(e) = mq.close().await {
        warn!("⚠️ Failed to close the MusicBrainz message queue connection: {:#}", e);
    }
    outcome
}

/// The exchanges this run is expected to publish to, whose bindings are worth waiting for.
///
/// Read from the newest local version's state marker before anything is downloaded: with no
/// marker, or a forced run, every type; with a version part-way through, the types not completed;
/// with a version completed, none, because the run will most likely publish nothing and must not
/// be held up by a consumer that is down. A newer dump version, which publishes every type, is
/// not known yet; its missing binding is caught by the `mandatory` flag at the first publish.
async fn types_to_check(config: &ExtractorConfig, force_reprocess: bool) -> Vec<DataType> {
    let all = DataType::musicbrainz();
    if force_reprocess {
        return all;
    }
    let newest = std::fs::read_dir(&config.musicbrainz_root).ok().and_then(|entries| {
        entries
            .filter_map(|e| e.ok())
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|version| StateMarker::musicbrainz_file_path(&config.musicbrainz_root, version).is_file())
            .max()
    });
    let Some(version) = newest else { return all };
    let Ok(Some(marker)) = StateMarker::load(&StateMarker::musicbrainz_file_path(&config.musicbrainz_root, &version)).await else { return all };
    if marker.summary.overall_status == PhaseStatus::Completed {
        return Vec::new();
    }
    all.into_iter()
        .filter(|data_type| {
            let file_name = format!("{}.jsonl.xz", downloader::entity_keyword(*data_type));
            marker.processing_phase.progress_by_file.get(&file_name).is_none_or(|f| f.status != PhaseStatus::Completed)
        })
        .collect()
}

/// How often the bindings are read again while a queue is still missing.
fn binding_poll_interval(wait: Duration) -> Duration {
    (wait / 10).clamp(Duration::from_millis(10), Duration::from_secs(5))
}

/// Wait until every exchange of `types` has a bound queue, for at most `wait`.
///
/// A missing binding is logged (at most every 30 s) with the exchange and the service that binds
/// it. Past `wait` the run fails, with the normal retry, before anything is downloaded. A broker
/// whose bindings cannot be read is not waited on: the publish-time `mandatory` check stays.
async fn wait_for_bindings(
    mq: &Arc<dyn MessagePublisher>,
    types: &[DataType],
    management_port: u16,
    wait: Duration,
    shutdown: &CancellationToken,
) -> Result<()> {
    use self::downloader::DownloadInterrupted;
    let started = Instant::now();
    let mut last_report: Option<Instant> = None;
    let mut missing: Vec<DataType> = types.to_vec();
    loop {
        let mut still = Vec::new();
        for data_type in &missing {
            match mq.check_bindings(*data_type, management_port).await {
                Ok(()) => {}
                Err(e) if e.is::<crate::message_queue::NoQueueBound>() => still.push(*data_type),
                Err(e) => return Err(e),
            }
        }
        missing = still;
        if missing.is_empty() {
            return Ok(());
        }
        let names = missing.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ");
        if started.elapsed() >= wait {
            anyhow::bail!(
                "No queue is bound to the exchange(s) for {names} after waiting {}s: nothing published would reach a consumer. The consumer service (musicbrainz-sql-loader's brainztableinator) declares its queue and binds it when it starts; start it, or load deploy/rabbitmq-definitions.json, then run again",
                wait.as_secs()
            );
        }
        if last_report.is_none_or(|t| t.elapsed() >= Duration::from_secs(30)) {
            last_report = Some(Instant::now());
            warn!(
                "⏳ No queue is bound yet to the exchange(s) for {names}; waiting up to {}s more before the download. The consumer service (musicbrainz-sql-loader's brainztableinator) binds it when it starts",
                wait.saturating_sub(started.elapsed()).as_secs()
            );
        }
        tokio::select! {
            () = shutdown.cancelled() => return Err(DownloadInterrupted.into()),
            () = tokio::time::sleep(binding_poll_interval(wait)) => {}
        }
    }
}

/// The body of [`process_musicbrainz_data`] once the broker is reached: declare the exchanges,
/// download, and process every file. The caller owns `mq` and closes it whatever this returns.
async fn run_with_connection(
    config: &Arc<ExtractorConfig>,
    state: &Arc<RwLock<ExtractorState>>,
    shutdown: &CancellationToken,
    force_reprocess: bool,
    mq: &Arc<dyn MessagePublisher>,
    extraction_started_at: chrono::DateTime<chrono::Utc>,
    forced_marker_saved: &mut bool,
) -> Result<bool> {
    use self::downloader::{DownloadInterrupted, MbDownloader, discover_mb_dump_files};
    use self::jsonl_parser::ParseSummary;

    for data_type in DataType::musicbrainz() {
        mq.setup_exchange(data_type).await?;
    }
    // A queue binding that is missing is found here, in the first seconds, not after a download
    // that takes hours. Consumers may bind a little after the producer connects (a first start of
    // the whole stack), so the check waits for them, for a bounded time, and only then fails.
    let to_check = types_to_check(config, force_reprocess).await;
    if let Err(e) = wait_for_bindings(mq, &to_check, config.rabbitmq_management_port, config.binding_wait, shutdown).await {
        if e.is::<DownloadInterrupted>() {
            info!("🛑 Shutdown requested while waiting for queue bindings, stopping");
            return Ok(false);
        }
        return Err(e);
    }

    // Download latest MusicBrainz dump if needed. The download can take hours, so the
    // downloader watches `shutdown` itself (between network chunks, during retry and
    // rate-limit waits) and gives up with `DownloadInterrupted`, removing any partial file.
    let downloader = MbDownloader::new(config.musicbrainz_root.clone(), config.musicbrainz_dump_url.clone()).with_shutdown(shutdown.clone());
    let download_result = match downloader.download_latest().await {
        Ok(result) => result,
        Err(e) if e.is::<DownloadInterrupted>() => {
            info!("🛑 Shutdown requested during MusicBrainz download, stopping");
            return Ok(false);
        }
        Err(e) => return Err(e),
    };

    // Do not follow a finished download with the equally long map-building and per-file
    // passes if shutdown arrived in the meantime.
    if shutdown.is_cancelled() {
        info!("🛑 Shutdown requested after MusicBrainz download, stopping before processing");
        return Ok(false);
    }
    let version = download_result.version().to_string();
    let versioned_root = config.musicbrainz_root.join(&version);
    info!("📋 Using MusicBrainz dump version: {} from {:?}", version, versioned_root);

    // Discover dump files in the versioned directory
    let mut dump_files = discover_mb_dump_files(&versioned_root)?;

    if dump_files.is_empty() {
        warn!("⚠️ No MusicBrainz dump files found after download");
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Completed;
        return Ok(true);
    }

    // Check state marker — skip if already completed and not force_reprocess. A forced run starts
    // a new marker too, but keeps the checksums recorded for the files on disk: they are what
    // tells this run whether those files are still the bytes that were downloaded.
    let marker_path = StateMarker::musicbrainz_file_path(&config.musicbrainz_root, &version);
    let loaded_marker = StateMarker::load(&marker_path).await?;
    let mut state_marker = if force_reprocess {
        info!("🔄 Force reprocess requested, creating new state marker");
        loaded_marker.map(|m| m.restarted()).unwrap_or_else(|| StateMarker::new(version.clone()))
    } else {
        loaded_marker.unwrap_or_else(|| StateMarker::new(version.clone()))
    };

    let decision = state_marker.should_process();
    match decision {
        ProcessingDecision::Skip => {}
        ProcessingDecision::Reprocess => {
            warn!("⚠️ Will re-process MusicBrainz version {}", version);
            state_marker = state_marker.restarted();
        }
        ProcessingDecision::Continue => {
            info!("🔄 Will continue processing MusicBrainz version {}", version);
        }
    }

    // Record the files this run's download wrote, with the checksums of their bytes. A file
    // downloaded again with bytes other than the ones a completed file was processed from is
    // re-queued, and the version is then no longer done.
    let requeued = record_download_pass(&mut state_marker, dump_files.len(), download_result.fetched());
    if decision == ProcessingDecision::Skip {
        if requeued {
            info!("🔄 MusicBrainz version {} was processed from bytes that were since replaced, processing it again", version);
        } else {
            if !download_result.fetched().is_empty() {
                state_marker.save(&marker_path).await?;
            }
            info!("✅ MusicBrainz version {} already processed, skipping", version);
            let mut s = state.write().await;
            s.extraction_status = ExtractionStatus::Completed;
            return Ok(true);
        }
    }

    // The record floor (see `record_floor`): every type's count is held to it before its
    // `file_complete`, and the whole version's before `extraction_complete`.
    let floor = RecordFloor::new(config, &version, CompletedCounts::load(&config.musicbrainz_root).await?);

    // Start processing phase — wrap in Arc<Mutex> for shared access across loop iterations
    let file_count = dump_files.len();
    if state_marker.processing_phase.status == PhaseStatus::Pending {
        state_marker.start_processing(file_count);
        state_marker.save(&marker_path).await?;
        // A forced run's new marker is now on disk: from here a plain run resumes the reprocess.
        *forced_marker_saved = force_reprocess;
        info!("🚀 Starting MusicBrainz processing phase: {} dump file(s)", file_count);
    } else if state_marker.processing_phase.status == PhaseStatus::InProgress {
        // Resume: update total count but do not reset progress counters
        state_marker.processing_phase.files_total = file_count;
        state_marker.save(&marker_path).await?;
        info!(
            "🔄 Resuming MusicBrainz processing phase: {} dump file(s), {} already completed",
            file_count, state_marker.processing_phase.files_processed
        );

        // Rehydrate the per-run progress counters from the persisted per-file progress so the
        // /health endpoint reports true totals for types already completed before the crash.
        // MB dump filenames don't parse via extract_data_type, so map through dump_files.
        {
            let mut s = state.write().await;
            for (dt, path) in &dump_files {
                if let Some(fname) = path.file_name().and_then(|n| n.to_str())
                    && let Some(file_state) = state_marker.processing_phase.progress_by_file.get(fname)
                    && file_state.status == PhaseStatus::Completed
                {
                    s.extraction_progress.add(*dt, file_state.records_extracted);
                    s.skipped_lines.add(*dt, file_state.skipped_lines);
                    // The files done before the stop count as completed on `/metrics` too.
                    s.completed_files.insert(fname.to_string());
                }
            }
        }
    }

    // Use the ORIGINAL processing start time persisted in the state marker (never this
    // possibly-resumed process's now()). On resume, already-completed files are skipped
    // and not re-sent, so their rows keep updated_at from the earlier session; sending
    // the resumed now() would make brainztableinator's stale-row purge wipe those rows.
    let processing_started_at = state_marker.processing_phase.started_at.unwrap_or(extraction_started_at);

    // Before anything is read, check every file this run will read, every file not completed,
    // against the checksum recorded when it was downloaded, and download again any file that no
    // longer matches. A file refused earlier is among them: its checksum is what tells whether
    // the refusal still stands. A file this run just downloaded was hashed as it was written, so
    // it is not read twice.
    let repair = Repair { downloader: &downloader, version: &version, versioned_root: &versioned_root, marker_path: &marker_path, shutdown };
    let just_fetched: Vec<&str> = download_result.fetched().iter().map(|f| f.file_name.as_str()).collect();
    let to_read: Vec<(DataType, PathBuf)> = dump_files
        .iter()
        .filter(|(_, path)| {
            let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");
            let will_read = state_marker.processing_phase.progress_by_file.get(file_name).is_none_or(|f| f.status != PhaseStatus::Completed);
            will_read && !just_fetched.contains(&file_name)
        })
        .map(|(dt, path)| (*dt, path.clone()))
        .collect();
    let damaged = match verify_dump_files(&to_read, &mut state_marker, shutdown).await {
        Ok(damaged) => damaged,
        Err(e) if e.is::<DownloadInterrupted>() => {
            state_marker.save(&marker_path).await?;
            info!("🛑 Shutdown requested while verifying the MusicBrainz dump files, stopping");
            return Ok(false);
        }
        Err(e) => return Err(e),
    };
    state_marker.save(&marker_path).await?;
    if !damaged.is_empty() {
        match repair.replace(&damaged, &mut state_marker, dump_files.len()).await {
            Ok(files) => dump_files = files,
            Err(e) if e.is::<DownloadInterrupted>() => {
                info!("🛑 Shutdown requested while downloading a damaged MusicBrainz dump file again, stopping");
                return Ok(false);
            }
            Err(e) => return Err(e),
        }
    }

    // First pass over the artist file: check it before anything of it is published (see the
    // per-file check below) and, in the same read, build the MBID→Discogs ID map that enriches
    // artist relationship targets. Skipped when artists are not published this run: completed
    // already, or refused on these bytes under these limits. A file that cannot be read (its xz
    // stream is cut short or corrupt) is downloaded again, once.
    let artist_file = dump_files.get(&DataType::Artists).cloned();
    let publish_artists = artist_file.as_ref().is_some_and(|path| {
        let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");
        let completed = state_marker.processing_phase.progress_by_file.get(file_name).is_some_and(|f| f.status == PhaseStatus::Completed);
        let refused = state_marker.standing_refusal(file_name, &floor.limits(DataType::Artists, config.max_skipped_lines)).is_some();
        !completed && !refused
    });
    let mut artist_check: Option<ParseSummary> = None;
    let artist_discogs_map = match artist_file.filter(|_| publish_artists) {
        Some(artist_path) => {
            info!("🔍 First pass: checking the artist file and building the MBID→Discogs ID map...");
            let first_try = survey_on_blocking_thread(artist_path.clone(), DataType::Artists, true, shutdown).await?;
            let survey = match first_try {
                Ok(survey) => survey,
                Err(e) if e.is::<DownloadInterrupted>() => {
                    info!("🛑 Shutdown requested while checking the MusicBrainz artist file, stopping");
                    return Ok(false);
                }
                Err(read_error) => {
                    let damaged = [DamagedFile { data_type: DataType::Artists, path: artist_path, reason: format!("{read_error:#}") }];
                    match repair.replace(&damaged, &mut state_marker, dump_files.len()).await {
                        Ok(files) => dump_files = files,
                        Err(e) if e.is::<DownloadInterrupted>() => {
                            info!("🛑 Shutdown requested while downloading a damaged MusicBrainz dump file again, stopping");
                            return Ok(false);
                        }
                        Err(e) => return Err(e),
                    }
                    let path = dump_files.get(&DataType::Artists).cloned().context("the artist dump file is missing after downloading it again")?;
                    match survey_on_blocking_thread(path, DataType::Artists, true, shutdown).await? {
                        Ok(survey) => survey,
                        Err(e) if e.is::<DownloadInterrupted>() => {
                            info!("🛑 Shutdown requested while checking the MusicBrainz artist file, stopping");
                            return Ok(false);
                        }
                        Err(e) => return Err(e),
                    }
                }
            };
            artist_check = Some(survey.summary);
            survey.discogs_map
        }
        None => HashMap::new(),
    };

    let state_marker = Arc::new(tokio::sync::Mutex::new(state_marker));

    let mut record_counts: HashMap<String, u64> = HashMap::new();
    let mut skipped_line_counts: HashMap<String, u64> = HashMap::new();
    let mut success = true;
    // A shutdown cut the run short. It is not a failure: nothing is recorded as an error or
    // remembered as a refusal, and the log says the run was stopped, not that it failed.
    let mut stopped = false;
    // One broker outage is timed from its start, across every file and completion event.
    let outage_clock = OutageClock::default();

    // Each file once, in the fixed dependency order of `DataType::musicbrainz()`.
    // A file found unreadable part-way through is downloaded
    // again and goes back to the front of the queue, marked so it is not replaced twice.
    let mut queue: std::collections::VecDeque<(DataType, PathBuf, bool)> =
        processing_order(&dump_files).into_iter().map(|(dt, path)| (dt, path, false)).collect();
    while let Some((data_type, file_path, replaced)) = queue.pop_front() {
        let (data_type, file_path) = (&data_type, &file_path);
        // Check for shutdown between files — allows graceful exit without waiting
        // for the next (potentially multi-GB) file to finish processing.
        if shutdown.is_cancelled() {
            warn!("🛑 Shutdown requested, stopping MusicBrainz processing between files");
            success = false;
            stopped = true;
            break;
        }

        let file_name = file_path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");

        // Skip files already completed in state marker
        {
            let sm = state_marker.lock().await;
            if let Some(status) = sm.processing_phase.progress_by_file.get(file_name)
                && status.status == PhaseStatus::Completed
            {
                info!("✅ Skipping already-completed file: {}", file_name);
                telemetry::record_file_outcome(telemetry::FileOutcome::Skipped);
                // Still report the persisted count so a resumed run's extraction_complete
                // carries true totals for types completed in an earlier session. Without this
                // the skipped type's key is omitted from the message entirely.
                record_counts.insert(data_type.to_string(), status.records_extracted);
                skipped_line_counts.insert(data_type.to_string(), status.skipped_lines);
                continue;
            }
        }

        // A file refused before on these bytes, under these limits, would be refused again: say
        // so, and leave it unread and unpublished. Reading it again costs a full pass over a
        // multi-GB file and changes nothing until the dump or a limit does.
        let limits = floor.limits(*data_type, config.max_skipped_lines);
        {
            let mut sm = state_marker.lock().await;
            if let Some(refusal) = sm.standing_refusal(file_name, &limits).cloned() {
                let message = format!(
                    "{file_name}: not read or published again; it was refused at {} on the same bytes (sha256 {}) under the same limits: {}. \
                     It is judged again when the dump file changes, or MUSICBRAINZ_MAX_SKIPPED_LINES, MUSICBRAINZ_MAX_RECORD_DROP_PERCENT, \
                     MUSICBRAINZ_ACCEPT_RECORD_COUNTS or the last completed version's count does",
                    refusal.refused_at.to_rfc3339(),
                    refusal.source_checksum,
                    refusal.reason
                );
                error!("❌ Not publishing MusicBrainz {} — {}", data_type, message);
                sm.record_processing_error(message.clone());
                sm.fail_file_processing(file_name);
                sm.save(&marker_path).await?;
                drop(sm);
                {
                    let mut s = state.write().await;
                    s.record_error(message);
                    s.skipped_lines.add(*data_type, refusal.skipped_lines);
                }
                telemetry::record_file_outcome(telemetry::FileOutcome::Failed);
                record_counts.insert(data_type.to_string(), refusal.records);
                skipped_line_counts.insert(data_type.to_string(), refusal.skipped_lines);
                success = false;
                continue;
            }
        }

        info!("🚀 Starting MusicBrainz extraction of {} from {:?}", data_type, file_path);
        {
            let mut sm = state_marker.lock().await;
            sm.start_file_processing(file_name);
            sm.save(&marker_path).await?;
        }

        // Track active connection, and remember the type's count so an attempt abandoned to
        // replace a damaged file can be taken back off /health.
        let progress_before = {
            let mut s = state.write().await;
            s.active_connections.insert(*data_type, file_name.to_string());
            s.extraction_progress.get(*data_type)
        };

        // The INTERNAL root span for this file's processing. `parse` and every
        // `publish {destination}` below hang off it, and it stays alive until the whole
        // pipeline has drained so its duration is the file's, not the spawn's.
        let extract_span = telemetry::extract_span(data_type.as_str());

        // Check the whole file BEFORE publishing any of it: count its records and the lines that
        // cannot be published, and hold them to MUSICBRAINZ_MAX_SKIPPED_LINES and the record
        // floor. A file that fails them sends none of its records, so consumers never receive
        // part of a file that will not be announced. The artist file was checked by the first
        // pass, unless it has been downloaded again since.
        let cached_check = if *data_type == DataType::Artists && !replaced {
            artist_check.take()
        } else {
            None
        };
        let checked = match cached_check {
            Some(summary) => Ok(summary),
            None => survey_on_blocking_thread(file_path.clone(), *data_type, false, shutdown).await?.map(|survey| survey.summary),
        };

        let (parse_summary, mut file_success, read_error) = match checked {
            Err(e) if e.is::<DownloadInterrupted>() => {
                warn!("🛑 Shutdown requested while checking MusicBrainz {}, stopping before publishing it", data_type);
                state.write().await.active_connections.remove(data_type);
                state_marker.lock().await.save(&marker_path).await?;
                success = false;
                stopped = true;
                break;
            }
            // The file cannot be read: it is missing, or its xz stream is cut short or corrupt.
            Err(e) => {
                error!("❌ Checking the MusicBrainz {} file failed: {:#}", data_type, e);
                telemetry::record_error(telemetry::Stage::Parse);
                record_file_error(state, &state_marker, format!("{file_name}: reading the file failed: {e:#}")).await;
                (ParseSummary::default(), false, Some(format!("{e:#}")))
            }
            Ok(checked) => match judge_file(file_name, *data_type, &checked, config.max_skipped_lines, &floor) {
                CountVerdict::Refused(reason) => {
                    error!("❌ Failing MusicBrainz {} extraction, none of it published — {}", data_type, reason);
                    record_file_error(state, &state_marker, reason.clone()).await;
                    state_marker.lock().await.remember_refusal(
                        file_name,
                        limits,
                        reason,
                        checked.records,
                        checked.skipped_lines,
                        &checked.first_skipped_lines,
                    );
                    (checked, false, None)
                }
                verdict => {
                    if let CountVerdict::Accepted(reason) = verdict {
                        warn!("⚠️ Announcing MusicBrainz {} below the record floor — {}", data_type, reason);
                    }
                    let job = FileJob {
                        config,
                        state,
                        state_marker: &state_marker,
                        marker_path: &marker_path,
                        file_name,
                        file_path,
                        data_type: *data_type,
                        version: &version,
                        discogs_map: (*data_type == DataType::Artists).then(|| artist_discogs_map.clone()),
                        mq,
                        extract_span: &extract_span,
                        shutdown,
                        outage_clock: &outage_clock,
                    };
                    let (published, file_success, read_error) = publish_file(job).await;
                    // A shutdown stops the publisher between batches, then the batcher and the
                    // parser. Unless the whole file was read and confirmed first, the file is
                    // stopped: not failed, not refused, and not the "file changed" mismatch below.
                    let confirmed = state_marker.lock().await.processing_phase.progress_by_file.get(file_name).map_or(0, |f| f.messages_published);
                    if file_success && shutdown.is_cancelled() && (published.stopped_early || confirmed != published.records) {
                        record_stopped_file(state, &state_marker, &marker_path, *data_type, file_name, published.records, confirmed).await?;
                        success = false;
                        stopped = true;
                        break;
                    }
                    // Both passes read the same verified bytes and decide each line with the same
                    // check, so they count the same. A difference means the file changed under
                    // the run: refuse it rather than announce counts nobody checked.
                    if file_success && published != checked {
                        let reason = format!(
                            "{file_name}: read {} record(s) and {} skipped line(s) while publishing, but {} and {} when checked; the file changed while it was read",
                            published.records, published.skipped_lines, checked.records, checked.skipped_lines
                        );
                        error!("❌ Failing MusicBrainz {} extraction — {}", data_type, reason);
                        record_file_error(state, &state_marker, reason).await;
                        (published, false, read_error)
                    } else {
                        (published, file_success, read_error)
                    }
                }
            },
        };
        let total_count = parse_summary.records;
        let skipped_lines = parse_summary.skipped_lines;

        // What the broker confirmed for this file, as the publisher recorded it.
        let published = state_marker.lock().await.processing_phase.progress_by_file.get(file_name).map_or(0, |f| f.messages_published);
        // Every record read must have been confirmed before the file can be announced. The
        // stages above fail when one is lost, so a difference here is a defect, not a broker
        // fault: refuse the file rather than announce records that were never delivered.
        if file_success && published != total_count {
            let reason = format!("{file_name}: {total_count} record(s) read but {published} confirmed by the broker");
            error!("❌ Failing MusicBrainz {} extraction — {}", data_type, reason);
            record_file_error(state, &state_marker, reason).await;
            file_success = false;
        }

        // A dump file that cannot be read was damaged on disk after it was verified, or was
        // written by an older build that recorded no checksum for it. Either way the bytes are
        // bad and reading them again gives the same error, on this run and every later one.
        // Delete the file, download it again and process it from its first record. Only once:
        // a file that is still unreadable after a verified download fails as before.
        if let Some(reason) = read_error
            && !replaced
        {
            {
                let mut s = state.write().await;
                s.extraction_progress.set(*data_type, progress_before);
                s.active_connections.remove(data_type);
            }
            let damaged = [DamagedFile { data_type: *data_type, path: file_path.clone(), reason }];
            let mut sm = state_marker.lock().await;
            match repair.replace(&damaged, &mut sm, dump_files.len()).await {
                Ok(files) => match files.get(data_type) {
                    Some(path) => {
                        queue.push_front((*data_type, path.clone(), true));
                        continue;
                    }
                    None => error!("❌ The MusicBrainz {} dump file is missing after downloading it again", data_type),
                },
                Err(e) => error!("❌ Could not download the damaged MusicBrainz {} dump file again: {:#}", data_type, e),
            }
            sm.save(&marker_path).await?;
            drop(sm);
            let mut s = state.write().await;
            s.active_connections.insert(*data_type, file_name.to_string());
        }

        {
            let mut s = state.write().await;
            s.skipped_lines.add(*data_type, skipped_lines);
        }

        if !file_success {
            success = false;
        }

        // Send file_complete BEFORE marking the file Completed in the state marker
        // (only attempted on success, to avoid misleading consumers). A failed send
        // must also flip file_success back off so the marker below stays NOT
        // Completed and the file remains pending on the next run — instead of the
        // signal being silently and permanently dropped for a file the marker
        // already claims is done.
        if file_success {
            // A broker restart right at the end of a file is waited out like one in the middle:
            // otherwise the whole file would be sent again for want of this one message.
            let delivery =
                deliver_through_outage(&format!("file_complete of {file_name}"), config.broker_outage_limit, &outage_clock, shutdown, || {
                    mq.send_file_complete(*data_type, file_name, total_count, skipped_lines).instrument(extract_span.clone())
                })
                .await;
            match delivery {
                Ok(Delivery::Done(())) => {}
                Ok(Delivery::Stopped) => {
                    record_stopped_file(state, &state_marker, &marker_path, *data_type, file_name, total_count, published).await?;
                    success = false;
                    stopped = true;
                    break;
                }
                Err(e) => {
                    error!("❌ Failed to send file_complete for {}: {:#}", data_type, e);
                    telemetry::record_error(telemetry::Stage::Publish);
                    let message = format!("{file_name}: file_complete was not confirmed: {e:#}");
                    state_marker.lock().await.record_publishing_error(message.clone());
                    state.write().await.record_error(message);
                    file_success = false;
                    success = false;
                }
            }
        }

        // Mark file complete only on success; on failure, save current state without marking complete
        {
            let mut sm = state_marker.lock().await;
            sm.record_skipped_lines(file_name, skipped_lines, &parse_summary.first_skipped_lines);
            if file_success {
                sm.complete_file_processing(file_name, total_count);
            } else {
                // The batcher stops early when the publisher does, so take the parser's count:
                // the marker then shows how many records were read and how many confirmed.
                sm.update_file_records(file_name, total_count);
                sm.fail_file_processing(file_name);
            }
            sm.save(&marker_path).await?;
        }

        // Update shared state
        {
            let mut s = state.write().await;
            if file_success {
                s.completed_files.insert(file_name.to_string());
            }
            s.active_connections.remove(data_type);
        }

        telemetry::record_file_outcome(if file_success {
            telemetry::FileOutcome::Completed
        } else {
            telemetry::FileOutcome::Failed
        });

        record_counts.insert(data_type.to_string(), total_count);
        skipped_line_counts.insert(data_type.to_string(), skipped_lines);
        if file_success {
            info!("✅ Completed MusicBrainz {} extraction: {} records, {} line(s) skipped", data_type, total_count, skipped_lines);
        } else {
            error!(
                "❌ MusicBrainz {} extraction failed: {} of {} records published, {} line(s) skipped",
                data_type, published, total_count, skipped_lines
            );
        }
    }

    // Hold the whole version to the floor once more before announcing it. extraction_complete
    // goes to every MusicBrainz exchange, so a type with no count at all (no dump file) is as
    // empty as one with 0 records, and a type completed in an earlier session, by a build
    // that had no floor, is checked here too.
    if success {
        let mut sm = state_marker.lock().await;
        for data_type in DataType::musicbrainz() {
            let count = record_counts.get(data_type.as_str()).copied().unwrap_or(0);
            match floor.check(data_type.as_str(), data_type, count) {
                CountVerdict::Pass => {}
                CountVerdict::Accepted(reason) => warn!("⚠️ Announcing MusicBrainz version {} below the record floor — {}", version, reason),
                CountVerdict::Refused(reason) => {
                    error!("❌ Refusing extraction_complete for MusicBrainz version {} — {}", version, reason);
                    sm.record_processing_error(reason.clone());
                    state.write().await.record_error(reason);
                    success = false;
                }
            }
        }
    }

    // Send extraction_complete to MusicBrainz exchanges only (no masters) — only if all succeeded
    if success {
        let mb_types = DataType::musicbrainz();
        let announced = CompletedCounts { version: version.clone(), completed_at: chrono::Utc::now(), record_counts: record_counts.clone() };
        // Sent again to every exchange after an outage: a consumer that already has it treats a
        // second one for the same version as a duplicate.
        let delivery = deliver_through_outage("extraction_complete", config.broker_outage_limit, &outage_clock, shutdown, || {
            mq.send_extraction_complete(&version, processing_started_at, record_counts.clone(), skipped_line_counts.clone(), &mb_types)
        })
        .await;
        if let Ok(Delivery::Stopped) = delivery {
            warn!("🛑 Shutdown requested while sending extraction_complete for MusicBrainz version {}, which is not sent", version);
            success = false;
            stopped = true;
        } else if let Err(e) = delivery {
            error!("❌ Failed to send extraction_complete: {:#}", e);
            telemetry::record_error(telemetry::Stage::Publish);
            let message = format!("extraction_complete for version {version} was not confirmed: {e:#}");
            state_marker.lock().await.record_publishing_error(message.clone());
            state.write().await.record_error(message);
            success = false;
        } else if let Err(e) = announced.save(&config.musicbrainz_root).await {
            // The next version is held to these counts. Leave this one unfinished so the next
            // run announces it again and retries the save, instead of comparing the next
            // version with an older baseline.
            error!("❌ Failed to save the record counts of MusicBrainz version {}: {:#}", version, e);
            let message = format!("saving the announced record counts failed: {e:#}");
            state_marker.lock().await.record_processing_error(message.clone());
            state.write().await.record_error(message);
            success = false;
        }
    } else if stopped {
        warn!(
            "🛑 Not sending extraction_complete for MusicBrainz version {}: the run was stopped by shutdown before every file was published",
            version
        );
    } else {
        error!("❌ Skipping extraction_complete broadcast — processing had failures");
    }

    // Finalize state marker
    {
        let mut sm = state_marker.lock().await;
        if success {
            sm.complete_processing();
            sm.complete_extraction();
            sm.save(&marker_path).await?;
            info!("✅ MusicBrainz processing completed: version {}", version);
            // The version is fully processed and announced: the older dumps are dead weight.
            let root = config.musicbrainz_root.clone();
            let (current, keep) = (version.clone(), config.keep_versions);
            if let Err(e) = tokio::task::spawn_blocking(move || downloader::prune_old_versions(&root, &current, keep)).await {
                warn!("⚠️ Pruning old MusicBrainz dump versions failed: {e:#}");
            }
        } else if stopped {
            sm.save(&marker_path).await?;
            warn!("🛑 MusicBrainz processing of version {} stopped by shutdown — state marker saved; the next start resumes the version", version);
        } else {
            sm.save(&marker_path).await?;
            error!("❌ MusicBrainz processing finished with errors — not marking complete");
        }
    }

    {
        let mut s = state.write().await;
        s.extraction_status = if success { ExtractionStatus::Completed } else { ExtractionStatus::Failed };
    }

    Ok(success)
}

/// [`jsonl_parser::survey_mb_jsonl_file`] on a blocking thread. The outer `Result` is the
/// thread's (a panic), the inner one the survey's.
async fn survey_on_blocking_thread(
    path: PathBuf,
    data_type: DataType,
    build_discogs_map: bool,
    shutdown: &CancellationToken,
) -> Result<Result<jsonl_parser::Survey>> {
    let shutdown = shutdown.clone();
    Ok(tokio::task::spawn_blocking(move || jsonl_parser::survey_mb_jsonl_file(&path, data_type, build_discogs_map, &shutdown)).await?)
}

/// Hold what a file holds to `MUSICBRAINZ_MAX_SKIPPED_LINES`, then to the record floor. A
/// skipped line is a record that is never published; past the limit the file is not extracted,
/// because announcing it complete would let a downstream stale-row purge delete the rows those
/// lines should have refreshed. A file that holds no records, or far fewer than the last
/// completed version, is refused for the same reason.
fn judge_file(
    file_name: &str,
    data_type: DataType,
    summary: &jsonl_parser::ParseSummary,
    max_skipped_lines: u64,
    floor: &RecordFloor,
) -> CountVerdict {
    if summary.skipped_lines > max_skipped_lines {
        return CountVerdict::Refused(format!(
            "{}: {} line(s) that cannot be published (first line number(s): {:?}), more than MUSICBRAINZ_MAX_SKIPPED_LINES={}",
            file_name, summary.skipped_lines, summary.first_skipped_lines, max_skipped_lines
        ));
    }
    floor.check(file_name, data_type, summary.records)
}

/// One dump file to publish, and what publishing it reports to.
struct FileJob<'a> {
    config: &'a ExtractorConfig,
    state: &'a Arc<RwLock<ExtractorState>>,
    state_marker: &'a Arc<tokio::sync::Mutex<StateMarker>>,
    marker_path: &'a std::path::Path,
    file_name: &'a str,
    file_path: &'a std::path::Path,
    data_type: DataType,
    version: &'a str,
    /// The artist pass's MBID→Discogs ID map, for the artist file only.
    discogs_map: Option<HashMap<String, i64>>,
    mq: &'a Arc<dyn MessagePublisher>,
    /// The file's `extract` span, which the parse and publish spans hang off.
    extract_span: &'a tracing::Span,
    /// Cancelled on SIGTERM or Ctrl+C: publishing stops between batches.
    shutdown: &'a CancellationToken,
    /// The run's broker outage clock.
    outage_clock: &'a OutageClock,
}

/// Publish every record of one dump file: blocking JSONL parser -> async batcher -> async
/// publisher. Returns what the parser read, whether every stage succeeded, and, when the file
/// could not be read, why. Failures are already logged and recorded.
async fn publish_file(job: FileJob<'_>) -> (jsonl_parser::ParseSummary, bool, Option<String>) {
    let FileJob {
        config,
        state,
        state_marker,
        marker_path,
        file_name,
        file_path,
        data_type,
        version,
        discogs_map,
        mq,
        extract_span,
        shutdown,
        outage_clock,
    } = job;

    // Create channel for parser -> batcher -> publisher pipeline
    let (parse_sender, parse_receiver) = mpsc::channel::<DataMessage>(config.queue_size);
    let (batch_sender, batch_receiver) = mpsc::channel::<Vec<DataMessage>>(100);

    // Built here, while the root span is in scope, so it becomes its child; then entered
    // INSIDE the closure, which is where the parse actually runs — `spawn_blocking` does
    // not carry the current span across the thread boundary any more than `spawn` does.
    let parse_span = extract_span.in_scope(telemetry::parse_span);
    let parser_path = file_path.to_path_buf();
    let parser_version = version.to_string();
    let progress_interval = config.progress_log_interval as u64;
    let parser_handle = tokio::task::spawn_blocking(move || {
        let _entered = parse_span.enter();
        jsonl_parser::parse_mb_jsonl_file(&parser_path, data_type, parse_sender, discogs_map.as_ref(), &parser_version, progress_interval)
    });

    // Spawn batcher — share the same state_marker Arc across all iterations
    let batcher_config = BatcherConfig {
        batch_size: config.batch_size,
        data_type,
        state: state.clone(),
        state_marker: state_marker.clone(),
        marker_path: marker_path.to_path_buf(),
        file_name: file_name.to_string(),
        state_save_interval: config.state_save_interval,
        shutdown: shutdown.clone(),
    };
    let batcher_handle = tokio::spawn(async move { message_batcher(parse_receiver, batch_sender, batcher_config).await });

    // Spawn publisher
    let pub_mq = mq.clone();
    let publisher_config = PublisherConfig {
        data_type,
        state: state.clone(),
        state_marker: state_marker.clone(),
        marker_path: marker_path.to_path_buf(),
        file_name: file_name.to_string(),
        state_save_interval: config.state_save_interval,
        shutdown: shutdown.clone(),
        outage_limit: config.broker_outage_limit,
        outage_clock: outage_clock.clone(),
    };
    // The publisher task runs under the root span so each batch's PRODUCER span is a
    // child of this file's `extract`, not a detached root.
    let publish_parent = extract_span.clone();
    let publisher_handle = tokio::spawn(async move { message_publisher(batch_receiver, pub_mq, publisher_config).await }.instrument(publish_parent));

    // Wait for all stages — use per-file success flag to avoid cross-file bleed
    let mut file_success = true;

    // The parser fails only when it cannot read the file: it is missing, or its xz stream
    // is cut short or corrupt. Lines it cannot parse are skipped and counted, not errors.
    let mut read_error = None;
    let parse_summary = match parser_handle.await {
        Ok(Ok(summary)) => summary,
        Ok(Err(e)) => {
            error!("❌ MusicBrainz parser failed for {}: {:#}", data_type, e);
            telemetry::record_error(telemetry::Stage::Parse);
            record_file_error(state, state_marker, format!("{file_name}: reading the file failed: {e:#}")).await;
            file_success = false;
            read_error = Some(format!("{e:#}"));
            jsonl_parser::ParseSummary::default()
        }
        Err(e) => {
            error!("❌ MusicBrainz parser task panicked for {}: {:#}", data_type, e);
            telemetry::record_error(telemetry::Stage::Parse);
            record_file_error(state, state_marker, format!("{file_name}: the parser task panicked: {e:#}")).await;
            file_success = false;
            jsonl_parser::ParseSummary::default()
        }
    };

    let batcher_error = match batcher_handle.await {
        Ok(Ok(())) => None,
        Ok(Err(e)) => {
            error!("❌ MusicBrainz batcher failed for {}: {:#}", data_type, e);
            Some(format!("{file_name}: batching failed: {e:#}"))
        }
        Err(e) => {
            error!("❌ MusicBrainz batcher task panicked for {}: {:#}", data_type, e);
            Some(format!("{file_name}: the batcher task panicked: {e:#}"))
        }
    };

    let publisher_failed = match publisher_handle.await {
        Ok(Ok(())) => false,
        Ok(Err(e)) => {
            // Already counted and recorded by the publisher, with what the broker confirmed.
            error!("❌ MusicBrainz publisher failed for {}: {:#}", data_type, e);
            true
        }
        Err(e) => {
            error!("❌ MusicBrainz publisher task panicked for {}: {:#}", data_type, e);
            telemetry::record_error(telemetry::Stage::Publish);
            record_file_error(state, state_marker, format!("{file_name}: the publisher task panicked: {e:#}")).await;
            true
        }
    };
    // A batcher fails on its own only when it cannot hand a batch on; once the publisher
    // has failed that is the publisher's error, already counted, not a second one.
    if let Some(message) = batcher_error {
        if !publisher_failed {
            record_file_error(state, state_marker, message).await;
        }
        file_success = false;
    }
    if publisher_failed {
        file_success = false;
    }
    (parse_summary, file_success, read_error)
}

/// Leave a file a shutdown cut short as it is: `in_progress` in the state marker, with the records
/// read and confirmed so far saved, no error recorded and nothing announced. The next start reads
/// the file and sends it again from its first record: the marker keeps counts, not a position in
/// the file. Consumers treat a record they already hold as a no-op.
async fn record_stopped_file(
    state: &RwLock<ExtractorState>,
    state_marker: &tokio::sync::Mutex<StateMarker>,
    marker_path: &std::path::Path,
    data_type: DataType,
    file_name: &str,
    read: u64,
    confirmed: u64,
) -> Result<()> {
    {
        let mut sm = state_marker.lock().await;
        sm.update_file_records(file_name, read);
        sm.save(marker_path).await?;
    }
    state.write().await.active_connections.remove(&data_type);
    warn!(
        "🛑 Stopped MusicBrainz {} extraction by shutdown: {} of {} records read were confirmed by the broker. State marker saved; the next start sends {} again from its first record",
        data_type, confirmed, read, file_name
    );
    Ok(())
}

/// Count a failure while processing a file: on `/health` (`errors`) and `/metrics`
/// (`error_count`), and in the state marker's `processing_phase.errors`.
async fn record_file_error(state: &RwLock<ExtractorState>, state_marker: &tokio::sync::Mutex<StateMarker>, message: String) {
    state_marker.lock().await.record_processing_error(message.clone());
    state.write().await.record_error(message);
}

/// Record a successful download pass in `marker`: every file it wrote, with the checksum of the
/// bytes written, and the download phase as completed.
///
/// Returns `true` when a file was downloaded again with bytes other than the ones a completed
/// processing status was computed from, which re-queues that file (see
/// [`StateMarker::file_bytes_verified`]).
fn record_download_pass(marker: &mut StateMarker, files_total: usize, fetched: &[downloader::VerifiedDumpFile]) -> bool {
    if fetched.is_empty() && marker.download_phase.status == PhaseStatus::Completed {
        return false;
    }
    marker.start_download(files_total);
    let mut requeued = false;
    for file in fetched {
        marker.file_downloaded(&file.file_name, file.bytes);
        requeued |= marker.file_bytes_verified(&file.file_name, &file.sha256);
    }
    marker.complete_download();
    requeued
}

/// A local dump file that cannot be trusted, and why.
struct DamagedFile {
    data_type: DataType,
    path: PathBuf,
    reason: String,
}

/// Hash every file in `files` and compare it with the checksum the marker recorded for it when
/// it was downloaded. Returns the files that no longer match, or that cannot be read at all.
///
/// A file with no recorded checksum was downloaded by a build that recorded none. Its current
/// bytes are recorded instead, so any later change to them is caught; if they are already
/// damaged, reading them fails and the file is replaced then.
///
/// Fails with [`downloader::DownloadInterrupted`] when shutdown is requested part-way through.
async fn verify_dump_files(files: &[(DataType, PathBuf)], marker: &mut StateMarker, shutdown: &CancellationToken) -> Result<Vec<DamagedFile>> {
    let mut damaged = Vec::new();
    for (data_type, path) in files {
        let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("unknown").to_string();
        info!("🔍 Verifying the checksum of MusicBrainz dump file {}...", file_name);
        let hashed = {
            let path = path.clone();
            let shutdown = shutdown.clone();
            tokio::task::spawn_blocking(move || downloader::sha256_file(&path, &shutdown)).await?
        };
        let (actual, bytes) = match hashed {
            Ok(hashed) => hashed,
            Err(e) if e.is::<downloader::DownloadInterrupted>() => return Err(e),
            Err(e) => {
                damaged.push(DamagedFile { data_type: *data_type, path: path.clone(), reason: format!("{e:#}") });
                continue;
            }
        };
        match marker.recorded_checksum(&file_name) {
            Some(expected) if expected == actual => info!("✅ {} matches the checksum recorded when it was downloaded", file_name),
            Some(expected) => {
                let reason = format!("{file_name} does not match the checksum recorded when it was downloaded (expected {expected}, found {actual})");
                damaged.push(DamagedFile { data_type: *data_type, path: path.clone(), reason });
            }
            None => {
                warn!("⚠️ {} has no recorded checksum (it predates checksum tracking); recording the bytes on disk, {}", file_name, actual);
                marker.file_downloaded(&file_name, bytes);
                marker.file_bytes_verified(&file_name, &actual);
            }
        }
    }
    Ok(damaged)
}

/// Replaces damaged local dump files of one version with freshly downloaded, verified ones.
struct Repair<'a> {
    downloader: &'a downloader::MbDownloader,
    version: &'a str,
    versioned_root: &'a std::path::Path,
    marker_path: &'a std::path::Path,
    shutdown: &'a CancellationToken,
}

impl Repair<'_> {
    /// Delete every file in `damaged`, download those entities again, record their new
    /// checksums in `marker`, and return the dump files of the version as they now are.
    ///
    /// The marker is saved with the download phase in progress before the download starts, and
    /// as failed if it fails, so a crash or failure here is seen by the next run's
    /// [`StateMarker::should_process`].
    async fn replace(&self, damaged: &[DamagedFile], marker: &mut StateMarker, files_total: usize) -> Result<HashMap<DataType, PathBuf>> {
        for file in damaged {
            error!("❌ MusicBrainz {} dump file cannot be trusted: {} — deleting it and downloading it again", file.data_type, file.reason);
            match tokio::fs::remove_file(&file.path).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e).with_context(|| format!("Failed to delete the damaged dump file {:?}", file.path)),
            }
            if let Some(file_name) = file.path.file_name().and_then(|n| n.to_str()) {
                marker.forget_download(file_name);
            }
        }

        marker.start_download(files_total);
        marker.save(self.marker_path).await?;
        let downloaded = match self.downloader.download_version(self.version).await {
            Ok(downloaded) => downloaded,
            Err(e) => {
                if !self.shutdown.is_cancelled() {
                    marker.fail_download(format!("downloading damaged dump files again failed: {e:#}"));
                }
                marker.save(self.marker_path).await?;
                return Err(e);
            }
        };
        for file in downloaded.fetched() {
            marker.file_downloaded(&file.file_name, file.bytes);
            marker.file_bytes_verified(&file.file_name, &file.sha256);
        }
        marker.complete_download();
        marker.save(self.marker_path).await?;
        downloader::discover_mb_dump_files(self.versioned_root)
    }
}

/// The dump files in the fixed order of `DataType::musicbrainz()`: artists, labels, release
/// groups, then releases. Releases reference release groups (and artists and labels), so a
/// consumer must have seen the entities they point at first. `discover_mb_dump_files` returns a
/// `HashMap`, whose iteration order changes from run to run, so it is never iterated directly.
fn processing_order(dump_files: &HashMap<DataType, PathBuf>) -> Vec<(DataType, PathBuf)> {
    DataType::musicbrainz().into_iter().filter_map(|dt| dump_files.get(&dt).map(|path| (dt, path.clone()))).collect()
}

#[cfg(test)]
#[path = "tests/pipeline_tests.rs"]
mod tests;
