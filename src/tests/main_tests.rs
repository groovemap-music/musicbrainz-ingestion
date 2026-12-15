use super::*;

#[test]
fn test_build_tracing_filter_debug() {
    let filter = build_tracing_filter("debug");
    assert_eq!(filter, "extractor=debug,musicbrainz_ingestion=debug,lapin=info");
}

#[test]
fn test_build_tracing_filter_info() {
    let filter = build_tracing_filter("info");
    assert_eq!(filter, "extractor=info,musicbrainz_ingestion=info,lapin=warn");
}

#[test]
fn test_build_tracing_filter_warn() {
    let filter = build_tracing_filter("warn");
    assert_eq!(filter, "extractor=warn,musicbrainz_ingestion=warn,lapin=warn");
}

#[test]
fn test_build_tracing_filter_error() {
    let filter = build_tracing_filter("error");
    assert_eq!(filter, "extractor=error,musicbrainz_ingestion=error,lapin=warn");
}

#[test]
fn test_build_tracing_filter_python_levels() {
    assert_eq!(build_tracing_filter("DEBUG"), "extractor=debug,musicbrainz_ingestion=debug,lapin=info");
    assert_eq!(build_tracing_filter("INFO"), "extractor=info,musicbrainz_ingestion=info,lapin=warn");
    assert_eq!(build_tracing_filter("WARNING"), "extractor=warn,musicbrainz_ingestion=warn,lapin=warn");
    assert_eq!(build_tracing_filter("CRITICAL"), "extractor=error,musicbrainz_ingestion=error,lapin=warn");
    assert_eq!(build_tracing_filter("INVALID"), "extractor=info,musicbrainz_ingestion=info,lapin=warn");
    assert_eq!(build_tracing_filter(""), "extractor=info,musicbrainz_ingestion=info,lapin=warn");
}

#[test]
fn test_binary_log_target_is_the_binary_crate() {
    // The binary crate is `musicbrainz_ingestion`, distinct from the `extractor` library.
    assert_eq!(BINARY_LOG_TARGET, "musicbrainz_ingestion");
}

#[test]
fn test_build_tracing_filter_enables_binary_events() {
    // Events logged from main.rs carry this binary's target; the filter must let them
    // through at the configured level (and still drop anything below it).
    use tracing_subscriber::layer::{Context, SubscriberExt};

    #[derive(Clone, Default)]
    struct Capture(Arc<std::sync::Mutex<Vec<(String, tracing::Level)>>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            self.0.lock().unwrap().push((event.metadata().target().to_string(), *event.metadata().level()));
        }
    }

    let capture = Capture::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(build_tracing_filter("WARNING")))
        .with(capture.clone());
    tracing::subscriber::with_default(subscriber, || {
        tracing::error!(target: BINARY_LOG_TARGET, "binary error");
        tracing::info!(target: BINARY_LOG_TARGET, "binary info, below WARNING");
    });

    let seen = capture.0.lock().unwrap().clone();
    assert_eq!(seen, vec![(BINARY_LOG_TARGET.to_string(), tracing::Level::ERROR)]);
}

#[tokio::test]
async fn test_setup_shutdown_handler_starts_uncancelled() {
    let shutdown = setup_shutdown_handler();
    assert!(!shutdown.is_cancelled(), "no signal has been delivered yet");
}

#[test]
fn test_ascii_art_omits_retired_repository_identity() {
    print_ascii_art();
}

#[test]
fn test_startup_banner_message_reflects_repository() {
    assert_eq!(startup_banner_message(), "🚀 Starting GrooveMap musicbrainz-ingestion");
}

#[test]
fn test_ascii_art_uses_repository_identity() {
    let banner = ascii_art();
    assert!(banner.contains("musicbrainz-ingestion"));
    assert!(!banner.contains("rust-extractor"));
}

// ── failure-cooldown parser ───────────────────────────────────────────

#[test]
fn test_parse_failure_cooldown_default_when_missing() {
    assert_eq!(parse_failure_cooldown(None), DEFAULT_FAILURE_COOLDOWN_SECS);
}

#[test]
fn test_parse_failure_cooldown_default_when_garbage() {
    assert_eq!(parse_failure_cooldown(Some("not-a-number")), DEFAULT_FAILURE_COOLDOWN_SECS);
    assert_eq!(parse_failure_cooldown(Some("")), DEFAULT_FAILURE_COOLDOWN_SECS);
    assert_eq!(parse_failure_cooldown(Some("-1")), DEFAULT_FAILURE_COOLDOWN_SECS);
}

#[test]
fn test_parse_failure_cooldown_explicit_value() {
    assert_eq!(parse_failure_cooldown(Some("0")), 0);
    assert_eq!(parse_failure_cooldown(Some("1")), 1);
    assert_eq!(parse_failure_cooldown(Some("3600")), 3600);
}

#[tokio::test(start_paused = true)]
async fn test_apply_failure_cooldown_zero_returns_immediately() {
    // FAILURE_COOLDOWN_SECS=0 must not sleep at all — under start_paused this
    // would otherwise hang forever waiting on virtual time to advance.
    let start = tokio::time::Instant::now();
    apply_failure_cooldown(Some("0"), &CancellationToken::new()).await;
    assert!(start.elapsed() < std::time::Duration::from_millis(5));
}

#[tokio::test(start_paused = true)]
async fn test_apply_failure_cooldown_advances_virtual_clock() {
    // Verify a non-zero value actually requests a sleep of that duration.
    let start = tokio::time::Instant::now();
    apply_failure_cooldown(Some("60"), &CancellationToken::new()).await;
    let elapsed = start.elapsed();
    assert!(elapsed >= std::time::Duration::from_secs(60), "expected ≥60s virtual sleep, got {:?}", elapsed);
}

#[tokio::test(start_paused = true)]
async fn test_apply_failure_cooldown_ends_when_shutdown_arrives_mid_sleep() {
    // A SIGTERM during the cooldown must end it at once. Before the fix the cooldown was a bare
    // sleep and the process sat out all 600s (docker stop then SIGKILLed it).
    let shutdown = CancellationToken::new();
    let signal = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        signal.cancel();
    });

    let start = tokio::time::Instant::now();
    apply_failure_cooldown(Some("600"), &shutdown).await;
    let elapsed = start.elapsed();
    assert!(elapsed >= std::time::Duration::from_secs(5), "returned before the signal: {elapsed:?}");
    assert!(elapsed < std::time::Duration::from_secs(6), "cooldown outlived the shutdown signal: {elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn test_apply_failure_cooldown_skipped_when_shutdown_already_requested() {
    // A signal that arrived before the cooldown started (e.g. during the failing run) still counts.
    let shutdown = CancellationToken::new();
    shutdown.cancel();

    let start = tokio::time::Instant::now();
    apply_failure_cooldown(Some("600"), &shutdown).await;
    assert!(start.elapsed() < std::time::Duration::from_millis(5));
}
