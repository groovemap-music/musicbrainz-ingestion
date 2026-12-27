use anyhow::Result;
use clap::Parser;
use extractor::{config::ExtractorConfig, health::HealthServer, logging::EnvironmentJson, musicbrainz, runtime, telemetry};
use std::sync::{Arc, OnceLock};
use tokio::signal;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// GrooveMap catalog ingestion for MusicBrainz.
#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None, after_help = extractor::config::env_help())]
struct Args {
    /// Force reprocess all files
    #[clap(short, long, env = "FORCE_REPROCESS", value_parser = clap::builder::BoolishValueParser::new(), default_value_t = false)]
    force_reprocess: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    // Initialize tracing with LOG_LEVEL environment variable
    // Supports: DEBUG, INFO, WARNING, ERROR, CRITICAL (maps to Rust's trace, debug, info, warn, error)
    let log_level = std::env::var("LOG_LEVEL").unwrap_or_else(|_| "INFO".to_string());
    let filter = build_tracing_filter(&log_level);

    // The traces bootstrap has to run BEFORE the subscriber is installed, because the
    // OpenTelemetry layer it produces is part of that subscriber. It logs nothing that
    // survives this ordering, so the resolved state is reported below instead. Returns None
    // (and never fails startup) when traces are disabled or no endpoint is configured.
    let trace_provider = telemetry::init_traces(telemetry::DEFAULT_SERVICE_NAME);

    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(filter))
        .with(tracing_subscriber::fmt::layer().json().event_format(EnvironmentJson::new(std::env::var("ENVIRONMENT").ok())))
        // `Option<Layer>` is itself a layer: `None` costs nothing per span, so a disabled
        // trace pipeline leaves the logging path exactly as it was.
        .with(trace_provider.as_ref().map(telemetry::trace_layer))
        .init();

    if trace_provider.is_some() {
        info!("🧵 OpenTelemetry traces exporting over OTLP/HTTP-protobuf");
    } else {
        info!("📉 OpenTelemetry traces disabled (no OTLP endpoint, or OTEL_TRACES_EXPORTER=none)");
    }

    // Telemetry bootstrap. Must precede any instrumented code path: the instruments bind
    // once to whatever MeterProvider is global when they are first touched. Returns None
    // (and logs once) when no OTLP endpoint is configured — never fails startup.
    let meter_provider = telemetry::init_metrics(telemetry::DEFAULT_SERVICE_NAME);

    // Load configuration from environment (drop-in replacement for extractor)
    let config = match ExtractorConfig::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!("❌ Configuration error: {:#}", e);
            std::process::exit(1);
        }
    };

    info!("{}", startup_banner_message());

    // Every metric carries `source`; this container extracts exactly one provider, so it is
    // set once here rather than threaded through every call site.
    telemetry::set_source(telemetry::SOURCE_MUSICBRAINZ);

    let config = Arc::new(config);

    // Initialize shared state
    let state = Arc::new(RwLock::new(runtime::ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));

    // Start health server
    let health_server = HealthServer::new(config.health_port, state.clone(), trigger.clone())
        .with_bind(config.health_bind)
        .with_trigger_token(config.trigger_token.clone());
    // Take the port before any work starts: a taken port is a configuration error, and a service
    // that runs without /health or /trigger would only fail its health check forever.
    let health_listener = match health_server.bind().await {
        Ok(listener) => listener,
        Err(e) => {
            error!("❌ {:#}", e);
            telemetry::shutdown_metrics(meter_provider).await;
            telemetry::shutdown_traces(trace_provider).await;
            std::process::exit(1);
        }
    };
    let health_handle = tokio::spawn(async move {
        if let Err(e) = health_server.serve(health_listener).await {
            error!("❌ Health server error: {:#}", e);
        }
    });

    // Set up signal handlers
    let (shutdown, shutdown_signal) = setup_shutdown_handler();

    // Create factory for message queue connections
    let mq_factory: Arc<dyn runtime::MessageQueueFactory> = Arc::new(runtime::DefaultMessageQueueFactory);

    let extraction_result =
        musicbrainz::run_musicbrainz_loop(config.clone(), state.clone(), shutdown.clone(), args.force_reprocess, mq_factory, trigger.clone()).await;

    // Cleanup
    info!("🛑 Shutting down musicbrainz-ingestion...");

    // Flush the final metric export and the last spans before the process goes away, on
    // BOTH exit paths — the failure path below ends in process::exit, which runs no
    // destructors.
    telemetry::shutdown_metrics(meter_provider).await;
    telemetry::shutdown_traces(trace_provider).await;

    match extraction_result {
        Ok(musicbrainz::LoopEnd::Interrupted) => {
            health_handle.abort();
            // The run was cut short, so the exit status says so: 128 + the signal's number, as if
            // the signal had ended the process, but only after the state marker was saved.
            let (name, code) = shutdown_signal.get().copied().unwrap_or(("shutdown signal", 143));
            warn!("🛑 musicbrainz-ingestion stopped by {} before the run finished; state marker saved, exiting with status {}", name, code);
            std::process::exit(code);
        }
        Ok(musicbrainz::LoopEnd::Idle) => {
            health_handle.abort();
            info!("✅ musicbrainz-ingestion service shutdown complete");
            Ok(())
        }
        Err(e) => {
            error!("❌ musicbrainz-ingestion failed: {:#}", e);
            // Sleep before exiting so docker-compose's `restart: on-failure`
            // policy can't flap us through a rate-limit window. The polite
            // client already absorbs single Retry-After cooldowns up to the
            // configured limit (30 minutes by default);
            // this cooldown is a backstop for the residual case where the
            // failure cause is something the client can't retry past
            // (cap exceeded, network error, etc.).
            //
            // The health server stays up through the cooldown, so /health keeps answering and
            // reports `extraction_status: failed` instead of the port going dark for 10 minutes.
            // A SIGTERM or Ctrl+C ends the cooldown at once.
            apply_failure_cooldown(std::env::var("FAILURE_COOLDOWN_SECS").ok().as_deref(), &shutdown).await;
            health_handle.abort();
            std::process::exit(1);
        }
    }
}

/// Default cooldown applied before the extractor exits with a non-zero status.
const DEFAULT_FAILURE_COOLDOWN_SECS: u64 = 600;

/// Parse the `FAILURE_COOLDOWN_SECS` env-var value into a number of seconds.
/// Garbage / missing values fall back to [`DEFAULT_FAILURE_COOLDOWN_SECS`].
/// Pure function — extracted so the env→duration mapping is unit-testable
/// without invoking `process::exit`.
fn parse_failure_cooldown(env_value: Option<&str>) -> u64 {
    env_value.and_then(|s| s.parse::<u64>().ok()).unwrap_or(DEFAULT_FAILURE_COOLDOWN_SECS)
}

/// Sleep the configured failure cooldown, if non-zero, before the caller exits. Returns at once
/// when `shutdown` is cancelled, whether the signal arrives during the cooldown or arrived
/// earlier: an operator stop must not wait out a restart-loop guard.
async fn apply_failure_cooldown(env_value: Option<&str>, shutdown: &CancellationToken) {
    let cooldown = parse_failure_cooldown(env_value);
    if cooldown == 0 {
        return;
    }
    if shutdown.is_cancelled() {
        info!("🛑 Shutdown already requested, skipping the {}s failure cooldown", cooldown);
        return;
    }
    error!("😴 Sleeping {}s before exiting to avoid restart-loop flapping (override with FAILURE_COOLDOWN_SECS=0; SIGTERM exits at once)", cooldown);
    tokio::select! {
        _ = tokio::time::sleep(std::time::Duration::from_secs(cooldown)) => {}
        _ = shutdown.cancelled() => {
            info!("🛑 Shutdown requested during the failure cooldown, exiting now");
        }
    }
}

fn startup_banner_message() -> &'static str {
    "🚀 Starting GrooveMap musicbrainz-ingestion"
}

/// Install SIGTERM/SIGINT handling and return the token they cancel, with the name and exit
/// status (`128 + signo`) of the first signal once one has arrived.
///
/// The token is level-triggered: it stays cancelled, so code that only starts waiting after the
/// signal (the failure cooldown, a download that begins later) still sees it. An edge-triggered
/// `Notify::notify_waiters()` here used to wake only whoever was parked at that instant.
///
/// Once tokio installs these handlers the default "terminate" action is gone for the life of the
/// process, so the task keeps listening after the first signal: a second SIGTERM or Ctrl+C exits
/// immediately instead of being swallowed.
fn setup_shutdown_handler() -> (CancellationToken, Arc<OnceLock<(&'static str, i32)>>) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let first_signal = Arc::new(OnceLock::new());
    let received = first_signal.clone();
    // Installed here, not inside the task, so a signal that arrives before the task first runs
    // is already captured.
    let mut signals = ShutdownSignals::install();

    tokio::spawn(async move {
        let (name, code) = signals.next().await;
        info!("🛑 Received {}", name);
        let _ = received.set((name, code));
        token.cancel();

        let (name, code) = signals.next().await;
        warn!("🛑 Received {} again while shutting down, exiting immediately", name);
        std::process::exit(code);
    });

    (shutdown, first_signal)
}

/// The process's SIGINT and SIGTERM listeners, created once so no signal falls between waits.
struct ShutdownSignals {
    #[cfg(unix)]
    interrupt: signal::unix::Signal,
    #[cfg(unix)]
    terminate: signal::unix::Signal,
}

impl ShutdownSignals {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use signal::unix::{SignalKind, signal as unix_signal};
            Self {
                interrupt: unix_signal(SignalKind::interrupt()).expect("failed to install SIGINT handler"),
                terminate: unix_signal(SignalKind::terminate()).expect("failed to install SIGTERM handler"),
            }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }

    /// Wait for the next SIGINT or SIGTERM; returns its name and the conventional `128 + signo`
    /// exit status.
    async fn next(&mut self) -> (&'static str, i32) {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.interrupt.recv() => ("SIGINT (Ctrl+C)", 130),
                _ = self.terminate.recv() => ("SIGTERM", 143),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = signal::ctrl_c().await;
            ("shutdown signal", 130)
        }
    }
}

/// Tracing target of this binary's own events (`main.rs`). The binary is a separate crate from
/// the `extractor` library, so its events carry this target, not `extractor`, and the filter
/// has to enable it by name or every line logged here is dropped.
const BINARY_LOG_TARGET: &str = module_path!();

/// Build tracing filter string from Python-style log level.
///
/// Enables the library (`extractor`) and this binary ([`BINARY_LOG_TARGET`]) at the requested
/// level, and `lapin` one notch quieter.
fn build_tracing_filter(log_level: &str) -> String {
    let rust_level = match log_level.to_uppercase().as_str() {
        "DEBUG" => "debug",
        "INFO" => "info",
        "WARNING" | "WARN" => "warn",
        "ERROR" => "error",
        "CRITICAL" => "error",
        _ => "info",
    };
    let lapin_level = if rust_level == "debug" { "info" } else { "warn" };
    format!("extractor={rust_level},{BINARY_LOG_TARGET}={rust_level},lapin={lapin_level}")
}

#[cfg(test)]
#[path = "tests/main_tests.rs"]
mod tests;

// The same capture helper the library's tests use.
#[cfg(test)]
#[path = "test_logging.rs"]
mod test_logging;
