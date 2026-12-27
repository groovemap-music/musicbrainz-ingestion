use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::time::Duration;
use tracing::warn;

use crate::generated::catalog_contract::DEFAULT_EXCHANGE_PREFIX;

/// The default of `MUSICBRAINZ_MAX_RECORD_DROP_PERCENT`.
pub const DEFAULT_MAX_RECORD_DROP_PERCENT: u64 = 10;

/// The MetaBrainz JSON dump index, the default of `MUSICBRAINZ_DUMP_URL`.
pub const DEFAULT_DUMP_URL: &str = "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps/";

/// How many dump versions stay on disk once a version has been processed.
pub const DEFAULT_KEEP_VERSIONS: usize = 1;

/// The default of `RABBITMQ_OUTAGE_LIMIT_SECS`: how long a run waits for the broker to take
/// messages again before it fails. Ten minutes rides out a broker restart or upgrade and a short
/// resource alarm.
pub const DEFAULT_BROKER_OUTAGE_LIMIT: Duration = Duration::from_secs(10 * 60);

/// The default of `RABBITMQ_BINDING_WAIT_SECS`: long enough for a stack that starts the producer
/// before its consumers to bring them up.
pub const DEFAULT_BINDING_WAIT: Duration = Duration::from_secs(300);

/// How long the service waits before retrying a run that failed, by consecutive failure: minutes
/// at first, which outlasts a broker restart or a confirm timeout, then hours, for a longer
/// outage. Every failure after the last keeps the last delay.
pub const DEFAULT_RETRY_DELAYS: [Duration; 5] = [
    Duration::from_secs(5 * 60),
    Duration::from_secs(15 * 60),
    Duration::from_secs(60 * 60),
    Duration::from_secs(3 * 60 * 60),
    Duration::from_secs(6 * 60 * 60),
];

/// One environment variable the binary reads: the single description `--help` and the README
/// table are written from, kept next to the code that reads them.
#[derive(Debug, Clone, Copy)]
pub struct EnvSetting {
    pub name: &'static str,
    pub default: &'static str,
    pub help: &'static str,
}

const fn setting(name: &'static str, default: &'static str, help: &'static str) -> EnvSetting {
    EnvSetting { name, default, help }
}

/// Every environment variable the binary reads. `--help` lists exactly these, and
/// `tests/help_test.rs` fails when the source reads a variable that is missing here.
pub const ENV_SETTINGS: &[EnvSetting] = &[
    setting("RABBITMQ_HOST", "rabbitmq", "Broker host."),
    setting("RABBITMQ_PORT", "5672", "Broker port."),
    setting(
        "RABBITMQ_MANAGEMENT_PORT",
        "15672",
        "Port of the broker's management API, which the producer asks, before it downloads anything, whether a queue is bound to each exchange. If the API cannot be reached or read, the check is skipped.",
    ),
    setting(
        "RABBITMQ_BINDING_WAIT_SECS",
        "300",
        "Seconds a run waits, before it downloads, for a queue to be bound to each exchange it will publish to, so a first start of the whole stack can bring its consumers up after the producer. A whole number; 0 checks once.",
    ),
    setting("RABBITMQ_USERNAME", "groovemap", "Broker user. RABBITMQ_USERNAME_FILE reads it from a file."),
    setting("RABBITMQ_PASSWORD", "groovemap", "Broker password. RABBITMQ_PASSWORD_FILE reads it from a file."),
    setting(
        "RABBITMQ_OUTAGE_LIMIT_SECS",
        "600",
        "Seconds a run keeps retrying, with backoff, while the broker takes no messages, before it fails. A whole number; any other value stops startup.",
    ),
    setting("MUSICBRAINZ_ROOT", "/musicbrainz-data", "Where dumps and state markers are stored."),
    setting(
        "MUSICBRAINZ_DUMP_URL",
        DEFAULT_DUMP_URL,
        "Source of the MusicBrainz JSON dumps: an http(s) URL of the index. A trailing slash is optional.",
    ),
    setting("MUSICBRAINZ_EXCHANGE_PREFIX", "groovemap-musicbrainz", "Prefix of the RabbitMQ exchange names."),
    setting("PERIODIC_CHECK_DAYS", "15", "Days between checks for a new dump (at least 1)."),
    setting(
        "MUSICBRAINZ_KEEP_VERSIONS",
        "1",
        "Dump versions kept on disk once one is processed. A whole number of 1 or more; any other value stops startup.",
    ),
    setting("FORCE_REPROCESS", "false", "Reprocess the selected version; same as --force-reprocess."),
    setting("HEALTH_PORT", "8000", "Port of the HTTP control server."),
    setting("HEALTH_BIND", "127.0.0.1", "Address the control server listens on (the image sets 0.0.0.0)."),
    setting("TRIGGER_TOKEN", "unset", "Bearer token POST /trigger requires; TRIGGER_TOKEN_FILE reads it from a file. Unset disables /trigger."),
    setting("BATCH_SIZE", "100", "Records per AMQP batch."),
    setting("QUEUE_SIZE", "5000", "Internal queue size."),
    setting("PROGRESS_LOG_INTERVAL", "100000", "Records between progress log lines while parsing a dump file (a positive integer)."),
    setting("STATE_SAVE_INTERVAL", "5000", "Records between state-marker checkpoints."),
    setting("MUSICBRAINZ_MAX_SKIPPED_LINES", "0", "Dump lines that cannot be published a file may have and still count as extracted."),
    setting(
        "MUSICBRAINZ_MAX_RECORD_DROP_PERCENT",
        "10",
        "Percent an entity type's record count may fall below the last completed version's (at most 100).",
    ),
    setting("MUSICBRAINZ_ACCEPT_RECORD_COUNTS", "unset", "One dump version whose low record counts the operator accepts."),
    setting(
        "MUSICBRAINZ_XZ_THREADS",
        "min(CPU count, 6)",
        "Threads for the xz re-encode of a dump file, 1 to 64; anything else is ignored with a warning.",
    ),
    setting("LOG_LEVEL", "INFO", "DEBUG, INFO, WARNING (or WARN), ERROR or CRITICAL, case-insensitive."),
    setting("FAILURE_COOLDOWN_SECS", "600", "Seconds to sleep before exiting after a failed run; 0 disables."),
    setting("ENVIRONMENT", "development", "Value of the `environment` field of every log line."),
    setting("OTEL_EXPORTER_OTLP_ENDPOINT", "unset", "Collector base URL; unset disables metrics and traces."),
    setting("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "unset", "Per-signal override of the metrics endpoint."),
    setting("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "unset", "Per-signal override of the traces endpoint."),
    setting("OTEL_METRICS_EXPORTER", "otlp", "`none` disables metrics export."),
    setting("OTEL_TRACES_EXPORTER", "otlp", "`none` disables span export."),
    setting("OTEL_METRIC_EXPORT_INTERVAL", "60000", "Metric export period in milliseconds."),
    setting("OTEL_SERVICE_NAME", "musicbrainz-ingestion", "The service.name resource attribute."),
    setting("OTEL_RESOURCE_ATTRIBUTES", "unset", "Extra resource attributes, key=value pairs."),
    setting("OTEL_TRACES_SAMPLER", "parentbased_traceidratio", "Trace sampler name."),
    setting("OTEL_TRACES_SAMPLER_ARG", "1.0", "Sampling ratio, 0.0 to 1.0."),
];

/// The `--help` section listing [`ENV_SETTINGS`], one variable per entry with its default.
pub fn env_help() -> String {
    let mut out = String::from("Environment variables:\n");
    for s in ENV_SETTINGS {
        out.push_str(&format!("  {}  (default: {})\n      {}\n", s.name, s.default, s.help));
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractorConfig {
    pub amqp_connection: String,
    pub periodic_check_days: u64,
    /// Port of the broker's management API (`RABBITMQ_MANAGEMENT_PORT`), asked for the bindings.
    pub rabbitmq_management_port: u16,
    /// How long a run waits for each exchange it publishes to to get a bound queue
    /// (`RABBITMQ_BINDING_WAIT_SECS`) before it fails, still before the download.
    pub binding_wait: Duration,
    pub health_port: u16,
    /// The address the control server listens on (`HEALTH_BIND`, default loopback). The image
    /// sets `0.0.0.0` so a published port reaches it; publish that port on loopback or behind a
    /// trusted proxy.
    pub health_bind: IpAddr,
    /// The bearer token `POST /trigger` requires (`TRIGGER_TOKEN` or `TRIGGER_TOKEN_FILE`).
    /// Unset, `/trigger` is disabled.
    pub trigger_token: Option<String>,
    pub batch_size: usize,
    pub queue_size: usize,
    pub progress_log_interval: usize,
    pub state_save_interval: usize,
    pub musicbrainz_root: PathBuf,
    pub musicbrainz_exchange_prefix: String,
    pub musicbrainz_dump_url: String,
    /// The most unparsable lines one dump file may have and still count as extracted
    /// (`MUSICBRAINZ_MAX_SKIPPED_LINES`). A file with more is failed: no `file_complete`, not
    /// marked done, and no `extraction_complete`, so a downstream purge never treats the lost
    /// records as deleted. The default, 0, fails a file on its first bad line.
    pub max_skipped_lines: u64,
    /// How far, in percent, an entity type's record count may fall below the count of the last
    /// completed version and still be announced (`MUSICBRAINZ_MAX_RECORD_DROP_PERCENT`, default
    /// 10, at most 100). A larger drop refuses `file_complete` and `extraction_complete`, as an
    /// empty type always does, because a consumer purges the rows a completed version lacks.
    pub max_record_drop_percent: u64,
    /// The one dump version whose low record counts the operator accepts
    /// (`MUSICBRAINZ_ACCEPT_RECORD_COUNTS`). It names a version so that it cannot stay
    /// switched on for the next dump.
    pub accept_record_counts_for: Option<String>,
    /// How many dump version directories stay on disk after a version has been processed
    /// (`MUSICBRAINZ_KEEP_VERSIONS`, default 1, at least 1): the newest ones, the version just
    /// processed among them. Older ones are deleted, so the data volume holds one dump (plus
    /// the one being downloaded) instead of growing by a dump with every new version.
    pub keep_versions: usize,
    /// The waits before retrying a failed run, by consecutive failure (see
    /// [`ExtractorConfig::retry_delay`]). Not read from the environment: it is
    /// [`DEFAULT_RETRY_DELAYS`] except in tests.
    pub retry_delays: Vec<Duration>,
    /// How long a run keeps publishing again, with backoff, while the broker takes no messages
    /// (`RABBITMQ_OUTAGE_LIMIT_SECS`, default [`DEFAULT_BROKER_OUTAGE_LIMIT`]): a lost
    /// connection, a nack or a confirm that does not come back. The clock starts at the first
    /// failure and is reset by the next confirmed message; past the limit the file fails.
    /// 0 fails on the first such error.
    pub broker_outage_limit: Duration,
}

/// Records between progress log lines while a dump file is parsed.
pub const DEFAULT_PROGRESS_LOG_INTERVAL: usize = 100_000;

/// Resolve `PROGRESS_LOG_INTERVAL`: unset or blank is the default, anything else a positive integer.
pub(crate) fn resolve_progress_log_interval(value: Option<&str>) -> Result<usize> {
    match parse_setting::<usize>("PROGRESS_LOG_INTERVAL", value, DEFAULT_PROGRESS_LOG_INTERVAL)? {
        0 => anyhow::bail!("PROGRESS_LOG_INTERVAL must be a whole number of 1 or more, got {value:?}"),
        n => Ok(n),
    }
}

impl Default for ExtractorConfig {
    fn default() -> Self {
        Self {
            amqp_connection: build_amqp_url("groovemap", "groovemap", "localhost", "5672"),
            periodic_check_days: 15,
            rabbitmq_management_port: 15672,
            binding_wait: DEFAULT_BINDING_WAIT,
            health_port: 8000,
            health_bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            trigger_token: None,
            batch_size: 100,
            queue_size: 5000,
            progress_log_interval: DEFAULT_PROGRESS_LOG_INTERVAL,
            state_save_interval: 5000,
            musicbrainz_root: PathBuf::from("/musicbrainz-data"),
            musicbrainz_exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
            musicbrainz_dump_url: DEFAULT_DUMP_URL.to_string(),
            max_skipped_lines: 0,
            max_record_drop_percent: DEFAULT_MAX_RECORD_DROP_PERCENT,
            accept_record_counts_for: None,
            keep_versions: DEFAULT_KEEP_VERSIONS,
            retry_delays: DEFAULT_RETRY_DELAYS.to_vec(),
            broker_outage_limit: DEFAULT_BROKER_OUTAGE_LIMIT,
        }
    }
}

/// Read a secret value from a `<VAR>_FILE` path if set, else fall back to the plain `<VAR>`
/// environment variable, then to the provided default.
fn read_secret(env_var: &str, default: &str) -> Result<String> {
    let file_var = format!("{}_FILE", env_var);
    if let Ok(file_path) = std::env::var(&file_var) {
        return std::fs::read_to_string(&file_path)
            .map(|s| s.trim().to_string())
            .with_context(|| format!("Cannot read secret file for {}: {:?}", env_var, file_path));
    }
    Ok(std::env::var(env_var).unwrap_or_else(|_| default.to_string()))
}

/// Build an AMQP connection URL from its component parts, percent-encoding credentials.
/// Validates `MUSICBRAINZ_DUMP_URL` and returns it in the one form the downloader joins dump
/// paths onto: an http or https URL with a host, no query or fragment, and a path ending in
/// exactly one `/`.
pub fn parse_dump_base_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let url = url::Url::parse(trimmed).with_context(|| format!("MUSICBRAINZ_DUMP_URL is not a valid URL: {trimmed:?}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        anyhow::bail!("MUSICBRAINZ_DUMP_URL must be an http or https URL, not {:?}: {trimmed:?}", url.scheme());
    }
    if !url.host_str().is_some_and(|host| !host.is_empty()) {
        anyhow::bail!("MUSICBRAINZ_DUMP_URL has no host: {trimmed:?}");
    }
    if url.query().is_some() {
        anyhow::bail!("MUSICBRAINZ_DUMP_URL must not have a query string: {trimmed:?}");
    }
    if url.fragment().is_some() {
        anyhow::bail!("MUSICBRAINZ_DUMP_URL must not have a fragment: {trimmed:?}");
    }
    Ok(with_single_trailing_slash(trimmed))
}

/// `raw` with its trailing slashes replaced by exactly one, so that a relative path joins onto it
/// as a directory: `.../json-dumps`, `.../json-dumps/` and `.../json-dumps//` all become
/// `.../json-dumps/`.
pub fn with_single_trailing_slash(raw: &str) -> String {
    format!("{}/", raw.trim().trim_end_matches('/'))
}

/// Parse one setting. Unset or blank gives `default`; anything else must parse as `T`, or startup
/// stops with the setting's name and the value as it was set. A typo is never read as the default.
pub(crate) fn parse_setting<T: std::str::FromStr>(name: &str, raw: Option<&str>, default: T) -> Result<T> {
    let Some(value) = raw.map(str::trim).filter(|v| !v.is_empty()) else { return Ok(default) };
    value.parse::<T>().map_err(|_| anyhow::anyhow!("{name} is not a valid value, got {raw:?}"))
}

fn env_setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T> {
    parse_setting(name, std::env::var(name).ok().as_deref(), default)
}

/// Parse `MUSICBRAINZ_KEEP_VERSIONS`. Unset or blank gives the default of 1. Anything else must be
/// a whole number of 1 or more: a typo such as `3x` or `0` is an error, not a silent fallback,
/// because the setting decides what gets deleted. Startup stops before any dump is touched.
fn parse_keep_versions(raw: Option<&str>) -> Result<usize> {
    let Some(value) = raw else { return Ok(DEFAULT_KEEP_VERSIONS) };
    if value.trim().is_empty() {
        return Ok(DEFAULT_KEEP_VERSIONS);
    }
    match value.trim().parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => anyhow::bail!("MUSICBRAINZ_KEEP_VERSIONS must be a whole number of 1 or more, got {:?}", value),
    }
}

/// Parse `RABBITMQ_OUTAGE_LIMIT_SECS`. Unset or blank gives [`DEFAULT_BROKER_OUTAGE_LIMIT`];
/// anything else must be a whole number of seconds, 0 or more. A typo stops startup instead of
/// silently giving a run more or less time to wait for the broker than the operator meant.
pub(crate) fn parse_broker_outage_limit(raw: Option<&str>) -> Result<Duration> {
    let Some(value) = raw.map(str::trim).filter(|v| !v.is_empty()) else { return Ok(DEFAULT_BROKER_OUTAGE_LIMIT) };
    match value.parse::<u64>() {
        Ok(secs) => Ok(Duration::from_secs(secs)),
        Err(_) => anyhow::bail!("RABBITMQ_OUTAGE_LIMIT_SECS must be a whole number of seconds, 0 or more, got {:?}", value),
    }
}

fn build_amqp_url(user: &str, password: &str, host: &str, port: &str) -> String {
    let encoded_user = urlencoding::encode(user);
    let encoded_password = urlencoding::encode(password);
    format!("amqp://{}:{}@{}:{}/%2F", encoded_user, encoded_password, host, port)
}

impl ExtractorConfig {
    /// The time between periodic checks for a new dump (`PERIODIC_CHECK_DAYS`).
    pub fn periodic_check_interval(&self) -> Duration {
        Duration::from_secs(self.periodic_check_days * 24 * 60 * 60)
    }

    /// How long to wait before retrying after `consecutive_failures` failed runs in a row (1 for
    /// the first). The delay grows with each failure up to the last of `retry_delays`, and is
    /// never longer than the periodic interval, so a failure never delays the next attempt
    /// beyond the check that would have run anyway.
    pub fn retry_delay(&self, consecutive_failures: u32) -> Duration {
        let index = (consecutive_failures.max(1) as usize - 1).min(self.retry_delays.len().saturating_sub(1));
        let delay = self.retry_delays.get(index).copied().unwrap_or_else(|| self.periodic_check_interval());
        delay.min(self.periodic_check_interval())
    }

    /// Load configuration from environment variables.
    pub fn from_env() -> Result<Self> {
        let user = read_secret("RABBITMQ_USERNAME", "groovemap")?;
        let password = read_secret("RABBITMQ_PASSWORD", "groovemap")?;
        let host = std::env::var("RABBITMQ_HOST").unwrap_or_else(|_| "rabbitmq".to_string());
        let port = std::env::var("RABBITMQ_PORT").unwrap_or_else(|_| "5672".to_string());
        let rabbitmq_management_port = env_setting::<u16>("RABBITMQ_MANAGEMENT_PORT", 15672)?;
        let binding_wait = Duration::from_secs(env_setting::<u64>("RABBITMQ_BINDING_WAIT_SECS", DEFAULT_BINDING_WAIT.as_secs())?);
        let amqp_connection = build_amqp_url(&user, &password, &host, &port);

        let periodic_check_days = env_setting::<u64>("PERIODIC_CHECK_DAYS", 15)?.max(1);

        // MAX_WORKERS was parsed but never used: the extractor handles one file at a time, each
        // through a fixed parser -> batcher -> publisher pipeline, so there is nothing to bound.
        if std::env::var_os("MAX_WORKERS").is_some() {
            warn!("⚠️ MAX_WORKERS is set but is no longer a setting; it is ignored. Remove it from the environment.");
        }

        let batch_size = env_setting::<usize>("BATCH_SIZE", 100)?.max(1);

        let musicbrainz_root = PathBuf::from(std::env::var("MUSICBRAINZ_ROOT").unwrap_or_else(|_| "/musicbrainz-data".to_string()));

        let musicbrainz_exchange_prefix = std::env::var("MUSICBRAINZ_EXCHANGE_PREFIX").unwrap_or_else(|_| DEFAULT_EXCHANGE_PREFIX.to_string());

        // Validated here, once, so a bad URL stops the service at startup rather than failing
        // the first download. Every dump URL is then joined onto this one base.
        let musicbrainz_dump_url = parse_dump_base_url(&std::env::var("MUSICBRAINZ_DUMP_URL").unwrap_or_else(|_| DEFAULT_DUMP_URL.to_string()))?;

        // An unparsable value stops startup: both settings decide whether records may be lost.
        let max_skipped_lines = env_setting::<u64>("MUSICBRAINZ_MAX_SKIPPED_LINES", 0)?;
        let max_record_drop_percent = env_setting::<u64>("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT", DEFAULT_MAX_RECORD_DROP_PERCENT)?.min(100);
        let accept_record_counts_for = std::env::var("MUSICBRAINZ_ACCEPT_RECORD_COUNTS").ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());

        let keep_versions = parse_keep_versions(std::env::var("MUSICBRAINZ_KEEP_VERSIONS").ok().as_deref())?;
        let broker_outage_limit = parse_broker_outage_limit(std::env::var("RABBITMQ_OUTAGE_LIMIT_SECS").ok().as_deref())?;

        let health_port = env_setting::<u16>("HEALTH_PORT", 8000)?;
        let health_bind = env_setting::<IpAddr>("HEALTH_BIND", IpAddr::V4(Ipv4Addr::LOCALHOST))?;
        let trigger_token = Some(read_secret("TRIGGER_TOKEN", "")?).filter(|t| !t.is_empty());
        let queue_size = env_setting::<usize>("QUEUE_SIZE", 5000)?.max(1);
        let progress_log_interval = resolve_progress_log_interval(std::env::var("PROGRESS_LOG_INTERVAL").ok().as_deref())?;
        let state_save_interval = env_setting::<usize>("STATE_SAVE_INTERVAL", 5000)?.max(1);

        Ok(Self {
            amqp_connection,
            rabbitmq_management_port,
            binding_wait,
            periodic_check_days,
            health_port,
            health_bind,
            trigger_token,
            batch_size,
            queue_size,
            progress_log_interval,
            state_save_interval,
            musicbrainz_root,
            musicbrainz_exchange_prefix,
            musicbrainz_dump_url,
            max_skipped_lines,
            max_record_drop_percent,
            accept_record_counts_for,
            keep_versions,
            retry_delays: DEFAULT_RETRY_DELAYS.to_vec(),
            broker_outage_limit,
        })
    }
}

#[cfg(test)]
#[path = "tests/config_tests.rs"]
mod tests;
