use super::*;
use serial_test::serial;
use std::env;

#[test]
fn test_default_config() {
    let config = ExtractorConfig::default();
    assert_eq!(config.periodic_check_days, 15);
    assert_eq!(config.batch_size, 100);
    assert_eq!(config.queue_size, 5000);
    assert_eq!(config.progress_log_interval, 100_000);
    assert_eq!(config.state_save_interval, 5000);
    assert_eq!(config.health_port, 8000);
    assert_eq!(config.health_bind, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    assert_eq!(config.trigger_token, None);
    assert_eq!(config.amqp_connection, "amqp://groovemap:groovemap@localhost:5672/%2F");
    assert_eq!(config.musicbrainz_root, PathBuf::from("/musicbrainz-data"));
}

#[test]
#[serial]
fn test_from_env_with_rabbitmq_credentials() {
    unsafe {
        env::set_var("RABBITMQ_USERNAME", "testuser");
        env::set_var("RABBITMQ_PASSWORD", "testpass");
        env::set_var("RABBITMQ_HOST", "mybroker");
        env::set_var("RABBITMQ_PORT", "5673");
    }

    let config = ExtractorConfig::from_env().unwrap();
    assert_eq!(config.amqp_connection, "amqp://testuser:testpass@mybroker:5673/%2F");

    unsafe {
        env::remove_var("RABBITMQ_USERNAME");
        env::remove_var("RABBITMQ_PASSWORD");
        env::remove_var("RABBITMQ_HOST");
        env::remove_var("RABBITMQ_PORT");
    }
}

#[test]
#[serial]
fn test_from_env_uses_credential_defaults() {
    unsafe {
        env::remove_var("RABBITMQ_USERNAME");
        env::remove_var("RABBITMQ_PASSWORD");
        env::remove_var("RABBITMQ_HOST");
        env::remove_var("RABBITMQ_PORT");
        env::remove_var("RABBITMQ_USERNAME_FILE");
        env::remove_var("RABBITMQ_PASSWORD_FILE");
    }

    let config = ExtractorConfig::from_env().unwrap();
    assert_eq!(config.amqp_connection, "amqp://groovemap:groovemap@rabbitmq:5672/%2F");
}

#[test]
#[serial]
fn test_from_env_with_all_settings() {
    // Lock to prevent concurrent env var access
    unsafe {
        env::set_var("RABBITMQ_USERNAME", "testuser");
        env::set_var("RABBITMQ_PASSWORD", "testpass");
        env::remove_var("RABBITMQ_HOST");
        env::remove_var("RABBITMQ_PORT");
        env::remove_var("MUSICBRAINZ_ROOT");
        env::remove_var("PERIODIC_CHECK_DAYS");
        env::remove_var("BATCH_SIZE");
    }

    let config = ExtractorConfig::from_env().unwrap();
    assert_eq!(config.amqp_connection, "amqp://testuser:testpass@rabbitmq:5672/%2F");

    unsafe {
        env::set_var("MUSICBRAINZ_ROOT", "/custom/path");
        env::set_var("PERIODIC_CHECK_DAYS", "30");
        env::set_var("BATCH_SIZE", "200");
    }

    let config2 = ExtractorConfig::from_env().unwrap();
    assert_eq!(config2.musicbrainz_root, PathBuf::from("/custom/path"));
    assert_eq!(config2.periodic_check_days, 30);
    assert_eq!(config2.batch_size, 200);

    unsafe {
        env::remove_var("RABBITMQ_USERNAME");
        env::remove_var("RABBITMQ_PASSWORD");
        env::remove_var("MUSICBRAINZ_ROOT");
        env::remove_var("PERIODIC_CHECK_DAYS");
        env::remove_var("BATCH_SIZE");
    }
}

#[test]
#[serial]
fn test_from_env_default_musicbrainz_root() {
    unsafe {
        env::remove_var("MUSICBRAINZ_ROOT");
    }

    let config = ExtractorConfig::from_env().unwrap();
    assert_eq!(config.musicbrainz_root, PathBuf::from("/musicbrainz-data"));
}

#[test]
#[serial]
fn test_from_env_invalid_periodic_check_days() {
    unsafe {
        env::set_var("PERIODIC_CHECK_DAYS", "invalid");
    }

    let result = ExtractorConfig::from_env();
    unsafe {
        env::remove_var("PERIODIC_CHECK_DAYS");
    }
    // A typo stops startup; it is not read as the default.
    let err = format!("{:#}", result.unwrap_err());
    assert!(err.contains("PERIODIC_CHECK_DAYS") && err.contains("\"invalid\""), "{err}");
}

#[test]
fn test_from_env_invalid_batch_size() {
    // Test parse logic directly since env vars have race conditions
    let invalid_str = "not_a_number";
    let err = parse_setting::<usize>("BATCH_SIZE", Some(invalid_str), 100).unwrap_err();
    assert!(format!("{err:#}").contains("BATCH_SIZE"));
}

#[test]
#[serial]
fn test_from_env_fixed_values() {
    let config = ExtractorConfig::from_env().unwrap();

    // These should always be fixed for drop-in compatibility
    assert_eq!(config.queue_size, 5000);
    assert_eq!(config.progress_log_interval, 100_000);
    assert_eq!(config.state_save_interval, 5000);
    assert_eq!(config.health_port, 8000);
}

#[test]
#[serial]
fn test_from_env_reads_secret_from_file() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    write!(tmp, "file_secret_password").unwrap();

    unsafe {
        env::set_var("RABBITMQ_PASSWORD_FILE", tmp.path().to_str().unwrap());
        env::remove_var("RABBITMQ_PASSWORD");
        env::remove_var("RABBITMQ_USERNAME_FILE");
        env::remove_var("RABBITMQ_USERNAME");
    }

    let config = ExtractorConfig::from_env().unwrap();
    assert!(config.amqp_connection.contains("file_secret_password"), "Expected password from file in AMQP URL, got: {}", config.amqp_connection);

    unsafe {
        env::remove_var("RABBITMQ_PASSWORD_FILE");
    }
}

#[test]
#[serial]
fn test_from_env_secret_file_not_found() {
    unsafe {
        env::set_var("RABBITMQ_PASSWORD_FILE", "/nonexistent/path/to/secret");
        env::remove_var("RABBITMQ_PASSWORD");
    }

    let result = ExtractorConfig::from_env();
    assert!(result.is_err(), "Expected error when secret file does not exist");

    let err_msg = format!("{:#}", result.unwrap_err());
    assert!(err_msg.contains("Cannot read secret file"), "Expected 'Cannot read secret file' in error, got: {}", err_msg);

    unsafe {
        env::remove_var("RABBITMQ_PASSWORD_FILE");
    }
}

#[test]
#[serial]
fn test_musicbrainz_dump_url_default() {
    unsafe {
        std::env::remove_var("MUSICBRAINZ_DUMP_URL");
    }
    let config = ExtractorConfig::default();
    assert_eq!(config.musicbrainz_dump_url, "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps/");
}

#[test]
#[serial]
fn test_musicbrainz_dump_url_from_env() {
    unsafe {
        std::env::set_var("MUSICBRAINZ_DUMP_URL", "http://localhost:9999/dumps/");
    }
    let config = ExtractorConfig::from_env().unwrap();
    assert_eq!(config.musicbrainz_dump_url, "http://localhost:9999/dumps/");
    unsafe {
        std::env::remove_var("MUSICBRAINZ_DUMP_URL");
    }
}

#[test]
fn test_build_amqp_url_special_characters() {
    let url = build_amqp_url("user@host", "p@ss:w/rd#1", "localhost", "5672");
    assert_eq!(url, "amqp://user%40host:p%40ss%3Aw%2Frd%231@localhost:5672/%2F");
}

#[test]
#[serial]
fn test_from_env_secret_file_with_whitespace() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    writeln!(tmp, "  trimmed_password  ").unwrap();

    unsafe {
        env::set_var("RABBITMQ_PASSWORD_FILE", tmp.path().to_str().unwrap());
        env::remove_var("RABBITMQ_PASSWORD");
        env::remove_var("RABBITMQ_USERNAME_FILE");
        env::remove_var("RABBITMQ_USERNAME");
    }

    let config = ExtractorConfig::from_env().unwrap();
    assert!(config.amqp_connection.contains("trimmed_password"), "Expected trimmed password in AMQP URL, got: {}", config.amqp_connection);
    assert!(!config.amqp_connection.contains("  trimmed_password"), "Password should be trimmed of leading whitespace");

    unsafe {
        env::remove_var("RABBITMQ_PASSWORD_FILE");
    }
}

#[test]
#[serial]
fn test_from_env_max_skipped_lines_defaults_to_zero() {
    unsafe {
        env::remove_var("MUSICBRAINZ_MAX_SKIPPED_LINES");
    }
    assert_eq!(ExtractorConfig::default().max_skipped_lines, 0);
    assert_eq!(ExtractorConfig::from_env().unwrap().max_skipped_lines, 0);
}

#[test]
#[serial]
fn test_from_env_max_skipped_lines_reads_the_limit_and_rejects_a_typo() {
    unsafe {
        env::set_var("MUSICBRAINZ_MAX_SKIPPED_LINES", "25");
    }
    assert_eq!(ExtractorConfig::from_env().unwrap().max_skipped_lines, 25);

    // An unparsable value stops startup: it decides how many lost records a file may have.
    unsafe {
        env::set_var("MUSICBRAINZ_MAX_SKIPPED_LINES", "-1");
    }
    let result = ExtractorConfig::from_env();
    unsafe {
        env::remove_var("MUSICBRAINZ_MAX_SKIPPED_LINES");
    }
    assert!(format!("{:#}", result.unwrap_err()).contains("MUSICBRAINZ_MAX_SKIPPED_LINES"));
}

#[test]
#[serial]
fn test_from_env_record_floor_defaults() {
    unsafe {
        env::remove_var("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT");
        env::remove_var("MUSICBRAINZ_ACCEPT_RECORD_COUNTS");
    }
    for config in [ExtractorConfig::default(), ExtractorConfig::from_env().unwrap()] {
        assert_eq!(config.max_record_drop_percent, 10);
        assert_eq!(config.accept_record_counts_for, None, "no version's low counts are accepted unless one is named");
    }
}

#[test]
#[serial]
fn test_from_env_record_floor_reads_the_limit_and_the_accepted_version() {
    unsafe {
        env::set_var("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT", " 25 ");
        env::set_var("MUSICBRAINZ_ACCEPT_RECORD_COUNTS", " 20260101-000001 ");
    }
    let config = ExtractorConfig::from_env().unwrap();
    assert_eq!(config.max_record_drop_percent, 25);
    assert_eq!(config.accept_record_counts_for.as_deref(), Some("20260101-000001"));

    // Past 100 is capped; an unparsable value stops startup, never reads as "no limit";
    // an empty override names no version.
    unsafe {
        env::set_var("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT", "250");
    }
    assert_eq!(ExtractorConfig::from_env().unwrap().max_record_drop_percent, 100);
    for value in ["-1", "ten"] {
        unsafe {
            env::set_var("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT", value);
        }
        let err = ExtractorConfig::from_env().expect_err(value);
        assert!(format!("{err:#}").contains("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT"), "{value}");
    }
    unsafe {
        env::remove_var("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT");
    }
    unsafe {
        env::set_var("MUSICBRAINZ_ACCEPT_RECORD_COUNTS", "  ");
    }
    assert_eq!(ExtractorConfig::from_env().unwrap().accept_record_counts_for, None);

    unsafe {
        env::remove_var("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT");
        env::remove_var("MUSICBRAINZ_ACCEPT_RECORD_COUNTS");
    }
}

/// A failed run is retried after minutes, then hours: 5 min, 15 min, 1 h, 3 h, then every 6 h.
#[test]
fn test_retry_delay_backs_off_from_minutes_to_hours() {
    let config = ExtractorConfig::default();
    let minutes = |m: u64| std::time::Duration::from_secs(m * 60);
    let expected = [
        (0, minutes(5)),
        (1, minutes(5)),
        (2, minutes(15)),
        (3, minutes(60)),
        (4, minutes(180)),
        (5, minutes(360)),
        (40, minutes(360)),
    ];
    for (failures, delay) in expected {
        assert_eq!(config.retry_delay(failures), delay, "after {failures} failure(s)");
    }
}

/// A retry never waits longer than the next periodic check would have.
#[test]
fn test_retry_delay_never_exceeds_the_periodic_interval() {
    let config = ExtractorConfig {
        periodic_check_days: 1,
        retry_delays: vec![std::time::Duration::from_secs(3 * 24 * 60 * 60)],
        ..ExtractorConfig::default()
    };
    assert_eq!(config.retry_delay(1), config.periodic_check_interval());
    assert_eq!(config.periodic_check_interval(), std::time::Duration::from_secs(24 * 60 * 60));

    // With no delays configured a failure falls back to the periodic interval.
    let config = ExtractorConfig { retry_delays: Vec::new(), ..ExtractorConfig::default() };
    assert_eq!(config.retry_delay(1), config.periodic_check_interval());
}

#[test]
#[serial]
fn test_keep_versions_unset_or_blank_is_one() {
    assert_eq!(ExtractorConfig::default().keep_versions, 1);
    for value in [None, Some(""), Some("   ")] {
        assert_eq!(parse_keep_versions(value).unwrap(), 1, "MUSICBRAINZ_KEEP_VERSIONS={value:?}");
    }
    unsafe {
        env::remove_var("MUSICBRAINZ_KEEP_VERSIONS");
    }
    assert_eq!(ExtractorConfig::from_env().unwrap().keep_versions, 1);
    unsafe {
        env::set_var("MUSICBRAINZ_KEEP_VERSIONS", "");
    }
    assert_eq!(ExtractorConfig::from_env().unwrap().keep_versions, 1);
    unsafe {
        env::remove_var("MUSICBRAINZ_KEEP_VERSIONS");
    }
}

#[test]
fn test_keep_versions_valid_values_are_kept_exactly() {
    for (value, expected) in [("1", 1), ("3", 3), (" 2 ", 2), ("12", 12)] {
        assert_eq!(parse_keep_versions(Some(value)).unwrap(), expected, "MUSICBRAINZ_KEEP_VERSIONS={value:?}");
    }
}

#[test]
fn test_keep_versions_invalid_values_are_rejected_naming_setting_and_value() {
    for value in ["0", "-1", "3x", "three", "1.5", "2 3", "+", "99999999999999999999999999"] {
        let err = parse_keep_versions(Some(value)).expect_err(value);
        let message = format!("{err:#}");
        assert!(message.contains("MUSICBRAINZ_KEEP_VERSIONS"), "setting missing from {message:?}");
        assert!(message.contains(&format!("{value:?}")), "value {value:?} missing from {message:?}");
        assert!(message.contains("whole number of 1 or more"), "allowed range missing from {message:?}");
    }
}

#[test]
#[serial]
fn test_keep_versions_invalid_value_stops_startup_and_deletes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let old_dump = root.path().join("20260101-000001");
    std::fs::create_dir_all(&old_dump).unwrap();
    std::fs::write(old_dump.join("artist.jsonl.xz"), b"dump").unwrap();

    unsafe {
        env::set_var("MUSICBRAINZ_ROOT", root.path());
        env::set_var("MUSICBRAINZ_KEEP_VERSIONS", "3x");
    }
    let result = ExtractorConfig::from_env();
    unsafe {
        env::remove_var("MUSICBRAINZ_KEEP_VERSIONS");
        env::remove_var("MUSICBRAINZ_ROOT");
    }

    let err = result.expect_err("an invalid MUSICBRAINZ_KEEP_VERSIONS must stop startup");
    assert!(format!("{err:#}").contains("\"3x\""), "value missing from {err:#}");
    assert!(old_dump.join("artist.jsonl.xz").exists(), "a dump was touched by a rejected configuration");
}

#[test]
fn test_progress_log_interval_resolution() {
    assert_eq!(resolve_progress_log_interval(None).unwrap(), 100_000);
    assert_eq!(resolve_progress_log_interval(Some("")).unwrap(), 100_000);
    assert_eq!(resolve_progress_log_interval(Some("250")).unwrap(), 250);
    assert_eq!(resolve_progress_log_interval(Some(" 7 ")).unwrap(), 7);
    // 0, negatives and junk are not valid intervals: startup stops, naming the setting.
    for bad in ["0", "-5", "often"] {
        let err = resolve_progress_log_interval(Some(bad)).unwrap_err();
        assert!(format!("{err:#}").contains("PROGRESS_LOG_INTERVAL"), "{err:#}");
    }
}

#[test]
fn test_parse_setting_names_the_setting_and_the_value() {
    assert_eq!(parse_setting::<u64>("X", None, 7).unwrap(), 7);
    assert_eq!(parse_setting::<u64>("X", Some("  "), 7).unwrap(), 7);
    assert_eq!(parse_setting::<u64>("X", Some(" 12 "), 7).unwrap(), 12);
    let err = format!("{:#}", parse_setting::<u64>("BATCH_SIZE", Some("1k"), 7).unwrap_err());
    assert!(err.contains("BATCH_SIZE") && err.contains("\"1k\""), "{err}");
}

/// Every numeric and address setting stops startup on a value that cannot be parsed, naming the
/// setting and showing the value, instead of using the default.
#[test]
#[serial]
fn test_from_env_rejects_every_unparsable_setting() {
    let cases = [
        ("PERIODIC_CHECK_DAYS", "1.5"),
        ("BATCH_SIZE", "1k"),
        ("QUEUE_SIZE", "many"),
        ("STATE_SAVE_INTERVAL", "-1"),
        ("MUSICBRAINZ_MAX_SKIPPED_LINES", "five"),
        ("MUSICBRAINZ_MAX_RECORD_DROP_PERCENT", "10%"),
        ("HEALTH_PORT", "80000"),
        ("HEALTH_BIND", "all"),
    ];
    for (name, value) in cases {
        unsafe {
            env::set_var(name, value);
        }
        let result = ExtractorConfig::from_env();
        unsafe {
            env::remove_var(name);
        }
        let err = format!("{:#}", result.expect_err(name));
        assert!(err.contains(name) && err.contains(&format!("{value:?}")), "{name}: {err}");
    }
}

#[test]
#[serial]
fn test_from_env_reads_progress_log_interval() {
    unsafe {
        env::set_var("PROGRESS_LOG_INTERVAL", "42");
    }
    let config = ExtractorConfig::from_env().unwrap();
    unsafe {
        env::remove_var("PROGRESS_LOG_INTERVAL");
    }
    assert_eq!(config.progress_log_interval, 42);
}

#[test]
fn test_max_workers_is_not_a_documented_setting() {
    assert!(ENV_SETTINGS.iter().all(|s| s.name != "MAX_WORKERS"));
    assert!(!include_str!("../../README.md").contains("`MAX_WORKERS` |"));
}

#[test]
fn test_parse_dump_base_url_normalises_trailing_slashes() {
    let expected = "http://127.0.0.1:54224/json-dumps/";
    for raw in [
        "http://127.0.0.1:54224/json-dumps",
        "http://127.0.0.1:54224/json-dumps/",
        "http://127.0.0.1:54224/json-dumps//",
        "  http://127.0.0.1:54224/json-dumps  ",
    ] {
        assert_eq!(parse_dump_base_url(raw).unwrap(), expected, "input {raw:?}");
    }
}

#[test]
fn test_parse_dump_base_url_keeps_a_bare_host_as_root() {
    assert_eq!(parse_dump_base_url("https://mirror.example.org").unwrap(), "https://mirror.example.org/");
    assert_eq!(parse_dump_base_url("https://mirror.example.org/").unwrap(), "https://mirror.example.org/");
}

#[test]
fn test_parse_dump_base_url_rejects_invalid_urls() {
    for raw in [
        "",
        "not a url",
        "ftp://mirror.example.org/json-dumps/",
        "file:///var/dumps/",
        "http://",
        "http://127.0.0.1:54224/json-dumps/?page=2",
        "http://127.0.0.1:54224/json-dumps/#latest",
        "http://127.0.0.1:54224/json-dumps/?",
    ] {
        let err = parse_dump_base_url(raw).expect_err(raw);
        assert!(err.to_string().contains("MUSICBRAINZ_DUMP_URL"), "{raw:?}: {err}");
    }
}

#[test]
#[serial]
fn test_from_env_rejects_invalid_dump_url_at_startup() {
    unsafe {
        std::env::set_var("MUSICBRAINZ_DUMP_URL", "ftp://mirror.example.org/json-dumps/");
    }
    let err = ExtractorConfig::from_env().expect_err("a non-http dump URL must fail startup").to_string();
    unsafe {
        std::env::remove_var("MUSICBRAINZ_DUMP_URL");
    }
    assert!(err.contains("http or https"), "{err}");
}

#[test]
#[serial]
fn test_from_env_normalises_dump_url_without_trailing_slash() {
    unsafe {
        std::env::set_var("MUSICBRAINZ_DUMP_URL", "http://127.0.0.1:54224/json-dumps");
    }
    let config = ExtractorConfig::from_env().unwrap();
    unsafe {
        std::env::remove_var("MUSICBRAINZ_DUMP_URL");
    }
    assert_eq!(config.musicbrainz_dump_url, "http://127.0.0.1:54224/json-dumps/");
}

/// `RABBITMQ_OUTAGE_LIMIT_SECS`: unset or blank is the default of 10 minutes; a whole number of
/// seconds, 0 included, is taken as it is; anything else stops startup and names the setting.
#[test]
fn test_parse_broker_outage_limit() {
    assert_eq!(parse_broker_outage_limit(None).unwrap(), Duration::from_secs(600));
    assert_eq!(parse_broker_outage_limit(Some("  ")).unwrap(), Duration::from_secs(600));
    assert_eq!(parse_broker_outage_limit(Some("0")).unwrap(), Duration::ZERO);
    assert_eq!(parse_broker_outage_limit(Some(" 120 ")).unwrap(), Duration::from_secs(120));
    for bad in ["10m", "-1", "1.5", "ten"] {
        let err = parse_broker_outage_limit(Some(bad)).expect_err(bad);
        assert!(format!("{err:#}").contains("RABBITMQ_OUTAGE_LIMIT_SECS"), "{err:#}");
        assert!(format!("{err:#}").contains(bad), "the value is named: {err:#}");
    }
    assert_eq!(ExtractorConfig::default().broker_outage_limit, DEFAULT_BROKER_OUTAGE_LIMIT);
}
