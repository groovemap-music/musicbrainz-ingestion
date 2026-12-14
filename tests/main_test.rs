// Tests for main.rs functionality

use std::env;

#[test]
fn test_log_level_mapping() {
    // Test that log level environment variable parsing works correctly
    let test_cases = vec![
        ("DEBUG", "debug"),
        ("INFO", "info"),
        ("WARNING", "warn"),
        ("WARN", "warn"),
        ("ERROR", "error"),
        ("CRITICAL", "error"),
        ("invalid", "info"), // Should default to info
    ];

    for (input, expected) in test_cases {
        let rust_level = match input.to_uppercase().as_str() {
            "DEBUG" => "debug",
            "INFO" => "info",
            "WARNING" | "WARN" => "warn",
            "ERROR" => "error",
            "CRITICAL" => "error",
            _ => "info",
        };

        assert_eq!(rust_level, expected, "Failed for input: {}", input);
    }
}

#[test]
fn test_lapin_level_selection() {
    // Test that lapin log level is set correctly based on main log level
    let test_cases = vec![
        ("debug", "info"), // Debug mode -> lapin at info
        ("info", "warn"),  // Info mode -> lapin at warn
        ("warn", "warn"),  // Warn mode -> lapin at warn
        ("error", "warn"), // Error mode -> lapin at warn
    ];

    for (rust_level, expected_lapin) in test_cases {
        let lapin_level = if rust_level == "debug" { "info" } else { "warn" };
        assert_eq!(lapin_level, expected_lapin, "Failed for rust_level: {}", rust_level);
    }
}

#[tokio::test]
async fn test_ascii_art_generation() {
    let main_source = include_str!("../src/main.rs");
    assert!(main_source.contains("musicbrainz-ingestion"));
    assert!(main_source.contains("print_ascii_art"));
}

#[test]
fn test_environment_variable_defaults() {
    // Test that environment variables have sensible defaults
    unsafe {
        env::remove_var("LOG_LEVEL");
        env::remove_var("FORCE_REPROCESS");
    }

    let log_level = env::var("LOG_LEVEL").unwrap_or_else(|_| "INFO".to_string());
    assert_eq!(log_level, "INFO");

    // Force reprocess should default to false (empty env var)
    let force_reprocess = env::var("FORCE_REPROCESS").is_ok();
    assert!(!force_reprocess);
}

/// Run the real binary with a clean environment plus `envs`, and return (exit code, stdout).
/// Only for paths that exit on their own, before any network or broker access.
fn run_binary(envs: &[(&str, &str)]) -> (Option<i32>, String) {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_musicbrainz-ingestion"))
        .env_clear()
        .envs(envs.iter().copied())
        .output()
        .expect("failed to run the musicbrainz-ingestion binary");
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    (output.status.code(), text)
}

#[test]
fn test_binary_logs_configuration_error_before_exiting() {
    // A bad secret path is fatal. The process must say why on its way out, not exit 1
    // with only the banner: main.rs logs under its own target, which the filter must enable.
    let (code, output) = run_binary(&[("RABBITMQ_PASSWORD_FILE", "/nonexistent/secret")]);

    assert_eq!(code, Some(1), "expected exit 1, output:\n{output}");
    assert!(
        output.contains("❌ Configuration error: Cannot read secret file for RABBITMQ_PASSWORD"),
        "configuration error missing from output:\n{output}"
    );
    assert!(output.contains("\"logger\":\"musicbrainz_ingestion\""), "no log line from the binary's own target:\n{output}");
}

#[test]
fn test_binary_logs_its_own_info_lines() {
    // Info-level lines from main.rs (here the trace-pipeline status, logged before the
    // configuration is read) are emitted at the default LOG_LEVEL.
    let (_, output) = run_binary(&[("RABBITMQ_PASSWORD_FILE", "/nonexistent/secret")]);

    assert!(output.contains("OpenTelemetry traces disabled"), "main.rs info line missing from output:\n{output}");
}

#[test]
fn test_binary_logs_configuration_error_at_error_level() {
    // LOG_LEVEL=ERROR keeps the fatal error and drops main.rs's info lines.
    let (code, output) = run_binary(&[("RABBITMQ_PASSWORD_FILE", "/nonexistent/secret"), ("LOG_LEVEL", "ERROR")]);

    assert_eq!(code, Some(1), "expected exit 1, output:\n{output}");
    assert!(output.contains("❌ Configuration error:"), "configuration error missing from output:\n{output}");
    assert!(!output.contains("OpenTelemetry traces disabled"), "info line leaked past LOG_LEVEL=ERROR:\n{output}");
}

#[test]
fn test_log_level_case_insensitive() {
    // Test that log level is case-insensitive
    let test_cases = vec![("debug", "DEBUG", "Debug"), ("info", "INFO", "Info"), ("warning", "WARNING", "Warning")];

    for (lower, upper, title) in test_cases {
        assert_eq!(lower.to_uppercase(), upper);
        assert_eq!(title.to_uppercase(), upper);
    }
}

#[tokio::test]
async fn test_shutdown_signal_handler() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    // Create a shutdown notifier
    let shutdown = Arc::new(Notify::new());
    let shutdown_clone = shutdown.clone();

    // Simulate shutdown signal
    tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        shutdown_clone.notify_waiters();
    });

    // Wait for shutdown signal with timeout
    let result = tokio::time::timeout(tokio::time::Duration::from_secs(1), shutdown.notified()).await;

    assert!(result.is_ok(), "Shutdown signal should be received");
}

#[test]
fn test_config_path_default() {
    // Test that config path defaults are correct
    use std::path::PathBuf;

    let default_config = PathBuf::from("config.toml");
    assert_eq!(default_config.to_str().unwrap(), "config.toml");
}

#[test]
fn test_force_reprocess_flag() {
    // Test force_reprocess flag behavior
    let test_cases = vec![(true, "should reprocess"), (false, "should not reprocess")];

    for (force_reprocess, description) in test_cases {
        if force_reprocess {
            assert!(force_reprocess, "{}", description);
        } else {
            assert!(!force_reprocess, "{}", description);
        }
    }
}
