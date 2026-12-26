//! The command line contract: `--help` documents every environment variable the binary reads,
//! and every line a run writes to stdout or stderr is one JSON object.

use std::collections::BTreeSet;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_musicbrainz-ingestion");

fn rust_sources(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            // Test code sets and clears variables freely; only shipped code counts.
            if path.file_name().is_some_and(|n| n == "tests") {
                continue;
            }
            rust_sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") && !path.file_name().unwrap().to_string_lossy().ends_with("_tests.rs") {
            out.push(path);
        }
    }
}

/// Environment variable names the shipped source reads: `env::var("X")`, `read_secret("X"`,
/// `env_is_set("X")`, an `*_ENV` constant, an `env = "X"` clap argument, or an `OTEL_*` literal.
fn variables_read_by_source() -> BTreeSet<String> {
    let mut files = Vec::new();
    rust_sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut files);
    let re = regex::Regex::new(
        r#"(?:env::var|read_secret|env_is_set)\(\s*"([A-Z][A-Z0-9_]+)"|_ENV: &str = "([A-Z][A-Z0-9_]+)"|env = "([A-Z][A-Z0-9_]+)"|"(OTEL_[A-Z0-9_]+)""#,
    )
    .unwrap();
    let mut found = BTreeSet::new();
    for file in files {
        // The registry itself is not a read.
        if file.ends_with("config.rs") {
            let text = std::fs::read_to_string(&file).unwrap();
            let body = text.split("pub const ENV_SETTINGS").next().unwrap().to_string() + text.split("/// The `--help` section").nth(1).unwrap_or("");
            collect(&re, &body, &mut found);
        } else {
            collect(&re, &std::fs::read_to_string(&file).unwrap(), &mut found);
        }
    }
    found
}

fn collect(re: &regex::Regex, text: &str, found: &mut BTreeSet<String>) {
    for cap in re.captures_iter(text) {
        let name = (1..=4).find_map(|i| cap.get(i)).unwrap().as_str();
        found.insert(name.to_string());
    }
}

#[test]
fn help_lists_every_environment_variable_the_source_reads() {
    let out = Command::new(BIN).arg("--help").output().unwrap();
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();

    let read = variables_read_by_source();
    assert!(read.len() >= 20, "the scan should find the variables, found {read:?}");
    let missing: Vec<_> = read.iter().filter(|name| !help.contains(name.as_str())).collect();
    assert!(missing.is_empty(), "--help does not document {missing:?}; add them to config::ENV_SETTINGS");

    for s in extractor::config::ENV_SETTINGS {
        assert!(help.contains(s.name) && help.contains(s.help), "--help is missing {}", s.name);
    }
}

#[test]
fn every_log_line_of_a_run_is_json() {
    let root = tempfile::tempdir().unwrap();
    // Nothing listens on port 1, so the run fails fast on loopback: no live service is called.
    let mut child = Command::new(BIN)
        .env_clear()
        .env("MUSICBRAINZ_ROOT", root.path())
        .env("MUSICBRAINZ_DUMP_URL", "http://127.0.0.1:1/")
        .env("RABBITMQ_HOST", "127.0.0.1")
        .env("RABBITMQ_PORT", "1")
        .env("HEALTH_PORT", "0")
        .env("FAILURE_COOLDOWN_SECS", "0")
        .env("LOG_LEVEL", "DEBUG")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let out_reader = std::thread::spawn(move || {
        let mut s = String::new();
        stdout.read_to_string(&mut s).unwrap();
        s
    });
    let err_reader = std::thread::spawn(move || {
        let mut s = String::new();
        stderr.read_to_string(&mut s).unwrap();
        s
    });

    // The run is expected to end by itself; this child is ours, so stopping it is safe.
    let deadline = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            child.kill().unwrap();
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    child.wait().unwrap();

    let log = format!("{}{}", out_reader.join().unwrap(), err_reader.join().unwrap());
    let lines: Vec<&str> = log.lines().collect();
    assert!(!lines.is_empty(), "the run logged nothing");
    let bad: Vec<_> = lines.iter().filter(|l| serde_json::from_str::<serde_json::Value>(l).is_err()).collect();
    assert!(bad.is_empty(), "non-JSON log lines: {bad:?}");
}
