//! Real signals against the real binary: a stop request must end the process promptly, whether
//! it arrives during the failure cooldown or in the middle of a dump download.
//!
//! Before the fix, a failed run closed the health port and then slept the 600s cooldown with
//! nobody listening for SIGTERM/SIGINT, and a download only checked for shutdown before and after
//! the whole transfer. `docker stop` waited out its grace period and SIGKILLed the process.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const DUMP_VERSION: &str = "20261201-000000";

/// The binary under test; killed on drop so a failing assertion never leaves it running.
struct Binary {
    child: Child,
    log: PathBuf,
}

impl Binary {
    fn spawn(envs: &[(&str, String)], log: PathBuf) -> Self {
        let out = std::fs::File::create(&log).unwrap();
        let err = out.try_clone().unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_musicbrainz-ingestion"))
            .env_clear()
            .envs(envs.iter().map(|(k, v)| (*k, v.as_str())))
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .spawn()
            .expect("failed to start the musicbrainz-ingestion binary");
        Self { child, log }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill").args(["-s", name, &self.child.id().to_string()]).status().unwrap();
        assert!(status.success(), "kill -s {name} failed");
    }

    fn wait_for_log(&self, needle: &str, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.log().contains(needle) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("{needle:?} never appeared in the log:\n{}", self.log());
    }

    fn wait_for_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }
}

impl Drop for Binary {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A port nothing listens on (bound, then released).
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// GET /health; `None` when the port does not answer.
fn get_health(port: u16) -> Option<String> {
    let mut stream = TcpStream::connect_timeout(&format!("127.0.0.1:{port}").parse().unwrap(), Duration::from_secs(1)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    stream.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    Some(response)
}

/// Just enough of an AMQP 0-9-1 broker for the extractor to connect, enable confirms and
/// declare its exchanges, then sit idle. The extractor now contacts the broker BEFORE it
/// downloads, so a scenario that needs to reach the download needs one that answers.
fn spawn_fake_broker() -> u16 {
    fn frame(stream: &mut TcpStream, channel: u16, class: u16, method: u16, args: &[u8]) {
        let mut payload = Vec::new();
        payload.extend_from_slice(&class.to_be_bytes());
        payload.extend_from_slice(&method.to_be_bytes());
        payload.extend_from_slice(args);
        let mut out = vec![1u8];
        out.extend_from_slice(&channel.to_be_bytes());
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&payload);
        out.push(0xCE);
        let _ = stream.write_all(&out);
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            std::thread::spawn(move || {
                let mut header = [0u8; 8];
                if stream.read_exact(&mut header).is_err() {
                    return;
                }
                // Connection.Start: version 0-9, empty properties, PLAIN, en_US.
                let mut start = vec![0u8, 9, 0, 0, 0, 0];
                start.extend_from_slice(&5u32.to_be_bytes());
                start.extend_from_slice(b"PLAIN");
                start.extend_from_slice(&5u32.to_be_bytes());
                start.extend_from_slice(b"en_US");
                frame(&mut stream, 0, 10, 10, &start);
                loop {
                    let mut head = [0u8; 7];
                    if stream.read_exact(&mut head).is_err() {
                        return;
                    }
                    let ftype = head[0];
                    let channel = u16::from_be_bytes([head[1], head[2]]);
                    let size = u32::from_be_bytes([head[3], head[4], head[5], head[6]]) as usize;
                    let mut body = vec![0u8; size + 1];
                    if stream.read_exact(&mut body).is_err() {
                        return;
                    }
                    if ftype != 1 {
                        continue; // heartbeats, content
                    }
                    let (class, method) = (u16::from_be_bytes([body[0], body[1]]), u16::from_be_bytes([body[2], body[3]]));
                    match (class, method) {
                        // Start-Ok -> Tune (no channel limit, 128 KiB frames, no heartbeat)
                        (10, 11) => frame(&mut stream, 0, 10, 30, &[0, 0, 0, 2, 0, 0, 0, 0]),
                        (10, 40) => frame(&mut stream, 0, 10, 41, &[0]),
                        (10, 50) => frame(&mut stream, 0, 10, 51, &[]),
                        (20, 10) => frame(&mut stream, channel, 20, 11, &[0, 0, 0, 0]),
                        (20, 40) => frame(&mut stream, channel, 20, 41, &[]),
                        (85, 10) => frame(&mut stream, channel, 85, 11, &[]),
                        (40, 10) => frame(&mut stream, channel, 40, 11, &[]),
                        _ => {}
                    }
                }
            });
        }
    });
    port
}

/// Environment shared by every scenario: a closed broker port by default, a private health port and data root.
fn base_env(root: &Path, health_port: u16, dump_url: String) -> Vec<(&'static str, String)> {
    vec![
        ("MUSICBRAINZ_ROOT", root.display().to_string()),
        ("HEALTH_PORT", health_port.to_string()),
        ("MUSICBRAINZ_DUMP_URL", dump_url),
        ("RABBITMQ_HOST", "127.0.0.1".to_string()),
        ("RABBITMQ_PORT", free_port().to_string()),
    ]
}

/// Run until the failure cooldown starts (default 600s), check /health is still up and reports
/// `failed`, then deliver `signal` and require a prompt exit.
fn assert_cooldown_ends_on(signal: &str) {
    let root = tempfile::TempDir::new().unwrap();
    let health_port = free_port();
    // Nothing listens on the broker port (or the dump URL), so the run ends in error at once.
    let env = base_env(root.path(), health_port, format!("http://127.0.0.1:{}/", free_port()));
    let mut binary = Binary::spawn(&env, root.path().join("binary.log"));

    binary.wait_for_log("Sleeping 600s before exiting", Duration::from_secs(30));

    let health = get_health(health_port).unwrap_or_else(|| panic!("/health went dark during the failure cooldown:\n{}", binary.log()));
    assert!(health.starts_with("HTTP/1.1 503"), "a failed run answers 503, unexpected /health response:\n{health}");
    assert!(health.contains(r#""extraction_status":"failed""#), "/health must report the failed run during the cooldown:\n{health}");

    let signalled_at = Instant::now();
    binary.signal(signal);
    let status = binary
        .wait_for_exit(Duration::from_secs(5))
        .unwrap_or_else(|| panic!("still running 5s after SIG{signal}:\n{}", binary.log()));

    assert!(signalled_at.elapsed() < Duration::from_secs(5));
    // The run did fail; the signal only cuts the restart-loop guard short.
    assert_eq!(status.code(), Some(1), "log:\n{}", binary.log());
    assert!(binary.log().contains("Shutdown requested during the failure cooldown"), "log:\n{}", binary.log());
}

#[test]
fn test_sigterm_ends_the_failure_cooldown_with_health_still_reporting_failed() {
    assert_cooldown_ends_on("TERM");
}

#[test]
fn test_sigint_ends_the_failure_cooldown_with_health_still_reporting_failed() {
    assert_cooldown_ends_on("INT");
}

/// Minimal dump mirror: an index naming one version, its SHA256SUMS, and tarballs whose
/// response headers arrive but whose body never does, like a transfer stuck mid-download.
/// Sends on `tarball_requested` when the first tarball request arrives.
fn spawn_stalling_dump_server(tarball_requested: mpsc::Sender<()>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let tarball_requested = tarball_requested.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    return;
                }
                let mut header = String::new();
                while reader.read_line(&mut header).is_ok_and(|n| n > 2) {
                    header.clear();
                }
                let target = request_line.split_whitespace().nth(1).unwrap_or("/").to_string();
                let body = if target == "/" {
                    format!(r#"<html><body><a href="{DUMP_VERSION}/">{DUMP_VERSION}/</a></body></html>"#)
                } else if target.ends_with("/SHA256SUMS") {
                    ["artist", "label", "release-group", "release"].iter().map(|e| format!("{} *{e}.tar.xz\n", "0".repeat(64))).collect()
                } else {
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000000\r\nConnection: keep-alive\r\n\r\n");
                    let _ = stream.flush();
                    let _ = tarball_requested.send(());
                    std::thread::sleep(Duration::from_secs(600));
                    return;
                };
                let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            });
        }
    });
    port
}

#[test]
fn test_sigterm_mid_download_exits_cleanly_without_a_partial_file() {
    let (tx, tarball_requested) = mpsc::channel();
    let dump_port = spawn_stalling_dump_server(tx);
    let root = tempfile::TempDir::new().unwrap();
    let health_port = free_port();
    let mut env = base_env(root.path(), health_port, format!("http://127.0.0.1:{dump_port}/"));
    env.retain(|(k, _)| *k != "RABBITMQ_PORT");
    env.push(("RABBITMQ_PORT", spawn_fake_broker().to_string()));
    let mut binary = Binary::spawn(&env, root.path().join("binary.log"));

    tarball_requested
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_else(|_| panic!("the binary never started a tarball download:\n{}", binary.log()));
    binary.wait_for_log("Streaming artist (attempt 1/", Duration::from_secs(10));
    std::thread::sleep(Duration::from_millis(300));

    binary.signal("TERM");
    let status = binary
        .wait_for_exit(Duration::from_secs(5))
        .unwrap_or_else(|| panic!("still downloading 5s after SIGTERM:\n{}", binary.log()));

    // An operator stop is not a failure: no cooldown. The run was cut short, so the status is
    // 143 (128 + SIGTERM), not the 0 of a service stopped while it had nothing left to do.
    assert_eq!(status.code(), Some(143), "log:\n{}", binary.log());
    let log = binary.log();
    assert!(log.contains("Shutdown requested during MusicBrainz download"), "log:\n{log}");
    assert!(log.contains("stopped by SIGTERM before the run finished"), "the log says the run was stopped:\n{log}");
    assert!(!log.contains("Sleeping 600s"), "a stop must not wait out the failure cooldown:\n{log}");
    assert!(!log.contains("Attempt 1/"), "a shutdown must not be retried as a failed attempt:\n{log}");
    let version_dir = root.path().join(DUMP_VERSION);
    assert!(!version_dir.join("artist.jsonl.xz").exists(), "an interrupted entity must never be published");
    assert!(!version_dir.join("artist.jsonl.xz.tmp").exists(), "an interrupted entity must not leave its staging file");
}
