use super::*;
use crate::runtime::{ExtractionStatus, ExtractorState};
use crate::types::DataType;
use tokio::sync::Mutex;

#[tokio::test]
async fn test_ready_handler_not_ready() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let status = ready_handler(State((state, trigger))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_ready_handler_ready() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.completed_files.insert("test.xml".to_string());
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let status = ready_handler(State((state, trigger))).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn test_ready_handler_with_active_connections() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.active_connections.insert(DataType::Artists, "test.xml".to_string());
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let status = ready_handler(State((state, trigger))).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn test_health_handler_default_state() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = health_handler(State((state, trigger))).await;

    assert_eq!(status, StatusCode::OK);

    let value = json.0;
    assert_eq!(value["status"], "healthy");
    assert_eq!(value["service"], "musicbrainz-ingestion");
    assert_eq!(value["extraction_progress"]["total"], 0);
    // With no extraction activity, last_extraction_time values should be null
    assert!(value["last_extraction_time"]["artists"].is_null());
}

/// `/health` reports the run's error count and its newest error messages.
#[tokio::test]
async fn test_health_reports_error_count_and_recent_errors() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = health_handler(State((state.clone(), trigger.clone()))).await;
    assert_eq!(json.0["error_count"], 0);
    assert_eq!(json.0["errors"], serde_json::json!([]));

    state.write().await.record_error("release.jsonl.xz: reading the file failed".to_string());
    let (_, json) = health_handler(State((state, trigger))).await;
    assert_eq!(json.0["error_count"], 1);
    assert_eq!(json.0["errors"], serde_json::json!(["release.jsonl.xz: reading the file failed"]));
}

#[tokio::test]
async fn test_health_handler_with_progress() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_progress.artists = 100;
        s.extraction_progress.labels = 50;
        s.last_extraction_time.insert(DataType::Artists, std::time::Instant::now());
    }

    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = health_handler(State((state, trigger))).await;

    assert_eq!(status, StatusCode::OK);

    let value = json.0;
    assert_eq!(value["status"], "healthy");
    assert_eq!(value["extraction_progress"]["artists"], 100);
    assert_eq!(value["extraction_progress"]["labels"], 50);
    assert_eq!(value["extraction_progress"]["total"], 150);
    // Should be a small number of seconds elapsed since Instant::now()
    assert!(value["last_extraction_time"]["artists"].is_number());
    assert!(value["last_extraction_time"]["labels"].is_null());
}

#[tokio::test]
async fn test_metrics_handler_default_state() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = metrics_handler(State((state, trigger))).await;

    assert_eq!(status, StatusCode::OK);

    let value = json.0;
    assert_eq!(value["extraction_progress_total"], 0);
    assert_eq!(value["completed_files"], 0);
    assert_eq!(value["active_connections"], 0);
    assert_eq!(value["error_count"], 0);
}

#[tokio::test]
async fn test_metrics_handler_with_data() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_progress.artists = 1000;
        s.extraction_progress.labels = 500;
        s.extraction_progress.releases = 2000;
        s.completed_files.insert("file1.xml".to_string());
        s.completed_files.insert("file2.xml".to_string());
        s.active_connections.insert(DataType::Artists, "file3.xml".to_string());
        s.error_count = 5;
    }

    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = metrics_handler(State((state, trigger))).await;

    assert_eq!(status, StatusCode::OK);

    let value = json.0;
    assert_eq!(value["extraction_progress_artists"], 1000);
    assert_eq!(value["extraction_progress_labels"], 500);
    assert_eq!(value["extraction_progress_releases"], 2000);
    assert_eq!(value["extraction_progress_total"], 3500);
    assert_eq!(value["completed_files"], 2);
    assert_eq!(value["active_connections"], 1);
    assert_eq!(value["error_count"], 5);
}

#[tokio::test]
async fn test_health_server_new() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let server = HealthServer::new(8000, state.clone(), trigger);

    assert_eq!(server.port, 8000);
}

#[tokio::test]
async fn test_health_json_format() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_progress.artists = 10;
    }

    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = health_handler(State((state, trigger))).await;
    let value = json.0;

    // Verify JSON structure
    assert!(value.get("status").is_some());
    assert!(value.get("service").is_some());
    assert!(value.get("extraction_status").is_some());
    assert!(value.get("extraction_progress").is_some());
    assert!(value.get("last_extraction_time").is_some());
    assert!(value.get("timestamp").is_some());

    // Verify nested structure
    let extraction = &value["extraction_progress"];
    assert!(extraction.get("artists").is_some());
    assert!(extraction.get("labels").is_some());
    assert!(extraction.get("releases").is_some());
    assert!(extraction.get("total").is_some());
}

#[tokio::test]
async fn test_health_server_run_and_endpoints() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.completed_files.insert("test.xml".to_string());
    }

    // Use a high port unlikely to conflict
    let port = 19876u16;
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let server = HealthServer::new(port, state.clone(), trigger);

    // Spawn the actual server.run() method
    let handle = tokio::spawn(async move {
        server.run().await.unwrap();
    });

    // Give the server a moment to start
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    let base_url = format!("http://127.0.0.1:{}", port);

    // Test /health endpoint
    let resp = reqwest::get(format!("{}/health", base_url)).await.unwrap();
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.unwrap();
    let body: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(body["status"], "healthy");
    assert_eq!(body["service"], "musicbrainz-ingestion");
    assert_eq!(body["extraction_status"], "idle");

    // Test /metrics endpoint
    let resp = reqwest::get(format!("{}/metrics", base_url)).await.unwrap();
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.unwrap();
    let body: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(body["completed_files"], 1);

    // Test /ready endpoint (should be 200 since we added a completed file)
    let resp = reqwest::get(format!("{}/ready", base_url)).await.unwrap();
    assert_eq!(resp.status(), 200);

    // Clean up
    handle.abort();
}

#[tokio::test]
async fn test_ready_handler_transitions() {
    // Start with empty state — should be unavailable
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let status = ready_handler(State((state.clone(), trigger.clone()))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    // Add a completed file — should become ready
    {
        let mut s = state.write().await;
        s.completed_files.insert("artist.jsonl.xz".to_string());
    }
    let status = ready_handler(State((state.clone(), trigger))).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn test_metrics_json_format() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = metrics_handler(State((state, trigger))).await;
    let value = json.0;

    // Verify all required metrics are present
    assert!(value.get("extraction_progress_artists").is_some());
    assert!(value.get("extraction_progress_labels").is_some());
    assert!(value.get("extraction_progress_release_groups").is_some());
    assert!(value.get("extraction_progress_releases").is_some());
    assert!(value.get("extraction_progress_total").is_some());
    assert!(value.get("completed_files").is_some());
    assert!(value.get("active_connections").is_some());
    assert!(value.get("error_count").is_some());
}

#[tokio::test]
async fn test_trigger_handler_success() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = trigger_handler(State((state, trigger.clone())), None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(json.0["status"], "started");
    assert_eq!(json.0["force_reprocess"], false);
    assert_eq!(*trigger.lock().await, Some(false));
}

#[tokio::test]
async fn test_trigger_handler_already_running() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Running;
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = trigger_handler(State((state, trigger.clone())), None).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(json.0["status"], "already_running");
    assert_eq!(*trigger.lock().await, None);
}

#[tokio::test]
async fn test_trigger_handler_force_reprocess() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let body = Some(Json(TriggerRequest { force_reprocess: true }));
    let (status, json) = trigger_handler(State((state, trigger.clone())), body).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(json.0["status"], "started");
    assert_eq!(json.0["force_reprocess"], true);
    assert_eq!(*trigger.lock().await, Some(true));
}

#[tokio::test]
async fn test_health_includes_extraction_status() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = health_handler(State((state, trigger))).await;
    assert_eq!(json.0["extraction_status"], "idle");
}

#[tokio::test]
async fn test_health_extraction_status_running() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Running;
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = health_handler(State((state, trigger))).await;
    assert_eq!(json.0["extraction_status"], "running");
}

#[tokio::test]
async fn test_health_extraction_status_waiting() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Waiting;
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = health_handler(State((state, trigger))).await;
    assert_eq!(json.0["extraction_status"], "waiting");
}

#[tokio::test]
async fn test_health_extraction_status_completed() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Completed;
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, json) = health_handler(State((state, trigger))).await;
    assert_eq!(json.0["extraction_status"], "completed");
}

#[tokio::test]
async fn test_metrics_parts_sum_to_published_total() {
    // On the extractor-musicbrainz instance release_groups is nonzero; the published
    // per-type counters must sum to extraction_progress_total, and release-group
    // throughput must be observable at all.
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.extraction_progress.artists = 1000;
        s.extraction_progress.labels = 500;
        s.extraction_progress.release_groups = 700;
        s.extraction_progress.releases = 2000;
    }

    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (status, json) = metrics_handler(State((state, trigger))).await;
    assert_eq!(status, StatusCode::OK);

    let value = json.0;
    assert_eq!(value["extraction_progress_release_groups"], 700);
    assert_eq!(value["extraction_progress_total"], 4200);

    let parts: u64 = ["artists", "labels", "release_groups", "releases"]
        .iter()
        .map(|t| value[format!("extraction_progress_{t}")].as_u64().unwrap_or_else(|| panic!("missing extraction_progress_{t}")))
        .sum();
    assert_eq!(parts, value["extraction_progress_total"].as_u64().unwrap(), "per-type metrics must sum to the published total");
}

#[tokio::test]
async fn test_metrics_and_health_report_same_types() {
    // /metrics and /health must not disagree about which data types exist.
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, health_json) = health_handler(State((state.clone(), trigger.clone()))).await;
    let (_, metrics_json) = metrics_handler(State((state, trigger))).await;

    let health_progress = health_json.0["extraction_progress"].clone();
    for data_type in ["artists", "labels", "release_groups", "releases", "total"] {
        assert!(health_progress.get(data_type).is_some(), "/health is missing {data_type}");
        assert!(metrics_json.0.get(format!("extraction_progress_{data_type}")).is_some(), "/metrics is missing {data_type}");
    }
}

#[tokio::test]
async fn test_health_and_metrics_do_not_expose_masters() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    let (_, health_json) = health_handler(State((state.clone(), trigger.clone()))).await;
    let (_, metrics_json) = metrics_handler(State((state, trigger))).await;

    assert!(health_json.0["extraction_progress"].get("masters").is_none());
    assert!(health_json.0["last_extraction_time"].get("masters").is_none());
    assert!(metrics_json.0.get("extraction_progress_masters").is_none());
}

#[tokio::test]
async fn test_health_and_metrics_report_skipped_lines() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    {
        let mut s = state.write().await;
        s.skipped_lines.add(DataType::Artists, 3);
        s.skipped_lines.add(DataType::Releases, 2);
    }
    let trigger = Arc::new(Mutex::new(None::<bool>));

    let (_, health) = health_handler(State((state.clone(), trigger.clone()))).await;
    assert_eq!(health.0["skipped_lines"]["artists"], 3);
    assert_eq!(health.0["skipped_lines"]["labels"], 0);
    assert_eq!(health.0["skipped_lines"]["releases"], 2);
    assert_eq!(health.0["skipped_lines"]["total"], 5);

    let (_, metrics) = metrics_handler(State((state, trigger))).await;
    assert_eq!(metrics.0["skipped_lines_total"], 5);
}

// ── access control ──────────────────────────────────────────────────

use tower::ServiceExt;

fn server_with_token(token: Option<&str>) -> (HealthServer, Arc<Mutex<Option<bool>>>) {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    (HealthServer::new(0, state, trigger.clone()).with_trigger_token(token.map(str::to_string)), trigger)
}

fn trigger_request(auth: Option<&str>) -> axum::http::Request<axum::body::Body> {
    let mut b = axum::http::Request::builder().method("POST").uri("/trigger").header("content-type", "application/json");
    if let Some(a) = auth {
        b = b.header("authorization", a);
    }
    b.body(axum::body::Body::from(r#"{"force_reprocess": true}"#)).unwrap()
}

#[test]
fn test_listens_on_loopback_by_default() {
    let (server, _) = server_with_token(None);
    assert!(server.bind.is_loopback());
}

#[tokio::test]
async fn test_trigger_without_token_configured_is_disabled() {
    let (server, trigger) = server_with_token(None);
    let resp = server.router().oneshot(trigger_request(Some("Bearer anything"))).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(*trigger.lock().await, None);
}

#[tokio::test]
async fn test_trigger_rejects_missing_and_wrong_credentials() {
    let (server, trigger) = server_with_token(Some("s3cret"));
    for auth in [None, Some("Bearer wrong"), Some("Bearer s3cre"), Some("Bearer s3cret2"), Some("s3cret"), Some("Basic s3cret")] {
        let resp = server.router().oneshot(trigger_request(auth)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "auth={auth:?}");
    }
    assert_eq!(*trigger.lock().await, None, "a rejected request must not request a run");
}

#[tokio::test]
async fn test_trigger_accepts_the_token() {
    let (server, trigger) = server_with_token(Some("s3cret"));
    let resp = server.router().oneshot(trigger_request(Some("Bearer s3cret"))).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    assert_eq!(*trigger.lock().await, Some(true));
}

#[tokio::test]
async fn test_read_endpoints_need_no_token() {
    let (server, _) = server_with_token(Some("s3cret"));
    let req = axum::http::Request::builder().uri("/health").body(axum::body::Body::empty()).unwrap();
    assert_eq!(server.router().oneshot(req).await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn test_no_cors_headers_on_preflight_or_responses() {
    let (server, _) = server_with_token(Some("s3cret"));
    let preflight = axum::http::Request::builder()
        .method("OPTIONS")
        .uri("/trigger")
        .header("origin", "http://evil.example")
        .header("access-control-request-method", "POST")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = server.router().oneshot(preflight).await.unwrap();
    assert!(resp.headers().get("access-control-allow-origin").is_none());
    assert_ne!(resp.status(), StatusCode::OK);

    let req = axum::http::Request::builder()
        .uri("/health")
        .header("origin", "http://evil.example")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = server.router().oneshot(req).await.unwrap();
    assert!(resp.headers().get("access-control-allow-origin").is_none());
}

/// A failed last run reports unhealthy with 503; any other state is 200 healthy.
#[tokio::test]
async fn test_health_handler_reports_failed_run_as_unhealthy() {
    let state = Arc::new(RwLock::new(ExtractorState::default()));
    let trigger = Arc::new(Mutex::new(None::<bool>));
    for ok in [ExtractionStatus::Idle, ExtractionStatus::Running, ExtractionStatus::Completed, ExtractionStatus::Waiting] {
        state.write().await.extraction_status = ok;
        let (status, json) = health_handler(State((state.clone(), trigger.clone()))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json.0["status"], "healthy");
    }
    {
        let mut s = state.write().await;
        s.extraction_status = ExtractionStatus::Failed;
        s.record_error("publish failed".to_string());
    }
    let (status, json) = health_handler(State((state, trigger))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json.0["status"], "unhealthy");
    assert_eq!(json.0["extraction_status"], "failed");
    assert_eq!(json.0["errors"][0], "publish failed");
}

/// A control port that is already taken is an error at bind time, naming the address, so the
/// service can stop at once instead of running without `/health` and `/trigger`.
#[tokio::test]
async fn test_bind_fails_when_the_port_is_taken() {
    let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = taken.local_addr().unwrap().port();
    let server = HealthServer::new(port, Arc::new(RwLock::new(ExtractorState::default())), Arc::new(Mutex::new(None::<bool>)));

    let err = server.bind().await.unwrap_err();

    let message = format!("{err:#}");
    assert!(message.contains(&format!("127.0.0.1:{port}")) && message.contains("in use"), "{message}");
}
