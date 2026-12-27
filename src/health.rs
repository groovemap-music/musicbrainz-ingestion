use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Json, Response},
    routing::{get, post},
};
use chrono::Utc;
use serde_json::json;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tower_http::trace::TraceLayer;
use tracing::{error, info};

use crate::runtime::{ExtractionStatus, ExtractorState};

/// Shared state type for all health server handlers
type AppState = (Arc<RwLock<ExtractorState>>, Arc<Mutex<Option<bool>>>);

#[derive(serde::Deserialize)]
pub struct TriggerRequest {
    #[serde(default)]
    pub force_reprocess: bool,
}

pub struct HealthServer {
    bind: IpAddr,
    port: u16,
    trigger_token: Option<String>,
    state: Arc<RwLock<ExtractorState>>,
    trigger: Arc<Mutex<Option<bool>>>,
}

impl HealthServer {
    pub fn new(port: u16, state: Arc<RwLock<ExtractorState>>, trigger: Arc<Mutex<Option<bool>>>) -> Self {
        Self { bind: IpAddr::V4(Ipv4Addr::LOCALHOST), port, trigger_token: None, state, trigger }
    }

    /// The address to listen on. The default is loopback: the control server is reachable from
    /// outside the host or container only when the operator says so (`HEALTH_BIND`).
    pub fn with_bind(mut self, bind: IpAddr) -> Self {
        self.bind = bind;
        self
    }

    /// The token `POST /trigger` requires as `Authorization: Bearer <token>`. Without one,
    /// `/trigger` is disabled: a run, a forced reprocess in particular, republishes the whole
    /// dump to every consumer, so it is never open to whoever can reach the port.
    pub fn with_trigger_token(mut self, token: Option<String>) -> Self {
        self.trigger_token = token.filter(|t| !t.is_empty());
        self
    }

    /// The routes. There is no CORS layer: nothing here is meant for a browser, and a
    /// permissive one let any web page the operator opened call `/trigger`.
    pub fn router(&self) -> Router {
        let trigger_route = Router::new()
            .route("/trigger", post(trigger_handler))
            .route_layer(middleware::from_fn_with_state(self.trigger_token.clone(), require_trigger_token));

        Router::new()
            .route("/health", get(health_handler))
            .route("/metrics", get(metrics_handler))
            .route("/ready", get(ready_handler))
            .merge(trigger_route)
            .layer(TraceLayer::new_for_http())
            .with_state((self.state.clone(), self.trigger.clone()))
    }

    /// Take the control port. Done before the service starts working, so a taken port stops it
    /// at once with the cause instead of leaving a service that runs without `/health` and
    /// `/trigger`.
    pub async fn bind(&self) -> anyhow::Result<tokio::net::TcpListener> {
        let addr = SocketAddr::new(self.bind, self.port);
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| anyhow::anyhow!("Cannot bind the control server to {addr}: {e}"))?;
        info!("🏥 Health server listening on {}", listener.local_addr().unwrap_or(addr));
        Ok(listener)
    }

    /// Serve on a listener taken with [`HealthServer::bind`].
    pub async fn serve(self, listener: tokio::net::TcpListener) -> anyhow::Result<()> {
        axum::serve(listener, self.router()).await.map_err(|e| {
            error!("Health server error: {:#}", e);
            e.into()
        })
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let listener = self.bind().await?;
        self.serve(listener).await
    }
}

/// Compare without stopping at the first differing byte, so response timing does not leak how
/// much of a guessed token was right.
fn token_matches(given: &[u8], expected: &[u8]) -> bool {
    let mut diff = given.len() ^ expected.len();
    for (i, e) in expected.iter().enumerate() {
        diff |= (given.get(i).copied().unwrap_or(0) ^ e) as usize;
    }
    diff == 0
}

async fn require_trigger_token(State(token): State<Option<String>>, request: Request, next: Next) -> Response {
    let Some(expected) = token else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "trigger_disabled", "reason": "no trigger token is configured (TRIGGER_TOKEN)"})),
        )
            .into_response();
    };
    let given = request.headers().get(AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    match given {
        Some(given) if token_matches(given.as_bytes(), expected.as_bytes()) => next.run(request).await,
        _ => (StatusCode::UNAUTHORIZED, Json(json!({"status": "unauthorized"}))).into_response(),
    }
}

async fn health_handler(State((state, _)): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    let state = state.read().await;
    // A failed run is unhealthy until the next attempt starts (the loop retries it, and
    // POST /trigger can), the same words and code as discogs-ingestion. Answering 200 hid the
    // failure from the container health check and from anything that reads only the code.
    // A run that is waiting for its next schedule is healthy: that is the normal idle state.
    let code = if state.extraction_status == ExtractionStatus::Failed {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    (code, Json(health_json(&state)))
}

/// The `/health` body for `state`.
pub(crate) fn health_json(state: &ExtractorState) -> serde_json::Value {
    let status = if state.extraction_status == ExtractionStatus::Failed {
        "unhealthy"
    } else {
        "healthy"
    };
    json!({
        "status": status,
        "service": "musicbrainz-ingestion",
        "extraction_status": state.extraction_status.as_str(),
        "extraction_progress": {
            "artists": state.extraction_progress.artists,
            "labels": state.extraction_progress.labels,
            "release_groups": state.extraction_progress.release_groups,
            "releases": state.extraction_progress.releases,
            "total": state.extraction_progress.total(),
        },
        // Unparsable dump lines skipped this run. Non-zero means records were never published,
        // whether or not the file was failed for it (MUSICBRAINZ_MAX_SKIPPED_LINES).
        "skipped_lines": {
            "artists": state.skipped_lines.artists,
            "labels": state.skipped_lines.labels,
            "release_groups": state.skipped_lines.release_groups,
            "releases": state.skipped_lines.releases,
            "total": state.skipped_lines.total(),
        },
        // The run's error count and its newest error messages (bounded), so a failed parse,
        // batch or publish is visible without reading the logs or the state marker.
        "error_count": state.error_count,
        "errors": state.recent_errors,
        "last_extraction_time": {
            "artists": state.last_extraction_time.get(&crate::types::DataType::Artists).map(|t| t.elapsed().as_secs_f64()),
            "labels": state.last_extraction_time.get(&crate::types::DataType::Labels).map(|t| t.elapsed().as_secs_f64()),
            "release_groups": state.last_extraction_time.get(&crate::types::DataType::ReleaseGroups).map(|t| t.elapsed().as_secs_f64()),
            "releases": state.last_extraction_time.get(&crate::types::DataType::Releases).map(|t| t.elapsed().as_secs_f64()),
        },
        "timestamp": Utc::now().to_rfc3339(),
    })
}

async fn metrics_handler(State((state, _)): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    let state = state.read().await;

    let metrics = json!({
        "extraction_progress_artists": state.extraction_progress.artists,
        "extraction_progress_labels": state.extraction_progress.labels,
        // MusicBrainz-only type — omitting it made the per-type counters sum to less
        // than extraction_progress_total on the extractor-musicbrainz instance.
        "extraction_progress_release_groups": state.extraction_progress.release_groups,
        "extraction_progress_releases": state.extraction_progress.releases,
        "extraction_progress_total": state.extraction_progress.total(),
        "completed_files": state.completed_files.len(),
        "active_connections": state.active_connections.len(),
        "error_count": state.error_count,
        "skipped_lines_total": state.skipped_lines.total(),
    });

    (StatusCode::OK, Json(metrics))
}

async fn ready_handler(State((state, _)): State<AppState>) -> StatusCode {
    let state = state.read().await;

    // Service is ready if it has started processing (running/completed) or
    // has active connections or completed files. During initial startup
    // (before first AMQP connection), check extraction_status to avoid
    // returning 503 for the entire download phase.
    if state.extraction_status != ExtractionStatus::Idle || !state.active_connections.is_empty() || !state.completed_files.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

pub async fn trigger_handler(State((state, trigger)): State<AppState>, body: Option<Json<TriggerRequest>>) -> (StatusCode, Json<serde_json::Value>) {
    let force_reprocess = body.map(|b| b.force_reprocess).unwrap_or(false);

    {
        let mut t = trigger.lock().await;
        let state = state.read().await;
        if state.extraction_status == ExtractionStatus::Running {
            return (StatusCode::CONFLICT, Json(json!({"status": "already_running"})));
        }
        drop(state);
        *t = Some(force_reprocess);
    }
    info!("🔄 Extraction triggered via API (force_reprocess={})", force_reprocess);

    (StatusCode::ACCEPTED, Json(json!({"status": "started", "force_reprocess": force_reprocess})))
}

#[cfg(test)]
#[path = "tests/health_tests.rs"]
mod tests;
