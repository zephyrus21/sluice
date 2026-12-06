mod admin;
pub mod clickhouse;
pub mod consumer;
pub mod inspect;
pub mod kafka;
pub mod meta;
pub mod writer;

use std::{
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use prost::Message;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sluice_core::{
    dedup::{self, Dedup, Seen},
    event::{Event, IngestBatch, normalize, validate_tenant},
};
use tokio::sync::{mpsc, oneshot};

const MAX_BATCH_EVENTS: usize = 1000;

/// Normalized events handed to the sink. The sink sends `ack` once the batch is safe.
pub struct Batch {
    pub events: Vec<Event>,
    pub ack: oneshot::Sender<()>,
}

pub struct AppState {
    pub api_key_hash: [u8; 32],
    pub dedup: Dedup,
    pub tx: mpsc::Sender<Batch>,
    /// Live Meta pixels for the admin API; None when the Meta destination is off.
    pub meta_pixels: Option<meta::Pixels>,
}

pub fn hash_api_key(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/v1/events", post(http_ingest))
        .route("/healthz", get(|| async { "ok" }))
        .route("/admin/meta/pixels", get(admin::list))
        .route(
            "/admin/meta/pixels/{tenant}",
            put(admin::put).delete(admin::delete),
        )
        .with_state(state)
}

#[derive(Serialize)]
pub struct IngestResponse {
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: Vec<Rejection>,
}

#[derive(Serialize)]
pub struct Rejection {
    pub index: usize,
    pub error: String,
}

pub enum IngestError {
    BadRequest(String),
    /// An event id is in flight from another request; the caller retries once that batch is acked.
    Pending,
    QueueFull,
    NotAcked,
}

#[tracing::instrument(name = "ingest", skip_all, fields(tenant, events))]
async fn http_ingest(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let started = Instant::now();
    let response = ingest_batch(state, &headers, body).await;
    metrics::counter!("sluice_ingest_requests_total", "status" => response.status().as_u16().to_string())
        .increment(1);
    metrics::histogram!("sluice_ingest_request_duration_seconds")
        .record(started.elapsed().as_secs_f64());
    response
}

async fn ingest_batch(state: Arc<AppState>, headers: &HeaderMap, body: Bytes) -> Response {
    // Auth before parsing, so unauthenticated clients can't make us parse up to 2 MB of JSON.
    if !authorized(headers, &state.api_key_hash) {
        return (StatusCode::UNAUTHORIZED, "invalid api key").into_response();
    }
    let batch: IngestBatch = match serde_json::from_slice(&body) {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("invalid body: {e}")).into_response(),
    };
    match ingest(&state, batch, "http").await {
        Ok(response) => Json(response).into_response(),
        Err(IngestError::BadRequest(m)) => (StatusCode::BAD_REQUEST, m).into_response(),
        Err(IngestError::Pending) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
            "event pending from an in-flight request",
        )
            .into_response(),
        Err(IngestError::QueueFull) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
            "queue full",
        )
            .into_response(),
        Err(IngestError::NotAcked) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "batch not acknowledged").into_response()
        }
    }
}

/// Validate, dedup and enqueue one batch, and wait until the WAL has acked it. `source` labels the metrics.
pub async fn ingest(
    state: &Arc<AppState>,
    batch: IngestBatch,
    source: &'static str,
) -> Result<IngestResponse, IngestError> {
    if let Err(e) = validate_tenant(&batch.tenant_id) {
        return Err(IngestError::BadRequest(e.to_string()));
    }
    if !(1..=MAX_BATCH_EVENTS).contains(&batch.events.len()) {
        return Err(IngestError::BadRequest(
            "events must hold 1 to 1000 items".to_string(),
        ));
    }
    // Span fields are recorded only for a batch that passed validation. Kafka's span has no such fields, so this is a no-op there.
    let span = tracing::Span::current();
    span.record("tenant", batch.tenant_id.as_str());
    span.record("events", batch.events.len());

    let now = Instant::now();
    let now_unix = unix_now();
    let mut events = Vec::new();
    let mut keys = Vec::new();
    let mut duplicates = 0;
    let mut pending = false;
    let mut rejected = Vec::new();
    for (index, raw) in batch.events.into_iter().enumerate() {
        match normalize(&batch.tenant_id, raw, now_unix) {
            Err(e) => rejected.push(Rejection {
                index,
                error: e.to_string(),
            }),
            // The WAL rejects oversized records, and the writer aborts on any WAL error, so refuse them here.
            Ok(ev) if ev.encoded_len() > sluice_wal::MAX_PAYLOAD => rejected.push(Rejection {
                index,
                error: format!("event exceeds {} bytes", sluice_wal::MAX_PAYLOAD),
            }),
            Ok(ev) => {
                let key = dedup::key(&ev.tenant_id, &ev.event_id);
                match state.dedup.insert(key, now) {
                    Seen::New => {
                        keys.push(key);
                        events.push(ev);
                    }
                    Seen::Duplicate => duplicates += 1,
                    // Same id twice in this request: a duplicate, not another request's in-flight batch.
                    Seen::Pending if keys.contains(&key) => duplicates += 1,
                    Seen::Pending => pending = true,
                }
            }
        }
    }
    if pending {
        // Enqueue nothing: the client retries the whole request once the in-flight batch is acked.
        forget(state, &keys);
        return Err(IngestError::Pending);
    }

    let accepted = events.len();
    if accepted > 0 {
        let (ack, ack_rx) = oneshot::channel();
        let sent = state.tx.try_send(Batch { events, ack });
        metrics::gauge!("sluice_queue_depth")
            .set((state.tx.max_capacity() - state.tx.capacity()) as f64);
        if sent.is_err() {
            forget(state, &keys);
            return Err(IngestError::QueueFull);
        }
        // Commit (or forget) in a spawned task: if the client disconnects, axum drops this handler at the
        // await below, but the batch is already queued and will be written, so its keys must still commit.
        let st = Arc::clone(state);
        let acked = tokio::spawn(async move {
            let ok = ack_rx.await.is_ok();
            for &key in &keys {
                if ok {
                    st.dedup.commit(key);
                } else {
                    st.dedup.remove(key);
                }
            }
            ok
        });
        if !matches!(acked.await, Ok(true)) {
            return Err(IngestError::NotAcked);
        }
    }

    metrics::counter!("sluice_ingest_events_total", "outcome" => "accepted", "source" => source)
        .increment(accepted as u64);
    metrics::counter!("sluice_ingest_events_total", "outcome" => "duplicate", "source" => source)
        .increment(duplicates as u64);
    metrics::counter!("sluice_ingest_events_total", "outcome" => "rejected", "source" => source)
        .increment(rejected.len() as u64);
    Ok(IngestResponse {
        accepted,
        duplicates,
        rejected,
    })
}

fn authorized(headers: &HeaderMap, expected: &[u8; 32]) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|token| &hash_api_key(token) == expected)
}

/// Undo dedup records for a batch that was not written, so the client's retry is not dropped.
fn forget(state: &AppState, keys: &[u64]) {
    for &key in keys {
        state.dedup.remove(key);
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}
