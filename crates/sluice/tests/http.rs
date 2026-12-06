use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
    response::Response,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sluice::{AppState, Batch, hash_api_key, router};
use sluice_core::dedup::Dedup;
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

mod common;
use common::spawn_memory_sink;

const KEY: &str = "test-key";

fn new_state(capacity: usize) -> (Arc<AppState>, mpsc::Receiver<Batch>) {
    let (tx, rx) = mpsc::channel(capacity);
    let state = Arc::new(AppState {
        api_key_hash: hash_api_key(KEY),
        dedup: Dedup::new(Duration::from_secs(600)),
        tx,
        meta_pixels: None,
    });
    (state, rx)
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn event(id: &str) -> Value {
    json!({
        "event_id": id,
        "event_name": "page_view",
        "event_time": now_unix(),
        "consent": {"marketing": true, "analytics": true}
    })
}

fn batch(events: Vec<Value>) -> Value {
    json!({"tenant_id": "acme", "events": events})
}

async fn post(app: Router, key: Option<&str>, body: Value) -> Response {
    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/events")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(k) = key {
        req = req.header(header::AUTHORIZATION, format!("Bearer {k}"));
    }
    app.oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap()
}

async fn json_body(res: Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn rejects_missing_or_wrong_key() {
    let (state, rx) = new_state(8);
    spawn_memory_sink(rx);
    let app = router(state);
    let body = batch(vec![event("a")]);

    let res = post(app.clone(), None, body.clone()).await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    let res = post(app, Some("wrong"), body).await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn valid_batch_is_accepted_then_deduplicated() {
    let (state, rx) = new_state(8);
    spawn_memory_sink(rx);
    let app = router(state);
    let body = batch(vec![event("a"), event("b")]);

    let res = post(app.clone(), Some(KEY), body.clone()).await;
    assert_eq!(res.status(), StatusCode::OK);
    let v = json_body(res).await;
    assert_eq!(v["accepted"], 2);
    assert_eq!(v["duplicates"], 0);

    let res = post(app, Some(KEY), body).await;
    let v = json_body(res).await;
    assert_eq!(v["accepted"], 0);
    assert_eq!(v["duplicates"], 2);
}

#[tokio::test]
async fn mixed_batch_reports_rejections_by_index() {
    let (state, rx) = new_state(8);
    spawn_memory_sink(rx);
    let app = router(state);
    let mut bad = event("bad");
    bad["event_name"] = json!("Bad Name");
    let body = batch(vec![event("good"), bad, event("good2")]);

    let v = json_body(post(app, Some(KEY), body).await).await;
    assert_eq!(v["accepted"], 2);
    assert_eq!(v["rejected"].as_array().unwrap().len(), 1);
    assert_eq!(v["rejected"][0]["index"], 1);
    assert!(v["rejected"][0]["error"].is_string());
}

#[tokio::test]
async fn more_than_1000_events_is_400() {
    let (state, rx) = new_state(8);
    spawn_memory_sink(rx);
    let app = router(state);
    let events: Vec<Value> = (0..1001).map(|i| event(&format!("e{i}"))).collect();

    let res = post(app, Some(KEY), batch(events)).await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn full_queue_sheds_with_503_then_retry_is_accepted() {
    let (state, rx) = new_state(1);
    // Fill the single queue slot; no sink is running yet.
    let (ack, ack_rx) = oneshot::channel();
    state
        .tx
        .try_send(Batch {
            events: vec![],
            ack,
        })
        .unwrap();
    let app = router(state);
    let body = batch(vec![event("retry-me")]);

    let res = post(app.clone(), Some(KEY), body.clone()).await;
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(res.headers()[header::RETRY_AFTER], "1");

    spawn_memory_sink(rx);
    // Wait until the sink has drained the filler, so the slot is free for the retry.
    ack_rx.await.unwrap();
    let res = post(app, Some(KEY), body).await;
    assert_eq!(res.status(), StatusCode::OK);
    let v = json_body(res).await;
    assert_eq!(v["accepted"], 1);
    assert_eq!(v["duplicates"], 0);
}

#[tokio::test]
async fn auth_is_checked_before_the_body_is_parsed() {
    let (state, _rx) = new_state(8);
    let req = Request::builder()
        .method("POST")
        .uri("/v1/events")
        .body(Body::from("{not json"))
        .unwrap();
    let resp = router(state).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn event_too_large_for_the_wal_is_rejected_not_queued() {
    let (state, rx) = new_state(8);
    spawn_memory_sink(rx);
    let mut big = event("big");
    big["custom"] = json!({ "blob": "x".repeat(sluice_wal::MAX_PAYLOAD + 1) });
    let res = post(router(state), Some(KEY), batch(vec![big, event("ok")])).await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = json_body(res).await;
    assert_eq!(body["accepted"], 1);
    assert_eq!(body["rejected"][0]["index"], 0);
}

#[tokio::test]
async fn request_for_an_unacked_event_is_503_until_the_first_is_acked() {
    let (state, mut rx) = new_state(8);
    let app = router(state);
    let body = batch(vec![event("a1")]);

    // No sink yet: the first request sits in the queue waiting for its ack.
    let first = tokio::spawn(post(app.clone(), Some(KEY), body.clone()));
    let in_flight = rx.recv().await.unwrap();

    let res = post(app.clone(), Some(KEY), body.clone()).await;
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(res.headers()[header::RETRY_AFTER], "1");

    in_flight.ack.send(()).unwrap();
    let res = first.await.unwrap();
    assert_eq!(json_body(res).await["accepted"], 1);

    spawn_memory_sink(rx);
    let res = post(app, Some(KEY), body).await;
    assert_eq!(res.status(), StatusCode::OK);
    let v = json_body(res).await;
    assert_eq!(v["accepted"], 0);
    assert_eq!(v["duplicates"], 1);
}

#[tokio::test]
async fn same_event_twice_in_one_request_is_a_duplicate_not_a_503() {
    let (state, rx) = new_state(8);
    spawn_memory_sink(rx);
    let app = router(state);

    let res = post(app, Some(KEY), batch(vec![event("twice"), event("twice")])).await;
    assert_eq!(res.status(), StatusCode::OK);
    let v = json_body(res).await;
    assert_eq!(v["accepted"], 1);
    assert_eq!(v["duplicates"], 1);
}

#[tokio::test]
async fn client_disconnect_after_enqueue_still_commits_dedup() {
    let (state, mut rx) = new_state(8);
    let app = router(state);
    let body = batch(vec![event("gone")]);

    // Request A is queued, then the client disconnects (axum drops the handler future).
    let first = tokio::spawn(post(app.clone(), Some(KEY), body.clone()));
    let in_flight = rx.recv().await.unwrap();
    first.abort();
    let _ = first.await;

    // The batch is still written and acked by the WAL writer.
    in_flight.ack.send(()).unwrap();
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    // The client's retry must be a duplicate, not stuck in 503 for the dedup window.
    spawn_memory_sink(rx);
    let res = post(app, Some(KEY), body).await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(json_body(res).await["duplicates"], 1);
}
