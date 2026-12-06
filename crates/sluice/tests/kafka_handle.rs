//! The per-message Kafka decision, without a broker: skip, store, retry, or stop.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};
use sluice::{
    AppState, Batch, hash_api_key,
    kafka::{Action, handle},
};
use sluice_core::dedup::{self, Dedup};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

mod common;
use common::spawn_memory_sink;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn event(id: &str) -> Value {
    json!({
        "event_id": id,
        "event_name": "page_view",
        "event_time": now_secs(),
        "consent": {"marketing": true, "analytics": true}
    })
}

fn valid_payload() -> Vec<u8> {
    json!({"tenant_id": "acme", "events": [event("e1"), event("e2")]})
        .to_string()
        .into_bytes()
}

fn state_with_sink() -> (Arc<AppState>, JoinHandle<u64>) {
    let (tx, rx) = mpsc::channel(8);
    let sink = spawn_memory_sink(rx);
    let state = Arc::new(AppState {
        api_key_hash: hash_api_key("k"),
        dedup: Dedup::new(Duration::from_secs(600)),
        tx,
        meta_pixels: None,
    });
    (state, sink)
}

#[tokio::test]
async fn valid_batch_is_stored() {
    let (s, sink) = state_with_sink();
    assert_eq!(handle(&s, Some(&valid_payload())).await, Action::Store);
    drop(s);
    assert_eq!(sink.await.unwrap(), 2);
}

#[tokio::test]
async fn null_payload_is_skipped() {
    let (s, sink) = state_with_sink();
    assert_eq!(handle(&s, None).await, Action::Store);
    drop(s);
    assert_eq!(sink.await.unwrap(), 0);
}

#[tokio::test]
async fn bad_batches_are_skipped() {
    let (s, sink) = state_with_sink();
    let too_many: Vec<Value> = (0..1001).map(|i| event(&format!("e{i}"))).collect();
    let payloads = [
        b"not json".to_vec(),
        json!({"tenant_id": "acme", "events": []})
            .to_string()
            .into_bytes(),
        json!({"tenant_id": "acme", "events": too_many})
            .to_string()
            .into_bytes(),
        json!({"tenant_id": "bad tenant", "events": [event("e1")]})
            .to_string()
            .into_bytes(),
    ];
    for payload in &payloads {
        assert_eq!(handle(&s, Some(payload)).await, Action::Store);
    }
    drop(s);
    assert_eq!(sink.await.unwrap(), 0);
}

#[tokio::test]
async fn partly_rejected_batch_is_stored() {
    let (s, sink) = state_with_sink();
    let payload = json!({
        "tenant_id": "acme",
        "events": [
            event("e1"),
            {"event_id": "e2", "event_name": "purchase", "event_time": now_secs(),
             "consent": {"marketing": true, "analytics": true}}
        ]
    })
    .to_string()
    .into_bytes();
    assert_eq!(handle(&s, Some(&payload)).await, Action::Store);
    drop(s);
    assert_eq!(sink.await.unwrap(), 1);
}

#[tokio::test]
async fn pending_event_is_retried() {
    let (s, sink) = state_with_sink();
    s.dedup.insert(dedup::key("acme", "e1"), Instant::now());
    let payload = json!({"tenant_id": "acme", "events": [event("e1")]})
        .to_string()
        .into_bytes();
    assert_eq!(handle(&s, Some(&payload)).await, Action::Retry);
    drop(s);
    assert_eq!(sink.await.unwrap(), 0);
}

#[tokio::test]
async fn full_queue_is_retried() {
    let (tx, _rx) = mpsc::channel(1);
    tx.try_send(Batch {
        events: Vec::new(),
        ack: oneshot::channel().0,
    })
    .unwrap();
    let s = Arc::new(AppState {
        api_key_hash: hash_api_key("k"),
        dedup: Dedup::new(Duration::from_secs(600)),
        tx,
        meta_pixels: None,
    });
    assert_eq!(handle(&s, Some(&valid_payload())).await, Action::Retry);
}

#[tokio::test]
async fn writer_gone_stops() {
    let (tx, mut rx) = mpsc::channel(8);
    // Receive the batch and drop it without acking, as a dead writer would.
    tokio::spawn(async move {
        let _ = rx.recv().await;
    });
    let s = Arc::new(AppState {
        api_key_hash: hash_api_key("k"),
        dedup: Dedup::new(Duration::from_secs(600)),
        tx,
        meta_pixels: None,
    });
    assert_eq!(handle(&s, Some(&valid_payload())).await, Action::Stop);
}
