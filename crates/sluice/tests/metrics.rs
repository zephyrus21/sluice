//! The ingest counters render through the Prometheus exporter after a real handler call.

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    http::{Request, header},
};
use metrics_exporter_prometheus::PrometheusBuilder;
use serde_json::json;
use sluice::{AppState, hash_api_key, router};
use sluice_core::dedup::Dedup;
use tokio::sync::mpsc;
use tower::ServiceExt;

mod common;
use common::spawn_memory_sink;

#[test]
fn ingest_counters_render() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let body = json!({
        "tenant_id": "acme",
        "events": [{
            "event_id": "e1",
            "event_name": "page_view",
            "event_time": now,
            "consent": {"marketing": true, "analytics": true}
        }]
    });

    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (tx, rx) = mpsc::channel(8);
                let sink = spawn_memory_sink(rx);
                let state = Arc::new(AppState {
                    api_key_hash: hash_api_key("k"),
                    dedup: Dedup::new(Duration::from_secs(600)),
                    tx,
                    meta_pixels: None,
                });
                let req = Request::builder()
                    .method("POST")
                    .uri("/v1/events")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer k")
                    .body(Body::from(body.to_string()))
                    .unwrap();
                let res = router(Arc::clone(&state)).oneshot(req).await.unwrap();
                assert_eq!(res.status(), 200);
                drop(state);
                assert_eq!(sink.await.unwrap(), 1);
            })
    });

    let text = handle.render();
    assert!(
        text.contains(r#"sluice_ingest_requests_total{status="200"} 1"#),
        "{text}"
    );
    assert!(
        text.contains(r#"sluice_ingest_events_total{outcome="accepted",source="http"} 1"#),
        "{text}"
    );
    assert!(
        text.contains("sluice_ingest_request_duration_seconds_count 1"),
        "{text}"
    );
}
