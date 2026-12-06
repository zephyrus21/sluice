//! Runtime Meta pixel management: /admin/meta/pixels.

use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    body::Body,
    http::{Request, StatusCode, header},
    response::Response,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sluice::{AppState, hash_api_key, meta::Pixels, router};
use sluice_core::dedup::Dedup;
use tokio::sync::mpsc;
use tower::ServiceExt;

const KEY: &str = "test-key";
const TOKEN: &str = "tok-SECRET-123";

fn state(pixels: Option<Pixels>) -> Arc<AppState> {
    let (tx, _rx) = mpsc::channel(1);
    Arc::new(AppState {
        api_key_hash: hash_api_key(KEY),
        dedup: Dedup::new(Duration::from_secs(600)),
        tx,
        meta_pixels: pixels,
    })
}

fn registry() -> Pixels {
    Pixels::new(std::sync::RwLock::new(HashMap::new()))
}

async fn call(
    state: &Arc<AppState>,
    method: &str,
    uri: &str,
    key: Option<&str>,
    body: Option<Value>,
) -> Response {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(k) = key {
        req = req.header(header::AUTHORIZATION, format!("Bearer {k}"));
    }
    let body = match body {
        Some(b) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(b.to_string())
        }
        None => Body::empty(),
    };
    router(Arc::clone(state))
        .oneshot(req.body(body).unwrap())
        .await
        .unwrap()
}

async fn text(resp: Response) -> String {
    String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap()
}

fn pixel_body() -> Value {
    json!({"pixel_id": "123", "access_token": TOKEN, "test_event_code": "TEST1"})
}

#[tokio::test]
async fn requires_the_api_key() {
    let s = state(Some(registry()));
    for (method, body) in [("GET", None), ("PUT", Some(pixel_body())), ("DELETE", None)] {
        let uri = if method == "GET" {
            "/admin/meta/pixels"
        } else {
            "/admin/meta/pixels/acme"
        };
        let resp = call(&s, method, uri, Some("wrong"), body).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method}");
    }
}

#[tokio::test]
async fn put_adds_a_pixel_and_get_lists_it_without_the_token() {
    let pixels = registry();
    let s = state(Some(Arc::clone(&pixels)));

    let resp = call(
        &s,
        "PUT",
        "/admin/meta/pixels/acme",
        Some(KEY),
        Some(pixel_body()),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let stored = pixels.read().unwrap()["acme"].clone();
    assert_eq!(stored.pixel_id, "123");
    assert_eq!(stored.access_token, TOKEN);

    let resp = call(&s, "GET", "/admin/meta/pixels", Some(KEY), None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = text(resp).await;
    assert!(!body.contains(TOKEN), "token leaked: {body}");
    let list: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        list,
        json!([{"tenant_id": "acme", "pixel_id": "123", "test_event_code": "TEST1"}])
    );
}

#[tokio::test]
async fn put_replaces_and_delete_removes() {
    let pixels = registry();
    let s = state(Some(Arc::clone(&pixels)));
    call(
        &s,
        "PUT",
        "/admin/meta/pixels/acme",
        Some(KEY),
        Some(pixel_body()),
    )
    .await;
    let replaced = json!({"pixel_id": "456", "access_token": "tok-2"});
    assert_eq!(
        call(
            &s,
            "PUT",
            "/admin/meta/pixels/acme",
            Some(KEY),
            Some(replaced)
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(pixels.read().unwrap()["acme"].pixel_id, "456");

    assert_eq!(
        call(&s, "DELETE", "/admin/meta/pixels/acme", Some(KEY), None)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    assert!(pixels.read().unwrap().is_empty());
    assert_eq!(
        call(&s, "DELETE", "/admin/meta/pixels/acme", Some(KEY), None)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn rejects_invalid_input() {
    let s = state(Some(registry()));
    let cases = [
        ("/admin/meta/pixels/bad%20tenant", pixel_body()),
        (
            "/admin/meta/pixels/acme",
            json!({"pixel_id": "12a", "access_token": TOKEN}),
        ),
        (
            "/admin/meta/pixels/acme",
            json!({"pixel_id": "123", "access_token": "  "}),
        ),
    ];
    for (uri, body) in cases {
        let resp = call(&s, "PUT", uri, Some(KEY), Some(body.clone())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{uri} {body}");
    }
}

#[tokio::test]
async fn is_404_when_meta_is_not_enabled() {
    let s = state(None);
    let resp = call(
        &s,
        "PUT",
        "/admin/meta/pixels/acme",
        Some(KEY),
        Some(pixel_body()),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert!(text(resp).await.contains("--destinations"));
}
