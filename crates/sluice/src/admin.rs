//! Runtime Meta pixel management. Held in memory only: tokens are never written to disk,
//! so pixels added here are gone after a restart (the destinations file still loads at startup).

use std::sync::{Arc, PoisonError};

use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sluice_core::event::validate_tenant;

use crate::{
    AppState, authorized,
    meta::{PixelConfig, Pixels},
};

/// PUT body. No Debug derive: it holds a token.
#[derive(Deserialize)]
struct PixelInput {
    pixel_id: String,
    access_token: String,
    test_event_code: Option<String>,
}

/// What GET returns: everything except the token.
#[derive(Serialize)]
struct PixelView<'a> {
    tenant_id: &'a str,
    pixel_id: &'a str,
    test_event_code: Option<&'a str>,
}

fn bad_request(msg: impl Into<String>) -> Response {
    (StatusCode::BAD_REQUEST, msg.into()).into_response()
}

/// Auth first (same API key as ingest), then the registry, which exists only when Meta is enabled.
fn registry<'a>(state: &'a AppState, headers: &HeaderMap) -> Result<&'a Pixels, Response> {
    if !authorized(headers, &state.api_key_hash) {
        return Err((StatusCode::UNAUTHORIZED, "invalid api key").into_response());
    }
    state.meta_pixels.as_ref().ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            "meta destination not enabled; start sluice with --destinations",
        )
            .into_response()
    })
}

pub(crate) async fn list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let pixels = match registry(&state, &headers) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let map = pixels.read().unwrap_or_else(PoisonError::into_inner);
    let mut view: Vec<PixelView> = map
        .values()
        .map(|p| PixelView {
            tenant_id: &p.tenant_id,
            pixel_id: &p.pixel_id,
            test_event_code: p.test_event_code.as_deref(),
        })
        .collect();
    view.sort_by_key(|p| p.tenant_id);
    Json(view).into_response()
}

pub(crate) async fn put(
    State(state): State<Arc<AppState>>,
    Path(tenant): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let pixels = match registry(&state, &headers) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let input: PixelInput = match serde_json::from_slice(&body) {
        Ok(i) => i,
        Err(e) => return bad_request(format!("invalid body: {e}")),
    };
    if let Err(e) = validate_tenant(&tenant) {
        return bad_request(e.to_string());
    }
    let pixel_id = input.pixel_id.trim();
    if pixel_id.is_empty() || !pixel_id.bytes().all(|b| b.is_ascii_digit()) {
        return bad_request("pixel_id must be digits");
    }
    let token = input.access_token.trim();
    if token.is_empty() {
        return bad_request("access_token must not be empty");
    }
    let pixel = PixelConfig {
        tenant_id: tenant.clone(),
        pixel_id: pixel_id.to_owned(),
        access_token_env: String::new(),
        test_event_code: input
            .test_event_code
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty()),
        access_token: token.to_owned(),
    };
    pixels
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(tenant.clone(), pixel);
    tracing::info!(tenant, pixel = pixel_id, "meta pixel set via admin api");
    StatusCode::OK.into_response()
}

pub(crate) async fn delete(
    State(state): State<Arc<AppState>>,
    Path(tenant): Path<String>,
    headers: HeaderMap,
) -> Response {
    let pixels = match registry(&state, &headers) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let removed = pixels
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&tenant);
    match removed {
        Some(_) => {
            tracing::info!(tenant, "meta pixel removed via admin api");
            StatusCode::NO_CONTENT.into_response()
        }
        None => (StatusCode::NOT_FOUND, "no meta pixel for this tenant").into_response(),
    }
}
