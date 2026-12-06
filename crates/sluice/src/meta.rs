use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use backon::{ExponentialBuilder, Retryable};
use governor::{DefaultDirectRateLimiter, Quota, RateLimiter};
use prost::Message;
use serde::Deserialize;
use serde_json::{Value, json};
use sluice_core::event::Event;
use sluice_wal::Wal;

use crate::consumer::{Delivery, Sink};

/// One Meta pixel. `access_token` is filled from the environment by `parse`. No Debug derive, so it can't be logged by accident.
#[derive(Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PixelConfig {
    pub tenant_id: String,
    pub pixel_id: String,
    pub access_token_env: String,
    pub test_event_code: Option<String>,
    #[serde(skip)]
    pub access_token: String,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct MetaConfig {
    #[serde(default = "default_api_version")]
    pub api_version: String,
    #[serde(default = "default_base_url")]
    pub base_url: String,
    #[serde(default = "default_max_rps")]
    pub max_rps: u32,
    #[serde(default)]
    pub pixels: Vec<PixelConfig>,
}

fn default_api_version() -> String {
    "v26.0".into()
}
fn default_base_url() -> String {
    "https://graph.facebook.com".into()
}
fn default_max_rps() -> u32 {
    50
}

/// Retry and breaker timings. Production uses `Tuning::default()`; tests shrink them.
#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    pub retry_min: Duration,
    pub retry_max: Duration,
    pub open_for: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Tuning {
            retry_min: Duration::from_millis(200),
            retry_max: Duration::from_secs(10),
            open_for: Duration::from_secs(30),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    meta: MetaConfig,
}

/// Pixels by tenant, shared by the Meta sink and the admin API so they can change while running.
pub type Pixels = Arc<RwLock<HashMap<String, PixelConfig>>>;

pub fn load(path: &Path) -> anyhow::Result<MetaConfig> {
    let text = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    parse(&text, |name| std::env::var(name).ok())
}

/// Parses the destinations file and resolves each pixel's token through `lookup`.
pub fn parse(text: &str, lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<MetaConfig> {
    let mut cfg = toml::from_str::<ConfigFile>(text)
        .context("parsing destinations file")?
        .meta;
    let mut tenants = HashSet::new();
    for pixel in &mut cfg.pixels {
        anyhow::ensure!(
            tenants.insert(pixel.tenant_id.clone()),
            "tenant {} has more than one meta pixel",
            pixel.tenant_id
        );
        pixel.access_token = lookup(&pixel.access_token_env).with_context(|| {
            format!(
                "environment variable {} (token for tenant {}) is not set",
                pixel.access_token_env, pixel.tenant_id
            )
        })?;
    }
    Ok(cfg)
}

fn meta_event_name(name: &str) -> &str {
    match name {
        "page_view" => "PageView",
        "view_content" => "ViewContent",
        "add_to_cart" => "AddToCart",
        "initiate_checkout" => "InitiateCheckout",
        "add_payment_info" => "AddPaymentInfo",
        "purchase" => "Purchase",
        "lead" => "Lead",
        "complete_registration" => "CompleteRegistration",
        "search" => "Search",
        "subscribe" => "Subscribe",
        other => other,
    }
}

/// Maps our normalized event to a Meta server event. Hashed identifiers go in arrays; ttclid is never sent.
pub fn to_meta_event(e: &Event) -> Value {
    let mut user_data = serde_json::Map::new();
    if let Some(u) = &e.user {
        for (key, value) in [
            ("em", &u.em),
            ("ph", &u.ph),
            ("external_id", &u.external_id),
        ] {
            if let Some(v) = value {
                user_data.insert(key.into(), json!([v]));
            }
        }
        for (key, value) in [
            ("client_ip_address", &u.client_ip),
            ("client_user_agent", &u.user_agent),
            ("fbp", &u.fbp),
            ("fbc", &u.fbc),
        ] {
            if let Some(v) = value {
                user_data.insert(key.into(), json!(v));
            }
        }
    }
    let mut out = json!({
        "event_name": meta_event_name(&e.event_name),
        "event_time": e.event_time,
        "event_id": e.event_id,
        "action_source": "website",
        "user_data": user_data,
    });
    if let Some(url) = &e.source_url {
        out["event_source_url"] = json!(url);
    }
    if let Some(custom) = e
        .custom_json
        .as_deref()
        .and_then(|c| serde_json::from_str::<Value>(c).ok())
    {
        out["custom_data"] = custom;
    }
    out
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Class {
    Ok,
    Retryable,
    Config,
    Permanent,
}

impl Class {
    fn label(self) -> &'static str {
        match self {
            Class::Ok => "ok",
            Class::Retryable => "retryable",
            Class::Config => "config",
            Class::Permanent => "permanent",
        }
    }
}

/// Graph API codes that are worth retrying.
const RETRYABLE_CODES: [i64; 7] = [1, 2, 4, 17, 32, 341, 613];

#[derive(Deserialize)]
struct Envelope {
    error: GraphError,
}

#[derive(Deserialize)]
struct GraphError {
    code: i64,
    #[serde(default)]
    error_subcode: i64,
    #[serde(default)]
    is_transient: bool,
}

pub fn classify(status: u16, body: &[u8]) -> Class {
    if (200..300).contains(&status) {
        return Class::Ok;
    }
    if status == 429 || status >= 500 {
        return Class::Retryable;
    }
    let graph = serde_json::from_slice::<Envelope>(body)
        .ok()
        .map(|e| e.error);
    let code = graph.as_ref().map(|g| g.code);
    if graph.as_ref().is_some_and(|g| g.is_transient)
        || code.is_some_and(|c| RETRYABLE_CODES.contains(&c))
    {
        return Class::Retryable;
    }
    // 190: invalid or expired token. 10 and 200-299: permission errors. 2635: deprecated API version.
    // 100/33: pixel does not exist. These hit every event, so bisecting and dead-lettering would be wrong.
    let subcode = graph.as_ref().map_or(0, |g| g.error_subcode);
    if matches!(status, 401 | 403)
        || code.is_some_and(|c| c == 190 || c == 10 || c == 2635 || (200..=299).contains(&c))
        || (code == Some(100) && subcode == 33)
    {
        return Class::Config;
    }
    Class::Permanent
}

fn error_message(status: u16, body: &[u8]) -> String {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| v["error"]["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("HTTP {status}"))
}

const FAILURES_TO_OPEN: u32 = 5;

#[derive(Debug, Clone, Copy)]
enum State {
    Closed { failures: u32 },
    Open { since: Instant },
    HalfOpen,
}

/// Circuit breaker. Single-task use through `&mut self`, so no locks. Time is passed in.
#[derive(Debug)]
pub struct Breaker {
    state: State,
    open_for: Duration,
}

impl Breaker {
    pub fn new(open_for: Duration) -> Self {
        Breaker {
            state: State::Closed { failures: 0 },
            open_for,
        }
    }

    /// Open past `open_for` moves to HalfOpen and admits one trial. Until that trial is recorded, nothing else is admitted.
    pub fn allow(&mut self, now: Instant) -> bool {
        match self.state {
            State::Closed { .. } => true,
            State::HalfOpen => false,
            State::Open { since } => {
                if now.saturating_duration_since(since) >= self.open_for {
                    self.state = State::HalfOpen;
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn record(&mut self, ok: bool, now: Instant) {
        self.state = match (self.state, ok) {
            (State::Closed { .. } | State::HalfOpen, true) => State::Closed { failures: 0 },
            (State::Closed { failures }, false) if failures + 1 >= FAILURES_TO_OPEN => {
                State::Open { since: now }
            }
            (State::Closed { failures }, false) => State::Closed {
                failures: failures + 1,
            },
            (State::HalfOpen, false) => State::Open { since: now },
            (open @ State::Open { .. }, _) => open,
        };
        let open = matches!(self.state, State::Open { .. });
        metrics::gauge!("sluice_meta_breaker_open").set(f64::from(u8::from(open)));
    }
}

/// Events per request, Meta's maximum.
const MAX_REQUEST_EVENTS: usize = 1000;
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ATTEMPTS: usize = 5;

pub struct MetaSink {
    client: reqwest::Client,
    base_url: String,
    api_version: String,
    pixels: Pixels,
    limiter: DefaultDirectRateLimiter,
    breaker: Breaker,
    backoff: ExponentialBuilder,
    dlq: Arc<Mutex<Wal>>,
    warned: HashSet<String>,
    /// The batch being written (its first offset), and the first offsets of its chunks already resolved.
    /// A retried batch skips those chunks, so a healthy tenant is not re-posted while another tenant fails.
    resolved: (Option<u64>, HashSet<u64>),
}

enum Sent {
    Accepted,
    Rejected(String),
}

/// One POST, classified. Retryable failures are retried by backon.
struct Fail {
    class: Class,
    message: String,
}

async fn send_once(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    body: &Value,
) -> Result<(), Fail> {
    let result = post_once(client, url, token, body).await;
    let class = result.as_ref().map_or_else(|f| f.class, |()| Class::Ok);
    metrics::counter!("sluice_meta_requests_total", "class" => class.label()).increment(1);
    result
}

async fn post_once(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    body: &Value,
) -> Result<(), Fail> {
    let transport = |e: reqwest::Error| Fail {
        class: Class::Retryable,
        message: e.to_string(),
    };
    let resp = client
        .post(url)
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .map_err(transport)?;
    let status = resp.status().as_u16();
    let bytes = resp.bytes().await.map_err(transport)?;
    match classify(status, &bytes) {
        Class::Ok => Ok(()),
        class => Err(Fail {
            class,
            message: error_message(status, &bytes),
        }),
    }
}

impl MetaSink {
    pub fn new(cfg: MetaConfig, dlq: Arc<Mutex<Wal>>, tuning: Tuning) -> anyhow::Result<Self> {
        let burst = NonZeroU32::new(cfg.max_rps).context("max_rps must be at least 1")?;
        Ok(MetaSink {
            client: reqwest::Client::builder().timeout(TIMEOUT).build()?,
            base_url: cfg.base_url,
            api_version: cfg.api_version,
            pixels: Arc::new(RwLock::new(
                cfg.pixels
                    .into_iter()
                    .map(|p| (p.tenant_id.clone(), p))
                    .collect(),
            )),
            limiter: RateLimiter::direct(Quota::per_second(burst)),
            breaker: Breaker::new(tuning.open_for),
            backoff: ExponentialBuilder::default()
                .with_min_delay(tuning.retry_min)
                .with_max_delay(tuning.retry_max)
                .with_max_times(MAX_ATTEMPTS - 1)
                .with_jitter(),
            dlq,
            warned: HashSet::new(),
            resolved: (None, HashSet::new()),
        })
    }

    /// Handle to the live pixel registry, for the admin API.
    pub fn pixels(&self) -> Pixels {
        Arc::clone(&self.pixels)
    }

    /// Sends one tenant's chunk. A permanent rejection bisects; a single rejected event is dead-lettered.
    async fn send(&mut self, pixel: &PixelConfig, chunk: &[Delivery]) -> anyhow::Result<()> {
        let mut parts = vec![chunk];
        while let Some(part) = parts.pop() {
            match self.post(pixel, part).await? {
                Sent::Accepted => {}
                Sent::Rejected(_) if part.len() > 1 => {
                    let (first, second) = part.split_at(part.len() / 2);
                    parts.push(first);
                    parts.push(second);
                }
                Sent::Rejected(reason) => self.dead_letter(&part[0], &reason).await?,
            }
        }
        Ok(())
    }

    #[tracing::instrument(skip_all, fields(pixel = %pixel.pixel_id, events = events.len()))]
    async fn post(&mut self, pixel: &PixelConfig, events: &[Delivery]) -> anyhow::Result<Sent> {
        anyhow::ensure!(
            self.breaker.allow(Instant::now()),
            "meta circuit open, not sending"
        );
        self.limiter.until_ready().await;

        let mut body = json!({
            "data": events.iter().map(|d| to_meta_event(&d.event)).collect::<Vec<_>>(),
        });
        if let Some(code) = &pixel.test_event_code {
            body["test_event_code"] = json!(code);
        }
        let url = format!(
            "{}/{}/{}/events",
            self.base_url, self.api_version, pixel.pixel_id
        );
        let (client, token) = (&self.client, pixel.access_token.as_str());
        let result = (|| send_once(client, &url, token, &body))
            .retry(self.backoff)
            .when(|f: &Fail| f.class == Class::Retryable)
            .await;

        let now = Instant::now();
        match result {
            Ok(()) => {
                self.breaker.record(true, now);
                Ok(Sent::Accepted)
            }
            // Meta answered, so the service is healthy. The event is the problem.
            Err(f) if f.class == Class::Permanent => {
                self.breaker.record(true, now);
                Ok(Sent::Rejected(f.message))
            }
            Err(f) => {
                self.breaker.record(false, now);
                anyhow::bail!("meta request failed ({:?}): {}", f.class, f.message)
            }
        }
    }

    /// Durable before returning: the consumer commits its offset only after this.
    // ponytail: rejection reason lives only in logs; add a DLQ envelope if operators need it in-band.
    async fn dead_letter(&self, d: &Delivery, reason: &str) -> anyhow::Result<()> {
        tracing::warn!(
            event_id = %d.event.event_id,
            tenant = %d.event.tenant_id,
            reason,
            "meta rejected event, dead-lettering"
        );
        let payload = d.event.encode_to_vec();
        let dlq = Arc::clone(&self.dlq);
        tokio::task::spawn_blocking(move || {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |t| t.as_millis() as i64);
            let mut wal = dlq.lock().unwrap();
            // Same rule as the writer: after a failed append or fsync the Wal must not be reused.
            if let Err(e) = wal
                .append([payload.as_slice()], now_ms)
                .and_then(|_| wal.sync())
            {
                tracing::error!(error = %e, "dead-letter write failed, aborting");
                std::process::abort();
            }
        })
        .await?;
        metrics::counter!("sluice_dlq_events_total", "destination" => "meta").increment(1);
        Ok(())
    }
}

impl Sink for MetaSink {
    async fn write(&mut self, batch: &[Delivery]) -> anyhow::Result<()> {
        let first = batch.first().map(|d| d.offset);
        if self.resolved.0 != first {
            self.resolved = (first, HashSet::new());
        }
        // Snapshot, so the lock is never held across a request and admin changes apply from the next batch.
        let pixels = self
            .pixels
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut by_tenant: BTreeMap<&str, Vec<Delivery>> = BTreeMap::new();
        for d in batch {
            let tenant = d.event.tenant_id.as_str();
            // Consent is checked before the pixel lookup; skipped events count as delivered.
            if !d.event.consent_marketing {
                continue;
            }
            if !pixels.contains_key(tenant) {
                if self.warned.insert(tenant.to_owned()) {
                    tracing::warn!(
                        tenant,
                        "no meta pixel configured for tenant, skipping its events"
                    );
                }
                continue;
            }
            by_tenant.entry(tenant).or_default().push(d.clone());
        }
        for (tenant, events) in by_tenant {
            let pixel = &pixels[tenant];
            for chunk in events.chunks(MAX_REQUEST_EVENTS) {
                let id = chunk[0].offset;
                if self.resolved.1.contains(&id) {
                    continue;
                }
                self.send(pixel, chunk).await?;
                self.resolved.1.insert(id);
            }
        }
        // The batch is complete, so nothing is left to skip on a retry.
        self.resolved = (None, HashSet::new());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sluice_core::event::HashedUser;

    fn event() -> Event {
        Event {
            tenant_id: "acme".into(),
            event_id: "e1".into(),
            event_name: "purchase".into(),
            event_time: 1_733_480_000,
            received_at: 1_733_480_005,
            source_url: Some("https://shop.example/p".into()),
            consent_marketing: true,
            consent_analytics: true,
            user: Some(HashedUser {
                em: Some("a".repeat(64)),
                ph: Some("b".repeat(64)),
                external_id: Some("c".repeat(64)),
                client_ip: Some("203.0.113.7".into()),
                user_agent: Some("UA".into()),
                fbp: Some("fb.1.1".into()),
                fbc: Some("fb.1.2".into()),
                ttclid: Some("TTCLID-SECRET".into()),
            }),
            custom_json: Some(r#"{"value":5,"currency":"USD"}"#.into()),
        }
    }

    #[test]
    fn maps_a_full_event() {
        let v = to_meta_event(&event());
        assert_eq!(v["event_name"], "Purchase");
        assert_eq!(v["event_time"], 1_733_480_000);
        assert_eq!(v["event_id"], "e1");
        assert_eq!(v["action_source"], "website");
        assert_eq!(v["event_source_url"], "https://shop.example/p");
        assert_eq!(v["user_data"]["em"], json!(["a".repeat(64)]));
        assert_eq!(v["user_data"]["ph"], json!(["b".repeat(64)]));
        assert_eq!(v["user_data"]["external_id"], json!(["c".repeat(64)]));
        assert_eq!(v["user_data"]["client_ip_address"], "203.0.113.7");
        assert_eq!(v["user_data"]["client_user_agent"], "UA");
        assert_eq!(v["user_data"]["fbp"], "fb.1.1");
        assert_eq!(v["user_data"]["fbc"], "fb.1.2");
        assert_eq!(v["custom_data"], json!({"value": 5, "currency": "USD"}));
    }

    #[test]
    fn never_sends_ttclid() {
        let v = to_meta_event(&event());
        assert!(v["user_data"].get("ttclid").is_none());
        assert!(!v.to_string().contains("TTCLID-SECRET"));
    }

    #[test]
    fn omits_absent_fields() {
        let mut e = event();
        e.source_url = None;
        e.user = None;
        e.custom_json = None;
        let v = to_meta_event(&e);
        assert!(v.get("event_source_url").is_none());
        assert_eq!(v["user_data"], json!({}));
        assert!(v.get("custom_data").is_none());
    }

    #[test]
    fn maps_standard_names_and_passes_custom_names_through() {
        let pairs = [
            ("page_view", "PageView"),
            ("view_content", "ViewContent"),
            ("add_to_cart", "AddToCart"),
            ("initiate_checkout", "InitiateCheckout"),
            ("add_payment_info", "AddPaymentInfo"),
            ("purchase", "Purchase"),
            ("lead", "Lead"),
            ("complete_registration", "CompleteRegistration"),
            ("search", "Search"),
            ("subscribe", "Subscribe"),
            ("my_custom_event", "my_custom_event"),
        ];
        for (ours, meta) in pairs {
            let mut e = event();
            e.event_name = ours.into();
            assert_eq!(to_meta_event(&e)["event_name"], meta, "{ours}");
        }
    }

    fn graph_error(code: i64, transient: bool) -> Vec<u8> {
        json!({"error": {"message": "m", "type": "OAuthException", "code": code,
                         "is_transient": transient, "fbtrace_id": "A1"}})
        .to_string()
        .into_bytes()
    }

    #[test]
    fn success_is_ok() {
        assert_eq!(classify(200, br#"{"events_received":1}"#), Class::Ok);
        assert_eq!(classify(204, b""), Class::Ok);
    }

    #[test]
    fn server_errors_and_rate_limits_are_retryable() {
        assert_eq!(classify(500, b""), Class::Retryable);
        assert_eq!(classify(503, b"<html>"), Class::Retryable);
        assert_eq!(classify(429, &graph_error(80007, false)), Class::Retryable);
    }

    #[test]
    fn transient_graph_codes_are_retryable() {
        for code in [1, 2, 4, 17, 32, 341, 613] {
            assert_eq!(
                classify(400, &graph_error(code, false)),
                Class::Retryable,
                "code {code}"
            );
        }
    }

    #[test]
    fn is_transient_flag_is_retryable() {
        assert_eq!(classify(400, &graph_error(100, true)), Class::Retryable);
    }

    #[test]
    fn token_and_permission_errors_are_config() {
        // Real-shaped: an expired token is code 190 with subcode 463.
        let expired = br#"{"error":{"message":"Error validating access token: Session has expired","type":"OAuthException","code":190,"error_subcode":463,"fbtrace_id":"A2"}}"#;
        assert_eq!(classify(400, expired), Class::Config);
        assert_eq!(classify(401, b""), Class::Config);
        assert_eq!(classify(403, &graph_error(10, false)), Class::Config);
        assert_eq!(classify(400, &graph_error(200, false)), Class::Config);
        assert_eq!(classify(400, &graph_error(294, false)), Class::Config);
    }

    #[test]
    fn systemic_errors_are_config_not_per_event() {
        // Wrong/deleted pixel id: every event would be bisected and dead-lettered.
        let no_pixel = br#"{"error":{"message":"Unsupported post request. Object with ID '123' does not exist","type":"GraphMethodException","code":100,"error_subcode":33,"fbtrace_id":"A4"}}"#;
        assert_eq!(classify(400, no_pixel), Class::Config);
        // Deprecated API version.
        assert_eq!(classify(400, &graph_error(2635, false)), Class::Config);
    }

    #[test]
    fn other_client_errors_are_permanent() {
        // Real-shaped: invalid parameter is code 100.
        let invalid = br#"{"error":{"message":"(#100) Invalid parameter","type":"OAuthException","code":100,"error_subcode":2804019,"is_transient":false,"fbtrace_id":"A3"}}"#;
        assert_eq!(classify(400, invalid), Class::Permanent);
        assert_eq!(classify(400, b"not json"), Class::Permanent);
    }

    #[test]
    fn breaker_opens_after_five_consecutive_failures() {
        let t0 = Instant::now();
        let mut b = Breaker::new(Duration::from_secs(30));
        for _ in 0..4 {
            assert!(b.allow(t0));
            b.record(false, t0);
        }
        assert!(b.allow(t0), "four failures keep it closed");
        b.record(false, t0);
        assert!(!b.allow(t0 + Duration::from_secs(29)));
    }

    #[test]
    fn success_resets_the_failure_count() {
        let t0 = Instant::now();
        let mut b = Breaker::new(Duration::from_secs(30));
        for _ in 0..4 {
            b.record(false, t0);
        }
        b.record(true, t0);
        for _ in 0..4 {
            b.record(false, t0);
        }
        assert!(b.allow(t0));
    }

    #[test]
    fn half_open_allows_one_trial_then_closes_on_success() {
        let t0 = Instant::now();
        let mut b = Breaker::new(Duration::from_secs(30));
        for _ in 0..5 {
            b.record(false, t0);
        }
        let later = t0 + Duration::from_secs(30);
        assert!(b.allow(later), "first call after open_for is the trial");
        assert!(!b.allow(later), "no second call while the trial is pending");
        b.record(true, later);
        assert!(b.allow(later));
        assert!(b.allow(later));
    }

    #[test]
    fn failed_trial_reopens_for_another_full_period() {
        let t0 = Instant::now();
        let mut b = Breaker::new(Duration::from_secs(30));
        for _ in 0..5 {
            b.record(false, t0);
        }
        let t1 = t0 + Duration::from_secs(30);
        assert!(b.allow(t1));
        b.record(false, t1);
        assert!(!b.allow(t1 + Duration::from_secs(29)));
        assert!(b.allow(t1 + Duration::from_secs(30)));
    }

    const TOML: &str = r#"
[meta]
[[meta.pixels]]
tenant_id = "acme"
pixel_id = "1234567890"
access_token_env = "TOK_ACME"
test_event_code = "TEST123"
"#;

    #[test]
    fn parse_applies_defaults_and_resolves_tokens() {
        let cfg = parse(TOML, |k| (k == "TOK_ACME").then(|| "secret".to_owned())).unwrap();
        assert_eq!(cfg.api_version, "v26.0");
        assert_eq!(cfg.base_url, "https://graph.facebook.com");
        assert_eq!(cfg.max_rps, 50);
        assert_eq!(cfg.pixels[0].access_token, "secret");
        assert_eq!(cfg.pixels[0].test_event_code.as_deref(), Some("TEST123"));
    }

    #[test]
    fn parse_names_the_missing_env_var() {
        let err = parse(TOML, |_| None).err().unwrap().to_string();
        assert!(err.contains("TOK_ACME"), "{err}");
    }

    #[test]
    fn parse_rejects_unknown_keys() {
        let text = format!("{TOML}\n[meta.typo]\nx = 1\n");
        assert!(parse(&text, |_| Some("t".into())).is_err());
    }
}
