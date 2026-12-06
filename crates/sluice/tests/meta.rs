//! Meta CAPI sink against wiremock. No real Meta calls.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use serde_json::{Value, json};
use sluice::consumer::{ConsumerConfig, Delivery, Sink, run_consumer};
use sluice::meta::{MetaSink, Tuning, parse};
use sluice_core::event::Event;
use sluice_wal::{Config, Reader, Wal};
use tokio::sync::watch;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const TOKEN: &str = "tok-SECRET-123";
const PATH: &str = "/v26.0/123/events";

fn tuning() -> Tuning {
    Tuning {
        retry_min: Duration::from_millis(1),
        retry_max: Duration::from_millis(5),
        open_for: Duration::from_millis(30),
    }
}

fn config_text(base_url: &str) -> String {
    format!(
        r#"
[meta]
base_url = "{base_url}"
[[meta.pixels]]
tenant_id = "acme"
pixel_id = "123"
access_token_env = "TOK"
test_event_code = "TEST1"
"#
    )
}

struct Harness {
    sink: MetaSink,
    dlq: Arc<Mutex<Wal>>,
    dlq_dir: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

fn harness(server: &MockServer, tuning: Tuning) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let dlq_dir = dir.path().join("dlq").join("meta");
    let dlq = Arc::new(Mutex::new(Wal::open(Config::new(&dlq_dir)).unwrap()));
    let cfg = parse(&config_text(&server.uri()), |k| {
        (k == "TOK").then(|| TOKEN.to_owned())
    })
    .unwrap();
    let sink = MetaSink::new(cfg, Arc::clone(&dlq), tuning).unwrap();
    Harness {
        sink,
        dlq,
        dlq_dir,
        _dir: dir,
    }
}

fn ev(tenant: &str, id: &str, consent: bool) -> Event {
    Event {
        tenant_id: tenant.into(),
        event_id: id.into(),
        event_name: "page_view".into(),
        event_time: 1_733_480_000,
        received_at: 1_733_480_000,
        source_url: None,
        consent_marketing: consent,
        consent_analytics: true,
        user: None,
        custom_json: None,
    }
}

fn batch(events: Vec<Event>) -> Vec<Delivery> {
    events
        .into_iter()
        .enumerate()
        .map(|(i, event)| Delivery {
            offset: i as u64,
            event,
        })
        .collect()
}

async fn bodies(server: &MockServer) -> Vec<Value> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r: &Request| serde_json::from_slice(&r.body).unwrap())
        .collect()
}

/// Ids in every request body, in order received.
async fn sent_ids(server: &MockServer) -> Vec<String> {
    bodies(server)
        .await
        .iter()
        .flat_map(|b| b["data"].as_array().unwrap().clone())
        .map(|e| e["event_id"].as_str().unwrap().to_owned())
        .collect()
}

fn accepted() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"events_received": 1, "messages": []}))
}

fn graph_error(status: u16, code: u64, subcode: Option<u64>) -> ResponseTemplate {
    let mut err =
        json!({"message": "m", "type": "OAuthException", "code": code, "fbtrace_id": "A1"});
    if let Some(s) = subcode {
        err["error_subcode"] = json!(s);
    }
    ResponseTemplate::new(status).set_body_json(json!({"error": err}))
}

/// The DLQ's records, read back through a fresh reader (so it proves they are on disk).
fn dlq_ids(h: &Harness) -> Vec<String> {
    let next = h.dlq.lock().unwrap().next_offset();
    Reader::open(h.dlq_dir.clone())
        .read(0, next, 10_000)
        .unwrap()
        .iter()
        .map(|r| {
            sluice_core::event::Event::decode(r.payload.as_slice())
                .unwrap()
                .event_id
        })
        .collect()
}

#[tokio::test]
async fn success_posts_with_bearer_auth_and_no_token_in_url() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
        .respond_with(accepted())
        .expect(1)
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    h.sink
        .write(&batch(vec![ev("acme", "e1", true)]))
        .await
        .unwrap();

    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 1);
    assert!(reqs[0].url.query().is_none());
    assert!(!reqs[0].url.as_str().contains(TOKEN));
    let body = &bodies(&server).await[0];
    assert_eq!(body["test_event_code"], "TEST1");
    assert_eq!(body["data"][0]["event_name"], "PageView");
    assert!(dlq_ids(&h).is_empty());
}

#[tokio::test]
async fn five_hundred_then_success_is_retried() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    h.sink
        .write(&batch(vec![ev("acme", "e1", true)]))
        .await
        .unwrap();

    assert_eq!(server.received_requests().await.unwrap().len(), 3);
    assert!(dlq_ids(&h).is_empty());
}

#[tokio::test]
async fn rate_limit_storm_gives_up_after_five_attempts_with_no_dlq() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(
            ResponseTemplate::new(429)
                .set_body_json(json!({"error": {"code": 80007, "message": "limit"}})),
        )
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    let err = h.sink.write(&batch(vec![ev("acme", "e1", true)])).await;

    assert!(err.is_err());
    assert_eq!(server.received_requests().await.unwrap().len(), 5);
    assert!(dlq_ids(&h).is_empty());
}

#[tokio::test]
async fn one_bad_event_is_bisected_and_only_it_is_dead_lettered() {
    let server = MockServer::start().await;
    let accepted_ids = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = Arc::clone(&accepted_ids);
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let data = body["data"].as_array().unwrap();
            if data.iter().any(|e| e["event_id"] == "bad") {
                graph_error(400, 100, Some(2804019))
            } else {
                let mut seen = seen.lock().unwrap();
                seen.extend(
                    data.iter()
                        .map(|e| e["event_id"].as_str().unwrap().to_owned()),
                );
                accepted()
            }
        })
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());
    let ids: Vec<String> = (0..8).map(|i| format!("e{i}")).collect();
    let mut events: Vec<Event> = ids.iter().map(|id| ev("acme", id, true)).collect();
    events[3].event_id = "bad".into();

    h.sink.write(&batch(events)).await.unwrap();

    let mut got = accepted_ids.lock().unwrap().clone();
    got.sort();
    let mut want: Vec<String> = ids.iter().filter(|i| *i != "e3").cloned().collect();
    want.sort();
    assert_eq!(got, want, "every good event was delivered");
    assert_eq!(dlq_ids(&h), vec!["bad".to_owned()]);
}

#[tokio::test]
async fn expired_token_is_an_error_with_no_retry_and_no_dlq() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(graph_error(400, 190, Some(463)))
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    let err = h.sink.write(&batch(vec![ev("acme", "e1", true)])).await;

    assert!(err.is_err());
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert!(dlq_ids(&h).is_empty());
}

#[tokio::test]
async fn breaker_opens_fails_fast_then_recovers_through_half_open() {
    let server = MockServer::start().await;
    let failing = Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(ResponseTemplate::new(500))
        .mount_as_scoped(&server)
        .await;
    let mut h = harness(&server, tuning());

    for i in 0..5 {
        assert!(
            h.sink
                .write(&batch(vec![ev("acme", &format!("f{i}"), true)]))
                .await
                .is_err()
        );
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 25);

    // Open: fails without any HTTP call.
    assert!(
        h.sink
            .write(&batch(vec![ev("acme", "f5", true)]))
            .await
            .is_err()
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 25);

    // After open_for, the trial goes out; Meta is healthy again.
    drop(failing);
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    tokio::time::sleep(Duration::from_millis(35)).await;
    h.sink
        .write(&batch(vec![ev("acme", "f6", true)]))
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 26);

    // Closed again.
    h.sink
        .write(&batch(vec![ev("acme", "f7", true)]))
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 27);
}

#[tokio::test]
async fn no_consent_is_skipped_and_counts_as_delivered() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    h.sink
        .write(&batch(vec![
            ev("acme", "no", false),
            ev("acme", "yes", true),
        ]))
        .await
        .unwrap();
    assert_eq!(sent_ids(&server).await, vec!["yes".to_owned()]);

    h.sink
        .write(&batch(vec![ev("acme", "only-no", false)]))
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn unknown_tenant_is_skipped() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    h.sink
        .write(&batch(vec![ev("stranger", "x", true)]))
        .await
        .unwrap();

    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn splits_a_tenant_into_requests_of_at_most_1000() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());
    let events: Vec<Event> = (0..1001)
        .map(|i| ev("acme", &format!("e{i}"), true))
        .collect();

    h.sink.write(&batch(events)).await.unwrap();

    let sizes: Vec<usize> = bodies(&server)
        .await
        .iter()
        .map(|b| b["data"].as_array().unwrap().len())
        .collect();
    assert_eq!(sizes, vec![1000, 1]);
}

#[tokio::test]
async fn dead_letters_are_replayed_through_run_consumer() {
    let server = MockServer::start().await;
    let rejecting = Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(graph_error(400, 100, None))
        .mount_as_scoped(&server)
        .await;
    let mut h = harness(&server, tuning());
    h.sink
        .write(&batch(vec![ev("acme", "later", true)]))
        .await
        .unwrap();
    assert_eq!(dlq_ids(&h), vec!["later".to_owned()]);

    drop(rejecting);
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    let next = h.dlq.lock().unwrap().next_offset();
    let (tx, rx) = watch::channel(next);
    drop(tx);
    let (committed, _) = watch::channel(0);
    let offsets = tempfile::tempdir().unwrap();
    let cfg = ConsumerConfig {
        name: "meta-dlq-replay".into(),
        wal_dir: h.dlq_dir.clone(),
        offsets_dir: offsets.path().into(),
        max_batch: 50_000,
        linger: Duration::ZERO,
    };
    run_consumer(cfg, h.sink, rx, committed).await.unwrap();

    // Two requests in total: the rejected original and the replayed copy.
    let ids = sent_ids(&server).await;
    assert_eq!(ids, vec!["later".to_owned(), "later".to_owned()]);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn retried_batch_does_not_resend_chunks_that_already_succeeded() {
    let server = MockServer::start().await;
    // Healthy pixel, tenant "acme". Its chunk is sent before "bad" in every write.
    Mock::given(method("POST"))
        .and(path(PATH))
        .respond_with(accepted())
        .mount(&server)
        .await;
    // Expired token for tenant "bad": every write fails there.
    Mock::given(method("POST"))
        .and(path("/v26.0/456/events"))
        .respond_with(graph_error(400, 190, Some(463)))
        .mount(&server)
        .await;
    let text = format!(
        r#"
[meta]
base_url = "{}"
[[meta.pixels]]
tenant_id = "acme"
pixel_id = "123"
access_token_env = "TOK"
[[meta.pixels]]
tenant_id = "bad"
pixel_id = "456"
access_token_env = "TOK"
"#,
        server.uri()
    );
    let cfg = parse(&text, |_| Some(TOKEN.to_owned())).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dlq = Arc::new(Mutex::new(
        Wal::open(Config::new(dir.path().join("dlq"))).unwrap(),
    ));
    let mut sink = MetaSink::new(cfg, dlq, tuning()).unwrap();
    let events = batch(vec![ev("acme", "e1", true), ev("bad", "e2", true)]);

    assert!(sink.write(&events).await.is_err());
    assert!(sink.write(&events).await.is_err());

    let healthy = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == PATH)
        .count();
    assert_eq!(healthy, 1);
}

#[tokio::test]
async fn pixel_added_at_runtime_is_used_for_the_next_batch() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v26.0/456/events"))
        .and(header("authorization", "Bearer tok-NEW"))
        .respond_with(accepted())
        .mount(&server)
        .await;
    let mut h = harness(&server, tuning());

    // No pixel for "newco" yet: skipped, nothing sent.
    h.sink
        .write(&batch(vec![ev("newco", "a", true)]))
        .await
        .unwrap();
    assert!(sent_ids(&server).await.is_empty());

    h.sink.pixels().write().unwrap().insert(
        "newco".into(),
        sluice::meta::PixelConfig {
            tenant_id: "newco".into(),
            pixel_id: "456".into(),
            access_token_env: String::new(),
            test_event_code: None,
            access_token: "tok-NEW".into(),
        },
    );
    let mut next = batch(vec![ev("newco", "b", true)]);
    next[0].offset = 1;
    h.sink.write(&next).await.unwrap();
    assert_eq!(sent_ids(&server).await, ["b"]);
}
