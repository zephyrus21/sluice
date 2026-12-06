//! Needs Docker. Run with `cargo test -p sluice --test kafka -- --ignored`.
//! Offsets are stored only after the WAL ack, so a restart in the same group resumes from the last acked message.

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    producer::{FutureProducer, FutureRecord},
};
use serde_json::{Value, json};
use sluice::{
    AppState, Batch, hash_api_key,
    kafka::{self, KafkaConfig},
};
use sluice_core::dedup::Dedup;
use testcontainers::{ContainerAsync, runners::AsyncRunner};
use testcontainers_modules::kafka::apache;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};

const TOPIC: &str = "sluice-events";
const PARTITIONS: i32 = 3;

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

/// A valid batch for tenant `acme` holding one event per id.
fn batch(ids: &[String]) -> Vec<u8> {
    let events: Vec<Value> = ids.iter().map(|id| event(id)).collect();
    json!({"tenant_id": "acme", "events": events})
        .to_string()
        .into_bytes()
}

fn ids(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|i| format!("e{i}")).collect()
}

fn client_config(bootstrap: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", bootstrap);
    config
}

async fn start_broker() -> (ContainerAsync<apache::Kafka>, String) {
    let node = apache::Kafka::default().start().await.unwrap();
    let bootstrap = format!(
        "127.0.0.1:{}",
        node.get_host_port_ipv4(apache::KAFKA_PORT).await.unwrap()
    );
    (node, bootstrap)
}

async fn create_topic(bootstrap: &str) {
    let admin: AdminClient<DefaultClientContext> = client_config(bootstrap).create().unwrap();
    let topic = NewTopic::new(TOPIC, PARTITIONS, TopicReplication::Fixed(1));
    for result in admin
        .create_topics(&[topic], &AdminOptions::new())
        .await
        .unwrap()
    {
        result.unwrap();
    }
}

async fn produce(bootstrap: &str, payloads: &[Vec<u8>]) {
    let producer: FutureProducer = client_config(bootstrap)
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();
    for (i, payload) in payloads.iter().enumerate() {
        let key = i.to_string();
        producer
            .send(
                FutureRecord::to(TOPIC).key(&key).payload(payload),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .unwrap();
    }
}

fn config(bootstrap: &str, group: &str) -> KafkaConfig {
    KafkaConfig {
        brokers: bootstrap.into(),
        topic: TOPIC.into(),
        group: group.into(),
    }
}

fn state(tx: mpsc::Sender<Batch>) -> Arc<AppState> {
    Arc::new(AppState {
        api_key_hash: hash_api_key("k"),
        dedup: Dedup::new(Duration::from_secs(600)),
        tx,
        meta_pixels: None,
    })
}

/// Counts events it receives. With `ack` false it drops each batch unacked, as a failed writer would.
fn spawn_counting_sink(
    mut rx: mpsc::Receiver<Batch>,
    count: Arc<AtomicU64>,
    ack: bool,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(batch) = rx.recv().await {
            count.fetch_add(batch.events.len() as u64, Ordering::SeqCst);
            if ack {
                let _ = batch.ack.send(());
            }
        }
    })
}

/// Process-wide Prometheus recorder, installed once, so a test can observe the loop's counters.
fn metrics_handle() -> &'static PrometheusHandle {
    static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).unwrap();
        handle
    })
}

async fn wait_for(count: &AtomicU64, want: u64) {
    timeout(Duration::from_secs(30), async {
        while count.load(Ordering::SeqCst) != want {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "sink count stayed at {}, wanted {want}",
            count.load(Ordering::SeqCst)
        )
    });
}

#[tokio::test]
#[ignore]
async fn consumes_and_commits() {
    let (_node, bootstrap) = start_broker().await;
    create_topic(&bootstrap).await;
    // e4 appears in two batches: the second copy is a duplicate and never reaches the sink.
    produce(
        &bootstrap,
        &[
            batch(&ids(0..5)),
            batch(&ids(4..9)),
            batch(&ids(9..14)),
            b"not json".to_vec(),
        ],
    )
    .await;

    let count = Arc::new(AtomicU64::new(0));
    let (tx, rx) = mpsc::channel(8);
    spawn_counting_sink(rx, count.clone(), true);
    let (stop, stop_rx) = oneshot::channel();
    let task = tokio::spawn(kafka::run(
        config(&bootstrap, "consumes-and-commits"),
        state(tx),
        stop_rx,
    ));
    wait_for(&count, 14).await;
    stop.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .expect("run should stop")
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 14);

    // Same group: the offsets were stored and committed, so nothing is redelivered. A fresh sentinel batch
    // marks the point where the group has caught up; only its events may reach the sink.
    produce(&bootstrap, &[batch(&ids(100..102))]).await;
    let again = Arc::new(AtomicU64::new(0));
    let (tx, rx) = mpsc::channel(8);
    spawn_counting_sink(rx, again.clone(), true);
    let (stop, stop_rx) = oneshot::channel();
    let task = tokio::spawn(kafka::run(
        config(&bootstrap, "consumes-and-commits"),
        state(tx),
        stop_rx,
    ));
    wait_for(&again, 2).await;
    stop.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .expect("run should stop")
        .unwrap()
        .unwrap();
    assert_eq!(again.load(Ordering::SeqCst), 2);
}

#[tokio::test]
#[ignore]
async fn unacked_message_is_redelivered() {
    let (_node, bootstrap) = start_broker().await;
    create_topic(&bootstrap).await;
    produce(&bootstrap, &[batch(&ids(0..3))]).await;

    // The writer drops the batch without acking: the loop must stop with an error and store nothing.
    let (tx, rx) = mpsc::channel(8);
    spawn_counting_sink(rx, Arc::new(AtomicU64::new(0)), false);
    let (_stop, stop_rx) = oneshot::channel();
    let task = tokio::spawn(kafka::run(
        config(&bootstrap, "unacked"),
        state(tx),
        stop_rx,
    ));
    let result = timeout(Duration::from_secs(10), task)
        .await
        .expect("run should return an error within 10 s")
        .unwrap();
    assert!(result.is_err());

    let count = Arc::new(AtomicU64::new(0));
    let (tx, rx) = mpsc::channel(8);
    spawn_counting_sink(rx, count.clone(), true);
    let (stop, stop_rx) = oneshot::channel();
    let task = tokio::spawn(kafka::run(
        config(&bootstrap, "unacked"),
        state(tx),
        stop_rx,
    ));
    wait_for(&count, 3).await;
    stop.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .expect("run should stop")
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[tokio::test]
#[ignore]
async fn stop_during_backoff_commits_nothing() {
    let (_node, bootstrap) = start_broker().await;
    create_topic(&bootstrap).await;
    produce(&bootstrap, &[batch(&ids(0..3))]).await;

    // Fill the one-slot queue and never read it, so every attempt is QueueFull and the loop backs off.
    let (tx, _rx) = mpsc::channel(1);
    let (ack, _ack_rx) = oneshot::channel();
    tx.try_send(Batch {
        events: Vec::new(),
        ack,
    })
    .unwrap();
    let metrics = metrics_handle();
    let (stop, stop_rx) = oneshot::channel();
    let task = tokio::spawn(kafka::run(
        config(&bootstrap, "stop-backoff"),
        state(tx),
        stop_rx,
    ));
    // Stop only once the loop is provably backing off, not after a guessed delay.
    timeout(Duration::from_secs(10), async {
        while !metrics
            .render()
            .contains("sluice_kafka_messages_total{outcome=\"retried\"}")
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("loop should retry on the full queue");
    stop.send(()).unwrap();
    timeout(Duration::from_secs(3), task)
        .await
        .expect("run should stop within 3 s")
        .unwrap()
        .unwrap();

    // The message was never stored, so a fresh run in the same group ingests it.
    let count = Arc::new(AtomicU64::new(0));
    let (tx, rx) = mpsc::channel(8);
    spawn_counting_sink(rx, count.clone(), true);
    let (stop, stop_rx) = oneshot::channel();
    let task = tokio::spawn(kafka::run(
        config(&bootstrap, "stop-backoff"),
        state(tx),
        stop_rx,
    ));
    wait_for(&count, 3).await;
    stop.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .expect("run should stop")
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 3);
}
