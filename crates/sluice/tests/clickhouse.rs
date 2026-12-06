//! Needs Docker. Run with `cargo test -p sluice --test clickhouse -- --ignored`.
//! Replaying from offset 0 must not change `count() FINAL`: ReplacingMergeTree dedups on the sort key.

use std::time::Duration;

use clickhouse::Row;
use serde::Deserialize;
use sluice::clickhouse::ClickHouseSink;
use sluice::consumer::{ConsumerConfig, run_consumer, store_offset};
use sluice_core::event::Event;
use sluice_wal::{Config, Wal};
use testcontainers::{ImageExt, runners::AsyncRunner};
use testcontainers_modules::clickhouse::{CLICKHOUSE_PORT, ClickHouse};
use tokio::sync::watch;

const EVENTS: usize = 100;
const CLICKHOUSE_TAG: &str = "26.11.11.13";
// Recent ClickHouse images refuse an empty password for `default` over the network.
const PASSWORD: &str = "test";

#[derive(Row, Deserialize)]
struct Count {
    n: u64,
}

fn event(id: usize) -> Event {
    Event {
        tenant_id: "acme".into(),
        event_id: format!("e{id}"),
        event_name: "page_view".into(),
        event_time: 1_733_480_000,
        received_at: 1_733_480_000,
        source_url: None,
        consent_marketing: true,
        consent_analytics: true,
        user: None,
        custom_json: None,
    }
}

/// Appends events to the WAL and returns the high-water mark a writer would publish.
fn write_events(wal_dir: &std::path::Path) -> u64 {
    use prost::Message;
    let mut wal = Wal::open(Config::new(wal_dir)).unwrap();
    let payloads: Vec<Vec<u8>> = (0..EVENTS).map(|i| event(i).encode_to_vec()).collect();
    wal.append(payloads.iter().map(Vec::as_slice), 0).unwrap();
    wal.sync().unwrap();
    wal.next_offset()
}

/// Runs a consumer until it has read everything below `hwm`, then returns.
async fn drain(
    wal_dir: &std::path::Path,
    offsets: &std::path::Path,
    sink: ClickHouseSink,
    hwm: u64,
) {
    let (tx, rx) = watch::channel(hwm);
    drop(tx);
    let (committed, _) = watch::channel(0);
    let cfg = ConsumerConfig {
        name: "clickhouse".into(),
        wal_dir: wal_dir.into(),
        offsets_dir: offsets.into(),
        max_batch: 50,
        linger: Duration::from_millis(10),
    };
    run_consumer(cfg, sink, rx, committed).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn replay_is_idempotent() {
    let node = ClickHouse::default()
        .with_tag(CLICKHOUSE_TAG)
        .with_env_var("CLICKHOUSE_PASSWORD", PASSWORD)
        .start()
        .await
        .unwrap();
    let url = format!(
        "http://{}:{}",
        node.get_host().await.unwrap(),
        node.get_host_port_ipv4(CLICKHOUSE_PORT.as_u16())
            .await
            .unwrap()
    );
    let sink = ClickHouseSink::new(&url, "default", "default", PASSWORD)
        .await
        .unwrap();
    let client = clickhouse::Client::default()
        .with_url(&url)
        .with_password(PASSWORD);
    let count = |sql: &'static str| {
        let client = client.clone();
        async move { client.query(sql).fetch_one::<Count>().await.unwrap().n }
    };

    let wal = tempfile::tempdir().unwrap();
    let offsets = tempfile::tempdir().unwrap();
    let hwm = write_events(wal.path());

    drain(wal.path(), offsets.path(), sink.clone(), hwm).await;
    assert_eq!(
        count("SELECT count() AS n FROM events").await,
        EVENTS as u64
    );

    store_offset(offsets.path(), "clickhouse", 0).unwrap();
    drain(wal.path(), offsets.path(), sink, hwm).await;
    assert_eq!(
        count("SELECT count() AS n FROM events FINAL").await,
        EVENTS as u64
    );
}
