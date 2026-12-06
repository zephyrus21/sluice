//! SIGTERM under load: the server exits 0 and every acked event is in the WAL.

use std::collections::HashSet;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message;
use serde_json::{Value, json};
use sluice_core::event::Event;
use sluice_wal::{Reader, Record};

const KEY: &str = "shutdown-key";
const BATCH: usize = 50;
const WORKERS: usize = 8;

/// Kills the server on drop, so a panicking test does not leave it running.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn start(addr: &str, metrics_addr: &str, data_dir: &Path) -> Server {
    start_with(addr, metrics_addr, data_dir, &[])
}

/// Like `start`, with extra `serve` flags appended.
fn start_with(addr: &str, metrics_addr: &str, data_dir: &Path, extra: &[&str]) -> Server {
    let child = Command::new(env!("CARGO_BIN_EXE_sluice"))
        .args([
            "serve",
            "--listen",
            addr,
            "--metrics-listen",
            metrics_addr,
            "--api-key",
            KEY,
            "--data-dir",
        ])
        .arg(data_dir)
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    Server(child)
}

async fn wait_healthy(client: &reqwest::Client, addr: &str, server: &mut Server) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(res) = client.get(format!("http://{addr}/healthz")).send().await
            && res.status().is_success()
        {
            return;
        }
        assert!(
            server.0.try_wait().unwrap().is_none(),
            "sluice exited during startup"
        );
        assert!(Instant::now() < deadline, "sluice not healthy after 10 s");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn events_body(ids: &[String]) -> Value {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let events: Vec<Value> = ids
        .iter()
        .map(|id| {
            json!({
                "event_id": id,
                "event_name": "page_view",
                "event_time": now,
                "consent": {"marketing": true, "analytics": true}
            })
        })
        .collect();
    json!({"tenant_id": "acme", "events": events})
}

/// Posts 50-event batches until the server goes away, recording every batch that got a 200.
async fn worker(
    client: reqwest::Client,
    addr: String,
    worker: usize,
    acked: Arc<Mutex<Vec<String>>>,
) {
    for seq in 0.. {
        let ids: Vec<String> = (0..BATCH).map(|i| format!("w{worker}-{seq}-{i}")).collect();
        let res = client
            .post(format!("http://{addr}/v1/events"))
            .bearer_auth(KEY)
            .json(&events_body(&ids))
            .send()
            .await;
        match res {
            Err(_) => return,
            Ok(res) if res.status().is_success() => acked.lock().unwrap().extend(ids),
            Ok(_) => {}
        }
    }
}

/// Waits for the process to exit on its own, failing the test if it is still running at the deadline.
fn wait_exit(server: &mut Server, timeout: Duration) -> ExitStatus {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "sluice did not exit after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Reads the whole WAL and returns every event_id it holds.
fn logged_event_ids(wal_dir: &Path) -> HashSet<String> {
    let mut reader = Reader::open(wal_dir);
    let mut ids = HashSet::new();
    let mut from = 0;
    loop {
        let records: Vec<Record> = reader.read(from, u64::MAX, 4096).unwrap();
        let Some(last) = records.last() else { break };
        from = last.offset + 1;
        for r in &records {
            ids.insert(Event::decode(r.payload.as_slice()).unwrap().event_id);
        }
    }
    ids
}

#[tokio::test]
async fn sigterm_under_load_exits_clean_and_keeps_acked_events() {
    let data_dir = tempfile::tempdir().unwrap();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    let addr = free_addr();
    let mut server = start(&addr, &free_addr(), data_dir.path());
    wait_healthy(&client, &addr, &mut server).await;

    let acked = Arc::new(Mutex::new(Vec::new()));
    let workers: Vec<_> = (0..WORKERS)
        .map(|w| tokio::spawn(worker(client.clone(), addr.clone(), w, Arc::clone(&acked))))
        .collect();
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let pid = server.0.id();
    let killed = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let status = wait_exit(&mut server, Duration::from_secs(30));
    assert!(status.success(), "exit status after SIGTERM: {status}");
    for w in workers {
        w.await.unwrap();
    }

    let acked = acked.lock().unwrap().clone();
    assert!(!acked.is_empty(), "no batch was acked before the SIGTERM");
    let logged = logged_event_ids(&data_dir.path().join("wal"));
    for id in &acked {
        assert!(logged.contains(id), "acked event {id} missing from the log");
    }
}

#[tokio::test]
async fn serves_http_when_kafka_is_down() {
    let data_dir = tempfile::tempdir().unwrap();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    // A port nothing listens on: the broker is down.
    let brokers = free_addr();
    let addr = free_addr();
    let mut server = start_with(
        &addr,
        &free_addr(),
        data_dir.path(),
        &["--kafka-brokers", &brokers],
    );
    wait_healthy(&client, &addr, &mut server).await;

    let ids: Vec<String> = (0..3).map(|i| format!("kafka-down-{i}")).collect();
    let res = client
        .post(format!("http://{addr}/v1/events"))
        .bearer_auth(KEY)
        .json(&events_body(&ids))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    let pid = server.0.id();
    let killed = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let status = wait_exit(&mut server, Duration::from_secs(15));
    assert!(status.success(), "exit status after SIGTERM: {status}");
}
