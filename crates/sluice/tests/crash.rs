//! kill -9 under load: every acked event must survive, and restart must rebuild dedup from the log.

use std::collections::HashSet;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message;
use serde_json::{Value, json};
use sluice_core::event::Event;
use sluice_wal::{Reader, Record};

const KEY: &str = "crash-key";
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

fn start(addr: &str, data_dir: &Path) -> Server {
    let child = Command::new(env!("CARGO_BIN_EXE_sluice"))
        .args(["serve", "--listen", addr, "--api-key", KEY, "--data-dir"])
        .arg(data_dir)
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

/// Posts 50-event batches back to back, recording the ids of every batch that got a 200.
async fn worker(
    client: reqwest::Client,
    addr: String,
    worker: usize,
    acked: Arc<Mutex<Vec<Vec<String>>>>,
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
            // The server was killed: connection refused or reset.
            Err(_) => return,
            Ok(res) if res.status().is_success() => acked.lock().unwrap().push(ids),
            Ok(_) => {}
        }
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
async fn acked_events_survive_kill9_and_dedup_is_rebuilt() {
    let data_dir = tempfile::tempdir().unwrap();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    let addr = free_addr();
    let mut first = start(&addr, data_dir.path());
    wait_healthy(&client, &addr, &mut first).await;

    let acked = Arc::new(Mutex::new(Vec::new()));
    let workers: Vec<_> = (0..WORKERS)
        .map(|w| tokio::spawn(worker(client.clone(), addr.clone(), w, Arc::clone(&acked))))
        .collect();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    first.0.kill().unwrap();
    first.0.wait().unwrap();
    for w in workers {
        w.await.unwrap();
    }
    let batches = acked.lock().unwrap().clone();
    assert!(!batches.is_empty(), "no batch was acked before the kill");

    let addr = free_addr();
    let mut second = start(&addr, data_dir.path());
    wait_healthy(&client, &addr, &mut second).await;
    let res: Value = client
        .post(format!("http://{addr}/v1/events"))
        .bearer_auth(KEY)
        .json(&events_body(&batches[0]))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res["accepted"], 0);
    assert_eq!(res["duplicates"], BATCH);
    second.0.kill().unwrap();
    second.0.wait().unwrap();

    let logged = logged_event_ids(&data_dir.path().join("wal"));
    for id in batches.iter().flatten() {
        assert!(logged.contains(id), "acked event {id} missing from the log");
    }
}
