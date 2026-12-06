use sluice::Batch;
use tokio::{sync::mpsc, task::JoinHandle};

/// In-memory stand-in for the WAL writer: counts events, acks each batch, returns the total when the channel closes.
pub fn spawn_memory_sink(mut rx: mpsc::Receiver<Batch>) -> JoinHandle<u64> {
    tokio::spawn(async move {
        let mut total = 0u64;
        while let Some(batch) = rx.recv().await {
            total += batch.events.len() as u64;
            let _ = batch.ack.send(());
        }
        total
    })
}
