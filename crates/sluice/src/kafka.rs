//! Per-message decision for the Kafka source. `handle` takes no Kafka types, so it is testable without a broker; `run` is the consumer loop.

use std::{sync::Arc, time::Duration};

use rdkafka::{
    ClientConfig, ClientContext, Message,
    consumer::{Consumer, ConsumerContext, StreamConsumer},
    statistics::Statistics,
};
use sluice_core::event::IngestBatch;
use tokio::{sync::oneshot, time::sleep};
use tracing::{Instrument, info_span, warn};

use crate::{AppState, IngestError, ingest};

#[must_use]
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Action {
    /// Done or skipped: the caller may store the offset.
    Store,
    /// Not accepted yet: redeliver the same message after a backoff.
    Retry,
    /// The WAL writer is gone: the caller stops without storing the offset.
    Stop,
}

/// Decide what one Kafka message value means for ingest.
pub async fn handle(state: &Arc<AppState>, payload: Option<&[u8]>) -> Action {
    let parsed = match payload {
        None => Err("null payload".to_string()),
        Some(bytes) => {
            serde_json::from_slice::<IngestBatch>(bytes).map_err(|e| format!("invalid JSON: {e}"))
        }
    };
    let batch = match parsed {
        Ok(batch) => batch,
        Err(error) => return skip(&error),
    };
    match ingest(state, batch, "kafka").await {
        Ok(response) => {
            if let Some(first) = response.rejected.first() {
                warn!(
                    rejected = response.rejected.len(),
                    index = first.index,
                    error = %first.error,
                    "kafka message had rejected events"
                );
            }
            metrics::counter!("sluice_kafka_messages_total", "outcome" => "ingested").increment(1);
            Action::Store
        }
        Err(IngestError::BadRequest(error)) => skip(&error),
        Err(IngestError::Pending | IngestError::QueueFull) => Action::Retry,
        Err(IngestError::NotAcked) => Action::Stop,
    }
}

fn skip(error: &str) -> Action {
    // ponytail: no ingest DLQ: the message stays in Kafka until retention and the log has partition/offset; add a dead-letter topic when retention isn't enough.
    warn!(%error, "kafka message skipped");
    metrics::counter!("sluice_kafka_messages_total", "outcome" => "skipped").increment(1);
    Action::Store
}

pub struct KafkaConfig {
    pub brokers: String,
    pub topic: String,
    pub group: String,
}

const BACKOFF_START: Duration = Duration::from_millis(100);
const BACKOFF_CAP: Duration = Duration::from_secs(2);
/// Pause after a recv() error, so a persistent error does not hot-loop.
const RECV_ERROR_PAUSE: Duration = Duration::from_secs(1);

/// Reports consumer lag, summed over the topic's partitions, from rdkafka's statistics callback.
struct LagContext {
    topic: String,
}

impl ClientContext for LagContext {
    fn stats(&self, statistics: Statistics) {
        let lag: i64 = statistics.topics.get(&self.topic).map_or(0, |topic| {
            topic
                .partitions
                .iter()
                .filter(|(partition, _)| **partition >= 0)
                .map(|(_, p)| p.consumer_lag)
                .filter(|lag| *lag >= 0)
                .sum()
        });
        metrics::gauge!("sluice_kafka_lag").set(lag as f64);
    }
}

impl ConsumerContext for LagContext {}

/// Consumes the topic until `stop` fires (or its sender is dropped). Returns an error only when the WAL writer is gone.
// ponytail: one message at a time: ceiling about one message per WAL sync (~300 msg/s). Task per partition (or pipelining) when producers send small batches at volume.
pub async fn run(
    cfg: KafkaConfig,
    state: Arc<AppState>,
    mut stop: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    let consumer: StreamConsumer<LagContext> = ClientConfig::new()
        .set("bootstrap.servers", &cfg.brokers)
        .set("group.id", &cfg.group)
        .set("enable.auto.commit", "true")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("statistics.interval.ms", "2000")
        .create_with_context(LagContext {
            topic: cfg.topic.clone(),
        })?;
    consumer.subscribe(&[&cfg.topic])?;

    'consume: loop {
        let msg = tokio::select! {
            _ = &mut stop => break 'consume Ok(()),
            received = consumer.recv() => match received {
                Ok(msg) => msg,
                Err(error) => {
                    warn!(%error, "kafka receive failed");
                    tokio::select! {
                        _ = &mut stop => break 'consume Ok(()),
                        _ = sleep(RECV_ERROR_PAUSE) => {}
                    }
                    continue;
                }
            },
        };
        let mut backoff = BACKOFF_START;
        loop {
            // The span gives handle()'s skip warnings the partition and offset.
            let span = info_span!(
                "kafka_message",
                topic = msg.topic(),
                partition = msg.partition(),
                offset = msg.offset()
            );
            match handle(&state, msg.payload()).instrument(span).await {
                Action::Store => {
                    if let Err(error) = consumer.store_offset_from_message(&msg) {
                        warn!(%error, topic = msg.topic(), partition = msg.partition(), offset = msg.offset(), "kafka offset store failed");
                    }
                    break;
                }
                Action::Retry => {
                    // If the queue stays full longer than max.poll.interval.ms (300 s default), librdkafka leaves the group,
                    // the store fails (warned) and the message is redelivered; at-least-once still holds.
                    metrics::counter!("sluice_kafka_messages_total", "outcome" => "retried")
                        .increment(1);
                    tokio::select! {
                        _ = &mut stop => break 'consume Ok(()),
                        _ = sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(BACKOFF_CAP);
                }
                Action::Stop => {
                    break 'consume Err(anyhow::anyhow!(
                        "WAL writer stopped before acking kafka offset {} of partition {}",
                        msg.offset(),
                        msg.partition()
                    ));
                }
            }
        }
    }
}
