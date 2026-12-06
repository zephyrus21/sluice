use std::future::Future;
use std::time::Instant;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use clap::{Args, Parser, Subcommand, ValueEnum};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use sluice::{
    AppState,
    clickhouse::ClickHouseSink,
    consumer::{ConsumerConfig, run_consumer, store_offset},
    hash_api_key, inspect, kafka,
    meta::{self, MetaSink, Tuning},
    router,
    writer::{FsyncPolicy, rebuild_dedup, spawn_wal_writer},
};
use sluice_core::dedup::Dedup;
use sluice_wal::{Wal, earliest_offset, retain};
use tokio::{
    net::TcpListener,
    signal::{self, unix::SignalKind},
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

const SECONDS_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
];
const GROUP_EVENT_BUCKETS: &[f64] = &[
    1.0, 10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0, 10000.0, 50000.0,
];

#[derive(Parser)]
#[command(version, about = "Sluice event ingest server")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the ingest server.
    Serve(Box<Serve>),
    /// Set a consumer's committed offset. Run while the server is stopped.
    ResetOffset(ResetOffset),
    /// Re-send dead-lettered Meta events. Run while the server is stopped.
    DlqReplay(DlqReplay),
    /// Show the WAL, DLQ and consumer offsets, or dump records as JSON lines. Read-only, safe while serving.
    Inspect(Inspect),
}

#[derive(Args)]
struct Serve {
    /// Address to listen on.
    #[arg(long, env = "SLUICE_LISTEN", default_value = "0.0.0.0:8080")]
    listen: SocketAddr,
    /// Static API key, sent by clients as a Bearer token.
    #[arg(long, env = "SLUICE_API_KEY")]
    api_key: String,
    /// Dedup window in seconds. Ids are remembered for between 1x and 2x this.
    #[arg(long, env = "SLUICE_DEDUP_WINDOW_SECS", default_value_t = 600)]
    dedup_window_secs: u64,
    /// Bounded queue capacity, in batches.
    #[arg(long, env = "SLUICE_QUEUE_CAPACITY", default_value_t = 1024)]
    queue_capacity: usize,
    /// Data directory. The WAL lives in <data-dir>/wal, consumer offsets in <data-dir>/offsets.
    #[arg(long, env = "SLUICE_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    /// fsync each group commit before acking (always), or never (unsafe on power loss).
    #[arg(long, env = "SLUICE_FSYNC", value_enum, default_value_t = FsyncPolicy::Always)]
    fsync: FsyncPolicy,
    /// WAL segment size in MiB. At most 4000: index positions are u32, and a segment must leave room for one 8 MiB group and a 2 MB record.
    #[arg(long, env = "SLUICE_SEGMENT_MB", default_value_t = 1024)]
    segment_mb: u64,
    /// Keep WAL segments at least this many hours, even after every consumer has read them.
    #[arg(long, env = "SLUICE_RETENTION_HOURS", default_value_t = 24)]
    retention_hours: u64,
    /// ClickHouse HTTP URL. Absent means no ClickHouse consumer.
    #[arg(long, env = "SLUICE_CLICKHOUSE_URL")]
    clickhouse_url: Option<String>,
    /// ClickHouse database.
    #[arg(long, env = "SLUICE_CLICKHOUSE_DATABASE", default_value = "default")]
    clickhouse_database: String,
    /// ClickHouse user.
    #[arg(long, env = "SLUICE_CLICKHOUSE_USER", default_value = "default")]
    clickhouse_user: String,
    /// ClickHouse password.
    #[arg(long, env = "SLUICE_CLICKHOUSE_PASSWORD", default_value = "")]
    clickhouse_password: String,
    /// Destinations file (TOML) with the [meta] section. Absent means no Meta consumer.
    #[arg(long, env = "SLUICE_DESTINATIONS")]
    destinations: Option<PathBuf>,
    /// Kafka bootstrap servers. Absent means no Kafka consumer.
    #[arg(long, env = "SLUICE_KAFKA_BROKERS")]
    kafka_brokers: Option<String>,
    /// Kafka topic to ingest batches from.
    #[arg(long, env = "SLUICE_KAFKA_TOPIC", default_value = "sluice-events")]
    kafka_topic: String,
    /// Kafka consumer group.
    #[arg(long, env = "SLUICE_KAFKA_GROUP", default_value = "sluice")]
    kafka_group: String,
    /// Prometheus /metrics address.
    #[arg(long, env = "SLUICE_METRICS_LISTEN", default_value = "0.0.0.0:9090")]
    metrics_listen: SocketAddr,
    /// Fraction of traces sampled. Only used when OTEL_EXPORTER_OTLP_ENDPOINT is set.
    #[arg(long, env = "SLUICE_TRACE_SAMPLE_RATIO", default_value_t = 0.01)]
    trace_sample_ratio: f64,
    /// Seconds consumers get to finish after SIGTERM before they are aborted. Keep under the container's grace period.
    #[arg(long, env = "SLUICE_SHUTDOWN_TIMEOUT_SECS", default_value_t = 25)]
    shutdown_timeout_secs: u64,
}

#[derive(Args)]
struct ResetOffset {
    /// Data directory, as given to `serve`.
    #[arg(long, env = "SLUICE_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    /// Consumer name.
    #[arg(long)]
    consumer: String,
    /// `earliest`, `latest`, or an offset.
    #[arg(long)]
    to: String,
}

#[derive(Args)]
struct Inspect {
    /// Data directory, as given to `serve`.
    #[arg(long, env = "SLUICE_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    /// Dump this log's records instead of the summary.
    #[arg(long, value_enum)]
    log: Option<Log>,
    /// First offset to dump. Default: the earliest on disk.
    #[arg(long)]
    from: Option<u64>,
    /// Most records to dump.
    #[arg(long, default_value_t = 20)]
    limit: usize,
}

#[derive(Clone, Copy, ValueEnum)]
enum Log {
    Wal,
    Dlq,
}

#[derive(Args)]
struct DlqReplay {
    /// Data directory, as given to `serve`.
    #[arg(long, env = "SLUICE_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,
    /// Destinations file (TOML) with the [meta] section.
    #[arg(long, env = "SLUICE_DESTINATIONS")]
    destinations: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    // One-shot commands never sample spans, they only log.
    let sample_ratio = match &cli.command {
        Command::Serve(cfg) => cfg.trace_sample_ratio,
        _ => 0.0,
    };
    let tracer = init_tracing(sample_ratio)?;
    let result = match cli.command {
        Command::Serve(cfg) => serve(*cfg).await,
        Command::ResetOffset(args) => reset_offset(args),
        Command::DlqReplay(args) => dlq_replay(args).await,
        Command::Inspect(args) => run_inspect(args),
    };
    if let Some(provider) = tracer
        && let Err(e) = provider.shutdown()
    {
        tracing::warn!(error = %e, "flushing traces failed");
    }
    result
}

/// JSON logs on stdout. The OTLP span layer is built only when OTEL_EXPORTER_OTLP_ENDPOINT is set.
fn init_tracing(sample_ratio: f64) -> anyhow::Result<Option<SdkTracerProvider>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt::layer().json();
    if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none() {
        tracing_subscriber::registry()
            .with(filter)
            .with(logs)
            .init();
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()?;
    let sampler = Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(sample_ratio)));
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(sampler)
        .build();
    let otel = tracing_opentelemetry::layer().with_tracer(provider.tracer("sluice"));
    tracing_subscriber::registry()
        .with(filter)
        .with(logs)
        .with(otel)
        .init();
    Ok(Some(provider))
}

async fn serve(cfg: Serve) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=4000).contains(&cfg.segment_mb),
        "--segment-mb must be between 1 and 4000"
    );
    PrometheusBuilder::new()
        .with_http_listener(cfg.metrics_listen)
        .set_buckets_for_metric(Matcher::Suffix("_seconds".into()), SECONDS_BUCKETS)?
        .set_buckets_for_metric(
            Matcher::Full("sluice_wal_group_events".into()),
            GROUP_EVENT_BUCKETS,
        )?
        .install()?;
    tracing::info!(listen = %cfg.metrics_listen, "metrics listening");
    let wal_dir = cfg.data_dir.join("wal");
    let mut wal_cfg = sluice_wal::Config::new(wal_dir.clone());
    wal_cfg.segment_bytes = cfg.segment_mb << 20;
    let wal = Wal::open(wal_cfg)?;

    let window = Duration::from_secs(cfg.dedup_window_secs);
    let dedup = Dedup::new(window);
    let started = Instant::now();
    let keys = rebuild_dedup(&wal_dir, &dedup, window)?;
    metrics::gauge!("sluice_dedup_rebuilt_keys").set(keys as f64);
    tracing::info!(
        keys,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "dedup rebuilt from wal"
    );

    let (tx, rx) = mpsc::channel(cfg.queue_capacity);
    let (hwm, hwm_rx) = watch::channel(wal.next_offset());
    let writer = spawn_wal_writer(wal, rx, cfg.fsync, hwm);
    // Consumers are added here. Each one pushes its name, its handle and a receiver for its committed offset.
    let mut consumers: Vec<(&'static str, JoinHandle<anyhow::Result<()>>)> = Vec::new();
    let mut committed: Vec<watch::Receiver<u64>> = Vec::new();
    if let Some(url) = &cfg.clickhouse_url {
        let sink = ClickHouseSink::new(
            url,
            &cfg.clickhouse_database,
            &cfg.clickhouse_user,
            &cfg.clickhouse_password,
        )
        .await?;
        let (committed_tx, committed_rx) = watch::channel(0);
        let consumer_cfg = ConsumerConfig {
            name: "clickhouse".into(),
            wal_dir: wal_dir.clone(),
            offsets_dir: cfg.data_dir.join("offsets"),
            max_batch: 50_000,
            linger: Duration::from_secs(1),
        };
        consumers.push((
            "clickhouse",
            tokio::spawn(log_consumer_error(
                "clickhouse",
                run_consumer(consumer_cfg, sink, hwm_rx.clone(), committed_tx),
            )),
        ));
        committed.push(committed_rx);
    }
    let mut meta_pixels = None;
    if let Some(path) = &cfg.destinations {
        let meta_cfg = meta::load(path)?;
        let dlq = Wal::open(sluice_wal::Config::new(dlq_dir(&cfg.data_dir)))?;
        let sink = MetaSink::new(meta_cfg, Arc::new(Mutex::new(dlq)), Tuning::default())?;
        meta_pixels = Some(sink.pixels());
        let (committed_tx, committed_rx) = watch::channel(0);
        let consumer_cfg = ConsumerConfig {
            name: "meta".into(),
            wal_dir: wal_dir.clone(),
            offsets_dir: cfg.data_dir.join("offsets"),
            max_batch: 5000,
            linger: Duration::from_secs(1),
        };
        consumers.push((
            "meta",
            tokio::spawn(log_consumer_error(
                "meta",
                run_consumer(consumer_cfg, sink, hwm_rx, committed_tx),
            )),
        ));
        committed.push(committed_rx);
    }
    let retention = spawn_retention(
        wal_dir,
        committed,
        Duration::from_secs(cfg.retention_hours.saturating_mul(3600)),
    );
    let state = Arc::new(AppState {
        api_key_hash: hash_api_key(&cfg.api_key),
        dedup,
        tx,
        meta_pixels,
    });

    // Kafka is an ingest source like HTTP: it holds a state (so a sender to the WAL queue) and must stop before `drop(state)`.
    let kafka = cfg.kafka_brokers.as_ref().map(|brokers| {
        let (kafka_stop, stop_rx) = oneshot::channel::<()>();
        let kafka_cfg = kafka::KafkaConfig {
            brokers: brokers.clone(),
            topic: cfg.kafka_topic.clone(),
            group: cfg.kafka_group.clone(),
        };
        let handle = tokio::spawn(log_consumer_error(
            "kafka",
            kafka::run(kafka_cfg, Arc::clone(&state), stop_rx),
        ));
        (kafka_stop, handle)
    });

    let listener = TcpListener::bind(cfg.listen).await?;
    tracing::info!(listen = %cfg.listen, "listening");
    // As PID 1 in a container, SIGTERM (what `docker stop` sends) is ignored unless handled here.
    let mut sigterm = signal::unix::signal(SignalKind::terminate())?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let mut server = tokio::spawn(
        axum::serve(listener, router(Arc::clone(&state)))
            .with_graceful_shutdown(async move {
                let _ = stop_rx.await;
            })
            .into_future(),
    );
    tokio::select! {
        _ = signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }
    // One deadline for the whole shutdown: HTTP, then Kafka, then the writer, then consumers.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(cfg.shutdown_timeout_secs);
    let _ = stop_tx.send(());
    match tokio::time::timeout_at(deadline, &mut server).await {
        Ok(served) => served??,
        Err(_) => {
            server.abort();
            tracing::warn!("http connections still open at shutdown deadline, dropping them");
        }
    }

    if let Some((kafka_stop, mut kafka)) = kafka {
        // The loop finishes or abandons its in-flight message and stores nothing un-acked.
        let _ = kafka_stop.send(());
        match tokio::time::timeout_at(deadline, &mut kafka).await {
            // A failed run was already logged by log_consumer_error.
            Ok(Ok(_)) => {}
            Ok(Err(e)) => tracing::error!(consumer = "kafka", error = %e, "consumer task panicked"),
            Err(_) => {
                // Wait for the abort to land, so the task's `state` is dropped before the writer is joined.
                kafka.abort();
                let _ = kafka.await;
                tracing::warn!(
                    consumer = "kafka",
                    "kafka still running at shutdown deadline, aborted; its unstored message is redelivered on restart"
                );
            }
        }
    }

    tracing::info!("shutting down, draining writer");
    // Dropping the last sender closes the channel; the writer does a final sync and exits.
    drop(state);
    tokio::task::spawn_blocking(move || writer.join())
        .await?
        .map_err(|_| anyhow::anyhow!("wal writer thread panicked"))?;
    tracing::info!("writer stopped, waiting for consumers");
    // The writer dropped the high-water mark sender, so consumers drain up to it and exit.
    for (name, mut consumer) in consumers {
        match tokio::time::timeout_at(deadline, &mut consumer).await {
            // A failed consumer was already logged when it failed; keep shutting the others down.
            Ok(Ok(_)) => {}
            Ok(Err(e)) => tracing::error!(consumer = name, error = %e, "consumer task panicked"),
            Err(_) => {
                consumer.abort();
                tracing::warn!(
                    consumer = name,
                    "consumer still running at shutdown deadline, aborted; its uncommitted batch is redelivered on restart"
                );
            }
        }
    }
    retention.abort();
    tracing::info!("shutdown complete");
    Ok(())
}

/// Logs a consumer's error as soon as it happens; the result still goes back to the join at shutdown.
async fn log_consumer_error(
    consumer: &'static str,
    run: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let result = run.await;
    if let Err(e) = &result {
        tracing::error!(consumer, error = %e, "consumer failed");
    }
    result
}

/// Every 60 s, deletes WAL segments that all consumers have read and that are older than `retention`.
/// No consumers means nothing is known to be consumed, so nothing is deleted.
fn spawn_retention(
    wal_dir: PathBuf,
    committed: Vec<watch::Receiver<u64>>,
    retention: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        loop {
            tick.tick().await;
            let Some(consumed) = committed.iter().map(|rx| *rx.borrow()).min() else {
                continue;
            };
            let dir = wal_dir.clone();
            match tokio::task::spawn_blocking(move || retain(&dir, consumed, retention)).await {
                Ok(Ok(deleted)) if !deleted.is_empty() => {
                    tracing::info!(?deleted, consumed, "retention deleted wal segments");
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) => tracing::warn!(error = %e, "retention failed"),
                Err(e) => tracing::warn!(error = %e, "retention task failed"),
            }
        }
    })
}

/// Dead-lettered Meta events: a WAL of the same format, written before the main offset commits.
fn dlq_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("dlq").join("meta")
}

/// Re-sends the DLQ through the Meta sink. Events rejected again are appended past this run's end, so they wait for the next run.
async fn dlq_replay(args: DlqReplay) -> anyhow::Result<()> {
    let meta_cfg = meta::load(&args.destinations)?;
    let wal_dir = dlq_dir(&args.data_dir);
    let dlq = Wal::open(sluice_wal::Config::new(wal_dir.clone()))?;
    let hwm = dlq.next_offset();
    let dlq = Arc::new(Mutex::new(dlq));
    let sink = MetaSink::new(meta_cfg, Arc::clone(&dlq), Tuning::default())?;
    // Dropping the sender means the reader stops at `hwm` instead of waiting for new records.
    let (tx, rx) = watch::channel(hwm);
    drop(tx);
    let (committed, _) = watch::channel(0);
    let cfg = ConsumerConfig {
        name: "meta-dlq-replay".into(),
        wal_dir,
        offsets_dir: args.data_dir.join("offsets"),
        max_batch: 5000,
        linger: Duration::ZERO,
    };
    run_consumer(cfg, sink, rx, committed).await
}

fn run_inspect(args: Inspect) -> anyhow::Result<()> {
    let dir = match args.log {
        None => {
            print!("{}", inspect::summary(&args.data_dir)?);
            return Ok(());
        }
        Some(Log::Wal) => args.data_dir.join("wal"),
        Some(Log::Dlq) => dlq_dir(&args.data_dir),
    };
    inspect::dump(&dir, args.from, args.limit, &mut std::io::stdout().lock())
}

fn reset_offset(args: ResetOffset) -> anyhow::Result<()> {
    let wal_dir = args.data_dir.join("wal");
    let latest = Wal::open(sluice_wal::Config::new(wal_dir.clone()))?.next_offset();
    let earliest = earliest_offset(&wal_dir)?.unwrap_or(0);
    let offset = match args.to.as_str() {
        "latest" => latest,
        "earliest" => earliest,
        n => n
            .parse::<u64>()
            .context("--to must be earliest, latest, or an offset")?,
    };
    check_reset_target(offset, earliest, latest)?;
    store_offset(&args.data_dir.join("offsets"), &args.consumer, offset)?;
    tracing::info!(consumer = %args.consumer, offset, "consumer offset reset");
    Ok(())
}

/// A reset target must be readable: at or after the earliest record on disk, at or before the end of the WAL.
fn check_reset_target(offset: u64, earliest: u64, latest: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        offset >= earliest,
        "offset {offset} is below the earliest offset on disk ({earliest})"
    );
    anyhow::ensure!(
        offset <= latest,
        "offset {offset} is beyond the end of the WAL ({latest})"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_target_must_be_on_disk() {
        assert!(check_reset_target(5, 5, 9).is_ok());
        assert!(check_reset_target(9, 5, 9).is_ok());
        assert!(check_reset_target(4, 5, 9).is_err());
        assert!(check_reset_target(10, 5, 9).is_err());
    }
}
