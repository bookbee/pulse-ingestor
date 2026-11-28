//! Binary entry point: wire the layers together and run until told to stop.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use pulse_ingestor::batching::Granularity;
use pulse_ingestor::config::Config;
use pulse_ingestor::envelope::SchemaMode;
use pulse_ingestor::kafka::{self, KafkaCommitter};
use pulse_ingestor::observe::{Health, LIVENESS_STALE_AFTER, Metrics, OpsServer};
use pulse_ingestor::pipeline::{BatchPolicy, Pipeline, RetryPolicy};
use pulse_ingestor::sink::{GcsSink, Sink as _};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // `.env` is the binary's business, not the config module's, so tests and
    // containers can supply the environment directly.
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_target(false)
        .init();

    let config = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            // Every problem at once, not one per restart.
            error!("{e}");
            std::process::exit(1);
        }
    };

    let sink = GcsSink::new(&config.gcs_bucket, config.storage_emulator_host.as_deref())
        .context("building the GCS sink")?;

    info!(
        version = env!("CARGO_PKG_VERSION"),
        kafka = %config.bootstrap_servers,
        kafka_security = config.kafka_security.describe(),
        group = %config.consumer_group,
        topics = ?config.topics.all(),
        sink = %sink.describe(),
        batch_offset_range = config.batch_offset_range.get(),
        idle_flush_ms = config.batch_max_idle_ms,
        max_age_ms = config.batch_max_age_ms,
        ops = %config.ops_addr,
        "starting pulse-ingestor"
    );
    if config.storage_emulator_host.is_some() {
        info!(
            "GCS emulator in use — no IAM, plain HTTP; auth is unverified until the dev deployment"
        );
    }

    let metrics = Arc::new(Metrics::new().context("registering metrics")?);
    let health = Arc::new(Health::default());
    let ops = OpsServer::start(
        config.ops_addr,
        Arc::clone(&metrics),
        Arc::clone(&health),
        LIVENESS_STALE_AFTER,
    )
    .await
    .with_context(|| format!("binding the ops server to {}", config.ops_addr))?;

    let (consumer, revocations) =
        kafka::build_consumer(&config, Arc::clone(&metrics)).context("connecting to Kafka")?;
    let committer = KafkaCommitter::new(Arc::clone(&consumer));

    let batch = BatchPolicy {
        range_size: config.batch_offset_range,
        idle: Duration::from_millis(config.batch_max_idle_ms),
        max_age: Duration::from_millis(config.batch_max_age_ms),
        // Deliberately not configurable yet: changing it renames every
        // partially written range. It becomes a per-consumer setting, fixed at
        // creation, with the runtime consumer API (migration plan P5).
        granularity: Granularity::DAY,
        // Fixed per consumer for the same reason (P5). The `ingestion-*` topics
        // carry the gateway's envelope.
        schema: SchemaMode::Envelope,
    };
    let mut pipeline = Pipeline::new(sink, committer, batch, RetryPolicy::default(), metrics);

    let (tx, rx) = tokio::sync::watch::channel(false);
    let signalled = Arc::new(std::sync::OnceLock::new());
    let signalled_at = Arc::clone(&signalled);
    tokio::spawn(async move {
        wait_for_signal().await;
        let _ = signalled_at.set(std::time::Instant::now());
        let _ = tx.send(true);
    });

    // The timers are checked more often than either fires, so a partition
    // that goes quiet or ages out is noticed promptly without spinning.
    let shortest = config.batch_max_idle_ms.min(config.batch_max_age_ms);
    let idle_check = Duration::from_millis((shortest / 4).max(250));

    // Shutdown, on SIGTERM or Ctrl-C: readiness turns off at once, every
    // complete range is uploaded and committed, every partial one is uploaded
    // and NOT committed (rule 2: it is re-read by whoever owns it next), and
    // only then does the ops server stop, so liveness keeps answering while the
    // final uploads run. A kill before they finish loses nothing: all of it is
    // uncommitted. Give the pod a termination grace period long enough for one
    // round of uploads (see the upload_seconds metric).
    let result = kafka::run(
        consumer,
        revocations,
        &mut pipeline,
        idle_check,
        rx,
        &health,
    )
    .await;
    ops.stop().await;
    result?;

    match signalled.get() {
        Some(at) => info!(
            shutdown_ms = at.elapsed().as_millis(),
            "exited cleanly after flushing"
        ),
        None => info!("exited cleanly"),
    }
    Ok(())
}

/// Ctrl-C, or SIGTERM from a container runtime.
async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                error!(error = %e, "cannot listen for SIGTERM; Ctrl-C only");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
