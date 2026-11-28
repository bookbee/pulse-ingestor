//! Binary entry point: wire the layers together and run until told to stop.

use std::sync::Arc;

use anyhow::Context as _;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use prometheus::Registry;
use pulse_ingestor::api::{self, Api};
use pulse_ingestor::config::Config;
use pulse_ingestor::observe::{self, Health, LIVENESS_STALE_AFTER, OpsServer};
use pulse_ingestor::pipeline::RetryPolicy;
use pulse_ingestor::store::ConsumerStore;
use pulse_ingestor::supervisor::{Runtime, Statuses, Supervisor};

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

    info!(
        version = env!("CARGO_PKG_VERSION"),
        kafka = %config.kafka.bootstrap_servers,
        kafka_security = config.kafka.security.describe(),
        definitions = %config.consumers_topic,
        default_bucket = %config.gcs_bucket,
        gcs = config.storage_emulator_host.as_deref().unwrap_or("real GCS"),
        http = %config.ops_addr,
        "starting pulse-ingestor"
    );
    if config.storage_emulator_host.is_some() {
        info!(
            "GCS emulator in use — no IAM, plain HTTP; auth is unverified until the dev deployment"
        );
    }

    let registry = Registry::new();
    let health = Arc::new(Health::default());
    let statuses = Arc::new(Statuses::default());

    // Probes answer from the start; readiness and the API wait for the
    // definitions.
    let api = Arc::new(Api {
        store: std::sync::OnceLock::new(),
        statuses: Arc::clone(&statuses),
        defaults: config.defaults(),
        kafka: config.kafka.clone(),
        api_key: config.api_key.clone(),
    });
    let app = observe::routes(registry.clone(), Arc::clone(&health), LIVENESS_STALE_AFTER)
        .merge(api::routes(Arc::clone(&api)));
    let server = OpsServer::start(config.ops_addr, app)
        .await
        .with_context(|| format!("binding the HTTP server to {}", config.ops_addr))?;

    let store = Arc::new(
        ConsumerStore::open(&config.kafka, &config.consumers_topic)
            .await
            .context("loading consumer definitions")?,
    );
    if store.never_written() {
        for seed in config.seeds() {
            info!(consumer = %seed.id, topic = %seed.topic, "writing seed consumer definition");
            store
                .put(&seed)
                .await
                .with_context(|| format!("writing seed definition {}", seed.id))?;
        }
    }

    let _ = api.store.set(Arc::clone(&store));
    health.started();

    let (tx, rx) = tokio::sync::watch::channel(false);
    let signalled = Arc::new(std::sync::OnceLock::new());
    let signalled_at = Arc::clone(&signalled);
    let signal_health = Arc::clone(&health);
    tokio::spawn(async move {
        wait_for_signal().await;
        let _ = signalled_at.set(std::time::Instant::now());
        signal_health.stopping();
        let _ = tx.send(true);
    });

    // Shutdown, on SIGTERM or Ctrl-C: readiness turns off at once, then every
    // consumer stops together: complete ranges are uploaded and committed,
    // partial ones uploaded and NOT committed (rule 2: they are re-read by
    // whoever owns them next). Only then does the HTTP server stop, so
    // liveness keeps answering while the final uploads run. A kill before they
    // finish loses nothing: all of it is uncommitted. The stop is bounded by
    // STOP_TIMEOUT_MS, after which unfinished uploads are abandoned (see
    // supervisor.rs); keep the pod's termination grace period above it.
    let supervisor = Supervisor::new(
        Runtime {
            kafka: config.kafka.clone(),
            registry,
            health: Arc::clone(&health),
            storage_emulator_host: config.storage_emulator_host.clone(),
            retry: RetryPolicy::default(),
            stop_timeout: std::time::Duration::from_millis(config.stop_timeout_ms),
        },
        statuses,
    );
    supervisor.run(Arc::clone(&store), rx).await;
    server.stop().await;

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
