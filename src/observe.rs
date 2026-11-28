//! Prometheus metrics, liveness and readiness, and the small HTTP server that
//! exposes them.
//!
//! # What to alert on
//!
//! - `pulse_ingestor_partition_fetching == 0` for a partition this instance
//!   is assigned: it is not being consumed. Either a `DATA_GAP` paused it at
//!   assignment, or its fetch position fell outside the log while running
//!   (retention outran consumption). librdkafka's error for the second case
//!   does not name the partition; this gauge does.
//! - `pulse_ingestor_consumer_lag` growing: the latest offset minus the
//!   committed one. Because this service commits only after a range is staged,
//!   this is how much is not yet safely in staging. Up to one range per
//!   partition of it is normal.
//! - `pulse_ingestor_data_gaps_total` increasing at all.
//! - `pulse_ingestor_upload_failures_total{class="auth"}` increasing at all.
//!
//! # Liveness is about the consume loop, not the process
//!
//! `/livez` fails when the consume loop has not completed an iteration for
//! [`LIVENESS_STALE_AFTER`]. A long upload can legitimately hold the loop for
//! minutes, so the threshold matches `max.poll.interval.ms` (`kafka.rs`):
//! beyond that the broker has already given this member's partitions away, and
//! restarting is the right response. Restarting loses nothing, since nothing
//! uncommitted is lost (it is re-read).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use prometheus::{
    Encoder as _, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    Registry, TextEncoder,
};
use tracing::info;

/// How long the consume loop may go without an iteration before `/livez`
/// fails. Equal to the consumer's `max.poll.interval.ms`.
pub const LIVENESS_STALE_AFTER: Duration = Duration::from_secs(600);

/// Every metric this service exports. One registry per instance, so tests
/// never share state.
pub struct Metrics {
    registry: Registry,
    pub records: IntCounterVec,
    pub malformed: IntCounterVec,
    pub uploads: IntCounterVec,
    pub upload_bytes: Histogram,
    pub upload_seconds: Histogram,
    pub upload_failures: IntCounterVec,
    pub commits: IntCounter,
    pub superseded: IntCounter,
    pub revocations: IntCounter,
    pub data_gaps: IntCounter,
    pub buffered_records: IntGauge,
    pub buffered_partitions: IntGauge,
    pub consumer_lag: IntGaugeVec,
    pub read_lag: IntGaugeVec,
    pub fetching: IntGaugeVec,
}

const PARTITION: &[&str] = &["topic", "partition"];

impl Metrics {
    /// # Errors
    ///
    /// Only if two metrics share a name, which is a bug in this function.
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        let counter_vec = |name: &str, help: &str, labels: &[&str]| {
            let m = IntCounterVec::new(Opts::new(name, help), labels)?;
            registry.register(Box::new(m.clone()))?;
            Ok::<_, prometheus::Error>(m)
        };
        let counter = |name: &str, help: &str| {
            let m = IntCounter::new(name, help)?;
            registry.register(Box::new(m.clone()))?;
            Ok::<_, prometheus::Error>(m)
        };
        let gauge = |name: &str, help: &str| {
            let m = IntGauge::new(name, help)?;
            registry.register(Box::new(m.clone()))?;
            Ok::<_, prometheus::Error>(m)
        };
        let gauge_vec = |name: &str, help: &str| {
            let m = IntGaugeVec::new(Opts::new(name, help), PARTITION)?;
            registry.register(Box::new(m.clone()))?;
            Ok::<_, prometheus::Error>(m)
        };
        let histogram = |name: &str, help: &str, buckets: Vec<f64>| {
            let m = Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets))?;
            registry.register(Box::new(m.clone()))?;
            Ok::<_, prometheus::Error>(m)
        };

        Ok(Self {
            records: counter_vec(
                "pulse_ingestor_records_total",
                "Records consumed from Kafka",
                &["topic"],
            )?,
            malformed: counter_vec(
                "pulse_ingestor_malformed_records_total",
                "Records that were not a valid gateway envelope (staged as flagged rows)",
                &["topic"],
            )?,
            uploads: counter_vec(
                "pulse_ingestor_uploads_total",
                "Objects written to staging, by whether the range was complete or partial",
                &["kind"],
            )?,
            upload_bytes: histogram(
                "pulse_ingestor_upload_bytes",
                "Size of each object written to staging",
                vec![1e3, 1e4, 1e5, 1e6, 8.4e6, 3.2e7, 1.28e8, 5.12e8, 2e9],
            )?,
            upload_seconds: histogram(
                "pulse_ingestor_upload_seconds",
                "Time to write one object, retries included",
                vec![0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0],
            )?,
            upload_failures: counter_vec(
                "pulse_ingestor_upload_failures_total",
                "Failed upload attempts, by class: retryable, auth (never retried), permanent",
                &["class"],
            )?,
            commits: counter(
                "pulse_ingestor_commits_total",
                "Offsets committed, one per completed range",
            )?,
            superseded: counter(
                "pulse_ingestor_superseded_uploads_total",
                "Uploads skipped because the object already held a higher offset",
            )?,
            revocations: counter(
                "pulse_ingestor_revocations_total",
                "Partitions revoked while holding buffered records",
            )?,
            data_gaps: counter(
                "pulse_ingestor_data_gaps_total",
                "Partitions found with a position outside the log (records deleted before staging)",
            )?,
            buffered_records: gauge(
                "pulse_ingestor_buffered_records",
                "Records held in memory, across all partitions",
            )?,
            buffered_partitions: gauge(
                "pulse_ingestor_buffered_partitions",
                "Partitions holding records in memory",
            )?,
            consumer_lag: gauge_vec(
                "pulse_ingestor_consumer_lag",
                "Latest offset minus committed offset: what is not yet safely staged",
            )?,
            read_lag: gauge_vec(
                "pulse_ingestor_read_lag",
                "Latest offset minus the next offset this instance will read",
            )?,
            fetching: gauge_vec(
                "pulse_ingestor_partition_fetching",
                "1 if an assigned partition is being consumed, 0 if it is stopped or paused",
            )?,
            registry,
        })
    }

    /// The Prometheus text exposition of every metric.
    #[must_use]
    pub fn render(&self) -> String {
        let mut buf = Vec::new();
        // Encoding into a Vec cannot fail for well-formed metric families.
        let _ = TextEncoder::new().encode(&self.registry.gather(), &mut buf);
        String::from_utf8(buf).unwrap_or_default()
    }

    /// Update the per-partition gauges from one librdkafka statistics report.
    ///
    /// Only partitions this instance is assigned are reported; the rest are
    /// removed, so a partition that moved to another instance does not leave
    /// a stale series behind.
    pub fn observe_partition(&self, topic: &str, p: &PartitionStats) {
        let partition = p.partition.to_string();
        let labels = [topic, partition.as_str()];
        if !p.assigned {
            let _ = self.consumer_lag.remove_label_values(&labels);
            let _ = self.read_lag.remove_label_values(&labels);
            let _ = self.fetching.remove_label_values(&labels);
            return;
        }
        self.fetching
            .with_label_values(&labels)
            .set(i64::from(p.fetch_state == "active"));
        if p.high >= 0 {
            // Never committed: everything from the log start is unstaged. A new
            // group's backlog must show up as lag, not as a missing series.
            let staged_up_to = [p.committed, p.low].into_iter().find(|o| *o >= 0);
            if let Some(staged_up_to) = staged_up_to {
                self.consumer_lag
                    .with_label_values(&labels)
                    .set((p.high - staged_up_to).max(0));
            }
            // The next offset to read: what was last handed to the
            // application, else where the group resumes, else the log start.
            let position = [p.consumed, p.committed, p.low]
                .into_iter()
                .find(|o| *o >= 0);
            if let Some(position) = position {
                self.read_lag
                    .with_label_values(&labels)
                    .set((p.high - position).max(0));
            }
        }
    }
}

/// The fields of one partition's statistics this service uses. Decoupled from
/// rdkafka's type so the mapping is testable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionStats {
    pub partition: i32,
    /// Assigned to this instance (librdkafka's `desired`).
    pub assigned: bool,
    pub fetch_state: String,
    pub low: i64,
    pub high: i64,
    pub committed: i64,
    /// One past the last offset handed to the application.
    pub consumed: i64,
}

/// Liveness and readiness state, shared by the consume loop and the server.
#[derive(Debug, Default)]
pub struct Health {
    started: AtomicBool,
    stopping: AtomicBool,
    /// Unix milliseconds of the consume loop's last iteration.
    heartbeat_ms: AtomicU64,
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

impl Health {
    /// The consume loop is running.
    pub fn started(&self) {
        self.beat();
        self.started.store(true, Ordering::Relaxed);
    }

    /// Shutdown has begun: stop advertising readiness.
    pub fn stopping(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }

    /// The consume loop completed an iteration.
    pub fn beat(&self) {
        self.heartbeat_ms.store(unix_ms(), Ordering::Relaxed);
    }

    /// Ready: the consume loop is running and not shutting down.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.started.load(Ordering::Relaxed) && !self.stopping.load(Ordering::Relaxed)
    }

    /// Live: the consume loop has not been stuck for longer than
    /// `stale_after`. Before it starts, the process counts as live: startup
    /// is readiness's business.
    #[must_use]
    pub fn is_live(&self, stale_after: Duration) -> bool {
        if !self.started.load(Ordering::Relaxed) {
            return true;
        }
        let since = unix_ms().saturating_sub(self.heartbeat_ms.load(Ordering::Relaxed));
        u128::from(since) <= stale_after.as_millis()
    }
}

#[derive(Clone)]
struct Ops {
    metrics: Arc<Metrics>,
    health: Arc<Health>,
    stale_after: Duration,
}

fn router(ops: Ops) -> Router {
    Router::new()
        .route(
            "/livez",
            get(|State(o): State<Ops>| async move {
                if o.health.is_live(o.stale_after) {
                    (StatusCode::OK, "live\n")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "consume loop stalled\n")
                }
            }),
        )
        .route(
            "/readyz",
            get(|State(o): State<Ops>| async move {
                if o.health.is_ready() {
                    (StatusCode::OK, "ready\n")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "not ready\n")
                }
            }),
        )
        .route(
            "/metrics",
            get(|State(o): State<Ops>| async move {
                (
                    [("content-type", "text/plain; version=0.0.4")],
                    o.metrics.render(),
                )
            }),
        )
        .with_state(ops)
}

/// The bound ops server. Dropping the handle does not stop it; call
/// [`OpsServer::stop`].
pub struct OpsServer {
    pub addr: SocketAddr,
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl OpsServer {
    /// Bind `addr` and serve `/livez`, `/readyz` and `/metrics` until stopped.
    ///
    /// # Errors
    ///
    /// Fails if the address cannot be bound.
    pub async fn start(
        addr: SocketAddr,
        metrics: Arc<Metrics>,
        health: Arc<Health>,
        stale_after: Duration,
    ) -> std::io::Result<Self> {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let app = router(Ops {
            metrics,
            health,
            stale_after,
        });
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await;
        });
        info!(%addr, "ops server listening: /livez /readyz /metrics");
        Ok(Self { addr, stop, task })
    }

    /// Stop serving. Called after the final flush, so probes keep answering
    /// while it runs.
    pub async fn stop(self) {
        let _ = self.stop.send(());
        let _ = self.task.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(
        fetch_state: &str,
        low: i64,
        high: i64,
        committed: i64,
        consumed: i64,
    ) -> PartitionStats {
        PartitionStats {
            partition: 3,
            assigned: true,
            fetch_state: fetch_state.to_owned(),
            low,
            high,
            committed,
            consumed,
        }
    }

    fn value(gauge: &IntGaugeVec) -> Option<i64> {
        gauge
            .get_metric_with_label_values(&["ingestion-events", "3"])
            .ok()
            .map(|g| g.get())
    }

    #[test]
    fn lag_is_measured_from_the_committed_and_the_read_positions() {
        let m = Metrics::new().unwrap();
        m.observe_partition("ingestion-events", &stats("active", 0, 1_000, 400, 900));
        assert_eq!(value(&m.consumer_lag), Some(600), "not yet staged");
        assert_eq!(value(&m.read_lag), Some(100), "not yet read");
        assert_eq!(value(&m.fetching), Some(1));
    }

    #[test]
    fn a_partition_never_committed_lags_from_the_log_start() {
        let m = Metrics::new().unwrap();
        m.observe_partition("ingestion-events", &stats("active", 100, 1_000, -1, -1));
        assert_eq!(value(&m.consumer_lag), Some(900));
    }

    #[test]
    fn a_paused_partition_reports_not_fetching_and_its_read_lag_from_the_commit() {
        // A DATA_GAP partition: paused at assignment, nothing consumed yet.
        let m = Metrics::new().unwrap();
        m.observe_partition("ingestion-events", &stats("stopped", 50, 100, 40, -1));
        assert_eq!(value(&m.fetching), Some(0));
        assert_eq!(value(&m.read_lag), Some(60));
    }

    #[test]
    fn a_partition_no_longer_assigned_drops_its_series() {
        let m = Metrics::new().unwrap();
        m.observe_partition("ingestion-events", &stats("active", 0, 10, 5, 5));
        let mut gone = stats("none", 0, 10, 5, 5);
        gone.assigned = false;
        m.observe_partition("ingestion-events", &gone);
        assert!(!m.render().contains("partition=\"3\""));
    }

    #[test]
    fn the_exposition_contains_every_metric_family() {
        let m = Metrics::new().unwrap();
        m.records.with_label_values(&["t"]).inc();
        m.uploads.with_label_values(&["complete"]).inc();
        m.upload_failures.with_label_values(&["auth"]).inc();
        m.observe_partition("t", &stats("active", 0, 1, 0, 0));
        let text = m.render();
        for name in [
            "pulse_ingestor_records_total",
            "pulse_ingestor_uploads_total",
            "pulse_ingestor_upload_failures_total",
            "pulse_ingestor_commits_total",
            "pulse_ingestor_data_gaps_total",
            "pulse_ingestor_buffered_records",
            "pulse_ingestor_consumer_lag",
            "pulse_ingestor_partition_fetching",
        ] {
            assert!(text.contains(name), "{name} missing");
        }
    }

    #[test]
    fn readiness_follows_the_loop_and_shutdown() {
        let h = Health::default();
        assert!(!h.is_ready(), "not before the loop starts");
        h.started();
        assert!(h.is_ready());
        h.stopping();
        assert!(!h.is_ready(), "not once shutdown begins");
    }

    #[test]
    fn liveness_fails_only_when_the_loop_has_stalled() {
        let h = Health::default();
        assert!(h.is_live(Duration::ZERO), "live before the loop starts");
        h.started();
        assert!(h.is_live(Duration::from_secs(60)));
        h.heartbeat_ms.store(0, Ordering::Relaxed);
        assert!(
            !h.is_live(Duration::from_secs(60)),
            "a loop silent since 1970 is stuck"
        );
    }

    #[tokio::test]
    async fn the_server_answers_probes_and_scrapes() {
        let metrics = Arc::new(Metrics::new().unwrap());
        let health = Arc::new(Health::default());
        let server = OpsServer::start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&metrics),
            Arc::clone(&health),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let url = |path: &str| format!("http://{}{path}", server.addr);
        let status = |path: &'static str| {
            let u = url(path);
            async move { reqwest::get(u).await.unwrap().status().as_u16() }
        };

        assert_eq!(status("/livez").await, 200);
        assert_eq!(status("/readyz").await, 503);
        health.started();
        assert_eq!(status("/readyz").await, 200);

        metrics.commits.inc();
        let body = reqwest::get(url("/metrics"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(body.contains("pulse_ingestor_commits_total 1"));

        server.stop().await;
    }
}
