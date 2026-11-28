//! Runs every active consumer definition as its own consume loop.
//!
//! Each consumer gets a consumer group (`pulse-ingestor-<id>`), a pipeline, a
//! sink for its bucket, and its own metrics. Every instance runs every active
//! consumer, and each group's partitions are shared between the instances
//! by Kafka's rebalancing.
//!
//! # Reconciling
//!
//! Whenever the definition table changes, the supervisor compares it with
//! what is running. A consumer that was deleted, paused or changed is stopped,
//! which is the normal graceful stop (complete ranges committed, partial ones
//! uploaded but not committed); a changed one then starts again with its new
//! definition. Only mutable fields can change, so a restart never renames
//! anything.
//!
//! # Stopping is bounded
//!
//! A stop flushes partial ranges, and an upload to a GCS that hangs can take
//! minutes (a 120 s request timeout, retried). Stops therefore share one
//! deadline, [`Runtime::stop_timeout`]; a consumer still flushing when it
//! passes is aborted. That loses nothing: whatever it had not uploaded is also
//! uncommitted, and is re-read by the next owner of the partition (rule 2).
//! The cost is only that the next owner re-uploads it.
//!
//! # A failing consumer does not stop the others
//!
//! When a consume loop fails (an upload that will not succeed, a commit that
//! fails), its uncommitted records are re-read on restart, so it is restarted
//! with backoff (1 s doubling to 60 s). Its status shows the error.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus::Registry;
use serde::Serialize;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::consumers::ConsumerDef;
use crate::kafka::{self, KafkaCommitter, KafkaConnection};
use crate::observe::{Health, Metrics};
use crate::pipeline::{Pipeline, RetryPolicy};
use crate::sink::GcsSink;
use crate::store::ConsumerStore;

const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// What every consume loop needs from the process.
pub struct Runtime {
    pub kafka: KafkaConnection,
    pub registry: Registry,
    pub health: Arc<Health>,
    pub storage_emulator_host: Option<String>,
    pub retry: RetryPolicy,
    /// See "Stopping is bounded".
    pub stop_timeout: Duration,
}

/// One consumer's state on this instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LocalStatus {
    /// `running`, or `restarting` after a failure.
    pub state: &'static str,
    /// Restarts since the consumer (or its latest definition) started.
    pub restarts: u32,
    pub last_error: Option<String>,
}

/// Status of the consumers running on this instance, by id. Shared with the
/// API.
#[derive(Debug, Default)]
pub struct Statuses(Mutex<BTreeMap<String, LocalStatus>>);

impl Statuses {
    #[must_use]
    pub fn get(&self, id: &str) -> Option<LocalStatus> {
        self.0.lock().ok()?.get(id).cloned()
    }

    fn set(&self, id: &str, status: LocalStatus) {
        if let Ok(mut m) = self.0.lock() {
            m.insert(id.to_owned(), status);
        }
    }

    fn remove(&self, id: &str) {
        if let Ok(mut m) = self.0.lock() {
            m.remove(id);
        }
    }
}

struct Running {
    def: ConsumerDef,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

/// Keeps the running consumers equal to the active definitions.
pub struct Supervisor {
    runtime: Arc<Runtime>,
    statuses: Arc<Statuses>,
    running: HashMap<String, Running>,
}

impl Supervisor {
    #[must_use]
    pub fn new(runtime: Runtime, statuses: Arc<Statuses>) -> Self {
        Self {
            runtime: Arc::new(runtime),
            statuses,
            running: HashMap::new(),
        }
    }

    /// Follow `store` until `shutdown`, then stop every consumer gracefully.
    pub async fn run(mut self, store: Arc<ConsumerStore>, mut shutdown: watch::Receiver<bool>) {
        let mut changes = store.changes();
        loop {
            self.reconcile(&store.list()).await;
            tokio::select! {
                changed = changes.changed() => if changed.is_err() { break },
                _ = shutdown.changed() => if *shutdown.borrow() { break },
            }
        }
        info!(consumers = self.running.len(), "stopping every consumer");
        let ids: Vec<String> = self.running.keys().cloned().collect();
        self.stop(&ids).await;
    }

    async fn reconcile(&mut self, defs: &[ConsumerDef]) {
        let desired: HashMap<&str, &ConsumerDef> = defs
            .iter()
            .filter(|d| d.is_active())
            .map(|d| (d.id.as_str(), d))
            .collect();

        let outdated: Vec<String> = self
            .running
            .iter()
            .filter(|(id, r)| desired.get(id.as_str()) != Some(&&r.def))
            .map(|(id, _)| id.clone())
            .collect();
        self.stop(&outdated).await;

        for (id, def) in desired {
            if !self.running.contains_key(id) {
                self.start((*def).clone());
            }
        }
    }

    fn start(&mut self, def: ConsumerDef) {
        info!(consumer = %def.id, topic = %def.topic, group = %def.group(), "starting consumer");
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(supervise(
            def.clone(),
            Arc::clone(&self.runtime),
            Arc::clone(&self.statuses),
            stopped,
        ));
        self.running
            .insert(def.id.clone(), Running { def, stop, task });
    }

    /// Stop these consumers together, each flushing as it goes, within one
    /// deadline. See "Stopping is bounded".
    async fn stop(&mut self, ids: &[String]) {
        let mut tasks = Vec::new();
        for id in ids {
            if let Some(r) = self.running.remove(id) {
                info!(consumer = %id, "stopping consumer");
                let _ = r.stop.send(true);
                tasks.push((id.clone(), r.task));
            }
        }
        let deadline = tokio::time::Instant::now() + self.runtime.stop_timeout;
        for (id, mut task) in tasks {
            match tokio::time::timeout_at(deadline, &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => error!(consumer = %id, error = %e, "consumer task panicked"),
                Err(_) => {
                    warn!(
                        consumer = %id,
                        timeout = ?self.runtime.stop_timeout,
                        "consumer did not finish its final uploads in time; abandoned. \
                         Nothing is lost: what it had not uploaded is uncommitted and is re-read"
                    );
                    task.abort();
                    // Wait for the abort, so its metrics are unregistered
                    // before a restart registers them again.
                    let _ = task.await;
                    self.runtime.health.forget(&id);
                }
            }
            self.statuses.remove(&id);
        }
    }
}

/// Run one consumer until told to stop, restarting it after failures.
async fn supervise(
    def: ConsumerDef,
    rt: Arc<Runtime>,
    statuses: Arc<Statuses>,
    mut stop: watch::Receiver<bool>,
) {
    let id = def.id.clone();
    let mut restarts = 0_u32;
    let mut backoff = BACKOFF_START;
    let mut last_error = None;
    loop {
        statuses.set(
            &id,
            LocalStatus {
                state: "running",
                restarts,
                last_error: last_error.clone(),
            },
        );
        let result = run_once(&def, &rt, stop.clone()).await;
        rt.health.forget(&id);
        let e = match result {
            Ok(()) => break,
            Err(e) => e,
        };
        let message = format!("{e:#}");
        error!(consumer = %id, error = %message, ?backoff, "consumer failed; restarting");
        last_error = Some(message);
        restarts += 1;
        statuses.set(
            &id,
            LocalStatus {
                state: "restarting",
                restarts,
                last_error: last_error.clone(),
            },
        );
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = stop.changed() => break,
        }
        if *stop.borrow() {
            break;
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
    info!(consumer = %id, "consumer stopped");
}

/// One run of a consumer: build everything, consume until stopped or failed.
async fn run_once(
    def: &ConsumerDef,
    rt: &Runtime,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::register(&rt.registry, &def.id)?);
    // Unregisters on drop, so an aborted stop does not leave this consumer's
    // series behind to block its next start.
    let _registered = Registered(Arc::clone(&metrics));
    let result = async {
        let sink = GcsSink::new(&def.bucket, rt.storage_emulator_host.as_deref())?;
        let (consumer, revocations) = kafka::build_consumer(
            &rt.kafka,
            &def.group(),
            &[def.topic.as_str()],
            Arc::clone(&metrics),
        )?;
        let committer = KafkaCommitter::new(Arc::clone(&consumer));
        let mut pipeline = Pipeline::new(
            sink,
            committer,
            def.batch_policy(),
            rt.retry,
            Arc::clone(&metrics),
        );
        // Timers are checked more often than either fires, so a partition that
        // goes quiet or ages out is noticed promptly without spinning.
        let idle_check = Duration::from_millis((def.idle_ms.min(def.max_age_ms) / 4).max(250));
        let heartbeat = rt.health.heartbeat(&def.id);
        kafka::run(
            consumer,
            revocations,
            &mut pipeline,
            idle_check,
            stop,
            &heartbeat,
        )
        .await
    }
    .await;
    if result.is_err() {
        warn!(consumer = %def.id, "consume loop ended with an error");
    }
    result
}

/// Unregisters a consumer's metrics when dropped, including when its task is
/// aborted.
struct Registered(Arc<Metrics>);

impl Drop for Registered {
    fn drop(&mut self) {
        self.0.unregister();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_are_kept_per_consumer() {
        let s = Statuses::default();
        s.set(
            "a",
            LocalStatus {
                state: "running",
                restarts: 0,
                last_error: None,
            },
        );
        assert_eq!(s.get("a").unwrap().state, "running");
        s.remove("a");
        assert!(s.get("a").is_none());
    }
}
