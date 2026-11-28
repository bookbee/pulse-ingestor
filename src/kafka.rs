//! The Kafka adapter: consumer construction, rebalance handling, the consume
//! loop, and committing.
//!
//! Everything Kafka-specific lives here so [`crate::pipeline`] can be tested
//! without a broker. The rules this module has to respect are stated there;
//! this is where they meet a real consumer.
//!
//! # Auto-commit is off, and that is load-bearing
//!
//! `enable.auto.commit=true` would commit on a timer, in the background,
//! entirely unaware of whether the batch reached GCS. That is precisely the
//! failure the service is designed to avoid, so the setting is forced here
//! rather than left to configuration — a `.env` typo should not be able to turn
//! the correctness property off.
//!
//! # The rebalance callback runs on librdkafka's thread
//!
//! It cannot touch the pipeline directly, so revocations are sent down a
//! channel and drained by the loop between polls. A revocation is sent before
//! the partitions are unassigned, so the buffer is dropped before the partition
//! moves.
//!
//! # No silent offset reset
//!
//! `auto.offset.reset` is `error`, never `earliest` or `latest`. A committed
//! offset outside the log means records were deleted (retention ran past them)
//! or the topic was recreated before this service staged them. Resetting
//! silently would skip that gap and carry on as if nothing were missing.
//!
//! So the callback decides every new partition's start offset **itself**,
//! before handing the assignment to librdkafka (see [`start_position`]):
//!
//! - **no committed offset**: the group's first start on it. Assign it at the
//!   earliest offset.
//! - **committed offset inside the log**: assign it at that offset.
//! - **committed offset outside the log**: `DATA_GAP`. Assign it, pause it at
//!   once, and report it. Resolving it is an operator decision, made by
//!   resetting the group's offset for that partition.
//!
//! It has to happen inside the callback. Once librdkafka has raised the
//! `auto.offset.reset=error` for a partition it refuses to seek it
//! ("Erroneous state"), so a start offset applied after assignment never takes.

use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use async_trait::async_trait;
use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, RebalanceProtocol, StreamConsumer,
};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{Headers as _, Message};
use rdkafka::statistics::Statistics;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::RDKafkaRespErr;
use tracing::{debug, error, info, warn};

use crate::envelope::{Header, ParsedRecord, RecordMeta, SchemaMode};
use crate::kafka_security::KafkaSecurity;
use crate::observe::{Heartbeat, Metrics, PartitionStats};
use crate::pipeline::{Committer, Pipeline};
use crate::sink::Sink;

/// Where the brokers are and how to talk to them. Shared by every client this
/// service creates: the consumers, the definition store, the status lookups.
#[derive(Debug, Clone)]
pub struct KafkaConnection {
    /// Comma-separated broker list.
    pub bootstrap_servers: String,
    /// TLS and SASL. Plaintext unless configured.
    pub security: KafkaSecurity,
}

impl KafkaConnection {
    /// A client configuration with the brokers and security set.
    #[must_use]
    pub fn client_config(&self) -> ClientConfig {
        let mut client = ClientConfig::new();
        self.security.apply(&mut client);
        client.set("bootstrap.servers", &self.bootstrap_servers);
        client
    }
}

/// A partition, as `(topic, partition)`.
pub type TopicPartition = (String, i32);

/// Partitions we are about to lose, as seen by librdkafka's rebalance callback.
pub type Revocation = Vec<TopicPartition>;

/// Places new partitions and forwards revocations out of librdkafka's
/// callback thread.
pub struct RebalanceNotifier {
    tx: Sender<Revocation>,
    metrics: Arc<Metrics>,
}

fn partitions_of(tpl: &TopicPartitionList) -> Revocation {
    tpl.elements()
        .iter()
        .map(|e| (e.topic().to_owned(), e.partition()))
        .collect()
}

impl ClientContext for RebalanceNotifier {
    /// librdkafka's periodic statistics, every [`STATISTICS_INTERVAL_MS`]:
    /// the source of the per-partition lag and fetch-state gauges.
    fn stats(&self, statistics: Statistics) {
        for (topic, t) in &statistics.topics {
            for p in t.partitions.values() {
                // -1 is librdkafka's internal "unassigned" partition.
                if p.partition < 0 {
                    continue;
                }
                self.metrics.observe_partition(
                    topic,
                    &PartitionStats {
                        partition: p.partition,
                        assigned: p.desired,
                        fetch_state: p.fetch_state.clone(),
                        low: p.lo_offset,
                        high: p.hi_offset,
                        committed: p.committed_offset,
                        consumed: p.app_offset,
                    },
                );
            }
        }
    }
}

/// How often librdkafka reports statistics.
const STATISTICS_INTERVAL_MS: &str = "15000";

impl ConsumerContext for RebalanceNotifier {
    /// Replaces rdkafka's default strategy, which assigns whatever offsets the
    /// list already holds. Uses only the safe assign and unassign calls.
    fn rebalance(
        &self,
        consumer: &BaseConsumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        let cooperative = matches!(
            consumer.rebalance_protocol(),
            RebalanceProtocol::Cooperative
        );
        match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let gaps = place(consumer, tpl);
                self.metrics
                    .data_gaps
                    .inc_by(u64::try_from(gaps.count()).unwrap_or(0));
                let assigned = if cooperative {
                    consumer.incremental_assign(tpl)
                } else {
                    consumer.assign(tpl)
                };
                if let Err(e) = assigned {
                    error!(error = %e, "assigning partitions failed");
                    return;
                }
                info!(count = tpl.count(), "partitions assigned");
                if gaps.count() > 0
                    && let Err(e) = consumer.pause(&gaps)
                {
                    error!(error = %e, "pausing gapped partitions failed");
                }
            }
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                self.revoked(tpl);
                let unassigned = if cooperative {
                    consumer.incremental_unassign(tpl)
                } else {
                    consumer.unassign()
                };
                if let Err(e) = unassigned {
                    error!(error = %e, "unassigning revoked partitions failed");
                }
            }
            other => {
                // What rdkafka's default does on a rebalance error: give
                // everything up. Our buffers for it go too, as on a revocation,
                // so nothing is uploaded for a partition we may no longer own.
                error!(error = ?other, "rebalance error; dropping the whole assignment");
                if let Ok(current) = consumer.assignment() {
                    self.revoked(&current);
                }
                let _ = if cooperative {
                    consumer
                        .assignment()
                        .and_then(|current| consumer.incremental_unassign(&current))
                } else {
                    consumer.unassign()
                };
            }
        }
    }
}

impl RebalanceNotifier {
    /// Tell the loop which partitions are going. Separate from the trait
    /// method so tests can drive it without a live consumer. A failed send
    /// means the loop is already gone, and its buffers with it.
    fn revoked(&self, tpl: &TopicPartitionList) {
        let list = partitions_of(tpl);
        info!(count = list.len(), "partitions being revoked");
        let _ = self.tx.send(list);
    }
}

/// How long one broker lookup may take while placing new partitions.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
/// Attempts at fetching committed offsets before giving up on placement.
const LOOKUP_ATTEMPTS: u32 = 3;

/// Write each new partition's start offset into `tpl`, following
/// [`start_position`]. Returns the gapped partitions, to be paused once
/// assigned.
///
/// If the broker lookups fail, the affected partitions keep the offset they
/// came with (the committed one, if any). A partition with no usable committed
/// offset is then not consumed (that is what `auto.offset.reset=error` does)
/// until the next rebalance places it again. Nothing is skipped either way.
fn place(
    consumer: &BaseConsumer<RebalanceNotifier>,
    tpl: &mut TopicPartitionList,
) -> TopicPartitionList {
    let mut gaps = TopicPartitionList::new();

    let mut committed = None;
    for attempt in 1..=LOOKUP_ATTEMPTS {
        match consumer.committed_offsets(tpl.clone(), LOOKUP_TIMEOUT) {
            Ok(c) => {
                committed = Some(c);
                break;
            }
            Err(e) => warn!(attempt, error = %e, "fetching committed offsets failed"),
        }
    }
    let Some(committed) = committed else {
        error!(
            "could not fetch committed offsets; partitions without a usable one will not be \
             consumed until the next rebalance"
        );
        return gaps;
    };

    for e in committed.elements() {
        let (topic, partition) = (e.topic(), e.partition());
        let (low, high) = match consumer.fetch_watermarks(topic, partition, LOOKUP_TIMEOUT) {
            Ok(w) => w,
            Err(err) => {
                error!(topic, partition, error = %err, "fetching watermarks failed; not placing");
                continue;
            }
        };
        let committed = match e.offset() {
            Offset::Offset(o) => Some(o),
            _ => None,
        };

        let start = match start_position(committed, low, high) {
            StartPosition::Committed => committed.map_or(Offset::Stored, Offset::Offset),
            StartPosition::Earliest => {
                info!(
                    topic,
                    partition, low, "no committed offset; starting at the earliest"
                );
                Offset::Beginning
            }
            StartPosition::Gap {
                committed,
                low,
                high,
            } => {
                gaps.add_partition(topic, partition);
                error!(
                    code = "DATA_GAP",
                    topic,
                    partition,
                    committed,
                    low,
                    high,
                    "committed offset is outside the log, so records between it and the log were \
                     never staged. Partition paused. To accept the loss, reset this group's \
                     offset for the partition to the earliest and restart"
                );
                Offset::Offset(committed)
            }
        };
        if let Err(err) = tpl.set_partition_offset(topic, partition, start) {
            error!(topic, partition, error = %err, "setting start offset failed");
        }
    }
    gaps
}

/// Where a newly assigned partition starts. See "No silent offset reset" in
/// the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartPosition {
    /// Resume from the group's committed offset.
    Committed,
    /// The group has never committed here: start at the earliest offset.
    Earliest,
    /// The committed offset is outside the log `[low, high]`.
    Gap { committed: i64, low: i64, high: i64 },
}

/// Decide where a partition starts, from its committed offset (if any) and
/// its low and high watermarks.
///
/// `committed == high` is not a gap: it means everything was consumed and the
/// next record has not been written yet.
#[must_use]
pub const fn start_position(committed: Option<i64>, low: i64, high: i64) -> StartPosition {
    match committed {
        None => StartPosition::Earliest,
        Some(c) if c < low || c > high => StartPosition::Gap {
            committed: c,
            low,
            high,
        },
        Some(_) => StartPosition::Committed,
    }
}

pub type PulseConsumer = StreamConsumer<RebalanceNotifier>;

/// Build a consumer in `group`, subscribed to `topics`.
///
/// Returns the consumer and the channel on which revocations arrive. A
/// runtime consumer has one topic and its own group,
/// `pulse-ingestor-<id>` (see [`crate::consumers`]).
///
/// # Errors
///
/// Fails if the client cannot be created or the subscription is rejected —
/// which, with auto-topic-creation off upstream, is what a misspelled topic
/// looks like.
pub fn build_consumer(
    kafka: &KafkaConnection,
    group: &str,
    topics: &[&str],
    metrics: Arc<Metrics>,
) -> anyhow::Result<(Arc<PulseConsumer>, Receiver<Revocation>)> {
    let (tx, rx) = std::sync::mpsc::channel();

    let consumer: PulseConsumer = kafka
        .client_config()
        .set("group.id", group)
        // Non-negotiable: see the module docs.
        .set("enable.auto.commit", "false")
        // We commit explicit offsets ourselves, so offset storage is ours too.
        .set("enable.auto.offset.store", "false")
        // Never reset silently: see "No silent offset reset" above.
        .set("auto.offset.reset", "error")
        // Long enough that a slow GCS upload does not look like a dead
        // consumer and trigger a rebalance mid-batch.
        .set("max.poll.interval.ms", "600000")
        .set("session.timeout.ms", "45000")
        // A partition added to a topic is only noticed on this refresh
        // (librdkafka's default is 5 minutes), and nothing of it is uploaded
        // until then. A minute keeps that inside a typical max-age; the cost
        // is one metadata request per minute per consumer.
        .set("topic.metadata.refresh.interval.ms", "60000")
        .set_log_level(RDKafkaLogLevel::Warning)
        .set("statistics.interval.ms", STATISTICS_INTERVAL_MS)
        .create_with_context(RebalanceNotifier { tx, metrics })
        .context("creating Kafka consumer")?;

    consumer
        .subscribe(topics)
        .with_context(|| format!("subscribing to {topics:?}"))?;

    Ok((Arc::new(consumer), rx))
}

/// Commits offsets through the consumer that owns the partition.
pub struct KafkaCommitter {
    consumer: Arc<PulseConsumer>,
}

impl KafkaCommitter {
    #[must_use]
    pub const fn new(consumer: Arc<PulseConsumer>) -> Self {
        Self { consumer }
    }
}

#[async_trait]
impl Committer for KafkaCommitter {
    async fn commit(&self, topic: &str, partition: i32, offset: u64) -> anyhow::Result<()> {
        let consumer = Arc::clone(&self.consumer);
        let topic = topic.to_owned();
        let offset = i64::try_from(offset).context("offset exceeds i64")?;

        // A synchronous commit blocks; commits happen once per completed range
        // (10k records by default), so the cost is negligible and the
        // confirmation is worth more than the microseconds.
        tokio::task::spawn_blocking(move || {
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset(&topic, partition, Offset::Offset(offset))?;
            consumer.commit(&tpl, CommitMode::Sync)
        })
        .await
        .context("commit task panicked")?
        .context("committing offsets")?;

        Ok(())
    }
}

/// Convert a broker message into a record, decoded per `mode`.
fn to_record(msg: &rdkafka::message::BorrowedMessage<'_>, mode: SchemaMode) -> ParsedRecord {
    let headers = msg
        .headers()
        .map(|hs| {
            hs.iter()
                .map(|h| Header {
                    name: h.key.to_owned(),
                    value: h.value.map(<[u8]>::to_vec),
                })
                .collect()
        })
        .unwrap_or_default();
    let meta = RecordMeta {
        topic: msg.topic().to_owned(),
        partition: msg.partition(),
        // Kafka offsets are non-negative; a negative one would be a broker bug.
        offset: u64::try_from(msg.offset()).unwrap_or(0),
        timestamp_ms: msg.timestamp().to_millis(),
        key: msg.key().map(<[u8]>::to_vec),
        headers,
        value_bytes: msg.payload().map_or(0, <[u8]>::len),
    };
    ParsedRecord::decode(mode, meta, msg.payload())
}

/// Run until shutdown, feeding records into `pipeline`.
///
/// # Errors
///
/// Returns on the first unrecoverable pipeline error (a failed upload that is
/// not retryable, or a failed commit). Broker-level errors are logged and
/// polling continues — a transient metadata failure should not kill the
/// process.
pub async fn run<S: Sink, C: Committer>(
    consumer: Arc<PulseConsumer>,
    revocations: Receiver<Revocation>,
    pipeline: &mut Pipeline<S, C>,
    idle_check: Duration,
    shutdown: tokio::sync::watch::Receiver<bool>,
    heartbeat: &Heartbeat,
) -> anyhow::Result<()> {
    let started = Instant::now();
    let now_ms = |t: Instant| -> u64 {
        u64::try_from(t.duration_since(started).as_millis()).unwrap_or(u64::MAX)
    };

    let mut ticker = tokio::time::interval(idle_check);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut shutdown = shutdown;

    info!("consume loop started");
    loop {
        // The ticker below guarantees an iteration at least every
        // `idle_check`, so a heartbeat older than that means the loop is held
        // up (normally by an upload). See `observe::LIVENESS_STALE_AFTER`.
        heartbeat.beat();
        // Drop buffers for partitions we no longer own before doing anything
        // else with them.
        drain_revocations(&revocations, pipeline);

        tokio::select! {
            biased;

            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!("shutdown signalled");
                    break;
                }
            }

            _ = ticker.tick() => {
                pipeline.tick(now_ms(Instant::now())).await?;
            }

            msg = consumer.recv() => {
                match msg {
                    Ok(m) => {
                        let record = to_record(&m, pipeline.schema());
                        debug!(
                            topic = %record.meta.topic,
                            partition = record.meta.partition,
                            offset = record.meta.offset,
                            "consumed"
                        );
                        pipeline.offer(record, now_ms(Instant::now())).await?;
                    }
                    Err(e) if e.rdkafka_error_code() == Some(RDKafkaErrorCode::AutoOffsetReset) => {
                        pipeline.metrics().data_gaps.inc();
                        // Expected once right after a DATA_GAP is reported at
                        // assignment, before the pause lands. Otherwise a
                        // fetch position fell outside the log (retention
                        // outran consumption) and that partition is no longer
                        // consumed. librdkafka does not say which partition;
                        // consumer lag shows it.
                        error!(
                            error = %e,
                            "a partition's position is outside the log and it is not being \
                             consumed (DATA_GAP)"
                        );
                    }
                    Err(e) => {
                        // Metadata refreshes, leader elections and transient
                        // broker unavailability all land here. Backing off and
                        // continuing is right; exiting would turn a blip into
                        // an outage.
                        warn!(error = %e, "consumer error; continuing");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
        }
    }

    // Partial batches are free progress on the way out: the object is
    // overwritten when the range later completes, and nothing is committed.
    info!("flushing buffered batches before exit");
    pipeline.flush_all(now_ms(Instant::now())).await?;

    let s = pipeline.stats();
    info!(
        records = s.records,
        malformed = s.malformed,
        uploads = s.uploads,
        partial_uploads = s.partial_uploads,
        commits = s.commits,
        revocations = s.revocations,
        "consume loop stopped"
    );
    Ok(())
}

fn drain_revocations<S: Sink, C: Committer>(
    rx: &Receiver<Revocation>,
    pipeline: &mut Pipeline<S, C>,
) {
    while let Ok(list) = rx.try_recv() {
        pipeline.revoke(&list);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kafka() -> KafkaConnection {
        KafkaConnection {
            bootstrap_servers: "localhost:19092".to_owned(),
            security: KafkaSecurity::default(),
        }
    }

    // rdkafka's StreamConsumer registers with the Tokio reactor on creation,
    // so this needs a runtime even though it never talks to a broker.
    #[tokio::test]
    async fn a_consumer_can_be_built_and_subscribes_to_its_topics() {
        // Construction and subscription are local operations — librdkafka
        // connects lazily — so this runs without a broker.
        let (consumer, _rx) = build_consumer(
            &kafka(),
            "test-group",
            &["ingestion-events", "ingestion-signals", "ingestion-logs"],
            Arc::new(Metrics::new().unwrap()),
        )
        .expect("should build");
        let subscription = consumer.subscription().expect("should have a subscription");
        let mut topics: Vec<String> = subscription
            .elements()
            .iter()
            .map(|e| e.topic().to_owned())
            .collect();
        topics.sort();
        assert_eq!(
            topics,
            vec!["ingestion-events", "ingestion-logs", "ingestion-signals"]
        );
    }

    #[test]
    fn revocations_reach_the_pipeline_through_the_channel() {
        // The callback thread cannot touch the pipeline, so this hop is the
        // only way a revocation gets there. Worth pinning.
        let (tx, rx) = std::sync::mpsc::channel();
        let notifier = RebalanceNotifier {
            tx,
            metrics: Arc::new(Metrics::new().unwrap()),
        };

        let mut tpl = TopicPartitionList::new();
        tpl.add_partition("ingestion-events", 2);
        notifier.revoked(&tpl);

        let got = rx.try_recv().expect("revocation should have been sent");
        assert_eq!(got, vec![("ingestion-events".to_owned(), 2)]);
    }

    #[test]
    fn a_partition_never_committed_starts_at_the_earliest() {
        assert_eq!(start_position(None, 0, 100), StartPosition::Earliest);
        assert_eq!(start_position(None, 50, 100), StartPosition::Earliest);
    }

    #[test]
    fn a_committed_offset_inside_the_log_resumes() {
        assert_eq!(start_position(Some(0), 0, 100), StartPosition::Committed);
        assert_eq!(start_position(Some(70), 50, 100), StartPosition::Committed);
        assert_eq!(
            start_position(Some(100), 50, 100),
            StartPosition::Committed,
            "committed == high means caught up, not a gap"
        );
    }

    #[test]
    fn a_committed_offset_below_the_log_start_is_a_gap() {
        // Retention deleted 40..50 before they were staged.
        assert_eq!(
            start_position(Some(40), 50, 100),
            StartPosition::Gap {
                committed: 40,
                low: 50,
                high: 100
            }
        );
    }

    #[test]
    fn a_committed_offset_beyond_the_log_end_is_a_gap() {
        // The topic was deleted and recreated: its offsets restarted at 0.
        assert_eq!(
            start_position(Some(5_000), 0, 10),
            StartPosition::Gap {
                committed: 5_000,
                low: 0,
                high: 10
            }
        );
    }
}
