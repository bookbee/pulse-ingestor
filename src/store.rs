//! Consumer definitions, kept in a compacted Kafka topic (D6).
//!
//! The topic is keyed by consumer id. A record's value is the whole
//! definition as JSON, and a tombstone deletes it. Compaction keeps the latest
//! record per id, so the topic *is* the table and instances hold no state of
//! their own.
//!
//! Every instance reads the topic from the beginning on start
//! ([`ConsumerStore::open`] returns once it has caught up), then follows it,
//! so a change made through any instance reaches all of them.
//!
//! # Last write wins
//!
//! Records are applied in log order, and per-key order is total, so every
//! instance converges on the same table. A write waits until this instance
//! has read it back; the API then compares what it reads with what it wrote,
//! which is how two concurrent writes to one id are detected (see
//! [`crate::api`]). There are no conditional writes in Kafka, so a check made
//! before writing (such as "this id is free") can race another instance; the
//! read-back is what catches it.
//!
//! # Records that are not definitions
//!
//! Only the API writes here, but anything with access to the topic could. A
//! record whose key is not its definition's id, or whose value does not parse
//! or validate, is logged and skipped, and the previous definition (if any)
//! stays in effect.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context as _, bail};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::consumers::ConsumerDef;
use crate::kafka::KafkaConnection;

/// How long a broker lookup or a write may take.
const TIMEOUT: Duration = Duration::from_secs(10);
/// Attempts at reading the definition topic's partitions and ends.
const LOOKUP_ATTEMPTS: u32 = 20;
/// How long [`ConsumerStore::open`] waits to catch up.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Shared {
    defs: RwLock<BTreeMap<String, ConsumerDef>>,
    /// Per partition, one past the last offset applied.
    applied: Mutex<HashMap<i32, i64>>,
    caught_up: AtomicBool,
}

/// The definition table, read from and written to the compacted topic.
pub struct ConsumerStore {
    topic: String,
    producer: FutureProducer,
    shared: Arc<Shared>,
    changes: watch::Receiver<u64>,
    never_written: bool,
    reader: tokio::task::JoinHandle<()>,
}

impl ConsumerStore {
    /// Read `topic` to its end, then keep following it.
    ///
    /// # Errors
    ///
    /// Fails if the topic does not exist (it is created by `pulse-infra`, with
    /// `cleanup.policy=compact`), if the brokers cannot be reached, or if
    /// catching up takes longer than a minute.
    pub async fn open(kafka: &KafkaConnection, topic: &str) -> anyhow::Result<Self> {
        let consumer: StreamConsumer = kafka
            .client_config()
            // Required by librdkafka, but never joined: partitions are
            // assigned directly, and nothing is committed.
            .set("group.id", "pulse-ingestor-definitions")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .create()
            .context("creating the definition reader")?;
        let consumer = Arc::new(consumer);

        // The end of each partition as of now: caught up once all are read.
        // Retried briefly: a topic that was just created, or a partition
        // changing leader, answers with an error for a moment.
        let mut attempt = 0;
        let ends = loop {
            attempt += 1;
            match lookup_ends(Arc::clone(&consumer), topic.to_owned()).await {
                Ok(ends) => break ends,
                Err(e) if attempt < LOOKUP_ATTEMPTS => {
                    warn!(attempt, error = %format!("{e:#}"), "definition topic lookup failed; retrying");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(e),
            }
        };

        let mut tpl = TopicPartitionList::new();
        for p in ends.keys() {
            tpl.add_partition_offset(topic, *p, Offset::Beginning)
                .context("building the definition assignment")?;
        }
        consumer
            .assign(&tpl)
            .context("assigning the definition topic")?;

        let producer: FutureProducer = kafka
            .client_config()
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .create()
            .context("creating the definition writer")?;

        let shared = Arc::new(Shared::default());
        let (tx, changes) = watch::channel(0_u64);
        let never_written = ends.values().all(|high| *high == 0);
        let reader = tokio::spawn(follow(Arc::clone(&consumer), ends, Arc::clone(&shared), tx));

        let store = Self {
            topic: topic.to_owned(),
            producer,
            shared,
            changes,
            never_written,
            reader,
        };
        store.wait_caught_up().await?;
        info!(
            topic,
            consumers = store.list().len(),
            "consumer definitions loaded"
        );
        Ok(store)
    }

    async fn wait_caught_up(&self) -> anyhow::Result<()> {
        let mut changes = self.changes.clone();
        let wait = async {
            while !self.shared.caught_up.load(Ordering::Acquire) {
                if changes.changed().await.is_err() {
                    bail!("the definition reader stopped");
                }
            }
            Ok(())
        };
        tokio::time::timeout(CATCH_UP_TIMEOUT, wait)
            .await
            .context("timed out reading consumer definitions")?
    }

    /// True when the topic had never been written when this instance
    /// started: the signal to write the seed definitions.
    #[must_use]
    pub const fn never_written(&self) -> bool {
        self.never_written
    }

    /// Every definition, by id.
    #[must_use]
    pub fn list(&self) -> Vec<ConsumerDef> {
        self.shared
            .defs
            .read()
            .map(|d| d.values().cloned().collect())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn get(&self, id: &str) -> Option<ConsumerDef> {
        self.shared.defs.read().ok()?.get(id).cloned()
    }

    /// Changes: the value bumps every time a record is applied.
    #[must_use]
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.changes.clone()
    }

    /// Write a definition and wait until this instance has applied it.
    ///
    /// # Errors
    ///
    /// Fails if the write is not acknowledged, or not read back in time.
    pub async fn put(&self, def: &ConsumerDef) -> anyhow::Result<()> {
        let value = serde_json::to_vec(def).context("encoding the definition")?;
        self.write(&def.id, Some(&value)).await
    }

    /// Delete a definition (a tombstone) and wait until it is applied.
    ///
    /// # Errors
    ///
    /// As [`ConsumerStore::put`].
    pub async fn delete(&self, id: &str) -> anyhow::Result<()> {
        self.write(id, None).await
    }

    async fn write(&self, id: &str, value: Option<&[u8]>) -> anyhow::Result<()> {
        let mut record = FutureRecord::<str, [u8]>::to(&self.topic).key(id);
        if let Some(v) = value {
            record = record.payload(v);
        }
        let delivery = self
            .producer
            .send(record, TIMEOUT)
            .await
            .map_err(|(e, _)| e)
            .context("writing the consumer definition")?;

        let mut changes = self.changes.clone();
        let applied = async {
            loop {
                let done = self
                    .shared
                    .applied
                    .lock()
                    .map(|a| a.get(&delivery.partition).copied().unwrap_or(0) > delivery.offset)
                    .unwrap_or(false);
                if done {
                    return Ok(());
                }
                if changes.changed().await.is_err() {
                    bail!("the definition reader stopped");
                }
            }
        };
        tokio::time::timeout(TIMEOUT, applied)
            .await
            .context("the definition was written but not read back in time")?
    }
}

impl Drop for ConsumerStore {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// Each partition of `topic` and its high watermark.
async fn lookup_ends(
    consumer: Arc<StreamConsumer>,
    topic: String,
) -> anyhow::Result<HashMap<i32, i64>> {
    tokio::task::spawn_blocking(move || {
        let md = consumer
            .fetch_metadata(Some(&topic), TIMEOUT)
            .context("fetching definition topic metadata")?;
        let Some(t) = md.topics().iter().find(|t| t.name() == topic) else {
            bail!("definition topic {topic:?} not in metadata");
        };
        if t.error().is_some() || t.partitions().is_empty() {
            bail!(
                "definition topic {topic:?} does not exist. It is created by pulse-infra \
                 with cleanup.policy=compact from its dependency registry: run `make infra-up`"
            );
        }
        let mut ends = HashMap::new();
        for p in t.partitions() {
            let (_, high) = consumer
                .fetch_watermarks(&topic, p.id(), TIMEOUT)
                .context("fetching definition topic watermarks")?;
            ends.insert(p.id(), high);
        }
        Ok(ends)
    })
    .await
    .context("definition lookup task failed")?
}

/// Apply every record, forever. Marks the store caught up once each partition
/// has been read to the end it had at startup.
async fn follow(
    consumer: Arc<StreamConsumer>,
    ends: HashMap<i32, i64>,
    shared: Arc<Shared>,
    tx: watch::Sender<u64>,
) {
    let mut version = 0_u64;
    let caught_up = |shared: &Shared| {
        let Ok(applied) = shared.applied.lock() else {
            return false;
        };
        ends.iter().all(|(p, end)| {
            *end == 0
                || applied.get(p).copied().unwrap_or(0) >= *end
                || position_at_end(&consumer, *p, *end)
        })
    };
    if caught_up(&shared) {
        shared.caught_up.store(true, Ordering::Release);
        version += 1;
        let _ = tx.send(version);
    }

    let mut check = tokio::time::interval(Duration::from_millis(500));
    loop {
        let changed = tokio::select! {
            msg = consumer.recv() => match msg {
                Ok(m) => {
                    apply(&shared, m.key(), m.payload(), m.partition(), m.offset());
                    if let Ok(mut a) = shared.applied.lock() {
                        a.insert(m.partition(), m.offset() + 1);
                    }
                    true
                }
                Err(e) => {
                    warn!(error = %e, "definition reader error; continuing");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    false
                }
            },
            // Compaction can leave the last offsets of a partition empty, so
            // catching up is also checked against the read position.
            _ = check.tick() => false,
        };
        let now_caught_up = !shared.caught_up.load(Ordering::Acquire) && caught_up(&shared);
        if now_caught_up {
            shared.caught_up.store(true, Ordering::Release);
        }
        if changed || now_caught_up {
            version += 1;
            let _ = tx.send(version);
        }
    }
}

fn position_at_end(consumer: &StreamConsumer, partition: i32, end: i64) -> bool {
    consumer.position().is_ok_and(|tpl| {
        tpl.elements()
            .iter()
            .find(|e| e.partition() == partition)
            .is_some_and(|e| matches!(e.offset(), Offset::Offset(o) if o >= end))
    })
}

/// Apply one record to the table. See "Records that are not definitions".
fn apply(shared: &Shared, key: Option<&[u8]>, value: Option<&[u8]>, partition: i32, offset: i64) {
    let Some(id) = key.and_then(|k| std::str::from_utf8(k).ok()) else {
        error!(
            partition,
            offset, "definition record without a UTF-8 key; skipped"
        );
        return;
    };
    let Ok(mut defs) = shared.defs.write() else {
        return;
    };
    let Some(value) = value else {
        if defs.remove(id).is_some() {
            info!(consumer = id, "consumer definition deleted");
        }
        return;
    };
    match serde_json::from_slice::<ConsumerDef>(value) {
        Ok(def) if def.id != id => {
            error!(partition, offset, key = id, def_id = %def.id, "definition key does not match its id; skipped");
        }
        Ok(def) => {
            let problems = def.problems();
            if problems.is_empty() {
                info!(consumer = id, state = ?def.state, "consumer definition applied");
                defs.insert(id.to_owned(), def);
            } else {
                error!(
                    partition,
                    offset,
                    consumer = id,
                    ?problems,
                    "invalid definition; skipped"
                );
            }
        }
        Err(e) => {
            error!(partition, offset, consumer = id, error = %e, "unreadable definition; skipped")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumers::{Defaults, seeds};
    use std::num::NonZeroU64;

    fn def(id: &str) -> ConsumerDef {
        let d = Defaults {
            bucket: "pulse-staging-local".to_owned(),
            range_size: NonZeroU64::new(10).unwrap(),
            max_file_bytes: crate::pipeline::DEFAULT_MAX_FILE_BYTES,
            max_age_ms: 60_000,
            idle_ms: 5_000,
        };
        let mut s = seeds(&[id], &d);
        s.remove(0)
    }

    fn json(d: &ConsumerDef) -> Vec<u8> {
        serde_json::to_vec(d).unwrap()
    }

    #[test]
    fn records_apply_in_order_and_a_tombstone_deletes() {
        let shared = Shared::default();
        let a = def("a");
        apply(&shared, Some(b"a"), Some(&json(&a)), 0, 0);
        let mut a2 = a.clone();
        a2.idle_ms = 9_000;
        apply(&shared, Some(b"a"), Some(&json(&a2)), 0, 1);
        assert_eq!(
            shared.defs.read().unwrap()["a"].idle_ms,
            9_000,
            "last write wins"
        );
        apply(&shared, Some(b"a"), None, 0, 2);
        assert!(shared.defs.read().unwrap().is_empty());
    }

    #[test]
    fn bad_records_are_skipped_and_the_previous_definition_stays() {
        let shared = Shared::default();
        let a = def("a");
        apply(&shared, Some(b"a"), Some(&json(&a)), 0, 0);
        apply(&shared, Some(b"a"), Some(b"{not json"), 0, 1);
        apply(&shared, Some(b"a"), Some(&json(&def("b"))), 0, 2);
        let mut invalid = a.clone();
        invalid.idle_ms = 1;
        apply(&shared, Some(b"a"), Some(&json(&invalid)), 0, 3);
        apply(&shared, None, Some(&json(&a)), 0, 4);
        assert_eq!(shared.defs.read().unwrap()["a"], a);
        assert_eq!(shared.defs.read().unwrap().len(), 1);
    }
}
