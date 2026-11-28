//! Accumulate → upload → commit, and the rules that keep that order safe.
//!
//! This module is where the service's one correctness property is actually
//! enforced. It is deliberately free of Kafka and HTTP types: it drives a
//! [`Sink`] and a [`Committer`], both of which are fakes in tests, so every
//! rule below is verified without a broker or a bucket.
//!
//! # Rule 1 — commit after upload, never before
//!
//! An offset committed ahead of a durable write is silent data loss at the next
//! rebalance. [`Pipeline`] only ever calls [`Committer::commit`] after
//! [`Sink::put`] has returned `Ok`.
//!
//! # Rule 2 — a partial batch uploads but does not commit
//!
//! This is the subtle one, and getting it wrong loses data in a way no test of
//! the happy path would notice.
//!
//! A low-traffic partition flushes on an idle timer, or on a max-age timer
//! when a steady trickle never goes idle, holding (say) offsets
//! `0..=12` of the range `[0, 9999]`. It writes them to `0-0-9999.parquet` —
//! the *full range's* name, so completing the range later overwrites in place.
//!
//! The trap: `BatchRange::commit_offset()` for that range is `10000`. Committing
//! it after a partial flush would acknowledge 9 987 offsets that were never
//! read. So a partial flush commits **nothing**.
//!
//! The second trap: if a partial flush also *cleared* the buffer, the next
//! upload would contain only `13..=9999` and would overwrite the object that
//! held `0..=12` — destroying them. So a partial flush **keeps** its records,
//! and each subsequent upload of that range is a strict superset of the last.
//!
//! The cost is bounded and deliberate: an idle partition holds at most one
//! range in memory and re-uploads it as it grows, and a restart re-reads from
//! the range start. The alternative — committing early — trades a bounded
//! memory cost for unbounded data loss.
//!
//! # Large ranges are split into parts, deterministically
//!
//! A range whose records exceed `max_file_bytes` (by
//! [`ParsedRecord::stored_bytes`], an estimate taken from the consumed bytes)
//! is written as several objects: part 0 under the range's own name, then
//! `.part1`, `.part2`, and so on ([`ObjectName::for_part`]). Parts are cut
//! greedily in offset order, so adding records to a range only ever changes
//! its **last** part: every earlier part is sealed, identical on every
//! re-read, and uploaded once. Rules 1 and 2 apply to the range as a whole: a
//! complete range commits only after all of its parts are written.
//!
//! The limit bounds file size, not memory: a range is still held whole until
//! it commits, so `range_size` remains the memory bound.
//!
//! # Rule 3 — a revoked partition is dropped, not flushed
//!
//! On revocation the buffered records are uncommitted by construction, so the
//! next owner re-reads them from the last committed offset. Dropping is
//! therefore safe and simple. Flushing on the way out would also be *correct*
//! — same range, same name, same bytes — but it races the new owner for the
//! same object while holding a partition we no longer own, for no gain.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use tracing::{debug, error, info, warn};

use crate::batching::{BatchRange, Folder, Granularity, ObjectName};
use crate::envelope::{ParsedRecord, SchemaMode};
use crate::observe::Metrics;
use crate::sink::{PutOutcome, Sink, Upload, UploadError};

/// Commits consumed offsets back to the broker.
#[async_trait]
pub trait Committer: Send + Sync {
    /// Record that everything before `offset` is durably stored.
    ///
    /// `offset` is the *next offset to read*, Kafka's convention.
    async fn commit(&self, topic: &str, partition: i32, offset: u64) -> anyhow::Result<()>;
}

/// How hard to try a failed upload before giving up.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            base_delay: Duration::from_millis(250),
        }
    }
}

impl RetryPolicy {
    /// No waiting, one attempt — for tests.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            max_attempts: 1,
            base_delay: Duration::ZERO,
        }
    }
}

/// How records are cut into ranges, named, and how long a partial range may wait
/// before it is uploaded.
///
/// `range_size`, `granularity`, `schema`, `max_file_bytes` and `prefix` decide
/// object names and contents, so they are fixed for the life of a consumer.
#[derive(Debug, Clone)]
pub struct BatchPolicy {
    /// Fixed offset-range width. See [`crate::batching`].
    pub range_size: NonZeroU64,
    /// Upload a partial range once no record has arrived for this long.
    pub idle: Duration,
    /// Upload a partial range once its oldest not-yet-uploaded record has
    /// waited this long, even while records keep arriving. Without it a steady
    /// trickle never goes idle and never fills a range, so nothing reaches
    /// staging for hours.
    pub max_age: Duration,
    /// Time-folder layout. Fixed for the life of a consumer group.
    pub granularity: Granularity,
    /// How values are decoded and which file layout they get. Fixed for the
    /// life of a consumer group, like `granularity`: an overwrite in place
    /// must never change an object's schema.
    pub schema: SchemaMode,
    /// Split a range into parts above this many (estimated) bytes.
    pub max_file_bytes: NonZeroU64,
    /// Object-name prefix. `None` names objects after their topic, which is
    /// also what a consumer's default prefix is.
    pub prefix: Option<String>,
}

/// Default part size: 128 MiB of row data before compression.
pub const DEFAULT_MAX_FILE_BYTES: NonZeroU64 = match NonZeroU64::new(128 * 1024 * 1024) {
    Some(n) => n,
    None => NonZeroU64::MAX,
};

/// What a flush did, from the caller's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushOutcome {
    /// Range complete: uploaded, then committed this offset.
    Committed(u64),
    /// Partial range: uploaded, nothing committed, records retained.
    UploadedWithoutCommit,
    /// Not uploaded: the object already holds a higher offset, written by a
    /// newer owner of the partition. Nothing committed, records retained.
    Superseded,
    /// Nothing to do.
    Nothing,
}

/// Counters worth looking at in a log line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub records: u64,
    pub malformed: u64,
    pub uploads: u64,
    pub commits: u64,
    pub partial_uploads: u64,
    pub superseded: u64,
    pub revocations: u64,
}

/// Per-partition accumulation state. Pure: no I/O, no clock of its own.
#[derive(Debug)]
struct PartitionBatcher {
    range: BatchRange,
    records: Vec<ParsedRecord>,
    /// Records added since the last successful upload of this range.
    dirty: bool,
    last_append_ms: u64,
    /// When the oldest not-yet-uploaded record arrived. Meaningful only while
    /// `dirty`.
    dirty_since_ms: u64,
    /// Leading parts that are sealed and already written. They cannot change,
    /// so they are not uploaded again.
    sealed_parts: usize,
}

impl PartitionBatcher {
    fn new(range: BatchRange, now_ms: u64) -> Self {
        Self {
            range,
            records: Vec::new(),
            dirty: false,
            last_append_ms: now_ms,
            dirty_since_ms: now_ms,
            sealed_parts: 0,
        }
    }

    fn push(&mut self, record: ParsedRecord, now_ms: u64) {
        self.records.push(record);
        if !self.dirty {
            self.dirty_since_ms = now_ms;
        }
        self.dirty = true;
        self.last_append_ms = now_ms;
    }

    fn is_complete(&self) -> bool {
        self.records
            .last()
            .is_some_and(|r| self.range.is_complete(r.meta.offset))
    }

    /// Whether a partial upload is due: quiet for `idle_ms`, or holding a
    /// not-yet-uploaded record for `max_age_ms`.
    fn is_due(&self, now_ms: u64, idle_ms: u64, max_age_ms: u64) -> bool {
        self.dirty
            && (now_ms.saturating_sub(self.last_append_ms) >= idle_ms
                || now_ms.saturating_sub(self.dirty_since_ms) >= max_age_ms)
    }
}

/// Drives records into batches, uploads them, and commits — in that order.
pub struct Pipeline<S: Sink, C: Committer> {
    sink: S,
    committer: C,
    range_size: NonZeroU64,
    idle_ms: u64,
    max_age_ms: u64,
    granularity: Granularity,
    schema: SchemaMode,
    max_file_bytes: u64,
    prefix: Option<String>,
    retry: RetryPolicy,
    batchers: HashMap<(String, i32), PartitionBatcher>,
    stats: Stats,
    metrics: Arc<Metrics>,
}

impl<S: Sink, C: Committer> Pipeline<S, C> {
    pub fn new(
        sink: S,
        committer: C,
        batch: BatchPolicy,
        retry: RetryPolicy,
        metrics: Arc<Metrics>,
    ) -> Self {
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        Self {
            sink,
            committer,
            range_size: batch.range_size,
            idle_ms: ms(batch.idle),
            max_age_ms: ms(batch.max_age),
            granularity: batch.granularity,
            schema: batch.schema,
            max_file_bytes: batch.max_file_bytes.get(),
            prefix: batch.prefix,
            retry,
            batchers: HashMap::new(),
            stats: Stats::default(),
            metrics,
        }
    }

    /// How this pipeline expects records to be decoded.
    #[must_use]
    pub const fn schema(&self) -> SchemaMode {
        self.schema
    }

    #[must_use]
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Refresh the gauges describing what is held in memory.
    fn publish_buffer_gauges(&self) {
        let records: usize = self.batchers.values().map(|b| b.records.len()).sum();
        self.metrics
            .buffered_records
            .set(i64::try_from(records).unwrap_or(i64::MAX));
        self.metrics
            .buffered_partitions
            .set(i64::try_from(self.batchers.len()).unwrap_or(i64::MAX));
    }

    #[must_use]
    pub const fn stats(&self) -> Stats {
        self.stats
    }

    /// Number of partitions currently holding buffered records.
    #[must_use]
    pub fn active_partitions(&self) -> usize {
        self.batchers.len()
    }

    /// Feed one consumed record in.
    ///
    /// May trigger an upload (and, if the range completed, a commit).
    ///
    /// # Errors
    ///
    /// Propagates a non-retryable upload failure or a commit failure. A
    /// retryable upload failure is retried per [`RetryPolicy`] first.
    pub async fn offer(
        &mut self,
        record: ParsedRecord,
        now_ms: u64,
    ) -> anyhow::Result<FlushOutcome> {
        self.stats.records += 1;
        self.metrics
            .records
            .with_label_values(&[record.meta.topic.as_str()])
            .inc();
        if record.is_malformed() {
            self.stats.malformed += 1;
            self.metrics
                .malformed
                .with_label_values(&[record.meta.topic.as_str()])
                .inc();
            warn!(
                topic = %record.meta.topic,
                partition = record.meta.partition,
                offset = record.meta.offset,
                "record could not be parsed; writing it as a flagged row"
            );
        }

        let key = (record.meta.topic.clone(), record.meta.partition);
        let range = BatchRange::containing(record.meta.offset, self.range_size);

        // A record outside the current range means the range is over — either
        // completed, or skipped past (compaction, transaction markers, a seek).
        // Either way the old batch must go out before the new one starts, or it
        // would be silently replaced and its records lost.
        if let Some(existing) = self.batchers.get(&key)
            && existing.range != range
            && existing.dirty
        {
            debug!(
                topic = %key.0, partition = key.1,
                from = existing.range.start(), to = range.start(),
                "range boundary crossed; flushing the previous range first"
            );
            self.flush_partition(&key, now_ms).await?;
        }

        let batcher = self
            .batchers
            .entry(key.clone())
            .or_insert_with(|| PartitionBatcher::new(range, now_ms));

        // After a boundary flush the entry may still describe the old range.
        if batcher.range != range {
            *batcher = PartitionBatcher::new(range, now_ms);
        }

        batcher.push(record, now_ms);

        let outcome = if batcher.is_complete() {
            self.flush_partition(&key, now_ms).await?
        } else {
            FlushOutcome::Nothing
        };
        self.publish_buffer_gauges();
        Ok(outcome)
    }

    /// Upload any partial range that has gone quiet or waited too long.
    ///
    /// # Errors
    ///
    /// Propagates the first flush failure.
    pub async fn tick(&mut self, now_ms: u64) -> anyhow::Result<Vec<FlushOutcome>> {
        let due: Vec<(String, i32)> = self
            .batchers
            .iter()
            .filter(|(_, b)| b.is_due(now_ms, self.idle_ms, self.max_age_ms))
            .map(|(k, _)| k.clone())
            .collect();

        let mut outcomes = Vec::with_capacity(due.len());
        for key in due {
            outcomes.push(self.flush_partition(&key, now_ms).await?);
        }
        self.publish_buffer_gauges();
        Ok(outcomes)
    }

    /// Drop buffered state for partitions we no longer own.
    ///
    /// See rule 3 in the module docs: the records are uncommitted, so the next
    /// owner will re-read them.
    pub fn revoke(&mut self, partitions: &[(String, i32)]) {
        for key in partitions {
            if let Some(b) = self.batchers.remove(key) {
                self.stats.revocations += 1;
                self.metrics.revocations.inc();
                info!(
                    topic = %key.0, partition = key.1,
                    buffered = b.records.len(), range_start = b.range.start(),
                    "partition revoked; dropping uncommitted buffer for the next owner to re-read"
                );
            }
        }
        self.publish_buffer_gauges();
    }

    /// Upload whatever is buffered, committing only complete ranges.
    ///
    /// Used at shutdown: uploading a partial range is free progress, because
    /// the object is overwritten when the range later completes.
    ///
    /// # Errors
    ///
    /// Propagates the first flush failure.
    pub async fn flush_all(&mut self, now_ms: u64) -> anyhow::Result<Vec<FlushOutcome>> {
        let keys: Vec<(String, i32)> = self
            .batchers
            .iter()
            .filter(|(_, b)| b.dirty)
            .map(|(k, _)| k.clone())
            .collect();

        let mut outcomes = Vec::with_capacity(keys.len());
        for key in keys {
            outcomes.push(self.flush_partition(&key, now_ms).await?);
        }
        Ok(outcomes)
    }

    async fn flush_partition(
        &mut self,
        key: &(String, i32),
        now_ms: u64,
    ) -> anyhow::Result<FlushOutcome> {
        let Some(batcher) = self.batchers.get_mut(key) else {
            return Ok(FlushOutcome::Nothing);
        };
        if !batcher.dirty || batcher.records.is_empty() {
            return Ok(FlushOutcome::Nothing);
        }

        let (topic, partition) = (key.0.clone(), key.1);
        let range = batcher.range;
        let complete = batcher.is_complete();
        let count = batcher.records.len();

        // The folder comes from the range's first record, never from the
        // clock: every upload of this range must target the same objects. See
        // `crate::batching`.
        let first_timestamp = batcher.records.first().and_then(|r| r.meta.timestamp_ms);
        let folder = Folder::for_first_record(self.granularity, first_timestamp);
        let prefix = self.prefix.clone().unwrap_or_else(|| topic.clone());

        let parts = split_parts(&batcher.records, self.max_file_bytes);
        let sealed = batcher.sealed_parts.min(parts.len().saturating_sub(1));

        for (index, part) in parts.iter().enumerate().skip(sealed) {
            let name = ObjectName::for_part(&prefix, partition, &folder, range, index);
            let Some(batcher) = self.batchers.get_mut(key) else {
                return Ok(FlushOutcome::Nothing);
            };
            let last_offset = batcher.records[part.end - 1].meta.offset;

            // Encoding is CPU-bound, so it runs on the blocking pool and leaves
            // the runtime free for the ops server. The records are moved out
            // for it and put straight back: the next upload of this range must
            // again be a superset (rule 2). If the build task itself dies, the
            // error ends the consume loop; nothing is committed, so the records
            // are re-read.
            let now = Utc::now();
            let schema = self.schema;
            let records = std::mem::take(&mut batcher.records);
            let slice = part.clone();
            let (records, built) = tokio::task::spawn_blocking(move || {
                let built = crate::parquet_writer::write_batch(&records[slice], schema, now);
                (records, built)
            })
            .await
            .map_err(|e| anyhow::anyhow!("parquet build task failed: {e}"))?;
            batcher.records = records;

            let upload = Upload {
                bytes: built?,
                last_offset,
                records: part.len(),
            };
            let size = upload.bytes.len();

            let started = Instant::now();
            let outcome = self.upload_with_retry(&name, &upload).await;
            self.metrics
                .upload_seconds
                .observe(started.elapsed().as_secs_f64());

            if let PutOutcome::Superseded {
                existing_last_offset,
            } = outcome?
            {
                // A newer owner of this partition already wrote more of the
                // range. Committing would be wrong (rule 1 still holds: this is
                // not our upload), and so would dropping the records: if we do
                // still own the partition (an operator moved the group offset
                // back, say), the next upload of this range must again be a
                // superset. Treat it like a partial upload; a revocation will
                // usually follow.
                warn!(
                    object = %name, last_offset, existing_last_offset,
                    "object already holds a higher offset; not overwriting it"
                );
                self.stats.superseded += 1;
                self.metrics.superseded.inc();
                if let Some(b) = self.batchers.get_mut(key) {
                    b.dirty = false;
                    b.last_append_ms = now_ms;
                }
                return Ok(FlushOutcome::Superseded);
            }
            self.stats.uploads += 1;
            self.metrics
                .uploads
                .with_label_values(&[if complete { "complete" } else { "partial" }])
                .inc();
            #[allow(clippy::cast_precision_loss)] // a histogram observation
            self.metrics.upload_bytes.observe(size as f64);

            info!(
                object = %name, records = part.len(), range_records = count,
                part = index, parts = parts.len(), bytes = size, complete,
                "uploaded batch"
            );
        }

        // Only now is it safe to touch offsets: every part is written.
        if complete {
            let commit_at = range.commit_offset();
            self.committer.commit(&topic, partition, commit_at).await?;
            self.stats.commits += 1;
            self.metrics.commits.inc();
            debug!(topic = %topic, partition, offset = commit_at, "committed after upload");

            self.batchers.remove(key);
            Ok(FlushOutcome::Committed(commit_at))
        } else {
            // Rule 2: no commit, and the records stay so the next upload of
            // this range is a superset rather than a replacement.
            self.stats.partial_uploads += 1;
            if let Some(b) = self.batchers.get_mut(key) {
                b.dirty = false;
                b.last_append_ms = now_ms;
                b.sealed_parts = parts.len() - 1;
            }
            Ok(FlushOutcome::UploadedWithoutCommit)
        }
    }

    async fn upload_with_retry(
        &self,
        name: &ObjectName,
        upload: &Upload,
    ) -> anyhow::Result<PutOutcome> {
        let mut attempt = 1;
        loop {
            match self.sink.put(name, upload).await {
                Ok(outcome) => return Ok(outcome),
                Err(e) => {
                    self.metrics
                        .upload_failures
                        .with_label_values(&[match &e {
                            UploadError::Retryable(_) => "retryable",
                            UploadError::Auth(_) => "auth",
                            UploadError::Permanent(_) => "permanent",
                        }])
                        .inc();
                    // Auth and permanent failures are not retried — retrying a
                    // 401 turns one misconfiguration into a rate-limit event.
                    if !e.is_retryable() || attempt >= self.retry.max_attempts {
                        error!(object = %name, attempt, error = %e, "upload failed");
                        return Err(match e {
                            UploadError::Auth(m) => {
                                anyhow::anyhow!("upload rejected, not retrying: {m}")
                            }
                            other => anyhow::Error::from(other),
                        });
                    }
                    let delay = self.retry.base_delay * 2_u32.saturating_pow(attempt - 1);
                    warn!(object = %name, attempt, error = %e, ?delay, "retrying upload");
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
            }
        }
    }
}

/// Cut `records` into consecutive parts of at most `max_bytes` each (by
/// [`ParsedRecord::stored_bytes`]), as index ranges. A record larger than the
/// limit gets a part of its own. Greedy and in order, so a prefix of the
/// records always splits the same way: see "Large ranges are split" above.
fn split_parts(records: &[ParsedRecord], max_bytes: u64) -> Vec<std::ops::Range<usize>> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut size = 0_u64;
    for (i, r) in records.iter().enumerate() {
        let bytes = r.stored_bytes();
        if i > start && size.saturating_add(bytes) > max_bytes {
            parts.push(start..i);
            start = i;
            size = 0;
        }
        size = size.saturating_add(bytes);
    }
    if start < records.len() {
        parts.push(start..records.len());
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::{Envelope, RecordBody, RecordMeta};
    use crate::sink::UploadError;
    use std::sync::Mutex;

    // --- fakes ----------------------------------------------------------

    #[derive(Default)]
    struct FakeSink {
        puts: Mutex<Vec<(String, usize)>>,
        fail_with: Mutex<Option<UploadError>>,
        /// When set, every put reports that the object holds this offset.
        superseded_by: Mutex<Option<u64>>,
    }

    impl FakeSink {
        fn names(&self) -> Vec<String> {
            self.puts
                .lock()
                .unwrap()
                .iter()
                .map(|p| p.0.clone())
                .collect()
        }
        fn row_counts(&self) -> Vec<usize> {
            self.puts.lock().unwrap().iter().map(|p| p.1).collect()
        }
    }

    #[async_trait]
    impl Sink for FakeSink {
        async fn put(&self, name: &ObjectName, upload: &Upload) -> Result<PutOutcome, UploadError> {
            if let Some(e) = self.fail_with.lock().unwrap().take() {
                return Err(e);
            }
            if let Some(existing_last_offset) = *self.superseded_by.lock().unwrap() {
                return Ok(PutOutcome::Superseded {
                    existing_last_offset,
                });
            }
            // What matters here is *which* object, *how many* times, and how
            // many records each upload held; the writer's own tests cover the
            // bytes.
            self.puts
                .lock()
                .unwrap()
                .push((name.to_string(), upload.records));
            Ok(PutOutcome::Written)
        }
        fn describe(&self) -> String {
            "fake".to_owned()
        }
    }

    #[derive(Default)]
    struct FakeCommitter {
        commits: Mutex<Vec<(String, i32, u64)>>,
    }

    impl FakeCommitter {
        fn offsets(&self) -> Vec<u64> {
            self.commits.lock().unwrap().iter().map(|c| c.2).collect()
        }
    }

    #[async_trait]
    impl Committer for FakeCommitter {
        async fn commit(&self, topic: &str, partition: i32, offset: u64) -> anyhow::Result<()> {
            self.commits
                .lock()
                .unwrap()
                .push((topic.to_owned(), partition, offset));
            Ok(())
        }
    }

    // --- helpers --------------------------------------------------------

    /// 2025-10-09T08:53:20Z: the Kafka timestamp `rec` gives every record.
    const TS: i64 = 1_760_000_000_000;
    /// 2026-09-13T23:59:50Z, ten seconds before midnight.
    const BEFORE_MIDNIGHT: i64 = 1_789_343_990_000;

    fn rec(offset: u64) -> ParsedRecord {
        rec_at(offset, Some(TS))
    }

    fn rec_at(offset: u64, timestamp_ms: Option<i64>) -> ParsedRecord {
        ParsedRecord {
            meta: RecordMeta {
                topic: "ingestion-events".to_owned(),
                partition: 0,
                offset,
                timestamp_ms,
                key: None,
                headers: Vec::new(),
                value_bytes: 0,
            },
            body: RecordBody::Parsed(Box::new(Envelope {
                event_id: format!("evt-{offset}"),
                gateway_id: "gw-1".to_owned(),
                received_at: "2026-09-14T10:00:00Z".to_owned(),
                retry_count: 0,
                stream_name: None,
                event_header: None,
                payload: serde_json::json!({"n": offset}),
            })),
        }
    }

    /// Max age is an hour here, so only the tests about it ever reach it.
    fn pipeline(range: u64, idle_ms: u64) -> Pipeline<FakeSink, FakeCommitter> {
        pipeline_with(range, idle_ms, 3_600_000, Granularity::DAY)
    }

    fn pipeline_with(
        range: u64,
        idle_ms: u64,
        max_age_ms: u64,
        granularity: Granularity,
    ) -> Pipeline<FakeSink, FakeCommitter> {
        Pipeline::new(
            FakeSink::default(),
            FakeCommitter::default(),
            BatchPolicy {
                range_size: NonZeroU64::new(range).unwrap(),
                idle: Duration::from_millis(idle_ms),
                max_age: Duration::from_millis(max_age_ms),
                granularity,
                schema: SchemaMode::Envelope,
                max_file_bytes: DEFAULT_MAX_FILE_BYTES,
                prefix: None,
            },
            RetryPolicy::none(),
            Arc::new(Metrics::new().unwrap()),
        )
    }

    /// Every `rec` estimates to 80 bytes (64 overhead + a 16-byte topic), so a
    /// limit of 160 holds two records per part.
    const TWO_RECORDS: u64 = 160;

    fn split_pipeline(
        range: u64,
        max_file_bytes: u64,
        prefix: Option<&str>,
    ) -> Pipeline<FakeSink, FakeCommitter> {
        Pipeline::new(
            FakeSink::default(),
            FakeCommitter::default(),
            BatchPolicy {
                range_size: NonZeroU64::new(range).unwrap(),
                idle: Duration::from_millis(100),
                max_age: Duration::from_secs(3_600),
                granularity: Granularity::DAY,
                schema: SchemaMode::Envelope,
                max_file_bytes: NonZeroU64::new(max_file_bytes).unwrap(),
                prefix: prefix.map(str::to_owned),
            },
            RetryPolicy::none(),
            Arc::new(Metrics::new().unwrap()),
        )
    }

    // --- splitting by size ----------------------------------------------

    #[tokio::test]
    async fn a_large_range_is_written_as_parts_and_commits_after_the_last() {
        let mut p = split_pipeline(5, TWO_RECORDS, None);
        assert_eq!(
            rec(0).stored_bytes(),
            80,
            "the constant above depends on it"
        );
        for o in 0..5 {
            p.offer(rec(o), 0).await.unwrap();
        }
        let names = p.sink.names();
        assert_eq!(names.len(), 3);
        assert!(names[0].ends_with("/0-0-4.parquet"), "{names:?}");
        assert!(names[1].ends_with("/0-0-4.part1.parquet"), "{names:?}");
        assert!(names[2].ends_with("/0-0-4.part2.parquet"), "{names:?}");
        assert_eq!(p.sink.row_counts(), vec![2, 2, 1]);
        assert_eq!(p.committer.offsets(), vec![5]);
    }

    #[tokio::test]
    async fn sealed_parts_are_not_uploaded_again_as_the_range_grows() {
        let mut p = split_pipeline(5, TWO_RECORDS, None);
        for o in 0..3 {
            p.offer(rec(o), 0).await.unwrap();
        }
        p.tick(1_000).await.unwrap();
        assert_eq!(p.sink.row_counts(), vec![2, 1], "part 0 full, part 1 open");
        assert!(p.committer.offsets().is_empty(), "rule 2 holds for parts");

        for o in 3..5 {
            p.offer(rec(o), 1_000).await.unwrap();
        }
        let names = p.sink.names();
        assert_eq!(
            p.sink.row_counts(),
            vec![2, 1, 2, 1],
            "part 0 was sealed, so only parts 1 and 2 go out: {names:?}"
        );
        assert!(names[2].ends_with(".part1.parquet"));
        assert!(names[3].ends_with(".part2.parquet"));
        assert_eq!(p.committer.offsets(), vec![5]);
    }

    #[test]
    fn a_growing_range_only_ever_changes_its_last_part() {
        let records: Vec<ParsedRecord> = (0..40).map(rec).collect();
        let full = split_parts(&records, 250);
        for n in 1..=records.len() {
            let prefix = split_parts(&records[..n], 250);
            let sealed = prefix.len() - 1;
            assert_eq!(prefix[..sealed], full[..sealed], "n={n}");
        }
    }

    #[test]
    fn a_record_larger_than_the_limit_gets_a_part_of_its_own() {
        let records: Vec<ParsedRecord> = (0..3).map(rec).collect();
        assert_eq!(split_parts(&records, 1), vec![0..1, 1..2, 2..3]);
        assert_eq!(split_parts(&records, u64::MAX), vec![0..3]);
        assert!(split_parts(&[], 1).is_empty());
    }

    #[tokio::test]
    async fn a_prefix_replaces_the_topic_in_object_names() {
        let mut p = split_pipeline(2, u64::MAX, Some("teams/orders"));
        p.offer(rec(0), 0).await.unwrap();
        p.offer(rec(1), 0).await.unwrap();
        let name = p.sink.names().remove(0);
        assert!(name.starts_with("teams/orders/dt="), "{name}");
    }

    // --- the rules ------------------------------------------------------

    #[tokio::test]
    async fn a_complete_range_uploads_once_then_commits_the_next_offset() {
        let mut p = pipeline(4, 1_000);
        for o in 0..4 {
            p.offer(rec(o), 0).await.unwrap();
        }
        assert_eq!(
            p.sink.names(),
            vec!["ingestion-events/dt=2025-10-09/0-0-3.parquet".to_owned()],
            "the folder is the first record's date, not today's"
        );
        // Kafka commits the *next* offset to read.
        assert_eq!(p.committer.offsets(), vec![4]);
        assert_eq!(p.active_partitions(), 0, "completed range is released");
    }

    #[tokio::test]
    async fn nothing_is_committed_before_the_range_completes() {
        let mut p = pipeline(4, 1_000);
        for o in 0..3 {
            p.offer(rec(o), 0).await.unwrap();
        }
        assert!(p.sink.names().is_empty(), "no upload yet");
        assert!(p.committer.offsets().is_empty(), "and certainly no commit");
    }

    #[tokio::test]
    async fn an_idle_partial_batch_uploads_but_commits_nothing() {
        // The rule that stops us acknowledging offsets we never read.
        let mut p = pipeline(10_000, 100);
        for o in 0..13 {
            p.offer(rec(o), 0).await.unwrap();
        }
        let out = p.tick(1_000).await.unwrap();

        assert_eq!(out, vec![FlushOutcome::UploadedWithoutCommit]);
        assert_eq!(p.sink.names().len(), 1);
        assert!(
            p.committer.offsets().is_empty(),
            "committing 10000 here would acknowledge 9987 unread offsets"
        );
    }

    #[tokio::test]
    async fn a_partial_batch_is_written_under_its_full_range_name() {
        let mut p = pipeline(10_000, 100);
        p.offer(rec(0), 0).await.unwrap();
        p.tick(1_000).await.unwrap();

        let name = p.sink.names().into_iter().next().unwrap();
        assert!(
            name.ends_with("/0-0-9999.parquet"),
            "got {name}: a partial batch must use the full range's name so \
             completing it later overwrites in place"
        );
    }

    #[tokio::test]
    async fn completing_a_partially_flushed_range_re_uploads_a_superset() {
        // The trap: if the partial flush dropped its records, this second
        // upload would contain only offsets 2..=3 and would overwrite — and
        // destroy — the object holding 0..=1.
        let mut p = pipeline(4, 100);
        p.offer(rec(0), 0).await.unwrap();
        p.offer(rec(1), 0).await.unwrap();
        p.tick(1_000).await.unwrap();

        let first_size = p.sink.row_counts()[0];

        p.offer(rec(2), 2_000).await.unwrap();
        p.offer(rec(3), 2_000).await.unwrap();

        let names = p.sink.names();
        assert_eq!(names.len(), 2);
        assert_eq!(names[0], names[1], "same object name, overwritten in place");
        assert!(
            p.sink.row_counts()[1] > first_size,
            "the second upload must be a superset, not a replacement"
        );
        assert_eq!(
            p.committer.offsets(),
            vec![4],
            "committed only once complete"
        );
    }

    #[tokio::test]
    async fn an_idle_tick_with_no_new_records_does_not_re_upload() {
        let mut p = pipeline(10_000, 100);
        p.offer(rec(0), 0).await.unwrap();
        p.tick(1_000).await.unwrap();
        p.tick(2_000).await.unwrap();
        assert_eq!(p.sink.names().len(), 1, "nothing changed, nothing to write");
    }

    #[tokio::test]
    async fn a_revoked_partition_is_dropped_without_committing() {
        let mut p = pipeline(10_000, 100);
        for o in 0..5 {
            p.offer(rec(o), 0).await.unwrap();
        }
        p.revoke(&[("ingestion-events".to_owned(), 0)]);

        assert_eq!(p.active_partitions(), 0);
        assert!(
            p.committer.offsets().is_empty(),
            "the next owner re-reads these offsets; committing would lose them"
        );
        assert_eq!(p.stats().revocations, 1);
    }

    #[tokio::test]
    async fn crossing_a_range_boundary_flushes_the_previous_range_first() {
        let mut p = pipeline(4, 100);
        p.offer(rec(0), 0).await.unwrap();
        // Jump past the end of range [0,3] without completing it. Offset 5
        // lands mid-way through [4,7], so the only upload this can produce is
        // the abandoned range's.
        p.offer(rec(5), 0).await.unwrap();

        let names = p.sink.names();
        assert_eq!(
            names.len(),
            1,
            "the abandoned range went out before the new one started"
        );
        assert!(names[0].ends_with("/0-0-3.parquet"));
        assert!(
            p.committer.offsets().is_empty(),
            "an abandoned partial range is uploaded, never committed"
        );
    }

    #[tokio::test]
    async fn partitions_are_batched_independently() {
        let mut p = pipeline(4, 100);
        let mut r = rec(0);
        r.meta.partition = 3;
        p.offer(r, 0).await.unwrap();
        p.offer(rec(0), 0).await.unwrap();
        assert_eq!(p.active_partitions(), 2, "one flood must not flush another");
    }

    #[tokio::test]
    async fn a_malformed_record_still_advances_the_batch() {
        let mut p = pipeline(2, 100);
        let mut bad = rec(0);
        bad.body = RecordBody::Malformed {
            reason: "boom".to_owned(),
        };
        p.offer(bad, 0).await.unwrap();
        p.offer(rec(1), 0).await.unwrap();

        assert_eq!(p.sink.names().len(), 1);
        assert_eq!(
            p.committer.offsets(),
            vec![2],
            "the bad offset is not skipped"
        );
        assert_eq!(p.stats().malformed, 1);
    }

    #[tokio::test]
    async fn an_auth_failure_aborts_without_committing() {
        let mut p = pipeline(2, 100);
        *p.sink.fail_with.lock().unwrap() = Some(UploadError::Auth("401".to_owned()));

        p.offer(rec(0), 0).await.unwrap();
        let err = p.offer(rec(1), 0).await.unwrap_err();

        assert!(err.to_string().contains("not retrying"));
        assert!(
            p.committer.offsets().is_empty(),
            "a failed upload must never be followed by a commit"
        );
    }

    #[tokio::test]
    async fn a_retryable_failure_is_retried_and_then_succeeds() {
        let mut p = Pipeline::new(
            FakeSink::default(),
            FakeCommitter::default(),
            BatchPolicy {
                range_size: NonZeroU64::new(2).unwrap(),
                idle: Duration::from_millis(100),
                max_age: Duration::from_secs(3_600),
                granularity: Granularity::DAY,
                schema: SchemaMode::Envelope,
                max_file_bytes: DEFAULT_MAX_FILE_BYTES,
                prefix: None,
            },
            RetryPolicy {
                max_attempts: 3,
                base_delay: Duration::ZERO,
            },
            Arc::new(Metrics::new().unwrap()),
        );
        *p.sink.fail_with.lock().unwrap() = Some(UploadError::Retryable("503".to_owned()));

        p.offer(rec(0), 0).await.unwrap();
        p.offer(rec(1), 0).await.unwrap();

        assert_eq!(p.sink.names().len(), 1, "the retry succeeded");
        assert_eq!(p.committer.offsets(), vec![2]);
    }

    #[tokio::test]
    async fn flush_all_uploads_partials_at_shutdown_without_committing_them() {
        let mut p = pipeline(10_000, 60_000);
        p.offer(rec(0), 0).await.unwrap();
        let out = p.flush_all(1).await.unwrap();

        assert_eq!(out, vec![FlushOutcome::UploadedWithoutCommit]);
        assert_eq!(p.sink.names().len(), 1);
        assert!(p.committer.offsets().is_empty());
    }
    // --- max age --------------------------------------------------------

    #[tokio::test]
    async fn a_steady_trickle_is_uploaded_at_max_age_without_committing() {
        // A record every 500 ms never goes idle (idle = 1 s) and never fills a
        // 10 000-offset range. Max age (5 s) is what gets it into staging.
        let mut p = pipeline_with(10_000, 1_000, 5_000, Granularity::DAY);
        let mut uploaded_at = None;
        for (i, now) in (0..=6_000_u64).step_by(500).enumerate() {
            p.offer(rec(i as u64), now).await.unwrap();
            let out = p.tick(now).await.unwrap();
            if uploaded_at.is_none() && out.contains(&FlushOutcome::UploadedWithoutCommit) {
                uploaded_at = Some(now);
            }
        }
        assert_eq!(
            uploaded_at,
            Some(5_000),
            "due exactly at max age, not before"
        );
        assert!(
            p.committer.offsets().is_empty(),
            "a max-age upload is a partial upload: rule 2 still applies"
        );
    }

    #[tokio::test]
    async fn max_age_restarts_from_the_first_record_after_an_upload() {
        let mut p = pipeline_with(10_000, 60_000, 5_000, Granularity::DAY);
        p.offer(rec(0), 0).await.unwrap();
        p.tick(5_000).await.unwrap();
        assert_eq!(p.sink.names().len(), 1);

        // The next record arrives at 7 s, so the next upload is due at 12 s.
        p.offer(rec(1), 7_000).await.unwrap();
        p.tick(11_999).await.unwrap();
        assert_eq!(p.sink.names().len(), 1, "not due yet");
        p.tick(12_000).await.unwrap();
        assert_eq!(p.sink.names().len(), 2);
    }

    // --- folders --------------------------------------------------------

    #[tokio::test]
    async fn a_range_completed_after_midnight_overwrites_the_partial_from_before_it() {
        // Before this rule the folder was the flush date, so these two
        // uploads landed in different `dt=` folders and the partial object
        // was stranded as a duplicate.
        let mut p = pipeline(2, 100);
        p.offer(rec_at(0, Some(BEFORE_MIDNIGHT)), 0).await.unwrap();
        p.tick(1_000).await.unwrap();
        p.offer(rec_at(1, Some(BEFORE_MIDNIGHT + 20_000)), 2_000)
            .await
            .unwrap();

        let names = p.sink.names();
        assert_eq!(names.len(), 2);
        assert_eq!(names[0], names[1], "one object, overwritten in place");
        assert_eq!(names[0], "ingestion-events/dt=2026-09-13/0-0-1.parquet");
        assert_eq!(p.committer.offsets(), vec![2]);
    }

    #[tokio::test]
    async fn the_folder_follows_the_configured_granularity() {
        let five = Granularity::minutes(5).unwrap();
        let mut p = pipeline_with(2, 100, 3_600_000, five);
        p.offer(rec_at(0, Some(BEFORE_MIDNIGHT)), 0).await.unwrap();
        p.offer(rec_at(1, Some(BEFORE_MIDNIGHT)), 0).await.unwrap();
        assert_eq!(
            p.sink.names(),
            vec!["ingestion-events/dt=2026-09-13/hour=23/minute=55/0-0-1.parquet".to_owned()]
        );
    }

    #[tokio::test]
    async fn a_record_without_a_timestamp_goes_to_the_unknown_folder() {
        let mut p = pipeline(1, 100);
        p.offer(rec_at(0, None), 0).await.unwrap();
        assert_eq!(
            p.sink.names(),
            vec!["ingestion-events/dt=unknown/0-0-0.parquet".to_owned()]
        );
    }
    // --- superseded uploads ---------------------------------------------

    #[tokio::test]
    async fn a_superseded_upload_commits_nothing_and_keeps_its_records() {
        let mut p = pipeline(4, 100);
        *p.sink.superseded_by.lock().unwrap() = Some(3);
        p.offer(rec(0), 0).await.unwrap();
        p.offer(rec(1), 0).await.unwrap();
        let out = p.tick(1_000).await.unwrap();

        assert_eq!(out, vec![FlushOutcome::Superseded]);
        assert!(p.committer.offsets().is_empty());
        assert_eq!(p.stats().superseded, 1);

        // If this instance does still own the partition, the range's next
        // upload must again be a superset: the records were kept.
        *p.sink.superseded_by.lock().unwrap() = None;
        p.offer(rec(2), 2_000).await.unwrap();
        p.offer(rec(3), 2_000).await.unwrap();
        assert_eq!(p.sink.row_counts(), vec![4], "all four records, not two");
        assert_eq!(p.committer.offsets(), vec![4]);
    }

    #[tokio::test]
    async fn a_superseded_range_is_not_re_uploaded_until_it_changes() {
        let mut p = pipeline(10_000, 100);
        *p.sink.superseded_by.lock().unwrap() = Some(50);
        p.offer(rec(0), 0).await.unwrap();
        p.tick(1_000).await.unwrap();
        p.tick(2_000).await.unwrap();
        assert_eq!(p.stats().superseded, 1, "nothing new, nothing to try");
    }
    // --- metrics --------------------------------------------------------

    #[tokio::test]
    async fn metrics_follow_uploads_commits_and_the_buffer() {
        let mut p = pipeline(4, 100);
        p.offer(rec(0), 0).await.unwrap();
        p.offer(rec(1), 0).await.unwrap();
        assert_eq!(p.metrics().buffered_records.get(), 2);
        assert_eq!(p.metrics().buffered_partitions.get(), 1);

        p.tick(1_000).await.unwrap();
        p.offer(rec(2), 2_000).await.unwrap();
        p.offer(rec(3), 2_000).await.unwrap();

        let m = p.metrics();
        assert_eq!(m.uploads.with_label_values(&["partial"]).get(), 1);
        assert_eq!(m.uploads.with_label_values(&["complete"]).get(), 1);
        assert_eq!(m.commits.get(), 1);
        assert_eq!(m.records.with_label_values(&["ingestion-events"]).get(), 4);
        assert_eq!(m.upload_seconds.get_sample_count(), 2);
        assert_eq!(
            m.buffered_records.get(),
            0,
            "the completed range was released"
        );
        assert_eq!(m.buffered_partitions.get(), 0);
    }

    #[tokio::test]
    async fn an_auth_failure_is_counted_as_such() {
        let mut p = pipeline(1, 100);
        *p.sink.fail_with.lock().unwrap() = Some(UploadError::Auth("401".to_owned()));
        let _ = p.offer(rec(0), 0).await;
        assert_eq!(
            p.metrics()
                .upload_failures
                .with_label_values(&["auth"])
                .get(),
            1
        );
    }
}
