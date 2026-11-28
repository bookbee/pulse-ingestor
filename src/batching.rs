//! Fixed-boundary batching, and the object names derived from it.
//!
//! # Why fixed boundaries
//!
//! Staging object names embed the offset range they cover:
//!
//! ```text
//! ingestion-events/dt=2026-09-13/0-0-9999.parquet
//! ```
//!
//! The intent is idempotency without a transaction: a retried upload writes the
//! *same* object name and therefore overwrites in place instead of creating a
//! duplicate. That is the whole reason the offsets are in the name.
//!
//! But it only works if the boundaries are **reproducible**. A consumer that
//! batches "whatever happens to be buffered when the timer fires" produces a
//! different range each time it is interrupted: crash mid-batch, or lose the
//! partition to a rebalance, and the consumer that picks it up assembles
//! `[4711, 9993]` where the first had `[4700, 9999]`. Two differently-named
//! objects then cover overlapping events — duplication, not an overwrite, and
//! no amount of retry logic fixes it after the fact.
//!
//! So boundaries are a pure function of the offset, never of timing or
//! buffer state:
//!
//! ```text
//! start = (offset / range_size) * range_size
//! end   = start + range_size - 1
//! ```
//!
//! Any offset in a range maps to that range, on any consumer, at any time. The
//! object name becomes a deterministic function of the data, so retries and
//! reassignments converge on the same object instead of multiplying objects.
//!
//! # The trailing-batch case
//!
//! A low-traffic partition would otherwise wait forever for a full range, so a
//! partial batch is flushed on an idle timer. Crucially it is written to the
//! **same name its full range would use** — `0-0-9999.parquet` even when it
//! holds offsets 0..=12 — so completing the range later overwrites in place
//! rather than leaving `0-0-12.parquet` behind as a permanent duplicate of the
//! first 13 events. See [`ObjectName::for_range`].
//!
//! # The folder comes from the data too
//!
//! The folder (`dt=…`, optionally `hour=…` and `minute=…`) is part of the name,
//! so it must be just as reproducible as the offsets. It is derived from the
//! Kafka timestamp of the range's **first record**, never from the clock at
//! flush time. A clock-derived folder breaks the overwrite: a partial range
//! flushed at 23:59:50 and completed at 00:00:10 would land in two different
//! `dt=` folders, leaving the partial object behind as a duplicate. The same
//! happens to a range re-read after a restart that crosses midnight, and at
//! minute granularity it would happen on most partial flushes.
//!
//! The first record is stable because every re-read of a range starts at the
//! range start: the committed offset is always a range boundary. With the topic
//! on `message.timestamp.type=LogAppendTime` that timestamp is the time the
//! broker received the record, which is the write time this layout promises.
//! See [`Folder`].

use std::fmt::Write as _;
use std::num::NonZeroU64;

use chrono::{DateTime, Timelike as _, Utc};

/// An inclusive, fixed-boundary range of Kafka offsets within one partition.
///
/// Construct with [`BatchRange::containing`] — the boundaries are never chosen
/// by the caller, which is the point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BatchRange {
    start: u64,
    end: u64,
}

impl BatchRange {
    /// The range that `offset` falls into, given `range_size`.
    ///
    /// This is the only constructor: a range is always aligned to a multiple of
    /// `range_size`, so every consumer derives identical boundaries from the
    /// same offset.
    ///
    /// ```
    /// use std::num::NonZeroU64;
    /// use pulse_ingestor::batching::BatchRange;
    ///
    /// let n = NonZeroU64::new(10_000).unwrap();
    /// let a = BatchRange::containing(0, n);
    /// let b = BatchRange::containing(9_999, n);
    /// assert_eq!(a, b);                 // same range...
    /// assert_eq!(a.start(), 0);
    /// assert_eq!(a.end(), 9_999);
    ///
    /// let c = BatchRange::containing(10_000, n);
    /// assert_eq!(c.start(), 10_000);    // ...next range starts cleanly
    /// ```
    #[must_use]
    pub fn containing(offset: u64, range_size: NonZeroU64) -> Self {
        let size = range_size.get();
        let start = (offset / size) * size;
        // Saturating: a range at the very top of u64 is clamped rather than
        // wrapping to a small number, which would alias a low range's name.
        let end = start.saturating_add(size - 1);
        Self { start, end }
    }

    /// First offset covered (inclusive).
    #[must_use]
    pub const fn start(&self) -> u64 {
        self.start
    }

    /// Last offset covered (inclusive).
    #[must_use]
    pub const fn end(&self) -> u64 {
        self.end
    }

    /// Whether `offset` belongs to this range.
    #[must_use]
    pub const fn contains(&self, offset: u64) -> bool {
        offset >= self.start && offset <= self.end
    }

    /// How many offsets this range spans.
    ///
    /// Note this is the *range width*, not a record count: Kafka offsets are not
    /// guaranteed contiguous (compaction, transaction markers), so a full range
    /// can hold fewer records than its width.
    #[must_use]
    pub const fn width(&self) -> u64 {
        self.end - self.start + 1
    }

    /// The offset a consumer should commit after this range is durably written.
    ///
    /// Kafka commits the *next* offset to read, so this is `end + 1`. Commit
    /// this only after the upload succeeds — an offset committed ahead of a
    /// durable write is silent data loss at the next rebalance.
    #[must_use]
    pub const fn commit_offset(&self) -> u64 {
        self.end + 1
    }

    /// Whether `last_seen` completes this range, i.e. the batch is full.
    #[must_use]
    pub const fn is_complete(&self, last_seen: u64) -> bool {
        last_seen >= self.end
    }
}

/// How finely staging objects are spread across time folders.
///
/// Fixed for the life of a consumer: changing it renames every range that is
/// partially written, so the next upload of such a range lands beside the old
/// object instead of overwriting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Granularity(Kind);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Day,
    Hour,
    /// Windows of this many minutes, aligned to the hour.
    Minutes(u32),
}

impl Granularity {
    /// `dt=YYYY-MM-DD`. The platform contract's original layout.
    pub const DAY: Self = Self(Kind::Day);
    /// `dt=YYYY-MM-DD/hour=HH`.
    pub const HOUR: Self = Self(Kind::Hour);

    /// `dt=YYYY-MM-DD/hour=HH/minute=MM`, with `MM` floored to a multiple of
    /// `n`.
    ///
    /// `n` must divide 60 evenly and be below 60, so that windows align to the
    /// hour and never straddle one: 1, 2, 3, 4, 5, 6, 10, 12, 15, 20 or 30.
    /// Use [`Granularity::HOUR`] for 60.
    #[must_use]
    pub const fn minutes(n: u32) -> Option<Self> {
        if n > 0 && n < 60 && 60 % n == 0 {
            Some(Self(Kind::Minutes(n)))
        } else {
            None
        }
    }
}

impl std::str::FromStr for Granularity {
    type Err = String;

    /// Parses `day`, `hour`, or a minute window such as `5m`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "day" => Ok(Self::DAY),
            "hour" => Ok(Self::HOUR),
            other => other
                .strip_suffix('m')
                .and_then(|n| n.parse::<u32>().ok())
                .and_then(Self::minutes)
                .ok_or_else(|| {
                    format!(
                        "{other:?} is not a granularity: use day, hour, or Nm where N divides 60 \
                         (1, 2, 3, 4, 5, 6, 10, 12, 15, 20 or 30)"
                    )
                }),
        }
    }
}

impl std::fmt::Display for Granularity {
    /// The form [`FromStr`](std::str::FromStr) accepts: `day`, `hour`, `5m`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Kind::Day => f.write_str("day"),
            Kind::Hour => f.write_str("hour"),
            Kind::Minutes(n) => write!(f, "{n}m"),
        }
    }
}

/// The time folder of a staging object, such as `dt=2026-11-28/hour=13`.
///
/// Built only from a [`Granularity`] and a Kafka record timestamp, so there is
/// no way to name an object after the clock. See the module docs for why.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Folder(String);

impl Folder {
    /// The folder for a range whose first record has this Kafka timestamp.
    ///
    /// A missing or negative timestamp (the broker reports `-1` when a
    /// producer sent none on a `CreateTime` topic) goes to `unknown` folders
    /// at the same depth, so Hive-style readers still see one consistent set
    /// of partition keys.
    #[must_use]
    pub fn for_first_record(granularity: Granularity, timestamp_ms: Option<i64>) -> Self {
        let time = timestamp_ms
            .filter(|ms| *ms >= 0)
            .and_then(DateTime::<Utc>::from_timestamp_millis);

        let mut out = String::with_capacity(32);
        match time {
            Some(t) => {
                let _ = write!(out, "dt={}", t.format("%Y-%m-%d"));
                match granularity.0 {
                    Kind::Day => {}
                    Kind::Hour => {
                        let _ = write!(out, "/hour={:02}", t.hour());
                    }
                    Kind::Minutes(n) => {
                        let minute = t.minute() / n * n;
                        let _ = write!(out, "/hour={:02}/minute={minute:02}", t.hour());
                    }
                }
            }
            None => {
                out.push_str("dt=unknown");
                match granularity.0 {
                    Kind::Day => {}
                    Kind::Hour => out.push_str("/hour=unknown"),
                    Kind::Minutes(_) => out.push_str("/hour=unknown/minute=unknown"),
                }
            }
        }
        Self(out)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A staging object name, in the layout the whole platform agrees on.
///
/// Authority for this convention is `pulse-infra/docs/stack-contract.md`:
/// `{topic}/{folder}/{partition}-{startoffset}-{endoffset}.parquet`, where the
/// folder is `dt=YYYY-MM-DD` at [`Granularity::DAY`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectName(String);

impl ObjectName {
    /// Build the name for a range.
    ///
    /// The name depends only on topic, partition, folder and the *aligned*
    /// range, never on how many records were actually written or when. A
    /// partial flush and the later complete batch therefore share a name, and
    /// the complete one overwrites the partial. Build `folder` from the range's
    /// first record with [`Folder::for_first_record`].
    #[must_use]
    pub fn for_range(prefix: &str, partition: i32, folder: &Folder, range: BatchRange) -> Self {
        Self::for_part(prefix, partition, folder, range, 0)
    }

    /// Part `part` of a range that was split by size.
    ///
    /// Part 0 is the range's plain name, so a range that later outgrows the
    /// size limit keeps its first file where it was; parts 1 and up are
    /// `{partition}-{start}-{end}.part{K}.parquet`. Parts are cut by
    /// [`crate::pipeline`] from the records in offset order, so the same
    /// records always produce the same parts.
    #[must_use]
    pub fn for_part(
        prefix: &str,
        partition: i32,
        folder: &Folder,
        range: BatchRange,
        part: usize,
    ) -> Self {
        let suffix = if part == 0 {
            String::new()
        } else {
            format!(".part{part}")
        };
        Self(format!(
            "{prefix}/{folder}/{partition}-{start}-{end}{suffix}.parquet",
            folder = folder.as_str(),
            start = range.start(),
            end = range.end(),
        ))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ObjectName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-09-13T10:00:00Z and the next day, as Kafka millisecond timestamps.
    const SEP_13: i64 = 1_789_293_600_000;
    const SEP_14: i64 = SEP_13 + 86_400_000;

    fn day(ms: i64) -> Folder {
        Folder::for_first_record(Granularity::DAY, Some(ms))
    }

    fn n(v: u64) -> NonZeroU64 {
        NonZeroU64::new(v).expect("test range size must be non-zero")
    }

    #[test]
    fn range_starts_at_zero() {
        let r = BatchRange::containing(0, n(10_000));
        assert_eq!((r.start(), r.end()), (0, 9_999));
        assert_eq!(r.width(), 10_000);
    }

    #[test]
    fn every_offset_in_a_range_maps_to_that_range() {
        let size = n(10_000);
        let expected = BatchRange::containing(0, size);
        for offset in [0, 1, 42, 5_000, 9_998, 9_999] {
            assert_eq!(
                BatchRange::containing(offset, size),
                expected,
                "offset {offset} should map to the first range"
            );
        }
    }

    #[test]
    fn boundary_starts_a_new_range() {
        let size = n(10_000);
        let first = BatchRange::containing(9_999, size);
        let second = BatchRange::containing(10_000, size);
        assert_ne!(first, second);
        assert_eq!(
            first.end() + 1,
            second.start(),
            "ranges must not gap or overlap"
        );
        assert_eq!(second.end(), 19_999);
    }

    #[test]
    fn ranges_tile_the_offset_space_without_gaps_or_overlap() {
        let size = n(256);
        let mut previous: Option<BatchRange> = None;
        for offset in (0..4_096).step_by(7) {
            let r = BatchRange::containing(offset, size);
            assert!(r.contains(offset));
            if let Some(p) = previous
                && p != r
            {
                assert_eq!(
                    p.end() + 1,
                    r.start(),
                    "gap or overlap between {p:?} and {r:?}"
                );
            }
            previous = Some(r);
        }
    }

    #[test]
    fn range_size_of_one_is_degenerate_but_valid() {
        let r = BatchRange::containing(7, n(1));
        assert_eq!((r.start(), r.end()), (7, 7));
        assert_eq!(r.width(), 1);
        assert_eq!(r.commit_offset(), 8);
    }

    #[test]
    fn commit_offset_is_one_past_the_end() {
        let r = BatchRange::containing(0, n(10_000));
        assert_eq!(
            r.commit_offset(),
            10_000,
            "Kafka commits the next offset to read"
        );
    }

    #[test]
    fn completeness_is_driven_by_the_last_offset_seen() {
        let r = BatchRange::containing(0, n(100));
        assert!(!r.is_complete(0));
        assert!(!r.is_complete(98));
        assert!(r.is_complete(99));
        assert!(r.is_complete(100), "overshoot still counts as complete");
    }

    #[test]
    fn top_of_offset_space_clamps_instead_of_wrapping() {
        // A wrap here would alias a high range onto a low range's object name,
        // which would silently overwrite real data.
        let r = BatchRange::containing(u64::MAX, n(10_000));
        assert_eq!(r.end(), u64::MAX);
        assert!(r.contains(u64::MAX));
    }

    // ─── Object naming ──────────────────────────────────────────────────────

    #[test]
    fn object_name_matches_the_platform_contract() {
        let r = BatchRange::containing(0, n(10_000));
        let name = ObjectName::for_range("ingestion-events", 0, &day(SEP_13), r);
        assert_eq!(
            name.as_str(),
            "ingestion-events/dt=2026-09-13/0-0-9999.parquet"
        );
    }

    #[test]
    fn name_is_identical_for_any_offset_in_the_range() {
        // This is the idempotency property: a retry that resumes from a
        // different offset inside the same range still targets one object.
        let size = n(10_000);
        let from_start = ObjectName::for_range(
            "ingestion-events",
            3,
            &day(SEP_13),
            BatchRange::containing(20_000, size),
        );
        let from_middle = ObjectName::for_range(
            "ingestion-events",
            3,
            &day(SEP_13),
            BatchRange::containing(27_431, size),
        );
        assert_eq!(from_start, from_middle);
    }

    #[test]
    fn partial_batch_uses_the_full_range_name() {
        // A trailing flush holding only offsets 0..=12 must still be named for
        // the whole range, so completing it later overwrites rather than
        // leaving a duplicate object behind.
        let size = n(10_000);
        let partial = ObjectName::for_range(
            "ingestion-logs",
            1,
            &day(SEP_13),
            BatchRange::containing(12, size),
        );
        let complete = ObjectName::for_range(
            "ingestion-logs",
            1,
            &day(SEP_13),
            BatchRange::containing(9_999, size),
        );
        assert_eq!(partial, complete);
        assert_eq!(
            partial.as_str(),
            "ingestion-logs/dt=2026-09-13/1-0-9999.parquet"
        );
    }

    #[test]
    fn partition_and_date_and_topic_all_separate_objects() {
        let size = n(10_000);
        let r = BatchRange::containing(0, size);
        let base = ObjectName::for_range("ingestion-events", 0, &day(SEP_13), r);
        assert_ne!(
            base,
            ObjectName::for_range("ingestion-signals", 0, &day(SEP_13), r)
        );
        assert_ne!(
            base,
            ObjectName::for_range("ingestion-events", 1, &day(SEP_13), r)
        );
        assert_ne!(
            base,
            ObjectName::for_range("ingestion-events", 0, &day(SEP_14), r)
        );
    }
    // ─── Folders ────────────────────────────────────────────────────────────

    /// 2026-09-13T13:47:59.999Z.
    const AFTERNOON: i64 = SEP_13 + (3 * 3_600 + 47 * 60 + 59) * 1_000 + 999;

    #[test]
    fn day_folder_is_the_original_contract_layout() {
        assert_eq!(day(AFTERNOON).as_str(), "dt=2026-09-13");
    }

    #[test]
    fn hour_and_minute_folders_nest_under_the_date() {
        let hour = Folder::for_first_record(Granularity::HOUR, Some(AFTERNOON));
        assert_eq!(hour.as_str(), "dt=2026-09-13/hour=13");

        let five = Granularity::minutes(5).expect("5 divides 60");
        let folder = Folder::for_first_record(five, Some(AFTERNOON));
        assert_eq!(
            folder.as_str(),
            "dt=2026-09-13/hour=13/minute=45",
            "13:47 floors to the 13:45 window"
        );
    }

    #[test]
    fn a_window_boundary_starts_a_new_folder_and_its_last_millisecond_does_not() {
        let fifteen = Granularity::minutes(15).expect("15 divides 60");
        let window_start = SEP_13 + 3 * 3_600_000 + 45 * 60_000; // 13:45:00.000
        let at = |ms| Folder::for_first_record(fifteen, Some(ms));
        assert_eq!(at(window_start).as_str(), "dt=2026-09-13/hour=13/minute=45");
        assert_eq!(
            at(window_start - 1).as_str(),
            "dt=2026-09-13/hour=13/minute=30"
        );
    }

    #[test]
    fn a_missing_or_negative_timestamp_goes_to_unknown_at_the_same_depth() {
        let five = Granularity::minutes(5).expect("5 divides 60");
        for ts in [None, Some(-1)] {
            assert_eq!(
                Folder::for_first_record(Granularity::DAY, ts).as_str(),
                "dt=unknown"
            );
            assert_eq!(
                Folder::for_first_record(Granularity::HOUR, ts).as_str(),
                "dt=unknown/hour=unknown"
            );
            assert_eq!(
                Folder::for_first_record(five, ts).as_str(),
                "dt=unknown/hour=unknown/minute=unknown"
            );
        }
    }

    #[test]
    fn a_range_keeps_its_name_when_flushed_either_side_of_midnight() {
        // The bug this layout exists to prevent. The folder comes from the
        // first record, so a partial flush before midnight and the completing
        // flush after it name the same object, whatever the clock says.
        let r = BatchRange::containing(0, n(10_000));
        let first_record = SEP_13 + 13 * 3_600_000 + 59 * 60_000 + 50_000; // 23:59:50
        let partial = ObjectName::for_range("ingestion-events", 0, &day(first_record), r);
        let complete = ObjectName::for_range("ingestion-events", 0, &day(first_record), r);
        assert_eq!(partial, complete);
        assert_eq!(
            partial.as_str(),
            "ingestion-events/dt=2026-09-13/0-0-9999.parquet"
        );
    }

    #[test]
    fn granularity_parses_day_hour_and_minute_windows() {
        assert_eq!("day".parse(), Ok(Granularity::DAY));
        assert_eq!(" hour ".parse(), Ok(Granularity::HOUR));
        assert_eq!("5m".parse(), Ok(Granularity::minutes(5).expect("valid")));
        assert_eq!("30m".parse(), Ok(Granularity::minutes(30).expect("valid")));
    }

    #[test]
    fn minute_windows_that_do_not_divide_the_hour_are_rejected() {
        // A 7-minute window would straddle hours: 13:56 to 14:03 has no single
        // `hour=` folder to live in.
        for bad in ["0m", "7m", "45m", "60m", "90m", "m", "5", "week"] {
            let got: Result<Granularity, _> = bad.parse();
            assert!(got.is_err(), "{bad:?} should be rejected");
        }
        assert_eq!(Granularity::minutes(60), None, "use HOUR for 60");
    }

    #[test]
    fn granularity_prints_what_it_parses() {
        for g in ["day", "hour", "5m", "30m"] {
            assert_eq!(g.parse::<Granularity>().unwrap().to_string(), g);
        }
    }

    #[test]
    fn part_zero_is_the_plain_range_name_and_later_parts_are_suffixed() {
        let folder = Folder::for_first_record(Granularity::DAY, Some(0));
        let range = BatchRange::containing(5, NonZeroU64::new(10).unwrap());
        assert_eq!(
            ObjectName::for_part("p", 3, &folder, range, 0),
            ObjectName::for_range("p", 3, &folder, range)
        );
        assert_eq!(
            ObjectName::for_part("p", 3, &folder, range, 2).as_str(),
            "p/dt=1970-01-01/3-0-9.part2.parquet"
        );
    }
}
