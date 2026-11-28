//! Consumer definitions: what one runtime consumer reads, and how it writes.
//!
//! A definition is created and changed through the API ([`crate::api`]),
//! stored in a compacted Kafka topic ([`crate::store`]), and run by every
//! instance ([`crate::supervisor`]). Each consumer has its own consumer group,
//! `pulse-ingestor-<id>`, so instances share its partitions between them.
//!
//! # Fields that cannot change
//!
//! `topic`, `bucket`, `prefix`, `schema`, `range_size`, `granularity` and
//! `max_file_bytes` decide an object's name or its contents. Changing one would
//! make the next upload of a partially written range land beside the old
//! object instead of overwriting it, or overwrite it with a different schema.
//! They are fixed at creation; to change one, create a new consumer. `idle_ms`,
//! `max_age_ms` and `state` can change at any time.
//!
//! # Seeds
//!
//! The three `ingestion-*` topics from the environment become definitions the
//! first time an instance finds the store topic never written ([`seeds`]), so
//! a fresh deployment behaves as it did before consumers were configurable. A
//! seed that is later deleted stays deleted.

use std::fmt;
use std::num::NonZeroU64;
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::batching::Granularity;
use crate::envelope::SchemaMode;
use crate::pipeline::BatchPolicy;

/// The smallest part size the API accepts: 1 MiB.
pub const MIN_FILE_BYTES: u64 = 1024 * 1024;
/// The largest offset range the API accepts. A range is held in memory whole.
pub const MAX_RANGE_SIZE: u64 = 10_000_000;
/// The shortest idle or max-age timer the API accepts.
pub const MIN_TIMER_MS: u64 = 1_000;

/// Whether a consumer should be running.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConsumerState {
    Active,
    /// Not consumed. Its committed offsets stay where they are, so resuming
    /// continues from the last committed range.
    Paused,
}

/// One consumer, as stored and as returned by the API.
///
/// Unknown fields are ignored when reading, so a newer instance can add a
/// field without an older one dropping the whole definition during a rolling
/// upgrade.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerDef {
    pub id: String,
    pub topic: String,
    pub bucket: String,
    pub prefix: String,
    #[serde(with = "as_text")]
    pub schema: SchemaMode,
    pub range_size: NonZeroU64,
    #[serde(with = "as_text")]
    pub granularity: Granularity,
    pub max_file_bytes: NonZeroU64,
    pub max_age_ms: u64,
    pub idle_ms: u64,
    pub state: ConsumerState,
}

/// Values the API fills in when a create request leaves them out. They come
/// from the environment, the same values the seeds use.
#[derive(Debug, Clone)]
pub struct Defaults {
    pub bucket: String,
    pub range_size: NonZeroU64,
    pub max_file_bytes: NonZeroU64,
    pub max_age_ms: u64,
    pub idle_ms: u64,
}

/// A create request. Only `id` and `topic` are required. Unknown fields are
/// rejected, so a misspelt `range_sise` is an error rather than a default.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewConsumer {
    pub id: String,
    pub topic: String,
    pub bucket: Option<String>,
    pub prefix: Option<String>,
    #[serde(default, with = "opt_text")]
    pub schema: Option<SchemaMode>,
    pub range_size: Option<NonZeroU64>,
    #[serde(default, with = "opt_text")]
    pub granularity: Option<Granularity>,
    pub max_file_bytes: Option<NonZeroU64>,
    pub max_age_ms: Option<u64>,
    pub idle_ms: Option<u64>,
    pub state: Option<ConsumerState>,
}

impl NewConsumer {
    /// The full definition, with defaults filled in. Not yet validated.
    #[must_use]
    pub fn into_def(self, d: &Defaults) -> ConsumerDef {
        ConsumerDef {
            prefix: self.prefix.unwrap_or_else(|| self.topic.clone()),
            id: self.id,
            topic: self.topic,
            bucket: self.bucket.unwrap_or_else(|| d.bucket.clone()),
            schema: self.schema.unwrap_or_default(),
            range_size: self.range_size.unwrap_or(d.range_size),
            granularity: self.granularity.unwrap_or(Granularity::DAY),
            max_file_bytes: self.max_file_bytes.unwrap_or(d.max_file_bytes),
            max_age_ms: self.max_age_ms.unwrap_or(d.max_age_ms),
            idle_ms: self.idle_ms.unwrap_or(d.idle_ms),
            state: self.state.unwrap_or(ConsumerState::Active),
        }
    }
}

const IMMUTABLE: [&str; 8] = [
    "id",
    "topic",
    "bucket",
    "prefix",
    "schema",
    "range_size",
    "granularity",
    "max_file_bytes",
];

impl ConsumerDef {
    /// This consumer's Kafka consumer group.
    #[must_use]
    pub fn group(&self) -> String {
        format!("pulse-ingestor-{}", self.id)
    }

    #[must_use]
    pub fn is_active(&self) -> bool {
        self.state == ConsumerState::Active
    }

    /// How the pipeline cuts, names and times this consumer's files.
    #[must_use]
    pub fn batch_policy(&self) -> BatchPolicy {
        BatchPolicy {
            range_size: self.range_size,
            idle: Duration::from_millis(self.idle_ms),
            max_age: Duration::from_millis(self.max_age_ms),
            granularity: self.granularity,
            schema: self.schema,
            max_file_bytes: self.max_file_bytes,
            prefix: Some(self.prefix.clone()),
        }
    }

    /// Every problem with this definition, or none.
    #[must_use]
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        check_id(&self.id, &mut out);
        if self.topic.is_empty()
            || self.topic.len() > 249
            || !self
                .topic
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        {
            out.push(format!(
                "topic {:?} is not a Kafka topic name: 1-249 of A-Z a-z 0-9 . _ -",
                self.topic
            ));
        }
        if self.bucket.len() < 3
            || self.bucket.len() > 63
            || !self.bucket.chars().all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-')
            })
        {
            out.push(format!(
                "bucket {:?} is not a bucket name: 3-63 of a-z 0-9 . _ -",
                self.bucket
            ));
        }
        check_prefix(&self.prefix, &mut out);
        if self.range_size.get() > MAX_RANGE_SIZE {
            out.push(format!(
                "range_size {} is above {MAX_RANGE_SIZE}: a range is held in memory whole",
                self.range_size
            ));
        }
        if self.max_file_bytes.get() < MIN_FILE_BYTES {
            out.push(format!(
                "max_file_bytes {} is below {MIN_FILE_BYTES} (1 MiB)",
                self.max_file_bytes
            ));
        }
        for (name, ms) in [("idle_ms", self.idle_ms), ("max_age_ms", self.max_age_ms)] {
            if ms < MIN_TIMER_MS {
                out.push(format!("{name} {ms} is below {MIN_TIMER_MS}"));
            }
        }
        out
    }

    /// Apply a PATCH body. Only `idle_ms`, `max_age_ms` and `state` may change;
    /// an immutable field is accepted only with its current value.
    ///
    /// # Errors
    ///
    /// Every rejected field, with the reason.
    pub fn patched(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, Vec<String>> {
        let current = serde_json::to_value(self).unwrap_or_default();
        let mut next = self.clone();
        let mut problems = Vec::new();
        for (key, value) in patch {
            match key.as_str() {
                "idle_ms" | "max_age_ms" => match value.as_u64() {
                    Some(ms) if key == "idle_ms" => next.idle_ms = ms,
                    Some(ms) => next.max_age_ms = ms,
                    None => problems.push(format!("{key} must be a non-negative integer")),
                },
                "state" => match serde_json::from_value(value.clone()) {
                    Ok(state) => next.state = state,
                    Err(_) => problems.push("state must be \"active\" or \"paused\"".to_owned()),
                },
                k if IMMUTABLE.contains(&k) => {
                    if current.get(k) != Some(value) {
                        problems.push(format!(
                            "{k} cannot change after creation: it decides object names or \
                             contents, so changing it would duplicate or rewrite staged \
                             ranges. Create a new consumer instead"
                        ));
                    }
                }
                other => problems.push(format!("unknown field {other:?}")),
            }
        }
        problems.extend(next.problems());
        if problems.is_empty() {
            Ok(next)
        } else {
            Err(problems)
        }
    }
}

fn check_id(id: &str, out: &mut Vec<String>) {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        && !id.starts_with('-')
        && !id.ends_with('-');
    if !ok {
        out.push(format!(
            "id {id:?} must be 1-64 of a-z 0-9 -, not starting or ending with -"
        ));
    }
}

fn check_prefix(prefix: &str, out: &mut Vec<String>) {
    let segments_ok = prefix.split('/').all(|seg| {
        !seg.is_empty()
            && seg != "."
            && seg != ".."
            // A segment like `dt=…` would read as a time folder.
            && !seg.contains('=')
            && seg
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    });
    if prefix.is_empty() || prefix.len() > 512 || !segments_ok {
        out.push(format!(
            "prefix {prefix:?} must be /-separated segments of A-Z a-z 0-9 . _ -, with no \
             empty, '.', '..' or '=' segments, and no leading or trailing /"
        ));
    }
}

/// The seed definitions: one per contract topic, named after it.
#[must_use]
pub fn seeds(topics: &[&str], defaults: &Defaults) -> Vec<ConsumerDef> {
    topics
        .iter()
        .map(|topic| {
            NewConsumer {
                id: seed_id(topic),
                topic: (*topic).to_owned(),
                bucket: None,
                prefix: None,
                schema: Some(SchemaMode::Envelope),
                range_size: None,
                granularity: None,
                max_file_bytes: None,
                max_age_ms: None,
                idle_ms: None,
                state: None,
            }
            .into_def(defaults)
        })
        .collect()
}

/// A consumer id derived from a topic name: lowercase, with anything outside
/// `a-z 0-9 -` replaced by `-`.
fn seed_id(topic: &str) -> String {
    let id: String = topic
        .chars()
        .map(|c| {
            let c = c.to_ascii_lowercase();
            if c.is_ascii_lowercase() || c.is_ascii_digit() {
                c
            } else {
                '-'
            }
        })
        .collect();
    id.trim_matches('-').to_owned()
}

/// Serialise through `Display` and `FromStr`, so `granularity` is `"5m"` and
/// `schema` is `"raw"` in JSON.
mod as_text {
    use super::{FromStr, fmt};
    use serde::{Deserialize as _, Deserializer, Serializer, de::Error as _};

    pub fn serialize<T: fmt::Display, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }

    pub fn deserialize<'de, T, D>(d: D) -> Result<T, D::Error>
    where
        T: FromStr<Err = String>,
        D: Deserializer<'de>,
    {
        String::deserialize(d)?.parse().map_err(D::Error::custom)
    }
}

mod opt_text {
    use super::FromStr;
    use serde::{Deserialize as _, Deserializer, de::Error as _};

    pub fn deserialize<'de, T, D>(d: D) -> Result<Option<T>, D::Error>
    where
        T: FromStr<Err = String>,
        D: Deserializer<'de>,
    {
        Option::<String>::deserialize(d)?
            .map(|s| s.parse().map_err(D::Error::custom))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Defaults {
        Defaults {
            bucket: "pulse-staging-local".to_owned(),
            range_size: NonZeroU64::new(10_000).unwrap(),
            max_file_bytes: crate::pipeline::DEFAULT_MAX_FILE_BYTES,
            max_age_ms: 300_000,
            idle_ms: 30_000,
        }
    }

    fn new(json: &str) -> ConsumerDef {
        serde_json::from_str::<NewConsumer>(json)
            .unwrap()
            .into_def(&defaults())
    }

    fn patch(json: &str) -> serde_json::Map<String, serde_json::Value> {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn a_minimal_request_gets_every_default() {
        let d = new(r#"{"id": "orders", "topic": "orders.v1"}"#);
        assert_eq!(d.prefix, "orders.v1", "the prefix defaults to the topic");
        assert_eq!(d.bucket, "pulse-staging-local");
        assert_eq!(d.schema, SchemaMode::Envelope);
        assert_eq!(d.granularity, Granularity::DAY);
        assert_eq!(d.max_file_bytes.get(), 128 * 1024 * 1024);
        assert_eq!(d.state, ConsumerState::Active);
        assert_eq!(d.group(), "pulse-ingestor-orders");
        assert!(d.problems().is_empty(), "{:?}", d.problems());
    }

    #[test]
    fn the_stored_form_round_trips_with_text_fields() {
        let d = new(r#"{"id": "a", "topic": "t", "schema": "raw", "granularity": "5m"}"#);
        let json = serde_json::to_value(&d).unwrap();
        assert_eq!(json["schema"], "raw");
        assert_eq!(json["granularity"], "5m");
        assert_eq!(serde_json::from_value::<ConsumerDef>(json).unwrap(), d);
    }

    #[test]
    fn a_stored_definition_with_an_unknown_field_still_loads() {
        let mut json = serde_json::to_value(new(r#"{"id": "a", "topic": "t"}"#)).unwrap();
        json["added_later"] = serde_json::json!(true);
        assert!(serde_json::from_value::<ConsumerDef>(json).is_ok());
    }

    #[test]
    fn a_create_request_with_an_unknown_field_is_rejected() {
        let err =
            serde_json::from_str::<NewConsumer>(r#"{"id": "a", "topic": "t", "range_sise": 5}"#)
                .unwrap_err();
        assert!(err.to_string().contains("range_sise"));
    }

    #[test]
    fn bad_values_are_all_reported() {
        let d = new(
            r#"{"id": "Bad_Id", "topic": "a topic", "bucket": "B", "prefix": "/x/../dt=1",
                "range_size": 20000000, "max_file_bytes": 10, "idle_ms": 5, "max_age_ms": 0}"#,
        );
        let p = d.problems();
        for word in [
            "id",
            "topic",
            "bucket",
            "prefix",
            "range_size",
            "max_file_bytes",
            "idle_ms",
            "max_age_ms",
        ] {
            assert!(p.iter().any(|m| m.starts_with(word)), "{word} not in {p:?}");
        }
    }

    #[test]
    fn a_patch_changes_only_mutable_fields() {
        let d = new(r#"{"id": "a", "topic": "t"}"#);
        let next = d
            .patched(&patch(
                r#"{"idle_ms": 5000, "max_age_ms": 60000, "state": "paused"}"#,
            ))
            .unwrap();
        assert_eq!((next.idle_ms, next.max_age_ms), (5_000, 60_000));
        assert_eq!(next.state, ConsumerState::Paused);

        let errs = d
            .patched(&patch(r#"{"topic": "other", "range_size": 5}"#))
            .unwrap_err();
        assert_eq!(errs.len(), 2, "{errs:?}");
        assert!(
            errs.iter()
                .all(|e| e.contains("cannot change after creation"))
        );
    }

    #[test]
    fn a_patch_may_repeat_an_immutable_field_unchanged() {
        // A UI that sends back the whole object must not be refused for it.
        let d = new(r#"{"id": "a", "topic": "t", "granularity": "hour"}"#);
        let body = serde_json::to_value(&d).unwrap();
        let mut whole = body.as_object().unwrap().clone();
        whole.insert("idle_ms".to_owned(), serde_json::json!(2_000));
        assert_eq!(d.patched(&whole).unwrap().idle_ms, 2_000);
    }

    #[test]
    fn a_patch_rejects_unknown_fields_and_invalid_values() {
        let d = new(r#"{"id": "a", "topic": "t"}"#);
        let errs = d
            .patched(&patch(r#"{"colour": 1, "state": "gone", "idle_ms": 10}"#))
            .unwrap_err();
        assert_eq!(errs.len(), 3, "{errs:?}");
    }

    #[test]
    fn seeds_are_envelope_consumers_named_after_their_topics() {
        let s = seeds(&["ingestion-events", "Odd_Topic.v2"], &defaults());
        assert_eq!(s[0].id, "ingestion-events");
        assert_eq!(
            s[0].prefix, "ingestion-events",
            "object paths are unchanged"
        );
        assert_eq!(s[0].schema, SchemaMode::Envelope);
        assert_eq!(s[1].id, "odd-topic-v2");
        assert!(s.iter().all(|d| d.problems().is_empty()));
    }

    #[test]
    fn the_batch_policy_carries_every_naming_field() {
        let d =
            new(r#"{"id": "a", "topic": "t", "prefix": "p/q", "schema": "raw", "range_size": 7}"#);
        let b = d.batch_policy();
        assert_eq!(b.prefix.as_deref(), Some("p/q"));
        assert_eq!(b.schema, SchemaMode::Raw);
        assert_eq!(b.range_size.get(), 7);
        assert_eq!(b.max_file_bytes, d.max_file_bytes);
    }
}
