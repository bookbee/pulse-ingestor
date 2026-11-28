//! The wire envelope, and what a consumed Kafka record becomes in memory.
//!
//! # The envelope is the platform's, not ours
//!
//! `pulse-gateway` defines it (`model.EnrichedPayload`) and
//! `pulse-infra/docs/stack-contract.md` is the authority. Two fields are
//! optional for reasons that are easy to get wrong:
//!
//! - **`event_header` is present only for JWT-authenticated gateway requests.**
//!   API-key requests produce an envelope with no header at all. Treating it as
//!   required would reject every API-key event.
//! - `stream_name` carries the gateway's Redis destination. It is meaningless
//!   on the Kafka path but travels with the envelope, so it is preserved rather
//!   than dropped — staging keeps what it was given.
//!
//! # Payloads stay opaque
//!
//! `payload` and `event_header` are held as raw JSON text and written to
//! Parquet as strings. The payload has no fixed schema — shaping it is the
//! silver worker's job, and staging is a landing pad, not a model. Parsing it
//! here would mean this service needs a migration every time a product team
//! adds a field.
//!
//! # Two schema modes (D5)
//!
//! [`SchemaMode::Envelope`] parses the gateway's envelope, as above.
//! [`SchemaMode::Raw`] does not parse at all: the value is kept as bytes and
//! written as-is, for topics whose producers are not the gateway. Both modes
//! carry the same Kafka metadata ([`RecordMeta`]), key and headers included.
//!
//! # Malformed records do not stop the world
//!
//! A record that is not valid envelope JSON cannot be fixed by retrying, and a
//! consumer that dies on one poison message stops consuming the other 5
//! partitions too. [`ParsedRecord`] therefore models "this offset was
//! unreadable" as a value rather than an error: the offset still counts toward
//! the batch range (so commits stay contiguous) and the failure is counted and
//! logged.

use std::fmt;
use std::str::FromStr;

use serde::Deserialize;

/// How a consumer's records are decoded and laid out in Parquet.
///
/// Fixed for the life of a consumer, like its range size and granularity: the
/// mode decides the file schema, and an overwrite in place must never change
/// the schema of an object a reader may already have seen.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SchemaMode {
    /// Parse the gateway's envelope; an unparseable value is a flagged row.
    #[default]
    Envelope,
    /// Store the value as-is: text when it is UTF-8, otherwise base64, and
    /// null for a tombstone. Nothing is ever malformed.
    Raw,
}

impl SchemaMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Envelope => "envelope",
            Self::Raw => "raw",
        }
    }
}

impl fmt::Display for SchemaMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SchemaMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "envelope" => Ok(Self::Envelope),
            "raw" => Ok(Self::Raw),
            other => Err(format!("schema {other:?} is not one of envelope, raw")),
        }
    }
}

/// The JSON envelope as the gateway writes it.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Envelope {
    pub event_id: String,
    pub gateway_id: String,
    /// UTC RFC3339, as a string. Parsed at Parquet-write time, not here — see
    /// [`crate::parquet_writer`].
    pub received_at: String,
    #[serde(default)]
    pub retry_count: i32,
    #[serde(default)]
    pub stream_name: Option<String>,
    /// JWT-authenticated requests only. Kept as raw JSON.
    #[serde(default)]
    pub event_header: Option<serde_json::Value>,
    /// Arbitrary product payload. Kept as raw JSON.
    pub payload: serde_json::Value,
}

/// Where a record came from in Kafka.
///
/// Carried into Parquet so a row in staging can always be traced back to the
/// exact offset that produced it — which is what makes a re-upload auditable
/// rather than merely plausible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMeta {
    pub topic: String,
    pub partition: i32,
    pub offset: u64,
    /// Broker timestamp in milliseconds, when the broker supplied one.
    pub timestamp_ms: Option<i64>,
    /// The record key, as bytes. `None` when the producer set no key.
    pub key: Option<Vec<u8>>,
    /// Headers in broker order, duplicates kept.
    pub headers: Vec<Header>,
    /// Length of the Kafka value in bytes (0 for a tombstone). Feeds
    /// [`ParsedRecord::stored_bytes`].
    pub value_bytes: usize,
}

/// One Kafka header. A header may carry no value at all, which is not the
/// same as an empty one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: Option<Vec<u8>>,
}

/// A consumed record: either a parsed envelope, or a note that this offset
/// could not be parsed.
///
/// Both variants carry [`RecordMeta`], because both occupy an offset and an
/// unreadable offset must still advance the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRecord {
    pub meta: RecordMeta,
    pub body: RecordBody,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordBody {
    Parsed(Box<Envelope>),
    /// The raw bytes were not a valid envelope. Holds the parser's complaint,
    /// truncated — a 4MB unparseable blob should not become a 4MB log line.
    Malformed {
        reason: String,
    },
    /// [`SchemaMode::Raw`]: the value exactly as consumed. `None` is a
    /// tombstone.
    Raw(Option<Vec<u8>>),
}

impl ParsedRecord {
    /// Decode a raw Kafka value according to `mode`. Never fails.
    #[must_use]
    pub fn decode(mode: SchemaMode, meta: RecordMeta, payload: Option<&[u8]>) -> Self {
        match mode {
            SchemaMode::Envelope => Self::parse(meta, payload),
            SchemaMode::Raw => Self {
                meta,
                body: RecordBody::Raw(payload.map(<[u8]>::to_vec)),
            },
        }
    }

    /// Parse a raw Kafka payload into a record.
    ///
    /// Never fails: unparseable input becomes [`RecordBody::Malformed`].
    #[must_use]
    pub fn parse(meta: RecordMeta, payload: Option<&[u8]>) -> Self {
        let body = match payload {
            None => RecordBody::Malformed {
                reason: "record has no payload (tombstone?)".to_owned(),
            },
            Some(bytes) => match serde_json::from_slice::<Envelope>(bytes) {
                Ok(env) => RecordBody::Parsed(Box::new(env)),
                Err(e) => RecordBody::Malformed {
                    reason: truncate(&e.to_string(), 200),
                },
            },
        };
        Self { meta, body }
    }

    /// Roughly how many bytes this record adds to a file, before compression.
    ///
    /// Used to split a range into parts by size. It is computed only from what
    /// was consumed, never from the encoder, so the same records always give
    /// the same estimate and the same parts: a re-read range splits exactly as
    /// it did before, and every part is overwritten in place.
    #[must_use]
    pub fn stored_bytes(&self) -> u64 {
        /// Fixed columns: offsets, timestamps, flags, and per-value overhead.
        const ROW_OVERHEAD: usize = 64;
        let m = &self.meta;
        let headers: usize = m
            .headers
            .iter()
            .map(|h| h.name.len() + h.value.as_ref().map_or(0, Vec::len) + 8)
            .sum();
        let body = match &self.body {
            RecordBody::Malformed { reason } => reason.len(),
            RecordBody::Parsed(_) | RecordBody::Raw(_) => m.value_bytes,
        };
        let total =
            ROW_OVERHEAD + m.topic.len() + m.key.as_ref().map_or(0, Vec::len) + headers + body;
        u64::try_from(total).unwrap_or(u64::MAX)
    }

    #[must_use]
    pub const fn is_malformed(&self) -> bool {
        matches!(self.body, RecordBody::Malformed { .. })
    }

    #[must_use]
    pub const fn envelope(&self) -> Option<&Envelope> {
        match &self.body {
            RecordBody::Parsed(e) => Some(e),
            RecordBody::Malformed { .. } | RecordBody::Raw(_) => None,
        }
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut cut = max;
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}…", &s[..cut])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta() -> RecordMeta {
        RecordMeta {
            topic: "ingestion-events".to_owned(),
            partition: 0,
            offset: 7,
            timestamp_ms: Some(1_760_000_000_000),
            key: None,
            headers: Vec::new(),
            value_bytes: 0,
        }
    }

    const JWT_ENVELOPE: &str = r#"{
        "event_id": "evt-1",
        "gateway_id": "gw-1",
        "received_at": "2026-09-14T10:00:00Z",
        "retry_count": 0,
        "stream_name": "ingestion-events",
        "event_header": {"sub": "user-1"},
        "payload": {"kind": "click", "n": 3}
    }"#;

    // An API-key request produces no event_header at all — not null, absent.
    const API_KEY_ENVELOPE: &str = r#"{
        "event_id": "evt-2",
        "gateway_id": "gw-1",
        "received_at": "2026-09-14T10:00:01Z",
        "retry_count": 0,
        "payload": {"kind": "view"}
    }"#;

    #[test]
    fn parses_a_jwt_envelope_with_its_header() {
        let r = ParsedRecord::parse(meta(), Some(JWT_ENVELOPE.as_bytes()));
        let e = r.envelope().expect("should parse");
        assert_eq!(e.event_id, "evt-1");
        assert!(e.event_header.is_some());
        assert_eq!(e.stream_name.as_deref(), Some("ingestion-events"));
    }

    #[test]
    fn absent_event_header_is_not_an_error() {
        // The API-key path is the majority case; rejecting it would drop most
        // of the traffic on the floor.
        let r = ParsedRecord::parse(meta(), Some(API_KEY_ENVELOPE.as_bytes()));
        let e = r.envelope().expect("should parse");
        assert!(e.event_header.is_none());
        assert!(e.stream_name.is_none());
        assert_eq!(e.retry_count, 0);
    }

    #[test]
    fn payload_is_preserved_verbatim_not_interpreted() {
        let r = ParsedRecord::parse(meta(), Some(JWT_ENVELOPE.as_bytes()));
        let e = r.envelope().unwrap();
        assert_eq!(e.payload["kind"], "click");
        assert_eq!(e.payload["n"], 3);
    }

    #[test]
    fn garbage_becomes_malformed_rather_than_an_error() {
        let r = ParsedRecord::parse(meta(), Some(b"{not json"));
        assert!(r.is_malformed());
        assert!(r.envelope().is_none());
        // The offset survives, so the batch can still advance past it.
        assert_eq!(r.meta.offset, 7);
    }

    #[test]
    fn a_valid_json_document_that_is_not_an_envelope_is_malformed() {
        let r = ParsedRecord::parse(meta(), Some(br#"{"hello":"world"}"#));
        assert!(r.is_malformed());
    }

    #[test]
    fn a_tombstone_is_malformed_not_a_panic() {
        let r = ParsedRecord::parse(meta(), None);
        assert!(r.is_malformed());
    }

    #[test]
    fn malformed_reason_is_truncated_so_logs_stay_readable() {
        let huge = format!(r#"{{"payload": "{}"#, "x".repeat(10_000));
        let r = ParsedRecord::parse(meta(), Some(huge.as_bytes()));
        match r.body {
            RecordBody::Malformed { reason } => assert!(reason.chars().count() <= 201),
            RecordBody::Parsed(_) | RecordBody::Raw(_) => panic!("should not parse"),
        }
    }

    #[test]
    fn raw_mode_keeps_any_value_and_is_never_malformed() {
        for value in [
            Some(&b"{not json"[..]),
            Some(&[0xff, 0x00][..]),
            Some(&b""[..]),
            None,
        ] {
            let r = ParsedRecord::decode(SchemaMode::Raw, meta(), value);
            assert!(!r.is_malformed());
            assert!(r.envelope().is_none());
            assert_eq!(r.body, RecordBody::Raw(value.map(<[u8]>::to_vec)));
        }
    }

    #[test]
    fn envelope_mode_decodes_as_parse_does() {
        let r = ParsedRecord::decode(SchemaMode::Envelope, meta(), Some(JWT_ENVELOPE.as_bytes()));
        assert_eq!(
            r,
            ParsedRecord::parse(meta(), Some(JWT_ENVELOPE.as_bytes()))
        );
    }

    #[test]
    fn schema_modes_parse_and_print() {
        assert_eq!(" RAW ".parse::<SchemaMode>(), Ok(SchemaMode::Raw));
        assert_eq!("envelope".parse::<SchemaMode>(), Ok(SchemaMode::Envelope));
        assert!("avro".parse::<SchemaMode>().is_err());
        assert_eq!(SchemaMode::Raw.to_string(), "raw");
        assert_eq!(SchemaMode::default(), SchemaMode::Envelope);
    }
}
