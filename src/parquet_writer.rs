//! Turning a batch of consumed records into Parquet bytes.
//!
//! # Two layouts, one set of Kafka columns
//!
//! [`SchemaMode::Envelope`] writes the gateway envelope's fields;
//! [`SchemaMode::Raw`] writes the value as-is (see [`crate::encoding`]). Both
//! end with the same Kafka columns, identical in name, type and nullability, so
//! a reader can trace any row in staging back to its offset without knowing
//! which mode wrote it:
//!
//! `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`,
//! `kafka_key` (binary), `kafka_headers` (JSON text), `ingested_at`.
//!
//! # The schema is a cross-repo contract
//!
//! The silver worker and the transformation scripts read these files. Adding a nullable column is safe;
//! renaming, retyping or removing one is a breaking change for every reader of
//! the staging bucket, and staging objects are overwritten in place rather than
//! versioned — so a schema change applies retroactively to anything re-uploaded
//! afterwards. Treat [`schema`] the way you would a published API.
//!
//! # Payloads are strings, deliberately
//!
//! `payload` and `event_header` land as JSON *text*, not as Parquet structs.
//! The payload has no fixed schema across product teams, and inferring one per
//! batch would produce files whose schema depends on which events happened to
//! be in them — unreadable as a single table. Text keeps every file identical
//! in shape; the silver worker projects what it needs.
//!
//! # Malformed records are written, not dropped
//!
//! A record that failed to parse still becomes a row, flagged by `malformed`
//! with the parser's complaint in `malformed_reason` and its Kafka coordinates
//! intact. Dropping it would make staging quietly disagree with the topic, and
//! the offsets would be the only evidence — by then long since committed. A
//! visible bad row is worth more than a silent gap.
//!
//! # `received_at` may be null
//!
//! The gateway promises UTC RFC3339. If a value does not parse, the row is kept
//! with a null timestamp rather than discarded: the payload is still the
//! valuable part, and a null is a question a downstream query can ask about.

use std::sync::Arc;

use anyhow::bail;
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::encoding::{encode_payload, headers_json};
use crate::envelope::{ParsedRecord, RecordBody, RecordMeta, SchemaMode};

const UTC: &str = "UTC";

/// The file schema for `mode`. See the module docs before changing either.
#[must_use]
pub fn schema(mode: SchemaMode) -> Arc<Schema> {
    match mode {
        SchemaMode::Envelope => envelope_schema(),
        SchemaMode::Raw => raw_schema(),
    }
}

fn utc(unit: TimeUnit) -> DataType {
    DataType::Timestamp(unit, Some(UTC.into()))
}

/// The Kafka columns both layouts carry, in this order. Written by
/// [`KafkaColumns`], which must append in the same order.
fn kafka_fields() -> [Field; 7] {
    [
        Field::new("kafka_topic", DataType::Utf8, false),
        Field::new("kafka_partition", DataType::Int32, false),
        Field::new("kafka_offset", DataType::Int64, false),
        Field::new("kafka_timestamp", utc(TimeUnit::Millisecond), true),
        Field::new("kafka_key", DataType::Binary, true),
        Field::new("kafka_headers", DataType::Utf8, true),
        Field::new("ingested_at", utc(TimeUnit::Microsecond), false),
    ]
}

fn envelope_schema() -> Arc<Schema> {
    let kafka = kafka_fields();
    let [topic, partition, offset, timestamp, key, headers, ingested] = kafka;
    // The first fourteen columns predate raw mode and keep their positions;
    // `kafka_key` and `kafka_headers` were appended, which is the safe way to
    // add a column for a reader that goes by position.
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, true),
        Field::new("gateway_id", DataType::Utf8, true),
        Field::new("received_at", utc(TimeUnit::Microsecond), true),
        Field::new("retry_count", DataType::Int32, true),
        Field::new("stream_name", DataType::Utf8, true),
        Field::new("event_header", DataType::Utf8, true),
        Field::new("payload", DataType::Utf8, true),
        topic,
        partition,
        offset,
        timestamp,
        ingested,
        Field::new("malformed", DataType::Boolean, false),
        Field::new("malformed_reason", DataType::Utf8, true),
        key,
        headers,
    ]))
}

fn raw_schema() -> Arc<Schema> {
    let mut fields = vec![
        // Null only for a tombstone; `payload_encoding` is then "null".
        Field::new("payload", DataType::Utf8, true),
        Field::new("payload_encoding", DataType::Utf8, false),
    ];
    fields.extend(kafka_fields());
    Arc::new(Schema::new(fields))
}

/// Builders for the Kafka columns, shared by both layouts.
struct KafkaColumns {
    topic: StringBuilder,
    partition: Int32Builder,
    offset: Int64Builder,
    timestamp: TimestampMillisecondBuilder,
    key: BinaryBuilder,
    headers: StringBuilder,
    ingested: TimestampMicrosecondBuilder,
    ingested_us: i64,
}

/// The finished Kafka columns, in [`kafka_fields`] order.
struct KafkaArrays {
    topic: ArrayRef,
    partition: ArrayRef,
    offset: ArrayRef,
    timestamp: ArrayRef,
    key: ArrayRef,
    headers: ArrayRef,
    ingested: ArrayRef,
}

impl KafkaColumns {
    fn with_capacity(n: usize, ingested_at: DateTime<Utc>) -> Self {
        Self {
            topic: StringBuilder::with_capacity(n, n * 16),
            partition: Int32Builder::with_capacity(n),
            offset: Int64Builder::with_capacity(n),
            timestamp: TimestampMillisecondBuilder::with_capacity(n),
            key: BinaryBuilder::with_capacity(n, n * 16),
            headers: StringBuilder::with_capacity(n, n * 16),
            ingested: TimestampMicrosecondBuilder::with_capacity(n),
            ingested_us: ingested_at.timestamp_micros(),
        }
    }

    fn append(&mut self, meta: &RecordMeta) {
        self.topic.append_value(&meta.topic);
        self.partition.append_value(meta.partition);
        self.offset.append_value(offset_to_i64(meta.offset));
        self.timestamp.append_option(meta.timestamp_ms);
        self.key.append_option(meta.key.as_deref());
        self.headers.append_option(headers_json(&meta.headers));
        self.ingested.append_value(self.ingested_us);
    }

    fn finish(mut self) -> KafkaArrays {
        KafkaArrays {
            topic: Arc::new(self.topic.finish()),
            partition: Arc::new(self.partition.finish()),
            offset: Arc::new(self.offset.finish()),
            timestamp: Arc::new(self.timestamp.finish().with_timezone(UTC)),
            key: Arc::new(self.key.finish()),
            headers: Arc::new(self.headers.finish()),
            ingested: Arc::new(self.ingested.finish().with_timezone(UTC)),
        }
    }
}

/// Serialise records to a self-contained Parquet file in memory.
///
/// In memory because the upload needs the whole object anyway: GCS single-shot
/// uploads want a known length, and a batch is bounded by `BATCH_OFFSET_RANGE`
/// rather than by however long the process has been running.
///
/// # Errors
///
/// Propagates arrow/parquet encoding failures, which in practice mean a bug in
/// this module rather than bad input — malformed input is representable. A
/// record decoded for the other mode is also an error: a consumer has one
/// mode, so that too is a bug.
pub fn write_batch(
    records: &[ParsedRecord],
    mode: SchemaMode,
    ingested_at: DateTime<Utc>,
) -> anyhow::Result<Vec<u8>> {
    let batch = match mode {
        SchemaMode::Envelope => to_record_batch(records, ingested_at)?,
        SchemaMode::Raw => to_raw_batch(records, ingested_at)?,
    };

    let props = WriterProperties::builder()
        // zstd(3): staging objects are written once and read a few times, so
        // size on the wire matters more than the last few percent of write
        // speed. Snappy would be the choice if this were hot-path storage.
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();

    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(buf)
}

fn to_record_batch(
    records: &[ParsedRecord],
    ingested_at: DateTime<Utc>,
) -> anyhow::Result<RecordBatch> {
    let n = records.len();

    let mut event_id = StringBuilder::with_capacity(n, n * 16);
    let mut gateway_id = StringBuilder::with_capacity(n, n * 8);
    let mut received_at = TimestampMicrosecondBuilder::with_capacity(n);
    let mut retry_count = Int32Builder::with_capacity(n);
    let mut stream_name = StringBuilder::with_capacity(n, n * 16);
    let mut event_header = StringBuilder::with_capacity(n, n * 32);
    let mut payload = StringBuilder::with_capacity(n, n * 64);
    let mut kafka = KafkaColumns::with_capacity(n, ingested_at);
    let mut malformed = BooleanBuilder::with_capacity(n);
    let mut malformed_reason = StringBuilder::with_capacity(n, n * 16);

    for r in records {
        kafka.append(&r.meta);

        match &r.body {
            RecordBody::Parsed(e) => {
                malformed.append_value(false);
                malformed_reason.append_null();

                event_id.append_value(&e.event_id);
                gateway_id.append_value(&e.gateway_id);
                received_at.append_option(parse_rfc3339_micros(&e.received_at));
                retry_count.append_value(e.retry_count);
                stream_name.append_option(e.stream_name.as_deref());
                event_header.append_option(e.event_header.as_ref().map(ToString::to_string));
                payload.append_value(e.payload.to_string());
            }
            RecordBody::Malformed { reason } => {
                malformed.append_value(true);
                malformed_reason.append_value(reason);

                event_id.append_null();
                gateway_id.append_null();
                received_at.append_null();
                retry_count.append_null();
                stream_name.append_null();
                event_header.append_null();
                payload.append_null();
            }
            RecordBody::Raw(_) => bail!(
                "offset {} was decoded as raw in an envelope-mode batch",
                r.meta.offset
            ),
        }
    }

    let k = kafka.finish();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(event_id.finish()),
        Arc::new(gateway_id.finish()),
        Arc::new(received_at.finish().with_timezone(UTC)),
        Arc::new(retry_count.finish()),
        Arc::new(stream_name.finish()),
        Arc::new(event_header.finish()),
        Arc::new(payload.finish()),
        k.topic,
        k.partition,
        k.offset,
        k.timestamp,
        k.ingested,
        Arc::new(malformed.finish()),
        Arc::new(malformed_reason.finish()),
        k.key,
        k.headers,
    ];

    Ok(RecordBatch::try_new(envelope_schema(), columns)?)
}

fn to_raw_batch(
    records: &[ParsedRecord],
    ingested_at: DateTime<Utc>,
) -> anyhow::Result<RecordBatch> {
    let n = records.len();
    let value_bytes: usize = records
        .iter()
        .map(|r| match &r.body {
            RecordBody::Raw(v) => v.as_ref().map_or(0, Vec::len),
            _ => 0,
        })
        .sum();

    let mut payload = StringBuilder::with_capacity(n, value_bytes);
    let mut encoding = StringBuilder::with_capacity(n, n * 6);
    let mut kafka = KafkaColumns::with_capacity(n, ingested_at);

    for r in records {
        let RecordBody::Raw(value) = &r.body else {
            bail!(
                "offset {} was decoded as an envelope in a raw-mode batch",
                r.meta.offset
            );
        };
        let (text, enc) = encode_payload(value.as_deref());
        payload.append_option(text);
        encoding.append_value(enc);
        kafka.append(&r.meta);
    }

    let k = kafka.finish();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(payload.finish()),
        Arc::new(encoding.finish()),
        k.topic,
        k.partition,
        k.offset,
        k.timestamp,
        k.key,
        k.headers,
        k.ingested,
    ];

    Ok(RecordBatch::try_new(raw_schema(), columns)?)
}

/// Kafka offsets are `i64` on the wire; ours are `u64` because a negative
/// offset is not a thing. Saturate rather than wrap — an offset above
/// `i64::MAX` is unreachable in practice, and a wrapped negative offset would
/// silently corrupt provenance.
fn offset_to_i64(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

fn parse_rfc3339_micros(s: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.with_timezone(&Utc).timestamp_micros())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::{Envelope, Header};
    // `is_null` and friends live on the Array trait, not the concrete arrays.
    use arrow::array::Array;

    fn parsed(offset: u64, event_id: &str) -> ParsedRecord {
        ParsedRecord {
            meta: RecordMeta {
                topic: "ingestion-events".to_owned(),
                partition: 2,
                offset,
                timestamp_ms: Some(1_760_000_000_000),
                key: Some(b"k-1".to_vec()),
                headers: vec![Header {
                    name: "trace".to_owned(),
                    value: Some(b"abc".to_vec()),
                }],
                value_bytes: 0,
            },
            body: RecordBody::Parsed(Box::new(Envelope {
                event_id: event_id.to_owned(),
                gateway_id: "gw-1".to_owned(),
                received_at: "2026-09-14T10:00:00Z".to_owned(),
                retry_count: 1,
                stream_name: Some("ingestion-events".to_owned()),
                event_header: Some(serde_json::json!({"sub": "u1"})),
                payload: serde_json::json!({"kind": "click"}),
            })),
        }
    }

    fn malformed(offset: u64) -> ParsedRecord {
        ParsedRecord {
            meta: RecordMeta {
                topic: "ingestion-events".to_owned(),
                partition: 2,
                offset,
                timestamp_ms: None,
                key: None,
                headers: Vec::new(),
                value_bytes: 0,
            },
            body: RecordBody::Malformed {
                reason: "expected value at line 1".to_owned(),
            },
        }
    }

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-09-14T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn writes_a_readable_parquet_file() {
        let bytes = write_batch(
            &[parsed(0, "a"), parsed(1, "b")],
            SchemaMode::Envelope,
            now(),
        )
        .unwrap();
        // Parquet's magic number, both ends. Cheap proof we produced a real
        // file rather than a buffer that happens to be non-empty.
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    }

    #[test]
    fn schema_has_every_contract_column() {
        let s = schema(SchemaMode::Envelope);
        let names: Vec<&str> = s.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            vec![
                "event_id",
                "gateway_id",
                "received_at",
                "retry_count",
                "stream_name",
                "event_header",
                "payload",
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
                "ingested_at",
                "malformed",
                "malformed_reason",
                "kafka_key",
                "kafka_headers",
            ]
        );
    }

    #[test]
    fn provenance_columns_are_non_nullable() {
        // A row with no traceable origin is worse than no row.
        let s = schema(SchemaMode::Envelope);
        for name in [
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "malformed",
        ] {
            let f = s.field_with_name(name).unwrap();
            assert!(!f.is_nullable(), "{name} must be non-nullable");
        }
    }

    #[test]
    fn a_malformed_record_becomes_a_flagged_row_not_a_gap() {
        let batch =
            to_record_batch(&[parsed(0, "a"), malformed(1), parsed(2, "c")], now()).unwrap();
        assert_eq!(batch.num_rows(), 3, "the bad offset must still be a row");

        let flags = batch
            .column_by_name("malformed")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        assert!(!flags.value(0));
        assert!(flags.value(1));
        assert!(!flags.value(2));

        let offsets = batch
            .column_by_name("kafka_offset")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(offsets.value(1), 1, "provenance survives a parse failure");
    }

    #[test]
    fn payload_and_header_are_json_text() {
        let batch = to_record_batch(&[parsed(0, "a")], now()).unwrap();
        let payload = batch
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(payload.value(0), r#"{"kind":"click"}"#);

        let header = batch
            .column_by_name("event_header")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(header.value(0), r#"{"sub":"u1"}"#);
    }

    #[test]
    fn an_unparseable_received_at_nulls_the_column_and_keeps_the_row() {
        let mut r = parsed(0, "a");
        if let RecordBody::Parsed(e) = &mut r.body {
            e.received_at = "not a timestamp".to_owned();
        }
        let batch = to_record_batch(&[r], now()).unwrap();
        assert_eq!(batch.num_rows(), 1);

        let ts = batch
            .column_by_name("received_at")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap();
        assert!(ts.is_null(0));

        // ...and the payload is still there, which is the point.
        let payload = batch
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert!(!payload.is_null(0));
    }

    #[test]
    fn an_empty_batch_is_still_a_valid_file() {
        let bytes = write_batch(&[], SchemaMode::Envelope, now()).unwrap();
        assert_eq!(&bytes[..4], b"PAR1");
    }

    #[test]
    fn offsets_above_i64_max_saturate_rather_than_going_negative() {
        assert_eq!(offset_to_i64(u64::MAX), i64::MAX);
        assert_eq!(offset_to_i64(42), 42);
    }

    fn raw(offset: u64, value: Option<&[u8]>) -> ParsedRecord {
        ParsedRecord {
            meta: RecordMeta {
                topic: "orders".to_owned(),
                partition: 1,
                offset,
                timestamp_ms: Some(1_000),
                key: Some(vec![0xff, 0x00]),
                headers: vec![
                    Header {
                        name: "t".to_owned(),
                        value: Some(b"1".to_vec()),
                    },
                    Header {
                        name: "t".to_owned(),
                        value: None,
                    },
                ],
                value_bytes: 0,
            },
            body: RecordBody::Raw(value.map(<[u8]>::to_vec)),
        }
    }

    fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let col = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        (0..col.len())
            .map(|i| (!col.is_null(i)).then(|| col.value(i).to_owned()))
            .collect()
    }

    #[test]
    fn both_layouts_carry_identical_kafka_columns() {
        let envelope = schema(SchemaMode::Envelope);
        let raw = schema(SchemaMode::Raw);
        for field in kafka_fields() {
            let name = field.name();
            assert_eq!(envelope.field_with_name(name).unwrap(), &field, "{name}");
            assert_eq!(raw.field_with_name(name).unwrap(), &field, "{name}");
        }
    }

    #[test]
    fn raw_columns_in_order() {
        let names: Vec<String> = schema(SchemaMode::Raw)
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(
            names,
            [
                "payload",
                "payload_encoding",
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
                "kafka_key",
                "kafka_headers",
                "ingested_at",
            ]
        );
    }

    #[test]
    fn raw_mode_stores_text_binary_and_tombstones() {
        let batch = to_raw_batch(
            &[
                raw(7, Some(b"a,b,c")),
                raw(8, Some(&[0xff, 0xfe])),
                raw(9, None),
            ],
            now(),
        )
        .unwrap();
        assert_eq!(batch.schema(), schema(SchemaMode::Raw));
        assert_eq!(
            strings(&batch, "payload"),
            [Some("a,b,c".to_owned()), Some("//4=".to_owned()), None]
        );
        assert_eq!(
            strings(&batch, "payload_encoding"),
            ["utf8", "base64", "null"].map(|s| Some(s.to_owned()))
        );
        assert_eq!(
            strings(&batch, "kafka_headers")[0].as_deref(),
            Some(r#"[["t","1"],["t",null]]"#)
        );
        let key = batch
            .column_by_name("kafka_key")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .unwrap();
        assert_eq!(key.value(0), &[0xff, 0x00], "the key is stored as bytes");
    }

    #[test]
    fn envelope_mode_carries_the_key_and_headers_too() {
        let batch = to_record_batch(&[parsed(0, "a"), malformed(1)], now()).unwrap();
        assert_eq!(
            strings(&batch, "kafka_headers"),
            [Some(r#"[["trace","abc"]]"#.to_owned()), None]
        );
        let key = batch
            .column_by_name("kafka_key")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .unwrap();
        assert_eq!(key.value(0), b"k-1");
        assert!(key.is_null(1));
    }

    #[test]
    fn a_record_decoded_for_the_other_mode_is_an_error() {
        assert!(write_batch(&[raw(0, Some(b"x"))], SchemaMode::Envelope, now()).is_err());
        assert!(write_batch(&[parsed(0, "a")], SchemaMode::Raw, now()).is_err());
        assert!(write_batch(&[malformed(0)], SchemaMode::Raw, now()).is_err());
    }

    #[test]
    fn a_raw_file_round_trips_through_parquet() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let bytes =
            write_batch(&[raw(0, Some(b"{}")), raw(1, None)], SchemaMode::Raw, now()).unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(strings(&batch, "payload"), [Some("{}".to_owned()), None]);
    }
}
