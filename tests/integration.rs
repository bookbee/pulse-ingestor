//! End-to-end verification against the real `pulse-infra` stack.
//!
//! Run with the stack up (`cd ../pulse-infra && make up PROFILE=core`) and the
//! `integration` feature enabled. Without that feature the file compiles to
//! nothing, so `cargo test` stays fast and offline.
//!
//! # What this proves that the unit tests cannot
//!
//! [`pulse_ingestor::pipeline`] tests the rules against fakes. This drives the
//! same code through a real 3-broker cluster and a real GCS emulator:
//! subscription against a broker with auto-topic-creation off, librdkafka's
//! rebalance callback, a genuine `commit` round-trip, a Parquet file that
//! survives HTTP transport, and object names that survive percent-encoding.
//!
//! # What it still cannot prove
//!
//! Nothing about GCS **auth** — the emulator has no IAM and serves plain HTTP.
//! See `pulse-infra/docs/divergences.md`. A green run here is not a deployable
//! artifact.
//!
//! # Why it creates its own topics
//!
//! The gateway has no Kafka producer yet, so nothing else fills the contract
//! topics — but reusing them would make assertions depend on whatever previous
//! runs left behind. Each run creates three throwaway topics, uses them, and
//! deletes them, so offsets start at 0 and the expected object names are exact.

#![cfg(feature = "integration")]
// Test code throughout: clippy's test exemption covers `#[test]` functions
// only, not the helpers in this file, and a failed setup step should panic.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::Consumer;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::TopicPartitionList;

use pulse_ingestor::batching::{BatchRange, Folder, Granularity, ObjectName};
use pulse_ingestor::config::Topics;
use pulse_ingestor::envelope::SchemaMode;
use pulse_ingestor::kafka::{self, KafkaCommitter, KafkaConnection};
use pulse_ingestor::kafka_security::KafkaSecurity;
use pulse_ingestor::observe::{Heartbeat, Metrics};
use pulse_ingestor::pipeline::{BatchPolicy, DEFAULT_MAX_FILE_BYTES, Pipeline, RetryPolicy};
use pulse_ingestor::sink::{GcsSink, PutOutcome, Sink, Upload};

/// In-network addresses: the test runs as a container on the `pulse-infra`
/// network. Override for a host-side run.
fn brokers() -> String {
    std::env::var("KAFKA_BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| "kafka-1:9092,kafka-2:9092,kafka-3:9092".to_owned())
}

fn gcs_host() -> String {
    std::env::var("STORAGE_EMULATOR_HOST").unwrap_or_else(|_| "fake-gcs:4443".to_owned())
}

const BUCKET: &str = "pulse-staging-local";

/// Small on purpose: a range of 5 means two complete batches from ten records,
/// so the test exercises completion twice rather than relying on the idle path.
const RANGE: u64 = 5;
const RECORDS: u64 = 10;

const DAY_MS: i64 = 86_400_000;

/// The Kafka timestamp every test record is produced with: 01:00 UTC three
/// days ago.
///
/// Never today, so a pass proves the `dt=` folder comes from the record and not
/// from the clock. Not much older either: time-based retention reads record
/// timestamps, so a months-old timestamp could have the broker delete the test
/// data before it is consumed.
fn produced_at_ms() -> i64 {
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    (now / DAY_MS - 3) * DAY_MS + 3_600_000
}

/// The `dt=` folder [`produced_at_ms`] maps to.
fn produced_date() -> String {
    chrono::DateTime::from_timestamp_millis(produced_at_ms())
        .unwrap()
        .format("%Y-%m-%d")
        .to_string()
}

/// Route the service's logs to the test output. `RUST_LOG` filters as usual;
/// output shows for failing tests, or for all with `--nocapture`.
fn init_logs() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_test_writer()
        .try_init();
}

/// One test ingestor: a fixed group over the three throwaway topics, run
/// directly rather than through a consumer definition, so each test controls
/// its batch settings exactly.
#[derive(Debug, Clone)]
struct Config {
    bootstrap_servers: String,
    kafka_security: KafkaSecurity,
    topics: Topics,
    consumer_group: String,
    batch_offset_range: NonZeroU64,
    batch_max_idle_ms: u64,
    batch_max_age_ms: u64,
    gcs_bucket: String,
    storage_emulator_host: Option<String>,
}

impl Config {
    fn kafka(&self) -> KafkaConnection {
        KafkaConnection {
            bootstrap_servers: self.bootstrap_servers.clone(),
            security: self.kafka_security.clone(),
        }
    }
}

fn batch_policy(config: &Config) -> BatchPolicy {
    BatchPolicy {
        range_size: config.batch_offset_range,
        idle: Duration::from_millis(config.batch_max_idle_ms),
        max_age: Duration::from_millis(config.batch_max_age_ms),
        granularity: Granularity::DAY,
        schema: SchemaMode::Envelope,
        max_file_bytes: DEFAULT_MAX_FILE_BYTES,
        prefix: None,
    }
}

fn run_id() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

fn envelope(n: u64) -> String {
    serde_json::json!({
        "event_id": format!("evt-{n}"),
        "gateway_id": "it-gateway",
        "received_at": "2026-09-14T10:00:00Z",
        "retry_count": 0,
        "stream_name": "ingestion-events",
        "payload": {"n": n, "kind": "integration"}
    })
    .to_string()
}

async fn create_topics(admin: &AdminClient<DefaultClientContext>, names: &[String]) {
    let topics: Vec<NewTopic<'_>> = names
        .iter()
        // One partition: the point here is offset determinism, not rebalancing.
        // RF=3 matches the cluster the contract describes.
        .map(|n| NewTopic::new(n, 1, TopicReplication::Fixed(3)))
        .collect();
    let res = admin
        .create_topics(&topics, &AdminOptions::new())
        .await
        .expect("create_topics should succeed");
    for r in res {
        r.expect("each topic should be created");
    }
}

async fn object_bytes(name: &str) -> Option<Vec<u8>> {
    let url = format!(
        "http://{}/storage/v1/b/{}/o/{}?alt=media",
        gcs_host(),
        BUCKET,
        urlencode(name)
    );
    let resp = reqwest::get(&url).await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    Some(resp.bytes().await.ok()?.to_vec())
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The object's `pulse-last-offset` metadata, if the object exists.
async fn object_last_offset(name: &str) -> Option<u64> {
    let url = format!(
        "http://{}/storage/v1/b/{}/o/{}",
        gcs_host(),
        BUCKET,
        urlencode(name)
    );
    let resource: serde_json::Value = reqwest::get(&url).await.ok()?.json().await.ok()?;
    resource["metadata"][pulse_ingestor::sink::META_LAST_OFFSET]
        .as_str()?
        .parse()
        .ok()
}

/// Poll until `name` exists, or give up.
async fn wait_for_object(name: &str, timeout: Duration) -> Option<Vec<u8>> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Some(b) = object_bytes(name).await {
            return Some(b);
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Read a Parquet file back and return `(row_count, event_ids)`.
fn read_parquet(bytes: Vec<u8>) -> (usize, Vec<String>) {
    use arrow::array::{Array, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .expect("should be a valid parquet file")
        .build()
        .expect("should build a reader");

    let mut rows = 0;
    let mut ids = Vec::new();
    for batch in reader {
        let batch = batch.expect("batch should decode");
        rows += batch.num_rows();
        let col = batch
            .column_by_name("event_id")
            .expect("schema must carry event_id")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event_id is Utf8");
        for i in 0..col.len() {
            if !col.is_null(i) {
                ids.push(col.value(i).to_owned());
            }
        }
    }
    (rows, ids)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumes_from_kafka_and_writes_parquet_batches_to_gcs() {
    init_logs();
    let id = run_id();
    let events = format!("it-{id}-events");
    let signals = format!("it-{id}-signals");
    let logs = format!("it-{id}-logs");
    let group = format!("it-{id}-group");

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");

    create_topics(&admin, &[events.clone(), signals.clone(), logs.clone()]).await;

    // --- produce a known, contiguous run of offsets -----------------------
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        // Wait for all in-sync replicas: the consumer must not race the write.
        .set("acks", "all")
        .create()
        .expect("producer");

    for n in 0..RECORDS {
        let payload = envelope(n);
        producer
            .send(
                FutureRecord::to(&events)
                    .payload(&payload)
                    .key("k")
                    .timestamp(produced_at_ms()),
                Duration::from_secs(10),
            )
            .await
            .expect("produce should succeed");
    }

    // --- run the ingestor -------------------------------------------------
    let config = Config {
        bootstrap_servers: brokers(),
        kafka_security: KafkaSecurity::default(),
        topics: Topics {
            events: events.clone(),
            signals: signals.clone(),
            logs: logs.clone(),
        },
        consumer_group: group.clone(),
        batch_offset_range: NonZeroU64::new(RANGE).unwrap(),
        batch_max_idle_ms: 1_000,
        batch_max_age_ms: 60_000,
        gcs_bucket: BUCKET.to_owned(),
        storage_emulator_host: Some(gcs_host()),
    };

    let sink = GcsSink::new(&config.gcs_bucket, config.storage_emulator_host.as_deref())
        .expect("sink should build");
    let metrics = Arc::new(Metrics::new().unwrap());
    let (consumer, revocations) = kafka::build_consumer(
        &config.kafka(),
        &config.consumer_group,
        &config.topics.all(),
        Arc::clone(&metrics),
    )
    .expect("consumer should build");
    let committer = KafkaCommitter::new(Arc::clone(&consumer));

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let loop_consumer = Arc::clone(&consumer);

    let batch = batch_policy(&config);
    let loop_metrics = Arc::clone(&metrics);
    let handle = tokio::spawn(async move {
        let mut pipeline =
            Pipeline::new(sink, committer, batch, RetryPolicy::default(), loop_metrics);
        kafka::run(
            loop_consumer,
            revocations,
            &mut pipeline,
            Duration::from_millis(250),
            shutdown_rx,
            &Heartbeat::default(),
        )
        .await
        .map(|()| pipeline.stats())
    });

    // --- verify the objects ----------------------------------------------
    // The record's date, not today's: see `produced_at_ms`.
    let date = produced_date();
    let first = format!("{events}/dt={date}/0-0-4.parquet");
    let second = format!("{events}/dt={date}/0-5-9.parquet");

    let first_bytes = wait_for_object(&first, Duration::from_secs(60))
        .await
        .unwrap_or_else(|| panic!("expected {first} in the staging bucket"));
    let second_bytes = wait_for_object(&second, Duration::from_secs(60))
        .await
        .unwrap_or_else(|| panic!("expected {second} in the staging bucket"));

    let (rows_a, ids_a) = read_parquet(first_bytes);
    let (rows_b, ids_b) = read_parquet(second_bytes);

    assert_eq!(rows_a, 5, "first range holds offsets 0..=4");
    assert_eq!(rows_b, 5, "second range holds offsets 5..=9");
    assert_eq!(
        ids_a,
        (0..5).map(|n| format!("evt-{n}")).collect::<Vec<_>>(),
        "rows arrive in offset order"
    );
    assert_eq!(
        ids_b,
        (5..10).map(|n| format!("evt-{n}")).collect::<Vec<_>>()
    );

    // --- stop, then check what was committed ------------------------------
    shutdown_tx.send(true).expect("shutdown should send");
    let stats = tokio::time::timeout(Duration::from_secs(30), handle)
        .await
        .expect("loop should stop promptly")
        .expect("loop task should not panic")
        .expect("loop should exit cleanly");

    assert_eq!(stats.records, RECORDS, "every produced record was consumed");
    assert_eq!(stats.malformed, 0);
    assert_eq!(stats.uploads, 2, "two complete ranges, two objects");
    assert_eq!(stats.commits, 2);
    assert_eq!(
        stats.partial_uploads, 0,
        "ten records over a range of five leaves nothing partial"
    );
    assert_eq!(metrics.commits.get(), 2, "metrics agree with the stats");
    assert_eq!(metrics.uploads.with_label_values(&["complete"]).get(), 2);
    assert_eq!(
        metrics.records.with_label_values(&[events.as_str()]).get(),
        RECORDS
    );
    assert_eq!(metrics.data_gaps.get(), 0);

    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(&events, 0);
    let committed = consumer
        .committed_offsets(tpl, Duration::from_secs(10))
        .expect("committed offsets should be readable");
    let offset = committed
        .elements()
        .first()
        .expect("one partition")
        .offset()
        .to_raw()
        .expect("a real offset");
    assert_eq!(
        offset, 10,
        "Kafka commits the next offset to read, so ten records commit 10"
    );

    // --- clean up ---------------------------------------------------------
    let _ = admin
        .delete_topics(&[&events, &signals, &logs], &AdminOptions::new())
        .await;
}

/// Drive one ingestor against `config` until `stop` resolves, then return its
/// stats. Factored out so the restart test can run two of them over the same
/// consumer group.
async fn run_ingestor(
    config: &Config,
    until: impl std::future::Future<Output = ()> + Send + 'static,
) -> pulse_ingestor::pipeline::Stats {
    run_ingestor_with(config, batch_policy(config), until).await
}

async fn run_ingestor_with(
    config: &Config,
    batch: BatchPolicy,
    until: impl std::future::Future<Output = ()> + Send + 'static,
) -> pulse_ingestor::pipeline::Stats {
    let sink = GcsSink::new(&config.gcs_bucket, config.storage_emulator_host.as_deref())
        .expect("sink should build");
    let metrics = Arc::new(Metrics::new().unwrap());
    let (consumer, revocations) = kafka::build_consumer(
        &config.kafka(),
        &config.consumer_group,
        &config.topics.all(),
        Arc::clone(&metrics),
    )
    .expect("consumer should build");
    let committer = KafkaCommitter::new(Arc::clone(&consumer));

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(async move {
        let mut pipeline = Pipeline::new(sink, committer, batch, RetryPolicy::default(), metrics);
        kafka::run(
            consumer,
            revocations,
            &mut pipeline,
            Duration::from_millis(250),
            shutdown_rx,
            &Heartbeat::default(),
        )
        .await
        .map(|()| pipeline.stats())
    });

    until.await;
    shutdown_tx.send(true).expect("shutdown should send");
    tokio::time::timeout(Duration::from_secs(30), handle)
        .await
        .expect("loop should stop promptly")
        .expect("loop task should not panic")
        .expect("loop should exit cleanly")
}

/// The crash-recovery path, for real.
///
/// A partial batch is uploaded but **not** committed. A fresh consumer in the
/// same group therefore re-reads the same offsets from the start of the range,
/// and when the range completes it overwrites the same object with a superset.
///
/// If the partial flush committed — or dropped its buffer — this test is what
/// catches it: the final object would hold 2 rows instead of 5, and the first
/// three events would be gone from staging with their offsets acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_batch_is_not_committed_and_is_overwritten_when_the_range_completes() {
    init_logs();
    let id = run_id();
    let events = format!("it-{id}-events");
    let signals = format!("it-{id}-signals");
    let logs = format!("it-{id}-logs");
    let group = format!("it-{id}-group");

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");
    create_topics(&admin, &[events.clone(), signals.clone(), logs.clone()]).await;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("acks", "all")
        .create()
        .expect("producer");

    let send = |n: u64| {
        let producer = producer.clone();
        let topic = events.clone();
        async move {
            let payload = envelope(n);
            producer
                .send(
                    FutureRecord::to(&topic)
                        .payload(&payload)
                        .key("k")
                        .timestamp(produced_at_ms()),
                    Duration::from_secs(10),
                )
                .await
                .expect("produce should succeed");
        }
    };

    let config = Config {
        bootstrap_servers: brokers(),
        kafka_security: KafkaSecurity::default(),
        topics: Topics {
            events: events.clone(),
            signals: signals.clone(),
            logs: logs.clone(),
        },
        consumer_group: group.clone(),
        batch_offset_range: NonZeroU64::new(RANGE).unwrap(),
        batch_max_idle_ms: 1_000,
        batch_max_age_ms: 60_000,
        gcs_bucket: BUCKET.to_owned(),
        storage_emulator_host: Some(gcs_host()),
    };

    // The record's date, not today's: see `produced_at_ms`.
    let date = produced_date();
    // Three records into a range of five: the batch can never complete on its
    // own, so only the idle timer can flush it.
    let object = format!("{events}/dt={date}/0-0-4.parquet");

    // --- first run: partial, uploaded, uncommitted ------------------------
    for n in 0..3 {
        send(n).await;
    }

    let object_for_wait = object.clone();
    let first = run_ingestor(&config, async move {
        wait_for_object(&object_for_wait, Duration::from_secs(60))
            .await
            .unwrap_or_else(|| panic!("expected the partial batch at {object_for_wait}"));
    })
    .await;

    assert_eq!(first.records, 3);
    assert!(
        first.partial_uploads >= 1,
        "the idle timer should have flushed a partial range"
    );
    assert_eq!(
        first.commits, 0,
        "committing here would acknowledge offsets 3..=4, which were never read"
    );

    let (rows, ids) = read_parquet(
        object_bytes(&object)
            .await
            .expect("the partial object should exist"),
    );
    assert_eq!(rows, 3, "the partial object holds what was read so far");
    assert_eq!(ids, vec!["evt-0", "evt-1", "evt-2"]);

    // Nothing was committed, so a fresh consumer in this group starts at the
    // beginning of the range rather than after it.
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(&events, 0);
    let probe: rdkafka::consumer::BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", &group)
        .create()
        .expect("probe consumer");
    let committed = probe
        .committed_offsets(tpl, Duration::from_secs(10))
        .expect("committed offsets should be readable");
    assert!(
        committed
            .elements()
            .first()
            .expect("one partition")
            .offset()
            .to_raw()
            .is_none_or(|o| o <= 0),
        "a partial batch must leave the group offset unset"
    );
    drop(probe);

    // --- second run: the range completes and the object is overwritten ----
    for n in 3..5 {
        send(n).await;
    }

    let second = run_ingestor(&config, async move {
        // Give the new consumer time to join, re-read 0..=2 and consume 3..=4.
        tokio::time::sleep(Duration::from_secs(6)).await;
    })
    .await;

    assert_eq!(
        second.records, 5,
        "the restarted consumer re-read the uncommitted offsets 0..=2"
    );
    assert_eq!(
        second.commits, 1,
        "the completed range commits exactly once"
    );

    let (rows, ids) = read_parquet(
        object_bytes(&object)
            .await
            .expect("the object should still exist"),
    );
    assert_eq!(
        rows, 5,
        "the same object was overwritten with the full range, not replaced by \
         the two records the second run added"
    );
    assert_eq!(
        ids,
        vec!["evt-0", "evt-1", "evt-2", "evt-3", "evt-4"],
        "the first three events survived the restart"
    );

    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(&events, 0);
    let probe: rdkafka::consumer::BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", &group)
        .create()
        .expect("probe consumer");
    let committed = probe
        .committed_offsets(tpl, Duration::from_secs(10))
        .expect("committed offsets should be readable");
    assert_eq!(
        committed
            .elements()
            .first()
            .expect("one partition")
            .offset()
            .to_raw()
            .expect("a real offset"),
        5,
        "only now, with the range complete, is the offset advanced"
    );

    let _ = admin
        .delete_topics(&[&events, &signals, &logs], &AdminOptions::new())
        .await;
}

// ─── Raw schema mode ────────────────────────────────────────────────────────

/// Raw mode end to end: what a non-gateway producer sends lands as-is, with
/// the key and headers librdkafka actually delivers.
///
/// Five records fill one range: JSON text, CSV text, binary, an empty value and
/// a tombstone. None of them is malformed, because raw mode parses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_mode_stores_values_keys_and_headers_as_produced() {
    use arrow::array::{Array, BinaryArray, Int64Array, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use rdkafka::message::{Header, OwnedHeaders};

    init_logs();
    let id = run_id();
    let events = format!("it-{id}-events");
    let signals = format!("it-{id}-signals");
    let logs = format!("it-{id}-logs");

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");
    create_topics(&admin, &[events.clone(), signals.clone(), logs.clone()]).await;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("acks", "all")
        .create()
        .expect("producer");

    let values: [Option<&[u8]>; RANGE as usize] = [
        Some(br#"{"order":1}"#),
        Some(b"a,b,c"),
        Some(&[0xff, 0xfe, 0x00]),
        Some(b""),
        None,
    ];
    for (i, value) in values.iter().enumerate() {
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "source",
                value: Some("it"),
            })
            .insert(Header {
                key: "source",
                value: Some(&[0xffu8][..]),
            })
            .insert(Header {
                key: "empty",
                value: None::<&[u8]>,
            });
        let key = [b'k', u8::try_from(i).unwrap()];
        let mut record = FutureRecord::<[u8], [u8]>::to(&events)
            .key(&key[..])
            .headers(headers)
            .timestamp(produced_at_ms());
        if let Some(v) = value {
            record = record.payload(v);
        }
        producer
            .send(record, Duration::from_secs(10))
            .await
            .expect("produce should succeed");
    }

    let config = Config {
        bootstrap_servers: brokers(),
        kafka_security: KafkaSecurity::default(),
        topics: Topics {
            events: events.clone(),
            signals: signals.clone(),
            logs: logs.clone(),
        },
        consumer_group: format!("it-{id}-group"),
        batch_offset_range: NonZeroU64::new(RANGE).unwrap(),
        batch_max_idle_ms: 60_000,
        batch_max_age_ms: 60_000,
        gcs_bucket: BUCKET.to_owned(),
        storage_emulator_host: Some(gcs_host()),
    };
    let object = format!("{events}/dt={}/0-0-4.parquet", produced_date());
    let wait = object.clone();
    let raw = BatchPolicy {
        schema: SchemaMode::Raw,
        ..batch_policy(&config)
    };
    let stats = run_ingestor_with(&config, raw, async move {
        wait_for_object(&wait, Duration::from_secs(60))
            .await
            .unwrap_or_else(|| panic!("expected the raw range at {wait}"));
    })
    .await;
    assert_eq!(stats.records, RANGE);
    assert_eq!(
        stats.malformed, 0,
        "raw mode parses nothing, so nothing is malformed"
    );
    assert_eq!(stats.commits, 1, "a full range commits as in envelope mode");

    let bytes = object_bytes(&object).await.expect("object should exist");
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(
        batch.schema(),
        pulse_ingestor::parquet_writer::schema(SchemaMode::Raw),
        "the file has the raw layout"
    );
    let text = |name: &str| -> Vec<Option<String>> {
        let col = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..col.len())
            .map(|i| (!col.is_null(i)).then(|| col.value(i).to_owned()))
            .collect()
    };
    let some = |s: &str| Some(s.to_owned());

    assert_eq!(
        text("payload"),
        [
            some(r#"{"order":1}"#),
            some("a,b,c"),
            some("//4A"),
            some(""),
            None
        ]
    );
    assert_eq!(
        text("payload_encoding"),
        [
            some("utf8"),
            some("utf8"),
            some("base64"),
            some("utf8"),
            some("null")
        ]
    );
    assert_eq!(
        text("kafka_headers")[0],
        some(r#"[["source","it"],["source",{"base64":"/w=="}],["empty",null]]"#),
        "order, duplicates, binary and value-less headers all survive the broker"
    );

    let keys = batch
        .column_by_name("kafka_key")
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let offsets = batch
        .column_by_name("kafka_offset")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    for i in 0..RANGE as usize {
        assert_eq!(keys.value(i), &[b'k', u8::try_from(i).unwrap()]);
        assert_eq!(offsets.value(i), i64::try_from(i).unwrap());
    }

    let _ = admin
        .delete_topics(&[&events, &signals, &logs], &AdminOptions::new())
        .await;
}

// ─── Start positions (no silent offset reset) ───────────────────────────────

/// Topics, config and admin client for one start-position test.
struct StartCase {
    events: String,
    signals: String,
    logs: String,
    config: Config,
    admin: AdminClient<DefaultClientContext>,
}

impl StartCase {
    /// Fresh topics holding `records` events on partition 0, offsets from 0.
    async fn new(records: u64) -> Self {
        let id = run_id();
        let (events, signals, logs) = (
            format!("it-{id}-events"),
            format!("it-{id}-signals"),
            format!("it-{id}-logs"),
        );
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .create()
            .expect("admin client");
        create_topics(&admin, &[events.clone(), signals.clone(), logs.clone()]).await;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .set("acks", "all")
            .create()
            .expect("producer");
        for n in 0..records {
            let payload = envelope(n);
            producer
                .send(
                    FutureRecord::to(&events)
                        .payload(&payload)
                        .key("k")
                        .timestamp(produced_at_ms()),
                    Duration::from_secs(10),
                )
                .await
                .expect("produce should succeed");
        }

        let config = Config {
            bootstrap_servers: brokers(),
            kafka_security: KafkaSecurity::default(),
            topics: Topics {
                events: events.clone(),
                signals: signals.clone(),
                logs: logs.clone(),
            },
            consumer_group: format!("it-{id}-group"),
            batch_offset_range: NonZeroU64::new(RANGE).unwrap(),
            batch_max_idle_ms: 1_000,
            batch_max_age_ms: 60_000,
            gcs_bucket: BUCKET.to_owned(),
            storage_emulator_host: Some(gcs_host()),
        };
        Self {
            events,
            signals,
            logs,
            config,
            admin,
        }
    }

    fn group_consumer(&self) -> rdkafka::consumer::BaseConsumer {
        ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .set("group.id", &self.config.consumer_group)
            .create()
            .expect("group consumer")
    }

    /// Commit `offset` for partition 0 of the events topic, as an earlier run
    /// of the service would have.
    fn commit(&self, offset: i64) {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&self.events, 0, rdkafka::Offset::Offset(offset))
            .unwrap();
        self.group_consumer()
            .commit(&tpl, rdkafka::consumer::CommitMode::Sync)
            .expect("commit should succeed");
    }

    /// The group's committed offset for partition 0 of the events topic.
    fn committed(&self) -> Option<i64> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&self.events, 0);
        self.group_consumer()
            .committed_offsets(tpl, Duration::from_secs(10))
            .expect("committed offsets should be readable")
            .elements()
            .first()
            .expect("one partition")
            .offset()
            .to_raw()
            .filter(|o| *o >= 0)
    }

    fn object(&self, start: u64) -> String {
        format!(
            "{}/dt={}/0-{start}-{}.parquet",
            self.events,
            produced_date(),
            start + RANGE - 1
        )
    }

    async fn cleanup(self) {
        let _ = self
            .admin
            .delete_topics(
                &[&self.events, &self.signals, &self.logs],
                &AdminOptions::new(),
            )
            .await;
    }
}

/// A restart with a committed offset inside the log resumes exactly there:
/// nothing before it is re-read, nothing after it is skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_offset_inside_the_log_resumes_from_it() {
    init_logs();
    let case = StartCase::new(10).await;
    case.commit(5);

    let stats = run_ingestor(&case.config, async {
        tokio::time::sleep(Duration::from_secs(6)).await;
    })
    .await;

    assert_eq!(stats.records, 5, "only offsets 5..=9 were read");
    let (rows, ids) = read_parquet(
        wait_for_object(&case.object(5), Duration::from_secs(10))
            .await
            .expect("the second range should be staged"),
    );
    assert_eq!(rows, 5);
    assert_eq!(ids, vec!["evt-5", "evt-6", "evt-7", "evt-8", "evt-9"]);
    assert!(
        object_bytes(&case.object(0)).await.is_none(),
        "the already-committed first range must not be re-staged"
    );
    assert_eq!(case.committed(), Some(10));
    case.cleanup().await;
}

/// The case `auto.offset.reset=error` exists for. Retention deleted offsets
/// 2..=4 before they were staged; the committed offset (2) is now below the log
/// start (5). The partition must be paused and reported, not silently moved to
/// the earliest or latest offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_offset_before_the_log_start_is_a_data_gap_and_nothing_is_skipped() {
    init_logs();
    let case = StartCase::new(10).await;
    case.commit(2);

    // What retention does, on demand: move the log start to offset 5.
    let mut upto = TopicPartitionList::new();
    upto.add_partition_offset(&case.events, 0, rdkafka::Offset::Offset(5))
        .unwrap();
    let deleted = case
        .admin
        .delete_records(&upto, &AdminOptions::new())
        .await
        .expect("delete_records should succeed");
    assert_eq!(
        deleted.elements()[0].offset(),
        rdkafka::Offset::Offset(5),
        "log start moved to 5"
    );

    let stats = run_ingestor(&case.config, async {
        tokio::time::sleep(Duration::from_secs(6)).await;
    })
    .await;

    assert_eq!(
        stats.records, 0,
        "a gapped partition is paused: reading 5..=9 would silently skip 2..=4"
    );
    assert!(
        object_bytes(&case.object(5)).await.is_none(),
        "nothing past the gap is staged"
    );
    assert_eq!(
        case.committed(),
        Some(2),
        "the committed offset is left for the operator to decide on"
    );
    case.cleanup().await;
}

// ─── The sink against the emulator ──────────────────────────────────────────

fn sink() -> GcsSink {
    GcsSink::new(BUCKET, Some(&gcs_host())).expect("sink should build")
}

/// A unique object name for one sink test.
fn sink_object(test: &str) -> ObjectName {
    let range = BatchRange::containing(0, NonZeroU64::new(10_000).unwrap());
    let folder = Folder::for_first_record(Granularity::DAY, Some(produced_at_ms()));
    ObjectName::for_range(&format!("it-{}-{test}", run_id()), 0, &folder, range)
}

/// Distinct, recognisable bytes for an upload holding offsets `0..=last`.
fn upload(last_offset: u64, len: usize) -> Upload {
    Upload {
        bytes: (0..len)
            .map(|i| (i as u64).wrapping_mul(31).wrapping_add(last_offset) as u8)
            .collect(),
        last_offset,
        records: usize::try_from(last_offset + 1).unwrap(),
    }
}

/// The rebalance race the guard exists for: a former owner finishes an
/// upload of offsets 0..=4 after the new owner wrote 0..=9. The object must
/// keep the larger version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_upload_never_shrinks_a_newer_object() {
    init_logs();
    let (sink, name) = (sink(), sink_object("stale"));
    let newer = upload(9, 1_000);

    assert_eq!(sink.put(&name, &newer).await.unwrap(), PutOutcome::Written);
    assert_eq!(
        sink.put(&name, &upload(4, 500)).await.unwrap(),
        PutOutcome::Superseded {
            existing_last_offset: 9
        }
    );
    assert_eq!(object_bytes(name.as_str()).await.unwrap(), newer.bytes);
    assert_eq!(object_last_offset(name.as_str()).await, Some(9));
}

/// A retry of the same records (equal last offset) and a larger upload of the
/// range both overwrite: the guard only stops uploads that hold less.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_equal_or_larger_upload_overwrites() {
    init_logs();
    let (sink, name) = (sink(), sink_object("overwrite"));

    sink.put(&name, &upload(4, 500)).await.unwrap();
    let retry = Upload {
        bytes: vec![7; 600],
        ..upload(4, 0)
    };
    assert_eq!(sink.put(&name, &retry).await.unwrap(), PutOutcome::Written);
    assert_eq!(object_bytes(name.as_str()).await.unwrap(), retry.bytes);

    let larger = upload(9, 900);
    assert_eq!(sink.put(&name, &larger).await.unwrap(), PutOutcome::Written);
    assert_eq!(object_bytes(name.as_str()).await.unwrap(), larger.bytes);
    assert_eq!(object_last_offset(name.as_str()).await, Some(9));
}

/// Above 8 MiB the body goes up in resumable chunks. It must arrive intact,
/// with its metadata, and overwrite like any other upload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_upload_is_resumable_and_round_trips() {
    init_logs();
    let (sink, name) = (sink(), sink_object("large"));
    let first = upload(3, 20 * 1024 * 1024 + 123);
    let second = upload(7, 17 * 1024 * 1024 + 5);

    assert_eq!(sink.put(&name, &first).await.unwrap(), PutOutcome::Written);
    assert_eq!(object_bytes(name.as_str()).await.unwrap(), first.bytes);

    assert_eq!(sink.put(&name, &second).await.unwrap(), PutOutcome::Written);
    assert_eq!(object_bytes(name.as_str()).await.unwrap(), second.bytes);
    assert_eq!(object_last_offset(name.as_str()).await, Some(7));
}

/// Many writers racing on one object, in no particular order: whatever the
/// interleaving, the object ends up holding the highest offset, written whole.
/// This is the compare-and-swap under real contention, not just in sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_writers_converge_on_the_highest_offset() {
    init_logs();
    let name = sink_object("race");
    let mut handles = Vec::new();
    for last in [3_u64, 7, 1, 6, 0, 5, 2, 4] {
        let name = name.clone();
        handles.push(tokio::spawn(async move {
            sink().put(&name, &upload(last, 4_096)).await
        }));
    }
    for h in handles {
        h.await
            .unwrap()
            .expect("every writer either writes or backs off");
    }
    assert_eq!(object_last_offset(name.as_str()).await, Some(7));
    assert_eq!(
        object_bytes(name.as_str()).await.unwrap(),
        upload(7, 4_096).bytes,
        "the bytes are the winner's, not a mix"
    );
}

// ─── Splitting a range by size ──────────────────────────────────────────────

/// Every object under `prefix` in the staging bucket.
async fn list_objects(prefix: &str) -> Vec<String> {
    let url = format!(
        "http://{}/storage/v1/b/{}/o?prefix={}",
        gcs_host(),
        BUCKET,
        urlencode(prefix)
    );
    let listing: serde_json::Value = reqwest::get(&url).await.unwrap().json().await.unwrap();
    let mut names: Vec<String> = listing["items"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|i| i["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

/// A range over `max_file_bytes` lands as part 0 under the range's name plus
/// `.partK` siblings, and together they hold every record exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_over_the_size_limit_is_written_as_parts() {
    init_logs();
    let id = run_id();
    let events = format!("it-{id}-events");
    let signals = format!("it-{id}-signals");
    let logs = format!("it-{id}-logs");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");
    create_topics(&admin, &[events.clone(), signals.clone(), logs.clone()]).await;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("acks", "all")
        .create()
        .expect("producer");
    for n in 0..RANGE {
        let payload = envelope(n);
        producer
            .send(
                FutureRecord::to(&events)
                    .payload(&payload)
                    .key("k")
                    .timestamp(produced_at_ms()),
                Duration::from_secs(10),
            )
            .await
            .expect("produce should succeed");
    }

    let config = Config {
        bootstrap_servers: brokers(),
        kafka_security: KafkaSecurity::default(),
        topics: Topics {
            events: events.clone(),
            signals: signals.clone(),
            logs: logs.clone(),
        },
        consumer_group: format!("it-{id}-group"),
        batch_offset_range: NonZeroU64::new(RANGE).unwrap(),
        batch_max_idle_ms: 60_000,
        batch_max_age_ms: 60_000,
        gcs_bucket: BUCKET.to_owned(),
        storage_emulator_host: Some(gcs_host()),
    };
    // Each envelope estimates to roughly 250 bytes, so 400 holds one record
    // per part, sometimes two.
    let split = BatchPolicy {
        max_file_bytes: NonZeroU64::new(400).unwrap(),
        ..batch_policy(&config)
    };
    let folder = format!("{events}/dt={}/", produced_date());
    let last_part = folder.clone();
    let stats = run_ingestor_with(&config, split, async move {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while list_objects(&last_part).await.len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "expected parts under {last_part}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // Let the remaining parts and the commit land.
        tokio::time::sleep(Duration::from_secs(1)).await;
    })
    .await;
    assert_eq!(
        stats.commits, 1,
        "the range commits once, after its last part"
    );

    let names = list_objects(&folder).await;
    assert!(names.len() >= 2, "{names:?}");
    assert_eq!(
        names[0],
        format!("{folder}0-0-4.parquet"),
        "part 0 keeps the range name"
    );
    for (k, name) in names.iter().enumerate().skip(1) {
        assert_eq!(name, &format!("{folder}0-0-4.part{k}.parquet"));
    }
    let mut ids = Vec::new();
    for name in &names {
        ids.extend(read_parquet(object_bytes(name).await.unwrap()).1);
    }
    let expected: Vec<String> = (0..RANGE).map(|n| format!("evt-{n}")).collect();
    assert_eq!(
        ids, expected,
        "every record once, in offset order across parts"
    );

    let _ = admin
        .delete_topics(&[&events, &signals, &logs], &AdminOptions::new())
        .await;
}

// ─── Runtime consumers: store, supervisor, API ─────────────────────────────

use pulse_ingestor::consumers::{Defaults, NewConsumer};
use pulse_ingestor::store::ConsumerStore;

async fn create_definition_topic(admin: &AdminClient<DefaultClientContext>, name: &str) {
    // Three partitions, so catching up is checked across more than one.
    let topic = NewTopic::new(name, 3, TopicReplication::Fixed(3)).set("cleanup.policy", "compact");
    for r in admin
        .create_topics(&[topic], &AdminOptions::new())
        .await
        .expect("create_topics should succeed")
    {
        r.expect("the definition topic should be created");
    }
}

fn kafka_connection() -> KafkaConnection {
    KafkaConnection {
        bootstrap_servers: brokers(),
        security: KafkaSecurity::default(),
    }
}

fn defaults() -> Defaults {
    Defaults {
        bucket: BUCKET.to_owned(),
        range_size: NonZeroU64::new(RANGE).unwrap(),
        max_file_bytes: DEFAULT_MAX_FILE_BYTES,
        max_age_ms: 60_000,
        idle_ms: 1_000,
    }
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !check().await {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// D6: the compacted topic is the table. A second instance sees what the
/// first wrote, including a deletion, with no state of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn definitions_are_shared_between_instances_through_the_compacted_topic() {
    init_logs();
    let id = run_id();
    let topic = format!("it-{id}-consumers");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");
    create_definition_topic(&admin, &topic).await;

    let a = ConsumerStore::open(&kafka_connection(), &topic)
        .await
        .unwrap();
    assert!(a.never_written(), "a new topic is where seeds go");
    for name in ["one", "two", "three"] {
        let def = serde_json::from_value::<NewConsumer>(serde_json::json!({
            "id": format!("{name}-{id}"), "topic": format!("t-{name}")
        }))
        .unwrap()
        .into_def(&defaults());
        a.put(&def).await.unwrap();
        assert_eq!(a.get(&def.id), Some(def), "read your own write");
    }

    let b = ConsumerStore::open(&kafka_connection(), &topic)
        .await
        .unwrap();
    assert!(!b.never_written(), "seeds are written once, never again");
    assert_eq!(b.list(), a.list(), "a second instance loads the same table");

    a.delete(&format!("two-{id}")).await.unwrap();
    eventually("the deletion to reach the other instance", async || {
        b.get(&format!("two-{id}")).is_none()
    })
    .await;
    assert_eq!(b.list().len(), 2);

    let _ = admin.delete_topics(&[&topic], &AdminOptions::new()).await;
}

/// The consumer lifecycle as Meta Pulse drives it, through the HTTP API, with
/// the supervisor running consumers exactly as `main` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_api_creates_runs_pauses_and_deletes_a_consumer() {
    use pulse_ingestor::api::{self, Api};
    use pulse_ingestor::observe::{self, Health, OpsServer};
    use pulse_ingestor::supervisor::{Runtime, Statuses, Supervisor};
    use serde_json::{Value, json};

    init_logs();
    let id = run_id();
    let definitions = format!("it-{id}-consumers");
    let orders = format!("it-{id}-orders");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");
    create_definition_topic(&admin, &definitions).await;
    create_topics(&admin, std::slice::from_ref(&orders)).await;

    // --- wire it up as main does ------------------------------------------
    let store = Arc::new(
        ConsumerStore::open(&kafka_connection(), &definitions)
            .await
            .unwrap(),
    );
    let registry = prometheus::Registry::new();
    let health = Arc::new(Health::default());
    let statuses = Arc::new(Statuses::default());
    let key = "integration-test-key-0123";
    let api = Arc::new(Api {
        store: std::sync::OnceLock::from(Arc::clone(&store)),
        statuses: Arc::clone(&statuses),
        defaults: defaults(),
        kafka: kafka_connection(),
        api_key: pulse_ingestor::config::Secret::new(key),
    });
    let app = observe::routes(
        registry.clone(),
        Arc::clone(&health),
        Duration::from_secs(60),
    )
    .merge(api::routes(api));
    let server = OpsServer::start("127.0.0.1:0".parse().unwrap(), app)
        .await
        .unwrap();
    let supervisor = Supervisor::new(
        Runtime {
            kafka: kafka_connection(),
            registry,
            health,
            storage_emulator_host: Some(gcs_host()),
            retry: RetryPolicy::default(),
            stop_timeout: Duration::from_secs(30),
        },
        statuses,
    );
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let supervising = tokio::spawn(supervisor.run(Arc::clone(&store), stopped));

    let http = reqwest::Client::new();
    let base = format!("http://{}/v1/consumers", server.addr);
    let call = |method: reqwest::Method, path: &str, body: Option<Value>| {
        let mut req = http
            .request(method, format!("{base}{path}"))
            .header("x-api-key", key);
        if let Some(b) = body {
            req = req.json(&b);
        }
        async move {
            let resp = req.send().await.unwrap();
            let status = resp.status().as_u16();
            let body: Value = resp.json().await.unwrap_or(Value::Null);
            (status, body)
        }
    };
    use reqwest::Method;

    // --- auth -------------------------------------------------------------
    let anonymous = http.get(&base).send().await.unwrap().status().as_u16();
    assert_eq!(anonymous, 401);

    // --- create -----------------------------------------------------------
    let consumer = format!("orders-{id}");
    let prefix = format!("it-{id}/orders");
    let (status, created) = call(
        Method::POST,
        "",
        Some(json!({"id": consumer, "topic": orders, "prefix": prefix, "schema": "raw"})),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(created["group"], format!("pulse-ingestor-{consumer}"));
    assert_eq!(
        created["max_file_bytes"],
        128 * 1024 * 1024,
        "the default part size"
    );

    let (status, _) = call(
        Method::POST,
        "",
        Some(json!({"id": consumer, "topic": orders})),
    )
    .await;
    assert_eq!(status, 409, "the id is taken");
    let (status, body) = call(
        Method::POST,
        "",
        Some(json!({"id": format!("other-{id}"), "topic": orders, "prefix": prefix})),
    )
    .await;
    assert_eq!(status, 409, "the prefix is taken: {body}");
    let (status, body) = call(
        Method::POST,
        "",
        Some(json!({"id": "Bad Id", "topic": orders})),
    )
    .await;
    assert_eq!(status, 422, "{body}");

    // --- it runs ----------------------------------------------------------
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("acks", "all")
        .create()
        .expect("producer");
    for n in 0..RANGE {
        let value = format!("order-{n}");
        producer
            .send(
                FutureRecord::to(&orders)
                    .payload(&value)
                    .key("k")
                    .timestamp(produced_at_ms()),
                Duration::from_secs(10),
            )
            .await
            .expect("produce should succeed");
    }
    let object = format!("{prefix}/dt={}/0-0-4.parquet", produced_date());
    wait_for_object(&object, Duration::from_secs(60))
        .await
        .unwrap_or_else(|| panic!("the API-created consumer should write {object}"));

    eventually("the group to commit the range", async || {
        let (_, body) = call(Method::GET, &format!("/{consumer}"), None).await;
        body["lag"]["total"] == 0 && body["lag"]["partitions"][0]["committed"] == RANGE
    })
    .await;
    let (_, body) = call(Method::GET, &format!("/{consumer}"), None).await;
    assert_eq!(body["local"]["state"], "running", "{body}");

    let metrics = reqwest::get(format!("http://{}/metrics", server.addr))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains(&format!(
            r#"pulse_ingestor_commits_total{{consumer="{consumer}"}} 1"#
        )),
        "per-consumer metrics"
    );

    // --- change -----------------------------------------------------------
    let (status, body) = call(
        Method::PATCH,
        &format!("/{consumer}"),
        Some(json!({"topic": "x"})),
    )
    .await;
    assert_eq!(status, 422, "{body}");
    let (status, body) = call(
        Method::PATCH,
        &format!("/{consumer}"),
        Some(json!({"idle_ms": 2_000})),
    )
    .await;
    assert_eq!(
        (status, body["idle_ms"].clone()),
        (200, json!(2_000)),
        "{body}"
    );

    // --- pause and resume -------------------------------------------------
    let (status, body) = call(Method::POST, &format!("/{consumer}/pause"), None).await;
    assert_eq!((status, body["state"].clone()), (200, json!("paused")));
    eventually("the paused consumer to stop", async || {
        call(Method::GET, &format!("/{consumer}"), None).await.1["local"].is_null()
    })
    .await;
    let (status, _) = call(Method::POST, &format!("/{consumer}/resume"), None).await;
    assert_eq!(status, 200);
    eventually("the resumed consumer to run", async || {
        call(Method::GET, &format!("/{consumer}"), None).await.1["local"]["state"] == "running"
    })
    .await;

    // --- delete -----------------------------------------------------------
    let (status, _) = call(Method::DELETE, &format!("/{consumer}"), None).await;
    assert_eq!(status, 204);
    let (status, _) = call(Method::GET, &format!("/{consumer}"), None).await;
    assert_eq!(status, 404);
    assert!(
        object_bytes(&object).await.is_some(),
        "staged objects are kept"
    );

    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(30), supervising)
        .await
        .expect("the supervisor should stop promptly")
        .unwrap();
    server.stop().await;
    let _ = admin
        .delete_topics(&[&definitions, &orders], &AdminOptions::new())
        .await;
}
