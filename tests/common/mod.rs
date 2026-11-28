//! Shared harness for the failure scenarios (`tests/failures.rs`) and the load
//! test (`tests/load.rs`).
//!
//! Everything runs against the shared `pulse-infra` stack, in-process: the
//! [`Rig`] wires the definition store, the supervisor and the API exactly as
//! `main` does. Each test makes its own topics, definition topic, group and
//! object prefix, so tests never see each other's data.
//!
//! # Faults without touching the shared stack
//!
//! The stack's containers are shared with other projects, so no test pauses or
//! stops them. A GCS outage is a [`Proxy`] between the ingestor and fake-gcs
//! that can refuse connections or hold them unanswered. Kafka cannot be cut the
//! same way: brokers advertise their own addresses, so a client reaches them
//! directly after its first metadata request, whatever it bootstrapped from.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde_json::{Value, json};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use pulse_ingestor::api::{self, Api};
use pulse_ingestor::consumers::{ConsumerDef, Defaults, NewConsumer};
use pulse_ingestor::kafka::KafkaConnection;
use pulse_ingestor::kafka_security::KafkaSecurity;
use pulse_ingestor::observe::{self, Health, OpsServer};
use pulse_ingestor::pipeline::{DEFAULT_MAX_FILE_BYTES, RetryPolicy};
use pulse_ingestor::store::ConsumerStore;
use pulse_ingestor::supervisor::{LocalStatus, Runtime, Statuses, Supervisor};

pub const BUCKET: &str = "pulse-staging-local";
pub const API_KEY: &str = "integration-test-key-0123";

/// In-network addresses: the tests run as a container on the `pulse-infra`
/// network. Override for a host-side run.
pub fn brokers() -> String {
    std::env::var("KAFKA_BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| "kafka-1:9092,kafka-2:9092,kafka-3:9092".to_owned())
}

pub fn gcs_host() -> String {
    std::env::var("STORAGE_EMULATOR_HOST").unwrap_or_else(|_| "fake-gcs:4443".to_owned())
}

pub fn init_logs() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_test_writer()
        .try_init();
}

pub fn run_id() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

pub fn kafka_connection() -> KafkaConnection {
    KafkaConnection {
        bootstrap_servers: brokers(),
        security: KafkaSecurity::default(),
    }
}

/// Poll `check` every 250 ms until it holds, or fail with `what`.
pub async fn eventually(timeout: Duration, what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !check().await {
        assert!(
            Instant::now() < deadline,
            "timed out after {timeout:?} waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

// ─── Kafka ──────────────────────────────────────────────────────────────────

pub fn admin() -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client")
}

pub async fn create_topic(name: &str, partitions: i32) {
    create_topic_with(name, partitions, &[]).await;
}

pub async fn create_topic_with(name: &str, partitions: i32, configs: &[(&str, &str)]) {
    let mut topic = NewTopic::new(name, partitions, TopicReplication::Fixed(3));
    for (k, v) in configs {
        topic = topic.set(k, v);
    }
    for r in admin()
        .create_topics(&[topic], &AdminOptions::new())
        .await
        .expect("create_topics")
    {
        r.expect("the topic should be created");
    }
}

pub async fn add_partitions(name: &str, total: usize) {
    for r in admin()
        .create_partitions(&[NewPartitions::new(name, total)], &AdminOptions::new())
        .await
        .expect("create_partitions")
    {
        r.expect("the partitions should be added");
    }
}

pub async fn delete_topics(names: &[&str]) {
    let _ = admin().delete_topics(names, &AdminOptions::new()).await;
}

pub fn producer() -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("acks", "all")
        .set("linger.ms", "5")
        .create()
        .expect("producer")
}

/// Produce `n` small text records to one partition, returning their offsets.
pub async fn produce(topic: &str, partition: i32, n: usize, tag: &str) -> Vec<i64> {
    let p = producer();
    let mut offsets = Vec::with_capacity(n);
    for i in 0..n {
        let value = format!(r#"{{"tag":"{tag}","i":{i}}}"#);
        let delivery = p
            .send(
                FutureRecord::<(), _>::to(topic)
                    .partition(partition)
                    .payload(&value),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)
            .expect("produce");
        offsets.push(delivery.offset);
    }
    offsets
}

/// The group's committed offset per partition, `None` where nothing is
/// committed.
pub async fn committed(group: &str, topic: &str, partitions: i32) -> Vec<Option<i64>> {
    let (group, topic) = (group.to_owned(), topic.to_owned());
    tokio::task::spawn_blocking(move || {
        let probe: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .set("group.id", &group)
            .create()
            .expect("probe consumer");
        let mut tpl = TopicPartitionList::new();
        for p in 0..partitions {
            tpl.add_partition(&topic, p);
        }
        probe
            .committed_offsets(tpl, Duration::from_secs(10))
            .expect("committed offsets")
            .elements()
            .iter()
            .map(|e| match e.offset() {
                Offset::Offset(o) => Some(o),
                _ => None,
            })
            .collect()
    })
    .await
    .unwrap()
}

/// The high watermark of each partition.
pub async fn high_watermarks(topic: &str, partitions: i32) -> Vec<i64> {
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        let probe: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .create()
            .expect("probe consumer");
        (0..partitions)
            .map(|p| {
                probe
                    .fetch_watermarks(&topic, p, Duration::from_secs(10))
                    .expect("watermarks")
                    .1
            })
            .collect()
    })
    .await
    .unwrap()
}

// ─── Object storage ─────────────────────────────────────────────────────────

pub fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Every object name under `prefix`, sorted.
pub async fn list_objects(prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut page: Option<String> = None;
    loop {
        let mut url = format!(
            "http://{}/storage/v1/b/{BUCKET}/o?prefix={}&maxResults=1000",
            gcs_host(),
            urlencode(prefix)
        );
        if let Some(t) = &page {
            url.push_str(&format!("&pageToken={}", urlencode(t)));
        }
        let body: Value = reqwest::get(&url).await.unwrap().json().await.unwrap();
        if let Some(items) = body["items"].as_array() {
            names.extend(
                items
                    .iter()
                    .filter_map(|i| i["name"].as_str().map(str::to_owned)),
            );
        }
        match body["nextPageToken"].as_str() {
            Some(t) if !t.is_empty() => page = Some(t.to_owned()),
            _ => break,
        }
    }
    names.sort();
    names
}

pub async fn object_bytes(name: &str) -> Option<Vec<u8>> {
    let url = format!(
        "http://{}/storage/v1/b/{BUCKET}/o/{}?alt=media",
        gcs_host(),
        urlencode(name)
    );
    let resp = reqwest::get(&url).await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    Some(resp.bytes().await.ok()?.to_vec())
}

/// Write `body` at `name` directly, bypassing the ingestor: an object some
/// earlier attempt (or someone else) left there. No `pulse-last-offset`.
pub async fn put_foreign_object(name: &str, body: &[u8]) {
    let url = format!(
        "http://{}/upload/storage/v1/b/{BUCKET}/o?uploadType=media&name={}",
        gcs_host(),
        urlencode(name)
    );
    let status = reqwest::Client::new()
        .post(&url)
        .body(body.to_vec())
        .send()
        .await
        .unwrap()
        .status();
    assert!(status.is_success(), "put {name}: HTTP {status}");
}

/// `(partition, offset)` of every row of one Parquet object.
pub fn parquet_offsets(bytes: Vec<u8>) -> Vec<(i32, i64)> {
    use arrow::array::{Int32Array, Int64Array};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .expect("a valid parquet file")
        .build()
        .expect("a reader");
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.expect("batch");
        let partitions = batch
            .column_by_name("kafka_partition")
            .expect("kafka_partition")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32")
            .clone();
        let offsets = batch
            .column_by_name("kafka_offset")
            .expect("kafka_offset")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .clone();
        out.extend(
            partitions
                .values()
                .iter()
                .copied()
                .zip(offsets.values().iter().copied()),
        );
    }
    out
}

/// `(partition, offset)` of every row staged under `prefix`, sorted, with
/// duplicates kept: a record in two objects shows up twice.
pub async fn staged_offsets(prefix: &str) -> Vec<(i32, i64)> {
    let mut all = Vec::new();
    for name in list_objects(prefix).await {
        if let Some(bytes) = object_bytes(&name).await {
            all.extend(parquet_offsets(bytes));
        }
    }
    all.sort_unstable();
    all
}

/// `(partition, offset)` for `offsets` on one partition.
pub fn on(partition: i32, offsets: impl IntoIterator<Item = i64>) -> Vec<(i32, i64)> {
    offsets.into_iter().map(|o| (partition, o)).collect()
}

// ─── Fault injection ────────────────────────────────────────────────────────

/// What the [`Proxy`] does with connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Forward to the upstream.
    Up,
    /// Close every connection as soon as it is accepted, and cut the open
    /// ones: an outage that fails fast.
    Refuse,
    /// Accept, then never answer until the mode is `Up` again, and freeze the
    /// open ones: an outage that fails only by timing out.
    Hang,
}

/// A TCP proxy to one upstream, switchable between [`Mode`]s.
pub struct Proxy {
    /// `127.0.0.1:<port>`, for `STORAGE_EMULATOR_HOST`.
    pub addr: String,
    mode: watch::Sender<Mode>,
    task: tokio::task::JoinHandle<()>,
}

impl Proxy {
    pub async fn start(upstream: String) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (mode, watching) = watch::channel(Mode::Up);
        let task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    continue;
                };
                tokio::spawn(serve(client, upstream.clone(), watching.clone()));
            }
        });
        Proxy { addr, mode, task }
    }

    pub fn set(&self, mode: Mode) {
        self.mode.send_replace(mode);
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(mut client: TcpStream, upstream: String, mut mode: watch::Receiver<Mode>) {
    let now = *mode.borrow_and_update();
    match now {
        Mode::Refuse => return,
        Mode::Hang => {
            let _ = mode.wait_for(|m| *m == Mode::Up).await;
            return;
        }
        Mode::Up => {}
    }
    let Ok(mut server) = TcpStream::connect(&upstream).await else {
        return;
    };
    let cut = tokio::select! {
        _ = copy_bidirectional(&mut client, &mut server) => None,
        changed = mode.wait_for(|m| *m != Mode::Up) => changed.ok().map(|m| *m),
    };
    if cut == Some(Mode::Hang) {
        // Keep both sockets open and silent until the outage ends.
        let _ = mode.wait_for(|m| *m == Mode::Up).await;
    }
}

// ─── The ingestor, wired as `main` wires it ─────────────────────────────────

pub fn defaults() -> Defaults {
    Defaults {
        bucket: BUCKET.to_owned(),
        range_size: NonZeroU64::new(5).unwrap(),
        max_file_bytes: DEFAULT_MAX_FILE_BYTES,
        max_age_ms: 60_000,
        idle_ms: 1_000,
    }
}

/// A consumer definition from API-shaped JSON, with [`defaults`] filled in.
pub fn definition(body: Value) -> ConsumerDef {
    let def = serde_json::from_value::<NewConsumer>(body)
        .unwrap()
        .into_def(&defaults());
    assert!(def.problems().is_empty(), "{:?}", def.problems());
    def
}

/// The store, supervisor and API of one ingestor instance, over a definition
/// topic of its own. The supervisor can be stopped and started again over the
/// same store; the API keeps serving throughout.
pub struct Rig {
    pub definitions: String,
    pub store: Arc<ConsumerStore>,
    pub statuses: Arc<Statuses>,
    pub registry: prometheus::Registry,
    pub health: Arc<Health>,
    pub api_base: String,
    server: Option<OpsServer>,
    gcs: String,
    stop_timeout: Duration,
    retry: RetryPolicy,
    running: Option<(watch::Sender<bool>, tokio::task::JoinHandle<()>)>,
    http: reqwest::Client,
}

impl Rig {
    /// A running instance writing to GCS at `gcs` (fake-gcs, or a [`Proxy`]).
    pub async fn start(gcs: &str, stop_timeout: Duration) -> Rig {
        Self::start_with(gcs, stop_timeout, RetryPolicy::default()).await
    }

    pub async fn start_with(gcs: &str, stop_timeout: Duration, retry: RetryPolicy) -> Rig {
        let definitions = format!("it-{}-consumers", run_id());
        create_topic_with(&definitions, 3, &[("cleanup.policy", "compact")]).await;
        let store = Arc::new(
            ConsumerStore::open(&kafka_connection(), &definitions)
                .await
                .unwrap(),
        );
        let registry = prometheus::Registry::new();
        let health = Arc::new(Health::default());
        let statuses = Arc::new(Statuses::default());
        let api = Arc::new(Api {
            store: std::sync::OnceLock::from(Arc::clone(&store)),
            statuses: Arc::clone(&statuses),
            defaults: defaults(),
            kafka: kafka_connection(),
            api_key: pulse_ingestor::config::Secret::new(API_KEY),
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
        let mut rig = Rig {
            definitions,
            store,
            statuses,
            registry,
            health,
            api_base: format!("http://{}", server.addr),
            server: Some(server),
            gcs: gcs.to_owned(),
            stop_timeout,
            retry,
            running: None,
            http: reqwest::Client::new(),
        };
        rig.resume_supervisor();
        rig
    }

    /// Start the supervisor again after [`Rig::stop_supervisor`].
    pub fn resume_supervisor(&mut self) {
        assert!(self.running.is_none(), "already running");
        let supervisor = Supervisor::new(
            Runtime {
                kafka: kafka_connection(),
                registry: self.registry.clone(),
                health: Arc::clone(&self.health),
                storage_emulator_host: Some(self.gcs.clone()),
                retry: self.retry,
                stop_timeout: self.stop_timeout,
            },
            Arc::clone(&self.statuses),
        );
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(supervisor.run(Arc::clone(&self.store), stopped));
        self.running = Some((stop, task));
    }

    /// Stop every consumer as SIGTERM does, returning how long it took.
    pub async fn stop_supervisor(&mut self) -> Duration {
        let (stop, task) = self.running.take().expect("not running");
        let started = Instant::now();
        let _ = stop.send(true);
        tokio::time::timeout(self.stop_timeout + Duration::from_secs(30), task)
            .await
            .expect("the supervisor should stop within its stop timeout")
            .unwrap();
        started.elapsed()
    }

    pub async fn put(&self, def: &ConsumerDef) {
        self.store.put(def).await.unwrap();
    }

    pub fn status(&self, id: &str) -> Option<LocalStatus> {
        self.statuses.get(id)
    }

    /// A gauge or counter of one consumer, from the metrics exposition.
    pub fn metric(&self, name: &str, consumer: &str) -> Option<f64> {
        let prefix = format!("{name}{{consumer=\"{consumer}\"}} ");
        observe::render(&self.registry)
            .lines()
            .find_map(|l| l.strip_prefix(&prefix)?.parse().ok())
    }

    /// Records consumed and held in memory by `consumer`.
    pub fn buffered(&self, consumer: &str) -> i64 {
        self.metric("pulse_ingestor_buffered_records", consumer)
            .unwrap_or(0.0) as i64
    }

    /// Call the consumer API as Meta Pulse does.
    pub async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> (u16, Value) {
        let mut req = self
            .http
            .request(method, format!("{}/v1/consumers{path}", self.api_base))
            .header("x-api-key", API_KEY);
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await.unwrap();
        let status = resp.status().as_u16();
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    /// Stop everything and delete the definition topic.
    pub async fn shutdown(mut self) {
        if self.running.is_some() {
            self.stop_supervisor().await;
        }
        if let Some(server) = self.server.take() {
            server.stop().await;
        }
        delete_topics(&[&self.definitions]).await;
    }
}

/// A raw-mode consumer body for `topic`, writing under `prefix`.
pub fn raw_consumer(id: &str, topic: &str, prefix: &str, idle_ms: u64) -> Value {
    json!({
        "id": id,
        "topic": topic,
        "prefix": prefix,
        "schema": "raw",
        "range_size": 5,
        "idle_ms": idle_ms,
        "max_age_ms": 120_000,
    })
}
