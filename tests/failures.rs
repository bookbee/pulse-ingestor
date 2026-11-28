//! Failure and lifecycle scenarios, ported from `udp-gnome`'s `gcs_outage`,
//! `source_failures` and `lifecycle` suites.
//!
//! Their assertions are rewritten for this repo's design. `udp-gnome` committed
//! as it consumed and parked undelivered batches in MongoDB, and refused to
//! overwrite an existing object. Here (D1, D3, D7):
//!
//! - **Nothing is committed before it is uploaded.** During an outage the group
//!   offset does not move, and Kafka is the retry store.
//! - **Every record lands exactly once** once the fault clears, with no record
//!   staged twice: a re-upload of a range overwrites the same object.
//! - **An object already at a range's name is overwritten**, not refused.
//! - **Stopping, pausing, changing or deleting a consumer loses nothing.**
//!   Partial ranges are uploaded on the way out and left uncommitted, so the
//!   next run re-reads them and overwrites the same objects.
//!
//! Not ported, and why, is in `docs/migration/udp-gnome.md` (P7).
//!
//! Every test makes its own topics, group, definition topic and object
//! prefix, so they can run in parallel. Run with the stack up:
//! `make test-integration`.

#![cfg(feature = "integration")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use reqwest::Method;
use serde_json::json;

use common::{Mode, Proxy, Rig};

/// Five per range (see `common::defaults`): 12 records are two complete
/// ranges and a partial one.
const RANGE: i64 = 5;

// ─── GCS outages ────────────────────────────────────────────────────────────

/// `udp-gnome`: `outage_goes_to_mongodb_and_recovers_without_failing_permanently`.
///
/// There, Kafka offsets were committed while GCS was down and the batches
/// waited in MongoDB. Here the upload fails, the consume loop fails and is
/// restarted with backoff, and the group offset never moves until the objects
/// exist. However long the outage, nothing fails permanently: the records are
/// still in Kafka.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gcs_outage_commits_nothing_and_every_record_lands_once_it_is_back() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-outage");
    let prefix = format!("it-{id}/outage");
    common::create_topic(&topic, 1).await;
    let gcs = Proxy::start(common::gcs_host()).await;
    let rig = Rig::start(&gcs.addr, Duration::from_secs(10)).await;

    gcs.set(Mode::Refuse);
    let def = common::definition(common::raw_consumer(
        &format!("outage-{id}"),
        &topic,
        &prefix,
        1_000,
    ));
    rig.put(&def).await;
    let produced = common::produce(&topic, 0, 12, "down").await;
    assert_eq!(produced, (0..12).collect::<Vec<_>>());

    common::eventually(
        Duration::from_secs(60),
        "uploads to fail and the consumer to restart",
        async || {
            rig.status(&def.id)
                .is_some_and(|s| s.restarts >= 1 && s.last_error.is_some())
        },
    )
    .await;
    // Ride out more than one restart.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(
        common::committed(&def.group(), &topic, 1).await,
        vec![None],
        "nothing is committed while nothing is uploaded (D1)"
    );
    assert!(common::list_objects(&prefix).await.is_empty());
    let status = rig.status(&def.id).unwrap();
    assert!(
        status
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("upload")),
        "the failure is visible: {status:?}"
    );

    gcs.set(Mode::Up);
    common::eventually(
        Duration::from_secs(120),
        "both complete ranges to commit",
        async || common::committed(&def.group(), &topic, 1).await == vec![Some(2 * RANGE)],
    )
    .await;
    common::eventually(
        Duration::from_secs(30),
        "the partial range to be staged",
        async || common::staged_offsets(&prefix).await.len() == 12,
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..12),
        "every record staged exactly once"
    );

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

/// `udp-gnome`: `existing_object_is_never_overwritten`. Inverted by D3.
///
/// An object at a range's name is what an earlier attempt at the same range
/// leaves behind (a crash after upload, before commit). Refusing it would wedge
/// the range forever; the name is the range's, so the object is replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_already_at_a_ranges_name_is_overwritten_not_refused() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-keep");
    let prefix = format!("it-{id}/keep");
    // LogAppendTime, as the contract topics have it: the folder is the
    // broker's receive time, so the name can be known before consuming.
    common::create_topic_with(&topic, 1, &[("message.timestamp.type", "LogAppendTime")]).await;
    common::produce(&topic, 0, RANGE as usize, "keep").await;
    let date = chrono::Utc::now().format("%Y-%m-%d");
    let name = format!("{prefix}/dt={date}/0-0-4.parquet");
    common::put_foreign_object(&name, b"left by an earlier attempt").await;

    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    let def = common::definition(common::raw_consumer(
        &format!("keep-{id}"),
        &topic,
        &prefix,
        1_000,
    ));
    rig.put(&def).await;
    common::eventually(Duration::from_secs(60), "the range to commit", async || {
        common::committed(&def.group(), &topic, 1).await == vec![Some(RANGE)]
    })
    .await;
    assert_eq!(
        common::parquet_offsets(common::object_bytes(&name).await.unwrap()),
        common::on(0, 0..RANGE),
        "the object at the range's name is the range"
    );
    assert_eq!(common::list_objects(&prefix).await, vec![name]);

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

/// `udp-gnome`: `stop_while_gcs_hangs_saves_every_batch_to_the_retry_store`.
///
/// There, a stop had to get every batch into MongoDB before its timeout. Here
/// there is nothing to save: what is not uploaded is not committed. The stop
/// must still be bounded, because an upload to a hung GCS can take minutes, and
/// a restart must stage every record exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_while_gcs_hangs_is_bounded_and_loses_nothing() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-hang");
    let prefix = format!("it-{id}/hang");
    common::create_topic(&topic, 2).await;
    let gcs = Proxy::start(common::gcs_host()).await;
    let stop_timeout = Duration::from_secs(3);
    let mut rig = Rig::start(&gcs.addr, stop_timeout).await;
    let def = common::definition(common::raw_consumer(
        &format!("hang-{id}"),
        &topic,
        &prefix,
        1_000,
    ));
    rig.put(&def).await;
    common::eventually(Duration::from_secs(30), "the consumer to run", async || {
        rig.status(&def.id).is_some()
    })
    .await;

    gcs.set(Mode::Hang);
    for p in 0..2 {
        common::produce(&topic, p, 3, "held").await;
    }
    common::eventually(
        Duration::from_secs(60),
        "six records to be consumed",
        async || rig.buffered(&def.id) == 6,
    )
    .await;
    // Past the idle time: the partial flush has started and is hanging.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let took = rig.stop_supervisor().await;
    assert!(
        took < stop_timeout + Duration::from_secs(5),
        "the stop is bounded by its timeout, not by GCS: took {took:?}"
    );
    assert_eq!(
        common::committed(&def.group(), &topic, 2).await,
        vec![None, None]
    );
    assert!(
        rig.health.stalled(Duration::ZERO).is_empty(),
        "an abandoned consumer leaves no stale heartbeat behind"
    );

    gcs.set(Mode::Up);
    rig.resume_supervisor();
    let mut expected = common::on(0, 0..3);
    expected.extend(common::on(1, 0..3));
    common::eventually(
        Duration::from_secs(60),
        "the re-read partial ranges to be staged",
        async || common::staged_offsets(&prefix).await == expected,
    )
    .await;

    for p in 0..2 {
        common::produce(&topic, p, 2, "more").await;
    }
    common::eventually(
        Duration::from_secs(60),
        "both ranges to complete and commit",
        async || common::committed(&def.group(), &topic, 2).await == vec![Some(RANGE), Some(RANGE)],
    )
    .await;
    let mut expected = common::on(0, 0..RANGE);
    expected.extend(common::on(1, 0..RANGE));
    assert_eq!(
        common::staged_offsets(&prefix).await,
        expected,
        "exactly once"
    );

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

// ─── Kafka-side failures ────────────────────────────────────────────────────

/// `udp-gnome`: `missing_topic_reports_topic_not_found`.
///
/// A consumer may be created before its topic: Meta Pulse can define both in
/// either order. Until the topic exists the API says so in place of the lag,
/// and once it exists it is read from offset 0, with nothing skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumer_of_a_missing_topic_says_so_and_reads_it_once_it_exists() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-later");
    let prefix = format!("it-{id}/later");
    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    let consumer = format!("later-{id}");
    let (status, body) = rig
        .call(
            Method::POST,
            "",
            Some(common::raw_consumer(&consumer, &topic, &prefix, 1_000)),
        )
        .await;
    assert_eq!(status, 201, "{body}");

    let (_, body) = rig.call(Method::GET, &format!("/{consumer}"), None).await;
    assert!(
        body["lag"]["error"]
            .as_str()
            .is_some_and(|e| e.contains("not found")),
        "the missing topic is reported where the lag would be: {body}"
    );

    common::create_topic(&topic, 1).await;
    common::produce(&topic, 0, RANGE as usize, "late").await;
    let group = format!("pulse-ingestor-{consumer}");
    common::eventually(
        Duration::from_secs(120),
        "the new topic to be consumed and committed",
        async || common::committed(&group, &topic, 1).await == vec![Some(RANGE)],
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..RANGE)
    );

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

/// `udp-gnome`: `new_partitions_picked_up_from_earliest`.
///
/// A partition added to a running consumer's topic has no committed offset, so
/// it is read from its start (D9: never from "latest", which would skip what
/// was written before the consumer noticed the partition).
///
/// The partition is noticed on the consumer's metadata refresh
/// (`topic.metadata.refresh.interval.ms`, set to 60 s in `kafka.rs`), so this
/// takes up to a minute.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_added_while_running_is_read_from_its_start() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-grow");
    let prefix = format!("it-{id}/grow");
    common::create_topic(&topic, 1).await;
    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    let def = common::definition(common::raw_consumer(
        &format!("grow-{id}"),
        &topic,
        &prefix,
        1_000,
    ));
    rig.put(&def).await;
    common::produce(&topic, 0, RANGE as usize, "p0").await;
    common::eventually(
        Duration::from_secs(60),
        "partition 0 to commit",
        async || common::committed(&def.group(), &topic, 1).await == vec![Some(RANGE)],
    )
    .await;

    common::add_partitions(&topic, 2).await;
    // Produced before the consumer can have noticed the partition.
    let p1 = common::produce(&topic, 1, RANGE as usize, "p1").await;
    assert_eq!(p1, (0..RANGE).collect::<Vec<_>>());
    common::eventually(
        Duration::from_secs(120),
        "the new partition to be read and committed",
        async || common::committed(&def.group(), &topic, 2).await == vec![Some(RANGE), Some(RANGE)],
    )
    .await;
    let mut expected = common::on(0, 0..RANGE);
    expected.extend(common::on(1, 0..RANGE));
    assert_eq!(common::staged_offsets(&prefix).await, expected);

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

// ─── Lifecycle ──────────────────────────────────────────────────────────────

/// `udp-gnome`: `graceful_stop_flushes_and_restart_resumes`.
///
/// The stop uploads the partial range and does not commit it (rule 2); the
/// restart re-reads it from the range start and overwrites the same object
/// when the range completes. `a_partial_batch_is_not_committed_...` in
/// `integration.rs` proves the same for the idle flush; this is the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graceful_stop_uploads_partial_ranges_without_committing_and_a_restart_completes_them() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-stop");
    let prefix = format!("it-{id}/stop");
    common::create_topic(&topic, 1).await;
    let mut rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    // Idle and age far beyond the test: only the stop can upload.
    let def = common::definition(common::raw_consumer(
        &format!("stop-{id}"),
        &topic,
        &prefix,
        600_000,
    ));
    rig.put(&def).await;
    common::produce(&topic, 0, 3, "before").await;
    common::eventually(
        Duration::from_secs(60),
        "three records to be consumed",
        async || rig.buffered(&def.id) == 3,
    )
    .await;
    assert!(
        common::list_objects(&prefix).await.is_empty(),
        "nothing uploaded before the stop"
    );

    rig.stop_supervisor().await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..3),
        "the stop uploaded the partial range"
    );
    assert_eq!(
        common::committed(&def.group(), &topic, 1).await,
        vec![None],
        "and did not commit it"
    );

    rig.resume_supervisor();
    common::produce(&topic, 0, 2, "after").await;
    common::eventually(
        Duration::from_secs(60),
        "the range to complete and commit",
        async || common::committed(&def.group(), &topic, 1).await == vec![Some(RANGE)],
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..RANGE),
        "one object, overwritten with the whole range"
    );

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

/// `udp-gnome`: `pause_resume_continues`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_and_resume_lose_and_duplicate_nothing() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-pr");
    let prefix = format!("it-{id}/pr");
    common::create_topic(&topic, 1).await;
    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    let consumer = format!("pr-{id}");
    let group = format!("pulse-ingestor-{consumer}");
    let (status, body) = rig
        .call(
            Method::POST,
            "",
            Some(common::raw_consumer(&consumer, &topic, &prefix, 600_000)),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    common::produce(&topic, 0, 3, "a").await;
    common::eventually(
        Duration::from_secs(60),
        "three records to be consumed",
        async || rig.buffered(&consumer) == 3,
    )
    .await;

    let (status, _) = rig
        .call(Method::POST, &format!("/{consumer}/pause"), None)
        .await;
    assert_eq!(status, 200);
    common::eventually(
        Duration::from_secs(30),
        "the consumer to stop",
        async || rig.status(&consumer).is_none(),
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..3),
        "pausing uploads what is held"
    );
    common::produce(&topic, 0, 4, "paused").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..3),
        "nothing is read while paused"
    );
    assert_eq!(common::committed(&group, &topic, 1).await, vec![None]);

    let (status, _) = rig
        .call(
            Method::PATCH,
            &format!("/{consumer}"),
            Some(json!({"idle_ms": 1_000})),
        )
        .await;
    assert_eq!(status, 200, "a paused consumer can be changed");
    let (status, _) = rig
        .call(Method::POST, &format!("/{consumer}/resume"), None)
        .await;
    assert_eq!(status, 200);
    common::eventually(
        Duration::from_secs(60),
        "everything to be staged",
        async || common::staged_offsets(&prefix).await.len() == 7,
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..7),
        "exactly once"
    );
    assert_eq!(
        common::committed(&group, &topic, 1).await,
        vec![Some(RANGE)]
    );

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

/// `udp-gnome`: `settings_update_applies_to_next_file`.
///
/// Only `idle_ms`, `max_age_ms` and `state` can change (the rest name objects).
/// A change restarts the consumer, whose stop uploads what it holds; the new
/// idle time then governs the next partial upload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_idle_time_applies_after_the_restart_it_causes() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-patch");
    let prefix = format!("it-{id}/patch");
    common::create_topic(&topic, 1).await;
    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    let consumer = format!("patch-{id}");
    let (status, body) = rig
        .call(
            Method::POST,
            "",
            Some(common::raw_consumer(&consumer, &topic, &prefix, 600_000)),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    common::produce(&topic, 0, 3, "a").await;
    common::eventually(
        Duration::from_secs(60),
        "three records to be consumed",
        async || rig.buffered(&consumer) == 3,
    )
    .await;

    let (status, body) = rig
        .call(
            Method::PATCH,
            &format!("/{consumer}"),
            Some(json!({"range_size": 2})),
        )
        .await;
    assert_eq!(
        status, 422,
        "fields that name objects cannot change: {body}"
    );
    let (status, body) = rig
        .call(
            Method::PATCH,
            &format!("/{consumer}"),
            Some(json!({"idle_ms": 1_000})),
        )
        .await;
    assert_eq!(
        (status, body["idle_ms"].clone()),
        (200, json!(1_000)),
        "{body}"
    );
    common::eventually(
        Duration::from_secs(30),
        "the restart's stop to upload the partial range",
        async || common::staged_offsets(&prefix).await == common::on(0, 0..3),
    )
    .await;

    common::eventually(
        Duration::from_secs(30),
        "the restarted consumer to re-read the range",
        async || rig.buffered(&consumer) == 3,
    )
    .await;
    common::produce(&topic, 0, 1, "b").await;
    // Under the old idle time (10 minutes) this would not upload.
    common::eventually(
        Duration::from_secs(15),
        "the new idle time to upload the fourth record",
        async || common::staged_offsets(&prefix).await == common::on(0, 0..4),
    )
    .await;
    let group = format!("pulse-ingestor-{consumer}");
    assert_eq!(common::committed(&group, &topic, 1).await, vec![None]);

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

/// `udp-gnome`: `delete_guards_pending_data`.
///
/// There, deleting a consumer that held records needed `force=true`, because
/// those records' offsets were already committed. Here they are not: the
/// delete's stop uploads what is held without committing it, staged objects
/// are kept, and the group keeps its offsets. Recreating the consumer with the
/// same id resumes from them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_a_consumer_that_holds_records_loses_nothing() {
    common::init_logs();
    let id = common::run_id();
    let topic = format!("it-{id}-del");
    let prefix = format!("it-{id}/del");
    common::create_topic(&topic, 1).await;
    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(10)).await;
    let consumer = format!("del-{id}");
    let group = format!("pulse-ingestor-{consumer}");
    let body = common::raw_consumer(&consumer, &topic, &prefix, 600_000);
    let (status, created) = rig.call(Method::POST, "", Some(body.clone())).await;
    assert_eq!(status, 201, "{created}");
    common::produce(&topic, 0, RANGE as usize + 3, "x").await;
    common::eventually(
        Duration::from_secs(60),
        "one range committed and three records held",
        async || {
            rig.buffered(&consumer) == 3
                && common::committed(&group, &topic, 1).await == vec![Some(RANGE)]
        },
    )
    .await;

    let (status, _) = rig
        .call(Method::DELETE, &format!("/{consumer}"), None)
        .await;
    assert_eq!(status, 204, "no force needed: nothing held is acknowledged");
    common::eventually(
        Duration::from_secs(30),
        "the consumer to stop",
        async || rig.status(&consumer).is_none(),
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..RANGE + 3),
        "the delete's stop uploaded the held records; staged objects are kept"
    );
    assert_eq!(
        common::committed(&group, &topic, 1).await,
        vec![Some(RANGE)],
        "and committed nothing more"
    );

    let (status, recreated) = rig.call(Method::POST, "", Some(body)).await;
    assert_eq!(status, 201, "the id and prefix are free again: {recreated}");
    common::produce(&topic, 0, 2, "y").await;
    common::eventually(
        Duration::from_secs(60),
        "the recreated consumer to complete the range",
        async || common::committed(&group, &topic, 1).await == vec![Some(2 * RANGE)],
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..2 * RANGE),
        "exactly once"
    );

    rig.shutdown().await;
    common::delete_topics(&[&topic]).await;
}

// ─── SASL ───────────────────────────────────────────────────────────────────

/// The SASL path against `pulse-infra`'s SCRAM-SHA-512 listener
/// (`kafka-N:9094`): the consumer authenticates with the local credential and
/// stages a range, and a wrong password is refused rather than ignored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumer_over_sasl_scram_authenticates_and_a_wrong_password_is_refused() {
    use pulse_ingestor::kafka::{self, KafkaCommitter, KafkaConnection};
    use pulse_ingestor::kafka_security::{KafkaSecurity, Protocol, Sasl};
    use pulse_ingestor::observe::{Heartbeat, Metrics};
    use pulse_ingestor::pipeline::{Pipeline, RetryPolicy};
    use pulse_ingestor::sink::GcsSink;
    use rdkafka::consumer::{BaseConsumer, Consumer as _};
    use std::sync::Arc;

    common::init_logs();
    let sasl = |password: &str| KafkaConnection {
        bootstrap_servers: std::env::var("KAFKA_SASL_BOOTSTRAP_SERVERS")
            .unwrap_or_else(|_| "kafka-1:9094,kafka-2:9094,kafka-3:9094".to_owned()),
        security: KafkaSecurity {
            protocol: Protocol::SaslPlaintext,
            sasl: Some(Sasl {
                mechanism: "SCRAM-SHA-512".to_owned(),
                username: "pulse-local".to_owned(),
                password: pulse_ingestor::config::Secret::new(password),
            }),
            ..KafkaSecurity::default()
        },
    };

    // A wrong password: metadata is refused.
    let wrong: BaseConsumer = sasl("not-the-password").client_config().create().unwrap();
    let refused =
        tokio::task::spawn_blocking(move || wrong.fetch_metadata(None, Duration::from_secs(10)))
            .await
            .unwrap();
    assert!(refused.is_err(), "a wrong password must not authenticate");

    let id = common::run_id();
    let topic = format!("it-{id}-sasl");
    let prefix = format!("it-{id}/sasl");
    common::create_topic(&topic, 1).await;
    common::produce(&topic, 0, RANGE as usize, "sasl").await;

    let def = common::definition(common::raw_consumer(
        &format!("sasl-{id}"),
        &topic,
        &prefix,
        1_000,
    ));
    let metrics = Arc::new(Metrics::new().unwrap());
    let (consumer, revocations) = kafka::build_consumer(
        &sasl("pulse-local-not-a-secret"),
        &def.group(),
        &[&topic],
        Arc::clone(&metrics),
    )
    .unwrap();
    let committer = KafkaCommitter::new(Arc::clone(&consumer));
    let sink = GcsSink::new(common::BUCKET, Some(&common::gcs_host())).unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let looping = tokio::spawn(async move {
        let mut pipeline = Pipeline::new(
            sink,
            committer,
            def.batch_policy(),
            RetryPolicy::default(),
            metrics,
        );
        kafka::run(
            consumer,
            revocations,
            &mut pipeline,
            Duration::from_millis(250),
            stopped,
            &Heartbeat::default(),
        )
        .await
    });

    let group = format!("pulse-ingestor-sasl-{id}");
    common::eventually(
        Duration::from_secs(60),
        "the range to commit over SASL",
        async || common::committed(&group, &topic, 1).await == vec![Some(RANGE)],
    )
    .await;
    assert_eq!(
        common::staged_offsets(&prefix).await,
        common::on(0, 0..RANGE)
    );
    let _ = stop.send(true);
    looping.await.unwrap().unwrap();
    common::delete_topics(&[&topic]).await;
}
