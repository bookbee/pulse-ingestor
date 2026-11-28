//! Sustained-load test, ported from `udp-gnome`'s `load.rs`. Ignored by
//! default; run with `make test-load`.
//!
//! Produces `LOAD_RECORDS_PER_SEC` records of `LOAD_RECORD_BYTES` to each of
//! `LOAD_TOPICS` topics (of `LOAD_PARTITIONS` partitions) for `LOAD_SECONDS`,
//! into one in-process ingestor wired as `main` wires it, with one consumer
//! per topic and ranges of `LOAD_RANGE`.
//!
//! # Pass
//!
//! For every partition: the staged rows are exactly offsets `0..high`, each
//! once, and the group has committed every complete range (the tail is
//! staged and, by rule 2, uncommitted). `udp-gnome` checked file ranges for
//! gaps and overlaps; reading the rows themselves also catches a range whose
//! object is short.
//!
//! The defaults suit a laptop. The production target is 15 topics at
//! 100,000 records a minute each.

#![cfg(feature = "integration")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::{Duration, Instant};

use rdkafka::producer::FutureRecord;
use tokio::task::JoinSet;

use common::Rig;

fn env(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .map(|v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{key}={v:?} is not a number"))
        })
        .unwrap_or(default)
}

/// Peak resident memory of this process (the ingestor *and* the producer).
fn peak_rss_mb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
        })
        .map_or(0, |kb| kb / 1024)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "load test: run with `make test-load`"]
async fn sustained_load_is_staged_exactly_once() {
    let topics = env("LOAD_TOPICS", 2) as usize;
    let partitions = env("LOAD_PARTITIONS", 3) as i32;
    let per_sec = env("LOAD_RECORDS_PER_SEC", 2_000) as usize;
    let seconds = env("LOAD_SECONDS", 30);
    let record_bytes = env("LOAD_RECORD_BYTES", 512) as usize;
    let range = env("LOAD_RANGE", 1_000) as i64;

    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with_test_writer()
        .try_init();
    let id = common::run_id();
    let names: Vec<String> = (0..topics).map(|t| format!("it-{id}-load{t}")).collect();
    for t in &names {
        common::create_topic(t, partitions).await;
    }
    let rig = Rig::start(&common::gcs_host(), Duration::from_secs(30)).await;
    let mut defs = Vec::new();
    for (t, topic) in names.iter().enumerate() {
        let def = common::definition(serde_json::json!({
            "id": format!("load{t}-{id}"),
            "topic": topic,
            "prefix": format!("it-{id}/load{t}"),
            "schema": "raw",
            "range_size": range,
            "idle_ms": 2_000,
            "max_age_ms": 10_000,
        }));
        rig.put(&def).await;
        defs.push(def);
    }

    // Produce at a steady rate: each second, `per_sec` records to every topic,
    // spread over its partitions.
    let producer = common::producer();
    let payload = format!(
        r#"{{"pad":"{}"}}"#,
        "x".repeat(record_bytes.saturating_sub(10))
    );
    let started = Instant::now();
    let mut produced = 0_u64;
    let mut max_lag = 0_i64;
    for sec in 0..seconds {
        let tick = Instant::now();
        let mut sends = JoinSet::new();
        for topic in &names {
            for i in 0..per_sec {
                let (p, topic, payload) = (producer.clone(), topic.clone(), payload.clone());
                sends.spawn(async move {
                    p.send(
                        FutureRecord::<(), str>::to(&topic)
                            .partition(i as i32 % partitions)
                            .payload(&payload),
                        Duration::from_secs(60),
                    )
                    .await
                    .map_err(|(e, _)| e)
                    .expect("produce");
                });
            }
        }
        while let Some(r) = sends.join_next().await {
            r.unwrap();
        }
        produced += (per_sec * topics) as u64;
        if sec % 5 == 0 {
            let mut lag = 0;
            for def in &defs {
                let high = common::high_watermarks(&def.topic, partitions).await;
                let done = common::committed(&def.group(), &def.topic, partitions).await;
                lag += high
                    .iter()
                    .zip(&done)
                    .map(|(h, c)| h - c.unwrap_or(0))
                    .sum::<i64>();
            }
            max_lag = max_lag.max(lag);
        }
        if let Some(rest) = Duration::from_secs(1).checked_sub(tick.elapsed()) {
            tokio::time::sleep(rest).await;
        }
    }
    let produce_secs = started.elapsed().as_secs_f64();

    // Wait until every complete range is committed and the tails are staged.
    let deadline = Instant::now() + Duration::from_secs(180);
    let (staged, objects) = 'wait: loop {
        let mut all_done = true;
        let mut staged = 0_usize;
        let mut objects = 0_usize;
        for def in &defs {
            let high = common::high_watermarks(&def.topic, partitions).await;
            let done = common::committed(&def.group(), &def.topic, partitions).await;
            let want: Vec<Option<i64>> = high
                .iter()
                .map(|h| Some(h / range * range).filter(|c| *c > 0))
                .collect();
            let rows = common::staged_offsets(&def.prefix).await;
            staged += rows.len();
            objects += common::list_objects(&def.prefix).await.len();
            all_done &= done == want && rows.len() as i64 == high.iter().sum::<i64>();
        }
        if all_done {
            break 'wait (staged, objects);
        }
        assert!(
            Instant::now() < deadline,
            "not caught up after 180 s: {staged} of {produced} staged"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    let total_secs = started.elapsed().as_secs_f64();

    for def in &defs {
        let high = common::high_watermarks(&def.topic, partitions).await;
        let rows = common::staged_offsets(&def.prefix).await;
        let mut expected = Vec::new();
        for (p, h) in high.iter().enumerate() {
            expected.extend(common::on(p as i32, 0..*h));
        }
        assert!(
            rows == expected,
            "{}: staged rows are not exactly 0..high per partition",
            def.id
        );
    }

    println!("── load test report ──────────────────────────────");
    println!("topics × partitions       {topics} × {partitions}");
    println!("record size               {record_bytes} B, range {range}");
    println!(
        "records produced          {produced} in {produce_secs:.0} s ({:.0}/s)",
        produced as f64 / produce_secs
    );
    println!("records staged            {staged}");
    println!("objects written           {objects}");
    println!("max group lag (sampled)   {max_lag}");
    println!("peak RSS (test process)   {} MB", peak_rss_mb());
    println!(
        "end-to-end rate           {:.0} records/s",
        staged as f64 / total_secs
    );
    println!("──────────────────────────────────────────────────");
    assert_eq!(staged as u64, produced, "every record staged exactly once");

    rig.shutdown().await;
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    common::delete_topics(&refs).await;
}
