# Migrating `udp-gnome` into `pulse-ingestor`

`udp-gnome` is a separate prototype of this service. This plan brings its
**implementation** in under this repository's **design**. Once the plan is
complete, `udp-gnome` is discarded and this repo is the only one.

**Rule for every step:** where the two differ in *design*, this repo wins unless
a decision below says otherwise. Code is copied only after it has been adapted
to the invariants in [`CLAUDE.md`](../../CLAUDE.md): commit after upload, fixed
offset ranges, and overwrite in place.

## Decisions (2026-11-28)

| # | Decision |
|---|---|
| D1 | **Commit after upload.** Auto-commit stays forced off |
| D2 | **Fixed offset ranges.** Boundaries depend only on the offset, never on timing |
| D3 | **Overwrite in place.** Each upload of a range is a superset of the previous one. No create-only publishing |
| D4 | **Write-time folders, configurable granularity** (`day`, `hour`, or an `N`-minute window). A range's folder time is the **Kafka timestamp of its first record**, with topics set to `LogAppendTime`. A max-age flush uploads a partial range at least every `N` minutes, without committing it |
| D5 | **Schema mode per consumer.** `envelope` parses the gateway's envelope; `raw` stores the value as-is (utf8, base64 or tombstone). Kafka metadata columns are present in both modes |
| D6 | **Runtime consumer API, driven by Meta Pulse.** Definitions live in a **compacted Kafka topic**; instances are stateless |
| D7 | **No MongoDB.** With D1 in place, Kafka is the retry store: when GCS is down nothing is committed and reading pauses. Topic retention must outlast a GCS outage |
| D8 | **No SQLite and no instance lock.** The consumer group shares partitions across instances; on revocation a partition's buffer is dropped |
| D9 | **No implicit offset reset.** An offset outside the log stops that consumer with `DATA_GAP` |

### Why the folder time is the first record's timestamp (D4)

The folder is part of the object name, so it must be the same every time a range
is written. Until this plan it was the *flush* time (`pipeline.rs`), which breaks
that rule in two ways:

- **Range completes after midnight.** A partial range flushed at 23:59:50 lands
  at `dt=D/0-0-9999.parquet`; the completed range lands at
  `dt=D+1/0-0-9999.parquet`, and the partial file is never overwritten.
- **Restart after midnight.** The re-read range is written under the new date.
  The result is the same duplicate.

With minute-level folders this would happen on most partial flushes. Every
re-read of a range starts at the range start (the committed offset is always a
range boundary), so the range's first record, and its timestamp, are the same
on every attempt. With `LogAppendTime` that timestamp is the time the broker
received the record, which is effectively the write time.

A range that spans several windows is written wholly into its **first** window's
folder. Records with no timestamp (`-1`) go to `dt=unknown`.

### Fields that cannot change after a consumer is created

A consumer's `topic`, `bucket`, `prefix`, `range_size`, `granularity` and
`max_file_bytes` determine its object names, and `schema` their contents.
Changing any of them renames ranges that were already written (so the next
retry becomes a duplicate instead of an overwrite) or rewrites them with a
different schema. The API rejects changes to these fields; to change one,
create a new consumer.

## Phases

Each phase lands green (`make check`, plus `make test-integration` where it
applies) before the next begins.

### P0 — Toolchain and hygiene — **done 2026-11-28**

Result: `make check` passes with 62 tests, the 2 integration tests pass, and the
image builds. The `kafka-tls` feature no longer builds: rdkafka's `sasl` needs
the system Cyrus SASL library. Nothing enables that feature, and P2 replaces it.

- Rust edition 2024 with a pinned `rust-toolchain.toml`, and current dependency
  versions (arrow/parquet 60, rdkafka 0.39, reqwest 0.13, thiserror 2).
- Lints from `udp-gnome`: forbid `unsafe`; deny `unwrap`, `expect` and `panic`
  outside tests (`clippy.toml`); add `rustfmt.toml` and `deny.toml`.
- No behaviour change.

### P1 — Correctness fixes in the existing design — **done 2026-11-28**

Result: 77 unit tests and 4 integration tests pass, including new ones for
resuming from a committed offset and for a real `DATA_GAP`, where the log start
was moved past the committed offset with `delete_records`.

- Granularity is in code (`Granularity::DAY`), not configuration, until P5
  makes it a per-consumer field fixed at creation.
- **Change from the plan for D9.** Start offsets are set inside rdkafka's
  `rebalance` hook, before assignment, rather than by seeking afterwards. Once
  librdkafka has raised the `auto.offset.reset=error` for a partition it refuses
  to seek it ("Erroneous state").

- **Folder time from the first record's Kafka timestamp** (D4). Bug fix for the
  midnight duplicate.
- **Max-age flush.** A steady trickle never goes idle and never fills a range,
  so it uploads nothing for hours. Upload the partial range when its oldest
  record is `max_age` old; commit nothing (rule 2 unchanged).
- **Folder granularity** `day | hour | Nmin`, part of `ObjectName`.
- **D9.** Set `auto.offset.reset=error` and report `DATA_GAP` for the affected
  partition. Source: `udp-gnome/src/recovery.rs`.

### P2 — Production gaps (from `udp-gnome`) — **done 2026-11-28**

Result: 90 unit tests and 8 integration tests pass, and the image builds and
runs against the stack. GCS auth and Kafka TLS/SASL remain unverified until the
dev deployment, as before.

- **Change from the plan: integrity.** Each upload declares its MD5, so GCS
  refuses a corrupted body before storing it. This replaces a SHA-256 in
  metadata checked after the upload, which would only notice the corruption once
  it was stored. fake-gcs enforces it too, so it is tested locally.
- **Overwrite guard.** Compare-and-swap on the generation, with
  `pulse-last-offset` metadata. Both guard tests fail when the offset check is
  removed (3 of 3 runs).
- **`kafka-tls` feature removed.** `ssl-vendored` is always on; Kerberos is
  rejected at startup.

- **Kafka TLS/SASL.** Source: `kafka_security.rs`. This replaces the
  `kafka-tls` feature flag.
- **Real GCS auth through Application Default Credentials.** Source:
  `deliver/sink.rs`, which uses `object_store` only as a credential provider and
  keeps uploads on `reqwest`. That matches this repo's sink design.
- **Resumable upload** for files over 8 MiB, with a **SHA-256** recorded as
  object metadata and checked after upload.
- **Overwrite guard against a stale owner (D3).** During a rebalance, an
  instance that has lost a partition can finish an upload *after* the new owner
  has written a larger version of the same range, which shrinks the object.
  Guard: read the object's generation and its `pulse-last-offset` metadata, and
  write with `ifGenerationMatch=<that generation>` only if our last offset is at
  least the existing one. This is a compare-and-swap; no temp object is needed,
  because a GCS object becomes visible atomically when its upload completes.

### P3 — Operability (from `udp-gnome`) — **done 2026-11-28**

Result: 100 unit tests and 8 integration tests pass, and the image (125 MB)
serves `/livez`, `/readyz` and `/metrics` on 8081 against the stack, with lag
reported for all 18 partitions.

- **Change from the plan: no file size ceiling.** With fixed ranges a file's
  size is the range size times the record size, and the whole range is held in
  memory before it is written, so memory is the bound that matters and splitting
  the file would not relieve it. Size is observable instead
  (`upload_bytes` histogram, buffered gauges), and the real control is
  `range_size`, which P5 makes per-consumer. Revisit only if a downstream reader
  has a file size limit. **Update 2026-11-28:** downstream transformation
  scripts do read staging. **Superseded in P5:** the size limit is now
  configurable per consumer (`max_file_bytes`, default 128 MiB) and a range
  above it is split into deterministic parts.
- **Change from the plan: no Docker `HEALTHCHECK`.** The runtime image has no
  HTTP client; orchestrators probe `/livez` and `/readyz` directly. `EXPOSE 8081`
  is added.
- **Lag from librdkafka statistics** (`ClientContext::stats`, 15 s), not broker
  queries. A partition never committed reports lag from the log start.
- **Graceful shutdown** needed no new code: the existing final flush already
  commits complete ranges and uploads partials uncommitted. What changed is
  that readiness flips at the signal and the shutdown time is logged.
- The port is not yet in `pulse-infra`'s stack contract; that is P6.

- **Metrics and health endpoints.** Source: `observe.rs`. Prometheus metrics
  for consumer lag, range uploads and commits, and partial flushes, plus
  `/livez` and `/readyz`. This adds an HTTP port: update the `Dockerfile`
  (`EXPOSE`, `HEALTHCHECK`) and register the port in `pulse-infra`.
- **Parquet builds on the blocking pool** (`blocking.rs`).
- **Graceful shutdown** (`shutdown.rs`). On SIGTERM, flush and commit complete
  ranges; upload partial ranges without committing them.
- **File size ceiling.** Source: the size projection in `ingest/writer.rs`.
  Split a range that exceeds the limit into deterministic parts
  (`…-{start}-{end}.partK.parquet`), so a re-run reproduces the same split.

### P4 — Schema modes (D5) — **done 2026-11-28**

Result: 115 unit tests and 9 integration tests pass. The new integration test
produces JSON, CSV, binary, empty and tombstone values with keys and headers
(duplicate, binary and value-less) through the real cluster in `raw` mode and
reads them back from the emulator exactly.

- **Mode is in code** (`SchemaMode::Envelope` in `main.rs`) until P5 makes it a
  per-consumer field fixed at creation, like granularity.
- **Both modes carry the key and headers**, not only `raw`. D5 asks for Kafka
  metadata wherever it is needed, and the provenance columns are one shared
  definition, so a downstream script reads them the same way from either
  layout. In `envelope` files they are appended after the existing fourteen
  columns, which is a compatible change.
- **Change from `udp-gnome`: column names.** This repo's `kafka_*` names are
  kept, not `udp-gnome`'s `_kafka_*`, and `_payload_encoding` becomes
  `payload_encoding`. `kafka_timestamp` keeps its UTC timezone, which
  `udp-gnome` dropped.
- **Change from `udp-gnome`: unambiguous encodings.** `udp-gnome` stored a
  non-UTF-8 key or header value as the string `base64:<…>`, which a text value
  can imitate. Here the key is a binary column, and a non-UTF-8 header value is
  `{"base64": "…"}` inside the headers JSON. A raw tombstone is a null
  `payload` rather than `""`.
- **Not imported:** `udp-gnome`'s per-row size estimate, which served the file
  size ceiling that P3 deferred.

- **`raw` mode.** Source: `ingest/raw.rs`. Columns: `payload`,
  `_payload_encoding`, key and headers.
- **`envelope` mode.** The existing `envelope.rs` and `malformed` handling.
- **Both modes** carry `kafka_topic`, `kafka_partition`, `kafka_offset` and
  `kafka_timestamp`.

### P5 — Runtime consumers (D6) — **done 2026-11-28**

Result: 139 unit tests and 12 integration tests pass (three runs in a row).
New integration tests cover two store instances sharing definitions through
the compacted topic, the full API lifecycle with the supervisor running the
consumer (create, consume and commit, group lag, update, pause, resume,
delete), and a range split into parts against the real cluster. The image
seeds the three `ingestion-*` consumers on an empty definition topic, does not
seed again on restart, and serves the API on 8081.

- **File size, configurable with a default** (your P4 answer). `max_file_bytes`
  per consumer, default 128 MiB (`BATCH_MAX_FILE_BYTES`), at least 1 MiB
  through the API, fixed at creation. A range above it is written as part 0
  under its own name plus `.part1`, `.part2`, …, cut greedily in offset order
  by a size estimate taken from the consumed bytes, so a re-read range splits
  identically and every part is overwritten in place. Sealed parts are not
  re-uploaded. It bounds file size, not memory.
- **Fixed at creation:** `bucket`, `schema` and `max_file_bytes` join the
  plan's `topic`, `range_size`, `granularity` and `prefix`. A PATCH that repeats
  one unchanged is accepted, so a UI can send the whole object back.
- **One prefix, one consumer.** Create rejects a bucket and prefix already used
  by another consumer; two writers on one prefix would overwrite each other.
- **Last write wins, with a read-back.** Kafka has no conditional write, so a
  check made before writing can race another instance. After writing, the API
  reads the definition back and answers 409 if a concurrent write won.
- **Seeds only on a never-written topic** (every partition's high watermark is
  0), so a deleted seed stays deleted.
- **`KAFKA_CONSUMER_GROUP` removed**, and rejected at startup if still set.
  `CONSUMERS_TOPIC` and `API_KEY`/`API_KEY_FILE` are new and required.
- **Consumer groups change.** The seeds run as `pulse-ingestor-ingestion-events`
  and so on, not the old single group, so they start from the earliest offset.
  Locally that only rewrites existing objects in place. **In a deployment with
  committed offsets, copy them to the new groups before the first start**
  (`kafka-consumer-groups --reset-offsets --to-offset`), or the retained log is
  re-staged. Nothing is lost either way.
- **Metrics carry a `consumer` label**, and a deleted consumer's series are
  removed. `/livez` names the consumer whose loop stalled.
- **Failures are contained.** A consume loop that fails restarts with backoff
  (1 s to 60 s) and reports `last_error`; the other consumers carry on. Before
  P5 any failure ended the process.
- **Status:** `local` is the answering instance's view; `lag` is the group's,
  read from the brokers, so it is the same on every instance.
- **Changes from `udp-gnome`:** its API ran on SQLite state and per-role auth;
  only the constant-time key check is kept (`subtle`).

### P6 — `pulse-infra` contract changes — **done 2026-11-28**

Result: `pulse-infra`'s `make verify` passes 10 of 10 on `core` (Redis
checks skip), including the extended check 7, which now asserts each topic's
registered configs and partitions. It fails as it should when a config is
removed by hand, and `make up` restores it. Bootstrap's create path was run
against a scratch registry; a malformed spec fails it.

- **Registry spec carries topic configs.** A `topic` row's spec is now
  `partitions=N,key=value,…`. `ingestion-*` are registered with
  `message.timestamp.type=LogAppendTime` (D4) and `retention.ms=86400000`
  (D7), and `pulse-ingestor-consumers` with `partitions=3,cleanup.policy=compact`.
- **Change to a `pulse-infra` rule.** Bootstrap used to leave an existing topic
  "exactly as it is, never reconfigured". It now re-applies a row's configs to
  an existing topic (`kafka-configs --alter`, which keeps the data), so a
  config added to the registry reaches stacks created before it without a
  `make reset`. Partition counts are still never changed; a mismatch is
  reported. Without this, every existing stack would have needed a reset,
  which deletes its data.
- **Retention is 24h locally**, the broker's existing default made explicit.
  The production value is a deployment decision: at least the longest GCS
  outage to be ridden out plus catch-up (recorded in `divergences.md`).
- **Port 8081 registered** as `ingestor:8081` / `localhost:8081`, status
  `external`. `make run-image` now publishes it and joins the network with the
  alias `ingestor`.
- **Stack contract:** the object path with prefix, finer folders and `.partK`;
  a pointer to the README's file layouts; the `pulse-ingestor-<id>` group
  names; and the "On idempotency" paragraph rewritten. It said a rebalance
  could produce differently named, overlapping objects. That was true before
  D2 and is not now; what remains is a consumer recreated on the same prefix
  with a different range size.
- **Local Kafka address:** nothing to change here; this repo already uses
  `localhost:19092-19094`, and `udp-gnome`'s `localhost:9092` retires with it.
- **Not done in P6: a local SASL listener.** Added in P7 at the user's
  request; see there.

### P7 — Tests, then retire `udp-gnome` — **done 2026-11-29**

Result: 139 unit tests, 12 integration tests and 10 failure scenarios pass,
three runs in a row. The load test (2 topics × 3 partitions, 4,000 records/s for 30 s)
staged all 120,000 records exactly once, peak RSS 59 MB. With the stop bound
removed, the hang scenario fails, as it should. `pulse-infra`'s `make verify`
passes 12 of 12 on `core`, including the new SASL check.

- `a_partial_batch_is_not_committed_and_is_overwritten_when_the_range_completes`
  is kept unchanged.
- **Faults through a proxy, not the stack.** `udp-gnome` paused its own
  testcontainers. Here the containers are `pulse-infra`'s, shared with other
  projects, so a GCS fault is a TCP proxy in the test (`tests/common`) that
  refuses or holds connections.

Ported, with the assertion each now makes (`tests/failures.rs`):

| `udp-gnome` test | Here | Assertion now |
|---|---|---|
| `gcs_outage::outage_goes_to_mongodb_…` | `a_gcs_outage_commits_nothing_…` | No commit during the outage; the loop fails and restarts with the error visible; afterwards every record is staged once |
| `gcs_outage::existing_object_is_never_overwritten` | `an_object_already_at_a_ranges_name_is_overwritten_not_refused` | **Inverted (D3):** the object at the range's name is replaced by the range |
| `gcs_outage::stop_while_gcs_hangs_…` | `a_stop_while_gcs_hangs_is_bounded_…` | Stop finishes within `STOP_TIMEOUT_MS`, commits nothing, leaves no stale heartbeat; a restart stages everything once |
| `source_failures::missing_topic_…` | `a_consumer_of_a_missing_topic_says_so_…` | The API reports the missing topic in place of the lag; once created it is read from offset 0 |
| `source_failures::new_partitions_…` | `a_partition_added_while_running_…` | The new partition is read from its start, never "latest" (D9) |
| `lifecycle::graceful_stop_…` | `a_graceful_stop_uploads_partial_ranges_…` | Stop uploads the partial range, commits nothing; restart overwrites it with the whole range |
| `lifecycle::pause_resume_continues` | `pause_and_resume_lose_and_duplicate_nothing` | Pause uploads what is held; nothing read while paused; exactly once after resume |
| `lifecycle::settings_update_…` | `a_changed_idle_time_applies_…` | Immutable fields refused; the new `idle_ms` governs the next partial upload |
| `lifecycle::delete_guards_pending_data` | `deleting_a_consumer_that_holds_records_loses_nothing` | **No `force` needed (D1):** held records are uploaded uncommitted, objects kept, a recreated consumer resumes from the group's offsets |
| `load::sustained_throughput` | `tests/load.rs` (`make test-load`) | Per partition, the staged rows are exactly `0..high`; every complete range committed |
| — | `a_consumer_over_sasl_scram_…` | New: consumes through the SCRAM-SHA-512 listener; a wrong password is refused |

Not ported:

- `source_failures::kafka_outage_degraded_then_recovers`: needs the shared
  brokers stopped, and Kafka cannot be cut by a proxy because brokers advertise
  their own addresses. librdkafka reconnects on its own; nothing is committed
  while it cannot reach the brokers.
- `lifecycle::latest_restart_before_consume_does_not_reread`: there is no
  `latest` start (D9). A consumer with no committed offset reads from the log
  start, which P1's tests cover.
- `gcs_outage::stale_temps_are_removed_…`: there are no temporary objects (D3).

Changes to the service found while porting:

- **Stops are bounded: `STOP_TIMEOUT_MS`, default 25 s.** A stop flushes
  partial ranges inline, and against a hung GCS each upload waited out a 120 s
  request timeout, five times, one partition after another, so a stop could
  take many minutes (`stop_while_gcs_hangs`). The supervisor now aborts loops
  still flushing at the deadline, which loses nothing (all of it is
  uncommitted). An aborted loop's metrics are unregistered by a drop guard,
  and its heartbeat is forgotten. Kept at the user's request (2026-11-29).
- **New partitions are noticed within 60 s.** librdkafka notices one only on
  its metadata refresh, `topic.metadata.refresh.interval.ms`, 5 minutes by
  default, and nothing of it was uploaded until then. Lowered to 60 s at the
  user's request (2026-11-29). It was always read from offset 0, so nothing was
  lost either way.

`pulse-infra`, at the user's request:

- **A SASL listener on every broker**, `kafka-N:9094`, in-network only:
  `SASL_PLAINTEXT` with `SCRAM-SHA-512`, user `pulse-local`. Bootstrap creates
  the credential (it lives in the KRaft metadata log); `make verify` check 8
  proves the credential works and a wrong password is refused, and check 6 now
  probes `live` rows that have no host port in-network only. Authentication
  only: no TLS, no ACLs (`divergences.md`).

**`udp-gnome` is retired.** Its `ARCHIVED.md` records where each part went.
The directory is left in place; moving or deleting it is the user's call.

## Not imported

These are built around auto-commit, time-based batches or local state, so
adapting them would mean rewriting them:

- `supervisor.rs`, `batch.rs` and `segment.rs`
- `store/` (SQLite)
- `retry/` (MongoDB)
- `instance_lock.rs`
- The SQLite-backed API handlers
