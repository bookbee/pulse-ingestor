# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Status

Feature-complete for the local stack. **Language decided 2026-09-13: Rust**
(not Java). The full path runs: consume → batch → Parquet → GCS → commit.

139 unit tests, 12 integration tests and 10 failure scenarios against the real
stack, plus an opt-in load test. Verified
end to end on 2026-09-14: 12 records consumed from `ingestion-events`, two
complete ranges uploaded and committed, one partial range uploaded and *not*
committed.

**Consumers are runtime definitions** (migration P5): a compacted topic holds
them, the API at `/v1/consumers` changes them, and every instance runs each
active one in its own group, `pulse-ingestor-<id>`. The definition topic
`pulse-ingestor-consumers` is provisioned by `pulse-infra` (compacted, 3
partitions); `make run-image` serves the API and probes on `localhost:8081`.

**Written but unverified until the dev deployment**: real GCS auth
(`sink::ApplicationDefaultCredentials`, through `object_store`'s GCP provider)
and Kafka **TLS**. The emulator has no IAM, and the local brokers offer no TLS.
Kafka **SASL** is verified locally: `pulse-infra`'s `kafka-N:9094` listener is
SCRAM-SHA-512, and `tests/failures.rs` consumes through it.

`udp-gnome` is retired (migration P7): everything worth keeping is here, and its
`ARCHIVED.md` says where each piece went.

## Commands

Everything is a `make` target. **There is no Rust toolchain on this machine**, so
by default each one runs in a throwaway `rust:1-bookworm` container; if `cargo`
appears on PATH the same targets use it directly instead. `make where` reports
which, and `make help` lists them all.

```bash
make infra-up                      # shared stack (PROFILE=core|full|lite)
cp .env.example .env               # required by the run targets
make run                           # run the service
make test                          # 139 unit tests; no stack, no network
make test-one NAME=a_partial_batch # one test by substring
make test-integration              # 12 + 10 scenarios; REQUIRES the stack
make test-load                     # sustained load, release build; size with LOAD_*=...
make check                         # fmt-check + lint + test
make fmt                           # format in place
make image && make run-image       # production image, run against the stack
```

The integration tests are gated behind the `integration` cargo feature (without
it `tests/integration.rs`, `tests/failures.rs` and `tests/load.rs` compile to
nothing), and they create and delete their own throwaway topics so offsets start
at 0. `tests/failures.rs` holds the outage and lifecycle scenarios ported from
`udp-gnome`, on the harness in `tests/common/`: a `Rig` wired as `main` wires
it, and a TCP `Proxy` that refuses or hangs GCS connections. **Faults are
injected with the proxy, never by pausing `pulse-infra`'s containers**, which
other projects share; that is also why there is no Kafka-outage scenario. They default to the **in-network**
addresses (`kafka-1:9092`, `fake-gcs:4443`), so with a host toolchain you must
export `KAFKA_BOOTSTRAP_SERVERS=localhost:19092,...` and
`STORAGE_EMULATOR_HOST=localhost:4443` first. A native toolchain also needs
`cmake`, because `rdkafka` builds librdkafka from source (which is also why the
image is Debian, not Alpine/musl).

Two things about the container plumbing are deliberate:

- **`--network pulse-infra` only where it is needed.** `make test` must work
  with the stack down, so only the run and integration targets join the network.
- **In-network addresses are injected as `-e` overrides.** `.env` holds *host*
  addresses (`localhost:19092`); inside the network they must be `kafka-1:9092`
  / `fake-gcs:4443`. `dotenvy` does not override already-set variables, so the
  overrides win over the bind-mounted `.env`. A containerised run without them
  dials `localhost:19092` inside its own container and fails looking exactly
  like a dead broker.

## The one invariant to protect

**Commit after upload, never before.** An offset committed ahead of a durable
write is silent data loss the next time the partition moves. The sequence is:

1. accumulate a **fixed** offset range
2. write Parquet
3. upload to the deterministic object name
4. *then* commit `BatchRange::commit_offset()` (which is `end + 1` — Kafka
   commits the next offset to read)

Crash anywhere before step 4 and the range is re-read and re-uploaded to the
same object name, overwriting. That is the whole design.

### Why boundaries are fixed, and why it is not negotiable

Object names embed their offset range, so a retry overwrites instead of
duplicating. **That only holds if the boundaries are reproducible.** A consumer
that batches "whatever is buffered when the timer fires" assembles `[4711, 9993]`
where a previous attempt had `[4700, 9999]` — two differently-named objects
covering overlapping events. Duplication, not an overwrite, and unfixable after
the fact.

So `start = (offset / range_size) * range_size`, always. A partial trailing
batch is written to the **same name its full range would use**, so completing it
later overwrites in place rather than stranding a duplicate.

This was decided explicitly over the alternative (batch freely, dedup downstream
in the silver worker). Do not "optimise" batching to be timing- or size-driven
without revisiting that decision — it silently breaks staging as a source of
truth.

### The partial-batch rule, which is where this actually gets broken

A partial flush **uploads but commits nothing, and keeps its records.** Both
halves are load-bearing, and both look like dead weight to anyone tidying up:

- **Why no commit.** A range of 10 000 holding offsets `0..=12` still has
  `commit_offset() == 10000`. Committing that acknowledges 9 987 offsets nobody
  read. So a partial flush commits nothing, and the range's offsets stay
  uncommitted until it completes.
- **Why keep the records.** If the partial flush cleared its buffer, the next
  upload of that range would contain only `13..=9999` and would overwrite — and
  destroy — the object holding `0..=12`. Every upload of a range must be a
  superset of the last.

The cost is bounded on purpose: an idle partition holds at most one range in
memory and re-uploads it as it grows, and a restart re-reads from the range
start. That trades a bounded memory cost for the elimination of an unbounded
data-loss one.

### Revocation drops, it does not flush

Rule 3 in `pipeline.rs`: on revocation a partition's buffer is **dropped**. Its
records are uncommitted by construction, so the next owner re-reads them.
Flushing on the way out would be correct too, but it races the new owner for the
same object while holding a partition we no longer own. librdkafka's rebalance
callback runs on its own thread and cannot touch the pipeline, so `kafka.rs`
sends revocations down a channel that the consume loop drains between polls. It
sends them before unassigning, so the buffer is gone before the partition moves.
A commit added to that callback is how this invariant gets broken.

### Overwrite, but never with less

Each object carries the highest offset it holds as `pulse-last-offset`
metadata, and `GcsSink::put` is a compare-and-swap on the object's generation:
it backs off (`PutOutcome::Superseded`) when the object already holds a higher
offset, and otherwise writes with `ifGenerationMatch`. Without it, an instance
that has just lost a partition can finish an upload after the new owner wrote
more of the range, and shrink the object. The pipeline treats `Superseded` like
a partial upload: no commit, records kept. The integration tests
`a_stale_upload_never_shrinks_a_newer_object` and
`concurrent_writers_converge_on_the_highest_offset` both fail if the check is
removed. Every upload also declares its MD5, so GCS refuses a corrupted body.

### No silent offset reset

`auto.offset.reset` is `error`. `kafka.rs` overrides rdkafka's `rebalance` hook
and sets every new partition's start offset itself before assigning: the
earliest offset when the group has never committed there, the committed offset
when it is inside the log, and otherwise (`DATA_GAP`: retention deleted records
before they were staged, or the topic was recreated) it assigns the partition,
pauses it and logs `code="DATA_GAP"`. An operator resolves a gap by resetting
the group's offset for that partition. This has to happen inside the hook: once
librdkafka has raised the reset error for a partition it refuses to seek it, so
a start offset applied after assignment never takes.

### The folder comes from the first record, not the clock

The `dt=` folder (and `hour=`/`minute=` at finer granularity) is part of the
object name, so it must be the same on every upload of a range. It is the Kafka
timestamp of the range's **first** record (`Folder::for_first_record`). A
flush-time folder would put a partial range flushed before midnight and its
completion after midnight in different folders, stranding the partial as a
duplicate. Every re-read of a range starts at the range start, so the first
record is stable.

### Ops server and metrics

`observe.rs` holds `Health`, the probe and metrics routes and the axum server
on `OPS_ADDR` (default `0.0.0.0:8081`), which also serves the API. `main.rs`
starts it *before* loading definitions (the API answers 503 until then) and
stops it after the final flush, so `/readyz` reports 503 during shutdown rather
than vanishing. Each consume loop gets a `Heartbeat` from `Health::heartbeat`
and beats once per iteration; `/livez` fails if any running loop is silent for
10 minutes, which matches `max.poll.interval.ms`, so a liveness restart never
fires on a member the broker still considers alive. A paused or restarting
consumer has no heartbeat and cannot fail liveness.

Metrics are per consumer: `Metrics::register` adds one consumer's set to the
shared registry under a constant `consumer` label, and `unregister` removes it
when the loop ends. Registering the same consumer twice fails, so the
supervisor must finish stopping a consumer before starting it again.
The alert list is at the top of `observe.rs` — keep it there and in the README
in step.

Per-partition lag comes from librdkafka's statistics callback
(`ClientContext::stats`, every 15 s), not from querying the broker.
`consumer_lag` counts from the committed offset, or from the log start when the
group never committed, so a new group's backlog shows as lag. Parquet encoding
runs on `spawn_blocking`; the records move into the task and back, so a failed
upload keeps them.

`pipeline.rs` states these as rules 1–3 and tests each; the integration test
`a_partial_batch_is_not_committed_and_is_overwritten_when_the_range_completes`
proves the whole cycle against a real broker. If you change flush behaviour and
that test still passes, look again — it is the only test that would catch this.

### Two file layouts, one set of Kafka columns

`BatchPolicy::schema` picks `envelope` (parse the gateway envelope; failures are
flagged rows) or `raw` (store the value as-is, nothing is ever malformed).
`kafka.rs` decodes each record with the pipeline's mode, and `write_batch`
errors if a record was decoded for the other one. Both layouts take their
Kafka columns from one place (`kafka_fields` and `KafkaColumns` in
`parquet_writer.rs`), and `both_layouts_carry_identical_kafka_columns` keeps
them identical; add a provenance column there or nowhere. New columns go at
the **end** of a layout.

`encoding.rs` exists because `udp-gnome`'s raw layout was ambiguous: it stored
non-UTF-8 keys and header values as `"base64:…"`, which a text value can
imitate. Keys are a binary column here; a non-UTF-8 header value is a JSON
object.

### Runtime consumers

`consumers.rs` defines a consumer and decides what may change: `idle_ms`,
`max_age_ms` and `state` only. Everything that shapes object names or contents
(`topic`, `bucket`, `prefix`, `schema`, `range_size`, `granularity`,
`max_file_bytes`) is fixed at creation, and `ConsumerDef::patched` is where
that is enforced. Adding a field: decide which list it belongs in, and give the
stored form a default, because stored definitions ignore unknown fields (a
rolling upgrade must not drop them) while create requests reject them (typos).

`store.rs` is the compacted topic: last write wins, every instance replays it
at start and follows it, a write waits until it is read back, and the API
compares what it reads back with what it wrote to detect a concurrent write.
There is no conditional write in Kafka, so "the id is free" is checked against
the local table and can race; the read-back is the safety net. Invalid records
are skipped, keeping the previous definition.

`supervisor.rs` reconciles running consume loops with the active definitions
on every change: a changed, paused or deleted consumer is stopped (the normal
graceful flush), a changed one restarted. A failed loop restarts with backoff;
it never takes the others down. **Stops are bounded** by `STOP_TIMEOUT_MS`
(default 25 s): a consumer still flushing at the deadline is aborted, which
loses nothing because what it had not uploaded is uncommitted. Without the bound
a hung GCS held a stop for minutes (120 s request timeout, five attempts, one
partition after another). An aborted loop's metrics are unregistered by a drop
guard and its heartbeat is forgotten, or its restart would fail to register and
liveness would report it stalled. Seeds are written by `main.rs` only when the
definition topic has never been written (every partition's high watermark is
0), so a deleted seed stays deleted.

### Splitting ranges into parts

`pipeline.rs` cuts a range into parts of at most `max_file_bytes` by
`ParsedRecord::stored_bytes`, greedily and in offset order. That estimate uses
only consumed bytes (value length, key, headers, topic), never the encoder's
output, so the same records always split the same way. Part 0 keeps the plain
range name and parts 1+ are `.partK`, so growing a range never renames an
earlier part, and sealed parts (all but the last) are not re-uploaded. A
complete range commits only after its last part. This bounds file size, not
memory.

### Settings that are deliberately not configurable

`enable.auto.commit` and `auto.offset.reset` are forced in `kafka.rs`, and
the object-path template is hardcoded in `ObjectName::for_part`. Auto-commit
runs on a timer that knows nothing about the upload; a runtime path template
would let a config edit rename a range that was already written, turning the
next retry into a duplicate instead of an overwrite. Prefix, granularity,
schema and part size are per-consumer and fixed at creation for the same
reason. The `BATCH_*` and `GCS_BUCKET` values in `.env` are only the defaults
for new consumers and the seeds' values. `.env.example` documents each
omission.

## Upstream contract

**This service reads Kafka, not Redis.** (An earlier version of this file said
Redis — that is `pulse-conflux`'s job.) The authority is
`../pulse-infra/docs/stack-contract.md`; anything there is a breaking change for
four-plus repos.

- **Topics**: `ingestion-events`, `ingestion-signals`, `ingestion-logs` — 6
  partitions each, RF=3 with `min.insync.replicas=2` on `core`/`full`, RF=1 on
  `lite`. 6 divides by 1/2/3/6 so rebalancing is observable at any group size.
- **Auto-topic-creation is OFF upstream**: a misspelled topic is an error, not
  an empty stream.
- **This service owns its consumer group.** The stack creates none, so group
  creation, the rebalance listener and partition-revocation handling are all
  yours — and the rebalance listener is exactly where the commit-after-upload
  invariant gets violated if you are careless.
- **Staging readers**: the silver worker and downstream transformation scripts
  read these files. Both layouts are documented in the README; treat them like
  a published API.
- **Sink**: bucket `pulse-staging-local`, path
  `{prefix}/dt=YYYY-MM-DD[/hour=HH[/minute=MM]]/{partition}-{start}-{end}[.partK].parquet`;
  the seeds use prefix = topic and `day`, so the `ingestion-*` paths are
  unchanged. The
  date is the UTC date of the Kafka timestamp of the range's first record. The
  `ingestion-*` topics are on `LogAppendTime`, so that is the time the broker
  received it. The integration tests create their own topics on `CreateTime`
  and set timestamps explicitly; a topic on `LogAppendTime` would overwrite
  them.
- **Topic configs are contract**: `ingestion-*` carry
  `message.timestamp.type=LogAppendTime` and `retention.ms=86400000` locally;
  retention is this service's retry store (D7), so in production it must
  outlast the longest GCS outage to be ridden out. `pulse-infra`'s
  `make verify` check 7 asserts them.
- The word is **staging**, never "bronze" — a transient landing pad with no
  retention promise.
- **The gateway's Kafka producer is in development** (`pulse-gateway`, specced
  as D8–D13; a `queue.Producer` interface exists but there is no Kafka client
  dependency yet). Until it lands, its only live producer is Redis and these
  topics are fed by this service's own tests and `pulse-client` — so an empty
  topic locally is expected, not a bug. Re-check the gateway before assuming a
  consume-loop problem.

## Local development

```bash
cd ../pulse-infra && make up PROFILE=core    # Kafka + fake GCS: this service's world
```

From the host, brokers are `localhost:19092,19093,19094`; inside the stack's
Docker network they are `kafka-1:9092,kafka-2:9092,kafka-3:9092`. GCS is
`localhost:4443` / `fake-gcs:4443`, unauthenticated.

**Develop against the emulator; GCS auth is validated at dev deployment.** That
is a deliberate decision, not an oversight. The emulator has no IAM, serves
plain HTTP, and returns different error bodies, so scopes, ADC, token refresh,
401-vs-403-vs-429 handling and TLS get their first real exercise in the dev
environment — see `../pulse-infra/docs/divergences.md`. Build the upload path so
the endpoint and credentials are configuration (`STORAGE_EMULATOR_HOST` already
is), and keep auth/retry handling separable from batching so dev-deploy findings
land in one place. A green local run still says nothing about auth.

## Conventions

- Copy `.env.example` to `.env`; both `.env` and `.env.*` are gitignored, with
  `!.env.example` keeping the template committable. Every contract value is
  required with no default — a wrong default looks like it worked.
- `clippy -D warnings` and `cargo fmt --check` are the bar; both are clean now.
- Config parsing lives in free functions rather than methods because the process
  environment is global: tests that mutate it concurrently corrupt each other,
  and the free functions are what make it testable at all.
- `BatchRange` has exactly one constructor (`containing`) and private fields.
  Boundaries are never caller-chosen — that is the point of the type.
