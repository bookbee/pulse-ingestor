# pulse-ingestor

Consumes telemetry events from Kafka and writes Parquet batches to GCS staging.

> **Status: working against the local stack.** The full path runs — consume →
> batch → Parquet → GCS → commit — and is verified end to end against a real
> 3-broker Kafka cluster and the GCS emulator. Real GCS **auth** is the
> remaining gap, scheduled for the dev deployment.

## What it does

It reads the three `ingestion-*` topics, groups each partition's messages into
fixed offset ranges, writes each range as a Parquet file, and uploads it to a
deterministic object name in the staging bucket.

"Staging" is a transient landing pad with no retention promise — downstream
workers read from it and it is not a system of record. The word is *staging*,
never "bronze".

## Status in detail

| Module                    | What it does                                                                                      |
| ------------------------- | ------------------------------------------------------------------------------------------------- |
| `src/batching.rs`       | `BatchRange` + `ObjectName` — fixed offset boundaries and the object names derived from them |
| `src/config.rs`         | Contract values from the environment, no silent defaults, every problem reported at once          |
| `src/envelope.rs`       | The gateway's wire envelope; an unparseable record becomes a value, not an error                  |
| `src/parquet_writer.rs` | The two staging file layouts, `envelope` and `raw`, sharing one set of Kafka columns              |
| `src/encoding.rs`       | How values, keys and headers that may not be text are stored unambiguously                        |
| `src/pipeline.rs`       | Accumulate → upload → commit, generic over a sink and a committer                               |
| `src/sink.rs`           | GCS over the JSON API; emulator and real GCS are one code path                                    |
| `src/kafka.rs`          | Consumer, rebalance callback, consume loop, commits                                               |
| `src/observe.rs`        | Per-consumer Prometheus metrics, liveness/readiness, and the HTTP server                          |
| `src/consumers.rs`      | Consumer definitions: fields, validation, what may change, the seeds                              |
| `src/store.rs`          | Definitions in a compacted Kafka topic, read back by every instance                               |
| `src/supervisor.rs`     | Runs each active definition as its own consume loop and group; restarts failures                  |
| `src/api.rs`            | `/v1/consumers` for Meta Pulse, behind an API key                                                 |
| `Dockerfile`            | Multi-stage build; 125MB Debian runtime, non-root, exposes the ops port 8081                      |
| `Makefile`              | Every command below; auto-detects a host toolchain                                                |

**139 unit tests** run with no stack and no network — every correctness rule is
stated against fakes. **12 integration tests** drive the same code through the
real cluster and emulator, and **10 failure scenarios** (`tests/failures.rs`)
prove the rules under GCS outages and hangs, stops, pauses, changes, deletes,
missing topics, new partitions and SASL. An opt-in **load test** checks that
sustained load is staged exactly once.

The layering is the point: `batching`, `envelope` and `parquet_writer` are pure,
and `pipeline` is generic over its sink and committer, so the rules that matter
are tested without a broker in the loop.

### Not done yet

- **Real GCS auth is unverified.** `sink::ApplicationDefaultCredentials` takes a
  service-account file or the metadata server (GKE Workload Identity) through
  `object_store`. The emulator has no IAM, so its first real test is the dev
  deployment.
- **Kafka TLS is unverified.** `KAFKA_SECURITY_PROTOCOL` and friends map to
  librdkafka (PLAIN and SCRAM; no Kerberos). SASL is verified against
  `pulse-infra`'s SCRAM-SHA-512 listener (`kafka-N:9094`); the local brokers
  offer no TLS, so `sasl_ssl` and the CA settings are untested.

## The design invariant

**Commit after upload, never before.** An offset committed ahead of a durable
write is silent data loss the next time the partition moves. The sequence is:

1. accumulate a **fixed** offset range
2. write Parquet
3. upload to the deterministic object name
4. *then* commit `BatchRange::commit_offset()` — which is `end + 1`, because
   Kafka commits the next offset to read

Crash anywhere before step 4 and the range is re-read and re-uploaded to the
same object name, overwriting cleanly.

### Why the boundaries are fixed

That guarantee holds only if batch boundaries are reproducible. A consumer that
batches "whatever is buffered when the timer fires" assembles `[4711, 9993]`
where a previous attempt had `[4700, 9999]` — two differently-named objects
covering overlapping events. That is duplication rather than an overwrite, and it
cannot be fixed after the fact.

So `start = (offset / range_size) * range_size`, always. A partial trailing batch
is written to the **same name its full range would use**, so completing it later
overwrites in place instead of stranding a duplicate.

This was chosen explicitly over the alternative — batch freely and deduplicate
downstream in the silver worker. Making batching timing- or size-driven silently
breaks staging as a source of truth, so revisit that decision before changing it.

## Consumers

What is consumed is configured at runtime, not in `.env`. A **consumer** reads
one topic into one prefix of a bucket, in its own Kafka consumer group,
`pulse-ingestor-<id>`. Definitions live in the compacted topic
`pulse-ingestor-consumers`, keyed by id; every instance reads it at start and
follows it, runs every active consumer, and Kafka shares each group's
partitions between the instances.

| Field            | Default                | Can change? |
| ---------------- | ---------------------- | ----------- |
| `id`             | required; `a-z 0-9 -`  | no          |
| `topic`          | required               | no          |
| `bucket`         | `GCS_BUCKET`           | no          |
| `prefix`         | the topic              | no          |
| `schema`         | `envelope` (or `raw`)  | no          |
| `range_size`     | `BATCH_OFFSET_RANGE`   | no          |
| `granularity`    | `day` (`hour`, `Nm`)   | no          |
| `max_file_bytes` | `BATCH_MAX_FILE_BYTES` (128 MiB) | no |
| `idle_ms`        | `BATCH_MAX_IDLE_MS`    | yes         |
| `max_age_ms`     | `BATCH_MAX_AGE_MS`     | yes         |
| `state`          | `active` (or `paused`) | yes         |

The fields that cannot change decide object names or contents: changing one
would turn the next upload of a partial range into a duplicate, or rewrite it
with a different schema. To change one, create a new consumer.

The first time an instance finds the definition topic never written, it
writes the three `ingestion-*` topics as **seed** consumers, so a fresh
deployment stages exactly what it did before. A deleted seed stays deleted.

### The API

All under `/v1/consumers`, with the key in `X-API-Key`:

| Request                        | Does                                                           |
| ------------------------------ | -------------------------------------------------------------- |
| `GET /v1/consumers`            | Every definition, with its status on the answering instance    |
| `POST /v1/consumers`           | Create: 201, or 409 if the id or the bucket and prefix are taken, 422 if invalid |
| `GET /v1/consumers/{id}`       | One definition, plus the group's lag per partition from the brokers |
| `PATCH /v1/consumers/{id}`     | Change `idle_ms`, `max_age_ms` or `state`; 422 for anything else |
| `POST /v1/consumers/{id}/pause` and `/resume` | Stop or restart consuming; committed offsets stay put |
| `DELETE /v1/consumers/{id}`    | 204. Staged objects are kept                                   |

```bash
curl -H "X-API-Key: $API_KEY" -X POST localhost:8081/v1/consumers \
  -d '{"id": "orders", "topic": "orders", "schema": "raw", "granularity": "5m"}'
```

Writes are last-write-wins. After writing, the API reads the definition back;
if a concurrent write to the same id won, it answers 409 with the winner.

## Object layout

```
{prefix}/dt=YYYY-MM-DD[/hour=HH[/minute=MM]]/{partition}-{start_offset}-{end_offset}[.partK].parquet
```

The prefix defaults to the topic, and the seeds use `day`, so the
`ingestion-*` paths are unchanged:

```
gs://pulse-staging-local/ingestion-events/dt=2026-09-13/0-0-9999.parquet
```

The date is the UTC date of the Kafka timestamp of the range's **first record**,
not the flush time, so every upload of a range lands in the same folder. With the
topic on `LogAppendTime` that is when the broker received the record.

**Large ranges are split.** When a range holds more than `max_file_bytes` of
row data (estimated from the consumed bytes, before compression), it is written
as part 0 under the range's own name, then `.part1`, `.part2`, …. Parts are cut
in offset order, so a range that grows only ever changes its last part, and a
re-read range splits exactly as before. A reader should treat
`{partition}-{start}-{end}*.parquet` as one range. The limit bounds file size,
not memory: a range is held whole until it commits.

## File layouts

Each consumer has a **schema mode**, fixed at creation (changing it would
change the schema of objects that are overwritten in place). The seeds use
`envelope`.

**`envelope`** parses the gateway's envelope: `event_id`, `gateway_id`,
`received_at`, `retry_count`, `stream_name`, `event_header` and `payload` (both
JSON text), plus `malformed` and `malformed_reason`. A value that is not an
envelope is kept as a flagged row, never dropped.

**`raw`** stores the value as produced, for topics the gateway does not write:

| Column             | Meaning                                                         |
| ------------------ | --------------------------------------------------------------- |
| `payload`          | The value as text if it is UTF-8, else base64; null for a tombstone |
| `payload_encoding` | `utf8`, `base64` or `null`                                      |

**Both** end with the same Kafka columns, identical in name and type, so a
reader can trace any row to its offset without knowing the mode:

| Column            | Type                    | Notes                                                       |
| ----------------- | ----------------------- | ----------------------------------------------------------- |
| `kafka_topic`     | string                  |                                                             |
| `kafka_partition` | int32                   |                                                             |
| `kafka_offset`    | int64                   |                                                             |
| `kafka_timestamp` | timestamp(ms, UTC)      | Null when the broker supplied none                          |
| `kafka_key`       | binary                  | Raw bytes; null when there is no key                        |
| `kafka_headers`   | string (JSON)           | `[[name, value], …]`, broker order, duplicates kept. A value is a string if UTF-8, `{"base64": "…"}` if not, `null` if absent |
| `ingested_at`     | timestamp(µs, UTC)      | When this file was built                                    |

In `envelope` files `kafka_key` and `kafka_headers` are the last two columns,
appended after the original fourteen, so a reader that goes by position is
unaffected.

## Configuration

Copy `.env.example` to `.env`. Every contract value is required and has no
default — a wrong default looks like it worked.

| Variable                                          | Meaning                                                        |
| ------------------------------------------------- | -------------------------------------------------------------- |
| `KAFKA_BOOTSTRAP_SERVERS`                       | Comma-separated broker list                                    |
| `KAFKA_TOPIC_EVENTS` / `_SIGNALS` / `_LOGS` | Seed consumers' topics                                         |
| `CONSUMERS_TOPIC`                               | The compacted definition topic                                 |
| `API_KEY` / `API_KEY_FILE`                      | The consumer API's key, 16+ characters                         |
| `BATCH_OFFSET_RANGE`                            | Default range width, in offsets                                |
| `BATCH_MAX_IDLE_MS`                             | Default wait before flushing a partial trailing batch          |
| `BATCH_MAX_AGE_MS`                              | Default upper bound on how long a partial batch waits          |
| `BATCH_MAX_FILE_BYTES`                          | Default part size; 128 MiB                                     |
| `GCS_BUCKET`                                    | Default staging bucket                                         |
| `STORAGE_EMULATOR_HOST`                         | Optional;`host:port` of a GCS emulator. Unset means real GCS |
| `OPS_ADDR`                                      | Optional; HTTP listener, default `0.0.0.0:8081`                |
| `STOP_TIMEOUT_MS`                               | Optional; bound on a stop's final uploads, default 25000. Unfinished ones are abandoned, which loses nothing (they are uncommitted) |

The batch and bucket settings are **defaults** for new consumers. Each
consumer stores its own copy, so editing them does not change an existing
consumer. `KAFKA_CONSUMER_GROUP` is gone (each consumer has its own group), and
is rejected if still set.

`RUST_LOG` sets the tracing filter (`pulse_ingestor=debug,rdkafka=warn` to see
every consumed offset).

Three settings are deliberately **not** configurable: `enable.auto.commit=false`
and `auto.offset.reset=error` are forced in `src/kafka.rs`, and the object-path
template is hardcoded in `ObjectName::for_range`. Auto-commit runs on a timer that knows
nothing about whether the upload succeeded, and a runtime path template would let
a config edit rename a range that was already written — turning the next retry
into a duplicate instead of an overwrite. `.env.example` explains each omission
where the key would otherwise have been.

## Operating it

One HTTP listener (`OPS_ADDR`, default `0.0.0.0:8081`) serves the API above
and, without a key:

| Path       | Meaning                                                                                       |
| ---------- | --------------------------------------------------------------------------------------------- |
| `/readyz`  | 200 once the definitions are loaded; 503 from the stop signal on, while the final flush runs  |
| `/livez`   | 503, naming the consumer, when any consume loop has not turned for 10 minutes                 |
| `/metrics` | Prometheus text format, all series prefixed `pulse_ingestor_` and labelled `consumer`         |

What to alert on:

- **`partition_fetching == 0`** for an assigned partition: it is not being
  consumed (a `DATA_GAP`, or retention outran consumption).
- **`consumer_lag` growing.** Latest offset minus committed offset. Commits
  follow uploads, so this is what is not yet safely staged; up to one range per
  partition is normal.
- **`data_gaps_total`** or **`upload_failures_total{class="auth"}`** increasing
  at all.

Also exported: records and malformed records by topic, uploads by kind
(`complete`/`partial`), upload bytes and seconds histograms, failures by class,
commits, superseded uploads, revocations, buffered records/partitions, and
`read_lag`. Partition series come from librdkafka's statistics every 15 s and
disappear when the partition moves to another instance; a deleted consumer's
series disappear with it.

A consumer whose loop fails (an upload that keeps failing, say) is restarted
with backoff from 1 s to 60 s, and the others carry on; its `local.last_error`
in the API says why.

On SIGTERM the instance goes unready and stops every consumer together: each
uploads and commits its complete ranges, uploads partial ranges without
committing them, and exits.

## Running it

Everything goes through `make`, and every target works with or without a Rust
toolchain on your machine — `make where` says which one you are getting.

```bash
make infra-up             # shared stack: Kafka + fake GCS (PROFILE=core)
cp .env.example .env      # defaults target the local stack
make run                  # run the service
```

`make help` lists every target. The ones you will use:

| Target                          | What it does                                           |
| ------------------------------- | ------------------------------------------------------ |
| `make run`                    | Run the service against the local stack                |
| `make image`                  | Build the production container image                   |
| `make run-image`              | Run that image against the local stack                 |
| `make test`                   | 139 unit tests — no stack, no network                  |
| `make test-one NAME=…`       | One test by name substring                             |
| `make test-integration`       | 12 integration tests and 10 failure scenarios — needs the stack |
| `make test-load`              | Sustained load, release build; size with `LOAD_TOPICS`, `LOAD_RECORDS_PER_SEC`, `LOAD_SECONDS`, … (see `tests/load.rs`) |
| `make check`                  | `fmt-check` + `lint` + `test`, what CI would run |
| `make infra-up/-down/-health` | Wrappers over`../pulse-infra`                        |

### Host or container — the addresses differ

This is the one thing that catches people out:

| Running                           | Kafka               | GCS                |
| --------------------------------- | ------------------- | ------------------ |
| On your laptop                    | `localhost:19092` | `localhost:4443` |
| Inside the`pulse-infra` network | `kafka-1:9092`    | `fake-gcs:4443`  |

`.env` holds the **host** addresses, so a native `cargo run` needs no edits. The
container targets inject the in-network addresses as explicit `-e` overrides —
`dotenvy` never overrides a variable that is already set, so those win over the
bind-mounted `.env`. Without that override, a containerised run would dial
`localhost:19092` *inside its own container* and fail looking like a dead broker.

## Build and test

With no toolchain installed, every target runs in a throwaway `rust:1-bookworm`
container against three cached named volumes — registry, rustup toolchain, and
target dir. That cache is why a cold dependency build costs ~90 seconds and a
code change rebuilds in under ten. `CARGO_TARGET_DIR` points away from the bind
mount so container artifacts never collide with the host.

Install a toolchain (see below) and the same `make` targets shell out to your
local `cargo` instead — nothing in the crate depends on the container.

Debian rather than Alpine, unlike `pulse-gateway`: `rdkafka` compiles librdkafka
from source, and musl makes that more fragile for no gain here.

### Optional: a native toolchain

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
brew install cmake        # librdkafka's build needs it
```

Then `make where` reports the host toolchain and `make run` uses it directly,
reading `.env` as-is.

## Local development

```bash
cd ../pulse-infra && make up PROFILE=core   # Kafka + fake GCS
```

From the host, brokers are `localhost:19092,19093,19094`; inside the stack's
Docker network they are `kafka-1:9092,kafka-2:9092,kafka-3:9092`. The GCS
emulator is `localhost:4443` / `fake-gcs:4443`, unauthenticated.

The multi-broker default is deliberate: a single broker cannot exercise
consumer-group rebalancing or ISR behaviour, which is exactly what this service's
correctness depends on.

**GCS auth is validated at dev deployment, not locally.** The emulator has no
IAM, serves plain HTTP, and returns different error bodies, so scopes, ADC, token
refresh, 401-vs-403-vs-429 handling, and TLS get their first real exercise in the
dev environment. That is a deliberate decision — see
`../pulse-infra/docs/divergences.md`. A green local run says nothing about auth.

**Topics may be empty locally, and that is expected.** The gateway's Kafka
producer is still in development (`pulse-gateway`, specced as D8–D13), so until
it lands these topics are fed only by this service's own tests and
`pulse-client`. The integration tests create and delete their own throwaway
topics rather than using the contract ones, so their assertions do not depend on
what previous runs left behind.

## Cross-repo contract

`../pulse-infra/docs/stack-contract.md` is the authority for every topic name,
port, bucket, and object path. Anything on that page is a breaking change for
four-plus repositories — read it before renaming a key in `.env.example`.

Sibling services: `pulse-gateway` (HTTP ingest), `pulse-conflux` (Redis/Kafka
aggregator), `pulse-client`, `pulse-infra` (local stack).
