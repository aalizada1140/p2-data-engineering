# Streaming Data Engineering Pipeline

[![CI](https://github.com/aalizada1140/p2-data-engineering/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/aalizada1140/p2-data-engineering/actions/workflows/ci.yml)
[![Docker integration](https://github.com/aalizada1140/p2-data-engineering/actions/workflows/integration.yml/badge.svg?branch=main)](https://github.com/aalizada1140/p2-data-engineering/actions/workflows/integration.yml)

**Student:** Atlaz Alizada  
**Student ID:** M2026200728  
**Student-specific parameters:** `2026200728 mod 3 = 2` → **tumbling window 120 seconds**, **allowed lateness 60 seconds**.

A completely dockerized streaming pipeline built with Python, Apache Kafka, PostgreSQL
and Pandas. A deterministic simulator produces timestamped events and deliberately
injects late, out-of-order and malformed data. A Python consumer validates the stream,
computes event-time tumbling windows per entity, keeps late data separate, and writes
idempotent results to PostgreSQL. A Pandas script independently recomputes the expected
state from the replay file and compares it with what the consumer wrote.

```
simulator ──► replay file (JSONL) ──► Kafka producer ──► topic "events" (3 partitions)
                                                                   │
                                                                   ▼
                                            Python consumer (manual offset commit)
                                                                   │
                          ┌──────────────┬───────────────────────────┼──────────────────┐
                          ▼              ▼                           ▼                  ▼
                    dead_letters   window_results              late_events        watermark_state
                         │              │                           │                  │
                         └──────────────┴───────────┬───────────────┴──────────────────┘
                                                    ▼
                                               PostgreSQL
                                                    ▲
                          replay file ──► Pandas verify.py ──┘
```

## Quick start

Prerequisites: Docker Engine / Docker Desktop with Compose v2.

```bash
docker compose up --build
```

This single command starts Kafka (KRaft), PostgreSQL, applies the SQL migrations, starts
the producer and starts the consumer. The producer writes the deterministic replay file
to the `replay_data` volume and replays one hour of simulated event time in about one
minute (`REPLAY_SPEED=60`). The producer exits when it has published all messages; the
consumer keeps running.

In a second terminal, verify the database against the replay file. The verification
waits for up to 300 seconds while the consumer catches up:

```bash
docker compose --profile verify run --rm verify
```

A successful run ends with a line similar to:

```text
VERIFICATION PASSED: 120 windows, 360 late events and 144 dead letters match the Pandas recomputation
```

Inspect the results directly:

```bash
docker compose exec postgres psql -U pipeline -d pipeline -c \
  "SELECT count(*) AS windows FROM window_results;"

docker compose exec postgres psql -U pipeline -d pipeline -c \
  "SELECT reason, count(*) FROM dead_letters GROUP BY reason ORDER BY reason;"
```

Read the consumer log and the throughput statistics:

```bash
docker compose logs -f consumer
docker compose exec consumer python -m app.measure --minutes 60
```

Reset everything, including the PostgreSQL named volume and the replay file:

```bash
docker compose down -v
```

The producer always regenerates the same deterministic stream for the same configuration.
Re-running `docker compose up` without `down -v` is safe: all event, window, late-event and
dead-letter writes are idempotent. Use `docker compose down -v` when you change the seed,
the generation horizon, the fault shares or other event-source settings.

### Configuration

All settings have local development defaults. Copy `.env.example` to `.env` only if you
need overrides; `.env` is git-ignored. The compose network does not publish PostgreSQL or
Kafka ports to the host and PostgreSQL uses trust authentication on the private compose
network, so no password or other credential is committed to the repository. A shared
deployment should switch PostgreSQL to password authentication and supply the password
from a git-ignored `.env` or a secret manager.

| Variable | Default | Purpose |
|---|---|---|
| `STUDENT_ID` | `M2026200728` | Selects window/lateness parameters from the brief's mod-3 table |
| `SEED` | `42` | Seed for the deterministic simulator and fault injection |
| `GEN_START` | `2026-01-01T00:00:00Z` | First event timestamp |
| `GENERATE_SECONDS` | `3600` | Length of the simulated event-time stream |
| `EVENTS_PER_ENTITY_PER_SECOND` | `1` | Source rate per entity |
| `ENTITIES` | `sensor-001,...,sensor-004` | Entity IDs |
| `REPLAY_SPEED` | `60` | Event-time seconds per wall-clock second; `0` disables pacing |
| `MALFORMED_FRACTION` | `0.01` | Share of messages replaced by malformed payloads |
| `LATE_FRACTION` | `0.05` | Share of messages delayed and made late |
| `LATE_BEYOND_SHARE` | `0.5` | Target share of delayed events released after window closure |
| `KAFKA_PARTITIONS` | `3` | Topic partition count |
| `BATCH_SIZE` | `500` | Maximum Kafka records per consumer batch / DB transaction |
| `CONSUMER_GROUP` | `window-aggregator` | Kafka consumer group |

## Event source and producer

### Source choice

The event source is a deterministic simulator, chosen because it needs no external service,
can be replayed exactly, and can inject faults reproducibly. It models four sensors
(`sensor-001` ... `sensor-004`) that emit one reading per second. Values follow a slowly
changing sine wave plus seeded Gaussian noise and are rounded to three decimals.

Each valid event has exactly the fields required by the brief:

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | Unique event identifier (`evt-00000000`, ...) |
| `entity_id` | string | Entity/sensor identifier |
| `event_ts` | integer | Event timestamp in milliseconds since the Unix epoch |
| `value` | number | The single numeric measurement |

A valid payload looks like this:

```json
{"event_id":"evt-00000000","entity_id":"sensor-001","event_ts":1767225600000,"value":49.347}
```

The producer saves every line of the stream to `/data/replay/events.jsonl` in the
`replay_data` volume. A line contains the scheduled publication time, the stable source
message id, the message key and the exact payload bytes:

```json
{"publish_at_ms":1767225600000,"message_id":"evt-00000000","key":"sensor-001","payload":"{\"event_id\":\"evt-00000000\",...}"}
```

The manifest `/data/replay/manifest.json` records the seed, window/lateness parameters,
fault shares, exact counts, the SHA-256 of the replay file and the format version. It is
written atomically together with the replay file. With the default settings the stream
has 14,400 messages: 14,256 valid events, 144 malformed messages, 720 late events
(360 released within the allowance, 360 after the window closed) and 13,536 ordinary
valid events.

The producer then replays the file into Kafka. `REPLAY_SPEED` is the number of event-time
seconds simulated per wall-clock second; the default `60` replays one hour of data in one
minute. A value of `0` disables pacing, which was used for the throughput measurement.

### Partition count, message key and ordering

The topic is created explicitly by the producer and consumer code with **3 partitions**
(`app/config.py`, `app/kafka_utils.py`) and the broker has topic auto-creation disabled.
The message key is **`entity_id`** (`app/producer/main.py`).

* Three partitions allow up to three consumers in one consumer group to process the four
  entities in parallel, while keeping every entity's state owned by a single partition.
* `entity_id` as the key guarantees that all events of one entity go to the same partition.
  Kafka preserves append order within a partition, so the consumer sees each entity's
  events in the order the producer sent them.
* The producer creates out-of-order data by delaying selected events *before* sending
  them. Once a message is sent it is never reordered; the ordering guarantee is about
  Kafka delivery order, not the injected event-time disorder.
* Because window state is per entity, the consumer uses a **per-entity event-time
  watermark**. The partition key makes that watermark deterministic: all events belonging
  to an entity arrive in one ordered partition. A global watermark over all partitions
  would let fetch progress in one partition close another entity's window prematurely and
  would make replay-based verification depend on Kafka fetch interleaving.

The full justification is in [`DESIGN.md`](DESIGN.md).

### Fault injection

Faults are selected with `random.Random(seed + 1)` in a fixed order, so the same seed and
configuration always produce byte-identical payloads, publish times and ordering
(`app/generator.py`). Non-zero shares are rounded up with `ceil`, so the default settings
inject at least the required 5% late and 1% malformed events even for a small stream.

* **Malformed (default 1%, 144 messages).** A selected base event is replaced with one of
  eight malformed shapes: truncated JSON, a missing `value`, a string `value`, a string
  `event_ts`, an empty entity id, a negative timestamp, plain non-JSON text, or an empty
  event id. Every malformed message still carries its source `message_id` as a Kafka
  header.
* **Late / out-of-order (default 5%, 720 messages).** The event is removed from its
  original position and released later, at the timestamp of a newer **normal event of the
  same entity**. Releasing at that anchor timestamp guarantees that the event is
  out-of-order and late with respect to that entity's watermark. Half of the late events
  (`LATE_BEYOND_SHARE=0.5`) are released at or after `window_end + allowed_lateness`, so
  their windows are already closed; the others are released after the watermark passes
  the event timestamp but before the window closes. Both groups exercise different
  branches of the lateness rule.

All late events are valid events; they are only delivered late. Malformed messages never
advance any watermark because they have no trustworthy event timestamp. The defaults meet
the brief's requirement that some late events arrive after the allowance has expired.

## Consumer: validation, windows and late data

### Validation and dead letters

`app/validation.py` implements pure validation rules:

* payload must decode as UTF-8 and parse as a JSON object;
* `event_id` and `entity_id` must be non-empty strings of at most 128 characters;
* `event_ts` must be an integer in `[2000-01-01, 2100-01-01]` epoch milliseconds;
* `value` must be a finite JSON number; booleans are not numbers;
* unknown extra fields are ignored.

Invalid messages are written to `dead_letters` with the raw payload, the Kafka
topic/partition/offset, the message's stable `message_id` header and one or more reason
codes such as `invalid_json`, `missing_value`, `invalid_event_ts`, `non_finite_value` or
`invalid_utf8`. A malformed message is never silently dropped. The consumer loop catches
all parsing failures and continues with the next record, so a burst of malformed messages
cannot stop the consumer or corrupt its results.

Dead letters are idempotent by `message_id`. The simulator's source event id is sent in a
Kafka header even for broken payloads; replaying the same deterministic stream at new Kafka
offsets therefore does not create duplicate dead-letter rows. For messages without the
header, the consumer falls back to a stable Kafka-position key.

### Windowing and the watermark rule

Windows are tumbling, half-open and anchored at the Unix epoch
(`[k * window, (k + 1) * window)`), assigned by `app/windowing.py`. For student
`M2026200728` the size is 120 seconds and the allowed lateness is 60 seconds.

For each entity the consumer tracks the maximum valid event timestamp it has seen
(`watermark_state` in PostgreSQL; per-entity state in `app/repository.py`):

```
entity_watermark = max_event_ts_of_entity - allowed_lateness
window is closed  <=>  entity_watermark >= window_end
                  <=>  max_event_ts_of_entity >= window_end + allowed_lateness
```

This is implemented by `is_window_closed()` in `app/windowing.py`. Valid events whose
window is still open are stored in `events` and included in a recomputed window aggregate
in `window_results`. Valid events whose window has already closed are stored in
`late_events` with the receiving entity's maximum event timestamp, the watermark at
arrival and the reason `window_closed_at_arrival`; they are never mixed into window
results. Late-within-allowance events update the correct older window even though the
watermark has already passed their event timestamp.

Per-entity watermarks match the keyed window state and the three-partition keying. If an
entity were to stop producing forever, its windows would not have a newer event to close
them; the simulator always advances every entity, and a production extension could add an
idle-source timer or an external watermark.

### Window aggregates

Each `window_results` row is keyed by `(entity_id, window_start)` and stores `window_end`,
`event_count`, `value_sum` and `value_avg`. The consumer computes the aggregate in Python
(`app/windowing.py: aggregate_values`) from the accepted events in that window. It always
recomputes and upserts the complete aggregate; it never increments a counter. This is what
makes reprocessing a batch safe.

## PostgreSQL tables and safe sink

SQL migrations live in `migrations/` and are applied by `app/migrate.py`, which records
each filename in `schema_migrations` exactly once.

| Table | Purpose and key |
|---|---|
| `events` | Accepted valid events; `event_id` primary key. Used as the deduplicated source for window recomputation. |
| `window_results` | Tumbling-window aggregates; primary key `(entity_id, window_start)`. |
| `late_events` | Valid events received after their window closed; `event_id` primary key, plus arrival watermark metadata. |
| `dead_letters` | Invalid/malformed messages; `message_id` unique, plus raw payload, Kafka position and reasons. |
| `watermark_state` | Per-entity maximum valid event timestamp; primary key `entity_id`. |
| `consumer_metrics` | One throughput sample per processed batch. |

### Order of operations

For every batch, the consumer (`app/consumer/main.py`):

1. polls up to `BATCH_SIZE` records;
2. validates and applies the whole batch in one PostgreSQL transaction
   (`app/repository.py`), including per-entity watermark state;
3. only after that transaction commits, commits the Kafka offsets of the batch;
4. only after the offset commit, records a throughput metric sample.

The database transaction is idempotent:

* accepted events use `INSERT ... ON CONFLICT (event_id) DO NOTHING`;
* a window row is recomputed from accepted `events` and upserted with
  `ON CONFLICT (entity_id, window_start) DO UPDATE`;
* late events are unique by `event_id`;
* dead letters are unique by the stable `message_id`;
* per-entity watermarks are updated with a greatest-value upsert.

If the consumer is killed after the PostgreSQL commit but before the Kafka offset commit,
Kafka redelivers the batch. Already accepted or already late events are detected before
they could be reclassified, and the recomputation/upsert produces the same rows. If the
consumer is killed before the database transaction commits, PostgreSQL rolls back and the
batch is redelivered. The producer also enables idempotent delivery (`acks=all`,
`enable.idempotence=true`).

The delivery guarantee is **at-least-once Kafka delivery with idempotent, atomic
PostgreSQL writes — effectively exactly-once results for the stored tables**. There is no
Kafka transaction spanning the database, so the offset commit window is still at-least-once
by design; it is made harmless by the sink's idempotency. A stronger design would store
Kafka offsets in the same PostgreSQL transaction (or use Kafka transactions and
`send_offsets_to_transaction`) and increase the topic replication factor beyond the
single-node local value of 1.

## Verification and measurements

### Verification

```bash
docker compose --profile verify run --rm verify
```

`app/verify.py` reads the replay JSONL with Pandas, re-implements the validation and
per-entity event-time rules independently, and computes the expected `window_results`,
`late_events` and dead-letter multiset. It never reads `window_results` to derive its
expectation and does not import the consumer's validation or windowing modules. It then
compares counts, sums and averages (with a small floating-point tolerance), late event IDs
and dead-letter payloads against PostgreSQL. It retries while the consumer is still
catching up for up to `VERIFY_WAIT_SECONDS` seconds (300 in compose).

### Measured throughput

The measurement was taken with the default 14,400-message replay, published unthrottled
(`REPLAY_SPEED=0`) into the three-partition topic while one consumer processed batches of
500. The consumer's per-batch `batch_seconds` is the time from after the poll to the end of
the PostgreSQL transaction and the synchronous offset commit. `python -m app.measure`
reported:

```text
Samples: 29
Processed records: 14400
Time spent processing (DB transaction + offset commit): 3.253 s
Throughput: overall=4426.7 ev/s, median batch=4717.6 ev/s, max batch=5504.6 ev/s
```

Environment: Windows 10 Pro, Python 3.12.14, Apache Kafka 4.2.2 (single-node KRaft) and
PostgreSQL 16.16 on the same host, native processes. Docker was not available on the host
used for the throughput measurement, so that number excludes container overhead. The
containerized path itself is exercised by the Docker integration workflow in GitHub
Actions, which builds and runs the full Compose stack and then executes the Pandas
verification. The measured 4.4k events/s is above the default replay rate
(4 entities × 1 event/s × 60× compression = 240 events/s), so the consumer is not the
bottleneck at the default speed.

The limit is the single consumer instance and its per-batch synchronous work: one
PostgreSQL transaction that re-reads and recomputes the affected windows, followed by one
synchronous Kafka offset commit. At very high input rates, throughput can be raised by
increasing `BATCH_SIZE`, using more partitions/consumers (each entity must remain on one
partition) and reducing window recomputation cost. The local Kafka replication factor is
1, so broker loss is a durability limit; production would use replication factor 3.

### Safe-sink evidence collected while preparing the submission

* With the default 14,400-message replay, a second full publish of the same deterministic
  stream left all table counts unchanged (`events=13896`, `window_results=120`,
  `late_events=360`, `dead_letters=144`) and verification still passed.
* A separate 2,400-message run was killed mid-replay. Before the kill the database already
  contained 934 accepted events, 12 windows, 33 late events and 11 dead letters. After
  restarting the consumer with the same group, verification passed with 20 windows,
  60 late events, 24 dead letters and 2,316 accepted events.
* The same verification passed for the 14,400-message stream after the final code changes.

## Tests, CI and Git workflow

Run the unit tests without Kafka or PostgreSQL:

```bash
python -m venv .venv
# activate the environment, then:
pip install -r requirements-dev.txt
pytest
```

The suite contains 45 tests. It covers the student-ID parameter table, window boundaries
and watermark closure, validation and reason codes, deterministic generation and fault
floors, per-entity generator classification, replay/manifest writing, Pandas expected-state
recomputation and mismatch reporting. The windowing and lateness logic is in pure modules
and is therefore unit-testable without a broker or database.

`.github/workflows/ci.yml` runs `pytest` on every `pull_request` and on pushes to `main`.
The workflow installs Python 3.12 and the development requirements, including the runtime
dependencies used by `app/verify.py`, but starts no broker or database.

`.github/workflows/integration.yml` is the end-to-end container check. On every pull
request and push to `main`, GitHub's Ubuntu runner builds the Docker image, starts the full
Compose stack (Kafka, PostgreSQL, migrations, producer, consumer), waits for the producer
to exit successfully, runs `docker compose --profile verify run --rm verify`, and tears the
stack down. It uses `REPLAY_SPEED=0` so the 14,400-message replay is not artificially
slowed in CI; the event-time results are unchanged. This workflow is what proves the
single-`docker compose up` deployment path.

History was developed on feature branches and merged into `main` with merge commits
(`--no-ff`); `main` was never rewritten. Commit messages follow the conventional-commit
style (`feat:`, `test:`, `docs:`, `ci:`, `chore:`).

## Repository layout

```text
.github/workflows/ci.yml      GitHub Actions unit-test workflow
.github/workflows/integration.yml  Full Docker Compose stack + Pandas verification
app/
  config.py                   Environment-driven settings
  events.py                   Validated event dataclass
  validation.py               Pure validation rules and reason codes
  windowing.py                Pure tumbling-window, watermark and aggregate logic
  generator.py                Deterministic simulator and fault injection
  kafka_utils.py              Explicit topic creation and readiness wait
  migrate.py                  SQL migration runner
  repository.py               Idempotent PostgreSQL batch sink
  verify.py                   Independent Pandas verification CLI
  measure.py                  Throughput report CLI
  healthcheck.py              Consumer heartbeat healthcheck
  producer/main.py            Replay writer and Kafka producer
  consumer/main.py            Kafka consumer loop and offset commit order
migrations/001_initial_schema.sql
tests/                        Unit tests (no broker required)
docker-compose.yml            Kafka, PostgreSQL, migration, producer, consumer, verify
Dockerfile                    Shared application image
.env.example                  Local override template (no secrets)
DESIGN.md                     Answers to the four design questions with file/line references
```

## Limitations and next steps

* The simulator is the source; the brief allows a simulator, so no external API is required.
* Kafka is a single-node KRaft broker with replication factor 1 in the local compose file.
* The sink is exactly-once in effect through idempotency, not through a distributed
  transaction. See the delivery discussion above for how to strengthen it.
* An entity that stops producing has no newer event to close its windows; a production
  deployment would add idle-source timers.
