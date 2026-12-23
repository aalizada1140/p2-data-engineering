# Design Document

**Student:** Atlaz Alizada  
**Student ID:** M2026200728  
**Parameters:** student ID mod 3 = 2 → window 120 seconds, allowed lateness 60 seconds.

All references below are repository-relative paths with line numbers from the submitted
version. The short measurements section is also in `README.md`.

## 1. Why this partition count and message key, and what ordering is guaranteed?

**Answer.** The topic has **3 partitions** and the message key is **`entity_id`**.

Three partitions give the four entities a three-way split across consumer instances in
one group, while keeping all events of any one entity on exactly one partition. The key is
chosen as `entity_id` (`app/producer/main.py:132-138`, default count at
`app/config.py:54`, compose values at `docker-compose.yml:77` and
`docker-compose.yml:104`). Kafka preserves append order within a partition, so the
consumer sees every entity's messages in the order the producer sent them. Other entities
may share a partition, but the pipeline never relies on cross-entity ordering: each
window and each watermark input is per entity.

The fault injector releases each delayed event at the timestamp of a newer **normal event
of the same entity** (`app/generator.py:227`). That is what makes the event out-of-order
"for its own key" without racing another entity's watermark. The delay is applied before
the message is sent; once sent, Kafka's per-partition order is never changed.

The consumer uses a **per-entity event-time watermark** (`app/repository.py:141-150`,
`app/verify.py:164-167`). This is deliberate. With three partitions, a single global
watermark would be advanced by whichever partition's fetch batch arrives first, so a
fast-fetching partition could close another entity's window prematurely. Since window
state is keyed by entity, per-entity watermarks are both the semantically correct choice
and the choice that makes the Pandas replay-vs-database check deterministic: the expected
state is a function of each entity's ordered replay subsequence, not of Kafka fetch
interleaving.

## 2. What happens if the consumer is killed after the DB write but before the offset commit? Which line makes this safe?

**Answer.** It is redelivered and safely replayed. The consumer calls
`sink.apply_batch(records)` at `app/consumer/main.py:167`; that method runs the entire
batch, including the window upsert and the per-entity watermark update, inside one
PostgreSQL transaction (`app/repository.py:133`). Only after that transaction commits does
the consumer call `consumer.commit(..., asynchronous=False)` at
`app/consumer/main.py:190`. The commit being *after* the apply is the ordering that makes
the design safe.

If the process dies after the PostgreSQL commit and before the Kafka commit, the consumer
group's committed offsets still point at the batch. On restart Kafka redelivers it. The
sink then:

* checks `events` and `late_events` for the batch's valid event ids before classifying
  anything (`app/repository.py:197`), so an event that was already accepted cannot be
  reclassified as late now that the watermark has advanced;
* inserts accepted events with `ON CONFLICT (event_id) DO NOTHING`
  (`app/repository.py:254-258`);
* recomputes the complete window aggregate from the persisted accepted events and upserts
  it with `ON CONFLICT (entity_id, window_start) DO UPDATE`
  (`app/repository.py:348-361`) — it never increments a stored counter;
* inserts late events with `ON CONFLICT (event_id) DO NOTHING`
  (`app/repository.py:221-244`);
* deduplicates dead letters by the stable source `message_id` header
  (`app/repository.py:172-190`, unique key at
  `migrations/001_initial_schema.sql:49`);
* upserts each entity's watermark with `GREATEST` (`app/repository.py:284-296`).

If the process dies before the PostgreSQL commit, the transaction rolls back, no Kafka
offset is committed, and the batch is redelivered and processed normally. Consequently
the observable tables are identical whether a batch is applied once or many times.

## 3. How does the pipeline decide that a window is closed, and what happens to an event that arrives after that point?

**Answer.** Windows are half-open tumbling windows anchored at the Unix epoch
(`app/windowing.py:53-60`). For each entity the consumer persists the maximum valid event
timestamp it has seen (`watermark_state`; selected at `app/repository.py:141-150`). The
event-time watermark for that entity is

```text
entity_watermark = max_valid_event_ts_for_entity - allowed_lateness
```

and the window is closed exactly when `entity_watermark >= window_end`
(`app/windowing.py:62-90`). Equivalently, with the allowed lateness of 60 seconds, a
window `[start, end)` closes as soon as an event belonging to that entity with
`event_ts >= end + 60 s` has been observed. The consumer applies that test at
`app/repository.py:214-217`.

A valid event that arrives while its window is open is stored in `events` and updates the
window aggregate. A valid event whose window is already closed is written to the separate
`late_events` table with its windows bounds, the entity's maximum event timestamp at
arrival, the watermark at arrival and the reason `window_closed_at_arrival`
(`app/repository.py:221-244`); it is never merged into `window_results`. A valid event
that is late by watermark but whose window is still open is accepted and updates the
correct older window. Malformed messages go to `dead_letters` instead and never advance a
watermark.

## 4. What delivery guarantee does the pipeline provide, and what would you change to strengthen it?

**Answer.** Kafka delivery is **at-least-once**, and the PostgreSQL sink is idempotent and
atomic, so the stored results have **exactly-once effect**. The producer uses `acks=all`
and `enable.idempotence=true` (`app/producer/main.py:36-37`). The consumer disables
auto-commit and commits offsets only after the database transaction commits
(`app/consumer/main.py:102`, `app/consumer/main.py:167`, `app/consumer/main.py:190`).
A crash between the database commit and the Kafka commit causes redelivery, not data
loss; the dedupe/invariant rules from section 2 make the replay harmless. A crash before
the database commit rolls the batch back. The window aggregate is recomputed from
deduplicated accepted events and upserted, rather than incremented, which is the key
property that makes the effect exactly-once.

To strengthen it further I would:

1. store the next Kafka offsets in a PostgreSQL table in the *same* transaction as the
   event/window writes, so the database is the single commit point (transactional outbox
   style) and the cross-system commit window disappears;
2. alternatively, if the pipeline produced to another Kafka topic, use Kafka transactions
   with `sendOffsetsToTransaction`, `isolation.level=read_committed` and a transactional
   producer id;
3. run Kafka with replication factor 3 (the local compose intentionally uses a single-node
   broker with replication factor 1) and enable rack-aware replication;
4. use one writer per entity/partition and add an operational lag/alert check; and
5. keep the idempotency keys as hard unique constraints, which are already present in
   `migrations/001_initial_schema.sql`.

The remaining limitation is that the local setup is a single consumer and a single Kafka
broker. That is acceptable for the project but not a production high-availability design.

## Measurements

Measured on the development host (Windows 10 Pro, Python 3.12.14, Kafka 4.2.2 single-node
KRaft, PostgreSQL 16.16) with the default 14,400-message replay published unthrottled
(`REPLAY_SPEED=0`) while one consumer processed batches of 500:

* overall: **4,426.7 events/s**;
* median batch: **4,717.6 events/s**;
* maximum batch: **5,504.6 events/s**;
* time in PostgreSQL transaction + synchronous offset commit: 3.253 s for all 14,400
  records (29 samples).

The method and environment are described in `README.md`. The limit is the single consumer
performing one synchronous database transaction (including recomputation of affected
windows) and one synchronous Kafka offset commit per batch. At the default replay speed
the input is only 240 events/s, so this capacity is well above the generated rate.
