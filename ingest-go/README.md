# ingest-go

Go service that consumes events from Kafka, validates them, dedupes by `event_id`,
stores them in PostgreSQL (with pgvector) and sends triage jobs to `triage-jobs`, which the
classify worker (planned) reads.

## Status

Done:

- **Event validation** (`internal/event`): strict JSON decoding, then parsing into a typed
  `Validated` event (UUID, UTC time, event type, IP addresses, country).
- **`check-event` CLI** (`cmd/check-event`): validates event lines from stdin, for example
  the generator's output.
- **Schema migration `001_events`** (`migrations/`): the `events` table, with CHECK
  constraints that mirror the Go validation.
- **`Migrate`** (`internal/store`): records applied versions in `schema_migrations`, runs each
  file in its own transaction, and validates all files before any database write.
- **Event store** (`internal/store`): `InsertEvent` with dedupe by `event_id` (a duplicate
  keeps the first version), `TriageStatus`, and an idempotent `MarkEnqueued`.
- **Ingest service** (`cmd/ingest`): consumes `raw-events`, checks each record (schema
  header, strict decode, validation), stores each valid event and sends its triage job to
  `triage-jobs`. A record that can never be stored goes to the `dlq` topic with the reason
  in `dlq.*` headers; `dlq.stage` is `schema`, `decode`, `validate` or `store` (Postgres
  rejected the data).

## Configuration

Environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | none, required | Postgres connection string. It holds the password, so it is never logged. |
| `KAFKA_BROKERS` | `127.0.0.1:9092` | Comma-separated broker addresses |
| `KAFKA_TOPIC` | `raw-events` | Topic to consume |
| `KAFKA_GROUP` | `ingest` | Consumer group |
| `KAFKA_DLQ_TOPIC` | `dlq` | Dead-letter topic for records that can't be stored |
| `KAFKA_JOBS_TOPIC` | `triage-jobs` | Topic for triage jobs |

## Running

First start Kafka and Postgres. In `deploy/`:

```bash
docker compose up -d --wait && docker compose wait kafka-init
```

`kafka-init` creates the topics; see `deploy/README.md`. Then, from `ingest-go/` (the
password is in `deploy/.env`):

```bash
DATABASE_URL='postgres://triage:<password>@127.0.0.1:5432/triage?sslmode=disable' \
  go run ./cmd/ingest
```

At startup it pings Postgres (10 s limit), runs the migrations, and only then joins the
consumer group, so a database that is down fails startup without disturbing the group.
Ctrl-C (or SIGTERM) stops it cleanly.

## Delivery guarantees

- **At-least-once.** An offset is committed only after its event is stored and its triage
  job is acked by Kafka (or the record is acked in the `dlq` topic). A record that fails
  is never committed, so a restart reads it again.
- **One record per poll**, so each record is its own batch and gets its own commit.
- **Duplicates are possible, losses are not.** For each event: insert, read the status,
  send the job, then mark the row `enqueued`. Two kinds of duplicates can happen:
  - **Triage jobs:** after a crash between the send and the mark, or after a send that
    timed out but still reached Kafka, redelivery sends the job again. Consumers of
    `triage-jobs` dedupe on `event_id`.
  - **DLQ records:** after a crash between the DLQ ack and the offset commit, the record
    goes to `dlq` again. Readers dedupe on the `dlq.source_topic`, `dlq.source_partition`
    and `dlq.source_offset` headers.
- **Postgres errors.** Transient errors (connection loss, timeouts, deadlocks) are retried
  with backoff for up to about 13 s (a 10 s budget plus a last attempt of up to 3 s); then
  the process exits without committing. Data errors
  (SQLSTATE classes 22 and 23) send the record to the `dlq` topic.

## Time limits

While a batch is handled, the group can't rebalance, so every batch must finish well within
the rebalance timeout. `TestTimeBudgetFitsRebalanceTimeout` checks the sum.

| Limit | Value |
|---|---|
| One database call, retries included (budget + last attempt) | 10 s + 3 s |
| One Kafka send (triage job or DLQ record) | 5 s |
| Marking the row `enqueued` | 5 s |
| The offset commit | 10 s |
| **Worst batch** (insert, status, send, mark, commit) | **46 s** |
| Rebalance timeout (the test requires the worst batch under 3/4 of it) | 120 s |

Shutdown (Ctrl-C or SIGTERM) usually takes well under a second. It can take up to about
20 s if Postgres doesn't answer (finishing the mark, then pgxpool closing its connections),
and about a minute if Kafka doesn't answer (the last commit, then leaving the group). Being
killed instead loses nothing: an unfinished record is read again on the next start, at
worst producing a duplicate job.

## Running tests

Unit tests (no database needed):

```bash
go test ./...
```

Postgres integration tests are skipped unless `TEST_DATABASE_URL` is set. They live in
`internal/store` and in `cmd/ingest` (`connectDB` and the end-to-end test of the whole
service against an in-process fake Kafka), so run the whole module. Start Postgres first
(`docker compose up -d --wait postgres` in `deploy/`), then:

```bash
TEST_DATABASE_URL='postgres://triage:<password>@127.0.0.1:5432/triage?sslmode=disable' \
  go test ./...
```

The password is in `deploy/.env`; never commit it. Each test creates its own temporary schema
and drops it at the end, so the tests don't touch the real tables.
