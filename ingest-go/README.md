# ingest-go

Go service that consumes events from Kafka, validates them, dedupes by `event_id`,
stores them in PostgreSQL (with pgvector) and dispatches triage jobs to the agent.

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
- **One accepted duplicate window.** For each event: insert, read the status, send the job,
  then mark the row `enqueued`. A crash between the send and the mark sends the job again on
  redelivery. A job is never lost, and consumers of `triage-jobs` dedupe on `event_id`.
- **Postgres errors.** Transient errors (connection loss, timeouts, deadlocks) are retried
  with backoff for up to 10 s; then the process exits without committing. Data errors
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

Ctrl-C stops the loop at once and leaves the Kafka group, but the process can take up to
about 15 s to exit if Postgres doesn't answer: pgxpool waits that long when it closes its
connections. No events are lost.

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
