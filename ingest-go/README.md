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

Next: the Kafka consumer (`cmd/ingest`). It already consumes `raw-events`, commits offsets by
hand, validates each record and sends bad ones to the `dlq` topic with the reason in `dlq.*`
headers. Storing valid events and sending triage jobs come next.

## Running tests

Unit tests (no database needed):

```bash
go test ./...
```

Postgres integration tests are skipped unless `TEST_DATABASE_URL` is set. Start Postgres
first (`docker compose up -d --wait postgres` in `deploy/`), then:

```bash
TEST_DATABASE_URL='postgres://triage:<password>@127.0.0.1:5432/triage?sslmode=disable' \
  go test ./internal/store
```

The password is in `deploy/.env`; never commit it. Each test creates its own temporary schema
and drops it at the end, so the tests don't touch the real tables.
