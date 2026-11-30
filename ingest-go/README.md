# ingest-go

Go service that consumes events from Kafka, validates them, dedupes by `event_id`,
stores them in PostgreSQL (with pgvector) and dispatches triage jobs to the agent.

_Not implemented yet._
