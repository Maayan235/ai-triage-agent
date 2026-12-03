package store

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
)

// Store reads and writes events in PostgreSQL.
//
// It is a concrete type on purpose: consumers (the ingest loop) declare the small
// interface they need, which also lets them test against a fake store.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Store backed by pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Source is where a message came from in Kafka. It describes how the event
// arrived, not the event itself, so it lives here and not in package event.
type Source struct {
	Partition int32 // franz-go's Record.Partition type
	Offset    int64
}

// TriageStatus mirrors the events_triage_status_check constraint.
type TriageStatus string

const (
	StatusPending  TriageStatus = "pending"
	StatusEnqueued TriageStatus = "enqueued"
)

// ErrNotFound is returned when no event has the given event_id.
// Callers check it with errors.Is and never need to import pgx.
var ErrNotFound = errors.New("store: event not found")

// InsertEvent stores v. A duplicate event_id is not an error: it returns
// inserted=false and leaves the stored row untouched, so the first version wins.
func (s *Store) InsertEvent(ctx context.Context, v event.Validated, src Source) (inserted bool, err error) {
	// ON CONFLICT makes "does it exist? then insert" a single atomic step, so two
	// writers handling the same message can't both insert it. ingested_at and
	// triage_status are left out on purpose: the database defaults fill them in.
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO events (
			event_id, event_time, event_type, user_name, src_ip, dst_ip,
			country, details, kafka_partition, kafka_offset
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (event_id) DO NOTHING`,
		v.EventID, v.Timestamp, string(v.EventType), v.User, v.SrcIP, v.DstIP,
		v.Country, v.Details, src.Partition, src.Offset,
	)
	if err != nil {
		// %w keeps errors.As(err, &pgErr) working for the caller.
		return false, fmt.Errorf("insert event %s: %w", v.EventID, err)
	}
	return tag.RowsAffected() == 1, nil
}

// TriageStatus returns the triage status of one event.
func (s *Store) TriageStatus(ctx context.Context, id uuid.UUID) (TriageStatus, error) {
	var status TriageStatus
	err := s.pool.QueryRow(ctx,
		"SELECT triage_status FROM events WHERE event_id = $1",
		id,
	).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("triage status %s: %w", id, ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("triage status %s: %w", id, err)
	}
	return status, nil
}

// MarkEnqueued marks an event as sent to the agent. It is idempotent: a second
// call succeeds and keeps the first enqueue time, so a retry after a crash is safe.
func (s *Store) MarkEnqueued(ctx context.Context, id uuid.UUID) error {
	// Both columns change in one statement, so events_enqueued_consistent always holds.
	tag, err := s.pool.Exec(ctx, `
		UPDATE events
		SET triage_status = 'enqueued',
		    triage_enqueued_at = COALESCE(triage_enqueued_at, now())
		WHERE event_id = $1`,
		id,
	)
	if err != nil {
		return fmt.Errorf("mark event %s enqueued: %w", id, err)
	}
	// UPDATE counts every matched row, even when nothing changes, so 0 means no such event.
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("mark event %s enqueued: %w", id, ErrNotFound)
	}
	return nil
}
