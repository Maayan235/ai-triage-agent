package store

import (
	"errors"
	"net/netip"
	"reflect"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/testdb"
	"github.com/Maayan235/ai-triage-agent/ingest-go/migrations"
)

func mustUUID(t *testing.T, s string) uuid.UUID {
	t.Helper()
	id, err := uuid.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// sampleEvent returns a valid event: no destination IP, empty details.
// The time has whole milliseconds, since Postgres stores microseconds.
func sampleEvent(t *testing.T) event.Validated {
	t.Helper()
	return event.Validated{
		EventID:   mustUUID(t, "2ae01611-ba89-4582-9913-7fd23e9877ec"),
		Timestamp: time.Date(2026, 12, 3, 10, 0, 0, 123_000_000, time.UTC),
		EventType: event.LoginFailure,
		User:      "maya",
		SrcIP:     netip.MustParseAddr("10.0.0.1"),
		DstIP:     nil,
		Country:   "IL",
		Details:   map[string]any{},
	}
}

// storedEvent is a whole events row, read back for assertions.
type storedEvent struct {
	EventID    uuid.UUID
	EventTime  time.Time
	EventType  string
	User       string
	SrcIP      netip.Addr
	DstIP      *netip.Addr
	Country    string
	Details    map[string]any
	Partition  int32
	Offset     int64
	Status     TriageStatus
	EnqueuedAt *time.Time
}

// readEvent loads one row. IPs are read with host() and parsed in Go: inet can
// carry a netmask, and comparing only the host part keeps the test strict.
func readEvent(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) storedEvent {
	t.Helper()
	var (
		r          storedEvent
		srcText    string
		dstText    *string
		statusText string
	)
	err := pool.QueryRow(t.Context(), `
		SELECT event_id, event_time, event_type, user_name, host(src_ip), host(dst_ip),
		       country, details, kafka_partition, kafka_offset, triage_status, triage_enqueued_at
		FROM events WHERE event_id = $1`, id).
		Scan(&r.EventID, &r.EventTime, &r.EventType, &r.User, &srcText, &dstText,
			&r.Country, &r.Details, &r.Partition, &r.Offset, &statusText, &r.EnqueuedAt)
	if err != nil {
		t.Fatalf("read event %s: %v", id, err)
	}
	r.SrcIP = netip.MustParseAddr(srcText)
	if dstText != nil {
		dst := netip.MustParseAddr(*dstText)
		r.DstIP = &dst
	}
	r.Status = TriageStatus(statusText)
	return r
}

// countEvents returns the number of rows in events.
func countEvents(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM events").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// anySource is for tests where the Kafka position doesn't matter.
var anySource = Source{Partition: 0, Offset: 0}

func TestEventsIntegration(t *testing.T) {
	// newStore returns a Store on a fresh schema that already has the events table.
	newStore := func(t *testing.T) (*Store, *pgxpool.Pool) {
		t.Helper()
		pool := testdb.Pool(t)
		if err := Migrate(t.Context(), pool, migrations.FS); err != nil {
			t.Fatal(err)
		}
		return New(pool), pool
	}

	t.Run("new event is inserted as pending", func(t *testing.T) {
		t.Parallel()
		s, _ := newStore(t)
		ctx := t.Context()
		v := sampleEvent(t)

		inserted, err := s.InsertEvent(ctx, v, anySource)
		if err != nil {
			t.Fatal(err)
		}
		if !inserted {
			t.Error("inserted = false for a new event")
		}
		status, err := s.TriageStatus(ctx, v.EventID)
		if err != nil {
			t.Fatal(err)
		}
		if status != StatusPending {
			t.Errorf("status = %q, want %q", status, StatusPending)
		}
	})

	t.Run("round trip of every field", func(t *testing.T) {
		dst := netip.MustParseAddr("2001:db8::1")
		cases := []struct {
			name    string
			dstIP   *netip.Addr
			details map[string]any
		}{
			{"nil dst_ip and empty details", nil, map[string]any{}},
			// JSON numbers come back as float64.
			{"dst_ip set and nested details", &dst, map[string]any{
				"path":  "/x",
				"count": float64(3),
				"meta":  map[string]any{"source": "sensor-1"},
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				s, pool := newStore(t)
				v := sampleEvent(t)
				v.DstIP = tc.dstIP
				v.Details = tc.details
				src := Source{Partition: 2, Offset: 41}

				if _, err := s.InsertEvent(t.Context(), v, src); err != nil {
					t.Fatal(err)
				}
				got := readEvent(t, pool, v.EventID)

				if got.EventID != v.EventID {
					t.Errorf("event_id = %v, want %v", got.EventID, v.EventID)
				}
				if !got.EventTime.Equal(v.Timestamp) {
					t.Errorf("event_time = %v, want %v", got.EventTime, v.Timestamp)
				}
				if got.EventType != string(v.EventType) || got.User != v.User || got.Country != v.Country {
					t.Errorf("type/user/country = %q/%q/%q, want %q/%q/%q",
						got.EventType, got.User, got.Country, v.EventType, v.User, v.Country)
				}
				if got.SrcIP != v.SrcIP {
					t.Errorf("src_ip = %v, want %v", got.SrcIP, v.SrcIP)
				}
				switch {
				case v.DstIP == nil && got.DstIP != nil:
					t.Errorf("dst_ip = %v, want NULL", *got.DstIP)
				case v.DstIP != nil && (got.DstIP == nil || *got.DstIP != *v.DstIP):
					t.Errorf("dst_ip = %v, want %v", got.DstIP, *v.DstIP)
				}
				if !reflect.DeepEqual(got.Details, v.Details) {
					t.Errorf("details = %#v, want %#v", got.Details, v.Details)
				}
				if got.Partition != src.Partition || got.Offset != src.Offset {
					t.Errorf("kafka position = %d/%d, want %d/%d", got.Partition, got.Offset, src.Partition, src.Offset)
				}
				if got.Status != StatusPending || got.EnqueuedAt != nil {
					t.Errorf("status = %q, enqueued_at = %v; want pending and NULL", got.Status, got.EnqueuedAt)
				}
			})
		}
	})

	t.Run("duplicate keeps the first version", func(t *testing.T) {
		t.Parallel()
		s, pool := newStore(t)
		ctx := t.Context()
		first := sampleEvent(t)
		firstSrc := Source{Partition: 0, Offset: 1}

		if _, err := s.InsertEvent(ctx, first, firstSrc); err != nil {
			t.Fatal(err)
		}

		// Same event_id, but a later time and a different Kafka position.
		second := first
		second.Timestamp = first.Timestamp.Add(time.Hour)
		inserted, err := s.InsertEvent(ctx, second, Source{Partition: 5, Offset: 500})
		if err != nil {
			t.Fatalf("duplicate insert returned an error: %v", err)
		}
		if inserted {
			t.Error("inserted = true for a duplicate event_id")
		}

		got := readEvent(t, pool, first.EventID)
		if !got.EventTime.Equal(first.Timestamp) || got.Partition != firstSrc.Partition || got.Offset != firstSrc.Offset {
			t.Errorf("row = time %v, position %d/%d; want the first version (%v, %d/%d)",
				got.EventTime, got.Partition, got.Offset, first.Timestamp, firstSrc.Partition, firstSrc.Offset)
		}
		if n := countEvents(t, pool); n != 1 {
			t.Errorf("events has %d rows, want 1", n)
		}
	})

	t.Run("MarkEnqueued sets status and time, and is idempotent", func(t *testing.T) {
		t.Parallel()
		s, pool := newStore(t)
		ctx := t.Context()
		v := sampleEvent(t)
		if _, err := s.InsertEvent(ctx, v, anySource); err != nil {
			t.Fatal(err)
		}

		if err := s.MarkEnqueued(ctx, v.EventID); err != nil {
			t.Fatal(err)
		}
		first := readEvent(t, pool, v.EventID)
		if first.Status != StatusEnqueued || first.EnqueuedAt == nil {
			t.Fatalf("status = %q, enqueued_at = %v; want enqueued and a time", first.Status, first.EnqueuedAt)
		}

		if err := s.MarkEnqueued(ctx, v.EventID); err != nil {
			t.Fatalf("second MarkEnqueued: %v", err)
		}
		second := readEvent(t, pool, v.EventID)
		if second.EnqueuedAt == nil || !second.EnqueuedAt.Equal(*first.EnqueuedAt) {
			t.Errorf("triage_enqueued_at changed on the second call: %v -> %v", *first.EnqueuedAt, second.EnqueuedAt)
		}
	})

	t.Run("unknown event_id returns ErrNotFound", func(t *testing.T) {
		t.Parallel()
		s, _ := newStore(t)
		ctx := t.Context()
		missing := mustUUID(t, "00000000-0000-4000-8000-000000000001")

		if _, err := s.TriageStatus(ctx, missing); !errors.Is(err, ErrNotFound) {
			t.Errorf("TriageStatus err = %v, want ErrNotFound", err)
		}
		if err := s.MarkEnqueued(ctx, missing); !errors.Is(err, ErrNotFound) {
			t.Errorf("MarkEnqueued err = %v, want ErrNotFound", err)
		}
	})

	t.Run("constraint error survives wrapping", func(t *testing.T) {
		t.Parallel()
		s, pool := newStore(t)
		v := sampleEvent(t)
		v.Country = "il" // Validate would never produce this; built by hand on purpose.

		_, err := s.InsertEvent(t.Context(), v, anySource)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) {
			t.Fatalf("err = %v, want a wrapped *pgconn.PgError", err)
		}
		if pgErr.Code != "23514" || pgErr.ConstraintName != "events_country_format" {
			t.Errorf("code = %s, constraint = %q; want 23514 and events_country_format", pgErr.Code, pgErr.ConstraintName)
		}
		// The real error, as InsertEvent wraps it, goes to the DLQ and is never retried.
		if !IsDataError(err) || IsTransient(err) {
			t.Errorf("IsDataError, IsTransient = %v, %v; want true, false", IsDataError(err), IsTransient(err))
		}
		if n := countEvents(t, pool); n != 0 {
			t.Errorf("events has %d rows after a failed insert, want 0", n)
		}
	})
}
