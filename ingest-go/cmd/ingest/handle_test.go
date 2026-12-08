package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
)

// validEventID is the event_id inside validEvent.
var validEventID = uuid.MustParse("ad3c2d6d-1a3d-4fa7-bc89-60a923b8c1e9")

// Errors the fake store can return: one of each kind that handle must tell apart.
var (
	errTransient  = &pgconn.PgError{Code: "08006"} // connection failure: retried
	errDataError  = &pgconn.PgError{Code: "23514"} // check violation: DLQ
	errPermanent  = &pgconn.PgError{Code: "42P01"} // undefined table: neither, returned
	errBrokerDown = errors.New("broker down")
)

// handleFixture is one handle call with fakes that share a call log.
type handleFixture struct {
	log   *callLog
	store *fakeStore
	prod  *fakeProducer
	in    *ingester
	out   bytes.Buffer // what handle logged
	ctx   context.Context
}

func newHandleFixture(t *testing.T) *handleFixture {
	f := &handleFixture{log: &callLog{}, ctx: t.Context()}
	f.store = newFakeStore(f.log)
	f.prod = &fakeProducer{log: f.log}
	f.in = testIngester(f.prod, f.store, slog.New(slog.NewTextHandler(&f.out, nil)))
	return f
}

// failOn scripts the first n calls of method to fail with err (n < 0: every call).
func failOn(method string, n int, err error) func(string, int) error {
	return func(m string, i int) error {
		if m == method && (n < 0 || i < n) {
			return err
		}
		return nil
	}
}

// The "hangs" cases must return within about produceTimeout (200 ms in tests); this
// leaves room for a slow machine and still catches a send without a timeout.
const hangLimit = time.Second

func TestHandleValidEvent(t *testing.T) {
	const (
		insert = "insert"
		status = "status"
		job    = "produce triage-jobs"
		dlq    = "produce dlq"
		mark   = "mark"
	)
	cases := []struct {
		name      string
		value     string // the record's value; "" means validEvent
		setup     func(f *handleFixture)
		wantErr   error    // nil: handle must return nil; otherwise errors.Is must match
		wantCalls []string // the exact call order; nil skips the check
		wantJobs  int
		maxTook   time.Duration // 0 means hangLimit
		check     func(t *testing.T, f *handleFixture)
	}{
		{
			name:      "new event",
			wantCalls: []string{insert, status, job, mark},
			wantJobs:  1,
			check: func(t *testing.T, f *handleFixture) {
				got := f.prod.topicRecords("triage-jobs")[0]
				want := jobRecord(mustValidate(t, validEvent), "triage-jobs")
				if !bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) || headerMap(got)["schema_version"] != "1" {
					t.Errorf("job key %q, value %s, headers %v; want key %q, value %s, schema_version 1",
						got.Key, got.Value, headerMap(got), want.Key, want.Value)
				}
				if f.store.status[validEventID] != store.StatusEnqueued {
					t.Errorf("status = %q, want enqueued", f.store.status[validEventID])
				}
				if !strings.Contains(f.out.String(), "inserted=true") {
					t.Errorf("log has no inserted=true: %s", f.out.String())
				}
			},
		},
		{
			name:      "status already enqueued: a duplicate",
			setup:     func(f *handleFixture) { f.store.status[validEventID] = store.StatusEnqueued },
			wantCalls: []string{insert, status},
		},
		{
			name:      "status pending: crash recovery sends the job",
			setup:     func(f *handleFixture) { f.store.status[validEventID] = store.StatusPending },
			wantCalls: []string{insert, status, job, mark},
			wantJobs:  1,
			check: func(t *testing.T, f *handleFixture) {
				if !strings.Contains(f.out.String(), "inserted=false") {
					t.Errorf("log has no inserted=false: %s", f.out.String())
				}
			},
		},
		{
			name:      "transient insert error twice, then success",
			setup:     func(f *handleFixture) { f.store.fail = failOn("insert", 2, errTransient) },
			wantCalls: []string{insert, insert, insert, status, job, mark},
			wantJobs:  1,
		},
		{
			name:      "insert returns 23514: DLQ with stage store",
			setup:     func(f *handleFixture) { f.store.fail = failOn("insert", -1, errDataError) },
			wantCalls: []string{insert, dlq},
			check: func(t *testing.T, f *handleFixture) {
				d := f.prod.topicRecords("dlq")
				if len(d) != 1 || headerMap(d[0])["dlq.stage"] != stageStore {
					t.Fatalf("DLQ records %d, want 1 with dlq.stage %q", len(d), stageStore)
				}
				if e := headerMap(d[0])["dlq.error"]; !strings.Contains(e, "23514") {
					t.Errorf("dlq.error = %q, want the SQLSTATE in it", e)
				}
			},
		},
		{
			name:      "insert returns 42P01: error, no DLQ",
			setup:     func(f *handleFixture) { f.store.fail = failOn("insert", -1, errPermanent) },
			wantErr:   errPermanent,
			wantCalls: []string{insert},
		},
		{
			name:      "status returns ErrNotFound: not retried",
			setup:     func(f *handleFixture) { f.store.fail = failOn("status", -1, store.ErrNotFound) },
			wantErr:   store.ErrNotFound,
			wantCalls: []string{insert, status},
		},
		{
			name:      "transient status error twice, then success",
			setup:     func(f *handleFixture) { f.store.fail = failOn("status", 2, errTransient) },
			wantCalls: []string{insert, status, status, status, job, mark},
			wantJobs:  1,
		},
		{
			name:    "transient error until the budget runs out",
			setup:   func(f *handleFixture) { f.store.fail = failOn("insert", -1, errTransient) },
			wantErr: errTransient,
			check: func(t *testing.T, f *handleFixture) {
				if n := f.log.count(insert); n < 2 {
					t.Errorf("%d inserts, want several before giving up", n)
				}
				if f.log.count(status) != 0 {
					t.Error("status was read after the insert failed")
				}
			},
		},
		{
			name:      "job send fails: no mark",
			setup:     func(f *handleFixture) { f.prod.topicErr = map[string]error{"triage-jobs": errBrokerDown} },
			wantErr:   errBrokerDown,
			wantCalls: []string{insert, status, job},
			check: func(t *testing.T, f *handleFixture) {
				if f.store.status[validEventID] != store.StatusPending {
					t.Errorf("status = %q, want pending: redelivery must send the job", f.store.status[validEventID])
				}
			},
		},
		{
			name:      "job send hangs: bounded by produceTimeout, no mark",
			setup:     func(f *handleFixture) { f.prod.block = map[string]bool{"triage-jobs": true} },
			wantErr:   context.DeadlineExceeded,
			wantCalls: []string{insert, status, job},
		},
		{
			name:      "DLQ send hangs, invalid record",
			value:     "not json",
			setup:     func(f *handleFixture) { f.prod.block = map[string]bool{"dlq": true} },
			wantErr:   context.DeadlineExceeded,
			wantCalls: []string{dlq},
		},
		{
			name: "DLQ send hangs, data error",
			setup: func(f *handleFixture) {
				f.store.fail = failOn("insert", -1, errDataError)
				f.prod.block = map[string]bool{"dlq": true}
			},
			wantErr:   context.DeadlineExceeded,
			wantCalls: []string{insert, dlq},
		},
		{
			name:      "mark fails: error, exactly one job",
			setup:     func(f *handleFixture) { f.store.fail = failOn("mark", -1, errPermanent) },
			wantErr:   errPermanent,
			wantCalls: []string{insert, status, job, mark},
			wantJobs:  1,
		},
		{
			// markTimeout is 200 ms in tests. Without it, the mark would end only at the
			// test AttemptTimeout (1 s), so the time limit is what catches that.
			name:      "mark hangs: bounded by markTimeout, the row stays pending",
			setup:     func(f *handleFixture) { f.store.blockMark = true },
			wantErr:   context.DeadlineExceeded,
			wantCalls: []string{insert, status, job, mark},
			wantJobs:  1,
			maxTook:   600 * time.Millisecond,
			check: func(t *testing.T, f *handleFixture) {
				if f.store.status[validEventID] != store.StatusPending {
					t.Errorf("status = %q, want pending", f.store.status[validEventID])
				}
			},
		},
		{
			name: "Ctrl-C right after the job's ack: the mark still runs",
			setup: func(f *handleFixture) {
				ctx, cancel := context.WithCancel(f.ctx)
				f.ctx = ctx
				f.prod.cancelAfter = map[string]context.CancelFunc{"triage-jobs": cancel}
			},
			wantCalls: []string{insert, status, job, mark},
			wantJobs:  1,
			check: func(t *testing.T, f *handleFixture) {
				if f.store.markCtxErr != nil {
					t.Errorf("the mark's ctx was done (%v): it must not inherit the cancel", f.store.markCtxErr)
				}
				if f.store.status[validEventID] != store.StatusEnqueued {
					t.Errorf("status = %q, want enqueued", f.store.status[validEventID])
				}
			},
		},
		{
			name: "Ctrl-C during the insert retries: stops, no job",
			setup: func(f *handleFixture) {
				ctx, cancel := context.WithCancel(f.ctx)
				f.ctx = ctx
				f.store.fail = func(m string, n int) error {
					if m == "insert" {
						cancel() // Ctrl-C arrives during the first attempt
						return errTransient
					}
					return nil
				}
			},
			wantErr:   context.Canceled,
			wantCalls: []string{insert},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandleFixture(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			value := tc.value
			if value == "" {
				value = validEvent
			}

			start := time.Now()
			err := f.in.handle(f.ctx, newRecord(value, schemaV1))
			took := time.Since(start)

			switch {
			case tc.wantErr == nil && err != nil:
				t.Fatalf("handle = %v, want nil", err)
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("handle = %v, want an error wrapping %v", err, tc.wantErr)
			}
			limit := tc.maxTook
			if limit == 0 {
				limit = hangLimit
			}
			if took > limit {
				t.Errorf("handle took %v, want under %v", took, limit)
			}
			if tc.wantCalls != nil && !slices.Equal(f.log.calls, tc.wantCalls) {
				t.Errorf("calls = %q, want %q", f.log.calls, tc.wantCalls)
			}
			if n := len(f.prod.topicRecords("triage-jobs")); n != tc.wantJobs {
				t.Errorf("%d jobs sent, want %d", n, tc.wantJobs)
			}
			// In every case: a mark only ever follows a sent job.
			if i := slices.Index(f.log.calls, mark); i >= 0 && !slices.Contains(f.log.calls[:i], job) {
				t.Errorf("mark before the job was sent: %q", f.log.calls)
			}
			if tc.check != nil {
				tc.check(t, f)
			}
		})
	}
}

// mustValidate decodes and validates a raw event at testNow, failing the test on an error.
func mustValidate(t *testing.T, raw string) event.Validated {
	t.Helper()
	v, err := event.Validate(mustDecode(t, raw), testNow)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
