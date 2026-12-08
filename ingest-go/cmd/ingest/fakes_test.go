package main

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
)

// The fakes are called from one goroutine at a time (handle is sequential), and tests
// read them only after handle or the loop has returned, so they need no lock.

// callLog records the calls of a fakeStore and a fakeProducer in one list, so a test
// can check their order, for example that the job is sent before the mark. A nil
// *callLog records nothing.
type callLog struct{ calls []string }

func (l *callLog) add(call string) {
	if l != nil {
		l.calls = append(l.calls, call)
	}
}

// count returns how many times call was made.
func (l *callLog) count(call string) int {
	n := 0
	for _, c := range l.calls {
		if c == call {
			n++
		}
	}
	return n
}

// fakeStore is an in-memory eventStore.
type fakeStore struct {
	log    *callLog
	status map[uuid.UUID]store.TriageStatus

	// fail, when set, scripts errors: it is asked before every call with the method
	// ("insert", "status" or "mark") and how many calls to that method came before
	// (0 for the first). A non-nil error is returned instead of doing the call.
	fail  func(method string, n int) error
	calls map[string]int

	// insertIDs is the event_id of every InsertEvent call, in order, failed ones included.
	insertIDs []uuid.UUID

	// markCtxErr is ctx.Err() as MarkEnqueued saw it on its last call.
	markCtxErr error

	// blockMark makes MarkEnqueued wait until its ctx is done and fail with ctx.Err(),
	// like a query on a locked row. blockBackstop ends it if the ctx never ends.
	blockMark bool
}

func newFakeStore(log *callLog) *fakeStore {
	return &fakeStore{log: log, status: map[uuid.UUID]store.TriageStatus{}, calls: map[string]int{}}
}

// scripted logs the call and returns the scripted error for it, if any.
func (f *fakeStore) scripted(method string) error {
	f.log.add(method)
	n := f.calls[method]
	f.calls[method]++
	if f.fail != nil {
		return f.fail(method, n)
	}
	return nil
}

// InsertEvent behaves like ON CONFLICT DO NOTHING: an existing row is left alone.
func (f *fakeStore) InsertEvent(_ context.Context, v event.Validated, _ store.Source) (bool, error) {
	f.insertIDs = append(f.insertIDs, v.EventID)
	if err := f.scripted("insert"); err != nil {
		return false, fmt.Errorf("insert event %s: %w", v.EventID, err)
	}
	if _, ok := f.status[v.EventID]; ok {
		return false, nil
	}
	f.status[v.EventID] = store.StatusPending
	return true, nil
}

func (f *fakeStore) TriageStatus(_ context.Context, id uuid.UUID) (store.TriageStatus, error) {
	if err := f.scripted("status"); err != nil {
		return "", fmt.Errorf("triage status %s: %w", id, err)
	}
	s, ok := f.status[id]
	if !ok {
		return "", fmt.Errorf("triage status %s: %w", id, store.ErrNotFound)
	}
	return s, nil
}

// MarkEnqueued also records whether its context was already done, and like the real
// store (a pgx query) it fails when it was.
func (f *fakeStore) MarkEnqueued(ctx context.Context, id uuid.UUID) error {
	f.markCtxErr = ctx.Err()
	if err := f.scripted("mark"); err != nil {
		return fmt.Errorf("mark event %s enqueued: %w", id, err)
	}
	if f.blockMark {
		select {
		case <-ctx.Done():
		case <-time.After(blockBackstop):
			return errStillBlocked
		}
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mark event %s enqueued: %w", id, err)
	}
	if _, ok := f.status[id]; !ok {
		return fmt.Errorf("mark event %s enqueued: %w", id, store.ErrNotFound)
	}
	f.status[id] = store.StatusEnqueued
	return nil
}

// blockBackstop ends a blocked produce or mark whose ctx never ends, so a call without
// a timeout fails the test (errStillBlocked) instead of hanging it.
const blockBackstop = 2 * time.Second

var errStillBlocked = errors.New("fake: still blocked after the backstop, so this call has no timeout")

// fakeProducer records what handle produces. Every produce is logged as
// "produce <topic>"; only a successful one is kept in records.
type fakeProducer struct {
	log     *callLog
	records []*kgo.Record

	err         error                         // fails every produce
	topicErr    map[string]error              // fails produces to one topic
	block       map[string]bool               // blocks until ctx is done, then fails with ctx.Err() (see blockBackstop)
	cancelAfter map[string]context.CancelFunc // called right after a successful produce (Ctrl-C after the ack)
}

func (f *fakeProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	results := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		f.log.add("produce " + r.Topic)
		err := f.err
		if err == nil {
			err = f.topicErr[r.Topic]
		}
		if err == nil && f.block[r.Topic] {
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-time.After(blockBackstop):
				err = errStillBlocked
			}
		}
		if err == nil {
			f.records = append(f.records, r)
			if cancel := f.cancelAfter[r.Topic]; cancel != nil {
				cancel()
			}
		}
		results = append(results, kgo.ProduceResult{Record: r, Err: err})
	}
	return results
}

// topicRecords returns the records produced to topic.
func (f *fakeProducer) topicRecords(topic string) []*kgo.Record {
	var out []*kgo.Record
	for _, r := range f.records {
		if r.Topic == topic {
			out = append(out, r)
		}
	}
	return out
}
