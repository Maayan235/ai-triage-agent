package main

import (
	"context"
	"fmt"
	"uuid"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
)

// fakeStore is an in-memory eventStore. handle calls it from one goroutine at a time,
// and tests read it only after handle or the loop has returned, so it needs no lock.
type fakeStore struct {
	status map[uuid.UUID]store.TriageStatus
	calls  []string
}

func newFakeStore() *fakeStore {
	return &fakeStore{status: map[uuid.UUID]store.TriageStatus{}}
}

// InsertEvent behaves like ON CONFLICT DO NOTHING: an existing row is left alone.
func (f *fakeStore) InsertEvent(_ context.Context, v event.Validated, _ store.Source) (bool, error) {
	f.calls = append(f.calls, "insert")
	if _, ok := f.status[v.EventID]; ok {
		return false, nil
	}
	f.status[v.EventID] = store.StatusPending
	return true, nil
}

func (f *fakeStore) TriageStatus(_ context.Context, id uuid.UUID) (store.TriageStatus, error) {
	f.calls = append(f.calls, "status")
	s, ok := f.status[id]
	if !ok {
		return "", fmt.Errorf("triage status %s: %w", id, store.ErrNotFound)
	}
	return s, nil
}

func (f *fakeStore) MarkEnqueued(_ context.Context, id uuid.UUID) error {
	f.calls = append(f.calls, "mark")
	if _, ok := f.status[id]; !ok {
		return fmt.Errorf("mark event %s enqueued: %w", id, store.ErrNotFound)
	}
	f.status[id] = store.StatusEnqueued
	return nil
}
