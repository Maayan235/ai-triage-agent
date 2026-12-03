package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeProducer records what handle produces, and fails every produce when err is set.
type fakeProducer struct {
	records []*kgo.Record
	err     error
}

func (f *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	results := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		if f.err == nil {
			f.records = append(f.records, r)
		}
		results = append(results, kgo.ProduceResult{Record: r, Err: f.err})
	}
	return results
}

var testNow = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

// validEvent is a valid event one hour before testNow.
const validEvent = `{"event_id":"ad3c2d6d-1a3d-4fa7-bc89-60a923b8c1e9","timestamp":"2026-12-03T11:00:00.000Z",` +
	`"event_type":"login_success","user":"gabriel","src_ip":"198.51.100.32","dst_ip":null,` +
	`"country":"BR","details":{"method":"password+mfa"}}`

var schemaV1 = kgo.RecordHeader{Key: "schema_version", Value: []byte("1")}

func newRecord(value string, headers ...kgo.RecordHeader) *kgo.Record {
	return &kgo.Record{
		Topic:     "raw-events",
		Partition: 2,
		Offset:    41,
		Key:       []byte("gabriel"),
		Value:     []byte(value),
		Headers:   headers,
	}
}

// headerMap returns the headers as a map (last value wins).
func headerMap(rec *kgo.Record) map[string]string {
	m := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		m[h.Key] = string(h.Value)
	}
	return m
}

func TestDLQRecord(t *testing.T) {
	trace := kgo.RecordHeader{Key: "trace_id", Value: []byte("abc")}
	src := newRecord("not json", schemaV1, trace)

	got := dlqRecord(src, "dlq", stageDecode, errors.New("boom"), testNow)

	if got.Topic != "dlq" {
		t.Errorf("topic = %q, want dlq", got.Topic)
	}
	if !bytes.Equal(got.Key, src.Key) || !bytes.Equal(got.Value, src.Value) {
		t.Errorf("key/value = %q/%q, want the original %q/%q", got.Key, got.Value, src.Key, src.Value)
	}
	if len(got.Headers) < 2 || got.Headers[0].Key != "schema_version" || got.Headers[1].Key != "trace_id" {
		t.Fatalf("original headers not kept first: %+v", got.Headers)
	}
	h := headerMap(got)
	want := map[string]string{
		"dlq.stage":            "decode",
		"dlq.error":            "boom",
		"dlq.source_topic":     "raw-events",
		"dlq.source_partition": "2",
		"dlq.source_offset":    "41",
		"dlq.failed_at":        "2026-12-03T12:00:00Z",
	}
	for k, v := range want {
		if h[k] != v {
			t.Errorf("header %s = %q, want %q", k, h[k], v)
		}
	}
}

func TestDLQRecordCapsError(t *testing.T) {
	for name, long := range map[string]string{
		"ascii":     strings.Repeat("x", 5000),
		"multibyte": strings.Repeat("é", 3000), // 2 bytes each: the cut must not split one
	} {
		t.Run(name, func(t *testing.T) {
			got := headerMap(dlqRecord(newRecord("x"), "dlq", stageValidate, errors.New(long), testNow))["dlq.error"]
			if len(got) > maxDLQErrorBytes {
				t.Errorf("dlq.error is %d bytes, want at most %d", len(got), maxDLQErrorBytes)
			}
			if !utf8.ValidString(got) {
				t.Error("dlq.error is not valid UTF-8 after the cut")
			}
			if !strings.HasSuffix(got, truncatedSuffix) || !strings.HasPrefix(got, long[:10]) {
				t.Errorf("dlq.error = %.40q…, want the start of the error plus %q", got, truncatedSuffix)
			}
		})
	}
}

func TestHandle(t *testing.T) {
	cases := []struct {
		name      string
		value     string
		headers   []kgo.RecordHeader
		wantStage string // "" means valid: nothing goes to the DLQ
	}{
		{"valid record produces nothing", validEvent, []kgo.RecordHeader{schemaV1}, ""},
		{"bad JSON", "not json", []kgo.RecordHeader{schemaV1}, stageDecode},
		{"unknown field", strings.Replace(validEvent, `"user"`, `"extra":1,"user"`, 1), []kgo.RecordHeader{schemaV1}, stageDecode},
		{"bad field", strings.Replace(validEvent, `"BR"`, `"il"`, 1), []kgo.RecordHeader{schemaV1}, stageValidate},
		{"missing schema_version", validEvent, nil, stageSchema},
		{"schema_version 2", validEvent, []kgo.RecordHeader{{Key: "schema_version", Value: []byte("2")}}, stageSchema},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeProducer{}
			in := &ingester{producer: fake, dlqTopic: "dlq", now: func() time.Time { return testNow }}
			rec := newRecord(tc.value, tc.headers...)

			if err := in.handle(t.Context(), rec); err != nil {
				t.Fatalf("handle returned %v; a bad message must never be an error", err)
			}

			if tc.wantStage == "" {
				if len(fake.records) != 0 {
					t.Errorf("produced %d DLQ records for a valid event, want 0", len(fake.records))
				}
				return
			}
			if len(fake.records) != 1 {
				t.Fatalf("produced %d DLQ records, want 1", len(fake.records))
			}
			dlq := fake.records[0]
			if got := headerMap(dlq)["dlq.stage"]; got != tc.wantStage {
				t.Errorf("dlq.stage = %q, want %q (dlq.error: %s)", got, tc.wantStage, headerMap(dlq)["dlq.error"])
			}
			if !bytes.Equal(dlq.Value, rec.Value) {
				t.Error("DLQ value differs from the original")
			}
		})
	}
}

func TestHandleProducerFailure(t *testing.T) {
	down := errors.New("broker down")
	in := &ingester{producer: &fakeProducer{err: down}, dlqTopic: "dlq", now: func() time.Time { return testNow }}

	err := in.handle(t.Context(), newRecord("not json", schemaV1))
	if !errors.Is(err, down) {
		t.Errorf("handle err = %v, want it to wrap %v", err, down)
	}
}
