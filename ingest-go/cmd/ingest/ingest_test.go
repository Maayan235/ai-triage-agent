package main

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/retry"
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

// testIngester builds an ingester the way run does, with a fixed clock and tiny time
// limits. retry.Policy's fake clock is unexported, so the retries use real but short
// waits.
func testIngester(p producer, s eventStore, log *slog.Logger) *ingester {
	in := newIngester(p, s, Config{DLQTopic: "dlq", JobsTopic: "triage-jobs"}, log)
	in.now = func() time.Time { return testNow }
	in.dbPolicy = retry.Policy{Initial: time.Millisecond, Max: 2 * time.Millisecond, Budget: 50 * time.Millisecond, AttemptTimeout: time.Second}
	in.produceTimeout = 200 * time.Millisecond
	in.markTimeout = 200 * time.Millisecond
	return in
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

// discardLog is for tests that don't look at the log output.
var discardLog = slog.New(slog.NewTextHandler(io.Discard, nil))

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
		"3-byte":    "a" + strings.Repeat("€", 2000),
	} {
		t.Run(name, func(t *testing.T) {
			got := headerMap(dlqRecord(newRecord("x"), "dlq", stageValidate, errors.New(long), testNow))["dlq.error"]
			if len(got) > maxDLQErrorBytes {
				t.Errorf("dlq.error is %d bytes, want at most %d", len(got), maxDLQErrorBytes)
			}
			if len(got) < maxDLQErrorBytes-4 {
				t.Errorf("dlq.error is only %d bytes; the cut should keep almost %d", len(got), maxDLQErrorBytes)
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

// An invalid byte early in the error must not make the cut throw away almost everything
// (a bug found in review: the old loop re-validated the whole prefix).
func TestCapStringKeepsTextAfterInvalidByte(t *testing.T) {
	s := "bad byte \xff " + strings.Repeat("x", 2000)
	got := capString(s, maxDLQErrorBytes)
	if len(got) < maxDLQErrorBytes-4 || len(got) > maxDLQErrorBytes {
		t.Errorf("capString kept %d bytes, want close to %d", len(got), maxDLQErrorBytes)
	}
}

// A replayed DLQ record that fails again gets one fresh set of dlq.* headers, not two.
func TestDLQRecordReplacesOldDLQHeaders(t *testing.T) {
	src := newRecord("not json", schemaV1,
		kgo.RecordHeader{Key: "dlq.stage", Value: []byte("validate")},
		kgo.RecordHeader{Key: "dlq.source_offset", Value: []byte("7")},
	)
	got := dlqRecord(src, "dlq", stageDecode, errors.New("boom"), testNow)

	count := map[string]int{}
	for _, h := range got.Headers {
		count[h.Key]++
	}
	for _, k := range []string{"dlq.stage", "dlq.error", "dlq.source_topic", "dlq.source_partition", "dlq.source_offset", "dlq.failed_at"} {
		if count[k] != 1 {
			t.Errorf("header %s appears %d times, want 1", k, count[k])
		}
	}
	if count["schema_version"] != 1 {
		t.Error("the non-DLQ header schema_version was dropped")
	}
	if h := headerMap(got); h["dlq.stage"] != "decode" || h["dlq.source_offset"] != "41" {
		t.Errorf("dlq.stage, dlq.source_offset = %q, %q; want the new values decode, 41", h["dlq.stage"], h["dlq.source_offset"])
	}
}

func TestHandle(t *testing.T) {
	cases := []struct {
		name      string
		value     string
		headers   []kgo.RecordHeader
		wantStage string // "" means valid: nothing goes to the DLQ
	}{
		{"valid record goes nowhere near the DLQ", validEvent, []kgo.RecordHeader{schemaV1}, ""},
		{"bad JSON", "not json", []kgo.RecordHeader{schemaV1}, stageDecode},
		{"unknown field", strings.Replace(validEvent, `"user"`, `"extra":1,"user"`, 1), []kgo.RecordHeader{schemaV1}, stageDecode},
		{"bad field", strings.Replace(validEvent, `"BR"`, `"il"`, 1), []kgo.RecordHeader{schemaV1}, stageValidate},
		{"missing schema_version", validEvent, nil, stageSchema},
		{"schema_version 2", validEvent, []kgo.RecordHeader{{Key: "schema_version", Value: []byte("2")}}, stageSchema},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeProducer{}
			in := testIngester(fake, newFakeStore(), discardLog)
			rec := newRecord(tc.value, tc.headers...)

			if err := in.handle(t.Context(), rec); err != nil {
				t.Fatalf("handle returned %v; a bad message must never be an error", err)
			}

			dlqs := fake.topicRecords("dlq")
			if tc.wantStage == "" {
				if len(dlqs) != 0 {
					t.Errorf("produced %d DLQ records for a valid event, want 0", len(dlqs))
				}
				return
			}
			if len(fake.records) != 1 || len(dlqs) != 1 {
				t.Fatalf("produced %d records, %d of them DLQ; want exactly 1 DLQ record", len(fake.records), len(dlqs))
			}
			dlq := dlqs[0]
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
	in := testIngester(&fakeProducer{err: down}, newFakeStore(), discardLog)

	err := in.handle(t.Context(), newRecord("not json", schemaV1))
	if !errors.Is(err, down) {
		t.Errorf("handle err = %v, want it to wrap %v", err, down)
	}
}

// The "invalid record" log line caps the error like the dlq.error header does: an
// attacker-sized field would otherwise become an equally big log line.
func TestHandleCapsLoggedError(t *testing.T) {
	var buf bytes.Buffer
	in := testIngester(&fakeProducer{}, newFakeStore(), slog.New(slog.NewTextHandler(&buf, nil)))
	// Strict decoding rejects an unknown field and quotes its name in the error,
	// so a 5,000-byte field name makes a 5,000-byte error.
	longField := strings.Repeat("x", 5000)
	value := strings.Replace(validEvent, `"user"`, `"`+longField+`":1,"user"`, 1)

	if err := in.handle(t.Context(), newRecord(value, schemaV1)); err != nil {
		t.Fatalf("handle returned %v, want nil", err)
	}

	out := buf.String()
	if !strings.Contains(out, "invalid record") {
		t.Fatalf("no invalid-record line was logged; got %q", out)
	}
	if !strings.Contains(out, truncatedSuffix) {
		t.Errorf("logged error was not truncated (no %q in the line)", truncatedSuffix)
	}
	// The capped error plus the line's other fields (time, level, msg, partition...).
	if limit := maxDLQErrorBytes + 300; len(out) > limit {
		t.Errorf("log line is %d bytes, want at most %d", len(out), limit)
	}
}

func TestJobRecord(t *testing.T) {
	v, err := event.Validate(mustDecode(t, validEvent), testNow)
	if err != nil {
		t.Fatal(err)
	}

	got := jobRecord(v, "triage-jobs")

	if want := `{"event_id":"ad3c2d6d-1a3d-4fa7-bc89-60a923b8c1e9"}`; string(got.Value) != want {
		t.Errorf("value = %s, want %s", got.Value, want)
	}
	if got.Topic != "triage-jobs" || string(got.Key) != "gabriel" {
		t.Errorf("topic, key = %q, %q; want triage-jobs, gabriel", got.Topic, got.Key)
	}
	if len(got.Headers) != 1 || got.Headers[0].Key != "schema_version" || string(got.Headers[0].Value) != "1" {
		t.Errorf("headers = %+v, want only schema_version: 1", got.Headers)
	}

	// The consumer on the other side can decode the job strictly and gets the same ID.
	var job struct {
		EventID uuid.UUID `json:"event_id"`
	}
	if err := jsonv2.Unmarshal(got.Value, &job, jsonv2.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("strict decode: %v", err)
	}
	if job.EventID != v.EventID {
		t.Errorf("decoded event_id = %v, want %v", job.EventID, v.EventID)
	}
}

// mustDecode decodes a raw event, failing the test on an error.
func mustDecode(t *testing.T, raw string) event.Event {
	t.Helper()
	e, err := event.Decode([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return e
}
