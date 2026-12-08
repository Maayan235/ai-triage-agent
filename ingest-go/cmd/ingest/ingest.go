package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/retry"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
)

const (
	schemaVersionHeader    = "schema_version"
	supportedSchemaVersion = "1"

	// Stages, in the order handle checks them. The stage goes into the dlq.stage header.
	stageSchema   = "schema"
	stageDecode   = "decode"
	stageValidate = "validate"
	stageStore    = "store" // Postgres rejected the data (classes 22, 23)

	// DLQ headers added next to the original ones.
	dlqHeaderPrefix       = "dlq."
	hdrDLQStage           = "dlq.stage"
	hdrDLQError           = "dlq.error"
	hdrDLQSourceTopic     = "dlq.source_topic"
	hdrDLQSourcePartition = "dlq.source_partition"
	hdrDLQSourceOffset    = "dlq.source_offset"
	hdrDLQFailedAt        = "dlq.failed_at"

	// maxDLQErrorBytes caps dlq.error: validation errors quote field values, so an
	// attacker-sized value would otherwise become an equally big header.
	maxDLQErrorBytes = 1024
	truncatedSuffix  = "…(truncated)"
)

// Time limits for one record. Together they bound a batch, which must finish within
// rebalanceTimeout: TestTimeBudgetFitsRebalanceTimeout checks the sum.
const (
	// produceTimeout caps every send (triage job and DLQ). franz-go retries a produce
	// without limit by default, so without it one send could wait forever while
	// rebalances are blocked. It is a hard cap only because newKafkaClient sets
	// AllowIdempotentProduceCancellation; see there.
	produceTimeout = 5 * time.Second

	// markTimeout caps the mark, which runs on its own context (WithoutCancel) so that
	// Ctrl-C right after the job's ack doesn't skip it.
	markTimeout = 5 * time.Second
)

// dbPolicy is the retry policy for every database call. The worst case of
// one call is Budget + AttemptTimeout: no attempt starts after Budget, and the last one
// can still run for AttemptTimeout.
var dbPolicy = retry.Policy{
	Initial:        200 * time.Millisecond,
	Max:            2 * time.Second,
	Budget:         10 * time.Second,
	AttemptTimeout: 3 * time.Second,
}

// producer is the part of *kgo.Client that handle needs. Tests pass a fake.
type producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// eventStore is the part of *store.Store that handle needs. Like producer, it is
// declared here, where it is used, so tests can pass a fake instead of Postgres.
type eventStore interface {
	InsertEvent(ctx context.Context, v event.Validated, src store.Source) (inserted bool, err error)
	TriageStatus(ctx context.Context, id uuid.UUID) (store.TriageStatus, error)
	MarkEnqueued(ctx context.Context, id uuid.UUID) error
}

// *store.Store must satisfy eventStore. Go checks that automatically wherever a
// *store.Store is used as an eventStore; this line makes it fail to compile here, next
// to the interface, as soon as the two drift apart.
var _ eventStore = (*store.Store)(nil)

// ingester holds what handle depends on. Build it with newIngester, which fills in
// every field; tests may override fields afterwards (for example tiny timeouts).
type ingester struct {
	producer  producer
	store     eventStore
	dlqTopic  string
	jobsTopic string
	now       func() time.Time
	// log is injected instead of using the global slog, so a test can pass a logger
	// that writes to a buffer and check what was logged. run passes slog.Default().
	log *slog.Logger

	dbPolicy       retry.Policy
	produceTimeout time.Duration
	markTimeout    time.Duration
}

// newIngester returns an ingester with every field set, so no caller can forget one
// (a struct literal without log, for example, panics on the first log line).
func newIngester(p producer, s eventStore, cfg Config, log *slog.Logger) *ingester {
	return &ingester{
		producer:       p,
		store:          s,
		dlqTopic:       cfg.DLQTopic,
		jobsTopic:      cfg.JobsTopic,
		now:            time.Now,
		log:            log,
		dbPolicy:       dbPolicy,
		produceTimeout: produceTimeout,
		markTimeout:    markTimeout,
	}
}

// sendSync produces rec and waits for the ack, for at most produceTimeout. Every send
// goes through it, so none can block a batch for longer.
func (in *ingester) sendSync(ctx context.Context, rec *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, in.produceTimeout)
	defer cancel()
	return in.producer.ProduceSync(ctx, rec).FirstErr()
}

// handle checks one record, then stores a valid event and sends its triage job.
//
// A bad message is never an error: it goes to the DLQ and handle returns nil, so its
// offset is committed and one malformed message can't stop the service (a "poison
// pill"). handle returns an error only when infrastructure fails (Postgres, or a Kafka
// send); then the loop exits without committing and a restart retries the same record.
func (in *ingester) handle(ctx context.Context, rec *kgo.Record) error {
	now := in.now()
	v, stage, err := checkRecord(rec, now)
	if err != nil {
		return in.sendToDLQ(ctx, rec, stage, err, now)
	}
	return in.storeAndEnqueue(ctx, rec, v, now)
}

// storeAndEnqueue runs insert → status → send the job → mark enqueued.
//
// The order gives at-least-once delivery. A crash before the send leaves the row
// pending, and redelivery sends the job. The job is sent before the mark, so a crash
// between the two gives a duplicate job on redelivery, never a lost one; consumers of
// triage-jobs dedupe on event_id. Every step but the mark stops on Ctrl-C.
func (in *ingester) storeAndEnqueue(ctx context.Context, rec *kgo.Record, v event.Validated, now time.Time) error {
	var inserted bool
	err := retry.Do(ctx, in.dbPolicy, store.IsTransient, func(ctx context.Context) error {
		var err error
		inserted, err = in.store.InsertEvent(ctx, v, store.Source{Partition: rec.Partition, Offset: rec.Offset})
		return err
	})
	if store.IsDataError(err) {
		// Postgres will never accept this data as it is: a bad message, so DLQ and move on.
		return in.sendToDLQ(ctx, rec, stageStore, err, now)
	}
	if err != nil {
		return fmt.Errorf("store event %s: %w", v.EventID, err)
	}

	// The status, not inserted, decides. A redelivered event (inserted=false) may still
	// be pending, if the last run crashed before its job was sent.
	var status store.TriageStatus
	err = retry.Do(ctx, in.dbPolicy, store.IsTransient, func(ctx context.Context) error {
		var err error
		status, err = in.store.TriageStatus(ctx, v.EventID)
		return err
	})
	if err != nil {
		return err // ErrNotFound too: the row was just inserted, so that is a real problem
	}
	if status == store.StatusEnqueued {
		in.log.InfoContext(ctx, "duplicate, already enqueued", "event_id", v.EventID)
		return nil
	}

	if err := in.sendSync(ctx, jobRecord(v, in.jobsTopic)); err != nil {
		return fmt.Errorf("produce to %s: %w", in.jobsTopic, err)
	}

	// The job is out. The mark gets its own context: Ctrl-C now would otherwise skip it
	// and redelivery would send a second job. markTimeout still bounds it.
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), in.markTimeout)
	defer cancel()
	err = retry.Do(markCtx, in.dbPolicy, store.IsTransient, func(ctx context.Context) error {
		return in.store.MarkEnqueued(ctx, v.EventID)
	})
	if err != nil {
		return err // redelivery sends the accepted duplicate job, then marks again
	}

	in.log.InfoContext(ctx, "event stored, job sent",
		"event_id", v.EventID,
		"inserted", inserted, // false: a redelivery whose job wasn't sent yet
		"partition", rec.Partition,
		"offset", rec.Offset,
	)
	return nil
}

// sendToDLQ sends a record that will never be accepted as it is to the dead-letter
// topic, and returns nil once Kafka has acked it.
func (in *ingester) sendToDLQ(ctx context.Context, rec *kgo.Record, stage string, err error, now time.Time) error {
	// "rejected", not "invalid": with stage=store the record passed our validation and
	// Postgres refused it. The stage field says which check failed.
	in.log.WarnContext(ctx, "record rejected, sending to DLQ",
		"partition", rec.Partition,
		"offset", rec.Offset,
		"stage", stage,
		"err", capString(err.Error(), maxDLQErrorBytes), // same cap as the header, same reason
	)
	// sendSync waits for Kafka's ack, so the commit after the batch means
	// "this record is either handled or safely in the DLQ".
	if err := in.sendSync(ctx, dlqRecord(rec, in.dlqTopic, stage, err, now)); err != nil {
		return fmt.Errorf("produce to %s: %w", in.dlqTopic, err)
	}
	return nil
}

// checkRecord runs the checks in order. The schema header comes first, so a future
// format is never misread as the current one. On failure it returns the stage that failed.
func checkRecord(rec *kgo.Record, now time.Time) (event.Validated, string, error) {
	version, ok := headerValue(rec, schemaVersionHeader)
	if !ok {
		return event.Validated{}, stageSchema, errors.New("missing schema_version header")
	}
	if version != supportedSchemaVersion {
		return event.Validated{}, stageSchema, fmt.Errorf("unsupported schema_version %q", version)
	}

	e, err := event.Decode(rec.Value)
	if err != nil {
		return event.Validated{}, stageDecode, err
	}
	v, err := event.Validate(e, now)
	if err != nil {
		return event.Validated{}, stageValidate, err
	}
	return v, "", nil
}

// dlqRecord builds the dead-letter record. Key and value are the original bytes, so a
// fixed message can be replayed later. The original headers are kept, except old dlq.*
// headers from an earlier failure (a replayed DLQ record), and new dlq.* headers say
// why it failed and where it came from. Source topic, partition and offset
// identify the original message, which lets a DLQ reader dedupe a repeated write.
func dlqRecord(rec *kgo.Record, topic, stage string, err error, now time.Time) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(rec.Headers)+6)
	for _, h := range rec.Headers {
		if !strings.HasPrefix(h.Key, dlqHeaderPrefix) {
			headers = append(headers, h)
		}
	}
	headers = append(headers,
		kgo.RecordHeader{Key: hdrDLQStage, Value: []byte(stage)},
		kgo.RecordHeader{Key: hdrDLQError, Value: []byte(capString(err.Error(), maxDLQErrorBytes))},
		kgo.RecordHeader{Key: hdrDLQSourceTopic, Value: []byte(rec.Topic)},
		kgo.RecordHeader{Key: hdrDLQSourcePartition, Value: []byte(strconv.FormatInt(int64(rec.Partition), 10))},
		kgo.RecordHeader{Key: hdrDLQSourceOffset, Value: []byte(strconv.FormatInt(rec.Offset, 10))},
		kgo.RecordHeader{Key: hdrDLQFailedAt, Value: []byte(now.UTC().Format(time.RFC3339))},
	)
	return &kgo.Record{
		Topic:   topic,
		Key:     rec.Key,
		Value:   rec.Value,
		Headers: headers,
	}
}

// jobRecord builds the triage job for v. The job is thin on purpose: only the event_id,
// and consumers read the full row from Postgres. The key is the user, so all jobs for
// one user land on one partition, in order.
func jobRecord(v event.Validated, topic string) *kgo.Record {
	value, err := json.Marshal(struct {
		EventID uuid.UUID `json:"event_id"`
	}{v.EventID})
	if err != nil {
		// A struct with one UUID field always marshals; this would be a bug in Go itself.
		panic(fmt.Sprintf("marshal triage job: %v", err))
	}
	return &kgo.Record{
		Topic:   topic,
		Key:     []byte(v.User),
		Value:   value,
		Headers: []kgo.RecordHeader{{Key: schemaVersionHeader, Value: []byte(supportedSchemaVersion)}},
	}
}

// capString returns s cut to at most maxBytes, including a truncation marker,
// without splitting a UTF-8 character. Only a character split by the cut itself is
// backed over; invalid bytes elsewhere in s don't matter.
func capString(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes - len(truncatedSuffix)
	// s[cut] is the first byte dropped. While it continues a character, the cut is
	// inside that character, so move back to its first byte.
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + truncatedSuffix
}

// headerValue returns the first header named key, and whether it exists.
func headerValue(rec *kgo.Record, key string) (string, bool) {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value), true
		}
	}
	return "", false
}
