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

// dbPolicy is the retry policy for the insert and the status read. The worst case of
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
	producer producer
	// store is not used yet: step 6c.6 stores each valid event and sends its triage job.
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

// handle checks one record.
//
// A bad message is never an error: it goes to the DLQ and handle returns nil, so its
// offset is committed and one malformed message can't stop the service (a "poison
// pill"). handle returns an error only when infrastructure fails, such as the DLQ
// write itself; then the loop exits and a restart retries the same record.
func (in *ingester) handle(ctx context.Context, rec *kgo.Record) error {
	now := in.now()
	v, stage, err := checkRecord(rec, now)
	if err == nil {
		// Step 6 stores the event and sends the triage job here.
		in.log.InfoContext(ctx, "valid event",
			"partition", rec.Partition,
			"offset", rec.Offset,
			"event_id", v.EventID,
			"event_type", v.EventType,
			"user", v.User,
		)
		return nil
	}

	in.log.WarnContext(ctx, "invalid record, sending to DLQ",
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
