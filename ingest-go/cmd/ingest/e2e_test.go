package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/testdb"
)

// checkE2EEnv is the guard that keeps the end-to-end test away from a real Kafka:
// KAFKA_BROKERS must be set, and to exactly the fake cluster's addresses. Without it,
// deleting one line of the test would make run fall back to defaultBrokers
// (127.0.0.1:9092), the local Kafka of the real stack, and consume its raw-events
// with the real ingest group.
func checkE2EEnv(vars map[string]string, fakeAddrs []string) error {
	brokers, ok := vars["KAFKA_BROKERS"]
	if !ok || brokers == "" {
		return errors.New("KAFKA_BROKERS is not set, so run would use the real local Kafka")
	}
	if want := strings.Join(fakeAddrs, ","); brokers != want {
		return fmt.Errorf("KAFKA_BROKERS = %q, want only the fake cluster %q", brokers, want)
	}
	return nil
}

func TestCheckE2EEnv(t *testing.T) {
	fake := []string{"127.0.0.1:40001"}
	cases := []struct {
		name string
		vars map[string]string
		ok   bool
	}{
		{"fake cluster", map[string]string{"KAFKA_BROKERS": "127.0.0.1:40001"}, true},
		{"missing", map[string]string{"DATABASE_URL": "x"}, false},
		{"empty", map[string]string{"KAFKA_BROKERS": ""}, false},
		{"the real default", map[string]string{"KAFKA_BROKERS": defaultBrokers}, false},
		{"fake plus a real broker", map[string]string{"KAFKA_BROKERS": "127.0.0.1:40001,127.0.0.1:9092"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkE2EEnv(tc.vars, fake); (err == nil) != tc.ok {
				t.Errorf("checkE2EEnv = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// publicEvents reads, without changing anything, whether public.events exists and how
// many rows it has. The test compares it before and after. It takes a ctx because the
// "after" read runs in a Cleanup, when t.Context() is already canceled.
func publicEvents(ctx context.Context, t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('public.events') IS NOT NULL").Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if !exists {
		return "no public.events"
	}
	var n int64
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM public.events").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("public.events has %d rows", n)
}

// TestRunEndToEnd runs the real run (config, connectDB and migrations, Kafka client,
// loop, handle, store.Store) against a kfake cluster and a fresh Postgres schema.
//
// Phase 1: A, the same A again, an invalid record and B → 2 rows, 2 jobs, 1 DLQ record.
// Phase 2 restarts with C, whose row was inserted by hand as pending (a crash after the
// insert, before the send). C sits in the invalid record's partition, after it: Kafka
// keeps order within a partition, so a restart that wrongly reads from the start
// handles the invalid record again before C, and the DLQ check fails every time.
//
// run reads pingTimeout, which TestRunPingTimeoutIsAnError changes; neither test is
// parallel, so they never overlap.
func TestRunEndToEnd(t *testing.T) {
	dbURL := testdb.URL(t) // skips without TEST_DATABASE_URL; a fresh schema, dropped at the end
	ctx := t.Context()

	// Our own pool, opened before run: for the isolation checks and the row checks.
	// Registered after testdb's cleanup, so it closes before the schema is dropped.
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	if schema == "public" || schema == "" {
		t.Fatalf("current_schema() = %q: the migrations would write into the real tables", schema)
	}
	publicBefore := publicEvents(ctx, t, pool)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if after := publicEvents(cleanupCtx, t, pool); after != publicBefore {
			t.Errorf("public.events changed during the test: %s before, %s after. Either the test "+
				"wrote to the real tables, or the real stack was running and wrote to them at the same time.",
				publicBefore, after)
		}
	})

	cluster, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(3, "raw-events"),
		kfake.SeedTopics(1, "dlq", "triage-jobs"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	addrs := cluster.ListenAddrs()

	// Only these two settings. The map is run's whole environment, so nothing from the
	// real one can leak in; topics and group keep their defaults, which exist only in kfake.
	vars := map[string]string{
		"KAFKA_BROKERS": strings.Join(addrs, ","),
		"DATABASE_URL":  dbURL,
	}
	if err := checkE2EEnv(vars, addrs); err != nil {
		t.Fatal(err)
	}

	// The test's producer chooses each partition, so the order inside a partition is known.
	client, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	adm := kadm.NewClient(client)

	const (
		idA = "0b6f7c1e-3a52-4d6e-9f0a-1c2b3d4e5f60"
		idB = "1c7a8d2f-4b63-4e7f-8a1b-2d3c4e5f6a71"
		idC = "2d8b9e3a-5c74-4f80-9b2c-3e4d5f6a7b82"
	)
	ts := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	valid := func(id, user string) string {
		return fmt.Sprintf(`{"event_id":%q,"timestamp":%q,"event_type":"login_success","user":%q,`+
			`"src_ip":"198.51.100.32","dst_ip":null,"country":"BR","details":{}}`, id, ts, user)
	}
	record := func(partition int32, user, value string) *kgo.Record {
		return &kgo.Record{Topic: "raw-events", Partition: partition, Key: []byte(user), Value: []byte(value),
			Headers: []kgo.RecordHeader{schemaV1}}
	}
	eventA := valid(idA, "ana")

	// Phase 1.
	if err := client.ProduceSync(ctx,
		record(0, "ana", eventA),
		record(0, "ana", eventA), // byte-identical: a redelivery or a producer retry
		record(1, "bad", "not json"),
		record(2, "ben", valid(idB, "ben")),
	).FirstErr(); err != nil {
		t.Fatal(err)
	}
	runUntilCommitted(t, vars, adm)

	wantJobs := map[string]string{"ana": idA, "ben": idB}
	checkJobs(t, adm, addrs, wantJobs)
	checkDLQ(t, adm, addrs)
	rows := readRows(t, pool)
	if len(rows) != 2 {
		t.Fatalf("events has %d rows, want 2: %v", len(rows), rows)
	}
	checkEnqueued(t, rows)
	// Dedupe keeps the first copy: A came from partition 0, offset 0, not offset 1.
	if a := rows[idA]; a.partition != 0 || a.offset != 0 {
		t.Errorf("row A comes from partition %d, offset %d; want the first copy (0, 0)", a.partition, a.offset)
	}

	// Phase 2: restart, with C pending in the database and produced after the invalid record.
	eventC := valid(idC, "cleo")
	produced, err := client.ProduceSync(ctx, record(1, "cleo", eventC)).First()
	if err != nil {
		t.Fatal(err)
	}
	vC, err := event.Validate(mustDecode(t, eventC), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	inserted, err := store.New(pool).InsertEvent(ctx, vC, store.Source{Partition: produced.Partition, Offset: produced.Offset})
	if err != nil || !inserted {
		t.Fatalf("insert C by hand: inserted %v, err %v", inserted, err)
	}
	runUntilCommitted(t, vars, adm)

	wantJobs["cleo"] = idC
	checkJobs(t, adm, addrs, wantJobs) // A and B were not sent again, C was
	checkDLQ(t, adm, addrs)            // still 1: the restart did not read the invalid record again
	rows = readRows(t, pool)
	if len(rows) != 3 {
		t.Fatalf("events has %d rows, want 3: %v", len(rows), rows)
	}
	checkEnqueued(t, rows)
}

// runUntilCommitted runs run with vars until the group has committed the end of every
// raw-events partition, then stops it like Ctrl-C and requires a clean exit.
func runUntilCommitted(t *testing.T, vars map[string]string, adm *kadm.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	exited := make(chan error, 1)
	go func() { exited <- run(ctx, env(vars)) }()

	waitForCommitsUnless(t, adm, defaultGroup, "raw-events", 15*time.Second, exited)
	cancel()
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("run returned %v after cancel, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return within 5s of cancel")
	}
}

// endOffset returns the end offset of a one-partition topic: how many records it has.
func endOffset(t *testing.T, adm *kadm.Client, topic string) int64 {
	t.Helper()
	ends, err := adm.ListEndOffsets(t.Context(), topic)
	if err != nil {
		t.Fatal(err)
	}
	end, ok := ends.Lookup(topic, 0)
	if !ok || end.Err != nil {
		t.Fatalf("no end offset for %s: %v", topic, end.Err)
	}
	return end.Offset
}

// checkJobs requires triage-jobs to hold exactly one job per entry of want (user →
// event_id). The end offset is checked first, so an extra job fails even though
// readTopic would stop after the expected number.
func checkJobs(t *testing.T, adm *kadm.Client, addrs []string, want map[string]string) {
	t.Helper()
	if n := endOffset(t, adm, "triage-jobs"); n != int64(len(want)) {
		t.Fatalf("triage-jobs has %d records, want %d", n, len(want))
	}
	got := map[string]string{}
	for _, j := range readTopic(t, addrs, "triage-jobs", len(want), 10*time.Second) {
		if v := headerMap(j)["schema_version"]; v != "1" {
			t.Errorf("job for %s: schema_version %q, want 1", j.Key, v)
		}
		got[string(j.Key)] = string(j.Value)
	}
	wantValues := map[string]string{}
	for user, id := range want {
		wantValues[user] = `{"event_id":"` + id + `"}`
	}
	if !maps.Equal(got, wantValues) {
		t.Errorf("jobs = %v, want %v", got, wantValues)
	}
}

// checkDLQ requires the dlq topic to hold exactly the one invalid record.
func checkDLQ(t *testing.T, adm *kadm.Client, addrs []string) {
	t.Helper()
	if n := endOffset(t, adm, "dlq"); n != 1 {
		t.Fatalf("dlq has %d records, want 1", n)
	}
	d := readTopic(t, addrs, "dlq", 1, 10*time.Second)[0]
	if stage := headerMap(d)["dlq.stage"]; stage != stageDecode || string(d.Value) != "not json" {
		t.Errorf("DLQ record: stage %q, value %q; want decode and the original value", stage, d.Value)
	}
}

type row struct {
	status     string
	enqueuedAt bool // triage_enqueued_at is set
	partition  int32
	offset     int64
}

// readRows reads every event of the test schema, by event_id. The query is unqualified,
// like the store's: current_schema() was checked to be the test schema.
func readRows(t *testing.T, pool *pgxpool.Pool) map[string]row {
	t.Helper()
	rs, err := pool.Query(t.Context(),
		"SELECT event_id, triage_status, triage_enqueued_at IS NOT NULL, kafka_partition, kafka_offset FROM events")
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	out := map[string]row{}
	for rs.Next() {
		var id uuid.UUID
		var r row
		if err := rs.Scan(&id, &r.status, &r.enqueuedAt, &r.partition, &r.offset); err != nil {
			t.Fatal(err)
		}
		out[id.String()] = r
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func checkEnqueued(t *testing.T, rows map[string]row) {
	t.Helper()
	for _, id := range slices.Sorted(maps.Keys(rows)) {
		if r := rows[id]; r.status != string(store.StatusEnqueued) || !r.enqueuedAt {
			t.Errorf("event %s: status %q, triage_enqueued_at set %v; want enqueued and set", id, r.status, r.enqueuedAt)
		}
	}
}
