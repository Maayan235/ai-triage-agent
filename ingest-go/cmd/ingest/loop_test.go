package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
)

// TestLoopWithFakeKafka runs the real Kafka client and loop against an in-process fake
// cluster: each valid record gets a triage job, the bad one lands in the DLQ, all are
// committed, and the loop and Close stop quickly on cancel (the regression test for the
// AllowRebalance hang from step 4). It calls newKafkaClient and loop instead of run,
// with a fake store, so it needs no database.
func TestLoopWithFakeKafka(t *testing.T) {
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

	client, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := t.Context()

	// handle validates against time.Now, so the events are a minute old.
	ts := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	valid := func(id, user string) string {
		return fmt.Sprintf(`{"event_id":%q,"timestamp":%q,"event_type":"login_success","user":%q,`+
			`"src_ip":"198.51.100.32","dst_ip":null,"country":"BR","details":{}}`, id, ts, user)
	}
	input := []*kgo.Record{
		{Topic: "raw-events", Key: []byte("ana"), Value: []byte(valid("0b6f7c1e-3a52-4d6e-9f0a-1c2b3d4e5f60", "ana")), Headers: []kgo.RecordHeader{schemaV1}},
		{Topic: "raw-events", Key: []byte("ben"), Value: []byte(valid("1c7a8d2f-4b63-4e7f-8a1b-2d3c4e5f6a71", "ben")), Headers: []kgo.RecordHeader{schemaV1}},
		{Topic: "raw-events", Key: []byte("bad"), Value: []byte("not json"), Headers: []kgo.RecordHeader{schemaV1}},
	}
	if err := client.ProduceSync(ctx, input...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	cfg, err := loadConfig(env(withDB(map[string]string{"KAFKA_BROKERS": strings.Join(addrs, ",")})))
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := newKafkaClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	st := newFakeStore(nil)
	in := newIngester(consumer, st, cfg, discardLog)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runErr := make(chan error, 1)
	go func() {
		err := in.loop(runCtx, consumer)
		// Close is inside the timed part on purpose: the step-4 hang was in Close, which
		// waited forever to leave the group when AllowRebalance was missing.
		consumer.Close()
		runErr <- err
	}()

	// 1. The bad record reaches the DLQ.
	dlq := readTopic(t, addrs, "dlq", 1, 15*time.Second)
	if got := headerMap(dlq[0])["dlq.stage"]; got != stageDecode || string(dlq[0].Value) != "not json" {
		t.Errorf("DLQ record: stage %q, value %q; want decode and the original value", got, dlq[0].Value)
	}

	// 2. Each valid record gets one triage job, keyed by its user.
	jobs := readTopic(t, addrs, "triage-jobs", 2, 15*time.Second)
	gotJobs := map[string]string{}
	for _, j := range jobs {
		gotJobs[string(j.Key)] = string(j.Value)
	}
	wantJobs := map[string]string{
		"ana": `{"event_id":"0b6f7c1e-3a52-4d6e-9f0a-1c2b3d4e5f60"}`,
		"ben": `{"event_id":"1c7a8d2f-4b63-4e7f-8a1b-2d3c4e5f6a71"}`,
	}
	if !maps.Equal(gotJobs, wantJobs) {
		t.Errorf("jobs = %v, want %v", gotJobs, wantJobs)
	}

	// 3. All three records are committed. Waiting for this before cancelling avoids a
	// race: cancelling mid-batch would (correctly) leave records uncommitted.
	waitForCommits(t, kadm.NewClient(client), "ingest", "raw-events", 15*time.Second)

	// 4. Shutdown is quick and clean.
	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Errorf("loop returned %v after cancel, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("loop and Close did not finish within 5s of cancel (shutdown hang)")
	}

	// 5. Both events are marked, after their jobs. The loop has returned, so reading
	// the fake store here doesn't race with it.
	for _, id := range []string{"0b6f7c1e-3a52-4d6e-9f0a-1c2b3d4e5f60", "1c7a8d2f-4b63-4e7f-8a1b-2d3c4e5f6a71"} {
		if got := st.status[uuid.MustParse(id)]; got != store.StatusEnqueued {
			t.Errorf("event %s: status %q, want enqueued", id, got)
		}
	}
}

// readTopic reads want records from topic, failing after timeout.
func readTopic(t *testing.T, addrs []string, topic string, want int, timeout time.Duration) []*kgo.Record {
	t.Helper()
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(addrs...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	var got []*kgo.Record
	for len(got) < want {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %d records from %s within %v, want %d", len(got), topic, timeout, want)
		}
		fetches.EachRecord(func(r *kgo.Record) { got = append(got, r) })
	}
	return got
}

// waitForCommits waits until the group's committed offset equals the end offset on
// every partition of topic.
func waitForCommits(t *testing.T, adm *kadm.Client, group, topic string, timeout time.Duration) {
	t.Helper()
	waitForCommitsUnless(t, adm, group, topic, timeout, nil)
}

// waitForCommitsUnless is waitForCommits that also fails at once, with the error, if
// something arrives on exited: the consumer stopped before committing, so waiting on
// is pointless. A nil exited never fires.
func waitForCommitsUnless(t *testing.T, adm *kadm.Client, group, topic string, timeout time.Duration, exited <-chan error) {
	t.Helper()
	ctx := t.Context()
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(timeout)
	for {
		committed, err := adm.FetchOffsets(ctx, group)
		missing := 0
		if err != nil {
			missing = -1
		} else {
			ends.Each(func(end kadm.ListedOffset) {
				// An empty partition never gets a commit, so "no commit" counts as offset 0.
				var at int64
				if c, ok := committed.Lookup(end.Topic, end.Partition); ok {
					if c.Err != nil {
						missing++
						return
					}
					at = c.At
				}
				if at != end.Offset {
					missing++
				}
			})
		}
		if missing == 0 {
			return
		}
		select {
		case err := <-exited:
			t.Fatalf("the consumer stopped before committing the end of %s: %v", topic, err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("offsets not committed to the end of %s within %v (fetch err: %v)", topic, timeout, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestOneRecordPerPoll makes the poll size observable: each poll is one batch and gets
// its own commit, so 5 records buffered together cause at least 5 OffsetCommit
// requests. PollFetches would return all 5 at once and commit them in 1 or 2.
func TestOneRecordPerPoll(t *testing.T) {
	const records = 5
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "raw-events", "triage-jobs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	addrs := cluster.ListenAddrs()

	// Count our group's commits, and record the rebalance timeout our JoinGroup asks
	// for. Returning false leaves the request to the cluster's normal handling and keeps
	// this function installed.
	var commits, joinRebalanceMillis atomic.Int64
	cluster.Control(func(req kmsg.Request) (kmsg.Response, error, bool) {
		switch r := req.(type) {
		case *kmsg.OffsetCommitRequest:
			if r.Group == "ingest" {
				commits.Add(1)
			}
		case *kmsg.JoinGroupRequest:
			if r.Group == "ingest" {
				joinRebalanceMillis.Store(int64(r.RebalanceTimeoutMillis))
			}
		}
		return nil, nil, false
	})

	client, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ts := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	var input []*kgo.Record
	for i := range records {
		value := fmt.Sprintf(`{"event_id":"00000000-0000-4000-8000-00000000000%d","timestamp":%q,"event_type":"login_success",`+
			`"user":"ana","src_ip":"198.51.100.32","dst_ip":null,"country":"BR","details":{}}`, i, ts)
		input = append(input, &kgo.Record{Topic: "raw-events", Key: []byte("ana"), Value: []byte(value), Headers: []kgo.RecordHeader{schemaV1}})
	}
	// Produced before the loop starts, so all 5 are buffered together on its first fetch.
	if err := client.ProduceSync(t.Context(), input...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	cfg, err := loadConfig(env(withDB(map[string]string{"KAFKA_BROKERS": strings.Join(addrs, ",")})))
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := newKafkaClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	in := newIngester(consumer, newFakeStore(nil), cfg, discardLog)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	loopErr := make(chan error, 1)
	go func() {
		err := in.loop(ctx, consumer)
		consumer.Close()
		loopErr <- err
	}()

	waitForCommits(t, kadm.NewClient(client), "ingest", "raw-events", 15*time.Second)
	cancel()
	if err := <-loopErr; err != nil {
		t.Errorf("loop returned %v, want nil", err)
	}
	if n := commits.Load(); n < records {
		t.Errorf("got %d commits for %d records, want at least %d (one record per poll)", n, records, records)
	}
	// Without kgo.RebalanceTimeout the client would silently use franz-go's 60 s, below
	// what TestTimeBudgetFitsRebalanceTimeout assumes.
	if got, want := joinRebalanceMillis.Load(), rebalanceTimeout.Milliseconds(); got != want {
		t.Errorf("JoinGroup rebalance timeout = %d ms, want %d ms (rebalanceTimeout)", got, want)
	}
}

// TestLoopCommitsOnlyHandledRecords checks the loop's contract for at-least-once: an
// offset is committed only after its record was handled, so a record that failed, or
// was cut off by Ctrl-C, is read again on the next start. The end-to-end test can't
// see this, because every record there succeeds.
func TestLoopCommitsOnlyHandledRecords(t *testing.T) {
	t.Run("a failure in the middle, then a restart", func(t *testing.T) {
		addrs, adm, ids := startCommitCluster(t)
		cfg := clusterConfig(t, addrs)
		st := newFakeStore(nil)
		// Only the second insert (index 1, r1) fails, with a permanent error. One record
		// per poll keeps the calls in record order.
		st.fail = func(method string, n int) error {
			if method == "insert" && n == 1 {
				return errPermanent
			}
			return nil
		}

		// Phase 1: the loop stops at r1 by itself.
		err := waitForLoop(t, startLoop(t, t.Context(), cfg, st), 15*time.Second)
		if !errors.Is(err, errPermanent) || !strings.Contains(err.Error(), "raw-events/0@1") {
			t.Fatalf("loop = %v, want an error wrapping %v that names raw-events/0@1", err, errPermanent)
		}
		if at := committedOffset(t, adm); at != 1 {
			t.Errorf("committed offset = %d, want 1: only r0 was handled", at)
		}
		if n := endOffset(t, adm, "triage-jobs"); n != 1 {
			t.Errorf("triage-jobs has %d records, want 1 (r0)", n)
		}
		if want := ids[:2]; !slices.Equal(st.insertIDs, want) {
			t.Fatalf("inserts = %v, want %v: r2 must never be reached", st.insertIDs, want)
		}

		// Phase 2: the same group and store, the failure gone. The restart resumes at the
		// failed record: r1, then r2. r0's row is enqueued, so re-reading r0 would not
		// send a second job; only the insert list shows where the restart began.
		st.fail = nil
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		exited := startLoop(t, ctx, cfg, st)
		waitForCommitsUnless(t, adm, "ingest", "raw-events", 15*time.Second, exited)
		cancel()
		if err := waitForLoop(t, exited, 5*time.Second); err != nil {
			t.Errorf("loop = %v after cancel, want nil", err)
		}
		if want := []uuid.UUID{ids[0], ids[1], ids[1], ids[2]}; !slices.Equal(st.insertIDs, want) {
			t.Errorf("inserts = %v, want %v: the restart must insert exactly r1, then r2", st.insertIDs, want)
		}
		if n := endOffset(t, adm, "triage-jobs"); n != 3 {
			t.Errorf("triage-jobs has %d records, want 3", n)
		}
		for _, id := range ids {
			if s := st.status[id]; s != store.StatusEnqueued {
				t.Errorf("event %s: status %q, want enqueued", id, s)
			}
		}
	})

	t.Run("Ctrl-C during a record", func(t *testing.T) {
		addrs, adm, ids := startCommitCluster(t)
		cfg := clusterConfig(t, addrs)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		st := newFakeStore(nil)
		// Ctrl-C arrives during r1's insert, which then fails as a transient error would.
		st.fail = func(method string, n int) error {
			if method == "insert" && n == 1 {
				cancel()
				return errTransient
			}
			return nil
		}

		if err := waitForLoop(t, startLoop(t, ctx, cfg, st), 15*time.Second); err != nil {
			t.Fatalf("loop = %v, want nil: Ctrl-C is a normal shutdown", err)
		}
		if at := committedOffset(t, adm); at != 1 {
			t.Errorf("committed offset = %d, want 1: r1 was cut off, so it must be read again", at)
		}
		if want := ids[:2]; !slices.Equal(st.insertIDs, want) {
			t.Errorf("inserts = %v, want %v", st.insertIDs, want)
		}
	})
}

// startCommitCluster starts a kfake cluster with one raw-events partition and produces
// three valid records, r0, r1 and r2, before any loop runs. It returns their event_ids.
func startCommitCluster(t *testing.T) ([]string, *kadm.Client, []uuid.UUID) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "raw-events", "dlq", "triage-jobs"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	addrs := cluster.ListenAddrs()
	client, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)

	ids := []uuid.UUID{
		uuid.MustParse("30000000-0000-4000-8000-000000000000"),
		uuid.MustParse("30000000-0000-4000-8000-000000000001"),
		uuid.MustParse("30000000-0000-4000-8000-000000000002"),
	}
	ts := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	var input []*kgo.Record
	for _, id := range ids {
		value := fmt.Sprintf(`{"event_id":%q,"timestamp":%q,"event_type":"login_success","user":"ana",`+
			`"src_ip":"198.51.100.32","dst_ip":null,"country":"BR","details":{}}`, id, ts)
		input = append(input, &kgo.Record{Topic: "raw-events", Key: []byte("ana"), Value: []byte(value), Headers: []kgo.RecordHeader{schemaV1}})
	}
	if err := client.ProduceSync(t.Context(), input...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return addrs, kadm.NewClient(client), ids
}

// clusterConfig is the default Config pointed at the fake cluster.
func clusterConfig(t *testing.T, addrs []string) Config {
	t.Helper()
	cfg, err := loadConfig(env(withDB(map[string]string{"KAFKA_BROKERS": strings.Join(addrs, ",")})))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// startLoop runs loop with a new client in the group, and closes the client once loop
// returns, before sending loop's error. A received error therefore means the client
// has left the group and committed all it will.
func startLoop(t *testing.T, ctx context.Context, cfg Config, st *fakeStore) <-chan error {
	t.Helper()
	consumer, err := newKafkaClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	in := newIngester(consumer, st, cfg, discardLog)
	exited := make(chan error, 1)
	go func() {
		err := in.loop(ctx, consumer)
		consumer.Close()
		exited <- err
	}()
	return exited
}

// waitForLoop returns loop's error, or fails the test if it doesn't come within timeout.
func waitForLoop(t *testing.T, exited <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-exited:
		return err
	case <-time.After(timeout):
		t.Fatalf("loop did not return within %v", timeout)
		return nil
	}
}

// committedOffset returns the ingest group's committed offset for raw-events/0, or -1
// if there is none.
func committedOffset(t *testing.T, adm *kadm.Client) int64 {
	t.Helper()
	offsets, err := adm.FetchOffsets(t.Context(), "ingest")
	if err != nil {
		t.Fatal(err)
	}
	o, ok := offsets.Lookup("raw-events", 0)
	if !ok {
		return -1
	}
	if o.Err != nil {
		t.Fatal(o.Err)
	}
	return o.At
}
