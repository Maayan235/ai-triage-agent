package main

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// A broker that accepts a produce request and never answers must not block sendSync
// past produceTimeout. With the idempotent producer this holds only because
// newKafkaClient sets AllowIdempotentProduceCancellation: without it, franz-go keeps
// waiting for the in-flight request's outcome. The test then fails after 3 s instead
// of hanging.
func TestSendSyncBoundedWhenBrokerHangs(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "raw-events", "triage-jobs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	// Every produce request is held until the test ends: the broker has it, but never
	// answers. inFlight proves the request really reached the broker, so the test can't
	// pass just because the record was canceled before it was sent (always allowed).
	stall := make(chan struct{})
	var inFlight atomic.Int64
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		inFlight.Add(1)
		cluster.SleepControl(func() { <-stall })
		return nil, nil, false
	})

	cfg, err := loadConfig(env(withDB(map[string]string{"KAFKA_BROKERS": strings.Join(cluster.ListenAddrs(), ",")})))
	if err != nil {
		t.Fatal(err)
	}
	client, err := newKafkaClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	defer close(stall) // runs first: lets the held requests go, so Close doesn't wait on them

	in := newIngester(client, nil, cfg, discardLog)
	in.produceTimeout = 500 * time.Millisecond

	start := time.Now()
	result := make(chan error, 1)
	go func() { result <- in.sendSync(t.Context(), &kgo.Record{Topic: cfg.JobsTopic, Value: []byte("x")}) }()

	select {
	case err := <-result:
		took := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("sendSync = %v, want context.DeadlineExceeded", err)
		}
		if took > 2*time.Second {
			t.Errorf("sendSync took %v, want about produceTimeout (%v)", took, in.produceTimeout)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("sendSync still waiting after 3s with produceTimeout %v: the in-flight produce can't be canceled", in.produceTimeout)
	}
	if inFlight.Load() == 0 {
		t.Error("no produce request reached the broker, so nothing was in flight")
	}
}

// Every batch must finish within the rebalance timeout, or Kafka removes this member
// from the group while rebalances are blocked. This computes the worst case of each
// path from the constants, so changing one number can't quietly break the bound.
func TestTimeBudgetFitsRebalanceTimeout(t *testing.T) {
	// One retried database call: no attempt starts after Budget, and the last one can
	// still run for AttemptTimeout.
	dbCall := dbPolicy.Budget + dbPolicy.AttemptTimeout
	// produceTimeout is a hard cap (AllowIdempotentProduceCancellation), and the mark
	// runs under markTimeout.
	paths := map[string]time.Duration{
		"valid event":    dbCall + dbCall + produceTimeout + markTimeout, // insert, status, job, mark
		"data error":     dbCall + produceTimeout,                        // insert, DLQ
		"invalid record": produceTimeout,                                 // DLQ
	}
	var worst time.Duration
	for name, d := range paths {
		t.Logf("%-14s %v", name, d)
		worst = max(worst, d)
	}
	batch := maxPollRecords*worst + commitTimeout

	// A quarter of the timeout is left for the poll, the network and heartbeats.
	if limit := rebalanceTimeout * 3 / 4; batch > limit {
		t.Errorf("worst batch = %v, over %v (3/4 of rebalanceTimeout %v)", batch, limit, rebalanceTimeout)
	}
	t.Logf("worst batch %v, limit %v", batch, rebalanceTimeout*3/4)
}
