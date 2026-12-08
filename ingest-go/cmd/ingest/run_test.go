package main

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// run must fail before it contacts Kafka at all when the database setup fails: a member
// that joins the group and then exits makes every other member rebalance twice.
func TestRunFailsBeforeKafka(t *testing.T) {
	cases := map[string]struct {
		databaseURL func(t *testing.T) string
		wantErr     string
	}{
		"no DATABASE_URL": {
			databaseURL: func(*testing.T) string { return "" },
			wantErr:     "DATABASE_URL is required",
		},
		"database down": {
			databaseURL: func(t *testing.T) string {
				return "postgres://u:pw@" + fakeDBServer(t, 500*time.Millisecond) + "/events?sslmode=disable"
			},
			wantErr: "connect to database",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			addrs, requests := countRequests(t)

			err := run(t.Context(), env(map[string]string{
				"KAFKA_BROKERS": addrs,
				"DATABASE_URL":  tc.databaseURL(t),
			}))

			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("run = %v, want an error containing %q", err, tc.wantErr)
			}
			if n := requests.Load(); n != 0 {
				t.Errorf("Kafka got %d requests before run failed, want 0", n)
			}
		})
	}
}

// fakeDBServer accepts TCP connections and closes each one after closeAfter without
// answering, like a database that hangs and then drops the connection. Pass a long
// closeAfter for a database that just hangs. Everything is closed when the test ends.
func fakeDBServer(t *testing.T, closeAfter time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu    sync.Mutex
		conns []net.Conn
	)
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return // listener closed
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			time.AfterFunc(closeAfter, func() { conn.Close() })
		}
	}()
	return ln.Addr().String()
}

// countRequests makes a fake cluster and counts every request it gets. Returning false
// leaves the request to the cluster's normal handling and keeps the function installed.
func countRequests(t *testing.T) (addrs string, requests *atomic.Int64) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "raw-events"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	requests = new(atomic.Int64)
	cluster.Control(func(kmsg.Request) (kmsg.Response, error, bool) {
		requests.Add(1)
		return nil, nil, false
	})
	return strings.Join(cluster.ListenAddrs(), ","), requests
}

// Ctrl-C while ingest is still connecting to the database is a normal stop: run
// returns nil (exit code 0), quickly, and never contacts Kafka.
func TestRunCanceledDuringStartup(t *testing.T) {
	addrs, requests := countRequests(t)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(200*time.Millisecond, cancel) // Ctrl-C while Ping is waiting

	start := time.Now()
	err := run(ctx, env(map[string]string{
		"KAFKA_BROKERS": addrs,
		"DATABASE_URL":  "postgres://u:pw@" + fakeDBServer(t, time.Hour) + "/events?sslmode=disable",
	}))

	if err != nil {
		t.Errorf("run = %v, want nil: Ctrl-C during startup is not a failure", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("run took %v after cancel, want it to stop at once", took)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("Kafka got %d requests, want 0", n)
	}
}

// A Ping that times out on its own is a real failure, even though it is also a
// context error: only a canceled parent ctx means "stopping".
//
// This test changes the package variable pingTimeout, so it must never call
// t.Parallel(): another test running at the same time would see the short value.
func TestRunPingTimeoutIsAnError(t *testing.T) {
	old := pingTimeout
	pingTimeout = 300 * time.Millisecond
	t.Cleanup(func() { pingTimeout = old })
	// A fake cluster, not the default 127.0.0.1:9092: if the order of setup ever broke,
	// run would otherwise reach a developer's real Kafka and join the real ingest group.
	addrs, requests := countRequests(t)

	// Backstop: if pingTimeout were ignored, Ping would wait for the fake server (an
	// hour). After 5 s this cancels the parent ctx, so run returns nil (the Ctrl-C path)
	// and the checks below fail quickly instead of the whole test run hanging.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	start := time.Now()
	err := run(ctx, env(map[string]string{
		"KAFKA_BROKERS": addrs,
		"DATABASE_URL":  "postgres://u:pw@" + fakeDBServer(t, time.Hour) + "/events?sslmode=disable",
	}))

	// The time bound shows that pingTimeout, not something else, ended the wait.
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("run took %v, want about pingTimeout (300ms)", took)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("Kafka got %d requests, want 0", n)
	}

	if err == nil || !strings.Contains(err.Error(), "connect to database") {
		t.Errorf("run = %v, want a connect error", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("run = %v, want it to wrap context.DeadlineExceeded", err)
	}
}
