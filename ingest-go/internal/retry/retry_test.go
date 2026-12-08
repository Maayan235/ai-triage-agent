package retry

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

var (
	errTransient = errors.New("connection refused")
	errPermanent = errors.New("check constraint violated")
)

func isTransient(err error) bool { return errors.Is(err, errTransient) }

// fakeClock replaces the real clock and sleep: each sleep records the wait and moves
// the clock forward, so the tests are instant and deterministic.
type fakeClock struct {
	t     time.Time
	waits []time.Duration
}

func (c *fakeClock) now() time.Time { return c.t }

func (c *fakeClock) sleep(ctx context.Context, d time.Duration) error {
	c.waits = append(c.waits, d)
	if err := ctx.Err(); err != nil {
		return err
	}
	c.t = c.t.Add(d)
	return nil
}

func testPolicy(c *fakeClock) Policy {
	return Policy{
		Initial: 200 * time.Millisecond,
		Max:     5 * time.Second,
		Budget:  30 * time.Second,
		now:     c.now,
		sleep:   c.sleep,
	}
}

// failing returns an op that fails with err the first n calls, then succeeds.
// calls counts every call.
func failing(n int, err error, calls *int) func(context.Context) error {
	return func(context.Context) error {
		*calls++
		if *calls <= n {
			return err
		}
		return nil
	}
}

func TestSuccessFirstTry(t *testing.T) {
	c := &fakeClock{}
	calls := 0
	if err := Do(t.Context(), testPolicy(c), isTransient, failing(0, nil, &calls)); err != nil {
		t.Fatalf("Do = %v, want nil", err)
	}
	if calls != 1 || len(c.waits) != 0 {
		t.Errorf("calls = %d, sleeps = %d; want 1 call and no sleeps", calls, len(c.waits))
	}
}

func TestTransientThenSuccess(t *testing.T) {
	c := &fakeClock{}
	calls := 0
	if err := Do(t.Context(), testPolicy(c), isTransient, failing(2, errTransient, &calls)); err != nil {
		t.Fatalf("Do = %v, want nil", err)
	}
	if calls != 3 || len(c.waits) != 2 {
		t.Errorf("calls = %d, sleeps = %d; want 3 calls and 2 sleeps", calls, len(c.waits))
	}
}

func TestPermanentErrorIsNotRetried(t *testing.T) {
	c := &fakeClock{}
	calls := 0
	err := Do(t.Context(), testPolicy(c), isTransient, failing(5, errPermanent, &calls))
	if !errors.Is(err, errPermanent) {
		t.Errorf("Do = %v, want %v", err, errPermanent)
	}
	if calls != 1 || len(c.waits) != 0 {
		t.Errorf("calls = %d, sleeps = %d; want 1 call and no sleeps", calls, len(c.waits))
	}
}

func TestBudgetExhausted(t *testing.T) {
	c := &fakeClock{}
	p := testPolicy(c)
	p.Budget = 2 * time.Second
	calls := 0

	err := Do(t.Context(), p, isTransient, failing(1_000_000, errTransient, &calls))

	if !errors.Is(err, errTransient) || !strings.Contains(err.Error(), "giving up") {
		t.Errorf("Do = %v, want a \"giving up\" error wrapping %v", err, errTransient)
	}
	var slept time.Duration
	for _, w := range c.waits {
		slept += w
	}
	if slept > p.Budget {
		t.Errorf("slept %v in total, more than the %v budget", slept, p.Budget)
	}
	if calls >= 1_000_000 {
		t.Error("Do never gave up")
	}
}

func TestCancelDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	c := &fakeClock{}
	p := testPolicy(c)
	// Ctrl-C arrives while Do is waiting before the second attempt.
	p.sleep = func(ctx context.Context, d time.Duration) error {
		cancel()
		return ctx.Err()
	}
	calls := 0

	err := Do(ctx, p, isTransient, failing(10, errTransient, &calls))

	if !errors.Is(err, context.Canceled) || !errors.Is(err, errTransient) {
		t.Errorf("Do = %v, want it to wrap both context.Canceled and %v", err, errTransient)
	}
	if calls != 1 {
		t.Errorf("calls = %d, want 1 (no attempt after cancel)", calls)
	}
}

// Ctrl-C arrives while op is running: Do must stop without even starting a wait.
func TestCancelDuringOp(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	c := &fakeClock{}
	calls := 0
	op := func(context.Context) error {
		calls++
		cancel()
		return errTransient
	}

	err := Do(ctx, testPolicy(c), isTransient, op)

	if !errors.Is(err, context.Canceled) || !errors.Is(err, errTransient) {
		t.Errorf("Do = %v, want it to wrap both context.Canceled and %v", err, errTransient)
	}
	if calls != 1 || len(c.waits) != 0 {
		t.Errorf("calls = %d, sleeps = %d; want 1 call and no sleeps", calls, len(c.waits))
	}
}

// waitDone blocks until ctx is done, like an op that hangs. It gives up after 2s, so
// a broken AttemptTimeout fails the test instead of hanging it.
func waitDone(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("op was never cut off")
	}
}

// An op that hangs is cut off after AttemptTimeout and then retried, even though
// isTransient doesn't know about timeouts. The timeout is real, so it is short.
func TestAttemptTimeoutIsRetried(t *testing.T) {
	c := &fakeClock{}
	p := testPolicy(c)
	p.AttemptTimeout = 10 * time.Millisecond
	calls := 0
	op := func(ctx context.Context) error {
		calls++
		if calls > 1 {
			return nil
		}
		waitDone(t, ctx)
		return ctx.Err()
	}

	if err := Do(t.Context(), p, isTransient, op); err != nil {
		t.Fatalf("Do = %v, want nil", err)
	}
	if calls != 2 || len(c.waits) != 1 {
		t.Errorf("calls = %d, sleeps = %d; want 2 calls and 1 sleep", calls, len(c.waits))
	}
}

// A permanent error stays permanent even if the attempt's time ran out meanwhile.
func TestPermanentErrorAfterAttemptTimeout(t *testing.T) {
	c := &fakeClock{}
	p := testPolicy(c)
	p.AttemptTimeout = time.Millisecond
	calls := 0
	op := func(ctx context.Context) error {
		calls++
		waitDone(t, ctx)
		return errPermanent
	}

	if err := Do(t.Context(), p, isTransient, op); err != errPermanent {
		t.Errorf("Do = %v, want %v unchanged", err, errPermanent)
	}
	if calls != 1 {
		t.Errorf("calls = %d, want 1", calls)
	}
}

func TestBackoffBounds(t *testing.T) {
	c := &fakeClock{}
	p := testPolicy(c)
	p.Budget = 1000 * time.Hour // never the reason to stop here
	calls := 0

	if err := Do(t.Context(), p, isTransient, failing(100, errTransient, &calls)); err != nil {
		t.Fatalf("Do = %v, want nil", err)
	}
	if len(c.waits) != 100 {
		t.Fatalf("got %d waits, want 100", len(c.waits))
	}
	for n, w := range c.waits {
		limit := p.Max
		if n < 30 { // 200ms << 30 still fits in an int64
			if d := p.Initial << n; d < limit {
				limit = d
			}
		}
		if w < 0 || w >= limit {
			t.Errorf("wait %d = %v, want in [0, %v)", n, w, limit)
		}
	}
}

// backoffCap itself must stay positive and at most Max, even far past the point
// where Initial << attempt would overflow.
func TestBackoffCapNeverOverflows(t *testing.T) {
	p := Policy{Initial: 200 * time.Millisecond, Max: 5 * time.Second}
	for attempt := 0; attempt <= 200; attempt++ {
		if c := backoffCap(p, attempt); c <= 0 || c > p.Max {
			t.Fatalf("backoffCap(attempt %d) = %v, want in (0, %v]", attempt, c, p.Max)
		}
	}
}

func TestOpGetsCallersContext(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(t.Context(), key{}, "from caller")
	for name, timeout := range map[string]time.Duration{"no attempt timeout": 0, "attempt timeout": time.Minute} {
		t.Run(name, func(t *testing.T) {
			p := testPolicy(&fakeClock{})
			p.AttemptTimeout = timeout
			var got any
			op := func(ctx context.Context) error {
				got = ctx.Value(key{})
				return nil
			}

			if err := Do(ctx, p, isTransient, op); err != nil {
				t.Fatalf("Do = %v, want nil", err)
			}
			if got != "from caller" {
				t.Errorf("op saw ctx value %v, want \"from caller\"", got)
			}
		})
	}
}

func TestBadPolicyPanics(t *testing.T) {
	for name, p := range map[string]Policy{
		"zero Initial": {Max: time.Second, Budget: time.Second},
		"zero Max":     {Initial: time.Second, Budget: time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("Do didn't panic")
				}
			}()
			_ = Do(t.Context(), p, isTransient, func(context.Context) error { return nil })
		})
	}
}

// sleepCtx is the real sleep, which the fake clock replaces in the tests above.
func TestSleepCtx(t *testing.T) {
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := sleepCtx(ctx, time.Hour); !errors.Is(err, context.Canceled) {
			t.Errorf("sleepCtx = %v, want context.Canceled", err)
		}
	})
	t.Run("waits", func(t *testing.T) {
		if err := sleepCtx(t.Context(), time.Millisecond); err != nil {
			t.Errorf("sleepCtx = %v, want nil", err)
		}
	})
}
