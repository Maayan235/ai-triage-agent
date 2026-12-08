// Package retry calls an operation again after transient failures, with exponential
// backoff, full jitter, a timeout per attempt and a total time budget.
//
// The caller decides what counts as transient (retryable), so the package knows
// nothing about Postgres or HTTP: ingest retries "connection lost, not a data error",
// the classify worker retries "timeout or 5xx".
package retry

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Policy says how long to wait between attempts and how long to keep trying.
// Initial and Max must be positive; Do panics otherwise.
type Policy struct {
	Initial time.Duration // backoff cap for the first wait, e.g. 200ms
	Max     time.Duration // cap on any single wait, e.g. 5s

	// Budget is the total time allowed, e.g. 30s. No attempt starts after it, but
	// one that starts just before it can still run for AttemptTimeout, so the worst
	// case for Do is Budget + AttemptTimeout.
	Budget time.Duration

	// AttemptTimeout limits a single call of op, e.g. 5s. Without it, one op that
	// hangs (a connect to an unreachable host) can run far past Budget. 0 means no
	// limit. It works through op's context, so op must respect that context.
	AttemptTimeout time.Duration

	// Replaced in tests so they run without real waiting. nil means the real ones.
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error
}

// Do calls op until it succeeds, returns a non-retryable error, the budget runs out,
// or ctx is canceled.
//
//   - A non-retryable error is returned unchanged, so the caller can match it with
//     errors.As (for example to send the record to the DLQ).
//   - An attempt cut off by AttemptTimeout is always retried, without asking retryable.
//   - When the budget runs out, the last error is wrapped in "giving up after N attempts".
//   - On cancel, both ctx.Err() and the last error are wrapped, so errors.Is works for each.
func Do(ctx context.Context, p Policy, retryable func(error) bool, op func(context.Context) error) error {
	// A Policy is set in code, so a bad one is a bug, not a runtime condition. With
	// a zero cap every wait would be 0 and Do would hammer the database.
	if p.Initial <= 0 || p.Max <= 0 {
		panic(fmt.Sprintf("retry: Initial and Max must be positive, got %v and %v", p.Initial, p.Max))
	}
	now := p.now
	if now == nil {
		now = time.Now
	}
	sleep := p.sleep
	if sleep == nil {
		sleep = sleepCtx
	}

	start := now()
	for attempt := 0; ; attempt++ {
		timedOut, err := callOnce(ctx, p.AttemptTimeout, op)
		if err == nil {
			return nil
		}
		// This is the caller's ctx, not the attempt's: an attempt that timed out is
		// retried, but a canceled caller means we are shutting down.
		if ctx.Err() != nil {
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		}
		if !timedOut && !retryable(err) {
			return err
		}

		// Full jitter: a random wait in [0, cap). Without it, every consumer that
		// failed at the same moment would retry at the same moment too, and hit the
		// recovering database together.
		wait := rand.N(backoffCap(p, attempt))
		if now().Sub(start)+wait > p.Budget {
			return fmt.Errorf("giving up after %d attempts: %w", attempt+1, err)
		}
		if serr := sleep(ctx, wait); serr != nil {
			return fmt.Errorf("%w (last error: %w)", serr, err)
		}
	}
}

// callOnce runs op once, limited to timeout when it is positive. timedOut reports
// whether op failed because of that limit. It is a separate function so that the
// deferred cancel runs after each attempt; inside Do's loop the deferred calls would
// pile up until Do returned.
func callOnce(ctx context.Context, timeout time.Duration, op func(context.Context) error) (timedOut bool, err error) {
	if timeout <= 0 {
		return false, op(ctx)
	}
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err = op(attemptCtx)
	// Check both: a permanent error that arrives just as time runs out is still permanent.
	timedOut = attemptCtx.Err() != nil && errors.Is(err, context.DeadlineExceeded)
	return timedOut, err
}

// backoffCap is min(Max, Initial * 2^attempt), computed by doubling. Doubling stops
// once Max is reached, so a long run of attempts can't overflow time.Duration (an
// int64): Initial << 40 would already be negative, and rand.N panics on that.
func backoffCap(p Policy, attempt int) time.Duration {
	d := p.Initial
	for i := 0; i < attempt && d < p.Max; i++ {
		d *= 2
	}
	return min(d, p.Max)
}

// sleepCtx waits for d, or returns ctx.Err() at once if ctx is canceled first.
// time.Sleep can't be interrupted, so Ctrl-C would otherwise wait out the backoff.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
