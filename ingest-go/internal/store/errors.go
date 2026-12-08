package store

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
)

// sentinels are the errors this package defines. Each is a fact about the data (such
// as "no such event"), so retrying gives the same answer: none of them is transient.
// Add every new sentinel here.
var sentinels = []error{ErrNotFound}

// IsTransient reports whether an error from a Store method is worth retrying.
//
// It is not the opposite of IsDataError: an error can be neither, such as an undefined
// table (a bug or a deployment problem). The checks run in order; the first match wins.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	// Shutdown, not a failure. Checked first: on Ctrl-C, retry.Do wraps both ctx.Err()
	// and the last error, and that last error may well look transient.
	if errors.Is(err, context.Canceled) {
		return false
	}
	for _, s := range sentinels {
		if errors.Is(err, s) {
			return false
		}
	}

	// Attempt and network timeouts.
	if errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) {
		return true
	}

	// Postgres answered with a SQLSTATE code: the code decides, even inside a
	// ConnectError. So a wrong password (28P01) or a missing database (3D000) fails at
	// once: retrying can't fix them, and repeated failed logins can trigger lockouts or
	// alerts. Checked before the connection rules, which would otherwise call every
	// ConnectError transient.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return transientSQLState(pgErr.Code)
	}

	// No answer arrived: the connection was refused, reset, or closed mid-query.
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	if errors.As(err, &connectErr) || errors.As(err, &netErr) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		pgconn.SafeToRetry(err) {
		return true
	}

	// Any other error is retried. That is safe because all three Store operations are
	// idempotent: InsertEvent uses ON CONFLICT DO NOTHING, TriageStatus only reads, and
	// MarkEnqueued sets the same values again. So a needless retry costs only time, and
	// the retry budget limits that. The opposite mistake, giving up on a hiccup, would
	// stop the whole consumer.
	return true
}

// transientSQLState reports whether a Postgres error code means "try again later".
func transientSQLState(code string) bool {
	switch code {
	case "57P01", // admin_shutdown
		"57P02", // crash_shutdown
		"57P03", // cannot_connect_now
		"55P03": // lock_not_available
		return true
	}
	switch sqlStateClass(code) {
	case "08", // connection exception
		"40", // transaction rollback: serialization failure, deadlock
		"53": // insufficient resources
		return true
	}
	return false // 22, 23, 28, 3D, 42 and the rest: retrying gives the same answer
}

// IsDataError reports whether Postgres rejected the record's data (classes 22 and 23).
// Such a record goes to the DLQ: it will never be stored as it is.
func IsDataError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch sqlStateClass(pgErr.Code) {
	case "22", // data exception, e.g. 22P02 invalid text representation
		"23": // integrity constraint violation, e.g. 23514 check violation
		return true
	}
	return false
}

// sqlStateClass returns the first two characters of a SQLSTATE code: its class.
func sqlStateClass(code string) string {
	if len(code) < 2 {
		return ""
	}
	return code[:2]
}
