package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/testdb"
)

// realDialError returns the *net.OpError of a refused TCP connection.
func realDialError(t *testing.T) error {
	t.Helper()
	conn, err := net.Dial("tcp", "127.0.0.1:1")
	if err == nil {
		conn.Close()
		t.Fatal("something listens on 127.0.0.1:1")
	}
	var opErr *net.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("dial error %T is not a *net.OpError", err)
	}
	return err
}

// realConnectError returns pgx's *pgconn.ConnectError for a refused connection.
func realConnectError(t *testing.T) error {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), "postgres://u@127.0.0.1:1/x?sslmode=disable")
	if err == nil {
		conn.Close(t.Context())
		t.Fatal("pgx connected to 127.0.0.1:1")
	}
	var connectErr *pgconn.ConnectError
	if !errors.As(err, &connectErr) {
		t.Fatalf("pgx error %T is not a *pgconn.ConnectError", err)
	}
	return err
}

// serverRejectError returns pgx's error when a server answers the startup with a FATAL
// error code: a *pgconn.ConnectError wrapping a *pgconn.PgError. The server is a few
// lines of pgproto3 (part of pgx), so this runs without a database.
func serverRejectError(t *testing.T, code string) error {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		backend := pgproto3.NewBackend(conn, conn)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return
		}
		backend.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: code, Message: "rejected by the fake server"})
		backend.Flush()
	}()

	conn, err := pgx.Connect(t.Context(), "postgres://u@"+ln.Addr().String()+"/x?sslmode=disable")
	if err == nil {
		conn.Close(t.Context())
		t.Fatal("pgx connected to the fake server")
	}
	var connectErr *pgconn.ConnectError
	var pgErr *pgconn.PgError
	if !errors.As(err, &connectErr) || !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("err = %v, want a ConnectError wrapping a %s PgError", err, code)
	}
	return err
}

func TestErrorClassification(t *testing.T) {
	pg := func(code string) error { return &pgconn.PgError{Code: code} }
	cases := []struct {
		name          string
		err           error
		wantTransient bool
		wantData      bool
	}{
		{"nil", nil, false, false},
		{"context.Canceled", context.Canceled, false, false},
		// retry.Do's error on Ctrl-C wraps ctx.Err() and a last error that looks transient.
		{"canceled with a transient last error", fmt.Errorf("%w (last error: %w)", context.Canceled, io.EOF), false, false},
		{"context.DeadlineExceeded", context.DeadlineExceeded, true, false},
		{"ErrNotFound", ErrNotFound, false, false},
		{"ErrNotFound with a deadline", fmt.Errorf("%w (last error: %w)", context.DeadlineExceeded, ErrNotFound), false, false},

		{"08006 connection failure", pg("08006"), true, false},
		{"08001 cannot connect", pg("08001"), true, false},
		{"40001 serialization failure", pg("40001"), true, false},
		{"40P01 deadlock", pg("40P01"), true, false},
		{"53300 too many connections", pg("53300"), true, false},
		{"57P01 admin shutdown", pg("57P01"), true, false},
		{"57P02 crash shutdown", pg("57P02"), true, false},
		{"57P03 cannot connect now", pg("57P03"), true, false},
		{"55P03 lock not available", pg("55P03"), true, false},

		{"23514 check violation", pg("23514"), false, true},
		{"23505 unique violation", pg("23505"), false, true},
		{"22P02 invalid text", pg("22P02"), false, true},
		{"22001 string too long", pg("22001"), false, true},
		{"42P01 undefined table", pg("42P01"), false, false},
		{"28P01 wrong password", pg("28P01"), false, false},
		{"28000 invalid authorization", pg("28000"), false, false},
		{"3D000 database does not exist", pg("3D000"), false, false},
		{"57014 other 57 code", pg("57014"), false, false},
		{"55000 other 55 code", pg("55000"), false, false},
		{"empty code", pg(""), false, false},

		{"real *net.OpError", realDialError(t), true, false},
		{"real *pgconn.ConnectError", realConnectError(t), true, false},
		// Postgres answered inside a ConnectError: the code decides.
		{"ConnectError wrapping 28P01", serverRejectError(t, "28P01"), false, false},
		{"ConnectError wrapping 3D000", serverRejectError(t, "3D000"), false, false},
		{"ConnectError wrapping 57P03", serverRejectError(t, "57P03"), true, false},
		{"ConnectError wrapping 53300", serverRejectError(t, "53300"), true, false},
		{"io.EOF", io.EOF, true, false},
		{"io.ErrUnexpectedEOF", io.ErrUnexpectedEOF, true, false},
		{"unknown error", errors.New("boom"), true, false},
	}
	for _, tc := range cases {
		forms := map[string]error{"bare": tc.err}
		if tc.err != nil { // %w of nil is not nil, so nil is only checked bare
			// Wrapped twice, like Store's "insert event ...: %w" inside retry.Do's wrap.
			forms["wrapped twice"] = fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", tc.err))
		}
		for form, err := range forms {
			t.Run(tc.name+"/"+form, func(t *testing.T) {
				if got := IsTransient(err); got != tc.wantTransient {
					t.Errorf("IsTransient(%v) = %v, want %v", err, got, tc.wantTransient)
				}
				if got := IsDataError(err); got != tc.wantData {
					t.Errorf("IsDataError(%v) = %v, want %v", err, got, tc.wantData)
				}
			})
		}
	}
}

// A wrong password gives a *pgconn.ConnectError that wraps a *pgconn.PgError (28P01).
// Postgres answered, so its code decides: not transient. Retrying can't fix a password,
// and repeated failed logins can trigger lockouts or alerts. This needs the PgError rule
// before the ConnectError rule, which would otherwise call it transient.
func TestWrongPasswordIsNotTransient(t *testing.T) {
	base := os.Getenv(testdb.EnvVar)
	if base == "" {
		t.Skip("set " + testdb.EnvVar + " to run Postgres integration tests")
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("%s is not a URL", testdb.EnvVar)
	}
	u.User = url.UserPassword(u.User.Username(), "not-the-password")

	conn, err := pgx.Connect(t.Context(), u.String())
	if err == nil {
		conn.Close(t.Context())
		t.Fatal("connected with a wrong password")
	}
	var connectErr *pgconn.ConnectError
	var pgErr *pgconn.PgError
	if !errors.As(err, &connectErr) || !errors.As(err, &pgErr) || pgErr.Code != "28P01" {
		t.Fatalf("err = %v, want a ConnectError wrapping a 28P01 PgError", err)
	}
	if IsTransient(err) || IsDataError(err) {
		t.Errorf("IsTransient, IsDataError = %v, %v; want false, false", IsTransient(err), IsDataError(err))
	}
}
