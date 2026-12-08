package main

import (
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/testdb"
)

// password appears in every URL below, so each test can check it never leaks.
const password = "s3cr3t-pw"

// These need no database: a malformed URL fails while parsing, and port 1 on
// localhost refuses the connection at once.
func TestConnectDBErrorsHideThePassword(t *testing.T) {
	cases := map[string]struct {
		url     string
		wantErr string
	}{
		"malformed URL":      {"postgres://u:" + password + "@db.invalid:notaport/events", "not a valid connection string"},
		"unterminated quote": {"host=db.invalid password='" + password, "not a valid connection string"},
		// Spaces around "=" are valid in Postgres, but pgx's masking misses them; with the
		// bad port, pgx's own parse error would print this password in full.
		"spaces around = and a bad port": {"host=db.invalid password = " + password + " port=x", "not a valid connection string"},
		"nothing listens there":          {"postgres://u:" + password + "@127.0.0.1:1/events?sslmode=disable", "connect to database"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			pool, err := connectDB(t.Context(), tc.url)
			if err == nil {
				pool.Close()
				t.Fatal("connectDB succeeded, want an error")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %v, want it to contain %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), password) {
				t.Errorf("error leaks the password: %v", err)
			}
		})
	}
}

func TestConnectDBIntegration(t *testing.T) {
	t.Run("creates the tables in the given schema, and a restart is a no-op", func(t *testing.T) {
		t.Parallel()
		dbURL := testdb.URL(t)
		for i := range 2 { // the second call is a restart: migrations already applied
			pool, err := connectDB(t.Context(), dbURL)
			if err != nil {
				t.Fatalf("connectDB call %d: %v", i+1, err)
			}
			for _, table := range []string{"events", "schema_migrations"} {
				if !testdb.TableExists(t, pool, table) {
					t.Errorf("call %d: table %s missing from the test schema", i+1, table)
				}
			}
			pool.Close() // before testdb's cleanup drops the schema
		}
	})

	t.Run("a wrong password fails at startup without leaking it", func(t *testing.T) {
		t.Parallel()
		base := os.Getenv(testdb.EnvVar)
		if base == "" {
			t.Skip("set " + testdb.EnvVar + " to run Postgres integration tests")
		}
		u, err := url.Parse(base)
		if err != nil {
			t.Fatalf("%s is not a URL", testdb.EnvVar)
		}
		u.User = url.UserPassword(u.User.Username(), password) // not the real one

		pool, err := connectDB(t.Context(), u.String())
		if err == nil {
			pool.Close()
			t.Fatal("connectDB succeeded with a wrong password")
		}
		if !strings.Contains(err.Error(), "connect to database") || strings.Contains(err.Error(), password) {
			t.Errorf("err = %v, want a connect error without the password", err)
		}
	})
}
