// Package testdb gives each test its own temporary Postgres schema, so integration
// tests can run in parallel against one database without seeing each other's tables.
//
// The tests are opt-in: without TEST_DATABASE_URL every helper here skips the test.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvVar is separate from the service's DATABASE_URL, so an exported production URL
// never makes the tests run against that database by accident.
const EnvVar = "TEST_DATABASE_URL"

// URL creates a fresh, uniquely named schema and returns TEST_DATABASE_URL with
// search_path set to "<schema>,public". Anything that connects with this URL, even
// code that only takes a URL string, works inside that schema. The schema is dropped
// when the test ends.
func URL(t testing.TB) string {
	t.Helper()
	base := os.Getenv(EnvVar)
	if base == "" {
		t.Skip("set " + EnvVar + " to run Postgres integration tests")
	}
	ctx := t.Context()

	// Unique schema name: test_<16 hex chars>.
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	schema := "test_" + hex.EncodeToString(b)
	quoted := pgx.Identifier{schema}.Sanitize() // safe quoting for an identifier

	// Build the URL first: a malformed TEST_DATABASE_URL fails before anything is created.
	withPath, err := withSearchPath(base, schema)
	if err != nil {
		t.Fatal(err)
	}

	// Admin pool (default search_path): creates and later drops the schema.
	admin, err := pgxpool.New(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)

	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	// Registered right after CREATE, so the schema is dropped even if later setup fails.
	// Cleanups run in reverse order, so anything the test opens with the returned URL
	// (and closes in its own cleanup) is closed before this DROP; admin closes last.
	t.Cleanup(func() {
		// t.Context() is already canceled here, so use Background.
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})
	return withPath
}

// Pool returns a pool on a fresh schema (see URL). It is closed when the test ends.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// TableExists reports whether table name exists in the test schema itself. It checks
// current_schema() only, so a table of the same name in public can't make it pass.
func TableExists(t testing.TB, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var exists bool
	err := pool.QueryRow(t.Context(),
		"SELECT to_regclass(quote_ident(current_schema()) || '.' || quote_ident($1)) IS NOT NULL",
		name).Scan(&exists)
	if err != nil {
		t.Fatalf("check table %s: %v", name, err)
	}
	return exists
}

// withSearchPath adds search_path=<schema>,public to a postgres:// URL, keeping any
// parameters already there (such as sslmode). pgx sends query parameters it doesn't
// know to the server as session settings, which is what makes this work.
//
// public stays on the path so extension types (e.g. pgvector's vector) resolve like in
// production. Only the URL form is supported: a "host=... dbname=..." string has no
// query to add to.
func withSearchPath(base, schema string) (string, error) {
	u, err := url.Parse(base)
	// The error and message never quote base: it holds a password.
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return "", fmt.Errorf("%s must be a postgres:// URL", EnvVar)
	}
	q := u.Query()
	// No space after the comma: Encode turns a space into "+", but pgx decodes values
	// like a path, where "+" stays "+". Postgres would then get "<schema>,+public" and
	// silently ignore the unknown schema "+public", dropping public from the path.
	q.Set("search_path", schema+",public")
	u.RawQuery = q.Encode()
	return u.String(), nil
}
