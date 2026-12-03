package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Maayan235/ai-triage-agent/ingest-go/migrations"
)

func TestListMigrations(t *testing.T) {
	t.Run("returns migrations sorted with SQL contents and ignores non-sql files", func(t *testing.T) {
		files := fstest.MapFS{
			"003_third.sql":  {Data: []byte("SELECT 3;")},
			"001_first.sql":  {Data: []byte("SELECT 1;")},
			"002_second.sql": {Data: []byte("SELECT 2;")},
			"README.md":      {Data: []byte("ignored")},
			"notes.txt":      {Data: []byte("also ignored")},
		}

		got, err := listMigrations(files)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("expected 3 migrations, got %d", len(got))
		}

		wantVersions := []string{"001", "002", "003"}
		wantNames := []string{"001_first.sql", "002_second.sql", "003_third.sql"}
		wantSQL := []string{"SELECT 1;", "SELECT 2;", "SELECT 3;"}
		for i := range got {
			if got[i].version != wantVersions[i] {
				t.Errorf("got[%d].version = %q, want %q", i, got[i].version, wantVersions[i])
			}
			if got[i].name != wantNames[i] {
				t.Errorf("got[%d].name = %q, want %q", i, got[i].name, wantNames[i])
			}
			if got[i].sql != wantSQL[i] {
				t.Errorf("got[%d].sql = %q, want %q", i, got[i].sql, wantSQL[i])
			}
		}
	})

	t.Run("rejects invalid migration filenames including uppercase extension", func(t *testing.T) {
		badNames := []string{
			"1_short_prefix.sql",
			"0001_long_prefix.sql",
			"001_UpperCase.sql",
			"001_events.SQL",
			"001-hyphen.sql",
			"001_.sql",
			"events.sql",
		}

		for _, bad := range badNames {
			t.Run(bad, func(t *testing.T) {
				files := fstest.MapFS{
					bad: {Data: []byte("SELECT 1;")},
				}
				if _, err := listMigrations(files); err == nil {
					t.Errorf("expected error for %q, got nil", bad)
				}
			})
		}
	})

	t.Run("rejects empty FS or no sql files", func(t *testing.T) {
		if _, err := listMigrations(fstest.MapFS{}); err == nil {
			t.Error("expected error for empty FS, got nil")
		}
		onlyDocs := fstest.MapFS{
			"README.md": {Data: []byte("docs")},
		}
		if _, err := listMigrations(onlyDocs); err == nil {
			t.Error("expected error when no .sql files exist, got nil")
		}
	})

	t.Run("rejects empty or whitespace-only sql file", func(t *testing.T) {
		for name, content := range map[string]string{
			"empty":      "",
			"whitespace": "  \n\t\r\n  ",
		} {
			t.Run(name, func(t *testing.T) {
				files := fstest.MapFS{
					"001_blank.sql": {Data: []byte(content)},
				}
				if _, err := listMigrations(files); err == nil {
					t.Errorf("expected error for %s SQL file, got nil", name)
				}
			})
		}
	})

	t.Run("rejects duplicate migration versions", func(t *testing.T) {
		files := fstest.MapFS{
			"001_events.sql": {Data: []byte("SELECT 1;")},
			"001_other.sql":  {Data: []byte("SELECT 2;")},
		}

		_, err := listMigrations(files)
		if err == nil {
			t.Fatal("expected error for duplicate version 001, got nil")
		}
		if !strings.Contains(err.Error(), "001_events.sql") || !strings.Contains(err.Error(), "001_other.sql") {
			t.Errorf("expected duplicate error to name both files, got %v", err)
		}
	})

	t.Run("loads embedded migrations.FS cleanly", func(t *testing.T) {
		got, err := listMigrations(migrations.FS)
		if err != nil {
			t.Fatalf("listMigrations(migrations.FS) error: %v", err)
		}
		if len(got) != 1 || got[0].version != "001" || got[0].name != "001_events.sql" {
			t.Fatalf("unexpected embedded migrations: %+v", got)
		}
		if !strings.Contains(got[0].sql, "CREATE TABLE events") {
			t.Errorf("expected embedded 001_events.sql to contain CREATE TABLE events, got:\n%s", got[0].sql)
		}
	})
}

// ---- Postgres integration tests (opt-in: set DATABASE_URL) ----

// newTestPool returns a pool whose search_path is a fresh, uniquely named schema.
// The schema is dropped when the test ends. Skips unless DATABASE_URL is set.
func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("set DATABASE_URL to run Postgres integration tests")
	}
	ctx := t.Context()

	// Unique schema name: test_<16 hex chars>.
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	schema := "test_" + hex.EncodeToString(b)
	quoted := pgx.Identifier{schema}.Sanitize() // safe quoting for an identifier

	// Admin pool (default search_path): creates and later drops the schema.
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		admin.Close()
		t.Fatal(err)
	}

	// Test pool: every unqualified table name resolves to the new schema.
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		pool.Close()
		// t.Context() is already canceled here, so use Background.
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
		admin.Close()
	})
	return pool
}

// tableExists reports whether name resolves to a table on the pool's search_path.
func tableExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(t.Context(), "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
		t.Fatalf("check table %s: %v", name, err)
	}
	return exists
}

// appliedVersions returns the versions in schema_migrations, sorted.
func appliedVersions(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(t.Context(), "SELECT version FROM schema_migrations ORDER BY version")
	if err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("scan schema_migrations: %v", err)
	}
	return versions
}

func TestMigrateIntegration(t *testing.T) {
	t.Run("applies embedded migrations", func(t *testing.T) {
		pool := newTestPool(t)
		ctx := t.Context()

		if err := Migrate(ctx, pool, migrations.FS); err != nil {
			t.Fatal(err)
		}
		if !tableExists(t, pool, "events") {
			t.Error("table events was not created")
		}
		if got, want := appliedVersions(t, pool), []string{"001"}; !slices.Equal(got, want) {
			t.Errorf("schema_migrations = %v, want %v", got, want)
		}
	})

	t.Run("second run is a no-op", func(t *testing.T) {
		pool := newTestPool(t)
		ctx := t.Context()

		for i := range 2 {
			if err := Migrate(ctx, pool, migrations.FS); err != nil {
				t.Fatalf("run %d: %v", i+1, err)
			}
		}
		if got, want := appliedVersions(t, pool), []string{"001"}; !slices.Equal(got, want) {
			t.Errorf("schema_migrations after two runs = %v, want %v", got, want)
		}
	})

	t.Run("failing migration rolls back and earlier ones stay applied", func(t *testing.T) {
		pool := newTestPool(t)
		ctx := t.Context()
		files := fstest.MapFS{
			"001_ok.sql":     {Data: []byte("CREATE TABLE a (id int); CREATE TABLE b (id int);")}, // also proves multi-statement Exec
			"002_broken.sql": {Data: []byte("CREATE TABLE c (id int); THIS IS NOT SQL;")},
		}

		err := Migrate(ctx, pool, files)
		if err == nil {
			t.Fatal("Migrate succeeded, want an error from 002_broken.sql")
		}
		if !strings.Contains(err.Error(), "002_broken.sql") {
			t.Errorf("error %q does not name the failing file", err)
		}
		for _, name := range []string{"a", "b"} {
			if !tableExists(t, pool, name) {
				t.Errorf("table %s missing: 001 should stay applied", name)
			}
		}
		if tableExists(t, pool, "c") {
			t.Error("table c exists: 002 should have rolled back as a whole")
		}
		if got, want := appliedVersions(t, pool), []string{"001"}; !slices.Equal(got, want) {
			t.Errorf("schema_migrations = %v, want %v", got, want)
		}
	})

	t.Run("CHECK violation is a class-23 error with a named constraint", func(t *testing.T) {
		pool := newTestPool(t)
		ctx := t.Context()
		if err := Migrate(ctx, pool, migrations.FS); err != nil {
			t.Fatal(err)
		}
		_, err := pool.Exec(ctx, `INSERT INTO events
			(event_id, event_time, event_type, user_name, src_ip, country, kafka_partition, kafka_offset)
			VALUES ($1, now(), 'login_success', 'maya', '10.0.0.1', 'il', 0, 0)`,
			"2ae01611-ba89-4582-9913-7fd23e9877ec")

		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) {
			t.Fatalf("got error %v, want *pgconn.PgError", err)
		}
		if pgErr.Code != "23514" { // check_violation (class 23 = integrity constraint)
			t.Errorf("code = %s, want 23514", pgErr.Code)
		}
		if pgErr.ConstraintName != "events_country_format" {
			t.Errorf("constraint = %q, want events_country_format", pgErr.ConstraintName)
		}
	})
}
