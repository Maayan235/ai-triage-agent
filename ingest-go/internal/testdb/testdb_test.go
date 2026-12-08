package testdb

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// These run without a database: pgx's own parser reads the URL back, which proves
// search_path reaches the connection settings instead of being dropped.
func TestWithSearchPath(t *testing.T) {
	const schema = "test_0123456789abcdef"
	const want = schema + ",public"

	cases := map[string]string{
		"no query":                 "postgres://u:secret@db.invalid:5432/events",
		"keeps sslmode":            "postgres://u:secret@db.invalid:5432/events?sslmode=disable",
		"replaces old search_path": "postgresql://u:secret@db.invalid/events?search_path=other",
	}
	for name, base := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := withSearchPath(base, schema)
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := pgx.ParseConfig(got)
			if err != nil {
				t.Fatalf("pgx can't parse %q: %v", got, err)
			}
			if sp := cfg.RuntimeParams["search_path"]; sp != want {
				t.Errorf("search_path = %q, want %q (url %q)", sp, want, got)
			}
			if cfg.Password != "secret" || cfg.Database != "events" {
				t.Errorf("password, database = %q, %q; want the original secret, events", cfg.Password, cfg.Database)
			}
			if strings.Contains(base, "sslmode=disable") && cfg.TLSConfig != nil {
				t.Error("sslmode=disable was lost: TLS is on")
			}
		})
	}
}

func TestWithSearchPathRejectsNonURL(t *testing.T) {
	for _, base := range []string{"host=db.invalid password=secret dbname=events", "mysql://u:secret@db.invalid/events"} {
		_, err := withSearchPath(base, "test_x")
		if err == nil {
			t.Errorf("withSearchPath(%q) succeeded, want an error", base)
			continue
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("error leaks the password: %v", err)
		}
	}
}

// A connection made from URL(t) really works inside the new schema. current_schema()
// is NULL when the first schema on the path doesn't exist, so a non-NULL test_ value
// proves the schema was created and that search_path reached the server.
func TestURLConnectsToTheNewSchema(t *testing.T) {
	conn, err := pgx.Connect(t.Context(), URL(t))
	if err != nil {
		t.Fatal(err)
	}
	// Registered after URL's cleanups, so it runs before the schema is dropped.
	t.Cleanup(func() { conn.Close(context.Background()) })

	var schema *string
	var searchPath string
	if err := conn.QueryRow(t.Context(), "SELECT current_schema(), current_setting('search_path')").Scan(&schema, &searchPath); err != nil {
		t.Fatal(err)
	}
	if schema == nil {
		t.Fatal("current_schema() is NULL: the first schema on search_path doesn't exist")
	}
	if !strings.HasPrefix(*schema, "test_") {
		t.Fatalf("current_schema() = %q, want a test_ schema", *schema)
	}
	if want := *schema + ",public"; searchPath != want {
		t.Errorf("search_path = %q, want %q", searchPath, want)
	}
}
