package store

import (
	"testing"
	"testing/fstest"

	"github.com/Maayan235/ai-triage-agent/ingest-go/migrations"
)

func TestListMigrations(t *testing.T) {
	t.Run("returns migrations sorted by filename and ignores non-sql files", func(t *testing.T) {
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
		for i := range got {
			if got[i].version != wantVersions[i] {
				t.Errorf("got[%d].version = %q, want %q", i, got[i].version, wantVersions[i])
			}
			if got[i].name != wantNames[i] {
				t.Errorf("got[%d].name = %q, want %q", i, got[i].name, wantNames[i])
			}
		}
	})

	t.Run("rejects invalid migration filenames", func(t *testing.T) {
		badNames := []string{
			"1_short_prefix.sql",
			"0001_long_prefix.sql",
			"001_UpperCase.sql",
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

	t.Run("rejects duplicate migration versions", func(t *testing.T) {
		files := fstest.MapFS{
			"001_events.sql": {Data: []byte("SELECT 1;")},
			"001_other.sql":  {Data: []byte("SELECT 2;")},
		}

		if _, err := listMigrations(files); err == nil {
			t.Error("expected error for duplicate version 001, got nil")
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
	})
}
