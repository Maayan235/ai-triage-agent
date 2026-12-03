// Package store manages database schema migrations and event persistence.
package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

var migrationFilePattern = regexp.MustCompile(`^(\d{3})_[a-z0-9_]+\.sql$`)

type migration struct {
	version string
	name    string
	sql     string
}

// Migrate applies every migration in files that isn't recorded in schema_migrations yet.
//
// NOTE: running migrations at startup is fine for one replica. With several replicas they
// would race, and a rolling deploy could run old code against a new schema — so move this to
// a separate step (Kubernetes Job / Helm pre-upgrade hook) before scaling out.
func Migrate(ctx context.Context, pool *pgxpool.Pool, files fs.FS) error {
	// Validate the files first: a bad file must fail before anything is written to the database.
	migs, err := listMigrations(files)
	if err != nil {
		return err
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    text PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("create schema_migrations table: %w", err)
	}

	applied, err := loadAppliedVersions(ctx, pool)
	if err != nil {
		return err
	}

	for _, m := range migs {
		if applied[m.version] {
			slog.Info("migration skipped", "version", m.version, "name", m.name)
			continue
		}
		if err := applyOne(ctx, pool, m); err != nil {
			return err
		}
		slog.Info("migration applied", "version", m.version, "name", m.name)
	}

	return nil
}

func loadAppliedVersions(ctx context.Context, pool *pgxpool.Pool) (map[string]bool, error) {
	rows, err := pool.Query(ctx, "SELECT version FROM schema_migrations")
	if err != nil {
		return nil, fmt.Errorf("query applied migrations: %w", err)
	}
	defer rows.Close()

	applied := make(map[string]bool)
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			return nil, fmt.Errorf("scan applied migration version: %w", err)
		}
		applied[version] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applied migrations: %w", err)
	}

	return applied, nil
}

func applyOne(ctx context.Context, pool *pgxpool.Pool, m migration) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("migration %s: begin: %w", m.name, err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, m.sql); err != nil {
		return fmt.Errorf("migration %s: %w", m.name, err)
	}

	if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version) VALUES ($1)", m.version); err != nil {
		return fmt.Errorf("migration %s: record version: %w", m.name, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("migration %s: commit: %w", m.name, err)
	}

	return nil
}

func listMigrations(files fs.FS) ([]migration, error) {
	// fs.ReadDir returns entries sorted by filename; zero-padded prefixes keep version order.
	entries, err := fs.ReadDir(files, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations directory: %w", err)
	}

	var result []migration
	seenVersions := make(map[string]string)

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.EqualFold(path.Ext(name), ".sql") {
			continue
		}

		matches := migrationFilePattern.FindStringSubmatch(name)
		if matches == nil {
			return nil, fmt.Errorf("invalid migration filename %q: must match %s", name, migrationFilePattern.String())
		}
		version := matches[1]

		if prev, exists := seenVersions[version]; exists {
			return nil, fmt.Errorf("duplicate migration version %s: %q and %q", version, prev, name)
		}
		seenVersions[version] = name

		data, err := fs.ReadFile(files, name)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", name, err)
		}
		sqlText := string(data)
		if strings.TrimSpace(sqlText) == "" {
			return nil, fmt.Errorf("migration %s: file is empty", name)
		}

		result = append(result, migration{
			version: version,
			name:    name,
			sql:     sqlText,
		})
	}

	if len(result) == 0 {
		return nil, errors.New("no migrations found")
	}

	return result, nil
}
