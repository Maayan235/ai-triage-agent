package main

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
)

// env returns a getenv function backed by a map.
func env(vars map[string]string) func(string) string {
	return func(key string) string { return vars[key] }
}

// testDatabaseURL is a made-up URL: loadConfig only reads it and never connects.
const testDatabaseURL = "postgres://ingest:secret@db.invalid:5432/events"

// withDB returns vars plus DATABASE_URL, which loadConfig requires. Without it, every
// test of another setting would fail on the missing URL instead.
func withDB(vars map[string]string) map[string]string {
	out := map[string]string{"DATABASE_URL": testDatabaseURL}
	maps.Copy(out, vars)
	return out
}

func TestLoadConfig(t *testing.T) {
	t.Run("defaults when only DATABASE_URL is set", func(t *testing.T) {
		cfg, err := loadConfig(env(withDB(nil)))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.Brokers, []string{"127.0.0.1:9092"}) {
			t.Errorf("Brokers = %v, want [127.0.0.1:9092]", cfg.Brokers)
		}
		if cfg.Topic != "raw-events" || cfg.Group != "ingest" || cfg.DLQTopic != "dlq" || cfg.JobsTopic != "triage-jobs" {
			t.Errorf("Topic, Group, DLQTopic, JobsTopic = %q, %q, %q, %q; want raw-events, ingest, dlq, triage-jobs",
				cfg.Topic, cfg.Group, cfg.DLQTopic, cfg.JobsTopic)
		}
		if got := string(cfg.DatabaseURL); got != testDatabaseURL {
			t.Errorf("DatabaseURL = %q, want %q", got, testDatabaseURL)
		}
	})

	t.Run("each variable overrides its default", func(t *testing.T) {
		otherURL := "postgres://other@db2.invalid/x"
		cfg, err := loadConfig(env(map[string]string{
			"KAFKA_BROKERS":    "kafka:19092",
			"KAFKA_TOPIC":      "other-events",
			"KAFKA_GROUP":      "ingest-test",
			"KAFKA_DLQ_TOPIC":  "dlq-test",
			"KAFKA_JOBS_TOPIC": "jobs-test",
			"DATABASE_URL":     otherURL,
		}))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.Brokers, []string{"kafka:19092"}) {
			t.Errorf("Brokers = %v, want [kafka:19092]", cfg.Brokers)
		}
		if cfg.Topic != "other-events" || cfg.Group != "ingest-test" || cfg.DLQTopic != "dlq-test" || cfg.JobsTopic != "jobs-test" {
			t.Errorf("Topic, Group, DLQTopic, JobsTopic = %q, %q, %q, %q; want other-events, ingest-test, dlq-test, jobs-test",
				cfg.Topic, cfg.Group, cfg.DLQTopic, cfg.JobsTopic)
		}
		if got := string(cfg.DatabaseURL); got != otherURL {
			t.Errorf("DatabaseURL = %q, want %q", got, otherURL)
		}
	})

	t.Run("missing DATABASE_URL is an error", func(t *testing.T) {
		// Only spaces counts as missing too, like the other settings.
		for name, url := range map[string]string{"unset": "", "only spaces": "   "} {
			t.Run(name, func(t *testing.T) {
				_, err := loadConfig(env(map[string]string{"DATABASE_URL": url}))
				if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
					t.Errorf("err = %v, want an error that names DATABASE_URL", err)
				}
			})
		}
	})

	t.Run("brokers are split and trimmed", func(t *testing.T) {
		cfg, err := loadConfig(env(withDB(map[string]string{"KAFKA_BROKERS": " a:9092, b:9092 "})))
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"a:9092", "b:9092"}; !slices.Equal(cfg.Brokers, want) {
			t.Errorf("Brokers = %q, want %q", cfg.Brokers, want)
		}
	})

	t.Run("empty broker entries are an error", func(t *testing.T) {
		for _, brokers := range []string{"a:9092,,b:9092", "a:9092,", ",a:9092", "a:9092, ,b:9092"} {
			t.Run(brokers, func(t *testing.T) {
				// Checking the message matters: with DATABASE_URL missing, the test would
				// get an error for the wrong reason and still pass.
				_, err := loadConfig(env(withDB(map[string]string{"KAFKA_BROKERS": brokers})))
				if err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
					t.Errorf("KAFKA_BROKERS=%q: err = %v, want an error that names KAFKA_BROKERS", brokers, err)
				}
			})
		}
	})
}

// Printing a Config, or its DatabaseURL, must never show the password: not with any
// fmt verb, and not with slog. Each output must also show [REDACTED], so a test can't
// pass on an empty string.
func TestConfigNeverPrintsDatabaseURL(t *testing.T) {
	cfg, err := loadConfig(env(withDB(nil)))
	if err != nil {
		t.Fatal(err)
	}
	slogText := func(v any) string {
		var buf bytes.Buffer
		slog.New(slog.NewTextHandler(&buf, nil)).Info("ingest started", "config", v)
		return buf.String()
	}
	slogJSON := func(v any) string {
		var buf bytes.Buffer
		slog.New(slog.NewJSONHandler(&buf, nil)).Info("ingest started", "config", v)
		return buf.String()
	}
	outputs := map[string]string{
		"%v":                    fmt.Sprintf("%v", cfg),
		"%+v":                   fmt.Sprintf("%+v", cfg),
		"%#v":                   fmt.Sprintf("%#v", cfg),
		"%+v of a pointer":      fmt.Sprintf("%+v", &cfg),
		"%s of the field":       fmt.Sprintf("%s", cfg.DatabaseURL),
		"%q of the field":       fmt.Sprintf("%q", cfg.DatabaseURL),
		"%#v of the field":      fmt.Sprintf("%#v", cfg.DatabaseURL),
		"slog text, value":      slogText(cfg),
		"slog text, pointer":    slogText(&cfg),
		"slog JSON, value":      slogJSON(cfg),
		"slog text, field only": slogText(cfg.DatabaseURL),
		// go vet rejects %d and %x on a string type; any(...) hides the type from vet,
		// which is exactly the case Format must cover.
		"%d of the field": fmt.Sprintf("%d", any(cfg.DatabaseURL)),
		"%x of the field": fmt.Sprintf("%x", any(cfg.DatabaseURL)),
		"json v1":         mustJSON(t, func() ([]byte, error) { return json.Marshal(cfg) }),
		"json v2":         mustJSON(t, func() ([]byte, error) { return jsonv2.Marshal(cfg) }),
		"String()":        cfg.DatabaseURL.String(),
		"GoString()":      cfg.DatabaseURL.GoString(),
	}
	for name, out := range outputs {
		t.Run(name, func(t *testing.T) {
			if strings.Contains(out, "secret") || strings.Contains(out, "db.invalid") {
				t.Errorf("output leaks the database URL: %s", out)
			}
			if !strings.Contains(out, redacted) {
				t.Errorf("output = %s, want %s in it", out, redacted)
			}
		})
	}
	// Config.LogValue still gives the short field names.
	if out := slogText(cfg); !strings.Contains(out, "config.jobs_topic=triage-jobs") || !strings.Contains(out, "config.database_url="+redacted) {
		t.Errorf("slog line = %s, want config.jobs_topic and a redacted config.database_url", out)
	}
}

// mustJSON returns the output of marshal as a string, failing the test on an error.
func mustJSON(t *testing.T, marshal func() ([]byte, error)) string {
	t.Helper()
	b, err := marshal()
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
