package main

import (
	"slices"
	"testing"
)

// env returns a getenv function backed by a map.
func env(vars map[string]string) func(string) string {
	return func(key string) string { return vars[key] }
}

func TestLoadConfig(t *testing.T) {
	t.Run("defaults when nothing is set", func(t *testing.T) {
		cfg, err := loadConfig(env(nil))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.Brokers, []string{"127.0.0.1:9092"}) {
			t.Errorf("Brokers = %v, want [127.0.0.1:9092]", cfg.Brokers)
		}
		if cfg.Topic != "raw-events" || cfg.Group != "ingest" || cfg.DLQTopic != "dlq" {
			t.Errorf("Topic, Group, DLQTopic = %q, %q, %q; want raw-events, ingest, dlq", cfg.Topic, cfg.Group, cfg.DLQTopic)
		}
	})

	t.Run("each variable overrides its default", func(t *testing.T) {
		cfg, err := loadConfig(env(map[string]string{
			"KAFKA_BROKERS":   "kafka:19092",
			"KAFKA_TOPIC":     "other-events",
			"KAFKA_GROUP":     "ingest-test",
			"KAFKA_DLQ_TOPIC": "dlq-test",
		}))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.Brokers, []string{"kafka:19092"}) {
			t.Errorf("Brokers = %v, want [kafka:19092]", cfg.Brokers)
		}
		if cfg.Topic != "other-events" || cfg.Group != "ingest-test" || cfg.DLQTopic != "dlq-test" {
			t.Errorf("Topic, Group, DLQTopic = %q, %q, %q; want other-events, ingest-test, dlq-test",
				cfg.Topic, cfg.Group, cfg.DLQTopic)
		}
	})

	t.Run("brokers are split and trimmed", func(t *testing.T) {
		cfg, err := loadConfig(env(map[string]string{"KAFKA_BROKERS": " a:9092, b:9092 "}))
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
				if _, err := loadConfig(env(map[string]string{"KAFKA_BROKERS": brokers})); err == nil {
					t.Errorf("KAFKA_BROKERS=%q: got no error", brokers)
				}
			})
		}
	})
}
