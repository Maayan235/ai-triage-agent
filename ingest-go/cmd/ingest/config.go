package main

import (
	"fmt"
	"strings"
)

const (
	// 127.0.0.1, not localhost: localhost can resolve to ::1 first, and the broker
	// only listens on IPv4 (same reason as in the generator).
	defaultBrokers = "127.0.0.1:9092"
	defaultTopic   = "raw-events"
	defaultGroup   = "ingest"
	defaultDLQ     = "dlq"
)

// Config holds the settings ingest reads from the environment.
type Config struct {
	Brokers  []string // KAFKA_BROKERS, comma-separated
	Topic    string   // KAFKA_TOPIC
	Group    string   // KAFKA_GROUP
	DLQTopic string   // KAFKA_DLQ_TOPIC
}

// loadConfig builds a Config from getenv. main passes os.Getenv; tests pass a map lookup,
// so they never touch the real environment.
func loadConfig(getenv func(string) string) (Config, error) {
	brokers, err := parseBrokers(valueOr(getenv("KAFKA_BROKERS"), defaultBrokers))
	if err != nil {
		return Config{}, err
	}
	return Config{
		Brokers:  brokers,
		Topic:    valueOr(getenv("KAFKA_TOPIC"), defaultTopic),
		Group:    valueOr(getenv("KAFKA_GROUP"), defaultGroup),
		DLQTopic: valueOr(getenv("KAFKA_DLQ_TOPIC"), defaultDLQ),
	}, nil
}

// valueOr returns v without surrounding spaces, or def when v is empty or only spaces.
func valueOr(v, def string) string {
	if v = strings.TrimSpace(v); v == "" {
		return def
	}
	return v
}

// parseBrokers splits a comma-separated list and trims each entry.
// An empty entry ("a,,b" or a trailing comma) is an error, not silently dropped.
func parseBrokers(s string) ([]string, error) {
	parts := strings.Split(s, ",")
	brokers := make([]string, 0, len(parts))
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, fmt.Errorf("KAFKA_BROKERS %q: entry %d is empty", s, i+1)
		}
		brokers = append(brokers, p)
	}
	return brokers, nil
}
