package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
)

const (
	// 127.0.0.1, not localhost: localhost can resolve to ::1 first, and the broker
	// only listens on IPv4 (same reason as in the generator).
	defaultBrokers   = "127.0.0.1:9092"
	defaultTopic     = "raw-events"
	defaultGroup     = "ingest"
	defaultDLQ       = "dlq"
	defaultJobsTopic = "triage-jobs"
)

// Config holds the settings ingest reads from the environment.
type Config struct {
	Brokers   []string // KAFKA_BROKERS, comma-separated
	Topic     string   // KAFKA_TOPIC
	Group     string   // KAFKA_GROUP
	DLQTopic  string   // KAFKA_DLQ_TOPIC
	JobsTopic string   // KAFKA_JOBS_TOPIC

	// DatabaseURL is DATABASE_URL. It contains the password, so it has no default and
	// is a secret: fmt, slog and encoding/json print it as [REDACTED]. Convert it with string(...) only
	// where the real value is needed (connectDB).
	DatabaseURL secret
}

// redacted is what a secret prints as.
const redacted = "[REDACTED]"

// secret is a string that never prints its value. Only an explicit string(s)
// conversion gets the real value. Each method covers one way of printing:
//   - Format: fmt calls it for every verb (%v, %+v, %#v, %s, %q, %d, %x, ...), also
//     on struct fields, so printing a whole Config is safe too.
//   - MarshalText: encoding/json, v1 and v2, uses it instead of the raw string.
//   - LogValue: slog calls it, whatever the handler.
//   - String and GoString: for code that calls them directly or only checks for
//     fmt.Stringer, such as some loggers.
type secret string

func (secret) Format(f fmt.State, _ rune)   { io.WriteString(f, redacted) }
func (secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }
func (secret) LogValue() slog.Value         { return slog.StringValue(redacted) }
func (secret) String() string               { return redacted }
func (secret) GoString() string             { return redacted }

// loadConfig builds a Config from getenv. main passes os.Getenv; tests pass a map lookup,
// so they never touch the real environment.
func loadConfig(getenv func(string) string) (Config, error) {
	brokers, err := parseBrokers(valueOr(getenv("KAFKA_BROKERS"), defaultBrokers))
	if err != nil {
		return Config{}, err
	}
	// The error never quotes the value: a URL that is set but malformed could still
	// hold a real password.
	dbURL := strings.TrimSpace(getenv("DATABASE_URL"))
	if dbURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	return Config{
		Brokers:     brokers,
		Topic:       valueOr(getenv("KAFKA_TOPIC"), defaultTopic),
		Group:       valueOr(getenv("KAFKA_GROUP"), defaultGroup),
		DLQTopic:    valueOr(getenv("KAFKA_DLQ_TOPIC"), defaultDLQ),
		JobsTopic:   valueOr(getenv("KAFKA_JOBS_TOPIC"), defaultJobsTopic),
		DatabaseURL: secret(dbURL),
	}, nil
}

// LogValue makes slog print a Config as a group with short snake_case field names.
// The password is safe either way: DatabaseURL is a secret, which hides itself.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("brokers", c.Brokers),
		slog.String("topic", c.Topic),
		slog.String("group", c.Group),
		slog.String("dlq_topic", c.DLQTopic),
		slog.String("jobs_topic", c.JobsTopic),
		slog.Any("database_url", c.DatabaseURL),
	)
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
