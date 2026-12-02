package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"
	"time"
	"uuid"
)

const maxFutureSkew = time.Minute

var (
	minValidTime = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	validEventTypes = map[string]bool{
		"login_success":      true,
		"login_failure":      true,
		"file_access":        true,
		"logout":             true,
		"privilege_change":   true,
		"network_connection": true,
	}
)

type Event struct {
	EventID   string         `json:"event_id"`
	Timestamp string         `json:"timestamp"`
	EventType string         `json:"event_type"`
	User      string         `json:"user"`
	SrcIP     string         `json:"src_ip"`
	DstIP     *string        `json:"dst_ip"`
	Country   string         `json:"country"`
	Details   map[string]any `json:"details"`
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	now := time.Now().UTC()
	hasErrors := false
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := bytes.TrimSpace(scanner.Bytes())

		if len(line) == 0 || line[0] != '{' {
			continue
		}

		e, err := decodeEvent(line)
		if err != nil {
			fmt.Fprintf(os.Stderr, "line %d: %v\n", lineNum, err)
			hasErrors = true
			continue
		}

		if err := validateEvent(e, now); err != nil {
			fmt.Fprintf(os.Stderr, "line %d (%s): %v\n", lineNum, e.EventID, err)
			hasErrors = true
			continue
		}

		fmt.Printf("OK: %s [%s] user=%s src=%s country=%s\n", e.EventID, e.EventType, e.User, e.SrcIP, e.Country)
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "reading stdin: %v\n", err)
		hasErrors = true
	}

	if hasErrors {
		os.Exit(1)
	}
}

func decodeEvent(line []byte) (Event, error) {
	var e Event
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()

	if err := dec.Decode(&e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}

	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return Event{}, errors.New("decode event: trailing data after JSON object")
	}

	return e, nil
}

func validateEvent(e Event, now time.Time) error {
	var errs []error

	if err := validateEventID(e.EventID); err != nil {
		errs = append(errs, fmt.Errorf("event_id: %w", err))
	}
	if err := validateTimestamp(e.Timestamp, now); err != nil {
		errs = append(errs, fmt.Errorf("timestamp: %w", err))
	}
	if !validEventTypes[e.EventType] {
		errs = append(errs, fmt.Errorf("event_type %q: unsupported event type", e.EventType))
	}
	if strings.TrimSpace(e.User) == "" {
		errs = append(errs, errors.New("user: must not be empty"))
	}
	if err := validateIP(e.SrcIP); err != nil {
		errs = append(errs, fmt.Errorf("src_ip: %w", err))
	}
	if e.DstIP != nil {
		if err := validateIP(*e.DstIP); err != nil {
			errs = append(errs, fmt.Errorf("dst_ip: %w", err))
		}
	}
	if err := validateCountry(e.Country); err != nil {
		errs = append(errs, fmt.Errorf("country: %w", err))
	}

	return errors.Join(errs...)
}

func validateEventID(s string) error {
	u, err := uuid.Parse(s)
	if err != nil {
		return fmt.Errorf("invalid UUID %q: %w", s, err)
	}
	if u.String() != s {
		return fmt.Errorf("invalid UUID %q: must be canonical lowercase", s)
	}
	if u == uuid.Nil() {
		return errors.New("nil UUID is not allowed")
	}
	return nil
}

func validateTimestamp(s string, now time.Time) error {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return fmt.Errorf("invalid RFC3339 value %q: %w", s, err)
	}
	if _, offset := t.Zone(); offset != 0 {
		return fmt.Errorf("%q must be in UTC (got offset %d)", s, offset)
	}
	if t.After(now.Add(maxFutureSkew)) {
		return fmt.Errorf("%q is %v in the future (max %v)", s, t.Sub(now), maxFutureSkew)
	}
	if t.Before(minValidTime) {
		return fmt.Errorf("%q is before minimum valid date (%s)", s, minValidTime.Format("2006-01-02"))
	}
	return nil
}

func validateIP(s string) error {
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return fmt.Errorf("invalid IP %q: %w", s, err)
	}
	if addr.Zone() != "" {
		return fmt.Errorf("invalid IP %q: unexpected zone %q", s, addr.Zone())
	}
	return nil
}

func validateCountry(s string) error {
	if len(s) != 2 {
		return fmt.Errorf("invalid country %q: must be 2 characters", s)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 'A' || s[i] > 'Z' {
			return fmt.Errorf("invalid country %q: must be uppercase ASCII letters", s)
		}
	}
	return nil
}
