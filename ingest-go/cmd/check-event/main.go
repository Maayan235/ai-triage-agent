// Command check-event reads JSON event lines from stdin, validates them against
// the event schema, and writes valid summaries to stdout or errors to stderr.
package main

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"
	"time"
	"uuid"
)

const (
	maxFutureSkew = time.Minute
	maxLineBytes  = 1024 * 1024
)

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
	os.Exit(run(os.Stdin, os.Stdout, os.Stderr, time.Now))
}

func run(in io.Reader, out, errOut io.Writer, now func() time.Time) int {
	// known limitation: Scanner stops on lines > 1 MB.
	scanner := bufio.NewScanner(in)
	scanner.Buffer(nil, maxLineBytes)

	hasErrors := false
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := bytes.TrimSpace(scanner.Bytes())

		if len(line) == 0 || isKnownHeader(line) {
			continue
		}

		if line[0] != '{' {
			fmt.Fprintf(errOut, "line %d: expected JSON object, got %q\n", lineNum, line)
			hasErrors = true
			continue
		}

		e, err := decodeEvent(line)
		if err != nil {
			fmt.Fprintf(errOut, "line %d: %v\n", lineNum, err)
			hasErrors = true
			continue
		}

		if err := validateEvent(e, now()); err != nil {
			printErrors(errOut, lineNum, e.EventID, err)
			hasErrors = true
			continue
		}

		fmt.Fprintf(out, "OK: %s [%s] user=%s src=%s country=%s\n",
			e.EventID, e.EventType, e.User, e.SrcIP, e.Country)
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(errOut, "reading input: %v\n", err)
		hasErrors = true
	}

	if hasErrors {
		return 1
	}
	return 0
}

func isKnownHeader(line []byte) bool {
	return len(line) > 8 &&
		bytes.HasPrefix(line, []byte("=== ")) &&
		bytes.HasSuffix(line, []byte(" ==="))
}

func printErrors(w io.Writer, lineNum int, id string, err error) {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, subErr := range joined.Unwrap() {
			fmt.Fprintf(w, "line %d (%q): %v\n", lineNum, id, subErr)
		}
		return
	}
	fmt.Fprintf(w, "line %d (%q): %v\n", lineNum, id, err)
}

func decodeEvent(line []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(line, &e, json.RejectUnknownMembers(true)); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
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
		errs = append(errs, fmt.Errorf("event_type: unsupported %q", e.EventType))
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
		return fmt.Errorf("invalid UUID %q: must be in canonical form", s)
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
		return fmt.Errorf("%q must be in UTC (got offset %s)", s, time.Duration(offset)*time.Second)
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
	for i := range len(s) {
		if s[i] < 'A' || s[i] > 'Z' {
			return fmt.Errorf("invalid country %q: must be uppercase ASCII letters", s)
		}
	}
	return nil
}
