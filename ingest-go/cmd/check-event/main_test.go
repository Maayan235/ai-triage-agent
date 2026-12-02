package main

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func TestValidateCountry(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		wantErr bool
	}{
		{"valid IL", "IL", false},
		{"lowercase", "il", true},
		{"empty", "", true},
		{"three letters", "ISR", true},
		{"digit", "I1", true},
		{"non-ASCII two-byte char", "É", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCountry(tt.in)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateCountry(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
		})
	}
}

func TestValidateIP(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		wantErr bool
	}{
		{"valid IPv4", "192.168.1.1", false},
		{"valid IPv6", "2001:db8::1", false},
		{"IPv4-mapped IPv6", "::ffff:10.0.0.1", false},
		{"IPv6 with zone", "fe80::1%eth0", true},
		{"empty", "", true},
		{"leading zero octet", "010.0.0.1", true},
		{"IP with port", "10.0.0.1:80", true},
		{"CIDR block", "10.0.0.0/8", true},
		{"surrounding spaces", " 10.0.0.1 ", true},
		{"not an IP", "not-an-ip", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateIP(tt.in)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateIP(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
		})
	}
}

func TestValidateEventID(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		wantErr bool
	}{
		{"valid canonical UUID", "550e8400-e29b-41d4-a716-446655440000", false},
		{"uppercase UUID", "550E8400-E29B-41D4-A716-446655440000", true},
		{"braced UUID", "{550e8400-e29b-41d4-a716-446655440000}", true},
		{"urn prefix UUID", "urn:uuid:550e8400-e29b-41d4-a716-446655440000", true},
		{"no hyphens", "550e8400e29b41d4a716446655440000", true},
		{"nil UUID", "00000000-0000-0000-0000-000000000000", true},
		{"empty", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateEventID(tt.in)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateEventID(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
		})
	}
}

func TestValidateTimestamp(t *testing.T) {
	now := time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		in      string
		wantErr bool
	}{
		{"valid Z", "2026-12-02T15:55:00Z", false},
		{"valid milliseconds from generator", "2026-12-02T15:55:00.123Z", false},
		{"valid +00:00", "2026-12-02T15:55:00+00:00", false},
		{"RFC3339 -00:00 offset 0", "2026-12-02T15:55:00-00:00", false},
		{"exact minValidTime boundary", "2020-01-01T00:00:00Z", false},
		{"exact 1m future skew", "2026-12-02T16:01:00Z", false},
		{"1ns past future skew", "2026-12-02T16:01:00.000000001Z", true},
		{"non-UTC offset +02:00", "2026-12-02T17:55:00+02:00", true},
		{"too far in future (2m)", "2026-12-02T16:02:00Z", true},
		{"unix epoch 1970", "1970-01-01T00:00:00Z", true},
		{"zero time 0001", "0001-01-01T00:00:00Z", true},
		{"invalid format", "2026-12-02 15:55:00", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateTimestamp(tt.in, now)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateTimestamp(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
		})
	}
}

func TestDecodeEvent(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		wantErr bool
	}{
		{
			name:    "valid JSON with null dst_ip",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00.123Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{"mfa":true}}`,
			wantErr: false,
		},
		{
			name:    "valid JSON with null details",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00.123Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":null}`,
			wantErr: false,
		},
		{
			name:    "mixed-case field name rejected",
			in:      `{"EVENT_ID":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{}}`,
			wantErr: true,
		},
		{
			name:    "duplicate key rejected",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"ZZ","country":"IL","details":{}}`,
			wantErr: true,
		},
		{
			name:    "wrong field type rejected",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":5,"src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{}}`,
			wantErr: true,
		},
		{
			name:    "generator label line rejected",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","scenario":"brute_force","expected_severity":"high"}`,
			wantErr: true,
		},
		{
			name:    "trailing garbage rejected",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{}} garbage`,
			wantErr: true,
		},
		{
			name:    "second JSON object on same line rejected",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{}}{"extra":1}`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeEvent([]byte(tt.in))
			if (err != nil) != tt.wantErr {
				t.Errorf("decodeEvent() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateEvent(t *testing.T) {
	now := time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC)

	t.Run("empty event collects all 6 errors", func(t *testing.T) {
		err := validateEvent(Event{}, now)
		if err == nil {
			t.Fatal("expected error for empty Event{}, got nil")
		}
		var multi interface{ Unwrap() []error }
		if !errors.As(err, &multi) {
			t.Fatalf("expected joined error with Unwrap() []error, got %T", err)
		}
		if got := len(multi.Unwrap()); got != 6 {
			t.Errorf("expected 6 validation errors, got %d: %v", got, err)
		}
	})

	t.Run("optional DstIP valid vs invalid", func(t *testing.T) {
		base := Event{
			EventID:   "550e8400-e29b-41d4-a716-446655440000",
			Timestamp: "2026-12-02T15:55:00.123Z",
			EventType: "network_connection",
			User:      "alice",
			SrcIP:     "10.0.0.1",
			Country:   "IL",
		}
		if err := validateEvent(base, now); err != nil {
			t.Errorf("expected nil DstIP to pass, got %v", err)
		}

		validDst := "8.8.8.8"
		base.DstIP = &validDst
		if err := validateEvent(base, now); err != nil {
			t.Errorf("expected valid DstIP to pass, got %v", err)
		}

		badDst := "not-an-ip"
		base.DstIP = &badDst
		if err := validateEvent(base, now); err == nil {
			t.Error("expected invalid DstIP to fail, got nil")
		}
	})

	t.Run("whitespace-only user rejected", func(t *testing.T) {
		e := Event{
			EventID:   "550e8400-e29b-41d4-a716-446655440000",
			Timestamp: "2026-12-02T15:55:00Z",
			EventType: "login_success",
			User:      "   ",
			SrcIP:     "10.0.0.1",
			Country:   "IL",
		}
		if err := validateEvent(e, now); err == nil {
			t.Error("expected whitespace-only user to fail, got nil")
		}
	})
}

func TestRun(t *testing.T) {
	fixedNow := func() time.Time {
		return time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	}
	validEvent := `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T11:55:00.123Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{}}`

	tests := []struct {
		name            string
		input           string
		wantCode        int
		wantOutEmpty    bool
		wantOutContains []string
		wantErrContains []string
	}{
		{
			name:            "empty input exits 0",
			input:           "",
			wantCode:        0,
			wantOutEmpty:    true,
			wantOutContains: nil,
			wantErrContains: nil,
		},
		{
			name:            "real generator headers skipped and valid event passes",
			input:           "=== Events (what the agent sees) ===\n" + validEvent + "\n=== Labels (ground truth, never sent to the agent) ===\n",
			wantCode:        0,
			wantOutEmpty:    false,
			wantOutContains: []string{"OK: 550e8400-e29b-41d4-a716-446655440000"},
			wantErrContains: nil,
		},
		{
			name:            "unknown === header rejected",
			input:           "===garbage\n",
			wantCode:        1,
			wantOutEmpty:    true,
			wantErrContains: []string{"line 1:", "===garbage"},
		},
		{
			name:            "non-object JSON array and string rejected with empty stdout",
			input:           "[1,2]\n\"str\"\n",
			wantCode:        1,
			wantOutEmpty:    true,
			wantErrContains: []string{"line 1:", "line 2:"},
		},
		{
			name:            "line 3 garbage after header and valid line keeps accurate line numbers",
			input:           "=== Events (what the agent sees) ===\n" + validEvent + "\ngarbage\n",
			wantCode:        1,
			wantOutEmpty:    false,
			wantOutContains: []string{"OK:"},
			wantErrContains: []string{"line 3:", "garbage"},
		},
		{
			name:            "last line without trailing newline and CRLF endings",
			input:           "=== Events (what the agent sees) ===\r\n" + validEvent,
			wantCode:        0,
			wantOutEmpty:    false,
			wantOutContains: []string{"OK:"},
		},
		{
			name:         "multi-error output prefixes every line with quoted id",
			input:        "{}\n",
			wantCode:     1,
			wantOutEmpty: true,
			wantErrContains: []string{
				`line 1 (""): event_id:`,
				`line 1 (""): timestamp:`,
				`line 1 (""): event_type:`,
				`line 1 (""): user:`,
				`line 1 (""): src_ip:`,
				`line 1 (""): country:`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := run(strings.NewReader(tt.input), &out, &errOut, fixedNow)

			if code != tt.wantCode {
				t.Errorf("code = %d, want %d (stderr: %s)", code, tt.wantCode, errOut.String())
			}
			if tt.wantOutEmpty && out.Len() != 0 {
				t.Errorf("expected empty stdout, got %q", out.String())
			}
			for _, s := range tt.wantOutContains {
				if !strings.Contains(out.String(), s) {
					t.Errorf("stdout %q missing %q", out.String(), s)
				}
			}
			for _, s := range tt.wantErrContains {
				if !strings.Contains(errOut.String(), s) {
					t.Errorf("stderr %q missing %q", errOut.String(), s)
				}
			}
		})
	}
}

func countLines(s string, match func(string) bool) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	count := 0
	for _, line := range strings.Split(s, "\n") {
		if match(line) {
			count++
		}
	}
	return count
}

func TestGeneratorFixture(t *testing.T) {
	// fixture: generator --seed 42, 31 events + 31 labels
	data, err := os.ReadFile("testdata/events.jsonl")
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	t.Run("fixed clock: 31 OK, 31 label errors", func(t *testing.T) {
		fixedNow := func() time.Time {
			return time.Date(2026, 12, 2, 20, 0, 0, 0, time.UTC)
		}

		var out, errOut bytes.Buffer
		code := run(bytes.NewReader(data), &out, &errOut, fixedNow)

		if code != 1 {
			t.Errorf("expected exit code 1 (due to labels section), got %d", code)
		}
		if strings.Contains(errOut.String(), "expected JSON object") {
			t.Errorf("generator headers should be skipped, got stderr:\n%s", errOut.String())
		}

		okLines := countLines(out.String(), func(line string) bool {
			return strings.HasPrefix(line, "OK:")
		})
		if okLines != 31 {
			t.Errorf("expected 31 OK lines, got %d", okLines)
		}

		totalErrLines := countLines(errOut.String(), func(string) bool { return true })
		if totalErrLines != 31 {
			t.Errorf("expected 31 total stderr lines, got %d:\n%s", totalErrLines, errOut.String())
		}

		scenarioErrs := countLines(errOut.String(), func(line string) bool {
			return strings.Contains(line, `unknown object member name "scenario"`)
		})
		if scenarioErrs != 31 {
			t.Errorf("expected 31 unknown-scenario errors, got %d", scenarioErrs)
		}
	})

	t.Run("mid-batch clock: 25 OK, 6 future", func(t *testing.T) {
		midNow := func() time.Time {
			return time.Date(2026, 12, 2, 19, 20, 0, 0, time.UTC)
		}

		var out, errOut bytes.Buffer
		code := run(bytes.NewReader(data), &out, &errOut, midNow)

		if code != 1 {
			t.Errorf("expected exit code 1, got %d", code)
		}

		midOK := countLines(out.String(), func(line string) bool {
			return strings.HasPrefix(line, "OK:")
		})
		if midOK != 25 {
			t.Errorf("expected 25 OK lines at 19:20:00Z, got %d", midOK)
		}

		futureErrs := countLines(errOut.String(), func(line string) bool {
			return strings.Contains(line, "in the future")
		})
		if futureErrs != 6 {
			t.Errorf("expected 6 future-timestamp errors at 19:20:00Z, got %d", futureErrs)
		}
	})
}
