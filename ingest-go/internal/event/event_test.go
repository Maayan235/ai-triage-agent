package event

import (
	"errors"
	"net/netip"
	"testing"
	"time"
	"uuid"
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

func TestParseIP(t *testing.T) {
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
			addr, err := parseIP(tt.in)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseIP(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if err == nil && !addr.IsValid() {
				t.Errorf("parseIP(%q) returned invalid netip.Addr", tt.in)
			}
		})
	}
}

func TestParseEventID(t *testing.T) {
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
			id, err := parseEventID(tt.in)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseEventID(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if err == nil && id.String() != tt.in {
				t.Errorf("parseEventID(%q) = %v, want %q", tt.in, id, tt.in)
			}
		})
	}
}

func TestParseTimestamp(t *testing.T) {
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
			ts, err := parseTimestamp(tt.in, now)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseTimestamp(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if err == nil && ts.Location() != time.UTC {
				t.Errorf("parseTimestamp(%q) location = %v, want UTC", tt.in, ts.Location())
			}
		})
	}
}

func TestDecode(t *testing.T) {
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
			_, err := Decode([]byte(tt.in))
			if (err != nil) != tt.wantErr {
				t.Errorf("Decode() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	now := time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC)

	t.Run("empty event collects all 6 errors", func(t *testing.T) {
		_, err := Validate(Event{}, now)
		if err == nil {
			t.Fatal("expected error for empty Event{}, got nil")
		}
		var multi interface{ Unwrap() []error }
		if !errors.As(err, &multi) {
			t.Fatalf("expected joined error with Unwrap() []error, got %T", err)
		}
		if count := len(multi.Unwrap()); count != 6 {
			t.Errorf("expected 6 validation errors, got %d: %v", count, err)
		}
	})

	t.Run("single bad field among valid fields returns zero Validated", func(t *testing.T) {
		validDst := "8.8.8.8"
		partial := Event{
			EventID:   "550e8400-e29b-41d4-a716-446655440000",
			Timestamp: "2026-12-02T15:55:00Z",
			EventType: "login_success",
			User:      "alice",
			SrcIP:     "10.0.0.1",
			DstIP:     &validDst,
			Country:   "il",
			Details:   map[string]any{"k": "v"},
		}
		got, err := Validate(partial, now)
		if err == nil {
			t.Fatal("expected error for lowercase country, got nil")
		}
		if got.EventID != uuid.Nil() || !got.Timestamp.IsZero() || got.EventType != "" ||
			got.User != "" || got.SrcIP.IsValid() || got.DstIP != nil ||
			got.Country != "" || got.Details != nil {
			t.Errorf("expected zero Validated{} on error, got %+v", got)
		}
	})

	t.Run("valid event parses values and normalizes UTC and nil Details", func(t *testing.T) {
		raw := Event{
			EventID:   "550e8400-e29b-41d4-a716-446655440000",
			Timestamp: "2026-12-02T15:55:00.123+00:00",
			EventType: "login_success",
			User:      "alice",
			SrcIP:     "10.0.0.1",
			DstIP:     nil,
			Country:   "IL",
			Details:   nil,
		}

		got, err := Validate(raw, now)
		if err != nil {
			t.Fatalf("unexpected validation error: %v", err)
		}

		wantID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
		if got.EventID != wantID {
			t.Errorf("EventID = %v, want %v", got.EventID, wantID)
		}

		wantTS := time.Date(2026, 12, 2, 15, 55, 0, 123000000, time.UTC)
		if !got.Timestamp.Equal(wantTS) {
			t.Errorf("Timestamp = %v, want %v", got.Timestamp, wantTS)
		}
		if got.Timestamp.Location() != time.UTC {
			t.Errorf("Timestamp location = %v, want UTC", got.Timestamp.Location())
		}

		if got.EventType != LoginSuccess {
			t.Errorf("EventType = %q, want %q", got.EventType, LoginSuccess)
		}
		if got.User != "alice" {
			t.Errorf("User = %q, want %q", got.User, "alice")
		}
		if got.SrcIP != netip.MustParseAddr("10.0.0.1") {
			t.Errorf("SrcIP = %v, want 10.0.0.1", got.SrcIP)
		}
		if got.DstIP != nil {
			t.Errorf("DstIP = %v, want nil", got.DstIP)
		}
		if got.Country != "IL" {
			t.Errorf("Country = %q, want IL", got.Country)
		}
		if got.Details == nil {
			t.Error("Details = nil, want non-nil empty map")
		}
		if len(got.Details) != 0 {
			t.Errorf("len(Details) = %d, want 0", len(got.Details))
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

		validDst := "8.8.8.8"
		base.DstIP = &validDst
		got, err := Validate(base, now)
		if err != nil {
			t.Fatalf("expected valid DstIP to pass, got %v", err)
		}
		if got.DstIP == nil || *got.DstIP != netip.MustParseAddr("8.8.8.8") {
			t.Errorf("DstIP = %v, want pointer to 8.8.8.8", got.DstIP)
		}

		badDst := "not-an-ip"
		base.DstIP = &badDst
		if _, err := Validate(base, now); err == nil {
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
		if _, err := Validate(e, now); err == nil {
			t.Error("expected whitespace-only user to fail, got nil")
		}
	})
}
