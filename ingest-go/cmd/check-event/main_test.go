package main

import (
	"testing"
	"time"
)

func TestValidateCountry(t *testing.T) {
	tests := []struct {
		in      string
		wantErr bool
	}{
		{"IL", false},
		{"il", true},
		{"", true},
		{"ISR", true},
		{"I1", true},
		{"É", true},
	}
	for _, tt := range tests {
		err := validateCountry(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("validateCountry(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
		}
	}
}

func TestValidateIP(t *testing.T) {
	tests := []struct {
		in      string
		wantErr bool
	}{
		{"192.168.1.1", false},
		{"2001:db8::1", false},
		{"::ffff:10.0.0.1", false},
		{"fe80::1%eth0", true},
		{"", true},
		{"010.0.0.1", true},
		{"not-an-ip", true},
	}
	for _, tt := range tests {
		err := validateIP(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("validateIP(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
		}
	}
}

func TestValidateEventID(t *testing.T) {
	tests := []struct {
		in      string
		wantErr bool
	}{
		{"550e8400-e29b-41d4-a716-446655440000", false},
		{"550E8400-E29B-41D4-A716-446655440000", true},
		{"{550e8400-e29b-41d4-a716-446655440000}", true},
		{"urn:uuid:550e8400-e29b-41d4-a716-446655440000", true},
		{"00000000-0000-0000-0000-000000000000", true},
		{"", true},
	}
	for _, tt := range tests {
		err := validateEventID(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("validateEventID(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
		}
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
		{"valid +00:00", "2026-12-02T15:55:00+00:00", false},
		{"valid -00:00", "2026-12-02T15:55:00-00:00", false},
		{"valid exact 1m future skew", "2026-12-02T16:01:00Z", false},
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
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{"mfa":true}}`,
			wantErr: false,
		},
		{
			name:    "unknown field rejected",
			in:      `{"event_id":"550e8400-e29b-41d4-a716-446655440000","timestamp":"2026-12-02T15:55:00Z","event_type":"login_success","user":"alice","src_ip":"10.0.0.1","dst_ip":null,"country":"IL","details":{},"severity":"high"}`,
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
