// Package event decodes and validates security events from the generator.
package event

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"
	"uuid"
)

const maxFutureSkew = time.Minute

var minValidTime = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

// EventType identifies the category of a security event.
type EventType string

// The event types the generator emits.
const (
	LoginSuccess      EventType = "login_success"
	LoginFailure      EventType = "login_failure"
	FileAccess        EventType = "file_access"
	Logout            EventType = "logout"
	PrivilegeChange   EventType = "privilege_change"
	NetworkConnection EventType = "network_connection"
)

var validEventTypes = map[EventType]bool{
	LoginSuccess:      true,
	LoginFailure:      true,
	FileAccess:        true,
	Logout:            true,
	PrivilegeChange:   true,
	NetworkConnection: true,
}

// Event represents the raw JSON wire format of an incoming security event.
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

// Validated is an event that passed all checks. Guarantees:
//   - Timestamp is always UTC.
//   - DstIP == nil means no destination.
//   - Details is never nil.
//   - EventType is one of the constants above.
type Validated struct {
	EventID   uuid.UUID
	Timestamp time.Time
	EventType EventType
	User      string
	SrcIP     netip.Addr
	DstIP     *netip.Addr
	Country   string
	Details   map[string]any
}

// Decode unmarshals a single JSON event line using strict v2 rules
// (exact case-sensitive field names, no duplicate keys, no unknown members).
func Decode(line []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(line, &e, json.RejectUnknownMembers(true)); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	return e, nil
}

// Validate parses and verifies all fields of e against now.
// On error, it returns a zero Validated value alongside the joined errors.
// Note: Details shares the caller's map rather than copying it.
func Validate(e Event, now time.Time) (Validated, error) {
	var errs []error

	id, err := parseEventID(e.EventID)
	if err != nil {
		errs = append(errs, fmt.Errorf("event_id: %w", err))
	}

	ts, err := parseTimestamp(e.Timestamp, now)
	if err != nil {
		errs = append(errs, fmt.Errorf("timestamp: %w", err))
	}

	et := EventType(e.EventType)
	if !validEventTypes[et] {
		errs = append(errs, fmt.Errorf("event_type: unsupported %q", e.EventType))
	}

	if strings.TrimSpace(e.User) == "" {
		errs = append(errs, errors.New("user: must not be empty"))
	}

	srcIP, err := parseIP(e.SrcIP)
	if err != nil {
		errs = append(errs, fmt.Errorf("src_ip: %w", err))
	}

	var dstIPPtr *netip.Addr
	if e.DstIP != nil {
		dstIP, err := parseIP(*e.DstIP)
		if err != nil {
			errs = append(errs, fmt.Errorf("dst_ip: %w", err))
		} else {
			dstIPPtr = &dstIP
		}
	}

	if err := validateCountry(e.Country); err != nil {
		errs = append(errs, fmt.Errorf("country: %w", err))
	}

	if len(errs) > 0 {
		return Validated{}, errors.Join(errs...)
	}

	details := e.Details
	if details == nil {
		details = map[string]any{}
	}

	return Validated{
		EventID:   id,
		Timestamp: ts,
		EventType: et,
		User:      e.User,
		SrcIP:     srcIP,
		DstIP:     dstIPPtr,
		Country:   e.Country,
		Details:   details,
	}, nil
}

func parseEventID(s string) (uuid.UUID, error) {
	u, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil(), fmt.Errorf("invalid UUID %q: %w", s, err)
	}
	if u.String() != s {
		return uuid.Nil(), fmt.Errorf("invalid UUID %q: must be in canonical form", s)
	}
	if u == uuid.Nil() {
		return uuid.Nil(), fmt.Errorf("invalid UUID %q: nil UUID is not allowed", s)
	}
	return u, nil
}

func parseTimestamp(s string, now time.Time) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid RFC3339 value %q: %w", s, err)
	}
	if _, offset := t.Zone(); offset != 0 {
		return time.Time{}, fmt.Errorf("%q must be in UTC (got offset %s)", s, time.Duration(offset)*time.Second)
	}
	if t.After(now.Add(maxFutureSkew)) {
		return time.Time{}, fmt.Errorf("%q is %v in the future (max %v)", s, t.Sub(now), maxFutureSkew)
	}
	if t.Before(minValidTime) {
		return time.Time{}, fmt.Errorf("%q is before minimum valid date (%s)", s, minValidTime.Format("2006-01-02"))
	}
	return t.UTC(), nil
}

func parseIP(s string) (netip.Addr, error) {
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("invalid IP %q: %w", s, err)
	}
	if addr.Zone() != "" {
		return netip.Addr{}, fmt.Errorf("invalid IP %q: unexpected zone %q", s, addr.Zone())
	}
	return addr, nil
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
