// Command check-event reads one event JSON line from stdin, decodes it and validates it.
//
// Usage:
//
//	cd generator && .venv/bin/python -m eventgen --seed 42 | grep -m1 '^{' \
//	  | (cd ../ingest-go && go run ./cmd/check-event)
//
// Exercise skeleton: the signatures are fixed, the bodies are yours.
package main

// TODO: imports. All of this is in the standard library (no go get needed).

// Event mirrors one line of the generator's output (see docs/event-schema.md).
//
// TODO: add the fields with `json:"..."` struct tags. Decide for each one:
//   - Keep timestamp and IPs as string and parse them yourself in the validators,
//     or decode straight into a richer type? (Strings keep this exercise simpler.)
//   - dst_ip can be null in the JSON: which Go type can tell "null" apart from ""?
//   - details is an arbitrary JSON object: which Go type holds that?
type Event struct {
}

func main() {
	// TODO:
	//  1. Read one line from stdin.
	//  2. decodeEvent, then validateEvent.
	//  3. On success print a short OK line to stdout and exit 0.
	//     On failure print the error(s) to stderr and exit non-zero.
}

// decodeEvent turns one JSON line into an Event.
// TODO: the Python model rejects unknown fields (extra="forbid"). Should this too?
// Look at what json.Decoder offers that json.Unmarshal doesn't.
func decodeEvent(line []byte) (Event, error) {
	panic("TODO")
}

// validateEvent runs every field check and reports ALL problems, not just the first.
// TODO: look up errors.Join.
func validateEvent(e Event) error {
	panic("TODO")
}

// validateEventID: must be a valid UUID.
func validateEventID(s string) error {
	panic("TODO")
}

// validateTimestamp: must parse as RFC 3339 AND be in UTC.
// TODO: think about "...T09:00:00Z" vs "...T09:00:00+00:00" vs "...T11:00:00+02:00".
// Which should pass? What does the parsed time.Time remember about the offset?
func validateTimestamp(s string) error {
	panic("TODO")
}

// validateIP: must be a valid IPv4 or IPv6 address (used for src_ip, and dst_ip when set).
func validateIP(s string) error {
	panic("TODO")
}

// validateCountry: exactly two capital letters A–Z, like "IL" or "US".
func validateCountry(s string) error {
	panic("TODO")
}
