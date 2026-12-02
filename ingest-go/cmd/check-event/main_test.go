package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"
)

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
