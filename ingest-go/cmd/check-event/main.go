// Command check-event reads JSON event lines from stdin, validates them against
// the event schema, and writes valid summaries to stdout or errors to stderr.
package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/event"
)

const maxLineBytes = 1024 * 1024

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

		e, err := event.Decode(line)
		if err != nil {
			fmt.Fprintf(errOut, "line %d: %v\n", lineNum, err)
			hasErrors = true
			continue
		}

		v, err := event.Validate(e, now())
		if err != nil {
			printErrors(errOut, lineNum, e.EventID, err)
			hasErrors = true
			continue
		}

		fmt.Fprintf(out, "OK: %s [%s] user=%s src=%s country=%s\n",
			v.EventID, v.EventType, v.User, v.SrcIP, v.Country)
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
