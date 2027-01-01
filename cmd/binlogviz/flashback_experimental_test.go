package binlogviz

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFlashbackNoExperimentalWarnOnUsageOrJSONError(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	for _, args := range [][]string{
		{"flashback"},
		{"flashback", "--bogus-flag"},
		{"flashback", "verify"},
		{"flashback", "verify", "--bogus-flag"},
		{"flashback", "verify", "a.sql", "b.sql"},
		{"redo"},
		{"redo", "--bogus-flag"},
	} {
		code, _, stderr := runRoot(t, args...)
		if code == 0 {
			t.Fatalf("%v unexpectedly succeeded", args)
		}
		if strings.Contains(strings.ToLower(stderr), "experimental") {
			t.Fatalf("%v emitted experimental warning\nstderr:\n%s", args, stderr)
		}
	}

	// Under --error-format json, stderr must be purely one JSON error object
	// with no leading experimental warning text.
	for _, args := range [][]string{
		{"--error-format", "json", "flashback"},
		{"--error-format", "json", "flashback", "verify"},
		{"--error-format", "json", "redo"},
	} {
		code, stdout, stderr := runRoot(t, args...)
		if code != 3 || stdout != "" {
			t.Fatalf("%v exit %d stdout %q\nstderr:\n%s", args, code, stdout, stderr)
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(stderr)), &doc); err != nil {
			t.Fatalf("%v stderr is not pure JSON: %v\nstderr:\n%s", args, err, stderr)
		}
		if _, ok := doc["error"]; !ok {
			t.Fatalf("%v stderr JSON missing error object:\n%s", args, stderr)
		}
	}
}
