package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		args string
		code int
		want string
	}{
		{"--help", exitOK, ""},
		{"nope", exitUsage, "nope"},
		{"get", exitUsage, "accepts 1 arg"},
		{"put k", exitUsage, "accepts 2 arg"},
		{"fault", exitUsage, "subcommand"},
		{"get k --output xml", exitUsage, "--output"},
		{"get k --consistency eventual", exitUsage, "--consistency"},
		{"get k --timeout 0s", exitUsage, "--timeout"},
		{"get k --timeout x", exitUsage, "timeout"},
		{"get k --endpoints localhost", exitUsage, "host:port"},
		{"get k --endpoints=", exitUsage, "--endpoints"},
		// Nothing may succeed before it is implemented.
		{"put k v", exitFailure, "not implemented yet"},
		{"get k --output json --consistency stale", exitFailure, "not implemented yet"},
		{"delete k", exitFailure, "not implemented yet"},
		{"cas k a b", exitFailure, "not implemented yet"},
		{"batch", exitFailure, "not implemented yet"},
		{"scan", exitFailure, "not implemented yet"},
		{"status", exitFailure, "not implemented yet"},
		{"members", exitFailure, "not implemented yet"},
		{"leader", exitFailure, "not implemented yet"},
		{"snapshot", exitFailure, "not implemented yet"},
		{"fault set", exitFailure, "not implemented yet"},
		{"fault clear", exitFailure, "not implemented yet"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(strings.Fields(tc.args), &out, &errOut); code != tc.code || !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q; want %d and %q", code, errOut.String(), tc.code, tc.want)
			}
		})
	}
}
