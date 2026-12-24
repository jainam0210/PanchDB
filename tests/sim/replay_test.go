package sim

import (
	"encoding/hex"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// Each child gets a fresh runtime, heap, and randomized map iteration.
// Compare just the event digest, excluding test framework timing.
func TestProcessReplay(t *testing.T) {
	exe, err := os.Executable()
	require(t, err)
	for _, name := range []string{"TestReplay", "TestSeeds"} {
		t.Run(name, func(t *testing.T) {
			run := func() string {
				cmd := exec.Command(exe, "-test.run=^"+name+"$", "-test.v")
				cmd.Env = append(cmd.Environ(), "SEED=19", "GORACE=atexit_sleep_ms=0")
				output, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("seed=19 child %s: %v\n%s", name, err, output)
				}
				for line := range strings.SplitSeq(string(output), "\n") {
					if name == "TestSeeds" && strings.Contains(line, "seed=19 needs merged") {
						t.Skip("seed=19 real subprocess replay requires merged OpenStorage, driver, Raft and KV")
					}
					if _, hash, ok := strings.Cut(line, "seed=19 hash="); ok {
						digest, err := hex.DecodeString(hash)
						if err != nil || len(digest) != 32 {
							t.Fatalf("invalid seed=19 trace hash %q", hash)
						}
						return hash
					}
				}
				t.Fatalf("seed=19 missing child hash\n%s", output)
				return ""
			}
			a, b := run(), run()
			if a != b {
				t.Fatalf("seed=19 child hashes differ %s %s", a, b)
			}
			t.Logf("seed=19 child hashes %s %s", a, b)
		})
	}
}
