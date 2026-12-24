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
	for _, tc := range []struct{ name, seed string }{
		{"TestReplay", "19"}, {"TestSeeds", "19"},
		{"TestFaults", "17"}, {"TestFaults", "19"}, // one of each profile
	} {
		name, seed := tc.name, tc.seed
		t.Run(name+"/"+seed, func(t *testing.T) {
			run := func() string {
				cmd := exec.Command(exe, "-test.run=^"+name+"$", "-test.v")
				cmd.Env = append(cmd.Environ(), "SEED="+seed, "SIM_SEEDS=", "GORACE=atexit_sleep_ms=0")
				output, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("seed=%s child %s: %v\n%s", seed, name, err, output)
				}
				for line := range strings.SplitSeq(string(output), "\n") {
					if _, hash, ok := strings.Cut(line, "seed="+seed+" hash="); ok {
						digest, err := hex.DecodeString(hash)
						if err != nil || len(digest) != 32 {
							t.Fatalf("seed=%s invalid trace hash %q", seed, hash)
						}
						return hash
					}
				}
				t.Fatalf("seed=%s missing child hash\n%s", seed, output)
				return ""
			}
			a, b := run(), run()
			if a != b {
				t.Fatalf("seed=%s child hashes differ %s %s", seed, a, b)
			}
			t.Logf("seed=%s child hashes %s %s", seed, a, b)
		})
	}
}
