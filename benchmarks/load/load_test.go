package load

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWatch(t *testing.T) {
	if err := watch(nil, time.Hour)(); err != nil {
		t.Fatal(err)
	}
	bad := errors.New("bad")
	for name, x := range map[string]struct {
		every  time.Duration
		failAt int
		calls  int
	}{
		"before the run": {time.Hour, 1, 1}, "after the run": {time.Hour, 2, 2}, "during the run": {time.Millisecond, 3, 3},
	} {
		calls, failed := 0, make(chan struct{})
		stop := watch(func(context.Context) error {
			calls++
			if calls == x.failAt {
				close(failed)
				return bad
			}
			return nil
		}, x.every)
		if x.failAt != 2 {
			<-failed
		}
		if err := stop(); !errors.Is(err, bad) || calls != x.calls {
			t.Errorf("%s: %v after %d calls", name, err, calls)
		}
	}
}

// A run whose check fails must leave no result. The others say when they begin to
// measure, after the warm-up in the same process.
func TestRunIsChecked(t *testing.T) {
	for _, valid := range []bool{true, false} {
		calls := 0
		var out strings.Builder
		file := filepath.Join(t.TempDir(), "x.json")
		err := Run("test", Config{
			Endpoints: "a", Workload: "write-only", Consistency: "linearizable", Prefix: "k", Clients: 1, Keys: 1, Size: 8, Trial: 1, Seed: 1,
			Warmup: 10 * time.Millisecond, Duration: 10 * time.Millisecond, Timeout: time.Second, Output: file,
		}, nil, func([]string, string) (Database, error) {
			worker := func(context.Context, []byte, []byte) Outcome {
				if calls++; strings.Contains(out.String(), WarmupDone) != (calls > 1) {
					calls = 1 << 20
				}
				time.Sleep(20 * time.Millisecond) // one call fills each interval
				return Success
			}
			check := func(context.Context) error {
				if !valid {
					return errors.New("another leader")
				}
				return nil
			}
			return Database{NewWorker: func() Worker { return worker }, Close: func() {}, Filesystems: map[string]string{"a": "ext4"}, Check: check}, nil
		}, &out)
		if calls != 2 {
			t.Errorf("%d calls, want one before and one after the line %q", calls, WarmupDone)
		}
		b, readErr := os.ReadFile(file)
		if (err == nil) != valid || (readErr == nil) != valid {
			t.Fatalf("valid=%v: %v, and the result file: %v", valid, err, readErr)
		}
		if valid {
			var r Result
			if err := json.Unmarshal(b, &r); err != nil || r.Successful != 1 || r.Limitation != Limitation {
				t.Errorf("%v: %+v", err, r)
			}
		}
	}
}
