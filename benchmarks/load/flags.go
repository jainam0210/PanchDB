package load

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"time"
)

// Main is shared by the two command entry points. extra adds flags of one of them.
func Main(database string, args []string, stdout, stderr io.Writer, open Open, extra ...func(*flag.FlagSet)) int {
	f := flag.NewFlagSet(database, flag.ContinueOnError)
	f.SetOutput(stderr)
	var c Config
	f.StringVar(&c.Endpoints, "endpoints", "", "comma-separated host:port list (required)")
	f.StringVar(&c.Workload, "workload", "50/50", "read-only, write-only, 95/5 or 50/50")
	f.StringVar(&c.Consistency, "consistency", "linearizable", "linearizable, log or stale")
	f.StringVar(&c.Prefix, "prefix", "bench-", "reserved key prefix")
	f.IntVar(&c.Clients, "clients", 4, "closed-loop clients")
	f.IntVar(&c.Size, "size", 100, "value bytes")
	f.IntVar(&c.Keys, "keys", 256, "key count")
	f.IntVar(&c.Trial, "trial", 1, "trial number")
	f.Uint64Var(&c.Seed, "seed", 1, "workload seed")
	f.Uint64Var(&c.Count, "count", 0, "stop after this many calls, fail if duration expires first")
	f.DurationVar(&c.Warmup, "warmup", 2*time.Second, "discarded warmup")
	f.DurationVar(&c.Duration, "duration", 10*time.Second, "measured admission window")
	f.DurationVar(&c.Timeout, "timeout", 5*time.Second, "per logical call")
	f.StringVar(&c.Output, "out", "", "new raw JSON file, default benchmarks/results/")
	f.StringVar(&c.Trace, "trace", "", "optional new JSONL event file")
	for _, add := range extra {
		add(f)
	}
	if err := f.Parse(args); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil || f.NArg() != 0 {
		return 2
	}
	if err := Run(database, c, append([]string{f.Name()}, args...), open, stdout); err != nil {
		fmt.Fprintln(stderr, f.Name()+":", err)
		return 1
	}
	return 0
}
