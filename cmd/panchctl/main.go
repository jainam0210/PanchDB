// Command panchctl is the command-line client of PanchDB.
package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"time"

	"github.com/spf13/cobra"

	"github.com/jainam0210/PanchDB/pkg/client"
)

// Exit codes (SPEC section 11).
const (
	exitOK          = 0
	exitFailure     = 1 // definitely failed
	exitUsage       = 2
	exitNoMatch     = 3 // key not found, or CAS mismatch
	exitUncertain   = 4 // a write that may have been applied
	exitUnavailable = 5
)

// exitError carries an exit code. Any other error from cobra is a usage error.
type exitError struct {
	code int
	err  error
	// short replaces the text of err if that is made for logs. --verbose shows
	// both.
	short string
}

func (e *exitError) Error() string {
	if e.short != "" {
		return e.short
	}
	return e.err.Error()
}
func (e *exitError) Unwrap() error { return e.err }

// clientError chooses the exit code for an error of the client library.
func clientError(err error) error {
	if err == nil {
		return nil
	}
	code := exitFailure
	switch {
	case errors.Is(err, client.ErrUncertain):
		code = exitUncertain
	case errors.Is(err, client.ErrUnavailable):
		code = exitUnavailable
	}
	return &exitError{code, err, explainClient(err)}
}

type options struct {
	endpoints   []string
	timeout     time.Duration
	output      string
	consistency string
	verbose     bool
	maxOps      int // of a batch; 0 is the default of the library
}

var consistencies = map[string]client.Consistency{
	"linearizable": client.Linearizable, "log": client.Log, "stale": client.Stale,
}

func (o *options) validate() error {
	if len(o.endpoints) == 0 {
		return errors.New("--endpoints needs at least one address")
	}
	for _, e := range o.endpoints {
		if _, _, err := net.SplitHostPort(e); err != nil {
			return fmt.Errorf("--endpoints: %q is not host:port", e)
		}
	}
	if o.timeout <= 0 {
		return errors.New("--timeout must be positive")
	}
	if !slices.Contains([]string{"text", "json"}, o.output) {
		return fmt.Errorf("--output is %q, want text or json", o.output)
	}
	if _, ok := consistencies[o.consistency]; !ok {
		return fmt.Errorf("--consistency is %q, want linearizable, log or stale", o.consistency)
	}
	return nil
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	var o options
	cmd := newRoot(&o)
	cmd.SetArgs(args)
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	err := cmd.Execute()
	if err == nil {
		return exitOK
	}
	fmt.Fprintln(stderr, "panchctl:", err)
	var e *exitError
	if errors.As(err, &e) {
		if o.verbose && e.short != "" {
			fmt.Fprintln(stderr, "details:", e.err)
		}
		return e.code
	}
	return exitUsage
}

func newRoot(o *options) *cobra.Command {
	root := &cobra.Command{
		Use:   "panchctl",
		Short: "Command-line client of PanchDB",
		Long: `Command-line client of PanchDB.

Exit codes: 0 success, 1 definite failure, 2 wrong usage, 3 key not found or
CAS mismatch, 4 uncertain write, 5 cluster or node unavailable.`,
		SilenceErrors:     true,
		SilenceUsage:      true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
		PersistentPreRunE: func(*cobra.Command, []string) error { return o.validate() },
	}
	f := root.PersistentFlags()
	f.StringSliceVar(&o.endpoints, "endpoints", []string{"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003"}, "client addresses of the nodes")
	f.DurationVar(&o.timeout, "timeout", 5*time.Second, "deadline for the whole command, with retries")
	f.StringVar(&o.output, "output", "text", "text or json")
	f.StringVar(&o.consistency, "consistency", "linearizable", "for reads: linearizable, log or stale")
	f.BoolVar(&o.verbose, "verbose", false, "show the full text of errors, with the details of gRPC")
	root.AddCommand(dataCommands(o)...)
	root.AddCommand(clusterCommands(o)...)
	root.AddCommand(faultCommand(o))
	return root
}
