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
)

// Exit codes (SPEC section 11). Still to come with the commands: 3 for a missing
// key or a CAS mismatch, 4 for an uncertain write, 5 for an unavailable cluster.
const (
	exitOK      = 0
	exitFailure = 1 // definitely failed
	exitUsage   = 2
)

// exitError carries an exit code. Any other error from cobra is a usage error.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

type options struct {
	endpoints   []string
	timeout     time.Duration
	output      string
	consistency string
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
	if !slices.Contains([]string{"linearizable", "log", "stale"}, o.consistency) {
		return fmt.Errorf("--consistency is %q, want linearizable, log or stale", o.consistency)
	}
	return nil
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	cmd := newRoot()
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
		return e.code
	}
	return exitUsage
}

func newRoot() *cobra.Command {
	var o options
	root := &cobra.Command{
		Use:               "panchctl",
		Short:             "Command-line client of PanchDB",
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

	leaf := func(use, short string, args cobra.PositionalArgs) *cobra.Command {
		return &cobra.Command{Use: use, Short: short, Args: args, RunE: func(c *cobra.Command, _ []string) error {
			return &exitError{exitFailure, fmt.Errorf("%s is not implemented yet", c.CommandPath())}
		}}
	}
	fault := &cobra.Command{
		Use: "fault", Short: "Inject network faults into one node", Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error { return errors.New("fault needs a subcommand: set or clear") },
	}
	fault.AddCommand(
		leaf("set", "Set the fault between a node and one peer", cobra.NoArgs),
		leaf("clear", "Remove all faults of a node", cobra.NoArgs),
	)
	root.AddCommand(
		leaf("put KEY VALUE", "Store a value", cobra.ExactArgs(2)),
		leaf("get KEY", "Read a value", cobra.ExactArgs(1)),
		leaf("delete KEY", "Delete a key", cobra.ExactArgs(1)),
		leaf("cas KEY EXPECTED NEW", "Replace a value if it equals EXPECTED", cobra.RangeArgs(2, 3)),
		leaf("batch", "Apply several puts and deletes atomically", cobra.ArbitraryArgs),
		leaf("scan [PREFIX]", "List keys with a prefix", cobra.MaximumNArgs(1)),
		leaf("status", "Show each node's own view of its state", cobra.NoArgs),
		leaf("members", "List the configured members", cobra.NoArgs),
		leaf("leader", "Show the leader", cobra.NoArgs),
		leaf("snapshot", "Take a snapshot on one node", cobra.NoArgs),
		fault,
	)
	return root
}
