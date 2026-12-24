// Command panchbench is the closed-loop load generator of PanchDB.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

var errNotImplemented = errors.New("the load generator is not implemented yet")

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	cmd := &cobra.Command{
		Use:           "panchbench",
		Short:         "Generate load and record latency histograms",
		Args:          cobra.NoArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE:          func(*cobra.Command, []string) error { return errNotImplemented },
	}
	cmd.SetArgs(args)
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	err := cmd.Execute()
	if err == nil {
		return exitOK
	}
	fmt.Fprintln(stderr, "panchbench:", err)
	if errors.Is(err, errNotImplemented) {
		return exitFailure
	}
	return exitUsage
}
