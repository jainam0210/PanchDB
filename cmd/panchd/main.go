// Command panchd runs one PanchDB node.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"

	"github.com/jainam0210/PanchDB/internal/config"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

// failure separates an error of the program from an error in its usage.
type failure struct{ error }

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	var path string
	var initNew, initIfEmpty bool
	cmd := &cobra.Command{
		Use:           "panchd --config FILE",
		Short:         "Run one PanchDB node",
		Args:          cobra.NoArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(*cobra.Command, []string) error {
			if _, err := config.Load(path); err != nil {
				return failure{err}
			}
			return failure{errors.New("the configuration is valid, but running a node is not implemented yet")}
		},
	}
	f := cmd.Flags()
	f.StringVar(&path, "config", "", "configuration file (required)")
	f.BoolVar(&initNew, "init", false, "create a node in an empty data directory; only for a node that has never run")
	f.BoolVar(&initIfEmpty, "init-if-empty", false, "like --init if the directory is empty; unsafe if a used volume can be lost")
	cmd.MarkFlagsMutuallyExclusive("init", "init-if-empty")
	if err := cmd.MarkFlagRequired("config"); err != nil {
		panic(err) // the flag is defined just above
	}
	cmd.SetArgs(args)
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)

	err := cmd.Execute()
	if err == nil {
		return exitOK
	}
	fmt.Fprintln(stderr, "panchd:", err)
	if errors.As(err, new(failure)) {
		return exitFailure
	}
	return exitUsage
}
