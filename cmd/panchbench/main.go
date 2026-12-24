// Command panchbench is the closed-loop load generator of PanchDB.
package main

import (
	"io"
	"os"

	"github.com/jainam0210/PanchDB/benchmarks/load"
	"github.com/jainam0210/PanchDB/benchmarks/panch"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
func run(args []string, stdout, stderr io.Writer) int {
	return load.Main("panchbench", args, stdout, stderr, panch.Open)
}
