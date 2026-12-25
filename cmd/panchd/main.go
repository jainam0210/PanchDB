// Command panchd runs one PanchDB node.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/jainam0210/PanchDB/internal/config"
	"github.com/jainam0210/PanchDB/internal/metrics"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/server"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

// failure separates an error of the program from an error in its usage.
type failure struct{ error }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one ends the process at once.
	context.AfterFunc(ctx, stop)
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, nil))
}

// run is main without the process. A test can give a filesystem that fails. Nil is
// the one of the host.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, fs vfs.FS) int {
	var path, level string
	var initNew, initIfEmpty bool
	cmd := &cobra.Command{
		Use:           "panchd --config FILE",
		Short:         "Run one PanchDB node",
		Args:          cobra.NoArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(*cobra.Command, []string) error {
			var l slog.Level
			if err := l.UnmarshalText([]byte(level)); err != nil {
				return fmt.Errorf("--log-level: %w", err)
			}
			mode := node.InitNever
			if initNew {
				mode = node.InitNew
			} else if initIfEmpty {
				mode = node.InitIfEmpty
			}
			if err := serve(ctx, path, mode, slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: l})), fs); err != nil {
				return failure{err}
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&path, "config", "", "configuration file (required)")
	f.BoolVar(&initNew, "init", false, "create a node in an empty data directory; only for a node that has never run")
	f.BoolVar(&initIfEmpty, "init-if-empty", false, "like --init if the directory is empty; unsafe if a used volume can be lost")
	f.StringVar(&level, "log-level", "info", "debug, info, warn or error; heartbeats and commits are logged at debug")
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

// serve runs the node until ctx ends or a fatal error stops it. It is the only
// place that turns such an error into the end of the process.
func serve(ctx context.Context, path string, mode node.InitMode, logger *slog.Logger, fs vfs.FS) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	peer, err := net.Listen("tcp", cfg.PeerListen)
	if err != nil {
		return fmt.Errorf("peer_listen: %w", err)
	}
	client, err := net.Listen("tcp", cfg.ClientListen)
	if err != nil {
		return errors.Join(fmt.Errorf("client_listen: %w", err), peer.Close())
	}
	scrape, err := net.Listen("tcp", cfg.MetricsListen)
	if err != nil {
		return errors.Join(fmt.Errorf("metrics_listen: %w", err), peer.Close(), client.Close())
	}
	registry := metrics.NewRegistry()
	s, err := server.Start(server.Options{
		Config: cfg, Init: mode, Peer: peer, Client: client, Logger: logger, Metrics: metrics.New(registry), FS: fs,
	})
	if err != nil {
		return errors.Join(err, scrape.Close())
	}
	// Metrics are served until the process ends, so that a slow stop is visible.
	// Losing them does not stop the node.
	web := metrics.NewServer(registry, logger)
	served := make(chan struct{})
	go func() {
		defer close(served)
		if err := web.Serve(scrape); !errors.Is(err, http.ErrServerClosed) {
			logger.Error("the metrics listener failed", "error", err)
		}
	}()
	defer func() {
		_ = web.Close() // a scrape that is cut off is repeated
		<-served
	}()
	logger.Info("serving", "node", cfg.NodeID, "metrics_address", scrape.Addr().String())
	select {
	case <-ctx.Done():
	case <-s.Stopping():
	}
	return s.Stop()
}
