package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/tests/testnet"
)

func TestRun(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(bad, []byte("cluster_idd: x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	good := "../../deployments/local/node1.yaml"
	for name, tc := range map[string]struct {
		args []string
		code int
		want string
	}{
		"help":            {[]string{"--help"}, exitOK, ""},
		"no config":       {nil, exitUsage, "config"},
		"unknown flag":    {[]string{"--nope"}, exitUsage, "nope"},
		"argument":        {[]string{"--config", good, "x"}, exitUsage, "x"},
		"both init flags": {[]string{"--config", good, "--init", "--init-if-empty"}, exitUsage, "init-if-empty"},
		"missing file":    {[]string{"--config", bad + "x"}, exitFailure, "no such file"},
		"unknown field":   {[]string{"--config", bad}, exitFailure, "cluster_idd"},
		"bad log level":   {[]string{"--config", good, "--log-level", "loud"}, exitUsage, "--log-level"},
	} {
		t.Run(name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(context.Background(), tc.args, &out, &errOut, nil); code != tc.code || !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q; want %d and %q", code, errOut.String(), tc.code, tc.want)
			}
		})
	}
}

// cancelOn cancels a context when a text is written.
type cancelOn struct {
	mu     sync.Mutex
	text   string
	cancel context.CancelFunc
	bytes.Buffer
}

func (w *cancelOn) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if bytes.Contains(p, []byte(w.text)) {
		w.cancel()
	}
	return w.Buffer.Write(p)
}

func get(t *testing.T, url string) string {
	client := http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Error(err)
		return ""
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Error(err)
	}
	return string(b)
}

// configure writes the configuration of a single node into dir.
func configure(t *testing.T, dir string) (file, scrape string) {
	t.Helper()
	peer, client, scrape := testnet.Reserve(t), testnet.Reserve(t), testnet.Reserve(t)
	file = filepath.Join(dir, "node.yaml")
	text := fmt.Sprintf("cluster_id: test\nnode_id: 1\ndata_dir: %s\npeer_listen: %s\nclient_listen: %s\nmetrics_listen: %s\nmembers:\n  - {id: 1, peer_address: %q, client_address: %q}\n",
		filepath.Join(dir, "data"), peer, client, scrape, peer, client)
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return file, scrape
}

func TestLifecycle(t *testing.T) {
	file, scrape := configure(t, t.TempDir())
	for i, step := range []struct {
		flag string
		code int
		want string
	}{
		{"", exitFailure, "--init"}, // an empty directory is refused
		{"--init", exitOK, `"stopped"`},
		{"--init", exitFailure, "already holds a node"},
		{"--init-if-empty", exitOK, "unsafe"},
		{"", exitOK, `"new":false`},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		scraped := ""
		out := &cancelOn{text: `"serving"`, cancel: func() { scraped = get(t, "http://"+scrape+"/metrics"); cancel() }}
		args := []string{"--config", file}
		if step.flag != "" {
			args = append(args, step.flag)
		}
		code := run(ctx, args, out, out, nil)
		cancel()
		if code != step.code || !strings.Contains(out.String(), step.want) {
			t.Fatalf("start %d with %q: exit %d, want %d and %q in\n%s", i, step.flag, code, step.code, step.want, out.String())
		}
		// The node's own values, not only the names: it has recovered once.
		if step.code == exitOK && !strings.Contains(scraped, "panchdb_recovery_duration_seconds_count 1") {
			t.Fatalf("start %d: /metrics gave\n%s", i, scraped)
		}
	}
}

// failingLog is the filesystem of the host. The first sync of a frame ends the
// program's context, waits until the node is stopping, and fails.
type failingLog struct {
	vfs.FS
	stop     context.CancelFunc
	stopping <-chan struct{}
	failed   *atomic.Bool
}

type failingSync struct {
	vfs.File
	fs failingLog
}

func (f failingLog) OpenAppend(name string) (vfs.File, error) {
	file, err := f.FS.OpenAppend(name)
	return failingSync{file, f}, err
}

func (f failingSync) Sync() error {
	f.fs.stop()
	<-f.fs.stopping
	f.fs.failed.Store(true)
	return errors.New("the disk is gone")
}

// The disk fails while the node is stopping on request. The exit code must say so.
func TestExitCodeOfALateStorageError(t *testing.T) {
	file, _ := configure(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopping := make(chan struct{})
	var once sync.Once
	out := &cancelOn{text: `"stopping"`, cancel: func() { once.Do(func() { close(stopping) }) }}
	fs := failingLog{FS: vfs.OS{}, stop: cancel, stopping: stopping, failed: &atomic.Bool{}}
	code := run(ctx, []string{"--config", file, "--init"}, out, out, fs)
	if !fs.failed.Load() {
		t.Fatal("no sync failed")
	}
	if code != exitFailure || !strings.Contains(out.String(), "the disk is gone") {
		t.Fatalf("exit %d after a failed sync, want %d and the error in\n%s", code, exitFailure, out.String())
	}
}
