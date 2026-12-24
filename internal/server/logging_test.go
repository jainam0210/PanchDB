package server_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/jainam0210/PanchDB/internal/config"
	"github.com/jainam0210/PanchDB/internal/pb"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// The scenario goes through every event of section 27.6 of the brief except a
// lost election, which has its own test in the node package. At debug level it
// must log each of them, and no key or value in any form.
func TestLogsHaveEveryEventAndNoValues(t *testing.T) {
	out := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c := newLoggedCluster(t, 3, logger, func(c *config.Config) { c.Snapshot.Entries, c.Snapshot.TailEntries = 20, 2 })
	logged := func(event string) bool { return strings.Contains(out.String(), event) }

	const secret, key = "s3cret-value", "private-key"
	first, l := c.leader(0)
	s := l.session(t)
	ctx := background(t)
	l.put(t, s, 1, key, secret)
	for seq := uint64(2); seq <= 4; seq++ {
		// A match, a mismatch that reports the value, and one that cannot run.
		_, _ = l.CompareAndSwap(ctx, &pb.CompareAndSwapRequest{Id: id(s, seq), Key: []byte(key), NewValue: []byte(secret + "2"),
			Expectation: &pb.CompareAndSwapRequest_ExpectedValue{ExpectedValue: []byte(secret)}})
	}
	_, err := l.Put(ctx, &pb.PutRequest{Id: id(s, 5), Key: []byte(key), Value: bytes.Repeat([]byte(secret), 100_000)})
	wantReason(t, err, invalid)
	_, err = l.Put(ctx, &pb.PutRequest{Id: id(1<<40, 1), Key: []byte(key), Value: []byte(secret)})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_SESSION_EXPIRED)

	// An isolated leader keeps an entry that the next leader replaces.
	l.isolate(t)
	_, err = l.Put(ctx, &pb.PutRequest{Id: id(s, 6), Key: []byte(key), Value: []byte(secret)})
	wantReason(t, err, pb.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN)
	second, l2 := c.leader(first)
	l2.put(t, s, 7, key, secret)
	_, err = l.ClearFaults(ctx, &pb.ClearFaultsRequest{})
	must(t, err)
	eventually(t, "the conflict", func() bool { return logged("log conflict resolved") })

	// A follower that was down needs a snapshot.
	c.stop(first)
	for seq := uint64(8); seq < 60; seq++ {
		l2.put(t, s, seq, key, secret)
	}
	eventually(t, "compaction", func() bool {
		st, err := c.members[second].Status(ctx, &pb.StatusRequest{})
		return err == nil && st.GetSnapshotIndex() > 40
	})
	c.start(first)
	eventually(t, "the installation", func() bool { return logged("snapshot installed") && logged("snapshot sent") })
	for id := range c.members {
		c.stop(id)
	}

	for _, event := range []string{
		"starting", "recovered", "role changed", "term changed", "election started", "election won", "leader changed",
		"replication failed", "commit advanced", "log conflict resolved", "snapshot saved", "snapshot sent",
		"snapshot installed", "stopping", "stopped",
	} {
		if !logged(`msg="`+event) && !logged("msg="+event) {
			t.Errorf("nothing was logged for %q", event)
		}
	}
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.Contains(line, "msg=heartbeat") && !strings.Contains(line, "level=DEBUG") {
			t.Fatalf("a heartbeat above debug level: %s", line)
		}
		for _, text := range []string{secret, key} {
			for _, form := range []string{
				text, hex.EncodeToString([]byte(text)), base64.RawStdEncoding.EncodeToString([]byte(text))[:12],
				strings.Trim(fmt.Sprint([]byte(text)), "[]"),
			} {
				if strings.Contains(line, form) {
					t.Fatalf("%q was logged as %q: %s", text, form, line)
				}
			}
		}
	}
}
