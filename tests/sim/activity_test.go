package sim

import (
	"errors"
	"strings"
	"testing"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
)

// The short group must exercise failures and progress across its seeds.
// Count observed outcomes only. A scheduled crash is not evidence that
// a node stopped and recovered, and the health check adds its own PUT.
type seedActivity struct {
	changed, restarted, wrote bool
}

func (g *seedActivity) add(c *cluster, beforeHeal int) {
	var first id
	for _, leader := range c.safety.elected {
		if first == 0 {
			first = leader.ID
		}
		if leader.ID != first {
			g.changed = true
		}
	}
	for _, m := range c.nodes {
		if m.run > 1 && m.live != nil {
			g.restarted = true
		}
	}
	g.wrote = g.wrote || beforeHeal > 0
}
func (g seedActivity) check() error {
	var missing []string
	if !g.changed {
		missing = append(missing, "leader change")
	}
	if !g.restarted {
		missing = append(missing, "crash and restart")
	}
	if !g.wrote {
		missing = append(missing, "committed write before healing")
	}
	if len(missing) > 0 {
		return errors.New("seed group missing " + strings.Join(missing, ", "))
	}
	return nil
}

func TestSeedActivity(t *testing.T) {
	for _, missing := range []string{"leader change", "crash", "committed write", ""} {
		t.Run("missing_"+missing, func(t *testing.T) {
			var group seedActivity
			// The first election in a different seed must not count as failover.
			for _, seed := range []uint64{31, 32} {
				first := id(seed - 30)
				c := newCluster(seed, 3, scripted(func(s *script, _ vfs.CrashFS) {
					if s.v.ID == first {
						s.v = observation(first, raft.Leader, 1, 1, 1, 1)
						s.v.Leader = first
						s.acceptWrites()
					}
				}))
				track(t, c)
				require(t, c.until(0, nil))
				if seed == 31 && missing != "committed write" {
					for range 2 {
						act(t, c, "write", func() error { return c.clients.submit(c, c.node(first), 1, false) })
					}
				}
				if seed == 32 {
					if missing != "crash" {
						act(t, c, "restart", func() error { m := c.node(3); c.stop(m); return c.start(m, false) })
					}
					if missing != "leader change" {
						act(t, c, "new term", func() error {
							m := c.node(1)
							m.live.(*script).v = observation(1, raft.Leader, 2, 1, 1, 1)
							return c.observe(m)
						})
					}
				}
				group.add(c, len(c.clients.acks))
			}
			err := group.check()
			if missing == "" {
				require(t, err)
			} else if err == nil || !strings.Contains(err.Error(), missing) {
				t.Fatalf("seeds 31,32 expected missing %s, got %v", missing, err)
			}
		})
	}
}
