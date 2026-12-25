package sim

import (
	"fmt"

	"github.com/jainam0210/PanchDB/internal/vfs"
)

// schedule plays one of two profiles. Half of the seeds go to each, for both
// cluster sizes.
func schedule(c *cluster, end int) {
	if stormy(c.seed) {
		scheduleStorm(c, end)
	} else {
		scheduleFaults(c, end)
	}
}

func stormy(seed uint64) bool { return seed/2%2 == 1 }

// scheduleFaults draws a whole run from the seed: cluster settings, clients, and
// a stream of faults of every kind in SPEC section 13 at random times. Several
// may be active at once, also on a majority. It ends at the virtual time end.
func scheduleFaults(c *cluster, end int) {
	c.settings = settings{
		segment: 200 << c.rng.IntN(6), tail: uint64(c.rng.IntN(3) * 4), batch: 1 + c.rng.IntN(16),
		drop: c.rng.IntN(35), double: c.rng.IntN(50), delay: 10 << c.rng.IntN(6),
	}
	// Entries that travel one by one leave more half-replicated terms behind.
	if c.rng.IntN(3) == 0 {
		c.settings.batch = 1
	}
	// Batches and scans make the history indivisible, so it is kept shorter.
	if c.rng.IntN(4) == 0 {
		startActors(c, 3, 30, true)
	} else {
		startActors(c, 3+c.rng.IntN(4), 150, false)
	}
	for _, m := range c.nodes {
		m.tick = 8 + c.rng.IntN(5)
	}
	// Some seeds are mostly quiet and others are under constant attack.
	pace := 30 << c.rng.IntN(4)
	var next func()
	next = func() {
		c.after(1+c.rng.IntN(2*pace), "fault", func() error {
			if c.now >= end {
				return nil
			}
			next()
			return c.randomFault()
		})
	}
	next()
	c.scheduleRevival(end)
}

// scheduleRevival brings crashed nodes back also without another fault.
func (c *cluster) scheduleRevival(end int) {
	var revive func()
	revive = func() {
		c.after(20+c.rng.IntN(300), "revive", func() error {
			if c.now >= end {
				return nil
			}
			revive()
			for _, m := range c.nodes {
				if m.live == nil && c.rng.IntN(2) == 0 {
					return c.start(m, c.rng.IntN(2) == 0)
				}
			}
			return nil
		})
	}
	revive()
}

// scheduleStorm is the second profile. It aims at messages that outlive the term
// they were sent in. Some take longer than an election. Leaders are cut off again
// and again, and one node has the fastest clock, so it often leads, loses the
// office and wins it back while its old requests and their replies still travel.
// There are few crashes, because a restart forgets everything that is under way.
func scheduleStorm(c *cluster, end int) {
	c.settings = settings{
		segment: 200 << c.rng.IntN(6), tail: uint64(c.rng.IntN(3) * 4), batch: 1 + c.rng.IntN(8),
		drop: c.rng.IntN(10), delay: 4 + c.rng.IntN(20),
		late: 5 + c.rng.IntN(40), latest: 300 << c.rng.IntN(3),
	}
	c.noisy = true
	startActors(c, 4+c.rng.IntN(4), 300, false)
	favourite := c.nodes[c.rng.IntN(len(c.nodes))]
	clocks := func() {
		for _, m := range c.nodes {
			m.tick = 10 + c.rng.IntN(8)
		}
		favourite.tick = 6 + c.rng.IntN(3)
	}
	clocks()

	pace := 100 << c.rng.IntN(3)
	var next func()
	next = func() {
		c.after(pace/2+c.rng.IntN(pace), "storm", func() error {
			if c.now >= end {
				return nil
			}
			next()
			clocks()
			switch l := c.leader(); {
			case c.rng.IntN(12) == 0:
				return c.randomFault()
			case l == nil || c.rng.IntN(3) == 0:
				c.partition()
			default:
				// The others elect somebody else. The old leader has a slow clock
				// now, so it does not notice for a while, and clients still talk
				// to it.
				c.partition()
				c.isolate(l.id, c.rng.IntN(3) == 0)
				l.tick = 15 + c.rng.IntN(25)
			}
			return nil
		})
	}
	next()
	c.scheduleRevival(end)
}

func (c *cluster) randomFault() error {
	m := c.nodes[c.rng.IntN(len(c.nodes))]
	if l := c.leader(); l != nil && c.rng.IntN(3) == 0 {
		m = l
	}
	kind := c.rng.IntN(12)
	c.log("fault kind=%d node=%d", kind, m.id)
	switch kind {
	case 0: // one node is cut off, in one or both directions
		c.partition()
		c.isolate(m.id, c.rng.IntN(2) == 0)
	case 1: // a random split
		c.partition()
		side := map[id]bool{}
		for _, p := range c.nodes {
			side[p.id] = c.rng.IntN(2) == 0
		}
		for _, a := range c.nodes {
			for _, b := range c.nodes {
				if side[a.id] != side[b.id] {
					c.blocked[[2]id{a.id, b.id}] = true
				}
			}
		}
	case 2: // single links, one way
		c.partition()
		for range 1 + c.rng.IntN(4) {
			c.blocked[[2]id{m.id, c.nodes[c.rng.IntN(len(c.nodes))].id}] = true
			m = c.nodes[c.rng.IntN(len(c.nodes))]
		}
	case 3, 4:
		clear(c.blocked)
	case 5:
		c.noisy = !c.noisy
	case 6: // the clock changes its rate
		m.tick = 6 + c.rng.IntN(12)
	case 7: // crash between two filesystem calls
		if m.live != nil {
			c.stop(m)
		}
	case 8, 9: // the disk fails or the machine dies at a later call
		c.breakDisk(m)
	case 10:
		return c.randomSnapshot(m)
	case 11: // a long pause, then everything at once
		if m.live != nil && !m.stalled {
			run := m.run
			m.stalled = true
			c.after(1+c.rng.IntN(150), fmt.Sprintf("resume %d/%d", m.id, run), func() error {
				if m.run != run {
					return nil
				}
				return c.resume(m)
			})
		}
	}
	return nil
}

func (c *cluster) partition() {
	clear(c.blocked)
	c.cut = false
}

// breakDisk picks one of the next filesystem calls of a node, which may be a
// call of its next recovery. A failed or interrupted call happens once.
//
// Some calls are too rare to be hit by counting, so some faults aim at them: the
// next truncation, or a call that changes the disk in the next recovery.
func (c *cluster) breakDisk(m *member) {
	left := 1 + c.rng.IntN(60)
	onlySync := c.rng.IntN(2) == 0
	fault := []vfs.Fault{vfs.FaultError, vfs.FaultErrorKept, vfs.FaultCrashBefore, vfs.FaultCrashDuring, vfs.FaultCrashAfter}[c.rng.IntN(5)]
	aim := func(op vfs.Op) bool { return true }
	switch c.rng.IntN(6) {
	case 0:
		left = 1
		onlySync = false
		aim = func(op vfs.Op) bool { return op.Kind == vfs.OpTruncate }
	case 1:
		left = 1 + c.rng.IntN(3)
		onlySync = false
		kind := []vfs.OpKind{vfs.OpCreate, vfs.OpWrite, vfs.OpRename}[c.rng.IntN(3)]
		aim = func(op vfs.Op) bool { return m.recovering && op.Kind == kind }
		if m.live != nil {
			c.stop(m)
		}
	}
	m.fault = func(op vfs.Op) vfs.Fault {
		if !aim(op) {
			return vfs.FaultNone
		}
		if onlySync && op.Kind != vfs.OpSync && op.Kind != vfs.OpSyncDir {
			return vfs.FaultNone
		}
		if left--; left != 0 {
			return vfs.FaultNone
		}
		return fault
	}
}

// randomSnapshot takes the image now and saves it later, as a worker does. The
// node may apply entries, install a newer snapshot or crash in between.
func (c *cluster) randomSnapshot(m *member) error {
	if m.live == nil || m.state.applied == 0 {
		return nil
	}
	img, run := m.live.image(), m.run
	c.after(c.rng.IntN(60), fmt.Sprintf("save snapshot %d/%d", m.id, run), func() error {
		if m.run != run || m.live == nil {
			return nil
		}
		return c.saveSnapshot(m, img, 1+c.rng.IntN(40))
	})
	return nil
}
