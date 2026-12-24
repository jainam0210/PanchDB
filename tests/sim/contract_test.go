package sim

import (
	"errors"
	"math/rand/v2"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// This file is compiled but not run. It drives a node through the contracts the
// way the simulator must, so that an interface change which breaks the simulator
// fails the build. The simulator step replaces it.
var _ = []any{boot, (*simNode).step, (*simNode).takeSnapshot, (*simNode).receiveSnapshot, crashAndRestart}

type simNode struct {
	fs      vfs.CrashFS
	storage *node.Storage
	driver  *node.Driver
	applier *node.Applier
	sm      kv.StateMachine
}

// boot starts a node on whatever files exist, for the first time or after a
// crash. It may itself crash at any filesystem call.
func boot(fs vfs.CrashFS, cfg raft.Config, opts node.StorageOptions) (*simNode, error) {
	st, err := node.OpenStorage(fs, opts)
	if err != nil {
		return nil, err
	}
	codec, err := kv.NewCodec()
	if err != nil {
		return nil, err
	}
	sm, err := kv.NewStateMachine(codec)
	if err != nil {
		return nil, err
	}
	r := st.Restored
	pos := wal.Position{Index: r.SnapshotIndex, Term: r.SnapshotTerm}
	if pos.Index > 0 {
		body, err := st.Snapshots.OpenBody(pos)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(sm.Restore(pos, body), body.Close()); err != nil {
			return nil, err
		}
	}
	d, err := node.NewDriver(node.DriverConfig{
		Core: raft.New(cfg, r), Meta: st.Meta, Log: st.Log, Snapshots: st.Snapshots, Applied: pos,
	})
	if err != nil {
		return nil, err
	}
	a, err := node.NewApplier(sm, st.Snapshots)
	if err != nil {
		return nil, err
	}
	return &simNode{fs: fs, storage: st, driver: d, applier: a, sm: sm}, nil
}

// step gives a batch of events to the node. The simulator then schedules the
// sends as future Recv or SendFailed events, and checks its invariants.
func (n *simNode) step(events ...raft.Event) (node.Output, []node.Applied, raft.Status, error) {
	out, err := n.driver.Process(events)
	if err != nil {
		return node.Output{}, nil, raft.Status{}, err // vfs.ErrCrashed after a crash
	}
	applied, err := n.applier.Apply(out.Apply)
	return out, applied, n.driver.Status(), err
}

// takeSnapshot does the worker's job. The simulator may run other steps between
// the image and the save, and between the save and the event.
func (n *simNode) takeSnapshot() (raft.Event, error) {
	img := n.sm.Image()
	info, err := n.storage.Snapshots.Save(img.Position(), img)
	if errors.Is(err, snapshot.ErrOutdated) {
		return nil, nil
	}
	return raft.SnapshotTaken{Index: info.Position.Index, Term: info.Position.Term}, err
}

// receiveSnapshot does the transport's job on the receiving side.
func (n *simNode) receiveSnapshot(from raft.NodeID, req raft.SnapshotRequest, file []byte) (raft.Event, error) {
	pos := wal.Position{Index: req.LastIncludedIndex, Term: req.LastIncludedTerm}
	s, err := n.storage.Snapshots.Stage(pos, int64(len(file)))
	if err != nil {
		return nil, err
	}
	if _, err := s.Write(file); err != nil {
		return nil, errors.Join(err, s.Abort())
	}
	id, err := s.Finish()
	if err != nil {
		return nil, err
	}
	req.Staged = uint64(id)
	return raft.Recv{From: from, Call: 1, Msg: req}, nil
}

// crashAndRestart crashes at filesystem call number at while work runs, drops
// the node, and boots from the surviving files.
func crashAndRestart(n *simNode, at uint64, rng *rand.Rand, cfg raft.Config, opts node.StorageOptions, work func() error) (*simNode, error) {
	n.fs.SetInjector(func(op vfs.Op) vfs.Fault {
		if op.N == at {
			return vfs.FaultCrashDuring
		}
		return vfs.FaultNone
	})
	if err := work(); !n.fs.Crashed() {
		return n, err
	}
	survivor, err := n.fs.Restart(rng)
	if err != nil {
		return nil, err
	}
	return boot(survivor, cfg, opts)
}
