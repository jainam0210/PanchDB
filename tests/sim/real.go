package sim

import (
	"crypto/sha256"
	"errors"
	"io"

	"github.com/jainam0210/PanchDB/internal/kv"
	"github.com/jainam0210/PanchDB/internal/node"
	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/snapshot"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

type simNode struct {
	codec   kv.Codec
	storage *node.Storage
	driver  *node.Driver
	applier *node.Applier
	sm      kv.StateMachine
}

// boot starts a node on whatever files exist, for the first time or after a
// crash. It may itself crash at any filesystem call.
func boot(fs vfs.CrashFS, cfg raft.Config, opts node.StorageOptions) (backend, error) {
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
	return &simNode{codec: codec, storage: st, driver: d, applier: a, sm: sm}, nil
}

func (n *simNode) process(events ...raft.Event) (node.Output, []node.Applied, error) {
	out, err := n.driver.Process(events)
	if err != nil {
		return out, nil, err
	}
	applied, err := n.applier.Apply(out.Apply)
	if err != nil {
		// A successful driver batch may still be interrupted during Restore.
		// Nothing has been released to the simulated clients or peers yet.
		return node.Output{}, nil, err
	}
	return out, applied, nil
}
func (n *simNode) view() (view, error) {
	b := n.storage.Log.Bounds()
	v := view{Status: n.driver.Status(), prev: b.Prev, applied: n.sm.Applied().Index}
	if b.Last.Index > b.Prev.Index {
		entries, err := n.storage.Log.Entries(b.Prev.Index+1, b.Last.Index)
		if err != nil {
			return view{}, err
		}
		v.log = entries
	}
	h := sha256.New()
	if _, err := n.sm.Image().WriteTo(h); err != nil {
		return view{}, err
	}
	copy(v.image[:], h.Sum(nil))
	return v, nil
}
func (n *simNode) encode(cmd kv.Command) ([]byte, error) { return n.codec.Encode(cmd) }
func (n *simNode) get(key []byte) ([]byte, bool)         { v, ok, _ := n.sm.Get(key); return v, ok }
func (n *simNode) scan(prefix, after []byte, limit int) ([]kv.KeyValue, bool) {
	pairs, more, _ := n.sm.Scan(prefix, after, limit)
	return pairs, more
}
func (n *simNode) raw(req raft.SnapshotRequest) ([]byte, error) {
	r, _, err := n.storage.Snapshots.OpenRaw(wal.Position{Index: req.LastIncludedIndex, Term: req.LastIncludedTerm})
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(r)
	return data, errors.Join(err, r.Close())
}

// image and save do the worker's job. The simulator may run other steps between
// the two, and between the save and the event.
func (n *simNode) image() kv.Image { return n.sm.Image() }
func (n *simNode) save(img kv.Image) (raft.Event, error) {
	info, err := n.storage.Snapshots.Save(img.Position(), img)
	if errors.Is(err, snapshot.ErrOutdated) {
		return nil, nil
	}
	return raft.SnapshotTaken{Index: info.Position.Index, Term: info.Position.Term}, err
}

// receiveSnapshot does the transport's job on the receiving side.
func (n *simNode) receiveSnapshot(from raft.NodeID, call uint64, req raft.SnapshotRequest, file []byte) (raft.Event, error) {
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
	return raft.Recv{From: from, Call: call, Msg: req}, nil
}
