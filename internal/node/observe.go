package node

import (
	"log/slog"
	"time"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// observedLog times appends and logs the rare changes that the driver makes
// silently. It changes no behaviour, so the simulator does without it.
type observedLog struct {
	wal.Log
	metrics Metrics
	logger  *slog.Logger
}

func (l observedLog) Append(entries []raft.Entry) error {
	start := time.Now()
	err := l.Log.Append(entries)
	l.metrics.Append(len(entries), time.Since(start))
	return err
}

func (l observedLog) TruncateFrom(index uint64) error {
	l.logger.Info("log conflict resolved", "truncated_from", index, "last_index", l.Bounds().Last.Index)
	return l.Log.TruncateFrom(index)
}

func (l observedLog) Reset(pos wal.Position) error {
	l.logger.Info("log replaced by a snapshot", "index", pos.Index, "term", pos.Term)
	return l.Log.Reset(pos)
}

// observedFS times every fsync of a file.
type observedFS struct {
	vfs.FS
	metrics Metrics
}

func (fs observedFS) Create(name string) (vfs.File, error) { return fs.wrap(fs.FS.Create(name)) }

func (fs observedFS) OpenAppend(name string) (vfs.File, error) {
	return fs.wrap(fs.FS.OpenAppend(name))
}

func (fs observedFS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return observedFile{f, fs.metrics}, nil
}

type observedFile struct {
	vfs.File
	metrics Metrics
}

func (f observedFile) Sync() error {
	start := time.Now()
	err := f.File.Sync()
	f.metrics.Fsync(time.Since(start))
	return err
}
