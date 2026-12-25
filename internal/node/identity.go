package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path"

	"github.com/jainam0210/PanchDB/internal/raft"
	"github.com/jainam0210/PanchDB/internal/vfs"
	"github.com/jainam0210/PanchDB/internal/wal"
)

// The identity file is: magic, format version, node ID, cluster ID, CRC32C of
// everything before it. The cluster ID fills the space that the rest leaves. The
// version is that of the whole data directory: it is raised with every change of
// a file format, so that an old directory is refused before anything else is read.
const (
	identityName    = "IDENTITY"
	identityMagic   = "PIDN"
	identityVersion = 2
	identityFixed   = 4 + 4 + 8 + 4
	maxClusterID    = 1 << 10
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func encodeIdentity(cluster string, id raft.NodeID) []byte {
	b := binary.LittleEndian.AppendUint32([]byte(identityMagic), identityVersion)
	b = binary.LittleEndian.AppendUint64(b, uint64(id))
	b = append(b, cluster...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

// checkIdentity compares the file with what the caller expects. A damaged file
// is corruption, so that it is not mistaken for a wrong directory.
func checkIdentity(fs vfs.FS, opts StorageOptions) error {
	f, err := fs.Open(path.Join(opts.Dir, identityName))
	if err != nil {
		return err
	}
	b, err := io.ReadAll(io.NewSectionReader(f, 0, identityFixed+maxClusterID+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("read identity: %w", err)
	}
	n := len(b) - 4
	if len(b) < identityFixed || string(b[:4]) != identityMagic ||
		crc32.Checksum(b[:n], castagnoli) != binary.LittleEndian.Uint32(b[n:]) {
		return fmt.Errorf("%w: identity file", wal.ErrCorrupt)
	}
	if v := binary.LittleEndian.Uint32(b[4:]); v != identityVersion {
		return fmt.Errorf("%w: found format version %d, but this build reads only version %d and has no migration",
			ErrWrongIdentity, v, identityVersion)
	}
	if !bytes.Equal(b, encodeIdentity(opts.ClusterID, opts.NodeID)) {
		return fmt.Errorf("%w: found format %d, node %d, cluster %q", ErrWrongIdentity,
			binary.LittleEndian.Uint32(b[4:]), binary.LittleEndian.Uint64(b[8:]), b[16:n])
	}
	return nil
}

// writeIdentity finishes initialization, and renews the file at every later
// start. A temporary file that an interrupted attempt left was already removed.
func writeIdentity(fs vfs.FS, opts StorageOptions) error {
	name := path.Join(opts.Dir, identityName)
	f, err := fs.Create(name + ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(encodeIdentity(opts.ClusterID, opts.NodeID))
	if err == nil && opts.Sync != wal.SyncNever {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = fs.Rename(name+".tmp", name); err != nil {
		return err
	}
	return opts.syncDir(fs, opts.Dir)
}
