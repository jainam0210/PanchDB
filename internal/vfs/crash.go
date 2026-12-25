package vfs

import "math/rand/v2"

// OpKind names a filesystem call.
type OpKind uint8

// Every method of FS and File has a kind, so that a crash can be placed at each.
const (
	OpCreate OpKind = iota + 1
	OpOpenAppend
	OpOpen
	OpRename
	OpRemove
	OpMkdirAll
	OpList
	OpSyncDir
	OpLock
	OpRead
	OpWrite
	OpClose
	OpSync
	OpTruncate
	OpSize
	OpUnlock
)

// Op describes one call about to run.
type Op struct {
	// N counts calls on this filesystem from 1. With a deterministic caller,
	// the same N is the same call in every replay.
	N    uint64
	Kind OpKind
	Name string
	// NewName is the target of a rename.
	NewName string
	// Len is the length of a read or write.
	Len int
}

// Fault is what an Injector does to a call.
type Fault uint8

const (
	// FaultNone lets the call run.
	FaultNone Fault = iota
	// FaultError fails the call without a crash. A failed write may have
	// written a prefix. After a failed sync of a file or directory, the changes
	// it was for are gone, as if the kernel had dropped them.
	FaultError
	// FaultCrashBefore crashes before the call has any effect.
	FaultCrashBefore
	// FaultCrashDuring crashes with the call partly done: a torn write, or a
	// sync that made only some of the data durable. For a call that cannot be
	// partial, it picks one of the other two.
	FaultCrashDuring
	// FaultCrashAfter crashes after the call took full effect but before its
	// caller learns so.
	FaultCrashAfter
	// FaultErrorKept is FaultError, but after a failed sync the changes stay
	// visible, also to the next process. They are not durable, and no later sync
	// makes them so, even one that succeeds: the kernel has marked them clean.
	// Only writing the data again, or changing the name again, helps.
	FaultErrorKept
)

// Injector decides the fate of each call. It runs synchronously inside the
// call and must not use the filesystem.
type Injector func(Op) Fault

// CrashFS is a memory filesystem that can crash. The simulator uses it as
// follows:
//
//  1. Open a node on it with node.OpenStorage and run the node.
//  2. A crash happens when the injector asks, or on Crash. From then on, every
//     call on the FS and its files returns ErrCrashed and changes nothing. The
//     node's code returns up to the simulator with an error, whatever it was
//     doing, and its deferred cleanup cannot alter the disk.
//  3. Drop every object of that node, and call Restart for a new CrashFS with
//     the surviving files. Open a new node on it with node.OpenStorage.
//
// This needs no hook in the log, the snapshot store or the driver. They must
// return errors, and never exit, panic on I/O errors or start goroutines.
type CrashFS interface {
	FS
	// SetInjector replaces the injector. Nil injects nothing. The count in Op.N
	// carries on.
	SetInjector(Injector)
	// Crash crashes now, between calls.
	Crash()
	Crashed() bool
	// Restart returns a filesystem with the state after a power loss: synced
	// data and names are kept. For anything unsynced, rng decides whether it is
	// lost, kept or torn. Locks are released, and there is no injector. It
	// fails if the filesystem has not crashed.
	//
	// The original is not changed, so one crash can be restarted with several
	// random sources to explore different outcomes.
	Restart(rng *rand.Rand) (CrashFS, error)
	// RestartKeepAll is Restart after a process crash, such as kill -9, where
	// the page cache survives: nothing unsynced is lost.
	RestartKeepAll() (CrashFS, error)
	// Undead returns the names that exist because a power loss brought them back:
	// they were removed, the sync of the removal failed, and nothing made the
	// removal durable before the power loss.
	Undead() []string
}
