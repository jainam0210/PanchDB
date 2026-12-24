// Package raft is the pure consensus core: events in, effects out.
//
// # Purity
//
// The package has no goroutines, locks, channels, I/O, logging, wall clock or
// global randomness. The only randomness is Config.Rand. Map iteration order
// must never affect the output. Given the same Config, Restored and sequence of
// events, a Core returns the same sequence of effects, byte for byte.
//
// A Core is not safe for concurrent use. One goroutine owns it.
//
// # Ordering rules
//
// Step changes memory at once and returns what must happen outside. The caller
// (internal/node.Driver, and nothing else) must carry it out in this order:
//
//  1. Meta: persist and sync the term and vote.
//  2. Install, then TruncateFrom, then Append: change the durable log, in that
//     order, and sync.
//  3. Step(Persisted) for the last appended entry, once it is synced.
//  4. Release everything else: Commit, Proposals, Reads, RoleChange and Send.
//  5. CompactTo, at any time after step 2.
//
// Nothing from step 4 may become visible outside the driver before steps 1 and
// 2 are synced. This holds for all sends, including requests that look
// unrelated to the write. If any part of steps 1 to 3 fails, the node stops: no
// effect is released, and the Core must not be used again, because its memory is
// ahead of its disk.
//
// The caller may Step several events before syncing, to share one fsync, if it
// holds the step 4 effects of all of them until that sync. See node.Driver.
//
// # Assertion failures
//
// A broken invariant, such as truncating at or below the commit index, panics
// with an *AssertionError. It means a bug or corrupted state. It is never
// recovered into normal operation.
package raft
