// Package integration tests real panchd and panchctl processes: kill -9,
// restarts, partitions and lost replies, seen from outside.
//
// make e2e runs it. Without PANCHDB_E2E=1 its tests are skipped, so make check
// does not include them. What a failed test leaves behind (configuration, data,
// logs, history and seed) stays under E2E_DIR.
//
// kill -9 does not test a power loss, because the page cache survives it. Only
// the simulator, with its memory filesystem, drops what was not synced.
package integration
