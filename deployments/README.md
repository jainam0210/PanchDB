# Local operations

Use a disposable cluster on a trusted machine. The demo configs enable unauthenticated fault injection. Client, admin and peer RPCs have no TLS or authentication. The monitor permits anonymous viewing. Keep host publishing on loopback. Stop one topology before starting another because they share ports.

From the checkout, use Go from go.mod, Make and Python 3.10 or newer. Compose requires Docker with the Compose plugin. Native lifecycle management uses Linux process start times in /proc. For native monitoring install prometheus and grafana on PATH, using the versions in compose.yaml. Set GRAFANA_HOME to the Grafana installation directory if it differs from /usr/share/grafana.

| Action | Native | Compose |
|---|---|---|
| Start | `make up` | `make up MODE=compose` |
| Start with monitoring | `make monitoring` | `make monitoring MODE=compose` |
| Inspect | `python3 scripts/cluster.py status` | `python3 scripts/cluster.py status --mode compose` |
| Stop and preserve node data | `make down` | `make down MODE=compose` |
| Delete the entire named test cluster after confirmation | `make reset` | `make reset MODE=compose` |

The default is three nodes. Append `NODES=5` to every make invocation, or `--nodes 5` to the Python command, for five. The files compose.yaml and compose-5.yaml are independent. Run `python3 scripts/topology.py` to refresh them and their node and Prometheus configs. The existing deployments/local examples remain separate.

For node i the client is at 127.0.0.1:800i and /metrics at 127.0.0.1:900i. Native peers listen at 127.0.0.1:700i. Compose peers use nodei:700i on their private network. Compose health probes make local Status RPCs. The startup script additionally waits for all endpoints and one leader.

- [Grafana cluster dashboard](http://127.0.0.1:3000/d/panchdb/panchdb-cluster)
- [Prometheus targets](http://127.0.0.1:9090/targets)

Native data, configs, logs and PID files live under .data/native-3 or .data/native-5. Native startup initializes a new set once. Docker uses a scratch image, a numeric non-root user and project-scoped named data volumes. Monitoring history is disposable. Compose uses --init-if-empty for first boot. **Losing a volume and starting the old ID again is unsafe.** A wiped member may forget its vote. Never restart a partially wiped cluster. For a clean demo reset the whole cluster together. A reset lists every named node volume or the native directory and requires the exact answer RESET. Stopping a cluster does not reset it.

## Metrics

`panchd` serves its metrics at `/metrics` on `metrics_listen`, by default on loopback. The path has no authentication. In a container it listens on all interfaces of the private network, and Compose publishes the port on 127.0.0.1 only.

The names and their meaning are in `internal/metrics`. Four of them are easy to misread:

- `panchdb_requests_total` counts attempts, not logical calls: each retry is one. The result is `ok`, `failed` (this attempt had no effect) or `uncertain` (the write may or may not take effect). A read is never uncertain.
- `panchdb_fsync_duration_seconds` covers files only. Directory syncs, which follow the creation, renaming and removal of files, are left out.
- `panchdb_leader_changes_total` does not count the first leader after a start. The same node elected again counts.
- `panchdb_peer_lag` exists on the leader only.

`panchdb_role{role="leader"}` is each node's own view. An isolated leader reports 1 until it steps down, so for a short time two nodes can.
