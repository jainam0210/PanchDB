# Local operations

Use a disposable cluster on a trusted machine. The demo configs enable unauthenticated fault injection. Client, admin and peer RPCs have no TLS or authentication. The monitor permits anonymous viewing. Keep host publishing on loopback. Stop one topology before starting another because they share ports.

From the checkout, use Go from go.mod, Make and Python 3.10 or newer. Compose requires Docker with the Compose plugin. Native lifecycle management uses Linux process start times in /proc. For native monitoring install prometheus and grafana on PATH, using the versions in compose.yaml. Set GRAFANA_HOME to the Grafana installation directory if it differs from /usr/share/grafana. Grafana can take about 15 seconds to stop if it was started only moments before. If `make down` then gives up waiting for it, run `make down` again.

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

Native data, configs, logs and PID files live under .data/native-3 or .data/native-5. Native startup initializes a new set once. Docker uses a scratch image, a numeric non-root user and project-scoped named data volumes. Monitoring history is disposable. Compose uses --init-if-empty for first boot. **Losing a volume and starting the old ID again is unsafe.** A wiped member may forget its vote. Never restart a partially wiped cluster. For a clean demo reset the whole cluster together. A reset lists every named node volume or the native directory and requires the exact answer RESET. Any other answer deletes nothing, prints `cancelled, nothing was deleted` and ends with exit code 0. Stopping a cluster does not reset it.

The image is `panchdb:dev`. `make image` builds it only if a file that goes into it changed since, which a label of the image records. The output of the build appears only if it fails.

`panchctl` prints one short sentence for an error. Add `--verbose` for the full text with the details of gRPC.

## Dashboard

The top row shows the current leader, how many nodes answer, the term and the commit index. Below it, one row for each node shows its role over time, or that it is down. A green line in every graph marks the moment when a node became leader. Each node has the same colour in all graphs.

Client operations are averaged over 3 seconds. An election takes about a second, so this shows a failover as a dip, and the average over 15 seconds hid it. Scrapes are 1 second apart, so 3 seconds still leave two samples if one is late. In a range of more than about an hour, Grafana takes fewer points than one in 3 seconds, and a dip can fall between them. RegisterSession has its own graph, because each run of `panchctl` that writes registers a session.

A redirected attempt is one that reached a node that is not the leader. The client goes on to the next node, and nothing has failed.

## Metrics

`panchd` serves its metrics at `/metrics` on `metrics_listen`, by default on loopback. The path has no authentication. In a container it listens on all interfaces of the private network, and Compose publishes the port on 127.0.0.1 only.

The names and their meaning are in `internal/metrics`. Four of them are easy to misread:

- `panchdb_requests_total` counts attempts, not logical calls: each retry is one. The result is `ok`, `redirected` (the node is not the leader, and the client goes on to another; nothing failed), `failed` (this attempt had no effect) or `uncertain` (the write may or may not take effect). A read is never uncertain.
- `panchdb_fsync_duration_seconds` covers files only. Directory syncs, which follow the creation, renaming and removal of files, are left out.
- `panchdb_leader_changes_total` does not count the first leader after a start. The same node elected again counts.
- `panchdb_peer_lag` exists on the leader only, and only for a peer that has confirmed a position in the log since that leader was elected. Until then the lag is unknown and there is no sample: for a node that is down during an election until it returns, and for one that needs a snapshot until it has installed it.

`panchdb_role{role="leader"}` is each node's own view. An isolated leader reports 1 until it steps down, so for a short time two nodes can.
