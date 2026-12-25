"""Write the checked-in Compose files. Native runs share the node config."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MON = ROOT / "deployments/monitoring"
# The label that scripts/build.py sets says which sources it was built from.
IMAGE = "panchdb:dev"


def config(n, i, data, docker=False, sync="always", threshold=10000,
           log_bytes=64 << 20, group_commit=1024, cluster=None):
    # Thresholds and limits are written out although they are the defaults, so
    # that the file shows what can be changed.
    host = "0.0.0.0" if docker else "127.0.0.1"
    lines = [f"cluster_id: {cluster or f'panchdb-{n}'}", f"node_id: {i}",
             f"data_dir: {data}", f"peer_listen: {host}:700{i}",
             f"client_listen: {host}:800{i}", f"metrics_listen: {host}:900{i}",
             "fault_injection: true", f"sync: {sync}",
             f"snapshot: {{entries: {threshold}, log_bytes: {log_bytes}, tail_entries: 1000, "
             f"max_incoming_bytes: {1 << 30}}}",
             f"limits: {{group_commit_events: {group_commit}}}",
             "members:"]
    for j in range(1, n+1):
        name = f"node{j}" if docker else "127.0.0.1"
        lines.append(f'  - {{id: {j}, peer_address: "{name}:700{j}", client_address: "{name}:800{j}"}}')
    return "\n".join(lines) + "\n"


def prometheus(n, docker):
    targets = ""
    for i in range(1, n+1):
        name = f"node{i}" if docker else "127.0.0.1"
        targets += f'      - targets: ["{name}:900{i}"]\n        labels: {{node: "{i}"}}\n'
    return """global:
  scrape_interval: 1s
  scrape_timeout: 900ms
scrape_configs:
  - job_name: panchdb
    static_configs:
""" + targets


def generate(n, root=ROOT):
    configs = root / f"deployments/compose-{n}"
    configs.mkdir(parents=True, exist_ok=True)
    compose = f"""# Recreate with python3 scripts/topology.py
name: panchdb{n}
services:
"""
    volumes = []
    for i in range(1, n+1):
        (configs / f"node{i}.yaml").write_text(config(n, i, "/data/db", True))
        volumes.append(f"  data{i}: {{}}")
        compose += f"""  node{i}:
    image: {IMAGE}
    build: .
    user: "65532:65532"
    command: ["--config", "/node.yaml", "--init-if-empty"]
    ports:
      - "127.0.0.1:800{i}:800{i}"
      - "127.0.0.1:900{i}:900{i}"
    volumes:
      - data{i}:/data
      - ./deployments/compose-{n}/node{i}.yaml:/node.yaml:ro
    healthcheck:
      test: ["CMD", "/health", "127.0.0.1:800{i}"]
      interval: 2s
      timeout: 2s
      retries: 15
"""
    monitoring = root / MON.relative_to(ROOT)
    monitoring.mkdir(exist_ok=True)
    (monitoring / f"prometheus-{n}.yaml").write_text(prometheus(n, True))
    compose += f"""  prometheus:
    image: prom/prometheus:v3.5.0
    profiles: [monitoring]
    ports: ["127.0.0.1:9090:9090"]
    volumes:
      - ./deployments/monitoring/prometheus-{n}.yaml:/etc/prometheus/prometheus.yml:ro
    healthcheck:
      test: ["CMD", "wget", "-qO-", "http://127.0.0.1:9090/-/ready"]
      interval: 5s
      timeout: 3s
      retries: 12
  grafana:
    image: grafana/grafana:12.1.1
    profiles: [monitoring]
    environment:
      GF_AUTH_ANONYMOUS_ENABLED: "true"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Viewer
      GF_DASHBOARDS_MIN_REFRESH_INTERVAL: 1s
      PROM_URL: http://prometheus:9090
      BOARD_PATH: /boards
    ports: ["127.0.0.1:3000:3000"]
    volumes:
      - ./deployments/monitoring/provisioning/datasources:/etc/grafana/provisioning/datasources:ro
      - ./deployments/monitoring/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro
      - ./deployments/monitoring/boards:/boards:ro
    healthcheck:
      test: ["CMD", "wget", "-qO-", "http://127.0.0.1:3000/api/health"]
      interval: 5s
      timeout: 3s
      retries: 12
volumes:
""" + "\n".join(volumes) + "\n"
    (root / ("compose.yaml" if n == 3 else "compose-5.yaml")).write_text(compose)


if __name__ == "__main__":
    for size in (3, 5):
        generate(size)
