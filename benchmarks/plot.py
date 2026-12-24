"""Render SVG charts from a raw results directory. No live cluster or VCS access."""
import argparse
import collections
import html
import json
import math
from pathlib import Path


def percentile(hist, q):
    remaining = math.ceil(q*sum(hist.values()))
    for bucket in sorted(hist):
        remaining -= hist[bucket]
        if remaining <= 0:
            return bucket
    raise ValueError("empty successful histogram")


def series(directory):
    data = collections.defaultdict(dict)
    for path in sorted(directory.glob("*.json")):
        row = json.loads(path.read_text())
        name = path.stem
        if name == "manifest" or name.endswith("-warm"):
            continue
        if "LatencyUS" in row:
            for outcome in ("Successful", "Failed", "Uncertain"):
                hist = collections.Counter()
                for key, buckets in row["LatencyUS"].items():
                    if key.split("/")[1] == outcome.lower():
                        hist.update({int(k): v for k, v in buckets.items()})
                if sum(hist.values()) != row[outcome]:
                    raise ValueError(f"{name} histogram mismatch")
                data[outcome+" calls"][name] = row[outcome]
                if outcome == "Successful":
                    data["Successful calls per second"][name] = row[outcome]*1e9/row["ElapsedNS"]
                    for p in (50, 95, 99):
                        data[f"p{p} successful latency (us)"][name] = percentile(hist, p/100)
        elif name.endswith("-events"):
            for field in ("detected", "elected", "first_write"):
                data[field+" after kill (ms)"][name] = (row[field+"_ns"]-row["kill_ns"])/1e6
            data["Uncertain during failover"][name] = row["uncertain"]
        elif name.endswith("-frames"):
            delta = {k: row["after"][k]-v for k, v in row["before"].items()}
            data["Entries per frame"][name] = delta["sum"]/delta["count"]
        elif name.endswith("-storage"):
            for stage in ("before", "after"):
                for field in ("disk", "log"):
                    data[field+" bytes"][name+" "+stage] = row[stage][field]
            if "ready_ns" in row:
                data["Follower ready (ms)"][name] = row["ready_ns"]/1e6
                data["Storage recovery (ms)"][name] = row["recovery_s"]*1000
        else:
            raise ValueError(f"unknown raw file {name}")
    if not data:
        raise ValueError("no measurements")
    return data


def render(directory, output):
    manifest = json.loads((directory/"manifest.json").read_text())
    charts = series(directory)
    output.mkdir(parents=True, exist_ok=True)
    for title, rows in charts.items():
        maximum = max(rows.values()) or 1
        height = len(rows)*24+100
        with (output/(title.replace(" ", "-")+".svg")).open("w") as f:
            print(f'<svg xmlns="http://www.w3.org/2000/svg" width="1120" height="{height}">',
                  '<rect width="100%" height="100%" fill="white"/>',
                  '<g font-family="monospace" font-size="13" fill="#16364b">',
                  f'<text x="16" y="24" font-size="17">{html.escape(title)}</text>',
                  f'<text x="16" y="50">{html.escape(manifest["commit"]+" · "+manifest["limitation"])}</text>',
                  file=f)
            for i, (label, v) in enumerate(rows.items()):
                y = 80+i*24
                width = 530*v/maximum
                print(f'<text x="16" y="{y}">{html.escape(label)}</text>',
                      f'<rect x="440" y="{y-13}" width="{width}" height="16" fill="#137c78"/>',
                      f'<text x="{450+width}" y="{y}">{v:.6g}</text>', file=f)
            print("</g></svg>", file=f)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    render(args.directory, args.output)
