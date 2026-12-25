import json

from common import ROOT, demo, endpoint, load, quiet

with demo(6, "Many clients at the same time",
          "Clients that read and write at the same time get answers as if there were a single copy "
          "of the data: every read returns the latest confirmed write.",
          "No call failed, and the recorded answers fit a single copy of the data.") as d:
    c = d.c
    with d.step("Run a mixed load", command="bin/panchbench --clients 4 --workload 50/50 --duration 5s (shortened)",
                expected="no call fails or has an unknown outcome") as s:
        r = load(c, 4)
        s.observed(f'{r["Successful"]} calls succeeded, 0 failed, 0 unknown. That is {r["rate"]:.0f} calls/s, and 95% '
                   f'took at most {r["p95"]/1000:.1f} ms. All nodes share one computer and one disk, so this is no benchmark')
    path = c.results/"history.json"
    leader = c.leader()
    with d.step("Record and check a history",
                check="4 clients read and write the same 8 keys. The checker Porcupine then searches for an order "
                      "of all calls in which each read returns the latest write",
                expected="such an order exists") as s:
        quiet([ROOT/"bin/history", "-test.run=^TestConcurrentHistory$", "-test.timeout=45s",
               "-leader", endpoint(leader), "-history", path], 50)
        s.observed(f"the checker accepted all {len(json.loads(path.read_text()))} calls. "
                   f"They are in {path.relative_to(ROOT)}")
