import subprocess

from common import ROOT, endpoint, load, start

c = start()
load(c, 4)
path = c.results/"history.json"
subprocess.run([ROOT/"bin/history", "-test.run=^TestConcurrentHistory$", "-test.timeout=45s",
                "-leader", endpoint(c.leader()), "-history", path], check=True, timeout=50)
print("Porcupine accepted the concurrent history in", path)
