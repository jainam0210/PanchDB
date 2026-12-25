"""Build the binaries, the demo helpers or the image. Output appears only if a build fails."""
import argparse
import hashlib
import subprocess

from cluster import ROOT, quiet
from topology import IMAGE

LABEL = "panchdb.sources"


def sources(root=ROOT):
    """Hash everything that Docker may copy into the image, and how it is built.

    .dockerignore excludes all files and then names the exceptions, so it is the
    list of inputs.
    """
    files = {root/"Dockerfile", root/".dockerignore"}
    for line in (root/".dockerignore").read_text().split():
        if line.startswith("!"):
            path = root/line[1:].removesuffix("/**")
            files.update([path] if path.is_file() else (p for p in path.rglob("*") if p.is_file()))
    digest = hashlib.sha256()
    for path in sorted(files):
        content = hashlib.sha256(path.read_bytes()).hexdigest()
        digest.update(f"{content}  {path.relative_to(root)}\n".encode())
    return digest.hexdigest()


def binaries():
    quiet(["go", "build", "-o", "bin/", "./cmd/panchd", "./cmd/panchctl", "./cmd/panchbench"], 600)


def demo():
    binaries()
    quiet(["go", "build", "-o", "bin/probe", "./scripts/demo/probe"], 600)
    quiet(["go", "test", "-c", "-o", "bin/history", "./scripts/demo"], 600)


def image():
    # The name alone does not show what is inside, so the label decides.
    want = sources()
    found = subprocess.run(["docker", "image", "inspect", IMAGE, "--format",
                            '{{index .Config.Labels "'+LABEL+'"}}'],
                           capture_output=True, text=True, timeout=30)
    if found.returncode == 0 and found.stdout.strip() == want:
        return
    print(f"Building the image {IMAGE}. This happens once after a change to the code.", flush=True)
    quiet(["docker", "build", "--label", f"{LABEL}={want}", "-t", IMAGE, "."], 1800)


if __name__ == "__main__":
    targets = {"binaries": binaries, "demo": demo, "image": image}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("targets", nargs="+", choices=targets)
    try:
        for name in parser.parse_args().targets:
            targets[name]()
    except RuntimeError as e:
        raise SystemExit(f"build: {e}") from None
