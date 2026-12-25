import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import build
from cluster import quiet


class Builds(unittest.TestCase):
    def test_sources_follow_the_docker_context(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            for name, text in {".dockerignore": "**\n!go.mod\n!cmd/**\n", "Dockerfile": "FROM x", "go.mod": "a",
                               "cmd/panchd/main.go": "b", "README.md": "c"}.items():
                (root/name).parent.mkdir(parents=True, exist_ok=True)
                (root/name).write_text(text)
            seen = {build.sources(root)}
            (root/"README.md").write_text("changed")
            self.assertEqual({build.sources(root)}, seen, "a file outside the image counts")
            for name in ("cmd/panchd/main.go", "go.mod", "Dockerfile", "cmd/new.go"):
                (root/name).write_text("changed")
                self.assertNotIn(build.sources(root), seen, f"{name} does not count")
                seen.add(build.sources(root))

    def test_image_is_reused_only_for_the_same_sources(self):
        # The last two: an image of that name from elsewhere, and no image.
        for label, code, builds in ((build.sources(), 0, 0), ("other", 0, 1), ("<no value>", 0, 1), ("", 1, 1)):
            with patch.object(build.subprocess, "run", return_value=Mock(returncode=code, stdout=label+"\n")), \
                    patch.object(build, "quiet") as run, contextlib.redirect_stdout(io.StringIO()):
                build.image()
            self.assertEqual(run.call_count, builds, label)
            if builds:
                self.assertIn(f"{build.LABEL}={build.sources()}", run.call_args.args[0])
                self.assertIn(build.IMAGE, run.call_args.args[0])

    def test_output_appears_only_on_failure(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            quiet([sys.executable, "-c", "print('sixty lines')"], 30)
        self.assertEqual(out.getvalue(), "")
        for code, timeout, why in (("import sys; print('the reason', flush=True); sys.exit(3)", 30, "exit code 3"),
                                   ("import time; print('the reason', flush=True); time.sleep(60)", 1, "no end after 1 s")):
            out = io.StringIO()
            with contextlib.redirect_stdout(out), self.assertRaisesRegex(RuntimeError, why):
                quiet([sys.executable, "-c", code], timeout)
            self.assertIn("the reason", out.getvalue())

    def test_make_prints_no_build_commands(self):
        for target in ("demo-4", "up"):
            plan = subprocess.run(["make", "-n", target, "MODE=compose"], cwd=build.ROOT, capture_output=True, text=True, check=True).stdout
            self.assertNotRegex(plan, r"(?m)^(go|docker) ", f"make {target} builds outside scripts/build.py")
            self.assertRegex(plan, r"scripts/build\.py \w+ image")
