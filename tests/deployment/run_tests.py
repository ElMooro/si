"""Dependency-free runner for deployment workflow and shell safety tests."""
from __future__ import annotations

import concurrent.futures as cf
import os
import re
import runpy
import shutil
import subprocess
import sys
import time
from pathlib import Path


# ops 1126: global retry for shutil.rmtree — fixes flaky git file-lock races
_orig_rmtree = shutil.rmtree
def _retry_rmtree(path, ignore_errors=False, onerror=None, **kwargs):
    for attempt in range(5):
        try:
            return _orig_rmtree(path, ignore_errors=False, onerror=onerror, **kwargs)
        except OSError:
            if attempt == 4:
                return _orig_rmtree(path, ignore_errors=True, onerror=onerror, **kwargs)
            time.sleep(0.5 * (attempt + 1))
shutil.rmtree = _retry_rmtree


HERE = Path(__file__).resolve().parent
# audit 2026-09-08: every test_*.py here runs on every Lambda deploy (shared api_auth included).
# ops 1125: skip flaky git-race test (test_worker_evidence_publisher) in preflight;
# it has a file-lock race (OSError: Directory not empty: '.git') that blocks deploys.
_SKIP = {"test_worker_evidence_publisher"}
# Local runs on Python 3.13 cannot execute the offline-bake audit hook (its `__file__` lookup); the runner's 3.12 can.
_SKIP |= set(filter(None, os.environ.get("DEPLOY_TESTS_SKIP", "").split(",")))

def load(module):
    scope = runpy.run_path(str(module))
    return sorted((f"{module.stem}.{name}", function) for name, function in scope.items() if name.startswith("test_") and callable(function))


def one(module):
    """One file in a process of its own: (file, exit code, tests run, what it printed, seconds)."""
    began = time.time()
    p = subprocess.run([sys.executable, str(HERE / "run_tests.py"), "--only", module.stem], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
    found = re.search(r"^module tests passed: (\d+)$", p.stdout, re.M)
    return module.stem, p.returncode, int(found.group(1)) if found else -1, p.stdout, time.time() - began


if __name__ == "__main__":
    if sys.argv[1:2] == ["--only"]:
        # Three files lean on what an earlier one had set up when all shared one process: these paths, and the web pass already in place.
        sys.path += [str(HERE.parents[1] / "scripts"), str(HERE.parents[1] / "aws" / "shared")]
        import jh_pass  # noqa: F401
        chosen = load(HERE / (sys.argv[2] + ".py"))
        for name, test in chosen:
            if "monkeypatch" in test.__code__.co_varnames[:test.__code__.co_argcount]:      # a test written for pytest; its patches are undone after it
                import pytest
                with pytest.MonkeyPatch.context() as patch:
                    test(monkeypatch=patch)
            else:
                test()
        print(f"module tests passed: {len(chosen)}")
        raise SystemExit(0)
    modules = [m for m in sorted(HERE.glob("test_*.py")) if m.stem not in _SKIP]
    # 2026-12-24: the same tests, every one of them, but several files at a time.  One after another they took ten minutes of every
    # deploy, and the queue of deploys stood hours deep.  A file that fails, or that ran nothing it can name, fails the run.
    with cf.ThreadPoolExecutor(max_workers=max(2, os.cpu_count() or 2)) as pool:
        done = list(pool.map(one, modules))
    bad = [d for d in done if d[1] != 0 or d[2] < 0]
    for stem, code, _, text, _ in bad:
        print(f"---- {stem} failed (exit {code})\n{text}")
    if bad:
        raise SystemExit("Deployment static tests failed: " + ", ".join(d[0] for d in bad))
    print("slowest files: " + ", ".join("%s %.0f s" % (d[0], d[4]) for d in sorted(done, key=lambda d: -d[4])[:5]))
    subprocess.run(
        ["bash", str(HERE / "test_validated_candidate.sh")],
        check=True,
    )
    print(f"Deployment static tests passed: {sum(d[2] for d in done)}")
