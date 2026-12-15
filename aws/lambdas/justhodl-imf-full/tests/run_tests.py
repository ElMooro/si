"""Runs the justhodl-imf-full harnesses (v1.0 contract + v1.1 bounded pulls). Exit 0 = all green."""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
HERE = Path(__file__).resolve().parent
env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(ROOT / "aws" / "shared"), os.environ.get("PYTHONPATH", "")]))
bad = 0
for h in ("harness_v100.py", "harness_v110.py"):
    p = subprocess.run([sys.executable, str(HERE / h)], cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=300)
    tail = (p.stdout.strip().splitlines() or ["(no output)"])[-1]
    print("%s: %s" % (h, tail))
    if p.returncode:
        print(p.stdout[-3000:], p.stderr[-3000:])
        bad += 1
sys.exit(1 if bad else 0)
