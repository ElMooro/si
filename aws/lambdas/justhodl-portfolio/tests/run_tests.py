"""Runs the portfolio engine's offline checks (Node.js, like the engine itself)."""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
run = subprocess.run(['node', os.path.join(HERE, 'run.js')], capture_output=True, text=True, timeout=280)
print(run.stdout[-6000:])
print(run.stderr[-2000:], file=sys.stderr)
sys.exit(run.returncode)
