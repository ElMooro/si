"""The engine is scripts/spend_backstop.py; its rehearsals live in tests/deployment/test_spend_backstop.py and run here as well."""
from pathlib import Path
import runpy

n = 0
for name, fn in sorted(runpy.run_path(str(Path(__file__).resolve().parents[4] / "tests/deployment/test_spend_backstop.py")).items()):
    if name.startswith("test_") and callable(fn):
        fn()
        n += 1
print("spend-backstop tests passed: %d" % n)
