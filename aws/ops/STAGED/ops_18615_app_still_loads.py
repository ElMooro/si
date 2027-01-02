"""ops 18615 - read-only: after the false download alarm of Dec 31, charts, search and watchlist prices load as the app opens them, on a desktop and a phone screen (the check of ops 17250)."""
from pathlib import Path
import importlib.util
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
spec = importlib.util.spec_from_file_location("ops_17250", next((ROOT / "aws/ops").glob("*/ops_17250_*.py")))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
raise SystemExit(m.main())
