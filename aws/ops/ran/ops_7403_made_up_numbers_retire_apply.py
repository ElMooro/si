#!/usr/bin/env python3
"""ops 7403 - APPLY ops 7402: back up and hold google-trends-agent, ecb-data-daily-updater and ofrapi at reserved
concurrency 0 under the spend governor's CAP (manual release only). Khalid, 2026-12-11: "Fix the next three".
The whole procedure and its checks live in ops_7402_made_up_numbers_retire_dry_run.py."""
from pathlib import Path
import importlib.util
import sys

HERE = Path(__file__).resolve().parent
_src = next(p for p in (HERE / "ops_7402_made_up_numbers_retire_dry_run.py", HERE.parent / "ran" / "ops_7402_made_up_numbers_retire_dry_run.py") if p.exists())
_spec = importlib.util.spec_from_file_location("ops7402", _src)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)

if __name__ == "__main__":
    sys.exit(_m.run("ops_7403_made_up_numbers_retire_apply", False))
