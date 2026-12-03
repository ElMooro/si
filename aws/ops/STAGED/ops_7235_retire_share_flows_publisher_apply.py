#!/usr/bin/env python3
"""ops 7235 - APPLY (once): switch off the schedule of the old Share Flows publisher. The procedure, its checks and its
way back are in ops_7234_retire_share_flows_publisher_dry_run.py; this file calls run(dry_run=False). Not to be re-run
as a check."""
from pathlib import Path
import importlib.util
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("retire_7234", str(HERE / "ops_7234_retire_share_flows_publisher_dry_run.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

if __name__ == "__main__":
    sys.exit(mod.run("ops_7235_retire_share_flows_publisher_apply", False))
