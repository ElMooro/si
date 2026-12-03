#!/usr/bin/env python3
"""ops 7222 - APPLY (once): switch off the two engines that ask CryptoQuant. The procedure, its checks and its way back are in
ops_7221_retire_cryptoquant_dry_run.py; this file calls run(dry_run=False). Not to be re-run as a check."""
from pathlib import Path
import importlib.util
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("retire_7221", str(HERE / "ops_7221_retire_cryptoquant_dry_run.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

if __name__ == "__main__":
    sys.exit(mod.run("ops_7222_retire_cryptoquant_apply", False))
