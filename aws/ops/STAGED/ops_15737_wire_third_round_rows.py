#!/usr/bin/env python3
"""ops 15737 - wire the blank ECONOMICS watchlist rows the third round of publishers answers (reviewed by hand, ops_15737_picks.json) with
ops_10370's own routine: alias map backed up, rows read back, silent ones out."""
import importlib.util as iu
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_15737_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
