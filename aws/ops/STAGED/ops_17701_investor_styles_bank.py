#!/usr/bin/env python3
"""ops 17701 - packs the private test bank of the investor styles (scripts/investor_styles_bank.py): counts only in the report."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))


def main():
    from ops_report import report
    import investor_styles_bank as K
    with report("ops_17701_investor_styles_bank") as r:
        r.log("%s" % K.build(r.log))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("failed", repr(e))
        sys.exit(1)
