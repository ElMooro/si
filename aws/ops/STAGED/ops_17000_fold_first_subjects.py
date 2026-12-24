#!/usr/bin/env python3
"""ops 17000 - the first twelve subjects with their weak pages folded in, proven live (Khalid 2026-12-24 01:36 UTC: "I think
you should fold all the weak pages with little data and we should consolidate the system"). Reads only."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
import fold_proof

if __name__ == "__main__":
    sys.exit(1 if fold_proof.run("ops_17000_fold_first_subjects", shots=("risk.html", "vix-curve.html", "paper-book.html", "bis-crossborder.html")) else 0)
