#!/usr/bin/env python3
"""ops 17002 - every folded page proven live, part 1 of 4 (Khalid 2026-12-24 01:36 UTC: "fold all the weak pages with little
data and we should consolidate the system"). Reads only."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
import fold_proof

if __name__ == "__main__":
    sys.exit(1 if fold_proof.run("ops_17002_fold_proof_part_1", shard=(0, 4), minutes=45, shots=("vix-curve.html", "paper-book.html", "bis-crossborder.html", "retail-edges.html", "today.html", "sec-filings.html", "bond-desk.html", "dossier.html")) else 0)
