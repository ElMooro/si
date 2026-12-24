#!/usr/bin/env python3
"""ops 17009 - every folded page proven live on a desktop (Khalid 2026-12-24 01:36 UTC: "fold all the weak pages with little
data and we should consolidate the system"). Five side by side, reads only."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
import fold_proof

if __name__ == "__main__":
    sys.exit(1 if fold_proof.run("ops_17009_fold_proof_desktop", screens=("desktop",), phone_every=1, minutes=40, shots=("vix-curve.html", "paper-book.html", "bis-crossborder.html", "retail-edges.html", "fx-research.html", "today.html", "sec-filings.html", "bond-desk.html", "dossier.html")) else 0)
