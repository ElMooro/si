"""ops 17012 - browser proof of the last nine folded pages (Khalid 2026-12-28 14:15 UTC: "Fold the 9"), desktop and phone, with
every other part of the six pages they joined."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import fold_proof  # noqa: E402

if __name__ == "__main__":
    sys.exit(1 if fold_proof.run("ops_17012_last_nine_proof", homes=["strategist", "live-scorecard", "asset-compass", "share-flows-desk", "portfolio-engine", "proven-tools"],
                   phone_every=1, shots=("calls.html", "digest-trends.html", "compass.html", "portfolio.html", "alpha-atlas.html")) else 0)
