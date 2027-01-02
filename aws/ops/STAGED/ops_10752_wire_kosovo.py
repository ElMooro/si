"""ops 10752 (watchlist task): wire the one row the national-stats search found equal to TradingView (ops 10749), Kosovo's monthly trade
balance, with ops_10370's own routine: alias map backed up, the row read back, a silent one taken out."""
import importlib.util as iu
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    w70 = iu.module_from_spec(spec)
    spec.loader.exec_module(w70)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10752_picks.json"]
    w70.main()


if __name__ == "__main__":
    main()
