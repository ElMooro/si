"""ops 15710 - wire the blank ECONOMICS watchlist rows whose TradingView value equals a series of the new publishers (reviewed by hand,
ops_15710_picks.json).  Uses ops_10370's own routine: backs the alias map up, adds, reads every row back and takes out what does not answer."""
import importlib.util as iu
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_15710_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
