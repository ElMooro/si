"""ops 10767 (watchlist task): wire Burkina Faso's capacity utilisation row once the symbol service knows BCEAO's library series (ops 10766: some of its instances had not yet seen them); kosovo-style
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
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10765_picks.json"]
    w70.main()


if __name__ == "__main__":
    main()
