"""ops 10729 (watchlist task, read only): the ops 10723 check (candidate read through the symbol directory's own code, beside
TradingView's value) for the candidates in ops_10729_cands.json."""
import importlib.util as iu
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]


def main():
    spec = iu.spec_from_file_location("v23", ROOT / "aws/ops/STAGED/ops_10723_verify_cands.py")
    V = iu.module_from_spec(spec)
    spec.loader.exec_module(V)
    sys.argv = [sys.argv[0], "--cands", "aws/ops/STAGED/ops_10729_cands.json"]
    V.main()


if __name__ == "__main__":
    main()
