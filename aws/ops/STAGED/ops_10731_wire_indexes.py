"""ops 10731 (watchlist task, web search round): wire 10 blank index rows from their publishers (Nasdaq Global Index Watch: OMX Baltic and Helsinki; Euronext): the same index, TradingView gives no value to compare. Earlier note: wire rows whose free source is the same series or equal to
TradingView's value (ops 10723): six NBER macrohistory records on FRED, OTC Markets Group, two AXS venture capital funds and the
iShares Morningstar small-cap ETF on Yahoo. The ops 10370 writer backs the alias map up, writes, reads each row back and drops
rows that do not answer."""
import importlib.util as iu
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_10731_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
