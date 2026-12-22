#!/usr/bin/env python3
"""ops 14834 - does TradingView's chart feed answer again? The held engine's own connection, asked for four symbols. Writes nothing."""
from pathlib import Path
import importlib.util
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws/lambdas/justhodl-tv-bars/source")]
from ops_report import report  # noqa: E402


def main():
    spec = importlib.util.spec_from_file_location("tv_bars_engine", ROOT / "aws/lambdas/justhodl-tv-bars/source/lambda_function.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    with report("ops_14834_tradingview_answers") as r:
        r.heading("ops 14834 - does TradingView's feed answer")
        token, cookie = m._session()
        r.log("a saved session is there: %s" % bool(cookie))
        ok = 0
        for s in ("NASDAQ:AAPL", "TVC:DXY", "ECONOMICS:USCCPI", "NYSE:CPA"):
            try:
                b = m.pull(s, token, cookie or "", countback=50, budget=12)
                ok += bool(b)
                r.log("%s: %d bars, last %s" % (s, len(b), b[-1][:1] if b else None))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s: %s" % (s, type(e).__name__, str(e)[:200]))
        r.log("answered: %d of 4" % ok)
    return 0


if __name__ == "__main__":
    sys.exit(main())
