import os, sys, pathlib
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
R = pathlib.Path(__file__).resolve().parents[4]
sys.path[:0] = [str(R / "aws/lambdas/justhodl-tv-watchlist-tracker/source"), str(R / "aws/shared")]
import lambda_function as L


def test_spy_is_always_priced():
    m = {"a": {"symbols": ["A%s%s" % (chr(65 + i), chr(65 + j)) for i in range(26) for j in range(26)] + ["ZM"]}}
    u = L.pick_symbols(m)
    assert u[0] == "SPY" and len(u) == L.MAX_SYMBOLS and len(set(u)) == len(u)
    assert "ZM" in L.pick_symbols({"a": {"symbols": ["ZM", "SPY"]}})


def test_only_us_listings():
    assert L.bare("NASDAQ:AAPL") == "AAPL" and L.bare("NYSE:BRK.B") == "BRK.B" and L.bare("MSFT") == "MSFT"
    for x in ("ECONOMICS:CABR", "LSE:BUYB", "TVC:DXY", "SSE:931802", "CRYPTOCAP:ETH.D"):
        assert L.bare(x) is None
