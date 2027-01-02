"""Exchange coin flows: an exchange moving its own coins is not customers buying or selling (Dec 10 2026, 213,000 bitcoin in a day)."""
import importlib.util
import sys
import types
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def load():
    boto = types.ModuleType("boto3")
    boto.client = lambda *a, **k: None
    kept, sys.modules["boto3"] = sys.modules.get("boto3"), boto
    spec = importlib.util.spec_from_file_location("xflows", ROOT / "aws/lambdas/justhodl-crypto-exchange-flows/source/lambda_function.py")
    m = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(m)
    finally:
        if kept is None:
            del sys.modules["boto3"]
        else:
            sys.modules["boto3"] = kept
    return m


def series(jumps, n=400):
    out = {}
    for i in range(n):
        d = (date(2025, 11, 17) + timedelta(days=i)).isoformat()
        net = (3000 if i % 3 else -4000) + jumps.get(n - 1 - i, 0)
        out[d] = {"FlowInExNtv": 40000 + net, "FlowOutExNtv": 40000, "PriceUSD": 50000 + i}
    return out


def test_one_wallet_move_does_not_make_the_month():
    m = load()
    m.cm_series = lambda a, f: series({5: -213000})
    r = m.build("btc")
    assert abs(r["cum_30d"]) < 40000 and r["cum_30d_pctile"] is not None
    assert [x["coins"] < -200000 for x in r["own_wallet_moves_30d"]] == [True]


def test_many_moves_leave_the_month_unranked():
    m = load()
    m.cm_series = lambda a, f: series({1: -144000, 9: 88000, 10: -193000, 11: -213000})
    r = m.build("btc")
    assert r["cum_30d_pctile"] is None and r["regime"].startswith("NOT READABLE") and len(r["own_wallet_moves_30d"]) == 4


def test_ordinary_months_keep_their_rank():
    m = load()
    m.cm_series = lambda a, f: series({})
    r = m.build("btc")
    assert r["own_wallet_moves_total"] == 0 and r["regime"]
