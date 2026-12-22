"""A fund that goes ex-dividend has not fallen (alarm boards, Dec 18 2026)."""
import importlib
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def resolver():
    boto = types.ModuleType("boto3")
    boto.client = lambda *a, **k: None
    kept, sys.modules["boto3"] = sys.modules.get("boto3"), boto
    before = sys.modules.pop("blackswan_resolver", None)
    sys.path.insert(0, str(ROOT / "aws/shared"))
    try:
        m = importlib.import_module("blackswan_resolver")
    finally:
        sys.modules.pop("blackswan_resolver", None)
        for name, mod in (("boto3", kept), ("blackswan_resolver", before)):
            if mod is not None:
                sys.modules[name] = mod
            else:
                sys.modules.pop(name, None)
    m.fleet_doc = lambda k: {"dividends": [{"date": "2026-12-18", "rows": [
        {"t": "VPL", "ex": "2026-12-18", "amt": 3.0371}, {"t": "BAD", "ex": "2026-12-18", "amt": None}]}]}
    m._HELD.clear()
    return m


def test_payout_is_added_back_and_the_last_close_stays():
    m = resolver()
    se = [{"date": "2026-12-16", "value": 99.80}, {"date": "2026-12-17", "value": 102.76}, {"date": "2026-12-18", "value": 99.31}]
    out = m.paid_out("AMEX:VPL", se)
    assert out[-1]["value"] == 99.31
    assert abs((out[-1]["value"] / out[-2]["value"] - 1) * 100 + 0.42) < 0.02      # printed as -3.36%
    assert abs(out[1]["value"] / out[0]["value"] - 102.76 / 99.80) < 1e-9          # earlier days keep their moves
    assert se[1]["value"] == 102.76


def test_everything_else_is_left_alone():
    m = resolver()
    se = [{"date": "2026-12-17", "value": 5.0}, {"date": "2026-12-18", "value": 4.0}]
    for s in ("FRED:VPL", "AMEX:SPY", "AMEX:VPL-AMEX:SPY", "CRYPTO:BTCUSD"):
        assert m.paid_out(s, se) is se
    assert m.paid_out("AMEX:VPL", None) is None
