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
    m.fleet_doc = lambda k: {"rows": [["JOF", "2026-12-18", 0.7], ["VPL", "2026-12-18", 9.0], ["X", None]]} if k.endswith("payouts.json") else {"dividends": [{"date": "2026-12-18", "rows": [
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


def test_a_small_fund_outside_the_calendar_page_counts_too():
    m = resolver()
    se = [{"date": "2026-12-17", "value": 10.0}, {"date": "2026-12-18", "value": 9.28}]
    out = m.paid_out("NYSE:JOF", se)
    assert abs((out[-1]["value"] / out[0]["value"] - 1) * 100 + 0.22) < 0.02      # printed as -7.2%


def test_the_calendar_keeps_every_listed_payout_for_45_days():
    import ast
    from datetime import date, timedelta
    src = (ROOT / "aws/lambdas/justhodl-corp-calendar/source/lambda_function.py").read_text(encoding="utf-8")
    fn = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "payouts")
    env = {"timedelta": timedelta}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "payouts", "exec"), env)
    rows = env["payouts"]([["OLD", "2026-10-01", 1.0], ["PIZ", "2026-12-18", 0.4]],
                          [{"symbol": "JOF", "date": "2026-12-21", "dividend": 0.7}, {"symbol": "A.L", "date": "2026-12-21", "dividend": 1},
                           {"symbol": "LATE", "date": "2027-01-10", "dividend": 1}, {"symbol": "NIL", "date": "2026-12-21", "dividend": 0}], date(2026, 12, 22))
    assert rows == [["JOF", "2026-12-21", 0.7], ["PIZ", "2026-12-18", 0.4]]
