"""A fund the provider does not give is read from the site's own bank; with nothing at all there is no verdict."""
import importlib.util
import json
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import types
from unittest.mock import patch
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def run(live, bank):
    puts = {}
    class S3:
        def put_object(self, Key, Body, **k): puts[Key] = json.loads(Body)
    boto = types.ModuleType("boto3"); boto.client = lambda *a, **k: S3()
    sec = types.ModuleType("managed_secret"); sec.managed_secret = lambda *a, **k: "x"
    shim = types.ModuleType("polygon_bankfirst"); shim.install = lambda: None
    shim.bars = lambda t, start=None, complete_only=True, **k: [{"t": a, "c": b} for a, b in bank.get(t, [])]
    with patch.dict(sys.modules, {"boto3": boto, "managed_secret": sec, "polygon_bankfirst": shim}):
        spec = importlib.util.spec_from_file_location("corr_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        mod.polygon_bars = lambda t, days=300: live.get(t, [])
        mod.lambda_handler()
    return puts["data/correlation-surface.json"]


def series(sign, hour, age=0):
    """Weekday sessions; `hour` UTC of the stamp (5 = New York midnight; 25 = 20:00 New York, next day in UTC)."""
    day0 = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=2 + age)
    out, p = [], 100.0
    for i in range(420, -1, -1):
        d = day0 - timedelta(days=i)
        if d.weekday() > 4: continue
        p *= math.exp(sign * 0.01 * math.sin(d.toordinal() * 1.7))
        out.append((int((d + timedelta(hours=hour)).timestamp() * 1000), p))
    return out


def test_blank_fund_comes_from_the_bank_on_the_same_session_dates():
    out = run({"SPY": series(1, 5)}, {"TLT": series(-1, 25)})
    first = out["headline_pairs"][0]
    assert (first["ticker_a"], first["ticker_b"]) == ("SPY", "TLT")
    assert first["corr_30d"] == first["corr_90d"] == first["corr_252d"] == -1.0
    assert list(out["bars_from_own_bank"]) == ["TLT"]


def test_old_bank_is_refused_and_nothing_is_no_reading():
    out = run({}, {"TLT": series(1, 5, age=30)})
    assert out["macro_regime"] == "NO_READING" and out["avg_30d_abs_correlation"] is None and out["bars_from_own_bank"] == {}
