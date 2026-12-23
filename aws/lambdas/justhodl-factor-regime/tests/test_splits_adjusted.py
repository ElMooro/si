"""Closes stored before a share split are put on today's share count (MTUM, 4 for 1, 2026-11-05)."""
import json, pathlib, sys, types

ROOT = pathlib.Path(__file__).resolve().parents[4]
SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
sys.path[:0] = [str(ROOT / "aws/shared")]


def load(calendar=None):
    """The engine with no AWS and no network."""
    names = ("boto3", "managed_secret", "polygon_bankfirst", "fmp_bankfirst", "signals_emit")
    kept = {n: sys.modules.get(n) for n in names}
    body = json.dumps(calendar or {}).encode()
    client = types.SimpleNamespace(get_object=lambda **k: {"Body": types.SimpleNamespace(read=lambda: body)},
                                   put_object=lambda **k: None)
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda *a, **k: client
    boto3.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: None)
    ms = types.ModuleType("managed_secret")
    ms.managed_secret = lambda *a, **k: "test"
    shim = types.ModuleType("shim")
    shim.install = lambda: None
    shim.log_signal = lambda *a, **k: True
    sys.modules.update(boto3=boto3, managed_secret=ms, polygon_bankfirst=shim, fmp_bankfirst=shim, signals_emit=shim)
    try:
        ns = types.ModuleType("engine")
        ns.__file__ = str(SRC)
        exec(compile(SRC.read_text(encoding="utf-8"), str(SRC), "exec"), ns.__dict__)
        return ns
    finally:
        for n, m in kept.items():
            if m is None:
                sys.modules.pop(n, None)
            else:
                sys.modules[n] = m


CAL = {"since": "2026-08-29", "banked_at": "2026-12-22",
       "splits": [{"ticker": "MTUM", "execution_date": "2026-11-05", "split_from": 1.0, "split_to": 4.0}]}


def bars(n=300, split=None, start=1764565200000):
    """n daily bars that rise slowly; before `split` (an index) the old share count, four times the price."""
    day = 86400000
    return [{"t": start + i * day, "c": (100 + i / 10) * (4 if split and i < split else 1),
             "v": 1000 / (4 if split and i < split else 1)} for i in range(n)]


def test_a_split_is_not_a_fall():
    m, found = load(CAL), []
    m._http = lambda url: {"results": bars(split=250)}
    c = m.polygon_daily("MTUM", recorded=None, splits=found)
    assert len(found) == 1 and abs(c[0] - 100) < .01 and max(c) < 131
    m._http = lambda url: {"results": bars()}
    row = m.pair_row("MTUM", "SPY", "MOMENTUM_FACTOR", 0, "", {"MTUM": c, "SPY": m.polygon_daily("SPY")})
    assert abs(row["slope_63d_pct"]) < 0.1, row


def test_a_clean_series_is_untouched():
    m, found = load(), []
    m._http = lambda url: {"results": bars()}
    assert m.polygon_daily("SPY", splits=found) == [b["c"] for b in bars()] and not found
    m._http = lambda url: None
    assert m.polygon_daily("SPY") == []
