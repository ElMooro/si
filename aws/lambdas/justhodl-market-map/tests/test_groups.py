"""Sector and industry funds: share splits, New York dates and the volume of a finished session."""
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


def test_a_fund_split_is_not_a_fall():
    m = load()
    m.jget = lambda *a, **k: {"results": bars(split=250)}
    got = m.poly_closes("ITA")
    assert max(r[1] for r in got) < 131 and abs(got[0][2] - got[-1][2]) < 1 and m.SPLITS["found"][0]["ticker"] == "ITA"


def test_a_bar_stamped_in_the_evening_keeps_its_day():
    m = load()
    m.jget = lambda *a, **k: {"results": [{"t": 1797987600000, "c": 66.57, "v": 1}]}      # 20:00 New York, 22 December
    assert m.poly_closes("MTUM")[0][0] == "2026-12-22"


def test_half_a_session_is_not_compared_with_whole_ones():
    m = load()
    from datetime import datetime, timezone
    rows = [("2026-11-%02d" % (i + 1), 1.0, 100.0) for i in range(30)] + [("2026-12-22", 1.0, 150.0), ("2026-12-23", 1.0, 20.0)]
    assert m.vol_x_20d(rows, datetime(2026, 12, 23, 17, tzinfo=timezone.utc)) == 1.5
    assert m.vol_x_20d(rows, datetime(2026, 12, 23, 22, tzinfo=timezone.utc)) == 0.2
    assert m.vol_x_20d(rows[:10]) is None
