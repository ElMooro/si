"""Pairs: splits, missing prices from the bank, days matched, and no trade between two names that are not tied."""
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


def days(cs, start=0):
    import datetime as D
    return [((D.date(2026, 1, 1) + D.timedelta(i + start)).isoformat(), c) for i, c in enumerate(cs)]


def test_a_split_leaves_the_ratio_alone():
    m = load()
    class R:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return json.dumps({"results": bars(split=250)}).encode()
    m.urllib.request = types.SimpleNamespace(urlopen=lambda *a, **k: R())
    got = m.fetch_polygon_closes("MTUM")
    assert len(got) == 300 and max(c for _, c in got) < 131


def test_the_bank_answers_when_the_provider_does_not():
    m = load()
    def no(*a, **k): raise OSError("429")
    m.urllib.request = types.SimpleNamespace(urlopen=no)
    m.banked_closes = lambda t, start: [(d, c, 1) for d, c in days(range(100, 200))]
    assert len(m.fetch_polygon_closes("V")) == 100


def test_days_are_matched_and_an_untied_pair_is_no_trade():
    m = load()
    a, b = [100 + i for i in range(200)], [300 - i for i in range(200)]
    r = m.analyze_pair("x", "A", "B", "c", {"A": days(a), "B": days(b)[:-1]})
    assert r["n_obs"] == 199 and r["price_a"] == a[-2]
    wide = m.analyze_pair("x", "A", "B", "c", {"A": days(a[:-1] + [500]), "B": days(b)})
    assert wide["abs_z"] >= 2 and wide["correlation_252d"] < 0 and wide["state"] == "NOT_TIED" and wide["trade"] is None and wide["rr_estimate"] is None
    tied = m.analyze_pair("x", "A", "B", "c", {"A": days(a[:-1] + [500]), "B": days(a)})
    assert tied["state"] in ("EXTREME", "EXTENDED") and tied["trade"] == "SHORT A / LONG B"
