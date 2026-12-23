"""Event study: returns only where there are prices, and the Fed's real turning points."""
import importlib.util
import io
import json
import pathlib
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = pathlib.Path(__file__).resolve().parent
sys.dont_write_bytecode = True


class S3:
    def __init__(self):
        self.docs, self.puts = {}, []

    def get_object(self, Bucket=None, Key=None):
        if Key not in self.docs:
            raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}

    def put_object(self, Bucket=None, Key=None, Body=b"", **_):
        self.puts.append(Key)
        self.docs[Key] = json.loads(Body)


STORE = S3()


def load():
    """The engine's own file with no AWS, no key and no network."""
    fakes = {"boto3": types.SimpleNamespace(client=lambda *a, **k: STORE),
             "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: ""),
             "_fred_shim": types.ModuleType("_fred_shim"), "fmp_bankfirst": types.SimpleNamespace(install=lambda: None),
             "polygon_bankfirst": types.SimpleNamespace(install=lambda: None)}
    kept = {k: sys.modules.get(k) for k in fakes}
    sys.modules.update(fakes)
    try:
        spec = importlib.util.spec_from_file_location("engine_under_test", HERE.parent / "source" / "lambda_function.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for k, v in kept.items():
            sys.modules.pop(k, None) if v is None else sys.modules.__setitem__(k, v)


L = load()


def daily(first, last, value):
    d, end, out = datetime.fromisoformat(first), datetime.fromisoformat(last), {}
    while d <= end:
        out[d.date().isoformat()] = value(d.date().isoformat())
        d += timedelta(days=1)
    return out


def steps(moves):
    """the target as a daily series from [(first day, level), ...]"""
    return lambda day: [v for d, v in moves if d <= day][-1]


OLD = [("1990-01-01", 8.25), ("1990-07-13", 8.0), ("1992-09-04", 3.0), ("1994-02-04", 3.25), ("1995-02-01", 6.0), ("1995-07-06", 5.75),
       ("1996-01-31", 5.25), ("1997-03-25", 5.5), ("1998-09-29", 5.25), ("1999-06-30", 5.0), ("1999-08-24", 5.25), ("2001-01-03", 5.0),
       ("2003-06-25", 1.0), ("2004-06-30", 1.25), ("2006-06-29", 5.25), ("2007-09-18", 4.75), ("2008-10-29", 1.0)]
NEW = [("2008-12-16", 0.25), ("2015-12-17", 0.5), ("2018-12-20", 2.5), ("2019-08-01", 2.25), ("2020-03-16", 0.25), ("2022-03-17", 0.5), ("2023-07-27", 5.5),
       ("2024-09-19", 5.0)]


def test_event_before_the_first_close_has_no_return():
    px = daily("2016-12-23", "2017-12-31", lambda d: 100.0 + int(d[5:7]))
    days = sorted(px)
    idx = {d: i for i, d in enumerate(days)}
    assert L.forward_returns("2000-02-02", days, idx, px, [1, 21]) == {1: None, 21: None}
    assert L.forward_returns("2017-01-31", days, idx, px, [1])[1] is not None
    a = L.aggregate_returns([{"returns": {21: None}}, {"returns": {21: 4.0}}], [21])
    assert a["21d"]["n"] == 1 and a["21d"]["mean_pct"] == 4.0


def test_the_long_record_is_used_and_carried_on():
    bank = {"d": ["1990-01-02", "2026-12-21"], "c": [359.69, 7300.0]}
    got, src = L.spx_closes(bank, {"2016-12-23": 2263.0, "2026-12-21": 7300.0, "2026-12-22": 7316.9})
    assert src == L.SPX_KEY and min(got) == "1990-01-02" and got["2026-12-22"] == 7316.9 and "2016-12-23" not in got
    got, _ = L.spx_closes(bank, {"2026-12-21": 730.0, "2026-12-22": 731.6})       # another scale is never joined on
    assert max(got) == "2026-12-21"
    fred = {"2016-12-23": 2263.0}
    assert L.spx_closes(None, fred) == (fred, "FRED SP500")


def test_fed_turning_points_are_the_real_ones():
    old = daily("1990-01-01", "2008-12-15", steps(OLD))
    target = L.fed_target({"dates": list(old), "values": list(old.values())}, daily("2008-12-16", "2024-12-31", steps(NEW)))
    cuts, hikes = L.detect_turning_points(target)
    assert cuts == ["1995-07-06", "1998-09-29", "2001-01-03", "2007-09-18", "2019-08-01", "2024-09-19"], cuts
    assert hikes == ["1994-02-04", "1997-03-25", "1999-08-24", "2004-06-30", "2015-12-17", "2022-03-17"], hikes


def test_a_whole_run():
    STORE.docs.clear()
    px = daily("1990-01-01", "2024-12-31", lambda d: 300.0 + int(d[:4]) - 1990)
    STORE.docs[L.SPX_KEY] = {"d": list(px), "c": list(px.values())}
    old = daily("1990-01-01", "2008-12-15", steps(OLD))
    STORE.docs[L.OLD_TARGET_KEY] = {"dates": list(old), "values": list(old.values())}
    asked = []
    L.fred_full = lambda sid, start=None: asked.append(sid) or {
        "DFEDTARU": daily("2008-12-16", "2024-12-31", steps(NEW)), "SP500": {k: v for k, v in px.items() if k > "2016-12-23"}}.get(sid, {})
    assert L.lambda_handler()["statusCode"] == 200
    doc = STORE.docs[L.KEY]
    assert doc["price_history_from"] == "1990-01-01" and doc["version"] == L.VERSION and len(asked) == 5
    assert doc["studies"]["fed_first_cut"]["n_events"] == 6 and doc["studies"]["fed_first_hike"]["n_with_forward_data"] == 6


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f()
            print("PASS", n)
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print("FAIL", n, repr(exc))
    print("%d/%d passed" % (len(tests) - failed, len(tests)))
    sys.exit(1 if failed else 0)
