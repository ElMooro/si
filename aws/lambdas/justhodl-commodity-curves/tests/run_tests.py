"""Commodity curves: a year-to-date return starts at the last close of the year before, or is not given."""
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


YEAR = datetime.now(timezone.utc).year
META = {"sym": "GLD", "name": "Gold (SPDR)", "category": "precious"}


def rows(first, n, step=1.0):
    d, out = datetime.fromisoformat(first), []
    for i in range(n):
        out.append({"date": d.date().isoformat(), "close": 100.0 + i * step})
        d += timedelta(days=1)
    return out


def etf(history):
    L.fetch_quote = lambda sym: {"price": history[-1]["close"], "changePercentage": 0.5}
    L.fetch_history_etf = lambda sym, days=400: history
    return L.analyze_etf(META)


def test_a_window_that_starts_in_the_year_gives_none():
    r = etf(rows(f"{YEAR}-01-01", 40))
    assert r["ret_ytd"] is None and r["ret_20d"] is not None


def test_measured_from_the_last_close_of_the_year_before():
    h = rows(f"{YEAR - 1}-12-01", 61)
    base = [x for x in h if x["date"] < f"{YEAR}-01-01"][-1]
    assert base["date"] == f"{YEAR - 1}-12-31" and etf(h)["ret_ytd"] == round((h[-1]["close"] / base["close"] - 1) * 100, 2)
    f = L.analyze_fred("DCOILWTICO", [{"date": x["date"], "value": x["close"]} for x in h], {"name": "WTI", "unit": "u", "category": "energy"})
    assert f["ret_ytd"] == etf(h)["ret_ytd"]


def test_no_day_of_this_year_or_a_gap_at_the_year_end_gives_none():
    assert L.year_end_value(rows(f"{YEAR - 1}-10-01", 60), "close") is None
    assert L.year_end_value([{"date": f"{YEAR - 1}-06-30", "close": 1.0}, {"date": f"{YEAR}-02-01", "close": 2.0}], "close") is None
    assert L.year_end_value([], "close") is None and L._pct(None) == "n/a" and L._pct(1.234) == "+1.23%"


def test_the_history_kept_reaches_the_year_end():
    fresh = load()
    day, hist = datetime(YEAR, 12, 31), []
    while len(hist) < 700:
        if day.weekday() < 5:
            hist.append({"date": day.date().isoformat(), "adjClose": 50.0})
        day -= timedelta(days=1)
    fresh.http_get_json = lambda url, timeout=20: hist
    assert fresh.fetch_history_etf("GLD")[0]["date"] < f"{YEAR - 1}-12-20"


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
