#!/usr/bin/env python3
"""justhodl-us-cycle: dependency-free checks with every source stubbed (no network, no AWS)."""
import json
import math
import sys
import types
import urllib.request
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
for m in ("_fred_shim", "polygon_bankfirst", "fmp_bankfirst"):
    mod = types.ModuleType(m)
    mod.install = lambda *a, **k: None
    sys.modules[m] = mod
ms = types.ModuleType("managed_secret")
ms.managed_secret = lambda *a, **k: "test"
sys.modules["managed_secret"] = ms
PUTS = {}


class _S3:
    def put_object(self, **k):
        PUTS[k["Key"]] = json.loads(k["Body"])


bm = types.ModuleType("boto3")
bm.client = lambda *a, **k: _S3()
bm.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: types.SimpleNamespace(put_item=lambda **kw: None))
sys.modules["boto3"] = bm

import lambda_function as L  # noqa: E402

TODAY = date.today()


def series(start, step, n, f, end=None):
    d0 = date.fromisoformat(start)
    out = [((d0 + timedelta(days=step * i)).isoformat(), f(i)) for i in range(n)]
    stop = (end or TODAY).isoformat()
    return [x for x in out if x[0] <= stop]


FRED = {
    "SAHMREALTIME": series("1970-01-01", 30.4, 700, lambda i: 0.1),
    "DRTSCILM": series("1990-01-01", 91.3, 160, lambda i: 5.0),
    "DRTSCIS": series("1990-01-01", 91.3, 160, lambda i: 4.0),
    "ICSA": series("1990-01-06", 7, 2000, lambda i: 300000 + 1000 * math.sin(i / 30)),
    "JTSQUR": series("2000-12-01", 30.4, 320, lambda i: 2.1),
    "THREEFYTP10": series("1990-01-02", 1, 14000, lambda i: 0.5),
    "DFII10": series("2003-01-02", 1, 9000, lambda i: 1.9),
    "T5YIFR": series("2003-01-02", 1, 9000, lambda i: 2.2),
    "NCBEILQ027S": series("1990-01-01", 91.3, 160, lambda i: 30000000 + i * 300000),
    "GDP": series("1990-01-01", 91.3, 160, lambda i: 10000 + i * 100),
    "BOGZ1FL663067003Q": series("1995-01-01", 91.3, 140, lambda i: 300000 + i * 3000),
}
L.fred = lambda sid, start="1990-01-01": [x for x in FRED.get(sid, []) if x[0] >= start]
L.poly_closes = lambda t, days=420: series(str(TODAY - timedelta(days=400)), 1, 401, lambda i: 100 + i * (0.1 if t == "SPY" else 0.05))
ASKED = []


def fake_open(u, timeout=0):
    ASKED.append(u)
    sym = "HG" if "HGUSD" in u else "GC"
    rows = [{"date": d, "close": (4 if sym == "HG" else 1800) + (i % 7) / 10} for i, (d, _) in
            enumerate(series("1996-01-02", 1, 12000, lambda i: 0))]
    return types.SimpleNamespace(read=lambda: json.dumps(rows).encode())


urllib.request.urlopen = fake_open


def test_monthly_keeps_last_point_of_each_month():
    m = L.monthly([("2020-01-31", 2), ("2020-01-05", 1), ("2020-02-03", 3)])
    assert m == [("2020-01-31", 2), ("2020-02-03", 3)], m


def test_run_writes_charts_back_to_1996_and_health():
    L.lambda_handler()
    d = PUTS[L.OUT_KEY]
    assert d["version"] == "1.1.0"
    want = {"sahm", "sloos", "claims", "quits", "copper_gold", "term_premium", "real_10y", "infl_5y5y", "buffett", "margin_debt"}
    assert want <= set(d["charts"]), sorted(d["charts"])
    for k, c in d["charts"].items():
        p = c["points"]
        assert [x[0] for x in p] == sorted(x[0] for x in p), k
        assert len({x[0][:7] for x in p}) == len(p), k
        assert "unit" in c and c.get("start"), k
    for k in ("sahm", "sloos", "claims", "copper_gold", "term_premium", "buffett", "margin_debt"):
        assert d["charts"][k]["points"][0][0] <= "1996-01-31", (k, d["charts"][k]["points"][0])
    assert any("from=1996-01-01" in u for u in ASKED), ASKED[:2]
    h = d["data_health"]
    assert h["pillars"] == len(d["pillars"]) and h["fresh"] + len(h["stale"]) == h["pillars"]
    for k, p in d["pillars"].items():
        assert "age_days" in p and "stale" in p, k
    assert d["pillars"]["sahm"]["stale"] is False
    assert d["pillars"]["sloos"]["as_of"] >= (TODAY - timedelta(days=100)).isoformat()


def test_stale_pillar_is_flagged():
    old = FRED["JTSQUR"]
    FRED["JTSQUR"] = series("2000-12-01", 30.4, 120, lambda i: 2.1)
    try:
        L.lambda_handler()
        d = PUTS[L.OUT_KEY]
        assert d["pillars"]["quits"]["stale"] is True
        assert "quits" in d["data_health"]["stale"]
    finally:
        FRED["JTSQUR"] = old


if __name__ == "__main__":
    n = 0
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            n += 1
    print("%d tests passed" % n)
