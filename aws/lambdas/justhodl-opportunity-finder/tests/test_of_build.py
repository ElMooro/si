"""pytest entry: runs the pure module's tests (tests/run_tests.py) and a local engine run on fake inputs."""
import gzip
import json
import math
import os
import random
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, HERE)

import run_tests as T  # noqa: E402


def test_pure_module():
    for name in sorted(n for n in dir(T) if n.startswith("t_")):
        getattr(T, name)()


def _walk(seed, n=7000, start="1993-01-04", drift=0.0003, vol=0.012):
    import datetime as dt
    r = random.Random(seed)
    d = dt.date.fromisoformat(start)
    px, out = 100.0, []
    while len(out) < n:
        if d.weekday() < 5:
            px *= math.exp(drift + vol * r.gauss(0, 1))
            out.append([d.isoformat(), round(px, 4)])
        d += dt.timedelta(days=1)
    return out


def run_local(monkeypatch):
    """runs the engine on fake inputs; returns {key: document written}."""
    import lambda_function as L
    store = {}
    groups = [{"id": "key", "name": "Key assets", "rows": [["^GSPC", "S&P 500", "index"], ["GCUSD", "Gold", "metal"],
                                                           ["TLT", "Treasuries 20+ years (fund)", "fund"]]},
              {"id": "fx", "name": "Currencies", "rows": [["USDJPY", "Japanese yen", "fx"]]}]
    store[L.AP_DOC] = {"groups": groups, "assets": []}
    for i, s in enumerate(["^GSPC", "GCUSD", "TLT", "USDJPY"]):
        store[L.AP_BANK % L.urllib.parse.quote(s, safe="")] = {"sym": s, "rows": _walk(i + 1), "src": "fmp"}
    wk = _walk(9)[::5]                               # the real reads history is columnar (weeks + cols)
    store["data/smart-money-reads/history.json"] = {"weeks": [d for d, _ in wk],
                                                    "cols": {"mood": [50 + 30 * math.sin(k / 20.0) for k in range(len(wk))]}}
    store["data/equity-risk-premium.json"] = {      # justhodl-damodaran's shape: yearly FCFE premium + monthly sheet
        "annual": {"cols": [{"key": "year", "label": "Year"}, {"key": "t_bond_rate", "label": "T.Bond Rate"},
                            {"key": "implied_premium_fcfe", "label": "Implied Premium (FCFE)"}],
                   "rows": [[y, 0.05, 0.03 + 0.01 * math.sin(y)] for y in range(1960, 2008)]},
        "monthly": {"cols": [{"key": "date"}, {"key": "s_and_p_500"}, {"key": "erp_t12m"}],
                    "measure_columns": {"cash_yield": "erp_t12m"},
                    "rows": [["%04d-%02d-01" % (2008 + (m + 8) // 12, (m + 8) % 12 + 1), 1000 + m, 0.045 + 0.005 * math.cos(m / 7.0)]
                             for m in range(0, 220)]}}
    monkeypatch.setattr(L, "get_json", lambda k, default=None: store.get(k, default))
    puts = {}
    monkeypatch.setattr(L, "put_json", lambda k, doc, cache=None, gz=False: puts.setdefault(k, doc) and len(json.dumps(doc)))
    monkeypatch.setattr(L, "yahoo_daily", lambda s, adjusted=True: [(d, abs(c) / 5 + 10) for d, c in _walk(hash(s) % 50)])
    monkeypatch.setattr(L, "fred", lambda sid, key, log: [(d, 2 + (c % 3)) for d, c in _walk(len(sid))[::5]])
    monkeypatch.setattr(L, "fred_key", lambda: "")
    monkeypatch.setattr(L, "read_cot", lambda cache, log: {})
    out = L.lambda_handler({})
    return L, out, puts


def test_engine_local(monkeypatch):
    L, out, puts = run_local(monkeypatch)
    assert out["ok"] and out["scored"] == 4
    doc = puts[L.DOCUMENT]
    assert doc["rows"][0]["s"] == "^GSPC"
    assert [m["id"] for m in doc["methods"]][0] == "cheap_opt"
    sig = puts[L.SIGNALS]
    assert all(set(("s", "px", "stop", "target", "p_target", "methods")) <= set(r) for r in sig["rows"])
    assert sig["rows"][0]["stop"] < sig["rows"][0]["px"] < sig["rows"][0]["target"]
    json.dumps(puts[L.CACHE])                       # the private cache (with fitted models) stores as JSON
    assert doc["coverage"]["side"]["mood"] >= 1      # equity assets read the mood history
    assert doc["coverage"]["side"]["carry"] >= 1     # TLT and the yen get carry
    assert doc["coverage"]["side"]["val"] >= 1     # the S&P 500 reads the premium history
    assert doc["rows"][0]["f"]["val_rk"] is not None       # ...and ranks it
    hist = puts[L.HISTORY]["months"]
    assert hist[0]["m"] >= "1996-01"


def test_file_name_is_plain():
    import lambda_function as L
    assert L.file_name("^GSPC") == "_GSPC"
    assert L.file_name("BRK-B") == "BRK-B"
    assert L.file_name("EURUSD=X") == "EURUSD_X"
