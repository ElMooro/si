"""Build the synthetic fixtures for tests/pro-screens3-page.test.js by running both engines against fake sources.

Every number here is made up (sine waves and trends); nothing is market data.  Run from the repo root:
    python3 tests/fixtures/pro-screens3/make_fixtures.py
"""
import gzip
import json
import math
import os
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
OUT = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(ROOT, "aws/shared")]


class FakeS3:
    def __init__(self, seed=None):
        self.store = dict(seed or {})

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        import io
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body

    def doc(self, key):
        raw = self.store[key]
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)


def load(name):
    src = os.path.join(ROOT, "aws/lambdas", name, "source")
    for m in ("lambda_function", "cm_core", "ef_core"):
        sys.modules.pop(m, None)
    sys.path.insert(0, src)
    import lambda_function as lf
    sys.path.remove(src)
    return lf


def fake_series(sym, start, end):
    k = sum(ord(c) for c in sym)
    d, out, i = date.fromisoformat(start), [], 0
    stop = date.fromisoformat(end)
    while d <= stop:
        if d.weekday() < 5:
            t = (d - date(1990, 1, 1)).days / 365.25
            v = 50 + k % 40 + 8 * math.sin(t * (1 + k % 5) / 3) + t * (k % 7 - 2) * 0.6 + 3 * math.sin(t * 9 + k)
            out.append((d.isoformat(), round(max(1.0, v), 3)))
        d += timedelta(days=1)
        i += 1
    return out


def commodities():
    lf = load("justhodl-commodity-monitor")
    today = date.today().isoformat()
    cot = {"report_date": today, "markets": []}
    for j, (sym, name, group, unit, t) in enumerate(lf.C.UNIVERSE):
        if t and j % 3:
            cot["markets"].append({"t": t, "date": today, "usd": {"oi": 1e9 * (30 - j)}, "g": {"mm": {"pct": (j * 7) % 50 - 20, "p": {"3y": (j * 13) % 101, "10y": 50}, "d4_pct": (j % 5) - 2}}})
    fake = FakeS3({lf.COT: json.dumps(cot).encode()})
    lf.s3 = lambda: fake
    lf.fmp_key = lambda: "test"
    lf.fmp_rows = lambda key, sym, since, to=None: [] if sym == "ALIUSD" else fake_series(sym, max(since, "1990-01-01" if sym < "H" else "2001-03-01"), to or today)
    print(lf.lambda_handler())
    return fake.doc(lf.DOC), fake.doc(lf.HIST)


def forecasts():
    lf = load("justhodl-econ-forecasts")
    sys.path.insert(0, os.path.join(ROOT, "aws/lambdas/justhodl-econ-forecasts/tests"))
    from test_ef_core import make_xlsx
    year = date.today().year
    areas = {"USA": "United States", "CHN": "China", "DEU": "Germany", "IND": "India", "BRA": "Brazil", "JPN": "Japan"}
    groups = {"WEOWORLD": "World", "ADVEC": "Advanced economies", "OEMDC": "Emerging market and developing economies", "EURO": "Euro area"}

    def imf(ind):
        vals = {}
        for i, a in enumerate(list(areas) + list(groups)):
            vals[a] = {str(y): round(2 + i * 0.3 + math.sin(y / 3 + i) * (3 if ind.startswith("NGDP") else 1) + (60 if ind.startswith("GGXW") else 0), 1) for y in range(1980, year + 6)}
        return {"values": {ind: vals}}
    sizes = {"USA": 32000, "CHN": 40000, "IND": 19000, "DEU": 6000, "JPN": 7000, "BRA": 5000}

    def fake_http(url, timeout=60, tries=3):
        if "datamapper" in url:
            tail = url.rsplit("/", 1)[1]
            if tail == "countries":
                return json.dumps({"countries": {k: {"label": v} for k, v in areas.items()}}).encode()
            if tail in ("groups", "regions"):
                return json.dumps({tail: {k: {"label": v} for k, v in groups.items()} if tail == "groups" else {}}).encode()
            if tail == "PPPGDP":
                return json.dumps({"values": {"PPPGDP": {a: {str(year): s} for a, s in sizes.items()}}}).encode()
            return json.dumps(imf(tail)).encode()
        if url.endswith("medianLevel.xlsx"):
            q = [(y, qq) for y in range(1968, year + 1) for qq in (1, 2, 3, 4)]
            return make_xlsx({
                "UNEMP": [["YEAR", "QUARTER", "UNEMPA", "UNEMPB"]] + [[y, qq, 5 + math.sin(y / 4), 5.2 + math.sin(y / 4 + 1)] for y, qq in q],
                "TBOND": [["YEAR", "QUARTER", "TBONDA", "TBONDB"]] + [[y, qq, 4 + math.cos(y / 5), 4.1 + math.cos(y / 5 + 1)] for y, qq in q],
                "CPI10": [["YEAR", "QUARTER", "CPI10"]] + [[y, qq, 2.5 + math.sin(y / 6) * 0.4 if y >= 1991 else "#N/A"] for y, qq in q],
                "RGDP10": [["YEAR", "QUARTER", "RGDP10"]] + [[y, qq, 2.6 + math.cos(y / 7) * 0.3 if y >= 1992 else "#N/A"] for y, qq in q],
                "CPI": [["YEAR", "QUARTER", "CPI6"]] + [[y, qq, 2.4 + math.sin(y / 3) * 0.6] for y, qq in q],
            })
        if url.endswith("prob.xlsx"):
            q = [(y, qq) for y in range(1968, year + 1) for qq in (1, 2, 3, 4)]
            return make_xlsx({"RECESS": [["YEAR", "QUARTER", "RECESS1", "RECESS2"]] + [[y, qq, 15 + 10 * math.sin(y + qq), 18 + 10 * math.sin(y + qq + 1)] for y, qq in q]})
        raise IOError(url)

    def fake_fred(key, sid, **p):
        if p.get("realtime_start"):   # median path at each projection since 2015
            out = []
            for k, rel in enumerate(["%d-%02d-15" % (y, m) for y in range(2015, year + 1) for m in (3, 6, 9, 12)]):
                for ty in range(int(rel[:4]), int(rel[:4]) + 4):
                    out.append({"date": "%d-01-01" % ty, "value": "%.2f" % (2 + math.sin(k / 5) + (ty - int(rel[:4])) * 0.2), "realtime_start": rel})
            return out
        if p.get("frequency") == "a":
            return [{"date": "%d-01-01" % y, "value": "%.2f" % (5 + math.sin(y / 4 + 0.3))} for y in range(1968, year)]
        if sid.endswith("LR"):
            return [{"date": "%d-%02d-15" % (y, m), "value": "%.2f" % (2.5 + 0.1 * math.sin(y + m))} for y in range(2012, year + 1) for m in (3, 6, 9, 12)]
        if sid in ("DFEDTARU", "GDPC1", "UNRATE", "PCEPI", "PCEPILFE"):
            return [{"date": "%d-11-01" % (year - 1), "value": "3.10"}]
        bump = {"RH": 0.6, "RL": -0.6, "CTH": 0.25, "CTL": -0.25}.get(next((s for s in ("CTH", "CTL", "RH", "RL") if sid.endswith(s)), ""), 0)
        return [{"date": "%d-01-01" % y, "value": "%.2f" % (2.5 + bump + (y - year) * 0.1)} for y in range(year, year + 4)]

    fake = FakeS3()
    lf.s3 = lambda: fake
    lf.fred_key = lambda: "test"
    lf.http = fake_http
    lf.fred = fake_fred
    print(lf.lambda_handler())
    return fake.doc(lf.DOC), fake.doc(lf.HIST)


def save(name, obj):
    with open(os.path.join(OUT, name + ".json"), "w") as f:
        json.dump(obj, f, separators=(",", ":"))


if __name__ == "__main__":
    d, h = commodities()
    save("commodity-monitor", d)
    save("commodity-monitor-history", h)
    d, h = forecasts()
    save("econ-forecasts", d)
    save("econ-forecasts-history", h)
