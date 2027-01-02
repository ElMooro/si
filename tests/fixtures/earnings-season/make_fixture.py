"""Builds tests/fixtures/earnings-season/doc.json.gz with the engine's own pure logic (es_build.build) on made-up,
seeded inputs: 120 companies in four sectors, reports every quarter since 1995, a December 2026 report season that has
just begun and prices since 2010. Run: python3 tests/fixtures/earnings-season/make_fixture.py"""
from datetime import date, timedelta
import gzip
import importlib.util
import json
import pathlib
import random

ROOT = pathlib.Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("es_build", ROOT / "aws/lambdas/justhodl-earnings-season/source/es_build.py")
B = importlib.util.module_from_spec(spec)
spec.loader.exec_module(B)

random.seed(20261216)
TODAY = "2026-12-16"
SECTORS = ["Technology", "Financials", "Energy", "Health Care"]
members = {}
for i in range(120):
    t = "T%02d" % i
    members[t] = {"name": "Test Company %d" % i, "sector": SECTORS[i % 4], "mc": round(4e12 / (i + 1), -6)}
changes = [{"date": "2018-06-01", "addedTicker": "T119", "removedTicker": "OLD1"},
           {"date": "2008-03-03", "addedTicker": "T118", "removedTicker": "OLD2"}]
earnings, prices = {}, {}
days = [date(2010, 1, 1) + timedelta(days=k) for k in range(6200)]
days = [d for d in days if d.weekday() < 5 and d.isoformat() < TODAY]
spx, lvl = [], 1000.0
for d in days:
    lvl *= 1 + random.gauss(0.0003, 0.01)
    spx.append([d.isoformat(), round(lvl, 2)])
for t in list(members) + ["OLD1", "OLD2"]:
    rows, e, r = [], 1 + random.random(), 1e9 * (1 + random.random() * 5)
    early = int(t[1:]) % 6 == 0 if t[1:].isdigit() else False
    eday = 10 if t[1:].isdigit() and int(t[1:]) % 12 == 0 else 18      # half report before TODAY, half just after
    for y in range(1995, 2028):
        for m, dd in ((1, 25), (4, 25), (7, 25), (10, 25)):
            ds = "%d-%02d-%02d" % (y, m, dd)
            if early:
                ds = "%d-%02d-%02d" % (y - (m == 1), 12 if m == 1 else m - 1, eday)   # November-quarter reporters
            e *= 1 + random.gauss(0.015, 0.06)
            r *= 1 + random.gauss(0.012, 0.03)
            est_e, est_r = round(e, 2), r
            if ds >= TODAY:
                rows.append({"date": ds, "epsActual": None, "epsEstimated": est_e, "revenueActual": None, "revenueEstimated": round(est_r)})
                continue
            rows.append({"date": ds, "epsActual": round(e * (1 + random.gauss(0.04, 0.06)), 2), "epsEstimated": est_e,
                         "revenueActual": round(r * (1 + random.gauss(0.01, 0.02))), "revenueEstimated": round(est_r)})
    earnings[t] = rows
for t in members:
    px, out = 50 + random.random() * 100, []
    for d in days:
        px *= 1 + random.gauss(0.0004, 0.018)
        out.append([d.isoformat(), round(px, 2)])
    prices[t] = out
upcoming = {}
for t in members:
    nxt = B.upcoming_rows(earnings[t], TODAY)
    if nxt:
        upcoming[t] = {"date": nxt[0]["date"], "eps_e": nxt[0]["ee"], "rev_e": nxt[0]["re"]}
doc = B.build(members, changes, earnings, prices, spx, TODAY, sectors_extra={"OLD1": "Financial Services", "OLD2": "Energy"}, upcoming_cal=upcoming)
soon = sorted((u["date"], t) for t, u in upcoming.items() if u["date"] <= (date.fromisoformat(TODAY) + timedelta(days=21)).isoformat())
rank = {r["t"]: r["rank"] for r in doc["companies"]}
by_day = {}
for ds, t in soon:
    by_day.setdefault(ds, []).append(t)
doc.update({"generated_at": TODAY + "T23:40:00+00:00",
            "source": {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/", "note": "Made-up test data."},
            "coming": [{"date": ds, "n": len(ts), "names": sorted(ts, key=lambda t: rank.get(t, 9999))} for ds, ts in sorted(by_day.items())],
            "coverage": {"members_now": 120, "with_history": 120, "former_members_read": 2, "former_members": 2, "prices": 120, "notes": []}})
out = pathlib.Path(__file__).resolve().parent / "doc.json.gz"
out.write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 9, mtime=0))
print(out, out.stat().st_size, doc["current"], doc["now"]["n"], doc["last"]["n"], len(doc["coming"]))
