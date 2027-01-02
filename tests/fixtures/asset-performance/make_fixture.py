"""Builds the test fixture for tests/asset-performance-page.test.js with the engine's own pure logic
(aws/lambdas/justhodl-asset-performance/source/ap_build.py) over seeded random walks.

The fixture is test input only: it never reaches the site. Run: python3 tests/fixtures/asset-performance/make_fixture.py"""
from datetime import date, timedelta
import gzip
import json
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..", "..")
sys.path.insert(0, os.path.join(ROOT, "aws", "lambdas", "justhodl-asset-performance", "source"))
import ap_build as B  # noqa: E402
import ap_universe as U  # noqa: E402

END = date(2026, 12, 15)


def walk(seed, start, seven_days=False, stop=END):
    rnd = random.Random(seed)
    d, v, out = start, 100.0, []
    while d <= stop:
        if seven_days or d.weekday() < 5:
            v *= 1 + rnd.gauss(0.0003, 0.012)
            out.append((d.isoformat(), round(v, 4)))
        d += timedelta(days=1)
    return out


groups = []
for g in U.GROUPS:
    g = dict(g)
    if g["id"] == "stocks":
        g["rows"] = [(s, s + " Inc", "stock") for s in U.FALLBACK_STOCKS[:12]]
    elif g["id"] == "etfs":
        g["rows"] = [(s, s + " fund", "fund") for s in U.FALLBACK_ETFS[:12]]
    groups.append(g)
series, meta = {}, {}
syms = []
for g in groups:
    for s, _, k in g["rows"]:
        if s in syms:
            continue
        syms.append(s)
        start = date(2015, 1, 1) if k == "coin" else date(1994, 1, 3)
        stop = date(2026, 12, 1) if s == "^N225" else END      # one stale row
        series[s] = walk(sum(map(ord, s)), start, seven_days=(k == "coin"), stop=stop)
for i, s in enumerate(U.FALLBACK_STOCKS[:12]):
    meta[s] = {"cap": 4e12 / (i + 1)}
for i, s in enumerate(U.FALLBACK_ETFS[:12]):
    meta[s] = {"aum": 7e11 / (i + 1)}
spx = series[U.SPX]
sessions = [d for d, _ in spx[-21:]]
assets, gdocs, leaders, hist = B.build(groups, series, meta, spx[-1][0], sessions)
doc = {"engine": "justhodl-asset-performance", "version": "test", "generated_at": "2026-12-15T22:50:00Z", "as_of": spx[-1][0],
       "windows": [{"k": k, "label": lab} for k, lab in U.WINDOWS], "benchmark": U.SPX, "sessions": sessions,
       "groups": gdocs, "assets": assets, "leaders": leaders,
       "coverage": {"symbols": len(syms), "read": len(assets), "left_out": [], "stale": [a["s"] for a in assets if a.get("stale")], "notes": {}},
       "source": {"name": "test fixture", "url": "https://example.invalid/"}, "method": ["Test fixture built from seeded random walks."]}
histdoc = {"engine": "justhodl-asset-performance", "as_of": spx[-1][0], "from": B.HIST_FROM, "rows": hist}
with gzip.open(os.path.join(HERE, "doc.json.gz"), "wt", compresslevel=9) as f:
    json.dump(doc, f, separators=(",", ":"))
with gzip.open(os.path.join(HERE, "history.json.gz"), "wt", compresslevel=9) as f:
    json.dump(histdoc, f, separators=(",", ":"))
print(len(assets), "assets", len(hist), "history rows")
