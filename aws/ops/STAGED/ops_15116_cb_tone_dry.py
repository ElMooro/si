"""Read only: the central bank tone scorer on three years of BIS speeches and the BIS policy rate file; counts, placements, tones. No text printed, nothing written."""
from pathlib import Path
import json
import sys
import time
from collections import Counter, defaultdict
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-cb-tone" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402
import ct_build as B  # noqa: E402

with report("ops_15116_cb_tone_dry") as r:
    allsp = []
    for y in (2007, 2008, 2022, 2026):
        t0 = time.time()
        rows = L.year_rows(y)
        sp = B.score_rows(rows)
        allsp += sp
        c = Counter(s["b"] for s in sp)
        r.log("%d: %d speeches in %.0fs, scored %d, unplaced %d; banks %s" % (y, len(sp), time.time() - t0, sum(1 for s in sp if s["s"] is not None), c[None], c.most_common(25)))
        un = [s for s in sp if not s["b"]][:12]
        for s in un:
            r.log("   unplaced: %s | %s" % (s["t"][:90], s["a"]))
        m = defaultdict(list)
        for s in sp:
            if s["s"] is not None and s["b"]:
                m[s["b"]].append(s["s"])
        r.log("   mean tone %s" % sorted(((b, round(sum(v) / len(v), 2), len(v)) for b, v in m.items() if len(v) >= 5), key=lambda x: -x[1]))
        hv = [s["h"] + s["v"] for s in sp]
        r.log("   phrases per speech: median %s, under 5: %d" % (sorted(hv)[len(hv) // 2], sum(1 for x in hv if x < 5)))
    t0 = time.time()
    rates = L.policy_rates()
    r.log("policy rates: %d areas in %.0fs; %s" % (len(rates), time.time() - t0, sorted((a, min(v), max(v), len(v)) for a, v in rates.items())[:60]))
    r.log("US last %s" % sorted(rates.get("US", {}).items())[-4:])
    doc = B.build(allsp, rates, date(2026, 12, 30))
    r.log("read: %s" % doc["read"])
    for row in doc["rows"][:20]:
        r.log("row %s" % json.dumps(row))
    r.log("test (only 4 years, not meaningful) %s" % json.dumps(doc["test"]))
    r.ok("dry done")
