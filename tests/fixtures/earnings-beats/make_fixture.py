"""Writes doc.json for tests/earnings-beats-page.test.js from the engine's own builder (synthetic companies)."""
import json
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "aws" / "lambdas" / "justhodl-earnings-season" / "source"))
import eb_build as EB  # noqa: E402

DATES = ["%d-%s" % (y, md) for y in range(2019, 2027) for md in ("01-29", "04-29", "07-29", "10-29")]


def rows(pattern):
    out = []
    for ds, (e, r) in zip(DATES[-len(pattern):], pattern):
        out.append({"date": ds, "epsActual": 1.0 + e * 0.08, "epsEstimated": 1.0,
                    "revenueActual": 100.0 + r * 2, "revenueEstimated": 100.0})
    return out


now = {"BIG": {"name": "Big Co", "sector": "Technology", "mc": 3e12},
       "MIS": {"name": "Miss <b>Co</b>", "sector": "Energy", "mc": 5e10},
       "TRN": {"name": "Turn Co", "sector": "Energy", "mc": 2e10}}
E = {"BIG": rows([(1, 1)] * 32), "MIS": rows([(1, 1)] * 10 + [(-1, -1)] * 3),
     "TRN": rows([(-1, 0)] * 6 + [(1, 1)])}
doc = EB.build(now, [], E, "2026-12-16", min_n=1)
doc["source"] = {"name": "Financial Modeling Prep"}
for s in doc["seasons"]:
    s["n"] = s["n"] * 50 if s["n"] else 0   # the page draws only seasons with 100+ reports
(HERE / "doc.json").write_text(json.dumps(doc, separators=(",", ":")))
print("ok", len(doc["companies"]))
