"""Builds doc.json.gz for tests/smart-money-heat-page.test.js from a real data/smart-money-heat.json made by the engine
(python make_fixture.py <path to the document>). Lists are cut short to keep the fixture small. When the document has
no Fed fund flow years (the engine run had no FRED key), a short run of the engine's own z1_years over made-up quarter
values is put in so the year grid has something to draw; real runs carry the Fed's figures."""
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "aws", "lambdas", "justhodl-smart-money-heat", "source"))
import smh_build as B  # noqa: E402

doc = json.load(open(sys.argv[1]))
doc["boards"] = {k: ({b: v[:14] for b, v in d.items()} if isinstance(d, dict) else d[:10]) for k, d in doc["boards"].items()}
doc["crowd"]["stocks"] = doc["crowd"]["stocks"][:60]
doc["crowd"]["etfs"] = doc["crowd"]["etfs"][:60]
doc["crowd"]["etf_owned"] = doc["crowd"]["etf_owned"][:40]
doc["crowd"]["grid"]["stocks"] = doc["crowd"]["grid"]["stocks"][:15]
doc["crowd"]["grid"]["etfs"] = doc["crowd"]["grid"]["etfs"][:15]
if not doc.get("flows_years"):
    q = lambda y, v: [("%d-%02d-01" % (y, m), v) for m in (1, 4, 7, 10)]  # noqa: E731
    s = {"mmf_flow": q(1996, 90e3) + q(1997, 120e3) + q(1998, 230e3) + [("1999-01-01", 50e3)],
         "mmf_level": [("1995-10-01", 750e3), ("1996-10-01", 880e3), ("1997-10-01", 1000e3), ("1998-10-01", 1300e3)],
         "mf_stocks_flow": q(1996, 220e3) + q(1997, 230e3) + q(1998, 160e3), "mf_stocks_level": [("1995-10-01", 1200e3), ("1996-10-01", 1700e3), ("1997-10-01", 2300e3)],
         "mf_bonds_flow": q(1996, 3e3) + q(1997, 30e3) + q(1998, 75e3), "mf_bonds_level": [("1995-10-01", 600e3), ("1996-10-01", 650e3), ("1997-10-01", 720e3)]}
    doc["flows_years"], doc["flows_quarters"] = B.z1_years(s), B.z1_quarters(s)
    doc["missing"] = []
with gzip.open(os.path.join(HERE, "doc.json.gz"), "wt", encoding="utf-8") as f:
    json.dump(doc, f, separators=(",", ":"))
print("wrote", os.path.getsize(os.path.join(HERE, "doc.json.gz")), "bytes")
