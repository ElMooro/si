"""Read only: the world growth monitor built from today's OECD tables, the world inflation book and the index bank, printed (percent changes
only); nothing is written."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-world-growth" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15134_world_growth_dry") as r:
    out = L.run({"dry": True}, None, log=r.log)
    r.log("read: %s" % out.get("read"))
    r.log("counts %s newest %s" % (out.get("counts"), out.get("newest")))
    r.log("test %s" % json.dumps(out.get("test")))
    import boto3
    from datetime import date
    import wg_build as B
    client = L.s3()
    g = B.read_oecd(L.fetch(L.OECD % "OECD"), L.fetch(L.OECD % "G20"))
    wc = {x["a"]: x for x in (L.get_json(client, L.INFL) or {}).get("rows") or []}
    px = {}
    for a, sym in B.INDEX.items():
        d = L.get_json(client, L.IDX % sym)
        c = B.month_closes(d if isinstance(d, list) else ((d or {}).get("historical") or []))
        if len(c) >= 24:
            px[a] = c
    doc = B.build(g, wc, px, date(2026, 12, 31))
    r.log("areas %s" % sorted(g))
    for x in doc["rows"]:
        r.log("row %s %s %s qq %s (ann %s) yy %s (1q %s, 1y %s, avg %s, pct %s) neg4 %s rec %s cpi %s real %s stock12 %s first %s" % (x["a"], x["n"][:16], x["q"], x["qq"], x["qq_ann"], x["yy"], x["yy_1q"], x["yy_1y"], x["avg"], x["pct"], x["neg4"], x["recession"], x["cpi"], x["real"], x["stock12"], x["first"]))
    r.log("years %s" % doc["years"][-6:])
    r.log("years first %s" % doc["years"][:3])
    r.log("doc bytes %d" % len(json.dumps(doc)))
    r.ok("dry done")
