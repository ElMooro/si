"""ops 19910 - the crypto desk's second engine run dry on the runner (writes nothing): what each document says, its tests, its size."""
from pathlib import Path
import importlib.util
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-crypto-markets/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
spec = importlib.util.spec_from_file_location("cm", ROOT / "aws/lambdas/justhodl-crypto-markets/source/lambda_function.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def tests(r, ts):
    for t in ts:
        r.log("TEST %s %s on=%s since %s | %s" % (t["verdict"].upper(), t["id"], t["on"], t["since"], {h: {p: (x.get("days"), x.get("runs"), x.get("avg"), x.get("rest_avg"), x.get("p")) for p, x in v.items() if p != "whole"} for h, v in t["h"].items()}))


with report("ops_19910_crypto_markets_dry") as r:
    o = m.run({"dry": True}, log=r.log)
    r.log("notes %s seconds %s sizes %s" % (o["notes"], o["seconds"], {k: len(json.dumps(v)) // 1024 for k, v in o["docs"].items()}))
    D = o["docs"]
    for k, d in D.items():
        r.log("== %s as of %s | %s" % (k, d["as_of"], d.get("line")))
    q = D.get("options")
    if q:
        for c, x in q["coins"].items():
            r.log("%s spot %s usd %s pc %s now %s paid %s month %s insure %s flip %s strikes %d %s" % (c, x["spot"], x["usd"], x["pc"], x.get("now"), x.get("paid"), x["month"], x["insure"], x.get("flip"), len(x["strikes"]), x["strikes"][:40]))
            r.log("exp %s" % x["expiries"])
            tests(r, x.get("tests") or [])
    q = D.get("funds")
    if q:
        for c, x in q["coins"].items():
            r.log("%s last %s d1 %s w %s m %s q %s y %s all %s run %s aum %s top %s" % (c, x["last"], x["d1"], x["w"], x["m"], x["q"], x["y"], x["all"], x["run"], x["aum"], x["funds"][:2]))
            tests(r, x["tests"])
        r.log("companies %s futures %s first %s" % ({k: v for k, v in q["companies"].items() if k != "rows"}, q["futures"], q["companies"]["rows"][:4]))
    q = D.get("funding")
    if q:
        r.log("total %s oi %s venues %s count %s now %s" % (q["total"], q["oi"], q["venues"], q["count"], q["now"]))
        r.log("dear %s" % [(x["s"], x["fund"]) for x in q["dear"]])
        r.log("paid %s" % [(x["s"], x["fund"]) for x in q["paid"]])
        r.log("wide %s first %s" % ([(x["s"], x["gap"], x["hi"], x["lo"]) for x in q["wide"]], q["rows"][:2]))
        tests(r, q["tests"])
    q = D.get("ether")
    if q:
        r.log("now %s" % q["now"])
        for x in q["l2"]:
            r.log("L2 %s" % x)
        r.log("series %s" % {k: (len(v["v"]), v["d"][0], v["d"][-1], v["v"][-1]) for k, v in q["series"].items()})
        tests(r, q["tests"])
    q = D.get("mood")
    if q:
        r.log("now %s zones %s touch %s" % (q["now"], q["zones"], q["touch"]))
        for x in q["odds"]:
            r.log("ODDS %s" % x)
        tests(r, q["tests"])
    q = D.get("yields")
    if q:
        r.log("avg %s bill %s n %s hacks %s %s how %s years %s" % (q["avg"], q["bill"], q["n"], q["hacks"]["count"], q["hacks"]["year"], q["hacks"]["how"], q["hacks"]["years"]))
        for x in q["dollars"][:25] + q["staking"][:14]:
            r.log("POOL %s" % x)
        r.log("last %s" % q["hacks"]["last"][:6])
        r.log("big %s" % q["hacks"]["biggest"][:5])
