#!/usr/bin/env python3
"""ops 19917 - justhodl-bitcoin-onchain run dry on the runner: what it keeps, how long it takes, today's readings and every test. Writes nothing."""
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-bitcoin-onchain/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import lambda_function as L  # noqa: E402


def f(x):
    if not x or "avg" not in x:
        return str(x)
    return "%dd/%d mid %+.0f vs %+.0f avg %+.0f vs %+.0f p%.2f" % (x["days"], x["runs"], x["mid"] * 100, x["rest_mid"] * 100, x["avg"] * 100, x["rest_avg"] * 100, x["p"])


with report("ops_19917_bitcoin_onchain_dry") as r:
    o = L.run({"dry": True}, log=r.log)
    r.log("seconds %s notes %s; sizes %s" % (o["seconds"], o["notes"], {k: len(json.dumps(v)) // 1024 for k, v in o["docs"].items()}))
    cats = {}
    for x in o["picks"]:
        cats.setdefault(x["cat"], []).append(x["name"])
    for k, v in cats.items():
        r.log("%s %d: %s" % (k, len(v), v[::max(1, len(v) // 25)]))
    h, c, n = (o["docs"].get(k) or {} for k in ("holders", "cycle", "network"))
    if h:
        r.log("HOLD %s | %s" % (h["now"], h["big"]))
        r.log("URPD %s %s" % ({k: v for k, v in h["urpd"].items() if k != "rows"} if h["urpd"] else None, sorted(h["urpd"]["rows"], key=lambda q: -q[1])[:8] if h["urpd"] else None))
        for t in h["tests"]:
            r.log("%s %s on=%s | %s | %s" % (t["name"], t["verdict"], t["on"], f(t["h"]["365"].get("early")), f(t["h"]["365"].get("late"))))
    if c:
        r.log("CYCLE %s edge %d hint %d of %d" % (c["line"], c["edge"], c["hint"], c["n_tests"]))
        for x in c["rows"]:
            r.log("%s %s rank %s %s t%s b%s | top %s %s | bottom %s %s" % (x["n"], x["v"], x["rank"], x["state"], x["t"], x["b"], x.get("top") and x["top"]["verdict"], f(x["top"]["late"]) if x.get("top") else "", x.get("bottom") and x["bottom"]["verdict"], f(x["bottom"]["late"]) if x.get("bottom") else ""))
        for t in c["tests"]:
            r.log("%s %s on=%s | %s | %s" % (t["name"], t["verdict"], t["on"], f(t["h"]["365"].get("early")), f(t["h"]["365"].get("late"))))
    if n:
        r.log("NET %s | %s | %s" % (n["now"], n["pools"][:12], n["ln_now"]))
