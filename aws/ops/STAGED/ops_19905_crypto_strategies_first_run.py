"""Crypto tools, step 5: runs the strategies engine's own code on the runner (arg: dry prints only, otherwise it writes its documents), then
prints test results and today's positions. Free public data; no figures of paid providers."""
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crypto-strategies" / "source"))
from ops_report import report  # noqa: E402
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import lambda_function as L  # noqa: E402


def f(s):
    return "%6.0f%% fall %4.0f%% sh %s g/f %s p %s" % (s["ann"] * 100, s["worst"] * 100, s["sharpe"], s["gain_per_fall"], s.get("p")) if s else "-"


with report("ops_19905_crypto_strategies_first_run") as r:
    o = L.run({"dry": True}, log=r.log)
    d = o["doc"]
    r.log("seconds %s notes %s inputs %s" % (o["seconds"], d["notes"], d["inputs"]))
    r.log(d["read"])
    for x in [d["bench"]["spy"], d["bench"].get("gold") or {}, d["hold"]] + d["rules"]:
        r.log("%-36s %-7s | %s | %s | now %s from %s" % (x.get("name"), x.get("verdict", ""), f(x.get("early")), f(x.get("late")), x.get("now"), x.get("from")))
    for m in d["mixes"]:
        r.log("MIX %s | whole %s | early %s | late %s" % (m["id"], f(m["whole"]), f(m["early"]), f(m["late"])))
    for a, q in d["other"].items():
        r.log("OTHER %s %s %s" % (a, q["from"], {k: (v["verdict"], v["w"], v["whole"]["gain_per_fall"]) for k, v in q["rules"].items()}))
    p = d["picks"]
    r.log("PICKS %s" % {k: p[k] for k in ("from", "as_of", "coins", "gone", "trading", "lost_since_listing", "brake_on")})
    for q in p["rules"]:
        r.log("PICK %-28s %s | recent %s | brake recent %s" % (q["name"], q["beats_btc"], f(q["plain"]["late"]), f(q["brake"]["late"])))
    r.log("TODAY %s" % {k: [z[0] for z in v] for k, v in p["today"].items()})
    t = o["together"]
    r.log("CORR %s" % [(a["name"], a["now"], a["year_ago"], a["rank"], len(a["hist"])) for a in t["assets"]])
    r.log("BAD %s" % {k: v for k, v in t["bad_weeks"].items() if k != "list"})
    r.log("COINS %s avg %s" % (t["coins"][:12], t["average"]))
    s = o["seasons"]
    for k, a in s["assets"].items():
        r.log("SEASON %s p %s mid %s %s" % (k, a["p"], a["mid"], [(q["m"], q["avg"], q["up"], q["n"], q["early"], q["late"]) for q in a["table"]]))
    r.log("WEEKDAYS %s" % s["weekdays"])
    r.log("HALV %s" % {k: ([{z: c[z] for z in c if z != "line"} for c in v] if k == "cycles" else v) for k, v in s["halvings"].items()})
    r.log("FALLS %s" % s["falls"])
    r.log("HIGH %s" % s["from_high"])
    r.log("sizes %s" % {k: len(json.dumps(o[k])) // 1024 for k in ("doc", "curves", "together", "seasons")})
