"""Crypto tools, step 6 (dry): dominance, altseason, miners and exchange transfers on the whole record; test results and today's readings."""
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crypto-strategies" / "source"))
from ops_report import report  # noqa: E402
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import lambda_function as L  # noqa: E402


def f(x):
    if not x or "avg" not in x:
        return str(x)
    return "%dd/%d avg %+.0f%% vs %+.0f%% mid %+.0f%% vs %+.0f%% p%.3f" % (x["days"], x["runs"], x["avg"] * 100, x["rest_avg"] * 100, x["mid"] * 100, x["rest_mid"] * 100, x["p"])


def tests(r, rows):
    for t in rows:
        r.log("TEST %-46s %s on=%s since %s want %s" % (t["name"], t["verdict"].upper(), t["on"], t["since"], t["want"]))
        for h, x in t["h"].items():
            r.log("   %s d | early %s | late %s" % (h, f(x.get("early")), f(x.get("late"))))


with report("ops_19906_crypto_signals_study") as r:
    o = L.run({"dry": True}, log=r.log)
    d, m, t = o["dominance"], o["miners"], o["transfers"]
    r.log("notes %s" % o["doc"]["notes"])
    r.log("DOM now %s" % d["now"])
    r.log("old until %s gap %s season %s spells %s" % (d["old_until"], d["old_gap"], d["season"], d["spells"]))
    tests(r, d["tests"])
    for x in d["rotation"]:
        r.log("ROT %s %s | %s | %s" % (x["name"], x["on"], {k: x["early"][k] for k in ("ann", "worst")}, {k: x["late"][k] for k in ("ann", "worst")}))
    r.log("MINERS now %s stress %s" % (m["now"], m["stress"]))
    tests(r, m["tests"])
    r.log("spells %s" % m["spells"])
    r.log("companies %s" % [(c["t"], c["btc"]) for c in m["companies"]])
    for k, x in t["coins"].items():
        r.log("FLOW %s now %s count %s/%s last %s" % (k, x["now"], x["count30"], x["count365"], x["last"]))
        tests(r, x["tests"])
        r.log("days %s" % x["days"][:8])
    r.log("biggest %s" % t.get("biggest"))
    r.log("PICKS today %s" % {k: [z[0] for z in v] for k, v in o["doc"]["picks"]["today"].items()})
    r.log("sure %s; sizes %s" % (o["doc"]["sure"], {k: len(json.dumps(o[k])) // 1024 for k in ("doc", "dominance", "miners", "transfers")}))
