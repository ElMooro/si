#!/usr/bin/env python3
"""ops 19921 - justhodl-crypto-radar run dry on the runner: how long, what it reads today, every test. Writes nothing. argv: names of documents to make."""
from pathlib import Path
import json
import os
import resource
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-crypto-radar/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import lambda_function as L  # noqa: E402


def f(x):
    return str(x) if not x or "avg" not in x else "%dd/%d mid %+.0f vs %+.0f avg %+.0f vs %+.0f p%.2f" % (x["days"], x["runs"], x["mid"] * 100, x["rest_mid"] * 100, x["avg"] * 100, x["rest_avg"] * 100, x["p"])


def sh(x, n=5):
    if isinstance(x, dict) and len(x) > 45:
        return "{%d: %s}" % (len(x), str(dict(list(x.items())[:2]))[:300])
    return json.dumps(x[:n] if isinstance(x, list) else x)[:1500]


with report("ops_19921_crypto_radar_dry") as r:
    o = L.run({"dry": True, "only": sys.argv[1:]}, log=r.log)
    r.log("seconds %s bad %s notes %s sizes %s peak %d MB" % (o["seconds"], o["bad"], o["notes"], {k: len(json.dumps(v)) // 1024 for k, v in o["docs"].items()}, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024))
    for k, d in o["docs"].items():
        for q, v in d.items():
            if q in ("tests", "series", "keep", "share", "curves", "engine", "version", "credit", "notes", "generated_at"):
                continue
            r.log("%s.%s %s" % (k, q, sh(v) if q != "drip" else sh(v["rows"])))
        for t in d.get("tests") or []:
            r.log("TEST %s %s on=%s | %s | %s" % (t["name"], t["verdict"], t["on"], f(t["h"]["90"].get("early")), f(t["h"]["90"].get("late"))))
