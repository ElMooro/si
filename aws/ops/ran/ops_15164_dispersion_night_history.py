"""Counts again (1.1.0 adds market liquidity: Amihud illiquidity and the high-low trading spread) the stock dispersion and correlation monitor's whole history on the runner (every trading day since 1998 over that day's S&P 500
members, from the private Sharadar bank) and writes data/dispersion.json (daily statistics only, no licensed price). The engine then adds
each new day."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-dispersion" / "source"))
from ops_report import report  # noqa: E402
import lambda_function as L  # noqa: E402

with report("ops_15164_dispersion_night_history") as r:
    out = L.run({"history": True}, None, log=r.log)
    r.log("result %s" % json.dumps(out)[:600])
    import boto3
    doc = L.get_json(boto3.client("s3"), L.DOC) or {}
    r.log("now %s" % json.dumps(doc.get("now")))
    r.log("years %s" % doc.get("years"))
    r.log("test %s" % json.dumps(doc.get("test")))
    r.log("night and day %s %s" % (json.dumps((doc.get("night_day") or {}).get("periods")), (doc.get("night_day") or {}).get("verdict")))
    r.log("last month %s" % json.dumps(((doc.get("night_day") or {}).get("months") or [None])[-1]))
    ok = len(doc.get("rows") or []) > 6500 and (doc.get("now") or {}).get("corr") is not None and (doc.get("now") or {}).get("illiq") is not None and ((doc.get("night_day") or {}).get("periods") or {}).get("late")
    (r.ok if ok else r.fail)("dispersion history: %d days, %s to %s" % (len(doc.get("rows") or []), doc.get("first"), doc.get("last")))
