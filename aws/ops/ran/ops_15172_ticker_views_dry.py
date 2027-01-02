"""Dry run of justhodl-ticker-views on the runner: builds every ticker's views from the published engine documents and prints the tools,
the count and a few samples (engine readings only, no price). Writes nothing."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-ticker-views" / "source"))
from ops_report import report  # noqa: E402

with report("ops_15172_ticker_views_dry") as r:
    import lambda_function as L
    out = L.run({"dry": True}, None, r.log)
    r.log("tickers %s missing %s" % (out["tickers"], out["missing"]))
    for k, v in out["tools"].items():
        r.log("tool %s: %s" % (k, json.dumps(v)[:300]))
    for t, v in out["sample"].items():
        r.log("sample %s: %s" % (t, json.dumps(v)[:1500]))
    (r.ok if out["tickers"] > 1000 else r.fail)("ticker views dry: %d tickers" % out["tickers"])
