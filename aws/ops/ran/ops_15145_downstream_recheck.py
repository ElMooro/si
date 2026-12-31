"""Read only, third look (Dec 31 15:10 UTC recheck) (after ops 15092 put ExxonMobil, Union Pacific and Xcel back at 16:50 UTC): since the two input fixes of Dec 30 2026 (screener list whole at 10:18 UTC, census on current fundamentals at 11:10 UTC),
which downstream engines have run again; and how far the S&P 500 daily valuation history and the fortress/katlin pick histories were
built on the frozen census (Aug 3 to Dec 29)."""
from pathlib import Path
import gzip
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
SCREENER = ["alpha-confluence", "alpha-score", "asymmetric-scorer", "best-ideas", "best-setups", "beta-laggard", "capital-flow", "capital-return",
            "debate-engine", "deep-value-screener", "dislocation-detector", "dividend-growth", "eps-revision-velocity", "flow-lookthrough",
            "history-snapshotter", "impact-graph", "index-recon", "master-ranker", "mean-reversion", "metals-miners", "momentum-scanner",
            "morning-intelligence", "news-sentiment", "opportunity-engine", "opportunity-screener", "pairs-arb", "risk-radar", "sector-heatmap",
            "signal-logger", "starmine", "trade-logger"]
CENSUS = ["best-setups", "catalyst", "chokepoint", "comeback-screener", "deal-scanner", "equity-research", "fortress", "impact-graph",
          "industry-boom", "katlin", "master-ranker", "short-book", "sp500", "spx-ma", "stock-buying", "trend-reversal"]
FIX_SCREENER = datetime(2026, 12, 30, 10, 18, tzinfo=timezone.utc)
FIX_CENSUS = datetime(2026, 12, 30, 16, 50, tzinfo=timezone.utc)   # census on current files AND all 503 members (ops 15092)

with report("ops_15145_downstream_recheck") as r:
    import boto3
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    exprs = {}
    try:
        for page in sch.get_paginator("list_schedules").paginate():
            for x in page.get("Schedules") or []:
                exprs.setdefault(x.get("Target", {}).get("Arn", "").split(":")[-1], []).append(x["Name"])
    except Exception as e:  # noqa: BLE001
        r.log("schedules not listed (%s)" % type(e).__name__)

    def last_run(fn):
        try:
            s = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=1)["logStreams"]
            if s and s[0].get("lastEventTimestamp"):
                return datetime.fromtimestamp(s[0]["lastEventTimestamp"] / 1000, tz=timezone.utc)
        except Exception:  # noqa: BLE001
            return None
        return None

    def expr(fn):
        out = []
        for name in exprs.get(fn, [])[:2]:
            try:
                out.append(sch.get_schedule(Name=name).get("ScheduleExpression"))
            except Exception:  # noqa: BLE001
                pass
        return out

    for group, names, fix in (("screener list", SCREENER, FIX_SCREENER), ("census", CENSUS, FIX_CENSUS)):
        after, before = [], []
        for n in names:
            fn = "justhodl-" + n
            t = last_run(fn)
            (after if t and t >= fix else before).append(n)
            r.log("%s | %-24s last run %s | %s | schedule %s" % (group, n, t.isoformat()[:16] if t else "none", "after fix" if t and t >= fix else "BEFORE fix", expr(fn)))
        r.log("%s readers: %d ran after the fix, %d not yet: %s" % (group, len(after), len(before), before))
    sp = json.loads(s3.get_object(Bucket=B, Key="data/sp500.json")["Body"].read())
    mem = sp.get("members") or []
    names = set(mem) if isinstance(mem, dict) else {(x.get("t") or x.get("ticker") or x.get("symbol")) if isinstance(x, dict) else (x[0] if isinstance(x, list) else x) for x in mem}
    scr = json.loads(s3.get_object(Bucket=B, Key="screener/data.json")["Body"].read())
    rows = scr.get("stocks") or scr.get("data") or scr.get("rows") or []
    st = {(x.get("symbol") or x.get("ticker") or x.get("t")) for x in rows if isinstance(x, dict)} if isinstance(rows, list) else set(rows)
    r.log("sp500.json %d members; screener %d; in the screener but not in sp500.json: %s" % (len(names), len(st), sorted(st - names)[:10]))
    raw = s3.get_object(Bucket=B, Key="data/sp500-history.json")["Body"].read()
    h = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    days = sorted(h)
    r.log("sp500 history: %d days, %s to %s" % (len(days), days[0], days[-1]))
    for d in [x for x in days if x >= "2026-07-25"][:8] + days[-8:]:
        r.log("  %s %s" % (d, h[d]))
    stale = [d for d in days if "2026-08-04" <= d <= "2026-12-29"]
    r.log("days on the frozen census: %d (%s to %s)" % (len(stale), stale[0] if stale else None, stale[-1] if stale else None))
    for pref in ("data/fortress/history/", "data/katlin/history/"):
        n = n_aug = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=pref):
            for o in page.get("Contents") or []:
                n += 1
                if o["LastModified"] >= datetime(2026, 8, 4, tzinfo=timezone.utc):
                    n_aug += 1
        r.log("%s %d snapshots, %d written since Aug 4" % (pref, n, n_aug))
    r.ok("downstream read")
    if False:
        sys.exit(1)
