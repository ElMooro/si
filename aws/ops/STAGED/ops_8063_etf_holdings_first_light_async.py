"""ops 8063 - first light of the ETF holdings desk, second try (Khalid, 2026-12-15: "Add ETF holdings").

ops 8061 ran past the hour the ops lane allows and was stopped before writing its report. This one reads what the
functions logged in the last two hours first, then starts each run without waiting on it (asynchronous invoke) and
watches the bucket, with its own 50 minute budget so the report is always written:
  1. justhodl-etf-universe only if its kept lines files are missing or older than its newest funds table
  2. justhodl-etf-holdings once (disclosed hand run; it is also scheduled daily at 12:40 UTC)
Reads back what was published.
"""
import gzip
import json
import sys
import time
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
T0 = time.time()
BUDGET = 50 * 60


def left():
    return BUDGET - (time.time() - T0)


def get(s3, key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def modified(s3, key):
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()
    except Exception:  # noqa: BLE001
        return None


def logs(cw, r, fn, since_s):
    group = "/aws/lambda/" + fn
    try:
        kw = {"logGroupName": group, "startTime": int((time.time() - since_s) * 1000), "limit": 200,
              "filterPattern": '?REPORT ?Task ?ERROR ?Error ?Traceback ?"\\"ok\\"" ?timed'}
        ev = cw.filter_log_events(**kw).get("events", [])
        r.log("%s: %d log lines in the last %d min" % (fn, len(ev), since_s // 60))
        for e in ev[-25:]:
            r.log("   %s %s" % (time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000)), e["message"].strip()[:700]))
    except Exception as e:  # noqa: BLE001
        r.log("%s logs not read: %s" % (fn, e))


def wait_for(s3, key, after, r, what, step=30):
    while left() > 60:
        m = modified(s3, key)
        if m and m > after:
            r.log("%s written at %s (%.0f s after the start)" % (what, time.strftime("%H:%M:%S", time.gmtime(m)), m - after))
            return True
        time.sleep(step)
    r.fail("%s not written within the budget" % what)
    return False


with report("ops_8063_etf_holdings_first_light_async") as r:
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    cw = boto3.client("logs", region_name="us-east-1")
    r.section("0. what the two functions logged in the last two hours")
    for fn in ("justhodl-etf-universe", "justhodl-etf-holdings"):
        cfg = lam.get_function(FunctionName=fn)["Configuration"]
        r.log("%s: %s MB, %s s, modified %s, state %s/%s" % (fn, cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("LastModified"), cfg.get("State"), cfg.get("LastUpdateStatus")))
        logs(cw, r, fn, 7200)
    r.log("headline now: %s" % (time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(modified(s3, "data/etf-holdings.json"))) if modified(s3, "data/etf-holdings.json") else "none"))

    r.section("1. the universe's kept lines")
    funds_at = modified(s3, "data/etf-universe/funds.json")
    spy_at = modified(s3, "data/warm/etf-universe/holdings/SPY.json.gz")
    r.log("funds table %s; SPY lines %s" % (funds_at and time.strftime("%Y-%m-%d %H:%M", time.gmtime(funds_at)), spy_at and time.strftime("%Y-%m-%d %H:%M", time.gmtime(spy_at))))
    ok = True
    if not spy_at or (funds_at and spy_at < funds_at - 3600):
        start = time.time()
        lam.invoke(FunctionName="justhodl-etf-universe", InvocationType="Event", Payload=b"{}")
        r.log("universe run started (asynchronous)")
        ok = wait_for(s3, "data/etf-universe/funds.json", start, r, "universe funds table") and wait_for(s3, "data/warm/etf-universe/holdings/SPY.json.gz", start - 1800, r, "SPY lines")
        logs(cw, r, "justhodl-etf-universe", int(time.time() - start) + 60)
    if ok:
        spy = get(s3, "data/warm/etf-universe/holdings/SPY.json.gz")
        r.log("SPY lines: as_of %s, %d rows, prev %s" % (spy.get("as_of"), len(spy.get("rows") or []), (spy.get("prev") or {}).get("as_of")))

        r.section("2. the holdings run")
        start = time.time()
        lam.invoke(FunctionName="justhodl-etf-holdings", InvocationType="Event", Payload=b"{}")
        r.log("holdings run started (asynchronous)")
        done = wait_for(s3, "data/etf-holdings.json", start, r, "headline")
        logs(cw, r, "justhodl-etf-holdings", int(time.time() - start) + 60)
        if done:
            head = get(s3, "data/etf-holdings.json")
            r.log("headline: version %s, %s s; funds %s stocks %s lines %s with_changes %s with_month %s active %s boards %s sources %s" % (
                head.get("version"), head.get("run_seconds"), head["funds"], head["stocks"], head["lines"], head["with_changes"], head["with_month"], head["n_active"],
                head.get("boards_window"), head["sources"]))
            r.log("S&P 500 funds: %s" % json.dumps(head["sp500"])[:900])
            for b in ("active_bought", "active_sold", "all_bought", "all_sold"):
                r.log("%s: %d rows %s" % (b, len(head[b]["rows"]), json.dumps(head[b]["rows"][:5])[:700]))
            r.log("active new: %s" % json.dumps(head["active_new"][:8])[:700])
            r.log("busiest active funds: %s" % json.dumps(head["active_funds"][:5])[:700])
            for t in ("SPY", "ARKK", "QQQ", "VOO"):
                try:
                    f = get(s3, "data/etf-holdings/f/%s.json" % t)
                    r.log("%s page: as_of %s source %s lines %s top10 %s mix %s changes %s overlap %s" % (
                        t, f["as_of"], f["source"], f["n_lines"], f["top10_pct"], f["mix"][:4], {k: (v or {}).get("n") for k, v in f["changes"].items()}, f["overlap"][:4]))
                except Exception as e:  # noqa: BLE001
                    r.fail("%s page not read: %s" % (t, e))
            a = get(s3, "data/etf-holdings/s/NVDA.json")
            r.log("NVDA: funds %s val %s net %s a_net %s first rows %s" % (a["funds"], a["val"], a["net"], a["a_net"], json.dumps(a["rows"][:4])[:600]))
            r.kv(funds=head["funds"], stocks=head["stocks"], lines=head["lines"], run_seconds=head.get("run_seconds"))
            r.ok("ETF holdings desk data published")
