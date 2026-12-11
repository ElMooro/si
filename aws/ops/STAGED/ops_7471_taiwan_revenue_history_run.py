#!/usr/bin/env python3
"""ops 7471 - APPLY ONCE: justhodl-taiwan-revenue 1.1.0 is deployed and runs once, so its reading carries the whole history.

Khalid, 2026-12-11: "Global business cycle and taiwan chip sales and korea chip sales should have charts too just like world
chip sales"

  A. the deployed code is the repository's, byte for byte (1.1.0 adds "history": every month since 2014 for the market,
     semiconductors, computers and the hardware chain)
  B. the bank runs ONCE by hand (its own daily run would do the same tomorrow; it asks the exchanges' open data as it does
     every day and writes only what changed). The document now carries the history; its last values agree with the
     document's own current figures
NEVER re-run as a check: ops 7472 (the pages in a browser) is the read-only one. No key is read.
"""
from pathlib import Path
import io
import json
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7471_taiwan_revenue_history_run"
BUCKET, FN, DOC = "justhodl-dashboard-live", "justhodl-taiwan-revenue", "data/taiwan-revenue.json"
FILES = ("lambda_function.py", "tw_parse.py", "tw_read.py", "tw_chain.py")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7471 - the Taiwan monthly sales bank keeps its whole history (apply once)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=FN)
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        held = set(z.namelist())
        differ = [n for n in FILES if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes())]
        cfg = info["Configuration"]
        r.log("%s: code of %s; state %s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State")))
        if not check(not differ, "the deployed code is the repository's, byte for byte%s" % ("; differs: %s" % differ if differ else "")):
            r.kv(status="RED")
            sys.exit(1)

        r.section("B. one run by hand")
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        if resp.get("FunctionError"):
            check(False, "the run failed: %s" % str(out)[:600])
            r.kv(status="RED")
            sys.exit(1)
        body = out.get("body") if isinstance(out.get("body"), dict) else (json.loads(out["body"]) if isinstance(out.get("body"), str) else out)
        r.log("run: %s" % json.dumps({k: body.get(k) for k in ("ok", "version", "month", "in_progress", "months_changed_count", "document_changed", "objects_written", "errors")})[:900])
        check(body.get("version") == "1.1.0", "the bank ran as 1.1.0")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
        h = doc.get("history") or {}
        groups = h.get("groups") or {}
        r.log("document: version %s, made %s, month %s; history %s months from %s; groups %s"
              % (doc.get("version"), str(doc.get("generated_at"))[:19], doc.get("month"), len(h.get("months") or []), h.get("from"), sorted(groups)))
        check(len(h.get("months") or []) >= 120 and sorted(groups) == ["chain", "computers", "market", "semiconductors"],
              "the reading carries the whole history: %d months, four groups" % len(h.get("months") or []))
        m = groups.get("market") or {}
        now = (doc.get("market") or {}).get("now") or {}
        last = (m.get("yoy") or [None])[-1]
        check(last is not None and now.get("yoy") is not None and abs(last - now["yoy"]) < 0.05,
              "the history's last month agrees with the document's own figure: market on the year %s against %s" % (last, now.get("yoy")))
        r.log("   market, last 6 months on the year: %s; 3-month: %s" % ((m.get("yoy") or [])[-6:], (m.get("yoy_3m") or [])[-6:]))
        r.kv(problems=len(fails), months=len(h.get("months") or []))
        if not fails:
            r.ok("the Taiwan reading now holds every month since %s" % h.get("from"))


if __name__ == "__main__":
    main()
