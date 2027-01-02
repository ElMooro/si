#!/usr/bin/env python3
"""ops 7708 - re-runnable: justhodl-stock-compare is deployed, its first full run made and read back.

Khalid, 2026-12-13 ("This stock"): share count change 1 week to 1 year, key figures beside the industry fund's
average, the fund against the S&P 500, leader or small cap, growth against peers, stock / fund / S&P 500, retail.

  A. what is deployed: the repository's code, the daily schedule
  B. Wikipedia reachable from the function (ticker list from Wikidata, page views)
  C. the full run by hand
  D. read back: public documents, sample stocks

No key is logged.
"""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7708_stock_compare_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-stock-compare"
OUT = "data/stock-compare.json"
FILES = ("lambda_function.py", "sc_core.py", "price_bank.py")
SCHEDULE = "justhodl-stock-compare-daily"


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7708 - stock compare: deployed, first full run")
        r.section("A. what is deployed")
        differ, cfg = list(FILES), {}
        for _ in range(30):
            try:
                info = lam.get_function(FunctionName=FN)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in FILES if not (n in held and z.read(n) == src(n))]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("%s: code of %s; %s MB, %s s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
            raise SystemExit(1)
        try:
            sch = sched.get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "schedule %s not found: %s" % (SCHEDULE, str(e)[:200]))

        def invoke(payload):
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps(payload).encode(), LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            r.log("run %s in %.0f s" % (json.dumps(payload), time.time() - t0))
            for line in tail.splitlines()[-12:]:
                if "key" not in line.lower() and "token" not in line.lower():
                    r.log("  log: " + line[:300])
            return resp, body

        r.section("B. Wikipedia from the function")
        resp, body = invoke({"wiki_probe": True, "ticker": "AAPL"})
        check(not resp.get("FunctionError") and (body.get("mapped") or 0) > 1000 and body.get("days", 0) >= 10,
              "Wikidata tickers mapped %s (ambiguous %s); AAPL -> %s, %s days, last %s" % (body.get("mapped"), body.get("ambiguous"), body.get("article"), body.get("days"), body.get("last")))

        r.section("C. the full run")
        resp, body = invoke({"sample": ["AAPL", "NVDA", "JPM", "INTC", "CRM", "XOM", "PLTR", "HBAN"]})
        if resp.get("FunctionError"):
            check(False, "run failed: %s" % json.dumps(body)[:900])
            raise SystemExit(1)
        r.log("answer: %s" % json.dumps({k: v for k, v in body.items() if k != "sample"})[:1200])
        for t, s in (body.get("sample") or {}).items():
            r.log("  %s: %s" % (t, json.dumps(s)[:700]))
        check((body.get("n") or 0) >= 3000, "%s stocks, %s industries" % (body.get("n"), body.get("industries")))
        check((body.get("with_shares") or 0) >= 2000, "share count windows for %s stocks" % body.get("with_shares"))
        check((body.get("with_wikipedia") or 0) >= 500, "Wikipedia attention for %s stocks" % body.get("with_wikipedia"))

        r.section("D. read back")
        for key in (OUT, "data/stock-compare/industries.json", "data/stock-compare/t/AAPL.json", "data/stock-compare/t/NVDA.json"):
            check(stranger(key) == 200, "%s is public" % key)
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/stock-compare/t/NVDA.json")["Body"].read())
        r.log("NVDA: size %s rank %s group %s" % (doc.get("size"), doc.get("rank"), doc.get("group")))
        r.log("  shares %s base %s newest %s read %s" % (doc["shares"].get("windows"), doc["shares"].get("base"), doc["shares"].get("newest"), doc["shares"].get("read")))
        r.log("  metrics %s" % json.dumps(doc.get("metrics"))[:500])
        r.log("  industry %s" % json.dumps(doc.get("industry_avg"))[:500])
        r.log("  fund %s" % json.dumps(doc.get("fund"))[:400])
        r.log("  verdict %s" % json.dumps(doc.get("verdict"))[:900])
        r.log("  retail %s" % json.dumps(doc.get("retail"))[:900])
        summ = json.loads(s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read())
        r.log("summary: %s" % json.dumps({k: summ.get(k) for k in ("as_of", "n_stocks", "choices", "with_shares", "with_wikipedia", "with_reddit", "wiki", "errors", "took_seconds")}))
        r.log("top stock: %s" % summ.get("top", {}).get("stock", [])[:10])
        r.log("top attention: %s" % summ.get("top", {}).get("attention", [])[:10])
        check(summ.get("as_of", "") >= "2026-12-08", "as of %s" % summ.get("as_of"))
        if fails:
            raise SystemExit(1)


def src(n):
    p = ROOT / "aws/lambdas" / FN / "source" / n
    return p.read_bytes() if p.exists() else (ROOT / "aws/shared" / n).read_bytes()


if __name__ == "__main__":
    main()
