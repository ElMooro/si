#!/usr/bin/env python3
"""ops 9046 - iShares funds stop showing flows of a few dollars; why data/short-interest-tickers.json is missing.

1. justhodl-etf-universe 1.3.1: a change in shares under 100 is no flow (iShares' file carries fractions of a share
   since Dec 14). Update code, run once, check IEFA / IEMG / IXUS / IVV 5-day flows and count funds whose 5-day flow
   is non-zero but under $10,000.
2. Read only: the last week of justhodl-short-interest's logs ([tickers-layer] lines, errors, the run's answer) and
   whether its research head and the tickers file exist. Nothing is run or changed there.
No keys or presigned links are printed. Undo for 1: redeploy the previous commit's code.
"""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import datetime, timezone, timedelta

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9046_etf_share_noise_and_short_list_probe"
EU, SI = "justhodl-etf-universe", "justhodl-short-interest"
BUCKET = "justhodl-dashboard-live"


def wait_ready(lam, fn):
    c = {}
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") != "InProgress":
            break
        time.sleep(5)
    return c


def get(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def funds(s3):
    d = get(s3, "data/etf-universe/funds.json")
    ix = {c: i for i, c in enumerate(d["columns"])}
    return {r[ix["t"]]: {c: r[i] for c, i in ix.items()} for r in d["rows"]}, d.get("generated_at")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
        s3 = boto3.client("s3", region_name="us-east-1")
        logs = boto3.client("logs", region_name="us-east-1")

        r.section("1a. etf-universe before")
        F, gen = funds(s3)
        tiny = [t for t, f in F.items() if f.get("w5") and abs(f["w5"]) < 1e4]
        r.log("generated %s; %d funds with a 5-day flow under $10,000 but not zero, e.g. %s" % (gen, len(tiny), tiny[:12]))

        r.section("1b. code + run")
        z = H.build_zip(ROOT / "aws" / "lambdas" / EU / "source")
        c = wait_ready(lam, EU)
        r.log("timeout %s s, memory %s MB" % (c.get("Timeout"), c.get("MemorySize")))
        lam.update_function_code(FunctionName=EU, ZipFile=z)
        c = wait_ready(lam, EU)
        check(c.get("LastUpdateStatus") in (None, "Successful"), "%s code %d bytes" % (EU, len(z)))
        t0 = time.time()
        res = lam.invoke(FunctionName=EU, InvocationType="RequestResponse")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
        check(not res.get("FunctionError"), "etf-universe run %s" % (res.get("FunctionError") or "ok"))
        F, gen = funds(s3)
        tiny = [t for t, f in F.items() if f.get("w5") and abs(f["w5"]) < 1e4]
        r.log("generated %s" % gen)
        for t in ("IEFA", "IEMG", "IXUS", "IVV", "AGG", "SPY"):
            f = F.get(t) or {}
            r.log("%s as of %s src %s: 1d %s, 5d %s, 20d %s" % (t, f.get("as_of"), f.get("src"), f.get("w1"), f.get("w5"), f.get("w20")))
        check(len(tiny) < 40, "%d funds with a 5-day flow under $10,000 but not zero: %s" % (len(tiny), tiny[:15]))

        r.section("2. short-interest list (read only)")
        for key in ("data/short-interest-tickers.json", "data/finra-short.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                r.log("%s: %d bytes, written %s" % (key, h["ContentLength"], h["LastModified"]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (key, type(e).__name__))
        try:
            c = lam.get_function_configuration(FunctionName=SI)
            r.log("%s modified %s, timeout %s" % (SI, c.get("LastModified"), c.get("Timeout")))
        except Exception as e:  # noqa: BLE001
            r.log("%s config: %s" % (SI, type(e).__name__))
        start = int((datetime.now(timezone.utc) - timedelta(days=21)).timestamp() * 1000)
        try:
            n = 0
            kw = {"logGroupName": "/aws/lambda/" + SI, "startTime": start,
                  "filterPattern": "?tickers ?Error ?error ?Traceback ?Task ?REPORT ?published ?skipped"}
            for _ in range(10):
                page = logs.filter_log_events(**kw)
                for ev in page.get("events") or []:
                    msg = ev["message"].strip()
                    if "apikey" in msg.lower() or "X-Amz" in msg:
                        continue
                    r.log("%s %s" % (datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), msg[:400]))
                    n += 1
                    if n >= 80:
                        break
                if n >= 80 or not page.get("nextToken"):
                    break
                kw["nextToken"] = page["nextToken"]
            r.log("%d log lines" % n)
        except Exception as e:  # noqa: BLE001
            r.log("logs: %s %s" % (type(e).__name__, str(e)[:200]))
        r.log("checked at %s" % datetime.now(timezone.utc).isoformat(timespec="seconds"))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
