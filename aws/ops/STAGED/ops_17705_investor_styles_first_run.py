#!/usr/bin/env python3
"""ops 17705 - the first live build of justhodl-investor-styles (Khalid Dec 24 19:03 UTC: "build an engine that would pick stocks and
etfs and different assets classes and allocations based on different famous investors style").

  1. waits until the engine is deployed at the version in the repository
  2. retries 0; its daily schedule goes into the bucket's schedule manifest (backup in the private bucket) and is on
  3. compares the figures the picks rest on (price to earnings, market value) with the factor book's, company by company
  4. builds the books once, unless they exist already, and runs the deployed engine on them without writing"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
NAME, FN = "ops_17705_investor_styles_first_run", "justhodl-investor-styles"
BUCKET, PRIV, T0 = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import lambda_function as E
    import bank_enrich
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=880, retries={"max_attempts": 0}))

        def deployed():
            try:
                g = lam.get_function(FunctionName=FN)
                if g["Configuration"].get("LastUpdateStatus") != "Successful" or g["Configuration"]["State"] != "Active":
                    return False
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return '"%s"' % E.VERSION in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        while not deployed() and time.time() - T0 < 900:
            time.sleep(10)
        if not check(deployed(), "%s %s is deployed" % (FN, E.VERSION)):
            sys.exit(1)
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if x["name"] == FN + "-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m["schedules"]}:
            s3.put_object(Bucket=PRIV, Key="backups/investor-styles-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        kept, real_finish = {}, E.finish

        def finish(w, *a, **k):
            kept["w"] = w
            return real_finish(w, *a, **k)
        E.finish = finish
        have = E.get_json(E.BANK + "state.json.gz")
        doc, trades, _ = E.seed(r.log, dry=bool(have))
        r.log("books existed already: %s" % bool(have))
        w = kept["w"]
        book = {x["symbol"]: x for x in bank_enrich.rows(["symbol", "pe", "ev_ebitda", "mcap", "revenue_growth"])}
        mm = len(w.months) - 1
        for col, name in (("pe", "pe"), ("ev_ebitda", "ev_ebitda"), ("mcap", "mcap")):
            q, far = [], []
            for t in w.rows[mm]:
                a, b = w.f(mm, t, col), (book.get(t) or {}).get(name)
                if a and b and b > 0:
                    q.append(a / b)
                    if not 0.6 < a / b < 1.67:
                        far.append(t)
            q.sort()
            r.log("%s here against the factor book: %d companies, middle %.3f, tenth %.2f, ninetieth %.2f, far apart %d: %s" % (col, len(q), q[len(q) // 2], q[len(q) // 10], q[9 * len(q) // 10], len(far), far[:25]))
        held = sorted({h["t"] for d in doc["styles"].values() for h in d["holdings"] if h["kind"] == "stock"})
        bad = [(t, round(w.f(mm, t, "pe") or 0, 1), round((book.get(t) or {}).get("pe") or 0, 1)) for t in held if t in w.rows[mm] and (book.get(t) or {}).get("pe") and w.f(mm, t, "pe") and not 0.6 < w.f(mm, t, "pe") / book[t]["pe"] < 1.67]
        r.log("held names whose price to earnings is far from the book's: %s" % bad)
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b'{"dry": true}')
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-1800:])
        check(not a.get("FunctionError"), "the deployed engine finished: %s" % out[:800])
        d = E.get_json(E.DOC)
        check(d and len(d["styles"]) == 13, "page document as of %s, live from %s" % (d["as_of"], d["live_from"]))
        for n, x in d["styles"].items():
            if x["filing"]:
                r.log("%s and %s: %d of %d names in both: %s" % (n, x["filing"]["manager"], len(x["filing"]["shared"]), len(x["holdings"]), [(z["t"], z["pct"]) for z in x["filing"]["shared"]]))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
