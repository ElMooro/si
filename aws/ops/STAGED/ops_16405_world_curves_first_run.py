#!/usr/bin/env python3
"""ops 16405 - first live run of justhodl-world-curves (Khalid Dec 23 19:31 UTC, yield curves worldwide).

  1. waits until the engine is deployed at the version in the repository
  2. puts the Reserve Bank of Australia's older workbook (1995-2013, read by ops 16401) into the engine's private bank
  3. retries 0; its daily schedule goes into the bucket's schedule manifest (backup in the private bucket) and is on
  4. runs it once and checks what it wrote; then provider series builds the "worldcurves" series for search and the chart
Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-world-curves/source"))
NAME, FN = "ops_16405_world_curves_first_run", "justhodl-world-curves"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()


def seed_australia(s3, r):
    """the Reserve Bank's older workbook, 1995-2013, into the engine's private bank (once)"""
    import wc_core as C
    key = "world-curves-bank/v1/rba_before_2013.json.gz"
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
    except Exception:  # noqa: BLE001 - not there yet
        rows = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/world-curves/_dev/rba.json")["Body"].read()))
        head = next(x for x in rows if x[0].startswith("Mnemonic"))
        out = {}
        for j, c in enumerate(head):
            if re.match(r"FCMYGBAG\d+D$", c):
                q = []
                for x in rows:
                    if re.match(r"\d{4}-\d\d-\d\d$", x[0]) and len(x) > j:
                        try:
                            q.append((x[0], float(x[j])))
                        except ValueError:
                            pass
                out[c] = C.rows(q, "D")
        s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(json.dumps({"on": "2026-12-23", "v": out}).encode()), ContentType="application/gzip")
        r.log("Australia before 2013: %s" % {k: [len(v), v[0], v[-1]] for k, v in out.items()})


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    want = re.search(r'VERSION = "[^"]+", "([^"]+)"', (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()).group(1)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0}))

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def deployed():
            try:
                g = lam.get_function(FunctionName=FN)
                if g["Configuration"].get("LastUpdateStatus") != "Successful" or g["Configuration"]["State"] != "Active":
                    return False
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return '"%s"' % want in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        while not deployed() and time.time() - T0 < 600:
            time.sleep(15)
        if not check(deployed(), "%s %s is deployed" % (FN, want)):
            sys.exit(1)
        seed_australia(s3, r)
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if x["name"] == FN + "-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m["schedules"]}:
            s3.put_object(Bucket=PRIV, Key="backups/world-curves-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-3900:])
        if not check(not a.get("FunctionError"), "the run finished: %s" % out[:200]):
            r.log(out[:3000])
            sys.exit(1)
        d = doc("data/world-curves.json")
        r.log("notes %s" % json.dumps(d["notes"]))
        for x in d["build_notes"]:
            r.log("build: " + x)
        for x in d["read"]:
            r.log("read: " + x)
        for x in d["late"]:
            r.log("starts after 1996: %s" % x)
        for x in d["lines"]:
            r.log("%s | %s | %s on %s %s | since %s daily %s | 1Y %s 1M %s | low %s high %s | %s | %s %s" % (x["id"], x["s"], x["v"], x["date"], x["freq"], x["from"], x["daily_from"], x["moves"]["1Y"], x["moves"]["1M"], x["low"], x["high"], x["state"], json.dumps(x.get("fx")), "STALE" if x["stale"] else ""))
        r.log(json.dumps(d["tests"])[:6000])
        r.log("curves %s" % [[c["cc"], len(c["now"]), len(c["ago"])] for c in d["curves"]])
        check(d["count"]["lines"] >= 155 and d["count"]["since96"] >= 130, "lines: %s" % d["count"])
        check(not [x for x in d["notes"]], "every source answered: %s" % list(d["notes"]))
        t1 = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["worldcurves"], "force": True}).encode())
        v, t2 = {}, time.time()
        while time.time() - t2 < 420:
            time.sleep(10)
            v = (doc("data/library/x/index.json").get("providers") or {}).get("worldcurves") or {}
            if (v.get("built_at") or "") > t1:
                break
        check(v.get("status") == "built" and (v.get("built_at") or "") > t1, "search and chart: %s series %s" % (v.get("series"), [(c["name"], c["n"]) for c in v.get("categories") or []]))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
