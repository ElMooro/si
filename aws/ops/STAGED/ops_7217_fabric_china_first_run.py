#!/usr/bin/env python3
"""ops 7217 - APPLY ONCE: first run of the two repaired engines, so their documents are back today.

justhodl-signal-fabric 2.3 and justhodl-china-liquidity (repaired transport) were deployed at ~16:10 UTC 2026-12-03
(commit e844b947). Their own schedules would bring the documents back at 00:10 UTC (fabric) and 14:30 UTC tomorrow
(China). This op checks the deployed code is the repaired one and, only then, runs each engine ONCE by hand - a
one-off run outside the once-a-day schedule, disclosed to the owner - and reads what each published.

NEVER re-run as a check: every run of this op runs both engines again. Use the engines' documents instead.
No key is read; log lines are masked; a signed code address is used and never logged.
"""
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.request
import zipfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7217_fabric_china_first_run"
BUCKET = "justhodl-dashboard-live"
BOUND = 16 * 1024 * 1024
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{28,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def deployed_source(lam, fn, member="lambda_function.py"):
    info = lam.get_function(FunctionName=fn)
    with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
        raw = resp.read()
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        return z.read(member).decode("utf-8", "replace"), info["Configuration"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=200, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7217 - first run of the repaired signal fabric and China liquidity engines (apply once)")

        r.section("A. the deployed code is the repaired code")
        fab_src, fab_cfg = deployed_source(lam, "justhodl-signal-fabric")
        cn_src, cn_cfg = deployed_source(lam, "justhodl-china-liquidity")
        fab_ok = "VERSION = '2.3'" in fab_src and "def packet_ref(" in fab_src and "'packet': deepcopy(packet)" not in fab_src
        cn_ok = "def _ask(" in cn_src and "def _gone(" in cn_src and "_ASK_LIMIT = 60" in cn_src
        r.log("justhodl-signal-fabric: code of %s; 2.3 by reference: %s" % (str(fab_cfg.get("LastModified"))[:19], fab_ok))
        r.log("justhodl-china-liquidity: code of %s; repaired transport: %s; timeout %ss" % (str(cn_cfg.get("LastModified"))[:19], cn_ok, cn_cfg.get("Timeout")))
        if not (fab_ok and cn_ok):
            r.fail("the deployed code is not the repaired code: nothing was run")
            return

        def before(key):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                return h["LastModified"], h["ContentLength"]
            except Exception:  # noqa: BLE001
                return None, 0

        def last_lines(fn, since_ms, needles):
            out = []
            try:
                for s in logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=2).get("logStreams", []):
                    for e in logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=s["logStreamName"], startTime=since_ms, limit=200, startFromHead=True).get("events", []):
                        m = e.get("message") or ""
                        if any(n in m for n in needles):
                            out.append(clean(m)[:700])
            except Exception as e:  # noqa: BLE001
                out.append("log not read: %s" % type(e).__name__)
            return out

        r.section("B. the signal fabric, run once")
        was = {k: before(k) for k in ("data/signal-fabric.json", "data/feature-bus.json", "data/fabric-events.json")}
        t0 = time.time()
        resp = lam.invoke(FunctionName="justhodl-signal-fabric", InvocationType="RequestResponse", Payload=b"{}")
        body = resp["Payload"].read().decode("utf-8", "replace")
        r.log("ran %.0f s; status %s; function error %s; returned %s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), clean(body)[:200]))
        fresh_fab = False
        for key, (when, n) in was.items():
            now_when, now_n = before(key)
            wrote = now_when is not None and (when is None or now_when > when)
            r.log("%-28s was %s, %s B  ->  %s, %s B (%.1f%% of the bound)%s" % (key, str(when)[:19], format(n, ","), str(now_when)[:19], format(now_n, ","), 100.0 * now_n / BOUND, "" if wrote else "  NOT REWRITTEN"))
            if key == "data/signal-fabric.json":
                fresh_fab = wrote
        if fresh_fab:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/signal-fabric.json")["Body"].read())
            r.log("published: version %s, generated_at %s, tickers %s, conflicts %s, source_packets %s; contributions %s" % (
                doc.get("version"), str(doc.get("generated_at"))[:19], doc.get("n_tickers"), doc.get("n_conflicts"), doc.get("source_packets"),
                json.dumps({k: v for k, v in (doc.get("source_stats") or {}).items() if v})))
            whole = [k for k, v in (doc.get("source_context") or {}).items() if "packet" in v]
            r.log("whole source copies in the published document: %s" % (whole or "none"))
        for line in last_lines("justhodl-signal-fabric", int(t0 * 1000) - 2000, ('"ok"', "WARN", "Traceback", "Error")):
            r.log("  engine: " + line)

        r.section("C. China liquidity, run once")
        was = {k: before(k) for k in ("data/china-liquidity.json", "data/china-liquidity-history.json", "pboc/afre-flow-cache.json")}
        t0 = time.time()
        resp = lam.invoke(FunctionName="justhodl-china-liquidity", InvocationType="RequestResponse", Payload=b"{}")
        body = resp["Payload"].read().decode("utf-8", "replace")
        took = time.time() - t0
        r.log("ran %.0f s; status %s; function error %s; returned %s" % (took, resp.get("StatusCode"), resp.get("FunctionError"), clean(body)[:260]))
        fresh_cn = False
        for key, (when, n) in was.items():
            now_when, now_n = before(key)
            wrote = now_when is not None and (when is None or now_when > when)
            r.log("%-36s was %s, %s B  ->  %s, %s B%s" % (key, str(when)[:19], format(n, ","), str(now_when)[:19], format(now_n, ","), "" if wrote else "  NOT REWRITTEN"))
            if key == "data/china-liquidity.json":
                fresh_cn = wrote
        for line in last_lines("justhodl-china-liquidity", int(t0 * 1000) - 2000, ("page references not asked", "refused", "failure context", "Traceback")):
            r.log("  engine: " + line)
        if fresh_cn:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/china-liquidity.json")["Body"].read())
            cn = ((doc.get("tsf") or {}).get("pboc_cn")) or {}
            r.log("published: generated_at %s, regime %s, series reviewed %s, copper YoY %s" % (
                str(doc.get("generated_at"))[:19], doc.get("regime"), len(((doc.get("measurement_review") or {}).get("series")) or {}), (doc.get("dr_copper") or {}).get("copper_yoy_pct")))
            r.log("PBoC CN release read: %s | period %s | flow %s | note %s" % (clean(cn.get("title"))[:60], cn.get("period"), cn.get("flow_trn_cny"), clean(cn.get("error"))[:70]))
            refs = cn.get("content_refs") or []
            r.log("the release page's references, as the walk recorded them (%d):" % len(refs))
            for ref in refs:
                ref = str(ref)
                mark = "  <- carries a fragment (#): refused by the recording transport before the repair" if "#" in ref else ("  <- another site" if "www.pbc.gov.cn" not in ref and "//pbc.gov.cn" not in ref else "")
                r.log("    %s%s" % (clean(ref.replace("http://www.pbc.gov.cn", ""))[:100], mark))
        r.kv(fabric_rewritten=fresh_fab, china_rewritten=fresh_cn, china_seconds=round(took), hand_runs=2,
             at=datetime.now(timezone.utc).isoformat()[:19])
        if fresh_fab and fresh_cn:
            r.ok("both engines published again")
        else:
            r.fail("an engine did not publish: fabric %s, china %s" % (fresh_fab, fresh_cn))


if __name__ == "__main__":
    main()
