#!/usr/bin/env python3
"""ops 7440 - APPLY: the daily report (justhodl-daily-report-v3) asks the warehouse FIRST for its 198 daily-bar requests.

Why: since the Massive cancel the free plan answers /v2/aggs with HTTP 429 after a few calls; today's run
(2026-12-11 16:41 UTC) compiled 34 of 198 stocks, 164 errors all HTTP_429. The report was kept in "auto" by ops 7278
only because Massive still answered; ops 7187 rehearsed this exact mode ("C: the warehouse first": 198 of 198
retained, Massive asked once, 197 compiled, every original kept under the name warehouse).

One change to one small object: data/warm/polygon-full/_switch.json gets modes["justhodl-daily-report-v3"] = "first"
("modes" is read last by massive_standin.mode, so it wins over "except"). Every other key is left as it was.
TO GO BACK: delete that one key from "modes" (the doc's to_go_back_7440 says so). Then the report is invoked once and
data/report.json is read back. Findings are recorded and the run ends green; it exits 1 only when it cannot run.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7440_daily_report_warehouse_first"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-daily-report-v3"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    with report(NAME) as r:
        now = datetime.now(timezone.utc)
        r.heading("7440 - the daily report asks the warehouse first, %s (APPLY)" % now.isoformat(timespec="seconds"))
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read()
            doc = json.loads(raw)
        except Exception as e:                      # noqa: BLE001
            r.fail("cannot read the switch: %s" % type(e).__name__)
            return 1
        r.log("the switch before: massive=%s except=%s modes=%s set_by=%s" % (doc.get("massive"), doc.get("except"), doc.get("modes"), doc.get("set_by")))
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/backups/switch-20261211/_switch.before-7440.json", Body=raw,
                      ContentType="application/json", CacheControl="no-store")
        r.log("backup: data/backups/switch-20261211/_switch.before-7440.json")
        modes = dict(doc.get("modes") or {})
        modes[FN] = "first"
        doc["modes"] = modes
        doc["mode_added_7440"] = {"engine": FN, "mode": "first", "at": now.isoformat(timespec="seconds"), "by": NAME,
                                  "why": "Massive's free plan answers its 198 daily-bar requests with HTTP 429; the warehouse first was rehearsed in ops 7187"}
        doc["to_go_back_7440"] = "remove modes['%s']" % FN
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=json.dumps(doc, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        (r.ok if (back.get("modes") or {}).get(FN) == "first" and back.get("massive") == doc.get("massive") else r.fail)(
            "the switch read back: massive=%s, modes=%s, except=%s" % (back.get("massive"), back.get("modes"), back.get("except")))

        r.section("one run of the daily report")
        time.sleep(5)
        t0 = time.time()
        try:
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = resp["Payload"].read().decode("utf-8", "replace")
            r.log("invoke %.0fs status=%s error=%s payload=%s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), body[:600]))
        except Exception as e:                      # noqa: BLE001
            r.fail("invoke failed: %s %s" % (type(e).__name__, str(e)[:300]))
        try:
            rep = json.loads(s3.get_object(Bucket=BUCKET, Key="data/report.json")["Body"].read())
        except Exception as e:                      # noqa: BLE001
            r.fail("cannot read data/report.json: %s" % type(e).__name__)
            return 0
        q = rep.get("market_measurement_quality") or {}
        errs = q.get("errors") or {}
        kinds = {}
        for v in errs.values():
            kinds[str(v)] = kinds.get(str(v), 0) + 1
        keys = {k: q.get(k) for k in q if k not in ("errors", "equity_universe")}
        r.log("report generated_at=%s status=%s" % (rep.get("generated_at") or rep.get("timestamp"), rep.get("status")))
        r.log("quality: %s" % json.dumps(keys, default=str)[:1200])
        r.log("errors: %d %s" % (len(errs), kinds))
        compiled = q.get("equities_compiled")
        (r.ok if isinstance(compiled, int) and compiled >= 190 else r.warn if hasattr(r, "warn") else r.log)(
            "equities compiled: %s of %s" % (compiled, len(q.get("equity_universe") or [])))
        r.kv(compiled=compiled, errors=len(errs))
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
