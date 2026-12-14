#!/usr/bin/env python3
"""ops 7755 - justhodl-alarm-board 1.1.0: banks' borrowing from the Fed in the liquidity block.

Khalid, 2026-12-14: total borrowing of depository institutions from the Fed going exponential came with past crises,
monitor it for stress. Waits for the 1.1.0 deploy, invokes the function once, reads back the two new parts
(fed_lending_rise, fed_lending) with their episodes. No key is logged.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7755_fed_lending_alarm"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-alarm-board"
SINCE = "2026-12-14T01:27"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7755 - Fed lending alarm")
        r.section("A. deploy")
        deadline = time.time() + 1200
        cfg = None
        while time.time() < deadline:
            cfg = lam.get_function_configuration(FunctionName=FN)
            if cfg.get("LastModified", "")[:16] >= SINCE and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                break
            time.sleep(20)
        r.kv(modified=cfg.get("LastModified"), since=SINCE)
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        payload = json.loads(resp["Payload"].read() or b"{}")
        r.kv(function_error=resp.get("FunctionError"))
        r.ok("result: %s" % json.dumps(payload)[:800])
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/alarm-board.json")["Body"].read())
        r.kv(version=doc.get("version"), missing=json.dumps(doc.get("missing")), headline=doc.get("headline"))
        r.section("B. liquidity block")
        for b in doc.get("blocks") or []:
            if b["id"] != "liquidity":
                continue
            r.ok("block %s score %s flagged %s of %s" % (b["band"], b.get("score"), b.get("flagged"), b.get("parts")))
            for m in b.get("measures") or []:
                r.ok("%s | %s | rank %s | %s %s on %s" % (m["id"], m["band"], m.get("rank"), m.get("value"), m.get("unit"), m.get("date")))
                if m["id"].startswith("fed_lending"):
                    r.ok("  why: %s" % m.get("why"))
                    r.ok("  worst: %s since %s level_bn %s rise_bn %s" % (json.dumps(m.get("worst")), m.get("since"), m.get("level_bn"), m.get("rise_bn")))
                    for e, p in (m.get("episodes") or {}).items():
                        r.ok("  episode %s: %s" % (e, json.dumps(p)))
            if not any(m["id"] == "fed_lending_rise" for m in b.get("measures") or []):
                r.fail("fed_lending_rise missing from the liquidity block")
        try:
            h = json.loads(s3.get_object(Bucket=BUCKET, Key="data/alarm-board-history.json")["Body"].read())
            lq = (h.get("blocks") or {}).get("liquidity") or {}
            wk = h.get("weeks") or []
            for day in ("2007-09-05", "2008-01-23", "2008-10-15", "2019-09-18", "2020-03-25", "2023-03-22"):
                i = max((j for j, w in enumerate(wk) if w <= day), default=None)
                if i is not None:
                    r.ok("history %s: liquidity score %s level %s" % (wk[i], (lq.get("score") or [None])[i], (lq.get("level") or [None] * (i + 1))[i]))
        except Exception as e:  # noqa: BLE001
            r.warn("history read: %s" % e)


if __name__ == "__main__":
    main()
