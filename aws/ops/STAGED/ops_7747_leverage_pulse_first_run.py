#!/usr/bin/env python3
"""ops 7747 - first run of justhodl-leverage-pulse 1.0.0 (margin debt and 3x funds for the desktop side bar).

Khalid, 2026-12-13: "On the side panel post also margin and also how much money is pouring into 3x bullish and bearish
etfs and how the 3x bullish and 3x inverse etfs are performing".
  A. waits for the function to deploy, invokes it once (writes data/leverage-pulse.json, -history.json and banks
     FINRA's months at data/warm/finra-margin/history.json), reads back
  B. checks the alarm board page is served on the site (read-only)
No key is logged.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7747_leverage_pulse_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-leverage-pulse"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7747 - leverage pulse first run")
        r.section("A. first run")
        deadline = time.time() + 3600
        ok = False
        while time.time() < deadline:
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                    ok = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not ok:
            r.fail("function not deployed within 60 minutes")
        else:
            r.kv(memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), modified=cfg.get("LastModified"))
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            payload = json.loads(resp["Payload"].read() or b"{}")
            r.kv(seconds=round(time.time() - t0, 1), function_error=resp.get("FunctionError"))
            r.ok("result: %s" % json.dumps(payload)[:1500])
            try:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/leverage-pulse.json")["Body"].read())
                r.ok("headline: %s" % doc.get("headline"))
                m = doc.get("margin") or {}
                r.section("margin debt")
                r.kv(month=m.get("month"), debt_b=m.get("debt_b"), yoy_pct=m.get("yoy_pct"), yoy_b=m.get("yoy_b"), mom_pct=m.get("mom_pct"),
                     pace=m.get("pace"), yoy_rank=m.get("yoy_rank"), level=m.get("level"), since=m.get("since"), months=len(m.get("series") or []))
                r.ok("record %s; source %s" % (json.dumps(m.get("record")), json.dumps(m.get("source"))[:400]))
                for w in m.get("why") or []:
                    r.ok("why: " + w)
                for p in m.get("peaks") or []:
                    r.ok("peak %s" % json.dumps(p))
                t = doc.get("three_x") or {}
                r.section("3x funds")
                r.ok("lean: %s; flows %s" % (t.get("lean"), json.dumps(t.get("flows"))))
                r.ok("perf %s" % json.dumps(t.get("perf")))
                for w in t.get("why") or []:
                    r.ok("why: " + w)
                for f in (t.get("top_bull") or []) + (t.get("top_bear") or []):
                    r.ok("%s %s aum %.2fB 1M %s perf %s" % (f["t"], f["side"], (f.get("aum") or 0) / 1e9, f.get("m1"), json.dumps(f.get("perf"))))
                r.kv(missing_prices=json.dumps(doc.get("missing_prices")), duration=doc.get("duration_s"))
                b = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/finra-margin/history.json")["Body"].read())
                ks = sorted(b)
                r.kv(bank_months=len(ks), bank_first=ks[0] if ks else None, bank_last=ks[-1] if ks else None)
            except Exception as e:  # noqa: BLE001
                r.fail("read back: %s" % e)
        r.section("B. alarm board page")
        try:
            req = urllib.request.Request("https://justhodl.ai/alarm-board.html", headers={"User-Agent": "JustHodl-ops/1.0"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                html = resp.read().decode("utf-8", "ignore")
            r.ok("status %s, %d bytes, has script %s, title %s" % (resp.status, len(html), "jh-alarm-board.js" in html,
                                                                     html.split("<title>")[1].split("</title>")[0] if "<title>" in html else None))
        except Exception as e:  # noqa: BLE001
            r.fail("alarm board page: %s" % e)


if __name__ == "__main__":
    main()
