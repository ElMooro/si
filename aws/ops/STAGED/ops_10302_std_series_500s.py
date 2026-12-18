"""ops 10302 - READ-ONLY (Dec 18): why /series?id=US10Y (DXY, HYYTW, ES1!, DE05Y, TOTAL) answered 500 after symdir 1.10.2.

Calls the live proxy for each id, then reads justhodl-symdir's last 40 minutes of error lines. Writes nothing.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = ["US10Y", "DXY", "HYYTW", "ES1!", "DE05Y", "TOTAL", "SPX", "AAPL", "ustpar:10Y", "TVC:DXY"]


def call(path):
    try:
        with urllib.request.urlopen(urllib.request.Request(PROXY + path, headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=60) as r:
            return r.status, r.read()[:4000]
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:1500]
    except Exception as e:  # noqa: BLE001
        return 0, str(e)[:300].encode()


def main():
    with report("ops_10302_std_series_500s") as r:
        r.heading("ops 10302 - /series 500s after symdir 1.10.2, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        lam = boto3.client("lambda", region_name="us-east-1")
        cfg = lam.get_function_configuration(FunctionName="justhodl-symdir")
        r.log("symdir description: %s | modified %s" % (cfg.get("Description", "")[:80], cfg.get("LastModified")))
        r.section("1. /series")
        for i in IDS:
            st, body = call("/series?id=%s&nocache=1" % urllib.parse.quote(i))
            try:
                d = json.loads(body)
                obs = d.get("obs") or d.get("points") or []
                r.log("%-12s %s n=%s last=%s src=%s std=%s err=%s" % (i, st, len(obs), obs[-1] if obs else None, str(d.get("source"))[:60], d.get("std_name"), str(d.get("error"))[:160]))
            except Exception:  # noqa: BLE001
                r.log("%-12s %s body=%s" % (i, st, body[:300]))
            time.sleep(1.5)
        r.section("2. /search?q=us10y")
        st, body = call("/symsearch?q=us10y&limit=5")
        r.log("%s %s" % (st, body[:600]))
        r.section("3. symdir errors, last 40 minutes")
        logs = boto3.client("logs", region_name="us-east-1")
        start = int((time.time() - 2400) * 1000)
        n = 0
        for pat in ("Traceback", "Error", "error"):
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-symdir", startTime=start, filterPattern=pat, limit=40).get("events", [])
            for e in ev[:25]:
                r.log("[%s] %s" % (pat, e["message"].strip()[:300]))
                n += 1
            if ev:
                break
        r.kv(error_lines=n)
        r.ok("probe done")


if __name__ == "__main__":
    main()
