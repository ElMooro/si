#!/usr/bin/env python3
"""ops 9803 - justhodl-regime-board with the wider universe (today's S&P 500 members and the largest ETFs from the asset
picker's bank while the risk engine's bank is empty), plus a copy of every input for offline study of the method.

Khalid, 2026-12-17 05:34 UTC: "best assets, best stocks best etfs to hold and how much should you expect from them ...
It shoudl run against history before presenting it".

  1. waits for the deploy (up to 60 min)
  2. FMP: which long-lived funds that cover the years before the Europe, emerging-markets and REIT ETFs are served
  3. runs the engine with {"dump": true}: every input (readings, monthly prices, S&P 500 members month by month) is
     written to the engine's private bank; this op copies it to aws/ops/reports/9803-regime-inputs.json.gz
  4. runs the engine for real (public docs), logs coverage, notes and the test
No keys are printed.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9803_regime_board_wider_universe_and_inputs"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-regime-board"
DUMP = "regime-board-bank/v1/inputs.json.gz"
OUT = ROOT / "aws" / "ops" / "reports" / "9803-regime-inputs.json.gz"
PUSHED = datetime(2026, 12, 17, 6, 50, 0, tzinfo=timezone.utc)
FUNDS = ["VEIEX", "VEMAX", "FEMKX", "PRMSX", "VEURX", "VEUSX", "FIEUX", "PRESX", "VGSIX", "VGSLX", "FRESX", "CSRSX",
         "NAESX", "VTMGX", "VFISX", "VFITX", "VUSTX", "VIPSX", "VFICX", "VWEHX", "PCRIX"]
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    from managed_secret import managed_secret
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fails = []
    with report(NAME) as r:
        r.heading("ops 9803 - regime board: wider universe and a copy of its inputs")
        r.section("1. deploy")
        ready = False
        while time.time() - T0 < 60 * 60:
            try:
                fn = lam.get_function(FunctionName=FN)
                cfg = fn["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    # several deploys are queued: wait for the one that carries this change (the inputs copy)
                    import io
                    import zipfile
                    with urllib.request.urlopen(fn["Code"]["Location"], timeout=60) as resp:
                        z = zipfile.ZipFile(io.BytesIO(resp.read()))
                    src = z.read("lambda_function.py").decode("utf-8", "replace")
                    if 'VERSION = "1.1.3"' in src:
                        r.log("deployed %s (%s)" % (cfg["LastModified"], "1.1.3"))
                        ready = True
                        break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
        if not ready:
            r.fail("not deployed within 60 minutes")
            sys.exit(1)

        r.section("2. long-lived funds on FMP (first and last month served)")
        for sym in FUNDS:
            try:
                q = "symbol=%s&from=1985-01-01&to=2008-12-31&apikey=%s" % (sym, urllib.parse.quote(fmp or ""))
                url = "https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" + q
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-RegimeBoard/1.0"}), timeout=40) as resp:
                    d = json.loads(resp.read())
                ds = sorted(x["date"][:10] for x in d if isinstance(x, dict) and x.get("date")) if isinstance(d, list) else []
                r.log("%-6s %s" % (sym, ("%s to %s (%d days)" % (ds[0], ds[-1], len(ds))) if ds else "not served"))
            except Exception as e:  # noqa: BLE001
                r.log("%-6s error %s" % (sym, type(e).__name__))

        def invoke(payload):
            t = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps(payload).encode(), LogType="Tail")
            body = resp["Payload"].read().decode("utf-8", "replace")
            r.log("invoke %s: %.0f s, function error: %s" % (json.dumps(payload), time.time() - t, resp.get("FunctionError")))
            if resp.get("FunctionError"):
                r.fail(body[:2000])
                r.log(base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-3000:])
                fails.append("invoke")
                return None
            return json.loads(body)

        r.section("3. inputs copy")
        out = invoke({"dump": True})
        if out:
            r.log(json.dumps(out)[:4000])
            b = s3.get_object(Bucket=BUCKET, Key=DUMP)["Body"].read()
            OUT.write_bytes(b)
            r.log("copied %s: %.1f MB" % (OUT.name, len(b) / 1e6))
            subprocess.run(["git", "add", "-f", str(OUT)], cwd=str(ROOT), check=False)
            cov = out.get("coverage") or {}
            (r.ok if cov.get("stocks", 0) >= 600 else r.fail)("stocks %s (current members plus former members with prices)" % cov.get("stocks"))
            (r.ok if cov.get("etfs", 0) >= 80 else r.fail)("ETFs %s" % cov.get("etfs"))
            (r.ok if cov.get("industries", 0) >= 12 else r.warn)("industries %s" % cov.get("industries"))

        r.section("4. the real run")
        out = invoke({})
        if out:
            r.log(json.dumps(out)[:1500])
            b = s3.get_object(Bucket=BUCKET, Key="data/regime-board.json")["Body"].read()
            try:
                doc = json.loads(b)
            except Exception:  # noqa: BLE001
                import gzip
                doc = json.loads(gzip.decompress(b))
            r.log("coverage %s" % doc.get("coverage"))
            r.log("notes %s" % json.dumps(doc.get("notes"))[:1500])
            r.log("splices %s" % json.dumps((doc.get("sources") or {}).get("splices"))[:1500])
            r.log("sp500 history %s" % json.dumps(doc.get("sp500_history"))[:1200])
            for g, rows in (doc.get("tables") or {}).items():
                r.log("%s: %s" % (g, [(x["s"], x.get("hold"), x.get("score")) for x in rows[:8]]))
            for g, tst in (doc.get("test") or {}).items():
                r.log("test %s: ic %s | record %s | portfolio %s" % (g, json.dumps(tst.get("ic")), json.dumps({k: v for k, v in (tst.get("record") or {}).items() if k != "eras"}), json.dumps(tst.get("portfolio"))))
            r.log("method used: %s" % doc.get("method_used"))
            for g, e in (doc.get("edge") or {}).items():
                r.log("edge %s: %s" % (g, json.dumps(e)))
            for g, c in (doc.get("compare") or {}).items():
                for name, x in c.items():
                    r.log("compare %s %s: ic %s | record %s | portfolio %s" % (g, name, json.dumps(x.get("ic")), json.dumps(x.get("record")), json.dumps(x.get("portfolio"))))
            r.log("blend weights today %s" % json.dumps(doc.get("blend"))[:3000])
            r.log("elapsed %s s" % doc.get("elapsed_seconds"))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
