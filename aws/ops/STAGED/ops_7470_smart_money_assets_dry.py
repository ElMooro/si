#!/usr/bin/env python3
"""ops 7470 - read-only: the every-asset smart money footprints (justhodl-smart-money-footprints 1.1.0) as a dry run.

Khalid, 2026-12-11 20:22 UTC: "You should expand it to include etfs, gold, silver, metal, crypto, etfs inflows and
outflows , leverage and every asset".

Waits until the function runs the repository's code, then runs it with dry_run (it writes nothing and logs no
signal) and records every asset market's legs, the ETFs and futures it read, the ETF summary, the classes and the
leverage panel. Changes nothing. Ends green unless it cannot run.
"""
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7470_smart_money_assets_dry"
FP = "justhodl-smart-money-footprints"
FILES = ("lambda_function.py", "fp_build.py", "fp_assets.py")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    with report(NAME) as r:
        r.heading("ops 7470 - every-asset smart money footprints, dry run (read-only)")
        r.section("A. the deployed code")
        same, deadline = False, time.time() + 900
        while time.time() < deadline:
            try:
                info = lam.get_function(FunctionName=FP)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:     # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FP / "source" / n).read_bytes() for n in FILES)
                if same and info["Configuration"].get("State") == "Active" and info["Configuration"].get("LastUpdateStatus") in (None, "Successful"):
                    break
            except Exception as e:  # noqa: BLE001
                r.log("not readable yet: %s" % type(e).__name__)
            time.sleep(30)
        if not same:
            r.warn("the function does not run the repository's code yet; the dry run was not made")
            return
        r.ok("%s runs the repository's code (%s)" % (FP, ", ".join(FILES)))
        r.section("B. dry run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FP, InvocationType="RequestResponse", Payload=json.dumps({"dry_run": True, "trigger": "ops-7470-dry"}).encode())
        raw = resp["Payload"].read() or b"{}"
        dry = json.loads(raw)
        r.log("dry run %.0f s; function error %s; %d bytes" % (time.time() - t0, resp.get("FunctionError"), len(raw)))
        if resp.get("FunctionError"):
            r.warn("the dry run failed: %s" % clean(raw.decode("utf-8", "replace"))[:1500])
            return
        for s in dry.get("sources") or []:
            r.log("source %s: used %s, %s days old%s" % (s[0], s[1], s[2], "" if s[1] else " (%s)" % s[3]))
        r.log("stocks %s, ETF files %s, run %s s" % (dry.get("stocks"), dry.get("etf_files"), dry.get("run_seconds")))
        r.log("ETFs: %s" % json.dumps(dry.get("etfs")))
        r.section("C. markets: id, score, legs, legs read, plain ETFs, futures")
        for m in dry.get("markets") or []:
            r.log("%s" % json.dumps(m))
        r.section("D. classes")
        for c in dry.get("classes") or []:
            r.log(json.dumps(c))
        r.section("E. leverage and signals")
        r.log(clean(json.dumps(dry.get("leverage")))[:3000])
        r.log("asset signals that would be logged: %s" % dry.get("asset_signals_would_log"))
        r.log("stock top buying %s" % dry.get("top_buying"))
        r.ok("dry run done; nothing written")


if __name__ == "__main__":
    main()
