"""ops 16802 (fold the weak institutional pages): put main's three engines in place (the fleet deploy queue is hours long; the
queued deploy later finds the same code), run each once and compare.

justhodl-institutions 1.3.2 rebuilds (new version) and writes data/institutions/followed.json + /followed/stocks.json;
justhodl-smart-money-holdings 2.0.0 and justhodl-whales 2.0 are then read from them.
"""
import io
import json
import pathlib
import sys
import time
import zipfile

import boto3
from botocore.config import Config

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"
NEED = {"justhodl-institutions": ("inst_build.py", 'VERSION = "1.3.2"'), "justhodl-smart-money-holdings": ("lambda_function.py", 'VERSION = "2.0.0"'), "justhodl-whales": ("lambda_function.py", '"schema": "2.0"')}


def main():
    from ops_report import report
    import _lambda_deploy_helpers as H
    s3 = boto3.client("s3")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0}))

    def doc(key):
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    with report("ops_16802_followed_managers_first_run") as r:
        for fn, (member, text) in NEED.items():
            src = ROOT / "aws" / "lambdas" / fn / "source"
            if text not in (src / member).read_text(encoding="utf-8"):
                raise SystemExit("main does not carry %s of %s" % (text, fn))
            z = H.build_zip(src)
            with zipfile.ZipFile(io.BytesIO(z)) as zf:
                names = zf.namelist()
            lam.update_function_code(FunctionName=fn, ZipFile=z)
            c = {}
            for _ in range(60):
                time.sleep(3)
                c = lam.get_function_configuration(FunctionName=fn)
                if c.get("LastUpdateStatus") == "Successful":
                    break
            r.log("%s: %s, %d bytes, %d files, %s MB, %s s" % (fn, c.get("LastUpdateStatus"), len(z), len(names), c.get("MemorySize"), c.get("Timeout")))
        before = doc("data/whales.json")
        for fn in ("justhodl-institutions", "justhodl-smart-money-holdings", "justhodl-whales"):
            t = time.time()
            a = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = a["Payload"].read().decode()[:1800]
            r.log("%s: %.0f s, error %s\n%s" % (fn, time.time() - t, a.get("FunctionError"), body))
            if a.get("FunctionError"):
                raise SystemExit("%s failed" % fn)
        f, st = doc("data/institutions/followed.json"), doc("data/institutions/followed/stocks.json")
        H, mg = doc("data/institutions.json"), doc("data/institutions/managers.json")
        c = mg["columns"]
        by = {row[c.index("cik")]: row for row in mg["rows"]}
        r.kv(period=f["period"], reported=len(f["managers"]), late=[x["name"] for x in f["late"]], stocks=len(st["stocks"]), totals=json.dumps(f["totals"]), pairs=len(f["pairs"]),
             followed_bytes=s3.head_object(Bucket=BUCKET, Key="data/institutions/followed.json")["ContentLength"], stocks_bytes=s3.head_object(Bucket=BUCKET, Key="data/institutions/followed/stocks.json")["ContentLength"],
             managers_in_all=H["totals"]["managers"], pages=mg["paged"])
        wrong = [m["name"] for m in f["managers"] if [m["value"], m["n"], m["net"]] != [by[m["cik"]][c.index(k)] for k in ("value", "n", "net")]]
        r.log("managers whose figure differs from the whole table: %s" % (wrong or "none"))
        for m in f["managers"][:12] + [x for x in f["managers"] if x["cik"] in (1067983, 2045724, 1045810, 2026053)]:
            r.log("%-32s %-8s $%.1fB %5d net %+.2fB puts %.2fB calls %.2fB top %s" % (m["name"], m["group"], m["value"] / 1e9, m["n"], m["net"] / 1e9, m["puts_usd"] / 1e9, m["calls_usd"] / 1e9, [h[0] for h in m["holdings"][:5]]))
        for k in ("bought", "sold", "started", "left", "most_held", "big_bets"):
            r.log("%s: %s" % (k, [[x["t"], round(x["net"] / 1e9, 2), x["holders"], x["buyers"], x["sellers"]] for x in f["boards"][k][:8]]))
        w, h = doc("data/whales.json"), doc("screener/smart-money-holdings.json")
        r.log("whales: %s managers, failed %s; inflow %s" % (w["n_whales_ok"], w["failed"], [[x["symbol"], round(x["conviction_flow_usd"] / 1e9, 2)] for x in w["boards"]["whale_inflow_leaders"][:8]]))
        r.log("whales before: %s; inflow %s" % (before.get("n_whales_ok"), [[x["symbol"], round(x["conviction_flow_usd"] / 1e9, 2)] for x in before["boards"]["whale_inflow_leaders"][:8]]))
        r.log("holdings: %s of %s managers, %s stocks, no report %s" % (h["n_funds_scanned"], h["n_funds_attempted"], h["n_symbols"], h["no_report_this_quarter"]))
        t = doc("data/institutions/t/NVDA.json")
        r.log("NVDA followed: %s" % [[x[1], x[3], x[7]] for x in t["followed"][:6]])


main()
