#!/usr/bin/env python3
"""ops 17301 - read-only: daily Treasury yields since 1979, the VIX, Treasury's par curve bank and every investor class workbook
since 2000, to set beside the auction history of ops 17300 (Khalid Dec 24 14:21 UTC). Writes nothing in AWS; sealed parcel."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path
import base64
import gzip
import json
import re
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
API = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&observation_start=1979-01-01&api_key=%s"
FRED = ("DGS3MO", "DGS6MO", "DGS1", "DGS2", "DGS3", "DGS5", "DGS7", "DGS10", "DGS20", "DGS30", "DTB3", "DTB6", "DTB1YR", "DTB4WK", "DGS1MO", "VIXCLS", "DFF", "BAA10Y", "TEDRATE")


def get(url, timeout=90, tries=3):
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"}), timeout=timeout) as x:
                b = x.read()
            return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception:  # noqa: BLE001
            time.sleep(3 * (i + 1))
    return b""


def main():
    from ops_report import report
    from sealed_report import seal
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "xlrd"], check=False)
    with report("ops_17301_auction_history_yields") as r:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        out = {"fred": {}}

        def fred(k):
            b = get(API % (k, key))
            try:
                return k, [[x["date"], float(x["value"])] for x in json.loads(b)["observations"] if x["value"] not in (".", "")]
            except Exception as ex:  # noqa: BLE001
                return k, []
        with ThreadPoolExecutor(3) as ex:
            for k, v in ex.map(fred, FRED):
                out["fred"][k] = v
        r.log("; ".join("%s %d %s..%s" % (k, len(v), v[0][0] if v else "", v[-1][0] if v else "") for k, v in out["fred"].items()))
        b = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/treasury-par/curve.json.gz")["Body"].read()
        out["par"] = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)["rows"]
        import xlrd
        html = get("https://home.treasury.gov/data/investor-class-auction-allotments").decode("utf-8", "replace")
        for l in sorted(set(re.findall(r'href=["\']?([^"\'\s>]+\.(?:xls|xlsx))', html, re.I))):
            bk = get("https://home.treasury.gov" + l)
            try:
                wb = xlrd.open_workbook(file_contents=bk)
                for sh in wb.sheets():
                    rows = [sh.row_values(i) for i in range(sh.nrows)]
                    r.log("%s | %s: %d rows" % (l.rsplit("/", 1)[-1], sh.name, len(rows)))
                    for q in rows[:9] + rows[-2:]:
                        r.log("   %s" % json.dumps(q)[:420])
                    out.setdefault("ic", {})[l.rsplit("/", 1)[-1] + "|" + sh.name] = rows
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %d bytes %r" % (l, len(bk), ex))
        raw = gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)
        r.log("sealed parcel %d bytes" % len(raw))
        text = seal(base64.b64encode(raw).decode(), (ROOT / "aws/ops/checks/sealed_report_173.pem").read_text())
        r.lines += ["<!-- SEALED"] + text.splitlines() + ["SEALED-END -->"]


if __name__ == "__main__":
    main()
