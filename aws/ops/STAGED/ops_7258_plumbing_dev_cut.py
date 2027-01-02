#!/usr/bin/env python3
"""ops 7258 - read only, re-runnable: a cut of real data to build the plumbing gauges against.

The three Federal Reserve daylight-overdraft files and the New York Fed reserve-demand-elasticity workbook as published
today (four requests under an honest client name), the OFR hedge-fund-monitor series the bank already holds that the
gauges will read, and the Treasury constant-maturity yields the warehouse serves. The cut travels in this report as
DATA blocks; nothing is written to the bucket; no engine is run.
"""
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7258_plumbing_dev_cut"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "JustHodl-ops/1.0 (plumbing data study; https://justhodl.ai)", "Accept": "*/*"}
FILES = {"rde.xlsx": "https://www.newyorkfed.org/medialibrary/Research/Interactives/Data/elasticity/download-data",
         "psr_dlod.txt": "https://www.federalreserve.gov/paymentsystems/files/psr_dlod.txt",
         "psr_dlodpeakqtr.txt": "https://www.federalreserve.gov/paymentsystems/files/psr_dlodpeakqtr.txt",
         "psr_dlodavgqtr.txt": "https://www.federalreserve.gov/paymentsystems/files/psr_dlodavgqtr.txt"}
PICK = re.compile(r"^(SCOOS-|FICC-|TFF-.*(POS10YREQV|TREAS|DV01)|FPF-ALLQHF_(GAV_SUM|NAV_SUM|GNE_SUM|FINANCINGLIQUID|GAVN10_(LEVERAGERATIO|BORROWING))|FPF-BORROW_|FPF-COLLATERALTYPE|"
                  r"FPF-STRATEGY_(RV|MACRO|MULTI|CREDIT|EQUITY)_(LEVERAGERATIO_GAVWMEAN|BORROWING_SUM|NAV_SUM|GAV_SUM)$)")
CMT = "DGS1MO DGS3MO DGS6MO DGS1 DGS2 DGS3 DGS5 DGS7 DGS10 DGS20 DGS30".split()


def block(r, name, raw):
    text = base64.b64encode(raw).decode()
    r.lines.append("<!-- DATA %s %d bytes" % (name, len(raw)))
    r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
    r.lines.append("DATA-END -->")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7258 - a cut of real data for the plumbing gauges (read only)")
        r.section("1. the four published files")
        for name, url in FILES.items():
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as resp:
                    raw = resp.read(4_000_000)
                r.ok("%s: %s bytes" % (name, format(len(raw), ",")))
                block(r, name, raw if name.endswith(".xlsx") else gzip.compress(raw, 9))
            except Exception as e:  # noqa: BLE001
                r.fail("%s not read: %s" % (name, type(e).__name__))
            time.sleep(0.5)

        r.section("2. the OFR hedge fund monitor series the gauges will read")
        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        state = read("data/warm/ofr-hfm/state.json")
        names = [c.get("mnemonic") if isinstance(c, dict) else c for c in state.get("catalog") or []]
        cut, titles = {}, {}
        for n in names:
            try:
                if not PICK.search(n):
                    continue
                doc = read("data/warm/ofr-hfm/series/%s.json.gz" % n)
                body = doc.get(n) if isinstance(doc.get(n), dict) else doc
                cut[n] = body
            except Exception as e:  # noqa: BLE001
                r.log("    %s not read: %s" % (n, type(e).__name__))
        r.ok("%d of %d series cut" % (len(cut), len(names)))
        r.log("all names: " + " ".join(sorted(names)))
        block(r, "ofr-hfm-cut.json.gz", gzip.compress(json.dumps(cut, separators=(",", ":")).encode(), 9))

        r.section("3. Treasury constant-maturity yields from the warehouse")
        cmt = {}
        for sid in CMT:
            try:
                with urllib.request.urlopen(urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote("fred:" + sid), headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=90) as resp:
                    doc = json.loads(resp.read())
                cmt[sid] = doc.get("obs") or doc.get("bars") or []
                r.log("%s: %d observations to %s" % (sid, len(cmt[sid]), str(cmt[sid][-1])[:40]))
            except Exception as e:  # noqa: BLE001
                r.fail("%s not served: %s" % (sid, type(e).__name__))
            time.sleep(0.2)
        block(r, "cmt.json.gz", gzip.compress(json.dumps(cmt, separators=(",", ":")).encode(), 9))


if __name__ == "__main__":
    main()
