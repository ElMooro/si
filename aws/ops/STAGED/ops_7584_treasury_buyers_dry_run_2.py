#!/usr/bin/env python3
"""ops 7584 - read only: second dry run of justhodl-treasury-buyers, now reading the auction desk's bank (FiscalData
rows kept by record) and Treasury's investor class workbooks, and handing back the document and a test fixture.

Khalid, 2026-12-12: "check if there is anything you need to add to us treasury auctions and how much treasuries fed is
buying every week and overnight repo market"

dry=True: nothing is written to the bucket. No key is logged.
"""
from pathlib import Path
import base64
import gzip
import json
import sys
import traceback

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-treasury-buyers" / "source"
sys.path.insert(0, str(SRC))
NAME = "ops_7584_treasury_buyers_dry_run_2"


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def main():
    from ops_report import report
    import boto3
    import lambda_function as T
    s3 = boto3.client("s3", region_name="us-east-1")
    status = "GREEN"
    with report(NAME) as r:
        r.heading("ops 7584 - dry run 2: Treasury buyers engine (read only)")
        r.section("justhodl-treasury-buyers")
        try:
            logs = []
            src = T.fetch_all(s3, log=logs.append)
            for line in logs:
                r.log(line)
            doc = T.run(s3, dry=True, log=r.log, src=src)
            ic = doc["investor_class"]
            r.kv(soma_week=doc["fed"]["as_of"], ops=doc["freshness"]["operations_banked"],
                 auctions=doc["freshness"]["auctions_banked"], newest_auction=doc["freshness"]["newest_auction"],
                 gcf=doc["freshness"]["gcf_day"], ic=ic.get("as_of"), ic_auctions=ic.get("auctions"), missing=len(doc["missing"]))
            r.log(doc["fed"]["headline"] or "no headline")
            for m in doc["missing"]:
                r.warn(m)
            if not doc["freshness"]["auctions_banked"]:
                status = "AMBER"
                r.warn("no auctions read from the auction desk's bank")
            block(r, "tb-doc.json", doc)
            arows = T.auction_rows(src["auctions"])
            raw = src["auctions"].get("rows") if isinstance(src["auctions"], dict) else src["auctions"]
            raw = list(raw.values()) if isinstance(raw, dict) else (raw or [])
            ex = {"soma": [x for x in T.find_list(src["soma"], "asOfDate") if str(x.get("asOfDate")) >= "2023-01-01"],
                  "tsy_bank": [x for x in src["tsy_bank"] if str(x.get("operationDate")) >= "2025-06-01"],
                  "tsy_live": src["tsy_live"],
                  "auctions": [x for x in raw if isinstance(x, dict) and str(x.get("auction_date")) >= "2025-01-01"],
                  "tgcr": [x for x in T.find_list(src["tgcr"], "effectiveDate") if str(x.get("effectiveDate")) >= "2025-06-01"],
                  "sofr": [x for x in T.find_list(src["sofr"], "effectiveDate") if str(x.get("effectiveDate")) >= "2025-06-01"],
                  "gcf": src["gcf"],
                  "ic_rows": [x for x in (src.get("ic_rows") or []) if x["issue"] >= "2024-06-01"],
                  "ic_files": src.get("ic_files")}
            r.log("parsed auctions %d (first %s)" % (len(arows), arows[0]["auction_date"] if arows else None))
            r.log("excerpt sizes: %s" % {k: len(v or []) for k, v in ex.items()})
            if ex["auctions"]:
                r.log("auction row keys: %s" % sorted(ex["auctions"][0])[:60])
            block(r, "tb-src.json", ex)
        except Exception:  # noqa: BLE001
            status = "AMBER"
            r.fail("treasury buyers dry run: " + traceback.format_exc()[-1500:])
        r.kv(status=status)


if __name__ == "__main__":
    main()
