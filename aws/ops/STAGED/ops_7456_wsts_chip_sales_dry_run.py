#!/usr/bin/env python3
"""ops 7456 - read only: the WSTS chip sales bank run from the repository against WSTS's real page, nothing written.

Khalid, 2026-12-11: "Go ahead and implement the wsts now that we received a reply and check if it works"

justhodl-wsts-chip-sales's own run() in dry mode, with no bucket: it reads the Historical Billings Report page, finds
the free workbook, downloads it (two requests to wsts.org in all), reads all of it and builds the reading. The Korea
chip exports and Taiwan hardware chain inputs are read (read only) from the platform's own published readings.

Handed back as a FILE block: the reading (WSTS's public figures, credited and linked inside it) for the page's test.
NO AI: nothing here sends the figures anywhere but this report (WSTS: never to an online AI service).
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-wsts-chip-sales" / "source"))
NAME = "ops_7456_wsts_chip_sales_dry_run"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, ensure_ascii=False).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def main():
    import boto3
    from ops_report import report
    import korea_trade_read
    import taiwan_read
    import lambda_function as engine
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7456 - the WSTS chip sales bank, dry run against WSTS's real page (read only)")
        korea = korea_trade_read.chips(korea_trade_read.load(s3)) or None
        taiwan = taiwan_read.pulse(taiwan_read.load(s3)) or None
        r.log("Korea chips input: %s" % clean(json.dumps(korea)))
        r.log("Taiwan chain input: %s" % clean(json.dumps(taiwan)))
        logs = []
        out, doc = engine.run(None, engine.ask, datetime.now(timezone.utc), dry=True, log=logs.append, korea=korea, taiwan=taiwan, read_others=False)
        for line in logs:
            r.log(clean(line)[:900])
        if not check(out.get("ok") and doc, "the bank read WSTS's workbook: %s" % out.get("headline")):
            r.kv(status="RED")
            sys.exit(1)
        check(out.get("requests") == 2 and out.get("written") == 0, "two requests to wsts.org, nothing written: %s, %s" % (out.get("requests"), out.get("written")))
        check(doc["source"]["workbook"] and "Historical-Billings-Report" in doc["source"]["workbook"], "workbook: %s, published %s" % (doc["source"]["workbook"], doc["source"].get("published")))
        rows = doc["rows"]
        check(len(rows) >= 400 and rows[0]["m"].startswith("1986"), "months: %d, %s .. %s" % (len(rows), rows[0]["m"], rows[-1]["m"]))
        r.log("checks: %s" % json.dumps(doc.get("checks")))
        r.log("latest: %s" % json.dumps(doc["latest"]))
        c = doc["cycle"]
        r.log("cycle: %s" % json.dumps({k: c.get(k) for k in ("month", "growth_3mma_yoy_pct", "growth_3_months_ago_pct", "move_pp", "direction", "stage", "phase", "percentile_since_start")}))
        r.log("chip cycle: %s" % json.dumps(doc["chip_cycle"]))
        r.log("problems: %s" % doc.get("problems"))
        r.log("document size: %s bytes" % format(len(json.dumps(doc, separators=(",", ":"))), ","))
        block(r, "wsts-chip-sales.json.gz", doc)
        r.kv(status="RED" if fails else "GREEN")
        if fails:
            sys.exit(1)
        r.ok("the WSTS bank reads the real workbook")


if __name__ == "__main__":
    main()
