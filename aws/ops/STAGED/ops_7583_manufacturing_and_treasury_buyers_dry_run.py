#!/usr/bin/env python3
"""ops 7583 - read only: dry runs of the two new engines (justhodl-manufacturing, justhodl-treasury-buyers) against
the live sources, plus the layout of Treasury's investor class allotment workbooks.

Khalid, 2026-12-12: "manufacturing and capacity utilization and industrial output should have their own engine ...
check if there is anything you need to add to us treasury auctions and how much treasuries fed is buying every week
and overnight repo market"

Each engine fetches its real sources and builds its document in memory (dry=True: nothing is written to the bucket, no
signal is logged). The documents, a cut-down copy of the Treasury buyers sources for the engine's test fixture, and the
first rows of each investor class sheet are handed back as FILE blocks. No key is logged.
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
NAME = "ops_7583_manufacturing_and_treasury_buyers_dry_run"
IC_FILES = ["https://home.treasury.gov/system/files/276/December-7-2026-IC-Bills.xls",
            "https://home.treasury.gov/system/files/276/December-7-2026-IC-Coupons.xls"]


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def load(src_dir, name):
    for k in [k for k in list(sys.modules) if k in ("lambda_function", "mf_catalog")]:
        del sys.modules[k]
    sys.path.insert(0, str(src_dir))
    import importlib
    mod = importlib.import_module(name)
    sys.path.remove(str(src_dir))
    return mod


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    status = "GREEN"
    with report(NAME) as r:
        r.heading("ops 7583 - dry runs: manufacturing and Treasury buyers engines (read only)")
        r.section("justhodl-manufacturing")
        try:
            M = load(ROOT / "aws" / "lambdas" / "justhodl-manufacturing" / "source", "lambda_function")
            logs = []
            doc, hist, _ = M.run(s3, dry=True, log=logs.append, signals=False)
            for line in logs:
                r.log(line)
            r.kv(data_month=doc["data_month"], forward=doc["headline"]["forward_score"], stage=doc["headline"]["stage"],
                 missing=len(doc["missing"]), surveys=len(doc["surveys"]), world=len(doc["world"]))
            for m in doc["missing"]:
                r.warn(m)
            block(r, "mfg-doc.json", doc)
            block(r, "mfg-hist.json", hist)
        except Exception:  # noqa: BLE001
            status = "AMBER"
            r.fail("manufacturing dry run: " + traceback.format_exc()[-1200:])

        r.section("justhodl-treasury-buyers")
        try:
            T = load(ROOT / "aws" / "lambdas" / "justhodl-treasury-buyers" / "source", "lambda_function")
            logs = []
            src = T.fetch_all(s3, log=logs.append)
            for line in logs:
                r.log(line)
            r.log("sources: soma %s, tsy bank %d, live %d, auctions %s, tgcr %s, sofr %s, gcf %d" % (
                type(src.get("soma")).__name__, len(src.get("tsy_bank") or []), len(src.get("tsy_live") or []),
                type(src.get("auctions")).__name__, type(src.get("tgcr")).__name__, type(src.get("sofr")).__name__,
                len(src.get("gcf") or [])))
            a = src.get("auctions")
            r.log("auction bank shape: %s" % (list(a)[:12] if isinstance(a, dict) else ("list of %d" % len(a))))
            t = src.get("tgcr")
            r.log("tgcr bank shape: %s" % (list(t)[:12] if isinstance(t, dict) else type(t).__name__))
            doc = T.run(s3, dry=True, log=r.log, src=src)
            r.kv(soma_week=doc["fed"]["as_of"], ops=doc["freshness"]["operations_banked"],
                 auctions=doc["freshness"]["auctions_banked"], gcf=doc["freshness"]["gcf_day"], missing=len(doc["missing"]))
            r.log(doc["fed"]["headline"] or "no headline")
            for m in doc["missing"]:
                r.warn(m)
            block(r, "tb-doc.json", doc)
            # fixture excerpt for the engine test
            ex = {"soma": [x for x in T.find_list(src["soma"], "asOfDate") if str(x.get("asOfDate")) >= "2016-01-01"],
                  "tsy_bank": [x for x in src["tsy_bank"] if str(x.get("operationDate")) >= "2025-06-01"],
                  "tsy_live": src["tsy_live"],
                  "auctions": [x for x in T.find_list(src["auctions"], "auction_date") if str(x.get("auction_date")) >= "2024-06-01"]
                  if isinstance(src["auctions"], dict) else [x for x in src["auctions"] if str(x.get("auction_date")) >= "2024-06-01"],
                  "tgcr": [x for x in T.find_list(src["tgcr"], "effectiveDate") if str(x.get("effectiveDate")) >= "2025-06-01"],
                  "sofr": [x for x in T.find_list(src["sofr"], "effectiveDate") if str(x.get("effectiveDate")) >= "2025-06-01"],
                  "gcf": src["gcf"]}
            r.log("excerpt sizes: %s" % {k: len(v) for k, v in ex.items()})
            if ex["auctions"]:
                r.log("auction row keys: %s" % sorted(ex["auctions"][0])[:40])
            block(r, "tb-src.json", ex)
        except Exception:  # noqa: BLE001
            status = "AMBER"
            r.fail("treasury buyers dry run: " + traceback.format_exc()[-1500:])

        r.section("Treasury investor class workbooks")
        try:
            T = load(ROOT / "aws" / "lambdas" / "justhodl-treasury-buyers" / "source", "lambda_function")
            sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-treasury-buyers" / "source"))
            import xlrd
            out = {}
            for u in IC_FILES:
                body = T.http(u, timeout=120, ua=T.BROWSER_UA)
                bk = xlrd.open_workbook(file_contents=body)
                f = {}
                for sh in bk.sheets()[:6]:
                    rows = [[sh.cell_value(i, j) for j in range(min(sh.ncols, 30))] for i in range(sh.nrows)]
                    f[sh.name] = {"nrows": sh.nrows, "ncols": sh.ncols, "head": rows[:30], "tail": rows[-8:]}
                out[u.rsplit("/", 1)[-1]] = f
                r.log("%s: sheets %s" % (u.rsplit("/", 1)[-1], [(s.name, s.nrows, s.ncols) for s in bk.sheets()]))
            block(r, "ic-layout.json", out)
        except Exception:  # noqa: BLE001
            status = "AMBER"
            r.fail("investor class: " + traceback.format_exc()[-1200:])
        r.kv(status=status)


if __name__ == "__main__":
    main()
