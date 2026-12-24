#!/usr/bin/env python3
"""ops 17300 - read-only: how far back every Treasury auction field goes, and the measures of liquidity to set beside it
(Khalid Dec 24 14:21 UTC: "improve the engine that track us treasury auctions daily ... compare those results to market tops
with ample liquidity and to financial crisis and black swans with no liquidity"). Writes nothing in AWS. The figures go into
the report sealed, because they hold index closes as well as Treasury's own public results."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import collections
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
FD = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query"
TD = "https://www.treasurydirect.gov/TA_WS/securities/"
FRED = ("NFCI", "ANFCI", "STLFSI4", "VIXCLS", "BAA10Y", "BAMLH0A0HYM2", "TEDRATE", "DFF", "WALCL", "RRPONTSYD", "WTREGEN", "WRESBAL", "M2SL",
        "DTB4WK", "DTB3", "DTB6", "DTB1YR", "DGS1MO", "DGS3MO", "DGS6MO", "DGS1", "DGS2", "DGS3", "DGS5", "DGS7", "DGS10", "DGS20", "DGS30", "DFII5", "DFII10", "DFII20", "DFII30", "SOFR", "IORB", "CPF3M", "WTB3MS")


def get(url, timeout=90, tries=3, raw=False):
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"}), timeout=timeout) as x:
                b = x.read()
            b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
            return b if raw else json.loads(b)
        except Exception as ex:  # noqa: BLE001
            err = repr(ex)[:160]
            time.sleep(3 * (i + 1))
    return {"error": err} if not raw else b""


def main():
    from ops_report import report
    from sealed_report import seal
    with report("ops_17300_auction_history_probe") as r:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
        B = "justhodl-dashboard-live"
        out = {}
        first = get(FD + "?page%5Bsize%5D=1&sort=auction_date")
        r.log("FiscalData oldest: %s" % json.dumps(first.get("data") or first)[:3000])
        r.log("FiscalData count %s" % (first.get("meta") or {}).get("total-count"))
        rows, page = [], 1
        while page < 20:
            d = get(FD + "?page%%5Bsize%%5D=2000&page%%5Bnumber%%5D=%d&sort=auction_date" % page)
            if not d.get("data"):
                break
            rows += d["data"]
            if page >= d["meta"]["total-pages"]:
                break
            page += 1
        r.log("FiscalData rows %d, fields %d" % (len(rows), len(rows[0]) if rows else 0))
        if rows:
            r.log("fields: " + " ".join(rows[0]))
        full = lambda v: v not in (None, "", "null")
        yr = collections.defaultdict(lambda: collections.Counter())
        keys = ("bid_to_cover_ratio", "high_yield", "high_discnt_rate", "high_investment_rate", "low_yield", "avg_med_yield", "avg_med_discnt_rate", "allocation_pctage", "total_tendered", "total_accepted", "comp_tendered", "primary_dealer_accepted",
                "direct_bidder_accepted", "indirect_bidder_accepted", "primary_dealer_tendered", "soma_accepted", "fima_noncomp_accepted", "offering_amt", "int_rate")
        for x in rows:
            y = x["auction_date"][:4]
            yr[y]["n"] += 1
            for k in keys:
                yr[y][k] += full(x.get(k)) and float(x[k] or 0) != 0
        for y in sorted(yr):
            r.log(y + " " + " ".join("%s=%d" % (k.replace("accepted", "a").replace("tendered", "t"), yr[y][k]) for k in ("n",) + keys))
        drop = {"record_date"} | {k for k in (rows[0] if rows else {}) if k.startswith("pdf_") or k.startswith("xml_") or "time" in k}
        out["fd"] = [{k: v for k, v in x.items() if full(v) and k not in drop} for x in rows]
        # the bank the desk keeps, and Treasury's same-day feed
        try:
            b = s3.get_object(Bucket=B, Key="data/warm/treasury-auctions/history-full.json.gz")["Body"].read()
            bank = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
            r.log("bank %s rows, %s to %s, as of %s, error %s" % (bank.get("n"), bank.get("first"), bank.get("last"), bank.get("as_of"), bank.get("error")))
        except Exception as ex:  # noqa: BLE001
            r.log("bank: %r" % ex)
        for path in ("auctioned?format=json&days=90", "upcoming?format=json", "announced?format=json&days=21"):
            d = get(TD + path)
            r.log("TreasuryDirect %s: %s" % (path, len(d) if isinstance(d, list) else d))
            out["td_" + path.split("?")[0]] = d if isinstance(d, list) else []
        if out["td_auctioned"]:
            r.log("same-day fields: " + " ".join(k for k, v in out["td_auctioned"][0].items() if full(v)))
        for y in (1980, 1990, 1996):
            d = get(TD + "search?format=json&dateFieldName=auctionDate&startDate=01/01/%d&endDate=03/31/%d" % (y, y))
            r.log("TreasuryDirect search %d: %s %s" % (y, len(d) if isinstance(d, list) else d, json.dumps({k: v for k, v in d[0].items() if full(v)})[:1500] if isinstance(d, list) and d else ""))
        html = get("https://home.treasury.gov/data/investor-class-auction-allotments", raw=True).decode("utf-8", "replace")
        links = sorted(set(re.findall(r'href=["\']?([^"\'\s>]+\.(?:xls|xlsx))', html, re.I)))
        r.log("investor class workbooks: %s" % links)
        for key in ("data/treasury-buyers/investor-class-bank.json", "data/warm/treasury-par/curve.json.gz", "data/treasury-buyers.json", "data/auction-desk.json", "data/auction-crisis.json", "data/auction-desk-view.json"):
            try:
                o = s3.get_object(Bucket=B, Key=key)
                b = o["Body"].read()
                j = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                r.log("%s: %d bytes, %s, keys %s" % (key, len(b), o["LastModified"], {k: (len(v) if hasattr(v, "__len__") else v) for k, v in j.items()} if isinstance(j, dict) else type(j)))
                if "investor" in key:
                    out["ic"] = j
                if key == "data/auction-desk.json":
                    out["desk"] = {k: j[k] for k in ("today", "calendar", "curve_map", "alerts", "crisis_fingerprints", "freshness", "notes", "elapsed_s", "generated_at", "recent_days", "wi_tail") if k in j}
                    out["desk"]["buyback_ops"] = [{k: o.get(k) for k in ("operation_date", "maturity_bucket", "operation_type", "max_par", "offered", "accepted", "fill_pct")} for o in j["buybacks"]["operations"]]
                if "par/curve" in key:
                    r.log("par rows %s to %s" % (min(j["rows"]), max(j["rows"])))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (key, ex))

        def fred(k):
            d = get("%s/fred?series=%s&obs=20000" % (PROXY, k), 60)
            v = []
            for x in d.get("bars") or []:
                day = x.get("date") or time.strftime("%Y-%m-%d", time.gmtime(int(x["time"])))
                v.append([day[:10], x.get("value")])
            return k, v, d.get("error")
        with ThreadPoolExecutor(4) as ex:
            got = list(ex.map(fred, FRED))
        out["fred"] = {k: v for k, v, _ in got}
        r.log("FRED: " + "; ".join("%s %d %s..%s %s" % (k, len(v), v[0][0] if v else "", v[-1][0] if v else "", e or "") for k, v, e in got))
        for sym in ("^GSPC", "BTC-USD", "GC=F"):
            d = get("%s/yf-ohlc?symbol=%s&range=max&interval=1d" % (PROXY, urllib.parse.quote(sym)), 60)
            bars = d.get("bars") or []
            r.log("%s: %d bars %s" % (sym, len(bars), [bars[0], bars[-1]] if bars else str(d)[:200]))
            out.setdefault("px", {})[sym] = [[time.strftime("%Y-%m-%d", time.gmtime(int(x.get("time") or 0))) if x.get("time") else str(x.get("date"))[:10], x.get("close") if x.get("close") is not None else x.get("c")] for x in bars]
        raw = gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)
        r.log("sealed parcel %d bytes" % len(raw))
        text = seal(base64.b64encode(raw).decode(), (ROOT / "aws/ops/checks/sealed_report_173.pem").read_text())
        r.lines.append("<!-- SEALED")
        r.lines += text.splitlines()
        r.lines.append("SEALED-END -->")


if __name__ == "__main__":
    main()
