#!/usr/bin/env python3
"""ops 7331 - read only, re-runnable: the fundamentals history builder on REAL company-facts documents, before the
engine exists as a function.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as filed.
Khalid, 2026-12-07 11:04 CT: "Continue with the fundamentals build".

Nothing is asked of any provider; only the bucket is read; nothing is written; no function is run; no key is read.

  1. a handful of companies: the builder (the engine's own code, aws/lambdas/justhodl-fundamentals-history/source/
     fh_build.py) on their documents as the warehouse keeps them - fiscal years, quarters, splits found, restated
     cells, the tags revenue went under, revenue and profit per share year by year (to be held against the filings)
  2. how long a document takes (read, parse, build) over a spread of sizes: what a run can do in its time
  3. the paid bank's yearly statement files: their names and columns (for the score beside it)
  4. handed back as a FILE block: seven companies' documents cut down to the tags the engine reads - no registration
     number, no filing number - for the engine's tests

Company registration numbers and filing numbers are neither printed nor handed back.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fundamentals-history" / "source"))
NAME = "ops_7331_fundamentals_history_fixtures_and_first_look"
BUCKET = "justhodl-dashboard-live"
CUT = ("AAPL", "NVDA", "JPM", "DECK", "CELH", "COST", "TGT")
LOOK = CUT + ("MSFT", "WMT", "RKLB", "XOM", "GOOGL", "BRK-B", "TSLA", "AMZN", "KO", "UNH", "F", "T", "CMG", "DRI")
TIMED = 40
FMP = "data/warm/fmp-bank/"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"\b\d{10}-\d{2}-\d{6}\b", "<accession>", text)
    text = re.sub(r"\bCIK\d{6,10}\b", "CIK<n>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b0{2,}\d{4,8}\b", "<n>", text).replace("\n", " ")


def cut(facts, wanted):
    """A filer's facts with only the tags the engine reads; each row keeps start, end, val, filed, form, fy, fp."""
    out = {"entityName": facts.get("entityName"), "facts": {"us-gaap": {}, "dei": {}}}
    for family, tag, unit in wanted:
        rows = ((((facts.get("facts") or {}).get(family) or {}).get(tag) or {}).get("units") or {}).get(unit)
        if not isinstance(rows, list) or not rows:
            continue
        kept = [{k: o[k] for k in ("start", "end", "val", "filed", "form", "fy", "fp") if k in o} for o in rows if isinstance(o, dict)]
        out["facts"][family].setdefault(tag, {"units": {}})["units"][unit] = kept
    return out


def bn(v):
    return None if v is None else round(v / 1e9, 2)


def main():
    import boto3
    from ops_report import report
    import fh_build as B
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    stamp = now.isoformat(timespec="seconds")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def raw(key):
            return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()

        def read(key):
            body = raw(key)
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("ops 7331 - fundamentals history: the builder on real filings (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        index = (read("data/xbrl-fundamentals-index.json") or {}).get("tickers") or {}
        number = {}
        for t, v in index.items():
            try:
                number[t.upper()] = int(v.get("cik"))
            except (AttributeError, TypeError, ValueError):
                continue
        one = index.get("AAPL") or {}
        r.log("the filings index: %d tickers; what it holds for one: names %s" % (len(number), sorted(k for k in one)))

        r.section("1. the builder on a handful of companies")
        handed, wanted = {}, B.tags_read()
        for t in LOOK:
            if t not in number:
                r.log("   %s: not in the filings index" % t)
                continue
            try:
                facts = read("data/xbrl-raw/CIK%010d.json" % number[t])
            except Exception as e:  # noqa: BLE001
                r.log("   %s: document not read (%s)" % (t, type(e).__name__))
                continue
            t0 = time.time()
            doc, why = B.build(facts, t, stamp)
            took = time.time() - t0
            if t in CUT:
                small = cut(facts, wanted)
                again, _ = B.build(small, t, stamp)
                same = json.dumps(again, sort_keys=True) == json.dumps(doc, sort_keys=True)
                check(same, "%s: the cut-down document gives the same history as the whole one" % t)
                handed[t] = small
            if doc is None:
                r.log("   %s: nothing - %s" % (t, why))
                continue
            d = doc["depth"]
            rev = [bn(v) for v in B.column(doc, "revenue", "y")]
            eps = B.column(doc, "eps_diluted", "y")
            eps_first = B.column(doc, "eps_diluted", "y", "first")
            ni = [bn(v) for v in B.column(doc, "net_income", "y")]
            r.log("   %s (%s): fiscal years %s..%s (%d), year ends %s, %d quarters, newest period %s filed %s; %d of %d cells restated; splits %s; %.2f s" % (
                t, doc.get("name"), d["first_fy"], d["last_fy"], d["years"], doc["fiscal_year_ends"], d["quarters"], d["last_end"], d["last_filed"], d["restated"], d["cells"],
                [(e["after"], e["by"], round(e["ratio"], 4)) for e in doc["splits"]], took))
            r.log("      lines %d: %s" % (len(doc["items"]), ", ".join("%s %d/%d" % (k, sum(1 for c in v["y"] if c), sum(1 for c in v["q"] if c)) for k, v in doc["items"].items())))
            r.log("      revenue tags %s" % (doc["items"].get("revenue") or {}).get("tags"))
            r.log("      fiscal years %s" % [y["fy"] for y in doc["years"]])
            r.log("      revenue $bn %s" % rev)
            r.log("      net income $bn %s" % ni)
            r.log("      diluted EPS as first filed %s" % eps_first)
            r.log("      diluted EPS on today's shares %s" % eps)
            last = [q for q in doc["quarters"]][-6:]
            qrev = B.column(doc, "revenue", "q")[-6:]
            qd = set((doc["items"].get("revenue") or {}).get("qd") or [])
            n = len(doc["quarters"])
            r.log("      last quarters %s" % [("%sQ%d" % (q["fy"], q["q"]), q["end"], bn(v), "worked out" if (n - 6 + i) in qd else "filed") for i, (q, v) in enumerate(zip(last, qrev))])
            m = doc["metrics"]["y"]
            r.log("      newest year: %s" % {k: v[-1] for k, v in m.items()})

        r.section("2. what a document takes")
        listing, token = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "data/xbrl-raw/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            listing.extend(page.get("Contents") or [])
            token = page.get("NextContinuationToken")
            if not token:
                break
        listing.sort(key=lambda o: -o["Size"])
        step = max(1, len(listing) // (TIMED - 8))
        sample = listing[:8] + listing[8::step][:TIMED - 8]
        t_get = t_parse = t_build = 0.0
        usable = years = quarters = 0
        whys, bytes_ = {}, 0
        for o in sample:
            a = time.time()
            body = raw(o["Key"])
            b = time.time()
            facts = json.loads(body)
            c = time.time()
            doc, why = B.build(facts, "X", stamp)
            d = time.time()
            t_get, t_parse, t_build, bytes_ = t_get + b - a, t_parse + c - b, t_build + d - c, bytes_ + len(body)
            if doc:
                usable += 1
                years += doc["depth"]["years"]
                quarters += doc["depth"]["quarters"]
            else:
                whys[why] = whys.get(why, 0) + 1
        n = len(sample)
        total = sum(o["Size"] for o in listing)
        per_byte = (t_parse + t_build) / max(1, bytes_)
        check(n > 0, "%d documents (%.0f MB) of %d (%.2f GB): read %.1f s, parse %.1f s, build %.1f s; a history from %d (middle depth %.1f years, %.0f quarters); none from %s" % (
            n, bytes_ / 1e6, len(listing), total / 1e9, t_get, t_parse, t_build, usable, years / max(1, usable), quarters / max(1, usable), whys))
        r.log("at that pace the whole store takes about %.0f s of parsing and building on this machine (one core), reading apart" % (per_byte * total))

        r.section("3. the paid bank's yearly statement files")
        for bulk in ("income-statement-bulk", "balance-sheet-statement-bulk", "cash-flow-statement-bulk"):
            try:
                page = s3.list_objects_v2(Bucket=BUCKET, Prefix=FMP + bulk + "/", MaxKeys=200)
                keys = [(o["Key"][len(FMP):], o["Size"]) for o in page.get("Contents") or []]
                r.log("%s: %d files; %s" % (bulk, len(keys), [(k, "%.1f MB" % (s / 1e6)) for k, s in keys if "annual" in k or "FY" in k][:8] or keys[:8]))
                annual = [k for k, _ in keys if k.endswith("/annual.csv.gz") or k.endswith("/FY.csv.gz")]
                if not annual:
                    continue
                text = gzip.decompress(raw(FMP + sorted(annual)[-2 if len(annual) > 1 else -1])).decode("utf-8", "replace")
                rows = list(csv.DictReader(io.StringIO(text)))
                r.log("   %s: %d rows; columns %s" % (sorted(annual)[-2 if len(annual) > 1 else -1], len(rows), [c for c in (rows[0].keys() if rows else []) if c.lower() != "cik"]))
                mine = [x for x in rows if x.get("symbol") == "AAPL"]
                if mine:
                    r.log("   AAPL there: %s" % clean(json.dumps({k: v for k, v in mine[0].items() if k.lower() not in ("cik", "link", "finallink")}))[:1200])
            except Exception as e:  # noqa: BLE001
                r.log("%s: not read (%s)" % (bulk, type(e).__name__))

        r.section("4. handed back: the documents cut down for the engine's tests")
        text = json.dumps(handed, separators=(",", ":"))
        clean_cut = not re.search(r"\b\d{10}-\d{2}-\d{6}\b", text) and "accn" not in text and "\"cik\"" not in text
        check(clean_cut, "the cut-down documents hold no filing number and no registration number")
        if clean_cut and handed:
            blob = base64.b64encode(gzip.compress(text.encode("utf-8"), 9)).decode()
            r.lines.append("<!-- FILE company-facts.json %d characters" % len(blob))
            for i in range(0, len(blob), 3000):
                r.lines.append(blob[i:i + 3000])
            r.lines.append("FILE-END -->")
            r.log("handed back company-facts.json: %s companies, %s characters (%.0f KB of text before packing)" % (len(handed), format(len(blob), ","), len(text) / 1e3))

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
