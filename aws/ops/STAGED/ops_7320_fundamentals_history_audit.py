#!/usr/bin/env python3
"""ops 7320 - read only, re-runnable: what the system already holds of companies' fundamentals as filed.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as filed.

Audit before building. Nothing is asked of any provider; only the bucket is read.

  1. the raw store of the SEC's company-facts documents (data/xbrl-raw/): how many filers, how fresh
  2. the per-ticker point-in-time files the weekly engine writes (data/xbrl-fundamentals/) and their index: how many,
     how fresh, what one holds
  3. how deep the raw facts go, for a handful of companies: first and last fiscal year, annual and quarterly counts,
     and how often a period was later restated (several values filed for one period)
  4. what the paid bank (FMP) holds for the same companies' statements: how many years
  5. the ratios bank's fundamentals file (from SEC filings), for its shape

Nothing is written; no function is run; no key is read. Company registration numbers are not printed.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7320_fundamentals_history_audit"
BUCKET = "justhodl-dashboard-live"
SAMPLE = ("AAPL", "MSFT", "JPM", "XOM", "NVDA", "DECK", "CELH", "RKLB")
TAGS = (("revenue", ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet", "RevenuesNetOfInterestExpense")),
        ("net income", ("NetIncomeLoss",)), ("diluted EPS", ("EarningsPerShareDiluted",)), ("assets", ("Assets",)), ("equity", ("StockholdersEquity",)),
        ("operating cash flow", ("NetCashProvidedByUsedInOperatingActivities",)), ("capital spending", ("PaymentsToAcquirePropertyPlantAndEquipment",)),
        ("shares outstanding", ("CommonStockSharesOutstanding", "EntityCommonStockSharesOutstanding")))


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"\b\d{10}-\d{2}-\d{6}\b", "<accession>", text)
    text = re.sub(r"\bCIK\d{6,10}\b", "CIK<n>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b0{2,}\d{4,8}\b", "<n>", text).replace("\n", " ")


def small(value, most=600):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def listing(prefix, most=200000):
            out, token = [], None
            while len(out) < most:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                out.extend(page.get("Contents") or [])
                token = page.get("NextContinuationToken")
                if not token:
                    break
            return out

        def ages(objects):
            c = Counter()
            for o in objects:
                d = (now - o["LastModified"]).days
                c["a week or newer" if d <= 7 else "8-30 days" if d <= 30 else "31-90 days" if d <= 90 else "older than 90 days"] += 1
            return dict(c)

        r.heading("ops 7320 - fundamentals as filed: what is already held (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the raw store of the SEC's company-facts documents")
        raw = listing("data/xbrl-raw/")
        size = sum(o["Size"] for o in raw)
        check(len(raw) > 1000, "data/xbrl-raw/: %s documents, %.2f GB; by age %s; largest %.1f MB, middle %.0f KB" % (
            format(len(raw), ","), size / 1e9, ages(raw), max((o["Size"] for o in raw), default=0) / 1e6, sorted(o["Size"] for o in raw)[len(raw) // 2] / 1e3 if raw else 0))

        r.section("2. the per-ticker point-in-time files and their index")
        arts = [o for o in listing("data/xbrl-fundamentals/") if not o["Key"].endswith("_state.json")]
        r.log("data/xbrl-fundamentals/: %s files, %.2f GB; by age %s" % (format(len(arts), ","), sum(o["Size"] for o in arts) / 1e9, ages(arts)))
        try:
            index = read("data/xbrl-fundamentals-index.json")
            r.log("the index: %s" % small({k: (v if not isinstance(v, (dict, list)) else "%s of %d" % (type(v).__name__, len(v))) for k, v in index.items()}, 900))
        except Exception as e:  # noqa: BLE001
            r.log("the index could not be read: %s" % type(e).__name__)
        ciks = {}
        for t in SAMPLE:
            try:
                doc = read("data/xbrl-fundamentals/%s.json" % t)
            except Exception as e:  # noqa: BLE001
                r.log("   %s: no point-in-time file (%s)" % (t, type(e).__name__))
                continue
            ciks[t] = doc.get("cik")
            concepts = doc.get("concepts") or {}
            if t == SAMPLE[0]:
                first = next(iter(concepts.values()), [])
                r.log("   %s: names %s; %d concepts %s" % (t, sorted(k for k in doc if k != "cik"), len(concepts), sorted(concepts)))
                r.log("   %s: one observation: %s" % (t, small(first[-1] if first else None, 400)))
            years = sorted({str(o.get("fy") or str(o.get("end"))[:4]) for obs in concepts.values() for o in obs if isinstance(o, dict)})
            r.log("   %s: generated %s; %s observations over %d concepts; fiscal years %s .. %s" % (
                t, str(doc.get("generated_at"))[:10], doc.get("n_observations"), doc.get("n_concepts_covered") or len(concepts), years[0] if years else None, years[-1] if years else None))

        r.section("3. how deep the raw facts go")
        for t, cik in ciks.items():
            try:
                facts = read("data/xbrl-raw/CIK%010d.json" % int(cik))
            except Exception as e:  # noqa: BLE001
                r.log("   %s: raw facts not read (%s)" % (t, type(e).__name__))
                continue
            gaap = (facts.get("facts") or {}).get("us-gaap") or {}
            dei = (facts.get("facts") or {}).get("dei") or {}
            line = []
            for label, names in TAGS:
                best = None
                for name in names:
                    units = (gaap.get(name) or dei.get(name) or {}).get("units") or {}
                    rows = [x for u in units.values() for x in u if isinstance(x, dict)]
                    annual = [x for x in rows if x.get("form") in ("10-K", "10-K/A") and x.get("fp") == "FY"]
                    if annual and (best is None or len(annual) > len(best[1])):
                        best = (name, annual, rows)
                if best is None:
                    line.append("%s: none" % label)
                    continue
                name, annual, rows = best
                ends = sorted({x.get("end") for x in annual if x.get("end")})
                by_end = {}
                for x in rows:
                    key = (x.get("start"), x.get("end"))
                    by_end.setdefault(key, set()).add(x.get("val"))
                restated = sum(1 for vals in by_end.values() if len(vals) > 1)
                quarterly = len({(x.get("start"), x.get("end")) for x in rows if x.get("form") in ("10-Q", "10-Q/A")})
                line.append("%s: years ending %s..%s (%d), %d quarters filed, %d of %d periods with more than one value" % (label, ends[0][:4] if ends else None, ends[-1][:4] if ends else None, len(ends), quarterly, restated, len(by_end)))
            r.log("   %s (%d us-gaap tags): %s" % (t, len(gaap), "; ".join(line)))

        r.section("4. what the paid bank holds for the same companies")
        try:
            top = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/fmp-bank/", Delimiter="/", MaxKeys=200)
            folders = [p["Prefix"][len("data/warm/fmp-bank/"):] for p in top.get("CommonPrefixes") or []]
            r.log("data/warm/fmp-bank/ folders: %s" % folders[:60])
            for folder in [f for f in folders if "income-statement" in f or f.startswith("statements")][:3]:
                inner = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/fmp-bank/" + folder, Delimiter="/", MaxKeys=40)
                r.log("   %s: %s %s" % (folder, [p["Prefix"].split("/")[-2] for p in inner.get("CommonPrefixes") or []][:20], [o["Key"].split("/")[-1] for o in inner.get("Contents") or []][:12]))
        except Exception as e:  # noqa: BLE001
            r.log("the paid bank's folders could not be listed: %s" % type(e).__name__)
        try:
            hb = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/history-book/", Delimiter="/", MaxKeys=100)
            r.log("data/warm/history-book/ folders: %s; files %s" % ([p["Prefix"].split("/")[-2] for p in hb.get("CommonPrefixes") or []][:30], [o["Key"].split("/")[-1] for o in hb.get("Contents") or []][:12]))
        except Exception as e:  # noqa: BLE001
            r.log("the history book could not be listed: %s" % type(e).__name__)

        r.section("5. the ratios bank's fundamentals file")
        try:
            fund = read("data/warm/sec-ratios/fundamentals.json.gz")
            body = fund.get("tickers") or fund.get("fundamentals") or fund
            one = body.get("AAPL") if isinstance(body, dict) else None
            r.log("names %s; %s tickers; AAPL holds %s" % (sorted(k for k in fund if not isinstance(fund[k], dict) or len(fund[k]) < 50)[:20], len(body) if isinstance(body, dict) else None, small(one, 700)))
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s" % type(e).__name__)

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
