#!/usr/bin/env python3
"""ops 7230 - read only, re-runnable: what a rebuilt Share Flows desk can stand on.

Khalid, 2026-12-03: "1 - rebuild share flows". The desk he had (buybacks, dilution and insider money; its page is kept
as tests/fixtures/legacy-capital-structure-research-page.html.txt) read FMP statements. This op measures the free
ground for it, the SEC's company facts the warehouse already keeps (data/xbrl-raw/):

  A. what data/share-flows.json holds today
  B. the raw copies: how many, how large, how long a pass over them takes
  C. which tags carry buybacks, issuance, stock compensation, dividends and share counts - on how many filers, how fresh
  D. whether a year-on-year share count can be taken from ONE filing (the same split basis by construction)
  E. what the SEC ratios bank and the insider documents already publish per ticker

Nothing is written; no key is read; no filer number is printed (a copy is named by a ticker of its filer).
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
import gzip
import json
import re
import statistics
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7230_share_flows_rebuild_study"
BUCKET = "justhodl-dashboard-live"
MASK = re.compile(r"[\w.+-]+\x40[\w.-]+|(?:api_?key|token|auth)=[^&\s\"']+|Bearer\s+\S+|\b[A-Za-z0-9_\-]{28,}\b|\b\d{10,12}\b")
DOMESTIC = ("10-K", "10-Q", "10-K/A", "10-Q/A", "10-KT", "10-QT")
FLOW_TAGS = {
    "buybacks": ("PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfEquity", "PaymentsForRepurchaseOfCommonStockAndPreferredStock"),
    "issuance": ("ProceedsFromIssuanceOfCommonStock", "ProceedsFromIssuanceOrSaleOfEquity", "ProceedsFromStockOptionsExercised",
                 "ProceedsFromIssuanceOfSharesUnderIncentiveAndShareBasedCompensationPlansIncludingStockOptions", "ProceedsFromStockPlans",
                 "ProceedsFromIssuanceInitialPublicOffering", "ProceedsFromIssuanceOfPrivatePlacement", "ProceedsFromSaleOfTreasuryStock"),
    "stock_compensation": ("ShareBasedCompensation", "AllocatedShareBasedCompensationExpense"),
    "tax_withheld_on_vesting": ("PaymentsRelatedToTaxWithholdingForShareBasedCompensation",),
    "dividends": ("PaymentsOfDividendsCommonStock", "PaymentsOfDividends"),
}
SHARE_TAGS = {
    "weighted_diluted": ("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding", True),
    "weighted_basic": ("us-gaap", "WeightedAverageNumberOfSharesOutstandingBasic", True),
    "weighted_basic_and_diluted": ("us-gaap", "WeightedAverageNumberOfShareOutstandingBasicAndDiluted", True),
    "balance_sheet_shares": ("us-gaap", "CommonStockSharesOutstanding", False),
    "cover_shares": ("dei", "EntityCommonStockSharesOutstanding", False),
}


def clean(text):
    return MASK.sub("[masked]", str(text))


def days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))

    def doc(key):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return None, 0
        try:
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), len(raw)
        except Exception:  # noqa: BLE001
            return None, len(raw)

    def shape(v, depth=0):
        if isinstance(v, dict):
            keys = list(v)
            return "{%d keys: %s}" % (len(keys), ", ".join("%s" % k for k in keys[:16])) if depth else {k: shape(x, 1) if isinstance(x, (dict, list)) else (x if not isinstance(x, str) else x[:60]) for k, x in list(v.items())[:22]}
        if isinstance(v, list):
            return "[%d x %s]" % (len(v), ("{%s}" % ", ".join(list(v[0])[:14]) if v and isinstance(v[0], dict) else type(v[0]).__name__ if v else "-"))
        return v

    with report(NAME) as r:
        r.heading("ops 7230 - the ground for a rebuilt Share Flows desk (read only)")
        today = date.today().isoformat()

        r.section("A. data/share-flows.json today")
        head = s3.head_object(Bucket=BUCKET, Key="data/share-flows.json")
        cur, size = doc("data/share-flows.json")
        cur = cur or {}
        r.log("last written %s; %s B; contract %s; generated_at %s" % (head["LastModified"].isoformat()[:19], format(size, ","), cur.get("contract"), cur.get("generated_at")))
        r.log("top level: %s" % clean(sorted(cur)[:40]))
        r.log("issuers %s; the earlier desk's parts present: tickers %s, boards %s" % (len(cur.get("issuers") or []), isinstance(cur.get("tickers"), dict) and len(cur["tickers"]), isinstance(cur.get("boards"), dict) and sorted(cur["boards"])))

        r.section("B. the raw copies of the SEC's company facts")
        index, _ = doc("data/xbrl-fundamentals-index.json")
        index = (index or {}).get("tickers") or {}
        cik_of = {}
        for t, v in index.items():
            try:
                cik_of[str(t).upper()] = int(v.get("cik"))
            except (AttributeError, TypeError, ValueError):
                continue
        sizes, token = {}, None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "data/xbrl-raw/"}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            for o in page.get("Contents") or []:
                sizes[o["Key"]] = (o["Size"], o["LastModified"])
            token = page.get("NextContinuationToken")
            if not token:
                break
        by_file = {}
        for t, c in cik_of.items():
            k = "data/xbrl-raw/CIK%010d.json" % c
            if k in sizes:
                by_file.setdefault(k, []).append(t)
        all_sizes = sorted(v[0] for v in sizes.values())
        r.log("index: %s tickers; copies kept: %s (%.1f GB stored); a copy: median %s B, 90th percentile %s B, largest %s B; copies with a ticker in the index: %s" % (
            format(len(cik_of), ","), format(len(sizes), ","), sum(all_sizes) / 1e9, format(all_sizes[len(all_sizes) // 2], ","), format(all_sizes[int(len(all_sizes) * 0.9)], ","),
            format(all_sizes[-1], ","), format(len(by_file), ",")))
        ages = sorted((date.today() - v[1].date()).days for k, v in sizes.items() if k in by_file)
        r.log("age of a copy in days: median %d, 90th percentile %d, oldest %d; written in the last 3 days: %d" % (ages[len(ages) // 2], ages[int(len(ages) * 0.9)], ages[-1], sum(1 for a in ages if a <= 3)))

        keys = sorted(by_file, key=lambda k: -sizes[k][0])
        sample = keys[:150] + keys[150::max(1, (len(keys) - 150) // 250)][:250]
        t0 = time.time()

        def load(k):
            d, n = doc(k)
            return k, d, n
        with ThreadPoolExecutor(8) as pool:
            got = list(pool.map(load, sample))
        took = time.time() - t0
        read_bytes = sum(n for _, _, n in got)
        r.log("read and parsed %d copies (%s B) in %.1f s with 8 readers -> a pass over all %s is about %.0f s by bytes" % (
            len(got), format(read_bytes, ","), took, format(len(by_file), ","), took * sum(sizes[k][0] for k in by_file) / max(1, read_bytes)))

        r.section("C. tags, on %d copies (the 150 largest and 250 spread over the rest)" % len(got))

        def rows(facts, family, tag, unit):
            node = (((facts or {}).get("facts") or {}).get(family) or {}).get(tag) or {}
            out = (node.get("units") or {}).get(unit)
            return out if isinstance(out, list) else []

        def newest(rws, duration):
            ends = [o.get("end") for o in rws if o.get("end") and o.get("form") in DOMESTIC and bool(o.get("start")) == duration]
            return max(ends) if ends else None
        usable = [(k, d) for k, d, _ in got if d]
        fresh = {}
        for name, tags in FLOW_TAGS.items():
            per_tag, any_fresh = {}, 0
            for k, d in usable:
                hit = False
                for tag in tags:
                    e = newest(rows(d, "us-gaap", tag, "USD"), True)
                    if e and days(e, today) <= 200:
                        per_tag[tag] = per_tag.get(tag, 0) + 1
                        hit = True
                any_fresh += hit
            fresh[name] = any_fresh
            r.log("%-24s fresh (a period ended within 200 days) on %3d of %d | by tag: %s" % (name, any_fresh, len(usable), "; ".join("%s %d" % (t, n) for t, n in sorted(per_tag.items(), key=lambda x: -x[1]))))
        for name, (family, tag, duration) in SHARE_TAGS.items():
            n = sum(1 for k, d in usable if (lambda e: e and days(e, today) <= 200)(newest(rows(d, family, tag, "shares"), duration)))
            r.log("%-24s fresh on %3d of %d (%s:%s)" % (name, n, len(usable), family, tag))

        r.section("D. a year-on-year share count from ONE filing")
        same, other, none_, ratios, examples = 0, 0, 0, [], []
        for k, d in usable:
            best = None
            for name in ("weighted_diluted", "weighted_basic_and_diluted", "weighted_basic"):
                family, tag, _ = SHARE_TAGS[name]
                rws = [o for o in rows(d, family, tag, "shares") if o.get("start") and o.get("end") and o.get("form") in DOMESTIC and isinstance(o.get("val"), (int, float)) and o["val"] > 0]
                if not rws:
                    continue
                end = max(o["end"] for o in rws)
                if days(end, today) > 200:
                    continue
                cur_rows = [o for o in rws if o["end"] == end]
                cur_o = min(cur_rows, key=lambda o: (days(o["start"], o["end"]), -(date.fromisoformat(str(o.get("filed") or "1900-01-01")).toordinal())))      # the shortest period: the quarter
                newest_filing = max(str(o.get("filed") or "") for o in cur_rows if o["start"] == cur_o["start"])
                cur_o = next(o for o in cur_rows if o["start"] == cur_o["start"] and str(o.get("filed") or "") == newest_filing)
                span = days(cur_o["start"], cur_o["end"])
                prior = [o for o in rws if abs(days(o["end"], end) - 365) <= 10 and abs(days(o["start"], o["end"]) - span) <= 10]
                if not prior:
                    continue
                in_same = [o for o in prior if o.get("accn") == cur_o.get("accn")]
                best = (name, cur_o, (in_same or [max(prior, key=lambda o: str(o.get("filed") or ""))])[0], bool(in_same), span)
                break
            if not best:
                none_ += 1
                continue
            name, a, b, one_filing, span = best
            same += one_filing
            other += not one_filing
            ratio = 100.0 * (a["val"] / b["val"] - 1)
            ratios.append(ratio)
            if len(examples) < 14:
                examples.append("%s %+.2f%% (%s, %d-day period to %s, %s)" % (min(by_file[k]), ratio, name, span, a["end"], "one filing" if one_filing else "two filings"))
        r.log("of %d copies: both periods in ONE filing %d; in two filings %d; no fresh pair %d" % (len(usable), same, other, none_))
        if ratios:
            q = sorted(ratios)
            r.log("the change: median %+.2f%%, 10th percentile %+.2f%%, 90th %+.2f%%; at or under -3%%: %d; at or over +10%%: %d; at or over +80%%: %d" % (
                statistics.median(q), q[len(q) // 10], q[len(q) * 9 // 10], sum(1 for x in q if x <= -3), sum(1 for x in q if x >= 10), sum(1 for x in q if x >= 80)))
        r.log("examples: %s" % clean("; ".join(examples)))

        r.section("E. what is already published per ticker")
        latest, n1 = doc("data/warm/sec-ratios/latest.json.gz")
        fund, n2 = doc("data/warm/sec-ratios/fundamentals.json.gz")
        for label, d, n in (("sec-ratios latest", latest, n1), ("sec-ratios fundamentals", fund, n2)):
            d = d or {}
            tick = d.get("tickers") or d.get("ratios") or {}
            one = tick.get("AAPL") if isinstance(tick, dict) else None
            r.log("%s: %s B; top level %s; tickers %s; AAPL: %s" % (label, format(n, ","), sorted(d)[:14], len(tick) if isinstance(tick, dict) else "-", clean(json.dumps(shape(one) if one else None)[:900])))
        found, token = [], None
        for prefix in ("data/insider", "data/ownership", "data/form4", "data/stakes"):
            token = None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "Delimiter": "/"}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                found += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents") or [] if o["Key"].endswith(".json")]
                token = page.get("NextContinuationToken")
                if not token:
                    break
        for key, size, when in sorted(found, key=lambda x: x[0])[:40]:
            age = (date.today() - when.date()).days
            if size > 40_000_000 or age > 10:
                r.log("%-52s %12s B, %3d days old (not opened)" % (key, format(size, ","), age))
                continue
            d, _ = doc(key)
            r.log(clean("%-52s %12s B, %3d days old | %s" % (key, format(size, ","), age, json.dumps(shape(d))[:620])))
        r.kv(copies=len(by_file), sample=len(usable), one_filing_pairs=same, fresh_buybacks=fresh.get("buybacks"), fresh_stock_compensation=fresh.get("stock_compensation"))


if __name__ == "__main__":
    main()
