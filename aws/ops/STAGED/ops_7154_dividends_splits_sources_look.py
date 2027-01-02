#!/usr/bin/env python3
"""ops 7154 - what a per-ticker index of dividends and splits can be built from, measured (read-only).

The stand-in answers /v3/reference/dividends?ticker= and /splits?ticker= only from a ticker's WHOLE history on the shelf
(data/warm/massive-standin/dividends|splits/<T>.json.gz).  Nothing writes there yet.  Before building the index:

  1. the Polygon bank's monthly files: how many rows and tickers, how fresh each month is, is a row always in its month's file
  2. FMP's dividends-calendar and splits-calendar months in the FMP bank: how fresh, and do they agree with Massive's rows
  3. Massive's live answer for a few tickers beside the bank: how far behind the bank is

READ-ONLY: lists and reads objects, asks Massive nine small questions (key from SSM, sent as a header).  Nothing is written.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7154_dividends_splits_sources_look"
LIVE = "justhodl-dashboard-live"
PB, FMP = "data/warm/polygon-bank/", "data/warm/fmp/"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]

    def keys(prefix):
        out, token = [], None
        while True:
            kw = {"Bucket": LIVE, "Prefix": prefix, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            out.extend(page.get("Contents", []))
            token = page.get("NextContinuationToken")
            if not token:
                return out

    def read(k):
        raw = s3.get_object(Bucket=LIVE, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def rows_of(doc):
        if isinstance(doc, list):
            return doc
        if isinstance(doc, dict):
            for name in ("results", "data", "rows"):
                if isinstance(doc.get(name), list):
                    return doc[name]
        return []

    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        now = datetime.now(timezone.utc)
        r.heading("7154 - sources for a per-ticker index of dividends and splits (read-only), %s" % now.isoformat(timespec="minutes"))
        active = {x.get("ticker"): x.get("type") for x in rows_of(read(PB + "tickers-stocks-active/latest.json.gz"))}

        kept = {}
        r.section("1. the Polygon bank's months")
        for ds, field in (("dividends", "ex_dividend_date"), ("splits", "execution_date")):
            ks = [k for k in keys(PB + ds + "/") if re.search(r"/\d{4}-\d{2}\.json(\.gz)?$", k["Key"])]
            ks.sort(key=lambda k: k["Key"])
            t0 = time.time()
            with ThreadPoolExecutor(12) as pool:
                docs = list(pool.map(lambda k: rows_of(read(k["Key"])), ks))
            per, n_rows, out_of_month, no_date, ids, types = defaultdict(int), 0, 0, 0, Counter(), Counter()
            by_month = {}
            for k, rows in zip(ks, docs):
                month = re.search(r"(\d{4}-\d{2})\.json", k["Key"]).group(1)
                by_month[month] = rows
                for x in rows:
                    n_rows += 1
                    per[x.get("ticker")] += 1
                    d = str(x.get(field) or "")
                    no_date += 0 if d else 1
                    out_of_month += 1 if d and d[:7] != month else 0
                    if x.get("id"):
                        ids[x["id"]] += 1
                    if ds == "dividends":
                        types[str(x.get("dividend_type"))] += 1
            kept[ds] = by_month
            twice = sum(1 for v in ids.values() if v > 1)
            big = sorted(per.items(), key=lambda kv: -kv[1])[:6]
            say("%s: %d month files %s .. %s, %.1f MB kept, read in %.0f s; %d rows; %d tickers (%d of them in today's list of %d listings); rows with an id %d, an id seen twice %d; "
                "rows outside their file's month %d, rows with no date %d; most rows on one ticker %s%s" % (
                    ds, len(ks), ks[0]["Key"].rsplit("/", 1)[1][:7], ks[-1]["Key"].rsplit("/", 1)[1][:7], sum(k["Size"] for k in ks) / 1e6, time.time() - t0, n_rows, len(per),
                    sum(1 for t in per if t in active), len(active), sum(ids.values()), twice, out_of_month, no_date, big, "; types %s" % dict(types.most_common(6)) if types else ""))
            say("   the newest months: %s" % [(k["Key"].rsplit("/", 1)[1][:7], len(rows), "written %s" % k["LastModified"].strftime("%m-%d %H:%M")) for k, rows in list(zip(ks, docs))[-9:]])
            ages = sorted((now - k["LastModified"]).days for k in ks)
            say("   age of the month files in days: newest %d, median %d, oldest %d; written in the last 8 days: %d" % (ages[0], ages[len(ages) // 2], ages[-1], sum(1 for a in ages if a <= 8)))
            sample = next((x for x in by_month[sorted(by_month)[-1]] if x.get("ticker") in active), None)
            say("   a row: %s" % json.dumps({k: v for k, v in (sample or {}).items() if k != "id"})[:420])

        r.section("2. FMP's calendars in the FMP bank")
        fmp_kept = {}
        for ds, field in (("dividends-calendar", "date"), ("splits-calendar", "date")):
            ks = [k for k in keys(FMP + ds + "/") if re.search(r"/\d{4}-\d{2}\.json(\.gz)?$", k["Key"])]
            ks.sort(key=lambda k: k["Key"])
            if not ks:
                say("%s: no month file (%d objects under the folder)" % (ds, len(keys(FMP + ds + "/"))))
                continue
            say("%s: %d month files %s .. %s, %.1f MB; the newest: %s" % (
                ds, len(ks), ks[0]["Key"].rsplit("/", 1)[1][:7], ks[-1]["Key"].rsplit("/", 1)[1][:7], sum(k["Size"] for k in ks) / 1e6,
                [(k["Key"].rsplit("/", 1)[1][:7], k["Size"], "written %s" % k["LastModified"].strftime("%m-%d %H:%M")) for k in ks[-9:]]))
            ages = sorted((now - k["LastModified"]).days for k in ks)
            say("   age of the month files in days: newest %d, median %d, oldest %d; written in the last 8 days: %d" % (ages[0], ages[len(ages) // 2], ages[-1], sum(1 for a in ages if a <= 8)))
            months = {}
            for k in ks[-14:]:
                month = re.search(r"(\d{4}-\d{2})\.json", k["Key"]).group(1)
                doc = read(k["Key"])
                months[month] = rows_of(doc)
                if k is ks[-1]:
                    say("   top of the newest file: %s; a row: %s" % (sorted(doc)[:12] if isinstance(doc, dict) else "list", json.dumps(months[month][0] if months[month] else None)[:300]))
            fmp_kept[ds] = months

        r.section("3. do FMP's rows agree with Massive's, month by month (US listings on today's list)")
        spell = lambda s: str(s or "").replace("-", ".")                        # noqa: E731 - FMP writes BRK-B
        for ds, pds, pfield in (("dividends-calendar", "dividends", "ex_dividend_date"), ("splits-calendar", "splits", "execution_date")):
            for month in sorted(fmp_kept.get(ds, {}))[-8:]:
                theirs = [x for x in kept[pds].get(month, []) if x.get("ticker") in active]
                ours = [x for x in fmp_kept[ds][month] if spell(x.get("symbol")) in active]
                if pds == "dividends":
                    a = {(x["ticker"], x.get(pfield)): float(x.get("cash_amount") or 0) for x in theirs}
                    b = {(spell(x["symbol"]), x.get("date")): float(x.get("dividend") or 0) for x in ours}
                    both = [k for k in a if k in b]
                    near = sum(1 for k in both if a[k] and abs(b[k] / a[k] - 1) < 0.005)
                    adj = sum(1 for x in ours if x.get("adjDividend") not in (None, x.get("dividend")))
                    say("dividends %s: Massive %d rows (%d ticker-days), FMP %d rows (%d of all %d are on today's list); on both %d, the amount within 0.5%% on %d; only Massive %d e.g. %s; only FMP %d e.g. %s; FMP rows whose adjusted amount differs %d" % (
                        month, len(theirs), len(a), len(ours), len(ours), len(fmp_kept[ds][month]), len(both), near, len(set(a) - set(b)), sorted(set(a) - set(b))[:4],
                        len(set(b) - set(a)), sorted(set(b) - set(a))[:4], adj))
                else:
                    a = {(x["ticker"], x.get(pfield)): (float(x.get("split_to") or 0), float(x.get("split_from") or 0)) for x in theirs}
                    b = {(spell(x["symbol"]), x.get("date")): (float(x.get("numerator") or 0), float(x.get("denominator") or 0)) for x in ours}
                    both = [k for k in a if k in b]
                    same = sum(1 for k in both if a[k][1] and b[k][1] and abs((a[k][0] / a[k][1]) / (b[k][0] / b[k][1]) - 1) < 0.001)
                    say("splits %s: Massive %d, FMP %d (of %d rows); on both %d, the same ratio on %d; only Massive %s; only FMP %s" % (
                        month, len(a), len(b), len(fmp_kept[ds][month]), len(both), same, sorted(set(a) - set(b))[:5], sorted(set(b) - set(a))[:5]))

        r.section("4. Massive's live answer beside the bank")
        def massive(url):
            time.sleep(0.6)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__
        for t in ("KO", "AAPL", "MUB", "O", "NVDA", "JEPI"):
            live, err = massive("https://api.polygon.io/v3/reference/dividends?ticker=%s&limit=1000" % t)
            lrows = (live or {}).get("results") or []
            brows = [x for rows in kept["dividends"].values() for x in rows if x.get("ticker") == t]
            lset, bset = {(x.get("ex_dividend_date"), x.get("cash_amount")) for x in lrows}, {(x.get("ex_dividend_date"), x.get("cash_amount")) for x in brows}
            say("dividends %s: Massive now %d rows %s .. %s%s (more pages: %s); the bank %d rows %s .. %s; only Massive %d %s; only the bank %d %s" % (
                t, len(lrows), min((x[0] for x in lset), default=None), max((x[0] for x in lset), default=None), " [%s]" % err if err else "", bool((live or {}).get("next_url")),
                len(brows), min((x[0] for x in bset), default=None), max((x[0] for x in bset), default=None), len(lset - bset), sorted(lset - bset)[-3:], len(bset - lset), sorted(bset - lset)[-3:]))
        for t in ("AAPL", "NVDA", "GOOGL"):
            live, err = massive("https://api.polygon.io/v3/reference/splits?ticker=%s&limit=1000" % t)
            lset = {(x.get("execution_date"), x.get("split_from"), x.get("split_to")) for x in (live or {}).get("results") or []}
            bset = {(x.get("execution_date"), x.get("split_from"), x.get("split_to")) for rows in kept["splits"].values() for x in rows if x.get("ticker") == t}
            say("splits %s: Massive now %s%s; the bank %s; the same: %s" % (t, sorted(lset), " [%s]" % err if err else "", sorted(bset), lset == bset))
        r.ok("read")


if __name__ == "__main__":
    main()
