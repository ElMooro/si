#!/usr/bin/env python3
"""ops 7175 - MEASURE before building: can the news FMP already sends us stand in for Massive's news?  READ-ONLY.

Four engines ask Massive's /v2/reference/news (narrative-density-tracker: 30 days of the whole market, up to 6,000
articles; deal-scanner: the newest 2,800 as one leg; financial-secretary and stock-analyzer: the newest few, or one
ticker's).  The FMP bank already keeps FMP's news feeds a day at a time (data/warm/fmp/news-*-latest/<day>.json.gz).

  1. what the bank keeps: days present, rows a day, the hours a day's file spans, tickers
  2. FMP live (6 light requests): how deep its pages go and how many articles it publishes a day; one ticker's news
  3. Massive live (3 requests): its newest 2,000 articles - per day, publishers, tickers an article, insights
  4. the same article in both: the clock FMP's publishedDate is on; how much of Massive's news FMP carries

Keys from SSM, never printed; no address that carries one is logged.  Nothing is written, no function is invoked.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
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
NAME = "ops_7175_news_sources_measure"
BUCKET = "justhodl-dashboard-live"
FEEDS = ["news-stock-latest", "news-general-latest", "news-press-releases-latest", "fmp-articles"]
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def norm(title):
    return re.sub(r"[^a-z0-9]+", " ", str(title or "").lower()).strip()[:90]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        now = datetime.now(timezone.utc)
        r.heading("7175 - news: FMP's feeds beside Massive's, %s (read-only)" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1. the bank
        r.section("1. what the FMP bank keeps")
        bank = {}                                    # feed -> {day: rows}
        for feed in FEEDS:
            keys = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/fmp/%s/" % feed):
                keys += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents") or []]
            days = sorted(k for k in keys if re.search(r"/\d{4}-\d{2}-\d{2}\.json\.gz$", k[0]))
            recent = [k for k in days if k[0][-18:-8] >= (now - timedelta(days=45)).date().isoformat()]
            say("%s: %d day files in all (%s .. %s), %d in the last 45 days; newest written %s" % (
                feed, len(days), days[0][0][-18:-8] if days else None, days[-1][0][-18:-8] if days else None, len(recent),
                days[-1][2].strftime("%m-%d %H:%M UTC") if days else None))
            bank[feed] = {}
            for key, _size, _at in recent[-45:]:
                try:
                    doc = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
                    rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("data") or [])
                    bank[feed][key[-18:-8]] = [x for x in rows if isinstance(x, dict)]
                except Exception as e:  # noqa: BLE001
                    say("   %s not read: %s" % (key[-18:-8], type(e).__name__))
            got = bank[feed]
            if got:
                n = sorted(len(v) for v in got.values())
                spans = []
                for day, rows in got.items():
                    ts = sorted(str(x.get("publishedDate") or x.get("date") or "")[:19] for x in rows if x.get("publishedDate") or x.get("date"))
                    if len(ts) > 1:
                        try:
                            spans.append((datetime.strptime(ts[-1][:19].replace("T", " "), "%Y-%m-%d %H:%M:%S") - datetime.strptime(ts[0][:19].replace("T", " "), "%Y-%m-%d %H:%M:%S")).total_seconds() / 3600)
                        except ValueError:
                            pass
                spans.sort()
                syms = Counter(str(x.get("symbol")) for rows in got.values() for x in rows if x.get("symbol"))
                urls = {x.get("url") or x.get("link") for rows in got.values() for x in rows}
                first = next(iter(got.values()))[0] if next(iter(got.values())) else {}
                say("   rows a day: median %d (min %d, max %d); the hours one day's file spans: median %s (min %s, max %s); distinct articles %d of %d rows; tickers %d; fields %s" % (
                    n[len(n) // 2], n[0], n[-1], round(spans[len(spans) // 2], 1) if spans else None, round(spans[0], 1) if spans else None,
                    round(spans[-1], 1) if spans else None, len(urls), sum(n), len(syms), sorted(first)[:12]))
                missing = [d for d in ((now - timedelta(days=i)).date().isoformat() for i in range(1, 31)) if d not in got]
                say("   days of the last 30 with no file: %d %s" % (len(missing), missing[:12]))

        # ------------------------------------------------------------------ 2. FMP live
        r.section("2. FMP live: how deep the pages go")
        fmp_key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        live = []

        def fmp(path):
            time.sleep(0.4)
            try:
                with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/%s&apikey=%s" % (path, fmp_key),
                                                                   headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    raw = resp.read()
                    return json.loads(raw), len(raw), None
            except urllib.error.HTTPError as e:
                return None, 0, "HTTP %s" % e.code
            except Exception as e:  # noqa: BLE001
                return None, 0, type(e).__name__

        for page in (0, 1, 5, 20):
            rows, size, err = fmp("news/stock-latest?page=%d&limit=250" % page)
            if err or not isinstance(rows, list):
                say("   stock-latest page %d: %s" % (page, err or "not a list"))
                continue
            ts = sorted(str(x.get("publishedDate"))[:19] for x in rows if x.get("publishedDate"))
            live += rows
            say("   stock-latest page %2d: %d rows, %d KB, published %s .. %s" % (page, len(rows), size // 1024, ts[0] if ts else None, ts[-1] if ts else None))
        one, size, err = fmp("news/stock?symbols=AAPL&limit=8")
        say("   one ticker (AAPL, 8): %s" % (err or "%d rows, newest %s, fields %s" % (len(one), one and one[0].get("publishedDate"), sorted(one[0]) if one else None)))
        gen, size, err = fmp("news/general-latest?page=0&limit=250")
        say("   general-latest page 0: %s" % (err or "%d rows, %d with a symbol" % (len(gen), sum(1 for x in gen if x.get("symbol")))))
        if live:
            ts = sorted(str(x.get("publishedDate"))[:19] for x in live if x.get("publishedDate"))
            say("   newest FMP publishedDate %s when the runner's clock said %s UTC" % (ts[-1], now.strftime("%Y-%m-%d %H:%M:%S")))

        # ------------------------------------------------------------------ 3. Massive live
        r.section("3. Massive live: its newest articles")
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        theirs, url = [], "https://api.polygon.io/v2/reference/news?limit=1000&order=desc&sort=published_utc"
        for _ in range(2):
            time.sleep(1.3)
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    d = json.loads(resp.read())
            except urllib.error.HTTPError as e:
                say("   Massive: HTTP %s" % e.code)
                break
            theirs += d.get("results") or []
            url = d.get("next_url")
            if not url:
                break
        if theirs:
            per_day = Counter(str(a.get("published_utc"))[:10] for a in theirs)
            pubs = Counter((a.get("publisher") or {}).get("name") for a in theirs)
            nt = sorted(len(a.get("tickers") or []) for a in theirs)
            say("   %d articles, %s .. %s; a day: %s" % (len(theirs), min(per_day), max(per_day), dict(sorted(per_day.items())[-6:])))
            say("   publishers: %s" % dict(pubs.most_common(9)))
            say("   tickers an article: median %d, none on %d, more than one on %d; with insights %d; with keywords %d; with a description %d; fields %s" % (
                nt[len(nt) // 2], sum(1 for x in nt if x == 0), sum(1 for x in nt if x > 1), sum(1 for a in theirs if a.get("insights")),
                sum(1 for a in theirs if a.get("keywords")), sum(1 for a in theirs if a.get("description")), sorted(theirs[0])))
        time.sleep(1.3)
        try:
            with urllib.request.urlopen(urllib.request.Request("https://api.polygon.io/v2/reference/news?ticker=AAPL&limit=8&order=desc&sort=published_utc",
                                                               headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                aapl = json.loads(resp.read()).get("results") or []
            say("   one ticker (AAPL, 8): newest %s, oldest %s" % (aapl[0].get("published_utc") if aapl else None, aapl[-1].get("published_utc") if aapl else None))
        except urllib.error.HTTPError as e:
            say("   Massive AAPL: HTTP %s" % e.code)

        # ------------------------------------------------------------------ 4. the same article in both
        r.section("4. the same article in both")
        ours = {}
        for rows in list(bank.get("news-stock-latest", {}).values()) + list(bank.get("news-press-releases-latest", {}).values()) + [live]:
            for x in rows:
                if x.get("title"):
                    ours.setdefault(norm(x["title"]), x)
        by_url = {str(x.get("url") or "").split("?")[0].rstrip("/"): x for x in ours.values() if x.get("url")}
        offsets, hit_title, hit_url, by_pub, by_pub_all = [], 0, 0, Counter(), Counter()
        newest_days = sorted({str(a.get("published_utc"))[:10] for a in theirs})[-3:]
        recent = [a for a in theirs if str(a.get("published_utc"))[:10] in newest_days]
        for a in recent:
            pub = (a.get("publisher") or {}).get("name")
            by_pub_all[pub] += 1
            m = ours.get(norm(a.get("title")))
            u = by_url.get(str(a.get("article_url") or "").split("?")[0].rstrip("/"))
            hit_title += m is not None
            hit_url += u is not None
            x = m or u
            if x is None:
                continue
            by_pub[pub] += 1
            try:
                t_theirs = datetime.strptime(str(a["published_utc"])[:19], "%Y-%m-%dT%H:%M:%S")
                t_ours = datetime.strptime(str(x.get("publishedDate"))[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S")
                offsets.append(round((t_ours - t_theirs).total_seconds() / 3600, 1))
            except (ValueError, KeyError):
                pass
        say("Massive's articles of %s: %d; FMP carries (bank's daily page + the four live pages) %d by title, %d by address" % (newest_days, len(recent), hit_title, hit_url))
        say("   by publisher (found of Massive's): %s" % {p: "%d/%d" % (by_pub[p], n) for p, n in by_pub_all.most_common(9)})
        say("   FMP's publishedDate minus Massive's published_utc, hours: %s" % dict(Counter(offsets).most_common(6)))
        r.kv(massive_recent=len(recent), found_by_title=hit_title, found_by_url=hit_url, fmp_live_rows=len(live))
        r.ok("measured")
    return 0


if __name__ == "__main__":
    sys.exit(main())
