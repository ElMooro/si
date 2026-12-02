#!/usr/bin/env python3
"""ops 7147 - what the warehouse already holds for Massive's smaller pieces (lists, details, dividends, splits, related
companies, the whole-market coin and currency files), and how fresh each is.
READ-ONLY: lists keys and reads a few small objects; nothing is invoked or written.
Field NAMES, counts, type codes and dates are printed; identifier VALUES (figi, cik, cusip, isin, lei) are never printed."""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7147_reference_banks_look"
LIVE = "justhodl-dashboard-live"
PB = "data/warm/polygon-bank/"
FMP = "data/warm/fmp/"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
SECRET_FIELDS = ("figi", "cik", "cusip", "isin", "lei", "sedol")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def read(key):
        o = s3.get_object(Bucket=LIVE, Key=key)
        raw = o["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), o["LastModified"], len(raw)

    def keys(prefix, cap=40000):
        out, token = [], None
        while len(out) < cap:
            kw = {"Bucket": LIVE, "Prefix": prefix, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            out.extend(page.get("Contents", []))
            token = page.get("NextContinuationToken")
            if not token:
                break
        return out

    def folders(prefix):
        out, token = [], None
        while True:
            kw = {"Bucket": LIVE, "Prefix": prefix, "Delimiter": "/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            out.extend(p["Prefix"][len(prefix):].rstrip("/") for p in page.get("CommonPrefixes", []))
            token = page.get("NextContinuationToken")
            if not token:
                break
        return out

    def fields(row):
        return sorted(row)[:40] if isinstance(row, dict) else type(row).__name__

    def sample(row):
        """A row with identifier values taken out and long text cut."""
        if not isinstance(row, dict):
            return str(row)[:120]
        return {k: (str(v)[:48] if not isinstance(v, (int, float, bool, type(None))) else v) for k, v in row.items()
                if not any(s in k.lower() for s in SECRET_FIELDS) and not isinstance(v, (dict, list))}

    with report(NAME) as r:
        now = datetime.now(timezone.utc)
        r.heading("7147 - the warehouse's reference banks, as kept (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("1. the Polygon bank, dataset by dataset")
        for ds in ("dividends", "splits", "ipos"):
            try:
                ks = keys(PB + ds + "/", 3000)
                names = sorted(k["Key"][len(PB + ds) + 1:] for k in ks)
                newest = max(ks, key=lambda k: k["LastModified"])
                r.log("%s: %d objects, %.1f MB; names %s .. %s; last written %s (%s)" % (
                    ds, len(ks), sum(k["Size"] for k in ks) / 1e6, names[:2], names[-3:], newest["LastModified"].isoformat(timespec="minutes"), newest["Key"].rsplit("/", 1)[1]))
                last = [n for n in names if re.match(r"\d{4}-\d{2}\.json", n)][-1:]
                if last:
                    doc, when, size = read(PB + ds + "/" + last[0])
                    rows = doc if isinstance(doc, list) else (doc.get("results") or [])
                    dkey = "ex_dividend_date" if ds == "dividends" else "execution_date" if ds == "splits" else "listing_date"
                    dates = sorted(str(x.get(dkey) or "") for x in rows if isinstance(x, dict))
                    r.log(clean("   %s: %d rows, %d bytes, written %s; %s %s .. %s; fields %s; one %s" % (
                        last[0], len(rows), size, when.isoformat(timespec="minutes"), dkey, dates[:1], dates[-1:], fields(rows[0] if rows else None), json.dumps(sample(rows[0]) if rows else None)[:420])))
                    if ds == "dividends":
                        r.log("   tickers in that month: %d; AAPL rows %d; dividend_type %s" % (
                            len({x.get("ticker") for x in rows}), sum(1 for x in rows if x.get("ticker") == "AAPL"), dict(Counter(str(x.get("dividend_type")) for x in rows).most_common(5))))
            except Exception as e:                           # noqa: BLE001
                r.log("%s: %s %s" % (ds, type(e).__name__, clean(e)[:120]))
        for ds in ("grouped-crypto", "grouped-fx"):
            try:
                ks = keys(PB + ds + "/", 3000)
                names = sorted(k["Key"][len(PB + ds) + 1:] for k in ks)
                newest = max(ks, key=lambda k: k["LastModified"])
                r.log("%s: %d objects, %.1f MB; names %s .. %s; last written %s (%s)" % (
                    ds, len(ks), sum(k["Size"] for k in ks) / 1e6, names[:1], names[-3:], newest["LastModified"].isoformat(timespec="minutes"), newest["Key"].rsplit("/", 1)[1]))
                doc, when, size = read(PB + ds + "/" + names[-1])
                rows = doc.get("results") or []
                usd = [x for x in rows if str(x.get("T", "")).endswith("USD")]
                top = sorted(usd, key=lambda x: -(float(x.get("c") or 0) * float(x.get("v") or 0)))[:12]
                r.log("   %s: %d rows (%d against USD), written %s; top by money traded %s; a stamp %s" % (
                    names[-1], len(rows), len(usd), when.isoformat(timespec="minutes"), [x.get("T") for x in top],
                    datetime.fromtimestamp(rows[0]["t"] / 1000, timezone.utc).isoformat(timespec="minutes") if rows else None))
            except Exception as e:                           # noqa: BLE001
                r.log("%s: %s %s" % (ds, type(e).__name__, clean(e)[:120]))
        for ds in ("ticker-details", "related-companies", "ticker-events", "short-interest", "short-volume"):
            try:
                ks = keys(PB + ds + "/")
                if not ks:
                    r.log("%s: no object" % ds)
                    continue
                ages = sorted((now - k["LastModified"]).days for k in ks)
                r.log("%s: %d objects, %.1f MB; age in days: newest %d, median %d, oldest %d; written in the last 7 days: %d" % (
                    ds, len(ks), sum(k["Size"] for k in ks) / 1e6, ages[0], ages[len(ages) // 2], ages[-1], sum(1 for a in ages if a <= 7)))
            except Exception as e:                           # noqa: BLE001
                r.log("%s: %s %s" % (ds, type(e).__name__, clean(e)[:120]))
        try:
            doc, when, size = read(PB + "ticker-details/AAPL.json.gz")
            res = doc.get("results") or {}
            r.log(clean("ticker-details AAPL (written %s): %s" % (when.isoformat(timespec="minutes"), json.dumps({k: res.get(k) for k in (
                "ticker", "name", "market", "locale", "type", "active", "currency_name", "primary_exchange", "market_cap", "share_class_shares_outstanding",
                "weighted_shares_outstanding", "round_lot", "list_date", "sic_description", "total_employees", "ticker_root")})[:700])))
        except Exception as e:                               # noqa: BLE001
            r.log("ticker-details AAPL: %s" % type(e).__name__)
        try:
            doc, when, size = read(PB + "tickers-stocks-active/latest.json.gz")
            rows = doc if isinstance(doc, list) else (doc.get("results") or [])
            r.log("tickers-stocks-active latest (written %s, %d bytes): %d rows; type %s; market %s; exchange %s; active %s; sorted by ticker: %s; first %s last %s" % (
                when.isoformat(timespec="minutes"), size, len(rows), dict(Counter(str(x.get("type")) for x in rows).most_common(20)), dict(Counter(str(x.get("market")) for x in rows)),
                dict(Counter(str(x.get("primary_exchange")) for x in rows).most_common(8)), dict(Counter(str(x.get("active")) for x in rows)),
                [x.get("ticker") for x in rows] == sorted(x.get("ticker") for x in rows), rows[0].get("ticker"), rows[-1].get("ticker")))
            r.log(clean("   one row: %s" % json.dumps(sample(next(x for x in rows if x.get("ticker") == "AAPL")))[:500]))
        except Exception as e:                               # noqa: BLE001
            r.log("tickers-stocks-active: %s %s" % (type(e).__name__, clean(e)[:120]))
        try:
            mb = folders(PB + "minute-bars/")
            ks = keys(PB + "minute-bars/AAPL/", 3000)
            names = sorted(k["Key"].rsplit("/", 1)[1] for k in ks)
            r.log("minute-bars: %d names; AAPL %d days, %s .. %s" % (len(mb), len(ks), names[:1], names[-2:]))
        except Exception as e:                               # noqa: BLE001
            r.log("minute-bars: %s" % type(e).__name__)
        try:
            doc, when, size = read(PB + "manifest.json")
            per = doc.get("per_dataset") or {}
            for ds in ("tickers-stocks-active", "ticker-details", "related-companies", "dividends", "splits", "ipos", "grouped-crypto", "grouped-fx", "short-interest", "short-volume", "minute-bars"):
                r.log(clean("   manifest %s: %s" % (ds, json.dumps(per.get(ds))[:360])))
        except Exception as e:                               # noqa: BLE001
            r.log("manifest: %s" % type(e).__name__)

        r.section("2. the FMP bank's datasets")
        try:
            fs = folders(FMP)
            r.log("%d dataset folders: %s" % (len(fs), fs))
            for ds in fs:
                low = ds.lower()
                if not any(w in low for w in ("dividend", "split", "profile", "float", "peer", "news", "market-cap", "marketcap", "shares", "crypto", "forex", "list", "symbol", "etf", "ipo", "quote")):
                    continue
                prefix = FMP + ds + "/"
                first = s3.list_objects_v2(Bucket=LIVE, Prefix=prefix, MaxKeys=5).get("Contents", [])
                probe = None
                for cand in ("AAPL.json.gz", "latest.json.gz", "SPY.json.gz", "BTCUSD.json.gz", "EURUSD.json.gz"):
                    try:
                        s3.head_object(Bucket=LIVE, Key=prefix + cand)
                        probe = prefix + cand
                        break
                    except Exception:                        # noqa: BLE001
                        continue
                if probe is None and first:
                    small = sorted(first, key=lambda o: o["Size"])[0]
                    probe = small["Key"] if small["Size"] < 20000000 else None
                line = "%s: e.g. %s" % (ds, [o["Key"][len(prefix):] for o in first[:3]])
                if probe:
                    try:
                        doc, when, size = read(probe)
                        rows = doc if isinstance(doc, list) else (doc.get("data") or doc.get("results") or doc.get("rows") or doc.get("historical") or doc)
                        one = rows[0] if isinstance(rows, list) and rows else rows
                        line += "; read %s (written %s, %d bytes): top %s; rows %s; fields %s; one %s" % (
                            probe[len(prefix):], when.isoformat(timespec="minutes"), size, sorted(doc)[:14] if isinstance(doc, dict) else "list[%d]" % len(doc),
                            "list[%d]" % len(rows) if isinstance(rows, list) else type(rows).__name__, fields(one), json.dumps(sample(one))[:300])
                    except Exception as e:                   # noqa: BLE001
                        line += "; could not read %s (%s)" % (probe[len(prefix):], type(e).__name__)
                r.log(clean(line)[:1700])
        except Exception as e:                               # noqa: BLE001
            r.log("fmp bank: %s %s" % (type(e).__name__, clean(e)[:120]))

        r.section("3. other banks that could answer the whole-market coin file")
        for prefix in ("data/warm/cmc/", "data/warm/exchange-bars/", "data/warm/cryptoquant/", "data/warm/cq/"):
            try:
                fs = folders(prefix)
                first = s3.list_objects_v2(Bucket=LIVE, Prefix=prefix, MaxKeys=6).get("Contents", [])
                r.log("%s: folders %s; e.g. %s" % (prefix, fs[:30], [o["Key"][len(prefix):] for o in first[:5]]))
            except Exception as e:                           # noqa: BLE001
                r.log("%s: %s" % (prefix, type(e).__name__))
        try:
            ks = keys(FMP + "historical-price-eod-full/", 60000)
            names = [k["Key"].rsplit("/", 1)[1].replace(".json.gz", "") for k in ks]
            coins = sorted(n for n in names if re.fullmatch(r"[A-Z0-9]{2,10}USD", n))
            fresh = sum(1 for k in ks if (now - k["LastModified"]).days <= 3)
            r.log("the FMP price bank: %d symbols, %d written in the last 3 days; names ending USD: %d, e.g. %s" % (len(names), fresh, len(coins), coins[:40]))
        except Exception as e:                               # noqa: BLE001
            r.log("price bank: %s" % type(e).__name__)
        r.ok("read")


if __name__ == "__main__":
    main()
