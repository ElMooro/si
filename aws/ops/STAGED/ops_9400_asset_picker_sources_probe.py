#!/usr/bin/env python3
"""ops 9400 - read-only probe for the asset picker (stocks, ETFs and every asset class ranked by return for the risk).

Khalid, 2026-12-17 05:20 UTC: build the multi-factor score, earnings drift, accounting screens, smart money signals,
ETF scorecard and regime rotation, "biggest gains smallest risk in all asset classes ... picked perfectly with no
error". Before the engine is written: how deep FMP's dividend-adjusted closes go per call and for former S&P 500
members, how far back FMP's yearly statements go and whether their filing dates are real, the S&P 500 change list,
the private banks other engines already keep (earnings rows, cross-asset closes), insider and 13F history files, the
fund universe's fields, and whether FRED's first-release values answer. Prints no key and no link with a key.
"""
from pathlib import Path
import gzip, json, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9400_asset_picker_sources_probe"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "JustHodl-AssetPicker/probe", "Accept": "application/json"}


def get(s3, key):
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        return None, type(e).__name__
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), len(body)
    except Exception as e:  # noqa: BLE001
        return None, "not json %s" % type(e).__name__


def shape(v, depth=0):
    if isinstance(v, dict):
        if depth >= 2:
            return "dict[%d]" % len(v)
        return "{" + ", ".join("%s:%s" % (k, shape(x, depth + 1)) for k, x in list(v.items())[:22]) + (" ..+%d" % (len(v) - 22) if len(v) > 22 else "") + "}"
    if isinstance(v, list):
        return "list[%d]%s" % (len(v), (" of " + shape(v[0], depth + 1)) if v and depth < 2 else "")
    return type(v).__name__ + "=" + str(v)[:40]


def listing(s3, prefix, delim="/", maxkeys=1000):
    try:
        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, Delimiter=delim, MaxKeys=maxkeys)
        return ([p["Prefix"] for p in resp.get("CommonPrefixes", [])],
                [(o["Key"], o["Size"], o["LastModified"].isoformat()[:16]) for o in resp.get("Contents", [])], resp.get("IsTruncated"))
    except Exception as e:  # noqa: BLE001
        return [], [("error " + type(e).__name__, 0, "")], False


def http(url, timeout=60):
    req = urllib.request.Request(url, headers=UA)
    t = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        hdr = {k: v for k, v in r.headers.items() if "limit" in k.lower() or "remaining" in k.lower()}
        return json.loads(r.read()), hdr, round(time.time() - t, 2)


def main():
    import boto3
    from ops_report import report
    from managed_secret import managed_secret
    s3 = boto3.client("s3", region_name="us-east-1")
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fred = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))

    def F(path, **p):
        p["apikey"] = fmp
        return http("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(p)))

    with report(NAME) as r:
        r.heading("ops 9400 - asset picker sources")
        r.log("fmp key %s, fred key %s" % (bool(fmp), bool(fred)))

        r.section("FMP S&P 500 list and changes")
        try:
            cons, h, sec = F("sp500-constituent")
            r.log("members %d hdr %s %ss; first %s" % (len(cons), h, sec, shape(cons[0])))
            ch, h, sec = F("historical-sp500-constituent")
            dates = sorted((c.get("date") or "")[:10] for c in ch)
            r.log("changes %d from %s to %s; first row %s" % (len(ch), dates[0], dates[-1], shape(ch[-1])))
            removed = [c.get("removedTicker") for c in sorted(ch, key=lambda c: c.get("date") or "") if c.get("removedTicker")]
            r.log("removed sample (oldest 12): %s" % removed[:12])
            r.log("removed sample (2008-2010): %s" % [c.get("removedTicker") for c in ch if "2008" <= (c.get("date") or "") < "2010" and c.get("removedTicker")][:15])
        except Exception as e:  # noqa: BLE001
            r.warn("list failed %s" % type(e).__name__)
            removed = []

        r.section("FMP dividend-adjusted closes: depth per call")
        for sym, a, b in [("AAPL", "1990-01-01", "2026-12-31"), ("AAPL", "1990-01-01", "2001-12-31"), ("XOM", "1995-01-01", "2008-12-31"),
                          ("SPY", "1993-01-01", "2026-12-31")]:
            try:
                rows, h, sec = F("historical-price-eod/dividend-adjusted", symbol=sym, **{"from": a, "to": b})
                ds = sorted(x.get("date") for x in rows)
                r.log("%s %s..%s: %d rows %s..%s %ss first %s" % (sym, a, b, len(rows), ds[0] if ds else None, ds[-1] if ds else None, sec, shape(rows[0]) if rows else None))
            except Exception as e:  # noqa: BLE001
                r.warn("%s %s failed %s" % (sym, a, type(e).__name__))
        for sym in (removed[:6] + ["LEH", "WB", "WM", "CFC", "ENRNQ", "BSC", "MER", "GM", "WCOM", "YHOO", "TWX", "CELG", "RHT", "MON", "EMC"]):
            try:
                rows, h, sec = F("historical-price-eod/dividend-adjusted", symbol=sym, **{"from": "1995-01-01", "to": "2008-12-31"})
                ds = sorted(x.get("date") for x in rows) if isinstance(rows, list) else []
                rows2, h, sec = F("historical-price-eod/light", symbol=sym, **{"from": "1995-01-01", "to": "2008-12-31"})
                d2 = sorted(x.get("date") for x in rows2) if isinstance(rows2, list) else []
                r.log("former %s: adj %d %s..%s | light %d %s..%s" % (sym, len(ds), ds[0] if ds else None, ds[-1] if ds else None, len(d2), d2[0] if d2 else None, d2[-1] if d2 else None))
            except Exception as e:  # noqa: BLE001
                r.warn("former %s failed %s" % (sym, type(e).__name__))

        r.section("FMP yearly statements")
        for sym in ["AAPL", "XOM", "GE", "MON", "YHOO"]:
            for path in ["income-statement", "balance-sheet-statement", "cash-flow-statement"]:
                try:
                    rows, h, sec = F(path, symbol=sym, period="annual", limit=40)
                    if not isinstance(rows, list) or not rows:
                        r.log("%s %s: %s" % (sym, path, shape(rows)))
                        continue
                    rows.sort(key=lambda x: x.get("date") or "")
                    r.log("%s %s: %d years %s..%s %ss" % (sym, path, len(rows), rows[0].get("date"), rows[-1].get("date"), sec))
                    for x in rows[:2] + rows[-2:]:
                        r.log("   date %s filingDate %s acceptedDate %s fy %s period %s" % (x.get("date"), x.get("filingDate"), x.get("acceptedDate"), x.get("fiscalYear"), x.get("period")))
                    if sym == "AAPL":
                        r.log("   fields: %s" % sorted(rows[-1].keys()))
                except Exception as e:  # noqa: BLE001
                    r.warn("%s %s failed %s" % (sym, path, type(e).__name__))
        try:
            rows, h, sec = F("income-statement", symbol="AAPL", period="quarter", limit=200)
            rows.sort(key=lambda x: x.get("date") or "")
            r.log("AAPL quarterly income: %d %s..%s; oldest filing %s / %s" % (len(rows), rows[0].get("date"), rows[-1].get("date"), rows[0].get("filingDate"), rows[0].get("acceptedDate")))
        except Exception as e:  # noqa: BLE001
            r.warn("quarterly failed %s" % type(e).__name__)
        for path, p in [("ratios-ttm", {"symbol": "AAPL"}), ("analyst-estimates", {"symbol": "AAPL", "period": "annual", "limit": 5}),
                        ("grades-historical", {"symbol": "AAPL", "limit": 5}), ("etf/info", {"symbol": "SPY"}), ("etf/holdings", {"symbol": "XLK"})]:
            try:
                rows, h, sec = F(path, **p)
                r.log("%s: %s" % (path, shape(rows)))
            except Exception as e:  # noqa: BLE001
                r.warn("%s failed %s" % (path, type(e).__name__))

        r.section("Private banks already kept")
        for pre in ["earnings-season-bank/", "earnings-season-bank/earn/", "asset-returns-bank/", "asset-performance-bank/", "asset-performance-bank/v2/",
                    "data/insider-history/", "data/warm/institutions/periods/", "data/etf-universe/", "sector-exposure-bank/v1/"]:
            d, k, t = listing(s3, pre)
            r.log("%s dirs %s | %d keys (truncated %s) first %s last %s" % (pre, d[:8], len(k), t, k[:2], k[-2:]))
        for key in ["earnings-season-bank/earn/AAPL.json.gz", "earnings-season-bank/earn/LEH.json.gz", "earnings-season-bank/sectors.json.gz",
                    "asset-returns-bank/SPY.json.gz", "asset-returns-bank/EURUSD.json.gz", "asset-returns-bank/BTCUSD.json.gz",
                    "data/insider-history/t/AAPL.json", "data/insider-history/stocks.json", "data/etf-universe/funds.json",
                    "data/market-map.json", "data/global-business-cycle.json", "data/macro-regime.json", "data/institutions/t/AAPL.json"]:
            doc, sz = get(s3, key)
            r.log("%s size=%s %s" % (key, sz, shape(doc)))
            if key.endswith("earn/AAPL.json.gz") and isinstance(doc, dict):
                rows = doc.get("rows") or []
                r.log("   rows %d oldest %s newest %s" % (len(rows), rows[-1] if rows else None, rows[0] if rows else None))
            if key.startswith("asset-returns-bank") and isinstance(doc, dict):
                rows = doc.get("rows") or []
                r.log("   %s basis %s rows %d %s..%s" % (key, doc.get("basis"), len(rows), rows[0] if rows else None, rows[-1] if rows else None))
            if key.endswith("insider-history/t/AAPL.json") and isinstance(doc, dict):
                for kk, v in doc.items():
                    if isinstance(v, list) and v:
                        r.log("   %s: %d first %s last %s" % (kk, len(v), json.dumps(v[0])[:300], json.dumps(v[-1])[:300]))
                    elif isinstance(v, dict):
                        r.log("   %s: %s" % (kk, json.dumps(v)[:400]))
            if key.endswith("stocks.json") and isinstance(doc, dict):
                for kk, v in doc.items():
                    if isinstance(v, list) and v:
                        r.log("   %s: %d first %s" % (kk, len(v), json.dumps(v[0])[:400]))
                    elif not isinstance(v, (dict, list)):
                        r.log("   %s: %s" % (kk, str(v)[:200]))
            if key.endswith("funds.json") and isinstance(doc, dict):
                for kk, v in doc.items():
                    if isinstance(v, list) and v:
                        r.log("   %s: %d first %s second %s" % (kk, len(v), json.dumps(v[0])[:500], json.dumps(v[1])[:300]))
                    else:
                        r.log("   %s: %s" % (kk, json.dumps(v)[:300]))
            if key.endswith("market-map.json") and isinstance(doc, dict):
                r.log("   tiles first %s" % json.dumps((doc.get("tiles") or [None])[0])[:300])
            if key.endswith("institutions/t/AAPL.json") and isinstance(doc, dict):
                r.log("   %s" % json.dumps(doc)[:900])
        d, k, t = listing(s3, "data/warm/institutions/periods/")
        if k:
            doc, sz = get(s3, k[-1][0])
            r.log("newest period %s size=%s %s" % (k[-1][0], sz, shape(doc)))
            if isinstance(doc, dict):
                for kk, v in doc.items():
                    if isinstance(v, dict) and v:
                        one = next(iter(v.items()))
                        r.log("   %s: %d items, one %s" % (kk, len(v), json.dumps(one)[:300]))
                    elif isinstance(v, list) and v:
                        r.log("   %s: list %d one %s" % (kk, len(v), json.dumps(v[0])[:300]))

        r.section("FRED first-release values")
        for sid in ["INDPRO", "CPIAUCSL", "PAYEMS", "CFNAI", "T10Y2Y"]:
            for ot in (1, 4):
                try:
                    url = "https://api.stlouisfed.org/fred/series/observations?%s" % urllib.parse.urlencode(
                        {"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1994-01-01", "output_type": ot,
                         "realtime_start": "1776-07-04", "realtime_end": "9999-12-31"} if ot == 4 else
                        {"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1994-01-01"})
                    doc, h, sec = http(url)
                    obs = doc.get("observations") or []
                    r.log("%s output_type=%d: %d obs first %s last %s %ss" % (sid, ot, len(obs), json.dumps(obs[0])[:160] if obs else None, json.dumps(obs[-1])[:160] if obs else None, sec))
                except Exception as e:  # noqa: BLE001
                    r.warn("%s ot=%d failed %s %s" % (sid, ot, type(e).__name__, str(e)[:80]))
    sys.exit(0)


if __name__ == "__main__":
    main()
