#!/usr/bin/env python3
"""ops 9401 - second read-only probe for the asset picker: historical market values (for value ratios as of each
month), the light price rows' fields, FRED series for the regime and for bond total returns back to 1996, and the
fund files the ETF scorecard will read. Prints no key and no link with a key.
"""
from pathlib import Path
import gzip, json, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9401_asset_picker_probe_two"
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
        return "{" + ", ".join("%s:%s" % (k, shape(x, depth + 1)) for k, x in list(v.items())[:24]) + (" ..+%d" % (len(v) - 24) if len(v) > 24 else "") + "}"
    if isinstance(v, list):
        return "list[%d]%s" % (len(v), (" of " + shape(v[0], depth + 1)) if v and depth < 2 else "")
    return type(v).__name__ + "=" + str(v)[:40]


def listing(s3, prefix, delim="/", maxkeys=60):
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
        return json.loads(r.read()), round(time.time() - t, 2)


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
        r.heading("ops 9401 - asset picker, second probe")
        r.section("FMP historical market value")
        for sym, a, b in [("AAPL", "1995-01-01", "2026-12-31"), ("AAPL", "1995-01-01", "2010-12-31"), ("XOM", "1995-01-01", "2010-12-31"),
                          ("LEH", "1995-01-01", "2010-12-31"), ("YHOO", "1995-01-01", "2018-12-31"), ("MON", "1995-01-01", "2018-12-31"),
                          ("ENRNQ", "1995-01-01", "2005-12-31")]:
            try:
                rows, sec = F("historical-market-capitalization", symbol=sym, limit=10000, **{"from": a, "to": b})
                ds = sorted(x.get("date") for x in rows) if isinstance(rows, list) else []
                r.log("%s %s..%s: %s rows %s..%s %ss first %s" % (sym, a, b, len(ds), ds[0] if ds else None, ds[-1] if ds else None, sec,
                                                                 shape(rows[0]) if isinstance(rows, list) and rows else shape(rows)))
            except Exception as e:  # noqa: BLE001
                r.warn("%s mcap failed %s" % (sym, type(e).__name__))
        for path in ["historical-price-eod/light", "historical-price-eod/full", "historical-price-eod/dividend-adjusted"]:
            try:
                rows, sec = F(path, symbol="AAPL", **{"from": "2020-08-25", "to": "2020-09-02"})
                rows.sort(key=lambda x: x.get("date"))
                r.log("%s AAPL around the 2020 split: %s" % (path, [{k: v for k, v in x.items() if k != "symbol"} for x in rows[:5]]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s failed %s" % (path, type(e).__name__))
        try:
            rows, sec = F("shares-float", symbol="AAPL")
            r.log("shares-float %s" % shape(rows))
        except Exception as e:  # noqa: BLE001
            r.warn("shares-float %s" % type(e).__name__)

        r.section("FRED series (first, last, count)")
        for sid in ["CFNAIMA3", "CFNAI", "CPIAUCNS", "DTB3", "TB3MS", "DGS2", "DGS5", "DGS10", "DGS20", "DGS30", "GS10", "GS20", "GS30",
                    "BAMLCC0A0CMTRIV", "BAMLHYH0A0HYM2TRIV", "BAMLEMCBPITRIV", "BAMLCC0A4BBBTRIV", "BAMLCC0A1AAATRIV", "USREC", "T10Y2Y"]:
            try:
                q = {"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1985-01-01", "frequency": "m",
                     "aggregation_method": "eop"}
                js, sec = http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q))
                obs = [o for o in js.get("observations", []) if o.get("value") not in (".", None)]
                r.log("%s: %d monthly obs %s..%s last %s" % (sid, len(obs), obs[0]["date"] if obs else None, obs[-1]["date"] if obs else None,
                                                             obs[-1]["value"] if obs else None))
            except Exception as e:  # noqa: BLE001
                r.warn("%s failed %s" % (sid, type(e).__name__))
        try:
            q = {"series_id": "CFNAIMA3", "api_key": fred, "file_type": "json", "observation_start": "1995-01-01", "output_type": 4,
                 "realtime_start": "1776-07-04", "realtime_end": "9999-12-31"}
            js, sec = http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q))
            obs = js.get("observations", [])
            r.log("CFNAIMA3 first release: %d obs; first %s; last %s" % (len(obs), obs[:2], obs[-2:]))
        except Exception as e:  # noqa: BLE001
            r.warn("CFNAIMA3 first release failed %s" % type(e).__name__)

        r.section("fund files")
        for key in ["data/smart-money-footprints/etfs.json", "data/etf-universe/funds.json", "data/etf-universe.json", "data/etf-flows.json",
                    "data/smart-money-heat.json", "data/institutional-money.json"]:
            js, size = get(s3, key)
            r.log("%s: %s %s" % (key, size, shape(js)[:1500] if js is not None else ""))
            if isinstance(js, dict):
                for k, v in list(js.items())[:30]:
                    if isinstance(v, list) and v and isinstance(v[0], dict):
                        r.log("   %s[0] = %s" % (k, shape(v[0])[:900]))
        for prefix in ["etf-bank/", "data/etf-bank/", "data/warm/etf/", "etf-universe-bank/", "data/etf-universe/", "data/warm/etf-bank/"]:
            p, c, t = listing(s3, prefix)
            r.log("%s: %d prefixes %s | %d keys %s" % (prefix, len(p), p[:12], len(c), c[:8]))
        try:
            rows, sec = F("etf/info", symbol="SPY")
            r.log("etf/info SPY: %s" % shape(rows))
            rows, sec = F("etf-list")
            r.log("etf-list: %s" % shape(rows))
        except Exception as e:  # noqa: BLE001
            r.warn("etf endpoints %s" % type(e).__name__)
    sys.exit(0)


if __name__ == "__main__":
    main()
