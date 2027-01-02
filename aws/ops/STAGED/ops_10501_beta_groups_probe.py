"""ops 10501 - read-only probe for Beta vs leaders per market (Khalid, 2026-12-22: "make sure you are comparing the real
betas to the leaders for ex in crypto you will be comparing bitcoin and ethereum to altcoins").

Checks what the per-group build can read, and changes nothing:
  1. FMP: S&P 500 list + change history, profiles (sector, industry) of current and former members, screener counts
     per industry, daily bars with volume (first dates) for stocks, delisted names, gold, silver, Russell 2000, world funds.
  2. Coin Metrics bank in the bucket (data/warm/coinmetrics/a/): how many coins, which have price and market value, from when.
  3. FRED: ICE BofA total return indexes (investment grade, high yield, CCC and lower): first and last dates.
"""
from pathlib import Path
import gzip
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
from managed_secret import managed_secret  # noqa: E402

NAME = "ops_10501_beta_groups_probe"
BUCKET = "justhodl-dashboard-live"


def get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-BetaLeaders-probe/1.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


with report(NAME) as r:
    import boto3
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fred = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))

    def fmp(path, **p):
        p["apikey"] = key
        return get("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(p)))

    r.section("1. FMP lists")
    try:
        cons = fmp("sp500-constituent")
        ch = fmp("historical-sp500-constituent")
        r.kv(members=len(cons), changes=len(ch), member_keys=sorted(cons[0].keys()), change_keys=sorted(ch[0].keys()),
             oldest_change=min((c.get("date") or "9") for c in ch), sample_change=json.dumps(ch[-1])[:300])
        removed = sorted({c.get("removedTicker") for c in ch if c.get("removedTicker")})
        r.kv(removed_tickers=len(removed), some=removed[:40])
    except Exception as e:  # noqa: BLE001
        r.fail("sp500 lists: %s" % e)
    for t in ["NVDA", "AMAT", "JPM", "KEY", "AMGN", "XOM", "NEM", "PAAS", "LEH", "WB", "ALTR", "XLNX", "CELG"]:
        try:
            p = fmp("profile", symbol=t)
            p = p[0] if isinstance(p, list) and p else {}
            r.kv(**{t: "%s | %s | %s | active=%s" % (p.get("companyName"), p.get("sector"), p.get("industry"), p.get("isActivelyTrading"))})
        except Exception as e:  # noqa: BLE001
            r.kv(**{t: "profile error %s" % e})
    for ind in ["Semiconductors", "Banks - Regional", "Banks - Diversified", "Biotechnology", "Gold", "Silver",
                "Other Precious Metals", "Other Precious Metals & Mining", "Oil & Gas E&P"]:
        try:
            rows = fmp("company-screener", industry=ind, country="US", marketCapMoreThan=500000000, isEtf="false",
                       isFund="false", isActivelyTrading="true", limit=1000)
            rows = rows if isinstance(rows, list) else []
            rows.sort(key=lambda x: -(x.get("marketCap") or 0))
            r.kv(**{ind: "%d names; top %s; keys %s" % (len(rows), [x.get("symbol") for x in rows[:8]],
                                                        sorted(rows[0].keys()) if rows else [])})
        except Exception as e:  # noqa: BLE001
            r.kv(**{ind: "screener error %s" % e})
    try:
        rows = fmp("company-screener", country="US", marketCapMoreThan=300000000, marketCapLowerThan=3000000000,
                   isEtf="false", isFund="false", isActivelyTrading="true", limit=3000)
        r.kv(small_caps=len(rows) if isinstance(rows, list) else rows)
    except Exception as e:  # noqa: BLE001
        r.kv(small_caps="error %s" % e)

    r.section("2. FMP daily bars")
    for t in ["NVDA", "KEY", "LEH", "WB", "ALTR", "GCUSD", "SIUSD", "^RUT", "VEIEX", "VTMGX", "EFA", "EEM", "SPHB",
              "BTCUSD", "ETHUSD"]:
        try:
            old = fmp("historical-price-eod/full", symbol=t, **{"from": "1985-01-01", "to": "1999-12-31"})
            new = fmp("historical-price-eod/full", symbol=t, **{"from": "2026-12-01"})
            old = old if isinstance(old, list) else []
            new = new if isinstance(new, list) else []
            r.kv(**{t: "old %d rows first %s %s | new %d last %s | keys %s" % (
                len(old), old[-1].get("date") if old else None, json.dumps(old[-1])[:160] if old else "",
                len(new), new[0].get("date") if new else None, sorted((old or new or [{}])[0].keys()))})
        except Exception as e:  # noqa: BLE001
            r.kv(**{t: "error %s" % e})
    for t in ["GCUSD", "SIUSD", "EFA", "EEM", "LEH", "WB"]:
        try:
            mid = fmp("historical-price-eod/full", symbol=t, **{"from": "2000-01-01", "to": "2012-12-31"})
            mid = mid if isinstance(mid, list) else []
            r.kv(**{t + "_2000_2012": "%d rows first %s last %s" % (len(mid), mid[-1].get("date") if mid else None,
                                                                  mid[0].get("date") if mid else None)})
        except Exception as e:  # noqa: BLE001
            r.kv(**{t + "_2000_2012": "error %s" % e})

    r.section("3. Coin Metrics bank")
    s3 = boto3.client("s3", region_name="us-east-1")
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": "data/warm/coinmetrics/a/"}
        if tok:
            kw["ContinuationToken"] = tok
        page = s3.list_objects_v2(**kw)
        keys += [o["Key"] for o in page.get("Contents", [])]
        if not page.get("IsTruncated"):
            break
        tok = page["NextContinuationToken"]
    assets = sorted(k.split("/")[-1].replace(".json.gz", "") for k in keys)
    r.kv(coins=len(assets), names=" ".join(assets)[:3000])
    have = {"price": 0, "cap": 0, "both": 0}
    firsts = []
    for a in assets:
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="data/warm/coinmetrics/a/%s.json.gz" % a)["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception as e:  # noqa: BLE001
            r.kv(**{a: "read error %s" % e})
            continue
        m = doc.get("m") or {}
        p, c = m.get("PriceUSD") or [], m.get("CapMrktCurUSD") or []
        have["price"] += bool(p)
        have["cap"] += bool(c)
        have["both"] += bool(p and c)
        if p:
            firsts.append((a, p[0][0], p[-1][0], len(p), c[0][0] if c else None, round(c[-1][1] / 1e9, 2) if c else None))
        if a in ("btc", "eth", "luna", "lunc", "ftt", "xem", "usdt", "wbtc", "steth"):
            r.kv(**{a: "metrics %s" % sorted(m.keys())[:40]})
    r.kv(**have)
    firsts.sort(key=lambda x: x[1])
    r.kv(price_first_dates=json.dumps(firsts[:400])[:6000])

    r.section("4. FRED ICE BofA total return")
    for sid in ["BAMLCC0A0CMTRIV", "BAMLHYH0A0HYM2TRIV", "BAMLHYH0A3CMTRIV", "BAMLCC0A4BBBTRIV"]:
        try:
            js = get("https://api.stlouisfed.org/fred/series/observations?series_id=%s&api_key=%s&file_type=json" % (sid, fred))
            ob = [o for o in js.get("observations", []) if o.get("value") not in (".", "")]
            r.kv(**{sid: "%d obs %s .. %s" % (len(ob), ob[0]["date"] if ob else None, ob[-1]["date"] if ob else None)})
        except Exception as e:  # noqa: BLE001
            r.kv(**{sid: "error %s" % str(e)[:120]})
