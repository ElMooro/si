"""justhodl-ways-in - type anything (CCC, gold, Japan, NVDA) and see every fund, stock and other way to own it, the best one and why;
and a daily look across every market for where the openings are.

Khalid, 2026-12-30 16:20 UTC: "I think you should add an engine that would tell me all the different ways and the best way to invest in an
instrument for ex: i can type in CCC andnit would give me all the different etfs, stocks and ways to invest in that and get exposed to it
also it ahould always scan for the best opportunities to invest in the market throughout all the different market classes"

Reads, no new paid source:
  bucket: data/etf-universe/funds.json + data/warm/etf-universe/holdings/ (ETF lines, daily), FMP profile file (his plan), theme-heat's fund lists,
          bofa-heat (ICE BofA yields and returns), opportunity-finder, sec-datasets/raw/nport + ncen (every registered fund's full holdings)
  web:    FMP (bond CUSIPs of the rated funds, dividend-adjusted closes), BlackRock's product data (iShares' own credit rating split),
          sec.gov (ticker tables, prospectus cost data), the site's data proxy (closed-end funds' daily net asset value)
Bond CUSIPs, the look-through table and prices stay in the private bank ways-in-bank/v1/. Writes data/ways-in.json (things, funds, scan),
data/ways-in/t/<id>.json, data/ways-in/one.json (single-company funds, themes per stock), data/ways-in/_state.json.
Events: {} | {"dry": true} | {"force": "xray,costs,prices,ratings"}"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import re
import time
import urllib.parse
import urllib.request
import zipfile
import zlib

import jh_pass  # noqa: F401  (the site's own addresses answer only with the pass)
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)
import wi_build as B
import wi_right as R
import wi_scan as S
import wi_things as W
import wi_xray as X

ENGINE = "justhodl-ways-in"
VERSION = "1.1.0"
LEV = {t["keys"][0][3:]: (t["lev"], t.get("pnre") or "(?!)") for t in W.THINGS if t["keys"][0].startswith("th:") and t.get("lev")}      # theme -> how its funds are called
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, ONE, STATE = "data/ways-in.json", "data/ways-in/one.json", "data/ways-in/_state.json"
THING = "data/ways-in/t/%s.json"
BANK = "ways-in-bank/v1/%s"
API = "https://financialmodelingprep.com/stable/"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BLK = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE&appSubType=ISHARES&targetSite=us-ishares"
       "&locale=en_US&userType=individual&component=exposureBreakdowns&portfolioId=%s")
SCREENER = ("https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/"
            "ishares-product-screener-backend-config&siteEntryPassthrough=true")
SEC_CLASS = "https://www.sec.gov/files/investment/data/other/investment-company-series-class-information/investment-company-series-class-%d.csv"
SEC_RR = "https://www.sec.gov/files/dera/data/mutual-fund-prospectus-risk/return-summary-data-sets/%s_rr1.zip"
UA = "Mozilla/5.0 (compatible; JustHodl-WaysIn/1.0)"
RATED = {"CCC": ("XCCC",), "B": ("XB",), "BB": ("XBB", "HYBB"), "BBB": ("LQDB", "BBB"), "A": ("QLTA",)}      # funds whose rules allow one rating only
TIER_ORDER = ("BB", "B", "CCC", "BBB", "A")     # a bond in two of them has just been moved: the higher tier stands
SHARDS = 24
SOURCE = [{"name": "Fund issuers' own holdings files, ETF Global and FMP (through the ETF desk)", "url": "https://justhodl.ai/etf-holdings.html"},
          {"name": "SEC Form N-PORT data sets: every registered fund's full list of holdings and monthly returns", "url": "https://www.sec.gov/data-research/sec-markets-data/form-n-port-data-sets"},
          {"name": "SEC Form N-CEN and prospectus data sets: yearly costs", "url": "https://www.sec.gov/data-research/sec-markets-data/mutual-fund-prospectus-riskreturn-summary-data-sets"},
          {"name": "iShares: each bond fund's credit rating split", "url": "https://www.ishares.com/us/products/etf-investments"},
          {"name": "Financial Modeling Prep: prices with dividends added back, bond lists (his plan, personal use)", "url": "https://site.financialmodelingprep.com/"},
          {"name": "Yahoo Finance: closed-end funds' daily net asset value", "url": "https://finance.yahoo.com/"},
          {"name": "ICE BofA indexes through FRED", "url": "https://fred.stlouisfed.org/categories/32413"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def sec_agent():
    from edgar import USER_AGENT
    return USER_AGENT


class IO:
    """the bucket and the web. dry = documents go to a folder and nothing is written to the bucket"""

    def __init__(self, dry=None):
        import boto3
        from botocore.config import Config
        self.c = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64))
        self.dry, self.bytes, self.puts = dry, 0, 0
        self.key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))

    def raw(self, key):
        try:
            b = self.c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return None
        return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b

    def get(self, key):
        if self.dry:
            p = os.path.join(self.dry, key)
            if os.path.exists(p) and not key.startswith("ways-in-bank/"):
                b = open(p, "rb").read()
                return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        b = self.raw(key)
        try:
            return json.loads(b) if b else None
        except ValueError:
            return None

    def put(self, key, obj, max_age=3600):
        body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
        self.bytes += len(body)
        self.puts += 1
        if self.dry and not key.startswith("ways-in-bank/"):       # a dry run still fills the engine's own private bank; no page reads it
            p = os.path.join(self.dry, key)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            open(p, "wb").write(body)
            return len(body)
        self.c.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=%d" % max_age)
        return len(body)

    def newest(self, prefix, suffix):
        ks = [o["Key"] for q in self.c.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix) for o in q.get("Contents", []) if o["Key"].endswith(suffix)]
        return sorted(ks)

    def zip_of(self, key):
        n = self.c.head_object(Bucket=BUCKET, Key=key)["ContentLength"]
        f = X.RangeFile(n, lambda a, b: self.c.get_object(Bucket=BUCKET, Key=key, Range="bytes=%d-%d" % (a, b))["Body"].read())
        return zipfile.ZipFile(io.BufferedReader(f, 1 << 20))

    def web(self, url, timeout=60, tries=2, agent=None):
        for k in range(tries):
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": agent or UA}), timeout=timeout) as r:
                    return r.read()
            except Exception as e:  # noqa: BLE001
                err = e
                time.sleep(1.5 * (k + 1))
        raise RuntimeError("%s: %s" % (urllib.parse.urlparse(url).netloc, re.sub(r"apikey=[^&\s]+", "", str(err))[:120]))

    def fmp(self, path, **q):
        q["apikey"] = self.key
        d = json.loads(self.web(API + path + "?" + urllib.parse.urlencode(q), 45, 3))
        return d if isinstance(d, list) else []

    def closes(self, sym, a=None, z=None):
        q = {"symbol": sym, "from": a or "2021-12-01"}
        if z:
            q["to"] = z
        return sorted((r["date"], float(r["adjClose"])) for r in self.fmp("historical-price-eod/dividend-adjusted", **q) if r.get("adjClose") and r["adjClose"] > 0)


def each(fn, items, workers=12):
    """run fn over items side by side; a failed one gives None"""
    def safe(x):
        try:
            return fn(x)
        except Exception:  # noqa: BLE001
            return None
    with ThreadPoolExecutor(workers) as ex:
        return list(ex.map(safe, items))


def f_(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------------------------------------------ inputs
COUNTRY = [(t["keys"][0][5:], t["word"]) for t in W.THINGS if t.get("word")]
US_EX = ("NYSE", "NASDAQ", "AMEX", "CBOE")


def profiles(o, log):
    """every listed symbol FMP knows: {sym: row}, {cusip: (ticker, sector, industry)}, {name key: (ticker, sector, industry, country)}"""
    prof, by_cusip, by_name, rank = {}, {}, {}, {}
    for i in range(4):
        b = o.raw("data/warm/fmp-bank/profile-bulk/part-%d/latest.csv.gz" % i)
        if not b:
            raise RuntimeError("no FMP profile file")
        for r in csv.DictReader(io.StringIO(b.decode("utf-8", "replace"))):
            s, ex = r["symbol"], r["exchange"]
            us = ex in US_EX or ex == "OTC"
            fund = r["isEtf"] == "true" or r["isFund"] == "true"
            cap = f_(r["marketCap"]) or 0.0
            if us or fund and "." not in s:
                prof[s] = {"n": r["companyName"], "ex": ex, "px": f_(r["price"]), "cap": cap, "av": f_(r["averageVolume"]), "beta": f_(r["beta"]), "div": f_(r["lastDividend"]),
                           "sec": r["sector"], "ind": r["industry"], "cc": r["country"], "etf": r["isEtf"] == "true", "fund": r["isFund"] == "true", "live": r["isActivelyTrading"] == "true",
                           "cik": (r["cik"] or "").lstrip("0"), "adr": r["isAdr"] == "true"}
            if fund or not r["industry"] or r["industry"] == "Shell Companies":
                continue
            t = s if ex in US_EX else ""
            if r["cusip"] and us:
                if r["cusip"] not in by_cusip or t:
                    by_cusip[r["cusip"]] = (t, r["sector"], r["industry"], r["country"])
            k = X.namekey(r["companyName"])
            w = (2 if t else 1 if us else 0, cap)
            if k and (k not in rank or w > rank[k]):
                rank[k], by_name[k] = w, (t, r["sector"], r["industry"], r["country"])
    log("profiles: %d US symbols, %d names" % (len(prof), len(by_name)))
    return prof, by_cusip, by_name


def holdings(o, tickers, log):
    def one(t):
        d = o.get("data/warm/etf-universe/holdings/%s.json.gz" % t)
        c = (d or {}).get("columns") or []
        if not {"ticker", "name", "weight_pct"} <= set(c):
            return None
        a, b, w, k = c.index("ticker"), c.index("name"), c.index("weight_pct"), c.index("class") if "class" in c else None
        return d.get("as_of"), [(r[a], r[b], r[w], r[k] if k is not None else None) for r in d["rows"] if r[w]]
    got = {t: v for t, v in zip(tickers, each(one, tickers, 48)) if v}
    log("holdings lists: %d" % len(got))
    return got


TIER = re.compile(r"^(AAA|AA|A|BBB|BB|B|CCC|CC|C|D)\b.*", re.I)


def issuer_ratings(o, log):
    """iShares' own percent by credit rating for each of its bond funds: {ticker: {"asof", "r": {tier: pct}}}"""
    scr = json.loads(o.web(SCREENER, 60))
    todo = [(k, v.get("localExchangeTicker")) for k, v in scr.items() if v.get("aladdinAssetClass") == "Fixed Income" and v.get("localExchangeTicker")]

    def one(x):
        d = json.loads(o.web(BLK % x[0], 40))
        p = d["componentsByNameMap"]["exposureBreakdowns"]["containersByNameMap"]["rating"]["dataPointsByNameMap"]
        r = {}
        for name, v in zip(p["type"]["value"], p["fund"]["value"]):
            m = TIER.match(name or "")
            if m and v:
                t = m.group(1).upper()
                r["CCC" if t in ("CC", "C", "D") else t] = round(r.get("CCC" if t in ("CC", "C", "D") else t, 0) + v, 2)
        d8 = str(p["asOf"]["value"])
        return x[1], {"asof": "%s-%s-%s" % (d8[:4], d8[4:6], d8[6:8]), "r": r}
    out = dict(v for v in each(one, todo, 6) if v and v[1]["r"])
    log("iShares rating splits: %d of %d bond funds" % (len(out), len(todo)))
    return out


def rating_map(o, log):
    """{cusip: tier} from the funds that may hold one rating only, and the CCC fund's own lines"""
    funds = [t for ts in RATED.values() for t in ts]
    got = dict(zip(funds, each(lambda t: o.fmp("etf/holdings", symbol=t), funds, 5)))
    out = {}
    for tier in reversed(TIER_ORDER):
        for t in RATED[tier]:
            for r in got.get(t) or []:
                c = (r.get("securityCusip") or (r.get("isin") or "")[2:11]).upper()
                if len(c) == 9 and (r.get("weightPercentage") or 0) > 0 and not re.search(r"CASH|TREASURY|GOVERNMENT PORT|MONEY|LIQUIDITY", (r.get("name") or "").upper()):
                    out[c] = tier
    log("rated bonds: %s" % {t: sum(1 for v in out.values() if v == t) for t in TIER_ORDER})
    return out, got.get("XCCC") or []


def rated_now(o, funds, rating, old, today, log, everything=False):
    """today's share by rating of each company-bond ETF, bond by bond; a fifth of them a day. {ticker: {"asof","r"}}"""
    due = [t for t in funds if everything or t not in old or zlib.crc32(t.encode()) % 5 == today.toordinal() % 5]

    def one(t):
        r, tot = {}, 0.0
        for h in o.fmp("etf/holdings", symbol=t):
            w, c = h.get("weightPercentage") or 0, (h.get("securityCusip") or "").upper()
            if w > 0:
                tot += w
                k = rating.get(c)
                if k:
                    r[k] = r.get(k, 0) + w
        return t, ({"asof": today.isoformat(), "r": {k: round(v, 2) for k, v in r.items()}} if tot > 40 else None)
    out = dict(old)
    n = 0
    for v in each(one, due, 8):
        if v and v[1]:
            out[v[0]] = v[1]
            n += 1
    log("bond ETFs matched by CUSIP today: %d of %d due" % (n, len(due)))
    return out


def shard(t):
    return zlib.crc32(t.encode()) % SHARDS


def judges(o, log):
    """the private bank's month returns of every fund, only to tell which of FMP's adjusted closes count a payout twice"""
    t = (o.get("sharadar-bank/m/sfp.json.gz") or {}).get("t") or {}
    log("funds to hold prices against: %d" % len(t))
    return t


def closes_right(o, s, a, truth, mended):
    """dividend-adjusted closes from day a on; worked out again where payouts were counted twice"""
    spans = [(a, None)] if a >= "2008" else [(a, "1999-12-31"), ("2000-01-01", "2013-12-31"), ("2014-01-01", None)]       # FMP answers at most 5,000 days a call
    rows = [x for u, z in spans for x in o.closes(s, u, z)]
    if s not in truth or len(rows) < 60:
        return rows

    def light():
        d = {x["date"][:10]: float(x["price"]) for u, z in spans for x in o.fmp("historical-price-eod/light", symbol=s, **{"from": u, **({"to": z} if z else {})}) if x.get("price")}
        return sorted(d.items())
    rows, way = R.right(rows, R.judge(truth[s]), light, lambda: o.fmp("dividends", symbol=s, limit=1000), lambda: o.fmp("splits", symbol=s, limit=1000))
    if way:
        mended[s] = way
    return rows


def prices(o, want, today, log, left, truth, mended, force=False):
    """weekly closes with dividends added back, five years, from the private bank; a sixth of the funds re-read a day, new ones at once"""
    bank = {}
    for d in each(lambda i: o.get(BANK % ("px/%02d.json.gz" % i)), range(SHARDS), 24):
        bank.update(d or {})
    due = [t for t in want if t not in bank]
    first = len(due)
    due += [t for t in want if t in bank and (force or zlib.crc32(t.encode()) % 6 == today.toordinal() % 6) and bank[t].get("at") != today.isoformat()]
    old = [t for t in want if t in bank and bank[t].get("v") != 2 and t in truth and t not in set(due)]       # read before payouts were checked: once more
    due += old
    t0, done = time.time(), 0
    for i in range(0, len(due), 240):
        if time.time() - t0 > left:
            break
        part = due[i:i + 240]
        for t, r in zip(part, each(lambda t: closes_right(o, t, "2021-12-01", truth, mended), part, 24)):
            if r and len(r) > 3:
                bank[t] = {"at": today.isoformat(), "v": 2, "w": [[d, round(c, 4)] for d, c in B.weekly(r)]}
                done += 1
            elif t not in bank and r is not None:
                bank[t] = {"at": today.isoformat(), "w": []}
    log("prices: %d funds in the bank, %d new, %d read today" % (len(bank), first, done))
    return {t: v for t, v in bank.items() if t in want}, done


def save_prices(o, bank):
    parts = {i: {} for i in range(SHARDS)}
    for t, v in bank.items():
        parts[shard(t)][t] = v
    each(lambda i: o.put(BANK % ("px/%02d.json.gz" % i), parts[i], 60), range(SHARDS), 12)


def navs(o, tickers, log):
    """closed-end funds' daily net asset value (symbol X<ticker>X) over two years: {ticker: [(day, nav)]}"""
    def one(t):
        d = json.loads(o.web(PROXY + "/yf-ohlc?symbol=%s&range=2y&interval=1d" % urllib.parse.quote("X%sX" % t), 40))
        return t, [(datetime.fromtimestamp(b["time"], timezone.utc).strftime("%Y-%m-%d"), b["close"]) for b in d.get("bars") or [] if b.get("close")]
    out = {v[0]: v[1] for v in each(one, tickers, 8) if v and len(v[1]) > 5}
    log("net asset values: %d of %d closed-end funds" % (len(out), len(tickers)))
    return out


def discounts(o, tickers, nav, log):
    """{ticker: (discount now, one-year average, day)}; price and value of the same day"""
    def one(t):
        r = o.fmp("historical-price-eod/light", symbol=t, **{"from": nav[t][0][0]})
        p = {x["date"]: x["price"] for x in r}
        d = [(day, (p[day] / v - 1) * 100) for day, v in nav[t] if day in p and v > 0]
        if not d or abs(d[-1][1]) > 60:
            return None
        y = [x for _, x in d[-252:]]
        return t, (round(d[-1][1], 1), round(sum(y) / len(y), 1), d[-1][0])
    out = dict(v for v in each(one, [t for t in tickers if t in nav], 10) if v)
    log("discounts: %d" % len(out))
    return out


# ------------------------------------------------------------------------------------------------ slow parts, kept in the bank
def quarter_sets(today, n):
    """names of the last n finished quarterly SEC sets"""
    y, q, out = today.year, (today.month - 1) // 3, []
    while len(out) < n:
        if q == 0:
            y, q = y - 1, 4
        out.append("%dq%d" % (y, q))
        q -= 1
    return out


def costs(o, today, old, log, force):
    if old and not force and (today - datetime.fromisoformat(old["at"]).date()).days < 30:
        return old
    cls, year = {}, today.year
    for q in reversed(quarter_sets(today, 5)):
        try:
            z = zipfile.ZipFile(io.BytesIO(o.web(SEC_RR % q, 120, 2, sec_agent())))
            for k, v in X.class_costs(z).items():
                if k not in cls or v[1] >= cls[k][1]:
                    cls[k] = v
        except Exception as e:  # noqa: BLE001
            log("cost set %s not read (%s)" % (q, str(e)[:80]))
    cef = {}
    for k in o.newest("sec-datasets/raw/ncen/", ".zip")[-6:]:
        try:
            cef.update(X.cef_costs(o.zip_of(k)))
        except Exception as e:  # noqa: BLE001
            log("%s not read (%s)" % (k.rsplit("/", 1)[-1], str(e)[:80]))
    series = {}
    for y in (year, year - 1):
        try:
            series = X.class_table(o.web(SEC_CLASS % y, 90, 2, sec_agent()).decode("utf-8", "replace"))
            break
        except Exception as e:  # noqa: BLE001
            log("class list %d not read (%s)" % (y, str(e)[:80]))
    if len(cls) < 5000 or len(series) < 5000:
        log("cost tables too short (%d classes, %d series): the old ones stay" % (len(cls), len(series)))
        if old:
            return old
    log("costs: %d fund classes, %d closed-end funds, %d series" % (len(cls), len(cef), len(series)))
    return {"at": today.isoformat(), "cls": cls, "cef": cef, "series": {k: v for k, v in series.items()}}


def look_through(o, today, old, rating, by_cusip, by_name, themes, cost, log, force):
    """the N-PORT x-ray: rebuilt when a new quarter is banked, and every two weeks because ratings move"""
    ks = o.newest("sec-datasets/raw/nport/", "_nport.zip")
    if not ks:
        return old
    if old and not force and old["set"] == ks[-1] and old.get("v") == VERSION and (today - datetime.fromisoformat(old["at"]).date()).days < 14:
        return old
    path = "/tmp/wi-nport.zip"
    o.c.download_file(BUCKET, ks[-1], path)
    with zipfile.ZipFile(path) as z:
        funds, private = X.xray(z, rating, by_cusip, by_name, themes, log)
    os.remove(path)
    log("look-through: %d funds, %d private companies (%s)" % (len(funds), len(private), ks[-1].rsplit("/", 1)[-1]))
    return {"at": today.isoformat(), "v": VERSION, "set": ks[-1], "funds": funds, "private": private}


def fund_returns(o, look, cost, old, log):
    """every fund's monthly total return since 2019 from all banked quarters; only new archives are read"""
    ks = o.newest("sec-datasets/raw/nport/", "_nport.zip")
    done = set((old or {}).get("sets") or [])
    r = (old or {}).get("r") or {}
    class_of = {}
    for sid, cl in cost["series"].items():
        c = X.retail_class([tuple(x) for x in cl], cost["cls"])
        if c:
            class_of[sid] = c[0]

    def one(k):
        z = o.zip_of(k)
        return k, X.monthly_by_fund(z, X.filings(z), class_of)
    todo = [k for k in ks if k not in done]
    for v in each(one, todo, 4):
        if v:
            for fid, m in v[1].items():
                r.setdefault(fid, {}).update(m)
            done.add(v[0])
    if todo:
        log("fund returns: %d archives read, %d funds" % (len(todo), len(r)))
    return {"sets": sorted(done), "r": r}, bool(todo)


def long_series(o, today, old, px, truth, mended, log):
    """monthly levels for each market back to the 1990s: ICE BofA total return, index or old fund, then today's fund"""
    ice = {}
    for r in (o.get("data/bofa-heat.json") or {}).get("rows") or []:
        tr = (r.get("hist") or {}).get("tr")
        if tr:
            ice[r["n"]] = {k: v for k, v in tr if v}
    pink = {}
    for r in (o.get("data/warm/natstats/ns-pink-sheet/series.json.gz") or {}).get("series") or []:
        n = r.get("name") or r.get("n") or ""
        if n.endswith(", monthly price"):
            pink[n[:-15]] = {str(p[0])[:7]: float(p[1]) for p in r.get("obs") or r.get("o") or [] if p[1] and str(p[0]) >= "1985"}
    log("World Bank prices: %d" % len(pink))
    ice.update({"pink:" + k: v for k, v in pink.items()})
    need = sorted({s for t in W.THINGS for s in t["long"] if not s.startswith(("ice:", "pink:"))} | {t["bm"] for t in W.THINGS if t["bm"]})
    bank = (old or {}).get("m") or {}
    fresh = old and old.get("v") == 4 and (today - datetime.fromisoformat(old["at"]).date()).days < 1

    def one(s):
        if s in truth:                                                  # an ETF: the whole line at once, held against the bank
            rows = closes_right(o, s, "1986-01-01", truth, mended)
            if rows:
                return s, {k: float("%.6g" % v) for k, v in B.to_monthly(rows).items()}
        rows = o.closes(s, "2007-01-01")
        head = bank.get(s) or {}
        if not head or min(head) > "2007-02":
            head = B.to_monthly(o.closes(s, "1986-01-01", "2007-02-14")) if (not head and rows and rows[0][0] < "2007-03-01") else head
        m = B.to_monthly(rows)
        if head and m:
            j = [k for k in sorted(head) if k in m]
            if j and head[j[-1]]:
                f = m[j[-1]] / head[j[-1]]
                m = {**{k: v * f for k, v in head.items() if k < j[-1]}, **m}
        return s, {k: float("%.6g" % v) for k, v in m.items()}
    if not fresh:
        got = dict(v for v in each(one, need, 16) if v and v[1])
        bank = {**bank, **got}
        log("long histories: %d of %d read" % (len(got), len(need)))
    return {"at": today.isoformat(), "v": 4, "m": bank}, ice


# ------------------------------------------------------------------------------------------------ the run
def build_funds(o, prof, uni, lines, look, cost, ratings, match, themes, own, who, log):
    """one table of every fund with its exposures"""
    cols = uni["columns"]
    ix = {c: i for i, c in enumerate(cols)}
    sid_of = {t[2]: s for s, cl in cost["series"].items() for t in cl}
    etfs = {r[0] for r in uni["rows"]}
    ref = {t["keys"][0][3:] for t in W.THINGS if t["keys"][0].startswith("ov:")}
    refs = {}
    for t in ref:
        if t in lines:
            d = {}
            for tk, n, w, cl in lines[t][1]:
                k = B.line_key(tk, n)
                d[k] = d.get(k, 0) + w
            refs[t] = d
    funds, direct = [], {}
    for r in uni["rows"]:
        t = r[0]
        p = prof.get(t) or {}
        ls = lines.get(t)
        coin = r[ix["cls"]] in ("Currency", "Commodities")          # a coin's ticker in the list is not a company
        x, inner = B.from_lines(ls[1], who, themes, etfs) if ls and not coin else ({}, [])
        if ls and not coin:
            called = [k for k, (rx, no) in LEV.items() if x.get("th:" + k, 0) >= 12 and re.search(rx, r[ix["name"]] or "", re.I) and not re.search(no, r[ix["name"]] or "", re.I)]
            for tid in set(own.get(t, ())) | set(called):          # a fund built for the theme, on its list or by its name: every company in it counts
                x["th:" + tid] = sum(w for tk, n, w, cl in ls[1] if w and 0 < w < 101 and cl in ("US stocks", "Foreign stocks"))
        direct[t] = (x, inner)
        lk = look["funds"].get(sid_of.get(t) or "") if look else None
        xs, y = {}, dict(x)
        if ls:
            for k in ("sec", "ind", "th", "ctry", "ov"):
                xs[k] = ["lines", ls[0]]
        if lk:
            for k, v in lk["x"].items():
                pre = k.split(":")[0]
                if pre in ("np", "r"):
                    y[k] = v
                elif pre in ("sec", "ind", "th", "ctry") and not ls:
                    y[k] = v
            if sum(v for k, v in lk["x"].items() if k.startswith("ctry:")) >= sum(v for k, v in y.items() if k.startswith("ctry:")) - 10:    # the SEC filing names each holding's country; the daily list has to look it up
                for k in [k for k in y if k.startswith("ctry:")]:
                    y.pop(k)
                y.update({k: v for k, v in lk["x"].items() if k.startswith("ctry:")})
                xs["ctry"] = ["nport", lk["asof"]]
            for k in ("np", "r") + (() if ls else ("sec", "ind", "th")):
                xs[k] = ["nport", lk["asof"]]
        rt = ratings.get(t)
        if rt:
            y = {k: v for k, v in y.items() if not k.startswith("r:")}
            y.update({"r:" + k: v for k, v in rt["r"].items()})
            xs["r"] = ["issuer", rt["asof"]]
        elif t in match:
            y = {k: v for k, v in y.items() if not k.startswith("r:")}
            y.update({"r:" + k: v for k, v in match[t]["r"].items()})
            xs["r"] = ["match", match[t]["asof"]]
        name, cls = r[ix["name"]] or p.get("n") or t, r[ix["cls"]]
        if cls == "Equity" and ls:                                 # a single-country fund whose lines could not be placed: the rest is that country
            placed = sum(v for k, v in y.items() if k.startswith("ctry:"))
            total = sum(w for tk, n, w, cl in ls[1] if w and 0 < w < 101 and cl in ("US stocks", "Foreign stocks"))
            cc = next((c for c, w in COUNTRY if w in name), None)
            if cc and total - placed > 20 and r[ix["cat"]] in ("Broad Equity", "Size and Style"):
                y["ctry:" + cc] = round(y.get("ctry:" + cc, 0) + total - placed, 2)
                xs["ctry"] = ["lines", ls[0]]
        md = B.mandates(name, cls)
        y.update(md)
        if md:
            xs["m"] = ["name", None]
        mult = B.gear(name, bool(r[ix["lev"]]))
        px_ = p.get("px") or r[ix["nav"]]
        yld = round(100.0 * p["div"] / p["px"], 1) if p.get("div") and p.get("px") else None
        fee = r[ix["fee"]]
        f = {"t": t, "n": name, "k": "ETF", "iss": r[ix["issuer"]], "cls": cls, "cat": r[ix["cat"]], "focus": r[ix["focus"]], "mult": mult, "active": bool(r[ix["active"]]),
             "opt": bool((r[ix["focus"]] in B.OPT_FOCUS) or B.OPT_NAME.search(name)), "etn": bool(B.ETN.search(name)), "k1": bool(B.K1.search(name)) and not B.NO_K1.search(name),
             "aum": r[ix["aum"]], "fee": fee if fee is None or fee < 15 else None, "dv": round(p["av"] * px_) if p.get("av") and px_ else None, "px": px_, "yld": yld, "yld_odd": bool(yld and (yld > 20 or cls == "Commodities" and yld > 6)), "term": bool(B.TERM.search(name)),
             "x": y, "xs": xs, "borrow": None, "disc": None, "disc_avg": None}
        if lk and lk.get("gross") and lk.get("net") and lk["net"] > 0 and lk.get("debt"):
            b = 100.0 * lk["debt"] / lk["gross"]
            f["borrow"] = round(b) if b >= 5 else None
        if t in refs or (ls and cls in ("Equity", "Fixed Income", "Multi Asset") and mult == 1):
            d = {}
            for tk, n, w, cl in ls[1] if ls else []:
                k = B.line_key(tk, n)
                d[k] = d.get(k, 0) + w
            for rf, rd in refs.items():
                v = 100.0 if rf == t else min(100.0, round(B.overlap(d, rd) * 100.0 / max(50.0, min(100.0, sum(w for w in rd.values() if w > 0))), 2))
                if v >= 20:
                    y["ov:" + rf] = v
        funds.append(f)
    for f in funds:                                                # a fund of funds: what its funds hold counts, one level down
        for t, w in direct[f["t"]][1]:
            if w <= 105:
                for k, v in direct.get(t, ({}, []))[0].items():
                    f["x"][k] = f["x"].get(k, 0) + v * w / 100.0
    log("ETFs: %d, with a holdings list %d" % (len(funds), len(lines)))
    return funds, sid_of


def other_funds(o, prof, look, cost, log):
    """closed-end funds on an exchange, interval funds, and mutual funds with a class a small buyer can take"""
    ex = json.loads(o.web("https://www.sec.gov/files/company_tickers_exchange.json", 60, 2, sec_agent()))["data"]
    by_cik = {}
    for cik, name, t, x in ex:
        if x in ("NYSE", "Nasdaq", "CBOE", "NYSE American") and re.match(r"^[A-Z]{1,5}$", t or "") and t not in by_cik.get(str(cik), []):
            by_cik.setdefault(str(cik), []).append(t)
    own_cik = {}
    for t, p in prof.items():
        if p["fund"] and p["ex"] in ("NYSE", "AMEX") and p["live"] and p["cik"] and re.match(r"^[A-Z]{2,4}$", t):
            own_cik.setdefault(p["cik"], []).append(t)
    out = []
    etf_sids = set()
    for sid, f in look["funds"].items():
        base = {"iss": f["reg"], "cls": None, "cat": None, "focus": None, "mult": 1.0, "opt": bool(B.OPT_NAME.search(f["n"]) or re.search(r"Buy-?Write|Option", f["n"], re.I)), "etn": False, "k1": False, "active": True, "yld_odd": False,
                "aum": f["net"], "x": f["x"], "xs": {k: ["nport", f["asof"]] for k in ("np", "r", "sec", "ind", "th", "ctry")}, "disc": None, "disc_avg": None, "borrow": None, "sid": sid}
        if f.get("debt") and f.get("gross"):
            b = 100.0 * f["debt"] / f["gross"]
            base["borrow"] = round(b) if b >= 5 else None
        if sid.startswith("K"):
            ts = [t for t in by_cik.get(f["cik"], []) or own_cik.get(f["cik"], []) if (prof.get(t) or {}).get("live") and not (prof.get(t) or {}).get("etf")]
            c = cost["cef"].get(f["cik"]) or {}
            name = nice(f["n"])
            if ts:
                t = min(ts, key=lambda s: (len(s), s))
                p = prof[t]
                yld = round(100.0 * p["div"] / p["px"], 1) if p.get("div") and p.get("px") else None
                out.append(dict(base, t=t, n=name, k="CEF", fee=c.get("cost"), dv=round(p["av"] * p["px"]) if p.get("av") and p.get("px") else None, px=p.get("px"), yld=yld, yld_odd=bool(yld and yld > 25)))
            elif (f["net"] or 0) > 1e8 and re.search(r"Fund|Trust", f["n"], re.I):
                out.append(dict(base, t="", n=name, k="INT", fee=c.get("cost"), dv=None, px=None, yld=None))
        elif sid in cost["series"] and sid not in etf_sids and (f["net"] or 0) > 2e7:
            c = X.retail_class([tuple(x) for x in cost["series"][sid]], cost["cls"])
            if re.search(r"\bS?MACS\b|Managed Account|Completion|Core Trust|Core Fund|Separately", f["n"]):      # sold only inside managed accounts
                continue
            if not c or len(c[2]) != 5 or not c[2].endswith("X"):
                continue
            fee = cost["cls"].get(c[0])
            p = prof.get(c[2]) or {}
            yld = round(100.0 * p["div"] / p["px"], 1) if p.get("div") and p.get("px") else None
            out.append(dict(base, t=c[2], n=f["n"], k="MF", fee=fee[0] if fee else None, dv=None, px=p.get("px"), yld=yld if yld and yld < 25 else None, cl=c[1]))
    log("other funds: %s" % {k: sum(1 for f in out if f["k"] == k) for k in ("CEF", "MF", "INT")})
    return out


def nice(n):
    """a filer's name in capitals, written as a name"""
    if n.upper() != n:
        return n
    keep = {"II", "III", "IV", "VI", "MFS", "KKR", "BNY", "PGIM", "DWS", "RMR", "US", "LLC", "JPM", "TCW", "EM"}
    small = {"And", "Of", "The", "For", "In"}
    w = [x if x.strip(".,") in keep else x.capitalize() for x in n.split()]
    return " ".join(x.lower() if x in small and i else x for i, x in enumerate(w))


def mret_corr(r, bm):
    ks = sorted(set(r) & set(bm))[-36:]
    if len(ks) < 18:
        return None
    a, b = [r[k] for k in ks], [bm[k] for k in ks]
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    sa, sb = sum((x - ma) ** 2 for x in a), sum((x - mb) ** 2 for x in b)
    return round(sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (sa * sb) ** 0.5, 3) if sa > 0 and sb > 0 else None


def mret_stats(r):
    """1, 3 and 5 year returns and the deepest fall from the SEC's monthly returns"""
    ks = sorted(r)
    if len(ks) < 13:
        return {}
    lvl, pts = 100.0, []
    for k in ks:
        lvl *= 1 + r[k] / 100.0
        pts.append((k + "-28", lvl))
    o = {}
    for key, n, y in (("r1", 12, 1), ("r3", 36, 3), ("r5", 60, 5)):
        if len(pts) > n:
            o[key] = round(((pts[-1][1] / pts[-1 - n][1]) ** (1.0 / y) - 1) * 100, 1)
    o["dd"], o["dd0"], o["dd1"] = B.worst(pts)
    o["ret_to"] = ks[-1]
    return o


# preferred shares, warrants and baby bonds that trade under a symbol of their own and carry the whole company's market value
NOT_SHARE = re.compile(r"\b(Pfd|Preferred|Depository Shs|Depositary Shs Repr|Warrants?|Debentures?|Notes? due|Senior Notes?|Subordinated)\b|\d%", re.I)


def stocks_for(thing, prof, themes, spx):
    """the companies themselves, biggest first, for a thing made of shares"""
    pre = {k.split(":")[0] for k in thing["keys"]}
    if not pre & {"sec", "ind", "th", "ctry"}:
        return []
    want = set(thing["keys"])
    names = set().union(*[themes.get(k[3:], set()) for k in want if k.startswith("th:")]) if any(k.startswith("th:") for k in want) else set()
    out = []
    for t, p in prof.items():
        if p["ex"] not in US_EX or p["etf"] or p["fund"] or not p["live"] or p["cap"] < 5e7 or p["ind"] == "Shell Companies" or not p["px"] or "-P" in t or NOT_SHARE.search(p["n"]):
            continue
        if ("sec:" + p["sec"].replace(" ", "_")) in want or ("ind:" + p["ind"].replace(" ", "_")) in want or ("ctry:" + p["cc"]) in want or t in names:
            out.append([t, p["n"], round(p["cap"]), p["px"], round(100 * p["div"] / p["px"], 1) if p["div"] else None, p["beta"], 1 if t in spx else 0])
    seen, res = set(), []
    for r in sorted(out, key=lambda r: -r[2]):
        k = X.namekey(r[1])
        if k in seen:
            continue
        seen.add(k)
        res.append(r)
    return res[:25]


def bonds_of(rows):
    """the CCC fund's biggest bonds: issuer, coupon, maturity, price in cents on the dollar, percent of the fund"""
    out = []
    for r in sorted(rows, key=lambda r: -(r.get("weightPercentage") or 0)):
        n = r.get("name") or ""
        m = re.search(r"^(.*?)\s+(\d+(?:\.\d+)?)%\s+(\d{2})/\d{2}/(\d{2,4})", n)
        q, v = r.get("sharesNumber"), r.get("marketValue")
        if not m or not q or not v:
            continue
        px = 100.0 * v / q
        if 1 < px < 160:
            iss = re.sub(r"\s+(144A|REGS|GLBL|SR|SEC|GTD|GRO|GRP)\b", "", m.group(1)).strip().title()
            out.append([iss, float(m.group(2)), "20" + m.group(4)[-2:], round(px, 1), round(r["weightPercentage"], 2)])
    return out[:20]


def run(event=None, context=None, log=print, dry=None):
    event = event or {}
    t0 = time.time()
    force = set(str(event.get("force") or "").split(",")) - {""}
    o = IO(dry or ("/tmp/wi-dry" if event.get("dry") else None))
    if not o.key:
        raise RuntimeError("missing FMP key")
    now = datetime.now(timezone.utc)
    today = now.date()
    if B.check_scan_ids():
        raise RuntimeError("scan list names a thing that is not there")
    uni = o.get("data/etf-universe/funds.json")
    if not uni or len(uni["rows"]) < 3000:
        raise RuntimeError("fund table missing or short")
    prof, by_cusip, by_name = profiles(o, log)
    lines = holdings(o, [r[0] for r in uni["rows"]], log)
    heat = o.get("data/theme-heat/etfs.json") or {}
    seeds = {}
    for e in heat.get("etfs") or []:
        if e.get("kind") == "theme":
            seeds.setdefault(e["theme"], []).append(e["t"])
    for t in W.THINGS:
        if t.get("seeds"):
            seeds[t["keys"][0][3:]] = t["seeds"]
    themes = B.theme_sets(seeds, lambda t: (lines.get(t) or (None, []))[1])
    log("themes: %d with %d names" % (len(themes), sum(len(v) for v in themes.values())))
    own = {}
    for tid, ts in seeds.items():
        for t in ts:
            own.setdefault(t, []).append(tid)
    for th in W.THINGS:
        if th["keys"][0].startswith("th:"):
            th["own"] = seeds.get(th["keys"][0][3:]) or []
    bank = {k: o.get(BANK % (k + ".json.gz")) for k in ("rating", "costs", "look", "mret", "long")}
    rating, xccc = rating_map(o, log)
    old_r = bank["rating"] or {}
    if len(rating) < 1500 and old_r.get("map"):
        rating, xccc = old_r["map"], old_r.get("xccc") or []
        log("rated funds not read today: the last list stays")
    fixed = [r[0] for r in uni["rows"] if r[uni["columns"].index("cls")] == "Fixed Income" and (r[uni["columns"].index("cat")] in ("Corporate", "Strategy", "Broad Debt", None) or r[uni["columns"].index("focus")] == "High Yield")
             and r[uni["columns"].index("cat")] != "Municipals"]
    issuer = old_r.get("issuer") or {}
    if not issuer or "ratings" in force or (today - datetime.fromisoformat(old_r["issuer_at"]).date()).days >= 3:
        try:
            got = issuer_ratings(o, log)
            if len(got) > 60:
                issuer, old_r["issuer_at"] = got, today.isoformat()
        except Exception as e:  # noqa: BLE001
            log("iShares rating split not read (%s)" % str(e)[:80])
    match = rated_now(o, [t for t in fixed if t not in issuer], rating, old_r.get("match") or {}, today, log, "ratings" in force)
    o.put(BANK % "rating.json.gz", {"at": today.isoformat(), "map": rating, "xccc": xccc, "issuer": issuer, "issuer_at": old_r.get("issuer_at") or today.isoformat(), "match": match}, 60)
    cost = costs(o, today, bank["costs"], log, "costs" in force)
    if cost is not bank["costs"]:
        o.put(BANK % "costs.json.gz", cost, 60)
    look = look_through(o, today, bank["look"], rating, by_cusip, by_name, themes, cost, log, "xray" in force)
    if look is not bank["look"]:
        o.put(BANK % "look.json.gz", look, 60)
    mret, new = fund_returns(o, look, cost, bank["mret"], log)
    if new:
        o.put(BANK % "mret.json.gz", mret, 60)
    log("slow parts ready at %.0f s" % (time.time() - t0))

    listed = {t: 1 for t, p in prof.items() if p["ex"] in US_EX and not p["etf"] and not p["fund"] and p["live"]}

    def who(tk, name):
        p = prof.get(tk) if tk else None
        if p and p["ind"]:
            return p["sec"], p["ind"], p["cc"]
        n = by_name.get(X.namekey(name)) if name else None
        return (n[1], n[2], n[3]) if n else None
    funds, sid_of = build_funds(o, prof, uni, lines, look, cost, issuer, match, themes, own, who, log)
    have = {f["t"] for f in funds}
    more = [f for f in other_funds(o, prof, look, cost, log) if not f["t"] or f["t"] not in have]
    names_listed = dict(listed)
    for t in listed:
        k = X.namekey(prof[t]["n"])
        if k:
            names_listed.setdefault("name:" + k, t)
    for f in funds:
        f["one"] = B.one_name(f, (lines.get(f["t"]) or (None, []))[1], names_listed)
    cefs = [f for f in more if f["k"] == "CEF"]
    nav = navs(o, [f["t"] for f in cefs], log)
    disc = discounts(o, [f["t"] for f in cefs], nav, log)
    for f in cefs:
        if f["t"] in disc:
            f["disc"], f["disc_avg"], f["disc_day"] = disc[f["t"]]
    all_funds = funds + more
    want = {f["t"] for f in funds if (f["aum"] or 0) > 3e6} | {f["t"] for f in cefs} | {t["bm"] for t in W.THINGS if t["bm"]}
    shown = {r["t"] for th in W.THINGS for r in B.ways(th, all_funds, {}, []) if r["k"] == "MF" and r["t"]}
    want |= shown
    log("mutual funds on a list: %d" % len(shown))
    left = 420 if dry else max(60, (context.get_remaining_time_in_millis() / 1000.0 - 240) if context else 420)
    truth, mended = judges(o, log), {}
    px, read = prices(o, want, today, log, left, truth, mended, "prices" in force)
    if read:
        save_prices(o, px)
    weekly = {t: [tuple(x) for x in v["w"]] for t, v in px.items() if v.get("w")}
    for t, w in weekly.items():                                    # today's price closes the line, unless a split stands between
        p = (prof.get(t) or {}).get("px")
        if p and w and 0.8 < p / w[-1][1] < 1.25 and w[-1][0] < today.isoformat():
            w.append((today.isoformat(), p))
    long_, ice = long_series(o, today, bank["long"], weekly, truth, mended, log)
    del truth
    log("payouts counted twice: %d funds worked out again (%s), %d no way agrees: %s" % (sum(v != "none agrees" for v in mended.values()), " ".join(sorted(t for t, v in mended.items() if v != "none agrees"))[:600],
                                                                                         sum(v == "none agrees" for v in mended.values()), " ".join(sorted(t for t, v in mended.items() if v == "none agrees"))[:300]))
    o.put(BANK % "long.json.gz", long_, 60)
    log("prices ready at %.0f s" % (time.time() - t0))

    # ---- each thing
    spx = {tk for tk, n, w, cl in (lines.get("SPY") or (None, []))[1] if tk}
    heat_ice = {r["n"]: r for r in (o.get("data/bofa-heat.json") or {}).get("rows") or []}
    mr = mret["r"]
    docs, index, series = {}, [], {}
    for th in W.THINGS:
        bm = weekly.get(th["bm"]) or []
        bm_m = mr.get(sid_of.get(th["bm"]) or "") or {}
        rows = B.ways(th, all_funds, weekly, bm)
        for r in rows:
            if r["k"] in ("MF", "INT") and r["t"] not in weekly and r.get("sid") in mr:
                r["corr"] = mret_corr(mr[r["sid"]], bm_m) if bm_m else None
                r.update(mret_stats(mr[r["sid"]]))
                r["to"] = r.get("ret_to")
        best, how = B.pick(rows, th)
        srcs, long_src, use = [], [], []
        for s in [s for s in th["long"] if s != th["bm"]] + ([th["bm"]] if th["bm"] else []):
            use.append(s)
            if s.startswith("ice:"):
                srcs.append(ice.get(s[4:]))
                long_src.append("ICE BofA %s index, total return" % s[4:])
            elif s.startswith("pink:"):
                srcs.append(ice.get(s))
                long_src.append("World Bank average price of the month (%s)" % s[5:])
            else:
                srcs.append(long_["m"].get(s))
                long_src.append(s)
        ms, starts = B.splice(srcs, [i for i, s in enumerate(use) if s.startswith("ice:")])
        ms = B.filled(ms)
        hist = [[k, float("%.5g" % v)] for k, v in ms]
        real = next((d for s, d in zip(use, starts) if d and not s.startswith("pink:")), None)
        series[th["id"]] = [(k, v) for k, v in hist if real and k >= real]
        st = B.today(ms)
        if st and bm and not use[0].startswith("ice:"):                     # the year to the last close, as in the table, not to the last month end
            x = B.stats(bm)
            st.update({k: x[q] for k, q in (("m12", "r1"), ("m3", "q")) if x.get(q) is not None})
        th["today"] = st
        doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "id": th["id"], "name": th["name"], "cls": th["cls"], "aliases": th["aliases"][:12], "bm": th["bm"],
               "cols": B.COLS, "rows": [B.row_out(r) for r in B.sort_rows(rows, best)], "today": st, "note": th.get("note"), "up": th.get("up"),
               "hist": hist, "hist_from": [[s, d] for s, d in zip(long_src, starts) if d]}
        if best:
            why, risk = B.reasons(best, rows, th, how)
            doc["best"] = {"t": best["t"], "n": best["n"], "why": why, "risk": risk, "rivals": how["rivals"], "alts": B.alts(rows, best), "beta": best.get("beta"), "vol": best.get("vol")}
        else:
            doc["best"] = None
            doc["top_share"] = how["top_share"]
            doc["alts"] = B.alts(rows, None)
        stk = stocks_for(th, prof, themes, spx)
        if stk:
            doc["stocks"] = {"cols": ["t", "n", "cap", "px", "yld", "beta", "spx"], "rows": stk}
        row = next((heat_ice[s[4:]] for s in th["long"] if s.startswith("ice:") and s[4:] in heat_ice), None)
        if row:
            doc["credit"] = {"name": row["n"], "oas": row.get("oas"), "ytw": row.get("ytw"), "rec": row.get("rec"), "state": row.get("state"),
                             "spread_hist": (row.get("hist") or {}).get("oas"), "ytw_hist": (row.get("hist") or {}).get("ytw")}
        if th["id"] == "ccc":
            doc["bonds"] = {"cols": ["issuer", "coupon", "due", "price", "pct"], "rows": bonds_of(xccc), "from": "XCCC"}
            iss = B.ccc_stocks([r.get("name") or "" for r in xccc], {k: v[0] for k, v in by_name.items() if v[0]})
            doc["issuers"] = [[t, prof[t]["n"], round(prof[t]["cap"]), prof[t]["px"], prof[t]["beta"]] for t in sorted(iss, key=lambda t: -(prof.get(t) or {}).get("cap", 0)) if t in prof and prof[t]["live"]][:25]
        docs[th["id"]] = doc
        index.append({"id": th["id"], "n": th["name"], "c": th["cls"], "a": th["aliases"], "b": best["t"] if best else None, "s": best["share"] if best else None,
                      "w": len(rows), "f": best["fee"] if best else None, "m12": st["m12"] if st else None})
    log("things: %d, with a pick %d (%.0f s)" % (len(docs), sum(1 for d in docs.values() if d["best"]), time.time() - t0))

    # ---- the scan
    rec = S.record(series, W.SCAN, start="1996-01")
    info = {}
    for i in W.SCAN:
        d = docs[i]
        b = d["best"]
        cr = d.get("credit") or {}
        br = dict(zip(d["cols"], d["rows"][0])) if b else {}
        info[i] = {"n": d["name"], "c": d["cls"], "b": b["t"] if b else None, "yld": br.get("yld"), "ytw": (cr.get("ytw") or {}).get("lvl"), "sp": (cr.get("rec") or {}).get("pct_all")}
    rows, end = S.board(series, W.SCAN, (rec["chosen"] or {}).get("rule"), info)
    finder = o.get("data/opportunity-finder.json") or {}
    fr = {r["s"]: r for r in finder.get("rows") or []}
    link = {"sp500": "^GSPC", "ndx": "^NDX", "small": "^RUT", "gold": "GCUSD", "silver": "SIUSD", "oil": "CLUSD", "copper": "HGUSD", "natgas": "NGUSD", "platinum": "PLUSD", "btc": "BTCUSD", "eth": "ETHUSD", "sol": "SOLUSD", "usd": "DX-Y.NYB"}
    for r in rows:
        r.update({k: docs[r["id"]]["today"][k] for k in ("m12", "m3") if (docs[r["id"]]["today"] or {}).get(k) is not None})
        f = fr.get(link.get(r["id"]) or docs[r["id"]]["bm"])
        if f:
            r["fd"] = {"ev": f.get("ev"), "proven": f.get("proven") or [], "on": f.get("on") or [], "stop": f.get("stop_pct"), "target": f.get("target_pct")}
    scan = {"as_of": end, "rows": rows, "lists": S.shortlists(rows), "record": rec, "finder": {"as_of": finder.get("as_of"), "assets": len(fr), "passed": finder.get("passed") or []}}
    one = {"generated_at": now.isoformat(timespec="seconds"), "funds": B.single_stock(funds, listed),
           "themes": {t: [i["id"] for i in index if any(k == "th:" + tid or False for tid in tids for k in W.BY_ID[i["id"]]["keys"])] for t, tids in by_stock(themes, listed).items()}}
    fcols = ["t", "n", "k", "fee", "yld", "aum", "dv", "mult", "in"]
    where = {}
    for i in index:
        for r in docs[i["id"]]["rows"]:
            if r[0] and r[3] is not None and r[3] >= 40:
                where.setdefault(r[0], []).append((r[3] - (20 if W.BY_ID[i["id"]]["keys"][0].startswith("ov:") else 0), i["id"]))
            elif r[0] and r[3] is None:
                where.setdefault(r[0], []).append((50, i["id"]))
    ftab = [[f["t"], f["n"][:70], f["k"], f["fee"], f["yld"], round(f["aum"]) if f["aum"] else None, f["dv"], f["mult"], [x for _, x in sorted(where.get(f["t"], []), reverse=True)[:4]] or None]
            for f in sorted(all_funds, key=lambda f: -(f["aum"] or 0)) if f["t"] and (f["k"] != "MF" or f["t"] in where)]
    stab = [[t, p["n"][:60], round(p["cap"]), p["ind"]] for t, p in sorted(prof.items(), key=lambda x: -x[1]["cap"]) if t in listed and p["cap"] >= 3e7 and p["ind"] not in ("Shell Companies", "") and "-P" not in t and not NOT_SHARE.search(p["n"])]
    fund_n = {f.get("sid") or sid_of.get(f["t"]): f for f in all_funds if f["t"]}
    priv = []
    public = {X.namekey(p["n"]) for t, p in prof.items() if p["live"] and p["cap"] > 3e8 and not p["etf"] and not p["fund"]}
    public |= {re.sub(r"\s+(pbc|inc|corp|co|holdings?|group|technolog(y|ies)|ltd|plc|class|cl|a)$", "", k, flags=re.I) for k in public}
    for q in look["private"]:
        if X.namekey(q["name"]) in public:                                     # a listed company's unlisted share class is not a private company
            continue
        got = [[fund_n[s]["t"], fund_n[s]["n"], fund_n[s]["k"], w, fund_n[s].get("disc")] for s, w in q["funds"] if s in fund_n][:12]
        if got:
            priv.append({"n": q["name"], "v": q["value"], "k": q["n"], "f": got})
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": today.isoformat(), "source": SOURCE,
           "counts": {"things": len(docs), "picked": sum(1 for d in docs.values() if d["best"]), "etf": len(funds), "cef": len(cefs), "mf": sum(1 for f in more if f["k"] == "MF"), "int": sum(1 for f in more if f["k"] == "INT"),
                      "stocks": len(stab), "nport_set": look["set"].rsplit("/", 1)[-1], "nav": len(nav), "rated_bonds": len(rating)},
           "things": index, "fund_cols": fcols, "funds": ftab, "stock_cols": ["t", "n", "cap", "ind"], "stocks": stab, "private": priv[:120], "scan": scan, "pick_test": W.PICK_TEST}
    if doc["counts"]["picked"] < 120 or not docs["ccc"]["best"]:
        raise RuntimeError("too few answers to publish: %d" % doc["counts"]["picked"])
    size = o.put(DOC, doc, 1800)
    o.put(ONE, one, 3600)
    each(lambda i: o.put(THING % i, docs[i], 1800), list(docs), 24)
    state = {"engine": ENGINE, "version": VERSION, "at": now.isoformat(timespec="seconds"), "counts": doc["counts"], "bytes": size, "written": o.puts, "elapsed_seconds": round(time.time() - t0, 1),
             "chosen": (rec["chosen"] or {}).get("rule")}
    o.put(STATE, state, 300)
    log("wrote %d documents, %.1f MB, in %.0f s" % (o.puts, o.bytes / 1e6, time.time() - t0))
    return dict(state, ok=True)


def by_stock(themes, listed):
    out = {}
    for tid, names in themes.items():
        for n in names:
            if n in listed:
                out.setdefault(n, []).append(tid)
    return out


def lambda_handler(event, context):
    return run(event, context)
