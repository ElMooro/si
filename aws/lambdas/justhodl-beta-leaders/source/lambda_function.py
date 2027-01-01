"""justhodl-beta-leaders - high-beta names running while their market's leaders go sideways, per market.

Khalid, 2026-12-18: "Build me another indicator that measure betas running while leaders going sideways. Test it
against history for accuracy."

Reads daily closes of the S&P 500 (^GSPC), the Invesco S&P 500 High Beta fund (SPHB) and 62 large US stocks through the
site's data proxy (/yf-ohlc: the warehouse first for stocks and funds, Yahoo for ^indexes), the same bars chart.html
draws. If the proxy fails for a symbol, Yahoo's chart route is asked; if that fails too, the last good closes kept in the
engine's own private bank (beta-leaders-bank/v1/, not public) are used and the document says so.

Writes data/beta-leaders.json (today's reading, the tested record, every signal), data/beta-leaders/series.json (the
daily line the chart pane draws) and data/beta-leaders/_state.json. Starts nothing and logs no signal.

2.0.0 (Khalid, 2026-12-22: "make sure you are comparing the real betas to the leaders for ex in crypto you will be comparing
bitcoin and ethereum to altcoins"): every market group compares its own leaders with its own high-beta names (pure rules in
bg_build.py): crypto (bitcoin + ether vs altcoins, Coin Metrics community data already banked in the bucket), the 11 stock
sectors plus chips, banks and biotech (S&P 500 members as of each date from FMP's member list and its change history, plus
today's larger companies of the industry for the beta pool), gold and silver vs their miners, the Russell 2000 vs small
companies, developed vs emerging markets, investment-grade vs CCC junk bonds (ICE BofA total return on FRED).
  OUT  data/beta-leaders/groups.json   every group's reading and record, symbol -> group map for the chart pane
       data/beta-leaders/g/<group>.json one group's daily leaders and betas lines, gap, percentile, signals, members
  BANK beta-leaders-bank/v2/px/<T>.json.gz (daily close and dollars traded per symbol), v2/meta.json.gz (lists, profiles)
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import gzip
import gc
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import bl_build as B
import bg_build as G
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-beta-leaders"
VERSION = "2.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/beta-leaders.json"
SERIES = "data/beta-leaders/series.json"
STATE = "data/beta-leaders/_state.json"
BANK = "beta-leaders-bank/v1/closes.json.gz"
BANK2 = "beta-leaders-bank/v2/"
GROUPS_DOC = "data/beta-leaders/groups.json"
GROUP_DOC = "data/beta-leaders/g/%s.json"
CM_ROOT = "data/warm/coinmetrics/a/"
FMP = "https://financialmodelingprep.com/stable/"
FRED = "https://api.stlouisfed.org/fred/series/observations"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/"
UA = "Mozilla/5.0 (JustHodl beta-leaders)"
SOURCE = [
    {"name": "JustHodl data proxy (warehouse, then Yahoo Finance)", "url": "https://justhodl.ai/chart.html",
     "note": "Daily closes of the S&P 500, SPHB and 62 large US stocks: the same bars the chart draws."},
    {"name": "Invesco S&P 500 High Beta ETF (SPHB)", "url": "https://www.invesco.com/us/financial-products/etfs/product-detail?audienceType=Investor&ticker=SPHB",
     "note": "The 100 S&P 500 members with the highest 12-month beta, rebalanced each quarter; used from June 2012."},
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
     "note": "S&P 500 member list and its change history, company sectors and industries, daily closes and volume of stocks, "
             "gold, silver, the Russell 2000 and world funds (per market groups)."},
    {"name": "Coin Metrics community data (CC BY-NC 4.0)", "url": "https://coinmetrics.io/community-network-data/",
     "note": "Daily price and market value of bitcoin, ether and every altcoin Coin Metrics publishes (crypto group)."},
    {"name": "ICE BofA indexes via FRED", "url": "https://fred.stlouisfed.org/series/BAMLHYH0A3CMTRIV",
     "note": "Total return of US investment-grade corporate bonds and of CCC and lower junk bonds (bonds and credit group)."},
]


def s3():
    import boto3
    return boto3.client("s3")


def get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def day(ts):
    # Yahoo stamps the session open, the warehouse 00:00-20:00 UTC of the session date: the UTC date is the session date
    return datetime.fromtimestamp(ts / 1000 if ts > 1e11 else ts, tz=timezone.utc).strftime("%Y-%m-%d")


def from_proxy(sym):
    q = "&nowarehouse=1" if sym.startswith("^") else ""
    js = get("%s/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (PROXY, urllib.parse.quote(sym), q))
    out = []
    for b in js.get("bars") or js.get("data") or []:
        if isinstance(b, dict):
            t, c = b.get("time") or b.get("t"), b.get("close") or b.get("c")
        else:
            t, c = b[0], b[4] if len(b) > 4 else b[-1]
        if t is not None and c is not None:
            out.append((day(t) if isinstance(t, (int, float)) else str(t)[:10], c))
    return B.clean(out)


def from_yahoo(sym):
    js = get("%s%s?interval=1d&period1=0&period2=%d" % (YAHOO, urllib.parse.quote(sym), int(time.time())))
    res = js["chart"]["result"][0]
    q = res["indicators"]["quote"][0]["close"]
    return B.clean([(day(t), c) for t, c in zip(res["timestamp"], q) if c is not None])


def is_daily(rows):
    if len(rows) < 250:
        return False
    tail = [datetime.strptime(d, "%Y-%m-%d") for d, _ in rows[-260:]]
    gaps = sorted((b - a).days for a, b in zip(tail, tail[1:]))
    return gaps[len(gaps) // 2] <= 3


def fetch(sym):
    why = []
    for name, fn in (("proxy", from_proxy), ("yahoo", from_yahoo)):
        try:
            rows = fn(sym)
            if is_daily(rows):
                return sym, rows, name
            why.append("%s: %d bars, not daily" % (name, len(rows)))
        except Exception as e:  # noqa: BLE001
            why.append("%s: %s" % (name, str(e)[:80]))
    return sym, None, "; ".join(why)


def read_bank(client):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=BANK)["Body"].read()
        return json.loads(gzip.decompress(raw))
    except Exception:  # noqa: BLE001
        return {}


def put_json(client, key, obj, max_age=900):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                      CacheControl="max-age=%d" % max_age)



# ================================================================================================ per market groups (2.0.0)
def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


def get_retry(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            return get(url, timeout)
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 402, 403, 404):
                break
            time.sleep(1.5 * (k + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


class Fmp:
    def __init__(self, key):
        self.key, self.calls = key, 0

    def get(self, path, **params):
        params["apikey"] = self.key
        self.calls += 1
        return get_retry(FMP + path + "?" + urllib.parse.urlencode(params))


def get_obj(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_gz(client, key, obj):
    client.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(json.dumps(obj, separators=(",", ":")).encode(), 6),
                      ContentType="application/json", ContentEncoding="gzip")


def norm(t):
    return (t or "").strip().upper().replace(".", "-")


def fmp_sym(t):
    return t.replace("-", ".") if t in ("BRK-B", "BRK-A", "BF-B", "BF-A") else t


def pxkey(t):
    return BANK2 + "px/" + urllib.parse.quote(t, safe="") + ".json.gz"


def membership(now, changes):
    """function(day) -> S&P 500 members that day, walking FMP's change list back from today."""
    rows = []
    for c in changes or []:
        ds = (c.get("date") or "")[:10]
        if len(ds) == 10:
            rows.append((ds, norm(c.get("addedTicker")), norm(c.get("removedTicker"))))
    rows.sort(reverse=True)
    cur = set(now)
    cache = {}

    def at(ds):
        if ds in cache:
            return cache[ds]
        m = set(cur)
        for cd, add, rem in rows:
            if cd <= ds:
                break
            if add:
                m.discard(add)
            if rem:
                m.add(rem)
        cache[ds] = m
        return m
    return at


US_EXCH = {"NASDAQ", "NYSE", "AMEX"}


def screener(api, **kw):
    """US-listed companies only (FMP's screener also returns the same company's listings in London, Frankfurt, ...)."""
    base = {"country": "US", "isEtf": "false", "isFund": "false", "isActivelyTrading": "true", "limit": 3000}
    base.update(kw)
    base = {k: v for k, v in base.items() if v != ""}
    rows = api.get("company-screener", **base)
    out = []
    for x in rows if isinstance(rows, list) else []:
        sym = str((x or {}).get("symbol") or "")
        if (x.get("exchangeShortName") or "").upper() in US_EXCH and sym and "." not in sym and len(sym) <= 6:
            out.append(x)
    return out


def load_meta(client, api, today, notes, budget_end, force=False):
    """S&P 500 members + change history, screener lists for the industry pools, and every name's sector and industry.
    Kept in the private bank; lists read again once a week, profiles only for names not seen before."""
    meta = get_obj(client, BANK2 + "meta2.json.gz") or {}
    age = 99
    if meta.get("lists_at"):
        age = (datetime.fromisoformat(today) - datetime.fromisoformat(meta["lists_at"])).days
    if force or age >= 7 or not meta.get("sp_now"):
        try:
            cons = api.get("sp500-constituent")
            ch = api.get("historical-sp500-constituent")
            if isinstance(cons, list) and len(cons) > 450 and isinstance(ch, list) and len(ch) > 500:
                meta["sp_now"] = sorted({norm(c.get("symbol")) for c in cons})
                meta["sp_changes"] = [{"date": c.get("date"), "addedTicker": c.get("addedTicker"),
                                       "removedTicker": c.get("removedTicker")} for c in ch]
            extra = {}
            for g in G.GROUPS:
                if g.get("industries") and (g.get("extra") or g.get("extra_only")):
                    cap = 300000000 if g.get("extra_only") else 1000000000
                    # miners are mostly Canadian, South African or Australian companies listed in New York: US listing, any home
                    kw = {"country": ""} if g.get("extra_only") else {}
                    for ind in g["industries"]:
                        for x in screener(api, industry=ind, marketCapMoreThan=cap, **kw):
                            extra[norm(x["symbol"])] = [x.get("sector") or "", x.get("industry") or ind,
                                                        round((x.get("marketCap") or 0) / 1e9, 2)]
            small = screener(api, marketCapMoreThan=300000000, marketCapLowerThan=3000000000)
            small.sort(key=lambda x: -((x.get("volume") or 0) * (x.get("price") or 0)))
            meta["small"] = [norm(x["symbol"]) for x in small[:500]]
            for x in small[:500]:
                meta.setdefault("profiles", {}).setdefault(norm(x["symbol"]), [x.get("sector") or "", x.get("industry") or ""])
            meta["extra"] = extra
            meta["lists_at"] = today
        except Exception as e:  # noqa: BLE001
            notes.append("lists not read again (%s); kept the bank's from %s" % (str(e)[:80], meta.get("lists_at")))
    at = membership(meta.get("sp_now") or [], meta.get("sp_changes") or [])
    ever = set()
    for y in range(1994, int(today[:4]) + 1):
        for m in (1, 4, 7, 10):
            ever |= at("%04d-%02d-01" % (y, m))
    ever |= set(meta.get("sp_now") or [])
    prof = meta.setdefault("profiles", {})
    for t, v in (meta.get("extra") or {}).items():
        prof.setdefault(t, v[:2])
    need = [t for t in sorted(ever) if t not in prof and t not in (meta.get("no_profile") or [])]
    got = 0

    def one(t):
        try:
            p = api.get("profile", symbol=fmp_sym(t))
            p = p[0] if isinstance(p, list) and p else {}
            return t, [p.get("sector") or "", p.get("industry") or ""] if p else None
        except Exception:  # noqa: BLE001
            return t, None
    if need and time.time() < budget_end:
        with ThreadPoolExecutor(max_workers=10) as pool:
            for t, v in pool.map(one, need[:1500]):
                if v and (v[0] or v[1]):
                    prof[t] = v
                    got += 1
                else:
                    meta.setdefault("no_profile", []).append(t)
    meta["sp_ever"] = sorted(ever)
    put_gz(client, BANK2 + "meta2.json.gz", meta)
    return meta, at, got


def fmp_daily(api, sym, since, to=None):
    kw = {"symbol": fmp_sym(sym), "from": since}
    if to:
        kw["to"] = to
    data = api.get("historical-price-eod/full", **kw)
    out = {}
    for x in data if isinstance(data, list) else []:
        d, c, v = (x.get("date") or "")[:10], x.get("close"), x.get("volume")
        if len(d) == 10 and isinstance(c, (int, float)) and c > 0:
            out[d] = (float(c), round(float(c) * float(v or 0) / 1e6, 3))
    return out


WINDOWS = [("1985-01-01", "1999-12-31"), ("2000-01-01", "2013-12-31"), ("2014-01-01", None)]


def refresh_px(client, api, t, today, budget_end, live):
    """(t, rows [[d, close, dollars traded $M]], how). A name whose prices stopped long ago (removed, merged) is asked
    again once a month at most."""
    held = get_obj(client, pxkey(t)) or {}
    rows = {r[0]: (r[1], r[2]) for r in held.get("rows") or []}
    last = max(rows) if rows else None
    if held:
        stale = last is None or (datetime.fromisoformat(today) - datetime.fromisoformat(last)).days > 25
        if not live or (stale and held.get("tried") == today[:7]) or time.time() > budget_end:
            return t, sorted([d] + list(v) for d, v in rows.items()), "bank"
    elif time.time() > budget_end:
        return t, [], "not yet read"
    try:
        new = {}
        if rows:
            new = fmp_daily(api, t, (datetime.fromisoformat(last) - timedelta(days=14)).date().isoformat())
            moved = [d for d in new if d in rows and rows[d][0] and abs(new[d][0] / rows[d][0] - 1) > 0.015]
            if moved:                                   # a split or revised history: read it all again
                rows, new = {}, {}
                for a, b in WINDOWS:
                    new.update(fmp_daily(api, t, a, b))
        else:
            for a, b in WINDOWS:
                new.update(fmp_daily(api, t, a, b))
    except Exception as e:  # noqa: BLE001
        return t, sorted([d] + list(v) for d, v in rows.items()), "kept (%s)" % type(e).__name__
    rows.update(new)
    out = sorted([d] + list(v) for d, v in rows.items())
    put_gz(client, pxkey(t), {"t": t, "rows": out, "at": today, "tried": today[:7]})
    return t, out, "fmp" if new else "empty"


def fred_series(key, sid):
    """Full history from the site's resolver (the warehouse keeps FRED's whole record; FRED itself now serves only the
    last three years of ICE BofA indexes), FRED's own API if that fails."""
    try:
        doc = get_retry(PROXY + "/series?id=" + urllib.parse.quote("FRED:" + sid), timeout=90)
        rows = []
        for o in doc.get("obs") or []:
            try:
                d, v = (o[0], o[1]) if isinstance(o, (list, tuple)) else (o.get("date"), o.get("value"))
                rows.append((str(d)[:10], float(v)))
            except (TypeError, ValueError, KeyError, IndexError):
                continue
        if len(rows) > 2000:
            return sorted(rows)
    except Exception:  # noqa: BLE001
        pass
    js = get_retry("%s?series_id=%s&api_key=%s&file_type=json" % (FRED, sid, key))
    out = []
    for o in js.get("observations", []):
        try:
            out.append((o["date"], float(o["value"])))
        except (KeyError, TypeError, ValueError):
            continue
    return out


def coin_metrics(client, notes):
    """(calendar, {asset: (price array, market value array, last price date)}) from the Coin Metrics bank the site
    already keeps, each coin put straight onto bitcoin's daily calendar so the raw rows are not all held at once."""
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": CM_ROOT}
        if tok:
            kw["ContinuationToken"] = tok
        page = client.list_objects_v2(**kw)
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".json.gz")]
        if not page.get("IsTruncated"):
            break
        tok = page["NextContinuationToken"]

    def raw(k):
        doc = get_obj(client, k) or {}
        m = doc.get("m") or {}
        return m.get("PriceUSD") or [], m.get("CapMrktCurUSD") or m.get("CapMrktEstUSD") or []
    bp, _ = raw(CM_ROOT + "btc.json.gz")
    cal = [str(r[0])[:10] for r in bp if str(r[0])[:10] >= "2010-07-18"]
    if not cal:
        notes.append("Coin Metrics: no bitcoin prices")
        return [], {}

    def one(k):
        a = k[len(CM_ROOT):-len(".json.gz")]
        p, c = raw(k)
        if len(p) < 200:
            return a, None
        return a, (G.on_cal(p, cal), G.on_cal(c, cal) if c else None, str(p[-1][0])[:10])
    out = {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for a, v in pool.map(one, keys):
            if v:
                out[a] = v
    notes.append("Coin Metrics: %d of %d coin files have a daily price" % (len(out), len(keys)))
    return cal, out


def cmc_tags(notes):
    """symbol -> {name, tags} for CoinMarketCap's 1,000 largest coins (one call, the key already in the system)."""
    from managed_secret import managed_secret
    key = managed_secret(("CMC_KEY", "CMC_API_KEY", "COINMARKETCAP_API_KEY"), ("/justhodl/cmc/api-key",))
    if not key:
        notes.append("crypto: no CoinMarketCap key; tokenized stocks are left out by name only")
        return {}
    try:
        req = urllib.request.Request("https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest?limit=1000&convert=USD",
                                     headers={"X-CMC_PRO_API_KEY": key, "Accept": "application/json", "User-Agent": UA})
        with urllib.request.urlopen(req, timeout=60) as r:
            data = json.loads(r.read())
    except Exception as e:  # noqa: BLE001
        notes.append("crypto: CoinMarketCap not read (%s)" % type(e).__name__)
        return {}
    out = {}
    for c in (data or {}).get("data") or []:
        sym = str(c.get("symbol") or "").upper()
        if sym and sym not in out:
            out[sym] = {"name": c.get("name") or sym, "tags": c.get("tags") or []}
    return out


def daily(rows, cal):
    """[(d, close, dollars)] -> (returns array, dollars-traded array) on the calendar."""
    c = G.on_cal(rows, cal, 1)
    v = G.on_cal(rows, cal, 2) if rows and len(rows[0]) > 2 else None
    return G.rets(c), v


def group_out(g, cal, a, months, as_of, rule, extra_note, members_text=None):
    rec = a["record"]
    e = G.edge(rec, rule)
    rd = G.reading(cal, a, rule)
    last = months[-1] if months else None
    mem = members_text or {}
    if last and not members_text:
        mem = {"as_of": last[0], "leaders": [[t, w] for t, w in last[1]], "betas": [[t, b, x] for t, b, x in last[2]]}
    ser = G.series(cal, a, months, rule)
    words = G.edge_words(rec, rule, e)
    out = {"id": g["id"], "name": g["name"], "leaders_label": g["leaders"], "betas_label": g["betas"], "as_of": as_of,
           "rule": {k: rule[k] for k in ("window", "pct", "strong", "k_side", "side_fixed", "gap", "h3m", "train_end")},
           "reading": rd, "record": G.compact(rec, rule), "edge": e, "edge_text": words, "members_now": mem,
           "note": extra_note, "from": ser["d"][0] if ser["d"] else None}
    return out, ser


def build_groups(client, us_cal, us_lr, us_br, today, event, notes, budget_end):
    """Every per market group. Returns (index doc, {group id: series doc})."""
    api = Fmp(fmp_key())
    meta, at, got = load_meta(client, api, today, notes, budget_end, force=bool(event.get("lists")))
    if got:
        notes.append("read %d new company profiles" % got)
    prof = meta.get("profiles") or {}
    extra = meta.get("extra") or {}
    small = meta.get("small") or []
    sp_ever = set(meta.get("sp_ever") or [])
    wanted = set(sp_ever) | set(extra) | set(small[:300])
    for g in G.GROUPS:
        for k in ("leader_sym",):
            if g.get(k):
                wanted.add(g[k])
        for k in ("leader_syms", "beta_syms"):
            if g["kind"] == "pair" and g["id"] != "credit":
                wanted |= set(g[k])
    only = set(event.get("groups") or [])
    live = not event.get("bank_only")
    # Each symbol's rows go straight onto the calendar as two float arrays (returns, dollars traded) and the rows are
    # dropped: ~1,750 symbols x 9,000 days held as Python lists ran a 3 GB Lambda out of memory (2026-12-22).
    cal = us_cal
    R_cache, gold_rows, how = {}, None, {}
    with ThreadPoolExecutor(max_workers=int(event.get("workers", 10))) as pool:
        futs = {pool.submit(refresh_px, client, api, t, today, budget_end, live) for t in sorted(wanted)}
        for f in as_completed(futs):                      # taken as each finishes, so finished rows never pile up
            futs.discard(f)
            t, rows, h = f.result()
            f = None
            if rows:
                R_cache[t] = daily(rows, cal)
                if t == "GCUSD":
                    gold_rows = [(r[0], r[1]) for r in rows]
            how[h.split(" ")[0]] = how.get(h.split(" ")[0], 0) + 1
            rows = None
    notes.append("prices: %d of %d symbols (%s); %d FMP calls" % (len(R_cache), len(wanted), json.dumps(how), api.calls))
    gone = sp_ever - set(meta.get("sp_now") or [])
    notes.append("S&P 500 since 1994: %d companies, %d since removed; FMP has prices for %d of the removed ones (the rest, "
                 "mostly bankrupt or bought companies, are missing)" % (len(sp_ever), len(gone), sum(1 for t in gone if t in R_cache)))
    me = G.month_ends(cal)
    mem_at = {i: at(cal[i]) for i in me}
    idx_of = {}

    def eligible_sp(t, i):
        return t in mem_at.get(i, ())
    out_groups, series = [], {}

    def names_for(ts, extra_flag):
        out = {}
        for t in ts:
            if t not in R_cache:
                continue
            r, v = R_cache[t]
            if v is None:
                continue
            out[t] = {"r": r, "size": v, "extra": extra_flag}
        return out

    for g in G.GROUPS:
        gid = g["id"]
        if only and gid not in only:
            continue
        rule = g["rule"]
        t0 = time.time()
        try:
            if gid == "us":
                a = G.analyze(cal, us_lr, us_br, rule)
                months, note = [], ("Leaders: the S&P 500 itself. Betas: the S&P 500 High Beta fund (SPHB) from June 2012; before "
                                    "that the highest-beta third of 62 of today's largest US stocks, so its early years carry "
                                    "some survivor bias.")
                mtxt = {"as_of": cal[-1], "leaders": [["S&P 500", 1.0]], "betas": [["SPHB", None, False]]}
                if a:
                    o, ser = group_out(g, cal, a, months, cal[-1], rule, note, mtxt)
                    out_groups.append(o)
                    series[gid] = ser
                continue
            if gid == "crypto":
                continue                                  # built below on its own 7-day calendar
            if g["kind"] == "pool":
                inds, secs = set(g.get("industries") or []), set(g.get("sectors") or [])
                sp_names = [t for t in sp_ever if t in prof and (prof[t][1] in inds or prof[t][0] in secs)]
                pool = names_for(sp_names, False)
                thin = {}
                if g.get("extra"):
                    # today's companies fill in only at month ends when fewer than 12 S&P 500 members of the group
                    # traded (keeps the record on members as of each date wherever the index holds enough of them)
                    for i in me:
                        thin[i] = sum(1 for t, v in pool.items() if t in mem_at[i] and (G.fin(v["r"][i]) or G.fin(v["r"][i - 1]))) < 12
                    ex = [t for t, v in extra.items() if v[1] in inds or (secs and v[0] in secs)]
                    ex = [t for t in ex if t not in pool]
                    pool.update(names_for(ex, True))

                def eligible(t, i, _p=pool, _thin=thin):
                    return _thin.get(i, False) if _p[t]["extra"] else eligible_sp(t, i)
                lr, br, months = G.pick(cal, pool, rule, eligible=eligible)
                note = ("Leaders and the beta pool: S&P 500 members of the group as of each date (companies later removed "
                        "are in where their prices exist)")
                if g.get("extra"):
                    note += ("; in months when the S&P 500 held fewer than 12 of them, today's larger companies of the industry "
                             "fill in, and failed ones are missing there")
                note += "."
            elif g["kind"] == "fixed":
                if g["leader_sym"] not in R_cache:
                    notes.append("%s: no %s prices" % (gid, g["leader_sym"]))
                    continue
                lr0 = R_cache[g["leader_sym"]][0]
                if g.get("small"):
                    ts = [t for t in small[:300] if t not in sp_ever]
                else:
                    inds = set(g.get("pool_industries") or g.get("industries") or [])
                    ts = [t for t, v in extra.items() if v[1] in inds]
                pool = names_for(ts, True)
                lr, br, months = G.pick(cal, pool, rule, fixed_leader_ret=lr0)
                note = ("Leader: %s. Betas: picked each month from today's %s, so companies that failed or were bought "
                        "are missing and the early years look better than they were." % (
                            g["leaders"], "small companies" if g.get("small") else "miners"))
            elif g["kind"] == "pair":
                if gid == "credit":
                    fk = fred_key()
                    ld = fred_series(fk, g["leader_syms"][0])
                    bd = fred_series(fk, g["beta_syms"][0])
                    lr, br = G.rets(G.on_cal(ld, cal)), G.rets(G.on_cal(bd, cal))
                else:
                    def spl(syms):
                        rr = None
                        for sym in syms:
                            r = R_cache[sym][0] if sym in R_cache else None
                            if r is None:
                                _, got, _ = fetch(sym)            # an index fund FMP does not serve: proxy, then Yahoo
                                rows = [[d_, c_] for d_, c_ in (got or [])]
                                r = G.rets(G.on_cal(rows, cal)) if rows else None
                            if r is not None:
                                rr = r if rr is None else G.splice(rr, r)
                        return rr
                    lr, br = spl(g["leader_syms"]), spl(g["beta_syms"])
                    if lr is None or br is None:
                        notes.append("%s: fund prices missing" % gid)
                        continue
                months = []
                note = "A fixed pair: %s against %s (prices; ICE BofA indexes include coupons)." % (g["leaders"], g["betas"])
            else:
                continue
            a = G.analyze(cal, lr, br, rule)
            if not a:
                notes.append("%s: not enough history" % gid)
                continue
            mtxt = None
            if g["kind"] == "pair":
                mtxt = {"as_of": cal[-1], "leaders": [[g["leader_syms"][0], 1.0]], "betas": [[g["beta_syms"][0], None, False]]}
            elif g["kind"] == "fixed" and months:
                mtxt = {"as_of": months[-1][0], "leaders": [[g["leaders"], 1.0]], "betas": [[t, b, x] for t, b, x in months[-1][2]]}
            o, ser = group_out(g, cal, a, months, cal[-1], rule, note, mtxt)
            if months:
                ex_days = sum(1 for m in months for t, b, x in m[2] if x)
                all_days = sum(len(m[2]) for m in months)
                o["beta_slots_today_only_pct"] = round(100.0 * ex_days / all_days, 1) if all_days else None
            o["seconds"] = round(time.time() - t0, 1)
            out_groups.append(o)
            series[gid] = ser
        except Exception as e:  # noqa: BLE001
            notes.append("%s failed: %s" % (gid, str(e)[:160]))

    # crypto on its own daily calendar (stock arrays freed first)
    R_cache.clear()
    gc.collect()
    if not only or "crypto" in only:
        try:
            o, ser = build_crypto(client, gold_rows, notes)
            if o:
                out_groups.append(o)
                series["crypto"] = ser
        except Exception as e:  # noqa: BLE001
            notes.append("crypto failed: %s" % str(e)[:160])

    gmap = dict(G.FUND_MAP)
    for t, v in prof.items():
        gid = G.group_for(v[0], v[1], small=t in set(small))
        if gid and t not in gmap:
            gmap[t] = gid
    for t, v in extra.items():
        gid = G.group_for(v[0], v[1])
        if gid:
            gmap[t] = gid
    order = [g["id"] for g in G.GROUPS]
    out_groups.sort(key=lambda o: order.index(o["id"]))
    index = {"groups": out_groups, "map": gmap, "coins": series.get("crypto", {}).get("_coins", [])}
    if "crypto" in series:
        series["crypto"].pop("_coins", None)
    return index, series


def build_crypto(client, gold_rows, notes):
    g = G.GROUP["crypto"]
    rule = g["rule"]
    cal, cm = coin_metrics(client, notes)
    if "btc" not in cm or "eth" not in cm:
        notes.append("crypto: bitcoin or ether missing from the Coin Metrics bank")
        return None, None
    btc_px, eth_px = cm["btc"][0], cm["eth"][0]
    gold = G.on_cal(gold_rows, cal) if gold_rows else None
    cmc = cmc_tags(notes)
    names, kinds, dead = {}, {}, 0
    last_day = cal[-1]
    for a, (pr, c, p_last) in cm.items():
        k = G.crypto_kind(a, pr, btc_px, eth_px, gold)
        if k == "alt" and "_" in a:
            k = "chain copy"                                      # the same token bridged to another chain
        if k == "alt" and not G.cmc_coin(cmc.get(a.upper())):
            k = "not a coin (CoinMarketCap tag)"
        kinds[k] = kinds.get(k, 0) + 1
        if k not in ("alt", "leader") or c is None:
            continue
        if a not in ("btc", "eth") and p_last < (datetime.fromisoformat(last_day) - timedelta(days=90)).date().isoformat():
            dead += 1
        names[a] = {"r": G.rets(pr), "size": c, "extra": False}
    lr, br, months = G.pick(cal, names, rule, leaders_named={"btc", "eth"})
    a = G.analyze(cal, lr, br, rule)
    if not a:
        notes.append("crypto: not enough history")
        return None, None
    note = ("Leaders: bitcoin and ether weighted by market value (bitcoin alone until ether had a year of prices). Betas: "
            "each month the third of the 40 largest altcoins with the highest one-year beta to the leaders. Coins counted: "
            "%s. The coin list is today's Coin Metrics list; it still holds %d coins that stopped trading, but coins it never "
            "covered are missing, so the early years may look better than they were." % (
                ", ".join("%d %s" % (v, k) for k, v in sorted(kinds.items())), dead))
    o, ser = group_out(g, cal, a, months, cal[-1], rule, note)
    up = lambda x: x.upper()  # noqa: E731
    o["members_now"]["leaders"] = [[up(t), w] for t, w in o["members_now"].get("leaders", [])]
    o["members_now"]["betas"] = [[up(t), b, x] for t, b, x in o["members_now"].get("betas", [])]
    ser["members"] = [[d, [up(t) for t in l], [up(t) for t in b]] for d, l, b in ser["members"]]
    ser["_coins"] = sorted(up(k) for k in names)
    return o, ser

def us_returns(closes):
    """The US market group's daily leader and beta returns, exactly as the Dec 18 build computes them."""
    spx_rows = B.clean(closes.get(B.LEADER))
    cal = [d for d, _ in spx_rows if d >= "1990-01-01"]
    spx = B.align(spx_rows, cal)
    rm = B.rets(spx)
    R = {}
    for s_ in B.BASKET:
        rows = B.clean(closes.get(s_))
        if len(rows) >= 300:
            R[s_] = B.rets(B.align(rows, cal))
    fund = B.align(B.clean(closes.get(B.FUND)), cal)
    replica = B.replica_returns(cal, R, rm, B.SPLICE, B.RULE)
    fr = B.rets(fund)
    nan = float("nan")
    lr = G.array("d", [nan if v is None else v for v in rm])
    br = G.array("d", [nan if (replica[i] if d <= B.SPLICE else fr[i]) is None else (replica[i] if d <= B.SPLICE else fr[i])
                       for i, d in enumerate(cal)])
    return cal, lr, br


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    bank = read_bank(client)
    syms = [B.LEADER, B.FUND] + B.BASKET
    closes, src, notes = {}, {}, {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, rows, how in pool.map(fetch, syms):
            if rows:
                closes[sym], src[sym] = rows, how
                continue
            old = bank.get(sym)
            if old:
                closes[sym], src[sym] = [tuple(r) for r in old], "bank"
                notes[sym] = "used kept closes to %s (%s)" % (old[-1][0], how)
            else:
                notes[sym] = how
    for must in (B.LEADER, B.FUND):
        if must not in closes:
            raise RuntimeError("%s missing: %s" % (must, notes.get(must)))
    doc, series = B.build(closes)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE,
                "coverage": {"symbols": len(closes), "of": len(syms), "notes": notes,
                             "from_bank": sorted(s for s, h in src.items() if h == "bank")},
                "series_url": "/" + SERIES})
    ser = {"engine": ENGINE, "version": VERSION, "as_of": doc["as_of"], "generated_at": generated,
           "rule": {"pct": B.RULE["pct"], "strong": B.RULE["strong"], "sideways": B.RULE["sideways"]},
           "record": B.compact(doc["record"]), "verdict": doc["verdict"], "reading": doc["reading"],
           "signals": [[e["d"], 1 if e["strong"] else 0] for e in doc["events"]], **series}
    # per market groups (2.0.0)
    groups_index, gseries, gnotes = None, {}, []
    if not event.get("us_only"):
        try:
            us_cal, us_lr, us_br = us_returns(closes)
            budget_end = t0 + float(event.get("budget", 600))
            groups_index, gseries = build_groups(client, us_cal, us_lr, us_br, doc["as_of"] if "as_of" in doc else us_cal[-1],
                                                 event, gnotes, budget_end)
        except Exception as e:  # noqa: BLE001
            gnotes.append("groups failed: %s" % str(e)[:200])
    if groups_index:
        doc["groups"] = [{k: o.get(k) for k in ("id", "name", "leaders_label", "betas_label", "reading", "edge", "from")}
                         for o in groups_index["groups"]]
    doc["group_notes"] = gnotes
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "reading": doc["reading"], "verdict": doc["verdict"], "notes": notes, "group_notes": gnotes,
                "groups": groups_index and groups_index["groups"]}
    put_json(client, DOC, doc)
    put_json(client, SERIES, ser, max_age=1800)
    if groups_index:
        for gid, gs in gseries.items():
            meta = next((o for o in groups_index["groups"] if o["id"] == gid), {})
            put_json(client, GROUP_DOC % gid, dict(meta, engine=ENGINE, version=VERSION, generated_at=generated, **gs),
                     max_age=1800)
        if not event.get("groups"):
            put_json(client, GROUPS_DOC, {"engine": ENGINE, "version": VERSION, "generated_at": generated,
                                          "as_of": doc["as_of"], "method": G.__doc__.split("\n\n", 1)[1].strip(),
                                          "notes": gnotes, **groups_index}, max_age=1800)
    fresh = {s: [list(r) for r in rows] for s, rows in closes.items() if src.get(s) != "bank"}
    keep = dict(bank)
    keep.update(fresh)
    client.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(keep, separators=(",", ":")).encode(), 6),
                      ContentType="application/json")
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": doc["as_of"],
                             "symbols": len(closes), "notes": notes, "signals": len(doc["events"]),
                             "elapsed_seconds": doc["elapsed_seconds"]})
    return {"ok": True, "as_of": doc["as_of"], "reading": doc["reading"], "verdict": doc["verdict"],
            "symbols": len(closes), "notes": notes, "group_notes": gnotes,
            "groups": [{k: o.get(k) for k in ("id", "reading", "edge", "record", "seconds")} for o in (groups_index or {}).get("groups", [])],
            "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event)
