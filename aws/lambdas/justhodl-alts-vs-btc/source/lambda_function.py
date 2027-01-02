"""justhodl-alts-vs-btc 1.0.1 - which altcoins beat bitcoin, how many, and every ratio around it.

Khalid, 2026-12-22: "Look at where altvsbtc.com gets their crypto data from and lets get our crypto data from the same source and i
should have all the crypto data in my system that altvsbtc.com have."  That site ranks coins from CoinMarketCap's daily snapshots;
this engine reads the same snapshots with the free CoinMarketCap key already in the system and does its own arithmetic.

  SOURCES  CoinMarketCap: the provider bank's daily listing of 5,000 coins, and once, the past year's daily ranked listings
             (the free plan reaches back 12 months; kept in the private bank, so the year never has to be bought again)
           Coin Metrics community data (CC BY-NC 4.0): daily prices and market values before that, since 2014
           DefiLlama stablecoin supply (kept by crypto-history-bank); blockchain.com hash rate; FRED; the system's own closes bank;
           ISM manufacturing index from the FMP economic calendar, on its release dates
  WRITES   data/alts-vs-btc.json            today: breadth, gauges, dominance, macro ratios
           data/alts-vs-btc/board.json      1,000 coins against bitcoin over seven windows
           data/alts-vs-btc/history.json    every series, daily
           data/alts-vs-btc/ratios.json     300 largest coins priced in bitcoin, weekly
           data/warm/alts-vs-btc/series.json.gz   the same series for search and charts (provider "altsbtc")
           data/warm/alts-vs-btc/cryptocap.json.gz   long history behind OTHERS, OTHERS.D, TOTALES and TOTAL3 on the main chart
           alts-vs-btc-bank/v1/             private: listings by month, coin list, ISM
  Runs once a day, starts nothing, logs no signal.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from array import array
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import avb_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE, VERSION = "justhodl-alts-vs-btc", "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
CM, CMC = "data/warm/coinmetrics/a/", "data/warm/provider-bank/cmc/"
CLOSES = ("asset-performance-bank/v2/", "asset-performance-bank/")
PRIV = "alts-vs-btc-bank/v1/"
DOC, ROOT, LIB = "data/alts-vs-btc.json", "data/alts-vs-btc/", "data/warm/alts-vs-btc/series.json.gz"
CAP = "data/warm/alts-vs-btc/cryptocap.json.gz"
UA = "Mozilla/5.0 (compatible; JustHodl-research/1.0)"
CAL0, START, MACRO0 = "2014-01-01", "2017-01-01", "1990-01-01"
KEEP_CREDITS, PER_DAY = 3000, 1000
FRED_IDS = ("DGS10", "DGS2", "DFF", "WALCL", "M2SL", "WTREGEN", "RRPONTSYD")
SYMS = ("^GSPC", "^IXIC", "^NDX", "^RUT", "GCUSD", "SIUSD", "HGUSD", "BZUSD", "CLUSD", "XLY", "XLP", "NVDA", "DX-Y.NYB")
THEMES = (("memes", "Memes"), ("layer-1", "Layer 1"), ("layer-2", "Layer 2"), ("defi", "DeFi"), ("ai-big-data", "AI"),
          ("gaming", "Gaming"), ("depin", "DePIN"), ("real-world-assets", "Real world assets"), ("privacy", "Privacy"),
          ("centralized-exchange", "Exchange coins"), ("smart-contracts", "Smart contracts"), ("payments", "Payments"),
          ("storage", "Storage"), ("oracles", "Oracles"), ("interoperability", "Interoperability"), ("collectibles-nfts", "NFTs"))
_s3 = [None]


def s3():
    if _s3[0] is None:
        import boto3
        from botocore.config import Config
        _s3[0] = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))
    return _s3[0]


def jget(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def clean(o):
    if isinstance(o, float):
        return o if B.fin(o) else None
    if isinstance(o, dict):
        return {k: clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, array)):
        return [clean(v) for v in o]
    return o


def jput(key, obj, age=1800):
    body = json.dumps(clean(obj), separators=(",", ":"), allow_nan=False).encode()
    kw = {"ContentType": "application/json", "CacheControl": "public, max-age=%d" % age}
    if key.endswith(".gz"):
        body, kw = gzip.compress(body, 6), {"ContentType": "application/gzip", "CacheControl": "no-cache"}
    s3().put_object(Bucket=BUCKET, Key=key, Body=body, **kw)
    return len(body)


def keys_under(prefix):
    out, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        p = s3().list_objects_v2(**kw)
        out += [o["Key"] for o in p.get("Contents", [])]
        if not p.get("IsTruncated"):
            return out
        tok = p["NextContinuationToken"]


def http(url, headers=None, timeout=45, tries=3):
    last = "no answer"
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers=dict({"User-Agent": UA, "Accept": "application/json"}, **(headers or {})))
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        time.sleep(4 * (k + 1))
    raise RuntimeError("%s %s" % (url.split("?")[0], last))          # never the query: it can carry a key


def secret(names, path):
    from managed_secret import managed_secret
    return managed_secret(names, (path,))


# ------------------------------------------------------------------------------------------------ CoinMarketCap listings
def compact_listing(rows, limit=PER_DAY):
    """[[id, price, market value, volume]] of the largest coins, and what the coin list needs to know about each."""
    out, names = [], {}
    for c in rows or []:
        q = (c.get("quote") or {}).get("USD") or {}
        px, mc = q.get("price"), q.get("market_cap")
        if not c.get("id") or not isinstance(px, (int, float)) or not isinstance(mc, (int, float)) or px <= 0 or mc <= 0:
            continue
        out.append([c["id"], B.rnd(px, 7), B.rnd(mc, 7), B.rnd(q.get("volume_24h") or 0, 4)])
        names[str(c["id"])] = [c.get("symbol"), c.get("name"), (c.get("date_added") or "")[:10],
                               B.kind_of(c.get("symbol"), c.get("name"), [t if isinstance(t, str) else t.get("slug") for t in c.get("tags") or []])]
    out.sort(key=lambda r: -r[2])
    out = out[:limit]
    keep = {str(r[0]) for r in out}
    return out, {k: v for k, v in names.items() if k in keep}


def listings(event, notes, budget_end):
    """{day: rows} for every day kept, plus {id: [symbol, name, added, kind]}; asks CoinMarketCap only for days of the past
    year that no file holds (all of them the first time, none after)."""
    bank = {}
    files = [k for k in keys_under(PRIV + "cmc/") if re.search(r"/\d{4}-\d{2}\.json\.gz$", k)]
    with ThreadPoolExecutor(8) as ex:
        for k, d in zip(files, ex.map(jget, files)):
            bank[k[-15:-8]] = d or {}
    names = jget(PRIV + "names.json.gz") or {}
    have = {d for m in bank.values() for d in m}
    dirty = set()

    def add(day, rows):
        out, nm = compact_listing(rows)
        if len(out) < 90:
            return
        bank.setdefault(day[:7], {})[day] = out
        names.update({k: v for k, v in nm.items()})
        dirty.add(day[:7])
        have.add(day)
    daily = [k for k in keys_under(CMC + "listings-latest/daily/") if re.search(r"/\d{4}-\d{2}-\d{2}\.json\.gz$", k)]
    newest = max((k[-18:-8] for k in daily), default=None)
    latest = None
    for k in sorted(daily):
        day = k[-18:-8]
        if day in have and day != newest:
            continue
        d = jget(k)
        rows = d.get("data") if isinstance(d, dict) else d
        if day == newest:
            latest = rows
        if day not in have:
            add(day, rows)
    cap = int(event.get("backfill", 30))
    today = datetime.now(timezone.utc).date()
    miss = [(today - timedelta(days=i)).isoformat() for i in range(1, 366)]
    miss = [d for d in miss if d not in have and d != newest][:cap] if cap else []
    if miss:
        key = secret(("CMC_KEY", "CMC_API_KEY", "COINMARKETCAP_API_KEY"), "/justhodl/cmc/api-key")
        hd = {"X-CMC_PRO_API_KEY": key or ""}
        left, got = 0, 0
        try:
            left = http("https://pro-api.coinmarketcap.com/v1/key/info", hd)["data"]["usage"]["current_month"]["credits_left"]
        except Exception as e:  # noqa: BLE001
            notes.append("CoinMarketCap credits not read: %s" % str(e)[:80])
        for d in sorted(miss):                                     # oldest first: those leave the free year first
            if left - PER_DAY // 100 < KEEP_CREDITS or time.time() > budget_end:
                notes.append("CoinMarketCap history stopped at %s (%d credits left)" % (d, left))
                break
            t = time.time()
            try:
                j = http("https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/historical?date=%s&limit=%d&convert=USD" % (d, PER_DAY), hd)
                add(d, j.get("data"))
                left -= (j.get("status") or {}).get("credit_count") or PER_DAY // 100
                got += 1
            except Exception as e:  # noqa: BLE001
                notes.append("CoinMarketCap %s: %s" % (d, str(e)[-60:]))
                if "HTTP 4" in str(e) and d > (today - timedelta(days=362)).isoformat():
                    break                                          # the very oldest days may already be outside the free year
            time.sleep(max(0, 1.3 - (time.time() - t)))            # 50 calls a minute at most
        notes.append("CoinMarketCap history: %d days read, %d credits left this month" % (got, left))
    if not event.get("dry"):
        for m in sorted(dirty):
            jput(PRIV + "cmc/%s.json.gz" % m, bank[m])
        if dirty:
            jput(PRIV + "names.json.gz", names)
    return {d: r for m in bank.values() for d, r in m.items()}, names, latest or [], newest


# ------------------------------------------------------------------------------------------------ Coin Metrics
def coin_metrics():
    ks = [k for k in keys_under(CM) if k.endswith(".json.gz")]

    def one(k):
        m = (jget(k) or {}).get("m") or {}
        return k[len(CM):-8], m.get("PriceUSD") or [], m.get("CapMrktCurUSD") or [], m.get("CapMrktEstUSD") or []
    with ThreadPoolExecutor(32) as ex:
        for a, p, c, e in ex.map(one, ks):
            if len(p) >= 60:
                yield a, p, c, e


def assemble(notes, snaps, names):
    """One daily price and market value per coin: CoinMarketCap wherever a listing exists, Coin Metrics before that.
    Coin Metrics' own record counts coins the issuer still holds back, so its circulating estimate is used where it has one
    (since June 2019) and the older record is scaled to it, then to CoinMarketCap's first common days."""
    raw = {}
    for a, p, c, e in coin_metrics():
        raw[a] = (p, c, e)
    cal = B.days_between(CAL0, max(max(snaps), raw["btc"][0][-1][0][:10]))
    idx, n = {d: i for i, d in enumerate(cal)}, len(cal)
    groups = {}
    for a, (p, c, e) in raw.items():
        base = a.split("_")[0]
        px = B.on_cal(p, idx, n)
        mc = B.on_cal(c or e, idx, n) if c or e else array("d", [B.NAN] * n)
        if c and e:
            mc = array("d", B.join_caps(mc, B.on_cal(e, idx, n)))
        g = groups.setdefault(base, {})
        g[a] = (px, mc)
    cm = {}
    for base, g in groups.items():                                 # a coin and its bridged copies: the main record first
        order = sorted(g, key=lambda a: (a != base, a))
        px, mc = array("d", g[order[0]][0]), array("d", g[order[0]][1])
        for a in order[1:]:
            p2, m2 = g[a]
            for i in range(n):
                if px[i] != px[i]:
                    px[i] = p2[i]
                if mc[i] != mc[i]:
                    mc[i] = m2[i]
        cm[base] = (px, mc)
    del raw, groups
    s_px, s_mc, odd = {}, {}, set()
    for d, rows in snaps.items():
        i = idx.get(d)
        cap = next((r[2] for r in rows if r[0] == 1), None)
        if i is None or not cap:
            continue
        for cid, px, mc, vol in rows:
            if cid != 1 and names.get(str(cid), ["", "", "", "alt"])[3] == "alt" and B.bogus(mc, vol or 0, cap):
                odd.add(names.get(str(cid), ["?"])[0])
                continue
            s_px.setdefault(cid, {})[i] = px
            s_mc.setdefault(cid, {})[i] = mc
    coins, used, scaled = {}, set(), 0
    first_snap = min(idx[d] for d in snaps if d in idx)
    btc, eth = cm["btc"][0], cm["eth"][0]
    refs, copies = [cm[k][0] for k in ("btc", "eth", "sol", "bnb") if k in cm], []
    originals = {1, 1027, 5426, 1839}                              # bitcoin, ether, Solana and BNB copy nobody
    by_sym = {}
    for cid in s_px:
        by_sym.setdefault(str(names.get(str(cid), ["?"])[0]).lower(), []).append(cid)
    for sym, ids in by_sym.items():
        for cid in sorted(ids, key=lambda c: -max(s_mc[c].values())):
            nm = names.get(str(cid)) or [sym, sym, "", "alt"]
            px, mc = array("d", [B.NAN] * n), array("d", [B.NAN] * n)
            c = cm.get(sym)
            hit = sym in cm and sym not in used and B.match(
                sym, dict(list(sorted(s_px[cid].items()))[:120]), [(sym, {i: c[0][i] for i in s_px[cid] if c[0][i] == c[0][i]})])
            if hit:
                used.add(sym)
                r = [s_mc[cid][i] / c[1][i] for i in sorted(s_mc[cid]) if c[1][i] == c[1][i] and c[1][i] > 0][:30]
                f = min(1.5, B.median(r)) if r else B.NAN
                scaled += bool(r)
                for i in range(n):
                    px[i] = c[0][i]
                    if f == f and i < first_snap + 1 and c[1][i] == c[1][i]:
                        mc[i] = c[1][i] * f
            for i, v in s_px[cid].items():
                px[i], mc[i] = v, s_mc[cid][i]
            for a in (px, mc):                                     # a listing missed for up to three days
                for i in range(max(1, first_snap), n):
                    if a[i] != a[i] and a[i - 1] == a[i - 1] and i - 1 in s_px[cid]:
                        a[i] = a[i - 1]
            kind = nm[3]
            if kind == "alt" and cid not in originals:                      # a staked or wrapped copy moves with what it copies
                k0 = max(0, n - 400)
                if any(B.pegged(px[k0:], r[k0:]) for r in refs):
                    kind = "copy"
                    copies.append(nm[0])
                elif B.kind_by_price(sym, px[k0:], [B.NAN] * (n - k0), [B.NAN] * (n - k0)) == "stable":
                    kind = "stable"
            coins["cmc:%s" % cid] = {"kind": kind, "px": px, "mc": mc, "added": nm[2], "sym": nm[0], "cm": sym if hit else None}
    old = 0
    for sym, (px, mc) in cm.items():                               # coins CoinMarketCap's top 1,000 no longer holds
        if sym in used:
            continue
        for i in range(first_snap, n):
            mc[i] = B.NAN                                          # inside the listing year only listed coins are ranked
        coins["cm:" + sym] = {"kind": B.kind_by_price(sym, px, btc, eth), "px": px, "mc": mc, "added": "", "sym": sym.upper(), "cm": sym}
        old += 1
    notes.append("coins: %d listed by CoinMarketCap in the past year (%d joined to Coin Metrics, %d market values scaled), %d older ones "
                 "from Coin Metrics alone" % (len(s_px), len(used), scaled, old))
    notes.append("left out as copies by their price: %s; listing values nobody trades at: %s" % (", ".join(copies[:40]) or "none", ", ".join(sorted(odd)[:40]) or "none"))
    return cal, coins, cal[first_snap]


# ------------------------------------------------------------------------------------------------ market totals and macro
def totals():
    days = {}

    def take(day, q):
        usd = (q.get("quote") or {}).get("USD") or {}
        row = days.setdefault(day, {})
        for k, v in (("total", usd.get("total_market_cap")), ("btc_d", q.get("btc_dominance")), ("eth_d", q.get("eth_dominance")),
                     ("stable", usd.get("stablecoin_market_cap", q.get("stablecoin_market_cap")))):
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                row[k] = float(v)
    doc = jget(CMC + "global-metrics-historical/latest.json.gz") or {}
    for q in (doc.get("data") or {}).get("quotes") or []:
        if len(str(q.get("timestamp") or "")) >= 10:
            take(B.stamp_day(q["timestamp"]), q)
    ks = [k for k in keys_under(CMC + "global-metrics/daily/") if k.endswith(".json.gz")]
    with ThreadPoolExecutor(16) as ex:
        for k, d in zip(ks, ex.map(jget, ks)):
            q = (d or {}).get("data")
            if isinstance(q, dict):
                take(k[-18:-8], q)
    return days


def fred(sid, key):
    j = http("https://api.stlouisfed.org/fred/series/observations?series_id=%s&api_key=%s&file_type=json&observation_start=%s" % (
        sid, key, MACRO0))
    return [[o["date"], float(o["value"])] for o in j.get("observations") or [] if o.get("value") not in (None, "", ".")]


def ism(event, notes):
    """[[release day, index, month it describes]] from the FMP economic calendar, kept and topped up."""
    kept = {r[0]: r for r in jget(PRIV + "ism.json.gz") or []}
    key = secret(("FMP_KEY", "FMP_API_KEY"), "/justhodl/fmp/api-key")
    today = datetime.now(timezone.utc).date()
    a = date(2013, 1, 1) if len(kept) < 24 else today - timedelta(days=75)
    spans = []
    while a <= today:
        b = min(today, a + timedelta(days=89))
        spans.append((a.isoformat(), b.isoformat()))
        a = b + timedelta(days=1)

    def one(ab):
        j = http("https://financialmodelingprep.com/stable/economic-calendar?from=%s&to=%s&apikey=%s" % (ab[0], ab[1], key))
        return [x for x in j if isinstance(x, dict) and x.get("country") == "US" and re.match(r"ISM Manufacturing PMI\b", str(x.get("event")))
                and isinstance(x.get("actual"), (int, float))]
    before = len(kept)
    with ThreadPoolExecutor(4) as ex:
        for f in [ex.submit(one, s) for s in spans]:
            try:
                for x in f.result():
                    d = str(x["date"])[:10]
                    ref = (date.fromisoformat(d[:8] + "01") - timedelta(days=1)).isoformat()[:7]
                    if 25 < x["actual"] < 80:
                        kept[d] = [d, x["actual"], ref]
            except Exception as e:  # noqa: BLE001
                notes.append("ISM: %s" % str(e)[:80])
    rows = [kept[d] for d in sorted(kept)]
    if len(rows) != before and rows and not event.get("dry"):
        jput(PRIV + "ism.json.gz", rows)
    return rows


def closes(notes):
    out = {}
    for s in SYMS:
        for root in CLOSES:
            d = jget(root + urllib.parse.quote(s, safe="") + ".json.gz")
            if d and d.get("rows"):
                out[s] = [[r[0], r[1]] for r in d["rows"] if r[1]]
                break
        else:
            notes.append("no closes for %s" % s)
            out[s] = []
    return out


def llama_stables():
    for s in (jget("data/warm/defillama/series.json.gz") or {}).get("series") or []:
        if s.get("id") == "stablecoins.total":
            return s["obs"]
    return []


# ------------------------------------------------------------------------------------------------ the run
def meta_of(latest, names, ids):
    """What today's board shows for each listed coin, from CoinMarketCap's newest listing."""
    out = {}
    for c in latest:
        k = "cmc:%s" % c.get("id")
        if k not in ids:
            continue
        q = (c.get("quote") or {}).get("USD") or {}
        tags = [t if isinstance(t, str) else t.get("slug") for t in c.get("tags") or []]
        chg = {w: q.get(f) for w, f in (("1d", "percent_change_24h"), ("7d", "percent_change_7d"), ("30d", "percent_change_30d"),
                                        ("90d", "percent_change_90d")) if isinstance(q.get(f), (int, float))}
        out[k] = {"sym": c.get("symbol"), "name": c.get("name"), "rank": c.get("cmc_rank"), "price": q.get("price"), "mc": q.get("market_cap"),
                  "vol": q.get("volume_24h"), "dex": q.get("dex_volume_24h"), "supply": c.get("circulating_supply"), "max": c.get("max_supply"),
                  "total": c.get("total_supply"), "added": c.get("date_added"), "pairs": c.get("num_market_pairs"), "chg": chg,
                  "theme": next((n for t, n in THEMES if t in tags), None)}
    return out


def run(event=None):
    event = event or {}
    t0, notes = time.time(), []
    snaps, names, latest, newest = listings(event, notes, t0 + float(event.get("budget", 480)))
    if event.get("bank_only"):
        return {"days": len(snaps), "from": min(snaps), "to": max(snaps), "notes": notes}
    tm = {"listings": round(time.time() - t0, 1)}
    cal, coins, listed_from = assemble(notes, snaps, names)
    tm["coins"] = round(time.time() - t0, 1)
    idx = {d: i for i, d in enumerate(cal)}
    i0, n = idx[START], len(cal)
    pad = [B.NAN] * i0
    br, a50, top_now = B.breadth(cal, coins, i0)
    tm["breadth"] = round(time.time() - t0, 1)
    dom = {k: pad + v for k, v in B.dominance(cal, coins, i0).items()}
    ew, ewb = (pad + v for v in B.equal_weight(cal, coins, i0))
    tm["dominance"] = round(time.time() - t0, 1)
    tot = totals()
    trow = sorted((d, r) for d, r in tot.items() if r.get("total"))

    def tcol(k, fn=lambda r, v: v):
        return B.carry([[d, fn(r, r[k])] for d, r in trow if r.get(k)], cal)
    total, btc_d, eth_d = tcol("total"), tcol("btc_d"), tcol("eth_d")
    key = secret(("FRED_API_KEY", "FRED_KEY"), "/justhodl/fred/api-key")
    fr = {}
    for sid in FRED_IDS:
        try:
            fr[sid] = fred(sid, key)
        except Exception as e:  # noqa: BLE001
            notes.append("FRED %s: %s" % (sid, str(e)[-40:]))
            fr[sid] = []
    px, pmi_rows, stab = closes(notes), ism(event, notes), llama_stables()
    long_cal = [d for d in B.days_between(MACRO0, cal[-1])]
    off = long_cal.index(cal[0])
    L = {s: B.carry(r, long_cal) if r else [B.NAN] * len(long_cal) for s, r in list(px.items()) + list(fr.items())}
    C = {k: v[off:] for k, v in L.items()}
    pmi = B.carry([[r[0], r[1]] for r in pmi_rows], cal) if pmi_rows else [B.NAN] * n
    btc, eth = coins["cmc:1"], coins["cmc:1027"]
    eth_d = [a if B.fin(a) else m / t * 100 if B.fin(m) and B.fin(t) else B.NAN for a, m, t in zip(eth_d, eth["mc"], total)]   # CoinMarketCap's own share starts Oct 2020
    ethbtc = B.div(eth["px"], btc["px"])
    others = [t - x if B.fin(t) and B.fin(x) and t > x else B.NAN for t, x in zip(total, dom["top10"])]
    oth_d = B.div(others, total, 100)
    mine = [sum(v) if v else B.NAN for v in ([c["mc"][i] for c in coins.values() if c["kind"] == "stable" and c["mc"][i] == c["mc"][i]] for i in range(n))]
    stab_c = [max([x for x in (a, b) if B.fin(x)] or [B.NAN]) for a, b in zip(B.carry(stab, cal) if stab else [B.NAN] * n, mine)]
    totales = [t - s if B.fin(t) and B.fin(s) else B.NAN for t, s in zip(total, stab_c)]

    def coin_d(sym):
        c = next((c for k, c in coins.items() if c["sym"] == sym and k in ("cmc:825", "cmc:3408")), None)
        return B.div(c["mc"], total, 100) if c else [B.NAN] * n
    mix = [o / ((s + q + g) / 3) if all(B.fin(x) for x in (o, s, q, g)) else B.NAN
           for o, s, q, g in zip(oth_d, C["^GSPC"], C["^IXIC"], C["GCUSD"])]
    alt_dom = B.div(oth_d, btc_d)
    risk = B.risk_gauge(oth_d, btc_d, pmi, C["BZUSD"], C["GCUSD"], ethbtc, C["HGUSD"], C["SIUSD"])
    ras, mp = pad + br["1y"][100]["b"], pad + br["1y"][100]["m"]
    asm, asm_parts = B.super_metric(cal, {
        "Breadth, 1 year": (30, ras), "Median coin, 1 year": (30, mp), "Altcoin dominance": (30, alt_dom), "Others / market mix": (30, mix),
        "Others / S&P 500": (30, B.div(oth_d, C["^GSPC"])), "Others / Nasdaq 100": (1.5, B.div(oth_d, C["^NDX"])),
        "Others / gold": (3, B.div(oth_d, C["GCUSD"])), "ISM manufacturing": (30, pmi)})
    asm_daily = B.carry(asm, cal) if asm else [B.NAN] * n
    netliq = [w / 1000 - t / 1000 - r if B.fin(w) and B.fin(t) and B.fin(r) else B.NAN for w, t, r in zip(L["WALCL"], L["WTREGEN"], L["RRPONTSYD"])]
    hash_doc = None
    try:
        got = {}
        for span in ("all", "60days"):                             # the long record can end two weeks early
            h = http("https://api.blockchain.info/charts/hash-rate?timespan=%s&format=json&sampled=false" % span)
            got.update({datetime.fromtimestamp(v["x"], timezone.utc).strftime("%Y-%m-%d"): v["y"] for v in h.get("values") or [] if v.get("y")})
        hr = [[d, got[d]] for d in sorted(got)]
        hd, rib, buys = B.hash_ribbons(hr, {d: btc["px"][i] for d, i in idx.items() if btc["px"][i] == btc["px"][i]})
        full = B.days_between(hd[0], hd[-1])                       # the source skips a few days: hold those at the last value
        hash_doc = {"d": full, "v": B.carry([[a, b] for a, b in zip(hd, rib) if B.fin(b)], full), "rate": B.carry(hr, full), "buys": buys}
    except Exception as e:  # noqa: BLE001
        notes.append("hash rate: %s" % str(e)[:80])
    tm["macro"] = round(time.time() - t0, 1)

    S = {}                                                         # id -> (name, unit, group, start day, values, change in %?)

    def put(sid, name, unit, group, v, pct, days=cal):
        q = next((i for i, x in enumerate(v) if B.fin(x)), None)
        if q is not None:
            S[sid] = {"name": name, "unit": unit, "g": group, "from": days[q], "v": v[q:], "pct": pct}
    wn = {"1d": "1 day", "7d": "7 days", "30d": "30 days", "90d": "90 days", "180d": "180 days", "ytd": "this year", "1y": "1 year"}
    for w, _ in B.WINDOWS:
        for s in B.SIZES:
            if s != 100 and w not in ("90d", "1y"):
                continue
            put("breadth.%s.%d" % (w, s), "Altcoins beating bitcoin over %s, top %d" % (wn[w], s), "%", "breadth", pad + br[w][s]["b"], False)
            put("median.%s.%d" % (w, s), "Median altcoin against bitcoin over %s, top %d" % (wn[w], s), "%", "breadth", pad + br[w][s]["m"], False)
    put("above50", "Altcoins above their 50-day average against bitcoin, top 100", "%", "breadth", pad + a50, False)
    put("ew.usd", "Equal-weight basket of the 100 largest altcoins (Jan 2017 = 100)", "index", "breadth", ew, True)
    put("ew.btc", "Equal-weight altcoin basket divided by bitcoin (Jan 2017 = 100)", "index", "breadth", ewb, True)
    put("asm", "Altcoin super metric (0 to 100)", "pts", "gauges", asm_daily, False)
    put("risk", "Altcoin risk gauge", "pts", "gauges", risk, False)
    put("risk.ema50", "Altcoin risk gauge, 50-day average", "pts", "gauges", B.ema(risk, 50), False)
    for sid, nm, v in (("total", "Total crypto market value", total), ("total2", "Crypto market value without bitcoin", [t * (1 - b / 100) if B.fin(t) and B.fin(b) else B.NAN for t, b in zip(total, btc_d)]),
                       ("total3", "Crypto market value without bitcoin and ether", [t * (1 - (b + e) / 100) if B.fin(t) and B.fin(b) and B.fin(e) else B.NAN for t, b, e in zip(total, btc_d, eth_d)]),
                       ("others", "Crypto market value without the 10 largest coins", others), ("totales", "Crypto market value without stablecoins", totales),
                       ("stable", "Stablecoin market value", stab_c)):
        put(sid, nm, "$", "totals", v, True)
    put("btc.d", "Bitcoin dominance", "%", "dominance", btc_d, False)
    put("eth.d", "Ether dominance", "%", "dominance", eth_d, False)
    put("others.d", "Share of coins outside the 10 largest", "%", "dominance", oth_d, False)
    put("stable.d", "Stablecoin dominance", "%", "dominance", B.div(stab_c, total, 100), False)
    put("usdt.d", "Tether dominance", "%", "dominance", coin_d("USDT"), False)
    put("usdc.d", "USD Coin dominance", "%", "dominance", coin_d("USDC"), False)
    for k in B.DOM_N:
        put("btc.d%d" % k, "Bitcoin share of the %d largest coins" % k, "%", "dominance", dom["d%d" % k], False)
        put("btc.d%d.es" % k, "Bitcoin share of the %d largest coins, stablecoins left out" % k, "%", "dominance", dom["d%des" % k], False)
    for c, a, z in B.COHORTS:
        put("btc.c" + c, "Bitcoin against coins listed in the %s halving cycle" % c, "%", "dominance", dom["c" + c], False)
    put("ethbtc", "Ether priced in bitcoin", "ratio", "ratios", ethbtc, True)
    put("altdom", "Altcoin dominance: others / bitcoin", "ratio", "ratios", alt_dom, True)
    for sid, nm, a, b, k in (("others.spx", "Others share / S&P 500", oth_d, C["^GSPC"], 1e4), ("others.ndx", "Others share / Nasdaq 100", oth_d, C["^NDX"], 1e4),
                             ("others.gold", "Others share / gold", oth_d, C["GCUSD"], 1e4), ("btc.spx", "Bitcoin / S&P 500", btc["px"], C["^GSPC"], 1),
                             ("btc.gold", "Bitcoin / gold, in ounces", btc["px"], C["GCUSD"], 1), ("totales.nvda", "Crypto without stablecoins / Nvidia price", totales, C["NVDA"], 1e-9)):
        put(sid, nm, "ratio", "ratios", B.div(a, b, k), True)
    put("others.mix", "Others share / average of S&P 500, Nasdaq and gold", "ratio", "ratios", [x * 1e4 for x in mix], True)
    for sid, nm, a, b, k in (("rut.spx", "Russell 2000 / S&P 500", "^RUT", "^GSPC", 1), ("rut.ndx", "Russell 2000 / Nasdaq 100", "^RUT", "^NDX", 1),
                             ("xly.xlp", "Consumer discretionary / staples", "XLY", "XLP", 1), ("copper.gold", "Copper / gold", "HGUSD", "GCUSD", 1e4),
                             ("oil.silver", "Brent oil / silver", "BZUSD", "SIUSD", 1), ("oil.gold", "Brent oil / gold", "BZUSD", "GCUSD", 1e3),
                             ("rut.gold", "Russell 2000 / gold", "^RUT", "GCUSD", 1)):
        put(sid, nm, "ratio", "macro", B.div(L[a], L[b], k), True, long_cal)
    put("pmi", "ISM manufacturing index, on release dates", "pts", "macro", pmi, False)
    for sid, nm, u, v, p in (("dxy", "US dollar index", "index", L["DX-Y.NYB"], True), ("wti", "WTI crude oil", "$", L["CLUSD"], True), ("brent", "Brent crude oil", "$", L["BZUSD"], True),
                             ("us10y", "US 10-year yield", "%", L["DGS10"], False), ("us2y", "US 2-year yield", "%", L["DGS2"], False),
                             ("t10y2y", "US 10-year less 2-year yield", "%", [a - b if B.fin(a) and B.fin(b) else B.NAN for a, b in zip(L["DGS10"], L["DGS2"])], False),
                             ("fedfunds", "Fed funds rate", "%", L["DFF"], False), ("walcl", "Fed balance sheet", "$bn", [x / 1000 for x in L["WALCL"]], True),
                             ("netliq", "Net liquidity: Fed assets less Treasury cash and reverse repo", "$bn", netliq, True), ("m2", "US M2 money", "$bn", L["M2SL"], True)):
        put(sid, nm, u, "macro", v, p, long_cal)
    if hash_doc:
        put("hash.ribbon", "Hash ribbons: 30-day hash rate against 60-day", "%", "gauges", hash_doc["v"], False, hash_doc["d"])
        put("hash.rate", "Bitcoin hash rate", "TH/s", "gauges", hash_doc["rate"], True, hash_doc["d"])

    summ = {}
    for sid, s in S.items():
        a = date.fromisoformat(s["from"])
        ds = [(a + timedelta(days=q)).isoformat() for q in range(len(s["v"]))] if not sid.startswith("hash") else hash_doc["d"][-len(s["v"]):]
        r = B.summary_row(sid, s["name"], s["unit"], ds, s["v"], s["pct"])
        if r:
            r["g"] = s["g"]
            summ[sid] = r
        s["_d"] = ds
    ids = {k for k in coins if k.startswith("cmc:")}
    meta = meta_of(latest, names, ids)
    rows = B.board(cal, coins, meta)
    i = len(br["1y"][100]["b"]) - 1
    table = [{"w": w, "label": wn[w], "sizes": {str(s): [B.rnd(br[w][s]["b"][i], 4), B.rnd(br[w][s]["m"][i], 5), br[w][s]["n"][i]] for s in B.SIZES}}
             for w, _ in B.WINDOWS]
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    as_of = cal[-1]
    y = summ.get("breadth.1y.100") or {}
    read = "%s of the 100 largest altcoins beat bitcoin over the past year and the middle coin is %s%% against it; over 30 days %s beat it." % (
        round(y.get("v") or 0), "%+.0f" % ((summ.get("median.1y.100") or {}).get("v") or 0), round((summ.get("breadth.30d.100") or {}).get("v") or 0))
    tm["all"] = round(time.time() - t0, 1)
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": as_of, "listing_day": newest, "read": read, "breadth": table,
           "summary": summ, "asm_parts": asm_parts, "hash_buys": (hash_doc or {}).get("buys", [])[-12:], "listed_from": listed_from,
           "coverage": {"coins": len(rows), "coins_in_history": len(coins), "listing_days": len(snaps), "basket_by_year": coverage(cal, br, i0), "notes": notes, "seconds": tm},
           "credits": ["CoinMarketCap daily listings and market totals", "Coin Metrics community data (CC BY-NC 4.0)", "DefiLlama stablecoins",
                       "blockchain.com hash rate", "FRED, Federal Reserve Bank of St. Louis", "ISM manufacturing index via FMP economic calendar"],
           "method": B.METHOD}
    hist = {"as_of": as_of, "generated_at": generated, "s": {}}
    for sid, s in S.items():
        keep = thin(s["_d"], s["v"])
        hist["s"][sid] = {"n": s["name"], "u": s["unit"], "g": s["g"], "pct": s["pct"], "w": keep[0], "d0": keep[1], "d": keep[2]}
    lib = {"provider": "altsbtc", "source": "JustHodl arithmetic on CoinMarketCap, Coin Metrics, DefiLlama, FRED and exchange closes",
           "link": "https://justhodl.ai/alts-vs-btc.html", "generated_at": generated,
           "series": [{"id": sid, "name": s["name"], "unit": s["unit"], "freq": "D", "cat": s["g"], "cat_name": {
               "breadth": "Altcoin breadth", "gauges": "Gauges", "totals": "Market value", "dominance": "Dominance", "ratios": "Crypto ratios", "macro": "Macro ratios"}[s["g"]],
               "obs": [[d, B.rnd(v, 7)] for d, v in zip(s["_d"], s["v"]) if B.fin(v)]} for sid, s in S.items()]}
    cap = {k: [[d, B.rnd(v, 7)] for d, v in zip(S[s]["_d"], S[s]["v"]) if B.fin(v) and d >= "2017-01-01"] for k, s in (
        ("others", "others"), ("others_d", "others.d"), ("total_es", "totales"), ("stable_d", "stable.d"), ("total3", "total3")) if s in S}
    ratios = weekly_ratios(cal, coins, rows[:300], i0)
    out = {DOC: doc, ROOT + "board.json": {"as_of": as_of, "listing_day": newest, "generated_at": generated, "windows": [w for w, _ in B.WINDOWS], "rows": rows},
           ROOT + "history.json": hist, ROOT + "ratios.json": dict(ratios, as_of=as_of), LIB: lib,
           CAP: {"generated_at": generated, "note": "longer history for the TradingView CRYPTOCAP names the chart search answers", "days": cap}}
    if event.get("dry"):
        return out
    sizes = {k: jput(k, v) for k, v in out.items()}
    jput(PRIV + "_state.json", {"at": generated, "as_of": as_of, "version": VERSION, "notes": notes, "seconds": tm, "sizes": sizes})
    return {"ok": True, "as_of": as_of, "read": read, "coins": len(rows), "series": len(S), "notes": notes, "seconds": tm, "sizes": sizes}


def coverage(cal, br, i0):
    """How many coins the one-year top-100 count could really use, by year (it is thin before 2019)."""
    out = {}
    for q, c in enumerate(br["1y"][100]["n"]):
        out[cal[i0 + q][:4]] = c
    return out


def thin(ds, v, daily_from="2023-01-01"):
    """Weekly points before 2023, every day after: ([[day, value]...], first daily day, [values])."""
    k = next((i for i, d in enumerate(ds) if d >= daily_from), len(ds))
    w = [[ds[i], B.rnd(v[i], 5)] for i in range(k) if B.fin(v[i]) and (date.fromisoformat(ds[i]).weekday() == 6 or i == 0)]
    return w, ds[k] if k < len(ds) else None, [B.rnd(x, 5) for x in v[k:]]


def weekly_ratios(cal, coins, rows, i0):
    btc = coins["cmc:1"]["px"]
    pick = [i for i in range(i0, len(cal)) if date.fromisoformat(cal[i]).weekday() == 6 or i == len(cal) - 1]
    out = {}
    for r in rows:
        px = coins["cmc:%s" % r["id"]]["px"]
        v = [B.rnd(px[i] / btc[i] if r["id"] != "1" else px[i], 4) if px[i] == px[i] and btc[i] == btc[i] else None for i in pick]
        k = next((q for q, x in enumerate(v) if x is not None), None)
        if k is not None:
            out[r["id"]] = [k, v[k:]]
    return {"dates": [cal[i] for i in pick], "note": "each coin priced in bitcoin, Sundays and the newest day; bitcoin itself in dollars", "r": out}


def lambda_handler(event=None, context=None):
    return run(event)
