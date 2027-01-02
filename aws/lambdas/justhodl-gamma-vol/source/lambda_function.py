"""justhodl-gamma-vol - where options dealers have to buy and sell, and the whole volatility surface.

Khalid, 2026-12-17 05:06 UTC, on a list of institutional features that included "dealer gamma, vanna and charm: where
options dealers must buy and sell as price and time move, the key levels (zero-gamma flip, call wall, put wall) for
SPX/SPY, QQQ and big stocks" and "a volatility surface: implied vol by strike and expiry, skew, term structure,
implied vs realised vol and the variance risk premium, VIX term structure": "I like these build all of them".

Free sources only:
  - Yahoo Finance option chains (open interest, bids and asks) for the S&P 500 index, SPY, QQQ, the Nasdaq 100,
    IWM, DIA, the biggest stocks and the main funds; Yahoo daily closes for realised volatility
  - Deribit public option book for bitcoin and ether
  - Cboe's daily index files: VIX since 1990, SKEW since 1990, VVIX, VIX9D/3M/6M/1Y, VIX1D, the S&P 500 since 1975 and
    Cboe's other volatility indexes (Nasdaq 100, Russell 2000, Dow, gold, oil, silver, Treasuries, emerging markets,
    Apple, Amazon, Google, Goldman Sachs, IBM ...)
  - Cboe's VIX futures settlement prices (the futures curve)
  - FRED 3-month Treasury bill rate

Writes data/dealer-gamma.json, data/vol-desk.json, data/vol-desk/history.json, data/dealer-gamma/history.json and
keeps each day's compact chains privately under gamma-vol-bank/ (history for later tests). Every dealer number is an
estimate under the usual convention (dealers long the calls and short the puts the public holds). Asks no paid
provider and no AI, starts nothing.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
from http.cookiejar import CookieJar
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

import gv_build as B

ENGINE = "justhodl-gamma-vol"
VERSION = "1.1.1"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
GAMMA_DOC = "data/dealer-gamma.json"
GAMMA_HIST = "data/dealer-gamma/history.json"
VOL_DOC = "data/vol-desk.json"
VOL_HIST = "data/vol-desk/history.json"
BANK = "gamma-vol-bank/chains/"
UA = "Mozilla/5.0 (compatible; JustHodl.ai research)"
CBOE = "https://cdn.cboe.com/api/global/us_indices/daily_prices/%s_History.csv"
VX_SETTLE = "https://www.cboe.com/us/futures/market_statistics/settlement/csv/"
DERIBIT = "https://www.deribit.com/api/v2/public/"

# key, name, Yahoo symbol, group, Cboe volatility index with a long record (or None)
UNDERLYINGS = [
    ("SPX", "S&P 500 index", "^SPX", "Index", "VIX"),
    ("SPY", "SPDR S&P 500 ETF", "SPY", "Index", "VIX"),
    ("QQQ", "Nasdaq 100 ETF", "QQQ", "Index", "VXN"),
    ("NDX", "Nasdaq 100 index", "^NDX", "Index", "VXN"),
    ("IWM", "Russell 2000 ETF", "IWM", "Index", "RVX"),
    ("DIA", "Dow Jones ETF", "DIA", "Index", "VXD"),
    ("NVDA", "Nvidia", "NVDA", "Stock", None),
    ("AAPL", "Apple", "AAPL", "Stock", "VXAPL"),
    ("MSFT", "Microsoft", "MSFT", "Stock", None),
    ("AMZN", "Amazon", "AMZN", "Stock", "VXAZN"),
    ("GOOGL", "Alphabet", "GOOGL", "Stock", "VXGOG"),
    ("META", "Meta", "META", "Stock", None),
    ("AVGO", "Broadcom", "AVGO", "Stock", None),
    ("TSLA", "Tesla", "TSLA", "Stock", None),
    ("BRK-B", "Berkshire Hathaway", "BRK-B", "Stock", None),
    ("JPM", "JPMorgan", "JPM", "Stock", None),
    ("LLY", "Eli Lilly", "LLY", "Stock", None),
    ("AMD", "AMD", "AMD", "Stock", None),
    ("NFLX", "Netflix", "NFLX", "Stock", None),
    ("PLTR", "Palantir", "PLTR", "Stock", None),
    ("GS", "Goldman Sachs", "GS", "Stock", "VXGS"),
    ("COIN", "Coinbase", "COIN", "Stock", None),
    ("MSTR", "Strategy", "MSTR", "Stock", None),
    ("SMH", "Chip stocks ETF", "SMH", "Fund", None),
    ("XLF", "Financials ETF", "XLF", "Fund", None),
    ("GLD", "Gold ETF", "GLD", "Fund", "GVZ"),
    ("SLV", "Silver ETF", "SLV", "Fund", "VXSLV"),
    ("TLT", "20+ year Treasuries ETF", "TLT", "Fund", "VXTLT"),
    ("HYG", "High-yield bond ETF", "HYG", "Fund", None),
    ("EEM", "Emerging markets ETF", "EEM", "Fund", "VXEEM"),
    ("USO", "Oil ETF", "USO", "Fund", "OVX"),
]
COINS = [("BTC", "Bitcoin", "Crypto"), ("ETH", "Ether", "Crypto")]
INDEX_GRID = 0.10
STOCK_GRID = 0.20

# Cboe volatility indexes: (code, name); the S&P 500's own first
VOL_INDEXES = [
    ("VIX", "S&P 500 (VIX, 30 days)"), ("VIX9D", "S&P 500, 9 days"), ("VIX1D", "S&P 500, 1 day"),
    ("VIX3M", "S&P 500, 3 months"), ("VIX6M", "S&P 500, 6 months"), ("VIX1Y", "S&P 500, 1 year"),
    ("VVIX", "Volatility of VIX (VVIX)"), ("SKEW", "S&P 500 tail risk (SKEW)"),
    ("VXN", "Nasdaq 100"), ("RVX", "Russell 2000"), ("VXD", "Dow Jones"),
    ("VXAPL", "Apple"), ("VXAZN", "Amazon"), ("VXGOG", "Google"), ("VXGS", "Goldman Sachs"), ("VXIBM", "IBM"),
    ("GVZ", "Gold"), ("VXSLV", "Silver"), ("OVX", "Crude oil"), ("VXTLT", "20+ year Treasuries"),
    ("VXEEM", "Emerging markets"), ("VXEWZ", "Brazil"), ("VXFXI", "China large caps"), ("VXGDX", "Gold miners"),
]

_s3 = None


def s3():
    global _s3
    if _s3 is None:
        _s3 = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 4}))
    return _s3


def get_json(key):
    try:
        return json.loads(s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
    except Exception:  # noqa: BLE001
        return None


def put_json(key, obj, cache="max-age=600", gz=False):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    if gz:
        body = gzip.compress(body)
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def http(url, timeout=40, opener=None, headers=None):
    req = urllib.request.Request(url, headers=dict({"User-Agent": UA, "Accept": "*/*"}, **(headers or {})))
    with (opener.open(req, timeout=timeout) if opener else urllib.request.urlopen(req, timeout=timeout)) as r:
        return r.read()


# ---------------------------------------------------------------- Yahoo option chains with a session
class Yahoo:
    def __init__(self, log):
        self.log = log
        self.jar = CookieJar()  # the module-level http() helper shadows the http package name
        self.op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))
        self.crumb = None

    def start(self):
        for attempt in range(4):
            for u in ("https://fc.yahoo.com/", "https://finance.yahoo.com/"):
                try:
                    http(u, timeout=20, opener=self.op)
                except Exception:  # noqa: BLE001
                    pass                      # fc.yahoo.com answers 404 but still sets the session cookie
                if any(True for _ in self.jar):
                    break
            for host in ("query2", "query1"):
                try:
                    c = http("https://%s.finance.yahoo.com/v1/test/getcrumb" % host, timeout=20, opener=self.op).decode().strip()
                    if c and len(c) < 40 and "<" not in c:
                        self.crumb = c
                        return True
                except Exception as e:  # noqa: BLE001
                    self.log("[yahoo] crumb %s: %s" % (host, str(e)[:60]))
            time.sleep(3 * (attempt + 1))
        return False

    def get(self, path):
        last = None
        for attempt in range(4):
            host = "query2" if attempt % 2 == 0 else "query1"
            sep = "&" if "?" in path else "?"
            u = "https://%s.finance.yahoo.com%s%scrumb=%s" % (host, path, sep, urllib.parse.quote(self.crumb or ""))
            try:
                return json.loads(http(u, timeout=30, opener=self.op))
            except urllib.error.HTTPError as e:
                last = e.code
                if e.code in (401, 403) and attempt == 1:
                    self.start()
                time.sleep(1.5 * (attempt + 1))
            except Exception as e:  # noqa: BLE001
                last = str(e)[:60]
                time.sleep(1.0 * (attempt + 1))
        raise RuntimeError("yahoo %s: %s" % (path[:40], last))

    def chain(self, sym, now_ts):
        base = "/v7/finance/options/%s" % urllib.parse.quote(sym)
        j = self.get(base)
        res = ((j.get("optionChain") or {}).get("result") or [None])[0]
        if not res:
            raise RuntimeError("no chain")
        quote = res.get("quote") or {}
        spot = quote.get("regularMarketPrice")
        exps = res.get("expirationDates") or []
        keep = B.pick_expiries(exps, now_ts)
        got = {}
        for blk in res.get("options") or []:
            got[int(blk.get("expirationDate"))] = blk
        rows = []
        for e in keep:
            blk = got.get(e)
            if blk is None:
                time.sleep(0.08)
                jj = self.get(base + "?date=%d" % e)
                rr = ((jj.get("optionChain") or {}).get("result") or [None])[0] or {}
                blk = (rr.get("options") or [None])[0] or {}
            contracts = B.yahoo_contracts(blk.get("calls"), "C") + B.yahoo_contracts(blk.get("puts"), "P")
            if contracts:
                rows.append((e, contracts))
        return {"spot": spot, "time": quote.get("regularMarketTime"), "exps_listed": len(exps), "expiries": rows,
                "currency": quote.get("currency")}

    def closes(self, sym, days=400):
        p2 = int(time.time()) + 86400
        p1 = p2 - days * 86400
        for host in ("query1", "query2"):
            try:
                j = json.loads(http("https://%s.finance.yahoo.com/v8/finance/chart/%s?period1=%d&period2=%d&interval=1d"
                                    % (host, urllib.parse.quote(sym), p1, p2), timeout=30, opener=self.op))
                r0 = (j.get("chart", {}).get("result") or [{}])[0]
                cl = ((r0.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
                return [c for c in cl if c]
            except Exception:  # noqa: BLE001
                continue
        return []


def deribit_chain(ccy, now_ts):
    inst = json.loads(http(DERIBIT + "get_instruments?currency=%s&kind=option&expired=false" % ccy))["result"]
    meta = {i["instrument_name"]: i for i in inst}
    book = json.loads(http(DERIBIT + "get_book_summary_by_currency?currency=%s&kind=option" % ccy))["result"]
    by = {}
    spots = []
    for b in book:
        m = meta.get(b.get("instrument_name"))
        if not m or b.get("mark_iv") is None:
            continue
        e = int(m["expiration_timestamp"] / 1000) - 8 * 3600      # Deribit expires 08:00 UTC; stamp at midnight
        if (e - now_ts) / 86400.0 > 400:
            continue
        if b.get("underlying_price"):
            spots.append(float(b["underlying_price"]))
        by.setdefault(e, []).append({"K": float(m["strike"]), "call": m["option_type"] == "call",
                                     "oi": float(b.get("open_interest") or 0), "bid": 0.0, "ask": 0.0,
                                     "last": 0.0, "yiv": float(b["mark_iv"]) / 100.0, "vol": float(b.get("volume") or 0),
                                     "mark": True})
    spots.sort()
    return {"spot": spots[len(spots) // 2] if spots else None, "expiries": sorted(by.items()), "close_h": 8,
            "exps_listed": len(by)}


# ---------------------------------------------------------------- other inputs
def cboe(code):
    try:
        return B.parse_cboe_csv(http(CBOE % code, timeout=40).decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001
        return []


def tbill_rate(log):
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=DGS3MO&cosd=%s"
                   % (datetime.now(timezone.utc).date() - timedelta(days=40)).isoformat(), timeout=30).decode()
        vals = []
        for line in raw.splitlines()[1:]:
            p = line.split(",")
            try:
                vals.append(float(p[1]))
            except (IndexError, ValueError):
                pass
        if vals:
            return vals[-1] / 100.0
    except Exception as e:  # noqa: BLE001
        log("[fred] DGS3MO: %s" % str(e)[:60])
    return 0.04


def compact(ch):
    return {"spot": ch.get("spot"), "time": ch.get("time"), "close_h": ch.get("close_h"),
            "expiries": [[e, [[c["K"], 1 if c["call"] else 0, c["oi"], c["bid"], c["ask"], round(c["yiv"], 5),
                               1 if c.get("mark") else 0, c.get("last") or 0] for c in rows]] for e, rows in ch["expiries"]]}


def uncompact(d):
    return {"spot": d.get("spot"), "time": d.get("time"), "close_h": d.get("close_h"),
            "expiries": [(e, [{"K": r[0], "call": bool(r[1]), "oi": r[2], "bid": r[3], "ask": r[4], "last": r[7] if len(r) > 7 else 0.0,
                               "yiv": r[5], "vol": 0.0, "mark": bool(r[6])} for r in rows]) for e, rows in d["expiries"]]}


def bank_put(day, key, ch):
    try:
        put_json(BANK + "%s/%s.json.gz" % (day, key.replace("^", "")), compact(ch), cache="no-store", gz=True)
    except Exception:  # noqa: BLE001
        pass


def bank_get(day, key):
    try:
        raw = s3().get_object(Bucket=S3_BUCKET, Key=BANK + "%s/%s.json.gz" % (day, key.replace("^", "")))["Body"].read()
        return uncompact(json.loads(gzip.decompress(raw)))
    except Exception:  # noqa: BLE001
        return None


# ---------------------------------------------------------------- one underlying
def analyse(key, name, group, ch, r, now_ts, closes, mult, grid):
    S = ch.get("spot")
    if not S or not ch.get("expiries"):
        return None
    close_h = ch.get("close_h") or B.CLOSE_UTC_H
    chain = [(B.years_to(e, now_ts, close_h), e, rows) for e, rows in ch["expiries"]]
    chain = [x for x in chain if x[0] > 0]
    q = 0.0 if key in ("BTC", "ETH") else B.parity_q(S, r, [(T, rows) for T, _e, rows in chain])
    if key in ("BTC", "ETH"):
        r_use = 0.0
    else:
        r_use = r
    smiles = [(T, B.smile_points(S, T, r_use, q, rows)) for T, _e, rows in chain if T >= 1.5 / 365.0]
    surf = B.Surface(smiles)
    cons = B.contracts_with_iv(S, r_use, q, chain, surf)
    if not cons:
        return None
    ex = B.exposures(S, r_use, q, cons, mult, grid, now_ts)
    max_T = max(T for T, _e, _r in chain)
    vs = B.vol_surface(surf, r_use, q, max_T)
    near = chain[0]
    mp_rows = next((rows for T, e, rows in chain if T > 0.5 / 365 and sum(c["oi"] for c in rows) > 0), near[2])
    rv10 = B.realised(closes, 10) if closes else None
    rv21 = B.realised(closes, 21) if closes else None
    rv63 = B.realised(closes, 63) if closes else None
    day_iv = surf.iv(0.0, 1 / 365.0) if surf.ok() else None
    wk_iv = surf.iv(0.0, 7 / 365.0) if surf.ok() else None
    ann = 365 if key in ("BTC", "ETH") else 252
    rows_oi = [c for _T, _e, rows in chain for c in rows if c["oi"] > 0]
    live = sum(1 for c in rows_oi if c["bid"] > 0 or c.get("mark"))
    oi_c = sum(c[3] for c in cons if c[4])
    oi_p = sum(c[3] for c in cons if not c[4])
    u = {"key": key, "name": name, "group": group, "spot": round(S, 4), "q": round(q, 4), "mult": mult,
         "expiries": len(chain), "contracts": len(cons),
         "live_quotes_pct": round(100.0 * live / len(rows_oi), 1) if rows_oi else None, "oi_calls": int(oi_c), "oi_puts": int(oi_p),
         "pc_oi": round(oi_p / oi_c, 2) if oi_c else None,
         "max_pain": B.max_pain(mp_rows), "max_pain_exp": next((e for T, e, rows in chain if rows is mp_rows), None),
         "move_day": round(S * day_iv / math.sqrt(ann), 4) if day_iv else None,
         "move_week": round(S * wk_iv * math.sqrt(5.0 / ann), 4) if wk_iv else None,
         "rv10": round(rv10 * 100, 2) if rv10 else None, "rv21": round(rv21 * 100, 2) if rv21 else None,
         "rv63": round(rv63 * 100, 2) if rv63 else None,
         "gex": {"net": round(ex["net"]), "call": round(ex["call"]), "put": round(ex["put"]),
                 "vanna": round(ex["vanna"]), "charm": round(ex["charm"]),
                 "flip": round(ex["flip"], 4) if ex["flip"] else None,
                 "call_wall": ex["call_wall"], "put_wall": ex["put_wall"], "top_strikes": ex["top_strikes"],
                 "expiring": {k: round(v, 3) for k, v in (ex["expiring"] or {}).items()},
                 "regime": B.regime(ex["net"], S, ex["flip"])},
         "profile": ex["profile"], "by_strike": ex["by_strike"], "by_expiry": ex["by_expiry"],
         "surface": vs}
    if vs and vs.get("atm30") and rv21:
        u["vrp"] = round(vs["atm30"] - rv21 * 100, 2)
    u["says"] = B.says(name, u)
    u["_cons"] = cons
    u["_r"] = r_use
    return u


def combine_sp500(spx, spy, r):
    """S&P 500 dealer book = SPX options plus SPY options moved onto the index's scale."""
    if not spx or not spy:
        return None
    S = spx["spot"]
    ratio = spx["spot"] / spy["spot"]
    prof = []
    for x, _ in spx["profile"]:
        a = B.net_gex_at(x, spx["_r"], spx["q"], spx["_cons"], 100)
        b = B.net_gex_at(x / ratio, spy["_r"], spy["q"], spy["_cons"], 100)
        prof.append([x, round(a + b)])
    flip = None
    for i in range(len(prof) - 1):
        a, b = prof[i][1], prof[i + 1][1]
        if a == 0 or (a < 0) != (b < 0):
            x = prof[i][0] + (prof[i + 1][0] - prof[i][0]) * (a / (a - b) if a != b else 0)
            if flip is None or abs(x - S) < abs(flip - S):
                flip = x
    strikes = {}
    for K, cg, pg, co, po in spx["by_strike"]:
        st = strikes.setdefault(K, [0, 0, 0, 0])
        st[0] += cg
        st[1] += pg
        st[2] += co
        st[3] += po
    for K, cg, pg, co, po in spy["by_strike"]:
        Kx = round(K * ratio / 5.0) * 5.0
        st = strikes.setdefault(Kx, [0, 0, 0, 0])
        st[0] += cg
        st[1] += pg
        st[2] += co * 10
        st[3] += po * 10
    near = {K: v for K, v in strikes.items() if abs(K / S - 1) <= INDEX_GRID * 1.6}
    g1, g2 = spx["gex"], spy["gex"]
    net = g1["net"] + g2["net"]
    u = {"key": "SP500", "name": "S&P 500 (index + SPY)", "group": "Index", "spot": S, "combined": True,
         "spy_ratio": round(ratio, 4),
         "gex": {"net": net, "call": g1["call"] + g2["call"], "put": g1["put"] + g2["put"],
                 "vanna": g1["vanna"] + g2["vanna"], "charm": g1["charm"] + g2["charm"],
                 "flip": round(flip, 2) if flip else None,
                 "call_wall": B.walls(near, S)[0],
                 "put_wall": B.walls(near, S)[1],
                 "top_strikes": sorted(sorted(near, key=lambda K: -abs(near[K][0] + near[K][1]))[:6]),
                 "regime": B.regime(net, S, flip)},
         "profile": prof, "by_strike": [[K, round(v[0]), round(v[1]), int(v[2]), int(v[3])] for K, v in sorted(near.items())],
         "move_day": spx.get("move_day"), "move_week": spx.get("move_week"), "rv21": spx.get("rv21"),
         "max_pain": spx.get("max_pain"), "pc_oi": spx.get("pc_oi"), "surface": spx.get("surface"), "vrp": spx.get("vrp"),
         "expiries": spx.get("expiries"), "contracts": (spx.get("contracts") or 0) + (spy.get("contracts") or 0)}
    u["says"] = B.says("the S&P 500", u)
    return u


# ---------------------------------------------------------------- the build
def build(event, log):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    now_ts = int(event.get("now_ts") or now.timestamp())
    day = now.date().isoformat()
    r = tbill_rate(log)

    # long record (Cboe) first: needed for the S&P 500's realised volatility too
    with ThreadPoolExecutor(8) as ex:
        codes = [c for c, _ in VOL_INDEXES] + ["SPX"]
        got = dict(zip(codes, ex.map(cboe, codes)))
    spx_daily = got.pop("SPX", [])
    try:
        vx = B.parse_vx_settlements(http(VX_SETTLE, timeout=40).decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        log("[cboe] VX settlements: %s" % str(e)[:60])
        vx = []

    # option chains
    yh = Yahoo(log)
    yahoo_ok = False if event.get("chains_from_bank") else yh.start()
    log("[yahoo] session %s" % ("ok" if yahoo_ok else "failed"))
    chains, sources, errors = {}, {}, {}

    def one(row):
        key, _name, sym = row[0], row[1], row[2]
        err = None
        if yahoo_ok:
            try:
                ch = yh.chain(sym, now_ts)
                if ch["expiries"]:
                    bank_put(day, key, ch)
                    return key, ch, "yahoo", None
                err = "empty chain"
            except Exception as e:  # noqa: BLE001
                err = str(e)[:80]
        else:
            err = "no yahoo session"
        ch = bank_get(day, key) or bank_get((now - timedelta(days=1)).date().isoformat(), key)
        if ch:
            return key, ch, "bank", err
        return key, None, None, err

    with ThreadPoolExecutor(4) as ex:
        for key, ch, src, err in ex.map(one, UNDERLYINGS):
            if ch:
                chains[key], sources[key] = ch, src
            if err:
                errors[key] = err
    for ccy, _n, _g in COINS:
        try:
            ch = deribit_chain(ccy, now_ts)
            chains[ccy], sources[ccy] = ch, "deribit"
            bank_put(day, ccy, ch)
        except Exception as e:  # noqa: BLE001
            errors[ccy] = str(e)[:80]

    # closes for realised vol
    spx_closes = [c for _, c in spx_daily[-400:]]

    def closes_for(row):
        key, sym = row[0], row[2]
        if key == "SPX":
            return key, spx_closes
        if key not in chains:
            return key, []
        return key, yh.closes(sym)
    with ThreadPoolExecutor(6) as ex:
        closes = dict(ex.map(closes_for, UNDERLYINGS))
    for ccy, _n, _g in COINS:
        closes[ccy] = yh.closes("%s-USD" % ccy)

    unders = {}
    for key, name, _sym, group, _vi in UNDERLYINGS:
        if key in chains:
            try:
                u = analyse(key, name, group, chains[key], r, now_ts, closes.get(key) or [], 100,
                            INDEX_GRID if group == "Index" else STOCK_GRID)
                if u:
                    u["source"] = sources[key]
                    unders[key] = u
            except Exception as e:  # noqa: BLE001
                errors[key] = "analyse: %s" % str(e)[:80]
    for ccy, name, group in COINS:
        if ccy in chains:
            try:
                u = analyse(ccy, name, group, chains[ccy], r, now_ts, closes.get(ccy) or [], 1, STOCK_GRID)
                if u:
                    u["source"] = "deribit"
                    unders[ccy] = u
            except Exception as e:  # noqa: BLE001
                errors[ccy] = "analyse: %s" % str(e)[:80]
    sp = combine_sp500(unders.get("SPX"), unders.get("SPY"), r)

    order = (["SP500"] if sp else []) + [k for k, *_ in UNDERLYINGS if k in unders] + [c for c, _n, _g in COINS if c in unders]
    allu = dict(unders)
    if sp:
        allu["SP500"] = sp
    vi_of = {k: vi for k, _n, _s, _g, vi in UNDERLYINGS}
    vi_of["SP500"] = "VIX"
    rows = []
    for k in order:
        u = {kk: vv for kk, vv in allu[k].items() if not kk.startswith("_")}
        vi = vi_of.get(k)
        if vi and got.get(vi):
            ser = got[vi]
            u["vol_index"] = {"code": vi, "last": ser[-1][1], "date": ser[-1][0], "pct": B.pct_rank([v for _, v in ser], ser[-1][1]),
                              "since": ser[0][0][:4]}
        rows.append(u)

    # histories
    hist = get_json(GAMMA_HIST) or {"engine": ENGINE, "series": {}}
    for u in rows:
        g = u["gex"]
        ser = hist["series"].setdefault(u["key"], [])
        ser[:] = [x for x in ser if x[0] != day]
        ser.append([day, u["spot"], g["net"], g.get("flip"), g.get("call_wall"), g.get("put_wall"), g.get("vanna"), g.get("charm"),
                    (u.get("surface") or {}).get("atm30"), u.get("rv21"), (u.get("surface") or {}).get("rr25")])
        ser.sort()
    for key in ("SP500", "SPX"):    # rows stored while the closes held a weekend row
        fixed = B.restate_rv21((hist["series"].get(key) or [])[:-1], spx_daily)
        if fixed:
            log("[history] %s: realised vol set again on %d stored rows" % (key, fixed))
    hist["as_of"] = day
    hist["fields"] = ["date", "spot", "net_gex", "flip", "call_wall", "put_wall", "vanna", "charm", "atm30", "rv21", "rr25"]

    for u in rows:
        ser = hist["series"].get(u["key"]) or []
        if len(ser) >= 2:
            prev = ser[-2]
            u["prev"] = {"date": prev[0], "net": prev[2], "flip": prev[3], "atm30": prev[8]}
        u["history_days"] = len(ser)

    gamma_doc = {
        "engine": ENGINE, "version": VERSION, "generated": now.isoformat(timespec="seconds"), "as_of": day,
        "rate_3m": round(r, 4),
        "status": "ok" if any(u["key"] not in ("BTC", "ETH") for u in rows) else "no_stock_chains",
        "sources": {"chains": "Yahoo Finance option chains (open interest, bids, asks); Deribit for bitcoin and ether",
                    "used": sources},
        "method": ("Estimates. Dealers are taken to be long the calls and short the puts the public holds (the usual "
                   "convention; real dealer books are not published). Vols come from each expiry's out-of-the-money "
                   "quotes (mid prices), gamma, vanna and charm from Black-Scholes with the dividend yield implied by "
                   "put-call parity. Net gamma is dollars of stock dealers would trade for a 1% move; vanna is dollars of "
                   "delta per 1 volatility point; charm is dollars of delta per day as time passes. Flip = the price where "
                   "net gamma changes sign. Open interest is the previous close's."),
        "errors": errors, "order": [u["key"] for u in rows], "underlyings": rows,
        "history_starts": min((v[0][0] for v in hist["series"].values() if v), default=day),
        "alpaca": "The options bank's Alpaca lane adds a second chain source once free Alpaca account keys are stored.",
    }

    vol_doc, vol_hist = build_vol(got, spx_daily, vx, rows, now, day)
    vol_doc["run_seconds"] = gamma_doc["run_seconds"] = round(time.time() - t0, 1)
    return gamma_doc, hist, vol_doc, vol_hist


def build_vol(got, spx_daily, vx, rows, now, day):
    rec = B.daily_record({"vix": got.get("VIX", []), "vix3m": got.get("VIX3M", []), "vix9d": got.get("VIX9D", []),
                          "vix6m": got.get("VIX6M", []), "vix1y": got.get("VIX1Y", []), "skew": got.get("SKEW", []),
                          "vvix": got.get("VVIX", [])}, [x for x in spx_daily if x[0] >= "1989-06-01"])
    rec = [x for x in rec if x["d"] >= "1990-01-02"]
    for x in rec:
        x["vrp"] = (x["vix"] - x["rv"]) if x.get("vix") and x.get("rv") else None
        x["earn"] = (x["vix"] - x["rvf"]) if x.get("vix") and x.get("rvf") else None
        x["ratio"] = (x["vix"] / x["vix3m"]) if x.get("vix") and x.get("vix3m") else None
    keys = ["spx", "vix", "rv", "vrp", "earn", "vix3m", "ratio", "skew", "vvix", "vix9d"]
    wk = B.weekly(rec, keys)
    # year-over-year change of VIX on the weekly record
    vix_by = {w[0]: w[2] for w in wk}
    dates = [w[0] for w in wk]
    for i, w in enumerate(wk):
        j = i - 52
        w.append(round(w[2] - wk[j][2], 2) if j >= 0 and w[2] is not None and wk[j][2] is not None else None)
    keys_out = ["date"] + keys + ["vix_yoy"]
    months = B.monthly_vrp(rec)
    tests = B.forward_tests(rec)
    last = rec[-1] if rec else {}
    vixs = [x["vix"] for x in rec if x.get("vix")]
    vrps = [x["vrp"] for x in rec if x.get("vrp") is not None]
    ratios = [x["ratio"] for x in rec if x.get("ratio")]
    skews = [x["skew"] for x in rec if x.get("skew")]
    vvixs = [x["vvix"] for x in rec if x.get("vvix")]

    def spot_curve(on):
        pts = []
        for code, days in (("VIX1D", 1), ("VIX9D", 9), ("VIX", 30), ("VIX3M", 93), ("VIX6M", 183), ("VIX1Y", 365)):
            ser = got.get(code) or []
            v = B.ago(ser, on, 0) if ser else None
            if v:
                pts.append([days, code, round(v, 2)])
        return pts
    vd = (got.get("VIX") or [["", 0]])[-1][0] or day
    curves = {"now": spot_curve(vd), "week": spot_curve(B.ago_iso(vd, 7)), "month": spot_curve(B.ago_iso(vd, 30)),
              "year": spot_curve(B.ago_iso(vd, 365))}
    fut = [{"exp": e, "sym": s, "px": p, "days": (datetime.fromisoformat(e).date() - now.date()).days} for e, s, p in vx]
    fut = [f for f in fut if f["days"] >= 0][:9]
    spot_vix = (got.get("VIX") or [[None, None]])[-1][1]
    fut_read = None
    if len(fut) >= 2:
        fut_read = {"m1": fut[0]["px"], "m2": fut[1]["px"], "m1_m2_pct": round((fut[1]["px"] / fut[0]["px"] - 1) * 100, 2),
                    "spot_m1_pct": round((fut[0]["px"] / spot_vix - 1) * 100, 2) if spot_vix else None,
                    "shape": "CONTANGO" if fut[1]["px"] > fut[0]["px"] else "BACKWARDATION"}
    idx_rows = [x for x in (B.index_row(n, c, got.get(c) or []) for c, n in VOL_INDEXES) if x]

    surf_rows = []
    for u in rows:
        s = u.get("surface")
        if not s:
            continue
        surf_rows.append({"key": u["key"], "name": u["name"], "group": u["group"], "spot": u["spot"], "atm30": s.get("atm30"),
                          "rv21": u.get("rv21"), "rv63": u.get("rv63"), "vrp": u.get("vrp"), "rr25": s.get("rr25"),
                          "bf25": s.get("bf25"), "skew90_110": s.get("skew90_110"), "term_90_30": s.get("term_90_30"),
                          "term_7_30": s.get("term_7_30"), "move_day": u.get("move_day"), "vol_index": u.get("vol_index"),
                          "surface": s})
    now_read = {
        "date": last.get("d"), "vix": last.get("vix"), "vix_pct": B.pct_rank(vixs, last.get("vix")),
        "rv21": round(last["rv"], 2) if last.get("rv") else None,
        "vrp": round(last["vrp"], 2) if last.get("vrp") is not None else None, "vrp_pct": B.pct_rank(vrps, last.get("vrp")),
        "ratio": round(last["ratio"], 3) if last.get("ratio") else None, "ratio_pct": B.pct_rank(ratios, last.get("ratio")),
        "term": ("BACKWARDATION" if (last.get("ratio") or 0) >= 1 else "CONTANGO") if last.get("ratio") else None,
        "skew": last.get("skew"), "skew_pct": B.pct_rank(skews, last.get("skew")),
        "vvix": last.get("vvix"), "vvix_pct": B.pct_rank(vvixs, last.get("vvix")),
        "vix_yoy": wk[-1][-1] if wk else None,
    }
    doc = {"engine": ENGINE, "version": VERSION, "generated": now.isoformat(timespec="seconds"), "as_of": day,
           "now": now_read, "curves": curves, "futures": fut, "futures_read": fut_read, "indexes": idx_rows,
           "surfaces": surf_rows, "tests": tests,
           "years": B.year_grid(months, "vrp"), "years_vix": B.year_grid(months, "vix"),
           "months": months[-60:],
           "sources": {"indexes": "Cboe daily index files (cdn.cboe.com)", "futures": "Cboe VIX futures settlement prices",
                       "spx": "Cboe S&P 500 daily closes", "chains": "Yahoo Finance option chains"},
           "notes": ["VRP = VIX minus the S&P 500's realised volatility over the last 21 trading days (vol points).",
                     "Earned = VIX at the start of the month minus the volatility the S&P 500 then actually moved in that month.",
                     "Forward tests use every day since 1990 (VIX) and since 2009 (VIX3M); windows overlap, in sample."]}
    hist = {"engine": ENGINE, "as_of": day, "fields": keys_out, "weekly": wk, "months": months}
    return doc, hist


def lambda_handler(event=None, context=None):
    event = event or {}
    logs = []

    def log(m):
        logs.append(m)
        print(m)
    gamma, ghist, vol, vhist = build(event, log)
    dry = bool(event.get("dry_run"))
    sizes = {}
    if not dry:
        sizes["gamma"] = put_json(GAMMA_DOC, gamma)
        sizes["gamma_hist"] = put_json(GAMMA_HIST, ghist, cache="max-age=3600")
        sizes["vol"] = put_json(VOL_DOC, vol)
        sizes["vol_hist"] = put_json(VOL_HIST, vhist, cache="max-age=3600")
    sp = next((u for u in gamma["underlyings"] if u["key"] == "SP500"), {})
    out = {"ok": True, "dry_run": dry, "status": gamma["status"], "as_of": gamma["as_of"], "sizes": sizes,
           "underlyings": len(gamma["underlyings"]), "sources": gamma["sources"]["used"], "errors": gamma["errors"],
           "sp500": {"spot": sp.get("spot"), "gex": sp.get("gex")}, "vix": vol["now"], "logs": logs[-20:],
           "run_seconds": gamma.get("run_seconds")}
    if dry and event.get("return_doc"):
        out["gamma_doc"] = gamma
        out["vol_doc"] = vol
    print(json.dumps(out, default=str)[:3000])
    return out
