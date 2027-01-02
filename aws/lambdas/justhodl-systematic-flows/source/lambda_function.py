"""justhodl-systematic-flows - where rule-based money is positioned and what it is forced to buy or sell next.

Khalid, 2026-12-17: "I like these build all of them" (the coordinator's list of institutional features; this engine
covers three of them):
  - CTA trend positioning: a model of where trend-following funds are long or short in each market, and the price
    levels that would make them buy or sell
  - Vol-control and risk-parity exposure: how much stock and bond these funds hold as volatility changes, and how much
    they'd sell if it jumps
  - Systematic flow calendar: buyback blackout windows, pension month-end and quarter-end rebalancing, index changes
    and options expiry, with estimated dollar size

Every dollar figure is a model estimate on stated assumptions (sf_build: CTA_AUM_BN, VC_CAPITAL_BN, RP_CAPITAL_BN),
written as such on the page. Free sources only, all already used elsewhere in the system:
  - Yahoo Finance daily closes: stock indexes (S&P 500 from 1927), commodity futures (from 2000), trend and
    risk-parity ETFs (DBMF, KMLM, RPAR, ALLW) for the model check
  - FRED: Treasury yields (DGS2/5/10/30), H.10 exchange rates, Fed Z.1 pension fund assets
  - the system's official-yields warehouse (Bundesbank Bund, Japan MOF JGB) via the data proxy
  - Cboe's free delayed option chains (S&P 500 index, SPY, QQQ, IWM) for options expiry size
  - the system's own documents: COT desk (hedge-fund positions), buyback heat (S&P 500 buybacks), earnings season and
    earnings calendar (report dates), ETF universe (index fund assets)

Writes data/systematic-flows.json (everything the page draws), data/systematic-flows/history.json (weekly since 1996)
and the inputs cache data/systematic-flows/_cache.json.gz. Logs one graded signal on SPY when trend followers sit at
a maximum long with selling triggers close. Asks no paid provider and no AI.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

import sf_build as B
import yahoo_currency

ENGINE = "justhodl-systematic-flows"
VERSION = "1.2.0"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/systematic-flows.json"
HISTORY = "data/systematic-flows/history.json"
CACHE = "data/systematic-flows/_cache.json.gz"
PROXY = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
FRED_START = "1990-01-01"
SIGNAL_TYPE = "cta_positioning"

YAHOO = {"SPX": "^GSPC", "NDX": "^NDX", "RUT": "^RUT", "NKY": "^N225", "DAX": "^GDAXI", "SX5E": "^STOXX50E",
         "UKX": "^FTSE", "HSI": "^HSI", "CL": "CL=F", "GC": "GC=F", "HG": "HG=F", "NG": "NG=F", "ZC": "ZC=F",
         "SI": "SI=F", "ZW": "ZW=F", "ZS": "ZS=F"}
TREASURY = {"US2": "DGS2", "US5": "DGS5", "US10": "DGS10", "US30": "DGS30"}
OFFICIAL = {"BUND": "official-yields:de-10y-bbk", "JGB": "official-yields:jp-10y-mof"}
# FRED H.10 (series, how quoted) and the Yahoo symbol for the days H.10 has not published yet
FX = {"EUR": ("DEXUSEU", "usd_per", "EURUSD=X"), "JPY": ("DEXJPUS", "per_usd", "JPY=X"),
      "GBP": ("DEXUSUK", "usd_per", "GBPUSD=X"), "AUD": ("DEXUSAL", "usd_per", "AUDUSD=X"),
      "CAD": ("DEXCAUS", "per_usd", "CAD=X"), "CHF": ("DEXSZUS", "per_usd", "CHF=X"),
      "MXN": ("DEXMXUS", "per_usd", "MXN=X"), "NZD": ("DEXUSNZ", "usd_per", "NZDUSD=X")}
FUNDS = {"DBMF": "DBMF", "KMLM": "KMLM", "RPAR": "RPAR", "ALLW": "ALLW"}
FUND_NAMES = {"DBMF": "iMGP DBi Managed Futures ETF (copies the trend-following industry)",
              "KMLM": "KraneShares Mount Lucas Managed Futures ETF (a trend index)",
              "RPAR": "RPAR Risk Parity ETF", "ALLW": "SPDR Bridgewater All Weather ETF"}
COMMODITY_INDEX = ("^SPGSCI", "GSG")
CBOE_URL = "https://cdn.cboe.com/api/global/delayed_quotes/options/{symbol}.json"
CHAINS = {"SPX": "_SPX", "SPY": "SPY", "QQQ": "QQQ", "IWM": "IWM"}
# Fed Z.1, defined-benefit plans, private then state and local. Total assets include the "claims on the sponsor": money the
# employer still owes, which nobody can invest, so it is taken off. Stocks are the plans' own corporate equities and fund shares.
PENSION_DB = [("private DB", "BOGZ1FL574090045Q"), ("state and local DB", "BOGZ1FL224090045Q")]
PENSION_CLAIMS = ("BOGZ1FL573073005Q", "BOGZ1FL223073045Q")
PENSION_STOCKS = ("BOGZ1LM573064143Q", "BOGZ1LM573064243Q", "BOGZ1FL223064045Q")
PENSION_BOND_SHARE = 0.30        # moves like a 10-year Treasury; the rest (property, private funds, cash) is taken as flat
PENSION_FALLBACK = {"assets_bn": 10000.0, "eq_share": 0.60}

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=20))
    return _S3


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(key, default=None):
    try:
        body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return default
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    try:
        return json.loads(body)
    except ValueError:
        return default


def put_json(key, doc, cache="max-age=600", gz=False):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    extra = {}
    if gz:
        body = gzip.compress(body)
        extra["ContentEncoding"] = "gzip"
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)
    return len(body)


def _http(url, timeout=40, ua="Mozilla/5.0 (JustHodl research)"):
    req = urllib.request.Request(url, headers={"User-Agent": ua})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


# --------------------------------------------------------------------------------------------- prices
def is_daily(pts):
    if not pts or len(pts) < 200:
        return False
    tail = [B.to_day(d) for d, _ in pts[-260:]]
    gaps = sorted((b - a).days for a, b in zip(tail, tail[1:]))
    return bool(gaps) and gaps[len(gaps) // 2] <= 3


def yahoo_daily(sym, adjusted=True):
    u = ("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1d&events=history"
         % (urllib.parse.quote(sym), int(time.time()) + 86400))
    last = None
    for host in ("query1", "query2"):
        try:
            j = json.loads(_http(u.replace("query1", host), timeout=60))
            r0 = (j.get("chart", {}).get("result") or [{}])[0]
            ts = r0.get("timestamp") or []
            ind = r0.get("indicators") or {}
            cl = (ind.get("quote") or [{}])[0].get("close") or []
            adj = ((ind.get("adjclose") or [{}])[0] or {}).get("adjclose") or []
            src = adj if adjusted and len(adj) == len(ts) and sum(1 for x in adj if x) > len(ts) * 0.9 else cl
            if yahoo_currency.is_currency(sym):                     # Yahoo closes a currency's day where it opened
                ts, src = yahoo_currency.own_days(sym, ts, (ind.get("quote") or [{}])[0])
            out = []
            for t, c in zip(ts, src):
                if c is None or c <= 0:
                    continue
                out.append((datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat(), float(c)))
            out = B.clean(out)
            if is_daily(out):
                return out
            last = "%d bars, not daily" % len(out)
        except Exception as e:  # noqa: BLE001
            last = e
    raise RuntimeError("yahoo %s: %s" % (sym, str(last)[:80]))


def proxy_daily(sym):
    doc = json.loads(_http("%s/yf-ohlc?symbol=%s&range=max&interval=1d" % (PROXY, urllib.parse.quote(sym)), timeout=60))
    rows = doc.get("bars") or doc.get("data") or doc.get("rows") or []
    out = []
    for r in rows:
        if isinstance(r, dict):
            t, c = r.get("t") or r.get("time") or r.get("date"), r.get("adjclose") or r.get("c") or r.get("close")
        else:
            t, c = r[0], r[4] if len(r) > 4 else r[-1]
        if t is None or c is None:
            continue
        d = datetime.fromtimestamp(t / 1000 if t > 1e11 else t, tz=timezone.utc).date().isoformat() if isinstance(t, (int, float)) else str(t)[:10]
        out.append((d, float(c)))
    out = B.clean(out)
    if not is_daily(out):
        raise RuntimeError("proxy %s: %d bars, not daily" % (sym, len(out)))
    return out


def splice(old, new):
    if not old:
        return new
    if not new or new[0][0] <= old[0][0]:
        return new or old
    o, n = dict(old), dict(new)
    common = sorted(set(o) & set(n))
    if not common:
        return sorted(list(o.items()) + [(d, v) for d, v in n.items() if d > old[-1][0]])
    last = common[-1]
    ratio = o[last] / n[last] if n[last] else 1.0
    return sorted([(d, v) for d, v in o.items() if d <= last] + [(d, v * ratio) for d, v in n.items() if d > last])


def fred_key():
    try:
        from managed_secret import managed_secret
        return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    except Exception:  # noqa: BLE001
        return ""


def fred(sid, key):
    if key:
        for i in range(3):
            try:
                d = json.loads(_http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": FRED_START}), timeout=60))
                pts = []
                for o in d.get("observations", []):
                    try:
                        pts.append((o["date"], float(o["value"])))
                    except (TypeError, ValueError):
                        pass
                if pts:
                    return pts
            except urllib.error.HTTPError as e:
                if e.code == 400:
                    break
                time.sleep(2 * (i + 1))
            except Exception:  # noqa: BLE001
                time.sleep(2 * (i + 1))
    raw = _http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, FRED_START), timeout=60)
    pts = []
    for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
        try:
            pts.append((r[0], float(r[1])))
        except (IndexError, ValueError):
            pass
    if not pts:
        raise RuntimeError("fred %s: empty" % sid)
    return pts


def proxy_series(sid):
    doc = json.loads(_http("%s/series?id=%s" % (PROXY, urllib.parse.quote(sid, safe=":")), timeout=60))
    obs = doc.get("obs") or doc.get("observations") or doc.get("data") or []
    out = []
    for o in obs:
        d, v = (o[0], o[1]) if isinstance(o, (list, tuple)) else (o.get("date") or o.get("d"), o.get("value") or o.get("v"))
        try:
            out.append((str(d)[:10], float(v)))
        except (TypeError, ValueError):
            pass
    out = sorted(out)
    if len(out) < 100:
        raise RuntimeError("proxy %s: %d points" % (sid, len(out)))
    return out


def ecb_bund():
    """Euro area AAA 10-year yield (ECB) when the Bundesbank series cannot be read."""
    raw = _http("https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_10Y?format=csvdata", timeout=60)
    rows = list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))
    h = rows[0]
    it, iv = h.index("TIME_PERIOD"), h.index("OBS_VALUE")
    out = []
    for r in rows[1:]:
        try:
            out.append((r[it][:10], float(r[iv])))
        except (IndexError, ValueError):
            pass
    return sorted(out)


# --------------------------------------------------------------------------------------------- reading
def read_inputs(cache, log):
    key = fred_key()
    held = cache.get("inputs") or {}
    jobs = {}
    for mid, sym in YAHOO.items():
        jobs["px:" + mid] = ("yahoo_raw" if mid in ("CL", "GC", "HG", "NG", "ZC", "SI", "ZW", "ZS") else "yahoo", sym)
    for mid, sid in TREASURY.items():
        jobs["y:" + mid] = ("fred", sid)
    for mid, sid in OFFICIAL.items():
        jobs["y:" + mid] = ("proxy", sid)
    for c, (sid, _, ysym) in FX.items():
        jobs["fx:" + c] = ("fred", sid)
        jobs["yfx:" + c] = ("yahoo_raw", ysym)
    for name, sym in FUNDS.items():
        jobs["fund:" + name] = ("yahoo", sym)
    jobs["cmdx"] = ("yahoo_any", COMMODITY_INDEX)
    for sid in [i for _, i in PENSION_DB] + list(PENSION_CLAIMS) + list(PENSION_STOCKS):
        jobs["z1:" + sid] = ("fred", sid)

    def run(item):
        k, (kind, sid) = item
        try:
            if kind == "fred":
                pts = fred(sid, key)
            elif kind in ("yahoo", "yahoo_raw"):
                try:
                    pts = yahoo_daily(sid, adjusted=(kind == "yahoo"))
                except Exception:  # noqa: BLE001
                    pts = proxy_daily(sid)
            elif kind == "yahoo_any":
                err = None
                for s in sid:
                    try:
                        return k, yahoo_daily(s), None, s
                    except Exception as e:  # noqa: BLE001
                        err = e
                raise RuntimeError(str(err))
            else:
                try:
                    pts = proxy_series(sid)
                except Exception:  # noqa: BLE001
                    if k == "y:BUND":
                        return k, ecb_bund(), None, "ECB euro area AAA 10-year"
                    raise
            return k, pts, None, sid
        except Exception as e:  # noqa: BLE001
            return k, [], str(e)[:90], sid

    got, how = {}, {}
    with ThreadPoolExecutor(6) as ex:
        for k, pts, err, used in ex.map(run, list(jobs.items())):
            kind = jobs[k][0]
            src = "%s %s" % ({"yahoo": "Yahoo Finance", "yahoo_raw": "Yahoo Finance", "yahoo_any": "Yahoo Finance",
                              "fred": "FRED", "proxy": "official yields"}[kind], used)
            old = [tuple(x) for x in held.get(k) or []]
            if not pts and old:
                pts, src = old, src + " (kept from the last run)"
            elif pts and old and pts[0][0] > old[0][0] and kind != "fred":
                pts = splice(old, pts)
            if err and not pts:
                log("[input] %s: %s" % (k, err))
            if pts:
                got[k] = pts
                how[k] = {"source": src, "first": pts[0][0], "last": pts[-1][0], "points": len(pts)}
    cache["inputs"] = got
    return got, how


GV_BANK = "gamma-vol-bank/chains/"           # the dealer gamma engine's private chain bank (same bucket, read only)
YAHOO_SYM = {"SPX": "^SPX", "SPY": "SPY", "QQQ": "QQQ", "IWM": "IWM"}


def _cboe_chain(sym, pat):
    j = json.loads(_http(CBOE_URL.format(symbol=sym), timeout=60, ua="JustHodl.ai research"))
    data = j.get("data") or {}
    rows = []
    for o in data.get("options") or []:
        m = pat.match(o.get("option") or "")
        if not m:
            continue
        ymd = m.group(2)
        exp = "20%s-%s-%s" % (ymd[:2], ymd[2:4], ymd[4:])
        oi = o.get("open_interest") or 0
        if oi:
            rows.append((exp, m.group(3), float(oi), o.get("delta")))
    return rows, data.get("current_price") or data.get("close")


def _bank_chain(und, today):
    """Newest chain the dealer gamma engine banked in the last 5 days."""
    for back in range(0, 6):
        day = (today - timedelta(days=back)).isoformat()
        try:
            raw = s3().get_object(Bucket=S3_BUCKET, Key=GV_BANK + "%s/%s.json.gz" % (day, und))["Body"].read()
            d = json.loads(gzip.decompress(raw))
        except Exception:  # noqa: BLE001
            continue
        spot = d.get("spot")
        rows = B.chain_rows(d.get("expiries"), spot, today)
        if rows and spot:
            return rows, float(spot), day
    return [], None, None


class _Yahoo:
    """Cookie + crumb session for Yahoo's option chains (the same free route the dealer gamma engine uses)."""

    def __init__(self):
        import http.cookiejar
        self.jar = http.cookiejar.CookieJar()
        self.op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))
        self.crumb = None

    def _get(self, u, timeout=30):
        req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                                                 "(KHTML, like Gecko) Chrome/124.0 Safari/537.36", "Accept": "*/*"})
        with self.op.open(req, timeout=timeout) as r:
            return r.read()

    def start(self):
        for u in ("https://fc.yahoo.com/", "https://finance.yahoo.com/"):
            try:
                self._get(u, 20)
            except Exception:  # noqa: BLE001
                pass
            if any(True for _ in self.jar):
                break
        for host in ("query2", "query1"):
            try:
                c = self._get("https://%s.finance.yahoo.com/v1/test/getcrumb" % host, 20).decode().strip()
                if c and len(c) < 40 and "<" not in c:
                    self.crumb = c
                    return True
            except Exception:  # noqa: BLE001
                continue
        return False

    def chain(self, sym, today, horizon_days=100):
        base = "https://query2.finance.yahoo.com/v7/finance/options/%s?crumb=%s" % (
            urllib.parse.quote(sym), urllib.parse.quote(self.crumb or ""))
        res = ((json.loads(self._get(base)).get("optionChain") or {}).get("result") or [None])[0] or {}
        spot = (res.get("quote") or {}).get("regularMarketPrice")
        end = time.time() + horizon_days * 86400
        # Fridays only (weekly, monthly and quarterly expiries carry the open interest; SPX lists one every day)
        exps = [int(e) for e in res.get("expirationDates") or []
                if int(e) <= end and datetime.fromtimestamp(int(e), tz=timezone.utc).weekday() == 4]
        got = {int(b.get("expirationDate")): b for b in res.get("options") or []}
        expiries = []
        for e in exps:
            blk = got.get(e)
            if blk is None:
                time.sleep(0.1)
                rr = ((json.loads(self._get(base + "&date=%d" % e)).get("optionChain") or {}).get("result") or [None])[0] or {}
                blk = (rr.get("options") or [None])[0] or {}
            rows = [{"K": o.get("strike"), "call": kind == "C", "oi": o.get("openInterest") or 0,
                     "yiv": o.get("impliedVolatility") or 0}
                    for kind, key in (("C", "calls"), ("P", "puts")) for o in blk.get(key) or [] if o.get("strike")]
            if rows:
                expiries.append((e, rows))
        return B.chain_rows(expiries, spot, today), spot


def read_chains(log, today=None):
    """{underlying: [(expiry, 'C'|'P', open interest, delta)]}, {underlying: spot}, {underlying: source}.
    Cboe's delayed chains first; when Cboe turns the request away, the dealer gamma engine's banked chain;
    then Yahoo's chain."""
    today = today or datetime.now(timezone.utc).date()
    chains, spots, srcs = {}, {}, {}
    pat = re.compile(r"^([A-Z]+)(\d{6})([CP])")

    def one(item):
        und, sym = item
        try:
            rows, spot = _cboe_chain(sym, pat)
            return und, rows, spot, None
        except Exception as e:  # noqa: BLE001
            return und, [], None, str(e)[:80]

    with ThreadPoolExecutor(4) as ex:
        for und, rows, spot, err in ex.map(one, CHAINS.items()):
            if err:
                log("[cboe] %s: %s" % (und, err))
            if rows and spot:
                chains[und], spots[und], srcs[und] = rows, float(spot), "Cboe delayed quotes"
    for und in CHAINS:
        if und in chains:
            continue
        rows, spot, day = _bank_chain(und, today)
        if rows:
            chains[und], spots[und], srcs[und] = rows, spot, "Yahoo chains of %s, kept by the dealer gamma engine" % day
    left = [u for u in CHAINS if u not in chains]
    if left:
        y = _Yahoo()
        if y.start():
            for und in left:
                try:
                    rows, spot = y.chain(YAHOO_SYM[und], today)
                    if rows and spot:
                        chains[und], spots[und], srcs[und] = rows, float(spot), "Yahoo option chain"
                except Exception as e:  # noqa: BLE001
                    log("[yahoo] %s: %s" % (und, str(e)[:80]))
        else:
            log("[yahoo] no session")
    return chains, spots, srcs


def read_cot():
    doc = get_json("data/cot-desk.json") or {}
    out = {}
    for m in doc.get("markets") or []:
        if m.get("code"):
            out[m["code"]] = m
    return out, doc.get("report_date") or doc.get("as_of")


def read_buyback_companies():
    """S&P 500 buyback dollars (last 12 months) with each company's last and next report date."""
    bh = get_json("data/buyback-heat.json") or {}
    now = bh.get("now") or {}
    cols = now.get("cols") or []
    rows = [dict(zip(cols, r)) for r in now.get("sp500") or []]
    es = get_json("data/earnings-season.json") or {}
    dates = {}
    for c in es.get("companies") or []:
        dates[c.get("t")] = {"last": (c.get("last") or {}).get("date"), "next": (c.get("next") or {}).get("date")}
    up = (get_json("data/earnings.json") or {}).get("upcoming") or []
    for u in up:
        t = u.get("t")
        if t and u.get("date"):
            d = dates.setdefault(t, {})
            if not d.get("next"):
                d["next"] = u["date"]
    out = []
    for r in rows:
        if r.get("suspect"):
            continue
        t = r.get("t")
        d = dates.get(t) or {}
        out.append({"t": t, "name": r.get("name"), "bb_usd": r.get("bb_usd") or 0, "next": d.get("next"), "last": d.get("last")})
    return out, now.get("through") or bh.get("as_of")


def pension_inputs(got):
    """Money US defined-benefit pension plans really have and the share of it in stocks, from their own books at the Fed; a
    stated fallback when they cannot be read. Only the last quarter all the series have is used."""
    ids = [sid for _, sid in PENSION_DB] + list(PENSION_CLAIMS) + list(PENSION_STOCKS)
    rows = {sid: dict((t[0], t[1]) for t in got.get("z1:" + sid) or []) for sid in ids}
    both = set.intersection(*[set(v) for v in rows.values()]) if all(rows.values()) else set()
    if both:
        q = max(both)
        money = (sum(rows[sid][q] for _, sid in PENSION_DB) - sum(rows[c][q] for c in PENSION_CLAIMS)) / 1000.0
        share = sum(rows[c][q] for c in PENSION_STOCKS) / 1000.0 / money if money > 0 else 0
        if 0.25 < share < 0.85:
            return money, share, {"source": "Fed Z.1 (private and state and local plans, without what employers still owe them)", "as_of": q, "assumed": False}
    return PENSION_FALLBACK["assets_bn"], PENSION_FALLBACK["eq_share"], {
        "source": "assumed (Fed Z.1 could not be read this run)", "as_of": None, "assumed": True}


def assemble_prices(got):
    prices, how = {}, {}
    for mid in YAHOO:
        pts = got.get("px:" + mid)
        if pts:
            prices[mid] = B.despike(B.clean(pts))
    for mid in list(TREASURY) + list(OFFICIAL):
        y = B.clean(got.get("y:" + mid) or [])
        if y:
            prices[mid] = B.bond_prices(y, B.BOND_DURATION[mid])
    for c, (_, q, _) in FX.items():
        f = [(d, v if q == "usd_per" else 1.0 / v) for d, v in B.clean(got.get("fx:" + c) or []) if v > 0]
        yy = [(d, v if q == "usd_per" else 1.0 / v) for d, v in B.clean(got.get("yfx:" + c) or []) if v > 0]
        if f and yy:
            last = f[-1][0]
            pts = f + [p for p in yy if p[0] > last]
        else:
            pts = f or yy
        if pts:
            prices[c] = B.despike(pts)
    for mid, pts in prices.items():
        how[mid] = {"first": pts[0][0], "last": pts[-1][0], "points": len(pts)}
    return prices, how


def build(log=print, today=None):
    t0 = time.time()
    cache = get_json(CACHE, {}) or {}
    with ThreadPoolExecutor(2) as ex:
        fi = ex.submit(read_inputs, cache, log)
        fc = ex.submit(read_chains, log)
        got, how = fi.result()
        chains, spots, osrc = fc.result()
    cot, cot_date = read_cot()
    prices, px_how = assemble_prices(got)
    if "SPX" not in prices or len(prices["SPX"]) < 2000:
        raise RuntimeError("missing the S&P 500: cannot build")
    funds = {n: B.clean(got.get("fund:" + n) or []) for n in FUNDS}
    today = today or datetime.now(timezone.utc).date()

    cta = B.build_cta(prices, cot, {n: funds[n] for n in ("DBMF", "KMLM") if funds.get(n)})
    vc = B.build_vol_control(prices["SPX"])
    us10_tr = B.bond_total_return(B.clean(got.get("y:US10") or []), B.BOND_DURATION["US10"])
    comm = B.clean(got.get("cmdx") or [])
    rp = B.build_risk_parity(prices["SPX"], us10_tr, comm)
    rp_check = {}
    if rp:
        daily = B.rp_model_daily(prices["SPX"], us10_tr, comm)
        for n in ("RPAR", "ALLW"):
            if funds.get(n):
                rp_check[n] = B.fund_check(daily, funds[n])

    companies, bb_through = read_buyback_companies()
    buyback = B.buyback_calendar(today, companies) if companies else None
    assets_bn, eq_share, pen_src = pension_inputs(got)
    flow_doc = get_json("data/flow-dates.json") or {}
    traded = (flow_doc.get("pensions") or {}).get("share") or {}
    pension = B.pension_rebalance(prices["SPX"], us10_tr, assets_bn, eq_share, today, PENSION_BOND_SHARE, traded.get("share"))
    pension = B.one_number(pension, flow_doc)
    if pension:
        pension["source"] = pen_src
    idx_assets = B.index_fund_assets(get_json("data/etf-universe/funds.json") or {})
    opex = B.opex_dates(today)
    idx = B.index_events(today)
    oe = B.options_expiry(chains, spots, today)
    events = B.calendar_events(today, opex, idx, idx_assets, oe, buyback, pension)

    markets = cta["markets"]
    spx = next((r for r in markets if r["id"] == "SPX"), None)
    lead = {
        "cta_spx_pos": spx["pos"] if spx else None, "cta_spx_state": spx["state"] if spx else None,
        "cta_spx_bn": spx["notional_bn"] if spx else None,
        "cta_spx_flip": (spx.get("flip") or {}) if spx else None,
        "cta_spx_flows_1d": spx["flows_1d"] if spx else None,
        "cta_equity_bn": next((c["notional_bn"] for c in cta["classes"] if c["cls"] == "eq"), None),
        "cta_gross_bn": B.r2(sum(c["gross_bn"] for c in cta["classes"]), 0),
        "vc_exposure_pct": vc["exposure_pct"] if vc else None, "vc_equity_bn": vc["equity_bn"] if vc else None,
        "vc_down3_bn": next((s["change_bn"] for s in (vc or {}).get("shocks", []) if s["move"] == -3), None),
        "rp_leverage": rp["leverage"] if rp else None,
        "next_event": events[0] if events else None,
        "buyback_blackout_pct": (buyback or {}).get("now", {}).get("blackout_pct") if buyback else None,
    }
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now_iso(), "as_of": prices["SPX"][-1][0],
        "lead": lead,
        "cta": {k: cta[k] for k in ("markets", "classes", "ladder", "scale_k", "model", "fund_check")},
        "vol_control": {k: v for k, v in (vc or {}).items() if k != "history"} or None,
        "risk_parity": ({k: v for k, v in rp.items() if k != "history"} if rp else None),
        "rp_check": rp_check,
        "calendar": {"events": events, "buyback": buyback, "pension": ({k: v for k, v in pension.items() if k != "history"} if pension else None),
                     "index_funds": idx_assets, "options": oe, "buyback_through": bb_through},
        "assumptions": {
            "cta_aum_bn": B.CTA_AUM_BN, "cta_target_vol_pct": 100 * B.CTA_TARGET_VOL,
            "vc_capital_bn": B.VC_CAPITAL_BN, "vc_target_vol_pct": 100 * B.VC_TARGET_VOL, "vc_cap_pct": 100 * B.VC_CAP,
            "rp_capital_bn": B.RP_CAPITAL_BN, "rp_target_vol_pct": 100 * B.RP_TARGET_VOL, "rp_max_leverage": B.RP_MAX_LEV,
            "class_budget_pct": {k: 100 * v for k, v in B.CLASS_BUDGET.items()},
            "pension_assets_bn": B.r2(assets_bn, 0), "pension_eq_share_pct": B.r2(100 * eq_share, 1), "pension_source": pen_src,
        },
        "fund_names": FUND_NAMES,
        "cot_report": cot_date,
        "sources": {"prices": px_how, "inputs": how,
                    "options": {u: {"contracts": len(chains[u]), "spot": spots.get(u), "source": osrc.get(u)} for u in chains}},
        "method": {
            "cta": "Each market's position is the average of four trend signals (one, three, six and twelve months): the move over the window divided by its expected size (daily volatility times the square root of the days), capped at two, so +100%% = fully long. Dollars = an assumed $%.0fbn of trend-following money run at %.0f%% volatility, split 30%% stocks, 30%% bonds, 20%% currencies, 20%% commodities and sized by each market's own volatility. Trigger levels are the prices where the position changes sign tomorrow; the flow table re-runs the model at today's price moved by each step." % (B.CTA_AUM_BN, 100 * B.CTA_TARGET_VOL),
            "vol_control": "A volatility-control fund holds stocks equal to %.0f%% divided by the larger of one- and three-month realized S&P 500 volatility, at most %.0f%%. Dollars at an assumed $%.0fbn." % (100 * B.VC_TARGET_VOL, 100 * B.VC_CAP, B.VC_CAPITAL_BN),
            "risk_parity": "Three assets (S&P 500, 10-year Treasuries, a broad commodity index) each sized by the inverse of its three-month volatility, then the whole mix levered to %.0f%% volatility, at most %.0fx. Dollars at an assumed $%.0fbn. Checked against RPAR and ALLW." % (100 * B.RP_TARGET_VOL, B.RP_MAX_LEV, B.RP_CAPITAL_BN),
            "calendar": "Options expiry = open interest at today's prices for the S&P 500 index, SPY, QQQ and IWM (Cboe's delayed chains, or the Yahoo chains the dealer gamma engine keeps when Cboe can't be reached). Index changes = scheduled dates by each index family's rule and the ETF money tracking it. Pension rebalancing = the stock share a fixed-mix fund would sell or buy back after stocks beat or lag Treasuries since the last month- or quarter-end (an upper bound). Buyback blackout = 35 days before each S&P 500 company's report to 2 days after (the usual rule; each company's own window is not public).",
            "note": "These are model estimates of what rule-based funds hold and must trade, not reported positions."},
        "run_seconds": None,
    }
    hist = {"engine": ENGINE, "generated_at": doc["generated_at"],
            "cta": cta["history"], "cta_model": cta.get("model"),
            "vol_control": (vc or {}).get("history"), "risk_parity": (rp or {}).get("history"),
            "pension": (pension or {}).get("history"), "buyback_days": (buyback or {}).get("days")}
    doc["run_seconds"] = round(time.time() - t0, 1)
    return doc, hist, cache


def log_signal(doc, table=None):
    """One graded call: trend followers at a maximum S&P 500 long with the sell trigger within 3% (DOWN), or at a
    maximum short with the buy trigger within 3% (UP)."""
    lead = doc["lead"]
    pos, flip = lead.get("cta_spx_pos"), lead.get("cta_spx_flip") or {}
    dist = flip.get("dist_pct")
    if pos is None or dist is None or abs(pos) < 80 or abs(dist) > 3:
        return 0
    try:
        from signals_emit import log_signal as emit
        import price_bank
        ser = price_bank.Bank(s3(), S3_BUCKET).equity("SPY")
        px = float(ser.c[-1])
        table = table or boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
        direction = "DOWN" if pos > 0 else "UP"
        ok = emit(table, SIGNAL_TYPE, "SPY", direction, [5, 21], px, confidence=0.5,
                  rationale="Trend model S&P 500 position %s%%, trigger %s%% away, as of %s" % (pos, dist, doc["as_of"]),
                  signal_value=str(pos), metadata={"engine": ENGINE, "as_of": doc["as_of"]})
        return 1 if ok else 0
    except Exception as e:  # noqa: BLE001
        print("[signal] %s" % str(e)[:100])
        return 0


def lambda_handler(event=None, context=None):
    event = event or {}
    doc, hist, cache_out = build()
    dry = bool(event.get("dry_run"))
    sizes = {}
    if not dry or event.get("save_cache"):
        sizes["cache"] = put_json(CACHE, cache_out, cache="no-store", gz=True)
    if not dry:
        sizes["doc"] = put_json(DOCUMENT, doc)
        sizes["history"] = put_json(HISTORY, hist, cache="max-age=3600")
    signals = 0 if dry or event.get("no_signal") else log_signal(doc)
    lead = doc["lead"]
    out = {"ok": True, "dry_run": dry, "as_of": doc["as_of"], "markets": len(doc["cta"]["markets"]),
           "spx_pos": lead["cta_spx_pos"], "spx_bn": lead["cta_spx_bn"], "vc_exposure_pct": lead["vc_exposure_pct"],
           "rp_leverage": lead["rp_leverage"], "events": len(doc["calendar"]["events"]), "sizes": sizes, "signals": signals,
           "fund_check": doc["cta"]["fund_check"], "rp_check": doc["rp_check"],
           "inputs": len(cache_out.get("inputs") or {}), "run_seconds": doc["run_seconds"]}
    if dry and event.get("return_doc"):
        out["doc"] = doc
    print(json.dumps(out, default=str)[:3000])
    return out
