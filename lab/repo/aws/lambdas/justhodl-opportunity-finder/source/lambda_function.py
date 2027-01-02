"""justhodl-opportunity-finder - big upside, small downside bets across every asset class, with tested odds.

One rule for every method so the records compare: from a month-end close, stop = close x (1 - 0.75 x three-month
volatility), target = close + 2 x (close - stop), and the bet is judged by what came first within 63 trading days
(target +2R, stop -1R, otherwise the move at the end in R). Every method is checked on 1996-2010 and again on 2011
on (out of sample), misses included. Methods:
  cheap options (implied vol low next to realised), history of similar setups (analogs), extremes (washout, deep
  drawdown, speculators most short, market mood most fearful, panic implied vol), uptrend with calm volatility,
  carry (currencies and bonds), margin of safety (cheap against its own valuation history), and a machine-learning
  ensemble (logistic + boosted stumps) refit every January on outcomes already known, run here on AWS only.

Reads (no new paid data): the asset performance bank (asset-performance-bank/v2/, FMP closes), Yahoo adjusted
closes for funds (dividends count) and Cboe volatility indexes, the CFTC bank (legacy reports), FRED rates and
spreads, the smart money mood history, Damodaran's implied equity premium. Writes:
  data/opportunity-finder.json              today's list, method records, ML years, calibration
  data/opportunity-finder/signals.json      the feed the asset picker and the risk-versus-reward meter read
  data/opportunity-finder/history.json      monthly breadth since 1996
  data/opportunity-finder/a/<sym>.json      one asset's monthly record since 1996
  opportunity-finder-bank/cache.json.gz     private: side series and fitted models
"""
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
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

import market_symbols as MS
import of_build as B

ENGINE = "justhodl-opportunity-finder"
VERSION = "1.1.0"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/opportunity-finder.json"
SIGNALS = "data/opportunity-finder/signals.json"
HISTORY = "data/opportunity-finder/history.json"
DETAIL = "data/opportunity-finder/a/%s.json"
STATE = "data/opportunity-finder/_state.json"


def file_name(sym):
    """Plain file name for one asset: letters, digits, dot, dash; anything else becomes _ (^GSPC -> _GSPC).
    The site refuses an address with %5E, so ^ and = never go in a key."""
    return re.sub(r"[^A-Za-z0-9.-]", "_", sym)
CACHE = "opportunity-finder-bank/cache.json.gz"
AP_DOC = "data/asset-performance.json"
AP_BANK = "asset-performance-bank/v2/%s.json.gz"
FRED_START = "1990-01-01"

# Cboe volatility indexes (Yahoo) -> the asset each prices
VOL_INDEX = {"^VIX": ["^GSPC", "SPY", "IVV", "VOO", "RSP"], "^VXN": ["^NDX", "QQQ"], "^RVX": ["^RUT", "IWM"],
             "^VXD": ["^DJI"], "^GVZ": ["GCUSD", "GLD", "IAU"], "^OVX": ["CLUSD"], "^VXEEM": ["EEM", "IEMG", "VWO"],
             "^VXSLV": ["SIUSD", "SLV"], "^EVZ": ["EURUSD"], "^VXGDX": ["GDX"], "^VXXLE": ["XLE"], "^VXAPL": ["AAPL"],
             "^VXAZN": ["AMZN"], "^VXGOG": ["GOOGL", "GOOG"], "^VXGS": ["GS"], "^VXIBM": ["IBM"], "^VXTLT": ["TLT"],
             "^VXFXI": ["FXI"], "^VXEWZ": ["EWZ"]}
# CFTC legacy report codes -> assets (net speculator position as a share of open interest)
COT = {"13874A": ["^GSPC", "SPY", "IVV", "VOO"], "209742": ["^NDX", "QQQ"], "239742": ["^RUT", "IWM"],
       "088691": ["GCUSD", "GLD", "IAU"], "084691": ["SIUSD", "SLV"], "085692": ["HGUSD"], "076651": ["PLUSD"],
       "075651": ["PAUSD"], "067651": ["CLUSD"], "023651": ["NGUSD"], "002602": ["ZCUSX"], "001602": ["KEUSX"],
       "005602": ["ZSUSX"], "083731": ["KCUSX"], "073732": ["CCUSD"], "080732": ["SBUSX"], "033661": ["CTUSX"],
       "057642": ["LEUSX"], "043602": ["IEF"], "020601": ["TLT"], "097741": ["USDJPY"], "099741": ["EURUSD"],
       "096742": ["GBPUSD"], "092741": ["USDCHF"], "090741": ["USDCAD"], "232741": ["AUDUSD"], "095741": ["USDMXN"],
       "102741": ["USDBRL"], "098662": ["DX-Y.NYB"], "133741": ["BTCUSD"], "146021": ["ETHUSD"]}
COT_SIGN = {}   # all +1: currencies are read as their value in dollars, the same side as the currency future
# carry in % a year: bonds = yield minus 3-month bill (daily FRED), currencies = 3-month rate abroad minus the US one
BOND_CARRY = {"TLT": "DGS20", "IEF": "DGS10", "SHY": "DGS2", "AGG": "DGS5", "LQD": "BAMLC0A0CMEY",
              "HYG": "BAMLH0A0HYM2EY", "EMB": "BAMLEMCBPIEY"}
FX_RATE = {"USDJPY": "IR3TIB01JPM156N", "EURUSD": "IR3TIB01EZM156N", "GBPUSD": "IR3TIB01GBM156N",
           "USDCHF": "IR3TIB01CHM156N", "USDCAD": "IR3TIB01CAM156N", "AUDUSD": "IR3TIB01AUM156N",
           "USDMXN": "IR3TIB01MXM156N", "USDKRW": "IR3TIB01KRM156N", "USDINR": "IR3TIB01INM156N",
           "USDCNY": "IR3TIB01CNM156N", "USDBRL": "IR3TIB01BRM156N"}
US_3M = "DTB3"
US_3M_MONTHLY = "IR3TIB01USM156N"
EQUITY_KINDS = ("index", "stock")
EQUITY_GROUPS = ("key", "stocks", "us", "sectors", "world", "etfs")
EQUITY_FUND_HINT = ("stock", "equity", "s&p", "nasdaq", "russell", "dow", "growth", "value", "momentum", "quality",
                    "volatility", "sector", "technology", "semiconductor", "software", "biotech", "bank", "energy",
                    "health", "industrial", "consumer", "utilit", "real estate", "material", "financial", "communication",
                    "homebuild", "aerospace", "oil and gas", "world", "emerging", "developed", "500", "total market")

_S3 = None
YAHOO = {"fails": 0, "off": False, "budget_end": None}   # one run's Yahoo state: stop after 8 straight failures
YAHOO_TRIP = 8


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=24))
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


def to_day(iso):
    return datetime.strptime(str(iso)[:10], "%Y-%m-%d").date()


def is_daily(pts):
    if not pts or len(pts) < 200:
        return False
    tail = [to_day(d) for d, _ in pts[-260:]]
    gaps = sorted((b - a).days for a, b in zip(tail, tail[1:]))
    return bool(gaps) and gaps[len(gaps) // 2] <= 3


def yahoo_daily(sym, adjusted=True):
    if YAHOO["off"]:
        raise RuntimeError("yahoo skipped this run (%d straight failures)" % YAHOO_TRIP)
    if YAHOO["budget_end"] and time.time() > YAHOO["budget_end"]:
        raise RuntimeError("yahoo skipped: time budget for downloads used")
    try:
        out = _yahoo_daily(sym, adjusted)
    except Exception:
        YAHOO["fails"] += 1
        if YAHOO["fails"] >= YAHOO_TRIP:
            YAHOO["off"] = True
        raise
    YAHOO["fails"] = 0
    return out


def _yahoo_daily(sym, adjusted=True):
    u = ("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1d&events=history"
         % (urllib.parse.quote(sym), int(time.time()) + 86400))
    last = None
    for host in ("query1", "query2"):
        try:
            j = json.loads(_http(u.replace("query1", host), timeout=20))
            r0 = (j.get("chart", {}).get("result") or [{}])[0]
            ts = r0.get("timestamp") or []
            ind = r0.get("indicators") or {}
            cl = (ind.get("quote") or [{}])[0].get("close") or []
            adj = ((ind.get("adjclose") or [{}])[0] or {}).get("adjclose") or []
            src = adj if adjusted and len(adj) == len(ts) and sum(1 for x in adj if x) > len(ts) * 0.9 else cl
            out = [(datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat(), float(c))
                   for t, c in zip(ts, src) if c is not None]
            if is_daily(out):
                return out
            last = "%d bars, not daily" % len(out)
        except Exception as e:  # noqa: BLE001
            last = e
    raise RuntimeError("yahoo %s: %s" % (sym, str(last)[:80]))


def splice(old, new):
    """older series up to the last shared day, then the newer series scaled to meet it."""
    if not old:
        return new
    if not new:
        return old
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


def fred(sid, key, log):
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
    try:
        raw = _http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, FRED_START), timeout=60)
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception as e:  # noqa: BLE001
        log("[fred] %s: %s" % (sid, str(e)[:80]))
        return []


def shift(pts, days):
    """move each point to the day it was known (release lag)."""
    out = []
    for d, v in pts:
        try:
            out.append(((to_day(d) + timedelta(days=days)).isoformat(), v))
        except ValueError:
            pass
    return out


# ---------------------------------------------------------------------------------------------------- universe
def universe(log):
    """[{sym, name, group, group_name, kind}] from the asset performance document, S&P 500 first."""
    doc = get_json(AP_DOC) or {}
    seen, out = set(), []
    names = {}
    for a in doc.get("assets") or []:
        if isinstance(a, dict) and a.get("s"):
            names[a["s"]] = (a.get("n") or a.get("name"), a.get("k") or a.get("kind"))
    for g in doc.get("groups") or []:
        gid, gname = g.get("id"), g.get("name")
        items = g.get("syms") or g.get("rows") or g.get("assets") or g.get("members") or []
        for it in items:
            if isinstance(it, dict):
                s = it.get("s") or it.get("sym")
                n, k = it.get("n") or it.get("name"), it.get("k") or it.get("kind")
            elif isinstance(it, (list, tuple)) and it:
                s = it[0]
                n = it[1] if len(it) > 1 else None
                k = it[2] if len(it) > 2 else None
            else:
                s, n, k = it, None, None
            if not s or s in seen:
                continue
            seen.add(s)
            nn, kk = names.get(s, (None, None))
            out.append({"sym": s, "name": n or nn or s, "group": gid, "group_name": gname, "kind": k or kk or "fund"})
    gname_of = {g.get("id"): g.get("name") for g in doc.get("groups") or [] if isinstance(g, dict)}
    for a in doc.get("assets") or []:              # the S&P 500 (and anything a group leaves out) is in assets only
        if isinstance(a, dict) and a.get("s") and a["s"] not in seen:
            seen.add(a["s"])
            out.append({"sym": a["s"], "name": a.get("n") or a["s"], "group": a.get("g"), "group_name": gname_of.get(a.get("g")),
                        "kind": a.get("k") or "fund"})
    log("[of] universe %d symbols from %s" % (len(out), AP_DOC))
    out.sort(key=lambda a: a["sym"] != B.SPX)
    return out


def equity_like(a):
    if a["group"] in ("bonds", "metals", "commod", "crypto", "fx") or a["sym"] == "DX-Y.NYB":
        return False
    if a["kind"] in EQUITY_KINDS:
        return True
    if a["kind"] != "fund":
        return False
    n = (a.get("name") or "").lower()
    if any(w in n for w in ("bond", "treasur", "gold", "silver", "commodit", "bitcoin", "ether", "municipal", "corporate")):
        return False
    return a["group"] in EQUITY_GROUPS or any(w in n for w in EQUITY_FUND_HINT)


def read_prices(assets, cache, log):
    """closes per asset: the bank (FMP), and for funds Yahoo adjusted closes (dividends count), refreshed weekly."""
    held = cache.setdefault("yadj", {})
    today = date.today().isoformat()
    week_ago = (date.today() - timedelta(days=7)).isoformat()

    def one(a):
        s = a["sym"]
        doc = get_json(AP_BANK % urllib.parse.quote(s, safe="")) or {}
        rows = [(r[0], float(r[1])) for r in doc.get("rows") or [] if r and r[1] is not None]
        src = doc.get("src") or "bank"
        if a["kind"] == "fx" and s.startswith("USD"):
            rows = [(d, 1.0 / c) for d, c in rows if c]
        # every asset on the same Monday to Friday calendar: a coin's weekends and a metal future's Sunday session would
        # otherwise make "63 days" two months instead of three and shrink the measured volatility
        rows = [(d, c) for d, c in rows if date.fromisoformat(d[:10]).weekday() < 5]
        if a["kind"] == "fund":
            h = held.get(s) or {}
            ys = h.get("pts")
            if not ys or (h.get("at") or "") < week_ago:
                try:
                    ys = yahoo_daily(s)
                    h = {"at": today, "pts": [[d, round(c, 6)] for d, c in ys]}
                except Exception as e:  # noqa: BLE001
                    h = h or {}
                    h["err"] = str(e)[:80]
            if h.get("pts"):
                ys = [(d, c) for d, c in h["pts"]]
                rows = splice(ys, rows) if rows else ys
                src = "yahoo adjusted + " + src
            return s, rows, src, h
        return s, rows, src, None

    got = {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for s, rows, src, h in pool.map(one, assets):
            got[s] = (rows, src)
            if h is not None:
                held[s] = h
    log("[of] prices: %d of %d with 400+ days" % (sum(1 for r, _ in got.values() if len(r) >= 400), len(assets)))
    return got


def read_vol_indexes(cache, log):
    held = cache.setdefault("ivx", {})
    today = date.today().isoformat()

    def one(ix):
        h = held.get(ix) or {}
        if h.get("at") == today and h.get("pts"):
            return ix, h
        try:
            pts = yahoo_daily(ix, adjusted=False)
            return ix, {"at": today, "pts": [[d, round(c, 3)] for d, c in pts]}
        except Exception as e:  # noqa: BLE001
            log("[ivx] %s: %s" % (ix, str(e)[:60]))
            return ix, h
    with ThreadPoolExecutor(max_workers=8) as pool:
        for ix, h in pool.map(one, list(VOL_INDEX)):
            if h:
                held[ix] = h
    out = {}
    for ix, syms in VOL_INDEX.items():
        pts = [(d, v) for d, v in (held.get(ix) or {}).get("pts") or []]
        if len(pts) > 250:
            for s in syms:
                out[s] = pts
    log("[ivx] %d vol indexes, %d assets" % (sum(1 for ix in VOL_INDEX if (held.get(ix) or {}).get("pts")), len(out)))
    return out


def read_cot(cache, log):
    try:
        import cftc_bank_read as C
    except Exception as e:  # noqa: BLE001
        log("[cot] reader missing: %s" % e)
        return {}
    bank = C.Bank(s3(), S3_BUCKET)
    held = cache.setdefault("cot_years", {})
    try:
        years = sorted(bank.years("legacy"))
    except Exception as e:  # noqa: BLE001
        log("[cot] years: %s" % str(e)[:80])
        years = sorted(int(y) for y in held)
    codes = list(COT)
    rows = []
    newest = years[-1] if years else 0
    for y in years:
        ys = str(y)
        if ys in held and y < newest - 1:
            rows.extend(held[ys])
            continue
        try:
            got = bank.year_rows("legacy", y, codes)
        except Exception as e:  # noqa: BLE001
            log("[cot] %s: %s" % (y, str(e)[:60]))
            rows.extend(held.get(ys) or [])
            continue
        slim = []
        for code, rr in got.items():
            for r in rr:
                slim.append([code, (r.get("report_date_as_yyyy_mm_dd") or "")[:10], r.get("noncomm_positions_long_all"),
                             r.get("noncomm_positions_short_all"), r.get("open_interest_all")])
        held[ys] = slim
        rows.extend(slim)
    by = {}
    for code, d, lo, sh, oi in rows:
        try:
            lo, sh, oi = float(lo), float(sh), float(oi)
        except (TypeError, ValueError):
            continue
        if d and oi > 0:
            by.setdefault(code, {})[d] = (lo - sh) / oi
    out = {}
    for code, syms in COT.items():
        pts = shift(sorted(by.get(code, {}).items()), 3)       # Tuesday positions, out on Friday
        if len(pts) < 150:
            continue
        for s in syms:
            out[s] = [(d, v * COT_SIGN.get(s, 1.0)) for d, v in pts]
    log("[cot] %d markets, %d assets" % (len(by), len(out)))
    return out


def read_carry(assets, cache, log):
    """bonds: yield minus the 3-month bill; currencies: 3-month rate abroad minus the US one (in the asset's
    direction: a currency's value in dollars, so higher rates abroad = positive carry)."""
    key = fred_key()
    held = cache.setdefault("fred", {})
    today = date.today().isoformat()
    want = set(BOND_CARRY.values()) | set(FX_RATE.values()) | {US_3M, US_3M_MONTHLY}

    def one(sid):
        h = held.get(sid) or {}
        if h.get("at") == today and h.get("pts"):
            return sid, h
        pts = fred(sid, key, log)
        if pts:
            return sid, {"at": today, "pts": [[d, v] for d, v in pts]}
        return sid, h
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sid, h in pool.map(one, sorted(want)):
            if h:
                held[sid] = h
    ser = {sid: [(d, v) for d, v in (held.get(sid) or {}).get("pts") or []] for sid in want}
    syms = {a["sym"] for a in assets}
    out = {}
    bill = shift(ser.get(US_3M) or [], 1)
    for s, sid in BOND_CARRY.items():
        if s in syms and ser.get(sid) and bill:
            y = shift(ser[sid], 1)
            out[s] = _diff(y, bill)
    us_m = shift(ser.get(US_3M_MONTHLY) or [], 45)
    for s, sid in FX_RATE.items():
        if s in syms and ser.get(sid) and us_m:
            out[s] = _diff(shift(ser[sid], 45), us_m)       # monthly OECD rates come out about six weeks later
    log("[carry] %d assets" % len(out))
    return out


def _diff(a, b):
    out = []
    for d, v in a:
        w = B.last_on_or_before(b, d)
        if w is not None:
            out.append((d, round(v - w, 4)))
    return out


def read_mood(assets, log):
    """market mood (0 fearful .. 100 greedy) since 1990 from the smart money reads history; the equity assets use
    it as a fear gauge."""
    pts = []
    for key in ("data/smart-money-reads/history.json", "data/smart-money-reads.json"):
        doc = get_json(key)
        pts = _mood_points(doc)
        if len(pts) > 100:
            break
    if len(pts) <= 100:
        log("[mood] no history read")
        return {}
    pts = shift(sorted(pts), 1)
    out = {a["sym"]: pts for a in assets if equity_like(a)}
    log("[mood] %d points from %s, %d assets" % (len(pts), pts[0][0], len(out)))
    return out


def _mood_points(doc):
    """the smart money reads history is columnar: {"weeks": [Friday dates], "cols": {"mood": [...]}}; older shapes
    (a list of {date, mood} or [date, value]) are still read."""
    if not doc:
        return []
    if isinstance(doc, dict) and isinstance(doc.get("weeks"), list) and isinstance((doc.get("cols") or {}).get("mood"), list):
        return [(str(d)[:10], float(v)) for d, v in zip(doc["weeks"], doc["cols"]["mood"])
                if isinstance(d, str) and len(d) >= 10 and isinstance(v, (int, float))]
    cands = [doc] if isinstance(doc, list) else [v for v in (doc.values() if isinstance(doc, dict) else []) if isinstance(v, list)]
    best = []
    for lst in cands:
        pts = []
        for it in lst:
            if isinstance(it, dict):
                d = it.get("date") or it.get("d") or it.get("week") or it.get("t")
                v = None
                for k in ("mood", "score", "value", "v", "read"):
                    if isinstance(it.get(k), (int, float)):
                        v = it[k]
                        break
            elif isinstance(it, (list, tuple)) and len(it) >= 2:
                d, v = it[0], it[1]
            else:
                continue
            if isinstance(d, str) and len(d) >= 10 and isinstance(v, (int, float)):
                pts.append((d[:10], float(v)))
        if len(pts) > len(best):
            best = pts
    return best


VALUE_ASSETS = ("^GSPC", "SPY", "IVV", "VOO", "RSP", "^DJI", "^NDX", "QQQ")


def read_value(assets, log):
    """margin of safety for the S&P 500 and US stock funds: Damodaran's implied equity risk premium (higher =
    cheaper). Year ends from his yearly sheet (1960 on, FCFE premium), then his start-of-month sheet (September 2008
    on, the same trailing cash measure where his file has it)."""
    doc = get_json("data/equity-risk-premium.json")
    pts = _erp_points(doc)
    if len(pts) < 30:
        log("[value] no premium history read (%d points)" % len(pts))
        return {}
    out = {a["sym"]: pts for a in assets if a["sym"] in VALUE_ASSETS}
    log("[value] %d premium points from %s to %s, %d assets" % (len(pts), pts[0][0], pts[-1][0], len(out)))
    return out


def _erp_points(doc):
    """[(date known, premium in percent)] from data/equity-risk-premium.json (justhodl-damodaran)."""
    if not isinstance(doc, dict):
        return []
    pts = {}
    ann = doc.get("annual") or {}
    cols = [str(c.get("label") or c.get("key") or "").lower() for c in ann.get("cols") or []]
    j = None
    for pat in ("implied premium (fcfe)", "implied premium (fcfe", "fcfe", "implied premium"):
        hit = [i for i, lab in enumerate(cols) if pat in lab and "sustain" not in lab]
        if hit:
            j = hit[0]
            break
    if j is not None:
        for r in ann.get("rows") or []:
            if isinstance(r, list) and len(r) > j and isinstance(r[0], int) and isinstance(r[j], (int, float)):
                pts["%04d-01-10" % (r[0] + 1)] = r[j] * 100.0          # a year's premium is out early the next January
    mon = doc.get("monthly") or {}
    keys = [c.get("key") for c in mon.get("cols") or []]
    mc = mon.get("measure_columns") or {}
    col = mc.get("cash_yield") or mc.get("sustainable_payout")
    if col in keys:
        k = keys.index(col)
        for r in mon.get("rows") or []:
            if isinstance(r, list) and len(r) > k and isinstance(r[0], str) and isinstance(r[k], (int, float)):
                d = r[0][:10]
                pts[(date.fromisoformat(d) + timedelta(days=5)).isoformat() if len(d) == 10 else d] = r[k] * 100.0
    return sorted(pts.items())


# ---------------------------------------------------------------------------------------------------- build
def build(event=None, log=print, deadline=None):
    """deadline: epoch seconds by which the documents must be ready to write (the handler leaves ~90 s to write)."""
    event = event or {}
    t0 = time.time()
    deadline = deadline or (t0 + 780)
    YAHOO.update({"fails": 0, "off": False, "budget_end": t0 + float(event.get("download_budget") or 330)})
    tick = [t0]

    def lap(what):
        now = time.time()
        log("[time] %s %.1fs (run %.0fs)" % (what, now - tick[0], now - t0))
        tick[0] = now
    cache = get_json(CACHE) or {}
    assets = universe(log)
    if event.get("limit"):
        assets = assets[: int(event["limit"])]
    prices = read_prices(assets, cache, log)
    lap("prices")
    for a in assets:
        a["rows"], a["src"] = prices.get(a["sym"], ([], "none"))
    side = {"ivx": read_vol_indexes(cache, log), "cot": read_cot(cache, log), "carry": read_carry(assets, cache, log),
            "mood": read_mood(assets, log), "val": read_value(assets, log)}
    lap("side series")
    if YAHOO["off"] or YAHOO["fails"]:
        log("[yahoo] %s" % ("turned off after %d straight failures" % YAHOO_TRIP if YAHOO["off"] else "%d failures" % YAHOO["fails"]))
    if not event.get("dry_run") and event.get("save_early", True):
        try:                                   # downloads kept even if a later step runs out of time
            put_json(CACHE, cache, cache="no-store", gz=True)
            lap("cache saved")
        except Exception as e:  # noqa: BLE001
            log("[of] early cache save: %s" % str(e)[:80])
    as_currencies(assets, side)
    spx = next((a for a in assets if a["sym"] == B.SPX), None)
    as_of = (spx["rows"][-1][0] if spx and spx["rows"] else date.today().isoformat())
    ml_cache = cache.setdefault("ml", {})
    doc, signals, hist, detail = B.assemble([a for a in assets if a["rows"]], side, as_of, ml_cache=ml_cache, log=log,
                                            deadline=deadline)
    lap("assemble")
    gen = now_iso()
    srcs = {}
    for a in assets:
        srcs[a["src"]] = srcs.get(a["src"], 0) + 1
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": gen,
                "groups": [{"id": g, "name": n} for g, n in _groups(assets)],
                "coverage": {"assets": len(assets), "scored": len(doc["rows"]),
                             "left_out": [a["sym"] for a in assets if not any(r["s"] == a["sym"] for r in doc["rows"])],
                             "price_sources": srcs,
                             "side": {k: len(v) for k, v in side.items()}},
                "rule": {"horizon_days": B.H, "stop": "close x (1 - %.2f x 3-month volatility)" % B.STOP_K,
                         "target": "close + %.0f x (close - stop)" % B.REWARD,
                         "score": "+2 when the target comes first, -1 when the stop comes first, else the move at "
                                  "the end in units of the stop distance",
                         "test": "chosen on 1996-2010, checked on 2011 to now; ML refit each January on outcomes "
                                 "known before it"},
                "sources": ["Asset performance bank (FMP closes)", "Yahoo Finance adjusted closes for funds",
                            "Cboe volatility indexes via Yahoo Finance", "CFTC Commitments of Traders (legacy)",
                            "FRED (Treasury yields, ICE BofA effective yields, OECD 3-month rates)",
                            "JustHodl smart money mood history", "Damodaran implied equity risk premium"],
                "run_seconds": round(time.time() - t0, 1)})
    signals.update({"engine": ENGINE, "version": VERSION, "generated_at": gen,
                    "note": "Each row: price now, stop and target from the shared rule, odds of reaching the target "
                            "first (ML calibrated out of sample), methods on today that passed the out-of-sample "
                            "check. Read by the asset picker and the risk versus reward meter."})
    names = {a["sym"]: a["name"] for a in assets}
    hdoc = {"engine": ENGINE, "generated_at": gen, "as_of": as_of, "months": hist,
            "note": "Each month since 1996: assets scored and how many had at least one proven method on."}
    return doc, signals, hdoc, detail, names, cache


def as_currencies(assets, side):
    """a USDJPY row was priced as dollars per yen above, so it is published as what it is, "FX:JPY": under the pair's own name
    a buy of the yen read as a buy of the dollar everywhere else."""
    for a in assets:
        s = a["sym"]
        if a["kind"] != "fx" or not s.startswith("USD") or not MS.is_pair(s):
            continue
        n = MS.fx_id(s)
        for ser in side.values():
            if isinstance(ser, dict) and s in ser:
                ser[n] = ser.pop(s)
        a["sym"], a["name"], a["pair"] = n, MS.fx_name(n), s


def _groups(assets):
    seen = []
    for a in assets:
        if (a["group"], a["group_name"]) not in seen:
            seen.append((a["group"], a["group_name"]))
    return seen


def lambda_handler(event=None, context=None):
    event = event or {}
    deadline = None
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        deadline = time.time() + context.get_remaining_time_in_millis() / 1000.0 - 120
    doc, signals, hdoc, detail, names, cache = build(event, deadline=deadline)
    dry = bool(event.get("dry_run"))
    sizes = {}
    if not dry or event.get("save_cache"):
        sizes["cache"] = put_json(CACHE, cache, cache="no-store", gz=True)
    if not dry:
        sizes["doc"] = put_json(DOCUMENT, doc)
        sizes["signals"] = put_json(SIGNALS, signals)
        sizes["history"] = put_json(HISTORY, hdoc, cache="max-age=3600")
        n = 0
        for s, rs in detail.items():
            put_json(DETAIL % file_name(s), {"s": s, "n": names.get(s, s), "as_of": doc["as_of"],
                                                               "rows": rs}, cache="max-age=3600")
            n += 1
        sizes["detail_docs"] = n
        put_json(STATE, {"engine": ENGINE, "version": VERSION, "at": doc["generated_at"], "as_of": doc["as_of"],
                         "scored": len(doc["rows"]), "passed": doc["passed"], "run_seconds": doc["run_seconds"]},
                 cache="no-store")
    out = {"ok": True, "dry_run": dry, "as_of": doc["as_of"], "scored": len(doc["rows"]), "passed": doc["passed"],
           "methods": {m["id"]: {"in": m["record"].get("in", {}).get("n"), "out": m["record"].get("out", {}).get("n"),
                                 "edge_out": m["record"].get("edge_out"), "now": len(m["now"])} for m in doc["methods"]},
           "ml_years": len(doc["ml"]["years"]), "coverage": doc["coverage"]["side"], "sizes": sizes,
           "run_seconds": doc["run_seconds"]}
    if dry and event.get("return_doc"):
        out["doc"] = doc
    print(json.dumps(out)[:3000])
    return out
