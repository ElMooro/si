"""justhodl-carry-trade - the world's carry trades, whether they are pumping money into markets or pulling it out, and
how close they are to unwinding.

Khalid, 2026-12-16: "Creat an engine and a page and a heatmap that tracks carry trade world wide and also it should
track carry trade fueling liquidity into global markets or unwinding sucking liquidity outnof global markets. Pay
close attention to factors that lead to unwind of carry trade"

Free sources only, all already used elsewhere in the system:
  - FRED (Federal Reserve H.10 daily exchange rates since 1971; OECD 3-month interbank and call rates by country,
    monthly; VIX; Moody's Baa spread; US 2-year Treasury)
  - Yahoo Finance daily FX for the currencies H.10 does not carry (lira, zloty, forint, koruna, shekel, Chilean and
    Colombian peso, rupiah) and for the days H.10 has not published yet; S&P 500, Nikkei and emerging markets
  - Japan's Ministry of Finance 2-year JGB yield (the system's official-yields warehouse)
  - CFTC Commitments of Traders, large speculators in yen, franc, euro, pound, Aussie, kiwi, loonie, peso, real and
    rand futures since 1995 (the system's CFTC bank)

Writes data/carry-trade.json (everything the page draws), data/carry-trade/history.json (weekly since 1995) and the
inputs cache data/carry-trade/_cache.json.gz. Logs one graded signal on SPY when the unwind warning is on. Asks no
paid provider and no AI.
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
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

import ct_build as B
import yahoo_currency

ENGINE = "justhodl-carry-trade"
VERSION = "1.1.0"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/carry-trade.json"
HISTORY = "data/carry-trade/history.json"
CACHE = "data/carry-trade/_cache.json.gz"
PROXY = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
FRED_START = "1994-01-01"
SIGNAL_TYPE = "carry_unwind"

# FRED H.10: (series, how quoted). "per_usd" = currency units per dollar; "usd_per" = dollars per unit.
FRED_FX = {
    "JPY": ("DEXJPUS", "per_usd"), "CHF": ("DEXSZUS", "per_usd"), "CAD": ("DEXCAUS", "per_usd"),
    "SEK": ("DEXSDUS", "per_usd"), "NOK": ("DEXNOUS", "per_usd"), "MXN": ("DEXMXUS", "per_usd"),
    "BRL": ("DEXBZUS", "per_usd"), "ZAR": ("DEXSFUS", "per_usd"), "INR": ("DEXINUS", "per_usd"),
    "KRW": ("DEXKOUS", "per_usd"), "CNY": ("DEXCHUS", "per_usd"), "DKK": ("DEXDNUS", "per_usd"),
    "AUD": ("DEXUSAL", "usd_per"), "NZD": ("DEXUSNZ", "usd_per"), "GBP": ("DEXUSUK", "usd_per"),
    "EUR": ("DEXUSEU", "usd_per"),
}
DEM_PER_EUR = 1.95583           # the fixed conversion rate: euro history before 1999 from the Deutsche mark (DEXGEUS)
YAHOO_FX = {c: ("%s=X" % c, "per_usd") for c in ("JPY", "CHF", "CAD", "SEK", "NOK", "MXN", "BRL", "CLP", "COP", "ZAR", "TRY",
                                                 "PLN", "HUF", "CZK", "ILS", "INR", "IDR", "KRW", "CNY", "DKK")}
YAHOO_FX.update({"AUD": ("AUDUSD=X", "usd_per"), "NZD": ("NZDUSD=X", "usd_per"), "GBP": ("GBPUSD=X", "usd_per"),
                 "EUR": ("EURUSD=X", "usd_per")})
# OECD short rates on FRED by currency: 3-month interbank first, the call (overnight) rate when that is missing or stale
OECD_CC = {"USD": "US", "JPY": "JP", "CHF": "CH", "EUR": "EZ", "GBP": "GB", "SEK": "SE", "NOK": "NO", "AUD": "AU",
           "NZD": "NZ", "CAD": "CA", "MXN": "MX", "BRL": "BR", "CLP": "CL", "COP": "CO", "ZAR": "ZA", "TRY": "TR",
           "PLN": "PL", "HUF": "HU", "CZK": "CZ", "ILS": "IL", "INR": "IN", "IDR": "ID", "KRW": "KR", "CNY": "CN", "DKK": "DK"}
STRESS_FRED = {"vix": "VIXCLS", "credit": "BAA10Y", "us2y": "DGS2", "ffr": "DFF"}
MARKETS = [("S&P 500", "^GSPC"), ("Nikkei 225", "^N225"), ("Emerging markets (EEM)", "EEM"), ("Nasdaq", "^IXIC"),
           ("High yield bonds (HYG)", "HYG"), ("Gold", "GC=F")]
CFTC = {"JPY": "097741", "CHF": "092741", "EUR": "099741", "GBP": "096742", "AUD": "232741", "NZD": "112741",
        "CAD": "090741", "MXN": "095741", "BRL": "102741", "ZAR": "122741"}
PAID = [
    {"name": "FX option implied volatility and risk reversals", "who": "Bloomberg Terminal or LSEG Workspace",
     "price": "about $30,000 a year (Bloomberg); LSEG Workspace about $20,000+ a year",
     "why": "Option-implied yen volatility and the price of yen calls (risk reversals) usually jump days before a spot unwind."},
    {"name": "Cross-currency basis (yen and dollar funding cost)", "who": "Bloomberg / LSEG, or CME FX futures data via CME DataMine",
     "price": "terminal as above; CME DataMine priced per dataset on request",
     "why": "Shows when borrowing dollars against yen gets expensive, a funding strain that often comes with unwinds."},
    {"name": "Japanese margin FX retail positioning (Mrs. Watanabe)", "who": "Tokyo Financial Exchange (Click Kabu 365) data and broker feeds",
     "price": "paid data subscription (yen pricing on request)",
     "why": "Japanese retail traders hold large carry longs; their positions are a second crowding measure beside the CFTC."},
]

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
    """True when the points are daily bars. Yahoo quietly hands back monthly bars for range=max on some symbols."""
    if not pts or len(pts) < 200:
        return False
    tail = [to_day(d) for d, _ in pts[-260:]]
    gaps = sorted((b - a).days for a, b in zip(tail, tail[1:]))
    return bool(gaps) and gaps[len(gaps) // 2] <= 3


def to_day(iso):
    return datetime.strptime(str(iso)[:10], "%Y-%m-%d").date()


def yahoo_daily(sym):
    """[(iso, close)] oldest first: dividend-adjusted where Yahoo gives it. period1/period2, not range=max, so the bars stay daily."""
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
            src = adj if len(adj) == len(ts) and sum(1 for x in adj if x) > len(ts) * 0.9 else cl
            if yahoo_currency.is_currency(sym):                     # Yahoo closes a currency's day where it opened
                ts, src = yahoo_currency.own_days(sym, ts, (ind.get("quote") or [{}])[0])
            out = []
            for t, c in zip(ts, src):
                if c is None:
                    continue
                out.append((datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat(), float(c)))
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
    out = sorted(out)
    if not is_daily(out):
        raise RuntimeError("proxy %s: %d bars, not daily" % (sym, len(out)))
    return out


def bank_daily(sym):
    """Price bank (Polygon closes since 2021) as the last resort."""
    import price_bank
    ser = price_bank.Bank(s3(), S3_BUCKET).equity(sym)
    if ser is None or not len(ser):
        raise RuntimeError("bank %s: none" % sym)
    return [(datetime.fromtimestamp(t / 1000, tz=timezone.utc).date().isoformat(), float(c)) for t, c in zip(ser.t, ser.c)]


def deep_spx():
    doc = get_json("data/spx-history-deep.json") or {}
    pts = [(d, float(v)) for d, v in doc.get("points") or [] if v is not None]
    if len(pts) < 1000:
        raise RuntimeError("deep S&P file short")
    return pts


def splice(old, new):
    """Lay a newer, shorter read over a longer cached history: the cache up to the last day both share, then the new
    read scaled to meet it (adjusted closes from two sources can differ by a constant factor)."""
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


def to_usd_per(pts, how):
    out = []
    for d, v in pts:
        if v is None or v <= 0:
            continue
        out.append((d, v if how == "usd_per" else 1.0 / v))
    return B.despike(out)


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
    return sorted(out)


def read_inputs(cache, log):
    key = fred_key()
    held = cache.get("inputs") or {}
    jobs = {}
    for c, (sid, _) in FRED_FX.items():
        jobs["fx:" + c] = ("fred", sid)
    jobs["fx:DEM"] = ("fred", "DEXGEUS")
    for c, cc in OECD_CC.items():
        jobs["r3:" + c] = ("fred", "IR3TIB01%sM156N" % cc)
        jobs["rc:" + c] = ("fred", "IRSTCI01%sM156N" % cc)
    jobs["r3:DEM"] = ("fred", "IR3TIB01DEM156N")
    jobs["ecb:dfr"] = ("fred", "ECBDFR")          # ECB deposit rate, daily: carries the euro on after OECD's 3-month series stops
    for k, sid in STRESS_FRED.items():
        jobs["st:" + k] = ("fred", sid)
    for c, (sym, _) in YAHOO_FX.items():
        jobs["yfx:" + c] = ("yahoo", sym)
    for name, sym in MARKETS:
        jobs["mk:" + name] = ("yahoo", sym)
    jobs["st:jp2y"] = ("proxy", "official-yields:jp-2y-mof")

    def run(item):
        k, (kind, sid) = item
        try:
            if kind == "fred":
                pts = fred(sid, key, lambda *_: None)
            elif kind == "yahoo":
                try:
                    pts = yahoo_daily(sid)
                except Exception:  # noqa: BLE001
                    pts = proxy_daily(sid)
            else:
                pts = proxy_series(sid)
            return k, pts, None
        except Exception as e:  # noqa: BLE001
            return k, [], str(e)[:80]

    got, how = {}, {}
    with ThreadPoolExecutor(6) as ex:
        for k, pts, err in ex.map(run, list(jobs.items())):
            src = "%s %s" % (jobs[k][0], jobs[k][1])
            old = [tuple(x) for x in held.get(k) or []]
            if not pts and old:
                pts, src = old, src + " (kept from the last run)"
            elif pts and old and pts[0][0] > old[0][0] and jobs[k][0] != "fred":
                pts = splice(old, pts)
            if err and not pts:
                log("[input] %s: %s" % (k, err))
            if pts:
                got[k] = pts
                how[k] = {"source": src, "first": pts[0][0], "last": pts[-1][0], "points": len(pts)}
    cache["inputs"] = got
    return got, how


def assemble_fx(got):
    """US dollars per unit for every currency: FRED H.10 history, the Deutsche mark before the euro, Yahoo for the
    rest and for the days H.10 has not published yet."""
    fx, how = {}, {}
    for c in B.CCY:
        if c == "USD":
            continue
        fred_pts = to_usd_per(got.get("fx:" + c) or [], FRED_FX[c][1]) if c in FRED_FX else []
        if c == "EUR":
            dem = [(d, DEM_PER_EUR / v) for d, v in got.get("fx:DEM") or [] if v and d < "1999-01-04"]
            fred_pts = sorted(dem + [p for p in fred_pts if p[0] >= "1999-01-04"])
        y = to_usd_per(got.get("yfx:" + c) or [], YAHOO_FX[c][1]) if c in YAHOO_FX else []
        if fred_pts and y:
            last = fred_pts[-1][0]
            pts = fred_pts + [p for p in y if p[0] > last]
            src = "FRED H.10, Yahoo Finance after %s" % last
        else:
            pts = fred_pts or y
            src = "FRED H.10" if fred_pts else ("Yahoo Finance" if y else None)
        if pts:
            fx[c] = pts
            how[c] = {"source": src, "first": pts[0][0], "last": pts[-1][0]}
    return fx, how


def assemble_rates(got):
    """Monthly short rates: 3-month interbank, with the call rate filling months the interbank series lacks."""
    rates, how = {}, {}
    for c in B.CCY:
        r3 = dict(got.get("r3:" + c) or [])
        if c == "EUR":
            for d, v in got.get("r3:DEM") or []:
                if d < "1999-01-01":
                    r3.setdefault(d, v)
        rc = dict(got.get("rc:" + c) or [])
        months = sorted(set(r3) | set(rc))
        pts, used = [], set()
        for m in months:
            if m in r3:
                pts.append((m, r3[m]))
                used.add("3-month interbank")
            else:
                pts.append((m, rc[m]))
                used.add("overnight call rate")
        if c == "EUR" and got.get("ecb:dfr"):
            last = pts[-1][0] if pts else "0000"
            by_m = {}
            for d, v in got["ecb:dfr"]:
                if v is not None and d[:7] + "-01" > last:
                    by_m.setdefault(d[:7] + "-01", []).append(v)
            for m in sorted(by_m):
                pts.append((m, sum(by_m[m]) / len(by_m[m])))
                used.add("ECB deposit rate after %s" % last[:7])
        if pts:
            rates[c] = pts
            how[c] = {"source": "OECD via FRED (%s)" % ", ".join(sorted(used)), "first": pts[0][0], "last": pts[-1][0]}
    return rates, how


def read_cot(cache, log):
    import cftc_bank_read as C
    bank = C.Bank(s3(), S3_BUCKET)
    held = cache.get("cot_years") or {}
    years = sorted(bank.years("legacy"))
    codes = list(CFTC.values())
    rows = []
    newest = years[-1]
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
    cache["cot_years"] = held
    by_code = {v: k for k, v in CFTC.items()}
    out = {}
    for code, d, lo, sh, oi in rows:
        try:
            lo, sh, oi = float(lo), float(sh), float(oi)
        except (TypeError, ValueError):
            continue
        c = by_code.get(code)
        if c and d and oi > 0:
            out.setdefault(c, {})[d] = (d, lo - sh, oi)
    return {c: sorted(v.values()) for c, v in out.items()}


def build(log=print):
    t0 = time.time()
    cache = get_json(CACHE, {}) or {}
    with ThreadPoolExecutor(2) as ex:
        fi = ex.submit(read_inputs, cache, log)
        fc = ex.submit(read_cot, cache, log)
        got, how = fi.result()
        try:
            cot = fc.result()
        except Exception as e:  # noqa: BLE001
            log("[cot] failed: %s" % str(e)[:100])
            cot = {}
    fx, fx_how = assemble_fx(got)
    rates, r_how = assemble_rates(got)
    stress = {k: got.get("st:" + k) or [] for k in list(STRESS_FRED) + ["jp2y"]}
    markets = [(name, got.get("mk:" + name) or []) for name, _ in MARKETS]
    if "JPY" not in fx or "JPY" not in rates or "USD" not in rates:
        raise RuntimeError("missing the yen or US rates: cannot build")
    core = B.build_all(fx, rates, cot, stress, markets)
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now_iso(), "as_of": core["now"]["date"],
        "now": core["now"], "triggers": core["triggers"], "liquidity_parts": core["liquidity_parts"],
        "baskets": core["baskets"], "pairs": core["pairs"], "regions": core["regions"], "episodes": core["episodes"],
        "market_test": core["market_test"], "test": core["test"], "strip": core["strip"],
        "currencies": [{"code": c, "name": n, "iso3": iso, "group": g, "region": r} for c, n, iso, g, r in B.CURRENCIES],
        "funders": B.FUNDERS, "regions_def": [{"id": a, "label": b, "ccys": c} for a, b, c in B.REGIONS],
        "trigger_defs": [{"id": a, "name": b, "means": c, "family": d} for a, b, c, d in B.TRIGGERS],
        "liquidity_defs": [{"id": a, "name": b, "means": c} for a, b, c in B.LIQ_PARTS],
        "cot_now": {c: {"date": v[-1][0], "net": v[-1][1], "oi": v[-1][2], "net_pct": B.r2(100 * v[-1][1] / v[-1][2], 1)}
                    for c, v in cot.items() if v},
        "sources": {"fx": fx_how, "rates": r_how,
                    "stress": {k: how.get("st:" + k) for k in list(STRESS_FRED) + ["jp2y"]},
                    "markets": {n: how.get("mk:" + n) for n, _ in MARKETS},
                    "cftc": {c: {"first": v[0][0], "last": v[-1][0]} for c, v in cot.items() if v}},
        "paid_not_used": PAID,
        "method": {
            "carry": "Carry = the target currency's 3-month rate minus the funding currency's (OECD, monthly; a month's average counts from the next month). Returns add the rate gap day by day to the exchange rate move.",
            "unwind": "An unwind is the yen-funded carry basket falling %d%% or more below its high of the last three months." % core["test"]["unwind_drop_pct"],
            "gauge": "Every factor is ranked 0-100 against the five years before each day, so nothing uses what came later. The weights come only from 1996-2010: how much each factor, in its top fifth, raised the odds of a 6% carry fall within the next month. A factor that did not raise them gets no weight. The warning line was picked on 1996-2010 too; 2011 onward is the out-of-sample check. An unwind counts as warned when the warning was on in the month before the 6% line was crossed, and that is compared with how often the warning was on in any month.",
            "liquidity": "Liquidity read -100..+100 from four ranked parts: carry basket three-month return, yen and franc weakening, speculators adding funding-currency shorts, low carry volatility. ADDING at +20 or more, DRAINING at -20 or less.",
            "note": "Past results are what happened, not a promise."},
        "run_seconds": None,
    }
    hist = {"engine": ENGINE, "generated_at": doc["generated_at"], "dates": core["history"]["dates"], "cols": core["history"]["cols"]}
    doc["run_seconds"] = round(time.time() - t0, 1)
    return doc, hist, cache


def log_unwind_signal(doc, table=None):
    if not doc["now"].get("warning"):
        return 0
    try:
        from signals_emit import log_signal
        import price_bank
        ser = price_bank.Bank(s3(), S3_BUCKET).equity("SPY")
        px = float(ser.c[-1])
        table = table or boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
        n = doc["now"]
        ok = log_signal(table, SIGNAL_TYPE, "SPY", "DOWN", [5, 21, 63], px, confidence=0.55,
                        rationale="Carry unwind gauge %s (warning line %s), liquidity %s (%s), as of %s" % (
                            n["gauge"], n["threshold"], n["liquidity"], n["liquidity_state"], doc["as_of"]),
                        signal_value=str(n["gauge"]), metadata={"engine": ENGINE, "as_of": doc["as_of"]})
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
    signals = 0 if dry or event.get("no_signal") else log_unwind_signal(doc)
    n = doc["now"]
    out = {"ok": True, "dry_run": dry, "as_of": doc["as_of"], "gauge": n["gauge"], "threshold": n["threshold"],
           "level": n["level"], "liquidity": n["liquidity"], "liquidity_state": n["liquidity_state"], "sizes": sizes,
           "signals": signals, "test": {k: {kk: doc["test"][k].get(kk) for kk in ("unwinds", "caught", "lift", "warnings", "false_alarms")}
                                         for k in ("train", "test")},
           "inputs": len(cache_out.get("inputs") or {}), "run_seconds": doc["run_seconds"]}
    if dry and event.get("return_doc"):
        out["doc"] = doc
    print(json.dumps(out)[:2000])
    return out
