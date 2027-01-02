"""justhodl-buy-check - Khalid's buy checklist: the market rules (read every Friday since 1996 and today), the record of every rule,
and the screener of every stock, ETF and asset class that passes the asset rules.

Khalid, 2026-12-21 16:59 UTC: "Add 2 engines: first that would help me analyze a stock , etf or any other asset class i wanna buy ...
And at the top it should tell me if i should.buy that stock or not based on macro and that stock and if not it should tell me why."
17:03 UTC: "Its all one engine. The 2nd engine would give a list of stocks and etfs and asset classes that fit that criteria. Also
they have to be significantly down from their all time high at least 50% add that critera too and also check technicals rsi, macd,
bollinger bad, double tops, double bottoms, head and shoulders, inverse head and shoulders etc". 17:12 UTC: "Also: check
manufacturing, industrial production. And check all signs for black swans and financial crisis and make sure no signs for such a
thing exists". 17:13 UTC: "And unemployment yoy percentage change especially in las Vegas and California african American men
unemployment yoy percentage change".

The rules are in bc_macro.py (market) and bc_rules.py (asset, on the chart's own math in bc_tech.py; the page runs the same rules in
the browser). bc_test.py keeps the record. Reads only free sources and what the system already keeps: FRED (the system's key,
fredgraph.csv as fallback) and the warehouse copies of the ICE BofA series through the site's resolver, Yahoo daily history (dollar
index, S&P 500, Nikkei, asset-class markets), the ECB's CISS, Treasury FiscalData auction results, the world indices engine's bank,
the Polygon EOD bank and FMP full-history warehouse for stock and fund bars, the factor book, the leaders engine, the ETF universe
engine's flows, the crisis score and the canary war room. Writes data/buy-check.json, data/buy-check/history.json,
data/buy-check/screener.json and data/buy-check/_state.json. Starts nothing, sends nothing.
"""
from __future__ import annotations
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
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
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import bc_macro as MAC
import bc_rules as R
import bc_screen as SC
import bc_tech as T
import bc_test as BT
import yahoo_currency

ENGINE = "justhodl-buy-check"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/buy-check.json"
HIST = "data/buy-check/history.json"
SCREEN = "data/buy-check/screener.json"
STATE = "data/buy-check/_state.json"
ASSET_REC = "data/buy-check/asset-record.json"
UA = "JustHodl-BuyCheck/1.0"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
FRED_IDS = ["DGS10", "WALCL", "WSHOSHO", "WTREGEN", "RRPONTSYD", "SOFR", "DFF", "DFEDTAR", "DFEDTARU", "CPIAUCSL", "CPILFESL", "INDPRO", "IPMAN",
            "NFCI", "STLFSI4", "VIXCLS", "DEXJPUS", "UNRATE", "CAUR", "LASV832URN", "LNS14000031", "TB3MS", "BAMLH0A0HYM2SYTW", "BAMLH0A0HYM2",
            "BAMLHYH0A0HYM2TRIV", "BAMLHYH0A1BBTRIV", "GDPC1", "SAHMREALTIME"]
WAREHOUSE_IDS = ["BAMLH0A0HYM2SYTW", "BAMLH0A0HYM2", "BAMLHYH0A0HYM2TRIV", "BAMLHYH0A1BBTRIV"]
CLI_CSV = "data/warm/oecd/cycle/DF_CLI.csv.gz"      # the OECD's own leading indicator pull, kept daily by justhodl-cycle-features
NYFED_PD = "https://markets.newyorkfed.org/api/pd/get/%s.json"
FAILS = ("PDFTD-USTET", "PDFTR-USTET")             # primary dealers' Treasury (ex-TIPS) fails to deliver and to receive, $ millions
BOND_FUNDS = ["HYG", "JNK", "ANGL", "FALN"]
ECB = {"US": "CISS/D.US.Z0Z.4F.EC.SS_CIN.IDX", "U2": "CISS/D.U2.Z0Z.4F.EC.SS_CIN.IDX", "SOV": "CISS/D.U2.Z0Z.4F.EC.SOV_GDPWN.IDX"}
# the CISS engine's stored copies of the same measures (weekly: last reading of each week), read first; the ECB itself only for a gap
CISS_HISTORY = "data/ciss-sovereign-history.json"
CISS_IDS = {"US": "CISS_US", "U2": "EA_CISS", "SOV": "EA_SOV_GDP"}
# the world indices engine's markets by tier (main symbol and the alternates it falls back to), as wi_universe.py lists them
WORLD_EM = ["000001.SS", "^TWII", "^KS11", "^NSEI", "^BSESN", "^JKSE", "^KLSE", "^SET.BK", "THD", "PSEI.PS", "^PSEI", "EPHE", "^BVSP", "^MXX",
            "^IPSA", "ECH", "^COLCAP", "COLO", "^SPBLPGPT", "EPU", "^J203.JO", "^JN0U.JO", "EZA", "XU100.IS", "WIG20.WA", "EPOL", "GREK", "^PX",
            "^BUX", "^TASI.SR", "KSA", "^DFMGI", "UAE", "^GNRI.QA", "QAT", "^KWSE", "KWT"]
WORLD_FM = ["VNINDEX.VN", "^VNINDEX", "VNM", "^MERV", "ARGT", "^CASE30", "EGPT", "IMOEX.ME", "^NGSEINDEX", "NGE", "^NSE20", "^KSE", "^KSE100",
            "PAK", "^MASI", "^BETI", "^KZX", "^CSE", "^DSEX", "^CRBEX", "^SBITOP", "^OMXTGI", "^OMXVGI", "^OMXIPI", "^BHSEASI", "^MSM30",
            "^TUNINDEX", "^SEMDEX", "^AMGNRLX", "^SOFIX"]
WORLD_DEV = {"ES": ["^IBEX"], "FR": ["^FCHI"], "NL": ["^AEX"], "FI": ["^OMXH25", "EFNL"]}
WORLD_HISTORY = "data/world-indices/history.json"
LIVE_DOCS = {"crisis_score": "data/crisis-score.json", "canary": "data/canary-warroom.json", "auction_desk": "data/auction-desk.json", "repo": "data/repo.json",
             "world": "data/world-indices.json", "cycle": "data/global-business-cycle.json"}
SOURCE = [
    {"name": "FRED, Federal Reserve Bank of St. Louis: 10-year yield, Fed balance sheet (H.4.1), SOFR and fed funds, the Fed's range, CPI, industrial production, unemployment (US, California, Las Vegas, Black men), Chicago Fed and St. Louis Fed stress indexes, VIX, yen", "url": "https://fred.stlouisfed.org/"},
    {"name": "ICE BofA US High Yield Index yield to worst and spread (ICE Data Indices via FRED; full history from the system's warehouse)", "url": "https://fred.stlouisfed.org/series/BAMLH0A0HYM2SYTW"},
    {"name": "ICE BofA US High Yield and BB High Yield total return indexes (ICE Data Indices via FRED; full history from the system's warehouse); HYG, JNK, ANGL, FALN daily prices", "url": "https://fred.stlouisfed.org/series/BAMLHYH0A0HYM2TRIV"},
    {"name": "OECD composite leading indicator, United States (amplitude adjusted; the OECD's own data portal, kept daily by the system's cycle features engine)", "url": "https://data-explorer.oecd.org/"},
    {"name": "Real GDP (BEA via FRED) and the real-time Sahm rule recession indicator (FRED); the system's global business cycle engine", "url": "https://fred.stlouisfed.org/series/SAHMREALTIME"},
    {"name": "Federal Reserve Bank of New York: primary dealer statistics, Treasury fails to deliver and fails to receive (weekly)", "url": "https://www.newyorkfed.org/markets/counterparties/primary-dealers-statistics"},
    {"name": "JustHodl's hottest themes engine (theme heat per stock and fund, monthly theme heat since 1996)", "url": "https://justhodl.ai/"},
    {"name": "European Central Bank: CISS systemic stress indexes (US, euro area, euro area sovereign)", "url": "https://data.ecb.europa.eu/data/datasets/CISS"},
    {"name": "US Treasury FiscalData: auction results (10-year notes, 30-year bonds)", "url": "https://fiscaldata.treasury.gov/datasets/treasury-securities-auctions-data/"},
    {"name": "Yahoo Finance: daily history of the dollar index, the S&P 500, the Nikkei and the asset-class markets", "url": "https://finance.yahoo.com/"},
    {"name": "JustHodl engines: world indices, Polygon EOD bank, FMP price warehouse, factor book, leaders, ETF universe flows, crisis score, canary war room, auction desk, repo desk", "url": "https://justhodl.ai/"},
]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3c():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=48, retries={"max_attempts": 3}))


def get_obj(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False, default=str).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def http(url, timeout=60, tries=3, headers=None):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers=dict({"User-Agent": UA, "Accept": "*/*"}, **(headers or {})))
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(2 * (k + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1985-01-01"}), 60))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append((o["date"], float(o["value"])))
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1985-01-01" % sid)
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception:  # noqa: BLE001
        return []


def warehouse(sid, timeout=90):
    try:
        d = json.loads(http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), timeout))
    except Exception:  # noqa: BLE001
        return []
    out = {}
    for o in d.get("obs") or []:
        try:
            if isinstance(o, (list, tuple)) and len(o) >= 2 and o[1] is not None:
                out[str(o[0])[:10]] = float(o[1])
        except (TypeError, ValueError):
            pass
    return sorted(out.items())


def merge_pts(*series):
    out = {}
    for s in series:
        for d, v in s or []:
            out[str(d)[:10]] = v
    return sorted(out.items())


PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def session_zone(sym, named=None):
    """the time zone a symbol's trading day is dated in: the exchange's own, else by the kind of symbol."""
    from zoneinfo import ZoneInfo
    s = str(sym or "").upper()
    guess = "UTC" if s.endswith("-USD") else "Europe/London" if s.endswith("=X") else {"^N225": "Asia/Tokyo", "^HSI": "Asia/Hong_Kong",
             "^STOXX50E": "Europe/Berlin", "^BVSP": "America/Sao_Paulo"}.get(s, "America/New_York")
    for z in (named, guess):
        try:
            if z:
                return ZoneInfo(z)
        except Exception:  # noqa: BLE001
            continue
    return timezone.utc


def _bar_list(rows, zone=None):
    out = []
    for t, o, h, l, c, v in rows:
        if not (T.fin(c) and c > 0):
            continue
        o = o if T.fin(o) and o > 0 else c
        h = max(x for x in (h, o, c) if T.fin(x))
        l = min(x for x in (l, o, c) if T.fin(x) and x > 0)
        at = datetime.fromtimestamp(int(t), tz=timezone.utc)
        off = at.astimezone(zone).utcoffset().total_seconds() if zone else -5 * 3600
        day = int(int(t) + off) // 86400 * 86400   # the session's own calendar day, at 00:00 UTC
        bar = {"time": day, "open": o, "high": h, "low": l, "close": c, "volume": v or 0}
        if out and out[-1]["time"] == day:
            out[-1] = bar
        elif not out or day > out[-1]["time"]:
            out.append(bar)
    return out


def _is_daily(bars):
    if len(bars) < 250:
        return False
    gaps = sorted(b["time"] - a["time"] for a, b in zip(bars[-260:], bars[-259:]))
    return gaps[len(gaps) // 2] <= 4 * 86400


def yahoo_bars(sym, rng="max"):
    """daily OHLCV bars (split-adjusted, not dividend-adjusted) from Yahoo's chart API over its whole history
    (period1=0 keeps the daily interval: range=max quietly returns monthly bars), else from the site's data proxy."""
    try:
        d = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&period1=0&period2=%d" % (urllib.parse.quote(sym), int(time.time()) + 86400), 60, tries=2))
        res = d["chart"]["result"][0]
        ts = res.get("timestamp") or []
        q = res["indicators"]["quote"][0]
        col = {k: q.get(k) or [None] * len(ts) for k in ("open", "high", "low", "close", "volume")}
        if yahoo_currency.is_currency(sym):                         # Yahoo closes a currency's day where it opened
            ts, col["close"] = yahoo_currency.own_days(sym, ts, col)
        out = _bar_list([(t, col["open"][i], col["high"][i], col["low"][i], col["close"][i], col["volume"][i]) for i, t in enumerate(ts)],
                        session_zone(sym, (res.get("meta") or {}).get("exchangeTimezoneName")))
        if _is_daily(out):
            return out
    except Exception:  # noqa: BLE001 - the proxy below is the second source
        pass
    q = "&nowarehouse=1" if sym.startswith("^") else ""
    js = json.loads(http("%s/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (PROXY, urllib.parse.quote(sym), q), 60, tries=2))
    rows = []
    for b_ in js.get("bars") or js.get("data") or []:
        if isinstance(b_, dict):
            t = b_.get("time") or b_.get("t")
            rows.append((t / 1000 if t and t > 1e11 else t, b_.get("open"), b_.get("high"), b_.get("low"), b_.get("close"), b_.get("volume")))
        elif isinstance(b_, (list, tuple)) and len(b_) >= 5:
            t = b_[0]
            rows.append((t / 1000 if t and t > 1e11 else t, b_[1], b_[2], b_[3], b_[4], b_[5] if len(b_) > 5 else 0))
    return _bar_list(sorted((r for r in rows if r[0]), key=lambda r: r[0]), session_zone(sym))


def ecb(key):
    flow, q = key.split("/", 1)
    raw = http("https://data-api.ecb.europa.eu/service/data/%s/%s?format=csvdata&detail=dataonly&startPeriod=1996-01-01" % (flow, q), 45, tries=2)
    out = []
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8", "replace"))):
        try:
            out.append((r["TIME_PERIOD"][:10], float(r["OBS_VALUE"])))
        except (KeyError, TypeError, ValueError):
            pass
    return out


def auctions(term, sec):
    """(date, bid to cover, primary dealers' share of the accepted amount) for every plain auction of an original term since 1990:
    reopenings too (a 9-year 11-month note is the 10-year sold again), inflation-linked and floating notes never."""
    rows, page = [], 1
    while page < 20:
        u = ("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?"
             "filter=original_security_term:eq:%s,security_type:eq:%s&sort=auction_date&page[size]=1000&page[number]=%d" % (urllib.parse.quote(term), sec, page))
        d = json.loads(http(u, 60))
        data = d.get("data") or []
        for x in data:
            if "yes" in (str(x.get("inflation_index_security")).lower(), str(x.get("floating_rate")).lower()):
                continue
            try:
                btc = float(x.get("bid_to_cover_ratio")) if x.get("bid_to_cover_ratio") not in (None, "", "null") else None
            except ValueError:
                btc = None
            try:
                pd_ = float(x.get("primary_dealer_accepted"))
                tot = float(x.get("comp_accepted") or x.get("total_accepted"))
                share = pd_ / tot if tot else None
            except (TypeError, ValueError):
                share = None
            if x.get("auction_date") and (btc is not None or share is not None):
                rows.append((x["auction_date"][:10], btc, share))
        if len(data) < 1000:
            break
        page += 1
    rows.sort()
    return rows


def desk_auctions(doc, term):
    """the auctions desk's own rows for the same term (same-day TreasuryDirect results): FiscalData can lag by weeks."""
    out = []
    for x in (doc or {}).get("auctions") or []:
        if not isinstance(x, dict) or x.get("original_term") != term or x.get("instrument_kind") != "NOMINAL_COUPON" or not x.get("auction_date"):
            continue
        tot = x.get("competitive_accepted") or x.get("total_accepted")
        share = x["pd"] / tot if T.fin(x.get("pd")) and T.fin(tot) and tot else None
        if T.fin(x.get("btc")) or share is not None:
            out.append((str(x["auction_date"])[:10], x["btc"] if T.fin(x.get("btc")) else None, share))
    return out


def wi_rows(client, sym):
    doc = get_obj(client, "world-indices-bank/" + urllib.parse.quote(sym, safe="") + ".json.gz")
    rows = (doc or {}).get("rows") or []
    return [(r[0], r[1]) for r in rows if isinstance(r, (list, tuple)) and len(r) >= 2 and T.fin(r[1])]


def cli_us(client):
    """[(YYYY-MM-01, value)] of the OECD composite leading indicator for the US (amplitude adjusted) from the OECD's own CSV."""
    try:
        raw = client.get_object(Bucket=BUCKET, Key=CLI_CSV)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        text = raw.decode("utf-8", "replace").lstrip("\ufeff")
    except Exception:  # noqa: BLE001
        return []
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        if row.get("REF_AREA") != "USA" or row.get("MEASURE") != "LI" or row.get("FREQ", "M") != "M":
            continue
        try:
            out[row["TIME_PERIOD"][:7] + "-01"] = float(row["OBS_VALUE"])
        except (KeyError, TypeError, ValueError):
            pass
    return sorted(out.items())


def fails_weekly():
    """[(week, $bn)] primary dealers' Treasury fails to deliver plus fails to receive (New York Fed, weekly)."""
    got = []
    for k in FAILS:
        try:
            j = json.loads(http(NYFED_PD % k, 45, tries=2))
        except Exception:  # noqa: BLE001
            return []
        pts = {}
        for t in ((j.get("pd") or {}).get("timeseries") or []):
            v = t.get("value")
            try:
                pts[str(t.get("asofdate"))[:10]] = float(v) / 1000.0
            except (TypeError, ValueError):
                pass
        got.append(pts)
    return sorted((d, got[0][d] + got[1][d]) for d in got[0] if d in got[1])


def gather_macro(client):
    t0 = time.time()
    notes = []
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    inp = {"fred": {}, "ciss": {}, "auctions": {}, "world": {"groups": {"emerging": {}, "frontier": {}}, "dev": {}}, "live": {}}
    with ThreadPoolExecutor(max_workers=4) as ex:
        for sid, pts in zip(FRED_IDS, ex.map(lambda s: fred(s, key), FRED_IDS)):
            inp["fred"][sid] = pts
            if not pts:
                notes.append("FRED %s not read" % sid)
    for sid in WAREHOUSE_IDS:
        wh = warehouse(sid)
        if wh:
            inp["fred"][sid] = merge_pts(wh, inp["fred"].get(sid))
        else:
            notes.append("warehouse %s not read (FRED's own copy only)" % sid)

    def yb(sym):
        try:
            return yahoo_bars(sym)
        except Exception as e:  # noqa: BLE001
            notes.append("Yahoo %s not read (%s)" % (sym, type(e).__name__))
            return []
    with ThreadPoolExecutor(max_workers=3) as ex:
        spx, dxy, nk = ex.map(yb, ["^GSPC", "DX-Y.NYB", "^N225"])
    inp["spx_bars"], inp["dxy_bars"] = spx, dxy
    with ThreadPoolExecutor(max_workers=4) as ex:
        inp["bond_funds"] = dict(zip(BOND_FUNDS, ex.map(yb, BOND_FUNDS)))
    inp["cli_us"] = cli_us(client)
    if not inp["cli_us"]:
        notes.append("OECD leading indicator for the US not read")
    inp["fails"] = fails_weekly()
    if not inp["fails"]:
        notes.append("New York Fed primary dealer fails not read")
    inp["nikkei"] = [(datetime.fromtimestamp(b["time"], tz=timezone.utc).date().isoformat(), b["close"]) for b in nk]
    ch = ((get_obj(client, CISS_HISTORY) or {}).get("series")) or {}
    for k, q in ECB.items():
        s_ = ch.get(CISS_IDS[k]) or {}
        rows = [(d, float(v)) for d, v in zip(s_.get("d") or [], s_.get("v") or []) if v is not None]
        if len(rows) > 500 and rows[-1][0] >= (datetime.now(timezone.utc) - timedelta(days=21)).date().isoformat():
            inp["ciss"][k] = rows
            continue
        try:
            inp["ciss"][k] = ecb(q)
        except Exception as e:  # noqa: BLE001
            inp["ciss"][k] = rows
            notes.append("ECB %s not read (%s)%s" % (k, type(e).__name__, "; the CISS engine's stored copy is used" if rows else ""))
    for k, (term, sec) in {"10y": ("10-Year", "Note"), "30y": ("30-Year", "Bond")}.items():
        try:
            inp["auctions"][k] = auctions(term, sec)
        except Exception as e:  # noqa: BLE001
            notes.append("FiscalData %s auctions not read (%s)" % (term, type(e).__name__))
    wh = get_obj(client, WORLD_HISTORY) or {}
    weeks, mk = wh.get("weeks") or [], wh.get("markets") or {}

    def wrows(sym):
        line = mk.get(sym) or []
        rows = [(w, v) for w, v in zip(weeks, line) if T.fin(v) and v > 0]
        return rows or wi_rows(client, sym)
    if not weeks:
        notes.append("world indices weekly history not read; the private bank is used")
    for g, syms in (("emerging", WORLD_EM), ("frontier", WORLD_FM)):
        for sym in syms:
            if sym in mk or not weeks:
                rows = wrows(sym)
                if len(rows) > 60:
                    inp["world"]["groups"][g][sym] = rows
    for cc, alts in WORLD_DEV.items():
        for sym in alts:
            rows = wrows(sym)
            if len(rows) > 60:
                inp["world"]["dev"][cc] = rows
                break
    for g in ("emerging", "frontier"):
        if len(inp["world"]["groups"][g]) < 3:
            notes.append("world indices: only %d %s markets read" % (len(inp["world"]["groups"][g]), g))
    if len(inp["world"]["dev"]) < 4:
        notes.append("world indices bank: %d of 4 developed markets read" % len(inp["world"]["dev"]))
    for name, k in LIVE_DOCS.items():
        d = get_obj(client, k)
        if d is None:
            notes.append("%s not read" % k)
            continue
        if name == "crisis_score":
            own = d.get("without_lists") or d                  # his watchlists added nothing to this checklist when tested: the score without them
            inp["live"][name] = {"score": own.get("score"), "band": own.get("band"), "alarm_at": d.get("alarm_at"), "as_of": d.get("as_of")}
        elif name == "canary":
            lv = ((d.get("calibrated") or {}).get("level") or {})
            inp["live"][name] = {"band": lv.get("band"), "score": lv.get("score"), "turn": (((d.get("calibrated") or {}).get("turn") or {}).get("band"))}
        elif name == "repo":
            b = d.get("barometer") or {}
            inp["live"][name] = {"score": b.get("score"), "label": b.get("label"), "as_of": d.get("as_of")}
        elif name == "cycle":
            inp["live"][name] = {"phase": d.get("phase") or (d.get("aggregate") or {}).get("global_phase"), "as_of": d.get("latest_date") or d.get("generated_at")}
        elif name == "auction_desk":
            for k, term in (("10y", "10-Year"), ("30y", "30-Year")):
                have = {r_[0]: r_ for r_ in inp["auctions"].get(k) or []}
                for r_ in desk_auctions(d, term):
                    have.setdefault(r_[0], r_)
                inp["auctions"][k] = [have[x] for x in sorted(have)]
            inp["live"][name] = {"date": (d.get("today") or {}).get("date"), "headline": ((d.get("today") or {}).get("verdict") or {}).get("headline")}
        else:
            inp["live"][name] = {"head": d.get("head")}
    return inp, notes, round(time.time() - t0, 1)


def history_series(M, days):
    """weekly values behind each rule, for the page's charts (each since 1996, with its change on a year on the page)."""
    out = {k: [] for k in ("spx", "dxy", "ytw", "oas", "y10", "assets", "held", "net_liq", "sofr_gap", "cpi", "core", "ciss_us", "ciss_ea", "ciss_sov",
                           "ip", "unrate", "ca", "lv", "bm", "nfci", "vix", "stl", "em", "fm", "hytr", "bbtr", "cli", "gdp_y", "sahm", "fails")}
    for d in days:
        o = d.toordinal()
        out["spx"].append(M.spx.close_at(o))
        out["dxy"].append(M.dxy.close_at(o))
        out["ytw"].append(M.ytw.at(o))
        out["oas"].append(M.oas.at(o))
        out["y10"].append(M.y10.at(o))
        a, s, tg, rp = M.walcl.at(o), M.wsho.at(o), M.tga.at(o), M.rrp.at(o)
        out["assets"].append(a)
        out["held"].append(s)
        out["net_liq"].append(a - (tg or 0) - (rp or 0) if a is not None else None)
        rp_ = M.repo_rule(o)["val"]
        out["sofr_gap"].append(rp_["rate"] - rp_["top"] if rp_ else None)
        out["cpi"].append(MAC.pct(M.cpi, o, 360))
        out["core"].append(MAC.pct(M.core, o, 360))
        for k, c in (("ciss_us", "US"), ("ciss_ea", "U2"), ("ciss_sov", "SOV")):
            s_ = M.ciss.get(c)
            out[k].append(s_.at(o) if s_ else None)
        out["ip"].append(MAC.pct(M.ip, o, 360))
        for k, (_n, s_) in zip(("unrate", "ca", "lv", "bm"), M.jobs):
            out[k].append(s_.at(o))
        out["nfci"].append(M.nfci.at(o))
        out["vix"].append(M.vix.at(o))
        out["stl"].append(M.stl.at(o))
        for k, g in (("em", "emerging"), ("fm", "frontier")):
            x = M.group_read(g, o)
            out[k].append(x["ret_13w"] if x else None)
        out["hytr"].append(M.hytr.at(o))
        out["bbtr"].append(M.bbtr.at(o))
        out["cli"].append(M.cli.at(o))
        i = M.gdp.idx(o)
        out["gdp_y"].append(M.gdp.v[i] / M.gdp.v[i - 4] - 1 if i >= 4 else None)
        out["sahm"].append(M.sahm.at(o))
        out["fails"].append(M.fails.at(o))
    return {k: [None if v is None or not T.fin(v) else round(v, 5) for v in vs] for k, vs in out.items()}


def lambda_handler(event=None, context=None):
    event = event or {}
    t0 = time.time()
    client = s3c()
    now = datetime.now(timezone.utc)
    gen = now.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    inp, notes, fetch_s = gather_macro(client)
    if not inp.get("spx_bars"):
        raise RuntimeError("no S&P 500 history read: nothing published")
    M = MAC.Macro(inp)
    today = now.date().toordinal() + 1          # what is known after today's closes
    live = M.all(today, live=True)
    g = MAC.gate(live)
    days = MAC.fridays("1996-01-05", now.date().isoformat())
    spx_closes = [M.spx.close_at(d.toordinal()) for d in days]
    tb = MAC.Series(inp["fred"].get("TB3MS"), 45)
    bills = [tb.at(d.toordinal()) for d in days]
    states, gate_w, rec = BT.macro_history(M, days, spx_closes, bills)
    # the softer read he asked for (2026-12-21 20:00 UTC "Add the score"): rules weighted by their 1996-2010 edge, judged 2011 on
    lrec, lscore = BT.lean_history(states, [d.toordinal() for d in days], spx_closes, bills)
    ls_now = BT.lean_score(lrec["weights"], {k: live[k]["ok"] for k in MAC.ORDER})
    lean = {"score": None if ls_now is None else round(ls_now, 1), "threshold": lrec["threshold"],
            "on": ls_now is not None and ls_now >= lrec["threshold"],
            "parts": [{"id": k, "label": MAC.LABELS[k], "weight": lrec["weights"].get(k, 0), "ok": live[k]["ok"]} for k in MAC.ORDER if lrec["weights"].get(k)]}
    series = history_series(M, days)
    macro_rows = []
    for rid in MAC.ORDER:
        x = live[rid]
        macro_rows.append({"id": rid, "n": MAC.NUM[rid], "label": MAC.LABELS[rid], "ok": x["ok"], "why": x["why"], "val": x["val"],
                           "record": rec.get(rid), "pass_share": (rec.get(rid) or {}).get("pass_share")})
    # the asset record (bars rules over the test universe) is slow: rebuilt weekly or on {"full": true}
    arec = get_obj(client, ASSET_REC)
    stale = not arec or event.get("full") or (now - datetime.fromisoformat(str(arec.get("generated_at")).replace("Z", "+00:00"))).days >= 7
    if stale and not event.get("dry"):
        try:
            uni = SC.test_universe(client)
            th_hist = SC.theme_history(client, SC.theme_index(client))
            gate_days = {d.toordinal(): bool(gate_w[i]) for i, d in enumerate(days)}
            lean_days = {d.toordinal(): bool(lscore[i] is not None and lscore[i] >= lrec["threshold"]) for i, d in enumerate(days)}

            def lean_on(o):
                import bisect
                i = bisect.bisect_right(fri, o) - 1
                return lean_days[fri[i]] if i >= 0 else False
            fri = sorted(gate_days)

            def gate_on(o):
                import bisect
                i = bisect.bisect_right(fri, o) - 1
                return gate_days[fri[i]] if i >= 0 else False
            # quarter ends: each reading's 3 months ahead never overlaps the next one's
            mes = [date(y, m, 1).toordinal() - 1 for y in range(1996, now.year + 1) for m in (1, 4, 7, 10) if date(y, m, 1) <= now.date()]
            arec = {"generated_at": gen, "record": BT.asset_history(uni, mes, gate_on, deadline=t0 + 480, spx=M.spx.b, themes=th_hist, lean_on=lean_on), "symbols": sorted(uni)}
            put_json(client, ASSET_REC, arec)
        except Exception as e:  # noqa: BLE001
            notes.append("asset record not rebuilt (%s: %s)" % (type(e).__name__, str(e)[:120]))
    screen, snotes = SC.build(client, M, live, g, now, put=None if event.get("dry") else put_json, lean=lean, lean_rules=((arec or {}).get("record") or {}).get("lean_rules") or [], deadline=t0 + (context.get_remaining_time_in_millis() / 1000.0 - 60 if context else 800))
    notes += snotes
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": gen, "as_of": now.date().isoformat(),
           "macro": {"rules": macro_rows, "gate": g, "min_read": MAC.MIN_READ, "live": inp["live"], "lean": lean},
           "asset_rules": [{"id": k, "n": R.NUM[k], "label": R.LABELS[k], "required": k in R.REQUIRED} for k in R.REQUIRED + R.PREFERRED],
           "record": {"macro": rec, "lean": lrec, "asset": (arec or {}).get("record"), "asset_built": (arec or {}).get("generated_at"),
                      "split": "1996-2010 sets, 2011 on judges"},
           "screener": screen.get("head"), "inputs_missing": notes, "fetch_seconds": fetch_s, "source": SOURCE}
    hist = {"engine": ENGINE, "version": VERSION, "generated_at": gen, "dates": [d.isoformat() for d in days], "rules": states, "gate": gate_w, "lean": lscore, "series": series}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    summary = {"gate": g, "rules": {r_["id"]: [r_["ok"], r_["why"][:160]] for r_ in macro_rows}, "notes": notes[:20], "screener": screen.get("head"),
               "record_gate": (rec.get("gate") or {}).get("verdict"), "lean": lean, "record_lean": {k: lrec.get(k) for k in ("verdict", "threshold", "weights", "pass_share")}, "elapsed": doc["elapsed_seconds"]}
    if event.get("dry"):
        summary["dry"] = True
        return summary
    put_json(client, SCREEN, screen)
    put_json(client, HIST, hist)
    put_json(client, DOC, doc)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "generated_at": gen, "notes": notes[:30], "gate": g}, gz=False)
    summary["written"] = [DOC, HIST, SCREEN, STATE]
    return summary
