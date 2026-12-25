"""justhodl-smart-money-reads - what smart money data says about the market now and in the weeks ahead.

Khalid, 2026-12-16: "Smart money footprints need heatmaps to help digest all this data easily also focus on what kind
of info this data would help us for ex: risk on, risk off. Panic, capitulation, extreme fear. Extreme bullish, extreme
bearish, caution. These are just examples but use your best to use this data to use very important intel derived from
it to help guide us not only in the present but also in the future"

The smart money footprints start in December 2026, far too short to test anything. So the reads are built from the
long weekly histories behind them, every one already used elsewhere in the system and free:
  - S&P 500 and other markets' daily closes from Yahoo Finance's chart history (S&P 500 since 1927, Nasdaq since 1971,
    Russell 2000 since 1987, gold, long Treasuries, high yield, the dollar, bitcoin), with the system's own deep S&P
    file and the price bank as the fallback;
  - VIX and 3-month VIX (Cboe, through Yahoo; FRED VIXCLS / VXVCLS when Yahoo fails);
  - FRED: Moody's Baa corporate spread over the 10-year Treasury (since 1986), the Chicago Fed financial conditions
    index (NFCI, since 1971), retail money market fund assets (H.6, since 1980);
  - FINRA margin debt by month (the system's own bank, data/warm/finra-margin/history.json);
  - CFTC Commitments of Traders for S&P 500 futures from the system's CFTC bank: large speculators (legacy, since
    1986), leveraged funds and asset managers (financial futures report, since 2006);
  - today's smart money footprints and smart money heat maps (shown as today's tells, too new to test).

Every week since 1990 gets a fear gauge (0 extreme greed .. 100 extreme fear, each part ranked against the five years
before it), a futures crowd gauge, and ten named reads: risk on, risk off, caution, panic, capitulation, extreme fear,
extreme bullish, extreme bearish, smart money buying the dip, smart money selling the rally. Each read is tested
since 1996 against what the S&P 500 (then Nasdaq, small caps, gold, Treasuries, high yield, the dollar, bitcoin) did
1, 4, 13, 26 and 52 weeks later, and the weeks ahead are read from today's reads and the 30 closest past weeks.

Writes data/smart-money-reads.json (everything the page draws), data/smart-money-reads/history.json (the weekly
gauges and reads since 1990) and its cache data/smart-money-reads/_cache.json.gz. Logs one graded signal on SPY
when the weeks-ahead read leans one way. Asks no paid provider and no AI.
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
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

import smr_build as B

ENGINE = "justhodl-smart-money-reads"
VERSION = "1.0.2"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/smart-money-reads.json"
HISTORY = "data/smart-money-reads/history.json"
CACHE = "data/smart-money-reads/_cache.json.gz"
PROXY = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
FIRST_WEEK = date(1990, 1, 5)
FRED_START = "1985-01-01"
SIGNAL_TYPE = "smart_money_read"

# label, Yahoo symbol, price bank fallback symbol. The S&P 500 is first in every list.
ASSETS = [
    ("S&P 500", "^GSPC", "SPY"),
    ("Nasdaq", "^IXIC", "QQQ"),
    ("Small caps (Russell 2000)", "^RUT", "IWM"),
    ("Gold", "GLD", "GLD"),
    ("Long Treasuries", "TLT", "TLT"),
    ("High yield bonds", "HYG", "HYG"),
    ("US dollar", "DX-Y.NYB", "UUP"),
    ("Bitcoin", "BTC-USD", None),
]
VOL = [("vix", "^VIX", "VIXCLS"), ("vix3m", "^VIX3M", "VXVCLS")]
FRED = {"credit": "BAA10Y", "nfci": "NFCI", "mmf": "WRMFNS"}
FRED_LAG = {"nfci": 5, "mmf": 4}     # NFCI (week to Friday) out the next Wednesday; H.6 Mondays out ~4 days later
CFTC_CODES = {"138741": 250.0, "13874A": 50.0}   # S&P 500 big contract ($250 x index) and E-mini ($50 x index)
COT_LAG = 3                                       # Tuesday positions, published Friday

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


def read_prices(cache, log):
    out, how = {}, {}

    def one(spec):
        label, ysym, bsym = spec
        tries = [("Yahoo Finance", lambda: yahoo_daily(ysym)), ("data proxy", lambda: proxy_daily(ysym))]
        if label == "S&P 500":
            tries.append(("JustHodl deep S&P file", deep_spx))
        if bsym:
            tries.append(("price bank " + bsym, lambda: bank_daily(bsym)))
        errs = []
        for name, fn in tries:
            try:
                pts = fn()
                return label, pts, name, errs
            except Exception as e:  # noqa: BLE001
                errs.append("%s: %s" % (name, str(e)[:60]))
        return label, None, None, errs

    specs = ASSETS + [(k, y, None) for k, y, _ in VOL]
    with ThreadPoolExecutor(6) as ex:
        for label, pts, name, errs in ex.map(one, specs):
            cached = [tuple(x) for x in (cache.get("px") or {}).get(label) or []]
            if pts and cached and name not in ("Yahoo Finance", "data proxy"):
                pts = splice(cached, pts)
                name += " over the history kept from earlier runs"
            elif not pts and cached and is_daily(cached):
                pts, name = cached, "kept from the last run"
            if errs:
                log("[prices] %s: %s" % (label, "; ".join(errs)[:200]))
            if pts:
                out[label] = pts
                how[label] = {"source": name, "first": pts[0][0], "last": pts[-1][0], "days": len(pts)}
    return out, how


# --------------------------------------------------------------------------------------------- FRED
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


def read_fred(cache, log):
    key = fred_key()
    sids = dict(FRED)
    sids.update({k + "_fred": f for k, _, f in VOL})
    out, how = {}, {}
    with ThreadPoolExecutor(5) as ex:
        res = dict(zip(sids, ex.map(lambda s: fred(s, key, log), sids.values())))
    for name, pts in res.items():
        if not pts:
            pts = [tuple(x) for x in (cache.get("fred") or {}).get(name) or []]
            src = "kept from the last run" if pts else None
        else:
            src = "FRED " + sids[name]
        if pts:
            out[name] = pts
            how[name] = {"source": src, "first": pts[0][0], "last": pts[-1][0], "points": len(pts)}
    return out, how


# --------------------------------------------------------------------------------------------- CFTC
def _f(row, *names):
    for n in names:
        v = row.get(n)
        if v not in (None, ""):
            try:
                return float(v)
            except ValueError:
                pass
    return None


def cot_net(rows_by_code, report):
    """{report date: net % of open interest}, contracts weighted by dollar size across the big and E-mini contract.
    legacy -> large speculators; tff -> (leveraged funds, asset managers)."""
    acc = {}
    for code, rows in rows_by_code.items():
        mult = CFTC_CODES.get(code, 50.0)
        for r in rows:
            d = (r.get("report_date_as_yyyy_mm_dd") or "")[:10]
            oi = _f(r, "open_interest_all", "open_interest")
            if not d or not oi:
                continue
            a = acc.setdefault(d, {"oi": 0.0, "x": 0.0, "y": 0.0, "nx": 0, "ny": 0})
            a["oi"] += oi * mult
            if report == "legacy":
                lo, sh = _f(r, "noncomm_positions_long_all", "noncomm_long"), _f(r, "noncomm_positions_short_all", "noncomm_short")
                if lo is not None and sh is not None:
                    a["x"] += (lo - sh) * mult
                    a["nx"] += 1
            else:
                lo, sh = _f(r, "lev_money_positions_long", "lev_money_positions_long_all"), _f(r, "lev_money_positions_short", "lev_money_positions_short_all")
                if lo is not None and sh is not None:
                    a["x"] += (lo - sh) * mult
                    a["nx"] += 1
                lo, sh = _f(r, "asset_mgr_positions_long", "asset_mgr_positions_long_all"), _f(r, "asset_mgr_positions_short", "asset_mgr_positions_short_all")
                if lo is not None and sh is not None:
                    a["y"] += (lo - sh) * mult
                    a["ny"] += 1
    out_x, out_y = [], []
    for d in sorted(acc):
        a = acc[d]
        if a["oi"] <= 0:
            continue
        if a["nx"]:
            out_x.append((d, round(100 * a["x"] / a["oi"], 3)))
        if a["ny"]:
            out_y.append((d, round(100 * a["y"] / a["oi"], 3)))
    return out_x, out_y


def read_cot(cache, log):
    """S&P 500 futures positioning since 1986 (legacy) and 2006 (tff). Past years come from the cache; the two newest
    years are read from the bank every run."""
    import cftc_bank_read as C
    bank = C.Bank(s3(), S3_BUCKET)
    held = (cache.get("cot") or {})
    out = {}
    for report in ("legacy", "tff"):
        try:
            years = sorted(bank.years(report))
        except Exception as e:  # noqa: BLE001
            log("[cot] %s: %s" % (report, str(e)[:80]))
            continue
        have = held.get(report) or {}
        rows = {c: [] for c in CFTC_CODES}
        newest = years[-1]
        for y in years:
            ys = str(y)
            if ys in have and y < newest - 1:
                for c, rr in have[ys].items():
                    rows.setdefault(c, []).extend(rr)
                continue
            try:
                got = bank.year_rows(report, y, list(CFTC_CODES))
            except Exception as e:  # noqa: BLE001
                log("[cot] %s %s: %s" % (report, y, str(e)[:60]))
                continue
            keep_cols = ("report_date_as_yyyy_mm_dd", "open_interest_all", "noncomm_positions_long_all", "noncomm_positions_short_all",
                         "lev_money_positions_long", "lev_money_positions_short", "asset_mgr_positions_long", "asset_mgr_positions_short",
                         "lev_money_positions_long_all", "lev_money_positions_short_all", "asset_mgr_positions_long_all", "asset_mgr_positions_short_all")
            slim = {c: [{k: r[k] for k in keep_cols if k in r} for r in rr] for c, rr in got.items()}
            have[ys] = slim
            for c, rr in slim.items():
                rows.setdefault(c, []).extend(rr)
        held[report] = have
        out[report] = cot_net(rows, report)
    cache["cot"] = held
    return out


# --------------------------------------------------------------------------------------------- margin debt
def read_margin():
    bank = get_json("data/warm/finra-margin/history.json", {}) or {}
    old = get_json("data/history/finra-margin.json", {}) or {}
    m = {k: float(v) for k, v in old.items() if re.match(r"\d{4}-\d{2}$", str(k)) and isinstance(v, (int, float))}
    m.update({k: float(v) for k, v in bank.items() if re.match(r"\d{4}-\d{2}$", str(k)) and isinstance(v, (int, float))})
    months = sorted(m)
    pts = []
    for k in months:
        y, mo = int(k[:4]), int(k[5:7])
        prev = "%04d-%02d" % (y - 1, mo)
        if prev in m and m[prev] > 0:
            # FINRA posts a month's figure about three weeks after the month ends
            end = date(y + (mo == 12), mo % 12 + 1, 1)
            pts.append(((end + timedelta(days=20)).isoformat(), m[k] / m[prev] - 1))
    return pts, (months[0] if months else None), (months[-1] if months else None)


# --------------------------------------------------------------------------------------------- today's footprints
def todays_tells():
    """What today's smart money footprints and heat maps say (too new to test: shown, not scored)."""
    fp = get_json("data/smart-money-footprints.json", {}) or {}
    heat = get_json("data/smart-money-heat.json", {}) or {}
    assets = get_json("data/smart-money-footprints/assets.json", {}) or {}
    tells = []
    f = (fp.get("market") or {}).get("footprints") or {}
    b, sl = f.get("buying_share_pct"), f.get("selling_share_pct")
    if isinstance(b, (int, float)) and isinstance(sl, (int, float)):
        tells.append({"id": "stocks_breadth", "label": "Stocks smart money is buying vs selling",
                      "value": "%.0f%% buying, %.0f%% selling of %s stocks" % (b, sl, f.get("stocks")),
                      "lean": "risk on" if b > sl * 1.2 else ("risk off" if sl > b * 1.2 else "mixed")})
    for r in heat.get("risk") or []:
        if r.get("w") in ("w5", "w20"):
            tells.append({"id": "fund_flows_" + r["w"], "label": "Money between stock, bond and money funds, last " + r.get("label", ""),
                          "value": "%s (score %+.0f)" % (r.get("verdict"), r.get("score") or 0),
                          "lean": "risk on" if "ON" in str(r.get("verdict")) else ("risk off" if "OFF" in str(r.get("verdict")) else "mixed")})
    for m in assets.get("markets") or []:
        if m.get("cls") == "stocks" and m.get("id") in ("sp500", "nasdaq", "russell") and isinstance(m.get("score"), (int, float)):
            tells.append({"id": "fp_" + m["id"], "label": "%s smart money footprint (futures, fund flows, tape)" % m.get("name"),
                          "value": "%+.0f, %s" % (m["score"], m.get("verdict") or ""),
                          "lean": "risk on" if m["score"] >= 15 else ("risk off" if m["score"] <= -15 else "mixed")})
    for c in assets.get("classes") or []:
        if isinstance(c.get("mean"), (int, float)):
            tells.append({"id": "cls_" + str(c.get("id")), "label": "%s, average footprint" % c.get("label"),
                          "value": "%+.0f (%s buying, %s selling of %s)" % (c["mean"], c.get("buying"), c.get("selling"), c.get("scored")),
                          "lean": "buying" if c["mean"] >= 15 else ("selling" if c["mean"] <= -15 else "mixed")})
    return {"as_of": fp.get("as_of") or heat.get("as_of"), "tells": tells,
            "note": "Today's footprints began in December 2026, so they are shown beside the reads but not yet tested against history."}


# --------------------------------------------------------------------------------------------- build
def build(log=print):
    t0 = time.time()
    cache = get_json(CACHE, {}) or {}
    with ThreadPoolExecutor(3) as ex:
        fp = ex.submit(read_prices, cache, log)
        ff = ex.submit(read_fred, cache, log)
        fc = ex.submit(read_cot, cache, log)
        prices, price_how = fp.result()
        fred_pts, fred_how = ff.result()
        try:
            cot = fc.result()
        except Exception as e:  # noqa: BLE001
            log("[cot] failed: %s" % str(e)[:100])
            cot = {}
    margin, m_first, m_last = read_margin()
    if "S&P 500" not in prices:
        raise RuntimeError("no S&P 500 history from any source")
    today = datetime.now(timezone.utc).date()
    last_px = B.to_date(prices["S&P 500"][-1][0])
    weeks = B.fridays(FIRST_WEEK, max(last_px, min(today, last_px + timedelta(days=6))))
    if weeks and weeks[-1] > today + timedelta(days=6):
        weeks = weeks[:-1]
    series = {"spx": B.weekly_last(prices["S&P 500"], weeks, max_age_days=10)}
    vix = prices.get("vix") or fred_pts.get("vix_fred") or []
    vix3m = prices.get("vix3m") or fred_pts.get("vix3m_fred") or []
    series["vix"] = B.weekly_last(vix, weeks, max_age_days=10)
    series["vix3m"] = B.weekly_last(vix3m, weeks, max_age_days=10)
    for k in FRED:
        series[k] = B.weekly_last(fred_pts.get(k) or [], weeks, max_age_days=16 if k != "credit" else 10, lag_days=FRED_LAG.get(k, 0))
    series["margin_yoy"] = B.weekly_last(margin, weeks, max_age_days=62)
    leg = (cot.get("legacy") or ([], []))[0]
    tff_lev, tff_am = cot.get("tff") or ([], [])
    series["spec_net"] = B.weekly_last(leg, weeks, max_age_days=14, lag_days=COT_LAG)
    series["lev_net"] = B.weekly_last(tff_lev, weeks, max_age_days=14, lag_days=COT_LAG)
    series["am_net"] = B.weekly_last(tff_am, weeks, max_age_days=14, lag_days=COT_LAG)
    p = B.build_panel(series, weeks)
    flags = [B.read_flags(p, i) for i in range(len(weeks))]
    asset_w = {label: B.weekly_last(prices[label], weeks, max_age_days=10) for label, _, _ in ASSETS if label in prices}
    bt = B.backtest(weeks, flags, asset_w)
    i_now = len(weeks) - 1
    while i_now > 0 and p["fear"][i_now] is None:
        i_now -= 1
    ana = B.analogs(p, weeks, asset_w["S&P 500"], i_now)
    active = [rid for rid in B.READ_IDS if flags[i_now].get(rid) is not None]
    outlook = B.outlook(active, bt, ana)
    reads = []
    for rid, name, family, means in B.READS:
        e = bt["reads"][rid]
        prev_on = [i for i in range(max(0, i_now - 12), i_now) if flags[i].get(rid) is not None]
        reads.append({"id": rid, "name": name, "family": family, "means": means, "on": rid in active,
                      "strength": flags[i_now].get(rid), "judged": rid in flags[i_now], "edge": B.edge_verdict(e, bt["baseline"]),
                      "weeks_on_last_12": len(prev_on), "test": e})
    i_prev = max(0, i_now - 4)
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now_iso(),
        "as_of": weeks[i_now].isoformat(), "spx_last_close": prices["S&P 500"][-1][0],
        "now": {"week": weeks[i_now].isoformat(), "fear": p["fear"][i_now], "mood": p["mood"][i_now],
                "mood_4w_ago": p["mood"][i_prev], "crowd": p["crowd"][i_now], "active": active,
                "warnings": B.caution_warnings(p, i_now), "gauges": B.gauges_now(p, i_now),
                "spx_dd_pct": B.r2((p["dd"][i_now] or 0) * 100) if p["dd"][i_now] is not None else None,
                "spx_trend_pct": B.r2((p["trend"][i_now] or 0) * 100) if p["trend"][i_now] is not None else None,
                "margin_yoy_pct": B.r2((p["margin_yoy"][i_now] or 0) * 100) if p["margin_yoy"][i_now] is not None else None,
                "spec_net_pct": p["spec_net"][i_now], "lev_net_pct": p["lev_net"][i_now], "am_net_pct": p["am_net"][i_now]},
        "outlook": outlook, "analogs": ana, "reads": reads, "baseline": bt["baseline"],
        "assets": [a for a, _, _ in ASSETS if a in asset_w],
        "mood_years": B.month_grid(weeks, p["mood"]),
        "read_years": B.read_years(weeks, flags),
        "strip": B.read_strip(weeks, flags, 156),
        "today": todays_tells(),
        "sources": {"prices": price_how, "fred": fred_how,
                    "margin": {"source": "FINRA margin statistics (JustHodl bank)", "first": m_first, "last": m_last},
                    "cftc": {"legacy": {"first": leg[0][0] if leg else None, "last": leg[-1][0] if leg else None},
                             "tff": {"first": tff_lev[0][0] if tff_lev else None, "last": tff_lev[-1][0] if tff_lev else None}}},
        "method": {"lookback_weeks": B.LOOKBACK, "first_test_year": B.FIRST_TEST_YEAR, "episode_gap_weeks": B.EPISODE_GAP,
                   "fear_parts": {k: v[0] for k, v in B.FEAR_PARTS.items()},
                   "note": "Every part is ranked against the five years before each week, so no read uses what came later. The rules were written once, by hand, from how each market state is commonly defined; they were not tuned to the results. Past results are what happened, not a promise."},
        "run_seconds": None,
    }
    hist = {"engine": ENGINE, "generated_at": doc["generated_at"],
            "weeks": [w.isoformat() for w in weeks],
            "cols": {k: [B.r2(v, 4) if isinstance(v, float) else v for v in p[k]] for k in
                     ("spx", "fear", "mood", "crowd", "vix", "credit", "nfci", "dd", "trend", "margin_yoy", "spec_net", "lev_net", "am_net")},
            "reads": {rid: [flags[i].get(rid) for i in range(len(weeks))] for rid in B.READ_IDS}}
    cache_out = {"px": {k: v for k, v in prices.items()}, "fred": fred_pts, "cot": cache.get("cot") or {}, "saved_at": doc["generated_at"]}
    doc["run_seconds"] = round(time.time() - t0, 1)
    return doc, hist, cache_out


def log_outlook_signal(doc, table=None):
    v = (doc.get("outlook") or {}).get("verdict")
    if v not in ("TAILWIND", "HEADWIND"):
        return 0
    try:
        from signals_emit import log_signal
        import price_bank
        ser = price_bank.Bank(s3(), S3_BUCKET).equity("SPY")
        px = float(ser.c[-1])
        table = table or boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
        o = doc["outlook"]
        ok = log_signal(table, SIGNAL_TYPE, "SPY", "UP" if v == "TAILWIND" else "DOWN", [5, 21, 63], px, confidence=0.55,
                        rationale="Smart money reads %s: active %s; mood %s; history leans %+.1f pts over 13 weeks vs all weeks (week of %s)" % (
                            v, ", ".join(doc["now"]["active"]) or "none", doc["now"]["mood"], o.get("lean_pct") or 0, doc["as_of"]),
                        signal_value=str(o.get("lean_pct")), metadata={"engine": ENGINE, "verdict": v, "as_of": doc["as_of"]})
        return 1 if ok else 0
    except Exception as e:  # noqa: BLE001
        print("[signal] %s" % str(e)[:100])
        return 0


def lambda_handler(event=None, context=None):
    event = event or {}
    doc, hist, cache_out = build()
    dry = bool(event.get("dry_run"))
    sizes = {}
    if not dry:
        sizes["doc"] = put_json(DOCUMENT, doc)
        sizes["history"] = put_json(HISTORY, hist, cache="max-age=3600")
        sizes["cache"] = put_json(CACHE, cache_out, cache="no-store", gz=True)
    signals = 0 if dry or event.get("no_signal") else log_outlook_signal(doc)
    out = {"ok": True, "dry_run": dry, "as_of": doc["as_of"], "mood": doc["now"]["mood"], "active": doc["now"]["active"],
           "outlook": doc["outlook"]["verdict"], "weeks": len(hist["weeks"]), "sizes": sizes, "signals": signals,
           "sources": {k: v.get("source") for k, v in doc["sources"]["prices"].items()}, "run_seconds": doc["run_seconds"]}
    if dry and event.get("return_doc"):
        out["doc"] = doc
    print(json.dumps(out)[:2000])
    return out
