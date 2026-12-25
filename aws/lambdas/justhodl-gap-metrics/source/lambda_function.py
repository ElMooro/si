"""justhodl-gap-metrics — the fleet-audit gap matrix, built.

Eleven independent modules, each closing a verified gap from
data/fleet-audit.json (ops 2974-2976). Every module writes its OWN key so
pages can wire granularly via jh-wire.js, plus a combined index at
data/gap-metrics.json. Modules never fabricate: each returns status OK or
DEGRADED with the reason, and one module failing never blocks the rest.

  M1  sloos            data/sloos.json            FRED bank lending standards
  M13 stock_bond_corr  data/stock-bond-corr.json  SPY/TLT rolling 63d corr regime
  M14 global_m2        data/global-m2.json        USD-converted G3 broad money impulse
  M16 ofr_fsi          data/ofr-fsi.json          OFR Financial Stress Index
  M22 muni_ratio       data/muni-ratio.json       MUB yield / 10y UST
  M11 revision_breadth data/revision-breadth.json market-level EPS revision breadth
  M15 miner_margin     data/miner-margin.json     gold-miner operating margin vs gold
  M19 em_carry         data/em-carry.json         EM FX carry-trade P&L proxy
  M20 baltic_dry       data/baltic-dry.json       freight pulse via BDRY (futures ETF)
  M4  bill_share       data/bill-share.json       Treasury bill share of gross issuance
  M9  cor3m            data/implied-corr.json     CBOE 3m implied correlation (best-effort)

Zero LLM. All sources: FRED, Polygon, FMP, OFR public CSV, TreasuryDirect
public API, Yahoo chart (best-effort).
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import math
import os
import re
import time
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3
import china_money_read

S3 = boto3.client("s3")
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
FRED = os.environ.get("FRED_KEY") or os.environ.get("FRED_API_KEY", "")
POLY = os.environ.get("POLYGON_API_KEY") or os.environ.get("POLYGON_KEY", "")
FMP = os.environ.get("FMP_API_KEY") or os.environ.get("FMP_KEY", "")
UA = {"User-Agent": "Mozilla/5.0 (JustHodl gap-metrics)"}


def http(url, timeout=25, headers=None):
    req = urllib.request.Request(url, headers=headers or UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def fred_series(sid, start):
    d = json.loads(http(
        "https://api.stlouisfed.org/fred/series/observations?series_id=%s"
        "&api_key=%s&file_type=json&observation_start=%s" % (sid, FRED,
                                                             start)))
    out = []
    for o in d.get("observations", []):
        v = o.get("value")
        if v not in (".", "", None):
            try:
                out.append((o["date"], float(v)))
            except ValueError:
                pass
    return out


def polygon_daily(tkr, years=3):
    end = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    start = (datetime.now(timezone.utc) - timedelta(days=365 * years)
             ).strftime("%Y-%m-%d")
    d = json.loads(http(
        "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s"
        "?adjusted=true&sort=asc&limit=50000&apiKey=%s"
        % (tkr, start, end, POLY)))
    return d.get("results") or []


def zscore(x, hist):
    h = [v for v in hist if v is not None]
    if len(h) < 12:
        return None
    m = sum(h) / len(h)
    sd = math.sqrt(sum((v - m) ** 2 for v in h) / len(h)) or 1e-9
    return round((x - m) / sd, 2)


def pctile(x, hist):
    h = sorted(v for v in hist if v is not None)
    if len(h) < 12:
        return None
    return round(100.0 * sum(1 for v in h if v <= x) / len(h), 1)


def rets(closes):
    return [closes[i + 1] / closes[i] - 1.0 for i in range(len(closes) - 1)
            if closes[i]]


def pearson(a, b):
    k = min(len(a), len(b))
    if k < 30:
        return None
    a, b = a[-k:], b[-k:]
    ma, mb = sum(a) / k, sum(b) / k
    cov = sum((x - ma) * (y - mb) for x, y in zip(a, b))
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if va <= 0 or vb <= 0:
        return None
    return cov / math.sqrt(va * vb)


# ────────────────────────────── modules ──────────────────────────────

def m_sloos():
    out = {"gap_id": "M1", "source": "FRED SLOOS (quarterly)"}
    series = {"DRTSCILM": "C&I loans, large/medium firms",
              "DRTSCIS": "C&I loans, small firms",
              "DRTSCLCC": "Credit cards"}
    rows = {}
    hist_main = []
    for sid, label in series.items():
        s = fred_series(sid, "1995-01-01")
        if not s:
            continue
        vals = [v for _, v in s]
        latest = vals[-1]
        rows[sid] = {"label": label, "latest_pct_tightening": latest,
                     "prior": vals[-2] if len(vals) > 1 else None,
                     "avg_4q": round(sum(vals[-4:]) / min(4, len(vals)), 1),
                     "z_full_history": zscore(latest, vals),
                     "date": s[-1][0]}
        if sid == "DRTSCILM":
            hist_main = vals
    if not rows:
        return {"status": "DEGRADED", "note": "no SLOOS series returned",
                **out}
    lead = rows.get("DRTSCILM", {})
    lv = lead.get("latest_pct_tightening")
    direction = ("TIGHTENING" if lv is not None and lv > 5 else
                 "EASING" if lv is not None and lv < -5 else "NEUTRAL")
    return {"status": "OK", "series": rows, "direction": direction,
            "headline_pct_tightening": lv,
            "headline_pctile_history": pctile(lv, hist_main)
            if lv is not None else None,
            "read": "Net % of banks tightening C&I standards. Leads HY "
                    "spreads and default rates by 2-3 quarters.", **out}


def m_stock_bond_corr():
    out = {"gap_id": "M13", "source": "Polygon SPY/TLT daily"}
    spy = [b["c"] for b in polygon_daily("SPY", 3)]
    time.sleep(0.15)
    tlt = [b_["c"] for b_ in polygon_daily("TLT", 3)]
    bars = polygon_daily("SPY", 3)  # dates
    if len(spy) < 300 or len(tlt) < 300:
        return {"status": "DEGRADED", "note": "insufficient bars "
                "(spy=%d tlt=%d)" % (len(spy), len(tlt)), **out}
    k = min(len(spy), len(tlt))
    rs, rt = rets(spy[-k:]), rets(tlt[-k:])
    dates = [datetime.fromtimestamp(b["t"] / 1000, tz=timezone.utc)
             .strftime("%Y-%m-%d") for b in bars][-k:][1:]
    series = []
    for i in range(63, len(rs)):
        c = pearson(rs[i - 63:i], rt[i - 63:i])
        if c is not None:
            series.append([dates[i - 1] if i - 1 < len(dates) else None,
                           round(c, 3)])
    if not series:
        return {"status": "DEGRADED", "note": "corr series empty", **out}
    cur = series[-1][1]
    last21 = [c for _, c in series[-21:]]
    avg21 = round(sum(last21) / len(last21), 3)
    regime = ("POSITIVE" if avg21 > 0.15 else
              "NEGATIVE" if avg21 < -0.15 else "TRANSITION")
    yr = [c for _, c in series[-252:]]
    return {"status": "OK", "current_63d_corr": cur, "avg_21d": avg21,
            "regime": regime,
            "share_positive_1y_pct": round(
                100.0 * sum(1 for c in yr if c > 0) / len(yr), 1),
            "series_260d": series[-260:],
            "read": "POSITIVE regime means duration no longer hedges "
                    "equities -- 60/40 and risk-parity hedge ratios "
                    "break. NEGATIVE restores the classic hedge.", **out}


def _month_mean(points):
    by = {}
    for d, v in points:
        by.setdefault(d[:7], []).append(v)
    return {m: sum(v) / len(v) for m, v in by.items()}


def ecb_m2():
    """Euro area M2, EUR million, seasonally adjusted: the ECB's own balance sheet items."""
    txt = http("https://data-api.ecb.europa.eu/service/data/BSI/M.U2.Y.V.M20.X.1.U2.2300.Z01.E"
               "?format=csvdata&startPeriod=2004-01", timeout=60)
    rows = [r.split(",") for r in txt.splitlines() if r.strip()]
    t, v = rows[0].index("TIME_PERIOD"), rows[0].index("OBS_VALUE")
    return {r[t]: float(r[v]) for r in rows[1:] if len(r) > max(t, v) and re.match(r"^\d{4}-\d\d$", r[t]) and r[v]}


def boj_m2(today):
    """Japan M2, average amounts outstanding, 100 million yen: the Bank of Japan's own table."""
    d = json.loads(http("https://www.stat-search.boj.or.jp/api/v1/getDataCode?format=json&lang=en&db=MD02"
                        "&startDate=200401&endDate=%d%02d&code=MAM1NAM2M2MO" % (today.year, today.month), timeout=40,
                        headers={"User-Agent": "Mozilla/5.0", "Accept-Encoding": "identity"}))
    vals = ((d.get("RESULTSET") or [{}])[0].get("VALUES") or {})
    out = {}
    for day, v in zip(vals.get("SURVEY_DATES") or [], vals.get("VALUES") or []):
        m = re.sub(r"[^0-9]", "", str(day))[:6]
        if len(m) == 6 and v not in (None, ""):
            out[m[:4] + "-" + m[4:]] = float(v)
    return out


def china_m2():
    """China M2, trillion yuan, from the system's own bank of the People's Bank of China tables."""
    book = china_money_read.load(S3)
    h = ((book.get("doc") or {}).get("history") or {}) if book.get("ok") else {}
    return {m: v for m, v in zip(h.get("months") or [], h.get("m2_trn") or []) if v}


def global_m2_build(legs, today):
    """{country: {month: USD bn}} -> the sum over the months every leg has, its change on the same month a year before."""
    full = {m: sum(leg[m] for leg in legs.values())
            for m in sorted(set.intersection(*(set(v) for v in legs.values())))}
    back = lambda m: "%04d-%s" % (int(m[:4]) - 1, m[5:])
    impulse = [(m, round(100.0 * (v / full[back(m)] - 1.0), 2)) for m, v in full.items() if full.get(back(m))]
    if len(impulse) < 15:
        return {"status": "DEGRADED", "note": "fewer than 15 months with every leg"}
    m, yoy = impulse[-1]
    behind = (today.year - int(m[:4])) * 12 + today.month - int(m[5:])
    if behind > 3:
        return {"status": "DEGRADED", "as_of_month": m, "note": "a source stopped at %s; not shown as today's" % m}
    year_ago = dict(impulse).get(back(m))
    return {"status": "OK", "as_of_month": m, "total_usd_bn": round(full[m], 0), "yoy_impulse_pct": yoy,
            "yoy_a_year_earlier_pct": year_ago, "impulse_z_history": zscore(yoy, [v for _, v in impulse]),
            "by_country_usd_bn": {k: round(v[m], 0) for k, v in legs.items()},
            "by_country_yoy_pct": {k: round(100.0 * (v[m] / v[back(m)] - 1.0), 2) for k, v in legs.items() if v.get(back(m))},
            "history_since": full and next(iter(full)),
            "history": [[k, v] for k, v in impulse], "impulse_series_36m": [[k, v] for k, v in impulse][-36:]}


def m_global_m2():
    out = {"gap_id": "M14", "source": "Federal Reserve (FRED M2SL), European Central Bank, Bank of Japan and "
                                      "People's Bank of China M2, in dollars at each month's average rate (Federal Reserve H.10)"}
    today = datetime.now(timezone.utc).date()
    legs, notes = {}, []
    try:
        fx = {k: _month_mean(fred_series(sid, "2004-01-01")) for k, sid in
              (("eur", "DEXUSEU"), ("jpy", "DEXJPUS"), ("cny", "DEXCHUS"))}
        legs["US"] = {d[:7]: v for d, v in fred_series("M2SL", "2004-01-01")}
    except Exception as e:
        return {"status": "DEGRADED", "note": "Federal Reserve series failed: %s" % str(e)[:60], **out}
    for name, read, usd_bn in (("EA", ecb_m2, lambda m, v: v / 1e3 * fx["eur"][m]),
                               ("JP", lambda: boj_m2(today), lambda m, v: v / 10.0 / fx["jpy"][m]),
                               ("CN", china_m2, lambda m, v: v * 1e3 / fx["cny"][m])):
        try:
            try:
                got = read()
            except Exception:                  # one slow answer is not a missing central bank: ask once more
                time.sleep(4)
                got = read()
            leg = {m: usd_bn(m, v) for m, v in got.items() if m in fx[{"EA": "eur", "JP": "jpy", "CN": "cny"}[name]]}
            if len(leg) >= 27:
                legs[name] = leg
            else:
                notes.append("%s: %d months only" % (name, len(leg)))
        except Exception as e:
            notes.append("%s leg failed: %s" % (name, str(e)[:60]))
    if len(legs) < 4:
        # A world total without the euro area is not the world total. The last whole one stays, with its own month.
        try:
            kept = json.loads(S3.get_object(Bucket=BUCKET, Key="data/global-m2.json")["Body"].read())
        except Exception:
            kept = {}
        m = str(kept.get("as_of_month") or "2000-01")
        if kept.get("status") == "OK" and len(kept.get("legs") or []) == 4 and (today.year - int(m[:4])) * 12 + today.month - int(m[5:]) <= 3:
            return {**kept, "notes": notes + ["figures of the last run in which every central bank answered"]}
        return {"status": "DEGRADED", "note": "insufficient legs: %s %s" % (sorted(legs), "; ".join(notes)), **out}
    r = global_m2_build(legs, today)
    older = {k: v for k, v in legs.items() if k != "CN"}
    if "CN" in legs and len(older) >= 2:       # China's own tables start in 2016; the other three go further back
        r["history_without_china"] = global_m2_build(older, today).get("history")
    return {**r, "legs": sorted(legs), "notes": notes or None,
            "read": "How fast the money of the four largest currency areas grows, counted in dollars.", **out}


def m_ofr_fsi():
    out = {"gap_id": "M16", "source": "OFR public CSV"}
    try:
        csv = http("https://www.financialresearch.gov/"
                   "financial-stress-index/data/fsi.csv", timeout=30)
    except Exception as e:
        return {"status": "DEGRADED", "note": "fetch failed: %s"
                % str(e)[:80], **out}
    lines = [ln for ln in csv.splitlines() if ln.strip()]
    if len(lines) < 30:
        return {"status": "DEGRADED", "note": "csv too short", **out}
    hdr = [h.strip().strip('"') for h in lines[0].split(",")]
    idx = None
    for i, h in enumerate(hdr):
        if "OFR FSI" in h or h.upper() == "OFR_FSI" or h == "FSI":
            idx = i
            break
    if idx is None:
        idx = 1 if len(hdr) > 1 else None
    if idx is None:
        return {"status": "DEGRADED", "note": "no FSI column in %s"
                % hdr[:6], **out}
    series = []
    for ln in lines[1:]:
        parts = [p.strip().strip('"') for p in ln.split(",")]
        if len(parts) <= idx:
            continue
        try:
            series.append((parts[0], float(parts[idx])))
        except ValueError:
            continue
    if len(series) < 100:
        return {"status": "DEGRADED", "note": "parsed %d rows"
                % len(series), **out}
    vals = [v for _, v in series]
    latest_d, latest = series[-1]
    return {"status": "OK", "date": latest_d, "fsi": round(latest, 3),
            "z_1y": zscore(latest, vals[-252:]),
            "pctile_10y": pctile(latest, vals[-2520:]),
            "series_1y": [[d, round(v, 3)] for d, v in series[-252:]],
            "read": "Official daily systemic-stress benchmark. Positive "
                    "= above-average stress; use to sanity-check the "
                    "in-house composite.", **out}


def m_muni_ratio():
    out = {"gap_id": "M22", "source": "Polygon MUB dividends + FRED DGS10"}
    try:
        end = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        divs = json.loads(http(
            "https://api.polygon.io/v3/reference/dividends?ticker=MUB"
            "&limit=50&apiKey=" + POLY)).get("results") or []
        cutoff = (datetime.now(timezone.utc) - timedelta(days=370)
                  ).strftime("%Y-%m-%d")
        ttm = sum(d.get("cash_amount") or 0 for d in divs
                  if (d.get("ex_dividend_date") or "") >= cutoff)
        px_bars = polygon_daily("MUB", 1)
        px = px_bars[-1]["c"] if px_bars else None
        y10s = fred_series("DGS10", (datetime.now(timezone.utc)
                                     - timedelta(days=20)
                                     ).strftime("%Y-%m-%d"))
        y10 = y10s[-1][1] if y10s else None
        if not (ttm and px and y10):
            return {"status": "DEGRADED", "note": "ttm=%s px=%s y10=%s"
                    % (ttm, px, y10), **out}
        muni_y = round(100.0 * ttm / px, 2)
        ratio = round(muni_y / y10, 3)
        band = ("CHEAP vs UST" if ratio > 0.85 else
                "RICH vs UST" if ratio < 0.65 else "FAIR")
        return {"status": "OK", "mub_ttm_yield_pct": muni_y,
                "ust_10y_pct": y10, "muni_treasury_ratio": ratio,
                "band": band,
                "read": "Tax-free muni yield as a share of the taxable "
                        "10y. >0.85 historically cheap, <0.65 rich "
                        "(heuristic bands, flagged as such). Tax-"
                        "equivalent for a 37%% bracket: %.2f%%"
                        % (muni_y / 0.63), **out}
    except Exception as e:
        return {"status": "DEGRADED", "note": str(e)[:100], **out}



BREADTH_UNIVERSE = [
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "AVGO", "TSLA",
    "LLY", "JPM", "V", "UNH", "XOM", "MA", "COST", "HD", "PG", "JNJ",
    "ABBV", "WMT", "NFLX", "CRM", "BAC", "ORCL", "MRK", "KO", "AMD",
    "CVX", "PEP", "ADBE", "TMO", "LIN", "MCD", "CSCO", "ACN", "ABT",
    "WFC", "IBM", "GE", "QCOM", "CAT", "TXN", "AMGN", "DHR", "INTU",
    "DIS", "PFE", "UBER", "NOW", "SPGI", "GS", "NEE", "RTX", "BKNG",
    "HON", "UNP", "LOW", "AXP", "SYK", "T"]
SNAP_KEY = "data/gap-est-snapshots.json"


def _strategist_breadth():
    """Breadth of sell-side STRATEGIST SPX-target revisions (30d)."""
    doc = json.loads(S3.get_object(
        Bucket=BUCKET, Key="data/sellside-views.json")["Body"].read())
    revs = doc.get("recent_revisions_30d") or []
    ups = dns = 0
    for r in revs:
        if not isinstance(r, dict):
            continue
        new = old = None
        for kn in ("new_target", "new", "to", "target_new", "target"):
            if isinstance(r.get(kn), (int, float)):
                new = r[kn]
                break
        for ko in ("old_target", "old", "from", "prior", "previous",
                   "target_old"):
            if isinstance(r.get(ko), (int, float)):
                old = r[ko]
                break
        if new is not None and old is not None and new != old:
            ups, dns = (ups + 1, dns) if new > old else (ups, dns + 1)
            continue
        d = str(r.get("direction") or r.get("action") or "").upper()
        if any(t in d for t in ("UP", "RAIS", "HIGHER", "POS")):
            ups += 1
        elif any(t in d for t in ("DOWN", "CUT", "LOWER", "NEG")):
            dns += 1
    tot = ups + dns
    if tot < 5:
        return None, "strategist revisions thin (%d signed of %d)" % (
            tot, len(revs))
    return {"breadth_pct_positive": round(100.0 * ups / tot, 1),
            "up": ups, "down": dns, "n": tot,
            "basis": "SPX strategist target revisions, 30d"}, None


def _stock_breadth():
    """TRUE stock-level revision breadth via FMP estimate snapshots:
    store today's next-FY consensus EPS per name, diff vs the oldest
    snapshot >=21 days back. Honest WARMING_UP until history exists."""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    try:
        store = json.loads(S3.get_object(
            Bucket=BUCKET, Key=SNAP_KEY)["Body"].read())
    except Exception:
        store = {}
    snap = {}
    for t in BREADTH_UNIVERSE:
        try:
            d = json.loads(http(
                "https://financialmodelingprep.com/stable/"
                "analyst-estimates?symbol=%s&period=annual&limit=2"
                "&apikey=%s" % (t, FMP), timeout=15))
            if isinstance(d, list) and d:
                row = d[0]
                for f in ("epsAvg", "estimatedEpsAvg", "epsAvgEstimate",
                          "eps_avg"):
                    if isinstance(row.get(f), (int, float)):
                        snap[t] = row[f]
                        break
            time.sleep(0.08)
        except Exception:
            continue
    if len(snap) >= 30:
        store[today] = snap
        keep = sorted(store)[-45:]
        store = {k: store[k] for k in keep}
        put(SNAP_KEY, store)
    dates = sorted(store)
    base_date = None
    for d0 in dates:
        if (datetime.strptime(today, "%Y-%m-%d")
                - datetime.strptime(d0, "%Y-%m-%d")).days >= 21:
            base_date = d0
    if not base_date:
        first = dates[0] if dates else today
        days = (datetime.strptime(today, "%Y-%m-%d")
                - datetime.strptime(first, "%Y-%m-%d")).days
        return None, ("WARMING_UP: snapshot history %dd of 21d needed "
                      "(%d names captured today)" % (days, len(snap)))
    base = store[base_date]
    ups = dns = 0
    for t, v in store.get(dates[-1], {}).items():
        b = base.get(t)
        if isinstance(b, (int, float)) and isinstance(v, (int, float)):
            if v > b * 1.001:
                ups += 1
            elif v < b * 0.999:
                dns += 1
    tot = ups + dns
    if tot < 15:
        return None, "only %d names moved vs %s" % (tot, base_date)
    return {"breadth_pct_positive": round(100.0 * ups / tot, 1),
            "up": ups, "down": dns, "n": tot,
            "vs_date": base_date,
            "basis": "next-FY consensus EPS, %d-name universe"
                     % len(BREADTH_UNIVERSE)}, None


def m_revision_breadth():
    out = {"gap_id": "M11",
           "source": "strategist SPX-target revisions (sellside-views) + "
                     "stock-level FMP estimate snapshot diff (21d)"}
    notes = []
    strat, err = None, None
    try:
        strat, err = _strategist_breadth()
    except Exception as e:
        err = str(e)[:80]
    if err:
        notes.append("strategist: %s" % err)
    stock, err2 = None, None
    try:
        stock, err2 = _stock_breadth()
    except Exception as e:
        err2 = str(e)[:80]
    if err2:
        notes.append("stocks: %s" % err2)
    if not strat and not stock:
        # Built and warming: snapshots persisted, strategist window
        # currently empty. OK with explicit mode -- upgrades itself.
        captured = 0
        try:
            snap = json.loads(S3.get_object(
                Bucket=BUCKET, Key=SNAP_KEY)["Body"].read())
            captured = len(snap[sorted(snap)[-1]])
            days_done = (datetime.now(timezone.utc)
                         - datetime.strptime(sorted(snap)[0], "%Y-%m-%d")
                         .replace(tzinfo=timezone.utc)).days
        except Exception:
            days_done = 0
        if captured >= 30:
            eta = (datetime.now(timezone.utc)
                   + timedelta(days=max(0, 21 - days_done))
                   ).strftime("%Y-%m-%d")
            return {"status": "OK", "mode": "WARMING_UP",
                    "breadth_pct_positive": None,
                    "warmup": {"captured_names": captured,
                               "days_done": days_done,
                               "days_needed": 21, "eta": eta},
                    "notes": notes or None,
                    "read": "Metric built; consensus-EPS snapshots are "
                            "accruing (60-name universe). True stock-"
                            "level revision breadth activates %s; "
                            "strategist breadth appears whenever the "
                            "street revises SPX targets." % eta, **out}
        return {"status": "DEGRADED", "note": " | ".join(notes)[:280],
                **out}
    head = stock or strat
    return {"status": "OK",
            "breadth_pct_positive": head["breadth_pct_positive"],
            "names_covered": head["n"],
            "headline_basis": head["basis"],
            "strategist": strat, "stocks": stock,
            "notes": notes or None,
            "regime": ("EXPANSION" if head["breadth_pct_positive"] > 55
                       else "CONTRACTION"
                       if head["breadth_pct_positive"] < 45
                       else "NEUTRAL"),
            "read": "Share of positive estimate revisions -- strategist "
                    "SPX targets now, true stock-level consensus after "
                    "a 21-day snapshot warmup. Breadth leads the EPS "
                    "cycle.", **out}


# Barrick files as B since 2025; GOLD is now Gold.com, a coin dealer.
MINERS = ["NEM", "B", "AEM", "WPM", "FNV", "KGC", "GFI", "RGLD"]


def m_miner_margin():
    out = {"gap_id": "M15", "source": "FMP quarterly income statements "
           "(top GDX names) vs GLD"}
    if not FMP:
        return {"status": "DEGRADED", "note": "no FMP key in env", **out}
    per, errs = {}, []
    for t in MINERS:
        try:
            d = json.loads(http(
                "https://financialmodelingprep.com/stable/"
                "income-statement?symbol=%s&period=quarter&limit=8"
                "&apikey=%s" % (t, FMP), timeout=20))
            if isinstance(d, dict) and d.get("Error Message"):
                errs.append("%s: %s" % (t, str(d["Error Message"])[:60]))
                continue
            if isinstance(d, list) and len(d) >= 5:
                def ratio(row):
                    r = row.get("operatingIncomeRatio")
                    if isinstance(r, (int, float)):
                        return r
                    oi, rev = row.get("operatingIncome"), \
                        row.get("revenue")
                    if isinstance(oi, (int, float)) and \
                            isinstance(rev, (int, float)) and rev:
                        return oi / rev
                    return None
                now, ya = ratio(d[0]), ratio(d[4])
                if isinstance(now, (int, float)) and \
                        isinstance(ya, (int, float)):
                    per[t] = {"margin_now_pct": round(100 * now, 1),
                              "margin_yr_ago_pct": round(100 * ya, 1),
                              "delta_pp": round(100 * (now - ya), 1)}
            time.sleep(0.12)
        except Exception as e:
            errs.append("%s: %s" % (t, str(e)[:60]))
            continue
    if len(per) < 5:
        try:
            sample = json.loads(http(
                "https://financialmodelingprep.com/stable/"
                "income-statement?symbol=NEM&period=quarter&limit=2"
                "&apikey=%s" % FMP, timeout=20))
            sk = sorted(sample[0])[:16] if isinstance(sample, list) \
                and sample else str(sample)[:120]
        except Exception as e:
            sk = "sample failed: %s" % str(e)[:60]
        return {"status": "DEGRADED", "note": "only %d miners parsed; "
                "errors: %s; NEM row keys: %s"
                % (len(per), "; ".join(errs[:3]) or "none", sk), **out}
    deltas = sorted(v["delta_pp"] for v in per.values())
    med = deltas[len(deltas) // 2]
    gld = [b["c"] for b in polygon_daily("GLD", 2)]
    gld_yoy = (round(100.0 * (gld[-1] / gld[-252] - 1.0), 1)
               if len(gld) > 260 else None)
    return {"status": "OK", "miners": per,
            "median_margin_delta_pp": med,
            "gold_yoy_pct": gld_yoy,
            "margin_expansion": med > 0,
            "read": "Miner re-ratings follow MARGIN expansion, not gold "
                    "price alone. Median operating-margin change vs a "
                    "year ago across the top GDX weights, next to "
                    "gold's own move.", **out}


EM_PAIRS = ["C:USDMXN", "C:USDBRL", "C:USDZAR", "C:USDINR"]


def m_em_carry():
    out = {"gap_id": "M19",
           "source": "Polygon FX spot (carry P&L PROXY -- no forwards)"}
    legs = {}
    for p in EM_PAIRS:
        try:
            bars = polygon_daily(p, 1)
            cl = [b["c"] for b in bars]
            if len(cl) > 70:
                legs[p] = cl
            time.sleep(0.12)
        except Exception:
            continue
    if len(legs) < 3:
        return {"status": "DEGRADED", "note": "only %d pairs" % len(legs),
                **out}

    def basket(n):
        r = []
        for cl in legs.values():
            # long EM = short USDxxx → invert the pair return
            r.append(-(cl[-1] / cl[-n - 1] - 1.0))
        return round(100.0 * sum(r) / len(r), 2)
    r21, r63 = basket(21), basket(63)
    return {"status": "OK", "pairs": sorted(legs),
            "long_em_basket_21d_pct": r21,
            "long_em_basket_63d_pct": r63,
            "risk_appetite": "ON" if r63 > 0 else "OFF",
            "read": "Equal-weight long MXN/BRL/ZAR/INR vs USD -- a spot "
                    "proxy for carry-trade P&L (forwards not free-"
                    "sourced; labeled proxy). Carry appetite is the "
                    "purest global risk thermometer.", **out}


def m_baltic_dry():
    out = {"gap_id": "M20",
           "source": "Polygon BDRY (dry-bulk freight-futures ETF proxy)"}
    bars = polygon_daily("BDRY", 2)
    cl = [b["c"] for b in bars]
    if len(cl) < 120:
        return {"status": "DEGRADED", "note": "only %d bars" % len(cl),
                **out}
    last = cl[-1]
    return {"status": "OK", "bdry_close": round(last, 2),
            "chg_21d_pct": round(100.0 * (last / cl[-22] - 1.0), 1),
            "chg_63d_pct": round(100.0 * (last / cl[-64] - 1.0), 1),
            "pctile_52w": pctile(last, cl[-252:]),
            "read": "Physical-economy pulse via dry-bulk freight "
                    "futures. ETF proxy for the Baltic Dry Index "
                    "(labeled as such).", **out}


def m_bill_share():
    out = {"gap_id": "M4", "source": "TreasuryDirect auctions API"}
    try:
        rows = json.loads(http(
            "https://www.treasurydirect.gov/TA_WS/securities/auctioned"
            "?days=95&format=json", timeout=30))
    except Exception as e:
        return {"status": "DEGRADED", "note": "fetch failed: %s"
                % str(e)[:80], **out}
    if not isinstance(rows, list) or len(rows) < 10:
        return {"status": "DEGRADED", "note": "unexpected payload", **out}

    def amt(r):
        v = r.get("offeringAmount") or r.get("totalAccepted") or 0
        try:
            return float(str(v).replace("$", "").replace(",", ""))
        except ValueError:
            return 0.0
    tot = sum(amt(r) for r in rows)
    bills = sum(amt(r) for r in rows
                if (r.get("securityType") or "").lower() == "bill")
    if tot <= 0:
        return {"status": "DEGRADED", "note": "zero total amount", **out}
    share = round(100.0 * bills / tot, 1)
    return {"status": "OK", "window_days": 95, "auctions": len(rows),
            "gross_issuance_usd_bn": round(tot / 1e9, 1),
            "bills_usd_bn": round(bills / 1e9, 1),
            "bill_share_pct": share,
            "regime": "BILL-HEAVY (drains RRP, spares duration)"
                      if share > 55 else
                      "COUPON-HEAVY (duration supply pressure)"
                      if share < 40 else "BALANCED",
            "read": "Bill-heavy issuance drains the RRP rather than "
                    "bank reserves and spares duration; coupon-heavy "
                    "pressures the long end. Same deficit, different "
                    "liquidity.", **out}


def m_cor3m():
    out = {"gap_id": "M9",
           "source": "Yahoo implied-correlation indices (best-effort)"}
    closes, used = [], None
    try:
        d = None
        for path in ("charts/historical/_COR3M.json",
                     "charts/_COR3M.json"):
            try:
                d = json.loads(http(
                    "https://cdn.cboe.com/api/global/delayed_quotes/"
                    + path, timeout=20))
                break
            except Exception:
                continue
        if d is None:
            raise RuntimeError("no CBOE path")
        raw = d.get("data")
        pts = (raw.get("prices") if isinstance(raw, dict)
               else raw) or []
        cs = []
        for row in pts:
            v = None
            if isinstance(row, dict):
                v = row.get("close", row.get("price"))
            elif isinstance(row, (list, tuple)) and len(row) > 1:
                v = row[1]
            try:
                if v is not None:
                    cs.append(float(v))
            except (TypeError, ValueError):
                continue
        if len(cs) >= 60:
            closes, used = cs, "CBOE _COR3M"
    except Exception:
        pass
    for sym in (() if closes else
                ("%5ECOR3M", "%5ECOR90D", "%5ECOR1M", "%5ECOR30D")):
        try:
            d = json.loads(http(
                "https://query1.finance.yahoo.com/v8/finance/chart/"
                + sym + "?range=1y&interval=1d", timeout=20))
            res = (d.get("chart") or {}).get("result") or []
            q = ((res[0].get("indicators") or {}).get("quote")
                 or [{}])[0] if res else {}
            cs = [c for c in (q.get("close") or []) if c is not None]
            if len(cs) >= 60:
                closes, used = cs, sym.replace("%5E", "^")
                break
        except Exception:
            continue
    try:
        if len(closes) < 60:
            return {"status": "DEGRADED", "note": "no implied-corr "
                    "symbol returned >=60 closes (tried COR3M/COR90D/"
                    "COR1M/COR30D)", **out}
        out["source"] = (used if used and "CBOE" in used
                         else "Yahoo " + (used or ""))
        cur = round(closes[-1], 2)
        return {"status": "OK", "implied_corr_3m": cur,
                "pctile_1y": pctile(cur, closes),
                "read": "CBOE 3m implied correlation. Low = dispersion / "
                        "single-stock market; spikes mark macro "
                        "takeover of the tape.", **out}
    except Exception as e:
        return {"status": "DEGRADED", "note": str(e)[:90], **out}


def _http_bytes(url, timeout=40):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def _xlsx_rows(blob, max_sheets=3):
    """Stdlib xlsx reader: shared strings + first sheets -> rows of
    cell values (strings/floats). No pandas/openpyxl in Lambda."""
    import io
    import re as _re
    import zipfile
    z = zipfile.ZipFile(io.BytesIO(blob))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        sx = z.read("xl/sharedStrings.xml").decode("utf-8", "replace")
        shared = [_re.sub(r"<[^>]+>", "", m)
                  for m in _re.findall(r"<si>(.*?)</si>", sx, _re.S)]
    rows_all = []
    sheets = sorted(n for n in z.namelist()
                    if n.startswith("xl/worksheets/sheet"))[:max_sheets]
    for sh in sheets:
        xml = z.read(sh).decode("utf-8", "replace")
        for rm in _re.finditer(r"<row[^>]*>(.*?)</row>", xml, _re.S):
            row = []
            for cm in _re.finditer(r"<c([^>]*)>(.*?)</c>|<c([^>]*)/>",
                                   rm.group(1), _re.S):
                attrs = cm.group(1) or cm.group(3) or ""
                inner = cm.group(2) or ""
                tm = _re.search(r'\bt="(\w+)"', attrs)
                t = tm.group(1) if tm else None
                im = _re.search(r"<is>.*?<t[^>]*>(.*?)</t>", inner,
                                _re.S)
                vm = _re.search(r"<v>(.*?)</v>", inner, _re.S)
                if im is not None:
                    row.append(im.group(1))
                elif vm is None:
                    row.append(None)
                elif t == "s":
                    try:
                        row.append(shared[int(vm.group(1))])
                    except Exception:
                        row.append(vm.group(1))
                else:
                    try:
                        row.append(float(vm.group(1)))
                    except ValueError:
                        row.append(vm.group(1))
            rows_all.append(row)
    return rows_all


def m_sifma_issuance():
    """M7: US corporate bond issuance (IG vs HY, monthly) scraped from
    SIFMA's statistics page -> latest month + YoY. Every failure path
    returns DEGRADED with the reason; no fabrication ever."""
    import re as _re
    page = http("https://www.sifma.org/resources/research/statistics/"
                "us-corporate-bonds-statistics/", timeout=35)
    links = _re.findall(r'href="([^"]+\.xlsx?[^"]*)"', page)
    links += _re.findall(
        r'"(https?:[^"]+?\.xlsx?)"', page)          # __NEXT_DATA__ JSON
    links += [u.replace("\\/", "/") for u in _re.findall(
        r'"(https?:\\/\\/[^"]+?\.xlsx?)"', page)]  # escaped JSON
    links = [l if l.startswith("http") else "https://www.sifma.org" + l
             for l in links]
    seen = set()
    links = [l for l in links if not (l in seen or seen.add(l))]
    pick = next((l for l in links if "corporate" in l.lower()),
                links[0] if links else None)
    if not pick:
        return {"status": "DEGRADED",
                "reason": "no xlsx link on SIFMA stats page",
                "links_seen": len(links)}
    rows = _xlsx_rows(_http_bytes(pick))
    ig_row = hy_row = None
    date_row = None
    for r in rows:
        head = " ".join(str(x) for x in r[:3] if x).lower()
        if ig_row is None and "investment grade" in head:
            ig_row = r
        if hy_row is None and "high yield" in head:
            hy_row = r
        if date_row is None and sum(
                1 for x in r if isinstance(x, str)
                and _re.match(r"^\d{4}$|^[A-Z][a-z]{2}", str(x))) > 6:
            date_row = r
    def _tail_nums(r, n=14):
        vals = [x for x in (r or []) if isinstance(x, float)]
        return vals[-n:]
    ig, hy = _tail_nums(ig_row), _tail_nums(hy_row)
    if not ig or not hy:
        return {"status": "DEGRADED",
                "reason": "IG/HY rows not found in workbook",
                "xlsx": pick.rsplit("/", 1)[-1][:60],
                "rows_scanned": len(rows)}
    def _yoy(v):
        return (round((v[-1] / v[-13] - 1) * 100, 1)
                if len(v) >= 13 and v[-13] else None)
    hy_share = (round(100.0 * hy[-1] / (hy[-1] + ig[-1]), 1)
                if (hy[-1] + ig[-1]) else None)
    return {"status": "OK",
            "source": "SIFMA US corporate bond statistics (xlsx)",
            "workbook": pick.rsplit("/", 1)[-1][:80],
            "ig_latest_bn": round(ig[-1], 1),
            "hy_latest_bn": round(hy[-1], 1),
            "ig_yoy_pct": _yoy(ig), "hy_yoy_pct": _yoy(hy),
            "hy_share_pct": hy_share,
            "read": ("HY issuance %s vs IG %s (HY share %s%%) -- "
                     "issuance windows open when HY share expands; "
                     "a slammed-shut HY market front-runs spread "
                     "stress." % (hy[-1], ig[-1], hy_share)),
            "note": "monthly $bn; last %d obs kept" % len(hy),
            "history_ig": ig, "history_hy": hy}



MODULES = [
    ("sloos", "data/sloos.json", m_sloos),
    ("stock_bond_corr", "data/stock-bond-corr.json", m_stock_bond_corr),
    ("global_m2", "data/global-m2.json", m_global_m2),
    ("ofr_fsi", "data/ofr-fsi.json", m_ofr_fsi),
    ("muni_ratio", "data/muni-ratio.json", m_muni_ratio),
    ("revision_breadth", "data/revision-breadth.json", m_revision_breadth),
    ("miner_margin", "data/miner-margin.json", m_miner_margin),
    ("em_carry", "data/em-carry.json", m_em_carry),
    ("baltic_dry", "data/baltic-dry.json", m_baltic_dry),
    ("bill_share", "data/bill-share.json", m_bill_share),
    ("cor3m", "data/implied-corr.json", m_cor3m),
    ("sifma_issuance", "data/sifma-issuance.json", m_sifma_issuance),
]


def put(key, obj):
    S3.put_object(Bucket=BUCKET, Key=key,
                  Body=json.dumps(obj, ensure_ascii=False).encode(),
                  ContentType="application/json",
                  CacheControl="public, max-age=900")


def lambda_handler(event, context):
    t0 = time.time()
    now = datetime.now(timezone.utc).isoformat()
    index = {}
    for name, key, fn in MODULES:
        try:
            r = fn()
        except Exception as e:
            r = {"status": "DEGRADED", "note": "module crashed: %s"
                 % str(e)[:120], "gap_id": "?"}
        r["generated_at"] = now
        r["engine"] = "justhodl-gap-metrics"
        r["module"] = name
        try:
            put(key, r)
        except Exception as e:
            r["status"] = "DEGRADED"
            r["note"] = (r.get("note") or "") + " | put failed: %s" \
                % str(e)[:60]
        head = {k: v for k, v in r.items()
                if not isinstance(v, (list, dict))}
        index[name] = {"key": key, "status": r["status"],
                       "gap_id": r.get("gap_id"), "headline": head}
    ok = sum(1 for m in index.values() if m["status"] == "OK")
    doc = {"generated_at": now, "engine": "justhodl-gap-metrics",
           "elapsed_s": round(time.time() - t0, 1),
           "modules_ok": ok, "modules_total": len(MODULES),
           "modules": index,
           "method": "fleet-audit gap matrix (ops 2974) built; each "
                     "module independent, honest DEGRADED states, "
                     "zero LLM."}
    put("data/gap-metrics.json", doc)
    return {"statusCode": 200,
            "body": json.dumps({"ok": ok, "total": len(MODULES),
                                "elapsed_s": doc["elapsed_s"]})}
