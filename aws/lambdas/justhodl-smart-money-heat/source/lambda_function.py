"""justhodl-smart-money-heat - where smart money is crowded, where money is moving between cash, bonds and stocks,
and what it is buying, selling, accumulating, distributing and just starting to accumulate, drawn as heat maps.

Khalid, 2026-12-16: "From the etf holding desk i want the stock and etf concentration which are hold by most managers.
Include money market and bonds and crypto and commodities and metals. Inflows between money market, bonds and stocks
bcs that would tell us if they are risk on or risk off. Which new stocks and etfs is smart money buying which are they
selling. Which are they accumulating, which are they distributing. New stocks and etfs they just starting to accumuate.
All of the above should be in heatmaps for easy data processing"

Reads documents already in the system (no new provider except the Federal Reserve's Z.1 on FRED):
  - data/institutions.json, data/institutions/stocks.json, data/institutions/t/<T>.json: every 13F manager's holdings
    by quarter (share of managers holding a stock or fund, now, a quarter and a year back, since 2023);
  - data/smart-money-footprints/stocks.json, etfs.json, assets.json: the smart money score per stock and fund
    (tape, 13F, insiders, N-PORT funds, 13D/G, creations and redemptions, short interest) and per market (CFTC
    positioning, fund flows, tape, 13F, exchange flows for crypto);
  - data/etf-holdings/stocks.json: how many ETFs hold each stock and what active funds did;
  - data/ici-flows.json (ICI weekly fund flows, money fund assets), data/sec-money-funds.json (SEC N-MFP monthly
    money fund assets since 2010);
  - FRED (Federal Reserve Z.1 financial accounts): money market fund assets and flows, mutual fund and ETF net buying
    of stocks and of bonds, quarterly since 1995, so the flow history reaches back to 1996 with a year-over-year view.

Writes data/smart-money-heat.json (every heat map ready to draw), data/smart-money-heat/history.json (yearly and
quarterly flows since 1996, money fund assets by month, ICI weeks and this engine's daily bucket flows) and its own
state (data/smart-money-heat/_state.json). Starts nothing and asks no paid provider.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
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

import smh_build as B

ENGINE = "justhodl-smart-money-heat"
VERSION = "1.0.1"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/smart-money-heat.json"
HISTORY = "data/smart-money-heat/history.json"
STATE = "data/smart-money-heat/_state.json"
CROWD_N = 150
YOY_FETCH = 160            # stocks and funds whose holder history is read for the year-over-year view
HISTORY_GRID = 40          # stocks and funds drawn quarter by quarter
FRED_START = "1994-01-01"
Z1 = {   # name -> FRED series (Federal Reserve Z.1 financial accounts, $ millions)
    "mmf_level": "MMMFFAQ027S",
    "mmf_flow": "MMMFTAQ027S",                      # total financial assets, transactions (seasonally adjusted annual rate)
    "mf_stocks_flow": "BOGZ1FA653064100Q",
    "mf_stocks_level": "BOGZ1FL653064100Q",
    "mf_bonds_flow": "BOGZ1FA654022005Q",
    "mf_bonds_level": ("BOGZ1LM654022005Q", "BOGZ1FL654022005Q"),   # market value level; first that answers
    "etf_stocks_flow": "BOGZ1FA563064100Q",
    "etf_stocks_level": "BOGZ1FL563064100Q",
    "etf_bonds_flow": "BOGZ1FA564022005Q",
    "etf_bonds_level": ("BOGZ1LM564022005Q", "BOGZ1FL564022005Q"),
}
WEEKLY = {"retail_mmf": "WRMFNS"}     # H.6 weekly retail money funds ($ billions); the institutional series stopped in 2021

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=40))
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


def put_json(key, doc, cache="max-age=600"):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def table(doc):
    cols = (doc or {}).get("columns") or []
    return [dict(zip(cols, r)) for r in (doc or {}).get("rows") or []]


def _http(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-smart-money-heat/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def fred(sid, key, log):
    """(date, value) pairs, oldest first. The FRED API with the shared key, then the keyless graph file."""
    if key:
        for i in range(3):
            try:
                d = json.loads(_http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": FRED_START})))
                pts = []
                for o in d.get("observations", []):
                    try:
                        pts.append((o["date"], float(o["value"])))
                    except (TypeError, ValueError):
                        pass
                return pts
            except urllib.error.HTTPError as e:
                if e.code == 400:
                    break
                time.sleep(2 * (i + 1))
            except Exception:  # noqa: BLE001
                time.sleep(2 * (i + 1))
    try:
        raw = _http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, FRED_START), timeout=60)
        rows = list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))
        pts = []
        for r in rows[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception as e:  # noqa: BLE001
        log("[fred] %s: %s" % (sid, str(e)[:80]))
        return []


def fred_key():
    try:
        from managed_secret import managed_secret
        return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    except Exception:  # noqa: BLE001
        return ""


def leaders():
    """Leaders' order (justhodl-leaders) and the S&P 500 members (the lines of SPY's own holdings file)."""
    so = get_json("data/stock-order.json", {}) or {}
    rank = {t: i for i, t in enumerate(so.get("leaders") or [])}
    spy = table((get_json("data/etf-holdings/f/SPY.json", {}) or {}).get("holdings"))
    sp = {r.get("ticker") for r in spy if r.get("ticker") and r.get("what_the_line_is") == "US stocks"}
    return rank, sp


def holders_by_quarter(tickers, log):
    """ticker -> {quarter: holders} from each security's 13F page (read in parallel)."""
    def one(t):
        d = get_json("data/institutions/t/%s.json" % t) or {}
        return t, {q[0]: q[1] for q in d.get("quarters") or [] if len(q) > 1}
    with ThreadPoolExecutor(32) as ex:
        out = dict(ex.map(one, tickers))
    log("[13f] holder history for %d of %d" % (sum(1 for v in out.values() if v), len(tickers)))
    return out


def grid_rows(items, hist, filers, quarters):
    """Quarter-by-quarter share of managers holding each of the most held securities."""
    out = []
    for it in items[:HISTORY_GRID]:
        h = hist.get(it["t"]) or {}
        out.append({"t": it["t"], "n": it.get("n"),
                    "pct": [B.pct_holding(h.get(q), filers.get(q)) if h.get(q) is not None else None for q in quarters]})
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    logs = []

    def log(msg):
        print(msg)
        logs.append(msg)

    state = get_json(STATE, {}) or {}
    history = get_json(HISTORY, {}) or {}
    rank, sp = leaders()

    # ---- inputs already in the system
    inst = get_json("data/institutions.json", {}) or {}
    istocks = table(get_json("data/institutions/stocks.json", {}))
    fp_st_doc = get_json("data/smart-money-footprints/stocks.json", {}) or {}
    fp_st = table(fp_st_doc)
    fp_etf = table(get_json("data/smart-money-footprints/etfs.json", {}))
    assets = get_json("data/smart-money-footprints/assets.json", {}) or {}
    eh = table(get_json("data/etf-holdings/stocks.json", {}))
    ici = get_json("data/ici-flows.json", {}) or {}
    nmfp = get_json("data/sec-money-funds.json", {}) or {}
    log("[inputs] 13F rows %d, footprint stocks %d, funds %d, markets %d, ETF-held stocks %d" % (
        len(istocks), len(fp_st), len(fp_etf), len(assets.get("markets") or []), len(eh)))
    by_inst = {r["t"]: r for r in istocks}
    day = (fp_st_doc.get("as_of") or now_iso())[:10]

    # ---- 1. crowding: the share of 13F managers holding each stock and fund
    quarters = [q["period"] for q in inst.get("quarters") or []]
    filers = {q["period"]: q.get("filers") for q in inst.get("quarters") or []}
    period, prior = inst.get("period"), inst.get("prior")
    ago = B.year_back(quarters, period)
    top_st = sorted([r for r in istocks if not r.get("etf")], key=lambda r: -(r.get("h") or 0))[:YOY_FETCH]
    top_etf = sorted([r for r in istocks if r.get("etf")], key=lambda r: -(r.get("h") or 0))[:YOY_FETCH]
    qhist = holders_by_quarter([r["t"] for r in top_st + top_etf], log)
    year_h = {t: v.get(ago) for t, v in qhist.items() if ago and v.get(ago) is not None}
    crowd_st = B.crowding(istocks, filers.get(period), filers.get(prior), filers.get(ago), year_h, False, CROWD_N)
    crowd_etf = B.crowding(istocks, filers.get(period), filers.get(prior), filers.get(ago), year_h, True, CROWD_N)
    fp_by = {r["t"]: r for r in fp_etf}
    for c in crowd_etf:
        f = fp_by.get(c["t"]) or {}
        b = B.bucket(f.get("cls"), f.get("cat"), f.get("focus"), f.get("n") or c.get("n"), c["t"], f.get("lev"), f.get("bear"))
        c["group"], c["bucket"] = (b or ("Other", "Other"))
    for c in crowd_st:
        c["sp"] = c["t"] in sp
        c["lead"] = rank.get(c["t"])
    shown_q = [q for q in quarters if q >= "2023-01-01"]
    crowd_grid = {"quarters": shown_q,
                  "stocks": grid_rows(crowd_st, qhist, filers, shown_q),
                  "etfs": grid_rows(crowd_etf, qhist, filers, shown_q)}

    # stocks held by the most ETFs, coloured by what funds did since their last file
    etf_owned = []
    for r in sorted(eh, key=lambda r: -(r.get("funds") or 0))[:CROWD_N]:
        val = r.get("val") or 0
        etf_owned.append({"t": r["t"], "n": r.get("n"), "sec": r.get("sec"), "funds": r.get("funds"), "val": val,
                          "out": r.get("out"), "net": r.get("net"), "net_pct": round(100.0 * (r.get("net") or 0) / val, 3) if val else None,
                          "a_funds": r.get("a_funds"), "a_net": r.get("a_net"), "sp": r["t"] in sp})

    # ---- 2. money moving between cash, bonds, stocks, crypto, metals and commodities
    buckets = B.flows_by_bucket(fp_etf)
    groups = B.groups_from(buckets)
    tilts = state.get("risk_tilts") or {}
    past = {w: [v for d, v in sorted(rows) if d != day] for w, rows in tilts.items()}
    risk = B.risk_read(groups, past)
    for r in risk:
        if r.get("tilt") is not None:
            rows = [x for x in tilts.get(r["w"], []) if x[0] != day] + [[day, r["tilt"]]]
            tilts[r["w"]] = sorted(rows)[-400:]
    markets = []
    for m in assets.get("markets") or []:
        markets.append({"id": m.get("id"), "name": m.get("name"), "cls": m.get("cls"), "score": m.get("score"),
                        "verdict": m.get("verdict"),
                        "legs": {k: (v or {}).get("s") for k, v in (m.get("legs") or {}).items()},
                        "why": {k: (v or {}).get("why") for k, v in (m.get("legs") or {}).items()}})
    cls_order = ["stocks", "bonds", "currencies", "crypto", "metals", "energy", "commodities", "farm", "volatility", "real_estate"]
    markets.sort(key=lambda m: (cls_order.index(m["cls"]) if m["cls"] in cls_order else 99,
                                0 if m["id"] in ("sp500", "spx", "es") or (m["name"] or "").startswith("S&P 500") else 1))

    # ICI weekly, kept by this engine week after week (ICI's own document keeps five)
    weeks = history.get("ici_weeks") or []
    mmf = ici.get("mmf") or {}
    lt = ((ici.get("long_term") or {}).get("classes")) or {}
    if mmf.get("date"):
        wk = {"d": mmf["date"], "mmf_b": mmf.get("total_b"), "mmf_retail_b": mmf.get("retail_b"),
              "mmf_inst_b": mmf.get("inst_b"), "mmf_wow_b": mmf.get("wow_b")}
        for k, v in lt.items():
            if v.get("date") and v.get("latest_w_m") is not None:
                wk["%s_flow_b" % k] = round(v["latest_w_m"] / 1000.0, 2)
                wk["%s_d" % k] = v["date"]
        weeks = [w for w in weeks if w.get("d") != wk["d"]] + [wk]
        weeks = sorted(weeks, key=lambda w: w["d"])[-520:]
    for h in mmf.get("history") or []:                                  # backfill money fund assets ICI still shows
        if h.get("date") and not any(w["d"] == h["date"] for w in weeks):
            weeks.append({"d": h["date"], "mmf_b": h.get("value")})
    weeks.sort(key=lambda w: w["d"])

    # SEC N-MFP monthly money fund assets since 2010
    mmf_months = B.monthly_changes(nmfp.get("history"))

    # Fed Z.1 flows by year since 1996 (quarterly, $ millions, annual rates for flows)
    key = fred_key()
    z1, missing = {}, []
    for name, sids in list(Z1.items()) + list(WEEKLY.items()):
        sids = sids if isinstance(sids, tuple) else (sids,)
        for sid in sids:
            pts = fred(sid, key, log)
            time.sleep(0.4)
            if pts:
                z1[name] = pts
                break
        else:
            missing.append(sids[0])
    log("[fred] %d of %d series answered%s" % (len(z1), len(Z1) + len(WEEKLY), (", missing " + ", ".join(missing)) if missing else ""))
    years = B.z1_years(z1)
    qtrs = B.z1_quarters(z1)
    h6 = {k: [[d, v] for d, v in z1.get(k) or [] if d >= "2005-01-01"] for k in WEEKLY if z1.get(k)}

    # daily bucket flows, kept by this engine day after day
    daily = history.get("daily_buckets") or []
    daily = [d for d in daily if d.get("d") != day] + [{"d": day, "b": {r["bucket"]: [r["p5"], r["p20"], r["w5"]] for r in buckets}}]
    daily = sorted(daily, key=lambda d: d["d"])[-400:]

    # ---- 3. boards: buying, selling, accumulating, distributing, just starting
    sc_hist = state.get("scores") or {}
    st_boards = B.stock_boards(fp_st, by_inst, sc_hist, sp=sp)
    et_boards = B.etf_boards(fp_etf, by_inst)
    sc_hist = B.keep_history(sc_hist, day, {r["t"]: r.get("score") for r in fp_st if r.get("score") is not None}, days=60)
    for k, rows in st_boards.items():
        for it in rows:
            it["sp"] = it["t"] in sp
            it["lead"] = rank.get(it["t"])
    active_new = (get_json("data/etf-holdings.json", {}) or {})
    new_by_funds = table({"columns": active_new.get("active_new_columns"), "rows": active_new.get("active_new")})[:60]

    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now_iso(), "as_of": day,
        "period_13f": period, "prior_13f": prior, "year_ago_13f": ago, "filers": filers.get(period),
        "cot_date": assets.get("cot_date"), "ici_date": mmf.get("date"), "nmfp_month": nmfp.get("month"),
        "risk": risk, "groups": groups, "buckets": buckets, "markets": markets,
        "leg_labels": assets.get("leg_labels") or {},
        "crowd": {"stocks": crowd_st, "etfs": crowd_etf, "etf_owned": etf_owned, "grid": crowd_grid},
        "boards": {"stocks": st_boards, "etfs": et_boards, "new_by_active_funds": new_by_funds},
        "flows_years": years, "flows_quarters": qtrs,
        "mmf": {"weekly": weeks[-26:], "monthly": mmf_months[-24:]},
        "sources": [
            "13F filings of %s managers (SEC), quarter ending %s, against %s and a year back (%s)" % (
                filers.get(period), period, prior, ago),
            "JustHodl smart money footprints (tape, 13F, insiders, N-PORT funds, 13D/G, creations and redemptions, "
            "short interest, CFTC positioning)",
            "ETF holdings files of %d funds" % len({r.get("t") for r in eh}) if eh else "ETF holdings files",
            "ICI weekly fund flows and money fund assets (week of %s)" % mmf.get("date"),
            "SEC N-MFP money fund filings (month %s)" % nmfp.get("month"),
            "Federal Reserve Z.1 financial accounts through FRED (money market funds, mutual funds and ETFs), since 1996"],
        "missing": missing,
        "notes": [
            "Crowding is the share of all 13F managers that hold a security, so quarters with more filers compare fairly.",
            "Fund flows count creations and redemptions; leveraged and inverse funds are left out of the flow buckets.",
            "Risk on / risk off: of every 100 dollars moving into or out of stock, bond and money market funds, how many "
            "went to stocks, against what their size alone would give, read against its own recent normal because "
            "bond and T-bill funds have been growing faster than stock funds for years.",
            "Accumulating and distributing need the buying or selling to have lasted: the score stayed on that side and "
            "13F managers moved the same way over the quarter (stocks), or money kept moving the same way over a week, "
            "a month and three months (funds).",
            "Z.1 flows are seasonally adjusted annual rates, so a year is the average of its quarters."],
        "run_seconds": None,
    }
    hist_doc = {"engine": ENGINE, "generated_at": now_iso(), "flows_years": years, "flows_quarters": B.z1_quarters(z1, n=200),
                "mmf_months": mmf_months, "ici_weeks": weeks, "h6_weekly": h6, "daily_buckets": daily}
    doc["run_seconds"] = round(time.time() - t0, 1)
    dry = bool((event or {}).get("dry_run"))
    if not dry:
        put_json(HISTORY, hist_doc, cache="max-age=3600")
        put_json(STATE, {"scores": sc_hist, "risk_tilts": tilts, "updated": now_iso()}, cache="no-store")
        size = put_json(DOCUMENT, doc)
        log("[write] %s %d bytes" % (DOCUMENT, size))
    return {"ok": True, "version": VERSION, "seconds": doc["run_seconds"], "buckets": len(buckets),
            "crowd_stocks": len(crowd_st), "crowd_etfs": len(crowd_etf), "years": [r["cls"] for r in years],
            "missing": missing, "risk": [(r["w"], r["score"], r["verdict"]) for r in risk],
            "boards": {k: {b: len(v) for b, v in d.items()} for k, d in (("stocks", st_boards), ("etfs", et_boards))},
            "log": logs[-12:]}
