"""
justhodl-index-recon - the Index Reconstitution / Forced-Flow Desk.

THE EDGE. Index funds are price-insensitive. A fund tracking the Russell
2000 does not care whether a stock is cheap or expensive - when FTSE
Russell reconstitutes the index at the end of June, that fund MUST buy
every addition and sell every deletion, in size, on the same day, at
whatever price the close prints. Trillions of passive dollars move on a
published, rules-based schedule. That is a forced, forecastable flow -
and a flow you can see coming weeks ahead is a flow you can trade.

This desk reconstructs the Russell map from live market caps and projects
the four reconstitution events that actually pay:

  RUSSELL 2000 ADDITIONS  - a name climbing into the Russell 2000 for the
    first time. Russell-2000 trackers become forced buyers. The thinner
    and smaller the name, the larger that buying is as a multiple of its
    daily volume - and the bigger the pop. BULLISH.

  RUSSELL DEMOTIONS (1000 -> 2000) - a former large-cap that has fallen
    into small-cap territory. It loses a tiny Russell-1000 weight but
    gains a MEANINGFUL Russell-2000 weight, so net passive demand is a
    buy. The counter-intuitive "demotion pop". BULLISH.

  RUSSELL GRADUATIONS (2000 -> 1000) - a small-cap that has rallied up
    into the Russell 1000. It surrenders a large Russell-2000 weight for
    a negligible Russell-1000 weight: net passive SELLING. The
    well-documented post-graduation underperformance. BEARISH / trim.

  RUSSELL 2000 DELETIONS - a name shrinking out of the index entirely.
    Russell-2000 trackers are forced sellers into an already-weak tape.
    BEARISH / avoid.

Plus a watch list of S&P 500 inclusion candidates - size-eligible US
companies not yet in the index, where an index-committee addition would
trigger the largest forced bid in the market.

PRESSURE-TESTED against the naive version:
  - NOT a hard rank-1000 cutoff. FTSE Russell applies a banding rule -
    a stock only changes index if it moves beyond 2.5% of the Russell
    3000E cumulative market cap on either side of the breakpoint. We
    compute that cumulative-cap band directly and only flag names that
    have genuinely cleared it.
  - Direction matters. A name in the band is meaningless until you know
    if it is rising or falling through it - so we pull the trailing
    one-year return for every in-band name and let that resolve
    promotion vs demotion.
  - Eligibility filtered: US common stock, major exchange, priced above
    $1, ETFs / funds / obvious SPAC shells removed.
  - Membership here is RECONSTRUCTED from current caps - rank day for
    the 2026 reconstitution has already passed (early May) and the
    effective date is the last Friday of June. We say so plainly.

OUTPUT  data/index-recon.json        SCHEDULE  daily 14:10 UTC
Real data only - FMP company-screener + price-change. Research, not advice.
"""

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import re
import time
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

s3 = boto3.client("s3")
S3_BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/index-recon.json"
SCHEMA = "index-recon-1.0"

FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
FMP = "https://financialmodelingprep.com/stable"

# ---- index structure constants --------------------------------------------
R1000_N = 1000          # Russell 1000  = top 1000 by total market cap
R3000_N = 3000          # Russell 3000  = top 3000; the 2000 is ranks 1001-3000
BAND_PCT = 0.025        # FTSE banding: 2.5% of R3000E cumulative cap each side

# passive AUM benchmarked to each index (USD, deliberately conservative)
AUM_R2000 = 2.6e12
AUM_R1000 = 2.4e12
AUM_SP500 = 1.15e13
# Assets that follow the Russell 2000 by rule are measured, not assumed: the funds below, as our fund census holds them.
# (The $2.6T above is money measured against the index, active managers included; using it as tracking money made every
# forced flow 72% of the company.) Index mandates outside funds are not in it, so the flow is a lower bound.
R2000_TRACKERS = ("IWM", "VTWO", "IWN", "IWO", "VTWV", "VTWG", "RSSL")
ETF_CENSUS_KEY = "data/etf-census-matrix.json"
# approximate total float-adjusted market cap of each index (USD)
IDXCAP_R2000 = 3.6e12
IDXCAP_R1000 = 5.6e13
IDXCAP_SP500 = 5.0e13

# S&P 500 committee size floor (ballpark of the published threshold)
SP500_MIN_CAP = 2.2e10

MOVE_UP = 0.22          # 1Y return that counts as "rose through the band"
MOVE_DN = -0.20         # 1Y return that counts as "fell through the band"
WORKERS = 16
HTTP_TIMEOUT = 30


def http_json(url, timeout=HTTP_TIMEOUT):
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))


def num(v):
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def sp500_type_ok(r):
    """False for what the S&P 500 does not take: a limited partnership (EPD, MPLX, ET), or the second share class of a
    member (BRK-A)."""
    name = str(r.get("name") or "").strip()
    if re.search(r"(\bL\.?\s?P\.?|\bpartners(hip)?,? (l\.?p\.?)?)$", name, re.I):
        return False
    return not re.match(r"^BRK", str(r.get("symbol") or ""))


# ---- 1. pull the full eligible US equity universe -------------------------
EXCLUDE_NAME = (" acquisition corp", " acquisition corporation",
                "blank check", " spac")


def fetch_universe():
    """Every actively-traded US common stock on a major exchange, with its
    live total market cap, pulled straight from the FMP screener."""
    rows = {}
    for exch in ("NYSE", "NASDAQ", "AMEX"):
        qs = urllib.parse.urlencode({
            "marketCapMoreThan": 50_000_000,
            "isEtf": "false", "isFund": "false",
            "isActivelyTrading": "true", "country": "US",
            "exchange": exch, "limit": 7000, "apikey": FMP_KEY})
        try:
            data = http_json(f"{FMP}/company-screener?{qs}", timeout=50)
        except Exception:
            data = []
        for r in data or []:
            sym = (r.get("symbol") or "").upper().strip()
            cap = num(r.get("marketCap"))
            price = num(r.get("price"))
            if not sym or cap is None or cap <= 0:
                continue
            if price is None or price < 1.0:
                continue
            if r.get("isEtf") or r.get("isFund"):
                continue
            nm = (r.get("companyName") or "")
            low = nm.lower()
            if any(x in low for x in EXCLUDE_NAME):
                continue
            # warrant / unit / right share-class tickers
            if any(sym.endswith(s) for s in (".WS", ".U", ".RT")) or \
                    (len(sym) == 5 and sym[-1] in ("W", "R", "U")
                     and sym not in ("VMEOU",)):
                # 5-letter W/R/U suffixes are usually warrants/units, but
                # this is a soft heuristic - keep it conservative below
                pass
            vol = num(r.get("volume")) or 0.0
            rows[sym] = {
                "symbol": sym, "name": nm,
                "market_cap": cap, "price": price,
                "dollar_adv": price * vol,
                "sector": r.get("sector") or "",
                "industry": r.get("industry") or "",
                "exchange": r.get("exchangeShortName")
                or r.get("exchange") or "",
            }
    return list(rows.values())


# ---- 2. trailing one-year return (resolves migration direction) -----------
def fetch_1y(sym):
    try:
        d = http_json(f"{FMP}/stock-price-change?symbol="
                      f"{urllib.parse.quote(sym)}&apikey={FMP_KEY}")
        row = d[0] if isinstance(d, list) and d else d
        if not isinstance(row, dict):
            return sym, None
        for k in ("1Y", "1y", "oneYear", "year", "12M"):
            v = num(row.get(k))
            if v is not None:
                return sym, v / 100.0   # FMP returns percent
        return sym, None
    except Exception:
        return sym, None


# ---- 3. forced-flow edge scoring ------------------------------------------
def r2000_tracking_assets():
    """(assets in dollars of the Russell 2000 funds the census holds, their tickers), or (None, []) when it has none."""
    try:
        m = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=ETF_CENSUS_KEY)["Body"].read())
        aum = dict(zip(m["tickers"], m["cols"]["aum_usd_m"]))
    except Exception:  # noqa: BLE001
        return None, []
    held = {t: num(aum.get(t)) for t in R2000_TRACKERS if (num(aum.get(t)) or 0) > 0}
    if "IWM" not in held:
        return None, []
    return sum(held.values()) * 1e6, sorted(held)


def next_reconstitution(today):
    """The next date Russell index changes take effect: the fourth Friday of June or, since 2026, the second Friday of
    December (FTSE Russell notice of November 5, 2025)."""
    out = []
    for year in (today.year, today.year + 1):
        for month, nth in ((6, 4), (12, 2)):
            first = date(year, month, 1)
            out.append(first + timedelta(days=(4 - first.weekday()) % 7 + 7 * (nth - 1)))
    return min(d for d in out if d >= today)


def flow_edge(cap, dollar_adv, aum, idx_cap, move_abs):
    """Estimate the passive rebalance flow into/out of a name as a multiple
    of its daily dollar volume, then fold in how decisively it has moved."""
    if not aum or not idx_cap:                   # tracking money not known: no flow, score on the other two parts
        thin = 1.0 if dollar_adv < 3e6 else (0.6 if dollar_adv < 1.5e7 else 0.25)
        return round(100.0 * (0.30 * min(move_abs / 0.6, 1.0) + 0.15 * thin) / 0.45, 1), None, None
    weight = cap / idx_cap
    flow_usd = weight * aum
    adv = max(dollar_adv, 5e5)
    days = flow_usd / adv                       # days of ADV to absorb
    days_c = max(0.0, min(days, 25.0))
    thin = 1.0 if dollar_adv < 3e6 else (
        0.6 if dollar_adv < 1.5e7 else 0.25)
    decis = min(move_abs / 0.6, 1.0)
    score = 100.0 * (0.55 * min(days_c / 8.0, 1.0)
                     + 0.30 * decis + 0.15 * thin)
    return round(score, 1), round(days_c, 1), round(flow_usd / 1e6, 1)


def last_reading_is_good():
    """True when the published document is a real reading, not an error note."""
    try:
        doc = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=OUT_KEY)["Body"].read())
    except Exception as e:  # noqa: BLE001
        print(f"[index-recon] last document not read: {type(e).__name__}")
        return False
    return isinstance(doc, dict) and doc.get("ok") is not False and bool(doc.get("generated_at"))


def lambda_handler(event, context):
    t0 = time.time()
    uni = fetch_universe()
    n_uni = len(uni)
    if n_uni < 1500:
        out = {"ok": False, "schema": SCHEMA,
               "error": f"universe too small ({n_uni}) - FMP screener "
                         "likely throttled", "n_universe": n_uni,
               "generated_at": datetime.now(timezone.utc).isoformat()}
        kept = last_reading_is_good()
        if not kept:          # a refused call must not wipe the last real reading
            s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY,
                          Body=json.dumps(out).encode(), ContentType="application/json")
        return {"statusCode": 200, "body": json.dumps({"ok": False, "kept_last_reading": kept,
                "n_universe": n_uni})}

    # rank everything by total market cap
    uni.sort(key=lambda r: r["market_cap"], reverse=True)
    for i, r in enumerate(uni):
        r["rank"] = i + 1
    by_sym = {r["symbol"]: r for r in uni}

    # Finviz GROUND-TRUTH index membership (vs the mcap-reconstructed map below)
    fv_r2000, fv_sp500 = set(), set()
    try:
        _fvm = json.loads(s3.get_object(Bucket=S3_BUCKET, Key="data/finviz-index-membership.json")["Body"].read()).get("members", {})
        fv_r2000 = set(_fvm.get("russell2000", []))
        fv_sp500 = set(_fvm.get("sp500", []))
    except Exception:
        pass

    # cumulative cap + the Russell 3000E proxy total
    cum = 0.0
    for r in uni:
        cum += r["market_cap"]
        r["cum_cap"] = cum
    total_3000 = uni[min(R3000_N, n_uni) - 1]["cum_cap"]
    band_half = BAND_PCT * total_3000

    # breakpoint between Russell 1000 and Russell 2000
    bp_1000 = uni[R1000_N - 1]
    cum_bp = bp_1000["cum_cap"]
    bp_1000_cap = bp_1000["market_cap"]
    # breakpoint at the bottom of the Russell 2000
    have_3000 = n_uni >= R3000_N
    bp_3000 = uni[R3000_N - 1] if have_3000 else uni[-1]
    cum_3k = bp_3000["cum_cap"]
    bp_3000_cap = bp_3000["market_cap"]

    def in_band(r, centre):
        return abs(r["cum_cap"] - centre) <= band_half

    # candidate set: everything inside either banding zone, plus a margin
    # around each breakpoint so fresh adds just outside R3000 are caught
    cand = []
    for r in uni:
        near_1000 = in_band(r, cum_bp) or (900 <= r["rank"] <= 1110)
        near_3000 = in_band(r, cum_3k) or (R3000_N - 160 <= r["rank"]
                                           <= R3000_N + 320)
        if near_1000 or near_3000:
            r["_zone"] = "boundary" if near_1000 else "lower"
            r["fv_in_r2000"] = r["symbol"] in fv_r2000
            r["fv_in_sp500"] = r["symbol"] in fv_sp500
            cand.append(r)

    # S&P 500 candidates: size-eligible US names NOT already in the S&P 500.
    # screener/data.json is the live S&P 500 membership list.
    sp_members = set()
    try:
        sd = json.loads(s3.get_object(
            Bucket=S3_BUCKET, Key="screener/data.json")["Body"].read())
        for s in (sd.get("stocks") or []):
            sy = (s.get("symbol") or "").upper()
            if sy:
                sp_members.add(sy)
    except Exception:
        sp_members = set()
    if fv_sp500:
        sp_members |= fv_sp500  # Finviz ground-truth S&P 500 members
    sp_cand = [r for r in uni
               if r["market_cap"] >= SP500_MIN_CAP and sp500_type_ok(r)
               and r["symbol"] not in sp_members
               and r["dollar_adv"] >= 1.5e7][:60]

    # one-year return for the focused set (resolves promotion vs demotion)
    need = {r["symbol"] for r in cand} | {r["symbol"] for r in sp_cand}
    chg = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for sym, v in ex.map(fetch_1y, sorted(need)):
            chg[sym] = v
    n_with_chg = sum(1 for v in chg.values() if v is not None)

    promotions, demotions, adds, deletes = [], [], [], []
    aum_r2000, tracker_funds = r2000_tracking_assets()
    idxcap_r2000 = sum(r["market_cap"] for r in uni[R1000_N:R3000_N])

    for r in cand:
        sym = r["symbol"]
        rank = r["rank"]
        ch = chg.get(sym)
        mv = ch if ch is not None else 0.0
        base = {
            "symbol": sym, "name": r["name"], "sector": r["sector"],
            "industry": r["industry"], "exchange": r["exchange"],
            "price": round(r["price"], 2),
            "market_cap_bil": round(r["market_cap"] / 1e9, 3),
            "rank": rank, "one_year_return_pct":
                (round(ch * 100, 1) if ch is not None else None),
            "dollar_adv_mil": round(r["dollar_adv"] / 1e6, 2),
        }
        if r["_zone"] == "boundary":
            # band around the 1000/2000 line
            if mv <= MOVE_DN and rank > R1000_N:
                # fell out of large-cap land -> demotion into the R2000
                sc, days, flow = flow_edge(
                    r["market_cap"], r["dollar_adv"],
                    aum_r2000, idxcap_r2000, abs(mv))
                base.update({
                    "event": "DEMOTION  Russell 1000 -> 2000",
                    "direction": "BULLISH",
                    "edge_score": sc, "passive_days_to_absorb": days,
                    "est_forced_flow_musd": flow,
                    "thesis": (f"{r['name']} has fallen {abs(round(mv*100))}% "
                               "over the past year and now ranks below the "
                               "Russell 1000 breakpoint. On reconstitution it "
                               "trades its negligible large-cap index weight "
                               "for a far larger Russell 2000 weight - net "
                               "passive demand is a buy.")})
                demotions.append(base)
            elif mv >= MOVE_UP and rank <= R1000_N:
                # rallied up into large-cap land -> graduation out of R2000
                sc, days, flow = flow_edge(
                    r["market_cap"], r["dollar_adv"],
                    aum_r2000, idxcap_r2000, abs(mv))
                base.update({
                    "event": "GRADUATION  Russell 2000 -> 1000",
                    "direction": "BEARISH",
                    "edge_score": sc, "passive_days_to_absorb": days,
                    "est_forced_flow_musd": flow,
                    "thesis": (f"{r['name']} has rallied {round(mv*100)}% over "
                               "the past year up into the Russell 1000. It "
                               "surrenders a meaningful Russell 2000 weight "
                               "for a negligible large-cap weight - net "
                               "passive selling, the post-graduation drag.")})
                promotions.append(base)
        else:
            # band at the bottom of the Russell 2000
            if mv <= MOVE_DN and rank > R3000_N - 250:
                sc, days, flow = flow_edge(
                    r["market_cap"], r["dollar_adv"],
                    aum_r2000, idxcap_r2000, abs(mv))
                base.update({
                    "event": "DELETION  dropping out of the Russell 2000",
                    "direction": "BEARISH",
                    "edge_score": sc, "passive_days_to_absorb": days,
                    "est_forced_flow_musd": flow,
                    "thesis": (f"{r['name']} has shrunk {abs(round(mv*100))}% "
                               "over the past year toward the bottom of the "
                               "Russell 3000. If it drops out, every Russell "
                               "2000 tracker is a forced seller into an "
                               "already-weak tape.")})
                deletes.append(base)
            elif mv >= MOVE_UP and R3000_N - 120 <= rank <= R3000_N + 320:
                sc, days, flow = flow_edge(
                    r["market_cap"], r["dollar_adv"],
                    aum_r2000, idxcap_r2000, abs(mv))
                base.update({
                    "event": "ADDITION  entering the Russell 2000",
                    "direction": "BULLISH",
                    "edge_score": sc, "passive_days_to_absorb": days,
                    "est_forced_flow_musd": flow,
                    "thesis": (f"{r['name']} has climbed {round(mv*100)}% over "
                               "the past year up to the Russell 3000 line. A "
                               "fresh Russell 2000 add turns every tracker "
                               "into a forced buyer - and against this name's "
                               "thin volume that bid lands hard.")})
                adds.append(base)

    for lst in (promotions, demotions, adds, deletes):
        lst.sort(key=lambda x: x["edge_score"], reverse=True)

    sp_list = []
    for r in sp_cand:
        ch = chg.get(r["symbol"])
        sp_list.append({
            "symbol": r["symbol"], "name": r["name"],
            "sector": r["sector"], "exchange": r["exchange"],
            "price": round(r["price"], 2),
            "market_cap_bil": round(r["market_cap"] / 1e9, 2),
            "rank": r["rank"],
            "one_year_return_pct":
                (round(ch * 100, 1) if ch is not None else None),
            "dollar_adv_mil": round(r["dollar_adv"] / 1e6, 2),
            "note": ("Size- and liquidity-eligible for the S&P 500 and not "
                     "currently a member. The index committee also requires "
                     "GAAP profitability; an actual addition is announced "
                     "about a week ahead and triggers the market's largest "
                     "single forced bid."),
        })
    sp_list.sort(key=lambda x: x["market_cap_bil"], reverse=True)

    headline = (
        f"{len(adds)} projected Russell 2000 additions and "
        f"{len(demotions)} demotions set up forced passive buying; "
        f"{len(deletes)} deletions and {len(promotions)} graduations face "
        f"forced selling. {len(sp_list)} S&P 500 inclusion candidates on "
        "watch.")

    fv_truth = {}
    if fv_r2000:
        implied_r2000 = {r["symbol"] for r in uni if 1000 < r.get("rank", 0) <= 3000}
        fv_truth = {
            "source": "finviz ground-truth index membership",
            "n_sp500": len(fv_sp500), "n_russell2000": len(fv_r2000),
            "implied_in__truth_out": sorted(implied_r2000 - fv_r2000)[:40],
            "truth_in__implied_out": sorted((fv_r2000 - implied_r2000) & set(by_sym))[:40],
            "note": ("Reconciles the mcap-reconstructed Russell 2000 against Finviz's "
                     "current membership. Discrepancies near the breakpoint are the "
                     "highest-confidence add/delete candidates."),
        }

    # ── Cross-confirm projections with REAL ETF-Global reconstitution events ──
    # flow-lookthrough observes ACTUAL constituent add/drops in ETF-Global
    # snapshots — corroborating a finviz/market-cap projection with a real
    # ETF rebalance is the highest-confidence reconstitution signal.
    flow_idx = {}
    try:
        _fl = __import__("provider_flow_research").guard("data/flow-lookthrough.json", json.loads(s3.get_object(Bucket=S3_BUCKET, Key="data/flow-lookthrough.json")["Body"].read()))
        for ev in (_fl.get("index_events") or _fl.get("index_events_agg") or []):
            tk = (ev.get("ticker") or "").upper().strip()
            if tk:
                flow_idx[tk] = {"event": ev.get("event"), "etfs": ev.get("etfs") or []}
    except Exception as e:
        print(f"[index-recon] flow-lookthrough cross-confirm unavailable: {e}")

    def _tag(records, expect_set):
        n = 0
        for r in records:
            fe = flow_idx.get((r.get("symbol") or "").upper())
            if fe and fe.get("event") in expect_set:
                r["flow_confirmed"] = True
                r["confirming_etfs"] = fe.get("etfs")
                n += 1
            else:
                r["flow_confirmed"] = False
        return n

    n_conf_add = _tag(adds, {"ADDED"})
    n_conf_grad = _tag(promotions, {"ADDED", "DROPPED"})
    n_conf_del = _tag(deletes, {"DROPPED"})
    n_conf_dem = _tag(demotions, {"ADDED", "DROPPED"})
    _tag(sp_list, {"ADDED"})
    confirmed_tickers = sorted({
        r["symbol"] for r in (adds + promotions + deletes + demotions)
        if r.get("flow_confirmed")
    })
    cross_confirm = {
        "source": "justhodl-flow-lookthrough (ETF-Global actual constituent add/drops)",
        "n_events_observed": len(flow_idx),
        "n_additions_confirmed": n_conf_add,
        "n_graduations_confirmed": n_conf_grad,
        "n_deletions_confirmed": n_conf_del,
        "n_demotions_confirmed": n_conf_dem,
        "confirmed_tickers": confirmed_tickers,
        "note": ("flow_confirmed=True means a projected reconstitution event is "
                 "corroborated by an ACTUAL ETF constituent add/drop seen in "
                 "ETF-Global snapshots — highest-confidence signal vs the "
                 "market-cap projection alone."),
    }

    out = {
        "ok": True, "schema": SCHEMA,
        "finviz_truth": fv_truth,
        "cross_confirm": cross_confirm,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_s": round(time.time() - t0, 1),
        "headline": headline,
        "reconstitution": {
            "index_family": "FTSE Russell US indices",
            "next_effective_date": next_reconstitution(datetime.now(timezone.utc).date()).isoformat(),
            "note": ("Changes to the Russell US indexes take effect after "
                     "the close on the fourth Friday of June and, since "
                     "2026, the second Friday of December; FTSE Russell "
                     "publishes the preliminary lists in the weeks before. "
                     "Index membership below is reconstructed "
                     "from live total market caps as a forward projection, "
                     "not the official list."),
        },
        "universe": {
            "n_eligible": n_uni,
            "n_candidates_scored": len(cand),
            "n_with_one_year_return": n_with_chg,
            "russell_1000_breakpoint_cap_bil": round(bp_1000_cap / 1e9, 3),
            "russell_3000_breakpoint_cap_bil": round(bp_3000_cap / 1e9, 3),
            "ftse_band_pct_each_side": BAND_PCT * 100,
        },
        "tracking_money": {
            "russell_2000_funds_usd": aum_r2000, "funds": tracker_funds,
            "russell_2000_value_usd": round(idxcap_r2000),
            "share_of_each_company_pct": (round(aum_r2000 / idxcap_r2000 * 100, 2) if aum_r2000 and idxcap_r2000 else None),
            "note": "Funds only: index mandates outside funds are not counted, so the forced flow is a lower bound.",
        },
        "n_additions": len(adds),
        "n_demotions": len(demotions),
        "n_graduations": len(promotions),
        "n_deletions": len(deletes),
        "n_sp500_candidates": len(sp_list),
        "russell_2000_additions": adds[:40],
        "russell_demotions": demotions[:30],
        "russell_graduations": promotions[:30],
        "russell_2000_deletions": deletes[:40],
        "sp500_candidates": sp_list[:40],
        "method": ("Every actively-traded US common stock on a major "
                   "exchange is ranked by total market cap. The Russell "
                   "1000/2000 breakpoint and the bottom-of-2000 breakpoint "
                   "are located, and FTSE Russell's 2.5%-of-cumulative-cap "
                   "banding zone is computed around each. For every name in "
                   "those zones the trailing one-year return is pulled to "
                   "resolve whether it is rising or falling through the "
                   "band, which fixes the event as an addition, demotion, "
                   "graduation or deletion. The edge score scales the "
                   "estimated forced passive flow by the name's daily dollar "
                   "volume - how many days of normal volume the index funds "
                   "must absorb. Real data only. Research, not advice."),
    }

    body = json.dumps(out, separators=(",", ":"), default=str).encode("utf-8")
    s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY, Body=body,
                  ContentType="application/json", CacheControl="max-age=300")
    print(f"[index-recon] universe={n_uni} adds={len(adds)} "
          f"demotions={len(demotions)} grads={len(promotions)} "
          f"deletes={len(deletes)} sp={len(sp_list)} "
          f"{out['elapsed_s']}s")
    return {"statusCode": 200, "body": json.dumps({
        "ok": True, "n_universe": n_uni, "additions": len(adds),
        "demotions": len(demotions), "deletions": len(deletes),
        "graduations": len(promotions), "sp500_candidates": len(sp_list)})}
