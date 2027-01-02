"""
Options expiry calendar: where today stands against the monthly expiry, what options pull the price toward, and what followed.

1.3 (2026-12-24): one calendar with the rest of the system (aws/shared/flow_calendar). The trade texts that used to stand here
(iron condors into the expiry, calls after it) are gone: 30 years of expiries, tested by justhodl-flow-dates on two separate
stretches, show weeks around an expiry that look like any other. A lean appears only when that record holds. The strike
with the least option value at expiry and the dealers' position come from the volatility engine's chains
(data/dealer-gamma.json); the older chain feed ended in 2026.

STATES: PRE_OPEX (T-5 to T-2), OPEX_WEEK (T-1), OPEX_DAY, POST_OPEX (T+1 to T+5), NORMAL; QUAD_WITCHING_ in front in March,
June, September and December.
OUTPUT: data/opex-calendar.json, once a day.
"""
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # the day Massive refuses, the warehouse answers in its place (aws/shared/polygon_bankfirst + massive_standin)
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

import gzip
import json
import os
import time
import urllib.request

import flow_calendar as D
import urllib.parse
import urllib.error
import datetime as dt

import boto3

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = "data/opex-calendar.json"
SSM_STATE_KEY = "/justhodl/opex-calendar/state"

FMP_KEY = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY", "")

TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")

s3 = boto3.client("s3", region_name="us-east-1")
ssm = boto3.client("ssm", region_name="us-east-1")


# =====================================================================
# Calendar helpers
# =====================================================================
def third_friday(year, month):
    return D.nth(year, month, 4, 3)


def good_friday(year):
    return D.easter(year) - dt.timedelta(days=2)


def opex_day(year, month):
    """The monthly expiry: the third Friday, or the session before it when the market is closed that Friday."""
    return D.expiry(year, month)


def is_quad_witching(d):
    """Quad witching = the monthly expiry of Mar/Jun/Sep/Dec."""
    return d.month in (3, 6, 9, 12) and d == opex_day(d.year, d.month)


def trading_days_between(d1, d2):
    """Exchange sessions between two dates, the later one included."""
    return D.sessions(min(d1, d2), max(d1, d2))


def classify_state(today=None):
    """Return state + days_to_opex + next_opex + is_quad."""
    if today is None:
        today = dt.datetime.utcnow().date()

    # Find next OPEX (this month if before, else next month)
    this_opex = opex_day(today.year, today.month)
    if today <= this_opex:
        next_opex = this_opex
        next_year, next_month = today.year, today.month
    else:
        # next month
        if today.month == 12:
            next_year, next_month = today.year + 1, 1
        else:
            next_year, next_month = today.year, today.month + 1
        next_opex = opex_day(next_year, next_month)

    days_to_opex = trading_days_between(today, next_opex)
    is_quad = is_quad_witching(next_opex)

    # Find prior OPEX
    if today.month == 1:
        prior_year, prior_month = today.year - 1, 12
    else:
        prior_year, prior_month = today.year, today.month - 1
    prior_opex = opex_day(prior_year, prior_month)
    # check if this month's OPEX is already passed
    if today > this_opex:
        prior_opex = this_opex

    days_since_prior = trading_days_between(prior_opex, today)

    # State logic
    if days_to_opex == 0 and today == next_opex:
        state = "OPEX_DAY"
    elif 1 <= days_to_opex <= 1:
        state = "OPEX_WEEK"
    elif 2 <= days_to_opex <= 5:
        state = "PRE_OPEX"
    elif days_since_prior >= 1 and days_since_prior <= 5 and today > prior_opex:
        state = "POST_OPEX"
    else:
        state = "NORMAL"

    if is_quad and state in ("OPEX_DAY", "OPEX_WEEK", "PRE_OPEX"):
        state = "QUAD_WITCHING_" + state

    return {
        "state": state,
        "today": today.isoformat(),
        "next_opex": next_opex.isoformat(),
        "prior_opex": prior_opex.isoformat(),
        "days_to_next_opex_trading": days_to_opex,
        "days_since_prior_opex_trading": days_since_prior,
        "is_next_quad_witching": is_quad,
    }


# =====================================================================
# Polygon options chain (real data, max-pain calc)
# =====================================================================
# =====================================================================
# Backtest -- historical OPEX week / post-OPEX week SPY returns (5y)
# =====================================================================
def fetch_spy_history():
    """Pull 5y SPY daily from FMP /stable/historical-price-eod/full."""
    if not FMP_KEY:
        return []
    try:
        url = ("https://financialmodelingprep.com/stable/historical-price-eod/full"
               "?symbol=SPY&apikey=" + FMP_KEY)
        with urllib.request.urlopen(url, timeout=30) as r:
            d = json.loads(r.read())
        hist = d if isinstance(d, list) else d.get("historical", [])
        return [{"date": h["date"], "close": float(h["close"]),
                 "open": float(h.get("open", h["close"])),
                 "high": float(h.get("high", h["close"])),
                 "low": float(h.get("low", h["close"]))} for h in hist
                if h.get("close") is not None]
    except Exception as e:
        print(f"SPY history err: {e}")
        return []


def backtest_opex_weeks(hist):
    """For each historical 3rd Friday, compute OPEX-week and post-OPEX-week SPY return."""
    if not hist:
        return {}
    # sort by date ascending
    by_date = {h["date"]: h for h in hist}
    sorted_dates = sorted(by_date.keys())

    pre_opex_returns = []   # 5d before OPEX (Friday close vs Mon prior)
    post_opex_returns = []  # 5d after OPEX (Friday close vs next Friday)
    quad_post_returns = []  # post quad-witching specifically

    # find all 3rd Fridays in history
    years = sorted(set(int(d[:4]) for d in sorted_dates))
    for y in years:
        for m in range(1, 13):
            try:
                fri = opex_day(y, m)
            except IndexError:
                continue
            fri_s = fri.isoformat()
            if fri_s not in by_date:
                continue
            # 5d prior return
            prior_idx = sorted_dates.index(fri_s)
            if prior_idx >= 5:
                start = by_date[sorted_dates[prior_idx - 5]]["close"]
                end = by_date[fri_s]["close"]
                pre_opex_returns.append({
                    "fri": fri_s, "ret_pct": round((end / start - 1) * 100, 2),
                    "is_quad": m in (3, 6, 9, 12),
                })
            # 5d post return
            if prior_idx + 5 < len(sorted_dates):
                start = by_date[fri_s]["close"]
                end = by_date[sorted_dates[prior_idx + 5]]["close"]
                r = round((end / start - 1) * 100, 2)
                post_opex_returns.append({
                    "fri": fri_s, "ret_pct": r,
                    "is_quad": m in (3, 6, 9, 12),
                })
                if m in (3, 6, 9, 12):
                    quad_post_returns.append({"fri": fri_s, "ret_pct": r})

    def stats(arr):
        if not arr:
            return {"n": 0, "mean": None, "median": None, "win_rate_pct": None, "min": None, "max": None}
        vals = sorted(r["ret_pct"] for r in arr)
        wins = sum(1 for v in vals if v > 0)
        return {
            "n": len(vals),
            "mean": round(sum(vals) / len(vals), 2),
            "median": vals[len(vals) // 2],
            "win_rate_pct": round(wins / len(vals) * 100, 1),
            "min": vals[0], "max": vals[-1],
        }

    return {
        "pre_opex_5d": stats(pre_opex_returns),
        "post_opex_5d": stats(post_opex_returns),
        "post_quad_witch_5d": stats(quad_post_returns),
        "sample_recent_post": post_opex_returns[-10:],
    }


# =====================================================================
# Trade ticket (state-aware)
# =====================================================================
HORIZONS = (("1m", 21), ("3m", 63), ("12m", 252))


def forward_after_state(hist, state):
    """What SPY did after past days in the same state, measured on the price history the engine reads. Replaces a table of
    typed-in averages that carried the count of another test (2026-12-23)."""
    rows = sorted((h for h in hist or [] if h.get("date") and h.get("close")), key=lambda h: h["date"])
    hits, runs, prev = [], 0, None
    for i, h in enumerate(rows):
        try:
            same = classify_state(dt.date.fromisoformat(h["date"][:10]))["state"] == state
        except ValueError:
            continue
        if same:
            hits.append(i)
            runs += 1 if prev != i - 1 else 0
            prev = i
    out = {}
    for name, n in HORIZONS:
        vals = [(rows[i + n]["close"] / rows[i]["close"] - 1) * 100 for i in hits if i + n < len(rows)]
        out[name] = {"return_pct": round(sum(vals) / len(vals), 2) if vals else None,
                     "win_rate_pct": round(100.0 * sum(1 for v in vals if v > 0) / len(vals), 1) if vals else None,
                     "n": len(vals),
                     "basis": (f"SPY over the next {n} sessions after {len(vals)} past days in this state since {rows[hits[0]]['date'][:4]}, "
                               f"in {runs} separate stretches" if vals else "no past days to measure")}
    return out


def record_after_expiry(backtest, quad):
    """(words, whether it backs a buy) from the engine's own test of the week after an expiry."""
    r = (backtest or {}).get("post_quad_witch_5d" if quad else "post_opex_5d") or {}
    if not r.get("n") or r.get("mean") is None:
        return "The week after past expiries could not be measured today.", False
    return (f"In the week after {r['n']} past {'quarterly ' if quad else ''}expiries SPY moved {r['mean']:+.2f}% on average and rose "
            f"{r['win_rate_pct']:.0f}% of the time.", r["mean"] > 0 and r["win_rate_pct"] > 50)


WINDOW = {"PRE_OPEX": (-5, 0), "OPEX_WEEK": (-5, 0), "OPEX_DAY": (-1, 0), "POST_OPEX": (0, 5)}


def long_record(flow, state, quad):
    """(words, row) of the S&P 500 in this window since 1996, from justhodl-flow-dates' own test"""
    w = WINDOW.get(state.replace("QUAD_WITCHING_", ""))
    if not w:
        return None, None
    kinds = ("opex",) if w == (-5, 0) else ("opex_q" if quad else "opex_m",)
    row = next((x for x in ((flow or {}).get("record") or {}).get("table") or [] if x.get("id") == "SPX" and x.get("dates") in kinds and (x.get("from"), x.get("to")) == w), None)
    if not row or not row.get("early") or not row.get("late"):
        return None, None
    a, b = row["late"], row["early"]
    return (f"In {row['words']} the S&P 500 moved {a['mean']:+.2f}% on average since 2011 ({a['n']} cases, ordinary days {a['base']:+.2f}%) and "
            f"{b['mean']:+.2f}% in 1996-2010 (ordinary days {b['base']:+.2f}%)."), row


def build_trade_ticket(state, mp, calendar, backtest=None, flow=None):
    """What the record says to do with the date: a lean only when both halves of 30 years back it, otherwise nothing."""
    quad = is_quad_witching(dt.date.fromisoformat(calendar["prior_opex" if state == "POST_OPEX" else "next_opex"]))
    words, row = long_record(flow, state, quad)
    own, _ = record_after_expiry(backtest, quad)
    none = {"size_guidance": "n/a", "max_loss": "n/a", "expected_horizon": "n/a"}
    if state == "NORMAL":
        return {"primary": dict(none, instrument="Nothing to do for the expiry.",
                                thesis=f"{calendar['days_to_next_opex_trading']} sessions to the next expiry ({calendar['next_opex']}).", expected_return_basis="n/a"),
                "exit_rules": []}
    if row and row.get("verdict") == "holds":
        up = row["late"]["mean"] > row["late"]["base"]
        return {"primary": dict(none, instrument="No trade for the date alone. " + ("If you want to buy, there is no reason to wait." if up else "If you want to buy, there is no hurry."),
                                thesis=words, expected_return_basis=words), "exit_rules": []}
    return {"primary": dict(none, instrument="No trade. Days around an expiry have been like any other.", thesis=words or own, expected_return_basis=words or own), "exit_rules": []}


# =====================================================================
# Why-now explainer
# =====================================================================
def build_why_now(state, calendar, mp, priors, backtest):
    s = f"### OPEX Calendar State: **{state.replace('_', ' ').title()}**\n\n"
    s += f"**Next OPEX:** {calendar['next_opex']} ({calendar['days_to_next_opex_trading']} trading days away)\n\n"
    if calendar["is_next_quad_witching"]:
        s += "**This is QUAD-WITCHING**: index futures, index options and stock options expire together.\n\n"
    s += "**Why this matters:**\n"
    s += ("Dealers who sold options buy and sell SPY to stay even, and stop when the options end. That is said to hold prices near a "
          "strike and let them go after it. Over 30 years the weeks around an expiry were like any other.\n\n")
    if mp and mp.get("max_pain"):
        s += f"**Strike with the least option value at the nearest expiry:** ${mp['max_pain']} (current SPY ${mp.get('current_price','?'):.2f}, "
        s += f"{abs(mp.get('pin_distance_pct',0) or 0):.2f}% "
        s += "above" if (mp.get("pin_distance_pct") or 0) > 0 else "below"
        s += f" pin). {mp.get('n_contracts',0)} contracts analyzed.\n\n"
    s += "**Forward expectations by horizon:**\n"
    for key, name in (("1m", "Next 1 month"), ("3m", "Next quarter"), ("12m", "Next year")):
        p = priors.get(key) or {}
        s += (f"- **{name}:** {p['return_pct']:+.1f}% SPY ({p['win_rate_pct']:.0f}% win, {p['n']} past days in this state)\n"
              if p.get("return_pct") is not None else f"- **{name}:** not measured\n")
    s += "\n"
    if backtest and backtest.get("post_opex_5d", {}).get("n"):
        po = backtest["post_opex_5d"]
        s += "**Live backtest (5y SPY):**\n"
        s += f"- Post-OPEX 5d mean: **{po['mean']:+.2f}%** (n={po['n']}, win={po['win_rate_pct']:.0f}%)\n"
        if backtest.get("post_quad_witch_5d", {}).get("n"):
            pq = backtest["post_quad_witch_5d"]
            s += f"- Post quad-witching 5d mean: **{pq['mean']:+.2f}%** (n={pq['n']}, win={pq['win_rate_pct']:.0f}%)\n"
    return s


# =====================================================================
# State persistence + telegram
# =====================================================================
def load_state():
    try:
        r = ssm.get_parameter(Name=SSM_STATE_KEY)
        return json.loads(r["Parameter"]["Value"])
    except Exception:
        return {"state": "NORMAL"}


def save_state(state):
    try:
        ssm.put_parameter(
            Name=SSM_STATE_KEY,
            Value=json.dumps({"state": state, "at": dt.datetime.utcnow().isoformat() + "Z"}),
            Type="String",
            Overwrite=True,
        )
    except Exception as e:
        print(f"ssm save err: {e}")


def telegram(msg):
    if not (TG_TOKEN and TG_CHAT):
        return
    try:
        data = urllib.parse.urlencode({
            "chat_id": TG_CHAT, "text": msg[:4000], "parse_mode": "Markdown",
        }).encode()
        urllib.request.urlopen(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            data=data, timeout=10,
        )
    except Exception as e:
        print(f"telegram err: {e}")


# =====================================================================
# Handler
# =====================================================================
def read_doc(key):
    try:
        b = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception as e:  # noqa: BLE001
        print(f"[opex] {key}: {str(e)[:80]}")
        return {}


def read_dealers(doc):
    """(the SPY strike with the least option value at the nearest expiry, LONG_GAMMA / SHORT_GAMMA) or (None, None)"""
    by = {x.get("key"): x for x in (doc or {}).get("underlyings") or []}
    spy, spx = by.get("SPY") or {}, by.get("SP500") or {}
    regime = (spx.get("gex") or {}).get("regime")
    side = {"POSITIVE": "LONG_GAMMA", "NEGATIVE": "SHORT_GAMMA"}.get(regime, "NEUTRAL" if regime else None)
    if not spy.get("max_pain") or not spy.get("spot"):
        return None, side
    e = spy.get("max_pain_exp")
    return {"max_pain": spy["max_pain"], "current_price": spy["spot"], "pin_distance_pct": round(100 * (spy["spot"] / spy["max_pain"] - 1), 2), "n_contracts": spy.get("contracts") or 0,
            "expiry": dt.datetime.fromtimestamp(e, dt.timezone.utc).date().isoformat() if isinstance(e, (int, float)) else e, "as_of": (doc or {}).get("as_of"),
            "top_strikes_by_oi": [{"strike": k} for k in (spy.get("gex") or {}).get("top_strikes") or []]}, side


def lambda_handler(event, context):
    started = time.time()
    prev = load_state()
    prev_state = prev.get("state", "NORMAL")

    calendar = classify_state()
    state = calendar["state"]

    # the strike that would pay option holders least, and how dealers look, from the volatility engine's own chains
    mp, dealers = read_dealers(read_doc("data/dealer-gamma.json"))
    flow = read_doc("data/flow-dates.json")

    # Historical backtest (5y)
    hist = fetch_spy_history()
    backtest = backtest_opex_weeks(hist)

    # Forward priors
    priors = forward_after_state(hist, state)

    # Trade
    trade = build_trade_ticket(state, mp, calendar, backtest, flow)

    # a date is a signal only when the record around it held in both halves of 30 years
    _, row = long_record(flow, state, is_quad_witching(dt.date.fromisoformat(calendar["prior_opex" if state == "POST_OPEX" else "next_opex"])))
    intensity = 50 if row and row.get("verdict") == "holds" else 0

    # Trigger checklist
    triggers = [
        {"name": "Inside OPEX window (T-5 to T+5)",
         "current": state, "threshold": "PRE/OPEX/POST",
         "satisfied": state != "NORMAL", "weight": 0.35},
        {"name": "Quad witching (Mar/Jun/Sep/Dec)",
         "current": calendar["is_next_quad_witching"], "threshold": True,
         "satisfied": calendar["is_next_quad_witching"], "weight": 0.20},
        {"name": "Live max-pain available",
         "current": mp is not None, "threshold": True,
         "satisfied": mp is not None, "weight": 0.20},
        {"name": "Pin distance < 1.5% (pin pressure)",
         "current": abs(mp["pin_distance_pct"]) if mp and mp.get("pin_distance_pct") is not None else None,
         "threshold": 1.5,
         "satisfied": (mp is not None and mp.get("pin_distance_pct") is not None
                       and abs(mp["pin_distance_pct"]) < 1.5),
         "weight": 0.15},
        {"name": "Sufficient historical backtest (n>=20)",
         "current": backtest.get("post_opex_5d", {}).get("n", 0), "threshold": 20,
         "satisfied": backtest.get("post_opex_5d", {}).get("n", 0) >= 20,
         "weight": 0.10},
    ]

    forward = priors

    historical_episodes = [
        {"date": e["fri"], "label": "post-OPEX 5d", "fwd_5d_pct": e["ret_pct"],
         "is_quad": e["is_quad"]}
        for e in backtest.get("sample_recent_post", [])[-10:]
    ]

    why_now = build_why_now(state, calendar, mp, priors, backtest)

    dealer_gex_proxy = dealers

    output = {
        "engine": "opex-calendar",
        "version": "1.3",
        "as_of": dt.datetime.utcnow().isoformat() + "Z",
        "state": state,
        "previous_state": prev_state,
        "state_transition": state != prev_state,
        "signal_strength": intensity,
        # Top-level edge-defining readings (canonical schema)
        "days_to_next_opex": calendar.get("days_to_next_opex_trading"),
        "max_pain": (mp.get("max_pain") if mp else None),
        "dealer_gex_proxy": dealer_gex_proxy,
        "dealer_gex_note": None if dealer_gex_proxy else "no reading: no option contracts were read",
        "calendar": calendar,
        "current_readings": {
            "next_opex": calendar["next_opex"],
            "days_to_next_opex_trading": calendar["days_to_next_opex_trading"],
            "days_since_prior_opex_trading": calendar["days_since_prior_opex_trading"],
            "is_quad_witching": calendar["is_next_quad_witching"],
            "max_pain": mp.get("max_pain") if mp else None,
            "spy_current": mp.get("current_price") if mp else None,
            "pin_distance_pct": mp.get("pin_distance_pct") if mp else None,
            "max_pain_expiry": mp.get("expiry") if mp else None,
            "n_contracts_analyzed": mp.get("n_contracts") if mp else 0,
            "top_strikes_by_oi": mp.get("top_strikes_by_oi", []) if mp else [],
        },
        "trigger_conditions": triggers,
        "forward_expectations": forward,
        "recommended_trade": trade,
        "historical_backtest": backtest,
        "historical_episodes": historical_episodes,
        "why_now_explainer": why_now,
        "long_record": {"words": long_record(flow, state, is_quad_witching(dt.date.fromisoformat(calendar["prior_opex" if state == "POST_OPEX" else "next_opex"])))[0], "page": "/flow-dates.html", "tests": ((flow or {}).get("record") or {}).get("tests")},
        "methodology": (
            "Each session is placed against the monthly expiry on the exchange's own calendar. The S&P 500's record around expiries "
            "since 1996 comes from the quarter-end and expiry engine, judged on two separate stretches; a lean appears only when both "
            "agree. SPY's last five years are measured here as well. The least-value strike and the dealers' side are estimates from "
            "open contracts."
        ),
        "sources": ["justhodl-flow-dates (record since 1996)", "justhodl-gamma-vol (option chains)", "FMP SPY daily closes, five years"],
        "schedule": "Once a day",
        "run_duration_seconds": round(time.time() - started, 2),
    }

    s3.put_object(
        Bucket=S3_BUCKET, Key=S3_KEY,
        Body=json.dumps(output, indent=2, default=str).encode(),
        ContentType="application/json",
        CacheControl="public, max-age=300",
    )

    save_state(state)
    if state != prev_state and state in ("OPEX_DAY", "POST_OPEX",
                                          "QUAD_WITCHING_OPEX_DAY"):
        telegram(f"*OPEX state transition* {prev_state} -> *{state}*\n"
                 f"Next OPEX: {calendar['next_opex']}\n"
                 f"Max-pain: {mp['max_pain'] if mp else 'n/a'}")

    return {"statusCode": 200, "body": json.dumps({
        "state": state, "prev": prev_state,
        "intensity": intensity, "next_opex": calendar["next_opex"],
    })}
