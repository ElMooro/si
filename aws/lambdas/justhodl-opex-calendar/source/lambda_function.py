"""
JUSTHODL Edge #8 -- OPEX / 0DTE Gamma Pinning Calendar
=======================================================

Monthly options expiration (third Friday) reliably distorts SPX behaviour
in the days before and after. Quarterly witching (March/June/Sep/Dec) is
the most powerful flavour. Daily 0DTE flow now produces intraday pinning
to round levels.

ACADEMIC BASIS:
 - Lakonishok et al. (2007), Bollen-Whaley (2004): persistent OPEX-week
   anomaly with directional bias in S&P 500
 - Brogaard-Han-Won (2023): 0DTE pinning to max-pain strike on expiry day
 - Spotgamma / SqueezeMetrics: dealer gamma flips bracket OPEX
 - Goldman Sachs (Rubner 2023): roughly $750B notional rolls in monthly OPEX;
   $1.5T+ in quarterly witching

STATE MACHINE (per trading session):
   PRE_OPEX          T-5 to T-2 trading days before 3rd Friday of month
                     Bias = HOLD (pin to max-pain forming)
   OPEX_WEEK         T-1, T (3rd Friday)
                     Bias = SHORT_VOL (long iron condors at max-pain)
   POST_OPEX         T+1 to T+5 trading days after
                     Bias = LONG_BIAS only when the engine's own test backs it
   QUAD_WITCHING     Mar/Jun/Sep/Dec OPEX weeks
                     Bias = MAX_CAUTION (size-down, double-checked exits)
   NORMAL            All other sessions

INSTRUMENTS:
   PRE_OPEX                 Iron condor SPY at 0.10/0.10 deltas
   OPEX_DAY                 0DTE iron condor at max-pain +/- 2 strikes
   POST_OPEX                SPY 1M calls, SPXL/UPRO (leveraged)
   QUAD_WITCHING POST       As POST_OPEX, judged on quarterly expiries alone
   POST_OPEX_FAILURE        Quick reversal -- buy puts on first red close

INPUT DATA (real, no fake):
 - Polygon SPY options chain (next 4 expiries) for max-pain calc
 - FMP /stable/quote SPY current
 - SPY OHLC 5y for forward-return backtest

OUTPUT: data/opex-calendar.json
SCHEDULE: 30 minutes during market hours (Polygon options chain refreshes)
"""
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

import json
import os
import sys
import time
import urllib.request
import urllib.parse
import urllib.error
import datetime as dt
from collections import defaultdict

import boto3
from botocore.exceptions import ClientError

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = "data/opex-calendar.json"
SSM_STATE_KEY = "/justhodl/opex-calendar/state"

POLYGON_KEY = os.environ.get("POLYGON_KEY") or os.environ.get("POLYGON_API_KEY", "")
FMP_KEY = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY", "")

TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")

s3 = boto3.client("s3", region_name="us-east-1")
ssm = boto3.client("ssm", region_name="us-east-1")


# =====================================================================
# Calendar helpers
# =====================================================================
def third_friday(year, month):
    """Return the 3rd Friday date of (year, month)."""
    d = dt.date(year, month, 1)
    fridays = []
    while d.month == month:
        if d.weekday() == 4:  # Friday
            fridays.append(d)
        d += dt.timedelta(days=1)
    return fridays[2]  # third


def good_friday(year):
    """Easter Sunday (Gregorian computus) minus two days: the US market is closed."""
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    g = (8 * b + 13) // 25
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    m = (32 + 2 * e + 2 * i - h - k) % 7
    n = (a + 11 * h + 22 * m) // 451
    month, day = divmod(h + m - 7 * n + 114, 31)
    return dt.date(year, month, day + 1) - dt.timedelta(days=2)


def opex_day(year, month):
    """The monthly expiry: the third Friday, or the Thursday before it when the market is closed that Friday (Good
    Friday; Juneteenth, a market holiday since 2022)."""
    fri = third_friday(year, month)
    if fri == good_friday(year) or (year >= 2022 and month == 6 and fri.day == 19):
        return fri - dt.timedelta(days=1)
    return fri


def is_quad_witching(d):
    """Quad witching = the monthly expiry of Mar/Jun/Sep/Dec."""
    return d.month in (3, 6, 9, 12) and d == opex_day(d.year, d.month)


def trading_days_between(d1, d2):
    """Count weekdays between two dates (excludes weekends)."""
    if d1 > d2:
        d1, d2 = d2, d1
    n = 0
    d = d1
    while d < d2:
        if d.weekday() < 5:
            n += 1
        d += dt.timedelta(days=1)
    return n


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
def fetch_polygon_options(ticker, expiry):
    """Fetch full options chain for a ticker at expiry from Polygon."""
    if not POLYGON_KEY:
        return None
    contracts = []
    url = ("https://api.polygon.io/v3/snapshot/options/" + ticker
           + "?expiration_date=" + expiry + "&limit=250&apiKey=" + POLYGON_KEY)
    try:
        with urllib.request.urlopen(url, timeout=20) as r:
            d = json.loads(r.read())
        for c in d.get("results", []):
            det = c.get("details", {})
            day = c.get("day", {})
            oi = c.get("open_interest", 0)
            strike = det.get("strike_price")
            ctype = det.get("contract_type")
            if strike and ctype and oi is not None:
                contracts.append({
                    "strike": strike, "type": ctype, "oi": oi,
                    "volume": day.get("volume", 0),
                    "iv": c.get("implied_volatility"),
                })
        # follow next_url if more pages (cap at 5 pages)
        next_url = d.get("next_url")
        pages = 1
        while next_url and pages < 5:
            with urllib.request.urlopen(next_url + "&apiKey=" + POLYGON_KEY, timeout=15) as r:
                d = json.loads(r.read())
            for c in d.get("results", []):
                det = c.get("details", {})
                day = c.get("day", {})
                oi = c.get("open_interest", 0)
                strike = det.get("strike_price")
                ctype = det.get("contract_type")
                if strike and ctype and oi is not None:
                    contracts.append({
                        "strike": strike, "type": ctype, "oi": oi,
                        "volume": day.get("volume", 0),
                        "iv": c.get("implied_volatility"),
                    })
            next_url = d.get("next_url")
            pages += 1
    except Exception as e:
        print(f"Polygon options fetch err for {expiry}: {e}")
        return None
    return contracts


def compute_max_pain(contracts, current_price):
    """Max pain = strike where total option holder loss is minimized."""
    if not contracts:
        return None
    strikes = sorted(set(c["strike"] for c in contracts))
    pain_at = {}
    for K in strikes:
        total = 0
        for c in contracts:
            if c["type"] == "call":
                # call holder loses when expiry < K (worth 0); otherwise gains max(0, K-strike) writers lose
                # we compute the writer's loss because that's what matters for pinning
                payoff = max(0, K - c["strike"]) * c["oi"]
            else:  # put
                payoff = max(0, c["strike"] - K) * c["oi"]
            total += payoff
        pain_at[K] = total
    max_pain = min(pain_at.items(), key=lambda x: x[1])[0]
    # also surface top 3 strikes by OI for context
    oi_by_strike = defaultdict(int)
    for c in contracts:
        oi_by_strike[c["strike"]] += c["oi"]
    top_oi = sorted(oi_by_strike.items(), key=lambda x: x[1], reverse=True)[:5]
    return {
        "max_pain": max_pain,
        "current_price": current_price,
        "pin_distance_pct": round((current_price - max_pain) / max_pain * 100, 2) if max_pain else None,
        "top_strikes_by_oi": [{"strike": k, "oi": v} for k, v in top_oi],
        "n_contracts": len(contracts),
    }


def fetch_spy_price():
    try:
        url = "https://financialmodelingprep.com/stable/quote?symbol=SPY&apikey=" + FMP_KEY
        with urllib.request.urlopen(url, timeout=10) as r:
            d = json.loads(r.read())
        if isinstance(d, list) and d:
            return float(d[0].get("price"))
    except Exception as e:
        print(f"SPY price err: {e}")
    return None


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


def build_trade_ticket(state, mp, calendar, backtest=None):
    """State-aware trade ticket."""
    pin = mp.get("max_pain") if mp else None
    cur = mp.get("current_price") if mp else None
    pin_dist = mp.get("pin_distance_pct") if mp else None

    if state in ("PRE_OPEX", "OPEX_WEEK", "QUAD_WITCHING_PRE_OPEX", "QUAD_WITCHING_OPEX_WEEK"):
        return {
            "primary": {
                "instrument": f"SPY iron condor around max-pain {pin}" if pin else "SPY iron condor",
                "thesis": (
                    f"Approaching {calendar['next_opex']} OPEX. Dealer gamma compresses "
                    f"SPY toward max-pain ({pin}). Sell volatility around pin, expect "
                    f"+/- 1.5% range."
                ),
                "size_guidance": "1.0-1.5% NAV; widen wings if VIX > 22",
                "max_loss": "Width of wings minus credit",
                "expected_horizon": "Until OPEX expiry",
                "expected_return_basis": "Short gamma collection",
            },
            "defined_risk_alt": {
                "instrument": "SPY 0DTE iron condor on OPEX day",
                "thesis": "Pure 0DTE compression: sell straddle at max-pain, buy +/-2 strike wings",
                "size_guidance": "0.5% NAV per ticket",
            },
            "exit_rules": [
                "Close at 50% of max profit",
                "Stop if SPY breaks beyond 1-sigma OR upper/lower wing strike",
                "Roll forward only if quad-witching coming next week",
            ],
        }
    if state in ("OPEX_DAY", "QUAD_WITCHING_OPEX_DAY"):
        return {
            "primary": {
                "instrument": f"SPY 0DTE iron condor at {pin}+/-2 strikes" if pin else "SPY 0DTE iron condor at max-pain",
                "thesis": f"Pinning to {pin} into close; sell straddle, buy wings",
                "size_guidance": "0.5-1.0% NAV (defined risk)",
                "max_loss": "Wing width minus credit",
                "expected_horizon": "Same day",
                "expected_return_basis": "Theta + pin compression",
            },
            "options_alt": {
                "instrument": "SPY 30d OTM calls (post-OPEX positioning)",
                "thesis": "Build long-delta into post-OPEX unpinning",
                "size_guidance": "0.5% NAV",
            },
            "exit_rules": [
                "Close all 0DTE 30min before market close",
                "Never let 0DTE go to expiry",
                "Roll 30d calls if SPY +2% post-OPEX",
            ],
        }
    words, backed = record_after_expiry(backtest, is_quad_witching(dt.date.fromisoformat(calendar["prior_opex"])))
    if state == "POST_OPEX" and not backed:
        return {
            "primary": {"instrument": "Wait. The record does not back a buy after this expiry.", "thesis": words,
                        "size_guidance": "n/a", "max_loss": "n/a", "expected_horizon": "n/a", "expected_return_basis": words},
            "exit_rules": ["Re-engage at PRE_OPEX state (T-5 to OPEX)"],
        }
    if state in ("POST_OPEX",):
        return {
            "primary": {
                "instrument": "SPY shares OR SPXL 2x long",
                "thesis": (
                    "Options that held prices in place have expired. " + words
                ),
                "size_guidance": "1.0-2.0% NAV",
                "max_loss": "10% trailing stop",
                "expected_horizon": "5 trading days",
                "expected_return_basis": words,
            },
            "options_alt": {
                "instrument": "SPY weekly 0.30-delta calls",
                "thesis": "Lever the post-OPEX drift",
                "size_guidance": "0.5-1.0% NAV (premium = max loss)",
            },
            "exit_rules": [
                "Take 50% profit at +1.0% SPY",
                "Time stop at end of post-OPEX week",
                "Cut on SPY first red close below 5DMA",
            ],
        }
    return {
        "primary": {
            "instrument": "Wait. No structural OPEX edge available.",
            "thesis": (
                f"{calendar['days_to_next_opex_trading']} trading days to next OPEX "
                f"({calendar['next_opex']}). Re-engage at T-5."
            ),
            "size_guidance": "n/a",
            "max_loss": "n/a",
            "expected_horizon": f"Wait {max(0, calendar['days_to_next_opex_trading']-5)} days",
            "expected_return_basis": "n/a",
        },
        "exit_rules": [
            "Re-engage at PRE_OPEX state (T-5 to OPEX)",
            "Watch for quad-witching weeks (Mar/Jun/Sep/Dec)",
        ],
    }


# =====================================================================
# Why-now explainer
# =====================================================================
def build_why_now(state, calendar, mp, priors, backtest):
    s = f"### OPEX Calendar State: **{state.replace('_', ' ').title()}**\n\n"
    s += f"**Next OPEX:** {calendar['next_opex']} ({calendar['days_to_next_opex_trading']} trading days away)\n\n"
    if calendar["is_next_quad_witching"]:
        s += "**This is QUAD-WITCHING**: index futures, index options and stock options expire together.\n\n"
    s += "**Why this matters:**\n"
    s += ("Options dealers hedge gamma exposure by buying/selling SPY around the expiry. "
          "That can hold prices near a strike into expiry and let them go after it. "
          "What the engine measured itself is below; it is a lean, not a rule.\n\n")
    if mp and mp.get("max_pain"):
        s += f"**Live max-pain (next expiry):** ${mp['max_pain']} (current SPY ${mp.get('current_price','?'):.2f}, "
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
def lambda_handler(event, context):
    started = time.time()
    prev = load_state()
    prev_state = prev.get("state", "NORMAL")

    calendar = classify_state()
    state = calendar["state"]

    # Live max-pain (next expiry only)
    mp = None
    if POLYGON_KEY:
        chain = fetch_polygon_options("SPY", calendar["next_opex"])
        spy_price = fetch_spy_price()
        if chain and spy_price:
            mp = compute_max_pain(chain, spy_price)

    # Historical backtest (5y)
    hist = fetch_spy_history()
    backtest = backtest_opex_weeks(hist)

    # Forward priors
    priors = forward_after_state(hist, state)

    # Trade
    trade = build_trade_ticket(state, mp, calendar, backtest)

    # Signal strength: weight on regime intensity
    intensity = 0
    if state in ("OPEX_DAY", "QUAD_WITCHING_OPEX_DAY"):
        intensity = 90
    elif state in ("OPEX_WEEK", "QUAD_WITCHING_OPEX_WEEK"):
        intensity = 70
    elif state == "POST_OPEX":
        intensity = 65
    elif state in ("PRE_OPEX", "QUAD_WITCHING_PRE_OPEX"):
        intensity = 50
    else:
        intensity = 20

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

    # Dealer gamma proxy derived from pin distance + OPEX phase.
    # SqueezeMetrics / SpotGamma framing: dealers structurally LONG gamma when
    # market sits at max-pain pre-OPEX (volatility-dampening flow); SHORT gamma
    # when spot dislocates from pin in the final OPEX day (pin breaks =
    # volatility-amplifying flow). NEUTRAL otherwise.
    _pin_dist = abs(mp.get("pin_distance_pct") or 0) if mp else 0
    if not (mp and mp.get("n_contracts")):
        dealer_gex_proxy = None          # no contracts read: no reading of how dealers stand
    elif state in ("OPEX_WEEK", "QUAD_WITCHING_OPEX_WEEK") and _pin_dist <= 0.5:
        dealer_gex_proxy = "LONG_GAMMA"
    elif state in ("OPEX_DAY", "QUAD_WITCHING_OPEX_DAY") and _pin_dist > 1.0:
        dealer_gex_proxy = "SHORT_GAMMA"
    elif state == "POST_OPEX":
        dealer_gex_proxy = "SHORT_GAMMA"
    else:
        dealer_gex_proxy = "NEUTRAL"

    output = {
        "engine": "opex-calendar",
        "version": "1.2",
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
            "n_contracts_analyzed": mp.get("n_contracts") if mp else 0,
            "top_strikes_by_oi": mp.get("top_strikes_by_oi", []) if mp else [],
        },
        "trigger_conditions": triggers,
        "forward_expectations": forward,
        "recommended_trade": trade,
        "historical_backtest": backtest,
        "historical_episodes": historical_episodes,
        "why_now_explainer": why_now,
        "methodology": (
            "Classify each trading day into OPEX regime (PRE/OPEX/POST/NORMAL/QUAD). "
            "Pull Polygon options chain for next monthly expiry, compute max-pain "
            "via min loss across strikes. Backtest 5y SPY OHLC for OPEX-week and "
            "post-OPEX-week mean returns + win rates. Provide state-aware trade "
            "ticket: iron condors during pin compression, long-delta in post-OPEX "
            "drift week. Persist state; alert on transitions into OPEX_DAY and "
            "POST_OPEX (highest-edge windows)."
        ),
        "sources": [
            "Polygon options chain (real OI + max-pain calculation)",
            "FMP /stable/ SPY OHLC 5y for backtest",
            "Lakonishok et al. 2007; Bollen-Whaley 2004 OPEX anomalies",
            "SpotGamma / SqueezeMetrics dealer gamma research",
        ],
        "schedule": "Every 30 minutes during market hours (Polygon refresh cadence)",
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
