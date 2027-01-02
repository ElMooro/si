"""ct_build - the arithmetic of the worldwide carry trade engine (no network, no AWS: every input is handed in).

A carry trade borrows a low-rate currency (the funder: yen, Swiss franc, euro, dollar) and holds a high-rate one (the
target). It earns the rate gap every day and loses when the funder rises against the target. While it builds it sells
the funder and buys the target's markets (liquidity going in); when it unwinds the borrowed money is bought back in a
rush (liquidity coming out), which is when high-yield currencies and risk assets fall together.

Inputs (all oldest first):
  fx[code]    = [(iso date, US dollars per one unit of the currency)]   daily
  rates[code] = [(iso date, % per year)]                                  monthly 3-month rates (value for that month)
  cot[code]   = [(iso date, large speculators' net contracts, open interest)]   weekly, CFTC
  stress[key] = [(iso date, value)]   daily: vix, hy (high yield spread), move, us2y, jp2y
  equity[name]= [(iso date, close)]   daily, for the "what it meant for markets" test (S&P 500 first)
"""
from bisect import bisect_left, bisect_right, insort
from datetime import date, datetime, timedelta
import math

# ------------------------------------------------------------------------------------------------ universe
# code, name, ISO3 countries that use it, group, region
CURRENCIES = [
    ("USD", "US dollar", ["USA"], "g10", "funding"),
    ("JPY", "Japanese yen", ["JPN"], "g10", "funding"),
    ("CHF", "Swiss franc", ["CHE", "LIE"], "g10", "funding"),
    ("EUR", "Euro", ["DEU", "FRA", "ITA", "ESP", "NLD", "BEL", "AUT", "FIN", "IRL", "PRT", "GRC", "SVK", "SVN", "LTU", "LVA",
                     "EST", "LUX", "MLT", "CYP", "HRV"], "g10", "europe"),
    ("GBP", "British pound", ["GBR"], "g10", "europe"),
    ("SEK", "Swedish krona", ["SWE"], "g10", "europe"),
    ("NOK", "Norwegian krone", ["NOR"], "g10", "commodity"),
    ("AUD", "Australian dollar", ["AUS"], "g10", "commodity"),
    ("NZD", "New Zealand dollar", ["NZL"], "g10", "commodity"),
    ("CAD", "Canadian dollar", ["CAN"], "g10", "commodity"),
    ("MXN", "Mexican peso", ["MEX"], "em", "latam"),
    ("BRL", "Brazilian real", ["BRA"], "em", "latam"),
    ("CLP", "Chilean peso", ["CHL"], "em", "latam"),
    ("COP", "Colombian peso", ["COL"], "em", "latam"),
    ("ZAR", "South African rand", ["ZAF"], "em", "emea"),
    ("TRY", "Turkish lira", ["TUR"], "em", "emea"),
    ("PLN", "Polish zloty", ["POL"], "em", "emea"),
    ("HUF", "Hungarian forint", ["HUN"], "em", "emea"),
    ("CZK", "Czech koruna", ["CZE"], "em", "emea"),
    ("ILS", "Israeli shekel", ["ISR"], "em", "emea"),
    ("INR", "Indian rupee", ["IND"], "em", "asia"),
    ("IDR", "Indonesian rupiah", ["IDN"], "em", "asia"),
    ("KRW", "Korean won", ["KOR"], "em", "asia"),
    ("CNY", "Chinese yuan", ["CHN"], "em", "asia"),
    ("DKK", "Danish krone", ["DNK"], "g10x", "europe"),
]
CCY = {c[0]: c for c in CURRENCIES}
FUNDERS = ["JPY", "CHF", "EUR", "USD"]
# targets shown in the pair grid, ordered by group (the S&P 500's own currency first among targets)
TARGETS = ["USD", "AUD", "NZD", "CAD", "GBP", "NOK", "SEK", "MXN", "BRL", "CLP", "COP", "ZAR", "TRY", "PLN", "HUF", "CZK",
           "ILS", "INR", "IDR", "KRW", "CNY"]
# what a carry trader could hold, liquid enough to be the classic high-yield leg (pegged or managed ones left out)
BASKET_POOL = ["AUD", "NZD", "CAD", "GBP", "NOK", "SEK", "MXN", "BRL", "CLP", "COP", "ZAR", "TRY", "PLN", "HUF", "CZK",
               "ILS", "INR", "IDR", "KRW"]
G10 = ["USD", "EUR", "JPY", "GBP", "CHF", "AUD", "NZD", "CAD", "SEK", "NOK"]
EM = ["MXN", "BRL", "CLP", "COP", "ZAR", "TRY", "PLN", "HUF", "CZK", "ILS", "INR", "IDR", "KRW"]
REGIONS = [
    ("commodity", "G10 commodity currencies", ["AUD", "NZD", "CAD", "NOK"]),
    ("europe", "Europe (pound, krona)", ["GBP", "SEK"]),
    ("latam", "Latin America", ["MXN", "BRL", "CLP", "COP"]),
    ("emea", "Europe, Middle East and Africa (emerging)", ["ZAR", "TRY", "PLN", "HUF", "CZK", "ILS"]),
    ("asia", "Emerging Asia", ["INR", "IDR", "KRW", "CNY"]),
    ("usd", "US dollar", ["USD"]),
]
BASKETS = [
    ("yen", "Yen-funded carry", "Borrow yen, hold the three highest-rate G10 currencies (rechosen each month). The trade behind AUD/JPY and NZD/JPY, and the one that crashed in 1998, 2008 and August 2024"),
    ("franc", "Franc-funded carry", "Borrow Swiss francs, hold the same three G10 high yielders"),
    ("g10", "G10 carry", "The textbook trade: hold the three highest-rate G10 currencies, borrow the three lowest"),
    ("em", "Emerging markets carry", "Borrow dollars, hold the four highest-rate emerging currencies (rechosen each month)"),
    ("usdjpy", "Dollar-yen carry", "Borrow yen, hold dollars: the single largest carry position in the world"),
]
DAYS = 252
RANK_WIN = 1260          # five years of business days
RANK_MIN = 500           # at least two years before a rank is trusted
FIRST_TEST = "1996-01-01"
SPLIT = "2011-01-01"     # rules set on 1996-2010, checked on 2011 onwards


def r2(v, n=2):
    return None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(v, n)


def d_of(s):
    return datetime.strptime(str(s)[:10], "%Y-%m-%d").date()


# ------------------------------------------------------------------------------------------------ calendar + alignment
def business_days(start, end):
    out, d = [], d_of(start)
    end = d_of(end)
    while d <= end:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def align(points, cal, max_gap_days=7, lag_days=0):
    """Last value on or before each calendar day (a value counts from date + lag_days), None when older than max_gap."""
    pts = sorted((d_of(d) + timedelta(days=lag_days), v) for d, v in points if v is not None)
    out, j, last_d, last_v = [], 0, None, None
    for s in cal:
        day = d_of(s)
        while j < len(pts) and pts[j][0] <= day:
            last_d, last_v = pts[j]
            j += 1
        out.append(last_v if last_d is not None and (day - last_d).days <= max_gap_days else None)
    return out


def monthly_effective(points):
    """A monthly average for month M is known once the month is over: it counts from the first day of month M+1."""
    out = []
    for d, v in points:
        x = d_of(d)
        y, m = (x.year + 1, 1) if x.month == 12 else (x.year, x.month + 1)
        out.append((date(y, m, 1).isoformat(), v))
    return out


# ------------------------------------------------------------------------------------------------ returns
def log_changes(level):
    out = [None]
    for a, b in zip(level, level[1:]):
        out.append(math.log(b / a) if a and b and a > 0 and b > 0 else None)
    return out


def pair_excess(dlog, rate, x, f, i):
    """One day's excess return (log) of holding x funded in f: the move of x against f plus yesterday's rate gap."""
    if i == 0:
        return None
    a, b = dlog[x][i], dlog[f][i]
    ra, rb = rate[x][i - 1], rate[f][i - 1]
    if a is None or b is None or ra is None or rb is None:
        return None
    return a - b + (ra - rb) / 100.0 / DAYS


def basket_returns(cal, dlog, rate, chooser):
    """Daily simple returns of a basket; chooser(i) -> (longs, shorts) rechosen on the first business day of a month."""
    out, longs, shorts, members = [None] * len(cal), [], [], []
    month = None
    for i in range(len(cal)):
        if cal[i][:7] != month:
            month = cal[i][:7]
            longs, shorts = chooser(i)
        members.append((tuple(longs), tuple(shorts)))
        if i == 0 or not longs:
            continue
        lr = [pair_excess(dlog, rate, x, "USD", i) for x in longs] if "USD" in dlog else []
        sr = [pair_excess(dlog, rate, x, "USD", i) for x in shorts]
        lr = [math.exp(v) - 1 for v in lr if v is not None]
        sr = [math.exp(v) - 1 for v in sr if v is not None]
        if not lr or (shorts and not sr):
            continue
        out[i] = sum(lr) / len(lr) - (sum(sr) / len(sr) if sr else 0.0)
    return out, members


def index_of(rets, base=100.0):
    lvl, out = base, []
    started = False
    for r in rets:
        if r is not None:
            lvl *= 1 + r
            started = True
        out.append(lvl if started else None)
    return out


def top_by_rate(rate, pool, i, n, has_fx):
    cand = [(rate[c][i], c) for c in pool if c in rate and rate[c][i] is not None and has_fx(c, i)]
    cand.sort(reverse=True)
    return [c for _, c in cand[:n]]


# ------------------------------------------------------------------------------------------------ rolling statistics
def window_sum(vals, i, n):
    xs = [v for v in vals[max(0, i - n + 1):i + 1] if v is not None]
    return xs


def vol(rets, i, n):
    xs = window_sum(rets, i, n)
    if len(xs) < n * 0.7:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / max(1, len(xs) - 1)) * math.sqrt(DAYS)


def rolling_vol(rets, n):
    out = [None] * len(rets)
    s = s2 = 0.0
    k = 0
    q = []
    for i, r in enumerate(rets):
        q.append(r)
        if r is not None:
            s += r
            s2 += r * r
            k += 1
        if len(q) > n:
            o = q.pop(0)
            if o is not None:
                s -= o
                s2 -= o * o
                k -= 1
        if k >= n * 0.7 and k > 2:
            var = (s2 - s * s / k) / (k - 1)
            out[i] = math.sqrt(max(var, 0.0) * DAYS)
    return out


def change(level, i, n, kind="pct"):
    if i - n < 0 or level[i] is None or level[i - n] is None:
        return None
    if kind == "pct":
        return level[i] / level[i - n] - 1 if level[i - n] else None
    return level[i] - level[i - n]


def series_change(level, n, kind="pct"):
    return [change(level, i, n, kind) for i in range(len(level))]


def drawdown(level, n):
    out = [None] * len(level)
    for i in range(len(level)):
        if level[i] is None:
            continue
        hi = max([v for v in level[max(0, i - n + 1):i + 1] if v is not None] or [level[i]])
        out[i] = level[i] / hi - 1 if hi else None
    return out


def trailing_rank(vals, win=RANK_WIN, minn=RANK_MIN):
    """Percentile (0..100) of each value among the values of the `win` days before it (no look-ahead)."""
    out = [None] * len(vals)
    srt, q = [], []
    for i, v in enumerate(vals):
        if v is not None and len(srt) >= minn:
            lo, hi = bisect_left(srt, v), bisect_right(srt, v)
            out[i] = 100.0 * (lo + 0.5 * (hi - lo)) / len(srt)
        q.append(v)
        if v is not None:
            insort(srt, v)
        if len(q) > win:
            o = q.pop(0)
            if o is not None:
                del srt[bisect_left(srt, o)]
    return out


# ------------------------------------------------------------------------------------------------ the triggers
TRIGGERS = [
    # id, name, what it means, family. Tested at one month ahead: the chance of a 6% carry fall within the next 21 trading days.
    ("crowd", "Crowded short yen and franc", "Large speculators' net short yen and franc futures (and long high yielders), as a share of open interest, against the last five years. A crowded trade has more to buy back.", "setup"),
    ("gap_shrink", "Rate gap closing", "Change over three months in the gap between the high yielders' rates and Japan's. When the gap narrows the reason to hold the trade fades.", "trigger"),
    ("usjp", "US-Japan 2-year gap narrowing", "Change over three months in the US 2-year Treasury yield minus Japan's 2-year yield. Fed cuts priced while the Bank of Japan hikes (2024) shrink the dollar-yen carry and pull yen home.", "trigger"),
    ("boj", "Bank of Japan tightening", "Change over six months in Japan's 2-year government bond yield. Rising Japanese yields raise the cost of yen funding.", "trigger"),
    ("yen_up", "Yen rising", "The yen's three-month move against the dollar. A rising yen is losses on every yen-funded position and forces buying back.", "trigger"),
    ("vol_up", "Volatility waking up", "The carry basket's one-month volatility against its six-month volatility. Risk limits cut positions when volatility jumps.", "trigger"),
    ("vix_up", "Stock market fear rising", "The VIX's one-month change. Equity fear and carry unwinds feed each other.", "trigger"),
    ("credit", "Credit spreads widening", "The one-month change in Moody's Baa corporate bond spread over Treasuries. Wider spreads mean tighter funding for leveraged positions.", "trigger"),
    ("spx", "S&P 500 below its 200-day average", "How far the S&P 500 is below its 200-day average. Falling stocks force deleveraging across markets, carry included.", "trigger"),
    ("break", "Carry trend breaking", "The yen-funded basket's one-month return, inverted. Already falling: the unwind may be under way.", "confirm"),
]
TRIGGER_IDS = [t[0] for t in TRIGGERS]


def ma_gap(x, w):
    """How far each value is above (+) or below (-) its own w-day average, as a fraction."""
    out, q, tot = [None] * len(x), [], 0.0
    for i, v in enumerate(x):
        if v is None:
            q, tot = [], 0.0
            continue
        q.append(v)
        tot += v
        if len(q) > w:
            tot -= q.pop(0)
        if len(q) == w:
            out[i] = v / (tot / w) - 1
    return out


def build_triggers(cal, idx, rets, cot_short, gap, jp2y, jpy_level, vix, hy, us2y=None, spx=None):
    """Raw trigger values (higher = more unwind risk for every one) and their trailing ranks."""
    n = len(cal)
    v21 = rolling_vol(rets, 21)
    v126 = rolling_vol(rets, 126)
    us2y = us2y or [None] * n
    spx = spx or [None] * n
    usjp = [a - b if a is not None and b is not None else None for a, b in zip(us2y, jp2y)]
    neg = lambda xs: [(-v) if v is not None else None for v in xs]
    raw = {
        "crowd": cot_short,
        "gap_shrink": neg(series_change(gap, 63, "diff")),
        "usjp": neg(series_change(usjp, 63, "diff")),
        "boj": series_change(jp2y, 126, "diff"),
        "yen_up": series_change(jpy_level, 63),
        "vol_up": [(a / b) if a is not None and b else None for a, b in zip(v21, v126)],
        "vix_up": series_change(vix, 21, "diff"),
        "credit": series_change(hy, 21, "diff"),
        "spx": neg(ma_gap(spx, 200)),
        "break": neg(series_change(idx, 21)),
    }
    ranks = {k: trailing_rank(v) for k, v in raw.items()}
    assert all(len(v) == n for v in raw.values())
    return raw, ranks


def gauge(ranks, weights, i):
    """Weighted average of the trigger ranks present on day i (0..100); None when fewer than 60% of the weight is there."""
    tot = have = 0.0
    for k, w in weights.items():
        if w <= 0:
            continue
        tot += w
        v = ranks[k][i]
        if v is not None:
            have += w
    if tot <= 0 or have < 0.6 * tot:
        return None
    return sum(w * ranks[k][i] for k, w in weights.items() if w > 0 and ranks[k][i] is not None) / have


# ------------------------------------------------------------------------------------------------ unwinds
def find_unwinds(cal, idx, drop=0.06, look=63, gap=63):
    """Unwind episodes of a carry index: the index falls `drop` or more below its high of the last `look` days.
    Each episode keeps the high (when it began), the day the drop was crossed, the trough and the loss."""
    eps, i, n = [], 0, len(cal)
    while i < n:
        if idx[i] is None:
            i += 1
            continue
        j0 = max(0, i - look + 1)
        win = [(idx[k], k) for k in range(j0, i + 1) if idx[k] is not None]
        hi, hk = max(win)
        if idx[i] / hi - 1 <= -drop:
            # follow to the trough: until the index regains half the loss or 126 days pass
            tk, tv = i, idx[i]
            k = i
            while k < n and k < i + 126:
                if idx[k] is not None and idx[k] < tv:
                    tk, tv = k, idx[k]
                if idx[k] is not None and idx[k] >= tv + 0.5 * (hi - tv) and k > tk:
                    break
                k += 1
            if not eps or hk - eps[-1]["trough_i"] > 5:
                eps.append({"peak": cal[hk], "cross": cal[i], "trough": cal[tk], "peak_i": hk, "cross_i": i, "trough_i": tk,
                            "loss_pct": r2((tv / hi - 1) * 100), "days_to_trough": tk - hk})
            elif tv / hi - 1 < eps[-1]["loss_pct"] / 100:
                eps[-1].update({"trough": cal[tk], "trough_i": tk, "loss_pct": r2((tv / hi - 1) * 100), "days_to_trough": tk - eps[-1]["peak_i"]})
            i = max(k, i + 1)
            # skip ahead so one slide is one episode
            while i < n and i < tk + gap // 3:
                i += 1
            continue
        i += 1
    return eps


def fwd_loss(idx, i, h):
    """Worst fall from day i within the next h days (fraction, <= 0)."""
    if idx[i] is None:
        return None
    xs = [v for v in idx[i + 1:i + 1 + h] if v is not None]
    if len(xs) < h * 0.6:
        return None
    return min(xs) / idx[i] - 1 if min(xs) < idx[i] else 0.0


def evaluate(cal, sig, idx, eps, start, end, drop=0.06, h=None, lead=None):
    """How a daily on/off warning did in [start, end): days on, the chance of a `drop` fall within h days when on vs
    on any day, unwinds caught (warning on within `lead` days before the high, up to the day the drop was crossed),
    warning spells and how many were followed by an unwind within h days."""
    h = h or HORIZON
    lead = lead or LEAD
    on_days = all_days = on_hit = all_hit = 0
    for i, s in enumerate(cal):
        if not (start <= s < end) or idx[i] is None or sig[i] is None:
            continue
        fl = fwd_loss(idx, i, h)
        if fl is None:
            continue
        hit = fl <= -drop
        all_days += 1
        all_hit += hit
        if sig[i]:
            on_days += 1
            on_hit += hit
    caught, missed, leads = [], [], []
    for e in eps:
        if not (start <= e["peak"] < end):
            continue
        a, b = max(0, e["cross_i"] - lead), e["cross_i"]
        first = next((k for k in range(a, b + 1) if sig[k]), None)
        if first is not None:
            caught.append(e["peak"])
            leads.append(e["cross_i"] - first)
        else:
            missed.append(e["peak"])
    spells, k = [], 0
    while k < len(cal):
        if sig[k] and start <= cal[k] < end:
            j = k
            while j + 1 < len(cal) and (sig[j + 1] or any(sig[j + 1:j + 11])):
                j += 1
                if j - k > 400:
                    break
            spells.append((k, j))
            k = j + 1
        else:
            k += 1
    good = 0
    for a, b in spells:
        if any(a - 5 <= e["peak_i"] <= b + h or a <= e["cross_i"] <= b + h for e in eps):
            good += 1
    base = all_hit / all_days if all_days else None
    prec = on_hit / on_days if on_days else None
    # the bar to beat: on a day picked at random, how often was the warning on at some point in the `lead` days before it
    seen = near = 0
    last_on = -10 ** 9
    for k, s in enumerate(cal):
        if sig[k]:
            last_on = k
        if start <= s < end and sig[k] is not None:
            seen += 1
            near += (k - last_on) <= lead
    chance = near / seen if seen else None
    return {"days": all_days, "on_days": on_days, "on_share_pct": r2(100 * on_days / all_days, 1) if all_days else None,
            "fall_odds_when_on_pct": r2(100 * prec, 1) if prec is not None else None,
            "fall_odds_any_day_pct": r2(100 * base, 1) if base is not None else None,
            "lift": r2(prec / base, 2) if prec is not None and base else None,
            "unwinds": len(caught) + len(missed), "caught": len(caught), "missed": len(missed),
            "caught_pct": r2(100 * len(caught) / (len(caught) + len(missed)), 0) if caught or missed else None,
            "caught_by_chance_pct": r2(100 * chance, 0) if chance is not None else None,
            "caught_list": caught, "missed_list": missed,
            "median_lead_days": sorted(leads)[len(leads) // 2] if leads else None,
            "warnings": len(spells), "warnings_followed": good, "false_alarms": len(spells) - good}


def trigger_lifts(cal, ranks, idx, start, end, drop=0.06, h=None, hi=80.0):
    h = h or HORIZON
    """For each trigger: the chance of a `drop` fall within h days when its rank is >= hi vs on any day."""
    out = {}
    base_n = base_hit = 0
    fl_cache = {}
    for i, s in enumerate(cal):
        if start <= s < end:
            fl = fwd_loss(idx, i, h)
            if fl is not None:
                fl_cache[i] = fl <= -drop
    base_n = len(fl_cache)
    base_hit = sum(fl_cache.values())
    base = base_hit / base_n if base_n else None
    for k, rk in ranks.items():
        n = hit = 0
        for i, f in fl_cache.items():
            if rk[i] is not None and rk[i] >= hi:
                n += 1
                hit += f
        p = hit / n if n else None
        out[k] = {"days_high": n, "fall_odds_pct": r2(100 * p, 1) if p is not None else None,
                  "lift": r2(p / base, 2) if p is not None and base else None}
    return out, (r2(100 * base, 1) if base is not None else None)


def fit_weights(lifts, min_days=150):
    """Weights from the training years only: a trigger counts in proportion to how much it raised the odds of an unwind
    (lift above 1); one that did not help gets no weight. Setup triggers are kept at a floor so crowding is never ignored."""
    w = {}
    for k in TRIGGER_IDS:
        L = lifts.get(k) or {}
        lift, nd = L.get("lift"), L.get("days_high") or 0
        w[k] = max(0.0, (lift or 0) - 1.0) if nd >= min_days else 0.0
    if sum(w.values()) <= 0:
        w = {k: 1.0 for k in TRIGGER_IDS}
    s = sum(w.values())
    return {k: round(v / s, 4) for k, v in w.items()}


def pick_threshold(cal, g, idx, eps, start, end, drop=0.06, h=None):
    """The warning line chosen on the training years: the level (60..85) with the best balance of unwinds caught and
    odds lifted, while the warning is on no more than a quarter of the days."""
    best = None
    for t in range(60, 86, 5):
        sig = [(v is not None and v >= t) if v is not None else None for v in g]
        ev = evaluate(cal, sig, idx, eps, start, end, drop, h)
        if not ev["on_days"] or ev["on_share_pct"] is None or ev["on_share_pct"] > 25:
            continue
        rec = ev["caught"] / ev["unwinds"] if ev["unwinds"] else 0
        score = max(0.0, rec - (ev["caught_by_chance_pct"] or 0) / 100.0) * (ev["lift"] or 0)
        if best is None or score > best[0]:
            best = (score, t, ev)
    return best[1] if best else 70


# ------------------------------------------------------------------------------------------------ liquidity read
LIQ_PARTS = [
    ("trend", "Carry basket three-month return", "Carry positions are making money and growing."),
    ("funder_weak", "Yen and franc weakening", "The funding currencies falling over three months: borrowed money is being sold to buy other markets."),
    ("adding_shorts", "Speculators adding yen and franc shorts", "Large speculators' net short yen and franc futures growing over three months."),
    ("calm", "Low carry volatility", "Calm markets let traders lever the trade up."),
]


def liquidity(cal, idx, rets, funder_level, cot_short):
    """-100 (carry draining liquidity from markets) .. +100 (carry adding liquidity), from ranked parts."""
    raw = {
        "trend": series_change(idx, 63),
        "funder_weak": [(-c) if c is not None else None for c in series_change(funder_level, 63)],
        "adding_shorts": series_change(cot_short, 63, "diff"),
        "calm": [(-v) if v is not None else None for v in rolling_vol(rets, 63)],
    }
    rk = {k: trailing_rank(v) for k, v in raw.items()}
    score = []
    for i in range(len(cal)):
        xs = [rk[k][i] for k in raw if rk[k][i] is not None]
        score.append(r2((sum(xs) / len(xs) - 50) * 2, 1) if len(xs) >= 3 else None)
    return score, raw, rk


def liq_state(v):
    if v is None:
        return None
    return "ADDING" if v >= 20 else ("DRAINING" if v <= -20 else "NEUTRAL")


def market_test(cal, liq, gauge_on, markets, h_list=(21, 63)):
    """What markets did after each liquidity state and after unwind warnings (since 1996, every day counted)."""
    out = []
    for name, lvl in markets:
        row = {"market": name, "by_state": {}, "warning": {}}
        for st in ("ADDING", "NEUTRAL", "DRAINING", "ALL"):
            row["by_state"][st] = {}
            for h in h_list:
                xs = []
                for i in range(len(cal)):
                    if cal[i] < FIRST_TEST or lvl[i] is None or i + h >= len(cal) or lvl[i + h] is None:
                        continue
                    s = liq_state(liq[i])
                    if s is None or (st != "ALL" and s != st):
                        continue
                    xs.append(lvl[i + h] / lvl[i] - 1)
                row["by_state"][st][str(h)] = summary(xs)
        for lab, cond in (("on", True), ("off", False)):
            row["warning"][lab] = {}
            for h in h_list:
                xs = [lvl[i + h] / lvl[i] - 1 for i in range(len(cal)) if cal[i] >= FIRST_TEST and gauge_on[i] is not None
                      and gauge_on[i] == cond and lvl[i] is not None and i + h < len(cal) and lvl[i + h] is not None]
                row["warning"][lab][str(h)] = summary(xs)
        out.append(row)
    return out


def summary(xs):
    if not xs:
        return {"n": 0}
    s = sorted(xs)
    return {"n": len(xs), "avg_pct": r2(100 * sum(xs) / len(xs)), "median_pct": r2(100 * s[len(s) // 2]),
            "up_pct": r2(100 * sum(1 for x in xs if x > 0) / len(xs), 1), "worst_pct": r2(100 * s[0]),
            "fall5_pct": r2(100 * sum(1 for x in xs if x <= -0.05) / len(xs), 1)}


# ------------------------------------------------------------------------------------------------ grids for the page
def month_grid(cal, idx):
    """{year: [12 monthly returns %]} from the last value of each month."""
    last = {}
    for s, v in zip(cal, idx):
        if v is not None:
            last[s[:7]] = v
    keys = sorted(last)
    out = {}
    for a, b in zip(keys, keys[1:]):
        y, m = int(b[:4]), int(b[5:7])
        out.setdefault(str(y), [None] * 12)[m - 1] = r2(100 * (last[b] / last[a] - 1))
    return out


def weekly(cal, cols, every=5):
    """Every fifth business day plus the last day, for the long charts."""
    keep = list(range(0, len(cal), every))
    if keep and keep[-1] != len(cal) - 1:
        keep.append(len(cal) - 1)
    return {"dates": [cal[i] for i in keep], "cols": {k: [r2(v[i], 3) if isinstance(v[i], float) else v[i] for i in keep] for k, v in cols.items()}}


def state_of(carry, r1m, r3m, dd, vol_ratio):
    """A pair's state in words a trader would use."""
    if carry is None:
        return None
    if r1m is not None and dd is not None and (r1m <= -0.04 or dd <= -0.08):
        return "UNWINDING"
    if carry <= 0:
        return "NO CARRY"
    if r3m is not None and r3m > 0 and (vol_ratio is None or vol_ratio < 1.3):
        return "BUILDING"
    if r1m is not None and r1m < 0:
        return "UNDER PRESSURE"
    return "HOLDING"


# ------------------------------------------------------------------------------------------------ known episodes
EPISODES = {
    "1997-07": "Asian currency crisis", "1997-10": "Asian crisis reaches Korea and Hong Kong",
    "1998-08": "Russia default", "1998-10": "LTCM and the yen's October 1998 surge",
    "2000-04": "Dot-com top", "2001-09": "September 11", "2004-04": "Fed signals hikes",
    "2006-05": "May 2006 emerging markets sell-off", "2007-02": "China and subprime scare (Feb 2007)",
    "2007-07": "Subprime crisis, quant funds and the August 2007 unwind", "2007-08": "Subprime crisis, the August 2007 unwind",
    "2008-01": "Bear Stearns run-up", "2008-03": "Bear Stearns", "2008-08": "Lehman and the 2008 crash",
    "2008-09": "Lehman and the 2008 crash", "2008-10": "Lehman and the 2008 crash", "2009-02": "Bank crisis low",
    "2010-04": "Euro crisis and the flash crash", "2010-05": "Euro crisis and the flash crash",
    "2011-07": "US downgrade and euro crisis", "2011-08": "US downgrade and euro crisis",
    "2011-09": "US downgrade and euro crisis", "2013-05": "Taper tantrum", "2013-06": "Taper tantrum",
    "2014-12": "Oil collapse and the Swiss franc shock", "2015-01": "Swiss franc shock",
    "2015-08": "China devaluation", "2015-12": "Oil and China, early 2016", "2016-01": "Oil and China, early 2016",
    "2016-06": "Brexit vote", "2018-02": "Volatility blow-up (Feb 2018)", "2018-10": "Fed tightening sell-off (Q4 2018)",
    "2018-12": "Fed tightening sell-off (Q4 2018)", "2019-08": "Trade war (Aug 2019)", "2020-02": "Covid crash",
    "2020-03": "Covid crash", "2022-09": "UK gilt crisis and strong dollar", "2023-03": "US regional banks",
    "2024-07": "Yen carry unwind (BOJ hike, August 2024)", "2024-08": "Yen carry unwind (BOJ hike, August 2024)",
    "2025-04": "US tariff shock (April 2025)",
}


def episode_name(peak, trough):
    for k in (peak[:7], trough[:7]):
        if k in EPISODES:
            return EPISODES[k]
    return None


# ------------------------------------------------------------------------------------------------ assembly
def fx_levels(cal, fx):
    lv = {c: align(p, cal, max_gap_days=7) for c, p in fx.items()}
    lv["USD"] = [1.0] * len(cal)
    return lv


def rate_lines(cal, rates):
    return {c: align(monthly_effective(p), cal, max_gap_days=130) for c, p in rates.items()}


def cot_lines(cal, cot):
    """{ccy: net % of open interest per day} (positions as of Tuesday, known Friday)."""
    out = {}
    for c, rows in cot.items():
        pts = [(d, 100.0 * n / oi) for d, n, oi in rows if oi]
        out[c] = align(pts, cal, max_gap_days=17, lag_days=3)
    return out


def g10_choice(rate, lv, i, n=3, exclude=("JPY", "CHF", "USD", "EUR")):
    pool = [c for c in G10 if c not in exclude]
    return top_by_rate(rate, pool, i, n, lambda c, k: lv.get(c) is not None and lv[c][k] is not None)


def em_choice(rate, lv, i, n=4):
    pool = [c for c in EM if c in rate]
    return top_by_rate(rate, pool, i, n, lambda c, k: lv.get(c) is not None and lv[c][k] is not None)


def avg_rate(rate, members, i):
    xs = [rate[c][i] for c in members if c in rate and rate[c][i] is not None]
    return sum(xs) / len(xs) if xs else None


def build_all(fx, rates, cot, stress, markets, start="1995-01-02", end=None, today=None):
    """Everything the page draws, from the raw inputs. markets = [(name, [(date, close)])], S&P 500 first."""
    last_fx = max((p[-1][0] for p in fx.values() if p), default=start)
    end = end or last_fx
    cal = business_days(start, end)
    n = len(cal)
    lv = fx_levels(cal, fx)
    rate = rate_lines(cal, rates)
    for c in list(lv):
        if c not in rate:
            rate[c] = [None] * n
    dlog = {c: log_changes(v) for c, v in lv.items()}
    cot_d = cot_lines(cal, cot)

    # ---- baskets
    bask = {}
    yr, ym = basket_returns(cal, dlog, rate, lambda i: (g10_choice(rate, lv, i), ["JPY"]))
    bask["yen"] = (yr, ym)
    bask["franc"] = basket_returns(cal, dlog, rate, lambda i: (g10_choice(rate, lv, i), ["CHF"]))
    bask["g10"] = basket_returns(cal, dlog, rate, lambda i: (
        top_by_rate(rate, G10, i, 3, lambda c, k: lv[c][k] is not None),
        list(reversed(sorted([c for c in G10 if rate[c][i] is not None and lv[c][i] is not None], key=lambda c: rate[c][i])))[-3:]))
    bask["em"] = basket_returns(cal, dlog, rate, lambda i: (em_choice(rate, lv, i), []))
    bask["usdjpy"] = basket_returns(cal, dlog, rate, lambda i: (["USD"], ["JPY"]))
    idx = {k: index_of(v[0]) for k, v in bask.items()}
    yen = idx["yen"]
    yen_r = bask["yen"][0]

    # ---- inputs to the triggers
    jpy_level = lv.get("JPY") or [None] * n
    chf_level = lv.get("CHF") or [None] * n
    funder = [None if a is None or b is None else math.exp(0.7 * math.log(a) + 0.3 * math.log(b)) for a, b in zip(jpy_level, chf_level)]
    jp = cot_d.get("JPY") or [None] * n
    ch = cot_d.get("CHF") or [None] * n
    hy_c = [c for c in ("AUD", "NZD", "MXN", "BRL", "ZAR") if c in cot_d]
    cot_short = []
    for i in range(n):
        f = [x for x in ((-jp[i]) if jp[i] is not None else None, (-ch[i]) if ch[i] is not None else None) if x is not None]
        t = [cot_d[c][i] for c in hy_c if cot_d[c][i] is not None]
        parts = []
        if f:
            parts.append(((-jp[i]) * 0.7 + (-ch[i]) * 0.3) if jp[i] is not None and ch[i] is not None else f[0])
        if t:
            parts.append(sum(t) / len(t))
        cot_short.append(sum(parts) / len(parts) if parts else None)
    members = bask["yen"][1]
    gap = []
    for i in range(n):
        a = avg_rate(rate, members[i][0], i)
        b = rate["JPY"][i] if "JPY" in rate else None
        gap.append(a - b if a is not None and b is not None else None)
    s = {k: align(v, cal, max_gap_days=10) for k, v in stress.items() if v}
    jp2y = s.get("jp2y") or [rate["JPY"][i] for i in range(n)]
    vix = s.get("vix") or [None] * n
    hy = s.get("credit") or [None] * n
    us2y = s.get("us2y") or [None] * n
    spx_line = None
    for name, p in markets:
        if name == "S&P 500" and p:
            spx_line = align(p, cal, max_gap_days=7)
    raw, ranks = build_triggers(cal, yen, yen_r, cot_short, gap, jp2y, jpy_level, vix, hy, us2y, spx_line)

    # ---- unwinds and the tested gauge
    eps = find_unwinds(cal, yen, drop=UNWIND_DROP)
    for e in eps:
        e["name"] = episode_name(e["peak"], e["trough"])
    lifts_train, base_train = trigger_lifts(cal, ranks, yen, FIRST_TEST, SPLIT, UNWIND_DROP)
    lifts_test, base_test = trigger_lifts(cal, ranks, yen, SPLIT, "2999", UNWIND_DROP)
    weights = fit_weights(lifts_train)
    g = [gauge(ranks, weights, i) for i in range(n)]
    thr = pick_threshold(cal, g, yen, eps, FIRST_TEST, SPLIT, UNWIND_DROP)
    sig = [None if v is None else v >= thr for v in g]
    ev_train = evaluate(cal, sig, yen, eps, FIRST_TEST, SPLIT, UNWIND_DROP)
    ev_test = evaluate(cal, sig, yen, eps, SPLIT, "2999", UNWIND_DROP)
    ev_all = evaluate(cal, sig, yen, eps, FIRST_TEST, "2999", UNWIND_DROP)
    for e in eps:
        a = max(0, e["cross_i"] - LEAD)
        gs = [(g[k], k) for k in range(a, e["cross_i"] + 1) if g[k] is not None]
        e["gauge_max_before"] = r2(max(gs)[0], 0) if gs else None
        first = next((k for k in range(a, e["cross_i"] + 1) if sig[k]), None)
        e["warned"] = first is not None
        e["warned_days_before_drop"] = (e["cross_i"] - first) if first is not None else None
        e["warned_on"] = cal[first] if first is not None else None

    # ---- liquidity
    liq, liq_raw, liq_rk = liquidity(cal, yen, yen_r, funder, cot_short)
    mk = [(name, align(p, cal, max_gap_days=7)) for name, p in markets if p]
    mtest = market_test(cal, liq, sig, mk)

    # ---- the latest day with a value
    i = n - 1
    while i > 0 and (yen[i] is None or g[i] is None):
        i -= 1
    now = {"date": cal[i], "gauge": r2(g[i], 0), "threshold": thr, "warning": bool(sig[i]),
           "level": level_of(g[i], thr), "gauge_1w": r2(g[max(0, i - 5)], 0), "gauge_1m": r2(g[max(0, i - 21)], 0),
           "gauge_1y": r2(g[max(0, i - DAYS)], 0),
           "liquidity": liq[i], "liquidity_state": liq_state(liq[i]), "liquidity_1m": liq[max(0, i - 21)],
           "liquidity_3m": liq[max(0, i - 63)], "liquidity_1y": liq[max(0, i - DAYS)],
           "yen_basket": {"members": list(members[i][0]), "gap_pct": r2(gap[i]),
                          "r1m_pct": pct(change(yen, i, 21)), "r3m_pct": pct(change(yen, i, 63)), "r1y_pct": pct(change(yen, i, DAYS)),
                          "dd63_pct": pct(drawdown(yen[max(0, i - 63):i + 1], 63)[-1])}}
    trig_now = []
    for k, name, means, fam in TRIGGERS:
        trig_now.append({"id": k, "name": name, "means": means, "family": fam, "rank": r2(ranks[k][i], 0),
                         "raw": r2(raw[k][i], 4), "text": trigger_text(k, raw[k][i]), "weight": weights.get(k),
                         "rank_1m": r2(ranks[k][max(0, i - 21)], 0), "train": lifts_train.get(k), "test": lifts_test.get(k)})
    trig_now.sort(key=lambda t: -(t["rank"] or -1))
    liq_parts = [{"id": k, "name": nm, "means": mean, "rank": r2(liq_rk[k][i], 0)} for k, nm, mean in LIQ_PARTS]

    pairs = pair_grid(cal, i, lv, dlog, rate, cot_d)
    regions = region_rows(pairs)
    baskets = []
    for k, name, desc in BASKETS:
        x = idx[k]
        v = rolling_vol(bask[k][0], 63)
        mem = bask[k][1][i]
        cr = avg_rate(rate, mem[0], i)
        fr = avg_rate(rate, mem[1], i) if mem[1] else rate["USD"][i]
        baskets.append({"id": k, "name": name, "desc": desc, "longs": list(mem[0]), "shorts": list(mem[1]) or ["USD"],
                        "carry_pct": r2(cr - fr) if cr is not None and fr is not None else None,
                        "vol_pct": r2(100 * v[i]) if v[i] is not None else None,
                        "r1m_pct": pct(change(x, i, 21)), "r3m_pct": pct(change(x, i, 63)), "r1y_pct": pct(change(x, i, DAYS)),
                        "dd_pct": pct(drawdown(x[max(0, i - 252):i + 1], 252)[-1]) if x[i] is not None else None,
                        "first": next((cal[k2] for k2 in range(n) if x[k2] is not None), None),
                        "months": month_grid(cal, x)})
    hist_cols = {"yen": yen, "gauge": g, "liq": liq, "em": idx["em"], "g10": idx["g10"], "usdjpy": idx["usdjpy"],
                 "yen_yoy": [pct(c) for c in series_change(yen, DAYS)], "liq_yoy": series_change(liq, DAYS, "diff"),
                 "cot": cot_short, "gap": gap}
    week = weekly(cal, hist_cols)
    strip = trigger_strip(cal, ranks, g, i, 52)
    eps_out = [{k: e[k] for k in ("peak", "cross", "trough", "loss_pct", "days_to_trough", "name", "gauge_max_before", "warned",
                                   "warned_on", "warned_days_before_drop")} for e in eps if e["peak"] >= FIRST_TEST]
    return {
        "now": now, "triggers": trig_now, "liquidity_parts": liq_parts, "pairs": pairs, "regions": regions,
        "baskets": baskets, "episodes": eps_out, "market_test": mtest,
        "test": {"unwind_drop_pct": round(UNWIND_DROP * 100), "horizon_days": HORIZON, "lead_days": LEAD, "threshold": thr,
                 "weights": weights, "train": dict(ev_train, years="1996-2010", base=base_train),
                 "test": dict(ev_test, years="2011-%s" % cal[i][:4], base=base_test), "all": ev_all},
        "history": week, "strip": strip,
    }


UNWIND_DROP = 0.06
HORIZON = 21   # the warning is tested on a 6% fall within the next month
LEAD = 21      # an unwind counts as warned when the warning was on in the month before the 6% line was crossed


def pct(v):
    return r2(100 * v) if v is not None else None


def level_of(g, thr):
    if g is None:
        return None
    if g >= thr:
        return "HIGH"
    if g >= thr - 15:
        return "ELEVATED"
    if g >= 40:
        return "NORMAL"
    return "LOW"


def trigger_text(k, v):
    if v is None:
        return "no data"
    if k == "crowd":
        return "speculators %s, %.1f%% of open interest" % ("leaning into carry" if v > 0 else "not leaning into carry", abs(v))
    if k == "gap_shrink":
        return "rate gap %s %.2f points in 3 months" % ("narrowed" if v > 0 else "widened", abs(v))
    if k == "usjp":
        return "US-Japan 2-year gap %s %.2f points in 3 months" % ("narrowed" if v > 0 else "widened", abs(v))
    if k == "boj":
        return "Japan 2-year yield %+.2f points in 6 months" % v
    if k == "yen_up":
        return "yen %+.1f%% vs the dollar in 3 months" % (100 * v)
    if k == "vol_up":
        return "1-month volatility %.2fx the 6-month" % v
    if k == "vix_up":
        return "VIX %+.1f points in a month" % v
    if k == "credit":
        return "Baa spread %+.2f points in a month" % v
    if k == "spx":
        return "S&P 500 %.1f%% %s its 200-day average" % (abs(100 * v), "below" if v > 0 else "above")
    if k == "break":
        return "carry basket %+.1f%% in a month" % (-100 * v)
    return str(r2(v, 3))


def pair_grid(cal, i, lv, dlog, rate, cot_d):
    out = []
    for f in FUNDERS:
        for t in TARGETS:
            if t == f or t not in lv or lv[t][i] is None or f not in lv or lv[f][i] is None:
                continue
            ex = [pair_excess(dlog, rate, t, f, k) for k in range(max(1, i - 1300), i + 1)]
            ret = [math.exp(v) - 1 if v is not None else None for v in ex]
            x = index_of(ret)
            j = len(x) - 1
            vv = rolling_vol(ret, 63)
            carry = rate[t][i] - rate[f][i] if rate[t][i] is not None and rate[f][i] is not None else None
            cv = None
            if carry is not None and vv[j]:
                cv = carry / 100 / vv[j]
            # carry/vol rank over the last five years (monthly points)
            cvs = []
            off = i - j
            for k in range(63, j, 21):
                kk = off + k
                if rate[t][kk] is not None and rate[f][kk] is not None and vv[k]:
                    cvs.append((rate[t][kk] - rate[f][kk]) / 100 / vv[k])
            rk = r2(100 * sum(1 for c in cvs if c < cv) / len(cvs), 0) if cv is not None and len(cvs) >= 24 else None
            r1m, r3m, r1y = change(x, j, 21), change(x, j, 63), change(x, j, DAYS)
            dd = drawdown(x[max(0, j - 63):], 63)[-1]
            v21 = rolling_vol(ret, 21)[j]
            st = state_of(carry, r1m, r3m, dd, (v21 / vv[j]) if v21 and vv[j] else None)
            ct = cot_d.get(t, [None] * (i + 1))[i] if t in cot_d else None
            cf = cot_d.get(f, [None] * (i + 1))[i] if f in cot_d else None
            spot = lv[t][i] / lv[f][i]
            out.append({"pair": "%s/%s" % (t, f), "target": t, "funder": f, "name": CCY[t][1], "region": CCY[t][4] if t != "USD" else "usd",
                        "group": CCY[t][3], "carry_pct": r2(carry), "vol_pct": r2(100 * vv[j]) if vv[j] else None,
                        "carry_vol": r2(cv, 2), "carry_vol_rank": rk, "r1m_pct": pct(r1m), "r3m_pct": pct(r3m), "r1y_pct": pct(r1y),
                        "dd_pct": pct(dd), "state": st, "spec_target_pct": r2(ct, 1), "spec_funder_pct": r2(cf, 1),
                        "spot": r2(spot, 6 if spot < 1 else 4),
                        "months": [pct(x[min(j, k + 21)] / x[k] - 1) if x[k] and x[min(j, k + 21)] else None
                                   for k in range(max(0, j - 21 * 24), j, 21)][-24:]})
    return out


def region_rows(pairs):
    out = []
    for rid, label, ccys in REGIONS:
        for f in FUNDERS:
            rows = [p for p in pairs if p["funder"] == f and p["target"] in ccys]
            if not rows:
                continue
            def avg(k):
                xs = [p[k] for p in rows if p[k] is not None]
                return r2(sum(xs) / len(xs)) if xs else None
            states = {}
            for p in rows:
                states[p["state"]] = states.get(p["state"], 0) + 1
            out.append({"region": rid, "label": label, "funder": f, "n": len(rows), "carry_pct": avg("carry_pct"),
                        "carry_vol": avg("carry_vol"), "r1m_pct": avg("r1m_pct"), "r3m_pct": avg("r3m_pct"), "r1y_pct": avg("r1y_pct"),
                        "states": states, "state": max(states.items(), key=lambda kv: kv[1])[0] if states else None})
    return out


def trigger_strip(cal, ranks, g, i, weeks):
    idxs = list(range(max(0, i - 5 * (weeks - 1)), i + 1, 5))
    if idxs[-1] != i:
        idxs.append(i)
    return {"dates": [cal[k] for k in idxs], "gauge": [r2(g[k], 0) for k in idxs],
            "rows": {k: [r2(ranks[k][j], 0) for j in idxs] for k in TRIGGER_IDS}}


def despike(pts, jump=0.2):
    """Drop single bad prints: a day that jumps more than `jump` (log) and comes straight back."""
    if len(pts) < 3:
        return pts
    keep = [pts[0]]
    for k in range(1, len(pts) - 1):
        a, b, c = keep[-1][1], pts[k][1], pts[k + 1][1]
        if a > 0 and b > 0 and c > 0 and abs(math.log(b / a)) > jump and abs(math.log(c / a)) < jump / 4:
            continue
        keep.append(pts[k])
    keep.append(pts[-1])
    return keep
