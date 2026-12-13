"""co_core -- what kinds of stocks did over the next 1 month, 3 months and 1 year after months that looked like today.

Khalid, 2026-12-13: "When i pull a stock In watch it should identify what type of stock it is: blue stock, leaders etc
and also add historical return for that stock. And how much did that stock return already and how much return is
possible left. Also how did that stock category in the current conditions macro, liquidity risk , etc and whether
hostory anc current conditions favors the holding of this stock or not and based on historical pattern how.much
would.be the expected return, 1m onth, 1 quarter, 1 year"

Method (pure maths on monthly data, no network):
  1. Conditions. Every month since 1990 gets seven yes/no readings, each from data known at that month:
       market trend   S&P 500 above its 10-month average
       credit         Baa company bond spread wider than 3 months earlier
       Fed money      Fed balance sheet bigger than a year earlier (monetary base before 2003)
       yield curve    10-year minus 3-month Treasury below zero
       fear           VIX averaging 25 or more
       jobs           unemployment (3-month average) 0.3 points or more above its 12-month low
       rates          10-year yield higher than 6 months earlier
  2. Similar months: the past months whose readings differ from today's on the fewest of the seven (all seven
     alike if that gives 36 or more months with a full year after them, else at most one different, else two).
  3. For every kind of stock (each read through a long-running index or fund), what came next after those months:
     median, middle half, share of times up, months and separate episodes, next to every month since 1990.
  4. A call: history favors holding when the 1-year return was up at least 65% of the time with a median above
     zero over at least 3 episodes; against when it was up less than half the time or the median was below zero.
  5. The record: the same call made every month since 2000 with only the data known then, scored against what
     happened in the following year. Shown so the call is read for what it is worth.
"""
from __future__ import annotations

import math

FEATURES = [
    ("trend", "Market trend", "S&P 500 above its 10-month average", "S&P 500 below its 10-month average"),
    ("credit", "Credit", "Company bond spreads wider than 3 months ago", "Company bond spreads narrower than 3 months ago"),
    ("fed", "Fed money", "Fed balance sheet bigger than a year ago", "Fed balance sheet smaller than a year ago"),
    ("curve", "Yield curve", "10-year yield under the 3-month bill (inverted)", "10-year yield above the 3-month bill"),
    ("fear", "Fear", "VIX averaging 25 or more", "VIX under 25"),
    ("jobs", "Jobs", "Unemployment rising off its low", "Unemployment near its low"),
    ("rates", "Rates", "10-year yield higher than 6 months ago", "10-year yield lower than 6 months ago"),
]
HORIZONS = (("1m", 1), ("3m", 3), ("12m", 12))
START = "1990-01"
MIN_SIMILAR = 36            # months with a full year after them
RECORD_FROM = "2000-01"
FAVOR_HIT, FAVOR_EPISODES = 0.65, 3


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def to_monthly(pairs, how="avg"):
    acc = {}
    for p in pairs or []:
        if not p or len(p) < 2:
            continue
        m, v = str(p[0])[:7], p[1]
        if isinstance(v, str):
            try:
                v = float(v)
            except ValueError:
                continue
        if len(m) != 7 or m[4] != "-" or not is_num(v):
            continue
        acc.setdefault(m, []).append(v)
    f = {"avg": lambda xs: sum(xs) / len(xs), "last": lambda xs: xs[-1]}[how]
    return {m: f(xs) for m, xs in sorted(acc.items())}


def month_add(m, k):
    y, mo = int(m[:4]), int(m[5:7]) - 1 + k
    y += mo // 12
    return "%04d-%02d" % (y, mo % 12 + 1)


def months_between(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = month_add(m, 1)
    return out


def _back(s, m, k):
    return s.get(month_add(m, -k))


def features_at(m, d):
    """The seven readings for month m from the monthly series in d (dicts YYYY-MM -> value). None where unknown."""
    spx, baa, walcl, base = d.get("spx", {}), d.get("baa", {}), d.get("walcl", {}), d.get("base", {})
    out = {}
    px = spx.get(m)
    win = [spx.get(month_add(m, -k)) for k in range(10)]
    out["trend"] = (px > sum(win) / 10) if all(is_num(x) for x in win) else None
    a, b = baa.get(m), _back(baa, m, 3)
    out["credit"] = (a > b) if is_num(a) and is_num(b) else None
    a, b = walcl.get(m), _back(walcl, m, 12)
    if not (is_num(a) and is_num(b)):
        a, b = base.get(m), _back(base, m, 12)
    out["fed"] = (a > b) if is_num(a) and is_num(b) else None
    c = d.get("curve", {}).get(m)
    out["curve"] = (c < 0) if is_num(c) else None
    v = d.get("vix", {}).get(m)
    out["fear"] = (v >= 25) if is_num(v) else None
    u = d.get("unrate", {})
    last3 = [u.get(month_add(m, -k)) for k in range(3)]
    last12 = [u.get(month_add(m, -k)) for k in range(12)]
    if all(is_num(x) for x in last3) and sum(is_num(x) for x in last12) >= 10:
        out["jobs"] = (sum(last3) / 3 - min(x for x in last12 if is_num(x))) >= 0.3
    else:
        out["jobs"] = None
    a, b = d.get("gs10", {}).get(m), _back(d.get("gs10", {}), m, 6)
    out["rates"] = (a > b) if is_num(a) and is_num(b) else None
    return out


def condition_table(d, start=START):
    """{month: readings} for every month since start that has all seven readings."""
    last = max(d.get("spx") or {"0000-00": 0})
    out = {}
    for m in months_between(start, last):
        f = features_at(m, d)
        if all(v is not None for v in f.values()):
            out[m] = f
    return out


def distance(a, b):
    return sum(1 for k, *_ in FEATURES if a[k] != b[k])


def similar_months(table, today, pool, need=MIN_SIMILAR, full=None):
    """Months in pool whose readings are closest to today's. full: months with a full year after them (counted
    against need). Returns (months, threshold)."""
    full = pool if full is None else full
    for thr in (0, 1, 2):
        xs = [m for m in pool if distance(table[m], today) <= thr]
        if sum(1 for m in xs if m in full) >= need:
            return xs, thr
    return [m for m in pool if distance(table[m], today) <= 2], 2


def episodes(months, gap=3):
    """Runs of months, split where more than `gap` months separate them. Returns [[first, last], ...]."""
    out = []
    for m in sorted(months):
        if out and m <= month_add(out[-1][1], gap):
            out[-1][1] = m
        else:
            out.append([m, m])
    return out


def fwd(px, m, h):
    a, b = px.get(m), px.get(month_add(m, h))
    return (b / a - 1) * 100 if is_num(a) and is_num(b) and a > 0 else None


def quantile(xs, q):
    if not xs:
        return None
    s = sorted(xs)
    i = (len(s) - 1) * q
    lo, hi = int(math.floor(i)), int(math.ceil(i))
    return s[lo] + (s[hi] - s[lo]) * (i - lo)


def stats(vals, months=None):
    vals = [v for v in vals if is_num(v)]
    if not vals:
        return {"n": 0}
    out = {"n": len(vals), "median": quantile(vals, 0.5), "mean": sum(vals) / len(vals), "p25": quantile(vals, 0.25),
           "p75": quantile(vals, 0.75), "up": sum(1 for v in vals if v > 0) / len(vals)}
    if months is not None:
        out["episodes"] = len(episodes(months))
    return out


def call(st):
    """FAVORS / AGAINST / MIXED / TOO_FEW from the 1-year stats over similar months."""
    if not st or st.get("n", 0) < 12 or st.get("episodes", 0) < FAVOR_EPISODES:
        return "TOO_FEW"
    if st["up"] >= FAVOR_HIT and st["median"] > 0:
        return "FAVORS"
    if st["up"] < 0.5 or st["median"] < 0:
        return "AGAINST"
    return "MIXED"


def horizon_stats(px, months, last_month):
    """{h: stats} over the given months, using only windows that end on or before last_month."""
    out = {}
    for key, h in HORIZONS:
        ok = [m for m in months if month_add(m, h) <= last_month and m in px]
        vals = [fwd(px, m, h) for m in ok]
        keep = [m for m, v in zip(ok, vals) if is_num(v)]
        out[key] = stats(vals, keep)
    return out


def runs(px, drop=0.20):
    """Bull runs on monthly closes: from a low after a fall of `drop` or more to the peak before the next such fall.
    Returns {"done": [{"from","to","gain_pct","months"}], "now": {"from","gain_pct","months","off_peak_pct"}}."""
    ms = sorted(m for m in px if is_num(px[m]) and px[m] > 0)
    if len(ms) < 24:
        return None
    done = []
    trough_m, peak_m = ms[0], ms[0]
    state = "up"
    low_m = ms[0]
    for m in ms[1:]:
        p = px[m]
        if state == "up":
            if p > px[peak_m]:
                peak_m = m
            elif p <= px[peak_m] * (1 - drop):
                done.append({"from": trough_m, "to": peak_m, "gain_pct": (px[peak_m] / px[trough_m] - 1) * 100,
                             "months": len(months_between(trough_m, peak_m)) - 1})
                state, low_m = "down", m
        else:
            if p < px[low_m]:
                low_m = m
            elif p >= px[low_m] * (1 + drop):
                state, trough_m, peak_m = "up", low_m, m
    first_full = done[1:] if done and done[0]["from"] == ms[0] else done     # the first run starts mid-way: drop it
    last = ms[-1]
    if state == "up":
        now = {"from": trough_m, "gain_pct": (px[last] / px[trough_m] - 1) * 100,
               "months": len(months_between(trough_m, last)) - 1, "off_peak_pct": (px[last] / px[peak_m] - 1) * 100,
               "falling": False}
    else:
        now = {"from": low_m, "gain_pct": (px[last] / px[low_m] - 1) * 100, "months": len(months_between(low_m, last)) - 1,
               "off_peak_pct": (px[last] / px[peak_m] - 1) * 100, "falling": True}
    gains = [r["gain_pct"] for r in first_full]
    lens = [r["months"] for r in first_full]
    typical = {"n": len(gains), "median_gain_pct": quantile(gains, 0.5), "median_months": quantile(lens, 0.5),
               "p75_gain_pct": quantile(gains, 0.75)} if gains else {"n": 0}
    room = None
    if gains and not now["falling"] and typical["median_gain_pct"] is not None:
        # what is left if this run ends up the size of a typical past run (median) or a bigger-than-usual one (p75)
        room = {"to_median_pct": (1 + typical["median_gain_pct"] / 100) / (1 + now["gain_pct"] / 100) * 100 - 100,
                "to_p75_pct": (1 + typical["p75_gain_pct"] / 100) / (1 + now["gain_pct"] / 100) * 100 - 100,
                "share_of_runs_bigger": sum(1 for g in gains if g > now["gain_pct"]) / len(gains)}
    return {"done": first_full, "now": now, "typical": typical, "room": room, "drop_pct": drop * 100}


def record(px, table, last_month, start=RECORD_FROM):
    """Walk forward: each month since start, make the 1-year call from the months known then (a month counts once
    its following year is over) and score it. Returns counts and how each call turned out."""
    ms = sorted(table)
    res = {"FAVORS": [], "AGAINST": [], "MIXED": [], "TOO_FEW": []}
    every = []
    for t in ms:
        if t < start or month_add(t, 12) > last_month or t not in px:
            continue
        known = [m for m in ms if month_add(m, 12) <= t and m in px]
        if len(known) < 60:
            continue
        sim, _ = similar_months(table, table[t], known, need=24)
        vals = [fwd(px, m, 12) for m in sim]
        keep = [m for m, v in zip(sim, vals) if is_num(v)]
        c = call(stats(vals, keep))
        actual = fwd(px, t, 12)
        if is_num(actual):
            res[c].append(actual)
            every.append(actual)
    if not every:
        return None

    def part(xs, want_up):
        if not xs:
            return {"n": 0}
        right = sum(1 for v in xs if (v > 0) == want_up)
        return {"n": len(xs), "right": right / len(xs), "avg_next_year_pct": sum(xs) / len(xs)}
    return {"from": start, "months": len(every), "base_up": sum(1 for v in every if v > 0) / len(every),
            "base_avg_pct": sum(every) / len(every), "favors": part(res["FAVORS"], True),
            "against": part(res["AGAINST"], False), "mixed": {"n": len(res["MIXED"])},
            "too_few": {"n": len(res["TOO_FEW"])}}


def basket(series_list):
    """Equal-weight monthly index from member price series (each {month: price}); starts at 100 where 2+ members
    exist, or 1 where only one does."""
    ms = sorted(set().union(*[set(s) for s in series_list])) if series_list else []
    idx, out = None, {}
    prev = None
    for m in ms:
        if prev is None:
            prev = m
            continue
        rets = [s[m] / s[prev] - 1 for s in series_list if is_num(s.get(m)) and is_num(s.get(prev)) and s[prev] > 0]
        if rets:
            idx = (idx or 100.0) * (1 + sum(rets) / len(rets))
            if len(out) == 0:
                out[prev] = 100.0
            out[m] = idx
        prev = m
    return out


def splice(primary, backup):
    """Use primary where it exists and backup (scaled to meet it) before primary starts."""
    if not primary:
        return dict(backup or {})
    if not backup:
        return dict(primary)
    first = min(primary)
    if first not in backup or not backup[first]:
        return dict(primary)
    k = primary[first] / backup[first]
    out = {m: v * k for m, v in backup.items() if m < first}
    out.update(primary)
    return out


def describe(today):
    return [{"id": k, "label": lab, "on": bool(today[k]), "text": yes if today[k] else no} for k, lab, yes, no in FEATURES]
