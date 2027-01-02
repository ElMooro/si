"""Alarm board: four blocks that flash when they signal trouble, each said in plain words against past crises.

Khalid, 2026-12-13: "On the side bar you should also add US treasury Auction that analyze the daily treasury Auctions and if
it signals stress it should start flashing and explain why it flagged it against historical financial crisis. Also you should
add liquidity ... treasury held outright ... fed balance sheet ... ice boa semiworst ... fails to deliver and fails to receive.
Also ... black swan ... start flashing when you see early signs ... Add stress: fails to deliver and fails to receive, ice boa
semiworst, ciss sovereign stress for different countries from ecb". Later the same day: "in stress add btpbund".

Pure functions only (no I/O); lambda_function.py reads the inputs and writes the documents.

Every measure is read against its own record (point in time: each day is ranked only against the days before it, so the
history shows what the board would have said then). Bands, the same names as the crisis score:
  rank 85+ WATCH, 92+ ELEVATED, 97+ STRESSED, 99.5+ CRISIS (rank = share of its own past it is worse than).
"""
from bisect import bisect_left, bisect_right, insort
from datetime import date, timedelta

BANDS = (("CALM", 0.0), ("WATCH", 85.0), ("ELEVATED", 92.0), ("STRESSED", 97.0), ("CRISIS", 99.5))
BAND_NAMES = tuple(b for b, _ in BANDS)
MIN_HISTORY = 60           # observations before a rank counts ...
MIN_YEARS = 3              # ... and at least three years of record
PAD_DAYS = 30              # a weekly or monthly print can land after an episode's last day

# The plumbing gauges' episode list (gauge_math.EPISODES), the same windows on every block.
EPISODES = (
    ("ltcm1998", "LTCM and the Russian default", "1998-08-17", "1998-10-15"),
    ("sep2001", "September 11", "2001-09-11", "2001-09-21"),
    ("aug2007", "August 2007 funding freeze", "2007-08-06", "2007-08-17"),
    ("bear2008", "Bear Stearns", "2008-03-10", "2008-03-20"),
    ("lehman2008", "Lehman and the money-fund run", "2008-09-15", "2008-10-10"),
    ("aug2011", "US downgrade and the euro crisis", "2011-08-04", "2011-08-12"),
    ("taper2013", "Taper tantrum", "2013-05-22", "2013-06-25"),
    ("repo2019", "September 2019 repo spike", "2019-09-16", "2019-09-20"),
    ("mar2020", "March 2020 dash for cash", "2020-03-09", "2020-03-27"),
    ("gilt2022", "UK gilt crisis", "2022-09-23", "2022-10-14"),
    ("mar2023", "March 2023 bank failures", "2023-03-09", "2023-03-24"),
    ("aug2024", "August 2024 yen carry unwind", "2024-08-02", "2024-08-08"),
    ("apr2025", "April 2025 tariff shock", "2025-04-03", "2025-04-11"),
)
EPISODE_NAMES = {e[0]: e[1] for e in EPISODES}
# Shown first when a sentence names past crises (the ones people remember).
HEADLINE_EPISODES = ("lehman2008", "mar2020", "gilt2022", "mar2023", "repo2019", "aug2011")
SHORT = {"ltcm1998": "LTCM 1998", "sep2001": "Sep 2001", "aug2007": "Aug 2007", "bear2008": "Bear Stearns 2008",
         "lehman2008": "Lehman 2008", "aug2011": "Aug 2011", "taper2013": "taper 2013", "repo2019": "repo spike 2019",
         "mar2020": "March 2020", "gilt2022": "gilt crisis 2022", "mar2023": "bank failures 2023",
         "aug2024": "yen unwind 2024", "apr2025": "tariff shock 2025"}


def iso(d):
    return d if isinstance(d, str) else d.isoformat()


def ordinal(s):
    return date.fromisoformat(str(s)[:10]).toordinal()


def band_of(rank):
    if rank is None:
        return None
    out = BANDS[0][0]
    for name, at in BANDS:
        if rank >= at:
            out = name
    return out


def level_of(band):
    return BAND_NAMES.index(band) if band in BAND_NAMES else 0


def clean(rows):
    """[(date, value)] sorted, numbers only, one value per date (the last)."""
    out = {}
    for row in rows or []:
        try:
            d, v = str(row[0])[:10], float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
        if v == v and abs(v) != float("inf"):
            out[d] = v
    return sorted(out.items())


def stress_values(rows, direction):
    """Flip so that higher always means more stress."""
    return [(d, (-v if direction == "lower" else v)) for d, v in rows]


def point_in_time_ranks(rows):
    """For each (date, x): the share of earlier values below x, as 0-100 (None until MIN_HISTORY earlier values)."""
    seen, out = [], []
    start = ordinal(rows[0][0]) if rows else 0
    for d, x in rows:
        if len(seen) >= MIN_HISTORY and ordinal(d) - start >= 365 * MIN_YEARS:
            lo, hi = bisect_left(seen, x), bisect_right(seen, x)
            out.append((d, 100.0 * (lo + 0.5 * (hi - lo)) / len(seen)))
        else:
            out.append((d, None))
        insort(seen, x)
    return out


def change(rows, lag_days, pct=True):
    """Change over lag_days (calendar), the value on or before d - lag_days as the base."""
    if not rows:
        return []
    ds = [ordinal(d) for d, _ in rows]
    out = []
    for i, (d, v) in enumerate(rows):
        j = bisect_right(ds, ds[i] - lag_days) - 1
        if j < 0 or ds[i] - ds[j] > lag_days + 21:
            continue
        b = rows[j][1]
        if pct:
            if b and b > 0:
                out.append((d, 100.0 * (v / b - 1.0)))
        else:
            out.append((d, v - b))
    return out


def drawdown(rows, window_days=365):
    """How far below its high of the last window_days, in percent (0 at a new high)."""
    out, ds = [], [ordinal(d) for d, _ in rows]
    from collections import deque
    q = deque()  # indices with decreasing values
    for i, (d, v) in enumerate(rows):
        while q and rows[q[-1]][1] <= v:
            q.pop()
        q.append(i)
        while q and ds[q[0]] < ds[i] - window_days:
            q.popleft()
        hi = rows[q[0]][1]
        if hi > 0:
            out.append((d, 100.0 * (1.0 - v / hi)))
    return out


def value_on(rows, d, max_gap=10):
    """The value on or before date d (within max_gap days)."""
    if not rows:
        return None
    ds = [r[0] for r in rows]
    i = bisect_right(ds, iso(d)) - 1
    if i < 0 or ordinal(iso(d)) - ordinal(ds[i]) > max_gap:
        return None
    return rows[i][1]


def combine(a, b, fn, max_gap=10):
    """fn(x, y) on the dates of a, y read on or before each date of b."""
    out = []
    bd = [r[0] for r in b]
    for d, x in a:
        i = bisect_right(bd, d) - 1
        if i < 0 or ordinal(d) - ordinal(bd[i]) > max_gap:
            continue
        y = fn(x, b[i][1])
        if y is not None:
            out.append((d, y))
    return out


def episode_peaks(raw, stress, ranks):
    """For every episode the record covers: the worst raw value inside its window (plus PAD_DAYS) and its rank then."""
    out = {}
    if not raw:
        return out
    first = raw[0][0]
    for eid, _name, start, end in EPISODES:
        if start < first:
            continue
        stop = iso(date.fromisoformat(end) + timedelta(days=PAD_DAYS))
        best = None
        for (d, v), (_, s), (_, r) in zip(raw, stress, ranks):
            if start <= d <= stop and (best is None or s > best[1]):
                best = (d, s, v, r)
        if best:
            out[eid] = {"date": best[0], "value": best[2], "rank": None if best[3] is None else round(best[3], 1)}
    return out


def fmt(v, unit, places):
    if v is None:
        return "?"
    s = ("{:,.%df}" % places).format(v)
    if unit == "%":
        return s + "%"
    if unit == "pp":
        return ("+" if v > 0 else "") + s + " pts"
    if unit == "%chg":
        return ("+" if v > 0 else "") + s + "%"
    if unit == "bp":
        return ("+" if v > 0 else "") + s + " bp" if places == 0 else s + " bp"
    if unit == "$bn":
        return "$" + s + "B"
    return s


def month_name(d):
    dt = date.fromisoformat(d[:10])
    return dt.strftime("%b %Y")


def past_crises_text(peaks, unit, places, limit=3):
    """'30.1% in Lehman 2008 (Nov 2008), 19.9% in March 2020, 16.9% in gilt crisis 2022'."""
    picks = [e for e in HEADLINE_EPISODES if e in peaks][:limit]
    return ", ".join("%s in %s" % (fmt(peaks[e]["value"], unit, places), SHORT[e]) for e in picks)


def nearest_episode(rank_now, peaks):
    """The past crisis whose rank at its worst was closest to today's (only crises worse than calm count)."""
    best = None
    for eid, p in peaks.items():
        if p.get("rank") is None:
            continue
        gap = abs(p["rank"] - rank_now)
        if best is None or gap < best[1]:
            best = (eid, gap)
    return best[0] if best else None


def measure(mid, name, raw, unit, direction="higher", places=2, what="", source="", stress_rows=None, weekly=False):
    """One measure: latest value, its rank against its own record, band, worst ever, the past crises, a sentence."""
    raw = clean(raw)
    if len(raw) < MIN_HISTORY + 20:
        return None
    stress = stress_rows if stress_rows is not None else stress_values(raw, direction)
    ranks = point_in_time_ranks([(d, s) for d, s in stress])
    d_now, v_now = raw[-1]
    r_now = ranks[-1][1]
    band = band_of(r_now)
    worst = max(zip(raw, stress), key=lambda z: z[1][1])
    peaks = episode_peaks(raw, stress, ranks)
    since = raw[0][0][:4]
    side = "worse" if direction == "either" else ("higher" if direction == "higher" else "lower")
    what_now = "%s %s" % (name, fmt(v_now, unit, places))
    sentence = "%s: %s than %d%% of readings since %s" % (what_now, "worse" if direction == "lower" else side, round(r_now or 0), since)
    past = past_crises_text(peaks, unit, places)
    if past:
        sentence += "; it read %s" % past
    sentence += "."
    near = nearest_episode(r_now or 0, peaks) if band and band != "CALM" else None
    return {
        "id": mid, "name": name, "unit": unit, "places": places, "direction": direction, "what": what, "source": source,
        "date": d_now, "value": round(v_now, 4), "rank": None if r_now is None else round(r_now, 1),
        "band": band, "level": level_of(band), "since": raw[0][0],
        "worst": {"date": worst[0][0], "value": round(worst[0][1], 4)},
        "episodes": peaks, "like": near, "like_name": EPISODE_NAMES.get(near) if near else None,
        "why": sentence, "_ranks": ranks,
    }


PLUMBING_LEVEL = {"normal": 0, "elevated": 2, "high": 3, "extreme": 4}


def from_plumbing(gauge, mid=None):
    """A plumbing gauge (data/plumbing-gauges.json) as a board measure; its own levels and episodes are kept."""
    if not isinstance(gauge, dict) or not isinstance(gauge.get("now"), dict):
        return None
    now = gauge["now"]
    lvl = PLUMBING_LEVEL.get(str(now.get("level") or "").lower(), 0)
    band = BAND_NAMES[lvl]
    unit = gauge.get("unit") or ""
    places = gauge.get("places") if isinstance(gauge.get("places"), int) else 2
    peaks = {}
    for eid, p in (gauge.get("episodes") or {}).items():
        if eid in EPISODE_NAMES and isinstance(p, dict) and p.get("value") is not None:
            peaks[eid] = {"date": p.get("date"), "value": p.get("value"), "rank": None, "level": p.get("level")}
    u = "%" if unit == "%" else ("bp" if unit == "bp" else "")
    name = gauge.get("short") or gauge.get("name") or gauge.get("id")
    rec = now.get("record_rank")
    sentence = "%s %s: %s on the plumbing desk's own test%s" % (
        name, fmt(now.get("value"), u, places), str(now.get("level") or "normal"),
        "" if rec is None else ", higher than %d%% of its record" % round(rec) if gauge.get("stress") != "lower" else ", rank %d of its record" % round(rec))
    past = past_crises_text(peaks, u, places)
    if past:
        sentence += "; it read %s" % past
    sentence += "."
    rec_v = (gauge.get("record") or {})
    return {
        "id": mid or "pg_" + str(gauge.get("id")), "name": name, "unit": u, "places": places, "direction": gauge.get("stress") or "higher",
        "what": gauge.get("what") or "", "source": "Plumbing gauges: " + str(gauge.get("publisher") or ""),
        "date": now.get("date"), "value": now.get("value"), "rank": rec, "band": band, "level": lvl, "since": gauge.get("first"),
        "worst": {"date": rec_v.get("date"), "value": rec_v.get("value")} if rec_v else None,
        "episodes": peaks, "like": None, "like_name": None, "why": sentence, "_ranks": None, "href": "/plumbing.html",
    }


def weekly_dates(start, end):
    """Fridays from start to end."""
    d = date.fromisoformat(start)
    d += timedelta(days=(4 - d.weekday()) % 7)
    out, stop = [], date.fromisoformat(end)
    while d <= stop:
        out.append(d.isoformat())
        d += timedelta(days=7)
    return out


def weekly_ranks(m, weeks, max_gap=45):
    rows = [(d, r) for d, r in (m.get("_ranks") or []) if r is not None]
    return [value_on(rows, w, max_gap) for w in weeks]


def block(bid, title, measures, href, note=""):
    """A block's band is its most stressed measure's; its score (for the history line) is the mean of its two highest ranks."""
    ms = [m for m in measures if m]
    if not ms:
        return {"id": bid, "title": title, "band": None, "level": 0, "measures": [], "why": ["No inputs could be read."], "href": href}
    ms.sort(key=lambda m: (-(m["level"] or 0), -(m["rank"] if m["rank"] is not None else -1)))
    lvl = max(m["level"] or 0 for m in ms)
    hot = [m for m in ms if (m["level"] or 0) > 0]
    ranks = sorted([m["rank"] for m in ms if m["rank"] is not None], reverse=True)
    score = round(sum(ranks[:2]) / len(ranks[:2]), 1) if ranks else None
    if hot:
        why = ["%d of %d parts flag%s stress." % (len(hot), len(ms), "s" if len(hot) == 1 else "")] + [m["why"] for m in hot[:3]]
    else:
        top = ms[0]["why"].rstrip(".")
        why = ["None of the %d parts flags stress; the most stressed is %s." % (len(ms), top[0].lower() + top[1:])]
    like = next((m["like"] for m in hot if m.get("like")), None)
    if like:
        why.append("Closest past crisis on the flagged parts: %s." % EPISODE_NAMES[like])
    if note:
        why.append(note)
    return {"id": bid, "title": title, "band": BAND_NAMES[lvl], "level": lvl, "score": score, "flagged": len(hot), "parts": len(ms),
            "like": like, "like_name": EPISODE_NAMES.get(like) if like else None, "why": why, "measures": ms, "href": href}


def public_measure(m):
    return {k: v for k, v in m.items() if not k.startswith("_")}


# ---------------------------------------------------------------- auctions

TENOR_YEARS = (("30", 30), ("20", 20), ("10", 10), ("7", 7), ("5", 5), ("3", 3), ("2", 2))


def tenor_of(term):
    """'29-Year 11-Month' -> 30, '10-Year' -> 10, '2-Year' -> 2 (coupons only)."""
    t = str(term or "")
    if "Year" not in t:
        return None
    try:
        y = int(t.split("-Year")[0].strip())
    except ValueError:
        return None
    if "Month" in t:
        y += 1
    for _k, v in TENOR_YEARS:
        if y == v:
            return v
    return None


def _f(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def auction_rows(full_rows):
    """Nominal coupon auctions since 1996 with bid-to-cover, dealer and indirect shares, high minus median yield."""
    out = []
    for r in full_rows:
        if not isinstance(r, dict):
            continue
        st = str(r.get("security_type") or "")
        if st not in ("Note", "Bond"):
            continue
        if str(r.get("inflation_index_security") or "").lower() in ("yes", "y", "true") or str(r.get("floating_rate") or "").lower() in ("yes", "y", "true"):
            continue
        ten = tenor_of(r.get("original_security_term") or r.get("security_term"))
        d = str(r.get("auction_date") or "")[:10]
        btc = _f(r.get("bid_to_cover_ratio"))
        if not ten or not d or btc is None or btc <= 0:
            continue
        pd, di, ind = (_f(r.get(k)) for k in ("primary_dealer_accepted", "direct_bidder_accepted", "indirect_bidder_accepted"))
        tot = (pd or 0) + (di or 0) + (ind or 0) if None not in (pd, di, ind) else None
        hy, my = _f(r.get("high_yield")), _f(r.get("median_yield"))
        out.append({"d": d, "tenor": ten, "btc": btc,
                    "pd": 100.0 * pd / tot if tot else None, "ind": 100.0 * ind / tot if tot else None,
                    "spread": (hy - my) * 100.0 if hy is not None and my is not None and 0 <= (hy - my) * 100 <= 50 else None})
    out.sort(key=lambda x: x["d"])
    return out


def auction_weakness(rows, lookback=12, need=6):
    """Each auction's demand against the 12 before it of the same tenor, as one number (higher = weaker demand):
    the average of -z(bid-to-cover), +z(dealer share), -z(indirect share), +z(high minus median yield)."""
    by, out = {}, []
    for a in rows:
        past = by.setdefault(a["tenor"], [])
        parts = []
        for key, sign in (("btc", -1), ("pd", 1), ("ind", -1), ("spread", 1)):
            vals = [p[key] for p in past[-lookback:] if p[key] is not None]
            if a[key] is None or len(vals) < need:
                continue
            mu = sum(vals) / len(vals)
            sd = (sum((v - mu) ** 2 for v in vals) / (len(vals) - 1)) ** 0.5
            if sd > 1e-9:
                parts.append(max(-4.0, min(4.0, sign * (a[key] - mu) / sd)))
        if parts:
            out.append({**a, "weak": sum(parts) / len(parts), "n_parts": len(parts)})
        past.append(a)
    return out


def auction_index(scored, window_days=42, need=2):
    """Daily index: the average weakness of coupon auctions in the last six weeks (on each auction day)."""
    out, ds = [], [ordinal(a["d"]) for a in scored]
    for i, a in enumerate(scored):
        j = bisect_left(ds, ds[i] - window_days)
        win = scored[j:i + 1]
        if len(win) >= need:
            out.append((a["d"], sum(w["weak"] for w in win) / len(win)))
    # one value per day
    return clean(out)


# ---------------------------------------------------------------- black swan

def reinversion(rows, lookback_days=540, recent_days=365):
    """Yield curve (10y minus 3m) back above zero after an inversion: the classic last step before past recessions.
    Returns daily (date, 0/1/2): 1 when it re-steepened above zero within the last year after an inversion of at least
    a quarter point, 2 when it is also more than a point steeper than its low."""
    out, ds = [], [ordinal(d) for d, _ in rows]
    for i, (d, v) in enumerate(rows):
        j = bisect_left(ds, ds[i] - lookback_days)
        win = rows[j:i + 1]
        lo = min(x for _, x in win)
        if v > 0 and lo <= -0.25:
            # when did it last cross above zero?
            k = i
            while k > j and rows[k - 1][1] > 0:
                k -= 1
            if ds[i] - ds[k] <= recent_days:
                out.append((d, 2 if v - lo > 1.0 else 1))
                continue
        out.append((d, 0))
    return out


def sign_count_history(signs, weeks):
    """Weekly count of signs at WATCH or worse (only signs with a history)."""
    cols = []
    for s in signs:
        if s.get("_weekly") is not None:
            cols.append(s["_weekly"])
    counts = []
    for i in range(len(weeks)):
        vals = [c[i] for c in cols if c[i] is not None]
        counts.append(sum(1 for v in vals if v >= 1) if vals else None)
    return counts


def before_crises(weeks, counts, lead_days=120):
    """For every episode: the most signs at WATCH or worse in the four months before it began."""
    out = {}
    for eid, _n, start, _e in EPISODES:
        s = ordinal(start)
        vals = [c for w, c in zip(weeks, counts) if c is not None and s - lead_days <= ordinal(w) <= s]
        if vals:
            out[eid] = max(vals)
    return out


def follow_rate(weeks, counts, at_least, horizon_days=180):
    """Of the weeks with at least `at_least` signs on, how many had a listed crisis begin within six months."""
    starts = [ordinal(e[2]) for e in EPISODES]
    hits = total = 0
    for w, c in zip(weeks, counts):
        if c is None or c < at_least:
            continue
        o = ordinal(w)
        if o > date.today().toordinal() - horizon_days:
            continue
        total += 1
        if any(o <= s <= o + horizon_days for s in starts):
            hits += 1
    return {"weeks": total, "followed": hits, "share": round(100.0 * hits / total, 1) if total else None}


# ---------------------------------------------------------------- banks borrowing from the Fed
# Khalid, 2026-12-14: "Total Borrowing of Depository institutions form the federal Reserve going exponentially has always
# signal a financial crisis ... make sure you monitor that for stress."
# The weekly read is every loan on the Fed's books (H.4.1 WLCFLL: discount window, BTFP, PDCF and the other credit
# facilities) plus Term Auction Credit while it ran (TERAUCT, Dec 2007 to Apr 2010), in $ billions.
# A rise counts as exponential only when it is both fast and big: the 13-week multiple (with $5 billion added to both
# ends, so a move from $40 million to $120 million is not a "tripling") and the dollar rise must both clear the bar.
LEND_FLOOR = 5.0           # $bn added to both ends of the multiple
LEND_WEEKS = 13
LEND_RULES = (             # band, multiple at least, rise in $bn at least
    ("CRISIS", 8.0, 50.0),
    ("STRESSED", 4.0, 25.0),
    ("ELEVATED", 2.0, 10.0),
    ("WATCH", 1.5, 5.0),
)
LEND_BIG = (               # a huge dollar rise on top of an already large book: Lehman added $435bn on top of $285bn
    ("CRISIS", 1.5, 200.0),
    ("STRESSED", 1.5, 100.0),
)
LEND_RANK = {"WATCH": 88.0, "ELEVATED": 94.0, "STRESSED": 98.0, "CRISIS": 99.8}


def fed_lending(loans, taf=None):
    """Weekly Fed lending in $ billions: loans (millions) plus Term Auction Credit (millions) on the same Wednesday."""
    loans = clean(loans)
    tafd = {d: v for d, v in clean(taf or [])}
    return [(d, (v + tafd.get(d, 0.0)) / 1000.0) for d, v in loans]


def lending_band(mult, rise):
    for band, m_at, r_at in LEND_RULES:
        if mult >= m_at and rise >= r_at:
            for b2, m2, r2 in LEND_BIG:
                if level_of(b2) > level_of(band) and mult >= m2 and rise >= r2:
                    return b2
            return band
    return "CALM"


def lending_rise(rows, weeks=LEND_WEEKS):
    """[(date, multiple, rise_bn, level_bn, band, score)]: the 13-week rise of Fed lending, banded by LEND_RULES.
    score sits on the board's rank scale so it lines up with the other parts (CALM stays under 85)."""
    out = []
    for i in range(weeks, len(rows)):
        d, now = rows[i]
        before = rows[i - weeks][1]
        mult = (now + LEND_FLOOR) / (before + LEND_FLOOR)
        rise = now - before
        band = lending_band(mult, rise)
        if band == "CALM":
            frac = min(max((mult - 1.0) / 0.5, 0.0), max(rise / 5.0, 0.0), 1.0)
            score = round(84.0 * frac, 1)
        else:
            score = LEND_RANK[band]
        out.append((d, mult, rise, now, band, score))
    return out


def lending_measure(rows):
    """The exponential-rise part for the board: banded by LEND_RULES rather than by rank."""
    rr = lending_rise(rows)
    if len(rr) < MIN_HISTORY:
        return None
    d, mult, rise, now, band, score = rr[-1]
    raw = [(x[0], round(x[1], 3)) for x in rr]
    sc = [(x[0], x[5]) for x in rr]
    peaks = episode_peaks(raw, sc, sc)
    for eid, p in peaks.items():
        x = next(y for y in rr if y[0] == p["date"])
        p.update({"rise_bn": round(x[2], 1), "level_bn": round(x[3], 1), "band": x[4]})
    worst = max(rr, key=lambda x: (x[5], x[1]))
    hot = [SHORT[e] for e in ("aug2007", "bear2008", "lehman2008", "mar2020", "mar2023") if e in peaks and peaks[e]["band"] != "CALM"]
    quiet = [SHORT[e] for e in ("repo2019",) if e in peaks and peaks[e]["band"] == "CALM"]
    sentence = ("Banks' borrowing from the Fed: $%.1f billion, %s%.1f billion in 13 weeks (%.1fx)" % (now, "+" if rise >= 0 else "-", abs(rise), mult))
    sentence += "; %s" % ("an exponential rise" if band in ("ELEVATED", "STRESSED", "CRISIS") else ("rising fast" if band == "WATCH" else "no exponential rise"))
    if hot:
        sentence += ". It shot up like this in %s" % ", ".join(hot)
    if quiet:
        sentence += " (not in the %s, which stayed in repo)" % quiet[0]
    sentence += "."
    near = nearest_episode(score, {e: p for e, p in peaks.items() if p["band"] != "CALM"}) if band != "CALM" else None
    return {
        "id": "fed_lending_rise", "name": "Banks' borrowing from the Fed, 13-week rise", "unit": "x", "places": 1, "direction": "higher",
        "what": "Every loan on the Fed's books (discount window, the 2023 bank term funding program, the 2008 lending programs and term "
                "auction credit) and how fast it grew over 13 weeks. It went exponential in 2007-08, March 2020 and March 2023. "
                "Flags only a rise that is both fast and big: WATCH 1.5x and $5 billion, ELEVATED 2x and $10 billion, STRESSED 4x and "
                "$25 billion, CRISIS 8x and $50 billion; a rise of $100 billion (STRESSED) or $200 billion (CRISIS) at 1.5x or more also counts.",
        "source": "Federal Reserve H.4.1 (FRED WLCFLL loans, TERAUCT term auction credit), weekly since 2002",
        "date": d, "value": round(mult, 3), "rise_bn": round(rise, 2), "level_bn": round(now, 2),
        "rank": score, "band": band, "level": level_of(band), "since": rr[0][0],
        "worst": {"date": worst[0], "value": round(worst[1], 3), "level_bn": round(worst[3], 1)},
        "episodes": peaks, "like": near, "like_name": EPISODE_NAMES.get(near) if near else None,
        "why": sentence, "_ranks": sc, "rule": [{"band": b, "multiple": m, "rise_bn": r} for b, m, r in LEND_RULES + LEND_BIG],
    }
