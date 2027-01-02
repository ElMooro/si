"""sw_core -- the S&P 500 Watch screens, pure maths on daily bars (no network, no AWS).

Khalid, 2026-12-13: "Also in watch you should add big stock in sp500 that are dumping for the day, week, month, the ones
at the bottom, the ones at their tops. With the highest candles size and the lowest candles size, the ones with the
tightest Bollinger band. And the ones stretch wayy pass their bollinger band. The ones forming double bottom or about to
form a double bottom. The ones forming a double top or about to form a double top" and "Also the ones who almost are
hitting a ceiling and the ones who almost have a floor underneath them (they wont drop regardless of how bad things are)".

Every measure is read from the stock's own daily bars (open, high, low, close, volume), oldest first.
"""
from __future__ import annotations

import math
from statistics import mean, pstdev

SWING_W = 5             # a swing high/low is the extreme of +/- 5 sessions
PEAK_TOL = 0.03         # two tops or bottoms within 3% are "the same level" (1.0.3: was 4%)
VALLEY_MIN = 0.08       # at least an 8% move between them (1.0.3: was 6%)
SEP_MIN, SEP_MAX = 15, 120
RECENT = 60             # kept for callers
SECOND_MAX = 30         # the second top/bottom inside the last 30 sessions
BREAK_MAX = 10          # a confirmed pattern counts while the break is at most 10 sessions old
PAST_MAX = 0.05         # ...and price is no more than 5% past the middle line
FORM_MAX = 15           # a pattern still forming: second top/bottom inside the last 15 sessions
ABOUT_GAP, ABOUT_DEPTH = 0.03, 0.08   # about to form: within 3% of the first one after a move of 8% or more
JUMP_MAX = 0.60         # a one-day move over 60% in a big S&P 500 stock means broken bars (a split not adjusted)
LEVEL_TOL = 0.025       # touches of a ceiling/floor within 2.5% of each other
LOOKBACK = 252          # one year of sessions


def pct(a, b):
    return None if a is None or b in (None, 0) else (a / b - 1.0) * 100.0


def ret(closes, n):
    return pct(closes[-1], closes[-1 - n]) if len(closes) > n else None


def swings(closes, w=SWING_W):
    highs, lows = [], []
    for i in range(w, len(closes) - w):
        win = closes[i - w:i + w + 1]
        c = closes[i]
        if c == max(win) and win.index(c) == w:
            highs.append(i)
        elif c == min(win) and win.index(c) == w:
            lows.append(i)
    return highs, lows


def bollinger(closes, n=20, k=2.0):
    """Today's band: mid, upper, lower, width as % of mid, z (sigmas from mid), and width's rank in its own past year."""
    if len(closes) < n + 1:
        return None
    widths = []
    for t in range(max(n - 1, len(closes) - LOOKBACK), len(closes)):
        win = closes[t - n + 1:t + 1]
        m, s = mean(win), pstdev(win)
        widths.append(2 * k * s / m * 100.0 if m else None)
    win = closes[-n:]
    m, s = mean(win), pstdev(win)
    if not m or s is None:
        return None
    w = 2 * k * s / m * 100.0
    past = [x for x in widths if x is not None]
    rank = sum(1 for x in past if x < w) / len(past) * 100.0 if past else None
    z = (closes[-1] - m) / s if s else 0.0
    return {"mid": m, "upper": m + k * s, "lower": m - k * s, "width_pct": w, "width_rank": rank, "z": z,
            "beyond": (closes[-1] - (m + k * s)) / s if z > k else (closes[-1] - (m - k * s)) / s if z < -k else 0.0}


def atr(bars, n=20):
    trs = []
    for i in range(max(1, len(bars) - n - 1), len(bars) - 1):     # the n sessions before today
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return mean(trs) if trs else None


def candle(bars):
    """Today's candle against the stock's usual range: size = today's high-low over the 20-day average true range."""
    b, prev = bars[-1], bars[-2]
    a = atr(bars)
    rng = b["h"] - b["l"]
    body = b["c"] - b["o"]
    return {"size": rng / a if a else None, "range_pct": rng / prev["c"] * 100.0 if prev["c"] else None,
            "body_pct": body / b["o"] * 100.0 if b["o"] else None, "dir": "up" if body > 0 else "down" if body < 0 else "flat"}


def year_range(bars):
    win = bars[-LOOKBACK:]
    hi = max(b["h"] for b in win)
    lo = min(b["l"] for b in win)
    c = bars[-1]["c"]
    return {"hi": hi, "lo": lo, "off_hi": pct(c, hi), "above_lo": pct(c, lo),
            "pos": (c - lo) / (hi - lo) * 100.0 if hi > lo else None}


def _quality(a, b, depth):
    return round(100 * (0.55 * max(0.0, 1 - abs(b - a) / a / PEAK_TOL) + 0.45 * min(1.0, depth / 0.18)))


def double_pattern(closes, kind):
    """kind 'bottom' or 'top'. Returns the best recent one: CONFIRMED (the middle line broken), FORMED (second
    bottom/top in, line not broken) or ABOUT (first one in, a real move away, price now heading back to it)."""
    n = len(closes)
    highs, lows = swings(closes)
    ext, mids = (lows, highs) if kind == "bottom" else (highs, lows)
    sgn = 1 if kind == "bottom" else -1
    best = None
    for a in range(len(ext)):
        for b in range(a + 1, len(ext)):
            i1, i2 = ext[a], ext[b]
            if not (SEP_MIN <= i2 - i1 <= SEP_MAX) or i2 < n - SECOND_MAX:
                continue
            p1, p2 = closes[i1], closes[i2]
            if abs(p2 - p1) / p1 > PEAK_TOL:
                continue
            between = [j for j in mids if i1 < j < i2]
            if not between:
                continue
            im = max(between, key=lambda j: sgn * closes[j])
            line = closes[im]
            depth = sgn * (line - (max(p1, p2) if kind == "bottom" else min(p1, p2))) / line
            if depth < VALLEY_MIN:
                continue
            # the pattern dies if price ran through the bottoms/tops after the second one
            after = closes[i2 + 1:]
            if after and (min(after) < min(p1, p2) * (1 - PEAK_TOL) if kind == "bottom" else max(after) > max(p1, p2) * (1 + PEAK_TOL)):
                continue
            past = sgn * (closes[-1] - line) / line          # > 0: price has gone through the middle line
            broke_at = next((j for j in range(i2 + 1, n) if sgn * (closes[j] - line) > 0), None)
            if past > 0:
                # live only while the break is fresh and price hasn't already run far past the line
                if broke_at is None or n - 1 - broke_at > BREAK_MAX or past > PAST_MAX:
                    continue
                status = "CONFIRMED"
            else:
                if broke_at is not None:                    # went through the line and fell back: no longer clean
                    continue
                # forming now: the second one is recent and price has come back at least a quarter of the way
                p_second = closes[i2]
                span = sgn * (line - p_second)
                if n - 1 - i2 > FORM_MAX or span <= 0 or sgn * (closes[-1] - p_second) / span < 0.5:
                    continue
                status = "FORMED"
            q = _quality(p1, p2, depth)
            if best is None or q > best["quality"] or (q == best["quality"] and status == "CONFIRMED"):
                best = {"status": status, "first": p1, "second": p2, "line": line, "depth_pct": depth * 100, "quality": q,
                        "first_ago": n - 1 - i1, "second_ago": n - 1 - i2, "past_line_pct": past * 100,
                        "broke_ago": None if broke_at is None else n - 1 - broke_at}
    if best:
        return best
    # about to form: a first bottom/top, a real move away from it, and price now back within 4% of it and heading there
    for i1 in reversed(ext):
        if i1 < n - SEP_MAX or n - 1 - i1 < SEP_MIN:
            continue
        p1 = closes[i1]
        seg = closes[i1 + 1:]
        if not seg:
            continue
        line = max(seg) if kind == "bottom" else min(seg)
        depth = sgn * (line - p1) / p1
        if depth < VALLEY_MIN:
            continue
        il = i1 + 1 + seg.index(line)
        if il >= n - 3:                 # still moving away
            continue
        gap = sgn * (closes[-1] - p1) / p1
        heading = sgn * (closes[-1] - closes[-6]) < 0 if n > 6 else False
        broke = (min(seg) < p1 * (1 - PEAK_TOL)) if kind == "bottom" else (max(seg) > p1 * (1 + PEAK_TOL))
        if 0 <= gap <= ABOUT_GAP and depth >= ABOUT_DEPTH and heading and not broke:
            return {"status": "ABOUT", "first": p1, "second": None, "line": line, "depth_pct": depth * 100,
                    "quality": _quality(p1, closes[-1], depth), "first_ago": n - 1 - i1, "second_ago": None,
                    "to_first_pct": gap * 100}
    return None


def level(bars, kind):
    """A ceiling (kind 'ceiling') or floor ('floor'): swing highs/lows over the past year that sit within 2.5% of each
    other, touched at least 3 times and never closed through by more than 2.5%. Returns the nearest one on the right
    side of today's price: level, touches, distance."""
    closes = [b["c"] for b in bars]
    hs, ls = swings(closes[-LOOKBACK:])
    off = len(closes) - min(len(closes), LOOKBACK)
    pts = [(off + i, bars[off + i]["h"] if kind == "ceiling" else bars[off + i]["l"]) for i in (hs if kind == "ceiling" else ls)]
    c = closes[-1]
    best = None
    for _, v in pts:
        group = [p for p in pts if abs(p[1] - v) / v <= LEVEL_TOL]
        if len(group) < 3:
            continue
        lv = mean(p[1] for p in group)
        first = min(p[0] for p in group)
        tail = closes[first:]
        if kind == "ceiling":
            if c > lv * 1.003 or max(tail) > lv * (1 + LEVEL_TOL):
                continue
            dist = (lv - c) / c * 100.0
        else:
            if c < lv * 0.997 or min(tail) < lv * (1 - LEVEL_TOL):
                continue
            dist = (c - lv) / c * 100.0
        if best is None or dist < best["dist_pct"]:
            best = {"level": lv, "touches": len(group), "dist_pct": dist, "since_ago": len(closes) - 1 - first}
    return best


def down_day_capture(closes, bench, by_date_s, by_date_b, dates):
    """How the stock did on the S&P 500's bad days over the past year (SPY down 1% or more): its average move, SPY's
    average move, and the ratio. Under 0.5 means it gave up less than half of what the market lost."""
    s_moves, b_moves = [], []
    ds = dates[-LOOKBACK:]
    for i in range(1, len(ds)):
        d, p = ds[i], ds[i - 1]
        if d in by_date_b and p in by_date_b and d in by_date_s and p in by_date_s:
            bm = by_date_b[d] / by_date_b[p] - 1
            if bm <= -0.01:
                s_moves.append(by_date_s[d] / by_date_s[p] - 1)
                b_moves.append(bm)
    if len(b_moves) < 6:
        return None
    sm, bm = mean(s_moves), mean(b_moves)
    held = sum(1 for x in s_moves if x > -0.0025) / len(s_moves) * 100.0
    return {"days": len(b_moves), "stock_pct": sm * 100, "spy_pct": bm * 100, "capture": sm / bm if bm else None, "held_pct": held}


def stock_read(t, bars, bench_bars=None):
    """Every screen's numbers for one stock. bars: [{d,o,h,l,c,v}] oldest first."""
    bars = [b for b in bars if all(isinstance(b.get(k), (int, float)) and math.isfinite(b[k]) for k in ("o", "h", "l", "c")) and b["c"] > 0]
    if len(bars) < 130:
        return None
    closes = [b["c"] for b in bars]
    dates = [b["d"] for b in bars]
    recent = closes[-LOOKBACK:]
    if any(abs(recent[i] / recent[i - 1] - 1) > JUMP_MAX for i in range(1, len(recent))):
        return None                      # broken bars: left out rather than shown wrong
    out = {"t": t, "as_of": dates[-1], "px": closes[-1], "d1": ret(closes, 1), "w1": ret(closes, 5), "m1": ret(closes, 21),
           "m3": ret(closes, 63), "y1": ret(closes, 252) if len(closes) > 252 else None}
    out["range"] = year_range(bars)
    out["candle"] = candle(bars)
    out["bb"] = bollinger(closes)
    out["dbl_bottom"] = double_pattern(closes, "bottom")
    out["dbl_top"] = double_pattern(closes, "top")
    out["ceiling"] = level(bars, "ceiling")
    out["floor"] = level(bars, "floor")
    if bench_bars:
        out["down_days"] = down_day_capture(closes, None, {b["d"]: b["c"] for b in bars}, {b["d"]: b["c"] for b in bench_bars}, dates)
    out["spark"] = [round(x, 2) for x in closes[-60:]]
    return out


def _r(x, n=1):
    return None if x is None else round(x, n)


def row(s, meta, value, note):
    m = meta.get(s["t"], {})
    return {"t": s["t"], "n": m.get("n", ""), "sec": m.get("sec", ""), "cap_b": _r(m.get("cap_b"), 0), "px": _r(s["px"], 2),
            "d1": _r(s["d1"]), "w1": _r(s["w1"]), "m1": _r(s["m1"]), "value": value, "note": note}


LIST_N = 15


def _dump_note(s, k):
    other = {"d1": [("week", "w1"), ("month", "m1")], "w1": [("day", "d1"), ("month", "m1")],
             "m1": [("week", "w1"), ("3 months", "m3")]}[k]
    return ", ".join(f"{lab} {s[f]:+.1f}%" for lab, f in other if s.get(f) is not None)


def screens(reads, meta):
    """reads: stock_read outputs for the big S&P 500 members. Returns {screen_id: {title, why, rows}}."""
    R = [s for s in reads if s]
    out = {}

    def put(key, title, why, items):
        out[key] = {"title": title, "why": why, "n": len(items), "rows": items[:LIST_N]}

    for k, lab, word in (("d1", "day", "today"), ("w1", "week", "this week"), ("m1", "month", "this month")):
        xs = sorted([s for s in R if s[k] is not None and s[k] < 0], key=lambda s: s[k])
        put("dump_" + k, f"Dumping this {lab}", f"Biggest falls {word} among the largest S&P 500 stocks.",
            [row(s, meta, f"{s[k]:+.1f}%", _dump_note(s, k)) for s in xs])
    lows = sorted([s for s in R if s["range"]["above_lo"] is not None and s["range"]["above_lo"] <= 5], key=lambda s: s["range"]["above_lo"])
    put("lows", "At their lows", "Within 5% of their lowest price in a year.",
        [row(s, meta, f"{s['range']['above_lo']:.1f}% above low", f"{s['range']['off_hi']:.0f}% under its year high") for s in lows])
    highs = sorted([s for s in R if s["range"]["off_hi"] is not None and s["range"]["off_hi"] >= -2], key=lambda s: -s["range"]["off_hi"])
    put("highs", "At their highs", "Within 2% of their highest price in a year.",
        [row(s, meta, "at its high" if s["range"]["off_hi"] >= -0.25 else f"{s['range']['off_hi']:.1f}% under high",
             f"year {s['y1']:+.0f}%" if s["y1"] is not None else "") for s in highs])
    cs = [s for s in R if s["candle"]["size"] is not None]
    big = sorted(cs, key=lambda s: -s["candle"]["size"])
    put("big_candles", "Biggest candles today", "Today's high-to-low range against the stock's usual daily range (20-day average true range).",
        [row(s, meta, f"{s['candle']['size']:.1f}x usual", f"{s['candle']['dir']} candle, range {s['candle']['range_pct']:.1f}%, day {s['d1']:+.1f}%") for s in big if s["candle"]["size"] >= 1.5])
    small = sorted(cs, key=lambda s: s["candle"]["size"])
    put("small_candles", "Smallest candles today", "The quietest days: today's range is a small part of the usual one. Quiet days often come before a big move.",
        [row(s, meta, f"{s['candle']['size']:.2f}x usual", f"range {s['candle']['range_pct']:.1f}%, body {s['candle']['body_pct']:+.1f}%") for s in small if s["candle"]["size"] <= 0.6])
    bbs = [s for s in R if s["bb"] and s["bb"]["width_rank"] is not None]
    tight = sorted(bbs, key=lambda s: (s["bb"]["width_rank"], s["bb"]["width_pct"]))
    put("bb_tight", "Tightest Bollinger bands", "20-day bands squeezed narrower than almost any time in the past year. A squeeze often ends in a sharp move.",
        [row(s, meta, f"width {s['bb']['width_pct']:.1f}%", f"narrower than {100 - s['bb']['width_rank']:.0f}% of the past year") for s in tight if s["bb"]["width_rank"] <= 10])
    st = sorted([s for s in bbs if abs(s["bb"]["z"]) > 2], key=lambda s: -abs(s["bb"]["z"]))
    put("bb_stretched", "Stretched past their bands", "Closed outside the 20-day Bollinger band. Far above or below often snaps back toward the middle.",
        [row(s, meta, f"{s['bb']['z']:+.1f} sigma", ("above the upper band" if s["bb"]["z"] > 0 else "below the lower band") + f", {abs(s['bb']['beyond']):.1f} sigma past it") for s in st])
    order = {"CONFIRMED": 0, "FORMED": 1, "ABOUT": 2}
    for kind, title, why in (("bottom", "Double bottoms", "Two lows at the same level with a real rally between. Confirmed once price closes above the rally high; about to form when price is heading back to the first low."),
                             ("top", "Double tops", "Two highs at the same level with a real drop between. Confirmed once price closes under the drop's low; about to form when price is heading back up to the first high.")):
        xs = [s for s in R if s["dbl_" + kind]]
        xs.sort(key=lambda s: (order[s["dbl_" + kind]["status"]], -s["dbl_" + kind]["quality"]))
        word = {"CONFIRMED": "confirmed", "FORMED": "formed", "ABOUT": "about to form"}

        def note(p):
            if p["status"] == "ABOUT":
                return f"{p['to_first_pct']:.1f}% from the first {'low' if kind == 'bottom' else 'high'} of {p['first']:.2f}, {p['first_ago']} sessions ago"
            if p["status"] == "CONFIRMED":
                return f"went through {p['line']:.2f} {p['broke_ago']} sessions ago, now {p['past_line_pct']:.1f}% past it; move between {p['depth_pct']:.0f}%"
            return f"{-p['past_line_pct']:.1f}% to go to the line at {p['line']:.2f}; second {'low' if kind == 'bottom' else 'high'} {p['second_ago']} sessions ago"
        put("dbl_" + kind, title, why, [dict(row(s, meta, word[s["dbl_" + kind]["status"]], note(s["dbl_" + kind])), status=s["dbl_" + kind]["status"]) for s in xs])
    ce = sorted([s for s in R if s["ceiling"] and s["ceiling"]["dist_pct"] <= 3], key=lambda s: max(s["ceiling"]["dist_pct"], 0))
    put("ceiling", "Near a ceiling", "Price within 3% under a level it has failed to get through at least 3 times in the past year.",
        [row(s, meta, "at the ceiling" if s['ceiling']['dist_pct'] <= 0.2 else f"{s['ceiling']['dist_pct']:.1f}% under", f"ceiling {s['ceiling']['level']:.2f}, turned back {s['ceiling']['touches']} times") for s in ce])

    def floor_ok(s):
        f, dd = s["floor"], s.get("down_days")
        return f and f["dist_pct"] <= 6 and dd and dd["capture"] is not None and dd["capture"] <= 0.6
    fl = sorted([s for s in R if floor_ok(s)], key=lambda s: (s["down_days"]["capture"], s["floor"]["dist_pct"]))
    put("floor", "With a floor under them", "A level it has held at least 3 times in the past year, within 6% below, and it gave up little on the market's bad days.",
        [row(s, meta, "on the floor" if s['floor']['dist_pct'] <= 0.2 else f"{s['floor']['dist_pct']:.1f}% above floor",
             f"floor {s['floor']['level']:.2f} held {s['floor']['touches']} times; on SPY's {s['down_days']['days']} worst days it moved {s['down_days']['stock_pct']:+.1f}% vs {s['down_days']['spy_pct']:+.1f}%")
         for s in fl])
    return out


SCREEN_ORDER = ["dump_d1", "dump_w1", "dump_m1", "lows", "highs", "ceiling", "floor", "big_candles", "small_candles",
                "bb_tight", "bb_stretched", "dbl_bottom", "dbl_top"]
