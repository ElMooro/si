"""lessons - what the videos in Khalid's brain teach about a single chart, written as signs that can be tested (Khalid, 2027-01-01: "Now that
we have the transcripts from my youtube videos. Analyze them ... the beginning of an explosive bull market trend, accumulation, distribution,
identify tops. Identify when a trend is about to end").

430 videos were read by a free open model on GitHub's machine: 222 of them teach rules for reading a chart, 2,218 in all, mostly Wyckoff's
and Livermore's. About 150 ways of writing them down were asked of every US stock traded enough since 1998, the ones that are gone included. Each sign is
known at the close it fires on and is held against the stocks of the same day with the same swings and the same 12-month rise; it counts as
held when it points the same way, clear of chance, on 1998 to 2010 and on 2011 to today. The nine here did. What failed is named in FAILED.
No sentence of a video is in this file: the words are our own."""
from __future__ import annotations

import numpy as np

from tape import lag, low, mean, top

UP, DOWN = "up", "down"
# id: (name, side, what it says, span its record is given for)
SIGNS = {
    "run": ("Fast run to a new high", "good", "A rise of a quarter or more in three weeks, on at least double volume, that closes at a new one-year high while the S&P 500 is above its 200-day average. The videos call such a run a climax; the record says it more often goes on.", "m6"),
    "fresh": ("First new one-year high", "good", "The first close at a one-year high after half a year without one, while the S&P 500 is above its 200-day average. Livermore bought here: nobody who owns the stock sits on a loss.", "m3"),
    "rest": ("Quiet rest in an uptrend", "good", "A stock in an uptrend slips 5 to 12 percent on light volume, holds its 50-day average and turns up again, while the S&P 500 is above its 200-day average.", "m3"),
    "left": ("Left behind at its lows", "bad", "The S&P 500 makes a six-month high and this stock still sits within 3 percent of its one-year low. Wyckoff's comparison with the market, turned into a warning.", "m6"),
    "spring": ("Spring under a long base", "bad", "After a big fall and a base of about five months, price dips under the base and closes back inside. The videos call it the best place to buy. While the S&P 500 is rising it has been one of the worst.", "m3"),
    "sinks": ("New low with the market", "bad", "The S&P 500 pulls back to a two-month low inside its own uptrend, and this stock falls to a new one-year low with it. Weak hands all around.", "m6"),
    "turned": ("Lower high, lower low", "bad", "An uptrend makes a lower high and a lower low while the S&P 500 is under its 200-day average. The trend has most likely ended.", "m3"),
    "halfback": ("Half the rise gone in three days", "bad", "A stock up a fifth or more in six months gives back half of that rise within three sessions. Livermore sold on this. The first month after it is the weak part, also while the S&P 500 is above its 200-day average.", "m1"),
    "worst": ("Biggest drop of the uptrend", "bad", "The largest one-day fall in six months, on at least double volume, inside an uptrend. Livermore's abnormal reaction: the first month after it is the weak part.", "m1"),
}
TRIED = 150          # ways of writing the rules down that were asked of history, these nine among them
FAILED = [
    ("Spring in a 40-day base", "accumulation"), ("Quiet spring, loud spring", "accumulation"), ("Sign of strength: a wide bar out of the base on heavy volume", "accumulation"), ("Quiet second visit to a panic low", "accumulation"),
    ("Volume going to up days inside a base", "accumulation"), ("Higher floors inside a base", "accumulation"), ("First higher high and higher low after a big fall", "accumulation"), ("Holding up while the market drops", "accumulation"),
    ("Breakout from a base, on any volume", "start"), ("Breakout by 3 percent that holds three days", "start"), ("First time over $100", "start"), ("Four-candle reversal", "start"),
    ("Upthrust: a false break over the range", "distribution"), ("Heavy volume without progress near the high", "distribution"), ("Volume going to down days near the high", "distribution"), ("Range lost on heavy volume", "distribution"),
    ("Buying climax: record volume and a close off the high", "top"), ("Reversal bar at a new high", "top"), ("Shorter and shorter pushes to new highs", "top"), ("A rally that stops at the old high", "top"),
    ("Close under the 50-day average after a long rise", "end"), ("No new high after a normal rest", "end"),
]


def first(x, gap=20):
    """a sign that stays lit counts once, and again only after it has been dark for more than gap sessions"""
    i = np.nonzero(np.nan_to_num(x).astype(bool))[0]
    if not len(i):
        return i
    return i[np.concatenate([[True], np.diff(i) > gap])]


def market(c):
    """the S&P 500's own state on each day: above its 200-day average, at a six-month high, at a two-month low"""
    avg = mean(c, 200)
    return {"up": np.where(np.isfinite(avg), c > avg, False), "down": np.where(np.isfinite(avg), c <= avg, False), "high": np.nan_to_num(c >= lag(top(c, 126), 1)).astype(bool), "low": np.nan_to_num(c <= lag(low(c, 40), 1)).astype(bool)}


def signs(B, M):
    """B: one stock's columns (tape.base), M: market() on the same days -> {sign: the sessions it fired on}"""
    h, l, c, v, r, vol = (B[k] for k in ("h", "l", "c", "v", "r", "vol"))
    with np.errstate(all="ignore"):
        rv, rise = v / lag(mean(v, 50), 1), c > lag(c, 1)
        hi, lo = lag(top(h, 252), 1), lag(low(l, 252), 1)
        a50, a200 = mean(c, 50), mean(c, 200)
        new = c >= top(c, 252)
        trend = lag(((c > a50) & (a50 > a200) & (c / lo - 1 >= .3)).astype(float), 3) > 0
        run = c / lag(c, 15) - 1
        back, calm = c / top(h, 20) - 1, mean(v, 5) / lag(mean(v, 50), 1)
        ph, pl = top(h, 20), lag(top(h, 20), 20)
        RH, RL = lag(top(h, 100), 3), lag(low(l, 100), 3)
        w, s, e, before = RH / RL - 1, lag(c, 102), lag(c, 3), lag(top(h, 189), 103)
        base = (np.abs(e / s - 1) < .35 * w) & (w < 9 * vol * 5 ** .5) & (w > .04) & (RL / before - 1 <= -.25) & (s / before - 1 <= -.15)
        dipped = top((l < RL * .995).astype(float), 3) > 0
        lit = {"run": first(new & (run >= 6 * vol) & (run >= .25) & (c / lo >= 1.6) & (top((rv >= 2).astype(float), 5) > 0)), "fresh": first(new, 120),
               "rest": first(trend & (back <= -.05) & (back >= -.12) & (calm < .8) & rise & (c > a50), 10), "left": first(M["high"] & (c <= 1.03 * lo)),
               "spring": first(base & dipped & (c > RL * 1.005) & rise), "sinks": first(M["low"] & (c <= lo)),
               "turned": first(trend & (ph < pl * .99) & (low(l, 20) < lag(low(l, 20), 20))), "halfback": first((lag(c, 3) / lag(c, 129) >= 1.2) & (c <= lag(c, 3) - .5 * (lag(c, 3) - lag(c, 129))) & (lag(c, 3) >= .9 * lag(hi, 3))),
               "worst": first(trend & (r <= lag(low(r, 126), 1)) & (r < -2.5 * vol) & (rv >= 2))}
    return {k: i[M["down" if k == "turned" else "up"][i]] for k, i in lit.items()}


# ---- the crowd: the same lessons read across every stock at once ---------------------------------------------------------------
CROWD = {"lead": "last quarter's leaders now 15 percent or more under their high", "fail": "breakouts of the last two months back under where they started", "sell": "stocks whose volume goes to down days",
         "hi": "stocks at a one-year high", "lo": "stocks at a one-year low"}


def crowd(B, ok):
    """-> {reading: (counts on each day, of how many)} for one stock; ok: the days it is traded enough"""
    h, l, c, v, vol = (B[k] for k in ("h", "l", "c", "v", "vol"))
    n, Z = len(c), {}
    with np.errstate(all="ignore"):
        off = c / top(h, 252)
        lead = ok & (lag(off, 63) >= .95) & (lag(c, 63) / lag(c, 315) >= 1.3)
        Z["lead"] = (lead & (off < .85)).astype(float), lead.astype(float)
        uv = mean(np.where(c > lag(c, 1), v, 0), 40) / mean(v, 40)
        Z["sell"] = (ok & (uv <= .42)).astype(float), ok.astype(float)
        Z["hi"] = (ok & (c >= top(c, 252))).astype(float), ok.astype(float)
        Z["lo"] = (ok & (c <= low(c, 252))).astype(float), ok.astype(float)
        hi = lag(top(h, 252), 1)
        RH, RL = lag(top(h, 40), 3), lag(low(l, 40), 3)
        w = RH / RL - 1
        flat = (np.abs(lag(c, 3) / lag(c, 42) - 1) < .35 * w) & (w < 9 * vol * 2 ** .5) & (w > .04) & (RH >= .97 * hi)
        out = first(flat & (c > np.maximum(RH, hi) * 1.001))
    a, b = np.zeros(n), np.zeros(n)
    for i in out:
        j = np.arange(i + 5, min(i + 42, n))
        j = j[ok[j]]
        b[j] += 1
        a[j] += c[j] < c[i] * .97
    Z["fail"] = a, b
    return Z
