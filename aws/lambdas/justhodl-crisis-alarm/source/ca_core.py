"""The pure half of justhodl-crisis-alarm: three readings, one level. No network, no clock.

Khalid, 2027-01-02: "never suggest buying a stock or etf whdn Dxy rising in Coppock and that should be view as a huge risk off ... Dxy and
ice boa ccc semiworst rising on copp is a major major warning sign of things starting to break in the plumbing system. Also sofr repo rate
starting to spike overnight is your final straw to flash red crisis and to suggest to go all inncash immediately".

THE THREE READINGS
  dollar   DXY's Copp, rising or falling, with aws/shared/copp_gate.py's own arithmetic and turn rule (one rule for the whole system)
  ccc      the same for the ICE BofA CCC & Lower index's semi-annual yield to worst
  repo     the overnight repo rate (SOFR since April 2018, the New York Fed's dealer survey before). Its gap = the rate less the middle of
           the Fed's range; its normal = the median gap of the last 60 ordinary days. A SPIKE starts on an ordinary day that stands 15 bp or
           more above normal AND above the top of the Fed's range, and is over on the first ordinary day less than half as far above normal.
           Not ordinary: the last and first trading day of a month (two before and three after a quarter's end) and the mid-month Treasury
           settlement day. Repo jumps there for bookkeeping reasons: shown, never counted. A jump that lasts counts the day after.
THE LEVEL
  1 warning         the dollar rising
  2 major warning   the dollar and CCC both rising
  3 red crisis      a repo spike while both rise. It stays red until one of the two turns down; repo calming down alone does not end it.
  0 calm            the dollar not rising. CCC rising alone, or a repo spike alone, is shown as a notice and never as a level.
A reading that is missing or too old: buys stay closed, the level is worked out from what is known, and red is never shown on a guess."""
import bisect
import statistics

import copp_gate as G

VERSION = "1.0.0"
SPIKE_BP, NORMAL_DAYS, NORMAL_MIN = 15.0, 60, 40
LEVELS = ("Calm", "Warning", "Major warning", "Red crisis")
DN, ISO = G.day_number, G.iso


def weekday(day):
    return (day + 3) % 7                   # 0 = Monday


def ordinary(days):
    """[trading day numbers] -> [None | 'month end' | 'quarter end' | 'year end' | 'settlement day']; the newest days are judged by the calendar"""
    out, mon = [None] * len(days), [ISO(d)[:7] for d in days]
    n = len(days)
    for i, d in enumerate(days):
        iso = ISO(d)
        y, m, dd = int(iso[:4]), int(iso[5:7]), int(iso[8:])
        after = sum(1 for j in range(max(0, i - 3), i) if mon[j] == mon[i]) if i >= 3 or n < 4 else 9    # trading days of this month already seen (up to 3)
        first = i > 0 and after < 3 and mon[i - min(i, after + 1)] != mon[i]
        left = 0                                                     # weekdays of this month still to come
        k = d + 1
        while ISO(k)[:7] == mon[i] and left < 3:
            left += weekday(k) < 5
            k += 1
        if i + 1 < n:
            left = sum(1 for j in range(i + 1, min(n, i + 4)) if mon[j] == mon[i])
            if i + 4 > n:                                            # the month isn't over in the data: the calendar decides
                left, k = 0, d + 1
                while ISO(k)[:7] == mon[i] and left < 3:
                    left += weekday(k) < 5
                    k += 1
        prev = 12 if m == 1 else m - 1
        q_end, q_start = m % 3 == 0, prev % 3 == 0
        if left == 0 or (q_end and left == 1):
            out[i] = "year end" if m == 12 else "quarter end" if q_end else "month end"
        elif first and (after == 0 or (q_start and after <= 2)):
            out[i] = "year end" if m == 1 else "quarter end" if q_start else "month end"
        elif dd >= 15 and (i == 0 or int(ISO(days[i - 1])[8:]) < 15 or mon[i - 1] != mon[i]):
            out[i] = "settlement day"
    return out


def repo_line(rate, top, low):
    """rate = {day: %}, top / low = {day: % } of the Fed's range (the target alone before December 2008: the same in both).
    -> [{d, v, top, gap, normal, jump, over, cal, on, start}] oldest first"""
    days = sorted(rate)
    td = sorted(set(top) & set(low))

    def at(day):
        i = bisect.bisect_right(td, day) - 1
        return (top[td[i]], low[td[i]]) if i >= 0 and day - td[i] <= 10 else None
    cal, out, keep, on, prev = ordinary(days), [], [], False, None
    for i, d in enumerate(days):
        now = at(d)
        if now is None:
            continue
        hi = max(now, prev) if prev else now                         # on the day of a cut the old range still counts
        prev = now
        gap = 100 * (rate[d] - (hi[0] + hi[1]) / 2)
        normal = statistics.median(keep[-NORMAL_DAYS:]) if len(keep) >= NORMAL_MIN else None
        x = {"d": d, "v": rate[d], "top": now[0], "low": now[1], "gap": round(gap, 1), "normal": None if normal is None else round(normal, 1),
             "jump": None if normal is None else round(gap - normal, 1), "over": round(100 * (rate[d] - hi[0]), 1), "cal": cal[i], "start": False}
        if normal is not None and cal[i] is None:
            if not on and x["jump"] >= SPIKE_BP and x["over"] > 0:
                on = x["start"] = True
            elif on and x["jump"] < SPIKE_BP / 2:
                on = False
        x["on"] = on
        if cal[i] is None:
            keep.append(gap)
        out.append(x)
    return out


def spikes(line):
    out = []
    for x in line:
        if x["start"]:
            out.append({"from": ISO(x["d"]), "to": None, "most": x["jump"], "rate": x["v"]})
        elif out and out[-1]["to"] is None:
            if not x["on"]:
                out[-1]["to"] = ISO(x["d"])
            elif x["jump"] is not None and x["jump"] > out[-1]["most"]:
                out[-1].update(most=x["jump"], rate=x["v"])
    return out


def known(switches, day):
    """the direction that was known on this day: a Friday's reading counts from the day after"""
    s = None
    for w, q, *_ in switches:
        if DN(w) < day:
            s = q
        else:
            break
    return s


def path(dollar, ccc, repo, days):
    """day by day: dollar / ccc = copp_gate.switches(), repo = repo_line(). A repo rate is published the next morning, so day t knows t-1's.
    -> [(day, level, red)]"""
    rd = [x["d"] for x in repo]
    out, red, i, j, a, b = [], False, 0, 0, None, None
    for d in days:
        while i < len(dollar) and DN(dollar[i][0]) < d:
            a, i = dollar[i][1], i + 1
        while j < len(ccc) and DN(ccc[j][0]) < d:
            b, j = ccc[j][1], j + 1
        k = bisect.bisect_left(rd, d) - 1
        on = k >= 0 and d - rd[k] <= 10 and repo[k]["on"]
        both = a == "r" and b == "r"
        red = both and (red or on)
        out.append((d, 3 if red else 2 if both else 1 if a == "r" else 0))
    return out


def spells(p):
    """[(day, level)] -> [[from, to or None, level]]"""
    out = []
    for d, v in p:
        if not out or out[-1][2] != v:
            if out:
                out[-1][1] = d
            out.append([d, None, v])
    return out
