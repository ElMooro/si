"""Pure building blocks of the stock dispersion and correlation monitor: for every trading day, over that day's S&P 500 members, how far
apart the members' returns are (dispersion) and how closely they move together (average correlation over three months), the way
institutional volatility and stock-picking desks watch them; and a test of whether high correlation or high dispersion came before
S&P 500 falls. No network here."""
from __future__ import annotations

import math
import statistics
from collections import deque

WIN = 63           # three months of trading days for the correlation
DWIN = 21          # one month for the spread of returns
COLS = ["day", "n", "corr", "disp21", "disp1", "ew", "illiq", "hl", "on", "id"]
K = 3 - 2 * math.sqrt(2)
SPLIT = "2011-01"
AHEAD = 6          # months
FALL = 10.0        # % fall counted


def _sd(xs):
    n = len(xs)
    if n < 2:
        return None
    mu = sum(xs) / n
    return math.sqrt(max(0.0, sum((x - mu) ** 2 for x in xs) / n))


def count(day_docs, members):
    """day_docs: [(day, {ticker: [o, h, l, c, v, closeadj, closeunadj]})] in order; members: {day: frozenset}. One row per day (COLS):
    n members with three months of returns, corr = average pairwise correlation of their daily returns over the last 63 days (from the
    variance of the equal-weight basket against the members' own variances), disp21 = spread (standard deviation, %) of the members'
    returns over the last 21 days, disp1 = spread of the day's returns (%), ew = the equal-weight members' return that day (%).
    Each stock keeps running sums over its window, so a day costs one pass over the members."""
    prev, st, ewq, rows = {}, {}, deque(maxlen=WIN), []
    hl_prev, amq, hlq = {}, {}, deque(maxlen=DWIN)
    for d, doc in day_docs:
        if not doc:
            rows.append([d, 0] + [None] * (len(COLS) - 2))
            continue
        m = members.get(d) or frozenset()
        today, ons, ids = [], [], []
        for t in m:
            v = doc.get(t)
            ca = v[5] if v and len(v) > 5 else None
            if not isinstance(ca, (int, float)) or ca <= 0:
                continue
            p = prev.get(t)
            prev[t] = ca
            if p is None:
                continue
            r = ca / p - 1
            if abs(r) > 0.9 or r <= -0.999:     # a split the old day file does not know yet, or a bad print
                st.pop(t, None)
                continue
            lr = math.log1p(r)
            s = st.get(t)
            if s is None:
                s = st[t] = [deque(), 0.0, 0.0, deque(), 0.0]      # returns, sum, sum of squares, log returns (21), their sum
            q = s[0]
            q.append(r)
            s[1] += r
            s[2] += r * r
            if len(q) > WIN:
                o = q.popleft()
                s[1] -= o
                s[2] -= o * o
            s[3].append(lr)
            s[4] += lr
            if len(s[3]) > DWIN:
                s[4] -= s[3].popleft()
            today.append(r)
            o, c = (v[0], v[3]) if len(v) > 3 else (None, None)
            if isinstance(o, (int, float)) and isinstance(c, (int, float)) and o > 0 and c > 0:
                dr = c / o - 1
                if abs(dr) < 0.5:
                    ids.append(dr)
                    ons.append((1 + r) / (1 + dr) - 1)        # overnight, dividends included: the day's total return less the open-to-close move
            dv = (v[3] * v[4]) if isinstance(v[3], (int, float)) and isinstance(v[4], (int, float)) and v[3] > 0 and v[4] > 0 else 0
            if dv > 0:
                a = amq.get(t)
                if a is None:
                    a = amq[t] = [deque(), 0.0]
                x = abs(r) / (dv / 1e6)
                a[0].append(x)
                a[1] += x
                if len(a[0]) > DWIN:
                    a[1] -= a[0].popleft()
        hl_today = []
        for t in m:
            v = doc.get(t)
            if not v or not all(isinstance(v[k], (int, float)) and v[k] > 0 for k in (1, 2)) or v[1] < v[2]:
                hl_prev.pop(t, None)
                continue
            h, l = v[1], v[2]
            pv = hl_prev.get(t)
            hl_prev[t] = (h, l)
            if pv is None or h / l > 1.5 or pv[0] / pv[1] > 1.5:
                continue
            beta = math.log(h / l) ** 2 + math.log(pv[0] / pv[1]) ** 2
            gamma = math.log(max(h, pv[0]) / min(l, pv[1])) ** 2
            alpha = (math.sqrt(2 * beta) - math.sqrt(beta)) / K - math.sqrt(gamma / K)
            hl_today.append(max(0.0, 2 * (math.exp(alpha) - 1) / (1 + math.exp(alpha))))
        hlq.append(statistics.median(hl_today) if len(hl_today) >= 100 else None)
        for t in list(prev):
            if t not in m and t not in doc:
                prev.pop(t, None)
                amq.pop(t, None)
        ew = sum(today) / len(today) if today else None
        ewq.append(ew if ew is not None else 0.0)
        sig, month = [], []
        for t in m:
            s = st.get(t)
            if not s:
                continue
            if len(s[0]) == WIN:
                mu = s[1] / WIN
                sig.append(math.sqrt(max(0.0, s[2] / WIN - mu * mu)))
            if len(s[3]) == DWIN:
                month.append(math.expm1(s[4]))
        corr = None
        if len(sig) >= 100 and len(ewq) == WIN:
            n = len(sig)
            s1, s2 = sum(sig), sum(x * x for x in sig)
            sp = _sd(list(ewq))
            den = s1 * s1 - s2
            if den > 0 and sp is not None:
                corr = round(max(-1.0, min(1.0, (n * n * sp * sp - s2) / den)), 4)
        d21 = _sd(month) if len(month) >= 100 else None
        d1 = _sd(today) if len(today) >= 100 else None
        am = [amq[t][1] / len(amq[t][0]) for t in m if t in amq and len(amq[t][0]) == DWIN]
        illiq = round(statistics.median(am) * 1e4, 4) if len(am) >= 100 else None      # basis points of move per $1M traded, 21-day average, middle member
        hv = [x for x in hlq if x is not None]
        hl = round(1e4 * statistics.fmean(hv), 2) if len(hv) >= 15 else None            # estimated bid-ask spread, basis points, 21-day average
        rows.append([d, len(sig), corr, round(100 * d21, 3) if d21 is not None else None, round(100 * d1, 3) if d1 is not None else None,
                     round(100 * ew, 4) if ew is not None else None, illiq, hl,
                     round(100 * statistics.fmean(ons), 4) if len(ons) >= 100 else None, round(100 * statistics.fmean(ids), 4) if len(ids) >= 100 else None])
    return rows


def month_end(rows, col):
    """{YYYY-MM: the last value of the month}"""
    i = COLS.index(col)
    out = {}
    for r in rows:
        if r[i] is not None:
            out[r[0][:7]] = r[i]
    return out


def vs_past_year(vals_by_month):
    """{month: the month's value over the average of the 12 months before it} - for readings with a long trend (trading costs have fallen
    for decades), so a reading is judged against its own recent past"""
    out = {}
    ms = sorted(vals_by_month)
    for i, m in enumerate(ms):
        prior = [vals_by_month[x] for x in ms[max(0, i - 12):i]]
        if len(prior) == 12 and sum(prior) > 0:
            out[m] = round(vals_by_month[m] / (sum(prior) / 12), 3)
    return out


def pct_so_far(vals_by_month):
    """{month: 0-100 rank of the month's value among all months up to it}, from the 36th month on"""
    out, seen = {}, []
    for m in sorted(vals_by_month):
        v = vals_by_month[m]
        seen.append(v)
        if len(seen) >= 36:
            out[m] = round(100 * sum(1 for x in seen if x < v) / (len(seen) - 1))
    return out


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def warn_test(rows, spx):
    """spx: {YYYY-MM: S&P 500 level}. For correlation and for dispersion: months in the top fifth of their own history so far against
    the rest: how often the S&P 500 fell 10% or more below that month's level within the next 6 months, and the average 6-month move;
    looked at before 2011, judged after."""
    out = {}
    for col in ("corr", "disp21", "illiq", "hl"):
        me = month_end(rows, col)
        pc = pct_so_far(vs_past_year(me) if col in ("illiq", "hl") else me)
        per = {"early": {"hi": [], "rest": []}, "late": {"hi": [], "rest": []}}
        for m, p in pc.items():
            if m not in spx or madd(m, AHEAD) not in spx:
                continue
            path = [spx.get(madd(m, k)) for k in range(1, AHEAD + 1)]
            if any(x is None for x in path):
                continue
            fell = min(path) <= spx[m] * (1 - FALL / 100)
            ret = 100 * (spx[madd(m, AHEAD)] / spx[m] - 1)
            per["late" if m >= SPLIT else "early"]["hi" if p >= 80 else "rest"].append((fell, ret))
        res = {}
        for k, g in per.items():
            if not g["hi"] or not g["rest"]:
                continue
            res[k] = {"n_hi": len(g["hi"]), "n_rest": len(g["rest"]),
                      "fall_hi": round(100 * sum(f for f, _ in g["hi"]) / len(g["hi"])), "fall_rest": round(100 * sum(f for f, _ in g["rest"]) / len(g["rest"])),
                      "ret_hi": round(statistics.fmean(r for _, r in g["hi"]), 2), "ret_rest": round(statistics.fmean(r for _, r in g["rest"]), 2)}
        e, l = res.get("early"), res.get("late")
        if e and l and e["fall_hi"] >= e["fall_rest"] + 5 and l["fall_hi"] >= l["fall_rest"] + 5:
            v = "warned in both periods"
        else:
            v = "no edge"
        res["verdict"] = v
        out[col] = res
    out["rule"] = {"top": 80, "ahead": AHEAD, "fall": FALL, "split": SPLIT}
    return out


def years(rows):
    """per calendar year: average correlation, monthly spread, illiquidity and estimated trading spread"""
    by = {}
    for r in rows:
        b = by.setdefault(r[0][:4], {"c": [], "d": [], "i": [], "h": []})
        for k, i in (("c", 2), ("d", 3), ("i", 6), ("h", 7)):
            if len(r) > i and r[i] is not None:
                b[k].append(r[i])
    def avg(x, n):
        return round(statistics.fmean(x), n) if x else None
    return [[y, avg(v["c"], 3), avg(v["d"], 2), avg(v["i"], 3), avg(v["h"], 1)] for y, v in sorted(by.items())]


def read_line(rows, test):
    last = next((r for r in reversed(rows) if r[2] is not None and r[3] is not None), None)
    if not last:
        return ""
    pc = pct_so_far(month_end(rows, "corr"))
    pd = pct_so_far(month_end(rows, "disp21"))
    m = last[0][:7]
    s = "S&P 500 stocks move together with an average correlation of %.2f over the last three months (rank %s of 100 since 1998); " % (last[2], pc.get(m, "–"))
    s += "the spread of their monthly returns is %.1f%% (rank %s of 100). " % (last[3], pd.get(m, "–"))
    c = (test or {}).get("corr", {})
    s += "High correlation " + ("warned of falls in both periods." if c.get("verdict") == "warned in both periods" else "did not reliably warn of falls.")
    return s


def night_day(rows, split="2011"):
    """equal-weight S&P 500 members: growth of $1 held only overnight (close to next open, dividends in) and only by day (open to close),
    by month; and the yearly return of each before and since `split`, against holding all the time."""
    i_on, i_id, i_ew = COLS.index("on"), COLS.index("id"), COLS.index("ew")
    months, cur = [], None
    acc = {"early": [0.0, 0.0, 0.0, 0], "late": [0.0, 0.0, 0.0, 0]}
    g_on = g_id = 1.0
    for r in rows:
        if len(r) <= i_id or r[i_on] is None or r[i_id] is None or r[i_ew] is None:
            continue
        on, dy, ew = r[i_on] / 100, r[i_id] / 100, r[i_ew] / 100
        g_on *= 1 + on
        g_id *= 1 + dy
        e = acc["early" if r[0][:4] < split else "late"]
        e[0] += math.log1p(on)
        e[1] += math.log1p(dy)
        e[2] += math.log1p(ew)
        e[3] += 1
        mo = r[0][:7]
        if cur != mo:
            months.append([mo, None, None])
            cur = mo
        months[-1][1], months[-1][2] = round(g_on, 4), round(g_id, 4)
    per = {}
    for k, e in acc.items():
        if e[3] >= 250:
            yrs = e[3] / 252
            per[k] = {"days": e[3], "night": round(100 * (math.exp(e[0] / yrs) - 1), 2), "day": round(100 * (math.exp(e[1] / yrs) - 1), 2),
                      "all": round(100 * (math.exp(e[2] / yrs) - 1), 2)}
    held = None
    if "early" in per and "late" in per:
        held = "nights beat days in both periods" if all(per[k]["night"] > per[k]["day"] for k in per) else ("days beat nights in both periods" if all(per[k]["day"] > per[k]["night"] for k in per) else "no steady side")
    # turn of the month: the last trading day of a month and the first three of the next, against every other day
    days = [r for r in rows if len(r) > i_ew and r[i_ew] is not None]
    tag = [False] * len(days)
    for k in range(1, len(days)):
        if days[k][0][:7] != days[k - 1][0][:7]:
            for j in (k - 1, k, k + 1, k + 2):
                if 0 <= j < len(days):
                    tag[j] = True
    tom = {}
    for era in ("early", "late"):
        a = [days[k][i_ew] for k in range(len(days)) if tag[k] and (days[k][0][:4] < split) == (era == "early")]
        b = [days[k][i_ew] for k in range(len(days)) if not tag[k] and (days[k][0][:4] < split) == (era == "early")]
        if len(a) > 100 and len(b) > 100:
            ma, mb = statistics.fmean(a), statistics.fmean(b)
            tot = sum(math.log1p(x / 100) for x in a) + sum(math.log1p(x / 100) for x in b)
            share = round(100 * sum(math.log1p(x / 100) for x in a) / tot) if tot > 0 else None
            tom[era] = {"tom_days": len(a), "other_days": len(b), "tom_avg": round(ma, 3), "other_avg": round(mb, 3), "share_of_gain": share,
                        "share_of_days": round(100 * len(a) / (len(a) + len(b)))}
    tv = None
    if "early" in tom and "late" in tom:
        strong = {k: tom[k]["share_of_gain"] is not None and tom[k]["share_of_gain"] >= tom[k]["share_of_days"] + 5 for k in tom}
        tv = ("turn of the month earned well above its share of days in both periods" if all(strong.values()) else
              "strong before 2011, faded since" if strong["early"] and not strong["late"] else "no steady edge")
    return {"months": months, "periods": per, "verdict": held, "split": split, "tom": tom, "tom_verdict": tv}


def build(rows, spx, today):
    rows = [r for r in rows if r[1]]
    test = warn_test(rows, spx)
    last = rows[-1] if rows else None
    pc = pct_so_far(month_end(rows, "corr"))
    pd = pct_so_far(month_end(rows, "disp21"))
    return {"generated_at": today, "cols": COLS, "first": rows[0][0] if rows else None, "last": last[0] if last else None, "rows": rows,
            "now": {"day": last[0], "n": last[1], "corr": last[2], "disp21": last[3], "disp1": last[4], "corr_pct": pc.get(last[0][:7]),
                    "disp_pct": pd.get(last[0][:7]), "illiq": last[6] if len(last) > 6 else None, "hl": last[7] if len(last) > 7 else None,
                    "illiq_x": vs_past_year(month_end(rows, "illiq")).get(last[0][:7]), "hl_x": vs_past_year(month_end(rows, "hl")).get(last[0][:7]),
                    "illiq_pct": pct_so_far(vs_past_year(month_end(rows, "illiq"))).get(last[0][:7]),
                    "hl_pct": pct_so_far(vs_past_year(month_end(rows, "hl"))).get(last[0][:7])} if last else None,
            "corr_pct": [[m, v] for m, v in sorted(pc.items())], "disp_pct": [[m, v] for m, v in sorted(pd.items())],
            "years": years(rows), "test": test, "night_day": night_day(rows), "read": read_line(rows, test)}
