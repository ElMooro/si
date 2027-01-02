"""strict_test 1.0.0 (2026-12-23) - the stricter bar a fund's risk officer puts on a back test.

Khalid, Dec 23 2026 03:36 UTC: "Keep working in improving my system and adding features to it to get it exactly how would hedge
funds and institutional investors want it". A picking rule's record counts here only after three things a fund would ask first:

  1. Trading costs. Every month the names that leave the list are sold and the new ones bought. The cost of one side of a trade
     depends on what is traded and when (spreads were far wider before US stocks moved to decimal prices in 2001):
       stocks     0.25% per side to 2000, 0.10% 2001-2010, 0.05% from 2011
       funds      0.10% to 2000, 0.05% 2001-2010, 0.03% from 2011 (broad, very liquid funds)
       theme      0.15% to 2010, 0.10% from 2011 (narrower theme and country funds)
       crypto     0.50% to 2017, 0.25% from 2018
     Cost of a month = 2 x cost per side x the share of the list replaced (sell the leavers, buy the joiners).
  2. Survivors. A test that uses today's members back in time only meets the names that lasted ("survivor risk"). Where the
     engine can re-run on prices that existed at the time (fund prices only, index members as of each month) it says so.
  3. Luck. With well over a hundred tools tested, some pass by chance. Harvey, Liu and Zhu (2016) ask for a t of 3 on the whole
     record; the years a rule never saw (2011 on) must still give a t of 2 after costs.

Verdicts: "pass" (all three), "after_costs" (beats after costs in the unseen years with t >= 2 but fails the t 3 bar or is not
survivor-free), "weak" (still ahead after costs, t 1 to 2), "fails" (not ahead after costs). Pure Python, no imports from the
fleet, so every engine and the tests can use it."""
import math

VERSION = "1.0.0"
T_LUCK = 3.0      # Harvey, Liu and Zhu (2016): a new factor needs t >= 3 on its whole record
T_UNSEEN = 2.0    # the years the rule never saw must hold on their own after costs
SPLIT = "2011-01"

COSTS = {
    "stocks": ((("0000", "2000-12"), 0.0025), (("2001-01", "2010-12"), 0.0010), (("2011-01", "9999"), 0.0005)),
    "funds": ((("0000", "2000-12"), 0.0010), (("2001-01", "2010-12"), 0.0005), (("2011-01", "9999"), 0.0003)),
    "theme": ((("0000", "2010-12"), 0.0015), (("2011-01", "9999"), 0.0010)),
    "crypto": ((("0000", "2017-12"), 0.0050), (("2018-01", "9999"), 0.0025)),
}


def cost_per_side(kind, month):
    for (lo, hi), c in COSTS.get(kind, COSTS["stocks"]):
        if lo <= month[:7] <= hi:
            return c
    return COSTS["stocks"][-1][1]


def turnover(prev, cur):
    """share of the current list that is new (1.0 for the first month)"""
    cur = list(cur or [])
    if not cur:
        return 0.0
    if prev is None:
        return 1.0
    p = set(prev)
    return sum(1 for x in cur if x not in p) / len(cur)


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def sd(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 2:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def tstat(xs):
    s = sd(xs)
    return None if not s else mean(xs) / s * math.sqrt(len([x for x in xs if x is not None]))


def ann(rs):
    rs = [r for r in rs if r is not None]
    if len(rs) < 12:
        return None
    g = 1.0
    for r in rs:
        g *= 1 + r
    return g ** (12.0 / len(rs)) - 1


def worst(rs):
    g = peak = 1.0
    w = 0.0
    for r in rs:
        if r is None:
            continue
        g *= 1 + r
        peak = max(peak, g)
        w = min(w, g / peak - 1)
    return w


def net_months(rows, kind="stocks", costs=True):
    """rows: [(month 'YYYY-MM...', picks [names], pick return, base return)] in time order ->
    [(month, net pick return, base return, turnover, cost)]. A month with no picks breaks the chain (next month turns over all)."""
    out, prev = [], None
    for m, picks, r, base in rows:
        if r is None or base is None or not picks:
            prev = None
            continue
        tv = turnover(prev, picks)
        c = 2 * cost_per_side(kind, m) * tv if costs else 0.0
        out.append((m[:7], r - c, base, tv, c))
        prev = list(picks)
    return out


def period(net, lo, hi):
    x = [n for n in net if lo <= n[0] <= hi]
    if len(x) < 12:
        return None
    ex = [n[1] - n[2] for n in x]
    return {"from": x[0][0], "to": x[-1][0], "months": len(x),
            "net_ann": r4(ann([n[1] for n in x])), "base_ann": r4(ann([n[2] for n in x])),
            "net_excess_m": r5(mean(ex)), "t": r2(tstat(ex)), "turnover_m": r4(mean([n[3] for n in x])),
            "cost_ann": r4(mean([n[4] for n in x]) * 12), "net_worst": r4(worst([n[1] for n in x])),
            "base_worst": r4(worst([n[2] for n in x]))}


def strict_record(rows, kind="stocks", survivor="risk", set_from="0000", split=SPLIT, note=""):
    """The strict record of one picking rule. survivor: 'free' (members or prices as they were at the time), 'partly' (some
    names missing in early years), 'risk' (today's names used back in time)."""
    net = net_months(rows, kind)
    gross = net_months(rows, kind, costs=False)
    whole = period(net, set_from, "9999")
    early = period(net, set_from, _prev_month(split))
    late = period(net, split, "9999")
    g_late = period(gross, split, "9999")
    rec = {"kind": kind, "survivor": survivor, "costs": "%s cost table" % kind, "whole": whole, "early": early, "late": late,
           "gross_late_t": g_late and g_late["t"], "gross_late_ann": g_late and g_late["net_ann"], "note": note}
    rec["verdict"] = verdict(rec)
    rec["cuts_risk"] = cuts_risk(rec)
    rec["words"] = words(rec)
    return rec


def cuts_risk(rec):
    """for a tool sold on smaller falls: after costs, 2011 on, does it still fall at least a fifth less than the field without
    giving up more than 1.5 points a year?"""
    late = rec.get("late")
    if not late or late["net_worst"] is None or late["base_worst"] is None or late["net_ann"] is None or late["base_ann"] is None:
        return None
    return bool(late["net_worst"] >= 0.8 * late["base_worst"] and late["net_ann"] - late["base_ann"] >= -0.015)


def verdict(rec):
    late, whole = rec.get("late"), rec.get("whole")
    if not late or late["net_excess_m"] is None or late["t"] is None:
        return "untested"
    if late["net_excess_m"] <= 0 or late["t"] < 1.0:
        return "fails"
    if late["t"] < T_UNSEEN:
        return "weak"
    if rec.get("survivor") == "free" and whole and (whole["t"] or 0) >= T_LUCK:
        return "pass"
    return "after_costs"


LABEL = {"pass": "Passes the strict test", "after_costs": "Holds after costs, not the full strict bar",
         "weak": "Weak after costs", "fails": "Gone after costs", "untested": "Not checked yet"}
SURV = {"free": "names and prices as they were at the time", "partly": "some names missing in early years",
        "risk": "today's names used back in time"}


def words(rec):
    late = rec.get("late")
    if not late:
        return "Not enough months to check."
    w = "After costs, 2011 on: %s a year against %s for the field (t %s), worst fall %s against %s; costs took %s a year." % (
        pc(late["net_ann"]), pc(late["base_ann"]), late["t"], pc(late["net_worst"]), pc(late["base_worst"]), pc(late["cost_ann"]))
    whole = rec.get("whole")
    if whole and whole["t"] is not None:
        w += " Whole record t %s (luck bar %s)." % (whole["t"], T_LUCK)
    w += " Data: %s." % SURV.get(rec.get("survivor"), "unknown")
    return w


def luck_count(n_tests, t=2.0):
    """how many of n independent tests would clear a one-sided t by chance alone"""
    p = 0.5 * math.erfc(t / math.sqrt(2))
    return n_tests * p


def _prev_month(m):
    y, mm = int(m[:4]), int(m[5:7]) - 1
    if mm == 0:
        y, mm = y - 1, 12
    return "%04d-%02d" % (y, mm)


def pc(x):
    return "-" if x is None else ("%+.1f%%" % (x * 100) if x < 0 else "%.1f%%" % (x * 100))


def r2(x):
    return None if x is None else round(x, 2)


def r4(x):
    return None if x is None else round(x, 4)


def r5(x):
    return None if x is None else round(x, 5)
