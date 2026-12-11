"""The event study: dated stress episodes, how each engine's weekly reading behaved around them, and one crisis score
built from the channels with the best record.  Pure; no AWS, no network.

Scored episodes are the seven the audit named; five more are kept for context and for counting false alarms (an
alarm near any of the twelve is not false).  For each engine and each scored episode:
  hit        an alarm in the 90 days before the event day or the 30 days after it
  lead_days  the event day minus the first alarm Friday inside that window (at most 90; negative: after the day);
             an alarm already on for months is "stuck", which time in alarm and false alarms show
  peak_pct   the reading's highest percentile of its own last ten years inside that window
False alarms are alarm spells (alarms after at least four quiet weeks) that start more than a year before or more
than 60 days after every one of the twelve event days, per year of record.  Two areas under the curve:
  auc_episode  weekly reading against "inside a scored episode's window" (0.5 is chance)
  auc_early    weekly reading against "the S&P 500 closes 10% or more below this Friday's close within 126
               sessions", counted only on Fridays when the index stood within 5% of its one-year high (the canary
               record's rule, so a fall already under way does not count as foresight)
Every reading is judged twice: by the engine's own alarm line, and by a common line (its percentile among its own
last ten years of Fridays at or above 90), so engines on different scales compare fairly.
"""
from datetime import date

from cs_series import auc, iso, ordinal, rolling_pct

EPISODES = (
    ("gfc_2008", "2008-09-15", "Lehman Brothers fails (global financial crisis)", ("credit", "funding", "dollar", "equity")),
    ("euro_2011", "2011-08-05", "US downgrade and the euro-area debt crisis", ("sovereign", "funding", "dollar", "equity")),
    ("china_2015", "2015-08-24", "China devaluation sell-off", ("equity", "em")),
    ("oil_2016", "2016-02-11", "oil and credit sell-off, early 2016", ("credit", "equity")),
    ("q4_2018", "2018-12-24", "late-2018 sell-off", ("equity", "credit")),
    ("covid_2020", "2020-03-16", "March 2020 dash for cash", ("funding", "dollar", "credit", "equity")),
    ("gilt_2022", "2022-09-28", "UK gilt and LDI crisis", ("sovereign", "funding")),
    ("banks_2023", "2023-03-13", "Silicon Valley Bank and Credit Suisse", ("banks", "funding")),
)
SCORED_GROUPS = {"2008": ("gfc_2008",), "2011 euro crisis": ("euro_2011",), "2015-16": ("china_2015", "oil_2016"),
                 "late 2018": ("q4_2018",), "March 2020": ("covid_2020",), "2022 UK gilt": ("gilt_2022",),
                 "March 2023 banks": ("banks_2023",)}
CONTEXT = (
    ("bnp_2007", "2007-08-09", "BNP Paribas freezes funds; money markets seize"),
    ("bear_2008", "2008-03-14", "Bear Stearns rescue"),
    ("flash_2010", "2010-05-06", "May 2010 flash crash and Greek bailout"),
    ("volmageddon_2018", "2018-02-05", "February 2018 volatility shock"),
    ("repo_2019", "2019-09-17", "September 2019 repo spike"),
)
BEFORE, AFTER, FA_BEFORE, FA_AFTER, QUIET = 90, 30, 365, 60, 4


def spells(grid, alarm, gap=2):
    """Alarm spells as (first index, last index), joining runs separated by at most `gap` quiet weeks."""
    out, start, last = [], None, None
    for i, a in enumerate(alarm):
        if a:
            if start is None or i - last > gap + 1:
                if start is not None:
                    out.append((start, last))
                start = i
            last = i
    if start is not None:
        out.append((start, last))
    return out


def forward_falls(grid, spx, sessions=126, depth=0.10, near_high=0.05):
    """Per Friday: (fall label, near one-year high).  None where the forward window is not complete."""
    lab = []
    for t in grid:
        i = spx.index(t)
        if i < 252 or i + sessions >= len(spx.v):
            lab.append((None, None))
            continue
        c = spx.v[i]
        fut = spx.v[i + 1:i + 1 + sessions]
        hi = max(spx.v[i - 251:i + 1])
        lab.append((min(fut) <= c * (1 - depth), c >= hi * (1 - near_high)))
    return lab


def evaluate(grid, values, alarm, falls):
    pct = rolling_pct(values)
    common = [None if p is None else p >= 90 for p in pct]
    first = next((i for i, v in enumerate(values) if v is not None), None)
    covered = [i for i, v in enumerate(values) if v is not None]
    out = {"start": iso(grid[first]) if first is not None else None, "weeks": len(covered)}
    ev_days = {k: ordinal(d) for k, d, *_ in EPISODES}
    all_days = list(ev_days.values()) + [ordinal(d) for _, d, _ in CONTEXT]

    def judge(flags):
        sp = spells(grid, flags)
        per = {}
        for key, day in ev_days.items():
            lo, hi = day - BEFORE, day + AFTER
            idx = [i for i, t in enumerate(grid) if lo <= t <= hi]
            if not idx or all(values[i] is None for i in idx) or (first is not None and grid[first] > day - 365):
                per[key] = {"covered": False}
                continue
            hit_i = next((i for i in idx if flags[i]), None)
            lead = None
            if hit_i is not None:
                lead = day - grid[hit_i]          # first alarm Friday inside the window, so at most 90 days
            peaks = [pct[i] for i in idx if pct[i] is not None]
            per[key] = {"covered": True, "hit": hit_i is not None, "lead_days": lead,
                        "peak_pct": round(max(peaks), 1) if peaks else None,
                        "peak": round(max(values[i] for i in idx if values[i] is not None), 3)}
        false = 0
        for a, _ in sp:
            t = grid[a]
            quiet_before = all(not flags[j] for j in range(max(0, a - QUIET), a))
            if not quiet_before and a > 0:
                continue
            if not any(day - FA_BEFORE <= t <= day + FA_AFTER for day in all_days):
                false += 1
        years = len(covered) / 52.18 if covered else None
        on = sum(1 for i in covered if flags[i])
        cov = [k for k, r in per.items() if r["covered"]]
        groups_cov = [g for g, ks in SCORED_GROUPS.items() if any(per[k]["covered"] for k in ks)]
        groups_hit = [g for g, ks in SCORED_GROUPS.items() if any(per[k].get("hit") for k in ks)]
        leads = sorted(r["lead_days"] for r in per.values() if r.get("hit") and r.get("lead_days") is not None)
        return {"per_event": per, "episodes_covered": len(groups_cov), "episodes_hit": len(groups_hit),
                "hit_names": groups_hit, "missed_names": [g for g in groups_cov if g not in groups_hit],
                "median_lead_days": leads[len(leads) // 2] if leads else None,
                "false_alarms": false, "false_alarms_per_year": round(false / years, 2) if years else None,
                "time_in_alarm_pct": round(100.0 * on / len(covered), 1) if covered else None, "events_covered": len(cov)}

    out["own_line"] = judge([bool(a) for a in alarm]) if any(a is not None for a in alarm) else None
    out["common_line"] = judge([bool(c) for c in common])
    ep = []
    for t in grid:
        ep.append(any(day - BEFORE <= t <= day + AFTER for day in ev_days.values()))
    idx = [i for i in covered]
    out["auc_episode"] = _r(auc([values[i] for i in idx], [ep[i] for i in idx]))
    early = [i for i in idx if falls[i][0] is not None and falls[i][1]]
    out["auc_early"] = _r(auc([values[i] for i in early], [falls[i][0] for i in early]))
    out["auc_all_weeks"] = _r(auc([values[i] for i in idx if falls[i][0] is not None], [falls[i][0] for i in idx if falls[i][0] is not None]))
    out["early_weeks"], out["early_falls"] = len(early), sum(1 for i in early if falls[i][0])
    out["pct"] = pct
    return out


def _r(x):
    return round(x, 3) if x is not None else None


def verdict(ev):
    """Plain verdict from the engine's own alarm line (the common percentile line where the reading has none):
    how many of the seven episodes it flagged, how early, how often it cried wolf, how much of the time it sat in
    alarm.  The areas under the curve are reported beside it, not folded in."""
    own = ev.get("own_line")
    c = own or ev["common_line"]
    fa_limit = 0.5 if own else 1.0          # a percentile line sits at or above 90 a tenth of the time by design
    cov, hit = c["episodes_covered"], c["episodes_hit"]
    if cov < 3:
        return "too short a record"
    rate, lead = hit / cov, c["median_lead_days"] or 0
    noisy = (c["false_alarms_per_year"] or 0) > fa_limit or (c["time_in_alarm_pct"] or 0) > 25
    if rate >= 0.7 and not noisy:
        return "leads" if lead >= 14 else "catches stress as it happens"
    if rate >= 0.6:
        return "catches stress, but alarms too often"
    if (ev.get("auc_episode") or 0.5) < 0.55:
        return "no edge"
    return "misses too often"


# --------------------------------------------------------------------------------------------- the crisis score
CHANNEL_CAP = 0.35


def choose(results, channels, exclude=None, min_covered=5):
    """Per channel the candidate with the best record; weights in proportion to its edge over chance, capped."""
    picks = {}
    for cid, ch in channels.items():
        best = None
        for name in ch:
            ev = results.get(name)
            if not ev:
                continue
            a = auc_without(ev, exclude) if exclude else ev.get("auc_episode")
            e = ev.get("auc_early")
            if a is None or ev["common_line"]["episodes_covered"] < min_covered:
                continue
            skill = a if e is None else (2 * a + e) / 3.0
            if skill > 0.6 and (best is None or skill > best[1]):
                best = (name, skill)
        if best:
            picks[cid] = best
    raw = {cid: s - 0.5 for cid, (_, s) in picks.items()}
    total = sum(raw.values())
    if not total:
        return {}, picks
    w = {cid: x / total for cid, x in raw.items()}
    for _ in range(10):                      # cap, then share what was cut among the others
        over = {c: x for c, x in w.items() if x > CHANNEL_CAP + 1e-9}
        if not over:
            break
        spare = sum(x - CHANNEL_CAP for x in over.values())
        under = {c: x for c, x in w.items() if c not in over}
        su = sum(under.values())
        w = {c: (CHANNEL_CAP if c in over else x + spare * x / su if su else x) for c, x in w.items()}
    return {cid: round(x, 4) for cid, x in w.items()}, picks


def auc_without(ev, key):
    return ev.get("_auc_wo", {}).get(key, ev.get("auc_episode"))


TOP = 3          # the score is the mean of the three highest channel percentiles each week (v1.1.0)


def blend(grid, results, weights, picks, min_weight=0.5, top=TOP):
    """Each week, the mean of the `top` highest percentiles among the kept channels (all of them if top is None:
    the weighted mean of v1.0.0).  Stress that shows strongly in three channels counts; a quiet channel elsewhere
    (the euro area during a US sell-off) no longer drags the score down.  Weights decide only which channels are
    kept and are published as each channel's share of the record."""
    vals = []
    for i in range(len(grid)):
        pairs = []
        for cid, w in weights.items():
            p = results[picks[cid][0]]["pct"][i]
            if p is not None:
                pairs.append((w, p))
        if not pairs or sum(w for w, _ in pairs) < min_weight:
            vals.append(None)
        elif top is None:
            vals.append(round(sum(w * p for w, p in pairs) / sum(w for w, _ in pairs), 2))
        else:
            best = sorted((p for _, p in pairs), reverse=True)[:top]
            vals.append(round(sum(best) / len(best), 2))
    return vals


ALARM_AT = 80                       # the default; the build chooses among LINES by the rule in choose_line
LINES = (70, 75, 80, 85, 90)


def line_record(grid, score, falls, at):
    ev = evaluate(grid, score, [None if x is None else x >= at for x in score], falls)
    o = ev["own_line"]
    return {"at": at, "episodes_hit": o["episodes_hit"], "episodes_covered": o["episodes_covered"],
            "hit_names": o["hit_names"], "median_lead_days": o["median_lead_days"],
            "false_alarms_per_year": o["false_alarms_per_year"], "time_in_alarm_pct": o["time_in_alarm_pct"], "_ev": ev}


def choose_line(records):
    """The line that flags the most episode groups while crying wolf at most once in two years and sitting in alarm at
    most a fifth of the weeks; ties go to the higher (quieter) line."""
    ok = [r for r in records if (r["false_alarms_per_year"] or 0) <= 0.5 and (r["time_in_alarm_pct"] or 0) <= 20]
    if not ok:
        return max(records, key=lambda r: r["at"])
    return max(ok, key=lambda r: (r["episodes_hit"], r["at"]))


def bands(at=ALARM_AT):
    """Bands tied to the alarm line, so STRESSED always means the alarm is on."""
    return ((min(97, at + 10), "CRISIS"), (at, "STRESSED"), (at - 10, "ELEVATED"), (at - 25, "WATCH"), (0, "CALM"))


def band(x, at=ALARM_AT):
    if x is None:
        return None
    return next(name for cut, name in bands(at) if x >= cut)


def auc_by_leaving_out(grid, values):
    """auc_episode recomputed with each scored group's windows left out of the positives and the negatives."""
    out = {}
    days = {k: ordinal(d) for k, d, *_ in EPISODES}
    for group, keys in SCORED_GROUPS.items():
        gone = [days[k] for k in keys]
        rest = [d for k, d in days.items() if k not in keys]
        idx = [i for i, v in enumerate(values) if v is not None and not any(d - 180 <= grid[i] <= d + 90 for d in gone)]
        lab = [any(d - BEFORE <= grid[i] <= d + AFTER for d in rest) for i in idx]
        out[group] = _r(auc([values[i] for i in idx], lab))
    return out
