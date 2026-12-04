"""Treasury and primary-dealer settlement fails, July 1990 to now - pure arithmetic, no storage, no network.

What is measured: the New York Fed's FR 2004 report. Each week the primary dealers report the fails outstanding on
every day of the week (to the Wednesday), added up: a $50 million delivery that is four days late counts as $200
million. A fail to deliver is a sale the dealer did not deliver; a fail to receive is a purchase it did not receive.
Amounts are millions of dollars. The same unsettled trade can appear on both sides and on successive days: these are
cumulative reported amounts, not unique securities, losses or defaults.

Three stretches make the history, each the New York Fed's own figures:
  * July 1990 - January 1998: its fails file "July 4, 1990 to the previous week" (withdrawn from its site; read from
    the Internet Archive's copy and proven against the service over every week both cover);
  * January 1998 - March 2013: its dealer statistics service, the report's older series;
  * April 2013 on: the present report, as the settlement-fails research engine keeps it (data/settlement-fails.json).

Four classes run through all of it. The report changed what a class holds twice, and this module keeps each class
whole rather than changing its meaning mid-chart:
  * Treasuries include inflation-protected securities throughout (reported apart since April 2013: added back);
  * Corporate included non-agency mortgage securities until March 2013 (reported apart since: added back); it has
    been collected only since July 2001.
"""
from datetime import date, timedelta

VERSION = "1.0.0"
UNIT = "usd_mn"
SIDES = ("deliver", "receive")
CLASSES = (("treasury", "Treasuries"), ("agency", "Agency debt"), ("mbs", "Agency MBS"), ("corporate", "Corporate"))
ALL = ("all", "All four classes")
DETAIL = (("treasury_ex_tips", "Treasuries without TIPS", "treasury"), ("tips", "TIPS", "treasury"),
          ("corporate_only", "Corporate without other MBS", "corporate"), ("other_mbs", "Other MBS", "corporate"))
SHEET = ("Date", "Total Treasury Receive", "Total Treasury Deliver", "Agency Receive", "Agency Deliver",
         "MBS Receive", "MBS Deliver", "Corporate Receive", "Corporate Deliver")
SHEET_FIELDS = ("treasury.receive", "treasury.deliver", "agency.receive", "agency.deliver",
                "mbs.receive", "mbs.deliver", "corporate.receive", "corporate.deliver")
OLDER = {"PDFASUFDA": "treasury.deliver", "PDFASUFRA": "treasury.receive", "PDFASFAFDA": "agency.deliver", "PDFASFAFRA": "agency.receive",
         "PDFASMBFDA": "mbs.deliver", "PDFASMBFRA": "mbs.receive", "PDFASCFDA": "corporate.deliver", "PDFASCFRA": "corporate.receive"}
PRESENT = {"ust_ex_tips": ("treasury", "treasury_ex_tips"), "tips": ("treasury", "tips"), "agency_debt": ("agency", None),
           "agency_mbs": ("mbs", None), "corporate": ("corporate", "corporate_only"), "other_mbs": ("corporate", "other_mbs")}
FIELDS = tuple("%s.%s" % (c, s) for c, _ in CLASSES for s in SIDES)
FIRST_WEEK = "1990-07-04"
SERVICE_FROM = "1998-01-28"          # the first week the dealer statistics service carries
PRESENT_FROM = "2013-04-03"          # the first week of the present report
CORPORATE_FROM = "2001-07-04"        # corporate fails have been collected since July 2001
HISTORY_CONTRACT = "nyfed-dealer-fails-history.v1"


def excel_day(serial):
    """A spreadsheet's day number (1900 date system) as an ISO date."""
    n = float(serial)
    if n != int(n) or not 20000 < n < 80000:
        raise ValueError("not a spreadsheet day number: %r" % (serial,))
    return (date(1899, 12, 30) + timedelta(days=int(n))).isoformat()


def _amount(cell):
    """A reported amount in millions: a whole, non-negative number; an empty cell is 'not reported' (None)."""
    if cell is None or (isinstance(cell, str) and cell.strip() in ("", "*", "N/A")):
        return None
    n = float(cell)
    if n != n or n < 0 or n != int(n):
        raise ValueError("not a reported amount: %r" % (cell,))
    return int(n)


def _weekly(days):
    for a, b in zip(days, days[1:]):
        if (date.fromisoformat(b) - date.fromisoformat(a)).days != 7:
            raise ValueError("the weeks do not follow each other: %s then %s" % (a, b))
    for d in days:
        if date.fromisoformat(d).weekday() != 2:
            raise ValueError("a report week does not end on a Wednesday: %s" % d)


def sheet_weeks(rows):
    """The fails file's 'Raw Data' sheet (a list of rows, the first its headings) as {week: {field: millions}}."""
    rows = [list(r) for r in rows if any(str(c).strip() for c in r)]
    if not rows or tuple(str(c).strip() for c in rows[0][:len(SHEET)]) != SHEET:
        raise ValueError("the sheet's headings are not the fails file's")
    out = {}
    for r in rows[1:]:
        day = excel_day(r[0])
        if day in out:
            raise ValueError("a week appears twice: %s" % day)
        cells = list(r[1:len(SHEET)]) + [None] * (len(SHEET) - len(r))
        out[day] = {f: _amount(c) for f, c in zip(SHEET_FIELDS, cells) if _amount(c) is not None}
    days = sorted(out)
    if not days or days[0] != FIRST_WEEK:
        raise ValueError("the file does not start on %s" % FIRST_WEEK)
    _weekly(days)
    return out


def service_weeks(rows):
    """The dealer statistics service's rows ({asofdate, keyid, value}) of the older series as {week: {field: millions}}."""
    out, seen = {}, set()
    for x in rows:
        field = OLDER.get(str(x.get("keyid")))
        if field is None:
            continue
        day = str(x.get("asofdate"))[:10]
        if (day, field) in seen:
            raise ValueError("a week appears twice for %s: %s" % (x.get("keyid"), day))
        seen.add((day, field))
        n = _amount(x.get("value"))
        if n is not None:
            out.setdefault(day, {})[field] = n
    days = sorted(out)
    if not days or days[0] != SERVICE_FROM:
        raise ValueError("the service's older series do not start on %s" % SERVICE_FROM)
    _weekly(days)
    return out


def compare(a, b):
    """Two readings of the same weeks: how many cells both carry, how many are equal, the ones that are not."""
    weeks = sorted(set(a) & set(b))
    cells = equal = 0
    differ = []
    for d in weeks:
        for f in FIELDS:
            x, y = a[d].get(f), b[d].get(f)
            if x is None or y is None:
                continue
            cells += 1
            if x == y:
                equal += 1
            else:
                differ.append([d, f, x, y])
    return {"weeks": len(weeks), "first": weeks[0] if weeks else None, "last": weeks[-1] if weeks else None,
            "cells": cells, "equal": equal, "differ": len(differ), "differences": differ[:40]}


def frozen_history(sheet, service, sources):
    """The stretch that no longer changes (July 1990 - March 2013) as one document: the file before the service
    starts, the service from then on. Refused unless the two agree wherever both speak (see compare)."""
    check = compare(sheet, service)
    if check["weeks"] < 500 or check["cells"] < 3000:
        raise ValueError("too few common weeks to prove the file against the service (%d weeks)" % check["weeks"])
    if check["differ"] > 0.01 * check["cells"]:
        raise ValueError("the file and the service disagree on %d of %d cells" % (check["differ"], check["cells"]))
    weeks = sorted(d for d in sheet if d < SERVICE_FROM) + sorted(d for d in service if d < PRESENT_FROM)
    _weekly(weeks)
    if weeks[0] != FIRST_WEEK or (date.fromisoformat(PRESENT_FROM) - date.fromisoformat(weeks[-1])).days != 7:
        raise ValueError("the frozen stretch does not run from %s to the week before %s" % (FIRST_WEEK, PRESENT_FROM))
    values = {f: [(sheet[d] if d < SERVICE_FROM else service[d]).get(f) for d in weeks] for f in FIELDS}
    for f in FIELDS:
        gone = [d for d, v in zip(weeks, values[f]) if v is None and (not f.startswith("corporate") or d >= CORPORATE_FROM)]
        if gone:
            raise ValueError("%s is not reported in %d weeks (first %s)" % (f, len(gone), gone[0]))
    return {"contract": HISTORY_CONTRACT, "unit": UNIT, "fields": list(FIELDS), "weeks": weeks, "values": values,
            "segments": [{"from": FIRST_WEEK, "to": max(d for d in weeks if d < SERVICE_FROM), "read_from": "file"},
                         {"from": SERVICE_FROM, "to": weeks[-1], "read_from": "service"}],
            "file_against_service": check, "sources": sources}


def read_history(doc):
    """A banked frozen-history document as {week: {field: millions}} (refused if it is not one)."""
    if not isinstance(doc, dict) or doc.get("contract") != HISTORY_CONTRACT or doc.get("unit") != UNIT:
        raise ValueError("not the banked dealer fails history")
    weeks = doc.get("weeks") or []
    _weekly(weeks)
    if not weeks or weeks[0] != FIRST_WEEK:
        raise ValueError("the banked history does not start on %s" % FIRST_WEEK)
    out = {d: {} for d in weeks}
    for f in FIELDS:
        col = (doc.get("values") or {}).get(f)
        if not isinstance(col, list) or len(col) != len(weeks):
            raise ValueError("the banked history has no whole column for %s" % f)
        for d, v in zip(weeks, col):
            if v is not None:
                out[d][f] = _amount(v)
    return out


def present_weeks(classes):
    """The present report (April 2013 on) out of the settlement-fails research document's classes: the four classes
    kept whole (see the module's note) and the four parts reported apart, as {week: {field: millions}}."""
    by = {}
    for row in classes or []:
        if isinstance(row, dict) and row.get("key") in PRESENT:
            by[row["key"]] = {str(h.get("date"))[:10]: h for h in row.get("history") or [] if isinstance(h, dict)}
    if set(by) != set(PRESENT):
        raise ValueError("the present report's six classes are not all there: %s" % sorted(by))
    weeks = sorted(set().union(*[set(v) for v in by.values()]))
    if not weeks or weeks[0] != PRESENT_FROM:
        raise ValueError("the present report does not start on %s" % PRESENT_FROM)
    _weekly(weeks)
    out = {}
    for d in weeks:
        cell = {}
        for side, name in (("deliver", "ftd_usd_mn"), ("receive", "ftr_usd_mn")):
            part = {k: _amount((by[k].get(d) or {}).get(name)) for k in PRESENT}
            for k, (whole, detail) in PRESENT.items():
                if detail and part[k] is not None:
                    cell["%s.%s" % (detail, side)] = part[k]
            for whole in ("treasury", "agency", "mbs", "corporate"):
                parts = [part[k] for k, (w, _) in PRESENT.items() if w == whole]
                if all(v is not None for v in parts):
                    cell["%s.%s" % (whole, side)] = sum(parts)
        out[d] = cell
    return out


def join(frozen, present):
    """The whole history: weeks in order and one column per field (None where a class was not reported)."""
    weeks = sorted(frozen) + sorted(present)
    if frozen and present and (date.fromisoformat(min(present)) - date.fromisoformat(max(frozen))).days != 7:
        raise ValueError("the present report does not follow the frozen stretch by a week")
    _weekly(weeks)
    both = dict(frozen)
    both.update(present)
    names = list(FIELDS) + ["%s.%s" % (k, s) for k, _, _ in DETAIL for s in SIDES]
    cols = {f: [both[d].get(f) for d in weeks] for f in names}
    for s in SIDES:
        parts = [cols["%s.%s" % (c, s)] for c, _ in CLASSES]
        cols["all.%s" % s] = [sum(v) if all(x is not None for x in v) else None for v in zip(*parts)]
    return weeks, cols


# ---------------------------------------------------------------------------------------------- how unusual a week is
# Two measures, each said in plain words, both of the last four weeks' average. Four weeks, because a single week
# swings with the settlement calendar (mortgage securities settle on a few days a month, Treasuries around auctions
# and quarter-ends) while every stretch that mattered lasted weeks.
#   * times normal: that average against the middle week of the year before those four weeks. It catches a spike.
#   * rank: where that average stands among the four-week averages of the five years before. It catches a slow
#     climb that a one-year "normal" grows used to.
# Tried on the whole history (ops 7241). Times normal alone put Treasuries at four times or more in 18 stretches since
# 1990 (October 1998, September 2001, summer 2003, early 2008, autumn 2008, September 2011 among them) - but read the
# record agency MBS fails of late 2010 as 1.6 times normal, because fails had by then been high for a year, and read
# corporate fails as normal through 2022, when they were the highest since 2007. The rank catches both.
# Two things keep the rank honest (both measured on the history): a five-year high counts only with a real rise behind
# it (corporate fails drifting up a little each year made a "five-year high" forty times at 1.1 to 1.3 times normal),
# and a class averaging under $5bn a week raises no alarm at all (agency debt has run near $1bn a week since 2015,
# where a doubling is a handful of trades; no other class has been that small).
MONTH = 4                 # weeks averaged
YEAR = 52                 # weeks of the year before them
NEED = 26                 # of which at least this many must carry a figure
ELEVATED, HIGH, EXTREME = 2.0, 4.0, 8.0
RANK_ELEVATED = 95        # above 95 of every 100 four-week averages of the five years before: elevated ...
RANK_ELEVATED_TIMES = 1.25    # ... if it is also this many times normal
RANK_HIGH = 100           # above every one of them (a five-year high): high ...
RANK_HIGH_TIMES = 1.5         # ... if it is also this many times normal
SMALL = 5000              # millions: a four-week average under this raises no alarm
RANK_NEED = 104           # four-week averages needed before a rank is said
LEVELS = ("normal", "elevated", "high", "extreme")
FIVE_YEARS = 260
GAP = 1                   # weeks back under the line that still belong to one stretch
BOARD = (("treasury", "Treasuries"), ("agency", "Agency debt"), ("mbs", "Agency MBS"), ("corporate", "Corporate"), ALL)
MEASURED = tuple("%s.%s" % (c, s) for c, _ in BOARD for s in SIDES)
# Names for dates, newest first. They only name weeks; every number beside a name is read from the series.
EPISODES = (
    ("ye2025", "2025-12-24", "2026-01-07", "Year-end 2025"),
    ("oct2025", "2025-10-29", "2025-11-12", "October 2025 month-end squeeze"),
    ("mar2023", "2023-03-15", "2023-04-05", "March 2023 bank failures"),
    ("aut2022", "2022-09-21", "2022-10-19", "Autumn 2022 bond sell-off"),
    ("mar2020", "2020-03-11", "2020-04-15", "March 2020 dash for cash"),
    ("sep2019", "2019-09-18", "2019-10-09", "September 2019 repo squeeze"),
    ("ye2018", "2018-12-26", "2019-01-09", "Year-end 2018"),
    ("mar2016", "2016-03-09", "2016-04-06", "March 2016 Treasury fails spike"),
    ("jun2014", "2014-06-11", "2014-07-09", "June 2014 Treasury fails spike"),
    ("taper2013", "2013-06-05", "2013-07-17", "June 2013 taper tantrum"),
    ("sum2011", "2011-07-27", "2011-10-05", "Summer 2011 debt-ceiling standoff and downgrade"),
    ("mbs2010", "2010-10-20", "2010-12-22", "Late 2010 agency MBS fails"),
    ("gfc2008", "2008-09-17", "2008-12-31", "Lehman / global financial crisis"),
    ("bear2008", "2008-03-12", "2008-04-09", "Bear Stearns"),
    ("aug2007", "2007-08-15", "2007-09-19", "August 2007 money-market freeze"),
    ("fails2003", "2003-06-25", "2003-12-03", "2003 Treasury fails episode"),
    ("sep2001", "2001-09-12", "2001-10-10", "September 11, 2001"),
    ("y2k1999", "1999-12-29", "2000-01-05", "Year-end 1999 (Y2K)"),
    ("ltcm1998", "1998-08-19", "1998-11-04", "Russia default / LTCM"),
    ("spr1996", "1996-02-28", "1996-04-24", "Early 1996 Treasury fails spike"),
    ("aut1992", "1992-09-30", "1992-12-02", "Autumn 1992 Treasury fails spike"),
)
# Changes of the rules or of the report, marked on the long chart.
MARKS = (
    ("2001-07-04", "Report redesigned; corporate fails collected from here"),
    ("2009-05-06", "Fails charge on Treasuries begins (1 May 2009)"),
    ("2012-02-01", "Fails charge on agency debt and agency MBS begins (1 February 2012)"),
    ("2013-04-03", "Report redesigned; TIPS and other MBS reported apart from here"),
)


def _median(values):
    v = sorted(values)
    n = len(v)
    return None if not n else (v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2.0)


def average(col, i):
    """The average of the four weeks ending at i (None unless all four carry a figure)."""
    part = col[i - MONTH + 1:i + 1] if i >= MONTH - 1 else []
    return sum(part) / float(MONTH) if len(part) == MONTH and all(v is not None for v in part) else None


def normal(col, i):
    """The middle week of the year before the four weeks ending at i (None with fewer than NEED figures)."""
    end = i - MONTH + 1
    part = [v for v in col[max(0, end - YEAR):max(0, end)] if v is not None]
    return _median(part) if len(part) >= NEED else None


def rank_of(averages, i):
    """Where the four-week average at i stands among those of the five years before: 0..99 of every 100 below it
    (ties counted half), and 100 only when it is above every one of them. None with fewer than RANK_NEED of them."""
    if averages[i] is None:
        return None
    part = [v for v in averages[max(0, i - FIVE_YEARS):i] if v is not None]
    if len(part) < RANK_NEED:
        return None
    below = sum(1 for v in part if v < averages[i])
    if below == len(part):
        return 100
    return min(99, int(100.0 * (below + 0.5 * sum(1 for v in part if v == averages[i])) / len(part)))


def level_of(x, rank=None, average_usd_mn=None):
    """0 normal, 1 elevated, 2 high, 3 extreme - by times normal, or by the five-year rank where that says more and
    there is a rise behind it. None when nothing can be measured yet; 0 for an amount too small to alarm on."""
    if x is None:
        return None
    if average_usd_mn is not None and average_usd_mn < SMALL:
        return 0
    by_x = 3 if x >= EXTREME else 2 if x >= HIGH else 1 if x >= ELEVATED else 0
    by_rank = 0 if rank is None else 2 if rank >= RANK_HIGH and x >= RANK_HIGH_TIMES else 1 if rank >= RANK_ELEVATED and x >= RANK_ELEVATED_TIMES else 0
    return max(by_x, by_rank)


def measure(col):
    """For every week: the four-week average, the normal, times normal (two decimals), the five-year rank and the
    level (0..3)."""
    exact = [average(col, i) for i in range(len(col))]
    avg, norm, x, rank, lvl = [], [], [], [], []
    for i in range(len(col)):
        a, n = exact[i], normal(col, i)
        m = round(a / n, 2) if a is not None and n else None
        r = rank_of(exact, i)
        avg.append(None if a is None else int(round(a)))
        norm.append(None if n is None else int(round(n)))
        x.append(m)
        rank.append(r)
        lvl.append(level_of(m, r, a))
    return {"avg": avg, "normal": norm, "x": x, "rank": rank, "level": lvl}


def percentile(col, i, back):
    """Where week i stands among the `back` weeks before it: the share of them below it, ties counted half (0..100)."""
    if col[i] is None:
        return None
    part = [v for v in col[max(0, i - back):i] if v is not None]
    if len(part) < YEAR:
        return None
    return round(100.0 * (sum(1 for v in part if v < col[i]) + 0.5 * sum(1 for v in part if v == col[i])) / len(part), 1)


def stretches(weeks, col, m, floor=1):
    """Every stretch at or above a level, oldest first; weeks back under the line for up to GAP weeks stay inside."""
    out, cur = [], None
    for i, lv in enumerate(m["level"]):
        if lv is None or lv < floor:
            continue
        if cur is not None and i - cur["_last"] <= GAP + 1:
            cur["_last"] = i
            cur["weeks"] += 1
        else:
            cur = {"from": weeks[i], "_last": i, "_first": i, "weeks": 1, "x": None, "x_week": None, "rank": None, "level": 0, "five_year_high": False}
            out.append(cur)
        if m["x"][i] is not None and (cur["x"] is None or m["x"][i] > cur["x"]):
            cur.update(x=m["x"][i], x_week=weeks[i])
        if m["rank"][i] is not None and (cur["rank"] is None or m["rank"][i] > cur["rank"]):
            cur["rank"] = m["rank"][i]
        cur["five_year_high"] = cur["five_year_high"] or (m["rank"][i] == RANK_HIGH and m["x"][i] is not None and m["x"][i] >= RANK_HIGH_TIMES)
        cur["level"] = max(cur["level"], lv)
    for s in out:
        first, last = s.pop("_first"), s.pop("_last")
        s["to"] = weeks[last]
        top = max(range(first, last + 1), key=lambda j: (col[j] if col[j] is not None else -1, -j))
        s.update(top_week=weeks[top], top_usd_mn=col[top])
    return out


def latest(weeks, col, m):
    """The newest reported week of one series, with what makes it usual or not."""
    i = max((j for j, v in enumerate(col) if v is not None), default=None)
    if i is None:
        return None
    prev = col[i - 1] if i else None
    run = 0
    for j in range(i, -1, -1):
        if not m["level"][j]:
            break
        run += 1
    since = next((weeks[j] for j in range(i - 1, -1, -1) if col[j] is not None and col[j] >= col[i]), None)
    first = next(weeks[j] for j, v in enumerate(col) if v is not None)
    return {"week": weeks[i], "usd_mn": col[i], "previous_usd_mn": prev, "change_usd_mn": None if prev is None else col[i] - prev,
            "average_usd_mn": m["avg"][i], "normal_usd_mn": m["normal"][i], "x": m["x"][i], "rank_5y": m["rank"][i],
            "five_year_high": m["rank"][i] == RANK_HIGH, "level": m["level"][i], "level_name": None if m["level"][i] is None else LEVELS[m["level"][i]],
            "weeks_at_or_above_elevated": run, "pct_5y": percentile(col, i, FIVE_YEARS), "pct_all": percentile(col, i, len(col)),
            "not_this_high_since": since, "highest_on_record": since is None, "record_from": first}


def episode_rows(weeks, cols, measured):
    """Each named stretch of weeks, per series: the largest week, the normal before it, the most times-normal reached
    and when the alarm first stood (the start of the alarm stretch that reaches into the named weeks)."""
    runs = {f: stretches(weeks, cols[f], measured[f]) for f in MEASURED}
    out = []
    for key, start, end, name in EPISODES:
        idx = [i for i, d in enumerate(weeks) if start <= d <= end]
        if not idx:
            continue
        row = {"id": key, "name": name, "from": start, "to": end, "weeks": len(idx), "series": {}}
        for f in MEASURED:
            col, m = cols[f], measured[f]
            have = [i for i in idx if col[i] is not None]
            if not have:
                continue
            top = max(have, key=lambda i: col[i])
            xs = [i for i in idx if m["x"][i] is not None]
            best = max(xs, key=lambda i: m["x"][i]) if xs else None
            before = normal(col, idx[0] + MONTH - 1)         # the year before the named weeks begin
            alarm = next((s for s in runs[f] if s["from"] <= end and s["to"] >= start), None)
            row["series"][f] = {"top_usd_mn": col[top], "top_week": weeks[top], "normal_before_usd_mn": None if before is None else int(round(before)),
                                "top_over_normal": round(col[top] / before, 1) if before else None,
                                "x": m["x"][best] if best is not None else None, "x_week": weeks[best] if best is not None else None,
                                "rank": max([m["rank"][i] for i in idx if m["rank"][i] is not None], default=None),
                                "level": max((m["level"][i] or 0) for i in idx),
                                "alarm_from": alarm["from"] if alarm else None, "alarm_to": alarm["to"] if alarm else None}
        out.append(row)
    return out


def desk(weeks, cols, generated, sources, daily=None):
    """The dealers document: every column, each measured series, the newest week, every alarm stretch, the named
    episodes, the rules and the notes."""
    measured = {f: measure(cols[f]) for f in MEASURED}
    newest = {f: latest(weeks, cols[f], measured[f]) for f in MEASURED}
    as_of = max(v["week"] for v in newest.values() if v)
    classes = []
    for key, name in BOARD:
        sides = {s: newest["%s.%s" % (key, s)] for s in SIDES}
        level = max((v["level"] or 0) for v in sides.values() if v and v["week"] == as_of) if any(v and v["week"] == as_of for v in sides.values()) else None
        first = next((d for d, v in zip(weeks, cols["%s.deliver" % key]) if v is not None), None)
        classes.append({"key": key, "name": name, "from": first, "level": level, "level_name": None if level is None else LEVELS[level], **sides})
    alarms = []
    for f in MEASURED:
        for s in stretches(weeks, cols[f], measured[f]):
            alarms.append(dict(s, series=f))
    alarms.sort(key=lambda s: (s["from"], s["series"]))
    standing = [c["key"] for c in classes if c["level"]]
    return {
        "layer": "dealer-fails", "layer_version": VERSION, "generated_at": generated, "as_of": as_of, "unit": UNIT,
        "weeks": weeks, "cols": cols,
        "measured": {f: {"normal": m["normal"], "x": m["x"], "rank": m["rank"],
                         "level": "".join("-" if v is None else str(v) for v in m["level"])} for f, m in measured.items()},
        "classes": classes, "detail": [{"key": k, "name": n, "part_of": w} for k, n, w in DETAIL],
        "headline": {"as_of": as_of, "weeks": len(weeks), "first_week": weeks[0], "classes_above_normal": standing,
                     "highest_level": max([c["level"] or 0 for c in classes]), "highest_level_name": LEVELS[max([c["level"] or 0 for c in classes])]},
        "alarms": alarms, "episodes": episode_rows(weeks, cols, measured),
        "marks": [{"week": d, "text": t} for d, t in MARKS],
        "rules": {"weeks_averaged": MONTH, "weeks_of_the_year_before": YEAR, "weeks_needed": NEED, "elevated_times": ELEVATED, "high_times": HIGH,
                  "extreme_times": EXTREME, "elevated_rank": RANK_ELEVATED, "elevated_rank_needs_times": RANK_ELEVATED_TIMES, "high_rank": RANK_HIGH,
                  "high_rank_needs_times": RANK_HIGH_TIMES, "rank_weeks": FIVE_YEARS, "rank_needs": RANK_NEED, "no_alarm_under_usd_mn": SMALL,
                  "levels": list(LEVELS), "percentile_weeks": FIVE_YEARS, "stretch_gap_weeks": GAP,
                  "first_week": FIRST_WEEK, "service_from": SERVICE_FROM, "present_from": PRESENT_FROM, "corporate_from": CORPORATE_FROM},
        "sources": sources, "daily": daily,
        "calls_eligible": False, "sizing_eligible": False, "forecast_qualified": False,
    }
