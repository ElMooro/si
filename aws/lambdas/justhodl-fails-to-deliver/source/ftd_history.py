"""The stock and fund fails since 2004 as a gauge of stress: how many securities are failing, against their own normal.

Pure arithmetic. The input is the table the SEC archive's bank keeps (justhodl-sec-ftd-history: one row a settlement
date since 22 March 2004, counts only). Nothing here asks anyone anything.

What is measured, for each series and each settlement date:
  avg     the mean of the last twenty settlement dates (a month) without the two highest and the two lowest,
          so a day that is odd for a reason of the calendar does not raise an alarm
  normal  the middle value of the 250 dates (a year) before that month
  x       avg / normal - "times normal"
  rank    the share of the five years before it (1,260 dates) whose avg was lower, 0..100
  level   0 normal, 1 elevated, 2 high, 3 extreme (LEVELS below)
A count of securities moves far less than a dollar balance does (the count at 10,000 shares or more has never
doubled its own normal), so its steps are a quarter, a half and double; dollars step at 1.5, 2 and 3 times. A slow
climb is caught by the five-year rank, and a rise of a handful of securities is not an alarm (STEPS below).

The series that means the same thing over the whole record is "failing 10,000 shares or more": until 15 September
2008 the SEC's files list nothing smaller. "All securities" starts on 16 September 2008.
"""
VERSION = "1.0.0"
CONTRACT = "fails-to-deliver-history.v1"
TABLE_CONTRACT = "sec-ftd-history.v1"
MONTH, YEAR, FIVE_YEARS = 20, 250, 1260
NEED_MONTH, NEED_YEAR, NEED_RANK = 15, 125, 500
RANK_ELEVATED, RANK_HIGH = 95, 100
# the steps of an alarm, by what is counted: times normal for elevated / high / extreme; the times normal a five-year
# rank of 95 / of 100 must have behind it; and how far above normal the month must stand at the least - a quarter
# more of thirty securities is seven securities, which is noise
STEPS = {
    "securities": {"elevated": 1.25, "high": 1.5, "extreme": 2.0, "rank_elevated_times": 1.1, "rank_high_times": 1.25, "least_rise": 25},
    "usd": {"elevated": 1.5, "high": 2.0, "extreme": 3.0, "rank_elevated_times": 1.3, "rank_high_times": 1.6, "least_rise": 1000000000},
}
TRIM = 2                     # dates left out at each end of the month before it is averaged
GAP = 5                      # two alarm stretches less than a week apart are one
LEVELS = ("normal", "elevated", "high", "extreme")
ALL_FROM = "2008-09-16"
# key, name, unit, what it is, measured (an alarm level is worked out for it)
SERIES = (
    ("n10k", "Failing 10,000 shares or more", "securities", "securities with a balance of 10,000 shares or more - the count that means the same thing since 2004", True),
    ("n", "All securities failing", "securities", "every security with a balance, however small - listed by the SEC from 16 September 2008", True),
    ("n5", "Failing 5 dates in a row", "securities", "at 10,000 shares or more on each of the last five settlement dates", True),
    ("n13", "Failing 13 dates in a row", "securities", "at 10,000 shares or more on each of the last thirteen settlement dates - Regulation SHO's close-out horizon", True),
    ("new", "New on the list that day", "securities", "at 10,000 shares or more today and not on the settlement date before", True),
    ("n100k", "Failing 100,000 shares or more", "securities", "the larger balances", False),
    ("n1m", "Failing a million shares or more", "securities", "the largest balances", False),
    ("sh10k", "Shares failing", "shares", "shares in balances of 10,000 or more", False),
    ("usd", "Dollars failing", "usd", "every listed balance at the SEC's reported price (the close of the day before); the files of 2004 carry no price", True),
)
MEASURED = tuple(s[0] for s in SERIES if s[4])
HEADLINE = ("n10k", "n5", "n13")       # the level of the gauge is the highest of these three
# rules that changed what a fail is or how the file is made: drawn as numbered marks on the long chart
MARKS = (
    ("2005-01-03", "Regulation SHO in force: locate before a short sale, close-out of long-standing fails, daily threshold lists"),
    ("2008-09-18", "SEC emergency order: a fail from a short sale must be closed out by the next morning (Rule 204T, permanent as Rule 204 in July 2009). From 16 September the SEC's file also lists every balance, not only 10,000 shares or more"),
    ("2017-09-05", "Settlement shortened from three days to two (T+2)"),
    ("2024-05-28", "Settlement shortened from two days to one (T+1)"),
)
# named stretches of market stress (trade dates; a fail shows on the settlement dates that follow)
EPISODES = (
    ("apr2025", "April 2025 tariff shock", "2025-04-03", "2025-04-11", "The largest two-day fall in US shares since March 2020, then the largest one-day rise since 2008."),
    ("aug2024", "August 2024 yen carry unwind", "2024-08-02", "2024-08-08", "The VIX above 60 on 5 August as leveraged yen-funded positions were cut."),
    ("mar2023", "March 2023 bank failures", "2023-03-09", "2023-03-24", "Silicon Valley Bank and Signature Bank fail; regional bank shares fall by a third."),
    ("jun2022", "June 2022 bear-market low", "2022-06-09", "2022-06-17", "The S&P 500 enters a bear market; the largest rate rise since 1994."),
    ("meme2021", "January 2021 short squeeze", "2021-01-22", "2021-02-05", "GameStop and other heavily shorted shares; brokers restrict buying on 28 January."),
    ("mar2020", "March 2020 crash", "2020-03-09", "2020-03-27", "Four market-wide trading halts in ten days; ETFs trade far from the value of their holdings."),
    ("dec2018", "December 2018 sell-off", "2018-12-14", "2018-12-28", "The worst December for US shares since 1931."),
    ("feb2018", "February 2018 volatility shock", "2018-02-02", "2018-02-09", "The VIX doubles in a day; products short volatility are wound up."),
    ("aug2015", "August 2015 ETF dislocation", "2015-08-20", "2015-08-28", "On 24 August over a thousand trading halts; many ETFs open far below the value of their holdings."),
    ("aug2011", "August 2011 downgrade", "2011-08-04", "2011-08-12", "The United States loses its AAA rating; four days of moves over four percent."),
    ("flash2010", "May 2010 flash crash", "2010-05-06", "2010-05-12", "The Dow falls nearly a thousand points in minutes; over twenty thousand trades cancelled."),
    ("lehman2008", "Lehman and the short-sale ban", "2008-09-15", "2008-10-10", "Lehman fails; short sales of financial shares banned 19 September to 8 October."),
    ("jul2008", "July 2008 emergency order", "2008-07-15", "2008-08-12", "The SEC requires borrowing before short sales of nineteen financial firms' shares."),
    ("bear2008", "Bear Stearns", "2008-03-10", "2008-03-20", "Bear Stearns is rescued over the weekend of 15 March."),
    ("aug2007", "August 2007 quant unwind", "2007-08-06", "2007-08-17", "Leveraged equity funds unwind together as the credit crunch begins."),
    ("may2006", "May 2006 sell-off", "2006-05-11", "2006-06-14", "Emerging markets and commodities fall sharply; US small caps drop a tenth."),
)


def series_from(key):
    return ALL_FROM if key == "n" else None


def column(table, key):
    """A series as the gauge reads it: "all securities" only from the date the SEC lists every balance."""
    dates, values = table["dates"], list(table["cols"][key])
    start = series_from(key)
    if start:
        values = [v if d >= start else None for d, v in zip(dates, values)]
    return values


def averages(values):
    """The month's level on each date: the mean of the last twenty dates without the two highest and the two lowest.

    One settlement date can stand far from its neighbours for a reason of the calendar and not of stress - the day
    after a bank holiday on which the exchanges were open (two days' trades settle together), an index
    reconstitution, a quarterly expiry. Leaving two dates out at each end keeps such a day from raising an alarm,
    and a rise that lasts three dates or more still moves the level at once.
    """
    out = []
    for i in range(len(values)):
        window = sorted(v for v in values[max(0, i - MONTH + 1):i + 1] if v is not None)
        if len(window) < NEED_MONTH:
            out.append(None)
            continue
        kept = window[TRIM:len(window) - TRIM]
        out.append(sum(kept) / len(kept))
    return out


def _middle(values):
    ordered = sorted(values)
    half = len(ordered) // 2
    return ordered[half] if len(ordered) % 2 else (ordered[half - 1] + ordered[half]) / 2.0


def normals(values):
    """For each date, the middle value of the 250 dates before its twenty-date month."""
    out = []
    for i in range(len(values)):
        window = [v for v in values[max(0, i - MONTH - YEAR + 1):max(0, i - MONTH + 1)] if v is not None]
        out.append(_middle(window) if len(window) >= NEED_YEAR else None)
    return out


def ranks(avg):
    """Share of the five years before a date whose monthly average was lower (0..100); None until two years are held."""
    import bisect
    out, window = [], []
    for i, value in enumerate(avg):
        if i > FIVE_YEARS and avg[i - FIVE_YEARS - 1] is not None:
            window.pop(bisect.bisect_left(window, avg[i - FIVE_YEARS - 1]))
        if value is None or len(window) < NEED_RANK:
            out.append(None)
        else:
            out.append(int(100 * bisect.bisect_left(window, value) / len(window)) if value <= window[-1] else 100)
        if value is not None:
            bisect.insort(window, value)
    return out


def level_of(x, rank, rise, unit="securities"):
    """0..3 from times normal, the five-year rank and how far above normal the month stands (None when not measurable)."""
    if x is None:
        return None
    step = STEPS[unit]
    if rise is None or rise < step["least_rise"]:
        return 0
    if x >= step["extreme"]:
        return 3
    if x >= step["high"] or (rank is not None and rank >= RANK_HIGH and x >= step["rank_high_times"]):
        return 2
    if x >= step["elevated"] or (rank is not None and rank >= RANK_ELEVATED and x >= step["rank_elevated_times"]):
        return 1
    return 0


def measure(values, unit="securities"):
    avg = averages(values)
    normal = normals(values)
    x = [None if a is None or not n else a / n for a, n in zip(avg, normal)]
    rank = ranks(avg)
    level = [level_of(t, r, None if a is None or n is None else a - n, unit) for t, r, a, n in zip(x, rank, avg, normal)]
    return {"avg": avg, "normal": normal, "x": x, "rank": rank, "level": level}


def stretches(dates, values, m, floor=1):
    """Runs of dates at or above a level; two runs less than GAP dates apart are one."""
    runs, start, last = [], None, None
    for i, lv in enumerate(m["level"]):
        if lv is not None and lv >= floor:
            if start is not None and i - last > GAP:
                runs.append((start, last))
                start = None
            if start is None:
                start = i
            last = i
    if start is not None:
        runs.append((start, last))
    out = []
    for a, b in runs:
        idx = [i for i in range(a, b + 1) if m["x"][i] is not None]
        top = max(idx, key=lambda i: m["x"][i])
        peak = max((i for i in range(a, b + 1) if values[i] is not None), key=lambda i: values[i])
        out.append({"from": dates[a], "to": dates[b], "dates": b - a + 1, "level": max(m["level"][i] or 0 for i in range(a, b + 1)),
                    "peak_x": round(m["x"][top], 2), "peak_x_date": dates[top], "peak": values[peak], "peak_date": dates[peak],
                    "rank": max((m["rank"][i] for i in idx if m["rank"][i] is not None), default=None), "open": b == len(dates) - 1})
    return out


def _round(values, places=None):
    if places is None:
        return [None if v is None else int(round(v)) for v in values]
    return [None if v is None else round(v, places) for v in values]


def reading(dates, values, m, i):
    before = next((values[j] for j in range(i - 1, -1, -1) if values[j] is not None), None)
    return {"date": dates[i], "value": values[i], "change": None if before is None or values[i] is None else values[i] - before,
            "avg": None if m["avg"][i] is None else round(m["avg"][i], 1), "normal": m["normal"][i],
            "x": None if m["x"][i] is None else round(m["x"][i], 2), "rank": m["rank"][i],
            "level": None if m["level"][i] is None else LEVELS[m["level"][i]]}


def episode_rows(dates, cols, measured):
    """Each named stretch: where the count stood, its highest date and how far above normal the month ran."""
    import bisect
    out = []
    for key, name, start, end, note in EPISODES:
        a = bisect.bisect_left(dates, start)
        b = bisect.bisect_right(dates, end) - 1
        row = {"id": key, "name": name, "from": start, "to": end, "note": note, "in_record": a < len(dates) and b >= a}
        if row["in_record"]:
            tail = min(len(dates) - 1, b + MONTH)          # a fail shows on the settlement dates after the trade
            row["series"] = {}
            for s in MEASURED:
                values, m = cols[s], measured[s]
                span = [i for i in range(a, tail + 1) if values[i] is not None]
                if not span:
                    continue
                top = max(span, key=lambda i: values[i])
                xs = [i for i in span if m["x"][i] is not None]
                best = max(xs, key=lambda i: m["x"][i]) if xs else None
                row["series"][s] = {"peak": values[top], "peak_date": dates[top],
                                    "x": None if best is None else round(m["x"][best], 2), "x_date": None if best is None else dates[best],
                                    "level": max((m["level"][i] or 0 for i in span), default=0)}
        out.append(row)
    return out


def desk(table, generated):
    """The published document. table: the bank's joined table (contract sec-ftd-history.v1)."""
    if table.get("contract") != TABLE_CONTRACT:
        raise ValueError("the bank's table is not the reviewed contract")
    dates = table["dates"]
    if len(dates) < 2000 or dates != sorted(set(dates)):
        raise ValueError("the bank's table is not a whole record in date order")
    cols = {s[0]: column(table, s[0]) for s in SERIES}
    for key, values in cols.items():
        if len(values) != len(dates):
            raise ValueError("column %s is not as long as the dates" % key)
    units = {s[0]: s[2] for s in SERIES}
    measured = {s: measure(cols[s], units[s]) for s in MEASURED}
    last = len(dates) - 1
    now = {s: reading(dates, cols[s], measured[s], last) for s in MEASURED}
    for s in ("n100k", "n1m", "sh10k"):
        now[s] = {"date": dates[last], "value": cols[s][last]}
    alarms = []
    for s in MEASURED:
        for run in stretches(dates, cols[s], measured[s]):
            alarms.append({"series": s, **run})
    alarms.sort(key=lambda a: (a["from"], a["series"]), reverse=True)
    top = max((measured[s]["level"][last] or 0) for s in HEADLINE)
    above = [s for s in MEASURED if (measured[s]["level"][last] or 0) >= 1]
    names = {s[0]: s[1] for s in SERIES}
    counts = {}
    for a in alarms:
        counts.setdefault(a["series"], {}).setdefault(str(a["level"]), 0)
        counts[a["series"]][str(a["level"])] += 1
    return {
        "contract": CONTRACT, "layer": "market-history", "version": VERSION, "generated_at": generated,
        "first": dates[0], "last": dates[last], "all_listed_from": ALL_FROM, "files": table.get("files"), "table_generated_at": table.get("generated_at"),
        "series": [{"key": k, "name": n, "unit": u, "what": w, "measured": m, "from": series_from(k) or next((d for d, v in zip(dates, cols[k]) if v is not None), None)} for k, n, u, w, m in SERIES],
        "dates": dates, "cols": cols,
        # the month's level of every series (the bold line on the chart); times normal, rank and alarm level of the measured ones
        "avg": {k: _round(measured[k]["avg"] if k in measured else averages(cols[k])) for k in cols},
        "measured": {s: {"x": _round(m["x"], 2), "rank": m["rank"], "level": "".join("-" if v is None else str(v) for v in m["level"])} for s, m in measured.items()},
        "now": now,
        "headline": {"date": dates[last], "level": LEVELS[top], "of": list(HEADLINE), "above_normal": [{"series": s, "name": names[s], "level": now[s]["level"], "x": now[s]["x"], "rank": now[s]["rank"]} for s in above]},
        "alarms": alarms, "alarm_counts": counts,
        "episodes": episode_rows(dates, cols, measured),
        "marks": [{"date": d, "text": t} for d, t in MARKS],
        "rules": {"month_dates": MONTH, "trimmed_each_end": TRIM, "year_dates": YEAR, "five_year_dates": FIVE_YEARS, "steps": STEPS,
                  "rank_elevated": RANK_ELEVATED, "rank_high": RANK_HIGH, "gap_dates": GAP, "levels": list(LEVELS), "headline": list(HEADLINE)},
        "thresholds": table.get("thresholds"), "sources": table.get("sources"),
        "investment_advice": False, "execution_eligible": False, "forecast_qualified": False,
    }


def summary(doc):
    """The few lines the desk document carries, so a page can show the gauge without loading the whole history."""
    return {"available": True, "first": doc["first"], "last": doc["last"], "level": doc["headline"]["level"], "above_normal": doc["headline"]["above_normal"],
            "now": {s: {k: doc["now"][s].get(k) for k in ("value", "x", "rank", "level")} for s in MEASURED},
            "dates": len(doc["dates"]), "key": "data/fails-to-deliver/market-history.json"}
