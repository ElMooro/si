"""Beats, misses and streaks for the S&P 500 (data/earnings-beats.json). Pure: no network, no AWS.

Built from the same per-company earnings history the season scorecard reads (Financial Modeling Prep /stable/earnings,
kept in the engine's private bank). Each company's reports are read in date order and every report gets an earnings
per share verdict and a revenue verdict (beat / in line to the cent / miss) against the analysts' average estimate.
A run counts reports in a row with the same verdict; an in-line report, a missing estimate or the other verdict ends it.
"""
from __future__ import annotations

from datetime import timedelta

import es_build as B

VERSION = "1.1.0"
COLS = 40                 # quarters kept per company for the heat map (10 years)
RECENT_DAYS = 100         # a report this recent counts as the company's latest flag
BEAT_RUN = 4              # "beating in a row" board starts at 4 reports
MISS_RUN = 2              # "missing in a row" board starts at 2 reports
RULES = {
    "verdict": "A beat is a reported figure above the analysts' average estimate, a miss is below it, in line is equal "
               "to the cent (revenue to the dollar). Earnings are the adjusted earnings per share analysts forecast.",
    "run": "A run counts the company's reports in a row with the same verdict, newest first. An in-line report, a "
           "missing estimate or the other verdict ends it. Runs use every report the company made, in or out of the index.",
    "season": B.RULES["season"],
    "members": "Each season's shares count only companies that were in the S&P 500 at the season's end.",
    "change": "Change on a year compares a season with the same season a year earlier; for years, the year's average "
              "with the year before.",
    "flags": "A company's flag is its newest report if it came in the last %d days." % RECENT_DAYS,
}


def r1(x):
    return round(x, 1) if x is not None else None


def pct(n, of):
    return round(100.0 * n / of, 1) if of else None


def walk(reps):
    """Each report with verdicts and the runs standing after it."""
    out = []
    eb = em = rb = rm = bb = 0
    for r in reps:
        ev, rv = B.verdict(r["ea"], r["ee"]), B.verdict(r["ra"], r["re"])
        eb = eb + 1 if ev == 1 else 0
        em = em + 1 if ev == -1 else 0
        rb = rb + 1 if rv == 1 else 0
        rm = rm + 1 if rv == -1 else 0
        bb = bb + 1 if ev == 1 and rv == 1 else 0
        out.append({"date": r["date"], "k": B.season_of(r["date"]), "ea": r["ea"], "ee": r["ee"], "ra": r["ra"],
                    "re": r["re"], "ev": ev, "rv": rv, "es": B.surprise(r["ea"], r["ee"]),
                    "rs": B.surprise(r["ra"], r["re"]), "eb": eb, "em": em, "rb": rb, "rm": rm, "bb": bb})
    return out


def build(members_now, changes, earnings, today, sectors_extra=None, cols=COLS, min_n=50):
    sectors_extra = sectors_extra or {}
    at = B.membership(members_now, changes)
    cur = B.season_of(today)
    first = B.FIRST_SEASON
    tday = B.d(today)
    hist = {}
    walked = {}
    for raw_t, rows in earnings.items():
        t = B.norm_ticker(raw_t)
        reps = [r for r in B.clean_reports(rows) if r["date"] <= today]
        w = walk(reps)
        walked[t] = w
        info = members_now.get(t) or {}
        sector = info.get("sector") or B.SECTOR_FROM_FMP.get(sectors_extra.get(t) or "", sectors_extra.get(t)) or "Unknown"
        taken = set()
        for x in w:
            k = x["k"]
            if k < first or k > cur or k in taken:
                continue
            if t not in at(min(B.season_end(k), tday)):
                continue
            taken.add(k)
            hist.setdefault(k, []).append((t, sector, x))

    # every season since 1996: shares of members beating, missing, on a run
    seasons = []
    for k in B.seasons_between(first, cur):
        xs = hist.get(k, [])
        n = len(xs)
        ne = sum(1 for _, _, x in xs if x["ev"] is not None)
        nr = sum(1 for _, _, x in xs if x["rv"] is not None)
        row = {"k": k, "label": B.season_label(k), "n": n, "running": k == cur,
               "beat": pct(sum(1 for _, _, x in xs if x["ev"] == 1), ne),
               "miss": pct(sum(1 for _, _, x in xs if x["ev"] == -1), ne),
               "rbeat": pct(sum(1 for _, _, x in xs if x["rv"] == 1), nr),
               "rmiss": pct(sum(1 for _, _, x in xs if x["rv"] == -1), nr),
               "both": pct(sum(1 for _, _, x in xs if x["ev"] == 1 and x["rv"] == 1), nr),
               "run4": pct(sum(1 for _, _, x in xs if x["eb"] >= BEAT_RUN), ne),
               "miss2": pct(sum(1 for _, _, x in xs if x["em"] >= MISS_RUN), ne),
               "run4_n": sum(1 for _, _, x in xs if x["eb"] >= BEAT_RUN),
               "miss2_n": sum(1 for _, _, x in xs if x["em"] >= MISS_RUN)}
        secs = {}
        for _, sec, x in xs:
            if sec != "Unknown" and x["ev"] is not None:
                secs.setdefault(sec, []).append(x)
        row["sectors"] = {sec: [len(v), pct(sum(1 for x in v if x["ev"] == 1), len(v)),
                                pct(sum(1 for x in v if x["ev"] == -1), len(v))] for sec, v in sorted(secs.items())}
        seasons.append(row)
    by_k = {s["k"]: s for s in seasons}
    for s in seasons:
        prev = by_k.get(B.season_add(s["k"], -4))
        for f in ("beat", "miss", "run4", "miss2", "rbeat"):
            s[f + "_yoy"] = r1(s[f] - prev[f]) if prev and s[f] is not None and prev[f] is not None and prev["n"] >= min_n else None

    years = {}
    for s in seasons:
        if s["n"] >= 2 * min_n and s["beat"] is not None and not s["running"]:
            years.setdefault(int(s["k"][:4]), []).append(s)
    year_rows = []
    for y in sorted(years):
        ss = years[y]

        def avg(f):
            v = [x[f] for x in ss if x[f] is not None]
            return r1(sum(v) / len(v)) if v else None
        year_rows.append({"year": y, "seasons": len(ss), "beat": avg("beat"), "miss": avg("miss"), "rbeat": avg("rbeat"),
                          "run4": avg("run4"), "miss2": avg("miss2")})
    for i, yr in enumerate(year_rows):
        prev = year_rows[i - 1] if i and year_rows[i - 1]["year"] == yr["year"] - 1 else None
        for f in ("beat", "miss", "run4", "miss2"):
            yr[f + "_yoy"] = r1(yr[f] - prev[f]) if prev and yr[f] is not None and prev[f] is not None else None

    # today's members, leaders (largest) first, each with its last `cols` seasons
    col_keys = B.seasons_between(B.season_add(cur, -(cols - 1)), cur)
    col_ix = {k: i for i, k in enumerate(col_keys)}
    recent_from = (tday - timedelta(days=RECENT_DAYS)).isoformat()
    companies = []
    for raw_t, info in members_now.items():
        t = B.norm_ticker(raw_t)
        w = walked.get(t) or []
        row = {"t": t, "name": info.get("name"), "sector": info.get("sector"), "mc": info.get("mc"), "n": len(w)}
        q = [None] * len(col_keys)
        for x in w:
            i = col_ix.get(x["k"])
            if i is not None:   # newest report of the season wins
                q[i] = [x["ev"], r1(x["es"]), x["rv"], r1(x["rs"])]
        row["q"] = q
        if w:
            x = w[-1]
            row["last"] = {"date": x["date"], "k": x["k"], "ev": x["ev"], "es": r1(x["es"]), "rv": x["rv"],
                           "rs": r1(x["rs"]), "ea": x["ea"], "ee": x["ee"], "ra": x["ra"], "re": x["re"]}
            row["recent"] = x["date"] >= recent_from
            row.update({"eb": x["eb"], "em": x["em"], "rb": x["rb"], "rm": x["rm"], "bb": x["bb"],
                        "lb": max(y["eb"] for y in w), "lm": max(y["em"] for y in w), "since": w[0]["date"]})
            last4 = [y["ev"] for y in w[-4:]]
            prev4 = [y["ev"] for y in w[-8:-4]]
            last12 = [y["ev"] for y in w[-12:] if y["ev"] is not None]
            row["b4"] = sum(1 for v in last4 if v == 1)
            row["b4_prev"] = sum(1 for v in prev4 if v == 1) if len(prev4) == 4 else None
            row["rate12"] = pct(sum(1 for v in last12 if v == 1), len(last12))
            if len(w) >= 2:
                p = w[-2]
                if x["ev"] != 1 and p["eb"] >= BEAT_RUN:
                    row["broke"] = p["eb"]
                if x["ev"] == 1 and p["em"] >= MISS_RUN:
                    row["turned"] = p["em"]
        companies.append(row)
    companies.sort(key=lambda r: (-(r.get("mc") or 0), r["t"]))
    for i, r in enumerate(companies):
        r["rank"] = i + 1

    def board(test, key):
        return [r["t"] for r in sorted((r for r in companies if test(r)), key=lambda r: (-key(r), r["rank"]))]
    boards = {
        "beating": board(lambda r: (r.get("eb") or 0) >= BEAT_RUN, lambda r: r["eb"]),
        "missing": board(lambda r: (r.get("em") or 0) >= MISS_RUN, lambda r: r["em"]),
        "both": board(lambda r: (r.get("bb") or 0) >= BEAT_RUN, lambda r: r["bb"]),
        "rev_missing": board(lambda r: (r.get("rm") or 0) >= MISS_RUN, lambda r: r["rm"]),
        "broke": board(lambda r: r.get("broke"), lambda r: r["broke"]),
        "turned": board(lambda r: r.get("turned"), lambda r: r["turned"]),
    }
    rec = [r for r in companies if r.get("recent")]
    flags = {"n": len(rec),
             "beat": sum(1 for r in rec if r["last"]["ev"] == 1), "miss": sum(1 for r in rec if r["last"]["ev"] == -1),
             "inline": sum(1 for r in rec if r["last"]["ev"] == 0),
             "rbeat": sum(1 for r in rec if r["last"]["rv"] == 1), "rmiss": sum(1 for r in rec if r["last"]["rv"] == -1)}
    longest = max(companies, key=lambda r: (r.get("eb") or 0, r.get("mc") or 0)) if companies else None
    return {
        "v": VERSION, "engine": "justhodl-earnings-season", "doc": "earnings-beats", "as_of": today,
        "current": cur, "current_label": B.season_label(cur), "cols": col_keys,
        "summary": {"members": len(companies), "with_history": sum(1 for r in companies if r["n"]),
                    "beating": len(boards["beating"]), "missing": len(boards["missing"]), "both": len(boards["both"]),
                    "rev_missing": len(boards["rev_missing"]),
                    "longest": {"t": longest["t"], "n": longest.get("eb") or 0} if longest else None,
                    "since": seasons[0]["k"] if seasons else None},
        "flags": flags, "boards": boards, "companies": companies, "seasons": seasons, "years": year_rows,
        "rules": RULES,
    }
