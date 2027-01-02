"""The Fed's securities held outright, as heat maps (pure: no network, no AWS).

Every level line of the H.4.1 the desk carries (securities-held-outright.html): the totals, Treasuries by type, and
Treasuries, mortgage-backed securities and agency debt by remaining maturity. For each: the latest Wednesday level, its
share of the total, its change over 1 to 260 weeks in dollars and percent, where that change stands in the line's own
record, the record high, the last 26 weeks one by one, month-ends and years since 1990. A line that starts in December
2002 reaches further back only where the Fed's long record (bought or held outright, 1914 to 2018) agrees with it where
both print (fh_common.splice). The totals come first in every table.
"""
from fh_common import Line, clean, month_ends, pct, rank_pct, rnd, splice, shift, d2

VERSION = "1.0.1"
CONTRACT = "soma-heat.v1"
WEEKS = [("w1", 1), ("w4", 4), ("w13", 13), ("w26", 26), ("w52", 52), ("w156", 156), ("w260", 260)]
HIST_FROM = "1990-01"
EPISODES_FROM = "1990-01-01"

# id, name, short, group, long-record pieces summed (joined before the line starts when they agree with it)
LINES = [
    ("WSHOSHO", "Securities held outright · total", "Total", "totals", ["RAGSOTBO"]),
    ("WSHOTSL", "Treasuries", "Treasuries", "totals", ["RAGSOTBO"]),
    ("WSHOMCB", "Mortgage-backed securities", "MBS", "totals", []),
    ("WSHOFADSL", "Federal agency debt", "Agency debt", "totals", []),
    ("H41RESPPALGASMRNWW", "Residential mortgage-backed securities", "Residential MBS", "totals", []),
    ("H41RESPPALGASMSNWW", "Commercial mortgage-backed securities", "Commercial MBS", "totals", []),
    ("WUPSHO", "Unamortized premiums on securities held outright", "Premiums", "totals", []),
    ("WUDSHO", "Unamortized discounts on securities held outright", "Discounts", "totals", []),
    ("WSHOBL", "Treasury bills", "Bills", "type", ["RAGSOUSB"]),
    ("RESPPALGUONNWW", "Treasury notes and bonds", "Notes and bonds", "type", ["RAGSOUSTN", "RAGSOUSTB"]),
    ("WSHONBNL", "Treasury nominal notes and bonds", "Nominal notes and bonds", "type", ["RAGSOUSTN", "RAGSOUSTB"]),
    ("WSHONBIIL", "Treasury inflation-indexed notes and bonds (TIPS)", "TIPS", "type", []),
    ("WSHOICL", "Treasury inflation compensation", "Inflation compensation", "type", []),
    ("TREAS15", "Treasuries maturing within 15 days", "Within 15 days", "tmat", []),
    ("TREAS1590", "Treasuries maturing in 16 to 90 days", "16 to 90 days", "tmat", []),
    ("TREAS911Y", "Treasuries maturing in 91 days to 1 year", "91 days to 1 year", "tmat", []),
    ("TREAS1T5", "Treasuries maturing in 1 to 5 years", "1 to 5 years", "tmat", []),
    ("TREAS5T10", "Treasuries maturing in 5 to 10 years", "5 to 10 years", "tmat", []),
    ("TREAS10Y", "Treasuries maturing in over 10 years", "Over 10 years", "tmat", []),
    ("MBS15", "Mortgage-backed securities maturing within 15 days", "Within 15 days", "mmat", []),
    ("MBS1690", "Mortgage-backed securities maturing in 16 to 90 days", "16 to 90 days", "mmat", []),
    ("MBS911Y", "Mortgage-backed securities maturing in 91 days to 1 year", "91 days to 1 year", "mmat", []),
    ("MBS1T5", "Mortgage-backed securities maturing in 1 to 5 years", "1 to 5 years", "mmat", []),
    ("MBS5T10", "Mortgage-backed securities maturing in 5 to 10 years", "5 to 10 years", "mmat", []),
    ("MBS10Y", "Mortgage-backed securities maturing in over 10 years", "Over 10 years", "mmat", []),
    ("FEDD15", "Federal agency debt maturing within 15 days", "Within 15 days", "amat", []),
    ("FEDD1690", "Federal agency debt maturing in 16 to 90 days", "16 to 90 days", "amat", []),
    ("FEDD911Y", "Federal agency debt maturing in 91 days to 1 year", "91 days to 1 year", "amat", []),
    ("FEDD1T5", "Federal agency debt maturing in 1 to 5 years", "1 to 5 years", "amat", []),
    ("FEDD5T10", "Federal agency debt maturing in 5 to 10 years", "5 to 10 years", "amat", []),
    ("FEDD10Y", "Federal agency debt maturing in over 10 years", "Over 10 years", "amat", []),
]
GROUPS = [("totals", "The totals"), ("type", "Treasuries by type"), ("tmat", "Treasuries by time left to maturity"),
          ("mmat", "Mortgage-backed securities by time left to maturity"), ("amat", "Federal agency debt by time left to maturity")]
# the parts of the total the composition chart stacks (they add up to the total, premiums and discounts aside)
PARTS = [("WSHOBL", "Bills"), ("WSHONBNL", "Nominal notes and bonds"), ("WSHONBIIL", "TIPS"), ("WSHOICL", "Inflation compensation"),
         ("WSHOMCB", "MBS"), ("WSHOFADSL", "Agency debt")]
NEEDED = sorted({x[0] for x in LINES} | {p for x in LINES for p in x[4]})
REQUIRED = ("WSHOSHO",)
# a week of the total is "buying" when it grew more than BUY% over 13 weeks (about 10% a year: well above the Fed's
# ordinary growth with currency before 2008), "shrinking" below SHRINK%; runs shorter than MIN_WEEKS merge into their neighbours
BUY, SHRINK, MIN_WEEKS = 2.5, -1.0, 8


def _summed(raw, ids):
    parts = [dict(raw.get(i) or []) for i in ids]
    if not parts or not all(parts):
        return []
    days = sorted(set(parts[0]).intersection(*parts[1:]))
    return [(d, sum(p[d] for p in parts)) for d in days]


def line_rows(raw, sid, long_ids):
    """the line's own prints, joined to the long record before its start when they agree."""
    own = clean(raw.get(sid) or [])
    note = None
    if own and long_ids:
        old = _summed(raw, long_ids) if len(long_ids) > 1 else clean(raw.get(long_ids[0]) or [])
        own, note = splice(own, old)
        if note:
            note["source"] = " + ".join(long_ids)
    return own, note


def change(L, weeks):
    """(dollar change, percent change) over `weeks` weeks before the latest print (the print must be within 10 days)."""
    if not len(L):
        return None, None
    then = L.back(7 * weeks, tolerance=10)
    if not then:
        return None, None
    now = L.last[1]
    return now - then[1], pct(now, then[1])


def history_of_changes(L, weeks):
    """every percent change over `weeks` weeks the line has printed (for the line's own record)."""
    out = []
    for d, v in L.rows:
        then = L.at(shift(d, 7 * weeks), tolerance=10)
        if then:
            p = pct(v, then[1])
            if p is not None:
                out.append(p)
    return sorted(out)


def episodes(L):
    """buying / steady / shrinking runs of the total since its start (13-week change)."""
    marks = []
    for d, v in L.rows:
        if d < EPISODES_FROM:                        # the long record reaches 1914; runs are told from 1990 on
            continue
        then = L.at(shift(d, 91), tolerance=10)
        p = pct(v, then[1]) if then else None
        if p is None:
            continue
        marks.append((d, v, "buying" if p >= BUY else ("shrinking" if p <= SHRINK else "steady")))
    runs = []
    for d, v, s in marks:
        if runs and runs[-1]["state"] == s:
            runs[-1].update(end=d, v1=v, weeks=runs[-1]["weeks"] + 1)
        else:
            runs.append({"state": s, "start": d, "end": d, "v0": v, "v1": v, "weeks": 1})
    merged = []
    for r in runs:                                   # short runs fold into the run before them
        if merged and r["weeks"] < MIN_WEEKS:
            merged[-1].update(end=r["end"], v1=r["v1"], weeks=merged[-1]["weeks"] + r["weeks"])
        elif merged and merged[-1]["state"] == r["state"]:
            merged[-1].update(end=r["end"], v1=r["v1"], weeks=merged[-1]["weeks"] + r["weeks"])
        else:
            merged.append(dict(r))
    out = []
    for r in merged:
        start_v = L.at(shift(r["start"], 91), tolerance=10)
        v0 = start_v[1] if start_v else r["v0"]
        out.append({"state": r["state"], "start": r["start"], "end": r["end"], "weeks": r["weeks"],
                    "from_bn": rnd(v0 / 1000, 1), "to_bn": rnd(r["v1"] / 1000, 1), "chg_bn": rnd((r["v1"] - v0) / 1000, 1),
                    "chg_pct": rnd(pct(r["v1"], v0), 1)})
    return out, (marks[-1][2] if marks else None)


def build(raw, now_iso):
    """raw: {FRED id: [[date, value], ...]} -> the soma-heat document."""
    total_rows, _ = line_rows(raw, "WSHOSHO", ["RAGSOTBO"])
    T = Line(total_rows)
    as_of = T.last[0]
    rows, missing = [], []
    for sid, name, short, group, long_ids in LINES:
        own, note = line_rows(raw, sid, long_ids)
        if not own:
            missing.append(sid)
            continue
        L = Line(own)
        d, v = L.last
        r = {"id": sid, "n": name, "s": short, "g": group, "date": d, "lvl": rnd(v / 1000, 2), "start": own[0][0],
             "stale": bool(as_of and (d2(as_of) - d2(d)).days > 10), "joined": note}
        tot = T.at(d, tolerance=3)
        r["share"] = rnd(100.0 * v / tot[1], 2) if tot and tot[1] else None
        r["d"], r["p"] = {}, {}
        for key, w in WEEKS:
            dd, pp = change(L, w)
            r["d"][key], r["p"][key] = rnd(None if dd is None else dd / 1000, 2), rnd(pp, 2)
        ye = L.at("%d-12-31" % (int(d[:4]) - 1), tolerance=10)
        r["d"]["ytd"] = rnd((v - ye[1]) / 1000, 2) if ye else None
        r["p"]["ytd"] = rnd(pct(v, ye[1]), 2) if ye else None
        r["rank"] = {}
        for key, w in (("w13", 13), ("w52", 52)):
            rec = history_of_changes(L, w)
            r["rank"][key] = rank_pct(rec, r["p"][key]) if len(rec) >= 52 else None
        hi = max(own, key=lambda x: x[1])
        r["hi"] = {"date": hi[0], "lvl": rnd(hi[1] / 1000, 2), "off_pct": rnd(pct(v, hi[1]), 2) if hi[1] > 0 else None}
        p13 = r["p"]["w13"]
        r["state"] = None if p13 is None else ("adding" if p13 >= 2 else ("cutting" if p13 <= -2 else "steady"))
        wk = own[-27:]
        r["wk"] = [rnd((b[1] - a[1]) / 1000, 2) for a, b in zip(wk, wk[1:])]
        r["wk_dates"] = [b[0] for b in wk[1:]] if sid == "WSHOSHO" else None
        me = month_ends(own, HIST_FROM)
        r["hist"] = [[m, rnd(x / 1000, 2)] for m, x in me]
        ys = {}
        for m, x in me:
            ys[m[:4]] = x
        years = sorted(ys)
        r["years"] = {}
        for i, y in enumerate(years):
            prev = ys.get(str(int(y) - 1))
            r["years"][y] = [rnd(ys[y] / 1000, 2), rnd(pct(ys[y], prev), 2) if prev is not None else None,
                             rnd((ys[y] - prev) / 1000, 2) if prev is not None else None]
        if r["wk_dates"] is None:
            del r["wk_dates"]
        rows.append(r)
    eps, now_state = episodes(T) if len(T) else ([], None)
    by = {r["id"]: r for r in rows}
    tot = by.get("WSHOSHO") or {}
    tsy, mbs, bills = by.get("WSHOTSL") or {}, by.get("WSHOMCB") or {}, by.get("WSHOBL") or {}
    words = {"buying": "buying (the Fed's holdings grew more than 2.5% in 13 weeks)",
             "shrinking": "shrinking (holdings fell more than 1% in 13 weeks)", "steady": "about steady over 13 weeks"}
    read = None
    if tot:
        read = "Week of %s: the Fed holds $%s bn of securities outright, %s $%s bn on a year (%s%%). Treasuries %s%% on a year, MBS %s%%, bills %s%%. The total is %s." % (
            tot["date"], _c(tot["lvl"]), "up" if (tot["d"].get("w52") or 0) >= 0 else "down", _c(abs(tot["d"].get("w52") or 0)),
            _s(tot["p"].get("w52")), _s((tsy.get("p") or {}).get("w52")), _s((mbs.get("p") or {}).get("w52")),
            _s((bills.get("p") or {}).get("w52")), words.get(now_state, "not rated"))
    return {"contract": CONTRACT, "version": VERSION, "generated_at": now_iso, "as_of": as_of, "unit": "USD bn",
            "groups": [{"k": k, "n": n} for k, n in GROUPS], "parts": [{"id": i, "n": n} for i, n in PARTS],
            "windows": [k for k, _ in WEEKS] + ["ytd"], "rows": rows, "episodes": eps, "state": now_state, "read": read,
            "rules": {"buy_13w_pct": BUY, "shrink_13w_pct": SHRINK, "min_weeks": MIN_WEEKS, "row_state": "adding / cutting: 13-week change of 2% or more either way"},
            "missing": missing, "source": "FRED, the Fed's H.4.1 (Factors affecting reserve balances), Wednesday levels; long record 1914-2018 joined where it agrees"}


def _c(v):
    return "{:,.1f}".format(v) if v is not None else "?"


def _s(v):
    return ("+" if v > 0 else "") + "%.1f" % v if v is not None else "?"
