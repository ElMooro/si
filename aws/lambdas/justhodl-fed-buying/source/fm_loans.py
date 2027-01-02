"""The Discount Window and the Fed's emergency lending programmes, week by week.

Khalid, 2027-01-01: "Also add Discount Window borrowing and emergency liquidity facility loans".  Pure functions over the weekly
lines of the Federal Reserve's balance sheet release (H.4.1, and H.3 before December 18, 2002), kept by FRED.  Wednesday levels,
weekly averages before December 2002.  The Fed gives these once a week only; who borrowed comes out about two years later.
Where a programme of 2020 bought through a company of its own, the line is the Fed's loan to that company, without the Treasury's
money in it.  Everything leaves in billions of dollars."""
import bisect
from datetime import date, timedelta

START, LEVELS = "1996-01-03", "2002-12-18"                          # first Wednesday shown; from here the release gives Wednesday levels
WINDOW = (("WLCFLPCL", "primary", "Sound banks"), ("WLCFLSCL", "secondary", "Troubled banks"), ("WLCFLSECL", "seasonal", "Small farm and resort banks"))
OLD_WINDOW = "BORROWW"                                             # all borrowing at the window, weekly averages since 1975
TOTAL, RATE = "WLCFLL", "DPCREDIT"                                 # every loan of the release's "Loans" line; the window's rate
# id, name, years, lines added up, part of the release's "Loans" line, what it was
PROGRAMMES = (
    ("taf", "Term Auction Facility", "2007 to 2010", ("RESPPALTNWW",), False, "Loans of a month or three, auctioned to banks that shunned the discount window."),
    ("pdcf08", "Primary Dealer Credit Facility", "2008 to 2010", ("H0RESPPALDDNWW",), True, "Overnight loans to Wall Street dealers after Bear Stearns failed."),
    ("amlf", "Money fund liquidity facility", "2008 to 2010", ("H0RESPPALDFNWW",), True, "Loans to banks that bought commercial paper from money funds facing withdrawals."),
    ("aig", "Loans to AIG", "2008 to 2011", ("H0RESPPALDGNWW",), True, "The rescue of the insurer."),
    ("cpff08", "Commercial Paper Funding Facility", "2008 to 2010", ("H0RESPPAACHNWW",), False, "Company IOUs bought when nobody else would."),
    ("maiden", "Maiden Lane (Bear Stearns and AIG assets)", "2008 to 2018", ("WAML1L", "WAML2L", "WAML3L"), False, "Assets taken over so that others could be rescued."),
    ("talf09", "Asset-backed loan facility", "2009 to 2014", ("WLCFTALFL",), True, "Loans against car, card and student debt."),
    ("pdcf20", "Primary Dealer Credit Facility", "2020 to 2021", ("H41RESPPALDHNWW",), True, "Loans to Wall Street dealers in the pandemic."),
    ("mmlf", "Money fund liquidity facility", "2020 to 2021", ("H41RESPPALDBNWW",), True, "Loans to banks that bought assets from money funds."),
    ("cpff20", "Commercial Paper Funding Facility", "2020 to 2021", ("H41RESPPALDOBNWW",), False, "Company IOUs again."),
    ("ccf", "Corporate bond facilities", "2020 to 2021", ("H41RESPPALDOC2NWW",), False, "Company bonds and bond funds, the first time ever."),
    ("ppplf", "Paycheck Protection lending", "2020 to now", ("H41RESPPALDJNWW",), True, "Loans to banks against the government's small business loans."),
    ("mlf", "Loans to states and cities", "2020 to 2023", ("H41RESPPALDODNWW",), False, "The Municipal Liquidity Facility."),
    ("main", "Main Street lending", "2020 to 2025", ("H41RESPPALDOENWW",), False, "Loans to midsize companies."),
    ("talf20", "Asset-backed loan facility", "2020 to 2024", ("H41RESPPALDOTAL2NWW",), False, "Loans against consumer and business debt."),
    ("btfp", "Bank Term Funding Program", "2023 to 2025", ("H41RESPPALDKNWW",), True, "One-year loans to banks against bonds at face value after Silicon Valley Bank failed."),
    ("bridge", "Loans behind failed banks", "2023", ("WLCFOCEL",), True, "Loans to the FDIC's bridge banks of 2023: Silicon Valley, Signature and First Republic."),
)
IDS = tuple(x[0] for x in WINDOW) + (OLD_WINDOW, TOTAL, RATE) + tuple(i for p in PROGRAMMES for i in p[3])


ENDED = {"talf09": "2020-01-01"}                                   # from July 2020 that line repeats the loans of the second facility, which has a line of its own (ops 17927)


def r3(v, n=3):
    return None if v is None else round(v, n) + 0.0


def add(d, n):
    return (date.fromisoformat(d) + timedelta(days=n)).isoformat()


def at(rows, d, late=10):
    i = bisect.bisect_right([r[0] for r in rows], d) - 1
    return rows[i][1] if i >= 0 and (date.fromisoformat(d) - date.fromisoformat(rows[i][0])).days <= late else None


def summed(parts):
    """{day: sum} over several lines; a line that ended or had not begun counts as nothing"""
    out = {}
    for p in parts:
        for d, v in p:
            out[d] = out.get(d, 0.0) + v
    return out


def moves(rows):
    """the newest reading, its changes, the most ever and how it ranks among all weeks since 1996"""
    d, v = rows[-1]
    q = {k: at(rows, add(d, -n)) for k, n in (("w1", 7), ("w4", 28), ("w13", 91), ("w52", 364))}
    top, vals = max(rows, key=lambda r: r[1]), sorted(r[1] for r in rows)
    return {"d": d, "bn": r3(v), "peak": [r3(top[1]), top[0]], "rank": round(100 * bisect.bisect_right(vals, v) / len(vals)), **{k: None if x is None else r3(v - x) for k, x in q.items()}, "ago": r3(q["w52"]), "most_since": next((x[0] for x in reversed(rows[:-1]) if x[1] >= v), None)}


def waves(rows, floor, most=12):
    """the times borrowing jumped: weeks at twice the usual of the year before and at least `floor`, joined when less than a quarter apart"""
    out = []
    for i in range(52, len(rows)):
        d, v = rows[i]
        usual = sorted(r[1] for r in rows[i - 52:i])[26]
        if v < floor or v < 2 * usual:
            continue
        if out and (date.fromisoformat(d) - date.fromisoformat(out[-1]["to"])).days <= 91:
            out[-1].update(to=d, weeks=out[-1]["weeks"] + 1)
            if v > out[-1]["bn"]:
                out[-1].update(bn=r3(v, 2), d=d)
        else:
            out.append({"from": d, "to": d, "d": d, "bn": r3(v, 2), "usual": r3(usual, 2), "weeks": 1})
    return sorted(sorted(out, key=lambda x: -x["bn"])[:most], key=lambda x: x["d"], reverse=True)


def build(fred, now, notes, read):
    """(document with its weekly history); fred: {line: [[day, value in millions]]}"""
    bn = lambda k: [[d, v / 1e3] for d, v in fred.get(k) or []]  # noqa: E731
    part = {n: bn(i) for i, n, _t in WINDOW}
    if min(len(v) for v in part.values()) < 1000 or len(bn(OLD_WINDOW)) < 1000 or len(bn(TOTAL)) < 1000:
        raise RuntimeError("a line of the discount window is missing")
    new = summed(part.values())
    window = [r for r in bn(OLD_WINDOW) if START <= r[0] < LEVELS] + [[d, new[d]] for d in sorted(new)]
    progs, lines = [], {}
    for i, n, era, ids, _in, say in PROGRAMMES:
        if not all(fred.get(x) for x in ids):
            notes["programme " + i] = "not read"
            continue
        got = summed(bn(x) for x in ids)
        rows = [[d, got[d]] for d in sorted(got) if d < ENDED.get(i, "9")]
        use = [r for r in rows if r[1] >= 0.0005]
        if not use:
            continue
        top = max(rows, key=lambda r: r[1])
        lines[i] = dict(map(tuple, rows))
        progs.append({"id": i, "n": n, "era": era, "say": say, "now": r3(rows[-1][1]) if rows[-1][0] == window[-1][0] else 0.0, "peak": [r3(top[1], 2), top[0]], "first": use[0][0], "last": use[-1][0]})
    days = [d for d, _v in window]
    rescue = [[d, sum(l.get(d, 0.0) for l in lines.values())] for d in days if d >= LEVELS]
    loans = dict(map(tuple, bn(TOTAL)))
    inside = [x[0] for x in PROGRAMMES if x[4] and x[0] in lines]
    off = [d for d in loans if d in new and abs(loans[d] - new[d] - sum(lines[i].get(d, 0.0) for i in inside)) > 0.05]
    rate = fred.get(RATE) or []
    steps = [r for i, r in enumerate(rate) if not i or rate[i - 1][1] != r[1]]
    hist = {"d": days, "window": [r3(v) for _d, v in window], "rescue": [None] * (len(days) - len(rescue)) + [r3(v) for _d, v in rescue], "by": {i: [r3(l.get(d)) if l.get(d) else 0 for d in days[len(days) - len(rescue):]] for i, l in lines.items()}}
    year = lambda rows: [[y, r3(max(q, key=lambda r: r[1])[1], 2), max(q, key=lambda r: r[1])[0], r3(sum(r[1] for r in q) / len(q), 2), r3(q[-1][1], 2)] for y in range(1996, int(days[-1][:4]) + 1) for q in [[r for r in rows if r[0][:4] == str(y)]] if q]  # noqa: E731
    return {"generated_at": now, "as_of": days[-1], "window": {**moves(window), "parts": [[n, t, r3(part[n][-1][1])] for _i, n, t in WINDOW], "rate": [rate[-1][1], rate[-1][0], steps[-1][0]] if rate else None, "waves": waves(window, 1.0), "years": year(window), "from": window[0][0]},
            "rescue": {**moves(rescue), "waves": waves(rescue, 5.0), "years": year(rescue), "from": rescue[0][0]}, "programmes": progs,
            "checks": {"weeks": sum(1 for d in loans if d in new), "same": sum(1 for d in loans if d in new) - len(off), "off": sorted(off)[-6:]}, "history": hist, "read": read, "notes": notes}
