"""fd_build -- turns the record and today's readings into the document the page draws: one row a date, who may have to trade,
how much, what history says about it and what that means for someone who holds stocks. Pure, no I/O."""
from datetime import date, timedelta

import fd_core as C
import fd_size as Z
import fd_test as T
import flow_calendar as D
import strict_test as ST

r = C.r
MARKETS = {"SPX": "S&P 500", "SPY": "S&P 500 fund (SPY)", "NDX": "Nasdaq 100", "QQQ": "Nasdaq 100 fund (QQQ)", "IWM": "Russell 2000 fund (IWM)"}
# totals of funds that publish no daily books, with the day they were counted
BALANCED = {"bn": 1804.4, "on": "2026-10", "src": "Investment Company Institute", "url": "https://www.ici.org/research/stats/trends_10_26"}
TARGET = {"bn": 5300, "on": "2026-06", "src": "Sway Research, via 401k Specialist", "url": "https://401kspecialistmag.com/mutual-fund-and-cit-assets-grow-11-to-reach-5-3t/"}
# what others published for one date; a row is shown only while its date is ahead
OUTSIDE = [
    {"for": "2026-12-31", "kind": "size", "who": "Goldman Sachs model", "bn": 63, "what": "US pension plans buying US stocks", "said": "2026-12-18", "via": "Cardano Capital", "url": "https://cardanocapital.substack.com/p/pension-fund-rebalancing-how-why"},
    {"for": "2026-12-31", "kind": "size", "who": "JPMorgan strategists", "bn": 140, "what": "all large mixed holders, stocks worldwide", "said": "2026-12-17", "via": "24/7 Wall St.", "url": "https://247wallst.com/investing/2026/12/18/140-billion-of-stock-buying-could-be-coming-before-year-end-jpmorgan-says/"}]
REPORTED = {"2026-12-31": {"who": "SpotGamma", "put": 7245, "contracts": 22000, "said": "2026-12-20", "url": "https://spotgamma.com/why-spx-7250-matters-into-year-end/"}}
STUDY = {"title": "The Unintended Consequences of Rebalancing", "by": "Harvey, Mazzoleni and Melone, 2025", "url": "https://www.nber.org/papers/w33554"}


def pct(x, n=1):
    return "%+.*f%%" % (n, x)


def money(x):
    a = abs(x)
    return "$%.1f trillion" % (a / 1000) if a >= 1000 else "$%.0f billion" % a


def nice(d):
    d = date.fromisoformat(d) if isinstance(d, str) else d
    return "%s %d" % (("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")[d.month - 1], d.day)


# ------------------------------------------------------------------------------------------------ the month's gap, today
def reading(S, B, fit, stats, today_close):
    """the running gap for the coming month-end. It is final once the session five before the end has closed"""
    last = date.fromisoformat(today_close)
    end = D.month_end(last.year, last.month)
    if last >= end:
        y, m = D.add_month(last.year, last.month, 1)
        end = D.month_end(y, m)
    y0, m0 = D.add_month(end.year, end.month, -1)
    start = D.month_end(y0, m0).isoformat()
    read_day = D.shift(end, -T.CUT)
    i0, n = S.pos.get(start), len(S.days) - 1
    if i0 is None:
        return None
    j = S.pos.get(read_day.isoformat(), n) if last >= read_day else n
    gap = C.spread(S.ret(i0, j), B.ret(i0, j))
    if gap is None:
        return None
    lo, hi = stats["cuts"][0] / 100, stats["cuts"][1] / 100
    side = "lagged" if gap <= lo else "led" if gap >= hi else "middle"
    q = end.month % 3 == 0
    out = {"date": end.isoformat(), "kind": "year" if end.month == 12 else "quarter" if q else "month", "from": start, "read_on": read_day.isoformat(), "final": last >= read_day,
           "through": S.days[j], "stocks": r(100 * S.ret(i0, j)), "bonds": r(100 * B.ret(i0, j)), "gap": r(100 * gap), "side": side, "cuts": stats["cuts"],
           "expected": r(100 * T.expect(fit, gap)), "typical_miss": r(100 * fit["sd"], 1), "sessions_left": D.sessions(last, end)}
    if last > read_day:
        out["since"] = {"stocks": r(100 * S.ret(j, n)), "bonds": r(100 * B.ret(j, n)), "spread": r(100 * C.spread(S.ret(j, n), B.ret(j, n)))}
    if q:
        q0 = S.pos.get(D.prior_quarter_end(end).isoformat())
        if q0 is not None:
            out["quarter"] = {"from": S.days[q0], "stocks": r(100 * S.ret(q0, n)), "bonds": r(100 * B.ret(q0, n)), "gap": r(100 * C.spread(S.ret(q0, n), B.ret(q0, n))), "s": S.ret(q0, n), "b": B.ret(q0, n)}
    return out


def record(S, B, P, extra):
    """everything the history says, with the rule set on 1996-2010 and judged on 2011 to today"""
    rows = [q for q in T.month_rows(S, B) if q["d"] >= "1990"]
    early = T.gap_stats(T.era(rows, "early"))
    cuts = [c / 100 for c in early["cuts"]]
    late = T.gap_stats(T.era(rows, "late"), cuts)
    calm = [q for q in rows if q["d"][:4] not in ("2008", "2009", "2020") and q["d"] >= "1996"]
    cc, ct = C.corr([q["gap"] for q in calm], [q["x"] for q in calm])
    fit = T.line_of(rows)
    net = T.switch_rows([q for q in rows if q["d"] >= "1996"], early["cuts"], lambda d: ST.cost_per_side("funds", d))
    strict = {"kind": "funds", "survivor": "free", "costs": "funds cost table", "whole": ST.period(net, "1996", "9999"), "early": ST.period(net, "1996", "2010-12"), "late": ST.period(net, "2011-01", "9999"),
              "note": "A 60/40 mix that goes to all stocks for a month's last five sessions after stocks lagged, and to 20% stocks after they led."}
    strict["verdict"], strict["cuts_risk"] = ST.verdict(strict), ST.cuts_risk(strict)
    strict["words"] = ST.words(strict).replace("the field", "a plain 60/40 mix").replace("names and prices as they were at the time", "index levels, nothing left out")
    table = T.calendar_table([("SPX", "S&P 500", P)] + [(i, n, ln) for i, n, ln in extra if i in ("NDX", "RUT", "UST")])
    # who beat whom around the same dates
    by = {i: (n, ln) for i, n, ln in extra}
    for i, minus, which, a, b, words in (
            ("LOSERS", S, "year_end", -5, 0, "last 5 sessions of a year"), ("LOSERS", S, "year_end", 0, 5, "first 5 sessions of a year"), ("LOSERS5", S, "year_end", 0, 10, "first 10 sessions of a year"),
            ("TINY", S, "quarter_end", -1, 0, "last day of a quarter"), ("TINY", S, "year_end", 0, 10, "first 10 sessions of a year"),
            ("WINNERS", by.get("LOSERS", (0, None))[1], "quarter_end", -5, 0, "last 5 sessions of a quarter"), ("WINNERS", by.get("LOSERS", (0, None))[1], "year_end", -1, 0, "last day of a year")):
        if i in by and minus is not None:
            t = C.event_test(by[i][1], T.dates_index(S.days, which), a, b, minus)
            table.append({"dates": which, "from": a, "to": b, "words": words, "id": i, "name": by[i][0], "versus": "last year's losers" if i == "WINNERS" else "the S&P 500", **t})
    n_tests = len([x for x in table if x["verdict"] != "too_short"])
    paths = {w: {"spx": T.path(P, T.dates_index(S.days, w))} for w in ("quarter_end", "year_end", "opex_q", "opex_m")}
    anyday = {n: r(100 * C.mean([v for v in (S.ret(i, i + 1) for i in range(len(S.days) - 1) if y0 <= int(S.days[i][:4]) <= y1) if v is not None]), 3) for n, y0, y1 in C.ERAS}
    return {"rows": rows, "fit": fit, "doc": {
        "gap": {"early": early, "late": late, "without_crises": {"n": len(calm), "corr": r(cc), "t": r(ct, 1), "left_out": "2008, 2009 and 2020"}, "quarter_adds": T.quarter_adds(rows),
                "months": [[q["d"], r(100 * q["gap"]), r(100 * q["x"]), r(100 * q["s"]), 1 if q["q"] else 0] for q in rows], "study": STUDY},
        "strict": strict, "table": table, "tests": n_tests, "by_luck": r(n_tests * 0.05 * 0.05 / 2, 1), "paths": paths, "any_day": anyday}}


# ------------------------------------------------------------------------------------------------ expiries
def expiries(chains, today, months=13):
    """[(date, totals by market)] for the big dates, from the day's stored option chains. Totals only"""
    out = []
    want = {}
    for y, m in D.months_from(today, months):
        want.setdefault(D.expiry(y, m).isoformat(), "opex_q" if m % 3 == 0 else "opex_m")
        want[D.month_end(y, m).isoformat()] = "quarter_end" if m % 3 == 0 else "month_end"
    have = {}
    for u, d in chains.items():
        for iso, rows in d["exp"]:
            have.setdefault(iso, {})[u] = rows
    all_gamma, all_total = {}, 0.0
    sizes = {}
    for iso, us in have.items():
        if iso < today.isoformat():
            continue
        sizes[iso] = {u: Z.expiry_size(rows, chains[u]["spot"], today, iso) for u, rows in us.items()}
        for u, v in sizes[iso].items():
            all_total += v["total"]
            if u in ("SPX", "SPY"):
                all_gamma[iso] = all_gamma.get(iso, 0.0) + abs(v["gamma"])
    g_all = sum(all_gamma.values()) or None
    for iso in sorted(want):
        v = sizes.get(iso)
        if not v or iso < today.isoformat():
            continue
        tot = sum(x["total"] for x in v.values())
        sp = {k: sum(v[u][k] for u in ("SPX", "SPY") if u in v) for k in ("calls", "puts", "total", "delta", "gamma", "financing")}
        out.append({"date": iso, "kind": want[iso], "sessions": D.sessions(today, date.fromisoformat(iso)), "total_bn": r(tot, 0), "delta_bn": r(sum(x["delta"] for x in v.values()), 0),
                    "financing_bn": r(sum(x["financing"] for x in v.values()), 0), "spx": {k: r(x, 1 if k == "gamma" else 0) for k, x in sp.items()},
                    "gamma_share": r(100 * all_gamma.get(iso, 0) / g_all, 0) if g_all else None,
                    "by": [{"id": u, "name": MARKETS.get(u, u), "calls_bn": r(v[u]["calls"], 0), "puts_bn": r(v[u]["puts"], 0), "total_bn": r(v[u]["total"], 0), "delta_bn": r(v[u]["delta"], 0)} for u in MARKETS if u in v],
                    "boxes": v.get("SPX", {}).get("boxes") or []})
    return out, {"all_bn": r(all_total, 0), "dates": len(sizes)}


def strike_map(chains, iso, today):
    """calls and puts by 25-point step of the S&P 500 (index options, plus SPY at a tenth), for one expiry"""
    out = {}
    for u, scale in (("SPX", 1.0), ("SPY", None)):
        d = chains.get(u)
        rows = d and dict(d["exp"]).get(iso)
        if not rows:
            continue
        sc = scale or chains["SPX"]["spot"] / d["spot"]
        for k, (c, p) in Z.strikes(rows, d["spot"], 25, scale=sc).items():
            o = out.setdefault(k, [0.0, 0.0])
            o[0] += c
            o[1] += p
    return [[k, r(out[k][0] / 1000, 1), r(out[k][1] / 1000, 1)] for k in sorted(out)]


# ------------------------------------------------------------------------------------------------ holders
def holders(rd, books, share, quarter):
    """who may have to trade at the coming month-end or quarter-end; plus is buying US stocks, minus selling"""
    s, b = rd["stocks"] / 100, rd["bonds"] / 100
    out = []
    if quarter:
        p = Z.pension(books, share, quarter["s"], quarter["b"])
        out.append({"who": "US pension plans", "low": min(p["usual_bn"], p["full_bn"]), "high": max(p["usual_bn"], p["full_bn"]), "usual": p["usual_bn"], "basis": "Fed books",
                    "how": "Plans hold %s, %.0f%% of it in stocks. Going all the way back to that mix takes the larger figure; since 2011 they traded about %.0f%% of it within the quarter. They also sell about %s a quarter to pay pensions." % (money(p["money_bn"]), p["stock_share_pct"], p["share_pct"], money(p["every_quarter_bn"])), "books": p})
    else:
        p = Z.pension(books, share, s, b)
        out.append({"who": "US pension plans", "low": min(p["usual_bn"], p["full_bn"]), "high": max(p["usual_bn"], p["full_bn"]), "usual": p["usual_bn"], "basis": "Fed books",
                    "how": "The same sum on this month's moves alone; many plans wait for the quarter.", "books": p})
    x = Z.mixed(BALANCED["bn"], .6, s, b)
    out.append({"who": "Balanced mutual funds", "low": min(0, r(x, 0)), "high": max(0, r(x, 0)), "usual": r(x, 0), "basis": "industry total",
                "how": "%s in funds that hold both, taken as 60% stocks (%s, %s). On the month's moves, all the way back.".replace("60%", "60%%") % (money(BALANCED["bn"]), BALANCED["src"], BALANCED["on"]), "url": BALANCED["url"]})
    y = Z.mixed(TARGET["bn"], .65, s, b)
    out.append({"who": "Target-date retirement funds", "low": min(0, r(y, 0)), "high": max(0, r(y, 0)), "usual": None, "basis": "industry total",
                "how": "%s, taken as 65%% stocks (%s, %s). Most of them trade back within days of a move and steer new savings the same way, so little is left for the date itself." % (money(TARGET["bn"]), TARGET["src"], TARGET["on"]), "url": TARGET["url"]})
    out.append({"who": "Norway's, Japan's and Switzerland's state funds", "low": None, "high": None, "usual": None, "basis": "not published", "how": "They trade back too, but publish neither the dates nor the sizes in time. JPMorgan's outside figure includes them."})
    return out


def lean_words(rd, late, early):
    m = {"lagged": "Stocks lagged Treasuries by %.1f points this month, enough for funds with a fixed mix to have to buy." % -rd["gap"],
         "led": "Stocks beat Treasuries by %.1f points this month, enough for funds with a fixed mix to have to sell." % rd["gap"],
         "middle": "Stocks are %.1f points %s Treasuries this month, too little for a push either way." % (abs(rd["gap"]), "ahead of" if rd["gap"] >= 0 else "behind")}[rd["side"]]
    p = late[rd["side"]]
    h = "After months like this one the S&P 500 returned %s on average in the last five sessions since 2011 (up %.0f%% of the time, %d months), against %s in all months." % (pct(p["s"]), p["s_up"], p["n"], pct(late["all"]["s"]))
    return m, h


def action(rd):
    if rd["side"] == "lagged":
        return "If you planned to buy stocks anyway, history favored doing it before the last five sessions of the month. It is no reason to hold more stock than you want to keep."
    if rd["side"] == "led":
        return "If you planned to trim stocks or add bonds anyway, history favored doing it before the last five sessions of the month. It is no reason to sell a holding you want to keep."
    return "Nothing here is a reason to buy, trim or wait. Go by your own plan and the market rules."


def events(today, rd, hold, exps, rec, outside):
    """one row a dated thing: what it is, who, size, what history says"""
    ex = {e["date"]: e for e in exps}
    T_ = {(x["dates"], x["from"], x["to"], x["id"]): x for x in rec["table"]}
    out = []
    for e in D.coming(today, 8):
        k, x = e["kind"], ex.get(e["date"])
        row = dict(e, size=None, grade="none", lean=None)
        if k in ("quarter_end", "month_end"):
            if rd and e["date"] == rd["date"]:
                row["lean"] = {"lagged": "buying", "led": "selling", "middle": None}[rd["side"]]
                row["grade"] = "tested"
                p = hold[0]
                row["size"] = {"low": p["low"], "high": p["high"], "what": "US pension plans, stocks to %s" % ("buy" if (p["high"] or 0) > 0 else "sell"), "estimate": True}
                row["says"] = lean_words(rd, rec["gap"]["late"], rec["gap"]["early"])[0]
            else:
                row["says"] = "The reading for this date starts once the month before it ends."
        elif k in ("opex_q", "opex_m"):
            a, b = T_.get((k, -1, 0, "SPX")), T_.get((k, 0, 5, "SPX"))
            row["says"] = ("On the day the S&P 500 moved %s on average since 2011 and %s in 1996-2010; in the week after %s and %s. Too close to ordinary days to act on." % (
                pct(a["late"]["mean"], 2), pct(a["early"]["mean"], 2), pct(b["late"]["mean"], 2), pct(b["early"]["mean"], 2))) if a and b and a["late"] and b["late"] and a["early"] and b["early"] else ""
            nq = T_.get((k, -1, 0, "NDX"))
            if nq and nq["verdict"] == "holds":
                row["says"] += " The Nasdaq 100 did a little %s than usual on these days in both periods (%s against %s since 2011)." % ("worse" if nq["late"]["mean"] < nq["late"]["base"] else "better", pct(nq["late"]["mean"], 2), pct(nq["late"]["base"], 2))
        elif k == "vix":
            row["says"] = "The final price comes from one morning auction. No test here, because the auctions' history is not free."
        else:
            row["says"] = "Funds that copy the index trade at that close. The names that join and leave move most; the index itself hardly does."
        if x and k not in ("index", "vix"):
            row["options"] = {"total_bn": x["total_bn"], "delta_bn": x["delta_bn"], "financing_bn": x["financing_bn"], "gamma_share": x["gamma_share"]}
        row["outside"] = [o for o in outside if o["for"] == e["date"]] if k in ("quarter_end", "month_end") else []
        out.append(row)
    # options that end on a quarter's or month's last day are part of that day's row
    return out


def expiry_words(e):
    s = e["spx"]
    side = "more calls than puts" if s["calls"] > 1.15 * s["puts"] else "more puts than calls" if s["puts"] > 1.15 * s["calls"] else "calls and puts about equal"
    return "%s of options end, %s of it moving with the market today. In S&P 500 options there are %s." % (money(e["total_bn"]), money(e["delta_bn"]), side)


def headline(rd, exps):
    m = {"lagged": "%s: funds with a fixed mix are likely buyers of stocks", "led": "%s: funds with a fixed mix are likely sellers of stocks", "middle": "%s: no strong push from funds that go back to their mix"}[rd["side"]]
    name = {"year": "Year-end, %s", "quarter": "Quarter-end, %s", "month": "Month-end, %s"}[rd["kind"]] % nice(rd["date"])
    return m % name


UNKNOWN = [
    "The day a pension plan trades. The Fed counts whole quarters, three months late, so the sizes are estimates from the last published books.",
    "Which side of an option a dealer holds. Exchanges publish how many contracts are open, not who owns them.",
    "Trades of foreign state funds, and orders banks have already done ahead of the date.",
    "Options cleared as futures or privately. They are missing from every total here.",
    "Year-end tax selling as it happens. Only its trace in past prices can be tested."]
