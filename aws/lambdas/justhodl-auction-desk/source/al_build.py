"""al_build - the document behind the Treasury auctions page: the day's results in plain words, every maturity now, the dates
from al_stats with what auctions did around them, the test of whether they said anything first, and what is sold next.

Pure functions: the engine hands in what it has read."""
import bisect

import al_rows as A
import al_stats as S

CONTRACT = "auction-lab.v1"
KIND = {"B": "bill", "C": "note", "T": "inflation-linked", "F": "floating-rate note"}
MEAS = {"cov": ("Bids per dollar sold", "x"), "gap": ("Yield paid against the market", "bp"), "spr": ("How spread out the bids were", "bp"), "ind": ("Outside buyers (indirect)", "%"),
        "dir": ("Direct bidders", "%"), "pd": ("Left with dealers", "%")}
WEEKDAY = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
FIELDS = (                                                       # Treasury's own names -> words, in the order of its results release
    ("offeringAmount", "Offered to the public", "$"), ("grandTotalParRecognized", "All bids", "$"), ("grandTotalParAwarded", "All awards", "$"),
    ("bidToCoverRatio", "Bids per dollar sold (bid-to-cover)", "x"),
    ("highYield", "Highest yield accepted", "%"), ("highRate", "Highest discount rate accepted", "%"), ("highDiscountMargin", "Highest margin accepted", "%"), ("investmentRate", "The same as a yearly yield (investment rate)", "%"),
    ("medianYield", "Middle bid", "%"), ("medianRate", "Middle bid", "%"), ("medianDiscountMargin", "Middle bid", "%"), ("lowYield", "Lowest bid accepted (5% mark)", "%"), ("lowRate", "Lowest bid accepted (5% mark)", "%"), ("lowDiscountMargin", "Lowest bid accepted (5% mark)", "%"),
    ("allottedAtHighYieldPercentage", "Filled at the highest yield", "%"), ("allottedAtHighRatePercentage", "Filled at the highest rate", "%"), ("allottedAtHighDiscountMarginPercentage", "Filled at the highest margin", "%"),
    ("highPrice", "Price for $100", "n"), ("interestRate", "Coupon", "%"), ("spread", "Fixed margin over the 13-week bill", "%"),
    ("subtotalCompetitiveParRecognizedInsideOfOfferingAmount", "Competitive bids", "$"), ("subtotalCompetitiveParAwardedInsideOfOfferingAmount", "Competitive awards", "$"),
    ("primaryDealersCompetitiveParRecognized", "Dealers bid", "$"), ("primaryDealersCompetitiveParAwarded", "Dealers got", "$"),
    ("directBiddersCompetitiveParRecognized", "Direct bidders bid", "$"), ("directBiddersCompetitiveParAwarded", "Direct bidders got", "$"),
    ("indirectBiddersCompetitiveParRecognized", "Indirect bidders bid", "$"), ("indirectBiddersCompetitiveParAwarded", "Indirect bidders got", "$"),
    ("retailNoncompetitiveParAwarded", "Small savers through TreasuryDirect", "$"), ("subtotalNoncompetitiveParAwardedInsideOfOfferingAmount", "All orders without a price", "$"), ("fimaNoncompetitiveParAwarded", "Foreign central banks, without a price", "$"),
    ("somaNoncompetitiveParAwarded", "The Fed rolling over what matured (on top)", "$"), ("somaHoldings", "The Fed's holding of what matures", "$"),
    ("maximumCompetitiveAward", "Most one bidder may get", "$"), ("totalMarketableAmountOutstanding", "Marketable debt that matures that day", "$"), ("adjustedCurrentlyOutstanding", "Already in issue before this sale", "$"),
    ("indexRatioOnIssueDate", "Inflation added so far (index ratio)", "n"), ("adjustedAccruedInterest", "Accrued interest for each $1,000", "n"), ("accruedInterestPerAmount", None, None),
    ("issueDate", "Paid for on", "d"), ("maturityDate", "Repaid on", "d"), ("maturingDate", "Replaces debt that matures on", "d"), ("competitiveAuctionCloseTime", "Bidding closed (New York)", "t"), ("cusip", "Security number (CUSIP)", "t"),
    ("reopening", "Tops up an earlier issue", "t"), ("updatedTimestamp", "Results out", "ts"))


def money(x):
    """dollars -> words"""
    if x is None:
        return None
    a = abs(x)
    return "$%.2f trillion" % (x / 1e12) if a >= 1e12 else "$%.1f billion" % (x / 1e9) if a >= 1e9 else "$%.0f million" % (x / 1e6) if a >= 1e6 else "$%s" % format(int(x), ",")


def day_words(d, year=False):
    return "%s %d%s" % (S.MON[int(d[5:7]) - 1], int(d[8:10]), ", " + d[:4] if year else "")


def fields(raw):
    """everything Treasury published for one auction, in words"""
    out = []
    for key, name, unit in FIELDS:
        v = raw.get(key)
        if name is None or v in (None, "", "null"):
            continue
        x = A.num(v)
        if unit == "$":
            if x is None or (x == 0 and "Fed" not in name and "saver" not in name):
                continue
            t = money(x)
        elif unit == "%":
            t = ("%.3f" % x).rstrip("0").rstrip(".") + "%" if x is not None else str(v)
        elif unit == "x":
            t = "%.2f" % x if x is not None else str(v)
        elif unit == "n":
            t = ("%.6f" % x).rstrip("0").rstrip(".") if x is not None else str(v)
        elif unit == "d":
            t = day_words(str(v)[:10], True)
        elif unit == "ts":
            t = "%s, %s New York time" % (day_words(str(v)[:10], True), str(v)[11:16])
        else:
            t = str(v)
        out.append([name, t])
    return out


def title(q):
    b = q["b"] if q["b"] != "Other" else q.get("term") or "odd-length"
    long = b in ("20-Year", "30-Year")
    return b.replace("Year", "year").replace("Week", "week").replace("Month", "month").replace("Day", "day") + {"B": " bill", "C": " bond" if long else " note", "T": " inflation-linked " + ("bond" if long else "note"), "F": " floating-rate note"}[q["k"]]


def word(s):
    return None if s is None else "strong" if s >= 0.8 else "good" if s >= 0.3 else "usual" if s > -0.3 else "soft" if s > -0.8 else "weak"


def plain(q):
    """two or three sentences a person who never read an auction can follow"""
    u, z, out = q.get("u") or {}, q.get("z") or {}, []
    if "cov" in q:
        t = "Investors bid $%.2f for every $1 sold" % q["cov"]
        out.append(t + (", about as usual." if "cov" in u and abs(q["cov"] - u["cov"]) < 0.05 else ", against $%.2f in the last twelve sales." % u["cov"] if "cov" in u else "."))
    if "gap" in q:
        g = q["gap"]
        out.append("The yield it paid was %s%s." % ("level with the market's the evening before" if abs(g) < 0.5 else "%.1f hundredths of a point %s the market's the evening before" % (abs(g), "above" if g > 0 else "below"), " (usually %+.1f)" % u["gap"] if "gap" in u else ""))
    if "spr" in z:
        out.append("Bids were %s." % ("much more spread out than usual, the mark of a nervous sale" if z["spr"] <= -1 else "a little more spread out than usual" if z["spr"] <= -0.4 else "closer together than usual" if z["spr"] >= 0.6 else "as close together as usual"))
    if "pd" in q:
        out.append("Dealers were left with %.0f%%%s." % (q["pd"], ", against %.0f%% usually" % u["pd"] if "pd" in u else ""))
    return " ".join(out)


def rank(q, pool, key):
    """percentile of a figure among the same maturity's sales since 2000 (how high the figure itself is, not how good)"""
    v = sorted(p[key] for p in pool if key in p and p["d"] >= "2000-01-01" and p["d"] < q["d"])
    return {"p": round(100.0 * bisect.bisect_left(v, q[key]) / len(v)), "n": len(v), "lo": v[0], "hi": v[-1], "since": next(p["d"] for p in pool if key in p and p["d"] >= "2000-01-01")} if key in q and len(v) >= 24 else None


def card(q, pool, raw, grade):
    c = {k: q[k] for k in ("d", "k", "b", "term", "cusip", "re", "bn", "add", "cov", "y", "gap", "spr", "pd", "dir", "ind", "hit", "al", "pre", "move", "mat", "issue", "s") if k in q}
    prior = [p for p in pool if p["d"] < q["d"]][-S.LOOK:]
    c.update(title=title(q), word=word(q.get("s")), says=plain(q), z=q.get("z") or {}, u=q.get("u") or {}, grade=grade,
             last={k: [p.get(k) for p in prior] for k in MEAS}, last_d=[p["d"] for p in prior], rank={k: rank(q, pool, k) for k in ("cov", "gap", "spr", "ind", "pd")})
    y = next((p for p in reversed(pool) if S.gap_days(p["d"], q["d"]) >= 350), None)
    c["year_ago"] = {k: y[k] for k in ("d", "cov", "y", "pd", "ind", "bn", "spr") if k in y} if y and S.gap_days(y["d"], q["d"]) <= 430 else None
    if raw:
        c["fields"] = fields(raw)
    return c


def days(rows, raws, grades, n=15):
    pools = {}
    for q in rows:
        pools.setdefault((q["k"], q["b"]), []).append(q)
    dates = sorted({q["d"] for q in rows})[-n:][::-1]
    out = []
    for d in dates:
        c = [card(q, pools[(q["k"], q["b"])], raws.get((q["d"], q.get("cusip"))), grades.get((q["d"], q.get("cusip")))) for q in rows if q["d"] == d]
        c.sort(key=lambda x: ({"C": 0, "T": 1, "F": 2, "B": 3}[x["k"]], -(A.ORDER.index(x["b"]) if x["b"] in A.ORDER else -1)))
        out.append({"d": d, "sold": S.r(sum(x["bn"] for x in c), 1), "cards": c, "title": day_title(d, c)})
    return out


def day_title(d, c):
    wd = WEEKDAY[S.date.fromisoformat(d).weekday()]
    lead = "%s, %s: %d sale%s, $%s billion." % (wd, day_words(d), len(c), "" if len(c) == 1 else "s", format(round(sum(x["bn"] for x in c)), ","))
    scored = sorted((x for x in c if x.get("s") is not None), key=lambda x: -x["s"])
    if not scored:
        return lead
    hi, lo = scored[0], scored[-1]
    if hi["word"] in ("strong", "good") and lo["word"] in ("soft", "weak"):
        return lead + " The %s sold well, the %s sold poorly." % (hi["title"], lo["title"])
    if all(x["word"] in ("strong", "good") for x in scored):
        return lead + (" Demand was better than usual." if len(scored) > 1 else " Demand was %s." % ("strong" if hi["word"] == "strong" else "better than usual"))
    if all(x["word"] in ("soft", "weak") for x in scored):
        return lead + " Demand was weaker than usual."
    odd = [x for x in scored if x["word"] != "usual"]
    if not odd:
        return lead + " Demand was about as usual."
    return lead + " Demand was about as usual%s." % ("; the %s was %s" % (odd[0]["title"], {"strong": "strong", "good": "better", "soft": "softer", "weak": "weak"}[odd[0]["word"]]))


def board(rows, grades, today):
    """every maturity still sold: its newest sale against its last twelve and a year ago"""
    last, out = {}, []
    for q in rows:
        if q["b"] != "Other":
            last.setdefault((q["k"], q["b"]), []).append(q)
    for (k, b), v in last.items():
        q = v[-1]
        if S.gap_days(q["d"], today) > 200:
            continue
        y = next((p for p in reversed(v) if S.gap_days(p["d"], q["d"]) >= 350), None)
        s12 = [p["s"] for p in v[-12:] if "s" in p]
        out.append({"k": k, "b": b, "title": title(q), "d": q["d"], "bn": q["bn"], "s": q.get("s"), "word": word(q.get("s")), "grade": grades.get((q["d"], q.get("cusip"))), "z": q.get("z") or {},
                    **{m: q.get(m) for m in ("cov", "y", "gap", "spr", "ind", "dir", "pd")}, "run": [p.get("s") for p in v[-12:]], "run_d": [p["d"] for p in v[-12:]], "avg12": S.r(S.mean(s12)) if s12 else None,
                    "year_ago": {m: y[m] for m in ("d", "cov", "y", "pd", "ind", "bn") if m in y} if y else None})
    out.sort(key=lambda x: ({"C": 0, "T": 1, "F": 2, "B": 3}[x["k"]], A.ORDER.index(x["b"])))
    return out


def ahead(calendar, rows, today, buybacks):
    pool, sold = {}, set()
    for q in rows:
        pool[(q["k"], q["b"])] = q
        if q["d"] >= today:
            sold.add((q["d"], q.get("cusip")))
    out = []
    for r in calendar:
        k = A.KINDS.get(r.get("instrument_kind"))
        if not k or r["auction_date"] < today or (r["auction_date"], r.get("cusip")) in sold:
            continue
        q = {"k": k, "b": A.bucket(r), "term": r.get("term")}
        p = pool.get((k, q["b"])) or {}
        o = A.num(r.get("offering"))
        out.append({"d": r["auction_date"], "title": title(q), "k": k, "b": q["b"], "re": 1 if r.get("reopening") else 0, "bn": S.r(o / 1e9, 1) if o else None, "pay": r.get("issue_date"), "mat": r.get("maturity_date"),
                    "last": {m: p[m] for m in ("d", "cov", "s", "bn") if m in p} if p and q["b"] != "Other" else None})
    out.sort(key=lambda x: (x["d"], x["title"]))
    b = [{"d": x["operation_date"], "what": x.get("maturity_bucket"), "bn": S.r((A.num(x.get("max_par")) or 0) / 1e9, 1)} for x in buybacks if (x.get("operation_date") or "") > today]
    return {"sales": out, "buybacks": sorted(b, key=lambda x: x["d"])}


def buyback_months(buybacks, today):
    m = {}
    for x in buybacks:
        d, a = x.get("operation_date") or "", A.num(x.get("accepted"))
        if d and d <= today and a is not None:
            m[d[:7]] = m.get(d[:7], 0.0) + a / 1e9
    last = [x for x in buybacks if (x.get("operation_date") or "") <= today and A.num(x.get("accepted")) is not None]
    last = sorted(last, key=lambda x: x["operation_date"])[-6:][::-1]
    return {"months": [[k, S.r(v, 2)] for k, v in sorted(m.items())], "last": [{"d": x["operation_date"], "what": x.get("maturity_bucket"), "bn": S.r(A.num(x["accepted"]) / 1e9, 2), "most": S.r((A.num(x.get("max_par")) or 0) / 1e9, 1), "offered": S.r((A.num(x.get("offered")) or 0) / 1e9, 1)} for x in last]}


COLS = ("d", "k", "b", "re", "bn", "add", "cov", "y", "gap", "spr", "ind", "dir", "pd", "s")


def history(rows):
    """every sale since 1979 in columns, for the maturity chart, the map and the amounts sold"""
    B = sorted({q["b"] for q in rows}, key=lambda b: A.ORDER.index(b) if b in A.ORDER else 99)
    out = {c: [q.get(c) for q in rows] for c in COLS}
    out["b"], out["k"] = [B.index(q["b"]) for q in rows], "".join(q["k"] for q in rows)
    out["zs"] = [(q.get("z") or {}).get("spr") for q in rows]
    out["w"] = [1 if q.get("basis") == "w" else 0 for q in rows]
    return {"contract": CONTRACT, "buckets": B, "n": len(rows), "cols": out}


def who(monthly):
    """twelve-month shares by kind of investor: monthly = {"notes": [[month, issued, {class: bn}]], "all": [...]}"""
    names = [["dealers", "Dealers and brokers"], ["investment_funds", "Investment funds"], ["foreign", "Foreign buyers"], ["fed", "The Fed, rolling over"], ["banks", "Banks"], ["individuals", "Individuals"], ["pension_insurance", "Pensions and insurers"], ["other", "Other"]]
    out = {"classes": names}
    for g, v in monthly.items():
        v = sorted(v)
        rec = []
        for i in range(11, len(v)):
            w = v[i - 11:i + 1]
            tot = sum(x[1] for x in w)
            if tot > 0:
                rec.append([v[i][0], S.r(tot, 0)] + [S.r(100 * sum(x[2].get(k, 0.0) for x in w) / tot, 1) for k, _ in names])
        out[g] = rec
    return out


def lab(rows, px, nfci, raws, grades, calendar, buybacks, ic, today, cash=None, first="1981-06-01"):
    S.score(rows)
    N = [q for q in rows if q["k"] == "C" and q["b"] != "Other"]
    B = [q for q in rows if q["k"] == "B" and q["b"] != "Other"]
    LN, LB = {k: S.Line(N, k) for k, _ in S.MEASURES}, {k: S.Line(B, k) for k, _ in S.MEASURES}
    M = S.Money(nfci)
    T, Sh, K = S.events(px, nfci, first)
    ev = T + Sh + K
    for e in ev:
        e["notes"], e["bills"] = S.around(e, LN, today), S.around(e, LB, today)
    bn, bb = S.usual(LN, today, "1981-07-01"), S.usual(LB, today, "2001-09-03")
    now = {k: S.r(l.mean(S.add(today, -S.AFTER), S.add(today, 1))) for k, l in LN.items()}
    now_b = {k: S.r(l.mean(S.add(today, -S.AFTER), S.add(today, 1))) for k, l in LB.items()}
    S.alike(now, ev, bn, today)
    G = {"notes": S.groups(ev, bn, "notes"), "bills": S.groups(ev, bb, "bills")}
    sq = next((g for g in G["notes"] if g["g"] == "shock_tight" and g["w"] == "after" and g["k"] == "spr"), None)
    bar = -1.0
    al = S.alarm(LN["spr"], M, today, "1981-07-01", bar)
    ft, months = S.foretell(LN, px, first)
    fb, _ = S.foretell({k: LB[k] for k in ("s", "cov", "spr")}, px, first)
    held = [(side, f) for side, v in (("notes", ft), ("bills", fb)) for f in v if f.get("held")]
    for side, f in held:
        f["switch"] = S.switch((LN if side == "notes" else LB)[f["k"]], px, cash) if cash else None
    open_top = next((e for e in reversed(T) if e["back"] is None), None)
    paths = {}
    for e in ev:
        stop = S.gap_days(e["d"], today)
        f = {"s": S.path(LN["s"], e["d"]), "spr": S.path(LN["spr"], e["d"]), "bills": S.path(LB["s"], e["d"])}
        if stop < 120:
            f = {k: [x if -180 + 6 * i <= stop else None for i, x in enumerate(v)] for k, v in f.items()}
        paths[e["d"] + e["kind"][0]] = f
    paths["now"] = {k: S.path(l, today, -180, 0) for k, l in (("s", LN["s"]), ("spr", LN["spr"]), ("bills", LB["s"]))}
    pd, pc = [d for d, _ in px], [c for _, c in px]
    weeks, d = [], first
    while d <= today:
        i = bisect.bisect_right(pd, d) - 1
        j = bisect.bisect_right(M.d, d) - 1
        weeks.append([d, S.r(LN["s"].mean(S.add(d, -90), S.add(d, 1))), S.r(LN["spr"].mean(S.add(d, -60), S.add(d, 1))), S.r(LB["s"].mean(S.add(d, -45), S.add(d, 1))), S.r(M.v[j], 2) if j >= 0 else None, S.r(pc[i], 0) if i >= 0 else None])
        d = S.add(d, 7) if S.add(d, 7) <= today or d == today else today
    checks = sum(1 for side in G.values() for g in side if g["luck"] is not None)
    D = days(rows, raws, grades)
    out = {"contract": CONTRACT, "as_of": today, "days": D, "board": board(rows, grades, today),
           "now": {"notes": now, "bills": now_b, "money": {"d": M.d[-1], "v": S.r(M.v[-1], 2)}, "spx": {"d": pd[-1], "c": S.r(pc[-1], 0), "high": S.r(max(pc), 0), "off": S.r(100 * (pc[-1] / max(pc) - 1), 1)},
                   "open_top": {"d": open_top["d"], "fall": open_top["fall"], "days": S.gap_days(open_top["d"], today)} if open_top else None,
                   "n": LN["cov"].n(S.add(today, -S.AFTER), S.add(today, 1)), "from": S.add(today, -S.AFTER)},
           "events": ev, "paths": {"from": -180, "step": 6, "span": 45, "of": paths}, "groups": G, "checks": checks,
           "alarm": {"bar": bar, "hits": al, "now": now["spr"], "squeeze_mean": sq["mean"] if sq else None},
           "foretell": {"notes": ft, "bills": fb, "months": len(months)}, "weeks": weeks, "ahead": ahead(calendar, rows, today, buybacks), "buybacks": buyback_months(buybacks, today), "who": who(ic) if ic else None,
           "record": {"n": len(rows), "first": rows[0]["d"], "last": rows[-1]["d"], "bidders_since": next((q["d"] for q in rows if "pd" in q), None), "cover_published_since": next((q["d"] for q in rows if q.get("basis") == "p" and q["k"] == "C" and q["d"] > "1999-10-01"), None),
                      "bills_since": next((q["d"] for q in B if "cov" in q), None)},
           "measures": [[k, n] for k, n in S.MEASURES]}
    out["says"] = says(out)
    return out


def says(o):
    """the page's answer in four plain sentences"""
    G = {(g["g"], g["w"], g["k"]): g for g in o["groups"]["notes"]}
    sq, tp, now = G.get(("shock_tight", "after", "spr")), G.get(("top_ample", "before", "s")), o["now"]
    x, m = now["notes"].get("spr"), now["money"]["v"]
    out = {"today": o["days"][0]["title"] if o["days"] else ""}
    if x is not None and sq:
        a = "Bids at note and bond sales are %s" % ("as close together as usual" if x > -0.4 else "a little more spread out than usual" if x > -0.8 else "nearly as spread out as in past money squeezes" if x > o["alarm"]["bar"] else "as spread out as in past money squeezes")
        b = "money is %s" % ("easy to get" if m <= -0.4 else "still easier to get than average" if m < 0 else "scarce")
        calm = x > -0.8 and m < 0
        out["now"] = "%s, %s %s. %s" % (a, "and" if calm or (x <= -0.8 and m >= 0) else "but", b, "Nothing here looks like a crisis." if calm else "Both signs of a money squeeze are on." if x <= o["alarm"]["bar"] and m >= 0 else "One of the two signs of a money squeeze is on.")
    if tp:
        out["tops"] = "Before the %d market tops with ample liquidity since 1981, auctions looked %s: demand scored %+.2f, against %+.2f in any other quarter." % (tp["n"], "like any other time" if tp["luck"] is None or tp["luck"] > 0.05 else "different", tp["mean"], tp["usual"])
    if sq:
        out["crises"] = "Of the %d crashes since 1981 where money dried up, %s saw bids scatter once it began (%+.1f, against %s usually).%s" % (sq["n"], "all %d" % sq["n"] if sq["below"] == sq["n"] else "%d" % sq["below"], sq["mean"], "%+.1f" % sq["usual"] if abs(sq["usual"]) >= 0.05 else "0", " The amount bid held up." if (G.get(("shock_tight", "after", "cov")) or {}).get("mean", -9) > -0.4 else "")
    F = [(side, f) for side in ("notes", "bills") for f in o["foretell"][side]]
    held = [(side, f) for side, f in F if f.get("held")]
    names = dict(o["measures"])
    if not held:
        out["test"] = "None of the %d auction readings tested foretold the S&P 500 the same way in every part of the record." % len(F)
    else:
        side, f = held[0]
        t = "%s of the %d auction readings tested went the same way with the S&P 500 in every part of its record: %s at %s sales." % ("One" if len(held) == 1 else str(len(held)), len(F), names[f["k"]].lower(), "bill" if side == "bills" else "note and bond")
        w = (f.get("switch") or [None])[-1]
        if w:
            t += " As a rule it %s: since 2011 switching on it made %.1f%% a year, against %.1f%% for just holding." % ("failed" if w["rule"] < w["hold"] else "helped", w["rule"], w["hold"])
        out["test"] = t
    return out
