"""is_words - why a style bought, what it now waits for and why it sold, in plain sentences with the figures of that day. Pure, no I/O.

A sentence is written once, on the day of the decision, and kept; the exit plan is written anew each day because its levels move."""
from datetime import date, timedelta

import is_rules as R

NAMES = {"SPY": ("S&P 500", "US stocks"), "QQQ": ("Nasdaq 100", "US stocks"), "IWM": ("Small US companies", "US stocks"), "EFA": ("Rich countries outside the US", "World stocks"), "EEM": ("Emerging markets", "World stocks"),
         "EWJ": ("Japan", "World stocks"), "EWG": ("Germany", "World stocks"), "EWU": ("United Kingdom", "World stocks"), "EWC": ("Canada", "World stocks"), "EWA": ("Australia", "World stocks"), "EWZ": ("Brazil", "World stocks"),
         "EWY": ("South Korea", "World stocks"), "FXI": ("China", "World stocks"), "INDA": ("India", "World stocks"), "XLK": ("Technology sector", "US stocks"), "XLF": ("Financial sector", "US stocks"), "XLV": ("Health care sector", "US stocks"),
         "XLE": ("Energy sector", "US stocks"), "XLI": ("Industrial sector", "US stocks"), "XLY": ("Consumer discretionary sector", "US stocks"), "XLP": ("Consumer staples sector", "US stocks"), "XLU": ("Utilities sector", "US stocks"),
         "XLB": ("Materials sector", "US stocks"), "XLRE": ("Real estate sector", "US stocks"), "XLC": ("Communication sector", "US stocks"), "SMH": ("Chip makers", "US stocks"), "TLT": ("Treasuries over 20 years", "Bonds"),
         "IEF": ("Treasuries, 7 to 10 years", "Bonds"), "TIP": ("Inflation-linked Treasuries", "Bonds"), "LQD": ("Corporate bonds", "Bonds"), "EMB": ("Emerging market bonds", "Bonds"), "GLD": ("Gold", "Gold and silver"), "SLV": ("Silver", "Gold and silver"),
         "USO": ("Oil", "Commodities"), "UNG": ("Natural gas", "Commodities"), "DBC": ("Commodities", "Commodities"), "DBA": ("Farm goods", "Commodities"), "CPER": ("Copper", "Commodities"), "UUP": ("US dollar", "Currencies"),
         "FXE": ("Euro", "Currencies"), "FXY": ("Yen", "Currencies"), "FXB": ("Pound", "Currencies"), "FXA": ("Australian dollar", "Currencies"), "FXF": ("Swiss franc", "Currencies"), "BTCUSD": ("Bitcoin", "Bitcoin")}
CLASSES = ("US stocks", "World stocks", "Bonds", "Gold and silver", "Commodities", "Currencies", "Bitcoin", "Cash (Treasury bills)")
READ = {"two-year yield falling": ("the 2-year yield is lower than six months ago", "the 2-year yield is higher than six months ago"), "Fed rate below a year ago": ("the Fed’s rate is lower than a year ago", "the Fed’s rate is not lower than a year ago"),
        "credit spread narrowing": ("the credit spread is narrower than six months ago", "the credit spread is not narrower than six months ago"), "money growing": ("the Fed’s balance sheet is growing", "the Fed’s balance sheet is not growing")}


DAILY = ("livermore", "wyckoff", "oneil", "jones", "turtles")            # these look every day; the others at each month end


def klass(t):
    return NAMES[t][1] if t in NAMES else "US stocks"


def p0(x, sign=False):
    if x is None:
        return "?"
    d = 1 if abs(x) < 0.0995 else 0
    v = round(100 * x, d)
    v = 0.0 if v == 0 else v
    s = ("%.*f" % (d, abs(v))).rstrip("0").rstrip(".") if d else "%d" % abs(v)
    return ("−" if v < 0 else "+" if sign and v > 0 else "") + s + "%"


def usd(x):
    if x is None:
        return "?"
    return "$" + ("%.2f" % x if x < 1000 else "{:,.0f}".format(x))


def n1(x):
    return "?" if x is None else ("%.1f" % x).rstrip("0").rstrip(".") if abs(x) < 100 else "%.0f" % x


def many(n, word):
    return "%d %s%s" % (n, word, "" if n == 1 else "s")


def later(day, days):
    """a market-day count put on the calendar, for a date in words"""
    d = date.fromisoformat(day) + timedelta(days=round(days * 365.25 / 252))
    return "%s %d" % (("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")[d.month - 1], d.year)


def easy_words(f):
    yes = f.get("yes") or []
    return "%d of 4 readings say money is getting easier%s; the S&P 500 is %s its 200-day average." % (f["score"], " (" + ", ".join(READ[y][0] for y in yes) + ")" if yes else "", "above" if f["trend"] == "up" else "under")


def enter(style, rule, f, k=1.0, name=None):
    """the reason for a purchase or a short sale: the figures of the day. k turns an adjusted close into the price of that day"""
    g = f.get
    key = (style, rule)
    if key in (("buffett", "good business, fair price"), ("buffett", "cheaper still")):
        s = "Return on equity averaged %s over %s and never fell under %s. " % (p0(g("roe_avg")), many(int(g("roe_n") or 0), "year"), p0(g("roe_min")))
        if g("debt_cap") is not None:
            s += "Debt is %s of its capital. " % p0(g("debt_cap"))
        s += "It earns its owners %s of its price a year, and the price is %s of our estimate of value (growth of %s a year assumed)." % (p0(g("oe_yield")), p0(g("value_ratio")), p0(g("g_dcf")))
        return ("Down %s since the first purchase while the business still passes. " % p0(-g("fell")) if g("fell") is not None else "") + s
    if key == ("graham", "cheap and half its own money"):
        return "The price is %s times last year’s earnings, under today’s limit of %s (top-rated companies pay %s on their bonds, and he asked for twice that). Owners’ money is %s of all assets; he asked for half." % (n1(g("pe")), n1(g("cap")), p0((g("aaa") or 0) / 100) if g("aaa") else "?", p0(g("eq_ta")))
    if key == ("graham", "never under a quarter in bonds"):
        return "Only %s cheap enough, so stocks get %s and the rest goes to Treasury notes." % (many(g("found") or 0, "company is") if g("found") == 1 else "%d companies are" % (g("found") or 0), p0(g("share")))
    if style == "lynch":
        s = "Earnings per share grew %s a year over %s%s, and the price is %s times earnings: growth%s is %s times the price to earnings. Debt is %s of its capital, and earnings of the last year rose %s." % (
            p0(g("g_long")), many(int(g("g_years") or 0), "year"), " and it pays %s in dividends" % p0(g("dy")) if (g("dy") or 0) >= 0.002 else "", n1(g("pe")), " plus dividend" if (g("dy") or 0) >= 0.002 else "", n1(g("score")), p0(g("debt_cap")), p0(g("eps_ttm_yoy")))
        return ("Down %s since the first purchase and the story still holds. " % p0(-g("fell")) if g("fell") is not None else "") + s
    if style == "greenblatt":
        return "Number %d of %d when both ranks are added: it earns %s a year on what the whole company costs, and %s on the capital tied up in the business." % (g("place"), g("of"), p0(g("ebit_ev")), "more than 1,000%" if (g("roc") or 0) > 10 else p0(g("roc")))
    if style == "burry":
        return "Cheaper than %s of its sector at %s times EBITDA, with free cash of %s of its price tag a year and net debt of %s times EBITDA. The price fell %s in a year; it stands %s above a 52-week low that has held for %s." % (
            p0(g("cheaper_than")), n1(g("ev_ebitda")), p0(g("fcf_ev")), n1(max(0.0, g("debt_ebitda") or 0)), p0(-(g("r252") or 0)), p0(g("off_lo")), many(int(g("lo_age") or 0), "session"))
    if key == ("livermore", "leader through its pivot"):
        return "It closed above its old high of %s for good after a pullback of %s. It beat %s of all stocks over a year, its group (%s) is ahead of %s of groups, and %s from the same group is at its highs too. A fifth of the full position to start." % (usd(g("pivot") * k), p0(-(g("back") or 0)), p0(g("rs")), g("group"), p0(g("group_rank")), g("partner"))
    if key == ("livermore", "add only when it pays"):
        return "Lot %d of 5: the last one is in profit, so the next goes in at %s." % (g("lot"), usd(g("px") * k))
    if key == ("livermore", "market through its low"):
        return "The S&P 500 closed at %s, under its low of the last three months, with its 50-day average below the 200-day average." % usd(g("px") * k)
    if key == ("wyckoff", "leaves its base with strength"):
        t = g("tests") or {}
        w = []
        if t.get("selling climax and quiet test"):
            w.append("volume at the low was %s times normal and the low was tested quietly" % n1(t["selling climax and quiet test"]))
        if t.get("volume rises on rallies"):
            w.append("rallies carry more volume than falls")
        if t.get("higher lows"):
            w.append("the lows are rising")
        if t.get("stronger than the market"):
            w.append("it beats the market since the low")
        return "%d of 9 buying tests passed. After a fall of %s it built a base for %s%s. Target %s, stop %s: %s to gain for every 1 at risk." % (g("passed"), p0(-(t.get("decline done") or 0)) if t.get("decline done") else "20% or more", many(g("base_days"), "session"), ": " + ", ".join(w) if w else "", usd(g("target") * k), usd(g("stop") * k), n1(g("reward")))
    if key == ("wyckoff", "last point of support"):
        return "The first pullback came on only %s of normal volume and the price turned up again: sellers are gone, so the second half goes in." % p0(g("volume"))
    if style == "oneil":
        return "New high out of a %s-week base on %s times normal volume. Sales grew %s and earnings per share %s against the same quarter a year ago; earnings grew %s a year over three years; return on equity %s; stronger than %s of all stocks." % (n1(round((g("base_days") or 0) / 5)), n1(g("vol_x")), p0(g("revq")), p0(g("epsq")), p0(g("eps_cagr3")), p0(g("roe_ttm")), p0(g("rs")))
    if key == ("druckenmiller", "growth speeding up, money easy"):
        return "Sales growth sped up to %s from %s half a year ago, and the stock beat %s of all stocks over a year. %s" % (p0(g("rev_ttm_yoy")), p0(g("rev_ttm_was")), p0(g("rs")), easy_words(f))
    if style == "druckenmiller" and rule in ("ride the easing", "where the money hides"):
        return "%s %s over six months, the strongest %s." % (easy_words(f), p0(g("r126"), True), "of the sector and market funds" if rule == "ride the easing" else "of the shelters")
    if key == ("druckenmiller", "against the market"):
        return easy_words(f) + " Tight money and a falling market together: a bet against the S&P 500."
    if key == ("soros", "the bubble breaks"):
        return "It had risen as much as %s in a year. Now it is under its 200-day average and lost %s in a quarter." % (p0(g("best")), p0(-(g("r63") or 0)))
    if style == "soros":
        s = "Up %s in a year, through a setback of %s that it has made good with a new high; the last half year (%s) was better than the one before (%s)." % (p0(g("r252")), p0(-(g("setback") or 0)), p0(g("r126"), True), p0(g("was"), True))
        if g("debt_growth") is not None:
            s += " Debt of the typical company in it %s in a year%s." % ("grew %s" % p0(g("debt_growth")) if g("debt_growth") >= 0 else "fell %s" % p0(-g("debt_growth")), ", which feeds a boom, so the position is larger" if g("debt_growth") > 0.08 else "")
        return ("In profit by %s and the boom goes on: " % p0(g("result")) if rule == "it keeps proving itself" and g("result") is not None else "") + (s if rule != "it keeps proving itself" else s[0].lower() + s[1:])
    if style == "dalio":
        return "It belongs in the weather where %s. It swings %s a year, so %s of the money gives each weather a quarter of the risk." % (" and where ".join(g("boxes") or []), p0(g("vol")), p0(g("want")))
    if style == "jones":
        return "It crossed above its 200-day average of %s. About %s to gain for every 1 at risk (%s down to the exit)%s." % (usd(g("m200") * k), n1(g("reward")), p0(g("risk")), "; half size after three losses in a row" if g("half") else "")
    if key == ("turtles", "half an N further"):
        return "Unit %d of 4: the market moved half an average day’s range further its way, to %s." % (g("unit"), usd(g("px") * k))
    if style == "turtles":
        return "The close of %s is %s of the last %d sessions. One average day moves it %s, which sets the size." % (usd(g("px") * k), "above every close" if g("stop") < g("px") else "under every close", g("days"), p0(g("n")))
    return ""


def leave(style, rule, f, k=1.0):
    """the reason for a sale, with the figures of the day"""
    g = f.get
    key = (style, rule)
    r = "%s on the position" % p0(g("result"), True) if g("result") is not None else ""
    if rule == "left the exchange":
        return "The shares no longer trade under this ticker, so the position closes at the last price."
    if key == ("buffett", "business weakened"):
        return "Return on equity fell to %s over two years; under 12%% the business is no longer the one that was bought." % p0(g("roe2"))
    if key == ("buffett", "too much debt"):
        return "Debt rose to %s of its capital." % p0(g("debt_cap"))
    if key == ("buffett", "price far above value"):
        return "The price reached %s of our estimate of value." % p0(g("value_ratio"))
    if key == ("graham", "up by half"):
        return "The gain he asked for is there: %s." % r
    if key == ("graham", "two years are up"):
        return "Two calendar years passed without a 50%% gain (%s), so the money moves on." % r
    if rule == "back to the mix":
        return "Bonds grew past their share of %s." % p0(g("want"))
    if key == ("lynch", "the story broke"):
        return "Earnings per share fell %s in a year." % p0(-(g("eps_ttm_yoy") or 0))
    if key == ("lynch", "goods pile up"):
        return "Goods in stock grew %s points faster than sales." % n1(100 * (g("inv_gap") or 0))
    if key == ("lynch", "price ran ahead of earnings"):
        return "The price is %s times earnings, more than twice the growth rate of %s." % (n1(g("pe")), p0(g("g_long")))
    if style == "greenblatt":
        return "A year has passed: %s. The rule is to replace it whatever happened." % r
    if key == ("burry", "broke to a new low"):
        return "It closed at %s, under the low of %s that had to hold." % (usd(g("px") * k), usd(g("low") * k))
    if key == ("burry", "a quick half"):
        return "%s within %s." % (r, many(g("held_days"), "session"))
    if key == ("burry", "polished up"):
        return "At %s times EBITDA it is no longer cheaper than half of its sector, and the position is in profit." % n1(g("ev_ebitda"))
    if key == ("burry", "two years without it working"):
        return "Two years without the price coming back: %s." % r
    if key == ("livermore", "the pivot failed"):
        return "It fell back to %s, more than a day’s range under the pivot of %s." % (usd(g("px") * k), usd(g("pivot") * k))
    if key == ("livermore", "danger signal"):
        return "It fell %s in one day, more than twice its usual range of %s." % (p0(-(g("day") or 0)), p0(g("range")))
    if key == ("livermore", "last reaction broken"):
        return "It closed at %s, under the last reaction’s low of %s." % (usd(g("px") * k), usd(g("low") * k))
    if key == ("livermore", "the fall is over"):
        return "The market closed above its highs of the last month at %s." % usd(g("px") * k)
    if rule == "ten percent against it":
        return "The loss reached the limit: %s." % r
    if key == ("wyckoff", "under the stop"):
        return "It closed at %s, under the stop of %s: %s." % (usd(g("px") * k), usd(g("stop") * k), r)
    if style == "wyckoff":
        s = ", ".join(g("tests") or [])
        return ("The target of %s is met and sellers show: %s." % (usd(g("target") * k), s)) if g("target") else "%d of 5 selling tests are met: %s." % (len(g("tests") or []), s)
    if key == ("oneil", "eight percent loss"):
        return "The loss reached the limit: %s." % r
    if key == ("oneil", "a quarter up"):
        return "%s after %s." % (r, many(g("held_days"), "session"))
    if key == ("oneil", "leader loses its 50-day line"):
        return "Eight weeks are over and it closed under its 50-day average: %s." % r
    if key == ("oneil", "market turned"):
        return "The market went into correction (%s of heavy selling in 25 sessions) and the stock is under its 50-day average: %s." % (many(g("distribution"), "day"), r)
    if key == ("oneil", "no longer a leader"):
        return "It now beats only %s of all stocks." % p0(g("rs"))
    if key == ("druckenmiller", "the reason changed") and g("was") is not None and g("rev_ttm_yoy") is not None:
        return "Sales growth slowed to %s from %s at the purchase." % (p0(g("rev_ttm_yoy")), p0(g("was")))
    if key == ("druckenmiller", "leadership lost"):
        return "It now beats only %s of all stocks." % p0(g("rs")) if g("rs") is not None else "It closed under its 200-day average of %s." % usd(g("m200") * k)
    if style == "druckenmiller":
        return easy_words(f)
    if key == ("soros", "twilight"):
        return "It %s over the last quarter%s: the boom no longer feeds itself." % ("lost %s" % p0(-g("r63")) if (g("r63") or 0) < 0 else "gained only %s" % p0(g("r63")), "" if (g("r63") or 0) < 0 else " and closed under its 200-day average")
    if key == ("soros", "the bust has run"):
        return "It gained %s over the last quarter: the fall has done its work." % p0(g("r63")) if (g("r63") or 0) > 0 else "Half a year has passed since the bet was made."
    if key == ("dalio", "back to even risk"):
        return "It grew to %s of the money; even risk asks for %s." % (p0(g("have")), p0(g("want")))
    if key == ("jones", "under the 200-day line"):
        return "It closed at %s, under its 200-day average of %s: %s." % (usd(g("px") * k), usd(g("m200") * k), r)
    if key == ("jones", "time stop"):
        return "%s passed and the move did not come: %s." % (many(g("held_days"), "session"), r)
    if key == ("turtles", "two N against it"):
        return "It closed at %s, past the stop of %s: %s." % (usd(g("px") * k), usd(g("stop") * k), r)
    if key == ("turtles", "opposite breakout"):
        return "It closed at %s, past every close of the last %d sessions the other way: %s." % (usd(g("px") * k), g("days"), r)
    return r


def plan(style, w, b, i, t, k=1.0):
    """what makes it add, cut or leave from here, with today's levels, and what would prove it wrong.
    -> {"add", "exit", "wrong", "stop", "target"}"""
    p, s = b.pos[t], w.get(t)
    j = s.at(min(i, s.last))
    x, a, q, long = s.c[j], s.atr[j], p["meta"], p["u"] > 0
    cost = lambda g: (1 + g if long else 1 - g) * p["paid"] / p["u"] * s.c[j] / s.a[j]  # noqa: E731 - the price at which the position shows g
    held, day = i - p["first"], w.days[p["first"]]
    m = w.month_of(i)
    f = lambda n: w.f(m, t, n) if m >= 0 else None  # noqa: E731
    m200 = s.m200[j] if s.m200[j] == s.m200[j] else None
    d = {}
    if style == "buffett":
        v = f("value_ratio")
        top = 1.3 * x / v if v else None
        low = cost(-0.20)
        d = {"add": "Half as much again if it falls to %s with the business intact." % usd(low * k) if len(p["adds"]) < 2 else "No more: it has been bought three times.",
             "exit": "Sells when return on equity falls under 12%%, debt passes 70%% of capital or the price passes 130%% of value%s. Never because the price fell." % (", about %s today" % usd(top * k) if top else ""),
             "wrong": "A return on equity under 12% two years running: then it was not the business it looked like.", "target": top}
    elif style == "graham" and t == "IEF":
        d = {"add": "More when fewer stocks are cheap.", "exit": "Less when more stocks are cheap, but never under a quarter.", "wrong": "Nothing: it is the anchor of the mix."}
    elif style == "graham":
        top = cost(0.50)
        end = "%d" % (int(day[:4]) + 2)
        d = {"add": "Never more of one name.", "exit": "Sells at +50%% (%s) or in December %s, whichever comes first." % (usd(top * k), end), "wrong": "Two years without the gain. He judged the group, never one name.", "target": top}
    elif style == "lynch":
        g, pe = f("g_long"), f("pe")
        top = x * 2 * max(5.0, 100 * g) / pe if g is not None and pe else None
        d = {"add": "Half as much again at %s if the story still holds." % usd(cost(-0.25) * k) if not p["adds"] else "No more: it was added to once.",
             "exit": "Sells when earnings of the last year fall more than 10%%, goods in stock grow 20 points faster than sales, or the price passes twice the growth rate%s. No stop order." % (", about %s today" % usd(top * k) if top else ""),
             "wrong": "Earnings that shrink instead of grow.", "target": top}
    elif style == "greenblatt":
        d = {"add": "Never more of one name.", "exit": "Sells after one year, about %s, whatever the price." % later(day, 252), "wrong": "One name proves nothing here; three years behind the market for the whole group would."}
    elif style == "burry":
        top = cost(0.50) if held <= 126 else None
        d = {"add": "Never more after the purchase.", "exit": "Sells under %s, the low that must hold%s. Also when it is no longer cheaper than half its sector, or after two years (%s)." % (usd(q["low"] * k), ", or at +50%% (%s) before %s" % (usd(top * k), later(day, 126)) if top else "", later(day, 504)),
             "wrong": "A new low: somebody knows more than the figures show.", "stop": q["low"], "target": top}
    elif style == "livermore" and long:
        low = min(s.c[max(0, j - 20):j + 1]) * (1 - a)
        c = [(cost(-0.10), "ten percent under cost"), (low, "the last reaction’s low")] + ([] if q.get("away") else [(q["pivot"] * (1 - a), "a day’s range under the pivot")])
        z = max(c)
        n = len(p["adds"]) + 1
        d = {"add": "Lot %d of 5 above %s, never lower." % (n + 1, usd(p["last_px"] * (1 + a) * k)) if n < 5 else "The position is full.", "exit": "Sells under %s (%s), or after a one-day fall of more than %s." % (usd(z[0] * k), z[1], p0(2 * a)), "wrong": "Falling back under the pivot instead of running.", "stop": z[0]}
    elif style == "livermore":
        z = min(cost(-0.10), max(s.c[max(0, j - 19):j + 1]))
        d = {"add": "The next lot under %s." % usd(p["last_px"] * (1 - a) * k) if len(p["adds"]) < 4 else "The position is full.", "exit": "Covers above %s, the high of the last month, or at a 10%% loss." % usd(z * k), "wrong": "The market closing above its last month’s high.", "stop": z}
    elif style == "wyckoff":
        d = {"add": "Second half on a quiet pullback that turns up near the first price, until %s." % later(day, 60) if not p["adds"] and held <= 60 else "Both halves are in." if p["adds"] else "The time for the second half has passed.",
             "exit": "Sells under %s. Above the target of %s it leaves once two selling tests show, and anywhere once four show." % (usd(q["stop"] * k), usd(q["target"] * k)), "wrong": "Falling back into the base and under the stop.", "stop": q["stop"], "target": q["target"]}
    elif style == "oneil":
        z, top = cost(-0.08), cost(0.25)
        d = {"add": "Never more after the purchase.", "stop": z, "wrong": "An 8% loss: the breakout was false."}
        if q.get("hold"):
            d["exit"] = "It rose 20%% within three weeks, so it is kept for eight weeks and then sold under its 50-day average (%s). Cut at %s (−8%%) at any time." % (usd(s.m50[j] * k), usd(z * k))
        else:
            d["exit"] = "Cut at %s (−8%%), sold at %s (+25%%)." % (usd(z * k), usd(top * k))
            d["target"] = top
    elif style == "druckenmiller":
        if not long:
            d = {"add": "No more.", "exit": "Covers when three of the four money readings turn easier or the S&P 500 is back above its 200-day average (%s) at a month end." % usd((m200 or 0) * k), "wrong": "Money getting easier.", "stop": m200}
        elif w.kind(t) == "stock":
            d = {"add": "No more of the same name.", "exit": "Sells at a month end when money tightens, sales growth falls under 10% or by 10 points, or it no longer beats 60% of stocks. No price stop.", "wrong": "Sales growth slowing: it was the reason for the purchase."}
        else:
            d = {"add": "No more.", "exit": "Sells at a month end when the money readings turn, or under its 200-day average (%s)." % usd((m200 or 0) * k), "wrong": "The money readings turning the other way.", "stop": m200}
    elif style == "soros" and long:
        d = {"add": "Half as much again at a month end while the boom goes on and it is in profit (%d of 2 done)." % len(p["adds"]) if len(p["adds"]) < 2 else "The position is full.", "exit": "Sells at a month end after a falling quarter or under its 200-day average (%s)." % usd((m200 or 0) * k), "wrong": "A new low for the quarter: the loop has stopped feeding itself.", "stop": m200}
    elif style == "soros":
        d = {"add": "No more.", "exit": "Covers at a month end after a rising quarter, or by %s." % later(day, 126), "wrong": "A rising quarter: the bust was not one."}
    elif style == "dalio":
        want = (b.mem.get("note", {}).get("want") or {}).get(t)
        d = {"add": "Buys more at a month end when its share falls a seventh under target.", "exit": "Trims at a month end when its share passes its target%s by a seventh. Never sold out." % (" of %s" % p0(want) if want else ""), "wrong": "Stocks and bonds falling together for years, as in 2022."}
    elif style == "jones":
        d = {"add": "Never more after the purchase.", "exit": "Sells under its 200-day average (%s)%s." % (usd((m200 or 0) * k), ", or about a month after the purchase if it has not moved at least half of the %s it risks" % p0(q["risk"]) if held < 25 else ""), "wrong": "Back under the 200-day average.", "stop": m200}
    elif style == "turtles":
        n = q["exit"]
        e = min(s.c[max(0, j - n + 1):j + 1]) if long else max(s.c[max(0, j - n + 1):j + 1])
        z = max(e, q["stop"]) if long else min(e, q["stop"])
        go = p["last_px"] * (1 + 0.5 * q["n"] * (1 if long else -1))
        d = {"add": "Unit %d of 4 at %s." % (len(p["adds"]) + 2, usd(go * k)) if len(p["adds"]) < 3 else "The position is full.", "exit": "Out %s %s, the %s." % ("under" if long else "above", usd(z * k), "stop two average days away" if z == q["stop"] else "%d-day %s" % (n, "low" if long else "high")), "wrong": "The breakout turning back. Most of them do; the few that run pay for the rest.", "stop": z}
    for n in ("stop", "target"):
        if d.get(n) is not None:
            d[n] = d[n] * k
        else:
            d.pop(n, None)
    return d


def note(style, b, w, i):
    """what the style saw at its last look, in a sentence or two; the reason why it holds nothing or little stands here"""
    n = b.mem.get("note") or {}
    g = n.get
    if style == "buffett":
        c = g("cheap") or 0
        return "%d of the 1,500 largest companies pass his tests of a good business; %s for under three quarters of our estimate of value.%s" % (g("passed") or 0, "none sells" if not c else "%d sell%s" % (c, "s" if c == 1 else ""), "" if c else " So nothing new to buy.")
    if style == "graham":
        return "%d companies are cheap and half debt-free (price to earnings under %s). That puts %s in stocks and the rest in Treasury notes." % (g("found") or 0, n1(g("cap")), p0(g("share")))
    if style == "lynch":
        c = g("found") or 0
        return "%s growth at least one and a half times the price to earnings, little debt and no pile of unsold goods.%s" % ("%d companies have" % c if c != 1 else "One company has", "" if c else " So nothing new to buy.")
    if style == "greenblatt":
        return "%d companies ranked on both lists. Three new names a month, always fully invested." % (g("ranked") or 0)
    if style == "burry":
        c = g("found") or 0
        return "%s cheap, unwanted and holding %s low with cash coming in.%s" % ("%d companies are" % c if c != 1 else "One company is", "their" if c != 1 else "its", "" if c else " So nothing new to buy.")
    if style in ("livermore", "wyckoff"):
        what = {"livermore": ("crossed a pivotal point", "Only leaders of the leading groups may be bought."), "wyckoff": ("left a base with at least seven of nine tests", "Half a position goes in first.")}[style]
        up = g("market") == "up"
        e = g("events") or 0
        return "The market is trending %s. %s %s %s today%s. %s" % ("up" if up else "down", "%d" % e if e else "No", "stock" if e == 1 else "stocks", what[0], "" if up else ", and he buys nothing against the market", what[1])
    if style == "oneil":
        up = g("market") == "up"
        e = g("events") or 0
        return "The market is in %s (%s of heavy selling in 25 sessions). %s broke out of a base today; most fail his tests of growth, so he often waits in cash." % ("an uptrend" if up else "a correction, so he buys nothing", many(g("distribution") or 0, "day"), many(e, "stock") if e else "No stock")
    if style == "druckenmiller":
        r = g("readings") or {}
        s = "%d of 4 money readings are easier" % (g("score") or 0)
        yes = g("yes") or []
        parts = [READ[x][0 if x in yes else 1] for x in READ if x in r]
        return "%s: %s. So he %s." % (s, ", ".join(parts), "rides stocks" if g("easy") else "stays away from stocks")
    if style == "soros":
        nm = lambda z: ", ".join(NAMES[q][0] for q in z) if z else "none"  # noqa: E731
        return "Booms that passed a test: %s. Booms in their twilight: %s. Booms that broke: %s." % (nm(g("booms")), nm((g("twilight") or [])[:6]), nm(g("busts")))
    if style == "dalio":
        return "The same eight funds whatever comes. Only their sizes change, once a month, with how much each one swings."
    if style == "jones":
        a = g("above") or []
        return "%d of the 14 markets he watches are above their 200-day average. He buys only on the day one crosses it with five times more to gain than to lose, so cash is normal." % len(a)
    if style == "turtles":
        return "Long %s, short %s. A new one is added on a 20- or 55-day breakout, never on an opinion." % (many(len(g("long") or []), "market"), many(len(g("short") or []), "market"))
    return ""


def rule_card(style, name):
    r = R.rule(style, name)
    return {"rule": name, "principle": r[0], "source": r[1], "how": r[2]} if r else {"rule": name}
