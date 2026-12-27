"""causes - why a list moves, not only where it points. (Khalid, 2026-12-27: "you should have a better analysis and interpretation ...
eurodollar your saying is rate going down but the true interpretation should be eurodollar system predicting prices down bc of an upcoming crisis
bcs that would be the only reason that would force rates down. This is just one example of how your interpretation should be much much much deeper".)

Three layers, each plain enough to check by eye:
  MARKS    a yes/no fact read from one or two banked series each week, as it was known that week, with one round threshold
  STORIES  what can stand behind a move: which marks speak for it, what it usually breaks next, what it says for stocks, credit and the dollar
  MOVES    what a list's high or low answer means (in depth.py), and which stories compete to explain it

The story with the largest share of its marks in place leads. Every story is tested on its own past (weeks when at least as many of its marks were in
place: how often the S&P 500 fell 10% within half a year, and how often a recession began within a year, beside the usual share), in two halves.
What no series can show is said to be a reading, not a finding."""
from __future__ import annotations

import numpy as np

import grid as G

VERSION = "1.0.0"
SPLIT = "2008-01-01"
F = "FRED:"
# mark: (series or pair, how it is read, side, threshold, words when true, words when false, unit)
#   chg: points over 26 weeks   pct: per cent over 26 weeks   lvl: level   yoy: per cent on a year   yoyc: the yearly rate's own change over 26 weeks
#   rel: per cent against the second series over 26 weeks   gap: first less second   avg: per cent from its 40-week average   low: lowest in two years
MARKS = {
    "credit_wider": ((F + "BAA10Y",), "chg", 1, .2, "Company bond spreads are widening", "Company bond spreads are not widening", "pt"),
    "junk_wider": ((F + "BAMLH0A0HYM2",), "chg", 1, .5, "Junk bond spreads are widening", "Junk bond spreads are not widening", "pt"),
    "weakest_wider": ((F + "BAMLH0A3HYC",), "chg", 1, 1, "The weakest companies pay much more to borrow", "The weakest companies do not pay much more", "pt"),
    "banks_lag": (("NASDAQ:BKX", "SP:SPX"), "rel", -1, -5, "Bank stocks are falling behind the market", "Bank stocks keep up with the market", "%"),
    "fear": (("TVC:VIX",), "lvl", 1, 20, "The VIX is above 20", "The VIX is below 20", ""),
    "calm": (("TVC:VIX",), "lvl", -1, 15, "The VIX is below 15: nobody pays for cover", "The VIX is above 15", ""),
    "cond_tighter": ((F + "NFCI",), "chg", 1, .05, "Financial conditions are tightening", "Financial conditions are not tightening", "pt"),
    "cond_easier": ((F + "NFCI",), "chg", -1, -.05, "Financial conditions are easing", "Financial conditions are not easing", "pt"),
    "spx_weak": (("SP:SPX",), "avg", -1, 0, "The S&P 500 is below its 40-week average", "The S&P 500 is above its 40-week average", "%"),
    "spx_strong": (("SP:SPX",), "avg", 1, 5, "The S&P 500 is well above its 40-week average", "The S&P 500 is not far above its 40-week average", "%"),
    "small_lag": (("TVC:RUT", "SP:SPX"), "rel", -1, -4, "Small companies are falling behind", "Small companies keep up", "%"),
    "few_above": (("INDEX:S5TH",), "lvl", -1, 50, "Fewer than half of S&P 500 stocks are above their 200-day average", "More than half of S&P 500 stocks are above their 200-day average", "%"),
    "washed_out": (("INDEX:S5TH",), "lvl", -1, 25, "Three in four S&P 500 stocks are below their 200-day average", "No washout in S&P 500 stocks", "%"),
    "defense_leads": (("AMEX:XLU", "SP:SPX"), "rel", 1, 3, "Utilities are beating the market", "Utilities are not beating the market", "%"),
    "dollar_up": (("TVC:DXY",), "pct", 1, 3, "The dollar is climbing", "The dollar is not climbing", "%"),
    "dollar_down": (("TVC:DXY",), "pct", -1, -3, "The dollar is falling", "The dollar is not falling", "%"),
    "yen_up": (("FX:USDJPY",), "pct", -1, -4, "The yen is rising against the dollar", "The yen is not rising", "%"),
    "yen_down": (("FX:USDJPY",), "pct", 1, 3, "The yen is falling, so borrowing it pays", "The yen is no longer falling", "%"),
    "japan_up": (("TVC:JP02Y",), "chg", 1, .2, "Japan's 2-year yield is rising", "Japan's 2-year yield is not rising", "pt"),
    "em_lag": (("AMEX:EEM", "SP:SPX"), "rel", -1, -5, "Emerging markets are falling behind", "Emerging markets keep up", "%"),
    "em_lead": (("AMEX:EEM", "SP:SPX"), "rel", 1, 4, "Emerging markets are leading", "Emerging markets are not leading", "%"),
    "gold_up": (("TVC:GOLD",), "pct", 1, 6, "Gold is rising", "Gold is not rising", "%"),
    "gold_down": (("TVC:GOLD",), "pct", -1, -5, "Gold is falling: people sell what they can to get dollars", "Gold is not being sold", "%"),
    "oil_up": ((F + "DCOILWTICO",), "pct", 1, 15, "Oil is climbing", "Oil is not climbing", "%"),
    "oil_down": ((F + "DCOILWTICO",), "pct", -1, -15, "Oil is falling hard", "Oil is not falling hard", "%"),
    "copper_up": (("COMEX:HG1!",), "pct", 1, 6, "Copper is rising", "Copper is not rising", "%"),
    "copper_down": (("COMEX:HG1!",), "pct", -1, -6, "Copper is falling", "Copper is not falling", "%"),
    "infl_down": ((F + "CPIAUCSL",), "yoyc", -1, -.3, "Inflation is cooling", "Inflation is not cooling", "pt"),
    "infl_up": ((F + "CPIAUCSL",), "yoyc", 1, .3, "Inflation is picking up", "Inflation is not picking up", "pt"),
    "infl_high": ((F + "CPIAUCSL",), "yoy", 1, 3, "Inflation is above 3%", "Inflation is below 3%", "%"),
    "expect_up": ((F + "T5YIE",), "chg", 1, .15, "Bond buyers expect more inflation", "Bond buyers do not expect more inflation", "pt"),
    "expect_down": ((F + "T5YIE",), "chg", -1, -.15, "Bond buyers expect less inflation", "Bond buyers do not expect less inflation", "pt"),
    "real_up": ((F + "DFII10",), "chg", 1, .25, "Yields after inflation are rising", "Yields after inflation are not rising", "pt"),
    "real_down": ((F + "DFII10",), "chg", -1, -.25, "Yields after inflation are falling", "Yields after inflation are not falling", "pt"),
    "term_up": ((F + "THREEFYTP10",), "chg", 1, .1, "Lenders want more extra pay to hold long bonds", "Lenders do not want more extra pay for long bonds", "pt"),
    "debt_high": ((F + "GFDEGDQ188S",), "lvl", 1, 100, "US debt is larger than the economy", "US debt is smaller than the economy", "%"),
    "jobs_weak": ((F + "SAHMREALTIME",), "lvl", 1, .3, "Unemployment is climbing off its low", "Unemployment is not climbing", "pt"),
    "claims_up": ((F + "ICSA",), "pct", 1, 8, "New jobless claims are rising", "New jobless claims are not rising", "%"),
    "claims_down": ((F + "ICSA",), "pct", -1, -4, "New jobless claims are falling", "New jobless claims are not falling", "%"),
    "index_down": ((F + "USPHCI",), "yoy", -1, 1.5, "US activity grows by less than 1.5% a year", "US activity grows by more than 1.5% a year", "%"),
    "index_up": ((F + "USPHCI",), "yoy", 1, 2.5, "US activity grows by more than 2.5% a year", "US activity grows by less than 2.5% a year", "%"),
    "orders_down": ((F + "NEWORDER",), "yoy", -1, 0, "Orders for business equipment are below a year ago", "Orders for business equipment are above a year ago", "%"),
    "building_down": ((F + "HOUST",), "yoy", -1, -8, "Home building is well below a year ago", "Home building is not well below a year ago", "%"),
    "lead_down": ((F + "CFNAIMA3",), "lvl", -1, -.35, "The Chicago Fed's broad activity index points to a slump", "The Chicago Fed's broad activity index sees no slump", "pt"),
    "was_inverted": ((F + "T10Y3M",), "low", -1, 0, "The yield curve was upside down in the last two years", "The yield curve was not upside down in the last two years", "pt"),
    "steepening": ((F + "T10Y2Y",), "chg", 1, .25, "The yield curve is steepening", "The yield curve is not steepening", "pt"),
    "flattening": ((F + "T10Y2Y",), "chg", -1, -.15, "The yield curve is flattening", "The yield curve is not flattening", "pt"),
    "rates_down": ((F + "DGS2",), "chg", -1, -.5, "The 2-year yield is falling fast", "The 2-year yield is not falling fast", "pt"),
    "rates_up": ((F + "DGS2",), "chg", 1, .4, "The 2-year yield is climbing", "The 2-year yield is not climbing", "pt"),
    "long_up": ((F + "DGS10",), "chg", 1, .4, "The 10-year yield is climbing", "The 10-year yield is not climbing", "pt"),
    "fed_cut": ((F + "FEDFUNDS",), "chg", -1, -.2, "The Fed is cutting", "The Fed is not cutting", "pt"),
    "fed_hike": ((F + "FEDFUNDS",), "chg", 1, .2, "The Fed is raising rates", "The Fed is not raising rates", "pt"),
    "two_below": ((F + "DGS2", F + "FEDFUNDS"), "gap", -1, -.25, "The 2-year yield is below the Fed's rate: markets see forced cuts", "The 2-year yield is not below the Fed's rate", "pt"),
    "bill_hunger": (("TVC:US03MY", F + "FEDFUNDS"), "gap", -1, -.25, "Bills pay less than the Fed's rate: big money wants safe collateral at any price", "Bills do not pay less than the Fed's rate", "pt"),
    "paper_dear": ((F + "DCPF3M", F + "DTB3"), "gap", 1, .3, "Banks pay clearly more than the government for three-month money", "Banks do not pay much more than the government", "pt"),
    "cash_dear": ((F + "SOFR", F + "IORB"), "gap", 1, .02, "Overnight cash costs more than the Fed pays on it: cash is short", "Overnight cash is not short", "pt"),
    "swap_lines": ((F + "SWPT",), "lvl", 1, 5000, "Foreign central banks are drawing dollars from the Fed", "Foreign central banks are not drawing dollars from the Fed", "$mn"),
    "reserves_down": ((F + "WRESBAL",), "pct", -1, -4, "Bank reserves are shrinking", "Bank reserves are not shrinking", "%"),
    "fed_adds": ((F + "WALCL",), "pct", 1, 2, "The Fed is buying", "The Fed is not buying in size", "%"),
    "fed_drains": ((F + "WALCL",), "pct", -1, -1.5, "The Fed is shrinking its holdings", "The Fed is not shrinking its holdings", "%"),
    "money_fast": ((F + "M2SL",), "yoy", 1, 6, "US money grows by more than 6% a year", "US money grows by less than 6% a year", "%"),
    "money_slow": ((F + "M2SL",), "yoy", -1, 3, "US money grows by less than 3% a year", "US money grows by more than 3% a year", "%"),
    "loans_slow": ((F + "TOTLL",), "yoy", -1, 3, "Bank lending grows by less than 3% a year", "Bank lending grows by more than 3% a year", "%"),
    "loans_fast": ((F + "TOTLL",), "yoy", 1, 6, "Bank lending grows by more than 6% a year", "Bank lending grows by less than 6% a year", "%"),
    "banks_tighten": ((F + "DRTSCILM",), "lvl", 1, 10, "Banks are making loans harder to get", "Banks are not making loans harder to get", "%"),
    "dear": (("MULTPL:SHILLER_PE_RATIO_MONTH",), "lvl", 1, 30, "Stocks cost more than 30 times ten years of earnings", "Stocks cost less than 30 times ten years of earnings", ""),
    "btc_down": (("COINBASE:BTCUSD",), "pct", -1, -20, "Bitcoin is falling hard", "Bitcoin is not falling hard", "%"),
    "btc_up": (("COINBASE:BTCUSD",), "pct", 1, 20, "Bitcoin is climbing", "Bitcoin is not climbing", "%"),
    "china_down": (("SSE:000001",), "pct", -1, -5, "Shanghai stocks are falling", "Shanghai stocks are not falling", "%"),
    "italy_wider": (("TVC:IT10Y", "TVC:DE10Y"), "gapchg", 1, .2, "Italy pays more over Germany than half a year ago", "Italy does not pay more over Germany", "pt"),
    "uncertain": ((F + "USEPUINDXD",), "lvl", 1, 200, "The news is full of policy worry", "The news is not full of policy worry", ""),
}

# story: name; one sentence of what it is; the marks for it; what usually comes next; stocks, credit, dollar; tone (-1 trouble, 0 neither, 1 good)
STORIES = {
    "crisis": ("Something in the system is breaking", "Money runs to the safest short debt because lenders no longer trust each other. Rates are forced down; nobody is choosing cheaper money.",
               "rates_down credit_wider banks_lag was_inverted two_below bill_hunger paper_dear fear yen_up",
               "The weakest borrower fails first, then lenders cut everyone off, then the Fed has to cut and lend.", "Usually fall after the first cuts, not before.", "Spreads widen, junk first.", "Jumps while everyone needs dollars, falls once the Fed floods them.", -1),
    "squeeze": ("Dollars are getting scarce", "The world owes more dollars than it can find. The dollar and short rates climb together, and whoever must repay sells what it can.",
                "dollar_up rates_up credit_wider banks_lag gold_down em_lag cash_dear cond_tighter",
                "Borrowers abroad and small banks feel it first. If something fails, rates turn down hard, and that turn is the crisis signal.", "Lose their support as money gets dearer.", "Spreads start to widen from the bottom of the ladder.", "Rises, and its rise makes the shortage worse.", -1),
    "recession": ("The US economy is breaking", "Companies sell less, stop hiring and stop borrowing. Rates, oil and yields fall because nobody needs the money.",
                  "jobs_weak claims_up index_down orders_down building_down lead_down banks_tighten was_inverted",
                  "Layoffs feed on themselves, defaults follow about half a year later.", "Fall as profits are cut.", "Spreads widen as defaults come into view.", "Firm at first, weaker once the Fed cuts.", -1),
    "cooling": ("Inflation is cooling without an accident", "Prices calm down and the Fed can ease because it wants to, not because it must.",
                "infl_down cond_easier claims_flat stocks_fine credit_calm",
                "Cheaper money reaches homes and smaller companies within a year.", "Do well: this is the harmless kind of rate fall.", "Spreads stay narrow.", "Drifts lower.", 1),
    "inflation": ("Inflation is coming back", "Prices push rates up from below. The Fed cannot help markets, even if something cracks.",
                  "infl_up infl_high expect_up oil_up copper_up fed_hike",
                  "Rates stay high until something that lived on cheap money breaks.", "Dear shares suffer most.", "Companies that must refinance pay more.", "Rises with US rates.", -1),
    "growth": ("The economy is strong", "Companies borrow, hire and order more. Rates and raw materials rise because people want to invest.",
               "index_up claims_down copper_up loans_fast stocks_fine credit_calm",
               "Profits rise, until the Fed answers with higher rates.", "Rise with profits.", "Spreads stay narrow.", "Firm if the US grows faster than others.", 1),
    "debt": ("Lenders want more pay to hold government debt", "There is more debt to sell than buyers want at this price, so long yields rise without a stronger economy.",
             "long_up term_up debt_high real_up steepening gold_up",
             "Banks and pension funds lose on their bonds, homes and company debt get dearer.", "Dear shares lose value as the safe return rises.", "All borrowing gets dearer.", "Can fall together with bonds, the worst sign.", -1),
    "draining": ("Money is being drained", "Central banks and the Treasury take cash out of the banks faster than new credit is made.",
                 "fed_drains reserves_down money_slow cond_tighter cash_dear btc_down",
                 "Bitcoin and small companies feel it first, then overnight lending, then the large stocks.", "Fewer and fewer stocks carry the market.", "New loans get harder to place.", "Rises as it gets rarer.", -1),
    "rescue": ("Money is being printed because something broke", "Central banks add cash because they must. The printing shows the trouble before it cures it.",
               "fed_adds fed_cut credit_wider fear jobs_weak swap_lines",
               "Markets bottom some months after the money starts, not on the first day.", "Fall first, then turn up strongly.", "Spreads peak once the lending starts.", "Falls once there are enough dollars.", 0),
    "easy": ("Money is easy", "Banks have cash, credit is cheap and it looks for something to buy.",
             "cond_easier money_fast loans_fast credit_calm em_lead dollar_down btc_up",
             "Weak borrowers get loans too, which is where the next trouble is born.", "Rise broadly.", "Spreads narrow.", "Falls.", 1),
    "credit": ("Weak companies can no longer roll over their debt", "Lenders ask more from the weakest first. Bond buyers get repaid or not, so they notice before stock buyers.",
               "junk_wider weakest_wider credit_wider banks_tighten banks_lag small_lag loans_slow",
               "Refinancing stops, then defaults, then layoffs.", "Follow bonds down, small companies first.", "Spreads widen until the Fed steps in.", "Rises as credit shrinks.", -1),
    "asleep": ("Everyone is on the same side", "Nobody pays for protection and prices already hold the good news. It takes little to turn it.",
               "calm spx_strong dear credit_tight btc_up",
               "Nothing, until a shock finds no buyers left.", "Can climb for months, but a fall is sharper.", "Spreads are too narrow for the risk.", "Usually quiet.", 0),
    "panic": ("Panic selling is well under way", "People sell what they can, not what they want to. That is trouble, and it is also how bottoms are made.",
              "fear_high washed_out spx_weak credit_wider cond_tighter",
              "The low usually comes with the worst news and before the economy turns.", "Near their low if the Fed is already lending, far from it if not.", "Spreads near their peak.", "Spikes, then turns.", -1),
    "trust": ("Trust in the dollar is slipping", "Owners of dollars move into gold and other money although US rates are not low.",
              "dollar_down gold_up long_up debt_high term_up uncertain",
              "Foreign buyers of Treasuries step back, and the Fed ends up buying.", "Rise in dollars, less in real terms.", "Long borrowing gets dearer.", "Falls.", -1),
    "demand": ("The world is buying less", "Orders, freight and raw materials fall because customers are missing.",
               "oil_down copper_down em_lag orders_down china_down index_down",
               "Exporters slow first, US companies a few months later.", "Raw materials and industry lose first.", "Energy and materials borrowers weaken.", "Rises against exporters' currencies.", -1),
    "shortage": ("Goods are scarce", "War, cuts or bad harvests make things dearer. It is a tax on everyone who buys them, and no sign of strength.",
                 "oil_up infl_up index_down uncertain gold_up",
                 "Shoppers cut back and the Fed is stuck between prices and jobs.", "Energy gains, the rest loses.", "Spreads widen at companies that buy fuel and goods.", "Mixed.", -1),
    "carry": ("Money borrowed in yen is being paid back", "Investors borrowed cheap yen to buy everything else. When the yen or Japan's rates rise they must sell to repay.",
              "yen_up japan_up fear btc_down em_lag spx_weak",
              "The selling is fast and hits whatever went up most.", "Fall together within days.", "Spreads jump, then ease if the yen calms down.", "Falls against the yen, rises against the rest.", -1),
    "borrowed": ("Cheap yen is still feeding markets", "The yen falls, so borrowing it to buy other assets pays twice. Risk builds up out of sight.",
                 "yen_down calm credit_tight spx_strong em_lead",
                 "Nothing breaks until the Bank of Japan or a scare turns the yen.", "Get a tailwind.", "Spreads stay narrow.", "Rises against the yen.", 0),
    "narrow": ("Only a few giants hold the market up", "The average stock is already falling while the index still looks fine.",
               "few_above small_lag banks_lag defense_leads credit_wider",
               "When the leaders crack there is nothing underneath.", "The index is weaker than it looks.", "Spreads widen quietly.", "Often firm.", -1),
    "hiding": ("Money is hiding", "Investors leave what can lose and buy what everyone needs in bad times.",
               "defense_leads small_lag fear gold_up rates_down em_lag",
               "First the leaders change, then the index falls.", "Utilities, staples and health hold up, the rest does not.", "Quality is wanted, junk is not.", "Often rises.", -1),
    "broad": ("Buying is broad", "Small companies, banks and foreign markets rise with the giants. Money is reaching everyone.",
              "many_above small_fine banks_fine em_lead stocks_fine credit_calm",
              "Usually more of the same: broad markets seldom crash.", "Healthy.", "Spreads narrow.", "Steady or lower.", 1),
}
# marks that are the plain opposite of another one: a story may need calm
NOT = {"claims_flat": ("claims_up", "Jobless claims are not rising", "Jobless claims are rising"), "stocks_fine": ("spx_weak", "The S&P 500 is above its 40-week average", "The S&P 500 is below its 40-week average"),
       "credit_calm": ("credit_wider", "Company bond spreads are not widening", "Company bond spreads are widening"), "many_above": ("few_above", "More than half of S&P 500 stocks are above their 200-day average", "Fewer than half of S&P 500 stocks are above their 200-day average"),
       "small_fine": ("small_lag", "Small companies keep up", "Small companies are falling behind"), "banks_fine": ("banks_lag", "Bank stocks keep up with the market", "Bank stocks are falling behind the market")}
MARKS["credit_tight"] = ((F + "BAA10Y",), "lvl", -1, 1.9, "Company bond spreads are very narrow", "Company bond spreads are not very narrow", "pt")
MARKS["fear_high"] = (("TVC:VIX",), "lvl", 1, 30, "The VIX is above 30", "The VIX is below 30", "")


def fill(a, k):
    """The last value of up to k weeks ago where this week has none yet."""
    a = a.copy()
    for i in range(1, len(a)):
        if a[i] != a[i] and k:
            j = max(0, i - k)
            b = a[j:i][np.isfinite(a[j:i])]
            if len(b):
                a[i] = b[-1]
    return a


def reading(t, src, how):
    """The figure a mark is judged on, week by week."""
    A = [t.get(s) for s in src]
    with np.errstate(all="ignore"):
        a = A[0]
        lg = lambda v: np.log(np.where(v > 0, v, np.nan))
        if how == "gapchg":
            a = A[0] - A[1]
            return a - G.shift(a, 26)
        if how == "gap":
            return a - A[1]
        if how == "chg":
            return a - G.shift(a, 26)
        if how == "pct":
            return (np.exp(lg(a) - G.shift(lg(a), 26)) - 1) * 100
        if how == "rel":
            r = lg(a) - lg(A[1])
            return (np.exp(r - G.shift(r, 26)) - 1) * 100
        if how in ("yoy", "yoyc"):
            y = (np.exp(lg(a) - G.shift(lg(a), 52)) - 1) * 100
            return y if how == "yoy" else y - G.shift(y, 26)
        if how in ("avg", "low"):
            w = 40 if how == "avg" else 104
            out = np.full(len(a), np.nan)
            for i in range(w, len(a)):
                s = a[i - w:i + 1]
                ok = np.isfinite(s)
                if ok.sum() >= .7 * w and a[i] == a[i]:
                    out[i] = np.nanmin(s) if how == "low" else (a[i] / np.nanmean(s) - 1) * 100
            return out
    return a


class Causes:
    def __init__(c, t):
        c.t, c.g, c.v, c.on = t, t.g, {}, {}
        for k, (src, how, side, th, *_) in MARKS.items():
            if any(s not in t.ix for s in src):
                continue
            v = reading(t, src, how)
            slow = max(t.sp[s] for s in src)
            v = v if slow > 8 else fill(v, 2)                         # a week that has only begun
            c.v[k] = v
            c.on[k] = np.where(np.isfinite(v), ((v >= th) if side > 0 else (v <= th)).astype(float), np.nan)
        for k, (of, *_) in NOT.items():
            if of in c.on:
                c.on[k], c.v[k] = 1 - c.on[of], c.v[of]
        c.score = {k: c.share(s[2].split()) for k, s in STORIES.items()}

    def share(c, marks):
        """The share of a story's marks in place each week; needs at least half of them, and three, to be known."""
        A = np.stack([c.on[m] for m in marks if m in c.on])
        n = np.isfinite(A).sum(0)
        with np.errstate(all="ignore"):
            s = np.nansum(A, 0) / n
        s[n < max(3, .5 * len(marks))] = np.nan
        return s

    def now(c, k):
        """[marks in place, marks known] of a story today, or nothing when too few are known."""
        m = [c.on[x][-1] for x in STORIES[k][2].split() if x in c.on]
        m = [x for x in m if x == x]
        return (int(sum(m)), len(m)) if c.score[k][-1] == c.score[k][-1] else None

    def marks(c):
        out = {}
        for k, a in c.on.items():
            of, yes, no = NOT.get(k, (k, *(MARKS[k][4:6] if k in MARKS else ("", ""))))
            src, how, side, th, _, _, unit = MARKS[of]
            if a[-1] != a[-1]:
                continue
            v = float(c.v[k][-1])
            shown = how != "lvl" and how != "gap" or all(s.startswith((F, "MULTPL:", "INDEX:")) for s in src) or how == "gap"
            out[k] = {"on": int(a[-1]), "w": yes if a[-1] else no, "how": how, "u": unit, **({"v": float("%.3g" % v)} if shown else {}), "src": list(src), "since": c.g.dates[int(np.argmax(np.isfinite(a)))][:4]}
        return out

    def stories(c, Y):
        out = {}
        for k, (name, what, marks, nxt, st, cr, do, tone) in STORIES.items():
            n = c.now(k)
            if not n:
                continue
            a = c.score[k]
            q = [i for i in range(c.g.n) if c.g.dates[i] >= "1980" and (c.g.n - 1 - i) % 4 == 0]
            out[k] = {"n": name, "what": what, "marks": [m for m in marks.split() if m in c.on and c.on[m][-1] == c.on[m][-1]], "for": n[0], "known": n[1], "next": nxt, "stocks": st, "credit": cr, "dollar": do, "tone": tone,
                      "was": [int(round(100 * float(a[-1 - w]))) if np.isfinite(a[-1 - w]) else None for w in (4, 13, 26, 52)], "test": c.test(a, Y), "h0": int(c.g.days[q[0]]), "h": "".join("." if a[i] != a[i] else "abcdefghijk"[int(round(10 * a[i]))] for i in q)}
        return out

    def test(c, a, Y):
        """How often trouble followed when at least as much of the story was in place as today (never less than half), before and since 2008.
        [from share, {what: [[weeks, separate times, share after it, usual share] before, the same since]}, held]"""
        th = next((x for x in (.75, .6, .5) if a[-1] >= x), .5)
        cut, out = c.g.at(SPLIT), {}
        for o in ("fall", "recession"):
            y, two = Y[o][0], []
            for s in (slice(0, cut), slice(cut, c.g.n)):
                k = np.zeros(c.g.n, bool)
                k[s] = True
                k &= np.isfinite(a) & np.isfinite(y)
                w = np.flatnonzero(k & (a >= th))
                two.append([len(w), times(w), round(float((y[w] > 0).mean()), 3) if len(w) >= 13 else None, round(float((y[k] > 0).mean()), 3) if k.any() else None])
            out[o] = two
        f = out["fall"]
        held = all(x[2] is not None and x[2] >= x[3] + .05 for x in f) and sum(x[1] for x in f) >= 5
        return {"at": th, **out, "held": held}


def times(w):
    return 0 if not len(w) else 1 + int((np.diff(w) > 13).sum())


# what broke around a fall in rates or a squeeze: history as it is written, put beside the figures by hand. It is not part of any test.
BROKE = {"1980-04": "Credit controls in the US and the silver crash of March", "1980-12": "The Fed's rate near 20%, a second recession close", "1981-05": "Savings banks losing money on old mortgages", "1981-09": "The recession of 1981 had begun",
         "1982-07": "Penn Square Bank had just failed, and Mexico stopped paying in August", "1983-10": None, "1984-08": "Continental Illinois, then a top ten bank, had been rescued in May", "1987-10": "Stocks fell 20% in one day", "1989-05": "The US was closing hundreds of savings banks",
         "1990-07": "Drexel had failed, a recession began that month and Iraq invaded Kuwait in August", "1991-08": "Fraud closed the bank BCCI, and Salomon was caught cheating in Treasury auctions", "1993-02": None, "1995-02": "Mexico needed a rescue and Barings failed that weekend", "1996-11": None,
         "1997-10": "The Asian crisis reached Hong Kong later that month", "1998-09": "Russia stopped paying and the fund LTCM was close to failing", "2000-08": "Technology stocks had turned, a recession came in March 2001", "2002-06": "WorldCom's fraud came out that month", "2006-12": "The first lenders of poor-quality mortgages failed",
         "2007-08": "A French bank had frozen three funds: the start of the 2008 crisis", "2010-10": "Ireland needed a rescue in November", "2019-05": "Overnight lending jammed in September, Covid came in 2020", "2020-02": "Covid", "2023-03": "Silicon Valley Bank failed", "2023-12": None, "2024-08": "The yen jumped and carry trades were closed at once",
         "1980-11": "A second recession began the next July", "1982-05": "Penn Square Bank failed in July, Mexico stopped paying in August", "1983-07": None, "1984-04": "Continental Illinois was rescued in May", "1988-09": "Savings banks were failing", "1989-04": "The US was closing hundreds of savings banks",
         "2000-04": "Technology stocks fell apart", "2008-09": "Lehman failed ten days later", "2018-07": "Turkey's lira collapsed in August", "2018-11": "Stocks had lost nearly 20% by Christmas Eve", "2021-12": "The bear market of 2022 began", "2022-04": "The bear market went on, British government bonds broke in September"}


def past(c, T, rec):
    """Every time the 2-year yield fell three quarters of a point from its half-year high, and every time a squeeze began: how much of the crisis
    story was in place, and how far the S&P 500 fell in the year after."""
    g, two, spx = c.g, c.t.get(F + "DGS2"), T["spx"]
    n = g.n
    last = int(np.flatnonzero(np.isfinite(spx))[-1])

    def after(i):
        f = spx[i:i + 53]
        f = f[np.isfinite(f)]
        if len(f) < 2:
            return None
        return round(float(np.exp(f.min() - f[0]) - 1) * 100, 1)

    def row(i, k, **kw):
        r = rec[i:i + 53]
        d = g.dates[i][:7]
        return {"d": g.dates[i], "s": None if c.score[k][i] != c.score[k][i] else round(float(c.score[k][i]), 2), "w": after(i), "rec": None if not np.isfinite(r).any() else int(np.nanmax(r)), "done": bool(i + 52 <= last), "b": BROKE.get(d), "known": d in BROKE, **kw}
    falls, on = [], False
    for i in range(27, n):
        w = two[i - 26:i + 1]
        if two[i] != two[i] or np.isfinite(w).sum() < 20:
            continue
        drop = float(np.nanmax(w) - two[i])
        if not on and drop >= .75:
            on = True
            if g.dates[i] >= "1980":
                falls.append(row(i, "crisis", by=round(drop, 2), at=round(float(two[i]), 2)))
        elif on and drop <= .25:
            on = False
    k = np.flatnonzero(c.score["squeeze"] >= .75)
    begin = [i for j, i in enumerate(k) if j == 0 or i - k[j - 1] > 13]
    squeezes = [row(int(i), "squeeze") for i in begin]
    done = [r for r in falls if r["done"] and r["s"] is not None]
    a, b = [r for r in done if r["s"] >= .5], [r for r in done if r["s"] < .5]
    s = lambda q: {"n": len(q), "fell10": sum(r["w"] <= -10 for r in q), "rec": sum(r["rec"] or 0 for r in q), "broke": sum(bool(r["b"]) for r in q)}
    ok = [i for i in range(g.at("1983-01-01"), last - 51) if np.isfinite(spx[i])]
    return {"falls": falls, "squeezes": squeezes, "sum": {"on": s(a), "off": s(b), "usual10": round(float(np.mean([after(i) <= -10 for i in ok])), 3), "usualrec": round(float(np.mean([np.nanmax(rec[i:i + 53]) for i in ok])), 3)}}
