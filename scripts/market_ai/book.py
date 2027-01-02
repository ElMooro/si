"""book - the words his brain is read with: everything the note reader may name, and how each is measured in JustHodl's data.

Each entry: name the reader uses -> (kind, series in the brain check's language, plain name, what else notes call it)
kinds: p a price or an amount (moves counted in percent) | l a level (moves counted in points) | g something that grows (change on a year)
       x something notes talk about that has no long monthly history here: an idea about it is kept and counted, not tested."""
from __future__ import annotations

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "aws/lambdas/justhodl-brain-check/source"))
import bc_core as BC  # noqa: E402
import bc_round2 as R2  # noqa: E402

NETLIQ = "(walcl - tga - rrp*1000)"
# more of the plumbing than the brain check had: key -> (source, how a month is made of it, months until it is known, name)
MORE = {"deposits": ("FRED:DPSACBW027SBOG", "avg", 0, "Bank deposits"), "moneyfunds": ("FRED:MMMFFAQ027S", "quarter", 3, "Money market funds"), "discount": ("FRED:WLCFLPCL", "avg", 0, "Discount window loans"),
        "swaplines": ("FRED:SWPT", "avg", 0, "Fed swap lines"), "foreign_ust": ("FRED:FDHBFIN", "quarter", 5, "Treasuries held abroad"), "usdebt": ("FRED:GFDEBTN", "quarter", 3, "US government debt"), "cp3m": ("FRED:DCPF3M", "avg", 0, "Bank commercial paper"),
        "tb3d": ("FRED:DTB3", "avg", 0, "3-month bill, daily"), "bankcredit": ("FRED:TOTBKCR", "avg", 0, "Bank credit"), "fedtreas": ("FRED:TREAST", "avg", 0, "Treasuries held by the Fed"), "inr": ("FRED:DEXINUS", "last", 0, "Rupee per dollar"),
        "breadth200": ("JH:breadth200", "last", 0, "S&P 500 stocks above their 200-day average"), "cape": ("JH:cape", "last", 1, "S&P 500 price against ten years of earnings"), "ustfails": ("JH:fails", "avg", 1, "Failed Treasury deliveries")}
R2.VOCAB.update({k: v for k, v in MORE.items() if k not in R2.VOCAB})

BOOK = {
    # stocks
    "sp500": ("p", "spx", "the S&P 500", "stocks, equities, the market, risk assets, SPX, SPY"), "nasdaq": ("p", "ndx", "the Nasdaq 100", "QQQ, NDX, growth stocks"), "dow": ("p", "dji", "the Dow", "DJI"),
    "small_caps": ("p", "rut", "small companies", "Russell 2000, IWM"), "foreign_stocks": ("p", "efa", "developed foreign stocks", "EFA, international"), "emerging_stocks": ("p", "eem", "emerging market stocks", "EEM, EM"),
    "china_stocks": ("p", "fxi", "Chinese stocks", "FXI, Shanghai"), "hong_kong": ("p", "hsi", "the Hang Seng", "HSI"), "japan_stocks": ("p", "nikkei", "Japanese stocks", "Nikkei"), "europe_stocks": ("p", "dax", "German stocks", "DAX, Euro stocks"),
    "korea_stocks": ("p", "kospi", "Korean stocks", "KOSPI"), "brazil_stocks": ("p", "ewz", "Brazilian stocks", "EWZ"), "banks": ("p", "kre", "regional banks", "bank stocks, KRE, KBW"), "financials": ("p", "xlf", "financial stocks", "XLF"),
    "tech": ("p", "xlk", "technology stocks", "XLK"), "chips": ("p", "sox", "semiconductor stocks", "semis, SOX, SMH"), "energy_stocks": ("p", "xle", "energy stocks", "XLE, oil companies"), "utilities": ("p", "xlu", "utilities", "XLU"),
    "staples": ("p", "xlp", "consumer staples", "XLP, defensives"), "discretionary": ("p", "xly", "consumer discretionary stocks", "XLY"), "health_care": ("p", "xlv", "health care stocks", "XLV"), "industrials": ("p", "xli", "industrial stocks", "XLI"),
    "materials": ("p", "xlb", "materials stocks", "XLB"), "homebuilders": ("p", "xhb", "homebuilders", "XHB"), "retail_stocks": ("p", "xrt", "retail stocks", "XRT"), "gold_miners": ("p", "gdx", "gold miners", "GDX"),
    # goods, coins, currencies
    "gold": ("p", "gold", "gold", "XAU, GLD"), "silver": ("p", "silver", "silver", "SLV"), "copper": ("p", "copper", "copper", ""), "oil": ("p", "oil", "oil", "crude, WTI, Brent"), "natgas": ("p", "natgas", "natural gas", ""),
    "bitcoin": ("p", "btc", "Bitcoin", "BTC, crypto"), "ether": ("p", "eth", "Ether", "ETH, altcoins"), "dollar": ("p", "dxy", "the dollar", "DXY, USD"), "euro": ("p", "eur", "the euro", "EURUSD"),
    "yen": ("p", "1/jpy", "the yen", "yen getting stronger = up; USDJPY rising = down"), "yuan": ("p", "1/cny", "the yuan", "CNY; USDCNY rising = down"), "pound": ("p", "gbp", "the pound", "GBPUSD"), "aussie": ("p", "aud", "the Australian dollar", "AUDUSD"),
    "emerging_currencies": ("p", "1/mxn", "the Mexican peso, for emerging currencies", "EM currencies"),
    # bonds and rates
    "treasuries": ("p", "tlt", "long Treasuries", "bond prices, TLT; rises when yields fall"), "corporate_bonds": ("p", "lqd", "investment grade bonds", "LQD"), "junk_bonds": ("p", "hyg", "high yield bonds", "HYG, JNK"),
    "yield_10y": ("l", "dgs10", "the 10-year yield", "long rates, US10Y, bond yields"), "yield_2y": ("l", "dgs2", "the 2-year yield", "US02Y"), "yield_30y": ("l", "dgs30", "the 30-year yield", "US30Y"), "yield_3m": ("l", "dgs3mo", "the 3-month bill yield", "T-bill yields"),
    "real_yield": ("l", "real10", "the 10-year real yield", "TIPS yield"), "breakevens": ("l", "bei10", "expected inflation", "inflation expectations"), "fed_rate": ("l", "dff", "the fed funds rate", "Fed hikes = up, Fed cuts = down, interest rates"),
    "curve_10y2y": ("l", "t10y2y", "the 10-year minus 2-year curve", "yield curve"), "curve_10y3m": ("l", "t10y3m", "the 10-year minus 3-month curve", ""), "mortgage_rate": ("l", "mort30", "mortgage rates", ""),
    "japan_yield": ("l", "jgb10", "Japan's 10-year yield", "JGB, BOJ hiking"), "germany_yield": ("l", "bund", "Germany's 10-year yield", "Bund"), "italy_spread": ("l", "btp - bund", "Italy's yield over Germany's", "BTP-Bund"), "uk_yield": ("l", "gilt10", "the UK 10-year yield", "gilts"),
    # credit and stress
    "junk_spread": ("l", "hy", "the high yield spread", "HY OAS, credit spreads, credit stress"), "ig_spread": ("l", "ig", "the investment grade spread", ""), "ccc_spread": ("l", "ccc", "the CCC spread", ""), "em_spread": ("l", "em_oas", "emerging company spreads", ""),
    "vix": ("l", "vix", "the VIX", "volatility, fear"), "bond_volatility": ("l", "move", "the MOVE index", "MOVE"), "bank_funding_stress": ("l", "ted", "the TED spread", "LIBOR-OIS, FRA-OIS, TED"), "bank_paper_spread": ("l", "cp3m - tb3d", "bank paper over bills", "commercial paper spread"),
    "loan_standards": ("l", "sloos", "banks tightening lending", "lending standards tighter = up"), "card_delinquency": ("l", "card_delinq", "late credit card payments", "delinquencies, defaults"), "financial_conditions": ("l", "nfci", "tightness of financial conditions", "tighter = up"),
    # plumbing and money
    "fed_balance": ("g", "walcl", "the Fed's balance sheet", "QE = up, QT = down, money printing"), "fed_treasuries": ("g", "fedtreas", "the Fed's Treasuries", "Fed buying Treasuries"), "reserves": ("g", "reserves", "bank reserves", ""),
    "net_liquidity": ("p", NETLIQ, "Fed net liquidity", "liquidity, global liquidity"), "treasury_cash": ("p", "tga", "the Treasury's cash", "TGA"), "reverse_repo": ("p", "rrp", "cash parked at the Fed", "RRP, ON RRP"),
    "repo_stress": ("l", "sofr_max - effr", "repo above the fed funds rate", "SOFR spike, repo rates, funding stress"), "sofr": ("l", "sofr_max", "SOFR", ""), "swap_lines": ("p", "swaplines", "the Fed's dollar swap lines", "dollar shortage abroad, eurodollar stress"),
    "discount_window": ("p", "discount", "discount window loans", "banks borrowing from the Fed"), "money_supply": ("g", "m2", "money supply (M2)", "M2"), "monetary_base": ("g", "mbase", "the monetary base", ""), "bank_deposits": ("g", "deposits", "bank deposits", ""),
    "money_funds": ("g", "moneyfunds", "money market funds", "cash on the sidelines, MMF"), "bank_lending": ("g", "loans", "bank lending", "credit growth, credit creation, loans"), "business_loans": ("g", "ci_loans", "business loans", ""), "consumer_credit": ("g", "cons_credit", "consumer credit", ""),
    "margin_debt": ("g", "margin", "margin debt", "leverage"), "foreign_treasury_holdings": ("g", "foreign_ust", "Treasuries held abroad", "China or Japan selling Treasuries = down"), "government_debt": ("g", "usdebt", "US government debt", "deficits, Treasury issuance, bond supply"),
    # the economy
    "inflation": ("g", "cpi", "inflation", "CPI, prices"), "core_inflation": ("g", "core_cpi", "core inflation", "core PCE"), "producer_prices": ("g", "ppi", "producer prices", "PPI"), "unemployment": ("l", "unrate", "unemployment", "jobless rate, layoffs"),
    "jobless_claims": ("p", "claims", "jobless claims", ""), "payrolls": ("g", "payems", "payrolls", "jobs, NFP"), "job_openings": ("g", "jolts", "job openings", "JOLTS"), "retail_sales": ("g", "retail", "retail sales", "consumer spending"),
    "industrial_output": ("g", "indpro", "industrial production", "ISM, PMI, manufacturing"), "growth": ("g", "gdp", "real GDP", "economic growth, the economy"), "profits": ("g", "profits", "company profits", "earnings"), "capital_orders": ("g", "neworder", "capital goods orders", "new orders, durable goods"),
    "housing_starts": ("p", "houst", "housing starts", ""), "building_permits": ("p", "permit", "building permits", ""), "home_prices": ("g", "caseshiller", "home prices", "real estate, housing"), "sentiment": ("l", "umcsent", "consumer sentiment", ""),
    "savings_rate": ("l", "psave", "the saving rate", ""), "trade_balance": ("l", "trade", "the trade balance", "smaller deficit = up"), "recession": ("e", "usrec", "a recession", "slump, depression"), "crisis": ("e", "", "a market crash", "black swan, collapse, systemic event"),
    # what is measured in other ways, and what has no long monthly history here yet
    "valuation": ("l", "cape", "how dear stocks are", "PE, CAPE, Buffett indicator; expensive = high, cheap = low"), "breadth": ("l", "breadth200", "the share of stocks in an uptrend", "market breadth, advance decline, new highs and lows, stocks above their 200-day"), "positioning": ("x", "", "how investors are placed", "COT, short interest, hedge funds long or short"),
    "options_flow": ("x", "", "options and dealer hedging", "gamma, put/call, OPEX"), "insiders": ("x", "", "company insiders and buybacks", "insider buying, buybacks"), "collateral_shortage": ("p", "ustfails", "failed Treasury deliveries", "collateral shortage, rehypothecation trouble, fails to deliver"),
    "politics": ("x", "", "politics and war", "elections, tariffs, sanctions, war"), "chart_pattern": ("x", "", "chart patterns", "moving average, RSI, Wyckoff, support, breakout"), "single_company": ("x", "", "one company", "any named company"), "season": ("x", "", "the time of year", "month, quarter end, holidays"),
}
STATES = ("up", "down", "high", "low", "record", "inverted", "steepens", "above", "below")
MOVE = {"dxy": 5, "eur": 5, "gbp": 7, "aud": 8, "1/jpy": 7, "1/cny": 3, "1/mxn": 8, "tlt": 8, "lqd": 5, "hyg": 6, "xlu": 10, "xlp": 10, "spx": 10, "dji": 10, "efa": 12, "xlv": 10, NETLIQ: 5, "tga": 40, "rrp": 50, "claims": 10, "houst": 10, "permit": 10, "swaplines": 100, "discount": 50, "gold": 10, "ustfails": 50}
STEP = {"hy": 1, "ig": .4, "ccc": 2, "em_oas": 1, "move": 20, "vix": 7, "sloos": 10, "umcsent": 10, "nfci": .2, "ted": .2, "cp3m - tb3d": .2, "sofr_max - effr": .1, "btp - bund": .5, "card_delinq": .3, "trade": 5000, "psave": 1.5, "jgb10": .25, "real10": .5, "bei10": .3, "unrate": .4, "t10y2y": .5, "t10y3m": .7, "cape": 3, "breadth200": 20}
LEVEL = {"hy": (2, 25), "ig": (.4, 8), "ccc": (4, 50), "move": (40, 280), "vix": (9, 85), "dxy": (70, 165), "t10y3m": (-3, 5), "t10y2y": (-3, 5), "real10": (-2, 5), "dgs10": (.4, 16), "dgs2": (.1, 17), "dgs30": (1, 16), "dgs3mo": (0, 16), "bei10": (0, 4), "dff": (0, 20),
         "sofr_max": (0, 10), "ted": (0, 5), "unrate": (3, 16), "claims": (150000, 900000), "oil": (15, 150), "mort30": (2.5, 18), "sloos": (-30, 90), "umcsent": (45, 115), "eur": (.8, 1.7), "gold": (250, 6000), "copper": (.6, 8), "natgas": (1.4, 15), "silver": (3.5, 100), "cpi": (-2, 15),
         "core_cpi": (0, 14), "ppi": (-8, 25), "m2": (-5, 28), "jgb10": (-.3, 6), "bund": (-1, 9), "spx": (400, 12000), "btc": (100, 400000), "cape": (5, 50), "breadth200": (0, 100)}


def cap(w):
    return w[0].upper() + w[1:]


def cause(name, state, number=None):
    """-> (rule in the brain check's language, the same in words), or None when it can't be measured."""
    if name not in BOOK:
        return None
    kind, e, nm, _ = BOOK[name]
    N = nm[0].upper() + nm[1:]
    if kind == "x":
        return None
    if name == "crisis":
        return "from_hi(spx, 12) < -20", "The S&P 500 a fifth or more below its high of the year"
    if name == "recession":
        return "usrec > 0.5", "A recession under way"
    q = "(%s)" % e if any(c in e for c in "-/*") and not e.startswith("(") else e
    lvl = "yoy(%s)" % q if kind == "g" else q
    if state in ("above", "below"):
        v = number
        if v is None or e not in LEVEL:
            return None
        if e in ("hy", "ig", "ccc", "em_oas") and v >= 60:
            v /= 100
        if e == "claims" and v < 1000:
            v *= 1000
        if not LEVEL[e][0] <= v <= LEVEL[e][1]:
            return None
        return "%s %s %g" % (lvl, ">" if state == "above" else "<", v), "%s %s %g" % (N, state, v)
    if state == "inverted":
        return ("%s < 0" % q, "%s inverted" % N) if e.startswith("t10") else None
    if state == "steepens":
        return ("chg(%s, 6) > 0.5" % q, "%s steepening by half a point in 6 months" % N) if e.startswith("t10") else None
    if state == "record":
        return ("from_hi(%s, 60) > -0.5" % q, "%s at a five-year high" % N) if kind == "p" else ("rank(%s, 60) >= 98" % lvl, "%s at a five-year high" % N)
    if state in ("high", "low"):
        return "rank(%s, 60) %s %d" % (lvl, ">=" if state == "high" else "<=", 90 if state == "high" else 10), "%s among its %s tenth of five years" % (N if kind != "g" else "Growth of " + nm, "highest" if state == "high" else "lowest")
    up = state == "up"
    if kind == "p":
        v = MOVE.get(e, 15)
        return "pct(%s, 6) %s %g" % (q, ">" if up else "<", v if up else -v), "%s %s %g%% or more in 6 months" % (N, "up" if up else "down", v)
    if kind == "g":
        return "chg(yoy(%s), 6) %s 0" % (q, ">" if up else "<"), "Growth of %s %s" % (nm, "picking up" if up else "slowing")
    v = STEP.get(e, .5)
    return "chg(%s, 6) %s %g" % (q, ">" if up else "<", v if up else -v), "%s %s by %g in 6 months" % (N, "up" if up else "down", v)


ALIAS = {"sp500": "spx", "nasdaq": "ndx", "emerging_stocks": "eem", "gold": "gold", "oil": "oil", "copper": "copper", "bitcoin": "btc", "treasuries": "tlt", "foreign_stocks": "efa"}


def effect(name, way, soon):
    """-> (target, direction, words)."""
    if name not in BOOK:
        return None
    kind, e, nm, _ = BOOK[name]
    if kind == "x":
        return None
    if name == "recession":
        return "rec12", 1 if way != "down" else -1, "a recession within 12 months" if way != "down" else "no recession within 12 months"
    if name == "crisis" or (name == "sp500" and way == "crash"):
        return ("spx_dd6", -1, "a deeper S&P 500 fall within 6 months") if soon else ("spx_dd12", -1, "a deeper S&P 500 fall within 12 months")
    if name == "bitcoin" and way == "crash":
        return "btc_dd12", -1, "a deeper Bitcoin fall within 12 months"
    d = 1 if way == "up" else -1
    if name == "dollar" and not soon:
        return "dollar_6m", d, "%s %s over the next 6 months" % (nm, "higher" if d > 0 else "lower")
    if name == "yield_10y" and not soon:
        return "dgs10_chg6", d, "%s %s over the next 6 months" % (nm, "higher" if d > 0 else "lower")
    if name == "junk_spread" and not soon:
        return "hy_chg6", d, "%s %s over the next 6 months" % (nm, "wider" if d > 0 else "tighter")
    h = 3 if soon else 12 if kind == "p" else 6
    k = ALIAS.get(name)
    t = "spx_3m" if name == "sp500" and soon else "%s_12m" % k if k and not soon else "n:%s_%d" % (name, h)
    word = ("faster" if d > 0 else "slower") if kind == "g" else ("higher" if d > 0 else "lower")
    return t, d, "%s %s over the next %d months" % (("growth of " + nm) if kind == "g" else nm, word, h)


def targets(data, wanted):
    """the outcomes the brain check doesn't have, measured the same way: {target: {month: what followed}}. Their bar is a fifth of a usual move."""
    import statistics
    import bc_expr as X
    out = {}
    for t in wanted:
        if not t.startswith("n:"):
            continue
        name, h = t[2:].rsplit("_", 1)
        kind, e, nm, _ = BOOK[name]
        try:
            if any(not data.get(u) for u in X.names_in(e)):
                continue
            s = X.evaluate("yoy(%s)" % e if kind == "g" else e, data).d
        except Exception:  # noqa: BLE001
            continue
        y = BC.fwd_pct(s, int(h)) if kind == "p" else BC.fwd_chg(s, int(h))
        if len(y) < 100:
            continue
        sd = statistics.pstdev(sorted(y.values())[len(y) // 50: -(len(y) // 50) or None])       # without the wildest months
        BC.TARGETS[t] = {"name": nm, "unit": "%" if kind == "p" else "pts", "thr": .2 * sd}
        out[t] = y
    return out


def empty(causes, effect_name):
    """"gold up > gold up" says nothing; "gold at a record > gold down" does."""
    return len(causes) == 1 and causes[0][0] == effect_name and causes[0][1] in ("up", "down")


def rule(causes, eff):
    """causes: [(name, state, number)], one or two; eff: (name, way, soon) -> the rule to test, or None when JustHodl can't measure it."""
    c, e = [cause(*x) for x in causes], effect(*eff)
    if not e or any(x is None for x in c) or empty(causes, eff[0]):
        return None
    ex = c[0][0] if len(c) == 1 else " & ".join("(%s)" % x[0] for x in c)
    w0 = [x[1] if i == 0 or x[1].startswith(("S&P", "Fed", "Bitcoin", "Ether", "German", "Japan", "Chinese", "Korean", "Brazil", "Italy", "Treasur", "US ")) else x[1][0].lower() + x[1][1:] for i, x in enumerate(c)]
    w = w0[0] if len(w0) == 1 else ", ".join(w0[:-1]) + " and " + w0[-1]
    return {"expr": ex, "target": e[0], "dir": e[1], "words": "%s: %s" % (w, e[2])}


def sentence(causes, eff):
    """the idea in plain words, for asking whether the note really says it."""
    S = {"up": "%s rises", "down": "%s falls", "high": "%s is very high", "low": "%s is very low", "record": "%s is at a record high", "inverted": "%s is inverted", "steepens": "%s steepens", "above": "%s is above {}", "below": "%s is below {}"}
    G = {"up": "growth of %s picks up", "down": "growth of %s slows"}
    a = []
    for n, s, v in causes:
        nm = BOOK[n][2]
        a.append((nm if BOOK[n][0] == "e" else (S[s]).replace("{}", "%g" % v if v is not None else "") % nm) + (" happens" if BOOK[n][0] == "e" else ""))
    n, w, soon = eff
    nm = BOOK[n][2]
    b = ("%s follows" if w != "down" else "%s becomes less likely") % nm if BOOK[n][0] == "e" else "%s %s" % (nm, {"up": "goes up", "down": "goes down", "crash": "crashes"}[w])
    return "When %s, %s." % (" and ".join(a), b)
