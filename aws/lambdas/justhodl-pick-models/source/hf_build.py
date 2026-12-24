"""hf_build - turns the banks into the published documents. Pure: no S3, no clock, no network.

Inputs (built by lambda_function.py):
  stocks    {ticker: {"m", "mc", "years", "sector", "dead_day", "name"}}   asset-picker-bank, every member since 1996
  now       [current S&P 500 tickers]          changes  FMP historical-sp500-constituent rows
  funds     {symbol: [[date, close]]}          risk-engine-bank (dividend-adjusted funds)
  markets   {symbol: [[date, close]]}          asset-performance-bank (indexes, currencies, commodities)
  fred      {series: [[date, value]]}          OECD 10-year and 3-month rates by country, bills, 10-year Treasury
  today     YYYY-MM-DD (the latest close)      last_me  the last finished month end
"""
from __future__ import annotations

import hf_assets as X
import hf_sharadar as SH
import hf_stock as H
import hf_test as T

START = "1996-01-31"
SH_START = "1997-01-31"   # the Sharadar bank's month-end closes start in 1997
SH_SOURCE = {"source": "sharadar", "survivor": "free",
             "text": "Tested on S&P 500 members as they were each month, companies that later left included, with statements "
                     "as first reported (Sharadar, Khalid's subscription), from 1997. Two models need each stock's daily swings, "
                     "which that bank does not keep: distance to default and low volatility stay on the earlier data, where "
                     "the early years miss part of the companies that later left."}
# 2026-12-24: the survivor-free bank holds month-end prices only, so a model that ranks on daily swings has no signal there
# and must keep its record from the asset picker's bank (1.3.0 dropped both from the scorecard without a word)
NEEDS_DAILY = ("dd", "lowvol")
AP_SOURCE = {"source": "asset-picker", "survivor": "partly",
               "text": "Tested on S&P 500 members of each month; the early years miss part of the companies that later left "
                       "(each year's share is shown)."}
TEST_SOURCE = dict(AP_SOURCE)      # set again at the start of every run (warm containers keep module state)
# id: (name, family, who and when, what it ranks on, sign)
STOCK_MODELS = {
    "resmom": ("Residual momentum", "Momentum", "Blitz, Huij and Martens, 2011",
               "the last 12 months minus the latest month of the move the market does not explain, over its swing (36 months)"),
    "high52": ("52-week high", "Momentum", "George and Hwang, 2004", "how close the price is to its highest month-end close of the past year"),
    "athdeep": ("Far under the record high", "Value", "JustHodl buy checklist rule, re-tested on S&P 500 members of each month",
                "how far the price sits under its highest month-end close so far (the buy checklist asks for 50% or more)"),
    "indmom": ("Industry momentum", "Momentum", "Moskowitz and Grinblatt, 1999", "the 12-1 month momentum of the stock's sector"),
    "lowbeta": ("Betting against beta", "Low risk", "Frazzini and Pedersen, 2014", "low beta to the average S&P 500 member over 36 months"),
    "nsi": ("Buybacks (net share issuance)", "Payout", "Pontiff and Woodgate, 2008", "shares outstanding shrinking over the last year"),
    "agr": ("Asset growth", "Investment", "Cooper, Gulen and Schill, 2008", "total assets growing slowly (fast growers tend to lag)"),
    "magic": ("Magic formula", "Value + quality", "Greenblatt, 2005",
              "operating profit to enterprise value plus return on capital (banks, insurers, utilities and property left out)"),
    "qmj": ("Quality minus junk", "Quality", "Asness, Frazzini and Pedersen, 2019",
            "profitability, growth of profitability, safety (low beta, low debt, low swings) and buybacks"),
    # batch 4 (2026-12-22, his "add any tools that hedge funds and institutional investors use that aren't in my system yet")
    "dd": ("Distance to default (Merton, KMV style)", "Credit risk", "Merton, 1974; Bharath and Shumway, 2008",
           "how many swings the company's value sits above its debt (market value, the stock's swing, current liabilities plus half the long-term debt); safest first"),
    "lowvol": ("Low volatility", "Low risk", "Haugen and Baker, 1991; Baker, Bradley and Wurgler, 2011", "the calmest stocks by their swing over the past year"),
    "lowcorr": ("Betting against correlation", "Low risk", "Asness, Frazzini, Gormsen and Pedersen, 2020",
                "the stocks that move least in step with the average S&P 500 member over 36 months"),
    "lowdbeta": ("Low downside beta", "Low risk", "Ang, Chen and Xing, 2006", "the stocks that fell least with the average member in its down months (36 months)"),
    "lowivol": ("Low idiosyncratic volatility", "Low risk", "Ang, Hodrick, Xing and Zhang, 2006", "the smallest swing the market does not explain (36 months)"),
    "season": ("Same-month seasonality", "Calendar", "Heston and Sadka, 2008", "the stock's average return in next month's calendar month over the past 10 years"),
    "annprem": ("Earnings-month premium", "Calendar", "Frazzini and Lamont, 2007", "companies likely to report next month (they reported in that calendar month a year ago)"),
    "gpa": ("Gross profitability", "Quality", "Novy-Marx, 2013", "gross profit over total assets"),
    "strev": ("Short-term reversal", "Reversal", "Jegadeesh, 1990", "last month's biggest losers first"),
}
BLENDS = {
    "vmq": ("Value + momentum + quality blend", "Blend", "after Asness, Moskowitz and Pedersen, 2013",
            ["bp", "ey", "resmom", "qmj", "accr"], "book to price, earnings yield, residual momentum, quality minus junk and low accruals, ranked and averaged"),
    "def": ("Defensive blend", "Blend", "value, momentum, quality and low risk (AQR style)",
            ["bp", "resmom", "qmj", "lowbeta"], "book to price, residual momentum, quality minus junk and low beta, ranked and averaged"),
}
BLENDS_TRIED = {"vmq", "def", "vm", "early3", "all8"}
EXTRA_BLENDS = {"vm": ["bp", "resmom"], "early3": ["ey", "bp", "accr"],
                "all8": ["resmom", "high52", "lowbeta", "nsi", "agr", "magic", "qmj", "indmom"]}
ASSET_MODELS = {
    "sector": ("Sector rotation", "ETFs", "Moskowitz and Grinblatt, 1999", "the S&P sector funds ranked by 12-1 month momentum, top third held"),
    "gem": ("Dual momentum", "ETFs", "Antonacci, 2012", "US or non-US stocks, whichever rose more over 12 months while beating bills; bonds otherwise"),
    "country": ("Country value + momentum", "Countries", "Asness, Moskowitz and Pedersen, 2013",
                "17 stock markets in dollars ranked by 12-1 momentum and by the 5-year fall to a year ago, top third held"),
    "com_val": ("Commodity value", "Commodities", "Asness, Moskowitz and Pedersen, 2013",
                "18 commodities ranked by their 5-year fall to a year ago (cheap after long falls), top third held"),
    "com_mom": ("Commodity momentum", "Commodities", "Erb and Harvey, 2006", "18 commodities ranked by 12-1 month momentum, top third held"),
    "bond": ("Bond carry + value + momentum", "Bonds", "Koijen, Moskowitz, Pedersen and Vrugt, 2018; Asness and others, 2013",
             "18 countries' 10-year government bonds ranked by curve carry, yield above its 5-year average and the last 12 months' return"),
    "bond_mom": ("Bond momentum", "Bonds", "Moskowitz, Ooi and Pedersen, 2012", "18 countries' 10-year government bonds ranked by the last 12 months' excess return"),
}
DEFAULT_RISK_NOTE = {
    "name": "Default-risk warning", "who": "Merton, 1974; Moody's KMV; Bharath and Shumway, 2008",
    "how": "Each month the S&P 500 members in the bottom fifth by distance to default are flagged. The record counts how often a flagged stock fell 15% or more the next month against all members.",
}
# hedge fund tools batch 4 (2026-12-22): tested the same way (rules on early years, judged 2011 on) and not built, with the numbers
TESTED_LEFT_OUT = [
    ["Factor momentum (Ehsani and Linnainmaa, 2022)", "Own the Fama-French factors that rose over the past 12 months: +0.12%/month over all factors 1964-2010 (t 2.3), +0.03% 2011-2026 (t 0.2). The factors themselves earned about nothing after 2010, so timing them gave nothing either."],
    ["Stock-bond correlation switch", "A 60/40 that leaves bonds (for bills, gold or a mix) when the 36-month stock-bond correlation turns positive: none of six versions beat plain 60/40 in 1996-2010 (Sharpe 0.21-0.41 vs 0.41)."],
    ["Yield-curve recession odds as a stock switch (NY Fed probit)", "Out of stocks when the 10-year minus 3-month bill odds pass 20-50%: never better than holding, 1996-2010 or after (Sharpe 0.21-0.29 vs 0.29; 0.75-0.85 vs 0.87)."],
    ["Implied correlation (Cboe COR3M) and VVIX as a stock switch", "Out of the S&P 500 when either is above its 80th percentile of the past year: worst fall halved 2008-2015, but 4-5 points a year given up 2016-2026, more than the 1.5-point limit."],
    ["Risk-managed momentum (Barroso and Santa-Clara, 2015)", "Works on the long-short momentum factor (Sharpe 0.57 to 0.82 1964-2010, 0.20 to 0.28 after), but it needs shorting; the long-only picks already use residual momentum."],
    ["Stock blends with seasonality and the earnings month added", "Adding them to value + momentum + quality raised 1996-2010 (t 1.8 to 3.7) and lowered 2011-2026 (13.8% to 12.4-12.9% a year): an over-fit, so the blend stays as it was."],
]

NOT_BUILT = [
    ["Analyst estimate revisions", "No free day-by-day history of analysts' estimates back to 1996, so it can't be tested honestly."],
    ["Short interest / days to cover", "No free short interest history for all S&P 500 members before 2012."],
    ["Commodity curve (roll yield)", "No free history of each commodity's futures curve; the commodity models use front-month prices."],
]


def r4(x):
    return None if x is None else round(x, 4)


def pct100(d):
    return {k: round(100 * v, 1) for k, v in H.pct_ranks(d).items()}


def note_of(rec, verdict):
    e, l = rec.get("early") or {}, rec.get("late") or {}
    if verdict == "none" and (l.get("t") or 0) >= 2 and (l.get("cagr") or 0) > (l.get("cagr_all") or 0):
        return "Below the bar on 1996-2010, so not chosen; it did well from 2011 (%+.1f points a year)." % (
            100 * ((l.get("cagr") or 0) - (l.get("cagr_all") or 0)))
    if verdict == "risk" and (l.get("cagr") or 0) - (l.get("cagr_all") or 0) > 0.02:
        return "Below the bar on 1996-2010; from 2011 it beat by %+.1f points a year with a smaller worst fall." % (
            100 * ((l.get("cagr") or 0) - (l.get("cagr_all") or 0)))
    if verdict == "edge":
        return "Beat on 1996-2010 (t %.1f) and again from 2011 (%+.1f points a year)." % (e.get("t") or 0, 100 * ((l.get("cagr") or 0) - (l.get("cagr_all") or 0)))
    if verdict == "risk":
        return "No reliable extra return; from 2011 its picks swung %.0f%% less and fell %.0f%% at worst against %.0f%% for all." % (
            100 * (1 - (l.get("vol") or 0) / (l.get("vol_all") or 1)), -100 * (l.get("mdd") or 0), -100 * (l.get("mdd_all") or 0))
    return "No reliable edge: picks did not beat holding all of them in both periods."


def slim(rec):
    """Record without the long curve, for the main document."""
    out = {k: v for k, v in rec.items() if k not in ("years",)}
    out["all"] = {k: v for k, v in (rec.get("all") or {}).items() if k != "curve"} if rec.get("all") else None
    return out


def model_entry(mid, meta, rec, universe, inputs=None):
    v = rec["verdict"]
    name, family, who, how = meta[:4]
    return {"id": mid, "name": name, "family": family, "who": who, "how": how, "universe": universe, "inputs": inputs,
            "verdict": v, "note": note_of(rec, v), "record": slim(rec)}


# ------------------------------------------------------------------------------------------------ stocks
def coverage_of(panel, days, at):
    cov = {}
    for d in days:
        mem = at(d)
        have = sum(1 for t in mem if t in panel[d])
        c = cov.setdefault(d[:4], [0, 0])
        c[0], c[1] = max(c[0], have), max(c[1], len(mem))
    return [[y, v[0], v[1]] for y, v in sorted(cov.items())]


def stock_side(inp, log):
    TEST_SOURCE.clear()
    TEST_SOURCE.update(AP_SOURCE)
    at = H.membership(inp["now"], inp["changes"])
    stocks = {}
    for t, b in inp["stocks"].items():
        stocks[t] = H.Stock(t, b.get("m"), b.get("mc"), b.get("years"), b.get("sector"), b.get("dead_day"), b.get("ann"))
    last_me = H.Stock.last_me = inp["last_me"]
    T.CASH = {H.shift(d, -1): v for d, v in cash_from(X.monthly(inp["fred"].get("TB3MS"), last_me)).items()}
    days = H.month_days(START, last_me)
    panel, mkt = H.build_panel(stocks, days, at)
    for nm, ns in [(k, v[3]) for k, v in BLENDS.items()] + list(EXTRA_BLENDS.items()):
        for d in days:
            sc = T.composite(panel[d], ns)
            for k, row in panel[d].items():
                row["sig"]["c_" + nm] = sc.get(k)
    records = {}
    for mid in STOCK_MODELS:
        records[mid] = T.test_model(panel, mid)
    records["dd_warn"] = T.tail_odds(panel, "dd")
    for mid in list(BLENDS) + list(EXTRA_BLENDS):
        records["c_" + mid] = T.test_model(panel, "c_" + mid)
    # coverage: members with prices by year (the early years miss part of the companies that later left)
    coverage = coverage_of(panel, days, at)
    # the back test on members as they were (Sharadar, dead companies, statements as first reported) replaces the
    # records when the bank answers; today's ranks and the per-stock history stay on the asset picker's bank
    sh = inp.get("sharadar")
    if sh and len(sh.get("stocks") or {}) >= SH.MIN_NAMES:
        at2 = H.membership(sh["now"], sh["changes"])
        st2 = {t: H.Stock(t, b["m"], b["mc"], b["years"], b.get("sector"), b.get("dead_day"), (inp["stocks"].get(t) or {}).get("ann"))
               for t, b in sh["stocks"].items()}
        days2 = [d for d in days if d >= SH_START]
        panel2, _ = H.build_panel(st2, days2, at2)
        for nm, ns in [(k, v[3]) for k, v in BLENDS.items()] + list(EXTRA_BLENDS.items()):
            for d in days2:
                sc = T.composite(panel2[d], ns)
                for k, row in panel2[d].items():
                    row["sig"]["c_" + nm] = sc.get(k)
        cov2 = coverage_of(panel2, days2, at2)
        if cov2 and all(b and a >= 0.9 * b for _, a, b in cov2):
            for mid in STOCK_MODELS:
                if mid not in NEEDS_DAILY:
                    records[mid] = T.test_model(panel2, mid, survivor="free")
            for mid in list(BLENDS) + list(EXTRA_BLENDS):
                records["c_" + mid] = T.test_model(panel2, "c_" + mid, survivor="free")
            coverage = cov2
            TEST_SOURCE.update(SH_SOURCE)
            log("stocks: back test on members as they were (Sharadar), %d names, %d months from %s" % (len(st2), len(days2), days2[0]))
        else:
            log("stocks: Sharadar coverage too thin, back test stays on the asset picker's bank: %s" % cov2[:5])
    # the running month: month-end closes through the latest close, statements known today
    key = H.month_end(inp["today"])
    members = [t for t in inp["now"]]
    # the running month's average move, from the latest closes
    rs = [stocks[t].ret[key] for t in members if t in stocks and key in stocks[t].ret]
    rs = [r for r in rs if -0.95 < r < 5]
    if len(rs) >= 50:
        mkt[key] = sum(rs) / len(rs)
    month = H.today_month(stocks, members, key, inp["today"], mkt, inp.get("mcaps"))
    for nm, (_, _, _, ns, _) in BLENDS.items():
        sc = T.composite(month, ns)
        for k, row in month.items():
            row["sig"]["c_" + nm] = sc.get(k)
    log("stocks: %d months, %d members scored today (%s)" % (len(days), len(month), key))
    return records, coverage, month, days, at, panel


def stock_rows(month, names, sectors):
    cols = list(STOCK_MODELS) + ["c_vmq", "c_def", "mom", "ey", "bp", "accr"]
    ranks = {c: pct100({t: row["sig"].get(c) for t, row in month.items()}) for c in cols}
    rows = []
    for t, row in month.items():
        s = row["sig"]
        traps = []
        if s.get("altman") is not None and s["altman"] < 1.81:
            traps.append("altman")
        if s.get("beneish") is not None and s["beneish"] > -1.78:
            traps.append("beneish")
        if s.get("dd_low"):
            traps.append("dd")
        rows.append({"t": t, "name": names.get(t), "sector": row.get("sector") or sectors.get(t),
                     "vmq": ranks["c_vmq"].get(t), "def": ranks["c_def"].get(t),
                     "p": {c: ranks[c].get(t) for c in STOCK_MODELS},
                     "v": {"resmom": r4(s.get("resmom")), "high52": r4(s.get("high52")), "beta": r4(s.get("beta")),
                           "nsi": r4(s.get("nsi")), "agr": r4(s.get("agr")), "mom": r4(s.get("mom")), "ey": r4(s.get("ey")),
                           "bp": r4(s.get("bp")), "accr": r4(s.get("accr")), "altman": r4(s.get("altman")),
                           "beneish": r4(s.get("beneish")), "m_ey": r4(s.get("m_ey")), "m_roc": r4(s.get("m_roc")),
                           "dd": r4(s.get("dd")), "vol": r4(-s["lowvol"]) if s.get("lowvol") is not None else None},
                     "traps": traps})
    rows.sort(key=lambda r: (r["vmq"] is None, -(r["vmq"] or 0)))
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    return rows


def dd_flagged(rows, mcaps):
    """Today's default-risk flags (bottom fifth by distance to default), largest companies first:
    [[ticker, name, sector, distance to default, swing over a year, market value]]."""
    out = [[r["t"], r.get("name"), r.get("sector"), r["v"].get("dd"), r["v"].get("vol"), mcaps.get(r["t"])]
           for r in rows if "dd" in r["traps"]]
    out.sort(key=lambda x: (x[5] is None, -(x[5] or 0), x[0]))
    return out

def stock_history(panel, days, keep):
    """{ticker: [[month_end, value+momentum+quality pct, defensive pct]]} for the chart pane (current members)."""
    out = {t: [] for t in keep}
    for d in days:
        m = panel[d]
        a = pct100({t: row["sig"].get("c_vmq") for t, row in m.items()})
        b = pct100({t: row["sig"].get("c_def") for t, row in m.items()})
        for t in keep:
            if t in a or t in b:
                out[t].append([d, a.get(t), b.get(t)])
    return out


def monthly_top(panel, days, model="c_vmq", n=10):
    """each month end's first n names of a blend, former members included, with what they returned over the next month and the
    next three, and the average of every member scored that month: [[month_end, [[t, score, f1, f3], ...], average f1, names]].
    A name with no price a month later is left out only when its own return is unknown for a finished month."""
    out = []
    for i, d in enumerate(days):
        m = panel[d]
        sc = {t: row["sig"].get(model) for t, row in m.items()}
        live = [t for t, v in sc.items() if v is not None and (m[t].get("f1") is not None or i == len(days) - 1)]
        live.sort(key=lambda t: (-sc[t], t))
        f = [m[t]["f1"] for t in live if m[t].get("f1") is not None]
        out.append([d, [[t, r4(sc[t]), r4(m[t].get("f1")), r4(m[t].get("f3"))] for t in live[:n]],
                    round(sum(f) / len(f), 5) if f else None, len(live)])
    return out


# ------------------------------------------------------------------------------------------------ other assets
def gem_record(res, us):
    months = []
    for d, pick, r in res:
        n = H.shift(d, 1)
        b = us[n] / us[d] - 1
        months.append((d, {"pick": r, "all": b, "ex": r - b, "ic": None, "n": 1}))
    rec = T.split(months)
    rec["verdict"] = T.verdict(rec)
    rec["horizons"] = {}
    return rec


def cash_from(tb):
    out, prev = {}, None
    for d in sorted(tb):
        if prev is not None:
            out[d] = tb[prev] / 1200.0
        prev = d
    return out


def splice(primary, back_rets):
    """Level series: `primary` levels, carried back before its first month with `back_rets` monthly returns."""
    if not primary:
        return {}
    out = dict(primary)
    d = min(primary)
    lvl = primary[d]
    while d in back_rets:
        lvl = lvl / (1 + back_rets[d])
        d = H.shift(d, -1)
        out[d] = lvl
    return out


def asset_side(inp, log):
    last_me = inp["last_me"]
    days = H.month_days(START, last_me)
    F = {k: X.monthly(v, last_me) for k, v in inp["funds"].items()}
    M = {k: X.monthly(v, last_me) for k, v in inp["markets"].items()}
    R = {k: X.monthly(v, last_me) for k, v in inp["fred"].items()}
    recs, today = {}, {}
    key_live = H.month_end(inp["today"])
    Flive = {k: X.monthly(v, key_live) for k, v in inp["funds"].items()}
    Mlive = {k: X.monthly(v, key_live) for k, v in inp["markets"].items()}

    def rank_rows(series_live, signals, names, combo=None, extra=None):
        rows = []
        for k, m in series_live.items():
            if key_live not in m:
                continue
            sig = {n: fn(m, key_live) for n, fn in signals.items()}
            rows.append({"k": k, "name": names.get(k, k), "sig": sig, "r12": r4(X.mom12(m, key_live)), "r1": r4(X.rets(m).get(key_live))})
        if combo:
            month = {r["k"]: {"sig": r["sig"]} for r in rows}
            sc = T.composite(month, combo)
            for r in rows:
                r["score"] = None if r["k"] not in sc else round(100 * sc[r["k"]], 1)
        for r in rows:
            r["sig"] = {k: r4(v) for k, v in r["sig"].items()}
        return rows

    # sector funds
    sec = {s: F[s] for s in X.SECTORS if s in F and F[s]}
    p = X.panel_from(sec, days, {"mom": X.mom12_1})
    recs["sector"] = T.test_model(p, "mom", min_names=8, top=1 / 3, kind="funds", survivor="free")
    rows = rank_rows({s: Flive[s] for s in sec if s in Flive}, {"mom": X.mom12_1}, X.SECTOR_NAMES)
    rows.sort(key=lambda r: (r["sig"]["mom"] is None, -(r["sig"]["mom"] or 0)))
    today["sector"] = rows
    # dual momentum
    tb = R.get("TB3MS") or {}
    cash = cash_from(tb)
    gs10 = sorted((R.get("GS10") or {}).items())
    bond_proxy = dict(X.bond_from_yields(gs10, 10))
    fx = {k: M.get(k) or {} for k in ("GBPUSD", "EURUSD", "USDJPY", "USDCAD", "AUDUSD", "USDKRW", "USDCHF", "USDBRL",
                                      "USDMXN", "USDCNY", "USDINR")}
    fx["DEXTAUS"] = R.get("DEXTAUS") or {}
    cty = {}
    for s, (nm, pair, q, dy) in X.COUNTRIES.items():
        if s in M and M[s]:
            cty[s] = X.in_usd(M[s], fx.get(pair) if pair else None, q, dy)
    mix = {}
    for d in H.month_days("1994-01-31", last_me):
        rs = []
        for s in ("^FTSE", "^GDAXI", "^FCHI", "^N225"):
            m = cty.get(s) or {}
            p0 = m.get(H.shift(d, -1))
            if p0 and d in m:
                rs.append(m[d] / p0 - 1)
        if len(rs) == 4:
            mix[d] = sum(rs) / 4
    us, intl, agg = F.get("SPY") or {}, splice(F.get("EFA") or {}, mix), splice(F.get("AGG") or {}, X.rets(bond_proxy))
    res = X.gem(us, intl, agg, cash, days)
    recs["gem"] = gem_record(res, us)
    # live call for dual momentum
    usl, intll, aggl = Flive.get("SPY") or {}, Flive.get("EFA") or {}, Flive.get("AGG") or {}
    c12 = 1.0
    for k in range(12):
        c12 *= 1 + cash.get(H.shift(last_me, -k), 0.0)
    a12, b12 = X.mom12(usl, key_live), X.mom12(intll, key_live)
    hold = None
    if a12 is not None and b12 is not None:
        hold = ("us" if a12 >= b12 else "intl") if max(a12, b12) > c12 - 1 else "bonds"
    today["gem"] = {"us_12m": r4(a12), "intl_12m": r4(b12), "bills_12m": r4(c12 - 1), "bonds_12m": r4(X.mom12(aggl, key_live)),
                    "hold": hold, "history": [[d, pk] for d, pk, _ in res[-36:]]}
    # countries
    p = X.panel_from(cty, days, {"mom": X.mom12_1, "rev": X.rev60})
    for d in days:
        sc = T.composite(p[d], ["mom", "rev"])
        for k, row in p[d].items():
            row["sig"]["vm"] = sc.get(k)
    recs["country"] = T.test_model(p, "vm", min_names=10, top=1 / 3, kind="theme", survivor="free")
    recs["country_parts"] = {n: T.test_model(p, n, min_names=10, top=1 / 3)["verdict"] for n in ("mom", "rev")}
    ctyl = {}
    for s, (nm, pair, q, dy) in X.COUNTRIES.items():
        src = Mlive.get(s)
        if src:
            fxl = {k: Mlive.get(k) or {} for k in fx}
            fxl["DEXTAUS"] = X.monthly(inp["fred"].get("DEXTAUS"), key_live)
            ctyl[s] = X.in_usd(src, fxl.get(pair) if pair else None, q, dy)
    rows = rank_rows(ctyl, {"mom": X.mom12_1, "rev": X.rev60}, {k: v[0] for k, v in X.COUNTRIES.items()}, ["mom", "rev"])
    rows.sort(key=lambda r: (r.get("score") is None, -(r.get("score") or 0)))
    today["country"] = rows
    # commodities
    com = {s: M[s] for s in X.COMMODITIES if s in M and M[s]}
    p = X.panel_from(com, days, {"mom": X.mom12_1, "rev": X.rev60})
    recs["com_val"] = T.test_model(p, "rev", min_names=10, top=1 / 3, kind="funds", survivor="free")
    recs["com_mom"] = T.test_model(p, "mom", min_names=10, top=1 / 3, kind="funds", survivor="free")
    rows = rank_rows({s: Mlive[s] for s in com if s in Mlive}, {"mom": X.mom12_1, "rev": X.rev60}, X.COMMODITIES)
    rows.sort(key=lambda r: (r["sig"]["rev"] is None, -(r["sig"]["rev"] or 0)))
    today["commodity"] = rows
    # government bonds
    bl, sg, ylast = {}, {}, {}
    for cc in X.BOND_CC:
        y10 = R.get("IRLTLT01%sM156N" % cc) or {}
        y3 = dict(R.get("IR3TIB01%sM156N" % cc) or {})
        if cc == "GB" and y3:           # the OECD stopped the pound's 3-month rate in January 2026: the Bank of England's SONIA carries it on
            y3.update({d: v for d, v in (R.get("IUDSOIA") or {}).items() if d > max(y3)})
        if len(y10) < 60 or len(y3) < 60:
            continue
        lv = X.bond_levels(y10, y3)
        bl[cc] = lv
        sg[cc] = X.bond_signals(y10, y3, lv)
        ylast[cc] = (max(y10), y10[max(y10)], y3[max(y3)], max(y3))
    p = {}
    for d in days:
        month = {}
        for cc, lv in bl.items():
            if d not in lv or X.back(lv, d, 12) is None:
                continue
            car, val = sg[cc]
            row = {"sig": {"carry": car(lv, d), "value": val(lv, d), "mom": X.mom12(lv, d)}}
            for h, n in (("f1", 1), ("f3", 3), ("f12", 12)):
                e = lv.get(H.shift(d, n))
                row[h] = None if not e else e / lv[d] - 1
            month[cc] = row
        sc = T.composite(month, ["carry", "value", "mom"])
        for k, row in month.items():
            row["sig"]["cvm"] = sc.get(k)
        p[d] = month
    recs["bond"] = T.test_model(p, "cvm", min_names=10, top=1 / 3, funded=False, kind="funds", survivor="free")
    recs["bond_mom"] = T.test_model(p, "mom", min_names=10, top=1 / 3, funded=False, kind="funds", survivor="free")
    recs["bond_parts"] = {n: T.test_model(p, n, min_names=10, top=1 / 3)["verdict"] for n in ("carry", "value")}
    # today's bond ranks use each country's latest month (some publish a month late)
    rows = []
    for cc, lv in bl.items():
        d = max(lv)
        if d < H.shift(last_me, -3):
            continue
        car, val = sg[cc]
        rows.append({"k": cc, "name": X.BOND_CC[cc], "as_of": d, "y10": ylast[cc][1], "y3m": ylast[cc][2], "y3m_as_of": ylast[cc][3],
                     "sig": {"carry": r4(car(lv, d)), "value": r4(val(lv, d)), "mom": r4(X.mom12(lv, d))}})
    month = {r["k"]: {"sig": r["sig"]} for r in rows}
    sc = T.composite(month, ["carry", "value", "mom"])
    for r in rows:
        r["score"] = None if r["k"] not in sc else round(100 * sc[r["k"]], 1)
    rows.sort(key=lambda r: (r["score"] is None, -(r["score"] or 0)))
    today["bond"] = rows
    # the S&P 500 benchmark row every list starts with
    spy = Flive.get("SPY") or {}
    today["bench"] = {"k": "SPY", "name": "S&P 500", "r12": r4(X.mom12(spy, key_live)), "r1": r4(X.rets(spy).get(key_live)),
                      "mom": r4(X.mom12_1(spy, key_live)), "rev": r4(X.rev60(spy, key_live))}
    log("assets: sectors %d, countries %d, commodities %d, bonds %d, dual momentum holds %s" % (
        len(today["sector"]), len(today["country"]), len(today["commodity"]), len(today["bond"]), hold))
    return recs, today


# ------------------------------------------------------------------------------------------------ build
def build(inp, generated, log=print):
    srec, coverage, month, days, at, panel = stock_side(inp, log)
    arec, today = asset_side(inp, log)
    models, curves = [], {}
    for mid, meta in STOCK_MODELS.items():
        if not (srec.get(mid) or {}).get("all"):
            log("model %s: too few months to test, left off the page" % mid)
            continue
        models.append(model_entry(mid, meta, srec[mid], "S&P 500 members"))
        curves[mid] = {"curve": srec[mid]["all"]["curve"], "years": srec[mid]["years"]}
    for mid, meta in BLENDS.items():
        e = model_entry(mid, meta, srec["c_" + mid], "S&P 500 members", meta[3])
        e["how"] = meta[4]
        models.append(e)
        curves[mid] = {"curve": srec["c_" + mid]["all"]["curve"], "years": srec["c_" + mid]["years"]}
    tried = {k: {"verdict": srec["c_" + k]["verdict"], "late_cagr": (srec["c_" + k]["late"] or {}).get("cagr"),
                 "late_cagr_all": (srec["c_" + k]["late"] or {}).get("cagr_all"),
                 "sharpe": (srec["c_" + k]["all"] or {}).get("sharpe"), "inputs": EXTRA_BLENDS.get(k) or BLENDS[k][3]}
             for k in list(BLENDS) + list(EXTRA_BLENDS)}
    universes = {"sector": "11 S&P sector funds", "gem": "S&P 500, non-US stocks, US bonds", "country": "17 stock markets",
                 "com_val": "18 commodities", "com_mom": "18 commodities", "bond": "18 government bond markets",
                 "bond_mom": "18 government bond markets"}
    for mid, meta in ASSET_MODELS.items():
        e = model_entry(mid, meta, arec[mid], universes[mid])
        if mid == "gem":
            e["vs"] = "S&P 500"
        models.append(e)
        curves[mid] = {"curve": arec[mid]["all"]["curve"], "years": arec[mid]["years"]}
    names = {t: (inp["stocks"].get(t) or {}).get("name") for t in inp["now"]}
    sectors = {t: (inp["stocks"].get(t) or {}).get("sector") for t in inp["now"]}
    rows = stock_rows(month, names, sectors)
    counts = {"edge": sum(1 for m in models if m["verdict"] == "edge"), "risk": sum(1 for m in models if m["verdict"] == "risk"),
              "none": sum(1 for m in models if m["verdict"] == "none")}
    spx = {"name": "S&P 500 (all members, equal weight)", "record": slim(srec["resmom"])["all"]}
    hist = stock_history(panel, days, [r["t"] for r in rows])
    doc = {
        "engine": "justhodl-pick-models", "generated_at": generated, "as_of": inp["today"], "month_end": inp["last_me"],
        "counts": counts, "models": models, "blends_tried": tried, "not_built": NOT_BUILT, "coverage": coverage, "test_source": dict(TEST_SOURCE),
        "default_risk": dict(DEFAULT_RISK_NOTE, record=srec["dd_warn"], flagged_today=sum(1 for r in rows if "dd" in r["traps"]),
                             flagged=dd_flagged(rows, inp.get("mcaps") or {})),
        "tested_left_out": TESTED_LEFT_OUT,
        "bench": today["bench"], "stocks": rows[:60], "stocks_total": len(rows),
        "top_def": [{k: x.get(k) for k in ("t", "name", "sector", "def")} for x in sorted([x for x in rows if x.get("def") is not None], key=lambda x: -x["def"])[:15]],
        "sector": today["sector"], "gem": today["gem"], "country": today["country"], "commodity": today["commodity"],
        "bond": today["bond"], "bond_parts": arec["bond_parts"], "country_parts": arec["country_parts"],
        "spx_note": spx["name"],
        "method": [
            "Each model ranks its names at every month end on what was known that day (statements only from their filing day).",
            "The top fifth (stocks) or top third (funds, markets, commodities, bonds) is held for a month and compared with holding all of them equally.",
            "Rules are fixed on 1996-2010 and judged only on 2011-2026: edge = beat in both periods; cut risk = smaller swings or worst fall from 2011 without giving up more than 1.5 points a year; none = neither.",
            "Stocks are the S&P 500 members of each month, former members included where prices exist. Early years miss part of the companies that later left (see coverage), which flatters 1996-2005 for every model alike.",
            "Five stock blends were tried; all five are listed with their records, so the blend shown first is not the only one that was looked at.",
        ],
    }
    record = {"engine": "justhodl-pick-models", "generated_at": generated, "curves": curves, "test_source": dict(TEST_SOURCE)}
    full = {"engine": "justhodl-pick-models", "generated_at": generated, "as_of": inp["today"], "rows": rows,
            "monthly_top": monthly_top(panel, days)}
    return doc, record, full, hist
