"""focus - what his brain links to each prediction, so that the market AI can give those readings more weight.

(Khalid, 2026-12-28 15:38 UTC: "thats where i keep feeding it the most important financial intel".)

The ideas read out of his notes say which things he expects to move which others, and how many notes say so. Two changes come from it for
every short prediction, tested like all others on 2003-2010 and on 2011 to today, and then on live days before one may be used:
  "your notes' links weigh more"    all readings stay, those his notes link to the prediction count up to three times as much
  "only what your notes link to it"  nothing else is looked at"""
from __future__ import annotations

import numpy as np

MORE, ONLY = "your notes' links weigh more", "only what your notes link to it"
# names in book.py -> the short predictions' own readings
SID = {"sp500": ["px:SPY"], "dow": ["px:SPY"], "crisis": ["px:SPY", "fred:VIXCLS"], "nasdaq": ["px:QQQ"], "tech": ["px:XLK", "px:QQQ"], "small_caps": ["px:IWM"], "emerging_stocks": ["px:EEM"], "china_stocks": ["px:HSI", "px:EEM"], "hong_kong": ["px:HSI"], "europe_stocks": ["px:GDAXI"],
       "banks": ["px:XLF"], "financials": ["px:XLF"], "chips": ["px:SMH"], "utilities": ["px:XLU"], "staples": ["px:XLP", "px:XLU"], "gold": ["px:GOLD"], "gold_miners": ["px:GOLD"], "silver": ["px:SILVER"], "copper": ["px:COPPER"], "oil": ["px:OIL"],
       "bitcoin": ["px:BTC"], "ether": ["px:ETH", "px:BTC"], "dollar": ["px:DXY"], "euro": ["px:DXY"], "treasuries": ["px:TLT", "px:IEF"], "corporate_bonds": ["px:LQD"], "junk_bonds": ["px:HYG"], "yield_10y": ["fred:DGS10"], "yield_30y": ["fred:DGS30", "fred:DGS10", "px:TLT"], "yield_2y": ["fred:DGS2"],
       "real_yield": ["fred:DFII10"], "breakevens": ["fred:T10YIE"], "inflation": ["fred:CPIAUCSL:12m", "fred:T10YIE"], "fed_rate": ["fred:DFF", "fred:DGS2"], "curve_10y2y": ["gap:10y2y"], "curve_10y3m": ["gap:10y3m"], "junk_spread": ["ice:BAMLH0A0HYM2"], "ccc_spread": ["ice:BAMLH0A3HYC", "ice:BAMLH0A0HYM2"],
       "ig_spread": ["ice:BAMLC0A0CM", "fred:BAA10Y"], "vix": ["fred:VIXCLS", "fred:VXVCLS", "gap:vix_term", "calc:swings", "calc:vix_over_swings"], "bank_funding_stress": ["gap:cp_bill"], "bank_paper_spread": ["gap:cp_bill"], "financial_conditions": ["ice:BAMLH0A0HYM2", "fred:VIXCLS", "px:DXY"],
       "fed_balance": ["fred:WALCL"], "fed_treasuries": ["fred:WALCL"], "reserves": ["fred:WRESBAL"], "net_liquidity": ["eng:liquidity-history:weekly/net"], "treasury_cash": ["fred:WTREGEN"], "reverse_repo": ["repo:rrp"], "repo_stress": ["repo:gap", "gap:sofr_iorb", "repo:ft"],
       "sofr": ["gap:sofr_iorb", "repo:gap"], "money_supply": ["fred:M2SL:12m", "fred:WALCL", "eng:liquidity-history:weekly/net"], "monetary_base": ["fred:WRESBAL"], "jobless_claims": ["fred:ICSA"], "unemployment": ["fred:UNRATE:3m", "fred:ICSA"], "sentiment": ["fred:UMCSENT:3m", "web:sf_news", "eng:smart-money-reads/history:cols/fear"],
       "yen": ["fred:DEXJPUS"], "yuan": ["fred:DEXCHUS"], "japan_stocks": ["px:N225"], "energy_stocks": ["px:XLE", "px:OIL"], "discretionary": ["px:XLY"], "health_care": ["px:XLV"], "industrials": ["px:XLI"], "materials": ["px:XLB"], "foreign_stocks": ["px:EFA"], "em_spread": ["px:EMB"],
       "natgas": ["px:NATGAS"], "yield_3m": ["fred:DGS3MO"], "swap_lines": ["fred:SWPT"], "discount_window": ["fred:WLCFLPCL"], "bank_lending": ["fred:TOTBKCR"], "business_loans": ["fred:BUSLOANS"], "money_funds": ["fred:WRMFNS"], "core_inflation": ["fred:CPILFESL:12m"], "payrolls": ["fred:PAYEMS:3m"],
       "industrial_output": ["fred:INDPRO:12m"], "retail_sales": ["fred:RSAFS:12m"], "housing_starts": ["fred:HOUST:12m"], "building_permits": ["fred:PERMIT:12m"], "capital_orders": ["fred:NEWORDER:12m"], "politics": ["web:epu", "web:gpr:gprd"], "positioning": ["eng:smart-money-reads/history:cols/crowd"], "season": ["cal:"]}
# a prediction's own subject, as the notes may name it
ABOUT = {"up_SPY": ("sp500", "dow", "crisis"), "fall_SPY": ("crisis", "sp500"), "up_QQQ": ("nasdaq", "tech", "chips", "sp500"), "up_IWM": ("small_caps", "banks", "sp500"), "up_EEM": ("emerging_stocks", "china_stocks", "hong_kong", "brazil_stocks", "emerging_currencies"), "up_TLT": ("treasuries", "yield_10y", "yield_30y"),
         "up_HYG": ("junk_bonds", "junk_spread", "corporate_bonds"), "up_GOLD": ("gold", "gold_miners", "silver"), "up_OIL": ("oil", "energy_stocks"), "up_DXY": ("dollar", "euro", "yen"), "up_BTC": ("bitcoin", "ether"), "vix": ("vix", "crisis", "sp500"), "y10": ("yield_10y", "treasuries", "yield_30y"),
         "hy": ("junk_spread", "junk_bonds", "crisis"), "tight": ("financial_conditions", "junk_spread", "crisis", "loan_standards"), "repo": ("repo_stress", "sofr"), "cp": ("bank_paper_spread", "bank_funding_stress"), "reserves": ("reserves", "monetary_base"), "netliq": ("net_liquidity", "reserves", "money_supply")}


def voice(a):
    """how much an idea counts: each of his own notes that says it is one. Videos are another person's words, and one person's channel can say
    a thing two hundred times, so all videos together are one more."""
    return a["n"] + (a["videos"] > 0)


def linked(links, tid):
    """{reading: how many notes link it to this prediction}; the prediction's own readings aren't among them unless a note says so."""
    to, out = set(ABOUT.get(tid.rsplit("_", 1)[0], ())), {}
    for a in links or []:
        if a["effect"][0] in to:
            for c in {c[0] for c in a["causes"]}:
                for sid in SID.get(c, ()):
                    out[sid] = out.get(sid, 0) + voice(a)
    return out


def weights(links, t):
    """a weight for a reading: 3 for the one most of his notes link to this prediction, 1 for one no note speaks of."""
    z = linked(links, t["id"])
    top = max(z.values(), default=0) ** .5
    return lambda sid: 1.0 + 2.0 * (z.get(sid if not sid.startswith("cal:") else "cal:", 0) ** .5) / top if top else 1.0


def outside(links, t):
    """True for a reading that neither belongs to the prediction itself nor is linked to it by a note."""
    z = set(linked(links, t["id"])) | set(t["own"])
    return lambda sid: (sid if not sid.startswith("cal:") else "cal:") not in z


def scale(X, names, w):
    return X * np.array([w(n.rsplit("|", 1)[0]) for n in names])[None, :]
