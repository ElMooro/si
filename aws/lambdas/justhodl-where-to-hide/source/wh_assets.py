"""wh_assets - the asset classes of Where to hide and where each one's daily history comes from (pure: the reader is handed in).

A line is the fund a person can buy today, carried back before its first day with the moves of an older fund or index of the same kind,
so the crises of 1987 and 1990 are in it.  `chain` runs from today backwards; each part is (source, code[, years]):
  bank   the system's own daily bank (asset-returns-bank), dividends counted where it is a fund
  fmp    an older fund or index, read once and kept in where-to-hide-bank/v1/a/
  ice    an ICE BofA total return index (FRED, whole history from the warehouse)
  yields a Treasury always `years` long, worked out from FRED's daily yields: price moves and coupons
  bills  three-month Treasury bills rolled over, from FRED's daily rate
  per    one dollar turned round: how many dollars a yen or a franc buys (interest left out)"""
import wh_core as C

SPX = ("SP500", "S&P 500", "Stocks", "SPY, VOO, IVV", [("bank", "SPY"), ("fmp", "^SP500TR"), ("fmp", "^GSPC")], "Dividends counted from 1988; before that the price alone.")
ASSETS = [
    SPX,
    ("BILLS", "Cash: Treasury bills", "Cash and Treasuries", "SGOV, BIL, SHV", [("bills", "DTB3")], "Three-month bills rolled over; a money market fund pays about the same."),
    ("SHORT", "Short Treasuries, 1-3 years", "Cash and Treasuries", "SHY, VGSH, SCHO", [("bank", "SHY"), ("yields", "DGS2", 2)], ""),
    ("MID", "Middle Treasuries, 7-10 years", "Cash and Treasuries", "IEF, VGIT", [("bank", "IEF"), ("yields", "DGS10", 9)], ""),
    ("LONG", "Long Treasuries, 20+ years", "Cash and Treasuries", "TLT, VGLT, EDV", [("bank", "TLT"), ("fmp", "VUSTX")], "Rose in every crisis from 2000 to 2020, then fell harder than stocks in 2022."),
    ("TIPS", "Inflation-protected Treasuries", "Cash and Treasuries", "TIP, SCHP, VTIP", [("bank", "TIP"), ("fmp", "VIPSX")], ""),
    ("AGG", "Whole US bond market", "Other bonds", "BND, AGG", [("bank", "AGG"), ("fmp", "VBMFX")], ""),
    ("GNMA", "Government-backed mortgages", "Other bonds", "VMBS, MBB", [("fmp", "VFIIX")], ""),
    ("IG", "Investment-grade company bonds", "Other bonds", "LQD, VCIT", [("bank", "LQD"), ("fmp", "VWESX")], ""),
    ("MUNI", "Municipal bonds", "Other bonds", "MUB, VTEB", [("fmp", "MUB"), ("fmp", "VWITX")], ""),
    ("JUNK", "High-yield (junk) bonds", "Other bonds", "HYG, JNK", [("bank", "HYG"), ("fmp", "VWEHX")], ""),
    ("EMB", "Emerging-market dollar bonds", "Other bonds", "EMB, VWOB", [("bank", "EMB"), ("fmp", "FNMIX")], ""),
    ("GOLD", "Gold", "Gold, dollar, currencies", "GLD, IAU, GLDM", [("bank", "GLD"), ("fmp", "GCUSD")], ""),
    ("SILVER", "Silver", "Gold, dollar, currencies", "SLV", [("bank", "SLV"), ("fmp", "SIUSD")], ""),
    ("DOLLAR", "US dollar against big currencies", "Gold, dollar, currencies", "UUP", [("bank", "DX-Y.NYB"), ("fmp", "DX-Y.NYB")], "The index alone; the fund also pays interest."),
    ("YEN", "Japanese yen", "Gold, dollar, currencies", "FXY", [("per", "DEXJPUS")], "The exchange rate alone."),
    ("FRANC", "Swiss franc", "Gold, dollar, currencies", "FXF", [("per", "DEXSZUS")], "The exchange rate alone."),
    ("COMMOD", "Commodity basket", "Gold, dollar, currencies", "DBC, PDBC", [("bank", "DBC"), ("fmp", "PCRIX")], ""),
    ("STAPLES", "Consumer staples stocks", "Defensive stocks", "XLP, VDC", [("bank", "XLP"), ("fmp", "FDFAX")], ""),
    ("UTIL", "Utility stocks", "Defensive stocks", "XLU, VPU", [("bank", "XLU"), ("fmp", "FSUTX")], ""),
    ("HEALTH", "Health care stocks", "Defensive stocks", "XLV, VHT", [("bank", "XLV"), ("fmp", "VGHCX")], ""),
    ("LOWVOL", "Low-volatility stocks", "Defensive stocks", "SPLV, USMV", [("fmp", "SPLV")], ""),
    ("INCOME", "Dividend-paying stocks", "Defensive stocks", "VYM, SCHD", [("fmp", "VYM"), ("fmp", "VEIPX")], ""),
    ("BALANCED", "60% stocks, 40% bonds", "Mixes and trend funds", "VBINX, AOR", [("fmp", "VBINX")], ""),
    ("PERM", "Gold, bonds, cash and stocks in one fund", "Mixes and trend funds", "PRPFX", [("fmp", "PRPFX")], "The Permanent Portfolio fund: about a quarter each, set up to get through anything."),
    ("TREND", "Trend-following funds", "Mixes and trend funds", "DBMF, KMLM, CTA", [("fmp", "DBMF"), ("fmp", "RYMFX")], "Own what rises and sell what falls, in futures. They need a slow crisis; a crash in days catches them."),
    ("NDQ", "Nasdaq 100", "Stocks", "QQQ", [("bank", "QQQ"), ("fmp", "^NDX")], ""),
    ("SMALL", "Small US companies", "Stocks", "IWM", [("bank", "IWM"), ("fmp", "^RUT")], ""),
    ("WORLD", "Developed markets outside the US", "Stocks", "VEA, EFA", [("bank", "EFA"), ("fmp", "VGTSX")], ""),
    ("EM", "Emerging markets", "Stocks", "VWO, EEM", [("bank", "EEM"), ("fmp", "VEIEX")], ""),
    ("REIT", "US real estate (REITs)", "Stocks", "VNQ", [("bank", "VNQ"), ("fmp", "VGSIX")], ""),
    ("OIL", "Crude oil", "Stocks", "USO", [("bank", "CLUSD"), ("ice", "DCOILWTICO")], "The front contract's price; a fund does worse because it rolls contracts."),
    ("BTC", "Bitcoin", "Stocks", "IBIT, FBTC", [("bank", "BTCUSD")], "Only traded widely since about 2014."),
]
SAME = "Risky things, for comparison"
ASSETS = [a if a[2] != "Stocks" or a[0] == "SP500" else a[:2] + (SAME,) + a[3:] for a in ASSETS]
START = {"BTC": "2014-01-01"}


def fmp_symbols():
    return sorted({p[1] for a in ASSETS for p in a[4] if p[0] == "fmp"})


def build(a, read):
    """({rows, from, parts}) one asset class' daily line from its chain; a part that cannot be read is left out and named"""
    line, parts, missing = [], [], []
    for p in a[4]:
        rows = [x for x in read(p[0], p[1]) if x[1] is not None]
        if p[0] == "per":
            rows = [(d, 1 / v) for d, v in rows if v]
        elif p[0] == "bills":
            rows = C.from_bills(rows)
        elif p[0] == "yields":
            rows = C.from_yields(rows, p[2])
        rows = [(d, v) for d, v in rows if v > 0 and d >= START.get(a[0], "1986-01-01")]
        if not rows:
            missing.append(p[1])
            continue
        if not line:
            line, was = rows, None
        else:
            line, was = C.join(rows, line)
            if was is None:
                continue
        parts.append([p[0], p[1], rows[0][0], was])
    return {"rows": line, "from": line[0][0] if line else None, "parts": parts, "missing": missing}
