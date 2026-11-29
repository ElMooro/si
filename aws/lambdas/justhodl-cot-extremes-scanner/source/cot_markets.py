"""The markets of the COT desk: who the traders are in each report, how markets are grouped, and the markets that
carry a ticker, a banked price and a contract size.

Nothing here is data. Positions come from the warehouse's CFTC bank, prices from its price banks.

Every market the CFTC reports is on the desk. The ones named in CORE are the leaders of each class - they carry the
ticker people know them by and, where the warehouse banks a price for them, that price and the size of one contract.
A contract's size is used only to say a position in dollars; a market without a size simply has no dollar figure.

Sizes are the exchanges' contract specifications and are checked against the CFTC's own `contract_units` text for each
market (tests and the dry run): the number in SIZE_UNITS must appear in that text.
"""
import re

# ---------------------------------------------------------------------------------------------- the trader groups
# key: (label, long column, short column, spreading column or None, traders long column, traders short column)
GROUPS = {
    "legacy": {
        "nc": ("Large speculators", "noncomm_positions_long_all", "noncomm_positions_short_all", "noncomm_postions_spread_all",
               "traders_noncomm_long_all", "traders_noncomm_short_all"),
        "cm": ("Commercials", "comm_positions_long_all", "comm_positions_short_all", None, "traders_comm_long_all", "traders_comm_short_all"),
        "nr": ("Small traders", "nonrept_positions_long_all", "nonrept_positions_short_all", None, None, None),
    },
    "tff": {
        "dl": ("Dealers", "dealer_positions_long_all", "dealer_positions_short_all", "dealer_positions_spread_all",
               "traders_dealer_long_all", "traders_dealer_short_all"),
        "am": ("Asset managers", "asset_mgr_positions_long", "asset_mgr_positions_short", "asset_mgr_positions_spread",
               "traders_asset_mgr_long_all", "traders_asset_mgr_short_all"),
        "lf": ("Leveraged funds", "lev_money_positions_long", "lev_money_positions_short", "lev_money_positions_spread",
               "traders_lev_money_long_all", "traders_lev_money_short_all"),
        "or": ("Other reportables", "other_rept_positions_long", "other_rept_positions_short", "other_rept_positions_spread",
               "traders_other_rept_long_all", "traders_other_rept_short"),
    },
    "disagg": {
        "pm": ("Producers and merchants", "prod_merc_positions_long", "prod_merc_positions_short", None,
               "traders_prod_merc_long_all", "traders_prod_merc_short_all"),
        "sw": ("Swap dealers", "swap_positions_long_all", "swap__positions_short_all", "swap__positions_spread_all",
               "traders_swap_long_all", "traders_swap_short_all"),
        "mm": ("Managed money", "m_money_positions_long_all", "m_money_positions_short_all", "m_money_positions_spread",
               "traders_m_money_long_all", "traders_m_money_short_all"),
        "or": ("Other reportables", "other_rept_positions_long", "other_rept_positions_short", "other_rept_positions_spread",
               "traders_other_rept_long_all", "traders_other_rept_short"),
    },
}
MARKET_COLUMNS = ("open_interest_all", "traders_tot_all", "conc_net_le_4_tdr_long_all", "conc_net_le_4_tdr_short_all",
                  "conc_net_le_8_tdr_long_all", "conc_net_le_8_tdr_short_all", "conc_gross_le_4_tdr_long", "conc_gross_le_4_tdr_short",
                  "conc_gross_le_8_tdr_long", "conc_gross_le_8_tdr_short")
FLOAT_COLUMNS = {c for c in MARKET_COLUMNS if c.startswith("conc_")}
TEXT_COLUMNS = ("market_and_exchange_names", "contract_market_name", "cftc_market_code", "contract_units", "commodity_name",
                "commodity_subgroup_name", "commodity_group_name")


def columns_of(report):
    """Every numeric column the desk reads from one report, in a fixed order."""
    cols = list(MARKET_COLUMNS)
    for _, long_c, short_c, spread_c, tl, ts in GROUPS[report].values():
        cols += [c for c in (long_c, short_c, spread_c, tl, ts) if c]
    return cols


# A role is the question the reader asks ("what are the hedge funds doing?"); which group answers it depends on the
# report a market is in. `spec`, `comm` and `small` come from the legacy report, so they exist for every market and
# go back to 1986; the others come from the detailed report of the market's kind and start in June 2006.
ROLES = [
    {"key": "spec", "label": "Large speculators", "legacy": "nc", "note": "Non-commercial traders, legacy report. Every market, since 1986."},
    {"key": "fast", "label": "Hedge funds", "tff": "lf", "disagg": "mm",
     "note": "Leveraged funds in financial markets, managed money in commodities. Since June 2006."},
    {"key": "real", "label": "Asset managers", "tff": "am", "note": "Pension funds, insurers, mutual funds. Financial markets only, since June 2006."},
    {"key": "prod", "label": "Producers", "disagg": "pm", "note": "Producers, merchants, processors and users. Commodities only, since June 2006."},
    {"key": "deal", "label": "Dealers", "tff": "dl", "disagg": "sw", "note": "Dealers in financial markets, swap dealers in commodities. Since June 2006."},
    {"key": "comm", "label": "Commercials", "legacy": "cm", "note": "Commercial hedgers, legacy report. Every market, since 1986."},
    {"key": "small", "label": "Small traders", "legacy": "nr", "note": "Traders under the reporting size, legacy report. Every market, since 1986."},
]


def role_group(role, detail):
    """(report, group key) that answers a role for a market whose detailed report is `detail`, or None."""
    spec = next((r for r in ROLES if r["key"] == role), None)
    if not spec:
        return None
    if "legacy" in spec:
        return "legacy", spec["legacy"]
    if detail in spec:
        return detail, spec[detail]
    return None


# ---------------------------------------------------------------------------------------------------- the classes
CLASSES = [
    ("eq", "Stock indexes"), ("vol", "Volatility"), ("ust", "Treasuries"), ("stir", "Short rates and swaps"), ("fx", "Currencies"),
    ("crypto", "Crypto"), ("energy", "Energy"), ("metals", "Metals"), ("grains", "Grains and oilseeds"), ("softs", "Softs"),
    ("meats", "Livestock and dairy"), ("gas", "Gas hubs and basis"), ("power", "Power"), ("emis", "Emissions"), ("other", "Other"),
]
CLASS_LABEL = dict(CLASSES)
SUBGROUP_CLASS = {
    "STOCK INDICES": "eq", "CURRENCY": "fx", "CURRENCY(NON-MAJOR)": "fx", "DIGITAL ASSET": "crypto", "DIGITAL ASSET (NON-MAJOR)": "crypto",
    "INTEREST RATE SWAPS": "stir", "INTEREST RATES - U.S. TREASURY": "ust", "INTEREST RATES - NON U.S. TREASURY": "stir",
    "OTHER FINANCIAL INSTRUMENTS": "other", "ELECTRICITY AND SOURCES": "power", "EMISSIONS": "emis", "NATURAL GAS AND PRODUCTS": "gas",
    "PETROLEUM AND PRODUCTS": "energy", "PRECIOUS METALS": "metals", "BASE METALS": "metals", "GRAINS": "grains",
    "OILSEED AND PRODUCTS": "grains", "FOODSTUFFS/SOFTS": "softs", "FIBER": "softs", "LIVESTOCK/MEAT PRODUCTS": "meats",
    "DAIRY PRODUCTS": "meats", "WOOD PRODUCTS": "softs", "CHEMICALS": "other",
}


def class_of(code, subgroup, name, exchange):
    """The desk's class for a market: the named leaders first, then the CFTC's own subgroup, then the name."""
    if code in CORE:
        return CORE[code]["cls"]
    hit = SUBGROUP_CLASS.get((subgroup or "").strip().upper())
    if hit:
        return hit
    text = (name or "").upper()
    if re.search(r"S&P|NASDAQ|DJIA|DOW JONES|RUSSELL|NIKKEI|MSCI|TECH100|INDEX PERP", text) and "COMMODITY" not in text:
        return "eq"
    if (exchange or "").strip().upper() == "FREX" or re.search(r"BITCOIN|ETHER|SOLANA|XRP|DOGECOIN|PERP STYLE", text):
        return "crypto"
    return "other"


# ------------------------------------------------------------------------------------------------------ the leaders
# px: ("fmp", symbol[, "inv"]) a daily price from the FMP price bank (inv = the pair is quoted the other way round and
#     is turned over, so a higher price always means the futures contract gained); ("coin", symbol) from the coin bank.
# size: dollars of position per contract per 1.00 of the banked price (the price's own unit: index points, dollars
#     per ounce, cents per bushel ...).  face: a fixed dollar face value per contract (rates), used instead of a price.
# units: the number that must appear in the CFTC's contract_units text for this market - the check on `size`.
def px_kind(px):
    """What a banked price is: a cash index, a currency's spot rate, a coin, a fund, or the nearest futures contract."""
    if not px:
        return None
    if px[0] == "coin":
        return "coin"
    sym = px[1]
    if sym.startswith("^"):
        return "index"
    if len(sym) == 6 and sym.isalpha():
        return "spot"
    return "future"


def _m(t, name, cls, px=None, size=None, face=None, units=None, pxname=None, kind=None, stand=None):
    """One leader. `stand` says so when the price is another instrument standing in for one the warehouse does
    not hold: it is drawn and studied under its own name, and never used for a dollar figure (`size` stays unset)."""
    assert not (stand and size), "a stand-in price is never multiplied by the contract's size"
    return {"t": t, "name": name, "cls": cls, "px": px, "size": size, "face": face, "units": units, "pxname": pxname,
            "kind": kind or px_kind(px), "stand": stand}


CORE = {
    # stock indexes: the cash index is banked without a roll, so it is the price read beside the futures
    "13874A": _m("ES", "S&P 500", "eq", ("fmp", "^GSPC"), 50, units="50", pxname="S&P 500 index"),
    "209742": _m("NQ", "Nasdaq 100", "eq", ("fmp", "^NDX"), 20, units="20", pxname="Nasdaq 100 index"),
    "124603": _m("YM", "Dow Jones", "eq", ("fmp", "^DJI"), 5, units="5", pxname="Dow Jones Industrial Average"),
    "239742": _m("RTY", "Russell 2000", "eq", ("fmp", "^RUT"), 50, units="50", pxname="Russell 2000 index"),
    "33874A": _m("EMD", "S&P MidCap 400", "eq", ("fmp", "^MID"), 100, units="100", pxname="S&P MidCap 400 index"),
    "244042": _m("MME", "MSCI Emerging Markets", "eq", ("fmp", "EEM"), units="50", pxname="iShares MSCI Emerging Markets fund (EEM)", kind="fund",
                 stand="The MSCI Emerging Markets index is not in the warehouse; the fund that tracks it stands in."),
    "244041": _m("MFS", "MSCI EAFE", "eq", ("fmp", "EFA"), units="50", pxname="iShares MSCI EAFE fund (EFA)", kind="fund",
                 stand="The MSCI EAFE index is not in the warehouse; the fund that tracks it stands in."),
    "240743": _m("NIY", "Nikkei 225 (yen)", "eq", ("fmp", "^N225"), units="500", pxname="Nikkei 225 index, in yen"),
    "1170E1": _m("VX", "VIX", "vol", ("fmp", "^VIX"), 1000, units="1000", pxname="VIX index"),
    # treasuries and short rates: a dollar figure is the face value held, not a market value
    "042601": _m("ZT", "2-Year Note", "ust", ("fmp", "ZTUSD"), face=200000, units="200,000", pxname="2-year note futures"),
    "044601": _m("ZF", "5-Year Note", "ust", ("fmp", "ZFUSD"), face=100000, units="100,000", pxname="5-year note futures"),
    "043602": _m("ZN", "10-Year Note", "ust", ("fmp", "ZNUSD"), face=100000, units="100,000", pxname="10-year note futures"),
    "043607": _m("TN", "Ultra 10-Year Note", "ust", ("fmp", "ZNUSD"), face=100000, units="100,000", pxname="10-year note futures, nearest month",
                 stand="The Ultra 10-year contract's own price is not in the warehouse; the 10-year note future stands in. Same direction, a little less movement."),
    "020601": _m("ZB", "30-Year Bond", "ust", ("fmp", "ZBUSD"), face=100000, units="100,000", pxname="30-year bond futures"),
    "020604": _m("UB", "Ultra Bond", "ust", ("fmp", "ZBUSD"), face=100000, units="100,000", pxname="30-year bond futures, nearest month",
                 stand="The Ultra bond contract's own price is not in the warehouse; the 30-year bond future stands in. Same direction, about two thirds of the movement."),
    "134741": _m("SR3", "SOFR 3-Month", "stir", ("fmp", "ZTUSD"), face=1000000, units="2,500", pxname="2-year note futures, nearest month",
                 stand="SOFR futures prices are not in the warehouse; the 2-year note future stands in for the strip - both rise when the market expects lower short rates."),
    "134742": _m("SR1", "SOFR 1-Month", "stir", ("fmp", "ZQUSD"), face=5000000, units="4,167", pxname="30-day fed funds futures, nearest month",
                 stand="SOFR futures prices are not in the warehouse; the 30-day fed funds future stands in - it settles on the overnight rate SOFR tracks within a few hundredths."),
    "045601": _m("ZQ", "Fed Funds", "stir", ("fmp", "ZQUSD"), face=5000000, units="5,000,000", pxname="30-day fed funds futures"),
    # currencies: the price is the currency in US dollars
    "099741": _m("6E", "Euro", "fx", ("fmp", "EURUSD"), 125000, units="125,000", pxname="euro in US dollars"),
    "097741": _m("6J", "Japanese Yen", "fx", ("fmp", "USDJPY", "inv"), 12500000, units="12,500,000", pxname="yen in US dollars"),
    "096742": _m("6B", "British Pound", "fx", ("fmp", "GBPUSD"), 62500, units="62,500", pxname="pound in US dollars"),
    "090741": _m("6C", "Canadian Dollar", "fx", ("fmp", "USDCAD", "inv"), 100000, units="100,000", pxname="Canadian dollar in US dollars"),
    "092741": _m("6S", "Swiss Franc", "fx", ("fmp", "USDCHF", "inv"), 125000, units="125,000", pxname="Swiss franc in US dollars"),
    "232741": _m("6A", "Australian Dollar", "fx", ("fmp", "AUDUSD"), 100000, units="100,000", pxname="Australian dollar in US dollars"),
    "112741": _m("6N", "New Zealand Dollar", "fx", ("fmp", "NZDUSD"), 100000, units="100,000", pxname="New Zealand dollar in US dollars"),
    "095741": _m("6M", "Mexican Peso", "fx", ("fmp", "USDMXN", "inv"), 500000, units="500,000", pxname="peso in US dollars"),
    "102741": _m("6L", "Brazilian Real", "fx", ("fmp", "USDBRL", "inv"), 100000, units="100,000", pxname="real in US dollars"),
    "122741": _m("6Z", "South African Rand", "fx", ("fmp", "USDZAR", "inv"), 500000, units="500,000", pxname="rand in US dollars"),
    "098662": _m("DX", "US Dollar Index", "fx", ("fmp", "DXUSD"), 1000, units="1000", pxname="dollar index futures"),
    # crypto
    "133741": _m("BTC", "Bitcoin", "crypto", ("coin", "BTC"), 5, units="5", pxname="bitcoin"),
    "133742": _m("MBT", "Micro Bitcoin", "crypto", ("coin", "BTC"), 0.1, units="0.10", pxname="bitcoin"),
    "146021": _m("ETH", "Ether", "crypto", ("coin", "ETH"), 50, units="50", pxname="ether"),
    "146022": _m("MET", "Micro Ether", "crypto", ("coin", "ETH"), 0.1, units="0.1", pxname="ether"),
    "177741": _m("SOL", "Solana", "crypto", ("coin", "SOL"), 500, units="500", pxname="solana"),
    "176740": _m("XRP", "XRP", "crypto", ("coin", "XRP"), 50000, units="50,000", pxname="XRP"),
    # energy
    "067651": _m("CL", "Crude Oil WTI", "energy", ("fmp", "CLUSD"), 1000, units="1,000", pxname="WTI crude futures, nearest month"),
    "06765T": _m("BZ", "Brent Crude", "energy", ("fmp", "BZUSD"), 1000, units="1,000", pxname="Brent crude futures, nearest month"),
    "023651": _m("NG", "Natural Gas", "energy", ("fmp", "NGUSD"), 10000, units="10,000", pxname="natural gas futures, nearest month"),
    "111659": _m("RB", "RBOB Gasoline", "energy", ("fmp", "RBUSD"), 42000, units="42,000", pxname="gasoline futures, nearest month"),
    "022651": _m("HO", "Heating Oil", "energy", ("fmp", "HOUSD"), 42000, units="42,000", pxname="heating oil futures, nearest month"),
    # metals
    "088691": _m("GC", "Gold", "metals", ("fmp", "GCUSD"), 100, units="100", pxname="gold futures, nearest month"),
    "084691": _m("SI", "Silver", "metals", ("fmp", "SIUSD"), 5000, units="5,000", pxname="silver futures, nearest month"),
    "085692": _m("HG", "Copper", "metals", ("fmp", "HGUSD"), 25000, units="25,000", pxname="copper futures, nearest month"),
    "076651": _m("PL", "Platinum", "metals", ("fmp", "PLUSD"), 50, units="50", pxname="platinum futures, nearest month"),
    "075651": _m("PA", "Palladium", "metals", ("fmp", "PAUSD"), 100, units="100", pxname="palladium futures, nearest month"),
    # grains and oilseeds: prices banked in cents per bushel or per pound carry a size of (units / 100)
    "002602": _m("ZC", "Corn", "grains", ("fmp", "ZCUSX"), 50, units="5,000", pxname="corn futures, nearest month"),
    "005602": _m("ZS", "Soybeans", "grains", ("fmp", "ZSUSX"), 50, units="5,000", pxname="soybean futures, nearest month"),
    "001602": _m("ZW", "Wheat", "grains", ("fmp", "KEUSX"), units="5,000", pxname="Kansas City hard red winter wheat futures, nearest month",
                 stand="Chicago wheat's own price is not in the warehouse; Kansas City wheat stands in. The two move together; the level differs."),
    "001612": _m("KE", "Wheat (Kansas City)", "grains", ("fmp", "KEUSX"), 50, units="5,000", pxname="hard red winter wheat futures, nearest month"),
    "007601": _m("ZL", "Soybean Oil", "grains", ("fmp", "ZLUSX"), 600, units="60,000", pxname="soybean oil futures, nearest month"),
    "026603": _m("ZM", "Soybean Meal", "grains", ("fmp", "ZMUSD"), 100, units="100", pxname="soybean meal futures, nearest month"),
    "039601": _m("ZR", "Rough Rice", "grains", ("fmp", "ZRUSD"), 2000, units="200,000", pxname="rough rice futures, nearest month"),
    # softs
    "080732": _m("SB", "Sugar", "softs", ("fmp", "SBUSX"), 1120, units="112,000", pxname="sugar futures, nearest month"),
    "083731": _m("KC", "Coffee", "softs", ("fmp", "KCUSX"), 375, units="37,500", pxname="coffee futures, nearest month"),
    "073732": _m("CC", "Cocoa", "softs", ("fmp", "CCUSD"), 10, units="10", pxname="cocoa futures, nearest month"),
    "033661": _m("CT", "Cotton", "softs", ("fmp", "CTUSX"), 500, units="50,000", pxname="cotton futures, nearest month"),
    "040701": _m("OJ", "Orange Juice", "softs", ("fmp", "OJUSX"), 150, units="15,000", pxname="orange juice futures, nearest month"),
    "058644": _m("LBR", "Lumber", "softs", ("fmp", "LBUSD"), 27.5, units="27,500", pxname="lumber futures, nearest month"),
    # livestock and dairy
    "057642": _m("LE", "Live Cattle", "meats", ("fmp", "LEUSX"), 400, units="40,000", pxname="live cattle futures, nearest month"),
    "054642": _m("HE", "Lean Hogs", "meats", ("fmp", "HEUSX"), 400, units="40,000", pxname="lean hog futures, nearest month"),
    "061641": _m("GF", "Feeder Cattle", "meats", ("fmp", "GFUSX"), 500, units="50,000", pxname="feeder cattle futures, nearest month"),
    "052641": _m("DC", "Milk Class III", "meats", ("fmp", "DCUSD"), 2000, units="200,000", pxname="class III milk futures, nearest month"),
}
TICKER_CODE = {m["t"]: code for code, m in CORE.items()}

# the currencies whose futures make up "the bet on the dollar": the large speculators' net position in each, in US
# dollars, added up and turned over (long a currency is short the dollar), plus the dollar index itself
DOLLAR_BET = ("6E", "6J", "6B", "6C", "6S", "6A", "6N", "6M")


def safe_code(code):
    """A market code as it appears in a document's address (13874+ -> 13874_)."""
    return re.sub(r"[^A-Za-z0-9]", "_", str(code))[:16]


def units_agree(units, text):
    """Does the CFTC's contract_units text carry the number this table expects? Pure."""
    if not units:
        return None
    digits = lambda s: re.sub(r"[^0-9.]", "", s)                      # noqa: E731
    want = digits(units).rstrip("0").rstrip(".") if "." in units else digits(units)
    found = [digits(tok) for tok in re.findall(r"[0-9][0-9,]*\.?[0-9]*", text or "")]
    found = [(f.rstrip("0").rstrip(".") if "." in f else f) for f in found]
    return want in found
