"""What justhodl-quant-tools reads. Pure data, no input or output.

Each row: (id, name, class, source, symbol). Sources: "bank" = the risk engine's private bank of FMP dividend-adjusted daily
closes (risk-engine-bank/v1/), "ap" = the asset performance engine's private bank of FMP daily closes
(asset-performance-bank/v2/), "fx" = FRED H.10 exchange rates from the carry trade engine's cache (value of the currency in
dollars), "ust" = a constant-maturity Treasury's daily total return built from its FRED yield. The S&P 500 is first."""

BOARD = [
    ("SPY", "S&P 500", "equity", "bank", "SPY"),
    ("QQQ", "Nasdaq 100", "equity", "bank", "QQQ"),
    ("IWM", "Russell 2000 small caps", "equity", "bank", "IWM"),
    ("EFA", "Developed markets outside the US", "equity", "bank", "EFA"),
    ("EEM", "Emerging markets", "equity", "bank", "EEM"),
    ("^N225", "Japan Nikkei 225", "equity", "ap", "^N225"),
    ("^GDAXI", "Germany DAX", "equity", "ap", "^GDAXI"),
    ("^FTSE", "UK FTSE 100", "equity", "ap", "^FTSE"),
    ("^HSI", "Hong Kong Hang Seng", "equity", "ap", "^HSI"),
    ("XLK", "Technology sector", "sector", "bank", "XLK"),
    ("XLF", "Financials sector", "sector", "bank", "XLF"),
    ("XLV", "Health care sector", "sector", "bank", "XLV"),
    ("XLY", "Consumer discretionary sector", "sector", "bank", "XLY"),
    ("XLP", "Consumer staples sector", "sector", "bank", "XLP"),
    ("XLI", "Industrials sector", "sector", "bank", "XLI"),
    ("XLE", "Energy sector", "sector", "bank", "XLE"),
    ("XLU", "Utilities sector", "sector", "bank", "XLU"),
    ("XLB", "Materials sector", "sector", "bank", "XLB"),
    ("SMH", "Semiconductors", "sector", "bank", "SMH"),
    ("VNQ", "US real estate", "sector", "bank", "VNQ"),
    ("TLT", "20+ year Treasuries", "bond", "bank", "TLT"),
    ("IEF", "7-10 year Treasuries", "bond", "bank", "IEF"),
    ("UST10Y", "10-year Treasury (total return from the yield)", "bond", "ust", "DGS10"),
    ("TIP", "Inflation-protected Treasuries", "bond", "bank", "TIP"),
    ("LQD", "Investment grade corporate bonds", "bond", "bank", "LQD"),
    ("HYG", "High yield bonds", "bond", "bank", "HYG"),
    ("EMB", "Emerging market bonds", "bond", "bank", "EMB"),
    ("GCUSD", "Gold", "commodity", "ap", "GCUSD"),
    ("SIUSD", "Silver", "commodity", "ap", "SIUSD"),
    ("HGUSD", "Copper", "commodity", "ap", "HGUSD"),
    ("CLUSD", "Crude oil (WTI)", "commodity", "ap", "CLUSD"),
    ("NGUSD", "Natural gas", "commodity", "ap", "NGUSD"),
    ("DBC", "Commodities basket", "commodity", "bank", "DBC"),
    ("DX-Y.NYB", "US dollar index", "currency", "ap", "DX-Y.NYB"),
    ("FX:EUR", "Euro (in dollars)", "currency", "fx", "EUR"),
    ("FX:JPY", "Japanese yen (in dollars)", "currency", "fx", "JPY"),
    ("FX:GBP", "British pound (in dollars)", "currency", "fx", "GBP"),
    ("FX:CHF", "Swiss franc (in dollars)", "currency", "fx", "CHF"),
    ("FX:AUD", "Australian dollar (in dollars)", "currency", "fx", "AUD"),
    ("FX:CAD", "Canadian dollar (in dollars)", "currency", "fx", "CAD"),
    ("FX:MXN", "Mexican peso (in dollars)", "currency", "fx", "MXN"),
    ("BTCUSD", "Bitcoin", "crypto", "bank", "BTCUSD"),
    ("ETHUSD", "Ether", "crypto", "bank", "ETHUSD"),
]

# Time-series momentum portfolio (Moskowitz, Ooi and Pedersen 2012 style): equity index, commodity, currency and Treasury
# markets with history back to the 1990s. Index and commodity returns are price changes (no dividends, rolls ignored),
# currencies earn the interest rate gap with the dollar, Treasuries earn their yield above the bill rate.
TSMOM = ["^GSPC", "^NDX", "^RUT", "^N225", "^FTSE", "^GDAXI", "^FCHI", "^HSI", "^GSPTSE", "^AXJO", "^BVSP", "^MXX",
         "^KS11", "^SSMI", "GCUSD", "SIUSD", "HGUSD", "CLUSD", "NGUSD", "PLUSD",
         "FX:AUD", "FX:CAD", "FX:CHF", "FX:EUR", "FX:GBP", "FX:JPY", "FX:NOK", "FX:NZD", "FX:SEK",
         "UST5Y", "UST10Y", "UST30Y"]
UST = {"UST5Y": ("DGS5", 4.6), "UST10Y": ("DGS10", 8.3), "UST30Y": ("DGS30", 17.5)}   # yield series, duration in years

# Currency carry basket: each month long the 4 currencies paying the most over the dollar, short the 4 paying the least.
CARRY_G10 = ["AUD", "CAD", "CHF", "EUR", "GBP", "JPY", "NOK", "NZD", "SEK"]
CARRY_EM = ["BRL", "MXN", "ZAR", "INR", "KRW"]
CARRY_K = 4
USD_PER_UNIT = {"AUD", "EUR", "GBP", "NZD"}   # H.10 quotes these as dollars per unit; the rest as units per dollar

FRED = ["DTB3", "DGS3MO", "DGS5", "DGS10", "DGS30", "VIXCLS", "BAA10Y", "BAMLH0A3HYC"]   # VIX and credit spreads: second batch (2026-12-19)
# FRED shows only recent years of ICE BofA history; the warehouse keeps the full copy (served by the site's resolver, the same
# route justhodl-fred-desk-heat reads). Khalid, 2026-12-19 14:37 UTC: "In the credit spread trebd instead of baa use below CCC".
WAREHOUSE = ["BAMLH0A3HYC"]


# Third batch (2026-12-19): scheduled FOMC announcement days (last day of each regular meeting; unscheduled meetings, conference
# calls, notation votes and the cancelled March 2020 meeting left out), read from the Federal Reserve's FOMC calendars
# (fomchistorical<year>.htm for 1994-2020, fomccalendars.htm for 2021 on) by ops 11600. The engine adds newer dates from
# fomccalendars.htm on each run.
FOMC_DATES = [
    "1994-02-04", "1994-03-22", "1994-05-17", "1994-07-06", "1994-08-16", "1994-09-27", "1994-11-15", "1994-12-20",
    "1995-02-01", "1995-03-28", "1995-05-23", "1995-07-06", "1995-08-22", "1995-09-26", "1995-11-15", "1995-12-19",
    "1996-01-31", "1996-03-26", "1996-05-21", "1996-07-03", "1996-08-20", "1996-09-24", "1996-11-13", "1996-12-17",
    "1997-02-05", "1997-03-25", "1997-05-20", "1997-07-02", "1997-08-19", "1997-09-30", "1997-11-12", "1997-12-16",
    "1998-02-04", "1998-03-31", "1998-05-19", "1998-07-01", "1998-08-18", "1998-09-29", "1998-11-17", "1998-12-22",
    "1999-02-03", "1999-03-30", "1999-05-18", "1999-06-30", "1999-08-24", "1999-10-05", "1999-11-16", "1999-12-21",
    "2000-02-02", "2000-03-21", "2000-05-16", "2000-06-28", "2000-08-22", "2000-10-03", "2000-11-15", "2000-12-19",
    "2001-01-31", "2001-03-20", "2001-05-15", "2001-06-27", "2001-08-21", "2001-10-02", "2001-11-06", "2001-12-11",
    "2002-01-30", "2002-03-19", "2002-05-07", "2002-06-26", "2002-08-13", "2002-09-24", "2002-11-06", "2002-12-10",
    "2003-01-29", "2003-03-18", "2003-05-06", "2003-06-25", "2003-08-12", "2003-09-16", "2003-10-28", "2003-12-09",
    "2004-01-28", "2004-03-16", "2004-05-04", "2004-06-30", "2004-08-10", "2004-09-21", "2004-11-10", "2004-12-14",
    "2005-02-02", "2005-03-22", "2005-05-03", "2005-06-30", "2005-08-09", "2005-09-20", "2005-11-01", "2005-12-13",
    "2006-01-31", "2006-03-28", "2006-05-10", "2006-06-29", "2006-08-08", "2006-09-20", "2006-10-25", "2006-12-12",
    "2007-01-31", "2007-03-21", "2007-05-09", "2007-06-28", "2007-08-07", "2007-09-18", "2007-10-31", "2007-12-11",
    "2008-01-30", "2008-03-18", "2008-04-30", "2008-06-25", "2008-08-05", "2008-09-16", "2008-10-29", "2008-12-16",
    "2009-01-28", "2009-03-18", "2009-04-29", "2009-06-24", "2009-08-12", "2009-09-23", "2009-11-04", "2009-12-16",
    "2010-01-27", "2010-03-16", "2010-04-28", "2010-06-23", "2010-08-10", "2010-09-21", "2010-11-03", "2010-12-14",
    "2011-01-26", "2011-03-15", "2011-04-27", "2011-06-22", "2011-08-09", "2011-09-21", "2011-11-02", "2011-12-13",
    "2012-01-25", "2012-03-13", "2012-04-25", "2012-06-20", "2012-08-01", "2012-09-13", "2012-10-24", "2012-12-12",
    "2013-01-30", "2013-03-20", "2013-05-01", "2013-06-19", "2013-07-31", "2013-09-18", "2013-10-30", "2013-12-18",
    "2014-01-29", "2014-03-19", "2014-04-30", "2014-06-18", "2014-07-30", "2014-09-17", "2014-10-29", "2014-12-17",
    "2015-01-28", "2015-03-18", "2015-04-29", "2015-06-17", "2015-07-29", "2015-09-17", "2015-10-28", "2015-12-16",
    "2016-01-27", "2016-03-16", "2016-04-27", "2016-06-15", "2016-07-27", "2016-09-21", "2016-11-02", "2016-12-14",
    "2017-02-01", "2017-03-15", "2017-05-03", "2017-06-14", "2017-07-26", "2017-09-20", "2017-11-01", "2017-12-13",
    "2018-01-31", "2018-03-21", "2018-05-02", "2018-06-13", "2018-08-01", "2018-09-26", "2018-11-08", "2018-12-19",
    "2019-01-30", "2019-03-20", "2019-05-01", "2019-06-19", "2019-07-31", "2019-09-18", "2019-10-30", "2019-12-11",
    "2020-01-29", "2020-04-29", "2020-06-10", "2020-07-29", "2020-09-16", "2020-11-05", "2020-12-16",
    "2021-01-27", "2021-03-17", "2021-04-28", "2021-06-16", "2021-07-28", "2021-09-22", "2021-11-03", "2021-12-15",
    "2022-01-26", "2022-03-16", "2022-05-04", "2022-06-15", "2022-07-27", "2022-09-21", "2022-11-02", "2022-12-14",
    "2023-02-01", "2023-03-22", "2023-05-03", "2023-06-14", "2023-07-26", "2023-09-20", "2023-11-01", "2023-12-13",
    "2024-01-31", "2024-03-20", "2024-05-01", "2024-06-12", "2024-07-31", "2024-09-18", "2024-11-07", "2024-12-18",
    "2025-01-29", "2025-03-19", "2025-05-07", "2025-06-18", "2025-07-30", "2025-09-17", "2025-10-29", "2025-12-10",
    "2026-01-28", "2026-03-18", "2026-04-29", "2026-06-17", "2026-07-29", "2026-09-16", "2026-10-28", "2026-12-09",
    "2027-01-27", "2027-03-17", "2027-04-28", "2027-06-09", "2027-07-28", "2027-09-15", "2027-10-27", "2027-11-17",
]
# NYSE full-day closures ahead (pre-holiday flag for the last bars and the "next" readings); past closures come from the gaps
# in the trading days themselves.
NYSE_HOLIDAYS = ["2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07",
                 "2026-11-26", "2026-12-25", "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
                 "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24", "2028-01-17", "2028-02-21", "2028-04-14", "2028-05-29",
                 "2028-06-19", "2028-07-04", "2028-09-04", "2028-11-23", "2028-12-25"]
# Third batch inputs: FRED series (the 3-month VIX and the Fed's weekly balance sheet parts), Cboe's SKEW history, Shiller's
# monthly data (CAPE, CPI, long rate), and the closes already banked: ^GSPC, ^RUT, copper, gold (asset bank), XLY, XLP (risk bank).
FRED_TIMING = ["VXVCLS", "WALCL", "WTREGEN", "RRPONTSYD"]
TIMING_AP = ["^GSPC", "^RUT", "HGUSD", "GCUSD"]
TIMING_BANK = ["SPY", "XLY", "XLP"]
CBOE_SKEW = "https://cdn.cboe.com/api/global/us_indices/daily_prices/SKEW_History.csv"
SHILLER = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
FED_CALENDAR = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"
