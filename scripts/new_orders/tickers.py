"""Khalid's TradingView New orders lists: what each ticker really is, and where its figure comes from here.

how: "same"  the figure TradingView shows, from the office that publishes it
     "stand" a free figure for the same thing, because the one TradingView shows can't be had free (the reason stands beside it)
     "calc"  worked out from the others
A ticker he adds later that isn't named here is looked up among the watchlist barometers' series by itself."""

EU = {"AT": ("AUT", "Austria"), "BE": ("BEL", "Belgium"), "CZ": ("CZE", "Czechia"), "DK": ("DNK", "Denmark"), "ES": ("ESP", "Spain"), "FR": ("FRA", "France"), "GR": ("GRC", "Greece"), "HU": ("HUN", "Hungary"), "IE": ("IRL", "Ireland"),
      "IT": ("ITA", "Italy"), "LU": ("LUX", "Luxembourg"), "NL": ("NLD", "Netherlands"), "PL": ("POL", "Poland"), "PT": ("PRT", "Portugal"), "RO": ("ROU", "Romania"), "SK": ("SVK", "Slovakia")}
SURVEY = "The European Union's monthly factory survey: per cent of factories calling their order books full, less per cent calling them thin. The national office's own orders index isn't offered free in one place."
US = "Census Bureau, monthly, seasonally adjusted."

T = {
    "ECONOMICS:USFO": ("United States factory orders", "us:AMTMNO", "same", US), "ECONOMICS:USNO": ("United States new orders, all manufacturing", "us:AMTMNO", "same", US), "FRED:AMTMNO": ("United States new orders, all manufacturing", "us:AMTMNO", "same", US),
    "ECONOMICS:USFOET": ("United States factory orders without transportation", "us:AMXTNO", "same", US), "ECONOMICS:USDGO": ("United States durable goods orders", "us:DGORDER", "same", US), "FRED:DGORDER": ("United States durable goods orders", "us:DGORDER", "same", US),
    "ECONOMICS:USDGOET": ("United States durable goods orders without transportation", "us:ADXTNO", "same", US), "FRED:ADXTNO": ("United States durable goods orders without transportation", "us:ADXTNO", "same", US),
    "ECONOMICS:USDGOED": ("United States durable goods orders without defense", "us:ADXDNO", "same", US), "ECONOMICS:USNDCGOEA": ("United States business equipment orders (capital goods without defense and aircraft)", "us:NEWORDER", "same", US),
    "FRED:NEWORDER": ("United States business equipment orders (capital goods without defense and aircraft)", "us:NEWORDER", "same", US), "FRED:ACDGNO": ("United States orders for consumer durable goods", "us:ACDGNO", "same", US),
    "FRED:ACOGNO": ("United States orders for consumer goods", "us:ACOGNO", "same", US), "FRED:ATCGNO": ("United States orders for capital goods", "us:ATCGNO", "same", US), "FRED:A34SNO": ("United States orders for computers and electronics", "us:A34SNO", "same", US),
    "ECONOMICS:USMNO": ("United States ISM factory survey, new orders", "USA:oi", "stand", "The ISM index is licensed. The OECD publishes the same survey answer free on another scale (above 0 = more factories with rising orders)."),
    "ECONOMICS:USNMNO": ("United States ISM services survey, new orders", "us:NOBNDIF066MSFRBPHI", "stand", "The ISM index is licensed. Shown instead: new orders at service companies in the Philadelphia Fed's survey."),
    "ECONOMICS:USPHFNORD": ("Philadelphia Fed factory survey, new orders", "us:NOCDFSA066MSFRBPHI", "same", ""), "ECONOMICS:USNYESNORDI": ("New York Fed factory survey, new orders", "us:NOCDISA066MSFRBNY", "same", ""),
    "ECONOMICS:USKFNORDI": ("Kansas City Fed factory survey, new orders", "us:kc", "same", ""), "ECONOMICS:USDFMNORDI": ("Dallas Fed factory survey, new orders", "us:dallas", "same", ""),
    "ECONOMICS:USCFNAISOII": ("Chicago Fed activity index, sales, orders and stocks part", "us:SOANDI", "same", ""),
    "ECONOMICS:DENO": ("Germany new orders in industry", "DEU:orders", "same", "Bundesbank and Destatis, volume, 2021 = 100."), "ECONOMICS:DEFO": ("Germany factory orders", "DEU:orders", "same", "Bundesbank and Destatis, volume, 2021 = 100."),
    "ECONOMICS:DECORD": ("Germany construction orders, change on a year", "DEU:construction", "same", "Bundesbank, main construction trades, volume."),
    "ECONOMICS:CNNO": ("China official factory survey, new orders", "CHN:orders", "same", "National Bureau of Statistics; under 50 = shrinking."), "ECONOMICS:CANO": ("Canada new orders in manufacturing", "CAN:orders", "same", "Statistics Canada, million Canadian dollars."),
    "ECONOMICS:GBNO": ("United Kingdom new orders in construction", "GBR:construction", "same", "Office for National Statistics, volume, every quarter, 2024 = 100."),
    "ECONOMICS:GBFO": ("United Kingdom factory order books (CBI survey)", "GBR:orders", "same", "CBI industrial trends survey: the balance in its monthly press release, before August 2020 from the OECD's copy."),
    "ECONOMICS:JPNO": ("Japan machinery orders from private companies", "JPN:orders", "same", "Cabinet Office, without ships, billion yen."), "ECONOMICS:JPMO": ("Japan core machinery orders, change on a month", "JPN:core", "same", "Cabinet Office, without ships and power companies; the change on the month."),
    "ECONOMICS:JPMTO": ("Japan machine tool orders", "JPN:tools", "stand", "The machine tool builders' association keeps its figures closed to programs. Shown instead: machine tools in the Cabinet Office's count of machinery orders."),
    "ECONOMICS:TWNO": ("Taiwan export orders", "TWN:orders", "same", "Ministry of Economic Affairs, million US dollars."), "ECONOMICS:FINO": ("Finland new orders in manufacturing", "FIN:orders", "same", "Statistics Finland, 2021 = 100."),
    "ECONOMICS:FIFO": ("Finland factory orders, change on a year", "FIN:orders", "same", "Statistics Finland, 2021 = 100."), "ECONOMICS:SENO": ("Sweden new orders in industry", "SWE:orders", "same", "Statistics Sweden, volume, 2021 = 100."),
    "ECONOMICS:AUNO": ("Australia new orders in manufacturing", "AUS:oi", "same", "Westpac-ACCI survey of industrial trends, every quarter, in the OECD's copy."), "ECONOMICS:NONO": ("Norway new orders in manufacturing", "NOR:oi", "stand", "Statistics Norway stopped its orders index in 2017. Shown instead: its factory survey, every quarter."),
    "ECONOMICS:CHFO": ("Switzerland factory orders", "CHE:oi", "stand", "Shown instead: orders in the KOF institute's monthly factory survey, in the OECD's copy."), "ECONOMICS:KRNO": ("South Korea new orders", "KOR:oi", "stand", "The office's own figure needs a key. Shown instead: orders in the Bank of Korea's monthly factory survey, in the OECD's copy."),
    "ECONOMICS:DENO+ECONOMICS:ESNO+ECONOMICS:USMNO": ("Germany, Spain and United States new orders together", "calc:three", "calc", "Your formula adds three different scales. Here each one's place in its own history is averaged: 0 lowest ever, 100 highest."),
    "FRED:USALOLITONOSTSAM": ("United States composite leading indicator (OECD)", None, "other", "Not an orders figure: it belongs on the Leading indicators page."),
}
for _c, (_i, _n) in EU.items():
    T["ECONOMICS:%sNO" % _c] = ("%s factory order books" % _n, _i + ":ob", "stand", SURVEY)
    T["ECONOMICS:%sFO" % _c] = ("%s factory orders" % _n, _i + ":ob", "stand", SURVEY)

ORDER_LIST = r"(?i)new orders?|factory orders?|^orders$"
NOT_ORDERS = r"IPMM$|IPYY$"                                                  # output figures he keeps beside them in one list


def rows(tv):
    """his lists that are about orders -> ([{id, name}], {ticker: [list name]})"""
    import re
    L, where = [], {}
    for x in (tv.get("lists") or tv.get("watchlists") or []):
        n = x.get("name") or x.get("n") or ""
        if not re.search(ORDER_LIST, n):
            continue
        ids = [s if isinstance(s, str) else (s.get("symbol") or s.get("s") or s.get("id")) for s in (x.get("symbols") or x.get("s") or x.get("items") or [])]
        ids = [s for s in ids if s and not s.startswith("###")]
        L.append({"id": x.get("id"), "name": n.strip(), "n": len(ids)})
        for s in ids:
            where.setdefault(s, []).append(n.strip())
    return L, where

KIND = {"us:NOCDFSA066MSFRBPHI": "bal", "us:NOCDISA066MSFRBNY": "bal", "us:NOBNDIF066MSFRBPHI": "bal", "us:SOANDI": "bal", "us:kc": "bal", "us:dallas": "bal", "USA:oi": "bal", "CHN:orders": "idx", "GBR:orders": "lvl", "AUS:oi": "lvl", "calc:three": "idx"}


def output(s):
    import re
    return bool(re.search(NOT_ORDERS, s))


def kind(s, sid):
    """how the series behind a ticker is read (measure.py)"""
    if sid in KIND:
        return KIND[sid]
    if sid.endswith((":ob", ":oi", ":xr")):
        return "lvl"
    if sid.startswith("his:"):
        return "bal"
    return "amt"


def shows(s):
    """what the ticker itself shows on TradingView: the level, the change on a year or on a month"""
    return {"ECONOMICS:DECORD": "yoy", "ECONOMICS:FIFO": "yoy", "ECONOMICS:ROFO": "yoy", "ECONOMICS:SKFO": "yoy", "ECONOMICS:JPMO": "mom"}.get(s, "level")
