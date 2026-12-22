"""What a symbol in FMP's spelling is: a currency pair, a future, a coin, an index or a listed security. Pure data and rules.

Several engines guessed this from the letters alone, so the rupee's code INR was priced as Infinity Natural Resources, crude
oil (CLUSD) was graded as a coin, and EURUSD was read from a dividend-adjusted series FMP rounds to the cent (1.07).

The platform's spelling for a currency held against the dollar is "FX:INR" (its value in dollars). A pair such as USDINR is
the pair itself: dollars priced in rupees, so it falls when the rupee gains.
"""
from __future__ import annotations

CODES = frozenset((
    "EUR JPY GBP CHF CAD AUD NZD SEK NOK DKK CNY CNH SGD HKD KRW INR MXN BRL ZAR TRY PLN HUF CZK THB IDR PHP TWD ILS CLP COP PEN "
    "MYR RUB SAR AED EGP").split())
FUTURES = frozenset((
    "GCUSD SIUSD PLUSD PAUSD HGUSD CLUSD BZUSD NGUSD RBUSD HOUSD CCUSD ZMUSD ZCUSX ZWUSX KEUSX ZSUSX ZLUSX ZOUSX SBUSX CTUSX "
    "KCUSX LEUSX HEUSX GFUSX OJUSX").split())


def norm(sym):
    return str(sym or "").strip().upper()


def is_pair(sym):
    """EURUSD, USDJPY."""
    s = norm(sym)
    return len(s) == 6 and ((s[:3] == "USD" and s[3:] in CODES) or (s[3:] == "USD" and s[:3] in CODES))


def fx_id(pair):
    """USDJPY or JPYUSD -> "FX:JPY": the currency's value in dollars."""
    s = norm(pair)
    if not is_pair(s):
        return None
    return "FX:" + (s[3:] if s[:3] == "USD" else s[:3])


DIRECT = frozenset(("EUR", "GBP", "AUD", "NZD"))     # quoted as dollars per unit; the rest as units per dollar
FX_NAMES = {"EUR": "Euro", "JPY": "Japanese yen", "GBP": "British pound", "CHF": "Swiss franc", "CAD": "Canadian dollar",
            "AUD": "Australian dollar", "NZD": "New Zealand dollar", "SEK": "Swedish krona", "NOK": "Norwegian krone",
            "DKK": "Danish krone", "CNY": "Chinese yuan", "CNH": "Offshore yuan", "SGD": "Singapore dollar", "HKD": "Hong Kong dollar",
            "KRW": "South Korean won", "INR": "Indian rupee", "MXN": "Mexican peso", "BRL": "Brazilian real",
            "ZAR": "South African rand", "TRY": "Turkish lira", "PLN": "Polish zloty", "HUF": "Hungarian forint", "CZK": "Czech koruna",
            "THB": "Thai baht", "IDR": "Indonesian rupiah", "PHP": "Philippine peso", "TWD": "Taiwan dollar", "ILS": "Israeli shekel"}


def is_fx_id(sym):
    s = norm(sym)
    return s.startswith("FX:") and s[3:] in CODES


def fx_source(sym):
    """"FX:JPY" -> ("USDJPY", True): the pair to read and whether to turn it over."""
    c = norm(sym)[3:]
    return (c + "USD", False) if c in DIRECT else ("USD" + c, True)


def fx_name(sym):
    c = norm(sym)[3:]
    return "%s in dollars" % FX_NAMES.get(c, c)


def is_future(sym):
    return norm(sym) in FUTURES


def is_index(sym):
    return norm(sym).startswith("^")


def is_coin(sym):
    s = norm(sym)
    return s.endswith("USD") and 5 < len(s) <= 10 and not is_pair(s) and s not in FUTURES


def plain_close(sym):
    """Pays nothing a price series could be adjusted for, and FMP rounds some of these "adjusted" closes to the cent."""
    return is_pair(sym) or is_fx_id(sym) or is_future(sym) or is_index(sym) or is_coin(sym)


def price_only(sym):
    """The price leaves out what the holder earns: a pair's interest, an index's dividends."""
    return is_pair(sym) or is_fx_id(sym) or is_index(sym)


def class_of(sym, funds=()):
    s = norm(sym)
    if is_future(s):
        return "commodity"
    if is_pair(s) or is_fx_id(s):
        return "currency"
    if is_index(s):
        return "index"
    if is_coin(s):
        return "crypto"
    return "fund" if s in funds else "stock"
