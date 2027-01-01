"""rules - which of his TradingView lists are about risk appetite, and which way each of their rows points.

The way a row points is fixed by what the row is, before its history is looked at: shares, company bonds, metals and the currencies of
countries that live from growth rise when investors take risk; fear gauges, extra yields and the currencies people flee to rise when they
don't. A row whose direction can't be told that way is left without one."""
import re

import grid as G

ONOFF = re.compile(r"risk\s*on\b.*risk\s*off|risk\s*off\s*:", re.I | re.S)                        # a list's full name says what it is for
ABOUT = re.compile(r"risk appetite|appetite for risk|risk indicators|running for safety", re.I)
# the currencies people flee to first, those of the countries that live from growth last
HAVEN = "JPY CHF USD HKD EUR DKK GIP GBP KYD SGD MAD ILS RON HUF SEK NOK TWD CAD NZD AUD INR KRW MXN CLP PEN HNL PKR PHP IDR ISK VUV ZAR BRL".split()
# where money is borrowed for the carry trade first, where it is lent last
FUND = "JP CH TW CN DE EU FR NL SE HK SG US KR CA GB NO AU NZ IN PH ID CL PE RO ZA IS".split()


def about(name):
    """2: the name says risk on or risk off; 1: it is about risk appetite; 0: neither"""
    return 2 if ONOFF.search(name or "") else 1 if ABOUT.search(name or "") else 0


def _land(s):
    m = re.match(r"^TVC:([A-Z]{2})(\d+M?)Y?$", s)
    return m and m[1]


NEITHER = ("NYMEX:CL1!-BLACKBULL:WTI", "FX:5USNOTE-FX:10USNOTE")                                  # two prices of the same oil; two note prices of no common scale


def _expr(s):
    if s in NEITHER:
        return None
    if s.startswith("1-(TVC:US05Y"):
        return "zero1", "above"
    if s == "TVC:US05Y-TVC:US10Y":
        return "zero", "below"
    if s.startswith("1-"):
        return "rate", "below"                                     # 1 less a yield rises when the yield falls
    if re.match(r"1/FRED:(HQM|BAML)|1/TVC:(VIX|MOVE)$", s):
        return "spread", "above"
    if s == "1/TVC:DXY":
        return "px", "above"
    if s in ("TVC:CN10Y/TVC:DXY", "NASDAQ:NQUSSG/AMEX:VYM", "FRED:PCOPPUSDM/TVC:GOLD", "AMEX:CPER/TVC:GOLD", "SP:SPX/TVC:GOLD") or "COPPER/TVC:GOLD" in s:
        return "ratio", "above"
    if s == "TVC:GOLD/CAPITALCOM:COPPER":
        return "ratio", "below"
    if s.startswith("FRED:TRESEG"):
        return "money", "above"
    if s in ("CBOE:AMERIBOR-FRED:FEDFUNDS", "FRED:HQMCB10YRP-TVC:US10Y"):
        return "spread", "below"
    if s in ("FRED:FEDFUNDS-TVC:US10Y", "FRED:FEDFUNDS-TVC:US02Y"):
        return "zero", "below"
    legs = G.legs(G.parse(s))
    if s.startswith("TVC:US01") or len(legs) != 2 or "-" not in s:
        return None
    a, c = [_land(x) or (x.split(":")[1][:2] if x.startswith("ECONOMICS") else None) for x in legs]
    if a == c:
        return "zero", "above"                                     # a country's own curve
    if "IT" in (a, c):
        return "spread", "above" if c == "IT" else "below"
    if a in FUND and c in FUND:
        return "rate", "below" if FUND.index(a) < FUND.index(c) else "above"      # borrowing less lending rises when the carry trade shrinks
    return None


def kind(s):
    """(what its line is, which side is risk on), or None. px, ratio: 200-day average; spread, growth: one-year average; rate: three months
    ago; money: three-month growth against its own three-year average; zero, zero1, fifty: that number"""
    if G.is_expr(s):
        return _expr(s)
    ex, _, k = s.partition(":")
    if s in ("TVC:VIX", "TVC:MOVE", "TVC:BTPBUND"):
        return "spread", "below"
    if _land(s):
        return "rate", "above"
    if s in ("TVC:DXY", "PEPPERSTONE:USDX", "TVC:JXY", "PEPPERSTONE:JPYX", "FX:JPYBASKET", "TVC:GOLD", "NASDAQ:QGLDID"):
        return "px", "below"
    if s == "FX:EMBASKET":
        return "px", "above"
    if re.match(r"^(FX|FX_IDC|OANDA|SAXO|CAPITALCOM|IBKR)$", ex) and re.match(r"^[A-Z]{6}$", k) and k[:3] in HAVEN and k[3:] in HAVEN:
        return "px", "above" if HAVEN.index(k[:3]) > HAVEN.index(k[3:]) else "below"
    if k in ("2USNOTE", "5USNOTE", "10USNOTE", "SONIA3M", "GE1!", "ZQ1!", "I1!", "YIT1!", "OMRXGOVT", "2819", "XGSI", "HB12!", "HB31!", "HB32!", "PLW", "EAGG"):
        return "px", "below"                                       # safe government paper
    if ex == "CBOE" and k in ("SKEW", "VVIX", "VXEEM") or k in ("SDEX", "GVZCLS") or ex == "COT":
        return "spread", "below"
    if ex == "FRED":
        for words, out in ((r"BAML.*TRIV$|PMETAINDEXM$|PCOPPUSDM$", ("px", "above")), (r"BAML|CPFF$|NCBCMD", ("spread", "below")), (r"DRT|NFCI|ANFCI|STLFSI3$|KCFSI$", ("zero", "below")),
                           (r"(FEDFUNDS|TB4WK|RRPONTSYAWARD|HQMCB10YRP)$", ("rate", "above")), (r"(TREASURY|WDTGAL|WTREGEN|RMFSL|MMMFTAQ027S|RRPONTSYD|CASACBW027SBOG)$", ("money", "below")),
                           (r"(TOTRESNS|TRESEGCNM052N|BOGZ1FL663067003Q|SOFRVOL|INDPRO)$", ("money", "above")), (r"RBUSBIS$", ("px", "below")), (r"(CFNAI|CFNAIMA3|FRBKCLMCIM|STLENI)$", ("zero", "above"))):
            if re.match(words, k):
                return out
    if ex == "ECONOMICS":
        t = k[2:]
        return ("rate", "above") if t in ("INBR", "INTR") else ("money", "above") if t in ("FER", "GRES") else ("spread", "below") if t == "UR" else ("growth", "above")
    if ex == "INDEX" and k in ("SFTH", "SKTH"):
        return "fifty", "above"
    return "px", "above"


LINE = {"px": "its 200-day average", "ratio": "its 200-day average", "spread": "its one-year average", "growth": "its one-year average", "rate": "its level three months ago",
        "money": "its usual three-month growth", "zero": "zero", "zero1": "one", "fifty": "half"}
