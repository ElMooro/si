"""names - what every ticker on his lists is called in real life, for the library on data.html (his words, 2026-12-26: "convert every
tradingview ticker symbol on my list to its full name so its easy for me to look for it in other databases").

The name comes, in this order, from TradingView itself, from the series' own publisher, or is spelled out from the parts of a formula or of
a code that says what it is. Where none of these gives one the row says so; nothing is guessed."""
from __future__ import annotations

import json
import re
from pathlib import Path

import docs
import grid as G
import sizes

ROOT = Path(__file__).resolve().parents[2]
KEY = "data/watch-barometers/names.json"
KNOWN = "watch-barometers/v1/names.json.gz"      # ticker -> what TradingView calls it
IDENT = "watch-barometers/v1/ident.json.gz"      # ticker -> [kind, ISIN]
FROM = ["TradingView", "Its publisher", "Spelled out from its parts", "Worked out from its code", "Looked up by hand"]
LAND = dict((x[:2], x[2:]) for x in """ADAndorra|AEUnited Arab Emirates|AFAfghanistan|AGAntigua and Barbuda|AIAnguilla|ALAlbania|AMArmenia|AOAngola|ARArgentina|ASAmerican Samoa|ATAustria|AUAustralia|AWAruba|AZAzerbaijan|BABosnia and Herzegovina|BBBarbados|BDBangladesh|BEBelgium|BFBurkina Faso|BGBulgaria|BHBahrain|BIBurundi|BJBenin|BLSt. Barthélemy|BMBermuda|BNBrunei|BOBolivia|BQCaribbean Netherlands|BRBrazil|BSBahamas|BTBhutan|BWBotswana|BYBelarus|BZBelize|CACanada|CCCocos (Keeling) Islands|CDDR Congo|CFCentral African Republic|CGRepublic of the Congo|CHSwitzerland|CIIvory Coast|CKCook Islands|CLChile|CMCameroon|CNChina|COColombia|CQSark|CRCosta Rica|CUCuba|CVCape Verde|CWCuraçao|CXChristmas Island|CYCyprus|CZCzechia|DEGermany|DJDjibouti|DKDenmark|DMDominica|DODominican Republic|DZAlgeria|ECEcuador|EEEstonia|EGEgypt|EHWestern Sahara|EREritrea|ESSpain|ETEthiopia|EUEuro area|FIFinland|FJFiji|FKFalkland Islands|FMMicronesia|FOFaroe Islands|FRFrance|GAGabon|GBUnited Kingdom|GDGrenada|GEGeorgia|GFFrench Guiana|GGGuernsey|GHGhana|GIGibraltar|GLGreenland|GMGambia|GNGuinea|GPGuadeloupe|GQEquatorial Guinea|GRGreece|GTGuatemala|GUGuam|GWGuinea-Bissau|GYGuyana|HKHong Kong|HNHonduras|HRCroatia|HTHaiti|HUHungary|IDIndonesia|IEIreland|ILIsrael|IMIsle of Man|INIndia|IQIraq|IRIran|ISIceland|ITItaly|JEJersey|JMJamaica|JOJordan|JPJapan|KEKenya|KGKyrgyzstan|KHCambodia|KIKiribati|KMComoros|KNSt. Kitts and Nevis|KPNorth Korea|KRSouth Korea|KWKuwait|KYCayman Islands|KZKazakhstan|LALaos|LBLebanon|LCSt. Lucia|LILiechtenstein|LKSri Lanka|LRLiberia|LSLesotho|LTLithuania|LULuxembourg|LVLatvia|LYLibya|MAMorocco|MCMonaco|MDMoldova|MEMontenegro|MFSt. Martin|MGMadagascar|MHMarshall Islands|MKNorth Macedonia|MLMali|MMMyanmar|MNMongolia|MOMacau|MPNorthern Mariana Islands|MQMartinique|MRMauritania|MSMontserrat|MTMalta|MUMauritius|MVMaldives|MWMalawi|MXMexico|MYMalaysia|MZMozambique|NANamibia|NCNew Caledonia|NENiger|NFNorfolk Island|NGNigeria|NINicaragua|NLNetherlands|NONorway|NPNepal|NRNauru|NUNiue|NZNew Zealand|OMOman|PAPanama|PEPeru|PFFrench Polynesia|PGPapua New Guinea|PHPhilippines|PKPakistan|PLPoland|PMSt. Pierre and Miquelon|PNPitcairn Islands|PRPuerto Rico|PSPalestine|PTPortugal|PWPalau|PYParaguay|QAQatar|RERéunion|RORomania|RSSerbia|RURussia|RWRwanda|SASaudi Arabia|SBSolomon Islands|SCSeychelles|SDSudan|SESweden|SGSingapore|SHSt. Helena|SISlovenia|SJSvalbard and Jan Mayen|SKSlovakia|SLSierra Leone|SMSan Marino|SNSenegal|SOSomalia|SRSuriname|SSSouth Sudan|STSão Tomé and Príncipe|SVEl Salvador|SXSint Maarten|SYSyria|SZEswatini|TCTurks and Caicos Islands|TDChad|TGTogo|THThailand|TJTajikistan|TKTokelau|TLTimor-Leste|TMTurkmenistan|TNTunisia|TOTonga|TRTürkiye|TTTrinidad and Tobago|TVTuvalu|TWTaiwan|TZTanzania|UAUkraine|UGUganda|USUnited States|UYUruguay|UZUzbekistan|VAVatican City|VCSt. Vincent and Grenadines|VEVenezuela|VGBritish Virgin Islands|VIU.S. Virgin Islands|VNVietnam|VUVanuatu|WFWallis and Futuna|WSSamoa|WWWorld|XKKosovo|YEYemen|YTMayotte|ZASouth Africa|ZMZambia|ZWZimbabwe""".split("|"))
# exchange or source -> (its name, country, what Yahoo writes behind a ticker of it: None when Yahoo has no such listing)
PLACE = {k: (n, c, y or None) for k, n, c, y in (x.split("|") for x in """NASDAQ|Nasdaq|US|-
AMEX|NYSE Arca / American|US|-
NYSE|New York Stock Exchange|US|-
CBOE|Cboe|US|-
OTC|US over the counter|US|-
FRED|FRED, St. Louis Fed|US|
ECONOMICS|TradingView economic data||
FTSE|FTSE Russell||
ICE|ICE and NYSE indexes|US|
INDEX|TradingView index feed||
TVC|TradingView's own feed||
COT|CFTC, futures positions|US|
COT2|CFTC, futures positions|US|
COT3|CFTC, futures positions|US|
LSE|London Stock Exchange|GB|.L
LSIN|London Stock Exchange, international|GB|.IL
INTOTHEBLOCK|IntoTheBlock||
GLASSNODE|Glassnode||
FX_IDC|ICE currency rates||=X
FX|Currency market||=X
FOREXCOM|Forex.com||
SAXO|Saxo||=X
USI|US exchange tape|US|
SGX|Singapore Exchange|SG|.SI
DJ|S&P Dow Jones Indices||
DJCFD|S&P Dow Jones Indices||
SP|S&P Dow Jones Indices||
SPCFD|S&P Dow Jones Indices|US|
EURONEXT|Euronext|EU|
ICEEUR|ICE Futures Europe|GB|
ICEUS|ICE Futures US|US|=F
SSE|Shanghai Stock Exchange|CN|.SS
SZSE|Shenzhen Stock Exchange|CN|.SZ
SWB|Stuttgart exchange|DE|.SG
HSI|Hang Seng Indexes|HK|
SIX|SIX Swiss Exchange|CH|.SW
EUREX|Eurex|DE|
CBOEEU|Cboe Europe|EU|
CBOEFTSE|Cboe and FTSE||
XETR|Xetra|DE|.DE
MULTPL|Multpl, S&P 500 statistics|US|
CME|CME|US|=F
CME_MINI|CME|US|=F
CBOT|Chicago Board of Trade|US|=F
CBOT_MINI|Chicago Board of Trade|US|=F
COMEX|COMEX|US|=F
COMEX_MINI|COMEX|US|=F
NYMEX|NYMEX|US|=F
NYMEX_MINI|NYMEX|US|=F
TRADEGATE|Tradegate|DE|
CSEMA|Casablanca Stock Exchange|MA|
TSX|Toronto Stock Exchange|CA|.TO
CRYPTOCAP|Crypto market totals||
MIL|Borsa Italiana|IT|.MI
FWB|Frankfurt exchange|DE|.F
OMXNORDIC|Nasdaq Nordic||
OMXCOP|Nasdaq Copenhagen|DK|.CO
OMXHEX|Nasdaq Helsinki|FI|.HE
OMXICE|Nasdaq Iceland|IS|.IC
OMXBALTIC|Nasdaq Baltic||
HKEX|Hong Kong Exchange|HK|
BER|Berlin exchange|DE|.BE
ADX|Abu Dhabi exchange|AE|.AE
DFM|Dubai exchange|AE|.AE
NASDAQDUBAI|Nasdaq Dubai|AE|
GETTEX|gettex, Munich|DE|
ATHEX|Athens exchange|GR|.AT
KRX|Korea Exchange|KR|.KS
TSE|Tokyo Stock Exchange|JP|.T
OSE|Osaka Exchange|JP|
TOCOM|Tokyo Commodity Exchange|JP|
BMV|Mexican Stock Exchange|MX|.MX
BIVA|BIVA, Mexico|MX|
MUN|Munich exchange|DE|.MU
HAM|Hamburg exchange|DE|.HM
HAN|Hanover exchange|DE|.HA
DUS|Dusseldorf exchange|DE|.DU
RUS|Moscow Exchange|RU|
FINRA|FINRA, short sale volume|US|
BMFBOVESPA|B3, Brazil|BR|.SA
TWSE|Taiwan Stock Exchange|TW|.TW
TPEX|Taipei Exchange|TW|.TWO
TAIFEX|Taiwan Futures Exchange|TW|
AQUIS|Aquis Exchange|GB|
AQUISUK|Aquis Exchange|GB|
AQUISEU|Aquis Exchange Europe|EU|
LUXSE|Luxembourg Stock Exchange|LU|
MSTAR|Morningstar indexes||
MCX|MCX, India|IN|
NSE|National Stock Exchange of India|IN|.NS
BSE|BSE, India|IN|.BO
ASX|Australian Securities Exchange|AU|.AX
ASX24|ASX futures|AU|
TFEX|Thailand Futures Exchange|TH|
SET|Stock Exchange of Thailand|TH|.BK
ISM|ISM surveys|US|
BME|Bolsa de Madrid|ES|.MC
EUROTLX|EuroTLX|IT|
HOSE|Ho Chi Minh Stock Exchange|VN|
HNX|Hanoi Stock Exchange|VN|
GPW|Warsaw exchange|PL|.WA
IDX|Indonesia Stock Exchange|ID|.JK
NSENG|Nigerian Exchange|NG|
PSECZ|Prague exchange|CZ|
PSE|Philippine Stock Exchange|PH|.PS
RUSSELL|FTSE Russell|US|
TADAWUL|Saudi Exchange|SA|.SR
VIE|Vienna exchange|AT|.VI
BCS|Santiago exchange|CL|.SN
JSE|Johannesburg Stock Exchange|ZA|.JO
CSECY|Cyprus Stock Exchange|CY|
CSELK|Colombo Stock Exchange|LK|
MSEI|Metropolitan Stock Exchange of India|IN|
MATBAROFEX|Matba Rofex|AR|
FRBNY|New York Fed|US|
FRBP|Philadelphia Fed|US|
NEO|Cboe Canada|CA|.NE
LS|Lang and Schwarz|DE|
CFI|US funds, consolidated|US|-
BOATS|Blue Ocean, overnight US trading|US|-
ECB|European Central Bank|EU|
PINK|World Bank commodity prices||
OMXSTO|Nasdaq Stockholm|SE|.ST
QSE|Qatar Stock Exchange|QA|.QA
TASE|Tel Aviv Stock Exchange|IL|.TA
LSX|Lang and Schwarz|DE|
LME|London Metal Exchange|GB|
NZX|New Zealand Exchange|NZ|.NZ
BET|Budapest Stock Exchange|HU|.BD
OANDA|Oanda||
CAPITALCOM|Capital.com||
SPARKS|TradingView theme indexes||
TMX|Montreal Exchange|CA|
DERIBIT|Deribit||
QUANDL|Nasdaq Data Link||""".split("\n"))}
COIN = set("BINANCE BINANCEUS BITFINEX BITMEX COINBASE BITSTAMP KRAKEN BYBIT OKEX BITTREX FTX CRYPTO BNC VOLMEX DERIBIT HUOBI GEMINI KUCOIN POLONIEX".split())
FUTURE = set("CME CME_MINI CBOT CBOT_MINI COMEX COMEX_MINI NYMEX NYMEX_MINI ICEEUR ICEUS EUREX MCX TFEX TAIFEX ASX24 MSEI MATBAROFEX TMX".split())
KIND = {"etf": "Fund or ETF", "fund": "Fund or ETF", "closedend": "Closed-end fund", "index": "Index", "common": "Stock", "stock": "Stock", "dr": "Stock (depositary receipt)", "preferred": "Preferred share", "bond": "Bond or yield",
        "futures": "Futures", "forex": "Currency", "fundamental": "Economic figure", "economic": "Economic figure", "spot": "Crypto", "commodity": "Commodity", "structured": "Structured note"}
# what a code means where neither TradingView nor a publisher gives the name any more
HAND = {"HOSE:VNINDEX": "Vietnam stock index (VN-Index), Ho Chi Minh Stock Exchange", "NASDAQ:MKTX": "MarketAxess Holdings Inc.", "AMEX:ISCB": "iShares Morningstar Small-Cap ETF", "INDEX:HIGE": "ETFs at new highs", "INDEX:LOWE": "ETFs at new lows",
        "QUANDL:MULTPL/SHILLER_PE_RATIO_MONTH": "S&P 500 Shiller price to earnings ratio, by month", "MULTPL:SHILLER_PE_RATIO_MONTH": "S&P 500 Shiller price to earnings ratio, by month",
        "ISM:MAN_PMI": "ISM Manufacturing PMI", "ISM:MAN_EMPL": "ISM Manufacturing, employment", "ISM:MAN_INVENT": "ISM Manufacturing, inventories", "ISM:MAN_PROD": "ISM Manufacturing, production",
        "ECONOMICS:PSUP": "Palestine unemployed persons", "ECONOMICS:USLMIC": "United States Logistics Managers Index, one of its parts", "ECONOMICS:USCPMI": "United States Chicago PMI", "ECONOMICS:CNNBSGPMI": "China NBS General (composite) PMI",
        "CBOE:EVZ": "Cboe EuroCurrency ETF Volatility Index", "CBOE:VXEEM": "Cboe Emerging Markets ETF Volatility Index", "CBOE:SRVIX": "Cboe Interest Rate Swap Volatility Index", "CBOE:BXEF": "Cboe MSCI EAFE BuyWrite Index",
        "BMV:FM": "iShares MSCI Frontier and Select EM ETF", "BIVA:FM": "iShares MSCI Frontier and Select EM ETF", "CAPITALCOM:IEMG": "iShares Core MSCI Emerging Markets ETF", "TVC:XMI": "NYSE Arca Major Market Index",
        "FRED:GDPNOW": "GDPNow, the Atlanta Fed's running estimate of real GDP growth", "TVC:AEX": "AEX Index (Netherlands)", "TVC:PALLADIUM": "Palladium, spot", "TVC:PLATINUM": "Platinum, spot", "CAPITALCOM:COPPER": "Copper",
        "PEPPERSTONE:OATS": "Oats", "CME:SED1!": "Eurodollar (3-month) futures", "CME:SED2!": "Eurodollar (3-month) futures, second contract", "NYSE:K": "Kellanova (formerly Kellogg)",
        "AMEX:EAOA": "iShares ESG Aware 80/20 Aggressive Allocation ETF", "AMEX:EAOK": "iShares ESG Aware 30/70 Conservative Allocation ETF", "AMEX:EAOR": "iShares ESG Aware 60/40 Balanced Allocation ETF",
        "AMEX:CHII": "Global X MSCI China Industrials ETF", "AMEX:CN": "Xtrackers MSCI All China Equity ETF", "AMEX:HYLD": "High Yield ETF (Peritus)", "AMEX:SPAK": "Defiance Next Gen SPAC Derived ETF", "AMEX:ERM": "EquityCompass Risk Manager ETF",
        "AMEX:CYA": "Simplify Tail Risk Strategy ETF", "AMEX:GREI": "Goldman Sachs Future Real Estate and Infrastructure Equity ETF", "AMEX:GERM": "ETFMG Treatments, Testing and Advancements ETF", "BCS:SP_IPSA": "S&P IPSA, Chile's main stock index",
        "CRYPTOCAP:MATIC.D": "Polygon (MATIC) share of all crypto", "BINANCE:MATICBTC": "Polygon (MATIC) against Bitcoin",
        "BITMEX:BVOL": "BitMEX Bitcoin historical volatility", "BITMEX:BVOL24H": "BitMEX Bitcoin historical volatility, 24 hours", "BITMEX:BVOL7D": "BitMEX Bitcoin historical volatility, 7 days", "OMXICE:OMXI10": "OMX Iceland 10 Index", "NASDAQ:OMXI10": "OMX Iceland 10 Index",
        "FTX:ALTPERP": "FTX Altcoin index perpetual future", "FTX:MIDPERP": "FTX Midcap crypto index perpetual future", "FTX:SHITPERP": "FTX Shitcoin index perpetual future", "FTX:EXCHPERP": "FTX Exchange token index perpetual future", "FTX:UNISWAPPERP": "FTX Uniswap index perpetual future"}
# the best known indexes and prices, as Yahoo and FRED write them
KNOWN_AS = {k: v.split("|") for k, v in (x.split("=", 1) for x in """SPX=^GSPC|SP500
VIX=^VIX|VIXCLS
VXN=^VXN|VXNCLS
MOVE=^MOVE
DXY=DX-Y.NYB
HSI=^HSI
SXXP=^STOXX
SX5E=^STOXX50E
KOSPI=^KS11
CAC40=^FCHI
GOLD=GC=F
SILVER=SI=F
PLATINUM=PL=F
PALLADIUM=PA=F
USOIL=CL=F|DCOILWTICO
UKOIL=BZ=F|DCOILBRENTEU
AEX=^AEX
NYA=^NYA
DJI=^DJI|DJIA
TYX=^TYX
TNX=^TNX
XMI=^XMI
XAX=^XAX
DEU40=^GDAXI
DAX=^GDAXI
RUI=^RUI
RUA=^RUA
RUT=^RUT
UKX=^FTSE
FTMIB=FTSEMIB.MI
FTSEMIB=FTSEMIB.MI
HGX=^HGX
OSX=^OSX
SOX=^SOX
BKX=^BKX
IBEX35=^IBEX
STI=^STI
NI225=^N225|NIKKEI225
NDX=^NDX|NASDAQ100
NDQ=^NDX|NASDAQ100
IXIC=^IXIC|NASDAQCOM
SPN=^SP500-10
SPF=^SP500-40
S5INFT=^SP500-45
S5HLTH=^SP500-35
S5COND=^SP500-25
S5CONS=^SP500-30
S5INDU=^SP500-20
S5MATR=^SP500-15
S5TELS=^SP500-50
S5UTIL=^SP500-55
S5REAS=^SP500-60""".split("\n"))}
KNOWN_FROM = set("SP SPCFD TVC DJ DJCFD CBOE NASDAQ INDEX RUSSELL EURONEXT XETR HSI TSE KRX SGX MIL BME FTSE CBOEFTSE NYSE".split())
PMI = {"MPMI": "Manufacturing PMI", "SPMI": "Services PMI", "COMPPMI": "Composite PMI", "NMPMI": "Non-Manufacturing PMI", "CPMI": "Composite PMI", "PMI": "PMI"}
CONTRACT = {"GE": "Eurodollar (3-month) futures", "ZQ": "30-Day Federal Funds futures", "6E": "Euro futures", "ES": "E-mini S&P 500 futures", "ZT": "2-Year Treasury Note futures"}
BROKER = {"ITA40": "Italy 40 stock index", "USA500": "S&P 500", "US500": "S&P 500", "SPX500": "S&P 500", "USAIND": "Dow Jones Industrial Average", "EURUSD": "Euro against US dollar", "NDAQ100": "Nasdaq 100", "TBOND": "US Treasury bond", "UK100": "FTSE 100", "ETHUSD": "Ether against US dollar", "ES": "S&P 500"}
MONTH = dict(zip("FGHJKMNQUVXZ", "January February March April May June July August September October November December".split()))
SIZE_WORDS = {"T1": "Top 100", "T2": "Top 200", "T5": "Top 50", "T9": "900", "1K": "1000", "15": "1500", "3K": "3000", "2K": "2000 (small)", "25": "2500 (small and mid)", "M4": "Mid 400", "M8": "Mid 800", "S6": "Small 600", "M1": "Mid and small 1000"}


def wrong(n, s):
    """TradingView prints one unrelated fund name on many of ICE's, FTSE's and Morningstar's indexes, and some names only repeat the code."""
    n = docs.clean(n)
    k = s.split(":")[-1]
    return (not n or n.upper() in (s.upper(), k.upper(), "%s (%s)" % (k.upper(), s.split(":")[0].upper())) or "TradingView economics code" in n or n == "ETFS New Highs"
            or (n.startswith("Northern Trust") and s.split(":")[0] in ("ICE", "FTSE", "MSTAR")))


def coded(s):
    """A name read from a code that follows its publisher's plain rule, or None."""
    x, _, c = s.partition(":")
    if x == "ECONOMICS":
        m = re.match(r"^([A-Z]{2})(MPMI|SPMI|COMPPMI|NMPMI|CPMI|PMI)$", c)
        return "%s %s" % (LAND[m[1]], PMI[m[2]]) if m and m[1] in LAND else None
    if x == "ICE":
        m = re.match(r"^ICEUS(T1|T2|T5|T9|1K|15|3K|2K|25|M4|M8|S6|M1)K?(T?)$", c)
        if m:
            return "NYSE US %s Index%s" % (SIZE_WORDS[m[1]], ", total return" if m[2] else "")
        m = re.match(r"^NY2L([A-Z]+)$", c)
        if m:
            return "ICE index that moves twice %s's day" % m[1]
        m = re.match(r"^MLCX(\w+?)(TR|ER|SP|E|S|T)$", c)
        if m:
            return "ICE BofA commodity index, sector or contract %s" % m[1]
        m = re.match(r"^SMOVE(\d+)M$", c)
        if m:
            return "ICE BofA SMOVE, %s-month swaption volatility" % m[1]
        m = re.match(r"^UST(TWO|FIV|TEN|LBD)(T?)$", c)
        if m:
            return "ICE US Treasury %s index%s" % ({"TWO": "2-year", "FIV": "5-year", "TEN": "10-year", "LBD": "long bond"}[m[1]], ", total return" if m[2] else "")
    m = re.match(r"^([A-Z0-9]+?)([FGHJKMNQUVXZ])((?:19|20)\d\d)$", c)
    if m and x in ("ACTIVTRADES", "CMCMARKETS", "SWISSQUOTE", "CAPITALCOM", "BYBIT") and m[1] in BROKER:
        return "%s, contract of %s %s" % (BROKER[m[1]], MONTH[m[2]], m[3])
    m = re.match(r"^GE([12])!$", c) if x == "CME" else None
    if m:
        return CONTRACT["GE"] + (", second contract" if m[1] == "2" else "")
    m = re.match(r"^(\w+)_UNISWAP(LIQUIDITY|TOTALVOLUME|TXS)(USD)?$", c) if x == "GLASSNODE" else None
    if m:
        return "%s on Uniswap: %s%s" % (m[1].title() if m[1] == "INDEX" else m[1], {"LIQUIDITY": "liquidity", "TOTALVOLUME": "trading volume", "TXS": "number of trades"}[m[2]], ", in US dollars" if m[3] else "")
    m = re.match(r"^(?:([A-Z]{3})WCU|WCU([A-Z]{3}))$", c) if x == "FX_IDC" else None
    if m:
        return "%s against the World Currency Unit" % (m[1] or m[2])
    m = re.match(r"^([A-Z0-9]{2})([FGHJKMNQUVXZ])((?:19|20)\d\d)$", c)
    if m and x in FUTURE and m[1] in CONTRACT:
        return "%s, %s %s" % (CONTRACT[m[1]], MONTH[m[2]], m[3])
    if x == "FINRA" and c.endswith("_SHORT_VOLUME"):
        return c.split("_")[0] + " short sale volume"
    if x == "USI":
        m = re.match(r"^([A-Z]+)\.(EU|NV|TC)$", c)
        if m:
            return "%s: %s" % (m[1], {"EU": "estimated units", "NV": "net asset value", "TC": "total cash"}[m[2]])
    return None


def spelled(s, name):
    """A formula with every ticker replaced by its name."""
    out, i, t = [], 0, re.sub("^expr:", "", s, flags=re.I)
    while i < len(t):
        m = G.TOK.match(t, i)
        if not m:
            return None
        if m[2]:
            n = name(m[2])
            out.append(n[0] if n else m[2])
        else:
            out.append({"*": "x"}.get(m[0].strip(), m[0].strip()))
        i = m.end()
    w = re.sub(r"\( | \)", lambda k: k[0].strip(), " ".join(out))
    return re.sub(r"^- ", "minus ", w)


def shipped():
    """The names the chart's own watchlist search already ships: publishers' and exchanges' names."""
    js = (ROOT / "jh-watchlist-names.js").read_text(encoding="utf-8")
    return json.JSONDecoder().raw_decode(js.split("window.JH_WL_NAMES=", 1)[1])[0]


def kind(s, t):
    x, c = s.split(":")[0], s.split(":")[-1]
    if x.startswith("COT"):
        return "Futures positions (CFTC)"
    if x == "FINRA":
        return "Short sale volume"
    if x in ("ECONOMICS", "FRED", "MULTPL", "ISM", "ECB", "FRBNY", "FRBP", "QUANDL"):
        return "Economic figure"
    if x in ("INTOTHEBLOCK", "GLASSNODE", "CRYPTOCAP") or x in COIN:
        return "Crypto"
    if x == "USI":
        return "Market breadth or fund count"
    if re.match(r"^TVC:[A-Z]{2}\d\d(Y|MY)?$", s):
        return "Bond or yield"
    if x in FUTURE:
        return "Futures"
    if x in ("FTSE", "ICE", "DJ", "MSTAR", "HSI", "INDEX") and (t or "").lower() in ("", "stock"):
        return "Index"
    return KIND.get((t or "").lower()) or ("Currency" if x in ("FX", "FX_IDC", "SAXO", "FOREXCOM") else "Index" if x in ("FTSE", "ICE", "DJ", "SP", "INDEX", "HSI", "MSTAR", "CSEMA", "RUS") else "")


def elsewhere(s, m, k, isin, route=None):
    """The code to look for in other databases: where its numbers are read from, Yahoo's way of writing it, and its ISIN."""
    out, via, x, c = [], str(m.get("via") or ""), s.split(":")[0], s.split(":", 1)[-1]
    if not via or via == s:
        via = route or ""
    head, _, rest = via.partition(":")
    h = head.lower()
    if h == "fred" or x == "FRED":
        out.append("FRED " + (rest if h == "fred" and rest else c))
    elif h == "worldbank":
        a, _, land = rest.partition(":")
        out.append("World Bank %s (%s)" % (a, land))
    elif h == "eurostat":
        out.append("Eurostat " + rest.split(":")[0].lower())
    elif h == "ecb":
        out.append("ECB " + rest)
    elif h == "oecd":
        out.append("OECD " + re.split("[:,]", rest)[0].split("@")[-1])
    elif h == "bis":
        out.append("BIS " + rest.split(":")[0])
    elif h == "imf":
        out.append("IMF " + rest)
    elif h == "lib":
        out.append("Data library " + rest)
    elif h == "cboeindex":
        out.append("Cboe " + rest)
    elif h == "mof":
        out.append("Japan's Ministry of Finance, weekly securities table")
    elif h == "bisfx":
        out.append("BIS exchange rates, " + rest[:7].replace(":", " to "))
    if x in KNOWN_FROM and c in KNOWN_AS:
        out += [w + v for w, v in zip(("Yahoo ", "FRED "), KNOWN_AS[c])]
    if x.startswith("COT"):
        out.append("CFTC market code " + c.split("_")[0])
    y = PLACE.get(x, (0, 0, None))[2]
    if y == "=X" and re.match(r"^[A-Z]{6}$", c):
        out.append("Yahoo %s=X" % c)
    elif y == "=F" and c.endswith("1!"):
        out.append("Yahoo %s=F" % c[:-2])
    elif y and y not in ("=X", "=F") and k in ("Stock", "Fund or ETF", "Closed-end fund", "Stock (depositary receipt)") and re.match(r"^[A-Z0-9.]+$", c):
        out.append("Yahoo " + c.replace(".", "-") + (y if y != "-" else ""))
    if isin:
        out.append("ISIN " + isin)
    return list(dict.fromkeys(out))


def why(s, n, points):
    """Why a row has no live data, in one of a few plain groups."""
    x, c = s.split(":")[0], s.split(":")[-1]
    if G.is_expr(s):
        return "One part of the formula has no free source"
    if 0 < points < 60:
        return "Too young: it needs about a year of readings"
    if x in ("INTOTHEBLOCK", "GLASSNODE", "FTX"):
        return "The publisher closed this feed"
    if re.search(r"20\d\d$", c) and (x in FUTURE or x in COIN or x in ("EURONEXT", "CMCMARKETS", "SWISSQUOTE", "ACTIVTRADES")):
        return "The contract has expired"
    if x == "FRED":
        return "The publisher withdrew or ended the series"
    if x == "RUS":
        return "The Moscow exchange has no free feed"
    if x == "ISM" or x == "ECONOMICS" and c.endswith("PMI"):
        return "A survey sold by its publisher (S&P Global, ISM)"
    if x == "ECONOMICS":
        return "Looked up by name: no free series found whose numbers agree"
    if x in ("USI", "INDEX"):
        return "A market count sold only as a live feed"
    if not n:
        return "An index sold by its publisher" if kind(s, "") == "Index" or x == "NASDAQ" and c.startswith("NQ") else "No name and no free source: probably delisted or renamed"
    if re.match(r"^[A-Z]{4}X$", c) and x == "NASDAQ":
        return "A mutual fund with no free price history"
    if x in FUTURE:
        return "Futures sold by the exchange, no free history"
    if kind(s, "") == "Index" or x in ("SGX", "CSEMA", "NASDAQ", "CBOE", "OMXBALTIC", "SPARKS", "SP", "DJCFD"):
        return "An index sold by its publisher"
    return "A foreign or small listing with no free price history"


def library(lists, tv, ident, bank, live, by, today, routes=None):
    """The document the page reads: one row per ticker on his lists, the S&P 500 first, then the tickers on the most lists."""
    ship, memo, count = shipped(), {}, {}
    for _, rows in lists.values():
        for s in rows:
            count[s] = count.get(s, 0) + 1

    ends = {}                                                             # TradingView's own rule: a country's two letters, then what is measured
    for s, n in tv.items():
        land = LAND.get(s[10:12]) if s.startswith("ECONOMICS:") else None
        if land and docs.clean(n).startswith(land + " "):
            ends.setdefault(s[12:], {}).setdefault(docs.clean(n)[len(land) + 1:], []).append(s)

    def ruled(s):
        w = ends.get(s[12:]) if s.startswith("ECONOMICS:") and s[10:12] in LAND else None
        best = max(w, key=lambda k: len(w[k])) if w else None
        return "%s %s" % (LAND[s[10:12]], best) if best and len(w[best]) >= 2 and len(w[best]) > 0.6 * sum(map(len, w.values())) else None

    def name(s, deep=0):
        if s in memo:
            return memo[s]
        out = None
        if s in HAND:
            out = HAND[s], 4
        elif not wrong(tv.get(s), s):
            out = docs.clean(tv[s]), 0
        elif G.is_expr(s) and deep < 3:
            w = spelled(s, lambda q: name(q, deep + 1))
            out = (w, 2) if w else None
        elif coded(s):
            out = coded(s), 3
        elif s in ship and not wrong(ship[s][0], s) and ship[s][1] != "spread":
            out = docs.clean(ship[s][0]), 1
        else:
            m = bank.m.get(s, {})
            if s in bank.h and not wrong(docs.plain(m.get("name"), s), s) and m.get("p") not in ("jh-sizes", "jh-breadth"):
                out = docs.plain(m.get("name"), s), 1
            elif ruled(s):
                out = ruled(s), 3
        memo[s] = out
        return out
    rows, kinds, places, whys = [], [], [], []

    def at(a, v):
        if v not in a:
            a.append(v)
        return a.index(v)
    for s in count:
        x, e = s.split(":")[0], G.is_expr(s)
        n, m, i = name(s), bank.m.get(s, {}), ident.get(s) or ["", ""]
        k = "Formula" if e else kind(s, i[0] or (ship[s][1] if s in ship else ""))
        land = ""
        if not e:
            p = PLACE.get(x, (x.replace("_", " ").title(), "", None))
            land = LAND.get(s[10:12] if x == "ECONOMICS" else s[4:6] if re.match(r"^TVC:[A-Z]{2}\d\d", s) else p[1], "")
        place = "" if e else p[0]
        on = s in live
        rows.append([s, n[0] if n else "", n[1] if n else -1, at(kinds, k), at(places, [place, land]), [] if e else elsewhere(s, m if on else {}, k, i[1], ((routes or {}).get(s) or [None])[0]), 1 if on else 0,
                     by.get(s, "") if on else at(whys, why(s, n, len(bank.h[s][0]) if s in bank.h else 0)), count[s]])
    top = {"SPCFD:SPX": 0, "SP:SPX": 0, "TVC:SPX": 0, "AMEX:SPY": 1, "CME_MINI:ES1!": 2, "SPCFD:SPXEW": 3, "AMEX:VOO": 4, "AMEX:IVV": 5}
    rows.sort(key=lambda r: (top.get(r[0], 9), r[2] < 0, r[3] == at(kinds, "Formula"), -r[8], r[0]))
    named = sum(1 for r in rows if r[1])
    return {"contract": "watch-names.v1", "day": today, "n": len(rows), "named": named, "live": sum(r[6] for r in rows), "from": FROM, "by": [sum(1 for r in rows if r[2] == i) for i in range(5)],
            "cols": ["ticker", "name", "name_from", "kind", "place", "elsewhere", "live", "read_from_or_why", "lists"], "kinds": kinds, "places": places, "why": whys, "rows": rows}
