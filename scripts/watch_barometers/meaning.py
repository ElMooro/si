"""meaning - what a list is for, and what each of its rows says about it.

purposes.tsv holds one line per list, written from the name Khalid gave it (his words, 2026-12-26: "read the watchlist name and description
first and try to understand what its trying to achieve then analyze all the data inside it and have the appropriate visuals"): how to show
it, the question it answers, and the answer in words when it stands high or low.

A row's side comes from what it is: a wider credit spread is trouble, a rising reserve is money coming in. Where the thing itself takes no
side (a yield, gold, a trade balance against stocks) the side is still learned from the row's own past."""
from __future__ import annotations

import re
from pathlib import Path

import grid as G

HERE = Path(__file__).resolve().parent
VIEWS = {"A": "alarm", "U": "signs", "P": "ahead", "T": "tide", "C": "cycle", "M": "map", "R": "race", "H": "picks", "L": "line", "Y": "curve", "X": "currency"}
# the families a list's rows are gathered into, in the order a page shows them
FAMILY = {"STR": "Stress and uncertainty", "CRS": "Credit and junk bonds", "FUN": "Funding and short-term money", "CB": "Central banks and money", "BNK": "Banks and lending", "VOL": "Volatility and options", "RAT": "Yields and rates", "CUR": "Yield curves",
          "BND": "Bonds", "FX": "Currencies", "BRD": "Breadth and mood", "POS": "How traders are placed", "EQU": "US stocks", "SEC": "Sectors and styles", "EQW": "World stocks", "MET": "Gold and metals", "COM": "Energy, goods and freight",
          "CRY": "Crypto", "GRO": "Growth", "IND": "Industry and orders", "JOB": "Jobs and income", "CON": "Shoppers", "HOU": "Housing", "INF": "Inflation", "TRD": "Trade and flows", "GOV": "Government and debt", "VAL": "Valuation and wealth", "OTH": "Other"}
GOOD = {"spx", "world", "em", "china", "hsi", "nikkei", "btc", "copper", "housing", "rec"}
# lists whose question is simply whether their rows rise: every row counts as it stands
PLAIN = set("RSV RSRV MMF RRP RRP2 TBAL FBS FBS2 FLIQ SEC GNL SWPT SRF HQM MA BUYK SPEC OI GPOS PULP FRT1 FRTT LTT IGOV HYXU FLOT KCE CWB IPO XRT CRE AFR LATM MORX MAG7 WMKT SHRP STLF EPU NATI TED MISR MSPR "
            "KRE INDO IND CHII CPR CPR1 EPS SALE USTS TP1 TP2 FEDR FRAT 2Y USY USBY USYC YCPR EUYC DXYK FWD SSWP COP GCSG PM GCMP CMDT NQSU T1PC JINF PE BURY SOFR CYLD EDIR EDFT CDOM ALTS CBK1 CBK2 CBK3 USCB".split())
# of those, the ones that ask where rates go. A future or a bond is quoted as a price, and a price that falls is a rate that rises; amounts have no say.
RATES = set("2Y FEDR FRAT USY USBY FWD SSWP SOFR EDIR EDFT".split())
YIELDS = set()                                           # rate futures that are banked as the rate itself (4.15) and not as a price (95.85); filled each day from their level


def purposes():
    out = {}
    for line in (HERE / "purposes.tsv").read_text(encoding="utf-8").splitlines():
        if line and line[0] != "#":
            f = line.split("\t")
            out[f[0]] = {"v": f[1], "ask": f[2], "hi": f[3] if len(f) > 3 else "", "lo": f[4] if len(f) > 4 else ""}
    return out


def _r(*a):
    return [(f, re.compile(p, re.I)) for f, p in a]


BY_CODE = _r(
    ("FX", r"^(BET|TFEX|MSEI|RUS|CMCMARKETS):(USD|EURUSD|ED1)\w*!?$"), ("CRY", r"^BINANCEUS:"), ("GOV", r"^ECONOMICS:..FE$"), ("TRD", r"^ECONOMICS:..TR$"), ("IND", r"^(FRBNY|FRBP):GAC"),
    ("GRO", r"^FRED:(USAGFCF|SIPOVGINI)"), ("BNK", r"^FRED:BOGZ1FL663067003"), ("CRS", r"^FX:IBHY$|^SWB:UEF6$|^MUN:1OBG$"), ("SEC", r"^ICE:MLPFD"), ("EQU", r"^FX:USEQUITIES$|^ICEUS:NYFANG|^EUREX:TSLG|^SWB:FJ2F"),
    ("EQW", r"^ICEUS:M(MN|FS|ME)|^ICEEUR:Y2|^EUREX:TLSE|^GETTEX:|^TASE:|^SWB:JREM"),
    ("MET", r"^CAPITALCOM:(COPPER|GOLD|SILVER)$|^(COMEX|COMEX_MINI|MCX|LME|SGX|SHFE):\w*(HG|GC|SI|COPPER|GOLD|SILVER|ALUMIN|ZINC|NICKEL)"),
    ("STR", r"^FRED:(NFCI|ANFCI|STLFSI|KCFSI|USEPU|WLEMU|EMV|GEPU|EQTA)|^ECONOMICS:..(EPU|FSI)$"),
    ("POS", r"^COT|^FINRA:"), ("VAL", r"^(MULTPL|QUANDL):(?!.*(SALES|EARNINGS_|REAL_PRICE))|^FRED:WFRB"), ("GRO", r"^MULTPL:.*(SALES|EARNINGS)|^FRED:(MKTGNI|CNCF|IEABC|W207|W790|RKNA)|^ECONOMICS:..(GNP|GFCF)$"), ("EQU", r"^MULTPL:|^ICE:(ICEUS|NY2L|ICEFSN|IC2)|^FRED:(NDQ100|WILL5000)|(SPX500|US500|NDAQ100|NAS100|USA500|US30|USTECH|ESU20|:MRLS)|^(OSE:DJIA|BMFBOVESPA:ISP|SPARKS:)"),
    ("JOB", r"^FRED:(JTS|IHL|TLH|LMJV)|^ECONOMICS:..(JO|JQ|JQR|AWH)$"), ("HOU", r"^FRED:(TTLCON|TLRES|TLN|TLHWY|RRVR|RHVR|RHOR)|^ECONOMICS:..(CONSTS|NHSMM|PIND|COUT)$"), ("CON", r"^FRED:(REVOLSL|MVLOAS|SLOAS|TOTBUS|USAPFCE|AIRRPM)|^ECONOMICS:..(CSS|EOI|CAR)$"), ("IND", r"^FRED:TRUCK|^ECONOMICS:..(BOI|KFCOMPI|LMI\w*|PHFCAPEX)$"),
    ("INF", r"^FRED:STLPPM"), ("CB", r"^FRED:(WLODL|WLCFL|WUDSHO|WLDLCL|RESPP|WCPIL|WCTCL|WUPSHO|WLTLECL|WCSL|WAOAL|WCPCA|WLDACLC|DEMDEP|MDLM)"), ("BNK", r"^FRED:QBP"), ("COM", r"^NYMEX:|^ICEUS:OJ|^ICE:ICEUA|OATS$"),
    ("RAT", r"^ICEEUR:(I\d|US[WPO]|SF|SA3|SO3|EON|TWS|GBW|US3|EWM|EWE|EWW|EWS)|^FX:(FED30D|SONIA|EURIBOR|EURDLR|BOBL|SCHATZ)|^TMX:CRA|^OSE:JB|^CBOT:[BF]1U"), ("BND", r"^SIX:SB[RF]|^OMXNORDIC:OMRX"),
    ("EQW", r"^(OMX\w*|SIX|SZSE|TWSE|GPW|EUREX:FM|BSE|NSE|CSELK|CSEMA|DFM|ADX|ATHEX|BME|BMFBOVESPA|FTSEMYX|PSE|PSECZ|VIE|TADAWUL|RUS:(?!ED)|HOSE|HNX|IDX|CBOEEU|CSECY|TSX|ASX\w*|MSTAR|TPEX|TFEX:S|OSE:TOPIX|CAPITALCOM:EU50|JSE|BMV)\W?"), ("CRY", r"^(INTOTHEBLOCK|GLASSNODE|CRYPTOCAP|COINBASE|BINANCE|BITSTAMP|KRAKEN|BITFINEX|BYBIT|BITMEX|FTX|BNC|DEFILLAMA|VOLMEX|CRYPTO|KUCOIN|OKX|BITTREX|OSL):|(BTC|ETH)USD"),
    ("FX", r"^(FX|FX_IDC|SAXO|OANDA|FOREXCOM):[A-Z]{6}$|^TVC:(DXY|[A-Z]XY)$|^CME(_MINI)?:(6[A-Z]|M6[A-Z]|DX|MXP|JPY|RMB|MIR|BRL)\w*!|^ICEUS:(DX|SDX)"),
    ("CRS", r"^FRED:(BAML|BAA|AAA|DBAA|DAAA|HQM|SPASTT)"), ("VOL", r"^(TVC|CBOE):(VIX|MOVE|SKEW|VVIX|VXN|RVX|GVZ|OVX|EVZ|VX\w*|SRVX|SRVIX|COR\d\w*|PC\w*)$|^CBOE:VX"),
    ("BRD", r"^(INDEX|USI):"),
    ("RAT", r"^TVC:[A-Z]{2}\d\d(MY|Y)$|^(CBOT|CBOT_MINI):(ZN|ZB|ZF|ZT|UB|TN|10Y|30Y|2YY|5YY|YIT|ZQ)\w*!|^EUREX:FGB|^FRED:(DGS|DFF|FEDFUNDS|TB\d|DTB|GS\d|DFEDTAR|IORB|IOER|INTDSR|THREEFF|IR3T|IRLT|IRST)"),
    ("BND", r"^TVC:([A-Z]{2}\d\dM?|EUBUND)$"), ("VOL", r"^ICE:S?MOVE|^EUREX:FVS|^NASDAQ:VOLI$|(AMEX|CBOE):(UVXY|VXX|VIXY|VIXM|SVXY)$"), ("EQW", r"^FTSE:F\w*VCR"),
    ("CUR", r"^FRED:(T10Y|T5Y|T1Y|T3M|T30Y|THREEFYTP)"),
    ("FUN", r"^FRED:(SOFR|EFFR|OBFR|TGCR|BGCR|RPO|RRP|DCP|CPN|CPF|TED|USD\d+MTD|RIFSPP|WLRRAL|SWPT|LIOR)|^CME:(SR\d|GE|SED)"),
    ("CB", r"^FRED:(WALCL|WTREGEN|WRESBAL|WSHO|TREAST|TOTRES|M1|M2|WM|BOGMBASE|WCURCIR|RESBAL|ECBASSETS|JPNASSETS|WDTGAL|TREASURY|WRBWFR|MABMM|WLCFLL|H41)"),
    ("GRO", r"^ECONOMICS:[A-Z]{2}(GDP\w*|GGR|FYGDPG|LEI|CLI|MGDPYY|CAI)$"),
    ("INF", r"^ECONOMICS:[A-Z]{2}(IRYY|CIR|FI|IRMM|CPI|PPI|PPIYY|CPPI|IPRI|EP|HICP\w*|MISR|CPPIYY|GDPD|EXPI\w*|IMPI\w*|SCMIR|TMCPI|SPPYY|WPIYY|RPI\w*)$"),
    ("JOB", r"^ECONOMICS:[A-Z]{2}(UR|UP|EMP|EMR|NFP|JC|IJC|CJC|JV|WG|WAG|YUR|LTUR|LFPR|JOLTS|CLAIMS|EMC|ADP|JCUT|POP|AHE\w*|PROD|LC|PIN|PSP)$"),
    ("CON", r"^ECONOMICS:[A-Z]{2}(RS\w*|CCI|CSP|CS|MCCI|CCPT|PS|TVS|CARS|CR|HDG|HDI|DPI|RI)$"),
    ("IND", r"^ECONOMICS:[A-Z]{2}(IP\w*|MP\w*|NO\w*|FO\w*|CU|BCOI|PMI|SPMI|COMPPMI|CPMI|CIN|DGO\w*|INV|BI|PFMI|KFMI|ZESI|SC|CINV|CI|BNKR|CP|STP)$"),
    ("HOU", r"^ECONOMICS:[A-Z]{2}(HST|BP|EHS|NHS|HPI\w*|MR|MR30Y|PHS\w*|NAHB|HOU\w*|CO)$"),
    ("TRD", r"^ECONOMICS:[A-Z]{2}(BOT|EXP\w*|IMP\w*|CA|CAG|TOT|FDI|CF|TIC\w*|FSI|FBI|GRES|FER|CFER|TA)$"),
    ("GOV", r"^ECONOMICS:[A-Z]{2}(GDG|GBV|GBVL|GS|GSG|GR|GD|TGD|DR|CTR|STR|PITR|SSR\w*|TBAL|ED|EDTGDP|MIE|TI)$"), ("CB", r"^ECONOMICS:[A-Z]{2}(M0|M1|M2|M3|CBBS|TGA\w*|RRR|CRR)$"),
    ("RAT", r"^ECONOMICS:[A-Z]{2}(INTR|DIR|FFR|EFFR|LIR|BLR|PR|RR|DEPR)$"), ("FUN", r"^ECONOMICS:[A-Z]{2}(INBR|SOFR|RIBOR\w*|LIBOR\w*|OIAR|SR|ONR)$"), ("BNK", r"^ECONOMICS:[A-Z]{2}(LG|LPS|BBS|LTB|FL|LB|LTC)$"),
    ("IND", r"^ISM:|^FRED:(IP|TCU|MCUM|DGORDER|NEWORDER|AMTMNO|ISRATIO|INDPRO|NAPM)"))
BY_NAME = _r(
    ("STR", r"financial (conditions|stress)|policy uncertainty|geopolitical risk|systemic stress|\bciss\b"),
    ("CRS", r"high yield|junk|option-adjusted|corporate (plus|bond index|index)|credit (spread|default|risk)|fallen angel|ice bofa|leveraged loan|senior loan|(aaa|baa|corporate).*(yield|spread)|investment grade|convertible|floating rate"),
    ("BNK", r"delinquen|charge-?off|commercial bank|bank credit|loans? (and|at|to)|tightening standards|lending|deposits?, |demand for .*loan|banks?\b.*(tighten|index|etf|asset)|allowance for"),
    ("FUN", r"repurchase|\brepo\b|commercial paper|overnight|money market|libor|sofr|swap (line|spread)|liquidity swap|discount window|federal funds sold|interbank|collateral"),
    ("CB", r"federal reserve|reserve bank|central bank|\bm[0-3]\b|money (supply|stock)|monetary base|treasury general|reserves? of depository|reserve balances|quantitative"),
    ("VOL", r"volatil|\bvix\b|put.?call|skew|tail ?dex|tail risk|implied corr|buywrite|putwrite|move index"),
    ("BRD", r"advanc|declin|new (high|low)s?|above .*(average|day)|below .*average|sentiment|bullish|bearish|fear|breadth|\btrin\b|\btick\b"),
    ("INF", r"inflation|\bcpi\b|\bppi\b|consumer price|producer price|breakeven|deflator|pce price|misery"),
    ("HOU", r"hous|mortgage|home (price|build|construct)|building permit|real estate|\breit|rent\b|HOSSUP|homes? (sales|sold)"),
    ("JOB", r"unemploy|payroll|employ|jobless|claims|job opening|layoff|wage|earnings of|hours worked|labor force|work(er|ing)"),
    ("CON", r"consumer|retail|personal (consumption|income|saving)|restaurant|vehicle sales|car sales|auto sales|leisure|travel"),
    ("IND", r"manufactur|industrial prod|new orders|factory|pmi\b|purchasing manager|capacity util|inventor|durable|shipments|business (confidence|tendency|climate|activity)|capital goods|philadelphia fed|empire state|richmond|dallas fed|kansas city|chicago fed"),
    ("GRO", r"\bgdp\b|gross domestic|leading (index|indicator)|coincident|recession|economic (activity|index|growth)|corporate profit|expansion"),
    ("TRD", r"exports?\b|imports?\b|trade (balance|weighted)|current account|terms of trade|foreign (exchange reserve|invest|direct)|capital flows|gold reserves"),
    ("GOV", r"federal (debt|deficit|surplus)|government (debt|spending|budget|consumption)|public debt|credit rating|treasury (deposit|securities held)|interest payments"),
    ("CUR", r"minus .*(treasury|constant maturity|federal funds)|term premium|yield curve|(10|30|5|2).year.* minus"),
    ("RAT", r"treasury.*(yield|constant maturity|rate)|government bonds? yield|interest rate|discount rate|\byield\b|bund\b|federal funds|prime (loan )?rate|swap rate|futures.*(treasury|note)|sovereign yield"),
    ("BND", r"treasur|\bbonds?\b|fixed income|\btips\b|aggregate|municipal|securit(y|ies) index|\bdebt\b|duration|\bgilt|\bnotes?\b"),
    ("MET", r"\bgold\b|silver|platinum|palladium|copper|\bmetals?\b|miners?|mining|steel|lithium|uranium|aluminum|nickel|\bzinc\b|rare earth|iron ore"),
    ("COM", r"\boil\b|crude|natural gas|gasoline|energy|commodit|agricultur|corn|wheat|soybean|cotton|coffee|sugar|cocoa|lumber|freight|baltic dry|shipping|container|tanker|transport|fertili|food|pulp|paper\b"),
    ("CRY", r"bitcoin|ethereum|crypto|blockchain|\bcoin\b|token|defi"), ("FX", r"dollar index|currency|exchange rate|\byen\b|\bfx\b"),
    ("EQW", r"emerging|frontier|\bex.?us|world|global|international|china|japan|europe|stoxx|nikkei|hang seng|dax\b|ftse (100|developed|all-world|emerging)|india|korea|taiwan|brazil|mexico|germany|france|italy|spain|united kingdom|australia|canada|chile|turkey|africa|latin|asia|pacific|hong kong|singapore|saudi|dubai|vietnam|indonesia|thailand|philippine|malaysia|sweden|norway|denmark|finland|netherlands|belgium|switzerland|austria|ireland|poland|israel|qatar|kuwait|msci"),
    ("SEC", r"sector|technolog|semiconductor|health|biotech|pharma|financial|bank|insur|utilit|staples|discretionary|materials|industrials?|aerospace|defense|software|internet|communication|telecom|media|value|growth|momentum|quality|dividend|low vol|minimum vol|equal weight|small|mid.?cap|micro|beta|buyback|esg|robot|cloud|cyber"))
KIND_OF = {"Stock": "EQU", "Fund or ETF": "EQU", "Index": "EQU", "Futures": "COM", "Crypto": "CRY", "Bond or yield": "RAT", "Currency": "FX", "Commodity": "COM", "Closed-end fund": "BND"}
US = re.compile(r"^(NASDAQ|NYSE|AMEX|SP|SPCFD|DJ|DJCFD|CBOE|RUSSELL|CME|CME_MINI|OTC):")
FIGURES = {"FRED", "ECONOMICS", "MULTPL", "QUANDL", "ISM", "ECB", "FRBNY", "FRBP", "PINK", "TVC", "BVB"}
ECO = {"INF", "JOB", "CON", "IND", "GRO", "TRD", "GOV", "CB", "FUN", "CUR"}
WORLD = set("FTSE EURONEXT XETR LSE TSE HKEX SSE KRX SGX HSI TVC".split())
BAD_NAME = re.compile(r"\binverse\b|\bultra(pro)? ?short\b(?! ?-?(term|dur|matur|income|treas.*bond act))|\bshort\b(?![ -]*(term|dur|matur|income|treasury b|bond|govern|corp|muni))|\bbear(ish)?\b|\d+% short", re.I)
INVERSE = set("AMEX:SJB AMEX:TBF AMEX:TBT NASDAQ:SQQQ ICE:ICET20IN ICE:ICET7IN KRX:267450 AMEX:SH AMEX:SDS AMEX:SPXU AMEX:SPXS AMEX:TMV AMEX:TTT AMEX:PST".split())
RISKBOND = re.compile(r"high yield|junk|fallen angel|corporate|senior loan|leveraged loan|convertible|floating|investment grade|emerging", re.I)
NAMES = {}


def family(s, name="", kind=""):
    if G.is_expr(s):
        L = G.legs(G.parse(s))
        a, b = (family(x, NAMES.get(x, "")) for x in (L[0], L[-1]))
        if "/" not in s and len(L) == 2 and {a, b} <= {"RAT", "CUR"}:
            return "CUR"
        for f in ("STR", "CRS", "FUN"):
            if f in (a, b):
                return f
        return a if a != "OTH" else b
    for f, p in BY_CODE:
        if p.search(s):
            return f
    if s.split(":")[0] in ("SIX", "TSX", "TWSE", "SZSE", "ADX", "BMFBOVESPA") and re.search(r"bond|gold|silver|oil|treasur|corporate", name or "", re.I):
        s = "X:" + s
    if re.search(r"commodity index|MLCX", (name or "") + s, re.I):
        return "MET" if re.search("metal|gold|silver|copper", name or "", re.I) else "COM"
    listed = s.split(":")[0] not in FIGURES                       # an index, a fund or a stock is never a figure of the economy, whatever its name says
    for f, p in BY_NAME:
        if p.search(name or "") and not (listed and f in ECO):
            return f
    return KIND_OF.get(kind) or ("EQU" if US.match(s) else "EQW" if s.split(":")[0] in WORLD else "OTH")


def pair(s):
    m = re.match(r"^(?:FX|FX_IDC|SAXO|OANDA|FOREXCOM):([A-Z]{3})([A-Z]{3})$", s)
    return (m[1], m[2]) if m and not {m[1], m[2]} & {"XAU", "XAG", "AUG", "XPT", "XPD", "XCU", "XDR", "BTC", "ETH"} else None


def is_price(s, n):
    """A credit row that is a price or a total return, not a yield or a spread."""
    if re.search(r"yield to|effective yield|spread|percentile", n, re.I) or re.search(r"(EY|OAS|YTW)$", s):
        return False
    return "TRIV" in s or not re.match(r"^FRED:(BAA|AAA|DBAA|DAAA|HQM|BAML)", s)


def side(s, name, subject, fam=None):
    """+1: a rise in this row speaks for a rise in the subject; -1: against it; 0: the thing itself takes no side."""
    n, f = name or "", fam or family(s, name)
    if s == "KRX:USD1!":
        f = "FX"
    if G.is_expr(s):
        return _formula(G.parse(s), subject)
    fx, both = pair(s), s + " " + n
    has = lambda p, w=both: bool(re.search(p, w, re.I))
    if subject == "dxy":
        if s == "AMEX:UDN":
            return -1
        if fx:
            return 1 if fx[0] == "USD" else -1 if fx[1] == "USD" else 0
        if has(r"^TVC:DXY|dollar index|broad.*dollar|^ICEUS:S?DX"):
            return 1
        return -1 if re.match(r"^TVC:[A-Z]XY$|^CME(_MINI)?:(6|M6)", s) else 0
    if subject in ("eur", "jpy"):
        c = subject.upper()
        k = (1 if fx[0] == c else -1 if fx[1] == c else 0) if fx else 0
        return k if subject == "eur" else -k
    if subject in ("us2y", "us10y"):
        if s in INVERSE:
            return 1
        if s == "CBOE:IRX.P" or has(r"dividend|yield (cover|optim)|high.yield"):
            return 0
        if f == "RAT":
            return -1 if s not in YIELDS and re.match(r"^(CBOT|CBOT_MINI|EUREX|CME|OSE|ASX24|TMX|ICEEUR|HKEX|FX):(?!10Y|2YY|5YY|30Y)", s) else 1
        if f == "FUN" and re.match(r"^CME:(SR|GE|SED)|^ICEEUR|^HKEX", s):
            return 1 if s in YIELDS else -1
        return -1 if f == "BND" and not has("yield", n) else 0
    if subject == "cpi":
        return int(f == "INF")
    if subject == "gold":
        return int(f == "MET" and has(r"gold|silver|precious|miner|platinum", n))
    if subject == "oil":
        return int(f == "COM" and has(r"oil|crude|energy|gasoline|wti|brent", n))
    if subject == "credit":
        return {"STR": 1, "CRS": -1 if is_price(s, n) else 1, "VOL": 1, "EQU": -1, "EQW": -1, "SEC": -1}.get(f, 0)
    if subject not in GOOD:
        return 0
    if s in ("AMEX:UDN", "CRYPTOCAP:TOTALES.D", "CRYPTOCAP:TOTALDEFI.D"):          # the dollar's bear fund rises when it falls; a dominance is a share, no side
        return 1 if s == "AMEX:UDN" else 0
    if s == "FTSE:SLQSPS1X":
        return -1
    if (s in INVERSE or BAD_NAME.search(n)) and f in ("EQU", "EQW", "SEC", "BND", "CRY", "COM", "CRS"):
        return -1 if f != "BND" or RISKBOND.search(n) else 0
    if f == "STR":
        return -1
    if has(r"dollar (bull|index)|bullish dollar|USDU|AMEX:UUP") and not fx:
        return -1
    if f == "CRS":
        return 1 if is_price(s, n) else -1
    if f == "VOL":
        return 0 if has(r"buywrite|putwrite|covered call|low volatil|minimum volatil", n) else 1 if s.endswith("SVXY") or re.search(r"short vix|inverse vix", n, re.I) else -1
    if f == "FUN":
        return -1 if has(r"reverse repurchase|RRP|WLRRAL") and not has(r"\brate\b", n) else 1 if has(r"outstanding|volume", n) else 0
    if f == "CB" and subject in ("rec", "housing"):
        return 0                                             # central banks print into a slump: money says nothing about how the economy stands
    if f == "CB":
        return -1 if has(r"TGA|WTREGEN|WDTGAL|FRED:TREASURY|treasury general|reverse repurchase") else 0 if has(r"RRR|CRR|requirement|borrowing|FRED:BORROW") else 1
    if f == "BNK":
        return -1 if has(r"delinquen|charge|tighten|allowance|nonperform|LPS$") else 1
    if f == "FX":
        if fx:
            if "USD" in fx:
                return -1 if fx[0] == "USD" else 1
            return 1 if fx[1] in ("JPY", "CHF") else -1 if fx[0] in ("JPY", "CHF") else 0
        return -1 if has(r"TVC:(DXY|JXY|SXY)|dollar index|ICEUS:") else 1 if re.match(r"^TVC:[ABECZ]XY|^CME", s) else 0
    if f == "BRD":
        if has(r"high.?low|highs? minus|net new|HLUS", both):
            return 1
        return -1 if has(r"put|declin|new lows?|below|bearish|\blows?\b", n) else 1 if has(r"advanc|new highs?|above|bullish|up volume|sentiment", n) else 0
    if f == "JOB":
        return -1 if has(r"unemploy|jobless|claims|layoff|job cut|:..(UR|UP|YUR|LTUR|JC|IJC|CJC|JCUT)( |$)") else 1
    if f == "CON":
        return -1 if has(r"delinquen|debt|inventor", n) else 1
    if f == "IND":
        return -1 if has(r"inventor\w* (to|/)|ISRATIO|bankrupt|BNKR") else 0 if has(r"inventor", n) else 1
    if s.split(":")[0] not in FIGURES and f in ("HOU", "BNK", "CON", "IND", "JOB"):
        return 1                                             # a listed index or fund, whatever its trade
    if f == "HOU":
        return -1 if has(r"mortgage.*(rate|average|delinq)|MR30Y|:..MR |month\w*.? supply|MSACSR|vacan|foreclos") else 1
    if f == "GRO":
        return -1 if has(r"recession prob|recession ind|USREC|uncertain") else 1
    if f == "CRY" and has(r"(USDC|USDT|STABLE\.C|DAI|BTC)\.D$|dominance"):
        return 0 if "BTC" in s else -1                       # money hiding in dollar coins
    if f in ("EQU", "EQW", "SEC", "CRY"):
        return 0 if has(r"minimum vol|low vol|treasur|utilit|staples|t-bill|overnight|ultra.?short|short.?(term|maturity|duration)|price of|jobs to", n) else 1
    if f == "MET":
        return int(has(r"copper|steel|metals? (and|&) mining|iron", n))
    if f == "BND":
        return int(bool(RISKBOND.search(n)))
    return 0


def rate(s, rt, level):
    """For a list that asks where rates go: 1 when a rise of this row is a higher rate, -1 when it is a lower one, 0 when it is an amount.
    rt: read in points; level: its usual figure. A US rate taken off a foreign one rises when the difference falls."""
    if G.is_expr(s):
        e = G.parse(s)
        us = [(-1 if i and e[0] == "-" else 1) for i, x in enumerate(e[1:3]) if x[0] == "l" and re.search(r":US|FRED:", x[1])]
        if e[0] == "-" and e[1][0] == "n":
            return -1                                    # one less the rate
        if e[0] == "-" and len(us) == 2 and not re.search(r"!", e[1][1]):
            return 0                                     # one US rate less another is a spread, not a rate
        return us[-1] if e[0] == "-" and us else 1 if rt else 0
    if re.search(r"INDEX$|VOL$|FRED:(W[A-Z]{4}|RB..BIS|RRPONT[ST].D|\w+FFM?$)", s):
        return 0
    return -1 if not rt and level > 25 else 1


def _formula(e, subject):
    """A ratio or a difference takes a side when one part speaks for the subject and the other against it, or only one takes a side."""
    if e[0] == "l":
        return side(e[1], NAMES.get(e[1], ""), subject)
    if e[0] == "n":
        return 0
    if e[0] == "neg":
        return -_formula(e[1], subject)
    a, b = _formula(e[1], subject), _formula(e[2], subject)
    if e[0] == "-" and e[1][0] == e[2][0] == "l" and subject in GOOD:
        fa, fb = (family(x[1], NAMES.get(x[1], "")) for x in e[1:3])
        if fa == "CRS" and fb in ("RAT", "CRS"):
            return -1                                        # a company yield less a safe one is a credit spread
    if e[0] in "/-":
        b = -b
    return a if b == 0 else b if a == 0 else a if a == b else 0


def table(names, kinds=None):
    """The family of every row. The names stay at hand, so that a formula's parts are known by name too."""
    NAMES.clear()
    NAMES.update(names)
    return {s: family(s, n, (kinds or {}).get(s, "")) for s, n in names.items()}
