"""World yield curves, the lists: every yield with its sources (best first) and every line drawn from them.

A source name is "<place>:<series>": par (US Treasury par curve), fred, buba (Bundesbank zero curve), riks (Sweden's central
bank, which also keeps other countries' benchmark yields), bde (Bank of Spain's tables, monthly averages of daily closes for
thirty countries), oecd, imf, ecb, boe, mof, sc (Statistics Canada), boc, rba, snb, hk (Hong Kong Monetary Authority), sg, za
and tv (today's close from TradingView's public scanner, banked daily by the bond war room)."""

NAMES = {"US": "United States", "DE": "Germany", "FR": "France", "IT": "Italy", "ES": "Spain", "PT": "Portugal", "GR": "Greece", "IE": "Ireland", "NL": "Netherlands",
         "BE": "Belgium", "AT": "Austria", "FI": "Finland", "EA": "Euro area", "GB": "United Kingdom", "CH": "Switzerland", "SE": "Sweden", "NO": "Norway", "DK": "Denmark",
         "PL": "Poland", "CZ": "Czech Republic", "HU": "Hungary", "RO": "Romania", "JP": "Japan", "CA": "Canada", "AU": "Australia", "NZ": "New Zealand", "KR": "South Korea",
         "CN": "China", "IN": "India", "SG": "Singapore", "HK": "Hong Kong", "TW": "Taiwan", "IS": "Iceland", "TH": "Thailand", "MY": "Malaysia", "ID": "Indonesia", "IL": "Israel",
         "MX": "Mexico", "BR": "Brazil", "CL": "Chile", "CO": "Colombia", "ZA": "South Africa", "TR": "Turkey"}
ISO = {"US": "USA", "DE": "DEU", "FR": "FRA", "IT": "ITA", "ES": "ESP", "PT": "PRT", "GR": "GRC", "IE": "IRL", "NL": "NLD", "BE": "BEL", "AT": "AUT", "FI": "FIN", "EA": "EA20",
       "GB": "GBR", "CH": "CHE", "SE": "SWE", "NO": "NOR", "DK": "DNK", "PL": "POL", "CZ": "CZE", "HU": "HUN", "RO": "ROU", "JP": "JPN", "CA": "CAN", "AU": "AUS", "NZ": "NZL",
       "KR": "KOR", "CN": "CHN", "IN": "IND", "SG": "SGP", "HK": "HKG", "TW": "TWN", "IS": "ISL", "TH": "THA", "MY": "MYS", "ID": "IDN", "IL": "ISR", "MX": "MEX", "BR": "BRA", "CL": "CHL",
       "CO": "COL", "ZA": "ZAF", "TR": "TUR"}
PUBLISHER = {"par": "US Treasury", "fred": "FRED (US Treasury constant maturity)", "buba": "Deutsche Bundesbank", "riks": "Sveriges Riksbank", "bde": "Banco de España", "oecd": "OECD",
             "ecb": "European Central Bank", "boe": "Bank of England", "mof": "Japan Ministry of Finance", "sc": "Statistics Canada", "boc": "Bank of Canada", "rba": "Reserve Bank of Australia",
             "snb": "Swiss National Bank", "hk": "Hong Kong Monetary Authority", "sg": "Singapore Department of Statistics", "za": "South African Reserve Bank",
             "mofa": "Japan Ministry of Finance", "te": "Trading Economics (daily history kept in the warehouse)", "imf": "International Monetary Fund", "tv": "TradingView daily close",
             "twcb": "Central Bank of the Republic of China (Taiwan)", "twcl": "TradingView daily close", "isl": "Central Bank of Iceland"}

BDE3 = {"FR": "D_1NBBP303", "IT": "D_1NBBP309", "PT": "D_1NBBP316", "IE": "D_1NBBP305", "NL": "D_1NBBP310", "BE": "D_1NBBP307", "AT": "D_1NBBP315", "FI": "D_1NBBP314",
        "BR": "D_1NBBP3BRL", "DE": "D_1NBBP308"}
BDE10 = {"FR": "D_1NBBO303", "IT": "D_1NBBO309", "PT": "D_1NBBO316", "GR": "D_1NBBO349", "IE": "D_1NBBO305", "NL": "D_1NBBO310", "BE": "D_1NBBO307", "AT": "D_1NBBO315", "FI": "D_1NBBO314",
         "BR": "D_1NBBN3BRL", "CN": "D_1NBBN3CNY", "DE": "D_1NBBO308", "CH": "D_1NBBN306"}

Y = {                                                             # yield -> its sources, best first
    "US3M": ["par:3M", "fred:DGS3MO", "fred:DTB3"], "US1Y": ["par:1Y", "fred:DGS1"], "US2Y": ["par:2Y", "fred:DGS2"], "US5Y": ["par:5Y", "fred:DGS5"],
    "US10Y": ["par:10Y", "fred:DGS10"], "US30Y": ["par:30Y", "fred:DGS30"],
    # Germany: the zero curve for its own slope (every maturity from one curve), the benchmark bond against other countries
    "DE2Z": ["buba:D02", "buba:M02"], "DE10Z": ["buba:D10", "buba:M10"], "DE30Z": ["buba:D30", "buba:M30"],
    "DE10Y": ["riks:DEGVB10Y", "bde:" + BDE10["DE"], "oecd:DEU:IRLT", "tv:de-10y"], "DE3Y": ["bde:" + BDE3["DE"], "tv:de-3y"],
    "FR10Y": ["riks:FRGVB10Y", "bde:" + BDE10["FR"], "oecd:FRA:IRLT", "tv:fr-10y"], "NL10Y": ["riks:NLGVB10Y", "bde:" + BDE10["NL"], "oecd:NLD:IRLT", "tv:nl-10y"],
    "FI10Y": ["riks:FIGVB10Y", "bde:" + BDE10["FI"], "oecd:FIN:IRLT", "tv:fi-10y"], "DK10Y": ["riks:DKGVB10Y", "oecd:DNK:IRLT", "tv:dk-10y"], "NO10Y": ["riks:NOGVB10Y", "oecd:NOR:IRLT", "tv:no-10y"],
    "ES10Y": ["bde:D_G0B1F0ZP", "bde:D_1NBBO320", "oecd:ESP:IRLT", "tv:es-10y"], "ES3Y": ["bde:D_G0B1F0ZN", "bde:D_G2B1F0ZN", "tv:es-3y"],
    "SE2Y": ["riks:SEGVB2YC", "tv:se-2y"], "SE10Y": ["riks:SEGVB10YC", "oecd:SWE:IRLT", "tv:se-10y"],
    "GB2Y": ["boe:2"], "GB10Y": ["boe:10"], "GB25Y": ["boe:25"], "GB10B": ["riks:GBGVB10Y", "oecd:GBR:IRLT"],
    "CH2Y": ["snb:2", "tv:ch-2y"], "CH10Y": ["snb:10", "bde:" + BDE10["CH"], "oecd:CHE:IRLT", "tv:ch-10y"],
    "EA2Y": ["ecb:FM.M.U2.EUR.4F.BB.U2_2Y.YLD"], "EA10Y": ["ecb:FM.M.U2.EUR.4F.BB.U2_10Y.YLD"],
    "EAA2": ["ecb:YC.AAA.2"], "EAA10": ["ecb:YC.AAA.10"], "EAL10": ["ecb:YC.ALL.10"],
    "JP2Y": ["mof:2"], "JP10Y": ["mof:10", "oecd:JPN:IRLT"], "JP30Y": ["mof:30"],
    "CA2Y": ["boc:2", "sc:v80691322"], "CA10Y": ["boc:10", "sc:v80691326"], "CA30Y": ["boc:30", "sc:v80691327"],
    "AU2Y": ["rba:FCMYGBAG2D"], "AU10Y": ["rba:FCMYGBAG10D", "oecd:AUS:IRLT"], "NZ10Y": ["oecd:NZL:IRLT", "tv:nz-10y"],
    "SG2Y": ["sg:M700071.13", "tv:sg-2y"], "SG10Y": ["sg:M700071.15", "tv:sg-10y"], "HK2Y": ["hk:2y", "tv:hk-2y"], "HK3M": ["hk:91d", "tv:hk-3m"],
    "ZA10Y": ["za:CMJD004A", "oecd:ZAF:IRLT"], "IL10Y": ["oecd:ISR:IRLT", "tv:il-10y"], "CZ10Y": ["oecd:CZE:IRLT", "tv:cz-10y"], "HU10Y": ["oecd:HUN:IRLT", "tv:hu-10y"],
    "RO10Y": ["oecd:ROU:IRLT", "tv:ro-10y"], "CL10Y": ["oecd:CHL:IRLT", "tv:cl-10y"], "CO10Y": ["oecd:COL:IRLT", "tv:co-10y"],
    "KR10Y": ["oecd:KOR:IRLT", "imf:KOR", "tv:kr-10y"], "MX10Y": ["oecd:MEX:IRLT", "tv:mx-10y"], "PL10Y": ["oecd:POL:IRLT", "tv:pl-10y"], "IN10Y": ["oecd:IND:IRLT", "tv:in-10y"],
    "MY10Y": ["imf:MYS", "tv:my-10y"],
    "GR10Y": ["bde:" + BDE10["GR"], "oecd:GRC:IRLT", "ecb:IRS.M.GR.L.L40.CI.0000.EUR.N.Z", "tv:gr-10y"],
}
# the Bank of Spain's columns for Korea, Mexico, Poland and India stand 1 to 4 points away from the OECD's and the market's: not used
Y["CN10Y"] = ["oecd:CHN:IRLT", "bde:" + BDE10["CN"], "tv:cn-10y"]
for _c in ("IT", "PT", "IE", "BE", "AT", "BR"):
    Y[_c + "10Y"] = ["bde:" + BDE10[_c]] + ([] if _c == "BR" else ["oecd:%s:IRLT" % ISO[_c]]) + ["tv:%s-10y" % _c.lower()]
for _c in ("FR", "IT", "PT", "IE", "NL", "BE", "AT", "FI", "BR"):
    Y[_c + "3Y"] = ["bde:" + BDE3[_c], "tv:%s-3y" % _c.lower()]
BANK3 = ["DE", "FR", "IT", "ES", "PT", "GR", "IE", "NL", "BE", "AT", "FI", "GB", "CH", "SE", "NO", "DK", "PL", "CZ", "HU", "JP", "CA", "AU", "NZ", "KR", "CN", "IN", "IL", "ZA", "MX", "CL", "CO", "IS"]
for _c, _n in (("IT", "italy"),):
    Y[_c + "10Y"].insert(0, "te:" + _n)                           # daily since 1991, kept in the warehouse
# Taiwan: the central bank's monthly average of the 10-year (traded market) since December 1994, commercial paper of 1 to 3 months, the
# overnight rate; no free daily history of the 2-year exists, so its slope starts with our own daily closes of December 2026
Y["TW10Y"], Y["TWI3"], Y["TWON"], Y["TW2Y"] = ["twcb:EG43M01.20", "tv:tw-10y"], ["twcb:EG41M01.6"], ["twcb:EG37M01.1"], ["twcl:2"]
# Iceland: the central bank's own constant-maturity (par) yields of nominal Treasury bonds, every day since January 2020
ISLAND = {"1": "30144", "2": "30145", "3": "30165", "5": "30166", "7": "30148", "10": "30167"}
Y["IS2Y"], Y["IS10Y"] = ["isl:2"], ["isl:10", "oecd:ISL:IRLT"]
TAIWAN = (2, 5, 10, 20, 30)                                        # the maturities Taiwan's Treasury sells and the market quotes
for _c in BANK3:
    Y[_c + "I3"] = ["oecd:%s:IR3TIB" % ISO[_c]] + {"JP": ["bde:D_1NBAD317"], "CH": ["bde:D_1NBAD306"], "GB": ["boe:ois3"], "IN": ["bde:D_1NBAD3INR"]}.get(_c, [])
NIGHT = ["US", "EA", "GB", "JP", "CH", "CA", "AU", "NZ", "NO", "PL", "HU", "KR", "IN", "ID", "MX", "BR", "ZA", "TR"]
for _c in NIGHT:
    Y[_c + "ON"] = ["oecd:%s:IRSTCI" % ISO[_c]]

GROUPS = [["us", "United States"], ["bund", "Europe against Germany"], ["cross", "Between European countries"], ["carry", "Carry trade"], ["home", "Every country's own curve"], ["world", "The world as one"]]
FX = {"JPY": ("DEXJPUS", 1), "GBP": ("DEXUSUK", -1), "EUR": ("DEXUSEU", -1), "AUD": ("DEXUSAL", -1), "NZD": ("DEXUSNZ", -1), "CAD": ("DEXCAUS", 1), "CHF": ("DEXSZUS", 1), "MXN": ("DEXMXUS", 1),
      "BRL": ("DEXBZUS", 1), "ZAR": ("DEXSFUS", 1), "INR": ("DEXINUS", 1), "KRW": ("DEXKOUS", 1), "CNY": ("DEXCHUS", 1), "NOK": ("DEXNOUS", 1), "SEK": ("DEXSDUS", 1),
      "TWD": ("DEXTAUS", 1), "TRY": ("bis:TR", 1), "IDR": ("bis:ID", 1), "PLN": ("bis:PL", 1), "MYR": ("DEXMAUS", 1), "HUF": ("bis:HU", 1)}          # units for a dollar (1) or dollars for one (-1)
CCY = {"US": "USD", "EA": "EUR", "DE": "EUR", "GB": "GBP", "JP": "JPY", "CH": "CHF", "CA": "CAD", "AU": "AUD", "NZ": "NZD", "NO": "NOK", "SE": "SEK", "PL": "PLN", "HU": "HUF", "KR": "KRW", "TW": "TWD",
       "CN": "CNY", "IN": "INR", "MY": "MYR", "ID": "IDR", "MX": "MXN", "BR": "BRL", "ZA": "ZAR", "TR": "TRY"}
MONEY = {"USD": "US dollar", "EUR": "Euro", "GBP": "British pound", "JPY": "Japanese yen", "CHF": "Swiss franc", "CAD": "Canadian dollar", "AUD": "Australian dollar", "NZD": "New Zealand dollar", "NOK": "Norwegian krone",
         "SEK": "Swedish krona", "PLN": "Polish zloty", "HUF": "Hungarian forint", "KRW": "South Korean won", "TWD": "New Taiwan dollar", "CNY": "Chinese yuan", "INR": "Indian rupee", "MYR": "Malaysian ringgit", "IDR": "Indonesian rupiah",
         "MXN": "Mexican peso", "BRL": "Brazilian real", "ZAR": "South African rand", "TRY": "Turkish lira"}
LEAD = ["US2S10S", "US3M10Y", "BTPBUND", "OATBUND", "CUSJP10", "CUSJP2", "CUSDE10", "DE2S10S", "GB2S10S", "JP2S10S"]


def lines():
    """every line: id, name, short, group, legs, weights, and for a gap between countries which side is which"""
    out = []

    def add(i, g, name, short, legs, w=(1, -1), **more):
        out.append(dict({"id": i, "g": g, "n": name, "s": short, "legs": list(legs), "w": list(w)}, **more))

    us = "US Treasury "
    add("US2S10S", "us", us + "10-year minus 2-year", "US 10Y − 2Y", ("US10Y", "US2Y"), cc="US", kind="slope")
    add("US3M10Y", "us", us + "10-year minus 3-month", "US 10Y − 3M", ("US10Y", "US3M"), cc="US", kind="slope3m")
    add("US5S30S", "us", us + "30-year minus 5-year", "US 30Y − 5Y", ("US30Y", "US5Y"), cc="US", kind="long")
    add("US2S30S", "us", us + "30-year minus 2-year", "US 30Y − 2Y", ("US30Y", "US2Y"), cc="US", kind="long")
    add("US10S30S", "us", us + "30-year minus 10-year", "US 30Y − 10Y", ("US30Y", "US10Y"), cc="US", kind="long")
    add("US2S5S", "us", us + "5-year minus 2-year", "US 5Y − 2Y", ("US5Y", "US2Y"), cc="US", kind="belly")
    add("US3M2Y", "us", us + "2-year minus 3-month", "US 2Y − 3M", ("US2Y", "US3M"), cc="US", kind="front")
    add("USNTFS", "us", "US near-term forward spread: the 3-month rate priced 18 months ahead minus today's", "US near-term forward", ("US1Y", "US2Y", "US3M"), (0, 0, 0), cc="US", kind="front", make="forward")
    add("USFLY", "us", "US butterfly: twice the 5-year minus the 2-year and the 10-year", "US 2-5-10 butterfly", ("US5Y", "US2Y", "US10Y"), (2, -1, -1), cc="US", kind="fly")

    for c, i, nick in (("IT", "BTPBUND", "BTP − Bund"), ("FR", "OATBUND", "OAT − Bund"), ("ES", "BONOBUND", "Bono − Bund"), ("PT", "PTBUND", ""), ("GR", "GRBUND", ""), ("IE", "IEBUND", ""), ("BE", "BEBUND", ""),
                       ("AT", "ATBUND", ""), ("NL", "NLBUND", ""), ("FI", "FIBUND", ""), ("GB", "GILTBUND", "Gilt − Bund"), ("CH", "CHBUND", ""), ("SE", "SEBUND", ""), ("NO", "NOBUND", ""), ("DK", "DKBUND", ""),
                       ("PL", "PLBUND", ""), ("CZ", "CZBUND", ""), ("HU", "HUBUND", ""), ("RO", "ROBUND", "")):
        add(i, "bund", "%s minus Germany, 10-year" % NAMES[c], (nick or "%s − Germany" % NAMES[c]) + " 10Y", ("GB10B" if c == "GB" else c + "10Y", "DE10Y"), a=c, b="DE", kind="gap10")
    for c in ("IT", "ES", "FR", "PT", "IE", "BE"):
        add(c + "DE3", "bund", "%s minus Germany, 3-year" % NAMES[c], "%s − Germany 3Y" % NAMES[c], (c + "3Y", "DE3Y"), a=c, b="DE", kind="gap3")
    add("EASPLIT", "bund", "Euro area: all governments minus the AAA ones, 10-year", "Euro all − AAA 10Y", ("EAL10", "EAA10"), a="EA", kind="gap10")

    for a, b in (("IT", "ES"), ("IT", "FR"), ("ES", "FR"), ("ES", "PT"), ("IT", "PT"), ("GR", "IT"), ("FR", "NL"), ("FR", "BE"), ("GB", "FR"), ("NO", "SE")):
        add(a + b + "10", "cross", "%s minus %s, 10-year" % (NAMES[a], NAMES[b]), "%s − %s 10Y" % (NAMES[a], NAMES[b]), ("GB10B" if a == "GB" else a + "10Y", b + "10Y"), a=a, b=b, kind="gap10")

    for a, b in (("US", "JP"), ("US", "DE"), ("US", "GB"), ("US", "CH"), ("DE", "JP"), ("GB", "JP"), ("AU", "JP"), ("NZ", "JP"), ("CA", "JP"), ("AU", "US"), ("NZ", "US"), ("CA", "US"), ("MX", "US"), ("BR", "US"),
                 ("ZA", "US"), ("IN", "US"), ("CN", "US"), ("KR", "US"), ("MY", "US"), ("US", "TW")):
        add("C%s%s10" % (a, b), "carry", "%s minus %s, 10-year" % (NAMES[a], NAMES[b]), "%s − %s 10Y" % (NAMES[a], NAMES[b]), ("GB10B" if a == "GB" else a + "10Y", "GB10B" if b == "GB" else b + "10Y"), a=a, b=b, kind="gap10", fx=[a, b])
    for a, b in (("US", "JP"), ("US", "DE"), ("US", "GB"), ("US", "CH"), ("GB", "DE"), ("AU", "US"), ("CA", "US"), ("AU", "JP"), ("SE", "DE")):
        z = lambda c: "DE2Z" if c == "DE" else c + "2Y"
        add("C%s%s2" % (a, b), "carry", "%s minus %s, 2-year" % (NAMES[a], NAMES[b]), "%s − %s 2Y" % (NAMES[a], NAMES[b]), (z(a), z(b)), a=a, b=b, kind="gap2", fx=[a, b])
    add("CUSHK2", "carry", "United States minus Hong Kong, 2-year", "United States − Hong Kong 2Y", ("US2Y", "HK2Y"), a="US", b="HK", kind="gap2")
    for b, who in (("JP", ("US", "EA", "GB", "CH", "AU", "NZ", "CA", "NO", "MX", "BR", "ZA", "TR", "IN", "ID")), ("CH", ("US", "EA", "AU")), ("US", ("MX", "BR", "ZA", "TR", "IN", "ID", "KR")), ("EA", ("PL", "HU", "NO")), ("TW", ("US",))):
        for a in who:
            add("N%s%s" % (a, b), "carry", "%s minus %s, overnight rate" % (NAMES[a], NAMES[b]), "%s − %s overnight" % (NAMES[a], NAMES[b]), (a + "ON", b + "ON"), a=a, b=b, kind="gapon", fx=[a, b])

    for c in ("DE", "GB", "JP", "CA", "AU", "CH", "SE", "SG", "IS"):
        add(c + "2S10S", "home", "%s 10-year minus 2-year" % NAMES[c], "%s 10Y − 2Y" % NAMES[c], ("DE10Z", "DE2Z") if c == "DE" else (c + "10Y", c + "2Y"), cc=c, kind="slope")
    add("EA2S10S", "home", "Euro area 10-year minus 2-year", "Euro area 10Y − 2Y", ("EA10Y", "EA2Y"), cc="EA", kind="slope", swap=("EAA10", "EAA2"))
    for c in ("FR", "IT", "ES", "PT", "IE", "NL", "BE", "AT", "FI", "BR"):
        add(c + "3S10S", "home", "%s 10-year minus 3-year" % NAMES[c], "%s 10Y − 3Y" % NAMES[c], (c + "10Y", c + "3Y"), cc=c, kind="slope")
    add("TW2S10S", "home", "Taiwan 10-year minus 2-year", "Taiwan 10Y − 2Y", ("TW10Y", "TW2Y"), cc="TW", kind="slope")
    for c in BANK3 + ["TW"]:
        add(c + "3M10Y", "home", "%s 10-year minus 3-month" % NAMES[c], "%s 10Y − 3M" % NAMES[c], (c + "10Y", c + "I3"), cc=c, kind="slope3m")
    # Hong Kong's 10-year notes stopped in 2015 and its later government bond stands a quarter point away: the 2-year goes on every day
    add("HK3M2Y", "home", "Hong Kong 2-year minus 3-month", "Hong Kong 2Y − 3M", ("HK2Y", "HK3M"), cc="HK", kind="front")
    for c, legs, t in (("DE", ("DE30Z", "DE10Z"), "30"), ("JP", ("JP30Y", "JP10Y"), "30"), ("CA", ("CA30Y", "CA10Y"), "30"), ("GB", ("GB25Y", "GB10Y"), "25")):
        add(c + "10S30S", "home", "%s %s-year minus 10-year" % (NAMES[c], t), "%s %sY − 10Y" % (NAMES[c], t), legs, cc=c, kind="long")
    add("WINV", "world", "Share of countries whose 10-year yield is below their 3-month rate", "World: curves upside down", (), kind="share", unit="%")
    add("WSLOPE", "world", "The middle country's 10-year minus 3-month", "World: middle curve 10Y − 3M", (), kind="middle")
    add("WPERI", "world", "Italy, Spain, Portugal and Greece against Germany, average 10-year gap", "Southern Europe − Germany 10Y", ("IT10Y", "ES10Y", "PT10Y", "GR10Y", "DE10Y"), (0.25, 0.25, 0.25, 0.25, -1), kind="gap10")
    return out
