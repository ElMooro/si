"""wi_things - what a person can type into Ways in, and how each fund's share of it is counted. Pure data.

T(id, name, asset class, aliases, keys, bm, long, **more)
  keys   exposures that add up to the thing (wi_build gives every fund an {exposure: percent of assets} table):
           r:CCC            bonds with that credit rating
           np:<kind>        a kind of security counted in the fund's own list (loan, clo, pref, conv, muni, tips, mbs, ust:20+ ...)
           sec: / ind:      shares of companies in that sector / industry
           ctry:XX          shares and bonds of that country
           th:<id>          shares of the companies that the theme's own funds hold
           ov:<FUND>        overlap with that reference fund, line by line
           m:<id>           the fund's stated single purpose (a gold trust, a bitcoin trust, a VIX note)
  bm     the fund (or index) whose weekly moves stand for the thing
  long   price series back to the 1990s that stand for it before bm existed: "ice:<row>" = ICE BofA total return index, "pink:<name>" =
         World Bank monthly average price (shown on the chart, left out of the tests: an average is not a price anyone could trade at),
         anything else an FMP symbol (old mutual funds count: their returns include fees)
  need   only funds that match this are looked at: {"cls","cat","focus","re","nre"}
  lev    words that find the 2x, 3x and inverse funds of the thing by name
  pre    the pick must match this name pattern (a region fund, not one country); pnre: must not
  note   what makes the thing different to own, in one line
"""

EM = "CN IN TW KR BR MX ZA ID TH MY PH PL TR CL CO PE HU CZ GR EG QA AE SA KW AR PK".split()
FRONTIER = "VN BD LK KE NG MA RO SI HR KZ JO OM BH TN EE LT LV IS MU SN CI TT PA CR DO GT JM GH ZM RS UA GE UZ".split()
EUROPE = "GB FR DE CH NL SE DK ES IT FI NO BE IE AT PT GR PL LU".split()
EUROZONE = "FR DE NL ES IT FI BE IE AT PT GR LU".split()
LATAM = "BR MX CL CO PE AR".split()
ASIA_XJ = "CN IN TW KR HK SG ID TH MY PH VN".split()
AFRICA = "ZA NG EG KE MA GH TN".split()
MIDEAST = "SA AE QA KW IL BH OM JO EG TR".split()
DEVXUS = "JP GB FR DE CH NL SE DK ES IT FI NO BE IE AT PT AU NZ HK SG IL CA LU KR PL".split()


def T(id_, name, cls, aliases, keys, bm, long=(), **kw):
    d = {"id": id_, "name": name, "cls": cls, "aliases": [a.strip() for a in aliases.split("|") if a.strip()],
         "keys": keys if isinstance(keys, list) else keys.split(), "bm": bm,
         "long": list(long) if isinstance(long, (list, tuple)) else long.split()}
    d.update(kw)
    return d


def c(codes):
    return ["ctry:" + x for x in codes]


BONDS = "Bonds"
STK = "Stocks"
SEC = "Sectors and industries"
THM = "Themes"
CTY = "Countries and regions"
COM = "Commodities"
FX = "Currencies"
CRY = "Crypto"
VOL = "Volatility"
STR = "Strategies"
INC = "Income"

HY_NEED = {"cls": "Fixed Income"}
THINGS = [
    # ------------------------------------------------------------------------------------------------ bonds by rating
    T("ccc", "CCC-rated junk bonds", BONDS, "CCC|CCC bonds|CCC and lower|triple C|Caa|Caa bonds|distressed bonds|distressed debt|junkiest bonds|lowest rated bonds|CCC rated", "r:CCC", "XCCC",
      ["ice:CCC & Lower US High Yield", "XCCC"], lev="High Yield", up="hy",
      note="Bonds of companies the rating agencies see as close to not paying: very high interest, and many of them do fail to pay in a bad year."),
    T("b", "B-rated junk bonds", BONDS, "B rated|single B|B bonds", "r:B", "XB", ["ice:Single-B US High Yield", "XB"], lev="High Yield", up="hy"),
    T("bb", "BB-rated junk bonds", BONDS, "BB|BB rated|double B|BB bonds|crossover bonds", "r:BB", "HYBB", ["ice:BB US High Yield", "HYBB"], lev="High Yield", up="hy"),
    T("bbb", "BBB-rated company bonds", BONDS, "BBB|BBB rated|triple B|Baa|lowest investment grade", "r:BBB", "LQDB", ["ice:BBB US Corporate", "LQDB"], need={"cls": "Fixed Income", "nre": r"CLO|Loan"}, up="ig"),
    T("aclo", "AAA-rated loan pools (CLO)", BONDS, "AAA|AAA CLO|triple A|AAA rated|AAA bonds", "np:clo", "JAAA", ["JAAA"], need={"re": r"AAA"}, up="clo",
      note="The top slice of pools of company loans. It floats with short rates, so its price moves little when rates change."),
    T("hy", "High-yield (junk) bonds", BONDS, "high yield|high yield bonds|junk|junk bonds|HY|sub investment grade|speculative grade", "r:BB r:B r:CCC", "HYG",
      ["ice:US High Yield", "HYG"], lev="High Yield"),
    T("ig", "Investment-grade company bonds", BONDS, "investment grade|IG|corporate bonds|company bonds|credit", "np:corp", "LQD", ["ice:US Corporate", "LQD"],
      need={"cat": "Corporate", "focus": "Investment Grade"}, lev="Investment Grade|Corporate Bond"),
    T("igshort", "Short-term company bonds (1-5 years)", BONDS, "short term corporate|short corporate bonds|1-5 year corporate", "np:corp", "VCSH", ["ice:1-3 Year US Corporate", "VCSH"],
      need={"cat": "Corporate", "focus": "Investment Grade", "re": r"Short|1-3|1-5|0-5|0-3"}),
    T("iglong", "Long-term company bonds", BONDS, "long term corporate|long corporate bonds", "np:corp", "VCLT", ["ice:15+ Year US Corporate", "VCLT"],
      need={"cat": "Corporate", "focus": "Investment Grade", "re": r"Long|10\+|20\+|15\+"}),
    T("fallen", "Fallen angels (bonds that lost investment grade)", BONDS, "fallen angel|fallen angels", "r:BB r:B r:CCC", "ANGL", ["ANGL"], need={"re": r"Fallen Angel"}),
    T("loans", "Bank loans to junk-rated companies", BONDS, "senior loans|leveraged loans|bank loans|floating rate loans|loans", "np:loan", "BKLN", ["FFRHX", "BKLN"], lev="Senior Loan",
      note="Interest floats with short rates, so these gain when rates rise and lose when companies fail."),
    T("clo", "Loan pools (CLOs)", BONDS, "CLO|collateralized loan obligation|CLOs|CLO BBB|CLO mezzanine", "np:clo", "JAAA", ["JAAA"]),
    T("pref", "Preferred shares", INC, "preferreds|preferred stock|preferred shares|preferred securities", "np:pref", "PFF", ["PFF"], lev="Preferred"),
    T("conv", "Convertible bonds", BONDS, "convertibles|convertible bonds|converts", "np:conv", "CWB", ["FCVSX", "CWB"]),
    T("muni", "Municipal bonds (tax-free)", BONDS, "muni|munis|municipal bonds|tax free bonds|tax exempt", "np:muni", "MUB", ["VWITX", "MUB"]),
    T("munihy", "High-yield municipal bonds", BONDS, "high yield muni|junk munis|high yield municipal", "np:muni", "HYD", ["HYD"], need={"re": r"High.?Yield|High.?Income|Opportunit"}),
    T("bills", "Treasury bills and cash", BONDS, "t-bills|tbills|bills|cash|money market|treasury bills|cash fund|ultra short treasury", "np:ust:0-1", "SGOV", ["BIL", "SGOV"]),
    T("ust13", "Treasuries, 1-3 years", BONDS, "short treasuries|2 year treasury|2 year|short term treasury", "np:ust:1-3", "SHY", ["VFISX", "SHY"], lev=r"1-3 Year|2.?Year"),
    T("ust37", "Treasuries, 3-7 years", BONDS, "5 year treasury|5 year|intermediate treasury", "np:ust:3-7", "IEI", ["VFITX", "IEI"], lev=r"5.?Year"),
    T("ust710", "Treasuries, 7-10 years", BONDS, "10 year|10 year treasury|US10Y|treasury notes", "np:ust:7-10", "IEF", ["VFITX", "IEF"], lev=r"7-10 Year|10.?Year"),
    T("ust20", "Long-term Treasuries, 20 years and more", BONDS, "long bond|30 year treasury|20 year treasury|long treasuries|US30Y|duration|TLT", "np:ust:20+", "TLT", ["VUSTX", "TLT"],
      need={"nre": r"Zero|STRIPS|Extended Duration|25\+"}, lev=r"20\+ Year|20 Year|30.?Year|Treasury"),
    T("strips", "Zero-coupon Treasuries (move most when rates fall)", BONDS, "zero coupon|STRIPS|extended duration|zeros", "np:ust:20+", "EDV", ["EDV"], need={"re": r"Zero|STRIPS|Extended Duration|25\+"}),
    T("tips", "Inflation-protected Treasuries", BONDS, "TIPS|inflation protected|real yield|inflation bonds|inflation linked", "np:tips", "TIP", ["VIPSX", "TIP"], lev="TIPS|Inflation"),
    T("mbs", "Government mortgage bonds", BONDS, "MBS|mortgage bonds|mortgage backed|agency MBS|Ginnie Mae|GNMA", "np:mbs", "MBB", ["VFIIX", "MBB"]),
    T("abs", "Asset-backed and private mortgage bonds", BONDS, "ABS|asset backed|securitized|CMBS|non-agency", "np:abs np:pmbs", "JSI", []),
    T("float", "Floating-rate company notes", BONDS, "floating rate notes|FRN|floaters", "np:corp", "FLOT", ["FLOT"], need={"cls": "Fixed Income", "re": r"Float|Variable Rate"}),
    T("agg", "The whole US bond market", BONDS, "bonds|bond market|aggregate bonds|total bond market|bond", "ov:BND", "BND", ["VBMFX", "BND"], need={"cls": "Fixed Income"}, lev="Core US Aggregate|Aggregate Bond"),
    T("emusd", "Emerging-market bonds in dollars", BONDS, "EM bonds|emerging market bonds|emerging debt|EMB|EM debt", "np:embond", "EMB", ["FNMIX", "EMB"], need={"nre": r"Local|Currency"}, lev="Emerging Markets Bond"),
    T("emlocal", "Emerging-market bonds in local money", BONDS, "local currency bonds|EM local|local bonds", "np:embond", "EMLC", ["EMLC"], need={"re": r"Local|Currency"}),
    T("intlbond", "Bonds from outside the US", BONDS, "international bonds|foreign bonds|global bonds|world bonds", "np:dmbond np:embond", "BNDX", ["BNDX"], need={"cls": "Fixed Income"}, pre=r"International|Global|World|ex.?U", pnre=r"Emerging"),
    T("catbond", "Catastrophe bonds (hurricane and quake insurance)", BONDS, "cat bonds|catastrophe bonds|insurance linked|ILS", "m:catbond", "ILS", ["ILS"]),
    T("bdc", "Private lenders you can buy (BDCs)", INC, "BDC|business development companies|private credit|private debt|direct lending", "th:bdc", "BIZD", ["BIZD"], seeds=["BIZD", "PBDC"],
      note="Listed companies that lend to mid-size firms, mostly junk quality, with borrowed money on top."),
    # ------------------------------------------------------------------------------------------------ US stocks
    T("sp500", "S&P 500", STK, "S&P 500|SPX|SPY|S&P|sp500|us stocks|stock market|large caps", "ov:SPY", "SPY", ["VFINX", "SPY"], lev=r"S&P 500|S&P500|Large.?Cap"),
    T("ndx", "Nasdaq 100", STK, "nasdaq|nasdaq 100|NDX|QQQ|big tech", "ov:QQQ", "QQQ", ["^NDX", "QQQ"], lev=r"QQQ|Nasdaq.?100|Innovation 100"),
    T("dow", "Dow Jones 30", STK, "dow|dow jones|DJIA|DJI", "ov:DIA", "DIA", ["^DJI", "DIA"], lev=r"Dow ?30|Dow Jones"),
    T("total", "The whole US stock market", STK, "total market|total stock market|all us stocks|VTI", "ov:VTI", "VTI", ["VTSMX", "VTI"]),
    T("equal", "S&P 500, every company the same size", STK, "equal weight|equal weighted|RSP", "ov:RSP", "RSP", ["RSP"]),
    T("mid", "Mid-size US companies", STK, "mid cap|midcap|mid caps|S&P 400", "ov:IJH", "IJH", ["^MID", "IJH"], lev=r"Mid.?Cap"),
    T("small", "Small US companies", STK, "small cap|small caps|russell 2000|RUT|IWM|smallcap", "ov:IWM", "IWM", ["NAESX", "IWM"], lev=r"Russell ?2000|Small.?Cap"),
    T("micro", "Tiny US companies (micro caps)", STK, "micro cap|microcap|micro caps", "ov:IWC", "IWC", ["IWC"], lev="Micro"),
    T("growth", "US growth stocks", STK, "growth|growth stocks|large growth", "ov:VUG", "VUG", ["^RLG", "IWF", "VUG"], need={"cls": "Equity", "re": r"Growth"}),
    T("value", "US value stocks", STK, "value|value stocks|cheap stocks|large value", "ov:VTV", "VTV", ["IWD", "VTV"], need={"cls": "Equity", "re": r"Value"}),
    T("smallvalue", "Small, cheap US companies", STK, "small cap value|small value", "ov:VBR", "VBR", ["IWN", "VBR"], need={"cls": "Equity", "re": r"Small.*Value|Value.*Small"}),
    T("quality", "High-quality US companies", STK, "quality|quality stocks|moat", "m:quality", "QUAL", ["QUAL"]),
    T("momentum", "US stocks with the strongest trend", STK, "momentum|momentum stocks|winners", "m:momentum", "MTUM", ["MTUM"]),
    T("lowvol", "Calm US stocks (low volatility)", STK, "low volatility|low vol|min vol|defensive stocks", "m:lowvol", "USMV", ["USMV"]),
    T("highbeta", "Stocks that swing most (high beta)", STK, "high beta|high beta stocks", "m:highbeta", "SPHB", ["SPHB"], lev="High Beta"),
    T("ipo", "Newly listed companies (IPOs)", STK, "ipo|ipos|new listings|recent ipo", "ov:IPO", "IPO", ["IPO"], need={"re": r"IPO|New Issue"}),
    T("dividend", "High-dividend US stocks", INC, "dividend|dividends|high dividend|dividend stocks|income stocks|SCHD", "m:dividend", "VYM", ["VYM"]),
    T("divgrow", "Companies that raise dividends every year", INC, "dividend growth|dividend aristocrats|aristocrats|dividend growers", "m:divgrow", "VIG", ["VIG"]),
    T("covered", "Stocks with call options sold for income", INC, "covered call|covered calls|option income|buy write|JEPI|premium income", "m:covered", "JEPI", ["^BXM", "PBP", "JEPI"], allowopt=True,
      note="Pays a lot now, gives up much of the gain in a strong market and still takes most of the fall."),
    T("buffer", "Stocks with a floor under losses (buffer funds)", STR, "buffer|buffered|defined outcome|downside protection|floor", "m:buffer", "BUFR", ["BUFR"], allowopt=True),
    # ------------------------------------------------------------------------------------------------ sectors, industries
    T("tech", "Technology stocks", SEC, "technology|tech|tech stocks|XLK", "sec:Technology", "XLK", ["FSPTX", "XLK"], lev=r"Technology", up="sp500"),
    T("commsvc", "Communication and media stocks", SEC, "communication services|media|communications|XLC", "sec:Communication_Services", "XLC", ["XLC"], lev=r"Communication"),
    T("discretionary", "Consumer spending stocks", SEC, "consumer discretionary|consumer cyclical|XLY", "sec:Consumer_Cyclical", "XLY", ["XLY"], lev=r"Consumer Discretionary"),
    T("staples", "Everyday-goods stocks (staples)", SEC, "consumer staples|staples|defensive|XLP", "sec:Consumer_Defensive", "XLP", ["FDFAX", "XLP"], lev=r"Consumer Staples"),
    T("financials", "Financial stocks", SEC, "financials|financial stocks|finance|XLF", "sec:Financial_Services", "XLF", ["FIDSX", "XLF"], lev=r"Financial"),
    T("health", "Health care stocks", SEC, "health care|healthcare|health|XLV", "sec:Healthcare", "XLV", ["VGHCX", "XLV"], lev=r"Health.?Care"),
    T("industrials", "Industrial stocks", SEC, "industrials|industrial stocks|XLI", "sec:Industrials", "XLI", ["XLI"], lev=r"Industrial"),
    T("energy", "Energy stocks", SEC, "energy|energy stocks|oil stocks|XLE", "sec:Energy", "XLE", ["VGENX", "XLE"], lev=r"Energy"),
    T("materials", "Materials stocks", SEC, "materials|basic materials|XLB", "sec:Basic_Materials", "XLB", ["FSDPX", "XLB"], lev=r"Materials"),
    T("utilities", "Utilities", SEC, "utilities|utility stocks|power companies|XLU", "sec:Utilities", "XLU", ["FSUTX", "XLU"], lev=r"Utilities"),
    T("reits", "Real estate companies (REITs)", SEC, "real estate|REIT|REITs|property|XLRE|VNQ", "sec:Real_Estate", "VNQ", ["FRESX", "VNQ"], lev=r"Real Estate"),
    T("semis", "Chip makers (semiconductors)", SEC, "semiconductors|chips|semis|chip stocks|SMH|SOXX", "ind:Semiconductors", "SMH", ["FSELX", "SMH"], lev=r"Semiconductor", up="tech"),
    T("software", "Software companies", SEC, "software|software stocks|SaaS|IGV", "ind:Software_-_Application ind:Software_-_Infrastructure ind:Software_-_Services", "IGV", ["FSCSX", "IGV"], up="tech", lev="Software"),
    T("biotech", "Biotech", SEC, "biotech|biotechnology|XBI|IBB|gene therapy|genomics", "ind:Biotechnology", "XBI", ["FBIOX", "XBI"], lev=r"Biotech", up="health"),
    T("pharma", "Drug makers", SEC, "pharma|pharmaceuticals|drug stocks|big pharma|weight loss drugs|GLP-1|obesity drugs",
      "ind:Drug_Manufacturers_-_General ind:Drug_Manufacturers_-_Specialty_&_Generic ind:Medical_-_Pharmaceuticals", "PPH", ["PPH"], up="health", lev="Pharma"),
    T("medtech", "Medical devices", SEC, "medical devices|medtech|IHI", "ind:Medical_-_Devices ind:Medical_-_Instruments_&_Supplies", "IHI", ["IHI"], up="health", lev="Medical"),
    T("banks", "Banks", SEC, "banks|bank stocks|KBWB|big banks", "ind:Banks_-_Diversified ind:Banks_-_Regional ind:Banks", "KBWB", ["FSRBX", "KBWB"], up="financials", lev=r"Bank"),
    T("regbanks", "Regional banks", SEC, "regional banks|KRE|small banks", "ind:Banks_-_Regional", "KRE", ["FSRBX", "KRE"], up="financials", lev=r"Regional Bank"),
    T("insurance", "Insurers", SEC, "insurance|insurers|insurance stocks|KIE",
      "ind:Insurance_-_Property_&_Casualty ind:Insurance_-_Life ind:Insurance_-_Diversified ind:Insurance_-_Brokers ind:Insurance_-_Reinsurance ind:Insurance_-_Specialty", "KIE", ["FSPCX", "KIE"], up="financials"),
    T("brokers", "Brokers, exchanges and investment banks", SEC, "brokers|exchanges|capital markets|investment banks|stock brokers", "ind:Financial_-_Capital_Markets ind:Financial_-_Data_&_Stock_Exchanges ind:Investment_-_Banking_&_Investment_Services ind:Asset_Management",
      "KCE", ["FSLBX", "KCE"], up="financials"),
    T("defense", "Defense and aerospace", SEC, "defense|defence|aerospace|weapons|military|ITA", "ind:Aerospace_&_Defense", "ITA", ["FSDAX", "ITA"], up="industrials", lev=r"Aerospace|Defense"),
    T("homebuilders", "Home builders", SEC, "homebuilders|home builders|housing|housing stocks|ITB|XHB", "ind:Residential_Construction", "ITB", ["FSHOX", "ITB"], lev=r"Homebuilder"),
    T("retail", "Retailers", SEC, "retail|retailers|stores|XRT", "ind:Specialty_Retail ind:Apparel_-_Retail ind:Discount_Stores ind:Department_Stores ind:Grocery_Stores ind:Home_Improvement ind:Auto_-_Dealerships", "XRT", ["FSRPX", "XRT"], lev=r"Retail"),
    T("airlines", "Airlines", SEC, "airlines|airline stocks|JETS|air travel", "ind:Airlines,_Airports_&_Air_Services", "JETS", ["JETS"], lev="Airline"),
    T("shipping", "Shipping companies", SEC, "shipping|tankers|dry bulk|container ships|BOAT", "ind:Marine_Shipping", "BOAT", ["SEA", "BOAT"]),
    T("rail", "Railroads and trucking", SEC, "railroads|rails|trucking|transport|transportation|IYT|freight", "ind:Railroads ind:Trucking ind:Integrated_Freight_&_Logistics", "IYT", ["FSRFX", "IYT"], lev="Transportation"),
    T("oilprod", "Oil and gas producers", SEC, "oil producers|exploration and production|E&P|XOP|shale", "ind:Oil_&_Gas_Exploration_&_Production", "XOP", ["XOP"], up="energy", lev=r"Oil & Gas Exp|S&P Oil"),
    T("oilserv", "Oil service and drilling companies", SEC, "oil services|oilfield services|drillers|OIH", "ind:Oil_&_Gas_Equipment_&_Services ind:Oil_&_Gas_Drilling", "OIH", ["OIH"], up="energy", lev="Oil.*Serv"),
    T("mlp", "Pipelines (midstream and MLPs)", INC, "MLP|MLPs|pipelines|midstream|AMLP", "ind:Oil_&_Gas_Midstream", "AMLP", ["FNARX", "AMLP"], up="energy", lev="MLP",
      note="Some of these funds pay company tax inside the fund or hold partnerships that send a K-1 form. The funds that hold under a quarter in partnerships avoid both."),
    T("goldminers", "Gold miners", SEC, "gold miners|gold stocks|gold mining|GDX", "ind:Gold", "GDX", ["FSAGX", "GDX"], lev=r"Gold Miner|Junior Gold", up="gold"),
    T("silverminers", "Silver miners", SEC, "silver miners|silver stocks|SIL", "th:silver", "SIL", ["SIL"], up="silver", pnre=r"Trust|Physical"),
    T("copperminers", "Copper miners", SEC, "copper miners|copper stocks|COPX", "ind:Copper", "COPX", ["COPX"], up="copper"),
    T("steel", "Steel makers", SEC, "steel|steel stocks|SLX", "ind:Steel", "SLX", ["SLX"]),
    T("chemicals", "Chemical makers", SEC, "chemicals|chemical stocks", "ind:Chemicals_-_Specialty ind:Chemicals", "XLB", ["FSCHX"]),
    T("farm", "Farming, fertilizer and tractors", SEC, "agribusiness|farm stocks|fertilizer|food producers|MOO", "th:farm", "MOO", ["MOO"], seeds=["MOO", "VEGI"]),
    T("timber", "Timber and forest companies", SEC, "timber|lumber|forestry|wood|paper", "ind:Paper,_Lumber_&_Forest_Products ind:REIT_-_Specialty", "WOOD", ["WOOD"], need={"re": r"Timber|Forest|Wood|Lumber"}),
    T("water", "Water companies", THM, "water|water stocks|clean water|PHO", "th:water", "PHO", ["PHO"]),
    T("telecom", "Phone and cable companies", SEC, "telecom|telecommunications|phone companies|IYZ", "ind:Telecommunications_Services", "IYZ", ["FSTCX", "IYZ"]),
    T("casinos", "Casinos and gambling", SEC, "casinos|gambling|sports betting|betting stocks|BETZ|BJK", "ind:Gambling,_Resorts_&_Casinos", "BJK", ["BJK"]),
    T("mreits", "Mortgage lenders (mortgage REITs)", INC, "mortgage REITs|mREIT|mortgage reit|REM", "ind:REIT_-_Mortgage", "REM", ["REM"], lev="Mortgage REIT", up="reits"),
    T("datacenterreits", "Data centers and cell towers", SEC, "data centers|data center|cell towers|digital infrastructure|SRVR", "th:datacenter", "SRVR", ["SRVR"], up="reits"),
    T("residential", "Apartments and rental homes", SEC, "apartments|residential reits|rental homes|housing reits", "ind:REIT_-_Residential", "REZ", ["REZ"], up="reits"),
    T("office", "Office buildings", SEC, "office reits|offices|office buildings", "ind:REIT_-_Office", "DESK", ["DESK"], up="reits"),
    T("coal", "Coal companies", SEC, "coal|coal stocks|COAL", "ind:Coal", "COAL", ["COAL"]),
    T("tobacco", "Tobacco", SEC, "tobacco|cigarettes|tobacco stocks", "ind:Tobacco", "PM", ["PM"]),
    # ------------------------------------------------------------------------------------------------ themes
    T("ai", "Artificial intelligence", THM, "AI|artificial intelligence|machine learning|AI stocks", "th:ai", "AIQ", ["AIQ"], lev=r"\bAI\b|Artificial Int", pnre=r"AI[- ](Enhanced|Powered|Driven|Managed|Select|Assisted|Augmented)|Powered by AI|(Equity|Bond|Income) ETF$|Premium"),
    T("cyber", "Cybersecurity", THM, "cybersecurity|cyber|cyber security|CIBR|HACK", "th:cyber", "CIBR", ["CIBR"], lev="Cyber"),
    T("cloud", "Cloud computing", THM, "cloud|cloud computing|SKYY", "th:cloud", "SKYY", ["SKYY"], seeds=["SKYY", "WCLD", "CLOU"], lev="Cloud"),
    T("robotics", "Robots and automation", THM, "robotics|robots|automation|humanoid robots|BOTZ", "th:robotics", "BOTZ", ["BOTZ"], lev="Robot"),
    T("internet", "Internet companies", THM, "internet|internet stocks|e-commerce|online|FDN", "th:internet", "FDN", ["FDN"], lev="Internet"),
    T("fintech", "Fintech and payments", THM, "fintech|payments|digital payments", "th:fintech", "FINX", ["IPAY"], lev="Fintech"),
    T("cryptostocks", "Crypto companies and miners", THM, "crypto stocks|bitcoin miners|blockchain stocks|blockchain|crypto miners", "th:crypto", "BLOK", ["BLOK"], up="btc", lev="Crypto Ind|Blockchain"),
    T("space", "Space and satellites", THM, "space|satellites|rockets|space stocks", "th:space", "UFO", ["UFO"], lev="Space"),
    T("uranium", "Uranium miners", THM, "uranium|uranium miners|uranium stocks|yellowcake|URA|URNM", "th:uranium", "URA", ["URA"], lev=r"Uranium(?! (and|&) Nuclear)", seeds=["URA", "URNM"]),
    T("nuclear", "Uranium and nuclear power", THM, "nuclear|nuclear power|nuclear energy|SMR|small modular reactors|nuclear stocks|NLR", "th:nuclear", "URA", ["URA"], lev="Uranium|Nuclear"),
    T("clean", "Clean energy", THM, "clean energy|renewables|renewable energy|green energy|wind|ICLN", "th:clean", "ICLN", ["PBW", "ICLN"], lev="Clean Energy"),
    T("solar", "Solar power", THM, "solar|solar stocks|solar power|TAN", "ind:Solar", "TAN", ["TAN"], lev="Solar"),
    T("batteries", "Lithium and batteries", THM, "lithium|batteries|battery|LIT|battery metals", "th:batteries", "LIT", ["LIT"], lev="Lithium|Battery"),
    T("ev", "Electric and self-driving cars", THM, "EV|electric vehicles|electric cars|self driving|autonomous", "th:ev", "DRIV", ["DRIV"], lev="Electric.*Vehicle"),
    T("rareearth", "Rare earths and strategic metals", THM, "rare earths|rare earth|strategic metals|critical minerals|REMX", "th:rareearth", "REMX", ["REMX"], lev="Rare Earth"),
    T("quantum", "Quantum computing", THM, "quantum|quantum computing|QTUM", "th:quantum", "QTUM", ["QTUM"], lev="Quantum"),
    T("grid", "Power grid and electricity for AI", THM, "power grid|grid|electricity|electrification|AI power", "th:grid", "GRID", ["GRID"]),
    T("infra", "Infrastructure and construction", THM, "infrastructure|construction|PAVE", "th:infra", "PAVE", ["PAVE"], lev="Infrastructure"),
    T("cannabis", "Cannabis", THM, "cannabis|weed|marijuana|pot stocks|MSOS", "th:cannabis", "MSOS", ["MSOS"], lev="Cannabis"),
    T("drones", "Drones and modern warfare", THM, "drones|drone|unmanned|modern warfare", "th:drones", "DRNZ", ["DRNZ"], lev="Drone"),
    T("gaming", "Video games", THM, "video games|gaming|esports|ESPO", "th:gaming", "ESPO", ["ESPO"], lev="Gaming"),
    T("hydrogen", "Hydrogen and fuel cells", THM, "hydrogen|fuel cells", "th:hydrogen", "HYDR", ["HYDR"]),
    T("chinatech", "China internet and tech", THM, "china tech|china internet|KWEB|chinese tech", "th:chinatech", "KWEB", ["KWEB"], lev="China Internet|CSI China"),
    T("luxury", "Luxury brands", THM, "luxury|luxury goods|luxury stocks", "ind:Luxury_Goods", "", []),
    T("pe", "Private equity firms and funds", THM, "private equity|buyout firms|PSP|LBO", "th:pe", "PSP", ["PSP"], seeds=["PSP", "PEX"]),
    # ------------------------------------------------------------------------------------------------ world
    T("exus", "Rich countries outside the US", CTY, "international stocks|developed markets|EAFE|ex US|foreign stocks|VEA|EFA|international", c(DEVXUS), "VEA", ["EFA", "VEA"], lev=r"EAFE|Developed Markets", pre=r"Developed|EAFE|International|Intl|ex-?U\.?S|World ex", pnre=r"Emerging|Small|Value|Growth|Dividend|Hedged|Momentum|Quality|Low Vol|Europe|Asia|Pacific|Japan|ESG|Buffer|Select"),
    T("em", "Emerging markets", CTY, "emerging markets|EM|emerging|EEM|VWO|EM stocks", c(EM), "VWO", ["PRMSX", "EEM", "VWO"], lev=r"Emerging Markets", pre=r"Emerging Markets", pnre=r"ex.?China|Small|Dividend|Value|Growth|Internet|Low Vol|Hedged|ESG|Quality|Momentum|Consumer|Techn|Asia|Select|State.?Owned|ex.?State"),
    T("frontier", "Frontier markets", CTY, "frontier markets|frontier|frontier stocks", c(FRONTIER), "", [], pre=r"Frontier"),
    T("europe", "Europe", CTY, "europe|european stocks|VGK|FEZ", c(EUROPE), "VGK", ["PRESX", "VGK"], lev=r"Europe", pre=r"Europe", pnre=r"Small|Hedged|Dividend|Financ|Defen|Value|Quality|Select"),
    T("eurozone", "Eurozone", CTY, "eurozone|euro area|EZU|euro stoxx", c(EUROZONE), "EZU", ["EZU"], lev="Euro", pre=r"Eurozone|Euro Stoxx|EMU", pnre=r"Hedged|Bank|Small"),
    T("latam", "Latin America", CTY, "latin america|latam|ILF", c(LATAM), "ILF", ["PRLAX", "ILF"], lev="Latin America", pre=r"Latin America"),
    T("asiaxj", "Asia without Japan", CTY, "asia|asia ex japan|asian stocks|AAXJ", c(ASIA_XJ), "AAXJ", ["PRASX", "AAXJ"], pre=r"Asia", pnre=r"Small|Dividend|Techn|Emerging|Pacific Dividend"),
    T("africa", "Africa", CTY, "africa|african stocks|AFK", c(AFRICA), "AFK", ["AFK"], pre=r"Africa", pnre=r"South Africa"),
    T("mideast", "Middle East", CTY, "middle east|gulf stocks|GCC", c(MIDEAST), "", [], pre=r"Gulf|Middle East"),
] + [T("c_" + code.lower(), name, CTY, "%s|%s stocks%s" % (name.lower(), adj, ("|" + extra) if extra else ""), ["ctry:" + code], bm, [bm], lev=lev or None, word=name, pnre=r"Tech|Small|Hedged|Internet|Bond|Dividend|Consumer|Bank|Value|Growth|Health|Innovation")
     for code, name, adj, bm, extra, lev in (
        ("JP", "Japan", "japanese", "EWJ", "nikkei|topix|EWJ", "Japan"), ("CN", "China", "chinese", "MCHI", "FXI|MCHI|CSI 300", "China"), ("IN", "India", "indian", "INDA", "nifty|INDA|sensex", "India"),
        ("BR", "Brazil", "brazilian", "EWZ", "bovespa|EWZ", "Brazil"), ("MX", "Mexico", "mexican", "EWW", "EWW", "Mexico"), ("KR", "South Korea", "korean", "EWY", "korea|kospi|EWY", "Korea"),
        ("TW", "Taiwan", "taiwanese", "EWT", "EWT|taiex", "Taiwan"), ("GB", "United Kingdom", "british", "EWU", "uk|ftse|britain|england|EWU", None), ("DE", "Germany", "german", "EWG", "dax|EWG", None),
        ("FR", "France", "french", "EWQ", "cac|EWQ", None), ("IT", "Italy", "italian", "EWI", "EWI", None), ("ES", "Spain", "spanish", "EWP", "EWP|ibex", None), ("CH", "Switzerland", "swiss", "EWL", "EWL", None),
        ("NL", "Netherlands", "dutch", "EWN", "EWN|holland", None), ("SE", "Sweden", "swedish", "EWD", "EWD", None), ("CA", "Canada", "canadian", "EWC", "tsx|EWC", None), ("AU", "Australia", "australian", "EWA", "asx|EWA", None),
        ("HK", "Hong Kong", "hong kong", "EWH", "hang seng|EWH", None), ("SG", "Singapore", "singapore", "EWS", "EWS", None), ("ZA", "South Africa", "south african", "EZA", "EZA", None), ("TR", "Turkey", "turkish", "TUR", "TUR", None),
        ("SA", "Saudi Arabia", "saudi", "KSA", "KSA|saudi", None), ("IL", "Israel", "israeli", "EIS", "EIS", None), ("VN", "Vietnam", "vietnamese", "VNM", "VNM", None), ("ID", "Indonesia", "indonesian", "EIDO", "EIDO", None),
        ("TH", "Thailand", "thai", "THD", "THD", None), ("MY", "Malaysia", "malaysian", "EWM", "EWM", None), ("PH", "Philippines", "philippine", "EPHE", "EPHE", None), ("PL", "Poland", "polish", "EPOL", "EPOL", None),
        ("CL", "Chile", "chilean", "ECH", "ECH", None), ("CO", "Colombia", "colombian", "GXG", "COLO", None), ("PE", "Peru", "peruvian", "EPU", "EPU", None), ("AR", "Argentina", "argentine", "ARGT", "ARGT|merval", None),
        ("GR", "Greece", "greek", "GREK", "GREK", None), ("NO", "Norway", "norwegian", "NORW", "NORW", None), ("DK", "Denmark", "danish", "EDEN", "EDEN", None), ("AE", "United Arab Emirates", "uae", "UAE", "dubai|uae", None),
        ("QA", "Qatar", "qatari", "QAT", "QAT", None), ("NZ", "New Zealand", "new zealand", "ENZL", "ENZL", None), ("BE", "Belgium", "belgian", "EWK", "EWK", None), ("AT", "Austria", "austrian", "EWO", "EWO", None),
        ("FI", "Finland", "finnish", "EFNL", "EFNL", None), ("IE", "Ireland", "irish", "EIRL", "EIRL", None))] + [
    # ------------------------------------------------------------------------------------------------ commodities
    T("gold", "Gold", COM, "gold|bullion|GLD|XAU|gold bars|physical gold", "m:gold", "GLD", ["pink:Gold", "GCUSD", "GLD"], lev=r"Gold"),
    T("silver", "Silver", COM, "silver|SLV|XAG|physical silver", "m:silver", "SLV", ["pink:Silver", "SIUSD", "SLV"], lev=r"Silver"),
    T("platinum", "Platinum", COM, "platinum|PPLT", "m:platinum", "PPLT", ["pink:Platinum", "PLUSD", "PPLT"], lev="Platinum"),
    T("palladium", "Palladium", COM, "palladium|PALL", "m:palladium", "PALL", ["PAUSD", "PALL"], lev="Palladium"),
    T("copper", "Copper", COM, "copper|CPER|dr copper", "m:copper", "CPER", ["pink:Copper", "HGUSD", "CPER"], lev="Copper"),
    T("oil", "Crude oil", COM, "oil|crude|crude oil|WTI|USO|brent|petroleum", "m:oil", "USO", ["pink:Crude oil, WTI", "CLUSD", "USO"], lev=r"Crude Oil|\bOil\b",
      note="Oil funds hold futures that are rolled every month, so over years they can fall far behind the oil price."),
    T("natgas", "Natural gas", COM, "natural gas|natgas|gas|UNG|henry hub", "m:natgas", "UNG", ["pink:Natural gas, US", "NGUSD", "UNG"], lev=r"Natural Gas",
      note="Rolling gas futures has cost these funds most of their value over the years. They suit weeks, not years."),
    T("gasoline", "Gasoline", COM, "gasoline|UGA", "m:gasoline", "UGA", ["RBUSD", "UGA"]),
    T("commod", "A basket of commodities", COM, "commodities|commodity|raw materials|DBC|commodity index", "m:commod", "PDBC", ["DBC", "PDBC"], lev=r"Commodity Index"),
    T("agri", "Farm crops", COM, "agriculture|crops|farm commodities|food prices|DBA|grains|soft commodities|coffee|cocoa|cotton|cattle", "m:agri", "DBA", ["DBA"]),
    T("corn", "Corn", COM, "corn", "m:corn", "CORN", ["pink:Maize", "ZCUSX", "CORN"]), T("wheat", "Wheat", COM, "wheat|WEAT", "m:wheat", "WEAT", ["pink:Wheat, US HRW", "KEUSX", "WEAT"]),
    T("soy", "Soybeans", COM, "soybeans|soy|beans", "m:soy", "SOYB", ["pink:Soybeans", "ZSUSX", "SOYB"]), T("sugar", "Sugar", COM, "sugar", "m:sugar", "CANE", ["pink:Sugar, world", "SBUSX", "CANE"]),
    T("carbon", "Carbon permits", COM, "carbon|carbon credits|carbon allowances|KRBN|emissions", "m:carbon", "KRBN", ["KRBN"]),
    # ------------------------------------------------------------------------------------------------ currencies
    T("usd", "US dollar", FX, "dollar|US dollar|DXY|UUP|dollar index|USD", "m:usd", "UUP", ["DX-Y.NYB", "UUP"]),
    T("eur", "Euro", FX, "euro|EUR|FXE|EURUSD", "m:eur", "FXE", ["EURUSD", "FXE"], lev="Euro"), T("jpy", "Japanese yen", FX, "yen|JPY|FXY|japanese yen|USDJPY", "m:jpy", "FXY", ["FXY"], lev="Yen"),
    T("gbp", "British pound", FX, "pound|GBP|sterling|FXB", "m:gbp", "FXB", ["GBPUSD", "FXB"]), T("chf", "Swiss franc", FX, "swiss franc|franc|CHF|FXF", "m:chf", "FXF", ["FXF"]),
    T("aud", "Australian dollar", FX, "aussie dollar|AUD|FXA|australian dollar", "m:aud", "FXA", ["AUDUSD", "FXA"]), T("cad", "Canadian dollar", FX, "loonie|CAD|FXC|canadian dollar", "m:cad", "FXC", ["FXC"]),
    T("emfx", "Emerging-market currencies", FX, "EM currencies|emerging currencies|CEW|emerging market currencies", "m:emfx", "CEW", ["CEW"]),
    # ------------------------------------------------------------------------------------------------ crypto
    T("btc", "Bitcoin", CRY, "bitcoin|BTC|IBIT|BTCUSD", "m:btc", "IBIT", ["BTCUSD", "IBIT"], lev=r"Bitcoin"), T("eth", "Ether", CRY, "ether|ethereum|ETH|ETHUSD", "m:eth", "ETHA", ["ETHUSD", "ETHA"], lev=r"Ether"),
    T("sol", "Solana", CRY, "solana|SOL", "m:sol", "BSOL", ["SOLUSD", "BSOL"], lev="Solana"), T("xrp", "XRP", CRY, "xrp|ripple", "m:xrp", "XRP", ["XRPUSD"], lev="XRP"),
    T("doge", "Dogecoin", CRY, "dogecoin|DOGE", "m:doge", "GDOG", ["DOGEUSD"], lev="Doge"), T("ltc", "Litecoin", CRY, "litecoin|LTC", "m:ltc", "LTCC", ["LTCUSD"]),
    T("link", "Chainlink", CRY, "chainlink|LINK", "m:link", "GLNK", ["LINKUSD"], lev="Chainlink"), T("avax", "Avalanche", CRY, "avalanche|AVAX", "m:avax", "BAVA", ["AVAXUSD"]),
    T("ada", "Cardano", CRY, "cardano|ADA", "m:ada", "", ["ADAUSD"]), T("sui", "Sui", CRY, "sui", "m:sui", "SUIS", []), T("hbar", "Hedera", CRY, "hedera|HBAR", "m:hbar", "HBR", []), T("bnb", "BNB", CRY, "bnb|binance coin", "m:bnb", "VBNB", ["BNBUSD"]),
    T("coins", "A basket of coins", CRY, "crypto|cryptocurrency|coins|crypto basket|altcoins|digital assets", "m:coins", "BITW", ["BITW"]),
    # ------------------------------------------------------------------------------------------------ volatility, strategies
    T("vix", "Market fear (VIX)", VOL, "VIX|volatility|fear index|VXX|long volatility|crash protection", "m:vix", "VXX", ["VXX"], lev="VIX", pre=r"Short.?Term|VXX|Ultra.?Short|S&P 500 VIX", pnre=r"Mid.?Term",
      note="These hold VIX futures and lose most of their value over a year or two. They pay only in a sudden fall."),
    T("shortvol", "Selling volatility", VOL, "short volatility|short vol|inverse VIX|SVXY", "m:shortvol", "SVXY", ["SVXY"], keepinverse=True),
    T("tail", "Crash insurance funds", STR, "tail risk|crash insurance|hedge|TAIL|put options", "m:tail", "TAIL", ["TAIL"]),
    T("mfut", "Trend-following funds (managed futures)", STR, "managed futures|trend following|CTA|DBMF|trend", "m:mfut", "DBMF", ["AQMIX", "DBMF"],
      note="Hold what is rising and bet against what is falling across bonds, currencies and commodities. They made money in 2008 and 2022."),
    T("neutral", "Market-neutral and hedge fund style", STR, "market neutral|hedge funds|hedge fund|long short|absolute return|BTAL", "m:neutral", "QAI", ["QAI"]),
    T("merger", "Merger arbitrage", STR, "merger arbitrage|merger arb|takeovers|risk arbitrage", "m:merger", "MNA", ["MERFX", "MNA"]),
    T("parity", "All-weather mixes (risk parity)", STR, "risk parity|all weather|permanent portfolio|RPAR", "m:parity", "RPAR", ["PRPFX", "RPAR"]),
    T("mix6040", "Stocks and bonds in one fund", STR, "60/40|balanced|balanced fund|AOR|asset allocation|target risk", "m:mix", "AOR", ["VBINX", "AOR"]),
    T("inflation", "Things that gain from inflation", STR, "inflation|inflation hedge|real assets", "m:inflation", "INFL", ["INFL"]),
    T("gsci_infra", "Listed infrastructure around the world", SEC, "global infrastructure|toll roads|airports|IGF", "m:ginfra", "IGF", ["IGF"]),
]

# the fund's one stated purpose, by its name (a trust or futures fund has no company list to count). First match wins per key.
# (key, classes it may be filed under or None, name must match, name must not match)
_NOT = r"Miner|Mining|Equit|Stock|Compan|Explorer|Producer|Industr|Royalt"
_FX = r"Bond|Equit|Stock|Hedged|Treasury|MSCI|STOXX|Government|Debt"
MANDATES = [
    ("m:gold", ("Commodities",), r"\bGold\b", _NOT + r"|Silver|Platinum|Bitcoin|S&P 500|Copper"),
    ("m:silver", ("Commodities",), r"\bSilver\b", _NOT + r"|Gold"), ("m:platinum", ("Commodities",), r"Platinum", _NOT + "|Palladium.*Platinum|Precious"),
    ("m:palladium", ("Commodities",), r"Palladium", _NOT), ("m:copper", ("Commodities",), r"Copper", _NOT),
    ("m:oil", ("Commodities",), r"\bOil\b", _NOT + r"|Gas Exp|Service"), ("m:natgas", ("Commodities",), r"Natural Gas", _NOT), ("m:gasoline", ("Commodities",), r"Gasoline", _NOT),
    ("m:corn", ("Commodities",), r"\bCorn\b", None), ("m:wheat", ("Commodities",), r"Wheat", None), ("m:soy", ("Commodities",), r"Soybean", None), ("m:sugar", ("Commodities",), r"\bSugar\b", None),
    ("m:carbon", None, r"Carbon (Allowance|Strategy|Credit)|Global Carbon", r"Low.?Carbon|Transition"),
    ("m:agri", ("Commodities",), r"Agricultur|Agribus", _NOT),
    ("m:commod", ("Commodities",), r"Commodit|GSCI|CMCI", _NOT + r"|Agricultur|Precious|Industrial Metal|Oil|Long/Short|Chinese"),
    ("m:usd", None, r"US Dollar.*Bull|U\.?S\.? Dollar Bull|Bloomberg U\.S\. Dollar", None), ("m:eur", ("Currency",), r"Euro\b", _FX), ("m:jpy", ("Currency",), r"\bYen\b", _FX),
    ("m:gbp", ("Currency",), r"British Pound|Sterling", _FX), ("m:chf", ("Currency",), r"Swiss Franc", _FX), ("m:aud", ("Currency",), r"Australian Dollar", _FX),
    ("m:cad", ("Currency",), r"Canadian Dollar", _FX), ("m:emfx", ("Currency",), r"Emerging Currency", None),
    ("m:btc", ("Currency", "Multi Asset", "Equity"), r"\bBitcoin\b", r"Ether|Gold|Miner|Industry|Compan|Treasur|S&P|Nasdaq|Crypto5|Blockchain|Opportunit"),
    ("m:eth", ("Currency",), r"\bEther(eum)?\b", r"Bitcoin"), ("m:sol", ("Currency",), r"\bSol(ana)?\b", None), ("m:xrp", ("Currency",), r"\bXRP\b", None), ("m:doge", ("Currency",), r"Doge", None),
    ("m:ltc", ("Currency",), r"Litecoin", None), ("m:link", ("Currency",), r"Chainlink", None), ("m:avax", ("Currency",), r"Avalanche", None), ("m:ada", ("Currency",), r"Cardano", None),
    ("m:sui", ("Currency",), r"\bSui\b|\bSUI\b", None), ("m:hbar", ("Currency",), r"HBAR|Hedera", None), ("m:bnb", ("Currency",), r"\bBNB\b", None),
    ("m:coins", ("Currency",), r"Crypto|Bitcoin.*Ether|CoinDesk|Digital Asset|Altcoin", r"Industry|Miner"),
    ("m:vix", None, r"\bVIX\b|Volatility Index", r"Short VIX|-1x|Inverse|Hedged|S&P 500|Low Vol|Income"), ("m:shortvol", None, r"Short VIX|-1x Short|Inverse VIX|Short Volatil", None),
    ("m:tail", None, r"Tail Risk|Cambria Tail|Downside Convex|Crash|Black Swan", None),
    ("m:mfut", None, r"Managed Futures|Trend.?Following|\bCTA\b", None), ("m:merger", None, r"Merger|Event.?Driven", None),
    ("m:neutral", None, r"Market Neutral|Hedge Multi|Hedge Fund|Long/Short|Absolute Return|Anti-Beta|Multi-Strategy Alt", r"Merger|Managed Futures|Commodit|Currency|Tail"),
    ("m:parity", None, r"Risk Parity|All.?Weather|Permanent Portfolio|RPAR", r"Commodity"),
    ("m:mix", ("Multi Asset",), r"60/40|Allocation|Balanced|Moderate|Target.?Risk", r"Commodit|Bitcoin|Crypto|Tail|Income Opportunit"),
    ("m:inflation", None, r"Inflation Beneficiar|Inflation Hedge|Real Asset|Inflation Sensitive|Inflation Equit", r"TIPS|Bond|Treasury"),
    ("m:ginfra", ("Equity",), r"Global.*Infrastructure|Infrastructure.*Global|Core Infrastructure", r"Digital|AI|Energy|Clean|Data"),
    ("m:catbond", None, r"Catastroph|Cat Bond|Insurance.?Linked|\bILS\b", None),
    ("m:quality", ("Equity",), r"Quality|Wide Moat|Moat", r"Dividend|International|Intl|EAFE|Global|World|Emerging|Developed|Small|Mid|Momentum|Value|Growth|Japan|Europe|ex.?US|Covered|Income|Buffer"),
    ("m:momentum", ("Equity",), r"Momentum", r"Dividend|International|Intl|EAFE|Global|World|Emerging|Developed|Small|Mid.?Cap|Value|Quality|Japan|Europe|ex.?US|Covered|Income|Sector"),
    ("m:lowvol", ("Equity",), r"Low.?Vol|Min(imum)? Vol|Low Beta", r"Dividend|International|Intl|EAFE|Global|World|Emerging|Developed|Small|Mid.?Cap|Japan|Europe|ex.?US|Covered|Income|High Div"),
    ("m:highbeta", ("Equity",), r"High Beta", r"Bond|Emerging|International"),
    ("m:divgrow", ("Equity",), r"Dividend (Growth|Appreciation|Achiev|Aristocrat|Growers|Grower|Elite)|Rising Dividend|Aristocrat", r"International|Intl|Global|Emerging|Developed|Small|Mid.?Cap|Russell 2000|Europe|ex.?US|Income ETF|Covered|Technology"),
    ("m:dividend", ("Equity",), r"High Dividend|Dividend (Equity|Yield|Income|ETF|Value|Focus|Leaders|Select)|Select Dividend|High Yield Equity|Equity Dividend",
     r"International|Intl|Global|Emerging|Developed|Small|Mid.?Cap|Europe|ex.?US|EAFE|Covered|Growth|Real Estate|Preferred|Energy|Australia|Japan|China|Asia"),
    ("m:covered", ("Equity", "Multi Asset"), r"Covered Call|Premium Income|BuyWrite|Buy.?Write|High Income ETF|Option Income|Enhanced Options|Daily Income|0DTE",
     r"Bitcoin|Ether|Gold|Silver|Oil|Treasury|Bond|Crypto|Single|Innovation-?100.*Defiance|Yield(Max|Boost)|Real Estate|MSTR|TSLA|NVDA|International|Emerging|EAFE|Developed"),
    ("m:buffer", None, r"Buffer|Defined Outcome|Structured Alt|Defined Protection|Max Buffer|Floor", r"Bitcoin|Gold|Ether"),
]

# the pick, tested on what was known at the time (scripts in the lab, 2026-12-30): at 11 dates from September 2020 to June 2025, for every bond kind,
# sector, industry and country with four or more like funds that move together, the fund this rule would have named, against the others over the next 12 months.
# Holdings from that quarter's SEC filings, yearly costs from the prospectuses filed by then, returns after costs, dead funds included.
PICK_TEST = {"dates": 11, "from": "2020-09", "to": "2025-06", "picks": 282, "gap": -0.15, "won": 48, "t": -0.3, "dates_ahead": 8, "fee_pick": 0.19, "fee_avg": 0.36, "off_pick": 1.7, "off_avg": 2.4,
             "biggest_gap": -0.27, "last_winner_gap": 0.23, "last_winner_t": 0.5}

# what the scan follows: one line per market, no two that are nearly the same thing
SCAN = """sp500 ndx equal mid small growth value dividend lowvol covered tech commsvc discretionary staples financials health industrials energy materials utilities reits semis software biotech
banks defense homebuilders oilprod mlp goldminers mreits bdc nuclear clean ai cyber cryptostocks exus em europe latam c_jp c_cn c_in c_br c_kr c_tw c_gb c_de c_ca c_au c_mx c_vn c_za
bills ust13 ust37 ust710 ust20 tips mbs muni munihy ig bbb hy bb b ccc fallen loans clo pref conv emusd emlocal intlbond gold silver platinum copper oil natgas commod agri usd eur jpy gbp chf emfx btc eth sol vix mfut neutral mix6040""".split()

BY_ID = {t["id"]: t for t in THINGS}
