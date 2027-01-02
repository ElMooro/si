"""Which stocks, funds and themes a headline names. Pure.

Khalid, 2027-01-01: "Stocks and etfs and themes witn biggest mentions". A company counts when the headline gives its name as people write it, its
short name when no other company and no everyday word shares it, or its ticker in brackets, after $ or after its exchange (the rules of
jh-news-about.js, which tags the News flow page). A word that is also a name ("Target", "Gap", "Community") counts only beside a word about a
stock. A theme counts when the headline says it. Nothing is guessed: no name found means nobody is counted.
"""
import html
import re

TAIL = re.compile(r"[\s,]+(incorporated|inc|corporation|corp|company|co|companies|plc|limited|ltd|llc|l\.?p|s\.?a|n\.?v|a\.?g|a/s|se|group|holdings?|trust|bancorp|bancorporation|bancshares|technologies|technology|platforms|international|enterprises|industries|laboratories|labs|pharmaceuticals|pharmaceutical|therapeutics|pharma|biosciences|biotherapeutics|semiconductors?|systems|solutions|networks|software|services|worldwide|global|brands|stores|motors?|airlines|energy|resources|petroleum|financial|insurance|realty|properties|reit|entertainment|communications|com|the|and|&)\.?$", re.I)
LEGAL = re.compile(r"[\s,]+(incorporated|inc|corporation|corp|company|co|plc|limited|ltd|llc|l\.?p|s\.?a|n\.?v|a\.?g|a/s|se|holdings?|the|&)\.?$", re.I)
CLASS = re.compile(r"\b(class [a-c]|common (stock|shares)|ordinary shares?|american depositary.*|ads|adr|depositary.*|\(the\))\b", re.I)
# everyday words, places and first names that are also a company's short name: they count only beside a word about a stock
WORDS = set("""access aci advanced advantage agree align alignment alliance alliant ally alpha ambassador amer american amphibious andersons angel apex apogee apollo arch archer ardent ares arrowhead artisan
aspen assured atlantic aurora avenue axis balance ball banner bath beam beacon bentley best beyond block bloom bloomin blue bolt booking boot bowhead box bright brilliant bristol brown buckle build builders burlington cable cactus cadence california
camping capital capitol caribou carlisle carnival carpenter carrier castle celsius central century champion channel charter check chef chefs chesapeake chime chord cincinnati circle citizens city clean clear climb coastal
cogent coherent columbia comfort command commerce community compass comstock concentra construction consolidated constellation cooper core corner cousins cracker crane credit crescent crown customers dave daily deere delta deluxe denny designer diamond digital dine discover discovery diversified
dollar dominion domino douglas dover dow duke dutch dynamic eagle east eastern edison elastic element elevance embassy emerald enact encompass encore energy ennis ensign enterprise equitable equity essential everest evergreen evolution expand exponent extreme farmers fast federal figure first five
flex focus forestar fortis forum forward fox franklin freedom fresh frontier full gap gates gen general genius gibraltar glacier global gold golden graham grand granite graphic green greenbrier griffon guardian guess hamilton hancock hanover harmony hartford hayward healthcare heartland helios heritage
hillman hilltop hilton hims hinge home hope horizon hub humana huntington hut icon impact independence independent innovative insight inspire integer integral interface international invitation iron jackson jacobs janus jazz joint kennedy key kimball kirby kite knife knight krispy lancaster
land latham lear legacy lemonade liberty life lightning limbach lincoln lindsay live lucky lumen magna magnolia main marathon marine match materials matson matthews medical merchants mercury meridian meta metro miami middle midland minerals mirion mission mister mobility model mohawk moody monarch mosaic
mr mueller murphy nasdaq national navigator neptune new next noble nordic north northeast northern northwest nova nu oceanaire old olympic omega on opera option orange origin orion oscar outfront oxford pacific packaging papa paragon paramount park parker parsons patriot patterson peabody peak pearson peloton penguin people
performance perimeter permian phoenix photronics pilgrim pinnacle pioneer planet playboy pool popular portillo post powell precision premier primo primoris principal privia procore progress progressive prosperity provident public pulse pure quality quanta quantum radiant range rapport ready red regal regions reliance
relay remitly republic research restaurant revolution rhythm richardson riot river robert rocket rogers root ross royal royalty rumble rush ryder sabre safety saia sandy scholar science scotts sea seaboard select selective seneca service shake shell shift shoe signal signet silicon simmons simply
simpson skyline sleep smith snap sonic south southern southwest sphere spire spirit sprout sprouts standard star state stem sterling stewart stone strategic strategy stride structure sun summit sunrise super surgery sweetgreen sylvamo symbotic talos tango target team teekay tempur tennant terex texas the thor
thunder tidewater tim toast top torrid tower tractor trade trane trans travelers tri trinity triumph triple trip trupanion trustmark turning tyler udemy ultra unifirst union unique united unity universal upstart upwork urban us utz valley value vector venture ventures veritas verra vertex victory viking
village viper virtu visa vision vista vital wabash walker warrior washington waters watts wave weis wendy werner west western white williams wise woodward workiva world worthington xenon york zebra zeta zions zoom rb ke nov ice dei cnl ssd oled lng lpg glp asx msci an eve ev uk all are well form arm
hercules bandwidth figma atlas grail nextera ge gm f5 xp on ubs sap trinity compass marcus victoria's medline amentum progyny lineage ingram everus ralliant sandisk circle dutch kestrel doximity ategrity""".split()) - set("meta sandisk ge gm sap ubs figma medline humana deere carnival hilton peloton zoom sweetgreen symbotic upwork procore remitly udemy reliance visa".split())
WORDS |= set("""news assembly ring design silence visa ford bread hippo penn patrick slide vale priority happen shore fate hawkins carter alamo grab renew alexander fulton brady albany brunswick postal solid nice baxter porch frontline
spectrum dana beta driven mesa baldwin brink liquidity genesis indie copa ouster devon establishment hello arrow lakeland blend gravity inter ashland repay rollins southside bullish oshkosh aura myers uranium stoke atmos donaldson immersion
newmarket gulfport jade tapestry dole vera collegium gorilla reformation protagonist scribe maze terrestrial affirm diodes array strive""".split())
WORDS |= set("new york times|new jersey|manchester united|national grid|quantum computing|turning point|national bank|old republic|red river|usa today|waste management|financial institutions|universal health|first financial|global partners".split("|"))
# what the big ones are also called; these count as written
ALSO = {"AAPL": "Apple|iPhone|iPad|MacBook|Tim Cook", "GOOGL": "Google|Alphabet|YouTube|Waymo", "META": "Meta|Meta Platforms|Facebook|Instagram|WhatsApp|Zuckerberg", "AMZN": "Amazon|AWS", "MSFT": "Microsoft|Satya Nadella", "NVDA": "Nvidia|Jensen Huang",
        "TSLA": "Tesla|Robotaxi", "BRK.B": "Berkshire Hathaway|Berkshire|Warren Buffett", "JPM": "JPMorgan|JP Morgan|J.P. Morgan|Jamie Dimon", "DIS": "Disney", "JNJ": "J&J|Johnson & Johnson", "PG": "P&G|Procter & Gamble", "KO": "Coca-Cola|Coca Cola", "AMD": "AMD|Advanced Micro Devices",
        "IBM": "IBM", "GE": "GE Aerospace", "GEV": "GE Vernova", "GEHC": "GE HealthCare", "GM": "GM|General Motors", "F": "Ford Motor|Ford stock|Ford recalls|Ford CEO", "XOM": "Exxon|ExxonMobil|Exxon Mobil", "LLY": "Eli Lilly|Lilly", "RCL": "Royal Caribbean", "NCLH": "Norwegian Cruise", "CCL": "Carnival Cruise|Carnival Corp",
        "VZ": "Verizon", "CVX": "Chevron", "SBUX": "Starbucks", "BA": "Boeing", "CAT": "Caterpillar", "NKE": "Nike", "TSM": "TSMC|Taiwan Semiconductor|Taiwan Semi", "V": "Visa Inc|Visa stock", "MA": "Mastercard", "BAC": "Bank of America|BofA", "GS": "Goldman Sachs|Goldman", "WMT": "Walmart",
        "TGT": "Target Corp|Target stock|Target shares", "UNH": "UnitedHealth|UnitedHealthcare", "NFLX": "Netflix", "SHEL": "Shell plc|Shell PLC", "BP": "BP", "PLTR": "Palantir", "MSTR": "MicroStrategy|Michael Saylor", "XYZ": "Block Inc|Cash App", "T": "AT&T", "TMUS": "T-Mobile", "HD": "Home Depot",
        "LOW": "Lowe's", "MCD": "McDonald's", "AMAT": "Applied Materials", "LMT": "Lockheed Martin|Lockheed", "RTX": "Raytheon|RTX", "ARM": "Arm Holdings", "BABA": "Alibaba", "DAL": "Delta Air Lines|Delta Airlines", "UAL": "United Airlines", "AAL": "American Airlines", "LUV": "Southwest Airlines",
        "ULCC": "Frontier Airlines", "UPS": "UPS", "HPQ": "HP Inc", "HPE": "Hewlett Packard Enterprise|HPE", "CHTR": "Charter Communications", "WBD": "Warner Bros|Warner Bros. Discovery", "HOOD": "Robinhood", "KHC": "Kraft Heinz", "LULU": "Lululemon", "COST": "Costco", "QCOM": "Qualcomm",
        "MU": "Micron", "INTC": "Intel", "ORCL": "Oracle", "AVGO": "Broadcom", "SPOT": "Spotify", "UBER": "Uber", "ABNB": "Airbnb", "COIN": "Coinbase", "SPCX": "SpaceX|Starlink", "ANT": "Anthropic", "RDDT": "Reddit", "BMY": "Bristol Myers|Bristol-Myers|Bristol Myers Squibb", "PFE": "Pfizer", "MRK": "Merck", "NVO": "Novo Nordisk", "WFC": "Wells Fargo",
        "C": "Citigroup|Citi", "MS": "Morgan Stanley", "BLK": "BlackRock", "DE": "John Deere|Deere", "PSKY": "Paramount Skydance", "PARA": "Paramount Global", "DJT": "Trump Media", "SNAP": "Snapchat|Snap Inc", "GME": "GameStop", "AMC": "AMC Entertainment|AMC Theatres", "AMCX": "AMC Networks", "SMCI": "Super Micro|Supermicro",
        "RIVN": "Rivian", "LCID": "Lucid Motors|Lucid Group|Lucid stock", "SOFI": "SoFi", "AFRM": "Affirm Holdings|Affirm stock", "IONQ": "IonQ", "QBTS": "D-Wave", "RGTI": "Rigetti", "QMCO": "Quantum Corp", "CRWV": "CoreWeave", "EA": "Electronic Arts", "TTWO": "Take-Two", "SONY": "Sony", "TM": "Toyota", "HMC": "Honda", "STLA": "Stellantis"}
# a bare ticker in capitals counts unless it is also a word or a common abbreviation
CAPS = set("""SMBC CPA SNAP UFO WTI NGL DART BART ALL ARE NOW CAR LOW HAS NEW ONE OUT ANY KEY BIG FDA DNA EVER OPEN REAL WELL FAST COST CASH LIFE LOVE MAIN NICE PLAY SAFE TRUE TECH CHIP WEST EAST SOLO HUGE CEO CFO ETF IPO GDP CPI USA SEC FTC DOJ EPS EVS LNG ESG LLC PLC INC API FAA REIT PCE PPI PMI ISM NATO OPEC BEAT HOPE
FUN SUN SKY AIR EAT GAS OIL RUN SEE SAY TWO TEN TOP BUY SELL HOLD RISE FALL STAY TELL TALK PAY TAX WIN WAR CUT HIT MAX MIN NET PER THE AND FOR YOU WHY HOW WHO CAN MAY GPU CPU RAM IRA IRS FED ECB BOJ IMF WTO UFC NFL NBA NHL MLB PGA NASA VR AR CES COIN GOLD RARE PEAK PLUS SPOT WISH ROOT ICE ASX LPG GLP
NOV DEC OCT SEP AUG DEI CNL SSD OLED MSCI NYT FET AMC DB BYD EU UK MBA PHD CIA FBI NSA NHS BBC CNN ABC CBS NBC FOX PBS NPR HBO EGO HIV AIDS EVE ICU ATM LED LCD USB GPS SUV RBI SBI UPI PMO SIM CEO MMS DVD PDF TIM TED TV PC UN EV AI ML IT HR PR PA MS MD VA DC LA NY NJ TX FL GA CO ON OR IN SO AN AS AT BE BY GO HE IF IS ME MY NO OF OK SHE TO UP US WE GEO SAFE JOB JOY KID LAW LAB MAN MAP MEN MOM ODD OLD OWN PIT POP PRO RAW RED SAD SEA SET SIT SIX TAP TEA TIE TIP TOY TRY USE VAN VIA WAY WEB WET YES YET ZOO CRC NCAA NASCAR MMA WWE NYC LIVE BEST JUST MORE MOST NEXT ONLY OVER THAN THAT THEM THEY THIS WHAT WHEN WILL WITH YEAR YOUR EARN SAVE STEM TEAM VETO VOTE CDC EPA FCC ACA ACLU GOP DNC RNC LGBT COP COPS PTA SAT ACT NGO PLC RNS ISIN UCITS NAV IFRS GAAP AGM EGM ESOP WHO DIY FAQ ETA MIA NEO CDL PSA IDF IRGC UAE KSA PRC DPRK ROK USD EUR GBP INR JPY CAD AUD CHF TSA DHS DOE DOD VP PM CRM COO RBC RCI GRC RBA AMP HAL STT AIRO ARM FLNG ASIC ACI REI RMD CBD PDUFA""".split())
# short names that say nothing even beside a stock word ("3 top stocks to buy", "critical minerals shares")
NEVER = set("top|best|minerals|quantum computing|new|first|old|big|next|growth|select|ring|news|all|public|american|national|global|general|royal|united|premier|superior|us|republic|university|solar|main|good|great".split("|"))
# a bank heard as an analyst ("Goldman sees ...") is speaking about somebody else
BROKERS = frozenset("GS MS JPM BAC C WFC BCS UBS DB HSBC JEF NMR PIPR RY TD BMO BNS CM EVR LAZ SF RJF OPY BLK STT AMP MCO SPGI MORN SCHW MFG MUFG SMFG ING BBVA SAN".split())
VOICE = re.compile(r"^(?:'s\s+)?(?:(?!to\b|will\b|may\b|could\b)\w+\s+){0,2}?(?:sees?|says?|said|expects?|forecasts?|predicts?|upgrades?|downgrades?|keeps?|retains?|maintains?|reiterates?|initiates?|starts?|backs?|warns?|flags?|picks?|recommends?|analysts?|strategists?|economists?|survey|desk|research|outlook|targets?|call|(?:raises?|lifts?|hikes?|cuts?|lowers?|slashes)\b(?=.*\b(?:target|forecasts?|ratings?|views?|estimates?|outlook|odds)\b))\b", re.I)
PMI = re.compile(r"\bPMI\b|\bcase-shiller\b|\bS&P Global (?:mobility|ratings|market intelligence)\b", re.I)
LINK = re.compile(r"\((?:[A-Za-z ]+:\s?)?([A-Z]{1,5}(?:[.\-][A-Z])?)\)|\$([A-Z]{1,5})\b|\b(?:NYSE|NASDAQ|Nasdaq|AMEX|NYSEARCA|NYSE ?Arca|BATS|CBOE|NYSEAMERICAN):\s?([A-Z]{1,5}(?:\.[A-Z])?)")
STOCK = re.compile(r"^(?:'s\s+)?(?:stock|stocks|shares|share|corp|inc|corporation|earnings|ceo|investors|q[1-4])\b", re.I)
WORD = re.compile(r"[A-Za-z0-9&.'\-]+")
# law-firm notices, fund price notices and the like are not talk about a name
JUNK = re.compile(r"\b(stock price, news & analysis|class action|shareholder alert|investor alert|deadline (alert|reminder)|lead plaintiff|law (firm|offices)|lawsuit (deadline|filed on behalf)|rosen|pomerantz|levi & korsinsky|kaplan fox|bronstein|faruqi|glancy|hagens berman|robbins (llp|geller)|kirby mcinerney|schall law|securities (fraud|class)|significant losses|encouraged to contact|transaction in own shares|net asset value|total voting rights|holdings? in compan(y|ies)|director/pdmr|form 8\.[35]|conference call at|ex-dividend date|insider (buying|selling) alert|sells? [\d,]+ shares of|buys? [\d,]+ shares of|stock position (in|lifted|raised|lowered|trimmed)|shares (sold|bought|acquired) by)\b", re.I)
# everyday wire copies and the business, market and trade press: here a company's name in a headline is about the company
OUTLETS = frozenset("""fool.com 247wallst.com rttnews.com prnewswire.com globenewswire.com businesswire.com livemint.com moneycontrol.com economictimes.com businesstoday.in investors.com econotimes.com seekingalpha.com thehindubusinessline.com business-standard.com cnbc.com investinglive.com forexlive.com
insidermonkey.com cantechletter.com businesstimes.com.sg morningstar.com zerohedge.com afr.com baystreet.ca financialpost.com investorideas.com bnnbloomberg.ca ibtimes.com ibtimes.com.au ibtimes.co.uk fortune.com forbes.com businessinsider.com marketwatch.com barrons.com wsj.com ft.com bloomberg.com reuters.com
thestreet.com investorplace.com benzinga.com marketbeat.com themarketsdaily.com tickerreport.com nasdaq.com finance.yahoo.com yahoo.com investing.com tipranks.com stocktwits.com zacks.com kiplinger.com investopedia.com axios.com semafor.com techcrunch.com theverge.com arstechnica.com engadget.com wired.com
zdnet.com cnet.com tomshardware.com digitimes.com theregister.com venturebeat.com geekwire.com electrek.co insideevs.com autonews.com supplychaindive.com retaildive.com biopharmadive.com fiercebiotech.com fiercepharma.com statnews.com endpts.com medcitynews.com oilprice.com rigzone.com worldoil.com
hellenicshippingnews.com gcaptain.com freightwaves.com mining.com kitco.com miningweekly.com cointelegraph.com coindesk.com decrypt.co theblock.co bitcoinist.com newsbtc.com cryptoslate.com utilitydive.com world-nuclear-news.org spacenews.com breakingdefense.com defensenews.com aviationweek.com simpleflying.com
thefly.com streetinsider.com etftrends.com etf.com etfdailynews.com finanznachrichten.de wallstreet-online.de finanzen.ch fxstreet.com fxempire.com marketscreener.com proactiveinvestors.com proactiveinvestors.co.uk cityam.com thisismoney.co.uk sharecast.com stockhead.com.au theedgemarkets.com nikkei.com asia.nikkei.com
pymnts.com americanbanker.com bankingdive.com commercialobserver.com therealdeal.com housingwire.com 123jump.com thebull.com.au wwd.com adweek.com aol.com variety.com deadline.com hollywoodreporter.com apnews.com nytimes.com washingtonpost.com bbc.com bbc.co.uk theguardian.com usatoday.com nbcnews.com
cbsnews.com abcnews.go.com abcnews.com foxbusiness.com foxnews.com cnn.com npr.org latimes.com nypost.com telegraph.co.uk thetimes.co.uk independent.co.uk""".split())
# what a headline says when it is about the theme; capitals matter only where written so
_T = {"sp500": r"\bS ?& ?P ?500\b|\bSPX\b|\bS&P\b(?! Global)", "ai": r"\bA\.?I\.?\b|(?i:artificial intelligence|chatgpt|openai|generative ai|large language model)", "semis": r"(?i:semiconductors?|chip ?makers?|\bchip (?:stocks?|plants?|industry|giants?|exports?|curbs|war|shortage|sector|demand)|\bai chips?\b|memory chips?|computer chips?)",
      "software": r"(?i:software (?:stocks?|makers?|compan(?:y|ies)|firms?|giants?|sector|selloff)|cloud (?:computing|software|provider|revenue)|\bsaas\b)", "cyber": r"(?i:cyber ?-?security|cyber ?-?attacks?|ransomware|\bhackers?\b|data breach)",
      "robotics": r"(?i:\brobots?\b|robotics?\b|humanoids?)", "internet": r"(?i:e-?commerce|online (?:retail|retailer|retailers|shopping|advertising|ads)|internet (?:stocks?|compan(?:y|ies)|giants?))", "fintech": r"(?i:\bfintechs?\b|digital (?:payments?|wallets?|banks?)|mobile payments?|buy now,? pay later|neobanks?)",
      "crypto": r"(?i:\bcryptos?\b|cryptocurrenc(?:y|ies)|blockchain|stablecoins?|digital assets?)", "bitcoin": r"(?i:\bbitcoins?\b)|\bBTC\b", "space": r"(?i:\bsatellites?\b|spacex|rocket (?:launch|engine|maker)|space (?:stocks?|compan(?:y|ies)|startup|economy|force|launch|industry)|lunar lander|moon landing)",
      "defense": r"(?i:defen[cs]e (?:stocks?|contracts?|contractors?|spending|budgets?|industry|compan(?:y|ies)|firms?)|military (?:spending|budget|contract)|arms (?:deals?|sales?|makers?)|weapons (?:deals?|sales?|makers?)|missile defen[cs]e|fighter jets?)", "nuclear": r"(?i:nuclear (?:power|energy|plants?|reactors?|fuel|stocks?)|\buranium\b|small modular reactors?)",
      "clean": r"(?i:renewables?\b|clean (?:energy|power)|green energy|wind (?:farms?|power|turbines?|energy)|offshore wind)", "solar": r"(?i:\bsolar\b(?! (?:eclipse|flares?|storms?|system|maximum|wind|activity|orbiter|cycle|physicist)))", "batteries": r"(?i:\blithium\b|batter(?:y|ies) (?:plants?|storage|makers?|factor(?:y|ies)|materials?|recycling|cells?|tech|technology)|energy storage|gigafactor(?:y|ies))",
      "ev": r"(?i:electric (?:vehicles?|cars?|trucks?|suvs?|pickups?)|self-driving|robotaxis?|autonomous (?:vehicles?|cars?|driving|trucks?)|driverless)|\bEVs?\b", "biotech": r"(?i:\bbiotechs?\b|biotechnology|gene (?:therap(?:y|ies)|editing)|genomics?|\bcrispr\b|phase (?:2|3|ii|iii)\b)", "medtech": r"(?i:medical devices?|\bmedtech\b|pacemakers?|glucose monitors?|surgical robots?)",
      "pharma": r"(?i:weight[- ]loss (?:drugs?|pills?|jabs?|injections?|shots?|medications?)|obesity (?:drugs?|pills?)|\bglp-1s?\b|ozempic|wegovy|zepbound|mounjaro|drug ?makers?|drug prices?|\bpharma\b|pharmaceuticals?)", "cannabis": r"(?i:\bcannabis\b|marijuana)", "gaming": r"(?i:video ?games?|\besports?\b|playstation|\bxbox\b|nintendo|grand theft auto)",
      "travel": r"(?i:cruise (?:lines?|ships?)|\btourism\b|theme parks?|\bcasinos?\b|hotel (?:chains?|stocks?|bookings?)|air travel|holiday travel)", "goldminers": r"(?i:gold (?:mines?|miners?|mining|stocks?|project|producer))", "gold": r"(?i:gold (?:prices?|futures|rall(?:y|ies)|hits?|falls?|rises?|slips?|climbs?|drops?|jumps?|surges?|demand|reserves?|bullion|etfs?|outlook|steady|holds?|gains?)|\bbullion\b|spot gold)",
      "silver": r"(?i:silver (?:prices?|futures|rall(?:y|ies)|hits?|falls?|rises?|slips?|climbs?|drops?|jumps?|surges?|demand|mines?|miners?|mining|etfs?|stocks?|outlook)|spot silver)", "copper": r"(?i:\bcopper\b)", "rareearth": r"(?i:rare[- ]earths?|critical minerals?|\bantimony\b|\btungsten\b|\bgallium\b|\bgermanium\b)",
      "oil": r"(?i:\boil (?:prices?|futures|production|output|compan(?:y|ies)|giants?|demand|supply|exports?|fields?|markets?|majors?|stocks?|drilling|refiner(?:y|ies))|crude|\bopec\b|natural gas|oil and gas|\bbrent\b|oil (?:falls?|rises?|slips?|jumps?|climbs?|drops?|settles?|gains?))|\bLNG\b", "infra": r"(?i:infrastructure (?:bill|spending|projects?|plans?|investments?|fund|funding|deal)|construction (?:projects?|spending|compan(?:y|ies)|stocks?)|road projects?)",
      "grid": r"(?i:power grids?|electric(?:ity|al)? grids?|electricity (?:demand|prices?|costs?|bills?|rates?)|power (?:demand|prices?|outages?)|transmission lines?|power bills?)", "datacenter": r"(?i:data ?-?cent(?:er|re)s?\b)", "quantum": r"(?i:quantum (?:comput(?:ing|ers?)|chips?|stocks?|processors?|technolog(?:y|ies)|compan(?:y|ies)|startup|leap|advantage))",
      "homebuild": r"(?i:home ?builders?|housing (?:starts|market|crisis|shortage|supply|affordability)|home (?:sales|prices)|house prices?|mortgage rates?|new homes)", "regbanks": r"(?i:regional banks?|community banks?|bank (?:stocks?|merger|failures?|earnings))", "transport": r"(?i:\bairlines?\b|railroads?|\bfreight\b|trucking|air cargo)",
      "retail": r"(?i:retailers?\b|retail (?:sales|stocks?)|holiday (?:sales|shopping|spending)|black friday|cyber monday|consumer spending|department stores?)", "water": r"(?i:water (?:utilit(?:y|ies)|infrastructure|treatment|shortages?|crisis|systems?|supply|rates|main)|drinking water|desalination)", "agri": r"(?i:fertili[sz]ers?|soybeans?|\bwheat\b|corn (?:prices?|futures|exports?)|grain (?:prices?|exports?|deal)|food prices?|\bagriculture\b|farm (?:income|equipment|economy|bill))",
      "shipping": r"(?i:shipping (?:rates?|lines?|compan(?:y|ies)|costs?|lanes?|routes?|stocks?)|container ships?|cargo ships?|oil tankers?|\btankers?\b|freight rates?|red sea|strait of hormuz|suez)", "steel": r"(?i:steel ?makers?|steel (?:prices?|tariffs?|plants?|mills?|industry|stocks?|imports?|exports?|production|giant)|u\.?s\.? steel)", "chinatech": r"(?i:alibaba|tencent|\bbaidu\b|jd\.com|\bpdd\b|\btemu\b|bytedance|deepseek|chinese (?:tech|internet|ai)\b|china tech)",
      "india": r"(?i:\bnifty\b|\bsensex\b|indian? (?:stocks?|econom(?:y|ic)|markets?|equit(?:y|ies)|gdp|growth|shares)|\brupee\b)", "innovation": r"(?i:cathie wood|ark invest|ark innovation|disruptive innovation)", "social": r"(?i:social[- ]media (?:stocks?|compan(?:y|ies)|giants?|platforms?|bans?|firms?|apps?|ads?|laws?|age|addiction|trial)|\btiktok\b|\bsnapchat\b|meta platforms)", "drones": r"(?i:\bdrones?\b|unmanned aerial)|\bUAVs?\b", "hydrogen": r"(?i:\bhydrogen\b|fuel cells?)"}
THEMES = {k: re.compile(v) for k, v in _T.items()}


def tidy(t):
    t = html.unescape(html.unescape(str(t or ""))).replace("\u2018", "'").replace("\u2019", "'").replace("\u201c", '"').replace("\u201d", '"')
    return re.sub(r"\s+", " ", t).strip()


def key_of(t):
    """the same headline on twenty sites is one headline"""
    return re.sub(r"[^a-z0-9]", "", t.lower())[:60]


def cut(n, rx):
    n = re.sub(r"\(.*?\)", " ", str(n or ""))
    n = CLASS.sub(" ", n)
    n = re.sub(r"\s+-\s+.*$", "", re.sub(r"^the\s+", "", n.strip(), flags=re.I))
    n = re.sub(r"\s+", " ", n).strip(" ,.")
    for _ in range(6):
        m = rx.sub("", n).rstrip(" ,.")
        if m == n or not m:
            break
        n = m
    return n


def _norm(s):
    return re.sub(r"[.,]", "", s.lower()).replace("'s", "").strip()


# the same word, somebody else
NOT = {"INTC": re.compile(r"\b(canadian|u\.?s\.?|ex-?|former|russian|ukrainian|military|israeli|iranian|defen[cs]e|foreign|new) intel\b|\bintel (chiefs?(?! exec)|officials?|officers?|reports?|agenc|assess|shar|brief|source|community|leak)", re.I), "AAPL": re.compile(r"\b(big apple|apple (?:cider|picking|orchards?|growers?|farm|harvest))\b", re.I),
       "AMZN": re.compile(r"\bamazon (?:river|rain ?forest|basin|jungle|tribe|deforestation|fund|forest)", re.I), "SONY": re.compile(r"\bsony open\b", re.I), "ORCL": re.compile(r"\boracle of omaha\b", re.I)}


class Finder:
    """names: {ticker: name}, largest company first"""

    def __init__(self, names):
        self.set = set(names)
        self.sure, self.soft = {}, {}
        short, legal = {}, {}
        for t, n in names.items():
            full, s = cut(n, LEGAL), cut(n, TAIL)
            legal.setdefault(_norm(full), []).append(t)
            short.setdefault(_norm(s), {}).setdefault(_norm(full), []).append(t)
        for k, ts in legal.items():
            self._put(k, ts[0])
        for k, by in short.items():
            if len(by) == 1:
                self._put(k, next(iter(by.values()))[0])
        for t, l in ALSO.items():
            if t in self.set:
                for a in l.split("|"):
                    self.sure[_norm(a)] = t
        self.longest = max((k.count(" ") + 1 for k in list(self.sure) + list(self.soft)), default=1)

    def _put(self, k, t):
        if len(k) < 3 or k.isdigit():
            return
        if k in NEVER:
            return
        d = self.soft if k in WORDS or (" " not in k and len(k) < 4) else self.sure
        d.setdefault(k, t)

    def find(self, s):
        out = []

        def add(t):
            if t == "GOOG":
                t = "GOOGL"
            if t in NOT and NOT[t].search(s):
                return
            if t and t not in out:
                out.append(t)
        for m in LINK.finditer(s):
            t = (m.group(1) or m.group(2) or m.group(3)).replace("-", ".")
            if t in self.set and not (m.group(1) and ":" not in m.group(0) and (t in CAPS or len(t) < 2)):
                add(t)
        if sum(c.islower() for c in s) > sum(c.isupper() for c in s):
            for w in re.findall(r"\b[A-Z]{3,5}\b", s):
                if w not in CAPS and w in self.set:
                    add(w)
        ws = [(m.group(0), m.start(), m.end()) for m in WORD.finditer(s)]
        i = 0
        while i < len(ws):
            w = ws[i][0]
            step = 1
            if w[0].isupper() or w[0].isdigit() or (w[0].islower() and any(c.isupper() for c in w)):
                for n in range(min(self.longest, len(ws) - i), 0, -1):
                    raw = s[ws[i][1]:ws[i + n - 1][2]]
                    if n > 1 and re.search(r"[:;|,?!]", raw.replace(", Inc", "")):
                        continue
                    k = _norm(raw)
                    t = self.sure.get(k)
                    if t in BROKERS and (VOICE.match(s[ws[i + n - 1][2]:].lstrip()) or PMI.search(s)):
                        step = n
                        break
                    if t and not (n == 1 and i + 1 < len(ws) and ws[i + 1][0] in ("River", "Lane", "Pie", "Rainforest", "Basin", "Jungle", "Jam", "Cider", "Orchard")):
                        add(t)
                        step = n
                        break
                    t = self.soft.get(k)
                    if t and STOCK.match(s[ws[i + n - 1][2]:].lstrip() if not raw.endswith("'s") else s[ws[i + n - 1][2]:].lstrip()):
                        add(t)
                        step = n
                        break
            i += step
        return out


class Funds:
    """names: {ticker: full name} of the funds. A fund counts by its full name, by its ticker after $ or its exchange, or by its ticker in
    capitals in a headline that speaks of a fund; the handful everyone knows by ticker alone count wherever they stand."""
    KNOWN = frozenset("SPY QQQ VOO VTI IWM GLD SLV TLT SMH SOXX SOXL TQQQ SQQQ IBIT ARKK SCHD JEPI JEPQ IVV SGOV XLE XLF XLK XBI KRE EEM FXI KWEB UVXY SOXS USO BITO QQQM VXUS VYM".split())
    TALK = re.compile(r"\bETFs?\b|\bfunds?\b", re.I)

    def __init__(self, names):
        self.set = set(names)
        self.full = {}
        for t, n in names.items():
            k = _norm(cut(n, re.compile(r"[\s,]+(etf|fund|trust|shares|lp)\.?$", re.I)))
            if k.count(" ") >= 1 and len(k) >= 9:
                self.full.setdefault(k, t)
        self.first = {}
        for k in self.full:
            self.first.setdefault(k.split(" ")[0], []).append(k)

    def find(self, s):
        out = []
        for m in LINK.finditer(s):
            t = m.group(1) or m.group(2) or m.group(3)
            if t in self.set and (m.group(1) is None or ":" in m.group(0) or self.TALK.search(s)):
                out.append(t)
        mixed = sum(c.islower() for c in s) > sum(c.isupper() for c in s)
        if mixed:
            talk = self.TALK.search(s)
            for w in re.findall(r"\b[A-Z]{3,5}\b", s):
                if w in self.set and (w in self.KNOWN or talk and w not in CAPS and w not in ("ETF", "ETFS")):
                    out.append(w)
        low = _norm(s) + " "
        for w in set(low.split()):
            for k in self.first.get(w, ()):
                if k + " " in low and self.TALK.search(s):
                    out.append(self.full[k])
        return [t for t in dict.fromkeys(out) if t not in ("XRP", "SOL", "BTC", "ETH", "DOGE", "ADA", "LTC", "DAX")]      # the coin or the index, not the fund


def themes_of(s):
    return [k for k, rx in THEMES.items() if rx.search(s)]
