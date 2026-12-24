"""is_rules - the thirteen styles in words: whose idea each rule is, where it was said, and what is our own translation. No code runs here.

how   own       the investor's own words, read in the original document
      quoted    the investor's own words, read where someone else quotes or summarises them
      reported  told by someone else (a biography, a course, a student)
      ours      our translation of a loose idea into something that can be measured"""

FAMILIES = (("owners", "Owners of businesses", "Buy a share of a company below what it is worth; the price chart hardly matters."),
            ("tape", "Readers of the tape", "Buy what is already rising out of a base; the price and the volume decide."),
            ("macro", "Every market", "Stocks, bonds, gold, commodities and currencies, long and short, or an even mix of all of them."))

STYLES = {
    "buffett": {
        "name": "Buffett", "who": "Warren Buffett", "family": "owners", "file": "Berkshire Hathaway",
        "idea": "Buy a few very good businesses at a fair price, hold them for years, keep Treasury bills when nothing is cheap enough.",
        "assets": "US stocks", "holds": "Up to 10, a tenth of the money in each", "cash": "Whatever finds no cheap business waits in Treasury bills", "falls": "Never bets on falls", "time": "Years",
        "cannot": "His judgement of managers, how lasting a company’s advantage is, and whether he understands the business.",
        "ours": "Return on equity of 15% in every known year and 20% on average (he quoted these figures in 1987 for a study, not as a rule). Value is ten years of owner earnings discounted at 9%, with growth capped at 10%. Buy under three quarters of it, sell above 130%.",
        "rules": {
            "good business, fair price": ["A very good business at a fair price", "Letter to shareholders, 1989; the four tests, letter of 1977; owner earnings, letter of 1986; margin of safety, letter of 1992", "own"],
            "cheaper still": ["A lower price on a good business is good news", "Letter to shareholders, 1977; Owner’s Manual", "own"],
            "business weakened": ["Hold only while the return on equity is satisfactory", "Letter to shareholders, 1987", "own"],
            "too much debt": ["Good returns without undue debt", "Letter to shareholders, 1979; acquisition criteria, 2001 report", "own"],
            "price far above value": ["Sell when the market overvalues the business", "Letter to shareholders, 1987", "own"]}},
    "druckenmiller": {
        "name": "Druckenmiller", "who": "Stanley Druckenmiller", "family": "macro", "file": "Duquesne (Druckenmiller)",
        "idea": "Follow the money the central bank supplies. When it gets easier, own a few fast growers in size; when it tightens, hide or bet against the market.",
        "assets": "US growth stocks, sector funds, long Treasuries, gold, the dollar", "holds": "A handful of big positions", "cash": "Yes, when neither side is clear", "falls": "Yes, the S&P 500, when money is tight and the trend is down", "time": "Months to three years",
        "cannot": "His picture of the world 18 months out, his network of analysts, and conviction.",
        "ours": "Money is easy on three of four readings: the 2-year yield and the credit spread lower than six months ago, the Fed’s rate lower than a year ago, the Fed’s balance sheet growing. Two are enough while the market is in an uptrend.",
        "rules": {
            "growth speeding up, money easy": ["Liquidity moves the market; put the eggs in a few baskets", "Lost Tree Club talk, January 2015", "own"],
            "ride the easing": ["The Fed and liquidity move the overall market, not earnings", "Lost Tree Club talk, January 2015", "own"],
            "where the money hides": ["Go where the trend is when stocks are not the place", "The New Market Wizards, 1992", "quoted"],
            "against the market": ["Bet against the market when money tightens", "The New Market Wizards, 1992", "quoted"],
            "liquidity turned": ["Sell when the reason for owning it changes", "Interview with The Hustle, 2021; Norges Bank podcast, 2024", "own"],
            "the reason changed": ["Sell when the reason for owning it changes, never on a price stop", "Interview with The Hustle, 2021; Norges Bank podcast, 2024", "own"],
            "leadership lost": ["Leadership narrows before trouble", "Norges Bank podcast, November 2024", "own"]}},
    "soros": {
        "name": "Soros", "who": "George Soros", "family": "macro", "file": "Soros Fund Management",
        "idea": "Rising prices can feed themselves. Join a boom once it has survived a test, leave when it tires, bet against it when it breaks.",
        "assets": "Sector, country, currency, gold, oil and bond funds, bitcoin", "holds": "Up to 5 themes, smaller when they swing more", "cash": "Yes, when no boom passes", "falls": "Yes, a boom that has broken", "time": "As long as the loop feeds itself",
        "cannot": "The “prevailing bias”, his feel for a turning point. Only its footprints in price and debt can be measured.",
        "ours": "A boom is a strong year that includes a real setback, a new high after it and a faster second half. Debt growing in the sector’s companies makes the position larger. Twilight is a falling quarter or a close under the 200-day average.",
        "rules": {
            "boom that passed its test": ["Prices and fundamentals feed each other; a boom that passes its test grows stronger", "Lecture on financial markets, October 2009", "own"],
            "it keeps proving itself": ["Add as the trend proves itself", "The Alchemy of Finance, 1987, the 1985 trading diary", "quoted"],
            "the bubble breaks": ["Booms rise slowly and fall fast", "Lecture on financial markets, October 2009", "own"],
            "twilight": ["In the twilight people keep playing although they no longer believe", "Lecture on financial markets, October 2009", "own"],
            "the bust has run": ["Compare what happens with what should have happened", "Peltz, The New Investment Superstars, 2001", "quoted"]}},
    "livermore": {
        "name": "Livermore", "who": "Jesse Livermore", "family": "tape", "file": None,
        "idea": "Wait for a leader to pass its old high for good, start small, add only while it pays, take the first small loss.",
        "assets": "Leading US stocks; the S&P 500 short in a falling market", "holds": "Up to 5, each built in five equal lots", "cash": "Often: half of each win is put aside and stays aside", "falls": "Yes, the S&P 500 through a three-month low", "time": "While it acts right",
        "cannot": "His feel for how a stock “acts”.",
        "ours": "His three and six points on a $30 stock become one and two average days’ range. The leading groups are the strongest fifth of industries.",
        "rules": {
            "leader through its pivot": ["Buy a leader when it passes its pivotal point", "How to Trade in Stocks, 1940, chapters III and V", "own"],
            "add only when it pays": ["Add at a better price only, never average a loss", "How to Trade in Stocks, 1940, chapters I and VI", "own"],
            "market through its low": ["Trade with the main trend, both ways", "How to Trade in Stocks, 1940, chapter I", "own"],
            "ten percent against it": ["Never lose more than ten percent on a trade", "Smitten, Trade Like Jesse Livermore, 2005: Smitten’s summary, not found in Livermore’s own book", "reported"],
            "the pivot failed": ["Weak follow-through after a pivot is a danger sign", "How to Trade in Stocks, 1940, chapter V", "own"],
            "danger signal": ["Step aside after an abnormal one-day fall", "How to Trade in Stocks, 1940, chapter II", "own"],
            "last reaction broken": ["The uptrend ends when the last reaction’s low gives way", "How to Trade in Stocks, 1940, the rules for his record", "own"],
            "the fall is over": ["Cover when the market stops acting as it should", "How to Trade in Stocks, 1940, chapter I", "own"]}},
    "wyckoff": {
        "name": "Wyckoff", "who": "Richard Wyckoff", "family": "tape", "file": None,
        "idea": "Find a base where big buyers gather stock, buy when it leaves with strength, risk one to make three.",
        "assets": "US stocks", "holds": "Up to 10, half at the start and half on a quiet pullback", "cash": "Yes, when the market itself trends down", "falls": "He did; this version leaves short sales of single stocks out", "time": "Weeks to a full advance",
        "cannot": "What big buyers intend. Labels such as spring and test are judgement calls that had to be given fixed definitions.",
        "ours": "At least seven of the nine buying tests, the base and the three-to-one among them. The target is the base’s height times up to three, by its length.",
        "rules": {
            "leaves its base with strength": ["Nine buying tests say the base is finished", "Pruden, The Three Skills of Top Trading, 2007, after Wyckoff’s course", "reported"],
            "last point of support": ["Add at the last point of support", "Wyckoff Analytics’ teaching of the method", "reported"],
            "under the stop": ["Every order carries a stop", "How I Trade and Invest in Stocks and Bonds, 1920s, chapter II", "own"],
            "target met, supply appears": ["Sell when the target is met and rallies lose volume", "Pruden, 2007, the nine selling tests", "reported"],
            "selling tests": ["Nine selling tests say the rise is tired", "Pruden, The Three Skills of Top Trading, 2007", "reported"]}},
    "burry": {
        "name": "Burry", "who": "Michael Burry", "family": "owners", "file": None,
        "idea": "Buy cheap companies nobody wants while they hold a low, cut them if the low breaks, sell into a quick jump.",
        "assets": "US stocks outside finance", "holds": "Up to 15, equal sizes", "cash": "Little by choice; what finds no bargain waits in bills", "falls": "Not in these rules: his 2005 bet against mortgages was a one-off built on private contracts", "time": "Usually under two years",
        "cannot": "His reading of footnotes and his sense of what others find repulsive.",
        "ours": "Cheap means the cheapest fifth of its sector on enterprise value to EBITDA. Holding a low means the 52-week low is at least 20 sessions old.",
        "rules": {
            "cheap, hated, holding its low": ["Unpopular, cheap on EV/EBITDA, near a low that has held", "MSN Money strategy column, 2000, posted again by him in December 2025", "own"],
            "broke to a new low": ["Cut the loss when it breaks to a new low", "MSN Money strategy column, 2000", "own"],
            "a quick half": ["Not afraid to sell after a quick 40 to 50 percent", "MSN Money strategy column, 2000", "own"],
            "polished up": ["Buy when it looks like road kill, sell once polished up", "MSN Money strategy column, 2000", "own"],
            "two years without it working": ["High turnover: most holdings last under two years", "MSN Money strategy column, 2000", "own"]}},
    "graham": {
        "name": "Graham", "who": "Benjamin Graham", "family": "owners", "file": None,
        "idea": "Buy thirty statistically cheap, half debt-free companies, sell on a 50% gain or after two years, never leave bonds out.",
        "assets": "US stocks and Treasury notes", "holds": "Up to 30 stocks", "cash": "Between a quarter and three quarters stays in Treasury notes", "falls": "Never", "time": "Up to two calendar years",
        "cannot": "Almost nothing: this is the easiest style to turn into rules.",
        "ours": "How far stocks go between 25% and 75% depends on how many bargains there are; he said so without giving a formula.",
        "rules": {
            "cheap and half its own money": ["A low price to earnings and assets at least half paid for by owners", "Medical Economics interview, 1976", "quoted"],
            "never under a quarter in bonds": ["Never less than a quarter nor more than three quarters in stocks", "The Intelligent Investor, chapter 4; interview of 1976", "own"],
            "up by half": ["Sell when it is up 50 percent", "Medical Economics interview, 1976", "quoted"],
            "two years are up": ["Or at the end of the second calendar year, whatever the price", "Medical Economics interview, 1976", "quoted"],
            "back to the mix": ["Back to the chosen mix", "The Intelligent Investor, chapter 4", "quoted"]}},
    "lynch": {
        "name": "Lynch", "who": "Peter Lynch", "family": "owners", "file": None,
        "idea": "Buy steady growers whose growth rate is well above their price to earnings, hold as long as the story holds.",
        "assets": "US stocks outside finance", "holds": "Up to 10", "cash": "No market timing; what finds no idea waits in bills", "falls": "Never", "time": "As long as the story holds",
        "cannot": "The story itself and what you notice in the shops.",
        "ours": "Growth of 10 to 30% a year over at least three years. Growth plus dividend at least one and a half times the price to earnings (he liked two). Debt no more than 35% of capital.",
        "rules": {
            "growth at half its price": ["Growth plus dividend against the price to earnings", "One Up on Wall Street, 1989", "quoted"],
            "down a quarter, story whole": ["Buy more when it is down and the story is intact", "One Up on Wall Street, 1989; PBS interview, 1996", "own"],
            "the story broke": ["Sell when the story breaks, not on a stop order", "One Up on Wall Street, 1989", "quoted"],
            "goods pile up": ["Inventories growing faster than sales are a red flag", "One Up on Wall Street, 1989", "quoted"],
            "price ran ahead of earnings": ["Sell when the price runs far ahead of the earnings line", "One Up on Wall Street, 1989", "quoted"]}},
    "greenblatt": {
        "name": "Greenblatt", "who": "Joel Greenblatt", "family": "owners", "file": "Gotham (Greenblatt)",
        "idea": "Rank companies by how cheap and how good they are, buy the best on both, replace each after a year.",
        "assets": "US stocks outside finance, utilities and property", "holds": "About 30, three new ones a month", "cash": "Always invested", "falls": "Never", "time": "One year",
        "cannot": "Nothing important. He also ran a concentrated fund that no formula describes.",
        "ours": "The 1,500 largest companies instead of 3,500, so every name is easy to trade.",
        "rules": {
            "good and cheap on both ranks": ["The magic formula: earnings yield plus return on capital", "The Little Book That Beats the Market, 2005", "reported"],
            "the year is up": ["Hold one year, then replace", "The Little Book That Beats the Market, 2005", "reported"]}},
    "oneil": {
        "name": "O’Neil", "who": "William O’Neil", "family": "tape", "file": None,
        "idea": "Buy the fastest growers as they break out of a base in a healthy market, cut every loss at 8%.",
        "assets": "US growth stocks", "holds": "Up to 5, a fifth of the money in each", "cash": "Most of the time: very few stocks pass everything at once", "falls": "Not in this version", "time": "Weeks to months",
        "cannot": "New products, the quality of a chart pattern, and his own rating service.",
        "ours": "Relative strength is our own percentile of twelve-month returns with the last quarter counted twice. A new high out of a base of seven weeks or more stands in for his patterns.",
        "rules": {
            "CAN SLIM breakout": ["CAN SLIM: growth, a new high on volume, leadership, a healthy market", "How to Make Money in Stocks, 1988 and later", "reported"],
            "eight percent loss": ["Cut every loss at 7 to 8 percent", "AAII Journal article, January 2004", "own"],
            "a quarter up": ["Take many profits at 20 to 25 percent", "AAII Journal article, January 2004", "own"],
            "leader loses its 50-day line": ["Hold a stock that rose 20% within three weeks for at least eight", "AAII Journal article, January 2004", "own"],
            "market turned": ["Raise cash when the market turns", "How to Make Money in Stocks", "reported"],
            "no longer a leader": ["Sell when relative strength drops under 70", "AAII Journal article, January 2004", "own"]}},
    "dalio": {
        "name": "Dalio", "who": "Ray Dalio", "family": "macro", "file": "Bridgewater",
        "idea": "Nobody knows what comes next, so spread the risk evenly over rising and falling growth and inflation, and rebalance.",
        "assets": "Stocks, Treasuries, inflation-linked, corporate and emerging bonds, gold, commodities", "holds": "Eight funds, always", "cash": "None", "falls": "Never", "time": "For good",
        "cannot": "Bridgewater’s other fund, which does forecast; its signals are secret.",
        "ours": "Risk is each fund’s own swing over the past year; how they move together is left out. No borrowing, so the return is lower than his version’s.",
        "rules": {
            "even risk in every weather": ["A quarter of the risk to each of four economic weathers", "The All Weather Story, Bridgewater", "own"],
            "back to even risk": ["Sell what rose, buy what fell", "Told by Tony Robbins in Money: Master the Game, 2014", "reported"]}},
    "jones": {
        "name": "Tudor Jones", "who": "Paul Tudor Jones", "family": "macro", "file": "Tudor (Jones)",
        "idea": "Play defence first: own nothing under its 200-day average, look for five to one, leave when nothing happens.",
        "assets": "Funds of stocks, Treasuries, gold, silver, oil, currencies, bitcoin", "holds": "Up to 6, one percent of the money at risk in each", "cash": "Yes, everything under its 200-day average is out", "falls": "He does; this version only steps aside", "time": "Days to months",
        "cannot": "His feel for a turn inside the day.",
        "ours": "The way up is measured to the year’s high or a year’s ordinary swing. One percent at risk is our figure; no figure of his was found.",
        "rules": {
            "turn with five to one": ["Look for five to one", "Interview in Tony Robbins’ Money: Master the Game, 2014", "quoted"],
            "under the 200-day line": ["Get out of anything under its 200-day average", "Interview in Tony Robbins’ Money: Master the Game, 2014", "quoted"],
            "time stop": ["Out when the expected move does not come, even without a loss", "Market Wizards, 1989", "quoted"]}},
    "turtles": {
        "name": "The Turtles", "who": "Richard Dennis and William Eckhardt", "family": "macro", "file": None,
        "idea": "Buy every breakout, sell every breakdown, size by how much the market moves, let the few big trends pay for the many small losses.",
        "assets": "Funds of stocks, bonds, metals, energy, farm goods, currencies, bitcoin", "holds": "Up to 12 units one way", "cash": "Flat without a signal", "falls": "Yes, the mirror image", "time": "Weeks to months",
        "cannot": "Nothing: the purest set of rules here.",
        "ours": "They traded futures with borrowed money. Here it is funds without borrowing, a fifth of their size, on closing prices.",
        "rules": {
            "55-day breakout": ["System 2: every 55-day breakout", "The original Turtle rules, 2003", "reported"],
            "20-day breakout": ["System 1: a 20-day breakout, skipped if the last one won", "The original Turtle rules, 2003", "reported"],
            "half an N further": ["Add a unit every half an average day’s range", "The original Turtle rules, 2003", "reported"],
            "two N against it": ["Out at two average days’ range against you", "The original Turtle rules, 2003", "reported"],
            "opposite breakout": ["Out at the opposite 10- or 20-day extreme", "The original Turtle rules, 2003", "reported"]}},
}
ALL = {"left the exchange": ["The shares stopped trading (taken over, merged or failed)", "", "ours"]}
LEFT_OUT = (("Jim Simons", "his signals are secret, so any “Simons style” would be invented"), ("Charlie Munger and Bill Ackman", "too close to Buffett to add a different answer"), ("Carl Icahn", "his edge is forcing change, which cannot be copied"),
            ("Nassim Taleb", "needs a history of option prices the system does not have"), ("Ed Seykota", "the Turtles are the same idea with published rules"), ("Howard Marks and Jim Chanos", "they say when to be careful and what to avoid, not what to buy"),
            ("John Templeton", "needs years of country valuations from a dependable source"), ("Philip Fisher", "most of his fifteen points are judgement"))
WHY_ADDED = (("Graham", "cheap by the numbers, always with bonds"), ("Lynch", "growth set against price"), ("Greenblatt", "a formula with no judgement at all"), ("O’Neil", "growth and momentum together"), ("Dalio", "no forecast, every asset"),
             ("Tudor Jones", "defence first, across markets"), ("the Turtles", "pure trend following, long and short"))


def rule(style, name):
    return STYLES[style]["rules"].get(name) or ALL.get(name)
