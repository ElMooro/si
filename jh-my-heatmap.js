/* jh-my-heatmap.js 1.3.2 — My heat map (my-heatmap.html): Khalid's own picks (stocks, funds, crypto, any asset), GO-icon sized tiles packed
 * edge to edge, price + 1W / 1M / 1Q / 6M / 1Y change, strongest first by the period he picks, S&P 500 always pinned first (his standing rule).
 * Prices: the site's data proxy (/yf-ohlc warehouse first then Yahoo, /ohlc warehouse, /quotes live snapshot). Real data only, nothing made up.
 * The list is saved in this browser (localStorage jh_myheat) and, when signed in, to his account through the nav drawer's /userdata sync
 * (window.__jhUserSync, key "myheat"), so it follows him to every device and the Windows app. Share link ?s=SPY,QQQ carries a list anywhere.
 * 1.1.0 (his Dec 17 ask): 54 picks to fill the page, no title line, a pen on each tile to swap it for any asset, and beside each time frame the
 * net institutional flow (money in minus money out) with adding / dumping: funds = creations minus redemptions (justhodl-etf-universe), the
 * S&P 500 = its four big index funds, coins = their US spot funds, stocks = ETF creations passed through to the stock (1W, 1M, 6M, 1Y) and
 * 13F managers' net buying in the latest filed quarter (1Q; justhodl-institutions). Where none of these exists the cell says so.
 * 1.2.0 (his Dec 17 21:55 UTC ask): drag a tile to move it (mouse, or press and hold on a phone) and it stays where he put it (saved to his
 * account as "My order", the S&P 500's spot included); sort by My order, Performance or Money flow (net institutional dollars in the chosen
 * period); Treasury yields as tiles (US1M .. US30Y: FRED constant maturity DGS*, with the CBOE yield indexes ^FVX ^TNX ^TYX when newer),
 * shown as the yield with changes in basis points and money flow from the Treasury funds of the same maturity.
 * 1.3.2: the add box also reads the shared standard-names table (jh-std-names.js): "ice boa semiworst", "hy ytw", "es1!", "us10y" ...
 * 1.3.1: names for every group symbol, Treasury rows only for Treasury searches ("unemployment rate" and "high yield" no longer list
 *   Treasury yields first), and a blank money-flow cell for series that have no fund money (rates, indexes, currencies).
 * 1.3.0 (his Dec 17 23:54 UTC ask): any metric in his system can be added. The add box also searches the site's search library (jh-search-lib.js,
 * ~2.4M series: FRED incl. ICE BofA, the data library, EIA, Cboe, official yields, futures, forex, world indexes) and standard names
 * (DXY -> DX-Y.NYB, ES1! -> ES=F, EURUSD -> EURUSD=X, HYOAS ...). Series ids (fred:, lib:, eia: ...) read /series (and /fred);
 * levels (indexes, yields, spreads, economy) show their own unit: rates and spreads in basis points, other percents in points, series that
 * cross zero as a difference, the rest in %; colours scale to each series' usual move; a period shorter than a series' release step is blank.
 * DXY, ICE BofA credit, futures and world indexes show money flow from the funds that track them. More groups: dollar, credit, rates,
 * volatility, futures, world indexes, US economy. */
(function (root) {
  'use strict';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var KEY = 'jh_myheat', BKEY = 'jh_myheat_bars_v1', BARS_TTL = 60 * 60 * 1000;
  /* id, label, amount, unit, colour span (% at full colour) */
  var PERIODS = [['1w', '1W', 7, 'd', 8], ['1m', '1M', 1, 'm', 15], ['1q', '1Q', 3, 'm', 25], ['6m', '6M', 6, 'm', 40], ['1y', '1Y', 12, 'm', 60]];
  var PIN = { s: '^GSPC', n: 'S&P 500', m: 'index' };
  var CRYPTO = /^(BTC|ETH|SOL|XRP|BNB|DOGE|ADA|AVAX|LINK|DOT|LTC|BCH|TRX|TON|SHIB|XLM|ATOM|NEAR|UNI|AAVE|SUI|APT|ARB|OP|HBAR|ICP|FIL|ETC|XMR|PEPE|RNDR|RENDER|INJ|TAO|HYPE|ONDO|SEI|TIA|MKR|ALGO|VET|POL|MATIC|KAS|STX|IMX|GRT|LDO|JUP|WIF|BONK|FET|CRO|OKB|LEO|XTZ|EOS|SAND|MANA|AXS|FLOW|CHZ|EGLD|QNT|THETA|RUNE|ENA|PENDLE|PYTH|ZEC|DASH)$/;
  var OLD_STARTER = ['QQQ', 'DIA', 'IWM', 'NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL', 'META', 'AVGO', 'TSLA', 'JPM', 'XLK', 'XLF', 'XLE', 'XLV', 'GLD', 'SLV', 'TLT', 'HYG', 'EEM', 'BTCUSD', 'ETHUSD', 'SOLUSD'];
  var STARTER = OLD_STARTER.concat(['LLY', 'V', 'MA', 'WMT', 'COST', 'ORCL', 'NFLX', 'AMD', 'PLTR', 'BRK.B', 'UNH', 'XOM', 'XLC', 'XLY', 'XLI', 'XLU', 'XLP', 'SMH', 'GDX', 'USO', 'CPER',
    'EFA', 'EWJ', 'FXI', 'INDA', 'IEF', 'LQD', 'XRPUSD', 'BNBUSD', 'DOGEUSD']);
  /* where net institutional flow is read for what is not a fund or a stock: the S&P 500's big index funds, each coin's US spot funds */
  var FLOW_FUNDS = { '^GSPC': ['SPY', 'IVV', 'VOO', 'SPYM'], BTC: ['IBIT', 'FBTC', 'GBTC', 'BTC', 'ARKB', 'BITB', 'HODL', 'BRRR', 'EZBC', 'BTCO', 'BTCW'],
    ETH: ['ETHA', 'FETH', 'ETHE', 'ETH', 'ETHW', 'CETH', 'QETH', 'EZET'], SOL: ['BSOL', 'GSOL', 'FSOL', 'VSOL', 'SOEZ'], XRP: ['XRPC', 'GXRP', 'XRPZ', 'XRP', 'TOXR'],
    DOGE: ['GDOG', 'BWOW'], LTC: ['LTCC'] };
  /* period -> sessions of fund flow */
  var FLOW_N = { '1w': 5, '1m': 20, '1q': 60, '6m': 126, '1y': 252 };
  var PACKS = [
    ['Mega caps', ['AAPL', 'MSFT', 'NVDA', 'AMZN', 'GOOGL', 'META', 'AVGO', 'TSLA', 'BRK.B', 'JPM', 'LLY', 'V', 'WMT', 'ORCL', 'NFLX']],
    ['Sector funds', ['XLK', 'XLC', 'XLY', 'XLF', 'XLV', 'XLI', 'XLE', 'XLB', 'XLU', 'XLRE', 'XLP', 'SMH']],
    ['Crypto', ['BTCUSD', 'ETHUSD', 'SOLUSD', 'XRPUSD', 'BNBUSD', 'DOGEUSD', 'ADAUSD', 'AVAXUSD', 'LINKUSD', 'LTCUSD']],
    ['Metals and commodities', ['GLD', 'SLV', 'PPLT', 'CPER', 'GDX', 'USO', 'UNG', 'DBA', 'URA']],
    ['World stock markets', ['EFA', 'EEM', 'VGK', 'EWJ', 'FXI', 'INDA', 'EWZ', 'EWG', 'EWU', 'EWY', 'EWT', 'EWW']],
    ['Bonds', ['SHY', 'IEF', 'TLT', 'TIP', 'AGG', 'LQD', 'HYG', 'EMB']],
    ['Treasury yields', ['US1M', 'US3M', 'US6M', 'US1Y', 'US2Y', 'US3Y', 'US5Y', 'US7Y', 'US10Y', 'US20Y', 'US30Y']],
    ['Dollar and currencies', ['DX-Y.NYB', 'fred:DTWEXBGS', 'EURUSD=X', 'JPY=X', 'GBPUSD=X', 'CNY=X', 'AUDUSD=X', 'CAD=X', 'CHF=X', 'MXN=X', 'INR=X', 'KRW=X', 'BRL=X']],
    ['Credit: ICE BofA yields and spreads', ['fred:BAMLH0A0HYM2SYTW', 'fred:BAMLH0A0HYM2EY', 'fred:BAMLH0A0HYM2', 'fred:BAMLH0A1HYBB', 'fred:BAMLH0A2HYB', 'fred:BAMLH0A3HYC', 'fred:BAMLC0A0CMSYTW', 'fred:BAMLC0A0CMEY', 'fred:BAMLC0A0CM', 'fred:BAMLC0A4CBBB', 'fred:BAMLEMCBPIOAS', 'fred:BAMLHE00EHYIOAS']],
    ['Rates, curve and inflation', ['fred:SOFR', 'fred:DFF', 'fred:T10Y2Y', 'fred:T10Y3M', 'fred:T10YIE', 'fred:DFII10', 'fred:MORTGAGE30US', 'fred:IORB', 'fred:T5YIE', 'fred:DFII5']],
    ['Volatility', ['^VIX', '^VIX9D', '^VIX3M', '^VIX6M', '^VVIX', '^MOVE', '^OVX', '^GVZ', '^SKEW', 'lib:deribit/dvol.btc.close']],
    ['Futures', ['ES=F', 'NQ=F', 'YM=F', 'RTY=F', 'CL=F', 'BZ=F', 'NG=F', 'GC=F', 'SI=F', 'HG=F', 'PL=F', 'ZN=F', 'ZB=F', 'ZC=F', 'ZW=F', 'ZS=F', 'BTC=F']],
    ['World stock indexes', ['^NDX', '^DJI', '^RUT', '^N225', '^GDAXI', '^FTSE', '^FCHI', '^STOXX50E', '^HSI', '000001.SS', '^KS11', '^BSESN', '^GSPTSE', '^AXJO', '^BVSP']],
    ['US economy and liquidity', ['fred:UNRATE', 'fred:PAYEMS', 'fred:ICSA', 'fred:CPIAUCSL', 'fred:CPILFESL', 'fred:INDPRO', 'fred:RSAFS', 'fred:HOUST', 'fred:UMCSENT', 'fred:M2SL', 'fred:WALCL', 'fred:RRPONTSYD', 'fred:WTREGEN', 'fred:NFCI', 'fred:STLFSI4']]
  ];
  /* Treasury yields: symbol -> [FRED constant maturity series, name, fund group]; ^FVX ^TNX ^TYX are the CBOE yield indexes for 5Y, 10Y, 30Y */
  var TSY = { US1M: ['DGS1MO', '1-month Treasury bill', 'bills'], US3M: ['DGS3MO', '3-month Treasury bill', 'bills'], US6M: ['DGS6MO', '6-month Treasury bill', 'bills'],
    US1Y: ['DGS1', '1-year Treasury', 'short'], US2Y: ['DGS2', '2-year Treasury note', 'short'], US3Y: ['DGS3', '3-year Treasury note', 'mid'], US5Y: ['DGS5', '5-year Treasury note', 'mid'],
    US7Y: ['DGS7', '7-year Treasury note', 'ten'], US10Y: ['DGS10', '10-year Treasury note', 'ten'], US20Y: ['DGS20', '20-year Treasury bond', 'long'], US30Y: ['DGS30', '30-year Treasury bond', 'long'] };
  var TSY_ORDER = ['US1M', 'US3M', 'US6M', 'US1Y', 'US2Y', 'US3Y', 'US5Y', 'US7Y', 'US10Y', 'US20Y', 'US30Y'];
  var TSY_YH = { US5Y: '^FVX', US10Y: '^TNX', US30Y: '^TYX' };
  /* the chart page knows these names (live CBOE / Treasury curve); the others open their FRED series */
  var TSY_CHART = { US2Y: 'US02Y', US5Y: 'US05Y', US10Y: 'US10Y', US20Y: 'US20Y', US30Y: 'US30Y' };
  /* Treasury funds of about the same maturity, for the money flow beside a yield */
  var TSY_FUNDS = { bills: ['SGOV', 'BIL', 'SHV', 'TBIL'], short: ['SHY', 'VGSH', 'SCHO', 'SPTS'], mid: ['IEI', 'SCHR', 'VGIT', 'SPTI'], ten: ['IEF', 'UTEN'], long: ['TLT', 'VGLT', 'SPTL', 'EDV', 'TLH', 'ZROZ'] };
  var TSY_ALIAS = (function () {
    var a = { '^TNX': 'US10Y', TNX: 'US10Y', '^FVX': 'US5Y', FVX: 'US5Y', '^TYX': 'US30Y', TYX: 'US30Y', UST10Y: 'US10Y', UST2Y: 'US2Y', UST30Y: 'US30Y' };
    TSY_ORDER.forEach(function (k) { var m = k.match(/^US(\d+)([MY])$/); a[TSY[k][0]] = k; a['US0' + m[1] + m[2]] = k; a['UST' + m[1] + m[2]] = k; if (m[2] === 'Y') a[m[1] + 'Y'] = k; });
    return a;
  })();
  /* colour span for a yield change, in basis points */
  var YSPAN = { '1w': 25, '1m': 50, '1q': 75, '6m': 100, '1y': 150 };
  var BY = [['mine', 'My order'], ['perf', 'Performance'], ['flow', 'Money flow']];
  var NAMES = { '^GSPC': 'S&P 500', QQQ: 'Nasdaq 100 fund', DIA: 'Dow 30 fund', IWM: 'Russell 2000 fund', BTCUSD: 'Bitcoin', ETHUSD: 'Ethereum', SOLUSD: 'Solana', XRPUSD: 'XRP', BNBUSD: 'BNB', DOGEUSD: 'Dogecoin', ADAUSD: 'Cardano', AVAXUSD: 'Avalanche', LINKUSD: 'Chainlink', LTCUSD: 'Litecoin',
    GLD: 'Gold fund', SLV: 'Silver fund', TLT: '20+ year Treasuries', HYG: 'High yield bonds', EEM: 'Emerging markets', XLK: 'Technology', XLF: 'Financials', XLE: 'Energy', XLV: 'Health care', XLC: 'Communication', XLY: 'Consumer discretionary', XLI: 'Industrials', XLB: 'Materials', XLU: 'Utilities', XLRE: 'Real estate', XLP: 'Consumer staples', SMH: 'Semiconductors' };

  /* 1.3.0: any data series in the system is a pick. Library ids keep their provider prefix and their case (fred:BAMLH0A0HYM2SYTW,
     lib:dol/ar539.AK.iur, official-yields:ea-aaa-10y-ecb ...); prices come from the data proxy's /series (warehouse) and, for FRED, /fred */
  [['DX-Y.NYB', 'US Dollar Index (DXY)'], ['^VIX', 'Cboe Volatility Index'], ['^VVIX', 'VIX of VIX'], ['^VIX3M', '3-month VIX'], ['^MOVE', 'ICE BofA MOVE bond volatility'],
    ['ES=F', 'S&P 500 futures'], ['NQ=F', 'Nasdaq 100 futures'], ['YM=F', 'Dow futures'], ['RTY=F', 'Russell 2000 futures'], ['CL=F', 'WTI crude oil futures'], ['BZ=F', 'Brent crude futures'],
    ['NG=F', 'Natural gas futures'], ['GC=F', 'Gold futures'], ['SI=F', 'Silver futures'], ['HG=F', 'Copper futures'], ['PL=F', 'Platinum futures'], ['ZN=F', '10-year note futures'], ['ZB=F', '30-year bond futures'],
    ['^NDX', 'Nasdaq 100'], ['^DJI', 'Dow Jones Industrial Average'], ['^RUT', 'Russell 2000'], ['^N225', 'Nikkei 225'], ['^GDAXI', 'Germany DAX'], ['^FTSE', 'UK FTSE 100'], ['^HSI', 'Hang Seng'],
    ['^FCHI', 'France CAC 40'], ['^STOXX50E', 'Euro Stoxx 50'], ['000001.SS', 'Shanghai Composite'], ['^KS11', 'Korea KOSPI'], ['^BSESN', 'India Sensex'], ['^GSPTSE', 'Canada TSX'], ['^AXJO', 'Australia ASX 200'], ['^BVSP', 'Brazil Bovespa'],
    ['EURUSD=X', 'Euro in US dollars'], ['JPY=X', 'US dollar in Japanese yen'], ['GBPUSD=X', 'British pound in US dollars'], ['CNY=X', 'US dollar in Chinese yuan'], ['AUDUSD=X', 'Australian dollar in US dollars'],
    ['CAD=X', 'US dollar in Canadian dollars'], ['CHF=X', 'US dollar in Swiss francs'], ['MXN=X', 'US dollar in Mexican pesos'], ['INR=X', 'US dollar in Indian rupees'], ['KRW=X', 'US dollar in Korean won'], ['BRL=X', 'US dollar in Brazilian reais'],
    ['^VIX9D', '9-day VIX'], ['^VIX6M', '6-month VIX'], ['^OVX', 'Crude oil volatility (OVX)'], ['^GVZ', 'Gold volatility (GVZ)'], ['^SKEW', 'Cboe SKEW tail risk index'],
    ['ZC=F', 'Corn futures'], ['ZW=F', 'Wheat futures'], ['ZS=F', 'Soybean futures'], ['BTC=F', 'CME bitcoin futures'], ['BRK.B', 'Berkshire Hathaway'],
    ['fred:BAMLH0A0HYM2SYTW', 'ICE BofA US High Yield Index Semi-Annual Yield to Worst'], ['fred:BAMLH0A0HYM2', 'ICE BofA US High Yield spread (OAS)'], ['fred:BAMLC0A0CM', 'ICE BofA US Corporate spread (OAS)']
  ].forEach(function (x) { if (!NAMES[x[0]]) NAMES[x[0]] = x[1]; });
  var SERIES_PREFIX = /^(fred|lib|regionalfed|defillama|ustpar|calc|nyfed|eurostat|ecb|oecd|bis|bisfx|imf|cboeindex|boj|statcan|worldbank|ofr|ofr-fsi|ofr-hfm|ofr-bsrm|ofr-site|bls|census|census-us|bea|treasury|boe|eia|te|te-mirror|te-feed|chicagofed|clevelandfed|atlantafed|cboe|cftc|dbnomics|banxico|snb|bcb|official-yields|tic|kr-ecos|taiwan-moea|peru-copper|cl-datos|hk-data|nasa|occ|dol|finra|eiopa|gleif|gdelt|fed-board|cryptoquant|coinmetrics|fmp|quiver|benzinga|indicator-bus|nyfed-research|sec-edgar|sec-midas|sec-dera|sec-bulk)$/;
  /* standard names people type (TradingView style) -> the symbol the data has; only names that are not also a listed stock */
  var ALIAS = { DXY: 'DX-Y.NYB', USDX: 'DX-Y.NYB', '^DXY': 'DX-Y.NYB', VIX: '^VIX', VVIX: '^VVIX', VIX3M: '^VIX3M', NDX: '^NDX', NAS100: '^NDX', DJI: '^DJI', US30: '^DJI', RUT: '^RUT',
    US2000: '^RUT', SPX500: '^GSPC', N225: '^N225', NI225: '^N225', NIKKEI: '^N225', JP225: '^N225', DE40: '^GDAXI', GER40: '^GDAXI', UKX: '^FTSE', UK100: '^FTSE', FTSE: '^FTSE', HSI: '^HSI', HK50: '^HSI',
    FR40: '^FCHI', SX5E: '^STOXX50E', EU50: '^STOXX50E', KOSPI: '^KS11', SENSEX: '^BSESN', SHCOMP: '000001.SS', '^SHCOMP': '000001.SS', IBOV: '^BVSP', TSX: '^GSPTSE', XJO: '^AXJO',
    XAUUSD: 'GC=F', XAGUSD: 'SI=F', USOIL: 'CL=F', UKOIL: 'BZ=F', BRENT: 'BZ=F', NATGAS: 'NG=F', XPTUSD: 'PL=F', ES1: 'ES=F', NQ1: 'NQ=F', YM1: 'YM=F', RTY1: 'RTY=F', CL1: 'CL=F', GC1: 'GC=F', SI1: 'SI=F', HG1: 'HG=F', NG1: 'NG=F', ZN1: 'ZN=F', ZB1: 'ZB=F',
    EURUSD: 'EURUSD=X', GBPUSD: 'GBPUSD=X', USDJPY: 'JPY=X', AUDUSD: 'AUDUSD=X', NZDUSD: 'NZDUSD=X', USDCAD: 'CAD=X', USDCHF: 'CHF=X', USDCNY: 'CNY=X', USDCNH: 'CNH=X', USDMXN: 'MXN=X', USDINR: 'INR=X', USDKRW: 'KRW=X', USDBRL: 'BRL=X', EURJPY: 'EURJPY=X', USDTRY: 'TRY=X',
    HYOAS: 'fred:BAMLH0A0HYM2', IGOAS: 'fred:BAMLC0A0CM', HYYTW: 'fred:BAMLH0A0HYM2SYTW', EFFR: 'fred:DFF', T10Y2Y: 'fred:T10Y2Y', T10Y3M: 'fred:T10Y3M', UNRATE: 'fred:UNRATE', WALCL: 'fred:WALCL' };
  /* short tile labels for well known metrics (the full name is on the second line and in the hover text) */
  var LABEL = { 'DX-Y.NYB': 'DXY', '^VIX': 'VIX', '^VVIX': 'VVIX', '^VIX3M': 'VIX 3M', '^VIX9D': 'VIX 9D', '^VIX6M': 'VIX 6M', '^OVX': 'OIL VOL', '^GVZ': 'GOLD VOL', '^SKEW': 'SKEW', 'lib:deribit/dvol.btc.close': 'BTC DVOL', '^MOVE': 'MOVE', '^NDX': 'NDX', '^DJI': 'DOW', '^RUT': 'RUT', '^N225': 'NIKKEI', '^GDAXI': 'DAX', '^FTSE': 'FTSE', '^HSI': 'HANG SENG', '^FCHI': 'CAC 40',
    '^STOXX50E': 'STOXX 50', '^KS11': 'KOSPI', '^BSESN': 'SENSEX', '000001.SS': 'SHANGHAI', '^BVSP': 'BOVESPA', '^GSPTSE': 'TSX', '^AXJO': 'ASX 200', 'ES=F': 'ES', 'NQ=F': 'NQ', 'YM=F': 'YM', 'RTY=F': 'RTY', 'CL=F': 'WTI OIL', 'BZ=F': 'BRENT',
    'NG=F': 'NAT GAS', 'GC=F': 'GOLD', 'SI=F': 'SILVER', 'HG=F': 'COPPER', 'PL=F': 'PLATINUM', 'ZN=F': '10Y NOTE FUT', 'ZB=F': 'BOND FUT', 'ZC=F': 'CORN', 'ZW=F': 'WHEAT', 'ZS=F': 'SOYBEANS', 'BTC=F': 'BTC CME',
    'EURUSD=X': 'EURUSD', 'GBPUSD=X': 'GBPUSD', 'JPY=X': 'USDJPY', 'AUDUSD=X': 'AUDUSD', 'CAD=X': 'USDCAD', 'CHF=X': 'USDCHF', 'CNY=X': 'USDCNY', 'MXN=X': 'USDMXN', 'INR=X': 'USDINR', 'KRW=X': 'USDKRW', 'BRL=X': 'USDBRL',
    'fred:BAMLH0A0HYM2SYTW': 'HY YTW', 'fred:BAMLH0A0HYM2EY': 'HY YIELD', 'fred:BAMLH0A0HYM2': 'HY OAS', 'fred:BAMLH0A1HYBB': 'BB OAS', 'fred:BAMLH0A2HYB': 'B OAS', 'fred:BAMLH0A3HYC': 'CCC OAS', 'fred:BAMLC0A0CM': 'IG OAS',
    'fred:BAMLC0A4CBBB': 'BBB OAS', 'fred:BAMLC0A0CMEY': 'IG YIELD', 'fred:BAMLC0A0CMSYTW': 'IG YTW', 'fred:BAMLEMCBPIOAS': 'EM CORP OAS', 'fred:BAMLHE00EHYIOAS': 'EURO HY OAS',
    'fred:SOFR': 'SOFR', 'fred:DFF': 'FED FUNDS', 'fred:T10Y2Y': '10Y-2Y', 'fred:T10Y3M': '10Y-3M', 'fred:T10YIE': '10Y BREAKEVEN', 'fred:DFII10': '10Y REAL', 'fred:MORTGAGE30US': '30Y MORTGAGE', 'fred:DTWEXBGS': 'BROAD $',
    'fred:UNRATE': 'UNEMPLOYMENT', 'fred:CPIAUCSL': 'CPI', 'fred:CPILFESL': 'CORE CPI', 'fred:PAYEMS': 'PAYROLLS', 'fred:ICSA': 'JOBLESS CLAIMS', 'fred:M2SL': 'M2', 'fred:WALCL': 'FED ASSETS', 'fred:INDPRO': 'INDUSTRIAL PROD',
    'fred:RSAFS': 'RETAIL SALES', 'fred:HOUST': 'HOUSING STARTS', 'fred:UMCSENT': 'SENTIMENT', 'fred:NFCI': 'NFCI', 'fred:STLFSI4': 'STRESS INDEX', 'fred:RRPONTSYD': 'REVERSE REPO', 'fred:WTREGEN': 'TGA' };
  /* funds that track a metric, for its money flow (creations minus redemptions of these funds) */
  var PROXY_FUNDS = [[/^DX-Y\.NYB$/, ['UUP', 'USDU']], [/^fred:BAMLH0A/, ['HYG', 'JNK', 'USHY', 'SPHY', 'SHYG']], [/^fred:BAMLC0A/, ['LQD', 'VCIT', 'IGIB', 'USIG', 'VCSH', 'VCLT']],
    [/^(GC=F)$/, ['GLD', 'IAU', 'GLDM', 'SGOL']], [/^(SI=F)$/, ['SLV', 'SIVR']], [/^(CL=F)$/, ['USO', 'USL']], [/^(BZ=F)$/, ['BNO']], [/^(NG=F)$/, ['UNG']], [/^(HG=F)$/, ['CPER']], [/^(PL=F)$/, ['PPLT']],
    [/^(\^NDX|NQ=F)$/, ['QQQ', 'QQQM']], [/^(\^DJI|YM=F)$/, ['DIA']], [/^(\^RUT|RTY=F)$/, ['IWM', 'VTWO']], [/^(ES=F)$/, ['SPY', 'IVV', 'VOO', 'SPYM']],
    [/^(BTC=F)$/, ['IBIT', 'FBTC', 'GBTC', 'BTC', 'ARKB', 'BITB', 'HODL', 'BRRR', 'EZBC', 'BTCO', 'BTCW']], [/^(ZN=F)$/, ['IEF', 'UTEN']], [/^(ZB=F)$/, ['TLT', 'VGLT', 'SPTL']]];

  /* ---------------- pure helpers (tested in tests/my-heatmap.test.js) ---------------- */
  /* a library series id: provider prefix (lower case) + the provider's own code, case kept (FRED codes upper case) */
  function seriesId(s) {
    var m = String(s == null ? '' : s).trim().match(/^([A-Za-z][A-Za-z0-9_-]{1,24}):(\S{1,200})$/);
    if (!m || !SERIES_PREFIX.test(m[1].toLowerCase())) return null;
    var p = m[1].toLowerCase(), code = p === 'fred' ? m[2].toUpperCase() : m[2];
    return p + ':' + code;
  }
  function cleanSym(s) {
    var sid = seriesId(s);
    if (sid) { var t = sid.indexOf('fred:') === 0 && TSY_ALIAS[sid.slice(5)]; return t || sid; }
    s = String(s == null ? '' : s).trim().toUpperCase().replace(/^(X:|C:|I:|CRYPTO:|NASDAQ:|NYSE:|AMEX:|ARCA:|BATS:|TVC:|INDEX:|CBOE:|CME:|CME_MINI:|COMEX:|NYMEX:|CBOT:|ICEUS:|FX:|FX_IDC:|OANDA:|FOREXCOM:|SP:|DJ:|NSE:|BSE:|TSX:|LSE:|XETR:)/, '').replace(/\s+/g, '');
    s = s.replace(/[^A-Z0-9.^=\-\/!]/g, '');
    s = s.replace(/^([A-Z0-9]{1,4})1!$/, '$11');
    var m = s.match(/^([A-Z0-9]{2,10})[\/\-](USDT?|USD)$/); if (m) s = m[1] + 'USD';
    s = s.replace(/!/g, '').slice(0, 20);
    return TSY_ALIAS[s] || ALIAS[s] || s;
  }
  function isSeries(s) { return /^[a-z][a-z0-9-]*:/.test(String(s && s.s != null ? s.s : s)); }
  /* a level metric (index, yield, spread, economy, currency) rather than a share price: colours scale to its own usual moves */
  function isLevel(it) { var s = cleanSym(it && it.s != null ? it.s : it); return isSeries(s) || /^\^/.test(s) || /=[FX]$/.test(s) || /\.NYB$/.test(s) || /^\d{6}\.(SS|SZ)$/.test(s); }
  function isTsy(s) { return !!TSY[cleanSym(s && s.s != null ? s.s : s)]; }
  function isPin(s) { s = cleanSym(s); return s === '^GSPC' || s === 'SPX' || s === '^SPX' || s === 'S&P500'; }
  function isCrypto(it) { var s = cleanSym(it.s); if (/crypto/i.test(it.m || '')) return true; var m = s.match(/^([A-Z0-9]{2,10})USDT?$/); return !!(m && CRYPTO.test(m[1])); }
  function sources(it) {
    var s = cleanSym(it.s), out = [], yf = function (x) { return PROXY + '/yf-ohlc?symbol=' + encodeURIComponent(x) + '&range=2y&interval=1d'; },
      oh = function (x) { return PROXY + '/ohlc?ticker=' + encodeURIComponent(x) + '&span=day&mult=1&days=430'; };
    if (isSeries(s)) {
      var sv = PROXY + '/series?id=' + encodeURIComponent(s);
      return s.indexOf('fred:') === 0 ? [PROXY + '/fred?series=' + encodeURIComponent(s.slice(5)) + '&obs=400', sv] : [sv];
    }
    if (TSY[s]) { var fr = [PROXY + '/fred?series=' + TSY[s][0] + '&obs=320']; if (TSY_YH[s]) fr.push(yf(TSY_YH[s])); return fr; }
    if (/[\^=]/.test(s) || /-USD$/.test(s)) return [yf(s)];
    if (isCrypto(it)) { var base = s.replace(/USDT?$/, ''); return [oh(base + 'USD'), yf(base + '-USD')]; }
    if (/^(fx|forex|currenc)/i.test(it.m || '') && /^[A-Z]{6}$/.test(s)) return [yf(s + '=X')];
    out.push(yf(/^[A-Z]+\.[A-Z]$/.test(s) ? s.replace('.', '-') : s));
    if (/^[A-Z0-9.\-]{1,12}$/.test(s)) out.push(oh(s));
    return out;
  }
  function liveable(it) { var s = cleanSym(it.s); return /^[A-Z]{1,5}(\.[A-Z])?$/.test(s) && !isCrypto(it) && !/^(fx|forex|index)/i.test(it.m || ''); }
  function dayOf(t) {
    if (t == null) return null;
    if (typeof t === 'string') { if (/^\d{4}-\d{2}-\d{2}/.test(t)) return t.slice(0, 10); t = Date.parse(t); if (!isFinite(t)) return null; return new Date(t).toISOString().slice(0, 10); }
    t = Number(t); if (!isFinite(t) || t <= 0) return null; if (t < 1e12) t *= 1000;
    return new Date(t).toISOString().slice(0, 10);
  }
  /* level = an index, yield, spread or economic series: zero and below are real values, not gaps */
  function toBars(j, level) {
    if (!j) return [];
    var rows = j.bars || j.ohlc || j.results || j.obs || j.observations || j.points || j.data || (Array.isArray(j) ? j : []), out = [];
    (Array.isArray(rows) ? rows : []).forEach(function (b) {
      var t, c;
      if (Array.isArray(b)) { t = b[0]; c = b.length >= 5 && b[4] != null ? b[4] : b[1]; }
      else { t = b.time != null ? b.time : (b.t != null ? b.t : b.date); c = b.close != null ? b.close : (b.c != null ? b.c : b.value); }
      if (c === null || c === '' || c === '.') return;
      var d = dayOf(t); c = Number(c); if (d && isFinite(c) && (c > 0 || (level && c <= 0))) out.push({ d: d, c: c });
    });
    if (!out.length && j.chart && j.chart.result && j.chart.result[0]) {
      var r = j.chart.result[0], q = ((r.indicators || {}).quote || [])[0] || {}, ts = r.timestamp || [];
      ts.forEach(function (tt, i) { var cc = Number(q.close && q.close[i]); if (isFinite(cc) && cc > 0) out.push({ d: dayOf(tt), c: cc }); });
    }
    out.sort(function (a, b) { return a.d < b.d ? -1 : a.d > b.d ? 1 : 0; });
    var dd = []; out.forEach(function (b) { if (dd.length && dd[dd.length - 1].d === b.d) dd[dd.length - 1] = b; else dd.push(b); });
    return dd;
  }
  function better(a, b) { /* newest last day wins, then the longer record */
    if (!a || !a.length) return b || []; if (!b || !b.length) return a;
    var la = a[a.length - 1].d, lb = b[b.length - 1].d;
    if (la !== lb) return la > lb ? a : b;
    return a[0].d <= b[0].d ? a : b;
  }
  function shift(d, n, unit) {
    var y = +d.slice(0, 4), m = +d.slice(5, 7) - 1, day = +d.slice(8, 10), t;
    if (unit === 'd') { t = new Date(Date.UTC(y, m, day - n)); }
    else { var last = new Date(Date.UTC(y, m - n + 1, 0)).getUTCDate(); t = new Date(Date.UTC(y, m - n, Math.min(day, last))); }
    return t.toISOString().slice(0, 10);
  }
  function closeOnOrBefore(bars, d) {
    var lo = 0, hi = bars.length - 1, at = -1;
    while (lo <= hi) { var mid = (lo + hi) >> 1; if (bars[mid].d <= d) { at = mid; lo = mid + 1; } else hi = mid - 1; }
    return at;
  }
  /* price + period changes. live = {p, d} from the quote snapshot (only used when it is on or after the last bar) */
  function calc(bars, live) {
    if (!bars || !bars.length) return null;
    var last = bars[bars.length - 1], price = last.c, asOf = last.d, prev = bars.length > 1 ? bars[bars.length - 2].c : null;
    if (live && isFinite(live.p) && live.p > 0 && live.d && live.d >= last.d) { price = live.p; if (live.d > last.d) { prev = last.c; } asOf = live.d; }
    var out = { price: price, asOf: asOf, day: prev ? (price / prev - 1) * 100 : null, ch: {} };
    PERIODS.forEach(function (p) {
      var target = shift(asOf, p[2], p[3]), i = closeOnOrBefore(bars, target);
      /* a record that starts after the target day can't give this period */
      out.ch[p[0]] = i < 0 ? null : (price / bars[i].c - 1) * 100;
    });
    return out;
  }
  /* the CBOE yield indexes were once quoted x10 (41.5 for 4.15%); a yield record is in percent */
  function fixYield(bars) { if (!bars || !bars.length) return bars || []; var big = bars[bars.length - 1].c > 20; return big ? bars.map(function (b) { return { d: b.d, c: b.c / 10 }; }) : bars; }
  /* a yield: price = the yield in %, ch = change in basis points, pc = % change of the yield itself (for sorting by performance), day in bp */
  function calcYield(bars) {
    if (!bars || !bars.length) return null;
    var last = bars[bars.length - 1], prev = bars.length > 1 ? bars[bars.length - 2].c : null;
    var out = { price: last.c, asOf: last.d, day: prev != null ? (last.c - prev) * 100 : null, ch: {}, pc: {}, y: 1 };
    PERIODS.forEach(function (p) {
      var i = closeOnOrBefore(bars, shift(last.d, p[2], p[3]));
      out.ch[p[0]] = i < 0 ? null : (last.c - bars[i].c) * 100;
      out.pc[p[0]] = i < 0 || !(bars[i].c > 0) ? null : (last.c / bars[i].c - 1) * 100;
    });
    return out;
  }
  /* how a series' change reads: bp = a rate or spread in percent (change in basis points), bpraw = already in basis points,
     pts = another percent figure (change in points), abs = can be zero or below (plain difference), pct = % change */
  function levelUnit(bars, meta) {
    var u = String((meta && meta.u) || ''), n = String((meta && meta.n) || ''), last = bars[bars.length - 1].c;
    var min = bars.reduce(function (m, b) { return Math.min(m, b.c); }, Infinity);
    if (/basis point/i.test(u)) return 'bpraw';
    var pc = /^\s*(%|percent|pct\b)/i.test(u) || (/\bpercent\b/i.test(u) && !/change|growth/i.test(u));
    if (pc && Math.abs(last) < 40 && /yield|spread|\boas\b|rate|sofr|funds|treasury|mortgage|breakeven|libor|euribor|estr|\bbill|curve|minus|coupon|discount|policy/i.test(n) && !/unemploy|particip|inflation|percentile|share|ratio|growth|change|utiliz|vacanc|saving|delinq/i.test(n)) return 'bp';
    if (pc && Math.abs(last) < 1000) return 'pts';
    if (min <= 0) return 'abs';
    return 'pct';
  }
  var PDAYS = { '1w': 7, '1m': 30.4, '1q': 91.3, '6m': 182.6, '1y': 365.25 };
  function spacing(bars) {
    var g = []; for (var i = Math.max(1, bars.length - 60); i < bars.length; i++) g.push((Date.parse(bars[i].d) - Date.parse(bars[i - 1].d)) / 864e5);
    if (!g.length) return 1; g.sort(function (a, b) { return a - b; }); return Math.max(1, g[g.length >> 1]);
  }
  /* colour span per period: about two usual moves of this series over that period (so DXY or a spread is not grey next to a stock) */
  function spans(bars, unit) {
    var st = [], sp = spacing(bars), out = {};
    for (var i = Math.max(1, bars.length - 260); i < bars.length; i++) {
      var a = bars[i - 1].c, b = bars[i].c;
      if (unit === 'pct') { if (a > 0 && b > 0) st.push(Math.log(b / a) * 100); } else st.push((b - a) * (unit === 'bp' ? 100 : 1));
    }
    var m = st.reduce(function (x, y) { return x + y; }, 0) / (st.length || 1), v = st.reduce(function (x, y) { return x + (y - m) * (y - m); }, 0) / Math.max(1, st.length - 1), sd = Math.sqrt(v);
    PERIODS.forEach(function (p) { var k = 2 * sd * Math.sqrt(Math.max(1, PDAYS[p[0]] / sp)); out[p[0]] = isFinite(k) && k > 1e-6 ? Math.max(k, unit === 'pct' ? 0.2 : 0) : (unit === 'pct' ? p[4] : 1); });
    return out;
  }
  /* an index, yield, spread or economic series: price = its last value, ch = change in its own unit, sp = colour span,
     pc = change scaled to the stock colour spans so it sorts beside % moves; a period shorter than the series' step is left blank */
  function calcLevel(bars, meta, live) {
    if (!bars || !bars.length) return null;
    var unit = levelUnit(bars, meta), last = bars[bars.length - 1], price = last.c, asOf = last.d, prev = bars.length > 1 ? bars[bars.length - 2].c : null, step = spacing(bars);
    if (unit === 'pct' && live && isFinite(live.p) && live.p > 0 && live.d && live.d >= last.d) { price = live.p; if (live.d > last.d) prev = last.c; asOf = live.d; }
    var diff = function (a, b) { return unit === 'pct' ? (b > 0 ? (a / b - 1) * 100 : null) : (a - b) * (unit === 'bp' ? 100 : 1); };
    var out = { price: price, asOf: asOf, day: prev != null ? diff(price, prev) : null, ch: {}, pc: {}, u: unit, sp: spans(bars, unit), lv: 1, step: step };
    if (unit !== 'pct') out.y = 1;
    PERIODS.forEach(function (p) {
      var i = closeOnOrBefore(bars, shift(asOf, p[2], p[3]));
      var v = i < 0 || step > 1.5 * PDAYS[p[0]] ? null : diff(price, bars[i].c);
      out.ch[p[0]] = v;
      out.pc[p[0]] = v == null ? null : unit === 'pct' ? v : v / out.sp[p[0]] * p[4];
    });
    return out;
  }
  function trim(bars, asOf) { var cut = shift(asOf || bars[bars.length - 1].d, 13, 'm'), i = closeOnOrBefore(bars, cut); return i > 0 ? bars.slice(i) : bars; }
  /* the number a pick is sorted by: perf = % change (a yield: % change of the yield), flow = net institutional dollars in the period */
  function sortVal(sym, data, flows, sortBy, by) {
    var x;
    if (by === 'flow') { x = flows && flows[sym]; x = x && x.w && x.w[sortBy]; return x && x.v != null && isFinite(x.v) ? +x.v : null; }
    x = data[sym]; if (!x || !x.ch) return null;
    var v = x.y ? (x.pc && x.pc[sortBy]) : x.ch[sortBy];
    return v != null && isFinite(v) ? v : null;
  }
  /* opts.by: 'perf' (default) or 'flow' = S&P 500 first, then the largest number for the period, blanks last;
     'mine' = his own order, the S&P 500 at the spot he dragged it to (opts.pinAt, 0 = first) */
  function order(items, data, sortBy, opts) {
    opts = opts || {}; var by = opts.by === 'flow' || opts.by === 'mine' ? opts.by : 'perf';
    var pin = null, rest = [];
    items.forEach(function (it) { if (isPin(it.s)) pin = it; else rest.push(it); });
    pin = pin || PIN;
    if (by === 'mine') { var at = Math.max(0, Math.min(rest.length, +opts.pinAt || 0)); var o = rest.slice(); o.splice(at, 0, pin); return o; }
    rest = rest.map(function (it, i) { return { it: it, v: sortVal(cleanSym(it.s), data || {}, opts.flows, sortBy, by), i: i }; });
    rest.sort(function (a, b) { if (a.v == null && b.v == null) return a.i - b.i; if (a.v == null) return 1; if (b.v == null) return -1; return b.v - a.v || a.i - b.i; });
    return [pin].concat(rest.map(function (x) { return x.it; }));
  }
  /* after a drag: his list in the order shown (syms, the S&P 500 included) and the S&P 500's spot; picks not shown keep their order at the end */
  function applyOrder(list, syms) {
    var by = {}, out = [], pinAt = 0, n = 0;
    list.forEach(function (x) { by[cleanSym(x.s)] = x; });
    (syms || []).forEach(function (s) { s = cleanSym(s); if (isPin(s)) { pinAt = n; return; } if (by[s]) { out.push(by[s]); delete by[s]; n++; } });
    list.forEach(function (x) { if (by[cleanSym(x.s)]) out.push(x); });
    return { list: out, pinAt: pinAt };
  }
  /* Treasury rows for the add and change boxes: "10 year", "treasury", "yield", "US10Y", "TNX" */
  function tsySuggest(q) {
    q = String(q || '').trim().toUpperCase(); if (!q) return [];
    var row = function (k) { return { s: k, n: TSY[k][1] + ' yield', t: 'Treasury yield', m: 'treasury', U: k, N: (TSY[k][1] + ' yield').toUpperCase(), p: 0 }; };
    var al = TSY_ALIAS[cleanSym(q)] || (TSY[cleanSym(q)] ? cleanSym(q) : null);
    var m = q.match(/(\d{1,2})\s*-?\s*(Y|YR|YRS|YEAR|YEARS|M|MO|MOS|MONTH|MONTHS)\b/), gen = /TREAS|T-?BILL|T-?NOTE|T-?BOND|YIELD CURVE|^CURVE$|^(US |GOV(ERNMEN)?T )?(YIELDS?|RATES?|BONDS?)$/.test(q);
    var pick = al;
    if (!pick && m) { var k = 'US' + (+m[1]) + (m[2][0] === 'Y' ? 'Y' : 'M'); if (TSY[k]) pick = k; }
    if (!pick && !gen) return [];
    var out = pick ? [row(pick)] : [];
    if (gen) TSY_ORDER.forEach(function (k) { if (k !== pick) out.push(row(k)); });
    else { var i = TSY_ORDER.indexOf(pick); [i - 1, i + 1, i - 2, i + 2].forEach(function (j) { if (j >= 0 && j < TSY_ORDER.length) out.push(row(TSY_ORDER[j])); }); }
    return out.slice(0, gen ? 11 : 5);
  }
  function parseList(text) {
    var seen = {}, out = [];
    String(text || '').split(/[\s,;|]+/).forEach(function (t) { var s = cleanSym(t); if (!s || isPin(s) || seen[s]) return; seen[s] = 1; out.push({ s: s }); });
    return out;
  }
  function normState(st) {
    st = st && typeof st === 'object' ? st : {};
    var seen = {}, list = [];
    (Array.isArray(st.list) ? st.list : []).forEach(function (x) {
      var it = typeof x === 'string' ? { s: x } : x; if (!it || !it.s) return;
      var s = cleanSym(it.s); if (!s || isPin(s) || seen[s]) return; seen[s] = 1;
      list.push({ s: s, n: it.n ? String(it.n).slice(0, 80) : undefined, m: it.m ? String(it.m).slice(0, 20) : undefined });
    });
    var sort = PERIODS.some(function (p) { return p[0] === st.sort; }) ? st.sort : '1m';
    var by = st.by === 'mine' || st.by === 'flow' ? st.by : 'perf', pinAt = Math.max(0, Math.min(list.length, Math.round(+st.pinAt) || 0));
    /* the first starter list, never changed by him: it becomes the bigger one that fills the page */
    if (list.length === OLD_STARTER.length && OLD_STARTER.every(function (x, i) { return list.some(function (y) { return y.s === x; }); })) list = STARTER.map(function (x) { return { s: x }; });
    list = list.slice(0, 400);
    return { v: 1, list: list, sort: sort, by: by, pinAt: Math.min(pinAt, list.length), ts: +st.ts || 0 };
  }
  /* swap the pick `from` for `to` in place (same spot in his list) */
  function swap(list, from, to) {
    from = cleanSym(from); var t = typeof to === 'string' ? { s: to } : to, s = cleanSym(t && t.s);
    if (!s || isPin(s) || s === from) return list;
    var out = [], placed = false;
    list.forEach(function (x) {
      var k = cleanSym(x.s);
      if (k === from) { out.push({ s: s, n: t.n || undefined, m: t.m || undefined }); placed = true; }
      else if (k !== s) out.push(x);
    });
    if (!placed) out.push({ s: s, n: t.n || undefined, m: t.m || undefined });
    return out;
  }

  /* ---------------- net institutional flow ---------------- */
  /* metrics without their own fund flow (DXY, ICE BofA credit, futures, world indexes) read the funds that track them */
  function proxyFunds(s) { for (var i = 0; i < PROXY_FUNDS.length; i++) if (PROXY_FUNDS[i][0].test(s)) return PROXY_FUNDS[i][1]; return null; }
  function docName(s) { return cleanSym(s).replace(/\./g, '-'); }
  /* what to read for a pick: {kind, funds:[...]} for funds, the index and coins, {kind:'stock'} for the rest */
  function flowPlan(it) {
    var s = cleanSym(it.s);
    if (isPin(s)) return { kind: 'index', funds: FLOW_FUNDS['^GSPC'] };
    if (TSY[s]) return { kind: 'tsy', funds: TSY_FUNDS[TSY[s][2]] };
    if (isCrypto(it)) { var c = s.replace(/USDT?$/, ''); return FLOW_FUNDS[c] ? { kind: 'coin', funds: FLOW_FUNDS[c] } : { kind: 'coin', funds: [] }; }
    var px = proxyFunds(s); if (px) return { kind: 'proxy', funds: px };
    if (isSeries(s) || /\.NYB$/.test(s) || /[\^=]/.test(s) || /-USD$/.test(s) || /^(fx|forex|currenc|index|futures?|series|econ|bond)/i.test(it.m || '')) return { kind: 'none' };
    return { kind: 'fund-or-stock', funds: [s] };
  }
  /* a fund's net creations over each period from justhodl-etf-universe's f/<T>.json: the engine's window when it has one, else the
     sum of its published daily series when it is long enough */
  function fundWins(doc) {
    var out = {}; if (!doc) return out;
    var ser = Array.isArray(doc.series) ? doc.series : [], key = { '1w': 'w5', '1m': 'w20', '1q': 'w60', '6m': 'w126', '1y': 'w252' };
    PERIODS.forEach(function (p) {
      var v = doc[key[p[0]]], n = FLOW_N[p[0]];
      if ((v == null || !isFinite(v)) && ser.length >= n + 1) { v = 0; ser.slice(-n).forEach(function (r) { v += Number(r[1]) || 0; }); }
      out[p[0]] = v != null && isFinite(v) ? { v: +v, base: +doc.aum || null } : null;
    });
    return out;
  }
  /* several funds as one (the S&P 500, a coin): a period counts when the funds that have it hold at least 60% of the group's assets */
  function sumWins(list) {
    var docs = list.filter(function (d) { return d && d.current !== false && d.aum > 0; }), tot = 0, out = {};
    docs.forEach(function (d) { tot += d.aum; });
    PERIODS.forEach(function (p) {
      var v = 0, cov = 0;
      docs.forEach(function (d) { var w = fundWins(d)[p[0]]; if (w) { v += w.v; cov += d.aum; } });
      out[p[0]] = tot && cov / tot >= 0.6 ? { v: v, base: tot, cov: cov / tot } : null;
    });
    out.n = docs.length;
    return out;
  }
  /* a stock: 1W, 1M, 6M, 1Y = the funds that hold it, their creations x its weight in each (etf-universe s/<T>.json); 1Q = 13F managers that
     filed both of the last two quarters, their net shares bought or sold at today's price (institutions t/<T>.json summary). Totals across all
     filers are not used: managers that start or stop filing move them by far more than any buying (AAPL Sep 2026: -$63B vs -$2.8B like for like). */
  function stockWins(sdoc, idoc, price) {
    var out = { '1w': null, '1m': null, '1q': null, '6m': null, '1y': null };
    if (sdoc) {
      var base = +sdoc.etf_value_usd || null, f = sdoc.flows_usd;
      if (Array.isArray(f) && f.length >= 6) [['1w', 1], ['1m', 2], ['1q', 3], ['6m', 4], ['1y', 5]].forEach(function (k) { if (f[k[1]] != null && isFinite(f[k[1]])) out[k[0]] = { v: +f[k[1]], base: base, src: 'etf' }; });
      else if (Array.isArray(sdoc.funds) && sdoc.funds.length) {
        var c = sdoc.columns || [], iw = c.indexOf('weight_pct'), ifl = c.indexOf('fund_flow_5d_usd'), v = 0, any = false;
        if (iw >= 0 && ifl >= 0) sdoc.funds.forEach(function (r) { var fl = Number(r[ifl]), w = Number(r[iw]); if (r[ifl] != null && isFinite(fl) && isFinite(w)) { v += fl * w / 100; any = true; } });
        if (any) out['1w'] = { v: v, base: base, src: 'etf', part: 1 };
      }
    }
    var sm = idoc && idoc.summary;
    if (sm && !sm.split && sm.net_sh != null && isFinite(sm.net_sh) && sm.shares_before > 0) {
      var px = price > 0 ? price : +sm.price;
      if (px > 0) out['1q'] = { v: sm.net_sh * px, base: sm.shares_before * px, src: '13f', q: idoc.period || null };
    }
    return out;
  }
  /* adding / dumping / steady: steady when the net is under 0.05% of what is held (0.1% for a 13F quarter) */
  function flowState(w) {
    if (!w || w.v == null || !isFinite(w.v)) return null;
    var p = w.base ? 100 * w.v / w.base : null, cut = w.src === '13f' ? 0.1 : 0.05;
    if (p != null && Math.abs(p) < cut) return 'steady';
    return w.v > 0 ? 'adding' : w.v < 0 ? 'dumping' : 'steady';
  }
  function usd(v) {
    if (v == null || !isFinite(v)) return '—';
    var a = Math.abs(v), sg = v > 0 ? '+' : v < 0 ? '−' : '';
    return sg + '$' + (a >= 1e12 ? (a / 1e12).toFixed(1) + 'T' : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e10 ? 0 : 1) + 'B' : a >= 1e6 ? (a / 1e6).toFixed(a >= 1e7 ? 0 : 1) + 'M' : a >= 1e3 ? Math.round(a / 1e3) + 'K' : Math.round(a));
  }
  function starter() { return normState({ list: STARTER, sort: '1m', by: 'perf', ts: 0 }); }
  /* the short name on a tile */
  function labelOf(s) {
    if (LABEL[s]) return LABEL[s];
    if (isSeries(s)) { var c = s.slice(s.indexOf(':') + 1), k = c.split(/[\/]/).pop(); return (k.length > 16 ? k.slice(0, 15) + '…' : k); }
    return s;
  }
  function chartHref(it) { var s = cleanSym(it.s); return '/chart.html#s=' + encodeURIComponent(TSY[s] ? (TSY_CHART[s] || TSY[s][0]) : s) + '&tf=1d'; }

  /* suggestion rows for a standard name typed in the box (DXY, ES1!, EURUSD, HY OAS ...) */
  function aliasRows(q) {
    var raw = String(q || '').trim().toUpperCase().replace(/\s+/g, ''), out = [], seen = {};
    if (!raw) return out;
    var push = function (k) { var to = ALIAS[k]; if (!to || seen[to]) return; seen[to] = 1; out.push({ s: to, n: NAMES[to] || (LABEL[to] || k), t: 'standard name ' + k, m: isSeries(to) ? 'series' : 'index', U: to.toUpperCase(), N: k, p: 0 }); };
    var c = cleanSym(q); Object.keys(ALIAS).forEach(function (k) { if (k === raw || ALIAS[k] === c) push(k); });
    if (raw.length >= 2) Object.keys(ALIAS).forEach(function (k) { if (out.length < 4 && k.indexOf(raw) === 0) push(k); });
    return out;
  }
  /* 1.3.2: the shared standard-names table (jh-std-names.js, window.JHStdNames): "dxy", "ice boa semiworst", "us10y", "es1!" ...
     each row lists the ids that carry it; take one this map can price: its own Treasury line, then a Yahoo-style symbol
     (day bars and fund flows), then a data series; feed tags like TVC:/CBOE: are skipped */
  function stdPick(r) {
    if (!r) return null;
    if (TSY[String(r.id || '').toUpperCase()]) return String(r.id).toUpperCase();
    var ids = (r.ids || []).map(String), y = ids.filter(function (x) { return /^\^|=F$|=X$|\.NYB$|-USD$|^\d{6}\.(SS|SZ)$/.test(x); })[0];
    if (y) return y;
    var sr = ids.filter(function (x) { return !!seriesId(x); })[0];
    if (sr) return seriesId(sr);
    var plain = ids.filter(function (x) { return /^[A-Z][A-Z.]{0,5}$/.test(x); })[0];
    return plain || null;
  }
  function stdRow(r) {
    var s = stdPick(r); if (!s) return null;
    return { s: s, n: r.name || '', t: 'standard name ' + (r.id || ''), m: TSY[s] ? 'treasury' : isSeries(s) ? 'series' : (r.kind || 'index'), U: s.toUpperCase(), N: String(r.name || '').toUpperCase(), p: 0, std: 1 };
  }
  var LIB_M = { s: 'stocks', f: 'funds', u: 'futures', x: 'forex', c: 'crypto', i: 'index', b: 'bond', e: 'economy', o: 'options' };
  /* one row of the site's search library (2.4M series) as a suggestion; datasets (cat d) are not single series */
  function libRow(r) {
    if (!r || !r.id || r.cat === 'd') return null;
    var id = String(r.id), sid = seriesId(id), s = sid || cleanSym(id);
    if (!s) return null;
    return { s: s, n: r.name || '', t: [r.src, r.info].filter(Boolean).join(' · '), m: sid ? 'series' : (LIB_M[r.cat] || ''), U: s.toUpperCase(), N: String(r.name || '').toUpperCase(), p: 0, lib: 1 };
  }
  var API = { version: '1.3.2', ALIAS: ALIAS, LABEL: LABEL, seriesId: seriesId, isSeries: isSeries, isLevel: isLevel, calcLevel: calcLevel, levelUnit: levelUnit, spans: spans, spacing: spacing, proxyFunds: proxyFunds, labelOf: labelOf, aliasRows: aliasRows, libRow: libRow, stdPick: stdPick, stdRow: stdRow, PERIODS: PERIODS, PIN: PIN, PACKS: PACKS, TSY: TSY, TSY_FUNDS: TSY_FUNDS, BY: BY, isTsy: isTsy, fixYield: fixYield, calcYield: calcYield, sortVal: sortVal,
    applyOrder: applyOrder, tsySuggest: tsySuggest, chartHref: chartHref, STARTER: STARTER, OLD_STARTER: OLD_STARTER, FLOW_FUNDS: FLOW_FUNDS, cleanSym: cleanSym, isPin: isPin, isCrypto: isCrypto, sources: sources, liveable: liveable,
    toBars: toBars, better: better, shift: shift, calc: calc, order: order, parseList: parseList, normState: normState, starter: starter, trim: trim, swap: swap,
    docName: docName, flowPlan: flowPlan, fundWins: fundWins, sumWins: sumWins, stockWins: stockWins, flowState: flowState, usd: usd };
  root.JHMyHeat = API;
  if (typeof module !== 'undefined' && module.exports) module.exports = API;
  if (typeof document === 'undefined' || !document.getElementById || !document.getElementById('mh')) return;

  /* ---------------- page ---------------- */
  var $ = function (id) { return document.getElementById(id); };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (ch) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]; }); }
  function pct(v) { if (v == null || !isFinite(v)) return '—'; var a = Math.abs(v); return (v > 0 ? '+' : v < 0 ? '−' : '') + (a >= 100 ? a.toFixed(0) : a.toFixed(1)) + '%'; }
  function money(v) { if (v == null || !isFinite(v)) return '—'; var a = Math.abs(v); return a >= 1e4 ? Math.round(v).toLocaleString('en-US') : a >= 100 ? v.toFixed(2) : a >= 1 ? v.toFixed(2) : a >= 0.01 ? v.toFixed(4) : v.toPrecision(3); }
  function bp(v) { if (v == null || !isFinite(v)) return '—'; var r = Math.round(v); return (r > 0 ? '+' : r < 0 ? '−' : '') + Math.abs(r) + 'bp'; }
  function pts(v) { if (v == null || !isFinite(v)) return '—'; var a = Math.abs(v); return (v > 0 ? '+' : v < 0 ? '−' : '') + (a >= 100 ? a.toFixed(0) : a >= 10 ? a.toFixed(1) : a.toFixed(2)) + ' pt'; }
  function num(v) { if (v == null || !isFinite(v)) return '—'; var a = Math.abs(v), t = a >= 1e9 ? (a / 1e9).toFixed(2) + 'B' : a >= 1e6 ? (a / 1e6).toFixed(2) + 'M' : a >= 1e4 ? (a / 1e3).toFixed(1) + 'K' : a >= 100 ? a.toFixed(0) : a >= 1 ? a.toFixed(2) : a.toPrecision(2); return (v > 0 ? '+' : v < 0 ? '−' : '') + t; }
  function unitFmt(u) { return u === 'bp' || u === 'bpraw' ? bp : u === 'pts' ? pts : u === 'abs' ? num : pct; }
  function levelVal(d) { var p = d.price, a = Math.abs(p); if (d.u === 'bp' || d.u === 'pts') return p.toFixed(2) + (d.u === 'bp' || a < 100 ? '%' : ''); if (d.u === 'bpraw') return Math.round(p) + 'bp'; return a >= 1e9 ? (p / 1e9).toFixed(2) + 'B' : a >= 1e6 ? (p / 1e6).toFixed(2) + 'M' : money(p); }
  function cls(v) { return v == null || !isFinite(v) ? 'mut' : v > 0 ? 'up' : v < 0 ? 'dn' : ''; }
  function tint(v, span) {
    if (v == null || !isFinite(v)) return 'background:#0b0c0f';
    var a = Math.min(1, Math.abs(v) / span);
    return 'background:rgba(' + (v >= 0 ? '22,150,40,' : '200,20,50,') + (0.16 + 0.62 * a).toFixed(2) + ')';
  }

  var META = {}, S = load(), data = {}, names = {}, live = {}, flows = {}, busy = 0, fbusy = 0, loaded = false, floaded = false, edit = false, INSTR = null, timer = null, swapOf = null;
  function load() {
    var q = new URLSearchParams(location.search).get('s');
    var st = null; try { st = JSON.parse(localStorage.getItem(KEY) || 'null'); } catch (e) { }
    st = st ? normState(st) : starter();
    if (q) { var shared = parseList(q); if (shared.length) { st.shared = shared; } }
    return st;
  }
  function save(sync) {
    S.ts = Date.now();
    var out = { v: 1, list: S.list, sort: S.sort, by: S.by, pinAt: S.pinAt, ts: S.ts };
    try { localStorage.setItem(KEY, JSON.stringify(out)); } catch (e) { }
    if (sync !== false && root.__jhUserSync && typeof root.__jhUserSync.push === 'function') { try { root.__jhUserSync.push(); } catch (e) { } }
    syncNote();
  }
  function syncNote() {
    var on = root.__jhUserSync && root.__jhUserSync.signedIn && root.__jhUserSync.signedIn();
    $('mh-sync').textContent = on ? 'Saved to your account, so it shows on every device and the app.' : 'Saved in this browser. Sign in to carry it to every device, or use Share link.';
  }

  /* ---- bars ---- */
  var mem = {};
  function readCache() { try { return JSON.parse(localStorage.getItem(BKEY) || '{}') || {}; } catch (e) { return {}; } }
  function writeCache(sym, bars, meta) {
    var c = readCache(); c[sym] = { t: Date.now(), b: bars.map(function (x) { return [x.d, x.c]; }) }; if (meta) c[sym].m = meta;
    var ks = Object.keys(c); if (ks.length > 450) { ks.sort(function (a, b) { return c[a].t - c[b].t; }); ks.slice(0, ks.length - 450).forEach(function (k) { delete c[k]; }); }
    try { localStorage.setItem(BKEY, JSON.stringify(c)); } catch (e) { try { localStorage.removeItem(BKEY); } catch (e2) { } }
  }
  function getJSON(u) { return fetch(u).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }); }
  function bars(it, force) {
    var sym = cleanSym(it.s);
    if (!force && mem[sym]) return mem[sym];
    if (!force) { var c = readCache()[sym]; if (c && Date.now() - c.t < BARS_TTL && c.b && c.b.length) { var b0 = c.b.map(function (x) { return { d: x[0], c: x[1] }; }); if (c.m) META[sym] = c.m; mem[sym] = Promise.resolve(b0); return mem[sym]; } }
    var ty = isTsy(sym), lv = isLevel(sym);
    mem[sym] = Promise.all(sources(it).map(function (u) {
      return getJSON(u).then(function (j) { if (j && (j.unit || j.name) && !META[sym]) META[sym] = { u: String(j.unit || '').slice(0, 60), n: String(j.name || '').slice(0, 160) }; return toBars(j, lv); }).then(function (b) { return ty ? fixYield(b) : b; });
    })).then(function (all) {
      var best = all.reduce(better, []);
      if (best.length) { best = trim(best); writeCache(sym, best, META[sym]); }
      return best;
    });
    return mem[sym];
  }
  function pool(items, n, fn) {
    var i = 0; function next() { if (i >= items.length) return Promise.resolve(); var it = items[i++]; return Promise.resolve(fn(it)).catch(function () { }).then(next); }
    var w = []; for (var k = 0; k < Math.min(n, items.length); k++) w.push(next()); return Promise.all(w);
  }
  function quotes() {
    var syms = all().filter(liveable).map(function (it) { return cleanSym(it.s); });
    var chunks = []; for (var i = 0; i < syms.length; i += 60) chunks.push(syms.slice(i, i + 60));
    return Promise.all(chunks.map(function (ch) {
      return getJSON(PROXY + '/quotes?tickers=' + encodeURIComponent(ch.join(','))).then(function (j) {
        var t = (j && j.tickers) || {};
        Object.keys(t).forEach(function (k) {
          var q = t[k] || {}, p = Number(q.price), ts = Number(q.lastTradeTs || q.updated || 0);
          if (ts > 1e15) ts = ts / 1e6; else if (ts > 1e12) ts = ts; else if (ts > 0) ts = ts * 1000;
          if (isFinite(p) && p > 0 && ts > 0) live[k] = { p: p, d: dayNY(ts) };
        });
      });
    }));
  }
  /* ---- net institutional flow ---- */
  var FKEY = 'jh_myheat_flow_v2', FLOW_TTL = 6 * 60 * 60 * 1000; // v2 2026-12-17 21:20 UTC: the engine's 6M / 1Y windows went live, so older saved reads are dropped
  var DATA = /(^|\.)justhodl\.ai$/.test(location.hostname) ? '/' : 'https://justhodl.ai/';
  function dataJSON(path) { return getJSON(DATA + path); }
  function readFCache() { try { return JSON.parse(localStorage.getItem(FKEY) || '{}') || {}; } catch (e) { return {}; } }
  function writeFCache(sym, f) {
    var c = readFCache(); c[sym] = { t: Date.now(), f: f };
    var ks = Object.keys(c); if (ks.length > 450) { ks.sort(function (a, b) { return c[a].t - c[b].t; }); ks.slice(0, ks.length - 450).forEach(function (k) { delete c[k]; }); }
    try { localStorage.setItem(FKEY, JSON.stringify(c)); } catch (e) { }
  }
  function fundDoc(t) { return dataJSON('data/etf-universe/f/' + encodeURIComponent(docName(t)) + '.json'); }
  function loadFlow(it, force) {
    var sym = cleanSym(it.s), plan = flowPlan(it);
    if (!force) { var c = readFCache()[sym]; if (c && Date.now() - c.t < FLOW_TTL && c.f) { flows[sym] = c.f; return Promise.resolve(c.f); } }
    var done = function (f) { flows[sym] = f; if (f && f.kind !== 'none') writeFCache(sym, f); return f; };
    if (plan.kind === 'none') return Promise.resolve(done({ kind: 'none' }));
    if (plan.kind === 'index' || plan.kind === 'coin' || plan.kind === 'tsy' || plan.kind === 'proxy') {
      if (!plan.funds.length) return Promise.resolve(done({ kind: 'none', why: 'no US fund holds this coin' }));
      return Promise.all(plan.funds.map(fundDoc)).then(function (docs) { var w = sumWins(docs); return done({ kind: plan.kind, w: w, n: w.n, funds: plan.funds }); });
    }
    return fundDoc(sym).then(function (fd) {
      if (fd && fd.t && fd.kind !== 'stock') return done({ kind: 'fund', w: fundWins(fd), as_of: fd.as_of });
      var nm = encodeURIComponent(docName(sym));
      return Promise.all([dataJSON('data/etf-universe/s/' + nm + '.json'), dataJSON('data/institutions/t/' + nm + '.json')]).then(function (r) {
        if (!r[0] && !r[1]) return done({ kind: 'none' });
        var d = data[sym];
        return done({ kind: 'stock', w: stockWins(r[0], r[1], d && d.price), q: r[1] && r[1].period || null });
      });
    });
  }
  function flowsAll(force) {
    fbusy++; var n = 0;
    return pool(all(), 6, function (it) { return loadFlow(it, force).then(function () { if (++n % 6 === 0) render(); }); })
      .then(function () { fbusy--; floaded = true; render(); }, function () { fbusy--; floaded = true; render(); });
  }
  var KIND_SRC = { proxy: 'funds that track it, creations minus redemptions', fund: 'fund creations minus redemptions', index: 'the S&P 500 index funds SPY, IVV, VOO and SPYM, creations minus redemptions', coin: 'its US spot funds, creations minus redemptions', tsy: 'Treasury funds of about this maturity, creations minus redemptions' };
  function flowTip(kind, p, w, st, f) {
    var lab = { '1w': '1 week', '1m': '1 month', '1q': '1 quarter', '6m': '6 months', '1y': '1 year' }[p];
    if (!w) return lab + ': no institutional flow data' + (kind === 'none' ? ' for this kind of asset' : ' for this time frame');
    var src = kind === 'tsy' || kind === 'proxy' ? KIND_SRC[kind] + ' (' + (f.funds || []).join(', ') + ')' : kind === 'stock' ? (w.src === '13f' ? '13F managers that filed both quarters, net shares bought or sold in the quarter ended ' + (f.q || 'latest') + ', at today\'s price' : 'ETF creations passed through to the stock (fund flow x its weight)' + (w.part ? ', largest holders only' : '')) : KIND_SRC[kind];
    return lab + ': institutions ' + st + ', net ' + usd(w.v) + (w.base ? ' (' + (100 * w.v / w.base).toFixed(2) + '% of what they hold)' : '') + ' · ' + src;
  }
  function dayNY(ms) { try { return new Date(ms).toLocaleDateString('en-CA', { timeZone: 'America/New_York' }); } catch (e) { return dayOf(ms); } }
  function all() { return [PIN].concat(S.shared || S.list); }
  function calcFor(sym, b) { return isTsy(sym) ? calcYield(b) : isLevel(sym) && !isPin(sym) ? calcLevel(b, META[sym], live[sym]) : calc(b, live[sym]); }
  function compute(it) { var sym = cleanSym(it.s); return bars(it).then(function (b) { data[sym] = b && b.length ? calcFor(sym, b) : { err: 1 }; }); }
  function refresh(force) {
    if (force) { mem = {}; }
    busy++; status();
    var items = all();
    return quotes().catch(function () { }).then(function () {
      var done = 0;
      return pool(items, 6, function (it) { if (force) { var s = cleanSym(it.s); mem[s] = null; } return compute(it).then(function () { if (++done % 6 === 0) render(); }); });
    }).then(function () { busy--; loaded = true; S.updated = new Date(); render(); flowsAll(force); }, function () { busy--; loaded = true; render(); flowsAll(force); });
  }
  function relive() {
    if (document.hidden) return;
    quotes().then(function () { all().forEach(function (it) { var s = cleanSym(it.s); if (live[s] && mem[s]) mem[s].then(function (b) { if (b && b.length) data[s] = calcFor(s, b); }); }); setTimeout(render, 50); });
  }

  /* ---- names (instrument directory) ---- */
  var instrP = null;
  function instruments() {
    if (instrP) return instrP;
    instrP = getJSON(PROXY + '/data/symdir/instruments.json.gz').then(function (d) {
      INSTR = ((d && d.rows) || []).map(function (r) { return { s: String(r[0] || ''), n: r[1] || '', x: r[2] || '', t: r[3] || '', m: r[4] || '', p: +r[5] || 0, U: String(r[0] || '').toUpperCase(), N: String(r[1] || '').toUpperCase() }; });
      var by = {}; INSTR.forEach(function (r) { if (!by[r.U] || r.p > by[r.U].p) by[r.U] = r; });
      INSTR.by = by; render(); return INSTR;
    });
    return instrP;
  }
  function nameOf(it) {
    var s = cleanSym(it.s);
    if (it.n) return it.n; if (NAMES[s]) return NAMES[s]; if (META[s] && META[s].n) return META[s].n;
    var r = INSTR && INSTR.by && INSTR.by[s]; return r ? r.n : '';
  }
  function suggest(q) {
    q = String(q || '').trim().toUpperCase(); if (!q || !INSTR) return [];
    var bare = cleanSym(q), out = [], ts = tsySuggest(q);
    for (var i = 0; i < INSTR.length; i++) {
      var r = INSTR[i], sc = 0;
      if (r.U === bare) sc = 1000; else if (r.U.indexOf(bare) === 0) sc = 500 - (r.U.length - bare.length) * 3;
      else if (r.N.indexOf(q) === 0) sc = 300; else if (q.length >= 3 && r.N.indexOf(q) >= 0) sc = 150;
      if (!sc) continue; sc += r.p * 100; if (r.m === 'stocks') sc += 20; else if (r.m === 'otc') sc -= 60;
      out.push({ sc: sc, r: r });
    }
    out.sort(function (a, b) { return b.sc - a.sc; });
    return aliasRows(q).concat(ts, out.filter(function (x) { return !TSY[x.r.U]; }).slice(0, Math.max(3, 8 - ts.length)).map(function (x) { return x.r; }));
  }
  /* every series in the system: the site's search library (stocks, funds, futures, forex, crypto, indexes, bonds, economy,
     FRED, ICE BofA, the data library), merged after the quick rows, duplicates dropped */
  function libSearch(q) {
    var L = root.JHSearchLib; q = String(q || '').trim();
    if (!L || !L.search || q.length < 2) return Promise.resolve([]);
    return Promise.resolve().then(function () { return L.search(q, { limit: 30 }); }).then(function (r) { return ((r && r.rows) || []).map(libRow).filter(Boolean); }, function () { return []; });
  }
  function stdSearch(q) {
    var N = root.JHStdNames; q = String(q || '').trim();
    if (!N || !N.find || !q) return Promise.resolve([]);
    return Promise.resolve().then(function () { return N.ready ? N.ready() : null; }).then(function () { return (N.find(q, 6) || []).map(stdRow).filter(Boolean); }).catch(function () { return []; });
  }
  var sugSeq = 0;
  function allSuggest(q, cb) {
    var my = ++sugSeq, first = suggest(q), N = root.JHStdNames, now = [];
    try { now = N && N.find ? (N.find(q, 6) || []).map(stdRow).filter(Boolean) : []; } catch (e) { now = []; }
    if (now.length) { var sn = {}; first = now.concat(first).filter(function (r) { var k = cleanSym(r.s); if (sn[k]) return false; sn[k] = 1; return true; }); }
    cb(first, false);
    Promise.all([stdSearch(q), libSearch(q)]).then(function (two) {
      if (my !== sugSeq) return;
      var seen = {}, out = [];
      two[0].concat(first, two[1]).forEach(function (r) { var k = cleanSym(r.s); if (!k || seen[k]) return; seen[k] = 1; out.push(r); });
      cb(out.slice(0, 28), true);
    });
  }
  function sugHtml(rows, attr, q, word) {
    var raw = cleanSym(q);
    var html = rows.map(function (r, i) { return '<button type="button" ' + attr + '="' + esc(r.s) + '" data-n="' + esc(r.n) + '" data-m="' + esc(r.m) + '"' + (i === 0 ? ' class="hi"' : '') + '><b>' + esc(LABEL[r.s] && LABEL[r.s] !== r.s ? LABEL[r.s] : labelOf(r.s)) + '</b> ' + esc(r.n) + ' <i>' + esc(r.t || r.m) + '</i></button>'; }).join('');
    if (raw && !rows.some(function (r) { return cleanSym(r.s) === raw; })) html += '<button type="button" ' + attr + '="' + esc(raw) + '"><b>' + esc(raw) + '</b> ' + word + ' as typed</button>';
    return html;
  }

  /* ---- render ---- */
  function status() {
    var sp = PERIODS.filter(function (p) { return p[0] === S.sort; })[0];
    var n = (S.shared || S.list).length, t = S.updated ? S.updated.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }) : '';
    var how = S.by === 'mine' ? 'your order (drag a tile to move it)' : S.by === 'flow' ? 'most institutional money in over ' + sp[1] + ' first' : 'strongest ' + sp[1] + ' first';
    $('mh-status').textContent = (busy ? 'Reading prices… ' : fbusy ? 'Reading flows… ' : '') + n + ' picks + S&P 500 · ' + how + (t ? ' · read ' + t : '');
  }
  function tile(it, rank) {
    var s = cleanSym(it.s), d = data[s], pin = isPin(s), sp = PERIODS.filter(function (p) { return p[0] === S.sort; })[0];
    var ty = TSY[s], lv = d && d.lv, label = pin ? 'S&P 500' : ty ? s.replace(/^US/, 'US ') : LABEL[s] || isSeries(s) ? labelOf(s) : s.replace(/USD$/, isCrypto(it) ? '' : 'USD');
    var nm = pin ? (S.by === 'mine' && S.pinAt ? 'Index' : 'Index · first') : ty ? ty[1] + ' yield' : nameOf(it);
    var v = d && d.ch ? d.ch[S.sort] : null, span = ty ? YSPAN[S.sort] : lv && d.sp ? d.sp[S.sort] : sp[4], fmt = ty ? bp : lv ? unitFmt(d.u) : pct;
    var f = flows[s], fk = f ? f.kind : null;
    var cells = PERIODS.map(function (p) {
      var x = d && d.ch ? d.ch[p[0]] : null, w = f && f.w ? f.w[p[0]] : null, st = flowState(w), fl;
      if (!f) fl = '<s class="fl">…</s><u></u>';
      else if (fk === 'none') fl = '<s class="fl na"></s><u></u>';
      else if (!w) fl = '<s class="fl na">no data</s><u></u>';
      else fl = '<s class="fl ' + st + '">' + (st === 'adding' ? '▲' : st === 'dumping' ? '▼' : '•') + usd(w.v) + '</s><u class="' + st + '">' + (st === 'adding' ? 'adding' : st === 'dumping' ? 'dumping' : 'steady') + '</u>';
      return '<span class="' + (p[0] === S.sort ? 'on ' : '') + cls(x) + '" title="' + esc((ty && d && d.pc && d.pc[p[0]] != null ? 'yield ' + pct(d.pc[p[0]]) + ' in ' + p[1] + ' · ' : '') + (lv && x == null && d.step > 1.5 * PDAYS[p[0]] ? 'this series comes out every ' + Math.round(d.step) + ' days, too seldom for ' + p[1] + ' · ' : '') + (f ? flowTip(fk, p[0], w, st, f) : '')) + '"><em>' + p[1] + '</em><b>' + (d ? fmt(x) : '…') + '</b>' + fl + '</span>';
    }).join('');
    var href = chartHref(it);
    return '<a class="mh-t' + (pin ? ' pin' : '') + (ty ? ' tsy' : '') + (lv ? ' lvl' : '') + '" draggable="false" data-s="' + esc(s) + '" data-v="' + (v == null ? '' : v.toFixed(3)) + '" href="' + esc(href) + '" style="' + tint(v, span) + '" title="' + esc((nm ? nm + ' · ' : '') + (d && d.asOf ? 'last ' + d.asOf : '')) + '">' +
      '<div class="mh-h"><b>' + esc(label) + '</b><i>' + (pin ? '★' : '#' + rank) + '</i>' + (pin ? '' : '<button class="mh-pen" type="button" data-pen="' + esc(s) + '" title="Change ' + esc(s) + ' to another asset" aria-label="Change ' + esc(s) + '">✎</button>') + '</div>' +
      '<div class="mh-n">' + esc(nm || ' ') + '</div>' +
      '<div class="mh-p">' + (d && (d.price || d.lv && d.price != null) ? (ty ? d.price.toFixed(2) + '%' : lv ? levelVal(d) : money(d.price)) : d && d.err ? '<span class="mut">no prices</span>' : '…') + (d && d.day != null ? ' <small class="' + cls(d.day) + '">' + fmt(d.day) + '</small>' : '') + '</div>' +
      '<div class="mh-c">' + cells + '</div>' +
      (pin ? '' : '<button class="mh-x" data-x="' + esc(s) + '" title="Remove ' + esc(s) + '">×</button>') + '</a>';
  }
  function render() {
    if (drag) { pending = true; return; }
    pending = false;
    var items = order(all(), data, S.sort, { by: S.by, pinAt: S.pinAt, flows: flows });
    $('mh').innerHTML = items.map(function (it, i) { return tile(it, i); }).join('');
    $('mh').classList.toggle('editing', edit);
    $('mh-by').innerHTML = BY.map(function (b) { return '<button class="mh-chip' + (b[0] === S.by ? ' on' : '') + '" data-by="' + b[0] + '">' + b[1] + '</button>'; }).join('');
    $('mh-sort').innerHTML = PERIODS.map(function (p) { return '<button class="mh-chip' + (p[0] === S.sort ? ' on' : '') + '" data-sort="' + p[0] + '">' + p[1] + '</button>'; }).join('');
    $('mh-edit').classList.toggle('on', edit); $('mh-edit').textContent = edit ? 'Done' : 'Edit';
    $('mh-shared').style.display = S.shared ? '' : 'none';
    if (S.shared) $('mh-shared-n').textContent = S.shared.length;
    status();
    $('mh').setAttribute('data-mh-ready', loaded && !busy ? '1' : '0');
    $('mh').setAttribute('data-mh-flows', floaded && !fbusy ? '1' : '0');
    $('mh').setAttribute('data-mh-by', S.by);
  }

  /* ---- drag a tile to move it: mouse or pen moves at once, a finger presses and holds (350 ms) first so the page still scrolls ---- */
  var drag = null, pending = false, noClick = 0, scrollRaf = 0;
  function shown() { return Array.prototype.map.call($('mh').querySelectorAll('.mh-t'), function (e) { return e.getAttribute('data-s'); }); }
  function dragBegin() {
    var d = drag, r = d.el.getBoundingClientRect(); d.on = true; d.before = shown();
    d.dx = d.x - r.left; d.dy = d.y - r.top;
    var g = d.el.cloneNode(true); g.className += ' mh-ghost'; g.removeAttribute('href');
    g.style.width = r.width + 'px'; g.style.height = r.height + 'px'; g.style.left = r.left + 'px'; g.style.top = r.top + 'px';
    document.body.appendChild(g); d.g = g; d.el.classList.add('drag'); document.body.classList.add('mh-dragging');
    if (d.touch && navigator.vibrate) { try { navigator.vibrate(15); } catch (e) { } }
  }
  function dragHit() {
    var d = drag; if (!d || !d.on) return;
    d.g.style.left = (d.x - d.dx) + 'px'; d.g.style.top = (d.y - d.dy) + 'px';
    var el = document.elementFromPoint(d.x, d.y), grid = $('mh'); if (!el) return;
    var tl = el.closest && el.closest('.mh-t');
    if (tl && tl !== d.el && tl.parentNode === grid) {
      var r = tl.getBoundingClientRect(), after = d.x > r.left + r.width / 2;
      if (after) { if (tl.nextSibling !== d.el) grid.insertBefore(d.el, tl.nextSibling); }
      else if (tl.previousSibling !== d.el) grid.insertBefore(d.el, tl);
    } else if (el === grid) {
      var last = grid.lastElementChild; if (last && last !== d.el) { var lr = last.getBoundingClientRect(); if (d.y > lr.bottom || (d.y > lr.top && d.x > lr.right)) grid.appendChild(d.el); }
    }
  }
  function autoScroll() {
    scrollRaf = 0; var d = drag; if (!d || !d.on) return;
    var edge = 70, v = d.y < edge ? -(edge - d.y) / 3 : d.y > innerHeight - edge ? (d.y - (innerHeight - edge)) / 3 : 0;
    if (v) { scrollBy(0, Math.max(-28, Math.min(28, v))); dragHit(); scrollRaf = requestAnimationFrame(autoScroll); }
  }
  function dragMove(x, y) { var d = drag; d.x = x; d.y = y; dragHit(); if (!scrollRaf) scrollRaf = requestAnimationFrame(autoScroll); }
  function dragEnd(cancel) {
    var d = drag; if (!d) return; drag = null; clearTimeout(d.timer);
    if (scrollRaf) { cancelAnimationFrame(scrollRaf); scrollRaf = 0; }
    if (!d.on) { if (pending) render(); return; }
    noClick = Date.now();
    if (d.g && d.g.parentNode) d.g.parentNode.removeChild(d.g);
    d.el.classList.remove('drag'); document.body.classList.remove('mh-dragging');
    var now = shown();
    if (!cancel && now.join(',') !== d.before.join(',')) {
      var r = applyOrder(S.shared || S.list, now); S.list = r.list; S.pinAt = r.pinAt; S.shared = null; S.by = 'mine'; save();
      $('mh-msg').textContent = 'Moved ' + (isPin(d.s) ? 'the S&P 500' : d.s) + '. Your order is saved and stays this way.';
    }
    render();
  }
  function startOn(t) { if (!t || !t.closest || t.closest('button')) return null; var el = t.closest('.mh-t'); return el && el.parentNode === $('mh') ? el : null; }
  function wireDrag() {
    var grid = $('mh');
    grid.addEventListener('dragstart', function (e) { e.preventDefault(); });
    grid.addEventListener('pointerdown', function (e) {
      if (e.pointerType === 'touch' || e.button !== 0 || drag) return;
      var el = startOn(e.target); if (!el) return;
      drag = { el: el, s: el.getAttribute('data-s'), x0: e.clientX, y0: e.clientY, x: e.clientX, y: e.clientY, on: false };
    });
    document.addEventListener('pointermove', function (e) {
      var d = drag; if (!d || d.touch || e.pointerType === 'touch') return;
      if (!d.on) { if (Math.abs(e.clientX - d.x0) + Math.abs(e.clientY - d.y0) < 6) return; d.x = e.clientX; d.y = e.clientY; dragBegin(); }
      e.preventDefault(); dragMove(e.clientX, e.clientY);
    });
    document.addEventListener('pointerup', function (e) { if (drag && !drag.touch && e.pointerType !== 'touch') dragEnd(false); });
    document.addEventListener('pointercancel', function (e) { if (drag && !drag.touch && e.pointerType !== 'touch') dragEnd(true); });
    grid.addEventListener('touchstart', function (e) {
      if (drag || e.touches.length !== 1) { if (drag && drag.touch && !drag.on) dragEnd(true); return; }
      var el = startOn(e.target); if (!el) return; var p = e.touches[0];
      drag = { el: el, s: el.getAttribute('data-s'), x0: p.clientX, y0: p.clientY, x: p.clientX, y: p.clientY, on: false, touch: true };
      drag.timer = setTimeout(function () { if (drag && drag.touch && !drag.on) dragBegin(); }, 350);
    }, { passive: true });
    document.addEventListener('touchmove', function (e) {
      var d = drag; if (!d || !d.touch) return; var p = e.touches[0]; if (!p) return;
      if (!d.on) { if (Math.abs(p.clientX - d.x0) + Math.abs(p.clientY - d.y0) > 10) dragEnd(true); return; }
      e.preventDefault(); dragMove(p.clientX, p.clientY);
    }, { passive: false });
    document.addEventListener('touchend', function () { if (drag && drag.touch) dragEnd(false); });
    document.addEventListener('touchcancel', function () { if (drag && drag.touch) dragEnd(true); });
    grid.addEventListener('contextmenu', function (e) { if (drag || Date.now() - noClick < 800) e.preventDefault(); });
    document.addEventListener('keydown', function (e) {
      if (e.key !== 'Escape' || !drag || !drag.on) return;
      var d = drag; d.before.forEach(function (s) { var el = $('mh').querySelector('.mh-t[data-s="' + s.replace(/["\\]/g, '') + '"]'); if (el) $('mh').appendChild(el); }); dragEnd(true);
    });
  }


  /* ---- actions ---- */
  function add(list) {
    var cur = S.shared || S.list, have = {}; cur.forEach(function (x) { have[cleanSym(x.s)] = 1; });
    var added = list.filter(function (x) { var s = cleanSym(x.s); if (!s || isPin(s) || have[s]) return false; have[s] = 1; return true; });
    if (!added.length) return 0;
    if (S.shared) { S.list = S.shared.concat(added); S.shared = null; } else S.list = cur.concat(added);
    save(); render();
    /* prices first, then the new picks' money flow, so Sort by money flow places them without a reload */
    pool(added, 6, compute).then(function () { render(); fbusy++; return pool(added, 6, function (it) { return loadFlow(it); }); })
      .then(function () { fbusy--; render(); }, function () { fbusy = Math.max(0, fbusy - 1); render(); });
    return added.length;
  }
  function remove(sym) {
    var base = S.shared || S.list; S.list = base.filter(function (x) { return cleanSym(x.s) !== sym; }); S.shared = null; save(); render();
  }
  function openSwap(sym, el) {
    swapOf = sym; var box = $('mh-swap'), r = el.getBoundingClientRect();
    $('mh-swap-s').textContent = sym; $('mh-sq').value = ''; $('mh-ssug').innerHTML = '';
    box.style.display = 'block';
    var w = Math.min(340, innerWidth - 16), left = Math.max(8, Math.min(r.left, innerWidth - w - 8));
    box.style.left = left + 'px'; box.style.top = Math.max(8, Math.min(r.bottom + 4, innerHeight - 240)) + 'px'; box.style.width = w + 'px';
    instruments(); setTimeout(function () { $('mh-sq').focus(); }, 0);
  }
  function closeSwap() { swapOf = null; $('mh-swap').style.display = 'none'; }
  function doSwap(to) {
    var from = swapOf; if (!from) return; var s = cleanSym(to.s); closeSwap();
    if (!s || s === from) return;
    S.list = swap(S.shared || S.list, from, to); S.shared = null; delete flows[from]; save(); render();
    var it = S.list.filter(function (x) { return cleanSym(x.s) === s; })[0];
    $('mh-msg').textContent = 'Changed ' + from + ' to ' + s + '.';
    if (it) compute(it).then(function () { render(); return loadFlow(it); }).then(render);
  }
  function showSwapSug() {
    var q = $('mh-sq').value; if (!q.trim()) { $('mh-ssug').innerHTML = ''; return; }
    instruments().then(function () {
      allSuggest(q, function (rows) { if ($('mh-sq').value !== q) return; $('mh-ssug').innerHTML = sugHtml(rows, 'data-to', q, 'use'); });
    });
  }
  function setSort(k) { S.sort = k; save(); render(); }
  function setBy(k) { if (!BY.some(function (b) { return b[0] === k; })) return; S.by = k; save(); render(); $('mh-msg').textContent = k === 'mine' ? 'Your own order. Drag a tile to move it; it stays where you put it.' : k === 'flow' ? 'Most institutional money in first, for the period you pick.' : 'Strongest first, for the period you pick.'; }
  function closeSug() { $('mh-sug').innerHTML = ''; $('mh-sug').style.display = 'none'; }
  function showSug() {
    var q = $('mh-q').value; if (!q.trim()) return closeSug();
    instruments().then(function () {
      allSuggest(q, function (rows, done) {
        if ($('mh-q').value !== q) return;
        var html = sugHtml(rows, 'data-add', q, 'add');
        $('mh-sug').innerHTML = html; $('mh-sug').style.display = html ? 'block' : 'none'; $('mh-sug').setAttribute('data-lib', done ? '1' : '0');
      });
    });
  }
  function share() {
    var u = location.origin + location.pathname + '?s=' + (S.shared || S.list).map(function (x) { return encodeURIComponent(cleanSym(x.s)); }).join(',');
    var done = function () { $('mh-msg').textContent = 'Share link copied. Open it on any device to see this list.'; };
    try { navigator.clipboard.writeText(u).then(done, function () { prompt('Copy this link', u); }); } catch (e) { prompt('Copy this link', u); }
  }
  function wire() {
    document.addEventListener('click', function (e) {
      var t = e.target.closest ? e.target : e.target.parentNode;
      var x = t.closest('[data-x]'); if (x) { e.preventDefault(); e.stopPropagation(); remove(x.getAttribute('data-x')); return; }
      var pen = t.closest('[data-pen]'); if (pen) { e.preventDefault(); e.stopPropagation(); openSwap(pen.getAttribute('data-pen'), pen.closest('.mh-t') || pen); return; }
      var to = t.closest('[data-to]'); if (to) { e.preventDefault(); doSwap({ s: to.getAttribute('data-to'), n: to.getAttribute('data-n') || undefined, m: to.getAttribute('data-m') || undefined }); return; }
      if (t.closest('#mh-swap-rm')) { var rs = swapOf; closeSwap(); if (rs) { remove(rs); $('mh-msg').textContent = 'Removed ' + rs + '.'; } return; }
      if (t.closest('#mh-swap-x')) { closeSwap(); return; }
      if (swapOf && !t.closest('#mh-swap')) closeSwap();
      var tl = t.closest('.mh-t'); if (tl && (edit || Date.now() - noClick < 600)) { e.preventDefault(); return; }
      var bb = t.closest('[data-by]'); if (bb) { setBy(bb.getAttribute('data-by')); return; }
      var so = t.closest('[data-sort]'); if (so) { setSort(so.getAttribute('data-sort')); return; }
      var ad = t.closest('[data-add]'); if (ad) { var n = add([{ s: ad.getAttribute('data-add'), n: ad.getAttribute('data-n') || undefined, m: ad.getAttribute('data-m') || undefined }]); $('mh-q').value = ''; closeSug(); $('mh-msg').textContent = n ? 'Added ' + labelOf(cleanSym(ad.getAttribute('data-add'))) + '.' : 'Already on your map.'; return; }
      var pk = t.closest('[data-pack]'); if (pk) { var p = PACKS[+pk.getAttribute('data-pack')]; var k = add(p[1].map(function (s) { return { s: s }; })); $('mh-msg').textContent = k ? 'Added ' + k + ' from ' + p[0] + '.' : 'All of ' + p[0] + ' is already on your map.'; $('mh-packs').open = false; return; }
      if (!t.closest('#mh-add')) closeSug();
    });
    $('mh-q').addEventListener('input', showSug);
    $('mh-sq').addEventListener('input', showSwapSug);
    $('mh-swap-f').addEventListener('submit', function (e) { e.preventDefault(); var h = $('mh-ssug').querySelector('button.hi') || $('mh-ssug').querySelector('button'); if (h) h.click(); else if ($('mh-sq').value.trim()) doSwap({ s: $('mh-sq').value }); });
    document.addEventListener('keydown', function (e) { if (e.key === 'Escape' && swapOf) closeSwap(); });
    $('mh-q').addEventListener('focus', function () { instruments(); if (root.JHStdNames && root.JHStdNames.ready) { try { root.JHStdNames.ready(); } catch (e) { } } if (root.JHSearchLib && root.JHSearchLib.manifest) { try { root.JHSearchLib.manifest(); } catch (e) { } } });
    $('mh-add').addEventListener('submit', function (e) { e.preventDefault(); var h = $('mh-sug').querySelector('button.hi') || $('mh-sug').querySelector('button'); if (h) h.click(); else if ($('mh-q').value.trim()) { add(parseList($('mh-q').value)); $('mh-q').value = ''; } });
    $('mh-edit').addEventListener('click', function () { edit = !edit; render(); });
    $('mh-paste').addEventListener('click', function () { var t = prompt('Paste symbols, separated by spaces or commas (for example NVDA, GLD, BTCUSD)'); if (t) { var n = add(parseList(t)); $('mh-msg').textContent = 'Added ' + n + '.'; } });
    $('mh-reset').addEventListener('click', function () { if (confirm('Go back to the starter list? Your own picks on this map will be replaced.')) { var s = starter(); S.list = s.list; S.shared = null; save(); render(); refresh(); } });
    $('mh-share').addEventListener('click', share);
    $('mh-reload').addEventListener('click', function () { refresh(true); });
    $('mh-keep').addEventListener('click', function () { S.list = S.shared; S.shared = null; save(); render(); history.replaceState(null, '', location.pathname); });
    $('mh-mine').addEventListener('click', function () { S.shared = null; render(); history.replaceState(null, '', location.pathname); refresh(); });
    $('mh-packs-l').innerHTML = PACKS.map(function (p, i) { return '<button data-pack="' + i + '">' + esc(p[0]) + ' <i>' + p[1].length + '</i></button>'; }).join('');
    document.addEventListener('visibilitychange', function () { if (!document.hidden) relive(); });
    root.addEventListener('jh-usersync', function (e) {
      if (!e.detail || e.detail.key !== 'myheat') return;
      try { var st = normState(JSON.parse(localStorage.getItem(KEY) || 'null')); S.list = st.list; S.sort = st.sort; S.by = st.by; S.pinAt = st.pinAt; S.ts = st.ts; render(); refresh(); } catch (er) { }
    });
  }
  root.jhMyHeat = { state: function () { return { loaded: loaded, flowsLoaded: floaded && !fbusy, list: (S.shared || S.list).map(function (x) { return cleanSym(x.s); }), sort: S.sort, by: S.by, pinAt: S.pinAt, shown: shown(), busy: busy, data: data, live: live, flows: flows }; },
    add: function (s) { return add(parseList(s)); }, by: setBy, remove: function (s) { remove(cleanSym(s)); }, sort: setSort, refresh: refresh,
    swap: function (from, to) { swapOf = cleanSym(from); doSwap({ s: to }); }, openSwap: function (s) { var el = document.querySelector('.mh-t[data-s="' + cleanSym(s) + '"]'); if (el) openSwap(cleanSym(s), el); } };
  wire(); wireDrag(); render(); syncNote(); instruments();
  refresh();
  timer = setInterval(relive, 60000);
  setTimeout(syncNote, 3000);
})(typeof window !== 'undefined' ? window : globalThis);
