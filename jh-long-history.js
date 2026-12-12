/* jh-reskin-skip
 * jh-long-history.js - "The long view": each engine's measures from 1996 on, with the change from a year earlier.
 *
 * Khalid, 2026-12-12: "Continue with visuals for the engines . Always think if tgr best visuals to interpret the engine
 * data and make sure it goes at least back to 1996 and add year change to detect trends reversal".
 *
 * Engine documents mostly hold a recent window, so this section charts the official series each engine reads (FRED,
 * the Fed, BLS, Census, BEA, ICE BofA, Cboe, and index prices), as the site's own routes serve them:
 *     /series?id=FRED:<id>                                   warehouse history, averaged to months
 *     /yf-ohlc?symbol=<sym>&range=max&interval=1mo&nowarehouse=1   month-end closes
 * For every measure a card shows the level since 1996 (a log scale for prices that grew many times over, a filled band
 * around zero for spreads and curves that change sign), the year change under it as bars, and marks where the year
 * change crossed zero. The reading above each chart says where the year change stands, which way it has moved over
 * the last three months and since when. A measure whose source starts after 1996 says so on its card. Grey bands are
 * US recessions (NBER, FRED:USREC).
 *
 * The page map (PAGES) names the themes each engine page gets; THEMES name the series and how each one reads (how:
 * 'pct' a percent change for levels, 'pts' a change in points for rates and spreads; bad:'up' when a rise is bad news,
 * which colours its marks). The engine pages hook in jh-engine-pages.js loads this file on every page; a page that is
 * not in the map gets nothing. It sends nothing anywhere and keeps nothing.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else { root.JHLongHistory = api; api.boot(root); }
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.3';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var FROM = '1996-01';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

  /* ---- what each theme charts ------------------------------------------------------------------------------------
     id, name, how ('pct' | 'pts'), kind ('line' | 'log' | 'zero'), unit (how the level reads), bad ('up' when a rise
     is bad news), note (one line on what it is). Every id below answered on the live routes in ops 7620. */
  var S = {
    spx: { id: 'YF:^GSPC', name: 'S&P 500', how: 'pct', kind: 'log', unit: 'pts', note: 'Month-end close.' },
    ndx: { id: 'FRED:NASDAQCOM', name: 'Nasdaq Composite', how: 'pct', kind: 'log', unit: 'pts', note: 'Month average of daily closes.' },
    rut: { id: 'YF:^RUT', name: 'Russell 2000 (small companies)', how: 'pct', kind: 'log', unit: 'pts' },
    sox: { id: 'YF:^SOX', name: 'Philadelphia semiconductor index', how: 'pct', kind: 'log', unit: 'pts' },
    vix: { id: 'FRED:VIXCLS', name: 'VIX (expected S&P 500 swings)', how: 'pts', kind: 'line', unit: 'lvl', bad: 'up' },
    dji: { id: 'YF:^DJI', name: 'Dow Jones Industrial Average', how: 'pct', kind: 'log', unit: 'pts' },
    // growth and industry
    indpro: { id: 'FRED:INDPRO', name: 'Industrial production', how: 'pct', kind: 'line', unit: 'idx', note: 'Index, 2017 = 100.' },
    ipman: { id: 'FRED:IPMAN', name: 'Manufacturing output', how: 'pct', kind: 'line', unit: 'idx' },
    tcu: { id: 'FRED:TCU', name: 'Capacity in use, all industry', how: 'pts', kind: 'line', unit: '%' },
    cfnai: { id: 'FRED:CFNAI', name: 'Chicago Fed national activity index', how: 'pts', kind: 'zero', unit: 'lvl', note: 'Above zero means growth above trend.' },
    gdp: { id: 'FRED:GDPC1', name: 'Real GDP', how: 'pct', kind: 'line', unit: '$B', note: 'Quarterly, inflation-adjusted.' },
    retail: { id: 'FRED:RSAFS', name: 'Retail sales', how: 'pct', kind: 'line', unit: '$M', note: 'Starts 1992.' },
    durable: { id: 'FRED:DGORDER', name: 'Durable goods orders', how: 'pct', kind: 'line', unit: '$M' },
    coreorders: { id: 'FRED:NEWORDER', name: 'Core capital goods orders', how: 'pct', kind: 'line', unit: '$M', note: 'Nondefense, excluding aircraft: business spending plans.' },
    mfgorders: { id: 'FRED:AMTMNO', name: 'Manufacturers\' new orders', how: 'pct', kind: 'line', unit: '$M' },
    backlog: { id: 'FRED:AMTMUO', name: 'Unfilled orders (backlog)', how: 'pct', kind: 'line', unit: '$M' },
    invsales: { id: 'FRED:ISRATIO', name: 'Business inventories to sales', how: 'pts', kind: 'line', unit: 'x', bad: 'up' },
    semis: { id: 'FRED:IPG3344S', name: 'Semiconductor production', how: 'pct', kind: 'log', unit: 'idx' },
    profits: { id: 'FRED:CP', name: 'Corporate profits after tax', how: 'pct', kind: 'line', unit: '$B', note: 'Quarterly.' },
    // labor
    unrate: { id: 'FRED:UNRATE', name: 'Unemployment rate', how: 'pts', kind: 'line', unit: '%', bad: 'up' },
    payems: { id: 'FRED:PAYEMS', name: 'Payroll jobs', how: 'pct', kind: 'line', unit: 'k' },
    claims: { id: 'FRED:ICSA', name: 'Initial jobless claims', how: 'pct', kind: 'line', unit: 'n', bad: 'up', note: 'Weekly, averaged to months.' },
    ccsa: { id: 'FRED:CCSA', name: 'Continuing jobless claims', how: 'pct', kind: 'line', unit: 'n', bad: 'up' },
    openings: { id: 'FRED:JTSJOL', name: 'Job openings', how: 'pct', kind: 'line', unit: 'k', note: 'Starts December 2000.' },
    sahm: { id: 'FRED:SAHMREALTIME', name: 'Sahm rule recession gauge', how: 'pts', kind: 'line', unit: 'pp', bad: 'up', note: '0.5 or more has marked every recession since 1970.' },
    wages: { id: 'FRED:AHETPI', name: 'Hourly pay, production workers', how: 'pct', kind: 'line', unit: '$' },
    mfgjobs: { id: 'FRED:MANEMP', name: 'Manufacturing jobs', how: 'pct', kind: 'line', unit: 'k' },
    temps: { id: 'FRED:TEMPHELPS', name: 'Temporary help jobs', how: 'pct', kind: 'line', unit: 'k', note: 'Often turns before total payrolls.' },
    // inflation
    cpi: { id: 'FRED:CPIAUCSL', name: 'Consumer prices (CPI)', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    corecpi: { id: 'FRED:CPILFESL', name: 'Core consumer prices', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    corepce: { id: 'FRED:PCEPILFE', name: 'Core PCE prices (the Fed\'s gauge)', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    ppi: { id: 'FRED:PPIACO', name: 'Producer prices, all commodities', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    ppifg: { id: 'FRED:WPSFD4131', name: 'Producer prices, finished goods', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    mich: { id: 'FRED:MICH', name: 'Expected inflation, next year (Michigan)', how: 'pts', kind: 'line', unit: '%', bad: 'up' },
    shelter: { id: 'FRED:CUSR0000SAH1', name: 'Shelter prices', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    // housing and consumer
    starts: { id: 'FRED:HOUST', name: 'Housing starts', how: 'pct', kind: 'line', unit: 'k' },
    permits: { id: 'FRED:PERMIT', name: 'Building permits', how: 'pct', kind: 'line', unit: 'k' },
    caseshiller: { id: 'FRED:CSUSHPINSA', name: 'Home prices (Case-Shiller national)', how: 'pct', kind: 'line', unit: 'idx' },
    newhomes: { id: 'FRED:HSN1F', name: 'New home sales', how: 'pct', kind: 'line', unit: 'k' },
    mortgage: { id: 'FRED:MORTGAGE30US', name: '30-year mortgage rate', how: 'pts', kind: 'line', unit: '%', bad: 'up' },
    sentiment: { id: 'FRED:UMCSENT', name: 'Consumer sentiment (Michigan)', how: 'pct', kind: 'line', unit: 'idx' },
    pce: { id: 'FRED:PCE', name: 'Consumer spending', how: 'pct', kind: 'line', unit: '$B' },
    credit: { id: 'FRED:TOTALSL', name: 'Consumer credit', how: 'pct', kind: 'line', unit: '$M' },
    ccdelinq: { id: 'FRED:DRCCLACBS', name: 'Credit card delinquency rate', how: 'pts', kind: 'line', unit: '%', bad: 'up', note: 'Quarterly, banks.' },
    saving: { id: 'FRED:PSAVERT', name: 'Personal saving rate', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    // rates and curve
    dgs10: { id: 'FRED:DGS10', name: '10-year Treasury yield', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    dgs2: { id: 'FRED:DGS2', name: '2-year Treasury yield', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    dgs30: { id: 'FRED:DGS30', name: '30-year Treasury yield', how: 'pts', kind: 'line', unit: '%', note: 'Not issued from 2002 to 2006.', bad: 'none' },
    t10y2y: { id: 'FRED:T10Y2Y', name: 'Yield curve: 10-year minus 2-year', how: 'pts', kind: 'zero', unit: 'pp', note: 'Below zero (inverted) has come before every recession since 1976.', bad: 'none' },
    t10y3m: { id: 'FRED:T10Y3M', name: 'Yield curve: 10-year minus 3-month', how: 'pts', kind: 'zero', unit: 'pp', bad: 'none' },
    dff: { id: 'FRED:DFF', name: 'Fed funds rate', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    tbill: { id: 'FRED:TB3MS', name: '3-month Treasury bill', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    real10: { id: 'FRED:DFII10', name: '10-year real yield (TIPS)', how: 'pts', kind: 'line', unit: '%', note: 'Starts 2003.', bad: 'none' },
    termprem: { id: 'FRED:THREEFYTP10', name: '10-year term premium (Kim-Wright)', how: 'pts', kind: 'zero', unit: 'pp', bad: 'none' },
    breakeven: { id: 'FRED:T10YIE', name: '10-year breakeven inflation', how: 'pts', kind: 'line', unit: '%', note: 'Starts 2003.', bad: 'none' },
    // credit and stress
    hy: { id: 'FRED:BAMLH0A0HYM2', name: 'High-yield bond spread', how: 'pts', kind: 'line', unit: 'pp', bad: 'up', note: 'ICE BofA, over Treasuries. Starts December 1996.' },
    ig: { id: 'FRED:BAMLC0A0CM', name: 'Investment-grade bond spread', how: 'pts', kind: 'line', unit: 'pp', bad: 'up', note: 'ICE BofA. Starts December 1996.' },
    ccc: { id: 'FRED:BAMLH0A3HYC', name: 'CCC-rated bond spread', how: 'pts', kind: 'line', unit: 'pp', bad: 'up', note: 'Weakest borrowers. Starts December 1996.' },
    baa: { id: 'FRED:BAA10Y', name: 'Baa corporate yield over 10-year', how: 'pts', kind: 'line', unit: 'pp', bad: 'up' },
    emspread: { id: 'FRED:BAMLEMCBPIOAS', name: 'Emerging market corporate spread', how: 'pts', kind: 'line', unit: 'pp', bad: 'up', note: 'Starts 1998.' },
    nfci: { id: 'FRED:NFCI', name: 'Chicago Fed financial conditions', how: 'pts', kind: 'zero', unit: 'lvl', bad: 'up', note: 'Above zero means tighter than average.' },
    stlfsi: { id: 'FRED:STLFSI4', name: 'St. Louis Fed financial stress', how: 'pts', kind: 'zero', unit: 'lvl', bad: 'up' },
    lending: { id: 'FRED:DRTSCILM', name: 'Banks tightening business loans', how: 'pts', kind: 'zero', unit: '%', bad: 'up', note: 'Net share of banks, quarterly survey.' },
    // money and the Fed
    walcl: { id: 'FRED:WALCL', name: 'Fed balance sheet', how: 'pct', kind: 'line', unit: '$M', note: 'Starts December 2002.' },
    m2: { id: 'FRED:M2SL', name: 'M2 money supply', how: 'pct', kind: 'line', unit: '$B' },
    tga: { id: 'FRED:WTREGEN', name: 'Treasury cash at the Fed (TGA)', how: 'pct', kind: 'line', unit: '$M', bad: 'up' },
    reserves: { id: 'FRED:TOTRESNS', name: 'Bank reserves', how: 'pct', kind: 'log', unit: '$B' },
    base: { id: 'FRED:BOGMBASE', name: 'Monetary base', how: 'pct', kind: 'log', unit: '$M' },
    rrp: { id: 'FRED:RRPONTSYD', name: 'Fed overnight reverse repo', how: 'pts', kind: 'line', unit: '$B', note: 'Starts 2003.', bad: 'none' },
    // banks
    loans: { id: 'FRED:TOTLL', name: 'Bank loans and leases', how: 'pct', kind: 'line', unit: '$B' },
    busloans: { id: 'FRED:BUSLOANS', name: 'Business loans', how: 'pct', kind: 'line', unit: '$B' },
    deposits: { id: 'FRED:DPSACBW027SBOG', name: 'Bank deposits', how: 'pct', kind: 'line', unit: '$B' },
    // dollar, currencies, commodities
    dxy: { id: 'YF:DX-Y.NYB', name: 'US dollar index (DXY)', how: 'pct', kind: 'line', unit: 'idx', bad: 'none' },
    broad: { id: 'FRED:DTWEXBGS', name: 'Broad trade-weighted dollar', how: 'pct', kind: 'line', unit: 'idx', note: 'Starts 2006.', bad: 'none' },
    eur: { id: 'FRED:DEXUSEU', name: 'Euro in dollars', how: 'pct', kind: 'line', unit: '$', note: 'Starts 1999 with the euro.', bad: 'none' },
    jpy: { id: 'FRED:DEXJPUS', name: 'Yen per dollar', how: 'pct', kind: 'line', unit: '¥', bad: 'none' },
    cny: { id: 'FRED:DEXCHUS', name: 'Yuan per dollar', how: 'pct', kind: 'line', unit: '¥', bad: 'none' },
    gbp: { id: 'FRED:DEXUSUK', name: 'Pound in dollars', how: 'pct', kind: 'line', unit: '$', bad: 'none' },
    krw: { id: 'FRED:DEXKOUS', name: 'Won per dollar', how: 'pct', kind: 'line', unit: '₩', bad: 'none' },
    twd: { id: 'FRED:DEXTAUS', name: 'Taiwan dollars per US dollar', how: 'pct', kind: 'line', unit: 'NT$', bad: 'none' },
    oil: { id: 'FRED:DCOILWTICO', name: 'Crude oil (WTI)', how: 'pct', kind: 'log', unit: '$', bad: 'none' },
    brent: { id: 'FRED:DCOILBRENTEU', name: 'Crude oil (Brent)', how: 'pct', kind: 'log', unit: '$', bad: 'none' },
    natgas: { id: 'FRED:DHHNGSP', name: 'Natural gas (Henry Hub)', how: 'pct', kind: 'log', unit: '$', note: 'Starts 1997.', bad: 'none' },
    gasoline: { id: 'FRED:GASREGW', name: 'Gasoline, regular, US average', how: 'pct', kind: 'line', unit: '$', bad: 'up' },
    copper: { id: 'FRED:PCOPPUSDM', name: 'Copper price', how: 'pct', kind: 'log', unit: '$/t' },
    aluminum: { id: 'FRED:PALUMUSDM', name: 'Aluminum price', how: 'pct', kind: 'line', unit: '$/t' },
    metals: { id: 'FRED:PMETAINDEXM', name: 'Base metals price index (IMF)', how: 'pct', kind: 'log', unit: 'idx' },
    ironore: { id: 'FRED:PIORECRUSDM', name: 'Iron ore price', how: 'pct', kind: 'log', unit: '$/t' },
    wheat: { id: 'FRED:PWHEAMTUSDM', name: 'Wheat price', how: 'pct', kind: 'line', unit: '$/t' },
    gold: { id: 'YF:GC=F', name: 'Gold', how: 'pct', kind: 'log', unit: '$', note: 'Futures, starts 2000.' },
    silver: { id: 'YF:SI=F', name: 'Silver', how: 'pct', kind: 'log', unit: '$', note: 'Futures, starts 2000.' },
    btc: { id: 'YF:BTC-USD', name: 'Bitcoin', how: 'pct', kind: 'log', unit: '$', note: 'Starts September 2014.' },
    eth: { id: 'YF:ETH-USD', name: 'Ether', how: 'pct', kind: 'log', unit: '$', note: 'Starts November 2017.' },
    // trade, freight, government
    tradebal: { id: 'FRED:BOPGSTB', name: 'Trade balance, goods and services', how: 'pts', kind: 'zero', unit: '$M', note: 'Starts 1992.', bad: 'none' },
    imports: { id: 'FRED:IMPGS', name: 'Imports', how: 'pct', kind: 'line', unit: '$B', note: 'Quarterly.', bad: 'none' },
    exports: { id: 'FRED:EXPGS', name: 'Exports', how: 'pct', kind: 'line', unit: '$B', note: 'Quarterly.' },
    rail: { id: 'FRED:RAILFRTCARLOADSD11', name: 'Rail freight carloads', how: 'pct', kind: 'line', unit: 'n', note: 'Starts 2000.' },
    freight: { id: 'FRED:TSIFRGHT', name: 'Freight transportation index', how: 'pct', kind: 'line', unit: 'idx', note: 'Starts 2000.' },
    cass: { id: 'FRED:FRGSHPUSM649NCIS', name: 'Cass freight shipments', how: 'pct', kind: 'line', unit: 'idx', note: 'Starts 1999.' },
    truck: { id: 'FRED:TRUCKD11', name: 'Truck tonnage', how: 'pct', kind: 'line', unit: 'idx', note: 'Starts 2000.' },
    chinaimports: { id: 'FRED:IMPCH', name: 'US imports from China', how: 'pct', kind: 'line', unit: '$M', bad: 'none' },
    debt: { id: 'FRED:GFDEBTN', name: 'Federal debt', how: 'pct', kind: 'line', unit: '$M', note: 'Quarterly.' },
    deficit: { id: 'FRED:MTSDS133FMS', name: 'Monthly federal surplus or deficit', how: 'pts', kind: 'zero', unit: '$M', bad: 'none' },
    foreignust: { id: 'FRED:FDHBFIN', name: 'Treasuries held by foreigners', how: 'pct', kind: 'line', unit: '$B', note: 'Quarterly.' },
    interest: { id: 'FRED:A091RC1Q027SBEA', name: 'Federal interest payments', how: 'pct', kind: 'line', unit: '$B', bad: 'up', note: 'Quarterly, yearly rate.' },
    // recession and the world
    recprob: { id: 'FRED:RECPROUSM156N', name: 'Recession probability (smoothed)', how: 'pts', kind: 'line', unit: '%', bad: 'up', note: 'Chauvet-Piger model.' },
    cliUS: { id: 'FRED:USALOLITONOSTSAM', name: 'OECD leading indicator, US', how: 'pts', kind: 'line', unit: 'idx', note: '100 is trend; turns ahead of activity.' },
    cliCN: { id: 'FRED:CHNLOLITONOSTSAM', name: 'OECD leading indicator, China', how: 'pts', kind: 'line', unit: 'idx' },
    cliJP: { id: 'FRED:JPNLOLITONOSTSAM', name: 'OECD leading indicator, Japan', how: 'pts', kind: 'line', unit: 'idx' },
    cliKR: { id: 'FRED:KORLOLITONOSTSAM', name: 'OECD leading indicator, Korea', how: 'pts', kind: 'line', unit: 'idx' },
    epu: { id: 'FRED:USEPUINDXD', name: 'Economic policy uncertainty, US', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    gepu: { id: 'FRED:GEPUCURRENT', name: 'Global policy uncertainty', how: 'pct', kind: 'line', unit: 'idx', bad: 'up', note: 'Starts 1997.' },
    // Europe and Asia
    ecbrate: { id: 'FRED:ECBDFR', name: 'ECB deposit rate', how: 'pts', kind: 'line', unit: '%', note: 'Starts 1999.', bad: 'none' },
    hicp: { id: 'FRED:CP0000EZ19M086NEST', name: 'Euro area consumer prices (HICP)', how: 'pct', kind: 'line', unit: 'idx', bad: 'up' },
    eaunemp: { id: 'FRED:LRHUTTTTEZM156S', name: 'Euro area unemployment rate', how: 'pts', kind: 'line', unit: '%', bad: 'up' },
    bund: { id: 'FRED:IRLTLT01DEM156N', name: 'German 10-year yield', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    btp: { id: 'FRED:IRLTLT01ITM156N', name: 'Italian 10-year yield', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    gilt: { id: 'FRED:IRLTLT01GBM156N', name: 'UK 10-year yield', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    jgb: { id: 'FRED:IRLTLT01JPM156N', name: 'Japan 10-year yield', how: 'pts', kind: 'line', unit: '%', bad: 'none' },
    dax: { id: 'YF:^GDAXI', name: 'DAX (Germany)', how: 'pct', kind: 'log', unit: 'pts' },
    stoxx: { id: 'YF:^STOXX50E', name: 'Euro Stoxx 50', how: 'pct', kind: 'log', unit: 'pts' },
    ftse: { id: 'YF:^FTSE', name: 'FTSE 100 (UK)', how: 'pct', kind: 'log', unit: 'pts' },
    nikkei: { id: 'YF:^N225', name: 'Nikkei 225 (Japan)', how: 'pct', kind: 'log', unit: 'pts' },
    hsi: { id: 'YF:^HSI', name: 'Hang Seng (Hong Kong)', how: 'pct', kind: 'log', unit: 'pts' },
    shanghai: { id: 'YF:000001.SS', name: 'Shanghai Composite', how: 'pct', kind: 'log', unit: 'pts' },
    kospi: { id: 'YF:^KS11', name: 'KOSPI (Korea)', how: 'pct', kind: 'log', unit: 'pts' },
    taiex: { id: 'YF:^TWII', name: 'TAIEX (Taiwan)', how: 'pct', kind: 'log', unit: 'pts' },
    bovespa: { id: 'YF:^BVSP', name: 'Bovespa (Brazil)', how: 'pct', kind: 'log', unit: 'pts' },
    tsx: { id: 'YF:^GSPTSE', name: 'TSX (Canada)', how: 'pct', kind: 'log', unit: 'pts' },
    eem: { id: 'YF:EEM', name: 'Emerging markets fund (EEM)', how: 'pct', kind: 'log', unit: '$', note: 'Starts 2003.' },
    // sectors (Select Sector funds start December 1998)
    xlk: { id: 'YF:XLK', name: 'Technology (XLK)', how: 'pct', kind: 'log', unit: '$' },
    xlf: { id: 'YF:XLF', name: 'Financials (XLF)', how: 'pct', kind: 'log', unit: '$' },
    xle: { id: 'YF:XLE', name: 'Energy (XLE)', how: 'pct', kind: 'log', unit: '$' },
    xli: { id: 'YF:XLI', name: 'Industrials (XLI)', how: 'pct', kind: 'log', unit: '$' },
    xlv: { id: 'YF:XLV', name: 'Health care (XLV)', how: 'pct', kind: 'log', unit: '$' },
    xly: { id: 'YF:XLY', name: 'Consumer discretionary (XLY)', how: 'pct', kind: 'log', unit: '$' },
    xlp: { id: 'YF:XLP', name: 'Consumer staples (XLP)', how: 'pct', kind: 'log', unit: '$' },
    xlu: { id: 'YF:XLU', name: 'Utilities (XLU)', how: 'pct', kind: 'log', unit: '$' },
    xlb: { id: 'YF:XLB', name: 'Materials (XLB)', how: 'pct', kind: 'log', unit: '$' },
    tlt: { id: 'YF:TLT', name: 'Long Treasury bonds fund (TLT)', how: 'pct', kind: 'line', unit: '$', note: 'Starts 2002.' },
    hyg: { id: 'YF:HYG', name: 'High-yield bond fund (HYG)', how: 'pct', kind: 'line', unit: '$', note: 'Starts 2007.' }
  };

  var THEMES = {
    stocks: ['spx', 'ndx', 'rut', 'vix'],
    tech: ['spx', 'ndx', 'sox', 'semis'],
    growth: ['spx', 'indpro', 'cfnai', 'gdp', 'retail', 'coreorders'],
    industry: ['spx', 'indpro', 'ipman', 'tcu', 'mfgorders', 'backlog', 'invsales', 'mfgjobs'],
    labor: ['spx', 'unrate', 'payems', 'claims', 'ccsa', 'openings', 'sahm', 'temps', 'wages'],
    inflation: ['spx', 'cpi', 'corecpi', 'corepce', 'ppi', 'mich', 'breakeven', 'shelter'],
    ppi: ['spx', 'ppi', 'ppifg', 'cpi', 'oil', 'copper'],
    housing: ['spx', 'starts', 'permits', 'newhomes', 'caseshiller', 'mortgage'],
    consumer: ['spx', 'sentiment', 'pce', 'retail', 'credit', 'ccdelinq', 'saving'],
    rates: ['spx', 'dgs10', 'dgs2', 't10y2y', 't10y3m', 'dff', 'real10', 'termprem'],
    curve: ['spx', 't10y2y', 't10y3m', 'dgs10', 'dgs2', 'termprem'],
    credit: ['spx', 'hy', 'ig', 'ccc', 'baa', 'nfci', 'lending'],
    stress: ['spx', 'vix', 'hy', 'stlfsi', 'nfci', 't10y3m'],
    liquidity: ['spx', 'walcl', 'm2', 'reserves', 'tga', 'rrp', 'nfci'],
    funding: ['spx', 'dff', 'tbill', 'rrp', 'reserves', 'stlfsi'],
    banks: ['spx', 'loans', 'busloans', 'deposits', 'lending', 'm2'],
    dollar: ['spx', 'dxy', 'broad', 'eur', 'jpy', 'cny', 'gold'],
    commodities: ['spx', 'oil', 'copper', 'metals', 'gold', 'silver', 'natgas'],
    metals: ['spx', 'copper', 'aluminum', 'metals', 'ironore', 'gold', 'silver'],
    energy: ['spx', 'oil', 'brent', 'natgas', 'gasoline'],
    crypto: ['spx', 'btc', 'eth', 'ndx', 'm2'],
    trade: ['spx', 'tradebal', 'imports', 'exports', 'chinaimports', 'dxy'],
    freight: ['spx', 'cass', 'rail', 'truck', 'freight', 'indpro'],
    fiscal: ['spx', 'debt', 'deficit', 'interest', 'foreignust', 'dgs10'],
    recession: ['spx', 'recprob', 'sahm', 't10y3m', 'cliUS', 'claims', 'unrate'],
    world: ['spx', 'stoxx', 'nikkei', 'shanghai', 'hsi', 'eem', 'cliUS', 'cliCN'],
    europe: ['spx', 'stoxx', 'dax', 'ecbrate', 'hicp', 'eaunemp', 'bund', 'btp', 'eur'],
    asia: ['spx', 'nikkei', 'kospi', 'taiex', 'hsi', 'shanghai', 'cliKR', 'cliJP', 'krw', 'twd'],
    sectors: ['spx', 'xlk', 'xlf', 'xle', 'xli', 'xlv', 'xly', 'xlp', 'xlu', 'xlb'],
    earnings: ['spx', 'profits', 'ndx', 'gdp'],
    bonds: ['spx', 'dgs10', 'dgs30', 'bund', 'jgb', 'gilt', 'tlt', 'hy'],
    uncertainty: ['spx', 'vix', 'epu', 'gepu', 'stlfsi']
  };

  /* engine page -> themes, the first named theme leads. Built from the starred and colour-tagged pages (ops 7514) and
     the engines each page shows (jh-engine-pages.js). */
  var PAGES = {
    'floor.html': ['stocks', 'credit'], 'earnings.html': ['earnings', 'stocks'], 'hot-money.html': ['stocks', 'liquidity', 'dollar'],
    'global-flows.html': ['world', 'dollar', 'liquidity'], 'foreign-flows.html': ['dollar', 'fiscal', 'world'], 'repo.html': ['funding', 'liquidity'],
    'backlog.html': ['industry'], 'macro-predict.html': ['growth', 'recession', 'inflation'], 'liquidity-reversal.html': ['liquidity', 'credit'],
    'blackswan-watch.html': ['stress', 'uncertainty', 'credit'], 'physical-economy.html': ['industry', 'freight', 'energy'],
    'market-machine.html': ['stocks', 'growth', 'liquidity'], 'plumbing.html': ['funding', 'liquidity', 'stress'], 'panels.html': ['stocks', 'rates'],
    'ma-crosses.html': ['stocks', 'sectors'], 'ma200-radar.html': ['stocks', 'sectors'], 'institutional-footprint.html': ['stocks', 'sectors'],
    'factor-returns.html': ['stocks', 'sectors'], 'phases.html': ['growth', 'recession', 'stocks'], 'resilience.html': ['stocks', 'credit'],
    'flow-lookthrough.html': ['stocks', 'sectors'], 'freight-pulse.html': ['freight', 'trade', 'energy'], 'episode-compass.html': ['stress', 'recession'],
    'deep-value.html': ['stocks', 'earnings'], 'digest-trends.html': ['stocks', 'uncertainty'], 'deep-value-overlap.html': ['stocks', 'earnings'],
    'dark-pool.html': ['stocks'], 'narrative.html': ['stocks', 'uncertainty'], 'market-map.html': ['sectors', 'stocks'], 'market-leaders.html': ['stocks', 'sectors'],
    'supply-chain.html': ['industry', 'freight', 'ppi'], 'term-premium.html': ['curve', 'rates', 'fiscal'], 'why.html': ['stocks', 'earnings'],
    'upside-radar.html': ['stocks', 'sectors'], 'eu-dump-radar.html': ['europe', 'stress'], 'estimate-revisions.html': ['earnings', 'stocks'],
    'analogs.html': ['stocks', 'recession'], 'lce.html': ['stocks', 'credit'], 'smart-money.html': ['stocks', 'sectors'], 'attention.html': ['stocks', 'uncertainty'],
    'ath.html': ['stocks', 'world'], 'apex.html': ['stocks', 'tech'], 'accuracy.html': ['stocks'], 'altseason.html': ['crypto', 'liquidity'],
    'why-cross-signal.html': ['stocks', 'earnings'], 'whales.html': ['crypto', 'stocks'], 'capital-flow-radar.html': ['world', 'dollar', 'liquidity'],
    'alpha-compass.html': ['stocks', 'sectors'], 'themes.html': ['sectors', 'tech'], 'strategist.html': ['growth', 'rates', 'stocks'],
    'primary-dealers.html': ['bonds', 'funding'], 'ppi-acceleration.html': ['ppi', 'inflation'], 'physical-trade.html': ['trade', 'freight'],
    'portwatch.html': ['trade', 'freight'], 'global-sovereign.html': ['bonds', 'europe', 'fiscal'], 'global-recession.html': ['recession', 'world'],
    'global-cycle.html': ['world', 'growth', 'asia'], 'funding-plumbing.html': ['funding', 'liquidity'], 'ecb-history.html': ['europe'], 'ecb.html': ['europe'],
    'inflection.html': ['growth', 'stocks', 'recession'], 'bonds.html': ['bonds', 'rates', 'curve'], 'consolidation.html': ['stocks', 'sectors'],
    'credit-before-equity.html': ['credit', 'stress'], 'auctions.html': ['rates', 'fiscal'], 'data.html': ['growth', 'labor', 'inflation'],
    'options-confluence.html': ['stocks', 'uncertainty'], 'options.html': ['stocks', 'uncertainty'], 'bottleneck.html': ['industry', 'ppi', 'freight'],
    'brain.html': ['stocks', 'growth'], 'engine-leaderboard.html': ['stocks'], 'ai-rerating.html': ['tech', 'earnings'], 'buybacks.html': ['earnings', 'stocks'],
    'master-board.html': ['stocks', 'growth', 'credit'], 'momentum.html': ['stocks', 'sectors'], 'correlation.html': ['stocks', 'rates', 'dollar'],
    'flow-confluence.html': ['stocks', 'sectors'], 'share-flows.html': ['earnings', 'stocks'], 'share-flows-desk.html': ['earnings', 'stocks'],
    'fundamental-census.html': ['earnings', 'stocks'], 'divergence-v2.html': ['stocks', 'credit'], 'compass.html': ['stocks', 'growth'],
    'boom-stage.html': ['tech', 'industry', 'asia'], 'import-canary.html': ['trade', 'freight'], 'capture-gap.html': ['stocks'],
    'industry-rotation.html': ['sectors', 'industry'], 'sectors.html': ['sectors'], 'risk-regime.html': ['stress', 'credit', 'stocks'],
    'asset-compass.html': ['stocks', 'commodities', 'dollar', 'bonds'], 'accumulation.html': ['stocks', 'sectors'], 'finviz-signals.html': ['stocks'],
    'apac.html': ['asia'], 'flows.html': ['stocks', 'liquidity'], 'bls.html': ['labor', 'inflation'], 'calls.html': ['stocks'],
    'groups.html': ['sectors'], 'forensic.html': ['earnings', 'credit'], 'alpha-council.html': ['stocks', 'growth'], 'crisis.html': ['stress', 'credit', 'recession'],
    'liquidity.html': ['liquidity', 'funding'], 'deal-scanner.html': ['stocks', 'credit'], 'sovereign-stress.html': ['bonds', 'europe', 'stress'],
    'ciss.html': ['stress', 'europe'], '13f.html': ['stocks', 'sectors'], 'manufacturing.html': ['industry', 'freight', 'metals'],
    'unemployment.html': ['labor', 'recession'], 'industry-cycle.html': ['industry', 'labor'], 'treasury-buyers.html': ['fiscal', 'liquidity', 'bonds'],
    'canaries.html': ['recession', 'stress'], 'smart-money-footprints.html': ['stocks', 'commodities', 'crypto'],
    'wsts-chip-sales.html': ['tech', 'asia'], 'taiwan-revenue.html': ['tech', 'asia'], 'korea-trade.html': ['asia', 'tech', 'trade'],
    'china-money.html': ['asia', 'world'], 'dollar-indexes.html': ['dollar'], 'global-markets.html': ['world', 'europe', 'asia'],
    'cds.html': ['credit', 'stress'], 'fails-to-deliver.html': ['stocks', 'funding'], 'cot-extremes.html': ['commodities', 'dollar', 'bonds'],
    'institutional-money.html': ['stocks', 'sectors'], 'cost-of-capital.html': ['rates', 'credit', 'earnings'],
    'global-flow-desk.html': ['world', 'dollar', 'liquidity'], 'regime-map.html': ['stress', 'stocks', 'commodities'], 'leaders.html': ['stocks', 'sectors'],
    'strong.html': ['stocks', 'sectors'], 'stock-volatility.html': ['stocks', 'uncertainty'], 'bottom.html': ['stocks', 'stress'],
    'fortress.html': ['stocks', 'credit'], 'katlin.html': ['stocks', 'stress'], 'wyckoff-desk.html': ['stocks', 'sectors'],
    'inflows-outflows.html': ['stocks', 'liquidity', 'dollar'], 'macro-economic-data.html': ['growth', 'labor', 'inflation', 'housing'],
    'lobbying.html': ['stocks', 'fiscal'], 'sentiment.html': ['consumer', 'uncertainty', 'stocks'], 'eurodollar.html': ['dollar', 'funding'], 'crypto.html': ['crypto'], 'yield-curve.html': ['curve', 'rates'],
    'ai.html': ['tech', 'earnings'], 'alpha-atlas.html': ['stocks', 'growth'], 'alpha-scoreboard.html': ['stocks'], 'analyst-actions.html': ['earnings', 'stocks'],
    'auction-crisis.html': ['fiscal', 'rates', 'stress'], 'baggers.html': ['stocks', 'sectors'], 'best-ideas.html': ['stocks', 'sectors'], 'boj-detail.html': ['asia', 'bonds'],
    'boom-board.html': ['tech', 'industry'], 'boom-radar.html': ['tech', 'industry'], 'bottleneck-boom.html': ['industry', 'ppi', 'tech'], 'brain-compiler.html': ['stocks', 'growth'],
    'capital-flow.html': ['world', 'dollar', 'liquidity'], 'capital-inflows.html': ['dollar', 'fiscal', 'world'], 'capital-return.html': ['earnings', 'stocks'],
    'carry.html': ['dollar', 'rates', 'asia'], 'catch-up.html': ['stocks', 'sectors'], 'cb-injection.html': ['liquidity', 'europe', 'asia'], 'chart-macro.html': ['credit', 'rates', 'stocks'],
    'comeback.html': ['stocks', 'sectors'], 'compounders.html': ['stocks', 'earnings'], 'construction-housing.html': ['housing', 'metals'], 'consumer-pulse.html': ['consumer', 'labor'],
    'conviction.html': ['stocks', 'sectors'], 'earnings-whisper.html': ['earnings', 'stocks'], 'edge-discovery.html': ['stocks'], 'edge.html': ['stocks', 'growth'],
    'equity-chokepoint.html': ['industry', 'tech'], 'equity-confluence.html': ['stocks', 'sectors'], 'equity-cyclical-bagger.html': ['industry', 'stocks'],
    'euro-fragmentation.html': ['europe', 'bonds'], 'factor-regime.html': ['stocks', 'rates'], 'inventory-drawdown.html': ['industry', 'freight'], 'market-extremes.html': ['stocks', 'stress'],
    'metals-miners.html': ['metals', 'commodities'], 'nobrainers.html': ['stocks', 'earnings'], 'nowcast-desk.html': ['growth', 'labor', 'inflation'], 'ofr.html': ['stress', 'funding', 'credit'],
    'orderbook.html': ['crypto'], 'pairs.html': ['stocks', 'sectors'], 'political.html': ['fiscal', 'uncertainty'], 'sector-tilt.html': ['sectors', 'growth'],
    'signal-board.html': ['stocks', 'growth'], 'snb-detail.html': ['europe', 'liquidity'], 'tail-risk.html': ['stress', 'uncertainty'], 'treasury-noise.html': ['bonds', 'fiscal'],
    'universe-heatmap.html': ['sectors', 'stocks']
  };

  /* ---- numbers -------------------------------------------------------------------------------------------------- */
  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function ym(d) { return String(d || '').slice(0, 7); }
  function addMonths(m, k) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) - 1 + k; y += Math.floor(mo / 12); mo = ((mo % 12) + 12) % 12; return y + '-' + (mo < 9 ? '0' : '') + (mo + 1); }
  function monthLabel(m) { return MONTHS[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4); }

  /* averages observations into months: [[ 'YYYY-MM', value ], ...] oldest first */
  function monthly(pairs, last) {
    var sum = {}, n = {}, end = {};
    (pairs || []).forEach(function (p) {
      var m = ym(p[0]), v = typeof p[1] === 'string' ? parseFloat(p[1]) : p[1];
      if (!/^\d{4}-\d{2}$/.test(m) || !isNum(v)) return;
      sum[m] = (sum[m] || 0) + v; n[m] = (n[m] || 0) + 1; end[m] = v;
    });
    return Object.keys(sum).sort().map(function (m) { return [m, last ? end[m] : sum[m] / n[m]]; });
  }

  /* quarterly and yearly sources are carried across the months between releases so a year change lines up */
  function fillGaps(rows) {
    if (rows.length < 2) return rows;
    var out = [], i, m, j = 0;
    for (m = rows[0][0]; m <= rows[rows.length - 1][0]; m = addMonths(m, 1)) {
      while (j + 1 < rows.length && rows[j + 1][0] <= m) j++;
      out.push([m, rows[j][1], rows[j][0] === m]);
    }
    return out;
  }

  /* change from twelve months earlier: percent for levels, points for rates */
  function yearChange(rows, how) {
    var at = {}, out = [];
    rows.forEach(function (r) { at[r[0]] = r[1]; });
    rows.forEach(function (r) {
      var prev = at[addMonths(r[0], -12)], v = null;
      if (isNum(prev) && isNum(r[1])) v = how === 'pct' ? (prev > 0 && r[1] >= 0 ? (r[1] / prev - 1) * 100 : null) : r[1] - prev;
      out.push([r[0], v]);
    });
    return out;
  }

  /* where the year change crossed zero and stayed across for the next three months (a short blip is not a turn) */
  function turns(yc) {
    var marks = [], prev = 0, i, k, s, kept;
    function sign(v) { return v > 0 ? 1 : v < 0 ? -1 : 0; }
    for (i = 0; i < yc.length; i++) {
      s = isNum(yc[i][1]) ? sign(yc[i][1]) : 0;
      if (!s) continue;
      if (!prev) { prev = s; continue; }
      if (s === prev) continue;
      kept = true;
      for (k = i + 1; k <= i + 3 && k < yc.length; k++) if (isNum(yc[k][1]) && sign(yc[k][1]) === -s) kept = false;
      if (kept) { marks.push({ m: yc[i][0], dir: s > 0 ? 'up' : 'down', i: i }); prev = s; }
    }
    return marks;
  }

  /* the reading for the newest month: level, year change, its move over three months and how long that move has run */
  function reading(rows, yc, marks) {
    var n = yc.length, i, last = -1, out = {};
    for (i = n - 1; i >= 0; i--) if (isNum(yc[i][1])) { last = i; break; }
    out.level = rows.length ? rows[rows.length - 1][1] : null;
    out.levelMonth = rows.length ? rows[rows.length - 1][0] : null;
    if (last < 0) return out;
    out.month = yc[last][0]; out.yc = yc[last][1];
    var back = last - 3;
    if (back >= 0 && isNum(yc[back][1])) {
      out.move = out.yc - yc[back][1];
      out.dir = out.move > 0 ? 'rising' : out.move < 0 ? 'falling' : 'flat';
      // how many months the three-month move has pointed the same way
      var run = 0;
      for (i = last; i - 3 >= 0 && isNum(yc[i][1]) && isNum(yc[i - 3][1]); i--) {
        var d = yc[i][1] - yc[i - 3][1];
        if ((d > 0 ? 'rising' : d < 0 ? 'falling' : 'flat') !== out.dir) break;
        run++;
      }
      out.run = run; out.since = yc[last - run + 1] ? yc[last - run + 1][0] : out.month;
    }
    var lastMark = marks.length ? marks[marks.length - 1] : null;
    if (lastMark) { out.cross = lastMark.m; out.crossDir = lastMark.dir; }
    return out;
  }

  /* everything a card needs from one series' raw packet */
  function prepare(spec, rows) {
    var filled = fillGaps(rows), yc = yearChange(filled, spec.how), marks = turns(yc);
    return { spec: spec, rows: filled, yc: yc, marks: marks, read: reading(filled, yc, marks), first: rows.length ? rows[0][0] : null };
  }

  /* ---- text ---------------------------------------------------------------------------------------------------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function big(v) {
    var a = Math.abs(v);
    if (a >= 1e12) return (a / 1e12).toFixed(a >= 1e13 ? 1 : 2) + 'T';
    if (a >= 1e9) return (a / 1e9).toFixed(a >= 1e10 ? 1 : 2) + 'B';
    if (a >= 1e6) return (a / 1e6).toFixed(a >= 1e7 ? 1 : 2) + 'M';
    if (a >= 1e4) return (a / 1e3).toFixed(a >= 1e5 ? 0 : 1) + 'k';
    return a >= 1000 ? Math.round(a).toLocaleString('en-US') : a >= 100 ? a.toFixed(0) : a >= 10 ? a.toFixed(1) : a.toFixed(2);
  }
  function levelText(spec, v) {
    if (!isNum(v)) return '\u2013';
    var u = spec.unit, s = (v < 0 ? '\u2212' : ''), a = Math.abs(v);
    if (u === '%') return s + a.toFixed(2) + '%';
    if (u === 'pp') return s + a.toFixed(2) + ' pts';
    if (u === '$') return s + '$' + big(a);
    if (u === '$M') return s + '$' + big(a * 1e6);
    if (u === '$B') return s + '$' + big(a * 1e9);
    if (u === 'k') return s + big(a * 1e3);
    if (u === 'x') return a.toFixed(2) + '\u00D7';
    return s + big(a);
  }
  function changeText(spec, v, digits) {
    if (!isNum(v)) return '–';
    var d = digits == null ? (Math.abs(v) >= 100 ? 0 : 1) : digits;
    if (spec.how === 'pct') return sgn(v) + Math.abs(v).toFixed(d) + '%';
    if (spec.unit === '%' || spec.unit === 'pp') return sgn(v) + Math.abs(v).toFixed(2) + ' pts';
    if (spec.unit === '$M' || spec.unit === '$B' || spec.unit === 'k' || spec.unit === 'n') return sgn(v) + levelText(spec, Math.abs(v));
    return sgn(v) + Math.abs(v).toFixed(Math.abs(v) >= 10 ? 1 : 2);
  }
  /* good or bad for the economy and markets: green when good, red when bad */
  function tone(spec, up) { if (spec.bad === 'none') return up ? 'u' : 'd'; var good = spec.bad === 'up' ? !up : up; return good ? 'g' : 'r'; }

  function sentence(p) {
    var r = p.read, sp = p.spec, bits = [];
    if (!isNum(r.yc)) return 'Not enough history for a year change yet.';
    bits.push('Year change ' + changeText(sp, r.yc) + ' in ' + monthLabel(r.month));
    if (r.dir && r.dir !== 'flat') bits[0] += ', ' + r.dir + (r.run >= 2 ? ' for ' + r.run + ' months' : ' this month');
    if (r.cross) bits.push('it last crossed ' + (r.crossDir === 'up' ? 'above' : 'below') + ' zero in ' + monthLabel(r.cross));
    return bits.join('; ') + '.';
  }

  /* ---- drawing ------------------------------------------------------------------------------------------------- */
  var C = { line: '#e8e2d4', g: '#2fa39a', r: '#d95926', u: '#3987e5', d: '#c98500', grid: '#2B2820', zero: '#5a5546', dim: '#8a836f', ink: '#e8e2d4', rec: 'rgba(138,131,111,0.16)', amber: '#F0B429' };

  function niceTicks(lo, hi, want) {
    var span = hi - lo || 1, step = Math.pow(10, Math.floor(Math.log10(span / want))), out = [], v;
    [1, 2, 2.5, 5, 10].some(function (k) { if (span / (step * k) <= want) { step *= k; return true; } return false; });
    for (v = Math.ceil(lo / step) * step; v <= hi + step * 1e-9; v += step) out.push(+v.toFixed(10));
    return out;
  }
  function logTicks(lo, hi) {
    var out = [], e, k, v;
    for (e = Math.floor(Math.log10(lo)); e <= Math.ceil(Math.log10(hi)); e++) [1, 2, 5].forEach(function (k2) { v = k2 * Math.pow(10, e); if (v >= lo && v <= hi) out.push(v); });
    if (out.length > 7) out = out.filter(function (v2) { return /^1/.test(String(v2)); });
    if (out.length < 2) return niceTicks(lo, hi, 4);
    return out;
  }

  function svg(p, opts) {
    var W = opts.width, view = opts.view, rows = p.rows, yc = p.yc, start = opts.from, sp = p.spec;
    var idx = []; rows.forEach(function (r, i) { if (r[0] >= start) idx.push(i); });
    if (idx.length < 2) return '<div class="jlh-none">No figures in this span.</div>';
    var i0 = idx[0], i1 = idx[idx.length - 1], n = i1 - i0;
    var L = 56, R = 64, topH = view === 'yc' ? 0 : 150, gap = view === 'yc' ? 0 : 18, botH = view === 'lvl' ? 0 : (view === 'yc' ? 170 : 96), axisH = 18;
    var H = topH + gap + botH + axisH + 8;
    function X(i) { return L + (W - L - R) * ((i - i0) / (n || 1)); }
    var out = ['<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="' + H + '" role="img" aria-label="' + esc(sp.name) + ' since ' + esc(rows[i0][0]) + '">'];
    // recession shading over both panels
    (opts.rec || []).forEach(function (b) {
      var a = Math.max(i0, b[0]), z = Math.min(i1, b[1]);
      if (z >= a) out.push('<rect x="' + X(a).toFixed(1) + '" y="4" width="' + Math.max(1.5, X(z) - X(a)).toFixed(1) + '" height="' + (topH + gap + botH) + '" fill="' + C.rec + '"/>');
    });
    // level panel
    if (topH) {
      var vals = [], i, lo = Infinity, hi = -Infinity;
      for (i = i0; i <= i1; i++) if (isNum(rows[i][1])) { lo = Math.min(lo, rows[i][1]); hi = Math.max(hi, rows[i][1]); }
      var logScale = sp.kind === 'log' && lo > 0 && hi / lo > 4;
      if (sp.kind === 'zero') { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
      if (hi === lo) { hi += 1; lo -= 1; }
      var pad = logScale ? 0 : (hi - lo) * 0.06; lo -= sp.kind === 'zero' || lo < 0 || logScale ? pad : Math.min(pad, lo); hi += pad;
      var Y = logScale ? function (v) { return 4 + topH * (1 - (Math.log(v) - Math.log(lo)) / (Math.log(hi) - Math.log(lo))); } : function (v) { return 4 + topH * (1 - (v - lo) / (hi - lo)); };
      (logScale ? logTicks(lo, hi) : niceTicks(lo, hi, 4)).forEach(function (t) {
        var y = Y(t); if (y < 4 || y > 4 + topH) return;
        out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="' + (t === 0 ? C.zero : C.grid) + '" stroke-width="1"/>');
        out.push('<text x="' + (L - 6) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end" class="jlh-ax">' + esc(levelText(sp, t)) + '</text>');
      });
      var path = [], pen = false;
      for (i = i0; i <= i1; i++) {
        var v = rows[i][1];
        if (!isNum(v) || (logScale && v <= 0)) { pen = false; continue; }
        path.push((pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(v).toFixed(1)); pen = true;
      }
      if (sp.kind === 'zero') {
        // filled band around zero: above in one colour, below in the other
        var y0 = Y(0), up = [], dn = [];
        for (i = i0; i <= i1; i++) if (isNum(rows[i][1])) {
          up.push(X(i).toFixed(1) + ',' + Math.min(Y(rows[i][1]), y0).toFixed(1));
          dn.push(X(i).toFixed(1) + ',' + Math.max(Y(rows[i][1]), y0).toFixed(1));
        }
        var aboveTone = tone(sp, true), belowTone = tone(sp, false);
        out.push('<polygon points="' + X(i0).toFixed(1) + ',' + y0.toFixed(1) + ' ' + up.join(' ') + ' ' + X(i1).toFixed(1) + ',' + y0.toFixed(1) + '" fill="' + C[aboveTone] + '" fill-opacity="0.22"/>');
        out.push('<polygon points="' + X(i0).toFixed(1) + ',' + y0.toFixed(1) + ' ' + dn.join(' ') + ' ' + X(i1).toFixed(1) + ',' + y0.toFixed(1) + '" fill="' + C[belowTone] + '" fill-opacity="0.30"/>');
      }
      out.push('<path d="' + path.join('') + '" fill="none" stroke="' + C.line + '" stroke-width="1.6" stroke-linejoin="round"/>');
      var lv = rows[i1][1];
      if (isNum(lv)) {
        out.push('<circle cx="' + X(i1).toFixed(1) + '" cy="' + Y(lv).toFixed(1) + '" r="3" fill="' + C.line + '"/>');
        out.push('<text x="' + (W - R + 6) + '" y="' + (Y(lv) + 4).toFixed(1) + '" class="jlh-end">' + esc(levelText(sp, lv)) + '</text>');
      }
      if (logScale) out.push('<text x="' + (W - R) + '" y="14" text-anchor="end" class="jlh-ax">log scale</text>');
    }
    // year change panel
    if (botH) {
      var top = 4 + topH + gap, ylo = 0, yhi = 0, k;
      for (k = i0; k <= i1; k++) if (isNum(yc[k][1])) { ylo = Math.min(ylo, yc[k][1]); yhi = Math.max(yhi, yc[k][1]); }
      // one extreme month (2020, 2021) should not flatten the rest: clip at the 1st and 99th percentile with a note
      var sorted = []; for (k = i0; k <= i1; k++) if (isNum(yc[k][1])) sorted.push(yc[k][1]);
      sorted.sort(function (a, b) { return a - b; });
      var clipped = false;
      if (sorted.length > 60) {
        var qlo = sorted[Math.floor(sorted.length * 0.01)], qhi = sorted[Math.ceil(sorted.length * 0.99) - 1];
        if (yhi > qhi * 2.2 && qhi > 0) { yhi = qhi * 1.4; clipped = true; }
        if (ylo < qlo * 2.2 && qlo < 0) { ylo = qlo * 1.4; clipped = true; }
      }
      if (yhi === ylo) { yhi += 1; ylo -= 1; }
      var YY = function (v) { return top + botH * (1 - (Math.max(ylo, Math.min(yhi, v)) - ylo) / (yhi - ylo)); }, z0 = YY(0);
      niceTicks(ylo, yhi, 3).forEach(function (t) {
        var y = YY(t);
        out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="' + (t === 0 ? C.zero : C.grid) + '" stroke-width="1"/>');
        out.push('<text x="' + (L - 6) + '" y="' + (y + 3.5).toFixed(1) + '" text-anchor="end" class="jlh-ax">' + esc(changeText(sp, t, 0)) + '</text>');
      });
      var bw = Math.max(0.8, (W - L - R) / (n + 1) - 0.4);
      for (k = i0; k <= i1; k++) {
        var v2 = yc[k][1]; if (!isNum(v2)) continue;
        var y2 = YY(v2), t2 = tone(sp, v2 > 0);
        out.push('<rect x="' + (X(k) - bw / 2).toFixed(1) + '" y="' + Math.min(y2, z0).toFixed(1) + '" width="' + bw.toFixed(2) + '" height="' + Math.max(0.6, Math.abs(z0 - y2)).toFixed(1) + '" fill="' + C[t2] + '" fill-opacity="0.85"/>');
      }
      // zero crossings: a triangle at the zero line
      p.marks.forEach(function (mk) {
        if (mk.i < i0 || mk.i > i1) return;
        var x = X(mk.i), t3 = tone(sp, mk.dir === 'up');
        var pts = mk.dir === 'up' ? [x - 4.5, z0 + 7, x + 4.5, z0 + 7, x, z0 - 1] : [x - 4.5, z0 - 7, x + 4.5, z0 - 7, x, z0 + 1];
        out.push('<polygon points="' + pts.map(function (q) { return q.toFixed(1); }).join(',') + '" fill="' + C[t3] + '" stroke="#0C0B09" stroke-width="0.8"><title>Year change crossed ' + (mk.dir === 'up' ? 'above' : 'below') + ' zero in ' + esc(monthLabel(mk.m)) + '</title></polygon>');
      });
      var lastYc = null; for (k = i1; k >= i0; k--) if (isNum(yc[k][1])) { lastYc = k; break; }
      if (lastYc != null) out.push('<text x="' + (W - R + 6) + '" y="' + (YY(yc[lastYc][1]) + 4).toFixed(1) + '" class="jlh-end ' + tone(sp, yc[lastYc][1] > 0) + '">' + esc(changeText(sp, yc[lastYc][1])) + '</text>');
      out.push('<text x="' + (L + 4) + '" y="' + (top + 11) + '" class="jlh-ax">Change from a year earlier' + (clipped ? ' (extremes cut off)' : '') + '</text>');
    }
    // year ticks
    var y0r = +rows[i0][0].slice(0, 4), y1r = +rows[i1][0].slice(0, 4), every = Math.max(1, Math.ceil((y1r - y0r + 1) / Math.max(4, Math.floor((W - L - R) / 62))));
    for (var yr = y0r; yr <= y1r; yr++) {
      if ((yr - y0r) % every) continue;
      var ix = rows.findIndex ? rows.findIndex(function (r) { return r[0] === yr + '-01'; }) : -1;
      if (ix < i0 || ix > i1) continue;
      out.push('<line x1="' + X(ix).toFixed(1) + '" x2="' + X(ix).toFixed(1) + '" y1="4" y2="' + (topH + gap + botH + 4) + '" stroke="' + C.grid + '" stroke-width="0.6" stroke-dasharray="2 3"/>');
      out.push('<text x="' + X(ix).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle" class="jlh-ax">' + yr + '</text>');
    }
    out.push('<line class="jlh-cur" x1="0" x2="0" y1="4" y2="' + (topH + gap + botH + 4) + '" stroke="' + C.dim + '" stroke-width="1" style="display:none"/>');
    out.push('</svg>');
    return out.join('');
  }

  /* recession months as index ranges against a card's rows */
  function recBands(recRows, rows) {
    if (!recRows || !recRows.length || !rows.length) return [];
    var on = {}, out = [], i, s = -1;
    recRows.forEach(function (r) { if (r[1] >= 0.5) on[r[0]] = 1; });
    for (i = 0; i < rows.length; i++) {
      if (on[rows[i][0]]) { if (s < 0) s = i; }
      else if (s >= 0) { out.push([s, i - 1]); s = -1; }
    }
    if (s >= 0) out.push([s, rows.length - 1]);
    return out;
  }

  var CSS = '.jlh{--jb:var(--jh-bg,#0C0B09);--jp:var(--jh-panel,#12110C);--jp2:var(--jh-panel-2,#17150E);--ji:var(--jh-ink,#e8e2d4);--jd:var(--jh-dim,#8a836f);--ja:var(--jh-amber,#F0B429);--jl:var(--jh-line,#2B2820);'
    + '--jm:var(--jh-mono,ui-monospace,SFMono-Regular,Menlo,monospace);--js:var(--jh-sans,system-ui,-apple-system,sans-serif);box-sizing:border-box;max-width:1180px;margin:34px auto 20px;padding:0 16px;color:var(--ji);font-family:var(--js);font-size:13px;line-height:1.45;text-align:left;scroll-margin-top:70px}'
    + '.jlh *{box-sizing:border-box}.jlh-h{display:flex;align-items:baseline;gap:12px;flex-wrap:wrap;border-top:2px solid var(--ja);padding-top:12px;margin-bottom:4px}.jlh-h h2{font-size:17px;margin:0;font-weight:700;color:var(--ji);letter-spacing:0}.jlh-h span{color:var(--jd);font-size:12px}'
    + '.jlh-lede{color:var(--jd);font-size:12px;max-width:860px;margin:0 0 10px}.jlh-lede a{color:inherit;text-decoration:underline}.jlh-bar{display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin:0 0 12px}.jlh-bar span{color:var(--jd);font-size:11.5px;margin:0 4px 0 8px}'
    + '.jlh button{font:inherit;font-size:12px;color:var(--ji);background:var(--jp2);border:1px solid var(--jl);border-radius:6px;padding:4px 10px;margin:0;width:auto;height:auto;min-height:0;line-height:1.3;cursor:pointer;text-transform:none;letter-spacing:0;box-shadow:none}.jlh button:hover{border-color:var(--ja)}.jlh button[aria-pressed=true]{border-color:var(--ja);color:var(--ja)}'
    + '.jlh-sumw{max-width:100%;overflow-x:auto;-webkit-overflow-scrolling:touch;margin:0 0 14px}.jlh-sum{width:100%;border-collapse:collapse;margin:0;font-size:12.5px}.jlh-sum th{color:var(--jd);font-weight:500;text-align:left;font-size:11px;text-transform:uppercase;letter-spacing:.04em;padding:5px 8px;border-bottom:1px solid var(--jl)}.jlh-sum td{padding:6px 8px;border-bottom:1px solid var(--jl);white-space:nowrap}.jlh-sum td.n{font-family:var(--jm);text-align:right}.jlh-sum th.n{text-align:right}.jlh-sum tr{cursor:pointer}.jlh-sum tr:hover td{background:var(--jp2)}.jlh-sum td:first-child{white-space:normal}'
    + '.jlh .g{color:#2fa39a;fill:#2fa39a}.jlh .r{color:#d95926;fill:#d95926}.jlh .u{color:#3987e5;fill:#3987e5}.jlh .d{color:#c98500;fill:#c98500}.jlh-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(520px,1fr));gap:12px}@media(max-width:620px){.jlh-grid{grid-template-columns:1fr}}'
    + '.jlh-card{border:1px solid var(--jl);border-radius:8px;background:var(--jp);padding:10px 12px 6px;min-width:0;position:relative}.jlh-card h3{font-size:13.5px;margin:0;font-weight:700;color:var(--ji);display:flex;gap:8px;align-items:baseline;flex-wrap:wrap}.jlh-card h3 i{font-style:normal;color:var(--jd);font-weight:400;font-size:11px;font-family:var(--jm)}'
    + '.jlh-read{font-size:12px;color:var(--ji);margin:3px 0 4px}.jlh-note{font-size:11px;color:var(--jd);margin:0 0 4px}.jlh-ax{fill:var(--jd);font:10px var(--jm)}.jlh-end{fill:var(--ji);font:600 10.5px var(--jm)}.jlh-tip{position:absolute;pointer-events:none;background:var(--jb);border:1px solid var(--jl);border-radius:6px;padding:5px 8px;font:11px var(--jm);color:var(--ji);white-space:nowrap;display:none;z-index:3}'
    + '.jlh-none,.jlh-wait{color:var(--jd);font-size:12px;padding:30px 0;text-align:center}.jlh-src{color:var(--jd);font-size:11px;margin:10px 0 0}.jlh-chip{display:inline-block;font-size:10.5px;padding:1px 7px;border-radius:9px;border:1px solid currentColor}';

  /* ---- loading ------------------------------------------------------------------------------------------------- */
  var cache = {};
  function load(win, id) {
    if (cache[id]) return cache[id];
    var prov = id.split(':')[0], sym = id.slice(prov.length + 1), url;
    if (prov === 'YF') url = PROXY + '/yf-ohlc?symbol=' + encodeURIComponent(sym) + '&range=max&interval=1mo&nowarehouse=1';
    else url = PROXY + '/series?id=' + encodeURIComponent(id);
    cache[id] = win.fetch(url).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (d) {
      if (prov === 'YF') {
        var bars = (d && d.bars) || [];
        return monthly(bars.map(function (b) { var t = new Date((b.time || 0) * 1000); return [t.toISOString().slice(0, 10), b.close]; }), true);
      }
      var obs = (d && d.obs) || [];
      return monthly(obs.map(function (o) { return Array.isArray(o) ? o : [o.date, o.value]; }), false);
    });
    return cache[id];
  }

  function specsFor(page) {
    var seen = {}, out = [];
    (PAGES[page] || []).forEach(function (t) {
      (THEMES[t] || []).forEach(function (k) { if (S[k] && !seen[k]) { seen[k] = 1; out.push(Object.assign({ key: k }, S[k])); } });
    });
    return out.slice(0, 14);
  }

  function pageName(win) {
    var p = String((win.location && win.location.pathname) || '').replace(/^\/+/, '');
    return p || 'index.html';
  }

  /* ---- the section --------------------------------------------------------------------------------------------- */
  function ensureCss(doc) {
    if (!doc.getElementById('jlh-css')) { var st = doc.createElement('style'); st.id = 'jlh-css'; st.textContent = CSS; doc.head.appendChild(st); }
  }
  function mount(win, host, specs) {
    var doc = win.document, state = { span: 'since', view: 'both', items: [], rec: null };
    ensureCss(doc);
    host.className = 'jlh'; host.id = host.id || 'jh-long-history';
    host.innerHTML = '<div class="jlh-h"><h2>The long view</h2><span>' + specs.length + ' measures · since 1996 · year change underneath</span></div>'
      + '<p class="jlh-lede">The official series behind this page\'s engines, month by month since January 1996 (or the month a source starts). Under each line, the change from a year earlier: bars above zero mean higher than a year ago. A triangle marks a month where the year change crossed zero and stayed across for at least three more months, which is often where a trend turned. Green means good news for growth and markets and red bad news; blue (up) and gold (down) mark measures such as yields and currencies where a rise is neither good nor bad by itself. Grey bands are US recessions.' + (pageName(win) === 'trend-turns.html' ? '' : ' Every recent turn across all the measures, and how much of the economy is improving, is on the <a href="/trend-turns.html">trend turns</a> page.') + '</p>'
      + '<div class="jlh-bar"><span>Span</span><button data-span="since" aria-pressed="true">Since 1996</button><button data-span="20">20 years</button><button data-span="10">10 years</button><button data-span="5">5 years</button><button data-span="all">Everything</button>'
      + '<span>Show</span><button data-view="both" aria-pressed="true">Level and year change</button><button data-view="yc">Year change</button><button data-view="lvl">Level</button></div>'
      + '<div class="jlh-sumw"><table class="jlh-sum"><thead><tr><th>Measure</th><th class="n">Latest</th><th class="n">Year change</th><th>Last three months</th><th>Crossed zero</th></tr></thead><tbody></tbody></table></div>'
      + '<div class="jlh-grid"></div><p class="jlh-src">Sources: FRED (St. Louis Fed) for official US and OECD series, ICE BofA for bond spreads, Cboe for the VIX, Yahoo Finance month-end closes for indexes and funds. Recessions: NBER via FRED.</p>';
    var grid = host.querySelector('.jlh-grid'), tbody = host.querySelector('tbody');
    specs.forEach(function (sp) {
      var card = doc.createElement('div'); card.className = 'jlh-card'; card.setAttribute('data-key', sp.key);
      card.innerHTML = '<h3>' + esc(sp.name) + ' <i>' + esc(sp.id.replace(/^YF:/, '')) + '</i></h3><div class="jlh-read"></div><div class="jlh-plot"><div class="jlh-wait">Loading the full history…</div></div><div class="jlh-note"></div><div class="jlh-tip"></div>';
      grid.appendChild(card);
      state.items.push({ spec: sp, card: card, p: null });
    });
    function from() {
      var now = new Date(), y = now.getUTCFullYear();
      if (state.span === 'since') return FROM;
      if (state.span === 'all') return '0000-00';
      return (y - +state.span) + '-' + ('0' + (now.getUTCMonth() + 1)).slice(-2);
    }
    function draw(it) {
      if (!it.p) return;
      var plot = it.card.querySelector('.jlh-plot'), w = Math.max(320, Math.round(plot.clientWidth || it.card.clientWidth || 560));
      plot.innerHTML = svg(it.p, { width: w, view: state.view, from: from(), rec: recBands(state.rec, it.p.rows) });
    }
    function summary() {
      var rows = state.items.filter(function (it) { return it.p; }).map(function (it) {
        var r = it.p.read, sp = it.spec, t = isNum(r.move) ? tone(sp, r.move > 0) : '';
        return '<tr data-key="' + esc(sp.key) + '"><td>' + esc(sp.name) + '</td><td class="n">' + esc(levelText(sp, r.level)) + '</td><td class="n ' + (isNum(r.yc) ? tone(sp, r.yc > 0) : '') + '">' + esc(changeText(sp, r.yc)) + '</td>'
          + '<td class="' + t + '">' + (r.dir ? esc(r.dir.charAt(0).toUpperCase() + r.dir.slice(1)) + (r.run >= 2 ? ' for ' + r.run + ' months' : '') : '–') + '</td>'
          + '<td>' + (r.cross ? '<span class="' + tone(sp, r.crossDir === 'up') + '">' + (r.crossDir === 'up' ? '▲ above' : '▼ below') + '</span> ' + esc(monthLabel(r.cross)) : '–') + '</td></tr>';
      });
      tbody.innerHTML = rows.join('');
    }
    host.addEventListener('click', function (e) {
      var b = e.target.closest && e.target.closest('button[data-span],button[data-view]');
      if (b) {
        var attr = b.hasAttribute('data-span') ? 'data-span' : 'data-view';
        host.querySelectorAll('button[' + attr + ']').forEach(function (x) { x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); });
        if (attr === 'data-span') state.span = b.getAttribute('data-span'); else state.view = b.getAttribute('data-view');
        state.items.forEach(draw);
        return;
      }
      var tr = e.target.closest && e.target.closest('tr[data-key]');
      if (tr) { var c = grid.querySelector('.jlh-card[data-key="' + tr.getAttribute('data-key') + '"]'); if (c && c.scrollIntoView) c.scrollIntoView({ behavior: 'smooth', block: 'center' }); }
    });
    // pointer: month, level, year change
    grid.addEventListener('mousemove', function (e) {
      var card = e.target.closest && e.target.closest('.jlh-card'); if (!card) return;
      var it = state.items.filter(function (x) { return x.card === card; })[0], sv = card.querySelector('svg'); if (!it || !it.p || !sv) return;
      var box = sv.getBoundingClientRect(), vb = sv.viewBox.baseVal, x = (e.clientX - box.left) * (vb.width / box.width), L = 56, R = 64;
      var f = from(), idx = []; it.p.rows.forEach(function (r, i) { if (r[0] >= f) idx.push(i); });
      if (idx.length < 2) return;
      var i0 = idx[0], n = idx[idx.length - 1] - i0, k = Math.round((x - L) / ((vb.width - L - R) / (n || 1)));
      var tip = card.querySelector('.jlh-tip'), cur = sv.querySelector('.jlh-cur');
      if (k < 0 || k > n) { tip.style.display = 'none'; if (cur) cur.style.display = 'none'; return; }
      var i = i0 + k, row = it.p.rows[i], ycv = it.p.yc[i][1], cx = L + (vb.width - L - R) * (k / (n || 1));
      if (cur) { cur.setAttribute('x1', cx); cur.setAttribute('x2', cx); cur.style.display = ''; }
      tip.innerHTML = '<b>' + esc(monthLabel(row[0])) + '</b> · ' + esc(levelText(it.spec, row[1])) + ' · year change <span class="' + (isNum(ycv) ? tone(it.spec, ycv > 0) : '') + '">' + esc(changeText(it.spec, ycv)) + '</span>' + (row[2] === false ? ' <i>(latest release)</i>' : '');
      tip.style.display = 'block';
      var cb = card.getBoundingClientRect(), left = e.clientX - cb.left + 12;
      tip.style.left = Math.min(left, cb.width - tip.offsetWidth - 6) + 'px'; tip.style.top = (e.clientY - cb.top + 14) + 'px';
    });
    state.items.forEach(function (it) {
      it.card.addEventListener('mouseleave', function () { var t = it.card.querySelector('.jlh-tip'), c = it.card.querySelector('.jlh-cur'); if (t) t.style.display = 'none'; if (c) c.style.display = 'none'; });
    });

    var started = false;
    function start() {
      if (started) return; started = true;
      load(win, 'FRED:USREC').then(function (r) { state.rec = r; state.items.forEach(draw); }, function () { state.rec = []; });
      var queue = state.items.slice(), running = 0;
      function next() {
        while (running < 4 && queue.length) {
          (function (it) {
            running++;
            load(win, it.spec.id).then(function (rows) {
              if (!rows.length) throw new Error('empty');
              it.p = prepare(it.spec, rows);
              it.card.querySelector('.jlh-read').innerHTML = esc(sentence(it.p));
              var note = [];
              if (it.p.first > FROM) note.push('The source starts in ' + monthLabel(it.p.first) + ', so nothing older exists to show.');
              if (it.spec.note && !/^Starts/.test(it.spec.note)) note.push(it.spec.note);
              note.push('Latest month: ' + monthLabel(it.p.read.levelMonth) + '.');
              it.card.querySelector('.jlh-note').textContent = note.join(' ');
              draw(it); summary();
            }).catch(function () {
              it.card.querySelector('.jlh-plot').innerHTML = '<div class="jlh-none">The source did not answer just now. It will be tried again on the next visit.</div>';
            }).then(function () { running--; next(); });
          })(queue.shift());
        }
      }
      next();
    }
    if (win.IntersectionObserver) {
      var io = new win.IntersectionObserver(function (es) { if (es.some(function (x) { return x.isIntersecting; })) { io.disconnect(); start(); } }, { rootMargin: '800px 0px' });
      io.observe(host);
    } else start();
    var rt; win.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { state.items.forEach(draw); }, 150); });
    return state;
  }

  function boot(win) {
    if (!win || !win.document || win.__jhLongHistory) return;
    win.__jhLongHistory = 1;
    function go() {
      var doc = win.document, page = pageName(win), specs = specsFor(page);
      if (!specs.length || doc.querySelector('.jlh') || (doc.body && doc.body.hasAttribute('data-jh-no-long-history'))) return;
      ensureCss(doc);
      var host = doc.createElement('section'), jed = doc.querySelector('[data-jed]'), shut = false;
      try { var cb = win.getComputedStyle(doc.body), ch = win.getComputedStyle(doc.documentElement); shut = [cb, ch].some(function (c) { return c.overflowY === 'hidden' || c.overflow === 'hidden'; }); } catch (e) { shut = false; }
      if (shut) {
        // a page that never scrolls gets the long view in a sheet behind a button
        var btn = doc.createElement('button'); btn.textContent = 'Long view since 1996';
        btn.setAttribute('style', 'position:fixed;right:14px;bottom:14px;z-index:9998;font:12px system-ui;color:#F0B429;background:#12110C;border:1px solid #F0B429;border-radius:16px;padding:6px 12px;cursor:pointer');
        var sheet = doc.createElement('div');
        sheet.setAttribute('style', 'position:fixed;inset:0;z-index:9999;background:rgba(0,0,0,.6);display:none;overflow:auto;padding:30px 0');
        sheet.appendChild(host);
        sheet.addEventListener('click', function (e) { if (e.target === sheet) sheet.style.display = 'none'; });
        btn.onclick = function () { sheet.style.display = 'block'; win.dispatchEvent(new win.Event('resize')); };
        doc.body.appendChild(btn); doc.body.appendChild(sheet);
        mount(win, host, specs);
        return;
      }
      if (jed && jed.parentNode) jed.parentNode.insertBefore(host, jed); else doc.body.appendChild(host);
      mount(win, host, specs);
    }
    if (win.document.readyState === 'loading') win.document.addEventListener('DOMContentLoaded', function () { win.setTimeout(go, 400); });
    else win.setTimeout(go, 400);
  }

  return { VERSION: VERSION, SERIES: S, THEMES: THEMES, PAGES: PAGES, monthly: monthly, fillGaps: fillGaps, yearChange: yearChange, turns: turns,
    reading: reading, prepare: prepare, specsFor: specsFor, sentence: sentence, levelText: levelText, changeText: changeText, svg: svg, recBands: recBands, mount: mount, boot: boot };
});
