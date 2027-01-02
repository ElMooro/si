/* What to put on the chart for a calendar item: a release, a central bank decision, an earnings date, an expiry.
   One copy is served to the site (/jh-calchart.js, window.JHCalChart) and one ships in the desktop app
   (desktop/src/shared/calchart.js); a desktop test keeps the two the same. Edit both together.
   chartFor({ title|event, country, type, ticker }) -> { s: chart symbol, what: plain words } or null. */
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.JHCalChart = factory();
}(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  // US releases, checked in order: the first match wins. FRED series are the official monthly or weekly figures.
  var US = [
    [/cftc s&p ?500/i, 'SPX', 'the S&P 500'],
    [/cftc nasdaq/i, 'QQQ', 'the Nasdaq 100 fund'],
    [/cftc gold/i, 'GLD', 'gold'],
    [/cftc (crude|oil)/i, 'FRED:DCOILWTICO', 'WTI crude oil'],
    [/cftc (gbp|pound)/i, 'FRED:DEXUSUK', 'the pound in dollars'],
    [/cftc (jpy|yen)/i, 'FRED:DEXJPUS', 'yen per dollar'],
    [/cftc (eur|euro)/i, 'FRED:DEXUSEU', 'the euro in dollars'],
    [/core (cpi|inflation rate)/i, 'FRED:CPILFESL', 'core consumer prices'],
    [/\bcpi\b|inflation rate/i, 'FRED:CPIAUCSL', 'consumer prices'],
    [/core pce/i, 'FRED:PCEPILFE', 'core PCE prices'],
    [/\bpce\b|personal (income|spending)/i, 'FRED:PCEPI', 'PCE prices'],
    [/\bppi\b|producer price/i, 'FRED:PPIFIS', 'producer prices'],
    [/import prices/i, 'FRED:IR', 'import prices'],
    [/export prices/i, 'FRED:IQ', 'export prices'],
    [/non ?-?farm|payrolls/i, 'FRED:PAYEMS', 'payrolls'],
    [/\badp\b/i, 'FRED:PAYEMS', 'payrolls'],
    [/average hourly earnings/i, 'FRED:CES0500000003', 'average hourly pay'],
    [/unemployment rate/i, 'FRED:UNRATE', 'the unemployment rate'],
    [/continuing jobless/i, 'FRED:CCSA', 'continuing jobless claims'],
    [/jobless claims/i, 'FRED:ICSA', 'jobless claims'],
    [/jolts|job openings/i, 'FRED:JTSJOL', 'job openings'],
    [/gdpnow/i, 'FRED:GDPNOW', 'the Atlanta Fed GDP estimate'],
    [/\bgdp\b/i, 'FRED:GDPC1', 'real GDP'],
    [/retail sales/i, 'FRED:RSAFS', 'retail sales'],
    [/industrial production/i, 'FRED:INDPRO', 'industrial production'],
    [/capacity utili/i, 'FRED:TCU', 'capacity use'],
    [/durable goods/i, 'FRED:DGORDER', 'durable goods orders'],
    [/factory orders/i, 'FRED:AMTMNO', 'factory orders'],
    [/business inventories/i, 'FRED:BUSINV', 'business inventories'],
    [/housing starts/i, 'FRED:HOUST', 'housing starts'],
    [/building permits/i, 'FRED:PERMIT', 'building permits'],
    [/new home sales/i, 'FRED:HSN1F', 'new home sales'],
    [/existing home sales/i, 'FRED:EXHOSLUSM495S', 'existing home sales'],
    [/case.?shiller|house price/i, 'FRED:CSUSHPINSA', 'home prices'],
    [/pending home sales|nahb|housing market index/i, 'ITB', 'homebuilder stocks'],
    [/mortgage rate/i, 'FRED:MORTGAGE30US', 'the 30-year mortgage rate'],
    [/michigan|consumer sentiment/i, 'FRED:UMCSENT', 'consumer sentiment'],
    [/consumer confidence/i, 'XRT', 'retail stocks'],
    [/empire state/i, 'FRED:GACDINA066MSFRBNY', 'the New York Fed factory survey'],
    [/philadelphia fed|philly fed/i, 'FRED:GACDFSA066MSFRBPHI', 'the Philadelphia Fed factory survey'],
    [/manufacturing (pmi|index)|ism manufacturing|chicago pmi/i, 'XLI', 'industrial stocks'],
    [/pmi|ism/i, 'SPX', 'the S&P 500'],
    [/interest rate decision|fomc|fed .*(speech|testimony|chair)|powell|beige book|fed minutes/i, 'FRED:DFF', 'the fed funds rate'],
    [/balance of trade|trade balance|\bexports\b|\bimports\b/i, 'FRED:BOPGSTB', 'the trade balance'],
    [/current account/i, 'FRED:IEABC', 'the current account'],
    [/budget balance|treasury statement/i, 'FRED:MTSDS133FMS', 'the federal budget balance'],
    [/tic flows/i, 'DXY', 'the dollar index'],
    [/gasoline/i, 'FRED:GASREGW', 'the gasoline price'],
    [/natural gas/i, 'FRED:DHHNGSP', 'the natural gas price'],
    [/crude|opec|\boil\b/i, 'FRED:DCOILWTICO', 'WTI crude oil'],
    [/money supply|\bm2\b/i, 'FRED:M2SL', 'money supply'],
    [/(\d+)-?year (note|bond|tips)? ?auction/i, function (m) { var n = +m[1]; return n >= 20 ? 'FRED:DGS' + (n >= 30 ? 30 : 20) : 'FRED:DGS' + ([2, 3, 5, 7, 10].indexOf(n) >= 0 ? n : 10); }, 'the Treasury yield'],
    [/bill auction/i, 'FRED:DTB3', 'the 3-month bill yield'],
    [/leading index|g20|g7/i, 'SPX', 'the S&P 500'],
  ];
  // A central bank decision abroad moves its currency first; any other release, its stock market.
  var FX = { UK: 'DEXUSUK', Japan: 'DEXJPUS', 'Euro Area': 'DEXUSEU', Germany: 'DEXUSEU', France: 'DEXUSEU', Italy: 'DEXUSEU', Spain: 'DEXUSEU',
    Canada: 'DEXCAUS', Australia: 'DEXUSAL', Switzerland: 'DEXSZUS', China: 'DEXCHUS', 'New Zealand': 'DEXUSNZ', India: 'DEXINUS',
    Mexico: 'DEXMXUS', Brazil: 'DEXBZUS', 'South Korea': 'DEXKOUS', Korea: 'DEXKOUS' };
  var CUR = { DEXUSUK: 'the pound', DEXJPUS: 'the yen', DEXUSEU: 'the euro', DEXCAUS: 'the Canadian dollar', DEXUSAL: 'the Australian dollar',
    DEXSZUS: 'the Swiss franc', DEXCHUS: 'the yuan', DEXUSNZ: 'the New Zealand dollar', DEXINUS: 'the rupee', DEXMXUS: 'the peso',
    DEXBZUS: 'the real', DEXKOUS: 'the won' };
  var ETF = { UK: 'EWU', Japan: 'EWJ', 'Euro Area': 'FEZ', Germany: 'EWG', France: 'EWQ', Italy: 'EWI', Spain: 'EWP', China: 'FXI',
    Canada: 'EWC', Australia: 'EWA', Switzerland: 'EWL', India: 'INDA', 'South Korea': 'EWY', Korea: 'EWY', Taiwan: 'EWT',
    Brazil: 'EWZ', Mexico: 'EWW', 'New Zealand': 'ENZL', 'Hong Kong': 'EWH', Singapore: 'EWS', 'South Africa': 'EZA' };
  var ALIAS = { 'UNITED KINGDOM': 'UK', GB: 'UK', GBR: 'UK', JP: 'Japan', JPN: 'Japan', EU: 'Euro Area', EZ: 'Euro Area', EUROZONE: 'Euro Area',
    'EURO ZONE': 'Euro Area', DE: 'Germany', CN: 'China', CA: 'Canada', AU: 'Australia', CH: 'Switzerland', IN: 'India', KR: 'South Korea', TW: 'Taiwan' };
  var TICKER = /^[A-Z][A-Z0-9.\-]{0,9}$/;
  var US_NAMES = /^(US|USA|U\.S\.|UNITED STATES)$/i;

  function country(c) {
    var s = String(c || '').trim();
    if (!s) return '';
    if (US_NAMES.test(s)) return 'US';
    var a = ALIAS[s.toUpperCase()];
    if (a) return a;
    for (var k in ETF) if (k.toLowerCase() === s.toLowerCase()) return k;
    return s;
  }
  function chartFor(e) {
    if (!e) return null;
    var type = String(e.type || '').toUpperCase();
    var tk = String(e.ticker || '').trim().toUpperCase();
    if (tk && TICKER.test(tk) && type !== 'ECON') return { s: tk, what: tk };
    if (type === 'FOMC') return { s: 'FRED:DFF', what: 'the fed funds rate' };
    if (type === 'VIX_EXPIRY') return { s: 'VIX', what: 'the VIX' };
    if (type === 'OPEX' || type === 'WITCHING' || type === 'REBALANCE' || type === 'QUARTER_END' || type === 'MARKET_HOLIDAY') return { s: 'SPX', what: 'the S&P 500' };
    if (type === 'BANK_EARNINGS') return { s: 'KBE', what: 'bank stocks' };
    if (type === 'TAIWAN_SALES') return { s: 'TSM', what: 'TSMC' };
    var title = String(e.title || e.event || '');
    var c = country(e.country);
    if (type === 'AUCTION' || c === 'US' || (!c && type === 'ECON')) {
      for (var i = 0; i < US.length; i++) {
        var m = US[i][0].exec(title);
        if (m) return { s: typeof US[i][1] === 'function' ? US[i][1](m) : US[i][1], what: US[i][2] };
      }
      return c === 'US' ? { s: 'SPX', what: 'the S&P 500' } : null;
    }
    if (/cftc/i.test(title)) {
      for (var j = 0; j < US.length; j++) if (/cftc/.test(String(US[j][0])) && US[j][0].test(title)) return { s: US[j][1], what: US[j][2] };
    }
    if (FX[c] && /interest rate|rate decision|monetary policy|mpc|press conference|ecb|boe|boj|rba|boc|snb|pboc|loan prime|lpr/i.test(title)) {
      return { s: 'FRED:' + FX[c], what: CUR[FX[c]] };
    }
    if (ETF[c]) return { s: ETF[c], what: c + "'s stock market" };
    return null;
  }
  // The chart page link for an item, or '' when there is nothing to chart.
  function chartHref(e) {
    var x = chartFor(e);
    return x ? '/chart.html#s=' + encodeURIComponent(x.s) : '';
  }
  return { chartFor: chartFor, chartHref: chartHref, country: country };
}));
