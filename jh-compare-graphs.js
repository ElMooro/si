/* jh-reskin-skip */
/* jh-compare-graphs.js 1.0.0: compare-graphs.html (Khalid, 2027-01-01: "Comparing two or 3 graphs is extremely important to me").
   Two, three or more graphs together: any price, economic series, company number or JustHodl indicator, on one chart, stacked or side
   by side, with the same dates and one crosshair; or whole yield curves, each country on its own date. The arithmetic is in
   jh-compare-core.js. The address always holds the comparison; what he saves goes to jh-compare-graphs (and with it to his account).
   Nothing is ever drawn on top of a line: names, values and notes stand beside the graph. */
(function () {
  'use strict';
  var C = window.JHCompare, $ = function (i) { return document.getElementById(i); }, PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev/';
  var COLORS = ['#338ced', '#e76624', '#00a888', '#d28e05', '#e24d8b', '#9887ef'], MOST = 6, KEY = 'jh-compare-graphs';
  var NAMES = { '^GSPC': 'S&P 500', '^IXIC': 'Nasdaq Composite', '^NDX': 'Nasdaq 100', '^DJI': 'Dow Jones', '^RUT': 'Russell 2000', '^VIX': 'VIX', '^SOX': 'Chip stocks (SOX)', '^TNX': 'US 10-year yield', 'DX-Y.NYB': 'US dollar index', 'GC=F': 'Gold', 'SI=F': 'Silver', 'CL=F': 'Crude oil', 'BZ=F': 'Brent oil', 'NG=F': 'Natural gas', 'HG=F': 'Copper', 'BTC-USD': 'Bitcoin', 'ETH-USD': 'Ether', 'EURUSD=X': 'Euro in dollars',
    'FRED:WALCL': 'Fed balance sheet', 'FRED:DGS10': 'US 10-year yield', 'FRED:DGS2': 'US 2-year yield', 'FRED:DFII10': 'US 10-year real yield', 'FRED:T10Y2Y': '10-year less 2-year', 'FRED:UNRATE': 'US unemployment rate', 'FRED:CPIAUCSL': 'US consumer prices', 'FRED:BAMLH0A3HYC': 'CCC bond spread', 'FRED:BAMLH0A0HYM2': 'Junk bond spread', 'FRED:FEDFUNDS': 'Fed funds rate', 'FRED:M2SL': 'US money supply (M2)', 'FRED:ICSA': 'New jobless claims', 'FRED:GDPC1': 'US real GDP', 'FRED:IRLTLT01DEM156N': 'Germany 10-year yield', 'FRED:IRLTLT01JPM156N': 'Japan 10-year yield' };
  var ALIAS = { SPX: '^GSPC', NDX: '^NDX', IXIC: '^IXIC', COMP: '^IXIC', DJI: '^DJI', RUT: '^RUT', VIX: '^VIX', SOX: '^SOX', DXY: 'DX-Y.NYB', GOLD: 'GC=F', XAUUSD: 'GC=F', XAGUSD: 'SI=F', USOIL: 'CL=F', UKOIL: 'BZ=F', BTC: 'BTC-USD', ETH: 'ETH-USD', BTCUSD: 'BTC-USD', ETHUSD: 'ETH-USD', US10Y: '^TNX' };
  /* his own indicators that keep a history file of their own (the S&P 500 box and the Khalid menu on the chart) */
  var OWN = [['spcta', "Trend funds' S&P 500 position", '%'], ['spvct', "Volatility control funds' stock share", '%'], ['spam', "Fund managers' net S&P 500 futures", '%'], ['splev', "Hedge funds' net S&P 500 futures", '%'], ['spspec', "Speculators' net S&P 500 futures", '%'], ['spdix', 'Dark pool buying (DIX)', '%'], ['spgex', "Dealers' option hedging (GEX)", ''], ['spins', 'Insiders buying their own stock', '%'], ['spmgn', 'Money borrowed to buy stocks, on a year', '%'], ['spcash', 'Cash in money funds against stocks', '%'], ['spalloc', "Share of everyone's money in stocks", '%'], ['spiss', 'New shares less buybacks', '%'], ['spbd', "Wall Street dealers' leverage", 'x'], ['spcuts', 'Central banks cutting less raising', '%'], ['spfed', 'Fed rate against a year ago', 'pts'], ['spntfs', "Fed's own recession curve", 'pts'], ['sp10y3m', '10-year less 3-month yield', 'pts'], ['sp10ch', '10-year yield over six months', 'pts'], ['sptp', 'Extra pay for holding long bonds', '%'], ['spm2', 'Money supply growth after inflation', '%'], ['spads', 'US economy day by day (ADS)', ''], ['spcfn', 'US activity, 85 measures (CFNAI)', ''], ['spclaim', 'New jobless claims on a year', '%'], ['spjob', 'Jobless rate off its low (Sahm)', 'pts'], ['spperm', 'Building permits on a year', '%'], ['spphil', 'New factory orders (Philadelphia Fed)', ''], ['spsurp', 'US data against forecasts', ''], ['spmich', 'Consumer mood (Michigan)', ''], ['spnews', 'Mood of economic news', ''], ['spepu', 'Policy uncertainty in the news', ''], ['spoil', 'Oil price on a year', '%'], ['spcycle', 'Late-cycle risk mix', 'score'], ['spebp', "Bond buyers' nerves (excess bond premium)", 'pts'], ['spsloos', 'Banks tightening their loans', '%'], ['spbaa', 'Company bond spread over three months', 'pts'], ['spsemi', 'Chip stocks against the S&P 500', '%'], ['spcyc', 'Shopping against everyday goods', '%'], ['spdol', 'Dollar over six months', '%'], ['spcuau', 'Copper against gold', '%'], ['spgp', 'Gold against platinum', 'x'], ['sptran', 'Transports against industrials', '%'], ['spsml', 'Small companies against the S&P 500', '%'], ['spajy', 'Australian dollar in yen', '%'], ['spworld', 'World markets in an uptrend', '%'], ['spmom', 'S&P 500 momentum, 12 months less the last', '%'], ['spcop', 'Coppock curve', ''], ['spthr', 'Breadth thrust: stocks above their 20-day average', '%'], ['spsea', 'Season and election cycle', '%'], ['spvvix', 'Swings of the VIX itself (VVIX)', ''], ['spmove', 'Swings in Treasury bonds (MOVE)', '']];
  var P = function (s) { return 'px:' + s; }, F = function (s) { return 'sr:FRED:' + s; }, R = function (s) { return 'co:' + s; };
  var READY = [
    ['S&P 500 and the Fed’s balance sheet', { l: 'own', r: '20y', g: [P('^GSPC'), F('WALCL')] }], ['NVIDIA, Microsoft, Apple', { r: '5y', g: [P('NVDA'), P('MSFT'), P('AAPL')] }], ['S&P 500 now, 2007 and 2000', { up: 1, r: '3y', g: [[P('^GSPC'), { s: '2025-01-02' }], [P('^GSPC'), { s: '2007-10-09' }], [P('^GSPC'), { s: '2000-03-24' }]] }],
    ['Stocks, gold, long Treasuries', { r: '10y', g: [P('^GSPC'), P('GC=F'), P('TLT')] }], ['S&P 500 and CCC bonds', { l: 'own', r: '5y', lay: 'stack', g: [P('^GSPC'), F('BAMLH0A3HYC')] }], ['Apple and Google: sales', { l: 'own', lay: 'stack', r: 'max', g: [R('AAPL:revenue:q'), R('GOOGL:revenue:q')] }], ['NVIDIA: price, sales, price to earnings', { l: 'own', lay: 'stack', r: '10y', g: [P('NVDA'), R('NVDA:revenue:q'), R('NVDA:pe:t')] }],
    ['Gold and the real yield', { l: 'own', r: 'max', g: [P('GC=F'), [F('DFII10'), { inv: true }]] }], ['US, Germany, Japan: 10-year', { l: 'same', r: '1996', g: [F('DGS10'), F('IRLTLT01DEM156N'), F('IRLTLT01JPM156N')] }], ['Bitcoin and the Nasdaq', { l: 'own', r: '5y', log: 1, g: [P('BTC-USD'), P('^NDX')] }], ['Jobs, prices, the Fed', { l: 'yy', r: '1996', lay: 'stack', g: [F('UNRATE'), F('CPIAUCSL'), [F('FEDFUNDS'), { as: 'v' }]] }],
    ['Bull markets since 1990 from their low', { up: 1, r: '5y', g: [[P('^GSPC'), { s: '2022-10-12' }], [P('^GSPC'), { s: '2002-10-09' }], [P('^GSPC'), { s: '2009-03-09' }], [P('^GSPC'), { s: '1990-10-11' }]] }], ['Yield curves: US now, a year ago, 2007', { k: [['US', ''], ['US', '-1y'], ['US', '2007-02-27']] }], ['Yield curves: US, Germany, Japan, UK', { k: [['US', ''], ['DE', ''], ['JP', ''], ['GB', '']] }]];
  /* their own addresses, for links: compare-graphs.html#r-fed */
  var SETS = { 'r-fed': 0, 'r-tech': 1, 'r-then': 2, 'r-assets': 3, 'r-ccc': 4, 'r-sales': 5, 'r-nvda': 6, 'r-gold': 7, 'r-yields': 8, 'r-btc': 9, 'r-jobs': 10, 'r-bulls': 11, 'r-uscurve': 12, 'r-curves': 13 };
  var RANGES = [['6m', '6M', 6], ['1y', '1Y', 12], ['3y', '3Y', 36], ['5y', '5Y', 60], ['10y', '10Y', 120], ['20y', '20Y', 240], ['1996', '1996', 0], ['max', 'All', 0]];
  var S = C.decode(''), D = {}, BUSY = {}, FAIL = {}, NM = {}, V = { a: 0, b: 1 }, H = null, REC = null, PANES = [], PAIR = { a: 0, b: 1, k: 'ratio' }, LAST = null, today = C.dayOf(new Date().toISOString());
  var YC = { doc: null, h: {}, sel: 0 }, panel = /[?&]panel=1/.test(location.search);
  if (panel) document.documentElement.classList.add('cg-panel');

  function el(t, a, kids) { var e = document.createElement(t); for (var k in a || {}) { if (k === 'text') e.textContent = a[k]; else if (k === 'on') for (var n in a.on) e.addEventListener(n, a.on[n]); else if (k === 'style') e.style.cssText = a[k]; else if (a[k] != null && a[k] !== false) e.setAttribute(k, a[k] === true ? '' : a[k]); } (kids || []).forEach(function (c) { if (c != null) e.appendChild(typeof c === 'string' ? document.createTextNode(c) : c); }); return e; }
  function wait(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
  function store() { try { var o = JSON.parse(localStorage.getItem(KEY) || 'null'); return o && Array.isArray(o.list) ? o : { v: 1, ts: 0, list: [] }; } catch (e) { return { v: 1, ts: 0, list: [] }; } }
  function keep(o) { o.ts = Date.now(); try { localStorage.setItem(KEY, JSON.stringify(o)); } catch (e) {} try { if (window.__jhUserSync) window.__jhUserSync.push(); } catch (e) {} }

  /* ---------- reading the data ---------- */
  function json(u, tries) {
    return fetch(u).then(function (r) { if ((r.status === 429 || r.status >= 500) && tries > 0) return wait(900 * (4 - tries)).then(function () { return json(u, tries - 1); }); if (!r.ok) throw new Error(r.status === 404 ? 'nothing is stored under that name' : 'the data did not answer (' + r.status + ')'); return r.json(); }, function (e) { if (tries > 0) return wait(900).then(function () { return json(u, tries - 1); }); throw e; });
  }
  var DOCS = {};
  function once(k, make) { if (!DOCS[k]) { DOCS[k] = make(); DOCS[k].catch(function () { delete DOCS[k]; }); } return DOCS[k]; }
  function px(s) { return once('px:' + s, function () {
    var stock = /^[A-Z]{1,5}([.\-][A-Z]{1,2})?$/.test(s), e = encodeURIComponent;
    return Promise.all([json(PROXY + 'yf-ohlc?symbol=' + e(s) + '&range=max', 3), json(stock ? PROXY + 'ohlc?ticker=' + e(s.replace('-', '.')) + '&mult=1&span=day&tail=1' : PROXY + 'yf-ohlc?symbol=' + e(s) + '&range=1mo&nowarehouse=1', 1).catch(function () { return null; })]).then(function (r) {
      var p = C.parseBars(r[0], stock), t = C.parseBars(r[1], stock), z = p.length ? p[p.length - 1][0] : -1e9; t.forEach(function (x) { if (x[0] > z) p.push(x); else if (x[0] === z && !stock) p[p.length - 1] = x; });
      if (p.length < 2) throw new Error('no prices under that name'); return p;
    });
  }); }
  function script(u) { return once('js:' + u, function () { return new Promise(function (ok, no) { var s = el('script', { src: u }); s.onload = ok; s.onerror = function () { no(new Error('did not load')); }; document.head.appendChild(s); }); }); }
  function macro() { return window.JHMacroData ? Promise.resolve(window.JHMacroData) : script('/jh-world-map.js?v=20261231').then(function () { return script('/jh-macro-data.js?v=20270101a'); }).then(function () { return window.JHMacroData; }); }
  function filings(t) { return once('co:' + t, function () { return json('/data/warm/fundamentals-history/t/' + encodeURIComponent(t) + '.json.gz', 1).catch(function (e) { throw new Error(/stored/.test(e.message) ? 'no US filings are kept for ' + t : e.message); }); }); }
  function kind(id) { return id.slice(0, 2); }
  function rest(id) { return id.slice(3); }
  function load(id) {
    var k = kind(id), r = rest(id);
    if (k === 'px') return px(r).then(function (p) { return { p: p, unit: r === '^TNX' || r === '^TYX' || r === '^FVX' || r === '^IRX' ? '%' : /^\^|=X$|^DX-Y/.test(r) ? '' : '$', src: 'daily closes' }; });
    if (k === 'sr') return once(id, function () { return json(PROXY + 'series?id=' + encodeURIComponent(r), 3); }).then(function (d) { var p = C.parseObs(d); if (p.length < 2) throw new Error('no figures under that name'); if (d.name && !NM[id]) NM[id] = d.name; return { p: p, unit: d.unit || '', src: d.provider_name || '', freq: d.freq }; });
    if (k === 'co') { var q = r.split(':'), m = C.metric(q[1]); if (!m) return Promise.reject(new Error('an unknown company number')); return Promise.all([filings(q[0]), m[3] === 'd' ? px(q[0]) : null]).then(function (x) { var p = C.company(x[0], q[1], q[2] || 't', x[1]); if (p.length < 2) throw new Error(q[0] + ' does not report this'); return { p: p, unit: m[2], src: 'company filings (SEC)', bars: m[3] === 'f' && m[3] !== 'd' }; }); }
    /* a government yield out of its country's whole-curve file, which goes back furthest; where that file has none, the search's own source */
    if (k === 'yc') { var w = r.split(':'); return once('yc:' + w[0], function () { return json('/data/world-curves/y/' + w[0] + '.json', 1); }).then(function (d) { var x = d.d0, p = []; (d.v[w[1]] || []).forEach(function (v, i) { x += d.gap[i]; if (v != null) p.push([x, v]); }); if (p.length < 60) throw new Error('short'); return { p: p, unit: '%', src: 'the government bond or central bank source of that country', hole: 100 }; }).catch(function () { return load('sr:' + w[0] + (w[1].length < 3 && /Y$/.test(w[1]) ? '0' : '') + w[1]); }); }
    /* one country's figure out of Macro maps: wm:inflation|USA */
    if (k === 'wm') { var c = r.split('|'); return macro().then(function (M) { var m = M.get(c[0]); return (m ? Promise.resolve(m) : M.byId(c[0], function (u) { return once('doc:' + u, function () { return json(u, 1); }); })).then(function (m) { return once('wm:' + c[0], function () { return M.load(m, function (u) { return once('doc:' + u, function () { return json(u, 1); }); }); }).then(function (L) { var l = L[c[1]]; if (!l) throw new Error('no figures for that country'); NM[id] = M.nameOf(c[1]) + ': ' + (m.auto ? m.n : m.n.charAt(0).toLowerCase() + m.n.slice(1)); return { p: l.p, unit: m.u === 'people' ? 'persons' : m.u, src: l.src, hole: l.old ? 800 : 0 }; }); }); }); }
    if (k === 'jh') return once(id, function () { return json('/data/sp500-direction/' + encodeURIComponent(r) + '.json', 1); }).then(function (d) { var x = OWN.filter(function (o) { return o[0] === r; })[0]; return { p: C.parseGap({ d0: d.d, gap: [0].concat(d.g), v: d.v }), unit: x ? x[2] : '', src: 'JustHodl' }; });
    if (k === 'kh') return once(id, function () { return json('/data/khalid-indicators/' + encodeURIComponent(r) + '.json', 1); }).then(function (d) { return { p: C.parseGap(d), unit: 'score', src: 'JustHodl, 0 to 100' }; });
    return Promise.reject(new Error('unknown'));
  }
  function want(id) {
    if (D[id] || BUSY[id]) return; BUSY[id] = 1; delete FAIL[id];
    load(id).then(function (d) { d.freq = C.freqOf(d.p); D[id] = d; }, function (e) { FAIL[id] = e.message || 'did not load'; }).then(function () { delete BUSY[id]; if (S.g.some(function (g) { return g.id === id; }) || id === P('^GSPC')) paint(); });
  }
  function name(g) {
    var id = g.id, k = kind(id), r = rest(id);
    if (k === 'co') { var q = r.split(':'), m = C.metric(q[1]); return q[0] + ' ' + (m ? m[1].toLowerCase() : q[1]); }
    if (k === 'jh') { var o = OWN.filter(function (x) { return x[0] === r; })[0]; return o ? o[1] : r; }
    return NAMES[r] || (k === 'px' && /^[A-Z]{1,5}([.\-][A-Z])?$/.test(r) ? r : NM[id] || r);
  }
  function extra(g) { var q = kind(g.id) === 'co' ? rest(g.id).split(':') : null, m = q && C.metric(q[1]), o = []; if (m && m[3] !== 'd' && m[3] !== 's') o.push(C.PERIODS[q[2] || 't']); if (S.lined && g.s) o.push('from ' + C.sayDay(C.dayOf(g.s), 'D')); if (g.as && g.as !== S.scale) C.AS.forEach(function (a) { if (a[0] === g.as) o.push(a[1].toLowerCase()); }); if (g.sh) o.push('moved ' + Math.abs(g.sh) + ' month' + (Math.abs(g.sh) === 1 ? '' : 's') + (g.sh > 0 ? ' later' : ' earlier')); if (g.inv) o.push('upside down'); return o.join(', '); }
  function free() { var u = S.g.map(function (g) { return g.c || 0; }); for (var i = 0; i < COLORS.length; i++) if (u.indexOf(i) < 0) return i; return S.g.length % COLORS.length; }
  function color(g) { return COLORS[(g.c || 0) % COLORS.length]; }

  /* a standard trader's name (jh-std-names.js, the table the chart and every search box use): prices under their Yahoo name, which reach
     furthest back; the Fed's and the bond indexes' figures at FRED; other countries' yields where that table finds them freshest */
  function std(s) {
    var N = window.JHStdNames, x = N && window.JH_STD_NAMES && N.lookup(s); if (!x || x.entry < 0) return '';
    var y = (x.ids || []).filter(function (i) { return /^\^|=F$|=X$|-USD$|^DX-Y/.test(i); })[0], f = (x.ids || []).filter(function (i) { return /^fred:/i.test(i); })[0], yc = x.kind === 'yield' && /^([A-Z]{2})0?(\d\d?[MY])$/.exec(x.id), id = yc ? 'yc:' + yc[1] + ':' + yc[2] : y && !/^(yield|rate|credit)$/.test(x.kind) ? P(y) : f && x.kind !== 'yield' ? F(f.slice(5)) : 'sr:' + x.id;
    if (!NM[id]) NM[id] = x.name; return id;
  }
  function named() { return new Promise(function (ok) { var n = 0, t = setInterval(function () { var N = window.JHStdNames; if (N) { clearInterval(t); N.ready().then(ok, ok); } else if (++n > 40) { clearInterval(t); ok(); } }, 50); }); }
  /* a name from the search box or the address to one of our ids */
  function idOf(raw) {
    var s = String(raw || '').trim(); if (/^(px|sr|co|jh|kh|yc|wm):/.test(s)) return s; if (!s) return '';
    if (/^[a-z][\w-]*:/.test(s)) return 'sr:' + s; if (/^FRED:/i.test(s)) return 'sr:FRED:' + s.slice(5).toUpperCase();
    var u = s.toUpperCase(), m = /^([A-Z_]+):(.+)$/.exec(u), ex = m ? m[1] : '', t = m ? m[2] : u, f;
    if (ALIAS[t]) return P(ALIAS[t]); if (!ex && (f = std(s))) return f; f = /^([A-Z0-9]{1,4}?)[12]!$/.exec(t); if (f) return P(f[1] + '=F');
    f = /^([A-Z0-9]{2,10}?)-?(USDT|USDC|USD)$/.exec(t); if (f && (/^(BINANCE|COINBASE|CRYPTO|BITSTAMP|KRAKEN|BYBIT|OKX|GEMINI|BITFINEX)$/.test(ex) || /-USD$/.test(t) || f[2] !== 'USD')) return P(f[1] + '-USD');
    if (/^[A-Z]{6}$/.test(t) && /^(FX|FX_IDC|OANDA|FOREXCOM|SAXO|PEPPERSTONE)$/.test(ex)) return P(t + '=X');
    if (!ex || /^(NASDAQ|NYSE|AMEX|ARCA|BATS|CBOE|US|TVC|SP|DJ|INDEX|OTC|NYSEARCA)$/.test(ex)) return P(t.replace(/^([A-Z]+)\.([A-Z])$/, '$1-$2'));
    return 'sr:' + s;
  }

  /* ---------- the stretch of time on screen ---------- */
  function months() { for (var i = 0; i < RANGES.length; i++) if (RANGES[i][0] === S.range) return RANGES[i][2]; return 120; }
  function start(g) { return S.lined ? C.dayOf(g.s) || (D[g.id] ? D[g.id].p[0][0] : 0) : 0; }
  function live() { return S.g.filter(function (g) { return !g.off && D[g.id]; }); }
  function line(g) { var d = D[g.id], o = start(g), k = g.id + '|' + o + '|' + (g.sh || 0); if (!g._l || g._l.k !== k || g._l.n !== d.p.length) g._l = { k: k, n: d.p.length, p: C.shift(d.p, g.sh).map(o ? function (x) { return [x[0] - o, x[1]]; } : function (x) { return x; }), unit: d.unit, freq: d.freq, bars: d.bars, hole: d.hole }; return g._l; }
  function fit() {
    var l = live(), m = months(); if (!l.length) return;
    var end = Math.max.apply(null, l.map(function (g) { var p = line(g).p; return p[p.length - 1][0]; })), first = Math.min.apply(null, l.map(function (g) { return line(g).p[0][0]; }));
    if (S.lined) { V.b = (m || 120) * 30.44; V.a = -V.b / 6; return; }
    if (S.from) { V.a = C.dayOf(S.from); V.b = S.to ? C.dayOf(S.to) : end; } else if (S.range === 'max') { /* everything from the day at least two of them exist */ var fs = l.map(function (g) { return line(g).p[0][0]; }).sort(function (x, y) { return x - y; }); V.a = fs.length > 1 ? fs[1] : first; V.b = end; } else { V.b = end; V.a = m ? C.addMonths(Math.min(end, today), -m) : C.dayOf('1996-01-01'); }
    if (V.b - V.a < 5) V.a = V.b - 30;
  }
  function views() {
    return live().map(function (g) {
      var l = line(g), as = g.as || { pc: 'pc', yy: 'yy', z: 'z' }[S.scale] || 'v', from = S.lined ? 0 : Math.ceil(V.a), v;
      if (S.lined && as === 'pc') { var b = C.at(l.p, 0, C.SLACK[l.freq]) || l.p[C.lowIndex(l.p, 0)]; v = b && b[1] > 0 ? { p: C.fromStart(l.p, b[1]), unit: 'pc', as: 'pc', base: b } : C.show(l, 'v'); } else v = C.show(l, as, from, V.b);
      return { g: g, l: l, p: v.p, unit: v.unit, as: v.as, asked: as, base: v.base, color: color(g), bars: l.bars && v.as === 'v' };
    });
  }

  /* ---------- drawing ---------- */
  var INK = { grid: '#171a21', zero: '#4a5160', text: '#8a91a0', cross: '#79808f', rec: 'rgba(255,255,255,.07)' }, FONT = '11px "IBM Plex Mono",ui-monospace,monospace';
  function axisKey(v) { return (S.layout !== 'one' || (S.scale === 'own' && v.as === 'v') || (v.as === 'v' && v.asked !== 'v') ? (S.layout === 'one' && S.scale !== 'own' && C.pointsUnit(v.unit) ? '%v' : v.g._i) : S.scale === 'same' && v.as === 'v' ? 'all' : v.unit + (v.as === 'v' || v.as === 'ma' ? 'v' : '')) + (v.g.inv ? 'i' : ''); }
  function axes(vs) {
    var by = {}, out = [];
    vs.forEach(function (v) {
      var k = axisKey(v), x = by[k]; if (!x) { x = by[k] = { k: k, unit: v.unit, lo: Infinity, hi: -Infinity, inv: !!v.g.inv, vs: [] }; out.push(x); } x.vs.push(v);
      var w = C.window(v.p, V.a, V.b), i = C.lowIndex(v.p, V.a) - 1; for (var n = 0; n < w.length; n++) { var y = w[n][1]; if (y < x.lo) x.lo = y; if (y > x.hi) x.hi = y; } if (!w.length && i >= 0 && V.a - v.p[i][0] < C.SLACK[v.l.freq]) { x.lo = Math.min(x.lo, v.p[i][1]); x.hi = Math.max(x.hi, v.p[i][1]); }
    });
    out.forEach(function (x) {
      if (!isFinite(x.lo)) { x.lo = 0; x.hi = 1; x.none = 1; } x.pc = x.unit === 'pc' && x.vs.every(function (v) { return v.as === 'pc'; });
      x.log = S.log && (x.pc ? x.lo > -99.9 : x.lo > 0 && !C.pointsUnit(x.unit) && ['sd', 'rsi', 'yypts', 'yy%'].indexOf(x.unit) < 0);
      x.f = x.log ? function (v) { return Math.log(x.pc ? 1 + v / 100 : v); } : function (v) { return v; }; x.g = x.log ? function (v) { var e = Math.exp(v); return x.pc ? (e - 1) * 100 : e; } : function (v) { return v; };
      var a = x.f(x.lo), b = x.f(x.hi); if (x.vs.some(function (v) { return v.bars; })) { a = Math.min(0, x.lo); b = Math.max(0, x.hi); x.log = false; x.f = x.g = function (v) { return v; }; } if (a === b) { a -= Math.abs(a) * 0.05 || 1; b += Math.abs(b) * 0.05 || 1; }
      var pad = (b - a) * 0.06; x.a = a - (x.vs.some(function (v) { return v.bars; }) && a === 0 ? 0 : pad); x.b = b + pad;
    });
    return out;
  }
  function canvas(c, w, h) { var r = Math.min(3, window.devicePixelRatio || 1); if (c.width !== Math.round(w * r) || c.height !== Math.round(h * r)) { c.width = Math.round(w * r); c.height = Math.round(h * r); } var x = c.getContext('2d'); x.setTransform(r, 0, 0, r, 0, 0); x.clearRect(0, 0, w, h); x.font = FONT; return x; }
  function draw(pane, even) {
    var w = pane.box.clientWidth, h = pane.h, vs = pane.vs, ax = axes(vs), x = canvas(pane.cv, w, h), small = w < 620, lab = {}, ls = 0, rs = 0, RT = [], LT = [], i;
    pane.ax = ax; if (!w) return;
    ax.forEach(function (a, n) { a.side = null; if (a.none) return; if (!rs || (!small && rs === 1 && ls >= 1)) { a.side = 'r'; rs++; RT.push(a); } else if (ls < (small ? 1 : 2)) { a.side = 'l'; ls++; LT.push(a); } });
    ax.forEach(function (a) { a.t = C.ticks(a.g(a.a), a.g(a.b), Math.max(2, Math.floor(h / 62)), false); if (a.log) { var q = a.pc ? C.ticks(1 + a.g(a.a) / 100, 1 + a.g(a.b) / 100, 6, true).map(function (v) { return (v - 1) * 100; }) : C.ticks(a.g(a.a), a.g(a.b), 6, true); if (q.length >= 2) a.t = q; } a.w = Math.max.apply(null, [44].concat(a.t.map(function (v) { return x.measureText(C.fmt(v, a.unit)).width + 12; }), a.vs.map(function (v) { var z = C.at(v.p, V.b, 1e9); return z ? x.measureText(C.fmt(z[1], a.unit)).width + 12 : 0; }))); });
    if (even != null && RT[0]) RT[0].w = Math.max(RT[0].w, even); pane.need = RT[0] ? RT[0].w : 0;
    var L = LT.reduce(function (s, a) { return s + a.w; }, LT.length ? 0 : 8), Rr = RT.reduce(function (s, a) { return s + a.w; }, 0) || 8, T = 8, B = pane.dates ? 24 : 8, W = w - L - Rr, Hh = h - T - B;
    pane.L = L; pane.W = W; pane.T = T; pane.H = Hh; if (W < 40) return;
    var X = pane.X = function (d) { return L + (d - V.a) / (V.b - V.a) * W; };
    function Y(a, v) { var q = (a.f(v) - a.a) / (a.b - a.a); return T + (a.inv ? q : 1 - q) * Hh; } pane.Y = Y;
    if (S.rec && REC && !S.lined) { x.fillStyle = INK.rec; REC.forEach(function (r) { var a = Math.max(L, X(r[0])), b = Math.min(L + W, X(r[1])); if (b > a) x.fillRect(a, T, b - a, Hh); }); }
    /* grid: the first axis only, so that two scales never make a net */
    var main = RT[0] || LT[0]; x.lineWidth = 1;
    if (main) main.t.forEach(function (v) { var y = Math.round(Y(main, v)) + 0.5; if (y < T || y > T + Hh) return; x.strokeStyle = v === 0 && /pc|yy|sd|r/.test(main.unit) ? INK.zero : INK.grid; x.beginPath(); x.moveTo(L, y); x.lineTo(L + W, y); x.stroke(); });
    var dt = S.lined ? lineTicks(W) : C.dateTicks(V.a, V.b, Math.max(2, Math.floor(W / (small ? 64 : 92)))); x.textAlign = 'center'; x.textBaseline = 'alphabetic';
    dt.forEach(function (t) { var q = Math.round(X(t[0])) + 0.5; x.strokeStyle = S.lined && t[0] === 0 ? INK.zero : INK.grid; x.beginPath(); x.moveTo(q, T); x.lineTo(q, T + Hh); x.stroke(); if (pane.dates && q > L + 14 && q < L + W - 6) { x.fillStyle = INK.text; x.fillText(t[1], q, h - 7); } });
    /* the lines */
    x.save(); x.beginPath(); x.rect(L, T - 2, W, Hh + 4); x.clip();
    ax.forEach(function (a) { a.vs.forEach(function (v) { if (v.bars) bars(x, v, a, X, Y, W); else path(x, v, a, X, Y); }); }); x.restore();
    /* numbers beside the graph, and each line's newest value in its own color */
    var side = function (list, right) { var at = right ? L + W : L; list.forEach(function (a) { var x0 = right ? at : at - a.w, tags = []; x.textBaseline = 'middle'; x.textAlign = 'left';
      a.vs.forEach(function (v) { var z = C.at(v.p, V.b, 1e9); if (z && z[0] >= V.a) tags.push({ y: Math.max(T + 8, Math.min(T + Hh - 8, Y(a, z[1]))), v: z[1], c: v.color }); }); tags.sort(function (p, q) { return p.y - q.y; }); for (i = 1; i < tags.length; i++) if (tags[i].y - tags[i - 1].y < 17) tags[i].y = tags[i - 1].y + 17; for (i = tags.length - 1; i >= 0; i--) { var m = T + Hh - 8 - 17 * (tags.length - 1 - i); if (tags[i].y > m) tags[i].y = m; }
      x.fillStyle = INK.text; a.t.forEach(function (v) { var y = Y(a, v); if (y < T + 4 || y > T + Hh - 2 || tags.some(function (t) { return Math.abs(t.y - y) < 14; })) return; x.fillText(C.fmt(v, a.unit), x0 + 6, y); });
      tags.forEach(function (t) { x.fillStyle = t.c; x.beginPath(); if (x.roundRect) x.roundRect(x0 + 1, t.y - 8, a.w - 3, 16, 3); else x.rect(x0 + 1, t.y - 8, a.w - 3, 16); x.fill(); x.fillStyle = '#000'; x.font = '700 ' + FONT; x.fillText(C.fmt(t.v, a.unit), x0 + 6, t.y + 0.5); x.font = FONT; });
      at += right ? a.w : -a.w; }); };
    side(RT, true); side(LT, false);
    cross(pane);
  }
  function drawAll() { var on = PANES.filter(function (q) { return q.vs.length; }); on.forEach(function (q) { draw(q); }); if (S.layout === 'stack' && on.length > 1) { var m = Math.max.apply(null, on.map(function (q) { return q.need || 0; })); on.forEach(function (q) { if (q.need < m) draw(q, m); }); } }
  function lineTicks(W) { var yr = V.b / 365.25, st = yr > 12 ? 24 : yr > 5 ? 12 : yr > 2 ? 6 : yr > 0.9 ? 3 : 1, out = []; if (W < 560) st *= 2; for (var m = -Math.floor(-V.a / 30.44 / st) * st; m * 30.4375 <= V.b; m += st) out.push([m * 30.4375, m === 0 ? 'start' : (m > 0 ? '+' : '−') + (Math.abs(m) % 12 ? Math.abs(m) + 'M' : Math.abs(m) / 12 + 'Y')]); return out; }
  var HOLE = { D: 24, W: 30, M: 75, Q: 200, Y: 800 };
  function path(x, v, a, X, Y) {
    var p = v.p, i = Math.max(0, C.lowIndex(p, V.a) - 1), n = Math.min(p.length - 1, C.lowIndex(p, V.b)), hole = v.l.hole || HOLE[v.l.freq], last = null, c = null, go = false;
    x.strokeStyle = v.color; x.lineWidth = 1.9; x.lineJoin = x.lineCap = 'round'; x.beginPath();
    function put(a1, b1) { if (go) x.lineTo(a1, b1); else { x.moveTo(a1, b1); go = true; } }
    function flush() { if (!c) return; put(c.x, c.a); if (c.hi !== c.lo) { if (c.ih < c.il) { put(c.x, c.hi); put(c.x, c.lo); } else { put(c.x, c.lo); put(c.x, c.hi); } } put(c.x, c.z); c = null; }
    for (; i <= n; i++) {
      if (a.log && !isFinite(a.f(p[i][1]))) continue;
      var q = X(p[i][0]), y = Y(a, p[i][1]), k = Math.round(q * 2) / 2; if (last != null && p[i][0] - last > hole) { flush(); go = false; } last = p[i][0];
      if (c && c.x === k) { if (y < c.hi) { c.hi = y; c.ih = i; } if (y > c.lo) { c.lo = y; c.il = i; } c.z = y; } else { flush(); c = { x: k, a: y, z: y, hi: y, lo: y, ih: i, il: i }; }
    }
    flush(); x.stroke();
  }
  function bars(x, v, a, X, Y, W) {
    var p = v.p, g = { Q: 91, Y: 365, M: 30, W: 7, D: 1 }[v.l.freq], w = Math.max(1.5, Math.min(34, g / (V.b - V.a) * W - Math.max(1, Math.min(4, W / 200)))), z = Y(a, 0); x.fillStyle = v.color;
    C.window(p, V.a - g, V.b + g).forEach(function (q) { var l = X(q[0] - g / 2) - w / 2, y = Y(a, q[1]); x.beginPath(); if (x.roundRect && w > 5) x.roundRect(l, Math.min(y, z), w, Math.max(1, Math.abs(z - y)), q[1] >= 0 ? [3, 3, 0, 0] : [0, 0, 3, 3]); else x.rect(l, Math.min(y, z), w, Math.max(1, Math.abs(z - y))); x.fill(); });
  }
  function dayText(d, f) { if (!S.lined) return C.sayDay(d, f || 'D'); var n = Math.round(d), m = Math.abs(n) / 30.4375; return n === 0 ? 'The start' : (m < 2 ? Math.abs(n) + ' days' : m < 24 ? Math.round(m) + ' months' : (m / 12).toFixed(1) + ' years') + (n > 0 ? ' after the start' : ' before the start'); }
  function valueAt(v, d) { return C.at(v.p, d, v.bars ? 100 : C.SLACK[v.l.freq]); }
  function cross(pane) {
    var w = pane.box.clientWidth, x = canvas(pane.ov, w, pane.h); if (H == null || !pane.X) return; var q = Math.round(pane.X(H)) + 0.5; if (q < pane.L || q > pane.L + pane.W) return;
    x.strokeStyle = INK.cross; x.lineWidth = 1; x.setLineDash([3, 3]); x.beginPath(); x.moveTo(q, pane.T); x.lineTo(q, pane.T + pane.H); x.stroke(); x.setLineDash([]);
    if (pane.dates) { var t = S.lined ? (H >= 0 ? '+' : '−') + Math.abs(Math.round(H)) + 'd' : C.sayDay(H, 'D'), tw = x.measureText(t).width + 12, l = Math.max(0, Math.min(w - tw, q - tw / 2)); x.fillStyle = '#2b3240'; x.fillRect(l, pane.h - 20, tw, 17); x.fillStyle = '#fff'; x.textAlign = 'left'; x.textBaseline = 'middle'; x.fillText(t, l + 6, pane.h - 11); }
  }
  function hover(pane, ev) {
    var r = pane.box.getBoundingClientRect(), d = V.a + (ev.clientX - r.left - pane.L) / pane.W * (V.b - V.a), best = null;
    if (ev.clientX - r.left < pane.L - 2 || ev.clientX - r.left > pane.L + pane.W + 2) return leave();
    PANES.forEach(function (q) { q.vs.forEach(function (v) { [C.at(v.p, d, 1e9), v.p[C.lowIndex(v.p, d)]].forEach(function (z) { if (z && z[0] >= V.a && z[0] <= V.b && (best == null || Math.abs(z[0] - d) < Math.abs(best - d))) best = z[0]; }); }); });
    H = best; PANES.forEach(cross); heads(); if (S.layout === 'one' && H != null) tip(pane, ev); else $('cg-tip').hidden = true;
  }
  function leave() { if (H == null) return; H = null; PANES.forEach(cross); heads(); $('cg-tip').hidden = true; }
  function heads() { PANES.forEach(function (q) { if (!q.val) return; var v = q.vs[0], z = H == null ? v.p[v.p.length - 1] : valueAt(v, H); q.val.textContent = z ? C.fmt(z[1], v.unit) : '–'; q.when.textContent = z ? (S.lined ? dayText(z[0]) : C.sayDay(z[0], v.l.freq === 'M' ? 'M' : 'D')) : 'no figure yet'; }); }
  function tip(pane, ev) {
    var t = $('cg-tip'); t.textContent = ''; t.appendChild(el('div', { class: 'd', text: dayText(H) }));
    pane.vs.forEach(function (v) { var z = valueAt(v, H), own = z && v.as !== 'v' ? C.at(v.l.p, z[0], 1) : null; t.appendChild(el('p', {}, [el('i', { style: 'background:' + v.color }), el('b', { text: z ? C.fmt(z[1], v.unit) : '–' }), el('span', { text: name(v.g) + (own ? '  ' + C.fmt(own[1], v.l.unit) : '') + (S.lined && z ? '  ' + C.sayDay(z[0] + start(v.g), 'D') : z && H - z[0] > 6 && !v.bars ? '  (' + C.sayDay(z[0], v.l.freq) + ')' : '') })])); });
    t.hidden = false; var b = t.getBoundingClientRect(), l = ev.clientX + 18; if (l + b.width > innerWidth - 6) l = ev.clientX - b.width - 18; t.style.left = Math.max(4, l) + 'px'; t.style.top = Math.max(4, Math.min(innerHeight - b.height - 6, ev.clientY - b.height - 14 < 4 ? ev.clientY + 20 : ev.clientY - b.height - 14)) + 'px';
  }
  var raf = 0; function soon() { if (!raf) raf = requestAnimationFrame(function () { raf = 0; refresh(); }); }
  function refresh() { var v = views(); PANES.forEach(function (q) { q.vs = q.only == null ? v : v.filter(function (x) { return x.g._i === q.only; }); }); drawAll(); heads(); }
  function bounds() { var l = live().map(function (g) { return line(g).p; }); return [Math.min.apply(null, l.map(function (p) { return p[0][0]; })), Math.max.apply(null, l.map(function (p) { return p[p.length - 1][0]; }))]; }
  function zoom(k, at) { var b = bounds(), n = (V.b - V.a) * k; n = Math.max(10, Math.min((b[1] - b[0]) * 1.1 + 10, n)); if (at == null) at = V.b; var f = (at - V.a) / (V.b - V.a); V.a = at - f * n; V.b = V.a + n; clamp(b); moved(); }
  function clamp(b) { var n = V.b - V.a; if (V.b > b[1] + n * 0.3) { V.b = b[1] + n * 0.3; V.a = V.b - n; } if (V.a < b[0] - n * 0.3) { V.a = b[0] - n * 0.3; V.b = V.a + n; } }
  var late = 0; function moved() { S.range = 'own'; if (!S.lined) { S.from = C.iso(Math.round(V.a)); S.to = C.iso(Math.round(V.b)); } soon(); clearTimeout(late); late = setTimeout(function () { controls(); tables(); address(); }, 260); }
  function touchy(pane) {
    var b = pane.box, pts = {}, drag = null, pinch = null;
    b.addEventListener('pointerdown', function (e) { pts[e.pointerId] = e; if (e.pointerType === 'mouse') { if (e.button) return; drag = { x: e.clientX, a: V.a, b: V.b, on: false }; b.setPointerCapture(e.pointerId); } else { var k = Object.keys(pts); if (k.length === 2) { var r = b.getBoundingClientRect(), m = (pts[k[0]].clientX + pts[k[1]].clientX) / 2 - r.left; pinch = { d: Math.abs(pts[k[0]].clientX - pts[k[1]].clientX) || 1, a: V.a, b: V.b, at: V.a + (m - pane.L) / pane.W * (V.b - V.a) }; } else hover(pane, e); } });
    b.addEventListener('pointermove', function (e) {
      if (pts[e.pointerId]) pts[e.pointerId] = e;
      if (pinch) { var k = Object.keys(pts); if (k.length < 2) return; var d = Math.abs(pts[k[0]].clientX - pts[k[1]].clientX) || 1; V.a = pinch.a; V.b = pinch.b; zoom(pinch.d / d, pinch.at); return; }
      if (drag && (drag.on || Math.abs(e.clientX - drag.x) > 4)) { drag.on = true; leave(); var n = (drag.x - e.clientX) / pane.W * (drag.b - drag.a); V.a = drag.a + n; V.b = drag.b + n; clamp(bounds()); moved(); return; }
      hover(pane, e);
    });
    var up = function (e) { delete pts[e.pointerId]; drag = null; if (Object.keys(pts).length < 2) pinch = null; if (e.pointerType !== 'mouse' && e.type === 'pointercancel') leave(); };
    b.addEventListener('pointerup', up); b.addEventListener('pointercancel', up); b.addEventListener('pointerleave', function (e) { if (e.pointerType === 'mouse') leave(); });
    b.addEventListener('dblclick', function () { S.range = '10y'; S.from = S.to = ''; fit(); refreshAll(); });
    b.addEventListener('wheel', function (e) { if (!e.ctrlKey && !e.metaKey && Math.abs(e.deltaX) <= Math.abs(e.deltaY)) return; e.preventDefault(); var r = b.getBoundingClientRect(), at = V.a + (e.clientX - r.left - pane.L) / pane.W * (V.b - V.a); if (e.ctrlKey || e.metaKey) zoom(Math.exp(e.deltaY * 0.004), at); else { var n = e.deltaX / pane.W * (V.b - V.a); V.a += n; V.b += n; clamp(bounds()); moved(); } }, { passive: false });
    b.tabIndex = 0; b.setAttribute('role', 'img'); b.addEventListener('keydown', function (e) { var n = (V.b - V.a) * 0.1; if (e.key === 'ArrowLeft') n = -n; else if (e.key === '+' || e.key === '=') return zoom(0.7); else if (e.key === '-') return zoom(1.4); else if (e.key !== 'ArrowRight') return; e.preventDefault(); V.a += n; V.b += n; clamp(bounds()); moved(); });
  }
  function build() {
    var host = $('cg-charts'), v = views(), many = S.layout !== 'one', need = !v.length; host.textContent = ''; host.className = S.layout; PANES = [];
    if (need) { var busy = S.g.some(function (g) { return BUSY[g.id]; }); host.appendChild(el('div', { class: 'pan dz' }, busy ? [el('div', { text: 'Reading the data…' })] : [el('div', { text: S.g.length ? 'None of these could be read.' : 'Put in the first graph. Anything JustHodl holds works: a stock, a fund, gold, a coin, inflation, a company’s sales.' }), el('button', { class: 'b pri', type: 'button', text: '+ Add a graph', on: { click: finder } })])); return; }
    var hi = panel ? Math.max(260, innerHeight - 190) : Math.max(300, Math.min(760, innerHeight - (innerWidth < 760 ? 330 : 275)));
    (many ? v : [null]).forEach(function (one, n, all) {
      var h = S.layout === 'one' ? hi : S.layout === 'side' ? (innerWidth < 760 ? 220 : all.length > 3 ? 300 : 380) : Math.max(170, Math.min(340, Math.round(hi / Math.min(3, all.length)))), box = el('div', { class: 'cv', style: 'height:' + h + 'px' }), cv = el('canvas'), ov = el('canvas'), q = { box: box, cv: cv, ov: ov, h: h, only: one ? one.g._i : null, vs: one ? [one] : v, dates: S.layout !== 'stack' || n === all.length - 1 || S.lined };
      box.appendChild(cv); box.appendChild(ov); box.setAttribute('aria-label', q.vs.map(function (x) { return name(x.g); }).join(', ')); var wrap = el('div', { class: 'pan' });
      if (one) { q.val = el('span', { class: 'v' }); q.when = el('span', { class: 'u' }); var how = extra(one.g) || (one.as === 'v' ? unitSay(one.l.unit) : ''); wrap.appendChild(el('div', { class: 'ph' }, [el('i', { style: 'background:' + one.color }), el('b', { text: name(one.g) }), how ? el('span', { class: 'u', text: how }) : null, q.val, q.when])); }
      wrap.appendChild(box); host.appendChild(wrap); PANES.push(q); touchy(q);
    });
    drawAll(); heads();
  }
  function unitSay(u) { return u === '$' || u === '$/sh' || u === 'x' || u === 'sh' || u === 'score' || C.pointsUnit(u) ? '' : String(u || '').slice(0, 34); }

  /* ---------- the controls ---------- */
  var ICON = { one: '<svg viewBox="0 0 17 14" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M1 11l4-5 4 3 7-8M1 6l5 5 4-6 6 5"/></svg>', stack: '<svg viewBox="0 0 17 14" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M1 5l4-3 4 2 7-3M1 12l5-2 4 2 6-4M0 7h17" /></svg>', side: '<svg viewBox="0 0 17 14" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M8.5 0v14M1 11l3-6 2 2M11 4l2 5 3-6"/></svg>' };
  function seg(list, cur, pick, label) { var s = el('div', { class: 'seg', role: 'group', 'aria-label': label }); list.forEach(function (x) { var b = el('button', { type: 'button', class: x[0] === cur ? 'on' : '', 'aria-pressed': x[0] === cur, title: x[2] || null, 'data-k': x[0], on: { click: function () { pick(x[0]); } } }); if (ICON[x[0]] && label === 'Layout') b.innerHTML = ICON[x[0]]; b.appendChild(document.createTextNode(x[1])); s.appendChild(b); }); return s; }
  function controls() {
    var c = $('cg-ctl'), keepLeft = c.scrollLeft; c.textContent = ''; if (S.mode === 'curve') return curveControls(c);
    c.appendChild(seg([['one', 'One chart', 'All on one chart'], ['stack', 'Stacked', 'One under the other, same dates'], ['side', 'Side', 'Side by side, same dates']], S.layout, function (k) { S.layout = k; refreshAll(); }, 'Layout'));
    c.appendChild(seg([['pc', '% change', 'Every line starts at 0% where the chart begins'], ['own', 'Own scale', 'Each line keeps its own numbers and its own axis'], ['same', 'Same scale', 'One axis for all'], ['yy', 'Year change', 'Each figure against the same day a year before'], ['z', 'Unusual', 'How far from its own 5-year average, in usual swings']], S.scale, function (k) { S.scale = k; S.g.forEach(function (g) { delete g.as; }); if (S.range !== 'own') fit(); refreshAll(); }, 'Scale'));
    c.appendChild(seg((S.lined ? RANGES.slice(0, 5) : RANGES).map(function (r) { return [r[0], r[1]]; }), S.range, function (k) { S.range = k; S.from = S.to = ''; fit(); refreshAll(); }, 'Time'));
    c.appendChild(seg([['in', '+', 'Closer'], ['out', '−', 'Further away']], '', function (k) { zoom(k === 'in' ? 0.6 : 1.7); }, 'Zoom'));
    if (!S.lined) c.appendChild(el('button', { type: 'button', class: 'b' + (S.from && S.range !== 'own' ? ' on' : ''), text: 'Dates', on: { click: dates } }));
    c.appendChild(tog('Line up starts', S.lined, 'Give each graph its own first day and lay them over each other: now against 2007', function () { S.lined = !S.lined; if (S.lined) { var b = live()[0]; S.g.forEach(function (g) { if (!g.s && D[g.id]) { var z = C.at(D[g.id].p, Math.round(V.a), 1e9) || D[g.id].p[0]; g.s = C.iso(z[0]); } }); if (months() === 0 || S.range === 'own') S.range = '3y'; } else if (S.range === 'own') S.range = '10y'; S.from = S.to = ''; fit(); refreshAll(); }));
    c.appendChild(tog('Log', S.log, 'Equal percent moves look equally tall', function () { S.log = !S.log; refreshAll(); }));
    if (!S.lined) c.appendChild(tog('Recessions', S.rec, 'Grey where the US was in recession (NBER)', function () { S.rec = !S.rec; refreshAll(); }));
    c.scrollLeft = keepLeft;
  }
  function tog(t, on, title, f) { return el('button', { type: 'button', class: 'b' + (on ? ' on' : ''), 'aria-pressed': !!on, title: title, text: t, on: { click: f } }); }
  function chips() {
    var h = $('cg-chips'); h.textContent = ''; if (S.mode === 'curve') return curveChips(h);
    S.g.forEach(function (g, i) {
      g._i = i; var d = D[g.id], last = d && d.p[d.p.length - 1], sub = FAIL[g.id] ? FAIL[g.id] : d ? C.fmt(last[1], d.unit) : 'reading…', e = extra(g);
      h.appendChild(el('div', { class: 'chip' + (g.off ? ' off' : '') + (FAIL[g.id] ? ' bad' : '') }, [el('button', { type: 'button', title: 'Change how this graph is shown', on: { click: function (ev) { menu(g, ev.currentTarget); } } }, [el('i', { style: 'background:' + color(g) }), el('b', { text: name(g) }), e ? el('em', { text: e }) : null, el('span', { text: sub })]), el('button', { type: 'button', class: 'x', 'aria-label': 'Remove ' + name(g), text: '×', on: { click: function () { if (FAIL[g.id]) delete FAIL[g.id]; S.g.splice(i, 1); changed(); } } })]));
    });
    if (S.g.length < MOST) h.appendChild(el('button', { type: 'button', class: 'b pri', id: 'cg-add', text: S.g.length ? '+ Add' : '+ Add a graph', on: { click: finder } }));
  }
  /* a small window at a button */
  var POP = null; function shut() { if (POP) { POP.remove(); POP = null; } $('cg-back').hidden = true; document.removeEventListener('pointerdown', away, true); }
  function away(e) { if (POP && !POP.contains(e.target)) shut(); }
  function pop(at, kids, cls) { shut(); POP = el('div', { class: 'pop ' + (cls || ''), role: 'dialog' }, kids); document.body.appendChild(POP); if (at) { var r = at.getBoundingClientRect(), b = POP.getBoundingClientRect(); POP.style.left = Math.max(8, Math.min(innerWidth - b.width - 8, r.left)) + 'px'; POP.style.top = (r.bottom + 6 + b.height > innerHeight ? Math.max(8, innerHeight - b.height - 8) : r.bottom + 6) + 'px'; } setTimeout(function () { document.addEventListener('pointerdown', away, true); }, 0); return POP; }
  document.addEventListener('keydown', function (e) { if (e.key === 'Escape') shut(); });
  function menu(g, at) {
    function again() { changed(); var c = $('cg-chips').children[S.g.indexOf(g)]; if (c) menu(g, c.firstChild); }
    var k = [el('h3', { text: name(g) })], q = kind(g.id) === 'co' ? rest(g.id).split(':') : null, m = q && C.metric(q[1]), long = NM[g.id];
    if (long && long !== name(g)) k.push(el('div', { class: 'mut', style: 'max-width:420px;line-height:1.5', text: long }));
    if (D[g.id]) { var p = D[g.id].p; k.push(el('div', { class: 'mut', style: 'margin-top:4px', text: 'From ' + C.sayDay(p[0][0], 'D') + ' to ' + C.sayDay(p[p.length - 1][0], 'D') + (D[g.id].src ? ' · ' + D[g.id].src : '') })); }
    if (q) { k.push(el('label', { text: 'Which number' })); var s = el('select', { class: 'in', on: { change: function () { g.id = 'co:' + q[0] + ':' + s.value + ':' + (q[2] || 't'); again(); } } }); C.COMPANY.forEach(function (x) { s.appendChild(el('option', { value: x[0], text: x[1], selected: x[0] === q[1] })); }); k.push(s); if (m && m[3] !== 'd' && m[3] !== 's') { k.push(el('label', { text: 'Counted over' })); k.push(seg([['q', 'Quarter'], ['t', 'Last 12 months'], ['y', 'Fiscal year']], q[2] || 't', function (v) { g.id = 'co:' + q[0] + ':' + q[1] + ':' + v; again(); }, 'Period')); } }
    if (S.lined) { k.push(el('label', { text: 'Its own first day' })); var i = el('input', { type: 'date', class: 'in', value: g.s || '', on: { change: function () { if (i.value) { g.s = i.value; again(); } } } }); k.push(i); }
    k.push(el('label', { text: 'Show it as' })); k.push(seg(C.AS, g.as || '', function (v) { if (v) g.as = v; else delete g.as; again(); }, 'As'));
    if (!S.lined) { k.push(el('label', { text: 'Move it in time (does it come first?)' })); k.push(seg([[-12, '12M earlier'], [-6, '6M'], [-3, '3M'], [0, 'No'], [3, '3M'], [6, '6M'], [12, '12M later']], g.sh || 0, function (v) { g.sh = v; if (S.range !== 'own') fit(); again(); }, 'Shift')); }
    k.push(el('label', { text: 'Color' })); var w = el('div', { class: 'sw' }); COLORS.forEach(function (c, n) { w.appendChild(el('button', { type: 'button', class: (g.c || 0) === n ? 'on' : '', style: 'background:' + c, 'aria-label': 'Color ' + (n + 1), on: { click: function () { var o = S.g.filter(function (x) { return x !== g && (x.c || 0) === n; })[0]; if (o) o.c = g.c || 0; g.c = n; again(); } } })); }); k.push(w);
    k.push(el('div', { class: 'cg-row', style: 'margin-top:12px' }, [tog('Upside down', g.inv, 'Turn its axis over, to compare with something that moves the other way', function () { g.inv = !g.inv; again(); }), tog(g.off ? 'Show' : 'Hide', false, '', function () { g.off = !g.off; again(); }), el('button', { type: 'button', class: 'b', text: 'Same again', title: 'Add it a second time, to show it another way', on: { click: function () { if (S.g.length < MOST) { var n = {}; for (var z in g) if (z[0] !== '_') n[z] = g[z]; n.c = free(); S.g.push(n); shut(); changed(); } } } }), kind(g.id) === 'px' || kind(g.id) === 'sr' ? el('a', { class: 'b', style: 'text-decoration:none', href: '/chart.html?s=' + encodeURIComponent(rest(g.id)), text: 'Full chart' }) : null]));
    pop(at, k);
  }
  function dates(ev) {
    var a = el('input', { type: 'date', class: 'in', value: C.iso(Math.round(V.a)) }), b = el('input', { type: 'date', class: 'in', value: C.iso(Math.min(today, Math.round(V.b))) });
    pop(ev.currentTarget, [el('h3', { text: 'From and to' }), el('div', { class: 'cg-row' }, [a, b, el('button', { class: 'b pri', type: 'button', text: 'Show', on: { click: function () { if (a.value && b.value && a.value < b.value) { S.from = a.value; S.to = b.value; S.range = 'dates'; shut(); fit(); refreshAll(); } } } })]), el('label', { text: 'Or jump to' }), el('div', { class: 'cg-row' }, [['Dot-com bust', '1999-06-01', '2003-06-30'], ['2008 crisis', '2007-06-01', '2009-12-31'], ['Covid', '2020-01-02', '2020-12-31'], ['2022 rate rises', '2021-11-01', '2023-06-30']].map(function (x) { return el('button', { class: 'b', type: 'button', text: x[0], on: { click: function () { S.from = x[1]; S.to = x[2]; S.range = 'dates'; shut(); fit(); refreshAll(); } } }); }))]);
  }

  /* ---------- finding a graph ---------- */
  var CATS = [['', 'All'], ['co', 'Company numbers'], ['jh', 'JustHodl indicators'], ['s', 'Stocks'], ['f', 'Funds'], ['i', 'Indexes'], ['e', 'Economy'], ['b', 'Bonds'], ['c', 'Crypto'], ['u', 'Futures'], ['x', 'Currencies']], KH = null;
  var WORDS = { revenue: 'revenue', sales: 'revenue', turnover: 'revenue', earnings: 'net_income', profit: 'net_income', income: 'net_income', eps: 'eps', margin: 'net_margin', cash: 'cash', debt: 'total_debt', pe: 'pe', 'p/e': 'pe', ps: 'ps', 'p/s': 'ps', fcf: 'fcf', capex: 'capex', buybacks: 'buybacks', buyback: 'buybacks', dividends: 'dividends_paid', shares: 'shares', valuation: 'pe', mcap: 'mcap', inventory: 'inventory', roe: 'roe' };
  function put(id, nm) { if (!id || S.g.length >= MOST) return; if (nm && !NAMES[rest(id)]) NM[id] = nm; var g = { id: id, c: free() }; if (S.lined) { var d = C.iso(C.addMonths(today, -12)); g.s = S.g[0] && S.g[0].s || d; } S.g.push(g); S.mode = 'time'; shut(); changed(); }
  function finder() {
    var cat = '', run = 0, q = el('input', { id: 'cg-q', class: 'in', type: 'search', placeholder: 'Apple, gold, inflation, NVDA sales, 10-year yield…', autocomplete: 'off', spellcheck: 'false', 'aria-label': 'Find a graph to add' }), cats = el('div', { id: 'cg-cats' }), hits = el('div', { id: 'cg-hits' }), box;
    function row(id, sym, nm, src, more) { return el('div', { class: 'hit', 'data-id': id }, [el('button', { type: 'button', on: { click: function () { put(id, nm); } } }, [el('b', { text: sym }), el('span', { text: nm || '' }), src ? el('small', { text: src }) : null]), more ? el('button', { type: 'button', class: 'b more', text: 'Its numbers', title: 'Sales, profit, margins, price to earnings…', on: { click: function () { cat = 'co'; q.value = more; tabs(); go(); } } }) : null]); }
    function head(t) { return el('div', { class: 'grp', text: t }); }
    function tabs() { cats.textContent = ''; CATS.forEach(function (c) { cats.appendChild(el('button', { type: 'button', class: 'b' + (c[0] === cat ? ' on' : ''), text: c[1], on: { click: function () { cat = c[0]; tabs(); go(); q.focus(); } } })); }); }
    function numbers(t, only) { return C.COMPANY.filter(function (m) { return !only || m[0] === only; }).map(function (m) { return row('co:' + t + ':' + m[0] + ':' + (m[3] === 'f' ? 'q' : 't'), t, m[1], m[3] === 'd' ? 'every day' : m[3] === 's' ? 'quarter ends' : 'each quarter'); }); }
    function go() {
      var me = ++run, s = q.value.trim(), low = s.toLowerCase(), ws = low.split(/\s+/), out = [];
      if (cat === 'jh') { (KH || (KH = json('/data/khalid-indicators.json', 1).then(function (d) { return d.items || []; }, function () { KH = null; return []; }))).then(function (k) { if (me !== run) return; var all = OWN.map(function (o) { return ['jh:' + o[0], o[1], 'S&P 500 box']; }).concat(k.map(function (i) { NAMES[i.id] = NAMES[i.id] || i.name; return ['kh:' + i.id, i.name, i.kind === 'danger' ? 'Khalid, danger' : 'Khalid, chance']; })).filter(function (x) { return !low || x[1].toLowerCase().indexOf(low) >= 0; }); show(all.map(function (x) { return row(x[0], x[1], '', x[2]); })); }); return; }
      if (cat === 'co') { var t = s.toUpperCase().split(/\s+/)[0]; if (/^[A-Z]{1,5}([.\-][A-Z])?$/.test(t) && !WORDS[t.toLowerCase()]) return show([head(t + ', from its own filings with the SEC')].concat(numbers(t.replace('.', '-')))); return show([head('Type a US ticker, or pick one')].concat([el('div', { class: 'grid' }, ['NVDA', 'AAPL', 'MSFT', 'GOOGL', 'AMZN', 'META', 'AVGO', 'TSLA', 'JPM', 'LLY', 'WMT', 'MSTR'].map(function (x) { return el('button', { type: 'button', class: 'b', text: x, on: { click: function () { q.value = x; go(); } } }); }))])); }
      var w = ws.filter(function (x) { return WORDS[x]; })[0], tk = w && s.split(/\s+/).filter(function (x) { return !WORDS[x.toLowerCase()] && /^[A-Za-z]{1,5}$/.test(x); })[0]; if (tk) out = [head('Company numbers')].concat(numbers(tk.toUpperCase(), WORDS[w]));
      if (!s && !cat) { var rec = []; try { rec = JSON.parse(localStorage.getItem('jh-compare-recent') || '[]'); } catch (e) {} if (rec.length) out = out.concat([head('Lately')], rec.slice(0, 6).map(function (x) { if (x[1]) NM[x[0]] = NM[x[0]] || x[1]; return row(x[0], name({ id: x[0] }), NM[x[0]] || ''); })); return show(out.concat([head('Often compared')], ['^GSPC', 'GC=F', 'BTC-USD', '^TNX', 'DX-Y.NYB', '^VIX', 'CL=F', '^NDX'].map(function (x) { return row(P(x), NAMES[x], ''); }), ['WALCL', 'UNRATE', 'CPIAUCSL', 'BAMLH0A3HYC', 'T10Y2Y', 'DFII10'].map(function (x) { return row(F(x), NAMES['FRED:' + x], ''); }))); }
      if (!out.length) hits.style.opacity = 0.55;
      setTimeout(function () { if (me !== run) return; var L = window.JHSearchLib; if (!L) return show(out.concat([row(idOf(s), s, 'Open this name')])); Promise.all([s ? L.search(s, { cat: cat || undefined, limit: 40 }).then(function (r) { return r.rows; }) : L.popular(cat, 40), named()]).then(function (got) { var rows = got[0]; if (me !== run) return; var have = {}; rows.filter(function (r) { return r.cat !== 'd'; }).forEach(function (r) { var id = idOf(r.id); if (have[id]) return; have[id] = 1; out.push(row(id, r.sym || r.id, r.name, r.src, r.cat === 's' && /^px:[A-Z]{1,5}(-[A-Z])?$/.test(id) ? rest(id) : null)); }); if (/^[A-Za-z]{1,5}([.\-][A-Za-z])?$/.test(s) && !have[idOf(s)] && !cat) out.unshift(row(idOf(s), s.toUpperCase(), 'Open this ticker')); show(out.length ? out : [head('Nothing under that name. Try the company or the series by another word.')]); }, function () { if (me === run) show(out.concat([head('The search is not answering right now.'), row(idOf(s), s, 'Open this name')])); }); }, s ? 130 : 0);
    }
    function show(l) { hits.style.opacity = 1; hits.textContent = ''; l.forEach(function (x) { hits.appendChild(x); }); hits.scrollTop = 0; mark(0); }
    function mark(n) { var l = hits.querySelectorAll('.hit'); l.forEach(function (x, i) { x.classList.toggle('at', i === n); }); if (l[n]) l[n].scrollIntoView({ block: 'nearest' }); box._at = n; }
    q.addEventListener('input', go); q.addEventListener('keydown', function (e) { var l = hits.querySelectorAll('.hit'); if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); mark(Math.max(0, Math.min(l.length - 1, (box._at || 0) + (e.key === 'ArrowDown' ? 1 : -1)))); } else if (e.key === 'Enter' && l[box._at || 0]) { e.preventDefault(); l[box._at || 0].firstChild.click(); } });
    box = pop(null, [el('div', { class: 'top' }, [q, cats]), hits]); box.id = 'cg-find'; $('cg-back').hidden = false; tabs(); go(); setTimeout(function () { q.focus(); }, 30);
  }

  /* ---------- the figures and how they move together ---------- */
  function cell(t, sub, cls) { return el('td', { class: cls || null }, [t, sub ? el('small', { text: sub }) : null]); }
  function sign(v) { return v > 0 ? 'up' : v < 0 ? 'dn' : ''; }
  function chg(v, k) { return v == null ? '–' : C.fmt(v, k === '%' ? 'yy%' : 'yypts') + (k === 'pts' ? ' pts' : ''); }
  function tables() {
    if (S.mode === 'curve') return; var t = $('cg-fig'), l = live(), rows = [], sp = P('^GSPC'), a = Math.ceil(V.a), b = Math.floor(V.b), has = l.some(function (g) { return g.id === sp && !g.s; }); t.textContent = ''; $('s-figures').hidden = !l.length;
    if (!l.length) { $('s-together').hidden = true; return; }
    if (!S.lined && !has) { if (D[sp]) rows.push(['ref', 'S&P 500 (to compare with)', null, { p: D[sp].p, unit: '', freq: 'D' }, 0]); else want(sp); }
    var order = l.slice().sort(function (x, y) { return (y.id === sp) - (x.id === sp); }); order.forEach(function (g) { rows.push([g.id === sp && !S.lined ? 'ref' : '', name(g) + (extra(g) ? ', ' + extra(g) : ''), color(g), line(g), start(g)]); });
    t.appendChild(el('thead', {}, [el('tr', {}, ['Graph', 'Newest', S.lined ? 'Since its start' : 'Change on screen', 'A year, on average', 'Change on a year', 'Lowest', 'Highest', 'Higher than'].map(function (h, i) { return el('th', { class: i ? null : 'n', text: h }); }))]));
    var body = el('tbody'); rows.forEach(function (r) { var f = C.figures(r[3], S.lined ? 0 : a, b), u = r[3].unit, fr = r[3].freq, say = function (x) { return C.sayDay(x[0] + r[4], fr === 'M' ? 'M' : 'D'); }; body.appendChild(el('tr', { class: r[0] || null }, [el('th', { class: 'n', title: r[1] }, [r[2] ? el('i', { style: 'background:' + r[2] }) : null, r[1]])].concat(f ? [cell(C.fmt(f.last[1], u), say(f.last)), cell(chg(f.change, f.kind), 'since ' + say(f.first), sign(f.change)), cell(f.yearly == null ? '–' : C.fmt(f.yearly, 'yy%'), null, sign(f.yearly)), cell(chg(f.year, f.yearKind), null, sign(f.year)), cell(C.fmt(f.low[1], u), say(f.low)), cell(C.fmt(f.high[1], u), say(f.high)), cell(f.rank == null ? '–' : f.rank + '% of the time')] : [el('td', { colspan: 7, class: 'mut', text: 'No figure in these years' })]))); }); t.appendChild(body);
    $('cg-fig-sub').textContent = S.lined ? 'from each graph’s own first day' : C.sayDay(a, 'D') + ' to ' + C.sayDay(Math.min(b, today), 'D'); pair(l, a, b);
  }
  var STEP = { W: ['weekly', 'week'], M: ['monthly', 'month'], Q: ['quarterly', 'quarter'], Y: ['yearly', 'year'] };
  function how(r) { var a = Math.abs(r), w = a < 0.2 ? 'hardly move together' : a < 0.5 ? 'move together a little' : a < 0.8 ? 'move closely together' : 'move almost as one'; return r < -0.2 ? w.replace('together', 'in opposite directions').replace('a little', 'a little, in opposite directions').replace('in opposite directions a little, in opposite directions', 'a little in opposite directions').replace('closely in opposite directions', 'strongly in opposite directions').replace('almost as one', 'almost exactly against each other') : w; }
  function pair(l, a, b) {
    var sec = $('s-together'), say = $('cg-say'), bar = $('cg-pair'), host = $('cg-pairs'); sec.hidden = l.length < 2 || S.lined; if (sec.hidden) return; say.textContent = ''; bar.textContent = ''; host.textContent = '';
    if (PAIR.a >= l.length) PAIR.a = 0; if (PAIR.b >= l.length || PAIR.b === PAIR.a) PAIR.b = PAIR.a ? 0 : 1;
    for (var i = 0; i < l.length; i++) for (var j = i + 1; j < l.length; j++) { var t = C.together(line(l[i]), line(l[j]), a, b); say.appendChild(el('p', { text: name(l[i]) + ' and ' + name(l[j]) + (t.r == null ? ' share too few figures in these years to say.' : ' ' + how(t.r) + ' (correlation ' + C.fmt(t.r, 'r') + ', ' + t.n + ' ' + STEP[t.by][0] + ' changes).') })); }
    var A = l[PAIR.a], B = l[PAIR.b], x = line(A), y = line(B);
    if (l.length > 2) [['a', PAIR.a], ['b', PAIR.b]].forEach(function (q) { var s = el('select', { class: 'in', 'aria-label': 'Pair', on: { change: function () { PAIR[q[0]] = +s.value; if (PAIR.a === PAIR.b) PAIR[q[0] === 'a' ? 'b' : 'a'] = (+s.value + 1) % l.length; tables(); } } }); l.forEach(function (g, n) { s.appendChild(el('option', { value: n, text: name(g), selected: n === q[1] })); }); bar.appendChild(s); });
    bar.appendChild(seg([['ratio', 'One divided by the other'], ['gap', 'One minus the other'], ['roll', 'Link over time'], ['lead', 'Which moves first']], PAIR.k, function (k) { PAIR.k = k; tables(); }, 'Together'));
    var note = $('cg-pair-note'), p, u, f = PAIR.k; note.textContent = '';
    if (f === 'lead') {
      var q = C.leadLag(x, y, a, b), st = STEP[q.by][1]; host.appendChild(lags(q, name(A), name(B), st));
      note.textContent = !q.best ? 'Too few shared figures in these years.' : q.clear ? (q.best[0] > 0 ? name(A) : name(B)) + ' tended to move ' + Math.abs(q.best[0]) + ' ' + st + (Math.abs(q.best[0]) === 1 ? '' : 's') + ' before ' + (q.best[0] > 0 ? name(B) : name(A)) + ' in these years (correlation ' + C.fmt(q.best[1], 'r') + '). What held in the past can stop.' : 'Neither clearly moves first: no step stands out from chance. The dashed lines show how tall a bar must be to count.'; return;
    }
    if (f === 'roll') { var r = C.rolling(x, y); p = r.p; u = 'r'; note.textContent = 'Correlation of the ' + STEP[r.by][0] + ' changes over a moving ' + { W: 'year', M: 'three years', Q: 'five years', Y: 'ten years' }[r.by] + '. +1 = always together, 0 = no link, −1 = always opposite.'; }
    else { p = C.against(x, y, f === 'gap' ? '-' : '/'); u = f === 'gap' && C.pointsUnit(x.unit) && C.pointsUnit(y.unit) ? 'yypts' : ''; note.textContent = f === 'gap' ? (x.unit !== y.unit ? 'These two are counted in different units, so the difference says little: the division is the better view. ' : '') + name(A) + ' minus ' + name(B) + '.' : 'Rising = ' + name(A) + ' grows faster than ' + name(B) + '.'; }
    if (!p || p.length < 2) { note.textContent = 'Too few shared figures for this view.'; return; }
    var box = el('div', { class: 'cv', style: 'height:230px' }), cv = el('canvas'), ov = el('canvas'), w = el('div', { class: 'pan' }, [el('div', { class: 'ph' }, [el('i', { style: 'background:#9aa3b5' }), el('b', { text: f === 'roll' ? 'Link between ' + name(A) + ' and ' + name(B) : name(A) + (f === 'gap' ? ' minus ' : ' divided by ') + name(B) }), el('span', { class: 'v' }), el('span', { class: 'u' })]), box]); box.appendChild(cv); box.appendChild(ov); host.appendChild(w);
    var fr = C.freqOf(p), v = { g: { _i: 'x', id: 'sr:x' }, l: { freq: fr, p: p, unit: u }, p: p, unit: u, as: 'v', asked: 'v', color: '#9aa3b5' }, q2 = { box: box, cv: cv, ov: ov, h: 230, vs: [v], dates: true, val: w.querySelector('.v'), when: w.querySelector('.ph .u:last-child'), own: 1 };
    LAST = q2; draw(q2); q2.val.textContent = C.fmt(p[p.length - 1][1], u); q2.when.textContent = C.sayDay(p[p.length - 1][0], fr === 'M' ? 'M' : 'D');
    box.addEventListener('pointermove', function (e) { var r = box.getBoundingClientRect(), d = V.a + (e.clientX - r.left - q2.L) / q2.W * (V.b - V.a), z = C.at(p, d, 1e9); if (!z || z[0] < V.a) return; var o = H; H = z[0]; cross(q2); H = o; q2.val.textContent = C.fmt(z[1], u); q2.when.textContent = C.sayDay(z[0], fr === 'M' ? 'M' : 'D'); }); box.addEventListener('pointerleave', function () { cross(q2); q2.val.textContent = C.fmt(p[p.length - 1][1], u); q2.when.textContent = C.sayDay(p[p.length - 1][0], fr === 'M' ? 'M' : 'D'); });
  }
  function lags(q, A, B, st) {
    var w = 1000, h = 200, n = q.rows.length, k = (w - 60) / n, s = '<svg viewBox="0 0 ' + w + ' ' + h + '" style="width:100%;height:auto;display:block;background:#0b0c0f;border:1px solid #1f232c;border-radius:10px" role="img"><g font-family="IBM Plex Mono,monospace" font-size="12" fill="#8a91a0">', Y = function (r) { return 88 - r * 76; };
    s += '<line x1="40" x2="980" y1="88" y2="88" stroke="#4a5160"/>'; if (q.bar && q.bar < 1) [q.bar, -q.bar].forEach(function (b) { s += '<line x1="40" x2="980" y1="' + Y(b) + '" y2="' + Y(b) + '" stroke="#79808f" stroke-dasharray="4 4"/>'; });
    q.rows.forEach(function (r, i) { if (r[1] == null) return; var x = 42 + i * k, y = Y(r[1]), best = q.best && r[0] === q.best[0]; s += '<rect x="' + x.toFixed(1) + '" y="' + Math.min(88, y).toFixed(1) + '" width="' + (k - 3).toFixed(1) + '" height="' + Math.max(1, Math.abs(y - 88)).toFixed(1) + '" rx="2" fill="' + (best ? '#338ced' : '#3b4658') + '"><title>' + (r[0] ? Math.abs(r[0]) + ' ' + st + 's ' + (r[0] > 0 ? 'later' : 'earlier') : 'same ' + st) + ': ' + C.fmt(r[1], 'r') + '</title></rect>'; if (r[0] % (n > 20 ? 6 : 2) === 0) s += '<text x="' + (x + k / 2 - 1).toFixed(1) + '" y="190" text-anchor="middle">' + (r[0] > 0 ? '+' : r[0] < 0 ? '−' : '') + Math.abs(r[0]) + '</text>'; });
    s += '<text x="6" y="16">+1</text><text x="6" y="92">0</text><text x="6" y="164">−1</text></g></svg>'; var d = el('div'); d.innerHTML = s; d.appendChild(el('div', { class: 'cg-row mut', style: 'justify-content:space-between;font-family:var(--mono);font-size:11.5px' }, [el('span', { text: '← ' + B + ' moves first' }), el('span', { text: st + 's apart' }), el('span', { text: A + ' moves first →' })])); return d;
  }

  /* ---------- words under the chart ---------- */
  function note() {
    var n = $('cg-note'), v = PANES[0] && PANES[0].vs.length ? views() : [], t = []; n.textContent = ''; if (!v.length || S.mode === 'curve') return;
    var odd = v.filter(function (x) { return x.asked === 'pc' && x.as === 'v'; }), lateOnes = S.lined || S.scale !== 'pc' ? [] : v.filter(function (x) { return x.as === 'pc' && x.base && x.base[0] - V.a > C.SLACK[x.l.freq] + 20; });
    if (S.lined) t.push('Every line starts on its own first day' + (S.scale === 'pc' ? ', at 0%' : '') + '. Press a name to change its day.');
    var pct = odd.filter(function (x) { return C.pointsUnit(x.unit); }); odd = odd.filter(function (x) { return pct.indexOf(x) < 0; });
    if (pct.length && v.length > pct.length) t.push(pct.map(function (x) { return name(x.g); }).join(' and ') + (pct.length > 1 ? ' are percentages' : ' is a percentage') + ' already: shown in ' + (pct.length > 1 ? 'their' : 'its') + ' own numbers, on the other scale.');
    if (odd.length) t.push(odd.map(function (x) { return name(x.g); }).join(' and ') + (odd.length > 1 ? ' go' : ' goes') + ' below zero, so a percent from the start means nothing there: shown in ' + (odd.length > 1 ? 'their' : 'its') + ' own numbers.');
    if (S.scale === 'yy' && v.some(function (x) { return x.unit === 'yypts'; }) && v.some(function (x) { return x.unit === 'yy%'; })) t.push('Rates and spreads change in points, prices and amounts in percent, each on its own axis.');
    if (S.scale === 'z') t.push('0 = its own average of the last five years; +2 or −2 = rare.');
    n.appendChild(document.createTextNode(t.join(' ')));
    if (lateOnes.length && v.length > 1) { var d = Math.max.apply(null, lateOnes.map(function (x) { return x.base[0]; })); n.appendChild(document.createTextNode(' ' + lateOnes.map(function (x) { return name(x.g) + ' starts on ' + C.sayDay(x.base[0], 'D'); }).join(', ') + '.')); n.appendChild(el('button', { type: 'button', class: 'b', text: 'Start them all that day', on: { click: function () { S.from = C.iso(d); S.to = C.iso(Math.min(today, Math.round(V.b))); S.range = 'dates'; fit(); refreshAll(); } } })); }
  }

  /* ---------- whole yield curves ---------- */
  var KM = [['3M', 0.25], ['6M', 0.5], ['1Y', 1], ['2Y', 2], ['3Y', 3], ['5Y', 5], ['7Y', 7], ['10Y', 10], ['20Y', 20], ['30Y', 30]];
  function yieldDoc() { if (!YC.doc) { YC.doc = 1; json('/data/world-curves.json', 2).then(function (d) { YC.doc = d; }, function () { YC.doc = { curves: [], names: {} }; }).then(paint); } return YC.doc !== 1 ? YC.doc : null; }
  function yields(cc) { if (YC.h[cc] === undefined) { YC.h[cc] = null; json('/data/world-curves/y/' + cc + '.json', 1).then(function (d) { var days = [], x = d.d0; d.gap.forEach(function (g) { x += g; days.push(x); }); YC.h[cc] = { days: days, v: d.v, src: d.src || [] }; }, function () { YC.h[cc] = false; }).then(paint); } return YC.h[cc]; }
  function wantDay(d) { var m = /^-(\d+)([my])$/.exec(d || ''); return !d ? today : m ? C.addMonths(today, -(+m[1]) * (m[2] === 'y' ? 12 : 1)) : C.dayOf(d); }
  /* a country's curve on a day: each maturity's newest yield at most 40 days old (a monthly figure stands for its month) */
  function curveOn(k) {
    var h = yields(k.cc), d = wantDay(k.d), o = { pts: [], day: null, d: d };
    if (h) { var i = -1, lo = 0, hi = h.days.length - 1; while (lo <= hi) { var m = (lo + hi) >> 1; if (h.days[m] <= d) { i = m; lo = m + 1; } else hi = m - 1; } KM.forEach(function (t) { var a = h.v[t[0]]; if (!a) return; for (var j = i; j >= 0 && d - h.days[j] <= 40; j--) if (a[j] != null) { o.pts.push([t[1], a[j], h.days[j], t[0]]); if (o.day == null || h.days[j] > o.day) o.day = h.days[j]; break; } }); }
    else if (h === false && YC.doc && YC.doc.curves) { var c = YC.doc.curves.filter(function (x) { return x.cc === k.cc; })[0], old = k.d && today - d > 200; if (c) { o.pts = (old ? c.ago : c.now).map(function (p) { return [p[0], p[1], null, (KM.filter(function (t) { return t[1] === p[0]; })[0] || [''])[0]]; }); o.rough = 1; } }
    return o;
  }
  function curveControls(c) {
    c.appendChild(tog('Same curve a year ago', false, 'Adds the chosen country a year back', function () { var k = S.k[YC.sel] || S.k[0]; if (k && S.k.length < MOST) { S.k.push({ cc: k.cc, d: C.iso(C.addMonths(wantDay(k.d), -12)) }); changed(); } }));
    var k = S.k[YC.sel] || S.k[0], h = k && YC.h[k.cc]; if (!h) return; var i = el('input', { type: 'range', id: 'cg-slide', min: 0, max: h.days.length - 1, 'aria-label': 'Date of the chosen curve' }), d = wantDay(k.d), n = C.lowIndex(h.days.map(function (x) { return [x]; }), d + 1) - 1, t = el('span', { class: 'mut', style: 'font-family:var(--mono);font-size:12px;min-width:200px' });
    i.value = Math.max(0, n); function say() { t.textContent = ((YC.doc && YC.doc.names || {})[k.cc] || k.cc) + ' on ' + C.sayDay(h.days[+i.value], 'D'); } say(); i.addEventListener('input', function () { k.d = C.iso(h.days[+i.value]); say(); curves(true); }); i.addEventListener('change', function () { changed(); }); c.appendChild(el('span', { class: 'mut', style: 'font-family:var(--mono);font-size:12px', text: 'Move its date' })); c.appendChild(i); c.appendChild(t);
  }
  function curveChips(h) {
    var doc = yieldDoc(), list = doc ? doc.curves || [] : [];
    S.k.forEach(function (k, i) {
      var s = el('select', { class: 'in', style: 'border:0;background:none;font-weight:700', 'aria-label': 'Country', on: { change: function () { k.cc = s.value; YC.sel = i; changed(); } } }); (list.length ? list : [{ cc: k.cc, n: k.cc }]).forEach(function (c) { s.appendChild(el('option', { value: c.cc, text: c.n, selected: c.cc === k.cc })); });
      var d = el('input', { type: 'date', class: 'in', style: 'border:0;background:none', value: C.iso(wantDay(k.d)), 'aria-label': 'On this date', on: { change: function () { k.d = d.value; YC.sel = i; changed(); } } });
      h.appendChild(el('div', { class: 'chip', style: YC.sel === i && S.k.length > 1 ? 'border-color:#4a5568' : '' , on: { pointerdown: function () { if (YC.sel !== i) { YC.sel = i; setTimeout(function () { controls(); }, 200); } } } }, [el('button', { type: 'button', style: 'pointer-events:none' }, [el('i', { style: 'background:' + COLORS[i % COLORS.length] })]), s, d, el('button', { type: 'button', class: 'x', 'aria-label': 'Remove', text: '×', on: { click: function () { S.k.splice(i, 1); YC.sel = 0; changed(); } } })]));
    });
    if (S.k.length < MOST) h.appendChild(el('button', { type: 'button', class: 'b pri', text: '+ Add a curve', on: { click: function () { var have = S.k.map(function (k) { return k.cc; }), n = ['US', 'DE', 'JP', 'GB', 'FR', 'IT', 'CA', 'AU', 'CN'].filter(function (c) { return have.indexOf(c) < 0; })[0] || 'US'; S.k.push({ cc: n, d: S.k[0] ? S.k[0].d : '' }); YC.sel = S.k.length - 1; changed(); } } }));
  }
  function curves(quick) {
    var host = $('cg-charts'), doc = yieldDoc(), all = S.k.map(function (k, i) { var c = curveOn(k); c.k = k; c.c = COLORS[i % COLORS.length]; c.n = (doc && doc.names || {})[k.cc] || k.cc; return c; }), on = all.filter(function (c) { return c.pts.length > 1; }); $('s-together').hidden = true; $('cg-note').textContent = ''; PANES = [];
    host.className = 'one'; var box = quick && host.querySelector('.cv'), h = Math.max(300, Math.min(620, innerHeight - 300)); if (!box) { host.textContent = ''; if (!on.length) { host.appendChild(el('div', { class: 'pan dz' }, [el('div', { text: S.k.length ? 'Reading the yields…' : 'Put in the first curve.' })])); $('s-figures').hidden = true; return; } box = el('div', { class: 'cv', style: 'height:' + h + 'px' }, [el('canvas'), el('canvas')]); host.appendChild(el('div', { class: 'pan' }, [box])); } h = box.clientHeight;
    var w = box.clientWidth, x = canvas(box.children[0], w, h), lo = Infinity, hi = -Infinity; on.forEach(function (c) { c.pts.forEach(function (p) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); }); }); var pad = (hi - lo) * 0.1 || 0.5; lo -= pad; hi += pad; var L = 12, R = 70, T = 12, B = 26, W = w - L - R, Hh = h - T - B, X = function (t) { return L + 10 + Math.sqrt(t) / Math.sqrt(30) * (W - 20); }, Y = function (v) { return T + (hi - v) / (hi - lo) * Hh; };
    var same = on.every(function (c) { return c.k.cc === on[0].k.cc; }), tags = on.map(function (c) { var p = c.pts[c.pts.length - 1]; return { y: Math.max(T + 8, Math.min(T + Hh - 8, Y(p[1]))), c: c.c, t: (same && on.length > 1 ? (c.k.d ? (on.filter(function (z) { return z.k.d.slice(0, 4) === c.k.d.slice(0, 4); }).length > 1 ? c.k.d.slice(2, 7) : c.k.d.slice(0, 4)) : 'Now') : c.k.cc) + ' ' + p[1].toFixed(same && c.k.d ? 1 : 2) }; }).sort(function (p, q) { return p.y - q.y; }); for (var ti = 1; ti < tags.length; ti++) if (tags[ti].y - tags[ti - 1].y < 17) tags[ti].y = tags[ti - 1].y + 17; for (ti = tags.length - 1; ti >= 0; ti--) { var lim = ti === tags.length - 1 ? T + Hh - 8 : tags[ti + 1].y - 17; if (tags[ti].y > lim) tags[ti].y = lim; }
    C.ticks(lo, hi, Math.floor(h / 60)).forEach(function (v) { var y = Math.round(Y(v)) + 0.5; x.strokeStyle = v === 0 ? INK.zero : INK.grid; x.beginPath(); x.moveTo(L, y); x.lineTo(L + W, y); x.stroke(); if (tags.some(function (g) { return Math.abs(g.y - y) < 14; })) return; x.fillStyle = INK.text; x.textAlign = 'left'; x.textBaseline = 'middle'; x.fillText(v.toFixed(hi - lo < 1.2 ? 2 : 1) + '%', L + W + 8, y); });
    /* whose line it is, in the scale's own room at the right end, never over the line */
    var tf = x.font; x.textAlign = 'left'; x.textBaseline = 'middle'; x.font = '700 11px ' + tf.replace(/^.*?px\s*/, ''); tags.forEach(function (g) { x.fillStyle = g.c; x.beginPath(); if (x.roundRect) x.roundRect(L + W + 1, g.y - 8, R - 3, 16, 3); else x.rect(L + W + 1, g.y - 8, R - 3, 16); x.fill(); x.fillStyle = '#000'; x.fillText(g.t, L + W + 5, g.y + 0.5); }); x.font = tf;
    KM.forEach(function (t) { var q = Math.round(X(t[1])) + 0.5; x.strokeStyle = INK.grid; x.beginPath(); x.moveTo(q, T); x.lineTo(q, T + Hh); x.stroke(); if (w < 560 && ['6M', '3Y', '7Y'].indexOf(t[0]) >= 0) return; x.fillStyle = INK.text; x.textAlign = 'center'; x.fillText(t[0], q, h - 11); });
    on.forEach(function (c) { x.strokeStyle = c.c; x.lineWidth = 2.2; x.lineJoin = 'round'; x.beginPath(); c.pts.forEach(function (p, i) { if (i) x.lineTo(X(p[0]), Y(p[1])); else x.moveTo(X(p[0]), Y(p[1])); }); x.stroke(); });
    box.onpointermove = function (e) { var r = box.getBoundingClientRect(), m = KM.reduce(function (a, t) { return Math.abs(X(t[1]) - (e.clientX - r.left)) < Math.abs(X(a[1]) - (e.clientX - r.left)) ? t : a; }), o = canvas(box.children[1], w, h), q = Math.round(X(m[1])) + 0.5, t = $('cg-tip'); o.strokeStyle = INK.cross; o.setLineDash([3, 3]); o.beginPath(); o.moveTo(q, T); o.lineTo(q, T + Hh); o.stroke(); t.textContent = ''; t.appendChild(el('div', { class: 'd', text: m[0].replace('M', ' months').replace('Y', ' years').replace(/^1 years/, '1 year') })); all.forEach(function (c) { var p = c.pts.filter(function (z) { return z[3] === m[0]; })[0]; t.appendChild(el('p', {}, [el('i', { style: 'background:' + c.c }), el('b', { text: p ? p[1].toFixed(2) + '%' : '–' }), el('span', { text: c.n + (c.day != null ? ', ' + C.sayDay(c.day, 'D') : '') })])); }); t.hidden = false; var b = t.getBoundingClientRect(), l = e.clientX + 18; if (l + b.width > innerWidth - 6) l = e.clientX - b.width - 18; t.style.left = Math.max(4, l) + 'px'; t.style.top = Math.max(4, e.clientY - b.height - 14) + 'px'; }; box.onpointerleave = function () { canvas(box.children[1], w, h); $('cg-tip').hidden = true; };
    var t = $('cg-fig'); t.textContent = ''; $('s-figures').hidden = false; $('cg-fig-sub').textContent = 'yields in percent, each on its own date';
    t.appendChild(el('thead', {}, [el('tr', {}, ['Country', 'On'].concat(KM.map(function (m) { return m[0]; }), ['10Y less 2Y']).map(function (m, i) { return el('th', { class: i ? null : 'n', text: m }); }))])); var tb = el('tbody'), get = function (c, m) { var p = c.pts.filter(function (z) { return z[3] === m; })[0]; return p ? p[1] : null; };
    all.forEach(function (c) { var a = get(c, '10Y'), b = get(c, '2Y'); tb.appendChild(el('tr', {}, [el('th', { class: 'n' }, [el('i', { style: 'background:' + c.c }), c.n]), cell(c.day != null ? C.sayDay(c.day, 'D') : c.rough ? (c.k.d && today - c.d > 200 ? 'a year ago' : 'newest') : '…')].concat(KM.map(function (m) { var v = get(c, m[0]); return cell(v == null ? '–' : v.toFixed(2)); }), [cell(a != null && b != null ? C.fmt(a - b, 'yypts') : '–', null, a != null && b != null ? sign(a - b) : null)]))); });
    if (all.length > 1) { var A = all[0], B2 = all[1]; tb.appendChild(el('tr', {}, [el('th', { class: 'n', text: 'First less second, in hundredths' }), cell('')].concat(KM.map(function (m) { var p = get(A, m[0]), q = get(B2, m[0]), d = p != null && q != null ? Math.round((p - q) * 100) : null; return cell(d == null ? '–' : (d > 0 ? '+' : d < 0 ? '−' : '') + Math.abs(d), null, d == null ? null : sign(d)); }), [cell('')]))); } t.appendChild(tb);
    var short = all.filter(function (c) { return !c.pts.length && YC.h[c.k.cc] !== null; }); if (short.length) $('cg-note').textContent = short.map(function (c) { return c.n; }).join(', ') + ': no yields are kept for that day.';
  }

  /* ---------- keeping, opening, picture ---------- */
  function address() { var h = C.encode(S); try { history.replaceState(null, '', location.pathname + location.search.replace(/([?&])(s|add)=[^&]*&?/g, '$1').replace(/[?&]$/, '') + '#' + h); } catch (e) {} try { localStorage.setItem('jh-compare-last', h); } catch (e) {} }
  function title() { if (S.mode === 'curve') return 'Yield curves: ' + S.k.map(function (k) { return ((YC.doc && YC.doc.names) || {})[k.cc] || k.cc; }).filter(function (x, i, a) { return a.indexOf(x) === i; }).join(', '); return S.g.map(name).filter(function (x, i, a) { return a.indexOf(x) === i; }).join(', '); }
  function save(ev) { var at = ev.currentTarget, i = el('input', { class: 'in', value: title().slice(0, 60), style: 'width:280px', 'aria-label': 'Name' }); function ok() { var o = store(), n = i.value.trim() || title(); o.list = o.list.filter(function (x) { return x.n !== n; }); o.list.unshift({ n: n, h: C.encode(S), at: Date.now() }); o.list = o.list.slice(0, 80); keep(o); shut(); at.textContent = 'Saved ✓'; setTimeout(function () { at.textContent = 'Save'; }, 1600); } i.addEventListener('keydown', function (e) { if (e.key === 'Enter') ok(); }); pop(at, [el('h3', { text: 'Save this comparison as' }), el('div', { class: 'cg-row' }, [i, el('button', { type: 'button', class: 'b pri', text: 'Save', on: { click: ok } })])]); i.select(); }
  function opened(ev) { var at = ev.currentTarget, o = store(); pop(at, [el('h3', { text: 'Your saved comparisons' })].concat(o.list.length ? o.list.map(function (x) { return el('div', { class: 'r' }, [el('button', { type: 'button', class: 'b', text: x.n, on: { click: function () { shut(); openHash(x.h); } } }), el('button', { type: 'button', class: 'b', 'aria-label': 'Take ' + x.n + ' off the list', text: '×', on: { click: function () { var s = store(); s.list = s.list.filter(function (y) { return y.n !== x.n; }); keep(s); opened({ currentTarget: at }); } } })]); }) : [el('div', { class: 'mut', text: 'Nothing yet. Press Save to keep one; it follows you to every computer and the phone.' })]), 'saved'); }
  function openHash(h) { var n = C.decode(h); S = n; PAIR = { a: 0, b: 1, k: PAIR.k }; YC.sel = 0; norm(); changed(true); }
  function norm() { var used = {}; S.g.forEach(function (g, i) { if (g.c == null || used[g.c]) { for (var c = 0; c < COLORS.length; c++) if (!used[c]) { g.c = c; break; } } used[g.c] = 1; }); }
  function picture() {
    var cs = Array.prototype.slice.call($('cg-charts').querySelectorAll('.cv')); if (!cs.length) return; var W = Math.max.apply(null, cs.map(function (c) { return c.clientWidth; })), names = S.mode === 'curve' ? S.k.map(function (k, i) { var c = curveOn(k); return [COLORS[i], (((YC.doc || {}).names || {})[k.cc] || k.cc) + (c.day != null ? ', ' + C.sayDay(c.day, 'D') : '')]; }) : live().map(function (g) { return [color(g), name(g) + (extra(g) ? ' (' + extra(g) + ')' : '')]; }), T = 30 + Math.ceil(names.length / 1) * 20, H2 = T + cs.reduce(function (s, c) { return s + c.clientHeight + 26; }, 0), c = document.createElement('canvas'), r = 2; c.width = W * r; c.height = H2 * r; var x = c.getContext('2d'); x.scale(r, r); x.fillStyle = '#0b0c0f'; x.fillRect(0, 0, W, H2); x.font = '700 15px "IBM Plex Mono",monospace'; x.fillStyle = '#e8ebf1'; x.fillText('JustHodl', 14, 22); names.forEach(function (n, i) { x.fillStyle = n[0]; x.fillRect(14, 36 + i * 20, 16, 4); x.fillStyle = '#e8ebf1'; x.font = '12.5px "IBM Plex Mono",monospace'; x.fillText(n[1], 38, 42 + i * 20); }); var y = T; cs.forEach(function (b, i) { if (PANES[i] && PANES[i].val) { x.fillStyle = '#a6acb8'; x.fillText(name(PANES[i].vs[0].g), 14, y + 14); } x.drawImage(b.children[0], 0, y + 20, b.clientWidth, b.clientHeight); y += b.clientHeight + 26; });
    c.toBlob(function (b) { var a = el('a', { href: URL.createObjectURL(b), download: title().replace(/[^\w &-]+/g, '').slice(0, 60).trim() + '.png' }); document.body.appendChild(a); a.click(); setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 4000); });
  }

  /* ---------- turning the page over ---------- */
  function paint() { chips(); if (S.mode === 'curve') { controls(); curves(); } else { if (S.range !== 'own') fit(); else if (S.from) { V.a = C.dayOf(S.from); V.b = S.to ? C.dayOf(S.to) : today; } else fit(); controls(); build(); note(); tables(); } document.documentElement.setAttribute('data-cg-ready', S.mode === 'curve' ? String(S.k.length && !S.k.some(function (k) { return YC.h[k.cc] === null || YC.h[k.cc] === undefined; })) : String(!Object.keys(BUSY).length)); }
  function refreshAll() { chips(); controls(); build(); note(); tables(); address(); }
  function changed(fresh) {
    $('cg-mode').textContent = ''; $('cg-mode').appendChild(seg([['time', 'Over time'], ['curve', 'Yield curves']], S.mode, function (k) { S.mode = k; if (k === 'curve' && !S.k.length) S.k = [{ cc: 'US', d: '' }, { cc: 'US', d: C.iso(C.addMonths(today, -12)) }]; changed(); }, 'What to compare'));
    if (S.mode === 'time') { S.g.forEach(function (g) { want(g.id); }); if (!REC) { REC = []; json(PROXY + 'series?id=FRED:USREC', 2).then(function (d) { var on = null, o = []; C.parseObs(d).forEach(function (x) { if (x[1] >= 0.5 && on == null) on = x[0]; else if (x[1] < 0.5 && on != null) { o.push([on, x[0]]); on = null; } }); if (on != null) o.push([on, today]); REC = o; refresh(); }, function () {}); } try { var r = JSON.parse(localStorage.getItem('jh-compare-recent') || '[]'), m = S.g.map(function (g) { return [g.id, NM[g.id] || '']; }); localStorage.setItem('jh-compare-recent', JSON.stringify(m.concat(r.filter(function (x) { return !m.some(function (y) { return y[0] === x[0]; }); })).slice(0, 14))); } catch (e) {} }
    $('cg-tip').hidden = true; paint(); address();
  }
  function ready(x) {
    var q = x[1]; if (q.k) { S = C.decode(''); S.mode = 'curve'; S.k = q.k.map(function (k) { return { cc: k[0], d: /^-/.test(k[1]) ? C.iso(wantDay(k[1])) : k[1] }; }); YC.sel = 0; return changed(); }
    S = C.decode(''); S.scale = q.l || 'pc'; S.layout = q.lay || 'one'; S.range = q.r; S.lined = !!q.up; S.log = !!q.log; S.g = q.g.map(function (g, i) { var o = { id: Array.isArray(g) ? g[0] : g, c: i }; if (Array.isArray(g)) for (var k in g[1]) o[k] = g[1][k]; return o; }); PAIR = { a: 0, b: 1, k: 'ratio' }; changed();
  }
  function boot() {
    var q = $('cg-ready'); q.appendChild(el('label', { text: 'Ready made' })); READY.forEach(function (x) { q.appendChild(el('button', { type: 'button', text: x[0], on: { click: function () { ready(x); } } })); });
    $('cg-save').addEventListener('click', save); $('cg-open').addEventListener('click', opened); $('cg-pic').addEventListener('click', picture);
    start2();
  }
  function start2() {
    var h = location.hash.slice(1), s = C.decode(location.search), last = ''; try { last = localStorage.getItem('jh-compare-last') || ''; } catch (e) {}
    S = C.decode(h); var ask = S.add.concat(s.add), add = [];
    if (ask.length && !boot.named && ask.some(function (x) { return !/^(px|sr|co|jh|kh|yc|wm):/.test(x); })) { boot.named = 1; return named().then(function () { start2(); }); }
    add = ask.map(idOf).filter(function (x, i, a) { return x && a.indexOf(x) === i; });
    if (SETS[h] !== undefined) ready(READY[SETS[h]]); else if (add.length) { S.g = add.slice(0, MOST).map(function (i, n) { return { id: i, c: n }; }); if (add.length === 1 && add[0] !== P('^GSPC')) S.g.push({ id: P('^GSPC'), c: 1 }); S.range = '5y'; changed(); }
    else if (S.g.length || S.k.length) { norm(); changed(); } else if (last && C.decode(last).g.length + C.decode(last).k.length) { S = C.decode(last); norm(); changed(); } else ready(READY[1]);
    window.addEventListener('hashchange', function () { var n = location.hash.slice(1); if (SETS[n] !== undefined) return ready(READY[SETS[n]]); if (n !== C.encode(S)) { var d = C.decode(n); if (d.g.length || d.k.length) openHash(n); } });
    var rs = 0; window.addEventListener('resize', function () { clearTimeout(rs); rs = setTimeout(function () { if (S.mode === 'curve') curves(); else { build(); tables(); } }, 120); });
  }
  window.JHCompareGraphs = { idOf: idOf, state: function () { return S; }, view: function () { return V; }, open: openHash, add: put, ready: READY };
  boot();
})();
