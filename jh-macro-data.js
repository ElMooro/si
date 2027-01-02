/* jh-reskin-skip */
/* jh-macro-data.js 1.0.0: one figure for many countries, through time, for macro-maps.html and compare-graphs.html (Khalid, 2027-01-01, with a
   photo of TradingView's Macro maps: "Im going to add pictures of cool features and easy icons to find them").
   It reads the documents JustHodl's engines already keep and gives every country its line: {ISO3: {f: 'D'|'M'|'Q'|'A', p: [[day, value]], src}}.
   Where a monthly or quarterly figure exists it is used; the IMF's yearly figure only stands for years before that line starts, and for
   countries that have no other. The IMF's own projections are left out. Nothing is filled in. */
(function (root, make) { if (typeof module === 'object' && module.exports) module.exports = make(require('./jh-world-map.js')); else root.JHMacroData = make(root.JHWorldMap); })(typeof self !== 'undefined' ? self : this, function (W) {
  'use strict';
  var DAY = 86400000;
  function day(y, m, d) { return Math.round(Date.UTC(y, m, d) / DAY); }
  /* a period stands at its last day: March 2026 = Mar 31, the first quarter = Mar 31, a year = Dec 31 */
  function endOf(p) { var s = String(p), q = /^(\d{4})-?Q([1-4])$/.exec(s), m = /^(\d{4})-?M?(\d{2})$/.exec(s), y = /^(\d{4})$/.exec(s); return q ? day(+q[1], +q[2] * 3, 0) : m ? day(+m[1], +m[2], 0) : y ? day(+y[1], 12, 0) : null; }
  function run(start, v, step) { var q = /^(\d{4})-?Q([1-4])$/.exec(start), y = +start.slice(0, 4), m = q ? +q[2] * 3 : +start.slice(5, 7), out = []; for (var i = 0; i < v.length; i++) if (typeof v[i] === 'number' && isFinite(v[i])) out.push([day(y, m + i * step, 0), v[i]]); return out; }
  function iso(a) { return a === 'XM' || a === 'EA' ? 'EA' : W.iso3Of(a) || null; }
  /* the yearly line stands before the finer one starts */
  function join(fine, year) { var out = {}; Object.keys(year || {}).forEach(function (k) { out[k] = year[k]; }); Object.keys(fine).forEach(function (k) { var a = fine[k], b = year && year[k], f0 = a.p.length ? a.p[0][0] : Infinity, old = b ? b.p.filter(function (x) { return x[0] < f0; }) : []; out[k] = a.p.length ? { f: a.f, p: old.concat(a.p), src: a.src, old: old.length } : b; if (!out[k]) delete out[k]; }); return out; }
  function table(d, name) { if (!d) return {}; var out = {}, last = d.projection_from ? +d.projection_from - 1 : 9999, f = d.freq || 'A'; Object.keys(d.rows || {}).forEach(function (c) { if (!W.COUNTRIES[c]) return; var p = []; d.rows[c].forEach(function (v, i) { var t = d.periods[i]; if (v != null && +String(t).slice(0, 4) <= last) p.push([endOf(t), v]); }); if (p.length) out[c] = { f: f, p: p, src: name || (d.src === 'imf' ? 'IMF' : 'World Bank') }; }); return out; }
  /* the day a country took the euro: from then on the European Central Bank's rate is its rate */
  var EURO = { AUT: '1999-01', BEL: '1999-01', FIN: '1999-01', FRA: '1999-01', DEU: '1999-01', IRL: '1999-01', ITA: '1999-01', LUX: '1999-01', NLD: '1999-01', PRT: '1999-01', ESP: '1999-01', GRC: '2001-01', SVN: '2007-01', CYP: '2008-01', MLT: '2008-01', SVK: '2009-01', EST: '2011-01', LVA: '2014-01', LTU: '2015-01', HRV: '2023-01', BGR: '2026-01' };
  function inflation(r) { var fine = {}, L = r.infl.lines; Object.keys(L).forEach(function (a) { var c = iso(a), x = L[a].cpi; if (c && x) fine[c] = { f: 'M', p: run(x[0], x[1], 1), src: 'BIS, national offices' }; }); return join(fine, table(r.imf)); }
  function rates(r) {
    var out = {}, L = r.infl.lines, B = r.banks && r.banks.monthly || {};
    Object.keys(L).forEach(function (a) { var c = iso(a), x = L[a].rate; if (c && x) out[c] = { f: 'M', p: run(x[0], x[1], 1), src: 'BIS, central banks' }; });
    Object.keys(B).forEach(function (a) { var c = iso(a), x = B[a], n; if (!c || !x) return; n = run(x.start, x.v, 1); if (!out[c]) out[c] = { f: 'M', p: n, src: 'BIS, central banks' }; else if (n.length) { var z = out[c].p[out[c].p.length - 1]; n.forEach(function (q) { if (!z || q[0] > z[0]) out[c].p.push(q); }); } });
    if (out.EA) Object.keys(EURO).forEach(function (c) { var t = endOf(EURO[c]), own = out[c] ? out[c].p.filter(function (x) { return x[0] < t; }) : []; out[c] = { f: 'M', p: own.concat(out.EA.p.filter(function (x) { return x[0] >= t; })), src: 'European Central Bank since it took the euro' }; });
    return out;
  }
  function real(r) { var out = {}, L = r.infl.lines; Object.keys(L).forEach(function (a) { var c = iso(a), x = L[a].real; if (c && x) out[c] = { f: 'M', p: run(x[0], x[1], 1), src: 'policy rate less inflation' }; }); return out; }
  function growth(r) { var fine = {}, L = r.gdp.lines; Object.keys(L).forEach(function (a) { var c = iso(a), x = L[a].yy; if (c && x) fine[c] = { f: 'Q', p: run(x[0], x[1], 3), src: 'OECD, national offices' }; }); return join(fine, table(r.imf)); }
  function jobs(r) { var out = {}, C = r.jobs.countries; Object.keys(C).forEach(function (a) { var c = a === 'EA' ? 'EA' : W.COUNTRIES[a] ? a : null, x = C[a]; if (!c) return; var p = x.rate.map(function (q) { return [endOf(q[0]), q[1]]; }).filter(function (q) { return q[0] != null && typeof q[1] === 'number'; }); if (p.length) out[c] = { f: x.freq === 'A' ? 'A' : x.freq === 'Q' ? 'Q' : 'M', p: p, src: ({ imf: 'IMF', ilo: 'ILO', oecd: 'OECD', eurostat: 'Eurostat', wb: 'World Bank', fred: 'US labor office' })[x.src] || 'national offices' }; }); return join(out, table(r.imf)); }
  function mood(r) { var out = {}, L = r.mood.lines; Object.keys(L).forEach(function (a) { var c = iso(a), x = L[a].cons; if (c && x) out[c] = { f: 'M', p: run(x[0], x[1], 1), src: 'national surveys' }; }); return out; }
  /* government yields, a day at a time: {cc: the country's own file} */
  function yields(r, get) { var out = {}; Object.keys(r.curves).forEach(function (cc) { var d = r.curves[cc], c = iso(cc), x; if (!d || !c) return; x = d.d0; var p = []; d.gap.forEach(function (g, i) { x += g; var v = get(function (m) { var q = (d.v[m] || [])[i]; return q == null ? null : q; }); if (v != null) p.push([x, v]); }); if (p.length > 5) out[c] = { f: 'D', p: p, src: 'bond markets' }; }); return out; }

  var HEAT = ['#1f5fbf', '#2f6b86', '#35505a', '#5d5334', '#8a6418', '#b9601c', '#cf3f2b', '#ff3b5c'], GOOD = ['#d2273f', '#a8343c', '#6f3b3d', '#454a52', '#2f5f4d', '#1f8160', '#12a873', '#25d695'], SIZE = ['#16304d', '#1b4169', '#215287', '#2a66a7', '#367cc6', '#4c95e0', '#73b1ef', '#a9d1fb'];
  var IMF = '/data/world-data/imf/', WC = ['US', 'CA', 'MX', 'BR', 'CL', 'GB', 'DE', 'FR', 'IT', 'ES', 'NL', 'BE', 'AT', 'PT', 'IE', 'GR', 'FI', 'DK', 'SE', 'NO', 'CH', 'IS', 'PL', 'CZ', 'HU', 'RO', 'TR', 'ZA', 'IL', 'IN', 'CN', 'JP', 'KR', 'TW', 'HK', 'SG', 'MY', 'TH', 'ID', 'AU', 'NZ'];
  /* [id, name, unit, what it reads, how, steps of the color scale, colors, what is higher called] */
  var MAPS = [
    { id: 'inflation', n: 'Inflation', long: 'Consumer prices, change on a year', u: '%', read: { infl: '/data/world-inflation.json', imf: IMF + 'PCPIPCH.json' }, make: inflation, cut: [0, 1, 2, 3, 5, 10, 25], pal: HEAT, chg: 'pts' },
    { id: 'rate', n: 'Interest rate', long: 'The central bank’s rate', u: '%', read: { infl: '/data/world-inflation.json', banks: '/data/central-banks/history.json' }, make: rates, cut: [0.5, 1.5, 2.5, 4, 6, 10, 20], pal: HEAT, chg: 'pts' },
    { id: 'gdp', n: 'GDP growth', long: 'The economy after inflation, change on a year', u: '%', read: { gdp: '/data/world-growth.json', imf: IMF + 'NGDP_RPCH.json' }, make: growth, cut: [-3, -1, 0, 1.5, 3, 5, 7], pal: GOOD, chg: 'pts' },
    { id: 'jobless', n: 'Unemployment', long: 'People looking for work, share of everyone working or looking', u: '%', read: { jobs: '/data/unemployment/world-history.json', imf: IMF + 'LUR.json' }, make: jobs, cut: [2, 3, 4, 6, 8, 12, 20], pal: HEAT, chg: 'pts' },
    { id: 'yield10', n: '10-year yield', long: 'What the government pays to borrow for ten years', u: '%', curves: 1, make: function (r) { return yields(r, function (g) { return g('10Y'); }); }, cut: [0, 1, 2, 3, 4, 6, 10], pal: HEAT, chg: 'pts' },
    { id: 'slope', n: 'Yield curve', long: '10-year yield less the 2-year: below zero has often come before a recession', u: 'pts', curves: 1, make: function (r) { return yields(r, function (g) { var a = g('10Y'), b = g('2Y'); return a == null || b == null ? null : Math.round((a - b) * 1000) / 1000; }); }, cut: [-1, -0.5, 0, 0.25, 0.5, 1, 2], pal: GOOD, chg: 'pts' },
    { id: 'real', n: 'Rate after inflation', long: 'The central bank’s rate less inflation', u: '%', read: { infl: '/data/world-inflation.json' }, make: real, cut: [-5, -2, 0, 1, 2, 4, 8], pal: ['#a9d1fb', '#4c95e0', '#215287', '#454a52', '#7a5a20', '#b9601c', '#cf3f2b', '#ff3b5c'], chg: 'pts' },
    { id: 'debt', n: 'Government debt', long: 'Share of a year’s output', u: '% of GDP', read: { imf: IMF + 'GGXWDG_NGDP.json' }, cut: [20, 35, 50, 65, 80, 100, 130], pal: HEAT, chg: 'pts' },
    { id: 'deficit', n: 'Government balance', long: 'Income less spending, share of a year’s output', u: '% of GDP', read: { imf: IMF + 'GGXCNL_NGDP.json' }, cut: [-8, -5, -3, -1, 0, 2, 5], pal: GOOD, chg: 'pts' },
    { id: 'current', n: 'Trade and income balance', long: 'Current account, share of a year’s output', u: '% of GDP', read: { imf: IMF + 'BCA_NGDPD.json' }, cut: [-8, -4, -2, 0, 2, 4, 8], pal: GOOD, chg: 'pts' },
    { id: 'size', n: 'Size of the economy', long: 'A year’s output in US dollars', u: '$', read: { imf: IMF + 'NGDPD.json' }, cut: [1e10, 5e10, 2e11, 5e11, 1e12, 2e12, 5e12], pal: SIZE, chg: '%' },
    { id: 'percapita', n: 'Output per person', long: 'In US dollars', u: '$', read: { imf: IMF + 'NGDPDPC.json' }, cut: [1000, 2500, 5000, 10000, 20000, 40000, 70000], pal: SIZE, chg: '%' },
    { id: 'people', n: 'Population', long: 'People', u: 'people', read: { imf: IMF + 'LP.json' }, cut: [1e6, 5e6, 1e7, 3e7, 6e7, 1.2e8, 3e8], pal: SIZE, chg: '%' },
    { id: 'mood', n: 'Consumer confidence', long: 'Each country’s own survey: compare a country with its past, not with others', u: '', read: { mood: '/data/world-confidence.json' }, make: mood, rank: 1, pal: GOOD, chg: 'pts' }];
  function get(id) { return MAPS.filter(function (m) { return m.id === id; })[0] || null; }
  /* any of the World Bank's or IMF's indicators: steps of the scale from the spread of its own figures since 1990 */
  function other(row) { var w = row[0] + ':' + row[1]; return { id: w, n: row[2], long: row[0] === 'imf' ? 'IMF World Economic Outlook' : 'World Bank', u: unitOf(row[2]), read: { imf: '/data/world-data/' + row[9] }, pal: SIZE, chg: /%|percent|rate|ratio|index/i.test(row[2]) ? 'pts' : '%', auto: 1 }; }
  /* by its own address, wb:<indicator> or imf:<indicator>: the document names itself */
  function byId(id, fetcher) { var q = /^(wb|imf):(.+)$/.exec(id); if (!q) return Promise.reject(new Error('that figure is not kept')); var f = q[1] + '/' + q[2].replace(/[^A-Za-z0-9._-]/g, function (c) { return '~' + ('0' + c.charCodeAt(0).toString(16)).slice(-2); }) + '.json'; return fetcher('/data/world-data/' + f).then(function (d) { return other([q[1], q[2], d.name || q[2], d.freq, '', '', 0, 0, '', f]); }); }
  function unitOf(n) { return /% of GDP|percent of GDP/i.test(n) ? '% of GDP' : /\(%|%\)|percent/i.test(n) ? '%' : /US\$|U\.S\. dollars/i.test(n) ? '$' : /^Population, total|persons/i.test(n) ? 'people' : ''; }
  function cuts(lines) { var v = [], from = day(1990, 0, 1); Object.keys(lines).forEach(function (c) { lines[c].p.forEach(function (x) { if (x[0] >= from) v.push(x[1]); }); }); v.sort(function (a, b) { return a - b; }); if (!v.length) return []; var out = []; [0.08, 0.2, 0.35, 0.5, 0.65, 0.8, 0.92].forEach(function (q) { var x = v[Math.floor(q * (v.length - 1))], r = x === 0 ? 0 : +x.toPrecision(2); if (!out.length || r > out[out.length - 1]) out.push(r); }); return out; }
  function load(m, fetcher) {
    var keys = Object.keys(m.read || {}), jobs = keys.map(function (k) { var x = fetcher(m.read[k]); return k === 'imf' && m.make ? x.catch(function () { return null; }) : x; });      /* the IMF's yearly figures only add earlier years and more countries */
    if (m.curves) jobs.push(Promise.all(WC.map(function (c) { return fetcher('/data/world-curves/y/' + c + '.json').catch(function () { return null; }); })));
    return Promise.all(jobs).then(function (a) { var r = {}; keys.forEach(function (k, i) { r[k] = a[i]; }); if (m.curves) { r.curves = {}; WC.forEach(function (c, i) { r.curves[c] = a[keys.length][i]; }); } var L = m.make ? m.make(r) : table(r.imf); if (m.auto || !m.cut && !m.rank) m.cut = cuts(L); if (!Object.keys(L).length) throw new Error('no country has figures for this'); return L; });
  }
  /* what a country's figure was on a day: its newest one then, if it is not too old (a yearly figure stands for the next year and a half) */
  var KEEP = { D: 45, M: 130, Q: 200, A: 560 };
  function at(line, d) { var p = line.p, lo = 0, hi = p.length; while (lo < hi) { var m = (lo + hi) >> 1; if (p[m][0] <= d) lo = m + 1; else hi = m; } if (!lo) return null; var x = p[lo - 1], gap = lo > 1 ? x[0] - p[lo - 2][0] : 31, keep = line.f !== 'A' && gap > 300 ? KEEP.A : KEEP[line.f]; return d - x[0] > keep ? null : x; }
  /* a year before one of its figures */
  function before(line, x) { var y = new Date(x[0] * DAY), w = day(y.getUTCFullYear() - 1, y.getUTCMonth() + 1, 0); if (line.f === 'D') w = x[0] - 365; var q = at(line, w + (line.f === 'D' ? 0 : 3)); return q && Math.abs(q[0] - w) < (line.f === 'D' ? 12 : 40) ? q : null; }
  function change(m, line, x) { var b = before(line, x); return !b ? null : m.chg === '%' ? (b[1] > 0 ? (x[1] / b[1] - 1) * 100 : null) : x[1] - b[1]; }
  function rankOf(line, x) { var n = 0, k = 0; line.p.forEach(function (q) { if (q[0] <= x[0]) { n++; if (q[1] <= x[1]) k++; } }); return n > 20 ? k / n : null; }
  function colorOf(m, line, x) { if (m.rank) { var r = rankOf(line, x); return r == null ? null : m.pal[Math.min(7, Math.floor(r * 8))]; } var i = 0; while (i < m.cut.length && x[1] >= m.cut[i]) i++; return m.pal[m.cut.length === 7 ? i : Math.round(i * 7 / Math.max(1, m.cut.length))]; }
  var G20 = ['USA', 'CHN', 'DEU', 'JPN', 'IND', 'GBR', 'FRA', 'ITA', 'CAN', 'BRA', 'RUS', 'KOR', 'AUS', 'MEX', 'IDN', 'TUR', 'SAU', 'ARG', 'ZAF', 'EA'];
  function nameOf(c) { return c === 'EA' ? 'Euro area' : W.nameOf(c); }
  function short(v, u) {
    if (v == null || !isFinite(v)) return '–'; var a = Math.abs(v), s = v < 0 ? '−' : '', c = u === '$' ? '$' : '';
    if (u === '$' || u === 'people' || a >= 1e5) return s + c + (a >= 1e12 ? (a / 1e12).toFixed(a >= 1e13 ? 1 : 2) + 'T' : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + 'B' : a >= 1e6 ? (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + 'M' : a >= 1e4 ? Math.round(a).toLocaleString('en-US') : Math.round(a).toLocaleString('en-US'));
    return s + (a >= 1000 ? Math.round(a).toLocaleString('en-US') : a >= 100 ? a.toFixed(0) : a.toFixed(u === 'pts' ? 2 : a >= 10 ? 1 : 2)) + (/^%/.test(u || '') ? '%' : '');
  }
  function when(d, f) { var x = new Date(d * DAY), M = W.monthOf ? ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][x.getUTCMonth()] : ''; return f === 'A' ? String(x.getUTCFullYear()) : f === 'Q' ? 'Q' + (Math.floor(x.getUTCMonth() / 3) + 1) + ' ' + x.getUTCFullYear() : f === 'D' ? M + ' ' + x.getUTCDate() + ', ' + x.getUTCFullYear() : M + ' ' + x.getUTCFullYear(); }
  /* how often the figure on that day reports: a monthly line can begin with yearly figures */
  function freqAt(line, x) { return line.old && line.p[line.old - 1] && x[0] <= line.p[line.old - 1][0] ? 'A' : line.f; }
  return { MAPS: MAPS, G20: G20, get: get, other: other, byId: byId, load: load, at: at, before: before, change: change, colorOf: colorOf, rankOf: rankOf, cuts: cuts, table: table, run: run, endOf: endOf, join: join, nameOf: nameOf, short: short, when: when, freqAt: freqAt, day: day, EURO: EURO, KEEP: KEEP };
});
