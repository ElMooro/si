/* jh-reskin-skip
 * jh-ev-world.js - views for the country by country pages and the US price, job and growth breakdowns (see jh-engine-view.js).
 * Khalid, 2027-01-01: "add through out my system all the visuals that would improve its different engines and pages". */
(function (w) {
  'use strict';
  var E = w.JHEngineView; if (!E) return;
  var F = E.F, num = E.num, fmt = E.fmt, sgn = E.sgn, money = E.money, byDesc = E.byDesc, byAsc = E.byAsc, plural = E.plural, list = E.list, nice = E.nice, median = E.median;
  function count(a, f) { return a.filter(f).length; }
  var GEO = 'assets/cds-world.json', CODES = 'assets/world-codes.json', US = 'assets/us-states.json';
  /* every view here needs its first document; without it the page gets no view */
  function need(s) { var v = s.view; s.view = function (a) { return a ? v.apply(null, arguments) : null; }; return s; }
  /* a line kept as [first period, [values]]: months "2013-01" or quarters "1990-Q1" */
  function line(a) { if (!a || !a[1]) return []; var s = String(a[0]), y = +s.slice(0, 4), qt = /Q/.test(s), m = qt ? (+s.slice(-1) - 1) * 3 : +s.slice(5, 7) - 1, k = qt ? 3 : 1; return a[1].map(function (v, i) { var t = y * 12 + m + i * k; return [Math.floor(t / 12) + '-' + ('0' + (t % 12 + 1)).slice(-2) + '-01', num(v)]; }).filter(function (p) { return p[1] != null; }); }
  function dates(p) { return (p || []).map(function (r) { var s = String(r[0]), m = /^(\d{4})-Q(\d)$/.exec(s); return [m ? m[1] + '-' + ('0' + (m[2] * 3 - 2)).slice(-2) + '-01' : s.length === 7 ? s + '-01' : s, num(r[1])]; }).filter(function (r) { return r[1] != null; }); }
  function per(s) { var m = /^(\d{4})-Q(\d)$/.exec(String(s)); return m ? 'the ' + ['first', 'second', 'third', 'fourth'][m[2] - 1] + ' quarter of ' + m[1] : nice(String(s).slice(0, 7)); }
  function day(s) { var m = /^(\d{4})-Q(\d)$/.exec(String(s)); return m ? m[1] + '-' + ('0' + m[2] * 3).slice(-2) : s; }
  var SMALL = { of: 1, and: 1, the: 1 };
  function title(s) { var p = String(s || '').split(', '); if (p.length === 2) s = p[1] + ' ' + p[0]; return String(s).toLowerCase().replace(/[a-z\u00e0-\u00ff]+/g, function (x, i) { return i && SMALL[x] ? x : x.charAt(0).toUpperCase() + x.slice(1); }); }
  function names(a, n, f) { return list(a.slice(0, n || 3).map(function (r) { return r.n + (f ? ' (' + f(r) + ')' : ''); })); }
  function the(n) { return /^(United|Netherlands|Philippines|Euro area|Dominican|Czech)/.test(n) ? 'the ' + n : n; }
  function cap(s) { return s.charAt(0).toUpperCase() + s.slice(1); }
  function world(g, c, o) { o.type = 'map'; o.geo = g; o.codes = c; o.w = o.w || 7; return g && c ? o : null; }
  var BIG = { USA: 9, CHN: 8, JPN: 7, DEU: 7, GBR: 7, IND: 7, FRA: 6, BRA: 6, CAN: 6, KOR: 5, ITA: 5, MEX: 5, AUS: 5, US: 9, CN: 8, JP: 7, DE: 7, GB: 7, IN: 7, FR: 6, BR: 6, CA: 6, KR: 5, IT: 5, MX: 5, AU: 5, XM: 8, EA: 8 };

  /* Tariffs: whose goods pay the most at the US border, and is the bill rising? */
  E.add('tariffs.html', need({ docs: ['data/tariffs.json', GEO, CODES], view: function (d, g, c) {
    var all = (d.rows || []).filter(function (r) { return r.k === '-'; })[0], R = (d.rows || []).filter(function (r) { return r.k !== '-' && num(r.rate3) != null && r.imports12 >= 0.2; }).map(function (r) { return { n: title(r.n), v: num(r.rate3), p: num(r.rate3_y), s: r.imports12, d: r.duty12 }; }); if (!all || R.length < 10) return null;
    R.forEach(function (r) { r.t = 'A year earlier: ' + fmt(r.p, 1) + '%\nImports over 12 months: ' + money(r.s * 1e9) + '\nDuties paid: ' + money((r.d || 0) * 1e9); });
    var B = R.slice().sort(byDesc('s')).slice(0, 15), top = B.slice().sort(byDesc('v')), dn = all.rate3 < all.rate3_y, L = dates(d.long);
    return { asOf: d.newest, sla: 130, read: 'The US takes ' + fmt(all.rate3, 1) + '% of the value of what it imports in duties, ' + (Math.abs(all.chg) < 0.1 ? 'the same as' : (dn ? 'down from ' : 'up from ') + fmt(all.rate3_y, 1) + '%') + ' a year earlier. Among its 15 largest suppliers ' + the(top[0].n) + ' pays the most (' + fmt(top[0].v, 1) + '%) and ' + the(top[top.length - 1].n) + ' the least (' + fmt(top[top.length - 1].v, 1) + '%).',
      panels: [world(g, c, { title: 'Duty paid on each country\u2019s goods', read: 'Red pays more than the average of ' + fmt(all.rate3, 1) + '%, green less. Average of the last three months.', label: 'Duty', f: F.pct(1), mid: all.rate3, span: Math.max(3, all.rate3), bad: true, rows: R }),
        { type: 'rank', w: 5, title: 'The 15 largest suppliers, highest duty first', ringLabel: 'A year earlier', f: F.pct(1), base: 0, noCut: true, color: 'acc', rows: [{ n: 'All countries', v: all.rate3, p: all.rate3_y, c: 'warn' }].concat(top) },
        L.length > 20 ? { type: 'hist', w: 12, title: 'Duties as a share of imported goods since ' + String(L[0][0]).slice(0, 4), f: F.pct(1), bad: true, yoy: true, series: [{ n: 'Duty', p: L }] } : null] };
  } }));

  /* Jobs: which industries hire, and how widely? */
  E.add('jobs.html', need({ docs: ['data/jobs-breakdown.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return r.leaf && r.v > 0 && num(r.y1p) != null; }), T = (d.rows || [])[0], B = (d.breadth || []).map(function (r) { return [r[0] + '-01', num(r[1])]; }), P = line((d.lines || {})[T && T.c]); if (!T || R.length < 15) return null;
    var up = count(R, function (r) { return r.y1 > 0; }), most = R.slice().sort(byDesc('y1')), lo = most[most.length - 1];
    return { asOf: d.newest, sla: 80, read: 'US employers ' + (T.y1 >= 0 ? 'added ' : 'cut ') + fmt(Math.abs(T.y1), 0) + ' thousand jobs in a year, ' + sgn(T.y1p, 1) + '%. ' + up + ' of ' + R.length + ' industries employ more people than a year ago: ' + most[0].n.toLowerCase() + ' added the most (' + sgn(most[0].y1, 0) + ' thousand)' + (lo.y1 < 0 ? ', ' + lo.n.toLowerCase() + ' lost the most (' + sgn(lo.y1, 0) + ' thousand).' : '.'),
      panels: [{ type: 'tree', w: 12, h: 380, title: 'Every industry: size is jobs, color is the change on a year', label: 'Change on a year', sizeLabel: 'Jobs', sf: function (v) { return E.big(v * 1000); }, f: F.spct(1), span: 4, items: R.map(function (r) { return { n: r.n, s: r.v, v: r.y1p, t: 'In the last month: ' + sgn(r.m1, 1) + ' thousand\nOver three months, a month: ' + sgn(r.m3, 1) + ' thousand' }; }) },
        B.length > 24 ? { type: 'hist', w: 6, title: 'Share of industries adding jobs', read: 'Counted over three months. Under half, more industries cut than hire.', f: F.pct(0), yoy: true, lines: [{ v: 50, n: 'Half' }], series: [{ n: 'Adding jobs', p: B }] } : null,
        P.length > 24 ? { type: 'hist', w: 6, title: 'All jobs, in millions', f: F.n(1), yoy: 'pct', series: [{ n: 'Jobs', p: P.filter(function (r) { return r[0] >= '1990'; }).map(function (r) { return [r[0], r[1] / 1000]; }) }] } : null] };
  } }));

  /* Inflation: what is dear, and is it still speeding up? */
  E.add('inflation.html', need({ docs: ['data/inflation-breakdown.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return r.leaf && num(r.yoy) != null && num(r.m3) != null; }), A = {}; (d.rows || []).forEach(function (r) { A[r.c] = r; }); var h = A.SA0, core = A.SA0L1E; if (!h || R.length < 12) return null;
    var pts = R.map(function (r) { return { n: r.n, x: r.yoy, y: r.m3 - r.yoy, l: Math.abs(r.yoy) > 6 || Math.abs(r.m3 - r.yoy) > 8 ? 2 : 1, c: r.yoy > 3 && r.m3 > r.yoy ? 'dn' : r.yoy <= 3 && r.m3 <= r.yoy ? 'up' : 'mute', t: 'Change on a year: ' + fmt(r.yoy, 1) + '%\nPace of the last three months: ' + fmt(r.m3, 1) + '% a year' }; }).concat([{ n: 'All items', x: h.yoy, y: h.m3 - h.yoy, l: 9, spx: true, us: 1 }]);
    var hot = R.filter(function (r) { return r.yoy > 3; }), worse = hot.filter(function (r) { return r.m3 > r.yoy; }), L = d.lines || {};
    return { asOf: d.newest, sla: 80, read: 'Prices rose ' + fmt(h.yoy, 1) + '% in a year' + (core ? ' and ' + fmt(core.yoy, 1) + '% without food and energy' : '') + '. ' + hot.length + ' of ' + R.length + ' items rose more than 3%, and ' + worse.length + ' of those are still speeding up.',
      panels: [{ type: 'quad', w: 7, title: 'How dear, and which way it is going', read: 'Right is a bigger rise on the year; up means the last three months ran faster than the year.', x: { label: 'Change on a year, %', f: F.pct(0), ref: 3 }, y: { label: 'Last three months against the year, points', f: F.s(0), ref: 0 }, corners: ['Mild but speeding up', 'High and speeding up', 'Mild and slowing', 'High but slowing'], bad: 'tr', good: 'bl', pts: pts },
        { type: 'hist', w: 5, title: 'Since 1977', f: F.pct(1), bad: true, yoy: true, lines: [{ v: 2, n: 'The Fed\u2019s aim' }], series: [{ n: 'All items', p: dates(L.SA0) }, { n: 'Without food and energy', p: dates(L.SA0L1E), thin: true }] }] };
  } }));

  /* GDP: what added up to the last quarter's growth? */
  E.add('gdp.html', need({ docs: ['data/gdp-breakdown.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return r.lv === 0 && num(r.v) != null; }), G = d.gdp; if (!G || R.length < 4) return null; var P = R.slice().sort(byDesc('v')), up = P[0], dn = P[P.length - 1];
    return { asOf: day(G.q), sla: 185, read: 'The US economy grew at a ' + fmt(G.v, 1) + '% yearly pace in ' + per(G.q) + ', ' + fmt(G.yoy, 1) + '% on a year earlier. ' + up.n + ' added the most (' + sgn(up.v, 2) + ' points)' + (dn.v < 0 ? ' and ' + dn.n.toLowerCase() + ' took away the most (' + sgn(dn.v, 2) + ').' : '; nothing took away from it.'),
      panels: [{ type: 'water', w: 7, h: 290, title: 'What added up to ' + fmt(G.v, 1) + '%', read: 'Each step is what one part of the economy added or took away, in points.', f: F.s(2), totalLabel: 'Growth', legs: P.map(function (r) { return { n: r.n, v: r.v, t: 'The quarter before: ' + sgn(r.prev, 2) + '\nAverage since 1996: ' + sgn(r.long, 2) }; }) },
        { type: 'hist', w: 5, title: 'Growth on a year earlier since 1948', f: F.pct(1), yoy: true, lines: [{ v: 0, n: 'No growth' }], series: [{ n: 'Real GDP', p: dates(d.yoy) }] }] };
  } }));

  /* World growth: who grows, who shrinks, who is speeding up? */
  E.add('world-growth.html', need({ docs: ['data/world-growth.json', GEO, CODES], view: function (d, g, c) {
    var A = d.rows || [], R = A.filter(function (r) { return !r.group && num(r.yy) != null; }), us = A.filter(function (r) { return r.a === 'USA'; })[0], wd = A.filter(function (r) { return r.a === 'G20'; })[0]; if (!us || R.length < 10) return null;
    var S = R.filter(function (r) { return num(r.yy_1y) != null; }), fast = count(S, function (r) { return r.yy > r.yy_1y; }), sh = R.filter(function (r) { return r.yy < 0; }).sort(byAsc('yy')), T = R.slice().sort(byDesc('yy')), L = d.lines || {};
    return { asOf: day(d.newest), sla: 200, read: 'The US economy is ' + fmt(us.yy, 1) + '% larger than a year ago' + (wd ? ', the G20 together ' + fmt(wd.yy, 1) + '%' : '') + '. ' + fast + ' of ' + S.length + ' countries grow faster than a year earlier; ' + (sh.length ? names(sh) + (sh.length > 3 ? ' and ' + (sh.length - 3) + ' more shrink.' : sh.length === 1 ? ' shrinks.' : ' shrink.') : 'none shrinks.'),
      panels: [world(g, c, { title: 'Growth on a year earlier', read: 'Green grows, red shrinks.', label: 'Growth', f: F.pct(1), mid: 0, span: 5, rows: R.map(function (r) { return { id: r.a, n: r.n, v: r.yy, t: 'A year earlier: ' + fmt(r.yy_1y, 1) + '%\n' + per(r.q) }; }) }),
        { type: 'quad', w: 5, title: 'Fast or slow, and which way', x: { label: 'Growth on a year, %', f: F.pct(0), ref: wd ? wd.yy : 2 }, y: { label: 'Change from a year earlier, points', f: F.s(0), ref: 0 }, corners: ['Slow, picking up', 'Fast, picking up', 'Slow, fading', 'Fast, fading'], good: 'tr', bad: 'bl', pts: S.map(function (r) { return { n: r.n, x: r.yy, y: r.yy - r.yy_1y, l: BIG[r.a] || 1, us: 1, spx: r.a === 'USA' }; }) },
        { type: 'hist', w: 12, title: 'The US and the G20', f: F.pct(1), yoy: true, lines: [{ v: 0, n: 'No growth' }], series: [{ n: 'United States', p: line((L.USA || {}).yy) }, { n: 'G20', p: line((L.G20 || {}).yy), thin: true }] }] };
  } }));

  /* World inflation: where are prices rising fast, and does the central bank pay more than that? */
  E.add('world-inflation.html', need({ docs: ['data/world-inflation.json', GEO, CODES], view: function (d, g, c) {
    var A = d.rows || [], R = A.filter(function (r) { return num(r.cpi) != null && r.a !== 'XM'; }), us = A.filter(function (r) { return r.a === 'US'; })[0]; if (!us || R.length < 10) return null;
    var mid = median(R.map(function (r) { return r.cpi; })), Y = R.filter(function (r) { return num(r.cpi_1y) != null; }), up = count(Y, function (r) { return r.cpi > r.cpi_1y; }), Q = A.filter(function (r) { return num(r.cpi) != null && num(r.real) != null && !r.euro; }), T = R.slice().sort(byDesc('cpi')), L = (d.lines || {}).US || {}, loose = count(Q, function (r) { return r.real < 0; });
    return { asOf: d.newest, sla: 80, read: 'The middle country\u2019s prices rise ' + fmt(mid, 1) + '% a year, and ' + up + ' of ' + Y.length + ' have more inflation than a year ago. The US has ' + fmt(us.cpi, 1) + '%; the highest is ' + T[0].n + ' with ' + fmt(T[0].cpi, 1) + '%. ' + loose + ' of ' + Q.length + ' central banks pay less than inflation.',
      panels: [world(g, c, { title: 'Inflation by country', read: 'Red is above 2%, the usual aim; green is below.', label: 'Prices on a year', f: F.pct(1), mid: 2, span: 6, bad: true, rows: R.map(function (r) { return { id: r.a, n: r.n, v: r.cpi, t: 'A year earlier: ' + fmt(r.cpi_1y, 1) + '%' + (num(r.rate) != null ? '\nCentral bank rate: ' + fmt(r.rate, 2) + '%' : '') + '\n' + nice(r.m) }; }) }),
        { type: 'quad', w: 5, title: 'Inflation against the rate after inflation', read: 'Under the line, savers lose to prices.', x: { label: 'Inflation, %', f: F.pct(0), ref: 2, hi: Math.min(16, Math.max(10, E.q(Q.map(function (r) { return r.cpi; }), 0.96))) }, y: { label: 'Central bank rate less inflation, points', f: F.s(0), ref: 0 }, corners: ['Low inflation, tight', 'High inflation, tight', 'Low inflation, easy', 'High inflation, easy'], bad: 'br', pts: Q.map(function (r) { return { n: r.n, x: r.cpi, y: r.real, l: BIG[r.a] || 1, us: 1, spx: r.a === 'US' }; }) },
        { type: 'hist', w: 12, title: 'US inflation and the Fed\u2019s rate since 1960', f: F.pct(1), bad: true, yoy: true, series: [{ n: 'Inflation', p: line(L.cpi) }, { n: 'Fed\u2019s rate', p: line(L.rate), thin: true }] }] };
  } }));

  /* World confidence: where are people and companies gloomy? */
  E.add('world-confidence.html', need({ docs: ['data/world-confidence.json', GEO, CODES], view: function (d, g, c) {
    var R = (d.rows || []).filter(function (r) { return r.cons && num(r.cons.pct) != null; }), us = R.filter(function (r) { return r.c === 'USA'; })[0], W = d.world || [], Q = R.filter(function (r) { return r.bus && num(r.bus.pct) != null; }); if (R.length < 8) return null;
    var gl = count(R, function (r) { return r.cons.pct <= 20; }), last = W[W.length - 1] || [];
    return { asOf: d.newest, sla: 80, read: 'Shoppers in ' + gl + ' of ' + R.length + ' countries are in the gloomiest fifth of their own history.' + (us ? ' US shoppers rank ' + us.cons.pct + ' of 100' + (us.bus ? ', US companies ' + us.bus.pct : '') + '.' : '') + (num(last[1]) != null ? ' The middle country ranks ' + last[1] + ' for shoppers and ' + last[2] + ' for companies.' : ''),
      panels: [world(g, c, { title: 'How cheerful shoppers are', read: 'Each country against its own past since 2001: 0 is the gloomiest month, 100 the most cheerful.', label: 'Shoppers rank', f: F.n(0), mid: 50, span: 50, ends: ['gloomiest', 'most cheerful'], rows: R.map(function (r) { return { id: r.c, n: r.n, v: r.cons.pct, t: 'A year earlier: ' + r.cons.pct_1y + (r.bus && num(r.bus.pct) != null ? '\nCompanies: ' + r.bus.pct : '') }; }) }),
        { type: 'quad', w: 5, title: 'Shoppers and companies', x: { label: 'Shoppers, rank in own history', f: F.n(0), ref: 50, lo: 0, hi: 100 }, y: { label: 'Companies, rank in own history', f: F.n(0), ref: 50, lo: 0, hi: 100 }, corners: ['Only companies cheerful', 'Both cheerful', 'Both gloomy', 'Only shoppers cheerful'], good: 'tr', bad: 'bl', pts: Q.map(function (r) { return { n: r.n, x: r.cons.pct, y: r.bus.pct, l: BIG[r.c] || 1, us: 1, spx: r.c === 'USA' }; }) },
        { type: 'hist', w: 12, title: 'The middle country', f: F.n(0), yoy: true, lo: 0, hi: 100, lines: [{ v: 50, n: 'Usual' }], series: [{ n: 'Shoppers', p: W.map(function (r) { return [r[0] + '-01', num(r[1])]; }) }, { n: 'Companies', p: W.map(function (r) { return [r[0] + '-01', num(r[2])]; }), thin: true }] }] };
  } }));

  /* Yield curves: where is money lent for long paid less than money lent for short? */
  function at(p, t) { for (var i = 0; i < (p || []).length; i++) if (p[i][0] === t) return num(p[i][1]); return null; }
  /* Forward rates: which central banks are priced to raise, which to cut? */
  function fwd(p) { var a = at(p, 1), b = at(p, 2); return a == null || b == null ? null : (Math.pow(1 + b / 100, 2) / (1 + a / 100) - 1) * 100 - a; }
  E.add('forwards.html', need({ docs: ['data/world-curves.json', GEO, CODES], view: function (d, g, c) {
    var R = (d.curves || []).map(function (r) { var v = fwd(r.now); return { id: r.cc, n: r.n, v: v, p: fwd(r.ago), t: '1-year rate now: ' + fmt(at(r.now, 1), 2) + '%\nPriced for a year from now: ' + fmt((at(r.now, 1) || 0) + (v || 0), 2) + '%' }; }).filter(function (r) { return r.v != null; }); if (R.length < 8) return null;
    var us = R.filter(function (r) { return r.id === 'US'; })[0], up = count(R, function (r) { return r.v > 0.05; }), dn = count(R, function (r) { return r.v < -0.05; }), T = R.slice().sort(byDesc('v')), rest = T.filter(function (r) { return r !== us; });
    return { asOf: d.as_of, sla: 6, read: 'Government bonds price higher one-year rates a year from now in ' + up + ' of ' + R.length + ' countries and lower ones in ' + dn + '.' + (us ? ' For the US they price ' + sgn(us.v, 2) + ' points.' : '') + ' The largest rise is priced in ' + T[0].n + ' (' + sgn(T[0].v, 2) + '), the largest cut in ' + T[T.length - 1].n + ' (' + sgn(T[T.length - 1].v, 2) + ').',
      panels: [world(g, c, { title: 'Change in the one-year rate that bonds price for the next year', read: 'Red: higher rates are priced. Green: lower. What is priced often does not happen.', label: 'Priced change', f: F.s(2), mid: 0, span: 1, bad: true, rows: R }),
        { type: 'rank', w: 5, title: 'Largest rise first', ringLabel: 'Priced a year ago', f: F.s(2), base: 0, noCut: true, color: 'acc', rows: (us ? [{ n: us.n, v: us.v, p: us.p, c: 'spx', t: us.t }] : []).concat(rest.length > 24 ? rest.slice(0, 12).concat(rest.slice(-12)) : rest), note: rest.length > 24 ? 'The twelve largest rises and the twelve largest cuts.' : '' }] };
  } }));

  /* Currency value: which currencies are dear against their own past? */
  E.add('fx-value.html', need({ docs: ['data/fx-value.json', GEO, CODES], view: function (d, g, c) {
    var R = (d.rows || []).filter(function (r) { return num(r.gap10) != null; }), us = R.filter(function (r) { return r.c === 'US'; })[0]; if (!us || R.length < 10) return null;
    var T = R.slice().sort(byDesc('gap10')), dear = count(R, function (r) { return r.gap10 >= 10; }), ch = count(R, function (r) { return r.gap10 <= -10; }), q2 = R.filter(function (r) { return num(r.real12) != null; });
    return { asOf: d.newest, sla: 80, read: 'After inflation the dollar is ' + fmt(Math.abs(us.gap10), 0) + '% ' + (us.gap10 >= 0 ? 'dearer' : 'cheaper') + ' than its ten-year average. ' + dear + ' of ' + R.length + ' currencies are 10% or more dear and ' + ch + ' as much cheap: the dearest is ' + T[0].n + '\u2019s (' + sgn(T[0].gap10, 0) + '%), the cheapest ' + T[T.length - 1].n + '\u2019s (' + sgn(T[T.length - 1].gap10, 0) + '%).',
      panels: [world(g, c, { title: 'Dear or cheap against the last ten years', read: 'Red is dear, green is cheap, after inflation and against the country\u2019s trading partners.', label: 'Against its ten-year average', f: F.spct(0), mid: 0, span: 20, bad: true, rows: R.map(function (r) { return { id: r.c, n: r.n, v: r.gap10, t: 'A year earlier: ' + sgn(r.gap10_1y, 0) + '%\nRank in its history: ' + r.pct + ' of 100' }; }) }),
        { type: 'quad', w: 5, title: 'Value, and which way it is moving', x: { label: 'Against its ten-year average, %', f: F.spct(0), ref: 0 }, y: { label: 'Change on a year after inflation, %', f: F.spct(0), ref: 0 }, corners: ['Cheap and rising', 'Dear and rising', 'Cheap and falling', 'Dear and falling'], good: 'tl', bad: 'br', pts: q2.map(function (r) { return { n: r.n, x: r.gap10, y: r.real12, l: BIG[r.c] || 1, us: 1, spx: r.c === 'US' }; }) },
        { type: 'hist', w: 12, title: 'The dollar after inflation', f: F.n(0), yoy: 'pct', neutral: true, series: [{ n: 'Dollar', p: line(((d.lines || {}).US || {}).real_long || ((d.lines || {}).US || {}).real) }] }] };
  } }));

  /* Credit cycle: where did borrowing run ahead of the economy? */
  E.add('credit-cycle.html', need({ docs: ['data/credit-cycle.json', GEO, CODES], view: function (d, g, c) {
    var R = (d.rows || []).filter(function (r) { return num(r.gap) != null; }), us = R.filter(function (r) { return r.a === 'US'; })[0], K = R.filter(function (r) { return r.a !== 'XM'; }); if (!us || R.length < 10) return null;
    var T = K.slice().sort(byDesc('gap')), warn = count(K, function (r) { return r.gap >= 10; }), bl = count(K, function (r) { return r.gap >= 2 && r.gap < 10; }), P = line(((d.hist || {}).US || {}).gap);
    return { asOf: day(d.newest), sla: 290, read: (warn ? warn + ' of ' + K.length + ' countries stand' : 'None of ' + K.length + ' countries stands') + ' above 10, the line that came before many banking crises; ' + bl + ' are building up. The most stretched is ' + T[0].n + ' (' + sgn(T[0].gap, 1) + '). US borrowing is ' + fmt(Math.abs(us.gap), 1) + ' points of GDP ' + (us.gap < 0 ? 'below' : 'above') + ' its long-run trend.',
      panels: [world(g, c, { title: 'Borrowing against its long-run trend', read: 'Points of GDP. Red ran ahead of the economy, green fell behind.', label: 'Credit gap', f: F.s(0), mid: 0, span: 15, bad: true, rows: K.map(function (r) { return { id: r.a, n: r.n, v: r.gap, t: 'Change on a year: ' + sgn(r.gap_c4, 1) + '\nBorrowing: ' + fmt(r.ratio, 0) + '% of GDP\nHighest: ' + sgn(r.gap_max, 1) + ' in ' + per(r.gap_max_q) }; }) }),
        { type: 'quad', w: 5, title: 'How stretched, and still growing?', x: { label: 'Credit gap, points of GDP', f: F.s(0), ref: 2 }, y: { label: 'Change on a year, points', f: F.s(0), ref: 0 }, corners: ['Low, but rising', 'Stretched and rising', 'Low and falling', 'Stretched, falling'], bad: 'tr', good: 'bl', pts: R.filter(function (r) { return num(r.gap_c4) != null; }).map(function (r) { return { n: r.n, x: r.gap, y: r.gap_c4, l: BIG[r.a] || 1, us: 1, spx: r.a === 'US' }; }) },
        P.length > 20 ? { type: 'hist', w: 12, title: 'US borrowing against its trend', f: F.s(1), bad: true, yoy: true, lines: [{ v: 10, n: 'Warning line', c: 'dn' }, { v: 0, n: 'Trend' }], series: [{ n: 'United States', p: P }] } : null] };
  } }));

  /* Central bank speeches: who talks of higher rates, who of lower? */
  E.add('cb-tone.html', need({ docs: ['data/cb-tone.json', GEO, CODES], view: function (d, g, c) {
    var R = (d.rows || []).filter(function (r) { return num(r.tone3) != null && !r.stale; }), fed = (d.rows || []).filter(function (r) { return r.b === 'FED'; })[0]; if (R.length < 6) return null;
    var T = R.slice().sort(byDesc('tone3')), hk = count(R, function (r) { return r.tone3 > 0.1; }), dv = count(R, function (r) { return r.tone3 < -0.1; }), Y = d.years || {}, yr = function (o) { return Object.keys(o || {}).sort().filter(function (k) { return num(o[k]) != null; }).map(function (k) { return [k === String(d.newest || '').slice(0, 4) ? String(d.newest).slice(0, 7) : k + '-12', o[k]]; }); }, P = yr(Y.FED);
    return { asOf: d.newest, sla: 120, read: hk + ' of ' + R.length + ' central banks sound like raising rates and ' + dv + ' like cutting them.' + (fed && num(fed.tone3) != null ? ' The Fed reads ' + sgn(fed.tone3, 2) + (num(fed.tone3_y) != null ? ', ' + sgn(fed.tone3_y, 2) + ' a year earlier' : '') + '.' : '') + ' Strongest for higher rates: ' + T[0].n + '. Strongest for lower: ' + T[T.length - 1].n + '.',
      panels: [world(g, c, { title: 'What each central bank\u2019s speeches lean to', read: 'Red leans to higher rates, green to lower. From plus 1 to minus 1, over three months.', label: 'Tone', f: F.s(2), mid: 0, span: 0.8, bad: true, rows: R.filter(function (r) { return r.b !== 'ECB'; }).map(function (r) { return { id: r.area, n: r.n, v: r.tone3, t: (num(r.tone3_y) != null ? 'A year earlier: ' + sgn(r.tone3_y, 2) + '\n' : '') + plural(r.tone3_n, 'speech', 'speeches') + ' in three months' + (num(r.rate) != null ? '\nRate: ' + fmt(r.rate, 2) + '%' : '') }; }) }),
        { type: 'rank', w: 5, title: 'Strongest for higher rates first', ringLabel: 'A year earlier', f: F.s(2), base: 0, noCut: true, color: 'acc', rows: (fed && num(fed.tone3) != null ? [{ n: fed.n, v: fed.tone3, p: fed.tone3_y, c: 'spx' }] : []).concat(T.filter(function (r) { return r.b !== 'FED'; }).slice(0, 24).map(function (r) { return { n: r.n, v: r.tone3, p: num(r.tone3_y) }; })) },
        P.length > 12 ? { type: 'hist', w: 12, title: 'The Fed\u2019s speeches against all central banks, year by year since ' + P[0][0].slice(0, 4), read: 'Above zero they lean to higher rates, under zero to lower.', f: F.s(2), yoy: true, lines: [{ v: 0, n: 'Even' }], series: [{ n: 'Fed', p: P, c: 'spx' }, { n: 'All banks', p: yr(Y.global), c: 'acc' }] } : null] };
  } }));

  /* Central banks: who raises, who cuts, and does the rate beat inflation? */
  E.add('central-banks.html', need({ docs: ['data/central-banks.json', GEO, CODES], view: function (d, g, c) {
    var A = d.rows || [], R = A.filter(function (r) { return num(r.chg_12m) != null; }), us = A.filter(function (r) { return r.area === 'US'; })[0], ecb = A.filter(function (r) { return r.area === 'XM' || /Euro/.test(r.country); })[0]; if (R.length < 8) return null;
    var up = count(R, function (r) { return r.chg_12m > 0; }), dn = count(R, function (r) { return r.chg_12m < 0; }), Q = A.filter(function (r) { return num(r.cpi) != null && num(r.rate) != null; }), lose = count(Q, function (r) { return r.rate < r.cpi; });
    var ag = d.aggregates || {}, G = ag.rows || [], J = function (k) { return (ag.fields || []).indexOf(k); }, col = function (k) { var i = J(k); return i < 0 ? [] : G.map(function (q) { return [q[0], num(q[i])]; }).filter(function (q) { return q[1] != null; }); };
    var tip = function (r) { return 'Rate: ' + fmt(r.rate, 2) + '%' + (r.last_move ? '\nLast move: ' + sgn(r.last_move.bp, 0) + ' hundredths of a point on ' + nice(r.last_move.date) : '') + (num(r.cpi) != null ? '\nInflation: ' + fmt(r.cpi, 1) + '%' : ''); };
    var M = R.filter(function (r) { return r !== ecb; }).map(function (r) { return { id: r.iso3 || r.area, n: r.country, v: r.chg_12m / 100, t: tip(r) }; }); if (ecb && num(ecb.chg_12m) != null) (d.euro_members || []).forEach(function (m) { M.push({ id: m, n: ((c || {}).names || {})[m] || m, v: ecb.chg_12m / 100, t: 'Set by the European Central Bank\n' + tip(ecb) }); });
    return { asOf: d.as_of, sla: 21, read: 'Over a year ' + up + ' of ' + R.length + ' central banks raised and ' + dn + ' cut.' + (us && num(us.chg_12m) != null ? ' The Fed moved by ' + sgn(us.chg_12m / 100, 2) + ' points to ' + fmt(us.rate, 2) + '%.' : '') + ' ' + lose + ' of ' + Q.length + ' pay less than inflation.',
      panels: [world(g, c, { title: 'Change in the policy rate over a year', read: 'Red raised, green cut. Points.', label: 'Change', f: F.s(2), mid: 0, span: 2, bad: true, rows: M }),
        { type: 'quad', w: 5, title: 'The rate against inflation', read: 'Above zero, money in the bank gains on prices.', x: { label: 'Inflation, %', f: F.pct(0), hi: Math.min(16, Math.max(8, E.q(Q.map(function (r) { return r.cpi; }), 0.95))) }, y: { label: 'Rate less inflation, points', f: F.s(0), ref: 0 }, pts: Q.map(function (r) { return { n: r.country, x: r.cpi, y: r.rate - r.cpi, l: BIG[r.iso3] || BIG[r.area] || 1, us: 1, spx: r.area === 'US', c: r.rate < r.cpi ? 'dn' : 'up' }; }) }].concat(G.length > 60 ? [
        { type: 'hist', w: 6, title: 'The rate in the middle of all central banks', read: 'Half of them charge more, half less.', f: F.pct(1), bad: true, yoy: true, series: [{ n: 'Middle rate', p: col('median_rate') }] },
        { type: 'hist', w: 6, title: 'Share of central banks above their rate of a year before', read: 'Over half: money is getting dearer in most of the world.', f: F.pct(0), bad: true, yoy: true, lines: [{ v: 50, n: 'Half' }], series: [{ n: 'Raised', p: G.map(function (q) { return [q[0], num(q[J('banks_12m')]) >= 10 ? 100 * q[J('higher_12m')] / q[J('banks_12m')] : null]; }).filter(function (q) { return q[1] != null; }) }] }] : []) };
  } }));

  /* Forecasts: where does the IMF see growth? */
  E.add('econ-forecasts.html', need({ docs: ['data/econ-forecasts.json', GEO, CODES], view: function (d, g, c) {
    var R = ((d.imf || {}).rows || []).filter(function (r) { return r.kind === 'country' && r.v && r.v.NGDP_RPCH && num(r.v.NGDP_RPCH.now) != null; }), us = R.filter(function (r) { return r.id === 'USA'; })[0], y = d.year; if (R.length < 30 || !us) return null;
    var G = function (r) { return num(r.v.NGDP_RPCH.now); }, P = function (r) { return num(r.v.NGDP_RPCH.prev); }, B = R.filter(function (r) { return r.ppp_bn > 1500 && r.v.PCPIPCH && num(r.v.PCPIPCH.now) != null; }), fast = count(B, function (r) { return G(r) > P(r); }), sh = R.filter(function (r) { return G(r) < 0; }), S = d.spf || {}, rc = dates(S.recession_next_q);
    return { asOf: d.generated, sla: 4, read: 'The IMF expects the US to grow ' + fmt(G(us), 1) + '% in ' + y + ', after ' + fmt(P(us), 1) + '% the year before. Of the ' + B.length + ' largest economies ' + fast + ' are expected to speed up' + (sh.length ? '; ' + plural(sh.length, 'country', 'countries') + ' in the world to shrink.' : '; none in the world to shrink.'),
      panels: [world(g, c, { title: 'Growth the IMF expects in ' + y, read: 'Green grows, red shrinks.', label: 'Growth in ' + y, f: F.pct(1), mid: 0, span: 6, rows: R.map(function (r) { return { id: r.id, n: r.name, v: G(r), t: 'The year before: ' + fmt(P(r), 1) + '%' + (r.v.PCPIPCH ? '\nInflation: ' + fmt(num(r.v.PCPIPCH.now), 1) + '%' : '') }; }) }),
        { type: 'quad', w: 5, title: 'Growth and inflation expected, largest economies', x: { label: 'Inflation in ' + y + ', %', f: F.pct(0), hi: 9 }, y: { label: 'Growth in ' + y + ', %', f: F.pct(0) }, s: { label: 'Size', f: function (v) { return money(v * 1e9); } }, pts: B.map(function (r) { return { n: r.name, x: num(r.v.PCPIPCH.now), y: G(r), s: r.ppp_bn, l: BIG[r.id] || 1, us: 1, spx: r.id === 'USA' }; }) },
        rc.length > 40 ? { type: 'hist', w: 12, title: 'Chance of a shrinking US economy next quarter, asked of forecasters since 1968', f: F.pct(0), bad: true, yoy: true, series: [{ n: 'Chance', p: rc }] } : null] };
  } }));

  /* City and state bonds: who has to pay more, and what do they yield over time? */
  E.add('munis.html', need({ docs: ['data/muni-book.json', US], view: function (d, g) {
    var K = d.state_cols || [], i = function (k) { return K.indexOf(k); }, R = (d.states || []).filter(function (r) { return num(r[i('gap10_bp')]) != null && r[i('bonds')] >= 5 && /^[A-Z]{2}$/.test(r[i('code')]); }).map(function (r) { return { id: r[i('code')], n: r[i('name')], v: r[i('gap10_bp')] / 100, t: 'Yield of its 8 to 12-year bonds: ' + fmt(r[i('y10')], 2) + '%\n' + plural(r[i('bonds')], 'bond') + ' in the fund' }; }), H = (d.history || []).map(function (r) { return [r[0], num(r[5])]; }).filter(function (r) { return r[1] != null; }), rt = (d.ratios || {})['10']; if (R.length < 10 || !H.length) return null;
    var T = R.slice().sort(byDesc('v')), y = H[H.length - 1][1];
    return { asOf: d.as_of, sla: 8, read: 'A 10-year city or state bond pays ' + fmt(y, 2) + '% free of federal tax' + (num(rt) != null ? ', ' + fmt(rt, 0) + '% of what the Treasury pays' : '') + '. ' + T[0].n + ' has to pay the most over the average (' + sgn(T[0].v, 2) + ' points) and ' + T[T.length - 1].n + ' the least (' + sgn(T[T.length - 1].v, 2) + ').',
      panels: [g ? { type: 'map', w: 7, geo: g, title: 'What each state pays over the average', read: 'Points on bonds due in 8 to 12 years. Red pays more, green less.', label: 'Against all munis', f: F.s(2), mid: 0, span: 0.3, bad: true, rows: R } : { type: 'rank', w: 7, title: 'What each state pays over the average', f: F.s(2), rows: T.slice(0, 24) },
        { type: 'hist', w: 5, title: '10-year yield', f: F.pct(2), bad: true, yoy: true, series: [{ n: '10-year muni', p: H }] }] };
  } }));

  /* Crops: which harvests are tight, and has the price noticed? */
  E.add('crops.html', need({ docs: ['data/crop-book.json', 'data/crop-book/c/corn.json', 'data/crop-book/c/wheat.json', 'data/crop-book/c/soybeans.json', 'data/crop-book/c/rice.json'], view: function (d, c1, c2, c3, c4) {
    var CL = ['warn', 'acc', 'up', 'violet'], LN = [c1, c2, c3, c4].map(function (c, i) { return { n: c ? c.n : '', c: CL[i], p: ((c || {}).rows || []).filter(function (r) { return num(r.stu_xc) != null; }).map(function (r) { return [r.y + '-12', r.stu_xc]; }) }; }).filter(function (q) { return q.p.length > 20; });
    var R = (d.board || []).filter(function (r) { return num(r.rank_xc) != null; }), Q = R.filter(function (r) { return num(r.price_yoy) != null; }); if (R.length < 5) return null; var T = R.slice().sort(byAsc('rank_xc')), tight = count(R, function (r) { return r.rank_xc <= 33; }), dr = count(R, function (r) { return r.stu_xc_chg < 0; });
    return { asOf: d.usda_month, sla: 80, read: 'Stocks are in the tightest third of their history for ' + tight + ' of ' + R.length + ' crops, and smaller than a year ago for ' + dr + '. The tightest is ' + T[0].n.toLowerCase() + ': ' + fmt(T[0].stu_xc, 1) + '% of a year\u2019s use outside China.',
      panels: [Q.length > 4 ? { type: 'quad', w: 7, title: 'Tight or plenty, and what the price did', read: 'Left is tight against the years since 1996.', x: { label: 'Stocks against use, rank in own history (0 = tightest)', f: F.n(0), ref: 50, lo: 0, hi: 100 }, y: { label: 'Price on a year, %', f: F.spct(0), ref: 0 }, corners: ['Tight and dearer', 'Plenty, yet dearer', 'Tight, yet cheaper', 'Plenty and cheaper'], pts: Q.map(function (r) { return { n: r.n, x: r.rank_xc, y: r.price_yoy, l: 3, c: r.rank_xc <= 33 ? 'warn' : 'acc' }; }) } : null,
        { type: 'rank', w: 5, title: 'Stocks as a share of a year\u2019s use, tightest first', read: 'Outside China, which holds large stocks it does not sell.', ringLabel: 'A year earlier', f: F.pct(1), base: 0, noCut: true, color: 'acc', rows: T.map(function (r) { return { n: r.n, v: r.stu_xc, p: num(r.stu_xc_chg) == null ? null : r.stu_xc - r.stu_xc_chg, t: 'Rank in its history: ' + fmt(r.rank_xc, 0) + ' of 100' }; }) },
        LN.length ? { type: 'hist', w: 12, title: 'Stocks as a share of a year\u2019s use since ' + LN[0].p[0][0].slice(0, 4), read: 'Outside China, harvest years. The lower, the less there is to fall back on.', f: F.pct(0), yoy: true, series: LN } : null] };
  } }));
})(window);
