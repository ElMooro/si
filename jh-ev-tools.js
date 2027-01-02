/* jh-reskin-skip
 * jh-ev-tools.js - views for the stock, fund and tool pages that opened on a table (see jh-engine-view.js).
 * Khalid, 2027-01-01: "add through out my system all the visuals that would improve its different engines and pages". */
(function (w) {
  'use strict';
  var E = w.JHEngineView; if (!E) return;
  var F = E.F, num = E.num, fmt = E.fmt, sgn = E.sgn, money = E.money, byDesc = E.byDesc, byAsc = E.byAsc, plural = E.plural, list = E.list, median = E.median;
  function need(s) { var v = s.view; s.view = function (a) { return a ? v.apply(null, arguments) : null; }; return s; }
  function count(a, f) { return a.filter(f).length; }
  function p100(v) { v = num(v); return v == null ? null : v * 100; }
  var MN = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  function mon(s) { s = String(s || ''); return MN[+s.slice(5, 7) - 1] + ' ' + s.slice(0, 4); }
  function day(s) { s = String(s || ''); return s.length < 10 ? 'not given' : MN[+s.slice(5, 7) - 1].slice(0, 3) + ' ' + +s.slice(8, 10) + ', ' + s.slice(0, 4); }
  function uniq(a) { return a.filter(function (x, i) { return a.indexOf(x) === i; }); }
  /* a company's name without its legal ending, and a group's name inside a sentence */
  function co(s) { s = String(s || ''); if (s === s.toUpperCase() && s.length > 5) s = s.toLowerCase().replace(/(^|[\s-])([a-z])/g, function (m, a, b) { return a + b.toUpperCase(); }); return s.replace(/,? (Inc|Corp|Corporation|Incorporated|Company|Co|Ltd|plc|PLC|N\.V)\.?(,.*)?$/i, '').replace(/^The /, '').replace(/\.$/, ''); }
  function lc(s) { s = String(s); return /^(Brent|US |U\.S|S&P|REIT|ETF|WTI|[A-Z][A-Z])/.test(s) ? s : s.charAt(0).toLowerCase() + s.slice(1); }
  function ind(s) { return String(s).replace(/ - /g, ' ').split(' ').map(function (x) { return /^[A-Z&]{2,}$/.test(x) ? x : x.toLowerCase(); }).join(' '); }
  function names(a, n, k, f) { return list(a.slice(0, n || 3).map(function (r) { return (f || co)(r[k || 'n']); })); }
  function M(s) { return String(s).length === 7 ? s + '-15' : s; }
  function pts(a, d, v) { return (a || []).map(function (r) { return [M(r[d]), num(r[v])]; }).filter(function (r) { return r[1] != null; }); }
  function chart(t) { return '/chart.html?symbol=' + encodeURIComponent(t); }

  /* Dividends: who pays much, and who raises it? */
  E.add('dividend-book.html', need({ docs: ['data/dividend-book.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return !r.bench && num(r.fwd_yield) > 0 && num(r.g5) != null; }), sp = (d.rows || []).filter(function (r) { return r.bench; })[0], Y = (d.breadth || []).filter(function (r) { return r.n > 50; }); if (R.length < 20 || !sp) return null;
    var both = R.filter(function (r) { return r.fwd_yield > sp.fwd_yield && r.g5 > sp.g5 && r.streak >= 10; }).sort(byDesc('fwd_yield')), l = Y[Y.length - 1] || {}, w = Y.slice().sort(byDesc('cut_pct'))[0];
    return { asOf: d.as_of, sla: 4, read: both.length + ' of ' + R.length + ' payers yield more than the S&P 500 (' + fmt(sp.fwd_yield, 1) + '%), raise faster (' + fmt(sp.g5, 1) + '% a year) and have raised ten years in a row: the highest yields are ' + names(both, 3, 't') + '. ' + fmt(l.raised_pct, 0) + '% raised in ' + l.y + ' and ' + fmt(l.cut_pct, 0) + '% cut; the worst year was ' + w.y + ' with ' + fmt(w.cut_pct, 0) + '%.',
      panels: [{ type: 'quad', w: 7, title: 'What it pays against how fast it grows', x: { label: 'Yield over the next year, %', f: F.pct(0), ref: sp.fwd_yield, lo: 0, hi: Math.max(6, E.q(R.map(function (r) { return r.fwd_yield; }), 0.98)) }, y: { label: 'Growth of the payment, % a year over five years', f: F.spct(0), ref: sp.g5, lo: E.q(R.map(function (r) { return r.g5; }), 0.03), hi: E.q(R.map(function (r) { return r.g5; }), 0.96) }, corners: ['Pays little, grows fast', 'Pays well, grows fast', 'Pays little, grows slowly', 'Pays well, grows slowly'], good: 'tr', legend: [['Raised ten years in a row or longer', 'up'], ['Shorter', 'mute']], pts: R.map(function (r) { return { n: r.t, tk: r.t, x: r.fwd_yield, y: r.g5, l: both.indexOf(r) >= 0 ? 5 : r.fwd_yield > 6 ? 3 : 0, c: r.streak >= 10 ? 'up' : 'mute', t: r.name + '\n' + plural(r.streak, 'year') + ' of raises in a row\nCut ' + plural(r.cuts || 0, 'time') }; }).concat([{ n: 'S&P 500', x: sp.fwd_yield, y: sp.g5, l: 9, spx: true }]) },
        { type: 'hist', w: 5, title: 'Share of companies that cut the payment', f: F.pct(0), bad: true, series: [{ n: 'Cut', p: Y.map(function (r) { return [r.y + '-07-01', num(r.cut_pct)]; }), c: 'dn' }] }] };
  } }));

  /* Debt due: who can't pay from what it has? */
  E.add('debt-due.html', need({ docs: ['data/debt-due.json', 'data/debt-due/history.json'], view: function (d, h) {
    var R = (d.board || []).filter(function (r) { return num(r.cover) != null && r.due > 5e8; }).sort(byAsc('cover')), sp = d.sp500 || {}, S = R.filter(function (r) { return r.cover < 1; }), H = (h && h.months) || []; if (R.length < 10) return null;
    return { asOf: d.generated_at, sla: 4, read: sp.squeeze + ' of ' + sp.n + ' companies can\u2019t pay the debt due within a year from their cash and a year of cash flow. ' + (S.length ? 'The shortest: ' + names(S, 3, 'name') + '. ' : '') + 'The S&P 500 as a whole has ' + fmt(sp.cover, 1) + ' times what is due.',
      panels: [{ type: 'rank', w: 7, title: 'Money on hand for each dollar due, shortest first', read: 'Cash and a year of cash flow against the debt due within a year. Under 1 it has to borrow or sell.', f: F.x(1), ref: 1, refLabel: 'Just enough', base: 0, max: 4, rows: [{ n: 'S&P 500', v: sp.cover, spx: true }].concat(R.slice(0, 20).map(function (r) { return { n: r.name, tk: r.t, v: r.cover, c: r.cover < 1 ? 'dn' : r.cover < 1.5 ? 'warn' : 'acc', t: 'Due: ' + money(r.due) + '\nCash: ' + money(r.liquid) + '\nA year of cash flow: ' + money(r.ocf4) }; })) },
        { type: 'hist', w: 5, title: 'Share of companies that could not pay', f: F.pct(0), bad: true, series: [{ n: 'Could not pay', p: H.map(function (r) { return [M(r[0]), p100(r[4])]; }).filter(function (r) { return r[1] != null; }), c: 'dn' }] }] };
  } }));

  /* Value bands: cheap or dear against their own ten years? */
  E.add('value-bands.html', need({ docs: ['data/value-bands.json', 'data/value-bands/sp500.json'], view: function (d, h) {
    var R = (d.board || []).filter(function (r) { return r.st && num(r.st.avg) != null; }), s = d.sp500 || {}, me = s.standing ? p100(s.standing.pe) : null, H = (h && h.months) || [], V = R.map(function (r) { return r.st.avg * 100; }); if (R.length < 30) return null;
    var c = count(V, function (v) { return v <= 20; }), e = count(V, function (v) { return v >= 80; }), B = R.filter(function (r) { return r.sp500; }).sort(function (a, b) { return a.st.avg - b.st.avg; });
    return { asOf: d.generated_at, sla: 4, read: c + ' of ' + R.length + ' companies are in the cheapest fifth of their own ten years and ' + e + ' in the dearest. The S&P 500 costs ' + fmt(s.now && s.now.pe, 1) + ' times earnings' + (me == null ? '' : ', cheaper than in ' + fmt(100 - me, 0) + ' of 100 months of its own ten years' + (s.standing.ps >= 0.8 ? ', yet it is dear against sales' : '')) + '. Cheapest against their own past: ' + names(B, 3, 'name') + '.',
      panels: [{ type: 'dist', w: 6, title: 'Where every company stands in its own ten years', label: 'Rank in its own past, from prices to earnings, sales and cash flow (0 = cheapest)', noun: 'companies', values: V, f: F.n(0), marks: s.standing ? [{ n: 'S&P 500', v: s.standing.avg * 100, spx: true }] : [], zones: [{ lo: 0, hi: 20, n: 'Cheap', c: 'up' }, { lo: 80, hi: 100, n: 'Dear', c: 'dn' }] },
        { type: 'hist', w: 6, title: 'The S&P 500\u2019s price, in years of earnings', f: F.n(1), bad: true, series: [{ n: 'S&P 500', p: H.map(function (r) { return [M(r[0]), num(r[1])]; }).filter(function (r) { return r[1] != null; }), spx: true }], lines: s.bands && s.bands.pe ? [{ v: s.bands.pe.p50, n: 'Ten-year middle' }] : [] }] };
  } }));

  /* Futures curves: which goods does the curve say are short now? */
  E.add('futures-curves.html', need({ docs: ['data/futures-curves.json', 'data/futures-curves/history.json'], view: function (d, h) {
    var R = (d.board || []).filter(function (r) { return r.today && num(r.today.carry_1y) != null; }).map(function (r) { return { n: r.name, v: p100(r.today.carry_1y), p: r.month_ago ? p100(r.month_ago.carry_1y) : null, c: r.today.carry_1y > 0 ? 'up' : 'dn', t: 'First contract: ' + fmt(r.today.f1) + ' ' + r.unit + '\nA year out: ' + fmt(r.today.f12) }; }).sort(byDesc('v')), C = ((h && h.energy) || {}).CL || []; if (R.length < 6) return null;
    var pay = R.filter(function (r) { return r.v > 0; }), cost = R.filter(function (r) { return r.v < 0; }).reverse();
    return { asOf: d.as_of, sla: 5, read: pay.length + ' of ' + R.length + ' goods cost more now than for delivery in a year, which says they are short today: most of all ' + names(pay, 3, 'n', lc) + '. The curve eats most from holders of ' + names(cost, 3, 'n', lc) + '.',
      panels: [{ type: 'rank', w: 7, title: 'What the curve pays or costs a holder over a year', read: 'Green: later delivery is cheaper, so holding pays. Red: later is dearer, so holding costs.', ringLabel: 'A month ago', f: F.spct(0), ref: 0, noCut: true, rows: R },
        C.length > 50 ? { type: 'hist', w: 5, title: 'Crude oil since 1985: today\u2019s price over delivery in three months', read: 'Above zero, oil is short now.', f: F.spct(0), yoy: true, series: [{ n: 'Crude oil', p: pts(C, 0, 2).map(function (r) { return [r[0], r[1] * 100]; }) }], lines: [{ v: 0, n: 'Even' }] } : null] };
  } }));

  /* Hedge fund crowding: which crowded stocks are already falling? */
  E.add('hf-crowding.html', need({ docs: ['data/crowding-board.json', 'data/crowding-board/history.json'], view: function (d, h) {
    var R = (d.longs || []).filter(function (r) { return num(r.exit_days) > 0 && num(r.ret3m) != null; }), S = d.summary || {}, b = S.basket_12m || {}, m = (h && h.monthly) || []; if (R.length < 20) return null;
    var fall = count(R, function (r) { return r.ret3m < 0; }), T = R.slice().sort(byDesc('score')).slice(0, 12);
    return { asOf: d.generated_at, sla: 4, read: 'The 20 stocks hedge funds crowd into most did ' + sgn(b.basket, 0) + '% in a year; the S&P 500 did ' + sgn(b.bench, 0) + '%. Of the ' + R.length + ' most crowded names, ' + fall + ' fell over three months. Most at risk: ' + names(R.slice().sort(byDesc('score')), 3, 't') + '.',
      sub: 'Holdings are from reports for ' + mon(S.period) + ', filed up to 45 days later.',
      panels: [{ type: 'quad', w: 7, title: 'How long the funds need to get out, and what the price does', read: 'To the right, a rush for the door has no room. Lower down, it may have begun.', x: { label: 'Days of trading the funds would need to sell it all', f: F.n(0), log: true }, y: { label: 'Change in three months, %', f: F.spct(0), ref: 0, hi: E.q(R.map(function (r) { return r.ret3m; }), 0.97), lo: E.q(R.map(function (r) { return r.ret3m; }), 0.02) }, corners: ['Easy to leave, rising', 'Hard to leave, rising', 'Easy to leave, falling', 'Hard to leave, falling'], bad: 'br', s: { label: 'Worth, billions', f: function (v) { return '$' + fmt(v, 0) + 'B'; } }, pts: R.map(function (r) { return { n: r.t, tk: r.t, x: r.exit_days, y: r.ret3m, s: r.mcap_bn, l: T.indexOf(r) >= 0 ? 5 : r.sp ? 1 : 0, c: r.ret3m < 0 ? 'dn' : 'up', t: r.n_ + '\nCrowding score ' + fmt(r.score, 0) + ' of 100\nFunds own ' + fmt(r.owned, 0) + '% of it' }; }) },
        m.length > 20 ? { type: 'hist', w: 5, title: 'What $1 in the 20 most crowded became', f: F.x(1), yoy: 'pct', series: [{ n: 'Most crowded', p: pts(m, 'm', 'g') }, { n: 'S&P 500', p: pts(m, 'm', 'gb'), spx: true, thin: true }] } : null] };
  } }));

  /* Lobbying: who spends the most, and who just started spending more? */
  E.add('lobbying-spend.html', need({ docs: ['data/lobbying.json'], view: function (d) {
    var R = (d.companies || d.top || []).filter(function (r) { return r.spend > 0; }).sort(byDesc('spend')), T = (d.totals || []).filter(function (r) { return r[3] === 4; }), up = (d.risers || []).slice(0, 3), all = R.reduce(function (s, r) { return s + r.spend; }, 0); if (R.length < 20) return null;
    return { asOf: d.generated_at, sla: 8, read: 'S&P 500 companies spent ' + money(all) + ' on lobbying in the last four quarters. ' + co(R[0].n) + ' spent the most, ' + money(R[0].spend) + '. Spending jumped most at ' + list(up.map(function (r) { return co(r.n) + ' (' + sgn(r.chg_pct, 0) + '%)'; })) + '.',
      panels: [{ type: 'tree', w: 8, h: 390, title: 'Who spends: size is the money, color is the change on a year', label: 'On a year', sizeLabel: 'Spent in four quarters', sf: function (v) { return money(v); }, f: F.spct(0), span: 40, neutral: true, items: R.slice(0, 60).map(function (r) { return { n: r.t, tk: r.t, s: r.spend, v: num(r.chg_pct), t: r.n + '\n' + r.sector }; }) },
        T.length > 3 ? { type: 'cols', w: 4, title: 'All S&P 500 companies, millions of dollars a year', f: function (v) { return '$' + fmt(v, 0) + 'M'; }, cats: T.map(function (r) { return String(r[0]); }), series: [{ n: 'Spent', v: T.map(function (r) { return r[1] / 1e6; }) }] } : null] };
  } }));

  /* Bankruptcies: more or fewer than usual, and where? */
  E.add('bankruptcy.html', need({ docs: ['data/bankruptcy-monitor.json'], view: function (d) {
    var M1 = (d.months || []).filter(function (r) { return num(r.s12) != null; }), l = M1.filter(function (r) { return r.m < String(d.today).slice(0, 7); }).pop(), S = (d.sectors || []).filter(function (r) { return r.n + r.prev > 0; }).sort(byDesc('n')); if (M1.length < 24 || !l) return null;
    var pk = M1.slice().sort(byDesc('s12'))[0];
    return { asOf: d.newest, sla: 12, read: l.s12 + ' public companies filed in the 12 months to ' + mon(l.m) + ', ' + sgn(l.yoy, 0) + '% on a year. The most was ' + pk.s12 + ', in the 12 months to ' + mon(pk.m) + '. ' + (S.length ? S[0].sec + ' has the most now (' + S[0].n + ').' : ''),
      panels: [{ type: 'hist', w: 8, title: 'Filings over 12 months', f: F.n(0), bad: true, yoy: 'pct', series: [{ n: 'Bankruptcies', p: M1.filter(function (r) { return r.m <= l.m; }).map(function (r) { return [M(r.m), r.s12]; }) }] },
        { type: 'rank', w: 4, title: 'By industry, last 12 months', ringLabel: 'The 12 months before', f: F.n(0), base: 0, rows: S.slice(0, 12).map(function (r) { return { n: r.sec, v: r.n, p: r.prev, c: r.n > r.prev ? 'dn' : 'acc' }; }) }] };
  } }));

  /* Pick models: did the edge last? */
  E.add('pick-models.html', need({ docs: ['data/pick-models.json'], view: function (d) {
    var R = (d.models || []).map(function (m) { var r = m.record || {}; return r.early && r.late ? { n: m.name, x: (r.early.cagr - r.early.cagr_all) * 100, y: (r.late.cagr - r.late.cagr_all) * 100, t: (m.who ? m.who + '\n' : '') + 'Deepest fall: ' + fmt(r.all.mdd * 100, 0) + '%', c: m.verdict === 'edge' ? 'up' : m.verdict === 'risk' ? 'acc' : 'mute', l: m.verdict === 'edge' ? 7 : m.verdict === 'risk' ? 4 : 1, v: m.verdict } : null; }).filter(function (r) { return r && num(r.x) != null && num(r.y) != null; }); if (R.length < 6) return null;
    var both = count(R, function (r) { return r.x > 0 && r.y > 0; }), e = R.filter(function (r) { return r.v === 'edge'; });
    return { asOf: d.as_of, sla: 4, read: both + ' of ' + R.length + ' ways of picking beat their own market in both halves of the test. ' + (e.length ? (e.length === 1 ? 'One' : e.length) + ' of them did so by more than luck' + (e.length > 3 ? ', among them ' : ': ') + names(e) + '.' : 'None did so by more than luck.'),
      panels: [{ type: 'quad', w: 12, h: 430, title: 'Extra gain a year before 2011 against since', read: 'Each against owning everything in its own market. A way that only worked before 2011 sits at the bottom right.', x: { label: 'Until 2010, points a year', f: F.s(0), ref: 0 }, y: { label: 'Since 2011, points a year', f: F.s(0), ref: 0 }, corners: ['Works only lately', 'Worked in both', 'Worked in neither', 'Worked only before'], good: 'tr', bad: 'bl', legend: [['More than luck', 'up'], ['Smaller falls', 'acc'], ['Neither', 'mute']], pts: R }] };
  } }));

  /* Famous styles: gain against the fall it took */
  E.add('investor-styles.html', need({ docs: ['data/investor-styles/record.json', 'data/investor-styles.json'], view: function (d, now) {
    var S = d.styles || {}, N = (now && now.styles) || {}, R = Object.keys(S).map(function (k) { var s = S[k]; return s.whole && num(s.fall) != null ? { n: (N[k] || {}).name || E.cap(k), x: s.fall * 100, y: s.whole.ann * 100, late: s.late && s.late.ann * 100, lsp: s.late && s.late.sp_ann * 100, c: s.verdict === 'ahead' ? 'up' : 'mute', l: 5, line: s.line } : null; }).filter(Boolean), b = (d.bench || {}).sp, sp = b && b.whole; if (R.length < 5 || !sp) return null;
    R.forEach(function (r) { r.t = 'Since 2011: ' + fmt(r.late, 1) + '% a year, the S&P 500 ' + fmt(r.lsp, 1) + '%'; r.beat = r.y > sp.ann * 100; r.bl = r.late > r.lsp; });
    var T = R.slice().sort(byDesc('y')), bl = R.filter(function (r) { return r.bl; });
    return { asOf: d.generated_at, sla: 40, read: count(R, function (r) { return r.beat; }) + ' of ' + R.length + ' styles made more than the S&P 500 since 2000 (' + fmt(sp.ann * 100, 1) + '% a year); ' + T[0].n + '\u2019s made the most, ' + fmt(T[0].y, 1) + '%. Since 2011 ' + (bl.length ? names(bl, 4) + ' kept ahead.' : 'none kept ahead of it.'),
      panels: [{ type: 'quad', w: 12, h: 400, title: 'Gain a year against the deepest fall, since 2000', read: 'Up and to the right is better. Our own rules in each investor\u2019s style, not their real results.', x: { label: 'Deepest fall, %', f: F.pct(0), ref: num(b.fall) != null ? b.fall * 100 : null }, y: { label: 'Gain a year, %', f: F.pct(0), ref: sp.ann * 100 }, good: 'tr', pts: R.concat(num(b.fall) != null ? [{ n: 'S&P 500', x: b.fall * 100, y: sp.ann * 100, l: 9, spx: true }] : []) }] };
  } }));

  /* Stock volatility: calmer or wilder than a year ago, and where? */
  E.add('stock-volatility.html', need({ docs: ['data/stock-volatility.json'], view: function (d) {
    var H = (d.history || []).filter(function (r) { return num(r.med) != null; }), l = H[H.length - 1], S = (d.by_sector || []).map(function (r) { return { n: r.sector, v: num(r.med.hv21), p: num(r.med.hv21p), t: plural(r.n, 'stock') }; }).filter(function (r) { return r.v != null; }).sort(byDesc('v')), c = d.cols || [], i = c.indexOf('hv21'), j = c.indexOf('hv21p'), q = (d.rows || []).filter(function (r) { return r[0] === 'SPY'; })[0]; if (!l || S.length < 5) return null;
    var hi = H.slice().sort(byDesc('med'))[0];
    return { asOf: d.as_of, sla: 4, read: 'The middle stock swings at ' + fmt(l.med, 0) + '% a year' + (H.length > 200 ? ', against ' + fmt(H[0].med, 0) + '% a year ago' : '') + '; the year\u2019s high was ' + fmt(hi.med, 0) + '% on ' + day(hi.date) + '. ' + (q ? 'The S&P 500 itself: ' + fmt(q[i], 0) + '%. ' : '') + S[0].n + ' stocks are the wildest, ' + S[S.length - 1].n.toLowerCase() + ' the calmest.',
      panels: [{ type: 'hist', w: 7, title: 'How much stocks swing', read: 'Over the last 21 sessions, % a year. Half of all stocks lie between the two thin lines.', f: F.pct(0), bad: true, yoy: false, series: [{ n: 'Middle stock', p: pts(H, 'date', 'med') }, { n: 'Calmer quarter', p: pts(H, 'date', 'p25'), thin: true, c: 'mute' }, { n: 'Wilder quarter', p: pts(H, 'date', 'p75'), thin: true, c: 'mute' }] },
        { type: 'rank', w: 5, title: 'By sector, wildest first', ringLabel: 'A month before', f: F.pct(0), base: 0, rows: (q ? [{ n: 'S&P 500', v: q[i], p: num(q[j]), spx: true }] : []).concat(S) }] };
  } }));

  /* ARK: where is the money, and what did they just do? */
  E.add('ark.html', need({ docs: ['data/ark-holdings.json'], view: function (d) {
    var R = (d.cross_fund_top || []).filter(function (r) { return r.total_value > 0; }).sort(byDesc('total_value')), h = (d.diff_vs_prev || {}).highlights || {}, A = [].concat((h.biggest_adds || []).map(function (r) { return { n: r.ticker, f: r.fund, v: num(r.pct_change) }; }), (h.biggest_trims || []).map(function (r) { return { n: r.ticker, f: r.fund, v: num(r.pct_change) }; })).filter(function (r) { return r.v != null; }), by = {}; if (R.length < 8) return null;
    A.forEach(function (r) { (by[r.n] = by[r.n] || []).push(r.v); }); var all = R.reduce(function (s, r) { return s + r.total_value; }, 0), buy = uniq(A.filter(function (r) { return r.v > 0; }).map(function (r) { return r.n; })), sell = uniq(A.filter(function (r) { return r.v < 0; }).map(function (r) { return r.n; }));
    return { asOf: d.holdings_date, sla: 5, read: 'ARK\u2019s largest holding is ' + co(R[0].company) + ' at ' + money(R[0].total_value) + ', in ' + plural(R[0].n_funds, 'fund') + '. ' + (buy.length || sell.length ? 'The last day it ' + [buy.length ? 'added to ' + list(buy.slice(0, 3)) : '', sell.length ? 'cut ' + list(sell.slice(0, 3)) : ''].filter(Boolean).join(' and ') + '.' : 'It made no trades the last day.'),
      panels: [{ type: 'tree', w: A.length > 1 ? 8 : 12, h: 360, title: 'The ' + R.length + ' largest holdings over all its funds', label: 'Share of the largest', sizeLabel: 'Worth', sf: function (v) { return money(v); }, f: F.pct(0), flat: true, items: R.map(function (r) { return { n: r.ticker, tk: r.ticker, s: r.total_value, v: r.total_value / all * 100, t: co(r.company) + '\nIn ' + list((r.funds || []).map(function (x) { return x.fund; })) }; }) },
        A.length > 1 ? { type: 'rank', w: 4, title: 'Shares added or sold the last day', f: F.spct(1), ref: 0, noCut: true, rows: A.sort(byDesc('v')).map(function (r) { return { n: r.n + ' in ' + r.f, v: r.v, c: r.v > 0 ? 'up' : 'dn' }; }) } : null] };
  } }));

  /* Deals: what is left to earn, and how long does it take? */
  E.add('event-desk.html', need({ docs: ['data/event-desk.json'], view: function (d) {
    var R = (d.deals || []).filter(function (r) { return num(r.spread_pct) != null && num(r.implied_odds_pct) != null && r.days_to_close > 0; }); if (R.length < 6) return null;
    var S = d.summary || {}, T = R.filter(function (r) { return r.implied_odds_pct < 90 && r.spread_pct > 0; }).sort(byDesc('spread_pct')), sp = R.map(function (r) { return r.spread_pct; });
    return { asOf: d.as_of, sla: 5, read: S.priced + ' takeovers are priced; the middle one pays ' + fmt(S.median_spread_pct, 1) + '% if it closes, and the market gives it ' + fmt(S.median_odds_pct, 0) + ' chances in 100. ' + (T.length ? 'The widest gaps the market doubts: ' + names(T, 3, 'target_name') + '.' : ''),
      panels: [{ type: 'quad', w: 12, h: 400, title: 'What a deal still pays against the odds the market gives it', read: 'A wide gap means the market fears the deal fails.', x: { label: 'Chance the market gives it, %', f: F.pct(0), hi: 100, lo: Math.max(0, E.q(R.map(function (r) { return r.implied_odds_pct; }), 0.03)) }, y: { label: 'Left to earn if it closes, %', f: F.spct(0), ref: 0, lo: Math.max(-10, E.q(sp, 0.03)), hi: Math.max(5, E.q(sp, 0.97)) }, s: { label: 'Worth', f: function (v) { return money(v); } }, legend: [['Cash', 'acc'], ['Stock or both', 'violet']], pts: R.map(function (r) { return { n: r.target, tk: r.target, x: r.implied_odds_pct, y: r.spread_pct, s: num(r.mcap), l: r.implied_odds_pct < 90 ? 5 : r.mcap > 2e10 ? 3 : 0, c: r.kind === 'cash' ? 'acc' : 'violet', t: r.target_name + '\nBuyer: ' + (r.acquirer_name || 'not read') + '\nExpected to close: ' + day(r.expected_close) }; }) }] };
  } }));

  /* Buybacks: are companies shrinking their share count? */
  E.add('buybacks.html', need({ docs: ['data/buyback-heat.json'], view: function (d) {
    var y = d.years || {}, s = y.sp500 || {}, S = ((d.now || {}).sectors || []).filter(function (r) { return num(r.median_sh_yoy) != null; }).sort(byAsc('median_sh_yoy')), c = (d.now || {}).cols || [], R = (d.now || {}).sp500 || [], a = c.indexOf('sh_yoy'), all = R.map(function (r) { return num(r[a]); }).filter(function (v) { return v != null; }); if (!s.median || S.length < 5) return null;
    var yr = (y.years || []).map(function (v, i) { return y.partial && y.partial[i] && i === y.years.length - 1 ? null : [String(v), num(s.median[i])]; }).filter(function (r) { return r && r[1] != null; }), sh = count(all, function (v) { return v <= -1; }), di = count(all, function (v) { return v >= 2; });
    return { asOf: d.as_of, sla: 4, read: 'The middle S&P 500 company has ' + sgn(median(all), 1) + '% shares on a year: ' + fmt(sh / all.length * 100, 0) + '% of companies cut their count by 1% or more, ' + fmt(di / all.length * 100, 0) + '% added 2% or more. ' + 'Counts shrink the most in ' + lc(S[0].s) + ' and the least in ' + lc(S[S.length - 1].s) + '.',
      panels: [{ type: 'cols', w: 7, title: 'Change in the share count of the middle S&P 500 company', read: 'Under zero, companies buy back more than they hand out.', f: F.spct(1), cats: yr.map(function (r) { return r[0]; }), series: [{ n: 'Share count', v: yr.map(function (r) { return r[1]; }) }] },
        { type: 'rank', w: 5, title: 'By sector: change in shares on a year', f: F.spct(1), ref: 0, noCut: true, rows: [{ n: 'S&P 500', v: median(all), spx: true }].concat(S.map(function (r) { return { n: r.s, v: r.median_sh_yoy, c: r.median_sh_yoy < 0 ? 'up' : 'dn', t: fmt(r.shrinking_pct, 0) + '% of its companies cut their count\nBought back: ' + money(r.bb_usd) }; })) }] };
  } }));

  /* Proven tools: how many hold up, and in which family? */
  E.add('proven-tools.html', need({ docs: ['data/tool-verdicts.json'], view: function (d) {
    var T = (d.tools || []).filter(function (t) { return t.kind !== 'rule'; }), O = [['edge', 'Proven', 'up'], ['risk', 'Cuts risk', 'acc'], ['weak', 'Weak edge', 'warn'], ['none', 'No edge', 'dn'], ['untested', 'Not tested', 'mute']], fam = {}; if (T.length < 20) return null;
    T.forEach(function (t) { var f = fam[t.family] = fam[t.family] || { n: t.family, k: 0, good: 0 }; if (t.verdict !== 'untested') { f.k++; if (t.verdict === 'edge' || t.verdict === 'risk') f.good++; } });
    var R = Object.keys(fam).map(function (k) { return fam[k]; }).filter(function (f) { return f.k >= 4; }).map(function (f) { return { n: f.n, v: f.good / f.k * 100, t: f.good + ' of ' + f.k + ' tested' }; }).sort(byDesc('v')), n = function (k) { return count(T, function (t) { return t.verdict === k; }); }, te = T.length - n('untested');
    return { asOf: d.as_of, sla: 4, read: n('edge') + ' of ' + te + ' tested tools are proven and ' + n('risk') + ' cut risk. ' + (R.length > 1 ? 'The most dependable family is ' + R[0].n.toLowerCase() + ' (' + R[0].t.replace(' tested', '') + '); the least, ' + R[R.length - 1].n.toLowerCase() + ' (' + R[R.length - 1].t.replace(' tested', '') + ').' : ''),
      panels: [{ type: 'split', w: 6, title: 'Every tool by what its test says', parts: O.map(function (o) { return { n: o[1], v: n(o[0]), c: o[2], t: (d.meaning || {})[o[0]] }; }), f: F.n(0) },
        { type: 'rank', w: 6, title: 'Share of each family that holds up', read: 'Proven or cuts risk, out of those tested.', f: F.pct(0), base: 0, max: 100, rows: R }] };
  } }));

  /* Asset picker: what does each asset promise for the danger it carries? */
  E.add('asset-picker.html', need({ docs: ['data/asset-picker.json'], view: function (d) {
    var R = (((d.assets || {}).board) || []).filter(function (r) { return num(r.exp_12m) != null && num(r.vol) != null; }), sp = R.filter(function (r) { return r.sym === 'SPY'; })[0], g = d.regime || {}, hi; if (R.length < 10) return null;
    var T = R.filter(function (r) { return r !== sp && r.sym !== 'BIL'; }).sort(byDesc('score')), K = { 'US stocks': 'acc' }; hi = E.q(R.map(function (r) { return r.vol * 100; }), 0.96);
    return { asOf: d.as_of, sla: 4, read: 'In times like these (' + String(g.now || '').toLowerCase() + ': ' + String(g.meaning || '').replace(/_/g, ' ') + ') the best return for the danger came from ' + names(T, 3, 'name') + '.' + (sp ? ' The S&P 500 made ' + sgn(sp.exp_12m * 100, 0) + '% a year on average.' : ''),
      sub: 'Averages of earlier months like this one, not a promise: picking this way has not beaten simply holding.',
      panels: [{ type: 'quad', w: 12, h: 430, title: 'What earlier months like this one paid against how much it swings', read: 'Up and to the left is better.', x: { label: 'Swings, % a year', f: F.pct(0), lo: 0, hi: hi }, y: { label: 'Average return over the next year, %', f: F.spct(0), ref: 0, lo: Math.max(-40, E.q(R.map(function (r) { return r.exp_12m * 100; }), 0.02)), hi: Math.min(60, E.q(R.map(function (r) { return r.exp_12m * 100; }), 0.97)) }, pts: R.map(function (r) { return { n: r === sp ? 'S&P 500' : r.name, tk: r.sym.indexOf(':') < 0 ? r.sym : null, x: r.vol * 100, y: r.exp_12m * 100, l: r === sp ? 9 : T.indexOf(r) < 8 ? 6 : 1, spx: r === sp, c: r.exp_12m > 0 ? 'up' : 'dn', t: r['class'] + '\nRose in ' + fmt(r.win * 100, 0) + ' of 100 such years\n' + (r.trend_up ? 'Trend up now' : 'Trend down now') }; }) }] };
  } }));

  /* Leaders: are the biggest companies carrying the market? */
  E.add('leaders.html', need({ docs: ['data/leaders.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return r.kind === 'stock' && r.mcap > 0 && r.h && num(r.h.q) != null && r.rank === 1; }).sort(byDesc('mcap')).slice(0, 80), b = (d.benchmark || {}).h || {}; if (R.length < 20) return null;
    var I = (d.industries || []).filter(function (r) { return r.vs && num(r.vs.m) != null && num(r.vs.h) != null && r.mcap_usd > 1e11; }), beat = count(R, function (r) { return r.h.q > b.q; }), top = I.slice().sort(byDesc('composite_pp'));
    return { asOf: d.as_of, sla: 4, read: 'The S&P 500 did ' + sgn(b.q, 1) + '% in three months; ' + beat + ' of the ' + R.length + ' largest industry leaders did better. Strongest industries: ' + names(top, 3, 'industry', ind) + '. Weakest: ' + names(top.slice().reverse(), 3, 'industry', ind) + '.',
      panels: [{ type: 'tree', w: 7, h: 400, title: 'The largest leader of each industry: color is three months against the S&P 500', label: 'Against the S&P 500', sizeLabel: 'Worth', sf: function (v) { return money(v); }, f: F.s(0), span: 20, items: R.map(function (r) { return { n: r.ticker, tk: r.ticker, s: r.mcap, v: num((r.vs || {}).q), t: r.name + '\n' + r.industry + '\nIn a year: ' + sgn(r.h.y, 0) + '%' }; }) },
        { type: 'quad', w: 5, title: 'Industries: where they were, where they go', x: { label: 'Six months against the S&P 500, points', f: F.s(0), ref: 0, lo: E.q(I.map(function (r) { return r.vs.h; }), 0.02), hi: E.q(I.map(function (r) { return r.vs.h; }), 0.98) }, y: { label: 'One month against the S&P 500, points', f: F.s(0), ref: 0, lo: E.q(I.map(function (r) { return r.vs.m; }), 0.02), hi: E.q(I.map(function (r) { return r.vs.m; }), 0.98) }, corners: ['Turning up', 'Leading', 'Lagging', 'Losing steam'], good: 'tr', bad: 'bl', s: { label: 'Worth', f: function (v) { return money(v); } }, pts: I.map(function (r) { return { n: r.industry, x: r.vs.h, y: r.vs.m, s: r.mcap_usd, l: Math.min(8, r.mcap_usd / 4e11), c: r.vs.h > 0 && r.vs.m > 0 ? 'up' : r.vs.h < 0 && r.vs.m < 0 ? 'dn' : 'mute' }; }) }] };
  } }));

  /* Strong: which groups beat the S&P 500, and is it lasting? */
  E.add('strong.html', need({ docs: ['data/strength.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return r.vs && num(r.vs.m) != null && num(r.vs.h) != null; }), b = (d.benchmark || {}).h || {}, f = R.filter(function (r) { return r.kind === 'fund' && (r.scopes || []).indexOf('desk') >= 0 && r.asset_class !== 'leveraged' && r.asset_class !== 'volatility' && r.ticker !== 'SPY'; }), S = R.filter(function (r) { return r.kind !== 'fund' && (r.scopes || []).indexOf('sp500') >= 0; }); if (f.length < 15) return null;
    var lead = f.filter(function (r) { return r.vs.m > 0 && r.vs.h > 0; }).sort(byDesc('strength')), turn = f.filter(function (r) { return r.vs.m > 0 && r.vs.h < 0; }).sort(function (a, c) { return c.vs.m - a.vs.m; }), vm = S.map(function (r) { return r.vs.m; });
    return { asOf: d.as_of, sla: 4, read: count(vm, function (v) { return v > 0; }) + ' of ' + vm.length + ' S&P 500 companies beat the index over a month (it did ' + sgn(b.m, 1) + '%). Leading over one and six months: ' + names(lead, 3, 'name') + '.' + (turn.length ? ' Turning up after a weak half year: ' + names(turn, 3, 'name') + '.' : ''),
      panels: [{ type: 'quad', w: 7, h: 400, title: 'Funds: where they were, where they go', x: { label: 'Six months against the S&P 500, points', f: F.s(0), ref: 0, lo: E.q(f.map(function (r) { return r.vs.h; }), 0.02), hi: E.q(f.map(function (r) { return r.vs.h; }), 0.98) }, y: { label: 'One month against the S&P 500, points', f: F.s(0), ref: 0, lo: E.q(f.map(function (r) { return r.vs.m; }), 0.02), hi: E.q(f.map(function (r) { return r.vs.m; }), 0.98) }, corners: ['Turning up', 'Leading', 'Lagging', 'Losing steam'], good: 'tr', bad: 'bl', pts: f.map(function (r) { return { n: r.name, tk: r.ticker, x: r.vs.h, y: r.vs.m, l: Math.abs(r.vs.h) / 10 + Math.abs(r.vs.m) / 4, c: r.vs.h > 0 && r.vs.m > 0 ? 'up' : r.vs.h < 0 && r.vs.m < 0 ? 'dn' : 'mute', t: r.ticker }; }) },
        vm.length > 100 ? { type: 'dist', w: 5, title: 'S&P 500 companies over a month', label: 'Change in a month, %', noun: 'companies', values: S.map(function (r) { return num(r.h && r.h.m); }).filter(function (v) { return v != null; }), f: F.spct(0), marks: [{ n: 'S&P 500', v: b.m, spx: true }] } : null] };
  } }));

  /* Dollar funding: is anything tight today? */
  E.add('eurodollar.html', need({ before: '[data-jwm-desk=eurodollar]', docs: ['data/eurodollar-plumbing.json'], view: function (d) {
    var W = { bill_ois: 'Overnight cash against Treasury bills', cp_ois: 'Bank paper against overnight cash', cpn_ois: 'Company paper against overnight cash', effr_iorb: 'The Fed funds rate against the Fed\u2019s own rate', gcf_tri: 'Dealers\u2019 repo against everyone\u2019s', obfr_iorb: 'Overnight bank loans against the Fed\u2019s rate', sofr99_iorb: 'The dearest repo loans against the Fed\u2019s rate', sofr_iorb: 'Repo loans against the Fed\u2019s rate' }, C = d.comparisons || {};
    var R = Object.keys(W).map(function (k) { var c = C[k] || {}, s = c.statistics || {}; return { n: W[k], v: num(c.value), pos: num(s.percentile), d: c.as_of }; }).filter(function (r) { return r.v != null && r.pos != null; }).sort(byDesc('pos')); if (R.length < 4) return null;
    var hot = R.filter(function (r) { return r.pos >= 90; });
    return { asOf: R[0].d, sla: 7, read: (hot.length ? hot.length + ' of ' + R.length + ' overnight dollar rates are in the dearest tenth of their last year: ' + names(hot, 3, 'n', lc) + '.' : 'None of the ' + R.length + ' overnight dollar rates is in the dearest tenth of its last year.'),
      panels: [{ type: 'strips', w: 12, title: 'What borrowing dollars overnight costs, against its own last year', read: 'In hundredths of a point. To the right dollars are dearer than usual.', ends: ['cheapest in a year', 'dearest in a year'], rows: R.map(function (r) { return { n: r.n, pos: r.pos, text: sgn(r.v, 0), t: 'Dearer than on ' + fmt(r.pos, 0) + ' of 100 days in the last year' }; }) }] };
  } }));
})(window);
