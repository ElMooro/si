/* jh-reskin-skip
 * jh-ev-coins.js - views for the crypto pages that opened on a table (see jh-engine-view.js).
 * Khalid, 2027-01-01: "add through out my system all the visuals that would improve its different engines and pages". */
(function (w) {
  'use strict';
  var E = w.JHEngineView; if (!E) return;
  var F = E.F, num = E.num, fmt = E.fmt, sgn = E.sgn, money = E.money, byDesc = E.byDesc, byAsc = E.byAsc, plural = E.plural, list = E.list, median = E.median;
  function need(s) { var v = s.view; s.view = function (a) { return a ? v.apply(null, arguments) : null; }; return s; }
  function count(a, f) { return a.filter(f).length; }
  function P(s) { return s && s.d ? s.d.map(function (d, i) { return [d, num(s.v[i])]; }).filter(function (r) { return r[1] != null; }) : []; }
  function p100(v) { v = num(v); return v == null ? null : v * 100; }
  function names(a, n, k) { return list(a.slice(0, n || 3).map(function (r) { return r[k || 'n']; })); }
  function spct(v, d) { return sgn(p100(v), d == null ? 0 : d) + '%'; }

  /* Crypto desk: how big is each coin, and is the market rising or falling? */
  E.add('crypto-desk.html', need({ docs: ['data/crypto-desk.json', 'data/crypto-screener.json'], view: function (d, x) {
    var R = ((x && x.rows) || d.big || []).filter(function (r) { return r.mc > 0 && num(r.m1) != null; }).slice(0, 60), b = R.filter(function (r) { return r.s === 'BTC'; })[0], e = R.filter(function (r) { return r.s === 'ETH'; })[0], S = d.sum || {}, G = d.dom || {}; if (!b || R.length < 8) return null;
    var up = count(R, function (r) { return r.m1 > 0; }), T = R.slice(0, 40).sort(byDesc('m1'));
    return { asOf: d.as_of, sla: 3, read: 'Bitcoin is ' + spct(b.m1) + ' in a month and ' + spct(b.y1) + ' in a year' + (d.spy ? '; the S&P 500 ' + spct(d.spy.m1) + ' and ' + spct(d.spy.y1) : '') + '. ' + up + ' of the ' + R.length + ' largest coins rose over the month. The best of the largest was ' + T[0].n + ' (' + spct(T[0].m1) + '), the worst ' + T[T.length - 1].n + ' (' + spct(T[T.length - 1].m1) + ').',
      panels: [{ type: 'tree', w: 8, h: 400, title: 'The largest coins: size is value, color is the change in a month', label: 'In a month', sizeLabel: 'Worth', sf: function (v) { return money(v); }, f: F.spct(0), span: 30, items: R.map(function (r) { return { n: r.s, s: r.mc, v: p100(r.m1), href: '/crypto-screener.html', t: r.n + '\nIn a week: ' + spct(r.d7) + '\nIn a year: ' + spct(r.y1) + '\nUnder its record high: ' + spct(r.hi) }; }) },
        { type: 'strips', w: 4, title: 'Where today stands against its own past', read: 'Each line runs from the lowest day on record to the highest.', tone: 'none', ends: ['lowest', 'highest'], rows: [['Bitcoin\u2019s share', G.btc, '%'], ['Ether\u2019s share', G.eth, '%'], ['Dollar coins\u2019 share', G.stable, '%'], ['Share of the small coins', G.alts, '%'], ['Coins beating Bitcoin, of 100', G.alt, ''], ['Coins above their average', G.breadth, '%']].map(function (r) { return r[1] ? { n: r[0], pos: num(r[1].rank), text: fmt(r[1].v, 0) + r[2], t: 'Higher than on ' + r[1].rank + ' of 100 days\nA year ago it was ' + fmt(r[1].v - r[1].y, 1) + r[2] + '\nLowest ' + r[1].lo + ', highest ' + r[1].hi } : { n: r[0] }; }) }] };
  } }));

  /* Chains: where the money sits, and which chain is losing it */
  E.add('crypto-chains.html', need({ docs: ['data/crypto-chains.json'], view: function (d) {
    var R = (d.chains || []).filter(function (r) { return r.tvl > 0; }), N = d.now || {}, H = P((d.series || {}).tvl).map(function (r) { return [r[0], r[1] / 1e9]; }); if (R.length < 5) return null;
    var B = R.slice(0, 20), Y = B.filter(function (r) { return num(r.y) != null; }), up = count(Y, function (r) { return r.y > 0; }), T = Y.slice().sort(byDesc('y'));
    return { asOf: d.as_of, sla: 3, read: money(N.tvl) + ' works in these services, ' + spct(N.y) + ' in a year and ' + spct(N.high) + ' under its record. ' + R[0].id + ' holds ' + fmt(R[0].tvl / N.tvl * 100, 0) + '%. ' + up + ' of the ' + Y.length + ' largest chains grew in a year' + (up && T[0].y > 0 ? ', ' + T[0].id + ' the fastest.' : '.'),
      panels: [{ type: 'tree', w: 7, h: 340, title: 'Money on each chain: color is the change in a year', label: 'In a year', sizeLabel: 'Money locked', sf: function (v) { return money(v); }, f: F.spct(0), span: 80, items: B.map(function (r) { return { n: r.id, s: r.tvl, v: p100(r.y), t: 'In a month: ' + spct(r.m) + '\nFees in 30 days: ' + money(r.fee) + '\nTraded in 30 days: ' + money(r.dex) }; }) },
        { type: 'hist', w: 5, title: 'All chains, billions of dollars', f: function (v) { return '$' + fmt(v, 0) + 'B'; }, yoy: 'pct', series: [{ n: 'Money locked', p: H }] }] };
  } }));

  /* Yields: does lending a coin pay for the risk? */
  E.add('crypto-yields.html', need({ docs: ['data/crypto-yields.json'], view: function (d) {
    var R = (d.dollars || []).filter(function (r) { return r.tvl > 0 && num(r.m) != null; }), bill = num(d.bill), H = (d.hacks || {}).years || {}, Y = Object.keys(H).sort(); if (R.length < 6 || bill == null) return null;
    var better = R.filter(function (r) { return r.m > bill; }), mon = better.reduce(function (s, r) { return s + r.tvl; }, 0), all = R.reduce(function (s, r) { return s + r.tvl; }, 0), net = function (y) { return Math.max(0, H[y][0] - (H[y][2] || 0)); };
    return { asOf: d.as_of, sla: 3, read: 'Lending dollar coins pays ' + fmt(d.avg, 1) + '% on average; Treasury bills pay ' + fmt(bill, 1) + '% with no such risk. ' + better.length + ' of ' + R.length + ' places pay more than bills, and they hold ' + fmt(mon / all * 100, 0) + '% of the money.' + (Y.length ? ' Thieves kept ' + money(net(Y[Y.length - 1])) + ' in ' + Y[Y.length - 1] + '.' : ''),
      panels: [{ type: 'quad', w: 7, title: 'What each place pays against how much money trusts it', read: 'High and to the left is a high yield few trust.', x: { label: 'Money in it (each step is ten times more)', f: function (v) { return money(v); }, log: true }, y: { label: 'Yield over 30 days, % a year', f: F.pct(0), ref: bill, lo: 0, hi: Math.min(30, Math.max(12, E.q(R.map(function (r) { return r.m; }), 0.97))) }, corners: ['Pays more, few trust it', 'Pays more, much money in it', 'Pays less than bills', 'Pays less than bills'], pts: R.map(function (r, i) { return { n: E.cap(String(r.p).replace(/-/g, ' ')) + ' ' + r.s, x: r.tvl, y: r.m, l: r.tvl > 1e9 ? 5 : i < 5 ? 3 : 0, c: r.m > bill ? 'warn' : 'mute', t: r.c + '\nToday: ' + fmt(r.apy, 1) + '%' + (r.extra ? '\nOf it ' + fmt(r.extra, 1) + '% is a bonus paid in another coin' : '') }; }) },
        Y.length > 3 ? { type: 'cols', w: 5, title: 'Stolen and not given back, billions of dollars', f: function (v) { return '$' + fmt(v, 1) + 'B'; }, cats: Y, series: [{ n: 'Kept by thieves', c: 'dn', v: Y.map(function (y) { return net(y) / 1e9; }) }] } : null] };
  } }));

  /* Buzz: who is talked about, who is still built? */
  E.add('crypto-buzz.html', need({ docs: ['data/crypto-buzz.json'], view: function (d) {
    var D = (d.dev || []).filter(function (r) { return num(r.chg) != null && num(r.px_y) != null; }), M = (d.rows || []).filter(function (r) { return r.m > 1; }).slice(0, 15); if (D.length < 6) return null;
    var up = D.filter(function (r) { return r.chg > 0; }).sort(byDesc('chg')), dn = D.filter(function (r) { return r.chg < 0; }).sort(byAsc('chg'));
    return { asOf: d.as_of, sla: 3, read: up.length + ' of ' + D.length + ' coin projects write code faster than their own year, ' + dn.length + ' slower. Speeding up most: ' + names(up) + '. Slowing most: ' + names(dn) + '.',
      panels: [{ type: 'quad', w: M.length > 3 ? 7 : 12, title: 'Is it still being built, and what did the price do?', x: { label: 'Code written in four weeks against its own year, %', f: F.spct(0), ref: 0, hi: Math.min(150, E.q(D.map(function (r) { return p100(r.chg); }), 0.95) * 1.1) }, y: { label: 'Price on a year, %', f: F.spct(0), ref: 0 }, corners: ['Price up, less built', 'Price up, more built', 'Price down, less built', 'Price down, more built'], good: 'tr', bad: 'bl', s: { label: 'Code changes in a year', f: F.n(0) }, pts: D.map(function (r) { return { n: r.n, x: p100(r.chg), y: p100(r.px_y), s: r.y, l: Math.min(9, r.y / 1000) + 1 }; }) },
        M.length > 3 ? { type: 'rank', w: 5, title: 'Most mentioned on Reddit in a day', ringLabel: 'The day before', f: F.n(0), base: 0, color: 'acc', rows: M.map(function (r) { return { n: r.n, v: r.m, p: num(r.was), t: 'Price in a day: ' + spct(r.d, 1) }; }) } : null] };
  } }));

  /* Crypto stocks: which beat the coin, and how far did they fall? */
  E.add('crypto-stocks.html', need({ docs: ['data/crypto-stocks.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return num(r.y) != null && num(r.fall) != null; }), sp = (d.ref || []).filter(function (r) { return r.id === 'SPY'; })[0], b = (d.ref || []).filter(function (r) { return r.id === 'BTC'; })[0], C = d.curves || {}; if (R.length < 6 || !b) return null;
    var beat = count(R, function (r) { return r.y > b.y; }), T = R.slice().sort(byDesc('y')), K = { Miner: 'warn', 'Exchange or broker': 'acc', Payments: 'cyan' };
    var pts = R.map(function (r) { return { n: r.n, tk: r.id, x: p100(r.fall), y: p100(r.y), l: Math.abs(r.y) * 4 + 1, c: K[r.kind] || 'violet', t: r.kind + '\nMoves ' + fmt(r.beta, 1) + '% for each 1% of Bitcoin' }; }).concat([{ n: 'Bitcoin', x: p100(b.fall), y: p100(b.y), l: 9, c: 'up' }]); if (sp) pts.push({ n: 'S&P 500', x: p100(sp.fall), y: p100(sp.y), l: 9, spx: true });
    var kinds = E.uniq(R, 'kind').map(function (r) { return r.kind; });
    return { asOf: d.as_of, sla: 5, read: beat + ' of ' + R.length + ' crypto stocks did better than Bitcoin over a year, which did ' + spct(b.y) + '. Best: ' + T[0].n + ' (' + spct(T[0].y) + '). Worst: ' + T[T.length - 1].n + ' (' + spct(T[T.length - 1].y) + ').' + (sp ? ' The S&P 500 did ' + spct(sp.y) + '.' : ''),
      panels: [{ type: 'quad', w: 7, title: 'The year against the distance to the high', x: { label: 'Under its highest price, %', f: F.pct(0) }, y: { label: 'Change in a year, %', f: F.spct(0), ref: 0 }, legend: kinds.map(function (k) { return [k === 'Miner' ? 'Miners' : k === 'Exchange or broker' ? 'Exchanges and brokers' : k, K[k] || 'violet']; }), pts: pts },
        C['All 26'] || C.Bitcoin ? { type: 'hist', w: 5, title: 'What $1 became since 2019', f: F.x(1), log: true, yoy: 'pct', series: [{ n: 'Crypto stocks', p: P(C[Object.keys(C).filter(function (k) { return /^All/.test(k); })[0]]) }, { n: 'Bitcoin', p: P(C.Bitcoin), c: 'warn', thin: true }, { n: 'S&P 500', p: P(C['S&P 500']), spx: true, thin: true }] } : null] };
  } }));

  /* Strategies: which rules earned more, or fell less, than just holding? */
  E.add('crypto-strategies.html', need({ docs: ['data/crypto-strategies.json', 'data/crypto-strategies/curves.json'], view: function (d, cv) {
    var R = (d.rules || []).filter(function (r) { return r.late && num(r.late.ann) != null; }), h = (d.hold || {}).late, sp = ((d.bench || {}).spy || {}).late; if (R.length < 5 || !h) return null;
    var more = count(R, function (r) { return r.late.ann > h.ann; }), less = count(R, function (r) { return r.late.worst > h.worst; }), inn = count(R, function (r) { return r.now && r.now.w > 0; }), y = String(d.split || '2018').slice(0, 4);
    return { asOf: d.as_of, sla: 3, read: 'Since ' + y + ' holding Bitcoin made ' + fmt(p100(h.ann), 0) + '% a year and fell ' + fmt(-p100(h.worst), 0) + '% at worst. ' + more + ' of ' + R.length + ' rules made more and ' + less + ' fell less. ' + (inn ? inn + ' of them ' + (inn === 1 ? 'is' : 'are') + ' in Bitcoin today.' : 'None of them is in Bitcoin today.'),
      sub: 'A rule that made more in the past had many rivals tried beside it; the page says which ones are more than luck.',
      panels: [{ type: 'quad', w: 12, h: 430, title: 'Gain a year against the deepest fall, since ' + y, read: 'Up and to the right is better: more gain, smaller fall.', x: { label: 'Deepest fall, %', f: F.pct(0), ref: p100(h.worst) }, y: { label: 'Gain a year, %', f: F.pct(0), ref: p100(h.ann) }, corners: ['More gain, deeper fall', 'More gain, smaller fall', 'Less gain, deeper fall', 'Less gain, smaller fall'], good: 'tr', bad: 'bl', legend: [['Better than holding in both periods', 'up'], ['Smaller falls only', 'acc'], ['Neither', 'mute']], pts: R.map(function (r) { return { n: r.name, x: p100(r.late.worst), y: p100(r.late.ann), l: r.sure ? 6 : r.late.ann > h.ann ? 3 : 1, c: r.verdict === 'more' ? 'up' : r.verdict === 'calmer' ? 'acc' : 'mute', t: 'Before ' + y + ': ' + fmt(p100(r.early.ann), 0) + '% a year\n' + (r.now && r.now.w > 0 ? 'In Bitcoin today' : 'Out today') }; }).concat([{ n: 'Just hold Bitcoin', x: p100(h.worst), y: p100(h.ann), l: 9, c: 'warn' }]).concat(sp ? [{ n: 'S&P 500', x: p100(sp.worst), y: p100(sp.ann), l: 9, spx: true }] : []) }] };
  } }));

  /* Cycle signals: how many say bottom, how many say top, and when did they before? */
  E.add('crypto-cycle.html', need({ docs: ['data/bitcoin-cycle.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return num(r.rank) != null; }), H = d.hist || {}, k = Object.keys(H), B = P(H.bottom), T = P(H.top); if (R.length < 6 || !B.length) return null;
    var mx = Math.max.apply(null, B.concat(T).map(function (r) { return r[1]; })), m = mx <= 1.5 ? 100 : 1, sc = function (p) { return p.map(function (r) { return [r[0], r[1] * m]; }); }, lb = B[B.length - 1][1] * m, more = count(B, function (r) { return r[1] * m > lb; }) / B.length;
    return { asOf: d.as_of, sla: 3, read: d.bottom + ' of ' + d.n_bottom + ' bottom signals and ' + d.top + ' of ' + d.n_top + ' top signals are on. More bottom signals were on in only ' + fmt(more * 100, 0) + '% of the weeks since ' + String(B[0][0]).slice(0, 4) + '.' + (d.edge ? '' : ' Tested, none of them told good years from bad by more than luck.'),
      panels: [{ type: 'hist', w: 7, title: 'Share of the signals that were on', f: F.pct(0), yoy: false, lo: 0, series: [{ n: 'Bottom signals', p: sc(B), c: 'up' }, { n: 'Top signals', p: sc(T), c: 'dn' }] },
        { type: 'strips', w: 5, title: 'Each signal against its own past', read: 'Left is where bottoms were, right is where tops were.', tone: 'none', ends: ['lowest', 'highest'], rows: R.slice().sort(byAsc('rank')).slice(0, 18).map(function (r) { return { n: r.n, pos: r.rank, text: fmt(r.v), c: r.state === 'bottom' ? 'up' : r.state === 'top' ? 'dn' : 'mute', t: r.what + '\nHigher than on ' + r.rank + ' of 100 days' }; }) }] };
  } }));

  /* Fees: which services earn much for what they cost? */
  E.add('crypto-fees.html', need({ docs: ['data/crypto-fees.json'], view: function (d) {
    var A = (d.apps || []).filter(function (r) { return r.f30 > 0; }), R = A.concat(d.chains || []).filter(function (r) { return num(r.pf) > 0 && num(r.gy) != null && r.f30 > 3e5; }); if (R.length < 8) return null;
    var ch = R.filter(function (r) { return r.pf < 10 && r.gy > 0; }).sort(byDesc('f30')), xs = R.map(function (r) { return p100(r.gy); });
    return { asOf: d.as_of, sla: 3, read: 'These services took ' + money(d.total30) + ' in fees in 30 days. ' + A[0].n + ' takes the most, ' + money(A[0].f30) + '. ' + (ch.length ? plural(ch.length, 'coin') + ' cost under ten years of fees while fees grow, the largest being ' + names(ch) + '.' : 'No coin costs under ten years of fees while its fees grow.'),
      sub: 'Coins that looked cheap this way did worse than Bitcoin in the test on this page.',
      panels: [{ type: 'quad', w: 7, title: 'What the coin costs against how its fees grow', x: { label: 'Fees of the last month against its own year, %', f: F.spct(0), ref: 0, lo: Math.max(-100, E.q(xs, 0.02)), hi: Math.min(200, E.q(xs, 0.96)) }, y: { label: 'Coin\u2019s worth in years of fees', f: F.n(0), log: true, ref: 10 }, corners: ['Dear, fees falling', 'Dear, fees growing', 'Cheap, fees falling', 'Cheap, fees growing'], good: 'br', bad: 'tl', s: { label: 'Fees in 30 days', f: function (v) { return money(v); } }, pts: R.map(function (r) { return { n: r.n, x: p100(r.gy), y: r.pf, s: r.f30, l: Math.min(9, r.f30 / 5e6) + 1, c: r.kind === 'chain' ? 'violet' : 'acc' }; }), legend: [['Services', 'acc'], ['Chains', 'violet']] },
        { type: 'tree', w: 5, h: 330, title: 'Who takes the fees', label: 'Against its own year', sizeLabel: 'Fees in 30 days', sf: function (v) { return money(v); }, f: F.spct(0), span: 80, items: A.slice(0, 25).map(function (r) { return { n: r.n, s: r.f30, v: p100(r.gy), t: r.cat }; }) }] };
  } }));

  /* Screener: what did a year pay for the fall it took? */
  E.add('crypto-screener.html', need({ docs: ['data/crypto-screener.json'], view: function (d) {
    var R = (d.rows || []).filter(function (r) { return r.r <= 100 && num(r.y1) != null && num(r.dd) != null; }), sp = d.spy; if (R.length < 15) return null;
    var up = count(R, function (r) { return r.y1 > 0; }), T = R.slice().sort(byDesc('y1')), ys = R.map(function (r) { return p100(r.y1); });
    return { asOf: d.as_of, sla: 3, read: up + ' of ' + R.length + ' large coins are up over a year; the middle one is ' + sgn(median(ys), 0) + '%. Strongest: ' + names(T) + '.' + (sp ? ' The S&P 500 is ' + spct(sp.y1) + '.' : ''),
      panels: [{ type: 'quad', w: 12, h: 420, title: 'The year against the deepest fall in it', read: 'Up and to the right is better. Bubble size is the coin\u2019s worth.', x: { label: 'Deepest fall in the year, %', f: F.pct(0) }, y: { label: 'Change in a year, %', f: F.spct(0), ref: 0, hi: Math.min(250, Math.max(50, E.q(ys, 0.98) * 1.15)) }, s: { label: 'Worth', f: function (v) { return money(v); } }, pts: R.map(function (r) { return { n: r.s, x: p100(r.dd), y: p100(r.y1), s: r.mc, l: r.r <= 15 ? 6 : r.y1 > 0 ? 4 : 1, c: r.y1 > 0 ? 'up' : 'dn', t: r.n + '\nIn a month: ' + spct(r.m1) }; }).concat(sp ? [{ n: 'S&P 500', x: p100(sp.dd), y: p100(sp.y1), l: 9, spx: true }] : []) }] };
  } }));
})(window);
