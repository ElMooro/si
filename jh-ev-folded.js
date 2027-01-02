/* jh-reskin-skip
 * jh-ev-folded.js - views for pages folded into a stronger page that had no picture of their own (see jh-engine-view.js
 * and jh-fold.js). */
(function (w) {
  'use strict';
  var E = w.JHEngineView; if (!E) return;
  var F = E.F, num = E.num, fmt = E.fmt, sgn = E.sgn, rowsOf = E.rowsOf, by = function (r, k, s) { return r.slice().sort(function (a, b) { return s * (num(a[k]) - num(b[k])); }); }, byDesc = function (r, k) { return by(r, k, -1); }, byAsc = function (r, k) { return by(r, k, 1); }, plural = E.plural, list = E.list, words = E.words, get = E.get, nice = E.nice;
  function has(v) { return num(v) != null; }
  function day(s) { return String(s || '').slice(0, 10); }
  function pair(a) { return rowsOf(a).filter(function (r) { return r && r[0] && has(r[1]); }).map(function (r) { return [String(r[0]).length === 7 ? r[0] + '-01' : r[0], num(r[1])]; }); }
  function last(a) { return a[a.length - 1]; }
  function thin(p, n) { return p.length <= n ? p : p.filter(function (_, i) { return i % Math.ceil(p.length / n) === 0 || i === p.length - 1; }); }

  /* Buyback blackout: when companies may buy their own shares again */
  E.add('blackout.html', { docs: ['data/earnings-blackout.json'], view: function (d) {
    var n = (d && d.now) || {}, v = num(n.blackout_mktcap_pct); if (v == null) return null;
    var ahead = rowsOf(d.curve).filter(function (r) { return has(r.value); }), past = E.pts(rowsOf(d.history), 'date', 'value'), pk = d.peak || {}, tr = d.trough || {};
    var P = [];
    if (ahead.length > 3) P.push({ type: 'hist', w: 6, title: 'The weeks ahead', read: 'Share of the S&P 500 by value that may not buy its own stock', f: F.pct(0), yoy: false, band: false, lo: 0, hi: 100, legend: [['In blackout', 'warn']], series: [{ n: 'In blackout', c: 'warn', p: E.pts(ahead, 'date', 'value') }] });
    if (past.length > 20) P.push({ type: 'hist', w: 6, title: 'The record so far', read: 'The same share, day by day', f: F.pct(0), yoy: false, band: false, lo: 0, hi: 100, series: [{ n: 'In blackout', p: past }] });
    if (!P.length) return null;
    var room = v < 30 ? 'Most companies may buy their own shares now: ' + fmt(v, 0) + '% of the S&P 500 by value is in its blackout.' : v > 60 ? 'Most buybacks are on hold: ' + fmt(v, 0) + '% of the S&P 500 by value is in its blackout.' : fmt(v, 0) + '% of the S&P 500 by value is in its buyback blackout.';
    return { read: room + (has(pk.value) && day(pk.date) > day(d.generated_at) && pk.value > v + 5 ? ' That rises to ' + fmt(pk.value, 0) + '% around ' + nice(pk.date) + '.' : has(tr.value) && day(tr.date) > day(d.generated_at) && tr.value < v - 5 ? ' That falls to ' + fmt(tr.value, 0) + '% around ' + nice(tr.date) + '.' : ''), sub: has(n.n_with_dates) && has(n.n_members) ? 'A usual rule, from 30 days before a report to 2 days after. ' + n.n_with_dates + ' of ' + n.n_members + ' members have a report date on file.' : '', asOf: d.generated_at, panels: P };
  } });

  /* Bank lending across borders: whom the world's banks lend to */
  E.add('bis-crossborder.html', { docs: ['data/bis-crossborder.json'], view: function (d) {
    var R = byDesc(rowsOf(d && d.by_counterparty).filter(function (r) { return has(r.latest_bn) && r.code !== '5J'; }), 'latest_bn'), t = (d && d.total) || {}; if (R.length < 3) return null;
    var g = R.filter(function (r) { return has(r.yoy_pct); }), up = byDesc(g, 'yoy_pct')[0], dn = byAsc(g, 'yoy_pct')[0];
    return { read: 'Banks worldwide hold ' + (has(t.latest_tn) ? '$' + fmt(t.latest_tn, 1) + ' trillion of claims on other countries' + (has(t.yoy_pct) ? ', ' + sgn(t.yoy_pct, 1) + '% on a year' : '') + '. ' : 'claims on every country below. ') + (up && dn && up !== dn ? 'They are lending more to ' + up.name + ' (' + sgn(up.yoy_pct, 1) + '%)' + (dn.yoy_pct < 0 ? ' and pulling back from ' + dn.name + ' (' + sgn(dn.yoy_pct, 1) + '%).' : ' and adding least in ' + dn.name + ' (' + sgn(dn.yoy_pct, 1) + '%).') : ''), sub: 'Bank for International Settlements, quarterly, latest ' + (t.period || R[0].period || ''), asOf: d.generated_at, sla: 120, panels: [
      { type: 'rank', w: 6, title: 'How much is lent to each country', read: 'Billions of dollars', f: F.n(0), noCut: true, rows: R.map(function (r) { return { n: r.name, v: r.latest_bn, c: 'acc' }; }) },
      { type: 'rank', w: 6, title: 'Who is getting more, who is getting less', read: 'Change on a year; the ring is the change on the quarter', f: F.spct(1), ringLabel: 'On the quarter', ref: 0, rows: byDesc(g, 'yoy_pct').map(function (r) { return { n: r.name, v: r.yoy_pct, p: num(r.qoq_pct) }; }) }] };
  } });

  /* Dark index: share of off exchange volume that is short, and what the S&P 500 did afterwards */
  E.add('dix/index.html', { docs: ['data/dix.json', 'data/dix-history.json'], view: function (d, h) {
    var c = (d && d.current) || {}, v = num(c.dix_pct); if (v == null) return null; var s = d.statistics || {}, B = d.backtest_forward_returns_by_dix_bucket || {}, b = B.forward_60d || {}, b2 = B.forward_20d || {}, dt = (h && h.dates) || [];
    function bucket(x) { return x < 40 ? '<40' : x < 42 ? '40-42' : x < 45 ? '42-45' : x < 47 ? '45-47' : '>=47'; }
    var K = ['<40', '40-42', '42-45', '45-47', '>=47'], N = { '<40': 'Under 40%', '40-42': '40 to 42%', '42-45': '42 to 45%', '45-47': '45 to 47%', '>=47': '47% and over' }, me = b[bucket(v)] || {}, P = [];
    if (dt.length > 100) P.push({ type: 'hist', w: 12, title: 'The dark index since 2011', read: 'Average of each month', f: F.pct(1), yoy: true, lines: [{ v: 45, n: 'buying', c: 'up' }, { v: 40, n: 'thin', c: 'dn' }], series: [{ n: 'Dark index', p: monthly(dt, h.dix_pct) }] });
    if (K.every(function (k) { return b[k] && has(b[k].avg_return_pct); })) P.push({ type: 'rank', w: 6, title: 'What the S&P 500 did in the next 60 days', read: 'Average move after each level of the index; the ring is the next 20 days', f: F.spct(1), ringLabel: 'Next 20 days', ref: 0, rows: K.map(function (k) { return { n: N[k], v: b[k].avg_return_pct, p: num((b2[k] || {}).avg_return_pct), c: k === bucket(v) ? 'warn' : 'acc', t: (b[k].n || 0) + ' days\nUp ' + fmt(b[k].win_rate_pct, 0) + '% of the time' }; }) });
    if (dt.length > 100) P.push({ type: 'hist', w: 6, title: 'Dealer gamma since 2011', read: 'Billions of dollars, average of each month; under zero, dealers add to moves', f: F.n(1), yoy: false, lines: [{ v: 0, n: '', c: 'mute' }], series: [{ n: 'Dealer gamma', c: 'violet', p: monthly(dt, h.gex_billions) }] });
    if (!P.length) return null;
    return { read: 'The dark index is ' + fmt(v, 1) + '%' + (has(s.dix_percentile_1y) ? ', higher than on ' + fmt(s.dix_percentile_1y, 0) + '% of days in the past year' : '') + '.' + (has(me.avg_return_pct) ? ' From this level the S&P 500 moved ' + sgn(me.avg_return_pct, 1) + '% on average over the next 60 days and was up ' + fmt(me.win_rate_pct, 0) + '% of the time.' : ''), sub: 'SqueezeMetrics, S&P 500 members, off exchange short volume', asOf: d.data_date || c.date || d.generated_at, panels: P };
  } });
  function monthly(dates, vals) { var m = {}, K = []; (dates || []).forEach(function (d, i) { var v = num((vals || [])[i]), k = String(d).slice(0, 7); if (v == null) return; if (!m[k]) { m[k] = [0, 0, d]; K.push(k); } m[k][0] += v; m[k][1]++; m[k][2] = d; }); return K.map(function (k) { return [m[k][2], +(m[k][0] / m[k][1]).toFixed(3)]; }); }

  /* Ten measures of where the US economy stands in its cycle */
  E.add('us-cycle.html', { docs: ['data/us-cycle.json'], view: function (d) {
    var C = (d && d.charts) || {}, P = (d && d.pillars) || {}, s = (d && d.cycle_score) || {}, nm = { sahm: 'Unemployment against its low (Sahm rule)', sloos: 'Banks tightening business loans', claims: 'New jobless claims, thousands', quits: 'Workers quitting', copper_gold: 'Copper against gold', term_premium: 'Extra yield for holding 10 years', real_10y: '10 year yield after inflation', infl_5y5y: 'Inflation expected in 5 to 10 years', buffett: 'Shares against the economy', margin_debt: 'Money borrowed to buy shares' };
    var pc = { sahm: 1, sloos: 1, quits: 1, term_premium: 1, real_10y: 1, infl_5y5y: 1, buffett: 1 };
    var R = Object.keys(C).filter(function (k) { return pair(C[k].points).length > 12; }).map(function (k) { var p = pair(C[k].points), v = last(p)[1], y = E.yearAgo(p), a = y && y[y.length - 1], old = null; p.forEach(function (r) { if (Date.parse(r[0]) <= Date.parse(last(p)[0]) - 360 * 864e5) old = r[1]; }); return { n: nm[k] || words(k), k: k, pos: E.pctile(p.map(function (r) { return r[1]; }), v), p: old == null ? null : E.pctile(p.map(function (r) { return r[1]; }), old), text: k === 'margin_debt' ? '$' + fmt(v, 0) + 'bn' : k === 'copper_gold' ? fmt(v * 1000, 2) + ' per 1,000' : fmt(v, v > 100 ? 0 : 2) + (pc[k] ? '%' : ''), t: 'Since ' + nice(p[0][0]) + '\nAs of ' + nice(last(p)[0]), w: P[k] && /WATCH|ALERT|CRIT/.test(P[k].signal || '') }; }); if (R.length < 4) return null;
    var W = R.filter(function (r) { return r.w; }); if (P.semis_leadership && /WATCH|ALERT|CRIT/.test(P.semis_leadership.signal || '')) W.push({ n: 'Chip shares against the market' }); var out = [{ type: 'strips', w: 12, title: 'Each measure within its own past', read: 'Right is near its highest since the record starts; the ring is a year ago', ends: ['lowest', 'highest'], tone: 'none', ringLabel: 'A year ago', rows: byDesc(R, 'pos') }];
    [['sahm', 'Recession warning: unemployment against its low', [{ v: 0.5, n: 'recession', c: 'dn' }], true], ['sloos', 'Banks tightening business loans', [{ v: 20, n: 'before past recessions', c: 'dn' }], true], ['buffett', 'Shares against the size of the economy', [], true], ['real_10y', '10 year yield after inflation', [], true]].forEach(function (x) { var p = pair(C[x[0]] && C[x[0]].points); if (p.length > 24) out.push({ type: 'hist', w: 6, title: x[1], read: '', f: F.pct(x[0] === 'buffett' ? 0 : 1), yoy: true, bad: x[3], lines: x[2], series: [{ n: nm[x[0]], p: thin(p, 700) }] }); });
    return { read: (has(s.score_0_100) ? 'The ten measures together score ' + fmt(s.score_0_100, 0) + ' of 100, where higher is a later and weaker cycle. ' : '') + (W.length ? (W.length === 1 ? 'One is on watch: ' : W.length + ' are on watch: ') + list(W.map(function (r) { return r.n.charAt(0).toLowerCase() + r.n.slice(1); })) + '.' : 'None of them is on watch.'), asOf: d.generated_at, panels: out.slice(0, 3) };
  } });

  /* Who lends to the US government, and what the debt costs */
  E.add('sovereign.html', { docs: ['data/sovereign-fiscal.json'], view: function (d) {
    var t = (d && d.tic) || {}, f = (d && d.fiscal) || {}, s = (d && d.debt_service) || {}, T = pair(t.total), D = pair(f.deficit_ttm), I = pair(get(s, 'avg_interest') && s.avg_interest['Total Interest-bearing Debt']), H = rowsOf(t.ranking).filter(function (r) { return has(r.chg_12m_bn) && has(r.holdings_bn) && (!t.as_of || r.as_of === t.as_of); }).map(function (r) { return { country: String(r.country).replace(/\s*\d\/\s*$/, '').replace('Carib Bnkng Ctrs', 'Caribbean banking centers'), holdings_bn: r.holdings_bn, chg_12m_bn: r.chg_12m_bn }; }); if (!D.length && !H.length) return null;
    var P = [], up = byDesc(H, 'chg_12m_bn')[0], dn = byAsc(H, 'chg_12m_bn')[0];
    if (H.length) P.push({ type: 'rank', w: 6, title: 'Which countries bought and which sold', read: 'Change in Treasury holdings over a year, billions of dollars', f: F.s(0), ref: 0, rows: byDesc(H, 'chg_12m_bn').map(function (r) { return { n: r.country, v: r.chg_12m_bn, t: 'Holds $' + fmt(r.holdings_bn, 0) + ' billion' }; }) });
    if (D.length > 24) P.push({ type: 'hist', w: 6, title: 'The deficit over the past 12 months', read: 'Billions of dollars', f: F.n(0), yoy: true, bad: true, series: [{ n: 'Deficit', p: D }] });
    if (I.length > 24) P.push({ type: 'hist', w: T.length > 24 ? 6 : 12, title: 'Average interest the government pays', read: 'On all its debt', f: F.pct(2), yoy: true, bad: true, series: [{ n: 'Average rate', p: I }] });
    return { read: (D.length ? 'The US government borrowed $' + fmt(last(D)[1] / 1000, 2) + ' trillion over the past 12 months' + (has(s.total_debt_latest_tn) ? ' and owes $' + fmt(s.total_debt_latest_tn, 1) + ' trillion' : '') + (has(s.implied_annual_interest_bn) && I.length ? '; at ' + fmt(last(I)[1], 2) + '% that costs about $' + fmt(s.implied_annual_interest_bn / 1000, 2) + ' trillion a year' : '') + '. ' : '') + (up && dn && up !== dn ? up.country + ' added the most Treasuries' + (dn.chg_12m_bn < 0 ? ' and ' + dn.country + ' cut the most.' : '.') : ''), sub: t.as_of ? 'Foreign holdings are for ' + nice(t.as_of + '-01') + ', the latest file read; the deficit is for ' + nice((f.as_of || '') + '-01') : '', asOf: d.generated_at, panels: P };
  } });

  /* Stress and froth, from 77 gauges */
  E.add('risk.html', { docs: ['data/risk.json', 'data/warm/risk/series/STRESS.json.gz', 'data/warm/risk/series/FROTH.json.gz'], view: function (d, a, b) {
    function rows(k) { var t = d && d.tables && d.tables[k]; return t ? t.rows.map(function (r) { var o = {}; t.columns.forEach(function (c, i) { o[c] = r[i]; }); return o; }) : []; }
    var S = pair(a && a.points), G = pair(b && b.points), R = rows('pillars').concat(rows('froth_pillars')).filter(function (r) { return has(r.score); }), Q = rows('drivers').filter(function (r) { return has(r['percentile now']) && !/\u2191\s*$/.test(r.gauge); }), P = []; if (!R.length) return null;
    var hot = byDesc(rows('pillars'), 'score')[0], now = S.length ? last(S)[1] : null, fr = G.length ? last(G)[1] : null;
    P.push({ type: 'strips', w: 6, title: 'Where the stress is', read: 'Each group of gauges, 100 is the most stressed since 1990; the ring is three months ago', ends: ['calm', 'stressed'], ringLabel: '3 months ago', rows: byDesc(R, 'score').map(function (r) { return { n: r.label, pos: r.score, p: num(r['3m ago']), text: fmt(r.score, 0), t: r['hottest gauge'] ? 'Hottest: ' + plain(r['hottest gauge']) : '' }; }) });
    if (Q.length) P.push({ type: 'rank', w: 6, title: 'The gauges furthest from normal', read: 'Place within each one\u2019s own past', f: F.n(0), min: 0, max: 100, rows: byDesc(Q, 'percentile now').slice(0, 14).map(function (r) { return { n: plain(r.gauge), v: r['percentile now'], p: has(r['1m change']) ? r['percentile now'] - r['1m change'] : null, c: r['percentile now'] >= 90 ? 'dn' : 'warn', t: 'Latest ' + r['latest value'] + ' on ' + nice(r['as of']) }; }), ringLabel: 'A month ago' });
    if (S.length > 200) P.push({ type: 'hist', w: 12, title: 'Stress and froth since 1990', read: 'Stress peaks near market lows; froth peaks near market highs', f: F.n(0), lo: 0, hi: 100, yoy: true, bad: true, legend: [['Stress', 'dn'], ['Froth', 'acc']], series: [{ n: 'Stress', c: 'dn', p: weekly(S) }, { n: 'Froth', c: 'acc', p: weekly(G) }] });
    return { read: (now != null ? 'Stress reads ' + fmt(now, 0) + ' of 100' + (fr != null ? ' and froth ' + fmt(fr, 0) : '') + '. ' : '') + (hot ? hot.label + ' is the most strained group, at ' + fmt(hot.score, 0) + '.' : ''), asOf: d.as_of || d.generated_at, panels: P };
  } });
  function plain(g) { return String(g).replace('US EPU 30d mean', 'US policy uncertainty').replace('SOFR \u2013 IORB', 'Repo rate over the Fed\u2019s own rate').replace('GVZ (gold vol)', 'Gold volatility').replace('ICE BofA CCC & lower OAS', 'Spread on the weakest junk bonds').replace(/(\d+)d\b/g, '$1 day').replace(/ \((?:falling|low) = [a-z]+\)/, '').replace(/ \(log\)/, '').replace('realised vol', 'volatility').replace(/\u2013/g, 'to').replace('y/y', 'on a year'); }
  function weekly(p) { return p.filter(function (r, i) { return i === p.length - 1 || new Date(r[0]).getUTCDay() === 5; }); }

  /* What it costs to stay long each coin */
  E.add('funding/index.html', { docs: ['data/crypto-funding.json'], view: function (d) {
    var B = (d && d.by_coin) || {}, m = (d && d.market_composite) || {}, R = Object.keys(B).map(function (k) { var r = B[k], h = pair(r.history_daily), wk = h.length > 7 ? h[h.length - 8][1] : null; return { n: k, tk: null, v: num(r.annualized_pct), oi: num(r.oi_usd_b), z: num(r.funding_z_score), ch: num(r.change_24h_pct), h: h }; }).filter(function (r) { return r.v != null; }); if (R.length < 3) return null;
    R.sort(function (a, b) { return (b.oi || 0) - (a.oi || 0); }); var btc = R.filter(function (r) { return r.n === 'BTC'; })[0], neg = R.filter(function (r) { return r.v < 0; });
    return { read: 'Holding a leveraged long costs about ' + fmt(m.vw_funding_annualized_pct, 1) + '% a year across these coins' + (btc ? ', and ' + fmt(btc.v, 1) + '% on bitcoin' : '') + '. ' + (neg.length ? (neg.length === 1 ? 'Shorts are paying on ' : 'Shorts are paying on ') + list(neg.slice(0, 4).map(function (r) { return r.n; })) + ', a sign of crowded shorts.' : 'No coin has shorts paying.'), sub: 'Hyperliquid only, ' + (has(m.total_oi_usd_billions) ? '$' + fmt(m.total_oi_usd_billions, 1) + ' billion of open bets' : 'one exchange'), asOf: d.generated_at, panels: [
      { type: 'rank', w: 6, title: 'What longs pay, by coin', read: 'Percent a year, largest coins first; below zero, shorts pay', f: F.spct(1), ref: 0, rows: R.map(function (r) { return { n: r.n, v: r.v, c: r.v < 0 ? 'dn' : 'acc', t: '$' + fmt(r.oi, 2) + ' billion of open bets' }; }) },
      { type: 'quad', w: 6, title: 'Crowded or not', read: 'How unusual the cost is, against the price move of the day', x: { label: 'Cost against its last 20 days', f: F.s(1), ref: 0 }, y: { label: 'Price, 24 hours', f: F.spct(1), ref: 0 }, corners: ['Rising, longs not crowded', 'Rising, longs crowding in', 'Falling, longs leaving', 'Falling, longs still crowded'], pts: R.filter(function (r) { return r.z != null && r.ch != null; }).map(function (r, i) { return { n: r.n, x: r.z, y: r.ch, s: r.oi, l: Math.max(1, 12 - i) }; }) }] };
  } });

  /* The best engines held together, five ways of weighting */
  E.add('strategy-portfolio.html', { docs: ['data/strategy-portfolio.json'], view: function (d) {
    var W = (d && d.weightings) || {}, q = (d && d.equity_curves) || {}, nm = { equal_weight: 'Equal', inverse_vol: 'Calmer ones more', risk_parity: 'Equal risk', max_sharpe: 'Best return for risk', hrp: 'By family' }, A = rowsOf(d && d.per_engine).filter(function (r) { return has(r.net_mean_excess_pct); }); if (!A.length) return null;
    function wk(s) { var m = /(\d{4})-W(\d+)/.exec(s); if (!m) return s; var t = Date.UTC(+m[1], 0, 4), k = (new Date(t).getUTCDay() + 6) % 7; return new Date(t - k * 864e5 + ((+m[2] - 1) * 7 + 4) * 864e5).toISOString().slice(0, 10); }
    var wks = (q.weeks || []).map(wk), eq = W.equal_weight || {}, rec = get(d, 'recommended.weights') || {}, few = A.filter(function (r) { return /INSUFF/.test(r.alpha_status || ''); }).length, P = [];
    P.push({ type: 'rank', w: 6, title: 'What each engine added over the S&P 500', read: 'Average per call after costs', f: F.spct(1), ref: 0, rows: byDesc(A, 'net_mean_excess_pct').map(function (r) { return { n: E.cap(E.engine(String(r.engine).replace(/^eng:/, ''))), v: r.net_mean_excess_pct, t: r.n_picks + ' calls over ' + r.n_weeks + ' weeks' + (has(rec[r.engine]) ? '\nShare in the combined book ' + fmt(rec[r.engine] * 100, 0) + '%' : '') }; }) });
    if (wks.length > 8 && q.series && q.series.equal_weight) P.push({ type: 'hist', w: 6, title: 'Held together, equal shares', read: 'Gain over the S&P 500 since the record began', f: F.spct(1), yoy: false, band: false, series: [{ n: 'Equal shares', p: q.series.equal_weight.map(function (v, i) { return [wks[i], num(v)]; }).filter(function (r) { return r[1] != null; }) }] });
    var K = Object.keys(W).filter(function (k) { return has(W[k].total_return_pct); }); if (K.length > 2) P.push({ type: 'matrix', w: 12, title: 'Five ways to share the money between them', read: 'The last four were chosen knowing the result, so only equal shares is a fair test', cols: [{ n: 'Gain', f: F.spct(1) }, { n: 'Worst fall', f: F.spct(1) }, { n: 'Weeks up', f: F.pct(0), scale: 'seq' }], rows: K.map(function (k) { return { n: nm[k] || words(k), v: [W[k].total_return_pct, num(W[k].max_drawdown_pct), num(W[k].hit_rate_pct)] }; }) });
    return { read: 'Held in equal shares, ' + A.length + ' engines beat the S&P 500 by ' + fmt(eq.total_return_pct, 1) + '% over ' + (d.n_weeks || wks.length) + ' weeks.' + (few ? ' ' + (few === A.length ? 'None of them has' : few + ' of them ' + (few === 1 ? 'does not have' : 'do not have')) + ' a long enough record to count as proven.' : ''), sub: 'These engines were picked because they had done well, so expect less from here', asOf: d.generated_at, sla: 10, panels: P };
  } });

  /* The system's own paper money against the index */
  E.add('paper-book.html', { docs: ['data/paper-book.json'], view: function (d) {
    var H = rowsOf(d && d.history).filter(function (r) { return has(r.nav) && has(r.bench); }), R = rowsOf(d && d.positions).filter(function (r) { return has(r.weight_pct); }); if (H.length < 5) return null;
    var a = H[0], x = num(d.excess_vs_spy_pct);
    return { read: 'The paper book has returned ' + sgn(d.total_return_pct, 1) + '% since ' + nice(d.inception) + ' against ' + sgn(d.benchmark_return_pct, 1) + '% for the S&P 500' + (x == null ? '.' : x < 0 ? ', so following it has cost ' + fmt(-x, 1) + ' points.' : ', ' + fmt(x, 1) + ' points ahead.'), asOf: d.generated_at, panels: [
      { type: 'hist', w: 7, title: 'The book against the S&P 500', read: 'Both start at 100', f: F.n(1), yoy: false, band: false, legend: [['S&P 500', 'spx'], ['Paper book', 'acc']], series: [{ n: 'S&P 500', spx: true, p: H.map(function (r) { return [r.date, r.bench / a.bench * 100]; }) }, { n: 'Paper book', c: 'acc', p: H.map(function (r) { return [r.date, r.nav / a.nav * 100]; }) }] },
      { type: 'rank', w: 5, title: 'What it holds now', read: 'Share of the book', f: F.pct(1), rows: byDesc(R, 'weight_pct').map(function (r) { return { n: r.ticker, tk: r.ticker, v: r.weight_pct, c: 'acc' }; }) }] };
  } });

  /* What all the desks add up to */
  E.add('firm-book.html', { docs: ['data/firm-book.json'], view: function (d) {
    var f = (d && d.firm) || {}, S = rowsOf(d && d.sector_exposure).filter(function (r) { return has(r.net_pct); }), Q = rowsOf(d && d.equity_book).filter(function (r) { return has(r.net_pct); }), D = Object.keys((d && d.desk_contributions) || {}).map(function (k) { var r = d.desk_contributions[k]; return { n: r.name || words(k), v: num(r.capital_pct), t: r.note }; }).filter(function (r) { return r.v != null; }); if (!Q.length) return null;
    var L = byDesc(Q, 'net_pct'), top = L[0], low = L[L.length - 1], ends = L.length > 20 ? L.slice(0, 10).concat(L.slice(-10)) : L;
    return { read: 'Put together, the desks hold ' + fmt(f.equity_long_pct, 0) + '% in shares they like and ' + fmt(Math.abs(f.equity_short_pct || 0), 0) + '% against shares they do not. ' + (top.net_pct > 0 ? top.symbol + ' is the largest holding' : '') + (low.net_pct < 0 ? ' and ' + low.symbol + ' the largest bet against.' : '.'), sub: 'A model book. It is not your holdings.', asOf: d.generated_at, panels: [
      { type: 'rank', w: 4, title: 'Largest for and against', read: 'Share of the book', f: F.spct(1), ref: 0, rows: ends.map(function (r) { return { n: r.symbol, tk: r.symbol, v: r.net_pct, t: (r.name || '') + '\n' + Object.keys(r.desks || {}).join(', ') }; }) },
      { type: 'rank', w: 4, title: 'By sector', read: 'For minus against; the ring is both added up', f: F.spct(1), ref: 0, ringLabel: 'For plus against', rows: byDesc(S, 'net_pct').map(function (r) { return { n: r.sector === 'Unknown' ? 'No sector on file' : r.sector, v: r.net_pct, p: num(r.gross_pct) }; }) },
      { type: 'rank', w: 4, title: 'Which desk has the money', read: 'Share of capital', f: F.pct(0), rows: byDesc(D, 'v').map(function (r) { return { n: r.n, v: r.v, t: r.t, c: 'acc' }; }) }] };
  } });

  /* Pegged currencies: how close each one is to the edge of its band */
  E.add('part-pegs.html', { docs: ['data/fiat-peg-monitor.json'], view: function (d) {
    var nm = { HKD: 'Hong Kong dollar', DKK: 'Danish krone', CNY: 'Chinese yuan', SAR: 'Saudi riyal', AED: 'UAE dirham', QAR: 'Qatari riyal' };
    var R = byDesc(rowsOf(d && d.pegs).filter(function (r) { return r && has(r.pressure); }), 'pressure'); if (R.length < 3) return null;
    function edge(r) { return r.type === 'band' && has(r.distance_to_weak_edge_pct) ? fmt(r.distance_to_weak_edge_pct, 2) + '% from the weak edge of its band' : has(r.deviation_pct) ? (Math.abs(r.deviation_pct) < 0.005 ? 'on its peg' : fmt(Math.abs(r.deviation_pct), 3) + '% off its peg') : has(r.soft_weak_level) ? 'managed, worry starts near ' + fmt(r.soft_weak_level, 2) : ''; }
    var t = R[0], hot = R.filter(function (r) { return r.pressure >= 60; });
    return { read: (hot.length ? 'The ' + (nm[t.ccy] || t.ccy) + ' is the peg under most pressure, at ' + fmt(t.spot, 4) + ' to the dollar' + (edge(t) ? ', ' + edge(t) : '') + '.' : 'No peg is under pressure.') + (hot.length === 1 ? ' The next is the ' + (nm[R[1].ccy] || R[1].ccy) + ', at ' + fmt(R[1].pressure, 0) + ' of 100.' : ''), panels: [
      { type: 'rank', w: 12, title: 'Pressure on each peg', read: 'From 0, on its peg, to 100, at the edge of its band', f: F.n(0), noCut: true, rows: R.map(function (r) { return { n: (nm[r.ccy] || r.ccy) + (edge(r) ? ', ' + edge(r) : ''), v: r.pressure, c: r.pressure >= 60 ? 'dn' : r.pressure >= 40 ? 'warn' : 'up' }; }) }] };
  } });

  /* Where the model book's profit came from */
  E.add('pnl-attribution.html', { docs: ['data/pnl-attribution.json'], view: function (d) {
    var A = rowsOf(d && d.attribution_by_desk).filter(function (r) { return has(r.contribution_pct); }), q = rowsOf(d && d.equity_curve).filter(function (r) { return has(r.firm_cum_pct); }), f = (d && d.firm) || {}, al = (d && d.allocation_effect) || {}; if (!A.length || !q.length) return null;
    var S = byDesc(A, 'contribution_pct'), z = last(q);
    return { read: 'The model book is ' + (z.firm_cum_pct >= 0 ? 'up ' : 'down ') + fmt(Math.abs(z.firm_cum_pct), 1) + '% since ' + nice(q[0].date) + ', the S&P 500 is ' + (z.spy_cum_pct >= 0 ? 'up ' : 'down ') + fmt(Math.abs(z.spy_cum_pct), 1) + '%. ' + S[0].name + (S[0].contribution_pct > 0 ? ' added the most' : ' lost the least') + ' and ' + last(S).name + (last(S).contribution_pct < 0 ? ' lost the most.' : ' added the least.') + (has(al.allocator_value_add_pct) ? ' Sharing the money equally between desks would have done ' + (al.allocator_value_add_pct < 0 ? 'better by ' : 'worse by ') + fmt(Math.abs(al.allocator_value_add_pct), 1) + ' points.' : ''), sub: 'Hypothetical, before trading costs', asOf: d.generated_at, panels: [
      { type: 'water', w: 6, title: 'What each desk added or lost', read: 'Percentage points of the book', f: F.s(2), legs: S.map(function (r) { return { n: r.name, v: r.contribution_pct }; }) },
      { type: 'hist', w: 6, title: 'The book against the S&P 500', read: 'Gain since the start', f: F.spct(1), yoy: false, band: false, legend: [['S&P 500', 'spx'], ['Model book', 'acc'], ['Equal shares', 'mute']], series: [{ n: 'S&P 500', spx: true, p: E.pts(q, 'date', 'spy_cum_pct') }, { n: 'Model book', c: 'acc', p: E.pts(q, 'date', 'firm_cum_pct') }, { n: 'Equal shares', c: 'mute', p: E.pts(q, 'date', 'equalweight_cum_pct') }] }] };
  } });
})(window);
