/* jh-copp-rule.js 1.0.0 (2027-01-02) jh-reskin-skip - copp-rule.html: Khalid's buy rule, its reading today and its record.
   Reads data/copp-gate.json, data/copp-gate/names.json (justhodl-copp-gate, every morning), data/copp-gate/record.json (scripts/copp_gate/record.py, monthly) and
   data/spx-options-volume.json (justhodl-spx-options-volume, every trading day). The answer for a name is jh-copp-gate.js's own, the same as on every page. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); }, S = { span: '10', who: 'stocks', cw: 'industries', view: 'table' }, UP = '#6fb1ff', DN = '#ff7a3d', GREY = '#3a414f';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], VER = [['hold', 'Holding, no rule'], ['spx', 'S&P 500 rising only'], ['sector', 'Sector rising only'], ['own', 'Its own Copp rising only'], ['dxy', 'Dollar not rising only'], ['three', 'S&P 500, sector and own'], ['all', 'Your whole rule: all four'], ['both', 'Your rule for the index: S&P 500 and dollar']];
  var WHO = [['stocks', 'S&P 500 stocks, from 2000'], ['index', 'The S&P 500, from 1988'], ['industries', '49 industries, from 1973']];
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + +d.slice(8, 10) + ', ' + d.slice(0, 4) : '–'; }
  function num(d) { return Date.parse(d + 'T00:00:00Z') / 864e5; }
  function iso(x) { return new Date(Math.round(x) * 864e5).toISOString().slice(0, 10); }
  function fx(v, n) { return v == null ? '–' : (v < 0 ? '−' : '') + Math.abs(v).toFixed(n); }
  function pc(v, n) { return v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(n == null ? 1 : n) + '%'; }
  function col(v) { return v == null ? '–' : '<span class="' + (v < 0 ? 'ng' : 'pg') + '">' + pc(v) + '</span>'; }
  function tri(up, good) { return '<span style="color:' + (good ? UP : DN) + '">' + (up ? '▲' : '▼') + '</span> '; }
  function word(s) { return s === 'r' ? 'rising' : s === 'f' ? 'falling' : 'no reading'; }
  function get(u) { return fetch(u + '?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(u.split('/').pop() + ' ' + r.status); return r.json(); }); }
  function chips(id, list, cur, cb) {
    $(id).innerHTML = list.map(function (x) { return '<button type="button" class="chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    $(id).onclick = function (e) { var t = e.target.closest('[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function thead(l) { return '<thead><tr>' + l.map(function (x, i) { return '<th' + (i ? '' : ' class="l"') + '>' + x + '</th>'; }).join('') + '</tr></thead>'; }

  /* ---------- today ---------- */
  function now() {
    var d = S.d, g = S.g, m = g.market(), x = d.market.spx, y = d.market.dxy, c = d.counts, up = d.sectors.filter(function (q) { return q.s === 'r'; }), b = $('cr-say');
    b.className = 'say' + (m.open ? ' open' : '');
    b.innerHTML = g.stale ? '<b>No stock or fund buys now</b>The Copp reading is missing or too old, so everything stays closed until it is back.' : m.open ? '<b>Stock and fund buys are open</b>A name also needs its sector\u2019s and its own Copp rising: ' + c.stocks.open.toLocaleString('en-US') + ' stocks pass today.' :
      '<b>No stock or fund buys now</b>' + (x.s === 'r' ? '' : 'The S&amp;P 500\u2019s Copp has been ' + word(x.s) + ' since ' + day(x.since) + '. ') + (y.s === 'f' ? '' : 'The dollar\u2019s Copp has been ' + word(y.s) + ' since ' + day(y.since) + '. ') + (m.by.length > 1 ? 'Both have to turn before anything is a buy again.' : 'It has to turn before anything is a buy again.');
    var card = function (h, big, good, p) { return '<div class="card ' + (good ? 'good' : 'bad') + '"><h3>' + h + '</h3><strong>' + big + '</strong><p>' + p + '</p></div>'; };
    var was = function (q) { return 'Copp <span class="n">' + fx(q.v, 2) + '</span>, four weeks earlier <span class="n">' + fx(q.v4, 2) + '</span>. ' + (q.s === 'r' ? 'Rising' : 'Falling') + ' since ' + day(q.since) + '.'; };
    $('cr-cards').innerHTML = card('S&amp;P 500', tri(x.s === 'r', x.s === 'r') + word(x.s), x.s === 'r', was(x)) + card('Dollar index (DXY)', tri(y.s === 'r', y.s === 'f') + word(y.s), y.s === 'f', was(y) + ' Rising closes buys.') +
      card('Sectors', up.length + ' of ' + d.sectors.length + ' rising', up.length > 5, up.length ? up.map(function (q) { return esc(q.name) + ' (' + q.t + ')'; }).join(', ') + '.' : 'None.') +
      card('Stocks', c.stocks.own_rising.toLocaleString('en-US') + ' rising', c.stocks.open > 0, 'Of ' + c.stocks.names.toLocaleString('en-US') + ' US stocks. In ' + c.stocks.own_and_sector_rising.toLocaleString('en-US') + ' the sector rises too. Buys open now: ' + c.stocks.open.toLocaleString('en-US') + '.');
  }
  function ask() {
    var t = $('cr-q').value.trim().toUpperCase(), a = $('cr-a'), v; if (!t) { a.innerHTML = ''; return; }
    if (!S.g.find(t)) { a.innerHTML = '<b>' + esc(t) + '</b> is not in the list of US stocks and funds.'; return; }
    v = S.g.of(t); a.innerHTML = '<b>' + esc(t) + (v.k === 'cash' ? '</b> is a Treasury bill or cash fund: the rule doesn\u2019t apply.' : v.open ? ' may be bought.</b> Everything it needs is rising and the dollar is not.' : ' is to watch, not to buy.</b> ' + esc(v.why.replace(/^Watch, not a buy: /, '').replace(/^./, function (c) { return c.toUpperCase(); })));
  }

  /* ---------- charts ---------- */
  function ticks(a, b, n) { var r = b - a || 1, st = Math.pow(10, Math.floor(Math.log10(r / n))), e = r / n / st, o = []; st *= e > 5 ? 10 : e > 2 ? 5 : e > 1 ? 2 : 1; for (var v = Math.ceil(a / st) * st; v <= b + 1e-9; v += st) o.push(+v.toFixed(6)); return o; }
  /* lines: [{p: [[day, value]], c: colour}], strip: [[from, to, colour]] above the plot, never on it */
  function draw(W, o) {
    var H = W < 600 ? 160 : 190, L = 50, R = 14, top = o.strip ? 22 : 10, bot = H - 20, a = o.a, b = o.b, all = [], s = '', f = o.log ? Math.log : function (v) { return v; };
    var P = o.lines.map(function (l) { return l.p.filter(function (q) { return q[0] >= a && q[0] <= b && q[1] != null; }); }); P.forEach(function (p) { p.forEach(function (q) { all.push(q[1]); }); });
    if (!all.length) return '';
    var lo = Math.min.apply(null, all), hi = Math.max.apply(null, all); if (o.zero) { lo = Math.min(0, lo); hi = Math.max(0, hi); } if (o.log) { lo *= .93; hi *= 1.06; } else { var pad = (hi - lo) * .06 || 1; lo = o.zero && lo === 0 ? 0 : lo - pad; hi += pad; }
    var X = function (d) { return L + (d - a) / (b - a) * (W - L - R); }, Y = function (v) { return top + (f(hi) - f(v)) / (f(hi) - f(lo)) * (bot - top); };
    (o.strip || []).forEach(function (w) { var x0 = Math.max(a, w[0]), x1 = Math.min(b, w[1]); if (x1 > x0) s += '<rect x="' + X(x0).toFixed(1) + '" y="4" width="' + Math.max(1, X(x1) - X(x0)).toFixed(1) + '" height="8" fill="' + w[2] + '"/>'; });
    var tk = o.log ? [25, 50, 100, 200, 400, 800, 1600, 3200, 6400].filter(function (v) { return v > lo && v < hi; }) : ticks(lo, hi, 4);
    tk.forEach(function (v) { s += '<line class="' + (v === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '"/><text x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + (o.u === 'x' ? Math.round(v * 100) + '%' : v.toLocaleString('en-US')) + '</text>'; });
    var y0 = +iso(a).slice(0, 4), y1 = +iso(b).slice(0, 4), st = Math.max(1, Math.ceil((y1 - y0) / (W < 600 ? 5 : 11)));
    for (var y = y0 + 1; y <= y1; y += st) { var at = X(num(y + '-01-01')); if (at < W - R - 14) s += '<text x="' + at.toFixed(1) + '" y="' + (H - 5) + '" text-anchor="middle">' + y + '</text>'; }
    P.forEach(function (p, i) {
      var l = o.lines[i], d = '', h = '';
      if (l.bars) { p.forEach(function (q) { var m = 'M' + X(q[0]).toFixed(1) + ' ' + Y(0).toFixed(1) + 'V' + Y(q[1]).toFixed(1); if (q[2]) h += m; else d += m; }); s += '<path d="' + d + '" stroke="#4d5a70" stroke-width="1"/><path d="' + h + '" stroke="' + l.c + '" stroke-width="2"/>'; return; }
      p.forEach(function (q, k) { d += (k && q[0] - p[k - 1][0] < 60 ? 'L' : 'M') + X(q[0]).toFixed(1) + ' ' + Y(q[1]).toFixed(1); });
      s += '<path d="' + d + '" fill="none" stroke="' + l.c + '" stroke-width="1.8" stroke-linejoin="round"/>';
    });
    var id = S.geo.push({ a: a, b: b, L: L, R: R, W: W, o: o, P: P }) - 1;
    return '<svg class="ch" data-i="' + id + '" viewBox="0 0 ' + W + ' ' + H + '" height="' + H + '" role="img" aria-label="' + esc(o.name) + '">' + s + '<line class="cross" x1="-9" x2="-9" y1="' + top + '" y2="' + bot + '" stroke="#e8ebf1" stroke-opacity=".5"/></svg>';
  }
  function hist(q) { var h = q.hist || [q.w, []], a = num(h[0]); return h[1].map(function (v, k) { return [a + 7 * k, v]; }); }
  function strip(q, good) { var t = q.turns || [], end = num(q.w) + 7; return t.map(function (x, k) { return [num(x[0]), k + 1 < t.length ? num(t[k + 1][0]) : end, x[1] === good ? UP : DN]; }); }
  function width(id) { return Math.max(320, $(id).clientWidth || 1000); }
  function charts() {
    S.geo = []; var W = width('cr-charts'), m = S.d.market, end = num(m.spx.w) + 7, out = '';
    [[m.spx, 'r', 'S&P 500', 'rising allows buys'], [m.dxy, 'f', 'Dollar index (DXY)', 'rising closes buys']].forEach(function (x) {
      var q = x[0], p = hist(q); if (!p.length) return;
      var a = S.span === 'all' ? p[0][0] : S.span === '1996' ? num('1996-01-01') : end - 365.25 * +S.span;
      out += '<div class="pn"><b>' + esc(x[2]) + ', Copp</b><span>weekly, ' + x[3] + '</span><span class="v">' + fx(q.v, 1) + '</span><span class="mut">' + day(q.w) + '</span></div>' + draw(W, { a: a, b: end, lines: [{ n: 'Copp', p: p, c: '#e8ebf1' }], strip: strip(q, x[1]), zero: true, name: x[2] + ' Copp', f: 1 });
    });
    $('cr-charts').innerHTML = out; if (S.r) grow(); if (S.o) opChart();
  }
  function grow() {
    var r = S.r.market.lines, w = S.view === 'year', mk = function (k) { var p = r.t.map(function (t, i) { return [t, r[k][i]]; }); return w ? p.slice(13).map(function (q, i) { return [q[0], 100 * (q[1] / p[i][1] - 1)]; }) : p; };
    var L = [{ n: 'Holding', p: mk('hold'), c: '#e8ebf1' }, { n: 'S&P 500 rule', p: mk('spx'), c: UP }, { n: 'With the dollar rule', p: mk('both'), c: '#ffb454' }];
    $('cr-grow').innerHTML = '<div class="pn" style="margin-top:18px"><b>' + (w ? 'Change on a year' : '$100 in the S&amp;P 500 since ' + iso(r.t[0]).slice(0, 4)) + '</b><span>with dividends, every four weeks' + (w ? '' : ', each step up the same percent') + '</span></div><div class="keys">' + L.map(function (l) { return '<span><i style="background:' + l.c + '"></i>' + esc(l.n) + ' <b class="v">' + (w ? pc(l.p[l.p.length - 1][1]) : '$' + Math.round(l.p[l.p.length - 1][1]).toLocaleString('en-US')) + '</b></span>'; }).join('') + '</div>' +
      draw(width('cr-grow'), { a: r.t[0], b: r.t[r.t.length - 1] + 20, lines: L, log: !w, zero: w, name: 'Growth with and without the rule', f: w ? 1 : 0 });
  }
  function opChart() {
    var l = S.o.line, p = l.d.map(function (d, i) { return [num(d), l.adj[i], l.huge[i]]; }), a = p[0][0] - 3, b = p[p.length - 1][0] + 4;
    $('cr-op-chart').innerHTML = '<div class="pn"><b>Each day\u2019s volume against a normal day</b><span>two years, 100% is normal</span></div><div class="keys"><span><i style="background:#4d5a70"></i>Ordinary</span><span><i style="background:#ffd24a"></i>Huge</span><span><i style="background:' + UP + '"></i>Strip: S&amp;P 500 Copp rising</span><span><i style="background:' + DN + '"></i>Falling</span></div>' +
      draw(width('cr-op-chart'), { a: a, b: b, lines: [{ n: 'Volume', p: p, c: '#ffd24a', bars: true }], strip: strip(S.d.market.spx, 'r'), zero: true, name: 'S&P 500 options volume', u: 'x' });
  }
  function hover(e) {
    var el = e.target.closest && e.target.closest('svg.ch'), t = $('tip'); [].forEach.call(document.querySelectorAll('.cross'), function (c) { c.setAttribute('x1', -9); c.setAttribute('x2', -9); });
    var g = el && S.geo[+el.getAttribute('data-i')]; if (!g) { t.hidden = true; return; }
    var r = el.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * g.W, d = g.a + (x - g.L) / (g.W - g.L - g.R) * (g.b - g.a); if (d < g.a || d > g.b) { t.hidden = true; return; }
    var c = el.querySelector('.cross'), h = '', at = null; c.setAttribute('x1', x); c.setAttribute('x2', x);
    g.P.forEach(function (p, i) { var k = 0, j = p.length; while (k < j) { var m = (k + j) >> 1; if (p[m][0] < d) k = m + 1; else j = m; } var q = p[k] && p[k - 1] && d - p[k - 1][0] < p[k][0] - d ? p[k - 1] : p[k] || p[k - 1]; if (!q) return; at = at || q[0]; h += '<br>' + esc(g.o.lines[i].n) + ' ' + (g.o.u === 'x' ? Math.round(q[1] * 100) + '% of normal' + (q[2] ? ', huge' : '') : g.o.f ? fx(q[1], 1) : '$' + Math.round(q[1]).toLocaleString('en-US')); });
    (g.o.strip || []).some(function (w) { if (d >= w[0] && d < w[1]) { h += '<br><span style="color:' + w[2] + '">' + (w[2] === UP ? 'Allows buys' : 'Closes buys') + '</span>'; return true; } return false; });
    t.innerHTML = '<b>' + day(iso(at || d)) + '</b>' + h; t.hidden = false; t.style.left = Math.max(6, Math.min(window.innerWidth - t.offsetWidth - 8, e.clientX + 16)) + 'px'; t.style.top = Math.max(6, Math.min(window.innerHeight - t.offsetHeight - 8, e.clientY + 16)) + 'px';
  }

  /* ---------- tables ---------- */
  function sectors() {
    var d = S.d, r = d.sectors.slice().sort(function (a, b) { return (b.s === 'r') - (a.s === 'r') || (b.v - b.v4) - (a.v - a.v4); }), row = function (q, k) { return '<tr' + (k ? ' class="bench"' : '') + '><th>' + esc(q.name) + '<small>' + esc(k ? 'index' : q.t) + '</small></th><td class="l">' + tri(q.s === 'r', q.s === 'r') + word(q.s) + '</td><td>' + day(q.since) + '</td><td>' + fx(q.v, 1) + '</td><td>' + fx(q.v4, 1) + '</td><td>' + (q.v == null || q.v4 == null ? '–' : '<span class="' + (q.v < q.v4 ? 'ng' : 'pg') + '">' + (q.v < q.v4 ? '−' : '+') + Math.abs(q.v - q.v4).toFixed(1) + '</span>') + '</td></tr>'; };
    var n = r.filter(function (q) { return q.s === 'r'; }).length;
    $('cr-sec-say').textContent = 'A stock needs its own sector here to be rising. ' + n + ' of ' + r.length + ' are, as of the week of ' + day(d.week) + '.';
    $('cr-sectors').innerHTML = thead(['', 'Copp is', 'Since', 'Copp now', 'Four weeks<br>earlier', 'Change']).replace('<th>Copp is', '<th class="l">Copp is') + '<tbody>' + row(d.market.spx, 1) + r.map(function (q) { return row(q, 0); }).join('') + '</tbody>';
  }
  function versions(w) { var r = S.r; return w === 'stocks' ? r.stocks.versions : w === 'industries' ? r.industries.versions : r.market.versions['with dividends']; }
  function label(k) { return (VER.filter(function (x) { return x[0] === k; })[0] || [k, k])[1]; }
  function test() {
    var r = S.r, V = versions(S.who), st = r.stocks.versions, h = st.hold.all, a = st.all, keys = Object.keys(V), sp = Object.keys(V.hold.spans);
    $('cr-test-say').innerHTML = 'The rule avoids the long bear markets and misses much of every recovery. In S&amp;P 500 stocks since 2000 your whole rule made <b>' + a.all.cagr + '% a year</b> against ' + h.cagr + '% for holding them, with a worst fall of <b>' + fx(a.all.worst, 0) + '%</b> instead of ' + fx(h.worst, 0) + '%. It was invested ' + Math.round(a.invested) + '% of the time. Money waiting earned Treasury bill interest, and each trade cost ' + r.cost_each_way_pct + '%.';
    chips('cr-who', WHO, S.who, function (k) { S.who = k; test(); });
    chips('cr-view', [['table', '$100 over time'], ['year', 'Change on a year']], S.view, function (k) { S.view = k; test(); });
    var order = ['S&P 500', 'hold', 'all', 'both', 'three', 'spx', 'sector', 'own', 'dxy'].filter(function (k) { return keys.indexOf(k) >= 0; });
    $('cr-test').innerHTML = thead(['', 'Return<br>a year', 'Worst<br>fall'].concat(sp.map(function (s) { return esc(s) + '<br>a year'; }), ['Time<br>invested', 'Weeks with<br>nothing owned', 'Buys<br>a year'])) + '<tbody>' + order.map(function (k) {
      var v = V[k]; return '<tr' + (k === 'S&P 500' || k === 'hold' && S.who === 'index' ? ' class="bench"' : '') + '><th>' + esc(k === 'hold' && S.who === 'index' ? 'S&P 500, held' : k === 'S&P 500' ? 'S&P 500, held' : label(k)) + '</th><td>' + v.all.cagr + '%</td><td>' + fx(v.all.worst, 0) + '%</td>' + sp.map(function (s) { var q = (v.spans || {})[s]; return '<td>' + (q ? fx(q.cagr, 1) + '%' : '–') + '</td>'; }).join('') + '<td>' + Math.round(v.invested) + '%</td><td>' + Math.round(v.nothing_owned) + '%</td><td>' + (v.buys_a_year >= 10 ? Math.round(v.buys_a_year) : v.buys_a_year) + '</td></tr>';
    }).join('') + '</tbody>';
    var b = r.stocks.buys.all, z = r.stocks.years.filter(function (y) { return !y[2]; }).map(function (y) { return y[0]; });
    $('cr-buys').innerHTML = 'A stock that passed all four made ' + pc(b.year.gain) + ' on average in its next year, ' + (Math.abs(b.year.against) < 1 ? 'the same as the S&amp;P 500 (' + pc(b.year.against) + ' against it)' : pc(b.year.against) + ' against the S&amp;P 500') + ', and stood ' + Math.round(b.over_low) + '% above its low of the year when the rule let it in. Years with no buy at all: ' + z.join(', ') + '. ' + esc(r.stocks.note) + '.';
    grow();
  }
  function crises() {
    var V = versions(S.cw), ids = Object.keys(V.hold.crises), best = (S.cw === 'index' ? ['hold', 'both', 'spx', 'dxy'] : ['hold', 'all', 'spx', 'sector', 'own', 'dxy']).filter(function (k) { return V[k]; }), his = { '1998': 1, '2008': 1, '2019-20': 1 };
    ids.sort(function (a, b) { return (his[b] || 0) - (his[a] || 0) || (a < b ? -1 : 1); });
    chips('cr-cw', [WHO[2], WHO[1], WHO[0]], S.cw, function (k) { S.cw = k; crises(); });
    var w = S.r.industries.versions, st = S.r.stocks.versions, c = w.hold.crises, q = w.all.crises, lost = function (v) { return v >= 0 ? 'lost nothing' : 'lost ' + fx(-v, 0) + '%'; };
    $('cr-cr-say').innerHTML = 'The starred three are the ones you ask for. Your rule kept money out of 1998 and 2008 and <b>failed in the Covid crash</b>: Copp turned down a month after the February 2020 high, when most of the fall was over. In the 49 industries 1998 took ' + fx(-c['1998'].fall, 0) + '% and the rule ' + lost(q['1998'].fall) + ', 2008 took ' + fx(-c['2008'].fall, 0) + '% and the rule ' + lost(q['2008'].fall) + ', and 2019 to 2020 took ' + fx(-c['2019-20'].fall, 0) + '% and the rule ' + lost(q['2019-20'].fall) + (q['2019-20'].fall < c['2019-20'].fall ? ', worse than holding' : '') + '. In the year after those lows it made ' + ['1998', '2008', '2019-20'].map(function (k) { return fx(q[k].year_after, 0) + '%'; }).join(', ') + ', against ' + ['1998', '2008', '2019-20'].map(function (k) { return fx(c[k].year_after, 0) + '%'; }).join(', ') + ' for holding.' + (S.cw === 'stocks' ? ' Single stocks start in 2000, because Copp needs two years of prices.' : '');
    $('cr-crises').innerHTML = '<thead><tr><th class="l"></th>' + ids.map(function (i) { return '<th colspan="2">' + esc(i.replace('-', ' to ')) + (his[i] ? ' ★' : '') + '</th>'; }).join('') + '</tr><tr><th class="l">' + (S.cw === 'stocks' ? 'S&amp;P 500 stocks' : S.cw === 'index' ? 'The S&amp;P 500' : '49 industries') + '</th>' + ids.map(function () { return '<th>In the fall</th><th>Year after</th>'; }).join('') + '</tr></thead><tbody>' + best.map(function (k) { return '<tr' + (k === 'hold' ? ' class="bench"' : '') + '><th>' + esc(label(k)) + '</th>' + ids.map(function (i) { var z = V[k].crises[i] || {}; return '<td>' + col(z.fall) + '</td><td>' + col(z.year_after) + '</td>'; }).join('') + '</tr>'; }).join('') + '</tbody>';
  }
  function late() {
    var l = S.r.market.lateness.slice().reverse(), lows = l.filter(function (x) { return x.what === 'low'; }).map(function (x) { return x.weeks; }).sort(function (a, b) { return a - b; });
    $('cr-late-say').innerHTML = 'After a big low the rule waited ' + lows[0] + ' to ' + lows[lows.length - 1] + ' weeks, half the time more than ' + lows[lows.length >> 1] + ', and the S&amp;P 500 had already climbed by then. At several highs it was out before the fall began.';
    $('cr-late').innerHTML = thead(['Turn of the S&amp;P 500', 'Day', 'Copp turned', 'Weeks after', 'S&amp;P 500 by then']) + '<tbody>' + l.map(function (x) { return '<tr><th>' + (x.what === 'low' ? 'Low' : 'High') + '</th><td>' + day(x.day) + '</td><td>' + day(x.turned) + '</td><td>' + (x.weeks < 0 ? Math.abs(x.weeks) + ' before' : x.weeks) + '</td><td>' + col(x.moved) + '</td></tr>'; }).join('') + '</tbody>';
  }
  function options() {
    var o = S.o, t = o.today, E = o.record.eras, W = o.record.whole, C = o.record.crises, n = Object.keys(E);
    $('cr-op-say').innerHTML = '<b>' + esc(t.words) + '</b> ' + day(o.day) + '. ' + esc(o.say) + ' It stands here as context and never opens a buy that Copp closes.';
    opChart();
    var c8 = C['2008'], c9 = C['2019 to 2020'], cell = function (x) { return '<td>' + col(x && x.r63) + '<small>' + (x ? x.n : 0) + (x && x.n === 1 ? ' time' : ' times') + '</small></td>'; };
    $('cr-op-kinds').innerHTML = '<thead><tr><th class="l">Kind of huge day</th><th colspan="' + n.length + '">S&amp;P 500, three months later</th><th>Fell 10% more<br>in three months</th><th>2008 ★</th><th>2019 to<br>2020 ★</th><th class="l">Tells direction</th></tr><tr><th class="l"></th>' + n.map(function (k) { return '<th>' + esc(k) + '</th>'; }).join('') + '<th>times in 100</th><th></th><th></th><th></th></tr></thead><tbody><tr class="bench"><th>Any day</th>' + n.map(function (k) { return '<td>' + col(E[k].any.r63) + '</td>'; }).join('') + '<td>' + W.any.fell10 + '</td><td>' + col(c8.any.r63) + '</td><td>' + col(c9.any.r63) + '</td><td class="l">–</td></tr>' +
      o.kinds.map(function (k) { return '<tr><th>' + esc(k.name) + '</th>' + n.map(function (q) { return cell(E[q][k.id]); }).join('') + '<td>' + (W[k.id].fell10 == null ? '–' : W[k.id].fell10) + '</td>' + cell(c8[k.id]) + cell(c9[k.id]) + '<td class="l">' + { no: 'No', few: 'Too few to tell', up: 'Up, in both halves', down: 'Down, in both halves' }[k.direction] + '</td></tr>'; }).join('') + '</tbody>';
    var h = o.huge.slice(-6).reverse();
    $('cr-op-last').innerHTML = 'Latest huge days: ' + h.map(function (x) { return day(x[0]) + ' (' + Math.round(x[1] * 100) + '% of normal, S&amp;P 500 ' + pc(x[3]) + ', ' + (x[2].split('_')[1]) + ' heavy)'; }).join('; ') + '. ' + esc(o.missing);
  }
  function rules() {
    var d = S.d;
    $('cr-rules').innerHTML = ['<b>Copp:</b> the Coppock button on your chart, on weekly closes. Only finished weeks count, so the answer can change once a week.', '<b>Rising and falling:</b> ' + esc(d.rule), '<b>A stock:</b> the S&amp;P 500, its sector fund and the stock rising, the dollar not rising. A stock with no known sector is closed.', '<b>A stock fund:</b> the S&amp;P 500 and the fund itself rising, the dollar not rising. Inverse funds too.', '<b>A bond, gold or other fund:</b> the fund itself rising, the dollar not rising.', '<b>Too little history:</b> under two years of prices there is no Copp, so the name is closed.', '<b>Treasury bill and cash funds:</b> the rule doesn\u2019t apply. Coins, currencies and futures keep their own rules.', '<b>Nothing published on time:</b> after ' + day((d.good_until || '').slice(0, 10)) + ' without a new reading everything closes.'].map(function (x) { return '<li>' + x + '</li>'; }).join('');
    var all = (d.sources || []).concat(S.r ? S.r.sources || [] : [], S.o ? S.o.sources || [] : []), seen = {};
    $('cr-src').innerHTML = 'Sources: ' + all.filter(function (s) { if (seen[s.name]) return false; seen[s.name] = 1; return true; }).map(function (s) { return '<a href="' + esc(s.url) + '" rel="noopener">' + esc(s.name) + '</a> (' + esc(s.note) + ')'; }).join('; ') + '. Tested with only what was known each week, companies that are gone included, and trades a week after the signal at Monday\u2019s close.';
  }
  function soft(u) { return get(u).catch(function () { return null; }); }
  Promise.all([get('/data/copp-gate.json'), get('/data/copp-gate/names.json'), soft('/data/copp-gate/record.json'), soft('/data/spx-options-volume.json')]).then(function (x) {
    S.d = x[0]; S.g = new window.JHCoppGate.Gate(x[0], x[1]); S.r = x[2]; S.o = x[3];
    now(); var sp = function (k) { S.span = k; spans(); charts(); }, spans = function () { chips('cr-span', [['2', '2 years'], ['10', '10 years'], ['1996', 'Since 1996'], ['all', 'Everything']], S.span, sp); }; spans();
    charts(); sectors(); rules();
    if (S.r) { test(); crises(); late(); } else ['s-test', 's-crises', 's-late'].forEach(function (i) { $(i).hidden = true; });
    if (S.o) options(); else $('s-options').hidden = true;
    $('cr-q').addEventListener('input', ask); var q = (location.hash.match(/[#&]t=([A-Za-z.\-]{1,8})/) || [])[1]; if (q) { $('cr-q').value = q.toUpperCase(); ask(); }
    ['pointermove', 'pointerdown'].forEach(function (e) { document.addEventListener(e, hover); });
    var w = window.innerWidth, t; window.addEventListener('resize', function () { if (window.innerWidth === w) return; w = window.innerWidth; clearTimeout(t); t = setTimeout(charts, 150); });
    if (location.hash && !q) { var at = $(location.hash.slice(1)); if (at) at.scrollIntoView(); }
    document.documentElement.setAttribute('data-cr-ready', S.r && S.o ? '1' : 'part');
  }).catch(function (e) { $('cr-say').innerHTML = '<b>No stock or fund buys now</b>The Copp reading could not be read (' + esc(e.message) + '), so everything stays closed until it is back.'; document.documentElement.setAttribute('data-cr-ready', '0'); });
})();
