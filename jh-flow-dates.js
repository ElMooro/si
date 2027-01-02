/* jh-flow-dates.js 1.0.0 — flow-dates.html. Reads data/flow-dates.json (justhodl-flow-dates): coming quarter-ends, month-ends and
   options expiries, who may have to trade, and what held in the record. Blue is buying or a call, orange selling or a put. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BLUE = '#338ced', OR = '#e76624', GREEN = '#00a888', GOLD = '#d28e05', GREY = '#39404e', INK = '#e8ebf1';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var S = { d: null, kind: 'big', mkt: 'S', map: null, gapv: 'gap', gapr: '1996', testf: 'held', path: 'quarter_end', plan: 'bn' };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function sg(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  function pc(v, n) { return ok(v) ? sg(v, n == null ? 1 : n) + '%' : '–'; }
  function usd(v) { return !ok(v) ? '–' : (v < 0 ? '−' : '') + (Math.abs(v) >= 1000 ? '$' + num(Math.abs(v) / 1000, 2) + ' trillion' : '$' + num(Math.abs(v), 0) + ' billion'); }
  function us(v) { return !ok(v) ? '–' : Math.abs(v) < 0.5 ? '0' : (v < 0 ? '−' : '') + '$' + (Math.abs(v) >= 1000 ? num(Math.abs(v) / 1000, 1) + 'tn' : num(Math.abs(v), 0) + 'bn'); }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function ms(d) { return Date.parse(d + 'T00:00:00Z'); }
  function near(e, s) { return e && e.target && e.target.closest ? e.target.closest(s) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="fd-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function box(id, h) { var s = $(id), W = Math.max(300, s.clientWidth || 1000); s.setAttribute('viewBox', '0 0 ' + W + ' ' + h); s.style.height = h + 'px'; return [s, W, h]; }
  function ticks(lo, hi, n) { var raw = (hi - lo) / n || 1, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = []; for (var v = Math.ceil(lo / st) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : v); return o; }
  function f1(x) { return x.toFixed(1); }
  function rect(x, y, w, h, c, more) { return '<rect x="' + f1(x) + '" y="' + f1(y) + '" width="' + f1(Math.max(0.6, w)) + '" height="' + f1(Math.max(0.6, h)) + '" fill="' + c + '"' + (more || '') + '/>'; }
  function txt(x, y, s, more) { return '<text x="' + f1(x) + '" y="' + f1(y) + '"' + (more || '') + '>' + esc(s) + '</text>'; }
  function hl(y, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(a) + '" x2="' + f1(b) + '" y1="' + f1(y) + '" y2="' + f1(y) + '"/>'; }
  function vl(x, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(x) + '" x2="' + f1(x) + '" y1="' + f1(a) + '" y2="' + f1(b) + '"/>'; }
  function tipAttr(s) { return ' data-tip="' + esc(s) + '"'; }

  /* ---------- today ---------- */
  function now() {
    var d = S.d, n = d.now, r = n.reading, h = n.holders[0], e = d.expiries.rows[0], c = d.collar.now;
    $('fd-status').textContent = 'Closes of ' + day(d.as_of) + ' · option contracts of ' + day(d.expiries.chains_of) + ' · updated every trading day after the close';
    $('fd-now').innerHTML = '<h3>' + esc(n.title) + '</h3><p>' + esc(n.says) + ' ' + esc(n.history) + '</p><p class="act">' + esc(n.action) + '</p>';
    var t = [];
    t.push(['This month so far', sg(r.gap, 1) + ' points', 'S&P 500 ' + pc(r.stocks) + ', Treasuries ' + pc(r.bonds) + '. ' + (r.final ? 'Final reading, taken ' + day(r.read_on, false) + '.' : 'Final on ' + day(r.read_on, false) + '.')]);
    if (r.quarter) t.push(['This quarter so far', sg(r.quarter.gap, 1) + ' points', 'S&P 500 ' + pc(r.quarter.stocks) + ', Treasuries ' + pc(r.quarter.bonds) + '. The quarter’s gap adds nothing once the month’s is known.']);
    t.push(['US pension plans', us(h.low) + ' to ' + us(h.high), (h.high > 0 ? 'of stocks to buy' : 'of stocks to sell') + ', estimate. They usually do about ' + us(h.usual) + '.']);
    if (e) t.push(['Next options date', day(e.date, false), usd(e.total_bn) + ' in options end, ' + num(e.gamma_share, 0) + '% of dealers’ S&P 500 hedging.']);
    if (c) t.push(['Quarter-end hedge', num(c.put, 0) + (c.call ? ' and ' + num(c.call, 0) : ''), 'S&P 500 at ' + num(c.spot, 0) + '. The ' + (c.call ? 'lower one is ' : 'level where the hedge starts is ') + num(Math.abs(c.to_put), 1) + '% ' + (c.to_put < 0 ? 'below' : 'above') + '.']);
    $('fd-tiles').innerHTML = t.map(function (x) { return '<div class="fd-tile"><h4>' + esc(x[0]) + '</h4><b>' + esc(x[1]) + '</b><small>' + esc(x[2]) + '</small></div>'; }).join('');
    gauge(r);
  }
  function gauge(r) {
    var b = box('fd-gauge', 92), W = b[1], L = 14, R = 14, lo = -10, hi = 10, X = function (v) { return L + (W - L - R) * (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo); }, a = X(r.cuts[0]), z = X(r.cuts[1]), g = '', small = W < 620;
    g += rect(L, 36, a - L - 1, 14, BLUE, ' rx="3" opacity=".85"') + rect(a + 1, 36, z - a - 2, 14, GREY, ' rx="3"') + rect(z + 1, 36, W - R - z - 1, 14, OR, ' rx="3" opacity=".85"');
    g += txt(L, 22, small ? 'Stocks lagged: funds buy' : 'Stocks lagged Treasuries: funds with a fixed mix buy stocks', ' class="t"') + txt(W - R, 22, small ? 'led: funds sell' : 'Stocks led: they sell stocks', ' class="t" text-anchor="end"');
    (small ? [-10, -5, 0, 5, 10] : [-10, -7.5, -5, -2.5, 0, 2.5, 5, 7.5, 10]).forEach(function (v) { g += txt(X(v), 82, sg(v, v % 1 ? 1 : 0), ' text-anchor="middle"'); });
    g += '<path d="M' + f1(X(r.gap)) + ' 32l-7 -9h14z" fill="' + INK + '"/>' + vl(X(r.gap), 32, 54, 'z') + '<line x1="' + f1(X(r.gap)) + '" x2="' + f1(X(r.gap)) + '" y1="32" y2="54" stroke="' + INK + '" stroke-width="2.5"/>' + txt(Math.max(L + 30, Math.min(W - 40, X(r.gap))), 67, 'now ' + sg(r.gap, 1), ' class="t" text-anchor="middle"');
    b[0].innerHTML = g;
  }

  /* ---------- the dates ahead ---------- */
  var LANES = [['Funds go back to their mix', ['quarter_end', 'month_end']], ['Options end', ['opex_q', 'opex_m']], ['VIX settles', ['vix']], ['Index changes', ['index']]];
  function ahead() {
    var ev = S.d.events, b = box('fd-line', 214), W = b[1], small = W < 620, L = small ? 26 : 216, R = 26, t0 = ms(S.d.as_of), t1 = ms(ev[ev.length - 1].date), X = function (d) { return L + (W - L - R) * (ms(d) - t0) / (t1 - t0); }, g = '', max = 1;
    ev.forEach(function (e) { if (e.options && e.options.total_bn > max) max = e.options.total_bn; });
    var y = +S.d.as_of.slice(0, 4), m = +S.d.as_of.slice(5, 7);
    for (var i = 0; i < 9; i++) { m++; if (m > 12) { m = 1; y++; } var q = y + '-' + ('0' + m).slice(-2) + '-01'; if (ms(q) < t1) g += vl(X(q), 8, 188) + txt(X(q) + 3, 204, MON[m - 1] + (m === 1 && !small ? ' ' + y : '')); }
    LANES.forEach(function (l, k) {
      var cy = 30 + k * 46;
      g += hl(cy, L, W - R) + txt(12, small ? cy - 17 : cy + 4, l[0], small ? '' : ' class="t"');
      ev.forEach(function (e) {
        if (l[1].indexOf(e.kind) < 0) return;
        var o = e.options && e.options.total_bn, r = o ? Math.max(5, 19 * Math.sqrt(o / max)) : 5, big = e.kind === 'quarter_end' || e.kind === 'opex_q', c = k === 1 ? (big ? OR : '#a34a1c') : k === 0 ? (big ? BLUE : '#255f9e') : k === 2 ? GOLD : GREEN;
        g += '<circle cx="' + f1(X(e.date)) + '" cy="' + cy + '" r="' + f1(r) + '" fill="' + c + '" stroke="#0b0c0f" stroke-width="2" data-d="' + e.date + '"' + tipAttr('<b>' + esc(e.title) + '</b><br>' + day(e.date) + ', ' + e.sessions + ' trading days away' + (o ? '<br>' + usd(o) + ' in options end' : '')) + '/>';
      });
    });
    b[0].innerHTML = g;
    b[0].onclick = function (e) { var t = near(e, '[data-d]'); if (t) pickMap(t.getAttribute('data-d'), true); };
    table();
  }
  function table() {
    chips('fd-kind', [['big', 'Big dates'], ['all', 'Every date']], S.kind, function (k) { S.kind = k; table(); });
    var ev = S.d.events.slice();
    if (S.kind === 'big') ev = ev.filter(function (e) { return e.kind === 'quarter_end' || e.kind === 'opex_q' || (e.kind === 'opex_m' && e.options && e.options.total_bn >= 500) || (e.kind === 'index' && e.sub.indexOf('Russell') >= 0) || e.date === S.d.now.reading.date; });
    $('fd-events').innerHTML = '<table class="fd-t"><thead><tr><th class="l">Date</th><th class="l">What</th><th>Options that end</th><th>Of dealers’ hedging</th><th class="l">Who, and how much</th><th class="l">What it means</th></tr></thead><tbody>' + ev.map(function (e) {
      var s = e.size, o = e.options, w = s ? esc(s.what) + ': <span class="' + (s.high > 0 ? 'buy' : 'sell') + '">' + us(s.low) + ' to ' + us(s.high) + '</span> (estimate)' : '<span class="mut">' + esc(e.sub) + '</span>';
      (e.outside || []).forEach(function (x) { w += '<br><span class="mut">' + esc(x.who) + ', ' + day(x.said, false) + ': ' + us(x.bn) + ', ' + esc(x.what) + '</span>'; });
      return '<tr' + (S.d.expiries.maps[e.date] ? ' class="pick" data-d="' + e.date + '"' : '') + '><th class="l">' + day(e.date) + ' <br><span class="mut" style="font-weight:400">in ' + e.sessions + ' sessions</span></th><td class="l">' + esc(e.title) + '</td><td data-l="Options that end">' + (o ? us(o.total_bn) : '–') + '</td><td data-l="Of dealers’ hedging">' + (o && ok(o.gamma_share) ? num(o.gamma_share, 0) + '%' : '–') + '</td><td class="w l">' + w + '</td><td class="w l">' + esc(e.says) + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('fd-events').onclick = function (e) { var t = near(e, '[data-d]'); if (t) pickMap(t.getAttribute('data-d'), true); };
  }

  /* ---------- who ---------- */
  function who() {
    var n = S.d.now, H = n.holders.filter(function (x) { return ok(x.low); }), O = n.outside.filter(function (x) { return x.kind === 'size'; }), rows = H.length + O.length, h = 34 + rows * 34, b = box('fd-who', h + 24), W = b[1], small = W < 620, L = small ? 12 : 250, R = 60, lo = 0, hi = 0, g = '';
    H.forEach(function (x) { lo = Math.min(lo, x.low); hi = Math.max(hi, x.high); }); O.forEach(function (x) { lo = Math.min(lo, x.bn); hi = Math.max(hi, x.bn); });
    var p = (hi - lo) * 0.06 || 5; if (lo < 0) lo -= p; hi += p;
    var X = function (v) { return L + (W - L - R) * (v - lo) / (hi - lo); };
    $('fd-who-sub').textContent = 'at the ' + n.reading.kind + '-end, ' + day(n.reading.date) + ', in billions of dollars; estimates';
    ticks(lo, hi, small ? 4 : 7).forEach(function (v) { g += vl(X(v), 8, h, v === 0 ? 'z' : 'g') + txt(X(v), h + 16, us(v), ' text-anchor="middle"'); });
    H.forEach(function (x, i) {
      var y = 24 + i * 34, c = x.high > 0 && x.low >= 0 ? BLUE : OR, tp = '<b>' + esc(x.who) + '</b><br>' + us(x.low) + ' to ' + us(x.high) + (ok(x.usual) ? '<br>usually about ' + us(x.usual) : '');
      g += txt(12, small ? y - 6 : y + 9, x.who, ' class="t"') + rect(X(x.low), y, X(x.high) - X(x.low), small ? 9 : 14, c, ' rx="4"' + tipAttr(tp));
      if (ok(x.usual)) g += '<circle cx="' + f1(X(x.usual)) + '" cy="' + f1(y + (small ? 4.5 : 7)) + '" r="5" fill="' + INK + '" stroke="#0b0c0f" stroke-width="2"' + tipAttr(tp) + '/>';
    });
    O.forEach(function (x, i) {
      var y = 24 + (H.length + i) * 34, cx = X(x.bn), cy = y + 7;
      g += txt(12, small ? y - 6 : y + 9, x.who + ', ' + day(x.said, false), ' class="t"') + '<path d="M' + f1(cx) + ' ' + f1(cy - 7) + 'l7 7l-7 7l-7 -7z" fill="' + GOLD + '" stroke="#0b0c0f" stroke-width="1.5"' + tipAttr('<b>' + esc(x.who) + '</b><br>' + us(x.bn) + ', ' + esc(x.what) + '<br>published ' + day(x.said) + ' via ' + esc(x.via)) + '/>' + txt(cx + 11, cy + 4, us(x.bn));
    });
    b[0].innerHTML = g;
    $('fd-who-t').innerHTML = '<table class="fd-t"><thead><tr><th class="l">Holder</th><th>Range</th><th>Usually</th><th class="l">How it is worked out</th></tr></thead><tbody>' + n.holders.map(function (x) { return '<tr><th class="l">' + esc(x.who) + '</th><td data-l="Range">' + (ok(x.low) ? us(x.low) + ' to ' + us(x.high) : 'not known') + '</td><td data-l="Usually">' + (ok(x.usual) ? us(x.usual) : '–') + '</td><td class="w l">' + esc(x.how) + (x.url ? ' <a href="' + esc(x.url) + '" target="_blank" rel="noopener">Source</a>' : '') + '</td></tr>'; }).join('') + O.map(function (x) { return '<tr><th class="l">' + esc(x.who) + '</th><td data-l="Figure">' + us(x.bn) + '</td><td data-l="Usually">–</td><td class="w l">' + esc(x.what) + ', published ' + day(x.said) + ' and reported by <a href="' + esc(x.url) + '" target="_blank" rel="noopener">' + esc(x.via) + '</a>. Prices have moved since.</td></tr>'; }).join('') + '</tbody></table>';
  }

  /* ---------- options ---------- */
  var MK = [['S', 'S&P 500'], ['N', 'Nasdaq 100'], ['R', 'Russell 2000'], ['A', 'All of them']], IN = { S: ['SPX', 'SPY'], N: ['NDX', 'QQQ'], R: ['IWM'], A: ['SPX', 'SPY', 'NDX', 'QQQ', 'IWM'] };
  function sum(e, k) { return e.by.filter(function (x) { return IN[S.mkt].indexOf(x.id) >= 0; }).reduce(function (a, x) { return a + (x[k] || 0); }, 0); }
  function expiries() {
    chips('fd-mkt', MK, S.mkt, function (k) { S.mkt = k; expiries(); });
    var E = S.d.expiries.rows, b = box('fd-exp', 270), W = b[1], L = W < 620 ? 16 : 8, R = 56, T = 14, B = 40, hi = 0, g = '', w = (W - L - R) / E.length;
    E.forEach(function (e) { hi = Math.max(hi, sum(e, 'calls_bn') + sum(e, 'puts_bn')); }); hi *= 1.06;
    var Y = function (v) { return T + (270 - T - B) * (1 - v / hi); };
    ticks(0, hi, 4).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, us(v)); });
    E.forEach(function (e, i) {
      var c = sum(e, 'calls_bn'), p = sum(e, 'puts_bn'), x = L + i * w + w * 0.14, bw = Math.min(56, w * 0.72), tp = '<b>' + day(e.date) + '</b><br>calls ' + us(c) + ', puts ' + us(p) + '<br>moves with the market today: ' + us(sum(e, 'delta_bn')) + (e.financing_bn >= 20 ? '<br>of it financing trades, all markets: ' + us(e.financing_bn) : '');
      g += '<g data-d="' + e.date + '"' + tipAttr(tp) + '>' + rect(x, Y(p), bw, Y(0) - Y(p), OR) + rect(x, Y(p + c), bw, Math.max(0, Y(p) - Y(p + c) - 2), BLUE, ' rx="3"') + rect(L + i * w, T, w, 270 - T - B, 'transparent') + '</g>';
      if (w > 34 || i % 2 === 0) g += txt(x + bw / 2, 270 - 22, day(e.date, false), ' text-anchor="middle"') + (e.date.slice(5, 7) === '01' || i === 0 ? txt(x + bw / 2, 270 - 8, e.date.slice(0, 4), ' text-anchor="middle"') : '');
    });
    b[0].innerHTML = g;
    b[0].onclick = function (e) { var t = near(e, '[data-d]'); if (t) pickMap(t.getAttribute('data-d')); };
    $('fd-opt-sub').textContent = 'contracts open now times the price of what they cover';
    var f = E.filter(function (e) { return e.financing_bn >= 100; }).map(function (e) { return day(e.date, false) + ' ' + us(e.financing_bn); });
    $('fd-exp-note').textContent = 'These sums look huge because every contract counts at full price. Only the part that moves with the market today has to be hedged; tap a bar to see it.' + (f.length ? ' In the S&P 500 a good part is borrowing and lending dressed as options, equal calls and puts at one strike (' + f.slice(0, 3).join(', ') + '). It carries no view and needs no hedge.' : '');
  }
  function pickMap(d, scroll) {
    var M = S.d.expiries.maps; if (!M[d]) return; S.map = d; map();
    if (scroll && $('fd-map').scrollIntoView) $('fd-map').scrollIntoView({ behavior: 'smooth', block: 'center' });
  }
  function map() {
    var X0 = S.d.expiries, ks = Object.keys(X0.maps).filter(function (k) { return X0.maps[k].length; }).sort(); if (!ks.length) return;
    if (!X0.maps[S.map]) S.map = ks[0];
    chips('fd-map-d', ks.map(function (k) { return [k, day(k, k.slice(0, 4) !== S.d.as_of.slice(0, 4))]; }), S.map, function (k) { S.map = k; map(); });
    var M = X0.maps[S.map], spot = X0.spot.SPX, b = box('fd-map', 300), W = b[1], L = 8, R = 52, T = 16, B = 26, mid = 145, hi = 1, lo = M[0][0], z = M[M.length - 1][0], g = '', w = (W - L - R) / ((z - lo) / 25 + 1), X = function (k) { return L + (W - L - R) * (k - lo + 12.5) / (z - lo + 25); };
    M.forEach(function (r) { hi = Math.max(hi, r[1], r[2]); });
    var U = (mid - T) / hi, D = (300 - B - mid) / hi;
    ticks(0, hi, 2).forEach(function (v) { if (v) g += hl(mid - v * U, L, W - R) + txt(W - R + 5, mid - v * U + 4, num(v, 0) + 'k') + hl(mid + v * D, L, W - R) + txt(W - R + 5, mid + v * D + 4, num(v, 0) + 'k'); });
    ticks(lo, z, W < 620 ? 4 : 9).forEach(function (v) { g += txt(X(v), 300 - 8, num(v, 0), ' text-anchor="middle"'); });
    M.forEach(function (r) { var tp = tipAttr('<b>' + num(r[0], 0) + '</b><br>calls ' + num(r[1], 1) + 'k, puts ' + num(r[2], 1) + 'k contracts<br>' + pc(100 * (r[0] / spot - 1)) + ' from today'); g += '<g' + tp + '>' + rect(X(r[0]) - w * 0.4, mid - r[1] * U, w * 0.8, r[1] * U, BLUE) + rect(X(r[0]) - w * 0.4, mid + 1, w * 0.8, r[2] * D, OR) + rect(X(r[0]) - w / 2, T, w, 300 - T - B, 'transparent') + '</g>'; });
    g += hl(mid, L, W - R, 'z') + '<line x1="' + f1(X(spot)) + '" x2="' + f1(X(spot)) + '" y1="' + T + '" y2="' + (300 - B) + '" stroke="' + INK + '" stroke-width="1.5" stroke-dasharray="4 3" pointer-events="none"/>' + txt(X(spot) + 5, 12, 'S&P 500 now', ' class="t"');
    b[0].innerHTML = g;
    var a = M.slice().sort(function (p, q) { return q[1] - p[1]; })[0], c = M.slice().sort(function (p, q) { return q[2] - p[2]; })[0], dl = X0.dealers;
    $('fd-map-sub').textContent = day(S.map) + ', thousands of contracts by 25-point step, financing trades left out';
    $('fd-map-note').textContent = 'Most calls sit near ' + num(a[0], 0) + ' and most puts near ' + num(c[0], 0) + '.' + (dl ? ' Across all dates dealers look ' + (dl.net_bn >= 0 ? 'long' : 'short') + ' gamma by $' + num(Math.abs(dl.net_bn), 1) + ' billion for each 1% move, which ' + (dl.net_bn >= 0 ? 'calms the market; that turns around below about ' + num(dl.flip, 0) : 'adds to moves; that turns around above about ' + num(dl.flip, 0)) + '. Who holds which side is an assumption.' : '');
  }

  /* ---------- the pattern ---------- */
  function pattern() {
    var G = S.d.record.gap, M = G.months, r = S.d.now.reading, b = box('fd-scat', 330), W = b[1], L = 8, R = 44, T = 12, B = 34, lx = -14, hx = 14, ly = -12, hy = 12, g = '';
    var X = function (v) { return L + (W - L - R) * (Math.max(lx, Math.min(hx, v)) - lx) / (hx - lx); }, Y = function (v) { return T + (330 - T - B) * (hy - Math.max(ly, Math.min(hy, v))) / (hy - ly); };
    ticks(ly, hy, 5).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 5, Y(v) + 4, sg(v, 0) + '%'); });
    ticks(lx, hx, 6).forEach(function (v) { g += vl(X(v), T, 330 - B, v ? 'g' : 'z') + txt(X(v), 330 - 18, sg(v, 0), ' text-anchor="middle"'); });
    g += txt((W - R) / 2, 330 - 4, 'points stocks led (+) or lagged (−) that month', ' text-anchor="middle"');
    M.forEach(function (m) { if (m[0] < '1996') return; g += '<circle cx="' + f1(X(m[1])) + '" cy="' + f1(Y(m[2])) + '" r="4" fill="' + (m[0] < '2011' ? GOLD : BLUE) + '" fill-opacity=".72" stroke="#0b0c0f" stroke-width="1"' + tipAttr('<b>' + day(m[0]) + '</b><br>gap ' + sg(m[1], 1) + ' points<br>last five sessions: stocks ' + pc(m[3]) + ', ' + sg(m[2], 1) + ' against Treasuries') + '/>'; });
    [['early', GOLD], ['late', BLUE]].forEach(function (k) { var v = M.filter(function (m) { return m[0] >= '1996' && (k[0] === 'early') === (m[0] < '2011'); }), mx = 0, my = 0, sxy = 0, sxx = 0; v.forEach(function (m) { mx += m[1]; my += m[2]; }); mx /= v.length || 1; my /= v.length || 1; v.forEach(function (m) { sxy += (m[1] - mx) * (m[2] - my); sxx += (m[1] - mx) * (m[1] - mx); }); var bb = sxx ? sxy / sxx : 0; g += '<line x1="' + f1(X(-12)) + '" x2="' + f1(X(12)) + '" y1="' + f1(Y(my + bb * (-12 - mx))) + '" y2="' + f1(Y(my + bb * (12 - mx))) + '" stroke="' + k[1] + '" stroke-width="2" pointer-events="none"/>'; });
    g += '<line x1="' + f1(X(r.gap)) + '" x2="' + f1(X(r.gap)) + '" y1="' + T + '" y2="' + (330 - B) + '" stroke="' + INK + '" stroke-width="1.5" stroke-dasharray="4 3" pointer-events="none"/>' + txt(X(r.gap) + 5, T + 10, 'this month', ' class="t"');
    b[0].innerHTML = g;
    var e = G.early, l = G.late, row = function (n, k) { return '<tr' + (k === r.side ? ' class="bench"' : '') + '><th class="l">' + n + (k === r.side ? ' (now)' : '') + '</th><td>' + pc(l[k].s, 2) + '</td><td>' + num(l[k].s_up, 0) + '%</td><td>' + pc(l[k].spread, 2) + '</td><td>' + l[k].n + '</td><td>' + pc(e[k].s, 2) + '</td><td>' + pc(e[k].spread, 2) + '</td><td>' + e[k].n + '</td></tr>'; };
    $('fd-thirds').innerHTML = '<table class="fd-t"><thead><tr><th class="l">Going into the last five</th><th>S&amp;P since 2011</th><th>Up</th><th>Against Treasuries</th><th>Months</th><th>S&amp;P 1996-2010</th><th>Against Treasuries</th><th>Months</th></tr></thead><tbody>' + row('Stocks lagged', 'lagged') + row('In between', 'middle') + row('Stocks led', 'led') + row('All months', 'all') + '</tbody></table>';
    var w = G.without_crises, q = G.quarter_adds, st = S.d.record.strict;
    $('fd-thirds-note').innerHTML = esc('The lines between the three groups (' + sg(e.cuts[0], 1) + ' and ' + sg(e.cuts[1], 1) + ' points) come from 1996 to 2010 only, so the years since 2011 are a fair check. The link is ' + num(e.corr, 2) + ' in the first stretch and ' + num(l.corr, 2) + ' in the second, and still ' + num(w.corr, 2) + ' without ' + w.left_out + '. The whole quarter’s gap adds nothing once the month’s is known. A few wild months make much of the average, and one month can go either way by ' + num(r.typical_miss, 1) + ' points.') + '<br>' + esc(st.note + ' ' + st.words + ' It holds after costs but misses the strictest bar, so it is a tilt and not a rule to trade on alone.') + '<br>Others found the same: <a href="' + esc(G.study.url) + '" target="_blank" rel="noopener">' + esc(G.study.title) + '</a>, ' + esc(G.study.by) + '.';
    gaps();
  }
  function bars(id, rows, o) {
    var h = o.h || 260, b = box(id, h), W = b[1], L = 8, R = 62, T = 12, B = 24, lo = 0, hi = 0, g = '', w = (W - L - R) / rows.length;
    rows.forEach(function (r) { r.v.forEach(function (x) { if (ok(x[0])) { lo = Math.min(lo, x[0]); hi = Math.max(hi, x[0]); } }); });
    if (o.cap) { lo = Math.max(lo, -o.cap); hi = Math.min(hi, o.cap); } var p = (hi - lo) * 0.05; if (lo < 0) lo -= p; hi += p;
    var Y = function (v) { return T + (h - T - B) * (hi - Math.max(lo, Math.min(hi, v))) / (hi - lo); };
    ticks(lo, hi, 5).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 5, Y(v) + 4, o.f(v)); });
    (o.lines || []).forEach(function (x) { g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + f1(Y(x[0])) + '" y2="' + f1(Y(x[0])) + '" stroke="' + x[1] + '" stroke-dasharray="4 4"/>'; });
    var ly = '';
    rows.forEach(function (r, i) {
      var x = L + i * w, y = r.d.slice(0, 4), k = r.v.length, n = Math.max(1, Math.ceil(rows.length / (W / 60) / (o.per || 12)));
      if (y !== ly) { if ((+y) % n === 0 && i * w > 10) g += vl(x, T, h - B) + txt(x + 3, h - 8, y); ly = y; }
      r.v.forEach(function (q, j) { if (!ok(q[0])) return; var bw = w / k * (w > 4 ? 0.82 : 1); g += rect(x + j * w / k, Math.min(Y(q[0]), Y(0)), bw, Math.abs(Y(q[0]) - Y(0)), q[1]); });
      g += '<rect x="' + f1(x) + '" y="' + T + '" width="' + f1(Math.max(1, w)) + '" height="' + (h - T - B) + '" fill="transparent"' + tipAttr(r.tip) + '/>';
    });
    b[0].innerHTML = g;
  }
  function gaps() {
    var G = S.d.record.gap, M = G.months, c = G.early.cuts, r = S.d.now.reading;
    chips('fd-gapv', [['gap', 'The gap'], ['yoy', 'Change on a year'], ['after', 'What followed']], S.gapv, function (k) { S.gapv = k; gaps(); });
    chips('fd-gapr', [['1990', '1990'], ['1996', '1996'], ['2011', '2011'], ['2021', '2021']], S.gapr, function (k) { S.gapr = k; gaps(); });
    var by = {}; M.forEach(function (m) { by[m[0].slice(0, 7)] = m; });
    var rows = M.concat([[r.date, r.gap, null, null, 0]]).filter(function (m) { return m[0] >= S.gapr; }).map(function (m) {
      var p = by[(+m[0].slice(0, 4) - 1) + m[0].slice(4, 7)], v = S.gapv === 'gap' ? m[1] : S.gapv === 'after' ? m[2] : p ? m[1] - p[1] : null;
      return { d: m[0], v: [[v, S.gapv === 'after' ? (v >= 0 ? BLUE : OR) : S.gapv === 'yoy' ? (v >= 0 ? OR : BLUE) : m[1] <= c[0] ? BLUE : m[1] >= c[1] ? OR : GREY]], tip: '<b>' + day(m[0]) + '</b><br>gap ' + sg(m[1], 1) + ' points' + (p ? ', a year before ' + sg(p[1], 1) : '') + (ok(m[2]) ? '<br>last five sessions: S&amp;P 500 ' + pc(m[3]) + ', ' + sg(m[2], 1) + ' against Treasuries' : '<br>still running') };
    });
    bars('fd-gaps', rows, { f: function (v) { return sg(v, 0); }, lines: S.gapv === 'gap' ? [[c[0], BLUE], [c[1], OR]] : [], cap: 16 });
    $('fd-gaps-note').textContent = S.gapv === 'after' ? 'Points the S&P 500 beat Treasuries by in each month’s last five sessions.' : S.gapv === 'yoy' ? 'The gap minus the gap of the same month a year before.' : 'Blue: stocks lagged enough that funds had to buy. Orange: they led enough that funds had to sell. Dashed lines are the two limits.';
  }

  /* ---------- the tests ---------- */
  var VD = { holds: ['held in both stretches', 'ok'], one_period: ['one stretch only', 'half'], no_edge: ['no different from other days', ''], too_short: ['too few cases', ''] };
  function tests() {
    var R = S.d.record, T0 = R.table, n = T0.filter(function (x) { return x.verdict === 'holds'; }).length;
    $('fd-tests-sub').textContent = R.tests + ' patterns; ' + n + ' held in both stretches, against ' + num(R.by_luck, 1) + ' expected by luck; the month’s gap above is counted apart';
    chips('fd-testf', [['held', 'What held'], ['one', 'One stretch only'], ['spx', 'S&P 500'], ['all', 'All of them']], S.testf, function (k) { S.testf = k; tests(); });
    var v = T0.filter(function (x) { return S.testf === 'all' || (S.testf === 'held' && x.verdict === 'holds') || (S.testf === 'one' && x.verdict === 'one_period') || (S.testf === 'spx' && x.id === 'SPX'); });
    var c = function (e) { return e ? '<td>' + pc(e.mean, 2) + '</td><td class="mut">' + pc(e.base, 2) + '</td><td>' + num(e.up, 0) + '%</td><td>' + e.n + '</td>' : '<td>–</td><td>–</td><td>–</td><td>–</td>'; };
    $('fd-tests').innerHTML = '<table class="fd-t"><thead><tr><th class="l">When</th><th class="l">What</th><th class="l">Verdict</th><th>Since 2011</th><th>Any days</th><th>Up</th><th>Cases</th><th>1996-2010</th><th>Any days</th><th>Up</th><th>Cases</th></tr></thead><tbody>' + v.map(function (x) { var p = VD[x.verdict]; return '<tr' + (x.id === 'SPX' ? ' class="bench"' : '') + '><th class="l">' + esc(x.words.charAt(0).toUpperCase() + x.words.slice(1)) + '</th><td class="l">' + esc(x.name) + (x.versus ? ' <span class="mut">against ' + esc(x.versus) + '</span>' : '') + '</td><td class="l"><span class="pill ' + p[1] + '">' + p[0] + '</span></td>' + c(x.late) + c(x.early) + '</tr>'; }).join('') + '</tbody></table>' + (S.testf === 'held' ? '<p class="fd-note" style="padding:0 10px 8px">What held here is small, a few tenths of a percent. Trading it would cost most of it, above all in the smallest companies. It says when not to be in a hurry, nothing more.</p>' : '');
    paths();
  }
  function paths() {
    var P = S.d.record.paths, A = S.d.record.any_day;
    chips('fd-pathk', [['quarter_end', 'Quarter-ends'], ['year_end', 'Year-ends'], ['opex_q', 'Quarterly expiries'], ['opex_m', 'Monthly expiries']], S.path, function (k) { S.path = k; paths(); });
    var p = P[S.path].spx, b = box('fd-path', 250), W = b[1], L = 8, R = 52, T = 14, B = 26, lo = 0, hi = 0, g = '';
    ['early', 'late'].forEach(function (k) { (p[k] || []).forEach(function (v) { lo = Math.min(lo, v); hi = Math.max(hi, v); }); hi = Math.max(hi, A[k] * 20); }); var q = (hi - lo) * 0.08; lo -= q; hi += q;
    var X = function (i) { return L + (W - L - R) * (i + 10) / 20; }, Y = function (v) { return T + (250 - T - B) * (hi - v) / (hi - lo); };
    ticks(lo, hi, 4).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 5, Y(v) + 4, pc(v, 1)); });
    [-10, -5, 0, 5, 10].forEach(function (i) { g += vl(X(i), T, 250 - B, i ? 'g' : 'z') + txt(X(i), 250 - 9, i ? sg(i, 0) : 'the date', ' text-anchor="' + (i === -10 ? 'start' : i === 10 ? 'end' : 'middle') + '"'); });
    [['early', GOLD], ['late', BLUE]].forEach(function (k) {
      if (!p[k[0]]) return;
      g += '<line x1="' + f1(X(-10)) + '" y1="' + f1(Y(0)) + '" x2="' + f1(X(10)) + '" y2="' + f1(Y(A[k[0]] * 20)) + '" stroke="' + k[1] + '" stroke-width="1" stroke-dasharray="3 4" opacity=".7"/>';
      g += '<path fill="none" stroke="' + k[1] + '" stroke-width="2" d="' + p[k[0]].map(function (v, i) { return (i ? 'L' : 'M') + f1(X(i - 10)) + ' ' + f1(Y(v)); }).join('') + '"/>';
    });
    for (var i = -10; i <= 10; i++) g += '<rect x="' + f1(X(i) - (W - L - R) / 40) + '" y="' + T + '" width="' + f1((W - L - R) / 20) + '" height="' + (250 - T - B) + '" fill="transparent"' + tipAttr((i ? Math.abs(i) + ' sessions ' + (i < 0 ? 'before' : 'after') : 'The date') + '<br>since 2011 ' + pc(p.late && p.late[i + 10], 2) + '<br>1996-2010 ' + pc(p.early && p.early[i + 10], 2) + '<br><span class="mut">ordinary days would give ' + pc(A.late * (i + 10), 2) + '</span>') + '/>';
    b[0].innerHTML = g + txt(L + 4, T + 8, 'dashed: ordinary days');
  }

  /* ---------- plans, hedge, cash ---------- */
  function plans() {
    var P = S.d.pensions, by = {}; P.rows.forEach(function (r) { by[r[0].slice(0, 7)] = r; });
    chips('fd-planv', [['bn', 'Billions'], ['pct', 'Share of their money'], ['yoy', 'Change on a year']], S.plan, function (k) { S.plan = k; plans(); });
    var i = S.plan === 'pct' ? 4 : 1, j = S.plan === 'pct' ? 5 : 2, f = S.plan === 'pct' ? function (v) { return pc(v, 1); } : us;
    bars('fd-plans', P.rows.map(function (r) {
      var y = by[(+r[0].slice(0, 4) - 1) + r[0].slice(4, 7)], a = r[i], b = r[j];
      if (S.plan === 'yoy') { a = y ? r[1] - y[1] : null; b = y ? r[2] - y[2] : null; }
      return { d: r[0], v: [[a, GREY], [b, BLUE]], tip: '<b>Quarter to ' + day(r[0]) + '</b><br>all the way back: ' + us(r[1]) + '<br>really traded: ' + us(r[2]) + (y ? '<br><span class="mut">a year before: ' + us(y[2]) + '</span>' : '') };
    }), { f: f, per: 4, h: 270 });
    var s = P.share, o = P.share_1996_2010;
    $('fd-plans-note').textContent = 'Since 2011 plans traded about ' + num(100 * s.share, 0) + '% of what going all the way back would take' + (o ? ', down from ' + num(100 * o.share, 0) + '% in 1996-2010' : '') + ', and sold stocks in most quarters anyway to pay pensions. That is why a large quarter-end figure has not meant a large move. The Fed’s books come out about ten weeks after a quarter ends.';
  }
  function hedge() {
    var C = S.d.collar, p = C.spx, rows = C.rows.slice(), n = C.now, b = box('fd-hedge', 330), W = b[1], L = 8, R = 52, T = 12, B = 24, g = '';
    if (!p.length) return;
    var end = n ? n.expires : p[p.length - 1][0], t0 = ms(p[0][0]), t1 = Math.max(ms(end), ms(p[p.length - 1][0])), lo = 1e9, hi = 0;
    p.forEach(function (x) { lo = Math.min(lo, x[1]); hi = Math.max(hi, x[1]); }); hi *= 1.12; lo *= 0.95;
    var X = function (d) { return L + (W - L - R) * (ms(d) - t0) / (t1 - t0); }, Y = function (v) { return T + (330 - T - B) * (Math.log(hi) - Math.log(Math.max(lo, v))) / (Math.log(hi) - Math.log(lo)); };
    ticks(lo, hi, 6).forEach(function (v) { g += hl(Y(v), L, W - R) + txt(W - R + 5, Y(v) + 4, num(v, 0)); });
    for (var y = 2020; y <= +end.slice(0, 4); y++) g += vl(X(y + '-01-01'), T, 330 - B) + txt(X(y + '-01-01') + 3, 330 - 8, String(y));
    if (n) rows.push({ expires: n.expires, put: n.put, low_put: n.low_put, call: n.call, contracts: n.contracts });
    rows.forEach(function (r) {
      var a = new Date(ms(r.expires) - 91 * 864e5).toISOString().slice(0, 10), x0 = Math.max(L, X(a)), x1 = X(r.expires), tp = tipAttr('<b>Quarter to ' + day(r.expires) + '</b>' + (ok(r.call) ? '<br>call sold ' + num(r.call, 0) : '') + '<br>put bought ' + num(r.put, 0) + '<br>put sold ' + num(r.low_put, 0) + '<br>' + (ok(r.contracts) ? num(r.contracts, 0) + ' contracts each' : 'size not confirmed') + (ok(r.end) ? '<br>S&amp;P 500 at the end ' + num(r.end, 0) : ''));
      [[r.call, BLUE], [r.put, OR], [r.low_put, GOLD]].forEach(function (k) { if (ok(k[0]) && k[0] > lo) g += '<line x1="' + f1(x0) + '" x2="' + f1(x1 - 1) + '" y1="' + f1(Y(k[0])) + '" y2="' + f1(Y(k[0])) + '" stroke="' + k[1] + '" stroke-width="2.5"/>'; });
      g += '<rect x="' + f1(x0) + '" y="' + T + '" width="' + f1(x1 - x0) + '" height="' + (330 - T - B) + '" fill="transparent"' + tp + '/>';
    });
    g += '<path fill="none" stroke="' + INK + '" stroke-width="1.6" pointer-events="none" d="' + p.map(function (x, i) { return (i ? 'L' : 'M') + f1(X(x[0])) + ' ' + f1(Y(x[1])); }).join('') + '"/>';
    b[0].innerHTML = g;
    var q = C.near_put, z = C.near_call;
    $('fd-hedge-note').textContent = (n ? 'Now, for ' + day(n.expires) + ': put bought at ' + num(n.put, 0) + ', put sold at ' + num(n.low_put, 0) + (n.call ? ', call sold at ' + num(n.call, 0) : ', call not clear yet') + ', read from ' + n.source + '. ' + (n.reported ? n.reported.who + ' reported ' + num(n.reported.put, 0) + ' on ' + day(n.reported.said) + ', about ' + num(n.reported.contracts, 0) + ' contracts. ' : '') + (n.confirmed === false ? 'The day’s open contracts show far fewer than that at these strikes, so treat them as likely, not confirmed. ' : '') : '') +
      (q ? 'In ' + q.n + ' quarters the S&P 500 stood within 4% of the bought put a week before the end. It finished above it ' + (q.above === q.n ? 'every time' : q.above + ' times') + ', by ' + num(q.end_from, 1) + '% to ' + num(q.end_to, 1) + '%, and the last five days were ' + (Math.abs(q.move_last5 - q.move_before) < 0.1 ? 'no rougher' : q.move_last5 > q.move_before ? 'rougher' : 'calmer') + ' than the month before (' + num(q.move_last5, 2) + '% a day against ' + num(q.move_before, 2) + '%). That is too few cases to count on.' : '') + (z ? ' Near the sold call it finished above ' + z.above + ' times out of ' + z.n + ', so it did not work as a lid.' : '');
  }
  function cash() {
    var F = S.d.funding, l = F.last;
    bars('fd-fund', F.rows.map(function (r) { return { d: r[0], v: [[r[1], r[2] === 2 ? OR : r[2] === 1 ? BLUE : GREY]], tip: '<b>' + day(r[0]) + '</b><br>' + sg(r[1], 0) + ' hundredths of a point against the week before' }; }), { f: function (v) { return sg(v, 0); }, cap: 60, h: 220 });
    var a = l.map(function (x) { return x.bp; }), y = l.filter(function (x) { return x.y; }).map(function (x) { return sg(x.bp, 0) + ' in ' + x.d.slice(0, 4); });
    $('fd-fund-note').textContent = 'Fed funds before April 2018, SOFR since. Banks lend less over a quarter-end to make their books look smaller. In the last ' + a.length + ' quarter-ends the rate moved ' + sg(Math.min.apply(null, a), 0) + ' to ' + sg(Math.max.apply(null, a), 0) + (y.length ? '; year-ends ' + y.join(', ') : '') + '.' + (F.sofr && F.iorb ? ' SOFR is ' + num(F.sofr[1], 2) + '% now, against ' + num(F.iorb[1], 2) + '% the Fed pays banks.' : '') + ' These jumps told nothing about stocks in the week after. Bars stop at 60.';
  }
  function method() {
    var d = S.d, nt = Object.keys(d.notes || {});
    $('fd-method').innerHTML = '<ul>' + d.unknown.map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') + '<li>Every pattern is judged on two separate stretches, 1996 to 2010 and 2011 to today, against all other stretches of the same length. It counts as held only when both lean the same way and both are too large to be luck.</li><li>Treasuries are a 10-year note bought at par each day and sold the next, from the daily yield. Stocks include dividends from 1988.</li><li>Losers, winners and the smallest companies are groups of stocks as they were listed at the time, so none is missing because it later failed.</li>' + (nt.length ? '<li>' + nt.map(function (k) { return esc(k + ': ' + d.notes[k]); }).join('; ') + '</li>' : '') + '<li>Sources: ' + d.sources.map(esc).join('; ') + '.</li></ul>';
  }

  /* ---------- plumbing ---------- */
  function tip(e) {
    var t = $('fd-tip'), m = near(e, '[data-tip]');
    if (!m) { t.hidden = true; return; }
    t.innerHTML = m.getAttribute('data-tip'); t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function draw() { [now, ahead, who, expiries, map, pattern, tests, plans, hedge, cash, method].forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('flow-dates', f.name, e); window.__fdErr = (window.__fdErr || []).concat(f.name + ': ' + e.message); } }); }
  function go() {
    fetch('/data/flow-dates.json', { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (d) {
      S.d = d; S.map = d.now.reading.date; draw(); document.documentElement.setAttribute('data-fd-ready', '1');
      var h = (location.hash || '').slice(1); if (h && $(h) && $(h).scrollIntoView) $(h).scrollIntoView();
    }).catch(function (e) { $('fd-status').textContent = 'The document could not be read (' + e.message + '). Try again in a minute.'; });
    document.addEventListener('pointermove', tip); document.addEventListener('pointerdown', tip);
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d) draw(); }, 200); });
  }
  window.JHFlowDates = { state: S, draw: draw };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', go); else go();
})();
