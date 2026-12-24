/* jh-auction-lab.js 1.0.0 — auctions.html. Reads data/auction-lab.json and data/auction-lab/history.json (justhodl-auction-desk):
   the day's Treasury sales, every maturity, tops and crashes by rule, the honest test, who bought, what is next.
   Blue is stronger demand or plenty of money, orange weaker demand or money drying up. jh-reskin-skip */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BLUE = '#338ced', OR = '#e76624', GREEN = '#00a888', GOLD = '#d28e05', VIO = '#a779e9', GREY = '#39404e', MID = '#79808f', INK = '#e8ebf1', RING = ' stroke="#0b0c0f" stroke-width="2"';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var S = { d: null, h: null, day: 0, pm: 'spr', pe: '', dw: 'after', lv: 'spr', lr: '1981', tt: 'C10-Year', tm: 'cov', tr: '1980', gm: 's', wg: 'notes', sg: 'all' };
  var GR = [['top_ample', 'Tops with ample liquidity', BLUE], ['top_tight', 'Tops with money already tight', GOLD], ['shock_easy', 'Crashes, money still easy', GREEN], ['shock_tight', 'Crashes where money dried up', OR], ['known', 'Funding scares picked by name', VIO]];
  var MN = { s: 'Demand score', spr: 'Bids close together', cov: 'Bids per dollar', gap: 'Price paid', ind: 'Outside buyers', pd: 'Left with dealers', bills: 'Demand at bill sales' };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function sg(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  function us(v) { return !ok(v) ? '–' : Math.abs(v) < 0.05 ? '$0' : (v < 0 ? '−' : '') + '$' + (Math.abs(v) >= 1000 ? num(Math.abs(v) / 1000, 1) + 'tn' : num(Math.abs(v), Math.abs(v) < 10 ? 1 : 0) + 'bn'); }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function mon(d) { return MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4); }
  function ms(d) { return Date.parse((d.length === 7 ? d + '-15' : d) + 'T00:00:00Z'); }
  function iso(t) { return new Date(t).toISOString().slice(0, 10); }
  function avg(a) { a = a.filter(ok); return a.length ? a.reduce(function (x, y) { return x + y; }, 0) / a.length : null; }
  function near(e, s) { return e && e.target && e.target.closest ? e.target.closest(s) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="al-chip' + (String(x[0]) === String(cur) ? ' on' : '') + '" aria-pressed="' + (String(x[0]) === String(cur)) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function key(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="al-key"><i class="' + (x[2] || '') + '" style="background:' + x[1] + '"></i>' + esc(x[0]) + '</span>'; }).join(''); }
  function box(id, h) { var s = $(id), W = Math.max(300, s.clientWidth || 1000); s.setAttribute('viewBox', '0 0 ' + W + ' ' + h); s.style.height = h + 'px'; s.__x = null; return [s, W, h]; }
  function ticks(lo, hi, n) { var raw = (hi - lo) / n || 1, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = []; for (var v = Math.ceil(lo / st - 1e-9) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : v); return o; }
  function f1(x) { return x.toFixed(1); }
  function rect(x, y, w, h, c, more) { return '<rect x="' + f1(x) + '" y="' + f1(y) + '" width="' + f1(Math.max(0.6, w)) + '" height="' + f1(Math.max(0.6, h)) + '" fill="' + c + '"' + (more || '') + '/>'; }
  function txt(x, y, s, more) { return '<text x="' + f1(x) + '" y="' + f1(y) + '"' + (more || '') + '>' + esc(s) + '</text>'; }
  function hl(y, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(a) + '" x2="' + f1(b) + '" y1="' + f1(y) + '" y2="' + f1(y) + '"/>'; }
  function vl(x, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(x) + '" x2="' + f1(x) + '" y1="' + f1(a) + '" y2="' + f1(b) + '"/>'; }
  function dot(x, y, r, c, t, more) { return '<circle cx="' + f1(x) + '" cy="' + f1(y) + '" r="' + r + '" fill="' + c + '"' + (more == null ? RING : more) + (t ? tipA(t) : '') + '/>'; }
  function tipA(s) { return ' data-tip="' + esc(s) + '"'; }
  function line(p, c, w, more) { var o = '', up = false; p.forEach(function (q) { if (!ok(q[1])) { up = false; return; } o += (up ? 'L' : 'M') + f1(q[0]) + ' ' + f1(q[1]); up = true; }); return o ? '<path fill="none" stroke="' + c + '" stroke-width="' + (w || 2) + '" stroke-linejoin="round" pointer-events="none"' + (more || '') + ' d="' + o + '"/>' : ''; }
  function years(t0, t1, W) { var a = new Date(t0).getUTCFullYear() + 1, b = new Date(t1).getUTCFullYear(), st = [1, 2, 5, 10].filter(function (s) { return (b - a) / s * 46 < W; })[0] || 10, o = []; for (var y = Math.ceil(a / st) * st; y <= b; y += st) o.push(y); return o; }
  /* z to colour: blue stronger, orange weaker, grey about as usual */
  function mix(a, b, k) { var h = function (c) { return [1, 3, 5].map(function (i) { return parseInt(c.slice(i, i + 2), 16); }); }, x = h(a), y = h(b); return 'rgb(' + x.map(function (v, i) { return Math.round(v + (y[i] - v) * k); }).join(',') + ')'; }
  function heat(z) { return !ok(z) ? 'transparent' : mix('#2a2f39', z >= 0 ? '#3d9bff' : '#f2702a', Math.min(1, Math.abs(z) / 1.6)); }
  function wordOf(z) { return !ok(z) ? 'not scored' : z >= 1 ? 'strong' : z >= 0.4 ? 'better than usual' : z > -0.4 ? 'as usual' : z > -1 ? 'softer than usual' : 'weak'; }
  function pill(z) { return '<span class="pill' + (ok(z) && z >= 0.4 ? ' up' : ok(z) && z <= -0.4 ? ' dn' : '') + '">' + wordOf(z) + '</span>'; }

  /* ---------- the day ---------- */
  var M5 = [['cov', 'Bids per $1', 2, 1, function (v) { return '$' + num(v, 2); }], ['gap', 'Yield against market', 1, -1, function (v) { return sg(v, 1); }], ['spr', 'Spread of bids', 1, -1, function (v) { return num(v, 1); }], ['ind', 'Outside buyers', 0, 1, function (v) { return num(v, 0) + '%'; }], ['pd', 'Left with dealers', 0, -1, function (v) { return num(v, 0) + '%'; }]];
  function now() {
    var d = S.d, r = d.record;
    $('al-status').textContent = 'Results through ' + day(r.last) + ' · ' + num(r.n, 0) + ' sales since ' + mon(r.first) + ' · read once each weekday, after the afternoon results';
    $('al-now').innerHTML = '<h3>' + esc(d.says.today) + '</h3><p>' + esc(d.says.now || '') + '</p>';
    chips('al-days', d.days.map(function (x, i) { return [i, day(x.d, false)]; }), S.day, function (k) { S.day = +k; now(); });
    var D = d.days[S.day];
    $('al-cards').innerHTML = (S.day ? '<p class="al-note" style="grid-column:1/-1">' + esc(D.title) + '</p>' : '') + D.cards.map(card).join('');
  }
  function card(c) {
    var g = '', W = 420, L = 134, R = 62, y = 26, n = 0;
    M5.forEach(function (m) {
      var v = c[m[0]], a = (c.last[m[0]] || []).filter(ok); if (!ok(v) || a.length < 4) return;
      var all = a.concat([v]), lo = Math.min.apply(null, all), hi = Math.max.apply(null, all), p = (hi - lo) * 0.06 || 1, X = function (q) { var t = (q - lo + p) / (hi - lo + 2 * p); return L + (W - L - R) * (m[3] > 0 ? t : 1 - t); }, u = avg(a), z = c.z[m[0]];
      g += txt(0, y + 4, m[1], ' class="t"') + hl(y, L, W - R);
      (c.last[m[0]] || []).forEach(function (q, i) { if (ok(q)) g += dot(X(q), y, 4, '#4b5261', esc(day(c.last_d[i])) + ': ' + m[4](q), ''); });
      g += '<line x1="' + f1(X(u)) + '" x2="' + f1(X(u)) + '" y1="' + (y - 8) + '" y2="' + (y + 8) + '" stroke="' + INK + '" stroke-width="2"/>' + dot(X(v), y, 6.5, ok(z) && z >= 0 ? BLUE : OR, '<b>This sale: ' + m[4](v) + '</b><br>average of the last ' + a.length + ': ' + m[4](u)) + txt(W, y + 4, m[4](v), ' class="t" text-anchor="end"');
      y += 25; n++;
    });
    if (n) g = txt(L, 10, 'weaker') + txt(W - R, 10, 'stronger', ' text-anchor="end"') + g;
    if (ok(c.pd) && ok(c.ind)) {
      var x = 0, k = [['Outside', c.ind, BLUE], ['Direct', c.dir, GREEN], ['Dealers', c.pd, GOLD]]; y += n ? 6 : -10;
      g += txt(0, y + 4, 'Who took it'); y += 12;
      k.forEach(function (q) { var w = W * q[1] / 100; g += rect(x, y, w - 2, 15, q[2], ' rx="3"' + tipA({ Outside: 'Bidders who came through a dealer or the New York Fed: funds, foreign buyers', Direct: 'Investors who bid for themselves', Dealers: 'The big dealers, who must bid at every sale and keep what others leave' }[q[0]] + '<br><b>' + num(q[1], 1) + '%</b>')); if (w > 62) g += txt(x + 1, y + 29, q[0] + ' ' + num(q[1], 0) + '%'); x += w; });
      y += 34;
    }
    var ya = c.year_ago, f = c.fields || [], money = c.k === 'C' || c.k === 'B' ? 'yield ' : c.k === 'T' ? 'yield above inflation ' : 'margin over bills ';
    return '<article class="al-card"><h3>' + esc(c.title) + (c.re ? ' <small class="mut" style="font-weight:400">top-up</small>' : '') + '<b>' + us(c.bn) + '</b></h3>' + pill(c.s) + (c.grade ? ' <span class="pill">grade ' + esc(c.grade) + '</span>' : '') + '<p>' + esc(c.says) + '</p>' + (y > 30 ? '<svg viewBox="0 0 ' + W + ' ' + y + '" role="img" aria-label="' + esc(c.title) + ' against its last twelve sales">' + g + '</svg>' : '') +
      '<p class="al-note">' + (ok(c.y) ? money + num(c.y, 3) + '%' : '') + (ya ? ' · a year before: ' + (ok(ya.y) ? num(ya.y, 3) + '%, ' : '') + (ok(ya.cov) ? '$' + num(ya.cov, 2) + ' of bids per $1, ' : '') + us(ya.bn) + ' sold' : '') + (c.rank && c.rank.cov ? ' · bids per $1 higher than in ' + c.rank.cov.p + '% of its sales since ' + c.rank.cov.since.slice(0, 4) : '') + '</p>' +
      (f.length ? '<details><summary>Every figure Treasury published (' + f.length + ')</summary><dl>' + f.map(function (q) { return '<dt>' + esc(q[0]) + '</dt><dd>' + esc(q[1]) + '</dd>'; }).join('') + '</dl></details>' : '') + '</article>';
  }

  /* ---------- every maturity ---------- */
  function board() {
    var n = S.d.now.spx, G = { C: 'Notes and bonds', T: 'Protected from inflation (yield is on top of inflation)', F: 'Floating rate (yield is the margin over bills)', B: 'Bills, a year or less' }, last = '', h = '';
    var by = S.weeks.length > 53 ? S.weeks[S.weeks.length - 53][5] : null, yo = by ? 100 * (n.c / by - 1) : null;
    h += '<tr><th class="l">S&amp;P 500</th><td>' + day(n.d, false) + '</td><td class="l" colspan="10">' + num(n.c, 0) + ', ' + num(Math.abs(n.off), 1) + '% below its record' + (ok(yo) ? ' <small>' + sg(yo, 1) + '% on a year</small>' : '') + '</td></tr>';
    S.d.board.forEach(function (b) {
      if (b.k !== last) { last = b.k; h += '<tr class="grp"><th class="l" colspan="12">' + G[b.k] + '</th></tr>'; }
      var y = b.year_ago || {};
      var ch = function (a, q, dg, u) { return ok(a) && ok(q) ? ' <small>' + sg(a - q, dg) + (u || '') + '</small>' : ''; }, cell = function (k, s) { return '<td' + (ok(b.z[k]) && Math.abs(b.z[k]) >= 0.4 ? ' class="' + (b.z[k] > 0 ? 'up' : 'dn') + '"' : '') + '>' + s + '</td>'; };
      h += '<tr class="pick" data-t="' + b.k + b.b + '"><th class="l">' + esc(b.b.replace('-', ' ').toLowerCase()) + '</th><td>' + day(b.d, false) + '</td><td>' + us(b.bn) + ch(b.bn, y.bn, 0) + '</td><td class="l">' + pill(b.s) + '</td><td><span class="al-run">' + b.run.map(function (z, i) { return '<i style="background:' + (ok(z) ? heat(z) : '#14171d') + '"' + tipA(day(b.run_d[i]) + ': ' + wordOf(z) + (ok(z) ? ' (' + sg(z, 2) + ')' : '')) + '></i>'; }).join('') + '</span></td>' +
        cell('cov', ok(b.cov) ? num(b.cov, 2) + ch(b.cov, y.cov, 2) : '–') + '<td>' + (ok(b.y) ? num(b.y, 3) + '%' + ch(b.y, y.y, 2) : '–') + '</td>' + cell('gap', sg(b.gap, 1)) + cell('spr', num(b.spr, 1)) + cell('ind', ok(b.ind) ? num(b.ind, 0) + '%' + ch(b.ind, y.ind, 0) : '–') + '<td>' + (ok(b.dir) ? num(b.dir, 0) + '%' : '–') + '</td>' + cell('pd', ok(b.pd) ? num(b.pd, 0) + '%' + ch(b.pd, y.pd, 0) : '–') + '</tr>';
    });
    $('al-board').innerHTML = '<table class="al-t"><thead><tr><th class="l">Maturity</th><th>Last sale</th><th>Sold</th><th class="l">Demand</th><th>Last 12 sales</th><th>Bids per $1</th><th>Yield</th><th>Against market</th><th>Spread of bids</th><th>Outside buyers</th><th>Direct</th><th>Dealers</th></tr></thead><tbody>' + h + '</tbody></table><p class="al-note" style="padding:0 10px 8px">Small figures are the change on a year. Against market and spread of bids are in hundredths of a percentage point; lower is stronger for both.</p>';
    $('al-board').onclick = function (e) { var t = near(e, '[data-t]'); if (!t) return; S.tt = t.getAttribute('data-t'); term(); $('s-term').scrollIntoView({ behavior: 'smooth' }); };
  }

  /* ---------- tops, crashes, today ---------- */
  function says() {
    var s = S.d.says;
    $('al-says').innerHTML = [['Today', s.now], ['Market tops with ample liquidity', s.tops], ['Crashes where money dried up', s.crises], ['As a warning', s.test]].map(function (x) { return '<div><h4>' + x[0] + '</h4>' + esc(x[1] || '') + '</div>'; }).join('');
  }
  function eventsOf(g) { return S.d.events.filter(function (e) { return e.group === g; }); }
  function pathOf(e) { return (S.d.paths.of[e.d + e.kind[0]] || {})[S.pm] || []; }
  function path() {
    chips('al-pm', [['spr', 'Bids close together'], ['s', 'Demand score'], ['bills', 'Demand at bill sales']], S.pm, function (k) { S.pm = k; path(); dots(); });
    var sel = $('al-pe'), P = S.d.paths, ev = S.d.events.slice().sort(function (a, b) { return a.d < b.d ? 1 : -1; });
    if (!sel.options.length) { sel.innerHTML = '<option value="">none</option>' + ev.map(function (e) { return '<option value="' + e.d + e.kind[0] + '">' + esc(e.name) + ', ' + mon(e.d) + '</option>'; }).join(''); sel.onchange = function () { S.pe = sel.value; path(); }; }
    var n = 51, ser = [], keep = [['top_ample', BLUE], ['shock_easy', GREEN], ['shock_tight', OR]];
    keep.forEach(function (k) {
      var E = eventsOf(k[0]).map(pathOf), v = [], c = [];
      for (var i = 0; i < n; i++) { var a = E.map(function (p) { return p[i]; }).filter(ok); v.push(a.length >= 3 ? avg(a) : null); c.push(a.length); }
      ser.push({ n: GR.filter(function (g) { return g[0] === k[0]; })[0][1], c: k[1], v: v, k: c });
    });
    if (S.pe) { var one = ev.filter(function (e) { return e.d + e.kind[0] === S.pe; })[0]; if (one) ser.push({ n: one.name + ', ' + mon(one.d), c: VIO, v: pathOf(one), one: 1 }); }
    ser.push({ n: 'Now, the last six months up to today', c: INK, v: (P.of.now || {})[S.pm] || [], one: 1 });
    key('al-pkey', ser.map(function (s) { return [s.n, s.c, 'ln']; }));
    var b = box('al-path', 340), W = b[1], L = 10, R = 46, T = 16, B = 38, lo = -1, hi = 0.6;
    ser.forEach(function (s) { s.v.forEach(function (v) { if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); }); lo -= 0.1; hi += 0.1;
    var X = function (i) { return L + (W - L - R) * i / (n - 1); }, Y = function (v) { return T + (340 - T - B) * (hi - v) / (hi - lo); }, g = '';
    ticks(lo, hi, 5).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, sg(v, 1)); });
    [-180, -120, -60, 0, 60, 120].forEach(function (x) { var i = (x + 180) / 6; g += vl(X(i), T, 340 - B, x ? 'g' : 'z') + txt(X(i) + (x === -180 ? 0 : 0), 340 - 20, x ? Math.abs(x) + (W < 620 ? 'd' : ' days ') + (W < 620 ? '' : x < 0 ? 'before' : 'after') : 'the date', ' text-anchor="' + (x === -180 ? 'start' : x === 120 ? 'end' : 'middle') + '"' + (x ? '' : ' class="t"')); });
    g += txt(L, 340 - 4, 'above 0: ' + (S.pm === 'spr' ? 'bids closer together than usual' : 'stronger demand than usual')) ;
    ser.forEach(function (s) { g += line(s.v.map(function (v, i) { return [X(i), ok(v) ? Y(v) : null]; }), s.c, s.c === INK ? 3 : 2.2); });
    b[0].innerHTML = g + '<line class="z" id="al-px" y1="' + T + '" y2="' + (340 - B) + '" x1="-9" x2="-9" pointer-events="none"/>';
    b[0].__x = function (x) { var i = Math.max(0, Math.min(n - 1, Math.round((x - L) / (W - L - R) * (n - 1)))), q = -180 + 6 * i, l = $('al-px'); l.setAttribute('x1', X(i)); l.setAttribute('x2', X(i)); return '<b>' + (q ? Math.abs(q) + ' days ' + (q < 0 ? 'before' : 'after') : 'On the date') + '</b>' + ser.map(function (s) { return ok(s.v[i]) ? '<br>' + esc(s.n) + ': ' + sg(s.v[i], 2) + (s.k ? ' <span class="mut">(' + s.k[i] + ' cases)</span>' : '') : ''; }).join(''); };
    $('al-path-note').textContent = 'Each point is the average of the sales in the ' + P.span + ' days up to it, each sale set against the twelve before it at the same maturity. Zero is usual. A line is drawn only where at least three cases exist; ' + (S.pm === 'bills' ? 'bill sales can be scored from late 1999 only, so older crashes are missing here.' : 'the average hides large differences, shown one by one below.');
  }
  function dots() {
    chips('al-dw', [['after', 'Two months after it began'], ['before', 'Three months before']], S.dw, function (k) { S.dw = k; dots(); });
    var side = S.pm === 'bills' ? 'bills' : 'notes', m = S.pm === 'bills' ? 's' : S.pm, w = S.dw, small = document.documentElement.clientWidth < 700, L = small ? 10 : 260, R = 24, rh = small ? 58 : 46, h = 44 + (GR.length + 1) * rh, b = box('al-dots', h), W = b[1], lo = -1.6, hi = 1.4, g = '', C = S.d.groups[side].filter(function (x) { return x.k === m && x.w === w; });
    S.d.events.forEach(function (e) { var v = e[side][w][m]; if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); lo -= 0.15; hi += 0.15;
    var X = function (v) { return L + 10 + (W - L - R - 10) * (v - lo) / (hi - lo); }, band = (C[0] || {}).band, bot = h - 24;
    if (band) g += rect(X(band[0]), 8, X(band[1]) - X(band[0]), bot - 8, '#171a21', tipA('Eight in ten ordinary stretches of this length fall inside this band'));
    ticks(lo, hi, small ? 4 : 7).forEach(function (v) { g += vl(X(v), 8, bot, v ? 'g' : 'z') + txt(X(v), h - 8, sg(v, 1), ' text-anchor="middle"'); });
    GR.forEach(function (q, i) {
      var y = 8 + rh * (i + 0.5) + (small ? 8 : 0), G = C.filter(function (x) { return x.g === q[0]; })[0], E = eventsOf(q[0]).filter(function (e) { return ok(e[side][w][m]); }), used = [];
      g += txt(small ? L : 12, small ? y - 14 : y - 1, q[1], ' class="t"') + (G ? (small ? '' : txt(12, y + 14, G.n + ' cases, average ' + sg(G.mean, 2))) : '');
      if (G) g += '<line x1="' + f1(X(G.mean)) + '" x2="' + f1(X(G.mean)) + '" y1="' + (y - 12) + '" y2="' + (y + 12) + '" stroke="' + INK + '" stroke-width="2.5"' + tipA('<b>Average ' + sg(G.mean, 2) + '</b> of ' + G.n + ' cases<br>usual ' + sg(G.usual, 2) + (ok(G.luck) ? '<br>random dates come out this far ' + (G.luck < 0.01 ? 'less than 1 time in 100' : Math.round(100 * G.luck) + ' times in 100') : '')) + '/>';
      E.sort(function (a, c) { return a[side][w][m] - c[side][w][m]; }).forEach(function (e) { var x = X(e[side][w][m]), dy = 0; while (used.some(function (u) { return Math.abs(u[0] - x) < 11 && u[1] === dy; })) dy = dy <= 0 ? -dy + 9 : -dy; if (Math.abs(dy) > 18) dy = 0; used.push([x, dy]); g += dot(x, y + dy, 5.5, q[2], '<b>' + esc(e.name) + '</b><br>' + day(e.d) + '<br>' + sg(e[side][w][m], 2) + ', ' + e[side][w].n + ' sales' + (e[side][w].n ? '' : ' scored') + (e.done === false || e[side].done === false ? '<br>window still open' : '')); });
    });
    var ny = 8 + rh * (GR.length + 0.5) + (small ? 8 : 0), nv = S.d.now[side][m];
    g += txt(small ? L : 12, small ? ny - 14 : ny + 4, 'Now, the last 60 days', ' class="t"'); if (ok(nv)) g += '<path d="M' + f1(X(nv)) + ' ' + (ny - 8) + 'l8 8l-8 8l-8 -8z" fill="' + INK + '"' + RING + tipA('<b>Now ' + sg(nv, 2) + '</b><br>sales since ' + day(S.d.now.from)) + '/>';
    b[0].innerHTML = g;
    var T = C.filter(function (x) { return x.g === 'shock_tight'; })[0], A = C.filter(function (x) { return x.g === 'top_ample'; })[0], rl = function (x) { return !x || !ok(x.luck) ? '' : x.luck < 0.01 ? 'random dates come out that far less than 1 time in 100' : 'random dates come out that far ' + Math.round(100 * x.luck) + ' times in 100'; };
    $('al-dots-note').textContent = 'Grey band: where eight in ten ordinary stretches fall. White bar: the group’s average.' + (T ? ' Crashes where money dried up average ' + sg(T.mean, 2) + ' over ' + T.n + ' cases; ' + rl(T) + '.' : '') + (A ? ' Tops with ample liquidity average ' + sg(A.mean, 2) + ' over ' + A.n + ' cases; ' + rl(A) + '.' : '') + ' In all ' + S.d.checks + ' such checks were run, so a few are bound to look unusual by luck, and five crashes is a small number.';
  }
  function table() {
    var E = S.d.events.slice().sort(function (a, b) { return a.d < b.d ? 1 : -1; }), c = function (v) { return '<td><span class="al-run"><i style="background:' + (ok(v) ? heat(v) : 'transparent') + '"></i></span> ' + sg(v, 2) + '</td>'; }, n = S.d.now;
    $('al-events').innerHTML = '<table class="al-t"><thead><tr><th class="l">Date</th><th class="l">What</th><th class="l">Kind</th><th>S&amp;P 500 fell</th><th>Money index</th><th>Bids close: before</th><th>after</th><th>Demand: before</th><th>after</th><th>Bills: before</th><th>after</th><th>Like today?</th></tr></thead><tbody>' +
      '<tr class="on"><th class="l">Now</th><td class="l">Last 60 days</td><td class="l">–</td><td>' + num(n.spx.off, 1) + '%</td><td>' + sg(n.money.v, 2) + '</td>' + c(n.notes.spr) + '<td></td>' + c(n.notes.s) + '<td></td>' + c(n.bills.s) + '<td></td><td></td></tr>' +
      E.map(function (e) { var k = GR.filter(function (g) { return g[0] === e.group; })[0], l = e.like || {}, m = [l.before, l.after].filter(Boolean).sort(function (a, b) { return a.closer - b.closer; })[0]; return '<tr><th class="l">' + day(e.d) + '</th><td class="l">' + esc(e.name) + '</td><td class="l"><span class="al-key"><i class="dot" style="background:' + k[2] + '"></i>' + k[1] + '</span></td><td>' + (ok(e.fall) ? num(e.fall, 1) + '%' : '–') + '</td><td>' + sg(e.money, 2) + '</td>' + c(e.notes.before.spr) + c(e.notes.after.spr) + c(e.notes.before.s) + c(e.notes.after.s) + c(e.bills.before.s) + c(e.bills.after.s) + '<td>' + (m ? 'closer than ' + num(100 - m.closer, 0) + '% of weeks' : '–') + '</td></tr>'; }).join('') + '</tbody></table>' +
      '<p class="al-note" style="padding:0 10px 8px">Money index: the Chicago Fed’s National Financial Conditions Index; above zero means money is harder to get than its average since 1971. Like today: how closely the auctions around that date match the last 60 days, against every other week since 1981. With about sixty windows compared, one or two very close matches are expected by chance.</p>';
  }

  /* ---------- the map ---------- */
  function monthly() { var o = {}, W = S.weeks; W.forEach(function (w) { o[w[0].slice(0, 7)] = w; }); return Object.keys(o).sort().map(function (k) { return o[k]; }); }
  function quad() {
    var P = monthly().filter(function (w) { return ok(w[2]) && ok(w[4]); }), b = box('al-quad', 400), W = b[1], L = 14, R = 46, T = 14, B = 42, lx = -1.2, hx = 1, ly = -1.5, hy = 1, g = '', late = '';
    P.forEach(function (w) { lx = Math.min(lx, w[4]); hx = Math.max(hx, w[4]); ly = Math.min(ly, w[2]); hy = Math.max(hy, w[2]); }); hx += 0.15; lx -= 0.1; ly -= 0.15; hy += 0.15;
    var X = function (v) { return L + (W - L - R) * (v - lx) / (hx - lx); }, Y = function (v) { return T + (400 - T - B) * (hy - v) / (hy - ly); }, cr = eventsOf('shock_tight'), tp = eventsOf('top_ample');
    g += rect(X(0), Y(-1), W - R - X(0), 400 - B - Y(-1), '#1d1410', tipA('Money scarce and bids scattered: where the money squeezes sit'));
    ticks(lx, hx, W < 620 ? 4 : 8).forEach(function (v) { g += vl(X(v), T, 400 - B, v ? 'g' : 'z') + txt(X(v), 400 - 24, sg(v, 1), ' text-anchor="middle"'); });
    ticks(ly, hy, 6).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, sg(v, 1)); });
    g += txt(L, 400 - 6, '← money easy') + txt(W - R, 400 - 6, 'money scarce →', ' text-anchor="end"') + txt(L + 4, T + 12, 'bids close together') + txt(L + 4, 400 - B - 8, 'bids scattered');
    var nC = 0, nIn = 0, nAll = 0;
    P.forEach(function (w, i) {
      var t = ms(w[0]), c = cr.filter(function (e) { var q = (t - ms(e.d)) / 864e5; return q >= 0 && q <= 183; })[0], p = !c && tp.filter(function (e) { return e.d.slice(0, 7) === w[0].slice(0, 7); })[0], inn = w[4] > 0 && w[2] <= -1; if (inn) nAll++; if (c) { nC++; if (inn) nIn++; }
      var s = dot(X(w[4]), Y(w[2]), c || p ? 5.5 : 3.5, i === P.length - 1 ? INK : c ? OR : p ? BLUE : '#4b5261', '<b>' + mon(w[0]) + '</b>' + (c ? '<br>after ' + esc(c.name) : p ? '<br>' + esc(p.name) : '') + '<br>bids close together ' + sg(w[2], 2) + '<br>money index ' + sg(w[4], 2), c || p ? RING : ' opacity=".8"');
      if (c || p) late += s; else if (i < P.length - 1) g += s;
    });
    var l = P[P.length - 1];
    late += dot(X(l[4]), Y(l[2]), 8, INK, '<b>Now</b><br>bids close together ' + sg(l[2], 2) + '<br>money index ' + sg(l[4], 2)) + txt(X(l[4]) + 13, Y(l[2]) + 4, 'now', ' class="t"');
    b[0].innerHTML = g + late;
    $('al-quad-note').textContent = 'The shaded corner is where both signs of a squeeze are on: money scarce and bids at least one point more scattered than usual. ' + nAll + ' of ' + P.length + ' months fell there, ' + nIn + ' of them in the six months after a crash where money dried up. The money index is re-estimated every week with today’s data, so old readings are partly hindsight.';
  }

  /* ---------- the record ---------- */
  function record() {
    var V = { spr: [2, 'Bids close together'], s: [1, 'Demand score'], bills: [3, 'Demand at bill sales'], money: [4, 'Money index'] };
    chips('al-lv', Object.keys(V).map(function (k) { return [k, V[k][1]]; }), S.lv, function (k) { S.lv = k; record(); });
    chips('al-lr', [['1981', '1981'], ['1996', '1996'], ['2007', '2007'], ['2019', '2019'], ['2024', '2024']], S.lr, function (k) { S.lr = k; record(); });
    var P = S.weeks.filter(function (w) { return w[0] >= S.lr; }), j = V[S.lv][0], h = 430, b = box('al-line', h), W = b[1], L = 8, R = 52, a0 = 24, a1 = 190, b0 = 222, b1 = h - 26, t0 = ms(P[0][0]), t1 = ms(P[P.length - 1][0]), g = '', lo = 1e9, hi = 0, l2 = -1, h2 = 1;
    P.forEach(function (w) { if (ok(w[5])) { lo = Math.min(lo, w[5]); hi = Math.max(hi, w[5]); } if (ok(w[j])) { l2 = Math.min(l2, w[j]); h2 = Math.max(h2, w[j]); } });
    var X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0); }, YA = function (v) { return a0 + (a1 - a0) * (Math.log(hi) - Math.log(v)) / (Math.log(hi) - Math.log(lo)); }, YB = function (v) { return b0 + (b1 - b0) * (h2 - v) / (h2 - l2); };
    S.d.events.forEach(function (e) { var t = ms(e.d); if (t < t0 || t > t1) return; if (e.kind === 'top') { if (e.group === 'top_ample') g += '<line x1="' + f1(X(t)) + '" x2="' + f1(X(t)) + '" y1="' + a0 + '" y2="' + b1 + '" stroke="#338ced" stroke-dasharray="3 4" opacity=".6"/>'; } else g += rect(X(t), a0, Math.max(3, X(t + 60 * 864e5) - X(t)), b1 - a0, e.group === 'shock_tight' ? '#5a2c14' : '#20242d', tipA('<b>' + esc(e.name) + '</b><br>' + day(e.d) + '<br>' + (e.group === 'shock_tight' ? 'money dried up' : 'money stayed easy'))); });
    (hi / lo > 6 ? [100, 200, 500, 1000, 2000, 5000, 10000] : ticks(lo, hi, 4)).forEach(function (v) { if (v > lo && v < hi) g += hl(YA(v), L, W - R) + txt(W - R + 6, YA(v) + 4, num(v, 0)); });
    ticks(l2, h2, 4).forEach(function (v) { g += hl(YB(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, YB(v) + 4, sg(v, 1)); });
    years(t0, t1, W - L - R).forEach(function (y) { var x = X(Date.UTC(y, 0, 1)); g += vl(x, a0, b1) + txt(x + 3, h - 8, String(y)); });
    g += txt(L, 14, 'S&P 500', ' class="t"') + txt(L, b0 - 10, V[S.lv][1] + (S.lv === 'money' ? ' (above 0: money harder to get than average)' : S.lv === 'spr' ? (W < 620 ? ' (orange: as in past squeezes)' : ' (0 is usual; below the orange line, bids are as scattered as in past money squeezes)') : ' (0 is usual)'), ' class="t"');
    if (S.lv === 'spr') g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + f1(YB(-1)) + '" y2="' + f1(YB(-1)) + '" stroke="' + OR + '" stroke-dasharray="5 4"/>';
    g += line(P.map(function (w) { return [X(ms(w[0])), ok(w[5]) ? YA(w[5]) : null]; }), INK, 1.6) + line(P.map(function (w) { return [X(ms(w[0])), ok(w[j]) ? YB(w[j]) : null]; }), BLUE, 1.6) + '<line class="z" id="al-lx" y1="' + a0 + '" y2="' + b1 + '" x1="-9" x2="-9" pointer-events="none"/>';
    b[0].innerHTML = g;
    b[0].__x = function (x) { var t = t0 + (x - L) / (W - L - R) * (t1 - t0), i = Math.max(0, Math.min(P.length - 1, Math.round((t - t0) / (7 * 864e5)))), w = P[i], l = $('al-lx'), y = i >= 52 ? P[i - 52] : null; l.setAttribute('x1', X(ms(w[0]))); l.setAttribute('x2', X(ms(w[0]))); return '<b>' + day(w[0]) + '</b><br>S&amp;P 500 ' + num(w[5], 0) + (y && ok(y[5]) ? ' <span class="mut">(' + sg(100 * (w[5] / y[5] - 1), 0) + '% on a year)</span>' : '') + '<br>bids close together ' + sg(w[2], 2) + '<br>demand score ' + sg(w[1], 2) + '<br>bill sales ' + sg(w[3], 2) + '<br>money index ' + sg(w[4], 2); };
  }

  /* ---------- the test ---------- */
  function test() {
    var F = S.d.foretell, R0 = [], nm = {}; S.d.measures.forEach(function (m) { nm[m[0]] = m[1]; });
    F.notes.forEach(function (f) { R0.push(['Notes and bonds: ' + nm[f.k].toLowerCase(), f]); }); F.bills.forEach(function (f) { R0.push(['Bills: ' + nm[f.k].toLowerCase(), f]); });
    $('al-test-sub').textContent = R0.length + ' readings on the first of every month since 1981, against what the S&P 500 did next';
    var small = $('al-after').clientWidth < 520, rh = small ? 42 : 32, h = 24 + R0.length * rh + 30, b = box('al-after', h), W = b[1], L = small ? 10 : 262, R = 16, lo = 0, hi = 0, g = '';
    R0.forEach(function (r) { ['weak', 'all', 'strong'].forEach(function (k) { var v = (r[1][k] || {}).m6; if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); }); lo -= 1; hi += 1;
    var X = function (v) { return L + 8 + (W - L - R - 8) * (v - lo) / (hi - lo); };
    ticks(lo, hi, 5).forEach(function (v) { g += vl(X(v), 22, h - 28, v ? 'g' : 'z') + txt(X(v), h - 12, sg(v, 0) + '%', ' text-anchor="middle"'); });
    g += dot(16, 11, 5, OR, '', '') + txt(25, 15, 'weak fifth') + dot(110, 11, 5, MID, '', '') + txt(119, 15, 'all months') + dot(206, 11, 5, BLUE, '', '') + txt(215, 15, 'strong fifth');
    R0.forEach(function (r, i) {
      var y = 24 + rh * (i + 0.5) + (small ? 6 : 0), f = r[1]; g += txt(small ? L : 8, small ? y - 11 : y + 4, r[0], ' class="t"'); if (!f.weak || !f.strong) return;
      g += '<line x1="' + f1(X(f.weak.m6)) + '" x2="' + f1(X(f.strong.m6)) + '" y1="' + y + '" y2="' + y + '" stroke="' + GREY + '" stroke-width="2"/>';
      [['all', MID, 'All months'], ['weak', OR, 'After weak readings'], ['strong', BLUE, 'After strong readings']].forEach(function (k) { var v = f[k[0]]; if (v && ok(v.m6)) g += dot(X(v.m6), y, 5.5, k[1], '<b>' + k[2] + '</b><br>six months later ' + sg(v.m6, 1) + '%<br>up ' + num(v.up, 0) + '% of the time<br>a 10% fall within six months ' + num(v.fell10, 0) + '%<br>' + v.n + ' months'); });
    });
    b[0].innerHTML = g;
    alarm(); 
    var A = S.d.alarm, sq = A.hits.filter(function (x) { return x.squeeze; }).length, tv = function (v) { return '<td' + (ok(v) && Math.abs(v) >= 2 ? ' style="color:' + INK + ';font-weight:700"' : ' class="mut"') + '>' + sg(v, 1) + '</td>'; };
    $('al-test-note').textContent = 'Bids scattered as widely as in a money squeeze ' + A.hits.length + ' times since 1981; money really was scarce in ' + sq + ' of them, so ' + (A.hits.length - sq) + ' were false alarms. ' + S.d.says.test + ' Auctions say what is happening to money now, not where stocks go next.';
    $('al-test').innerHTML = '<table class="al-t"><thead><tr><th class="l">Reading</th>' + F.notes[0].eras.map(function (e) { return '<th>' + esc(e.era) + '</th>'; }).join('') + '<th>After weak</th><th>All months</th><th>After strong</th><th class="l">Verdict</th></tr></thead><tbody>' + R0.map(function (r) { var f = r[1], w = f.switch && f.switch[f.switch.length - 1]; return '<tr><th class="l">' + esc(r[0]) + '</th>' + f.eras.map(function (e) { return tv(e.t_m6); }).join('') + ['weak', 'all', 'strong'].map(function (k) { return '<td>' + (f[k] ? sg(f[k].m6, 1) + '%' : '–') + '</td>'; }).join('') + '<td class="wide">' + (f.held ? 'same way in every period' + (w ? '; as a rule ' + num(w.rule, 1) + '% a year against ' + num(w.hold, 1) + '% for holding' : '') : 'no steady link') + '</td></tr>'; }).join('') + '</tbody></table><p class="al-note" style="padding:0 10px 8px">The three period columns show how firm the link with the next six months was: beyond +2 or −2 is firm, near zero is none. A plus means stocks did better after strong auctions.</p>';
  }
  function alarm() {
    var A = S.d.alarm, small = $('al-alarm').clientWidth < 520, h = $('al-after').__h || (parseFloat($('al-after').style.height) || 320), b = box('al-alarm', h), W = b[1], L = 14, R = 44, T = 34, B = 30, t0 = Date.UTC(1981, 0, 1), t1 = ms(S.d.as_of), lo = -1, g = '';
    A.hits.forEach(function (x) { lo = Math.min(lo, x.low); }); lo -= 0.2;
    var X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0); }, Y = function (v) { return T + (h - T - B) * (0 - v) / (0 - lo); };
    ticks(lo, 0, 5).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, num(v, 1)); });
    years(t0, t1, (W - L - R) * 0.8).forEach(function (y) { var x = X(Date.UTC(y, 0, 1)); g += txt(x, h - 10, String(y), ' text-anchor="middle"'); });
    g += dot(16, 11, 5, OR, '', '') + txt(25, 15, 'money was scarce') + dot(152, 11, 5, MID, '', '') + txt(161, 15, 'false alarm');
    A.hits.forEach(function (x) { var c = x.squeeze ? OR : MID, px = X(ms(x.d)); g += '<line x1="' + f1(px) + '" x2="' + f1(px) + '" y1="' + f1(Y(0)) + '" y2="' + f1(Y(x.low)) + '" stroke="' + c + '" stroke-width="2"/>' + dot(px, Y(x.low), 5.5, c, '<b>' + day(x.d) + ' to ' + day(x.end) + '</b><br>lowest ' + sg(x.low, 2) + '<br>money index ' + sg(x.money, 2) + '<br>' + (x.squeeze ? 'money was scarce' : 'false alarm: money was easy')); });
    b[0].innerHTML = g;
  }

  /* ---------- one maturity ---------- */
  var TM = { cov: ['Bids per $1', 2, '$', ''], s: ['Demand score', 2, '', ''], y: ['Yield', 2, '', '%'], gap: ['Yield against market', 1, '', ''], spr: ['Spread of bids', 1, '', ''], ind: ['Outside buyers', 0, '', '%'], pd: ['Left with dealers', 0, '', '%'], bn: ['Amount sold', 0, '$', 'bn'] };
  function one(k, m) { var c = S.h.cols, B = S.h.buckets.indexOf(k.slice(1)), o = []; for (var i = 0; i < c.d.length; i++) if (c.b[i] === B && c.k[i] === k[0]) o.push({ d: c.d[i], v: c[m][i], bn: c.bn[i], y: c.y[i], cov: c.cov[i] }); return o; }
  function term() {
    if (!S.h) return;
    chips('al-tt', S.d.board.map(function (b) { return [b.k + b.b, b.b.replace('-', ' ').toLowerCase() + ({ T: ' inflation', F: ' floating' }[b.k] || '')]; }), S.tt, function (k) { S.tt = k; term(); });
    chips('al-tm', Object.keys(TM).map(function (k) { return [k, TM[k][0]]; }), S.tm, function (k) { S.tm = k; term(); });
    chips('al-tr', [['1980', 'Start'], ['1996', '1996'], ['2008', '2008'], ['2020', '2020']], S.tr, function (k) { S.tr = k; term(); });
    var m = TM[S.tm], all = one(S.tt, S.tm).filter(function (q) { return ok(q.v); }), b0 = S.d.board.filter(function (b) { return b.k + b.b === S.tt; })[0];
    all.forEach(function (q, i) { var a = all.slice(Math.max(0, i - 11), i + 1); q.a = a.length >= 6 ? avg(a.map(function (z) { return z.v; })) : null; q.t = ms(q.d); });
    for (var i = 0, j = 0; i < all.length; i++) { while (j < i && all[i].t - all[j + 1].t >= 350 * 864e5) j++; q0(all[i], all[j]); }
    function q0(q, p) { var g = (q.t - p.t) / 864e5; q.yo = g >= 350 && g <= 480 ? q.v - p.v : null; q.yd = p.d; }
    var P = all.filter(function (q) { return q.d >= S.tr; });
    var fmt = function (v) { return m[2] + num(v, m[1]) + m[3]; };
    $('al-term-sub').textContent = (b0 ? b0.title : '') + ', ' + m[0].toLowerCase() + ', since ' + (P[0] ? mon(P[0].d) : '');
    var b = box('al-term', 330), W = b[1], L = 8, R = 56, T = 14, B = 26, e = box('al-term-yoy', 170), g = '', lo = 1e9, hi = -1e9;
    if (P.length < 2) { b[0].innerHTML = txt(20, 40, 'Not published for this maturity in these years', ' class="t"'); e[0].innerHTML = ''; return; }
    P.forEach(function (q) { lo = Math.min(lo, q.v); hi = Math.max(hi, q.v); }); var p = (hi - lo) * 0.06 || 1; lo = S.tm === 'bn' || S.tm === 'pd' ? 0 : lo - p; hi += p;
    var t0 = P[0].t, t1 = P[P.length - 1].t, X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0 || 1); }, Y = function (v) { return T + (330 - T - B) * (hi - v) / (hi - lo); };
    ticks(lo, hi, 5).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, m[2] + num(v, hi - lo < 3 ? 1 : 0) + m[3]); });
    years(t0, t1, W - L - R).forEach(function (y) { var x = X(Date.UTC(y, 0, 1)); g += vl(x, T, 330 - B) + txt(x + 3, 330 - 8, String(y)); });
    P.forEach(function (q) { g += dot(X(q.t), Y(q.v), 2.6, '#5d6677', '', ' opacity=".85"'); });
    g += line(P.map(function (q) { return [X(q.t), ok(q.a) ? Y(q.a) : null]; }), BLUE, 2.2); var l = P[P.length - 1]; g += dot(X(l.t), Y(l.v), 5.5, INK) + '<circle id="al-tx" r="6" fill="none" stroke="' + INK + '" stroke-width="2" cx="-20" cy="-20" pointer-events="none"/>';
    b[0].innerHTML = g;
    var pick = function (x) { var t = t0 + (x - L) / (W - L - R) * (t1 - t0), k = 0; P.forEach(function (q, i) { if (Math.abs(q.t - t) < Math.abs(P[k].t - t)) k = i; }); return P[k]; }, say = function (q) { return '<b>' + day(q.d) + '</b><br>' + m[0] + ' ' + fmt(q.v) + (ok(q.a) ? '<br>average of twelve ' + fmt(q.a) : '') + (ok(q.yo) ? '<br>change on a year ' + sg(q.yo, m[1]) : '') + '<br><span class="mut">sold ' + us(q.bn) + (ok(q.y) ? ' at ' + num(q.y, 3) + '%' : '') + '</span>'; };
    b[0].__x = function (x) { var q = pick(x), c = $('al-tx'); c.setAttribute('cx', X(q.t)); c.setAttribute('cy', Y(q.v)); return say(q); };
    var yl = 0, yh = 0; g = ''; P.forEach(function (q) { if (ok(q.yo)) { yl = Math.min(yl, q.yo); yh = Math.max(yh, q.yo); } }); if (yl === yh) yh = 1;
    var Z = function (v) { return 8 + (170 - 34) * (yh - v) / (yh - yl); }, bw = Math.max(1, Math.min(8, (W - L - R) / P.length - 1));
    ticks(yl, yh, 4).forEach(function (v) { g += hl(Z(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Z(v) + 4, sg(v, yh - yl < 3 ? 1 : 0)); });
    var good = { gap: -1, spr: -1, pd: -1, y: 0, bn: 0 }[S.tm]; if (good == null) good = 1;
    P.forEach(function (q) { if (ok(q.yo)) g += rect(X(q.t) - bw / 2, Math.min(Z(0), Z(q.yo)), bw, Math.abs(Z(q.yo) - Z(0)), good === 0 ? (q.yo >= 0 ? BLUE : MID) : q.yo * good >= 0 ? BLUE : OR); });
    years(t0, t1, W - L - R).forEach(function (y) { g += txt(X(Date.UTC(y, 0, 1)) + 3, 164, String(y)); });
    e[0].innerHTML = g; e[0].__x = function (x) { return say(pick(x)); };
    $('al-term-note').textContent = 'Dots are single sales, the line the average of the last twelve, the white dot the newest. ' + ({ cov: 'Treasury has published this figure since late 1999; before that notes and bonds are worked out from the published totals.', gap: 'Yield against market: how far above the market’s yield the evening before the sale had to pay, in hundredths of a point. Below zero means buyers paid up.', spr: 'Spread of bids: how far the highest accepted yield sits above the middle bid, in hundredths of a point (to the average accepted bid in older sales). Small means buyers agree on the price.', ind: 'Kinds of bidder are published since April 2008.', pd: 'Kinds of bidder are published since April 2008. Dealers must bid at every sale, so a large share left with them means others stayed away.', y: 'For inflation-linked notes the yield comes on top of inflation; for floating-rate notes it is the margin over bills.', bn: 'What was offered to the public, without what the Fed rolls over.' }[S.tm] || 'Zero is usual for the maturity.') + (good === 0 ? '' : ' Blue bars: stronger than a year before. Orange: weaker.');
  }

  /* ---------- maturity by year ---------- */
  function grid() {
    if (!S.h) return;
    chips('al-gm', [['s', 'Demand score'], ['zs', 'Bids close together']], S.gm, function (k) { S.gm = k; grid(); });
    var c = S.h.cols, rows = S.d.board.map(function (b) { return [b.k + b.b, b.b.replace('-', ' ').toLowerCase() + ({ T: ' inflation', F: ' floating' }[b.k] || '')]; }), A = {}, y0 = 1980, y1 = +S.d.as_of.slice(0, 4);
    for (var i = 0; i < c.d.length; i++) { var v = c[S.gm][i]; if (!ok(v)) continue; var k = c.k[i] + S.h.buckets[c.b[i]] + c.d[i].slice(0, 4), a = A[k] || (A[k] = [0, 0]); a[0] += v; a[1]++; }
    var small = document.documentElement.clientWidth < 700, L = small ? 104 : 130, rh = 22, h = rows.length * rh + 46, b = box('al-grid', h), W = b[1], n = y1 - y0 + 1, w = (W - L - 8) / n, g = '';
    rows.forEach(function (r, j) { g += txt(6, 10 + j * rh + 15, small ? r[1].replace(' inflation', ' infl.').replace(' floating', ' float') : r[1], ' class="t"'); for (var y = y0; y <= y1; y++) { var a = A[r[0] + y]; g += rect(L + (y - y0) * w, 10 + j * rh, w - 1.5, rh - 2, a ? heat(1.6 * a[0] / a[1]) : '#101217', a ? ' rx="2"' + tipA('<b>' + r[1] + ', ' + y + '</b><br>' + wordOf(a[0] / a[1]) + ' on average (' + sg(a[0] / a[1], 2) + ')<br>' + a[1] + ' sales') : ' rx="2"'); } });
    for (var y = y0; y <= y1; y += small ? 10 : 5) g += txt(L + (y - y0) * w, h - 20, String(y));
    g += txt(L, h - 4, small ? 'orange weaker, blue stronger' : 'orange weaker than usual, blue stronger, empty where nothing was sold or published');
    b[0].innerHTML = g;
  }

  /* ---------- who bought ---------- */
  function bidders() { /* twelve-month shares by kind of bidder, notes and bonds since April 2008 */
    var c = S.h.cols, M = {}, o = []; for (var i = 0; i < c.d.length; i++) if (c.k[i] === 'C' && ok(c.pd[i]) && ok(c.ind[i])) { var m = c.d[i].slice(0, 7), a = M[m] || (M[m] = [0, 0, 0, 0]); a[0] += c.bn[i]; a[1] += c.bn[i] * c.ind[i]; a[2] += c.bn[i] * c.dir[i]; a[3] += c.bn[i] * c.pd[i]; }
    var k = Object.keys(M).sort(); for (var j = 11; j < k.length; j++) { var t = [0, 0, 0, 0]; for (var q = j - 11; q <= j; q++) for (var z = 0; z < 4; z++) t[z] += M[k[q]][z]; o.push([k[j], t[0], t[1] / t[0], t[2] / t[0], t[3] / t[0]]); }
    return o;
  }
  function who() {
    if (!S.h) return;
    var Wh = S.d.who, list = (Wh ? [['notes', 'Notes and bonds, by investor'], ['all', 'Everything, by investor']] : []).concat([['bid', 'Notes and bonds, by bidder']]); if (!Wh) S.wg = 'bid';
    chips('al-wg', list, S.wg, function (k) { S.wg = k; who(); });
    var bid = S.wg === 'bid', P = bid ? bidders() : Wh[S.wg], names, cols;
    if (bid) { names = ['Outside buyers', 'Direct bidders', 'Dealers']; cols = [[2, BLUE], [3, GREEN], [4, GOLD]]; }
    else { /* the classes a reader asks about keep a colour; the small ones share grey */
      var ix = {}; Wh.classes.forEach(function (x, i) { ix[x[0]] = i + 2; }); P = P.map(function (r) { var g = function (k) { return r[ix[k]] || 0; }; return [r[0], r[1], g('investment_funds'), g('foreign'), g('dealers'), g('fed'), g('banks') + g('individuals') + g('pension_insurance') + g('other')]; });
      names = ['Investment funds', 'Foreign buyers', 'Dealers and brokers', 'The Fed, rolling over', 'Banks, people, pensions, others']; cols = [[2, BLUE], [3, OR], [4, GOLD], [5, VIO], [6, '#5d6677']];
    }
    key('al-wkey', names.map(function (n, i) { return [n, cols[i][1]]; }));
    var h = 340, b = box('al-who', h), W = b[1], L = 8, R = 46, T = 12, B = 26, t0 = ms(P[0][0]), t1 = ms(P[P.length - 1][0]), X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0); }, Y = function (v) { return T + (h - T - B) * (1 - v / 100); }, g = '', base = P.map(function () { return 0; });
    cols.forEach(function (c) { var top = P.map(function (r, i) { return base[i] + r[c[0]]; }), up = '', dn = ''; P.forEach(function (r, i) { var x = f1(X(ms(r[0]))); up += (i ? 'L' : 'M') + x + ' ' + f1(Y(Math.min(100, top[i]))); dn = 'L' + x + ' ' + f1(Y(base[i])) + dn; }); g += '<path d="' + up + dn + 'Z" fill="' + c[1] + '" opacity=".88" stroke="#0b0c0f" stroke-width="1.5"/>'; base = top; });
    [0, 25, 50, 75, 100].forEach(function (v) { g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + f1(Y(v)) + '" y2="' + f1(Y(v)) + '" stroke="#000" opacity=".35"/>' + txt(W - R + 6, Y(v) + 4, v + '%'); });
    years(t0, t1, W - L - R).forEach(function (y) { g += txt(X(Date.UTC(y, 0, 1)), h - 8, String(y), ' text-anchor="middle"'); });
    b[0].innerHTML = g + '<line id="al-wx" y1="' + T + '" y2="' + (h - B) + '" x1="-9" x2="-9" stroke="' + INK + '" pointer-events="none"/>';
    b[0].__x = function (x) { var i = Math.max(0, Math.min(P.length - 1, Math.round((x - L) / (W - L - R) * (P.length - 1)))), r = P[i], y = P[i - 12], l = $('al-wx'), q = X(ms(r[0])); l.setAttribute('x1', q); l.setAttribute('x2', q); return '<b>Twelve months to ' + mon(r[0]) + '</b>' + cols.map(function (c, k) { return '<br>' + names[k] + ' ' + num(r[c[0]], 0) + '%' + (y ? ' <span class="mut">(' + sg(r[c[0]] - y[c[0]], 1) + ')</span>' : ''); }).join('') + '<br><span class="mut">of ' + us(r[1]) + '; brackets: points on a year</span>'; };
    var z = P[P.length - 1], y = P[P.length - 13]; $('al-who-sub').textContent = 'share of what was sold in twelve months, to ' + mon(z[0]);
    $('al-who-note').textContent = names.map(function (n, k) { return n + ' ' + num(z[cols[k][0]], 0) + '%' + (y ? ' (' + sg(z[cols[k][0]] - y[cols[k][0]], 1) + ' points on a year)' : ''); }).join(', ') + '. ' + (bid ? 'Outside buyers bid through a dealer or the New York Fed; Treasury does not say who they are at the sale.' : 'Treasury publishes who the investors were a few weeks after the sales, since 2000. The Fed never bids for more: it only swaps what matures.');
  }

  /* ---------- how much ---------- */
  function size() {
    if (!S.h) return;
    chips('al-sg', [['all', 'Everything'], ['nb', 'Without bills']], S.sg, function (k) { S.sg = k; size(); });
    var c = S.h.cols, M = {}, k, P = [], C = [['C', 'Notes and bonds', BLUE], ['T', 'Inflation-linked', GREEN], ['F', 'Floating rate', VIO], ['B', 'Bills', GOLD]].filter(function (x) { return S.sg === 'all' || x[0] !== 'B'; });
    for (var i = 0; i < c.d.length; i++) { k = c.d[i].slice(0, 7); if (k < '1980-01') continue; (M[k] || (M[k] = { C: 0, T: 0, F: 0, B: 0 }))[c.k[i]] += c.bn[i] || 0; }
    var K = Object.keys(M).sort(); for (var j = 11; j < K.length; j++) { var o = { m: K[j] }; C.forEach(function (x) { o[x[0]] = 0; for (var q = j - 11; q <= j; q++) o[x[0]] += M[K[q]][x[0]]; }); o.t = C.reduce(function (a, x) { return a + o[x[0]]; }, 0); P.push(o); }
    P.forEach(function (o, i) { o.y = i >= 12 ? 100 * (o.t / P[i - 12].t - 1) : null; });
    key('al-skey', C.map(function (x) { return [x[1], x[2]]; }));
    var h = 320, b = box('al-size', h), e = box('al-size-yoy', 160), W = b[1], L = 8, R = 58, T = 12, B = 26, hi = Math.max.apply(null, P.map(function (o) { return o.t; })) * 1.04, t0 = ms(P[0].m), t1 = ms(P[P.length - 1].m), X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0); }, Y = function (v) { return T + (h - T - B) * (1 - v / hi); }, g = '', base = P.map(function () { return 0; });
    ticks(0, hi, 5).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, us(v)); });
    C.forEach(function (x) { var up = '', dn = ''; P.forEach(function (o, i) { var q = f1(X(ms(o.m))); up += (i ? 'L' : 'M') + q + ' ' + f1(Y(base[i] + o[x[0]])); dn = 'L' + q + ' ' + f1(Y(base[i])) + dn; base[i] += o[x[0]]; }); g += '<path d="' + up + dn + 'Z" fill="' + x[2] + '" opacity=".88" stroke="#0b0c0f" stroke-width="1.2"/>'; });
    years(t0, t1, W - L - R).forEach(function (y) { g += txt(X(Date.UTC(y, 0, 1)), h - 8, String(y), ' text-anchor="middle"'); }); b[0].innerHTML = g;
    var hov = function (x) { var o = P[Math.max(0, Math.min(P.length - 1, Math.round((x - L) / (W - L - R) * (P.length - 1))))]; return '<b>Twelve months to ' + mon(o.m) + '</b><br>' + us(o.t) + (ok(o.y) ? ', ' + sg(o.y, 0) + '% on a year' : '') + C.map(function (q) { return '<br>' + q[1] + ' ' + us(o[q[0]]); }).join(''); }; b[0].__x = hov; e[0].__x = hov;
    var yl = 0, yh = 0; P.forEach(function (o) { if (ok(o.y)) { yl = Math.min(yl, o.y); yh = Math.max(yh, o.y); } }); g = ''; var Z = function (v) { return 8 + 124 * (yh - v) / (yh - yl); }, bw = Math.max(1, (W - L - R) / P.length - 0.6);
    ticks(yl, yh, 4).forEach(function (v) { g += hl(Z(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Z(v) + 4, sg(v, 0) + '%'); });
    P.forEach(function (o) { if (ok(o.y)) g += rect(X(ms(o.m)) - bw / 2, Math.min(Z(0), Z(o.y)), bw, Math.abs(Z(o.y) - Z(0)), o.y >= 0 ? BLUE : MID); });
    years(t0, t1, W - L - R).forEach(function (y) { g += txt(X(Date.UTC(y, 0, 1)), 154, String(y), ' text-anchor="middle"'); }); e[0].innerHTML = g;
    var l = P[P.length - 1]; $('al-size-sub').textContent = us(l.t) + ' in twelve months, ' + sg(l.y, 0) + '% on a year; most of it replaces debt that matured';
  }

  /* ---------- what is next, buybacks, method ---------- */
  function next() {
    var A = S.d.ahead, h = A.sales.map(function (x) { var l = x.last; return '<tr><th class="l">' + day(x.d) + '</th><td class="l">' + esc(x.title) + (x.re ? ' <small>top-up</small>' : '') + '</td><td>' + (ok(x.bn) ? us(x.bn) : 'not announced') + '</td><td>' + (l ? day(l.d, false) + ', ' + us(l.bn) : '–') + '</td><td>' + (l && ok(l.cov) ? num(l.cov, 2) : '–') + '</td><td class="l">' + (l ? pill(l.s) : '–') + '</td><td>' + day(x.pay, false) + '</td><td>' + day(x.mat) + '</td></tr>'; }).join('');
    $('al-next').innerHTML = h ? '<table class="al-t"><thead><tr><th class="l">Date</th><th class="l">What</th><th>For sale</th><th>Last one</th><th>Bids per $1 then</th><th class="l">Demand then</th><th>Paid for</th><th>Repaid</th></tr></thead><tbody>' + h + '</tbody></table>' : '<p class="al-note" style="padding:8px 10px">Treasury has announced no sale after today yet.</p>';
  }
  function back() {
    var B = S.d.buybacks, P = B.months, h = 230, b = box('al-back', h), W = b[1], L = 8, R = 48, T = 14, hi = Math.max.apply(null, P.map(function (x) { return x[1]; })) * 1.08, w = (W - L - R) / P.length, Y = function (v) { return T + (h - T - 28) * (1 - v / hi); }, g = '', by = {}; P.forEach(function (x) { by[x[0]] = x[1]; });
    ticks(0, hi, 4).forEach(function (v) { g += hl(Y(v), L, W - R, v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, us(v)); });
    var ly = '', lx = -99; P.forEach(function (x, i) { var X = L + i * w, y = x[0].slice(0, 4), p = by[(+y - 1) + x[0].slice(4)]; if (y !== ly) { if (X - lx > 38) { g += txt(X, h - 8, y); lx = X; } ly = y; } g += rect(X + 0.5, Y(x[1]), Math.max(1.5, w - 2), Y(0) - Y(x[1]), GREEN, ' rx="2"' + tipA('<b>' + mon(x[0]) + '</b><br>bought back ' + us(x[1]) + (p ? '<br>a year before ' + us(p) : ''))); });
    b[0].innerHTML = g;
    var y = P.slice(-1)[0][0].slice(0, 4), s = function (q) { return P.reduce(function (a, x) { return a + (x[0].slice(0, 4) === q ? x[1] : 0); }, 0); }, a = s(y), c = s(String(+y - 1));
    $('al-back-note').innerHTML = 'Only months with a buyback are drawn, from ' + mon(P[0][0]) + '; between 2002 and 2024 there were only small tests. This year ' + us(a) + ', against ' + us(c) + ' in all of ' + (+y - 1) + '. What the Federal Reserve buys is another matter: <a href="/fed-buying.html">see the Fed’s purchases</a>.';
    $('al-back-t').innerHTML = '<table class="al-t"><thead><tr><th class="l">Date</th><th class="l">Which bonds</th><th>Bought back</th><th>Most it would buy</th><th>Offered by holders</th></tr></thead><tbody>' + S.d.ahead.buybacks.map(function (x) { return '<tr><th class="l">' + day(x.d) + '</th><td class="l">' + esc(x.what) + '</td><td>coming</td><td>' + us(x.bn) + '</td><td>–</td></tr>'; }).join('') + B.last.map(function (x) { return '<tr><th class="l">' + day(x.d) + '</th><td class="l">' + esc(x.what) + '</td><td>' + us(x.bn) + '</td><td>' + us(x.most) + '</td><td>' + us(x.offered) + '</td></tr>'; }).join('') + '</tbody></table>';
  }
  function method() {
    var r = S.d.record, L = ['A market top is a record close of the S&P 500 followed by a fall of 10% or more before the next record. The newest one counts even if the fall is not over.',
      'A crash is the first day the S&P 500 closes 10% or more below its best close of the last ten trading days, with none in the three months before.',
      'Money: the Chicago Fed’s National Financial Conditions Index. A top had ample liquidity when the index averaged below zero in the four weeks before it. In a crash money dried up when the index rose above zero within eight weeks. The index is re-estimated each week, so this is judged with hindsight.',
      'The repo market scare of September 2019 and the failure of Silicon Valley Bank in March 2023 meet neither rule. They are shown because they are well known, and kept out of the averages.',
      'Every sale is set against the twelve before it at the same maturity. The demand score is the average of three readings: bids per dollar, yield against the market the evening before, and how close together the bids were. About 1 is strong, −1 weak.',
      'Treasury changed its method in 1992 for 2- and 5-year notes and on November 2, 1998 for the rest: since then every winner pays the same price. Bids spread out more under the new method, so closeness is only compared between sales held the same way.',
      'The record starts ' + day(r.first) + ', where Treasury’s own files start. Bids per dollar for bills are published since ' + day(r.bills_since) + ' and kinds of bidder since ' + day(r.bidders_since) + '. Nothing is filled in where Treasury published nothing.',
      'Crashes before 1981, such as 1929 or 1974, cannot be compared: Treasury’s files hold no auction results from that time.',
      'Sources: TreasuryDirect and Treasury’s Fiscal Data for results, announcements and buybacks; Treasury’s investor class reports; Treasury and Federal Reserve daily yields; the Chicago Fed; S&P 500 closes from Yahoo.'];
    if ((S.d.notes || []).length) L.push('Today: ' + S.d.notes.join('; '));
    $('al-method').innerHTML = '<ul>' + L.map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') + '</ul><p class="al-note">Every other figure the engine keeps, with its grades and models, is on <a href="/auction-inputs.html">the full input page</a>.</p>';
  }

  /* ---------- plumbing ---------- */
  function tip(e) {
    var t = $('al-tip'), m = near(e, '[data-tip]'), s = m ? null : near(e, '.al-svg'), h = m ? m.getAttribute('data-tip') : null;
    if (s && s.__x) { var r = s.getBoundingClientRect(), v = s.viewBox.baseVal; h = s.__x((e.clientX - r.left) * v.width / r.width); }
    if (!h) { t.hidden = true; return; }
    t.innerHTML = h; t.hidden = false;
    var w = t.offsetWidth || 200, q = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + q > window.innerHeight - 6) y = Math.max(6, e.clientY - q - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function run(l) { l.forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('auction-lab', f.name, e); window.__alErr = (window.__alErr || []).concat(f.name + ': ' + e.message); } }); }
  function draw() { run([now, board, says, path, dots, table, quad, record, test, term, grid, who, size, next, back, method]); }
  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }); }
  function go() {
    var q = /[?#&]day=(\d{4}-\d\d-\d\d)/.exec(location.search + location.hash);
    get('/data/auction-lab.json').then(function (d) {
      S.d = d; S.weeks = d.weeks; if (q) d.days.forEach(function (x, i) { if (x.d === q[1]) S.day = i; }); draw();
      return get('/data/auction-lab/history.json').then(function (h) { S.h = h; run([term, grid, who, size]); document.documentElement.setAttribute('data-al-ready', '1'); var a = (location.hash || '').slice(1); if (/^[\w-]+$/.test(a) && $(a)) $(a).scrollIntoView(); });
    }).catch(function (e) { $('al-status').textContent = 'The results could not be read (' + e.message + '). Try again in a minute.'; });
    document.addEventListener('pointermove', tip); document.addEventListener('pointerdown', tip);
    var t, lw = window.innerWidth; window.addEventListener('resize', function () { if (window.innerWidth === lw) return; lw = window.innerWidth; clearTimeout(t); t = setTimeout(function () { if (S.d) draw(); }, 200); });
  }
  window.JHAuctionLab = { state: S, draw: draw };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', go); else go();
})();
