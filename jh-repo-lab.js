/* jh-repo-lab.js 1.0.0 — the picture part of repo.html. Reads data/repo-lab.json and data/repo-lab/history.json, written by
   justhodl-repo-market (rl_run.py) every evening. Khalid, 2026-12-24, on the repo engine: "enhance it and add as many visuals as
   needed", with the comparison to market tops, crises and black swans he asked of the auctions page.
   Blue is calm or a market top, orange is stress or a crisis. Nothing is worked out here that the document does not hold, apart
   from the change on a year and the shares of a whole. */
/* jh-reskin-skip: the heat map's oranges are even steps and lose that when the site build remaps them */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BLUE = '#338ced', OR = '#e76624', GREEN = '#00a888', GOLD = '#d28e05', PINK = '#e24d8b', LEAF = '#0aac23', VIO = '#9887ef', RED = '#eb6263', GREY = '#565d6c', INK = '#e8ebf1', BG = '#0b0c0f';
  var CAT = [BLUE, OR, GREEN, GOLD, PINK, LEAF, VIO, RED], KC = { top: BLUE, tight: GOLD, dry: OR, shock: '#8a91a0', known: VIO }, KS = ['top', 'tight', 'dry', 'shock', 'known'];
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var DAY = 864e5;
  var S = { d: null, h: null, when: 'after', path: 'gap', m: 'gap', range: 'all', view: 'level', who: 'borrow', whov: 'bn', coll: 'tri' };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function sg(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  function usd(v) { var a = Math.abs(v); return !ok(v) ? '–' : (v < 0 && a >= 0.05 ? '−' : '') + (a >= 1000 ? '$' + num(a / 1000, 2) + 'tn' : a >= 100 || Math.abs(a - Math.round(a)) < 0.05 && a >= 1 ? '$' + num(a, 0) + 'bn' : a >= 0.05 ? '$' + num(a, 1) + 'bn' : '$0'); }
  /* hundredths of a percentage point are shown as points: +0.05 means five hundredths of one percent a year */
  function val(v, u, n) { return !ok(v) ? '–' : u === 'bp' ? sg(v / 100, 2) : u === '$bn' ? usd(v) : u === '%' ? num(v, n == null ? 2 : n) + '%' : num(v, n == null ? 0 : n); }
  function dif(v, u) { return !ok(v) ? '–' : u === 'bp' ? sg(v / 100, 2) : u === '$bn' ? (v > 0.05 ? '+' : '') + usd(v) : u === '%' ? sg(v, 2) : sg(v, 1) + '%'; }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function ms(d) { return Date.parse(d + 'T00:00:00Z'); }
  function iso(n) { return new Date(n * DAY).toISOString().slice(0, 10); }
  function ord(n) { n = Math.round(n); var r = n % 100; return n + (r > 10 && r < 14 ? 'th' : ['th', 'st', 'nd', 'rd'][n % 10] || 'th'); }
  function near(e, s) { return e && e.target && e.target.closest ? e.target.closest(s) : null; }
  function med(a) { a = a.filter(ok).sort(function (x, y) { return x - y; }); var n = a.length; return !n ? null : n % 2 ? a[n >> 1] : (a[n / 2 - 1] + a[n / 2]) / 2; }
  function qt(a, q) { a = a.filter(ok).sort(function (x, y) { return x - y; }); return a.length ? a[Math.min(a.length - 1, Math.max(0, Math.round((a.length - 1) * q)))] : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="rl-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function legend(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="rl-key"><i class="' + (x[2] || '') + '" style="background:' + x[1] + '"></i>' + esc(x[0]) + '</span>'; }).join(''); }
  function box(id, h) { var s = $(id), W = Math.max(300, s.clientWidth || 1000); s.setAttribute('viewBox', '0 0 ' + W + ' ' + h); s.style.height = h + 'px'; return [s, W, h]; }
  function ticks(lo, hi, n) { var raw = (hi - lo) / n || 1, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = []; for (var v = Math.ceil(lo / st) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : +v.toFixed(8)); return o; }
  function f1(x) { return x.toFixed(1); }
  function rect(x, y, w, h, c, more) { return '<rect x="' + f1(x) + '" y="' + f1(y) + '" width="' + f1(Math.max(0.6, w)) + '" height="' + f1(Math.max(0.6, h)) + '" fill="' + c + '"' + (more || '') + '/>'; }
  function txt(x, y, s, more) { return '<text x="' + f1(x) + '" y="' + f1(y) + '"' + (more || '') + '>' + esc(s) + '</text>'; }
  function line(x1, y1, x2, y2, c, more) { return '<line x1="' + f1(x1) + '" y1="' + f1(y1) + '" x2="' + f1(x2) + '" y2="' + f1(y2) + '"' + (c ? c.charAt(0) === '#' ? ' stroke="' + c + '"' : ' class="' + c + '"' : ' class="g"') + (more || '') + '/>'; }
  function poly(pts, c, w, more) { var s = '', up = true; pts.forEach(function (p) { if (!p || !ok(p[1])) { up = true; return; } s += (up ? 'M' : 'L') + f1(p[0]) + ' ' + f1(p[1]); up = false; }); return s ? '<path data-line="1" d="' + s + '" fill="none" stroke="' + c + '" stroke-width="' + (w || 2) + '" stroke-linejoin="round"' + (more || '') + '/>' : ''; }
  function area(up, dn, c, o) { return '<path d="M' + up.map(function (p) { return f1(p[0]) + ' ' + f1(p[1]); }).join('L') + 'L' + dn.slice().reverse().map(function (p) { return f1(p[0]) + ' ' + f1(p[1]); }).join('L') + 'Z" fill="' + c + '"' + (o ? ' opacity="' + o + '"' : '') + '/>'; }
  function tip(s) { return ' data-tip="' + esc(s) + '"'; }
  function years(X, a, b, y, W, wide) { var g = '', ya = new Date(a).getUTCFullYear(), yb = new Date(b).getUTCFullYear(), n = yb - ya, st = Math.max(1, Math.ceil(n / Math.max(3, W / (wide || 70)))); st = st > 5 ? 10 : st > 2 ? 5 : st; if (n < 3) { var d = new Date(a), k = Math.max(1, Math.ceil(n * 12 + 12 > 0 ? (b - a) / DAY / 30 / Math.max(3, W / 90) : 1)); d = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1)); for (; d < b; d = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + k, 1))) g += txt(X(+d), y, MON[d.getUTCMonth()] + (d.getUTCMonth() < k ? ' ' + d.getUTCFullYear() : ''), ' text-anchor="middle"'); return g; } for (var q = Math.ceil(ya / st) * st; q <= yb; q += st) { var t = Date.UTC(q, 0, 1); if (t >= a && t <= b) g += txt(X(t), y, String(q), ' text-anchor="middle"'); } return g; }
  /* a line that follows the pointer and reads out the nearest day */
  function cross(svg, xs, x0, x1, y0, y1, read) {
    var ns = 'http://www.w3.org/2000/svg', l = document.createElementNS(ns, 'line'); l.setAttribute('class', 'x'); l.setAttribute('y1', y0); l.setAttribute('y2', y1); l.style.display = 'none'; svg.appendChild(l);
    function go(e) {
      var r = svg.getBoundingClientRect(), vb = svg.viewBox.baseVal, x = (e.clientX - r.left) * vb.width / r.width, i = 0, best = 1e9;
      if (x < x0 - 8 || x > x1 + 8) return off();
      var a = 0, b = xs.length - 1; while (b - a > 1) { var m = (a + b) >> 1; if (xs[m] < x) a = m; else b = m; } i = Math.abs(xs[a] - x) < Math.abs(xs[b] - x) ? a : b; best = xs[i];
      l.setAttribute('x1', best); l.setAttribute('x2', best); l.style.display = ''; show(read(i), e);
    }
    function off() { l.style.display = 'none'; hide(); }
    svg.onpointermove = go; svg.onpointerdown = go; svg.onpointerleave = off;
  }
  function show(h, e) { var t = $('rl-tip'); if (!h) return hide(); t.innerHTML = h; t.hidden = false; var w = t.offsetWidth || 200, z = t.offsetHeight || 40, W = window.innerWidth, H = window.innerHeight; t.style.left = Math.max(6, Math.min(W - w - 6, e.clientX + 14 + w > W ? e.clientX - w - 14 : e.clientX + 14)) + 'px'; t.style.top = Math.max(6, Math.min(H - z - 6, e.clientY + 16)) + 'px'; }
  function hide() { $('rl-tip').hidden = true; }
  function M(id) { return S.d.table.filter(function (x) { return x.id === id; })[0] || { id: id, name: id, unit: '', dec: 1 }; }
  function ev(k) { return S.d.events.filter(function (e) { return e.kind === k; }); }
  function avg(a) { a = a.filter(ok); return a.length ? a.reduce(function (x, y) { return x + y; }, 0) / a.length : null; }
  function meterOf(kind, f) { var n = f === 'after' ? 'n' : 'nb'; return avg(ev(kind).filter(function (e) { return S.d.meter[e.id][n] >= 5; }).map(function (e) { return S.d.meter[e.id][f]; })); }

  /* ---------- today ---------- */
  function now() {
    var d = S.d, L = {}; d.ladder.forEach(function (x) { L[x.id] = x; });
    var s = L.SOFR || {}, c = d.corridor, n = d.meter.now, o = d.ops[d.ops.length - 1] || [], tk = d.ops.filter(function (r) { return ok(r[4]); }).pop() || [], v = M('vol'), sp = M('spare');
    $('rl-status').textContent = 'Rates of ' + day(d.as_of) + ' · the Fed’s operations of ' + day(o[0]) + ' · updated every evening, about 5 PM New York time';
    $('rl-say').innerHTML = d.say.map(function (x, i) { return i ? '<p>' + esc(x) + '</p>' : '<h3>' + esc(x) + '</h3>'; }).join('');
    var t = [];
    t.push(['Cash overnight against Treasuries (SOFR)', num(s.rate, 2) + '%', sg(s.rate - c.iorb, 2) + ' points against what banks earn at the Fed, ' + (ok(s.prev) && Math.abs(s.rate - s.prev) < 0.005 ? 'unchanged on the day' : sg(s.rate - s.prev, 2) + ' on the day') + '. A year ago ' + num(M('rate').year, 2) + '%.']);
    t.push(['Repo measures out of line', n.before + ' of ' + n.nb, (n.names.length ? n.names.map(function (k) { return M(k).name; }).join('; ') + '. ' : '') + 'Before past tops ' + num(meterOf('top', 'before'), 1) + ' on average; after crashes where money dried up ' + num(meterOf('dry', 'after'), 1) + '.']);
    t.push(['Money lent in the market behind SOFR', usd(v.v), 'on ' + day(v.date, false) + '. A year ago ' + usd(v.year) + '. Its record is ' + usd(v.hi) + ', on ' + day(v.hi_day) + '.']);
    t.push(['The Fed’s own desk', usd((o[1] || 0) + (o[2] || 0) + (o[3] || 0)) + ' lent', 'on ' + day(o[0], false) + ', and ' + usd(tk[4]) + ' of cash taken in' + (tk[5] ? ' from ' + tk[5] + (tk[5] === 1 ? ' fund' : ' funds or dealers') : '') + (tk[0] === o[0] ? '' : ' on ' + day(tk[0], false)) + '. It lends at ' + num(o[7], 2) + '%, the ceiling.']);
    t.push(['Spare cash in the system', num(sp.v, 1) + '% of GDP', 'bank reserves plus cash parked at the Fed. The most was ' + num(sp.hi, 1) + '%, in ' + sp.hi_day.slice(0, 4) + '; before the September 2019 squeeze it was ' + num(before('spare', '2019-09-11'), 1) + '%.']);
    if (d.score && ok(d.score.v)) t.push(['Stress score', num(d.score.v, 0) + ' of 100', { CALM: 'Calm', FIRM: 'Firm: between calm and raised', ELEVATED: 'Raised', STRESSED: 'Stressed', SEIZING: 'Seizing up' }[d.score.word] + '. Nine gauges blended by set weights; the comparisons below use no weights.']);
    $('rl-tiles').innerHTML = t.map(function (x) { return '<div class="rl-tile"><h4>' + esc(x[0]) + '</h4><b>' + esc(x[1]) + '</b><small>' + esc(x[2]) + '</small></div>'; }).join('');
  }
  function before(id, d) { var r = S.h && S.h[id]; if (!r) return null; var t = ms(d), v = null; for (var i = 0; i < r.t.length && r.t[i] <= t; i++) v = r.v[i]; return v; }

  /* ---------- the day's rates ---------- */
  function ladder() {
    var d = S.d, R0 = d.ladder.slice(), c = d.corridor, small = ($('rl-ladder').clientWidth || 1000) < 640, rh = small ? 46 : 32, b = box('rl-ladder', 44 + R0.length * rh + 26), W = b[1], L = small ? 14 : 300, R = small ? 58 : 170, g = '', lo = 1e9, hi = -1e9;
    R0.sort(function (x, y) { return x.rate - y.rate; });
    R0.forEach(function (x) { [x.p1, x.p99, x.rate].forEach(function (v) { if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); });
    [c.floor, c.top].forEach(function (v) { if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
    var p = (hi - lo) * 0.06; lo -= p; hi += p;
    var X = function (v) { return L + (W - L - R) * (v - lo) / (hi - lo); }, bot = 40 + R0.length * rh;
    if (ok(c.floor) && ok(c.top)) g += rect(X(c.floor), 34, X(c.top) - X(c.floor), bot - 34, '#11151d');
    [[c.floor, 'floor: the Fed pays', GREEN], [c.iorb, 'banks earn', '#8a91a0'], [c.top, 'ceiling: the Fed lends', RED]].forEach(function (k, i) {
      if (!ok(k[0])) return;
      g += line(X(k[0]), 30, X(k[0]), bot, k[2], ' stroke-width="1.5" stroke-dasharray="' + (i === 1 ? '3 3' : '0') + '"') + txt(X(k[0]) + (i === 0 ? 0 : i === 2 ? 0 : -4), i === 1 ? 12 : 26, (small ? '' : k[1] + ' ') + num(k[0], 2) + '%', ' class="t" text-anchor="' + (i === 0 ? (small ? 'start' : 'middle') : i === 1 ? (small ? 'middle' : 'end') : 'middle') + '"');
    });
    R0.forEach(function (x, i) {
      var y = 44 + i * rh + (small ? 24 : rh / 2 - 4), T = '<b>' + esc(x.name) + '</b><br>' + num(x.rate, 2) + '% on ' + day(x.date) + (ok(x.p1) ? '<br>middle half of the money: ' + num(x.p25, 2) + '% to ' + num(x.p75, 2) + '%<br>cheapest and dearest 1%: ' + num(x.p1, 2) + '% and ' + num(x.p99, 2) + '%' : '') + (ok(x.bn) ? '<br>' + usd(x.bn) + ' of loans' : '') + (ok(x.prev) ? '<br>day before: ' + num(x.prev, 2) + '%' : ''), main = x.id === 'SOFR';
      g += txt(12, small ? y - 14 : y + 4, x.name, main ? ' class="t b"' : ' class="t"');
      if (ok(x.p1)) g += line(X(x.p1), y, X(x.p99), y, '#6c7382', ' stroke-width="2"') + rect(X(x.p25), y - 6, X(x.p75) - X(x.p25), 12, '#255f9e', ' rx="4"');
      g += '<circle cx="' + f1(X(x.rate)) + '" cy="' + f1(y) + '" r="' + (main ? 7 : 5.5) + '" fill="' + (main ? GOLD : BLUE) + '" stroke="' + BG + '" stroke-width="2"/>';
      g += txt(W - R + 14, y + 4, num(x.rate, 2) + '%', ' class="t"') + (small ? '' : txt(W - 12, y + 4, ok(x.bn) ? usd(x.bn) : '', ' text-anchor="end"')) + rect(0, y - rh / 2, W, rh, 'transparent', tip(T));
    });
    ticks(lo, hi, small ? 4 : 8).forEach(function (v) { g += txt(X(v), bot + 18, num(v, 2) + '%', ' text-anchor="middle"'); });
    b[0].innerHTML = g;
  }
  function fan() {
    var F = S.d.fan, small = ($('rl-fan').clientWidth || 1000) < 640, b = box('rl-fan', small ? 280 : 330), W = b[1], H = b[2], L = 10, R = 52, T = 14, B = 28, a = ms(F[0][0]), z = ms(F[F.length - 1][0]), all = [], g = '';
    F.forEach(function (r) { for (var i = 1; i < 9; i++) if (ok(r[i])) all.push(r[i]); });
    var lo = qt(all, 0.0005) - 0.03, hi = qt(all, 0.9995) + 0.03, X = function (t) { return L + (W - L - R) * (t - a) / (z - a); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); };
    ticks(lo, hi, 5).forEach(function (v) { g += line(L, Y(v), W - R, Y(v)) + txt(W - R + 6, Y(v) + 4, num(v, 2) + '%'); });
    var col = function (i) { return F.map(function (r) { return [X(ms(r[0])), ok(r[i]) ? Y(r[i]) : Y(r[3])]; }); }, st = function (i, c, dash) { var s = '', p = null; F.forEach(function (r) { if (!ok(r[i])) return; var x = X(ms(r[0])), y = Y(r[i]); s += p === null ? 'M' + f1(x) + ' ' + f1(y) : 'L' + f1(x) + ' ' + f1(p) + 'L' + f1(x) + ' ' + f1(y); p = y; }); return '<path d="' + s + '" fill="none" stroke="' + c + '" stroke-width="1.6"' + (dash ? ' stroke-dasharray="3 3"' : '') + '/>'; };
    g += area(col(5), col(1), '#1b3352') + area(col(4), col(2), '#255f9e') + st(6, GREEN) + st(7, '#8a91a0', 1) + st(8, RED) + poly(F.map(function (r) { return [X(ms(r[0])), Y(r[3])]; }), GOLD, 2) + years(X, a, z, H - 8, W);
    b[0].innerHTML = g;
    cross(b[0], F.map(function (r) { return X(ms(r[0])); }), L, W - R, T, H - B, function (i) { var r = F[i]; return '<b>' + day(r[0]) + '</b><br>SOFR ' + num(r[3], 2) + '%<br>dearest 1%: ' + num(r[5], 2) + '%, cheapest 1%: ' + num(r[1], 2) + '%<br>ceiling ' + num(r[8], 2) + '%, banks earn ' + num(r[7], 2) + '%, floor ' + num(r[6], 2) + '%'; });
  }

  /* ---------- tops, crises and today ---------- */
  function shade(r) { return !ok(r) ? null : r >= 97.5 ? '#e76624' : r >= 90 ? '#b04a16' : r >= 75 ? '#5e2f17' : '#1a1e27'; }
  function matrix() {
    chips('rl-when', [['before', 'The month before'], ['after', 'The month after']], S.when, function (k) { S.when = k; matrix(); });
    var d = S.d, w = S.when, E = KS.reduce(function (a, k) { return a.concat(ev(k)); }, []), GO = {}, ms_ = d.measures, view = $('rl-matrix').parentNode.clientWidth || 1000, small = view < 700, L = small ? 172 : 280, cw = Math.max(33, (view - L - 34 - 7 * KS.length) / (E.length + 1.2)), W = Math.max(view, L + cw * (E.length + 1.2) + 34 + 7 * KS.length), rh = 30, top = 156, H = top + ms_.length * rh + 14, s = $('rl-matrix'), g = '', X = function (i) { return L + 12 + (i + 1) * cw + 7 * KS.indexOf((E[i] || { kind: 'known' }).kind); }, xn = L;
    s.setAttribute('viewBox', '0 0 ' + W + ' ' + H); s.style.height = H + 'px'; s.style.width = W + 'px';
    /* how many stood out, as bars over the columns */
    g += txt(12, 22, small ? 'Out of line, of 10' : 'Measures out of line, of every ten', ' class="t"') + line(L, 92, W - 6, 92, 'z');
    var bar = function (x, m, f, n, c, name, date) { var q = m[n] ? m[f] / m[n] : null; if (q === null) return ''; return rect(x + 3, 92 - 62 * q, cw - 8, Math.max(1.5, 62 * q), c, ' rx="3" data-bar="1"' + tip('<b>' + esc(name) + '</b>' + (date ? ', ' + day(date) : '') + '<br>' + m[f] + ' of ' + m[n] + ' measures out of line')) + txt(x + cw / 2 - 1, 86 - 62 * q, num(q * 10, 0), ' class="t" text-anchor="middle"'); };
    E.forEach(function (e, i) { g += bar(X(i), d.meter[e.id], w, w === 'after' ? 'n' : 'nb', KC[e.kind], e.name, e.date) + txt(X(i) + cw / 2 - 1, 110, MON[+e.date.slice(5, 7) - 1], ' class="t s" text-anchor="middle"') + txt(X(i) + cw / 2 - 1, 123, e.date.slice(0, 4), ' class="t s" text-anchor="middle"') + rect(X(i), 96, cw - 2, 44, 'transparent', tip('<b>' + esc(e.name) + '</b>, ' + day(e.date) + '<br>' + esc(d.kinds[e.kind]) + (e.why ? '<br>' + esc(e.why) : ''))); });
    g += bar(xn, d.meter.now, 'before', 'nb', INK, 'The past month') + txt(xn + cw / 2 - 1, 116, 'Now', ' class="t b" text-anchor="middle"');
    var gr = 0; KS.forEach(function (k) { var n = ev(k).length; if (n) g += rect(X(gr), 140, X(gr + n - 1) + cw - 2 - X(gr), 4, KC[k], ' rx="2"' + tip(d.kinds[k])); gr += n; });
    ms_.forEach(function (m, r) {
      var y = top + r * rh, cell = function (x, q, k, e) {
        if (!q) return rect(x, y, cw - 2, rh - 2, 'none', ' stroke="#181b22"' + tip('<b>' + esc(m.name) + '</b><br>' + esc(e) + '<br>no official figure for that time'));
        var v = k === 'after' ? q.after : q.before, R = k === 'after' ? q.after_rank : q.before_rank;
        if (!ok(R)) return rect(x, y, cw - 2, rh - 2, 'none', ' stroke="#181b22"');
        return rect(x, y, cw - 2, rh - 2, shade(R), ' rx="3" data-cell="1"' + tip('<b>' + esc(m.name) + '</b><br>' + esc(e) + '<br>usual level ' + val(q.usual, m.unit) + '<br>' + (k === 'after' ? 'furthest in the month after: ' + val(v, m.unit) + (q.after_day ? ' on ' + day(q.after_day) : '') : 'average of the month before: ' + val(v, m.unit)) + '<br>further out than ' + num(R, 0) + ' of 100 months in its record')) + txt(x + cw / 2 - 1, y + 18, cellText(v, m.unit), ' text-anchor="middle" class="s ' + (R >= 97.5 ? 'k' : R >= 75 ? 't' : '') + '" pointer-events="none"');
      };
      g += txt(12, y + 18, small ? SHORT[m.id] || m.name : m.name, ' class="t"' + tip('<b>' + esc(m.name) + '</b><br>' + esc(m.says)));
      E.forEach(function (e, i) { g += cell(X(i), d.cells[m.id][e.id], w, e.name + ', ' + day(e.date)); });
      var t = d.today[m.id]; g += t ? cell(xn, t, 'before', 'the month to ' + day(t.date)) : rect(xn, y, cw - 2, rh - 2, 'none', ' stroke="#181b22"' + tip('<b>' + esc(m.name) + '</b><br>no longer published'));
    });
    s.innerHTML = g;
    legend('rl-like-key', KS.map(function (k) { return [d.kinds[k], KC[k]]; }));
    var P = function (k, f) { return num(meterOf(k, f), 1); };
    $('rl-matrix-note').innerHTML = 'Averages, counting dates with at least five measures: <b>before</b> tops ' + P('top', 'before') + ', before crashes where money dried up ' + P('dry', 'before') + ', before the other crashes ' + P('shock', 'before') + '; <b>after</b> tops ' + P('top', 'after') + ', after crashes where money dried up ' + P('dry', 'after') + ', after the other crashes ' + P('shock', 'after') + '. The top of February 2020 stands out only after the fact: the crash came eight days later. Now: ' + d.meter.now.before + ' of ' + d.meter.now.nb + '. Out of line means further from its usual level than in 90 of 100 months of its own record. An empty box means no official figure existed. Figures in points are hundredths of a percent, so +0.05 is five of them; the rest are billions of dollars.';
  }
  var SHORT = { gap: 'Repo against the Fed', bill: 'Repo against bills', tail: 'The last borrower', iorb: 'SOFR against reserves', gcf: 'Dealers over tri-party', effr: 'Fed funds', ft: 'Treasury fails', fm: 'Mortgage fails', sl: 'Bonds from the Fed', fed: 'Fed repo loans', dw: 'Discount window', sw: 'Swap lines', uk: 'Britain' };
  function cellText(v, u) { if (!ok(v)) return ''; if (u === 'bp') return sg(v / 100, Math.abs(v) >= 100 ? 1 : 2).replace(/^([+−]?)0\./, '$1.'); var a = Math.abs(v); return a >= 1000 ? num(v / 1000, 1) + 'tn' : a >= 10 ? num(v, 0) : a >= 0.05 ? num(v, 1) : '0'; }

  function path() {
    var d = S.d, ids = d.measures.filter(function (m) { return d.paths[m.id] && Object.keys(d.paths[m.id]).length > 3; });
    chips('rl-pathm', ids.map(function (m) { return [m.id, SHORT[m.id] || m.name]; }), S.path, function (k) { S.path = k; path(); });
    var m = M(S.path), P = d.paths[S.path], b = box('rl-path', 340), W = b[1], L = 10, R = 64, T = 26, B = 30, g = '', E = d.events.filter(function (e) { return P[e.id]; }), all = [], N = 60;
    E.forEach(function (e) { P[e.id].forEach(function (v) { if (ok(v)) all.push(v); }); });
    var mid = {}; KS.forEach(function (k) { var l = E.filter(function (e) { return e.kind === k; }); if (l.length >= 2) mid[k] = P[l[0].id].map(function (_v, i) { return med(l.map(function (e) { return P[e.id][i]; })); }); });
    var core = (P.now || []).slice(); Object.keys(mid).forEach(function (k) { core = core.concat(mid[k]); });
    var lo = Math.min(qt(all, 0.015), qt(core, 0)), hi = Math.max(qt(all, 0.985), qt(core, 1)), p = (hi - lo) * 0.05 || 1; lo -= p; hi += p;
    var X = function (i) { return L + (W - L - R) * i / (2 * N); }, Y = function (v) { return T + (340 - T - B) * (1 - (v - lo) / (hi - lo)); }, cut = 0;
    g += '<clipPath id="rl-clip"><rect x="0" y="' + T + '" width="' + W + '" height="' + (340 - T - B) + '"/></clipPath>';
    ticks(lo, hi, 5).forEach(function (v) { g += line(L, Y(v), W - R, Y(v), v === 0 ? 'z' : 'g') + txt(W - R + 6, Y(v) + 4, val(v, m.unit)); });
    g += line(X(N), T, X(N), 340 - B, 'z') + txt(X(N) + 5, T - 8, 'the day', ' class="t"') + txt(X(0), 332, '3 months before') + txt(X(2 * N), 332, '3 months after', ' text-anchor="end"');
    g += '<g clip-path="url(#rl-clip)">';
    E.forEach(function (e) { if (P[e.id].some(function (v) { return v > hi || v < lo; })) cut++; g += poly(P[e.id].map(function (v, i) { return [X(i), ok(v) ? Y(v) : NaN]; }), KC[e.kind], 1, ' opacity=".34"' + tip('<b>' + esc(e.name) + '</b>, ' + day(e.date))); });
    ['shock', 'known', 'top', 'dry'].forEach(function (k) { if (mid[k]) g += poly(mid[k].map(function (v, i) { return [X(i), ok(v) ? Y(v) : NaN]; }), KC[k], 3); });
    if (P.now) g += poly(P.now.map(function (v, i) { return [X(i), ok(v) ? Y(v) : NaN]; }), INK, 2.6);
    g += '</g>'; b[0].innerHTML = g;
    legend('rl-path-key', KS.filter(function (k) { return mid[k]; }).map(function (k) { return [d.kinds[k], KC[k], 'ln']; }).concat([['Now', INK, 'ln'], ['thin lines: each date by itself', '#39404e', 'ln']]));
    var n = {}; E.forEach(function (e) { n[e.kind] = (n[e.kind] || 0) + 1; });
    $('rl-path-note').textContent = m.name + ', less its usual level of the year before. ' + (n.top || 0) + ' tops, ' + (n.dry || 0) + ' crashes where money dried up, ' + (n.shock || 0) + ' other crashes and ' + (n.known || 0) + ' known scares have a record this far back (it starts ' + day(m.first) + ').' + (cut ? ' ' + cut + (cut === 1 ? ' line runs' : ' lines run') + ' off the picture so that the rest can be read.' : '') + ((n.dry || 0) < 5 ? ' So few cases show what happened, not what will.' : '');
    cross(b[0], Array.apply(null, Array(2 * N + 1)).map(function (_x, i) { return X(i); }), L, W - R, T, 340 - B, function (i) { var k = i - N; return '<b>' + (k === 0 ? 'The day' : Math.abs(k) + ' trading days ' + (k < 0 ? 'before' : 'after')) + '</b>' + [['top', 'tops'], ['dry', 'crashes, money dried up'], ['shock', 'other crashes'], ['known', 'known scares']].map(function (q) { return mid[q[0]] ? '<br>' + q[1] + ': ' + val(mid[q[0]][i], m.unit) : ''; }).join('') + (P.now && ok(P.now[i]) ? '<br>now: ' + val(P.now[i], m.unit) : ''); });
  }

  /* ---------- any measure through time ---------- */
  var PCT = { vol: 1, tri: 1, dvp: 1, gcfv: 1, ft: 1, fm: 1, SPX: 1 };
  function yearly(r, pct) { var o = [], j = 0; for (var i = 0; i < r.t.length; i++) { var t = r.t[i] - 365 * DAY; while (j + 1 < r.t.length && r.t[j + 1] <= t) j++; o.push(r.t[j] <= t && t - r.t[j] < 45 * DAY && ok(r.v[j]) && (!pct || r.v[j] > 0) ? (pct ? 100 * (r.v[i] / r.v[j] - 1) : r.v[i] - r.v[j]) : null); } return o; }
  function hist() {
    if (!S.h) { $('rl-hist-note').textContent = 'The history file did not load. Reload the page to try again.'; return; }
    var ids = S.d.table.filter(function (x) { return S.h[x.id] && x.id !== 'SPX'; });
    chips('rl-m', ids.map(function (x) { return [x.id, SHORT[x.id] || SH2[x.id] || x.name]; }), S.m, function (k) { S.m = k; try { history.replaceState(null, '', '#m=' + k); } catch (e) { /* the address stays */ } hist(); });
    chips('rl-range', [['all', 'Whole record'], ['1996', 'Since 1996'], ['2007', 'Since 2007'], ['2018', 'Since 2018'], ['3', '3 years'], ['1', '1 year']], S.range, function (k) { S.range = k; hist(); });
    chips('rl-view', [['level', 'Level'], ['yoy', 'Change on a year']], S.view, function (k) { S.view = k; hist(); });
    var m = M(S.m), r = S.h[S.m], end = Math.max(r.t[r.t.length - 1], S.h.SPX.t[S.h.SPX.t.length - 1]), a = Math.max(r.t[0], S.range === 'all' ? -1e15 : +S.range > 1900 ? Date.UTC(+S.range, 0, 1) : end - +S.range * 365.25 * DAY), pct = !!PCT[S.m], V = S.view === 'yoy' ? yearly(r, pct) : r.v, u = S.view === 'yoy' && pct ? 'x' : m.unit;
    var pts = []; r.t.forEach(function (t, i) { if (t >= a && ok(V[i])) pts.push([t, V[i], r.v[i]]); });
    var gone = r.t[r.t.length - 1] < end - 200 * DAY, b = box('rl-hist', 430), W = b[1], L = 10, R = 70, T = 40, B1 = 300, T2 = 326, B2 = 404, g = '';
    if (pts.length < 2) { $('rl-hist').innerHTML = txt(20, 60, 'No reading in this span. Its record runs from ' + iso(r.t[0] / DAY) + ' to ' + iso(r.t[r.t.length - 1] / DAY) + '.', ' class="t"'); $('rl-hist-note').textContent = ''; return; }
    var vs = pts.map(function (p) { return p[1]; }), lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs), c0 = qt(vs, 0.0015), c1 = qt(vs, 0.9985), cl = false;
    if (hi - lo > 6 * (c1 - c0) && c1 > c0) { cl = true; lo = c0; hi = c1; }
    if (lo > 0 && lo < hi * 0.4) lo = 0; var p = (hi - lo) * 0.05 || 1; if (lo !== 0) lo -= p; hi += p;
    var X = function (t) { return L + (W - L - R) * (t - a) / (end - a); }, Y = function (v) { return T + (B1 - T) * (1 - (Math.max(lo, Math.min(hi, v)) - lo) / (hi - lo)); };
    var lab = [-100, -100]; S.d.events.forEach(function (e) { var t = ms(e.date); if (t < a) return; var x = X(t); g += line(x, T - 4, x, B2, KC[e.kind], ' stroke-width="' + (e.kind === 'dry' ? 2 : 1) + '" opacity="' + (e.kind === 'shock' ? 0.35 : 0.65) + '"' + (e.kind === 'top' ? ' stroke-dasharray="4 3"' : '')) + rect(x - 5, T - 4, 10, B2 - T, 'transparent', tip('<b>' + esc(e.name) + '</b>, ' + day(e.date))); if ((e.kind === 'dry' || e.kind === 'known') && x < W - R - 20) { var row = x - lab[0] > 62 ? 0 : x - lab[1] > 62 ? 1 : -1; if (row >= 0) { g += txt(x + 4, row ? 14 : 28, MON[+e.date.slice(5, 7) - 1] + ' ' + e.date.slice(0, 4), ' class="t"'); lab[row] = x; } } });
    ticks(lo, hi, 5).forEach(function (v) { g += line(L, Y(v), W - R, Y(v), v === 0 ? 'z' : 'g') + txt(W - R + 6, Y(v) + 4, u === 'x' ? sg(v, 0) + '%' : S.view === 'yoy' ? dif(v, u) : val(v, u, 1)); });
    g += poly(thin(pts, W).map(function (q) { return [X(q[0]), Y(q[1])]; }), GOLD, 1.7);
    var sp = S.h.SPX, sq = []; sp.t.forEach(function (t, i) { if (t >= a) sq.push([t, sp.v[i]]); });
    var l0 = Math.log(Math.min.apply(null, sq.map(function (q) { return q[1]; }))), l1 = Math.log(Math.max.apply(null, sq.map(function (q) { return q[1]; }))), Z = function (v) { return T2 + 14 + (B2 - T2 - 14) * (1 - (Math.log(v) - l0) / (l1 - l0 || 1)); };
    g += line(L, T2 + 2, W - R, T2 + 2) + txt(L + 2, T2 + 15, 'S&P 500', ' class="t"') + poly(thin(sq, W).map(function (q) { return [X(q[0]), Z(q[1])]; }), '#8a91a0', 1.4) + txt(W - R + 6, Z(sq[sq.length - 1][1]) + 4, num(sq[sq.length - 1][1], 0)) + years(X, a, end, 422, W);
    b[0].innerHTML = g;
    legend('rl-hist-key', KS.map(function (k) { return [S.d.kinds[k], KC[k], 'ln']; }));
    $('rl-hist-t').innerHTML = esc(m.name) + ' <span>' + esc(m.says) + '</span>';
    $('rl-hist-note').textContent = (S.view === 'yoy' ? 'Change on a year' + (pct ? ', in percent' : m.unit === 'bp' || m.unit === '%' ? ', in percentage points' : ', in dollars') + '. ' : '') + 'Now ' + val(m.v, m.unit, 2) + ' on ' + day(m.date) + (ok(m.year) ? ', a year before ' + val(m.year, m.unit, 2) : '') + '. Highest ' + val(m.hi, m.unit, 2) + ' on ' + day(m.hi_day) + ', lowest ' + val(m.lo, m.unit, 2) + ' on ' + day(m.lo_day) + '. ' + (m.first > '1996-01-31' ? 'The official record starts ' + day(m.first) + '; nothing is drawn before it. ' : 'The record starts ' + day(m.first) + '. ') + (gone ? 'It ended on ' + day(m.date) + '. ' : '') + (cl ? 'The few most extreme days run off the picture; point at the line for their figures.' : '');
    cross(b[0], pts.map(function (q) { return X(q[0]); }), L, W - R, T, B2, function (i) { var q = pts[i], k = nearest(sq, q[0]); return '<b>' + day(iso(q[0] / DAY)) + '</b><br>' + (S.view === 'yoy' ? 'change on a year ' + (u === 'x' ? sg(q[1], 1) + '%' : dif(q[1], u)) + '<br>level ' : '') + val(q[2], m.unit, 2) + '<br>S&amp;P 500 ' + num(k, 0); });
  }
  var SH2 = { rate: 'The repo rate itself', target: 'The Fed’s target', vol: 'Money behind SOFR', tri: 'Tri-party', dvp: 'Cleared bilateral', gcfv: 'Dealer to dealer', rrp: 'Cash parked at the Fed', spare: 'Spare cash, % of GDP', size: 'All repo, % of GDP', ca: 'Canada' };
  function nearest(a, t) { var lo = 0, hi = a.length - 1; while (hi - lo > 1) { var m = (lo + hi) >> 1; if (a[m][0] <= t) lo = m; else hi = m; } return a.length ? a[a[hi][0] <= t ? hi : lo][1] : null; }
  /* at most two points a pixel: the lowest and the highest of each stretch, in their order */
  function thin(p, W) { var n = p.length, k = Math.floor(n / (W * 1.1)); if (k < 3) return p; var o = []; for (var i = 0; i < n; i += k) { var s = p.slice(i, i + k), a = 0, b = 0; s.forEach(function (q, j) { if (q[1] < s[a][1]) a = j; if (q[1] > s[b][1]) b = j; }); o.push(s[Math.min(a, b)]); if (a !== b) o.push(s[Math.max(a, b)]); } o.push(p[n - 1]); return o; }

  /* ---------- did it warn ---------- */
  function tests() {
    var T = S.d.tests.rows, small = ($('rl-tests').clientWidth || 1000) < 700, rh = small ? 44 : 28, H = 44 + T.length * rh + 24, b = box('rl-tests', H), W = b[1], L = small ? 14 : 292, gap = small ? 14 : 40, pw = (W - L - 14 - gap) / 2, g = '', hi = 0;
    T.forEach(function (r) { [r.one, r.two].forEach(function (x) { if (ok(x.odds)) hi = Math.max(hi, x.odds, x.usual); }); }); hi = Math.ceil(hi / 10) * 10;
    [['one', '1998 to 2010'], ['two', '2011 to now']].forEach(function (h, k) {
      var x0 = L + k * (pw + gap), X = function (v) { return x0 + pw * v / hi; };
      g += txt(x0, 16, h[1], ' class="t b"');
      ticks(0, hi, small ? 2 : 4).forEach(function (v) { g += line(X(v), 26, X(v), H - 26, v ? 'g' : 'z') + txt(X(v), H - 8, num(v, 0) + '%', ' text-anchor="' + (v ? 'middle' : 'start') + '"'); });
      T.forEach(function (r, i) {
        var y = 40 + i * rh + (small ? 22 : 4), x = r[h[0]];
        if (!ok(x.odds)) { g += txt(x0 + 4, y + 4, small ? 'no record' : 'no record long enough'); return; }
        var up = x.odds >= 1.25 * x.usual && x.chance <= 10;
        g += line(X(x.usual), y, X(x.odds), y, up ? OR : '#565d6c', ' stroke-width="2.5"') + line(X(x.usual), y - 7, X(x.usual), y + 7, '#a6acb8', ' stroke-width="2"') + '<circle data-dot="1" cx="' + f1(X(x.odds)) + '" cy="' + f1(y) + '" r="6" fill="' + (up ? OR : '#8a91a0') + '" stroke="' + BG + '" stroke-width="2"/>' + rect(x0, y - rh / 2 + 1, pw, rh - 2, 'transparent', tip('<b>' + esc(r.name) + '</b><br>' + h[1] + ' (from ' + day(x.from) + ')<br>after an alarm stocks fell 10% within three months ' + num(x.odds, 0) + '% of the time; on any day ' + num(x.usual, 0) + '%<br>' + x.spells + ' separate alarms; the same alarms put on random dates did as well ' + num(x.chance, 0) + '% of the time<br>S&P 500 three months later: ' + sg(x.ret, 1) + '%, any day ' + sg(x.ret_usual, 1) + '%'));
      });
    });
    T.forEach(function (r, i) { g += txt(12, small ? 40 + i * rh + 6 : 44 + i * rh + 4, r.name, ' class="t"'); });
    b[0].innerHTML = g;
    var held = T.filter(function (r) { return r.held; });
    $('rl-tests-note').textContent = (held.length ? held.map(function (r) { return r.name; }).join(', ') + ' raised the odds in both halves.' : 'No alarm raised the odds in both halves of the record.') + ' ' + T.length + ' were tested, so about one would look good by luck. The alarm rule is the same for all and was not tuned: a week’s average further to the stressed side than on 95 of 100 days of the two years before. Orange dots stood out in that half: odds at least a quarter above the usual, and random dates did as well at most one time in ten.';
    $('rl-falls').innerHTML = '<table class="rl-t"><thead><tr><th class="l">Top</th><th class="l">Down 10% on</th><th>Repo measures out of line by then</th><th>Fall from there to the low</th><th>Whole fall</th><th class="l">Which</th></tr></thead><tbody>' + S.d.falls.slice().reverse().map(function (f) {
      return '<tr><th class="l">' + day(f.peak) + '</th><td class="l" data-l="Down 10% on">' + day(f.first) + '</td><td data-l="Repo measures out of line by then">' + (f.n < 5 ? 'too few existed' : f.hit + ' of ' + f.n) + '</td><td data-l="Fall from there to the low">' + (f.open && f.low > '2026' ? sg(f.further, 0) + '% so far' : sg(f.further, 0) + '%') + '</td><td data-l="Whole fall">' + sg(f.depth, 0) + '%</td><td class="l w" data-l="Which">' + (f.names.length ? f.names.map(function (k) { return esc(M(k).name); }).join('; ') : 'none') + '</td></tr>';
    }).join('') + '</tbody></table>';
    var F = S.d.falls.filter(function (f) { return f.n >= 5 && !f.open; }), a = F.filter(function (f) { return f.hit > 0; }), z = F.filter(function (f) { return !f.hit; });
    $('rl-falls-note').textContent = 'With at least one measure out of line, stocks fell a further ' + num(Math.abs(avg(a.map(function (f) { return f.further; }))), 0) + '% on average (' + a.length + ' falls); with none, ' + num(Math.abs(avg(z.map(function (f) { return f.further; }))), 0) + '% (' + z.length + ' falls). The 2000 to 2002 fall, one of the two deepest, had none, so a calm repo market is no promise. Ten falls are too few to build a rule on.';
  }

  /* ---------- the Fed's desk ---------- */
  function desk() {
    var O = S.d.ops, small = ($('rl-ops').clientWidth || 1000) < 640, ph = 118, b = box('rl-ops', 3 * ph + 34), W = b[1], L = 10, R = 58, g = '', n = O.length, w = (W - L - R) / n;
    [['Cash the Fed lent in repo', function (r) { return [r[1], r[2], r[3]]; }, [BLUE, GOLD, GREEN]], ['Cash taken in overnight', function (r) { return [r[4]]; }, ['#8a91a0']], ['Treasuries lent out for the day', function (r) { return [r[6]]; }, [VIO]]].forEach(function (p, k) {
      var y0 = 26 + k * ph, y1 = y0 + ph - 38, hi = 0; O.forEach(function (r) { hi = Math.max(hi, p[1](r).reduce(function (a, v) { return a + (v || 0); }, 0)); }); hi = hi || 1;
      g += txt(L, y0 - 8, p[0], ' class="t"');
      ticks(0, hi, 3).forEach(function (v) { var y = y1 - (y1 - y0) * v / hi; g += line(L, y, W - R, y, v ? 'g' : 'z') + txt(W - R + 6, y + 4, usd(v)); });
      O.forEach(function (r, i) { var y = y1; p[1](r).forEach(function (v, j) { if (!(v > 0)) return; var h = (y1 - y0) * v / hi; g += rect(L + i * w + 0.5, y - h, Math.max(1, w - 1.4), h, p[2][j], ' data-op="1"'); y -= h; }); });
    });
    var a = 0; O.forEach(function (r, i) { if (r[0].slice(5, 7) !== (O[i - 1] || ['0000-00'])[0].slice(5, 7) && L + i * w - a > 46) { a = L + i * w; g += txt(a, 3 * ph + 24, MON[+r[0].slice(5, 7) - 1] + (r[0].slice(5, 7) === '01' || i === 0 ? ' ' + r[0].slice(0, 4) : '')); } });
    b[0].innerHTML = g;
    cross(b[0], O.map(function (_r, i) { return L + (i + 0.5) * w; }), L, W - R, 18, 3 * ph, function (i) { var r = O[i], m = (r[1] || 0) + (r[2] || 0) + (r[3] || 0); return '<b>' + day(r[0]) + '</b><br>lent in repo: ' + (m > 0 && m < 0.05 ? 'only a test' : usd(m)) + (m >= 0.05 ? ' (morning ' + usd(r[1]) + ', afternoon ' + usd(r[2]) + ')' : '') + '<br>taken in: ' + usd(r[4]) + (r[5] ? ' from ' + r[5] : '') + '<br>Treasuries lent: ' + usd(r[6]); });
    var fd = M('fed'), rp = M('rrp');
    $('rl-ops-note').textContent = 'Amounts of a few million dollars are the New York Fed’s own tests. The most it ever had out in repo was ' + usd(fd.hi) + ', on ' + day(fd.hi_day) + '; the most cash it ever took in was ' + usd(rp.hi) + ', on ' + day(rp.hi_day) + '.';
  }

  /* ---------- who, what against, where ---------- */
  function stackChart(id, key, D, share, unit) {
    var n = D.days.length, tot = D.days.map(function (_d, i) { return D.rows.reduce(function (a, r) { return a + (r[i] || 0); }, 0); }), b = box(id, 340), W = b[1], L = 10, R = 60, T = 14, B = 28, t = D.days.map(function (d) { return ms(d.length === 7 ? d + '-15' : d); }), a = t[0], z = t[n - 1], hi = share ? 100 : Math.max.apply(null, tot) * 1.04, X = function (v) { return L + (W - L - R) * (v - a) / (z - a); }, Y = function (v) { return T + (340 - T - B) * (1 - v / hi); }, g = '', base = D.days.map(function () { return 0; });
    ticks(0, hi, 5).forEach(function (v) { g += line(L, Y(v), W - R, Y(v), v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, share ? num(v, 0) + '%' : usd(v)); });
    D.rows.forEach(function (r, k) { var up = [], dn = []; r.forEach(function (v, i) { var q = (v || 0) * (share ? 100 / (tot[i] || 1) : 1); dn.push([X(t[i]), Y(base[i])]); base[i] += q; up.push([X(t[i]), Y(base[i])]); }); g += area(up, dn, CAT[k]) + poly(up, BG, 1); });
    g += years(X, a, z, 332, W); b[0].innerHTML = g; legend(key, D.names.map(function (x, k) { return [x, CAT[k]]; }));
    cross(b[0], t.map(X), L, W - R, T, 340 - B, function (i) { return '<b>' + (D.days[i].length === 7 ? MON[+D.days[i].slice(5, 7) - 1] + ' ' + D.days[i].slice(0, 4) : day(D.days[i])) + '</b>, ' + usd(tot[i]) + D.names.map(function (x, k) { return ok(D.rows[k][i]) && D.rows[k][i] > 0 ? '<br>' + esc(x) + ': ' + usd(D.rows[k][i]) + ' (' + num(100 * D.rows[k][i] / tot[i], 0) + '%)' : ''; }).join(''); });
    return tot;
  }
  function who() {
    chips('rl-whok', [['borrow', 'Who borrows'], ['lend', 'Who lends'], ['funds', 'Whom money funds lend to']], S.who, function (k) { S.who = k; who(); });
    chips('rl-whov', [['bn', 'In dollars'], ['share', 'As shares']], S.whov, function (k) { S.whov = k; who(); });
    var D = S.who === 'funds' ? S.d.collateral.funds : S.d.books[S.who], n = D.days.length, tot = stackChart('rl-who', 'rl-who-key', D, S.whov === 'share'), i = n - 1, back = S.who === 'funds' ? 12 : 4, top = D.names.map(function (x, k) { return [x, D.rows[k][i], D.rows[k][i - back]]; }).sort(function (a, b) { return b[1] - a[1]; });
    $('rl-who-note').textContent = 'At ' + (D.days[i].length === 7 ? 'the end of ' + MON[+D.days[i].slice(5, 7) - 1] + ' ' + D.days[i].slice(0, 4) : day(D.days[i])) + ': ' + top.slice(0, 3).map(function (x) { return x[0] + ' ' + usd(x[1]) + (ok(x[2]) ? ' (' + (x[1] >= x[2] ? 'up ' : 'down ') + usd(Math.abs(x[1] - x[2])) + ' on a year)' : ''); }).join('; ') + '. All together ' + usd(tot[i]) + '. ' + (S.who === 'funds' ? 'From the funds’ own monthly filings.' : 'From the Fed’s quarterly books (Z.1). Banks’ line also holds fed funds. The two sides do not add to the same total: hedge funds onshore are not counted, and the Fed itself shows the gap.');
  }
  function coll() {
    chips('rl-collk', [['tri', 'Tri-party, by what is pledged'], ['venues', 'By market'], ['cuts', 'Safety margins']], S.coll, function (k) { S.coll = k; coll(); });
    var C = S.d.collateral;
    if (S.coll !== 'cuts') { var D = C[S.coll], tot = stackChart('rl-coll', 'rl-coll-key', D, false), i = D.days.length - 1; $('rl-coll-note').textContent = (S.coll === 'tri' ? 'New tri-party loans a day, monthly average, without the Fed. ' + num(100 * D.rows[0][i] / tot[i], 0) + '% is against Treasuries and ' + num(100 * D.rows[3][i] / tot[i], 0) + '% against stocks and other paper; a year ago ' + num(100 * D.rows[0][Math.max(0, i - 12)] / tot[Math.max(0, i - 12)], 0) + '% and ' + num(100 * D.rows[3][Math.max(0, i - 12)] / tot[Math.max(0, i - 12)], 0) + '%.' : 'Loans open at the clearing house and new loans a day in tri-party, monthly averages. The largest part of repo, private loans between two sides with no clearing house, is not here: the Treasury’s research office put it at $5.0 trillion in the third quarter of 2025 and does not publish it regularly.'); return; }
    var N = Object.keys(C.haircuts), b = box('rl-coll', 340), W = b[1], L = 10, R = 56, T = 14, B = 28, all = [], g = ''; N.forEach(function (k) { C.haircuts[k].forEach(function (r) { all.push(r[1]); }); });
    var a = ms(C.haircuts[N[0]][0][0]), z = ms(C.haircuts[N[0]][C.haircuts[N[0]].length - 1][0]), hi = Math.max.apply(null, all) * 1.08, X = function (t) { return L + (W - L - R) * (t - a) / (z - a); }, Y = function (v) { return T + (340 - T - B) * (1 - v / hi); };
    ticks(0, hi, 5).forEach(function (v) { g += line(L, Y(v), W - R, Y(v), v ? 'g' : 'z') + txt(W - R + 6, Y(v) + 4, num(v, 0) + '%'); });
    N.forEach(function (k, i) { g += poly(C.haircuts[k].map(function (r) { return [X(ms(r[0])), Y(r[1])]; }), CAT[i], 2); });
    g += years(X, a, z, 332, W); b[0].innerHTML = g; legend('rl-coll-key', N.map(function (k, i) { return [k, CAT[i], 'ln']; }));
    var D0 = C.haircuts[N[0]].map(function (r) { return r[0]; }), mp = N.map(function (k) { var o = {}; C.haircuts[k].forEach(function (r) { o[r[0]] = r[1]; }); return o; });
    cross(b[0], D0.map(function (d) { return X(ms(d)); }), L, W - R, T, 340 - B, function (i) { return '<b>' + day(D0[i]) + '</b>' + N.map(function (k, j) { return ok(mp[j][D0[i]]) ? '<br>' + esc(k) + ': ' + num(mp[j][D0[i]], 1) + '%' : ''; }).join(''); });
    $('rl-coll-note').textContent = 'The margin the middle lender keeps: at 2%, $102 of bonds back a $100 loan. When lenders get nervous this is what they raise. Treasuries and agency bonds share one line, at 2%. New York Fed, monthly, from ' + day(D0[0]) + ', so the 2008 crisis is not covered.';
  }

  /* ---------- the ends of months, quarters and years ---------- */
  function turns() {
    var T = S.d.turns, by = {}, ys = [], small = ($('rl-turns').clientWidth || 1000) < 640; T.forEach(function (r) { var y = r[0].slice(0, 4); if (!by[y]) { by[y] = {}; ys.push(y); } by[y][+r[0].slice(5, 7)] = r; }); ys.reverse();
    var rh = 17, b = box('rl-turns', 24 + ys.length * rh + 6), W = b[1], L = 44, cw = (W - L - 6) / 12, g = '', col = function (v) { return v >= 25 ? '#e76624' : v >= 10 ? '#b04a16' : v >= 4 ? '#5e2f17' : v > -4 ? '#1a1e27' : v > -25 ? '#1f4468' : '#338ced'; };
    MON.forEach(function (m, i) { g += txt(L + (i + 0.5) * cw, 15, m, ' text-anchor="middle"' + ((i + 1) % 3 ? '' : ' class="t b"')); });
    ys.forEach(function (y, j) { g += txt(6, 24 + j * rh + 12, y, ' class="t"'); for (var i = 1; i < 13; i++) { var r = by[y][i]; if (!r) continue; g += rect(L + (i - 1) * cw + 1, 24 + j * rh + 1, cw - 2, rh - 2, col(r[1]), ' rx="2" data-turn="1"' + tip('<b>' + day(r[0]) + '</b><br>repo rate ' + sg(r[1] / 100, 2) + ' points against the five days before')) + (small ? '' : txt(L + (i - 0.5) * cw, 24 + j * rh + 13, sg(r[1] / 100, 2), ' text-anchor="middle" pointer-events="none" class="s ' + (r[1] >= 25 || r[1] <= -25 ? 'k' : r[1] >= 4 ? 't' : '') + '"')); } });
    b[0].innerHTML = g;
    legend('rl-turns-key', [['fell 0.25 or more', '#338ced'], ['fell', '#1f4468'], ['little change', '#1a1e27'], ['rose 0.04', '#5e2f17'], ['rose 0.10', '#b04a16'], ['rose 0.25 or more', '#e76624']]);
    var P = S.d.turn_shape, K = [['year', 'Year-end', OR], ['quarter', 'Other quarter-ends', GOLD], ['month', 'Other month-ends', '#8a91a0']].filter(function (k) { return P[k[0]]; }), c = box('rl-shape', 250), w = c[1], l = 10, r_ = 52, t = 16, B = 30, all = [0]; K.forEach(function (k) { all = all.concat(P[k[0]].path); });
    var lo = Math.min.apply(null, all) - 0.6, hi = Math.max.apply(null, all) + 0.6, X = function (i) { return l + (w - l - r_) * i / 10; }, Y = function (v) { return t + (250 - t - B) * (1 - (v - lo) / (hi - lo)); }; g = '';
    ticks(lo, hi, 4).forEach(function (v) { g += line(l, Y(v), w - r_, Y(v), v === 0 ? 'z' : 'g') + txt(w - r_ + 6, Y(v) + 4, sg(v / 100, 2)); });
    g += line(X(5), t, X(5), 250 - B, 'z') + txt(X(5), 240, 'last day', ' text-anchor="middle" class="t"') + txt(X(0), 240, '5 days before') + txt(X(10), 240, '5 after', ' text-anchor="end"');
    K.slice().reverse().forEach(function (k) { g += poly(P[k[0]].path.map(function (v, i) { return [X(i), Y(v)]; }), k[2], 2.4); }); c[0].innerHTML = g;
    legend('rl-shape-key', K.map(function (k) { return [k[1] + ' (' + P[k[0]].n + ')', k[2], 'ln']; }));
    cross(c[0], P[K[0][0]].path.map(function (_v, i) { return X(i); }), l, w - r_, t, 250 - B, function (i) { return '<b>' + (i === 5 ? 'The last day' : Math.abs(i - 5) + (i < 5 ? ' days before' : ' days after')) + '</b>' + K.map(function (k) { return '<br>' + k[1] + ': ' + sg(P[k[0]].path[i] / 100, 2); }).join(''); });
    var last = T.filter(function (x) { return x[2] === 2; }).slice(-5), q = T.filter(function (x) { return x[2] >= 1; }).slice(-8), n = new Date(ms(S.d.as_of)), qe = new Date(Date.UTC(n.getUTCFullYear(), Math.floor(n.getUTCMonth() / 3) * 3 + 3, 0)), ye = qe.getUTCMonth() === 11;
    $('rl-turns-note').textContent = 'Next: ' + (ye ? 'year-end' : 'quarter-end') + ', ' + day(qe.toISOString().slice(0, 10)) + '. On the last ' + (ye ? last.length + ' year-ends the repo rate moved ' + last.map(function (x) { return sg(x[1] / 100, 2); }).join(', ') : q.length + ' quarter-ends it moved ' + q.map(function (x) { return sg(x[1] / 100, 2); }).join(', ')) + ' points against the five days before. Banks trim their books for the date and lend less; it passes in a few days, so a jump then says little about stress.';
  }

  /* ---------- every measure today ---------- */
  function table() {
    $('rl-table').innerHTML = '<table class="rl-t"><thead><tr><th class="l">Measure</th><th>Now</th><th>Day</th><th>On a day</th><th>On a week</th><th>On a year</th><th>Place in its record</th><th class="l">Past year</th><th class="l">Record since</th></tr></thead><tbody>' + S.d.table.map(function (x) {
      var pct = !!PCT[x.id], ch = function (p) { return !ok(p) ? '–' : pct ? (p ? sg(100 * (x.v / p - 1), 1) + '%' : '–') : dif(x.v - p, x.unit); }, sp = x.spark, a = Math.min.apply(null, sp), b = Math.max.apply(null, sp), pt = sp.map(function (v, i) { return (i ? 'L' : 'M') + f1(2 + 96 * i / (sp.length - 1)) + ' ' + f1(20 - 16 * (v - a) / (b - a || 1)); }).join(''), old = x.f === 'd' && ms(S.d.as_of) - ms(x.date) > 200 * DAY;
      return '<tr class="' + (x.id === 'SPX' ? 'bench' : 'pick') + '"' + (S.h && S.h[x.id] && x.id !== 'SPX' ? ' data-m="' + x.id + '"' : '') + '><th class="l">' + esc(x.name) + '</th><td data-l="Now">' + val(x.v, x.unit, x.id === 'SPX' ? 0 : 2) + '</td><td data-l="Day">' + day(x.date, old || x.f === 'q') + '</td><td data-l="On a day">' + (old || x.f !== 'd' ? '–' : ch(x.prev)) + '</td><td data-l="On a week">' + (old || x.f === 'q' ? '–' : ch(x.week)) + '</td><td data-l="On a year">' + (old ? 'ended' : ch(x.year)) + '</td><td data-l="Place in its record">' + (ok(x.rank) ? '<span class="rl-meter"><i style="left:' + num(x.rank, 0) + '%"></i></span> ' + ord(x.rank) : '–') + '</td><td class="l sp"><svg viewBox="0 0 100 22" class="rl-sp"><path d="' + pt + '" fill="none" stroke="' + (x.id === 'SPX' ? '#8a91a0' : GOLD) + '" stroke-width="1.4"/></svg></td><td class="l" data-l="Record since">' + day(x.first) + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('rl-table').onclick = function (e) { var t = near(e, '[data-m]'); if (t && S.h) { S.m = t.getAttribute('data-m'); hist(); $('s-hist').scrollIntoView({ behavior: 'smooth' }); } };
  }
  function method() {
    var d = S.d, n = Object.keys(d.notes || {}), E = function (k) { return ev(k).map(function (e) { return esc(e.name) + ' (' + day(e.date) + ')'; }).join('; '); };
    $('rl-method').innerHTML = '<ul><li><b>Usual level</b>: the middle reading of the 250 trading days (52 weeks for weekly figures) that end a month before the date.</li><li><b>Out of line</b>: the distance from the usual level, to the stressed side, is larger than in 90 of 100 months of the measure’s own record. The month after a date uses its furthest day, and is set against the furthest day of every other month, so it is not flattered.</li>' + KS.map(function (k) { return '<li><b>' + d.kinds[k] + '</b>: ' + E(k) + '.</li>'; }).join('') + '<li>The dates come from rules, shared with the <a href="/auctions.html">Treasury auctions page</a>: ' + ['top', 'shock', 'money'].map(function (k) { return esc((d.rules || {})[k] || ''); }).join(' ') + ' The known scares meet neither rule; they are shown and kept out of the averages and tests.</li><li><b>Not covered</b>: no official daily US repo rate exists before February 20, 1998, so the crash of October 1987 cannot be shown; rates of single bonds in demand are sold, not published; private repo with no clearing house has no regular public figures.</li></ul><p class="rl-note">Sources: <a href="https://www.newyorkfed.org/markets/reference-rates">New York Fed</a> (rates, operations, securities lending, dealer survey 1998 to 2018, fails, safety margins), <a href="https://www.financialresearch.gov/short-term-funding-monitor/">Office of Financial Research</a> (markets, money funds), <a href="https://www.federalreserve.gov/releases/z1/">Federal Reserve</a> (quarterly books, weekly balance sheet), <a href="https://www.dtcc.com/charts/dtcc-gcf-repo-index">DTCC</a>, <a href="https://www.bankofengland.co.uk/">Bank of England</a>, <a href="https://www.bankofcanada.ca/rates/interest-rates/corra/">Bank of Canada</a>, <a href="https://fred.stlouisfed.org/">FRED</a>, Yahoo (S&amp;P 500).</p>' + (n.length ? '<p class="rl-note">Today: ' + n.map(function (k) { return esc(k + ': ' + d.notes[k]); }).join('; ') + '.</p>' : '');
  }

  function unpack(h) { var o = {}; Object.keys(h.series).forEach(function (k) { var s = h.series[k], t = s.d0, a = [t * DAY]; s.gap.forEach(function (g) { t += g; a.push(t * DAY); }); o[k] = { t: a, v: s.v }; }); return o; }
  function part(f) { try { f(); } catch (e) { if (window.console) console.error('repo page', e); S.bad = (S.bad || 0) + 1; } }
  function charts() { [ladder, fan, matrix, path, tests, desk, who, coll, turns].forEach(part); if (S.h) part(hist); }
  function draw() { [now, charts, table, method].forEach(part); }
  function get(u) { return fetch(u).then(function (r) { if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); }); }
  function hash() { var m = /^#m=([a-z]+)/.exec(location.hash || ''); return m ? m[1] : ''; }
  function boot() {
    var bump = '?v=' + Math.floor(Date.now() / 6e5);
    get('/data/repo-lab.json' + bump).then(function (d) {
      S.d = d;
      return get('/data/repo-lab/history.json' + bump).then(function (h) { S.h = unpack(h); }, function () { S.h = null; });
    }).then(function () {
      if (hash() && S.h && S.h[hash()]) S.m = hash();
      draw(); if (!S.h) part(hist);
      document.documentElement.setAttribute('data-rl-ready', S.bad ? 'partly' : '1');
      var w = window.innerWidth, k; window.addEventListener('resize', function () { clearTimeout(k); k = setTimeout(function () { if (window.innerWidth !== w) { w = window.innerWidth; charts(); } }, 160); });
      window.addEventListener('hashchange', function () { var m = hash(); if (m && S.h && S.h[m]) { S.m = m; hist(); $('s-hist').scrollIntoView(); } });
      var go = hash() ? 's-hist' : /^#s-[a-z]+$/.test(location.hash || '') ? location.hash.slice(1) : (location.hash || '').length > 1 ? 's-board' : ''; if (go && $(go)) $(go).scrollIntoView();
    }).catch(function (e) { $('rl-status').textContent = 'The day’s document did not load (' + e.message + '). Every series is still below.'; document.documentElement.setAttribute('data-rl-ready', 'no'); });
    var root = $('rl'); root.addEventListener('pointerover', function (e) { var t = near(e, '[data-tip]'); if (t) show(t.getAttribute('data-tip'), e); }); root.addEventListener('pointerout', function (e) { if (near(e, '[data-tip]')) hide(); });
  }
  window.JHRepoLab = { state: S, val: val, yearly: yearly, unpack: unpack, thin: thin, ord: ord };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
