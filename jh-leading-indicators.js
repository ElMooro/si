/* jh-leading-indicators.js 1.0.0 jh-reskin-skip — leading-indicators.html. Reads data/leading-indicators.json (scripts/leading_indicators, once a day) and every
   indicator's monthly history from data/leading-indicators/h.json. Green ▲ rising, orange ▼ falling. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var UP = '#1fa971', DN = '#e76624', GREY = '#566072', INK = '#e8ebf1', BLUE = '#7c9cff', BG = '#0b0c0f';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DAY = 864e5;
  var S = { d: null, h: null, id: 'cli:USA', brk: 'breadth', brr: '1996', mapk: 'v', kind: 'all', oner: '1996', leadk: 'tops' };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function pc(v, n) { n = n == null ? 1 : n; return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n) + '%'; }
  function px(v) { return !ok(v) ? '–' : num(v, v >= 1000 ? 0 : v >= 10 ? 2 : v >= 1 ? 3 : 5); }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function mon(d) { return MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4); }
  function ms(d) { return Date.parse(d + 'T00:00:00Z'); }
  function iso(t) { return new Date(t).toISOString().slice(0, 10); }
  /* a stretch of days in the words people use */
  function dur(n) { return n < 1 ? 'none' : n < 60 ? num(n, 0) + (Math.round(n) === 1 ? ' day' : ' days') : n < 700 ? num(n / 30.44, 0) + ' months' : num(n / 365.25, 1) + ' years'; }
  function near(e, s) { return e && e.target && e.target.closest ? e.target.closest(s) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="li-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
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
  function years(t0, t1, W) { var a = new Date(t0).getUTCFullYear() + 1, b = new Date(t1).getUTCFullYear(), n = b - a + 1, st = [1, 2, 5, 10, 20].filter(function (s) { return n / s <= W / 62; })[0] || 25, o = []; for (var y = Math.ceil(a / st) * st; y <= b; y += st) o.push(y); return o; }
  function plus(v, n) { return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  function im(m) { return +m.slice(0, 4) * 12 + (+m.slice(5, 7)) - 1; }
  function mi(i) { return Math.floor(i / 12) + '-' + ('0' + (i % 12 + 1)).slice(-2); }
  function mo(m) { return MON[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4); }
  function nm(c) { return S.d.names[c] || c; }
  function the(c) { return (c === 'USA' || c === 'GBR' ? 'the ' : '') + nm(c); }
  function dg(v) { return !ok(v) ? 0 : Math.abs(v) >= 1000 ? 0 : Math.abs(v) >= 100 ? 1 : 2; }
  function ser(k) { return k ? S.d.series[k] : null; }
  function chg(r, v) { return !r || !ok(v) ? '–' : '<span class="' + (v > 0 ? 'up1' : v < 0 ? 'dn1' : '') + '">' + (r.how === 'pct' ? pc(v, Math.abs(v) < 10 ? 1 : 0) : plus(v, 2)) + '</span>'; }
  function arrow(r) { return !r ? '<span class="mut">no figure</span>' : (r.side > 0 ? '<span class="up1">▲ rising</span>' : '<span class="dn1">▼ falling</span>') + ' <span class="mut">since ' + mo(r.since) + '</span>'; }
  var PH = { up: 'growing', slow: 'slowing', down: 'falling back', back: 'recovering' };
  var VD = { led: 'warned, both times', leaned: 'leaned right', before: 'only before 2011', no: 'no use', short: 'too short to say' };
  function vd(t) { return '<span class="v-' + t.v + '">' + VD[t.v] + '</span>'; }
  function md(a) { var b = a.filter(ok).sort(function (x, y) { return x - y; }), n = b.length; return n ? (n % 2 ? b[(n - 1) / 2] : (b[n / 2 - 1] + b[n / 2]) / 2) : null; }
  function table(head, rows) { return '<table class="li-t"><thead><tr>' + head.map(function (h, i) { return '<th class="' + (h[1] || '') + '">' + h[0] + '</th>'; }).join('') + '</tr></thead><tbody>' + rows + '</tbody></table>'; }
  function hist(k) { return S.h && S.h[k] ? S.h[k] : null; }

  /* ---------- today ---------- */
  function now() {
    var d = S.d, b = d.breadth, w = $('li-now'), y = d.say, s = d.spx, e8 = ser('sum8'), us = ser('us_lead'), t = [];
    $('li-status').textContent = 'Read ' + day(d.as_of) + ' · figures to ' + mo(b.m) + ' · ' + d.live + ' of ' + d.rows.length + ' tickers live · updated every day' + (Object.keys(d.old || {}).length ? ' · kept from an earlier day: ' + Object.keys(d.old).filter(function (k) { return k.indexOf('f:') !== 0; }).join(', ') : '');
    w.className = y.tone > 0 ? 'up' : 'dn';
    w.innerHTML = '<div class="li-call"><b class="st ' + (y.tone > 0 ? 'up1' : 'dn1') + '">' + (y.tone > 0 ? '▲ ' : '▼ ') + b.up + ' of ' + b.of + '</b><span>countries rising, ' + mo(b.m) + '</span></div><p class="big">' + esc(y.head) + '.</p><p>' + esc(y.sub) + '</p>';
    t.push(['S&P 500', px(s.v), 'Close of ' + day(s.d) + '. ' + pc(s.q) + ' in three months, ' + pc(s.y) + ' on a year, ' + pc(s.high) + ' from its one-year high.']);
    t.push(['Countries rising over three months', num(b.now, 0) + '%', 'A quarter earlier ' + num(b.ago3, 0) + '%, a year earlier ' + num(b.ago12, 0) + '%.']);
    t.push(['Countries above a year before', num(b.year, 0) + '%', 'The slower view: it turns later and false turns are rarer.']);
    if (e8) t.push(['Your sum of eight countries', num(e8.v, 2), 'Shown as the average, so 100 is usual. ' + plus(e8.p, 2) + ' in three months, ' + plus(e8.y, 2) + ' on a year.']);
    if (us) t.push(['US leading index, rebuilt', pc(us.p), 'over three months, ' + pc(us.y) + ' on a year. ' + (us.side > 0 ? 'Rising' : 'Falling') + ' since ' + mo(us.since) + '.']);
    t.push(['Tickers live', d.live + ' of ' + d.rows.length, 'The others, and why, are listed further down.']);
    $('li-tiles').innerHTML = t.map(function (z) { return '<div class="li-tile"><i>' + esc(z[0]) + '</i><b>' + esc(z[1]) + '</b><small>' + esc(z[2]) + '</small></div>'; }).join('');
    $('li-pts').innerHTML = y.points.map(function (p) { return '<div class="li-pt"><b>' + esc(p.t) + '</b><p>' + esc(p.x) + '</p></div>'; }).join('');
    cells();
  }
  function cells() {
    var A = S.d.areas.filter(function (a) { return ser('cli:' + a); }).sort(function (a, b) { return ser('cli:' + b).p - ser('cli:' + a).p; }), b = box('li-cells', 92), W = b[1], n = A.length, w = (W - 16) / n, g = '', top = Math.max.apply(null, A.map(function (a) { return Math.abs(ser('cli:' + a).p); })) || 1;
    A.forEach(function (a, i) {
      var r = ser('cli:' + a), h = 4 + 30 * Math.min(1, Math.abs(r.p) / top), x = 8 + i * w;
      g += '<g data-k="cli:' + a + '"' + tipAttr('<b>' + esc(nm(a)) + '</b><br>' + num(r.v, 2) + ' (100 = usual)<br>' + plus(r.p, 2) + ' in three months, ' + plus(r.y, 2) + ' on a year<br>' + PH[r.phase]) + '>' + rect(x, 0, w, 92, 'transparent') + rect(x + 1.5, r.p >= 0 ? 38 - h : 38, w - 3, h, r.p >= 0 ? UP : DN, ' rx="2"') +
        txt(x + w / 2, 88, a, ' text-anchor="middle"' + (w < 26 ? ' style="font-size:8.5px"' : '')) + '</g>';
    });
    b[0].innerHTML = hl(38, 8, W - 8, 'z') + g;
    b[0].onclick = function (e) { var z = near(e, '[data-k]'); if (z) open(z.getAttribute('data-k'), 1); };
  }

  /* ---------- shading: recessions and falls ---------- */
  function shade(X, a, b, T, H) {
    var g = '';
    S.d.recessions.forEach(function (r) { var x = im(r[0]), y = im(r[1]) + 1; if (y > a && x < b) g += rect(X(Math.max(x, a)), T, X(Math.min(y, b)) - X(Math.max(x, a)), H, '#30343f', ' opacity=".8"'); });
    S.d.falls.forEach(function (f) { var x = im(f[0]), y = im(f[1]) + 1; if (y > a && x < b) g += '<g' + tipAttr('S&P 500 fell ' + num(-100 * f[2], 0) + '%<br>' + day(f[0]) + ' to ' + day(f[1]) + (f[3] ? ', still open' : '')) + '>' + rect(X(Math.max(x, a)), T, X(Math.min(y, b)) - X(Math.max(x, a)), H, '#e76624', ' opacity=".17"') + '</g>'; });
    return g;
  }
  function yrs(X, a, b, y, W) { return years(Date.UTC(Math.floor(a / 12), a % 12, 1), Date.UTC(Math.floor(b / 12), b % 12, 1), W).map(function (z) { var x = X(z * 12); return x > 14 && x < W - 40 ? txt(x, y, String(z), ' text-anchor="middle"') : ''; }).join(''); }
  function path(h, a, b, X, Y) { var p = '', pen = 'M', o = im(h.a); for (var i = Math.max(a, o); i <= b && i - o < h.v.length; i++) { var v = h.v[i - o]; if (!ok(v)) continue; p += pen + f1(X(i + 0.5)) + ' ' + f1(Y(v)); pen = 'L'; } return p; }
  function hover(svg, X, a, b, T, B, say) {
    svg.onpointermove = svg.onpointerdown = function (e) {
      var q = svg.getBoundingClientRect(), W = svg.viewBox.baseVal.width || q.width, x = (e.clientX - q.left) * W / q.width, i = Math.max(a, Math.min(b, Math.floor(a + (b - a) * (x - X(a)) / ((X(b) - X(a)) || 1)))), l = svg.querySelector('.hv');
      if (!l) { l = document.createElementNS('http://www.w3.org/2000/svg', 'line'); l.setAttribute('class', 'z hv'); l.setAttribute('y1', T); l.setAttribute('y2', B); l.style.pointerEvents = 'none'; svg.appendChild(l); }
      l.setAttribute('x1', X(i + 0.5)); l.setAttribute('x2', X(i + 0.5)); svg.setAttribute('data-tip', say(i));
    };
    svg.onpointerleave = function () { var l = svg.querySelector('.hv'); if (l) l.remove(); };
  }
  function at(h, i) { var v = h ? h.v[i - im(h.a)] : null; return ok(v) ? v : null; }

  /* ---------- breadth ---------- */
  function breadth() {
    var d = S.d, b = d.breadth, K = [['breadth', 'over three months'], ['breadth_year', 'on a year']].concat(hist('breadth_first') ? [['breadth_first', 'as first published']] : []);
    chips('li-brk', K, S.brk, function (k) { S.brk = k; breadth(); });
    chips('li-brr', [['1966', '1966'], ['1996', '1996'], ['2007', '2007'], ['2019', '2019']], S.brr, function (k) { S.brr = k; breadth(); });
    $('li-br-sub').textContent = num(b.now, 0) + '% in ' + mo(b.m) + (S.brk === 'breadth_first' ? '. This is what could be read at the time, since ' + mo(b.pub) : '');
    var h = hist(S.brk), s = hist('spx'), g = '';
    if (!h || !s) return;
    var z = im(h.a) + h.v.length - 1, a = Math.max(im(S.brr + '-01'), im(h.a)), e = im(s.a) + s.v.length - 1, last = Math.max(z, e), q = box('li-br', 380), W = q[1], L = 8, R = 52, X = function (i) { return L + (W - L - R) * (i - a) / (last + 1 - a); };
    var v = []; for (var i = a; i <= e; i++) if (at(s, i)) v.push(at(s, i));
    var lo = Math.log(Math.min.apply(null, v)), hi = Math.log(Math.max.apply(null, v)), Y = function (x) { return 12 + 190 * (1 - (Math.log(x) - lo) / (hi - lo)); }, w = (W - L - R) / (last + 1 - a);
    g += shade(X, a, last + 1, 8, 342);
    [25, 50, 75].forEach(function (t) { var y = 350 - 130 * t / 100; g += hl(y, L, W - R, t === 50 ? 'z' : 'g') + txt(W - R + 6, y + 4, t + '%'); });
    for (i = a; i <= z; i++) { var u = at(h, i); if (u == null) continue; var y0 = 350 - 65, y1 = 350 - 130 * u / 100; g += rect(X(i), Math.min(y0, y1), Math.max(0.7, w - (w > 4 ? 1 : 0)), Math.max(1, Math.abs(y1 - y0)), u > 50 ? UP : u < 50 ? DN : GREY); }
    g += '<path d="' + path(s, a, e, X, Y) + '" fill="none" stroke="' + BLUE + '" stroke-width="1.7"/>' + txt(W - R + 6, Y(v[v.length - 1]) + 4, px(v[v.length - 1])) + yrs(X, a, last, 370, W);
    q[0].innerHTML = g;
    hover(q[0], X, a, last + 1, 8, 350, function (i) { var u = at(h, i); return '<b>' + mo(mi(i)) + '</b><br>S&P 500 ' + (at(s, i) ? px(at(s, i)) : '–') + '<br>' + (u == null ? 'no figure yet' : num(u, 0) + '% of countries rising'); });
    var A = b.after_first || b.after, n = b.now, u = A.usual;
    $('li-af-sub').textContent = 'since ' + A.from.slice(0, 4) + (b.after_first ? ', on what was published at the time' : ', on today’s figures');
    $('li-after').innerHTML = table([['Countries rising', 'l'], ['Months'], ['Fell 10% or more'], ['Average year']], A.bands.map(function (x) {
      var on = n >= x.a && (n < x.b || x.b === 100); return '<tr' + (on ? ' class="sel"' : '') + '><th class="l">' + x.a + ' to ' + x.b + '%' + (on ? '<small>today</small>' : '') + '</th><td>' + x.n + '</td><td>' + (x.n ? num(x.fall, 0) + '%' : '–') + '</td><td>' + pc(x.ret) + '</td></tr>'; }).join('') +
      '<tr><th class="l">Any month</th><td>' + u.n + '</td><td>' + num(u.fall, 0) + '%</td><td>' + pc(u.ret) + '</td></tr>');
    var f = b.first, r = b.test, p = f || r;
    $('li-br-test').innerHTML = '<b>' + { led: 'It warned in both halves of history.', leaned: 'It leaned the right way, but did not pass.', before: 'It worked until 2010 and not since.', no: 'It is no warning by itself.', short: 'Too little history to say.' }[p.v] + '</b> ' + (f ? 'Judged on what the OECD had published each month' : 'Judged on today’s figures') + ', it put ' + num(p.fall[0], 0) + ' of 100 pairs of months in the right order from 1996 to 2010 and ' + num(p.fall[1], 0) + ' since 2011. A coin gets 50.' +
      (f ? ' On today’s figures, after all the corrections, it would look like ' + num(r.fall[0], 0) + ' and ' + num(r.fall[1], 0) + ', which nobody could have seen at the time. A month’s share moves by ' + num(b.moved, 0) + ' points on average between its first print and today.' : '') +
      '<br><b>False alarms.</b> Since 1996 it said “fewer than half” for three months running ' + p.alarm.n + ' times; the S&amp;P 500 fell 10% within a year after ' + p.alarm.hit + ' of them. In any month the chance is ' + num(100 * p.alarm.usual, 0) + '%.' +
      '<br><b>Before US recessions</b>, on today’s figures, it had already been below half ' + r.starts.filter(function (x) { return ok(x) && x > 0; }).length + ' of ' + r.starts.filter(ok).length + ' times, by ' + num(md(r.starts.filter(function (x) { return x > 0; })), 0) + ' months in the middle.';
  }

  /* ---------- the clock ---------- */
  function clock() {
    var d = S.d, A = d.areas.filter(function (a) { return hist('cli:' + a); }), P = A.map(function (a) {
      var h = hist('cli:' + a), n = h.v.length, t = [];
      for (var i = n - 7; i < n; i++) t.push([h.v[i] - 100, h.v[i] - h.v[i - 3]]);
      return { a: a, t: t };
    }), q = box('li-clock', 460), W = q[1], x1 = 0.5, y1 = 0.2, L = 14, R = 14, T = 24, B = 24;
    P.forEach(function (p) { p.t.forEach(function (z) { x1 = Math.max(x1, Math.abs(z[0])); y1 = Math.max(y1, Math.abs(z[1])); }); }); x1 *= 1.12; y1 *= 1.12;
    var X = function (v) { return L + (W - L - R) * (v + x1) / (2 * x1); }, Y = function (v) { return T + (460 - T - B) * (y1 - v) / (2 * y1); }, g = '', used = [];
    g += rect(X(0), T, X(x1) - X(0), Y(0) - T, UP, ' opacity=".10"') + rect(X(-x1), Y(0), X(0) - X(-x1), Y(-y1) - Y(0), DN, ' opacity=".10"') + hl(Y(0), L, W - R, 'z') + vl(X(0), T, 460 - B, 'z');
    g += txt(W - R - 6, T + 16, W < 620 ? 'Growing' : 'Growing: above usual, rising', ' text-anchor="end" class="t"') + txt(W - R - 6, 460 - B - 8, W < 620 ? 'Slowing' : 'Slowing: above usual, falling', ' text-anchor="end" class="t"') + txt(L + 6, 460 - B - 8, W < 620 ? 'Falling back' : 'Falling back: below, falling', ' class="t"') + txt(L + 6, T + 16, W < 620 ? 'Recovering' : 'Recovering: below, rising', ' class="t"');
    g += txt(X(0) + 5, T + 30, 'rising faster ↑') + txt(X(0) + 5, 460 - B - 24, 'falling faster ↓') + txt(L + 6, Y(0) - 6, '← below usual') + txt(W - R - 6, Y(0) - 6, 'above usual →', ' text-anchor="end"');
    P.forEach(function (p) {
      var e = p.t[p.t.length - 1], c = e[1] > 0 ? UP : DN, r = ser('cli:' + p.a), big = { USA: 7, CHN: 7, DEU: 5.5, JPN: 5.5, IND: 5.5 }[p.a] || 4.2, x = X(e[0]), y = Y(e[1]), ly = y + 4, k = 0, right = x < W - 90;
      while (k++ < 14 && used.some(function (u) { return Math.abs(u[0] - x) < (W < 620 ? 44 : 86) && Math.abs(u[1] - ly) < 11; })) ly += (k % 2 ? 1 : -1) * 11 * k * 0.9;
      used.push([x, ly]);
      g += '<g data-k="cli:' + p.a + '"' + tipAttr('<b>' + esc(nm(p.a)) + '</b><br>' + num(100 + e[0], 2) + ', ' + plus(e[1], 2) + ' in three months<br>' + PH[r.phase] + ', ' + (r.side > 0 ? 'rising' : 'falling') + ' since ' + mo(r.since)) + '><path d="M' + p.t.map(function (z) { return f1(X(z[0])) + ' ' + f1(Y(z[1])); }).join('L') + '" fill="none" stroke="' + c + '" stroke-width="1.4" opacity=".55"/><circle cx="' + f1(x) + '" cy="' + f1(y) + '" r="' + big + '" fill="' + c + '" stroke="#000"/>' +
        txt(right ? x + big + 4 : x - big - 4, ly, W < 620 ? p.a : nm(p.a), ' class="t"' + (right ? '' : ' text-anchor="end"')) + '</g>';
    });
    q[0].innerHTML = g;
    q[0].onclick = function (e) { var z = near(e, '[data-k]'); if (z) open(z.getAttribute('data-k'), 1); };
  }

  /* ---------- every country, every month ---------- */
  function tone(v, top) { if (!ok(v)) return '#101217'; var t = Math.min(1, Math.abs(v) / top), m = function (a, b) { return Math.round(a + (b - a) * (0.12 + 0.88 * Math.sqrt(t))); }; return v >= 0 ? 'rgb(' + m(17, 47) + ',' + m(24, 201) + ',' + m(27, 135) + ')' : 'rgb(' + m(26, 244) + ',' + m(20, 116) + ',' + m(17, 48) + ')'; }
  function map() {
    chips('li-mapk', [['v', 'over three months'], ['y', 'on a year']], S.mapk, function (k) { S.mapk = k; map(); });
    var C = S.h.country, A = S.d.areas.filter(function (a) { return C[a]; }), n = C[A[0]][S.mapk].length, H = 17, narrow = $('li-map').clientWidth < 620, L = narrow ? 34 : 112, q = box('li-map', 44 + H * A.length), W = q[1], a = im('1996-01'), top = S.mapk === 'v' ? 1 : 3, w = (W - L - 8) / n, X = function (i) { return L + (W - L - 8) * (i - a) / n; }, g = '';
    var s = hist('spx'), c = []; for (var i = a; i < a + n; i++) c.push(at(s, i));
    A.forEach(function (k, r) {
      var y = 20 + r * H, v = C[k][S.mapk], j = 0;
      g += txt(L - 6, y + 12, narrow ? k : nm(k), ' text-anchor="end" class="t"');
      while (j < n) { var e = j, f = tone(v[j], top); while (e + 1 < n && tone(v[e + 1], top) === f) e++; g += '<rect x="' + f1(L + j * w) + '" y="' + y + '" width="' + f1((e - j + 1) * w + 0.35) + '" height="' + (H - 1) + '" fill="' + f + '"/>'; j = e + 1; }
    });
    S.d.falls.forEach(function (f) { var x = im(f[0]); if (x >= a) g += vl(X(x), 14, 20 + H * A.length, 'n') + txt(X(x), 11, '▼', ' text-anchor="middle" style="fill:#e8ebf1;font-size:9px"'); });
    q[0].innerHTML = g + yrs(X, a, a + n - 1, 36 + H * A.length, W);
    q[0].onpointermove = q[0].onpointerdown = function (e) { var b = q[0].getBoundingClientRect(), j = Math.floor((e.clientX - b.left - L) / w), r = Math.floor((e.clientY - b.top - 20) / H); if (j < 0 || j >= n || !A[r]) { q[0].removeAttribute('data-tip'); return; } var v = C[A[r]][S.mapk][j]; q[0].setAttribute('data-tip', '<b>' + esc(nm(A[r])) + ', ' + mo(mi(a + j)) + '</b><br>' + (ok(v) ? plus(v, 2) + ' points ' + (S.mapk === 'v' ? 'in three months' : 'on a year') : 'no figure')); };
    q[0].onclick = function (e) { var b = q[0].getBoundingClientRect(), r = Math.floor((e.clientY - b.top - 20) / H); if (A[r]) open('cli:' + A[r], 1); };
  }

  /* ---------- his list ---------- */
  function spark(h, c) {
    if (!h) return '';
    var v = h.v.slice(-120), a = v.filter(ok), lo = Math.min.apply(null, a), hi = Math.max.apply(null, a), p = '', pen = 'M';
    v.forEach(function (x, i) { if (!ok(x)) return; p += pen + f1(2 + 92 * i / (v.length - 1)) + ' ' + f1(20 - 17 * (x - lo) / ((hi - lo) || 1)); pen = 'L'; });
    return '<svg width="98" height="23" aria-hidden="true"><path d="' + p + '" fill="none" stroke="' + c + '" stroke-width="1.6" stroke-linejoin="round"/></svg>';
  }
  function short(t) { return t.split('+').map(function (x) { return x.split(':').pop(); }).join(' + '); }
  var KIND = { lead: 'leading index', survey: 'survey', hard: 'orders and plants', act: 'the economy itself', mkt: 'price' };
  function list() {
    var d = S.d, s = d.spx, R = d.rows.slice().sort(function (a, b) { return d.size.indexOf(a.c) - d.size.indexOf(b.c) || a.pos - b.pos; });
    chips('li-kind', [['all', 'All 62'], ['lead', 'Leading indexes'], ['survey', 'Surveys'], ['act', 'The economy itself'], ['hard', 'Orders and plants'], ['up', '▲ rising'], ['dn', '▼ falling']], S.kind, function (k) { S.kind = k; list(); });
    R = R.filter(function (r) { var z = ser(r.k); return S.kind === 'all' || r.kind === S.kind || (S.kind === 'up' && z && z.side > 0) || (S.kind === 'dn' && z && z.side < 0); });
    $('li-list-sub').textContent = d.live + ' live';
    $('li-list').innerHTML = table([['Indicator', 'l'], ['Now'], ['Three months'], ['On a year'], ['Direction', 'l'], ['Before falls', 'l'], ['1996-2010'], ['Since 2011'], ['Last ten years', 'l']],
      '<tr class="bench"><th class="l">S&amp;P 500<small>the yardstick</small></th><td>' + px(s.v) + '<small>' + day(s.d, false) + '</small></td><td>' + pc(s.q) + '</td><td>' + pc(s.y) + '</td><td class="l mut">–</td><td class="l mut">–</td><td>–</td><td>–</td><td class="l">' + spark(hist('spx'), BLUE) + '</td></tr>' +
      R.map(function (r) {
        var z = ser(r.k), t = z && z.test;
        return '<tr class="pick' + (z ? '' : ' nov') + (r.k && r.k === S.id ? ' sel' : '') + '"' + (z ? ' data-k="' + r.k + '"' : '') + '><th class="l">' + esc(d.names[r.c] || r.c) + ': ' + esc(r.n) + '<small>' + esc(short(r.t)) + ' · ' + KIND[r.kind] + (r.match === 'near' ? ' · stand-in' : '') + (z && z.late ? ' · stopped' : '') + '</small></th><td>' + (z ? num(z.v, dg(z.v)) + '<small>' + mo(z.m) + '</small>' : '–') + '</td><td>' + chg(z, z && z.p) + '</td><td>' + chg(z, z && z.y) + '</td><td class="l">' + arrow(z) + (z && z.phase ? '<br><span class="li-ph">' + PH[z.phase] + '</span>' : '') + '</td><td class="l">' + (t ? vd(t) : '<span class="mut">' + (r.k ? 'no figure today' : 'no free source') + '</span>') + '</td><td>' + (t ? num(t.fall[0], 0) : '–') + '</td><td>' + (t ? num(t.fall[1], 0) : '–') + '</td><td class="l">' + spark(hist(r.k), z && z.side > 0 ? UP : DN) + '</td></tr>';
      }).join(''));
    $('li-list').onclick = pick;
  }
  function pick(e) { var z = near(e, '[data-k]'); if (z) open(z.getAttribute('data-k'), 1); }

  /* ---------- one indicator ---------- */
  function rowsOf(k) { return S.d.rows.filter(function (r) { return r.k === k; }); }
  function label(k) { var r = rowsOf(k)[0]; return k.indexOf('cli:') === 0 ? nm(k.slice(4)) + ': OECD leading index' : r ? (S.d.names[r.c] || r.c) + ': ' + (r.match === 'near' ? NEAR[k] || r.n : r.n) : k; }
  var NEAR = { 'bci:G20': 'companies’ confidence, G20 (OECD)', 'bci:USA': 'companies’ confidence (OECD, from the ISM survey)', 'bci:CHN': 'companies’ confidence (OECD)', bci_us_eu: 'companies’ confidence, average (OECD)', us_orders: 'new orders in three Fed districts', us_fed_mfg: 'factories in three Fed districts', us_fed_all: 'factories and services in three Fed districts', eu_ind: 'industry survey (European Commission)', eu_esi: 'economic sentiment (European Commission)', jp_tools: 'machine tool orders (Cabinet Office)', us_gap: 'the economy against what it can make', us_lead: 'leading index, rebuilt' };
  function open(k, scroll) {
    if (!ser(k)) return;
    S.id = k; $('li-pick').value = k; safe([one, list]); document.documentElement.setAttribute('data-li-one', k);
    if (scroll && $('s-one').scrollIntoView) $('s-one').scrollIntoView({ behavior: 'smooth' });
  }
  function one() {
    var k = S.id, z = ser(k), h = hist(k), t = z.test, s = hist('spx'), a0 = im(h.a), e = a0 + h.v.length - 1;
    $('li-one-sub').textContent = label(k) + ', ' + z.unit + ' · ' + z.src;
    chips('li-oner', [['1955', 'all'], ['1996', '1996'], ['2007', '2007'], ['2019', '2019']], S.oner, function (x) { S.oner = x; one(); });
    var a = Math.max(a0, Math.min(im(S.oner + '-01'), e - 24)), last = im(s.a) + s.v.length, v = [], i; for (i = a; i <= e; i++) if (at(h, i) != null) v.push(at(h, i));
    var q = box('li-one', 300), W = q[1], L = 8, R = 58, X = function (i) { return L + (W - L - R) * (i - a) / (last - a); }, lo = Math.min.apply(null, v), hi = Math.max.apply(null, v), p = (hi - lo) * 0.06 || 1; lo -= p; hi += p;
    var Y = function (x) { return 12 + 258 * (hi - x) / (hi - lo); }, g = shade(X, a, last, 8, 264);
    ticks(lo, hi, 5).forEach(function (x) { if (x > lo && x < hi) g += hl(Y(x), L, W - R) + txt(W - R + 6, Y(x) + 4, num(x, hi - lo < 2 ? 2 : hi - lo < 20 ? 1 : 0)); });
    if (z.unit.indexOf('100 =') === 0 && lo < 100 && hi > 100) g += hl(Y(100), L, W - R, 'z');
    var sv = []; for (i = a; i < last; i++) if (at(s, i)) sv.push(at(s, i)); var l0 = Math.log(Math.min.apply(null, sv)), l1 = Math.log(Math.max.apply(null, sv));
    g += '<path d="' + path(s, a, last - 1, X, function (x) { return 12 + 258 * (1 - (Math.log(x) - l0) / ((l1 - l0) || 1)); }) + '" fill="none" stroke="' + BLUE + '" stroke-width="1.1" opacity=".55"/>';
    q[0].innerHTML = g + '<path d="' + path(h, a, e, X, Y) + '" fill="none" stroke="' + INK + '" stroke-width="2"/>' + yrs(X, a, last - 1, 290, W) + txt(L + 6, 24, 'white: the indicator · blue: S&P 500, own scale');
    var yo = {}, all = [], pct = z.how === 'pct'; for (i = Math.max(a, a0 + 12); i <= e; i++) { var c = at(h, i), b = at(h, i - 12); if (c != null && b != null && (!pct || b > 0)) { yo[i] = pct ? 100 * (c / b - 1) : c - b; all.push(yo[i]); } }
    var r = box('li-oney', 170), m = 0; all.sort(function (x, y) { return Math.abs(x) - Math.abs(y); }); m = Math.abs(all[Math.floor(all.length * 0.985)] || 1) * 1.05; var Q = function (x) { return 74 - 62 * Math.max(-1, Math.min(1, x / m)); }, w = (W - L - R) / (last - a), o = shade(X, a, last, 8, 134);
    Object.keys(yo).forEach(function (i) { var y = Q(yo[i]); o += rect(X(+i), Math.min(y, 74), Math.max(0.7, w - (w > 4 ? 1 : 0)), Math.max(0.8, Math.abs(74 - y)), yo[i] >= 0 ? UP : DN); });
    [m / 1.05, -m / 1.05].forEach(function (x) { o += txt(W - R + 6, Q(x) + 4, plus(x, m < 3 ? 1 : 0) + (pct ? '%' : '')); });
    r[0].innerHTML = o + hl(74, L, W - R, 'z') + yrs(X, a, last - 1, 160, W);
    var sayIt = function (i) { return '<b>' + mo(mi(i)) + '</b><br>' + num(at(h, i), dg(at(h, i))) + (ok(yo[i]) ? '<br>' + (pct ? pc(yo[i]) : plus(yo[i], 2)) + ' on a year' : '') + '<br>S&P 500 ' + (at(s, i) ? px(at(s, i)) : '–'); };
    hover(q[0], X, a, last, 8, 272, sayIt); hover(r[0], X, a, last, 8, 142, sayIt);
    var rs = rowsOf(k), tops = t.tops.filter(ok), hit = tops.filter(function (x) { return x > 0; }), st = t.starts.filter(ok), sh = st.filter(function (x) { return x > 0; }), x = '';
    x += '<b>' + esc(label(k)) + '</b> is ' + (z.side > 0 ? 'rising' : 'falling') + ' since ' + mo(z.since) + ', at ' + num(z.v, dg(z.v)) + ' in ' + mo(z.m) + (z.phase ? ' (' + PH[z.phase] + ')' : '') + '. ' + (pct ? 'Its pace' : 'It') + ' stands higher than ' + num(z.place, 0) + '% of its past since ' + z.from.slice(0, 4) + '.';
    if (rs.length) x += '<br><b>On your list as</b> ' + rs.map(function (r) { return esc(short(r.t)) + (r.say ? ': ' + esc(r.say) : ''); }).join('; ') + '.';
    rs.forEach(function (r) { if (r.own) x += '<br><b>' + esc(short(r.t)) + ' itself</b> moved ' + plus(r.own.q, 1) + (r.own.u === '%' ? '%' : ' points') + ' in three months and ' + plus(r.own.y, 1) + (r.own.u === '%' ? '%' : ' points') + ' on the year to ' + mo(r.own.m) + '. Its level is sold, so it is not shown.'; });
    x += '<br><b>Before falls of the S&amp;P 500:</b> ' + VD[t.v] + '. It put ' + num(t.fall[0], 0) + ' of 100 pairs of months in the right order in 1996-2010 and ' + num(t.fall[1], 0) + ' since 2011' + (t.pub ? ', judged on what was published at the time' : t.corrected ? ', on today’s corrected figures, which flatter it, so it can lean but never pass' : '') + (ok(t.luck) ? '. Chance alone does as well ' + (t.luck < 0.01 ? 'less than 1' : num(100 * t.luck, 0)) + ' time' + (t.luck < 0.015 ? '' : 's') + ' in 100' : '') + '.' + (z.revised ? ' On today’s corrected figures it would look like ' + num(z.revised.fall[0], 0) + ' and ' + num(z.revised.fall[1], 0) + '.' : '');
    if (tops.length) x += (ok(t.rec) ? '<br><b>Before US recessions:</b> ' + num(t.rec, 0) + ' of 100 pairs in the right order over ' + t.rec_n + ' recessions' + (ok(t.rec_luck) ? '; chance does as well ' + (t.rec_luck < 0.01 ? 'less than 1 time' : num(100 * t.rec_luck, 0) + ' times') + ' in 100' : '') + '.' : '') + '<br><b>Months ahead:</b> it was already falling at ' + hit.length + ' of ' + tops.length + ' S&amp;P 500 tops' + (hit.length ? ', for ' + num(md(hit), 0) + ' months in the middle' : '') + (st.length ? ', and at the start of ' + sh.length + ' of ' + st.length + ' US recessions' + (sh.length ? ', for ' + num(md(sh), 0) + ' months' : '') : '') + '. But it falls ' + num(100 * t.weak, 0) + '% of the time anyway.';
    if (t.alarm.n) x += '<br><b>False alarms:</b> since 1996 it fell for three months running ' + t.alarm.n + ' times, and the S&amp;P 500 dropped 10% within a year after ' + t.alarm.hit + '. Any month: ' + num(100 * t.alarm.usual, 0) + '%.';
    $('li-what').innerHTML = x;
  }

  /* ---------- the US index ---------- */
  function us() {
    var u = S.d.us, z = ser('us_lead'), P = (u.parts || []).slice().sort(function (a, b) { return b.now - a.now; });
    if (!z || !P.length) { $('s-us').hidden = true; return; }
    $('li-us-sub').textContent = 'to ' + mo(u.m);
    $('li-us-words').innerHTML = 'The Conference Board’s index (USLEI) is sold, and the Philadelphia Fed ended its own (USSLIND) in 2020. This one joins ten public figures the same way: every part counts by how much it usually moves. Over six months it is ' + (u.six < 0 ? 'falling' : 'rising') + ' at ' + num(Math.abs(u.six), 1) + '% a year. <a href="#s-one" data-k="us_lead">See its history</a>.';
    $('li-us-words').onclick = function (e) { var a = near(e, '[data-k]'); if (a) { e.preventDefault(); open('us_lead', 1); } };
    var H = 30, q = box('li-parts', 34 + H * P.length), W = q[1], nw = W < 620, L = nw ? 8 : 345, g = '', m = Math.max.apply(null, P.map(function (p) { return Math.max(Math.abs(p.now), Math.abs(p.year)); })) || 1, c = L + (W - L - 60) / 2, k = (W - L - 130) / 2 / m;
    if (nw) { H = 44; q = box('li-parts', 34 + H * P.length); W = q[1]; }
    P.forEach(function (p, i) {
      var y = 24 + i * H, b = nw ? 18 : 0;
      g += txt(nw ? 10 : L - 10, y + 13, p.n, ' class="t"' + (nw ? '' : ' text-anchor="end"')) + '<g' + tipAttr('<b>' + esc(p.n) + '</b><br>' + plus(p.now, 2) + ' in three months, ' + plus(p.year, 2) + ' on a year<br>figures to ' + mo(p.m) + ', counted since ' + mo(p.from)) + '>' + rect(Math.min(c, c + p.now * k), y + 2 + b, Math.abs(p.now * k), 10, p.now >= 0 ? UP : DN, ' rx="2"') + rect(Math.min(c, c + p.year * k), y + 14 + b, Math.abs(p.year * k), 5, p.year >= 0 ? UP : DN, ' rx="2" opacity=".45"') + txt(p.now >= 0 ? c + p.now * k + 5 : c + p.now * k - 5, y + 11 + b, plus(p.now, 2), p.now >= 0 ? '' : ' text-anchor="end"') + '</g>';
    });
    q[0].innerHTML = vl(c, 18, 26 + H * P.length, 'z') + g + txt(c, 12, nw ? 'thick: 3 months, thin: a year' : 'thick bar: last three months · thin bar: the whole year', ' text-anchor="middle"');
  }

  /* ---------- the record ---------- */
  function score() {
    var d = S.d, O = { led: 0, leaned: 1, before: 2, no: 3, short: 4 }, K = Object.keys(d.series).sort(function (a, b) { var x = d.series[a].test, y = d.series[b].test; return O[x.v] - O[y.v] || Math.min(y.fall[0] || 0, y.fall[1] || 0) - Math.min(x.fall[0] || 0, x.fall[1] || 0); });
    var led = K.filter(function (k) { return d.series[k].test.v === 'led'; });
    $('li-sc-sub').textContent = led.length + ' of ' + K.length + ' warned in both halves of history';
    $('li-sc-words').innerHTML = (led.length ? 'The ones that passed: ' + led.map(function (k) { return '<b>' + esc(label(k)) + '</b>'; }).join(', ') + '. ' : 'None passed. ') + 'With ' + d.tried + ' tried, about ' + Math.max(1, Math.round(d.tried * 0.04)) + ' could pass by luck alone, so read it as a hint and not as a signal to trade on. A country’s index is judged on what had been published at the time, never on today’s corrected line.';
    $('li-score').innerHTML = table([['Indicator', 'l'], ['Verdict', 'l'], ['1996-2010'], ['Since 2011'], ['By luck'], ['On corrected figures'], ['Months ahead of tops'], ['Tops caught'], ['Before recessions'], ['By luck'], ['Alarms that were right']], K.map(function (k) {
      var t = d.series[k].test, r = d.series[k].revised, a = t.tops.filter(ok), h = a.filter(function (x) { return x > 0; });
      return '<tr class="pick" data-k="' + k + '"><th class="l">' + esc(label(k)) + '</th><td class="l">' + vd(t) + '</td><td>' + num(t.fall[0], 0) + '</td><td>' + num(t.fall[1], 0) + '</td><td>' + (ok(t.luck) ? (t.luck < 0.01 ? '&lt;1%' : num(100 * t.luck, 0) + '%') : '–') + '</td><td>' + (r ? num(r.fall[0], 0) + ' / ' + num(r.fall[1], 0) : '<span class="mut">same</span>') + '</td><td>' + (h.length ? num(md(h), 0) : '–') + '</td><td>' + (a.length ? h.length + ' of ' + a.length : '–') + '</td><td>' + num(t.rec, 0) + (t.rec_n ? '<small>' + t.rec_n + ' recessions</small>' : '') + '</td><td>' + (ok(t.rec_luck) ? (t.rec_luck < 0.01 ? '&lt;1%' : num(100 * t.rec_luck, 0) + '%') : '–') + '</td><td>' + (t.alarm.n ? t.alarm.hit + ' of ' + t.alarm.n : '–') + '</td></tr>';
    }).join(''));
    $('li-score').onclick = pick;
  }
  function lead() {
    var d = S.d, top = S.leadk === 'tops', E = top ? d.falls.map(function (f) { return [f[0], mo(f[0]) + '<small>' + num(100 * f[2], 0) + '%</small>']; }) : d.recessions.map(function (r) { return [r[0], mo(r[0])]; }), from = top ? '1980' : '1955', I = [], O = d.areas.map(function (a) { return 'cli:' + a; }).filter(ser);
    chips('li-leadk', [['tops', 'S&P 500 tops'], ['starts', 'US recessions']], S.leadk, function (k) { S.leadk = k; lead(); });
    E.forEach(function (e, i) { if (e[0] >= from) I.unshift(i); });
    var ks = ['us_lead', 'sum8'].filter(ser).concat(O, ['us_orders', 'bci:G20', 'jp', 'tw', 'sg'].filter(ser));
    $('li-lead').innerHTML = table([['Indicator', 'l']].concat(I.map(function (i) { return [E[i][1]]; })), ks.map(function (k) {
      var t = ser(k).test[S.leadk];
      return '<tr class="pick" data-k="' + k + '"><th class="l">' + esc(k.indexOf('cli:') === 0 ? nm(k.slice(4)) : label(k)) + '</th>' + I.map(function (i) { var v = t[i]; return '<td style="text-align:center' + (v > 0 ? ';color:#0b0c0f;font-weight:700;background:rgba(232,200,114,' + (0.35 + 0.65 * Math.min(1, v / 12)).toFixed(2) + ')' : '') + '">' + (v == null ? '<span class="mut">–</span>' : v > 0 ? v + (v >= 24 ? '+' : '') : '<span class="mut">·</span>') + '</td>'; }).join('') + '</tr>';
    }).join(''));
    $('li-lead').onclick = pick;
  }

  /* ---------- not live, elsewhere, method ---------- */
  function not() {
    var d = S.d, N = d.rows.filter(function (r) { return !r.live; }), Q = d.rows.filter(function (r) { return r.live && r.match === 'near'; });
    $('li-not-sub').textContent = N.length + ' not live, ' + Q.length + ' through a stand-in';
    var line = function (r, w) { return '<tr' + (ser(r.k) ? ' class="pick" data-k="' + r.k + '"' : '') + '><th class="l">' + esc(d.names[r.c] || r.c) + ': ' + esc(r.n) + '<small>' + esc(short(r.t)) + '</small></th><td class="l">' + w + '</td><td class="w">' + esc(r.say ? r.say.charAt(0).toUpperCase() + r.say.slice(1) + '.' : 'Its source did not answer.') + '</td></tr>'; };
    $('li-not').innerHTML = table([['Ticker', 'l'], ['State', 'l'], ['Why', 'l']], N.map(function (r) { return line(r, r.k && ser(r.k) ? '<span class="dn1">stopped, last ' + mo(ser(r.k).m) + '</span>' : r.k ? '<span class="dn1">source silent today</span>' : '<span class="dn1">not live</span>'); }).join('') + Q.map(function (r) { return line(r, 'stand-in'); }).join(''));
    $('li-not').onclick = pick;
  }
  function elsewhere() {
    var L = [['Recession odds', '/recession-odds.html', 'The chance of a US recession within a year, from the yield curve and jobs.'], ['Factory surveys and new orders', '/barometers.html#l=106014074', 'Your Manufacturing Index list: the survey side of the same question.'], ['Booms and busts ahead', '/boom-signs.html', 'Which industries the factory, metal and order figures point to.'], ['Early warnings', '/canaries.html', 'The canaries, graded on how early they turned.'], ['Global cycle', '/global-cycle.html', 'Every country’s phase from more than the OECD’s index.'], ['S&amp;P 500 direction', '/chart.html', 'The tested gauges in the drop box on the chart.']];
    $('li-else').innerHTML = L.map(function (x) { return '<div class="li-pt"><b><a href="' + x[1] + '">' + x[0] + '</a></b><p>' + x[2] + '</p></div>'; }).join('');
  }
  function method() {
    $('li-method').innerHTML = '<ul style="color:var(--tx2);font-size:12.5px;line-height:1.6;padding-left:18px;max-width:1100px">' + ['Rising or falling: the last three months against the three before. An index that is already smooth is compared with its own value three months ago. The rule was set before any result was looked at.',
      '“A fall within a year” means that some close of the next twelve months stood 10% or more under that month’s last close. The marked falls run from the highest close of the year before to the low. A recession is one dated by the US National Bureau of Economic Research.',
      '“In the right order”: take one month that came within a year before a fall and one that did not. How often was the indicator weaker in the first? 50 of 100 is a coin toss.',
      '“Warned, both times” needs 60 or more in 1996-2010 and again since 2011, and no more than 5% of the same line slid to other dates may do as well. “Leaned right” needs 55 in both.',
      'The OECD corrects its indexes every month, often by a lot. So each country is judged on the edition that was out at the time, back to 2001; before that, and for recessions, on today’s figures.',
      'Figures count only from the month they are out: one month late for the OECD, two for most national offices.',
      'The rebuilt US index follows the public method of the Conference Board: monthly changes, each divided by its own usual size known up to then, averaged. Orders are after prices. It is not the Conference Board’s index.',
      'Sources: OECD (composite leading indicators, business confidence), FRED and the agencies behind it, the Federal Reserve Banks of New York, Philadelphia and Dallas, Eurostat and the European Commission, the statistics offices or central banks of Japan, Taiwan, Singapore, Malaysia, Norway, Finland, Peru and Chile. No sold figure is shown.'].map(function (x) { return '<li>' + x + '</li>'; }).join('') + '</ul>';
  }

  /* ---------- frame ---------- */
  function tip(e) {
    var t = $('li-tip'), m = near(e, '[data-tip]');
    if (!m) { t.hidden = true; return; }
    t.innerHTML = m.getAttribute('data-tip'); t.hidden = false;
    var w = t.offsetWidth, h = t.offsetHeight;
    t.style.left = Math.max(6, Math.min(window.innerWidth - w - 6, e.clientX + 14)) + 'px'; t.style.top = (e.clientY + 18 + h > window.innerHeight ? Math.max(6, e.clientY - h - 12) : e.clientY + 18) + 'px';
  }
  function safe(list) { list.forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('leading-indicators', f.name, e); window.__liErr = (window.__liErr || []).concat(f.name + ': ' + e.message); } }); }
  function draw() { safe([now, breadth, clock, map, list, one, us, score, lead, not, elsewhere, method]); }
  function read(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }); }
  function start() {
    Promise.all([read('/data/leading-indicators.json'), read('/data/leading-indicators/h.json')]).then(function (x) {
      S.d = x[0]; S.h = x[1];
      var K = Object.keys(S.d.series).sort(function (a, b) { return label(a) < label(b) ? -1 : 1; }), p = $('li-pick');
      p.innerHTML = K.map(function (k) { return '<option value="' + k + '">' + esc(label(k)) + '</option>'; }).join(''); p.onchange = function () { open(p.value); };
      var h = decodeURIComponent((location.hash || '').slice(1)); if (ser(h)) S.id = h; else if (!ser(S.id)) S.id = K[0];
      p.value = S.id; draw(); document.documentElement.setAttribute('data-li-ready', String((window.__liErr || []).length));
      if (/^s-/.test(h) && $(h)) $(h).scrollIntoView(); else if (ser(h)) $('s-one').scrollIntoView();
    }).catch(function (e) { $('li-status').textContent = 'The figures could not be read just now (' + e.message + '). They are worked out once a day; try again in a minute.'; document.documentElement.setAttribute('data-li-ready', 'none'); });
    document.addEventListener('pointermove', tip); document.addEventListener('pointerdown', tip);
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.d) draw(); }, 200); });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
