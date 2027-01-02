/* jh-world-curves.js 1.1.0 — world-curves.html. Reads data/world-curves.json, data/world-curves/spark.json and, for the line on
   the big chart, data/world-curves/h/<ID>.json (justhodl-world-curves). Every line has a history chart and a change-on-a-year
   view; a missing stretch is left open, and the note under the chart says where one publisher hands over to the next. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var WS = ['1D', '1W', '1M', '3M', '6M', '1Y', '5Y'], CAP = { '1D': 0.12, '1W': 0.25, '1M': 0.5, '3M': 0.8, '6M': 1.2, '1Y': 1.8, '5Y': 3.5 };
  var COLORS = ['#338ced', '#e76624', '#00a888', '#d28e05'], MOST = 4;
  var KIND = { D: 'daily', W: 'weekly', M: 'monthly averages', E: 'month-ends' };
  var TESTS = [['US3M10Y', '10Y − 3M'], ['US2S10S', '10Y − 2Y'], ['USNTFS', 'Near-term forward']];
  var S = { doc: null, spark: null, h: {}, on: [], mode: 'level', range: 'all', group: 'us', form: 'charts', from: '1996', find: '', fund: 'JP', test: 'US3M10Y', sort: null, by: {} };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toFixed(n); }
  function sg(v, n) { return !ok(v) ? '–' : (v > 0 && v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n); }
  function lvl(l, v) { return !ok(v) ? '–' : l && l.unit === '%' ? num(v, 0) + '%' : num(v, Math.abs(v) >= 20 ? 1 : 2); }
  function dlt(l, v) { return !ok(v) ? '–' : l && l.unit === '%' ? sg(v, 0) : sg(v, Math.abs(v) >= 20 ? 1 : 2); }
  function pct(v) { return ok(v) ? sg(v, Math.abs(v) >= 100 ? 0 : 1) + '%' : '–'; }
  function cls(v) { return !ok(v) || Math.abs(v) < 0.005 ? 'mut' : v > 0 ? 'wc-up' : 'wc-dn'; }
  /* two hues around a neutral grey: blue above zero, orange below */
  function heat(v, cap) {
    if (!ok(v)) return 'transparent';
    var a = Math.min(1, Math.abs(v) / cap), m = [35, 38, 46], p = v >= 0 ? [31, 111, 196] : [196, 80, 15];
    return 'rgb(' + m.map(function (x, i) { return Math.round(x + (p[i] - x) * Math.sqrt(a)); }).join(',') + ')';
  }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="wc-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function ms(d) { return Date.parse(d.length === 7 ? d + '-15' : d); }
  function addDays(d, n) { return new Date(Date.parse(d + 'T00:00:00Z') + n * 864e5).toISOString().slice(0, 10); }
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function when(l) { return l.freq === 'D' || l.freq === 'W' ? day(l.date) : mon(l.date); }

  /* ---------- series ---------- */
  /* the change from a year before: the value at most 35 days older than the same day last year */
  function yearBack(p) {
    var out = [], j = 0, short = p.length && p[0][0].length === 7;
    for (var i = 0; i < p.length; i++) {
      var y = p[i][0], want = (+y.slice(0, 4) - 1) + y.slice(4);
      while (j + 1 < p.length && p[j + 1][0] <= want) j++;
      if (p[j][0] <= want && (short ? p[j][0] === want : p[j][0] >= addDays(want.replace('02-29', '02-28'), -35))) out.push([y, p[i][1] - p[j][1]]);
    }
    return out;
  }
  /* an svg path that stays open where the publisher has nothing for a while; more points than pixels are cut to each pixel's
     first, lowest, highest and last */
  function path(p, X, Y, hole) {
    var o = '', last = null, box = null, flush = function () {
      if (!box) return;
      var q = [box.a, box.lo, box.hi, box.z].sort(function (a, b) { return a[2] - b[2]; }), seen = {};
      q.forEach(function (x) { if (!seen[x[2]]) { seen[x[2]] = 1; o += (box.open && x === q[0] ? 'M' : 'L') + x[0].toFixed(1) + ' ' + x[1].toFixed(1); } });
      box = null;
    };
    for (var i = 0; i < p.length; i++) {
      var t = ms(p[i][0]), x = X(t), y = Y(p[i][1]), pt = [x, y, i], open = last === null || t - last > hole * 864e5;
      if (box && (open || Math.floor(x) !== box.px)) flush();
      if (!box) box = { px: Math.floor(x), open: open, a: pt, lo: pt, hi: pt, z: pt };
      else { box.z = pt; if (y > box.lo[1]) box.lo = pt; if (y < box.hi[1]) box.hi = pt; }
      last = t;
    }
    flush();
    return o;
  }
  function hist(id) {
    if (S.h[id]) return Promise.resolve(S.h[id]);
    return get('/data/world-curves/h/' + id + '.json').then(function (h) { S.h[id] = h; return h; });
  }
  function drawn() {
    var q = S.on.filter(function (x) { return S.h[x.id]; }).map(function (x) { var p = S.h[x.id].p; return { id: x.id, c: x.c, l: S.by[x.id], p: S.mode === 'yoy' ? yearBack(p) : p }; }).filter(function (x) { return x.p.length > 1; });
    if (!q.length) return q;
    var last = q.map(function (x) { return x.p[x.p.length - 1][0]; }).sort().pop(), from = S.range === 'all' ? '1900-01-01' : S.range === '1996' ? '1996-01-01' : addDays(last, -365.25 * +S.range);
    q.forEach(function (x) { x.p = x.p.filter(function (y) { return y[0] >= from; }); });
    return q.filter(function (x) { return x.p.length > 1; });
  }
  function ticks(lo, hi, n) {
    var raw = (hi - lo) / n, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = [];
    for (var v = Math.ceil(lo / st) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : v);
    return o;
  }
  function size(svg, h) { var W = Math.max(300, svg.clientWidth || 1000), H = Math.max(90, svg.clientHeight || h); if (svg.setAttribute) svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H); return [W, H]; }
  function years(a, z, W) { var y0 = +a.slice(0, 4), y1 = +z.slice(0, 4), n = Math.max(2, Math.floor(W / 64)), st = [1, 2, 5, 10, 20].filter(function (s) { return (y1 - y0) / s <= n; })[0] || 20, o = []; for (var y = Math.ceil((y0 + 0.2) / st) * st; y <= y1; y += st) o.push(y); return o; }

  function chart() {
    var svg = $('wc-chart'), q = drawn(), wh = size(svg, 380), W = wh[0], H = wh[1], L = 8, R = 58, T = 14, B = 24, g = '';
    $('wc-fx').hidden = true;
    if (!q.length) { svg.innerHTML = '<text x="20" y="40">' + (S.on.length ? 'Reading the history…' : 'Choose a line above') + '</text>'; return; }
    var lo = 1e99, hi = -1e99, a = '9999', z = '0';
    q.forEach(function (x) { x.p.forEach(function (y) { if (y[1] < lo) lo = y[1]; if (y[1] > hi) hi = y[1]; }); if (x.p[0][0] < a) a = x.p[0][0]; if (x.p[x.p.length - 1][0] > z) z = x.p[x.p.length - 1][0]; });
    var pad = (hi - lo) * 0.04 || 0.5; hi += pad; lo -= pad;
    var t0 = ms(a), t1 = ms(z), X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0 || 1); }, Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); }, l0 = q[0].l, one = q.length === 1;
    (S.doc.bands || []).forEach(function (b) { var x0 = Math.max(L, X(ms(b[0] + '-01'))), x1 = Math.min(W - R, X(ms(b[1] + '-28'))); if (x1 > L && x0 < W - R && x1 > x0) g += '<rect class="rec" x="' + x0.toFixed(1) + '" width="' + Math.max(1, x1 - x0).toFixed(1) + '" y="' + T + '" height="' + (H - T - B) + '"/>'; });
    ticks(lo, hi, H > 320 ? 6 : 4).forEach(function (v) { var y = Y(v).toFixed(1); g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/><text x="' + (W - R + 6) + '" y="' + (+y + 4) + '">' + esc((S.mode === 'yoy' ? dlt : lvl)(l0, v)) + '</text>'; });
    years(a, z, W - L - R).forEach(function (y) { var x = X(ms(y + '-01-01')); if (x > L && x < W - R - 20) g += '<line class="g" x1="' + x.toFixed(1) + '" x2="' + x.toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '"/><text x="' + (x + 3).toFixed(1) + '" y="' + (H - 8) + '">' + y + '</text>'; });
    if (lo < 0 && hi > 0) {
      g += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '"/>';
      if (one) g += '<clipPath id="wc-below"><rect x="0" y="' + Y(0).toFixed(1) + '" width="' + W + '" height="' + H + '"/></clipPath>';
    }
    q.forEach(function (x) {
      var d = path(x.p, X, Y, 100);
      if (one && lo < 0 && hi > 0) d.split('M').slice(1).forEach(function (s) { var pts = s.split('L'), e = pts[pts.length - 1].split(' ')[0]; g += '<path clip-path="url(#wc-below)" d="M' + pts[0].split(' ')[0] + ' ' + Y(0).toFixed(1) + 'L' + s + 'L' + e + ' ' + Y(0).toFixed(1) + 'Z" fill="' + COLORS[1] + '" opacity=".45"/>'; });
      g += '<path data-line="' + x.id + '" d="' + d + '" fill="none" stroke="' + COLORS[x.c] + '" stroke-width="' + (one ? 1.7 : 1.6) + '" stroke-linejoin="round"/>';
    });
    svg.innerHTML = g + '<g class="h"></g><rect x="0" y="0" width="' + W + '" height="' + H + '" fill="transparent"/>';
    var f = one ? money(q[0], X, t0, t1, W, L, R) : null;
    hover(svg, q, X, Y, t0, t1, W, H, L, R, T, B, f);
  }
  /* the currency of a carry line, on its own panel with the same dates: never two scales on one chart */
  function money(x, X, t0, t1, W, L, R) {
    var h = S.h[x.id].fx, svg = $('wc-fx');
    if (!h || !h.p.length) return null;
    var p = h.p.filter(function (y) { var t = ms(y[0]); return t >= t0 && t <= t1; });
    if (p.length < 2) return null;
    svg.hidden = false;
    var H = size(svg, 130)[1], T = 22, B = 8, lo = 1e99, hi = -1e99, g = '';
    p.forEach(function (y) { if (y[1] < lo) lo = y[1]; if (y[1] > hi) hi = y[1]; });
    var log = hi / lo > 3, tr = function (v) { return log ? Math.log(v) : v; }, r = tr(hi) - tr(lo) || 1, Y = function (v) { return T + (H - T - B) * (tr(hi) - tr(v)) / r; };
    [lo, log ? Math.exp((tr(lo) + tr(hi)) / 2) : (lo + hi) / 2, hi].forEach(function (v) { var y = Y(v).toFixed(1); g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/><text x="' + (W - R + 6) + '" y="' + (+y + 4) + '">' + price(v) + '</text>'; });
    g += '<path data-fx="1" d="' + path(p, X, Y, 100) + '" fill="none" stroke="#c9ced8" stroke-width="1.4"/><text x="' + (L + 4) + '" y="14">' + esc(h.pair) + (log ? ', even steps are equal percentages' : '') + '</text>';
    svg.innerHTML = g + '<g class="h"></g>';
    return { p: p, Y: Y, svg: svg, pair: h.pair, H: H };
  }
  function price(v) { return v >= 1000 ? Math.round(v).toLocaleString('en-US') : v.toPrecision(4); }
  function at(p, t) { var a = 0, b = p.length - 1; while (a < b) { var m = (a + b + 1) >> 1; if (ms(p[m][0]) <= t) a = m; else b = m - 1; } if (a + 1 < p.length && Math.abs(ms(p[a + 1][0]) - t) < Math.abs(ms(p[a][0]) - t)) a++; return p[a]; }
  function kindOn(id, d) { var k = null; (S.h[id].spans || []).forEach(function (s) { if (d >= s[0] && d <= s[1]) k = s[2]; }); return k; }
  function tip(html, e) {
    var t = $('wc-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function hover(svg, q, X, Y, t0, t1, W, H, L, R, T, B, f) {
    var g = svg.querySelector ? svg.querySelector('g.h') : null, g2 = f && f.svg.querySelector ? f.svg.querySelector('g.h') : null;
    if (!g) return;
    svg.onpointermove = function (e) {
      var box = svg.getBoundingClientRect(), t = t0 + ((e.clientX - box.left) * W / box.width - L) / (W - L - R) * (t1 - t0), rows = [], on = null;
      q.forEach(function (x) { var p = at(x.p, t); if (Math.abs(ms(p[0]) - t) < 60 * 864e5 || q.length === 1) { rows.push([x, p]); if (!on || Math.abs(ms(p[0]) - t) < Math.abs(ms(on) - t)) on = p[0]; } });
      if (!rows.length) return;
      var hx = X(ms(on)).toFixed(1), k = kindOn(rows[0][0].id, rows[0][1][0]);
      g.innerHTML = '<line class="z" x1="' + hx + '" x2="' + hx + '" y1="' + T + '" y2="' + (H - B) + '"/>' + rows.map(function (r) { return '<circle cx="' + X(ms(r[1][0])).toFixed(1) + '" cy="' + Y(r[1][1]).toFixed(1) + '" r="4" fill="' + COLORS[r[0].c] + '" stroke="#0b0c0f" stroke-width="2"/>'; }).join('');
      var h = '<b>' + (k === 'M' || k === 'E' ? mon(on) : day(on)) + '</b>' + (rows.length === 1 && k ? ' <span class="mut">' + KIND[k] + '</span>' : '');
      rows.sort(function (a, b) { return b[1][1] - a[1][1]; }).forEach(function (r) { h += '<br><i style="background:' + COLORS[r[0].c] + '"></i><b>' + (S.mode === 'yoy' ? dlt : lvl)(r[0].l, r[1][1]) + '</b> ' + esc(r[0].l.s); });
      if (f) { var c = at(f.p, ms(on)); h += '<br><i style="background:#c9ced8"></i><b>' + price(c[1]) + '</b> ' + esc(f.pair); if (g2) g2.innerHTML = '<line class="z" x1="' + hx + '" x2="' + hx + '" y1="18" y2="' + (f.H - 6) + '"/><circle cx="' + hx + '" cy="' + f.Y(c[1]).toFixed(1) + '" r="3.5" fill="#c9ced8"/>'; }
      tip(h, e);
    };
    svg.onpointerleave = function () { g.innerHTML = ''; if (g2) g2.innerHTML = ''; tip(null); };
  }

  function options(cur, first) {
    return (first ? '<option value="">' + esc(first) + '</option>' : '') + S.doc.groups.map(function (g) {
      return '<optgroup label="' + esc(g[1]) + '">' + S.doc.lines.filter(function (l) { return l.g === g[0]; }).map(function (l) { return '<option value="' + l.id + '"' + (l.id === cur ? ' selected' : '') + '>' + esc(l.s) + '</option>'; }).join('') + '</optgroup>';
    }).join('');
  }
  function history() {
    chips('wc-mode', [['level', 'Level'], ['yoy', 'Change on a year']], S.mode, mode);
    chips('wc-range', [['all', 'All'], ['1996', 'Since 1996'], ['20', '20Y'], ['10', '10Y'], ['5', '5Y'], ['1', '1Y']], S.range, function (k) { S.range = k; history(); });
    $('wc-pick').innerHTML = options((S.on[0] || {}).id); $('wc-add').innerHTML = options('', S.on.length >= MOST ? 'Four lines at most' : 'Add a line to compare');
    $('wc-pick').onchange = function () { show($('wc-pick').value, true); };
    $('wc-add').onchange = function () { add($('wc-add').value); };
    $('wc-keys').innerHTML = S.on.map(function (x) { var l = S.by[x.id]; return '<button type="button" class="wc-key" data-k="' + x.id + '"' + (S.on.length > 1 ? ' title="Take this line off"' : '') + '><i style="background:' + COLORS[x.c] + '"></i>' + esc(l.s) + ' <b>' + lvl(l, l.v) + '</b><span>' + (S.on.length > 1 ? '×' : '') + '</span></button>'; }).join('');
    $('wc-keys').onclick = function (e) { var t = near(e, '[data-k]'); if (t && S.on.length > 1) { S.on = S.on.filter(function (x) { return x.id !== t.getAttribute('data-k'); }); history(); } };
    tip(null); chart(); note();
  }
  function mode(k) { S.mode = k; history(); all(); }
  function maker(j) { var w = { par: 'US Treasury', fred: 'FRED', buba: 'the Bundesbank', riks: 'Sweden’s Riksbank', bde: 'the Bank of Spain', oecd: 'the OECD', ecb: 'the ECB', boe: 'the Bank of England', mof: 'Japan’s Ministry of Finance', sc: 'Statistics Canada', boc: 'the Bank of Canada', rba: 'the Reserve Bank of Australia', snb: 'the Swiss National Bank', hk: 'the Hong Kong Monetary Authority', sg: 'Singapore’s statistics office', za: 'the South African Reserve Bank', imf: 'the IMF', te: 'Trading Economics', tv: 'TradingView closes' }; return w[String(j.src).split(':')[0]] || j.src; }
  function yieldName(y) { var m = /^([A-Z]{2,3}?)(\d+)Y?(M?)/.exec(y), c = y.slice(0, 2), n = (S.doc.names || {})[c] || c, t = /ON$/.test(y) ? 'overnight' : /I3$|3M$/.test(y) ? '3-month' : m ? m[2] + '-year' : ''; return (n + ' ' + t).trim(); }
  function note() {
    var n = [];
    S.on.forEach(function (x) {
      var l = S.by[x.id], h = S.h[x.id];
      if (!h) return;
      n.push('<b>' + esc(l.n) + '</b>: ' + lvl(l, l.v) + (l.unit === '%' ? '' : ' points') + ' on ' + when(l) + ', ' + (ok(l.moves['1Y']) ? dlt(l, l.moves['1Y']) + ' on a year' : 'no reading a year ago') + '. Lowest ' + lvl(l, l.low[0]) + ' (' + mon(l.low[1]) + '), highest ' + lvl(l, l.high[0]) + ' (' + mon(l.high[1]) + ').');
      if (S.on.length > 1) return;
      n.push('Published ' + h.spans.map(function (s) { return KIND[s[2]] + ' ' + mon(s[0]) + ' to ' + (s === h.spans[h.spans.length - 1] ? 'now' : mon(s[1])); }).join(', ') + '.');
      var by = {}, joins = [];
      (h.joins || []).forEach(function (j) { (by[j.y] = by[j.y] || []).push(j); });
      Object.keys(by).forEach(function (y) { by[y] = by[y].filter(function (j, i) { return !by[y].slice(i + 1).some(function (z) { return z.from <= j.from; }); }); if (by[y].length > 1) joins.push(yieldName(y) + ': ' + by[y].map(function (j, i) { return (i ? 'from ' + mon(j.from) + ' ' : '') + maker(j); }).join(', ')); });
      if (joins.length) n.push('Joined where the publishers agree. ' + esc(joins.join('. ')) + '.');
      if (l.src) n.push('Source: ' + esc(l.src.join(', ')) + '.');
      if (l.fx) n.push('When this gap moved over three months, ' + esc(l.fx.pair) + ' ' + follows(l.fx.follow) + (ok(l.fx.follow) ? ' (' + num(l.fx.follow, 2) + ' over its history' + (ok(l.fx.follow5) ? ', ' + num(l.fx.follow5, 2) + ' in the last five years' : '') + '; 1 = always together)' : '') + '.');
    });
    if ((S.doc.bands || []).length) n.push('Grey bands are US recessions.');
    $('wc-chart-note').innerHTML = n.join('<br>');
    $('wc-hist-sub').textContent = S.mode === 'yoy' ? 'change from a year before, to spot turns' : 'full history of the line you choose';
  }
  function follows(v) { return !ok(v) ? 'has too short a record to say' : v >= 0.4 ? 'usually moved the same way' : v >= 0.2 ? 'often moved the same way' : v > -0.2 ? 'did not follow it' : 'more often moved the other way'; }
  function load() { return Promise.all(S.on.map(function (x) { return hist(x.id).catch(function () { return null; }); })).then(function () { history(); }); }
  function show(id, stay) {
    if (!S.by[id]) return Promise.resolve();
    S.on = [{ id: id, c: 0 }]; mark(); history();
    var el = $('s-hist'); if (!stay && el && el.scrollIntoView) el.scrollIntoView({ behavior: 'smooth', block: 'start' });
    return load();
  }
  function add(id) {
    var l = S.by[id];
    if (!l || S.on.length >= MOST || S.on.some(function (x) { return x.id === id; })) { history(); return Promise.resolve(); }
    if (S.on.length && (S.by[S.on[0].id].unit === '%') !== (l.unit === '%')) S.on = [];               // percent of countries and points never share a scale
    var used = S.on.map(function (x) { return x.c; }), c = [0, 1, 2, 3].filter(function (k) { return used.indexOf(k) < 0; })[0];
    S.on.push({ id: id, c: c }); mark(); history();
    return load();
  }
  function mark() { ['wc-tiles', 'wc-all'].forEach(function (i) { var el = $(i); if (el && el.querySelectorAll) [].forEach.call(el.querySelectorAll('.wc-card'), function (c) { c.classList.toggle('on', S.on.some(function (x) { return x.id === c.getAttribute('data-l'); })); }); }); }

  /* ---------- small charts ---------- */
  function mini(id, from, W, H, axis) {
    var p = S.spark.s[id] || [], l = S.by[id];
    if (S.mode === 'yoy') p = yearBack(p);
    if (from !== 'all') p = p.filter(function (x) { return x[0] >= from; });
    if (p.length < 2) return '<svg viewBox="0 0 ' + W + ' ' + H + '"><text x="4" y="' + (H / 2) + '">no history in this view</text></svg>';
    var a = from === 'all' ? p[0][0] : from + '-01', z = S.doc.as_of.slice(0, 7), lo = 0, hi = 0, t0 = ms(a.slice(0, 7)), t1 = ms(z), B = axis ? 12 : 2;
    p.forEach(function (x) { if (x[1] < lo) lo = x[1]; if (x[1] > hi) hi = x[1]; });
    if (hi === lo) hi = lo + 1;
    var X = function (t) { return 1 + (W - 4) * (t - t0) / (t1 - t0 || 1); }, Y = function (v) { return 2 + (H - 2 - B) * (hi - v) / (hi - lo); }, d = path(p, X, Y, 100), y0 = Y(0).toFixed(1), e = p[p.length - 1], g = '';
    if (lo < 0) d.split('M').slice(1).forEach(function (s) { var q = s.split('L'); g += '<path clip-path="url(#b' + id + axis + ')" d="M' + q[0].split(' ')[0] + ' ' + y0 + 'L' + s + 'L' + q[q.length - 1].split(' ')[0] + ' ' + y0 + 'Z" fill="' + COLORS[1] + '" opacity=".5"/>'; });
    return '<svg viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="none" aria-hidden="true">' + (lo < 0 ? '<clipPath id="b' + id + axis + '"><rect x="0" y="' + y0 + '" width="' + W + '" height="' + H + '"/></clipPath>' : '') + '<line x1="0" x2="' + W + '" y1="' + y0 + '" y2="' + y0 + '" stroke="#5d6472" stroke-width="1"/>' + g +
      '<path data-mini="' + id + '" d="' + d + '" fill="none" stroke="' + COLORS[0] + '" stroke-width="1.3" vector-effect="non-scaling-stroke"/><circle cx="' + X(ms(e[0])).toFixed(1) + '" cy="' + Y(e[1]).toFixed(1) + '" r="2.4" fill="#fff"/></svg>' + (l && axis ? '' : '');
  }
  function card(id, from) {
    var l = S.by[id], y = l.moves['1Y'];
    return '<button type="button" data-jh-chrome="1" class="wc-card' + (S.on.some(function (x) { return x.id === id; }) ? ' on' : '') + '" data-l="' + id + '" title="' + esc(l.n) + '"><h4>' + esc(l.s) + '</h4><div class="v"><b class="' + (l.neg ? 'wc-neg' : '') + '">' + lvl(l, l.v) + '</b><span>year <span class="' + cls(y) + '">' + dlt(l, y) + '</span></span></div>' + mini(id, from, 230, 56, 0) +
      '<div class="f">' + esc(l.state) + ' · since ' + l.from.slice(0, 4) + (l.stale ? ' · last ' + mon(l.date) : '') + '</div></button>';
  }
  function tiles() {
    $('wc-tiles').innerHTML = S.doc.lead.map(function (k) { return card(k, '1996'); }).join('');
    $('wc-tiles').onclick = pick;
  }
  function pick(e) { var t = near(e, '[data-l]'); if (t) show(t.getAttribute('data-l')); }

  /* ---------- every line ---------- */
  function listed() {
    var f = S.find.trim().toLowerCase();
    return S.doc.lines.filter(function (l) { return f ? (l.n + ' ' + l.s + ' ' + l.id).toLowerCase().replace(/ − /g, '-').indexOf(f.replace(/\s*[-−]\s*/g, '-')) >= 0 || f.split(/[\s-]+/).every(function (w) { return (l.n + ' ' + l.s).toLowerCase().indexOf(w) >= 0; }) : S.group === 'all' || l.g === S.group; });
  }
  function all() {
    var n = {}; S.doc.lines.forEach(function (l) { n[l.g] = (n[l.g] || 0) + 1; });
    chips('wc-group', S.doc.groups.map(function (g) { return [g[0], g[1] + ' ' + (n[g[0]] || 0)]; }).concat([['all', 'All ' + S.doc.lines.length]]), S.find ? '' : S.group, function (k) { S.group = k; S.find = ''; $('wc-find').value = ''; all(); });
    chips('wc-form', [['charts', 'Charts'], ['table', 'Table']], S.form, function (k) { S.form = k; all(); });
    chips('wc-mode2', [['level', 'Level'], ['yoy', 'Change on a year']], S.mode, mode);
    chips('wc-from', [['1996', '1996'], ['all', 'The start'], ['2016', '2016']], S.from, function (k) { S.from = k; all(); });
    var q = listed(), out = $('wc-all');
    $('wc-all-sub').textContent = S.form === 'table' ? 'the S&P 500 first; tap a row to draw it' : 'orange = below zero; tap one to open it';
    if (S.form === 'table') board(q);
    else out.innerHTML = q.length ? S.doc.groups.map(function (g) { var x = q.filter(function (l) { return l.g === g[0]; }); return x.length ? ((S.group === 'all' || S.find) ? '<h3 class="wc-h3">' + esc(g[1]) + '</h3>' : '') + '<div class="wc-cards">' + x.map(function (l) { return card(l.id, S.from); }).join('') + '</div>' : ''; }).join('') : '<p class="wc-note">No line has that name.</p>';
    out.onclick = function (e) { var s = near(e, 'th[data-sort]'); if (s) { var k = s.getAttribute('data-sort'); S.sort = S.sort && S.sort[0] === k ? [k, -S.sort[1]] : [k, -1]; board(listed()); } else pick(e); };
  }
  function board(q) {
    var get = { v: function (l) { return l.v; }, rank: function (l) { return l.rank; } }, sp = S.doc.spx, head = function (k, t) { return '<th data-sort="' + k + '"' + (S.sort && S.sort[0] === k ? ' class="on"' : '') + '>' + t + '</th>'; };
    WS.forEach(function (w) { get[w] = function (l) { return l.moves[w]; }; });
    if (S.sort) q = q.slice().sort(function (a, b) { var x = get[S.sort[0]](a), y = get[S.sort[0]](b); return !ok(x) && !ok(y) ? 0 : !ok(x) ? 1 : !ok(y) ? -1 : (x - y) * S.sort[1]; });
    var g = null, rows = q.map(function (l) {
      var top = !S.sort && l.g !== g ? '<tr class="grp"><th colspan="13">' + esc((S.doc.groups.filter(function (x) { return x[0] === l.g; })[0] || [])[1]) + '</th></tr>' : ''; g = l.g;
      return top + '<tr data-l="' + l.id + '"><th class="n" title="' + esc(l.n) + '">' + esc(l.s) + '</th><td class="' + (l.neg ? 'wc-neg' : '') + '">' + lvl(l, l.v) + '</td>' + WS.map(function (w) { var v = l.moves[w]; return '<td class="c" style="background:' + heat(v, CAP[w] * (l.unit === '%' ? 20 : 1)) + '">' + dlt(l, v) + '</td>'; }).join('') + '<td>' + (ok(l.rank) ? l.rank : '–') + '</td><td class="l">' + esc(l.state) + '</td><td>' + l.from.slice(0, 4) + '</td><td>' + when(l) + '</td></tr>';
    }).join('');
    $('wc-all').innerHTML = '<div class="wc-scroll"><table class="wc-t"><thead><tr><th class="n">Line</th>' + head('v', 'Now') + WS.map(function (w) { return head(w, w); }).join('') + head('rank', 'Place in its history') + '<th class="l">State</th><th>Since</th><th>As of</th></tr></thead><tbody>' +
      (sp ? '<tr class="bench"><th class="n">S&amp;P 500</th><td>' + Math.round(sp.v).toLocaleString('en-US') + '</td>' + WS.map(function (w) { return '<td class="c" style="background:' + heat(sp.moves[w], CAP[w] * 12) + '">' + pct(sp.moves[w]) + '</td>'; }).join('') + '<td>–</td><td class="l">for comparison, in percent</td><td>–</td><td>' + day(sp.date) + '</td></tr>' : '') + rows + '</tbody></table></div><p class="wc-note">Changes are in percentage points; blue = higher, orange = lower. Place in its history: 0 = the lowest ever, 100 = the highest. Where a line was only published monthly a while ago, the change is measured from that month’s average.</p>';
  }

  /* ---------- the years ---------- */
  function yearsTable() {
    var ids = S.doc.lines.filter(function (l) { return l.kind === 'slope3m'; }), y0 = 1996, y1 = +S.doc.as_of.slice(0, 4), ys = [], q;
    for (var y = y0; y <= y1; y++) ys.push(y);
    q = ids.map(function (l) { var b = {}; (S.spark.s[l.id] || []).forEach(function (x) { (b[x[0].slice(0, 4)] = b[x[0].slice(0, 4)] || []).push(x[1]); }); return [l, b]; });
    q.sort(function (a, b) { return a[0].id === 'US3M10Y' ? -1 : b[0].id === 'US3M10Y' ? 1 : a[0].v - b[0].v; });
    $('wc-years').innerHTML = '<table class="wc-t wc-years"><thead><tr><th class="n">Country</th>' + ys.map(function (y) { return '<th>’' + String(y).slice(2) + '</th>'; }).join('') + '</tr></thead><tbody>' + q.map(function (r) {
      return '<tr><th class="n">' + esc((S.doc.names || {})[r[0].cc] || r[0].s.replace(/ 10Y.*/, '')) + '</th>' + ys.map(function (y) { var b = r[1][y]; if (!b) return '<td></td>'; var v = b.reduce(function (a, c) { return a + c; }, 0) / b.length; return '<td data-i="' + r[0].id + '" data-t="' + esc(y + '|' + v.toFixed(2) + '|' + b.length + '|' + b.filter(function (c) { return c < 0; }).length) + '" style="background:' + heat(v, 3) + '" aria-label="' + y + ' ' + v.toFixed(1) + '"></td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table>';
    var el = $('wc-years');
    el.onpointermove = function (e) { var t = near(e, 'td[data-i]'); if (!t) { tip(null); return; } var a = t.getAttribute('data-t').split('|'), l = S.by[t.getAttribute('data-i')]; tip('<b>' + esc(l.s) + ', ' + a[0] + '</b><br>average ' + num(+a[1], 2) + ' points<br>' + (+a[3] ? 'upside down in ' + a[3] + ' of ' + a[2] + ' months' : 'never upside down'), e); };
    el.onpointerleave = function () { tip(null); };
    el.onclick = function (e) { var t = near(e, 'td[data-i]'); if (t) { tip(null); show(t.getAttribute('data-i')); } };
    var w = S.by.WINV;
    $('wc-years-note').textContent = 'The US first, then the flattest curve today. An empty square means no 10-year yield was published for that country yet.' + (w ? ' Right now ' + w.state + ' are upside down; the most ever was ' + Math.round(w.high[0]) + '% in ' + mon(w.high[1]) + '.' : '');
  }

  /* ---------- carry ---------- */
  function carry() {
    var who = [['JP', 'Yen'], ['CH', 'Swiss franc'], ['EA', 'Euro'], ['US', 'US dollar'], ['all', 'All pairs']], q = S.doc.carry.filter(function (r) { return S.fund === 'all' || r.b === S.fund; });
    chips('wc-fund', who, S.fund, function (k) { S.fund = k; carry(); });
    var cell = function (g) { return g ? '<td class="c" data-l="' + g[0] + '" style="background:' + heat(g[1], 5) + '" title="year ' + esc(dlt(null, g[2])) + '">' + lvl(null, g[1]) + '</td>' : '<td class="mut">–</td>'; };
    $('wc-carry').innerHTML = '<table class="wc-t"><thead><tr><th class="n">' + (S.fund === 'all' ? 'Hold, against' : 'Hold') + '</th><th>Overnight gap</th><th>2-year gap</th><th>10-year gap</th><th>Currency, 3M</th><th>Currency, 1Y</th><th>Paid over the last year</th><th>Average year</th><th>Years that paid</th><th>Worst year</th></tr></thead><tbody>' + q.map(function (r) {
      var p = r.paid, id = (r.gaps.on || r.gaps.y2 || r.gaps.y10)[0];
      return '<tr data-l="' + id + '"><th class="n">' + esc(S.fund === 'all' ? r.n : r.n.split(' against ')[0]) + '</th>' + cell(r.gaps.on) + cell(r.gaps.y2) + cell(r.gaps.y10) + '<td class="' + cls(r.m3) + '">' + pct(r.m3) + '</td><td class="' + cls(r.y1) + '">' + pct(r.y1) + '</td>' + (p ? '<td class="c" style="background:' + heat(p.now, 20) + '">' + pct(p.now) + '</td><td>' + pct(p.mean) + '</td><td>' + p.won + '%</td><td>' + pct(p.worst[0]) + ' <span class="mut">' + mon(p.worst[1]) + '</span></td>' : '<td class="mut">–</td><td class="mut">–</td><td class="mut">–</td><td class="mut">–</td>') + '</tr>';
    }).join('') + '</tbody></table>';
    $('wc-carry').onclick = pick;
    $('wc-carry-note').textContent = 'Paid = the average overnight gap of the twelve months (worth what the currency is at the end) plus the currency’s own move, before costs. Average year, years that paid and worst year look at every twelve-month stretch' + (q.some(function (r) { return r.paid; }) ? ' since ' + mon(q.filter(function (r) { return r.paid; }).map(function (r) { return r.paid.from; }).sort()[0]) + ' at the earliest' : '') + '. Tap a gap to see its history with the currency under it.';
  }

  /* ---------- whole curves ---------- */
  function shapes() {
    var T = function (y) { return Math.log(1 + y) / Math.log(31); }, W = 210, H = 96;
    $('wc-shapes').innerHTML = S.doc.curves.map(function (c) {
      var pts = c.now.concat(c.ago), lo = Math.min.apply(null, pts.map(function (x) { return x[1]; })), hi = Math.max.apply(null, pts.map(function (x) { return x[1]; })), r = hi - lo || 1;
      var X = function (y) { return 6 + (W - 40) * T(y); }, Y = function (v) { return 8 + (H - 28) * (hi - v) / r; }, d = function (p) { return p.map(function (x, i) { return (i ? 'L' : 'M') + X(x[0]).toFixed(1) + ' ' + Y(x[1]).toFixed(1); }).join(''); }, end = c.now[c.now.length - 1], one = c.now[0];
      return '<div class="wc-card" data-c="' + c.cc + '"><h4>' + esc(c.n) + '</h4><div class="v"><span>' + ten(one[0]) + ' <b style="font-size:13px">' + num(one[1], 2) + '%</b></span><span>' + ten(end[0]) + ' <b style="font-size:13px">' + num(end[1], 2) + '%</b></span></div><svg viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(c.n) + ' yield curve">' +
        [2, 10, 30].map(function (y) { return '<line x1="' + X(y).toFixed(1) + '" x2="' + X(y).toFixed(1) + '" y1="4" y2="' + (H - 16) + '" stroke="#1f232c"/><text x="' + X(y).toFixed(1) + '" y="' + (H - 4) + '" text-anchor="middle">' + y + 'Y</text>'; }).join('') +
        '<text x="' + (W - 30) + '" y="13">' + num(hi, 1) + '</text><text x="' + (W - 30) + '" y="' + (H - 20) + '">' + num(lo, 1) + '</text>' + (c.ago.length ? '<path d="' + d(c.ago) + '" fill="none" stroke="#79808f" stroke-width="1.5"/>' : '') + '<path data-shape="' + c.cc + '" d="' + d(c.now) + '" fill="none" stroke="' + COLORS[0] + '" stroke-width="2"/>' + c.now.map(function (x) { return '<circle cx="' + X(x[0]).toFixed(1) + '" cy="' + Y(x[1]).toFixed(1) + '" r="2.3" fill="' + COLORS[0] + '"/>'; }).join('') + '</svg><div class="f">' + (c.ago.length ? 'blue today, grey a year ago' : 'today; none kept a year ago') + '</div></div>';
    }).join('');
    var el = $('wc-shapes');
    el.onpointermove = function (e) { var t = near(e, '[data-c]'); if (!t) { tip(null); return; } var c = S.doc.curves.filter(function (x) { return x.cc === t.getAttribute('data-c'); })[0], ago = {}; c.ago.forEach(function (x) { ago[x[0]] = x[1]; }); tip('<b>' + esc(c.n) + '</b>' + c.now.map(function (x) { return '<br>' + ten(x[0]) + ' <b>' + num(x[1], 2) + '%</b>' + (ok(ago[x[0]]) ? ' <span class="mut">year ' + sg(x[1] - ago[x[0]], 2) + '</span>' : ''); }).join('') + '<br><span class="mut">' + esc(c.src.join(', ')) + '</span>', e); };
    el.onpointerleave = function () { tip(null); };
  }
  /* every maturity of the countries whose yields this engine keeps itself: a row opens that yield on the full chart */
  function yieldRows() {
    var q = S.doc.yields || [], how = { auction: function (r) { return r.old ? r.old + ' Treasury auctions, then daily' : 'daily'; }, avg: function () { return 'monthly averages, then daily'; }, day: function () { return 'daily'; } };
    $('wc-yields').innerHTML = q.map(function (c) {
      return '<h3 class="wc-h3">' + esc(c.n) + ', every maturity</h3><div class="wc-scroll"><table class="wc-t"><thead><tr><th class="n">Maturity</th><th>Now</th><th>As of</th><th>About a year ago</th><th>Change</th><th>Lowest</th><th>Highest</th><th>Since</th><th class="l">Readings</th></tr></thead><tbody>' + c.rows.map(function (r) {
        return '<tr data-y="' + esc(r.id) + '"><th class="n"><a href="/chart.html?s=lib%3Aworldcurves%2F' + esc(r.id) + '">' + r.t + '-year</a></th><td>' + num(r.v, 2) + '%</td><td>' + day(r.date) + '</td><td>' + (r.ago ? num(r.ago[1], 2) + '% (' + mon(r.ago[0]) + ')' : '–') + '</td><td class="' + cls(r.ago ? r.v - r.ago[1] : null) + '">' + (r.ago ? sg(r.v - r.ago[1], 2) : '–') +
          '</td><td>' + num(r.low[1], 2) + '% (' + mon(r.low[0]) + ')</td><td>' + num(r.high[1], 2) + '% (' + mon(r.high[0]) + ')</td><td>' + r.from.slice(0, 4) + '</td><td class="l">' + how[r.kind](r) + '</td></tr>';
      }).join('') + '</tbody></table></div>';
    }).join('') + (q.length ? '<p class="wc-note">Tap a maturity to open its history on the full chart.' + (q.some(function (c) { return c.cc === 'TW'; }) ? ' Taiwan: the average yield winners got at each auction (central bank), the 10-year as the central bank’s monthly average of the traded market, and the market’s daily close since December 2026.' : '') + '</p>' : '');
  }
  function ten(y) { return y < 1 ? Math.round(y * 12) + 'M' : y + 'Y'; }

  /* ---------- the record ---------- */
  function tests() {
    var L = TESTS.filter(function (t) { return (S.doc.tests[t[0]] || []).length; });
    chips('wc-test', L, S.test, function (k) { S.test = k; tests(); });
    var q = S.doc.tests[S.test] || [], done = q.filter(function (x) { return !x.open; }), hit = done.filter(function (x) { return x.recession; }), lead = hit.map(function (x) { return x.lead; }).sort(function (a, b) { return a - b; }), s12 = q.filter(function (x) { return ok(x.spx12); }), up = s12.filter(function (x) { return x.spx12 > 0; }).length;
    $('wc-tests').innerHTML = '<table class="wc-t"><thead><tr><th class="n">Turned upside down</th><th>Lowest point</th><th>Back above zero</th><th>Recession began</th><th>Months later</th><th>S&amp;P 500, next 12 months</th></tr></thead><tbody>' + q.map(function (x) { return '<tr data-l="' + S.test + '"><th class="n">' + mon(x.start) + '</th><td class="wc-neg">' + num(x.low, 2) + '</td><td>' + (x.end ? mon(x.end) : 'not yet') + '</td><td>' + (x.recession ? mon(x.recession) : x.open ? 'too early to say' : 'none within 30 months') + '</td><td>' + (x.lead == null ? '–' : x.lead) + '</td><td class="' + cls(x.spx12) + '">' + pct(x.spx12) + '</td></tr>'; }).reverse().join('') + '</tbody></table>';
    $('wc-tests').onclick = pick;
    $('wc-tests-note').textContent = done.length ? 'A recession began within 30 months after ' + hit.length + ' of ' + done.length + ' turns' + (lead.length ? ', ' + lead[0] + ' to ' + lead[lead.length - 1] + ' months later' : '') + '. The S&P 500 was higher a year after ' + up + ' of ' + s12.length + ' of them, so the curve is an early warning of recessions, not a sell signal. A turn counts when the month’s average goes below zero after at least six months above it.' : '';
  }

  function method() {
    var d = S.doc, li = function (x) { return '<li>' + x + '</li>'; }, h = '<ul>', late = d.late || [];
    h += li('<b>' + d.count.lines + ' lines, ' + d.count.countries + ' countries.</b> ' + d.count.since96 + ' of them reach back to 1996 or earlier. Yields are the publishers’ own numbers, and a line is one minus the other on the same day, or in the same month where only a monthly average is published.');
    h += li('<b>Joined histories.</b> Where one publisher does not reach back far enough, an older official series is put before it only if the two agree on the months both have: 0.25 points on average for yields up to 6%, the same share of the yield above that. The note under the big chart names every publisher and the month it takes over.');
    h += li('<b>Nothing is filled in.</b> A day or month one side lacks is left open. The US Treasury sold no 30-year bond from February 2002 to February 2006, so those lines have a hole there. Yields that were plainly mistyped are left out and listed below.');
    h += li('Europe against Germany uses benchmark government bonds. Germany’s and the UK’s own curves use the zero-coupon curves of the Bundesbank and the Bank of England, so all maturities come from one curve; the UK’s longest is 25 years because that reaches back furthest.');
    h += li('Each country’s 10-year minus 3-month uses the OECD’s 3-month rate, which is a bank rate or a Treasury bill rate depending on the country. US 3-month bills before 1981 are turned from a discount rate into a yield the way the New York Fed does it.');
    h += li('The near-term forward spread is the 3-month rate the curve prices for 18 months from now, minus today’s, read off straight lines between the 1-year and 2-year yields. The Fed’s own version uses a fitted curve and can differ by a few hundredths.');
    if (late.length) h += li('<b>Begin after 1996</b>, because no free official yield is older: ' + late.map(function (x) { var l = S.by[x[0]]; return esc(l ? l.s : x[1]) + ' (' + mon(x[2]) + ')'; }).join(', ') + '.');
    h += li('Left out: South Korea, Poland, Mexico and India 10-year minus 3-year, and Greece at 3 years, because the only free 3-year histories disagree with the market or have holes; Turkey and Indonesia at 10 years, because no free history was found. Their overnight gaps are here.');
    h += li('Taiwan: the Taipei Exchange draws its own daily curve since 2006, but its terms do not allow automatic downloads without its consent, so the central bank’s open data is used instead. Taiwan’s 10-year minus 2-year starts when a month of daily closes is in.');
    h += '</ul>';
    var n = (d.build_notes || []).filter(function (x) { return /misprint/.test(x); }), m = Object.keys(d.notes || {});
    if (n.length) h += '<p class="wc-note">Left out as misprints: ' + n.map(function (x) { return esc(x.replace(/^\w+: /, '').replace(/^\w+:\S+ of /, '').replace(', a misprint, left out', '')) + ' (' + esc(yieldName(x.split(':')[0])) + ')'; }).join('; ') + '.</p>';
    if (m.length) h += '<p class="wc-note">Today: ' + m.map(function (k) { return esc(k.replace(/_/g, ' ') + ' ' + d.notes[k]); }).join('; ') + '.</p>';
    h += '<p class="wc-note">Sources: ' + d.sources.map(function (s) { return '<a href="' + esc(s[1]) + '" target="_blank" rel="noopener">' + esc(s[0]) + '</a>'; }).join(' · ') + '</p>';
    $('wc-method').innerHTML = h;
  }

  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); }); }
  function asked() { var q = (location.hash || '') + '&' + (location.search || '').replace('?', ''), a = /[#&?]l=([A-Z0-9]+)/.exec(q), g = /[#&?]g=([a-z]+)/.exec(q); return [a && a[1], g && g[1]]; }
  function start() {
    Promise.all([get('/data/world-curves.json'), get('/data/world-curves/spark.json')]).then(function (a) {
      S.doc = a[0]; S.spark = a[1];
      var d = S.doc, w = asked();
      d.lines.forEach(function (l) { S.by[l.id] = l; });
      if (w[1] && d.groups.some(function (g) { return g[0] === w[1]; })) S.group = w[1]; else if (w[0] && S.by[w[0]]) S.group = S.by[w[0]].g;
      $('wc-status').textContent = d.count.lines + ' lines, ' + d.count.countries + ' countries · newest ' + day(d.as_of) + ' · updated daily · version ' + d.version;
      $('wc-read').innerHTML = d.read.map(function (x) { return '<p>' + esc(x) + '</p>'; }).join('');
      tiles(); all(); yearsTable(); carry(); shapes(); yieldRows(); tests(); method();
      $('wc-find').oninput = function () { S.find = $('wc-find').value; all(); };
      return show(w[0] && S.by[w[0]] ? w[0] : w[1] === 'bund' ? 'BTPBUND' : w[1] === 'carry' ? 'CUSJP10' : w[1] === 'world' ? 'WINV' : w[1] === 'cross' ? 'ITFR10' : w[1] === 'home' ? 'DE2S10S' : 'US2S10S', true).then(function () {
        var el = $(w[0] ? 's-hist' : 's-all'); if ((w[0] || w[1]) && el && el.scrollIntoView) el.scrollIntoView({ block: 'start' });
        var sec = /^#(s-[a-z]+)$/.exec(location.hash || ''); if (sec && $(sec[1]) && $(sec[1]).scrollIntoView) $(sec[1]).scrollIntoView({ block: 'start' });     // the page was empty when the browser looked for it
        document.documentElement.setAttribute('data-wc-ready', '1');
      });
    }).catch(function (e) { $('wc-status').textContent = 'The document could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.doc) chart(); }, 150); });
    window.addEventListener('hashchange', function () { var w = asked(); if (S.doc && w[0]) show(w[0]); });
  }
  window.JHWorldCurves = { state: function () { return S; }, show: show, add: add, drawn: drawn, yearBack: yearBack, path: path, setMode: mode, setGroup: function (g) { S.group = g; S.find = ''; all(); }, setForm: function (f) { S.form = f; all(); }, find: function (x) { S.find = x; all(); } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
