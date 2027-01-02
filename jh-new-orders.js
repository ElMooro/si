/* jh-new-orders.js 1.0.0 — new-orders.html. Reads data/new-orders.json (scripts/new_orders/run.py, every day), data/new-orders/history.json (every
   figure back to its first month) and industries.json (US industries: orders, unfinished orders, shipments, stocks of goods).
   Khalid, 2026-12-31: "The next engine and page i want you to build is New orders. My tradingview has a list of New orders tickers that you can add
   to my engine and page . Make sure the page has an icon in go".
   jh-reskin-skip: blue for growing and orange for shrinking were chosen for colour-blind readers and lose that when remapped. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BASE = '/data/new-orders', C1 = '#4da3ff', C2 = '#e76624', C3 = '#34c7a5', GREY = '#8a91a0';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var PH = { up_fast: 'Growing, faster', up_slow: 'Growing, slower', down_less: 'Shrinking, less', down_fast: 'Shrinking, more' };
  var SV = { up_fast: 'Strong, rising', up_slow: 'Strong, easing', down_less: 'Weak, improving', down_fast: 'Weak, worsening' };
  var S = { doc: null, hist: null, ind: null, id: 'us:DGORDER', view: null, vs: 'sp', span: '1996-01', one: 'AMDM', iv: 'year', isort: 'yoy', list: '*', form: 'level', ahead: false };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function sg(v, n) { if (!ok(v)) return '–'; var a = Math.abs(v).toFixed(n == null ? 1 : n); return (+a === 0 ? '' : v < 0 ? '−' : '+') + a; }
  function pct(v, n) { return ok(v) ? sg(v, n) + '%' : '–'; }
  function pc(v, n) { return '<span class="' + (!ok(v) || Math.abs(v) < .05 ? 'mut' : v > 0 ? 'up' : 'dn') + '">' + pct(v, n) + '</span>'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function when(d) { var t = new Date(d); return isNaN(t) ? '–' : MON[t.getMonth()] + ' ' + t.getDate() + ', ' + t.getFullYear() + ', ' + t.toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit' }); }
  function link(t) { return '<a href="/chart.html?s=' + encodeURIComponent(t) + '">' + esc(t) + '</a>'; }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function fig(v, u) {
    if (!ok(v)) return '–';
    if (u === '$m' || u === 'C$m') { var a = Math.abs(v), c = u === '$m' ? '$' : 'C$'; return (v < 0 ? '−' : '') + c + (a >= 1e6 ? (a / 1e6).toFixed(2) + ' trillion' : a >= 1e5 ? Math.round(a / 1e3) + ' billion' : a >= 1e3 ? (a / 1e3).toFixed(1) + ' billion' : Math.round(a) + ' million'); }
    if (u === 'Ybn') return '¥' + (v >= 1000 ? (v / 1000).toFixed(2) + ' trillion' : Math.round(v) + ' billion');
    if (u === 'mo') return v.toFixed(1) + ' months';
    if (u === 'ix') return v.toFixed(1);
    if (u === '%') return pct(v);
    return sg(v, Math.abs(v) < .95 && v !== 0 ? 2 : 1);
  }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="no-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function keys(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="no-key"><i style="background:' + x[1] + '"></i>' + esc(x[0]) + '</span>'; }).join(''); }
  function tip(html, e) {
    var t = $('no-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function mix(a, b, t) { return 'rgb(' + a.map(function (v, k) { return Math.round(v + (b[k] - v) * t); }).join(',') + ')'; }
  function heat(v, top) { if (!ok(v)) return 'transparent'; var d = Math.max(-1, Math.min(1, v / top)); return mix([22, 25, 31], d > 0 ? [31, 106, 188] : [184, 74, 14], Math.pow(Math.abs(d), .9)); }
  function hc(v, top, txt) { return '<td class="h"><i style="background:' + heat(v, top) + (ok(v) ? ';color:#fff' : '') + '">' + (ok(v) ? txt || pct(v, Math.abs(v) >= 99.5 ? 0 : 1) : '·') + '</i></td>'; }
  function tag(ph, survey) { return ph ? '<span class="no-tag ' + ph + '">' + (survey ? SV : PH)[ph] + '</span>' : '<span class="mut">–</span>'; }
  function meter(p) { return ok(p) ? '<span class="no-meter" role="img" aria-label="' + p + ' of 100"><i style="left:' + (p * .8).toFixed(0) + 'px"></i></span> ' + p : '<span class="mut">–</span>'; }
  function spark(v, cls) {
    v = v || []; var a = v.filter(ok); if (a.length < 3) return '';
    var lo = Math.min.apply(null, a.concat(0)), hi = Math.max.apply(null, a.concat(0)), w = 96, h = 24, X = function (k) { return 1 + k / (v.length - 1) * (w - 2); }, Y = function (y) { return 2 + (hi - y) / ((hi - lo) || 1) * (h - 4); }, p = '', up = false;
    v.forEach(function (y, k) { if (!ok(y)) { up = false; return; } p += (up ? 'L' : 'M') + X(k).toFixed(1) + ' ' + Y(y).toFixed(1); up = true; });
    return '<svg class="' + (cls || 'no-spark') + '" viewBox="0 0 ' + w + ' ' + h + '" preserveAspectRatio="none" aria-hidden="true"><line x1="0" x2="' + w + '" y1="' + Y(0) + '" y2="' + Y(0) + '" stroke="#3a404d"/><path d="' + p + '" fill="none" stroke="' + C1 + '" stroke-width="1.6" vector-effect="non-scaling-stroke"/></svg>';
  }

  /* ---------- months ---------- */
  function no(m) { return +m.slice(0, 4) * 12 + (+m.slice(5, 7)) - 1; }
  function mo(k) { return Math.floor(k / 12) + '-' + ('0' + (k % 12 + 1)).slice(-2); }
  function raw(id) { var h = S.hist && S.hist.s[id]; return h ? { from: no(h[0]), v: h[1] } : null; }
  function at(x, k) { return x && k >= x.from && k < x.from + x.v.length ? x.v[k - x.from] : null; }
  function quarterly(x) { var n = 0, a = x.v.slice(-24); a.forEach(function (y) { if (ok(y)) n++; }); return n <= 9; }
  function year(x, amount) {
    /* an amount: the last three months on the same three a year earlier; a survey: points on a year earlier, three-month average */
    var q = quarterly(x), m3 = x.v.map(function (y, k) { if (!ok(y)) return null; if (q) return y; var a = [y, x.v[k - 1], x.v[k - 2]].filter(ok); return a.length > 1 ? a.reduce(function (s, z) { return s + z; }, 0) / a.length : null; });
    return { from: x.from, v: m3.map(function (y, k) { var b = m3[k - 12]; return ok(y) && ok(b) ? (amount ? (b > 0 ? 100 * (y / b - 1) : null) : y - b) : null; }) };
  }
  function meta(id) {
    var d = S.doc, g = d.gauges.filter(function (x) { return x.id === id; })[0];
    if (g) return { id: id, n: g.n, w: g.w, kd: g.kd, u: g.u, x: g };
    var own = { 'calc:real': ['US factory orders after prices', 'All factories, producer prices of 1992', '$m'], 'calc:real_durable': ['US durable goods orders after prices', 'Each kind of goods at its own 2017 prices', '$m'], 'calc:months': ['US durable goods, months of work in hand', 'Unfinished orders against a month of shipments', 'mo'], 'calc:btb': ['US durable goods, orders against shipments', 'Over 1 = more is ordered than shipped, three-month average', 'x'] }[id];
    if (own) return { id: id, n: own[0], w: own[1], kd: 'amt', u: own[2] };
    var t = d.tickers.filter(function (x) { return x.id === id; })[0], c = d.countries.filter(function (x) { return x.id === id; })[0];
    if (t) return { id: id, n: t.n, w: t.note, kd: t.kd === 'mom' ? 'amt' : t.kd, u: t.u, x: t };
    if (c) return { id: id, n: c.n + (c.kd === 'amt' ? ' factory orders' : c.kd === 'idx' ? ' new orders' : ' factory order books'), w: c.kd === 'lvl' ? 'Factory survey: order books called full less thin' : '', kd: c.kd, u: c.u, x: c };
    var r = { 'TWN:usa': 'Taiwan export orders from the United States', 'TWN:china': 'Taiwan export orders from China and Hong Kong', 'TWN:asean': 'Taiwan export orders from Southeast Asia', 'TWN:europe': 'Taiwan export orders from Europe', 'TWN:japan': 'Taiwan export orders from Japan', 'DEU:home': 'Germany factory orders from home', 'DEU:abroad': 'Germany factory orders from abroad' }[id];
    return r ? { id: id, n: r, w: '', kd: 'amt', u: id.slice(0, 3) === 'TWN' ? '$m' : 'ix' } : null;
  }

  /* ---------- a line chart: L = [{n, c, v: series, f, right, w, dash}] from month a to month b ---------- */
  var charts = {};
  function steps(a, b, n) { var s = (b - a) / n || 1, p = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), m = s / p, q = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p, o = []; for (var v = Math.ceil(a / q) * q; v <= b + 1e-9; v += q) o.push(Math.round(v * 1e6) / 1e6); return o; }
  function short(v, u) {
    if (u === '$m' || u === 'C$m') return (u === '$m' ? '$' : 'C$') + (Math.abs(v) >= 1e3 ? (v / 1e3).toFixed(Math.abs(v) >= 1e4 ? 0 : 1) + 'bn' : v + 'm');
    if (u === 'Ybn') return '¥' + (Math.abs(v) >= 1000 ? (v / 1000).toFixed(1) + 'tn' : v + 'bn');
    if (u === '%') return (v < 0 ? '−' : '') + Math.abs(v) + '%';
    return (v < 0 ? '−' : '') + Math.abs(v);
  }
  function lines(id, L, a, b, o) {
    o = o || {};
    var el = $(id), w = Math.max(300, el.clientWidth || 900), h = Math.max(200, el.clientHeight || 340), hasR = L.some(function (x) { return x.right; }), l = 56, r = hasR ? 46 : 12, t = 14, u = 24, n = b - a, out = '';
    el.setAttribute('viewBox', '0 0 ' + w + ' ' + h);
    var X = function (k) { return l + (k - a) / Math.max(1, n) * (w - l - r); }, Y = {};
    (S.hist.rec || []).forEach(function (q) { var x0 = Math.max(a, no(q[0])), x1 = Math.min(b, no(q[1]) + 1); if (x1 > x0) out += '<rect x="' + X(x0) + '" y="' + t + '" width="' + (X(x1) - X(x0)) + '" height="' + (h - t - u) + '" fill="#8a91a0" opacity=".16"/>'; });
    ['l', 'r'].forEach(function (q) {
      var side = L.filter(function (x) { return !!x.right === (q === 'r'); }); if (!side.length) return;
      var v = []; side.forEach(function (x) { for (var k = a; k <= b; k++) { var y = at(x.v, k); if (ok(y)) v.push(y); } });
      if (!v.length) v = [0, 1];
      var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v);
      if (o[q + 'zero']) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
      if (o[q + 'cap']) { hi = Math.min(hi, o[q + 'cap']); lo = Math.max(lo, -o[q + 'cap']); }
      if (o[q + 'max'] != null) { hi = o[q + 'max']; lo = o[q + 'min']; }
      if (hi === lo) hi = lo + 1;
      Y[q] = function (y) { return t + (hi - Math.max(lo, Math.min(hi, y))) / (hi - lo) * (h - t - u); };
      steps(lo, hi, 5).forEach(function (y) {
        if (q === 'l') out += '<line class="' + (y === (o.mid || 0) ? 'z' : 'g') + '" x1="' + l + '" x2="' + (w - r) + '" y1="' + Y.l(y) + '" y2="' + Y.l(y) + '"/>';
        out += '<text x="' + (q === 'l' ? l - 6 : w - r + 5) + '" y="' + (Y[q](y) + 4) + '" text-anchor="' + (q === 'l' ? 'end' : 'start') + '">' + esc(short(y, side[0].u)) + '</text>';
      });
    });
    var every = Math.max(1, Math.ceil(n / 12 / Math.max(3, Math.floor((w - l - r) / 58))));
    for (var k = a; k <= b; k++) if (k % 12 === 0 && (k / 12) % every === 0) out += '<text x="' + Math.min(w - 18, Math.max(18, X(k))) + '" y="' + (h - 7) + '" text-anchor="middle">' + (k / 12) + '</text>';
    L.forEach(function (x) {
      var p = '', last = null, f = Y[x.right ? 'r' : 'l'];
      for (var k = a; k <= b; k++) { var y = at(x.v, k); if (!ok(y)) continue; p += (last != null && k - last <= 3 ? 'L' : 'M') + X(k).toFixed(1) + ' ' + f(y).toFixed(1); last = k; }
      out += '<path d="' + p + '" fill="none" stroke="' + x.c + '" stroke-width="' + (x.w || 2) + '"' + (x.dash ? ' stroke-dasharray="' + x.dash + '"' : '') + ' stroke-linejoin="round"/>';
    });
    el.innerHTML = out + '<line class="cur" y1="' + t + '" y2="' + (h - u) + '" stroke="#5a6170" visibility="hidden"/>';
    charts[id] = { a: a, b: b, x0: l, x1: w - r, w: w, L: L };
  }
  function hover(e) {
    var s = near(e, 'svg.no-svg'), c = s && charts[s.id], z = near(e, '[data-tip]');
    if (z) { tip(z.getAttribute('data-tip'), e); return; }
    if (!c) { tip(null); return; }
    var r = s.getBoundingClientRect(), k = c.a + Math.round(((e.clientX - r.left) * c.w / r.width - c.x0) / (c.x1 - c.x0) * (c.b - c.a));
    if (k < c.a || k > c.b) { tip(null); return; }
    var q = s.querySelector('.cur'), x = c.x0 + (k - c.a) / Math.max(1, c.b - c.a) * (c.x1 - c.x0); q.setAttribute('x1', x); q.setAttribute('x2', x); q.setAttribute('visibility', 'visible');
    tip('<b>' + mon(mo(k)) + '</b>' + c.L.map(function (l) { var y = at(l.v, k); return ok(y) ? '<br><i style="background:' + l.c + '"></i>' + esc(l.n) + ' ' + (l.f ? l.f(y) : fig(y, l.u)) : ''; }).join(''), e);
  }

  /* ---------- 1. now ---------- */
  function now() {
    var d = S.doc, R = d.read, g = function (id) { return d.gauges.filter(function (x) { return x.id === id; })[0]; };
    $('no-head').innerHTML = '<i style="background:' + { good: C1, mixed: '#d7a43b', bad: C2 }[R.tone] + '"></i>' + esc(R.head);
    $('no-say').innerHTML = R.say.map(function (x) { return '<dt>' + esc(x[0]) + '</dt><dd>' + esc(x[1]) + '</dd>'; }).join('');
    $('no-now-sub').textContent = 'newest figure ' + mon(d.as_of);
    var T = [['us:DGORDER', 'US durable goods orders'], ['calc:real_durable', 'The same after prices'], ['us:NEWORDER', 'US business equipment'], ['USA:oi', 'US factory survey'], ['TWN:orders', 'Taiwan export orders'], ['CHN:orders', 'China official survey']];
    $('no-tiles').innerHTML = T.map(function (x) {
      var m = g(x[0]) || Object.assign({ kd: 'amt' }, d.real_durable), h = raw(x[0]), y = h && m.kd === 'amt' ? year(h, true) : h, v = y ? y.v.slice(-36).map(function (q) { return ok(q) && m.kd === 'idx' ? q - 50 : q; }) : [];
      return '<button type="button" class="no-tile" data-id="' + x[0] + '"><b>' + x[1] + '</b><strong class="' + (m.r > 0 ? 'up' : 'dn') + '">' + (m.kd === 'amt' ? pct(m.r) : m.kd === 'idx' ? m.v.toFixed(1) : sg(m.v)) + '</strong><span>' + (m.kd === 'amt' ? 'on a year' : m.kd === 'idx' ? '50 = no change' : '0 = no change') + ', ' + mon(m.m) + '</span><span>' + (ok(m.r3) ? (m.kd === 'amt' ? pct(m.r3) : m.kd === 'idx' ? (50 + m.r3).toFixed(1) : sg(m.r3)) + ' three months ago' : '') + '</span>' + spark(v, 'x') + '</button>';
    }).join('');
    $('no-tiles').onclick = function (e) { var t = near(e, '[data-id]'); if (t) pick(t.getAttribute('data-id'), true); };
    $('no-status').textContent = 'Read again ' + when(d.generated_at) + '. ' + d.live[0] + ' of ' + d.live[1] + ' of your tickers are live.' + (late().length ? ' Kept from an earlier day: ' + late().join(', ') + '.' : '');
  }
  function late() { return Object.keys(S.doc.sources).filter(function (k) { return !S.doc.sources[k].ok; }).map(function (k) { return S.doc.sources[k].name; }); }

  /* ---------- 2. history ---------- */
  var MAIN = [['us:DGORDER', 'Durable goods'], ['calc:real_durable', 'After prices'], ['us:AMTMNO', 'All factory orders'], ['us:NEWORDER', 'Business equipment'], ['USA:oi', 'US survey (since 1956)'], ['us:NOCDFSA066MSFRBPHI', 'Philadelphia Fed'], ['us:NOCDISA066MSFRBNY', 'New York Fed'], ['us:dallas', 'Dallas Fed'], ['calc:months', 'Work in hand'], ['calc:btb', 'Orders against shipments'], ['DEU:orders', 'Germany'], ['EA20:ob', 'Euro area'], ['CHN:orders', 'China'], ['TWN:orders', 'Taiwan'], ['JPN:orders', 'Japan'], ['KOR:oi', 'South Korea'], ['GBR:orders', 'UK']];
  var VS = { sp: ['S&P 500', 'S&P 500, change on a year', '#e8ebf1'], output: ['Factory output', 'US factory output, change on a year', C3], jobs: ['Factory jobs', 'US factory jobs, change on a year', '#d7a43b'], none: ['Nothing', '', ''] };
  function views(m) { return m.kd === 'amt' ? [['year', 'Change on a year'], ['level', 'The figure itself']] : [['level', 'The survey itself'], ['year', 'Change on a year']]; }
  function chart() {
    var m = meta(S.id), x = raw(S.id); if (!m || !x) return;
    var V = views(m), v = V.some(function (q) { return q[0] === S.view; }) ? S.view : V[0][0], amount = m.kd === 'amt' && m.u !== 'x' && m.u !== 'mo', y = v === 'year' ? year(x, amount) : x, u = v === 'year' ? (amount ? '%' : 'pt') : m.u === 'x' ? 'x' : m.u;
    chips('no-pick', MAIN.filter(function (q) { return raw(q[0]); }), S.id, function (k) { pick(k); });
    chips('no-view', V, v, function (k) { S.view = k; chart(); });
    chips('no-vs', Object.keys(VS).map(function (k) { return [k, VS[k][0]]; }), S.vs, function (k) { S.vs = k; chart(); });
    chips('no-span', [['1950-01', 'The start'], ['1996-01', '1996'], ['2011-01', '2011'], ['2020-01', '2020']], S.span, function (k) { S.span = k; chart(); });
    var end = Math.max(x.from + x.v.length - 1, no(S.doc.as_of)), a = Math.max(no(S.span), y.from + (v === 'year' ? 12 : 0)), L = [{ n: m.n, c: C1, v: y, u: u, w: 2.2, f: u === 'x' ? function (q) { return q.toFixed(2); } : null }];
    var c = S.hist.y[S.vs], lead = S.doc.test.lead[S.id], shift = c && S.vs !== 'sp' && lead ? lead[S.vs][0] : 0;
    if (c) L.push({ n: VS[S.vs][1], c: VS[S.vs][2], v: { from: no(c[0]), v: c[1] }, u: '%', right: true, w: 1.4 });
    lines('no-svg', L, a, end, { lzero: v === 'year' || m.kd === 'bal' || m.kd === 'lvl', mid: v === 'level' && m.kd === 'idx' ? 50 : 0, lcap: v === 'year' && amount ? 90 : 0, rcap: S.vs === 'sp' ? 60 : S.vs === 'none' ? 0 : 25, rzero: true });
    keys('no-key', L.map(function (q) { return [q.n + (q.right ? ' (right)' : v === 'year' ? (amount ? ', three months on the same three a year earlier' : ', points on a year earlier') : ''), q.c]; }).concat([['US recession', '#3a3d45']]));
    var g = m.x || {}, parts = [];
    if (ok(g.v)) parts.push('Newest: ' + fig(g.v, m.u) + ' (' + mon(g.m) + ')');
    if (m.kd === 'amt' && ok(g.r)) parts.push(pct(g.r) + ' on a year');
    if (ok(g.pct)) parts.push('higher than in ' + g.pct + ' of 100 months of its history');
    $('no-name').innerHTML = '<b>' + esc(m.n) + '</b>' + (parts.length ? '<span>' + esc(parts.join(', ')) + '.</span>' : '');
    $('no-chart-note').textContent = (m.w ? m.w + '. ' : '').replace('..', '.') + (shift > 0 ? 'It has run about ' + shift + ' months ahead of factory ' + S.vs + ' (link ' + Math.round(100 * lead[S.vs][1]) + ' of 100). ' : shift === 0 && lead && S.vs === 'output' ? 'It moves in the same months as factory output. ' : '') + (S.vs === 'sp' && a < no('1996-01') ? '' : '');
    $('no-more').value = S.id;
    Array.prototype.forEach.call(document.querySelectorAll('[data-go]'), function (r) { r.classList.toggle('on', r.getAttribute('data-go') === S.id); });
    Array.prototype.forEach.call($('no-tiles').children, function (r) { r.classList.toggle('on', r.getAttribute('data-id') === S.id); });
  }
  function pick(id, go) { if (!raw(id)) return; S.id = id; S.view = null; chart(); if (go) $('s-chart').scrollIntoView({ behavior: 'smooth' }); }
  function others() {
    var seen = {}, o = [];
    Object.keys(S.hist.s).forEach(function (id) { var m = /^b:/.test(id) ? null : meta(id); if (m && !seen[id]) { seen[id] = 1; o.push([id, m.n]); } });
    o.sort(function (a, b) { return a[1] < b[1] ? -1 : 1; });
    $('no-more').innerHTML = o.map(function (x) { return '<option value="' + esc(x[0]) + '">' + esc(x[1]) + '</option>'; }).join('');
    $('no-more').onchange = function () { pick(this.value); };
  }

  /* ---------- 3. industries ---------- */
  function sorted() {
    var a = S.doc.industries.slice(), top = a.splice(0, 2), k = S.isort;
    return top.concat(a.sort(function (x, y) { return (ok(y[k]) ? y[k] : -1e9) - (ok(x[k]) ? x[k] : -1e9); }));
  }
  function industries() {
    var d = S.doc, p = d.parts, top = Math.max.apply(null, p.rows.map(function (x) { return Math.abs(x[1]); })), low = Math.min(0, Math.min.apply(null, p.rows.map(function (x) { return x[1]; }))), wide = top - low;
    $('no-part-sub').textContent = 'all factory orders ' + pct(p.total) + ' on a year, ' + mon(p.m) + '; points each group brings';
    $('no-parts').innerHTML = p.rows.map(function (x) { var z = -low / wide * 100, w = Math.abs(x[1]) / wide * 100; return '<div class="no-part"><span>' + esc(x[0]) + '</span><i><u style="left:' + z + '%"></u><b style="left:' + (x[1] < 0 ? z - w : z) + '%;width:' + w + '%;background:' + (x[1] < 0 ? C2 : C1) + '"></b></i><span>' + sg(x[1], 1) + '</span></div>'; }).join('');
    chips('no-ind-sort', [['yoy', 'By orders'], ['real', 'By orders after prices'], ['uo', 'By growth of unfinished orders'], ['btb', 'By orders against shipments'], ['s6', 'By their stocks']], S.isort, function (k) { S.isort = k; industries(); });
    $('no-ind').innerHTML = '<table class="no-t"><thead><tr><th class="n">Industry</th><th class="h big">Orders, on a year</th><th class="h">After prices</th><th class="h">Three months ago</th><th class="h">Unfinished orders</th><th class="l">Direction</th><th>Orders against<br>shipments</th><th>Months of work</th><th>Unsold goods</th><th>Its stocks,<br>6 months</th></tr></thead><tbody>' +
      '<tr class="bench"><th class="n">S&amp;P 500<small>the yardstick for stocks</small></th><td class="h"><i>·</i></td><td class="h"><i>·</i></td><td class="h"><i>·</i></td><td class="h"><i>·</i></td><td class="l mut">–</td><td class="mut">–</td><td class="mut">–</td><td class="mut">–</td><td>' + pc(ok(d.sp.s6) ? d.sp.s6 : d.sp.m6) + '</td></tr>' +
      sorted().map(function (x) { return '<tr data-s="' + x.k + '" class="' + (x.k === S.one ? 'on' : '') + '"><th class="n">' + esc(x.n) + (x.stock ? '<small>stocks: ' + esc(x.stock[0]) + (x.stock[1] ? ', fund ' + x.stock[1] : '') + '</small>' : '<small>' + mon(x.m) + '</small>') + '</th>' + hc(x.yoy, 30) + hc(x.real, 30) + hc(x.was, 30) + hc(x.uo, 30) + '<td class="l">' + tag(x.ph) + '</td><td>' + (ok(x.btb) ? x.btb.toFixed(2) : '–') + '</td><td>' + (ok(x.wait) ? x.wait.toFixed(1) : '–') + '</td><td>' + pct(x.ti) + '</td><td>' + (ok(x.s6) ? pc(x.s6) : '<span class="mut">–</span>') + '</td></tr>'; }).join('') + '</tbody></table>';
    $('no-ind').onclick = function (e) { var t = near(e, 'tr[data-s]'); if (t) { S.one = t.getAttribute('data-s'); industries(); one(); $('no-i-name').scrollIntoView({ behavior: 'smooth', block: 'center' }); } };
    $('no-ind-note').textContent = 'Orders and unfinished orders are the last three months, or the last month-end, against a year earlier. After prices takes out what the wider group’s producer prices rose. Orders against shipments over 1 means the pile of work grows. Food, fuel, chemicals and clothing are missing on purpose: the Census Bureau counts their shipments as orders.';
  }
  function one() {
    var x = S.ind && S.ind.i[S.one], d = S.doc.industries.filter(function (q) { return q.k === S.one; })[0]; if (!x || !d) return;
    var g = function (k) { return x[k] ? { from: no(x[k][0]), v: x[k][1] } : null; }, o = g('no'), uo = g('uo'), vs = g('vs'), L;
    chips('no-i-view', [['year', 'Change on a year'], ['level', 'Dollars']], S.iv, function (k) { S.iv = k; one(); });
    var m3 = function (s) { return { from: s.from, v: s.v.map(function (y, k) { var a = [y, s.v[k - 1], s.v[k - 2]].filter(ok); return ok(y) && a.length > 1 ? a.reduce(function (p, q) { return p + q; }, 0) / a.length : null; }) }; };
    if (S.iv === 'year') L = [{ n: 'New orders', c: C1, v: year(o, true), u: '%', w: 2.2 }].concat(uo ? [{ n: 'Unfinished orders', c: C3, v: year(uo, true), u: '%', w: 1.5 }] : []);
    else L = [{ n: 'New orders a month', c: C1, v: m3(o), u: '$m', w: 2.2 }, { n: 'Shipments a month', c: GREY, v: m3(vs), u: '$m', w: 1.4 }].concat(uo ? [{ n: 'Unfinished orders', c: C3, v: uo, u: '$m', right: true, w: 1.5 }] : []);
    lines('no-i-svg', L, Math.max(no('1993-02'), o.from), o.from + o.v.length - 1, { lzero: S.iv === 'year', lcap: S.iv === 'year' ? 120 : 0 });
    keys('no-i-key', L.map(function (q) { return [q.n + (q.right ? ' (right)' : ''), q.c]; }).concat([['US recession', '#3a3d45']]));
    $('no-i-name').innerHTML = '<b>' + esc(d.n) + '</b><span>' + fig(d.v, '$m') + ' of orders in ' + mon(d.m) + ', ' + pct(d.yoy) + ' on a year, ' + (ok(d.wait) ? d.wait.toFixed(1) + ' months of work in hand.' : '') + '</span>';
  }

  /* ---------- 4. the world ---------- */
  function world() {
    var d = S.doc, by = {}; d.countries.forEach(function (c) { by[c.c] = c; });
    $('no-w-sub').textContent = d.breadth.year + ' of 100 countries have better orders than a year ago, ' + d.breadth.quarter + ' of 100 better than three months ago';
    var say = function (c) { return c.kd === 'amt' ? pct(c.r) + ' on a year' : fig(c.v, c.u); };
    if (window.JHWorldMap && !$('no-map').getAttribute('data-jwm-key')) window.JHWorldMap.mount($('no-map'), {
      key: 'new-orders', title: 'New orders on the map', noneWord: 'no order figure', source: 'OECD surveys and national offices',
      layers: [
        { key: 'place', label: 'Now, against its own history', kind: 'div', span: 50, title: 'Orders against the country’s own history (50 = its middle month)', unit: '', legend: function (v) { return String(Math.round(50 + v)); }, value: function (i) { var c = by[i]; return c && ok(c.pct) ? { v: c.pct - 50, text: String(c.pct), note: '· ' + mon(c.m) } : null; } },
        { key: 'year', label: 'Better or worse than a year ago', kind: 'div', span: 25, title: 'Orders now less a year ago, points', unit: '', legend: function (v) { return sg(v, 0); }, value: function (i) { var c = by[i]; return c && ok(c.r) && ok(c.r12) ? { v: c.r - c.r12, text: sg(c.r - c.r12), note: '· ' + mon(c.m) } : null; } },
        { key: 'quarter', label: 'Better or worse than three months ago', kind: 'div', span: 15, title: 'Orders now less three months ago, points', unit: '', legend: function (v) { return sg(v, 0); }, value: function (i) { var c = by[i]; return c && ok(c.r) && ok(c.r3) ? { v: c.r - c.r3, text: sg(c.r - c.r3), note: '· ' + mon(c.m) } : null; } }
      ],
      countries: function () { return Object.keys(by); },
      columns: function () { return [{ k: 'p', label: 'Place in history', get: function (i) { return (by[i] || {}).pct; }, text: function (v) { return ok(v) ? v + '' : '–'; } }, { k: 'r', label: 'Now', get: function (i) { return (by[i] || {}).r; }, text: function (v) { return sg(v); } }, { k: 'y', label: 'A year ago', get: function (i) { return (by[i] || {}).r12; }, text: function (v) { return sg(v); } }]; },
      tip: function (i) { var c = by[i]; return c ? [['Orders', say(c)], ['Direction', (c.kd === 'amt' ? PH : SV)[c.ph] || '–'], ['Figure of', mon(c.m)]].concat(c.stock ? [['Its stocks, a year', pct(c.stock[1])]] : []) : []; },
      sheet: function (i) { var c = by[i]; return c ? '<p>' + esc(c.n) + ': ' + esc(say(c)) + ' in ' + mon(c.m) + ', higher than in ' + c.pct + ' of 100 months since ' + mon(c.from) + '. Tap its row in the table below for the history.</p>' : ''; },
      status: function () { return 'Each country is held against its own past, because surveys and amounts don’t compare directly.'; }
    });
    var B = [{ n: 'Better than a year before', c: C1, v: raw('b:year'), u: 'n', w: 2.2, f: function (v) { return v + ' of 100'; } }, { n: 'Better than three months before', c: GREY, v: raw('b:quarter'), u: 'n', w: 1.2, f: function (v) { return v + ' of 100'; } }];
    lines('no-b-svg', B, no('1996-01'), B[0].v.from + B[0].v.v.length - 1, { lmax: 100, lmin: 0, mid: 50 });
    keys('no-b-key', B.map(function (x) { return [x.n, x.c]; }).concat([['US recession', '#3a3d45']]));
    var a = d.countries.slice().sort(function (x, y) { return x.old - y.old || y.pct - x.pct; }), st = function (c, k) { return c.stock ? pc(c.stock[k]) : '<span class="mut">–</span>'; };
    $('no-land').innerHTML = '<table class="no-t"><thead><tr><th class="n">Country</th><th>Newest</th><th>Three months ago</th><th>A year ago</th><th>Place in its own history</th><th class="l">Direction</th><th>Its stocks,<br>3 months</th><th>Its stocks,<br>a year</th><th>Figure of</th></tr></thead><tbody>' +
      '<tr class="bench"><th class="n">S&amp;P 500<small>the yardstick for stocks</small></th><td class="mut">–</td><td class="mut">–</td><td class="mut">–</td><td class="mut">–</td><td class="l mut">–</td><td>' + pc(d.sp.m3) + '</td><td>' + pc(d.sp.y1) + '</td><td class="mut">–</td></tr>' +
      a.map(function (c) { var amt = c.kd === 'amt', f = function (v) { return ok(v) ? (amt ? pc(v) : c.kd === 'idx' ? (50 + v).toFixed(1) : sg(v)) : '–'; }; return '<tr data-go="' + esc(c.id) + '" data-s="1"><th class="n">' + esc(c.n) + '<small>' + (amt ? 'orders, change on a year' : c.kd === 'idx' ? 'survey, 50 = no change' : c.kd === 'bal' ? 'survey, 0 = no change' : 'survey of order books') + (c.q ? ', every quarter' : '') + '</small></th><td>' + (c.kd === 'lvl' ? sg(c.v) : f(c.r)) + '</td><td>' + (c.kd === 'lvl' ? sg(c.v - (c.r - c.r3)) : f(c.r3)) + '</td><td>' + (c.kd === 'lvl' ? sg(c.v - (c.r - c.r12)) : f(c.r12)) + '</td><td>' + meter(c.pct) + '</td><td class="l">' + tag(c.ph, !amt) + '</td><td>' + st(c, 0) + '</td><td>' + st(c, 1) + '</td><td class="mut">' + mon(c.m) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('no-land-note').textContent = 'Place in its own history: 0 is the weakest month on record, 100 the strongest. In most countries factories call their order books thin even in good years, so a survey is judged against its own average, not against zero. Stocks are each country’s main index in its own money, without dividends.';
  }

  /* ---------- 5. his tickers ---------- */
  function his() {
    var d = S.doc, all = d.tickers, n = {}; all.forEach(function (x) { n[x.how] = (n[x.how] || 0) + 1; });
    var names = []; d.lists.forEach(function (l) { if (names.indexOf(l.name) < 0) names.push(l.name); });
    $('no-his-sub').textContent = d.live[0] + ' of ' + d.live[1] + ' live, from ' + d.lists.length + ' lists';
    chips('no-lists', [['*', 'All ' + d.live[1]]].concat(names.map(function (x) { return [x, x]; })), S.list, function (k) { S.list = k; his(); });
    var W = { same: 'Same figure', stand: 'Stand-in', calc: 'Worked out', other: 'Not orders', none: 'Not live' };
    $('no-his').innerHTML = '<table class="no-t"><thead><tr><th class="n">What it is</th><th>Newest</th><th>On a year</th><th>Last five years</th><th>Place in its own history</th><th class="l">Direction</th><th>Figure of</th><th class="l">Source</th></tr></thead><tbody>' +
      '<tr class="bench"><th class="n">S&amp;P 500<small>the yardstick</small></th><td class="mut">–</td><td>' + pc(d.sp.y1) + '</td><td class="mut">–</td><td class="mut">–</td><td class="l mut">–</td><td class="mut">now</td><td class="l mut">–</td></tr>' +
      all.filter(function (x) { return S.list === '*' || x.lists.indexOf(S.list) >= 0; }).map(function (x) {
        var amt = x.kd === 'amt', v = x.shows === 'yoy' && amt ? pct(x.y1) + '<small class="mut"> on a year</small>' : x.shows === 'mom' ? pct(x.m1) + '<small class="mut"> on a month</small>' : fig(x.v, x.u);
        return '<tr' + (x.id ? ' data-go="' + esc(x.id) + '" data-s="1"' : '') + '><th class="n">' + esc(x.n) + '<small>' + esc([x.t].concat(x.also).map(function (t) { return t.replace(/ECONOMICS:|FRED:/g, ''); }).join(', ')) + '</small></th>' + (x.id ? '<td>' + v + '</td><td>' + (amt ? pc(x.y1) : '<span class="' + (x.y1 > 0 ? 'up' : 'dn') + '">' + sg(x.y1) + '</span>') + '</td><td>' + spark(x.spark) + '</td><td>' + meter(x.pct) + '</td><td class="l">' + tag(x.ph, !amt) + '</td><td class="mut">' + mon(x.m) + '</td>' : '<td class="mut">–</td><td class="mut">–</td><td></td><td class="mut">–</td><td class="l mut">–</td><td class="mut">–</td>') + '<td class="w l"><span class="no-tag ' + x.how + '">' + W[x.how] + '</span> ' + esc(x.note) + '</td></tr>';
      }).join('') + '</tbody></table>';
    $('no-his-note').innerHTML = 'Same figure: what TradingView shows, from the office that publishes it. Stand-in: a free figure for the same thing where the one TradingView shows is licensed or closed. On a year is the newest month alone; the direction takes three months together. Order books in the EU survey: factories calling them full, less those calling them thin. A ticker you add to one of these lists shows up here by itself. The United States leading indicator belongs to <a href="/leading-indicators.html">Leading indicators</a>.';
  }

  /* ---------- 6. companies ---------- */
  function companies() {
    var a = S.doc.companies; if (!a.length) { $('s-co').hidden = true; return; }
    $('no-co').innerHTML = '<table class="no-t"><thead><tr><th class="n">Company</th><th>Ordered, not delivered</th><th>On a year</th><th>Against its market value</th><th>As of</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500<small>price, on a year</small></th><td class="mut">–</td><td>' + pc(S.doc.sp.y1) + '</td><td class="mut">–</td><td class="mut">now</td></tr>' +
      a.map(function (x) { return '<tr><th class="n">' + link(x.t) + ' ' + esc(x.n) + '<small>' + esc(x.i) + '</small></th><td>$' + (x.b >= 1000 ? (x.b / 1000).toFixed(2) + ' trillion' : (x.b >= 10 ? Math.round(x.b) : x.b) + ' billion') + '</td><td>' + pc(x.y) + '</td><td>' + (x.cap ? Math.round(100 * x.b / x.cap) + '%' : '–') + '</td><td class="mut">' + mon(x.m) + '</td></tr>'; }).join('') + '</tbody></table>';
  }

  /* ---------- 7. tests ---------- */
  var FORM = { level: ['How strong orders are', 'growing or strong', 'shrinking or weak'], turn3: ['Turn over three months', 'better than three months before', 'worse than three months before'], turn12: ['Turn over a year', 'better than a year before', 'worse than a year before'] };
  function test() {
    var d = S.doc, T = d.test, b = T.base, F = FORM[S.form], c = T.countries.level['12'], i = T.industries;
    $('no-verdict').innerHTML = '<div class="no-facts no-card"><div><span>Timing the S&amp;P 500</span>No. ' + T.luck[0] + ' of ' + T.luck[3] + ' tries held up in both periods, and luck alone gives about ' + Math.round(T.luck[1]) + '.</div><div><span>Weak orders as a reason to sell</span>No. Since 2011 the S&amp;P 500 made more in the year after weak US orders than after strong ones.</div><div><span>Picking industries</span>' + (i ? 'A hint only. Since 2011 the industries whose unfinished orders grew most beat the others by ' + i.backlog['12'].since[2].toFixed(1) + ' points a year; before, by ' + i.backlog['12'].then[2].toFixed(1) + '.' : 'Not tested today.') + '</div><div><span>Seeing the economy ahead</span>Yes. US surveys turn about ' + T.lead['USA:oi'].output[0] + ' months before factory output and ' + T.lead['USA:oi'].jobs[0] + ' before factory jobs.</div></div>';
    chips('no-form', Object.keys(FORM).map(function (k) { return [k, FORM[k][0]]; }), S.form, function (k) { S.form = k; test(); });
    var q = function (z) { return z ? '<td>' + pct(z[0]) + '</td><td>' + (ok(z[2]) ? z[2] + '%' : '–') + '</td>' : '<td class="mut">–</td><td class="mut">–</td>'; }, V = { both: 'Held in both', since: 'Only since 2011', then: 'Only before 2011', no: 'No link', short: 'Too short to tell' };
    $('no-test').innerHTML = '<table class="no-t"><thead><tr><th class="n">Orders</th><th colspan="2" class="l">1996 to 2010, ' + F[1] + '</th><th colspan="2" class="l">1996 to 2010, ' + F[2] + '</th><th colspan="2" class="l">Since 2011, ' + F[1] + '</th><th colspan="2" class="l">Since 2011, ' + F[2] + '</th><th class="l">Link</th><th class="l">After strong orders</th></tr><tr><th class="n"></th>' + [0, 1, 2, 3].map(function () { return '<th>Next year</th><th>Fell 10%</th>'; }).join('') + '<th></th><th></th></tr></thead><tbody>' +
      '<tr class="bench"><th class="n">S&amp;P 500<small>after any month</small></th><td>' + pct(b.then[0]) + '</td><td>' + b.then[2] + '%</td><td>' + pct(b.then[0]) + '</td><td>' + b.then[2] + '%</td><td>' + pct(b.since[0]) + '</td><td>' + b.since[2] + '%</td><td>' + pct(b.since[0]) + '</td><td>' + b.since[2] + '%</td><td class="l mut">the usual</td><td></td></tr>' +
      d.gauges.map(function (g) { var x = T.gauges[g.id][S.form], s = x.h.since; return '<tr data-go="' + esc(g.id) + '" data-s="1"><th class="n">' + esc(g.n) + '</th>' + q(x.up.then[0]) + q(x.up.then[1]) + q(x.up.since[0]) + q(x.up.since[1]) + '<td class="l"><span class="no-tag">' + V[x.v] + '</span></td><td class="l mut">' + (s && Math.abs(s[1]) >= 2 ? (s[0] < 0 ? 'smaller gains' : 'bigger gains') : '') + '</td></tr>'; }).join('') + '</tbody></table>';
    $('no-test-note').textContent = 'Next year is the average return of the S&P 500 with dividends over the twelve months after. Fell 10% is how often it stood 10% or more lower at some close in the next six months. In 2001 and 2008 shrinking orders came with big falls; since 2011 they came near lows. Each figure is used only from the month it was public; amounts are today’s revised ones (on average ' + (T.revised.DGORDER || 3) + '% away from the first print for durable goods). The rows that held in both periods are the best of ' + T.luck[3] + ' tries, so take them as luck until they hold on new months.';
    var w = function (z) { return z ? '<td>' + sg(z[2]) + ' points<small class="mut">' + (Math.abs(z[1]) >= 2.5 ? 'unlikely luck' : Math.abs(z[1]) >= 2 ? 'perhaps more than luck' : 'could be luck') + '</small></td>' : '<td class="mut">–</td>'; };
    var rows = (i ? [['US industries: orders growing fastest', i.orders['12']], ['US industries: unfinished orders growing fastest', i.backlog['12']], ['US industries: orders above shipments', i.btb['12']], ['US industries: orders growing faster than unsold goods', i.stocks['12']]] : []).concat([['Countries: strongest orders', T.countries.level['12']], ['Countries: orders improving over three months', T.countries.turn3['12']], ['Countries: orders improving over a year', T.countries.turn12['12']]]);
    $('no-cross').innerHTML = '<table class="no-t"><thead><tr><th class="n">Best third less worst third, a year later</th><th>1998 to 2010</th><th>Since 2011</th></tr></thead><tbody>' + rows.map(function (x) { return '<tr><th class="n wide">' + x[0] + '</th>' + w(x[1].then) + w(x[1].since) + '</tr>'; }).join('') + '</tbody></table>';
    var R = T.recessions, N = { 'USA:oi': 'US factory survey', 'us:NOCDFSA066MSFRBPHI': 'Philadelphia Fed', 'us:DGORDER': 'Durable goods orders' }, A = R['USA:oi'].rows, look = function (k, m) { var h = R[k].rows.filter(function (x) { return x[0] === m; })[0]; return !h ? '<td class="mut">no data</td>' : h[1] == null ? '<td class="dn">missed</td>' : '<td>' + (h[1] > 0 ? h[1] + ' before' : h[1] === 0 ? 'same month' : -h[1] + ' after') + '</td>'; };
    $('no-rec').innerHTML = '<table class="no-t"><thead><tr><th class="n">Recession began</th>' + Object.keys(N).map(function (k) { return '<th>' + N[k] + '</th>'; }).join('') + '</tr></thead><tbody>' + A.map(function (x) { return '<tr><th class="n">' + mon(x[0]) + '</th>' + Object.keys(N).map(function (k) { return look(k, x[0]); }).join('') + '</tr>'; }).join('') + '<tr><th class="n">False alarms</th>' + Object.keys(N).map(function (k) { return '<td>' + R[k].false.length + '</td>'; }).join('') + '</tr><tr><th class="n">Warning now</th>' + Object.keys(N).map(function (k) { return '<td>' + (R[k].on ? '<span class="dn">yes</span>' : 'no') + '</td>'; }).join('') + '</tr></tbody></table>';
    $('no-cross-note').textContent = 'A warning is three months in a row of shrinking orders, counted from the month they were public. Industries: ' + (T.n_industries || '–') + ' groups of US stocks that take factory orders, failed companies included, against the S&P 500. Countries: ' + T.n_countries + ' stock markets in their own money.';
  }

  /* ---------- 8. method ---------- */
  function method() {
    var q = S.doc.sources, late = function (k) { return q[k].ok ? '' : ' (no answer today, kept from before)'; };
    $('no-method').innerHTML = '<ul><li><b>Amounts</b> are read as the last three months against the same three a year earlier, because one plane order can move a single month by a fifth. <b>Surveys</b> are read as a three-month average.</li>' +
      '<li><b>Growing or shrinking, faster or slower:</b> the sign of that reading, and whether it is higher than three months before.</li>' +
      '<li><b>After prices:</b> each kind of durable goods divided by its own producer price; machines, computers, electrical goods and transport before 2004 by the price of capital equipment.</li>' +
      '<li><b>Limits.</b> The ISM and S&amp;P Global surveys are licensed, so free ones stand in. For sixteen European countries the EU survey stands in for the national orders index. China’s official table starts in 2012, Japan’s orders in 2005. UK factory order books miss a few months. US orders by industry start in 1992.</li>' +
      '<li><b>Your lists</b> are read from TradingView; new tickers appear after the lists are read again.</li>' +
      '<li><b>Sources.</b> ' + Object.keys(q).filter(function (k) { return k !== 'market' && k !== 'firsts'; }).map(function (k) { return (q[k].url ? '<a href="' + esc(q[k].url) + '" rel="noopener" target="_blank">' + esc(q[k].name) + '</a>' : esc(q[k].name)) + ', newest ' + mon(q[k].newest) + late(k); }).join('; ') + '. First prints: ALFRED. Company figures: SEC filings.</li></ul>';
  }

  function get(p) { return fetch(BASE + p + '?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function rows(e) { var t = near(e, 'tr[data-go]'); if (t && !near(e, 'a')) pick(t.getAttribute('data-go'), true); }
  function start() {
    Promise.all([get('.json'), get('/history.json'), get('/industries.json').then(null, function () { return null; })]).then(function (x) {
      S.doc = x[0]; S.hist = x[1]; S.ind = x[2];
      var q = decodeURIComponent((location.hash.match(/^#o=(.+)/) || [])[1] || ''); if (q && raw(q)) S.id = q;
      now(); others(); industries(); one(); world(); his(); companies(); test(); method(); chart();
      ['no-land', 'no-his', 'no-test'].forEach(function (id) { $(id).addEventListener('click', rows); });
      document.documentElement.setAttribute('data-no-ready', '1');
      if (location.hash) { var el = q ? $('s-chart') : document.getElementById(location.hash.slice(1)); if (el) el.scrollIntoView(); }
    }).then(null, function (e) { $('no-status').textContent = 'The figures could not be read just now (' + e.message + '). They are tried again when you reload.'; document.documentElement.setAttribute('data-no-ready', 'error'); });
    document.addEventListener('pointermove', hover); document.addEventListener('scroll', function () { tip(null); }, true);
    var w = window.innerWidth, wait; window.addEventListener('resize', function () { if (window.innerWidth === w || !S.doc) return; w = window.innerWidth; clearTimeout(wait); wait = setTimeout(function () { chart(); one(); world(); }, 200); });
  }
  window.JHNewOrders = { state: S, pick: pick };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
