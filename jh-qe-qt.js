/* jh-qe-qt.js 1.0.0: qe-qt.html. Reads data/qe-qt.json and data/qe-qt/history.json (justhodl-qe-qt, every day).
   Khalid, 2027-01-02: "I want you to build an engine and page that tracks only QE and QT", and "Us treasury 30 yesy yield dumping hard always suggest fed
   is about to start qe. Also add any metric that precede and force fed to restart QE".
   Names and newest figures stand in a strip above each chart, never over a line or its newest days.
   jh-reskin-skip: the colours were checked for colour-blind readers and lose that when remapped. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var K = { QE: ['QE', '#3987e5'], QT: ['QT', '#d95926'], RES: ['Reserve purchases, not QE', '#199e70'], TW: ['Operation Twist', '#9085e9'], STEADY: ['Steady', '#8a91a0'] };
  var C0 = '#3987e5', DN = '#d95926', INK = '#e8ebf1', HIT = '#e0a13a';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var GR = { yours: 'Your sign', room: 'Room to act', market: 'Market stress', economy: 'Economy', fed: 'The Fed itself', cash: 'Cash in the banks' };
  var V = { helps: ['Helped', ' good'], always: ['Came first, but lit too often', ''], no: ['No help', ' no'], few: ['Too short a past', ' no'], cash: ['Comes before bill purchases', ' good'] };
  var S = { d: null, h: null, kind: 'total', view: 'level', span: '1996-01-01', span2: '1996-01-01', grp: '*', w: 'level' }, charts = {};

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  var NONE = '<span class="mut">none</span>', NODATA = '<span class="mut">no data</span>';
  function sg(v, n) { var a = Math.abs(v).toFixed(n == null ? 1 : n); return (+a === 0 ? '' : v < 0 ? '−' : '+') + a; }
  function usd(b, s) { var a = Math.abs(b), t = a >= 1000 ? '$' + (a / 1000).toFixed(2) + 'T' : '$' + a.toFixed(a >= 99.5 ? 0 : 1) + 'B'; return (b < 0 ? '−' : s ? '+' : '') + t; }
  function tone(v, t) { return '<span class="' + (!v ? 'mut' : v > 0 ? 'up' : 'dn') + '">' + t + '</span>'; }
  function cash(v) { return !ok(v) ? NODATA : Math.abs(v) < .05 ? '<span class="mut">no change</span>' : tone(v, usd(v, 1)); }
  function pct(v, n) { return ok(v) ? tone(v, sg(v, n) + '%') : NODATA; }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : 'no date'; }
  function mon(d) { return MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4); }
  function when(d) { return new Date(d).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', year: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Chicago time'; }
  function num(d) { return Date.parse((d.length === 7 ? d + '-28' : d) + 'T00:00:00Z') / 864e5; }
  function iso(x) { return new Date(Math.round(x) * 864e5).toISOString().slice(0, 10); }
  function wk(n) { return n + (n === 1 ? ' week' : ' weeks'); }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function tag(t, c) { return '<span class="qq-tag' + (c || '') + '">' + esc(t) + '</span>'; }
  function dot(k) { return '<i class="qq-dot" style="background:' + K[k][1] + '"></i>'; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="qq-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function keys(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="qq-key"><i' + (x[3] ? ' class="b"' : '') + ' style="background:' + x[1] + '"></i>' + esc(x[0]) + (x[2] ? ' <b>' + esc(x[2]) + '</b>' : '') + '</span>'; }).join(''); }
  function table(id, head, rows) { $(id).innerHTML = '<table class="qq-t"><thead><tr>' + head.map(function (h, i) { return '<th' + (i === 0 ? ' class="n"' : h[0] === '<' ? ' class="l"' : '') + '>' + h.replace(/^</, '') + '</th>'; }).join('') + '</tr></thead><tbody>' + rows.join('') + '</tbody></table>'; }
  function tip(html, e) {
    var t = $('qq-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }

  /* ---------- lines ---------- */
  function unpack(t, v) { var x = 0; return t.map(function (s, k) { x = k ? x + s : s; return [x, v[k]]; }); }
  function at(p, x, most) { var a = 0, b = p.length - 1; if (b < 0 || p[0][0] > x) return null; while (a < b) { var m = (a + b + 1) >> 1; if (p[m][0] <= x) a = m; else b = m - 1; } return x - p[a][0] <= (most || 45) ? p[a] : null; }
  function year(p, pc) { return p.map(function (z) { var b = at(p, z[0] - 365, 40); return b && (!pc || b[1] > 0) ? [z[0], pc ? 100 * (z[1] / b[1] - 1) : z[1] - b[1]] : null; }).filter(Boolean); }
  function own(k) {
    var o = S.h.own, p = unpack(o.d, o[k]);
    return k === 'total' ? S.h.old.m.map(function (m, i) { return [num(m), S.h.old.v[i]]; }).concat(p) : p;
  }
  function phase(x) { var d = iso(x), q = S.d.programs.filter(function (p) { return p.a <= d && (!p.b || d <= p.b); }); return q.length ? q[q.length - 1] : null; }
  function steps(a, b, n) { var s = (b - a) / n || 1, p = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), m = s / p, q = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p, o = []; for (var v = Math.ceil(a / q) * q; v <= b + 1e-9; v += q) o.push(Math.round(v * 1e6) / 1e6); return o; }

  /* the frame every chart here shares: programs shaded behind, their names in a ribbon over the plot, years below. H = [top, bottom] of the plot */
  function frame(el, a, b, w, h, lo, hi, o) {
    var l = o.l || 62, r = 12, t = o.t, u = o.u, out = '', X = function (d) { return l + (d - a) / Math.max(1, b - a) * (w - l - r); }, Y = function (y) { return t + (hi - Math.max(lo, Math.min(hi, y))) / (hi - lo) * (h - t - u); };
    S.d.programs.forEach(function (p, i) {
      var nx = S.d.programs[i + 1], x0 = Math.max(a, num(p.a)), x1 = Math.min(b, p.b ? num(p.b) : b); if (x1 <= x0) return;
      var q = X(x0), z = Math.max(1.5, X(x1) - q), tab = nx && num(nx.a) < x1 && num(nx.a) > x0 ? X(num(nx.a)) - q : z, c = K[p.k][1], n = { RES: 'Bills', TW: 'Twist' }[p.k] || p.n;
      out += '<rect x="' + q.toFixed(1) + '" y="' + t + '" width="' + z.toFixed(1) + '" height="' + (h - t - u) + '" fill="' + c + '" opacity=".17"/>';
      if (o.names) out += '<rect x="' + q.toFixed(1) + '" y="' + (t - 18) + '" width="' + Math.max(1.5, tab - 1).toFixed(1) + '" height="15" rx="2" fill="' + c + '"/>' + (tab > n.length * 6.3 + 3 ? '<text class="b" x="' + (q + tab / 2).toFixed(1) + '" y="' + (t - 7) + '" text-anchor="middle">' + n + '</text>' : '');
    });
    steps(lo, hi, h - t - u < 130 ? 3 : 5).forEach(function (y) { out += '<line class="' + (y === 0 ? 'z' : 'g') + '" x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(y).toFixed(1) + '" y2="' + Y(y).toFixed(1) + '"/><text x="' + (l - 6) + '" y="' + (Y(y) + 4).toFixed(1) + '" text-anchor="end">' + o.f(y) + '</text>'; });
    return { out: out + axis(a, b, w, l, r, h - 7, X), X: X, Y: Y, l: l, r: r };
  }
  function axis(a, b, w, l, r, y, X) {
    var ya = +iso(a).slice(0, 4), yb = +iso(b).slice(0, 4), room = Math.max(3, Math.floor((w - l - r) / 62)), out = '', k, x;
    if (yb - ya <= 2) { var n = (yb - ya) * 12 + +iso(b).slice(5, 7) - +iso(a).slice(5, 7), ev = Math.max(1, Math.ceil(n / room)); for (k = 1; k <= n; k += ev) { var m = +iso(a).slice(5, 7) - 1 + k; x = Date.UTC(ya, m, 1) / 864e5; if (x <= b) out += '<text x="' + Math.min(w - 24, X(x)).toFixed(1) + '" y="' + y + '" text-anchor="middle">' + MON[m % 12] + (m % 12 === 0 || k === 1 ? " '" + String(ya + Math.floor(m / 12)).slice(2) : '') + '</text>'; } }
    else { var e = Math.max(1, Math.ceil((yb - ya) / room)); for (k = ya + 1; k <= yb; k++) if (k % e === 0) out += '<text x="' + Math.min(w - 18, X(Date.UTC(k, 0, 1) / 864e5)).toFixed(1) + '" y="' + y + '" text-anchor="middle">' + k + '</text>'; }
    return out;
  }
  function size(el, h) { var w = Math.max(300, el.clientWidth || 900); h = h || Math.max(90, el.clientHeight || 330); el.setAttribute('viewBox', '0 0 ' + w + ' ' + h); return [w, h]; }
  function range(v, zero) { var lo = v.reduce(function (m, z) { return Math.min(m, z); }, Infinity), hi = v.reduce(function (m, z) { return Math.max(m, z); }, -Infinity), pad; if (zero) { lo = Math.min(0, lo); hi = Math.max(0, hi); } if (hi === lo) { hi += 1; lo -= 1; } pad = (hi - lo) * .05; return [zero && lo === 0 ? 0 : lo - pad, hi + pad]; }
  function path(q, X, Y, gap) { var p = '', last = null; q.forEach(function (z) { p += (last != null && z[0] - last <= (gap || 100) ? 'L' : 'M') + X(z[0]).toFixed(1) + ' ' + Y(z[1]).toFixed(1); last = z[0]; }); return p; }
  function thin(q, w) { if (q.length < 2.5 * w) return q; var n = Math.ceil(q.length / w), o = []; for (var i = 0; i < q.length; i += n) { var g = q.slice(i, i + n), lo = g[0], hi = g[0]; g.forEach(function (z) { if (z[1] < lo[1]) lo = z; if (z[1] > hi[1]) hi = z; }); [g[0], lo, hi, g[g.length - 1]].sort(function (x, y) { return x[0] - y[0]; }).forEach(function (z) { if (o[o.length - 1] !== z) o.push(z); }); } return o; }
  function line(id, p, a, b, o) {
    var el = $(id), z = size(el), q = p.filter(function (x) { return x[0] >= a && x[0] <= b; }), R = range(q.map(function (x) { return x[1]; }), o.zero), F = frame(el, a, b, z[0], z[1], R[0], R[1], { t: o.names ? 30 : 12, u: 24, f: o.axis, names: o.names });
    el.innerHTML = F.out + '<path d="' + path(thin(q, z[0]), F.X, F.Y) + '" fill="none" stroke="' + (o.c || INK) + '" stroke-width="1.9" stroke-linejoin="round"/><line class="cur" y1="' + (o.names ? 30 : 12) + '" y2="' + (z[1] - 24) + '" stroke="#5a6170" visibility="hidden"/>';
    charts[id] = { a: a, b: b, x0: F.l, x1: z[0] - F.r, w: z[0], say: function (d) { var v = at(p, d, 60); return v && '<b>' + day(iso(v[0])) + '</b><br>' + o.tip(v[1]) + run(v[0]); } };
  }
  function run(x) { var p = phase(x); return p ? '<br><i style="background:' + K[p.k][1] + '"></i>' + esc(p.n) : ''; }
  function hover(e) {
    var s = near(e, 'svg.qq-svg'), c = s && charts[s.id];
    if (!c) { tip(null); return; }
    var r = s.getBoundingClientRect(), f = ((e.clientX - r.left) * c.w / r.width - c.x0) / (c.x1 - c.x0), t = f >= 0 && f <= 1 && c.say(c.a + f * (c.b - c.a), (e.clientY - r.top) * c.w / r.width), q = s.querySelector('.cur');
    if (!t) { tip(null); return; }
    var x = c.x0 + f * (c.x1 - c.x0); q.setAttribute('x1', x); q.setAttribute('x2', x); q.setAttribute('visibility', 'visible');
    tip(t, e);
  }
  function tn(y) { return !y ? '$0' : (y < 0 ? '−' : '') + '$' + (Math.abs(y) >= 1000 ? +(Math.abs(y) / 1000).toFixed(2) + 'T' : +Math.abs(y).toFixed(1) + 'B'); }

  /* ---------- 1. now ---------- */
  function now() {
    var d = S.d, n = d.now, R = {}, x = d.next, q = d.qt; n.rows.forEach(function (r) { R[r.k] = r; });
    $('qq-status').textContent = 'Read again ' + when(d.generated_at) + '. Fed holdings of ' + day(n.d) + ', yields and stocks of ' + day(x.d) + '.' + (d.kept.length ? ' No answer today, kept from before: ' + d.kept.length + (d.kept.length === 1 ? ' source.' : ' sources.') : '');
    $('qq-now-sub').textContent = 'holdings of ' + day(n.d);
    $('qq-head').innerHTML = '<i style="background:' + K[n.state][1] + '"></i>' + esc(n.line);
    $('qq-tell').innerHTML = n.tell.map(function (t) { return '<li>' + esc(t.replace(/-\$/g, '−$')) + '</li>'; }).join('');
    $('qq-tiles').innerHTML = [['All bonds and bills', usd(R.all.bn), cash(R.all.y1) + ' on the year'], ['Pace, all of it', usd(n.pace.week, 1) + ' a week', usd(n.pace.month, 1) + ' a month over 13 weeks'], ['Treasury notes and bonds', usd(R.treas.bn), cash(R.treas.w13) + ' in 13 weeks'], ['Mortgage bonds', usd(R.mbs.bn), cash(R.mbs.w13) + ' in 13 weeks'], ['Treasury bills', usd(R.bills.bn), cash(R.bills.w13) + ' in 13 weeks']].map(function (t) { return '<a class="qq-tile" style="text-decoration:none" href="#s-kinds"><b>' + t[0] + '</b><strong>' + t[1] + '</strong><span>' + t[2] + '</span></a>'; }).join('');
    var f = x.forced;
    $('qq-cards').innerHTML = [['#s-next', 'Is QE next?', x.name, 'Your 30-year sign is ' + (x.flag[0] ? 'lit' : 'dark') + '; ' + x.lit + ' of ' + x.of + ' signs are lit. Since 2008, QE followed such days within a year ' + ok0(x.levels[x.level].qe) + '.'],
      ['#s-forced', 'Is the Fed being forced?', f.on ? 'Yes: cash is running short' : f.lit ? 'Not yet: ' + f.lit + ' of ' + f.of + ' cash signs lit' : 'No cash shortage', 'Short cash leads to bill purchases and loans, not to QE. Three or more lit came before each of the last three.'],
      ['#s-qt', 'Is QT next?', q.lit + ' of ' + q.tests.length + ' conditions are true', q.say.split('. ').slice(1).join('. ') || q.say]].map(function (c) { return '<a class="qq-card" href="' + c[0] + '"><small>' + c[1] + '</small><strong>' + esc(c[2]) + '</strong>' + esc(c[3]) + '</a>'; }).join('');
  }
  function ok0(v) { return ok(v) ? v + ' times out of 100' : 'too rarely to count'; }

  /* ---------- 2. the balance sheet ---------- */
  var SPANS = [['1996-01-01', '1996'], ['2007-06-01', '2007'], ['2017-01-01', '2017'], ['2022-01-01', '2022'], ['y', 'A year']];
  function from(s, b) { return s === 'y' ? b - 366 : num(s); }
  function hist() {
    var R = S.d.now.rows.filter(function (r) { return r.k === S.kind; })[0], p = own(S.kind), b = p[p.length - 1][0], yr = S.view === 'year', pc = yr && S.kind === 'total', q = yr ? year(p, 1) : p, a = Math.max(from(S.span, b), q[0][0]);
    chips('qq-kind', [['total', 'Everything'], ['all', 'Bonds and bills'], ['treas', 'Long Treasuries'], ['mbs', 'Mortgage bonds'], ['bills', 'Bills']], S.kind, function (k) { S.kind = k; hist(); });
    chips('qq-view', [['level', 'Dollars'], ['year', 'Change on a year']], S.view, function (k) { S.view = k; hist(); });
    chips('qq-span', SPANS, S.span, function (k) { S.span = k; hist(); });
    var cap = function (z) { return [z[0], Math.max(-60, Math.min(160, z[1]))]; }, last = q[q.length - 1][1];
    $('qq-name').innerHTML = '<b>' + esc(R.n) + (yr ? ', change on a year' : '') + '</b><span>newest ' + (yr ? sg(last) + '%' : usd(last)) + ', ' + day(iso(b)) + '; highest ' + usd(R.peak[0]) + ', ' + mon(R.peak[1]) + '</span>';
    keys('qq-key', ['QE', 'QT', 'TW', 'RES'].map(function (k) { return [K[k][0], K[k][1], '', 1]; }));
    line('qq-own', yr ? q.map(cap) : q, a, b, { names: 1, zero: 1, axis: yr ? function (y) { return y + '%'; } : tn, tip: yr ? function (v) { return (v >= 160 ? 'over +160' : sg(v)) + '% on a year'; } : function (v) { return usd(v); } });
    /* the change under it: one bar for each week, four weeks or quarter, whatever leaves a bar wide enough to see */
    var el = $('qq-step'), z = size(el), w = z[0], h = z[1], n = [1, 4, 13].filter(function (k) { return (w - 74) / ((b - a) / 7 / k) >= 3; })[0] || 26, B = [], x = b;
    while (x - 7 * n >= a - 3) { var v1 = at(p, x, 40), v0 = at(p, x - 7 * n, 40); if (v1 && v0) B.push([x - 7 * n, x, v1[1] - v0[1]]); x -= 7 * n; }
    var g = range(B.map(function (c) { return c[2]; }), 1), F = frame(el, a, b, w, h, g[0], g[1], { t: 10, u: 22, f: tn }), bw = Math.max(1, F.X(a + 7 * n) - F.X(a) - 1);
    el.innerHTML = F.out + B.map(function (c) { var y = F.Y(Math.max(0, c[2])), e = F.Y(Math.min(0, c[2])); return '<rect x="' + F.X(c[0]).toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(.6, e - y).toFixed(1) + '" fill="' + (c[2] >= 0 ? C0 : DN) + '"/>'; }).join('') + '<line class="cur" y1="10" y2="' + (h - 22) + '" stroke="#5a6170" visibility="hidden"/>';
    charts['qq-step'] = { a: a, b: b, x0: F.l, x1: w - F.r, w: w, say: function (d) { var c = B.filter(function (k) { return k[0] <= d && d <= k[1]; })[0]; return c && '<b>' + day(iso(c[0])) + ' to ' + day(iso(c[1])) + '</b><br>' + usd(c[2], 1) + run(c[1]); } };
    $('qq-step-note').textContent = 'Change ' + (n === 1 ? 'every week' : n === 4 ? 'every four weeks' : n === 13 ? 'every quarter' : 'every half year') + ', newest ' + usd(B[0][2], 1) + ':';
    $('qq-hist-note').textContent = (S.kind === 'total' ? 'Everything on the Fed’s books, loans and gold included: monthly until 2002, weekly since. ' : 'The Fed has published this by kind every week since December 2002. ') + (S.kind === 'total' && !yr ? 'The jump before QE1 in late 2008 was emergency loans, not bond buying. ' : '') + (yr && S.kind !== 'total' ? 'Changes over 160% are cut at the top. ' : '');
  }

  /* ---------- 3. kinds, 4. programs ---------- */
  function kinds() {
    var n = S.d.now, s = S.d.sp, p = n.plan, b = n.bought, u = n.due;
    table('qq-kinds', ['What the Fed holds', 'Now', 'Week', '4 weeks', '13 weeks', 'Year', 'Since ' + day(n.since, false), '<At its highest'], n.rows.map(function (r) { return '<tr' + (r.k === 'total' ? ' class="tot"' : '') + '><th class="n">' + esc(r.n) + '</th><td>' + usd(r.bn) + '</td><td>' + cash(r.w1) + '</td><td>' + cash(r.w4) + '</td><td>' + cash(r.w13) + '</td><td>' + cash(r.y1) + '</td><td>' + cash(r.since) + '</td><td class="l mut">' + usd(r.peak[0]) + ', ' + mon(r.peak[1]) + '</td></tr>'; }).concat('<tr class="bench"><th class="n">S&amp;P 500<small>the yardstick</small></th><td class="mut"></td><td>' + pct(s.w1) + '</td><td>' + pct(s.w4) + '</td><td>' + pct(s.w13) + '</td><td>' + pct(s.y1) + '</td><td></td><td></td></tr>'));
    var c = n.cap, t = [];
    if (p.live) t.push('The plan from ' + day(p.from, false) + ' to ' + day(p.to, false) + ': ' + (p.reserve ? usd(p.reserve) + ' of extra bills and ' : '') + usd(p.reinvest || 0) + ' of bills in place of mortgage bonds that were paid back. ' + usd(p.done || 0) + ' is done' + (p.next ? '; the next purchase is on ' + day(p.next) + (ok(p.next_max) ? ', up to ' + usd(p.next_max) : '') : '') + '.');
    t.push(b.n ? 'Bought in the last seven days: ' + usd(b.week) + '.' : 'Nothing was bought in the last seven days' + (b.last[0] ? '; the last purchase was ' + usd(b.last[1]) + ' on ' + day(b.last[0], false) : '') + '.');
    if (ok(u.d30)) t.push(usd(u.d30) + ' of its Treasuries come due in 30 days and ' + usd(u.d365) + ' in a year. ' + (c.treas == null ? 'No part of that rolls off: since ' + day(c.from) + ' all of it is replaced.' : 'Up to ' + usd(c.treas) + ' a month may roll off.'));
    t.push('Mortgage bonds change by ' + usd(n.mbs_month, 1) + ' a month' + (c.mbs == null && n.mbs_month < 0 ? ', and bills take their place.' : '.'));
    $('qq-plan').textContent = t.join(' ');
  }
  function progs() {
    var mv = function (v, n, u) { return '<td>' + (ok(v) ? tone(v, sg(v, n) + u) : NODATA) + '</td>'; };
    table('qq-prog', ['Program', '<From and to', 'Months', 'Fed holdings,<br>start and end', 'Change', 'A month', 'S&amp;P 500', 'Its worst fall<br>on the way', '30-year yield,<br>points', 'Dollar', 'Gold', 'S&amp;P 500 in the<br>year after it ended'], S.d.programs.slice().reverse().map(function (p) {
      return '<tr><th class="n">' + dot(p.k) + esc(p.n) + '<small>' + esc(p.size) + '. ' + esc(p.t) + ' <a href="' + esc(p.u) + '" target="_blank" rel="noopener">Source</a></small></th><td class="l">' + day(p.a) + '<small>' + (p.open ? 'still running' : 'to ' + day(p.b)) + '</small></td><td>' + Math.max(1, p.months) + '</td><td>' + tn(p.own0) + '<small>' + tn(p.own1) + '</small></td><td>' + cash(p.chg) + '</td><td>' + (ok(p.month) ? cash(p.month) : '<span class="mut">too new</span>') + '</td>' + mv(p.spx, 1, '%') + mv(p.fall, 1, '%') + mv(p.y30, 2, '') + mv(p.usd, 1, '%') + mv(p.gold, 1, '%') + (p.open || !ok(p.after) ? '<td class="mut">not over</td>' : mv(p.after, 1, '%')) + '</tr>'; }));
    var q = S.d.programs.filter(function (p) { return p.k === 'QE'; }), t = S.d.programs.filter(function (p) { return p.k === 'QT'; }), up = function (l, k) { return l.filter(function (p) { return p[k] > 0; }).length; };
    $('qq-prog-note').textContent = 'The S&P 500 rose during ' + up(q, 'spx') + ' of ' + q.length + ' QE programs and ' + up(t, 'spx') + ' of ' + t.length + ' QT programs. The 30-year yield rose during ' + up(q, 'y30') + ' of ' + q.length + ' QE programs: it usually fell before QE began, not while it ran. Prices leave dividends out.';
    table('qq-caps', ['From', 'Treasuries, limit', 'Mortgage bonds, limit', 'Treasuries,<br>what really left', 'Mortgage bonds,<br>what really left'], S.d.caps.slice().reverse().map(function (c) { var m = function (v) { return ok(v) ? usd(v) : c.treas == null ? 'nothing may roll off' : 'none'; }; return '<tr><th class="n">' + day(c.from) + '</th><td>' + m(c.treas) + '</td><td>' + (c.treas == null ? 'replaced with bills' : m(c.mbs)) + '</td><td>' + (ok(c.did_treas) ? cash(c.did_treas) : NODATA) + '</td><td>' + (ok(c.did_mbs) ? cash(c.did_mbs) : NODATA) + '</td></tr>'; }));
  }

  /* ---------- 5. is QE next: the 30-year yield, and every sign as a row of light below it ---------- */
  function next() {
    var d = S.d, x = d.next, h = S.h, p = unpack(h.y30.t, h.y30.v), b = p[p.length - 1][0], a = Math.max(from(S.span2, b), p[0][0]), small, N = {};
    x.signs.forEach(function (s) { N[s.k] = s; });
    $('qq-next-sub').textContent = 'read on ' + day(x.d);
    $('qq-steps').innerHTML = [['Not in sight', 'your sign dark'], ['First signs', 'your sign lit but inflation high, or markets under stress with inflation low'], ['QE likely', 'your sign lit and inflation low']].map(function (q, i) { return '<div class="qq-step' + (i === x.level ? ' on s' + i : '') + '"><b>' + q[0] + (i === x.level ? ', now' : '') + '</b>' + q[1] + '</div>'; }).join('');
    $('qq-why').innerHTML = x.why.concat(x.flag[0] ? [] : 'Your sign would light if the 30-year fell to about ' + x.need.to.toFixed(2) + '% within eight weeks, a fall of ' + x.need.drop.toFixed(2) + ' points.', x.chance).map(function (t) { return '<li>' + esc(t) + '</li>'; }).join('');
    chips('qq-span2', [['1962-01-01', 'The start']].concat(SPANS), S.span2, function (k) { S.span2 = k; next(); });
    $('qq-y-name').innerHTML = '<b>30-year Treasury yield</b><span>newest ' + p[p.length - 1][1].toFixed(2) + '%, ' + day(x.d) + '; ' + sg(at(p, b, 20)[1] - at(p, b - 365, 20)[1], 2) + ' points on the year</span>';
    keys('qq-y-key', ['QE', 'QT', 'TW', 'RES'].map(function (k) { return [K[k][0], K[k][1], '', 1]; }).concat([['a sign lit', HIT, '', 1], ['no figures yet', '#22252c', '', 1]]));
    var el = $('qq-y'), w = Math.max(300, el.clientWidth || 900); small = w < 700;
    var l = small ? 46 : 214, rows = ['y30', '*'].concat(x.signs.slice(1).filter(function (s) { return !s.none; }).map(function (s) { return s.k; })), rh = small ? 27 : 17, ph = small ? 240 : 320, H = ph + 8 + rows.length * rh + 24;
    size(el, H); el.style.height = H + 'px';
    var q = p.filter(function (z) { return z[0] >= a; }), g = range(q.map(function (z) { return z[1]; })), F = frame(el, a, b, w, ph, g[0], g[1], { l: l, t: 30, u: 6, f: function (y) { return y + '%'; }, names: 1 }), out = F.out.replace(/<text x="[\d.]+" y="\d+" text-anchor="middle">\d{4}<\/text>/g, '').replace(/<text x="[\d.]+" y="\d+" text-anchor="middle">[A-Z][a-z]{2}( '\d\d)?<\/text>/g, '');
    out += '<path d="' + path(thin(q, w), F.X, F.Y) + '" fill="none" stroke="' + INK + '" stroke-width="1.9" stroke-linejoin="round"/>';
    var lit = {}; rows.forEach(function (k) { lit[k] = k === '*' ? h.levels.map(function (z) { return [num(z[0]), num(z[1]) + 1, z[2]]; }) : h.lit[k].map(function (z) { return [num(z[0]), num(z[1]) + 1]; }); });
    rows.forEach(function (k, i) {
      var y = ph + 8 + i * rh, by = small ? y + 14 : y + 3, bh = 11, n = k === '*' ? 'All together' : N[k].n, s0 = k === '*' ? num('1970-01-02') : num(h.since[k] || iso(b));
      out += '<text class="r" x="' + (small ? 2 : l - 8) + '" y="' + (small ? y + 10 : y + 12) + '" text-anchor="' + (small ? 'start' : 'end') + '">' + esc(n) + '</text>';
      var x0 = F.X(Math.min(b, Math.max(a, s0)));
      if (x0 > l + 1) out += '<rect x="' + l + '" y="' + by + '" width="' + (x0 - l).toFixed(1) + '" height="' + bh + '" fill="#22252c"/>';
      out += '<rect x="' + x0.toFixed(1) + '" y="' + by + '" width="' + Math.max(0, w - 12 - x0).toFixed(1) + '" height="' + bh + '" fill="#14171d"/>';
      lit[k].forEach(function (z) { var q0 = Math.max(a, z[0]), q1 = Math.min(b, z[1]); if (q1 < a || q0 > b) return; out += '<rect x="' + F.X(q0).toFixed(1) + '" y="' + by + '" width="' + Math.max(1.4, F.X(q1) - F.X(q0)).toFixed(1) + '" height="' + bh + '" fill="' + (k === '*' && z[2] === 1 ? '#8a6526' : HIT) + '"/>'; });
    });
    d.starts.forEach(function (s) { var z = num(s[1]); if (z <= a) return; var m = F.X(z).toFixed(1); (small ? rows.map(function (k, i) { return [ph + 20 + i * rh, ph + 35 + i * rh]; }) : [[ph + 6, H - 22]]).forEach(function (y) { out += '<line x1="' + m + '" x2="' + m + '" y1="' + y[0] + '" y2="' + y[1] + '" stroke="' + K[s[2]][1] + '" stroke-width="1.5"/>'; }); });
    el.innerHTML = out + axis(a, b, w, l, 12, H - 7, F.X) + '<line class="cur" y1="30" y2="' + (H - 22) + '" stroke="#5a6170" visibility="hidden"/>';
    charts['qq-y'] = { a: a, b: b, x0: l, x1: w - 12, w: w, say: function (t, y) { var v = at(p, t, 20), i = Math.floor((y - ph - 8) / rh), k = rows[i], on = function (k1) { return lit[k1].filter(function (z) { return z[0] - 3 <= t && t <= z[1] + 3; })[0]; }, c = rows.filter(function (k1) { return k1 !== '*' && on(k1); }); return v && '<b>' + day(iso(v[0])) + '</b><br>30-year ' + v[1].toFixed(2) + '%' + run(v[0]) + (k ? '<br>' + (k === '*' ? 'All together: ' + ['not in sight', 'first signs', 'QE likely'][(on(k) || [0, 0, 0])[2]] : esc(N[k].n) + ': ' + (on(k) ? 'lit' : t < num(h.since[k] || '2100-01-01') ? 'no figures yet' : 'dark')) : '') + '<br>' + c.length + (c.length === 1 ? ' sign' : ' signs') + ' lit'; } };
    $('qq-y-note').textContent = 'Each row below the yield is one sign, bright on the days its rule was true; upright lines are the days the Fed started. All together is dim for first signs and bright for QE likely. The 20-year yield stands in before ' + mon(d.stand_in[0]) + ' and from ' + mon(d.stand_in[1]) + ' to early 2006, when no 30-year was sold.';
  }

  /* ---------- 6. his sign ---------- */
  function dumps() {
    var h = S.d.his, o = h.before, T = { QE: 'good', RES: '', none: 'bad', open: 'no' };
    $('qq-his-sub').textContent = h.n + ' since 2008: ' + h.led + ' led to QE or Twist, ' + h['false'] + ' to nothing';
    $('qq-his').textContent = h.say + ' With the sign lit, QE began within a year on ' + h.p_lit + ' of 100 days; with it dark, on ' + h.p_dark + '; on any day, ' + h.p_any + '. It was lit before all four QE programs and before Twist.';
    table('qq-dumps', ['The dump', 'Yield at<br>the first day', 'Lowest<br>reached', 'Most it fell in<br>eight weeks', 'Fed’s rate', 'Core PCE<br>inflation', '<What came within a year', '<How long after'], h.rows.slice().reverse().map(function (z) { return '<tr><th class="n">' + day(z.a) + (z.a === z.b ? '' : '<small>to ' + day(z.b) + '</small>') + '</th><td>' + z.y.toFixed(2) + '%</td><td>' + z.low.toFixed(2) + '%</td><td>' + tone(z.most, sg(z.most, 2)) + '</td><td>' + z.rate.toFixed(2) + '%</td><td>' + (ok(z.infl) ? z.infl.toFixed(1) + '%' : NODATA) + '</td><td class="l">' + tag(z.kind === 'QE' ? z.to : z.kind === 'RES' ? 'bill purchases, not QE' : z.kind === 'open' ? 'the year is not over' : 'nothing: false alarm', ' ' + T[z.kind]) + '</td><td class="l mut">' + (ok(z.wk) ? wk(z.wk) : '') + '</td></tr>'; }));
    $('qq-his-note').textContent = 'With inflation low (core PCE at 2.25% or less) there were ' + h.n_low + ' dumps: ' + h.led_low + ' led to QE or Twist and ' + h.false_low + ' to nothing. With inflation high, the dumps of 2022 and 2023 led to nothing. That split was chosen after seeing the record, so take it as an explanation more than a test. Moving the same lights to random dates did as well in ' + h.luck + ' of 100 tries, but with only four QE programs and Twist, nobody can be certain. Before QE existed (' + o.from + ' to 2007), ' + o.cut + ' of ' + o.n + ' dumps were followed by a lower Fed rate within half a year, against ' + o.any + ' of 100 on any day.';
  }

  /* ---------- 7. the signs, 8. the crises ---------- */
  function signs() {
    var x = S.d.next, L = x.signs.filter(function (s) { return S.grp === '*' || (S.grp === '!' ? s.lit : s.g === S.grp); }), rank = { helps: 0, cash: 1, always: 2, few: 3, no: 4 };
    L = L.slice().sort(function (a, b) { return (b.k === 'y30') - (a.k === 'y30') || (b.lit && !b.none) - (a.lit && !a.none) || rank[a.w] - rank[b.w]; });
    chips('qq-groups', [['*', 'Every sign'], ['!', 'Lit now']].concat(Object.keys(GR).slice(1).map(function (g) { return [g, GR[g]]; })), S.grp, function (k) { S.grp = k; signs(); });
    $('qq-signs-sub').textContent = x.lit + ' of ' + x.of + ' lit now, lit ones first';
    var st = S.d.starts;
    table('qq-signs', ['Sign', '<Today', 'Reads', '<Its record', 'Lit before<br>QE and Twist', 'Lit before<br>bill purchases', 'QE within a year<br>when lit', 'when<br>dark', 'False<br>alarms'].concat(st.map(function (s) { return s[0] + '<br>weeks before'; })), L.map(function (s) {
      return '<tr' + (s.k === 'y30' ? ' class="bench"' : '') + '><th class="n">' + esc(s.n) + '<small>' + esc(s.how) + '</small></th><td class="l">' + (s.none ? tag('no data', ' no') : s.lit ? tag(s.on ? 'lit' : 'lit, last true ' + day(s.last, false), ' bad') : tag('dark')) + '</td><td>' + (s.v == null ? NODATA : esc(s.v.replace('-', '−'))) + '</td><td class="l">' + tag(V[s.w][0], V[s.w][1]) + '</td><td>' + (s.of ? s.hit + ' of ' + s.of : NODATA) + '</td><td>' + (s.of_res ? s.hit_res + ' of ' + s.of_res : NODATA) + '</td><td>' + (ok(s.p_lit) ? s.p_lit + ' of 100' : NODATA) + '</td><td class="mut">' + (ok(s.p_dark) ? s.p_dark : 'no data') + '</td><td>' + s['false'] + ' of ' + s.fresh + '</td>' + st.map(function (q) { return lead(s.weeks[q[0]]); }).join('') + '</tr>'; }));
    var o = S.d.order;
    $('qq-signs-note').textContent = 'Which came first, by the middle number of weeks before QE or Twist: ' + o.map(function (q) { return q[0] + ' ' + q[1]; }).join(', ') + '. A sign stays lit for six months after it was last true, because the Fed has taken weeks to months to act. Helped means QE came within a year clearly more often when it was lit than on any day. A false alarm is a fresh light after which neither QE, Twist nor bill purchases came within a year.';
  }
  function lead(v) { return '<td>' + (v == null ? NODATA : v === 0 ? '<span class="mut">dark</span>' : v > 52 ? 'over a year' : v) + '</td>'; }
  function crises() {
    var c = S.d.crises, x = S.d.next;
    table('qq-crises', ['Sign'].concat(c.map(function (q) { return esc(q.n) + '<br>the Fed acted ' + day(q.d) + '<br>' + esc(q.t); })), x.signs.filter(function (s) { return !s.none || s.of; }).map(function (s) { return '<tr' + (s.k === 'y30' ? ' class="bench"' : '') + '><th class="n">' + esc(s.n) + '</th>' + c.map(function (q) { var v = q.w[s.k]; return '<td>' + (v == null ? NODATA : v === 0 ? '<span class="mut">dark</span>' : v > 52 ? 'over a year' : wk(v)) + '</td>'; }).join('') + '</tr>'; }));
  }

  /* ---------- 9. forced or by choice, 10. QT ---------- */
  function forced() {
    var x = S.d.next, f = x.forced, w = f.weeks;
    $('qq-forced').textContent = f.say + ' Three or more first stood lit ' + Object.keys(w).map(function (k) { return (w[k] > 52 ? 'over a year' : wk(w[k])) + ' before the ' + k.replace('bills', 'purchases'); }).join(', ') + '.';
    table('qq-cash', ['Cash sign', '<Today', 'Reads'], x.signs.filter(function (s) { return ['repo', 'res', 'rrp', 'srf'].indexOf(s.k) >= 0; }).sort(function (a, b) { return b.lit - a.lit; }).map(function (s) { return '<tr><th class="n">' + esc(s.n) + '<small>' + esc(s.how) + '</small></th><td class="l">' + tag(s.lit ? 'lit' : 'dark', s.lit ? ' bad' : '') + '</td><td>' + esc(s.v) + '</td></tr>'; }));
    $('qq-choice').textContent = 'Every QE so far began with markets falling or the economy weak, inflation at about 2% or lower and the Fed’s rate at 1.25% or lower. How often QE followed within a year, by how this page would have read on the day, since 2008 and with no QE running:';
    table('qq-levels', ['The page read', 'Days', 'QE within<br>a year', 'Bill purchases<br>within a year'], x.levels.map(function (q, i) { return '<tr><th class="n">' + ['Not in sight', 'First signs', 'QE likely'][i] + (i === x.level ? '<small>today</small>' : '') + '</th><td>' + q.days.toLocaleString('en-US') + '</td><td>' + (ok(q.qe) ? q.qe + ' of 100' : NODATA) + '</td><td>' + (ok(q.res) ? q.res + ' of 100' : NODATA) + '</td></tr>'; }).reverse());
  }
  function qt() {
    var q = S.d.qt;
    $('qq-qt-sub').textContent = q.lit + ' of ' + q.tests.length + ' conditions are true today';
    $('qq-qt-say').textContent = q.say;
    table('qq-qt-tests', ['What stood before both QT programs', '<Today', 'Reads'], q.tests.slice().sort(function (a, b) { return b.on - a.on; }).map(function (t) { return '<tr><th class="n">' + esc(t.n) + '</th><td class="l">' + tag(t.on ? 'true' : 'not true', t.on ? ' bad' : '') + '</td><td>' + esc(t.v) + '</td></tr>'; }));
    table('qq-qt', ['Day', 'Fed’s rate', 'Change in<br>six months', 'Core PCE<br>inflation', 'Unemployment', 'Bank reserves,<br>share of assets', 'Reverse<br>repo', 'Repo over the Fed’s range,<br>most days of 20 lately', 'S&amp;P 500 under<br>its high'], q.rows.map(function (r) { return '<tr' + (r.what === 'now' ? ' class="bench"' : '') + '><th class="n">' + esc(r.n) + '<small>' + day(r.d) + '</small></th><td>' + r.rate.toFixed(2) + '%</td><td>' + tone(r.hike, sg(r.hike, 2)) + '</td><td>' + r.infl.toFixed(1) + '%</td><td>' + r.un.toFixed(1) + '%</td><td>' + (ok(r.res) ? r.res.toFixed(1) + '%' : NODATA) + '</td><td>' + (ok(r.rrp) ? usd(r.rrp) : NODATA) + '</td><td>' + (ok(r.over) ? r.over : NODATA) + '</td><td>' + (ok(r.fall) ? sg(r.fall) + '%' : NODATA) + '</td></tr>'; }));
  }

  /* ---------- 11. other central banks ---------- */
  function world() {
    var w = S.d.world, h = S.h.world;
    if (!w || !h) { $('s-world').hidden = true; return; }
    var y0 = +h.m[0].slice(0, 4) * 12 + +h.m[0].slice(5, 7) - 1, p = h.v.map(function (v, i) { var m = y0 + i; return [Date.UTC(Math.floor(m / 12), m % 12 + 1, 0) / 864e5, v]; }), yr = S.w === 'year', q = yr ? year(p, 1) : p, b = p[p.length - 1][0];
    $('qq-w-sub').textContent = usd(w.total.usd * 1000) + ' in ' + w.rows.length + ' banks, ' + mon(w.total.d + '-01') + ', ' + sg(w.total.y1) + '% on a year; ' + w.down + ' shrinking, ' + w.up + ' growing';
    chips('qq-w-view', [['level', 'Dollars'], ['year', 'Change on a year']], S.w, function (k) { S.w = k; world(); });
    keys('qq-w-key', [['All twelve together' + (yr ? ', change on a year' : ''), INK, yr ? sg(q[q.length - 1][1]) + '%' : usd(p[p.length - 1][1])]].concat(['QE', 'QT'].map(function (k) { return ['the Fed in ' + k, K[k][1], '', 1]; })));
    line('qq-w', q, q[0][0], b, { zero: 1, axis: yr ? function (y) { return y + '%'; } : tn, tip: yr ? function (v) { return sg(v) + '% on a year'; } : function (v) { return usd(v); } });
    table('qq-world', ['Central bank', 'Balance sheet', 'Six months,<br>own money', 'Year,<br>own money', 'Under its highest', '<Direction'], [w.rows[0]].concat(w.rows.slice(1).sort(function (a, c) { return c.usd - a.usd; })).map(function (r) { return '<tr' + (r.a === 'US' ? ' class="bench"' : '') + '><th class="n">' + esc(r.n) + '<small>' + mon(r.d + '-01') + '</small></th><td>' + usd(r.usd) + '</td><td>' + pct(r.m6) + '</td><td>' + pct(r.y1) + '</td><td>' + (r.peak === 0 ? 'at its highest' : sg(r.peak) + '%') + '<small>' + mon(r.pk + '-01') + '</small></td><td class="l">' + tag({ down: 'shrinking', up: 'growing', flat: 'steady' }[r.k], r.k === 'down' ? ' bad' : r.k === 'up' ? ' good' : '') + '</td></tr>'; }));
  }

  function method() {
    $('qq-method').innerHTML = '<ul><li><b>What counts as QE:</b> new money for long bonds, whatever the Fed calls it. Short bills bought to keep cash in the banks are shown as reserve purchases. Twist swapped short bonds for long ones without new money. The Fed’s own dates come first; if its holdings say something else for a month, the page follows the holdings.</li>' +
      '<li><b>Your sign:</b> the 30-year yield down over eight weeks by at least one and a half times its normal eight-week move of the five years before.</li>' +
      '<li><b>The test:</b> every rule is a round number set once. Each day is read only with what had been published by then, so inflation counts about two months late. A day counts from 2008 on, when no QE was running and the year after it is over.</li>' +
      '<li><b>What it can’t prove:</b> there have been four QE programs and Twist, two QT programs and three rounds of bill purchases. That is enough to see a pattern, not to be sure of one.</li>' +
      '<li><b>It never says buy.</b> Whether a buy is open is decided by your Copp, dollar and crisis rules alone.</li>' +
      '<li><b>Sources:</b> ' + S.d.sources.map(function (s) { return '<a href="' + esc(s[1]) + '" target="_blank" rel="noopener">' + esc(s[0]) + '</a>'; }).join('; ') + '; ICE BofA spreads; Yahoo for stocks, the dollar and gold.</li></ul>';
  }

  function get(p) { return fetch(p + '?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function draw() { hist(); next(); world(); }
  function start() {
    Promise.all([get('/data/qe-qt.json'), get('/data/qe-qt/history.json')]).then(function (z) {
      S.d = z[0]; S.h = z[1];
      now(); kinds(); progs(); dumps(); signs(); crises(); forced(); qt(); method(); draw();
      document.documentElement.setAttribute('data-qq-ready', '1');
      var el = location.hash && document.getElementById(location.hash.slice(1)); if (el) el.scrollIntoView();
    }).then(null, function (e) { $('qq-status').textContent = 'The figures could not be read just now (' + e.message + '). They are tried again when you reload.'; document.documentElement.setAttribute('data-qq-ready', 'error'); });
    document.addEventListener('pointermove', hover); document.addEventListener('scroll', function () { tip(null); }, true);
    var w = window.innerWidth, wait; window.addEventListener('resize', function () { if (window.innerWidth === w || !S.d) return; w = window.innerWidth; clearTimeout(wait); wait = setTimeout(draw, 200); });
  }
  window.JHQeQt = { state: S, draw: draw };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
