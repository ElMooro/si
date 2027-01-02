<<<<<<< HEAD
/* jh-money-markets.js 1.0.0 — money-markets.html. Reads data/money-markets.json (scripts/money_markets/run.py, every day) and one small file of
=======
/* jh-money-markets.js 1.0.0 — money-markets.html. Reads data/money-markets.json (justhodl-money-markets, every day) and one small file of
>>>>>>> origin/main
   history per line, data/money-markets/h/<id>.json (dates as steps of days since 1970).
   Khalid, 2027-01-01: "build an engine and page that track money markets. And have that in my desktop app and phone app".
   Names and newest figures stand in a strip above each chart, never over a line.
   jh-reskin-skip: the line colours were checked for colour-blind readers and lose that when remapped. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BASE = '/data/money-markets', C = ['#3987e5', '#d95926', '#199e70', '#c98500', '#9085e9'], GREY = '#8a91a0', INK = '#e8ebf1';
  var HEAT = ['#14171d', '#7a3c16', '#d4641f', '#ffb27d'];
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var CR = [['1998', '1998', 'Russia and the LTCM fund'], ['2008', '2008', 'the financial crisis'], ['2019', '2019', 'repo ran short of cash'], ['2020', '2020', 'the Covid crash']];
  var S = { doc: null, h: {}, id: 'repo', view: 'level', span: '1996-01-01', grp: '*', curve: '*', spike: '*' };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function sg(v, n) { if (!ok(v)) return '–'; var a = Math.abs(v).toFixed(n == null ? 1 : n); return (+a === 0 ? '' : v < 0 ? '−' : '+') + a; }
  function pct(v, n) { return ok(v) ? sg(v, n) + '%' : '–'; }
  function cash(v, n) { var a = Math.abs(v), m = v < 0 ? '−$' : '$'; return a >= 1000 ? m + (a / 1000).toFixed(2) + ' trillion' : m + a.toFixed(n == null ? (a < 100 ? 1 : 0) : n) + ' billion'; }
  function fig(v, u) { return !ok(v) ? '–' : u === '%' ? (v < -.004 ? '−' : '') + Math.abs(v).toFixed(2) + '%' : u === 'bp' ? (v < 0 ? '−' : '') + Math.abs(v / 100).toFixed(2) + ' points' : u === '$bn' ? cash(v) : v.toFixed(1); }
  function axis(v, u) { var a = Math.abs(v), m = v < 0 ? '−' : ''; return u === '$bn' ? m + '$' + (a >= 1000 ? +(a / 1000).toFixed(2) + 'tn' : +a.toFixed(1) + 'bn') : u === 'bp' ? m + (a / 100).toFixed(2) : u === '%' ? m + +a.toFixed(2) + '%' : m + +a.toFixed(2); }
  function chg(v, c) { return !ok(v) ? '<span class="mut">–</span>' : '<span class="' + (Math.abs(v) < .005 ? 'mut' : v > 0 ? 'up' : 'dn') + '">' + (c === '%' ? pct(v) : c === '$bn' ? (v > 0 ? '+' : v < 0 ? '−' : '') + '$' + Math.abs(v).toFixed(1) + 'bn' : c === 'bp' ? sg(v / 100, 2) : sg(v, 2)) + '</span>'; }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function when(d) { var t = new Date(d); return isNaN(t) ? '–' : t.toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', year: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Chicago time'; }
  function num(d) { return Date.parse(d + 'T00:00:00Z') / 864e5; }
  function iso(x) { return new Date(Math.round(x) * 864e5).toISOString().slice(0, 10); }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function row(id) { return S.doc.rows.filter(function (x) { return x.id === id; })[0]; }
  function newest(id) { var r = row(id); return r ? fig(r.v, r.u) : ''; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="mk-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function keys(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="mk-key"><i' + (x[3] ? ' class="b"' : '') + ' style="background:' + x[1] + '"></i>' + esc(x[0]) + (x[2] ? ' <b>' + esc(x[2]) + '</b>' : '') + '</span>'; }).join(''); }
  function tip(html, e) {
    var t = $('mk-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function spark(v, cls) {
    var a = (v || []).filter(ok); if (a.length < 3) return '';
    var lo = Math.min.apply(null, a), hi = Math.max.apply(null, a), w = 110, h = 24, p = '', up = false;
    v.forEach(function (y, k) { if (!ok(y)) { up = false; return; } p += (up ? 'L' : 'M') + (1 + k / (v.length - 1) * (w - 2)).toFixed(1) + ' ' + (2 + (hi - y) / ((hi - lo) || 1) * (h - 4)).toFixed(1); up = true; });
    return '<svg class="' + (cls || 'mk-spark') + '" viewBox="0 0 ' + w + ' ' + h + '" preserveAspectRatio="none" aria-hidden="true"><path d="' + p + '" fill="none" stroke="' + C[0] + '" stroke-width="1.6" vector-effect="non-scaling-stroke"/></svg>';
  }

  /* ---------- files ---------- */
  function get(p) { return fetch(BASE + p + '?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function hist(id) {
    if (!S.h[id]) S.h[id] = get('/h/' + id + '.json').then(function (q) { var x = 0; q.p = q.t.map(function (s, k) { x = k ? x + s : s; return [x, q.v[k]]; }); return q; });
    return S.h[id];
  }
  function all(ids) { return Promise.all(ids.map(function (i) { return hist(i).then(null, function () { return null; }); })); }
  function at(p, x, most) { var a = 0, b = p.length - 1; if (b < 0 || p[0][0] > x) return null; while (a < b) { var m = (a + b + 1) >> 1; if (p[m][0] <= x) a = m; else b = m - 1; } return x - p[a][0] <= (most || 45) ? p[a] : null; }
  function year(q) {
    /* an amount in percent, a rate in points, both against the same day a year earlier */
    var money = q.u === '$bn';
    return q.p.map(function (z) { var b = at(q.p, z[0] - 365, 40); return b && (!money || b[1] > 5) ? [z[0], money ? 100 * (z[1] / b[1] - 1) : z[1] - b[1]] : null; }).filter(Boolean);
  }

  /* ---------- a line chart: L = [{n, c, p: [[day, value]], u, w, step}] between two days, one scale ---------- */
  var charts = {};
  function steps(a, b, n) { var s = (b - a) / n || 1, p = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), m = s / p, q = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p, o = []; for (var v = Math.ceil(a / q) * q; v <= b + 1e-9; v += q) o.push(Math.round(v * 1e6) / 1e6); return o; }
  function plot(id, L, a, b, o) {
    o = o || {};
    var el = $(id), w = Math.max(300, el.clientWidth || 900), h = Math.max(90, el.clientHeight || 330), l = 58, r = 14, t = 12, u = 24, out = '', v = [];
    el.setAttribute('viewBox', '0 0 ' + w + ' ' + h);
    L = L.filter(function (x) { return x.p && x.p.length; }).map(function (x) { return Object.assign({}, x, { q: x.p.filter(function (z) { return z[0] >= a && z[0] <= b; }) }); });
    L.forEach(function (x) { x.q.forEach(function (z) { v.push(z[1]); }); });
    if (!v.length) { el.innerHTML = '<text x="' + w / 2 + '" y="' + h / 2 + '" text-anchor="middle">No figures in these years</text>'; delete charts[id]; return; }
    var lo = v.reduce(function (m, z) { return Math.min(m, z); }, Infinity), hi = v.reduce(function (m, z) { return Math.max(m, z); }, -Infinity);
    if (o.zero) { lo = Math.min(0, lo); hi = Math.max(0, hi); }
    if (o.cap) { hi = Math.min(hi, o.cap); lo = Math.max(lo, -o.cap); }
    if (hi === lo) { hi += 1; lo -= 1; }
    var pad = (hi - lo) * .05; hi += pad; if (!(o.zero && lo === 0)) lo -= pad;
    var X = function (d) { return l + (d - a) / Math.max(1, b - a) * (w - l - r); }, Y = function (y) { return t + (hi - Math.max(lo, Math.min(hi, y))) / (hi - lo) * (h - t - u); };
    if (o.rec && S.rec) S.rec.forEach(function (q) { var x0 = Math.max(a, q[0]), x1 = Math.min(b, q[1]); if (x1 > x0) out += '<rect x="' + X(x0) + '" y="' + t + '" width="' + (X(x1) - X(x0)) + '" height="' + (h - t - u) + '" fill="#8a91a0" opacity=".16"/>'; });
    if (o.band) { var top = o.band[0].filter(function (z) { return z[0] >= a; }), bot = o.band[1].filter(function (z) { return z[0] >= a; }), st = function (q) { return q.map(function (z, k) { return (k ? 'H' + X(z[0]).toFixed(1) + 'V' : X(z[0]).toFixed(1) + ' ') + Y(z[1]).toFixed(1); }).join(''); }; out += '<path d="M' + st(top) + 'L' + st(bot.slice().reverse()) + 'Z" fill="#8a91a0" opacity=".2"/>'; }
    steps(lo, hi, h < 160 ? 3 : 5).forEach(function (y) { out += '<line class="' + (y === 0 ? 'z' : 'g') + '" x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(y) + '" y2="' + Y(y) + '"/><text x="' + (l - 6) + '" y="' + (Y(y) + 4) + '" text-anchor="end">' + esc(axis(y, o.u || L[0].u)) + '</text>'; });
    var ya = +iso(a).slice(0, 4), yb = +iso(b).slice(0, 4), room = Math.max(3, Math.floor((w - l - r) / 62));
    if (yb - ya <= 2) { var n = (yb - ya) * 12 + +iso(b).slice(5, 7) - +iso(a).slice(5, 7), ev = Math.max(1, Math.ceil(n / room)); for (var k = 1; k <= n; k += ev) { var mm = +iso(a).slice(5, 7) - 1 + k, x0 = Date.UTC(ya, mm, 1) / 864e5; if (x0 <= b) out += '<text x="' + Math.min(w - 24, Math.max(l + 10, X(x0))) + '" y="' + (h - 7) + '" text-anchor="middle">' + MON[mm % 12] + (mm % 12 === 0 || k === 1 ? " '" + String(ya + Math.floor(mm / 12)).slice(2) : '') + '</text>'; } }
    else { var e2 = Math.max(1, Math.ceil((yb - ya) / room)); for (var y2 = ya + 1; y2 <= yb; y2++) if (y2 % e2 === 0) out += '<text x="' + Math.min(w - 18, X(Date.UTC(y2, 0, 1) / 864e5)) + '" y="' + (h - 7) + '" text-anchor="middle">' + y2 + '</text>'; }
    L.forEach(function (x) {
      /* more points than pixels: keep each pixel's first, lowest, highest and last, so no spike is lost */
      var p = '', last = null, q = x.q, gap = x.gap || 100;
      if (q.length > 2.5 * w) { var g = [], c = null, f = function () { if (c) { c.sort(function (m, n) { return m[1] - n[1]; }); var s = [c[0], c[c.length - 1]].concat(c.filter(function (z) { return z.e; })); s.sort(function (m, n) { return m[0] - n[0]; }); g = g.concat(s); } }, px = null; q.forEach(function (z, k) { var i = Math.floor(X(z[0])), y = [z[0], z[1]]; if (i !== px) { if (c) c[c.length - 1].e = 1; f(); c = []; y.e = 1; px = i; } c.push(y); if (k === q.length - 1) y.e = 1; }); f(); q = g; }
      q.forEach(function (z) { var on = last != null && z[0] - last <= gap; p += !on ? 'M' + X(z[0]).toFixed(1) + ' ' + Y(z[1]).toFixed(1) : x.step ? 'H' + X(z[0]).toFixed(1) + 'V' + Y(z[1]).toFixed(1) : 'L' + X(z[0]).toFixed(1) + ' ' + Y(z[1]).toFixed(1); last = z[0]; });
      out += '<path d="' + p + '" fill="none" stroke="' + x.c + '" stroke-width="' + (x.w || 1.8) + '" stroke-linejoin="round"/>';
    });
    el.innerHTML = out + '<line class="cur" y1="' + t + '" y2="' + (h - u) + '" stroke="#5a6170" visibility="hidden"/>';
    charts[id] = { a: a, b: b, x0: l, x1: w - r, w: w, L: L };
  }
  function hover(e) {
    var s = near(e, 'svg.mk-svg'), c = s && charts[s.id], z = near(e, '[data-tip]');
    if (z) { tip(z.getAttribute('data-tip'), e); return; }
    if (!c) { tip(null); return; }
    var r = s.getBoundingClientRect(), f = ((e.clientX - r.left) * c.w / r.width - c.x0) / (c.x1 - c.x0);
    if (f < 0 || f > 1) { tip(null); return; }
    if (c.pts) { var b = null; c.pts.forEach(function (p) { if (!b || Math.abs(p[0] - f) < Math.abs(b[0] - f)) b = p; }); tip('<b>' + esc(b[1]) + '</b>' + b[2].map(function (q) { return '<br><i style="background:' + q[1] + '"></i>' + esc(q[0]) + ' ' + fig(q[2], '%'); }).join(''), e); return; }
    var d = Math.round(c.a + f * (c.b - c.a)), q = s.querySelector('.cur'), x = c.x0 + f * (c.x1 - c.x0), top = null;
    var got = c.L.map(function (l) { var v = at(l.p, d, l.gap || 100); if (v && (top == null || v[0] > top)) top = v[0]; return v; });
    if (top == null) { tip(null); return; }
    q.setAttribute('x1', x); q.setAttribute('x2', x); q.setAttribute('visibility', 'visible');
    tip('<b>' + day(iso(top)) + '</b>' + c.L.map(function (l, k) { var v = got[k]; return v ? '<br><i style="background:' + l.c + '"></i>' + esc(l.n) + ' ' + (l.f ? l.f(v[1]) : fig(v[1], l.u)) : ''; }).join(''), e);
  }

  /* ---------- 1. now ---------- */
  var STATE = ['#3987e5', '#c98500', '#d95926'], LV = ['usual', 'raised', 'high', 'extreme'];
  function now() {
    var d = S.doc, late = d.sources.filter(function (x) { return !x.ok; }).map(function (x) { return x.name; });
    $('mk-status').textContent = 'Read again ' + when(d.generated_at) + '. Newest overnight rates: ' + day(d.as_of) + '.' + (late.length ? ' No answer today, kept from before: ' + late.join(', ') + '.' : '');
    $('mk-head').innerHTML = '<i style="background:' + STATE[d.now.state] + '"></i>' + esc(d.read.head) + '.';
    $('mk-now-sub').textContent = d.now.lit + ' of ' + d.now.n + ' warning signs lit; ' + ['calm', 'tighter than usual', 'short of cash'][d.now.state] + ' since ' + day(d.now.since);
    $('mk-say').innerHTML = d.read.say.map(function (x) { return '<dt>' + esc(x[0]) + '</dt><dd>' + esc(x[1]) + '</dd>'; }).join('');
    $('mk-lamps').innerHTML = d.signs.slice().sort(function (a, b) { return a.ended - b.ended || b.l - a.l; }).map(function (s) {
      return '<button type="button" class="mk-lamp l' + s.l + (s.ended ? ' off' : '') + '" data-id="' + s.id + '"><b>' + esc(s.n) + '</b><em><i></i>' + (s.ended ? 'ended ' + mon(s.d) : LV[s.l]) + '</em><span>' + fig(s.v, s.u) + ', usual ' + fig(s.usual, s.u) + '</span></button>'; }).join('');
    var T = [['repo', 'Overnight repo'], ['ff', 'Banks lending overnight'], ['b13', '3-month Treasury bill'], ['b52', '1-year Treasury bill'], ['fin90', 'Banks’ paper, 90 days'], ['a230', 'Second-tier paper, 30 days'], ['cpout', 'Commercial paper outstanding'], ['mmf', 'Money market funds'], ['yg', 'What government money funds earn'], ['res', 'Bank reserves at the Fed'], ['rrp', 'Cash parked at the Fed overnight'], ['window', 'Discount window loans']];
    $('mk-tiles').innerHTML = T.map(function (x) { var r = row(x[0]); return !r ? '' : '<button type="button" class="mk-tile" data-id="' + x[0] + '"><b>' + x[1] + '</b><strong>' + fig(r.v, r.u) + '</strong><span>' + chg(ok(r.w1) ? r.w1 : r.m1, r.c) + (ok(r.w1) ? ' on the week' : ' on the month') + '</span><span>' + chg(r.y1, r.c) + ' on the year</span>' + spark(r.spark, 'sp') + '</button>'; }).join('');
    ['mk-tiles', 'mk-lamps'].forEach(function (i) { $(i).onclick = function (e) { var t = near(e, '[data-id]'); if (t) pick(t.getAttribute('data-id'), true); }; });
  }

  /* ---------- 2. the board ---------- */
  function board() {
    var d = S.doc, G = [], p = d.sp;
    d.rows.forEach(function (x) { if (G.indexOf(x.g) < 0) G.push(x.g); });
    chips('mk-groups', [['*', 'Everything'], ['!', 'Big moves today']].concat(G.map(function (g) { return [g, g]; })), S.grp, function (k) { S.grp = k; board(); });
    var show = d.rows.filter(function (x) { return S.grp === '*' || (S.grp === '!' ? d.moved.indexOf(x.id) >= 0 : x.g === S.grp); }), last = null;
    var when1 = function (x) { return x.f === 'M' ? mon(x.d) : day(x.d, false); };
    $('mk-board').innerHTML = '<table class="mk-t"><thead><tr><th class="n">Line</th><th>Now</th><th>On the last<br>figure</th><th>Week</th><th>Month</th><th>Year</th><th>The last year</th><th>Place in<br>ten years</th><th>Figure of</th></tr></thead><tbody>' +
      '<tr class="bench"><th class="n">S&amp;P 500<small>the yardstick, without dividends</small></th><td class="mut">–</td><td>' + chg(p.p, '%') + '</td><td>' + chg(p.w1, '%') + '</td><td>' + chg(p.m1, '%') + '</td><td>' + chg(p.y1, '%') + '</td><td>' + spark(p.spark) + '</td><td class="mut">–</td><td class="mut">' + day(p.d, false) + '</td></tr>' +
      show.map(function (x) { var h = x.g !== last ? '<tr class="grp"><th colspan="9">' + esc(x.g) + '</th></tr>' : ''; last = x.g; return h + '<tr data-go="' + x.id + '"><th class="n">' + esc(x.n) + (x.big ? ' <span class="mk-tag bad">big move</span>' : '') + (x.say ? '<small>' + esc(x.say) + '</small>' : '') + '</th><td>' + fig(x.v, x.u) + '</td><td>' + chg(x.p, x.c) + '</td><td>' + chg(x.w1, x.c) + '</td><td>' + chg(x.m1, x.c) + '</td><td>' + chg(x.y1, x.c) + '</td><td>' + spark(x.spark) + '</td><td><span class="mk-meter"><i style="left:' + (x.rank10 * .8).toFixed(0) + 'px"></i></span>' + x.rank10 + '</td><td class="mut">' + when1(x) + '</td></tr>'; }).join('') +
      (show.length ? '' : '<tr><th class="n">No big move on the newest day<small>A big move is more than four times what a line usually moves in a day.</small></th><td colspan="8"></td></tr>') + '</tbody></table>';
  }

  /* ---------- 3. history ---------- */
  var MAIN = [['repo', 'Overnight repo'], ['ff', 'Federal funds'], ['b13', '3-month bill'], ['b52', '1-year bill'], ['fin90', 'Banks’ paper, 90 days'], ['s_repo', 'Repo stress'], ['s_cp', 'Bank paper stress'], ['s_tier2', 'Weaker companies'], ['cpout', 'Commercial paper owed'], ['mmf', 'Money funds'], ['res', 'Bank reserves'], ['rrp', 'Reverse repo'], ['window', 'Discount window'], ['ted', 'TED spread']];
  function chart() {
    var id = S.id;
    return all([id, 'sp']).then(function (z) {
      if (id !== S.id || !z[0]) return;
      var q = z[0], sp = z[1], money = q.u === '$bn', p = S.view === 'year' ? year(q) : q.p, yr = S.view === 'year' && p.length > 1, short = S.view === 'year' && !yr, p = yr ? p : q.p, b = Math.max(num(S.doc.as_of), q.p[q.p.length - 1][0]), a = Math.max(num(S.span), p.length ? p[0][0] : 0), u = yr ? (money ? '%y' : q.u === 'bp' ? 'bp' : 'pt') : q.u;
      if (b - q.p[q.p.length - 1][0] > 500) b = q.p[q.p.length - 1][0];
      if (a > b - 400) a = p.length ? p[0][0] : b - 400;
      var f = yr ? function (v) { return money ? pct(v) : sg(q.u === 'bp' ? v / 100 : v, 2) + ' points'; } : null;
      plot('mk-svg', [{ n: q.n, c: C[0], p: p, u: q.u, w: 1.9, f: f, gap: 100 }], a, b, { rec: 1, zero: yr || q.u === 'bp' || money, cap: yr && money ? 200 : 0, u: yr && !money && q.u !== 'bp' ? 'pt' : yr && money ? '%' : q.u });
      if (sp) plot('mk-sp', [{ n: 'S&P 500, change on a year', c: INK, p: sp.p, u: '%', w: 1.5, f: pct }], a, b, { rec: 1, zero: 1, cap: 60, u: '%' });
      chips('mk-pick', MAIN, id, function (k) { pick(k); });
      chips('mk-view', [['level', 'The figure itself'], ['year', 'Change on a year']], S.view, function (k) { S.view = k; chart(); });
      chips('mk-span', [['1950-01-01', 'The start'], ['1996-01-01', '1996'], ['2007-01-01', '2007'], ['2019-01-01', '2019'], [iso(num(S.doc.as_of) - 366), 'A year']], S.span, function (k) { S.span = k; chart(); });
      var n = q.p[q.p.length - 1];
      $('mk-name').innerHTML = '<b>' + esc(q.n) + '</b><span>' + (q.p.length ? 'newest ' + fig(n[1], q.u) + ', ' + day(iso(n[0])) + '; starts ' + mon(iso(q.p[0][0])) : '') + '</span>';
      keys('mk-key', [[yr ? q.n + ', change on a year' : q.n, C[0], yr && p.length ? f(p[p.length - 1][1]) : fig(n[1], q.u)], ['US recession', '#3a3d45', '', 1]]);
      $('mk-hist-note').textContent = (short ? 'This line is not a year old yet, so it shows the figure itself. ' : '') + (q.say ? q.say + ' ' : '') + 'Source: ' + q.src + '.' + (q.u === 'bp' ? ' In percentage points.' : '');
      $('mk-more').value = id;
    });
  }
  function pick(id, go) { S.id = id; if (go) $('s-hist').scrollIntoView({ behavior: 'smooth' }); return chart(); }
  function others() {
    var G = {}; S.doc.lines.forEach(function (x) { (G[x[3]] = G[x[3]] || []).push(x); });
    $('mk-more').innerHTML = Object.keys(G).map(function (g) { return '<optgroup label="' + esc(g) + '">' + G[g].map(function (x) { return '<option value="' + x[0] + '">' + esc(x[1]) + ', since ' + x[4].slice(0, 4) + '</option>'; }).join('') + '</optgroup>'; }).join('');
    $('mk-more').onchange = function () { pick(this.value); };
  }

  /* ---------- 4. overnight ---------- */
  function overnight() {
    var d = S.doc, b = d.band, c = d.corridor, el = $('mk-lad'), w = Math.max(320, el.clientWidth || 900), small = w < 620;
    $('mk-over-sub').textContent = day(b.d);
    /* names over and under the line in turn, moved apart so that none covers another */
    var P = [['Reverse repo floor', b.rrpr, GREY], ['Cheapest 1% of repo', b.cheap, C[2]], ['Federal funds', b.ff, C[1]], ['Paid on reserves', b.iorb, GREY], ['Repo (SOFR)', b.repo, C[0]], ['Dearest 1% of repo', b.dear, C[3]]].filter(function (x) { return ok(x[1]); }).sort(function (x, y) { return x[1] - y[1]; });
    var v = P.map(function (x) { return x[1]; }).concat(b.top, b.bot), lo = Math.min.apply(null, v) - .03, hi = Math.max.apply(null, v) + .03, X = function (y) { return 16 + (y - lo) / (hi - lo) * (w - 32); }, H = small ? 34 : 118, mid = H / 2, out = '';
    el.setAttribute('viewBox', '0 0 ' + w + ' ' + H); el.style.height = H + 'px';
    out += '<rect x="' + X(b.bot) + '" y="' + (mid - 9) + '" width="' + (X(b.top) - X(b.bot)) + '" height="18" rx="4" fill="#8a91a0" opacity=".25"/><line x1="8" x2="' + (w - 8) + '" y1="' + mid + '" y2="' + mid + '" stroke="#2a2f3a"/>';
    keys('mk-lad-key', small ? P.map(function (x) { return [x[0], x[2], x[1].toFixed(2) + '%', 1]; }).concat([['the Fed’s range', '#33363d', b.bot.toFixed(2) + '% to ' + b.top.toFixed(2) + '%', 1]]) : []);
    if (small) { P.forEach(function (x) { out += '<circle cx="' + X(x[1]) + '" cy="' + mid + '" r="6" fill="' + x[2] + '" stroke="#000" stroke-width="2"/>'; }); P = []; }
    var wide = function (s) { return s.length * 6.3 + 8; }, rows = [[], []];
    P.forEach(function (x, k) {
      var up = k % 2 === 0, t = x[0] + ' ' + x[1].toFixed(2) + '%', ww = wide(t), cx = Math.max(ww / 2 + 2, Math.min(w - ww / 2 - 2, X(x[1]))), lane = up ? 0 : 1, l = rows[lane], e = l.length ? l[l.length - 1] : -1e9;
      if (cx - ww / 2 < e) cx = Math.min(w - ww / 2 - 2, e + ww / 2);
      rows[lane].push(cx + ww / 2);
      var off = 34, y = up ? mid - off : mid + off + 8;
      out += '<path d="M' + X(x[1]) + ' ' + (mid + (up ? -6 : 6)) + 'L' + cx + ' ' + (up ? y + 4 : y - 12) + '" stroke="#3a404d" fill="none"/><circle cx="' + X(x[1]) + '" cy="' + mid + '" r="6" fill="' + x[2] + '" stroke="#000" stroke-width="2"/><text x="' + cx + '" y="' + y + '" text-anchor="middle">' + esc(t) + '</text>';
    });
    if (!small) out += '<text class="m" x="' + X(b.bot) + '" y="' + (H - 4) + '" text-anchor="start">Fed’s range ' + b.bot.toFixed(2) + '% to ' + b.top.toFixed(2) + '%</text>';
    el.innerHTML = out;
    var z = function (k) { return c.d.map(function (x, i) { return [num(x), c[k][i]]; }).filter(function (q) { return ok(q[1]); }); }, L = [{ n: 'Dearest 1% of repo', c: C[3], p: z('dear'), u: '%', w: 1.2, gap: 12 }, { n: 'Repo (SOFR)', c: C[0], p: z('repo'), u: '%', w: 2.1, gap: 12 }, { n: 'Federal funds', c: C[1], p: z('ff'), u: '%', w: 1.7, gap: 12 }];
    plot('mk-cor', L, num(c.d[0]), num(c.d[c.d.length - 1]), { band: [z('top'), z('bot')], u: '%' });
    keys('mk-cor-key', L.map(function (x) { return [x.n, x.c, fig(x.p[x.p.length - 1][1], '%')]; }).concat([['the Fed’s range', '#33363d', '', 1]]));
    curve();
  }
  function curve() {
    var q = S.doc.curve, names = { 1: 'overnight', 7: '7 days', 15: '15 days', 28: '4 weeks', 30: '30 days', 42: '6 weeks', 56: '8 weeks', 60: '60 days', 90: '90 days', 91: '3 months', 119: '17 weeks', 182: '6 months', 364: '1 year' };
    chips('mk-curve-pick', [['*', 'Everyone today']].concat(q.lines.map(function (x, i) { return [String(i), x.n]; })), S.curve, function (k) { S.curve = k; curve(); });
    var one = S.curve === '*' ? null : q.lines[+S.curve];
    var L = one ? [['Now', C[0], 'now'], ['A month ago', C[2], 'm1'], ['A year ago', GREY, 'y1']].map(function (x) { return { n: x[0], c: x[1], x: one.x, y: one[x[2]] }; }) : q.lines.map(function (x, i) { return { n: x.n, c: C[i], x: x.x, y: x.now }; });
    var el = $('mk-curve'), w = Math.max(300, el.clientWidth || 600), h = Math.max(200, el.clientHeight || 250), l = 58, r = 18, t = 12, u = 24, v = [], far = Math.max.apply(null, L.map(function (x) { return Math.max.apply(null, x.x); })), sc = function (d) { return Math.sqrt(d) / Math.sqrt(far); };
    L.forEach(function (x) { x.y.forEach(function (y) { if (ok(y)) v.push(y); }); });
    var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v), pad = (hi - lo) * .08 || .1; lo -= pad; hi += pad;
    var X = function (d) { return l + 6 + sc(d) * (w - l - r - 6); }, Y = function (y) { return t + (hi - y) / (hi - lo) * (h - t - u); }, out = '', lastx = -99;
    el.setAttribute('viewBox', '0 0 ' + w + ' ' + h);
    steps(lo, hi, 5).forEach(function (y) { out += '<line class="g" x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(y) + '" y2="' + Y(y) + '"/><text x="' + (l - 6) + '" y="' + (Y(y) + 4) + '" text-anchor="end">' + axis(y, '%') + '</text>'; });
    (far > 100 ? [1, 7, 28, 91, 182, 364] : [1, 7, 15, 30, 60, 90]).forEach(function (d) { var x = X(d), n = { 1: '1 day', 7: '1 wk', 15: '15 d', 28: '4 wk', 30: '30 d', 60: '60 d', 90: '90 d', 91: '3 mo', 182: '6 mo', 364: '1 yr' }[d]; if (x - lastx < 36) return; lastx = x; out += '<text x="' + Math.min(w - 20, x) + '" y="' + (h - 7) + '" text-anchor="middle">' + n + '</text>'; });
    L.forEach(function (x) { var p = '', on = false; x.y.forEach(function (y, k) { if (!ok(y)) return; p += (on ? 'L' : 'M') + X(x.x[k]).toFixed(1) + ' ' + Y(y).toFixed(1); on = true; }); out += '<path d="' + p + '" fill="none" stroke="' + x.c + '" stroke-width="2"/>'; x.y.forEach(function (y, k) { if (ok(y)) out += '<circle cx="' + X(x.x[k]).toFixed(1) + '" cy="' + Y(y).toFixed(1) + '" r="4" fill="' + x.c + '" stroke="#0b0c0f" stroke-width="2"/>'; }); });
    el.innerHTML = out;
    var D = []; L.forEach(function (x) { x.x.forEach(function (d) { if (D.indexOf(d) < 0) D.push(d); }); });
    charts['mk-curve'] = { x0: l + 6, x1: w - r, w: w, pts: D.map(function (d) { return [sc(d), names[d] || d + ' days', L.map(function (x) { var k = x.x.indexOf(d); return k >= 0 && ok(x.y[k]) ? [x.n, x.c, x.y[k]] : null; }).filter(Boolean)]; }).filter(function (x) { return x[2].length; }) };
    keys('mk-curve-key', L.map(function (x) { return [x.n, x.c]; }));
  }

  /* ---------- 5. spikes ---------- */
  function spikes() {
    var d = S.doc, N = {}; d.signs.forEach(function (s) { N[s.k] = s; });
    $('mk-spike-sub').textContent = d.n_spikes + ' since 1998';
    chips('mk-spike-pick', [['*', 'Newest']].concat(d.signs.map(function (s) { return [s.k, { repo: 'Repo', tail: 'Dearest repo', ff: 'Federal funds', cp: 'Bank paper', tier2: 'Weaker companies', abcp: 'Loan-backed paper', bill: 'Rush into bills', bill4: '4-week bill', ted: 'TED spread', cpout: 'Paper shrinking', mmf: 'Rush into funds', window: 'Discount window', fedrepo: 'Fed repo', swaps: 'Dollar swaps' }[s.k] || s.n]; })), S.spike, function (k) { S.spike = k; spikes(); });
    var L = S.spike === '*' ? d.spikes : d.biggest[S.spike] || [];
    $('mk-spikes').innerHTML = '<table class="mk-t"><thead><tr><th class="n">' + (S.spike === '*' ? 'Newest first' : 'The five biggest') + '</th><th>Worst day</th><th>It stood at</th><th>Usual then</th><th class="l">How far</th><th class="l">Calendar</th><th class="l">How long</th></tr></thead><tbody>' + L.map(function (x) {
      return '<tr data-go="s_' + x.k + '"><th class="n">' + esc(x.n) + '</th><td>' + day(x.d) + '</td><td>' + fig(x.v, x.u) + '</td><td class="mut">' + fig(x.usual, x.u) + '</td><td class="l"><span class="mk-tag' + (x.l > 1 ? ' bad' : '') + '">' + LV[x.l] + '</span></td><td class="l mut">' + (x.turn || '') + '</td><td class="l mut">' + (x.a === x.b ? 'one reading' : day(x.a, x.a.slice(0, 4) !== x.b.slice(0, 4)) + ' to ' + day(x.b)) + (x.on ? ', still on' : '') + '</td></tr>'; }).join('') + (L.length ? '' : '<tr><th class="n">None</th><td colspan="6"></td></tr>') + '</tbody></table>';
  }

  /* ---------- 6. commercial paper and CDs, 7. money funds, 8. the Fed ---------- */
  function bars(id, rows, top, f) { $(id).innerHTML = rows.map(function (x) { return '<div class="mk-bar"><span>' + esc(x[0]) + '</span><div>' + x[1].map(function (q) { return '<i><b style="width:' + Math.max(0, 100 * q[0] / top).toFixed(1) + '%;background:' + q[1] + '"></b></i>'; }).join('') + '</div><span>' + f(x) + '</span></div>'; }).join(''); }
  function paper() {
    var d = S.doc.cp, r = row('cpout'), top = 0;
    $('mk-cp-sub').textContent = cash(r.v) + ' of paper outstanding, ' + pct(r.y1) + ' on a year, ' + day(d.d);
    d.new.rows.forEach(function (x) { top = Math.max(top, x[1], x[2]); });
    $('mk-new-sub').textContent = 'average of five days to ' + day(d.new.d, false);
    keys('mk-new-key', [['Now', C[0], '', 1], ['A year ago', '#4a515e', '', 1]]);
    bars('mk-new', d.new.rows.map(function (x) { return [x[0], [[x[1], C[0]], [x[2], '#4a515e']], x[1], x[2]]; }), top, function (x) { return '$' + x[2].toFixed(1) + 'bn, was ' + x[3].toFixed(1); });
    return all(['cpfin', 'cpab', 'cpnf', 's_tier2', 's_abcp', 'b13', 'nd3', 'nd12', 'cd3', 'm3']).then(function (z) {
      var b = num(S.doc.as_of), L = [[z[0], 'Banks and lenders'], [z[1], 'Backed by loans'], [z[2], 'Companies']].map(function (x, i) { return { n: x[1], c: C[i], p: x[0].p, u: '$bn' }; });
      plot('mk-cp', L, num('2001-01-01'), b, { zero: 1, rec: 1 });
      keys('mk-cp-key', L.map(function (x) { return [x.n, x.c, cash(x.p[x.p.length - 1][1])]; }));
      L = [{ n: 'Second-tier companies', c: C[1], p: z[3].p, u: 'bp' }, { n: 'Paper backed by loans', c: C[2], p: z[4].p, u: 'bp' }];
      plot('mk-gap', L, num('1997-01-01'), b, { zero: 1, rec: 1, cap: 620 });
      keys('mk-gap-key', L.map(function (x) { return [x.n, x.c, fig(x.p[x.p.length - 1][1], 'bp')]; }));
      L = [{ n: '3-month Treasury bill', c: GREY, p: z[5].p, u: '%', w: 1.3 }, { n: '3-month bank CDs (to 2013)', c: C[0], p: z[8].p, u: '%' }, { n: '3-month bank money, OECD', c: C[3], p: z[9].p, u: '%' }, { n: 'Savers’ 1-year CD', c: C[1], p: z[7].p, u: '%' }, { n: 'Savers’ 3-month CD', c: C[2], p: z[6].p, u: '%' }];
      plot('mk-cd', L, num('1996-01-01'), b, { zero: 1, rec: 1 });
      keys('mk-cd-key', L.map(function (x) { return [x.n, x.c, /2013/.test(x.n) ? '' : fig(x.p[x.p.length - 1][1], '%')]; }));
    });
  }
  function funds() {
    var f = S.doc.funds, p = f.sp, H = f.hold, bn = function (v) { return chg(ok(v) ? v : null, '$bn'); };
    $('mk-f-sub').textContent = cash(f.net) + ' in ' + f.n + ' funds at the end of ' + mon(f.m + '-01') + ', funds kept for a fund family’s own use included';
    $('mk-flows').innerHTML = '<table class="mk-t"><thead><tr><th class="n">Funds</th><th>Week to<br>' + day(f.week, false) + '</th><th>4 weeks</th><th>13 weeks</th><th>12 months</th><th>Assets, newest<br>weekly count</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500<small>the yardstick, percent</small></th><td>' + chg(p.w1, '%') + '</td><td>' + chg(p.w4, '%') + '</td><td>' + chg(p.w13, '%') + '</td><td>' + chg(p.m12, '%') + '</td><td class="mut">–</td></tr>' +
      f.board.map(function (x) { return '<tr data-go="' + ({ government: 'mmg', prime: 'mmp' }[x.id] || 'mmf') + '"><th class="n">' + esc(x.name) + '</th><td>' + bn(x.w1) + '</td><td>' + bn(x.w4) + '</td><td>' + bn(x.w13) + '</td><td>' + bn(x.m12) + '</td><td>' + cash(x.level) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('mk-hold-sub').textContent = 'billions, ' + mon(f.m + '-01') + ', and the change on a year';
    bars('mk-hold', H.map(function (x) { return [x[0], [[x[1], C[0]]], x[1], x[3]]; }), H[0][1], function (x) { return '$' + x[2].toLocaleString('en-US') + 'bn' + (ok(x[3]) ? ', ' + sg(x[3], 0) : ''); });
    bars('mk-lent', f.lent.map(function (x) { return [x[0], [[x[1], C[2]]], x[1]]; }), f.lent[0][1], function (x) { return '$' + x[2].toFixed(0) + 'bn'; });
    bars('mk-bare', f.unsecured[1].map(function (x) { return [x[0], [[x[1], C[1]]], x[1]]; }), f.unsecured[1][0][1], function (x) { return '$' + x[2].toFixed(1) + 'bn'; });
    $('mk-types').innerHTML = '<table class="mk-t"><thead><tr><th class="n">Kind of fund</th><th>Assets</th><th>Earns, before<br>its own fee</th><th>Average days<br>to run</th><th>Can turn to cash<br>in a day</th></tr></thead><tbody>' + f.types.map(function (x) { return '<tr><th class="n">' + esc(x.t) + '<small>' + x.n + ' funds</small></th><td>' + cash(x.net) + '</td><td>' + fig(x.yield, '%') + '</td><td>' + x.days + '</td><td>' + x.cash + '%</td></tr>'; }).join('') + '</tbody></table>';
  }
  function fed() {
    $('mk-fed-sub').textContent = 'reserves ' + newest('res') + ', ' + day(row('res').d);
    return all(['res', 'rrp', 'tga', 'window', 'fedrepo', 'swaps']).then(function (z) {
      var b = num(S.doc.as_of), L = [[z[0], 'Bank reserves'], [z[1], 'Parked overnight (reverse repo)'], [z[2], 'The Treasury’s account']].map(function (x, i) { return { n: x[1], c: C[i], p: x[0].p, u: '$bn', w: i === 1 ? 1.2 : 1.8 }; });
      plot('mk-res', L, num('1996-01-01'), b, { zero: 1, rec: 1 }); keys('mk-res-key', L.map(function (x) { return [x.n, x.c, cash(x.p[x.p.length - 1][1])]; }));
      L = [[z[3], 'Discount window'], [z[4], 'Repo'], [z[5], 'Dollars to central banks abroad']].map(function (x, i) { return { n: x[1], c: [C[0], C[3], C[2]][i], p: x[0].p, u: '$bn' }; });
      plot('mk-aid', L, num('1996-01-01'), b, { zero: 1, rec: 1 }); keys('mk-aid-key', L.map(function (x) { return [x.n, x.c, cash(x.p[x.p.length - 1][1])]; }));
    });
  }

  /* ---------- 9. abroad ---------- */
  function world() {
    var d = S.doc, A = d.abroad, by = {}, up = A.filter(function (x) { return x.y > .05; }).length;
    A.forEach(function (c) { if (c.c === 'EA') d.euro.forEach(function (e) { by[e] = c; }); else by[c.c] = c; });
    $('mk-w-sub').textContent = A.length + ' markets; short money costs more than a year ago in ' + up;
    var best = function (c) { return ok(c.m3) ? [c.m3, '3 months', c.md] : [c.over, 'overnight', c.od]; };
    if (window.JHWorldMap && !$('mk-map').getAttribute('data-jwm-key')) window.JHWorldMap.mount($('mk-map'), {
      key: 'money-markets', title: 'What short money costs, on the map', noneWord: 'no rate', source: 'central banks and the OECD',
      layers: [
        { key: 'rate', label: 'What it costs now', kind: 'seq', span: 10, title: '3-month money, or overnight where no 3-month rate exists', unit: '%', legend: function (v) { return v.toFixed(0) + '%'; }, value: function (i) { var c = by[i]; if (!c) return null; var b = best(c); return ok(b[0]) ? { v: b[0], text: b[0].toFixed(1), note: '· ' + b[1] + ', ' + mon(b[2]) } : null; } },
        { key: 'year', label: 'Against a year ago', kind: 'div', span: 1.5, title: 'Change on a year, percentage points', unit: '', legend: function (v) { return sg(v, 1); }, value: function (i) { var c = by[i]; return c && ok(c.y) ? { v: c.y, text: sg(c.y, 1), note: '· points on a year' } : null; } },
        { key: 'gap', label: 'Above its central bank', kind: 'div', span: 1, title: '3-month rate less the policy rate, against its usual distance, points', unit: '', legend: function (v) { return sg(v, 1); }, value: function (i) { var c = by[i]; return c && ok(c.gap) && ok(c.usual) ? { v: c.gap - c.usual, text: sg(c.gap - c.usual, 1), note: '· ' + sg(c.gap, 2) + ' now, usual ' + sg(c.usual, 2) } : null; } }
      ],
      countries: function () { return Object.keys(by); },
      columns: function () { return [{ k: 'p', label: 'Central bank', get: function (i) { return (by[i] || {}).policy; }, text: function (v) { return fig(v, '%'); } }, { k: 'o', label: 'Overnight', get: function (i) { return (by[i] || {}).over; }, text: function (v) { return fig(v, '%'); } }, { k: 'm', label: '3 months', get: function (i) { return (by[i] || {}).m3; }, text: function (v) { return fig(v, '%'); } }, { k: 'y', label: 'On a year', get: function (i) { return (by[i] || {}).y; }, text: function (v) { return sg(v, 2); } }]; },
      tip: function (i) { var c = by[i]; return c ? [['Central bank', fig(c.policy, '%')], ['Overnight', fig(c.over, '%')], ['3 months', fig(c.m3, '%')], ['On a year', sg(c.y, 2) + ' points']] : []; },
      sheet: function (i) { var c = by[i]; return c ? '<p>' + esc(c.n) + ': the central bank’s rate is ' + fig(c.policy, '%') + ', overnight money costs ' + fig(c.over, '%') + ' and three months ' + fig(c.m3, '%') + '. Tap its row in the table below for the history.</p>' : ''; },
      status: function () { return 'The euro countries share one money market.'; }
    });
    var ty = function (f, dd) { return dd ? '<small>' + (f === 'M' ? 'monthly, ' + mon(dd) : day(dd, false)) + '</small>' : ''; };
    $('mk-land').innerHTML = '<table class="mk-t"><thead><tr><th class="n">Market</th><th>Central bank’s<br>rate</th><th>Overnight</th><th>3 months</th><th>On a year</th><th>Above its<br>central bank</th><th>Usual</th><th class="l"></th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500<small>the yardstick, percent on a year</small></th><td colspan="3"></td><td>' + chg(d.sp.y1, '%') + '</td><td colspan="3"></td></tr>' + A.map(function (c) {
      return '<tr data-go="' + (c.mid || c.oid) + '"><th class="n">' + esc(c.n) + (c.bank ? '<small>' + esc(c.bank) + '</small>' : '') + '</th><td>' + (c.c === 'USA' ? d.band.bot.toFixed(2) + ' to ' + d.band.top.toFixed(2) + '%' : fig(c.policy, '%')) + ty('D', c.pd) + '</td><td>' + fig(c.over, '%') + ty(c.overf || 'D', c.od) + '</td><td>' + fig(c.m3, '%') + ty(c.m3f || 'D', c.md) + '</td><td>' + chg(c.y, 'pt') + '</td><td>' + (ok(c.gap) ? sg(c.gap, 2) : '<span class="mut">–</span>') + '</td><td class="mut">' + (ok(c.usual) ? sg(c.usual, 2) : '–') + '</td><td class="l">' + (c.tight ? '<span class="mk-tag bad">unusually far above</span>' : '') + '</td></tr>'; }).join('') + '</tbody></table>';
  }

  /* ---------- 10. the test ---------- */
  function test() {
    var d = S.doc, T = d.test, w = T.whole, M = d.months, N = {};
    d.signs.forEach(function (s) { N[s.k] = s; });
    var lead = function (q) { return !q || q.say === 'none' ? ['no data yet', ' no'] : q.say === 'silent' ? ['stayed quiet', ''] : q.say === 'before' ? [q.lead + ' days before', ' good'] : q.lead > 0 ? [q.lead + ' days before', ''] : q.lead === 0 ? ['the same day', ''] : [-q.lead + (q.lead === -1 ? ' day after' : ' days after'), q.say === 'after' ? ' bad' : '']; };
    $('mk-facts').innerHTML = CR.map(function (c) { var q = w.crises[c[0]], z = lead(q); return '<div><span>' + c[1] + ', ' + c[2] + '</span><b>' + (q.say === 'before' ? 'Warned ' + z[0] + '.' : q.say === 'silent' ? 'No warning.' : 'Late: ' + z[0] + '.') + '</b> At the worst, ' + q.lit + ' of ' + q.n + ' signs were lit.</div>'; }).join('');
    /* the grid: one row a sign, one step a month; equal months drawn as one block */
    var el = $('mk-grid'), W = Math.max(320, el.clientWidth || 1000), side = W > 760, l = side ? 300 : 0, rh = side ? 20 : 30, n = M.m.length, cw = (W - l - 4) / n, K = ['*sp', '*all'].concat(d.signs.map(function (s) { return s.k; })), top = 20, out = '', H = top + K.length * rh + 4;
    var col = function (k, i) { if (k === '*sp') { var v = M.sp[i]; if (!ok(v)) return 'none'; var a = Math.min(1, Math.abs(v) / 10); return v >= 0 ? 'rgb(' + [20 + 37 * a, 23 + 112 * a, 29 + 200 * a].map(Math.round) + ')' : 'rgb(' + [20 + 197 * a, 23 + 66 * a, 29 + 9 * a].map(Math.round) + ')'; } if (k === '*all') return HEAT[[0, 1, 3][M.s[i]]]; var c = M.signs[k][i]; return c === '-' ? 'none' : HEAT[+c]; };
    for (var i = 0; i < n; i++) if (M.m[i].slice(5) === '01' && +M.m[i].slice(0, 4) % (W > 760 ? 2 : 5) === 0) out += '<text x="' + Math.min(W - 16, Math.max(l + 14, l + i * cw)) + '" y="12" text-anchor="middle">' + M.m[i].slice(0, 4) + '</text>';
    K.forEach(function (k, r) {
      var y = top + r * rh, name = k === '*sp' ? 'S&P 500, month by month' : k === '*all' ? 'All signs together' : N[k].n, by = side ? y + 2 : y + 15, bh = side ? rh - 4 : 11;
      out += '<text class="r" x="' + (side ? l - 10 : 0) + '" y="' + (side ? y + 14 : y + 11) + '" text-anchor="' + (side ? 'end' : 'start') + '">' + esc(name) + '</text><rect x="' + l + '" y="' + by + '" width="' + (W - l - 4) + '" height="' + bh + '" fill="none" stroke="#1a1d24"/>';
      for (var i = 0; i < n;) { var c = col(k, i), j = i + 1; while (j < n && col(k, j) === c) j++; if (c !== 'none') out += '<rect x="' + (l + i * cw).toFixed(2) + '" y="' + by + '" width="' + ((j - i) * cw + .15).toFixed(2) + '" height="' + bh + '" fill="' + c + '"/>'; i = j; }
    });
    el.setAttribute('viewBox', '0 0 ' + W + ' ' + H); el.style.height = H + 'px'; el.innerHTML = out;
    el.onpointermove = function (e) { var r = el.getBoundingClientRect(), i = Math.floor((e.clientX - r.left - l) / cw), k = K[Math.floor((e.clientY - r.top - top) / rh)]; if (i < 0 || i >= n || !k) { tip(null); return; } var c = k[0] === '*' ? '' : M.signs[k][i]; tip('<b>' + mon(M.m[i] + '-01') + '</b><br>' + (k === '*sp' ? 'S&amp;P 500 ' + pct(M.sp[i]) : k === '*all' ? ['calm', 'tighter than usual', 'short of cash'][M.s[i]] + ', ' + M.lit[i] + ' of ' + M.n[i] + ' signs lit at most' : esc(N[k].n) + ': ' + (c === '-' ? 'no figures yet' : LV[+c])), e); e.stopPropagation(); };
    keys('mk-grid-key', [['usual', HEAT[0], '', 1], ['raised', HEAT[1], '', 1], ['high', HEAT[2], '', 1], ['extreme', HEAT[3], '', 1], ['empty: the figures start later or ended', '#000', '', 1], ['S&P 500: blue up, orange down', '#3987e5', '', 1]]);
    var V = { 'held, luck unlikely': ['Held in both periods', ' good'], 'held, luck possible': ['Held, perhaps luck', ''], 'only before 2011': ['Only before 2011', ''], 'only since 2011': ['Only since 2011', ''], 'no help': ['No help', ' no'], 'one period, leaned right': ['Too short a past', ''], 'one period, no help': ['No help', ' no'], 'too few': ['Too few days', ' no'] };
    var e = function (q) { return q && ok(q.hit) ? '<td>' + Math.round(q.hit) + ' of 100<small>any day: ' + Math.round(q.base) + '</small></td>' : '<td class="mut">too few</td>'; };
    var line = function (n, sub, cr, x, go) { return '<tr' + (go ? ' data-go="' + go + '"' : ' class="bench"') + '><th class="n">' + esc(n) + (sub ? '<small>' + esc(sub) + '</small>' : '') + '</th>' + CR.map(function (c) { var q = cr[c[0]], z = lead(q); return '<td class="l"><span class="mk-tag' + z[1] + '">' + z[0] + '</span>' + (q && ok(q.v) ? '<small>worst ' + fig(q.v, N[x.k].u) + '</small>' : '') + '</td>'; }).join('') + e(x.early) + e(x.late) + '<td class="l"><span class="mk-tag' + V[x.verdict][1] + '">' + V[x.verdict][0] + '</span></td></tr>'; };
    $('mk-crises').innerHTML = '<table class="mk-t"><thead><tr><th class="n">Warning sign</th>' + CR.map(function (c) { return '<th class="l">' + c[1] + '</th>'; }).join('') + '<th>S&amp;P 500 fell 10%<br>within six months,<br>until 2010</th><th>The same,<br>since 2011</th><th class="l">Verdict</th></tr></thead><tbody>' + line('All signs together, short of cash', 'at least four in ten lit, or two in ten with one extreme', w.crises, w) + T.signs.map(function (x) { return line(N[x.k].n, 'since ' + N[x.k].from.slice(0, 4), x.crises, x, 's_' + x.k); }).join('') + '</tbody></table>';
    $('mk-test-note').textContent = 'Each sign is read only with what was known that day. The S&P 500 first stood 10% below its high on ' + day(T.events['1998']) + ', ' + day(T.events['2008']) + ' and ' + day(T.events['2020']) + '; repo spiked on ' + day(T.events['2019']) + '. “Of 100” counts the days a sign was lit that were followed by a further 10% fall within six months, beside the same count for any day. Since 2011 the Fed has lent quickly when cash ran short, and stocks usually rose after stressed days, so a stressed reading explains a bad day better than it predicts the next one.';
  }

  /* ---------- 11. method ---------- */
  function method() {
    var d = S.doc;
    $('mk-method').innerHTML = '<ul><li><b>A warning sign lights up</b> when it stands both a fixed distance and three ordinary swings away from its own middle of the last two years. Four in ten lit, or two in ten with one extreme, reads as short of cash; two in ten as tighter than usual.</li>' +
      '<li><b>Where the past starts:</b> repo in 1998 (a dealers’ survey until April 2018, SOFR since), commercial paper rates in 1997, paper outstanding and the 4-week bill in 2001, dollar swaps in December 2002, the dearest repo loans in April 2018. Treasury bills go back to 1954 and money funds to 1974.</li>' +
      '<li><b>Not free anywhere:</b> daily bank CD rates since June 2013, Libor and its TED spread since January 2022, forward-looking SOFR, what funds pay after their own fee, and the price of swapping other currencies into dollars. Money fund yields and holdings come from SEC filings, so they start late and arrive a month after the fact.</li>' +
      '<li><b>Sources.</b> ' + d.sources.map(function (x) { return esc(x.name) + (x.newest ? ', newest ' + (x.newest.length > 7 ? day(x.newest) : mon(x.newest + '-01')) : '') + (x.ok ? '' : ' (no answer today, kept from before)'); }).join('; ') + '. Recessions: NBER. Fund flows: SEC filings and the ICI.</li></ul>';
  }

  function table(e) { var t = near(e, 'tr[data-go]'); if (t && !near(e, 'a')) pick(t.getAttribute('data-go'), true); }
  function draw() { return Promise.all([chart(), paper(), fed()]); }
  function start() {
    get('.json').then(function (x) {
      S.doc = x;
      var q = (location.hash.match(/^#m=([a-z0-9_A-Z]+)/) || [])[1]; if (q && x.lines.some(function (z) { return z[0] === q; })) S.id = q;
      now(); board(); others(); overnight(); spikes(); funds(); world(); test(); method();
      ['mk-board', 'mk-spikes', 'mk-flows', 'mk-land', 'mk-crises'].forEach(function (id) { $(id).addEventListener('click', table); });
      return hist('rec').then(function (r) { var a = null; S.rec = []; r.p.forEach(function (z, k) { if (z[1] && a == null) a = z[0]; if (a != null && (!z[1] || k === r.p.length - 1)) { S.rec.push([a, z[0]]); a = null; } }); }, function () {}).then(draw).then(function () {
        document.documentElement.setAttribute('data-mk-ready', '1');
        if (location.hash) { var el = q ? $('s-hist') : document.getElementById(location.hash.slice(1)); if (el) el.scrollIntoView(); }
      });
    }).then(null, function (e) { $('mk-status').textContent = 'The figures could not be read just now (' + e.message + '). They are tried again when you reload.'; document.documentElement.setAttribute('data-mk-ready', 'error'); });
    document.addEventListener('pointermove', hover); document.addEventListener('scroll', function () { tip(null); }, true);
    var w = window.innerWidth, wait; window.addEventListener('resize', function () { if (window.innerWidth === w || !S.doc) return; w = window.innerWidth; clearTimeout(wait); wait = setTimeout(function () { overnight(); test(); draw(); }, 200); });
  }
  window.JHMoneyMarkets = { state: S, pick: pick };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
