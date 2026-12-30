/* jh-boom-signs.js 1.0.0 — boom-signs.html. Reads data/boom-signs.json (scripts/boom_signs/run.py, each trading day), data/boom-signs/record.json
   (the tests), history.json (scores since 2000) and metals.json (metals and freight since 1972).
   Khalid, 2026-12-30: "engines and pages that would give us and edge and intel to predict which stocks would.boom"; "more signs of industries booms and busts".
   jh-reskin-skip: blue for good and orange for bad were chosen for colour-blind readers and lose that when remapped. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var BASE = '/data/boom-signs', C1 = '#338ced', C2 = '#e76624', SPC = '#e8ebf1';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var FAM = ['orders', 'price', 'room', 'customers', 'sales', 'stocks'];
  var S = { doc: null, rec: null, hist: null, met: null, sort: 's', more: false, one: null, metal: 'Copper', ser: null, sign: 'on' };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function pct(v, n) { if (!ok(v)) return '–'; var a = Math.abs(100 * v).toFixed(n || 0); return (+a === 0 ? '' : v < 0 ? '−' : '+') + a + '%'; }
  function flat(v, n) { return ok(v) ? (v < 0 && +(100 * v).toFixed(n || 0) !== 0 ? '−' : '') + Math.abs(100 * v).toFixed(n || 0) + '%' : '–'; }
  function pc(v, n) { return '<span class="' + (!ok(v) || Math.abs(v) < .0005 ? 'mut' : v > 0 ? 'up' : 'dn') + '">' + pct(v, n) + '</span>'; }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function link(t) { return '<a href="/chart.html?s=' + encodeURIComponent(t) + '">' + esc(t) + '</a>'; }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function and(l) { return l.length < 2 ? l.join('') : l.slice(0, -1).join(', ') + ' and ' + l[l.length - 1]; }
  function ind(n) { return S.doc.industries.filter(function (x) { return x.n === n; })[0]; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="bs-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function keys(id, list) { $(id).innerHTML = list.map(function (x) { return '<span class="bs-key"><i style="background:' + x[1] + '"></i>' + esc(x[0]) + '</span>'; }).join(''); }
  function tip(html, e) {
    var t = $('bs-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function mix(a, b, t) { return 'rgb(' + a.map(function (v, k) { return Math.round(v + (b[k] - v) * t); }).join(',') + ')'; }
  function heat(s) { if (!ok(s)) return 'transparent'; var d = (s - 50) / 50; return mix([22, 25, 31], d > 0 ? [31, 106, 188] : [184, 74, 14], Math.pow(Math.abs(d), 1.2)); }
  function warm(v, top) { return heat(ok(v) ? 50 + 50 * Math.max(-1, Math.min(1, v / top)) : null); }
  function hc(s) { return '<td class="h"><i style="background:' + heat(s) + (ok(s) ? ';color:#fff' : '') + '">' + (ok(s) ? s : '·') + '</i></td>'; }

  /* ---------- a line chart: lines = [{c, v, w}], months under it ---------- */
  var charts = {};
  function box(id) { var el = $(id), w = Math.max(300, el.clientWidth || 900), h = Math.max(200, el.clientHeight || 340); el.setAttribute('viewBox', '0 0 ' + w + ' ' + h); return { el: el, w: w, h: h }; }
  function steps(a, b, n) { var s = (b - a) / n || 1, p = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), m = s / p, q = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * p, o = []; for (var v = Math.ceil(a / q) * q; v <= b + 1e-9; v += q) o.push(Math.round(v * 1e6) / 1e6); return o; }
  function lines(id, months, L, o) {
    var b = box(id), l = 46, r = o.right ? 46 : 12, t = 14, u = 24, n = months.length, h = '';
    var X = function (k) { return l + k / Math.max(1, n - 1) * (b.w - l - r); };
    var side = { l: L.filter(function (x) { return !x.right; }), r: L.filter(function (x) { return x.right; }) }, Y = {};
    ['l', 'r'].forEach(function (q) {
      if (!side[q].length) return;
      var v = []; side[q].forEach(function (x) { x.v.forEach(function (y) { if (ok(y)) v.push(y); }); });
      var lo = o[q + 'lo'] != null ? o[q + 'lo'] : Math.min.apply(null, v), hi = o[q + 'hi'] != null ? o[q + 'hi'] : Math.max.apply(null, v), log = o[q + 'log'];
      if (o.cap && q === 'l') { hi = Math.min(hi, o.cap); lo = Math.max(lo, -o.cap); }
      if (log) { lo = Math.log(lo); hi = Math.log(hi); }
      if (hi === lo) hi = lo + 1;
      Y[q] = function (y) { y = log ? Math.log(y) : y; return t + (hi - Math.max(lo, Math.min(hi, y))) / (hi - lo) * (b.h - t - u); };
      var T = log ? [12.5, 25, 50, 100, 200, 400, 800, 1600].filter(function (y) { return Math.log(y) >= lo && Math.log(y) <= hi; }) : steps(lo, hi, 5);
      T.forEach(function (y) { if (q === 'l') h += '<line class="' + (y === 0 ? 'z' : 'g') + '" x1="' + l + '" x2="' + (b.w - r) + '" y1="' + Y.l(y) + '" y2="' + Y.l(y) + '"/>'; h += '<text x="' + (q === 'l' ? l - 6 : b.w - r + 6) + '" y="' + (Y[q](y) + 4) + '" text-anchor="' + (q === 'l' ? 'end' : 'start') + '">' + o[q + 'fmt'](y) + '</text>'; });
    });
    var every = Math.max(1, Math.ceil(n / 12 / Math.max(3, Math.floor((b.w - l - r) / 62))));
    months.forEach(function (m, k) { if (m.slice(5) === '01' && +m.slice(0, 4) % every === 0) h += '<text x="' + X(k) + '" y="' + (b.h - 7) + '" text-anchor="middle">' + m.slice(0, 4) + '</text>'; });
    L.forEach(function (x) {
      var p = '', up = false, f = Y[x.right ? 'r' : 'l'];
      x.v.forEach(function (y, k) { if (!ok(y)) { up = false; return; } p += (up ? 'L' : 'M') + X(k).toFixed(1) + ' ' + f(y).toFixed(1); up = true; });
      h += '<path d="' + p + '" fill="none" stroke="' + x.c + '" stroke-width="' + (x.w || 2) + '" stroke-linejoin="round"/>';
    });
    b.el.innerHTML = h + '<line class="cur" y1="' + t + '" y2="' + (b.h - u) + '" stroke="#5a6170" visibility="hidden"/>';
    charts[id] = { n: n, x0: l, x1: b.w - r, w: b.w, months: months, L: L, say: o.say };
  }
  function hover(e) {
    var s = near(e, 'svg.bs-svg'), c = s && charts[s.id], z = near(e, '[data-tip]');
    if (z) { tip(z.getAttribute('data-tip'), e); return; }
    if (!c) { tip(null); return; }
    var r = s.getBoundingClientRect(), k = Math.round(((e.clientX - r.left) * c.w / r.width - c.x0) / (c.x1 - c.x0) * (c.n - 1));
    if (k < 0 || k >= c.n) { tip(null); return; }
    var q = s.querySelector('.cur'), x = c.x0 + k / Math.max(1, c.n - 1) * (c.x1 - c.x0); q.setAttribute('x1', x); q.setAttribute('x2', x); q.setAttribute('visibility', 'visible');
    tip('<b>' + mon(c.months[k]) + '</b>' + c.L.map(function (l) { return ok(l.v[k]) ? '<br><i style="background:' + l.c + '"></i>' + esc(l.n) + ' ' + l.f(l.v[k]) : ''; }).join(''), e);
  }

  /* ---------- what a reading says ---------- */
  function sign(k) { return S.doc.signs[k] || [k, '', '%']; }
  function reading(k, v) {
    var u = sign(k)[2];
    if (!ok(v)) return '';
    if (u === 'x') return v.toFixed(2);
    if (u === 'z') return (v < 0 ? '−' : '+') + Math.abs(v).toFixed(1) + ' against usual';
    if (u === 'share') return Math.round(100 * v) + ' in 100';
    if (u === 'pts') return (v < 0 ? '−' : '+') + Math.abs(100 * v).toFixed(1) + ' points';
    return pct(v, Math.abs(v) < .0995 ? 1 : 0);
  }
  function why(x, good) {
    var seen = {}, l = (good ? x.why : x.why.slice().reverse()).filter(function (w) { var n = sign(w[0])[0].replace(/ (over|for) .*/, ''); if (seen[n]) return false; seen[n] = 1; return good ? w[2] >= 60 : w[2] <= 40; }).slice(0, 2);
    return l.map(function (w) { return sign(w[0])[0].toLowerCase() + ' ' + reading(w[0], w[1]); }).join(', ');
  }

  /* ---------- 1. today ---------- */
  function sure(t) { return Math.abs(t) >= 2.5 ? 'very unlikely to be luck' : Math.abs(t) >= 2 ? 'probably more than luck' : 'could still be luck'; }
  function own(e, k) { return S.doc.test[k][e]; }
  function side(title, list, good) {
    return '<div class="bs-card"><h3>' + title + '</h3><table><thead><tr><th></th><th>Score</th><th class="hs">3 months ago</th><th>Six months</th><th>ETF</th></tr></thead><tbody><tr class="bench"><td>S&amp;P 500<small>the yardstick</small></td><td>–</td><td class="hs">–</td><td>' + pct(S.doc.sp.m6) + '</td><td>' + link('SPY') + '</td></tr>' + list.map(function (x) {
      return '<tr data-s="' + esc(x.n) + '"><td><b>' + esc(x.n) + '</b><small>' + esc(why(x, good)) + '</small></td><td>' + x.s + '</td><td class="hs mut">' + (ok(x.was[1]) ? x.was[1] : '–') + '</td><td>' + pc(x.r.m6) + '</td><td>' + (x.etf ? link(x.etf) : '<span class="mut">–</span>') + '</td></tr>';
    }).join('') + '</tbody></table></div>';
  }
  function today() {
    var d = S.doc, a = d.industries, n = a.length, best = a.slice(0, 8), worst = a.slice(-8).reverse(), nm = function (l) { return and(l.slice(0, 3).map(function (x) { return esc(x.n); })); }, b = own('since', 'best'), w = own('since', 'worst'), say = [];
    say.push('Best signs: ' + nm(best) + '. Worst: ' + nm(worst) + '.');
    say.push('Trust the warning more than the promise. Since 2011 the ten worst-scored industries made ' + flat(w.year) + ' a year while the S&amp;P 500 made ' + flat(b.sp) + '. The ten best made ' + flat(b.year) + ' after trading costs' + (b.year <= b.sp ? ', no better than the S&amp;P 500.' : b.t < 2 ? ', but that lead could still be luck.' : '.'));
    var up = d.metals.filter(function (x) { return ok(x.price_yoy); }).sort(function (p, q) { return q.price_yoy - p.price_yoy; });
    say.push('Metals against a year ago: ' + up.slice(0, 3).map(function (x) { return esc(x.n) + ' ' + pct(x.price_yoy); }).join(', ') + ' at the top, ' + up.slice(-2).reverse().map(function (x) { return esc(x.n) + ' ' + pct(x.price_yoy); }).join(' and ') + ' at the bottom.');
    $('bs-read').innerHTML = say.map(function (x, k) { return '<p' + (k ? '' : ' style="font-weight:650"') + '>' + x + '</p>'; }).join('');
    $('bs-today-sub').textContent = 'closing prices of ' + day(d.as_of);
    $('bs-status').textContent = 'Closing prices of ' + day(d.as_of) + ' · ' + n + ' industries scored · ' + d.metals.length + ' metals · ' + (S.rec ? S.rec.signs.filter(function (x) { return x.on; }).length + ' signs count today' : '');
    $('bs-top').innerHTML = side('Signs of a boom', best, true) + side('Signs of a bust', worst, false);
    $('bs-today-note').innerHTML = 'The score is an industry’s place among all of them, 100 for the best signs and 0 for the worst. The small line names the readings that lift it or weigh on it most.';
    [].forEach.call($('bs-top').querySelectorAll('[data-s]'), function (r) { r.onclick = function (e) { if (!near(e, 'a')) open(r.getAttribute('data-s'), true); }; });
  }

  /* ---------- 2. every industry ---------- */
  var SORT = [['s', 'Best signs'], ['w', 'Worst signs'], ['up', 'Rising most in 3 months'], ['down', 'Falling most in 3 months'], ['orders', 'Orders'], ['price', 'Prices'], ['room', 'Room to grow'], ['customers', 'Customers'], ['m6', 'Six-month return']];
  function all() {
    var d = S.doc, k = S.sort, v = d.industries.slice(), val = function (x) { return k === 's' ? x.s : k === 'w' ? -x.s : k === 'up' ? x.s - x.was[1] : k === 'down' ? x.was[1] - x.s : k === 'm6' ? x.r.m6 : x.fam[k]; };
    v = v.filter(function (x) { return ok(val(x)) && (k !== 'up' && k !== 'down' || ok(x.was[1])); }).sort(function (p, q) { return val(q) - val(p); });
    chips('bs-sort', SORT, k, function (q) { S.sort = q; all(); });
    $('bs-key').innerHTML = '<span>worst of all industries</span><i style="background:linear-gradient(90deg,' + [0, 20, 40, 50, 60, 80, 100].map(heat).join(',') + ')"></i><span>best</span><span>· nothing to read</span>';
    var n = S.more ? v.length : 25;
    $('bs-all').innerHTML = '<table class="bs-t"><thead><tr><th class="n">Industry</th><th class="h">Score</th><th>3 months ago</th><th>A year ago</th>' + FAM.map(function (f) { return '<th class="h">' + esc(d.families[f]) + '</th>'; }).join('') + '<th>Month</th><th>3 months</th><th>6 months</th><th>Year</th><th>ETF</th><th class="l">Stocks to start with</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500</th><td>–</td><td>–</td><td>–</td>' + FAM.map(function () { return '<td style="text-align:center">–</td>'; }).join('') + ['m1', 'm3', 'm6', 'y1'].map(function (q) { return '<td>' + pct(d.sp[q]) + '</td>'; }).join('') + '<td>' + link('SPY') + '</td><td></td></tr>' + v.slice(0, n).map(function (x) {
      return '<tr data-s="' + esc(x.n) + '"><th class="n">' + esc(x.n) + '<small>' + x.k + ' companies</small></th>' + hc(x.s) + '<td class="mut">' + (ok(x.was[1]) ? x.was[1] : '–') + '</td><td class="mut">' + (ok(x.was[3]) ? x.was[3] : '–') + '</td>' + FAM.map(function (f) { return hc(x.fam[f]); }).join('') + ['m1', 'm3', 'm6', 'y1'].map(function (q) { return '<td>' + pc(x.r[q]) + '</td>'; }).join('') + '<td>' + (x.etf ? link(x.etf) : '–') + '</td><td class="l">' + (x.stocks.slice(0, 3).map(function (q) { return link(q.t); }).join(' ') || '–') + '</td></tr>';
    }).join('') + '</tbody></table>';
    var m = $('bs-all-more'); m.hidden = v.length <= 25; m.textContent = S.more ? 'Show 25' : 'Show all ' + v.length; m.onclick = function () { S.more = !S.more; all(); };
    [].forEach.call($('bs-all').querySelectorAll('[data-s]'), function (r) { r.onclick = function (e) { if (!near(e, 'a')) open(r.getAttribute('data-s'), true); }; });
  }

  /* ---------- 3. one industry ---------- */
  function open(n, go) { S.one = n; one(); if (go) $('s-one').scrollIntoView({ behavior: 'smooth' }); }
  function one() {
    var d = S.doc, x = ind(S.one), p = $('bs-pick'), c = d.chain[S.one];
    if (!p.options.length) { p.innerHTML = d.industries.map(function (q) { return q.n; }).sort().map(function (q) { return '<option>' + esc(q) + '</option>'; }).join(''); p.onchange = function () { open(p.value); }; }
    p.value = S.one;
    $('bs-one-sub').textContent = 'score ' + x.s + ' of 100, ' + (ok(x.was[1]) ? x.was[1] + ' three months ago' : 'too new to compare') + (ok(x.was[3]) ? ', ' + x.was[3] + ' a year ago' : '');
    var g = why(x, true), w = why(x, false);
    $('bs-one-read').innerHTML = '<p class="bs-note">' + (g ? 'Best reading: ' + esc(g) + '. ' : '') + (w ? 'Weakest: ' + esc(w) + '.' : '') + ' Its stocks: ' + pct(x.r.m6) + ' in six months and ' + pct(x.r.y1) + ' in a year, S&amp;P 500 ' + pct(d.sp.m6) + ' and ' + pct(d.sp.y1) + '.</p>';
    $('bs-why').innerHTML = x.why.map(function (q) {
      return '<div class="bs-bar" data-tip="' + esc('<b>' + sign(q[0])[0] + '</b><br>' + sign(q[0])[1]) + '"><span>' + esc(sign(q[0])[0]) + '</span><span class="n">' + q[2] + '</span><i><b style="width:' + Math.max(2, q[2]) + '%;background:' + (q[2] >= 50 ? C1 : C2) + '"></b></i><span>' + esc(reading(q[0], q[1])) + '</span></div>';
    }).join('') || '<p class="bs-note">No sign that counts today can be read for this industry.</p>';
    $('bs-one-stocks').innerHTML = stocks(x.stocks, false);
    var part = function (l) { return and(l.map(function (q) { return esc(q[0]) + ' ' + Math.round(100 * q[1]) + '%'; })); };
    $('bs-chain').innerHTML = c && (c.to.length || c.from.length) ? (c.to.length ? '<p><b>Sells to</b> ' + part(c.to) + '</p>' : '') + (c.from.length ? '<p><b>Buys from</b> ' + part(c.from) + '</p>' : '') + (c.metal > .005 ? '<p><b>Metals</b> are ' + Math.round(100 * c.metal) + '¢ of each dollar it makes</p>' : '') : '<p>The government’s table of who buys from whom doesn’t show this industry on its own.</p>';
    oneChart();
  }
  function oneChart() {
    var h = S.hist && S.hist.i[S.one];
    $('bs-one-svg').style.display = h ? '' : 'none'; $('bs-one-key').style.display = h ? '' : 'none';
    if (!h) return;
    var sm = h.s.map(function (_, k) { var v = h.s.slice(Math.max(0, k - 2), k + 1).filter(ok); return v.length && ok(h.s[k]) ? v.reduce(function (a, b) { return a + b; }, 0) / v.length : null; });
    keys('bs-one-key', [['Score, average of three months, left', C1], ['Its stocks against the S&P 500, right (2000 = 100, up = ahead)', C2]]);
    lines('bs-one-svg', S.hist.months, [{ n: 'Its stocks against the S&P 500', c: C2, v: h.l, right: true, f: function (v) { return v.toFixed(0); } }, { n: 'Score', c: C1, v: sm, w: 1.6, f: function (v) { return v.toFixed(0); } }], { right: true, llo: 0, lhi: 100, lfmt: String, rfmt: String, rlog: true });
  }
  function stocks(l, withInd) {
    if (!l.length) return '<p class="bs-note" style="padding:0 12px 8px">No company of $2 billion or more trades enough here.</p>';
    return '<table class="bs-t"><thead><tr><th class="n">Stock</th>' + (withInd ? '<th class="l">Industry</th>' : '') + '<th class="h">Own record</th><th>6 months</th><th>Year</th></tr></thead><tbody><tr class="bench"><th class="n">S&amp;P 500</th>' + (withInd ? '<td></td>' : '') + '<td>–</td><td>' + pct(S.doc.sp.m6) + '</td><td>' + pct(S.doc.sp.y1) + '</td></tr>' + l.map(function (x) { return '<tr><th class="n">' + link(x.t) + '<small>' + esc(x.n) + '</small></th>' + (withInd ? '<td class="l">' + esc(x.i) + '</td>' : '') + hc(x.o) + '<td>' + pc(x.m6) + '</td><td>' + pc(x.y1) + '</td></tr>'; }).join('') + '</tbody></table>';
  }

  /* ---------- 4. metals ---------- */
  function metals() {
    var d = S.doc, T = [['price_yoy', 'Price, a year', .4], ['price_3m', 'Price, 3 months', .2], ['demand_yoy', 'Its users’ output, a year', .06], ['demand_6m', 'Users’ output, 6 months', .04], ['orders', 'Orders at its makers', .25], ['backlog', 'Backlog at its makers', .25], ['use_chg', 'Makers’ plants in use, change', .08]];
    $('bs-metals').innerHTML = '<table class="bs-t"><thead><tr><th class="n">Metal</th>' + T.map(function (t) { return '<th class="h">' + t[1] + '</th>'; }).join('') + '<th>Price rise beats</th><th class="l">Makers’ score</th><th class="l">Who uses it most</th></tr></thead><tbody>' + d.metals.slice().sort(function (p, q) { return q.price_yoy - p.price_yoy; }).map(function (x) {
      return '<tr data-m="' + esc(x.n) + '"><th class="n">' + esc(x.n) + '</th>' + T.map(function (t) { var v = x[t[0]]; return '<td class="h"><i style="background:' + warm(v, t[2]) + (ok(v) ? ';color:#fff' : '') + '">' + (ok(v) ? pct(v, Math.abs(v) < .0995 ? 1 : 0) : '·') + '</i></td>'; }).join('') + '<td>' + Math.round(100 * x.pct) + ' in 100 past months</td><td class="l">' + (x.makers.map(function (m) { var q = ind(m); return q ? esc(m) + ' <b>' + q.s + '</b>' : ''; }).filter(Boolean).join(', ') || '–') + '</td><td class="l">' + esc(x.users.slice(0, 3).map(function (u) { return u[0] + ' ' + Math.round(100 * u[1]) + '%'; }).join(', ')) + '</td></tr>';
    }).join('') + '</tbody></table>';
    var m = S.rec && S.rec.metals.filter(function (x) { return x.k === 'demand_yoy' && x.to === 'makers'; })[0], p = S.rec && S.rec.metals.filter(function (x) { return x.k === 'demand_yoy' && x.to === 'price'; })[0];
    $('bs-metals-note').innerHTML = (m && m.since && p && p.since ? ((p.since[2] - p.since[1]) > p.since[2] / 2 ? 'Strong demand has been a warning, not a promise. ' : '') + 'Since 2011, after a month when a metal’s users were already making more than a year before, its price did worse over the next year in ' + (p.since[2] - p.since[1]) + ' of ' + p.since[2] + ' metals, and its makers’ stocks in ' + (m.since[2] - m.since[1]) + ' of ' + m.since[2] + ', than after a month when they were making less. ' : '') + 'Nickel, zinc, lead, tin and the precious metals share one row of the government’s table, so their users look the same.';
    if (!S.met) return;
    chips('bs-m-pick', d.metals.map(function (x) { return [x.n, x.n]; }), S.metal, function (k) { S.metal = k; metals(); });
    keys('bs-m-key', [['Price against a year ago, left', C2], ['Output of its users against a year ago, right', C1]]);
    var q = S.met.m[S.metal];
    lines('bs-m-svg', S.met.months, [{ n: 'Price', c: C2, v: q.p, f: function (v) { return pct(v); } }, { n: 'Output of its users', c: C1, v: q.d, right: true, w: 1.6, f: function (v) { return pct(v, 1); } }], { right: true, cap: 1.5, lfmt: function (v) { return pct(v); }, rfmt: function (v) { return pct(v); } });
    [].forEach.call($('bs-metals').querySelectorAll('[data-m]'), function (r) { r.style.cursor = 'pointer'; r.onclick = function () { S.metal = r.getAttribute('data-m'); metals(); }; });
  }

  /* ---------- 5. orders, freight and building ---------- */
  function series() {
    var v = S.doc.series.slice().sort(function (p, q) { return (q.z == null ? -9 : q.z) - (p.z == null ? -9 : p.z); }), f = function (x, y) { return !ok(y) ? '–' : x.rate ? (y < 0 ? '−' : '') + Math.abs(y).toFixed(0) : pct(y, 1); };
    if (!S.ser) S.ser = 'tech_orders';
    $('bs-series').innerHTML = '<table class="bs-t"><thead><tr><th class="n">Series</th><th class="h">Against its last ten years</th><th>Latest, on a year</th><th>A year ago</th><th>Month</th><th>Since</th><th class="l">What it moves first</th></tr></thead><tbody>' + v.map(function (x) {
      return '<tr data-k="' + x.k + '" style="cursor:pointer"><th class="n">' + esc(x.n) + '</th><td class="h"><i style="background:' + warm(x.z, 2.2) + (ok(x.z) ? ';color:#fff' : '') + '">' + (ok(x.z) ? (x.z < 0 ? '−' : '+') + Math.abs(x.z).toFixed(1) : '·') + '</i></td><td>' + f(x, x.v) + '</td><td class="mut">' + f(x, x.year) + '</td><td class="mut">' + mon(x.m) + '</td><td class="mut">' + x.from.slice(0, 4) + '</td><td class="o l">' + esc(x.feeds.slice(0, 5).join(', ') || 'the whole economy') + '</td></tr>';
    }).join('') + '</tbody></table>';
    [].forEach.call($('bs-series').querySelectorAll('[data-k]'), function (r) { r.onclick = function () { S.ser = r.getAttribute('data-k'); series(); }; });
    var x = v.filter(function (q) { return q.k === S.ser; })[0] || v[0], h = S.met && S.met.series[x.k];
    $('bs-s-cap').textContent = x.n + (x.rate ? ', share of plants saying more less share saying less' : ', against a year ago') + '. Tap a row for its own history.';
    if (!h) return;
    var y = +h.from.slice(0, 4), m = +h.from.slice(5, 7), ms = h.v.map(function (_, k) { var q = m - 1 + k; return (y + Math.floor(q / 12)) + '-' + ('0' + (q % 12 + 1)).slice(-2); });
    lines('bs-s-svg', ms, [{ n: x.n, c: C1, v: h.v, f: function (q) { return f(x, q); } }], { lfmt: function (q) { return x.rate ? String(q) : pct(q); }, cap: x.rate ? null : 1.5 });
  }

  /* ---------- 6. stocks ---------- */
  function names() {
    $('bs-best').innerHTML = stocks(S.doc.stocks.best, true); $('bs-worst').innerHTML = stocks(S.doc.stocks.worst, true);
    var b = S.doc.test.stocks.since.best, w = S.doc.test.stocks.since.worst;
    $('bs-stocks-note').innerHTML = 'The industry’s score decides; “own record” (trend, sales, profit, restraint in spending, swings) settles who comes first inside it. Since 2011, 25 stocks picked this way each month made ' + flat(b.year) + ' a year after costs against ' + flat(b.sp) + ' for the S&amp;P 500, with a worst fall of ' + flat(Math.abs(b.fall)) + '; the 25 worst made ' + flat(w.year) + '. The lead of the best 25 ' + (b.t >= 2 ? 'is probably more than luck, but not certain' : 'could still be luck') + '. This is a list to look into, not a list to buy.';
  }

  /* ---------- 7. tests ---------- */
  function bars(id, groups, o) {
    var b = box(id), l = 44, r = 10, t = 12, u = 24, lo = 0, hi = 0, h = '', w = (b.w - l - r) / groups.length, k = groups[0].v.length;
    groups.forEach(function (g) { g.v.forEach(function (v) { if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); });
    if (o.hi) hi = Math.max(hi, o.hi);
    var Y = function (v) { return t + (hi - v) / (hi - lo || 1) * (b.h - t - u); };
    steps(lo, hi, 5).forEach(function (v) { h += '<line class="' + (v === 0 ? 'z' : 'g') + '" x1="' + l + '" x2="' + (b.w - r) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="' + (l - 6) + '" y="' + (Y(v) + 4) + '" text-anchor="end">' + o.f(v) + '</text>'; });
    var skip = Math.ceil(30 / w), bw = Math.max(2, Math.min(18, (w - 3) / k));
    groups.forEach(function (g, i) {
      var x = l + i * w + (w - bw * k) / 2;
      h += '<g data-tip="' + esc(g.tip) + '"><rect x="' + (l + i * w) + '" y="' + t + '" width="' + w + '" height="' + (b.h - t - u) + '" fill="transparent"/>' + g.v.map(function (v, q) { return ok(v) ? '<rect x="' + (x + q * bw).toFixed(1) + '" y="' + Math.min(Y(v), Y(0)).toFixed(1) + '" width="' + Math.max(1, bw - 1).toFixed(1) + '" height="' + Math.max(1, Math.abs(Y(v) - Y(0))).toFixed(1) + '" fill="' + (o.c[q].call ? o.c[q](v) : o.c[q]) + '"/>' : ''; }).join('') + '</g>';
      if (i % skip === 0) h += '<text x="' + (l + i * w + w / 2) + '" y="' + (b.h - 7) + '" text-anchor="middle">' + esc(g.n) + '</text>';
    });
    b.el.innerHTML = h;
  }
  function test() {
    var r = S.rec, b = r.own, e = r.every_sign, since = r.joined['6'].since, then = r.joined['6'].then, far = 0, yb = b.all.best.by, yw = b.all.worst.by, ys = Object.keys(yb), ahead = ys.filter(function (y) { return yb[y][0] > yb[y][1]; }).length, below = ys.filter(function (y) { return yw[y][0] < yw[y][1]; }).length;
    r.ahead.some(function (a) { if (a[2] < 2) return true; far = a[0]; return false; });
    var f = function (t, big, s) { return '<div><span>' + t + '</span><b style="font-size:17px">' + big + '</b><br>' + s + '</div>'; };
    $('bs-facts').innerHTML = f('Ten worst, since 2011', flat(b.since.worst.year, 1) + ' a year', 'S&amp;P 500 ' + flat(b.since.worst.sp, 1) + '; ' + sure(b.since.worst.t)) + f('Ten best, since 2011, after costs', flat(b.since.best.year, 1) + ' a year', 'S&amp;P 500 ' + flat(b.since.best.sp, 1) + '; ' + sure(b.since.best.t)) + f('Sees ahead', far + ' months', 'then nothing dependable') + f('Years right since 2003', ahead + ' and ' + below + ' of ' + ys.length, 'best ten ahead, worst ten behind the S&amp;P 500');
    $('bs-test-read').innerHTML = '<p class="bs-note">What is solid: the order of the industries. ' + (r.luck[1] < .005 ? 'Moving the same scores to other dates never did as well in 400 tries. ' : '') + 'It was weaker before 2011 than since. In the years to 2010 the ten worst still made ' + flat(b.then.worst.year) + ' a year against ' + flat(b.then.worst.sp) + ' for the S&amp;P 500, in years when the average industry made ' + flat(b.then.worst.all) + '.</p><p class="bs-note">What is not: which signs to use was decided after seeing them all. When every one of the ' + e.tried + ' signs tried is let in, each still counting only while its own record supports it, the ten worst made ' + flat(e.worst[0], 1) + ' a year since 2011 and the ten best ' + flat(e.best[0], 1) + ' after costs, against ' + flat(b.since.best.sp, 1) + ' for the S&amp;P 500. So use it first to stay out of trouble.</p>';
    $('bs-y-sub').textContent = 'ten best after costs, S&P 500, ten worst; ' + ys[ys.length - 1] + ' to ' + mon(r.as_of);
    keys('bs-y-key', [['Ten best', C1], ['S&P 500', SPC], ['Ten worst', C2]]);
    bars('bs-y-svg', ys.map(function (y) { return { n: y, v: [yb[y][0], yb[y][1], yw[y][0]], tip: '<b>' + y + '</b><br><i style="background:' + C1 + '"></i>Ten best ' + pct(yb[y][0]) + '<br><i style="background:' + SPC + '"></i>S&amp;P 500 ' + pct(yb[y][1]) + '<br><i style="background:' + C2 + '"></i>Ten worst ' + pct(yw[y][0]) }; }), { c: [C1, SPC, C2], f: function (v) { return pct(v); } });
    bars('bs-a-svg', r.ahead.map(function (a) { return { n: String(a[0]), v: [100 * a[1]], tip: '<b>' + a[0] + ' months later</b><br>Link ' + (100 * a[1]).toFixed(1) + ' (0 is none, 100 perfect)<br>' + (a[2] >= 2 ? 'Dependable' : 'Not dependable') }; }), { c: [function (v) { return v > 2.8 ? C1 : '#4a505c'; }], f: String });
    keys('bs-t-key', [['Beat the S&P 500 by 15 points or more', C1], ['Trailed it by 15 points or more', C2]]);
    bars('bs-t-svg', r.tenths.since.map(function (a, k) { var n = k === 0 ? 'Worst' : k === 9 ? 'Best' : String(k + 1); return { n: n, v: [a[2], a[3]], tip: '<b>' + (k === 0 ? 'Worst tenth' : k === 9 ? 'Best tenth' : 'Tenth ' + (k + 1) + ' of 10') + '</b><br><i style="background:' + C1 + '"></i>Boom ' + Math.round(100 * a[2]) + ' in 100<br><i style="background:' + C2 + '"></i>Bust ' + Math.round(100 * a[3]) + ' in 100<br>Usual lead on the S&amp;P 500 ' + pct(a[1]) }; }), { c: [C1, C2], f: function (v) { return Math.round(100 * v) + '%'; } });
  }

  /* ---------- 8. signs ---------- */
  function signs() {
    var r = S.rec, v = r.signs.filter(function (x) { return S.sign === 'on' ? x.on : S.sign === 'off' ? !x.on : true; }), n = r.signs.filter(function (x) { return x.on; }).length;
    chips('bs-g-pick', [['on', 'Counting today ' + n], ['off', 'Not counting ' + (r.signs.length - n)], ['all', 'All ' + r.signs.length]], S.sign, function (k) { S.sign = k; signs(); });
    var V = { both: ['Held in both halves', 'good'], since: ['Only since 2011', ''], no: ['No dependable link', 'bad'] }, l = function (a) { return a ? (100 * a[0]).toFixed(1).replace('-', '−') + ' <span class="mut">(' + a[1].toFixed(1).replace('-', '−') + ')</span>' : '–'; }, two = function (a) { return a ? Math.round(100 * a[0]) + '% <span class="mut">usual ' + Math.round(100 * a[1]) + '%</span>' : '–'; };
    $('bs-signs').innerHTML = '<table class="bs-t"><thead><tr><th class="n">Sign</th><th class="l">Verdict</th><th>Good when</th><th>Link to 2010</th><th>Link since 2011</th><th>Boomed after a good reading</th><th>Bust after a bad one</th><th>Months ahead</th><th>Industries</th></tr></thead><tbody>' + v.map(function (x) {
      return '<tr><th class="n">' + esc(x.n) + '<small>' + esc(x.w || '') + '</small></th><td class="l"><span class="bs-tag ' + V[x.v][1] + '">' + V[x.v][0] + '</span></td><td>' + (x.dir > 0 ? 'high' : 'low') + '</td><td>' + l(x.then) + '</td><td>' + l(x.since) + '</td><td>' + two(x.boom) + '</td><td>' + two(x.bust) + '</td><td>' + (x.ahead || '–') + '</td><td>' + x.n_ind + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('bs-signs-note').innerHTML = 'The link says how well the order of the industries by this sign matched the order of their next six months: 0 is none, 100 perfect, and single signs rarely pass 10. The number in brackets is how sure it is; 2 or more is unlikely to be luck. A boom is 15 points or more ahead of the S&amp;P 500 within a year, a bust 15 or more behind. A sign counts in the score only while its own record up to that day supports it.';
    var c = function (a, m) { return a ? '<td>' + pc(a[0]) + ' <span class="mut">' + a[1] + ' of ' + a[2] + ' up</span></td>' : '<td class="mut">–</td>'; };
    $('bs-mtest').innerHTML = '<table class="bs-t"><thead><tr><th class="n">Sign</th><th class="l">What came next for</th><th>1972 to 1997</th><th>1998 to 2010</th><th>Since 2011</th></tr></thead><tbody>' + r.metals.map(function (x) { return '<tr><th class="n">' + esc(x.n) + '</th><td class="l">' + (x.to === 'price' ? 'the metal’s price' : 'its makers’ stocks, against the S&amp;P 500') + '</td>' + c(x.early) + c(x.then) + c(x.since) + '</tr>'; }).join('') + '</tbody></table>';
    $('bs-mtest-note').textContent = '“Up” counts the metals where a rising sign was followed by the better year. None of these helped in all three periods, so none is used as a promise for a single metal.';
  }

  function method() {
    $('bs-method').innerHTML = '<ul><li><b>Industries.</b> Every US-listed stock is in one of about 140 industries. An industry’s return weighs its companies by size, none above 20%, and includes the ones that later failed. Industries with fewer than four companies are left out.</li><li><b>Known at the time.</b> Factory orders count two months after the month they describe, output and prices one month after, company reports from the month they were filed. Government figures are today’s revised ones; holding all of them back three more months changed the result little when tried in December 2026.</li><li><b>The score.</b> Six groups of signs count the same: orders and backlog, prices, room to grow, customers, sales and profit, and the industry’s own stocks. The direction of each sign comes from what it means (new orders good, too much new capacity bad), not from the result.</li><li><b>Room to grow.</b> Industries that build plants, buy other companies, pile up goods and sell new shares have tended to disappoint afterwards.</li><li><b>Costs.</b> The best ten and best 25 pay 0.25% on each side of every trade. The worst ones are shown without costs.</li><li><b>Limits.</b> Uranium, solar and some mining industries are small, so one company can move them. Freight by rail and truck starts in 2000 and Cass freight in 2016. Rail and truck figures come three months late.</li><li><b>Sources.</b> ' + S.doc.sources.map(esc).join('; ') + '.</li></ul>';
  }

  function get(p) { return fetch(BASE + p + '?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function wide() { oneChart(); if (S.met) { metals(); series(); } if (S.rec) test(); }
  function start() {
    var soft = function (p) { return get(p).then(null, function () { return null; }); };
    Promise.all([get('.json'), soft('/record.json'), soft('/history.json'), soft('/metals.json')]).then(function (x) {
      S.doc = x[0]; S.rec = x[1]; S.hist = x[2]; S.met = x[3];
      var q = decodeURIComponent((location.hash.match(/^#i=(.+)/) || [])[1] || '');
      S.one = q && ind(q) ? q : S.doc.industries[0].n;
      today(); all(); one(); metals(); series(); names(); method();
      if (S.rec) { test(); signs(); } else ['s-test', 's-signs'].forEach(function (id) { $(id).hidden = true; });
      document.documentElement.setAttribute('data-bs-ready', '1');
      if (location.hash) { var el = q ? $('s-one') : document.getElementById(location.hash.slice(1)); if (el) el.scrollIntoView(); }
    }, function (e) { $('bs-status').textContent = 'The scores could not be read just now (' + e.message + '). They are tried again when you reload.'; document.documentElement.setAttribute('data-bs-ready', 'error'); });
    document.addEventListener('pointermove', hover); document.addEventListener('scroll', function () { tip(null); }, true);
    var w = window.innerWidth, late; window.addEventListener('resize', function () { if (window.innerWidth === w || !S.doc) return; w = window.innerWidth; clearTimeout(late); late = setTimeout(wide, 200); });
  }
  window.JHBoomSigns = { state: S, open: open };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
