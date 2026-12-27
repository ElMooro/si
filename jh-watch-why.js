/* jh-watch-why.js 1.0.0 (2026-12-27) jh-reskin-skip - barometers.html: why a list moves, what usually breaks next, and what speaks against it.
 * Khalid, 2026-12-27: "you should have a better analysis and interpretation ... eurodollar your saying is rate going down but the true interpretation
 * should be eurodollar system predicting prices down bc of an upcoming crisis ... your interpretation should be much much much deeper".
 * A list's document carries its own read (deep: scripts/watch_barometers/depth.py); causes.json holds the signs of the day, the stories they
 * make, each story's own past and every squeeze and fall in rates since 1980 (causes.py). Nothing is worked out here. */
(function (root) {
  'use strict';
  var ORANGE = '#ff9458', BLUE = '#6fb2ff', GOLD = '#fcd34d', GREY = '#8a91a0';
  var ROAD = [['squeeze', 'Dollars get scarce', 'Rates and the dollar climb together'], ['crisis', 'Something breaks', 'Rates are forced down'], ['rescue', 'The Fed prints', 'Dollars go to whoever needs them'], ['easy', 'Money is easy', 'It looks for something to buy']];
  var DOLLAR = /^(ed|rates$|fund$|repo$|swapl$|dollar$|crash$|rrp$)/;
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function low(s) { return /^(US|S&P)\b/.test(s) ? s : s.charAt(0).toLowerCase() + s.slice(1); }
  function pct(v) { return Math.round(v * 100) + '%'; }
  function tone(s) { return s.tone < 0 ? ORANGE : s.tone > 0 ? BLUE : GOLD; }
  function split(say) { var i = String(say || '').indexOf('. '); return i < 0 ? [say || '', ''] : [say.slice(0, i), say.slice(i + 2)]; }
  function val(m) {
    if (!ok(m.v)) return '';
    var a = Math.abs(m.v), t = a >= 1000 ? Math.round(a).toLocaleString('en-US') : a >= 10 ? a.toFixed(a >= 100 ? 0 : 1) : a.toFixed(2), chg = /chg|pct|rel|yoyc|gapchg|avg/.test(m.how), s = m.v < 0 ? '−' : chg || m.how === 'gap' ? '+' : '';
    return s + t + (m.u === '%' ? '%' : m.u === 'pt' ? (m.how === 'lvl' ? '' : ' pt') : '');
  }
  function bar(n, of, c) { var s = ''; for (var i = 0; i < of; i++) s += '<i style="background:' + (i < n ? c : '#262a34') + '"></i>'; return '<span class="wy-b" role="img" aria-label="' + n + ' of ' + of + ' signs">' + s + '</span>'; }
  function signs(C, k) {
    var s = C.stories[k], c = tone(s);
    return '<div class="wy-m">' + s.marks.map(function (m) { return C.marks[m]; }).sort(function (a, b) { return b.on - a.on; }).map(function (m) { return '<div class="' + (m.on ? 'on' : '') + '"><u style="' + (m.on ? 'background:' + c + ';border-color:' + c : '') + '">' + (m.on ? '✓' : '') + '</u><span>' + esc(m.w) + '</span><em>' + val(m) + '</em></div>'; }).join('') + '</div>';
  }
  /* how often a fall followed when at least this much of the story was in place, beside any week */
  function tested(s) {
    var t = s.test, f = t && t.fall; if (!f || !ok(f[1][2])) return '';
    var row = function (n, q) { return !ok(q[2]) ? '' : '<div class="r"><span>' + n + '</span><i><u style="width:' + Math.max(1, q[2] * 100).toFixed(1) + '%;background:' + tone(s) + '"></u></i><b>' + pct(q[2]) + '</b></div><div class="r"><span class="mut">any week</span><i><u style="width:' + (q[3] * 100).toFixed(1) + '%;background:#6b7280"></u></i><b class="mut">' + pct(q[3]) + '</b></div>'; };
    var n = f[1][1], w = f[1][2] - f[1][3];
    return '<h3>How it went before</h3><p>How often the S&amp;P 500 fell 10% or more within half a year when at least ' + pct(t.at) + ' of these signs were in place:</p><div class="wy-t">' + row('Since 2008', f[1]) + row('Before 2008', f[0]) + '</div><p class="mut">' + (t.held ? 'More often than usual in both periods' : Math.abs(w) < .03 && ok(f[0][2]) ? 'Hardly different from any week' : 'Not in both periods, so take it as a reading and not as a forecast') + '. It rests on ' + n + (n === 1 ? ' separate time' : ' separate times') + ' since 2008' + (ok(f[0][2]) ? ' and ' + f[0][1] + ' before' : '') + '. The signs were picked with these years in view, which flatters the past.</p>';
  }
  function road(C) {
    var at = -1; ROAD.forEach(function (r, i) { var s = C.stories[r[0]]; if (s && s.known && s.for / s.known >= .5) at = Math.max(at, i < 3 ? i : at < 0 ? i : at); });
    return '<div class="wy-road">' + ROAD.map(function (r, i) { var s = C.stories[r[0]]; if (!s) return ''; return '<div class="' + (i === at ? 'on' : '') + '"><small>' + (i === at ? 'Now' : i < at ? 'Before' : 'Then') + '</small><b>' + r[1] + '</b><span>' + r[2] + '</span>' + bar(s.for, s.known, i === at ? tone(s) : '#7d8494') + '<em>' + s.for + ' of ' + s.known + ' signs</em></div>'; }).join('') + '</div>';
  }
  /* every case since 1980: how far the S&P 500 fell in the year after, and what broke */
  function cases(L, key, c) {
    var sm = root.innerWidth < 820, W = sm ? 360 : 640, H = sm ? 200 : 190, T = 18, B = 26, y0 = 1980, y1 = 2028, lo = -50, X = function (d) { return 38 + (W - 52) * ((Date.parse(d) / 315576e5 + 1970) - y0) / (y1 - y0); }, Y = function (v) { return T + (H - T - B) * v / lo; }, g = '';
    [0, -10, -20, -30, -40].forEach(function (v) { g += '<line x1="38" x2="' + (W - 14) + '" y1="' + Y(v) + '" y2="' + Y(v) + '" stroke="' + (v === -10 ? '#4a4e58' : '#1c2028') + '"/><text x="32" y="' + (Y(v) + 4) + '" text-anchor="end">' + (v ? '−' + -v + '%' : '0') + '</text>'; });
    for (var y = 1980; y <= 2025; y += sm ? 10 : 5) g += '<text x="' + X(y + '-01-01').toFixed(1) + '" y="' + (H - 8) + '" text-anchor="middle">' + y + '</text>';
    L.forEach(function (r, i) {
      if (!ok(r.w)) return; var hot = key === 'squeeze' || ok(r.s) && r.s >= .5, x = X(r.d).toFixed(1), z = Y(Math.max(lo, r.w)).toFixed(1), col = !r.done ? '#fff' : hot ? c : '#6b7280';
      g += '<line x1="' + x + '" x2="' + x + '" y1="' + Y(0) + '" y2="' + z + '" stroke="' + col + '" stroke-width="2"/><circle data-case="' + i + '" cx="' + x + '" cy="' + z + '" r="5.5" fill="' + (r.done ? col : '#0b0c0f') + '" stroke="' + col + '" stroke-width="2"/>';
    });
    return '<svg class="wy-c" data-k="' + key + '" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="How far the S&P 500 fell in the year after each case">' + g + '</svg>';
  }
  function mon(d) { return ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4); }
  function table(L, key) {
    return '<details><summary>All ' + L.length + ' cases, and what broke around them</summary><table class="wy-l"><thead><tr><th>Began</th>' + (key === 'crisis' ? '<th>Fell by</th>' : '') + '<th>Signs</th><th>S&amp;P 500, worst in a year</th><th>What broke around then</th></tr></thead><tbody>' + L.slice().reverse().map(function (r) { return '<tr><td>' + mon(r.d) + '</td>' + (key === 'crisis' ? '<td>' + r.by.toFixed(2) + '</td>' : '') + '<td>' + (ok(r.s) ? pct(r.s) : '–') + '</td><td>' + (ok(r.w) ? (r.w <= -10 ? '<b style="color:' + ORANGE + '">' : '<b>') + (r.w < 0 ? '−' : '') + Math.abs(r.w).toFixed(0) + '%</b>' + (r.done ? '' : ' so far') : '–') + '</td><td>' + esc(r.b || (r.known ? 'Nothing large' : r.done ? '–' : 'Still open')) + '</td></tr>'; }).join('') + '</tbody></table></details>';
  }
  function crisis(C) {
    var s = C.sum, q = C.squeezes, done = q.filter(function (r) { return r.done; }), hit = done.filter(function (r) { return r.w <= -10; }).length, a = s.on, b = s.off;
    return '<h3 class="wy-h">Crisis fall or harmless fall</h3><p class="wy-p">The usual order: dollars get scarce and rates climb, something breaks, and then rates are forced down. So the fall in rates you watch for is the second step. The first one is a squeeze.</p>' + road(C) +
      '<div class="wy-2"><div><h3>When dollars got this scarce</h3><p>' + done.length + ' times since 1980. The S&amp;P 500 fell 10% or more within the year in <b>' + hit + '</b> of them.</p>' + cases(q, 'squeeze', ORANGE) + table(q, 'squeeze') + '</div>' +
      '<div><h3>When short rates fell fast</h3><p>The 2-year yield fell three quarters of a point ' + (a.n + b.n) + ' times since 1983. With at least half of the crisis signs in place (orange) something large broke <b>' + a.broke + ' of ' + a.n + '</b> times, stocks fell 10% in ' + a.fell10 + ' and a recession came in ' + a.rec + '. With fewer signs (grey) something broke in ' + b.broke + ' of ' + b.n + ', but stocks fell 10% in only <b>' + b.fell10 + ' of ' + b.n + '</b> and a recession came in ' + b.rec + '.</p>' + cases(C.falls, 'crisis', ORANGE) + table(C.falls, 'crisis') + '</div></div>' +
      '<p class="mut">A dot shows how far the S&amp;P 500 fell at worst in the year after. What broke is written beside the figures by hand, from history. In any year the S&amp;P 500 falls 10% about ' + pct(s.usual10) + ' of the time.</p>';
  }
  function full(d, C) {
    var p = d.deep; if (!p || !C) return '';
    var k = p.fit[0][0], s = C.stories[k], m = C.moves[p.m] || {}, f = m.f, c = tone(s); if (!s) return '';
    var fig = f && ok(f.by) ? '<p class="mut">' + esc(f.n) + (ok(f.v) ? ': ' + f.v.toLocaleString('en-US') + ' now, ' + f.was.toLocaleString('en-US') + ' half a year ago.' : ': ' + (f.by < 0 ? 'down ' : 'up ') + Math.abs(f.by).toFixed(1) + (f.how === 'pct' ? '%' : ' points') + ' in half a year.') + '</p>' : '';
    var h = '<div class="wy-top" style="border-left-color:' + c + '"><div><small>' + (p.side ? p.lead ? 'What most likely stands behind it' : 'The closest reason, with little behind it' : 'What fits today\'s data best') + '</small><div class="wy-n" style="color:' + c + '">' + esc(s.n) + '</div><p>' + esc(s.what) + '</p>' + (p.mean ? '<p><b>What this move means.</b> ' + esc(p.mean) + '</p>' : '<p><b>If it rises:</b> ' + esc(m.up) + '</p><p><b>If it falls:</b> ' + esc(m.down) + '</p>') + '<p><b>What this list adds.</b> ' + esc(p.adds) + '</p>' + fig + '</div>' +
      '<div><div class="wy-s"><b>' + s.for + ' of ' + s.known + '</b> signs are in place ' + bar(s.for, s.known, c) + '</div>' + signs(C, k) + '</div></div>';
    h += '<div class="wy-4"><div><small>What usually comes next</small><p>' + esc(s.next) + '</p></div><div><small>Stocks</small><p>' + esc(s.stocks) + '</p></div><div><small>Credit</small><p>' + esc(s.credit) + '</p></div><div><small>The dollar</small><p>' + esc(s.dollar) + '</p></div></div>';
    h += '<div class="wy-2"><div><h3>Other reasons it could have</h3>' + p.fit.slice(1).map(function (a) { var o = C.stories[a[0]]; return !o ? '' : '<details class="wy-o"><summary><b>' + esc(o.n) + '</b>' + bar(o.for, o.known, tone(o)) + '<em>' + o.for + ' of ' + o.known + '</em></summary><p>' + (a[1] === p.side ? 'It would be so because ' : a[1] > 0 ? 'It would push it up because ' : 'It would push it down because ') + esc(a[2]) + '. ' + esc(o.next) + '</p>' + signs(C, a[0]) + '</details>'; }).join('') + (p.his && p.his !== k ? '<p class="mut">Your own reading of this move, “' + esc(low(C.stories[p.his].n)) + '”, is asked first. Today other signs are stronger.</p>' : '') + '</div><div>' + tested(s) + '</div></div>';
    if (DOLLAR.test(p.m)) h += crisis(C);
    return h + '<p class="mut">The signs are figures and can be checked one by one. That one of them causes the other is a reading, and no figure can prove it.</p>';
  }
  function board(C) {
    var L = Object.keys(C.led || {}).filter(function (k) { return C.led[k] && C.stories[k]; }).sort(function (a, b) { return C.led[b] - C.led[a]; }); if (!L.length) return '';
    var k = L[0], s = C.stories[k], n = L.reduce(function (a, x) { return a + C.led[x]; }, 0), max = C.led[k];
    return '<div class="wy-top" style="border-left-color:' + tone(s) + '"><div><small>What stands behind your lists today</small><div class="wy-n" style="color:' + tone(s) + '">' + esc(s.n) + '</div><p>' + esc(s.what) + '</p><p><b>What usually comes next.</b> ' + esc(s.next) + '</p><p><b>Stocks:</b> ' + esc(low(s.stocks)) + ' <b>Credit:</b> ' + esc(low(s.credit)) + ' <b>The dollar:</b> ' + esc(low(s.dollar)) + '</p></div>' +
      '<div><div class="wy-s"><b>' + s.for + ' of ' + s.known + '</b> signs are in place ' + bar(s.for, s.known, tone(s)) + '</div>' + signs(C, k) + '</div></div>' + road(C) +
      '<details class="wy-more"><summary>The reason behind each of ' + n + ' lists, counted</summary><div class="wy-t wide">' + L.map(function (x) { var o = C.stories[x]; return '<div class="r"><span>' + esc(o.n) + '</span><i><u style="width:' + (C.led[x] / max * 100).toFixed(1) + '%;background:' + tone(o) + '"></u></i><b>' + C.led[x] + '</b></div>'; }).join('') + '</div><p class="mut">Every list is held against the same signs, so many lists with one reason are not many separate proofs of it.</p></details>';
  }
  function hover(el, C, tip) {
    el.onpointermove = function (e) { var t = e.target.closest && e.target.closest('[data-case]'); if (!t) return tip(null); var k = t.closest('svg').getAttribute('data-k'), r = (k === 'squeeze' ? C.squeezes : C.falls)[+t.getAttribute('data-case')]; tip('<b>' + mon(r.d) + '</b><br>S&P 500 at worst ' + (r.w < 0 ? '−' : '') + Math.abs(r.w).toFixed(0) + '% in the year after' + (r.done ? '' : ', so far') + '<br>' + (ok(r.s) ? pct(r.s) + ' of the signs in place<br>' : '') + esc(r.b || (r.known ? 'Nothing large broke' : 'Still open')), e); };
    el.onpointerleave = function () { tip(null); };
  }
  var api = { version: '1.0.0', full: full, board: board, split: split, signs: signs, val: val, tone: tone, hover: hover, road: road };
  root.JHWatchWhy = api; if (typeof module !== 'undefined' && module.exports) module.exports = api;
})(typeof window !== 'undefined' ? window : globalThis);
