/* jh-season.js 1.0.0 — season.html. Reads data/season.json (today), data/season/m/<1-12>.json (every name in one calendar month),
   data/season/n/<nn>.json (one name's years), data/season/record.json (does it repeat?) and data/season/live.json's summary inside season.json.
   Khalid, 2026-12-30: "another engine and page called season which tracks stocks and etfs seasonality and how much they pump or dump during
   that season". jh-reskin-skip: green and red are the moves here; every cell also prints its sign. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var FULL = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  var VERDICT = { held_up: ['Held up', 1, 'Better than its ordinary month in the first half of its years and again in the second half'], held_down: ['Held up', 1, 'Worse than its ordinary month in the first half of its years and again in the second half'],
    once_up: ['One half only', 0, 'Strong over all its years, but one half of them carries it'], once_down: ['One half only', 0, 'Weak over all its years, but one half of them carries it'],
    none: ['Looks like luck', 0, 'No further from its ordinary month than chance leaves'], short: ['Too short', 0, 'Fewer than ten years of this month'] };
  var SHOW = 15, SP = 'S&P 500';
  var S = { doc: null, rec: null, months: {}, shards: {}, m: 1, kind: 'stock', size: 'sp', only: 'held', more: { up: 0, dn: 0 }, calv: 0, t: SP, one: null, ym: 0, yv: 'move', grid: false };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function pct(v, n) { if (!ok(v)) return '–'; n = n == null ? 1 : n; var a = Math.abs(v).toFixed(n); return (+a === 0 ? '' : v < 0 ? '−' : '+') + a + '%'; }
  function pc(v, n) { return '<span class="' + (!ok(v) || Math.abs(v) < 0.05 ? 'mut' : v > 0 ? 'up' : 'dn') + '">' + pct(v, n) + '</span>'; }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function money(v) { return !ok(v) ? '' : v >= 1e12 ? '$' + (v / 1e12).toFixed(1) + 'T' : v >= 1e9 ? '$' + (v / 1e9).toFixed(v < 1e10 ? 1 : 0) + 'B' : '$' + Math.round(v / 1e6) + 'M'; }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function heat(v, top) {                                         /* neutral near nothing, then green up and red down */
    var a = Math.min(1, Math.abs(v) / top), c = v >= 0 ? [22, 140, 92] : [196, 52, 58], z = [30, 33, 41];
    a = a < 0.06 ? 0 : 0.18 + 0.82 * a;
    return 'rgb(' + c.map(function (x, i) { return Math.round(z[i] + (x - z[i]) * a); }).join(',') + ')';
  }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="sn-chip' + (String(x[0]) === String(cur) ? ' on' : '') + '" aria-pressed="' + (String(x[0]) === String(cur)) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + (x[2] ? '<small>' + esc(x[2]) + '</small>' : '') + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function tip(html, e) {
    var t = $('sn-tip');
    if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth || 200, h = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > window.innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > window.innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function tag(v) { var x = VERDICT[v] || VERDICT.none; return '<span class="sn-tag' + (x[1] ? ' good' : '') + '" title="' + esc(x[2]) + '">' + x[0] + '</span>'; }
  function get(u) { return fetch(u).then(function (r) { if (!r.ok) throw new Error(u + ' answered ' + r.status); return r.json(); }); }
  function month(m) { return S.months[m] ? Promise.resolve(S.months[m]) : get('/data/season/m/' + m + '.json').then(function (d) { d.at = {}; d.cols.forEach(function (c, i) { d.at[c] = i; }); S.months[m] = d; return d; }); }

  /* ---------- 1. in season ---------- */
  function wanted(d, r) {
    var a = d.at;
    if (r[a.kind] !== S.kind) return false;
    if (S.kind === 'stock') { if (S.size === 'sp' && !r[a.sp]) return false; if (S.size === 'big' && !(r[a.cap] >= 1e10)) return false; } else if (S.size !== 'all' && !(r[a.adv] >= 2e7)) return false;
    return true;
  }
  function side(d, dir) {
    var a = d.at, up = dir > 0;
    return d.rows.filter(function (r) {
      if (!wanted(d, r)) return false;
      var v = r[a.verdict], share = r[a.up] / r[a.n];
      if (S.only === 'held') return v === (up ? 'held_up' : 'held_down') && (up ? r[a.med] > 0 : r[a.med] < 0);
      return up ? r[a.med] > 0 && share >= 0.6 : r[a.med] < 0 && share <= 0.45;
    }).sort(function (x, y) { return dir * (y[a.med] - x[a.med]); });
  }
  function rowHtml(d, r, bench, up) {
    var a = d.at, run = S.doc.running.month === d.month;
    return '<tr data-t="' + esc(r[0]) + '"' + (bench ? ' class="bench"' : '') + '><th class="n">' + esc(r[0]) + '<small>' + (bench ? 'with dividends' : esc(r[a.name])) + '</small></th><td>' + pc(r[a.med]) + '</td><td>' + (up ? r[a.up] : r[a.n] - r[a.up]) + ' of ' + r[a.n] + '</td><td>' + (bench ? '<span class="mut">–</span>' : pc(r[a.vs_sp])) + '</td><td>' + pc(up ? r[a.gain] : r[a.loss]) + '</td><td>' + pc(up ? r[a.worst] : r[a.best]) + ' <small>' + (up ? r[a.worst_year] : r[a.best_year]) + '</small></td>' + (run ? '<td>' + pc(r[a.now]) + '</td>' : '') + (S.only === 'held' ? '' : '<td class="l">' + tag(r[a.verdict]) + '</td>') + '</tr>';
  }
  function list(d, dir) {
    var up = dir > 0, k = up ? 'up' : 'dn', rows = side(d, dir), n = S.more[k] || SHOW, run = S.doc.running.month === d.month;
    $('sn-' + k + '-h').innerHTML = (up ? 'Pump season' : 'Dump season') + ' <span>' + rows.length + ' ' + (S.kind === 'stock' ? 'stock' : 'ETF') + (rows.length === 1 ? '' : 's') + ', biggest usual move first</span>';
    $('sn-' + k).innerHTML = '<table class="sn-t"><thead><tr><th class="n">Name</th><th title="Half the years did better, half did worse">Usual move</th><th>' + (up ? 'Years up' : 'Years down') + '</th><th title="Average of all its years, less the S&amp;P 500 in the same months">Against S&amp;P</th><th>' + (up ? 'When it rose' : 'When it fell') + '</th><th>' + (up ? 'Worst year' : 'Best year') + '</th>' + (run ? '<th>This ' + FULL[d.month - 1] + '</th>' : '') + (S.only === 'held' ? '' : '<th class="l">Season</th>') + '</tr></thead><tbody>' + rowHtml(d, d.sp, true, up) +
      rows.slice(0, n).map(function (r) { return rowHtml(d, r, false, up); }).join('') + '</tbody></table>' + (rows.length ? '' : '<p class="sn-note" style="padding:0 10px 10px">None in this group.</p>');
    $('sn-' + k + '-more').innerHTML = rows.length > n ? '<button type="button" class="sn-more">Show ' + Math.min(50, rows.length - n) + ' more of ' + rows.length + '</button>' : '';
    $('sn-' + k + '-more').onclick = function (e) { if (near(e, 'button')) { S.more[k] = n + 50; list(d, dir); } };
    $('sn-' + k).onclick = function (e) { var t = near(e, 'tr[data-t]'); if (t) { choose(t.getAttribute('data-t'), d.month - 1); $('s-one').scrollIntoView({ block: 'start' }); } };
    return rows;
  }
  function names(d, rows, n) { return rows.slice(0, n).map(function (r) { return esc(r[0]) + ' (' + pct(r[d.at.med]) + ')'; }).join(', '); }
  function edge(kind, v) { var p = S.rec && S.rec[kind] && S.rec[kind].periods.filter(function (x) { return x.name === '2017 on'; })[0]; return p ? p.rows.filter(function (x) { return x.bucket === v; })[0] : null; }
  function now() {
    var D = S.doc, run = D.running;
    chips('sn-month', MON.map(function (x, i) { return [i + 1, x, i + 1 === run.month ? 'now' : i + 1 === run.month % 12 + 1 ? 'next' : '']; }), S.m, function (k) { S.m = +k; S.more = { up: 0, dn: 0 }; now(); });
    chips('sn-kind', [['stock', 'Stocks'], ['etf', 'ETFs']], S.kind, function (k) { S.kind = k; S.size = k === 'etf' ? 'liq' : 'sp'; S.more = { up: 0, dn: 0 }; now(); });
    chips('sn-size', S.kind === 'stock' ? [['sp', 'S&P 500 members'], ['big', 'Over $10B'], ['all', 'All over $1B']] : [['liq', 'Most traded'], ['all', 'All']], S.size, function (k) { S.size = k; S.more = { up: 0, dn: 0 }; now(); });
    chips('sn-only', [['held', 'Held up in both halves'], ['all', 'Every strong month']], S.only, function (k) { S.only = k; S.more = { up: 0, dn: 0 }; now(); });
    return month(S.m).then(function (d) {
      if (d.month !== S.m) return;
      var a = d.at, up = list(d, 1), dn = list(d, -1), f = FULL[S.m - 1], isNow = S.m === run.month, next = S.m === run.month % 12 + 1, s = d.sp, e = edge(S.kind === 'stock' ? 'stocks' : 'funds', 'held_up'), w = edge(S.kind === 'stock' ? 'stocks' : 'funds', 'held_down');
      $('sn-title').textContent = isNow ? 'In season now: ' + f : next ? 'Next season: ' + f : f;
      $('sn-title-sub').textContent = isNow ? run.sessions_left + ' trading day' + (run.sessions_left === 1 ? '' : 's') + ' left' : next ? 'starts after ' + run.sessions_left + ' more trading day' + (run.sessions_left === 1 ? '' : 's') : '';
      var say = ['<b>The S&amp;P 500 rose in ' + s[a.up] + ' of ' + s[a.n] + ' ' + f + 's since ' + D.calendar[0].from + '; its usual ' + f + ' is ' + pct(s[a.med]) + '.</b> ' + (up.length ? 'Strongest: ' + names(d, up, 3) + '. ' : '') + (dn.length ? 'Weakest: ' + names(d, dn, 3) + '.' : '')];
      if (e && S.kind === 'stock') say.push('Lean on these lightly. Since 2017 such pump seasons beat the average stock by ' + pct(e.vs_all) + ' in their month, not the ' + pct(e.expected) + ' their history promised' + (w ? ', and dump seasons didn’t repeat (' + pct(w.vs_all) + ' against the average stock)' : '') + '.');
      else if (e) say.push('Don’t trade ETFs on these. Since 2017 ETF seasons didn’t repeat: pump seasons came ' + pct(e.vs_all) + ' against the average ETF' + (w ? ', dump seasons ' + pct(w.vs_all) : '') + '.');
      $('sn-read').innerHTML = say.map(function (x) { return '<p>' + x + '</p>'; }).join('');
      $('sn-now-note').textContent = 'Usual move: half the years did better, half worse. “Held up” means the month beat (or trailed) the name’s own ordinary month in the first half of its years and again in the second half, with ten years or more on record.';
    });
  }

  /* ---------- 2. the year at a glance ---------- */
  function cal() {
    var D = S.doc, g = '', v = S.calv;
    chips('sn-cal-m', [[0, 'Usual move'], [1, 'Average move'], [2, 'Years up']], v, function (k) { S.calv = +k; cal(); });
    var h = '<thead><tr><th class="n"></th>' + MON.map(function (m, i) { return '<th' + (i + 1 === D.running.month ? ' class="on"' : '') + '>' + m + '</th>'; }).join('') + '</tr></thead><tbody>';
    D.calendar.forEach(function (r) {
      if (r.group && r.group !== g) { g = r.group; h += '<tr class="g"><th colspan="13">' + esc(g) + '</th></tr>'; }
      h += '<tr data-t="' + esc(r.t) + '"' + (r.t === SP ? ' class="bench"' : '') + '><th class="n">' + esc(r.name) + '<small>' + (r.t === SP ? 'since ' + r.from : esc(r.t) + ' since ' + r.from) + '</small></th>' + r.m.map(function (c, i) {
        if (!c) return '<td class="x">–</td>';
        var x = v === 2 ? 100 * c[2] / c[3] : c[v], held = c[4] === 'held_up' || c[4] === 'held_down';
        return '<td class="' + (held ? 'h' : '') + '" data-m="' + i + '" style="background:' + (v === 2 ? heat(x - 50, 40) : heat(x, 4)) + '">' + (v === 2 ? Math.round(x) + '%' : pct(x)) + '</td>';
      }).join('') + '</tr>';
    });
    $('sn-cal').innerHTML = h + '</tbody>';
    $('sn-cal-note').textContent = 'A blue ring marks a month that held up in both halves of its record. Funds start in different years, so a row with a later start rests on fewer years.';
    $('sn-cal').onclick = function (e) { var t = near(e, 'tr[data-t]'), c = near(e, 'td[data-m]'); if (t) { choose(t.getAttribute('data-t'), c ? +c.getAttribute('data-m') : null); $('s-one').scrollIntoView({ block: 'start' }); } };
    $('sn-cal').onmousemove = function (e) {
      var t = near(e, 'tr[data-t]'), c = near(e, 'td[data-m]'); if (!t || !c) return tip();
      var r = D.calendar.filter(function (x) { return x.t === t.getAttribute('data-t'); })[0], i = +c.getAttribute('data-m'), x = r.m[i];
      tip('<b>' + esc(r.name) + ', ' + FULL[i] + '</b><br>Usual move ' + pct(x[0]) + ', average ' + pct(x[1]) + '<br>Up in ' + x[2] + ' of ' + x[3] + ' years<br>' + VERDICT[x[4]][0], e);
    };
    $('sn-cal').onmouseleave = function () { tip(); };
  }

  /* ---------- 3. one name ---------- */
  function shardOf(t) { if (t === SP) return 'sp'; var r = S.doc.index.filter(function (x) { return x[0] === t; })[0]; return r ? (r[3] < 10 ? '0' : '') + r[3] : null; }
  function choose(t, m) {
    var n = shardOf(t);
    if (n == null) return Promise.resolve();
    S.t = t; if (m != null) S.ym = m; S.grid = false;
    return (S.shards[n] ? Promise.resolve(S.shards[n]) : get('/data/season/n/' + n + '.json').then(function (d) { S.shards[n] = d; return d; })).then(function (d) {
      if (S.t !== t || !d.t[t]) return;
      S.one = d.t[t]; S.one.at = {}; d.cell.forEach(function (c, i) { S.one.at[c] = i; });
      one();
    });
  }
  function best(o, dir) { var b = null; o.three.forEach(function (x, i) { if (x && x[3] >= 5 && (!b || dir * (x[0] - b[1][0]) > 0)) b = [i, x]; }); return b; }
  function one() {
    var o = S.one, a = o.at, idx = S.t === SP, C = o.cells, m = S.ym, c = C[m], hi = null, lo = null;
    C.forEach(function (x, i) { if (x && (hi == null || x[a.med] > C[hi][a.med])) hi = i; if (x && (lo == null || x[a.med] < C[lo][a.med])) lo = i; });
    if (hi == null) { $('sn-one-head').innerHTML = '<h3>' + esc(S.t) + '</h3><p class="sn-note">No full month on record yet.</p>'; return; }
    var up3 = best(o, 1), dn3 = best(o, -1), span = function (i) { return MON[i] + ' to ' + MON[(i + 2) % 12]; }, yrs = o.grid.length;
    $('sn-one-head').innerHTML = '<h3 style="font-size:17px">' + (idx ? 'S&amp;P 500' : esc(S.t)) + ' <span style="font-size:13px">' + (idx ? 'with dividends' : esc(o.name) + (o.cap ? ' · ' + money(o.cap) : '') + (o.sector ? ' · ' + esc(o.sector) : '')) + ' · months since ' + (o.grid[yrs - 1] || [''])[0] + '</span>' + (idx ? '' : ' <a href="/chart.html?s=' + encodeURIComponent(S.t) + '" style="font-size:12.5px;font-weight:400">Open the chart</a>') + '</h3>';
    var tile = function (k, v, s) { return '<div class="sn-tile"><span>' + k + '</span><b>' + v + '</b><small>' + s + '</small></div>'; };
    var line = function (x) { return 'Usually ' + pct(x[a.med]) + ', up ' + x[a.up] + ' of ' + x[a.n] + ' years. ' + VERDICT[x[a.verdict]][0] + '.'; };
    $('sn-tiles').innerHTML = tile('Best month', FULL[hi], line(C[hi])) + tile('Worst month', FULL[lo], line(C[lo])) + (up3 ? tile('Best three months', span(up3[0]), 'Average ' + pct(up3[1][0]) + ', up ' + up3[1][2] + ' of ' + up3[1][3] + ' years') : '') + (dn3 ? tile('Worst three months', span(dn3[0]), 'Average ' + pct(dn3[1][0]) + ', up ' + dn3[1][2] + ' of ' + dn3[1][3] + ' years') : '');
    bars(); path(); years(); grid();
  }
  function W(id) { return Math.max(300, ($(id).clientWidth || 700)); }
  function scale(lo, hi, h, top, bot) { if (hi === lo) hi = lo + 1; return function (v) { return top + (h - top - bot) * (hi - v) / (hi - lo); }; }
  function ticks(lo, hi) { var r = hi - lo, p = Math.pow(10, Math.floor(Math.log(r) / Math.LN10)), s = [0.2, 0.5, 1, 2, 5].map(function (k) { return k * p; }).filter(function (k) { return r / k <= 5; })[0] || p * 10, o = []; for (var v = Math.ceil(lo / s) * s; v <= hi + 1e-9; v += s) o.push(+v.toFixed(6)); return o; }
  function axis(y, lo, hi, w, l) { return ticks(lo, hi).map(function (v) { return '<line class="' + (v === 0 ? 'z' : 'g') + '" x1="' + l + '" x2="' + (w - 8) + '" y1="' + y(v) + '" y2="' + y(v) + '"/><text x="' + (l - 6) + '" y="' + (y(v) + 4) + '" text-anchor="end">' + (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v) + '%</text>'; }).join(''); }
  function bar(x, w, y0, y1, c, attrs) { var t = Math.min(y0, y1), h = Math.max(1.5, Math.abs(y1 - y0)), r = Math.min(4, w / 2, h), up = y1 < y0; return '<path ' + (attrs || '') + ' fill="' + c + '" d="' + (up ? 'M' + x + ' ' + (t + h) + 'V' + (t + r) + 'Q' + x + ' ' + t + ' ' + (x + r) + ' ' + t + 'H' + (x + w - r) + 'Q' + (x + w) + ' ' + t + ' ' + (x + w) + ' ' + (t + r) + 'V' + (t + h) + 'Z' : 'M' + x + ' ' + t + 'V' + (t + h - r) + 'Q' + x + ' ' + (t + h) + ' ' + (x + r) + ' ' + (t + h) + 'H' + (x + w - r) + 'Q' + (x + w) + ' ' + (t + h) + ' ' + (x + w) + ' ' + (t + h - r) + 'V' + t + 'Z') + '"/>'; }
  var UP = '#2ecc8f', DN = '#ff6b6b';
  function draw(id, body, w, h) { var s = $(id); s.setAttribute('viewBox', '0 0 ' + w + ' ' + h); s.setAttribute('preserveAspectRatio', 'none'); s.innerHTML = body; }
  function height(id) { return $(id).clientHeight || 270; }
  function hover(id, l, step, n, html) {
    var s = $(id);
    s.onpointermove = function (e) { var b = s.getBoundingClientRect(), i = Math.floor((e.clientX - b.left - l) / step); if (i < 0 || i >= n) return tip(); var t = html(i); tip(t, e); };
    s.onpointerleave = function () { tip(); };
  }
  function bars() {
    var o = S.one, a = o.at, w = W('sn-bars'), h = height('sn-bars'), l = 46, C = o.cells, v = C.map(function (c) { return c ? c[a.med] : 0; }), hi = Math.max(0.5, Math.max.apply(null, v)), lo = Math.min(-0.5, Math.min.apply(null, v)), pad = (hi - lo) * 0.14;
    hi += pad; lo -= pad; var y = scale(lo, hi, h, 10, 38), step = (w - l - 10) / 12, bw = Math.min(34, step * 0.62), b = axis(y, lo, hi, w, l);
    C.forEach(function (c, i) {
      var x = l + step * i + (step - bw) / 2;
      if (c) b += bar(x, bw, y(0), y(c[a.med]), c[a.med] >= 0 ? UP : DN, 'data-m="' + i + '" opacity="' + (i === S.ym ? 1 : 0.72) + '"');
      b += '<text ' + (i === S.ym ? 'class="v" ' : '') + 'x="' + (l + step * (i + 0.5)) + '" y="' + (h - 21) + '" text-anchor="middle">' + (step < 34 ? MON[i][0] : MON[i]) + '</text>' + (c ? '<text x="' + (l + step * (i + 0.5)) + '" y="' + (h - 7) + '" text-anchor="middle" style="font-size:10px">' + (step < 34 ? Math.round(100 * c[a.up] / c[a.n]) : c[a.up] + '/' + c[a.n]) + '</text>' : '');
    });
    draw('sn-bars', b, w, h);
    hover('sn-bars', l, step, 12, function (i) { var c = C[i]; return !c ? '' : '<b>' + FULL[i] + '</b><br>Usual move ' + pct(c[a.med]) + ', average ' + pct(c[a.avg]) + '<br>Up in ' + c[a.up] + ' of ' + c[a.n] + ' years<br>Best ' + pct(c[a.best]) + ' (' + c[a.best_year] + '), worst ' + pct(c[a.worst]) + ' (' + c[a.worst_year] + ')<br>' + (ok(c[a.vs_sp]) ? 'Against the S&amp;P 500 ' + pct(c[a.vs_sp]) + '<br>' : '') + VERDICT[c[a.verdict]][0]; });
    $('sn-bars').onclick = function (e) { var b = $('sn-bars').getBoundingClientRect(), i = Math.floor((e.clientX - b.left - l) / step); if (i >= 0 && i < 12) { S.ym = i; bars(); years(); } };
  }
  function path() {
    var o = S.one, L = [['All ' + o.path_years + ' whole years', o.path, '#8a91a0'], ['Last ten years', o.path10, '#d28e05'], [String(S.doc.as_of.slice(0, 4)), o.year, '#4da3ff']].filter(function (x) { return x[1] && x[1].length; });
    if (!L.length) { draw('sn-path', '', 100, 100); $('sn-path-key').textContent = 'Not enough whole years yet.'; return; }
    var w = W('sn-path'), h = height('sn-path'), l = 52, all = [0]; L.forEach(function (x) { all = all.concat(x[1]); });
    var hi = Math.max.apply(null, all), lo = Math.min.apply(null, all), p = (hi - lo) * 0.08 || 1; hi += p; lo -= p;
    var y = scale(lo, hi, h, 10, 24), X = function (i) { return l + (w - l - 10) * i / 52; }, b = axis(y, lo, hi, w, l);
    for (var i = 0; i < 12; i++) if (w > 480 || i % 2 === 0) b += '<text x="' + X((i + 0.5) * 52 / 12) + '" y="' + (h - 7) + '" text-anchor="middle">' + MON[i] + '</text>';
    L.forEach(function (x) { b += '<path fill="none" stroke="' + x[2] + '" stroke-width="2" stroke-linejoin="round" d="M' + X(0) + ' ' + y(0) + x[1].map(function (v, i) { return 'L' + X(i + 1).toFixed(1) + ' ' + y(v).toFixed(1); }).join('') + '"/>'; });
    draw('sn-path', b, w, h);
    $('sn-path-key').innerHTML = L.map(function (x) { return '<span><i style="background:' + x[2] + '"></i>' + esc(x[0]) + '</span>'; }).join('');
    hover('sn-path', l, (w - l - 10) / 52, 52, function (i) { return '<b>Week ' + (i + 1) + ', ' + MON[Math.min(11, Math.floor((i + 0.5) * 12 / 52))] + '</b><br>' + L.map(function (x) { return x[1][i] == null ? '' : esc(x[0]) + ': ' + pct(x[1][i]) + ' since January 1'; }).filter(Boolean).join('<br>'); });
  }
  function series(m) { return S.one.grid.slice().reverse().map(function (r) { return [r[0], r[m + 1]]; }).filter(function (x) { return ok(x[1]); }); }
  function years() {
    var m = S.ym, v = series(m), chg = S.yv === 'change', a = S.one.at, c = S.one.cells[m];
    chips('sn-yr-m', MON.map(function (x, i) { return [i, x]; }), m, function (k) { S.ym = +k; bars(); years(); });
    chips('sn-yr-v', [['move', 'Move'], ['change', 'Change on the year before']], S.yv, function (k) { S.yv = k; years(); });
    $('sn-years-h').innerHTML = FULL[m] + ' in every year <span>' + (chg ? 'points better or worse than the ' + FULL[m] + ' before' : 'and its ten-year average, to see the season strengthen or fade') + '</span>';
    var ten = v.map(function (x, i) { var q = v.slice(Math.max(0, i - 9), i + 1); return q.length < 10 ? null : q.reduce(function (s, y) { return s + y[1]; }, 0) / q.length; });
    var d = chg ? v.map(function (x, i) { return [x[0], i && v[i - 1][0] === x[0] - 1 ? x[1] - v[i - 1][1] : null]; }) : v;
    var w = W('sn-years'), h = height('sn-years'), l = 52, u = d.map(function (x) { return x[1] || 0; }).concat([0]), hi = Math.max.apply(null, u), lo = Math.min.apply(null, u), p = (hi - lo) * 0.08 || 1; hi += p; lo -= p;
    if (!v.length) { draw('sn-years', '', w, h); $('sn-years-note').textContent = 'No ' + FULL[m] + ' on record yet.'; return; }
    var y = scale(lo, hi, h, 10, 24), step = (w - l - 10) / d.length, bw = Math.max(2, Math.min(24, step - 2)), b = axis(y, lo, hi, w, l), every = Math.ceil(42 / step);
    d.forEach(function (x, i) { var X = l + step * i + (step - bw) / 2; if (ok(x[1])) b += bar(X, bw, y(0), y(x[1]), x[1] >= 0 ? UP : DN); if ((d.length - 1 - i) % every === 0) b += '<text x="' + (l + step * (i + 0.5)) + '" y="' + (h - 7) + '" text-anchor="middle">' + (step * every < 60 ? '’' + String(x[0]).slice(2) : x[0]) + '</text>'; });
    if (!chg) { var pts = ten.map(function (t, i) { return t == null ? null : (l + step * (i + 0.5)).toFixed(1) + ' ' + y(t).toFixed(1); }).filter(Boolean); if (pts.length > 1) b += '<path fill="none" stroke="#e8ebf1" stroke-width="2" d="M' + pts.join('L') + '"/>'; }
    draw('sn-years', b, w, h);
    hover('sn-years', l, step, d.length, function (i) { return '<b>' + FULL[m] + ' ' + d[i][0] + '</b><br>' + (chg ? (ok(d[i][1]) ? (d[i][1] < 0 ? '−' : '+') + Math.abs(d[i][1]).toFixed(1) + ' points on the year before<br>' : '') + 'Move ' + pct(v[i][1]) : 'Move ' + pct(v[i][1]) + (ten[i] == null ? '' : '<br>Ten-year average ' + pct(ten[i]))); });
    $('sn-years-note').innerHTML = c ? (S.t === SP ? 'The S&amp;P 500' : esc(S.t)) + ' rose in ' + c[a.up] + ' of ' + c[a.n] + ' ' + FULL[m] + 's: ' + pct(c[a.gain]) + ' on average when it rose, ' + pct(c[a.loss]) + ' when it fell. The last ten averaged ' + pct(c[a.avg10]) + ', all of them ' + pct(c[a.avg]) + '. ' + VERDICT[c[a.verdict]][2] + '.' + (chg ? '' : ' The white line is the ten-year average.') : '';
  }
  function grid() {
    var o = S.one, G = o.grid, long = o.long && S.grid ? o.long.grid.filter(function (r) { return r[0] < G[G.length - 1][0]; }) : [], n = S.grid ? G.length : Math.min(16, G.length), top = 0, all = [];
    G.forEach(function (r) { r.slice(1).forEach(function (v) { if (ok(v)) all.push(Math.abs(v)); }); }); all.sort(function (a, b) { return a - b; }); top = Math.max(3, all[Math.floor(all.length * 0.9)] || 5);
    var row = function (r) { return '<tr><th class="n">' + r[0] + '</th>' + r.slice(1).map(function (v) { return ok(v) ? '<td style="background:' + heat(v, top) + '">' + pct(v) + '</td>' : '<td class="x"></td>'; }).join('') + '</tr>'; };
    $('sn-grid').innerHTML = '<thead><tr><th class="n"></th>' + MON.map(function (m) { return '<th>' + m + '</th>'; }).join('') + '</tr></thead><tbody>' + G.slice(0, n).map(row).join('') + (long.length ? '<tr class="g"><th colspan="13">Before ' + G[G.length - 1][0] + ', price only, without dividends</th></tr>' + long.map(row).join('') : '') + '</tbody>';
    $('sn-grid-more').innerHTML = !S.grid && (G.length > n || o.long) ? '<button type="button" class="sn-more">Show every year since ' + (o.long ? o.long.grid[o.long.grid.length - 1][0] : G[G.length - 1][0]) + '</button>' : '';
    $('sn-grid-more').onclick = function (e) { if (near(e, 'button')) { S.grid = true; grid(); } };
  }
  function find() {
    var q = $('sn-q'), box = $('sn-hits'), at = 0, hits = [];
    var show = function () { box.innerHTML = hits.map(function (x, i) { return '<button type="button" data-t="' + esc(x[0]) + '"' + (i === at ? ' class="on"' : '') + '><b>' + esc(x[0]) + '</b><small>' + esc(x[1]) + (x[4] ? ' · ' + x[4] + ' years' : '') + '</small></button>'; }).join(''); };
    var take = function (t) { q.value = ''; hits = []; show(); q.blur(); choose(t); };
    q.oninput = function () {
      var s = q.value.trim().toUpperCase(); at = 0;
      hits = !s ? [] : [[SP, 'with dividends', 'index', 0, 0]].concat(S.doc.index).map(function (x) { var t = x[0], n = x[1].toUpperCase(); return [t === s ? 0 : t.indexOf(s) === 0 ? 1 : (' ' + n).indexOf(' ' + s) >= 0 ? 2 : n.indexOf(s) >= 0 ? 3 : 9, x]; }).filter(function (x) { return x[0] < 9; }).sort(function (a, b) { return a[0] - b[0] || b[1][4] - a[1][4]; }).slice(0, 12).map(function (x) { return x[1]; });
      if (s && !hits.length) box.innerHTML = '<button type="button" disabled><small>Not measured: stocks need $1 billion of market value, ETFs $5 million traded a day, and dividends that add up.</small></button>'; else show();
    };
    q.onkeydown = function (e) { if (e.key === 'Enter' && hits[at]) take(hits[at][0]); else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { at = Math.max(0, Math.min(hits.length - 1, at + (e.key === 'ArrowDown' ? 1 : -1))); show(); e.preventDefault(); } else if (e.key === 'Escape') { hits = []; show(); } };
    box.onclick = function (e) { var t = near(e, 'button[data-t]'); if (t) take(t.getAttribute('data-t')); };
  }

  /* ---------- 4. does it repeat ---------- */
  function test() {
    var R = S.rec;
    if (!R) { $('sn-test-read').innerHTML = '<p class="sn-note">The test runs again on the 3rd of each month; its result isn’t here yet.</p>'; ['sn-test', 'sn-edge', 'sn-luck'].forEach(function (i) { $(i).innerHTML = ''; }); return; }
    var NAME = { held_up: 'Pump season that held up', once_up: 'Pump season, one half only', none: 'Looks like luck', once_down: 'Dump season, one half only', held_down: 'Dump season that held up' };
    var P = function (k, n) { return R[k].periods.filter(function (x) { return x.name === n; })[0].rows; }, F = function (k, n, b) { return P(k, n).filter(function (x) { return x.bucket === b; })[0]; };
    var a = F('stocks', '2017 on', 'held_up'), b = F('stocks', '2017 on', 'held_down'), f = F('funds', '2017 on', 'held_up'), bk = R.stocks.books['2008 on'];
    $('sn-test-sub').textContent = 'each month since 2008, on companies as they were then, failed ones included';
    $('sn-test-read').innerHTML = '<p class="sn-note" style="font-size:13.5px">' + (a ? '<b>A stock’s pump season repeats a little.</b> Since 2017 it did ' + pct(a.vs_all) + ' against the average stock in its month and beat the middle stock ' + a.ahead + '% of the time; history had promised ' + pct(a.expected) + '. ' : '') + (b ? '<b>Dump seasons ' + (b.vs_all < -0.2 && b.t < -1.5 ? 'did repeat' : 'didn’t repeat') + ':</b> ' + pct(b.vs_all) + ' against the average stock. ' : '') + (f ? '<b>ETF seasons ' + (f.vs_all > 0.2 && f.t > 1.5 ? 'did repeat' : 'didn’t repeat') + ':</b> ' + pct(f.vs_all) + ' against the average ETF.' : '') + '</p>' +
      '<p class="sn-note">Buying every pump season that held up, month after month since 2008, made ' + pct(bk.held_up.year) + ' a year after costs, with a worst fall of ' + pct(bk.held_up.worst, 0) + '. The average large stock made ' + pct(bk.all.year) + ' (' + pct(bk.all.worst, 0) + ') and the S&amp;P 500 ' + pct(bk.sp.year) + ' (' + pct(bk.sp.worst, 0) + ').</p>';
    var row = function (k, v, lab) { var e = F(k, '2008 to 2016', v), l = F(k, '2017 on', v); if (!l) return ''; var cell = function (x) { return x ? '<td>' + x.cases.toLocaleString('en-US') + '</td><td>' + pc(x.expected) + '</td><td>' + pc(x.vs_all) + '</td><td>' + x.ahead + '%</td>' : '<td>–</td><td>–</td><td>–</td><td>–</td>'; }; return '<tr><th class="n" style="font-weight:500">' + lab + '</th>' + cell(e) + cell(l) + '</tr>'; };
    var head = function (x) { return '<tr class="bench"><th class="n">' + x + '</th><td colspan="4"></td><td colspan="4"></td></tr>'; };
    $('sn-test').innerHTML = '<table class="sn-t"><thead><tr><th class="n"></th><th colspan="4" style="text-align:center">2008 to 2016</th><th colspan="4" style="text-align:center">2017 on</th></tr><tr><th class="n">Label before the month</th>' + '<th>Cases</th><th>History promised</th><th>Came, against average</th><th>Beat the middle one</th>'.repeat(2) + '</tr></thead><tbody>' + head('Stocks') + Object.keys(NAME).map(function (v) { return row('stocks', v, NAME[v]); }).join('') + head('ETFs') + Object.keys(NAME).map(function (v) { return row('funds', v, NAME[v]); }).join('') + '</tbody></table>';
    var Y = R.stocks.years.filter(function (x) { return x[3]; }), w = W('sn-edge'), h = height('sn-edge'), l = 52, u = Y.map(function (x) { return x[2]; }).concat([0]), hi = Math.max.apply(null, u), lo = Math.min.apply(null, u), p = (hi - lo) * 0.1; hi += p; lo -= p;
    var y = scale(lo, hi, h, 10, 24), step = (w - l - 10) / Y.length, bw = Math.min(26, step - 3), s = axis(y, lo, hi, w, l);
    Y.forEach(function (x, i) { s += bar(l + step * i + (step - bw) / 2, bw, y(0), y(x[2]), x[2] >= 0 ? UP : DN) + (step > 34 || (Y.length - 1 - i) % 2 === 0 ? '<text x="' + (l + step * (i + 0.5)) + '" y="' + (h - 7) + '" text-anchor="middle">' + (step > 34 ? x[0] : '’' + String(x[0]).slice(2)) + '</text>' : ''); });
    draw('sn-edge', s, w, h);
    hover('sn-edge', l, step, Y.length, function (i) { var x = Y[i]; return '<b>' + x[0] + '</b><br>' + x[3].toLocaleString('en-US') + ' pump seasons<br>' + pct(x[2]) + ' a month against the average stock'; });
    var K = R.luck.kinds;
    $('sn-luck').innerHTML = 'Of today’s ' + R.luck.seasons.toLocaleString('en-US') + ' seasons with ten years or more, ' + K.held_up.found.toLocaleString('en-US') + ' pump and ' + K.held_down.found.toLocaleString('en-US') + ' dump seasons held up in both halves. Dealing each year’s months out at random leaves about ' + K.held_up.by_luck.toLocaleString('en-US') + ' and ' + K.held_down.by_luck.toLocaleString('en-US') + ', so ' + (K.held_up.found > K.held_up.luck_high ? 'some pump seasons are real, but many of them are luck' : 'most of them could be luck') + '.';
  }

  /* ---------- 5. live, 6. method ---------- */
  function live() {
    var L = S.doc.live || [];
    if (!L.length) { $('sn-live').innerHTML = '<p class="sn-note">The first list is written in the last five trading days of the month, then graded when the month is over.</p>'; return; }
    var cell = function (x) { return x ? pc(x.avg) + ' <small>' + x.ahead + ' of ' + x.n + ' beat the middle one</small>' : '–'; };
    $('sn-live').innerHTML = '<div class="sn-scroll"><table class="sn-t"><thead><tr><th class="n">Month</th><th>Pump list</th><th>Dump list</th><th>S&amp;P 500</th><th>All names</th><th>Pump list did</th><th>Dump list did</th></tr></thead><tbody>' + L.map(function (x) { var r = x.result; return '<tr><th class="n">' + FULL[+x.month.slice(5) - 1] + ' ' + x.month.slice(0, 4) + '<small>written ' + day(x.written) + '</small></th><td>' + x.up + '</td><td>' + x.down + '</td>' + (r ? '<td>' + pc(r.sp) + '</td><td>' + pc(r.all) + '</td><td>' + cell(r.up) + '</td><td>' + cell(r.down) + '</td>' : '<td colspan="4" class="l mut">graded when the month is over</td>') + '</tr>'; }).join('') + '</tbody></table></div>';
  }
  function method() {
    var D = S.doc;
    $('sn-method').innerHTML = '<ul><li><b>What is measured:</b> ' + D.stocks.toLocaleString('en-US') + ' US stocks worth $1 billion or more and ' + D.funds.toLocaleString('en-US') + ' ETFs trading $5 million or more a day with at least ten years of a month. ' + D.too_short.toLocaleString('en-US') + ' more are too young to judge and can still be looked up. Leveraged, inverse and volatility funds are left out' + (D.set_aside ? ', and so are ' + D.set_aside + ' names whose dividends don’t add up in the price source' : '') + '.</li><li><b>Moves:</b> last close of one month to last close of the next, with dividends and splits counted, since January 1988, the first year of the S&amp;P 500 with dividends.</li><li><b>Held up:</b> the month did better (or worse) than the name’s own ordinary month in the first half of its years and again in the second half, each by 1.3 standard errors or more. That bar was set on 2008 to 2016 and checked on 2017 on.</li><li><b>Limits:</b> today’s list holds companies that survived, so their past looks better than it was; the test above doesn’t have that flaw. A month’s move also hides what happened inside it.</li><li><b>Sources:</b> ' + D.sources.map(function (s) { return '<a href="' + esc(s.url) + '">' + esc(s.name) + '</a>, ' + esc(s.note); }).join('; ') + '. Updated on trading days after the close.</li></ul>';
  }

  function hash() {
    var h = decodeURIComponent((location.hash || '').slice(1)), t = /(?:^|&)t=([^&]+)/.exec(h), m = /(?:^|&)m=(\d+)/.exec(h);
    return { t: t && t[1].toUpperCase(), m: m && +m[1] >= 1 && +m[1] <= 12 ? +m[1] : null, s: /^s-/.test(h) ? h : null };
  }
  function start() {
    Promise.all([get('/data/season.json'), get('/data/season/record.json').catch(function () { return null; })]).then(function (r) {
      S.doc = r[0]; S.rec = r[1];
      var D = S.doc, h = hash();
      S.m = h.m || D.focus; S.ym = S.m - 1;
      $('sn-status').textContent = 'Closing prices of ' + day(D.as_of) + ' · ' + D.stocks.toLocaleString('en-US') + ' stocks and ' + D.funds.toLocaleString('en-US') + ' ETFs · since 1988 where they existed';
      cal(); test(); live(); method(); find();
      return Promise.all([now(), choose(h.t && shardOf(h.t) != null ? h.t : SP)]).then(function () {
        document.documentElement.setAttribute('data-sn-ready', '1');
        var to = h.s || (h.t ? 's-one' : null); if (to && $(to)) $(to).scrollIntoView({ block: 'start' });
      });
    }).catch(function (e) { $('sn-status').textContent = 'The seasons didn’t load (' + e.message + '). Reload the page to try again.'; });
    window.addEventListener('hashchange', function () { if (!S.doc) return; var h = hash(); if (h.m) { S.m = h.m; now(); } if (h.t) choose(h.t).then(function () { $('s-one').scrollIntoView({ block: 'start' }); }); });
    var w = window.innerWidth, wait = 0;
    window.addEventListener('resize', function () { if (window.innerWidth === w) return; w = window.innerWidth; clearTimeout(wait); wait = setTimeout(function () { if (S.one) { bars(); path(); years(); } if (S.doc) test(); }, 200); });
  }
  window.JHSeason = { state: S, choose: choose, month: function (m) { S.m = m; return now(); }, view: function (k, v) { S[k] = v; return now(); } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
