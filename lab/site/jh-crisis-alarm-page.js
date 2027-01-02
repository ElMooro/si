/* jh-crisis-alarm-page.js 1.0.0 jh-reskin-skip - crisis-alarm.html. Reads data/crisis-alarm.json, data/crisis-alarm/history.json and, for a past day,
   data/crisis-alarm/day/<day>.json (justhodl-crisis-alarm, every morning). The strip itself is jh-crisis-alarm.js, the same on every page. */
(function () {
  'use strict';
  var A = window.JHCrisisAlarm, $ = function (id) { return document.getElementById(id); }, S = { h: null, d: null, span: 'all', view: 'copp', lv: 3 };
  var FILL = ['#232833', '#c98a1b', '#e0592a', '#ff2d45'], NAMES = ['Calm', 'Level 1, warning', 'Level 2, major warning', 'Level 3, red'];
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + +d.slice(8, 10) + ', ' + d.slice(0, 4) : '–'; }
  function num(d) { return Date.parse(d + 'T00:00:00Z') / 864e5; }
  function iso(x) { return new Date(Math.round(x) * 864e5).toISOString().slice(0, 10); }
  function fx(v, n) { return v == null ? '–' : (v < 0 ? '−' : '') + Math.abs(v).toFixed(n); }
  function pc(v, n) { return v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(n == null ? 1 : n) + '%'; }
  function col(v) { return v == null ? '–' : '<span class="' + (v < 0 ? 'ng' : 'pg') + '">' + pc(v) + '</span>'; }
  function tag(l) { return '<span class="lv lv' + l + '">' + (l === 3 ? 'Red' : l ? 'Level ' + l : 'No alarm') + '</span>'; }
  function get(u) { return fetch(u + '?t=' + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function chips(id, list, cur, cb) {
    $(id).innerHTML = list.map(function (x) { return '<button type="button" class="chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    $(id).onclick = function (e) { var t = e.target.closest('[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }

  /* ---------- today, or a past day ---------- */
  function now(d, g) {
    A.style(document); A.paint($('ca-main'), d, g);
    var s = A.state(d);
    $('ca-ends').innerHTML = (d.ends ? '<b>When it ends:</b> ' + esc(d.ends) + ' ' : '') + (d.notices || []).map(esc).join(' ') + (!d.replay && s.level > 0 ? ' Buys open again only when the S&amp;P 500, the sector and the stock also rise in Copp.' : '') + (d.generated_at && !d.replay ? ' <span class="mut">Read ' + new Date(d.generated_at).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + ' Chicago time.</span>' : '');
    $('ca-cards').innerHTML = d.readings.map(function (r) {
      var big = { rising: 'Rising in Copp', falling: 'Not rising in Copp', missing: 'No fresh reading', spike: 'Spiking', calendar: 'Calendar jump', calm: 'Calm' }[r.state], t = '';
      if (r.id !== 'repo') {
        t = '<p>' + esc(r.words) + '</p><p>Copp <span class="n">' + fx(r.copp, 1) + '</span>, four weeks earlier <span class="n">' + fx(r.copp4, 1) + '</span>. ' + (r.id === 'dollar' ? 'Index' : 'Yield') + ' <span class="n">' + fx(r.value, 2) + r.unit + '</span> on ' + day(r.date) + '.</p>';
        if (r.beside) t += '<p>Beside it, the CCC spread over Treasuries: ' + (r.beside.state === 'missing' ? 'no reading' : r.beside.state + ' in Copp since ' + day(r.beside.since)) + (r.beside.value != null ? ', <span class="n">' + fx(r.beside.value, 2) + '</span> points on ' + day(r.beside.date) : '') + '.</p>';
      } else t = '<p>' + esc(r.words) + '</p><p>Rate <span class="n">' + fx(r.value, 2) + '%</span> on ' + day(r.date) + (r.low === r.top ? '. The Fed\u2019s target is <span class="n">' : '. The Fed\u2019s range is <span class="n">' + fx(r.low, 2) + '% to ') + fx(r.top, 2) + '%</span>' + (r.iorb != null ? ', and it pays banks <span class="n">' + fx(r.iorb, 2) + '%</span> on reserves' : '') + '.</p>' + (r.jump != null ? '<p>A spike needs <span class="n">' + fx(r.needs / 100, 2) + ' points</span> above normal; it stands at <span class="n">' + fx(r.jump / 100, 2) + '</span>.</p>' : '');
      return '<div class="card' + (r.bad ? ' bad' : '') + '"><h3>' + esc(r.name) + '</h3><strong>' + big + '</strong>' + t + '</div>';
    }).join('');
  }
  function pick(k) {
    var past = k && k !== 'today' ? k : null;
    chips('ca-days', [['today', 'Today'], ['2008-09-15', 'Sep 15, 2008: Lehman fails'], ['2007-08-10', 'Aug 10, 2007: the first freeze'], ['2000-08-15', 'Aug 15, 2000'], ['1998-08-31', 'Aug 31, 1998: Russia'], ['2019-09-18', 'Sep 18, 2019: repo spike'], ['2020-03-16', 'Mar 16, 2020: Covid']], past || 'today', pick);
    return A.load(past).then(function (x) { if (!x[0]) throw new Error('no alarm file'); if (!past) S.d = x[0]; now(x[0], x[1]); document.documentElement.setAttribute('data-ca-day', past || 'today'); });
  }

  /* ---------- charts: one line each, the same days under each other ---------- */
  function weekly(x) { var t = typeof x[0] === 'string' ? x[1].map(function (_, k) { return num(x[0]) + 7 * k; }) : x[0].map(num); return t.map(function (d, k) { return [d, x[1][k]]; }); }
  function year(p) { var at = {}; p.forEach(function (q) { at[q[0]] = q[1]; }); return p.filter(function (q) { return at[q[0] - 364] > 0; }).map(function (q) { return [q[0], 100 * (q[1] / at[q[0] - 364] - 1)]; }); }
  function lines() {
    var h = S.h, R = h.repo, v = S.view, pt = function (y) { return weekly(y); };
    var repo = R.d.map(function (d, k) { return [num(d), R.jump[k] == null ? null : R.jump[k] / 100, R.cal[k]]; }).filter(function (q) { return q[1] != null; });
    return [{ n: 'S&P 500', s: v === 'year' ? 'change on a year' : 'weekly closes, each step up the same percent', p: v === 'year' ? year(pt(h.spx)) : pt(h.spx), log: v !== 'year', u: v === 'year' ? '%' : '', c: '#c3c9d4', f: 0 },
      { n: 'Dollar index', s: v === 'copp' ? 'Copp' : v === 'year' ? 'change on a year' : 'weekly closes', p: v === 'copp' ? pt(h.dollar) : v === 'year' ? year(pt(h.dollar_px)) : pt(h.dollar_px), u: v === 'year' ? '%' : '', c: '#3987e5', f: 1, t: v === 'copp' ? 'dollar' : null },
      { n: 'CCC bonds, yield to worst', s: v === 'copp' ? 'Copp, from 1999' : v === 'year' ? 'change on a year, points' : '%', p: v === 'copp' ? pt(h.ccc) : v === 'year' ? (function (p) { var at = {}; p.forEach(function (q) { at[q[0]] = q[1]; }); return p.filter(function (q) { return at[q[0] - 364] != null; }).map(function (q) { return [q[0], q[1] - at[q[0] - 364]]; }); })(pt(h.ccc_y)) : pt(h.ccc_y), u: v === 'level' ? '%' : '', c: '#d95926', f: 1, t: v === 'copp' ? 'ccc' : null },
      { n: 'Overnight repo above its normal', s: 'percentage points, from 1998. Grey bars are month ends and other calendar days, not counted. Dashed: where a spike starts', p: repo, bars: true, u: ' points', c: '#c98500', f: 2, cap: 1.2 }];
  }
  function level(x) { var L = 0, s = S.h.spells; for (var k = 0; k < s.length; k++) if (num(s[k][0]) <= x) L = s[k][2]; else break; return L; }
  function ticks(a, b, n) { var r = b - a || 1, st = Math.pow(10, Math.floor(Math.log10(r / n))), e = r / n / st; st *= e > 5 ? 10 : e > 2 ? 5 : e > 1 ? 2 : 1; var o = []; for (var v = Math.ceil(a / st) * st; v <= b + 1e-9; v += st) o.push(+v.toFixed(6)); return o; }
  function charts() {
    var box = $('ca-charts'), W = Math.max(320, box.clientWidth || 1000), end = num(S.h.as_of), a = S.span === 'all' ? num('1996-01-01') : S.span === '2008' ? num('2006-06-01') : end - 365.25 * +S.span, b = S.span === '2008' ? num('2009-12-31') : end;
    var L = 52, Rr = 14, X = function (d) { return L + (d - a) / (b - a) * (W - L - Rr); }, H = W < 600 ? 150 : 176, out = '';
    S.geo = { a: a, b: b, L: L, W: W, Rr: Rr };
    S.ln = lines();
    S.ln.forEach(function (q, i) {
      var p = q.p.filter(function (z) { return z[0] >= a && z[0] <= b; }), v = p.map(function (z) { return z[1]; }); q.in = p;
      if (!v.length) return;
      var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v); if (q.cap && hi > q.cap) hi = q.cap; if (!q.log && (q.bars || lo > 0 === false)) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); } if (q.bars) lo = Math.max(lo, -.4);
      var pad = (hi - lo) * .06 || .1, f = q.log ? Math.log : function (z) { return z; }; if (q.log) { lo *= .94; hi *= 1.04; } else { lo -= pad; hi += pad; }
      var top = 20, bot = H - 18, Y = function (z) { z = Math.max(lo, Math.min(hi, z)); return top + (f(hi) - f(z)) / (f(hi) - f(lo)) * (bot - top); }, s = '';
      S.h.spells.forEach(function (w) { var x0 = Math.max(a, num(w[0])), x1 = Math.min(b, w[1] ? num(w[1]) : end); if (x1 > x0) s += '<rect x="' + X(x0).toFixed(1) + '" y="4" width="' + Math.max(1, X(x1) - X(x0)).toFixed(1) + '" height="8" fill="' + FILL[w[2]] + '"/>'; });
      var tk = q.log ? [500, 1000, 2000, 4000, 8000].filter(function (z) { return z > lo && z < hi; }) : ticks(lo, hi, 3);
      if (q.log && tk.length < 2) tk = ticks(lo, hi, 3);
      tk.forEach(function (z) { s += '<line class="' + (z === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(z).toFixed(1) + '" y2="' + Y(z).toFixed(1) + '"/><text x="' + (L - 6) + '" y="' + (Y(z) + 4).toFixed(1) + '" text-anchor="end">' + fx(z, Math.abs(z) < 5 && z % 1 ? 1 : 0) + '</text>'; });
      var y0 = +iso(a).slice(0, 4), y1 = +iso(b).slice(0, 4), st = Math.max(1, Math.ceil((y1 - y0) / (W < 600 ? 5 : 11)));
      for (var y = y0 + 1; y <= y1; y += st) s += '<text x="' + X(num(y + '-01-01')).toFixed(1) + '" y="' + (H - 4) + '" text-anchor="middle">' + y + '</text>';
      if (q.bars) { var on = '', off = ''; p.forEach(function (z) { if (Math.abs(z[1]) < .015) return; var m = 'M' + X(z[0]).toFixed(1) + ' ' + Y(0).toFixed(1) + 'V' + Y(z[1]).toFixed(1); if (z[2]) off += m; else on += m; }); s += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(.15).toFixed(1) + '" y2="' + Y(.15).toFixed(1) + '" stroke="#ff6a4d" stroke-dasharray="4 4"/><path d="' + off + '" stroke="#4a5160" stroke-width="1"/><path d="' + on + '" stroke="' + q.c + '" stroke-width="1.3"/>'; }
      else { var d = ''; p.forEach(function (z, k) { d += (k && z[0] - p[k - 1][0] < 40 ? 'L' : 'M') + X(z[0]).toFixed(1) + ' ' + Y(z[1]).toFixed(1); }); s += '<path d="' + d + '" fill="none" stroke="' + q.c + '" stroke-width="1.8" stroke-linejoin="round"/>'; }
      var z = p[p.length - 1];
      out += '<div class="pn"><b>' + esc(q.n) + '</b><span>' + esc(q.s) + '</span><span class="v">' + fx(z[1], q.f) + q.u + '</span><span class="mut">' + day(iso(z[0])) + '</span></div><svg class="ch" data-i="' + i + '" viewBox="0 0 ' + W + ' ' + H + '" height="' + H + '" role="img" aria-label="' + esc(q.n + ', ' + q.s) + '">' + s + '<line class="cross" x1="-9" x2="-9" y1="14" y2="' + bot + '" stroke="#e8ebf1" stroke-opacity=".5"/></svg>';
    });
    box.innerHTML = out;
  }
  function hover(e) {
    var g = S.geo, el = e.target.closest && e.target.closest('svg.ch'), t = $('tip');
    if (!g || !el) { t.hidden = true; [].forEach.call(document.querySelectorAll('.cross'), function (c) { c.setAttribute('x1', -9); c.setAttribute('x2', -9); }); return; }
    var r = el.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * g.W, d = g.a + (x - g.L) / (g.W - g.L - g.Rr) * (g.b - g.a);
    if (d < g.a || d > g.b) { t.hidden = true; return; }
    [].forEach.call(document.querySelectorAll('.cross'), function (c) { c.setAttribute('x1', x); c.setAttribute('x2', x); });
    var h = '<b>' + day(iso(d)) + '</b><br>' + tag(level(d));
    S.ln.forEach(function (q) { var p = q.in || [], i = 0, j = p.length; while (i < j) { var m = (i + j) >> 1; if (p[m][0] < d) i = m + 1; else j = m; } var z = p[i] && p[i - 1] && d - p[i - 1][0] < p[i][0] - d ? p[i - 1] : p[i] || p[i - 1]; if (z && Math.abs(z[0] - d) < 12) h += '<br>' + esc(q.n) + ' ' + fx(z[1], q.f) + q.u; });
    t.innerHTML = h; t.hidden = false; t.style.left = Math.max(6, Math.min(window.innerWidth - t.offsetWidth - 8, e.clientX + 16)) + 'px'; t.style.top = Math.max(6, Math.min(window.innerHeight - t.offsetHeight - 8, e.clientY + 16)) + 'px';
  }

  /* ---------- the test ---------- */
  function test() {
    var T = S.h.test, l = T.levels, red = l[2], usd = function (v) { return '$' + Math.round(v).toLocaleString('en-US'); }, h = l[0].all, r = T.red_then_his_rule;
    $('ca-test-say').innerHTML = 'Red is the level that earned its place: selling on red and coming back when it ended made <b>' + red.all.ret + '% a year</b> against ' + h.hold + '% for holding, with a worst fall of <b>' + fx(red.all.worst, 0) + '%</b> instead of ' + fx(h.hold_worst, 0) + '%. Only ' + red.luck_ret + ' of 100 shuffled copies of the same alarm earned as much. It is still only ' + red.starts.length + ' alarms, and most of the gain comes from 2000 and 2008. Level 1 alone did no better than luck as a reason to sell: read it as your stop on new buys, which cost a monthly saver about ' + (100 * (1 - l[0].saver[1] / l[0].saver[2])).toFixed(0) + '% by the end.';
    var row = function (n, s, x, sv, w) { return '<tr><th>' + n + '<small>' + s + '</small></th><td>' + x.away + '%</td><td>' + x.ret + '%</td><td>' + fx(x.worst, 0) + '%</td><td>' + w[0] + '</td><td>' + w[1] + '</td><td>' + (sv ? usd(sv[1]) : '–') + '</td></tr>'; };
    $('ca-levels').innerHTML = '<thead><tr><th class="l">Since January 1996</th><th>Time out<br>of the market</th><th>Return<br>a year</th><th>Worst<br>fall</th><th>1996<br>to 2010</th><th>2011<br>to now</th><th>$100 a month,<br>new money waits</th></tr></thead><tbody><tr class="bench"><th>S&amp;P 500, held<small>with dividends</small></th><td>0%</td><td>' + h.hold + '%</td><td>' + fx(h.hold_worst, 0) + '%</td><td>' + l[0].early.hold + '%</td><td>' + l[0].late.hold + '%</td><td>' + usd(l[0].saver[2]) + '</td></tr>' +
      row('Out on red', 'back when red ends', red.all, red.saver, [red.early.ret + '%', red.late.ret + '%']) +
      row('Out on red, your buy rule to return', 'back when the S&amp;P 500\u2019s Copp rises', r, null, [r.early == null ? '–' : r.early + '%', r.late == null ? '–' : r.late + '%']) +
      row('Out at level 2 and up', 'the dollar and CCC bonds rising', l[1].all, l[1].saver, [l[1].early.ret + '%', l[1].late.ret + '%']) +
      row('Out at level 1 and up', 'the dollar rising', l[0].all, l[0].saver, [l[0].early.ret + '%', l[0].late.ret + '%']) + '</tbody>';
    var his = T.crises.filter(function (c) { return c.his; }), miss = his.filter(function (c) { return !c.most; }).map(function (c) { return c.id; });
    $('ca-cr-say').innerHTML = 'The starred four are the ones you ask for. The alarm <b>missed ' + miss.join(', ').replace(/, ([^,]*)$/, ' and $1') + '</b>: the dollar\u2019s Copp was falling each time, so no level could start. In 2008 it went red on the morning Lehman failed, after a first red in August 2007.';
    $('ca-crises').innerHTML = '<thead><tr><th class="l">Fall of the S&amp;P 500</th><th>From the high<br>to the low</th><th>At the high</th><th>At 10% down</th><th>At the low</th><th class="l">What the alarm did</th><th>Holding</th><th>Out on<br>red</th></tr></thead><tbody>' + his.concat(T.crises.filter(function (c) { return !c.his; })).map(function (c) {
      var w = c.spells.filter(function (s) { return s[2] >= 2; }).map(function (s) { return (s[2] === 3 ? '<b>Red</b>' : 'Level 2') + ' from ' + day(s[0]) + (s[1] ? ' to ' + day(s[1]) : ''); });
      var t = (w.join('. ') || (c.spells.length ? 'Level 1 from ' + day(c.spells[0][0]) + (c.spells[0][1] ? ' to ' + day(c.spells[0][1]) : '') : 'No level at all')) + '.' + (c.repo.length && c.repo.some(function (s) { return s.d >= '1998'; }) && c.most < 3 ? ' Repo spiked on its own: ' + day(c.repo[c.repo.length - 1].d) + ', ' + fx(c.repo[c.repo.length - 1].most / 100, 2) + ' points above normal.' : '');
      return '<tr' + (c.his ? ' class="his"' : '') + '><th>' + (c.id === '2000' ? '2000 to 2002' : c.id === '2008' ? '2007 to 2009' : c.id) + '<small>' + esc(c.name) + '</small></th><td>' + col(c.fall) + '<small>' + day(c.high) + '</small></td><td>' + tag(c.at_high) + '</td><td>' + (c.ten ? tag(c.at_ten) + '<small>' + day(c.ten) + '</small>' : '<span class="mut">not reached</span>') + '</td><td>' + tag(c.at_low) + '</td><td class="w">' + t + '</td><td>' + col(c.hold) + '</td><td>' + col(c.obey3) + '</td></tr>';
    }).join('') + '</tbody>';
    starts();
  }
  function starts() {
    var T = S.h.test, l = T.levels[S.lv - 1], f = l.n12 - l.right12;
    chips('ca-lvpick', [['3', 'Red'], ['2', 'Level 2 and up'], ['1', 'Level 1 and up']], String(S.lv), function (k) { S.lv = +k; starts(); });
    $('ca-st-say').innerHTML = '<b>' + l.right12 + ' of ' + l.n12 + '</b> were followed by a fall of 10% or more within a year, so ' + f + (f === 1 ? ' was a false alarm' : ' were false alarms') + '. On any day at all since 1996 that chance was ' + T.usual.m12 + ' in 100.';
    $('ca-starts').innerHTML = '<thead><tr><th class="l">Began</th><th class="l">Ended</th><th>S&amp;P 500\u2019s lowest point<br>within half a year</th><th>within a year</th><th class="l">A 10% fall followed</th></tr></thead><tbody>' + l.starts.slice().reverse().map(function (s) { return '<tr><th>' + day(s.from) + '</th><td class="l">' + (s.to ? day(s.to) : 'still on') + '</td><td>' + col(s.low6) + '</td><td>' + col(s.low12) + '</td><td class="l">' + (s.fell ? 'Yes' : s.over ? 'No' : 'Not so far') + '</td></tr>'; }).join('') + '</tbody>';
  }
  function rest() {
    var h = S.h, d = S.d;
    $('ca-others').innerHTML = '<thead><tr><th class="l">Engine</th><th class="l">Today</th><th class="l">Against the alarm</th><th>As of</th></tr></thead><tbody>' + (d.others || []).slice().sort(function (a, b) { return b.worry - a.worry; }).map(function (o) { var same = o.worry === (d.level > 0); return '<tr><th><a href="' + esc(o.href) + '">' + esc(o.name) + '</a></th><td class="w">' + esc(o.say) + '</td><td class="l">' + (same ? 'Agrees' : o.worry ? 'Worried, the alarm is calm' : 'Calmer than the alarm') + '</td><td>' + day(o.date) + '</td></tr>'; }).join('') + '</tbody>';
    $('ca-rules').innerHTML = ['<b>Level 1:</b> ' + h.rule.levels[1], '<b>Level 2:</b> ' + h.rule.levels[2], '<b>Level 3, red:</b> ' + h.rule.levels[3] + ' ' + h.rule.ends[2], '<b>Rising and falling:</b> ' + h.rule.copp, '<b>A repo spike:</b> ' + h.rule.spike, '<b>Month, quarter and year ends:</b> ' + h.rule.calendar, '<b>Repo before SOFR:</b> SOFR starts on April 3, 2018. From February 1998 to February 2018 this is the New York Fed\u2019s survey of what dealers paid for overnight Treasury repo.', '<b>CCC bonds:</b> ICE BofA CCC &amp; Lower, semi-annual yield to worst. Its figures start in December 1996, so levels 2 and 3 can be read from May 1999.', '<b>Missing data:</b> buys stay closed and red is never shown.', '<b>Cash:</b> ' + esc(d.cash)].map(function (x) { return '<li>' + x + '</li>'; }).join('');
    $('ca-src').innerHTML = 'Sources: ' + (h.sources || []).map(function (s) { return '<a href="' + esc(s.url) + '" rel="noopener">' + esc(s.name) + '</a> (' + esc(s.what) + ')'; }).join('; ') + '. The test uses only what was known each day. Trades are at that day\u2019s close, and cash earns the 3-month bill.';
  }
  function draw() {
    chips('ca-span', [['all', 'Since 1996'], ['10', '10 years'], ['2', '2 years'], ['2008', '2006 to 2009']], S.span, function (k) { S.span = k; draw(); });
    chips('ca-view', [['copp', 'Copp'], ['level', 'Value'], ['year', 'Change on a year']], S.view, function (k) { S.view = k; draw(); });
    charts();
  }
  window.addEventListener('hashchange', function () { if (A.asked()) pick(A.asked()); });
  var first = A.asked() || 'today';
  Promise.all([pick(first), get('/data/crisis-alarm/history.json'), first === 'today' ? null : get('/data/crisis-alarm.json')]).then(function (x) {
    S.h = x[1]; S.d = S.d || x[2];
    $('ca-keys').innerHTML = NAMES.map(function (n, k) { return '<span><i style="background:' + FILL[k] + '"></i>' + n + '</span>'; }).join('');
    draw(); test(); rest();
    var box = $('ca-charts'); box.addEventListener('pointermove', hover); box.addEventListener('pointerdown', hover); box.addEventListener('pointerleave', function () { hover({ target: document.body }); });
    var w = window.innerWidth, t; window.addEventListener('resize', function () { if (window.innerWidth === w) return; w = window.innerWidth; clearTimeout(t); t = setTimeout(charts, 150); });
    if (location.hash) { var at = document.getElementById(location.hash.slice(1)); if (at) at.scrollIntoView(); }
    document.documentElement.setAttribute('data-ca-ready', '1');
  }).catch(function (e) { $('ca-ends').textContent = 'The alarm could not be read (' + e.message + '). Buys stay closed until it is back.'; document.documentElement.setAttribute('data-ca-ready', '0'); });
})();
