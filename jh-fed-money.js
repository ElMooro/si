/* jh-fed-money.js 1.0.0 — the repo, reverse repo and swaps parts of fed-buying.html (Khalid, 2026-12-27: "make sure you include Repo,
   Reverse Repo, swaps and all their historical chart and numbers"). Reads data/fed-buying/money.json and money-history.json
   (justhodl-fed-buying, fm_build.py) and, for an operation held after that engine's morning run, the day list of data/repo-lab.json
   (justhodl-repo-market, every evening). Draws with the kit of jh-fed-buying.js. A year ago is 52 weeks, as in the Fed's own release.
   jh-reskin-skip: the colours of the five lenders are told apart by hue and lose that when the site build remaps them. */
(function () {
  'use strict';
  var J = window.JHFedBuying, K = J && J.kit;
  if (!K) return;
  var $ = function (id) { return document.getElementById(id); }, C = K.C, ok = K.ok, usd = K.usd, num = K.num, esc = K.esc, day = K.day, dm = K.dm;
  var BANK = [['ECB', 'European Central Bank', C.blue], ['BOJ', 'Bank of Japan', C.orange], ['BOE', 'Bank of England', C.green], ['SNB', 'Swiss National Bank', C.gold], ['OTH', 'Other central banks', C.grey]];
  var G = { doc: null, h: null, now: null, grain: 'year', all: false, p: {} };
  /* one entry for each chart: the lines it can show; parts = drawn on top of each other */
  var P = {
    net: { lines: [['net', 'All three together', C.blue]], range: '1996', note: function () { return 'Repo and swaps put cash into the system, reverse repo takes it out. Below zero the three together take out more than they put in. Every Wednesday since June 1996.'; } },
    repo: { lines: [['repo', 'All repo', C.blue], ['repo_f', 'Foreign central banks only', C.gold]], range: '1996', days: ['repo', C.blue, 'still lent'], note: function (l) { return l === 'repo_f' ? 'Foreign central banks can borrow dollars against their Treasuries at the Fed since April 2020. The Fed doesn’t say who used it.' : 'Every Wednesday since June 1996; before that the end of each quarter, from the end of 1945. Choose All for the older part. The highest single day was ' + top1(G.doc.repo.total) + '.'; } },
    rrp: { lines: [['both', 'Everyone', null], ['rrp_o', 'Money funds, banks and dealers', C.blue], ['rrp_f', 'Foreign central banks', C.gold]], parts: [['rrp_o', 'Money funds, banks and dealers', C.blue], ['rrp_f', 'Foreign central banks', C.gold]], sum: 'rrp', range: '1996', days: ['rrp', C.blue, 'still parked'], note: function () { return 'Every Wednesday since June 1996. Until December 12, 2002 the Fed did this as a sale matched with a purchase, which it calls fundamentally the same thing. No official balance from before June 1996 could be found. The highest single day without the foreign central banks was ' + top1(G.doc.rrp.others) + '.'; } },
    swaps: { lines: [['both', 'By central bank', null], ['sw', 'All swaps', C.blue]], parts: BANK, by: true, sum: 'sw', range: '20', days: ['sw', C.blue, 'still lent'], note: function () { return 'Every Wednesday; the highest single day was ' + top1(G.doc.swaps.total) + '. Regular swaps began on December 17, 2007. The one earlier use on record: the European Central Bank drew dollars after September 11, 2001, ' + usd(G.doc.swaps.sept2001[1][1]) + ' at the most on September 13, and paid it all back by September 17.'; } }
  };
  Object.keys(P).forEach(function (k) { G.p[k] = { line: P[k].lines[0][0], mode: 'level', range: P[k].range, year: null }; });

  /* ---------- words ---------- */
  function when(d) { return d === G.now ? 'today' : K.wd(d) + ', ' + (d.slice(0, 4) === G.now.slice(0, 4) ? dm(d) : day(d)); }
  function rate(v) { return ok(v) ? num(v, 2) + '%' : '–'; }
  function tiny(v) { return !ok(v) || v < 0.0005; }
  function box(h, big, t, s, pairs, href) { return '<div class="fb-card"><div class="h">' + h + '</div><div class="big">' + big + '</div><div class="t">' + t + '</div><div class="s">' + s + '</div>' + pairs.map(function (p) { return '<div class="pair"><span>' + p[0] + '</span><b>' + p[1] + '</b></div>'; }).join('') + '<div class="pair"><a href="' + href + '">Its whole history</a></div></div>'; }
  function top1(x) { return usd(x.peak[0]) + ' on ' + day(x.peak[1]); }
  function peak(x) { return usd(x.peak[0]) + ' <span class="mut">' + day(x.peak[1]) + '</span>'; }
  function cards() {
    var d = G.doc, a = d.repo.day, b = d.rrp.day, s = d.swaps, who = s.now[0];
    $('fb-money').innerHTML =
      box('Repo: cash the Fed lends', usd(a.bn), 'lent ' + when(a.d), tiny(a.bn) ? 'No bank or dealer asked for cash at the Fed’s ' + rate(a.rate) + '.' : 'Banks and dealers borrowed it against bonds at ' + rate(a.rate) + '.',
        [].concat(a.year_ago ? [['A year before', usd(a.year_ago.bn)]] : [], a.real && a.real.d !== a.d ? [['Last over $1 billion, ' + (a.real.d.slice(0, 4) === G.now.slice(0, 4) ? dm(a.real.d) : day(a.real.d)), usd(a.real.bn)]] : [], [['Most ever', peak(d.repo.total)]]), '#s-repo') +
      box('Reverse repo: cash parked at the Fed', usd(b.bn), 'taken in ' + when(b.d), (b.n ? 'From ' + K.many(b.n, 'lender')  + (ok(b.rate) ? ', paid ' + rate(b.rate) : '') + '. ' : '') + 'Foreign central banks keep another ' + usd(d.rrp.foreign.bn) + ' there (' + dm(d.rrp.foreign.d) + ').',
        [].concat(b.year_ago ? [['A year before', usd(b.year_ago.bn)]] : [], [['Most ever', peak(d.rrp.others)]]), '#s-rrp') +
      box('Swaps: dollars lent to foreign central banks', usd(s.open), 'out now', who ? esc(who[0]) + ', ' + usd(who[1]) + ' until ' + (who[3].slice(0, 4) === G.now.slice(0, 4) ? dm(who[3]) : day(who[3])) + ' at ' + rate(who[4]) + '.' + (s.now.length > 1 ? ' ' + K.cap(K.many(s.now.length - 1, 'more swap')) + '.' : '') : 'No foreign central bank has dollars out.',
        [['A year before', usd(s.total.ago)], ['Most ever', peak(s.total)]], '#s-swaps');
    $('fb-money-read').textContent = (d.repo.day.bn < 1 && s.open < 1 ? 'Neither of the Fed’s two lending tools is in real use, as usual when markets are calm. ' : 'The Fed’s lending tools are in use: ' + usd(a.bn) + ' in repo and ' + usd(s.open) + ' in swaps. ') +
      'Reverse repo is the other way round: cash others leave at the Fed overnight. ' + (d.rrp.others.bn < 50 ? 'Money funds have almost emptied theirs, so it can no longer cushion a cash shortage.' : 'Money funds still keep ' + usd(d.rrp.others.bn) + ' there, a cushion against a cash shortage.');
  }
  function levels() {
    var d = G.doc, R = [['Repo', d.repo.total, 1], ['of it foreign central banks', d.repo.foreign], ['Reverse repo', d.rrp.total, 1], ['of it money funds, dealers', d.rrp.others], ['of it foreign central banks', d.rrp.foreign], ['Swaps', d.swaps.total, 1]];
    $('fb-levels').innerHTML = '<table class="fb-t"><thead><tr><th class="n">On ' + day(d.as_of.weekly) + '</th><th>Amount</th><th>1 week</th><th>4 weeks</th><th>13 weeks</th><th>1 year</th><th>A year before</th><th>Most ever</th></tr></thead><tbody>' + R.map(function (r) { var x = r[1]; return '<tr' + (r[2] ? ' class="bench"' : '') + '><th class="n">' + r[0] + '</th><td><b>' + usd(x.bn) + '</b></td>' + ['w1', 'w4', 'w13', 'w52'].map(function (w) { return '<td class="' + K.cls(x[w]) + '">' + (tiny(Math.abs(x[w])) ? (ok(x[w]) ? '0' : '–') : K.plus(x[w])) + '</td>'; }).join('') + '<td>' + usd(x.ago) + '</td><td>' + peak(x) + '</td></tr>'; }).join('') + '</tbody></table>';
    var c = d.checks; $('fb-levels-note').textContent = 'The Federal Reserve’s own Wednesday balance, published every week. The highest days come from the single operations. Added up, the operations match it in ' + num(c.rrp.same, 0) + ' of ' + num(c.rrp.weeks, 0) + ' weeks for reverse repo, ' + num(c.swaps.same, 0) + ' of ' + num(c.swaps.weeks, 0) + ' for swaps and ' + num(c.repo.same, 0) + ' of ' + num(c.repo.weeks, 0) + ' for repo.';
  }

  /* ---------- one history chart with the S&P 500 under it ---------- */
  function yoy(d, v, asPct) {
    var out = [], j = 0;
    for (var i = 0; i < d.length; i++) {
      var w = Date.parse(d[i]) - 364 * 864e5; while (j + 1 < i && Math.abs(Date.parse(d[j + 1]) - w) <= Math.abs(Date.parse(d[j]) - w)) j++;
      out.push(j < i && Math.abs(Date.parse(d[j]) - w) < 11 * 864e5 && ok(v[i]) && ok(v[j]) && (!asPct || v[j]) ? (asPct ? 100 * (v[i] / v[j] - 1) : v[i] - v[j]) : null);
    }
    return out;
  }
  function chart(k) {
    var c = P[k], s = G.p[k], h = G.h, y = s.mode === 'yoy', both = s.line === 'both', stack = both && !y, id = 'fm-' + k, last = h.d[h.d.length - 1];
    var get = function (n) { return c.by ? h.by[n] || h[n] : h[n]; };
    var set = (both && (stack || !c.by) ? c.parts : both ? [[c.sum, 'All swaps', C.blue]] : c.lines.filter(function (l) { return l[0] === s.line; })).map(function (l) { var v = get(l[0]); return { n: l[1], c: l[2], v: y ? yoy(h.d, v) : v }; });
    if (c.lines.length > 1) K.chips(id + '-line', c.lines, s.line, function (x) { s.line = x; chart(k); });
    K.chips(id + '-mode', [['level', 'Level'], ['yoy', 'Change on a year']], s.mode, function (x) { s.mode = x; chart(k); });
    K.chips(id + '-range', [['all', 'All'], ['1996', 'Since 1996'], ['20', '20Y'], ['10', '10Y'], ['5', '5Y'], ['2', '2Y']].filter(function (r) { return r[0] !== '1996' || k !== 'swaps'; }), s.range, function (x) { s.range = x; chart(k); });
    var first = Math.min.apply(null, set.map(function (x) { var i = x.v.findIndex(ok); return i < 0 ? 1e9 : i; })), from = s.range === 'all' ? h.d[0] : s.range === '1996' ? '1996-01-01' : K.addDays(last, -365.25 * +s.range), i0 = Math.max(first, h.d.findIndex(function (d) { return d >= from; })), d = h.d.slice(i0);
    set.forEach(function (x) { x.v = x.v.slice(i0); });
    var sum = d.map(function (_d, i) { return set.reduce(function (a, x) { return a + (x.v[i] || 0); }, 0); }), lo = 0, hi = 0;
    if (stack) sum.forEach(function (v) { hi = Math.max(hi, v); }); else set.forEach(function (x) { x.v.forEach(function (v) { if (ok(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); });
    var pad = (hi - lo) * 0.09 || 1; if (hi > 0 || hi === lo) hi += pad; if (lo < 0) lo -= pad * 0.5;
    var svg = $(id), wh = K.size(svg, 300), W = wh[0], H = wh[1], L = 6, R = 60, T = 22, B = 24, g = '', end = -99, t0 = Date.parse(d[0]), t1 = Date.parse(d[d.length - 1]), X = function (t) { return L + (W - L - R) * (t - t0) / (t1 - t0 || 1); }, Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); };
    var NM = { y2k: 'Y2K', sep11: '9/11', gfc: 'Crisis', euro: 'Euro', sep19: 'Squeeze', covid: 'Pandemic', flood: 'Cash flood', svb: '', tight: 'Tight' };
    G.doc.episodes.forEach(function (e) { var a = Math.max(L, X(Date.parse(e.from))), z = Math.min(W - R, X(Date.parse(e.to))), n = NM[e.id]; if (z - a < 1) return; g += '<rect class="band" x="' + a.toFixed(1) + '" width="' + (z - a).toFixed(1) + '" y="' + T + '" height="' + (H - T - B) + '" fill="' + C.blue + '" opacity=".10"/>'; if (n && a > end && a + n.length * 6.7 < W - R + 20) { g += '<text x="' + a.toFixed(1) + '" y="' + (T - 7) + '">' + n + '</text>'; end = a + n.length * 7 + 4; } });
    g += K.grid(lo, hi, Y, L, W, R, H, K.short) + K.years(d, X, W, L, R, T, B, H);
    var base = d.map(function () { return 0; });
    set.forEach(function (x) {
      if (!stack) { g += '<path data-line="' + esc(x.n) + '" d="' + K.pathOf(d, x.v, function (t) { return X(t); }, Y) + '" fill="none" stroke="' + x.c + '" stroke-width="1.9" stroke-linejoin="round"/>'; return; }
      var up = base.map(function (b, i) { return b + (x.v[i] || 0); }), a = [], z = [];
      up.forEach(function (v, i) { var q = X(Date.parse(d[i])).toFixed(1); a.push(q + ' ' + Y(v).toFixed(1)); z.unshift(q + ' ' + Y(base[i]).toFixed(1)); });
      g += '<path data-line="' + esc(x.n) + '" d="M' + a.concat(z).join('L') + 'Z" fill="' + x.c + '"/>'; base = up;
    });
    var ref = stack ? sum : set.length === 1 ? set[0].v : null, top = -1;                       /* the highest reading in view, named on the chart */
    if (ref && !y) { ref.forEach(function (v, i) { if (ok(v) && v > 0 && (top < 0 || v > ref[top])) top = i; }); if (top >= 0 && ref[top] >= 0.05) { var px = X(Date.parse(d[top])), txt = K.short(ref[top] >= 10 ? Math.round(ref[top]) : ref[top]) + ' ' + K.mon(d[top]), left = px > W - R - txt.length * 7 - 8; g += '<circle class="m" cx="' + px.toFixed(1) + '" cy="' + Y(ref[top]).toFixed(1) + '" r="3.5" fill="#fff" stroke="#0b0c0f" stroke-width="1.5"/><text class="v" x="' + (px + (left ? -7 : 7)).toFixed(1) + '" y="' + (Y(ref[top]) + 4).toFixed(1) + '"' + (left ? ' text-anchor="end"' : '') + '>' + txt + '</text>'; } }
    svg.innerHTML = g + '<g class="h"></g>';
    if (set.length > 1) K.legend(id + '-key', set.map(function (x) { return [x.n, x.c]; })); else $(id + '-key').innerHTML = '';
    /* the S&P 500 on the same dates */
    var sp = $(id + '-spx'), sv = (y ? yoy(h.d, h.spx, true) : h.spx).slice(i0), w2 = K.size(sp, 110), HH = w2[1], a = 1e9, z = -1e9;
    sv.forEach(function (v) { if (ok(v)) { a = Math.min(a, v); z = Math.max(z, v); } });
    var tr = y ? function (v) { return v; } : Math.log, YY = function (v) { return 20 + (HH - 28) * (tr(z) - tr(v)) / (tr(z) - tr(a) || 1); };
    sp.innerHTML = z < a ? '' : (y ? [z, 0, a] : [z, Math.exp((Math.log(z) + Math.log(a)) / 2), a]).map(function (v) { var q = YY(v).toFixed(1); return '<line class="' + (y && v === 0 ? 'z' : 'g') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + q + '" y2="' + q + '"/><text x="' + (W - R + 6) + '" y="' + (+q + 4) + '">' + (y ? K.pct(v, 0) : num(v, 0)) + '</text>'; }).join('') + '<path data-line="spx" d="' + K.pathOf(d, sv, X, YY) + '" fill="none" stroke="#c9ced8" stroke-width="1.5"/><text x="' + (L + 4) + '" y="13">S&amp;P 500' + (y ? ', change on a year' : '') + '</text><g class="h"></g>';
    var g1 = svg.querySelector ? svg.querySelector('g.h') : null, g2 = sp.querySelector ? sp.querySelector('g.h') : null, tell = y ? K.plus : usd;
    var move = function (e) {
      var b = svg.getBoundingClientRect(), t = t0 + ((e.clientX - b.left) * W / b.width - L) / (W - L - R) * (t1 - t0), i = 0, j = d.length - 1;
      while (j - i > 1) { var m = (i + j) >> 1; if (Date.parse(d[m]) <= t) i = m; else j = m; }
      if (Math.abs(Date.parse(d[j]) - t) < Math.abs(Date.parse(d[i]) - t)) i = j;
      var x = X(Date.parse(d[i])).toFixed(1);
      if (g1) g1.innerHTML = '<line class="z" x1="' + x + '" x2="' + x + '" y1="' + T + '" y2="' + (H - B) + '"/>'; if (g2) g2.innerHTML = '<line class="z" x1="' + x + '" x2="' + x + '" y1="18" y2="' + (HH - 4) + '"/>';
      K.tip('<b>' + day(d[i]) + '</b><br>' + K.dot('#c9ced8') + 'S&amp;P 500 <b>' + (ok(sv[i]) ? (y ? K.pct(sv[i]) : num(sv[i], 0)) : '–') + '</b>' + (set.length > 1 ? '<br>Together <b>' + tell(sum[i]) + '</b>' : '') + set.map(function (q) { return '<br>' + K.dot(q.c) + esc(q.n) + ' <b>' + (ok(q.v[i]) ? tell(q.v[i]) : 'no figure') + '</b>'; }).join(''), e);
    }, off = function () { if (g1) g1.innerHTML = ''; if (g2) g2.innerHTML = ''; K.tip(null); };
    svg.onpointermove = sp.onpointermove = move; svg.onpointerleave = sp.onpointerleave = off;
    $(id + '-note').textContent = c.note(s.line) + ' Shaded: the times named under When it mattered.';
    if (c.days) daily(k);
  }
  function daily(k) {
    var c = P[k], s = G.p[k], q = G.h.days, v = q[c.days[0]], from = k === 'swaps' ? 2007 : k === 'rrp' ? 2000 : 2000, ys = [], now = +G.now.slice(0, 4), id = 'fm-' + k;
    for (var y = now; y >= from; y--) ys.push(String(y));
    if (!s.year) s.year = q.d[q.d.length - 1].slice(0, 4);
    var sel = $(id + '-year'); sel.innerHTML = ys.map(function (x) { return '<option' + (x === s.year ? ' selected' : '') + '>' + x + '</option>'; }).join(''); sel.onchange = function () { s.year = sel.value; daily(k); };
    var it = [], m = '', top = -1, use = 0, n = 0, tot = 0;
    q.d.forEach(function (d, i) {
      if (d.slice(0, 4) !== s.year) return;
      var made = k === 'repo' ? q.lent[i] : k === 'rrp' ? q.taken[i] : null, r = k === 'repo' ? q.rate[i] : k === 'rrp' ? q.rrate[i] : null;
      if (top < 0 || v[i] > v[top]) top = i; if (v[i] >= 0.0005) use++; n++; tot += v[i];
      it.push({ v: [v[i]], tick: d.slice(5, 7) !== m ? K.dm(d).slice(0, 3) : '', tip: '<b>' + K.wd(d) + ', ' + day(d) + '</b><br>' + c.days[2] + ' at the end of the day <b>' + usd(v[i]) + '</b>' + (ok(made) ? '<br>' + (k === 'repo' ? 'lent' : 'taken in') + ' that day ' + usd(made) : '') + (ok(r) ? '<br>rate ' + rate(r) : '') + (k === 'rrp' && q.n[i] ? '<br>' + K.many(q.n[i], 'lender') : '') });
      m = d.slice(5, 7);
    });
    K.bars(id + '-days', it, { colors: [c.days[1]], h: 190, room: 32 });
    $(id + '-days-note').textContent = !n ? s.year + ': no working day yet.' : s.year + ': ' + (use ? K.cap(c.days[2]) + ' on ' + num(use, 0) + ' of ' + num(n, 0) + ' working days, ' + usd(tot / n) + ' on an average day. The highest was ' + usd(v[top]) + ' on ' + dm(q.d[top]) + '.' : 'nothing all year.') + (k === 'rrp' ? ' Without the foreign central banks, whose balance is published only for Wednesdays.' : '') + (k !== 'swaps' && s.year === '2000' ? ' The record of single operations starts on July 7, 2000.' : '');
  }

  /* ---------- who drew dollars, when it mattered, every number ---------- */
  function banks() {
    var s = G.doc.swaps, top = s.banks[0].peak[0];
    $('fm-banks').innerHTML = '<table class="fb-t"><thead><tr><th class="n">Central bank</th><th>Out now</th><th class="l">Most at once</th><th>When</th><th>Lent in all since 2007</th><th>Swaps</th><th>Last one</th></tr></thead><tbody>' + s.banks.map(function (b) { return '<tr><th class="n">' + esc(b.n) + '</th><td><b>' + usd(b.now) + '</b></td><td class="l"><span class="fb-sh w"><i style="width:' + (100 * b.peak[0] / top).toFixed(1) + '%"></i></span> ' + usd(b.peak[0]) + '</td><td>' + day(b.peak[1]) + '</td><td>' + usd(b.lent) + '</td><td>' + num(b.times, 0) + '</td><td>' + usd(b.last[1]) + ' <span class="mut">' + day(b.last[0]) + '</span></td></tr>'; }).join('') + '</tbody></table>';
    var r = s.bonds.slice().sort(function (a, b) { return b[2] - a[2]; })[0], f = s.foreign, bits = [];
    bits.push('Lent in all counts a one-week swap again every time it is renewed, so it is far larger than what was ever out at once.');
    if (f.last) bits.push('The same lines can also run the other way, foreign money for the Fed. That has only been tested, ' + num(f.n, 0) + ' times, never above $' + num(f.biggest * 1e6, 0) + ',000.');
    if (r) bits.push('The Fed also swaps mortgage bonds with dealers, to tidy up what it is owed rather than to lend: ' + usd(r[2]) + ' of delivery dates moved in ' + r[0] + ', and only small tests in most other years.');
    $('fm-banks-note').textContent = bits.join(' ');
  }
  function times() {
    var q = G.doc.episodes, cell = function (x) { return x ? '<b>' + usd(x[0]) + '</b> <span class="mut">' + day(x[1]) + '</span>' : '<span class="mut">no figure</span>'; };
    $('fm-times').innerHTML = '<table class="fb-t"><thead><tr><th class="n">Time</th><th class="l">Dates</th><th>S&amp;P 500</th><th>Its deepest fall</th><th>Repo, highest</th><th>Reverse repo, highest</th><th>Swaps, highest</th></tr></thead><tbody>' + q.slice().reverse().map(function (e) { return '<tr title="' + esc(e.t) + '"><th class="n">' + esc(e.n) + '</th><td class="l">' + K.mon(e.from) + ' to ' + K.mon(e.to) + '</td><td class="' + K.cls(e.spx) + '"><b>' + K.pct(e.spx) + '</b></td><td class="' + K.cls(e.spx_low) + '">' + K.pct(e.spx_low) + '</td><td>' + cell(e.repo) + '</td><td>' + cell(e.rrp) + '</td><td>' + cell(e.swaps) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('fm-times-t').innerHTML = q.slice().reverse().map(function (e) { return '<li><b>' + esc(e.n) + ':</b> ' + esc(e.t) + '</li>'; }).join('');
  }
  var COL = [['repo', 'Repo'], ['rrp', 'Reverse repo'], ['rrp_o', 'Of it money funds, dealers'], ['swaps', 'Swaps']];
  function table() {                                                     /* grp = the names over the columns, sub = the columns, head = both in one line for the file */
    var h = G.h, g = G.grain, rows, grp, sub, lead;
    if (g === 'year') {
      var px = {}; h.d.forEach(function (d, i) { if (ok(h.spx[i])) px[d.slice(0, 4)] = h.spx[i]; });
      lead = ['Year', 'S&P 500', 'Change']; grp = COL.map(function (c) { return c[1]; }); sub = ['End', 'Average', 'Highest', 'On'];
      rows = G.doc.years.slice().reverse().map(function (r) { var a = px[r.y], b = px[+r.y - 1]; return [r.y, a, ok(a) && ok(b) ? 100 * (a / b - 1) : null].concat([].concat.apply([], COL.map(function (c) { var q = r[c[0]] || [null, null, null, null]; return ok(q[2]) && q[2] < 0.0005 ? [q[0], q[1], q[2], null] : q; }))); });
    } else {
      var idx = h.d.map(function (_d, i) { return i; }).filter(function (i) { return g === 'week' || i === h.d.length - 1 || h.d[i + 1].slice(0, 7) !== h.d[i].slice(0, 7); }), Y = {}, S = ['repo', 'rrp', 'rrp_o', 'rrp_f', 'sw'];
      S.forEach(function (k) { Y[k] = yoy(h.d, h[k]); });
      lead = [g === 'week' ? 'Wednesday' : 'Month’s last', 'S&P 500']; grp = ['Repo', 'Reverse repo', 'Of it money funds, dealers', 'Of it foreign central banks', 'Swaps']; sub = ['Amount', 'On a year'];
      rows = idx.reverse().map(function (i) { return [h.d[i], h.spx[i]].concat([].concat.apply([], S.map(function (k) { return [h[k][i], Y[k][i]]; }))); });
    }
    return { lead: lead, grp: grp, sub: sub, head: lead.concat([].concat.apply([], grp.map(function (n) { return sub.map(function (x) { return n + ', ' + x.toLowerCase(); }); }))), rows: rows };
  }
  function numbers() {
    var t = table(), g = G.grain, yr = g === 'year', w = t.sub.length, L = t.lead.length, show = G.all ? t.rows : t.rows.slice(0, yr ? 60 : 53);
    K.chips('fm-grain', [['year', 'By year'], ['month', 'By month'], ['week', 'By week']], g, function (k) { G.grain = k; G.all = false; numbers(); });
    var amt = function (v) { var a = Math.abs(v); return a < 0.0005 ? '0' : num(a, a >= 10 ? 1 : yr ? 2 : 3); };
    var f = function (v, j) { if (typeof v === 'string') return j ? dm(v) : yr ? v : day(v); if (!ok(v)) return '–'; if (j === 1) return num(v, 0); if (yr && j === 2) return K.pct(v); return !yr && (j - L) % w === 1 && Math.abs(v) >= 0.0005 ? (v > 0 ? '+' : '−') + amt(v) : amt(v); };
    var c = function (v, j) { var k = []; if (ok(v) && (yr ? j === 2 : j >= L && (j - L) % w === 1)) k.push(K.cls(v)); if (j >= L && (j - L) % w === 0) k.push('v', 'a'); return k.length ? ' class="' + k.join(' ') + '"' : ''; };
    $('fm-num').innerHTML = '<table class="fb-t two"><thead><tr>' + t.lead.map(function (x, j) { return '<th rowspan="2"' + (j ? '' : ' class="n"') + '>' + esc(x) + '</th>'; }).join('') + t.grp.map(function (x) { return '<th class="a l" colspan="' + w + '">' + esc(x) + '</th>'; }).join('') + '</tr><tr>' + t.grp.map(function () { return t.sub.map(function (x, j) { return '<th' + (j ? '' : ' class="a"') + '>' + x + '</th>'; }).join(''); }).join('') + '</tr></thead><tbody>' + show.map(function (r) { return '<tr>' + r.map(function (v, j) { return j ? '<td' + c(v, j) + '>' + f(v, j) + '</td>' : '<th class="n d">' + f(v, 0) + '</th>'; }).join('') + '</tr>'; }).join('') + '</tbody></table>';
    var more = $('fm-more'); more.hidden = show.length >= t.rows.length; more.textContent = 'Show all ' + num(t.rows.length, 0); more.onclick = function () { G.all = true; numbers(); };
    $('fm-csv').onclick = function () { var b = new Blob([csv(t)], { type: 'text/csv' }), a = document.createElement('a'); a.href = URL.createObjectURL(b); a.download = 'fed-repo-reverse-repo-swaps-by-' + g + '.csv'; document.body.appendChild(a); a.click(); a.remove(); };
    $('fm-num-note').textContent = 'Billions of dollars. ' + (yr ? 'End and average use the Fed’s Wednesday balances. Highest is the highest single day where the Fed publishes one, otherwise the highest Wednesday. This year runs through ' + dm(G.doc.as_of.weekly) + '; 1996 starts on June 26, with repo also at the end of March.' : 'On a year: against 52 weeks before. Before June 1996 there is only repo, at the end of each quarter back to 1945.') + ' A dash means the Fed published no figure: for swaps, that is before December 2002.';
  }
  function csv(t) { return [t.head].concat(t.rows).map(function (r) { return r.map(function (v) { return v == null ? '' : /[",]/.test(v) ? '"' + String(v).replace(/"/g, '""') + '"' : v; }).join(','); }).join('\n'); }

  /* an operation held after this page's own engine ran: the evening list of the repo page has it */
  function fresher(lab) {
    var A = G.doc.repo.day, B = G.doc.rrp.day, hit = false;
    ((lab || {}).ops || []).forEach(function (r) {
      var lent = (r[1] || 0) + (r[2] || 0) + (r[3] || 0);
      if (r[0] > A.d || (r[0] === A.d && lent > A.bn + 1e-6)) { A.year_ago = r[0] === A.d ? A.year_ago : null; A.d = r[0]; A.bn = lent; if (ok(r[7])) A.rate = r[7]; hit = true; }
      if (ok(r[4]) && r[0] > B.d) { B.year_ago = null; B.d = r[0]; B.bn = r[4]; B.n = r[5]; hit = true; }
    });
    return hit;
  }
  function charts() { Object.keys(P).forEach(chart); }
  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); }); }
  function start() {
    Promise.all([get('/data/fed-buying/money.json'), get('/data/fed-buying/money-history.json')]).then(function (a) {
      G.doc = a[0]; G.h = a[1]; G.now = J.newYork(new Date()).d;
      cards(); levels(); charts(); banks(); times(); numbers();
      var m = /^#(s-(?:money|repo|rrp|swaps|times|numbers))$/.exec(location.hash || ''); if (m && $(m[1]) && $(m[1]).scrollIntoView) $(m[1]).scrollIntoView({ block: 'start' });
      document.documentElement.setAttribute('data-fm-ready', '1');
      return get('/data/repo-lab.json').then(function (lab) { if (fresher(lab)) cards(); }).catch(function () { /* the morning's figures stand */ });
    }).catch(function (e) { $('fb-money-read').textContent = 'Repo, reverse repo and swaps could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (G.h) charts(); }, 170); });
  }
  window.JHFedMoney = { state: function () { return G; }, yoy: yoy, csv: csv, table: table, fresher: fresher, cards: cards, set: function (k, o) { Object.keys(o).forEach(function (n) { G.p[k][n] = o[n]; }); chart(k); }, grain: function (k, all) { G.grain = k; G.all = !!all; numbers(); } };
  start();
})();
