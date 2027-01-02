/* jh-hf-crowding.js 1.0.0 — hf-crowding.html
   Draws data/crowding-board.json, data/crowding-board/history.json and data/crowding-board/funds.json
   (engine justhodl-crowding-board): stocks the followed hedge funds own at once (SEC 13F since 2013), short interest
   and borrow cost, ranked by forced-exit risk. S&P 500 block first; S&P 500 members and leaders are marked on every
   board and the "S&P 500" chip shows members only. #t=TICKER opens one stock's quarters. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var LPART = [['top10', 'Top tens'], ['holders', 'Holders'], ['owned', 'Owned'], ['exit_days', 'Days out'], ['volatility', 'Swings'], ['falling', 'Falling'], ['short', 'Short'], ['borrow', 'Borrow']];
  var SPART = [['short', 'Short'], ['cover_days', 'Days to cover'], ['borrow', 'Borrow'], ['rising', 'Rising']];
  var STYLE = { fundamental: 'Stock pickers', activist: 'Activists', multi: 'Multi-strategy', quant: 'Quant', macro: 'Macro' };

  var D = null, H = null, F = null, LBY = {};
  var S = { lset: 'all', lsort: 'score', ldir: -1, sset: 'all', ssort: 'score', sdir: -1, bv: 'growth', yv: 'ret', qv: 'overlap', secv: 'level', fstyle: 'all', t: null };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function fp(v, nd) { if (!num(v)) return '—'; nd = nd == null ? (Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 10 ? 1 : 2) : nd; return (v > 0 ? '+' : '') + v.toFixed(nd) + '%'; }
  function fx(v, nd) { return num(v) ? (v > 0 ? '+' : '') + v.toFixed(nd == null ? 1 : nd) : '—'; }
  function col(v, span) {
    if (!num(v)) return '#15171c';
    if (window.JHDesign && window.JHDesign.heat) return window.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)), a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.15 + 0.85 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.15 + 0.85 * a).toFixed(3) + ')';
  }
  function ink(bg) { return (window.JHDesign && window.JHDesign.ink && /^#/.test(bg)) ? window.JHDesign.ink(bg) : '#f2f4f7'; }
  function cell(v, span, txt) { var b = col(v, span); return '<td class="hc-c" style="background:' + b + ';color:' + ink(b) + '">' + txt + '</td>'; }
  function risk(v) {   // 0-100, red when high
    if (!num(v)) return 'background:#15171c;color:#646b78';
    var a = Math.max(0, Math.min(1, v / 100));
    var c = v >= 80 ? '255,23,68' : v >= 65 ? '255,111,28' : v >= 50 ? '255,190,40' : '90,98,112';
    return 'background:rgba(' + c + ',' + (0.2 + 0.75 * a).toFixed(3) + ');color:' + (v >= 50 ? '#000' : '#e8ebf1');
  }
  function rcell(v) { return '<td class="hc-c" style="' + risk(v) + '">' + (num(v) ? Math.round(v) : '—') + '</td>'; }
  function money(bn) { return !num(bn) ? '—' : bn >= 1000 ? '$' + (bn / 1000).toFixed(2) + 'T' : bn >= 1 ? '$' + bn.toFixed(bn >= 100 ? 0 : 1) + 'B' : '$' + (bn * 1000).toFixed(0) + 'M'; }

  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }
  function chips(el, items, cur, onpick) {
    if (!el) return;
    el.innerHTML = items.map(function (it) { return '<button type="button" class="hc-chip' + (it[0] === cur ? ' on' : '') + '" data-k="' + esc(it[0]) + '">' + esc(it[1]) + '</button>'; }).join('');
    el.querySelectorAll('button').forEach(function (b) { b.onclick = function () { onpick(b.getAttribute('data-k')); }; });
  }
  function tipShow(e, html) {
    var t = $('hc-tip'); if (!t) return;
    t.innerHTML = html; t.style.display = 'block';
    var x = (e.clientX || 0) + 14, y = (e.clientY || 0) + 14;
    if (x + 320 > (window.innerWidth || 1400)) x = (e.clientX || 0) - 330;
    if (y + 200 > (window.innerHeight || 900)) y = (e.clientY || 0) - 200;
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function tipHide() { var t = $('hc-tip'); if (t) t.style.display = 'none'; }

  function lineChart(svg, lines, o) {
    if (!svg) return;
    o = o || {};
    var W = 1000, H = o.h || 320, L = 8, R = 92, T = 12, B = 24, xs = [];
    lines.forEach(function (l) { l.pts.forEach(function (p) { xs.push(p[0]); }); });
    xs = xs.filter(function (v, i, a) { return a.indexOf(v) === i; }).sort();
    if (xs.length < 2) { svg.innerHTML = '<text x="20" y="40">Not enough history yet.</text>'; return; }
    var xi = {}; xs.forEach(function (x, i) { xi[x] = i; });
    var lo = Infinity, hi = -Infinity;
    lines.forEach(function (l) { l.pts.forEach(function (p) { if (num(p[1])) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); } }); });
    if (o.zero != null) { lo = Math.min(lo, o.zero); hi = Math.max(hi, o.zero); }
    if (!(hi > lo)) hi = lo + 1;
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    var X = function (i) { return L + (W - L - R) * i / (xs.length - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var out = '';
    // end labels: one per line at its last value, pushed apart; a grid value that would sit under one is left out
    var ends = [];
    lines.forEach(function (l, n) { if (!l.bars) { var lp = null; l.pts.forEach(function (p) { if (num(p[1])) lp = p; }); if (lp) ends.push({ n: n, y: Y(lp[1]) + 4 }); } });
    ends.sort(function (a, b) { return a.y - b.y; });
    for (var e = 1; e < ends.length; e++) if (ends[e].y - ends[e - 1].y < 14) ends[e].y = ends[e - 1].y + 14;
    var endY = {}; ends.forEach(function (x) { endY[x.n] = x.y; });
    var near = function (y) { return ends.some(function (x) { return Math.abs(x.y - y) < 13; }); };
    for (var k = 0; k <= 4; k++) { var v = lo + (hi - lo) * k / 4, y = Y(v); out += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/>' + (near(y + 4) ? '' : '<text x="' + (W - R + 4) + '" y="' + (y + 4) + '">' + esc(o.fmt ? o.fmt(v) : v.toFixed(1)) + '</text>'); }
    if (o.zero != null) out += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(o.zero) + '" y2="' + Y(o.zero) + '"/>';
    var step = Math.max(1, Math.round(xs.length / 6));
    for (var j = 0; j < xs.length; j += step) out += '<text x="' + X(j) + '" y="' + (H - 6) + '" text-anchor="' + (j === 0 ? 'start' : 'middle') + '">' + esc(String(xs[j]).slice(0, 7)) + '</text>';
    lines.forEach(function (l, n) {
      if (l.bars) {
        var bw = Math.max(2, (W - L - R) / xs.length * 0.7), z = Y(o.zero || 0);
        l.pts.forEach(function (p) { if (!num(p[1])) return; var y1 = Y(p[1]); out += '<rect x="' + (X(xi[p[0]]) - bw / 2).toFixed(1) + '" y="' + Math.min(y1, z).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.abs(z - y1).toFixed(1) + '" fill="' + (p[1] >= 0 ? '#39ff14' : '#ff1744') + '" fill-opacity=".55"/>'; });
        return;
      }
      if (l.area) {
        var a = '', first = null, last = null;
        l.pts.forEach(function (p) { if (!num(p[1])) return; var px = X(xi[p[0]]); if (first == null) first = px; last = px; a += (a ? 'L' : 'M') + px.toFixed(1) + ',' + Y(p[1]).toFixed(1); });
        if (a) out += '<path d="' + a + 'L' + last.toFixed(1) + ',' + Y(o.zero || 0).toFixed(1) + 'L' + first.toFixed(1) + ',' + Y(o.zero || 0).toFixed(1) + 'Z" fill="' + l.c + '" fill-opacity="0.18"/>';
      }
      var d = '';
      l.pts.forEach(function (p) { if (num(p[1])) d += (d ? 'L' : 'M') + X(xi[p[0]]).toFixed(1) + ',' + Y(p[1]).toFixed(1); });
      out += '<path d="' + d + '" fill="none" stroke="' + l.c + '" stroke-width="' + (l.w || 1.8) + '" vector-effect="non-scaling-stroke"/>';
      var lp = null; l.pts.forEach(function (p) { if (num(p[1])) lp = p; });
      if (lp) out += '<text x="' + (W - R + 4) + '" y="' + (endY[n] != null ? endY[n] : Y(lp[1]) + 4) + '" style="fill:' + l.c + '">' + esc((l.name || '').slice(0, 9)) + '</text>';
    });
    svg.innerHTML = out;
    svg.onmousemove = function (e) {
      var r = svg.getBoundingClientRect ? svg.getBoundingClientRect() : null;
      if (!r || !r.width) return;
      var i = Math.round((((e.clientX - r.left) / r.width) * W - L) / ((W - L - R) / (xs.length - 1)));
      i = Math.max(0, Math.min(xs.length - 1, i));
      var x = xs[i], html = '<b>' + esc(x) + '</b>';
      lines.forEach(function (l) { var p = l.pts.filter(function (q) { return q[0] === x; })[0]; if (p && num(p[1])) html += '<br><span style="color:' + (l.c || '#ccc') + '">' + esc(l.name) + '</span> ' + esc(o.fmt ? o.fmt(p[1]) : p[1]); });
      tipShow(e, html);
    };
    svg.onmouseleave = tipHide;
  }

  /* ---------------------------------------------------------------- read, tiles, S&P 500 */
  function drawRead() {
    var s = D.summary || {};
    $('hc-status').textContent = 'Quarter ' + (s.period || '?') + ' · ' + (s.funds_reported || 0) + ' of ' + (s.funds_followed || 0) + ' funds reported · basket record since ' + (s.basket_since || '—') + ' · built ' + String(D.generated_at || '').slice(0, 16).replace('T', ' ') + ' UTC';
    var lines = [];
    if ((s.most_at_risk_long || []).length) lines.push('Most at risk of a forced exit: ' + s.most_at_risk_long.join(', ') + '.');
    if ((s.most_crowded || []).length) lines.push('Most often in stock pickers\' top ten: ' + s.most_crowded.join(', ') + '.');
    if ((s.most_at_risk_short || []).length) lines.push('Shorts most exposed to a squeeze: ' + s.most_at_risk_short.join(', ') + '.');
    if (s.next_quarter) lines.push('Reports for ' + s.next_quarter + ' are coming in (' + (s.next_quarter_filed || 0) + ' funds so far); the boards use ' + s.period + ' until most have filed.');
    $('hc-read').innerHTML = lines.map(function (l) { return '<p>' + esc(l) + '</p>'; }).join('');
    var b = s.basket_12m || {};
    var html = '<div class="hc-tile"><h3>Overlap of top tens</h3><b>' + (num(s.overlap_pct) ? s.overlap_pct.toFixed(1) + '%' : '—') + '</b><div>' + (num(s.overlap_yoy) ? fx(s.overlap_yoy) + ' pts on a year' : 'year-ago quarter not banked') + '</div></div>' +
      '<div class="hc-tile"><h3>Top 20 stocks\' share</h3><b>' + (num(s.top20_share_pct) ? s.top20_share_pct.toFixed(1) + '%' : '—') + '</b><div>' + (num(s.top20_share_yoy) ? fx(s.top20_share_yoy) + ' pts on a year' : '') + '</div></div>' +
      '<div class="hc-tile"><h3>Longs high or above</h3><b style="color:#ff6f1c">' + (s.longs_high_or_above || 0) + '</b><div>shorts high or above ' + (s.shorts_high_or_above || 0) + '</div></div>' +
      '<div class="hc-tile"><h3>Basket · 12 months</h3><b style="color:' + ((b.spread || 0) >= 0 ? 'var(--up)' : 'var(--dn)') + '">' + fp(b.basket, 1) + '</b><div>S&amp;P 500 ' + fp(b.bench, 1) + ' · gap ' + fx(b.spread) + ' pts' + (b.m ? ' · to ' + esc(b.m) : '') + '</div></div>' +
      '<div class="hc-tile"><h3>Stock pickers reporting</h3><b>' + (s.pickers || 0) + '</b><div>of ' + (s.funds_reported || 0) + ' funds this quarter</div></div>';
    $('hc-tiles').innerHTML = html;
    var sp = D.sp500 || {};
    $('hc-sp').innerHTML = '<div class="hc-box"><h3>S&amp;P 500 · funds\' money in members</h3><div class="big">' + (num(sp.hf_weight_in_members_pct) ? sp.hf_weight_in_members_pct.toFixed(1) + '%' : '—') + '</div><div class="mut">of the average followed fund\'s long book</div></div>' +
      '<div class="hc-box"><h3>S&amp;P 500 members on the long board</h3><div class="big">' + (sp.members_on_board || 0) + '</div><div class="mut">' + (sp.members_high_or_above || 0) + ' at high or above · average score ' + (num(sp.avg_score_members) ? sp.avg_score_members.toFixed(0) : '—') + '</div></div>' +
      '<div class="hc-box"><h3>Members most at risk</h3><div class="hc-tags">' + (sp.most_at_risk || []).map(function (t) { return '<a data-t="' + esc(t) + '">' + esc(t) + '</a>'; }).join('') + '</div></div>';
    $('hc-sp').querySelectorAll('[data-t]').forEach(function (a) { a.onclick = function () { openStock(a.getAttribute('data-t'), true); }; });
  }

  /* ---------------------------------------------------------------- boards */
  function sorted(rows, key, dir) {
    return rows.slice().sort(function (a, b) {
      var x = key.indexOf('p:') === 0 ? (a.parts || {})[key.slice(2)] : a[key], y = key.indexOf('p:') === 0 ? (b.parts || {})[key.slice(2)] : b[key];
      return dir * ((num(x) ? x : -1e9) - (num(y) ? y : -1e9));
    });
  }
  function nameCell(r) {
    return '<th class="hc-n"><b>' + esc(r.t) + (r.sp ? '<span class="hc-badge" style="display:inline">S&amp;P</span>' : '') + (num(r.ld) ? '<span class="hc-badge ld" style="display:inline">leader</span>' : '') + '</b><span>' + esc(r.n_ || '') + (r.s ? ' · ' + esc(r.s) : '') + '</span></th>';
  }
  function headCells(cols, cur) { return cols.map(function (c) { return '<th class="hc-h' + (cur === c[0] ? ' on' : '') + '" data-k="' + c[0] + '">' + c[1] + '</th>'; }).join(''); }
  function bindSort(root, which) {
    root.querySelectorAll('th.hc-h').forEach(function (th) {
      th.onclick = function () {
        var k = th.getAttribute('data-k');
        if (S[which + 'sort'] === k) S[which + 'dir'] = -S[which + 'dir']; else { S[which + 'sort'] = k; S[which + 'dir'] = -1; }
        which === 'l' ? drawLongs() : drawShorts();
      };
    });
    root.querySelectorAll('tr[data-t]').forEach(function (tr) { tr.onclick = function () { openStock(tr.getAttribute('data-t'), true); }; });
  }
  function filter(rows, set) {
    if (set === 'sp') return rows.filter(function (r) { return r.sp; });
    if (set === 'high') return rows.filter(function (r) { return (r.score || 0) >= 65; });
    if (set === 'ld') return rows.filter(function (r) { return num(r.ld); });
    return rows;
  }
  function drawLongs() {
    chips($('hc-lset'), [['all', 'All'], ['sp', 'S&P 500'], ['ld', 'Leaders'], ['high', 'High or above']], S.lset, function (k) { S.lset = k; drawLongs(); });
    var rows = sorted(filter(D.longs || [], S.lset), S.lsort, S.ldir);
    var cols = [['score', 'Score'], ['n', 'Funds'], ['t10', 'In top 10'], ['w', 'Avg weight'], ['owned', 'Owned %'], ['exit_days', 'Days to exit'], ['ret1m', '1M'], ['ret3m', '3M'], ['short_pct', 'Short %'], ['fee', 'Borrow'], ['dn', 'Funds chg'], ['mcap_bn', 'Value']];
    var head = '<thead><tr><th class="hc-n">Stock</th>' + headCells(cols, S.lsort) + LPART.map(function (p) { return '<th class="hc-h' + (S.lsort === 'p:' + p[0] ? ' on' : '') + '" data-k="p:' + p[0] + '">' + p[1] + '</th>'; }).join('') + '</tr></thead>';
    var body = rows.map(function (r) {
      return '<tr data-t="' + esc(r.t) + '">' + nameCell(r) + rcell(r.score) + '<td>' + (r.n == null ? '—' : r.n) + '</td><td>' + (r.t10 == null ? '—' : r.t10) + '</td><td>' + (num(r.w) ? r.w.toFixed(2) + '%' : '—') + '</td>' +
        '<td>' + (num(r.owned) ? r.owned.toFixed(1) + '%' : '—') + '</td><td>' + (num(r.exit_days) ? r.exit_days.toFixed(1) : '—') + '</td>' +
        cell(r.ret1m, 15, fp(r.ret1m, 1)) + cell(r.ret3m, 25, fp(r.ret3m, 1)) + '<td>' + (num(r.short_pct) ? r.short_pct.toFixed(1) + '%' : '—') + '</td><td>' + (num(r.fee) ? r.fee.toFixed(2) + '%' : '—') + '</td>' +
        '<td>' + (r.dn == null ? '—' : (r.dn > 0 ? '+' : '') + r.dn) + '</td><td style="color:var(--tx2)">' + money(r.mcap_bn) + '</td>' +
        LPART.map(function (p) { return rcell((r.parts || {})[p[0]]); }).join('') + '</tr>';
    }).join('');
    $('hc-longs').innerHTML = '<table class="hc-t">' + head + '<tbody>' + body + '</tbody></table>';
    bindSort($('hc-longs'), 'l');
    var rl = (D.rules || {}).long_parts || {};
    $('hc-longs-note').textContent = rows.length + ' stocks. Score weights: ' + LPART.map(function (p) { return p[1].toLowerCase() + ' ' + Math.round(100 * (rl[p[0]] || 0)) + '%'; }).join(', ') +
      '. Each part is a percentile against the other stocks on the board (100 = most crowded). "Owned %" = the followed funds\' shares over shares outstanding; "days to exit" assumes they could sell a fifth of a normal day\'s volume.';
  }
  function drawShorts() {
    chips($('hc-sset'), [['all', 'All'], ['sp', 'S&P 500'], ['high', 'High or above']], S.sset, function (k) { S.sset = k; drawShorts(); });
    var rows = sorted(filter(D.shorts || [], S.sset), S.ssort, S.sdir);
    var cols = [['score', 'Score'], ['short_pct', 'Short %'], ['dtc', 'Days to cover'], ['fee', 'Borrow'], ['ret1m', '1M'], ['ret3m', '3M'], ['n', 'Funds long'], ['mcap_bn', 'Value']];
    var head = '<thead><tr><th class="hc-n">Stock</th>' + headCells(cols, S.ssort) + SPART.map(function (p) { return '<th class="hc-h' + (S.ssort === 'p:' + p[0] ? ' on' : '') + '" data-k="p:' + p[0] + '">' + p[1] + '</th>'; }).join('') + '</tr></thead>';
    var body = rows.map(function (r) {
      return '<tr data-t="' + esc(r.t) + '">' + nameCell(r) + rcell(r.score) + '<td>' + (num(r.short_pct) ? r.short_pct.toFixed(1) + '%' : '—') + '</td><td>' + (num(r.dtc) ? r.dtc.toFixed(1) : '—') + '</td><td>' + (num(r.fee) ? r.fee.toFixed(2) + '%' : '—') + '</td>' +
        cell(r.ret1m, 15, fp(r.ret1m, 1)) + cell(r.ret3m, 25, fp(r.ret3m, 1)) + '<td>' + (r.n || 0) + '</td><td style="color:var(--tx2)">' + money(r.mcap_bn) + '</td>' +
        SPART.map(function (p) { return rcell((r.parts || {})[p[0]]); }).join('') + '</tr>';
    }).join('');
    $('hc-shorts').innerHTML = '<table class="hc-t">' + head + '<tbody>' + body + '</tbody></table>';
    bindSort($('hc-shorts'), 's');
  }

  /* ---------------------------------------------------------------- basket record */
  function drawBasket() {
    chips($('hc-bv'), [['growth', 'Growth of $100'], ['dd', 'Drawdown'], ['roll', '12-month return (YoY)'], ['gap', '12-month gap']], S.bv, function (k) { S.bv = k; drawBasket(); });
    var m = (H && H.monthly) || [], roll = D.rolling12 || [], lines, o;
    if (S.bv === 'growth') { lines = [{ name: 'Basket', c: '#ff9f1c', pts: m.map(function (r) { return [r.m, 100 * r.g]; }) }, { name: 'S&P 500', c: '#4da3ff', pts: m.map(function (r) { return [r.m, 100 * r.gb]; }) }]; o = { zero: 100, fmt: function (v) { return '$' + v.toFixed(0); } }; }
    else if (S.bv === 'dd') { lines = [{ name: 'Basket', c: '#ff1744', area: true, pts: m.map(function (r) { return [r.m, r.dd]; }) }, { name: 'S&P 500', c: '#4da3ff', pts: m.map(function (r) { return [r.m, r.ddb]; }) }]; o = { zero: 0, fmt: function (v) { return fp(v, 1); } }; }
    else if (S.bv === 'roll') { lines = [{ name: 'Basket', c: '#ff9f1c', pts: roll.map(function (r) { return [r.m, r.basket]; }) }, { name: 'S&P 500', c: '#4da3ff', pts: roll.map(function (r) { return [r.m, r.bench]; }) }]; o = { zero: 0, fmt: function (v) { return fp(v, 1); } }; }
    else { lines = [{ name: 'Gap', bars: true, pts: roll.map(function (r) { return [r.m, r.spread]; }) }]; o = { zero: 0, fmt: function (v) { return fx(v) + ' pts'; } }; }
    lineChart($('hc-basket'), lines, o);
    var last = m[m.length - 1];
    $('hc-basket-note').textContent = m.length ? 'Since ' + m[0].m + ': basket $100 → $' + (100 * last.g).toFixed(0) + ', S&P 500 (SPY) $100 → $' + (100 * last.gb).toFixed(0) + '. Worst basket drawdown ' + fp(Math.min.apply(null, m.map(function (r) { return r.dd; })), 1) +
      '. Bought two months after each quarter ends (when the reports are out), price returns only. Today\'s basket:' : 'The basket record starts once two quarters are banked.';
    $('hc-bnow').innerHTML = (D.basket || []).map(function (r) { return '<a data-t="' + esc(r.t) + '" title="' + esc(r.n_ || '') + '">' + esc(r.t) + (r.sp ? ' ·S&amp;P' : '') + ' <span class="mut">' + (r.t10 || 0) + '</span></a>'; }).join('');
    $('hc-bnow').querySelectorAll('[data-t]').forEach(function (a) { a.onclick = function () { openStock(a.getAttribute('data-t'), true); }; });
  }
  function drawYears() {
    chips($('hc-yv'), [['ret', 'Return each year'], ['chg', 'Change on a year']], S.yv, function (k) { S.yv = k; drawYears(); });
    var ys = (D.years || []).slice().reverse(), by = {};
    (D.years || []).forEach(function (y) { by[y.year] = y; });
    var head = '<thead><tr><th class="hc-n">Year</th><th>Basket</th><th>S&amp;P 500</th><th>Gap</th><th>Months</th></tr></thead>';
    var body = ys.map(function (y) {
      var p = by[String(+y.year - 1)] || {};
      function v(k) { return S.yv === 'chg' ? (num(y[k]) && num(p[k]) ? y[k] - p[k] : null) : y[k]; }
      var t = S.yv === 'chg' ? function (x) { return num(x) ? fx(x) + ' pts' : '—'; } : function (x) { return fp(x, 1); };
      return '<tr><th class="hc-n"><b>' + esc(y.year) + '</b></th>' + cell(v('basket'), 40, t(v('basket'))) + cell(v('bench'), 30, t(v('bench'))) + cell(v('spread'), 20, S.yv === 'chg' ? t(v('spread')) : (num(y.spread) ? fx(y.spread) + ' pts' : '—')) + '<td class="mut">' + y.months + '</td></tr>';
    }).join('');
    $('hc-years').innerHTML = '<table class="hc-t">' + head + '<tbody>' + body + '</tbody></table>';
  }

  /* ---------------------------------------------------------------- quarters, sectors */
  function drawQuarters() {
    chips($('hc-qv'), [['overlap', 'Overlap of top tens'], ['top20_share', 'Top 20 share'], ['yoy', 'Change on a year']], S.qv, function (k) { S.qv = k; drawQuarters(); });
    var q = (D.quarters || []).filter(function (r) { return r.complete !== false; }), lines;
    if (S.qv === 'yoy') lines = [{ name: 'Overlap', bars: true, pts: q.map(function (r) { return [r.period, r.overlap_yoy]; }) }];
    else lines = [{ name: S.qv === 'overlap' ? 'Overlap' : 'Top 20', c: '#ff9f1c', area: true, pts: q.map(function (r) { return [r.period, r[S.qv]]; }) }];
    lineChart($('hc-quarters'), lines, { h: 200, zero: 0, fmt: function (v) { return S.qv === 'yoy' ? fx(v) + ' pts' : v.toFixed(1) + '%'; } });
    var rows = q.slice().reverse();
    var head = '<thead><tr><th class="hc-n">Quarter</th><th>Funds</th><th>Pickers</th><th>Stocks</th><th>Overlap</th><th>On a year</th><th>Top 20 share</th><th>On a year</th><th>Unmapped</th></tr></thead>';
    var body = rows.map(function (r) {
      return '<tr><th class="hc-n"><b>' + esc(r.period) + '</b></th><td>' + r.funds + '</td><td>' + (r.pickers || 0) + '</td><td>' + (r.stocks || 0) + '</td><td>' + (num(r.overlap) ? r.overlap.toFixed(1) + '%' : '—') + '</td>' + cell(r.overlap_yoy, 5, num(r.overlap_yoy) ? fx(r.overlap_yoy) : '—') +
        '<td>' + (num(r.top20_share) ? r.top20_share.toFixed(1) + '%' : '—') + '</td>' + cell(r.top20_share_yoy, 8, num(r.top20_share_yoy) ? fx(r.top20_share_yoy) : '—') + '<td class="mut">' + (num(r.unmapped_pct) ? r.unmapped_pct.toFixed(1) + '%' : '—') + '</td></tr>';
    }).join('');
    $('hc-qtable').innerHTML = '<table class="hc-t sm">' + head + '<tbody>' + body + '</tbody></table>';
  }
  function drawSectors() {
    chips($('hc-secv'), [['level', 'Share of book'], ['chg', 'Change on a year']], S.secv, function (k) { S.secv = k; drawSectors(); });
    var q = ((H && H.sectors) || []).slice(-24), names = {};
    q.forEach(function (r) { Object.keys(r.weights || {}).forEach(function (k) { names[k] = (names[k] || 0) + r.weights[k]; }); });
    var list = Object.keys(names).sort(function (a, b) { return names[b] - names[a]; });
    var all = (H && H.sectors) || [], by = {};
    all.forEach(function (r) { by[r.period] = r.weights || {}; });
    var head = '<thead><tr><th class="hc-n">Sector</th>' + q.map(function (r) { return '<th>' + esc(r.period.slice(0, 7)) + '</th>'; }).join('') + '</tr></thead>';
    var body = list.map(function (s) {
      return '<tr><th class="hc-n"><b>' + esc(s) + '</b></th>' + q.map(function (r) {
        var v = (r.weights || {})[s], ya = by[String(+r.period.slice(0, 4) - 1) + r.period.slice(4)];
        if (S.secv === 'chg') { var c = num(v) && ya && num(ya[s]) ? v - ya[s] : null; return cell(c, 6, num(c) ? fx(c) : '—'); }
        var b = num(v) ? 'rgba(255,159,28,' + (0.1 + 0.85 * Math.min(1, v / 35)).toFixed(3) + ')' : '#15171c';
        return '<td class="hc-c" style="background:' + b + ';color:' + (num(v) && v > 18 ? '#000' : '#e8ebf1') + '">' + (num(v) ? v.toFixed(1) : '—') + '</td>';
      }).join('') + '</tr>';
    }).join('');
    $('hc-sectors').innerHTML = '<table class="hc-t sm">' + head + '<tbody>' + body + '</tbody></table>';
  }

  /* ---------------------------------------------------------------- funds */
  function drawFunds() {
    if (!F) return;
    var styles = ['all'].concat(Object.keys(STYLE));
    chips($('hc-fstyle'), styles.map(function (s) { return [s, s === 'all' ? 'All' : STYLE[s]]; }), S.fstyle, function (k) { S.fstyle = k; drawFunds(); });
    var rows = (F.funds || []).filter(function (f) { return S.fstyle === 'all' || f.style === S.fstyle; });
    $('hc-funds').innerHTML = rows.map(function (f) {
      return '<div class="hc-fund"><h3><span>' + esc(f.name || ('CIK ' + f.cik)) + '</span><em>' + esc(STYLE[f.style] || f.style) + '</em></h3>' +
        '<div class="mut">' + (num(f.value) ? money(f.value / 1e9) + ' reported' : '') + (f.filed ? ' · filed ' + esc(f.filed) : ' · no report for this quarter') + ' · ' + (f.positions || 0) + ' stocks' + (num(f.turnover) ? ' · turnover ' + f.turnover.toFixed(0) + '%' : '') + '</div>' +
        '<div class="hc-tags">' + (f.top || []).map(function (x) { return '<a data-t="' + esc(x[0]) + '">' + esc(x[0]) + ' <span class="mut">' + x[1].toFixed(1) + '%</span></a>'; }).join('') + '</div>' +
        ((f.moves || []).length ? '<div class="mut" style="margin-top:5px">Moves: ' + f.moves.map(function (x) { return '<span style="color:' + (x[1] >= 0 ? 'var(--up)' : 'var(--dn)') + '">' + esc(x[0]) + ' ' + fx(x[1]) + '</span>'; }).join(' · ') + '</div>' : '') + '</div>';
    }).join('') + ((F.not_found || []).length ? '<p class="hc-note">Not found among this quarter\'s filers: ' + esc((F.not_found || []).join(', ')) + '.</p>' : '');
    $('hc-funds').querySelectorAll('[data-t]').forEach(function (a) { a.onclick = function () { openStock(a.getAttribute('data-t'), true); }; });
  }

  /* ---------------------------------------------------------------- one stock */
  function openStock(t, scroll) {
    var box = $('hc-stock'); if (!box) return;
    t = String(t || '').toUpperCase();
    var q = ((H && H.stocks) || {})[t], r = LBY[t];
    if (!q && !r) return;
    S.t = t;
    var html = '<div class="hc-box"><h3>' + esc(t) + (r && r.n_ ? ' · ' + esc(r.n_) : '') + ' <a href="/chart.html?t=' + encodeURIComponent(t) + '" style="float:right">Chart</a></h3>';
    if (r) html += '<div>Score <b style="' + risk(r.score) + ';padding:1px 6px;border-radius:5px">' + (num(r.score) ? Math.round(r.score) : '—') + '</b> ' + esc(r.level || '') + ' · ' + (r.n || 0) + ' funds, ' + (r.t10 || 0) + ' with it in their top ten · owned ' + (num(r.owned) ? r.owned.toFixed(1) + '%' : '—') + ' · ' + (num(r.exit_days) ? r.exit_days.toFixed(1) + ' days to exit' : '') + '</div>';
    html += '<svg class="hc-svg short" id="hc-stock-svg" viewBox="0 0 1000 200" preserveAspectRatio="none"></svg><p class="hc-note">Funds holding it (white) and the number with it in their top ten (orange), each quarter.</p></div>';
    box.innerHTML = html; box.style.display = 'block';
    if (q) lineChart($('hc-stock-svg'), [{ name: 'Funds', c: '#e8ebf1', pts: q.map(function (x) { return [x[0], x[1]]; }) }, { name: 'Top ten', c: '#ff9f1c', pts: q.map(function (x) { return [x[0], x[2]]; }) }], { h: 200, zero: 0, fmt: function (v) { return v.toFixed(0); } });
    try { if (window.history && history.replaceState) history.replaceState(null, '', '#t=' + encodeURIComponent(t)); } catch (e) {}
    if (scroll && box.scrollIntoView) box.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }

  function drawMethod() {
    var r = D.rules || {};
    $('hc-method').innerHTML = '<ul>' + (D.notes || []).map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') +
      '<li>Short score weights: ' + Object.keys(r.short_parts || {}).map(function (k) { return esc(k.replace('_', ' ')) + ' ' + Math.round(100 * r.short_parts[k]) + '%'; }).join(', ') + '.</li>' +
      '<li>Funds followed: stock pickers, activists, multi-strategy, quant and macro hedge funds; market makers are left out. Only stock pickers and activists count toward "in top ten", because a quant fund\'s top ten says little.</li></ul>' +
      '<p class="hc-note">Sources: ' + (D.sources || []).map(function (s) { return '<a href="' + esc(s.url) + '"' + (/^https?:/.test(s.url) ? ' target="_blank" rel="noopener"' : '') + '>' + esc(s.name) + '</a>'; }).join(' · ') +
      (D.borrow && D.borrow.name ? ' · borrow: ' + esc(D.borrow.name) : '') + '</p>';
  }

  function hashTicker() { var m = /[#&]t=([A-Za-z0-9.\-]+)/.exec(location.hash || ''); return m ? decodeURIComponent(m[1]).toUpperCase() : null; }

  function start() {
    gj('data/crowding-board.json').then(function (d) {
      if (!d || !d.summary) { $('hc-status').textContent = 'The crowding board has not published yet.'; return; }
      D = d;
      (D.longs || []).concat(D.shorts || []).forEach(function (r) { if (!LBY[r.t]) LBY[r.t] = r; });
      [drawRead, drawLongs, drawShorts, drawQuarters, drawYears, drawMethod].forEach(function (fn) { try { fn(); } catch (e) { if (window.console) console.warn('hf-crowding', e); } });
      return Promise.all([gj('data/crowding-board/history.json'), gj('data/crowding-board/funds.json')]).then(function (x) {
        H = x[0] || {}; F = x[1] || {};
        [drawBasket, drawSectors, drawFunds].forEach(function (fn) { try { fn(); } catch (e) { if (window.console) console.warn('hf-crowding', e); } });
        var t = hashTicker(); if (t) openStock(t, true);
      });
    });
    window.addEventListener('hashchange', function () { var t = hashTicker(); if (t) openStock(t, true); });
  }
  window.jhHfCrowding = { state: function () { return { S: S, loaded: !!D, longs: D ? (D.longs || []).length : 0, history: !!H }; }, open: function (t) { openStock(t, true); },
    set: function (k, v) { S[k] = v; if (D) { drawLongs(); drawShorts(); drawYears(); drawQuarters(); if (H) { drawBasket(); drawSectors(); } if (F) drawFunds(); } } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
