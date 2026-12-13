/* jh-world-indices.js 1.0.0: the world indices monitor (world-indices.html) over justhodl-world-indices's
 * data/world-indices.json and data/world-indices/history.json.
 *
 * Khalid, 2026-12-12: "Add world indices monitor and under watch you should add one visual that tells me how advanced
 * indices, emerging markets, front tier markets, hong kong, s korea, japan markets are doing and then one indice that
 * combines all of them. Of a lot of them are booming it should display, if a lot of them are dumping it should display.
 * I like to monitor global indices breadth"
 *
 * The page shows:
 *   - global breadth at a glance: developed, emerging, frontier, Hong Kong, South Korea, Japan and every market
 *     combined, each a bar of how many markets are booming, rising, mixed, falling and dumping, with a net score;
 *   - each group's breadth since 1995 with its equal-weighted index and the index's change from a year before;
 *   - every market, Bloomberg WEI style, the United States first, then by tier, strongest three months first; a click
 *     draws that market since 1995 with its year change;
 *   - the indexes of Hong Kong, South Korea and Japan, the week's biggest movers, the big breadth turns, and what the
 *     world's markets and the S&P 500 did next from each breadth band.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHWorldIndices = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var STATES = ['DUMPING', 'FALLING', 'MIXED', 'RISING', 'BOOMING'];
  var PLAIN = { BOOMING: 'Booming', RISING: 'Rising', MIXED: 'Mixed', FALLING: 'Falling', DUMPING: 'Dumping' };
  var SC = { BOOMING: '#1fa463', RISING: '#a6dcb8', MIXED: '#6a6455', FALLING: '#f2b48c', DUMPING: '#d1432f' };
  var C = { good: '#5cc8a8', bad: '#e07a6a', line: '#e8e2d4', grid: '#2B2820', band: '#5a5444', a200: '#8fb3e8', acc: '#F0B429' };
  var TIER = { DM: 'Developed', EM: 'Emerging', FM: 'Frontier' };
  var WAVE = 40, LEAN = 15;

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function shortDay(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function pct(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function net(v) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(0) : '–'; }
  function cls(v) { return !isNum(v) ? 'wi-dim' : v > 0 ? 'wi-good' : v < 0 ? 'wi-bad' : ''; }
  function labelOf(v) { return !isNum(v) ? null : v >= WAVE ? 'Broad boom' : v >= LEAN ? 'Leaning up' : v <= -WAVE ? 'Broad dump' : v <= -LEAN ? 'Leaning down' : 'Mixed'; }
  function labelTone(l) { return /boom|up/i.test(l || '') ? 'wi-good' : /dump|down/i.test(l || '') ? 'wi-bad' : 'wi-mid'; }
  function num(v) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v), d = a >= 1000 ? 0 : a >= 100 ? 1 : 2;
    return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function groupById(D, id) { return (D.groups || []).filter(function (g) { return g.id === id; })[0] || null; }

  /* One breadth bar: the share of markets in each state, dumping on the left, booming on the right. */
  function stackBar(counts, n) {
    if (!counts || !n) return '<span class="wi-stack wi-empty">not enough markets</span>';
    var out = '<span class="wi-stack" role="img" aria-label="' + STATES.map(function (s) { return (counts[s] || 0) + ' ' + PLAIN[s].toLowerCase(); }).join(', ') + '">';
    STATES.forEach(function (s) {
      var k = counts[s] || 0; if (!k) return;
      out += '<i class="wi-s-' + s.toLowerCase() + '" style="width:' + (100 * k / n).toFixed(2) + '%;background:' + SC[s] + '" title="' + k + ' ' + PLAIN[s].toLowerCase() + '">' + (k / n >= 0.08 ? k : '') + '</i>';
    });
    return out + '</span>';
  }

  /* The glance: one row per group and one for every market combined. */
  function breadthBoard(D) {
    var rows = (D.groups || []).filter(function (g) { return g.id !== 'world'; }), world = groupById(D, 'world');
    var head = '<div class="wi-board"><div class="wi-brow wi-bhead"><span>Group</span><span>Dumping · falling · mixed · rising · booming</span><span>Net</span><span>Reading</span><span>Above 200-day</span></div>';
    function row(g, isWorld) {
      var b = g.now || {};
      return '<button type="button" class="wi-brow' + (isWorld ? ' wi-world' : '') + '" data-wi-group="' + esc(g.id) + '">' +
        '<span class="wi-gname">' + esc(isWorld ? 'Every market combined' : g.name) + ' <em>' + (b.n || 0) + (b.n === 1 ? ' index' : (g.id === 'HK' || g.id === 'KR' || g.id === 'JP') ? ' indexes' : ' markets') + '</em></span>' +
        stackBar(b.counts, b.n) +
        '<span class="wi-net ' + cls(b.net) + '">' + net(b.net) + '</span>' +
        '<span><span class="wi-chip ' + labelTone(b.label) + '">' + esc(b.label || 'no reading') + '</span></span>' +
        '<span class="wi-a200">' + (isNum(b.a200) ? b.a200.toFixed(0) + '%' : '–') + '</span></button>';
    }
    return head + rows.map(function (g) { return row(g, false); }).join('') + (world ? row(world, true) : '') + '</div>' +
      '<div class="wi-key">' + STATES.slice().reverse().map(function (s) { return '<span><i class="wi-s-' + s.toLowerCase() + '" style="background:' + SC[s] + '"></i>' + PLAIN[s] + '</span>'; }).join('') + '</div>';
  }

  function tilesHtml(D) {
    var h = D.head || {}, w = groupById(D, 'world') || {}, b = w.now || {}, c = b.counts || {};
    var bench = (D.bench || []).map(function (x) { return '<b>' + esc(x.sym) + '</b> ' + pct((x.ch || {})['3M']); }).join(' · ');
    var t = [];
    t.push('<div class="ws-tile wi-tile-main"><div class="ws-tl">Every market combined</div><div class="ws-tv ' + labelTone(b.label) + '">' + esc(b.label || '–') + ' <span class="wi-of">net ' + net(b.net) + '</span></div>' +
      '<div class="ws-ts">' + (c.BOOMING || 0) + ' booming, ' + (c.RISING || 0) + ' rising, ' + (c.MIXED || 0) + ' mixed, ' + (c.FALLING || 0) + ' falling, ' + (c.DUMPING || 0) + ' dumping of ' + (b.n || 0) +
      ' markets. ' + (isNum(b.a200) ? b.a200.toFixed(0) + '% above their 200-day average, ' : '') + (isNum(b.bear) ? b.bear.toFixed(0) + '% in a bear market (20% under the high).' : '') +
      (isNum(w.net_4w) ? ' Net 4 weeks ago ' + net(w.net_4w) + ', 13 weeks ago ' + net(w.net_13w) + '.' : '') + (isNum(w.rank) ? ' Higher than ' + w.rank + '% of weeks since 1995.' : '') + '</div></div>');
    (D.groups || []).forEach(function (g) {
      if (g.id === 'world') return;
      var x = g.now || {};
      t.push('<div class="ws-tile"><div class="ws-tl">' + esc(g.name) + '</div><div class="ws-tv ' + labelTone(x.label) + '">' + esc(x.label || '–') + '</div><div class="ws-ts">net ' + net(x.net) +
        (isNum(g.net_13w) ? ', 13 weeks ago ' + net(g.net_13w) : '') + ' · index ' + pct((g.idx_ch || {})['3M']) + ' in 3 months</div></div>');
    });
    if (bench) t.push('<div class="ws-tile"><div class="ws-tl">Benchmark funds, 3 months, in dollars</div><div class="ws-ts" style="margin-top:6px">' + bench + '</div></div>');
    return t.join('');
  }

  /* History chart for one group: its equal-weighted index (log), the index's change from a year before, and breadth. */
  function histSvg(D, gid, opts) {
    opts = opts || {};
    var W = opts.width || 980, from = opts.from || '0000';
    var weeks = D.weeks || [], H0 = (D.history || {})[gid];
    if (!H0) return '<p class="ws-note">No history for this group.</p>';
    var keep = []; weeks.forEach(function (w, i) { if (w >= from && (isNum(H0.idx[i]) || isNum(H0.net[i]))) keep.push(i); });
    if (keep.length < 8) return '<p class="ws-note">Not enough weeks yet.</p>';
    var L = 52, R = 74, top = 12, aH = 190, g1 = 24, bH = 80, g2 = 26, cH = 150, H = top + aH + g1 + bH + g2 + cH + 24;
    var n = keep.length, X = function (k) { return L + (W - L - R) * k / (n - 1); };
    var idxv = keep.map(function (i) { return H0.idx[i]; }), yoy = keep.map(function (i) { return H0.yoy[i]; }), nt = keep.map(function (i) { return H0.net[i]; }), a2 = keep.map(function (i) { return H0.a200[i]; });
    var iv = idxv.filter(isNum), lo = Math.log(Math.min.apply(null, iv)), hi = Math.log(Math.max.apply(null, iv)); if (hi - lo < 0.05) { hi += 0.05; lo -= 0.05; }
    var YA = function (v) { return top + aH * (1 - (Math.log(v) - lo) / (hi - lo)); };
    var yv = yoy.filter(isNum), ymax = Math.max(20, Math.ceil(Math.max.apply(null, yv.map(Math.abs).concat([0])) / 10) * 10);
    var yb0 = top + aH + g1, YB = function (v) { return yb0 + bH / 2 - (bH / 2) * v / ymax; };
    var yc0 = yb0 + bH + g2, YC = function (v) { return yc0 + cH * (1 - (v + 100) / 200); }, YP = function (p) { return YC(p * 2 - 100); };
    var o = ['<svg class="wi-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Breadth history">'];
    // pane A: index
    for (var e = Math.ceil(lo / Math.LN2 * 2) / 2; e <= hi / Math.LN2 + 1e-9; e += 0.5) {
      var lv = Math.pow(2, e), y = YA(lv); if (y < top - 1 || y > top + aH + 1) continue;
      o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="' + C.grid + '"/><text x="' + (L - 6) + '" y="' + (y + 4).toFixed(1) + '" text-anchor="end" class="wi-ax">' + Math.round(lv) + '</text>');
    }
    var d = '', pen = false;
    idxv.forEach(function (v, k) { if (isNum(v)) { d += (pen ? 'L' : 'M') + X(k).toFixed(1) + ',' + YA(v).toFixed(1); pen = true; } else pen = false; });
    o.push('<path d="' + d + '" fill="none" stroke="' + C.line + '" stroke-width="1.4"/>');
    var lastI = iv[iv.length - 1];
    o.push('<text x="' + (W - R + 6) + '" y="' + (YA(lastI) + 4).toFixed(1) + '" class="wi-val">' + Math.round(lastI) + '</text>');
    o.push('<text x="' + (L + 4) + '" y="' + (top + 12) + '" class="wi-ax">equal-weighted index of the group\'s markets, 100 at its first week, log scale</text>');
    // pane B: year change bars
    o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + YB(0).toFixed(1) + '" y2="' + YB(0).toFixed(1) + '" stroke="#6a6455"/>');
    [ymax, -ymax].forEach(function (t) { o.push('<text x="' + (L - 6) + '" y="' + (YB(t) + 4).toFixed(1) + '" text-anchor="end" class="wi-ax">' + pct(t, 0) + '</text>'); });
    var bw = Math.max(0.8, (W - L - R) / n);
    yoy.forEach(function (v, k) { if (!isNum(v)) return; var y0 = YB(0), y1 = YB(v); o.push('<rect x="' + (X(k) - bw / 2).toFixed(1) + '" y="' + Math.min(y0, y1).toFixed(1) + '" width="' + bw.toFixed(2) + '" height="' + Math.max(0.5, Math.abs(y1 - y0)).toFixed(1) + '" fill="' + (v >= 0 ? C.good : C.bad) + '" opacity="0.8"/>'); });
    o.push('<text x="' + (L + 4) + '" y="' + (yb0 - 6) + '" class="wi-ax">change from a year before</text>');
    var lastY = yv[yv.length - 1]; if (isNum(lastY)) o.push('<text x="' + (W - R + 6) + '" y="' + (YB(lastY) + 4).toFixed(1) + '" class="wi-val ' + (lastY >= 0 ? 'wi-g' : 'wi-r') + '">' + pct(lastY, 0) + '</text>');
    // pane C: breadth
    o.push('<rect x="' + L + '" y="' + YC(100).toFixed(1) + '" width="' + (W - L - R) + '" height="' + (YC(WAVE) - YC(100)).toFixed(1) + '" fill="rgba(92,200,168,0.07)"/>');
    o.push('<rect x="' + L + '" y="' + YC(-WAVE).toFixed(1) + '" width="' + (W - L - R) + '" height="' + (YC(-100) - YC(-WAVE)).toFixed(1) + '" fill="rgba(224,122,106,0.07)"/>');
    [100, 40, 0, -40, -100].forEach(function (t) { o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + YC(t).toFixed(1) + '" y2="' + YC(t).toFixed(1) + '" stroke="' + (t === 0 ? '#6a6455' : C.grid) + '"' + (Math.abs(t) === 40 ? ' stroke-dasharray="4 4"' : '') + '/><text x="' + (L - 6) + '" y="' + (YC(t) + 4).toFixed(1) + '" text-anchor="end" class="wi-ax">' + net(t) + '</text>'); });
    o.push('<text x="' + (L + 4) + '" y="' + (YC(WAVE) - 5).toFixed(1) + '" class="wi-ax">broad boom</text><text x="' + (L + 4) + '" y="' + (YC(-WAVE) + 13).toFixed(1) + '" class="wi-ax">broad dump</text>');
    function line(vals, Y, col, dash) {
      var dd = '', p = false;
      vals.forEach(function (v, k) { if (isNum(v)) { dd += (p ? 'L' : 'M') + X(k).toFixed(1) + ',' + Y(v).toFixed(1); p = true; } else p = false; });
      return '<path d="' + dd + '" fill="none" stroke="' + col + '" stroke-width="1.3"' + (dash ? ' stroke-dasharray="3 3"' : '') + '/>';
    }
    o.push(line(a2, YP, C.a200, true));
    o.push(line(nt, YC, C.acc, false));
    var lastN = nt.filter(isNum).pop(); if (isNum(lastN)) o.push('<text x="' + (W - R + 6) + '" y="' + (YC(lastN) + 4).toFixed(1) + '" class="wi-val">' + net(lastN) + '</text>');
    var lastA = a2.filter(isNum).pop(); if (isNum(lastA)) o.push('<text x="' + (W - R + 6) + '" y="' + (YP(lastA) + 16).toFixed(1) + '" class="wi-val wi-b">' + lastA.toFixed(0) + '%</text>');
    // years
    var lastYr = '';
    keep.forEach(function (i, k) {
      var yr = weeks[i].slice(0, 4); if (yr === lastYr) return; lastYr = yr;
      var step = n > 900 ? 4 : n > 400 ? 2 : 1;
      if (+yr % step) return;
      o.push('<line x1="' + X(k).toFixed(1) + '" x2="' + X(k).toFixed(1) + '" y1="' + top + '" y2="' + (H - 22) + '" stroke="' + C.grid + '" opacity="0.6"/><text x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle" class="wi-ax wi-yr">' + yr + '</text>');
    });
    o.push('<line class="wi-cur" x1="0" x2="0" y1="' + top + '" y2="' + (H - 22) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    o.push('<rect class="wi-hit" x="' + L + '" y="' + top + '" width="' + (W - L - R) + '" height="' + (H - top - 22) + '" fill="transparent" data-l="' + L + '" data-w="' + (W - L - R) + '" data-vw="' + W + '"/>');
    o.push('</svg>');
    return o.join('');
  }

  function tipAt(D, gid, from, frac) {
    var weeks = D.weeks || [], H0 = (D.history || {})[gid]; if (!H0) return '';
    var keep = []; weeks.forEach(function (w, i) { if (w >= from && (isNum(H0.idx[i]) || isNum(H0.net[i]))) keep.push(i); });
    if (!keep.length) return '';
    var i = keep[Math.max(0, Math.min(keep.length - 1, Math.round(frac * (keep.length - 1))))];
    return '<b>Week to ' + day(weeks[i]) + '</b><span>index <b>' + (isNum(H0.idx[i]) ? Math.round(H0.idx[i]) : '–') + '</b></span><span>year change <b class="' + cls(H0.yoy[i]) + '">' + pct(H0.yoy[i], 0) + '</b></span>' +
      '<span>net <b class="' + cls(H0.net[i]) + '">' + net(H0.net[i]) + '</b> ' + esc(labelOf(H0.net[i]) || '') + '</span><span>above 200-day <b>' + (isNum(H0.a200[i]) ? H0.a200[i].toFixed(0) + '%' : '–') + '</b></span>' +
      '<span>booming <b>' + (isNum(H0.boom[i]) ? H0.boom[i].toFixed(0) + '%' : '–') + '</b> dumping <b>' + (isNum(H0.dump[i]) ? H0.dump[i].toFixed(0) + '%' : '–') + '</b></span><span>' + (H0.n[i] || 0) + ' rated</span>';
  }

  function spark(vals, w, h) {
    w = w || 110; h = h || 24;
    var v = (vals || []).filter(isNum); if (v.length < 4) return '';
    var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v); if (hi === lo) hi = lo + 1;
    var n = vals.length, X = function (i) { return 1 + (w - 2) * i / (n - 1); }, Y = function (x) { return 1 + (h - 2) * (1 - (x - lo) / (hi - lo)); };
    var d = ''; vals.forEach(function (x, i) { if (isNum(x)) d += (d ? 'L' : 'M') + X(i).toFixed(1) + ',' + Y(x).toFixed(1); });
    return '<svg class="wi-spark" width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + ' ' + h + '" aria-hidden="true"><path d="' + d + '" fill="none" stroke="' + (v[v.length - 1] >= v[0] ? C.good : C.bad) + '" stroke-width="1.2"/></svg>';
  }

  function stateChip(s) { return s ? '<span class="wi-chip" style="color:' + SC[s] + '">' + PLAIN[s] + '</span>' : '<span class="wi-dim">–</span>'; }

  function marketRow(m, pinned) {
    var ch = m.ch || {};
    return '<tr' + (pinned ? ' class="wi-pin"' : '') + '><td class="l"><button type="button" class="wi-name" data-wi-mkt="' + esc(m.sym) + '" data-wi-mname="' + esc(m.name) + '">' + esc(m.name) + '</button></td>' +
      '<td class="l wi-dim">' + esc(m.sym ? (m.basis === 'fund' ? m.sym + ' fund, $' : m.sym) : '') + '</td><td class="l wi-dim">' + esc(TIER[m.tier] || '') + '</td>' +
      '<td>' + num(m.last) + '</td>' + ['1D', '1W', '1M', '3M', 'YTD', '1Y'].map(function (k) { return '<td class="' + cls(ch[k]) + '">' + pct(ch[k]) + '</td>'; }).join('') +
      '<td class="' + (isNum(m.under_high) && m.under_high >= 20 ? 'wi-bad' : isNum(m.under_high) && m.under_high <= 5 ? 'wi-good' : '') + '">' + (isNum(m.under_high) ? '−' + m.under_high.toFixed(1) + '%' : '–') + '</td>' +
      '<td class="l">' + stateChip(m.state) + '</td><td>' + spark(m.spark) + '</td><td class="l"><a class="wi-open" href="/chart.html#s=' + encodeURIComponent(m.sym || '') + '" target="_blank" rel="noopener">chart</a></td></tr>';
  }

  function marketsTable(D, tier) {
    var rows = (D.markets || []).filter(function (m) { return m.sym && (!tier || tier === 'all' || m.tier === tier); });
    var head = '<table class="ws-table"><thead><tr><th class="l">Market</th><th class="l">Index</th><th class="l">Tier</th><th>Last</th><th>Day</th><th>Week</th><th>Month</th><th>3 months</th><th>This year</th><th>Year</th><th>Under 52-week high</th><th class="l">State</th><th>Last 6 months</th><th></th></tr></thead><tbody>';
    return head + rows.map(function (m) { return marketRow(m, m.iso2 === 'US'); }).join('') + '</tbody></table>';
  }

  function singlesTable(D) {
    var out = '';
    [['HK', 'Hong Kong'], ['KR', 'South Korea'], ['JP', 'Japan']].forEach(function (p) {
      var lst = (D.singles || {})[p[0]] || [];
      out += '<div class="ws-chartwrap"><div class="ws-h4">' + p[1] + '</div><table class="ws-table"><thead><tr><th class="l">Index</th><th>Last</th><th>Week</th><th>Month</th><th>3 months</th><th>Year</th><th>Under high</th><th class="l">State</th></tr></thead><tbody>' +
        lst.map(function (x) { var c = x.ch || {}; return '<tr><td class="l"><button type="button" class="wi-name" data-wi-mkt="' + esc(x.sym) + '" data-wi-mname="' + esc(x.name) + '">' + esc(x.name) + '</button></td><td>' + num(x.last) + '</td>' + ['1W', '1M', '3M', '1Y'].map(function (k) { return '<td class="' + cls(c[k]) + '">' + pct(c[k]) + '</td>'; }).join('') + '<td>' + (isNum(x.under_high) ? '−' + x.under_high.toFixed(1) + '%' : '–') + '</td><td class="l">' + stateChip(x.state) + '</td></tr>'; }).join('') +
        '</tbody></table></div>';
    });
    return '<div class="ws-two wi-three">' + out + '</div>';
  }

  function moversHtml(D) {
    var by = {}; (D.markets || []).forEach(function (m) { by[m.iso2] = m; });
    function lst(ids, title) {
      return '<div class="ws-chartwrap"><div class="ws-h4">' + title + '</div><table class="ws-table"><tbody>' + ids.map(function (k) { var m = by[k]; if (!m) return ''; var w = (m.ch || {})['1W']; return '<tr><td class="l">' + esc(m.name) + '</td><td class="l wi-dim">' + esc(m.sym) + '</td><td class="' + cls(w) + '">' + pct(w) + '</td><td class="l">' + stateChip(m.state) + '</td></tr>'; }).join('') + '</tbody></table></div>';
    }
    return '<div class="ws-two">' + lst((D.movers || {}).up || [], 'Best week') + lst((D.movers || {}).down || [], 'Worst week') + '</div>';
  }

  function stateLists(D) {
    var by = {}; (D.markets || []).forEach(function (m) { by[m.iso2] = m; });
    return '<div class="wi-lists">' + STATES.slice().reverse().map(function (s) {
      var ids = (D.by_state || {})[s] || [];
      return '<div class="wi-list"><div class="ws-h4" style="color:' + SC[s] + '">' + PLAIN[s] + ' · ' + ids.length + '</div><div class="wi-tags">' + (ids.map(function (k) { var m = by[k]; return m ? '<span title="' + esc(m.sym) + ', 3 months ' + pct((m.ch || {})['3M']) + '">' + esc(m.name) + ' <em class="' + cls((m.ch || {})['3M']) + '">' + pct((m.ch || {})['3M'], 0) + '</em></span>' : ''; }).join('') || '<span class="wi-dim">none</span>') + '</div></div>';
    }).join('') + '</div>';
  }

  function testBlock(D) {
    var t = D.test || {}, out = '';
    function tab(rows, title) {
      return '<div class="ws-chartwrap"><div class="ws-h4">' + title + '</div><table class="ws-table"><thead><tr><th class="l">World breadth</th><th>Weeks</th><th>Average after 13 weeks</th><th>after 26</th><th>after 52</th><th>Up after 52</th></tr></thead><tbody>' +
        (rows['13w'] || []).map(function (r, k) {
          var a = (rows['26w'] || [])[k] || {}, b = (rows['52w'] || [])[k] || {};
          return '<tr><td class="l"><span class="wi-chip ' + labelTone(r.band) + '">' + esc(r.band) + '</span></td><td>' + r.weeks + '</td><td class="' + cls(r.avg_pct) + '">' + pct(r.avg_pct) + '</td><td class="' + cls(a.avg_pct) + '">' + pct(a.avg_pct) + '</td><td class="' + cls(b.avg_pct) + '">' + pct(b.avg_pct) + '</td><td>' + (isNum(b.up_share) ? b.up_share + '%' : '–') + '</td></tr>';
        }).join('') + '</tbody></table></div>';
    }
    if (t.world) out += tab(t.world, 'The world\'s markets (equal weight) next');
    if (t.spx) out += tab(t.spx, 'The S&amp;P 500 next');
    var flips = (D.flips || []).slice(-10).reverse();
    var f = flips.length ? '<div class="ws-chartwrap ws-wide"><div class="ws-h4">The latest turns into or out of a broad boom or dump</div><table class="ws-table"><tbody>' + flips.map(function (x) { return '<tr><td class="l">' + day(x.week) + '</td><td class="l"><span class="wi-chip ' + labelTone(x.from) + '">' + esc(x.from) + '</span> to <span class="wi-chip ' + labelTone(x.to) + '">' + esc(x.to) + '</span></td></tr>'; }).join('') + '</tbody></table></div>' : '';
    return '<div class="ws-two">' + out + f + '</div><p class="ws-fine">Every Friday since 1995 is sorted by the world net score that week, and the next 13, 26 and 52 weeks are averaged. Weeks overlap, so neighbouring weeks are not independent; read it as what has tended to happen, not a promise.</p>';
  }

  function sourcesHtml(D) {
    var cov = D.coverage || {}, lo = cov.left_out || [], m = D.method || {};
    return '<ul class="ws-rules"><li><b>States.</b> ' + esc(m.state || '') + '</li><li><b>Breadth.</b> ' + esc(m.net || '') + '</li><li><b>Group index.</b> ' + esc(m.index || '') + '</li><li><b>Weeks.</b> ' + esc(m.weeks || '') + '</li></ul>' +
      '<p class="ws-credit">Prices: ' + esc(D.source || '') + ' ' + (cov.markets || 0) + ' of ' + (cov.of || 0) + ' markets have a history.</p>' +
      (lo.length ? '<details class="ws-fine"><summary>' + lo.length + ' markets left out: no daily history served</summary><ul>' + lo.map(function (x) { return '<li>' + esc(x.name) + ' (tried ' + esc((x.tried || []).join(', ')) + ')</li>'; }).join('') + '</ul></details>' : '');
  }

  /* One market since 1995 from history.json, with its year change bars. */
  function marketSvg(HD, sym, opts) {
    opts = opts || {};
    var W = opts.width || 980, from = opts.from || '0000', weeks = (HD && HD.weeks) || [], vals = ((HD && HD.markets) || {})[sym] || [];
    var keep = []; weeks.forEach(function (w, i) { if (w >= from && isNum(vals[i])) keep.push(i); });
    if (keep.length < 8) return '<p class="ws-note">No weekly history for this market.</p>';
    var L = 62, R = 74, top = 10, aH = 200, g = 24, bH = 80, H = top + aH + g + bH + 24, n = keep.length, X = function (k) { return L + (W - L - R) * k / (n - 1); };
    var v = keep.map(function (i) { return vals[i]; }), lo = Math.log(Math.min.apply(null, v)), hi = Math.log(Math.max.apply(null, v)); if (hi - lo < 0.05) { hi += 0.05; lo -= 0.05; }
    var YA = function (x) { return top + aH * (1 - (Math.log(x) - lo) / (hi - lo)); };
    var yoy = keep.map(function (i) { var a = vals[i - 52]; return i >= 52 && isNum(a) ? (vals[i] / a - 1) * 100 : null; });
    var ym = Math.max(20, Math.ceil(Math.max.apply(null, yoy.filter(isNum).map(Math.abs).concat([0])) / 10) * 10), yb = top + aH + g, YB = function (x) { return yb + bH / 2 - (bH / 2) * x / ym; };
    var o = ['<svg class="wi-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(sym) + ' since 1995">'];
    for (var k2 = 0; k2 <= 4; k2++) { var lv = Math.exp(lo + (hi - lo) * k2 / 4), y = YA(lv); o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="' + C.grid + '"/><text x="' + (L - 6) + '" y="' + (y + 4).toFixed(1) + '" text-anchor="end" class="wi-ax">' + num(lv) + '</text>'); }
    o.push('<path d="' + v.map(function (x, k) { return (k ? 'L' : 'M') + X(k).toFixed(1) + ',' + YA(x).toFixed(1); }).join('') + '" fill="none" stroke="' + C.line + '" stroke-width="1.3"/>');
    o.push('<text x="' + (W - R + 6) + '" y="' + (YA(v[v.length - 1]) + 4).toFixed(1) + '" class="wi-val">' + num(v[v.length - 1]) + '</text>');
    o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + YB(0).toFixed(1) + '" y2="' + YB(0).toFixed(1) + '" stroke="#6a6455"/>');
    var bw = Math.max(0.8, (W - L - R) / n);
    yoy.forEach(function (x, k) { if (!isNum(x)) return; var y0 = YB(0), y1 = YB(x); o.push('<rect x="' + (X(k) - bw / 2).toFixed(1) + '" y="' + Math.min(y0, y1).toFixed(1) + '" width="' + bw.toFixed(2) + '" height="' + Math.max(0.5, Math.abs(y1 - y0)).toFixed(1) + '" fill="' + (x >= 0 ? C.good : C.bad) + '" opacity="0.8"/>'); });
    [ym, -ym].forEach(function (t) { o.push('<text x="' + (L - 6) + '" y="' + (YB(t) + 4).toFixed(1) + '" text-anchor="end" class="wi-ax">' + pct(t, 0) + '</text>'); });
    o.push('<text x="' + (L + 4) + '" y="' + (yb - 6) + '" class="wi-ax">change from a year before</text>');
    var ly = yoy.filter(isNum).pop(); if (isNum(ly)) o.push('<text x="' + (W - R + 6) + '" y="' + (YB(ly) + 4).toFixed(1) + '" class="wi-val ' + (ly >= 0 ? 'wi-g' : 'wi-r') + '">' + pct(ly, 0) + '</text>');
    var lastYr = '', step = n > 900 ? 4 : n > 400 ? 2 : 1;
    keep.forEach(function (i, k) { var yr = weeks[i].slice(0, 4); if (yr === lastYr) return; lastYr = yr; if (+yr % step) return; o.push('<text x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle" class="wi-ax wi-yr">' + yr + '</text>'); });
    return o.join('') + '</svg>';
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var st = { group: 'world', from: '0000', tier: 'all', mkt: null };
    var D = null, HD = null;
    function width(el) { return Math.max(360, Math.min(1340, (el && el.clientWidth) || 980)); }
    function drawHist() {
      var el = $('wi-chart'); if (!el || !D) return;
      var g = groupById(D, st.group);
      $('wi-chart-title').textContent = (g ? (g.id === 'world' ? 'Every market combined' : g.name) : '') + ': breadth since 1995';
      el.innerHTML = histSvg(D, st.group, { from: st.from, width: width(el) });
      $('wi-tip').innerHTML = tipAt(D, st.group, st.from, 1);
      doc.querySelectorAll('[data-wi-pick]').forEach(function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-wi-pick') === st.group)); });
      doc.querySelectorAll('[data-wi-span]').forEach(function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-wi-span') === st.from)); });
    }
    function drawTable() {
      $('wi-markets').innerHTML = marketsTable(D, st.tier);
      doc.querySelectorAll('[data-wi-tier]').forEach(function (b) { b.setAttribute('aria-pressed', String(b.getAttribute('data-wi-tier') === st.tier)); });
    }
    function drawMarket() {
      var box = $('wi-mkt'); if (!box || !st.mkt) return;
      box.hidden = false;
      $('wi-mkt-title').textContent = st.mkt.name + ' (' + st.mkt.sym + ') since 1995';
      $('wi-mkt-open').setAttribute('href', '/chart.html#s=' + encodeURIComponent(st.mkt.sym));
      var draw = function () { $('wi-mkt-chart').innerHTML = marketSvg(HD, st.mkt.sym, { width: width($('wi-mkt-chart')) }); };
      if (HD) return draw();
      $('wi-mkt-chart').innerHTML = '<p class="ws-note">Reading the weekly history…</p>';
      fetchJson(win, '/data/world-indices/history.json').then(function (h) { HD = h; draw(); }).catch(function () { $('wi-mkt-chart').innerHTML = '<p class="ws-note ws-warn">The weekly history could not be read.</p>'; });
    }
    function render() {
      var h = D.head || {}, cov = D.coverage || {};
      $('wi-status').innerHTML = 'Closes up to <b>' + day(h.as_of) + '</b>. ' + (cov.markets || 0) + ' national stock markets (' + ['DM', 'EM', 'FM'].map(function (t) { return (D.markets || []).filter(function (m) { return m.sym && m.tier === t; }).length + ' ' + TIER[t].toLowerCase(); }).join(', ') + '), each in its own currency, rated every Friday since 1995. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
      $('wi-board').innerHTML = breadthBoard(D);
      $('wi-tiles').innerHTML = tilesHtml(D);
      $('wi-picks').innerHTML = (D.groups || []).slice().sort(function (a, b) { return (a.id === 'world' ? -1 : 0) - (b.id === 'world' ? -1 : 0); }).map(function (g) { return '<button type="button" class="ws-btn" data-wi-pick="' + esc(g.id) + '" aria-pressed="false">' + esc(g.id === 'world' ? 'Every market' : g.short) + '</button>'; }).join('');
      drawHist(); drawTable();
      $('wi-singles').innerHTML = singlesTable(D);
      $('wi-states').innerHTML = stateLists(D);
      $('wi-movers').innerHTML = moversHtml(D);
      $('wi-test').innerHTML = testBlock(D);
      $('wi-sources').innerHTML = sourcesHtml(D);
    }
    doc.addEventListener('click', function (e) {
      var t = e.target.closest ? e.target.closest('[data-wi-pick],[data-wi-span],[data-wi-tier],[data-wi-mkt],[data-wi-group]') : null; if (!t || !D) return;
      if (t.hasAttribute('data-wi-pick')) { st.group = t.getAttribute('data-wi-pick'); drawHist(); }
      else if (t.hasAttribute('data-wi-group')) { st.group = t.getAttribute('data-wi-group'); drawHist(); var s = $('s-line'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
      else if (t.hasAttribute('data-wi-span')) { st.from = t.getAttribute('data-wi-span'); drawHist(); }
      else if (t.hasAttribute('data-wi-tier')) { st.tier = t.getAttribute('data-wi-tier'); drawTable(); }
      else if (t.hasAttribute('data-wi-mkt')) { st.mkt = { sym: t.getAttribute('data-wi-mkt'), name: t.getAttribute('data-wi-mname') }; drawMarket(); var b = $('wi-mkt'); if (b && b.scrollIntoView) b.scrollIntoView({ behavior: 'smooth', block: 'nearest' }); }
    });
    doc.addEventListener('mousemove', function (e) {
      var r = e.target; if (!D || !r || !r.classList || !r.classList.contains('wi-hit')) return;
      var svg = r.ownerSVGElement, box = svg.getBoundingClientRect(), vw = +r.getAttribute('data-vw'), l = +r.getAttribute('data-l'), w = +r.getAttribute('data-w');
      var x = (e.clientX - box.left) * vw / box.width, frac = Math.max(0, Math.min(1, (x - l) / w));
      var cur = svg.querySelector('.wi-cur'); if (cur) { cur.setAttribute('x1', x); cur.setAttribute('x2', x); cur.setAttribute('visibility', 'visible'); }
      $('wi-tip').innerHTML = tipAt(D, st.group, st.from, frac);
    });
    var tmr; win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (D) { drawHist(); if (st.mkt) drawMarket(); } }, 200); });
    fetchJson(win, '/data/world-indices.json').then(function (d) { D = d; render(); }).catch(function (e) { $('wi-status').innerHTML = '<span class="ws-warn">The world indices document could not be read (' + esc(e && e.message) + ').</span>'; });
  }

  function fetchJson(win, path) {
    var tries = [path + '?t=' + Date.now(), 'https://justhodl.ai' + path + '?t=' + Date.now()];
    function go(k) { return win.fetch(tries[k], { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).catch(function (e) { if (k + 1 < tries.length) return go(k + 1); throw e; }); }
    return go(0);
  }

  return { VERSION: VERSION, STATES: STATES, labelOf: labelOf, stackBar: stackBar, breadthBoard: breadthBoard, tilesHtml: tilesHtml, histSvg: histSvg, tipAt: tipAt,
           marketsTable: marketsTable, singlesTable: singlesTable, moversHtml: moversHtml, stateLists: stateLists, testBlock: testBlock, sourcesHtml: sourcesHtml, marketSvg: marketSvg, spark: spark, mount: mount };
});
