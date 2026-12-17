/* jh-surprise.js 1.0.0: the economic surprise page (economic-surprise.html) over justhodl-surprise-index's
 * data/surprise-index.json.
 *
 * Khalid, 2026-12-12: "Keep working on features and ideas from bloomberg or top platforms". Bloomberg terminals and
 * Citigroup publish economic surprise indices: is the data coming in better or worse than economists expected? This
 * page shows, for the United States first, then the world and every country with enough releases:
 *   - the growth surprise line since mid 2015 (above +20 beating, below -20 missing), the inflation surprise line, and
 *     for the US the 10-year yield's change over the same 13 weeks, the comparison desks watch;
 *   - a board of every country, leaders first after the United States and the world;
 *   - which parts of the US economy are beating or missing, the biggest beats and misses of the month, and every
 *     release of the last three weeks with actual, consensus and the scaled surprise;
 *   - what the line has meant for the S&P 500 over the next 13 weeks.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHSurprise = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var C = { good: '#5cc8a8', bad: '#e07a6a', hot: '#d9a14a', cool: '#8fb3e8', line: '#e8e2d4', infl: '#d9a14a', grid: '#2B2820', band: '#5a5444', ten: '#8fb3e8' };
  var BAND = 20;

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function shortDay(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function idx(v) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(0) : '–'; }
  function chg(a, b) { return isNum(a) && isNum(b) ? sgn(a - b) + Math.abs(a - b).toFixed(0) : '–'; }
  function tone(v) { return !isNum(v) ? '' : v >= BAND ? 'good' : v <= -BAND ? 'bad' : 'mid'; }
  function bandWord(v) { return !isNum(v) ? '' : v >= BAND ? 'beating' : v <= -BAND ? 'missing' : 'in line'; }
  function inflWord(v) { return !isNum(v) ? '' : v >= BAND ? 'hotter than expected' : v <= -BAND ? 'cooler than expected' : 'in line'; }
  function num(v, u) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v), d = a >= 1000 ? 0 : a >= 100 ? 1 : a >= 10 ? 1 : 2;
    var s = v.toLocaleString('en-US', { minimumFractionDigits: 0, maximumFractionDigits: d });
    return s + (u ? (u === '%' ? '%' : ' ' + u) : '');
  }
  function nameOf(D, c) { return c === 'WORLD' ? 'World' : ((D.names || {})[c] || c); }

  function seriesFor(D, c) { var s = ((D.history || {}).series || {})[c] || {}; return { g: s.g || [], i: s.i || [] }; }

  function spark(vals, w, h) {
    w = w || 120; h = h || 26;
    var v = (vals || []).filter(isNum); if (v.length < 4) return '';
    var lo = Math.min(-BAND, Math.min.apply(null, v)), hi = Math.max(BAND, Math.max.apply(null, v)), n = vals.length;
    var X = function (i) { return 1 + (w - 2) * i / (n - 1); }, Y = function (x) { return 1 + (h - 2) * (1 - (x - lo) / (hi - lo)); };
    var d = '', pen = false;
    vals.forEach(function (x, i) { if (isNum(x)) { d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ',' + Y(x).toFixed(1); pen = true; } else pen = false; });
    var last = v[v.length - 1];
    return '<svg class="si-spark" width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + ' ' + h + '" aria-hidden="true"><line x1="0" x2="' + w + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#3A3628"/>' +
      '<path d="' + d + '" fill="none" stroke="' + (last >= BAND ? C.good : last <= -BAND ? C.bad : C.line) + '" stroke-width="1.3"/></svg>';
  }

  /* The main chart: growth surprise line, the inflation line if asked, and for the US the 10-year yield's 13-week change. */
  function lineSvg(D, opts) {
    opts = opts || {};
    var c = opts.country || 'US', from = opts.from || '0000', W = opts.width || 980;
    var days = (D.history || {}).days || [], s = seriesFor(D, c);
    var keep = []; days.forEach(function (d, i) { if (d >= from) keep.push(i); });
    if (keep.length < 8) return '<p class="ws-note">Not enough weeks for this country yet.</p>';
    var ten = (D.history || {}).ten_year_13w || [];
    var withTen = c === 'US' && opts.ten !== false && ten.some(isNum);
    var L = 46, R = 70, top = 12, mainH = 250, gap = withTen ? 30 : 0, botH = withTen ? 86 : 0, H = top + mainH + gap + botH + 22;
    var g = keep.map(function (i) { return s.g[i]; }), inf = keep.map(function (i) { return s.i[i]; });
    var showInf = opts.inflation !== false && inf.some(isNum);
    var all = g.concat(showInf ? inf : []).filter(isNum);
    var hi = Math.max(60, Math.ceil(Math.max.apply(null, all.concat([0])) / 20) * 20), lo = Math.min(-60, Math.floor(Math.min.apply(null, all.concat([0])) / 20) * 20);
    var n = keep.length, X = function (k) { return L + (W - L - R) * k / (n - 1); }, Y = function (v) { return top + mainH * (1 - (v - lo) / (hi - lo)); };
    var out = ['<svg class="si-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Economic surprise index, ' + esc(nameOf(D, c)) + '">'];
    out.push('<rect x="' + L + '" y="' + Y(hi).toFixed(1) + '" width="' + (W - L - R) + '" height="' + (Y(BAND) - Y(hi)).toFixed(1) + '" fill="rgba(92,200,168,0.06)"/>');
    out.push('<rect x="' + L + '" y="' + Y(-BAND).toFixed(1) + '" width="' + (W - L - R) + '" height="' + (Y(lo) - Y(-BAND)).toFixed(1) + '" fill="rgba(224,122,106,0.06)"/>');
    for (var t = lo; t <= hi; t += (hi - lo > 200 ? 40 : 20)) {
      out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(t).toFixed(1) + '" y2="' + Y(t).toFixed(1) + '" stroke="' + (t === 0 ? '#6a6455' : C.grid) + '"/>');
      out.push('<text x="' + (L - 6) + '" y="' + (Y(t) + 4).toFixed(1) + '" text-anchor="end" class="si-ax">' + idx(t) + '</text>');
    }
    [BAND, -BAND].forEach(function (b) { out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(b).toFixed(1) + '" y2="' + Y(b).toFixed(1) + '" stroke="' + C.band + '" stroke-dasharray="4 4"/>'); });
    out.push('<text x="' + (L + 6) + '" y="' + (Y(BAND) - 5).toFixed(1) + '" class="si-ax">beating expectations</text><text x="' + (L + 6) + '" y="' + (Y(-BAND) + 14).toFixed(1) + '" class="si-ax">missing expectations</text>');
    function path(vals, color, width, dash) {
      var d = '', pen = false;
      vals.forEach(function (v, k) { if (isNum(v)) { d += (pen ? 'L' : 'M') + X(k).toFixed(1) + ',' + Y(v).toFixed(1); pen = true; } else pen = false; });
      return d ? '<path d="' + d + '" fill="none" stroke="' + color + '" stroke-width="' + width + '"' + (dash ? ' stroke-dasharray="' + dash + '"' : '') + ' stroke-linejoin="round"/>' : '';
    }
    if (showInf) out.push(path(inf, C.infl, 1.4, '5 3'));
    out.push(path(g, C.line, 2));
    function endLabel(vals, cls, dy) {
      var k = vals.length - 1; while (k > 0 && !isNum(vals[k])) k--;
      if (!isNum(vals[k])) return '';
      return '<circle cx="' + X(k).toFixed(1) + '" cy="' + Y(vals[k]).toFixed(1) + '" r="3" fill="' + (cls === 'g' ? C.line : C.infl) + '"/><text x="' + (X(k) + 6).toFixed(1) + '" y="' + (Y(vals[k]) + 4 + dy).toFixed(1) + '" class="si-val' + (cls === 'g' ? '' : ' si-val-i') + '">' + idx(vals[k]) + '</text>';
    }
    var lg = g[g.length - 1], li = inf[inf.length - 1], apart = !isNum(lg) || !isNum(li) || Math.abs(Y(lg) - Y(li)) > 14;
    out.push(endLabel(g, 'g', apart ? 0 : (lg >= li ? -6 : 6)));
    if (showInf) out.push(endLabel(inf, 'i', apart ? 0 : (lg >= li ? 8 : -8)));
    if (withTen) {
      var tv = keep.map(function (i) { return isNum(ten[i]) ? ten[i] * 100 : null; }), b0 = top + mainH + gap;
      var tvv = tv.filter(isNum), th = Math.max(50, Math.max.apply(null, tvv.concat([0]))), tl = Math.min(-50, Math.min.apply(null, tvv.concat([0])));
      var YB = function (v) { return b0 + botH * (1 - (v - tl) / (th - tl)); }, z = YB(0), bw = Math.max((W - L - R) / n - 0.4, 0.6);
      out.push('<text x="' + L + '" y="' + (b0 - 8) + '" class="si-ax">10-year Treasury yield, change over the last 13 weeks (basis points)</text>');
      tv.forEach(function (v, k) { if (!isNum(v)) return; var y = YB(v); out.push('<rect x="' + (X(k) - bw / 2).toFixed(1) + '" y="' + Math.min(y, z).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(Math.abs(z - y), 0.5).toFixed(1) + '" fill="' + C.ten + '" opacity="0.55"/>'); });
      out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + z.toFixed(1) + '" y2="' + z.toFixed(1) + '" stroke="#6a6455"/>');
      [tl, th].forEach(function (q) { out.push('<text x="' + (L - 6) + '" y="' + (YB(q) + 4).toFixed(1) + '" text-anchor="end" class="si-ax">' + sgn(q) + Math.abs(q).toFixed(0) + '</text>'); });
    }
    var years = {}, step = n > 300 ? 2 : 1;
    keep.forEach(function (i, k) { var y = days[i].slice(0, 4); if (!years[y] && days[i].slice(5, 7) === '01') { years[y] = 1; if (+y % step === 0) out.push('<text x="' + X(k).toFixed(1) + '" y="' + (H - 4) + '" text-anchor="middle" class="si-ax">' + y + '</text>'); } });
    if (n <= 60) [0, Math.floor(n / 2), n - 1].forEach(function (k) { out.push('<text x="' + X(k).toFixed(1) + '" y="' + (H - 4) + '" text-anchor="' + (k === 0 ? 'start' : k === n - 1 ? 'end' : 'middle') + '" class="si-ax">' + shortDay(days[keep[k]]) + ' ' + days[keep[k]].slice(2, 4) + '</text>'); });
    out.push('<line class="si-cur" x1="0" x2="0" y1="' + top + '" y2="' + (top + mainH + gap + botH) + '" stroke="#b5ad99" stroke-width="0.8" style="display:none"/></svg>');
    return out.join('');
  }

  function boardTable(D) {
    var rows = D.board || [];
    if (!rows.length) return '<p class="ws-note">No countries yet.</p>';
    var h = '<table class="ws-table"><thead><tr><th class="l">Economy</th><th>Growth surprise</th><th class="l">Reading</th><th>4 weeks ago</th><th>13 weeks ago</th><th>A year ago</th><th>Inflation surprise</th><th class="l">Last 52 weeks</th><th>Releases (2 years)</th></tr></thead><tbody>';
    rows.forEach(function (b) {
      h += '<tr class="' + (b.code === 'US' || b.code === 'WORLD' ? 'si-pin' : '') + '"><td class="l"><button type="button" class="si-name" data-si-country="' + esc(b.code) + '">' + esc(b.code === 'WORLD' ? 'World' : b.name) + '</button></td>' +
        '<td class="si-' + tone(b.growth) + '"><b>' + idx(b.growth) + '</b></td><td class="l">' + (b.band ? '<span class="si-chip si-' + tone(b.growth) + '">' + esc(bandWord(b.growth)) + '</span>' : '') + '</td>' +
        '<td>' + idx(b.growth_4w) + '</td><td>' + idx(b.growth_13w) + '</td><td>' + idx(b.growth_52w) + '</td>' +
        '<td class="' + (isNum(b.inflation) ? (b.inflation >= BAND ? 'si-hot' : b.inflation <= -BAND ? 'si-cool' : '') : 'si-dim') + '">' + idx(b.inflation) + '</td>' +
        '<td class="l">' + spark(b.spark) + '</td><td>' + (isNum(b.releases_2y) ? b.releases_2y.toLocaleString('en-US') : '–') + '</td></tr>';
    });
    return h + '</tbody></table>';
  }

  function familyBlock(D) {
    var f = (D.families_us || []).filter(function (x) { return isNum(x.now) || isNum(x.then); });
    if (!f.length) return '';
    f.sort(function (a, b) { return (isNum(b.now) ? b.now : -999) - (isNum(a.now) ? a.now : -999); });
    var max = Math.max(60, Math.max.apply(null, f.map(function (x) { return Math.max(Math.abs(x.now || 0), Math.abs(x.then || 0)); })));
    return '<table class="ws-table si-fam"><thead><tr><th class="l">Part of the US economy</th><th>Now</th><th class="si-barcell l">Missing ← → beating</th><th>13 weeks ago</th></tr></thead><tbody>' + f.map(function (x) {
      var w = isNum(x.now) ? Math.min(50, 50 * Math.abs(x.now) / max) : 0;
      var bar = isNum(x.now) ? '<span class="si-axis"><span class="si-fbar" style="' + (x.now >= 0 ? 'left:50%;' : 'left:' + (50 - w).toFixed(1) + '%;') + 'width:' + w.toFixed(1) + '%;background:' + (x.now >= 0 ? C.good : C.bad) + '"></span></span>' : '';
      return '<tr><td class="l">' + esc(x.family) + '</td><td class="si-' + tone(x.now) + '"><b>' + idx(x.now) + '</b></td><td class="l si-barcell">' + bar + '</td><td>' + idx(x.then) + '</td></tr>';
    }).join('') + '</tbody></table>';
  }

  function zCell(z, kind) {
    if (!isNum(z)) return '<td class="si-dim" title="Too few earlier releases of this figure to judge its surprise">new</td>';
    var cls = kind === 'inflation' ? (z > 0.5 ? 'si-hot' : z < -0.5 ? 'si-cool' : '') : (z > 0.5 ? 'si-good' : z < -0.5 ? 'si-bad' : '');
    var w = Math.min(100, Math.abs(z) / 3 * 100);
    return '<td class="' + cls + '"><span class="si-z">' + sgn(z) + Math.abs(z).toFixed(1) + '</span><span class="si-zbar"><i style="width:' + w.toFixed(0) + '%"></i></span></td>';
  }

  function moversTable(D, which) {
    var m = ((D.movers || {})[which]) || {};
    function rows(list, title) {
      if (!list || !list.length) return '<h3 class="ws-h4">' + title + '</h3><p class="ws-note">None this month.</p>';
      return '<h3 class="ws-h4">' + title + '</h3><div class="ws-scroll"><table class="ws-table"><thead><tr>' + (which === 'world' ? '<th class="l">Economy</th>' : '') + '<th class="l">Release</th><th class="l">Day</th><th>Actual</th><th>Consensus</th><th>Surprise</th></tr></thead><tbody>' +
        list.map(function (r) { return '<tr>' + (which === 'world' ? '<td class="l">' + esc(nameOf(D, r.c)) + '</td>' : '') + '<td class="l">' + esc(r.name) + '</td><td class="l">' + shortDay(r.d) + '</td><td>' + num(r.a, r.u) + '</td><td>' + num(r.e, r.u) + '</td>' + zCell(r.z, 'growth') + '</tr>'; }).join('') + '</tbody></table></div>';
    }
    return '<div class="ws-two"><div>' + rows(m.beats, 'Biggest beats, last 30 days') + '</div><div>' + rows(m.misses, 'Biggest misses, last 30 days') + '</div></div>';
  }

  function recentRows(D, f) {
    f = f || {};
    var list = (D.recent || []).filter(function (r) {
      if (f.country && f.country !== 'ALL' && r.c !== f.country) return false;
      if (f.kind && f.kind !== 'all' && r.kind !== f.kind) return false;
      if (f.high && r.impact !== 'High') return false;
      return true;
    });
    // newest day first; within a day the United States first, then by size of the surprise
    list.sort(function (a, b) { return a.d < b.d ? 1 : a.d > b.d ? -1 : (a.c === 'US' ? 0 : 1) - (b.c === 'US' ? 0 : 1) || Math.abs(b.z || 0) - Math.abs(a.z || 0); });
    return list;
  }
  function recentTable(D, f, limit) {
    var list = recentRows(D, f), shown = list.slice(0, limit || 150);
    if (!list.length) return '<p class="ws-note">No releases match.</p>';
    var h = '<table class="ws-table"><thead><tr><th class="l">Day</th><th class="l">Economy</th><th class="l">Release</th><th>Actual</th><th>Consensus</th><th>Previous</th><th>Surprise</th><th class="l">Impact</th></tr></thead><tbody>';
    shown.forEach(function (r) {
      h += '<tr><td class="l">' + shortDay(r.d) + (r.t ? ' <span class="si-dim">' + esc(r.t) + '</span>' : '') + '</td><td class="l">' + esc(nameOf(D, r.c)) + '</td><td class="l si-ev" title="' + esc(r.event) + '">' + esc(r.name) +
        (r.kind === 'inflation' ? ' <span class="si-chip si-hot">prices</span>' : '') + '</td><td><b>' + num(r.a, r.u) + '</b></td><td>' + num(r.e, r.u) + '</td><td class="si-dim">' + num(r.p, r.u) + '</td>' + zCell(r.z, r.kind) + '<td class="l si-dim">' + esc(r.impact) + '</td></tr>';
    });
    h += '</tbody></table>';
    if (list.length > shown.length) h += '<div class="ws-row" style="padding:8px"><button type="button" class="ws-btn" data-si-more="1">Show all ' + list.length + '</button></div>';
    return h;
  }

  function testBlock(D) {
    var t = D.test;
    if (!t || !t.spx_next_13w) return '<p class="ws-note">The test needs the S&amp;P 500 history, which did not answer today.</p>';
    var b = t.spx_next_13w.buckets || [];
    function c(v) { return isNum(v) ? (v > 0 ? '+' : '') + v.toFixed(2) : '–'; }
    var mr = (t.mean_reversion || {}).corr, ty = (t.ten_year_same_13w || {}).corr, sp = t.spx_next_13w.corr;
    var h = '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">US growth surprise</th><th>Weeks</th><th>S&amp;P 500, next 13 weeks, average</th><th>Share of times it rose</th></tr></thead><tbody>' +
      b.map(function (x) { return '<tr><td class="l">' + esc(x.range) + '</td><td>' + x.weeks + '</td><td class="' + (isNum(x.avg_pct) ? (x.avg_pct >= 0 ? 'si-good' : 'si-bad') : '') + '">' + (isNum(x.avg_pct) ? sgn(x.avg_pct) + Math.abs(x.avg_pct).toFixed(1) + '%' : '–') + '</td><td>' + (isNum(x.up_share) ? x.up_share + '%' : '–') + '</td></tr>'; }).join('') + '</tbody></table></div>';
    h += '<ul class="ws-rules">' +
      '<li><b>Stocks:</b> the line against the S&amp;P 500\'s next 13 weeks has a correlation of ' + c(sp) + '. ' + (isNum(sp) && Math.abs(sp) < 0.1 ? 'That is close to nothing: on its own the surprise line has not told where stocks go next.' : isNum(sp) && sp < 0 ? 'Negative: strong surprises have tended to come before weaker stretches for stocks, as data catches up with higher expectations.' : 'Positive: stocks have tended to do better after strong surprises.') + '</li>' +
      '<li><b>Pull back to zero:</b> the line\'s level against its own change over the next 13 weeks: ' + c(mr) + '. ' + (isNum(mr) && mr < -0.2 ? 'Strong readings fade and weak ones recover, because economists move their forecasts toward the data. A very high or very low reading says more about the last three months than the next three.' : 'The line has not reliably pulled back toward zero.') + '</li>' +
      '<li><b>The 10-year yield:</b> the line against the yield\'s change over the same 13 weeks: ' + c(ty) + '. ' + (isNum(ty) && ty > 0.2 ? 'They move together: when data beats, yields rise. This is the comparison bond desks watch.' : 'They have not moved closely together.') + '</li>' +
      '</ul><p class="ws-fine">US growth line since mid 2015, weekly. Neighbouring weeks overlap, so the weeks are not independent; treat this as a guide. The surprise is scaled with only earlier releases, so the line uses nothing that was not known on each day.</p>';
    return h;
  }

  function tilesHtml(D) {
    var h = D.head || {}, by = {};
    (D.board || []).forEach(function (b) { by[b.code] = b; });
    var t = [];
    t.push('<div class="ws-tile si-tile-main"><div class="ws-tl">United States, growth surprise</div><div class="ws-tv si-' + tone(h.us_growth) + '">' + idx(h.us_growth) + ' <span class="si-of">' + esc(bandWord(h.us_growth)) + '</span></div><div class="ws-ts">' +
      'A week ago ' + idx(h.us_growth_1w) + ', 4 weeks ago ' + idx(h.us_growth_4w) + ', 13 weeks ago ' + idx(h.us_growth_13w) + '.' +
      (h.us_range && isNum(h.us_range.pct_rank) ? ' Higher than ' + h.us_range.pct_rank + '% of weeks since 2015 (range ' + idx(h.us_range.min) + ' to ' + idx(h.us_range.max) + ').' : '') + '</div></div>');
    t.push('<div class="ws-tile"><div class="ws-tl">United States, inflation surprise</div><div class="ws-tv ' + (isNum(h.us_inflation) ? (h.us_inflation >= BAND ? 'si-hot' : h.us_inflation <= -BAND ? 'si-cool' : '') : '') + '">' + idx(h.us_inflation) + '</div><div class="ws-ts">Prices ' + esc(inflWord(h.us_inflation) || 'not read') + '; 13 weeks ago ' + idx(h.us_inflation_13w) + '.</div></div>');
    t.push('<div class="ws-tile"><div class="ws-tl">World, growth surprise</div><div class="ws-tv si-' + tone(h.world_growth) + '">' + idx(h.world_growth) + '</div><div class="ws-ts">' + esc(bandWord(h.world_growth) || '') + '; the big economies weighted by size.</div></div>');
    ['EU', 'CN', 'JP', 'UK'].forEach(function (c) {
      var b = by[c]; if (!b) return;
      t.push('<div class="ws-tile"><div class="ws-tl">' + esc(b.name) + '</div><div class="ws-tv si-' + tone(b.growth) + '">' + idx(b.growth) + '</div><div class="ws-ts">' + esc(bandWord(b.growth)) + '; 13 weeks ago ' + idx(b.growth_13w) + '</div></div>');
    });
    return t.join('');
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null;
    var st = { country: 'US', from: '0000', inflation: true, movers: 'us', filter: { country: 'ALL', kind: 'all', high: false }, limit: 150 };
    function get(path) {
      return win.fetch('/' + path + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('status ' + r.status); return r.json(); })
        .catch(function () { return win.fetch('https://justhodl.ai/' + path + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error('status ' + r.status); return r.json(); }); });
    }
    function wide(el) { return Math.max(360, Math.floor((el && el.clientWidth) || 900)); }
    function chart() {
      var el = $('si-chart'); if (!el) return;
      el.innerHTML = lineSvg(D, { country: st.country, from: st.from, inflation: st.inflation, width: wide(el) });
      // 2026-12-17 (Khalid: "Add percent change from a year ago to all charts in my system"): the site-wide switch adds
      // Value / YoY chg here; the index crosses zero, so its year-ago view is the change in index points
      try {
        var hd = (D.history || {}).days || [], ss = seriesFor(D, st.country), from = st.from || '0000', ki = [];
        hd.forEach(function (d, i) { if (d >= from) ki.push(i); });
        var svg = el.querySelector('svg');
        if (svg && ki.length >= 8) (win.__jhcmQ = win.__jhcmQ || []).push([el, { svg: svg, x: ki.map(function (i) { return hd[i]; }), series: [ki.map(function (i) { return isNum(ss.g[i]) ? ss.g[i] : null; })], names: ['Growth surprise'], label: nameOf(D, st.country) + ' growth surprise' }]);
      } catch (e) {}
      $('si-chart-title').textContent = nameOf(D, st.country) + ': growth surprise' + (st.inflation && seriesFor(D, st.country).i.some(isNum) ? ' and inflation surprise' : '');
      doc.querySelectorAll('[data-si-pick]').forEach(function (b) { b.setAttribute('aria-pressed', b.getAttribute('data-si-pick') === st.country ? 'true' : 'false'); });
    }
    function picks() {
      var codes = (D.board || []).map(function (b) { return b.code; });
      var first = ['US', 'WORLD', 'EU', 'UK', 'JP', 'CN', 'DE', 'CA', 'AU'].filter(function (c) { return codes.indexOf(c) >= 0; });
      $('si-picks').innerHTML = first.map(function (c) { return '<button type="button" class="ws-btn" data-si-pick="' + c + '" aria-pressed="false">' + esc(c === 'WORLD' ? 'World' : c === 'EU' ? 'Euro area' : nameOf(D, c)) + '</button>'; }).join('') +
        '<select class="ws-btn" id="si-pick-more" aria-label="Another economy"><option value="">More…</option>' + codes.filter(function (c) { return first.indexOf(c) < 0; }).map(function (c) { return '<option value="' + c + '">' + esc(nameOf(D, c)) + '</option>'; }).join('') + '</select>';
      var sel = $('si-f-country');
      sel.innerHTML = '<option value="ALL">Every economy</option>' + codes.filter(function (c) { return c !== 'WORLD'; }).map(function (c) { return '<option value="' + c + '">' + esc(nameOf(D, c)) + '</option>'; }).join('');
    }
    function recent() { $('si-recent').innerHTML = recentTable(D, st.filter, st.limit); $('si-recent-count').textContent = recentRows(D, st.filter).length + ' releases'; }
    function all() {
      var h = D.head || {}, cov = D.coverage || {};
      $('si-tiles').innerHTML = tilesHtml(D);
      $('si-status').innerHTML = '<b>Releases up to ' + day(h.as_of) + '.</b> ' + (cov.releases || 0).toLocaleString('en-US') + ' releases with an actual and a consensus since ' + day(cov.first_release) + ', ' + (cov.series || 0).toLocaleString('en-US') + ' different figures, ' + (cov.countries || 0) + ' economies. ' +
        (isNum(h.us_releases_90d) ? h.us_releases_90d + ' US releases in the last 90 days. ' : '') + 'Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
      picks(); chart();
      $('si-board').innerHTML = boardTable(D);
      $('si-families').innerHTML = familyBlock(D);
      $('si-movers').innerHTML = moversTable(D, st.movers);
      recent();
      $('si-test').innerHTML = testBlock(D);
      $('si-sources').innerHTML = '<p class="ws-note">' + esc(D.source || '') + '.</p><p class="ws-fine">' + esc((D.method || {}).text || '') + '</p><ul class="ws-rules">' + (D.notes || []).map(function (n) { return '<li>' + esc(n) + '</li>'; }).join('') + '</ul>';
    }
    doc.addEventListener('click', function (e) {
      var b = e.target.closest && e.target.closest('button');
      if (!b || !D) return;
      if (b.hasAttribute('data-si-pick')) { st.country = b.getAttribute('data-si-pick'); chart(); return; }
      if (b.hasAttribute('data-si-country')) { st.country = b.getAttribute('data-si-country'); chart(); $('s-line').scrollIntoView({ block: 'start', behavior: 'smooth' }); return; }
      if (b.hasAttribute('data-si-span')) { st.from = b.getAttribute('data-si-span'); b.parentNode.querySelectorAll('[data-si-span]').forEach(function (x) { x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); }); chart(); return; }
      if (b.hasAttribute('data-si-infl')) { st.inflation = !st.inflation; b.setAttribute('aria-pressed', st.inflation ? 'true' : 'false'); chart(); return; }
      if (b.hasAttribute('data-si-movers')) { st.movers = b.getAttribute('data-si-movers'); b.parentNode.querySelectorAll('button').forEach(function (x) { x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); }); $('si-movers').innerHTML = moversTable(D, st.movers); return; }
      if (b.hasAttribute('data-si-kind')) { st.filter.kind = b.getAttribute('data-si-kind'); b.parentNode.querySelectorAll('[data-si-kind]').forEach(function (x) { x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); }); st.limit = 150; recent(); return; }
      if (b.hasAttribute('data-si-high')) { st.filter.high = !st.filter.high; b.setAttribute('aria-pressed', st.filter.high ? 'true' : 'false'); st.limit = 150; recent(); return; }
      if (b.hasAttribute('data-si-more')) { st.limit = 100000; recent(); }
    });
    doc.addEventListener('change', function (e) {
      if (!D) return;
      if (e.target.id === 'si-f-country') { st.filter.country = e.target.value; st.limit = 150; recent(); }
      if (e.target.id === 'si-pick-more' && e.target.value) { st.country = e.target.value; chart(); }
    });
    var el = $('si-chart');
    if (el) el.addEventListener('mousemove', function (e) {
      var sv = el.querySelector('svg'); if (!sv || !D) return;
      var r = sv.getBoundingClientRect(), vb = sv.viewBox.baseVal, x = (e.clientX - r.left) * vb.width / r.width, L = 46, R = 70;
      var days = D.history.days, keep = []; days.forEach(function (d, i) { if (d >= st.from) keep.push(i); });
      var k = Math.round((x - L) / ((vb.width - L - R) / (keep.length - 1)));
      if (k < 0 || k >= keep.length) return;
      var i = keep[k], s = seriesFor(D, st.country), cur = sv.querySelector('.si-cur'), xx = L + (vb.width - L - R) * k / (keep.length - 1);
      if (cur) { cur.setAttribute('x1', xx); cur.setAttribute('x2', xx); cur.style.display = ''; }
      var ten = (D.history.ten_year_13w || [])[i];
      $('si-tip').innerHTML = '<b>Week to ' + day(days[i]) + '</b><span><i style="background:' + C.line + '"></i>growth <b>' + idx(s.g[i]) + '</b></span>' + (isNum(s.i[i]) ? '<span><i style="background:' + C.infl + '"></i>inflation <b>' + idx(s.i[i]) + '</b></span>' : '') +
        (st.country === 'US' && isNum(ten) ? '<span><i style="background:' + C.ten + '"></i>10-year yield, 13 weeks <b>' + sgn(ten) + Math.abs(ten * 100).toFixed(0) + ' bp</b></span>' : '');
    });
    var rt; win.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { if (D) chart(); }, 150); });
    get('data/surprise-index.json').then(function (d) { D = d; all(); }).catch(function (e) {
      $('si-status').innerHTML = '<span class="ws-warn">The surprise index document could not be read (' + esc(e.message) + ').</span>';
    });
  }

  return { VERSION: VERSION, idx: idx, tone: tone, bandWord: bandWord, num: num, spark: spark, lineSvg: lineSvg, boardTable: boardTable, familyBlock: familyBlock,
    moversTable: moversTable, recentRows: recentRows, recentTable: recentTable, testBlock: testBlock, tilesHtml: tilesHtml, mount: mount };
});
