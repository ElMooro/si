/* jh-trend-turns.js 1.0.0: the trend turns page (trend-turns.html) over justhodl-trend-turns' data/trend-turns.json.
 *
 * Khalid, 2026-12-12: visuals for every engine back to 1996 with the change from a year earlier to catch trend reversals,
 * then "Continue". This page gathers every measure the long view draws and shows, in one place:
 *   - how much of the economy is improving, month by month since 1996, with US recessions and the S&P 500 under it;
 *   - how many measures turned good or bad each month since 1996;
 *   - every turn of the last twelve months, the ones still waiting for three months to hold, and the ones losing steam;
 *   - every measure with a five-year sparkline of its year change; a click opens its long view since 1996.
 * The S&P 500 sits on top of every list.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHTrendTurns = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var C = { good: '#5cc8a8', bad: '#e07a6a', up: '#3987e5', down: '#c98500', line: '#e8e2d4', mkt: '#8fb3e8', dim: '#8a836f', grid: '#2B2820', rec: 'rgba(138,131,111,0.16)', acc: '#F0B429' };
  var THEME_NAMES = { stocks: 'Stocks', tech: 'Technology', growth: 'Growth', industry: 'Industry', labor: 'Jobs', inflation: 'Inflation', ppi: 'Producer prices', housing: 'Housing',
    consumer: 'Consumers', rates: 'Interest rates', curve: 'Yield curve', credit: 'Credit', stress: 'Financial stress', liquidity: 'Liquidity', funding: 'Funding', banks: 'Banks',
    dollar: 'Dollar and currencies', commodities: 'Commodities', metals: 'Metals', energy: 'Energy', crypto: 'Crypto', trade: 'Trade', freight: 'Freight', fiscal: 'Government finances',
    recession: 'Recession gauges', world: 'World', europe: 'Europe', asia: 'Asia', sectors: 'Sectors', earnings: 'Earnings', bonds: 'Bonds', uncertainty: 'Uncertainty', other: 'Other' };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function label(m) { return m ? MONTHS[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4) : '–'; }
  function addMonths(m, k) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) - 1 + k; y += Math.floor(mo / 12); mo = ((mo % 12) + 12) % 12; return y + '-' + (mo < 9 ? '0' : '') + (mo + 1); }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function pct(v, d) { return isNum(v) ? v.toFixed(d == null ? 0 : d) + '%' : '–'; }

  /* the change from a year earlier, written the way the long view writes it */
  function ycText(m, v) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v);
    if (m.how === 'pct') return sgn(v) + a.toFixed(a >= 100 ? 0 : 1) + '%';
    if (m.unit === '%' || m.unit === 'pp' || m.unit === 'pts') return sgn(v) + a.toFixed(2) + ' pts';
    var L = (typeof self !== 'undefined' && self.JHLongHistory) || null;
    if (L && (m.unit === '$M' || m.unit === '$B' || m.unit === 'k' || m.unit === 'n')) return sgn(v) + L.levelText(m, a);
    return sgn(v) + a.toFixed(a >= 10 ? 1 : 2);
  }
  /* green when the move is good news, red when bad; blue and gold when a rise is neither */
  function toneOf(m, up) {
    if (m.bad === 'none') return up ? 'up' : 'down';
    var good = m.bad === 'up' ? !up : up;
    return good ? 'good' : 'bad';
  }
  function turnWords(t) { return 'crossed ' + (t.dir === 'up' ? 'above' : 'below') + ' zero'; }
  function stateWords(m) {
    if (m.stale) return 'stopped updating';
    if (m.state === 'waiting') return 'crossed zero ' + label(m.cross) + ', waiting for three months to hold';
    if (m.state === 'losing_steam') return 'year change ' + (m.yc > 0 ? 'above' : 'below') + ' zero but moving back for ' + m.run + ' months';
    if (m.state === 'gaining') return 'still on the bad side but improving for ' + m.run + ' months';
    return isNum(m.yc) ? 'year change ' + (m.yc > 0 ? 'above' : 'below') + ' zero, ' + (m.dir ? m.dir + (m.run > 1 ? ' for ' + m.run + ' months' : '') : 'steady') : '';
  }
  function sortSpxFirst(rows) {
    return rows.slice().sort(function (a, b) { return (a.key === 'spx' ? 0 : 1) - (b.key === 'spx' ? 0 : 1); });
  }

  /* ---- small pictures ---------------------------------------------------------------------------------------------- */
  function spark(m, w, h) {
    w = w || 120; h = h || 26;
    var v = (m.spark || []).filter(isNum);
    if (v.length < 3) return '';
    var lo = Math.min(0, Math.min.apply(null, v)), hi = Math.max(0, Math.max.apply(null, v));
    if (hi === lo) hi = lo + 1;
    var n = m.spark.length, bw = w / n, z = h * (hi / (hi - lo)), out = ['<svg class="tt-spark" viewBox="0 0 ' + w + ' ' + h + '" width="' + w + '" height="' + h + '" aria-hidden="true">'];
    m.spark.forEach(function (x, i) {
      if (!isNum(x)) return;
      var y = h * (1 - (x - lo) / (hi - lo)), t = toneOf(m, x > 0);
      out.push('<rect x="' + (i * bw).toFixed(1) + '" y="' + Math.min(y, z).toFixed(1) + '" width="' + Math.max(bw - 0.4, 0.6).toFixed(1) + '" height="' + Math.max(Math.abs(z - y), 0.6).toFixed(1) + '" fill="' + C[t] + '"/>');
    });
    out.push('<line x1="0" x2="' + w + '" y1="' + z.toFixed(1) + '" y2="' + z.toFixed(1) + '" stroke="#6a6455" stroke-width="0.6"/></svg>');
    return out.join('');
  }

  function avg3(rows, f) {
    return rows.map(function (r, i) {
      var xs = [rows[i - 2], rows[i - 1], r].filter(function (x) { return x && isNum(x[f]); }).map(function (x) { return x[f]; });
      return xs.length === 3 ? xs.reduce(function (a, b) { return a + b; }, 0) / 3 : null;
    });
  }

  /* how much of the economy is improving since 1996, the markets beside it, and the S&P 500's year change under it */
  function breadthSvg(D, opts) {
    opts = opts || {};
    var W = opts.width || 980, H = 380, L = 44, R = 64, top = 10, mainH = 220, gap = 26, botH = 90;
    var head = D.head || {}, last = head.month;
    var rows = (D.breadth || []).filter(function (r) { return r.m >= (opts.from || '1996-01') && (!last || r.m <= last); });
    if (rows.length < 12) return '';
    var n = rows.length, X = function (i) { return L + (W - L - R) * (i / (n - 1)); };
    var Y = function (v) { return top + mainH * (1 - v / 100); };
    var out = ['<svg class="tt-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Share of the economy improving since ' + rows[0].m.slice(0, 4) + '">'];
    // recessions
    var s = -1;
    rows.forEach(function (r, i) {
      if (r.rec && s < 0) s = i;
      if ((!r.rec || i === n - 1) && s >= 0) { var e = r.rec ? i : i - 1; out.push('<rect x="' + X(s).toFixed(1) + '" y="' + top + '" width="' + Math.max(X(e) - X(s), 2).toFixed(1) + '" height="' + (mainH + gap + botH) + '" fill="' + C.rec + '"/>'); s = -1; }
    });
    // grid, bands at 35 and 65
    [0, 35, 50, 65, 100].forEach(function (t) {
      out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(t).toFixed(1) + '" y2="' + Y(t).toFixed(1) + '" stroke="' + (t === 35 || t === 65 ? '#5a5444' : C.grid) + '" stroke-dasharray="' + (t === 35 || t === 65 ? '4 4' : '') + '"/>');
      out.push('<text x="' + (L - 6) + '" y="' + (Y(t) + 4).toFixed(1) + '" text-anchor="end" class="tt-ax">' + t + '%</text>');
    });
    out.push('<text x="' + (L + 4) + '" y="' + (Y(65) - 4).toFixed(1) + '" class="tt-ax">strong</text><text x="' + (L + 4) + '" y="' + (Y(35) + 13).toFixed(1) + '" class="tt-ax">weak</text>');
    function path(vals, color, width, dash) {
      var d = '', pen = false;
      vals.forEach(function (v, i) { if (isNum(v)) { d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ',' + Y(v).toFixed(1); pen = true; } else pen = false; });
      return d ? '<path d="' + d + '" fill="none" stroke="' + color + '" stroke-width="' + width + '"' + (dash ? ' stroke-dasharray="' + dash + '"' : '') + ' stroke-linejoin="round"/>' : '';
    }
    out.push(path(rows.map(function (r) { return r.econ; }), 'rgba(232,226,212,0.25)', 1));
    if (opts.markets) out.push(path(avg3(rows, 'markets'), C.mkt, 1.4, '5 3'));
    var a3 = avg3(rows, 'econ');
    out.push(path(a3, C.line, 2));
    var li = n - 1; while (li > 0 && !isNum(a3[li])) li--;
    var raw = rows[li] && rows[li].econ;
    if (isNum(raw)) out.push('<circle cx="' + X(li).toFixed(1) + '" cy="' + Y(raw).toFixed(1) + '" r="3" fill="' + C.line + '"/><text x="' + (X(li) + 6).toFixed(1) + '" y="' + (Y(raw) - 6).toFixed(1) + '" class="tt-val">' + raw.toFixed(0) + '%</text>' +
      (isNum(a3[li]) ? '<text x="' + (X(li) + 6).toFixed(1) + '" y="' + (Y(raw) + 9).toFixed(1) + '" class="tt-ax">avg ' + a3[li].toFixed(0) + '</text>' : ''));
    // S&P 500 year change underneath
    var spx = {}; (D.breadth || []).forEach(function (r) { if (isNum(r.spx)) spx[r.m] = r.spx; });
    var yc = rows.map(function (r) { var p = spx[addMonths(r.m, -12)]; return isNum(p) && isNum(spx[r.m]) && p > 0 ? (spx[r.m] / p - 1) * 100 : null; });
    var b0 = top + mainH + gap, vals = yc.filter(isNum), hi = Math.max(10, Math.max.apply(null, vals.concat([0]))), lo = Math.min(-10, Math.min.apply(null, vals.concat([0])));
    var YB = function (v) { return b0 + botH * (1 - (v - lo) / (hi - lo)); }, z = YB(0), bw = Math.max((W - L - R) / n - 0.3, 0.6);
    out.push('<text x="' + L + '" y="' + (b0 - 6) + '" class="tt-ax">S&amp;P 500, change from a year earlier</text>');
    yc.forEach(function (v, i) { if (!isNum(v)) return; var y = YB(v); out.push('<rect x="' + (X(i) - bw / 2).toFixed(1) + '" y="' + Math.min(y, z).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(Math.abs(z - y), 0.5).toFixed(1) + '" fill="' + (v >= 0 ? C.good : C.bad) + '" opacity="0.8"/>'); });
    out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + z.toFixed(1) + '" y2="' + z.toFixed(1) + '" stroke="#6a6455"/>');
    [lo, 0, hi].forEach(function (t) { out.push('<text x="' + (L - 6) + '" y="' + (YB(t) + 4).toFixed(1) + '" text-anchor="end" class="tt-ax">' + (t > 0 ? '+' : '') + t.toFixed(0) + '%</text>'); });
    // years
    var step = n > 240 ? 4 : n > 120 ? 2 : 1;
    rows.forEach(function (r, i) { if (r.m.slice(5) === '01' && (+r.m.slice(0, 4)) % step === 0) out.push('<text x="' + X(i).toFixed(1) + '" y="' + (H - 2) + '" text-anchor="middle" class="tt-ax">' + r.m.slice(0, 4) + '</text>'); });
    out.push('<line class="tt-cur" x1="0" x2="0" y1="' + top + '" y2="' + (b0 + botH) + '" stroke="#b5ad99" stroke-width="0.8" style="display:none"/></svg>');
    return out.join('');
  }

  /* good-news and bad-news turns each month since 1996, summed over the past six months: good up, bad down */
  function turnsSvg(D, opts) {
    opts = opts || {};
    var W = opts.width || 980, H = 200, L = 44, R = 64, top = 10, h = 160;
    var by = {}; (D.turns_by_month || []).forEach(function (t) { by[t.m] = t; });
    var rows = (D.breadth || []).filter(function (r) { return r.m >= (opts.from || '1996-01'); });
    if (rows.length < 12) return '';
    var g = rows.map(function (r, i) { var s = 0; for (var k = 0; k < 6; k++) { var t = by[addMonths(r.m, -k)]; if (t) s += t.good; } return s; });
    var b = rows.map(function (r, i) { var s = 0; for (var k = 0; k < 6; k++) { var t = by[addMonths(r.m, -k)]; if (t) s += t.bad; } return s; });
    var mx = Math.max(4, Math.max.apply(null, g.concat(b))), n = rows.length, X = function (i) { return L + (W - L - R) * (i / (n - 1)); };
    var Y = function (v) { return top + h / 2 - (h / 2) * (v / mx); };
    var out = ['<svg class="tt-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Turns to good and bad news each month">'];
    var s = -1;
    rows.forEach(function (r, i) { if (r.rec && s < 0) s = i; if ((!r.rec || i === n - 1) && s >= 0) { var e = r.rec ? i : i - 1; out.push('<rect x="' + X(s).toFixed(1) + '" y="' + top + '" width="' + Math.max(X(e) - X(s), 2).toFixed(1) + '" height="' + h + '" fill="' + C.rec + '"/>'); s = -1; } });
    function area(vals, sign, color) {
      var d = 'M' + X(0).toFixed(1) + ',' + Y(0).toFixed(1);
      vals.forEach(function (v, i) { d += 'L' + X(i).toFixed(1) + ',' + Y(sign * v).toFixed(1); });
      d += 'L' + X(n - 1).toFixed(1) + ',' + Y(0).toFixed(1) + 'Z';
      return '<path d="' + d + '" fill="' + color + '" opacity="0.75"/>';
    }
    out.push(area(g, 1, C.good), area(b, -1, C.bad));
    out.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#6a6455"/>');
    out.push('<text x="' + (L - 6) + '" y="' + (Y(mx) + 9) + '" text-anchor="end" class="tt-ax">' + mx + '</text><text x="' + (L - 6) + '" y="' + (Y(-mx)) + '" text-anchor="end" class="tt-ax">' + mx + '</text>');
    out.push('<text x="' + (W - R + 6) + '" y="' + (Y(mx / 2) + 4).toFixed(1) + '" class="tt-ax">to good</text><text x="' + (W - R + 6) + '" y="' + (Y(-mx / 2) + 4).toFixed(1) + '" class="tt-ax">to bad</text>');
    var step = n > 240 ? 4 : n > 120 ? 2 : 1;
    rows.forEach(function (r, i) { if (r.m.slice(5) === '01' && (+r.m.slice(0, 4)) % step === 0) out.push('<text x="' + X(i).toFixed(1) + '" y="' + (H - 2) + '" text-anchor="middle" class="tt-ax">' + r.m.slice(0, 4) + '</text>'); });
    out.push('</svg>');
    return out.join('');
  }

  /* ---- tables ------------------------------------------------------------------------------------------------------- */
  function chip(t) { var w = { good: 'good news', bad: 'bad news', up: 'rising', down: 'falling' }[t]; return w ? '<span class="tt-chip tt-' + t + '">' + w + '</span>' : ''; }

  function recentTable(D, months) {
    var byKey = {}; (D.measures || []).forEach(function (m) { byKey[m.key] = m; });
    var rows = (D.recent_turns || []).filter(function (t) { return months == null || t.age <= months; });
    var spx = byKey.spx;
    if (spx && !rows.some(function (t) { return t.key === 'spx'; })) {
      // Khalid's rule: the S&P 500 sits on top of every table, so with no turn of its own in the window it shows its last one.
      rows = [{ key: 'spx', name: spx.name, m: spx.cross, dir: spx.cross_dir, tone: spx.cross ? toneOf(spx, spx.cross_dir === 'up') : 'dim', held: spx.cross_held, last: true }].concat(rows);
    }
    if (rows.length < 2 && !(rows[0] && rows[0].key !== 'spx')) return '<p class="ws-note">None in this window.</p>';
    rows = sortSpxFirst(rows);
    var h = ['<table class="ws-table"><thead><tr><th class="l">Measure</th><th class="l">Turn</th><th class="l">Month</th><th class="l">Held three months</th><th>Year change now</th><th class="l">Five years of year change</th></tr></thead><tbody>'];
    rows.forEach(function (t) {
      var m = byKey[t.key] || {};
      h.push('<tr' + (t.key === 'spx' ? ' class="tt-pin"' : '') + '><td class="l"><button type="button" class="tt-name" data-tt-open="' + esc(t.key) + '">' + esc(t.name) + '</button></td><td class="l">' + (t.m ? chip(t.tone) + ' ' + esc(turnWords(t)) + (t.last ? ' <span class="tt-wait">last turn, none in this window</span>' : '') : '–') + '</td><td class="l">' + label(t.m) + '</td><td class="l">' + (!t.m ? '–' : t.held ? 'yes' : '<span class="tt-wait">waiting</span>') +
        '</td><td class="tt-' + (isNum(m.yc) ? toneOf(m, m.yc > 0) : 'dim') + '">' + ycText(m, m.yc) + '</td><td class="l">' + spark(m) + '</td></tr>');
    });
    h.push('</tbody></table>');
    return h.join('');
  }

  function stateTable(D, state) {
    var rows = sortSpxFirst((D.measures || []).filter(function (m) { return m.key === 'spx' || (m.state === state && !m.stale); }));
    if (!rows.some(function (m) { return m.key !== 'spx'; })) return '<p class="ws-note">None right now.</p>';
    var h = ['<table class="ws-table"><thead><tr><th class="l">Measure</th><th>Year change</th><th class="l">Data month</th><th class="l">What it is doing</th><th class="l">Five years of year change</th></tr></thead><tbody>'];
    rows.forEach(function (m) {
      h.push('<tr' + (m.key === 'spx' ? ' class="tt-pin"' : '') + '><td class="l"><button type="button" class="tt-name" data-tt-open="' + esc(m.key) + '">' + esc(m.name) + '</button></td><td class="tt-' + toneOf(m, m.yc > 0) + '">' + ycText(m, m.yc) + '</td><td class="l">' + label(m.month) + '</td><td class="l tt-why">' + esc(stateWords(m)) + '</td><td class="l">' + spark(m) + '</td></tr>');
    });
    h.push('</tbody></table>');
    return h.join('');
  }

  function boardTable(D, which) {
    var ms = (D.measures || []).filter(function (m) {
      if (m.key === 'spx') return true; // the S&P 500 sits on top whatever the filter
      if (which === 'economy') return !m.market;
      if (which === 'markets') return m.market;
      if (which === 'waiting' || which === 'losing_steam' || which === 'gaining') return m.state === which && !m.stale;
      return true;
    });
    var groups = {}, order = [];
    ms.forEach(function (m) {
      var g = m.key === 'spx' ? '_spx' : ((m.themes || [])[0] || 'other');
      if (g === 'stocks' && m.key !== 'spx') g = 'stocks';
      if (!groups[g]) { groups[g] = []; order.push(g); }
      groups[g].push(m);
    });
    order.sort(function (a, b) { return (a === '_spx' ? -1 : 0) - (b === '_spx' ? -1 : 0); });
    var h = ['<table class="ws-table"><thead><tr><th class="l">Measure</th><th class="l">Data month</th><th>Year change</th><th class="l">Last three months</th><th class="l">Last turn</th><th class="l">Five years of year change</th><th class="l">Since</th></tr></thead><tbody>'];
    order.forEach(function (g) {
      if (g !== '_spx') h.push('<tr class="tt-group"><td class="l" colspan="7">' + esc(THEME_NAMES[g] || g) + '</td></tr>');
      groups[g].forEach(function (m) {
        var mv = m.dir ? (m.dir === 'rising' ? '↑ ' : m.dir === 'falling' ? '↓ ' : '') + m.dir + (m.run > 1 ? ' for ' + m.run + ' months' : '') : '–';
        var mvTone = m.dir === 'rising' ? toneOf(m, true) : m.dir === 'falling' ? toneOf(m, false) : 'dim';
        h.push('<tr' + (m.key === 'spx' ? ' class="tt-pin"' : '') + (m.stale ? ' class="tt-stale"' : '') + '><td class="l"><button type="button" class="tt-name" data-tt-open="' + esc(m.key) + '">' + esc(m.name) + '</button>' + (m.stale ? ' <span class="tt-wait">stopped updating</span>' : '') +
          '</td><td class="l">' + label(m.month) + '</td><td class="tt-' + (isNum(m.yc) ? toneOf(m, m.yc > 0) : 'dim') + '">' + ycText(m, m.yc) + '</td><td class="l tt-' + mvTone + '">' + mv +
          '</td><td class="l">' + (m.cross ? (m.cross_dir === 'up' ? '▲ above ' : '▼ below ') + label(m.cross) + (m.cross_held ? '' : ' (waiting)') : '–') + '</td><td class="l">' + spark(m) + '</td><td class="l ws-ids">' + esc((m.first || '').slice(0, 4)) + '</td></tr>');
      });
    });
    h.push('</tbody></table>');
    return h.join('');
  }

  function testBlock(D) {
    var t = D.test || {}, c = t.corr || {}, h = ['<p class="ws-note">' + esc(t.what || '') + '. ' + esc(t.data || '') + '.</p>'];
    h.push('<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">What the S&amp;P 500 did next</th><th>1996 to 2009</th><th>2010 to 2025</th></tr></thead><tbody>');
    [['6m', 'Link with the next 6 months'], ['12m', 'Link with the next 12 months']].forEach(function (r) {
      var x = c[r[0]] || {};
      h.push('<tr><td class="l">' + r[1] + '</td><td>' + (isNum(x['1996-2009']) ? x['1996-2009'].toFixed(2) : '–') + '</td><td>' + (isNum(x['2010-2025']) ? x['2010-2025'].toFixed(2) : '–') + '</td></tr>');
    });
    var bl = (t.baseline || {})['12m'] || {}, mo = (t.markets_only || {})['12m'] || {};
    h.push('<tr class="tt-sub"><td class="l">For comparison: the S&amp;P 500\'s own last three months, next 12 months</td><td>' + (isNum(bl['1996-2009']) ? bl['1996-2009'].toFixed(2) : '–') + '</td><td>' + (isNum(bl['2010-2025']) ? bl['2010-2025'].toFixed(2) : '–') + '</td></tr>');
    h.push('<tr class="tt-sub"><td class="l">For comparison: markets only (prices, spreads), next 12 months</td><td>' + (isNum(mo['1996-2009']) ? mo['1996-2009'].toFixed(2) : '–') + '</td><td>' + (isNum(mo['2010-2025']) ? mo['2010-2025'].toFixed(2) : '–') + '</td></tr>');
    h.push('</tbody></table></div>');
    h.push('<div class="ws-scroll" style="margin-top:10px"><table class="ws-table"><thead><tr><th class="l">Share of the economy improving</th><th>Months</th><th>S&amp;P 500 next 12 months, average</th><th>Share of times it rose</th></tr></thead><tbody>');
    var cur = (D.head || {}).bucket || {};
    (t.buckets_12m || []).forEach(function (b) {
      h.push('<tr' + (b.range === cur.range ? ' class="tt-pin"' : '') + '><td class="l">' + esc(b.range) + (b.range === cur.range ? ' <span class="tt-wait">now</span>' : '') + '</td><td>' + b.months + '</td><td>' + sgn(b.avg_pct) + Math.abs(b.avg_pct).toFixed(1) + '%</td><td>' + b.up_share + '%</td></tr>');
    });
    h.push('</tbody></table></div><p class="ws-fine">' + esc(t.note || '') + ' A link of 0.2 to 0.3 is modest: a lean, not a forecast.</p>');
    return h.join('');
  }

  /* ---- the page ----------------------------------------------------------------------------------------------------- */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, span = '1996-01', showMkt = false, board = 'all', recentMonths = 6;
    function get(path) {
      return win.fetch('/' + path + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('status ' + r.status); return r.json(); })
        .catch(function () { return win.fetch('https://justhodl.ai/' + path + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error('status ' + r.status); return r.json(); }); });
    }
    function wide(el) { return Math.max(360, Math.floor((el && el.clientWidth) || 900)); }
    function charts() {
      var a = $('tt-breadth'), b = $('tt-turns');
      if (a) a.innerHTML = breadthSvg(D, { width: wide(a), from: span, markets: showMkt });
      if (b) b.innerHTML = turnsSvg(D, { width: wide(b), from: span });
    }
    function tiles() {
      var h = D.head || {}, c = D.counts || {}, bk = h.bucket || {};
      var spx = (D.measures || []).filter(function (m) { return m.key === 'spx'; })[0];
      var t = [];
      if (spx) t.push('<div class="ws-tile"><div class="ws-tl">S&amp;P 500, year change</div><div class="ws-tv tt-' + toneOf(spx, spx.yc > 0) + '">' + ycText(spx, spx.yc) + '</div><div class="ws-ts">' + label(spx.month) + (stateWords(spx) ? '; ' + esc(stateWords(spx)) : '') + '</div></div>');
      t.push('<div class="ws-tile"><div class="ws-tl">Economy improving</div><div class="ws-tv">' + pct(h.econ) + '</div><div class="ws-ts">of ' + (h.n_econ || 0) + ' economic measures in ' + label(h.month) + ' (three months earlier ' + pct(h.econ_3m_ago) + '). ' +
        (bk.range ? 'When it sat at ' + esc(bk.range) + ', the S&amp;P 500 rose ' + bk.up_share + '% of the time over the next year, ' + sgn(bk.avg_pct) + Math.abs(bk.avg_pct).toFixed(1) + '% on average.' : '') + '</div></div>');
      t.push('<div class="ws-tile"><div class="ws-tl">Markets improving</div><div class="ws-tv">' + pct(h.markets) + '</div><div class="ws-ts">of market prices and spreads in ' + label(h.month) + '</div></div>');
      t.push('<div class="ws-tile"><div class="ws-tl">Turns in the last six months</div><div class="ws-tv"><span class="tt-good">' + (c.turned_good || 0) + '</span> <span class="tt-of">good</span> · <span class="tt-bad">' + (c.turned_bad || 0) + '</span> <span class="tt-of">bad</span></div><div class="ws-ts">held three months; ' + (c.turned_neutral || 0) + ' more in yields, currencies and oil</div></div>');
      t.push('<div class="ws-tile"><div class="ws-tl">Waiting and losing steam</div><div class="ws-tv">' + (c.waiting || 0) + ' · ' + (c.losing_steam || 0) + '</div><div class="ws-ts">crossed zero in the last three months · moving back toward zero for three months or more</div></div>');
      $('tt-tiles').innerHTML = t.join('');
      var part = (h.partial || []).filter(function (p) { return p.n_econ; }).map(function (p) { return label(p.m) + ' has ' + p.n_econ + ' measures so far'; });
      $('tt-status').innerHTML = '<b>' + (D.measures_read || 0) + ' of ' + (D.measures_listed || 0) + ' measures read.</b> Latest full month ' + label(h.month) + (part.length ? ' (' + esc(part.join('; ')) + ', so it is not counted yet)' : '') +
        '. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.' + ((D.missing || []).length ? ' <span class="ws-warn">' + D.missing.length + ' series did not answer.</span>' : '');
    }
    function tables() {
      $('tt-recent').innerHTML = recentTable(D, recentMonths);
      $('tt-losing').innerHTML = stateTable(D, 'losing_steam');
      $('tt-gaining').innerHTML = stateTable(D, 'gaining');
      $('tt-board').innerHTML = boardTable(D, board);
      $('tt-test').innerHTML = testBlock(D);
      $('tt-sources').innerHTML = '<p class="ws-note">' + esc(D.source || '') + '. Each measure is the series named on its long view card; the turn rule and colours are the same as on the engine pages.</p>' +
        ((D.missing || []).length ? '<details class="ws-fine"><summary>Series that did not answer today</summary><ul>' + D.missing.map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') + '</ul></details>' : '');
    }
    function openLong(key) {
      var L = win.JHLongHistory, host = $('tt-long');
      if (!L || !L.SERIES[key] || !host) return;
      host.innerHTML = '';
      host.hidden = false;
      var specs = [Object.assign({ key: key }, L.SERIES[key])];
      if (key !== 'spx') specs.unshift(Object.assign({ key: 'spx' }, L.SERIES.spx));
      L.mount(win, host, specs);
      host.scrollIntoView({ block: 'start', behavior: 'smooth' });
    }
    doc.addEventListener('click', function (e) {
      var b = e.target.closest && e.target.closest('button');
      if (!b) return;
      if (b.hasAttribute('data-tt-open')) { openLong(b.getAttribute('data-tt-open')); return; }
      var grp = b.parentNode;
      if (b.hasAttribute('data-tt-span')) { span = b.getAttribute('data-tt-span'); }
      else if (b.hasAttribute('data-tt-mkt')) { showMkt = !showMkt; b.setAttribute('aria-pressed', showMkt ? 'true' : 'false'); charts(); return; }
      else if (b.hasAttribute('data-tt-board')) { board = b.getAttribute('data-tt-board'); $('tt-board').innerHTML = boardTable(D, board); }
      else if (b.hasAttribute('data-tt-recent')) { recentMonths = +b.getAttribute('data-tt-recent'); $('tt-recent').innerHTML = recentTable(D, recentMonths); }
      else return;
      grp.querySelectorAll('button').forEach(function (x) { if (!x.hasAttribute('data-tt-mkt')) x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); });
      charts();
    });
    var chart = $('tt-breadth');
    if (chart) chart.addEventListener('mousemove', function (e) {
      var sv = chart.querySelector('svg'); if (!sv || !D) return;
      var r = sv.getBoundingClientRect(), vb = sv.viewBox.baseVal, x = (e.clientX - r.left) * vb.width / r.width, L = 44, R = 64;
      var rows = (D.breadth || []).filter(function (q) { return q.m >= span && (!D.head.month || q.m <= D.head.month); });
      var i = Math.round((x - L) / ((vb.width - L - R) / (rows.length - 1)));
      if (i < 0 || i >= rows.length) return;
      var q = rows[i], cur = sv.querySelector('.tt-cur'), xx = L + (vb.width - L - R) * (i / (rows.length - 1));
      if (cur) { cur.setAttribute('x1', xx); cur.setAttribute('x2', xx); cur.style.display = ''; }
      $('tt-tip').innerHTML = '<b>' + label(q.m) + '</b><span>economy improving <b>' + pct(q.econ) + '</b></span><span>markets <b>' + pct(q.markets) + '</b></span><span>measures above a year ago, good way <b>' + pct(q.above) + '</b></span>' + (q.rec ? '<span>recession</span>' : '');
    });
    var rt; win.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { if (D) charts(); }, 150); });
    get('data/trend-turns.json').then(function (d) { D = d; tiles(); charts(); tables(); }).catch(function (e) {
      $('tt-status').innerHTML = '<span class="ws-warn">The trend turns document could not be read (' + esc(e.message) + ').</span>';
    });
  }

  return { VERSION: VERSION, ycText: ycText, toneOf: toneOf, spark: spark, breadthSvg: breadthSvg, turnsSvg: turnsSvg, recentTable: recentTable, stateTable: stateTable,
    boardTable: boardTable, testBlock: testBlock, stateWords: stateWords, mount: mount };
});
