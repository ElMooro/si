/* jh-sector-exposure-visuals.js 1.0.0 — heat maps and charts on Sector Exposure Research (sector-tilt.html, #sx).
   Khalid, 2026-12-16: "Sector exposure Research needs visuals and heatmaps."
   Reads data/sector-exposure.json (justhodl-sector-exposure, daily 23:05 UTC): the S&P 500 (SPY) and the 11 sectors,
   weights from the S&P 500 market map, day to 10 years, years since 1996, the 12-month lead over the S&P 500 month by
   month since 1996, rotation, correlation and risk. The S&P 500 is the first row of every table, leaders next.
   Additive: the page's own research section and exposure form stay as they are; this module reads the form's inputs. */
(function (root) {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var DOC = 'data/sector-exposure.json';
  var WIN = ['d', 'w', 'm', 'q', 'h', 'ytd', 'y', 'y3', 'y5', 'y10'];
  var WN = { d: 'Day', w: 'Week', m: 'Month', q: '3 months', h: '6 months', ytd: 'Year to date', y: 'Year', y3: '3 years', y5: '5 years', y10: '10 years' };
  var WS = { d: '1D', w: '1W', m: '1M', q: '3M', h: '6M', ytd: 'YTD', y: '1Y', y3: '3Y', y5: '5Y', y10: '10Y' };
  var SPAN = { d: 2, w: 4, m: 7, q: 12, h: 18, ytd: 25, y: 25, y3: 50, y5: 70, y10: 120 };
  var XSPAN = { d: 1.5, w: 3, m: 5, q: 8, h: 12, ytd: 15, y: 15, y3: 30, y5: 45, y10: 80 };
  var QC = { leading: '#39d98a', weakening: '#ffc247', lagging: '#ff5c6c', improving: '#4fa3ff' };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var S = { win: 'q', mode: 'x', sort: 'q', dir: -1, tmWin: 'q', tmSec: null, ymode: 'r', mmode: 'x12', rs: 'XLK', rsr: '1y' };
  var D = null, BY = {};

  function num(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function fp(v, nd) { if (!num(v)) return '—'; nd = nd == null ? (Math.abs(v) >= 100 ? 0 : 1) : nd; return (v > 0 ? '+' : '') + v.toFixed(nd) + '%'; }
  function fx(v, nd) { if (!num(v)) return '—'; return (v > 0 ? '+' : '') + v.toFixed(nd == null ? 1 : nd); }
  function heat(v, span) {
    if (!num(v)) return '#14161b';
    if (root.JHDesign && root.JHDesign.heat) return root.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)), a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.12 + 0.88 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.12 + 0.88 * a).toFixed(3) + ')';
  }
  function cell(v, span) { var b = heat(v, span); var ink = (root.JHDesign && root.JHDesign.ink && /^#/.test(b)) ? root.JHDesign.ink(b) : '#f4f6f9'; return 'background:' + b + ';color:' + ink; }

  /* ------------------------------------------------------------------ pure helpers (tested in node) */
  function ordered(rows, key, dir, mode) {
    var b = rows.filter(function (r) { return r.bench; });
    var rest = rows.filter(function (r) { return !r.bench; });
    var get = function (r) { if (key === 'wt') return r.w; if (key === 'hi52') return r.hi52; return ((mode === 'r' ? r.r : r.x) || {})[key]; };
    rest.sort(function (p, q) { var x = get(p), y = get(q); if (!num(x) && !num(y)) return 0; if (!num(x)) return 1; if (!num(y)) return -1; return dir < 0 ? y - x : x - y; });
    return b.concat(rest);
  }
  function squarify(items, x, y, w, h) {
    // items: [{v, ...}] largest first; returns [{item, x, y, w, h}]
    var out = [], list = items.filter(function (i) { return i.v > 0; }).slice(), total = list.reduce(function (s, i) { return s + i.v; }, 0);
    if (!total) return out;
    var scale = (w * h) / total;
    list = list.map(function (i) { return { item: i, a: i.v * scale }; });
    function worst(row, side) { var s = 0, mx = 0, mn = Infinity; row.forEach(function (r) { s += r.a; mx = Math.max(mx, r.a); mn = Math.min(mn, r.a); }); return Math.max(side * side * mx / (s * s), (s * s) / (side * side * mn)); }
    while (list.length) {
      var side = Math.min(w, h), row = [list[0]], k = 1;
      while (k < list.length && worst(row.concat([list[k]]), side) <= worst(row, side)) { row.push(list[k]); k++; }
      list = list.slice(k);
      var s = row.reduce(function (t, r) { return t + r.a; }, 0);
      if (w >= h) { var cw = s / h, cy = y; row.forEach(function (r) { var ch = r.a / cw; out.push({ item: r.item, x: x, y: cy, w: cw, h: ch }); cy += ch; }); x += cw; w -= cw; }
      else { var rh = s / w, cx = x; row.forEach(function (r) { var rw = r.a / rh; out.push({ item: r.item, x: cx, y: y, w: rw, h: rh }); cx += rw; }); y += rh; h -= rh; }
    }
    return out;
  }
  function yearCells(doc, mode) {
    // {years:[...], rows:[{s,n,vals:[]}]}, modes r (return), x (vs S&P 500), c (change on a year), k (rank among sectors)
    var bench = doc.rows[0], years = Object.keys(bench.years || {}).sort();
    var rows = doc.rows.map(function (r) {
      var vals = years.map(function (y, i) {
        var v = (r.years || {})[y];
        if (mode === 'x') return r.bench ? null : (r.xyears || {})[y];
        if (mode === 'c') { var p = i ? (r.years || {})[years[i - 1]] : null; return num(v) && num(p) ? Math.round((v - p) * 10) / 10 : null; }
        return v;
      });
      return { s: r.s, n: r.n, bench: !!r.bench, vals: vals };
    });
    if (mode === 'k') {
      years.forEach(function (y, i) {
        var sec = doc.rows.filter(function (r) { return !r.bench && num((r.years || {})[y]); }).sort(function (a, b) { return b.years[y] - a.years[y]; });
        rows.forEach(function (row) { row.vals[i] = row.bench ? null : (function () { var k = sec.findIndex(function (r) { return r.s === row.s; }); return k < 0 ? null : k + 1; })(); });
      });
    }
    return { years: years, rows: rows };
  }
  function monthSeries(doc, s, mode) {
    var m = doc.mrows.filter(function (x) { return x.s === s; })[0]; if (!m) return [];
    if (mode === 'r12') return m.r12;
    if (mode === 'chg') return m.x12.map(function (v, k) { var p = k >= 12 ? m.x12[k - 12] : null; return num(v) && num(p) ? Math.round((v - p) * 10) / 10 : null; });
    return m.x12;
  }
  function exposure(doc, dollars) {
    // dollars {XLK: 1000, ...}; beta-weighted dollars and a one-day one-standard-deviation move from 1-year vol and correlation
    var c = doc.corr || {}, syms = c.syms || [], m = c.m || [], risk = {};
    doc.rows.forEach(function (r) { risk[r.s] = r.risk; });
    var gross = 0, net = 0, beta = 0, var1 = 0, have = true;
    Object.keys(dollars).forEach(function (s) { var e = +dollars[s] || 0; gross += Math.abs(e); net += e; var b = (risk[s] || {}).beta; if (e && !num(b)) have = false; beta += e * (num(b) ? b : 0); });
    syms.forEach(function (a, i) {
      syms.forEach(function (b, j) {
        var ea = +dollars[a] || 0, eb = +dollars[b] || 0; if (!ea || !eb) return;
        var sa = ((risk[a] || {}).vol || 0) / 100 / Math.sqrt(252), sb = ((risk[b] || {}).vol || 0) / 100 / Math.sqrt(252);
        var cc = (m[i] || [])[j]; if (!num(cc)) { have = false; return; }
        var1 += ea * eb * sa * sb * cc;
      });
    });
    return { gross: gross, net: net, beta: have ? beta : null, sd1d: have ? Math.sqrt(Math.max(var1, 0)) : null };
  }

  /* ------------------------------------------------------------------ fetch */
  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }

  /* ------------------------------------------------------------------ view */
  function chips(name, list, cur, labels) {
    return '<div class="sx-chips" role="group">' + list.map(function (k) { return '<button type="button" data-' + name + '="' + k + '"' + (k === cur ? ' aria-pressed="true" class="on"' : '') + '>' + esc(labels[k] || k) + '</button>'; }).join('') + '</div>';
  }
  function $(id) { return document.getElementById(id); }

  function drawTiles() {
    var b = D.rows[0], sec = D.rows.slice(1);
    var q = sec.filter(function (r) { return num(r.x.q); }).sort(function (a, c) { return c.x.q - a.x.q; });
    var beat = q.filter(function (r) { return r.x.q > 0; }).length;
    var up = sec.filter(function (r) { return r.turn === 'turning up' || r.turn === 'crossed above'; });
    var dn = sec.filter(function (r) { return r.turn === 'turning down' || r.turn === 'crossed below'; });
    var t = [
      ['S&P 500 day', fp(b.r.d), b.r.d], ['S&P 500 3 months', fp(b.r.q), b.r.q], ['S&P 500 year', fp(b.r.y), b.r.y],
      ['Leader, 3 months', q[0] ? esc(q[0].n) + ' ' + fx(q[0].x.q) + ' pts' : '—', 1], ['Laggard, 3 months', q.length ? esc(q[q.length - 1].n) + ' ' + fx(q[q.length - 1].x.q) + ' pts' : '—', -1],
      ['Sectors beating it, 3 months', beat + ' of ' + q.length, beat - q.length / 2],
      ['Turning up', up.length ? up.map(function (r) { return esc(r.n); }).join(', ') : 'none', up.length ? 1 : 0], ['Turning down', dn.length ? dn.map(function (r) { return esc(r.n); }).join(', ') : 'none', dn.length ? -1 : 0]];
    $('sx-tiles').innerHTML = t.map(function (x) { return '<div class="sx-tile"><span>' + x[0] + '</span><b style="color:' + (num(x[2]) && x[2] !== 0 ? (x[2] > 0 ? '#39d98a' : '#ff5c6c') : '#e8edf4') + '">' + x[1] + '</b></div>'; }).join('');
  }

  function drawGrid() {
    var rows = ordered(D.rows, S.sort, S.dir, S.mode);
    var span = S.mode === 'r' ? SPAN : XSPAN;
    var head = '<tr><th class="sx-l">Sector</th><th data-sort="wt">Weight</th>' + WIN.map(function (k) { return '<th data-sort="' + k + '"' + (S.sort === k ? ' class="on"' : '') + '>' + WS[k] + '</th>'; }).join('') +
      '<th data-sort="hi52">From 1Y high</th><th>Vs 200-day</th><th>Rotation</th><th>12M lead turn</th></tr>';
    var body = rows.map(function (r) {
      var vals = S.mode === 'r' ? r.r : r.x;
      return '<tr data-s="' + r.s + '"' + (r.bench ? ' class="sx-b"' : '') + (S.rs === r.s ? ' aria-selected="true"' : '') + '><th class="sx-l"><b>' + esc(r.n) + '</b> <small>' + esc(r.s) + (r.stale ? ' · stale' : '') + '</small></th>' +
        '<td>' + (num(r.w) ? r.w.toFixed(1) + '%' : '—') + '</td>' +
        WIN.map(function (k) { var v = vals[k]; if (r.bench && S.mode !== 'r') v = r.r[k]; var sp = r.bench && S.mode !== 'r' ? SPAN[k] : span[k]; return '<td style="' + cell(v, sp) + '">' + (S.mode === 'r' || r.bench ? fp(v) : fx(v)) + '</td>'; }).join('') +
        '<td style="' + cell(r.hi52, 25) + '">' + fp(r.hi52) + '</td><td style="' + cell(r.ma200, 12) + '">' + fp(r.ma200) + '</td>' +
        '<td>' + (r.rot ? '<i class="sx-dot" style="background:' + QC[r.rot] + '"></i>' + r.rot : r.bench ? 'benchmark' : '—') + '</td><td>' + (r.turn ? esc(r.turn) + (num(r.x12) ? ' <small>' + fx(r.x12) + ' pts</small>' : '') : r.bench ? '' : '—') + '</td></tr>';
    }).join('');
    $('sx-grid').innerHTML = '<table class="sx-t">' + head + body + '</table>';
    $('sx-grid-note').textContent = S.mode === 'r' ? 'Each sector\'s own price change. Click a header to sort; click a row to chart it.' :
      'Points ahead of (+) or behind (−) the S&P 500 over the same dates; the S&P 500 row shows its own change. Click a header to sort; click a row to chart it.';
  }

  function drawTreemap() {
    var host = $('sx-tm'), W = host.clientWidth || 900, H = Math.max(260, Math.min(440, Math.round(W * 0.48)));
    var k = S.tmWin, html = '', items;
    if (!S.tmSec) {
      items = D.rows.slice(1).filter(function (r) { return num(r.w); }).sort(function (a, b) { return b.w - a.w; }).map(function (r) { return { v: r.w, r: r }; });
      squarify(items, 0, 0, W, H).forEach(function (b) {
        var r = b.item.r, v = (r.r || {})[k];
        html += '<div class="sx-box" data-tm="' + r.s + '" style="left:' + b.x.toFixed(1) + 'px;top:' + b.y.toFixed(1) + 'px;width:' + Math.max(0, b.w - 2).toFixed(1) + 'px;height:' + Math.max(0, b.h - 2).toFixed(1) + 'px;' + cell(v, SPAN[k]) + '" title="' + esc(r.n + ' ' + r.w.toFixed(1) + '% of the S&P 500, ' + WN[k] + ' ' + fp(v)) + '">' +
          (b.w > 60 && b.h > 34 ? '<b>' + esc(b.w > 130 ? r.n : r.s) + '</b><span>' + fp(v) + (b.h > 52 ? ' · ' + r.w.toFixed(1) + '%' : '') + '</span>' : '') + '</div>';
      });
      $('sx-tm-head').innerHTML = 'S&amp;P 500 by sector weight, coloured by ' + WN[k].toLowerCase() + ' change. Click a sector to see its largest members.';
    } else {
      var r = BY[S.tmSec], mk = { d: 'd', w: 'wk', m: 'm', q: 'q', h: 'h', y: 'y', ytd: 'y', y3: 'y', y5: 'y', y10: 'y' }[k];
      items = (r.members || []).map(function (m) { return { v: m.mc, m: m }; });
      squarify(items, 0, 0, W, H).forEach(function (b) {
        var m = b.item.m, v = m[mk];
        html += '<a class="sx-box" href="/chart.html?s=' + encodeURIComponent(m.t) + '" style="left:' + b.x.toFixed(1) + 'px;top:' + b.y.toFixed(1) + 'px;width:' + Math.max(0, b.w - 2).toFixed(1) + 'px;height:' + Math.max(0, b.h - 2).toFixed(1) + 'px;' + cell(v, SPAN[k]) + '" title="' + esc(m.t + ', ' + m.w.toFixed(1) + '% of the sector') + '">' +
          (b.w > 44 && b.h > 30 ? '<b>' + esc(m.t) + '</b><span>' + fp(v) + '</span>' : '') + '</a>';
      });
      $('sx-tm-head').innerHTML = '<button type="button" data-tmback="1">← All sectors</button> ' + esc(r.n) + ': largest ' + (r.members || []).length + ' members by market value' + (mk !== k ? ' (members show 1 year for windows past a year)' : '') + '. Click a stock to chart it.';
    }
    host.style.height = H + 'px';
    host.innerHTML = html;
  }

  function svgEl(w, h, inner, label) { return '<svg viewBox="0 0 ' + w + ' ' + h + '" role="img" aria-label="' + esc(label) + '" preserveAspectRatio="xMidYMid meet">' + inner + '</svg>'; }
  function tx(x, y, s, o) { o = o || {}; return '<text x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" style="fill:' + (o.c || '#aeb7c4') + ';font:' + (o.f || '12px system-ui') + '"' + (o.a ? ' text-anchor="' + o.a + '"' : '') + '>' + esc(s) + '</text>'; }

  function drawRotation() {
    var rot = D.rotation || {}, keys = Object.keys(rot), W = 760, H = 460, P = 44;
    var xs = [], ys = [];
    keys.forEach(function (k) { rot[k].pts.forEach(function (p) { xs.push(p[1]); ys.push(p[2]); }); });
    if (!xs.length) { $('sx-rot').innerHTML = '<p>No rotation data.</p>'; return; }
    var mx = Math.max(4, Math.max.apply(null, xs.map(Math.abs))) * 1.1, my = Math.max(3, Math.max.apply(null, ys.map(Math.abs))) * 1.1;
    var X = function (v) { return P + (v + mx) / (2 * mx) * (W - 2 * P); }, Y = function (v) { return H - P - (v + my) / (2 * my) * (H - 2 * P); };
    var g = '<rect x="' + X(0) + '" y="' + P + '" width="' + (W - P - X(0)) + '" height="' + (Y(0) - P) + '" style="fill:rgba(57,217,138,.07)"/>' +
      '<rect x="' + P + '" y="' + Y(0) + '" width="' + (X(0) - P) + '" height="' + (H - P - Y(0)) + '" style="fill:rgba(255,92,108,.07)"/>' +
      '<line x1="' + X(0) + '" y1="' + P + '" x2="' + X(0) + '" y2="' + (H - P) + '" style="stroke:#3a4250"/><line x1="' + P + '" y1="' + Y(0) + '" x2="' + (W - P) + '" y2="' + Y(0) + '" style="stroke:#3a4250"/>' +
      tx(W - P - 4, P + 14, 'LEADING', { a: 'end', c: QC.leading, f: '600 12px system-ui' }) + tx(W - P - 4, H - P - 6, 'WEAKENING', { a: 'end', c: QC.weakening, f: '600 12px system-ui' }) +
      tx(P + 4, H - P - 6, 'LAGGING', { c: QC.lagging, f: '600 12px system-ui' }) + tx(P + 4, P + 14, 'IMPROVING', { c: QC.improving, f: '600 12px system-ui' }) +
      tx(W / 2, H - 10, 'Trend: 26-week return minus the S&P 500\'s (points)', { a: 'middle' }) + tx(12, H / 2, 'Momentum: 4 weeks', { a: 'middle', f: '12px system-ui' }).replace('<text', '<text transform="rotate(-90 12 ' + (H / 2) + ')"');
    keys.forEach(function (k) {
      var pts = rot[k].pts, c = QC[rot[k].quad] || '#ccc', d = pts.map(function (p, i) { return (i ? 'L' : 'M') + X(p[1]).toFixed(1) + ' ' + Y(p[2]).toFixed(1); }).join(' ');
      g += '<path d="' + d + '" style="fill:none;stroke:' + c + ';stroke-width:1.6;opacity:.55"/>';
      pts.forEach(function (p, i) { if (i < pts.length - 1) g += '<circle cx="' + X(p[1]).toFixed(1) + '" cy="' + Y(p[2]).toFixed(1) + '" r="2" style="fill:' + c + ';opacity:.5"/>'; });
      var l = pts[pts.length - 1];
      g += '<circle data-rot="' + k + '" cx="' + X(l[1]).toFixed(1) + '" cy="' + Y(l[2]).toFixed(1) + '" r="6" style="fill:' + c + ';stroke:#000;stroke-width:1.5"><title>' + esc((BY[k] || {}).n + ': trend ' + fx(l[1]) + ' pts, momentum ' + fx(l[2]) + ' pts, ' + rot[k].quad) + '</title></circle>' + tx(X(l[1]) + 8, Y(l[2]) + 4, k, { c: '#e8edf4', f: '600 12px system-ui' });
    });
    $('sx-rot').innerHTML = svgEl(W, H, g, 'Sector rotation: trend against momentum, last 10 weeks');
  }

  function drawYears() {
    var yc = yearCells(D, S.ymode), sp = S.ymode === 'k' ? null : (S.ymode === 'r' ? 30 : 25);
    var head = '<tr><th class="sx-l">Sector</th>' + yc.years.map(function (y) { return '<th>' + (y.slice(2) === y.slice(2) ? "'" + y.slice(2) : y) + '</th>'; }).join('') + '</tr>';
    var body = yc.rows.map(function (r) {
      return '<tr' + (r.bench ? ' class="sx-b"' : '') + '><th class="sx-l">' + esc(r.bench ? 'S&P 500' : r.s) + '</th>' + r.vals.map(function (v, i) {
        var st = S.ymode === 'k' ? (num(v) ? cell(6 - v, 5) : cell(null)) : cell(v, sp);
        var t = S.ymode === 'k' ? (num(v) ? '#' + v : '') : num(v) ? (Math.abs(v) >= 10 ? Math.round(v) : v.toFixed(1)) : '';
        return '<td style="' + st + '" title="' + esc(r.n + ' ' + yc.years[i] + ': ' + (S.ymode === 'k' ? (num(v) ? 'rank ' + v : '—') : S.ymode === 'r' ? fp(v) : fx(v) + ' pts')) + '">' + t + '</td>';
      }).join('') + '</tr>';
    }).join('');
    $('sx-years').innerHTML = '<table class="sx-t sx-small">' + head + body + '</table>';
    var note = { r: 'Calendar-year price change (%), 2026 to date.', x: 'Points ahead of or behind the S&P 500 that year.', c: 'This year\'s change minus last year\'s (points): large swings show reversals.', k: 'Rank among the 11 sectors that year (1 = best).' };
    $('sx-years-note').textContent = note[S.ymode] + ' Before a fund began, the S&P 500 sector index is used (see the method below).';
  }

  function drawMonths() {
    var cv = $('sx-mon'), months = D.months, rows = D.rows.slice(1), rh = 22, L = 0, T = 18, lab = $('sx-mon-lab'), wrap = $('sx-mon-wrap');
    if (lab) lab.innerHTML = '<i style="height:' + T + 'px"></i>' + rows.map(function (r) { return '<b style="height:' + rh + 'px" title="' + esc(r.n) + '">' + esc(r.s) + '</b>'; }).join('');
    var room = wrap && wrap.clientWidth ? wrap.clientWidth - (lab && lab.offsetWidth ? lab.offsetWidth : 0) - 6 : 0;
    var cw = room > 0 ? Math.max(1.6, room / months.length) : 3;
    if (!lab) L = 96;
    var W = Math.ceil(L + months.length * cw + 4), H = T + rows.length * rh + 4, dpr = root.devicePixelRatio || 1;
    cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + 'px'; cv.style.height = H + 'px';
    var c = cv.getContext('2d'); if (!c) return; c.scale(dpr, dpr); c.clearRect(0, 0, W, H);
    c.font = '11px system-ui'; c.fillStyle = '#aeb7c4';
    months.forEach(function (m, i) { if (m.slice(5) === '01' && +m.slice(0, 4) % 2 === 0) { c.fillText(m.slice(0, 4), L + i * cw, 12); } });
    var span = S.mmode === 'r12' ? 30 : 20;
    rows.forEach(function (r, j) {
      var ser = monthSeries(D, r.s, S.mmode);
      if (!lab) { c.fillStyle = '#d6dce5'; c.font = '600 12px system-ui'; c.fillText(r.s, 4, T + j * rh + 15); }
      ser.forEach(function (v, i) { c.fillStyle = heat(v, span); c.fillRect(L + i * cw, T + j * rh, Math.ceil(cw), rh - 3); });
      if (S.mmode === 'x12') (r.flips || []).forEach(function (f) { var i = months.indexOf(f[0]); if (i < 0) return; c.fillStyle = f[1] === 'up' ? '#ffffff' : '#000000'; c.fillRect(L + i * cw, T + j * rh + rh - 6, cw, 3); });
    });
    cv.onmousemove = function (e) {
      var b = cv.getBoundingClientRect(), x = e.clientX - b.left, y = e.clientY - b.top, i = Math.floor((x - L) / cw), j = Math.floor((y - T) / rh);
      var tip = $('sx-mon-tip');
      if (i < 0 || i >= months.length || j < 0 || j >= rows.length) { tip.textContent = ''; return; }
      var v = monthSeries(D, rows[j].s, S.mmode)[i], d = months[i];
      tip.textContent = rows[j].n + ', ' + MON[+d.slice(5) - 1] + ' ' + d.slice(0, 4) + ': ' + (S.mmode === 'r12' ? fp(v) + ' over 12 months' : S.mmode === 'chg' ? fx(v) + ' pts vs a year before' : fx(v) + ' pts vs the S&P 500 over 12 months');
    };
    if (wrap && wrap.scrollWidth > wrap.clientWidth) wrap.scrollLeft = wrap.scrollWidth;
    var note = { x12: 'Each cell: the sector\'s 12-month change minus the S&P 500\'s. Green = ahead, red = behind. White ticks mark a turn to ahead, black ticks a turn to behind.', r12: 'Each cell: the sector\'s own 12-month change.', chg: 'Each cell: the 12-month lead now minus a year before. Bright green turning to red (or back) flags a reversal.' };
    $('sx-mon-note').textContent = note[S.mmode];
  }

  function drawRs() {
    var s = S.rs, r = BY[s];
    if (!r || r.bench) { s = S.rs = 'XLK'; r = BY[s]; }
    var pts = [];
    if (S.rsr === '1y') {
      var a = D.daily[s] || [], b = {}; (D.daily.SPY || []).forEach(function (p) { b[p[0]] = p[1]; });
      a.forEach(function (p) { if (b[p[0]]) pts.push([p[0], p[1] / b[p[0]]]); });
    } else {
      var ms = D.mrows.filter(function (x) { return x.s === s; })[0], mb = D.mrows[0], from = S.rsr === '5y' ? D.months.length - 61 : 0;
      for (var i = Math.max(0, from); i < D.months.length; i++) { if (num(ms.lv[i]) && num(mb.lv[i])) pts.push([D.months[i], ms.lv[i] / mb.lv[i]]); }
    }
    if (pts.length < 2) { $('sx-rs').innerHTML = '<p>Not enough history.</p>'; return; }
    var base = pts[0][1]; pts = pts.map(function (p) { return [p[0], (p[1] / base - 1) * 100]; });
    var W = 760, H = 300, L = 48, P = 20, vals = pts.map(function (p) { return p[1]; }), lo = Math.min.apply(null, vals.concat([0])), hi = Math.max.apply(null, vals.concat([0]));
    var X = function (i) { return L + i / (pts.length - 1) * (W - L - 12); }, Y = function (v) { return P + (hi - v) / ((hi - lo) || 1) * (H - 2 * P); };
    var g = '<line x1="' + L + '" y1="' + Y(0) + '" x2="' + (W - 12) + '" y2="' + Y(0) + '" style="stroke:#3a4250;stroke-dasharray:4 4"/>';
    [lo, (lo + hi) / 2, hi].forEach(function (v) { g += tx(L - 6, Y(v) + 4, fx(v, 0) + '%', { a: 'end' }); });
    var last = pts[pts.length - 1][1], c = last >= 0 ? '#39d98a' : '#ff5c6c';
    g += '<path d="' + pts.map(function (p, i) { return (i ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(p[1]).toFixed(1); }).join(' ') + '" style="fill:none;stroke:' + c + ';stroke-width:2"/>';
    var step = Math.max(1, Math.floor(pts.length / 6));
    for (var k = 0; k < pts.length; k += step) g += tx(X(k), H - 2, S.rsr === '1y' ? pts[k][0].slice(5) : pts[k][0].slice(0, 4), { a: 'middle', f: '11px system-ui' });
    $('sx-rs').innerHTML = svgEl(W, H, g, r.n + ' against the S&P 500');
    $('sx-rs-head').innerHTML = esc(r.n) + ' against the S&P 500: <b style="color:' + c + '">' + fx(last) + '%</b> since ' + esc(pts[0][0]) + ' <small>(line rises when the sector beats the index)</small>';
  }

  function drawCorr() {
    var c = D.corr || {}, syms = c.syms || [];
    if (!syms.length || !c.m || !c.m.length) { $('sx-corr').innerHTML = '<p>Not enough common history.</p>'; return; }
    var head = '<tr><th class="sx-l"></th>' + syms.map(function (s) { return '<th>' + esc(s) + '</th>'; }).join('') + '</tr>';
    var body = syms.map(function (a, i) {
      return '<tr' + (i === 0 ? ' class="sx-b"' : '') + '><th class="sx-l">' + esc(a) + '</th>' + syms.map(function (b, j) { var v = c.m[i][j]; return '<td style="' + cell(i === j ? null : (v - 0.6) * 10, 4) + '" title="' + esc(a + ' and ' + b + ': ' + (num(v) ? v.toFixed(2) : '—')) + '">' + (i === j ? '' : num(v) ? v.toFixed(2) : '—') + '</td>'; }).join('') + '</tr>';
    }).join('');
    $('sx-corr').innerHTML = '<table class="sx-t sx-small">' + head + body + '</table>';
    var rk = D.rows.map(function (r) { var k = r.risk || {}; return '<tr' + (r.bench ? ' class="sx-b"' : '') + '><th class="sx-l">' + esc(r.n) + '</th><td>' + (num(k.beta) ? k.beta.toFixed(2) : '—') + '</td><td>' + (num(k.corr) ? k.corr.toFixed(2) : '—') + '</td><td>' + (num(k.vol) ? k.vol.toFixed(1) + '%' : '—') + '</td><td style="' + cell(k.dd, 30) + '">' + fp(k.dd) + '</td></tr>'; }).join('');
    $('sx-risk').innerHTML = '<table class="sx-t"><tr><th class="sx-l">Sector</th><th>Beta</th><th>Correlation</th><th>Volatility, yearly</th><th>Worst fall, 1 year</th></tr>' + rk + '</table>';
    $('sx-corr-note').textContent = 'Daily returns, ' + (c.from || '') + ' to ' + (c.to || '') + ' (' + c.n + ' sessions). Green = moves less with the others (diversifies), red = moves together.';
  }

  function drawExposure() {
    var form = document.querySelector('[data-sector-exposures]'), out = $('sx-exp');
    if (!form || !out) return;
    var d = {};
    D.rows.slice(1).forEach(function (r) { var el = form.elements[r.s]; d[r.s] = el ? (+el.value || 0) : 0; });
    var e = exposure(D, d), any = Object.keys(d).some(function (k) { return d[k]; });
    if (!any) { out.innerHTML = '<p class="sx-mut">Enter dollar amounts in the form below; the bars, the S&amp;P 500 equivalent and the one-day move update as you type.</p>'; return; }
    var mxv = Math.max.apply(null, Object.keys(d).map(function (k) { return Math.abs(d[k]); })) || 1, money = function (v) { return (v < 0 ? '−$' : '$') + Math.abs(Math.round(v)).toLocaleString('en-US'); };
    var bars = D.rows.slice(1).filter(function (r) { return d[r.s]; }).sort(function (a, b) { return Math.abs(d[b.s]) - Math.abs(d[a.s]); }).map(function (r) {
      var v = d[r.s], w = Math.abs(v) / mxv * 50;
      return '<div class="sx-bar"><span>' + esc(r.n) + '</span><i><em style="' + (v >= 0 ? 'left:50%' : 'right:50%') + ';width:' + w.toFixed(1) + '%;background:' + (v >= 0 ? '#22ab94' : '#f23645') + '"></em></i><b>' + money(v) + '</b></div>';
    }).join('');
    out.innerHTML = '<div class="sx-tiles sx-tiles-s"><div class="sx-tile"><span>Net</span><b>' + money(e.net) + '</b></div><div class="sx-tile"><span>Gross</span><b>' + money(e.gross) + '</b></div>' +
      '<div class="sx-tile"><span>S&amp;P 500 equivalent (beta-weighted)</span><b>' + (num(e.beta) ? money(e.beta) : '—') + '</b></div><div class="sx-tile"><span>Typical one-day move (1 standard deviation)</span><b>' + (num(e.sd1d) ? '±' + money(e.sd1d).replace('$', '$') : '—') + '</b></div></div>' + bars +
      '<p class="sx-mut">From the last year\'s daily volatility, beta and correlation. A guide to size, not a loss limit.</p>';
  }

  function render() {
    BY = {}; D.rows.forEach(function (r) { BY[r.s] = r; });
    $('sx-read').textContent = D.read || '';
    var ago = (Date.now() - Date.parse(D.generated_at)) / 3600e3;
    $('sx-asof').innerHTML = 'Closes to ' + esc(D.as_of) + ' · built ' + esc((D.generated_at || '').replace('T', ' ').slice(0, 16)) + ' UTC' + (ago > 50 ? ' · <b style="color:#ffc247">older than 2 days</b>' : '');
    drawTiles(); drawGrid(); drawTreemap(); drawRotation(); drawYears(); drawMonths(); drawRs(); drawCorr(); drawExposure();
    var rs = $('sx-rs-pick'); if (rs) rs.innerHTML = D.rows.slice(1).map(function (r) { return '<option value="' + r.s + '"' + (r.s === S.rs ? ' selected' : '') + '>' + esc(r.n) + '</option>'; }).join('');
  }

  var CSS = '#sx{border-color:#1f242c;background:#000}#sx h2{margin-top:0}#sx h3{margin:30px 0 8px;font-size:19px}#sx .sx-mut,#sx small{color:#8d97a6}' +
    '#sx .sx-read{font-size:17px;color:#e8edf4;max-width:110ch}#sx .sx-asof{color:#8d97a6;font-size:13px}' +
    '#sx .sx-tiles{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin:14px 0}#sx .sx-tile{background:#0d0f13;border:1px solid #1f242c;border-radius:8px;padding:10px 12px;min-width:0}#sx .sx-tile span{display:block;color:#8d97a6;font-size:12px}#sx .sx-tile b{display:block;font-size:16px;overflow-wrap:anywhere}' +
    '#sx .sx-chips{display:flex;flex-wrap:wrap;gap:6px;margin:8px 0}#sx .sx-chips button,#sx [data-tmback]{min-height:32px;padding:4px 10px;font-size:13px;background:#0d0f13;border:1px solid #2a313c;border-radius:16px;color:#c8d0db;cursor:pointer}#sx .sx-chips button.on{background:#e8edf4;color:#000;border-color:#e8edf4}' +
    '#sx .sx-wrap{overflow-x:auto;max-width:100%;-webkit-overflow-scrolling:touch}#sx table.sx-t{min-width:0;width:100%;border-collapse:separate;border-spacing:2px;font-size:13px}#sx .sx-t th,#sx .sx-t td{padding:6px 7px;border:0;text-align:center;white-space:nowrap;vertical-align:middle}' +
    '#sx .sx-t th{color:#8d97a6;font-weight:600;cursor:pointer}#sx .sx-t th.on{color:#fff}#sx .sx-t .sx-l{text-align:left;position:sticky;left:0;background:#000;z-index:1}#sx .sx-t tr.sx-b th.sx-l b,#sx .sx-t tr.sx-b th.sx-l{color:#ffc247}' +
    '#sx .sx-t tr[data-s]{cursor:pointer}#sx .sx-t tr[aria-selected] th.sx-l{box-shadow:inset 3px 0 #4fa3ff}#sx .sx-small td,#sx .sx-small th{padding:4px 4px;font-size:12px}#sx .sx-dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:5px}' +
    '#sx .sx-tm{position:relative;width:100%;margin:10px 0;overflow:hidden;border-radius:6px}#sx .sx-box{position:absolute;display:flex;flex-direction:column;justify-content:center;align-items:center;overflow:hidden;border-radius:3px;cursor:pointer;text-decoration:none;text-align:center;line-height:1.2}#sx .sx-box b{font-size:13px}#sx .sx-box span{font-size:12px}' +
    '#sx svg{margin:6px 0;background:#000}#sx canvas{display:block}#sx .sx-tip{min-height:22px;color:#c8d0db;font-size:13px}#sx select{width:auto;min-height:36px;padding:4px 8px}' +
    '#sx .sx-bar{display:grid;grid-template-columns:minmax(0,190px) 1fr 110px;gap:8px;align-items:center;font-size:13px;margin:3px 0}#sx .sx-bar i{position:relative;height:14px;background:#0d0f13;border-radius:3px}#sx .sx-bar em{position:absolute;top:0;bottom:0;border-radius:3px}#sx .sx-bar b{text-align:right}' +
    '#sx .sx-two{display:grid;grid-template-columns:minmax(0,1.2fr) minmax(0,1fr);gap:18px}' +
    '#sx .sx-monw{display:flex;align-items:flex-start}#sx .sx-monl{position:sticky;left:0;z-index:2;background:#000;flex:none;padding-right:6px}#sx .sx-monl i,#sx .sx-monl b{display:block;font-size:12px;line-height:19px;color:#d6dce5;font-weight:600}#sx .sx-monw canvas{flex:none}' +
    '@media(max-width:820px){#sx .sx-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}#sx .sx-two{grid-template-columns:minmax(0,1fr)}#sx .sx-bar{grid-template-columns:minmax(0,110px) 1fr 84px}}';

  function shell(host) {
    host.innerHTML = '<h2>Sector heat maps</h2><p class="sx-read" id="sx-read">Loading sector data…</p><p class="sx-asof" id="sx-asof"></p><div class="sx-tiles" id="sx-tiles"></div>' +
      '<h3>Every sector, day to 10 years</h3>' + chips('mode', ['x', 'r'], S.mode, { x: 'Vs S&P 500', r: 'Own return' }) + '<div class="sx-wrap" id="sx-grid"></div><p class="sx-mut" id="sx-grid-note"></p>' +
      '<h3>Where the S&amp;P 500\'s money sits</h3>' + chips('tm', WIN, S.tmWin, WS) + '<p class="sx-mut" id="sx-tm-head"></p><div class="sx-tm" id="sx-tm"></div>' +
      '<h3>Rotation: who is leading, weakening, lagging, improving</h3><div class="sx-wrap" id="sx-rot"></div><p class="sx-mut">Each tail is the last 10 weeks; the dot is this week. Sectors usually move clockwise: improving, leading, weakening, lagging.</p>' +
      '<h3>Years since 1996</h3>' + chips('ym', ['r', 'x', 'c', 'k'], S.ymode, { r: 'Return', x: 'Vs S&P 500', c: 'Change on a year', k: 'Rank' }) + '<div class="sx-wrap" id="sx-years"></div><p class="sx-mut" id="sx-years-note"></p>' +
      '<h3>12-month lead over the S&amp;P 500, month by month since 1996</h3>' + chips('mm', ['x12', 'chg', 'r12'], S.mmode, { x12: 'Lead vs S&P 500', chg: 'Change on a year', r12: '12-month return' }) + '<div class="sx-wrap sx-monw" id="sx-mon-wrap"><div class="sx-monl" id="sx-mon-lab"></div><canvas id="sx-mon" aria-label="Monthly 12-month lead heat map"></canvas></div><p class="sx-tip" id="sx-mon-tip"></p><p class="sx-mut" id="sx-mon-note"></p>' +
      '<h3>Sector against the S&amp;P 500</h3><label class="sx-mut">Sector <select id="sx-rs-pick"></select></label>' + chips('rsr', ['1y', '5y', 'max'], S.rsr, { '1y': '1 year', '5y': '5 years', max: 'Since 1996' }) + '<p id="sx-rs-head"></p><div class="sx-wrap" id="sx-rs"></div>' +
      '<h3>How sectors move together</h3><div class="sx-two"><div><div class="sx-wrap" id="sx-corr"></div><p class="sx-mut" id="sx-corr-note"></p></div><div class="sx-wrap" id="sx-risk"></div></div>' +
      '<h3>Your exposure</h3><div id="sx-exp"></div>' +
      '<details><summary>How these are worked out</summary><ul id="sx-method"></ul><p class="sx-mut" id="sx-src"></p></details>';
  }

  function bind(host) {
    host.addEventListener('click', function (e) {
      var t = e.target.closest ? e.target.closest('button,[data-sort],tr[data-s],.sx-box[data-tm],[data-rot]') : null; if (!t) return;
      var a;
      if ((a = t.getAttribute('data-mode'))) { S.mode = a; S.sort = S.win; drawGrid(); }
      else if ((a = t.getAttribute('data-tm'))) { if (t.tagName === 'BUTTON') { S.tmWin = a; drawTreemap(); } else { S.tmSec = a; drawTreemap(); } }
      else if (t.getAttribute('data-tmback')) { S.tmSec = null; drawTreemap(); }
      else if ((a = t.getAttribute('data-ym'))) { S.ymode = a; drawYears(); }
      else if ((a = t.getAttribute('data-mm'))) { S.mmode = a; drawMonths(); }
      else if ((a = t.getAttribute('data-rsr'))) { S.rsr = a; drawRs(); }
      else if ((a = t.getAttribute('data-sort'))) { if (S.sort === a) S.dir = -S.dir; else { S.sort = a; S.dir = -1; } drawGrid(); return; }
      else if ((a = t.getAttribute('data-s')) || (a = t.getAttribute('data-rot'))) { if (BY[a] && !BY[a].bench) { S.rs = a; var p = $('sx-rs-pick'); if (p) p.value = a; drawRs(); drawGrid(); } return; }
      else return;
      host.querySelectorAll('.sx-chips').forEach(function (g) { g.querySelectorAll('button').forEach(function (b) { var on = b.getAttribute('data-mode') === S.mode || b.getAttribute('data-tm') === S.tmWin || b.getAttribute('data-ym') === S.ymode || b.getAttribute('data-mm') === S.mmode || b.getAttribute('data-rsr') === S.rsr; b.classList.toggle('on', on); if (on) b.setAttribute('aria-pressed', 'true'); else b.removeAttribute('aria-pressed'); }); });
    });
    host.addEventListener('change', function (e) { if (e.target.id === 'sx-rs-pick') { S.rs = e.target.value; drawRs(); drawGrid(); } });
    var form = document.querySelector('[data-sector-exposures]');
    if (form) { form.addEventListener('input', function () { if (D) drawExposure(); }); form.addEventListener('submit', function () { if (D) drawExposure(); }); }
    var tm = null; root.addEventListener('resize', function () { clearTimeout(tm); tm = setTimeout(function () { if (D) drawTreemap(); }, 150); });
  }

  function start() {
    var host = document.getElementById('sx'); if (!host) return; host.setAttribute('data-jh-own-order', '1');
    if (!document.getElementById('sx-css')) { var st = document.createElement('style'); st.id = 'sx-css'; st.textContent = CSS + 'html,body{background:#000!important}'; document.head.appendChild(st); }
    shell(host); bind(host);
    gj(DOC).then(function (d) {
      if (!d || !d.rows || !d.rows.length) { $('sx-read').textContent = 'Sector data is not available right now.'; return; }
      D = d; render();
      $('sx-method').innerHTML = (d.method || []).map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('');
      $('sx-src').innerHTML = 'Sources: ' + (d.source || []).map(function (s) { return esc(s.name) + ' (' + esc(s.note) + ')'; }).join('; ');
      host.setAttribute('data-sx-ready', '1');
    });
  }

  var api = { ordered: ordered, squarify: squarify, yearCells: yearCells, monthSeries: monthSeries, exposure: exposure, heat: heat, VERSION: '1.0.0' };
  if (typeof module === 'object' && module.exports) module.exports = api;
  root.JHSectorExposure = api;
  if (typeof document !== 'undefined' && document.addEventListener) {
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
  }
})(typeof window !== 'undefined' ? window : globalThis);
