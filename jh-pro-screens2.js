/* jh-pro-screens2.js 1.0.0: second round of pro-platform screens over JustHodl's own engines.
 *
 * Khalid, 2026-12-14: "Keep adding popular features that would enhance my system and also add visuals that would make
 * it easier to digest the vast data"
 *
 *   market-scatter.html  justhodl-market-scatter: every stock worth $500M or more on any two measures, sized by market
 *                        value, coloured by sector, with the S&P 500 point and each sector's median (the scatter screens
 *                        of Koyfin, YCharts and Bloomberg RV);
 *   drawdowns.html       justhodl-asset-returns: how far every asset sits below its high, every decline of 10% or more
 *                        in the S&P 500 since 1996, risk against return, and how unusual a day's move is.
 *
 * Every list puts the S&P 500 first, then the industry leaders.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHProScreens2 = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var COL = { good: '#5cc8a8', bad: '#e07a6a', line: '#e8e2d4', grid: '#2B2820', acc: '#F0B429', dim: '#8a836f' };
  var SECTOR_COL = {
    'Technology': '#8fb3e8', 'Communication Services': '#b58fe0', 'Consumer Cyclical': '#e09a5a', 'Consumer Defensive': '#9fd36a',
    'Healthcare': '#5cc8a8', 'Financial Services': '#F0B429', 'Industrials': '#c9a27a', 'Energy': '#e07a6a', 'Basic Materials': '#d9c25a',
    'Real Estate': '#e07ab5', 'Utilities': '#7ad6d6', 'Other': '#8a836f'
  };
  var GROUP_COL = { 'US stocks': '#F0B429', 'Style and factors': '#d9b45a', 'US sectors': '#c9a24a', 'World stocks': '#8fb3e8', 'Bonds': '#5cc8a8',
                    'Commodities': '#e09a5a', 'Real estate': '#b58fe0', 'Currencies': '#9aa6b5', 'Crypto': '#e07ab5', 'Volatility': '#8a836f' };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function monthYear(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function pct(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function cls(v) { return !isNum(v) ? 'ps-dim' : v > 0 ? 'ps-good' : v < 0 ? 'ps-bad' : ''; }
  function num(v, dd) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v), d = dd != null ? dd : a >= 1000 ? 0 : a >= 100 ? 1 : a >= 1 ? 2 : 3;
    return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function secCol(s) { return SECTOR_COL[s] || SECTOR_COL.Other; }
  function fetchJson(win, path) {
    var tries = [path + '?t=' + Date.now(), 'https://justhodl.ai' + path + '?t=' + Date.now()];
    function go(k) { return win.fetch(tries[k], { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).catch(function (e) { if (k + 1 < tries.length) return go(k + 1); throw e; }); }
    return go(0);
  }
  function sourcesHtml(D) {
    var src = D.sources || (D.source ? [D.source] : []);
    return '<ul class="ps-fine">' + (D.notes || []).map(function (n) { return '<li>' + esc(n) + '</li>'; }).join('') + '</ul>' +
      src.map(function (s) { return '<p class="ps-credit">Source: <a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a>' + (s.note ? ' · ' + esc(s.note) : '') + '</p>'; }).join('');
  }
  function width(el) { return el && el.clientWidth ? Math.max(320, el.clientWidth - 4) : 900; }
  function chartHref(t) { return '/chart.html?symbol=' + encodeURIComponent(t); }

  /* value with the field's unit */
  function fmtField(f, v) {
    if (!isNum(v)) return '–';
    if (!f) return num(v);
    if (f.unit === '%') return (f.id.indexOf('ret_') === 0 || f.id === 'from_high' || f.id === 'pt_upside' || f.id === 'rev_growth' || f.id === 'eps_growth' ? pct(v) : num(v, 1) + '%');
    if (f.unit === 'pp') return sgn(v) + Math.abs(v).toFixed(1) + ' pts';
    if (f.unit === 'x') return num(v, 1) + '×';
    if (f.unit === '$B') return v >= 1000 ? '$' + (v / 1000).toFixed(2) + 'T' : '$' + num(v, v >= 100 ? 0 : 1) + 'B';
    return num(v, Math.abs(v) >= 100 ? 0 : 1);
  }

  /* ------------------------------------------------------------------ market scatter */

  function quantile(sorted, q) {
    if (!sorted.length) return null;
    var p = (sorted.length - 1) * q, i = Math.floor(p), f = p - i;
    return i + 1 < sorted.length ? sorted[i] + (sorted[i + 1] - sorted[i]) * f : sorted[i];
  }
  function median(xs) {
    var s = xs.filter(isNum).sort(function (a, b) { return a - b; });
    return s.length ? quantile(s, 0.5) : null;
  }
  /* the plotted points for the chosen axes and universe; each {t,name,sector,x,y,m,lead,sp,i} */
  function scatterPoints(D, xid, yid, opt) {
    opt = opt || {};
    var c = D.cols || [], ix = {};
    c.forEach(function (k, i) { ix[k] = i; });
    var xi = ix[xid], yi = ix[yid], mi = ix.mcap;
    if (xi == null || yi == null) return [];
    var off = opt.sectors || null, uni = opt.universe || 'sp';
    var out = [];
    (D.rows || []).forEach(function (r, i) {
      if (uni === 'sp' && !r[4]) return;
      if (uni === 'lead' && !r[5]) return;
      if (off && off[r[2]]) return;
      var x = r[xi], y = r[yi];
      if (!isNum(x) || !isNum(y)) return;
      if (opt.xlog && x <= 0 || opt.ylog && y <= 0) return;
      out.push({ t: r[0], name: r[1], sector: r[2], industry: r[3], sp: r[4], lead: r[5], x: x, y: y, m: r[mi], i: i });
    });
    return out;
  }
  /* axis range trimmed to the 1st..99th percentile so a few wild values do not squash the crowd */
  function axisRange(vals, logk) {
    var s = vals.filter(isNum).map(function (v) { return logk ? Math.log10(v) : v; }).sort(function (a, b) { return a - b; });
    if (!s.length) return [0, 1];
    var lo = s[0], hi = s[s.length - 1];
    if (s.length > 40) {   // the middle 90% plus a quarter of its width each side; the few beyond are pinned to the edge
      var a = quantile(s, 0.05), b = quantile(s, 0.95), w = b - a;
      lo = Math.max(lo, a - w * 0.25); hi = Math.min(hi, b + w * 0.25);
    }
    if (hi - lo < 1e-9) { lo -= 1; hi += 1; }
    var pad = (hi - lo) * 0.04;
    return [lo - pad, hi + pad];
  }
  function niceTicks(lo, hi, n) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log10(span / n))), err = n / span * step;
    if (err <= 0.15) step *= 10; else if (err <= 0.35) step *= 5; else if (err <= 0.75) step *= 2;
    var out = [], v = Math.ceil(lo / step) * step;
    for (; v <= hi + 1e-9; v += step) out.push(+v.toFixed(10));
    return out;
  }
  /* ticks on a log axis at 1, 2 and 5 of each power of ten (lo, hi are log10 values) */
  function logTicks(lo, hi) {
    var out = [];
    for (var k = Math.floor(lo); k <= Math.ceil(hi); k++) [1, 2, 5].forEach(function (m) { var v = Math.log10(m) + k; if (v >= lo && v <= hi) out.push(v); });
    if (out.length > 8) out = out.filter(function (v) { return Math.abs(v - Math.round(v)) < 1e-9 || Math.abs(v - Math.round(v) - Math.log10(2)) < 1e-9; });
    return out;
  }
  /* short axis label: whole numbers once the step allows */
  function axisLab(f, v) {
    if (!isNum(v)) return '';
    var a = Math.abs(v), r = a >= 10 ? Math.round(v) : a >= 1 ? +v.toFixed(1) : +v.toFixed(2);
    if (f.unit === '%') return (r > 0 && (f.id.indexOf('ret_') === 0 || f.id === 'pt_upside' || f.id.indexOf('growth') > 0) ? '+' : '') + r + '%';
    if (f.unit === 'pp') return (r > 0 ? '+' : '') + r;
    if (f.unit === 'x') return r + '×';
    if (f.unit === '$B') return v >= 1000 ? '$' + +(v / 1000).toFixed(1) + 'T' : '$' + r + 'B';
    return String(r);
  }
  function quadrantCounts(pts, mx, my) {
    var q = { tr: 0, tl: 0, br: 0, bl: 0 };
    pts.forEach(function (p) { if (p.x >= mx) { if (p.y >= my) q.tr++; else q.br++; } else { if (p.y >= my) q.tl++; else q.bl++; } });
    return q;
  }

  function scatterSvg(D, pts, xf, yf, opt) {
    opt = opt || {};
    var W = Math.max(340, opt.width || 900), H = Math.round(Math.min(620, Math.max(360, W * 0.58))), L = 62, R = 18, T = 16, B = 46;
    var w = W - L - R, h = H - T - B;
    if (!pts.length) return { svg: '<p class="ps-note">No company has both measures in this view.</p>', coords: [] };
    var xr = axisRange(pts.map(function (p) { return p.x; }), opt.xlog), yr = axisRange(pts.map(function (p) { return p.y; }), opt.ylog);
    var tx = function (v) { return opt.xlog ? Math.log10(v) : v; }, ty = function (v) { return opt.ylog ? Math.log10(v) : v; };
    var X = function (v) { var k = (tx(v) - xr[0]) / (xr[1] - xr[0]); return L + Math.max(0, Math.min(1, k)) * w; };
    var Y = function (v) { var k = (ty(v) - yr[0]) / (yr[1] - yr[0]); return T + h - Math.max(0, Math.min(1, k)) * h; };
    var out = function (p) { var a = (tx(p.x) - xr[0]) / (xr[1] - xr[0]), b = (ty(p.y) - yr[0]) / (yr[1] - yr[0]); return a < 0 || a > 1 || b < 0 || b > 1; };
    var s = '<svg class="ps-chart ps-scatter" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(yf.label + ' against ' + xf.label) + '">';
    var lab = function (v, f, logk) { return axisLab(f, logk ? Math.pow(10, v) : v); };
    (opt.xlog ? logTicks(xr[0], xr[1]) : niceTicks(xr[0], xr[1], W < 600 ? 4 : 7)).forEach(function (v) {
      var xx = L + (v - xr[0]) / (xr[1] - xr[0]) * w;
      s += '<line x1="' + xx.toFixed(1) + '" x2="' + xx.toFixed(1) + '" y1="' + T + '" y2="' + (T + h) + '" stroke="' + COL.grid + '"/><text class="ps-ax" x="' + xx.toFixed(1) + '" y="' + (T + h + 15) + '" text-anchor="middle">' + esc(lab(v, xf, opt.xlog)) + '</text>';
    });
    (opt.ylog ? logTicks(yr[0], yr[1]) : niceTicks(yr[0], yr[1], 6)).forEach(function (v) {
      var yy = T + h - (v - yr[0]) / (yr[1] - yr[0]) * h;
      s += '<line x1="' + L + '" x2="' + (L + w) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + COL.grid + '"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (yy + 4).toFixed(1) + '" text-anchor="end">' + esc(lab(v, yf, opt.ylog)) + '</text>';
    });
    if (!opt.xlog && xr[0] < 0 && xr[1] > 0) s += '<line x1="' + X(0).toFixed(1) + '" x2="' + X(0).toFixed(1) + '" y1="' + T + '" y2="' + (T + h) + '" stroke="#4a4535"/>';
    if (!opt.ylog && yr[0] < 0 && yr[1] > 0) s += '<line x1="' + L + '" x2="' + (L + w) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#4a4535"/>';
    s += '<text class="ps-ax" x="' + (L + w / 2) + '" y="' + (H - 6) + '" text-anchor="middle">' + esc(xf.label) + (opt.xlog ? ' (log scale)' : '') + ' →</text>';
    s += '<text class="ps-ax" transform="translate(13 ' + (T + h / 2) + ') rotate(-90)" text-anchor="middle">' + esc(yf.label) + (opt.ylog ? ' (log scale)' : '') + ' →</text>';
    // the S&P 500 point (median of members, the index's own returns) as crosshairs
    var spx = opt.spx || {}, sx = spx[xf.id], sy = spx[yf.id];
    var q = null;
    if (isNum(sx) && isNum(sy) && (!opt.xlog || sx > 0) && (!opt.ylog || sy > 0)) {
      s += '<line x1="' + X(sx).toFixed(1) + '" x2="' + X(sx).toFixed(1) + '" y1="' + T + '" y2="' + (T + h) + '" stroke="' + COL.acc + '" stroke-dasharray="4 4" opacity=".55"/>';
      s += '<line x1="' + L + '" x2="' + (L + w) + '" y1="' + Y(sy).toFixed(1) + '" y2="' + Y(sy).toFixed(1) + '" stroke="' + COL.acc + '" stroke-dasharray="4 4" opacity=".55"/>';
      q = quadrantCounts(pts, sx, sy);
      var qt = function (n) { return n + ' (' + Math.round(n / pts.length * 100) + '%)'; };
      s += '<text class="ps-ax" x="' + (L + w - 4) + '" y="' + (T + 12) + '" text-anchor="end">' + qt(q.tr) + '</text><text class="ps-ax" x="' + (L + 4) + '" y="' + (T + 12) + '">' + qt(q.tl) + '</text>' +
           '<text class="ps-ax" x="' + (L + w - 4) + '" y="' + (T + h - 6) + '" text-anchor="end">' + qt(q.br) + '</text><text class="ps-ax" x="' + (L + 4) + '" y="' + (T + h - 6) + '">' + qt(q.bl) + '</text>';
    }
    // dots, smallest last so big names do not hide them
    var mmax = Math.max.apply(null, pts.map(function (p) { return isNum(p.m) ? p.m : 0; }).concat([1]));
    var rad = function (p) { return opt.size === false || !isNum(p.m) ? 3 : Math.max(2.2, Math.min(W < 600 ? 14 : 22, 2.2 + Math.sqrt(p.m / mmax) * (W < 600 ? 14 : 22))); };
    var order = pts.slice().sort(function (a, b) { return (b.m || 0) - (a.m || 0); });
    var coords = [], hi = (opt.hl || '').toUpperCase();
    order.forEach(function (p) {
      var cx = X(p.x), cy = Y(p.y), r = rad(p), o = out(p);
      coords.push([cx, cy, r, p]);
      s += '<circle cx="' + cx.toFixed(1) + '" cy="' + cy.toFixed(1) + '" r="' + r.toFixed(1) + '" fill="' + secCol(p.sector) + '" fill-opacity="' + (o ? 0.25 : 0.55) + '" stroke="' + (p.t === hi ? '#fff' : secCol(p.sector)) + '" stroke-width="' + (p.t === hi ? 2 : 0.7) + '"' + (o ? ' stroke-dasharray="2 2"' : '') + '/>';
    });
    // sector medians (S&P 500 members) as hollow squares
    if (opt.sectorMed) {
      Object.keys(opt.sectorMed).forEach(function (k) {
        var m = (opt.sectorMed[k] || {}).med || {}, a = m[xf.id], b = m[yf.id];
        if (!isNum(a) || !isNum(b) || opt.xlog && a <= 0 || opt.ylog && b <= 0 || (opt.sectors && opt.sectors[k])) return;
        s += '<rect x="' + (X(a) - 5).toFixed(1) + '" y="' + (Y(b) - 5).toFixed(1) + '" width="10" height="10" fill="none" stroke="' + secCol(k) + '" stroke-width="2"><title>' + esc(k + ' median: ' + fmtField(xf, a) + ', ' + fmtField(yf, b)) + '</title></rect>';
      });
    }
    // labels: the largest names in view, the highlighted one, and the S&P 500 point
    var nlab = W < 600 ? 6 : 14, used = [];
    order.filter(function (p) { return !out(p); }).slice(0, nlab).concat(order.filter(function (p) { return p.t === hi; })).forEach(function (p) {
      var cx = X(p.x), cy = Y(p.y) - rad(p) - 3;
      if (used.some(function (u) { return Math.abs(u[0] - cx) < 34 && Math.abs(u[1] - cy) < 11; }) && p.t !== hi) return;
      used.push([cx, cy]);
      s += '<text class="ps-val" x="' + cx.toFixed(1) + '" y="' + cy.toFixed(1) + '" text-anchor="middle" style="font-size:10.5px' + (p.t === hi ? ';fill:#fff;font-weight:600' : '') + '">' + esc(p.t) + '</text>';
    });
    if (isNum(sx) && isNum(sy) && (!opt.xlog || sx > 0) && (!opt.ylog || sy > 0)) {
      var px = X(sx), py = Y(sy);
      s += '<path d="M' + px.toFixed(1) + ' ' + (py - 8).toFixed(1) + 'L' + (px + 8).toFixed(1) + ' ' + py.toFixed(1) + 'L' + px.toFixed(1) + ' ' + (py + 8).toFixed(1) + 'L' + (px - 8).toFixed(1) + ' ' + py.toFixed(1) + 'Z" fill="' + COL.acc + '" stroke="#0C0B09" stroke-width="1.5"/>';
      s += '<text class="ps-val" x="' + (px + 11).toFixed(1) + '" y="' + (py - 8).toFixed(1) + '" style="fill:' + COL.acc + ';font-weight:600">S&amp;P 500</text>';
    }
    return { svg: s + '</svg>', coords: coords, quad: q, view: [W, H] };
  }

  function nearest(coords, px, py, maxd) {
    var best = null, bd = maxd || 14;
    for (var i = coords.length - 1; i >= 0; i--) {
      var c = coords[i], d = Math.sqrt((c[0] - px) * (c[0] - px) + (c[1] - py) * (c[1] - py)) - c[2] * 0.6;
      if (d < bd) { bd = d; best = c[3]; }
    }
    return best;
  }

  function fieldOptions(D, cur) {
    var groups = D.groups || [], f = D.fields || [];
    return groups.map(function (g) {
      return '<optgroup label="' + esc(g) + '">' + f.filter(function (x) { return x.group === g; }).map(function (x) {
        return '<option value="' + esc(x.id) + '"' + (x.id === cur ? ' selected' : '') + '>' + esc(x.label) + '</option>';
      }).join('') + '</optgroup>';
    }).join('');
  }
  function fieldById(D, id) { return (D.fields || []).filter(function (f) { return f.id === id; })[0] || { id: id, label: id, unit: 'n' }; }

  function sectorLegend(D, pts, off) {
    var n = {};
    pts.forEach(function (p) { n[p.sector] = (n[p.sector] || 0) + 1; });
    return (D.sectors || []).map(function (s) {
      return '<button type="button" class="ps-btn ps-secbtn" data-ms-sec="' + esc(s) + '" aria-pressed="' + (!(off && off[s])) + '"><span class="ps-dot" style="background:' + secCol(s) + '"></span>' + esc(s) + (n[s] ? ' <span class="ps-dim">' + n[s] + '</span>' : '') + '</button>';
    }).join('');
  }

  function sectorMedianTable(D, xf, yf) {
    var spx = (D.spx || {}).values || {}, sm = D.sector_medians || {};
    var rows = Object.keys(sm).map(function (k) { return [k, sm[k]]; }).sort(function (a, b) { return (b[1].med[yf.id] == null ? -1e9 : b[1].med[yf.id]) - (a[1].med[yf.id] == null ? -1e9 : a[1].med[yf.id]); });
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Sector (S&amp;P 500 members)</th><th>Companies</th><th>' + esc(xf.label) + '</th><th>' + esc(yf.label) + '</th></tr></thead><tbody>';
    h += '<tr class="ps-pin"><td class="l"><b>S&amp;P 500</b></td><td>' + ((D.universe || {}).sp500 || '–') + '</td><td>' + fmtField(xf, spx[xf.id]) + '</td><td>' + fmtField(yf, spx[yf.id]) + '</td></tr>';
    rows.forEach(function (r) {
      h += '<tr><td class="l"><span class="ps-dot" style="background:' + secCol(r[0]) + '"></span>' + esc(r[0]) + '</td><td>' + r[1].n + '</td><td>' + fmtField(xf, r[1].med[xf.id]) + '</td><td>' + fmtField(yf, r[1].med[yf.id]) + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* the plotted names: S&P 500 row first, then the industry leaders, then by market value (the document's order) */
  function scatterTable(D, pts, xf, yf, q, limit) {
    var spx = (D.spx || {}).values || {};
    var Q = (q || '').trim().toUpperCase();
    var list = pts.slice().sort(function (a, b) { return a.i - b.i; }).filter(function (p) { return !Q || p.t.indexOf(Q) === 0 || String(p.name || '').toUpperCase().indexOf(Q) >= 0; });
    var shown = list.slice(0, limit || 150);
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Company</th><th class="l">Sector</th><th>' + esc(xf.label) + '</th><th>' + esc(yf.label) + '</th><th>Market value</th></tr></thead><tbody>';
    h += '<tr class="ps-pin"><td class="l"><b>S&amp;P 500</b> <span class="ps-sym">index · median of members</span></td><td class="l">–</td><td>' + fmtField(xf, spx[xf.id]) + '</td><td>' + fmtField(yf, spx[yf.id]) + '</td><td>–</td></tr>';
    shown.forEach(function (p) {
      h += '<tr><td class="l"><a class="ps-name" href="' + chartHref(p.t) + '">' + esc(p.name || p.t) + '</a><span class="ps-sym">' + esc(p.t) + '</span>' + (p.lead ? ' <span class="ps-chip">leader</span>' : '') + '</td>' +
           '<td class="l"><span class="ps-dot" style="background:' + secCol(p.sector) + '"></span>' + esc(p.sector) + '</td>' +
           '<td class="' + (xf.unit === '%' || xf.unit === 'pp' ? cls(p.x) : '') + '">' + fmtField(xf, p.x) + '</td><td class="' + (yf.unit === '%' || yf.unit === 'pp' ? cls(p.y) : '') + '">' + fmtField(yf, p.y) + '</td>' +
           '<td>' + fmtField({ id: 'mcap', unit: '$B' }, p.m) + '</td></tr>';
    });
    h += '</tbody></table></div>';
    return { html: h, n: list.length, shown: shown.length };
  }

  /* ------------------------------------------------------------------ drawdowns and risk */

  function assetById(D, sym) { return (D.assets || []).filter(function (a) { return a.sym === sym; })[0]; }

  /* weekly drawdown line (packed: weeks + i0 + values) as an area below zero, declines of 20% or more named */
  function underwaterSvg(H, sym, opt) {
    opt = opt || {};
    var s0 = ((H || {}).series || {})[sym];
    if (!s0) return '<p class="ps-note">No drawdown history for this asset.</p>';
    var weeks = H.weeks || [], pts = [];
    s0.v.forEach(function (v, k) { if (isNum(v)) pts.push([weeks[s0.i0 + k], v]); });
    if (opt.from) pts = pts.filter(function (p) { return p[0] >= opt.from; });
    if (pts.length < 3) return '<p class="ps-note">Not enough history.</p>';
    var W = Math.max(340, opt.width || 900), H1 = 250, L = 52, R = 16, T = 14, B = 24, Ht = T + H1 + B, w = W - L - R;
    var lo = Math.min(-5, Math.min.apply(null, pts.map(function (p) { return p[1]; })));
    lo = Math.floor(lo / 10) * 10;
    var n = pts.length, x = function (i) { return L + i * w / (n - 1); }, y = function (v) { return T + (v / lo) * H1; };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + Ht + '" role="img" aria-label="' + esc((s0.name || sym) + ' drawdown from its high') + '">';
    for (var g = 0; g >= lo; g -= (lo <= -60 ? 20 : 10)) {
      s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(g).toFixed(1) + '" y2="' + y(g).toFixed(1) + '" stroke="' + COL.grid + '"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (y(g) + 4).toFixed(1) + '" text-anchor="end">' + (g === 0 ? 'high' : g + '%') + '</text>';
    }
    var ly = null, every = n > 900 ? 4 : n > 400 ? 2 : 1;
    pts.forEach(function (p, i) {
      var yr = p[0].slice(0, 4);
      if (yr !== ly && +yr % every === 0 && i > 0 && pts[i - 1][0].slice(0, 4) !== yr) {
        s += '<line x1="' + x(i).toFixed(1) + '" x2="' + x(i).toFixed(1) + '" y1="' + T + '" y2="' + (T + H1) + '" stroke="' + COL.grid + '" stroke-dasharray="2 4"/><text class="ps-ax" x="' + x(i).toFixed(1) + '" y="' + (Ht - 6) + '" text-anchor="middle">' + yr + '</text>';
      }
      ly = yr;
    });
    var d = 'M' + x(0).toFixed(1) + ' ' + y(0).toFixed(1) + pts.map(function (p, i) { return 'L' + x(i).toFixed(1) + ' ' + y(p[1]).toFixed(1); }).join('') + 'L' + x(n - 1).toFixed(1) + ' ' + y(0).toFixed(1) + 'Z';
    s += '<path d="' + d + '" fill="rgba(224,122,106,.32)" stroke="' + COL.bad + '" stroke-width="1.2"/>';
    // name the bear markets (20% or more) at their low
    (opt.declines || []).filter(function (e) { return e.depth <= -20 && (!opt.from || e.low >= opt.from); }).forEach(function (e) {
      var k = -1;
      for (var i = 0; i < n; i++) { if (pts[i][0] <= e.low) k = i; else break; }
      if (k < 0) return;
      s += '<text class="ps-val" x="' + x(k).toFixed(1) + '" y="' + Math.min(T + H1 - 4, y(e.depth) + 14).toFixed(1) + '" text-anchor="middle" style="font-size:10.5px">' + e.depth + '% ' + e.low.slice(0, 4) + '</text>';
    });
    var last = pts[n - 1];
    s += '<text class="ps-val" x="' + (W - R) + '" y="' + Math.max(T + 12, y(last[1]) + 14).toFixed(1) + '" text-anchor="end" style="fill:' + COL.acc + '">' + pct(last[1]) + '</text>';
    return s + '</svg>';
  }

  /* the change from a year before, monthly bars (from data/asset-returns/history.json) */
  function yearChangeSvg(yc, opt) {
    opt = opt || {};
    yc = (yc || []).filter(function (p) { return isNum(p[1]) && (!opt.from || p[0] >= opt.from.slice(0, 7)); });
    if (yc.length < 3) return '';
    var W = Math.max(340, opt.width || 900), H2 = 120, L = 52, R = 16, T = 16, B = 22, Ht = T + H2 + B, w = W - L - R;
    var n = yc.length, ymax = Math.max(5, Math.max.apply(null, yc.map(function (p) { return Math.abs(p[1]); })));
    var y0 = T + H2 / 2, bw = Math.max(1, w / n - 0.6), x = function (i) { return L + i * w / (n - 1); };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + Ht + '" role="img" aria-label="change from a year before">';
    s += '<text class="ps-ax" x="' + L + '" y="10">change from a year before</text><line x1="' + L + '" x2="' + (W - R) + '" y1="' + y0 + '" y2="' + y0 + '" stroke="' + COL.grid + '"/>';
    s += '<text class="ps-ax" x="' + (L - 6) + '" y="' + (T + 8) + '" text-anchor="end">' + pct(ymax, 0) + '</text><text class="ps-ax" x="' + (L - 6) + '" y="' + (T + H2) + '" text-anchor="end">' + pct(-ymax, 0) + '</text>';
    var ly = null, every = n > 240 ? 4 : n > 100 ? 2 : 1;
    yc.forEach(function (p, i) {
      var hh = Math.abs(p[1]) / ymax * (H2 / 2);
      s += '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + (p[1] >= 0 ? y0 - hh : y0).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.5, hh).toFixed(1) + '" fill="' + (p[1] >= 0 ? COL.good : COL.bad) + '"/>';
      var yr = p[0].slice(0, 4);
      if (yr !== ly && p[0].slice(5, 7) === '01' && +yr % every === 0) s += '<text class="ps-ax" x="' + x(i).toFixed(1) + '" y="' + (Ht - 6) + '" text-anchor="middle">' + yr + '</text>';
      ly = yr;
    });
    var l = yc[n - 1];
    s += '<text class="ps-val" x="' + (W - R) + '" y="' + (T + 10) + '" text-anchor="end">' + pct(l[1]) + ' (' + monthYear(l[0] + '-01') + ')</text>';
    return s + '</svg>';
  }

  function ddTiles(D) {
    var a = assetById(D, 'SPY'), sx = D.spx || {}, dec = sx.declines || [], mv = sx.moves || {};
    if (!a) return '';
    var dd = a.dd, n20 = dec.filter(function (e) { return e.depth <= -20; }).length;
    var open = dec.filter(function (e) { return !e.recovered; })[0];
    var t = function (l, v, s, c) { return '<div class="ps-tile"><div class="ps-tl">' + l + '</div><div class="ps-tv ' + (c || '') + '">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; };
    var h = t('S&amp;P 500 below its high', pct(dd.now), dd.now > -0.05 ? 'at a record close' : 'high of ' + day(dd.high_day) + ', ' + dd.days_from_high + ' days ago', dd.now < -10 ? 'ps-bad' : '');
    h += t('Worst since 1996', pct(dd.worst), day(dd.worst_high) + ' to ' + day(dd.worst_low) + (dd.worst_recovered ? '; back at the high ' + day(dd.worst_recovered) : '; not yet regained'), 'ps-bad');
    h += t('Declines of 10% or more', String(dec.length), n20 + ' of them 20% or more since 1996' + (open ? '; one still open (' + open.depth + '%)' : ''));
    if (isNum(mv.last)) h += t('Last day\'s move', pct(mv.last, 2), 'larger than ' + Math.round(mv.last_rank) + '% of days since 1996 (' + day(mv.last_day) + ')', cls(mv.last));
    return h;
  }

  function declineTable(D, sort) {
    var dec = ((D.spx || {}).declines || []).slice();
    if (sort === 'depth') dec.sort(function (a, b) { return a.depth - b.depth; });
    else dec.reverse();
    var worst = Math.min.apply(null, dec.map(function (e) { return e.depth; }).concat([-10]));
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">High</th><th class="l">Low</th><th class="l" style="min-width:180px">Depth</th><th>Days down</th><th class="l">Back at the high</th><th>Days to recover</th></tr></thead><tbody>';
    dec.forEach(function (e) {
      var wpx = Math.round(Math.abs(e.depth) / Math.abs(worst) * 150), bear = e.depth <= -20;
      h += '<tr><td class="l">' + day(e.high) + '</td><td class="l">' + day(e.low) + '</td><td class="l"><span class="ps-ddbar" style="width:' + wpx + 'px;background:' + (bear ? COL.bad : '#c98a5a') + '"></span> ' + e.depth.toFixed(1) + '%' + (bear ? ' <span class="ps-chip">bear market</span>' : '') + '</td><td>' + num(e.down_days, 0) + '</td>' +
           '<td class="l">' + (e.recovered ? day(e.recovered) : '<b class="ps-bad">not yet</b>') + '</td><td>' + (e.up_days != null ? num(e.up_days, 0) : '–') + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* every asset's distance from its high and its worst since 1996: S&P 500 first, then nearest to its high */
  function ddBoard(D, group) {
    var list = (D.assets || []).filter(function (a) { return group === 'all' || a.group === group || a.sym === 'SPY'; });
    var worst = Math.min.apply(null, list.map(function (a) { return a.dd.worst; }).concat([-10]));
    var sc = function (v) { return Math.round(Math.abs(v) / Math.abs(worst) * 160); };
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Asset</th><th class="l" style="min-width:200px">Below its high now · worst since 1996</th><th>Now</th><th>Days since the high</th><th>Worst</th><th class="l">Worst low</th><th class="l">Regained</th></tr></thead><tbody>';
    list.forEach(function (a) {
      var d = a.dd;
      h += '<tr class="' + (a.sym === 'SPY' ? 'ps-pin' : '') + '"><td class="l"><button type="button" class="ps-name" data-dd-asset="' + esc(a.sym) + '">' + esc(a.name) + '</button><span class="ps-sym">' + esc(a.sym) + '</span>' + (a.stale ? ' <span class="ps-chip">stale</span>' : '') + '</td>' +
           '<td class="l"><span class="ps-ddtrack" style="width:' + sc(worst) + 'px"><span class="ps-ddworst" style="width:' + sc(d.worst) + 'px"></span><span class="ps-ddnow" style="width:' + sc(d.now) + 'px"></span></span></td>' +
           '<td class="' + (d.now <= -20 ? 'ps-bad' : d.now > -2 ? 'ps-good' : '') + '">' + pct(d.now) + '</td><td>' + num(d.days_from_high, 0) + '</td><td class="ps-bad">' + pct(d.worst) + '</td>' +
           '<td class="l">' + day(d.worst_low) + '</td><td class="l">' + (d.worst_recovered ? monthYear(d.worst_recovered) + ' (' + Math.round(d.worst_days_back / 30.4) + ' months)' : '<span class="ps-bad">not yet</span>') + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* risk against return over a window: volatility across, yearly return up, the S&P 500 marked */
  function riskSvg(D, win, opt) {
    opt = opt || {};
    var pts = (D.assets || []).filter(function (a) { var r = (a.risk || {})[win]; return r && isNum(r.ret) && isNum(r.vol); }).map(function (a) { return { a: a, x: a.risk[win].vol, y: a.risk[win].ret }; });
    if (!pts.length) return '<p class="ps-note">No asset has this window.</p>';
    var W = Math.max(340, opt.width || 900), H = Math.round(Math.min(520, Math.max(320, W * 0.5))), L = 56, R = 18, T = 14, B = 40, w = W - L - R, h = H - T - B;
    var xs = pts.map(function (p) { return p.x; }), ys = pts.map(function (p) { return p.y; });
    var x0 = 0, x1 = Math.max.apply(null, xs) * 1.08, y0 = Math.min(0, Math.min.apply(null, ys)), y1 = Math.max(0, Math.max.apply(null, ys));
    var yp = (y1 - y0) * 0.08; y0 -= yp; y1 += yp;
    var X = function (v) { return L + (v - x0) / (x1 - x0) * w; }, Y = function (v) { return T + h - (v - y0) / (y1 - y0) * h; };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="risk against return">';
    niceTicks(x0, x1, 6).forEach(function (v) { s += '<line x1="' + X(v).toFixed(1) + '" x2="' + X(v).toFixed(1) + '" y1="' + T + '" y2="' + (T + h) + '" stroke="' + COL.grid + '"/><text class="ps-ax" x="' + X(v).toFixed(1) + '" y="' + (T + h + 15) + '" text-anchor="middle">' + v + '%</text>'; });
    niceTicks(y0, y1, 6).forEach(function (v) { s += '<line x1="' + L + '" x2="' + (L + w) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (v === 0 ? '#4a4535' : COL.grid) + '"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + pct(v, 0) + '</text>'; });
    s += '<text class="ps-ax" x="' + (L + w / 2) + '" y="' + (H - 4) + '" text-anchor="middle">volatility, a year →</text><text class="ps-ax" transform="translate(12 ' + (T + h / 2) + ') rotate(-90)" text-anchor="middle">return, a year →</text>';
    var spx = pts.filter(function (p) { return p.a.sym === 'SPY'; })[0];
    if (spx && spx.x > 0) {   // the S&P 500's return per unit of swing as a line from the origin
      var k = spx.y / spx.x, ex = x1, ey = k * ex;
      if (ey > y1) { ey = y1; ex = y1 / k; } if (ey < y0) { ey = y0; ex = y0 / k; }
      s += '<line x1="' + X(0).toFixed(1) + '" y1="' + Y(0).toFixed(1) + '" x2="' + X(ex).toFixed(1) + '" y2="' + Y(ey).toFixed(1) + '" stroke="' + COL.acc + '" stroke-dasharray="4 4" opacity=".6"/>';
    }
    var used = [];
    pts.forEach(function (p) {
      var c = GROUP_COL[p.a.group] || COL.dim, isS = p.a.sym === 'SPY', cx = X(p.x), cy = Y(p.y);
      s += '<circle cx="' + cx.toFixed(1) + '" cy="' + cy.toFixed(1) + '" r="' + (isS ? 7 : 5) + '" fill="' + (isS ? COL.acc : c) + '" fill-opacity="' + (isS ? 1 : 0.75) + '" stroke="#0C0B09"><title>' + esc(p.a.name + ': ' + pct(p.y) + ' a year, volatility ' + num(p.x, 1) + '%') + '</title></circle>';
      if (!used.some(function (u) { return Math.abs(u[0] - cx) < 30 && Math.abs(u[1] - cy) < 10; }) || isS) {
        used.push([cx, cy]);
        s += '<text class="ps-val" x="' + (cx + 8).toFixed(1) + '" y="' + (cy + 4).toFixed(1) + '" style="font-size:10px' + (isS ? ';fill:' + COL.acc + ';font-weight:600' : '') + '">' + esc(isS ? 'S&P 500' : p.a.sym) + '</text>';
      }
    });
    return s + '</svg>';
  }

  function riskTable(D, win) {
    var list = (D.assets || []).filter(function (a) { var r = (a.risk || {})[win]; return r && isNum(r.ret); });
    var spx = list.filter(function (a) { return a.sym === 'SPY'; }), rest = list.filter(function (a) { return a.sym !== 'SPY'; });
    rest.sort(function (a, b) { return b.risk[win].ret - a.risk[win].ret; });
    var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Asset</th><th>Return a year</th><th>Volatility</th><th>Return per unit of swing</th><th>Worst drawdown in the window</th></tr></thead><tbody>';
    spx.concat(rest).forEach(function (a) {
      var r = a.risk[win];
      h += '<tr class="' + (a.sym === 'SPY' ? 'ps-pin' : '') + '"><td class="l"><span class="ps-dot" style="background:' + (GROUP_COL[a.group] || COL.dim) + '"></span>' + esc(a.name) + '<span class="ps-sym">' + esc(a.sym) + '</span></td>' +
           '<td class="' + cls(r.ret) + '">' + pct(r.ret) + '</td><td>' + num(r.vol, 1) + '%</td><td>' + num(r.ratio, 2) + '</td><td class="ps-bad">' + pct(r.dd) + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* how the S&P 500's daily moves spread since 1996, with the last move marked */
  function movesSvg(mv, opt) {
    opt = opt || {};
    if (!mv || !mv.bins) return '';
    var W = Math.max(340, opt.width || 900), H = 230, L = 44, R = 14, T = 16, B = 30, w = W - L - R, h = H - T - B;
    var nb = mv.bins.length, mx = Math.max.apply(null, mv.bins), bw = w / nb;
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="how the daily moves spread">';
    mv.bins.forEach(function (c, i) {
      var lo = -mv.cap + i * mv.step, hh = c / mx * h, col = lo >= 0 ? COL.good : COL.bad;
      s += '<rect x="' + (L + i * bw + 0.5).toFixed(1) + '" y="' + (T + h - hh).toFixed(1) + '" width="' + Math.max(1, bw - 1).toFixed(1) + '" height="' + Math.max(0.5, hh).toFixed(1) + '" fill="' + col + '" fill-opacity=".7"><title>' + esc(pct(lo, 2) + ' to ' + pct(lo + mv.step, 2) + ': ' + c + ' days') + '</title></rect>';
    });
    for (var v = -mv.cap; v <= mv.cap + 1e-9; v += 1) {
      var xx = L + (v + mv.cap) / (2 * mv.cap) * w;
      s += '<text class="ps-ax" x="' + xx.toFixed(1) + '" y="' + (H - 12) + '" text-anchor="middle">' + (v === -mv.cap ? '≤' : v === mv.cap ? '≥' : '') + pct(v, 0) + '</text>';
    }
    if (isNum(mv.last)) {
      var lx = L + (Math.max(-mv.cap, Math.min(mv.cap, mv.last)) + mv.cap) / (2 * mv.cap) * w;
      s += '<line x1="' + lx.toFixed(1) + '" x2="' + lx.toFixed(1) + '" y1="' + T + '" y2="' + (T + h) + '" stroke="' + COL.acc + '" stroke-width="2"/><text class="ps-val" x="' + (lx + (lx > W / 2 ? -6 : 6)).toFixed(1) + '" y="' + (T + 10) + '" text-anchor="' + (lx > W / 2 ? 'end' : 'start') + '" style="fill:' + COL.acc + '">last day ' + pct(mv.last, 2) + '</text>';
    }
    return s + '</svg>';
  }

  /* 1% days up and down in each calendar year (2% days darker), the current year so far */
  function bigDaysSvg(mv, opt) {
    opt = opt || {};
    var yrs = (mv || {}).years || [];
    if (!yrs.length) return '';
    var W = Math.max(340, opt.width || 900), H = 240, L = 40, R = 14, T = 14, B = 24, w = W - L - R, h = H - T - B;
    var mx = Math.max(10, Math.max.apply(null, yrs.map(function (y) { return Math.max(y[2], y[3]); })));
    var y0 = T + h / 2, bw = w / yrs.length;
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="days of 1% or more each year">';
    s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y0 + '" y2="' + y0 + '" stroke="#4a4535"/><text class="ps-ax" x="' + (L - 4) + '" y="' + (T + 8) + '" text-anchor="end">' + mx + '</text><text class="ps-ax" x="' + (L - 4) + '" y="' + (T + h) + '" text-anchor="end">' + mx + '</text>' +
         '<text class="ps-ax" x="' + (L + 4) + '" y="' + (T + 8) + '">days up</text><text class="ps-ax" x="' + (L + 4) + '" y="' + (T + h) + '">days down</text>';
    yrs.forEach(function (y, i) {
      var x = L + i * bw + 1, bwi = Math.max(2, bw - 2), u1 = y[2] / mx * h / 2, d1 = y[3] / mx * h / 2, u2 = y[4] / mx * h / 2, d2 = y[5] / mx * h / 2;
      s += '<rect x="' + x.toFixed(1) + '" y="' + (y0 - u1).toFixed(1) + '" width="' + bwi.toFixed(1) + '" height="' + u1.toFixed(1) + '" fill="' + COL.good + '" fill-opacity=".45"><title>' + y[0] + ': ' + y[2] + ' days up 1% or more, ' + y[4] + ' up 2% or more</title></rect>';
      s += '<rect x="' + x.toFixed(1) + '" y="' + (y0 - u2).toFixed(1) + '" width="' + bwi.toFixed(1) + '" height="' + u2.toFixed(1) + '" fill="' + COL.good + '"/>';
      s += '<rect x="' + x.toFixed(1) + '" y="' + y0.toFixed(1) + '" width="' + bwi.toFixed(1) + '" height="' + d1.toFixed(1) + '" fill="' + COL.bad + '" fill-opacity=".45"><title>' + y[0] + ': ' + y[3] + ' days down 1% or more, ' + y[5] + ' down 2% or more</title></rect>';
      s += '<rect x="' + x.toFixed(1) + '" y="' + y0.toFixed(1) + '" width="' + bwi.toFixed(1) + '" height="' + d2.toFixed(1) + '" fill="' + COL.bad + '"/>';
      if (+y[0] % (yrs.length > 20 ? 4 : 2) === 0 || i === yrs.length - 1) s += '<text class="ps-ax" x="' + (x + bwi / 2).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + y[0] + (i === yrs.length - 1 ? '*' : '') + '</text>';
    });
    return s + '</svg>';
  }

  /* ------------------------------------------------------------------ mount */

  function mount(win, which) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, H2 = null;
    function press(attr, val) { Array.prototype.forEach.call(doc.querySelectorAll('[' + attr + ']'), function (b) { b.setAttribute('aria-pressed', String(b.getAttribute(attr) === val)); }); }
    function fail(e, what) { $('ps-status').innerHTML = '<span class="ps-warn">The ' + what + ' could not be read (' + esc(e && e.message) + ').</span>'; }
    var tmr;

    if (which === 'market-scatter') {
      var st = { x: 'pe', y: 'roe', xlog: true, ylog: false, uni: 'sp', off: {}, size: true, med: true, q: '', hl: '', limit: 150, preset: 'value_quality' };
      var coords = [], view = [900, 520];
      var canLog = function (id) { var f = fieldById(D, id); return f.unit === 'x' || f.unit === '$B'; };
      var draw = function () {
        var xf = fieldById(D, st.x), yf = fieldById(D, st.y);
        st.xlog = st.xlog && canLog(st.x); st.ylog = st.ylog && canLog(st.y);
        $('ms-xlog').setAttribute('aria-pressed', String(st.xlog)); $('ms-ylog').setAttribute('aria-pressed', String(st.ylog));
        $('ms-xlog').disabled = !canLog(st.x); $('ms-ylog').disabled = !canLog(st.y);
        var pts = scatterPoints(D, st.x, st.y, { universe: st.uni, sectors: st.off, xlog: st.xlog, ylog: st.ylog });
        var all = scatterPoints(D, st.x, st.y, { universe: st.uni, xlog: st.xlog, ylog: st.ylog });
        var box = $('ms-chart');
        var r = scatterSvg(D, pts, xf, yf, { width: width(box), xlog: st.xlog, ylog: st.ylog, spx: (D.spx || {}).values, sectorMed: st.med ? D.sector_medians : null, sectors: st.off, size: st.size, hl: st.hl });
        box.innerHTML = r.svg; coords = r.coords; view = r.view || view;
        $('ms-legend').innerHTML = sectorLegend(D, all, st.off);
        var pre = (D.presets || []).filter(function (p) { return p.id === st.preset; })[0];
        $('ms-read').innerHTML = (pre && pre.x === st.x && pre.y === st.y ? esc(pre.read) + ' ' : '') + pts.length + ' companies plotted. The gold diamond and dashed lines are the S&amp;P 500' + (r.quad ? '; the corner counts show how many companies sit on each side of it' : '') + '. Squares are sector medians of S&amp;P 500 members. A dashed ring sits beyond the edge of the axis and is pinned to it.';
        $('ms-tip').innerHTML = 'Point at a dot for its numbers; a click opens its chart.';
        $('ms-sectors').innerHTML = sectorMedianTable(D, xf, yf);
        var t = scatterTable(D, pts, xf, yf, st.q, st.limit);
        $('ms-table').innerHTML = t.html;
        $('ms-count').textContent = t.shown < t.n ? 'showing ' + t.shown + ' of ' + t.n : t.n + ' shown';
        $('ms-more').style.display = t.shown < t.n ? '' : 'none';
      };
      var pointAt = function (e) {
        var svg = $('ms-chart').querySelector('svg'); if (!svg) return null;
        var b = svg.getBoundingClientRect(), px = (e.clientX - b.left) / b.width * view[0], py = (e.clientY - b.top) / b.height * view[1];
        return nearest(coords, px, py, 16);
      };
      var tapped = null;
      var showTip = function (p) {
        var xf = fieldById(D, st.x), yf = fieldById(D, st.y);
        $('ms-tip').innerHTML = p ? '<b>' + esc(p.t) + '</b> ' + esc(p.name || '') + ' · ' + esc(p.industry || p.sector) + ' · ' + esc(xf.label) + ' <b>' + fmtField(xf, p.x) + '</b> · ' + esc(yf.label) + ' <b>' + fmtField(yf, p.y) + '</b> · ' + fmtField({ id: 'mcap', unit: '$B' }, p.m) + (p.lead ? ' · industry leader' : '') + (tapped === p.t ? ' · tap again for its chart' : '') : 'Point at a dot for its numbers; a click opens its chart.';
      };
      doc.addEventListener('mousemove', function (e) {
        if (!D || !e.target.closest || !e.target.closest('#ms-chart')) return;
        showTip(pointAt(e));
      });
      doc.addEventListener('click', function (e) {
        if (!D || !e.target.closest) return;
        if (e.target.closest('#ms-chart')) {
          var p = pointAt(e);
          if (!p) return;
          var touch = win.matchMedia && win.matchMedia('(hover: none)').matches;
          if (touch && tapped !== p.t) { tapped = p.t; showTip(p); return; }   // a phone has no hover: the first tap shows the numbers
          win.location.href = chartHref(p.t); return;
        }
        var t = e.target.closest('[data-ms-preset],[data-ms-uni],[data-ms-sec],#ms-xlog,#ms-ylog,#ms-size,#ms-med,#ms-more,#ms-swap'); if (!t) return;
        if (t.hasAttribute('data-ms-preset')) {
          var pr = (D.presets || []).filter(function (p) { return p.id === t.getAttribute('data-ms-preset'); })[0];
          if (pr) { st.preset = pr.id; st.x = pr.x; st.y = pr.y; st.xlog = !!pr.xlog; st.ylog = !!pr.ylog; $('ms-x').value = st.x; $('ms-y').value = st.y; press('data-ms-preset', pr.id); }
        } else if (t.hasAttribute('data-ms-uni')) { st.uni = t.getAttribute('data-ms-uni'); press('data-ms-uni', st.uni); }
        else if (t.hasAttribute('data-ms-sec')) { var s = t.getAttribute('data-ms-sec'); if (st.off[s]) delete st.off[s]; else st.off[s] = true; }
        else if (t.id === 'ms-xlog') st.xlog = !st.xlog;
        else if (t.id === 'ms-ylog') st.ylog = !st.ylog;
        else if (t.id === 'ms-size') { st.size = !st.size; t.setAttribute('aria-pressed', String(st.size)); }
        else if (t.id === 'ms-med') { st.med = !st.med; t.setAttribute('aria-pressed', String(st.med)); }
        else if (t.id === 'ms-more') st.limit += 300;
        else if (t.id === 'ms-swap') { var a = st.x; st.x = st.y; st.y = a; var l = st.xlog; st.xlog = st.ylog; st.ylog = l; $('ms-x').value = st.x; $('ms-y').value = st.y; }
        draw();
      });
      doc.addEventListener('change', function (e) {
        if (!D || !e.target) return;
        if (e.target.id === 'ms-x') { st.x = e.target.value; st.xlog = canLog(st.x) && (st.x === 'pe' || st.x === 'ps' || st.x === 'pb' || st.x === 'ev_ebitda' || st.x === 'mcap'); st.preset = ''; press('data-ms-preset', ''); draw(); }
        if (e.target.id === 'ms-y') { st.y = e.target.value; st.ylog = canLog(st.y) && st.y === 'mcap'; st.preset = ''; press('data-ms-preset', ''); draw(); }
      });
      doc.addEventListener('input', function (e) {
        if (!D || !e.target || e.target.id !== 'ms-q') return;
        st.q = e.target.value; var Q = st.q.trim().toUpperCase();
        st.hl = (D.rows || []).some(function (r) { return r[0] === Q; }) ? Q : '';
        draw();
      });
      fetchJson(win, '/data/market-scatter.json').then(function (d) {
        D = d;
        var u = D.universe || {}, a = D.as_of || {};
        $('ps-status').innerHTML = 'Prices up to <b>' + day(a.prices) + '</b>; company figures up to <b>' + day(a.book) + '</b>. ' + num(u.n, 0) + ' companies worth $500 million or more, ' + (u.sp500 || 0) + ' of them in the S&amp;P 500 and ' + (u.leaders || 0) + ' industry leaders. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        $('ms-presets').innerHTML = (D.presets || []).map(function (p) { return '<button type="button" class="ps-btn" data-ms-preset="' + esc(p.id) + '" aria-pressed="' + (p.id === st.preset) + '">' + esc(p.name) + '</button>'; }).join('');
        $('ms-x').innerHTML = fieldOptions(D, st.x); $('ms-y').innerHTML = fieldOptions(D, st.y);
        draw();
        $('ps-sources').innerHTML = sourcesHtml(D) + '<p class="ps-fine">' + esc((D.spx || {}).note || '') + '</p>';
      }).catch(function (e) { fail(e, 'market scatter document'); });
      win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (D) draw(); }, 200); });
    } else if (which === 'drawdowns') {
      var sd = { asset: 'SPY', from: '', sort: 'date', group: 'all', win: '10y' };
      var drawUw = function () {
        var a = assetById(D, sd.asset) || {}, box = $('dd-uw');
        $('dd-uw-title').textContent = (a.sym === 'SPY' ? 'S&P 500' : a.name || sd.asset) + ' below its high';
        box.innerHTML = H ? underwaterSvg(H, sd.asset, { width: width(box), from: sd.from, declines: sd.asset === 'SPY' ? (D.spx || {}).declines : null }) : '<p class="ps-note">Reading the weekly history…</p>';
        var s2 = ((H2 || {}).series || {})[sd.asset];
        $('dd-yc').innerHTML = s2 ? yearChangeSvg(s2.yc, { width: width(box), from: sd.from }) : '';
        var d = a.dd;
        $('dd-uw-note').innerHTML = d ? esc(a.name) + ' is ' + (d.now > -0.05 ? '<b>at a record close</b>' : '<b>' + pct(d.now) + '</b> below its high of ' + day(d.high_day)) + '. Its worst since ' + Math.max(sd.asset === 'BTCUSD' ? 2014 : 1996, +String(a.from || '1996').slice(0, 4)) + ' was <b>' + pct(d.worst) + '</b>, from ' + day(d.worst_high) + ' to ' + day(d.worst_low) + (d.worst_recovered ? ', regained ' + day(d.worst_recovered) + '.' : ', not yet regained.') + (a.carried_to && a.carried_to > '1996' ? ' Before ' + day(a.carried_to) + ' the line follows ' + esc(a.carried_with) + '.' : '') : '';
      };
      var drawAll = function () {
        $('dd-tiles').innerHTML = ddTiles(D);
        drawUw();
        $('dd-declines').innerHTML = declineTable(D, sd.sort);
        $('dd-board').innerHTML = ddBoard(D, sd.group);
        var rb = $('dd-risk');
        rb.innerHTML = riskSvg(D, sd.win, { width: width(rb) });
        $('dd-risk-table').innerHTML = riskTable(D, sd.win);
        var mv = (D.spx || {}).moves, mb = $('dd-moves');
        mb.innerHTML = movesSvg(mv, { width: width(mb) });
        $('dd-big').innerHTML = bigDaysSvg(mv, { width: width(mb) });
        if (mv) $('dd-moves-note').innerHTML = 'Every trading day since ' + day(mv.since) + ' (' + num(mv.n, 0) + ' days); ' + mv.up_share + '% of them closed higher. Biggest rise ' + pct((mv.biggest_up[0] || [])[1], 2) + ' (' + day((mv.biggest_up[0] || [])[0]) + '), biggest fall ' + pct((mv.biggest_down[0] || [])[1], 2) + ' (' + day((mv.biggest_down[0] || [])[0]) + '). The last day\'s move was ' + (isNum(mv.last_sigmas) ? Math.abs(mv.last_sigmas).toFixed(1) + ' times the typical daily swing' : '') + '.';
      };
      doc.addEventListener('click', function (e) {
        if (!D || !e.target.closest) return;
        var t = e.target.closest('[data-dd-asset],[data-dd-span],[data-dd-sort],[data-dd-group],[data-dd-win]'); if (!t) return;
        if (t.hasAttribute('data-dd-asset')) { sd.asset = t.getAttribute('data-dd-asset'); $('dd-pick').value = sd.asset; drawUw(); var s = $('s-uw'); if (s && s.scrollIntoView && t.closest('#dd-board')) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); return; }
        if (t.hasAttribute('data-dd-span')) { sd.from = t.getAttribute('data-dd-span'); press('data-dd-span', sd.from); drawUw(); return; }
        if (t.hasAttribute('data-dd-sort')) { sd.sort = t.getAttribute('data-dd-sort'); press('data-dd-sort', sd.sort); $('dd-declines').innerHTML = declineTable(D, sd.sort); return; }
        if (t.hasAttribute('data-dd-group')) { sd.group = t.getAttribute('data-dd-group'); press('data-dd-group', sd.group); $('dd-board').innerHTML = ddBoard(D, sd.group); return; }
        if (t.hasAttribute('data-dd-win')) { sd.win = t.getAttribute('data-dd-win'); press('data-dd-win', sd.win); var rb = $('dd-risk'); rb.innerHTML = riskSvg(D, sd.win, { width: width(rb) }); $('dd-risk-table').innerHTML = riskTable(D, sd.win); }
      });
      doc.addEventListener('change', function (e) { if (D && e.target && e.target.id === 'dd-pick') { sd.asset = e.target.value; drawUw(); } });
      fetchJson(win, '/data/asset-risk.json').then(function (d) {
        D = d;
        var a = assetById(D, 'SPY');
        $('ps-status').innerHTML = 'Closes up to <b>' + day(D.stocks_as_of || D.as_of) + '</b> (crypto and currencies to ' + day(D.as_of) + '). ' + (D.assets || []).length + ' assets' + (a ? '; the S&amp;P 500 is <b>' + pct(a.dd.now) + '</b> from its high' : '') + '. Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
        $('dd-pick').innerHTML = (D.assets || []).map(function (x) { return '<option value="' + esc(x.sym) + '"' + (x.sym === sd.asset ? ' selected' : '') + '>' + esc(x.sym === 'SPY' ? 'S&P 500' : x.name) + '</option>'; }).join('');
        var spans = [['', 'Since 1996'], ['2016-12', '10 years'], ['2021-12', '5 years'], ['2023-12', '3 years']];
        $('dd-spans').innerHTML = spans.map(function (p) { return '<button type="button" class="ps-btn" data-dd-span="' + p[0] + '" aria-pressed="' + (p[0] === sd.from) + '">' + p[1] + '</button>'; }).join('');
        var groups = ['all'].concat((D.assets || []).map(function (x) { return x.group; }).filter(function (g, i, arr) { return arr.indexOf(g) === i; }));
        $('dd-groups').innerHTML = groups.map(function (g) { return '<button type="button" class="ps-btn" data-dd-group="' + esc(g) + '" aria-pressed="' + (g === sd.group) + '">' + esc(g === 'all' ? 'Every asset' : g) + '</button>'; }).join('');
        $('dd-wins').innerHTML = [['1y', '1 year'], ['3y', '3 years'], ['5y', '5 years'], ['10y', '10 years']].map(function (p) { return '<button type="button" class="ps-btn" data-dd-win="' + p[0] + '" aria-pressed="' + (p[0] === sd.win) + '">' + p[1] + '</button>'; }).join('');
        drawAll();
        $('ps-sources').innerHTML = sourcesHtml(D) + '<p class="ps-fine">' + esc((D.spx || {}).note || '') + '</p>';
        fetchJson(win, '/data/asset-risk/history.json').then(function (h) { H = h; drawUw(); }).catch(function () { $('dd-uw').innerHTML = '<p class="ps-note">The weekly history could not be read.</p>'; });
        fetchJson(win, '/data/asset-returns/history.json').then(function (h) { H2 = h; drawUw(); }).catch(function () {});
      }).catch(function (e) { fail(e, 'drawdown document'); });
      win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (D) drawAll(); }, 200); });
    }
  }

  return { VERSION: VERSION, fmtField: fmtField, axisLab: axisLab, logTicks: logTicks, scatterPoints: scatterPoints, axisRange: axisRange, niceTicks: niceTicks, quadrantCounts: quadrantCounts,
           scatterSvg: scatterSvg, nearest: nearest, fieldOptions: fieldOptions, sectorLegend: sectorLegend, sectorMedianTable: sectorMedianTable,
           scatterTable: scatterTable, median: median, underwaterSvg: underwaterSvg, yearChangeSvg: yearChangeSvg, ddTiles: ddTiles,
           declineTable: declineTable, ddBoard: ddBoard, riskSvg: riskSvg, riskTable: riskTable, movesSvg: movesSvg, bigDaysSvg: bigDaysSvg, mount: mount };
});
