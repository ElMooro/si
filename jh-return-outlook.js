/* jh-return-outlook.js 1.0.0: the return outlook page (return-outlook.html) over justhodl-return-outlook's
 * data/return-outlook.json and data/return-outlook/history.json.
 *
 * Khalid, 2026-12-13: "You should also add in watch: where system would anazlyze and predict return over 1m , 6, 1
 * year based on history."
 *
 * The page shows:
 *   - the outlook for the S&P 500 over 1 month, 6 months and 1 year: the expected change, its usual size, the chance
 *     of a gain, the range of past misses and how good the record of such calls has been;
 *   - the ten readings behind it, the ones pushing hardest first, where each sits in its history and what the S&P 500
 *     did next when it sat there; a click draws the reading since 1990;
 *   - every call made month by month since 1975 next to what happened, under the S&P 500 and its year change;
 *   - the record by era, and the past months that looked most like today with what came next.
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHReturnOutlook = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var HZ = [['1m', '1 month'], ['6m', '6 months'], ['12m', '1 year']];
  var C = { good: '#5cc8a8', bad: '#e07a6a', line: '#e8e2d4', grid: '#2B2820', call: '#F0B429', usual: '#8a836f', band: '#3A3628', blue: '#8fb3e8' };
  var COL = { month: 0, spx: 1, call_1m: 2, actual_1m: 3, call_6m: 4, actual_6m: 5, call_12m: 6, actual_12m: 7, up_12m: 8 };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function pct(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function pts(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 1 : d) : '–'; }
  function mon(m) { return m ? MONTHS[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4) : '–'; }
  function cls(v) { return !isNum(v) ? 'ro-dim' : v > 0 ? 'ro-good' : v < 0 ? 'ro-bad' : ''; }
  function tone(verdict) { return /better/i.test(verdict || '') ? 'ro-good' : /worse/i.test(verdict || '') ? 'ro-bad' : 'ro-mid'; }
  function plainRecord(r) {
    return { strong: 'a strong record', useful: 'a useful record', weak: 'a weak record', 'not reliable': 'no reliable record', untested: 'not tested yet' }[r] || r || '–';
  }

  /* The range bar: the spread of past misses around the outlook (10th to 90th), the middle, the usual result and 0. */
  function rangeBar(h) {
    if (!h || !isNum(h.range_low) || !isNum(h.range_high)) return '';
    var lo = Math.min(h.range_low, 0, h.usual || 0), hi = Math.max(h.range_high, 0, h.usual || 0);
    var pad = (hi - lo) * 0.06 || 1; lo -= pad; hi += pad;
    var W = 300, X = function (v) { return (W * (v - lo) / (hi - lo)).toFixed(1); };
    var o = '<svg class="ro-range" viewBox="0 0 ' + W + ' 46" role="img" aria-label="Range of outcomes from ' + pct(h.range_low) + ' to ' + pct(h.range_high) + '">';
    o += '<rect x="' + X(h.range_low) + '" y="12" width="' + (X(h.range_high) - X(h.range_low)).toFixed(1) + '" height="12" rx="3" fill="' + C.band + '"/>';
    o += '<line x1="' + X(0) + '" x2="' + X(0) + '" y1="6" y2="30" stroke="#6a6455" stroke-dasharray="2 2"/>';
    if (isNum(h.usual)) o += '<line x1="' + X(h.usual) + '" x2="' + X(h.usual) + '" y1="8" y2="28" stroke="' + C.usual + '" stroke-width="2"/>';
    o += '<line x1="' + X(h.expected) + '" x2="' + X(h.expected) + '" y1="4" y2="32" stroke="' + C.call + '" stroke-width="3"/>';
    o += '<text x="' + X(h.range_low) + '" y="43" class="ro-ax" text-anchor="start">' + pct(h.range_low, 0) + '</text>';
    o += '<text x="' + X(h.range_high) + '" y="43" class="ro-ax" text-anchor="end">' + pct(h.range_high, 0) + '</text>';
    return o + '</svg>';
  }

  function tilesHtml(D) {
    var hz = D.horizons || {};
    return HZ.map(function (p) {
      var h = hz[p[0]];
      if (!h) return '<div class="ws-tile"><div class="ws-tl">' + p[1] + '</div><div class="ws-tv ro-dim">–</div></div>';
      return '<div class="ws-tile ro-tile" data-ro-h="' + p[0] + '"><div class="ws-tl">S&amp;P 500, next ' + p[1] + '</div>' +
        '<div class="ws-tv ' + cls(h.expected - h.usual) + '">' + pct(h.expected) + ' <span class="ro-of">usual ' + pct(h.usual) + '</span></div>' +
        '<div><span class="ro-chip ' + tone(h.verdict) + '">' + esc(h.verdict) + '</span></div>' +
        rangeBar(h) +
        '<div class="ws-ts">Chance of a gain <b>' + (isNum(h.prob_up) ? h.prob_up.toFixed(0) + '%' : '–') + '</b> (usual ' + (isNum(h.usual_up) ? h.usual_up.toFixed(0) + '%' : '–') + '). ' +
        'Eight in ten past outcomes fell between ' + pct(h.range_low, 0) + ' and ' + pct(h.range_high, 0) + '. ' +
        'The 30 most similar past months averaged ' + pct(h.look_alike_mean) + ', up ' + (isNum(h.look_alike_up) ? h.look_alike_up.toFixed(0) : '–') + '% of the time. Calls like this have ' + esc(plainRecord(h.record)) + '.</div></div>';
    }).join('') + '<div class="ro-key"><span><i style="background:' + C.call + '"></i>outlook</span><span><i style="background:' + C.usual + '"></i>usual result</span><span><i style="background:' + C.band + ';height:8px"></i>8 in 10 past outcomes</span><span><i style="background:#6a6455"></i>zero</span></div>';
  }

  function fmtNow(f) {
    if (!isNum(f.now)) return '–';
    if (/jobs|curve|credit|fed12/.test(f.key)) return pts(f.now, 2) + ' pts';
    return pct(f.now);
  }

  function factorTable(D) {
    var fs = (D.factors || []).slice().sort(function (a, b) { return Math.abs(b.push_12m || 0) - Math.abs(a.push_12m || 0); });
    var mx = Math.max.apply(null, fs.map(function (f) { return Math.abs(f.push_12m || 0); }).concat([0.5]));
    var rows = fs.map(function (f) {
      var g = (f.groups || {})[f.third] || {}, all = f.groups || {};
      var w = Math.min(50, 50 * Math.abs(f.push_12m || 0) / mx);
      var bar = '<span class="ro-push"><i style="' + ((f.push_12m || 0) >= 0 ? 'left:50%;background:' + C.good : 'right:50%;background:' + C.bad) + ';width:' + w.toFixed(1) + '%"></i></span>';
      var z = isNum(f.z) ? Math.max(-2.5, Math.min(2.5, f.z)) : 0;
      var meter = '<span class="ro-meter" title="' + esc(f.third || '') + ' third of its history"><i style="left:' + (50 + z * 20).toFixed(1) + '%"></i></span>';
      return '<tr data-ro-factor="' + esc(f.key) + '"><td class="l"><button type="button" class="ro-name">' + esc(f.label) + '</button><div class="ro-sub">high means ' + esc(f.high_means) + '</div></td>' +
        '<td>' + fmtNow(f) + '</td><td class="l">' + meter + ' <span class="ro-dim">' + esc(f.third || '–') + '</span></td>' +
        '<td class="l">' + bar + ' <span class="' + cls(f.push_12m) + '">' + pts(f.push_12m) + '</span></td>' +
        '<td class="' + cls(g['12m']) + '">' + pct(g['12m']) + '</td><td>' + (isNum(g['12m_up']) ? g['12m_up'].toFixed(0) + '%' : '–') + '</td>' +
        '<td class="ro-dim">' + ['low', 'middle', 'high'].map(function (k) { return pct((all[k] || {})['12m'], 0); }).join(' / ') + '</td></tr>';
    }).join('');
    return '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Reading</th><th>Now</th><th class="l">Where it sits in its history</th><th class="l">Push on the 1-year outlook (points)</th><th>Next 12 months from here</th><th>Up</th><th>Low / middle / high third</th></tr></thead><tbody>' + rows + '</tbody></table></div>';
  }

  function factorSvg(f, opts) {
    opts = opts || {};
    var s = (f && f.series || []).filter(function (p) { return isNum(p[1]); });
    if (s.length < 12) return '<p class="ws-note">No history for this reading.</p>';
    var W = opts.width || 980, H = 220, L = 52, R = 20, T = 10, B = 26;
    var vs = s.map(function (p) { return p[1]; }).concat(f.cuts || []);
    var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs); if (hi - lo < 1e-6) { hi += 1; lo -= 1; }
    var X = function (k) { return L + (W - L - R) * k / (s.length - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var o = ['<svg class="ro-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(f.label) + ' since 1990">'];
    (f.cuts || []).forEach(function (c) { if (isNum(c)) o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(c).toFixed(1) + '" y2="' + Y(c).toFixed(1) + '" stroke="#5a5444" stroke-dasharray="4 3"/><text x="' + (L - 6) + '" y="' + (Y(c) + 4).toFixed(1) + '" class="ro-ax" text-anchor="end">' + c.toFixed(1) + '</text>'); });
    var d = s.map(function (p, k) { return (k ? 'L' : 'M') + X(k).toFixed(1) + ',' + Y(p[1]).toFixed(1); }).join('');
    o.push('<path d="' + d + '" fill="none" stroke="' + C.blue + '" stroke-width="1.4"/>');
    s.forEach(function (p, k) { if (p[0].slice(5) === '01' && +p[0].slice(0, 4) % 5 === 0) o.push('<text x="' + X(k).toFixed(1) + '" y="' + (H - 8) + '" class="ro-ax ro-yr" text-anchor="middle">' + p[0].slice(0, 4) + '</text>'); });
    o.push('<circle cx="' + X(s.length - 1).toFixed(1) + '" cy="' + Y(s[s.length - 1][1]).toFixed(1) + '" r="3.5" fill="' + C.call + '"/>');
    return o.join('') + '</svg>';
  }

  /* The calls chart: S&P 500 (log) on top, the call for the chosen horizon against what happened, the S&P 500's
   * change from a year before at the bottom. */
  function callsSvg(Hh, opts) {
    opts = opts || {};
    var hk = opts.horizon || '12m', from = opts.from || '1975-01', W = opts.width || 980;
    var spx = (Hh.spx || []).filter(function (p) { return p[0] >= from && isNum(p[1]); });
    if (spx.length < 24) return '<p class="ws-note">Not enough history yet.</p>';
    var byM = {}; (Hh.calls || []).forEach(function (r) { byM[r[0]] = r; });
    var ci = COL['call_' + hk], ai = COL['actual_' + hk];
    var px = {}; (Hh.spx || []).forEach(function (p) { px[p[0]] = p[1]; });
    function yoyOf(m) { var y = +m.slice(0, 4) - 1, k = y + m.slice(4); return isNum(px[k]) ? (px[m] / px[k] - 1) * 100 : null; }
    var n = spx.length, L = 52, R = 60, T = 10, aH = 170, g1 = 22, bH = 170, g2 = 22, cH = 90, H = T + aH + g1 + bH + g2 + cH + 26;
    var X = function (k) { return L + (W - L - R) * k / (n - 1); };
    var lv = spx.map(function (p) { return Math.log(p[1]); }), lo = Math.min.apply(null, lv), hi = Math.max.apply(null, lv);
    var YA = function (v) { return T + aH * (1 - (Math.log(v) - lo) / (hi - lo || 1)); };
    var calls = spx.map(function (p) { var r = byM[p[0]]; return r ? r[ci] : null; }), acts = spx.map(function (p) { var r = byM[p[0]]; return r ? r[ai] : null; });
    var bv = calls.concat(acts).filter(isNum).map(Math.abs), bmax = Math.max(5, Math.ceil(Math.max.apply(null, bv.concat([0])) / 10) * 10);
    var yb0 = T + aH + g1, YB = function (v) { return yb0 + bH / 2 - (bH / 2) * v / bmax; };
    var yoys = spx.map(function (p) { return yoyOf(p[0]); }), ymax = Math.max(20, Math.ceil(Math.max.apply(null, yoys.filter(isNum).map(Math.abs).concat([0])) / 10) * 10);
    var yc0 = yb0 + bH + g2, YC = function (v) { return yc0 + cH / 2 - (cH / 2) * v / ymax; };
    var o = ['<svg class="ro-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Calls against what happened">'];
    for (var e = Math.ceil(lo / Math.LN2); e <= hi / Math.LN2 + 1e-9; e += 1) {
      var y = YA(Math.pow(2, e)); o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="' + C.grid + '"/><text x="' + (L - 6) + '" y="' + (y + 4).toFixed(1) + '" class="ro-ax" text-anchor="end">' + Math.round(Math.pow(2, e)) + '</text>');
    }
    o.push('<path d="' + spx.map(function (p, k) { return (k ? 'L' : 'M') + X(k).toFixed(1) + ',' + YA(p[1]).toFixed(1); }).join('') + '" fill="none" stroke="' + C.line + '" stroke-width="1.3"/>');
    o.push('<text x="' + (L + 4) + '" y="' + (T + 12) + '" class="ro-ax">S&amp;P 500 (log scale)</text>');
    [bmax, bmax / 2, 0, -bmax / 2, -bmax].forEach(function (v) { o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + YB(v).toFixed(1) + '" y2="' + YB(v).toFixed(1) + '" stroke="' + (v === 0 ? '#5a5444' : C.grid) + '"/><text x="' + (L - 6) + '" y="' + (YB(v) + 4).toFixed(1) + '" class="ro-ax" text-anchor="end">' + pts(v, 0) + '%</text>'); });
    var bw = Math.max(1, (W - L - R) / n * 0.9);
    acts.forEach(function (v, k) { if (isNum(v)) o.push('<rect x="' + (X(k) - bw / 2).toFixed(1) + '" y="' + Math.min(YB(0), YB(v)).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.abs(YB(v) - YB(0)).toFixed(1) + '" fill="' + (v >= 0 ? C.good : C.bad) + '" opacity=".45"/>'); });
    var dc = '', pen = false; calls.forEach(function (v, k) { if (isNum(v)) { dc += (pen ? 'L' : 'M') + X(k).toFixed(1) + ',' + YB(v).toFixed(1); pen = true; } else pen = false; });
    o.push('<path d="' + dc + '" fill="none" stroke="' + C.call + '" stroke-width="1.8"/>');
    o.push('<text x="' + (L + 4) + '" y="' + (yb0 + 12) + '" class="ro-ax">outlook made each month (gold) and what the S&amp;P 500 did over the next ' + ({ '1m': 'month', '6m': '6 months', '12m': 'year' })[hk] + ' (bars)</text>');
    o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + YC(0).toFixed(1) + '" y2="' + YC(0).toFixed(1) + '" stroke="#5a5444"/>');
    yoys.forEach(function (v, k) { if (isNum(v)) o.push('<rect x="' + (X(k) - bw / 2).toFixed(1) + '" y="' + Math.min(YC(0), YC(v)).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.abs(YC(v) - YC(0)).toFixed(1) + '" fill="' + (v >= 0 ? C.good : C.bad) + '" opacity=".75"/>'); });
    o.push('<text x="' + (L + 4) + '" y="' + (yc0 + 10) + '" class="ro-ax">S&amp;P 500 change from a year before</text>');
    o.push('<text x="' + (L - 6) + '" y="' + (YC(ymax) + 8).toFixed(1) + '" class="ro-ax" text-anchor="end">' + pts(ymax, 0) + '%</text><text x="' + (L - 6) + '" y="' + (YC(-ymax)).toFixed(1) + '" class="ro-ax" text-anchor="end">' + pts(-ymax, 0) + '%</text>');
    var step = n > 300 ? 5 : n > 120 ? 2 : 1;
    spx.forEach(function (p, k) { if (p[0].slice(5) === '01' && +p[0].slice(0, 4) % step === 0) o.push('<text x="' + X(k).toFixed(1) + '" y="' + (H - 8) + '" class="ro-ax ro-yr" text-anchor="middle">' + p[0].slice(0, 4) + '</text>'); });
    o.push('<rect class="ro-hit" x="' + L + '" y="0" width="' + (W - L - R) + '" height="' + H + '" fill="transparent" data-n="' + n + '" data-from="' + esc(spx[0][0]) + '"/>');
    return o.join('') + '</svg>';
  }

  function tipFor(Hh, hk, month) {
    var r = (Hh.calls || []).filter(function (x) { return x[0] === month; })[0];
    var px = (Hh.spx || []).filter(function (p) { return p[0] === month; })[0];
    var t = '<span><b>' + mon(month) + '</b></span><span>S&amp;P 500 <b>' + (px && isNum(px[1]) ? px[1].toLocaleString('en-US', { maximumFractionDigits: 0 }) : '–') + '</b></span>';
    if (r) t += '<span><i style="background:' + C.call + '"></i>outlook ' + pct(r[COL['call_' + hk]]) + '</span><span>what happened ' + (isNum(r[COL['actual_' + hk]]) ? pct(r[COL['actual_' + hk]]) : 'not known yet') + '</span>';
    return t;
  }

  function recordTable(D) {
    var T = D.test || {}, rows = [];
    HZ.forEach(function (p) {
      var per = T[p[0]] || {};
      Object.keys(per).forEach(function (era) {
        var s = per[era]; if (!s) return;
        rows.push('<tr' + (era === 'all' ? ' class="ws-total"' : '') + '><td class="l">' + p[1] + '</td><td class="l">' + (era === 'all' ? 'every year' : esc(era)) + '</td><td>' + s.months + '</td>' +
          '<td class="' + cls(s.rank_corr) + '">' + (isNum(s.rank_corr) ? s.rank_corr.toFixed(2) : '–') + '</td>' +
          '<td class="' + cls(s.top_third_mean) + '">' + pct(s.top_third_mean) + '</td><td class="' + cls(s.bottom_third_mean) + '">' + pct(s.bottom_third_mean) + '</td>' +
          '<td class="' + cls(s.spread) + '">' + pts(s.spread) + '</td><td>' + (isNum(s.side_right_pct) ? s.side_right_pct.toFixed(0) + '%' : '–') + '</td><td>' + pct(s.actual_mean) + '</td></tr>');
      });
    });
    return '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Horizon</th><th class="l">Years</th><th>Months</th><th>Rank match</th><th>Most hopeful third: what came</th><th>Least hopeful third: what came</th><th>Gap (pts)</th><th>Right side of usual</th><th>Average result</th></tr></thead><tbody>' + rows.join('') + '</tbody></table></div>' +
      '<p class="ws-fine">Rank match is how well the calls ranked what came next (1 is perfect, 0 is none). A clear gap between the most and least hopeful thirds means the calls told good times from bad. Monthly calls overlap for 6 months and 1 year, so the months are not independent.</p>';
  }

  function analogTable(D) {
    var a = D.analogs || [];
    if (!a.length) return '<p class="ws-note">No look-alike months.</p>';
    var avg = function (k) { var xs = a.map(function (x) { return x[k]; }).filter(isNum); return xs.length ? xs.reduce(function (s, v) { return s + v; }, 0) / xs.length : null; };
    return '<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Month</th><th>S&amp;P 500</th><th>Next month</th><th>Next 6 months</th><th>Next year</th><th>Trend vs 10-month</th><th>Baa spread</th><th>Curve</th></tr></thead><tbody>' +
      a.map(function (x) {
        return '<tr><td class="l">' + mon(x.month) + '</td><td>' + (isNum(x.spx) ? x.spx.toLocaleString('en-US', { maximumFractionDigits: 0 }) : '–') + '</td><td class="' + cls(x.next_1m) + '">' + pct(x.next_1m) + '</td><td class="' + cls(x.next_6m) + '">' + pct(x.next_6m) + '</td><td class="' + cls(x.next_12m) + '">' + pct(x.next_12m) + '</td><td>' + pct(x.trend) + '</td><td>' + pts(x.credit, 2) + '</td><td>' + pts(x.curve, 2) + '</td></tr>';
      }).join('') + '<tr class="ws-total"><td class="l">Average</td><td></td><td class="' + cls(avg('next_1m')) + '">' + pct(avg('next_1m')) + '</td><td class="' + cls(avg('next_6m')) + '">' + pct(avg('next_6m')) + '</td><td class="' + cls(avg('next_12m')) + '">' + pct(avg('next_12m')) + '</td><td></td><td></td><td></td></tr></tbody></table></div>';
  }

  function sourcesHtml(D) {
    var m = D.method || {}, s = D.sources || {};
    return '<p class="ws-note">' + esc(m.text || '') + ' Returns are ' + esc(m.returns || 'price changes') + '. Better or worse than usual means at least ' +
      Object.keys(m.verdict_band_pp || {}).map(function (k) { return m.verdict_band_pp[k] + ' points (' + ({ '1m': '1 month', '6m': '6 months', '12m': '1 year' })[k] + ')'; }).join(', ') + ' from the usual result. This is a reading of history, not advice.</p>' +
      '<ul class="ws-rules">' + Object.keys(s).map(function (k) { return '<li>' + esc(s[k]) + '</li>'; }).join('') + '</ul>' +
      ((D.missing || []).length ? '<p class="ws-fine ws-warn">Not read on this run: ' + esc(D.missing.join('; ')) + '</p>' : '');
  }

  function statusHtml(D) {
    var h = D.head || {}, x = D.extras || {};
    return 'As of <b>' + mon(h.as_of) + '</b>, S&amp;P 500 <b>' + (isNum(h.spx) ? h.spx.toLocaleString('en-US', { maximumFractionDigits: 0 }) : '–') + '</b>. ' + esc(h.headline || '') +
      (x.vix ? ' · VIX ' + x.vix.value : '') + (x.hy ? ' · high-yield spread ' + x.hy.value + ' pts' : '') + ' · updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC';
  }

  function mount(el, opts) {
    opts = opts || {};
    var base = opts.base || '';
    var st = { hk: '12m', from: '1975-01', factor: null };
    var D = null, Hh = null;
    function q(s) { return el.querySelector(s); }
    function drawCalls() {
      var host = q('#ro-calls'); if (!host || !Hh) return;
      host.innerHTML = callsSvg(Hh, { horizon: st.hk, from: st.from });
      el.querySelectorAll('[data-ro-hz]').forEach(function (b) { b.setAttribute('aria-pressed', b.getAttribute('data-ro-hz') === st.hk ? 'true' : 'false'); });
      el.querySelectorAll('[data-ro-span]').forEach(function (b) { b.setAttribute('aria-pressed', b.getAttribute('data-ro-span') === st.from ? 'true' : 'false'); });
      var svg = host.querySelector('svg'), hit = host.querySelector('.ro-hit'), tip = q('#ro-tip');
      if (!svg || !hit) return;
      var months = (Hh.spx || []).filter(function (p) { return p[0] >= st.from && isNum(p[1]); }).map(function (p) { return p[0]; });
      svg.addEventListener('mousemove', function (ev) {
        var r = svg.getBoundingClientRect(), vb = svg.viewBox.baseVal, x = (ev.clientX - r.left) * vb.width / r.width;
        var L = +hit.getAttribute('x'), w = +hit.getAttribute('width'), k = Math.round((x - L) / w * (months.length - 1));
        if (k >= 0 && k < months.length && tip) tip.innerHTML = tipFor(Hh, st.hk, months[k]);
      });
    }
    function drawFactor(key) {
      var f = (D.factors || []).filter(function (x) { return x.key === key; })[0], box = q('#ro-fbox');
      if (!f || !box) return;
      st.factor = key; box.hidden = false;
      q('#ro-ftitle').textContent = f.label + ' since 1990 · now ' + fmtNow(f) + ', ' + (f.third || '–') + ' third of its history (dashed lines split the thirds)';
      q('#ro-fchart').innerHTML = factorSvg(f);
    }
    function render() {
      q('#ro-status').innerHTML = statusHtml(D);
      q('#ro-tiles').innerHTML = tilesHtml(D);
      q('#ro-factors').innerHTML = factorTable(D);
      q('#ro-record').innerHTML = recordTable(D);
      q('#ro-analogs').innerHTML = analogTable(D);
      q('#ro-sources').innerHTML = sourcesHtml(D);
      el.querySelectorAll('[data-ro-factor]').forEach(function (tr) { tr.addEventListener('click', function () { drawFactor(tr.getAttribute('data-ro-factor')); }); });
      drawCalls();
    }
    el.addEventListener('click', function (ev) {
      var b = ev.target.closest('[data-ro-hz],[data-ro-span]'); if (!b) return;
      if (b.hasAttribute('data-ro-hz')) st.hk = b.getAttribute('data-ro-hz');
      if (b.hasAttribute('data-ro-span')) st.from = b.getAttribute('data-ro-span');
      drawCalls();
    });
    var bust = '?t=' + Math.floor(Date.now() / 300000);
    return fetch(base + '/data/return-outlook.json' + bust).then(function (r) { if (!r.ok) throw new Error('document ' + r.status); return r.json(); }).then(function (d) {
      D = d; render();
      return fetch(base + '/data/return-outlook/history.json' + bust).then(function (r) { return r.ok ? r.json() : null; }).then(function (h) { Hh = h; drawCalls(); });
    }).catch(function (e) {
      var s = q('#ro-status'); if (s) s.innerHTML = '<span class="ws-warn">The return outlook could not be read (' + esc(e.message) + ').</span>';
    });
  }

  return { VERSION: VERSION, rangeBar: rangeBar, tilesHtml: tilesHtml, factorTable: factorTable, factorSvg: factorSvg, callsSvg: callsSvg, tipFor: tipFor, recordTable: recordTable, analogTable: analogTable, sourcesHtml: sourcesHtml, statusHtml: statusHtml, mount: mount };
});
