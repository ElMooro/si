/* jh-factor-model.js 1.0.0 — factor-model.html
   Draws data/factor-model.json, data/factor-model/stocks.json (engine justhodl-factor-model).
   Sections: read + tiles, factor return heat grid (market first, styles, sectors), growth of $1 per style, crowding
   gauges with their monthly history, the S&P 500's tilt and risk split, each style since 1996 (growth, drawdown,
   12-month return every month, years grid with the change on a year), factor correlation, every stock's exposures
   (S&P 500 first, then leaders, largest first; #t=TICKER opens one), method. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var WIN = [['1d', '1D'], ['1w', '1W'], ['1m', '1M'], ['3m', '3M'], ['6m', '6M'], ['ytd', 'YTD'], ['1y', '1Y'], ['all', 'Model']];
  var SPAN = { '1d': 0.6, '1w': 1.5, '1m': 3, '3m': 5, '6m': 8, 'ytd': 10, '1y': 12, 'all': 15 };
  var STY = ['value', 'momentum', 'size', 'quality', 'lowvol', 'beta'];
  var SNAME = { market: 'Market', value: 'Value', momentum: 'Momentum', size: 'Size', quality: 'Quality', lowvol: 'Low volatility', beta: 'Beta' };
  var SCOL = { market: '#e8ebf1', value: '#f7c948', momentum: '#39ff14', size: '#4da3ff', quality: '#c77dff', lowvol: '#00e5ff', beta: '#ff6b6b' };
  var PART = [['cheapness', 'Dear long side'], ['together', 'Move together'], ['swings', 'Swings'], ['run', '12-month run'], ['hedge_funds', 'Hedge funds lean']];

  var D = null, ST = null, BY = {};
  var S = { retset: 'all', rsort: null, rdir: -1, cumf: ['market', 'value', 'momentum', 'quality', 'lowvol'], cumr: 'all', spf: 'momentum',
            longf: 'momentum', longv: 'growth', yearsv: 'ret', set: 'sp', q: '', ssort: null, sdir: -1, t: null };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function fp(v, nd) { if (!num(v)) return '—'; nd = nd == null ? (Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 10 ? 1 : 2) : nd; return (v > 0 ? '+' : '') + v.toFixed(nd) + '%'; }
  function fx(v, nd) { return num(v) ? (v > 0 ? '+' : '') + v.toFixed(nd == null ? 2 : nd) : '—'; }
  function col(v, span) {
    if (!num(v)) return '#15171c';
    if (window.JHDesign && window.JHDesign.heat) return window.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)), a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.15 + 0.85 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.15 + 0.85 * a).toFixed(3) + ')';
  }
  function ink(bg) { return (window.JHDesign && window.JHDesign.ink && /^#/.test(bg)) ? window.JHDesign.ink(bg) : '#f2f4f7'; }
  function cell(v, span, txt) { var b = col(v, span); return '<td class="fm-c" style="background:' + b + ';color:' + ink(b) + '">' + txt + '</td>'; }
  function lvlCol(score) { return !num(score) ? '#646b78' : score >= 70 ? '#ff1744' : score >= 58 ? '#ff9f1c' : score >= 42 ? '#a6acb8' : score >= 30 ? '#4da3ff' : '#39ff14'; }

  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }
  function chips(el, items, cur, onpick, multi) {
    if (!el) return;
    el.innerHTML = items.map(function (it) {
      var on = multi ? cur.indexOf(it[0]) >= 0 : it[0] === cur;
      return '<button type="button" class="fm-chip' + (on ? ' on' : '') + '" data-k="' + esc(it[0]) + '">' + (it[2] ? '<i style="background:' + it[2] + '"></i>' : '') + esc(it[1]) + '</button>';
    }).join('');
    el.querySelectorAll('button').forEach(function (b) { b.onclick = function () { onpick(b.getAttribute('data-k')); }; });
  }
  function tipShow(e, html) {
    var t = $('fm-tip'); if (!t) return;
    t.innerHTML = html; t.style.display = 'block';
    var x = (e.clientX || 0) + 14, y = (e.clientY || 0) + 14;
    if (x + 320 > (window.innerWidth || 1400)) x = (e.clientX || 0) - 330;
    if (y + 200 > (window.innerHeight || 900)) y = (e.clientY || 0) - 200;
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function tipHide() { var t = $('fm-tip'); if (t) t.style.display = 'none'; }

  /* ---------------------------------------------------------------- a line chart in SVG */
  function lineChart(svg, lines, o) {
    if (!svg) return;
    o = o || {};
    var W = 1000, H = o.h || 320, L = 8, R = 92, T = 12, B = 24;
    var xs = [];
    lines.forEach(function (l) { l.pts.forEach(function (p) { xs.push(p[0]); }); });
    xs = xs.filter(function (v, i, a) { return a.indexOf(v) === i; }).sort();
    if (xs.length < 2) { svg.innerHTML = '<text x="20" y="40">Not enough history yet.</text>'; return; }
    var xi = {}; xs.forEach(function (x, i) { xi[x] = i; });
    var lo = Infinity, hi = -Infinity;
    lines.forEach(function (l) { l.pts.forEach(function (p) { if (num(p[1])) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); } }); });
    if (o.zero != null) { lo = Math.min(lo, o.zero); hi = Math.max(hi, o.zero); }
    if (!(hi > lo)) { hi = lo + 1; }
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    var X = function (i) { return L + (W - L - R) * i / (xs.length - 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); };
    var out = '';
    // end labels: one per line at its last value, pushed apart; a grid value that would sit under one is left out
    var ends = [];
    lines.forEach(function (l, n) { if (!l.bars && l.label !== false) { var lp = null; l.pts.forEach(function (p) { if (num(p[1])) lp = p; }); if (lp) ends.push({ n: n, y: Y(lp[1]) + 4 }); } });
    ends.sort(function (a, b) { return a.y - b.y; });
    for (var e = 1; e < ends.length; e++) if (ends[e].y - ends[e - 1].y < 14) ends[e].y = ends[e - 1].y + 14;
    var endY = {}; ends.forEach(function (x) { endY[x.n] = x.y; });
    var near = function (y) { return ends.some(function (x) { return Math.abs(x.y - y) < 13; }); };
    for (var k = 0; k <= 4; k++) {
      var v = lo + (hi - lo) * k / 4, y = Y(v);
      out += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/>' + (near(y + 4) ? '' : '<text x="' + (W - R + 4) + '" y="' + (y + 4) + '">' + esc(o.fmt ? o.fmt(v) : v.toFixed(2)) + '</text>');
    }
    if (o.zero != null) out += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(o.zero) + '" y2="' + Y(o.zero) + '"/>';
    var step = Math.max(1, Math.round(xs.length / 6));
    for (var j = 0; j < xs.length; j += step) out += '<text x="' + X(j) + '" y="' + (H - 6) + '" text-anchor="' + (j === 0 ? 'start' : 'middle') + '">' + esc(String(xs[j]).slice(0, o.xlen || 7)) + '</text>';
    lines.forEach(function (l, n) {
      if (l.area) {
        var a = '', first = null, last = null;
        l.pts.forEach(function (p) { if (!num(p[1])) return; var px = X(xi[p[0]]); if (first == null) first = px; last = px; a += (a ? 'L' : 'M') + px.toFixed(1) + ',' + Y(p[1]).toFixed(1); });
        if (a) out += '<path d="' + a + 'L' + last.toFixed(1) + ',' + Y(o.zero || 0).toFixed(1) + 'L' + first.toFixed(1) + ',' + Y(o.zero || 0).toFixed(1) + 'Z" fill="' + l.c + '" fill-opacity="0.18" stroke="none"/>';
      }
      var d = '';
      l.pts.forEach(function (p) { if (num(p[1])) d += (d ? 'L' : 'M') + X(xi[p[0]]).toFixed(1) + ',' + Y(p[1]).toFixed(1); });
      out += '<path d="' + d + '" fill="none" stroke="' + l.c + '" stroke-width="' + (l.w || 1.6) + '" vector-effect="non-scaling-stroke"/>';
      var lp = null; l.pts.forEach(function (p) { if (num(p[1])) lp = p; });
      if (lp && l.label !== false) out += '<text x="' + (W - R + 4) + '" y="' + (endY[n] != null ? endY[n] : Y(lp[1]) + 4) + '" style="fill:' + l.c + '">' + esc((l.name || '').slice(0, 9)) + '</text>';
    });
    svg.innerHTML = out;
    svg.onmousemove = function (e) {
      var r = svg.getBoundingClientRect ? svg.getBoundingClientRect() : null;
      if (!r || !r.width) return;
      var i = Math.round((((e.clientX - r.left) / r.width) * W - L) / ((W - L - R) / (xs.length - 1)));
      i = Math.max(0, Math.min(xs.length - 1, i));
      var x = xs[i], html = '<b>' + esc(x) + '</b>';
      lines.forEach(function (l) { var p = l.pts.filter(function (q) { return q[0] === x; })[0]; if (p && num(p[1])) html += '<br><span style="color:' + l.c + '">' + esc(l.name) + '</span> ' + esc(o.fmt ? o.fmt(p[1]) : p[1]); });
      tipShow(e, html);
    };
    svg.onmouseleave = tipHide;
  }
  function spark(pts, c) {
    if (!pts || pts.length < 2) return '<svg class="fm-spark"></svg>';
    var W = 240, H = 42, d = '';
    pts.forEach(function (p, i) { d += (i ? 'L' : 'M') + (W * i / (pts.length - 1)).toFixed(1) + ',' + (H - 3 - (H - 6) * p[1] / 100).toFixed(1); });
    var y70 = (H - 3 - (H - 6) * 0.7).toFixed(1);
    return '<svg class="fm-spark" viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="none"><line x1="0" x2="' + W + '" y1="' + y70 + '" y2="' + y70 + '" stroke="#ff1744" stroke-opacity=".35" stroke-dasharray="3 3"/><path d="' + d + '" fill="none" stroke="' + c + '" stroke-width="1.6" vector-effect="non-scaling-stroke"/></svg>';
  }
  function gauge(score) {
    var c = lvlCol(score), a = num(score) ? Math.max(0, Math.min(100, score)) / 100 : 0;
    var ang = Math.PI * (1 - a), cx = 120, cy = 82, r = 66;
    var x = cx + r * Math.cos(ang), y = cy - r * Math.sin(ang);
    return '<svg class="fm-gauge" viewBox="0 0 240 92"><path d="M54,82 A66,66 0 0 1 186,82" fill="none" stroke="#1a1d24" stroke-width="12" stroke-linecap="round"/>' +
      (a > 0 ? '<path d="M54,82 A66,66 0 ' + (a > 0.5 ? 0 : 0) + ' 1 ' + x.toFixed(1) + ',' + y.toFixed(1) + '" fill="none" stroke="' + c + '" stroke-width="12" stroke-linecap="round"/>' : '') +
      '<text x="120" y="78" text-anchor="middle" style="fill:' + c + ';font-size:26px;font-weight:800">' + (num(score) ? Math.round(score) : '—') + '</text></svg>';
  }

  /* ---------------------------------------------------------------- read, tiles */
  function factorBy(id) { return (D.factors || []).filter(function (f) { return f.id === id; })[0]; }
  function drawRead() {
    var m = D.model || {};
    $('fm-status').textContent = 'Model ' + (m.from || '?') + ' to ' + (D.as_of || '?') + ' · ' + (m.stocks || 0).toLocaleString() + ' stocks · ' + (m.sessions || 0) + ' sessions · built ' + String(D.generated_at || '').slice(0, 16).replace('T', ' ') + ' UTC';
    $('fm-read').innerHTML = (D.summary || []).map(function (l) { return '<p>' + esc(l) + '</p>'; }).join('');
    var html = '', mk = factorBy('market');
    if (mk) html += '<div class="fm-tile"><h3>Market · 1 month</h3><b style="color:' + ((mk.ret['1m'] || 0) >= 0 ? 'var(--up)' : 'var(--dn)') + '">' + fp(100 * (mk.ret['1m'] || 0)) + '</b><div>1 year ' + fp(100 * (mk.ret['1y'] || 0)) + ' · vol ' + (num(mk.vol_model) ? (100 * mk.vol_model).toFixed(1) + '%' : '—') + '</div></div>';
    STY.forEach(function (s) {
      var f = factorBy(s); if (!f) return;
      var r1 = f.ret['1m'], c = (D.crowding || []).filter(function (x) { return x.id === s; })[0];
      html += '<div class="fm-tile"><h3>' + esc(SNAME[s]) + ' · 1 month</h3><b style="color:' + (num(r1) ? (r1 >= 0 ? 'var(--up)' : 'var(--dn)') : 'var(--tx3)') + '">' + fp(num(r1) ? 100 * r1 : null) + '</b><div>YTD ' + fp(num(f.ret.ytd) ? 100 * f.ret.ytd : null) +
        (c && num(c.score) ? ' · crowding <span style="color:' + lvlCol(c.score) + '">' + Math.round(c.score) + '</span>' : '') + '</div></div>';
    });
    $('fm-tiles').innerHTML = html;
  }

  /* ---------------------------------------------------------------- returns grid */
  function drawReturns() {
    chips($('fm-retset'), [['all', 'Market, styles, sectors'], ['styles', 'Styles'], ['sectors', 'Sectors']], S.retset, function (k) { S.retset = k; drawReturns(); });
    var rows = (D.factors || []).slice();
    var mk = rows.filter(function (f) { return f.kind === 'market'; });
    var st = rows.filter(function (f) { return f.kind === 'style'; });
    var se = rows.filter(function (f) { return f.kind === 'sector'; });
    function sortRows(a) {
      if (!S.rsort) return a;
      return a.slice().sort(function (x, y) { var p = S.rsort === 'vol' ? x.vol_model : x.ret[S.rsort], q = S.rsort === 'vol' ? y.vol_model : y.ret[S.rsort]; return S.rdir * ((num(p) ? p : -1e9) - (num(q) ? q : -1e9)); });
    }
    var groups = S.retset === 'styles' ? [['Styles', st]] : S.retset === 'sectors' ? [['Sectors', se]] : [['Styles', st], ['Sectors', se]];
    var head = '<thead><tr><th class="fm-n">Factor</th>' + WIN.map(function (w) { return '<th class="fm-h' + (S.rsort === w[0] ? ' on' : '') + '" data-k="' + w[0] + '">' + w[1] + '</th>'; }).join('') + '<th class="fm-h' + (S.rsort === 'vol' ? ' on' : '') + '" data-k="vol">Vol / yr</th></tr></thead>';
    function row(f, bench) {
      return '<tr' + (bench ? ' class="bench"' : '') + ' data-f="' + esc(f.id) + '"><th class="fm-n"><b>' + esc(f.name) + '</b><span>' + esc(f.note || (f.kind === 'sector' ? 'sector against the market' : 'the whole market, cap weighted')) + '</span></th>' +
        WIN.map(function (w) { var v = f.ret[w[0]]; return cell(num(v) ? 100 * v : null, SPAN[w[0]] * (f.kind === 'market' ? 2 : 1), fp(num(v) ? 100 * v : null)); }).join('') +
        '<td class="fm-c" style="color:var(--tx2)">' + (num(f.vol_model) ? (100 * f.vol_model).toFixed(1) + '%' : '—') + '</td></tr>';
    }
    var body = mk.map(function (f) { return row(f, true); }).join('');
    groups.forEach(function (g) { body += '<tr class="grp"><th colspan="' + (WIN.length + 2) + '">' + g[0] + '</th></tr>' + sortRows(g[1]).map(function (f) { return row(f); }).join(''); });
    $('fm-ret').innerHTML = '<table class="fm-t">' + head + '<tbody>' + body + '</tbody></table>';
    $('fm-ret').querySelectorAll('th.fm-h').forEach(function (th) {
      th.onclick = function () { var k = th.getAttribute('data-k'); if (S.rsort === k) S.rdir = -S.rdir; else { S.rsort = k; S.rdir = -1; } drawReturns(); };
    });
    $('fm-ret-note').textContent = 'A style return is what a portfolio long the stocks most exposed to it and short the least exposed made, with the market and sectors held flat. "Model" is everything since ' + ((D.model || {}).from || '') + '. Market first; the S&P 500 view is below.';
  }

  /* ---------------------------------------------------------------- growth of $1 */
  function drawCum() {
    var ids = ['market'].concat(STY);
    chips($('fm-cumf'), ids.map(function (s) { return [s, SNAME[s], SCOL[s]]; }), S.cumf, function (k) {
      var i = S.cumf.indexOf(k); if (i >= 0) S.cumf.splice(i, 1); else S.cumf.push(k); drawCum();
    }, true);
    chips($('fm-cumr'), [['3m', '3M'], ['1y', '1Y'], ['all', 'All']], S.cumr, function (k) { S.cumr = k; drawCum(); });
    var cu = D.cumulative || {}, days = cu.days || [], n = days.length;
    var from = S.cumr === '3m' ? Math.max(0, n - 63) : S.cumr === '1y' ? Math.max(0, n - 252) : 0;
    var lines = S.cumf.filter(function (s) { return (cu.series || {})[s]; }).map(function (s) {
      var arr = cu.series[s], base = from > 0 ? arr[from - 1] : 1, pts = [];
      for (var i = from; i < n; i++) pts.push([days[i], arr[i] / base]);
      return { name: SNAME[s], c: SCOL[s], pts: pts, w: s === 'market' ? 2.2 : 1.6 };
    });
    lineChart($('fm-cum'), lines, { zero: 1, fmt: function (v) { return '$' + v.toFixed(2); }, xlen: 10 });
  }

  /* ---------------------------------------------------------------- crowding */
  function drawCrowd() {
    var html = '';
    (D.crowding || []).forEach(function (c) {
      var lv = c.level || '—';
      html += '<div class="fm-card"><h3>' + esc(c.name) + '<em style="background:' + lvlCol(c.score) + '">' + esc(lv) + '</em></h3>' + gauge(c.score) +
        PART.map(function (p) {
          var v = (c.parts || {})[p[0]];
          return '<div class="fm-part"><span>' + p[1] + '</span><div><i style="width:' + (num(v) ? v : 0) + '%;background:' + lvlCol(v) + '"></i></div><b>' + (num(v) ? Math.round(v) : '—') + '</b></div>';
        }).join('') + spark(c.history, lvlCol(c.score)) +
        '<div class="mut" style="margin-top:3px">valuation spread ' + fx((c.raw || {}).value_spread) + ' · 12m run ' + fp(num((c.raw || {}).run_12m) ? 100 * c.raw.run_12m : null) + ' · short interest gap ' + fx((c.raw || {}).short_spread_pts, 1) + ' pts</div></div>';
    });
    $('fm-crowd').innerHTML = html || '<p class="mut">No crowding read yet.</p>';
    $('fm-crowd-note').textContent = D.crowding_rule || '';
  }

  /* ---------------------------------------------------------------- S&P 500 */
  function hbar(label, v, span, fmt) {
    var x = num(v) ? Math.max(-1, Math.min(1, v / span)) : 0, c = v >= 0 ? '#39ff14' : '#ff1744';
    var left = x >= 0 ? 50 : 50 + 50 * x, wd = Math.abs(50 * x);
    return '<div class="fm-hb"><span>' + esc(label) + '</span><div class="tr"><u></u><i style="left:' + left + '%;width:' + wd + '%;background:' + c + '"></i></div><b style="color:' + (num(v) ? c : 'var(--tx3)') + '">' + (fmt ? fmt(v) : fx(v)) + '</b></div>';
  }
  function drawSp() {
    var sp = D.sp500;
    if (!sp) { $('fm-sp').innerHTML = '<p class="mut">The S&amp;P 500 list was not read on this run.</p>'; return; }
    var ex = sp.exposure || {}, html = '<div class="fm-box"><h3>S&amp;P 500 · style tilt</h3>' + STY.map(function (s) { return hbar(SNAME[s], ex[s], 0.6); }).join('') +
      '<p class="fm-note">' + sp.members + ' members, ' + (num(sp.held_share) ? Math.round(100 * sp.held_share) + '% of its value in the model' : '') + '</p></div>';
    var co = sp.contrib || {}, tot = 0;
    Object.keys(co).forEach(function (k) { tot += Math.abs(co[k] || 0); });
    html += '<div class="fm-box"><h3>S&amp;P 500 · where its risk comes from</h3>' +
      [['market', 'Market'], ['sectors', 'Sectors']].concat(STY.map(function (s) { return [s, SNAME[s]]; })).map(function (p) {
        return hbar(p[1], num(co[p[0]]) ? 100 * co[p[0]] : null, 100, function (v) { return num(v) ? v.toFixed(1) + '%' : '—'; });
      }).join('') + '<p class="fm-note">Expected volatility ' + (num(sp.vol) ? (100 * sp.vol).toFixed(1) + '% a year' : '—') + ', ' + (num(sp.factor_share) ? Math.round(100 * sp.factor_share) + '% of it from factors' : '') + '. Shares of variance; a negative share lowers risk.</p></div>';
    var secs = sp.sectors || {};
    html += '<div class="fm-box"><h3>S&amp;P 500 · sector weights in the model</h3>' + Object.keys(secs).sort(function (a, b) { return (secs[b] || 0) - (secs[a] || 0); }).map(function (k) {
      return hbar(k, num(secs[k]) ? 100 * secs[k] : null, 40, function (v) { return num(v) ? v.toFixed(1) + '%' : '—'; });
    }).join('') + '</div>';
    $('fm-sp').innerHTML = html;
    chips($('fm-spf'), STY.map(function (s) { return [s, SNAME[s], SCOL[s]]; }), S.spf, function (k) { S.spf = k; drawSp(); });
    var j = STY.indexOf(S.spf) + 1;
    var pts = (sp.tilt_history || []).map(function (r) { return [r[0], r[j]]; });
    lineChart($('fm-sptilt'), [{ name: SNAME[S.spf], c: SCOL[S.spf], pts: pts, area: true }], { h: 190, zero: 0, fmt: function (v) { return fx(v); }, xlen: 7 });
  }

  /* ---------------------------------------------------------------- since 1996 */
  function drawLong() {
    var lr = D.long_record || {}, ids = ['market'].concat(STY).filter(function (s) { return lr[s]; });
    if (!ids.length) { $('fm-long-note').textContent = 'The long record is not in this run.'; return; }
    if (ids.indexOf(S.longf) < 0) S.longf = ids[0];
    chips($('fm-longf'), ids.map(function (s) { return [s, SNAME[s], SCOL[s]]; }), S.longf, function (k) { S.longf = k; drawLong(); });
    chips($('fm-longv'), [['growth', 'Growth of $1'], ['dd', 'Drawdown'], ['roll', '12-month return (YoY)']], S.longv, function (k) { S.longv = k; drawLong(); });
    var r = lr[S.longf], c = SCOL[S.longf], lines;
    if (S.longv === 'growth') lines = [{ name: SNAME[S.longf], c: c, pts: (r.growth || []).map(function (g) { return [g[0], g[1]]; }) }];
    else if (S.longv === 'dd') lines = [{ name: 'Drawdown', c: '#ff1744', area: true, pts: (r.growth || []).map(function (g) { return [g[0], 100 * g[2]]; }) }];
    else lines = [{ name: '12m', c: c, area: true, pts: (r.rolling_12m || []).map(function (g) { return [g[0], 100 * g[1]]; }) }];
    lineChart($('fm-long'), lines, { zero: S.longv === 'growth' ? 1 : 0, fmt: S.longv === 'growth' ? function (v) { return '$' + v.toFixed(2); } : function (v) { return fp(v, 1); } });
    var last = (r.rolling_12m || []).slice(-1)[0], ya = (r.rolling_12m || []).slice(-13)[0];
    $('fm-long-note').textContent = (r.what || '') + ' Shown from ' + r.from + ' (the file starts ' + r.file_from + ').' +
      (last ? ' Last 12 months: ' + fp(100 * last[1]) + (ya ? ', a year before ' + fp(100 * ya[1]) : '') + '.' : '');
    chips($('fm-yearsv'), [['ret', 'Return each year'], ['chg', 'Change on a year']], S.yearsv, function (k) { S.yearsv = k; drawLong(); });
    var years = {};
    ids.forEach(function (s) { (lr[s].yearly || []).forEach(function (y) { (years[y[0]] = years[y[0]] || {})[s] = y[1]; }); });
    var ys = Object.keys(years).sort().reverse();
    var head = '<thead><tr><th class="fm-n">Year</th>' + ids.map(function (s) { return '<th>' + esc(SNAME[s]) + '</th>'; }).join('') + '</tr></thead>';
    var body = ys.map(function (y) {
      return '<tr><th class="fm-n"><b>' + y + '</b></th>' + ids.map(function (s) {
        var v = years[y][s], p = (years[String(+y - 1)] || {})[s];
        var show = S.yearsv === 'chg' ? (num(v) && num(p) ? 100 * (v - p) : null) : (num(v) ? 100 * v : null);
        return cell(show, s === 'market' ? 30 : 15, S.yearsv === 'chg' ? (num(show) ? fx(show, 1) + ' pts' : '—') : fp(show, 1));
      }).join('') + '</tr>';
    }).join('');
    $('fm-years').innerHTML = '<table class="fm-t sm">' + head + '<tbody>' + body + '</tbody></table>';
  }

  /* ---------------------------------------------------------------- correlation */
  function drawCorr() {
    var c = D.correlation || {}, f = c.factors || [];
    if (!f.length) return;
    var head = '<thead><tr><th class="fm-n"></th>' + f.map(function (x) { return '<th>' + esc(SNAME[x] || x) + '</th>'; }).join('') + '</tr></thead>';
    var body = f.map(function (x, i) {
      return '<tr><th class="fm-n"><b>' + esc(SNAME[x] || x) + '</b></th>' + f.map(function (y, j) { var v = (c.matrix[i] || [])[j]; return i === j ? '<td class="fm-c" style="color:var(--tx3)">1</td>' : cell(v, 0.8, num(v) ? v.toFixed(2) : '—'); }).join('') + '</tr>';
    }).join('');
    $('fm-corr').innerHTML = '<table class="fm-t sm">' + head + '<tbody>' + body + '</tbody></table>';
  }

  /* ---------------------------------------------------------------- stocks */
  function stockRows() {
    var q = S.q.trim().toUpperCase(), rows = (ST && ST.stocks) || [];
    if (q) rows = rows.filter(function (r) { return r.t.indexOf(q) === 0 || String(r.n || '').toUpperCase().indexOf(q) >= 0; });
    else if (S.set === 'sp') rows = rows.filter(function (r) { return r.sp; });
    else if (S.set === 'ld') rows = rows.filter(function (r) { return r.ld; });
    if (S.ssort != null) {
      var k = S.ssort;
      rows = rows.slice().sort(function (a, b) {
        var x = k === 'tv' ? a.tv : k === 'fs' ? a.fs : k === 'mc' ? a.mc : (a.x || [])[k], y = k === 'tv' ? b.tv : k === 'fs' ? b.fs : k === 'mc' ? b.mc : (b.x || [])[k];
        return S.sdir * ((num(x) ? x : -1e9) - (num(y) ? y : -1e9));
      });
    }
    return rows;
  }
  function drawStocks() {
    if (!ST) { $('fm-stocks').innerHTML = '<p class="mut" style="padding:8px">Loading every stock…</p>'; return; }
    chips($('fm-set'), [['sp', 'S&P 500'], ['ld', 'Leaders'], ['all', 'All']], S.set, function (k) { S.set = k; drawStocks(); });
    var secs = ST.sectors || [], rows = stockRows(), shown = rows.slice(0, 400);
    var head = '<thead><tr><th class="fm-n">Stock</th><th class="fm-h' + (S.ssort === 'mc' ? ' on' : '') + '" data-k="mc">Value $bn</th>' +
      STY.map(function (s, i) { return '<th class="fm-h' + (S.ssort === i ? ' on' : '') + '" data-k="' + i + '">' + esc(SNAME[s]) + '</th>'; }).join('') +
      '<th class="fm-h' + (S.ssort === 'tv' ? ' on' : '') + '" data-k="tv">Risk / yr</th><th class="fm-h' + (S.ssort === 'fs' ? ' on' : '') + '" data-k="fs">From factors</th></tr></thead>';
    var body = shown.map(function (r) {
      return '<tr data-t="' + esc(r.t) + '"><th class="fm-n"><b>' + esc(r.t) + (r.sp ? '<span class="fm-badge" style="display:inline">S&amp;P</span>' : '') + (r.ld ? '<span class="fm-badge ld" style="display:inline">leader</span>' : '') + '</b><span>' + esc(r.n || '') + ' · ' + esc(secs[r.s] || '') + '</span></th>' +
        '<td style="color:var(--tx2)">' + (num(r.mc) ? r.mc.toLocaleString(undefined, { maximumFractionDigits: r.mc >= 100 ? 0 : 1 }) : '—') + '</td>' +
        (r.x || []).map(function (v) { return cell(v, 2, fx(v)); }).join('') +
        '<td style="color:var(--tx2)">' + (num(r.tv) ? (100 * r.tv).toFixed(0) + '%' : '—') + '</td><td style="color:var(--tx2)">' + (num(r.fs) ? Math.round(100 * r.fs) + '%' : '—') + '</td></tr>';
    }).join('');
    $('fm-stocks').innerHTML = '<table class="fm-t">' + head + '<tbody>' + body + '</tbody></table>';
    $('fm-stocks').querySelectorAll('th.fm-h').forEach(function (th) {
      th.onclick = function () { var k = th.getAttribute('data-k'); k = /^\d$/.test(k) ? +k : k; if (S.ssort === k) S.sdir = -S.sdir; else { S.ssort = k; S.sdir = -1; } drawStocks(); };
    });
    $('fm-stocks').querySelectorAll('tr[data-t]').forEach(function (tr) { tr.onclick = function () { openStock(tr.getAttribute('data-t'), true); }; });
    $('fm-stocks-note').textContent = rows.length.toLocaleString() + ' stocks in this view' + (rows.length > shown.length ? ', first ' + shown.length + ' shown (type a ticker to find any other)' : '') +
      '. Exposures are standard deviations against the whole market: +1 value means one standard deviation cheaper than the average stock. Risk is the model\'s expected volatility a year.';
  }
  function openStock(t, scroll) {
    var r = BY[t], box = $('fm-stock');
    if (!r || !box) return;
    S.t = t;
    var f = ST.fields || {}, parts = f.a || ['total', 'market', 'sector'].concat(STY).concat(['specific']);
    var html = '<div class="fm-box"><h3>' + esc(t) + ' · ' + esc(r.n || '') + ' <span class="mut">' + esc((ST.sectors || [])[r.s] || '') + '</span> <a href="/chart.html?t=' + encodeURIComponent(t) + '" style="float:right">Chart</a></h3>' +
      '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:12px"><div>' + STY.map(function (s, i) { return hbar(SNAME[s], (r.x || [])[i], 2.5); }).join('') + '</div><div>';
    var a = r.a || {};
    ['1m', '3m', '1y'].forEach(function (span) {
      var v = a[span]; if (!v) return;
      html += '<p class="fm-note" style="margin:4px 0 2px;color:var(--tx2)">' + span.toUpperCase() + ': ' + fp(100 * v[0]) + ' in all</p>' +
        parts.slice(1).map(function (p, i) { return hbar(SNAME[p] || (p === 'sector' ? 'Sector' : p === 'specific' ? 'Own news' : p), 100 * v[i + 1], 15, function (x) { return fp(x, 1); }); }).join('');
    });
    html += '</div></div><p class="fm-note">Return split: what the market, its sector and each style paid times this stock\'s exposure; "own news" is what is left. Risk ' + (num(r.tv) ? (100 * r.tv).toFixed(0) + '% a year' : '—') + ', ' + (num(r.fs) ? Math.round(100 * r.fs) + '% from factors' : '') + ', own risk ' + (num(r.sv) ? (100 * r.sv).toFixed(0) + '%' : '—') + '.</p></div>';
    box.innerHTML = html; box.style.display = 'block';
    try { if (window.history && history.replaceState) history.replaceState(null, '', '#t=' + encodeURIComponent(t)); } catch (e) {}
    if (scroll && box.scrollIntoView) box.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }

  /* ---------------------------------------------------------------- method */
  function drawMethod() {
    var m = D.model || {}, chk = m.check_vs_french || {};
    var html = '<ul>' + (m.method || []).map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') +
      (m.styles || []).map(function (s) { return '<li><b>' + esc(s.name) + '</b>: ' + esc(s.note) + '</li>'; }).join('') +
      Object.keys(chk).map(function (k) { return '<li>Check against Kenneth French\'s ' + esc(SNAME[k] || k) + ': correlation ' + (num(chk[k].corr) ? chk[k].corr.toFixed(2) : '—') + ' over ' + chk[k].months + ' months.</li>'; }).join('') +
      (D.notes || []).map(function (x) { return '<li class="mut">' + esc(x) + '</li>'; }).join('') + '</ul>';
    html += '<p class="fm-note">Sources: ' + (D.sources || []).map(function (s) { return s.url ? '<a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a>' : esc(s.name); }).join(' · ') +
      '. Reusable exposures for other engines: <a href="/' + esc((D.files || {}).exposures || 'data/factor-model/exposures.json') + '">' + esc((D.files || {}).exposures || '') + '</a>.</p>';
    $('fm-method').innerHTML = html;
  }

  function hashTicker() { var m = /[#&]t=([A-Za-z0-9.\-]+)/.exec(location.hash || ''); return m ? decodeURIComponent(m[1]).toUpperCase() : null; }

  function start() {
    gj('data/factor-model.json').then(function (d) {
      if (!d || !d.factors) { $('fm-status').textContent = 'The factor model has not published yet.'; return; }
      D = d;
      [drawRead, drawReturns, drawCum, drawCrowd, drawSp, drawLong, drawCorr, drawMethod, drawStocks].forEach(function (fn) {
        try { fn(); } catch (e) { if (window.console) console.warn('factor-model', fn.name, e); }
      });
      return gj('data/factor-model/stocks.json').then(function (s) {
        ST = s || { stocks: [] };
        (ST.stocks || []).forEach(function (r) { BY[r.t] = r; });
        drawStocks();
        var t = hashTicker();
        if (t && BY[t]) openStock(t, true);
      });
    });
    var q = $('fm-search');
    if (q) q.addEventListener('input', function () { S.q = q.value || ''; drawStocks(); var t = S.q.trim().toUpperCase(); if (BY[t]) openStock(t, false); });
    window.addEventListener('hashchange', function () { var t = hashTicker(); if (t && BY[t]) openStock(t, true); });
  }
  window.jhFactorModel = { state: function () { return { S: S, loaded: !!D, stocks: ST ? (ST.stocks || []).length : 0 }; }, open: function (t) { openStock(String(t).toUpperCase(), true); } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
