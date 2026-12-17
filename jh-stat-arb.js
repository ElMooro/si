/* jh-stat-arb.js 1.0.0 - Pairs and Baskets Scanner page (stat-arb.html) over data/stat-arb.json from justhodl-stat-arb.
   Board (S&P 500 vs equal weight first), spread chart with ±2 / ±0.5 bands and past signals, sector heat map,
   years since 1996 with change on a year, every spread sortable. Khalid 2026-12-17: "I like these build all of them". */
(function () {
  'use strict';
  var BASE = 'https://justhodl-dashboard-live.s3.amazonaws.com/';
  var D = null, DET = {}, S = {id: null, range: '2Y', zmode: 'live', heat: 'fund', kind: 'all', state: 'all', sector: 'all', sort: 'default', dir: 1};
  var $ = function (id) { return document.getElementById(id); };
  var esc = function (s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); };
  var num = function (v, d) { return v == null || isNaN(v) ? '–' : Number(v).toFixed(d == null ? 2 : d); };
  var sgn = function (v, d) { return v == null || isNaN(v) ? '–' : (v > 0 ? '+' : '') + Number(v).toFixed(d == null ? 2 : d); };
  function zcol(z) {
    if (z == null || isNaN(z)) return '#15171c';
    var a = Math.min(1, Math.abs(z) / 3);
    return z > 0 ? 'rgba(255,23,68,' + (0.15 + 0.75 * a).toFixed(2) + ')' : 'rgba(57,255,20,' + (0.12 + 0.6 * a).toFixed(2) + ')';
  }
  function ztext(z) { return z != null && Math.abs(z) < 1.2 ? 'var(--tx2)' : (z > 0 ? '#fff' : '#000'); }
  function stTag(s) {
    var c = s === 'setup' ? 'st-setup' : s === 'watch' ? 'st-watch' : s === 'in range' ? 'st-in' : 'st-no';
    return '<span class="st ' + c + '">' + esc(s) + '</span>';
  }
  function chips(el, opts, cur, fn) {
    el.innerHTML = opts.map(function (o) { return '<span class="sa-chip' + (o[0] === cur ? ' on' : '') + '" data-v="' + esc(o[0]) + '">' + esc(o[1]) + '</span>'; }).join('');
    Array.prototype.forEach.call(el.querySelectorAll('.sa-chip'), function (c) { c.onclick = function () { fn(c.getAttribute('data-v')); }; });
  }
  function label(r) {
    if (r.kind === 'basket') return r.a + ' vs basket';
    return r.a + ' ~ ' + r.b;
  }
  function kindName(k) { return {index: 'Index', pair: 'Pair', fund: 'vs fund', basket: 'vs basket'}[k] || k; }
  function tip(e, html) { var t = $('sa-tip'); if (!html) { t.style.display = 'none'; return; } t.innerHTML = html; t.style.display = 'block';
    var x = Math.min(e.clientX + 14, window.innerWidth - 330), y = Math.min(e.clientY + 14, window.innerHeight - 160); t.style.left = x + 'px'; t.style.top = y + 'px'; }

  function load() {
    fetch(BASE + 'data/stat-arb.json?t=' + Date.now()).then(function (r) { return r.json(); }).then(function (d) {
      D = d; render();
    }).catch(function (e) { $('sa-status').textContent = 'Could not read the scanner: ' + e; });
  }

  function render() {
    var c = D.counts || {}, ra = D.record_all || {}, ix = D.index_row;
    $('sa-status').textContent = 'Closes to ' + D.as_of + ' · updated ' + (D.generated_at || '').replace('T', ' ').slice(0, 16) + ' UTC · ' + (D.rows || []).length + ' spreads among ' + ((D.universe || {}).symbols || '?') + ' symbols';
    $('sa-read').textContent = D.reading || '';
    var tiles = [
      ['Setups', c.setup || 0, '|z| 2+ on a cointegrated spread'],
      ['Watch', c.watch || 0, '|z| 1.5 to 2'],
      ['S&P 500 vs equal weight', ix ? sgn(ix.z) : '–', ix ? (ix.state + ' · half-life ' + num(ix.half_life, 0) + ' d') : ''],
      ['Reverted since 1996', ra.rate != null ? ra.rate + '%' : '–', (ra.reverted || 0) + ' of ' + (ra.n || 0) + ' signals · avg ' + num(ra.avg_days, 0) + ' days'],
      ['Cointegrated now', (D.rows || []).filter(function (r) { return r.coint; }).length, 'Engle-Granger 5% level'],
      ['Avg result per signal', ra.avg_pnl != null ? sgn(ra.avg_pnl) + '%' : '–', 'per unit of gross exposure, before costs']
    ];
    $('sa-tiles').innerHTML = tiles.map(function (t) { return '<div class="sa-tile"><h3>' + esc(t[0]) + '</h3><b>' + esc(t[1]) + '</b><div>' + esc(t[2]) + '</div></div>'; }).join('');
    board(); picker(); heat(); years(); all(); method();
    $('sa').setAttribute('data-sa-ready', '1');
    var first = (D.board || [])[1] || (D.board || [])[0];
    var h = (location.hash || '').replace('#id=', '');
    show(h && (D.detail_ids || []).indexOf(h) >= 0 ? h : (first ? first.id : (D.detail_ids || [])[0]));
  }

  function rowHtml(r, cols) {
    var rec = r.record || {};
    return '<tr data-id="' + esc(r.id) + '" class="' + (r.kind === 'index' ? 'bench' : '') + '"><th class="sa-n"><b>' + esc(label(r)) + '</b><span>' + esc(kindName(r.kind) + ' · ' + r.sector + (r.a_name ? ' · ' + r.a_name : '')) + '</span></th>' +
      '<td class="sa-c" style="background:' + zcol(r.z) + ';color:' + ztext(r.z) + '">' + sgn(r.z) + '</td>' +
      '<td>' + sgn(r.z_5d) + '</td><td>' + num(r.half_life, 0) + '</td><td>' + num(r.adf_t) + '</td><td>' + stTag(r.state) + '</td>' +
      '<td class="sa-s">' + (r.legs ? esc((r.legs.sell ? 'sell ' + r.legs.sell : '') + (r.legs.buy ? ' · buy ' + r.legs.buy : '') + ' × ' + r.legs.ratio) : '–') + '</td>' +
      '<td>' + (rec.rate != null ? rec.rate + '%' : '–') + '</td><td>' + (rec.n || 0) + '</td><td>' + num(rec.avg_days, 0) + '</td><td>' + esc(r.since || '') + '</td></tr>';
  }
  function board() {
    var rows = D.board || [];
    var h = '<table class="sa-t"><thead><tr><th class="sa-n">Spread</th><th>z</th><th>z 5d chg</th><th>Half-life d</th><th>ADF t</th><th>State</th><th style="text-align:left">Trade it points to</th><th>Reverted</th><th>Signals</th><th>Avg days</th><th>Since</th></tr></thead><tbody>';
    h += rows.map(function (r) { return rowHtml(r); }).join('') + '</tbody></table>';
    $('sa-board').innerHTML = rows.length ? h : '<p class="sa-note">No spread is two sigma out today.</p>';
    bindRows($('sa-board'));
  }
  function bindRows(el) {
    Array.prototype.forEach.call(el.querySelectorAll('tbody tr'), function (tr) { tr.onclick = function () { show(tr.getAttribute('data-id'), true); }; });
  }

  function picker() {
    var ids = D.detail_ids || [], byId = {};
    (D.rows || []).forEach(function (r) { byId[r.id] = r; });
    var order = (D.board || []).map(function (r) { return r.id; });
    ids.forEach(function (i) { if (order.indexOf(i) < 0) order.push(i); });
    $('sa-pick').innerHTML = order.map(function (i) { var r = byId[i] || {a: i, b: ''}; return '<option value="' + esc(i) + '">' + esc(label(r) + ' · ' + (r.state || '') + ' · z ' + sgn(r.z)) + '</option>'; }).join('');
    $('sa-pick').onchange = function () { show(this.value, false); };
    var zm = function (v) { S.zmode = v; drawDetail(); chips($('sa-zmode'), [['live', "Today's fit"], ['walk', 'Walk-forward']], S.zmode, zm); };
    chips($('sa-zmode'), [['live', "Today's fit"], ['walk', 'Walk-forward']], S.zmode, zm);
    var rr = function (v) { S.range = v; drawDetail(); chips($('sa-range'), [['1Y', '1Y'], ['2Y', '2Y'], ['5Y', '5Y'], ['10Y', '10Y'], ['MAX', 'Max']], S.range, rr); };
    chips($('sa-range'), [['1Y', '1Y'], ['2Y', '2Y'], ['5Y', '5Y'], ['10Y', '10Y'], ['MAX', 'Max']], S.range, rr);
  }

  function show(id, scroll) {
    if (!id) return;
    S.id = id;
    $('sa-pick').value = id;
    Array.prototype.forEach.call(document.querySelectorAll('.sa-t tbody tr'), function (tr) { tr.classList.toggle('sel', tr.getAttribute('data-id') === id); });
    if ((D.detail_ids || []).indexOf(id) < 0) {
      var r = (D.rows || []).filter(function (x) { return x.id === id; })[0];
      $('sa-detail-head').innerHTML = r ? '<b>' + esc(label(r)) + '</b> · z ' + sgn(r.z) + ' · ' + esc(r.state) + ' — this spread is not cointegrated tightly enough to keep a chart; setups, watch rows and the 40 most tightly tied spreads have one.' : '';
      ['sa-z', 'sa-px'].forEach(function (k) { $(k).innerHTML = ''; }); $('sa-trades').innerHTML = '';
      if (scroll) $('s-detail').scrollIntoView({behavior: 'smooth'});
      return;
    }
    if (scroll) $('s-detail').scrollIntoView({behavior: 'smooth'});
    if (DET[id]) { drawDetail(); return; }
    $('sa-detail-head').textContent = 'Loading…';
    fetch(BASE + 'data/stat-arb/p/' + encodeURIComponent(id) + '.json?t=' + Date.now()).then(function (r) { return r.json(); }).then(function (d) { DET[id] = d; if (S.id === id) drawDetail(); })
      .catch(function () { $('sa-detail-head').textContent = 'Chart not found.'; });
  }

  function cutoff(dates) {
    if (S.range === 'MAX' || !dates.length) return dates[0];
    var y = parseInt(S.range, 10), last = new Date(dates[dates.length - 1]);
    last.setFullYear(last.getFullYear() - y);
    return last.toISOString().slice(0, 10);
  }

  function lineChart(svg, series, opt) {
    var W = Math.max(320, svg.clientWidth || 1000), H = svg.clientHeight || (svg.id === 'sa-px' ? 220 : 320), L = 46, R = 10, T = 12, B = 24;
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    var all = []; series.forEach(function (s) { s.pts.forEach(function (p) { all.push(p); }); });
    if (!all.length) { svg.innerHTML = ''; return null; }
    var d0 = all.reduce(function (a, p) { return p[0] < a ? p[0] : a; }, all[0][0]), d1 = all.reduce(function (a, p) { return p[0] > a ? p[0] : a; }, all[0][0]);
    var t0 = Date.parse(d0), t1 = Date.parse(d1) || t0 + 1;
    var lo = Math.min.apply(null, all.map(function (p) { return p[1]; })), hi = Math.max.apply(null, all.map(function (p) { return p[1]; }));
    if (opt.min != null) lo = Math.min(lo, opt.min); if (opt.max != null) hi = Math.max(hi, opt.max);
    if (hi === lo) { hi += 1; lo -= 1; }
    var X = function (d) { return L + (W - L - R) * (Date.parse(d) - t0) / (t1 - t0 || 1); };
    var Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); };
    var g = '';
    var steps = 5;
    for (var i = 0; i <= steps; i++) { var v = lo + (hi - lo) * i / steps; g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="4" y="' + (Y(v) + 4) + '">' + (opt.fmt ? opt.fmt(v) : v.toFixed(1)) + '</text>'; }
    var y0 = new Date(t0).getFullYear(), y1 = new Date(t1).getFullYear(), every = Math.max(1, Math.ceil((y1 - y0 + 1) / 10));
    for (var yy = y0 + 1; yy <= y1; yy += every) { var xx = X(yy + '-01-01'); g += '<line class="g" x1="' + xx + '" x2="' + xx + '" y1="' + T + '" y2="' + (H - B) + '"/><text x="' + (xx + 3) + '" y="' + (H - 6) + '">' + yy + '</text>'; }
    (opt.bands || []).forEach(function (b) { if (b.v >= lo && b.v <= hi) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(b.v) + '" y2="' + Y(b.v) + '" stroke="' + b.c + '" stroke-dasharray="5 4" stroke-width="1.2"/>'; });
    series.forEach(function (s) {
      var dpath = s.pts.map(function (p, k) { return (k ? 'L' : 'M') + X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1); }).join('');
      g += '<path d="' + dpath + '" fill="none" stroke="' + s.c + '" stroke-width="' + (s.w || 1.4) + '" vector-effect="non-scaling-stroke"/>';
    });
    (opt.dots || []).forEach(function (p) { if (p[0] >= d0) g += '<circle cx="' + X(p[0]) + '" cy="' + Y(Math.max(lo, Math.min(hi, p[1]))) + '" r="4" fill="' + p[2] + '" stroke="#000" vector-effect="non-scaling-stroke"><title>' + esc(p[3]) + '</title></circle>'; });
    g += '<line id="' + svg.id + '-hx" class="g" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" style="display:none;stroke:#555"/>';
    svg.innerHTML = g;
    svg.onmousemove = function (e) {
      var r = svg.getBoundingClientRect(), x = (e.clientX - r.left) / r.width * W;
      if (x < L) { tip(e, null); return; }
      var t = t0 + (x - L) / (W - L - R) * (t1 - t0), dd = new Date(t).toISOString().slice(0, 10);
      var lines = series.map(function (s) { var best = null; s.pts.forEach(function (p) { if (p[0] <= dd) best = p; }); return best ? '<span style="color:' + s.c + '">' + esc(s.n) + '</span> ' + (opt.fmt ? opt.fmt(best[1]) : best[1].toFixed(2)) : ''; });
      var hx = $(svg.id + '-hx'); hx.style.display = ''; hx.setAttribute('x1', x); hx.setAttribute('x2', x);
      tip(e, '<b>' + dd + '</b><br>' + lines.join('<br>'));
    };
    svg.onmouseleave = function () { tip(null, null); var hx = $(svg.id + '-hx'); if (hx) hx.style.display = 'none'; };
    return true;
  }

  function drawDetail() {
    var d = DET[S.id]; if (!d) return;
    var r = d.row, rec = r.record || {};
    $('sa-detail-head').innerHTML = '<b>' + esc(r.a_name || r.a) + '</b> against <b>' + esc(r.b_name || r.b) + '</b> · ' + esc(kindName(r.kind)) + ' · ' + esc(r.sector) +
      '<br>z <b>' + sgn(r.z) + '</b> (5 days ago ' + sgn(r.z_5d != null && r.z != null ? r.z - r.z_5d : null) + ') · ' + stTag(r.state) + ' · hedge ratio ' + num(r.beta, 3) + ' · half-life ' + num(r.half_life, 1) + ' days · ADF t ' + num(r.adf_t) +
      (r.coint_1pct ? ' (1% level)' : r.coint ? ' (5% level)' : ' (not cointegrated)') + ' · correlation ' + num(r.corr) +
      (r.legs ? '<br>Trade it points to: ' + (r.legs.sell ? 'sell <b>' + esc(r.legs.sell) + '</b>' : '') + (r.legs.buy ? ', buy <b>' + esc(r.legs.buy) + '</b>' : '') + ' with ' + r.legs.ratio + ' of B per unit of A' : '') +
      '<br>Record since ' + esc(rec.first || r.since) + ': ' + (rec.reverted || 0) + ' of ' + (rec.n || 0) + ' signals reverted (' + (rec.rate != null ? rec.rate + '%' : '–') + '), average ' + num(rec.avg_days, 0) + ' days, ' + sgn(rec.avg_pnl) + '% a signal';
    var zs = (S.zmode === 'walk' ? d.z_walk : d.z_live) || [];
    var c = cutoff(zs.map(function (p) { return p[0]; }));
    zs = zs.filter(function (p) { return p[0] >= c; });
    var dots = (d.trades || []).map(function (t) { return [t.d, t.z, t.out === 'reverted' ? '#39ff14' : t.out === 'open' ? '#ffd54f' : '#ff1744', t.d + ' z ' + t.z + ': ' + t.out + ' after ' + t.days + ' d, ' + t.pnl + '%']; });
    lineChart($('sa-z'), [{n: 'z', c: '#4fc3f7', pts: zs, w: 1.5}], {min: -2.5, max: 2.5, bands: [{v: 2, c: '#ff1744'}, {v: -2, c: '#39ff14'}, {v: 0.5, c: '#555'}, {v: -0.5, c: '#555'}, {v: 0, c: '#333'}], dots: dots.filter(function (p) { return p[0] >= c; }), fmt: function (v) { return v.toFixed(1); }});
    var pa = (d.price_a || []).filter(function (p) { return p[0] >= c; }), pb = (d.price_b || []).filter(function (p) { return p[0] >= c; });
    var reb = function (pts) { var b = pts.length ? pts[0][1] : 1; return pts.map(function (p) { return [p[0], 100 * p[1] / b]; }); };
    lineChart($('sa-px'), [{n: r.a, c: '#ffd54f', pts: reb(pa)}, {n: r.kind === 'basket' ? 'basket' : r.b, c: '#b388ff', pts: reb(pb)}], {fmt: function (v) { return v.toFixed(0); }});
    $('sa-detail-note').textContent = (S.zmode === 'walk' ? 'Walk-forward z: each day measured on the 252 sessions before it, as a trader saw it that day.' : "z on today's two-year fit, drawn back over the whole history.") +
      ' Lower chart: both legs rebased to 100 at the start of the range. Green dots reverted, red stopped or timed out, yellow still open.';
    var tr = (d.trades || []).slice().reverse().slice(0, 25);
    $('sa-trades').innerHTML = tr.length ? '<table class="sa-t"><thead><tr><th>Signal</th><th>z</th><th>Outcome</th><th>Exit</th><th>Days</th><th>Result</th></tr></thead><tbody>' +
      tr.map(function (t) { return '<tr><td>' + t.d + '</td><td>' + sgn(t.z) + '</td><td>' + esc(t.out) + '</td><td>' + esc(t.exit || '') + '</td><td>' + t.days + '</td><td class="sa-c" style="color:' + (t.pnl >= 0 ? '#39ff14' : '#ff1744') + '">' + sgn(t.pnl) + '%</td></tr>'; }).join('') + '</tbody></table>' : '';
  }

  function heat() {
    var draw = function () {
      $('sa-heat').innerHTML = (D.heat || []).map(function (s) {
        return '<div class="sa-sec"><h3><span>' + esc(s.sector) + '</span><span class="mut">' + esc(s.fund) + '</span></h3><div class="sa-cells">' + (s.cells || []).map(function (c) {
          var z = S.heat === 'fund' ? c.z_fund : c.z_basket, st = S.heat === 'fund' ? c.state_fund : c.state_basket;
          var id = (c.t.replace(/[^A-Za-z0-9]+/g, '_')) + '__' + (S.heat === 'fund' ? s.fund : 'basket_' + s.sector.replace(/[^A-Za-z0-9]+/g, '_'));
          return '<div class="sa-cell" data-id="' + esc(id) + '" style="background:' + zcol(z) + ';color:' + ztext(z) + '" title="' + esc(c.name + ' · z ' + sgn(z) + ' · ' + (st || '')) + '"><b>' + esc(c.t) + '</b><span>' + sgn(z, 1) + (st === 'setup' ? ' ●' : '') + '</span></div>';
        }).join('') + '</div></div>';
      }).join('');
      Array.prototype.forEach.call(document.querySelectorAll('.sa-cell'), function (el) { el.onclick = function () { show(el.getAttribute('data-id'), true); }; });
    };
    var f = function (v) { S.heat = v; chips($('sa-heatmode'), [['fund', 'Sector fund'], ['basket', 'Leaders basket']], S.heat, f); draw(); };
    f(S.heat);
  }

  function years() {
    var ys = D.years || [];
    $('sa-years').innerHTML = '<table class="sa-t"><thead><tr><th class="sa-n">Year</th><th>Signals</th><th>Change on a year</th><th>Reverted</th><th>Rate</th><th>Rate chg pts</th><th>Stopped</th><th>Timed out</th><th>Avg days</th><th>Avg result</th></tr></thead><tbody>' +
      ys.slice().reverse().map(function (y) {
        return '<tr><th class="sa-n"><b>' + y.year + '</b></th><td>' + y.signals + '</td><td style="color:' + ((y.signals_yoy_pct || 0) >= 0 ? '#ff8a80' : '#9ccc65') + '">' + sgn(y.signals_yoy_pct, 1) + '%</td><td>' + y.reverted + '</td>' +
          '<td class="sa-c" style="background:' + (y.rate >= 60 ? 'rgba(57,255,20,.35)' : y.rate >= 45 ? 'rgba(255,171,0,.35)' : 'rgba(255,23,68,.35)') + '">' + num(y.rate, 1) + '%</td><td>' + sgn(y.rate_yoy_pts, 1) + '</td><td>' + y.stopped + '</td><td>' + y.timed_out + '</td><td>' + num(y.avg_days, 0) + '</td><td>' + sgn(y.avg_pnl) + '%</td></tr>';
      }).join('') + '</tbody></table>';
    var svg = $('sa-ychart'), W = Math.max(320, svg.clientWidth || 1000), H = svg.clientHeight || 320, L = 46, R = 46, T = 14, B = 26;
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    if (!ys.length) { svg.innerHTML = ''; return; }
    var mx = Math.max.apply(null, ys.map(function (y) { return y.signals; })) || 1, bw = (W - L - R) / ys.length;
    var g = '';
    for (var i = 0; i <= 4; i++) { var v = mx * i / 4, yy = T + (H - T - B) * (1 - i / 4); g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + yy + '" y2="' + yy + '"/><text x="4" y="' + (yy + 4) + '">' + Math.round(v) + '</text><text x="' + (W - R + 4) + '" y="' + (yy + 4) + '">' + (25 * i) + '%</text>'; }
    var pts = [];
    ys.forEach(function (y, k) {
      var x = L + k * bw, h = (H - T - B) * y.signals / mx;
      g += '<rect x="' + (x + 1) + '" y="' + (H - B - h) + '" width="' + Math.max(1, bw - 2) + '" height="' + h + '" fill="#26445a"><title>' + y.year + ': ' + y.signals + ' signals, ' + y.rate + '% reverted</title></rect>';
      if (k % Math.max(1, Math.ceil(ys.length / 12)) === 0) g += '<text x="' + (x + 2) + '" y="' + (H - 8) + '">' + y.year + '</text>';
      if (y.rate != null) pts.push((x + bw / 2).toFixed(1) + ',' + (T + (H - T - B) * (1 - y.rate / 100)).toFixed(1));
    });
    g += '<polyline points="' + pts.join(' ') + '" fill="none" stroke="#39ff14" stroke-width="2" vector-effect="non-scaling-stroke"/>';
    g += '<text x="' + (L + 6) + '" y="' + (T + 12) + '" style="fill:#4fc3f7">bars: signals a year</text><text x="' + (L + 170) + '" y="' + (T + 12) + '" style="fill:#39ff14">line: share reverted (right axis)</text>';
    svg.innerHTML = g;
  }

  var COLS = [['label', 'Spread'], ['z', 'z'], ['z_5d', 'z 5d chg'], ['half_life', 'Half-life'], ['adf_t', 'ADF t'], ['state', 'State'], ['rate', 'Reverted'], ['n', 'Signals'], ['corr', 'Corr'], ['mcap', 'Size']];
  function all() {
    var kinds = [['all', 'All']].concat([['index', 'Index'], ['pair', 'Pairs'], ['fund', 'vs fund'], ['basket', 'vs basket']]);
    var kf = function (v) { S.kind = v; chips($('sa-kind'), kinds, S.kind, kf); table(); }; kf(S.kind);
    var sts = [['all', 'All'], ['setup', 'Setup'], ['watch', 'Watch'], ['in range', 'In range'], ['not cointegrated', 'Not cointegrated']];
    var sf = function (v) { S.state = v; chips($('sa-state'), sts, S.state, sf); table(); }; sf(S.state);
    var secs = []; (D.rows || []).forEach(function (r) { if (secs.indexOf(r.sector) < 0) secs.push(r.sector); });
    $('sa-sector').innerHTML = '<option value="all">All sectors</option>' + secs.map(function (s) { return '<option>' + esc(s) + '</option>'; }).join('');
    $('sa-sector').onchange = function () { S.sector = this.value; table(); };
  }
  function table() {
    var rows = (D.rows || []).filter(function (r) { return (S.kind === 'all' || r.kind === S.kind) && (S.state === 'all' || r.state === S.state) && (S.sector === 'all' || r.sector === S.sector); });
    if (S.sort !== 'default') {
      var k = S.sort;
      rows = rows.slice().sort(function (a, b) {
        if (a.kind === 'index') return -1; if (b.kind === 'index') return 1;
        var x = k === 'label' ? label(a) : k === 'z' ? Math.abs(a.z || 0) : a[k], y = k === 'label' ? label(b) : k === 'z' ? Math.abs(b.z || 0) : b[k];
        if (x == null) return 1; if (y == null) return -1;
        return (x > y ? 1 : x < y ? -1 : 0) * S.dir;
      });
    }
    var shown = rows.slice(0, 400);
    var h = '<table class="sa-t"><thead><tr>' + COLS.map(function (c, i) { return '<th' + (i === 0 ? ' class="sa-n"' : '') + ' data-k="' + c[0] + '"' + (S.sort === c[0] ? ' class="on"' : '') + '>' + c[1] + '</th>'; }).join('') + '</tr></thead><tbody>';
    h += shown.map(function (r) {
      return '<tr data-id="' + esc(r.id) + '" class="' + (r.kind === 'index' ? 'bench' : '') + '"><th class="sa-n"><b>' + esc(label(r)) + '</b><span>' + esc(kindName(r.kind) + ' · ' + r.sector) + '</span></th>' +
        '<td class="sa-c" style="background:' + zcol(r.z) + ';color:' + ztext(r.z) + '">' + sgn(r.z) + '</td><td>' + sgn(r.z_5d) + '</td><td>' + num(r.half_life, 0) + '</td><td>' + num(r.adf_t) + '</td><td>' + stTag(r.state) + '</td>' +
        '<td>' + (r.rate != null ? r.rate + '%' : '–') + '</td><td>' + (r.n || 0) + '</td><td>' + num(r.corr) + '</td><td>' + (r.mcap ? '$' + (r.mcap / 1e9).toFixed(0) + 'B' : '–') + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('sa-all').innerHTML = h;
    $('sa-all-note').textContent = 'Showing ' + shown.length + ' of ' + rows.length + ' spreads. Size is the larger leg\'s market value. Default order: S&P 500 row, setups, watch, then largest companies.';
    Array.prototype.forEach.call($('sa-all').querySelectorAll('thead th'), function (th) {
      th.onclick = function () { var k = th.getAttribute('data-k'); if (S.sort === k) S.dir = -S.dir; else { S.sort = k; S.dir = (k === 'label' || k === 'half_life') ? 1 : -1; } table(); };
    });
    bindRows($('sa-all'));
  }

  function method() {
    var li = function (xs) { return '<ul>' + (xs || []).map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') + '</ul>'; };
    $('sa-method').innerHTML = '<h3 style="font-size:13px">Method</h3>' + li(D.method) + '<h3 style="font-size:13px">Limits</h3>' + li(D.limitations) +
      '<h3 style="font-size:13px">Sources</h3><ul>' + (D.source || []).map(function (s) { return '<li><a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a> — ' + esc(s.note) + '</li>'; }).join('') + '</ul>' +
      (D.notes && D.notes.length ? '<p class="sa-note">Run notes: ' + esc(D.notes.join(' · ')) + '</p>' : '');
  }

  window.jhStatArb = {state: function () { return {id: S.id, rows: D ? (D.rows || []).length : 0, board: D ? (D.board || []).length : 0}; }};
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', load); else load();
})();
