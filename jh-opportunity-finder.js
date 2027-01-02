/* jh-opportunity-finder.js 1.0.0 — opportunity-finder.html
   Draws data/opportunity-finder.json (engine justhodl-opportunity-finder): bets with big upside and small downside,
   one shared plan per bet (stop 0.75 x three-month volatility below, target twice as far above, 63 trading days),
   every method picked on 1996-2010 and checked on 2011 on. The S&P 500 is the first row of every list; assets with
   more proven methods on come next, then by the ensemble's odds.
   Sections: read + tiles, today's list, method records + edge chart, years since 1996 (+ change on a year), latest
   closed bets with misses, breadth since 1996 (+ change on a year), ML calibration + years, cheap options, one asset
   (#a=SYM), method. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var SPX = '^GSPC';
  var FAM = { options: 'Cheap options', analog: 'History of similar setups', extreme: 'Extremes', trend: 'Trend',
              carry: 'Carry', value: 'Margin of safety', ml: 'Machine learning' };
  var D = null, H = null, A = {}, META = {}, NAMES = {};
  var S = { filter: 'all', group: 'all', ymode: 'ev', mpick: null, bview: 'share', asset: SPX };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function fp(v, nd) { if (!num(v)) return '—'; nd = nd == null ? 1 : nd; return (v > 0 ? '+' : '') + Number(v).toFixed(nd) + '%'; }
  function fr(v, nd) { if (!num(v)) return '—'; return (v > 0 ? '+' : '') + Number(v).toFixed(nd == null ? 2 : nd) + 'R'; }
  function fpx(v) { if (!num(v)) return '—'; var a = Math.abs(v); return v.toFixed(a >= 1000 ? 0 : a >= 10 ? 2 : a >= 1 ? 3 : 5); }
  function col(v, span) {
    if (!num(v)) return '#15171c';
    if (window.JHDesign && window.JHDesign.heat) return window.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)); var a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.15 + 0.85 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.15 + 0.85 * a).toFixed(3) + ')';
  }
  function ink(bg) { return (window.JHDesign && window.JHDesign.ink && /^#/.test(bg)) ? window.JHDesign.ink(bg) : '#f2f4f7'; }
  function cell(v, span, txt) { var b = col(v, span); return '<td class="of-c" style="background:' + b + ';color:' + ink(b) + '">' + txt + '</td>'; }

  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }
  function chips(el, items, cur, onpick) {
    if (!el) return;
    el.innerHTML = items.map(function (it) { return '<button type="button" class="of-chip' + (it[0] === cur ? ' on' : '') + '" data-k="' + esc(it[0]) + '">' + esc(it[1]) + '</button>'; }).join('');
    el.querySelectorAll('button').forEach(function (b) { b.onclick = function () { onpick(b.getAttribute('data-k')); }; });
  }
  function mname(id) { return (META[id] && META[id].name) || id; }
  function passed(id) { return D && D.passed && D.passed.indexOf(id) >= 0; }

  // ---------------------------------------------------------------------------------------------- read + tiles
  function drawRead() {
    var rows = D.rows || [];
    var on = rows.filter(function (r) { return (r.proven || []).length; });
    var spx = rows.filter(function (r) { return r.s === SPX; })[0];
    var bo = (D.base || {}).out || {};
    var good = (D.methods || []).filter(function (m) { return m.record.passed; }).map(function (m) { return m.name; });
    var txt = 'As of ' + esc(D.as_of) + ': ' + on.length + ' of ' + rows.length + ' assets have at least one proven method on. ';
    txt += good.length ? good.length + ' of ' + (D.methods || []).length + ' methods passed the 2011-on check. ' : 'No method passed the 2011-on check yet. ';
    if (spx) txt += 'S&P 500: ' + ((spx.proven || []).length ? 'on (' + spx.proven.map(mname).join(', ') + ')' : 'no proven setup') +
      ', stop ' + fp(spx.stop_pct) + ', target ' + fp(spx.target_pct) + (num(spx.p_hit) ? ', target first ' + spx.p_hit.toFixed(0) + '% of the time in its odds band' : '') + '.';
    if (num(bo.ev)) txt += ' Holding everything, the same plan made ' + fr(bo.ev) + ' a bet since 2011.';
    $('of-read').innerHTML = txt;
    var best = on.slice().sort(function (a, b) { return (b.ev || -9) - (a.ev || -9); })[0];
    var tiles = [
      ['Assets with a proven setup', on.length + ' / ' + rows.length, 'at least one method that passed both periods'],
      ['Methods proven', good.length + ' / ' + (D.methods || []).length, 'beat holding the same assets in 1996-2010 and 2011 on, by two error bars'],
      ['Best odds now', best ? esc(best.n) : '—', best ? 'target first ' + (num(best.p_hit) ? best.p_hit.toFixed(0) + '%' : '—') + ', ' + fr(best.ev) + ' a bet' : ''],
      ['Holding everything', fr(bo.ev), 'same plan on every asset, 2011 on (' + (bo.n || 0) + ' bets)'],
      ['Plan', '-' + (D.stop_k || 0.75) + 'x vol / +' + ((D.reward || 2) * (D.stop_k || 0.75)).toFixed(1) + 'x vol', 'stop / target, ' + (D.horizon_days || 63) + ' trading days'],
    ];
    $('of-tiles').innerHTML = tiles.map(function (t) { return '<div class="of-tile"><h3>' + t[0] + '</h3><b>' + t[1] + '</b><div>' + t[2] + '</div></div>'; }).join('');
    $('of-status').textContent = 'Engine ' + (D.version || '') + ' · generated ' + String(D.generated_at || '').replace('T', ' ').slice(0, 16) + ' UTC · ' +
      ((D.coverage || {}).scored || rows.length) + ' assets scored · history from ' + (D.start || '1996-01-01');
  }

  // ---------------------------------------------------------------------------------------------- today's list
  function nowRows() {
    var rows = (D.rows || []).filter(function (r) {
      if (S.group !== 'all' && r.g !== S.group) return false;
      if (S.filter === 'proven') return r.s === SPX || (r.proven || []).length;
      if (S.filter === 'any') return r.s === SPX || (r.on || []).length;
      return true;
    });
    return rows;
  }
  function drawNow() {
    var groups = [['all', 'All']].concat((D.groups || []).map(function (g) { return [g.id, g.name]; }));
    chips($('of-group'), groups, S.group, function (k) { S.group = k; drawNow(); });
    chips($('of-filter'), [['all', 'Every asset'], ['proven', 'Proven setup on'], ['any', 'Any setup on']], S.filter, function (k) { S.filter = k; drawNow(); });
    var rows = nowRows();
    var h = '<table class="of-t"><thead><tr><th class="of-n">Asset</th><th>Price</th><th>Stop</th><th>Target</th><th>Target first</th><th>Avg R</th>' +
      '<th>ML odds</th><th>Similar setups</th><th>12-month</th><th>Methods on (proven in colour)</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      var ms = (r.on || []).map(function (k) { return '<span class="of-m' + ((r.proven || []).indexOf(k) >= 0 ? ' p' : '') + '">' + esc(mname(k)) + '</span>'; }).join('');
      var an = r.an ? r.an.p + '% / ' + r.an.stop + '% stop' : '—';
      h += '<tr data-s="' + esc(r.s) + '"' + (r.s === SPX ? ' class="bench"' : '') + '><th class="of-n"><b>' + esc(r.n) + '</b><span>' + esc(r.s) + (r.stale ? ' · old price' : '') + '</span></th>' +
        '<td>' + fpx(r.px) + '</td><td>' + fpx(r.stop) + ' <span class="mut">' + fp(r.stop_pct) + '</span></td><td>' + fpx(r.target) + ' <span class="mut">' + fp(r.target_pct) + '</span></td>' +
        cell(num(r.p_hit) ? r.p_hit - 33.3 : null, 20, num(r.p_hit) ? r.p_hit.toFixed(0) + '%' : '—') + cell(r.ev, 0.5, fr(r.ev)) +
        '<td>' + (num(r.ml) ? (r.ml * 100).toFixed(0) + '%' + (r.ml_top ? ' ★' : '') : '—') + '</td><td>' + an + '</td>' +
        cell(r.f && r.f.m12, 30, fp(r.f && r.f.m12, 0)) + '<td class="of-l">' + (ms || '<span class="mut">none</span>') + '</td></tr>';
    });
    $('of-now').innerHTML = h + '</tbody></table>';
    $('of-now').querySelectorAll('tr[data-s]').forEach(function (tr) { tr.onclick = function () { pickAsset(tr.getAttribute('data-s'), true); }; });
    $('of-now-note').innerHTML = rows.length + ' assets. Target first = how often bets in the same band of the ensemble\'s odds reached the target before the stop, 2011 on. ' +
      'Avg R = their average result in units of the stop distance (+2 target, -1 stop). Similar setups = the 20 closest past setups of the same asset. ★ = top fifth of the ensemble this month.' +
      ((D.cash_like || []).length ? ' Not scored (cash and very short bonds, too calm for the 1% smallest stop): ' +
        D.cash_like.map(function (c) { return esc(c.s) + ' (' + c.vol.toFixed(1) + '% a year)'; }).join(', ') + '.' : '');
  }

  // ---------------------------------------------------------------------------------------------- methods
  function drawMethods() {
    var ms = D.methods || [];
    var h = '<table class="of-t"><thead><tr><th class="of-n">Method</th><th>Bets 96-10</th><th>Target first</th><th>Avg R</th><th>Holding</th>' +
      '<th>Bets 2011 on</th><th>Target first</th><th>Avg R</th><th>Holding</th><th>Edge 2011 on</th><th>Proven</th><th>On now</th></tr></thead><tbody>';
    ms.forEach(function (m) {
      var r = m.record, i = r.in || {}, o = r.out || {};
      h += '<tr data-m="' + esc(m.id) + '"><th class="of-n"><b>' + esc(m.name) + '</b><span>' + esc(FAM[m.family] || m.family) + '</span></th>' +
        '<td>' + (i.n || 0) + '</td><td>' + (num(i.hit) ? i.hit + '%' : '—') + '</td>' + cell(i.ev, 0.5, fr(i.ev)) + '<td>' + fr((r.base_in || {}).ev) + '</td>' +
        '<td>' + (o.n || 0) + '</td><td>' + (num(o.hit) ? o.hit + '%' : '—') + '</td>' + cell(o.ev, 0.5, fr(o.ev)) + '<td>' + fr((r.base_out || {}).ev) + '</td>' +
        cell(r.edge_out, 0.3, fr(r.edge_out)) + '<td>' + (r.passed ? '<span class="of-ok">yes</span>' : '<span class="of-no">no</span>') + '</td><td>' + (m.now || []).length + '</td></tr>';
    });
    $('of-methods').innerHTML = h + '</tbody></table>';
    $('of-methods-note').innerHTML = 'Holding = the same plan on every month-end of the same assets, so a method only counts if it beats what those assets did anyway. ' +
      'Proven = better than holding in both periods with at least 20 bets after 2010. ' + (D.analog_line != null ? 'Similar-setups line picked on 1996-2010: ' + fr(D.analog_line) + ' or better.' : '');
    // edge chart: two bars per method
    var svg = $('of-edge'); if (!svg) return;
    var W = 1000, Hh = 300, L = 40, B = 60, T = 16;
    var vals = []; ms.forEach(function (m) { vals.push(m.record.edge_in || 0, m.record.edge_out || 0); });
    var mx = Math.max(0.2, Math.max.apply(null, vals.map(Math.abs)));
    var y = function (v) { return T + (Hh - T - B) * (1 - (v + mx) / (2 * mx)); };
    var bw = (W - L - 10) / Math.max(1, ms.length);
    var g = '<line class="z" x1="' + L + '" x2="' + W + '" y1="' + y(0) + '" y2="' + y(0) + '"/>';
    [mx, mx / 2, -mx / 2, -mx].forEach(function (v) { g += '<line class="g" x1="' + L + '" x2="' + W + '" y1="' + y(v) + '" y2="' + y(v) + '"/><text x="2" y="' + (y(v) + 4) + '">' + v.toFixed(2) + '</text>'; });
    ms.forEach(function (m, k) {
      var x0 = L + k * bw + bw * 0.15, w = bw * 0.33;
      [['in', m.record.edge_in, '#5d6472'], ['out', m.record.edge_out, m.record.passed ? '#39ff14' : '#ff1744']].forEach(function (b, j) {
        var v = num(b[1]) ? b[1] : 0, yy = y(Math.max(0, v)), hh = Math.abs(y(v) - y(0));
        g += '<rect x="' + (x0 + j * w * 1.1) + '" y="' + yy + '" width="' + w + '" height="' + Math.max(1, hh) + '" fill="' + b[2] + '"><title>' + esc(m.name) + ' ' + (b[0] === 'in' ? '1996-2010' : '2011 on') + ': ' + fr(b[1]) + '</title></rect>';
      });
      g += '<text x="' + (x0 + w) + '" y="' + (Hh - B + 16) + '" text-anchor="middle">' + esc(m.id.replace('_', ' ')) + '</text>';
    });
    g += '<text x="' + L + '" y="' + (Hh - 10) + '">grey = 1996-2010 (picked), green / red = 2011 on (checked): edge over holding, R a bet</text>';
    svg.innerHTML = g;
  }

  // ---------------------------------------------------------------------------------------------- years
  function drawYears() {
    chips($('of-ymode'), [['ev', 'Average R'], ['chg', 'Change on a year'], ['hit', 'Target first %'], ['n', 'Bets']], S.ymode, function (k) { S.ymode = k; drawYears(); });
    var ms = D.methods || [];
    var ys = {}; ms.forEach(function (m) { Object.keys(m.years || {}).forEach(function (y) { ys[y] = 1; }); });
    var years = Object.keys(ys).sort().reverse();
    var h = '<table class="of-t sm"><thead><tr><th class="of-n">Method</th>' + years.map(function (y) { return '<th>' + y + '</th>'; }).join('') + '</tr></thead><tbody>';
    ms.forEach(function (m) {
      h += '<tr><th class="of-n"><b>' + esc(m.name) + '</b><span>' + (m.record.passed ? 'proven' : 'not proven') + '</span></th>';
      years.forEach(function (y) {
        var s = (m.years || {})[y], p = (m.years || {})[String(+y - 1)];
        if (!s || !s.n) { h += '<td class="mut">·</td>'; return; }
        if (S.ymode === 'ev') h += cell(s.ev, 0.6, s.ev.toFixed(2));
        else if (S.ymode === 'chg') h += p && p.n ? cell(s.ev - p.ev, 0.6, (s.ev - p.ev > 0 ? '+' : '') + (s.ev - p.ev).toFixed(2)) : '<td class="mut">·</td>';
        else if (S.ymode === 'hit') h += cell(s.hit - 33.3, 25, s.hit.toFixed(0));
        else h += '<td>' + s.n + '</td>';
      });
      h += '</tr>';
    });
    $('of-years').innerHTML = h + '</tbody></table>';
  }

  // ---------------------------------------------------------------------------------------------- misses
  function drawMisses() {
    var ms = D.methods || [];
    if (!S.mpick) S.mpick = (ms.filter(function (m) { return m.record.passed; })[0] || ms[0] || {}).id;
    chips($('of-mpick'), ms.map(function (m) { return [m.id, m.name.length > 34 ? m.name.slice(0, 32) + '…' : m.name]; }), S.mpick, function (k) { S.mpick = k; drawMisses(); });
    var m = ms.filter(function (x) { return x.id === S.mpick; })[0];
    if (!m) { $('of-misses').innerHTML = ''; return; }
    function list(title, rows) {
      return '<div class="of-col"><h3>' + title + '</h3>' + (rows.length ? rows.map(function (b) {
        var c = b.hit === 'target' ? 'var(--up)' : b.hit === 'stop' ? 'var(--dn)' : 'var(--tx3)';
        return '<div class="of-row" data-s="' + esc(b.s) + '"><b>' + esc(b.d) + '</b><span>' + esc(NAMES[b.s] || b.s) + '</span><u>' + (b.hit === 'target' ? 'target' : b.hit === 'stop' ? 'stopped' : 'ran out') + ' · ' + b.days + 'd</u>' +
          '<i style="color:' + c + '">' + fr(b.r, 1) + '</i></div>';
      }).join('') : '<p class="mut">none</p>') + '</div>';
    }
    var last = m.last || [];
    $('of-misses').innerHTML = list('Misses (stopped or lost)', last.filter(function (b) { return b.r <= 0; })) +
      list('Hits', last.filter(function (b) { return b.r > 0; })) +
      list('Still open', (m.open || []).map(function (b) { return { s: b.s, d: b.d, hit: 'open', r: null, days: 0 }; }));
    $('of-misses').querySelectorAll('.of-row').forEach(function (el) { el.onclick = function () { pickAsset(el.getAttribute('data-s'), true); }; });
  }

  // ---------------------------------------------------------------------------------------------- breadth
  function drawBreadth() {
    chips($('of-bview'), [['share', 'Share of assets'], ['chg', 'Change on a year']], S.bview, function (k) { S.bview = k; drawBreadth(); });
    var ms = (H && H.months) || [];
    var svg = $('of-breadth'); if (!svg || !ms.length) return;
    var pts = ms.map(function (m) { return [m.m, m.n ? 100 * m.on / m.n : 0]; });
    if (S.bview === 'chg') pts = pts.map(function (p, i) { return [p[0], i >= 12 ? p[1] - pts[i - 12][1] : null]; }).filter(function (p) { return num(p[1]); });
    var W = 1000, Hh = 300, L = 40, T = 12, B = 26;
    var vs = pts.map(function (p) { return p[1]; });
    var lo = S.bview === 'chg' ? Math.min.apply(null, vs) : 0, hi = Math.max.apply(null, vs.concat([lo + 1]));
    var x = function (i) { return L + (W - L - 8) * i / Math.max(1, pts.length - 1); };
    var y = function (v) { return T + (Hh - T - B) * (1 - (v - lo) / (hi - lo || 1)); };
    var g = '';
    for (var k = 0; k <= 4; k++) { var v = lo + (hi - lo) * k / 4; g += '<line class="g" x1="' + L + '" x2="' + W + '" y1="' + y(v) + '" y2="' + y(v) + '"/><text x="2" y="' + (y(v) + 4) + '">' + v.toFixed(0) + '%</text>'; }
    if (S.bview === 'chg' && lo < 0) g += '<line class="z" x1="' + L + '" x2="' + W + '" y1="' + y(0) + '" y2="' + y(0) + '"/>';
    var lastY = '';
    pts.forEach(function (p, i) { var yr = p[0].slice(0, 4); if (yr !== lastY && +yr % 4 === 0 && p[0].slice(5, 7) === '01') { g += '<text x="' + x(i) + '" y="' + (Hh - 8) + '" text-anchor="middle">' + yr + '</text>'; } lastY = yr; });
    g += '<polyline fill="none" stroke="#ffb020" stroke-width="1.6" points="' + pts.map(function (p, i) { return x(i).toFixed(1) + ',' + y(p[1]).toFixed(1); }).join(' ') + '"/>';
    svg.innerHTML = g;
    var lastp = ms[ms.length - 1];
    $('of-breadth-note').innerHTML = 'Months since ' + esc(ms[0].m) + '. Latest closed month ' + esc(lastp.m) + ': ' + lastp.on + ' of ' + lastp.n + ' assets. ' +
      'Waves of setups come after sell-offs (1998, 2002, 2008-09, 2020, 2022): that is when most proven methods switch on.';
  }

  // ---------------------------------------------------------------------------------------------- ML
  function drawML() {
    var ml = D.ml || {}, cal = ml.calibration || [];
    var h = '<table class="of-t"><thead><tr><th class="of-n">Ensemble odds band (2011 on)</th><th>Odds said</th><th>Target first</th><th>Stopped</th><th>Avg R</th><th>Bets</th></tr></thead><tbody>';
    cal.forEach(function (b, i) {
      h += '<tr><th class="of-n"><b>' + ['Lowest fifth', 'Second fifth', 'Middle fifth', 'Fourth fifth', 'Top fifth'][i] + '</b><span>' + (b.lo * 100).toFixed(0) + '-' + (b.hi * 100).toFixed(0) + '%</span></th>' +
        '<td>' + (num(b.pred) ? b.pred.toFixed(0) + '%' : '—') + '</td>' + cell(b.hit - 33.3, 20, num(b.hit) ? b.hit.toFixed(0) + '%' : '—') + '<td>' + (num(b.stop) ? b.stop.toFixed(0) + '%' : '—') + '</td>' +
        cell(b.ev, 0.5, fr(b.ev)) + '<td>' + (b.n || 0) + '</td></tr>';
    });
    $('of-cal').innerHTML = h + '</tbody></table>';
    var yrs = ml.years || {}, ks = Object.keys(yrs).sort().reverse();
    var t = '<table class="of-t sm"><thead><tr><th class="of-n">Year scored</th>' + ks.map(function (k) { return '<th>' + esc(k) + '</th>'; }).join('') + '</tr></thead><tbody>';
    t += '<tr><th class="of-n"><b>Ranking skill (AUC)</b><span>0.5 = coin toss</span></th>' + ks.map(function (k) { var a = yrs[k].auc; return num(a) ? cell(a - 0.5, 0.1, a.toFixed(2)) : '<td>—</td>'; }).join('') + '</tr>';
    t += '<tr><th class="of-n"><b>Trained on</b><span>bets known before Jan 1</span></th>' + ks.map(function (k) { return '<td>' + (yrs[k].trained_on || '—') + '</td>'; }).join('') + '</tr>';
    t += '<tr><th class="of-n"><b>Bets scored</b><span>closed that year</span></th>' + ks.map(function (k) { return '<td>' + (yrs[k].n || 0) + '</td>'; }).join('') + '</tr>';
    $('of-ml').innerHTML = t + '</tbody></table>';
    var now = ml.now || {};
    var w = now.weights || {}, top = Object.keys(w).sort(function (a, b) { return Math.abs(w[b]) - Math.abs(w[a]); }).slice(0, 5);
    $('of-ml-note').innerHTML = 'Two models averaged: a logistic regression and 30 boosted decision stumps, on ' + (ml.features || []).length + ' inputs (momentum, stretch, drawdown, volatility, implied volatility, positioning, mood, carry, valuation, each ranked against the asset\'s own past). ' +
      'Each January it is refit on bets whose outcome was already known, then scores that year, so no year is scored by a model that saw it. Runs on JustHodl\'s own AWS, no outside AI. ' +
      (top.length ? 'Strongest inputs now: ' + top.map(function (k) { return esc(k) + ' ' + (w[k] > 0 ? '+' : '') + w[k]; }).join(', ') + '.' : '');
  }

  // ---------------------------------------------------------------------------------------------- options
  function drawOptions() {
    var o = D.options;
    if (!o) { $('of-options').innerHTML = '<p class="mut" style="padding:8px">No volatility index read.</p>'; return; }
    var rows = [['Cheap months, 1996-2010', o.cheap_in], ['All months, 1996-2010', o.all_in], ['Cheap months, 2011 on', o.cheap_out], ['All months, 2011 on', o.all_out]];
    var h = '<table class="of-t"><thead><tr><th class="of-n">Months</th><th>Count</th><th>Call, avg return</th><th>Call paid off</th><th>Straddle, avg return</th><th>Straddle paid off</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      var s = r[1] || {};
      h += '<tr><th class="of-n"><b>' + r[0] + '</b></th><td>' + (s.n || 0) + '</td>' + cell(num(s.call) ? s.call * 100 : null, 40, num(s.call) ? fp(s.call * 100, 0) : '—') +
        '<td>' + (num(s.call_win) ? s.call_win + '%' : '—') + '</td>' + cell(num(s.straddle) ? s.straddle * 100 : null, 40, num(s.straddle) ? fp(s.straddle * 100, 0) : '—') +
        '<td>' + (num(s.straddle_win) ? s.straddle_win + '%' : '—') + '</td></tr>';
    });
    $('of-options').innerHTML = h + '</tbody></table>';
    $('of-options-note').innerHTML = 'Cheap = implied volatility low next to how much the asset actually moved in the last month (bottom fifth of its own past) and the volatility index itself in its lower 40%. ' +
      'Priced with the Black-Scholes formula at the Cboe index, no fees or bid-ask spread, so real fills cost more. Assets with a volatility index: ' + esc((o.assets || []).join(', ')) + '. ' +
      'Single-stock option chains come from the dealer gamma and volatility surface engine once it publishes.';
  }

  // ---------------------------------------------------------------------------------------------- one asset
  function pickAsset(s, scroll) {
    S.asset = s;
    if (window.history && window.history.replaceState) window.history.replaceState(null, '', '#a=' + encodeURIComponent(s));
    var sel = $('of-asset-sel'); if (sel) sel.value = s;
    loadAsset();
    if (scroll) { var el = $('s-asset'); if (el && el.scrollIntoView) el.scrollIntoView({ behavior: 'smooth' }); }
  }
  function loadAsset() {
    var s = S.asset;
    if (A[s]) { drawAsset(); return; }
    gj('data/opportunity-finder/a/' + String(s).replace(/[^A-Za-z0-9.-]/g, '_') + '.json').then(function (d) { A[s] = d || { rows: [] }; drawAsset(); });
  }
  function drawAsset() {
    var d = A[S.asset] || { rows: [] }, rows = d.rows || [];
    var svg = $('of-asset'); if (!svg) return;
    if (!rows.length) { svg.innerHTML = '<text x="20" y="40">No record for this asset.</text>'; $('of-asset-years').innerHTML = ''; return; }
    var W = 1000, Hh = 300, L = 50, T = 12, B = 24;
    var lv = rows.map(function (r) { return Math.log(r.px); });
    var lo = Math.min.apply(null, lv), hi = Math.max.apply(null, lv);
    var x = function (i) { return L + (W - L - 8) * i / Math.max(1, rows.length - 1); };
    var y = function (v) { return T + (Hh - T - B) * (1 - (v - lo) / (hi - lo || 1)); };
    var g = '';
    for (var k = 0; k <= 4; k++) { var v = lo + (hi - lo) * k / 4; g += '<line class="g" x1="' + L + '" x2="' + W + '" y1="' + y(v) + '" y2="' + y(v) + '"/><text x="2" y="' + (y(v) + 4) + '">' + fpx(Math.exp(v)) + '</text>'; }
    var ly = '';
    rows.forEach(function (r, i) { var yr = r.d.slice(0, 4); if (yr !== ly && +yr % 4 === 0) g += '<text x="' + x(i) + '" y="' + (Hh - 6) + '" text-anchor="middle">' + yr + '</text>'; ly = yr; });
    g += '<polyline fill="none" stroke="#a6acb8" stroke-width="1.3" points="' + rows.map(function (r, i) { return x(i).toFixed(1) + ',' + y(lv[i]).toFixed(1); }).join(' ') + '"/>';
    var proven = D.passed || [];
    rows.forEach(function (r, i) {
      var on = (r.on || []).filter(function (k) { return proven.indexOf(k) >= 0; });
      if (!on.length) return;
      var c = !r.o ? '#ffb020' : r.o[0] === 't' ? '#39ff14' : r.o[0] === 's' ? '#ff1744' : '#646b78';
      g += '<circle cx="' + x(i).toFixed(1) + '" cy="' + y(lv[i]).toFixed(1) + '" r="3.2" fill="' + c + '"><title>' + esc(r.d) + ' ' + on.map(mname).join(', ') + (r.o ? ' -> ' + fr(r.o[1], 1) : ' (open)') + '</title></circle>';
    });
    svg.innerHTML = g;
    var by = {};
    rows.forEach(function (r) {
      var on = (r.on || []).filter(function (k) { return proven.indexOf(k) >= 0; });
      if (!on.length || !r.o) return;
      var e = by[r.d.slice(0, 4)] = by[r.d.slice(0, 4)] || { n: 0, hit: 0, stop: 0, r: 0 };
      e.n++; e.r += r.o[1]; if (r.o[0] === 't') e.hit++; if (r.o[0] === 's') e.stop++;
    });
    var ys = Object.keys(by).sort().reverse();
    var h = '<table class="of-t sm"><thead><tr><th class="of-n">Proven setups</th>' + ys.map(function (y) { return '<th>' + y + '</th>'; }).join('') + '</tr></thead><tbody>';
    h += '<tr><th class="of-n"><b>Bets</b></th>' + ys.map(function (y) { return '<td>' + by[y].n + '</td>'; }).join('') + '</tr>';
    h += '<tr><th class="of-n"><b>Reached target</b></th>' + ys.map(function (y) { return '<td>' + by[y].hit + '</td>'; }).join('') + '</tr>';
    h += '<tr><th class="of-n"><b>Stopped</b></th>' + ys.map(function (y) { return '<td>' + by[y].stop + '</td>'; }).join('') + '</tr>';
    h += '<tr><th class="of-n"><b>Avg R</b></th>' + ys.map(function (y) { var a = by[y].r / by[y].n; return cell(a, 1, a.toFixed(2)); }).join('') + '</tr>';
    $('of-asset-years').innerHTML = ys.length ? h + '</tbody></table>' : '<p class="mut" style="padding:8px">No proven setup has closed on this asset yet.</p>';
    var row = (D.rows || []).filter(function (r) { return r.s === S.asset; })[0];
    $('of-asset-note').innerHTML = esc(d.n || S.asset) + ': ' + rows.length + ' month-ends since ' + esc(rows[0].d) + '. Dots mark months when a proven method was on' +
      (row ? '. Today: stop ' + fpx(row.stop) + ' (' + fp(row.stop_pct) + '), target ' + fpx(row.target) + ' (' + fp(row.target_pct) + ')' : '') + '. <a href="/chart.html?t=' + encodeURIComponent(/^FX:/.test(S.asset) ? S.asset.slice(3) + 'USD' : S.asset) + '">Open on the chart</a>';
  }
  function drawAssetSel() {
    var sel = $('of-asset-sel'); if (!sel) return;
    sel.innerHTML = (D.rows || []).map(function (r) { return '<option value="' + esc(r.s) + '">' + esc(r.n) + ' (' + esc(r.s) + ')</option>'; }).join('');
    sel.value = S.asset;
    sel.onchange = function () { pickAsset(sel.value, false); };
  }

  // ---------------------------------------------------------------------------------------------- method
  function drawMethod() {
    var rule = D.rule || {};
    $('of-method').innerHTML = '<ul>' +
      '<li><b>One plan for every bet.</b> Stop: ' + esc(rule.stop) + '. Target: ' + esc(rule.target) + '. ' + esc(rule.score) + ', within ' + (D.horizon_days || 63) + ' trading days. Daily closes decide which came first.</li>' +
      '<li><b>Tested honestly.</b> ' + esc(rule.test) + '. Ranks compare each value with the asset\'s own past only; similar setups use only past bets whose outcome was already known. Release dates are respected (positioning three days after the report, monthly rates six weeks).</li>' +
      '<li><b>Methods.</b> ' + (D.methods || []).map(function (m) { return esc(m.name); }).join('; ') + '.</li>' +
      '<li><b>What it does not cover yet.</b> Carry is measured for currencies and bonds only (no free futures curves for commodity roll). Margin of safety has history only for the S&amp;P 500 and its funds (the implied equity premium); single-stock fair values have no history long enough to test, so they are not scored here. Fees, spreads and taxes are not taken off.</li>' +
      '<li><b>Sources.</b> ' + (D.sources || []).map(esc).join('; ') + '.</li>' +
      '<li><b>Feed.</b> <a href="/data/opportunity-finder/signals.json">signals.json</a> carries each asset\'s stop, target, odds and proven methods for the asset picker and the risk versus reward meter.</li></ul>';
  }

  function tip() {}
  function drawAll() {
    (D.methods || []).forEach(function (m) { META[m.id] = m; });
    (D.rows || []).forEach(function (r) { NAMES[r.s] = r.n; });
    drawRead(); drawNow(); drawMethods(); drawYears(); drawMisses(); drawML(); drawOptions(); drawAssetSel(); drawMethod(); loadAsset();
  }
  function start() {
    var m = /a=([^&]+)/.exec(location.hash || '');
    if (m) S.asset = decodeURIComponent(m[1]);
    gj('data/opportunity-finder.json').then(function (d) {
      if (!d || !d.rows) { $('of-status').textContent = 'The opportunity finder has not published yet.'; return; }
      D = d; drawAll();
      gj('data/opportunity-finder/history.json').then(function (h) { H = h; drawBreadth(); });
    });
  }
  window.JHOpportunityFinder = { state: function () { return { S: S, rows: D ? D.rows.length : 0 }; }, pick: pickAsset, tip: tip };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
