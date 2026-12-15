/* jh-pro-screens4.js 1.0.0: the central bank monitor page (central-banks.html).
   Draws data/central-banks.json and data/central-banks/history.json (engine justhodl-central-banks, BIS policy rates).
   Uses the chart kit of jh-pro-screens3.js (line chart, hover readout), which must load first. */
(function (root, factory) {
  var api = factory(root);
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHProScreens4 = api;
})(typeof self !== 'undefined' ? self : this, function (root) {
  'use strict';
  var VERSION = '1.0.0';
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var COL = { good: '#5cc8a8', bad: '#e07a6a', acc: '#F0B429', dim: '#8a836f', blue: '#8fb3e8', purple: '#b58fe0', orange: '#e09a5a', line: '#e8e2d4' };
  function kit() { return (root && root.JHProScreens3) || (typeof require === 'function' ? require('./jh-pro-screens3.js') : null); }

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function day(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10) || 1) + ', ' + d.slice(0, 4) : '–'; }
  function monthYear(d) { return d ? MONTHS[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }
  function sgn(v) { return v > 0 ? '+' : v < 0 ? '−' : ''; }
  function rate(v) { if (!isNum(v)) return '–'; var t = Math.abs(v).toFixed(3).replace(/0+$/, '').replace(/\.$/, ''); if (t.indexOf('.') < 0) t += '.00'; else if (t.split('.')[1].length < 2) t += '0'; return (v < 0 ? '−' : '') + t + '%'; }
  function lvl(v, d) { return isNum(v) ? (v < 0 ? '−' : '') + Math.abs(v).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function pts(v, d) { return isNum(v) ? sgn(v) + Math.abs(v).toFixed(d == null ? 2 : d) : '–'; }
  function bp(v) { return isNum(v) ? (v === 0 ? '0' : sgn(v) + Math.abs(v)) : '–'; }
  function cls(v) { return !isNum(v) ? 'ps-dim' : v > 0 ? 'ps-good' : v < 0 ? 'ps-bad' : ''; }
  function ordinal(n) { var s = ['th', 'st', 'nd', 'rd'], v = n % 100; return n + (s[(v - 20) % 10] || s[v] || s[0]); }
  /* a hike reads red (tighter money), a cut green; strength grows with size (span = full colour) */
  function heatBp(v, span) {
    if (!isNum(v) || v === 0) return '';
    var a = Math.min(1, Math.abs(v) / (span || 100));
    return 'background:rgba(' + (v > 0 ? '224,122,106,' : '92,200,168,') + (0.12 + 0.6 * a).toFixed(2) + ')';
  }
  function dec(d) { return kit().dec(d); }
  function width(el) { return el && el.clientWidth ? Math.max(320, el.clientWidth - 30) : 900; }
  function tile(l, v, s, c) { return '<div class="ps-tile"><div class="ps-tl">' + l + '</div><div class="ps-tv ' + (c || '') + '">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; }
  function xMonth(v) { var y = Math.floor(v + 1e-6), mo = Math.min(11, Math.round((v - y) * 12)); return MONTHS[mo] + ' ' + y; }
  function fetchJson(win, path) {
    var tries = [path + '?t=' + Date.now(), 'https://justhodl.ai' + path + '?t=' + Date.now()];
    function go(k) { return win.fetch(tries[k], { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).catch(function (e) { if (k + 1 < tries.length) return go(k + 1); throw e; }); }
    return go(0);
  }
  function sourcesHtml(D) {
    return '<ul class="ps-fine">' + (D.notes || []).map(function (n) { return '<li>' + esc(n) + '</li>'; }).join('') + '</ul>' +
      (D.sources || []).map(function (s) { return '<p class="ps-credit">Source: <a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a>' + (s.note ? ' · ' + esc(s.note) : '') + '</p>'; }).join('');
  }

  /* ------------------------------------------------------------------ the document */
  function row(D, area) { return (D.rows || []).filter(function (r) { return r.area === area; })[0]; }
  function aggRows(D) {
    var a = D.aggregates || {}, f = a.fields || [];
    return (a.rows || []).map(function (r) { var o = {}; f.forEach(function (k, i) { o[k] = r[i]; }); return o; });
  }
  /* a packed monthly series {start, v:[...]} -> [[YYYY-MM, v]] */
  function unpack(p) {
    if (!p || !p.start) return [];
    var y = +p.start.slice(0, 4), m = +p.start.slice(5, 7) - 1;
    return (p.v || []).map(function (v, i) { var mm = m + i; return [(y + Math.floor(mm / 12)) + '-' + ('0' + (mm % 12 + 1)).slice(-2), v]; }).filter(function (q) { return isNum(q[1]); });
  }
  function moveText(m) {
    if (!m) return '–';
    return '<span class="ps4-mv ' + (m.bp > 0 ? 'ps4-up' : 'ps4-dn') + '">' + (m.bp > 0 ? '▲ ' : '▼ ') + Math.abs(m.bp) + '</span> <span class="ps-dim">' + esc(day(m.date)) + '</span>';
  }
  function streakText(r) {
    var s = r.streak;
    if (!s) return r.market ? '<span class="ps-dim">market rate</span>' : '<span class="ps-dim">no move in 6 years</span>';
    return ordinal(s.count) + ' ' + s.dir + (s.count > 1 ? ' in a row' : '') + ' <span class="ps-dim">since ' + esc(monthYear(s.since)) + '</span>';
  }
  function rangeBar(r) {
    if (!isNum(r.high96) || !isNum(r.low96) || r.high96 - r.low96 < 1e-9) return '–';
    var p = Math.max(0, Math.min(100, (r.rate - r.low96) / (r.high96 - r.low96) * 100));
    return '<span class="ps3-range ps4-range" title="low ' + rate(r.low96) + ' · high ' + rate(r.high96) + ' since 1996"><i style="left:' + p + '%"></i></span>';
  }

  function cbTiles(D) {
    var s = D.summary || {}, us = row(D, 'US') || {}, xm = row(D, 'XM') || {};
    var lead = s.lower_than_a_year_ago > s.higher_than_a_year_ago ? 'Most banks are cutting' : s.higher_than_a_year_ago > s.lower_than_a_year_ago ? 'Most banks are hiking' : 'Banks are split';
    return tile('Federal Reserve', rate(us.rate), us.last_move ? 'last move ' + (us.last_move.bp > 0 ? 'up ' : 'down ') + Math.abs(us.last_move.bp) + ' on ' + day(us.last_move.date) : 'no move in 6 years') +
      tile('European Central Bank', rate(xm.rate), xm.last_move ? 'last move ' + (xm.last_move.bp > 0 ? 'up ' : 'down ') + Math.abs(xm.last_move.bp) + ' on ' + day(xm.last_move.date) : '') +
      tile(lead, (s.lower_than_a_year_ago || 0) + ' lower · ' + (s.higher_than_a_year_ago || 0) + ' higher', 'of ' + (s.banks || 0) + ' banks, against a year ago (' + (s.same_as_a_year_ago || 0) + ' unchanged)') +
      tile('World rate, weighted', lvl(s.weighted_rate, 2), 'median bank ' + lvl(s.median_rate, 2) + ' · ' + esc(monthYear((s.month || '') + '-01'))) +
      tile('Median real rate', lvl(s.median_real_rate, 2), (s.negative_real || 0) + ' of ' + (s.with_real || 0) + ' banks below inflation' + (s.real_month ? ' · ' + esc(monthYear(s.real_month + '-01')) : ''), cls(s.median_real_rate));
  }

  var SORTS = {
    size: null,
    rate: function (r) { return r.rate; },
    chg_12m: function (r) { return r.chg_12m; },
    real: function (r) { return r.real; },
    last: function (r) { return r.last_move ? r.last_move.date : ''; }
  };
  function cbBoard(D, opt) {
    opt = opt || {};
    var rows = (D.rows || []).slice(), k = opt.sort || 'size', f = SORTS[k], yr = D.imf_year ? D.imf_year + 1 : 'next year';
    if (f) {
      var us = rows.filter(function (r) { return r.area === 'US'; }), rest = rows.filter(function (r) { return r.area !== 'US'; });
      rest.sort(function (a, b) { var x = f(a), y = f(b); if (x == null || x === '') return 1; if (y == null || y === '') return -1; return x < y ? 1 : x > y ? -1 : 0; });
      if (opt.dir === 'asc') rest.reverse();
      rows = us.concat(rest.filter(function (r) { return f(r) != null && f(r) !== ''; })).concat(rest.filter(function (r) { return f(r) == null || f(r) === ''; }));
    }
    var h = '<div class="ps-scroll"><table class="ps-t ps4-board"><thead><tr><th class="l">Central bank</th><th>Rate</th><th class="l">Last move <span class="ps-dim">(points × 100)</span></th><th class="l">The run it belongs to</th>' +
      '<th title="change over 3 months, points × 100">3 months</th><th title="change over 12 months, points × 100">12 months</th><th title="moves in the last 12 months">Moves, 12m</th><th>A year ago</th>' +
      '<th class="l" title="where the rate sits between its lowest and highest since 1996">Range since 1996</th><th title="consumer prices against a year before, latest BIS month">Inflation</th><th title="policy rate minus inflation">Real rate</th>' +
      '<th title="the IMF\'s inflation forecast for ' + yr + '">IMF inflation ' + yr + '</th><th title="policy rate minus the IMF\'s inflation forecast">Forward real</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      var mv12 = isNum(r.hikes_12m) ? (r.hikes_12m || r.cuts_12m ? (r.hikes_12m ? '<span class="ps4-up">▲' + r.hikes_12m + '</span> ' : '') + (r.cuts_12m ? '<span class="ps4-dn">▼' + r.cuts_12m + '</span>' : '') : '<span class="ps-dim">none</span>') : '<span class="ps-dim">–</span>';
      h += '<tr class="' + (r.area === 'US' ? 'ps-pin' : '') + (opt.sel === r.area ? ' ps4-sel' : '') + '"><td class="l"><button type="button" class="ps-name" data-cb-pick="' + esc(r.area) + '">' + esc(r.country) + '</button><span class="ps-sym">' + esc(r.bank) + '</span></td>' +
        '<td><b>' + rate(r.rate) + '</b></td><td class="l">' + (r.market ? '<span class="ps-dim">moves with the market</span>' : moveText(r.last_move)) + '</td><td class="l">' + streakText(r) + '</td>' +
        '<td style="' + heatBp(r.chg_3m, 100) + '">' + bp(r.chg_3m) + '</td><td style="' + heatBp(r.chg_12m, 200) + '">' + bp(r.chg_12m) + '</td><td>' + mv12 + '</td><td>' + rate(r.year_ago) + '</td>' +
        '<td class="l">' + rangeBar(r) + '</td><td>' + lvl(r.cpi) + (r.cpi_month ? ' <span class="ps-dim">' + esc(MONTHS[+r.cpi_month.slice(5, 7) - 1]) + '</span>' : '') + '</td><td class="' + cls(r.real) + '">' + pts(r.real) + '</td>' +
        '<td>' + lvl(r.imf_infl_next) + '</td><td class="' + cls(r.real_fwd) + '">' + pts(r.real_fwd) + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* share of banks above and below their rate of a year before, and the monthly hikes and cuts */
  function cycleChart(D, opt) {
    var A = aggRows(D), from = opt.from || 1996;
    var hi = [], lo = [], net = [];
    A.forEach(function (a) {
      if (!a.banks_12m) return;
      var x = dec(a.month), u = a.higher_12m / a.banks_12m * 100, d = a.lower_12m / a.banks_12m * 100;
      hi.push([x, u]); lo.push([x, d]); net.push([x, u - d]);
    });
    var series = opt.net ? [{ pts: net, col: COL.acc, w: 1.8, label: 'Higher minus lower' }]
      : [{ pts: hi, col: COL.bad, w: 1.7, label: 'Higher than a year ago' }, { pts: lo, col: COL.good, w: 1.7, label: 'Lower than a year ago' }];
    return kit().lineChart(series, { width: opt.width, height: 240, from: from, zero: true, ref: opt.net ? 0 : null, fmt: function (v) { return Math.round(v) + '%'; }, label: 'share of central banks with rates above and below a year before', xfmt: xMonth });
  }
  function monthBars(D, opt) {
    var A = aggRows(D).filter(function (a) { return +a.month.slice(0, 4) >= (opt.from || 1996); });
    if (A.length < 3) return '';
    var W = Math.max(320, opt.width || 900), H2 = 120, L = 54, R = 64, T = 16, B = 22, Ht = T + H2 + B, w = W - L - R, n = A.length;
    var mx = Math.max(4, Math.max.apply(null, A.map(function (a) { return Math.max(a.hiking, a.cutting); })));
    var y0 = T + H2 / 2, bw = Math.max(1, w / n - 0.5), x = function (i) { return L + i * w / Math.max(1, n - 1); };
    var s = '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + Ht + '" role="img" aria-label="banks hiking and cutting each month">';
    s += '<text class="ps-ax" x="' + L + '" y="10">banks that hiked (up) and cut (down) in each month</text><line x1="' + L + '" x2="' + (L + w) + '" y1="' + y0 + '" y2="' + y0 + '" stroke="#2B2820"/>';
    s += '<text class="ps-ax" x="' + (L - 6) + '" y="' + (T + 8) + '" text-anchor="end">' + mx + '</text><text class="ps-ax" x="' + (L - 6) + '" y="' + (T + H2) + '" text-anchor="end">' + mx + '</text>';
    var every = n > 240 ? 5 : n > 120 ? 2 : 1;
    A.forEach(function (a, i) {
      var hu = a.hiking / mx * H2 / 2, hd = a.cutting / mx * H2 / 2;
      if (a.hiking) s += '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + (y0 - hu).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + hu.toFixed(1) + '" fill="' + COL.bad + '"><title>' + esc(monthYear(a.month + '-01')) + ': ' + a.hiking + ' hiked</title></rect>';
      if (a.cutting) s += '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + y0 + '" width="' + bw.toFixed(1) + '" height="' + hd.toFixed(1) + '" fill="' + COL.good + '"><title>' + esc(monthYear(a.month + '-01')) + ': ' + a.cutting + ' cut</title></rect>';
      var yr = +a.month.slice(0, 4);
      if (a.month.slice(5, 7) === '01' && yr % every === 0) s += '<text class="ps-ax" x="' + x(i).toFixed(1) + '" y="' + (Ht - 6) + '" text-anchor="middle">' + yr + '</text>';
    });
    var l = A[n - 1];
    s += '<text class="ps-val" x="' + (L + w + 6) + '" y="' + (T + 10) + '" style="fill:' + COL.bad + '">▲' + l.hiking + '</text><text class="ps-val" x="' + (L + w + 6) + '" y="' + (T + H2) + '" style="fill:' + COL.good + '">▼' + l.cutting + '</text>';
    return s + '</svg>';
  }
  function worldRate(D, opt) {
    var A = aggRows(D), q = function (k) { return A.filter(function (a) { return isNum(a[k]); }).map(function (a) { return [dec(a.month), a[k]]; }); };
    return kit().lineChart([{ pts: q('weighted_rate'), col: COL.acc, w: 1.8, label: 'Weighted by economy' }, { pts: q('median_rate'), col: COL.blue, w: 1.5, label: 'Median bank' }, { pts: q('median_real_rate'), col: COL.purple, w: 1.3, op: 0.9, label: 'Median real rate' }],
      { width: opt.width, height: 240, from: opt.from || 1996, ref: 0, fmt: function (v) { return lvl(v, 1); }, label: 'world policy rate', xfmt: xMonth });
  }

  /* one bank: its monthly rate since 1995 with its real rate, and the change from a year before */
  function bankSeries(H, area) { return unpack(((H || {}).monthly || {})[area]).map(function (p) { return [dec(p[0]), p[1], p[0]]; }); }
  function bankChart(D, H, area, opt) {
    var r = row(D, area) || {}, m = bankSeries(H, area), cpi = {};
    unpack(((H || {}).cpi || {})[area]).forEach(function (p) { cpi[p[0]] = p[1]; });
    var series = [{ pts: m, col: COL.acc, w: 1.8, label: r.country || area }];
    if (opt.real) series.push({ pts: m.filter(function (p) { return isNum(cpi[p[2]]); }).map(function (p) { return [p[0], p[1] - cpi[p[2]]]; }), col: COL.purple, w: 1.3, label: 'Real rate' });
    if (opt.vs && opt.vs !== area) { var o = row(D, opt.vs) || {}; series.unshift({ pts: bankSeries(H, opt.vs), col: COL.blue, w: 1.3, op: 0.85, label: o.country || opt.vs }); }
    return kit().lineChart(series, { width: opt.width, height: 260, from: opt.from || 1996, ref: opt.real ? 0 : null, fmt: function (v) { return lvl(v, 2); }, label: (r.bank || area) + ' policy rate', xfmt: xMonth });
  }
  function bankYearChange(D, H, area, opt) {
    var m = unpack(((H || {}).monthly || {})[area]), by = {}, out = [];
    m.forEach(function (p) { by[p[0]] = p[1]; });
    m.forEach(function (p) { var y = +p[0].slice(0, 4) - 1, k = y + p[0].slice(4); if (isNum(by[k])) out.push([dec(p[0]), (p[1] - by[k]) * 100]); });
    return kit().lineChart([{ pts: out, col: COL.orange, w: 1.5, label: 'Change from a year before' }], { width: opt.width, height: 150, from: opt.from || 1996, zero: true, ref: 0, fmt: function (v) { return (v > 0 ? '+' : v < 0 ? '−' : '') + Math.round(Math.abs(v)); }, label: 'change from a year before, points × 100', xfmt: xMonth });
  }
  function movesList(D, H, area) {
    var mv = ((H || {}).moves || {})[area], r = row(D, area) || {};
    if (r.market) return '<p class="ps-note">The BIS series for ' + esc(r.country) + ' is a market rate that moves most days, so single moves are not listed.</p>';
    if (!mv || !(mv.moves || []).length) return '<p class="ps-note">No move since ' + esc(day(mv && mv.from)) + '.</p>';
    var prev = mv.start, out = mv.moves.slice().map(function (m) { var d = { date: m[0], to: m[1], bp: isNum(prev) ? Math.round((m[1] - prev) * 100) : null }; prev = m[1]; return d; }).reverse();
    return '<div class="ps4-moves">' + out.map(function (m) { return '<span class="ps4-chip ' + (m.bp > 0 ? 'ps4-up' : 'ps4-dn') + '" title="to ' + rate(m.to) + '">' + esc(day(m.date)) + ' <b>' + (m.bp > 0 ? '▲' : '▼') + Math.abs(m.bp) + '</b> ' + rate(m.to) + '</span>'; }).join('') + '</div>';
  }

  /* every bank by every month: hikes red, cuts green, the number is the change in points × 100 */
  function quilt(D, H, opt) {
    var months = [], end = (D.as_of || '').slice(0, 7), n = opt.months || 36, y = +end.slice(0, 4), m = +end.slice(5, 7) - 1;
    for (var i = n - 1; i >= 0; i--) { var mm = m - i, yy = y + Math.floor(mm / 12); mm = ((mm % 12) + 12) % 12; months.push(yy + '-' + ('0' + (mm + 1)).slice(-2)); }
    var h = '<div class="ps-scroll"><table class="ps-t ps4-quilt"><thead><tr><th class="l">Bank</th>' + months.map(function (k) { return '<th title="' + esc(monthYear(k + '-01')) + '">' + (k.slice(5) === '01' || k === months[0] ? '<b>' + k.slice(2, 4) + '</b>' : '') + MONTHS[+k.slice(5) - 1].slice(0, 1) + '</th>'; }).join('') + '<th>Net</th></tr></thead><tbody>';
    (D.rows || []).forEach(function (r) {
      var ser = {}; unpack(((H || {}).monthly || {})[r.area]).forEach(function (p) { ser[p[0]] = p[1]; });
      var net = 0, cells = months.map(function (k, i) {
        var pk = i ? months[i - 1] : (function () { var yy = +k.slice(0, 4), mo = +k.slice(5) - 2; if (mo < 0) { yy -= 1; mo += 12; } return yy + '-' + ('0' + (mo + 1)).slice(-2); })();
        var a = ser[k], b = ser[pk];
        if (!isNum(a) || !isNum(b)) return '<td class="ps4-q0"></td>';
        var c = Math.round((a - b) * 100);
        if (r.market && Math.abs(c) < 10) c = 0;
        if (Math.abs(c) < 4) return '<td class="ps4-q0"></td>';
        net += c;
        return '<td style="' + heatBp(c, 75) + '" title="' + esc(r.country + ', ' + monthYear(k + '-01') + ': ' + (c > 0 ? 'up ' : 'down ') + Math.abs(c) + ' to ' + rate(a)) + '">' + Math.abs(c) + '</td>';
      }).join('');
      h += '<tr class="' + (r.area === 'US' ? 'ps-pin' : '') + '"><td class="l"><button type="button" class="ps-name" data-cb-pick="' + esc(r.area) + '">' + esc(r.country) + '</button>' + (r.market ? ' <span class="ps-dim">market</span>' : '') + '</td>' + cells + '<td style="' + heatBp(net, 300) + '">' + bp(net) + '</td></tr>';
    });
    return h + '</tbody></table></div>';
  }

  /* ------------------------------------------------------------------ the world map */
  function mapModel(D) {
    var by = {}, xm = row(D, 'XM');
    (D.rows || []).forEach(function (r) { if (r.area !== 'XM') by[r.iso3] = r; });
    (D.euro_members || []).forEach(function (iso) { if (xm && !by[iso]) by[iso] = xm; });
    function note(r) { return r.area === 'XM' ? '· euro area (ECB)' : '· ' + r.bank; }
    function lay(key, label, kind, span, title, get, text, legend) {
      return { key: key, label: label, kind: kind, span: span, title: title, unit: key === 'chg' ? '' : '%', legend: legend,
               value: function (iso) { var r = by[iso], v = r ? get(r) : null; return isNum(v) ? { v: v, text: text(v), note: note(r) } : null; } };
    }
    return {
      key: 'central-banks', title: 'Policy rates around the world', noneWord: 'no BIS rate', source: 'BIS central bank policy rates',
      layers: [
        lay('rate', 'Policy rate', 'seq', 12, 'Policy rate today', function (r) { return r.rate; }, rate, function (v) { return lvl(v, 0); }),
        lay('real', 'Real rate', 'div', 5, 'Policy rate minus inflation', function (r) { return r.real; }, function (v) { return pts(v) + ' points'; }, function (v) { return pts(v, 0); }),
        lay('chg', 'Change in 12 months', 'div', 200, 'Change over 12 months, points × 100 (green = cut)', function (r) { return isNum(r.chg_12m) ? -r.chg_12m : null; }, function (v) { return (v > 0 ? 'cut ' : v < 0 ? 'raised ' : 'unchanged ') + (v ? Math.abs(v) : ''); }, function (v) { return (v > 0 ? 'cut ' : v < 0 ? 'up ' : '') + Math.abs(Math.round(v)); })
      ],
      countries: function () { return Object.keys(by); },
      columns: function () {
        return [
          { k: 'rate', label: 'Rate', get: function (iso) { return (by[iso] || {}).rate; }, text: rate },
          { k: 'chg', label: '12 months', get: function (iso) { return (by[iso] || {}).chg_12m; }, text: bp },
          { k: 'real', label: 'Real', get: function (iso) { return (by[iso] || {}).real; }, text: function (v) { return pts(v); } }
        ];
      },
      tip: function (iso) {
        var r = by[iso]; if (!r) return [];
        return [['Rate', rate(r.rate)], ['Last move', r.last_move ? bp(r.last_move.bp) + ' on ' + day(r.last_move.date) : (r.market ? 'market rate' : 'none in 6 years')], ['12 months', bp(r.chg_12m)], ['Real rate', pts(r.real)]];
      },
      status: function () { return 'Rates up to ' + esc(day(D.as_of)) + '. The euro countries take the ECB\'s rate. Click a country to draw its bank below the map.'; }
    };
  }

  /* ------------------------------------------------------------------ mount */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, K = kit();
    var D = null, H = null, models = {}, tmr, sc = { area: 'US', vs: '', real: false, from: 1996, cyFrom: 1996, net: false, sort: 'size', dir: 'desc', months: 36 };
    function press(attr, val) { Array.prototype.forEach.call(doc.querySelectorAll('[' + attr + ']'), function (b) { b.setAttribute('aria-pressed', String(b.getAttribute(attr) === val)); }); }
    function put(id, r) { var el = $(id); if (!el) return; el.innerHTML = r.svg; models[id] = r.model; var t = $(id + '-tip'); if (t) t.innerHTML = t.getAttribute('data-hint') || ''; }
    function seg(attr, list, cur) { return list.map(function (p) { return '<button type="button" class="ps-btn" ' + attr + '="' + esc(p[0]) + '" aria-pressed="' + (String(p[0]) === String(cur)) + '">' + esc(p[1]) + '</button>'; }).join(''); }
    doc.addEventListener('mousemove', function (e) {
      var box = e.target.closest && e.target.closest('[data-ps4-chart]'); if (!box) return;
      var m = models[box.id], svg = box.querySelector('svg'), t = $(box.id + '-tip');
      if (!m || !svg || !t) return;
      var b = svg.getBoundingClientRect(), px = (e.clientX - b.left) / b.width * m.W, txt = K.readout(m, (px - m.L) / m.w);
      if (txt) t.innerHTML = txt;
    });
    function drawBoard() { $('cb-board').innerHTML = cbBoard(D, { sort: sc.sort, dir: sc.dir, sel: sc.area }); }
    function drawCycle() {
      put('cb-cycle', cycleChart(D, { width: width($('cb-cycle')), from: sc.cyFrom, net: sc.net }));
      $('cb-bars').innerHTML = monthBars(D, { width: width($('cb-cycle')), from: sc.cyFrom });
      put('cb-world', worldRate(D, { width: width($('cb-world')), from: sc.cyFrom }));
    }
    function drawBank() {
      var r = row(D, sc.area) || {}, box = $('cb-bank');
      $('cb-bank-title').textContent = (r.country || sc.area) + ': ' + (r.bank || '');
      if (!H) { box.innerHTML = '<p class="ps-note">Reading the history…</p>'; return; }
      put('cb-bank', bankChart(D, H, sc.area, { width: width(box), from: sc.from, real: sc.real, vs: sc.vs }));
      put('cb-bank-yc', bankYearChange(D, H, sc.area, { width: width(box), from: sc.from }));
      $('cb-moves').innerHTML = movesList(D, H, sc.area);
      $('cb-bank-note').innerHTML = r.area ? esc(r.bank) + ' sets <b>' + rate(r.rate) + '</b> (BIS, ' + esc(day(r.date)) + '). ' + (r.last_move ? 'Its last move was ' + (r.last_move.bp > 0 ? 'a hike of ' : 'a cut of ') + Math.abs(r.last_move.bp) + ' on ' + esc(day(r.last_move.date)) + ', the ' + streakText(r).replace(/<[^>]+>/g, '') + '. ' : '') +
        'Since 1996 it ranged from ' + rate(r.low96) + ' to ' + rate(r.high96) + '.' + (isNum(r.real) ? ' Against inflation of ' + lvl(r.cpi) + ' the real rate is ' + pts(r.real) + ' points.' : '') : '';
    }
    function drawQuilt() { $('cb-quilt').innerHTML = quilt(D, H, { months: sc.months }); }
    function drawAll() { $('cb-tiles').innerHTML = cbTiles(D); drawBoard(); drawCycle(); drawBank(); if (H) drawQuilt(); }
    function pick(a, scroll) {
      sc.area = a; $('cb-sel').value = a; drawBank(); drawBoard();
      if (scroll) { var s = $('s-bank'); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
    }
    doc.addEventListener('click', function (e) {
      if (!D || !e.target.closest) return;
      var mapHit = e.target.closest('#cb-map [data-iso]');
      if (mapHit) { var iso = mapHit.getAttribute('data-iso'), hit = (D.rows || []).filter(function (r) { return r.iso3 === iso; })[0] || ((D.euro_members || []).indexOf(iso) >= 0 ? row(D, 'XM') : null); if (hit) pick(hit.area, false); return; }
      var t = e.target.closest('[data-cb-pick],[data-cb-span],[data-cb-cy],[data-cb-sort],[data-cb-q],#cb-real,#cb-net'); if (!t) return;
      if (t.hasAttribute('data-cb-pick')) { pick(t.getAttribute('data-cb-pick'), !t.closest('#s-bank')); return; }
      if (t.hasAttribute('data-cb-span')) { sc.from = +t.getAttribute('data-cb-span'); press('data-cb-span', String(sc.from)); drawBank(); }
      else if (t.hasAttribute('data-cb-cy')) { sc.cyFrom = +t.getAttribute('data-cb-cy'); press('data-cb-cy', String(sc.cyFrom)); drawCycle(); }
      else if (t.hasAttribute('data-cb-sort')) { var k = t.getAttribute('data-cb-sort'); sc.dir = sc.sort === k && sc.dir === 'desc' && k !== 'size' ? 'asc' : 'desc'; sc.sort = k; press('data-cb-sort', k); drawBoard(); }
      else if (t.hasAttribute('data-cb-q')) { sc.months = +t.getAttribute('data-cb-q'); press('data-cb-q', String(sc.months)); drawQuilt(); }
      else if (t.id === 'cb-real') { sc.real = !sc.real; t.setAttribute('aria-pressed', String(sc.real)); drawBank(); }
      else if (t.id === 'cb-net') { sc.net = !sc.net; t.setAttribute('aria-pressed', String(sc.net)); drawCycle(); }
    });
    doc.addEventListener('change', function (e) {
      if (!D || !e.target) return;
      if (e.target.id === 'cb-sel') pick(e.target.value, false);
      else if (e.target.id === 'cb-vs') { sc.vs = e.target.value; drawBank(); }
    });
    fetchJson(win, '/data/central-banks.json').then(function (d) {
      D = d;
      var s = D.summary || {}, y = new Date().getUTCFullYear();
      $('ps-status').innerHTML = 'Policy rates up to <b>' + day(D.as_of) + '</b> for ' + (s.banks || 0) + ' central banks (BIS). ' + (D.stale || []).map(function (x) { return esc(x.country) + ' last ' + esc(day(x.last)) + ' (' + esc(x.why) + ')'; }).join('; ') + (D.stale && D.stale.length ? '. ' : '') + 'Updated ' + esc(String(D.generated || '').slice(0, 16).replace('T', ' ')) + ' UTC.';
      var opts = (D.rows || []).map(function (r) { return '<option value="' + esc(r.area) + '">' + esc(r.country + ' · ' + r.bank) + '</option>'; }).join('');
      $('cb-sel').innerHTML = opts; $('cb-sel').value = sc.area;
      $('cb-vs').innerHTML = '<option value="">Compare with…</option>' + opts;
      $('cb-sorts').innerHTML = seg('data-cb-sort', [['size', 'Largest economy first'], ['rate', 'Highest rate'], ['chg_12m', 'Most raised in 12 months'], ['real', 'Highest real rate'], ['last', 'Latest move']], sc.sort);
      $('cb-spans').innerHTML = seg('data-cb-span', [['1996', 'Since 1996'], [String(y - 10), '10 years'], [String(y - 5), '5 years'], [String(y - 2), '2 years']], String(sc.from));
      $('cb-cys').innerHTML = seg('data-cb-cy', [['1996', 'Since 1996'], [String(y - 10), '10 years'], [String(y - 5), '5 years']], String(sc.cyFrom));
      $('cb-qs').innerHTML = seg('data-cb-q', [['24', '2 years'], ['36', '3 years'], ['60', '5 years'], ['120', '10 years']], String(sc.months));
      drawAll();
      $('ps-sources').innerHTML = sourcesHtml(D);
      if (win.JHWorldMap && $('cb-map')) { try { win.JHWorldMap.mount($('cb-map'), mapModel(D)); } catch (err) { $('cb-map').innerHTML = ''; } }
      fetchJson(win, '/data/central-banks/history.json').then(function (h) { H = h; drawBank(); drawQuilt(); }).catch(function () { $('cb-bank').innerHTML = '<p class="ps-note">The history could not be read.</p>'; });
    }).catch(function (e) { $('ps-status').innerHTML = '<span class="ps-warn">The central bank document could not be read (' + esc(e && e.message) + ').</span>'; });
    win.addEventListener('resize', function () { clearTimeout(tmr); tmr = setTimeout(function () { if (D) drawAll(); }, 200); });
  }

  return { VERSION: VERSION, rate: rate, unpack: unpack, cbTiles: cbTiles, cbBoard: cbBoard, cycleChart: cycleChart, monthBars: monthBars, worldRate: worldRate,
           bankChart: bankChart, bankYearChange: bankYearChange, movesList: movesList, quilt: quilt, mapModel: mapModel, mount: mount };
});
