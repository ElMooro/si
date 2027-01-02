/* jh-fred-heat.js 1.0.0 — heat maps on two FRED desks, first thing inside the desk's own scroll box (#macro-body).
   Khalid, 2026-12-16: "I think i have an engine for Securities held outright which have all the different securities held
   outright data. If so add a heatmap to it and add it to bloomberg go" and "Same for ice boa".
   securities-held-outright.html -> data/soma-heat.json; ice-bofa-indices.html -> data/bofa-heat.json (engine
   justhodl-fred-desk-heat, daily 23:25 UTC). Totals (Fed) and US Corporate (ICE BofA) are the first row of every table.
   Additive: the desk's cards stay right below, as he arranged them. #fh in the address scrolls to the heat map. */
(function (root) {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var DOCS = { soma: 'data/soma-heat.json', bofa: 'data/bofa-heat.json' };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var SW = { w1: '1W', w4: '4W', w13: '13W', w26: '26W', w52: '52W', w156: '3Y', w260: '5Y', ytd: 'YTD' };
  var SPAN_P = { w1: 1, w4: 3, w13: 6, w26: 10, w52: 15, w156: 30, w260: 50, ytd: 12 };
  var BW = { d1: '1D', w1: '1W', m1: '1M', m3: '3M', m6: '6M', y1: '1Y', y3: '3Y', ytd: 'YTD' };
  var BSPAN = { d1: 8, w1: 20, m1: 40, m3: 70, m6: 100, y1: 150, y3: 250, ytd: 120 };
  var RW = { w1: '1W', m1: '1M', m3: '3M', m6: '6M', ytd: 'YTD', y1: '1Y', y3: '3Y a yr', y5: '5Y a yr' };
  var RSPAN = { w1: 1, m1: 2.5, m3: 4, m6: 6, ytd: 8, y1: 10, y3: 8, y5: 7 };

  function num(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function sg(v, nd, unit) { if (!num(v)) return '—'; if (unit === '%' && Math.abs(v) >= 1000) return v > 0 ? '>+999%' : '<-999%'; return (v > 0 ? '+' : '') + v.toFixed(nd == null ? 1 : nd) + (unit || ''); }
  function bn(v) { if (!num(v)) return '—'; var a = Math.abs(v); return (v < 0 ? '-' : '') + '$' + (a >= 1000 ? (a / 1000).toFixed(2) + 'T' : a >= 10 ? a.toFixed(0) + 'bn' : a.toFixed(1) + 'bn'); }
  function sbn(v) { if (!num(v)) return '—'; return (v > 0 ? '+' : v < 0 ? '' : '') + bn(v); }
  function heat(v, span) {
    if (!num(v)) return '#111318';
    if (root.JHDesign && root.JHDesign.heat) return root.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)), a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.12 + 0.88 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.12 + 0.88 * a).toFixed(3) + ')';
  }
  function cell(v, span) { var b = heat(v, span); var ink = (root.JHDesign && root.JHDesign.ink && /^#/.test(b)) ? root.JHDesign.ink(b) : '#f4f6f9'; return 'background:' + b + ';color:' + ink; }
  /* own-record rank 0..100 -> colour: hot (red) when high for spreads, cool when low */
  function rankCell(p, hiBad) { if (!num(p)) return 'background:#111318;color:#7d8696'; return cell(hiBad ? 50 - p : p - 50, 50); }

  /* ------------------------------------------------------------------ pure helpers (tested in node) */
  function grouped(doc) {
    // rows in the engine's order (totals / US Corporate first) with a group header before each group
    var out = [], seen = {};
    (doc.groups || []).forEach(function (g) {
      var rows = doc.rows.filter(function (r) { return r.g === g.k; });
      if (!rows.length) return;
      out.push({ head: g.n, k: g.k });
      rows.forEach(function (r) { out.push(r); seen[r.id || r.n] = 1; });
    });
    doc.rows.forEach(function (r) { if (!seen[r.id || r.n]) out.push(r); });
    return out;
  }
  function yoy(hist) {
    // [[YYYY-MM, v]] -> [[YYYY-MM, % change on 12 months earlier]]
    var at = {}; hist.forEach(function (h) { at[h[0]] = h[1]; });
    return hist.map(function (h) {
      var y = +h[0].slice(0, 4) - 1, p = at[y + h[0].slice(4)];
      return [h[0], num(h[1]) && num(p) && p > 0 ? Math.round((h[1] / p - 1) * 1000) / 10 : null];
    });
  }
  // values aligned to YYYY-MM months -> change from the same month a year earlier: 'pct' (only over a base above zero) or 'pts' (difference)
  function ago(months, vals, kind) {
    var at = {}; months.forEach(function (m, i) { at[m] = vals[i]; });
    return months.map(function (m, i) {
      var b = at[(+m.slice(0, 4) - 1) + m.slice(4)], v = vals[i];
      if (!num(v) || !num(b)) return null;
      if (kind === 'pct') return b > 0 ? 100 * (v - b) / b : null;
      return Math.round((v - b) * 100) / 100;
    });
  }
  function yearMatrix(doc, kind, mode) {
    // soma modes: lvl, pct, chg ($bn), acc (this year's % change minus last year's: the turn)
    // bofa modes: tr, oas, oas_chg, acc (this year's spread change minus last year's), ey
    var years = {};
    doc.rows.forEach(function (r) { Object.keys(r.years || {}).forEach(function (y) { if (y >= '1996') years[y] = 1; }); });
    years = Object.keys(years).sort();
    var rows = grouped(doc).map(function (r) {
      if (r.head) return r;
      var vals = years.map(function (y, i) {
        var v = (r.years || {})[y], p = (r.years || {})[String(+y - 1)];
        if (!v) return null;
        if (kind === 'soma') {
          if (mode === 'lvl') return v[0];
          if (mode === 'chg') return v[2];
          if (mode === 'acc') return p && num(v[1]) && num(p[1]) ? Math.round((v[1] - p[1]) * 10) / 10 : null;
          return v[1];
        }
        if (mode === 'acc') return p && num(v.oas_chg) && num(p.oas_chg) ? v.oas_chg - p.oas_chg : null;
        return v[mode];
      });
      return { n: r.s || r.n, id: r.id || (r.ids || {}).oas, vals: vals };
    });
    return { years: years, rows: rows };
  }
  function weekMatrix(doc) {
    var tot = doc.rows[0] || {};
    var dates = tot.wk_dates || [];
    return { dates: dates, rows: grouped(doc).map(function (r) { return r.head ? r : { n: r.s, id: r.id, vals: r.wk || [] }; }) };
  }
  function shareSeries(doc, ids) {
    // month-end share of the total for each id (the stack of the composition chart)
    var by = {}; doc.rows.forEach(function (r) { by[r.id] = r; });
    var months = {}, out = {};
    ids.forEach(function (id) { (by[id] && by[id].hist || []).forEach(function (h) { months[h[0]] = 1; }); });
    months = Object.keys(months).sort();
    ids.forEach(function (id) { var at = {}; (by[id] && by[id].hist || []).forEach(function (h) { at[h[0]] = h[1]; }); out[id] = months.map(function (m) { return num(at[m]) ? at[m] : 0; }); });
    var tot = months.map(function (m, i) { return ids.reduce(function (s, id) { return s + out[id][i]; }, 0); });
    ids.forEach(function (id) { out[id] = out[id].map(function (v, i) { return tot[i] ? 100 * v / tot[i] : null; }); });
    return { months: months, share: out };
  }

  /* ------------------------------------------------------------------ fetch */
  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }

  var CSS = '#fh{background:#000;color:#e8edf4;border:1px solid #1d2330;border-radius:12px;padding:14px 14px 18px;margin:0 0 18px;font:13px/1.45 Inter,system-ui,sans-serif;min-width:0}' +
    '#fh h2{font-size:15px;margin:18px 0 6px;color:#f4f6f9}#fh h2:first-child{margin-top:0}#fh .fh-mut{color:#8b95a7;font-size:12px}#fh .fh-read{margin:4px 0 10px;color:#cfd6e2}' +
    '#fh .fh-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:8px;margin:8px 0}' +
    '#fh .fh-tile{background:#0b0d12;border:1px solid #1d2330;border-radius:9px;padding:8px 10px;min-width:0}#fh .fh-tile span{display:block;color:#8b95a7;font-size:11px}#fh .fh-tile b{font-size:16px;display:block;overflow-wrap:anywhere}#fh .fh-tile small{color:#8b95a7}' +
    '#fh .fh-bar{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:6px 0}#fh .fh-chips{display:inline-flex;flex-wrap:wrap;gap:3px;background:#0b0d12;border:1px solid #1d2330;border-radius:8px;padding:2px}' +
    '#fh .fh-chips button{background:none;border:0;color:#aab3c2;font:inherit;font-size:12px;padding:4px 8px;border-radius:6px;cursor:pointer}#fh .fh-chips button.on{background:#1f6feb;color:#fff}' +
    '#fh .fh-wrap{overflow-x:auto;max-width:100%;-webkit-overflow-scrolling:touch;border:1px solid #1d2330;border-radius:9px}' +
    '#fh table{border-collapse:separate;border-spacing:0;font-size:12px;width:max-content;min-width:100%}#fh th,#fh td{padding:4px 7px;text-align:right;white-space:nowrap;border-bottom:1px solid #12151c}' +
    '#fh thead th{position:sticky;top:0;background:#0b0d12;color:#aab3c2;font-weight:600;cursor:pointer;z-index:1}#fh thead th.on{color:#fff;text-decoration:underline}' +
    '#fh .fh-l{text-align:left;position:sticky;left:0;background:#05070a;z-index:2;max-width:230px;overflow:hidden;text-overflow:ellipsis}#fh thead .fh-l{z-index:3}' +
    '#fh tr.fh-g th{text-align:left;background:#0e1420;color:#7fb2ff;font-weight:600;position:sticky;left:0}#fh tr.fh-top th.fh-l{color:#fff}#fh tr.fh-top td{font-weight:600}' +
    '#fh tbody tr[data-k]{cursor:pointer}#fh tbody tr[data-k]:hover th.fh-l{background:#121a28}#fh tr.fh-sel th.fh-l{box-shadow:inset 3px 0 #1f6feb}' +
    '#fh .fh-mini td{padding:2px 3px;min-width:22px;font-size:10px}#fh canvas{display:block;width:100%;background:#05070a;border:1px solid #1d2330;border-radius:9px}' +
    '#fh .fh-two{display:grid;grid-template-columns:1fr 1fr;gap:12px}#fh .fh-hover{min-height:18px;color:#cfd6e2;font-size:12px;margin:4px 0}' +
    '#fh .fh-key{display:flex;flex-wrap:wrap;gap:10px;font-size:11px;color:#aab3c2;margin:4px 0}#fh .fh-key i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px;vertical-align:-1px}' +
    '#fh .fh-foot{margin-top:14px;color:#6f7889;font-size:11px}' +
    '.heatmap-content.fh-has{width:100%!important;max-width:none!important}#macro-body.fh-has>:not(#fh){max-width:min(964px,calc(80vw - 36px));margin-left:auto;margin-right:auto}' +
    '@media (max-width:820px){#macro-body.fh-has>:not(#fh){max-width:none}#fh{padding:10px 8px 14px;border-radius:9px}#fh .fh-two{grid-template-columns:1fr}#fh .fh-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}#fh .fh-l{max-width:140px}}';

  /* ------------------------------------------------------------------ canvas chart: lines on the left axis, bars on the right */
  function chart(cv, months, lines, bars, opt) {
    opt = opt || {};
    var w = cv.parentNode.clientWidth || 600, h = opt.h || 240;
    var ctx = root.JHDesign && root.JHDesign.crisp ? root.JHDesign.crisp(cv, w, h) : (function () { cv.width = w; cv.height = h; return cv.getContext('2d'); })();
    ctx.clearRect(0, 0, w, h);
    var L = 46, R = bars ? 44 : 10, T = 10, B = 22, n = months.length;
    if (n < 2) return;
    function rng(arrs) { var lo = Infinity, hi = -Infinity; arrs.forEach(function (a) { a.forEach(function (v) { if (num(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); }); if (lo === Infinity) return [0, 1]; if (lo === hi) { lo -= 1; hi += 1; } var p = (hi - lo) * 0.06; return [lo - p, hi + p]; }
    var X = function (i) { return L + (w - L - R) * i / (n - 1); };
    var ly = rng(lines.map(function (l) { return l.v; }).concat(opt.zero ? [[0]] : [])), Y = function (v) { return T + (h - T - B) * (1 - (v - ly[0]) / (ly[1] - ly[0])); };
    ctx.font = '10px Inter,system-ui,sans-serif'; ctx.fillStyle = '#6f7889'; ctx.strokeStyle = '#151a23'; ctx.lineWidth = 1;
    for (var g = 0; g <= 4; g++) { var gv = ly[0] + (ly[1] - ly[0]) * g / 4, gy = Y(gv); ctx.beginPath(); ctx.moveTo(L, gy); ctx.lineTo(w - R, gy); ctx.stroke(); ctx.fillText(opt.fmt ? opt.fmt(gv) : gv.toFixed(0), 2, gy + 3); }
    var step = Math.max(1, Math.ceil(n / Math.max(2, Math.floor((w - L - R) / 60))));
    for (var i = 0; i < n; i += step) { if (months[i].slice(5) === '01' || step > 12) { ctx.fillText(months[i].slice(0, 4), X(i) - 12, h - 6); } }
    if (opt.bands) opt.bands.forEach(function (b) { var a = months.indexOf(b[0]), z = months.indexOf(b[1]); if (a < 0) a = 0; if (z < 0) z = n - 1; ctx.fillStyle = b[2]; ctx.fillRect(X(a), T, Math.max(1, X(z) - X(a)), h - T - B); });
    if (bars) {
      var by = rng([bars.v.concat([0])]), YB = function (v) { return T + (h - T - B) * (1 - (v - by[0]) / (by[1] - by[0])); }, bw = Math.max(1, (w - L - R) / n * 0.8);
      bars.v.forEach(function (v, k) { if (!num(v)) return; ctx.fillStyle = v >= 0 ? 'rgba(57,217,138,.45)' : 'rgba(255,92,108,.45)'; var y0 = YB(0), y1 = YB(v); ctx.fillRect(X(k) - bw / 2, Math.min(y0, y1), bw, Math.max(1, Math.abs(y1 - y0))); });
      ctx.fillStyle = '#6f7889'; [by[0], 0, by[1]].forEach(function (v) { ctx.fillText(sg(v, 0, bars.unit || '%'), w - R + 4, YB(v) + 3); });
    }
    if (opt.zero && ly[0] < 0 && ly[1] > 0) { ctx.save(); ctx.strokeStyle = 'rgba(170,179,194,.55)'; ctx.setLineDash && ctx.setLineDash([3, 3]); ctx.beginPath(); ctx.moveTo(L, Y(0)); ctx.lineTo(w - R, Y(0)); ctx.stroke(); ctx.restore(); }
    lines.forEach(function (l) {
      ctx.strokeStyle = l.c; ctx.lineWidth = l.wd || 1.6; ctx.beginPath(); var on = false;
      l.v.forEach(function (v, k) { if (!num(v)) { on = false; return; } if (!on) { ctx.moveTo(X(k), Y(v)); on = true; } else ctx.lineTo(X(k), Y(v)); });
      ctx.stroke();
    });
    cv._fh = { months: months, X: X, n: n, L: L, R: R, w: w };
  }
  function hover(cv, out, fmt) {
    cv.onmousemove = function (ev) {
      var m = cv._fh; if (!m) return; var r = cv.getBoundingClientRect(), x = ev.clientX - r.left;
      var i = Math.round((x - m.L) / ((m.w - m.L - m.R) / (m.n - 1))); i = Math.max(0, Math.min(m.n - 1, i));
      out.innerHTML = fmt(i);
    };
  }
  // one Level / change-on-a-year switch per chart (2026-12-17, Khalid: "Add percent change from a year ago to all charts
  // in my system including the visuals in the Fed securities held outright")
  function vbar(k, cur, list) { return '<div class="fh-chips fh-vw">' + list.map(function (o) { return '<button type="button" data-vw="' + k + ':' + o[0] + '"' + (o[0] === cur ? ' class="on"' : '') + ' title="' + esc(o[2] || '') + '">' + o[1] + '</button>'; }).join('') + '</div>'; }
  function monthName(m) { return MON[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4); }

  /* ------------------------------------------------------------------ the two views */
  function Soma(host, D) {
    var S = { unit: 'p', sort: null, dir: -1, ymode: 'pct', sel: 'WSHOSHO', v: { dc: 'lvl', mix: 'lvl', mat: 'lvl' } };
    var by = {}; D.rows.forEach(function (r) { by[r.id] = r; });
    var T = by.WSHOSHO || D.rows[0];
    var WIN = D.windows || ['w1', 'w4', 'w13', 'w26', 'w52', 'w156', 'w260', 'ytd'];
    host.innerHTML = '<h2>Fed holdings heat map: every security the Fed holds outright</h2><div class="fh-mut">Wednesday levels from the Fed\'s weekly balance sheet (H.4.1), as of ' + esc(D.as_of) + '. Totals first, then every type and every maturity bucket.</div>' +
      '<div class="fh-read">' + esc(D.read || '') + '</div><div class="fh-tiles" id="fh-tiles"></div>' +
      '<h2>Every line, every window</h2><div class="fh-bar" id="fh-gbar"></div><div class="fh-wrap" id="fh-grid"></div>' +
      '<h2 id="fh-dh"></h2><div class="fh-bar" id="fh-dvb"></div><div class="fh-hover" id="fh-dhv"></div><canvas id="fh-dc"></canvas><div class="fh-key" id="fh-dk"></div>' +
      '<h2>The last 26 weeks, week by week ($bn)</h2><div class="fh-wrap" id="fh-wk"></div>' +
      '<h2>Year by year since 1996</h2><div class="fh-bar" id="fh-ybar"></div><div class="fh-wrap" id="fh-yr"></div>' +
      '<div class="fh-two"><div><h2>What the Fed holds, share of the total</h2><div class="fh-bar" id="fh-mixb"></div><canvas id="fh-mix"></canvas><div class="fh-key" id="fh-mixk"></div></div><div><h2>Treasuries by time left to maturity, share</h2><div class="fh-bar" id="fh-matb"></div><canvas id="fh-mat"></canvas><div class="fh-key" id="fh-matk"></div></div></div>' +
      '<h2>Buying and shrinking, run by run</h2><div class="fh-wrap" id="fh-ep"></div>' +
      '<div class="fh-foot">' + esc(D.source || '') + '. Lines the Fed stopped printing are left out; a line\'s long record is joined only where the two agree. Rank = where the change stands among every change of that length in the line\'s own record (100 = biggest rise).</div>';
    var q = function (id) { return host.querySelector('#' + id); };
    function tiles() {
      var tsy = by.WSHOTSL || {}, mbs = by.WSHOMCB || {}, bills = by.WSHOBL || {};
      var t = [['Held outright', bn(T.lvl), null, 'record ' + bn(T.hi && T.hi.lvl) + ' (' + esc(T.hi && T.hi.date) + ')'],
        ['On a year', sbn(T.d.w52), T.d.w52, sg(T.p.w52, 1, '%')], ['13 weeks', sbn(T.d.w13), T.d.w13, sg(T.p.w13, 1, '%')], ['Last week', sbn(T.d.w1), T.d.w1, sg(T.p.w1, 2, '%')],
        ['Treasuries', bn(tsy.lvl), (tsy.d || {}).w52, sg((tsy.p || {}).w52, 1, '% on a year')], ['Mortgage-backed', bn(mbs.lvl), (mbs.d || {}).w52, sg((mbs.p || {}).w52, 1, '% on a year')],
        ['Bills share', num(bills.share) ? bills.share.toFixed(1) + '%' : '—', null, sbn((bills.d || {}).w52) + ' on a year'],
        ['The Fed is', esc(D.state || '—'), D.state === 'buying' ? 1 : D.state === 'shrinking' ? -1 : null, 'from the 13-week change of the total']];
      q('fh-tiles').innerHTML = t.map(function (x) { return '<div class="fh-tile"><span>' + x[0] + '</span><b style="color:' + (num(x[2]) && x[2] !== 0 ? (x[2] > 0 ? '#39d98a' : '#ff5c6c') : '#e8edf4') + '">' + x[1] + '</b><small>' + x[3] + '</small></div>'; }).join('');
    }
    function chipsHtml(name, list, cur) { return '<div class="fh-chips">' + list.map(function (k) { return '<button type="button" data-' + name + '="' + k[0] + '"' + (k[0] === cur ? ' class="on"' : '') + '>' + k[1] + '</button>'; }).join('') + '</div>'; }
    function grid() {
      q('fh-gbar').innerHTML = chipsHtml('unit', [['p', '% change'], ['d', '$ change'], ['k', 'Rank in own record']], S.unit) + '<span class="fh-mut">Click a column to sort within each group, a row to chart it.</span>';
      var rows = grouped(D);
      if (S.sort) {
        var out = [], cur = [];
        var flush = function () { cur.sort(function (a, b) { var f = S.unit === 'k' ? 'rank' : S.unit === 'd' ? 'd' : 'p', x = (a[f] || {})[S.sort], y = (b[f] || {})[S.sort]; if (!num(x)) return 1; if (!num(y)) return -1; return S.dir < 0 ? y - x : x - y; }); out = out.concat(cur); cur = []; };
        rows.forEach(function (r) { if (r.head) { flush(); out.push(r); } else cur.push(r); }); flush(); rows = out;
      }
      var cols = S.unit === 'k' ? ['w13', 'w52'] : WIN;
      var head = '<thead><tr><th class="fh-l">Line</th><th>Level</th><th>Share</th>' + cols.map(function (k) { return '<th data-sort="' + k + '"' + (S.sort === k ? ' class="on"' : '') + '>' + (SW[k] || k) + '</th>'; }).join('') + '<th>Off record high</th><th>Since</th></tr></thead>';
      var body = rows.map(function (r) {
        if (r.head) return '<tr class="fh-g"><th class="fh-l" colspan="' + (cols.length + 5) + '">' + esc(r.head) + '</th></tr>';
        var tds = cols.map(function (k) {
          if (S.unit === 'k') { var p = (r.rank || {})[k]; return '<td style="' + rankCell(p, false) + '">' + (num(p) ? p.toFixed(0) : '—') + '</td>'; }
          if (S.unit === 'd') { var dv = (r.d || {})[k], ref = num(r.lvl) && r.lvl ? 100 * dv / r.lvl : null; return '<td style="' + cell(ref, SPAN_P[k] || 10) + '">' + sbn(dv) + '</td>'; }
          var pv = (r.p || {})[k]; return '<td style="' + cell(pv, SPAN_P[k] || 10) + '">' + sg(pv, Math.abs(pv) >= 100 ? 0 : 1, '%') + '</td>';
        }).join('');
        return '<tr data-k="' + esc(r.id) + '" class="' + (r.id === 'WSHOSHO' ? 'fh-top ' : '') + (S.sel === r.id ? 'fh-sel' : '') + '"><th class="fh-l" title="' + esc(r.n) + '">' + esc(r.s) + (r.stale ? ' <small>stale</small>' : '') + '</th><td>' + bn(r.lvl) + '</td><td>' + (num(r.share) ? r.share.toFixed(1) + '%' : '—') + '</td>' + tds +
          '<td style="' + cell(r.hi && r.hi.off_pct, 40) + '">' + sg(r.hi && r.hi.off_pct, 1, '%') + '</td><td class="fh-mut">' + esc((r.start || '').slice(0, 4)) + '</td></tr>';
      }).join('');
      q('fh-grid').innerHTML = '<table>' + head + '<tbody>' + body + '</tbody></table>';
    }
    function weeks() {
      var W = weekMatrix(D), dates = W.dates;
      var head = '<thead><tr><th class="fh-l">Line</th>' + dates.map(function (d) { return '<th title="' + d + '">' + d.slice(5) + '</th>'; }).join('') + '</tr></thead>';
      var body = W.rows.map(function (r) {
        if (r.head) return '<tr class="fh-g"><th class="fh-l" colspan="' + (dates.length + 1) + '">' + esc(r.head) + '</th></tr>';
        var lvl = (by[r.id] || {}).lvl || 1, pad = dates.length - r.vals.length;
        return '<tr data-k="' + esc(r.id) + '"' + (r.id === 'WSHOSHO' ? ' class="fh-top"' : '') + '><th class="fh-l">' + esc(r.n) + '</th>' + new Array(pad + 1).join('<td></td>') +
          r.vals.map(function (v) { return '<td style="' + cell(num(v) ? 100 * v / lvl : null, 1.5) + '" title="' + sbn(v) + '">' + (num(v) ? (Math.abs(v) >= 10 ? v.toFixed(0) : v.toFixed(1)) : '—') + '</td>'; }).join('') + '</tr>';
      }).join('');
      q('fh-wk').innerHTML = '<table class="fh-mini">' + head + '<tbody>' + body + '</tbody></table>';
    }
    function years() {
      var modes = [['pct', '% change on a year'], ['chg', '$ change'], ['acc', 'Change on a year: turns'], ['lvl', 'Year-end level']];
      q('fh-ybar').innerHTML = chipsHtml('ym', modes, S.ymode) + '<span class="fh-mut">' + (S.ymode === 'acc' ? 'This year\'s % change minus last year\'s: green when buying sped up or shrinking slowed, red when it turned the other way.' : 'Year-end on year-end, December to December; the current year is to date.') + '</span>';
      var M = yearMatrix(D, 'soma', S.ymode);
      var head = '<thead><tr><th class="fh-l">Line</th>' + M.years.map(function (y) { return '<th>' + y + '</th>'; }).join('') + '</tr></thead>';
      var body = M.rows.map(function (r) {
        if (r.head) return '<tr class="fh-g"><th class="fh-l" colspan="' + (M.years.length + 1) + '">' + esc(r.head) + '</th></tr>';
        return '<tr data-k="' + esc(r.id) + '"' + (r.id === 'WSHOSHO' ? ' class="fh-top"' : '') + '><th class="fh-l">' + esc(r.n) + '</th>' + r.vals.map(function (v) {
          if (S.ymode === 'lvl') return '<td>' + (num(v) ? bn(v) : '') + '</td>';
          if (S.ymode === 'chg') { var l = (by[r.id] || {}).lvl || 1; return '<td style="' + cell(num(v) ? 100 * v / l : null, 20) + '">' + (num(v) ? sbn(v) : '') + '</td>'; }
          return '<td style="' + cell(v, S.ymode === 'acc' ? 30 : 25) + '">' + (num(v) ? sg(v, Math.abs(v) >= 100 ? 0 : 1, '%') : '') + '</td>';
        }).join('') + '</tr>';
      }).join('');
      q('fh-yr').innerHTML = '<table class="fh-mini">' + head + '<tbody>' + body + '</tbody></table>';
    }
    function bands() {
      return (D.episodes || []).filter(function (e) { return e.state !== 'steady'; }).map(function (e) { return [e.start.slice(0, 7), e.end.slice(0, 7), e.state === 'buying' ? 'rgba(79,163,255,.10)' : 'rgba(255,92,108,.10)']; });
    }
    function detail() {
      var r = by[S.sel] || T, h = r.hist || [], months = h.map(function (x) { return x[0]; }), lv = h.map(function (x) { return x[1]; }), yy = yoy(h).map(function (x) { return x[1]; });
      var yv = S.v.dc === 'yoy';
      q('fh-dh').textContent = r.n + (yv ? ': percent change from a year ago, since ' : ': level since ') + (months[0] ? monthName(months[0]) : '—') + (yv ? '' : ', with its change on a year');
      q('fh-dvb').innerHTML = vbar('dc', S.v.dc, [['lvl', 'Level', 'Level with its change on a year as bars'], ['yoy', 'YoY %', 'Percent change from the same month a year earlier']]);
      q('fh-dk').innerHTML = (yv ? '<span><i style="background:#39d98a"></i>Percent change from a year ago</span>' : '<span><i style="background:#4fa3ff"></i>Level, month-ends</span><span><i style="background:rgba(57,217,138,.6)"></i>Change on a year (right axis)</span>') + '<span><i style="background:rgba(79,163,255,.12)"></i>Fed buying</span><span><i style="background:rgba(255,92,108,.12)"></i>Fed shrinking</span>';
      if (yv) chart(q('fh-dc'), months, [{ v: yy, c: '#39d98a', wd: 2 }], null, { h: 250, zero: true, fmt: function (v) { return sg(v, 0, '%'); }, bands: bands() });
      else chart(q('fh-dc'), months, [{ v: lv, c: '#4fa3ff', wd: 2 }], { v: yy, unit: '%' }, { h: 250, fmt: function (v) { return bn(v); }, bands: bands() });
      var out = q('fh-dhv'); out.textContent = r.s + ' ' + bn(r.lvl) + ' on ' + r.date + ', ' + sg(r.p.w52, 1, '%') + ' on a year. Move over the chart for any month.';
      hover(q('fh-dc'), out, function (i) { return monthName(months[i]) + ': <b>' + bn(lv[i]) + '</b>, ' + sg(yy[i], 1, '%') + ' on a year'; });
    }
    function stack(id, keyId, parts, colors) {
      var ss = shareSeries(D, parts.map(function (p) { return p[0]; })), cv = q(id), m = ss.months;
      if (m.length < 2) { cv.style.display = 'none'; return; }
      var vk = id.slice(3), bar = q(id + 'b');
      if (bar) bar.innerHTML = vbar(vk, S.v[vk], [['lvl', 'Share', 'Share of the total, stacked'], ['yoy', 'YoY chg, pts', 'Change in each share from the same month a year earlier, in percentage points (a share is already a percent)']]);
      if (S.v[vk] === 'yoy') {
        var ch = {}; parts.forEach(function (p) { ch[p[0]] = ago(m, ss.share[p[0]], 'pts'); });
        chart(cv, m, parts.map(function (p, j) { return { v: ch[p[0]], c: colors[j], wd: 1.6 }; }), null, { h: 200, zero: true, fmt: function (v) { return sg(v, 0, ''); } });
        q(keyId).innerHTML = parts.map(function (p, j) { var v = ch[p[0]][m.length - 1]; return '<span><i style="background:' + colors[j] + '"></i>' + esc(p[1]) + ' ' + sg(v, 1, ' pts') + '</span>'; }).join('') + '<span class="fh-mut">on a year, percentage points of the total</span>';
        return;
      }
      var w = cv.parentNode.clientWidth || 400, h = 200, ctx = root.JHDesign && root.JHDesign.crisp ? root.JHDesign.crisp(cv, w, h) : (cv.width = w, cv.height = h, cv.getContext('2d'));
      var L = 30, R = 6, Tt = 6, B = 18, n = m.length, X = function (i) { return L + (w - L - R) * i / (n - 1); }, Y = function (v) { return Tt + (h - Tt - B) * (1 - v / 100); };
      var base = m.map(function () { return 0; });
      parts.forEach(function (p, j) {
        var top = base.map(function (b, i) { return b + (ss.share[p[0]][i] || 0); });
        ctx.beginPath(); ctx.moveTo(X(0), Y(base[0]));
        for (var i = 0; i < n; i++) ctx.lineTo(X(i), Y(top[i]));
        for (var k = n - 1; k >= 0; k--) ctx.lineTo(X(k), Y(base[k]));
        ctx.closePath(); ctx.fillStyle = colors[j]; ctx.fill(); base = top;
      });
      ctx.fillStyle = '#6f7889'; ctx.font = '10px Inter,system-ui,sans-serif';
      [0, 50, 100].forEach(function (v) { ctx.fillText(v + '%', 2, Y(v) + 3); });
      var step = Math.max(1, Math.ceil(n / 6)); for (var t = 0; t < n; t += step) ctx.fillText(m[t].slice(0, 4), X(t) - 10, h - 4);
      var last = n - 1;
      q(keyId).innerHTML = parts.map(function (p, j) { var v = ss.share[p[0]][last]; return '<span><i style="background:' + colors[j] + '"></i>' + esc(p[1]) + ' ' + (num(v) ? v.toFixed(1) + '%' : '—') + '</span>'; }).join('');
    }
    function eps() {
      var E = (D.episodes || []).slice().reverse();
      q('fh-ep').innerHTML = '<table><thead><tr><th class="fh-l">Run</th><th>From</th><th>To</th><th>Weeks</th><th>Start</th><th>End</th><th>Change</th><th>%</th></tr></thead><tbody>' +
        E.map(function (e) { var c = e.state === 'buying' ? '#4fa3ff' : e.state === 'shrinking' ? '#ff5c6c' : '#8b95a7'; return '<tr><th class="fh-l" style="color:' + c + '">' + esc(e.state) + '</th><td>' + esc(e.start) + '</td><td>' + esc(e.end) + '</td><td>' + e.weeks + '</td><td>' + bn(e.from_bn) + '</td><td>' + bn(e.to_bn) + '</td><td style="' + cell(e.chg_pct, 40) + '">' + sbn(e.chg_bn) + '</td><td>' + sg(e.chg_pct, 1, '%') + '</td></tr>'; }).join('') + '</tbody></table>';
    }
    function all() { tiles(); grid(); detail(); weeks(); years(); eps();
      stack('fh-mix', 'fh-mixk', (D.parts || []).map(function (p) { return [p.id, p.n]; }), ['#4fa3ff', '#2d6cdf', '#a77bff', '#6b4bd1', '#39d98a', '#ffc247']);
      stack('fh-mat', 'fh-matk', [['TREAS15', 'Under 15 days'], ['TREAS1590', '16-90 days'], ['TREAS911Y', '91 days-1 yr'], ['TREAS1T5', '1-5 yrs'], ['TREAS5T10', '5-10 yrs'], ['TREAS10Y', 'Over 10 yrs']], ['#ffe08a', '#ffc247', '#ff9f43', '#4fa3ff', '#2d6cdf', '#a77bff']);
    }
    host.addEventListener('click', function (ev) {
      var b = ev.target.closest('button[data-unit]'); if (b) { S.unit = b.getAttribute('data-unit'); grid(); return; }
      b = ev.target.closest('button[data-vw]'); if (b) { var kv = b.getAttribute('data-vw').split(':'); S.v[kv[0]] = kv[1]; if (kv[0] === 'dc') detail(); else all(); return; }
      b = ev.target.closest('button[data-ym]'); if (b) { S.ymode = b.getAttribute('data-ym'); years(); return; }
      var th = ev.target.closest('th[data-sort]'); if (th) { var k = th.getAttribute('data-sort'); S.dir = S.sort === k ? -S.dir : -1; S.sort = k; grid(); return; }
      var tr = ev.target.closest('tr[data-k]'); if (tr && by[tr.getAttribute('data-k')]) { S.sel = tr.getAttribute('data-k'); grid(); detail(); if (tr.closest('#fh-grid') === null) q('fh-dh').scrollIntoView({ block: 'nearest' }); }
    });
    all();
    return { redraw: function () { all(); }, rows: D.rows.length };
  }

  function Bofa(host, D) {
    var S = { m: 'oas', sort: null, dir: -1, ymode: 'tr', sel: 'BAMLC0A0CM', pair: 'hy_ig', v: { dc: 'lvl', st: 'rank', pc: 'lvl' } };
    var by = {}; D.rows.forEach(function (r) { r.id = r.ids.oas; by[r.id] = r; });
    var IG = by.BAMLC0A0CM || D.rows[0], HY = by.BAMLH0A0HYM2 || {}, CCC = by.BAMLH0A3HYC || {};
    var pairs = D.pairs || [];
    host.innerHTML = '<h2>ICE BofA heat map: credit spreads, yields and returns, every index</h2><div class="fh-mut">Daily closes, as of ' + esc(D.as_of) + '. US Corporate first, then by rating, maturity, emerging markets by rating, region and issuer.</div>' +
      '<div class="fh-read">' + esc(D.read || '') + '</div><div class="fh-tiles" id="fh-tiles"></div>' +
      '<h2>Every index, every window</h2><div class="fh-bar" id="fh-gbar"></div><div class="fh-wrap" id="fh-grid"></div>' +
      '<h2 id="fh-dh"></h2><div class="fh-bar" id="fh-dvb"></div><div class="fh-hover" id="fh-dhv"></div><canvas id="fh-dc"></canvas><div class="fh-key" id="fh-dk"></div>' +
      '<h2 id="fh-sh"></h2><div class="fh-bar" id="fh-svb"></div><div class="fh-mut" id="fh-sm"></div><div class="fh-hover" id="fh-shv"></div><div class="fh-wrap"><canvas id="fh-stress"></canvas></div>' +
      '<h2>Year by year</h2><div class="fh-bar" id="fh-ybar"></div><div class="fh-wrap" id="fh-yr"></div>' +
      '<h2>Spread gaps between ratings and markets</h2><div class="fh-wrap" id="fh-pairs"></div><div class="fh-bar" id="fh-pvb"></div><div class="fh-hover" id="fh-phv"></div><canvas id="fh-pc"></canvas>' +
      '<div class="fh-foot">' + esc(D.source || '') + '. Spreads are option-adjusted, in basis points. Rank = where today\'s spread stands in its own record (100 = widest). States: stress 90+, wide 75+, tight 25 or less, very tight 10 or less; widening or tightening when it moved 15 bp or more in a month.</div>';
    var q = function (id) { return host.querySelector('#' + id); };
    function chipsHtml(name, list, cur) { return '<div class="fh-chips">' + list.map(function (k) { return '<button type="button" data-' + name + '="' + k[0] + '"' + (k[0] === cur ? ' class="on"' : '') + '>' + k[1] + '</button>'; }).join('') + '</div>'; }
    function tiles() {
      var hyig = pairs.filter(function (p) { return p.k === 'hy_ig'; })[0];
      var t = [['US Corporate spread', IG.oas ? IG.oas.lvl + ' bp' : '—', IG.oas ? -IG.oas.chg.m1 : null, (IG.oas ? sg(IG.oas.chg.m1, 0, ' bp') + ' month · ' : '') + 'rank ' + (IG.rec ? IG.rec.pct_all : '—')],
        ['High yield spread', HY.oas ? HY.oas.lvl + ' bp' : '—', HY.oas ? -HY.oas.chg.m1 : null, (HY.oas ? sg(HY.oas.chg.m1, 0, ' bp') + ' month · ' : '') + 'rank ' + (HY.rec ? HY.rec.pct_all : '—')],
        ['CCC & lower spread', CCC.oas ? CCC.oas.lvl + ' bp' : '—', CCC.oas ? -CCC.oas.chg.m1 : null, CCC.oas ? sg(CCC.oas.chg.m1, 0, ' bp') + ' month' : ''],
        ['High yield over IG', hyig ? hyig.gap.lvl + ' bp' : '—', hyig ? -hyig.gap.chg.m1 : null, hyig ? sg(hyig.gap.chg.m1, 0, ' bp') + ' month' : ''],
        ['US Corporate yield', IG.ey ? IG.ey.lvl.toFixed(2) + '%' : '—', null, IG.ey ? sg(IG.ey.chg.y1, 0, ' bp') + ' on a year' : ''],
        ['US Corporate return', IG.tr ? sg(IG.tr.r.ytd, 1, '%') : '—', IG.tr ? IG.tr.r.ytd : null, 'this year · ' + (IG.tr ? sg(IG.tr.r.y1, 1, '%') + ' 1Y' : '')],
        ['High yield return', HY.tr ? sg(HY.tr.r.ytd, 1, '%') : '—', HY.tr ? HY.tr.r.ytd : null, 'this year · ' + (HY.tr ? sg(HY.tr.r.y1, 1, '%') + ' 1Y' : '')],
        ['Wide vs tight', (D.breadth || {}).wide + ' wide · ' + (D.breadth || {}).tight + ' tight', null, 'of ' + (D.breadth || {}).n + ' indexes, by own record']];
      q('fh-tiles').innerHTML = t.map(function (x) { return '<div class="fh-tile"><span>' + x[0] + '</span><b style="color:' + (num(x[2]) && x[2] !== 0 ? (x[2] > 0 ? '#39d98a' : '#ff5c6c') : '#e8edf4') + '">' + x[1] + '</b><small>' + x[3] + '</small></div>'; }).join('');
    }
    function val(r, k) { if (S.m === 'tr') return ((r.tr || {}).r || {})[k]; var b = r[S.m]; return b ? (k === 'lvl' ? b.lvl : b.chg[k]) : null; }
    function grid() {
      q('fh-gbar').innerHTML = chipsHtml('m', [['oas', 'Spreads'], ['ey', 'Effective yields'], ['ytw', 'Yields to worst'], ['tr', 'Total returns']], S.m) + '<span class="fh-mut">' + (S.m === 'tr' ? 'Green = gained.' : 'Changes in bp; green = spreads or yields fell (prices up), red = rose.') + ' Click a column to sort, a row to chart it.</span>';
      var cols = S.m === 'tr' ? ['w1', 'm1', 'm3', 'm6', 'ytd', 'y1', 'y3', 'y5'] : ['d1', 'w1', 'm1', 'm3', 'm6', 'ytd', 'y1', 'y3'];
      var rows = grouped(D);
      if (S.sort) {
        var out = [], cur = [];
        var flush = function () { cur.sort(function (a, b) { var x = S.sort === 'rank' ? (a.rec || {}).pct_all : val(a, S.sort), y = S.sort === 'rank' ? (b.rec || {}).pct_all : val(b, S.sort); if (!num(x)) return 1; if (!num(y)) return -1; return S.dir < 0 ? y - x : x - y; }); out = out.concat(cur); cur = []; };
        rows.forEach(function (r) { if (r.head) { flush(); out.push(r); } else cur.push(r); }); flush(); rows = out;
      }
      var lab = S.m === 'tr' ? RW : BW;
      var head = '<thead><tr><th class="fh-l">Index</th><th' + (S.m === 'tr' ? '>From high' : ' data-sort="lvl"' + (S.sort === 'lvl' ? ' class="on"' : '') + '>' + (S.m === 'oas' ? 'Spread' : 'Yield')) + '</th>' + cols.map(function (k) { return '<th data-sort="' + k + '"' + (S.sort === k ? ' class="on"' : '') + '>' + lab[k] + '</th>'; }).join('') +
        '<th data-sort="rank"' + (S.sort === 'rank' ? ' class="on"' : '') + '>Rank, all</th><th>Rank, 5Y</th><th>State</th><th>Since</th></tr></thead>';
      var body = rows.map(function (r) {
        if (r.head) return '<tr class="fh-g"><th class="fh-l" colspan="' + (cols.length + 6) + '">' + esc(r.head) + '</th></tr>';
        var first = S.m === 'tr' ? '<td style="' + cell((r.tr || {}).dd, 25) + '">' + sg((r.tr || {}).dd, 1, '%') + '</td>' : '<td>' + (S.m === 'oas' ? (num(val(r, 'lvl')) ? val(r, 'lvl') : '—') : (num(val(r, 'lvl')) ? val(r, 'lvl').toFixed(2) + '%' : '—')) + '</td>';
        var tds = cols.map(function (k) { var v = val(r, k); return S.m === 'tr' ? '<td style="' + cell(v, RSPAN[k]) + '">' + sg(v, 1, '%') + '</td>' : '<td style="' + cell(num(v) ? -v : null, BSPAN[k]) + '">' + sg(v, 0) + '</td>'; }).join('');
        var rc = r.rec || {};
        return '<tr data-k="' + esc(r.id) + '" class="' + (r.id === 'BAMLC0A0CM' ? 'fh-top ' : '') + (S.sel === r.id ? 'fh-sel' : '') + '"><th class="fh-l" title="' + esc(r.n) + '">' + esc(r.n) + (r.stale ? ' <small>stale</small>' : '') + '</th>' + first + tds +
          '<td style="' + rankCell(rc.pct_all, true) + '">' + (num(rc.pct_all) ? rc.pct_all.toFixed(0) : '—') + '</td><td style="' + rankCell(rc.pct_5y, true) + '">' + (num(rc.pct_5y) ? rc.pct_5y.toFixed(0) : '—') + '</td><td class="fh-mut">' + esc(r.state || '') + '</td><td class="fh-mut">' + esc((rc.start || '').slice(0, 4)) + '</td></tr>';
      }).join('');
      q('fh-grid').innerHTML = '<table>' + head + '<tbody>' + body + '</tbody></table>';
    }
    function detail() {
      var r = by[S.sel] || IG, h = r.hist || {}, months = (h.oas || []).map(function (x) { return x[0]; });
      var eyAt = {}; (h.ey || []).forEach(function (x) { eyAt[x[0]] = x[1]; });
      var oas = (h.oas || []).map(function (x) { return x[1]; }), ey = months.map(function (m) { return num(eyAt[m]) ? eyAt[m] * 100 : null; });
      var tAt = {}; yoy(h.tr || []).forEach(function (x) { tAt[x[0]] = x[1]; }); var ty = months.map(function (m) { return tAt[m]; });
      var yv = S.v.dc, oy = ago(months, oas, yv === 'pct' ? 'pct' : 'pts'), eyy = ago(months, ey, yv === 'pct' ? 'pct' : 'pts');
      q('fh-dvb').innerHTML = vbar('dc', yv, [['lvl', 'Level', 'Spread and yield, with total return on a year as bars'], ['bp', 'YoY chg, bp', 'Change in spread and yield from the same month a year earlier, in basis points'], ['pct', 'YoY %', 'Percent change in spread and yield from the same month a year earlier']]);
      q('fh-dh').textContent = r.n + (yv === 'lvl' ? ': spread and yield since ' : yv === 'bp' ? ': change from a year ago in basis points, since ' : ': percent change from a year ago, since ') + (months[0] ? monthName(months[0]) : '—') + ', with its return on a year';
      var u = yv === 'pct' ? '%' : ' bp', w = yv === 'lvl' ? '' : ' change on a year';
      q('fh-dk').innerHTML = '<span><i style="background:#ff9f43"></i>Spread' + (yv === 'lvl' ? ', bp' : w + (yv === 'pct' ? ', %' : ', bp')) + ' (left)</span><span><i style="background:#4fa3ff"></i>' + (yv === 'lvl' ? 'Effective yield ×100' : 'Effective yield' + w + (yv === 'pct' ? ', %' : ', bp')) + ' (left)</span><span><i style="background:rgba(57,217,138,.6)"></i>Total return on a year (right)</span>';
      if (yv === 'lvl') chart(q('fh-dc'), months, [{ v: oas, c: '#ff9f43', wd: 2 }, { v: ey, c: '#4fa3ff', wd: 1.4 }], { v: ty, unit: '%' }, { h: 250 });
      else chart(q('fh-dc'), months, [{ v: oy, c: '#ff9f43', wd: 2 }, { v: eyy, c: '#4fa3ff', wd: 1.4 }], { v: ty, unit: '%' }, { h: 250, zero: true, fmt: function (v) { return sg(v, 0, yv === 'pct' ? '%' : ''); } });
      var out = q('fh-dhv'); out.textContent = r.n + ': ' + (r.oas ? r.oas.lvl + ' bp spread, rank ' + (r.rec || {}).pct_all + ' of 100 in its record' : '') + (r.ey ? ', yield ' + r.ey.lvl.toFixed(2) + '%' : '') + '. Move over the chart for any month.';
      hover(q('fh-dc'), out, function (i) { return monthName(months[i]) + ': spread <b>' + (num(oas[i]) ? oas[i] + ' bp' : '—') + '</b>' + (yv === 'lvl' ? '' : ' (' + sg(oy[i], yv === 'pct' ? 1 : 0, u) + ' on a year)') + ', yield ' + (num(ey[i]) ? (ey[i] / 100).toFixed(2) + '%' : '—') + (yv === 'lvl' ? '' : ' (' + sg(eyy[i], yv === 'pct' ? 1 : 0, u) + ')') + ', return on a year ' + sg(ty[i], 1, '%'); });
    }
    function stress() {
      var rows = grouped(D).filter(function (r) { return !r.head && r.hist && (r.hist.rank || []).length; });
      var months = {}; rows.forEach(function (r) { r.hist.rank.forEach(function (x) { months[x[0]] = 1; }); }); months = Object.keys(months).sort();
      var cv = q('fh-stress'); if (!months.length) { cv.style.display = 'none'; return; }
      var sv = S.v.st === 'yoy', chg = {};
      q('fh-sh').textContent = sv ? 'Spread change map: each month\'s spread against the same month a year earlier' : 'Stress map: each month\'s spread against its own record up to then';
      q('fh-svb').innerHTML = vbar('st', S.v.st, [['rank', 'Rank in record', 'Where each month stood in its own record up to then'], ['yoy', 'YoY %', 'Percent change in the spread from the same month a year earlier']]);
      q('fh-sm').textContent = sv ? 'Red = spread wider than a year before, green = tighter, full colour at 50% or more. Move over it for the month.' : '0 = tightest it had ever been, 100 = widest. Red is stress. Move over it for the month.';
      if (sv) rows.forEach(function (r) { var ms = (r.hist.oas || []).map(function (x) { return x[0]; }), ch = ago(ms, (r.hist.oas || []).map(function (x) { return x[1]; }), 'pct'), o = {}; ms.forEach(function (m, i) { o[m] = ch[i]; }); chg[r.id] = o; });
      var LW = 170, cw = Math.max(2, Math.min(6, Math.floor(((host.clientWidth || 900) - LW - 20) / months.length))), rh = 13, w = LW + months.length * cw + 4, h = rows.length * rh + 18;
      var ctx = root.JHDesign && root.JHDesign.crisp ? root.JHDesign.crisp(cv, w, h) : (cv.width = w, cv.height = h, cv.getContext('2d'));
      cv.style.width = w + 'px'; cv.style.minWidth = w + 'px';
      ctx.fillStyle = '#05070a'; ctx.fillRect(0, 0, w, h); ctx.font = '10px Inter,system-ui,sans-serif';
      var idx = {}; months.forEach(function (m, i) { idx[m] = i; });
      rows.forEach(function (r, j) {
        ctx.fillStyle = r.id === 'BAMLC0A0CM' ? '#fff' : '#aab3c2'; ctx.fillText(r.n.length > 30 ? r.n.slice(0, 29) + '…' : r.n, 3, j * rh + 10);
        if (sv) { Object.keys(chg[r.id]).forEach(function (m) { var v = chg[r.id][m]; if (!num(v) || idx[m] === undefined) return; ctx.fillStyle = heat(-v, 50); ctx.fillRect(LW + idx[m] * cw, j * rh + 1, cw, rh - 2); }); return; }
        r.hist.rank.forEach(function (x) { if (!num(x[1])) return; ctx.fillStyle = heat(50 - x[1], 50); ctx.fillRect(LW + idx[x[0]] * cw, j * rh + 1, cw, rh - 2); });
      });
      ctx.fillStyle = '#6f7889'; months.forEach(function (m, i) { if (m.slice(5) === '01' && +m.slice(0, 4) % (cw >= 4 ? 2 : 4) === 0) ctx.fillText(m.slice(0, 4), LW + i * cw, h - 4); });
      cv.onmousemove = function (ev) {
        var b = cv.getBoundingClientRect(), x = ev.clientX - b.left, y = ev.clientY - b.top, i = Math.floor((x - LW) / cw), j = Math.floor(y / rh);
        if (i < 0 || i >= months.length || j < 0 || j >= rows.length) return;
        var rr = rows[j], rk = null, sp = null; rr.hist.rank.forEach(function (z) { if (z[0] === months[i]) rk = z[1]; }); rr.hist.oas.forEach(function (z) { if (z[0] === months[i]) sp = z[1]; });
        q('fh-shv').innerHTML = esc(rr.n) + ', ' + monthName(months[i]) + ': spread <b>' + (num(sp) ? sp + ' bp' : '—') + '</b>, rank ' + (num(rk) ? rk.toFixed(0) : '—') + ' of 100' + (sv ? ', ' + sg((chg[rr.id] || {})[months[i]], 1, '%') + ' on a year' : '');
      };
    }
    function years() {
      var modes = [['tr', 'Total return'], ['oas_chg', 'Spread change, bp'], ['acc', 'Change on a year: turns'], ['oas', 'Year-end spread'], ['ey', 'Year-end yield']];
      q('fh-ybar').innerHTML = chipsHtml('ym', modes, S.ymode) + '<span class="fh-mut">' + (S.ymode === 'acc' ? 'This year\'s spread change minus last year\'s: red when widening sped up or tightening stopped, green the other way.' : 'December to December; the current year is to date.') + '</span>';
      var M = yearMatrix(D, 'bofa', S.ymode);
      var head = '<thead><tr><th class="fh-l">Index</th>' + M.years.map(function (y) { return '<th>' + y + '</th>'; }).join('') + '</tr></thead>';
      var body = M.rows.map(function (r) {
        if (r.head) return '<tr class="fh-g"><th class="fh-l" colspan="' + (M.years.length + 1) + '">' + esc(r.head) + '</th></tr>';
        var rr = by[r.id] || {}, med = (rr.rec || {}).median;
        return '<tr data-k="' + esc(r.id) + '"' + (r.id === 'BAMLC0A0CM' ? ' class="fh-top"' : '') + '><th class="fh-l">' + esc(r.n) + '</th>' + r.vals.map(function (v) {
          if (!num(v)) return '<td></td>';
          if (S.ymode === 'tr') return '<td style="' + cell(v, 15) + '">' + sg(v, 1, '%') + '</td>';
          if (S.ymode === 'oas') return '<td style="' + cell(num(med) && med ? -100 * (v / med - 1) : null, 80) + '">' + v + '</td>';
          if (S.ymode === 'ey') return '<td>' + v.toFixed(2) + '</td>';
          return '<td style="' + cell(-v, S.ymode === 'acc' ? 250 : 150) + '">' + sg(v, 0) + '</td>';
        }).join('') + '</tr>';
      }).join('');
      q('fh-yr').innerHTML = '<table class="fh-mini">' + head + '<tbody>' + body + '</tbody></table>';
    }
    function pairsView() {
      if (!pairs.length) { q('fh-pairs').innerHTML = '<p class="fh-mut" style="padding:8px">No gaps yet.</p>'; return; }
      q('fh-pairs').innerHTML = '<table><thead><tr><th class="fh-l">Gap</th><th>Now, bp</th><th>1M</th><th>3M</th><th>1Y</th><th>3Y</th><th>Rank, all</th><th>Rank, 5Y</th><th>Widest</th><th>Tightest</th></tr></thead><tbody>' +
        pairs.map(function (p) { var g = p.gap || {}, c = g.chg || {}, rc = p.rec || {}; return '<tr data-p="' + p.k + '"' + (S.pair === p.k ? ' class="fh-sel"' : '') + ' style="cursor:pointer"><th class="fh-l">' + esc(p.n) + '</th><td>' + g.lvl + '</td>' +
          ['m1', 'm3', 'y1', 'y3'].map(function (k) { return '<td style="' + cell(num(c[k]) ? -c[k] : null, BSPAN[k]) + '">' + sg(c[k], 0) + '</td>'; }).join('') +
          '<td style="' + rankCell(rc.pct_all, true) + '">' + (num(rc.pct_all) ? rc.pct_all.toFixed(0) : '—') + '</td><td style="' + rankCell(rc.pct_5y, true) + '">' + (num(rc.pct_5y) ? rc.pct_5y.toFixed(0) : '—') + '</td><td class="fh-mut">' + (rc.hi ? rc.hi[1] + ' (' + rc.hi[0].slice(0, 7) + ')' : '') + '</td><td class="fh-mut">' + (rc.lo ? rc.lo[1] + ' (' + rc.lo[0].slice(0, 7) + ')' : '') + '</td></tr>'; }).join('') + '</tbody></table>';
      var p = pairs.filter(function (x) { return x.k === S.pair; })[0] || pairs[0], months = p.hist.map(function (x) { return x[0]; }), v = p.hist.map(function (x) { return x[1]; });
      var pv = S.v.pc, pch = ago(months, v, pv === 'pct' ? 'pct' : 'pts');
      q('fh-pvb').innerHTML = vbar('pc', pv, [['lvl', 'Level, bp', 'The gap in basis points'], ['bp', 'YoY chg, bp', 'Change in the gap from the same month a year earlier, in basis points'], ['pct', 'YoY %', 'Percent change in the gap from the same month a year earlier (only while the gap is above zero)']]);
      if (pv === 'lvl') chart(q('fh-pc'), months, [{ v: v, c: '#ffc247', wd: 1.8 }], null, { h: 200 });
      else chart(q('fh-pc'), months, [{ v: pch, c: '#ffc247', wd: 1.8 }], null, { h: 200, zero: true, fmt: function (x) { return sg(x, 0, pv === 'pct' ? '%' : ''); } });
      var out = q('fh-phv'); out.textContent = p.n + (pv === 'lvl' ? ', month-ends' : pv === 'bp' ? ', change from a year ago in bp' : ', percent change from a year ago') + '. Click a gap to chart it.';
      hover(q('fh-pc'), out, function (i) { return esc(p.n) + ', ' + monthName(months[i]) + ': <b>' + (num(v[i]) ? v[i] + ' bp' : '—') + '</b>' + (pv === 'lvl' ? '' : ', ' + sg(pch[i], pv === 'pct' ? 1 : 0, pv === 'pct' ? '%' : ' bp') + ' on a year'); });
    }
    host.addEventListener('click', function (ev) {
      var b = ev.target.closest('button[data-m]'); if (b) { S.m = b.getAttribute('data-m'); S.sort = null; grid(); return; }
      b = ev.target.closest('button[data-vw]'); if (b) { var kv = b.getAttribute('data-vw').split(':'); S.v[kv[0]] = kv[1]; if (kv[0] === 'dc') detail(); else if (kv[0] === 'st') stress(); else pairsView(); return; }
      b = ev.target.closest('button[data-ym]'); if (b) { S.ymode = b.getAttribute('data-ym'); years(); return; }
      var th = ev.target.closest('th[data-sort]'); if (th) { var k = th.getAttribute('data-sort'); S.dir = S.sort === k ? -S.dir : -1; S.sort = k; grid(); return; }
      var pr = ev.target.closest('tr[data-p]'); if (pr) { S.pair = pr.getAttribute('data-p'); pairsView(); return; }
      var tr = ev.target.closest('tr[data-k]'); if (tr && by[tr.getAttribute('data-k')]) { S.sel = tr.getAttribute('data-k'); grid(); detail(); if (!tr.closest('#fh-grid')) q('fh-dh').scrollIntoView({ block: 'nearest' }); }
    });
    tiles(); grid(); detail(); stress(); years(); pairsView();
    return { redraw: function () { detail(); stress(); pairsView(); }, rows: D.rows.length };
  }

  /* ------------------------------------------------------------------ mount: the first thing in the desk's scroll box */
  function mount(win, kind) {
    var doc0 = win.document, body = doc0.getElementById('macro-body');
    var content = doc0.querySelector('#macro-modal .heatmap-content');
    if (!body || !DOCS[kind] || doc0.getElementById('fh')) return null;
    if (!doc0.getElementById('fh-style')) { var st = doc0.createElement('style'); st.id = 'fh-style'; st.textContent = CSS; doc0.head.appendChild(st); }
    var host = doc0.createElement('section'); host.id = 'fh'; host.setAttribute('data-fh-kind', kind); host.setAttribute('data-jh-own-order', '1');
    host.innerHTML = '<div class="fh-mut">Reading the heat map…</div>';
    function searching() { var i = doc0.getElementById('macro-search-input'); return !!(i && i.value && i.value.trim().length >= 2); }
    function place() {
      var show = !searching();
      if (host.hidden === show) host.hidden = !show;
      if (host.parentNode !== body || body.firstChild !== host) body.insertBefore(host, body.firstChild);
      body.classList.add('fh-has'); if (content) content.classList.add('fh-has');
    }
    place();
    if (win.MutationObserver) new win.MutationObserver(function () { if (host.parentNode !== body || body.firstChild !== host) place(); }).observe(body, { childList: true });
    var box = doc0.getElementById('macro-search-input'); if (box) box.addEventListener('input', function () { win.setTimeout(place, 0); });
    var view = null;
    gj(DOCS[kind]).then(function (D) {
      if (!D || !D.rows || !D.rows.length) { host.innerHTML = '<div class="fh-mut">The heat map document is not ready yet; the desk\'s own cards are below.</div>'; host.setAttribute('data-fh-ready', 'empty'); return; }
      view = kind === 'soma' ? Soma(host, D) : Bofa(host, D);
      host.setAttribute('data-fh-ready', '1'); host.setAttribute('data-fh-rows', String(D.rows.length));
      if ((win.location.hash || '') === '#fh') body.scrollTop = 0;
    }).catch(function (e) { host.innerHTML = '<div class="fh-mut">The heat map could not be drawn (' + esc(e && e.message) + '). The desk\'s cards are below.</div>'; host.setAttribute('data-fh-ready', 'error'); });
    var t = null; win.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (view) view.redraw(); }, 200); });
    win.addEventListener('hashchange', function () { if (win.location.hash === '#fh') body.scrollTop = 0; });
    return host;
  }

  var api = { mount: mount, grouped: grouped, yoy: yoy, ago: ago, yearMatrix: yearMatrix, weekMatrix: weekMatrix, shareSeries: shareSeries, VERSION: '1.1.0' };
  root.JHFredHeat = api;
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
})(typeof window !== 'undefined' ? window : globalThis);
