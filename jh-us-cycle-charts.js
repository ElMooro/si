/* jh-us-cycle-charts.js 1.0.2 - US macro cycle page: data health strip + every pillar's history since 1996
   (or its whole record), level or change on a year, recession bands, thresholds, hover read.
   Reads data/us-cycle.json (justhodl-us-cycle >= 1.1.0 sends one point a month, oldest first). */
(function () {
  'use strict';
  var W = typeof window !== 'undefined' ? window : {};
  var ORDER = ['sahm', 'claims', 'quits', 'sloos', 'copper_gold', 'real_10y', 'infl_5y5y', 'term_premium', 'buffett', 'margin_debt'];
  var SEV = { CRITICAL: 0, WATCH: 1, NORMAL: 2 };
  // change on a year in percent for levels that compound, in points for rates and spreads
  var PCT = { claims: 1, copper_gold: 1, buffett: 1, margin_debt: 1 };
  var NAMES = { sahm: 'Sahm rule', claims: 'Jobless claims', quits: 'Quits rate', sloos: 'Bank lending standards (SLOOS)',
    copper_gold: 'Copper / gold', real_10y: 'Real 10-year yield', infl_5y5y: '5y5y inflation expectation',
    term_premium: '10-year term premium', buffett: 'Buffett indicator', margin_debt: 'Margin debt', semis_leadership: 'Semis leadership' };
  // NBER US recessions (peak month, trough month)
  var RECESSIONS = [['1969-12', '1970-11'], ['1973-11', '1975-03'], ['1980-01', '1980-07'], ['1981-07', '1982-11'],
    ['1990-07', '1991-03'], ['2001-03', '2001-11'], ['2007-12', '2009-06'], ['2020-02', '2020-04']];

  function pts(c) {
    var p = (c && c.points) || [];
    return p.filter(function (x) { return x && x[0] && x[1] != null && isFinite(x[1]); })
      .map(function (x) { return [String(x[0]).slice(0, 10), +x[1]]; })
      .sort(function (a, b) { return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0; });
  }
  // one point a month (last in the month), so older engines' denser points still work
  function monthly(p) {
    var by = {}, keys = [];
    p.forEach(function (x) { var k = x[0].slice(0, 7); if (!(k in by)) keys.push(k); by[k] = x; });
    return keys.map(function (k) { return by[k]; });
  }
  function yoy(p, pct) {
    var m = monthly(p), at = {}, out = [];
    m.forEach(function (x) { at[x[0].slice(0, 7)] = x[1]; });
    m.forEach(function (x) {
      var y = +x[0].slice(0, 4) - 1, k = y + x[0].slice(4, 7), b = at[k];
      if (b == null) return;
      if (pct) { if (b !== 0) out.push([x[0], (x[1] / b - 1) * 100]); }
      else out.push([x[0], x[1] - b]);
    });
    return out;
  }
  function since(p, from) { return from ? p.filter(function (x) { return x[0] >= from; }) : p; }
  function order(D) {
    var C = (D && D.charts) || {}, P = (D && D.pillars) || {};
    var keys = Object.keys(C).filter(function (k) { return pts(C[k]).length > 2; });
    return keys.sort(function (a, b) {
      var sa = SEV[(P[a] || {}).signal], sb = SEV[(P[b] || {}).signal];
      sa = sa == null ? 3 : sa; sb = sb == null ? 3 : sb;
      if (sa !== sb) return sa - sb;
      var ia = ORDER.indexOf(a), ib = ORDER.indexOf(b);
      return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib);
    });
  }
  var LIMIT = { sahm: 75, sloos: 200, claims: 21, quits: 100, copper_gold: 7, term_premium: 21, real_10y: 10,
    infl_5y5y: 10, buffett: 300, margin_debt: 300, semis_leadership: 7 };
  function health(D, today) {
    var P = (D && D.pillars) || {}, t = today ? Date.parse(today) : Date.now(), rows = [];
    Object.keys(P).forEach(function (k) {
      var p = P[k] || {}, a = Date.parse(String(p.as_of || '').slice(0, 10));
      var age = isFinite(a) ? Math.round((t - a) / 864e5) : null;
      var stale = p.stale != null ? !!p.stale : (age == null || age > (LIMIT[k] || 45));
      rows.push({ k: k, name: NAMES[k] || k, as_of: p.as_of || null, age: age, stale: stale, signal: p.signal || '' });
    });
    rows.sort(function (a, b) { return (b.stale - a.stale) || ((b.age || 0) - (a.age || 0)); });
    return { rows: rows, stale: rows.filter(function (r) { return r.stale; }), n: rows.length };
  }
  function fmt(v, unit) {
    if (v == null || !isFinite(v)) return '-';
    var a = Math.abs(v), s;
    if (unit === 'ratio') s = v.toFixed(5);
    else if (a >= 1000) s = Math.round(v).toLocaleString('en-US');
    else if (a >= 100) s = v.toFixed(0);
    else if (a >= 10) s = v.toFixed(1);
    else if (a > 0 && a < 0.01) s = v.toPrecision(3);
    else s = v.toFixed(2);
    return s;
  }

  var API = { pts: pts, monthly: monthly, yoy: yoy, since: since, order: order, health: health, fmt: fmt,
    RECESSIONS: RECESSIONS, PCT: PCT, NAMES: NAMES };
  W.JHUsCycleCharts = API;
  if (typeof document === 'undefined') return;

  var esc = function (s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); };
  var ST = { view: 'lvl', from: '1996-01-01' };
  try { var sv = JSON.parse(localStorage.getItem('jh-ucx') || '{}'); if (sv.view) ST.view = sv.view; if ('from' in sv) ST.from = sv.from; } catch (e) {}
  var DATA = null;

  function css() {
    if (document.getElementById('ucx-css')) return;
    var s = document.createElement('style'); s.id = 'ucx-css';
    s.textContent = '#ucx{margin:18px 0 6px}#ucx .ucx-h{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin:8px 0 10px}' +
      '#ucx .ucx-chip{font:11px var(--mono,monospace);padding:4px 10px;border:1px solid var(--border,#1d2636);border-radius:7px;color:var(--fg2,#a8b3c7);cursor:pointer;background:transparent}' +
      '#ucx .ucx-chip.on{background:var(--cyan,#22d3ee);color:#000;border-color:var(--cyan,#22d3ee);font-weight:700}' +
      '#ucx .ucx-health{font:12px var(--mono,monospace);padding:9px 12px;border-radius:10px;border:1px solid var(--border,#1d2636);background:var(--bg1,#10151f);line-height:1.7}' +
      '#ucx .ucx-health b.bad{color:var(--red,#ff5577)}#ucx .ucx-health b.ok{color:var(--green,#34d399)}' +
      '#ucx .ucx-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(420px,1fr));gap:12px}' +
      '@media(max-width:560px){#ucx .ucx-grid{grid-template-columns:1fr}#ucx .ucx-c .ucx-h span{flex-basis:100%}}' +
      '#ucx .ucx-c{background:var(--bg1,#10151f);border:1px solid var(--border,#1d2636);border-radius:12px;padding:10px 12px;position:relative}' +
      '#ucx .ucx-c .ucx-h{margin:0;font-size:13px;font-weight:600;display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:2px 8px}' +
      '#ucx .ucx-c .ucx-h span{font:10px var(--mono,monospace);color:var(--fg3,#5d6b82);font-weight:400}' +
      '#ucx .ucx-c .ucx-last{font:12px var(--mono,monospace);color:var(--fg2,#a8b3c7);margin:3px 0 4px}' +
      '#ucx svg{width:100%;height:170px;display:block}#ucx .ucx-tip{position:absolute;pointer-events:none;font:11px var(--mono,monospace);background:#000;border:1px solid var(--border,#1d2636);border-radius:6px;padding:3px 7px;display:none;white-space:nowrap}' +
      '#ucx .sigb{font:9.5px var(--mono,monospace);padding:1px 6px;border-radius:5px;margin-left:6px}' +
      '#ucx .sigb.CRITICAL{background:rgba(255,85,119,.15);color:var(--red,#ff5577)}#ucx .sigb.WATCH{background:rgba(251,191,36,.13);color:var(--amber,#fbbf24)}#ucx .sigb.NORMAL{background:rgba(52,211,153,.13);color:var(--green,#34d399)}' +
      '#ucx .ucx-note{color:var(--fg3,#5d6b82);font-size:11px;margin-top:8px}';
    document.head.appendChild(s);
  }

  function chartSvg(k, c, P) {
    var raw = pts(c), unit = c.unit || '';
    var lvl = ST.view === 'lvl';
    var p = lvl ? monthly(raw) : yoy(raw, !!PCT[k]);
    p = since(p, ST.from);
    if (p.length < 3) return { svg: '<div class="ucx-note">Not enough history for this view.</div>', p: p };
    var Wd = 600, H = 170, L = 6, R = 52, T = 8, B = 18;
    var t0 = Date.parse(p[0][0]), t1 = Date.parse(p[p.length - 1][0]);
    var vs = p.map(function (x) { return x[1]; });
    var th = c.thresholds || {};
    if (lvl) Object.keys(th).forEach(function (n) { if (isFinite(th[n])) vs.push(+th[n]); });
    if (!lvl) vs.push(0);
    var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs);
    if (hi === lo) { hi += 1; lo -= 1; }
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    var X = function (t) { return L + (Wd - L - R) * (t - t0) / ((t1 - t0) || 1); };
    var Y = function (v) { return T + (H - T - B) * (hi - v) / (hi - lo); };
    var g = '';
    RECESSIONS.forEach(function (r) {
      var a = Date.parse(r[0] + '-01'), b = Date.parse(r[1] + '-28');
      if (b < t0 || a > t1) return;
      var xa = X(Math.max(a, t0)), xb = X(Math.min(b, t1));
      g += '<rect x="' + xa.toFixed(1) + '" y="' + T + '" width="' + Math.max(1, xb - xa).toFixed(1) + '" height="' + (H - T - B) + '" fill="rgba(160,170,190,.13)"/>';
    });
    [0, 0.5, 1].forEach(function (f) {
      var v = lo + (hi - lo) * (1 - f), y = Y(v);
      g += '<line x1="' + L + '" x2="' + (Wd - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="rgba(255,255,255,.06)"/>' +
        '<text x="' + (Wd - R + 4) + '" y="' + (y + 3).toFixed(1) + '" fill="#5d6b82" font-size="10" font-family="monospace">' + esc(fmt(v, lvl ? unit : '')) + '</text>';
    });
    if (lvl) Object.keys(th).forEach(function (n) {
      var v = +th[n]; if (!isFinite(v) || v < lo || v > hi) return;
      var y = Y(v), col = /crit|trigger/.test(n) ? '#ff5577' : '#fbbf24';
      g += '<line x1="' + L + '" x2="' + (Wd - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="' + col + '" stroke-dasharray="4 4" stroke-width="1"/>' +
        '<text x="' + (L + 4) + '" y="' + (y - 3).toFixed(1) + '" fill="' + col + '" font-size="9.5" font-family="monospace">' + esc(n) + ' ' + esc(fmt(v, unit)) + '</text>';
    });
    if (!lvl && lo < 0 && hi > 0) g += '<line x1="' + L + '" x2="' + (Wd - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="rgba(255,255,255,.25)"/>';
    var col = ({ CRITICAL: '#ff5577', WATCH: '#fbbf24' })[(P[k] || {}).signal] || '#22d3ee';
    var d = p.map(function (x, i) { return (i ? 'L' : 'M') + X(Date.parse(x[0])).toFixed(1) + ' ' + Y(x[1]).toFixed(1); }).join('');
    g += '<path d="' + d + '" fill="none" stroke="' + col + '" stroke-width="1.6"/>';
    var lx = X(t1), ly = Y(p[p.length - 1][1]);
    g += '<circle cx="' + lx.toFixed(1) + '" cy="' + ly.toFixed(1) + '" r="2.8" fill="' + col + '"/>';
    var y0 = +p[0][0].slice(0, 4), y1 = +p[p.length - 1][0].slice(0, 4), step = y1 - y0 > 24 ? 8 : y1 - y0 > 10 ? 4 : 2;
    for (var y = Math.ceil(y0 / step) * step; y <= y1; y += step) {
      var x = X(Date.parse(y + '-01-01'));
      if (x < L + 10 || x > Wd - R - 10) continue;
      g += '<text x="' + x.toFixed(1) + '" y="' + (H - 4) + '" fill="#5d6b82" font-size="10" font-family="monospace" text-anchor="middle">' + y + '</text>';
    }
    g += '<line class="ucx-x" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="rgba(255,255,255,.35)" style="display:none"/>';
    return { svg: '<svg viewBox="0 0 ' + Wd + ' ' + H + '" preserveAspectRatio="none" data-k="' + esc(k) + '">' + g + '</svg>', p: p, X: X, Wd: Wd, t0: t0, t1: t1 };
  }

  function render() {
    var host = document.getElementById('ucx'); if (!host || !DATA) return;
    var D = DATA, P = D.pillars || {}, C = D.charts || {}, keys = order(D), hl = health(D);
    var h = '<div class="sec" style="margin-top:6px">Data health</div><div class="ucx-health" id="ucx-health">';
    if (!hl.stale.length) h += '<b class="ok">All ' + hl.n + ' pillars are current.</b> ';
    else h += '<b class="bad">' + hl.stale.length + ' of ' + hl.n + ' pillars are behind:</b> ' +
      hl.stale.map(function (r) { return esc(r.name) + ' (latest ' + esc(String(r.as_of || 'none').slice(0, 10)) + (r.age != null ? ', ' + r.age + ' days old' : '') + ')'; }).join(' · ') + '. ';
    h += '<span style="color:var(--fg3,#5d6b82)">Newest reading: ' + hl.rows.slice().sort(function (a, b) { return (a.age || 0) - (b.age || 0); })
      .map(function (r) { return esc(r.name) + ' ' + esc(String(r.as_of || '').slice(0, 10)); }).join(' · ') + '</span></div>';
    h += '<div class="sec">Every pillar\'s history</div><div class="ucx-h">' +
      '<span class="ucx-chip' + (ST.view === 'lvl' ? ' on' : '') + '" data-v="lvl">Level</span>' +
      '<span class="ucx-chip' + (ST.view === 'yoy' ? ' on' : '') + '" data-v="yoy">Change on a year</span>' +
      '<span style="width:12px"></span>' +
      '<span class="ucx-chip' + (ST.from ? ' on' : '') + '" data-f="1996-01-01">Since 1996</span>' +
      '<span class="ucx-chip' + (!ST.from ? ' on' : '') + '" data-f="">Whole record</span></div><div class="ucx-grid" data-jh-chrome>';
    var built = [];
    keys.forEach(function (k) {
      var c = C[k], r = chartSvg(k, c, P), raw = pts(c), last = raw[raw.length - 1] || [];
      var sig = (P[k] || {}).signal, st = (P[k] || {}).stale;
      var yl = yoy(raw, !!PCT[k]), ly = yl[yl.length - 1];
      built.push([k, r, c]);
      h += '<div class="ucx-c" data-k="' + esc(k) + '"><div class="ucx-h">' + esc(NAMES[k] || c.label || k) + (sig ? '<b class="sigb ' + esc(sig) + '">' + esc(sig) + '</b>' : '') +
        '<span>' + esc(c.label || '') + '</span></div><div class="ucx-last">' +
        esc(fmt(last[1], c.unit)) + ' ' + esc(c.unit && c.unit !== 'ratio' ? c.unit : '') + ' on ' + esc(String(last[0] || '').slice(0, 10)) +
        (ly ? ' · ' + (ly[1] >= 0 ? '+' : '') + esc(fmt(ly[1], '')) + (PCT[k] ? '%' : ' pts') + ' on a year' : '') +
        (c.pctile != null ? ' · ' + esc(c.pctile) + 'th pct of record' : '') +
        (st ? ' · <b style="color:var(--red,#ff5577)">behind</b>' : '') + '</div>' + r.svg + '<div class="ucx-tip"></div></div>';
    });
    h += '</div><div class="ucx-note">One point a month from FRED and FMP via the cycle engine. Grey bands are NBER recessions. ' +
      'Change on a year is in percent for claims, copper / gold, the Buffett indicator and margin debt, and in points for rates. ' +
      'Since 1996 starts later where the record does (quits 2000, real yields and 5y5y 2003).</div>';
    host.innerHTML = h;
    host.querySelectorAll('.ucx-chip').forEach(function (b) {
      b.onclick = function () {
        if (b.dataset.v) ST.view = b.dataset.v; if (b.dataset.f != null) ST.from = b.dataset.f;
        try { localStorage.setItem('jh-ucx', JSON.stringify(ST)); } catch (e) {}
        render();
      };
    });
    built.forEach(function (b) {
      var k = b[0], r = b[1], c = b[2];
      if (!r.X) return;
      var box = host.querySelector('.ucx-c[data-k="' + k + '"]'), svg = box.querySelector('svg'), tip = box.querySelector('.ucx-tip'), ln = svg.querySelector('.ucx-x');
      var times = r.p.map(function (x) { return Date.parse(x[0]); });
      function move(ev) {
        var rc = svg.getBoundingClientRect(), cx = (ev.touches ? ev.touches[0].clientX : ev.clientX) - rc.left;
        var vx = cx / rc.width * r.Wd, best = 0, bd = 1e18;
        for (var i = 0; i < times.length; i++) { var dd = Math.abs(r.X(times[i]) - vx); if (dd < bd) { bd = dd; best = i; } }
        var x = r.X(times[best]); ln.setAttribute('x1', x); ln.setAttribute('x2', x); ln.style.display = '';
        var pt = r.p[best];
        tip.innerHTML = esc(pt[0].slice(0, 7)) + ' · ' + (ST.view === 'yoy' ? (pt[1] >= 0 ? '+' : '') + esc(fmt(pt[1], '')) + (PCT[k] ? '%' : ' pts') : esc(fmt(pt[1], c.unit)));
        tip.style.display = 'block';
        var left = svg.offsetLeft + x / r.Wd * rc.width + 10;
        tip.style.left = Math.min(left, box.clientWidth - tip.offsetWidth - 4) + 'px'; tip.style.top = (svg.offsetTop + 6) + 'px';
      }
      svg.addEventListener('mousemove', move); svg.addEventListener('touchmove', move, { passive: true });
      svg.addEventListener('mouseleave', function () { tip.style.display = 'none'; ln.style.display = 'none'; });
    });
    host.setAttribute('data-ucx-ready', String(keys.length));
  }

  function mount() {
    css();
    var host = document.getElementById('ucx');
    if (!host) {
      host = document.createElement('section'); host.id = 'ucx';
      var dial = document.getElementById('dial');
      if (dial && dial.parentNode) dial.parentNode.insertBefore(host, dial.nextSibling);
      else (document.querySelector('.wrap') || document.body).appendChild(host);
    }
    host.innerHTML = '<div class="loading">Loading pillar history…</div>';
    var urls = ['/data/us-cycle.json?t=' + Date.now(), 'https://justhodl-data-proxy.raafouis.workers.dev/data/us-cycle.json?t=' + Date.now()];
    (function next(i) {
      if (i >= urls.length) { host.innerHTML = '<div class="loading">Pillar history could not be loaded.</div>'; return; }
      fetch(urls[i]).then(function (r) { if (!r.ok) throw 0; return r.json(); })
        .then(function (d) { DATA = d; render(); }).catch(function () { next(i + 1); });
    })(0);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', mount); else mount();
})();
