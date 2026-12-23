/* jh-regime-board.js 1.0.0 - regime board page (regime-board.html).

   Khalid, 2026-12-17 05:34 UTC: "in current interest rates what would be best assets, best stocks best etfs to hold and
   how much should you expect from them ... ranks by risk and how much to expect from that position and how long it
   expect you to hold it for. It shoudl run against history before presenting it".

   Reads what justhodl-regime-board writes every day after the close: data/regime-board.json (today's regime, the
   look-alike months, the ranked tables and the test since 2001) and data/regime-board/history.json (every reading and
   pillar since 1985, the monthly top picks and the top-pick portfolios). Draws only; all numbers come from the engine.

   window.JHRegimeBoard: small pure helpers (for tests under node) and mount(window). */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHRegimeBoard = api;
})(typeof window === 'object' ? window : this, function () {
  'use strict';
  var VERSION = '1.2.0';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var GROUPS = [['assets', 'Asset classes'], ['sectors', 'US sectors'], ['industries', 'US industries since 1926'], ['etfs', 'Largest ETFs'], ['stocks', 'S&P 500 stocks']];
  var HZ = [['best', 'Best hold'], ['1', '1 month'], ['3', '3 months'], ['6', '6 months'], ['12', '12 months']];
  var PCOL = { rates: '#F0B429', inflation: '#e07a6a', liquidity: '#5cc8a8', risk: '#b48ce8', carry: '#6aa8e0', growth: '#c8b45c' };

  // ------------------------------------------------------------------ helpers
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function fin(v) { return typeof v === 'number' && isFinite(v); }
  function pct(v, d) { return fin(v) ? (v * 100).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function spct(v, d) { return fin(v) ? (v > 0 ? '+' : '') + (v * 100).toFixed(d == null ? 1 : d) + '%' : '–'; }
  function num(v, d) { return fin(v) ? v.toFixed(d == null ? 2 : d) : '–'; }
  function snum(v, d) { return fin(v) ? (v > 0 ? '+' : '') + v.toFixed(d == null ? 2 : d) : '–'; }
  function cls(v) { return !fin(v) ? 'ps-dim' : v > 0 ? 'ps-good' : v < 0 ? 'ps-bad' : ''; }
  function mi(m) { return +m.slice(0, 4) * 12 + (+m.slice(5, 7)) - 1; }
  function ms(i) { var y = Math.floor(i / 12), mo = i % 12 + 1; return y + '-' + (mo < 10 ? '0' : '') + mo; }
  function monthName(m) { var n = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']; return m ? n[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4) : ''; }
  function annual(x, h) { return fin(x) && h ? Math.pow(1 + x, 12 / h) - 1 : null; }
  function zColor(z, alpha) {
    var t = Math.max(-1, Math.min(1, (z || 0) / 2));
    return t >= 0 ? 'rgba(224,122,106,' + (alpha == null ? (0.25 + 0.7 * t) : alpha) + ')' : 'rgba(106,168,224,' + (alpha == null ? (0.25 + 0.7 * -t) : alpha) + ')';
  }
  /* the read shown for a row: the hold's, a chosen horizon's, or for an avoid row its least bad horizon */
  function pickRead(row, hz) {
    var h = row.h || {};
    if (hz !== 'best') return h[hz] ? { h: +hz, r: h[hz] } : null;
    if (row.hold && h[String(row.hold)]) return { h: row.hold, r: h[String(row.hold)] };
    var best = null;
    Object.keys(h).forEach(function (k) { if (h[k] && (!best || (h[k].sc || -99) > (best.r.sc || -99))) best = { h: +k, r: h[k] }; });
    return best;
  }
  /* yearly returns from a growth series [[month, top, group, bench]] */
  function yearly(series) {
    var out = {}, prev = null;
    (series || []).forEach(function (r) {
      var y = r[0].slice(0, 4);
      if (!out[y]) out[y] = { y: y, s: prev || [1, 1, 1] };
      out[y].e = [r[1], r[2], r[3]];
      prev = [r[1], r[2], r[3]];
    });
    return Object.keys(out).sort().reverse().map(function (y) {
      var o = out[y];
      return { y: y, top: o.e[0] / o.s[0] - 1, group: o.e[1] / o.s[1] - 1, bench: o.e[2] / o.s[2] - 1 };
    });
  }

  /* line chart over month indexes: series [{name, color, pts:[[k, y]], dash}] */
  function lineSvg(series, o) {
    o = o || {};
    var W = o.w || 1100, H = o.h || 260, L = 58, Rr = 12, T = 12, B = 26, xs = [], ys = [];
    series.forEach(function (s) { s.pts.forEach(function (p) { if (p[1] != null) { xs.push(p[0]); ys.push(p[1]); } }); });
    if (!xs.length) return '<p class="ps-note">No data.</p>';
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    if (o.zero) { y0 = Math.min(y0, 0); y1 = Math.max(y1, 0); }
    if (y1 === y0) { y1 += 0.01; y0 -= 0.01; }
    var pad = (y1 - y0) * 0.06; y0 -= pad; y1 += pad;
    var X = function (k) { return L + (k - x0) / ((x1 - x0) || 1) * (W - L - Rr); }, Y = function (v) { return T + (y1 - v) / (y1 - y0) * (H - T - B); };
    var g = '', i, fmt = o.fmt || function (v) { return num(v, 1); };
    (o.bands || []).forEach(function (b) { if (b >= x0 && b <= x1) g += '<rect x="' + (X(b) - 1.5).toFixed(1) + '" y="' + T + '" width="3" height="' + (H - T - B) + '" fill="rgba(240,180,41,.22)"/>'; });
    for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(fmt(v)) + '</text>'; }
    if (o.zero) g += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#5a5444"/>';
    var ticks = o.ticks || 8;
    for (i = 0; i <= ticks; i++) { var k = Math.round(x0 + (x1 - x0) * i / ticks); g += '<text class="ps-ax" x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="' + (i === 0 ? 'start' : i === ticks ? 'end' : 'middle') + '">' + esc(ms(k).slice(0, 4)) + '</text>'; }
    series.forEach(function (s) {
      var d = '', on = false;
      s.pts.forEach(function (p) { if (p[1] == null) { on = false; return; } d += (on ? 'L' : 'M') + X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1); on = true; });
      g += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (s.width || 1.6) + '"' + (s.dash ? ' stroke-dasharray="4 3"' : '') + '/>';
    });
    return '<svg viewBox="0 0 ' + W + ' ' + H + '" data-x0="' + x0 + '" data-x1="' + x1 + '" data-l="' + L + '" data-r="' + Rr + '" data-w="' + W + '" role="img" aria-label="' + esc(o.label || 'chart') + '">' + g + '<line class="rb-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#8a836f" stroke-dasharray="2 3" style="display:none"/></svg>';
  }
  function legend(items) { return '<div class="ps-legend">' + items.map(function (s) { return '<span><i style="background:' + s.color + '"></i>' + esc(s.name) + '</span>'; }).join('') + '</div>'; }
  function hover(el, tipEl, fn) {
    var svg = el.querySelector('svg'); if (!svg) return;
    var cross = svg.querySelector('.rb-cross');
    svg.addEventListener('mousemove', function (ev) {
      var box = svg.getBoundingClientRect(), W = +svg.getAttribute('data-w'), L = +svg.getAttribute('data-l'), Rr = +svg.getAttribute('data-r');
      var x = (ev.clientX - box.left) / box.width * W, x0 = +svg.getAttribute('data-x0'), x1 = +svg.getAttribute('data-x1');
      var k = Math.round(x0 + (x - L) / (W - L - Rr) * (x1 - x0)); k = Math.max(x0, Math.min(x1, k));
      if (cross) { var px = L + (k - x0) / ((x1 - x0) || 1) * (W - L - Rr); cross.setAttribute('x1', px); cross.setAttribute('x2', px); cross.style.display = ''; }
      tipEl.innerHTML = fn(k);
    });
    svg.addEventListener('mouseleave', function () { if (cross) cross.style.display = 'none'; tipEl.innerHTML = tipEl.getAttribute('data-hint') || ''; });
  }

  // ------------------------------------------------------------------ the page
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, S = { g: 'assets', hz: 'best', sort: null, dir: -1, hk: 'pillars', yoy: false };
    function gj(p) {
      function one(base) { return win.fetch(base + '/' + p + '?t=' + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
      return one(win.location && /justhodl\.ai$/.test(win.location.hostname) ? '' : 'https://justhodl.ai').catch(function () { return one(PX); });
    }
    function status(h) { $('rb-status').innerHTML = h; }

    function pillars() {
      $('rb-asof').textContent = 'readings for ' + monthName(D.as_of) + ' · prices to ' + (D.prices_to ? monthName(D.prices_to) : '–') + ' · updated ' + String(D.generated_at || '').slice(0, 16).replace('T', ' ') + ' UTC';
      $('rb-pillars').innerHTML = D.pillars.map(function (p) {
        var z = p.z, w = fin(z) ? Math.min(50, Math.abs(z) / 2.5 * 50) : 0;
        return '<div class="ps-tile" style="border-top-color:' + (PCOL[p.p] || '#3A3628') + '"><div class="ps-tl">' + esc(p.name) + '</div>' +
          '<div class="ps-tv" style="color:' + zColor(z, 1) + '">' + snum(z, 2) + '</div>' +
          '<div class="rb-zbar"><b></b><i style="background:' + zColor(z) + ';left:' + (z >= 0 ? 50 : 50 - w) + '%;width:' + w + '%"></i></div>' +
          '<div class="ps-ts">' + esc(p.words || '') + '</div></div>';
      }).join('');
    }

    function readings() {
      var rows = D.readings.slice().sort(function (a, b) { return (a.k === 'trend' ? -1 : 0) - (b.k === 'trend' ? -1 : 0); });
      var h = '<table class="ps-t"><thead><tr><th class="l">Reading</th><th class="l">Pillar</th><th>Now</th><th>A year ago</th><th>Change</th><th>Usual since 1985</th><th>Where now sits in its history</th><th class="l rb-hide-s">A high reading means</th></tr></thead><tbody>';
      rows.forEach(function (r) {
        var ch = fin(r.v) && fin(r.yago) ? r.v - r.yago : null;
        h += '<tr><td class="l">' + esc(r.label) + '</td><td class="l"><span class="ps-dot" style="background:' + (PCOL[r.p] || '#888') + '"></span>' + esc(r.p) + '</td>' +
          '<td>' + num(r.v, 2) + ' <span class="ps-dim">' + esc(r.unit) + '</span></td><td>' + num(r.yago, 2) + '</td><td class="' + cls(ch) + '">' + snum(ch, 2) + '</td>' +
          '<td class="ps-dim">' + num(r.mean, 2) + '</td>' +
          '<td><span class="rb-pct" title="higher than ' + pct(r.pct, 0) + ' of months"><em></em><i style="left:' + (fin(r.pct) ? r.pct * 100 : 50) + '%"></i></span> <span class="ps-dim">' + (fin(r.pct) ? Math.round(r.pct * 100) + 'th' : '–') + '</span></td>' +
          '<td class="l ps-dim rb-hide-s">' + esc(r.high_means) + '</td></tr>';
      });
      $('rb-readings').innerHTML = h + '</tbody></table>';
    }

    function history() {
      var btns = [['pillars', 'Six pillars']].concat(D.readings.map(function (r) { return [r.k, r.label]; }));
      $('rb-hbtns').innerHTML = btns.map(function (b) { return '<button type="button" class="ps-btn ps-secbtn" data-k="' + esc(b[0]) + '" aria-pressed="' + (S.hk === b[0]) + '">' + esc(b[1]) + '</button>'; }).join('');
      Array.prototype.forEach.call($('rb-hbtns').querySelectorAll('button'), function (b) { b.onclick = function () { S.hk = b.getAttribute('data-k'); history(); }; });
      $('rb-lvl').setAttribute('aria-pressed', String(!S.yoy)); $('rb-yoy').setAttribute('aria-pressed', String(S.yoy));
      var bands = (D.analogs || []).map(function (a) { return mi(a.m); });
      var series, fmt;
      if (S.hk === 'pillars') {
        series = D.pillars.map(function (p) {
          var pts = Object.keys(H.pillars).sort().map(function (m) { var v = H.pillars[m][p.p]; var y = fin(v) ? v : null; if (S.yoy && y != null) { var o = (H.pillars[ms(mi(m) - 12)] || {})[p.p]; y = fin(o) ? y - o : null; } return [mi(m), y]; });
          return { name: p.name, color: PCOL[p.p], pts: pts };
        });
        fmt = function (v) { return num(v, 1); };
      } else {
        var s = H.readings[S.hk] || {}, lab = H.labels[S.hk] || {};
        var pts = Object.keys(s).sort().filter(function (m) { return m >= '1990-01'; }).map(function (m) { var y = s[m]; if (S.yoy) { var o = s[ms(mi(m) - 12)]; y = fin(o) && fin(y) ? y - o : null; } return [mi(m), fin(y) ? y : null]; });
        series = [{ name: (lab.label || S.hk) + (S.yoy ? ' · change on a year' : ''), color: PCOL[lab.p] || '#F0B429', pts: pts, width: 1.8 }];
        fmt = function (v) { return num(v, Math.abs(v) < 10 ? 1 : 0); };
      }
      $('rb-hlegend').innerHTML = legend(series);
      $('rb-hchart').innerHTML = lineSvg(series, { zero: true, fmt: fmt, bands: bands, h: 300, label: 'regime history' });
      hover($('rb-hchart'), $('rb-htip'), function (k) {
        var m = ms(k);
        return '<b>' + monthName(m) + '</b> ' + series.map(function (s) { var p = null; s.pts.forEach(function (q) { if (q[0] === k) p = q[1]; }); return '<span style="color:' + s.color + '">' + esc(s.name) + '</span> ' + num(p, 2); }).join(' · ') +
          (bands.indexOf(k) >= 0 ? ' · <span style="color:var(--acc)">a look-alike month</span>' : '');
      });
    }

    function analogs() {
      var a = D.analogs || [], set = {}, k0 = mi('1990-01'), k1 = mi(D.as_of);
      a.forEach(function (x) { set[x.m] = 1; });
      var cells = '';
      for (var k = k0; k <= k1; k++) cells += '<i class="' + (set[ms(k)] ? 'on' : k === k1 ? 'now' : '') + '" title="' + monthName(ms(k)) + '"></i>';
      $('rb-strip').innerHTML = '<div class="rb-strip">' + cells + '</div><div class="ps-fine" style="display:flex;justify-content:space-between;margin:0"><span>1990</span><span>gold: look-alike · green: now</span><span>' + D.as_of.slice(0, 4) + '</span></div>';
      var h = '<table class="ps-t"><thead><tr><th class="l">Month</th><th>Distance</th>' + D.pillars.map(function (p) { return '<th>' + esc(p.name) + '</th>'; }).join('') + '<th>S&amp;P 500 next 3 months</th><th>Next 12 months</th></tr></thead><tbody>';
      h += '<tr class="ps-pin"><td class="l"><b>Now · ' + monthName(D.as_of) + '</b></td><td>0</td>' + D.pillars.map(function (p) { return '<td class="ps-h" style="background:' + zColor(p.z) + '">' + snum(p.z, 1) + '</td>'; }).join('') + '<td>–</td><td>–</td></tr>';
      a.forEach(function (x) {
        h += '<tr><td class="l">' + monthName(x.m) + '</td><td>' + num(x.d, 2) + '</td>' + D.pillars.map(function (p) { var z = (x.pillars || {})[p.p]; return '<td class="ps-h" style="background:' + zColor(z) + '">' + snum(z, 1) + '</td>'; }).join('') +
          '<td class="' + cls(x.spy3) + '">' + spct(x.spy3) + '</td><td class="' + cls(x.spy12) + '">' + spct(x.spy12) + '</td></tr>';
      });
      var s3 = a.map(function (x) { return x.spy3; }).filter(fin), s12 = a.map(function (x) { return x.spy12; }).filter(fin);
      function avg(xs) { return xs.length ? xs.reduce(function (p, q) { return p + q; }, 0) / xs.length : null; }
      h += '<tr class="ps-grp"><td colspan="' + (4 + D.pillars.length) + '">Average after the look-alikes: S&amp;P 500 ' + spct(avg(s3)) + ' over 3 months (' + s3.filter(function (v) { return v > 0; }).length + ' of ' + s3.length + ' up), ' + spct(avg(s12)) + ' over 12 months (' + s12.filter(function (v) { return v > 0; }).length + ' of ' + s12.length + ' up)</td></tr>';
      $('rb-analogs').innerHTML = h + '</tbody></table>';
    }

    function groupTabs() {
      $('rb-groups').innerHTML = GROUPS.filter(function (g) { return (D.tables[g[0]] || []).length; }).map(function (g) {
        var n = (D.tables[g[0]] || []).length - 1;
        return '<button type="button" class="ps-btn" data-g="' + g[0] + '" aria-pressed="' + (S.g === g[0]) + '">' + esc(g[1]) + ' <span class="ps-dim">' + n + '</span></button>';
      }).join('');
      Array.prototype.forEach.call($('rb-groups').querySelectorAll('button'), function (b) { b.onclick = function () { S.g = b.getAttribute('data-g'); S.sort = null; groupTabs(); table(); scatter(); test(); }; });
      $('rb-hz').innerHTML = '<span class="ps-lbl">Hold</span>' + HZ.map(function (h) { return '<button type="button" class="ps-btn ps-secbtn" data-h="' + h[0] + '" aria-pressed="' + (S.hz === h[0]) + '">' + h[1] + '</button>'; }).join('');
      Array.prototype.forEach.call($('rb-hz').querySelectorAll('button'), function (b) { b.onclick = function () { S.hz = b.getAttribute('data-h'); groupTabs(); table(); scatter(); }; });
    }

    var COLS = [
      ['n', 'Asset', 1], ['c', 'Kind', 1], ['hold', 'Hold'], ['x', 'Expected over bills'], ['ax', 'Same, a year'], ['tot', 'Average total'], ['p10', 'Bad case (1 in 10)'], ['p90', 'Good case (1 in 10)'],
      ['hit', 'Beat bills'], ['dd', 'Average fall in the hold'], ['wdd', 'Worst fall'], ['score', 'Score'], ['nn', 'Look-alikes'], ['rec', 'Tested: picked / beat bills']
    ];
    function blendOn() { return !!D && !!D.method_used && D.method_used !== '1.0'; }
    function ownBase() { return blendOn() && D.method_used !== '1.1'; }   // 1.2 on: each asset starts from its own usual result
    function colName(c) {
      if (!blendOn()) return c[1];
      return { tot: 'Expected total', p10: 'Bad case (1 in 10)', p90: 'Good case (1 in 10)', dd: 'Average fall after look-alikes', wdd: 'Worst fall after look-alikes', nn: 'Look-alikes said (over bills)', score: 'Score (over bills a year)' }[c[0]] || c[1];
    }
    function val(row, key) {
      var pr = pickRead(row, S.hz), r = pr ? pr.r : {};
      switch (key) {
        case 'n': return row.n; case 'c': return row.c || ''; case 'hold': return pr ? pr.h : null;
        case 'x': return r.x; case 'ax': return pr ? annual(r.x, pr.h) : null; case 'tot': return r.tot; case 'p10': return r.p10; case 'p90': return r.p90;
        case 'hit': return r.hit; case 'dd': return r.dd; case 'wdd': return r.wdd; case 'score': return S.hz === 'best' ? row.score : r.sc; case 'nn': return blendOn() ? r.la : r.n;
        case 'rec': return row.rec ? row.rec.picked : null;
      }
    }
    function rowsNow() {
      var rows = (D.tables[S.g] || []).slice(), pin = rows.filter(function (r) { return r.bench || r.s === 'SPY'; }).slice(0, 1), rest = rows.filter(function (r) { return pin.indexOf(r) < 0; });
      if (S.sort) rest.sort(function (a, b) { var x = val(a, S.sort), y = val(b, S.sort); if (typeof x === 'string') return S.dir * x.localeCompare(y); x = fin(x) ? x : -1e9 * S.dir; y = fin(y) ? y : -1e9 * S.dir; return S.dir * (x - y); });
      else if (S.hz !== 'best') rest.sort(function (a, b) { var x = val(a, 'score'), y = val(b, 'score'); return (fin(y) ? y : -99) - (fin(x) ? x : -99); });
      return pin.concat(rest);
    }
    function table() {
      var rows = rowsNow();
      var h = '<table class="ps-t"><thead><tr><th>#</th>' + COLS.map(function (c) { return '<th class="ps-sort' + (c[2] ? ' l' : '') + (S.sort === c[0] ? ' ps-on' : '') + '" data-k="' + c[0] + '">' + colName(c) + (S.sort === c[0] ? (S.dir < 0 ? ' ▾' : ' ▴') : '') + '</th>'; }).join('') + '</tr></thead><tbody>';
      var k = 0;
      rows.forEach(function (row) {
        var pr = pickRead(row, S.hz), r = pr ? pr.r : {}, pin = row.bench || row.s === 'SPY';
        var avoid = S.hz === 'best' ? row.avoid : !(fin(r.x) && r.x > 0 && (blendOn() || (fin(r.hit) && r.hit >= 0.5)));
        var holdTxt = S.hz === 'best' ? (row.avoid ? '<span class="rb-hold ps-dim">avoid</span>' : '<span class="rb-hold ps-good">' + row.hold + ' mo</span>') : (pr ? pr.h + ' mo' : '–');
        var rec = row.rec ? (row.rec.picked ? row.rec.picked + ' / ' + pct(row.rec.beat_bills, 0) : '<span class="ps-dim">never top</span>') : '<span class="ps-dim">–</span>';
        var sym = row.s.indexOf('FF:') === 0 ? 'French ' + row.s.slice(3) : row.s;
        h += '<tr class="' + (pin ? 'ps-pin' : avoid ? 'rb-avoid' : '') + '" title="' + esc(row.note ? 'prices: ' + row.note : '') + '"><td class="ps-dim">' + (pin ? '★' : ++k) + '</td>' +
          '<td class="l"><b>' + esc(row.n) + '</b><span class="ps-sym">' + esc(sym) + '</span></td><td class="l ps-dim">' + esc(row.c || '') + '</td><td>' + holdTxt + '</td>' +
          '<td class="' + cls(r.x) + '">' + spct(r.x) + '</td><td class="' + cls(pr && annual(r.x, pr.h)) + '">' + spct(pr ? annual(r.x, pr.h) : null) + '</td>' +
          '<td class="' + cls(r.tot) + '">' + spct(r.tot) + '</td><td class="' + cls(r.p10) + '">' + spct(r.p10) + '</td><td class="' + cls(r.p90) + '">' + spct(r.p90) + '</td>' +
          '<td>' + pct(r.hit, 0) + '</td><td class="ps-bad">' + pct(r.dd) + '</td><td class="ps-bad">' + pct(r.wdd) + '</td>' +
          '<td>' + (blendOn() ? spct(S.hz === 'best' ? row.score : r.sc) : num(S.hz === 'best' ? row.score : r.sc, 2)) + '</td><td class="ps-dim">' + (blendOn() ? spct(r.la) : (r.n || '–')) + '</td><td>' + rec + '</td></tr>';
      });
      $('rb-table').innerHTML = h + '</tbody></table>';
      var ed = (D.edge || {})[S.g], eb = $('rb-edge');
      if (eb) { eb.className = 'rb-edge' + (ed ? ' e-' + ed.level : ''); eb.innerHTML = ed ? '<b>' + ({ tested: 'Tested edge. ', weak: 'Weak edge. ', none: 'No tested edge. ' }[ed.level] || '') + '</b>' + esc(ed.words.replace(/^No tested edge for [^:]+: (.)/, function (m, c) { return c.toUpperCase(); })) : ''; eb.style.display = ed ? '' : 'none'; }
      Array.prototype.forEach.call($('rb-table').querySelectorAll('th.ps-sort'), function (th) { th.onclick = function () { var key = th.getAttribute('data-k'); if (S.sort === key) S.dir = -S.dir; else { S.sort = key; S.dir = (key === 'n' || key === 'c') ? 1 : -1; } table(); }; });
      var t = D.test[S.g];
      $('rb-table-note').innerHTML = (blendOn() ?
        (ownBase() ? 'Expected over bills: what the asset itself usually makes over bills, moved up or down by the look-alike months and the signal blend, never by more than its own usual spread allows. ' :
          'Expected over bills: the group\'s average in look-alike months plus what the signal blend adds for this asset (its past skill x the usual spread across the group x the asset\'s blended score). ') +
        'Bad and good case: 1 in 10 either way given that expected return and the asset\'s usual spread over the hold. Falls: the deepest drops after the look-alike months. Score: expected over bills per year, the order of the table (equal scores: less risk first); risk sits beside it rather than inside it, because dividing by risk floated cash-like funds to the top and lost to the group in the monthly test. ' +
        'Hold: the horizon with the best score whose expected return beats bills. "Look-alikes said": the first method\'s read (the asset\'s own average after the look-alikes), shown for comparison.' +
        (ownBase() ? ' For very wild assets, such as coins, a few huge years lift the average, so the chance of beating bills can be under half while the expected return is above bills.' : '') :
        'Expected over bills: what the asset made over Treasury bills after the ' + D.settings.analogs + ' look-alike months, pulled toward its usual result so one lucky stretch cannot dominate. ' +
        'Bad and good case: the 1-in-10 worst and best total returns in those months. Falls are the deepest drop from a high while held. Score: expected return over bills divided by how widely outcomes spread, on a yearly scale. ' +
        'Hold: the horizon with the best score that also beat bills at least half the time.') + ' "Tested" counts how often the asset was a top-' + D.settings.top_n + ' pick in the monthly test since ' + D.settings.test_from.slice(0, 4) + ' and how often those picks beat bills.' +
        (S.g === 'stocks' && D.sp500_history ? ' Stocks: today\'s members are ranked; the test used the members at each month end, ' + (D.sp500_history.former_members_priced || 0) + ' former members included' + (D.sp500_history.former_members_without_prices ? ', ' + D.sp500_history.former_members_without_prices + ' former members had no prices (the test leans toward survivors)' : '') + '.' : '') +
        (S.g === 'industries' ? ' Industries are Kenneth French\'s 12 US industry portfolios (all listed US stocks, value weighted, dividends in); each row names the sector fund that holds it today.' : '') +
        (S.g === 'assets' ? ' Asset classes are real funds; before an ETF listed, its row uses a long-lived index mutual fund of the same kind (point at a row for its sources).' : '') +
        (D.tables_as_of && D.tables_as_of[S.g] && D.tables_as_of[S.g] !== D.as_of ? ' This table is read as of ' + D.tables_as_of[S.g] + ', the latest month its data covers.' : '') +
        (t ? '' : ' This group has no test record yet.');
    }

    function scatter() {
      var rows = (D.tables[S.g] || []).map(function (row) { var pr = pickRead(row, S.hz); return pr && pr.r.wdd != null ? { row: row, x: -pr.r.wdd, y: annual(pr.r.x, pr.h), h: pr.h, r: pr.r } : null; }).filter(function (p) { return p && fin(p.x) && fin(p.y); });
      $('rb-sct-h').textContent = 'Return against risk · ' + (GROUPS.filter(function (g) { return g[0] === S.g; })[0] || ['', ''])[1] + ' · expected return over bills (a year) against the worst fall during the hold in look-alike months';
      if (!rows.length) { $('rb-scatter').innerHTML = '<p class="ps-note">No data.</p>'; return; }
      var W = 1100, Hh = 340, L = 58, R = 16, T = 14, B = 34;
      var xs = rows.map(function (p) { return p.x; }), ys = rows.map(function (p) { return p.y; });
      var x0 = 0, x1 = Math.max.apply(null, xs) * 1.05 || 0.1, y0 = Math.min(0, Math.min.apply(null, ys)), y1 = Math.max(0.01, Math.max.apply(null, ys));
      var pad = (y1 - y0) * 0.08; y0 -= pad; y1 += pad;
      var X = function (v) { return L + (v - x0) / (x1 - x0) * (W - L - R); }, Y = function (v) { return T + (y1 - v) / (y1 - y0) * (Hh - T - B); };
      var g = '', i;
      for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + pct(v, 0) + '</text>'; }
      for (i = 0; i <= 5; i++) { var u = x0 + (x1 - x0) * i / 5; g += '<text class="ps-ax" x="' + X(u).toFixed(1) + '" y="' + (Hh - 14) + '" text-anchor="middle">-' + pct(u, 0) + '</text>'; }
      g += '<text class="ps-ax" x="' + (W - R) + '" y="' + (Hh - 2) + '" text-anchor="end">worst fall during the hold →</text>';
      g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#5a5444"/>';
      var ranked = rows.filter(function (p) { return !p.row.bench; }).sort(function (a, b) { return (b.row.score || -99) - (a.row.score || -99); }).slice(0, 10);
      rows.forEach(function (p, j) {
        var pin = p.row.bench || p.row.s === 'SPY', top = ranked.indexOf(p) >= 0;
        var col = pin ? '#e8e2d4' : p.row.avoid ? '#6a6455' : top ? '#F0B429' : '#5cc8a8';
        g += '<circle data-i="' + j + '" cx="' + X(p.x).toFixed(1) + '" cy="' + Y(p.y).toFixed(1) + '" r="' + (pin || top ? 5 : 3.5) + '" fill="' + col + '" fill-opacity="' + (p.row.avoid ? 0.6 : 0.9) + '"/>';
        if (pin || top) g += '<text class="ps-val" x="' + (X(p.x) + 7).toFixed(1) + '" y="' + (Y(p.y) + 4).toFixed(1) + '">' + esc(pin ? 'S&P 500' : p.row.s.replace('FF:', '')) + '</text>';
      });
      $('rb-scatter').innerHTML = '<svg class="rb-scatter" viewBox="0 0 ' + W + ' ' + Hh + '" role="img" aria-label="return against risk">' + g + '</svg>' +
        legend([{ name: 'S&P 500', color: '#e8e2d4' }, { name: 'ten best scores', color: '#F0B429' }, { name: 'others with a hold', color: '#5cc8a8' }, { name: 'avoid', color: '#6a6455' }]);
      var svg = $('rb-scatter').querySelector('svg');
      if (!svg) return;
      svg.addEventListener('mousemove', function (ev) {
        var box = svg.getBoundingClientRect(), mx = (ev.clientX - box.left) / box.width * W, my = (ev.clientY - box.top) / box.height * Hh, best = null, bd = 1e9;
        rows.forEach(function (p) { var d = Math.pow(X(p.x) - mx, 2) + Math.pow(Y(p.y) - my, 2); if (d < bd) { bd = d; best = p; } });
        if (best && bd < 900) $('rb-sct-tip').innerHTML = '<b>' + esc(best.row.n) + '</b> ' + esc(best.row.s.replace('FF:', '')) + ' · hold ' + best.h + ' mo · over bills ' + spct(best.r.x) + ' (' + spct(best.y) + ' a year) · beat bills ' + pct(best.r.hit, 0) + ' · bad case ' + spct(best.r.p10) + ' · worst fall ' + pct(best.r.wdd);
      });
      svg.addEventListener('mouseleave', function () { $('rb-sct-tip').innerHTML = $('rb-sct-tip').getAttribute('data-hint'); });
    }

    function test() {
      var t = D.test[S.g], name = (GROUPS.filter(function (g) { return g[0] === S.g; })[0] || ['', ''])[1];
      if (!t) { $('rb-test-tiles').innerHTML = '<p class="ps-note">No test record for ' + esc(name) + ' yet.</p>'; ['rb-curve', 'rb-years', 'rb-ic', 'rb-eras', 'rb-recent', 'rb-curve-legend'].forEach(function (id) { $(id).innerHTML = ''; }); $('rb-verdict').textContent = ''; return; }
      var rec = t.record || {}, port = t.portfolio || {}, ic3 = (t.ic || {})['3'] || {};
      function tile(l, v, s) { return '<div class="ps-tile"><div class="ps-tl">' + l + '</div><div class="ps-tv">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; }
      $('rb-test-tiles').innerHTML =
        tile('Top picks beat bills', pct(rec.beat_bills, 0), (rec.picks || 0) + ' picks in ' + esc(name) + ', each over its own hold') +
        tile('Beat the group\'s middle asset', pct(rec.beat_group, 0), '50% is what a coin flip would do') +
        tile('Made over bills, on average', '<span class="' + cls(rec.avg_excess) + '">' + spct(rec.avg_excess) + '</span>', 'the board expected ' + spct(rec.avg_pred) + ' per pick') +
        tile('Top-' + D.settings.top_n + ' portfolio a year', '<span class="' + cls((port.top || {}).cagr - (port.bench || {}).cagr) + '">' + pct((port.top || {}).cagr) + '</span>', 'S&P 500 ' + pct((port.bench || {}).cagr) + ' · whole group ' + pct((port.group || {}).cagr) + (port.from ? ' · ' + port.from.slice(0, 4) + ' to ' + port.to.slice(0, 4) : '')) +
        tile('Deepest fall of that portfolio', '<span class="ps-bad">' + pct((port.top || {}).max_dd, 0) + '</span>', 'S&P 500 ' + pct((port.bench || {}).max_dd, 0) + ' · volatility ' + pct((port.top || {}).vol, 0) + ' vs ' + pct((port.bench || {}).vol, 0)) +
        tile('Ranking power, 3-month hold', snum(ic3.ic, 3), 't = ' + num(ic3.t, 1) + ' · above 2 is unlikely to be luck · positive in ' + pct(ic3.positive, 0) + ' of months');
      if (window.JHStrictNote) $('rb-test-tiles').insertAdjacentHTML('beforeend', '<div style="grid-column:1/-1">' + window.JHStrictNote.html(t.strict, 'Top picks in ' + name) + '</div>');
      var cs = (H.curves || {})[S.g] || [];
      if (cs.length) {
        var series = [{ name: 'Top ' + D.settings.top_n + ' picks, rebalanced monthly', color: '#F0B429', pts: cs.map(function (r) { return [mi(r[0]), Math.log(r[1])]; }), width: 2 },
          { name: 'Whole group, equal weight', color: '#5cc8a8', pts: cs.map(function (r) { return [mi(r[0]), Math.log(r[2])]; }) },
          { name: 'S&P 500', color: '#e8e2d4', pts: cs.map(function (r) { return [mi(r[0]), Math.log(r[3])]; }), dash: true }];
        $('rb-curve-legend').innerHTML = legend(series);
        $('rb-curve').innerHTML = lineSvg(series, { fmt: function (v) { return '$' + num(Math.exp(v), Math.exp(v) < 10 ? 1 : 0); }, h: 280, label: 'top picks growth' });
        hover($('rb-curve'), $('rb-curve-tip'), function (k) { var r = cs.filter(function (x) { return mi(x[0]) === k; })[0]; return r ? '<b>' + monthName(r[0]) + '</b> top picks $' + num(r[1], 2) + ' · group $' + num(r[2], 2) + ' · S&amp;P 500 $' + num(r[3], 2) : ''; });
        var ys = yearly(cs);
        var h = '<table class="ps-t"><thead><tr><th class="l">Year</th><th>S&amp;P 500</th><th>Top picks</th><th>Difference</th><th>Whole group</th></tr></thead><tbody>';
        ys.forEach(function (y) { var d = y.top - y.bench; h += '<tr><td class="l">' + y.y + '</td><td class="' + cls(y.bench) + '">' + spct(y.bench) + '</td><td class="' + cls(y.top) + '">' + spct(y.top) + '</td><td class="' + cls(d) + '">' + snum(d * 100, 1) + ' pts</td><td class="' + cls(y.group) + '">' + spct(y.group) + '</td></tr>'; });
        $('rb-years').innerHTML = '<div class="ps-scroll" style="max-height:300px">' + h + '</tbody></table></div>';
      } else { $('rb-curve').innerHTML = '<p class="ps-note">No portfolio record.</p>'; $('rb-years').innerHTML = ''; $('rb-curve-legend').innerHTML = ''; }
      var ich = '<table class="ps-t"><thead><tr><th class="l">Hold</th><th>Months</th><th>Rank correlation</th><th>t</th><th>Positive months</th></tr></thead><tbody>';
      ['1', '3', '6', '12'].forEach(function (h) { var x = (t.ic || {})[h]; ich += '<tr><td class="l">' + h + ' mo</td>' + (x ? '<td>' + x.months + '</td><td class="' + cls(x.ic) + '">' + snum(x.ic, 3) + '</td><td class="' + (fin(x.t) && x.t >= 2 ? 'ps-good' : fin(x.t) && x.t <= -2 ? 'ps-bad' : 'ps-dim') + '">' + num(x.t, 1) + '</td><td>' + pct(x.positive, 0) + '</td>' : '<td colspan="4" class="ps-dim">too few months</td>') + '</tr>'; });
      $('rb-ic').innerHTML = ich + '</tbody></table><p class="ps-fine">0 = scores told nothing about what came next; 0.05 to 0.10 is useful for a monthly ranking. t counts overlapping holds once.</p>';
      var eh = '<table class="ps-t"><thead><tr><th class="l">Era</th><th>Picks</th><th>Beat bills</th><th>Over bills, average</th><th>Beat the group\'s middle</th></tr></thead><tbody>';
      (rec.eras || []).forEach(function (e) { eh += '<tr><td class="l">' + esc(e.era) + '</td><td>' + e.picks + '</td><td>' + pct(e.beat_bills, 0) + '</td><td class="' + cls(e.avg_excess) + '">' + spct(e.avg_excess) + '</td><td>' + pct(e.beat_group, 0) + '</td></tr>'; });
      $('rb-eras').innerHTML = eh + '</tbody></table>';
      var tops = (H.top || []).slice(-12).reverse();
      var rh = '<table class="ps-t"><thead><tr><th class="l">Month</th><th class="l">Top picks then (best first)</th></tr></thead><tbody>';
      tops.forEach(function (x) { rh += '<tr><td class="l">' + monthName(x.m) + '</td><td class="l">' + ((x.top || {})[S.g] || []).map(function (s) { return esc((H.names || {})[s] || s.replace('FF:', '')); }).join(' · ') + '</td></tr>'; });
      $('rb-recent').innerHTML = rh + '</tbody></table>';
      // plain-words verdict, good or bad
      var words = [];
      if (fin(ic3.t)) words.push(ic3.t >= 2 ? 'In ' + name.toLowerCase() + ', higher scores were followed by higher returns more often than luck would explain (3-month rank correlation ' + snum(ic3.ic, 3) + ', t ' + num(ic3.t, 1) + ').' :
        ic3.t >= 1 ? 'In ' + name.toLowerCase() + ', higher scores were followed by somewhat higher returns, but not by enough to rule out luck (t ' + num(ic3.t, 1) + ').' :
          'In ' + name.toLowerCase() + ', the scores did not reliably rank what came next (t ' + num(ic3.t, 1) + '): treat this table as a rough guide, not a forecast.');
      if (port.top && port.bench && fin(port.top.cagr)) words.push('The top-' + D.settings.top_n + ' portfolio made ' + pct(port.top.cagr) + ' a year against ' + pct(port.bench.cagr) + ' for the S&P 500, with a deepest fall of ' + pct(port.top.max_dd, 0) + ' against ' + pct(port.bench.max_dd, 0) + '.');
      if (fin(rec.avg_pred) && fin(rec.avg_excess)) words.push(rec.avg_excess < rec.avg_pred * 0.6 ? 'Picks made less than the board expected (' + spct(rec.avg_excess) + ' vs ' + spct(rec.avg_pred) + '), so read today\'s expected returns as optimistic.' : 'Picks made about what the board expected (' + spct(rec.avg_excess) + ' vs ' + spct(rec.avg_pred) + ').');
      $('rb-verdict').textContent = words.join(' ');
      compare(); weights();
    }

    // the two ranking rules side by side, for the group shown
    function compare() {
      var c = (D.compare || {})[S.g];
      if (!c) { $('rb-compare').innerHTML = ''; return; }
      var names = { '1.0': 'First method: each asset\'s own average after look-alike months', '1.1': 'Signal blend from the group\'s average', '1.2': 'Signal blend from each asset\'s own usual result' };
      var h = '<table class="ps-t"><thead><tr><th class="l">Rule</th><th>Rank power 3 mo (t)</th><th>Rank power 12 mo (t)</th><th>Top-' + D.settings.top_n + ' a year</th><th>Deepest fall</th><th>Picks beat the group\'s middle</th><th>Made / expected over bills per pick</th></tr></thead><tbody>';
      var any = null;
      ['1.2', '1.1', '1.0'].forEach(function (k) {
        var x = c[k]; if (!x) return; any = x;
        var p = x.portfolio || {}, r = x.record || {}, i3 = (x.ic || {})['3'] || {}, i12 = (x.ic || {})['12'] || {};
        h += '<tr' + (k === D.method_used ? ' class="ps-pin"' : '') + '><td class="l">' + esc(names[k]) + (k === D.method_used ? ' <span class="ps-dim">(used in the tables)</span>' : '') + '</td>' +
          '<td class="' + cls(i3.ic) + '">' + snum(i3.ic, 3) + ' (' + num(i3.t, 1) + ')</td><td class="' + cls(i12.ic) + '">' + snum(i12.ic, 3) + ' (' + num(i12.t, 1) + ')</td>' +
          '<td>' + pct((p.top || {}).cagr) + '</td><td class="ps-bad">' + pct((p.top || {}).max_dd, 0) + '</td><td>' + pct(r.beat_group, 0) + '</td><td>' + spct(r.avg_excess) + ' / ' + spct(r.avg_pred) + '</td></tr>';
      });
      if (any && any.portfolio) {
        var p0 = any.portfolio;
        h += '<tr class="ps-grp"><td class="l">Whole group, equal weight</td><td></td><td></td><td>' + pct((p0.group || {}).cagr) + '</td><td class="ps-bad">' + pct((p0.group || {}).max_dd, 0) + '</td><td></td><td></td></tr>';
        h += '<tr class="ps-grp"><td class="l">S&amp;P 500</td><td></td><td></td><td>' + pct((p0.bench || {}).cagr) + '</td><td class="ps-bad">' + pct((p0.bench || {}).max_dd, 0) + '</td><td></td><td></td></tr>';
      }
      $('rb-compare').innerHTML = h + '</tbody></table>';
    }

    // which signals the blend trusts in a regime like today's
    function weights() {
      var b = (D.blend || {})[S.g], sig = D.signals || [];
      if (!b || !blendOn()) { $('rb-weights').innerHTML = ''; return; }
      var hz = S.hz === 'best' ? '3' : S.hz, x = b[hz] || b['3'] || b[Object.keys(b)[0]];
      if (!x) { $('rb-weights').innerHTML = ''; return; }
      var w = x.weights || {}, mx = Math.max.apply(null, sig.map(function (s) { return w[s[0]] || 0; }).concat([0.01]));
      var h = '<table class="ps-t"><thead><tr><th class="l">Signal</th><th class="l">Weight in a regime like today\'s (' + hz + '-month hold)</th></tr></thead><tbody>';
      sig.slice().sort(function (a, c) { return (w[c[0]] || 0) - (w[a[0]] || 0); }).forEach(function (s) {
        var v = w[s[0]];
        h += '<tr><td class="l">' + esc(s[1]) + '</td><td class="l">' + (fin(v) ? '<span class="rb-bar" style="display:inline-block;height:9px;width:' + Math.round(v / mx * 220) + 'px;background:#F0B429;margin-right:8px;vertical-align:middle"></span>' + num(v, 3) : '<span class="ps-dim">no weight (did not help)</span>') + '</td></tr>';
      });
      h += '</tbody></table><p class="ps-fine">Weight = the signal\'s rank correlation with the next ' + hz + ' months in the look-alike months, pulled toward its record in all months. Expected skill of the blend ' + num(x.skill, 3) + '; the group\'s expected return over bills in this regime ' + spct(x.base) + ' over ' + hz + ' months; usual spread across the group ' + pct(x.spread) + '.</p>';
      $('rb-weights').innerHTML = h;
    }

    function desks() {
      var d = D.desks || [];
      $('rb-desks').innerHTML = d.length ? d.map(function (x) {
        return '<div class="ps-list"><div><b>' + esc(x.desk) + '</b><span class="ps-dim">' + esc(String(x.as_of || '').slice(0, 10)) + '</span></div>' + (x.read || []).map(function (r) { return '<div><span class="ps-dim">' + esc(r[0]) + '</span><span style="text-align:right">' + esc(r[1]) + '</span></div>'; }).join('') + '</div>';
      }).join('') : '<p class="ps-note">No other desk reads were found today.</p>';
    }

    function sources() {
      var sp = (D.sources || {}).splices || {}, fu = (D.sources || {}).fred_used || {};
      var h = '<ul class="rb-why">' + (D.method || []).map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul>';
      h += '<p class="ps-fine">Readings: FRED (' + Object.keys(fu).map(function (k) { return esc(k) + ' = ' + esc((fu[k] || []).join(' then ')); }).join('; ') + '), the S&amp;P 500 and the dollar index from Financial Modeling Prep. ';
      h += 'Prices: Financial Modeling Prep dividend-adjusted closes; industries from <a href="' + esc((D.sources || {}).french) + '" rel="noopener">Kenneth French\'s data library</a>.</p>';
      h += '<p class="ps-fine">Asset class price sources: ' + Object.keys(sp).map(function (k) { return '<b>' + esc(k) + '</b> ' + esc(sp[k]); }).join(' · ') + '</p>';
      var cov = D.coverage || {};
      h += '<p class="ps-fine">Covered: ' + GROUPS.map(function (g) { return esc(g[1]) + ' ' + (cov[g[0]] || 0); }).join(' · ') + '. Look-alikes ' + D.settings.analogs + ', at least ' + D.settings.gap_months + ' months apart; usual result weight ' + D.settings.shrink + '; at least ' + D.settings.min_analogs + ' look-alikes with an outcome to rank an asset at a hold.</p>';
      var notes = D.notes || {}, nk = Object.keys(notes);
      if (nk.length) h += '<p class="ps-fine">Gaps today: ' + nk.slice(0, 40).map(function (k) { return esc(k) + ' (' + esc(notes[k]) + ')'; }).join(', ') + (nk.length > 40 ? ' and ' + (nk.length - 40) + ' more' : '') + '.</p>';
      h += '<p class="ps-fine">Engine ' + esc(D.engine) + ' ' + esc(D.version) + ' · page ' + VERSION + '. Nothing here is advice; the board describes what happened after similar months, and history never repeats exactly.</p>';
      $('rb-sources').innerHTML = h;
    }

    function draw() {
      pillars(); readings(); history(); analogs(); groupTabs(); table(); scatter(); test(); desks(); sources();
      if (doc.documentElement) doc.documentElement.setAttribute('data-rb-ready', String((S.runs = (S.runs || 0) + 1)));
    }
    $('rb-lvl').onclick = function () { S.yoy = false; history(); };
    $('rb-yoy').onclick = function () { S.yoy = true; history(); };
    Promise.all([gj('data/regime-board.json'), gj('data/regime-board/history.json')]).then(function (x) {
      D = x[0]; H = x[1];
      var top = (D.tables.assets || []).filter(function (r) { return !r.bench && !r.avoid; }).slice(0, 3).map(function (r) { return '<b>' + esc(r.n) + '</b> (' + r.hold + ' mo)'; });
      status('Regime for <b>' + monthName(D.as_of) + '</b>. ' + D.pillars.map(function (p) { return esc(p.name) + ' ' + snum(p.z, 1); }).join(' · ') + '. ' + (top.length ? 'Best asset classes for the risk ' + (blendOn() ? 'now' : 'in look-alike months') + ': ' + top.join(', ') + '.' : ''));
      draw();
    }).catch(function (e) { status('<span class="ps-warn">Could not read the regime board (' + esc(e && e.message) + ').</span> The engine writes it every day after the close.'); });
  }

  return { VERSION: VERSION, pickRead: pickRead, yearly: yearly, annual: annual, mount: mount };
});
