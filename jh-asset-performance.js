/* jh-asset-performance.js 1.0.0 — asset performance heat maps (asset-performance.html).
   Khalid, 2026-12-16: "Create an engine that tracks all the different asset class such as gold, bitcoin, ethereum,
   sp500, top stocks and etfs performance for the day, week, month, quarter, half year and year. Make sure you use
   heatmaps for visuals."
   Reads data/asset-performance.json (justhodl-asset-performance) and data/asset-performance/history.json (month-end
   closes since December 1995). The S&P 500 is the first row of every list, leaders (best performers) come next. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var SPX = '^GSPC';
  var WIN = ['d', 'w', 'm', 'q', 'h', 'y', 'ytd'];
  var WNAME = { d: 'Day', w: 'Week', m: 'Month', q: 'Quarter', h: 'Half year', y: 'Year', ytd: 'Year to date' };
  var WSHORT = { d: '1D', w: '1W', m: '1M', q: '3M', h: '6M', y: '1Y', ytd: 'YTD' };
  var SPAN = { d: 3, w: 6, m: 10, q: 18, h: 25, y: 40, ytd: 40, hi52: 30, yr: 40, half: 25, qtr: 18, yoy: 40, day: 3 };
  var MAPS = ['stocks', 'etfs', 'crypto', 'metals', 'commod', 'world', 'sectors', 'us', 'bonds', 'fx', 'key'];
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var KEYCHIPS = ['^GSPC', 'GCUSD', 'BTCUSD', 'ETHUSD', '^NDX', 'SIUSD', 'CLUSD', 'DX-Y.NYB', 'TLT', '^RUT'];

  var D = null, H = null, A = {}, HS = {};
  var S = { win: 'd', grp: 'key', sort: 'd', dir: -1, ymode: 'yr', yoy: SPX };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function fp(v, nd) { if (!num(v)) return '—'; nd = nd == null ? (Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 10 ? 1 : 2) : nd; return (v > 0 ? '+' : '') + v.toFixed(nd) + '%'; }
  function col(v, span) {
    if (!num(v)) return '#15171c';
    if (window.JHDesign && window.JHDesign.heat) return window.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)); var a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.15 + 0.85 * a) + ')' : 'rgba(242,54,69,' + (0.15 + 0.85 * a) + ')';
  }
  function ink(bg) { return (window.JHDesign && window.JHDesign.ink && /^#/.test(bg)) ? window.JHDesign.ink(bg) : '#f2f4f7'; }
  function cellStyle(v, span) { var b = col(v, span); return 'background:' + b + ';color:' + ink(b); }

  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }

  function label(a) {
    if (!a) return '';
    if (a.k === 'stock' || a.k === 'fund') return a.s;
    if (a.k === 'coin') return a.s.replace(/USD$/, '');
    return a.n.replace(/ \((fund|fund, dollars)\)$/, '');
  }
  function chartHref(a) { return (a.k === 'stock' || a.k === 'fund') ? '/chart.html?s=' + encodeURIComponent(a.s) : null; }
  function members(gid) {
    if (gid === 'all') return D.assets.filter(function (a) { return a.s !== SPX; });
    var g = D.groups.filter(function (x) { return x.id === gid; })[0];
    return g ? g.syms.map(function (s) { return A[s]; }).filter(Boolean) : [];
  }
  function groupName(gid) { if (gid === 'all') return 'Every asset'; var g = D.groups.filter(function (x) { return x.id === gid; })[0]; return g ? g.name : gid; }
  function sorted(arr, key, dir) {
    var get = function (a) { return key === 'hi52' ? a.hi52 : (a.r || {})[key]; };
    return arr.slice().sort(function (p, q) {
      var x = get(p), y = get(q);
      if (!num(x) && !num(y)) return 0; if (!num(x)) return 1; if (!num(y)) return -1;
      return dir < 0 ? y - x : x - y;
    });
  }

  /* ---------------------------------------------------------------- tooltip */
  function tipHtml(a) {
    var rows = WIN.map(function (k) { var v = (a.r || {})[k]; return '<tr><td>' + WNAME[k] + '</td><td style="color:' + (num(v) ? (v >= 0 ? '#3fc2a5' : '#ff5c6c') : '#888') + '">' + fp(v) + '</td></tr>'; }).join('');
    return '<b>' + esc(a.n) + '</b> <span class="mut">' + esc(a.s) + '</span><br><span class="mut">last ' + esc(a.last) + ' on ' + esc(a.at) + (a.stale ? ' · stale' : '') + '</span><table>' + rows +
      '<tr><td>From 52-week high</td><td>' + fp(a.hi52) + '</td></tr></table>' + (a.cap ? '<span class="mut">market value $' + (a.cap / 1e9).toFixed(0) + 'B</span>' : a.aum ? '<span class="mut">assets $' + (a.aum / 1e9).toFixed(1) + 'B</span>' : '');
  }
  function bindTips(root) {
    var tip = $('ap-tip');
    root.querySelectorAll('[data-s]').forEach(function (el) {
      el.addEventListener('mousemove', function (e) {
        var a = A[el.getAttribute('data-s')]; if (!a) return;
        tip.innerHTML = tipHtml(a); tip.style.display = 'block';
        var x = e.clientX + 14, y = e.clientY + 14;
        if (x + 290 > window.innerWidth) x = e.clientX - 300; if (y + 260 > window.innerHeight) y = e.clientY - 250;
        tip.style.left = x + 'px'; tip.style.top = y + 'px';
      });
      el.addEventListener('mouseleave', function () { tip.style.display = 'none'; });
      el.addEventListener('click', function () { var s = el.getAttribute('data-s'); if (A[s]) { S.yoy = s; drawYoy(); var t = $('s-yoy'); if (t && t.scrollIntoView) t.scrollIntoView({ behavior: 'smooth', block: 'start' }); } });
    });
  }

  /* ---------------------------------------------------------------- controls */
  function chips(el, items, cur, onpick) {
    el.innerHTML = items.map(function (it) { return '<button type="button" class="ap-chip' + (it[0] === cur ? ' on' : '') + '" data-k="' + esc(it[0]) + '">' + esc(it[1]) + '</button>'; }).join('');
    el.querySelectorAll('button').forEach(function (b) { b.onclick = function () { onpick(b.getAttribute('data-k')); }; });
  }
  function groupItems() { return [['key', 'Key assets'], ['all', 'Every asset']].concat(D.groups.filter(function (g) { return g.id !== 'key'; }).map(function (g) { return [g.id, g.name]; })); }
  function drawControls() {
    var wins = WIN.map(function (k) { return [k, WNAME[k]]; });
    ['ap-win', 'ap-win2', 'ap-win3'].forEach(function (id) { if ($(id)) chips($(id), wins, S.win, function (k) { S.win = k; S.sort = k; S.dir = -1; drawAll(); }); });
    ['ap-grp', 'ap-grp2', 'ap-grp3'].forEach(function (id) { if ($(id)) chips($(id), groupItems(), S.grp, function (k) { S.grp = k; drawAll(); }); });
    chips($('ap-ymode'), [['yr', 'Years'], ['half', 'Half years'], ['qtr', 'Quarters']], S.ymode, function (k) { S.ymode = k; drawControls(); drawYears(); });
  }

  /* ---------------------------------------------------------------- key strip */
  function drawStrip() {
    $('ap-strip').innerHTML = KEYCHIPS.map(function (s) {
      var a = A[s]; if (!a) return '';
      var v = a.r[S.win], st = cellStyle(v, SPAN[S.win]);
      return '<div class="ap-kchip" data-s="' + esc(s) + '" style="' + st + '"><span>' + esc(s === SPX ? 'S&P 500' : label(a)) + '</span><b>' + fp(v) + '</b><i>' + WSHORT[S.win] + '</i></div>';
    }).join('');
    bindTips($('ap-strip'));
  }

  /* ---------------------------------------------------------------- the grid: assets x windows */
  function gridRow(a, bench) {
    var cells = WIN.map(function (k) { var v = a.r[k]; return '<td class="ap-c' + (k === S.sort ? ' sel' : '') + '" style="' + cellStyle(v, SPAN[k]) + '">' + fp(v) + '</td>'; }).join('');
    return '<tr class="' + (bench ? 'bench' : '') + (a.stale ? ' stale' : '') + '" data-s="' + esc(a.s) + '"><th class="ap-n"><b>' + esc(bench ? 'S&P 500' : label(a)) + '</b><span>' + esc(a.n === label(a) ? a.s : a.n) + (a.stale ? ' · stale ' + esc(a.at) : '') + '</span></th>' + cells +
      '<td class="ap-c" style="' + cellStyle(a.hi52, SPAN.hi52) + '">' + fp(a.hi52) + '</td></tr>';
  }
  function drawGrid() {
    var arr = sorted(members(S.grp), S.sort, S.dir);
    var head = '<tr><th class="ap-n">' + esc(groupName(S.grp)) + ' <span>' + arr.length + '</span></th>' + WIN.concat(['hi52']).map(function (k) {
      var on = k === S.sort; return '<th class="ap-h' + (on ? ' on' : '') + '" data-k="' + k + '">' + (k === 'hi52' ? 'From 52w high' : WNAME[k]) + (on ? (S.dir < 0 ? ' ▼' : ' ▲') : '') + '</th>';
    }).join('') + '</tr>';
    var up = arr.filter(function (a) { return num(a.r[S.sort]) && a.r[S.sort] > 0 && !a.stale; }).length;
    $('ap-grid').innerHTML = '<table class="ap-t"><thead>' + head + '</thead><tbody>' + (A[SPX] ? gridRow(A[SPX], true) : '') + arr.map(function (a) { return gridRow(a, false); }).join('') + '</tbody></table>';
    $('ap-grid-note').textContent = S.sort === 'hi52' ? 'Sorted by distance from the 52-week high, nearest first.' : up + ' of ' + arr.length + ' up over the ' + WNAME[S.sort].toLowerCase() + '. Leaders first; click a column to sort by it, again to turn the order over.';
    $('ap-grid').querySelectorAll('th.ap-h').forEach(function (th) {
      th.onclick = function () { var k = th.getAttribute('data-k'); if (S.sort === k) S.dir = -S.dir; else { S.sort = k; S.dir = -1; } drawGrid(); };
    });
    bindTips($('ap-grid').querySelector('tbody'));
  }

  /* ---------------------------------------------------------------- treemaps per group */
  function squarify(items, x, y, w, h, out) {
    if (!items.length) return;
    if (items.length === 1) { out.push({ it: items[0], x: x, y: y, w: w, h: h }); return; }
    var total = items.reduce(function (s, i) { return s + i.v; }, 0), row = [], rest = items.slice(), horiz = w >= h, side = horiz ? h : w;
    function worst(r) { var s = r.reduce(function (a, b) { return a + b.v; }, 0), sw = s / total * (horiz ? w : h), m = 0; r.forEach(function (it) { var l = it.v / s * side; m = Math.max(m, sw / l, l / sw); }); return m; }
    while (rest.length) { var cand = row.concat([rest[0]]); if (!row.length || worst(cand) <= worst(row)) { row = cand; rest.shift(); } else break; }
    var s = row.reduce(function (a, b) { return a + b.v; }, 0), f = s / total;
    if (horiz) { var rw = w * f, cy = y; row.forEach(function (it) { var ih = h * it.v / s; out.push({ it: it, x: x, y: cy, w: rw, h: ih }); cy += ih; }); squarify(rest, x + rw, y, w - rw, h, out); }
    else { var rh = h * f, cx = x; row.forEach(function (it) { var iw = w * it.v / s; out.push({ it: it, x: cx, y: y, w: iw, h: rh }); cx += iw; }); squarify(rest, x, y + rh, w, h - rh, out); }
  }
  function drawMaps() {
    var spx = A[SPX], sv = spx ? spx.r[S.win] : null;
    var html = MAPS.map(function (gid) {
      var g = D.groups.filter(function (x) { return x.id === gid; })[0]; if (!g) return '';
      var arr = members(gid); if (!arr.length) return '';
      var up = arr.filter(function (a) { return num(a.r[S.win]) && a.r[S.win] > 0 && !a.stale; }).length;
      var med = (g.median || {})[S.win];
      return '<div class="ap-mapcard' + (gid === 'stocks' || gid === 'etfs' ? ' wide' : '') + '" data-g="' + gid + '"><div class="ap-maphead"><b>' + esc(g.name) + '</b>' +
        '<span class="ap-bm" style="' + cellStyle(sv, SPAN[S.win]) + '">S&amp;P 500 ' + fp(sv) + '</span>' +
        '<span class="mut">' + up + ' of ' + arr.length + ' up · median ' + fp(med) + '</span></div><div class="ap-map" id="map-' + gid + '"></div></div>';
    }).join('');
    $('ap-maps').innerHTML = html;
    MAPS.forEach(function (gid) {
      var el = $('map-' + gid); if (!el) return;
      var arr = members(gid), sized = gid === 'stocks' || gid === 'etfs';
      var items = arr.map(function (a) { var v = a.r[S.win]; return { a: a, v: sized ? Math.max(a.cap || a.aum || 1e9, 1e8) : 1, r: v }; });
      items.sort(sized ? function (p, q) { return q.v - p.v; } : function (p, q) { return (num(q.r) ? q.r : -1e9) - (num(p.r) ? p.r : -1e9); });
      var W = el.clientWidth || 600, Hh = el.clientHeight || 320, out = [];
      squarify(items, 0, 0, W, Hh, out);
      el.innerHTML = out.map(function (o) {
        var a = o.it.a, v = o.it.r, st = cellStyle(v, SPAN[S.win]), area = o.w * o.h, fs = Math.max(9, Math.min(20, Math.sqrt(area) / 4.6));
        /* the whole name fits its tile: smaller letters, then two lines, and only then a cut */
        var nm = String(label(a)), one = (o.w - 6) / (nm.length * 0.61), two = (o.w - 6) / (Math.max.apply(null, nm.split(' ').map(function (q) { return q.length; })) * 0.61), wrap = one < Math.min(fs, 10) && nm.indexOf(' ') > 0 && o.h > 36 && two > one;
        fs = Math.max(8, Math.min(fs, wrap ? Math.min(two, (o.h - 14) / (nm.split(' ').length * 1.15)) : one)); if ((wrap ? two : one) < 8) nm = nm.slice(0, Math.max(2, Math.floor((o.w - 6) / 4.9) - 1)) + '\u2026';
        var showT = o.w > 28 && o.h > 16, showV = o.w > 40 && o.h > 30;
        return '<div class="ap-tile' + (a.stale ? ' stale' : '') + '" data-s="' + esc(a.s) + '" style="left:' + o.x.toFixed(1) + 'px;top:' + o.y.toFixed(1) + 'px;width:' + o.w.toFixed(1) + 'px;height:' + o.h.toFixed(1) + 'px;' + st + '">' +
          (showT ? '<b style="font-size:' + fs.toFixed(1) + 'px' + (wrap ? ';white-space:normal' : '') + '">' + esc(nm) + '</b>' : '') + (showV ? '<span style="font-size:' + Math.max(9, fs * 0.66).toFixed(0) + 'px">' + fp(v) + '</span>' : '') + '</div>';
      }).join('');
      bindTips(el);
    });
  }

  /* ---------------------------------------------------------------- leaders and laggards */
  function drawLeaders() {
    var L = (D.leaders || {})[S.win] || { best: [], worst: [] }, spx = A[SPX];
    function list(title, rows) {
      var bench = spx ? '<div class="ap-lrow bench" data-s="' + SPX + '"><em>—</em><b>S&amp;P 500</b><span>benchmark</span><i style="' + cellStyle(spx.r[S.win], SPAN[S.win]) + '">' + fp(spx.r[S.win]) + '</i></div>' : '';
      return '<div class="ap-lcol"><h3>' + title + '</h3>' + bench + rows.map(function (x, i) {
        var a = A[x.s] || x; return '<div class="ap-lrow" data-s="' + esc(x.s) + '"><em>' + (i + 1) + '</em><b>' + esc(label(a)) + '</b><span>' + esc(groupName(x.g)) + ' · ' + esc(a.n) + '</span><i style="' + cellStyle(x.v, SPAN[S.win]) + '">' + fp(x.v) + '</i></div>';
      }).join('') + '</div>';
    }
    $('ap-leaders').innerHTML = list('Leaders · ' + WNAME[S.win].toLowerCase(), L.best) + list('Laggards · ' + WNAME[S.win].toLowerCase(), L.worst);
    $('ap-lead-note').textContent = (L.up || 0) + ' of ' + (L.count || 0) + ' assets up over the ' + WNAME[S.win].toLowerCase() + ' (each asset counted once).';
    bindTips($('ap-leaders'));
  }

  /* ---------------------------------------------------------------- the last 21 sessions */
  function drawDays() {
    var ses = D.sessions || [], arr = [A[SPX]].concat(sorted(members(S.grp), 'd', -1)).filter(Boolean);
    var idx = []; for (var i = ses.length - 1; i >= 1; i--) idx.push(i);
    var head = '<tr><th class="ap-n">' + esc(groupName(S.grp)) + '</th>' + idx.map(function (i) { var d = new Date(ses[i] + 'T12:00:00Z'); return '<th>' + MON[d.getUTCMonth()] + ' ' + d.getUTCDate() + '</th>'; }).join('') + '</tr>';
    var body = arr.map(function (a, n) {
      var rc = a.rc || [];
      return '<tr class="' + (n === 0 ? 'bench' : '') + '" data-s="' + esc(a.s) + '"><th class="ap-n"><b>' + esc(n === 0 ? 'S&P 500' : label(a)) + '</b></th>' + idx.map(function (i) {
        var v = num(rc[i]) && num(rc[i - 1]) && rc[i - 1] ? (rc[i] / rc[i - 1] - 1) * 100 : null;
        return '<td class="ap-c" style="' + cellStyle(v, SPAN.day) + '">' + fp(v, 1) + '</td>';
      }).join('') + '</tr>';
    }).join('');
    $('ap-days').innerHTML = '<table class="ap-t sm"><thead>' + head + '</thead><tbody>' + body + '</tbody></table>';
    bindTips($('ap-days').querySelector('tbody'));
  }

  /* ---------------------------------------------------------------- history: years, halves, quarters */
  function hval(h, y, m) { var fy = +h.from.slice(0, 4), fm = +h.from.slice(5, 7), i = (y - fy) * 12 + (m - fm); return i >= 0 && i < h.c.length ? h.c[i] : null; }
  function hlast(h) { var fy = +h.from.slice(0, 4), fm = +h.from.slice(5, 7), n = h.c.length - 1 + fm - 1; return { y: fy + Math.floor(n / 12), m: n % 12 + 1 }; }
  function periods(mode, lastY, lastM) {
    var out = [], y, m;
    if (mode === 'yr') { for (y = lastY; y >= 1996; y--) out.push({ k: String(y) + (y === lastY ? ' YTD' : ''), y0: y - 1, m0: 12, y1: y, m1: y === lastY ? lastM : 12 }); }
    else {
      var step = mode === 'half' ? 6 : 3, endM = Math.ceil(lastM / step) * step; y = lastY; m = endM;
      while (y >= 1996 && out.length < (mode === 'half' ? 62 : 48)) {
        var py = m - step <= 0 ? y - 1 : y, pm = m - step <= 0 ? m - step + 12 : m - step, part = y === lastY && m === endM && lastM !== endM;
        out.push({ k: (mode === 'half' ? (m <= 6 ? 'H1 ' : 'H2 ') : 'Q' + (m / 3) + ' ') + y + (part ? ' so far' : ''), y0: py, m0: pm, y1: y, m1: part ? lastM : m });
        y = py; m = pm;
      }
    }
    return out;
  }
  function drawYears() {
    if (!H) { $('ap-years').innerHTML = '<p class="mut">Reading the history…</p>'; return; }
    var spxH = HS[SPX]; if (!spxH) return;
    var L = hlast(spxH), ps = periods(S.ymode, L.y, L.m);
    function ret(h, p) { var a = hval(h, p.y1, p.m1), b = hval(h, p.y0, p.m0); return num(a) && num(b) && b ? (a / b - 1) * 100 : null; }
    var arr = members(S.grp).filter(function (a) { return HS[a.s]; });
    arr.sort(function (p, q) { var x = ret(HS[p.s], ps[0]), y = ret(HS[q.s], ps[0]); return (num(y) ? y : -1e9) - (num(x) ? x : -1e9); });
    arr = [A[SPX]].concat(arr);
    var head = '<tr><th class="ap-n">' + esc(groupName(S.grp)) + '</th>' + ps.map(function (p) { return '<th>' + esc(p.k) + '</th>'; }).join('') + '</tr>';
    var body = arr.map(function (a, n) {
      var h = HS[a.s];
      return '<tr class="' + (n === 0 ? 'bench' : '') + '" data-s="' + esc(a.s) + '"><th class="ap-n"><b>' + esc(n === 0 ? 'S&P 500' : label(a)) + '</b></th>' + ps.map(function (p) { var v = ret(h, p); return '<td class="ap-c" style="' + cellStyle(v, SPAN[S.ymode]) + '">' + (num(v) ? fp(v, Math.abs(v) >= 10 ? 0 : 1) : '') + '</td>'; }).join('') + '</tr>';
    }).join('');
    $('ap-years').innerHTML = '<table class="ap-t sm"><thead>' + head + '</thead><tbody>' + body + '</tbody></table>';
    bindTips($('ap-years').querySelector('tbody'));
  }

  /* ---------------------------------------------------------------- year-over-year change of one asset */
  function drawYoy() {
    var sel = $('ap-yoy-sel');
    if (sel && !sel.options.length) {
      sel.innerHTML = D.assets.map(function (a) { return '<option value="' + esc(a.s) + '">' + esc(label(a) === a.n ? a.n : label(a) + ' · ' + a.n) + '</option>'; }).join('');
      sel.onchange = function () { S.yoy = sel.value; drawYoy(); };
    }
    if (sel) sel.value = S.yoy;
    var a = A[S.yoy], h = HS[S.yoy];
    if (!H) { $('ap-yoy').innerHTML = '<p class="mut">Reading the history…</p>'; return; }
    if (!a || !h) { $('ap-yoy').innerHTML = '<p class="mut">No monthly history for this asset.</p>'; return; }
    var fy = +h.from.slice(0, 4), fm = +h.from.slice(5, 7), pts = [];
    for (var i = 12; i < h.c.length; i++) { var n = i + fm - 1; if (num(h.c[i]) && num(h.c[i - 12]) && h.c[i - 12]) pts.push({ y: fy + Math.floor(n / 12), m: n % 12 + 1, v: (h.c[i] / h.c[i - 12] - 1) * 100 }); }
    if (!pts.length) { $('ap-yoy').innerHTML = '<p class="mut">Less than a year of history.</p>'; return; }
    var by = {}; pts.forEach(function (p) { (by[p.y] = by[p.y] || {})[p.m] = p.v; });
    var ys = Object.keys(by).map(Number).sort(function (p, q) { return q - p; });
    var grid = '<table class="ap-t sm yoy"><thead><tr><th class="ap-n">Year</th>' + MON.map(function (m) { return '<th>' + m + '</th>'; }).join('') + '</tr></thead><tbody>' + ys.map(function (y) {
      return '<tr><th class="ap-n"><b>' + y + '</b></th>' + MON.map(function (_, k) { var v = by[y][k + 1]; return '<td class="ap-c" style="' + cellStyle(v, SPAN.yoy) + '">' + (num(v) ? fp(v, 0) : '') + '</td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table>';
    // turns: months where the 12-month change crossed zero
    var turns = []; for (var j = 1; j < pts.length; j++) if ((pts[j - 1].v < 0) !== (pts[j].v < 0)) turns.push(pts[j]);
    var now = pts[pts.length - 1], lastTurn = turns[turns.length - 1];
    var read = 'Now ' + fp(now.v) + ' over 12 months (' + MON[now.m - 1] + ' ' + now.y + ')' + (lastTurn ? '; it last turned ' + (lastTurn.v >= 0 ? 'up' : 'down') + ' in ' + MON[lastTurn.m - 1] + ' ' + lastTurn.y : '') + '.';
    $('ap-yoy').innerHTML = '<p class="ap-read"><b>' + esc(a.s === SPX ? 'S&P 500' : a.n) + '</b> · ' + esc(read) + (chartHref(a) ? ' <a href="' + chartHref(a) + '">open chart</a>' : '') + '</p>' + yoyChart(pts, turns) + '<div class="ap-scroll">' + grid + '</div>';
  }
  function yoyChart(pts, turns) {
    var W = 1000, Hh = 230, pl = 44, pr = 10, pt = 10, pb = 22;
    var vs = pts.map(function (p) { return p.v; }), lo = Math.min(0, Math.min.apply(null, vs)), hi = Math.max(0, Math.max.apply(null, vs));
    var t0 = pts[0].y + (pts[0].m - 1) / 12, t1 = pts[pts.length - 1].y + (pts[pts.length - 1].m - 1) / 12;
    function X(p) { return pl + ((p.y + (p.m - 1) / 12) - t0) / Math.max(t1 - t0, 0.1) * (W - pl - pr); }
    function Y(v) { return pt + (hi - v) / Math.max(hi - lo, 1) * (Hh - pt - pb); }
    var z = Y(0), d = pts.map(function (p, i) { return (i ? 'L' : 'M') + X(p).toFixed(1) + ' ' + Y(p.v).toFixed(1); }).join('');
    var area = d + 'L' + X(pts[pts.length - 1]).toFixed(1) + ' ' + z.toFixed(1) + 'L' + X(pts[0]).toFixed(1) + ' ' + z.toFixed(1) + 'Z';
    var ticks = [], step = (hi - lo) > 150 ? 50 : (hi - lo) > 60 ? 20 : 10;
    for (var v = Math.ceil(lo / step) * step; v <= hi; v += step) ticks.push(v);
    var yrs = []; for (var y = Math.ceil(t0); y <= t1; y++) if (y % 5 === 0) yrs.push(y);
    return '<svg class="ap-svg" viewBox="0 0 ' + W + ' ' + Hh + '" preserveAspectRatio="none" role="img" aria-label="12-month change since ' + pts[0].y + '">' +
      '<defs><clipPath id="apUp"><rect x="0" y="0" width="' + W + '" height="' + z.toFixed(1) + '"/></clipPath><clipPath id="apDn"><rect x="0" y="' + z.toFixed(1) + '" width="' + W + '" height="' + (Hh - z).toFixed(1) + '"/></clipPath></defs>' +
      ticks.map(function (v) { return '<line x1="' + pl + '" x2="' + (W - pr) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" class="g"/><text x="' + (pl - 5) + '" y="' + (Y(v) + 3).toFixed(1) + '" text-anchor="end">' + (v > 0 ? '+' : '') + v + '%</text>'; }).join('') +
      yrs.map(function (y) { var x = X({ y: y, m: 1 }); return '<text x="' + x.toFixed(1) + '" y="' + (Hh - 6) + '" text-anchor="middle">' + y + '</text>'; }).join('') +
      '<path d="' + area + '" fill="rgba(34,171,148,.35)" clip-path="url(#apUp)"/><path d="' + area + '" fill="rgba(242,54,69,.35)" clip-path="url(#apDn)"/>' +
      '<line x1="' + pl + '" x2="' + (W - pr) + '" y1="' + z.toFixed(1) + '" y2="' + z.toFixed(1) + '" class="z"/><path d="' + d + '" class="ln"/>' +
      turns.map(function (p) { return '<circle cx="' + X(p).toFixed(1) + '" cy="' + z.toFixed(1) + '" r="3" class="' + (p.v >= 0 ? 'tu' : 'td') + '"/>'; }).join('') + '</svg>';
  }

  /* ---------------------------------------------------------------- method */
  function drawMethod() {
    var c = D.coverage || {};
    $('ap-method').innerHTML = '<ul>' + (D.method || []).map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul>' +
      '<p class="mut">Source: <a href="' + esc(D.source && D.source.url) + '" rel="noopener">' + esc(D.source && D.source.name) + '</a> · ' + (c.read || 0) + ' of ' + (c.symbols || 0) + ' symbols read' +
      (c.left_out && c.left_out.length ? ' · not served: ' + esc(c.left_out.join(', ')) : '') + (c.stale && c.stale.length ? ' · stale: ' + esc(c.stale.join(', ')) : '') +
      ' · engine ' + esc(D.engine) + ' ' + esc(D.version) + ', written ' + esc(D.generated_at) + '.</p>';
  }

  function drawAll() { drawControls(); drawStrip(); drawGrid(); drawMaps(); drawLeaders(); drawDays(); drawYears(); }

  function start() {
    gj('data/asset-performance.json').then(function (doc) {
      if (!doc || !doc.assets) { $('ap-status').textContent = 'The first run of the engine is pending; this page fills in after it.'; return; }
      D = doc; D.assets.forEach(function (a) { A[a.s] = a; });
      if (location.hash && /^#a=/.test(location.hash)) { var s = decodeURIComponent(location.hash.slice(3)); if (A[s]) S.yoy = s; }
      var d = new Date(D.as_of + 'T12:00:00Z');
      $('ap-status').textContent = 'Closes to ' + d.toLocaleDateString(undefined, { weekday: 'short', month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' }) + ' · ' + D.assets.length + ' assets · updated daily after the US close';
      drawAll(); drawYoy(); drawMethod();
      var rt; window.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(drawMaps, 200); });
      gj('data/asset-performance/history.json').then(function (h) {
        H = h || { rows: [] }; (H.rows || []).forEach(function (r) { HS[r.s] = r; });
        drawYears(); drawYoy();
      });
    });
  }
  window.JHAssetPerformance = { version: '1.0.0', state: S, periods: periods, hval: hval };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
