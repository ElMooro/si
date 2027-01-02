/* jh-momentum-visuals.js 1.0.0 — visuals for momentum.html
 * Section #mv (data-jh-own-order, so jh-leaders-first leaves its rows alone):
 *   1. S&P 500 tiles (1D..1Y) and member breadth from data/momentum-map.json
 *   2. Rotation map: every S&P 500 member, 3-month vs 1-month return against the S&P 500
 *      (Leading / Weakening / Lagging / Improving), dot size = market value, sector chips
 *   3. Sector board: S&P 500 row first, then sectors by median momentum rank (heat cells)
 *   4. S&P 500 momentum since 1996: 12-month change (year over year), 12-1 momentum, price (log)
 * Pure helpers on window.JHMomentumVisuals for tests.
 */
(function () {
  'use strict';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var MAP_URLS = ['/data/momentum-map.json', 'https://justhodl.ai/data/momentum-map.json'];
  var GREEN = '#39ff14', RED = '#ff1744', AMBER = '#ffc400', CYAN = '#00d4ff';
  var QUAD = {
    lead: { n: 'Leading', c: GREEN, d: 'beating the S&P 500 over 3 months and still beating it this month' },
    weak: { n: 'Weakening', c: AMBER, d: 'beat the S&P 500 over 3 months but trailing it this month' },
    lag: { n: 'Lagging', c: RED, d: 'trailing the S&P 500 over 3 months and this month' },
    imp: { n: 'Improving', c: CYAN, d: 'trailed over 3 months but beating the S&P 500 this month' }
  };
  var QORDER = ['lead', 'imp', 'weak', 'lag'];

  /* ---------- pure helpers ---------- */
  function num(v) { v = Number(v); return isFinite(v) ? v : null; }
  function median(a) {
    a = a.filter(function (x) { return x != null && isFinite(x); }).sort(function (x, y) { return x - y; });
    if (!a.length) return null;
    var m = a.length >> 1; return a.length % 2 ? a[m] : (a[m - 1] + a[m]) / 2;
  }
  function quadrant(x63, x21) {
    if (x63 == null || x21 == null) return null;
    if (x63 >= 0) return x21 >= 0 ? 'lead' : 'weak';
    return x21 >= 0 ? 'imp' : 'lag';
  }
  function members(D) {
    return ((D && D.tiles) || []).filter(function (t) { return t && t.sp && t.k === 's' && !t.stale; });
  }
  function rowStats(name, list) {
    var n = list.length;
    function pct(f) { return n ? Math.round(1000 * list.filter(f).length / n) / 10 : null; }
    return {
      name: name, n: n,
      rank: median(list.map(function (t) { return num(t.rs); })),
      strong: pct(function (t) { return num(t.rs) != null && t.rs >= 80; }),
      weak: pct(function (t) { return num(t.rs) != null && t.rs <= 20; }),
      m1: median(list.map(function (t) { return num(t.x21); })),
      m3: median(list.map(function (t) { return num(t.x63); })),
      m6: median(list.map(function (t) { return num(t.x126); })),
      above: pct(function (t) { return t.ma === 3; }),
      cap: list.reduce(function (s, t) { return s + (num(t.sz) || 0); }, 0)
    };
  }
  /* S&P 500 row first, then sectors by median rank, strongest first */
  function sectorBoard(D) {
    var m = members(D), by = {};
    m.forEach(function (t) { var g = t.g1 || 'Other'; (by[g] = by[g] || []).push(t); });
    var rows = Object.keys(by).map(function (g) { return rowStats(g, by[g]); });
    rows.sort(function (a, b) { return (b.rank == null ? -1 : b.rank) - (a.rank == null ? -1 : a.rank) || b.cap - a.cap; });
    var sp = rowStats('S&P 500', m); sp.bench = true;
    return [sp].concat(rows);
  }
  function quadCounts(list) {
    var c = { lead: 0, weak: 0, lag: 0, imp: 0 };
    list.forEach(function (t) { var q = quadrant(num(t.x63), num(t.x21)); if (q) c[q]++; });
    return c;
  }
  /* last close of each month */
  function monthly(bars) {
    var out = [];
    (bars || []).forEach(function (b) {
      var k = b.d.slice(0, 7);
      if (out.length && out[out.length - 1].m === k) out[out.length - 1] = { m: k, d: b.d, c: b.c };
      else out.push({ m: k, d: b.d, c: b.c });
    });
    return out;
  }
  /* yoy: 12-month change %, mom: 12-1 momentum % (12 months back to 1 month back) */
  function momSeries(mon) {
    var out = [];
    for (var i = 12; i < mon.length; i++) {
      out.push({
        m: mon[i].m, c: mon[i].c,
        yoy: (mon[i].c / mon[i - 12].c - 1) * 100,
        mom: (mon[i - 1].c / mon[i - 12].c - 1) * 100
      });
    }
    return out;
  }
  /* months when 12-1 momentum crossed below zero (after being above) */
  function turns(series) {
    var t = [];
    for (var i = 1; i < series.length; i++) {
      var a = series[i - 1].mom, b = series[i].mom;
      if (a >= 0 && b < 0) t.push({ m: series[i].m, dir: 'off' });
      else if (a < 0 && b >= 0) t.push({ m: series[i].m, dir: 'on' });
    }
    return t;
  }

  /* ---------- page ---------- */
  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function pc(v, dp) { return v == null ? '–' : (v > 0 ? '+' : '') + v.toFixed(dp == null ? 1 : dp) + '%'; }
  function heat(v, span) {
    if (v == null) return '';
    var a = Math.min(1, Math.abs(v) / (span || 10)), g = v >= 0;
    return 'background:rgba(' + (g ? '57,255,20,' : '255,23,68,') + (0.10 + 0.55 * a).toFixed(2) + ');color:' + (a > 0.6 ? '#000' : '#e9eef7');
  }
  function rankHeat(v) { return v == null ? '' : heat(v - 50, 40); }

  var CSS = [
    '#mv{margin:0 0 34px}',
    '#mv h2{font-family:var(--display,Georgia,serif);font-size:24px;font-weight:600;margin:0 0 4px}',
    '#mv .mv-sub{color:var(--t3,#6f7b91);font-size:13px;margin:0 0 12px}',
    '#mv .mv-card{background:var(--bg1,#0f131a);border:1px solid var(--brd,#1c2433);border-radius:8px;padding:14px;margin-bottom:22px}',
    '#mv .mv-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(118px,1fr));gap:8px;margin-bottom:14px}',
    '#mv .mv-tile{background:var(--bg2,#141a23);border:1px solid var(--brd,#1c2433);border-radius:6px;padding:8px 10px}',
    '#mv .mv-tile b{display:block;font-family:var(--mono,monospace);font-size:11px;color:var(--t3,#6f7b91);font-weight:500;text-transform:uppercase;letter-spacing:.6px}',
    '#mv .mv-tile span{font-family:var(--mono,monospace);font-size:19px;font-weight:600}',
    '#mv .mv-tile i{display:block;font-style:normal;font-size:11px;color:var(--t3,#6f7b91)}',
    '#mv .up{color:' + GREEN + '}#mv .dn{color:' + RED + '}',
    '#mv .mv-chips{display:flex;flex-wrap:wrap;gap:6px;margin:0 0 10px}',
    '#mv .mv-chip{font-family:var(--mono,monospace);font-size:11px;padding:5px 9px;border:1px solid var(--brd2,#2a3548);border-radius:4px;background:var(--bg2,#141a23);color:var(--t2,#a8b3c7);cursor:pointer}',
    '#mv .mv-chip.on{background:#ff7a18;border-color:#ff7a18;color:#000}',
    '#mv .mv-legend{display:flex;flex-wrap:wrap;gap:6px 16px;font-size:12px;color:var(--t2,#a8b3c7);margin:8px 0 0}',
    '#mv .mv-legend em{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:5px;vertical-align:middle}',
    '#mv .mv-plot{position:relative}#mv svg{display:block;width:100%;height:auto}',
    '#mv .mv-tip{position:absolute;pointer-events:none;background:#000;border:1px solid var(--brd2,#2a3548);border-radius:6px;padding:7px 9px;font-size:12px;line-height:1.45;min-width:170px;z-index:5;display:none}',
    '#mv .mv-tip b{font-family:var(--mono,monospace)}',
    '#mv table.mv-tbl{width:100%;border-collapse:collapse;font-size:13px}',
    '#mv .mv-tbl th{font-family:var(--mono,monospace);font-size:11px;color:var(--t3,#6f7b91);font-weight:500;text-align:right;padding:6px 8px;border-bottom:1px solid var(--brd2,#2a3548);white-space:nowrap}',
    '#mv .mv-tbl th:first-child,#mv .mv-tbl td:first-child{text-align:left}',
    '#mv .mv-tbl td{padding:6px 8px;text-align:right;border-bottom:1px solid var(--brd,#1c2433);font-family:var(--mono,monospace);white-space:nowrap}',
    '#mv .mv-tbl tr.bench td{background:rgba(255,122,24,.08);font-weight:600}',
    '#mv .mv-tbl tr[data-sec]{cursor:pointer}#mv .mv-tbl tr[data-sec]:hover td:first-child{color:#ff7a18}',
    '#mv .mv-bar{display:inline-block;height:8px;border-radius:2px;vertical-align:middle;margin-right:6px}',
    '#mv .mv-scroll{overflow-x:auto}',
    '#mv .mv-read{font-size:13px;color:var(--t2,#a8b3c7);margin:8px 0 0}',
    '@media(max-width:640px){#mv .mv-tile span{font-size:16px}#mv .mv-tbl{font-size:12px}#mv .mv-tbl .wide{display:none}}'
  ].join('');

  var S = { D: null, sec: null, hist: null, view: 'yoy', hover: null };

  function shell(host) {
    if (!$('mv-css')) { var st = document.createElement('style'); st.id = 'mv-css'; st.textContent = CSS; document.head.appendChild(st); }
    host.innerHTML =
      '<h2>Where the momentum is</h2>' +
      '<p class="mv-sub">Every S&amp;P 500 member from the momentum map, read against the index itself. <span id="mv-asof"></span></p>' +
      '<div id="mv-tiles" class="mv-tiles"></div>' +
      '<div class="mv-card"><h2 style="font-size:19px">Rotation map</h2>' +
      '<p class="mv-sub">Across: return minus the S&amp;P 500 over 3 months. Up: over the last month. Dot size is market value. Hover a dot for the stock, click to open its chart.</p>' +
      '<div id="mv-chips" class="mv-chips"></div><div class="mv-plot" id="mv-plot"></div><div id="mv-legend" class="mv-legend"></div></div>' +
      '<div class="mv-card"><h2 style="font-size:19px">Sectors</h2>' +
      '<p class="mv-sub">S&amp;P 500 members only, medians per sector, strongest first. Rank 0 to 100 is the momentum desk\'s composite. Click a sector to show only it on the map.</p>' +
      '<div class="mv-scroll" id="mv-sec"></div></div>' +
      '<div class="mv-card"><h2 style="font-size:19px">S&amp;P 500 momentum since 1996</h2>' +
      '<p class="mv-sub">Month-end closes of SPY. Shaded months are when 12-1 momentum was below zero, the classic sign that the trend has turned.</p>' +
      '<div class="mv-chips" id="mv-hv"></div><div class="mv-plot" id="mv-hist"><p class="mv-sub">Reading S&amp;P 500 price history…</p></div><p class="mv-read" id="mv-hread"></p></div>';
  }

  function tiles() {
    var D = S.D, b = D.benchmark || {}, m = members(D), q = quadCounts(m), st = rowStats('S&P 500', m);
    var t = [['Today', b.d], ['1 week', b.w], ['1 month', b.m], ['3 months', b.q], ['6 months', b.h], ['1 year', b.y]].map(function (x) {
      return '<div class="mv-tile"><b>S&amp;P 500 ' + x[0] + '</b><span class="' + (x[1] >= 0 ? 'up' : 'dn') + '">' + pc(num(x[1]), 2) + '</span></div>';
    });
    t.push('<div class="mv-tile"><b>Above 50 &amp; 200-day</b><span>' + (st.above == null ? '–' : st.above.toFixed(0) + '%') + '</span><i>of ' + m.length + ' members</i></div>');
    t.push('<div class="mv-tile"><b>Leading now</b><span class="up">' + q.lead + '</span><i>' + q.lag + ' lagging</i></div>');
    t.push('<div class="mv-tile"><b>Median rank</b><span>' + (st.rank == null ? '–' : st.rank.toFixed(0)) + '</span><i>' + (st.strong == null ? '' : st.strong.toFixed(0) + '% rank 80+') + '</i></div>');
    $('mv-tiles').innerHTML = t.join('');
    var asof = D.as_of || (D.generated_at || '').slice(0, 10);
    $('mv-asof').textContent = asof ? 'Closes of ' + asof + '.' : '';
  }

  function chips() {
    var secs = sectorBoard(S.D).slice(1).map(function (r) { return r.name; });
    $('mv-chips').innerHTML = ['<span class="mv-chip' + (S.sec ? '' : ' on') + '" data-sec="">All sectors</span>'].concat(secs.map(function (s) {
      return '<span class="mv-chip' + (S.sec === s ? ' on' : '') + '" data-sec="' + esc(s) + '">' + esc(s) + '</span>';
    })).join('');
  }

  function scatter() {
    var all = members(S.D).filter(function (t) { return num(t.x63) != null && num(t.x21) != null; });
    var list = S.sec ? all.filter(function (t) { return t.g1 === S.sec; }) : all;
    var W = 900, H = 520, L = 48, R = 14, T = 14, B = 36;
    function clip(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }
    /* axis span from the 3rd to 97th percentile so a few outliers don't squash the rest */
    function span(key) {
      var v = all.map(function (t) { return Math.abs(t[key]); }).sort(function (a, b) { return a - b; });
      var p = v[Math.floor(v.length * 0.97)] || 10; return Math.max(5, Math.ceil(p / 5) * 5);
    }
    var sx = span('x63'), sy = span('x21');
    function X(v) { return L + (clip(v, -sx, sx) + sx) / (2 * sx) * (W - L - R); }
    function Y(v) { return T + (sy - clip(v, -sy, sy)) / (2 * sy) * (H - T - B); }
    var maxSz = Math.max.apply(null, all.map(function (t) { return num(t.sz) || 1; }));
    function rad(t) { return 2.5 + 13 * Math.sqrt((num(t.sz) || 1) / maxSz); }
    var g = [];
    /* quadrant shading and labels */
    var x0 = X(0), y0 = Y(0);
    g.push('<rect x="' + x0 + '" y="' + T + '" width="' + (W - R - x0) + '" height="' + (y0 - T) + '" fill="rgba(57,255,20,.05)"/>');
    g.push('<rect x="' + L + '" y="' + y0 + '" width="' + (x0 - L) + '" height="' + (H - B - y0) + '" fill="rgba(255,23,68,.05)"/>');
    [['lead', W - R - 8, T + 16, 'end'], ['imp', L + 8, T + 16, 'start'], ['weak', W - R - 8, H - B - 8, 'end'], ['lag', L + 8, H - B - 8, 'start']].forEach(function (q) {
      g.push('<text x="' + q[1] + '" y="' + q[2] + '" fill="' + QUAD[q[0]].c + '" font-size="14" font-weight="700" text-anchor="' + q[3] + '" font-family="IBM Plex Mono,monospace" opacity=".85">' + QUAD[q[0]].n.toUpperCase() + '</text>');
    });
    /* grid */
    [-1, -0.5, 0.5, 1].forEach(function (f) {
      var vx = f * sx, vy = f * sy;
      g.push('<line x1="' + X(vx) + '" y1="' + T + '" x2="' + X(vx) + '" y2="' + (H - B) + '" stroke="#1c2433"/>');
      g.push('<text x="' + X(vx) + '" y="' + (H - B + 14) + '" fill="#6f7b91" font-size="11" text-anchor="middle">' + pc(vx, 0) + '</text>');
      g.push('<line x1="' + L + '" y1="' + Y(vy) + '" x2="' + (W - R) + '" y2="' + Y(vy) + '" stroke="#1c2433"/>');
      g.push('<text x="' + (L - 5) + '" y="' + (Y(vy) + 4) + '" fill="#6f7b91" font-size="11" text-anchor="end">' + pc(vy, 0) + '</text>');
    });
    g.push('<line x1="' + x0 + '" y1="' + T + '" x2="' + x0 + '" y2="' + (H - B) + '" stroke="#475064" stroke-width="1.2"/>');
    g.push('<line x1="' + L + '" y1="' + y0 + '" x2="' + (W - R) + '" y2="' + y0 + '" stroke="#475064" stroke-width="1.2"/>');
    g.push('<text x="' + ((W + L) / 2) + '" y="' + (H - 4) + '" fill="#a8b3c7" font-size="12" text-anchor="middle">3 months vs S&amp;P 500 →</text>');
    g.push('<text x="12" y="' + ((H - B + T) / 2) + '" fill="#a8b3c7" font-size="12" text-anchor="middle" transform="rotate(-90 12 ' + ((H - B + T) / 2) + ')">1 month vs S&amp;P 500 →</text>');
    /* dots, small first so large stay clickable on top */
    var dots = list.slice().sort(function (a, b) { return (num(a.sz) || 0) - (num(b.sz) || 0); });
    dots.forEach(function (t) {
      var q = quadrant(t.x63, t.x21);
      g.push('<circle data-t="' + esc(t.t) + '" cx="' + X(t.x63).toFixed(1) + '" cy="' + Y(t.x21).toFixed(1) + '" r="' + rad(t).toFixed(1) + '" fill="' + QUAD[q].c + '" fill-opacity=".38" stroke="' + QUAD[q].c + '" stroke-width="1" style="cursor:pointer"/>');
    });
    /* labels: the largest names and the strongest / weakest ranks in view */
    var lab = {};
    dots.slice().sort(function (a, b) { return (num(b.sz) || 0) - (num(a.sz) || 0); }).slice(0, S.sec ? 14 : 10).forEach(function (t) { lab[t.t] = t; });
    var byRank = list.slice().sort(function (a, b) { return (b.rs || 0) - (a.rs || 0); });
    byRank.slice(0, S.sec ? 4 : 6).concat(byRank.slice(-(S.sec ? 3 : 5))).forEach(function (t) { lab[t.t] = t; });
    Object.keys(lab).forEach(function (k) {
      var t = lab[k];
      g.push('<text x="' + (X(t.x63) + rad(t) + 2).toFixed(1) + '" y="' + (Y(t.x21) + 4).toFixed(1) + '" fill="#e9eef7" font-size="11" font-family="IBM Plex Mono,monospace" pointer-events="none">' + esc(t.t) + '</text>');
    });
    /* the S&P 500 sits at the centre by definition */
    g.push('<circle cx="' + x0 + '" cy="' + y0 + '" r="6" fill="#ff7a18" stroke="#000"/><text x="' + (x0 + 9) + '" y="' + (y0 - 8) + '" fill="#ff7a18" font-size="12" font-weight="700">S&amp;P 500</text>');
    $('mv-plot').innerHTML = '<svg viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Rotation map of S&amp;P 500 members">' + g.join('') + '</svg><div class="mv-tip" id="mv-tip"></div>';
    var q = quadCounts(list);
    $('mv-legend').innerHTML = QORDER.map(function (k) {
      return '<span title="' + esc(QUAD[k].d) + '"><em style="background:' + QUAD[k].c + '"></em><b>' + QUAD[k].n + '</b> ' + q[k] + ' · ' + esc(QUAD[k].d) + '</span>';
    }).join('') + (S.sec ? '<span>Showing ' + list.length + ' ' + esc(S.sec) + ' members</span>' : '');
    var byT = {}; list.forEach(function (t) { byT[t.t] = t; });
    var svg = $('mv-plot').querySelector('svg'), tip = $('mv-tip');
    svg.addEventListener('mousemove', function (e) {
      var c = e.target.closest && e.target.closest('circle[data-t]');
      if (!c) { tip.style.display = 'none'; return; }
      var t = byT[c.getAttribute('data-t')]; if (!t) return;
      var qn = QUAD[quadrant(t.x63, t.x21)];
      tip.innerHTML = '<b>' + esc(t.t) + '</b> ' + esc(t.n || '') + '<br><span style="color:#a8b3c7">' + esc(t.g1 || '') + (t.g2 ? ' · ' + esc(t.g2) : '') + '</span><br>' +
        '<span style="color:' + qn.c + '">' + qn.n + '</span> · rank ' + (t.rs == null ? '–' : t.rs.toFixed(0)) + '<br>' +
        'vs S&amp;P 500: 1M ' + pc(t.x21) + ', 3M ' + pc(t.x63) + ', 6M ' + pc(num(t.x126)) + '<br>' +
        (t.ma === 3 ? 'Above its 50 and 200-day averages' : t.ma === 0 ? 'Below its 50 and 200-day averages' : t.ma === 2 ? 'Above its 200-day, below its 50-day' : t.ma === 1 ? 'Above its 50-day, below its 200-day' : '');
      var box = $('mv-plot').getBoundingClientRect(), x = e.clientX - box.left + 14, y = e.clientY - box.top + 14;
      tip.style.display = 'block';
      if (x + 230 > box.width) x = Math.max(0, e.clientX - box.left - 240);
      tip.style.left = x + 'px'; tip.style.top = y + 'px';
    });
    svg.addEventListener('mouseleave', function () { tip.style.display = 'none'; });
    svg.addEventListener('click', function (e) {
      var c = e.target.closest && e.target.closest('circle[data-t]');
      if (c) location.href = '/chart.html?s=' + encodeURIComponent(c.getAttribute('data-t'));
    });
  }

  function sectors() {
    var rows = sectorBoard(S.D);
    var h = '<table class="mv-tbl"><thead><tr><th>Sector</th><th>Members</th><th>Median rank</th><th>Rank 80+</th><th class="wide">Rank 20 or less</th>' +
      '<th>1M vs S&amp;P</th><th>3M vs S&amp;P</th><th class="wide">6M vs S&amp;P</th><th class="wide">Above 50 &amp; 200-day</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      h += '<tr' + (r.bench ? ' class="bench"' : ' data-sec="' + esc(r.name) + '"') + '><td>' + esc(r.name) + (r.bench ? ' <span style="color:#6f7b91;font-weight:400">all members</span>' : '') + '</td>' +
        '<td>' + r.n + '</td>' +
        '<td><span class="mv-bar" style="width:' + Math.round((r.rank || 0) * 0.6) + 'px;background:' + (r.rank >= 50 ? GREEN : RED) + '"></span>' + (r.rank == null ? '–' : r.rank.toFixed(0)) + '</td>' +
        '<td>' + (r.strong == null ? '–' : r.strong.toFixed(0) + '%') + '</td>' +
        '<td class="wide">' + (r.weak == null ? '–' : r.weak.toFixed(0) + '%') + '</td>' +
        '<td style="' + (r.bench ? '' : heat(r.m1, 8)) + '">' + pc(r.m1) + '</td>' +
        '<td style="' + (r.bench ? '' : heat(r.m3, 15)) + '">' + pc(r.m3) + '</td>' +
        '<td class="wide" style="' + (r.bench ? '' : heat(r.m6, 22)) + '">' + pc(r.m6) + '</td>' +
        '<td class="wide" style="' + rankHeat(r.above) + '">' + (r.above == null ? '–' : r.above.toFixed(0) + '%') + '</td></tr>';
    });
    $('mv-sec').innerHTML = h + '</tbody></table>';
  }

  /* ---------- S&P 500 history ---------- */
  function toBars(j) {
    if (!j) return [];
    var rows = j.bars || j.ohlc || j.results || j.data || (Array.isArray(j) ? j : []), out = [];
    rows.forEach(function (b) {
      var t, c;
      if (Array.isArray(b)) { t = b[0]; c = b.length >= 5 && b[4] != null ? b[4] : b[1]; }
      else { t = b.time != null ? b.time : (b.t != null ? b.t : b.date); c = b.close != null ? b.close : (b.c != null ? b.c : b.value); }
      var d = dayOf(t); c = Number(c);
      if (d && isFinite(c) && c > 0) out.push({ d: d, c: c });
    });
    if (!out.length && j.chart && j.chart.result && j.chart.result[0]) {
      var res = j.chart.result[0], q = ((res.indicators || {}).quote || [])[0] || {}, ts = res.timestamp || [];
      ts.forEach(function (tt, i) { var cc = Number(q.close && q.close[i]); if (isFinite(cc) && cc > 0) out.push({ d: dayOf(tt), c: cc }); });
    }
    out.sort(function (a, b) { return a.d < b.d ? -1 : a.d > b.d ? 1 : 0; });
    var u = []; out.forEach(function (b) { if (u.length && u[u.length - 1].d === b.d) u[u.length - 1] = b; else u.push(b); });
    return u;
  }
  function dayOf(t) {
    if (t == null) return null;
    if (typeof t === 'string') { if (/^\d{4}-\d{2}-\d{2}/.test(t)) return t.slice(0, 10); t = Date.parse(t); if (!isFinite(t)) return null; return new Date(t).toISOString().slice(0, 10); }
    t = Number(t); if (!isFinite(t) || t <= 0) return null;
    if (t < 1e12) t *= 1000;
    return new Date(t).toISOString().slice(0, 10);
  }
  function loadSpy() {
    var urls = [PROXY + '/ohlc?ticker=SPY&span=day&mult=1&days=12000', PROXY + '/yf-ohlc?symbol=SPY&range=max&interval=1d'], best = [];
    return urls.reduce(function (p, u) {
      return p.then(function (got) {
        if (got && got.length && got[0].d <= '1995-01-31') return got;
        return fetch(u).then(function (r) { return r.ok ? r.json() : null; }).then(function (j) { var b = toBars(j); if (b.length > best.length) best = b; return best; }).catch(function () { return best; });
      });
    }, Promise.resolve(null)).then(function () { return best; });
  }

  var HV = { yoy: '12-month change', mom: '12-1 momentum', px: 'Price (log)' };
  function histChips() {
    $('mv-hv').innerHTML = Object.keys(HV).map(function (k) { return '<span class="mv-chip' + (S.view === k ? ' on' : '') + '" data-hv="' + k + '">' + HV[k] + '</span>'; }).join('');
  }
  function hist() {
    var all = S.hist; if (!all || !all.length) return;
    var ser = all.filter(function (p) { return p.m >= '1996-01'; });
    var W = 900, H = 300, L = 48, R = 14, T = 12, B = 26, n = ser.length;
    var key = S.view, vals = ser.map(function (p) { return key === 'px' ? Math.log(p.c) : p[key]; });
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    if (key !== 'px') { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    function X(i) { return L + i / Math.max(1, n - 1) * (W - L - R); }
    function Y(v) { return T + (hi - v) / (hi - lo) * (H - T - B); }
    var g = [];
    /* shade months with 12-1 momentum below zero */
    var bw = (W - L - R) / Math.max(1, n - 1);
    ser.forEach(function (p, i) { if (p.mom < 0) g.push('<rect x="' + (X(i) - bw / 2).toFixed(1) + '" y="' + T + '" width="' + (bw + 0.4).toFixed(1) + '" height="' + (H - T - B) + '" fill="rgba(255,23,68,.10)"/>'); });
    /* y grid */
    for (var k = 0; k <= 4; k++) {
      var v = lo + (hi - lo) * k / 4, lab = key === 'px' ? '$' + Math.round(Math.exp(v)) : pc(v, 0);
      g.push('<line x1="' + L + '" y1="' + Y(v).toFixed(1) + '" x2="' + (W - R) + '" y2="' + Y(v).toFixed(1) + '" stroke="#1c2433"/><text x="' + (L - 5) + '" y="' + (Y(v) + 4).toFixed(1) + '" fill="#6f7b91" font-size="11" text-anchor="end">' + lab + '</text>');
    }
    /* x labels every 4 years */
    ser.forEach(function (p, i) { if (p.m.slice(5) === '01' && (+p.m.slice(0, 4)) % 4 === 0) g.push('<text x="' + X(i).toFixed(1) + '" y="' + (H - 8) + '" fill="#6f7b91" font-size="11" text-anchor="middle">' + p.m.slice(0, 4) + '</text>'); });
    if (key === 'px') {
      g.push('<polyline fill="none" stroke="#e9eef7" stroke-width="1.4" points="' + ser.map(function (p, i) { return X(i).toFixed(1) + ',' + Y(Math.log(p.c)).toFixed(1); }).join(' ') + '"/>');
    } else {
      var z = Y(0);
      g.push('<line x1="' + L + '" y1="' + z + '" x2="' + (W - R) + '" y2="' + z + '" stroke="#475064"/>');
      ser.forEach(function (p, i) {
        var v = p[key], y = Y(v);
        g.push('<rect x="' + (X(i) - bw * 0.42).toFixed(1) + '" y="' + Math.min(y, z).toFixed(1) + '" width="' + Math.max(0.8, bw * 0.84).toFixed(1) + '" height="' + Math.max(0.5, Math.abs(z - y)).toFixed(1) + '" fill="' + (v >= 0 ? GREEN : RED) + '" opacity=".8"/>');
      });
    }
    g.push('<line id="mv-hx" x1="0" y1="' + T + '" x2="0" y2="' + (H - B) + '" stroke="#ff7a18" stroke-width="1" visibility="hidden"/>');
    $('mv-hist').innerHTML = '<svg viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="S&amp;P 500 momentum since 1996">' + g.join('') + '</svg><div class="mv-tip" id="mv-htip"></div>';
    var svg = $('mv-hist').querySelector('svg'), tip = $('mv-htip'), hx = $('mv-hx');
    svg.addEventListener('mousemove', function (e) {
      var r = svg.getBoundingClientRect(), fx = (e.clientX - r.left) / r.width * W, i = Math.round((fx - L) / (W - L - R) * (n - 1));
      if (i < 0 || i >= n) { tip.style.display = 'none'; hx.setAttribute('visibility', 'hidden'); return; }
      var p = ser[i]; hx.setAttribute('x1', X(i)); hx.setAttribute('x2', X(i)); hx.setAttribute('visibility', 'visible');
      tip.innerHTML = '<b>' + p.m + '</b><br>SPY $' + p.c.toFixed(2) + '<br>12-month change <span class="' + (p.yoy >= 0 ? 'up' : 'dn') + '">' + pc(p.yoy) + '</span><br>12-1 momentum <span class="' + (p.mom >= 0 ? 'up' : 'dn') + '">' + pc(p.mom) + '</span>';
      var x = e.clientX - r.left + 14; if (x + 190 > r.width) x = e.clientX - r.left - 190;
      tip.style.left = Math.max(0, x) + 'px'; tip.style.top = '20px'; tip.style.display = 'block';
    });
    svg.addEventListener('mouseleave', function () { tip.style.display = 'none'; hx.setAttribute('visibility', 'hidden'); });
    var last = ser[n - 1], tt = turns(ser), lastTurn = tt[tt.length - 1], offN = ser.filter(function (p) { return p.mom < 0; }).length;
    $('mv-hread').innerHTML = 'Latest month ' + esc(last.m) + ': 12-month change <b class="' + (last.yoy >= 0 ? 'up' : 'dn') + '">' + pc(last.yoy) + '</b>, 12-1 momentum <b class="' + (last.mom >= 0 ? 'up' : 'dn') + '">' + pc(last.mom) + '</b>. ' +
      'Momentum was below zero in ' + offN + ' of ' + n + ' months since 1996' + (lastTurn ? ', and last turned ' + (lastTurn.dir === 'on' ? 'positive' : 'negative') + ' in ' + esc(lastTurn.m) : '') + '. ' +
      'Price only, dividends not added. <a href="/strategy-backtest.html#t=SPY&amp;r=mom" style="color:#ff7a18">Backtest this rule</a>';
  }

  function renderAll() { if (!S.D) return; tiles(); chips(); scatter(); sectors(); }

  function boot() {
    var host = $('mv'); if (!host) return;
    shell(host); histChips();
    host.addEventListener('click', function (e) {
      var c = e.target.closest && e.target.closest('[data-sec]');
      if (c && host.contains(c)) { var s = c.getAttribute('data-sec') || null; S.sec = S.sec === s ? null : s; chips(); scatter(); if (c.tagName === 'TR') $('mv-plot').scrollIntoView({ behavior: 'smooth', block: 'center' }); return; }
      var h = e.target.closest && e.target.closest('[data-hv]');
      if (h) { S.view = h.getAttribute('data-hv'); histChips(); hist(); }
    });
    (function tryMap(i) {
      if (i >= MAP_URLS.length) { $('mv-tiles').innerHTML = '<p class="mv-sub">The momentum map file could not be read just now.</p>'; return; }
      fetch(MAP_URLS[i] + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw 0; return r.json(); }).then(function (j) {
        if (!j || !j.tiles) throw 0; S.D = j; renderAll();
      }).catch(function () { tryMap(i + 1); });
    })(0);
    loadSpy().then(function (bars) {
      if (!bars || bars.length < 300) { $('mv-hist').innerHTML = '<p class="mv-sub">S&amp;P 500 price history could not be read just now.</p>'; return; }
      S.hist = momSeries(monthly(bars)); hist();
    });
  }

  window.JHMomentumVisuals = { quadrant: quadrant, sectorBoard: sectorBoard, quadCounts: quadCounts, monthly: monthly, momSeries: momSeries, turns: turns, members: members };
  if (typeof document !== 'undefined' && document.addEventListener) {
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  }
})();
