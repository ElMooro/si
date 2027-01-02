/* jh-crypto-pressure.js 1.0.0 — crypto-pressure.html
   Draws data/crypto-pressure.json (engine justhodl-crypto-pressure): exchange-marked taker buy and sell dollars per coin.
   Bitcoin is the benchmark row at the top of every list; leaders (most dollars traded) come next.
   Sections: read + tiles, altcoin / Bitcoin / Ether spot imbalance (rolling 1 year, 30 days, change on a year),
   coin x window heat grid, treemap, boards, months, years since listing, one coin's tape (#c=SYM), method.
   Nothing here is an estimate: the exchange stamps the side on every trade. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var BTC = 'BTC';
  var WIN = ['1d', '7d', '30d', '90d', '1y'];
  var WNAME = { '1d': '1 day', '7d': '7 days', '30d': '30 days', '90d': '90 days', '1y': '1 year' };
  var CHG_SPAN = { '1d': 6, '7d': 15, '30d': 30, '90d': 50, '1y': 100 };
  var SHARE_SPAN = 4;            // points away from 50% for a full colour
  var GROUPS = [['alt', 'Altcoins'], ['btc', 'Bitcoin'], ['eth', 'Ether']];
  var GNAME = { alt: 'Altcoins (not BTC, ETH)', btc: 'Bitcoin', eth: 'Ether' };

  var D = null, H = null, C = {}, ORDER = [], COIN = {};
  var S = { metric: 'net', sort: '30d', skey: 'vol', dir: -1, mapwin: '30d', mapsize: 'vol', bwin: '30d', ymode: 'net',
            imbg: 'alt', imbv: '365', imbr: 'all', coin: BTC, crange: '1y' };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function fp(v, nd) { if (!num(v)) return '—'; nd = nd == null ? (Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 10 ? 1 : 2) : nd; return (v > 0 ? '+' : '') + v.toFixed(nd) + '%'; }
  function money(v, sign) {
    if (!num(v)) return '—';
    var a = Math.abs(v), s = sign && v > 0 ? '+' : v < 0 ? '-' : '';
    if (a >= 1e12) return s + '$' + (a / 1e12).toFixed(2) + 'T';
    if (a >= 1e9) return s + '$' + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + 'B';
    if (a >= 1e6) return s + '$' + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + 'M';
    if (a >= 1e3) return s + '$' + (a / 1e3).toFixed(0) + 'k';
    return s + '$' + a.toFixed(0);
  }
  function pct(share) { return num(share) ? (share * 100).toFixed(1) + '%' : '—'; }
  function col(v, span) {
    if (!num(v)) return '#15171c';
    if (window.JHDesign && window.JHDesign.heat) return window.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)); var a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.15 + 0.85 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.15 + 0.85 * a).toFixed(3) + ')';
  }
  function ink(bg) { return (window.JHDesign && window.JHDesign.ink && /^#/.test(bg)) ? window.JHDesign.ink(bg) : '#f2f4f7'; }
  function cellStyle(v, span) { var b = col(v, span); return 'background:' + b + ';color:' + ink(b); }
  function shareStyle(share) { return cellStyle(num(share) ? (share - 0.5) * 100 : null, SHARE_SPAN); }
  function blueStyle(x) { var a = num(x) ? Math.max(0, Math.min(1, x)) : 0; return 'background:rgba(64,140,255,' + (0.1 + 0.75 * a).toFixed(3) + ');color:#f2f4f7'; }

  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }
  function chips(el, items, cur, onpick) {
    if (!el) return;
    el.innerHTML = items.map(function (it) { return '<button type="button" class="cp-chip' + (it[0] === cur ? ' on' : '') + '" data-k="' + esc(it[0]) + '">' + esc(it[1]) + '</button>'; }).join('');
    el.querySelectorAll('button').forEach(function (b) { b.onclick = function () { onpick(b.getAttribute('data-k')); }; });
  }
  function name(c) { return c.name && c.name !== c.s ? c.name : c.s; }
  function vol30(c) { return ((c && c['30d']) || {}).vol || 0; }
  function w(c, k) { return (c && c[k]) || {}; }

  /* ---------------------------------------------------------------- tooltip */
  function tipShow(e, html) {
    var t = $('cp-tip'); if (!t) return;
    t.innerHTML = html; t.style.display = 'block';
    var x = (e.clientX || 0) + 14, y = (e.clientY || 0) + 14;
    if (x + 300 > (window.innerWidth || 1400)) x = (e.clientX || 0) - 310;
    if (y + 200 > (window.innerHeight || 900)) y = (e.clientY || 0) - 200;
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function tipHide() { var t = $('cp-tip'); if (t) t.style.display = 'none'; }
  function coinTip(c) {
    var rows = WIN.map(function (k) {
      var x = w(c, k);
      return '<tr><td>' + WNAME[k] + '</td><td>' + money(x.net, true) + '</td><td>' + pct(x.share) + '</td><td>' + fp(x.chg) + '</td></tr>';
    }).join('');
    return '<b>' + esc(name(c)) + '</b> ' + esc(c.s) + (c.rank ? ' · #' + c.rank : '') + '<br>' + esc(c.state || '') +
      '<table style="margin-top:4px;border-spacing:8px 1px"><tr class="mut"><td></td><td>net</td><td>buy share</td><td>price</td></tr>' + rows + '</table>' +
      'Volume ' + (num(c.flow) ? (c.flow >= 0 ? 'flowing in ' : 'flowing out ') + fp(c.flow) + ' (30 days vs the 90 before)' : 'flow needs 60 days') +
      (num(c.rank7) ? '<br>7-day buying rank in its own history: ' + Math.round(c.rank7) + ' of 100' : '');
  }
  function bindCoins(root) {
    if (!root || !root.querySelectorAll) return;
    root.querySelectorAll('[data-s]').forEach(function (el) {
      var s = el.getAttribute('data-s'), c = C[s];
      if (c) {
        el.addEventListener('mousemove', function (e) { tipShow(e, coinTip(c)); });
        el.addEventListener('mouseleave', tipHide);
      }
      el.addEventListener('click', function () { if (C[s]) openCoin(s, true); });
    });
  }

  /* ---------------------------------------------------------------- tiles and read */
  function drawTiles() {
    var a = D.agg || {}, html = '';
    [['btc', 'Bitcoin'], ['eth', 'Ether'], ['alt', 'Altcoins']].forEach(function (g) {
      var x = a[g[0]] || {}, n30 = x.net30, n365 = x.net365, ya = x.net365_year_ago;
      html += '<div class="cp-tile" data-g="' + g[0] + '"><h3>' + g[1] + ' · 30 days</h3><b style="color:' + (num(n30) ? (n30 >= 0 ? 'var(--up)' : 'var(--dn)') : 'var(--tx3)') + '">' + money(n30, true) + '</b>' +
        '<div>buy share ' + pct(x.share30) + ' of ' + money(x.vol30) + ' traded</div>' +
        '<div>1 year ' + money(n365, true) + (num(ya) ? ' · a year ago ' + money(ya, true) : '') + '</div></div>';
    });
    var b = (D.boards || {})['30d'] || {}, top = (b.bought || []).filter(function (s) { return s !== BTC; })[0], low = (b.sold || []).filter(function (s) { return s !== BTC; })[0];
    if (top && C[top]) html += '<div class="cp-tile" data-s="' + esc(top) + '" style="cursor:pointer"><h3>Bought most · 30 days</h3><b style="color:var(--up)">' + esc(top) + '</b><div>' + money(w(C[top], '30d').net, true) + ' net · ' + pct(w(C[top], '30d').share) + ' buy share</div></div>';
    if (low && C[low]) html += '<div class="cp-tile" data-s="' + esc(low) + '" style="cursor:pointer"><h3>Sold most · 30 days</h3><b style="color:var(--dn)">' + esc(low) + '</b><div>' + money(w(C[low], '30d').net, true) + ' net · ' + pct(w(C[low], '30d').share) + ' buy share</div></div>';
    $('cp-tiles').innerHTML = html;
    bindCoins($('cp-tiles'));
    $('cp-read').textContent = D.read || '';
  }

  /* ---------------------------------------------------------------- imbalance chart */
  function series() {
    if (!H || !H.rows || !H.cols) return [];
    var cols = H.cols, i30 = cols.indexOf(S.imbg + '_net30'), i365 = cols.indexOf(S.imbg + '_net365'), out = [];
    var rows = H.rows;
    for (var i = 0; i < rows.length; i++) {
      var r = rows[i], v = null;
      if (S.imbv === '30') v = r[i30];
      else if (S.imbv === '365') v = r[i365];
      else if (i >= 365 && num(r[i365]) && num(rows[i - 365][i365])) v = r[i365] - rows[i - 365][i365];
      if (num(v)) out.push([r[0], v]);
    }
    var keep = { '1y': 366, '2y': 731, '5y': 1827 }[S.imbr];
    return keep ? out.slice(-keep) : out;
  }
  function niceTicks(lo, hi, n) {
    var span = hi - lo || 1, step = Math.pow(10, Math.floor(Math.log10(span / n))), err = span / n / step;
    step *= err >= 7.5 ? 10 : err >= 3.5 ? 5 : err >= 1.5 ? 2 : 1;
    var out = []; for (var v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(v);
    return out;
  }
  function drawImbalance() {
    chips($('cp-imb-g'), GROUPS, S.imbg, function (k) { S.imbg = k; drawImbalance(); });
    chips($('cp-imb-v'), [['365', 'Rolling 1 year'], ['30', 'Rolling 30 days'], ['yoy', 'Change on a year']], S.imbv, function (k) { S.imbv = k; drawImbalance(); });
    var svg = $('cp-imb'); if (!svg) return;
    var pts = series();
    var Wd = svg.clientWidth || 1000, Ht = svg.clientHeight || 300, L = 62, R = 12, T = 14, B = 26;
    svg.setAttribute('viewBox', '0 0 ' + Wd + ' ' + Ht);
    if (pts.length < 2) { svg.innerHTML = '<text x="20" y="40">Not enough history for this view yet.</text>'; $('cp-imb-note').textContent = ''; return; }
    var lo = 0, hi = 0; pts.forEach(function (p) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); });
    if (hi === lo) hi = lo + 1;
    var pad = (hi - lo) * 0.06; lo -= pad; hi += pad;
    function X(i) { return L + (Wd - L - R) * i / (pts.length - 1); }
    function Y(v) { return T + (Ht - T - B) * (hi - v) / (hi - lo); }
    var y0 = Y(0), d = 'M' + X(0).toFixed(1) + ',' + y0.toFixed(1);
    pts.forEach(function (p, i) { d += 'L' + X(i).toFixed(1) + ',' + Y(p[1]).toFixed(1); });
    d += 'L' + X(pts.length - 1).toFixed(1) + ',' + y0.toFixed(1) + 'Z';
    var line = pts.map(function (p, i) { return (i ? 'L' : 'M') + X(i).toFixed(1) + ',' + Y(p[1]).toFixed(1); }).join('');
    var f = Math.max(0, Math.min(1, (y0 - T) / (Ht - T - B)));
    var g = '<defs><linearGradient id="cp-imb-gr" x1="0" y1="' + T + '" x2="0" y2="' + (Ht - B) + '" gradientUnits="userSpaceOnUse">' +
      '<stop offset="0" stop-color="#39ff14" stop-opacity=".55"/><stop offset="' + f.toFixed(4) + '" stop-color="#39ff14" stop-opacity=".12"/>' +
      '<stop offset="' + f.toFixed(4) + '" stop-color="#ff1744" stop-opacity=".12"/><stop offset="1" stop-color="#ff1744" stop-opacity=".55"/></linearGradient>' +
      '<linearGradient id="cp-imb-ln" x1="0" y1="' + T + '" x2="0" y2="' + (Ht - B) + '" gradientUnits="userSpaceOnUse">' +
      '<stop offset="' + f.toFixed(4) + '" stop-color="#39ff14"/><stop offset="' + f.toFixed(4) + '" stop-color="#ff1744"/></linearGradient></defs>';
    var grid = niceTicks(lo, hi, 5).map(function (v) { return '<line class="g" x1="' + L + '" x2="' + (Wd - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '"/><text x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + money(v) + '</text>'; }).join('');
    var years = '', lastY = '';
    pts.forEach(function (p, i) { var y = p[0].slice(0, 4); if (y !== lastY && p[0].slice(5) <= '01-07') { years += '<line class="g" x1="' + X(i).toFixed(1) + '" x2="' + X(i).toFixed(1) + '" y1="' + T + '" y2="' + (Ht - B) + '"/><text x="' + (X(i) + 3).toFixed(1) + '" y="' + (Ht - 8) + '">' + y + '</text>'; } lastY = y; });
    var last = pts[pts.length - 1];
    svg.innerHTML = g + grid + years + '<line class="z" x1="' + L + '" x2="' + (Wd - R) + '" y1="' + y0.toFixed(1) + '" y2="' + y0.toFixed(1) + '"/>' +
      '<path d="' + d + '" fill="url(#cp-imb-gr)"/><path d="' + line + '" fill="none" stroke="url(#cp-imb-ln)" stroke-width="1.6"/>' +
      '<circle cx="' + X(pts.length - 1).toFixed(1) + '" cy="' + Y(last[1]).toFixed(1) + '" r="3.5" fill="' + (last[1] >= 0 ? '#39ff14' : '#ff1744') + '"/>' +
      '<line id="cp-imb-x" class="g" x1="0" x2="0" y1="' + T + '" y2="' + (Ht - B) + '" style="display:none;stroke:#8a919e"/>';
    var vw = { '365': 'over the 365 days to each day', '30': 'over the 30 days to each day', yoy: '1-year total against the same total a year before' }[S.imbv];
    var mn = pts.reduce(function (m, p) { return p[1] < m[1] ? p : m; }, pts[0]), mx = pts.reduce(function (m, p) { return p[1] > m[1] ? p : m; }, pts[0]);
    $('cp-imb-note').innerHTML = esc(GNAME[S.imbg]) + ': buy minus sell dollars ' + vw + '. Latest ' + money(last[1], true) + ' (' + esc(last[0]) + '); lowest ' + money(mn[1], true) + ' on ' + esc(mn[0]) + ', highest ' + money(mx[1], true) + ' on ' + esc(mx[0]) + '. Binance USDT pairs, from ' + esc(pts[0][0]) + '.';
    svg.onmousemove = function (e) {
      var r = svg.getBoundingClientRect ? svg.getBoundingClientRect() : { left: 0, width: Wd };
      var x = ((e.clientX - r.left) / (r.width || Wd)) * Wd, i = Math.round((x - L) / (Wd - L - R) * (pts.length - 1));
      if (i < 0 || i >= pts.length) return;
      var ln = $('cp-imb-x'); if (ln) { ln.setAttribute('x1', X(i)); ln.setAttribute('x2', X(i)); ln.style.display = ''; }
      tipShow(e, '<b>' + esc(pts[i][0]) + '</b><br>' + esc(GNAME[S.imbg]) + ': ' + money(pts[i][1], true));
    };
    svg.onmouseleave = function () { tipHide(); var ln = $('cp-imb-x'); if (ln) ln.style.display = 'none'; };
  }

  /* ---------------------------------------------------------------- heat grid */
  function metricVal(c, k) { var x = w(c, k); return S.metric === 'net' ? x.net : S.metric === 'share' ? x.share : S.metric === 'chg' ? x.chg : x.vol; }
  function sortVal(c) {
    if (S.sort === 'flow') return c.flow;
    if (S.sort === 'rank7') return c.rank7;
    if (S.sort === 'mc') return c.mc;
    return S.skey === 'vol' ? w(c, S.sort).vol : metricVal(c, S.sort);
  }
  function sortedCoins(list) {
    return list.slice().sort(function (p, q) {
      var a = sortVal(p), b = sortVal(q);
      if (!num(a) && !num(b)) return vol30(q) - vol30(p);
      if (!num(a)) return 1; if (!num(b)) return -1;
      return S.dir * (a - b) || vol30(q) - vol30(p);
    });
  }
  function cell(c, k, maxv) {
    var x = w(c, k);
    if (!x || x.vol == null) return '<td class="cp-c" style="background:#15171c;color:#646b78">—</td>';
    var thin = x.full === false ? ' title="the coin is younger than the window"' : '';
    if (S.metric === 'net') return '<td class="cp-c"' + thin + ' style="' + shareStyle(x.share) + '">' + money(x.net, true) + '</td>';
    if (S.metric === 'share') return '<td class="cp-c"' + thin + ' style="' + shareStyle(x.share) + '">' + pct(x.share) + '</td>';
    if (S.metric === 'chg') return '<td class="cp-c"' + thin + ' style="' + cellStyle(x.chg, CHG_SPAN[k]) + '">' + fp(x.chg) + '</td>';
    return '<td class="cp-c"' + thin + ' style="' + blueStyle(maxv[k] ? Math.log10(1 + x.vol) / Math.log10(1 + maxv[k]) : 0) + '">' + money(x.vol) + '</td>';
  }
  function gridRow(c, bench, maxv) {
    return '<tr' + (bench ? ' class="bench"' : '') + ' data-s="' + esc(c.s) + '"><th class="cp-n"><b>' + esc(c.s) + '</b><span>' + esc(name(c)) + (c.rank ? ' · #' + c.rank : '') + (c.stale ? ' · stale' : '') + '</span></th>' +
      WIN.map(function (k) { return cell(c, k, maxv); }).join('') +
      '<td class="cp-c" style="' + cellStyle(c.flow, 60) + '">' + fp(c.flow) + '</td>' +
      '<td class="cp-c" style="' + cellStyle(num(c.rank7) ? c.rank7 - 50 : null, 50) + '">' + (num(c.rank7) ? Math.round(c.rank7) : '—') + '</td>' +
      '<td class="cp-s">' + esc(c.state || '') + '</td></tr>';
  }
  function drawGrid() {
    chips($('cp-metric'), [['net', 'Net bought or sold $'], ['share', 'Buy share'], ['chg', 'Price change'], ['vol', 'Dollars traded']], S.metric, function (k) { S.metric = k; if (WIN.indexOf(S.sort) >= 0) S.skey = k; drawGrid(); });
    var list = ORDER.filter(function (s) { return s !== BTC; }).map(function (s) { return C[s]; });
    var arr = sortedCoins(list), maxv = {};
    WIN.forEach(function (k) { maxv[k] = Math.max.apply(null, [1].concat(D.coins.map(function (c) { return w(c, k).vol || 0; }))); });
    var heads = WIN.map(function (k) { return [k, WNAME[k]]; }).concat([['flow', 'Volume in/out'], ['rank7', '7d buying rank']]);
    var head = '<tr><th class="cp-n">Coin <span>' + (arr.length + 1) + ' coins</span></th>' + heads.map(function (h) {
      return '<th class="cp-h' + (S.sort === h[0] ? ' on' : '') + '" data-k="' + h[0] + '">' + esc(h[1]) + (S.sort === h[0] ? (S.dir < 0 ? ' ▼' : ' ▲') : '') + '</th>';
    }).join('') + '<th>State, 30 days</th></tr>';
    $('cp-grid').innerHTML = '<table class="cp-t"><thead>' + head + '</thead><tbody>' + (C[BTC] ? gridRow(C[BTC], true, maxv) : '') + arr.map(function (c) { return gridRow(c, false, maxv); }).join('') + '</tbody></table>';
    $('cp-grid').querySelectorAll('th.cp-h').forEach(function (th) {
      th.onclick = function () {
        var k = th.getAttribute('data-k');
        if (S.sort === k) S.dir = -S.dir; else { S.sort = k; S.dir = -1; S.skey = WIN.indexOf(k) >= 0 ? S.metric : k; }
        drawGrid();
      };
    });
    bindCoins($('cp-grid'));
    var sk = S.sort === 'flow' ? 'volume flowing in' : S.sort === 'rank7' ? 'the 7-day buying rank' : (S.skey === 'vol' ? 'dollars traded over ' : { net: 'net dollars over ', share: 'buy share over ', chg: 'price change over ' }[S.skey]) + WNAME[S.sort];
    var buyers = list.filter(function (c) { return num(w(c, '30d').share) && w(c, '30d').share > 0.5; }).length;
    $('cp-grid-note').textContent = 'Bitcoin first, then sorted by ' + sk + (S.dir < 0 ? ' (highest first)' : ' (lowest first)') + '. ' + buyers + ' of ' + list.length + ' coins had more market buying than selling over 30 days. Green = buyers crossed the spread more than sellers; ±' + SHARE_SPAN + ' points of buy share is a full colour.';
  }

  /* ---------------------------------------------------------------- treemap */
  function squarify(items, x, y, wd, h, out) {
    if (!items.length) return;
    if (items.length === 1) { out.push({ it: items[0], x: x, y: y, w: wd, h: h }); return; }
    var total = items.reduce(function (s, i) { return s + i.v; }, 0), row = [], rest = items.slice(), horiz = wd >= h, side = horiz ? h : wd;
    function worst(r) { var s = r.reduce(function (a, b) { return a + b.v; }, 0), sw = s / total * (horiz ? wd : h), m = 0; r.forEach(function (it) { var l = it.v / s * side; m = Math.max(m, sw / l, l / sw); }); return m; }
    while (rest.length) { var cand = row.concat([rest[0]]); if (!row.length || worst(cand) <= worst(row)) { row = cand; rest.shift(); } else break; }
    var s = row.reduce(function (a, b) { return a + b.v; }, 0), f = s / total;
    if (horiz) { var rw = wd * f, cy = y; row.forEach(function (it) { var ih = h * it.v / s; out.push({ it: it, x: x, y: cy, w: rw, h: ih }); cy += ih; }); squarify(rest, x + rw, y, wd - rw, h, out); }
    else { var rh = h * f, cx = x; row.forEach(function (it) { var iw = wd * it.v / s; out.push({ it: it, x: cx, y: y, w: iw, h: rh }); cx += iw; }); squarify(rest, x, y + rh, wd, h - rh, out); }
  }
  function drawMap() {
    chips($('cp-mapwin'), WIN.map(function (k) { return [k, WNAME[k]]; }), S.mapwin, function (k) { S.mapwin = k; drawMap(); });
    chips($('cp-mapsize'), [['vol', 'Dollars traded'], ['mc', 'Market value']], S.mapsize, function (k) { S.mapsize = k; drawMap(); });
    var el = $('cp-map'); if (!el) return;
    var items = D.coins.filter(function (c) { return w(c, S.mapwin).vol; }).map(function (c) {
      var v = S.mapsize === 'mc' ? (c.mc || 0) : w(c, S.mapwin).vol;
      return { c: c, v: Math.max(v, 1) };
    }).filter(function (i) { return i.v > 1; });
    items.sort(function (p, q) { return q.v - p.v; });
    items = items.slice(0, 80);
    var W = el.clientWidth || 900, Hh = el.clientHeight || 460, out = [];
    squarify(items, 0, 0, W, Hh, out);
    el.innerHTML = out.map(function (o) {
      var c = o.it.c, x = w(c, S.mapwin), st = shareStyle(x.share), area = o.w * o.h, fs = Math.max(9, Math.min(22, Math.sqrt(area) / 4.4));
      var showT = o.w > 26 && o.h > 15, showV = o.w > 46 && o.h > 32, showN = o.w > 70 && o.h > 50;
      return '<div class="cp-tm" data-s="' + esc(c.s) + '" style="left:' + o.x.toFixed(1) + 'px;top:' + o.y.toFixed(1) + 'px;width:' + o.w.toFixed(1) + 'px;height:' + o.h.toFixed(1) + 'px;' + st + '">' +
        (showT ? '<b style="font-size:' + fs.toFixed(0) + 'px">' + esc(c.s) + '</b>' : '') +
        (showV ? '<span style="font-size:' + Math.max(9, fs * 0.62).toFixed(0) + 'px">' + pct(x.share) + ' buy</span>' : '') +
        (showN ? '<span style="font-size:' + Math.max(9, fs * 0.55).toFixed(0) + 'px">' + money(x.net, true) + '</span>' : '') + '</div>';
    }).join('');
    bindCoins(el);
  }

  /* ---------------------------------------------------------------- boards */
  var BOARDS = [
    ['bought', 'Bought most (net $)', 'net'], ['sold', 'Sold most (net $)', 'net'],
    ['flow_in', 'Volume flowing in', 'flow'], ['flow_out', 'Volume flowing out', 'flow'],
    ['buy_share', 'Highest buy share', 'share'], ['sell_share', 'Highest sell share', 'share']];
  function boardVal(c, kind) {
    var x = w(c, S.bwin);
    if (kind === 'net') return '<i style="' + shareStyle(x.share) + '">' + money(x.net, true) + '</i>';
    if (kind === 'share') return '<i style="' + shareStyle(x.share) + '">' + pct(x.share) + '</i>';
    return '<i style="' + cellStyle(c.flow, 60) + '">' + fp(c.flow) + '</i>';
  }
  function boardRow(c, i, kind, bench) {
    var x = w(c, S.bwin);
    return '<div class="cp-row' + (bench ? ' bench' : '') + '" data-s="' + esc(c.s) + '"><em>' + (bench ? '★' : i) + '</em><b>' + esc(c.s) + '</b><span>' + esc(name(c)) + '</span>' + boardVal(c, kind) + '<u>' + money(kind === 'flow' ? c.v30 * 30 : x.vol) + '</u></div>';
  }
  function drawBoards() {
    chips($('cp-bwin'), [['7d', '7 days'], ['30d', '30 days'], ['90d', '90 days']], S.bwin, function (k) { S.bwin = k; drawBoards(); });
    var b = (D.boards || {})[S.bwin] || {};
    $('cp-boards').innerHTML = BOARDS.map(function (bd) {
      var list = (b[bd[0]] || []).filter(function (s) { return s !== BTC && C[s]; }).slice(0, 12);
      var rows = (C[BTC] ? boardRow(C[BTC], 0, bd[2], true) : '') + list.map(function (s, i) { return boardRow(C[s], i + 1, bd[2], false); }).join('');
      return '<div class="cp-col" data-b="' + bd[0] + '"><h3>' + esc(bd[1]) + '</h3>' + (list.length ? rows : rows + '<p class="cp-note">No coin qualifies over this window.</p>') + '</div>';
    }).join('');
    bindCoins($('cp-boards'));
  }

  /* ---------------------------------------------------------------- months */
  function drawMonths() {
    var top = ORDER.slice(0, 41), btc = C[BTC];
    var months = (btc && btc.months || []).map(function (m) { return m[0]; });
    if (!months.length) { $('cp-months').innerHTML = ''; return; }
    var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    var head = '<tr><th class="cp-n">Coin</th>' + months.map(function (m) { return '<th>' + MON[+m.slice(5) - 1] + (m.slice(5) === '01' || m === months[0] ? ' ' + m.slice(2, 4) : '') + '</th>'; }).join('') + '</tr>';
    var body = top.map(function (s) {
      var c = C[s], by = {}; (c.months || []).forEach(function (m) { by[m[0]] = m; });
      return '<tr' + (s === BTC ? ' class="bench"' : '') + ' data-s="' + esc(s) + '"><th class="cp-n"><b>' + esc(s) + '</b></th>' + months.map(function (m) {
        var x = by[m]; return x ? '<td class="cp-c" title="' + esc(m) + ': ' + money(x[1]) + ' traded" style="' + shareStyle(x[2]) + '">' + (num(x[2]) ? (x[2] * 100).toFixed(1) : '—') + '</td>' : '<td class="cp-c" style="background:#0d0e12"></td>';
      }).join('') + '</tr>';
    }).join('');
    $('cp-months').innerHTML = '<table class="cp-t sm"><thead>' + head + '</thead><tbody>' + body + '</tbody></table>';
    bindCoins($('cp-months'));
  }

  /* ---------------------------------------------------------------- years */
  function yearCell(net, share, vchg) {
    if (S.ymode === 'share') return '<td class="cp-c" style="' + shareStyle(share) + '">' + pct(share) + '</td>';
    if (S.ymode === 'yoy') return '<td class="cp-c" style="' + cellStyle(vchg, 100) + '">' + fp(vchg) + '</td>';
    return '<td class="cp-c" style="' + shareStyle(share) + '">' + money(net, true) + '</td>';
  }
  function drawYears() {
    chips($('cp-ymode'), [['net', 'Net bought or sold $'], ['share', 'Buy share'], ['yoy', 'Volume change on a year']], S.ymode, function (k) { S.ymode = k; drawYears(); });
    var ag = D.agg_years || {}, grid = D.years || {}, ys = {};
    Object.keys(ag).forEach(function (g) { (ag[g] || []).forEach(function (r) { ys[r[0]] = 1; }); });
    Object.keys(grid).forEach(function (s) { (grid[s] || []).forEach(function (r) { ys[r[0]] = 1; }); });
    var years = Object.keys(ys).map(Number).sort(function (a, b) { return b - a; });
    if (!years.length) { $('cp-years').innerHTML = ''; return; }
    var head = '<tr><th class="cp-n">Coin</th>' + years.map(function (y) { return '<th>' + y + '</th>'; }).join('') + '</tr>';
    function aggRow(key, label, sub) {
      var by = {}; (ag[key] || []).forEach(function (r) { by[r[0]] = r; });  // [year, vol, buy, net, share, days, volchg]
      return '<tr' + (key === 'btc' ? ' class="bench"' : '') + ' data-s="' + (key === 'btc' ? BTC : key === 'eth' ? 'ETH' : 'ALTS') + '"><th class="cp-n"><b>' + esc(label) + '</b><span>' + esc(sub) + '</span></th>' +
        years.map(function (y) { var r = by[y]; return r ? yearCell(r[3], r[4], r[6]) : '<td class="cp-c" style="background:#0d0e12"></td>'; }).join('') + '</tr>';
    }
    var body = aggRow('btc', 'BTC', 'Bitcoin') + aggRow('eth', 'ETH', 'Ether') + aggRow('alt', 'Altcoins', 'every coin but BTC, ETH, stablecoins');
    body += ORDER.filter(function (s) { return s !== BTC && s !== 'ETH' && grid[s]; }).map(function (s) {
      var by = {}; grid[s].forEach(function (r) { by[r[0]] = r; });  // [year, net, share, volchg]
      return '<tr data-s="' + esc(s) + '"><th class="cp-n"><b>' + esc(s) + '</b><span>' + esc(name(C[s])) + '</span></th>' + years.map(function (y) { var r = by[y]; return r ? yearCell(r[1], r[2], r[3]) : '<td class="cp-c" style="background:#0d0e12"></td>'; }).join('') + '</tr>';
    }).join('');
    $('cp-years').innerHTML = '<table class="cp-t sm"><thead>' + head + '</thead><tbody>' + body + '</tbody></table>';
    bindCoins($('cp-years'));
  }

  /* ---------------------------------------------------------------- one coin */
  function openCoin(s, scroll) {
    if (!C[s]) return;
    S.coin = s;
    var sel = $('cp-coin-sel'); if (sel) sel.value = s;
    try { if (window.history && window.history.replaceState) window.history.replaceState(null, '', '#c=' + encodeURIComponent(s)); } catch (e) { /* ignore */ }
    drawCoin();
    if (scroll) { var t = $('s-coin'); if (t && t.scrollIntoView) t.scrollIntoView({ behavior: 'smooth', block: 'start' }); }
  }
  function drawCoinChart(doc) {
    var svg = $('cp-coin'); if (!svg) return;
    var rows = doc.rows || [], keep = { '1y': 366, '3y': 1096 }[S.crange];
    var part = keep ? rows.slice(-keep) : rows;
    var Wd = svg.clientWidth || 1000, Ht = svg.clientHeight || 300, L = 62, R = 62, T = 14, B = 26, split = 0.66;
    svg.setAttribute('viewBox', '0 0 ' + Wd + ' ' + Ht);
    if (part.length < 2) { svg.innerHTML = '<text x="20" y="40">Not enough days yet.</text>'; return; }
    var cvd = [], s = 0; part.forEach(function (r) { s += 2 * r[3] - r[2]; cvd.push(s); });
    var pl = Infinity, ph = 0; part.forEach(function (r) { if (r[1] > 0) { pl = Math.min(pl, r[1]); ph = Math.max(ph, r[1]); } });
    var cl = Math.min.apply(null, cvd.concat([0])), ch = Math.max.apply(null, cvd.concat([0]));
    if (ch === cl) ch = cl + 1;
    var top = T, bot = T + (Ht - T - B) * split, nb0 = bot + 8, nb1 = Ht - B;
    function X(i) { return L + (Wd - L - R) * i / (part.length - 1); }
    function YP(v) { var a = Math.log(pl), b = Math.log(ph); return b === a ? (top + bot) / 2 : top + (bot - top) * (b - Math.log(v)) / (b - a); }
    function YC(v) { return top + (bot - top) * (ch - v) / (ch - cl); }
    var nets = part.map(function (r) { return 2 * r[3] - r[2]; }), nm = Math.max.apply(null, nets.map(Math.abs).concat([1]));
    var mid = (nb0 + nb1) / 2, bw = Math.max(1, (Wd - L - R) / part.length * 0.8);
    var bars = nets.map(function (v, i) { var h = Math.abs(v) / nm * (nb1 - nb0) / 2; return '<rect x="' + (X(i) - bw / 2).toFixed(1) + '" y="' + (v >= 0 ? mid - h : mid).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.5, h).toFixed(1) + '" fill="' + (v >= 0 ? '#39ff14' : '#ff1744') + '" opacity=".8"/>'; }).join('');
    var price = part.map(function (r, i) { return (i ? 'L' : 'M') + X(i).toFixed(1) + ',' + YP(r[1] > 0 ? r[1] : pl).toFixed(1); }).join('');
    var cline = cvd.map(function (v, i) { return (i ? 'L' : 'M') + X(i).toFixed(1) + ',' + YC(v).toFixed(1); }).join('');
    var yrs = '', lastY = ''; part.forEach(function (r, i) { var y = r[0].slice(0, 4); if (y !== lastY && i > 0) yrs += '<line class="g" x1="' + X(i).toFixed(1) + '" x2="' + X(i).toFixed(1) + '" y1="' + T + '" y2="' + (Ht - B) + '"/><text x="' + (X(i) + 3).toFixed(1) + '" y="' + (Ht - 8) + '">' + y + '</text>'; lastY = y; });
    var lastP = part[part.length - 1][1];
    svg.innerHTML = yrs +
      '<text x="' + (L - 6) + '" y="' + (top + 10) + '" text-anchor="end" style="fill:#f7931a">' + esc(String(ph)) + '</text><text x="' + (L - 6) + '" y="' + bot + '" text-anchor="end" style="fill:#f7931a">' + esc(String(pl)) + '</text>' +
      '<text x="' + (Wd - R + 6) + '" y="' + (YC(ch) + 10).toFixed(1) + '" style="fill:#4fc3f7">' + money(ch, true) + '</text><text x="' + (Wd - R + 6) + '" y="' + YC(cl).toFixed(1) + '" style="fill:#4fc3f7">' + money(cl, true) + '</text>' +
      '<text x="' + (L + 4) + '" y="' + (nb0 + 10) + '">daily buy minus sell, biggest ' + money(nm) + '</text>' +
      '<line class="z" x1="' + L + '" x2="' + (Wd - R) + '" y1="' + mid.toFixed(1) + '" y2="' + mid.toFixed(1) + '"/>' + bars +
      '<path d="' + cline + '" fill="none" stroke="#4fc3f7" stroke-width="1.4" opacity=".9"/>' +
      '<path d="' + price + '" fill="none" stroke="#f7931a" stroke-width="1.6"/>' +
      '<text x="' + (L + 4) + '" y="' + (top + 10) + '"><tspan style="fill:#f7931a">price (log)</tspan> · <tspan style="fill:#4fc3f7">cumulative volume delta over the range</tspan></text>' +
      '<line id="cp-coin-x" class="g" x1="0" x2="0" y1="' + T + '" y2="' + (Ht - B) + '" style="display:none;stroke:#8a919e"/>';
    svg.onmousemove = function (e) {
      var r = svg.getBoundingClientRect ? svg.getBoundingClientRect() : { left: 0, width: Wd };
      var x = ((e.clientX - r.left) / (r.width || Wd)) * Wd, i = Math.round((x - L) / (Wd - L - R) * (part.length - 1));
      if (i < 0 || i >= part.length) return;
      var ln = $('cp-coin-x'); if (ln) { ln.setAttribute('x1', X(i)); ln.setAttribute('x2', X(i)); ln.style.display = ''; }
      var rr = part[i];
      tipShow(e, '<b>' + esc(doc.s) + ' · ' + esc(rr[0]) + '</b><br>Close ' + esc(String(rr[1])) + '<br>Traded ' + money(rr[2]) + ' · buy share ' + pct(rr[2] ? rr[3] / rr[2] : null) +
        '<br>Buy minus sell ' + money(2 * rr[3] - rr[2], true) + '<br>Delta since range start ' + money(cvd[i], true) + (rr[6] ? '<br>' + rr[6].toLocaleString() + ' trades' : ''));
    };
    svg.onmouseleave = function () { tipHide(); var ln = $('cp-coin-x'); if (ln) ln.style.display = 'none'; };
    var c = C[doc.s] || {};
    $('cp-coin-note').innerHTML = esc(name(c)) + ' (' + esc(doc.s) + '): last close ' + esc(String(lastP)) + ' on ' + esc(doc.as_of) + '. Over the range buyers ' + (cvd[cvd.length - 1] >= 0 ? 'out-bought sellers by ' : 'were out-sold by ') + money(Math.abs(cvd[cvd.length - 1])) +
      '. 30 days: ' + money(w(c, '30d').net, true) + ' net, buy share ' + pct(w(c, '30d').share) + ', ' + esc(c.state || '') + '. Data since ' + esc(rows[0][0]) + ' · ' + esc(doc.source || '') +
      ' · <a href="/chart-pro.html?t=' + encodeURIComponent(doc.s + 'USD') + '">open on the second chart</a>';
    var yrs2 = (doc.years || []).slice().reverse();
    $('cp-coin-years').innerHTML = '<table class="cp-t"><thead><tr><th class="cp-n">Year</th><th>Dollars traded</th><th>Bought</th><th>Net</th><th>Buy share</th><th>Price</th><th>Volume vs year before</th><th>Days</th></tr></thead><tbody>' +
      yrs2.map(function (y) {
        return '<tr data-y="' + y[0] + '"><th class="cp-n"><b>' + y[0] + '</b></th><td>' + money(y[1]) + '</td><td>' + money(y[2]) + '</td><td class="cp-c" style="' + shareStyle(y[4]) + '">' + money(y[3], true) + '</td>' +
          '<td class="cp-c" style="' + shareStyle(y[4]) + '">' + pct(y[4]) + '</td><td class="cp-c" style="' + cellStyle(y[6], 100) + '">' + fp(y[6]) + '</td><td class="cp-c" style="' + cellStyle(y[7], 100) + '">' + fp(y[7]) + '</td><td>' + y[5] + '</td></tr>';
      }).join('') + '</tbody></table>';
  }
  function drawCoin() {
    chips($('cp-crange'), [['1y', '1 year'], ['3y', '3 years'], ['all', 'Since listing']], S.crange, function (k) { S.crange = k; drawCoin(); });
    var s = S.coin;
    if (COIN[s]) { drawCoinChart(COIN[s]); return; }
    $('cp-coin-note').textContent = 'Loading ' + s + '…';
    gj('data/crypto-pressure/c/' + encodeURIComponent(s) + '.json').then(function (doc) {
      if (!doc || !doc.rows) { $('cp-coin-note').textContent = 'No tape for ' + s + ' yet.'; return; }
      COIN[s] = doc; if (S.coin === s) drawCoinChart(doc);
    });
  }
  function drawCoinSel() {
    var sel = $('cp-coin-sel'); if (!sel) return;
    sel.innerHTML = ORDER.map(function (s) { var c = C[s]; return '<option value="' + esc(s) + '"' + (s === S.coin ? ' selected' : '') + '>' + esc(s) + ' · ' + esc(name(c)) + '</option>'; }).join('');
    sel.value = S.coin;
    sel.onchange = function () { openCoin(sel.value, false); };
  }

  /* ---------------------------------------------------------------- method */
  function drawMethod() {
    var src = (D.source || []).map(function (s) { return '<li><a href="' + esc(s.url) + '" rel="noopener">' + esc(s.name) + '</a>: ' + esc(s.note) + '</li>'; }).join('');
    var notes = Object.keys(D.notes || {});
    $('cp-method').innerHTML = '<ul>' + (D.method || []).map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul>' +
      '<p class="cp-note">Sources:</p><ul>' + src + '</ul>' +
      '<p class="cp-note">History starts ' + esc(D.first_day || '') + ' (Binance opened in July 2017; a coin starts when its USDT pair listed). ' + D.coins.length + ' coins read' +
      (notes.length ? ' · notes: ' + esc(notes.slice(0, 12).join(', ')) : '') + ' · engine ' + esc(D.engine) + ' ' + esc(D.version) + ', written ' + esc(D.generated_at) + '.</p>';
  }

  function drawAll() { drawTiles(); drawImbalance(); drawGrid(); drawMap(); drawBoards(); drawMonths(); drawYears(); drawCoinSel(); drawCoin(); drawMethod(); }

  function start() {
    gj('data/crypto-pressure.json').then(function (doc) {
      if (!doc || !doc.coins) { $('cp-status').textContent = 'The first run of the engine is pending; this page fills in after it.'; return; }
      D = doc; C = {};
      D.coins.forEach(function (c) { C[c.s] = c; });
      ORDER = D.coins.map(function (c) { return c.s; }).filter(function (s) { return s !== BTC; }).sort(function (a, b) { return vol30(C[b]) - vol30(C[a]); });
      if (C[BTC]) ORDER.unshift(BTC);
      var h = location.hash && /^#c=/.test(location.hash) ? decodeURIComponent(location.hash.slice(3)).toUpperCase() : null;
      if (h && C[h]) S.coin = h;
      var d = new Date(D.as_of + 'T12:00:00Z');
      $('cp-status').textContent = 'Days to ' + d.toLocaleDateString(undefined, { weekday: 'short', month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' }) + ' (UTC) · ' + D.coins.length + ' coins · updated daily at 00:40 UTC';
      H = null;
      drawAll();
      if (h && C[h]) { var t = $('s-coin'); if (t && t.scrollIntoView) setTimeout(function () { t.scrollIntoView({ block: 'start' }); }, 300); }
      var rt; window.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { drawMap(); drawImbalance(); if (COIN[S.coin]) drawCoinChart(COIN[S.coin]); }, 200); });
      gj('data/crypto-pressure/history.json').then(function (hh) { H = hh || { rows: [], cols: [] }; drawImbalance(); });
    });
  }
  window.JHCryptoPressure = { version: '1.0.0', state: S, open: openCoin };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
