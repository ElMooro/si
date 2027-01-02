/* jh-asset-map.js 1.0.0 - ETF, bond, commodity and crypto treemaps (Khalid 2026-12-16: "In market cap - s&p500 treemap
   you should also add etf, commodities, crypto, bonds to each their own heatmap").
   Drawn the same way as the S&P 500 map (market-map.html): tile area = size, colour = % change over the chosen window,
   largest first, grouped blocks. Data: data/<kind>-map.json written by justhodl-market-map (asset_maps.py) every
   5 minutes from documents already in the system. The page sets <body data-kind="etf|bond|commodity|crypto">. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var KIND = document.body.getAttribute('data-kind') || 'etf';
  var DOC = 'data/' + KIND + '-map.json';
  var SCALES = {
    etf: { c: 3, w: 5, m1: 10, m3: 18, m6: 28, y1: 45 },
    bond: { c: 0.6, w: 1.2, m1: 2.5, m3: 5, m6: 7, y1: 12 },
    commodity: { c: 3, w: 6, m1: 12, m3: 20, m6: 30, y1: 50 },
    crypto: { c: 6, w: 15, m1: 30, m3: 50, m6: 80, y1: 120 }
  };
  var SCALE = SCALES[KIND] || SCALES.etf;
  var KNAME = { c: KIND === 'crypto' ? '24 hours' : '1 day', w: '1 week', m1: '1 month', m3: '3 months', m6: '6 months', y1: '1 year' };
  var KSHORT = { c: KIND === 'crypto' ? '24H' : '1D', w: '1W', m1: '1M', m3: '3M', m6: '6M', y1: '1Y' };
  var NOUN = { etf: 'funds', bond: 'bond funds', commodity: 'markets', crypto: 'coins' }[KIND];
  var D = null, K = 'c';
  var $ = function (id) { return document.getElementById(id); };
  var esc = function (s) { return String(s == null ? '—' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); };

  function gj(p) {
    var bust = '?t=' + Date.now();
    return fetch('https://justhodl.ai/' + p + bust).then(function (r) { if (r.ok) return r.json(); throw 0; })
      .catch(function () { return fetch(PX + '/' + p + bust).then(function (r) { return r.ok ? r.json() : null; }); })
      .catch(function () { return null; });
  }
  function col(v, k) {
    if (v == null || !isFinite(v)) return '#2b3142';
    var x = Math.max(-1, Math.min(1, v / (SCALE[k] || 10)));
    if (window.JHDesign && JHDesign.diverging) return JHDesign.diverging(x);
    var l = function (a, b, t) { return Math.round(a + (b - a) * t); };
    var G = [48, 204, 90], M = [65, 69, 84], R = [246, 53, 56], E = x >= 0 ? G : R, t = Math.abs(x);
    return 'rgb(' + l(M[0], E[0], t) + ',' + l(M[1], E[1], t) + ',' + l(M[2], E[2], t) + ')';
  }
  function ink(bg) { return (window.JHDesign && JHDesign.ink) ? JHDesign.ink(bg) : '#f2f4f7'; }
  function squarify(items, x, y, w, h, out) {
    if (!items.length) return;
    if (items.length === 1) { out.push(Object.assign({}, items[0], { x: x, y: y, w: w, h: h })); return; }
    var total = items.reduce(function (s, i) { return s + i.v; }, 0);
    var row = [], rest = items.slice(), horiz = w >= h, side = horiz ? h : w;
    function worst(r, len) {
      var s = r.reduce(function (a, b) { return a + b.v; }, 0), sw = s / total * (horiz ? w : h), m = 0;
      r.forEach(function (it) { var q = it.v / s * len; m = Math.max(m, Math.max(sw / q, q / sw)); });
      return m;
    }
    while (rest.length) {
      var cand = row.concat([rest[0]]);
      var wc = row.length ? worst(row, side) : Infinity, wn = worst(cand, side);
      if (wn <= wc) { row = cand; rest.shift(); } else break;
    }
    var s = row.reduce(function (a, b) { return a + b.v; }, 0), frac = s / total;
    if (horiz) {
      var rw = w * frac, cy = y;
      row.forEach(function (it) { var ih = h * (it.v / s); out.push(Object.assign({}, it, { x: x, y: cy, w: rw, h: ih })); cy += ih; });
      squarify(rest, x + rw, y, w - rw, h, out);
    } else {
      var rh = h * frac, cx = x;
      row.forEach(function (it) { var iw = w * (it.v / s); out.push(Object.assign({}, it, { x: cx, y: y, w: iw, h: rh })); cx += iw; });
      squarify(rest, x, y + rh, w, h - rh, out);
    }
  }
  function fmtp(v) { if (v == null || !isFinite(v)) return '—'; if (Math.abs(v) < 0.005) return '0.00%'; return (v > 0 ? '+' : '') + v.toFixed(2) + '%'; }
  function money(v) {
    if (v == null || !isFinite(v)) return '—';
    var a = Math.abs(v), s = v < 0 ? '-' : '';
    return s + '$' + (a >= 1e12 ? (a / 1e12).toFixed(2) + 'T' : a >= 1e9 ? (a / 1e9).toFixed(1) + 'B' : (a / 1e6).toFixed(0) + 'M');
  }
  function price(v) { return v == null ? '—' : v >= 1000 ? v.toLocaleString(undefined, { maximumFractionDigits: 2 }) : v >= 1 ? v.toFixed(2) : v.toPrecision(4); }
  function wavg(arr, k) { var s = 0, w = 0; arr.forEach(function (t) { var v = t[k]; if (v == null || !isFinite(v) || !(t.sz > 0)) return; s += v * t.sz; w += t.sz; }); return w ? s / w : null; }
  function cls(v) { return v == null ? '' : v >= 0 ? 'gn' : 'rd'; }
  function dayWord(d) { if (!d) return ''; var x = new Date(String(d).slice(0, 10) + 'T12:00:00Z'); return x.toLocaleDateString(undefined, { weekday: 'short', month: 'short', day: 'numeric', timeZone: 'UTC' }); }
  function groupsOf(tiles) {
    var by = {};
    tiles.forEach(function (t) { (by[t.g] = by[t.g] || []).push(t); });
    return Object.keys(by).map(function (g) { var a = by[g]; return { g: g, arr: a, v: a.reduce(function (x, y) { return x + y.sz; }, 0) }; })
      .sort(function (a, b) { return b.v - a.v; });
  }

  function renderTf() {
    var avail = (D.windows || ['c', 'w', 'm1', 'm3', 'm6', 'y1']).filter(function (k) {
      return (D.tiles || []).some(function (t) { return t[k] != null; });
    });
    if (avail.indexOf(K) < 0) K = avail[0] || 'c';
    $('tf').innerHTML = avail.map(function (k) { return '<span data-k="' + k + '"' + (k === K ? ' class="on"' : '') + '>' + KSHORT[k] + '</span>'; }).join('');
  }
  function renderStrip(tiles, groups) {
    var up = tiles.filter(function (t) { return (t[K] || 0) > 0; }).length, dn = tiles.filter(function (t) { return (t[K] || 0) < 0; }).length;
    var chip = function (name, v, big) {
      return '<div class="chip' + (big ? ' big' : '') + '" style="border-color:' + (v == null ? 'var(--border)' : col(v, K)) + '"><span>' + esc(name) + '</span><b class="' + cls(v) + '">' + fmtp(v) + '</b></div>';
    };
    $('strip').innerHTML = chip('All ' + NOUN + ' (size-weighted)', wavg(tiles, K), true) +
      '<div class="chip big"><span>Up / down</span><b><span class="gn">' + up + '</span> / <span class="rd">' + dn + '</span></b><i class="ad"><i style="width:' + (100 * up / Math.max(1, up + dn)).toFixed(1) + '%"></i></i></div>' +
      groups.map(function (g) { return chip(g.g, wavg(g.arr, K)); }).join('');
  }
  function render() {
    if (!D) return;
    var el = $('map'), W = el.clientWidth, H = el.clientHeight;
    var tiles = (D.tiles || []).filter(function (t) { return t.sz > 0; });
    var groups = groupsOf(tiles), blocks = [], html = '';
    squarify(groups.map(function (g) { return { v: g.v, g: g.g, arr: g.arr }; }), 0, 0, W, H, blocks);
    blocks.forEach(function (b) {
      var gv = wavg(b.arr, K);
      html += '<div class="secblk" style="left:' + b.x + 'px;top:' + b.y + 'px;width:' + b.w + 'px;height:' + b.h + 'px"><div class="seclab">' + esc(b.g).toUpperCase() + (gv == null ? '' : ' <em class="' + cls(gv) + '">' + fmtp(gv) + '</em>') + '</div></div>';
      var inner = [];
      squarify(b.arr.map(function (t) { return { v: t.sz, t: t }; }).sort(function (a, c) { return c.v - a.v; }), b.x, b.y + 16, b.w, Math.max(b.h - 16, 1), inner);
      inner.forEach(function (it) {
        var t = it.t, v = t[K], fs = Math.max(8, Math.min(22, Math.sqrt(it.w * it.h) / 4.2));
        var bg = col(v, K), lab = t.t;
        // Commodity tiles carry the market's name when it fits on one line, else its symbol; text shrinks to the tile.
        var fit = function (s) { return (it.w - 8) / (String(s).length * 0.62); };
        if (KIND === 'commodity' && t.n && fit(t.n) >= 9) lab = t.n;
        fs = Math.max(7, Math.min(fs, fit(lab)));
        html += '<div class="tile' + (t.stale ? ' stale' : '') + (t.no_oi ? ' flag' : '') + '" data-t="' + esc(t.t) + '" style="left:' + it.x + 'px;top:' + it.y + 'px;width:' + it.w + 'px;height:' + it.h + 'px;background:' + bg + ';color:' + ink(bg) + '">' +
          (it.w > 34 && it.h > 22 ? '<b style="font-size:' + fs.toFixed(1) + 'px;white-space:nowrap">' + esc(lab) + '</b>' : '') +
          (it.w > 46 && it.h > 34 ? '<span style="font-size:' + Math.max(8, fs * 0.62) + 'px">' + fmtp(v) + '</span>' : '') + '</div>';
      });
    });
    el.innerHTML = html;
    var q = $('q').value.trim().toUpperCase();
    if (q) document.querySelectorAll('.tile').forEach(function (x) { x.classList.toggle('dim', x.dataset.t.toUpperCase().indexOf(q) < 0); });
    renderStrip(tiles, groups);
    var lo = -SCALE[K], hi = SCALE[K];
    $('lg').innerHTML = lo + '% ' + [0, .17, .33, .5, .67, .83, 1].map(function (t) { return '<i style="background:' + col(lo + t * (hi - lo), K) + '"></i>'; }).join('') + ' +' + hi + '%';
    var when = D.live ? '<span class="live">● LIVE</span> ' + esc(dayWord(D.as_of)) : 'Close of ' + esc(dayWord(D.as_of));
    $('meta').innerHTML = when + ' · ' + tiles.length + ' ' + NOUN + ' · tile size = ' + esc((D.size_label || '').toLowerCase()) + ' · colour = ' + esc(KNAME[K]) +
      ' · updated ' + esc(new Date(D.generated_at).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }));
    renderTables(tiles, groups);
  }
  function renderTables(tiles, groups) {
    var ks = (D.windows || []).filter(function (k) { return tiles.some(function (t) { return t[k] != null; }); });
    var tot = tiles.reduce(function (a, t) { return a + t.sz; }, 0);
    var gh = '<table class="ch"><thead><tr><th>Group</th><th>' + esc(D.size_label) + '</th><th>Share</th><th>Count</th>' + ks.map(function (k) { return '<th>' + KSHORT[k] + '</th>'; }).join('') + '</tr></thead><tbody>' +
      groups.map(function (g) {
        return '<tr><td><b>' + esc(g.g) + '</b></td><td>' + money(g.v) + '</td><td>' + (100 * g.v / tot).toFixed(1) + '%</td><td>' + g.arr.length + '</td>' +
          ks.map(function (k) { var v = wavg(g.arr, k); return '<td class="' + cls(v) + '">' + fmtp(v) + '</td>'; }).join('') + '</tr>';
      }).join('') + '</tbody></table>';
    $('groups').innerHTML = gh;
    // Movers among the bigger names (top half by size) so a tiny fund can't fill the list.
    var big = tiles.slice().sort(function (a, b) { return b.sz - a.sz; }).slice(0, Math.max(20, Math.ceil(tiles.length / 2)))
      .filter(function (t) { return t[K] != null; });
    var srt = big.slice().sort(function (a, b) { return b[K] - a[K]; });
    var row = function (t) { return '<tr><td><b>' + esc(t.t) + '</b> <span class="nm">' + esc(t.n) + '</span></td><td class="' + cls(t[K]) + '">' + fmtp(t[K]) + '</td><td>' + money(t.sz) + '</td></tr>'; };
    var head = '<table class="ch"><thead><tr><th>Name</th><th>' + KSHORT[K] + '</th><th>' + esc(D.size_label) + '</th></tr></thead><tbody>';
    $('up').innerHTML = head + srt.slice(0, 10).map(row).join('') + '</tbody></table>';
    $('dn').innerHTML = head + srt.slice(-10).reverse().map(row).join('') + '</tbody></table>';
    $('mvk').textContent = KNAME[K];
  }
  function tipHtml(d) {
    var tot = (D.tiles || []).reduce(function (a, x) { return a + (x.sz || 0); }, 0);
    var h = '<b>' + esc(d.t) + '</b> · ' + esc(d.n) + '<br><span class="g">' + esc(d.g) + (d.g2 ? ' · ' + esc(d.g2) : '') + '</span>';
    h += '<br>' + esc(D.size_label) + ' ' + money(d.sz) + (tot ? ' · ' + (100 * d.sz / tot).toFixed(2) + '% of the map' : '');
    if (d.no_oi) h += '<br><span class="w">CFTC report gives no open interest value: drawn at a small fixed size</span>';
    if (d.px != null) h += '<br>Price ' + price(d.px) + (KIND === 'commodity' && d.g2 ? ' ' + esc(d.g2) : '') + (d.lv ? ' <span class="live">live</span>' : '');
    if (d.stale) h += '<br><span class="w">no price yet today</span>';
    if (d.h1 != null) h += '<br>1H ' + fmtp(d.h1);
    h += '<br>' + KSHORT.c + ' ' + fmtp(d.c) + ' · 1W ' + fmtp(d.w) + '<br>1M ' + fmtp(d.m1) + ' · 3M ' + fmtp(d.m3);
    if (d.m6 != null || d.y1 != null) h += '<br>6M ' + fmtp(d.m6) + ' · 1Y ' + fmtp(d.y1);
    if (d.ytd != null) h += '<br>Year to date ' + fmtp(d.ytd);
    if (d.f5 != null) h += '<br>Money in / out, 5 days: <span class="' + cls(d.f5) + '">' + money(d.f5 * 1e6) + '</span>';
    if (d.cot) h += '<br>' + esc(d.cot.who) + ' net ' + (d.cot.net > 0 ? 'long ' : 'short ') + Math.abs(d.cot.net) + '% of open interest (' + esc(d.cot.date) + ')';
    if (d.rk) h += '<br>CoinMarketCap rank ' + d.rk;
    return h;
  }

  $('tf').onclick = function (e) { var k = e.target.dataset.k; if (!k) return; K = k; renderTf(); render(); };
  $('q').addEventListener('input', render);
  var tip = $('tip');
  $('map').addEventListener('mousemove', function (e) {
    var t = e.target.closest('.tile'); if (!t) { tip.style.display = 'none'; return; }
    var d = (D.tiles || []).find(function (x) { return x.t === t.dataset.t; }); if (!d) return;
    tip.style.display = 'block'; tip.style.left = Math.min(e.clientX + 14, window.innerWidth - 300) + 'px'; tip.style.top = Math.min(e.clientY + 14, window.innerHeight - 220) + 'px';
    tip.innerHTML = tipHtml(d);
  });
  $('map').addEventListener('mouseleave', function () { tip.style.display = 'none'; });
  window.addEventListener('resize', render);
  $('dl').onclick = function () {
    if (!D) return;
    var cols = ['t', 'n', 'g', 'g2', 'sz', 'px', 'c', 'w', 'm1', 'm3', 'm6', 'y1'];
    var csv = [cols.join(',')].concat((D.tiles || []).map(function (r) { return cols.map(function (c) { var v = r[c]; return v == null ? '' : '"' + String(v).replace(/"/g, '""') + '"'; }).join(','); })).join('\n');
    var a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([csv], { type: 'text/csv' })); a.download = 'justhodl-' + KIND + '-map.csv'; a.click();
  };
  function load(first) {
    return gj(DOC).then(function (n) {
      if (!n) { if (first) $('meta').textContent = 'The first build of this map is still on its way.'; return; }
      if (D && n.generated_at === D.generated_at) return;
      D = n; renderTf(); render();
      $('note').textContent = (D.methodology || '') + ' Sources: ' + (D.sources || []).map(function (s) { return s.name; }).join('; ') + '. v' + D.version + ', built ' + D.generated_at + '. Research, not advice.';
    });
  }
  load(true);
  setInterval(function () { if (!document.hidden) load(false); }, 300000);
})();
