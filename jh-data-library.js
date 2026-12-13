/* jh-data-library.js 1.0.0: the data library (library.html) over justhodl-data-library's data/library/ files.
 *
 * Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... ecb engine and
 * page should have every single data from ecb on it where I can easily find it, view it and open it on chart, fred,
 * same thing etc."
 *
 *   library.html                 every provider, grouped, with how much each holds, and a search over everything
 *   library.html?p=fred          one provider: its categories, every series (1,000 to a page), search, View, Chart
 *   library.html?p=ecb&ds=ecb:EXR   one dataset's series (through the data proxy's /browse), with filters
 *
 * View draws the series in the page with its change from a year earlier (since 1996 where the source goes back that
 * far); Chart opens it on the full chart (/chart.html?s=<id>, stocks and funds /chart.html?symbol=<ticker>).
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHDataLibrary = api;
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var VERSION = '1.2.2';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var LIB = 'data/library/';
  var C = { line: '#F0B429', up: '#5cc8a8', down: '#e07a6a', grid: '#2B2820', dim: '#8a836f', txt: '#e8e2d4' };
  // FRED may show only the last ten years of the S&P 500 (its licence); the quick view draws the index's own history
  var LONG_ALT = { 'fred:SP500': ['^GSPC', 'FRED keeps only the last ten years of the S&P 500 under its licence, so this view draws the index history from Yahoo Finance.'] };
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

  function isNum(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function n0(v) { return isNum(v) ? Math.round(v).toLocaleString('en-US') : '–'; }
  function big(v) {
    if (!isNum(v)) return '–';
    if (v >= 1e9) return (v / 1e9).toFixed(1) + ' billion';
    if (v >= 1e6) return (v / 1e6).toFixed(1) + ' million';
    return n0(v);
  }
  function ago(h) {
    if (!isNum(h)) return '';
    if (h < 1) return 'updated within the hour';
    if (h < 48) return 'updated ' + Math.round(h) + ' h ago';
    return 'updated ' + Math.round(h / 24) + ' days ago';
  }
  var LOCAL_SEARCH = ['eia', 'lib'];
  function chartHref(row) { return row[2] === 'i' ? '/chart.html?symbol=' + encodeURIComponent(row[0]) : '/chart.html?s=' + encodeURIComponent(row[0]); }
  function libHref(q) {
    var parts = [];
    Object.keys(q).forEach(function (k) { if (q[k] != null && q[k] !== '') parts.push(k + '=' + encodeURIComponent(q[k])); });
    return '/library.html' + (parts.length ? '?' + parts.join('&') : '');
  }
  function holds(p) {
    var bits = [];
    if (p.series) bits.push(n0(p.series) + ' series');
    if (p.datasets) bits.push(n0(p.datasets) + ' datasets' + (p.series_in_datasets ? ' (' + big(p.series_in_datasets) + ' series inside)' : ''));
    if (p.symbols) bits.push(n0(p.symbols) + ' symbols');
    if (!bits.length) bits.push((p.files ? n0(p.files) + ' stored files' : 'stored files'));
    return bits.join(' · ');
  }

  /* ------------------------------------------------------------ year change and the small chart */
  function monthly(obs) {
    var out = [], last = null;
    for (var i = 0; i < obs.length; i++) {
      var d = String(obs[i][0]), v = +obs[i][1];
      if (!isNum(v) || d.length < 4) continue;
      var m = d.length >= 7 ? d.slice(0, 7) : d.slice(0, 4) + '-12';
      if (last && last[0] === m) last[1] = v; else { last = [m, v]; out.push(last); }
    }
    return out;
  }
  function isRateUnit(unit, values) {
    var u = String(unit || '').toLowerCase();
    if (/percent|%|rate|ratio|index points? change|basis/.test(u)) return true;
    for (var i = 0; i < values.length; i++) if (values[i] <= 0) return true;
    return false;
  }
  function yearChange(mon, points) {
    var at = {};
    mon.forEach(function (r) { at[r[0]] = r[1]; });
    return mon.map(function (r) {
      var y = +r[0].slice(0, 4) - 1, prev = at[y + r[0].slice(4)];
      if (!isNum(prev)) return [r[0], null];
      return [r[0], points ? r[1] - prev : (prev === 0 ? null : (r[1] / prev - 1) * 100)];
    });
  }
  function mLabel(m) { return MONTHS[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4); }
  function fmt(v) {
    if (!isNum(v)) return '–';
    var a = Math.abs(v);
    return a >= 1e5 ? Math.round(v).toLocaleString('en-US') : a >= 100 ? v.toFixed(1) : a >= 1 ? v.toFixed(2) : v.toPrecision(3);
  }

  function drawChart(host, data, span) {
    var mon = monthly(data.obs || []);
    if (mon.length < 2) { host.innerHTML = '<div class="dl-fine">This series has too few readings to draw.</div>'; return; }
    var points = isRateUnit(data.unit, mon.map(function (r) { return r[1]; }));
    var yc = yearChange(mon, points);
    var from = span === 'all' ? mon[0][0] : span === '1996' ? '1996-01' : (+mon[mon.length - 1][0].slice(0, 4) - +span) + mon[mon.length - 1][0].slice(4);
    var lo = 0;
    while (lo < mon.length - 2 && mon[lo][0] < from) lo++;
    var M = mon.slice(lo), Y = yc.slice(lo);
    var W = Math.max(300, host.clientWidth || 640), H1 = 170, H2 = 80, padL = 8, padR = 62, top = 10, gap = 18;
    var vals = M.map(function (r) { return r[1]; }), vmin = Math.min.apply(null, vals), vmax = Math.max.apply(null, vals);
    if (vmin === vmax) { vmin -= 1; vmax += 1; }
    var ys = Y.map(function (r) { return r[1]; }).filter(isNum);
    var ymax = ys.length ? Math.max.apply(null, ys.map(Math.abs)) : 1;
    if (!(ymax > 0)) ymax = 1;
    var n = M.length, iw = W - padL - padR;
    function x(i) { return padL + (n === 1 ? iw / 2 : i * iw / (n - 1)); }
    function y1(v) { return top + (1 - (v - vmin) / (vmax - vmin)) * H1; }
    var base2 = top + H1 + gap + H2 / 2;
    function y2(v) { return base2 - (v / ymax) * (H2 / 2); }
    var path = M.map(function (r, i) { return (i ? 'L' : 'M') + x(i).toFixed(1) + ' ' + y1(r[1]).toFixed(1); }).join('');
    var bw = Math.max(1, iw / n - (n > 200 ? 0 : 1));
    var bars = Y.map(function (r, i) {
      if (!isNum(r[1])) return '';
      var yy = y2(r[1]);
      return '<rect x="' + (x(i) - bw / 2).toFixed(1) + '" y="' + Math.min(yy, base2).toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + Math.max(0.6, Math.abs(base2 - yy)).toFixed(1) + '" fill="' + (r[1] >= 0 ? C.up : C.down) + '"/>';
    }).join('');
    var ticks = '', lastYear = null, step = Math.max(1, Math.ceil((+M[n - 1][0].slice(0, 4) - +M[0][0].slice(0, 4)) / 8));
    M.forEach(function (r, i) {
      var yr = +r[0].slice(0, 4);
      if (r[0].slice(5) === '01' && yr % step === 0 && yr !== lastYear) {
        lastYear = yr;
        ticks += '<line x1="' + x(i).toFixed(1) + '" x2="' + x(i).toFixed(1) + '" y1="' + top + '" y2="' + (top + H1 + gap + H2) + '" stroke="' + C.grid + '"/>' +
          '<text class="dl-ax" x="' + (x(i) + 3).toFixed(1) + '" y="' + (top + H1 + 13) + '">' + yr + '</text>';
      }
    });
    var svg = '<svg class="dl-svg" viewBox="0 0 ' + W + ' ' + (top + H1 + gap + H2 + 6) + '" width="' + W + '" height="' + (top + H1 + gap + H2 + 6) + '" role="img" aria-label="' + esc(data.name || data.id) + '">' + ticks +
      '<path d="' + path + '" fill="none" stroke="' + C.line + '" stroke-width="1.6"/>' +
      '<text class="dl-ax" x="' + (W - padR + 6) + '" y="' + (y1(vmax) + 4).toFixed(1) + '">' + esc(fmt(vmax)) + '</text>' +
      '<text class="dl-ax" x="' + (W - padR + 6) + '" y="' + (y1(vmin) + 4).toFixed(1) + '">' + esc(fmt(vmin)) + '</text>' +
      '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + base2 + '" y2="' + base2 + '" stroke="' + C.dim + '" stroke-width="0.6"/>' + bars +
      '<text class="dl-ax" x="' + (W - padR + 6) + '" y="' + (y2(ymax) + 9).toFixed(1) + '">' + (points ? '+' + fmt(ymax) : '+' + fmt(ymax) + '%') + '</text>' +
      '<line class="dl-cross" x1="0" x2="0" y1="' + top + '" y2="' + (top + H1 + gap + H2) + '" stroke="' + C.dim + '" visibility="hidden"/></svg>';
    var lastY = null;
    for (var k = Y.length - 1; k >= 0; k--) if (isNum(Y[k][1])) { lastY = Y[k]; break; }
    host.innerHTML = '<div class="dl-tip" aria-live="polite">' + tipText(M[n - 1], lastY, points) + '</div>' + svg +
      '<div class="dl-fine">Line: the reading (month-end where the source is daily). Bars: the change from a year earlier ' + (points ? 'in points' : 'in percent') + ', green up, red down.</div>';
    var el = host.querySelector('svg'), cross = host.querySelector('.dl-cross'), tip = host.querySelector('.dl-tip');
    function move(ev) {
      var rect = el.getBoundingClientRect(), px = ((ev.touches ? ev.touches[0].clientX : ev.clientX) - rect.left) * (W / rect.width);
      var i = Math.max(0, Math.min(n - 1, Math.round((px - padL) / (iw / Math.max(1, n - 1)))));
      cross.setAttribute('x1', x(i)); cross.setAttribute('x2', x(i)); cross.setAttribute('visibility', 'visible');
      tip.innerHTML = tipText(M[i], Y[i], points);
    }
    el.addEventListener('mousemove', move);
    el.addEventListener('touchmove', move, { passive: true });
    el.addEventListener('mouseleave', function () { cross.setAttribute('visibility', 'hidden'); });
  }
  function tipText(m, y, points) {
    if (!m) return '';
    var yv = y && isNum(y[1]) ? (y[1] >= 0 ? '+' : '−') + fmt(Math.abs(y[1])) + (points ? ' pts' : '%') : '–';
    return '<b>' + esc(mLabel(m[0])) + '</b> <span>' + esc(fmt(m[1])) + '</span> <span>year change ' + esc(yv) + '</span>';
  }

  /* ------------------------------------------------------------ the page */
  function mount(win, opts) {
    opts = opts || {};
    var doc = win.document, rootEl = doc.getElementById(opts.root || 'dl-root');
    if (!rootEl) return null;
    var fetchJSON = opts.fetchJSON || function (url) {
      return win.fetch(url, { cache: 'default' }).then(function (r) { if (!r.ok) throw new Error('status ' + r.status); return r.json(); });
    };
    function lib(path) {
      return fetchJSON('/' + LIB + path).catch(function () { return fetchJSON('https://justhodl.ai/' + LIB + path); });
    }
    var params = new win.URLSearchParams(win.location.search);
    var S = { p: params.get('p'), c: params.get('c'), pg: +(params.get('pg') || 0), ds: params.get('ds'), q: params.get('q') || '', off: +(params.get('off') || 0) };
    var index = null, head = null, rows = [], timer = null;

    function go(q) { win.location.href = libHref(q); }
    function status(text, warn) { return '<div class="dl-status' + (warn ? ' dl-warn' : '') + '">' + text + '</div>'; }

    function rowHTML(r, i) {
      var range = (r[5] || '') + (r[5] || r[6] ? ' – ' : '') + (r[6] || '');
      var count = r[2] === 'd' ? (isNum(r[7]) ? n0(r[7]) + ' series' : 'dataset') : (isNum(r[7]) ? n0(r[7]) + ' obs' : '');
      var acts = r[2] === 'x' ? '<span class="dl-fine">kept as a file</span>' : r[2] === 'd'
        ? '<a class="dl-btn dl-pri" href="' + esc(libHref({ p: S.p || provOf(r[0]), ds: r[0] })) + '">Open</a>'
        : (r[2] === 's' || r[2] === 'i' ? '<button class="dl-btn" data-view="' + i + '">View</button>' : '') + '<a class="dl-btn dl-pri" href="' + esc(chartHref(r)) + '" target="_blank" rel="noopener">Chart</a>';
      return '<tr><td class="l"><div class="dl-t">' + esc(r[1]) + '</div><div class="dl-id">' + esc(r[0]) + '</div></td>' +
        '<td class="dl-h">' + esc(r[4] || '') + '</td><td class="dl-h dl-u">' + esc(r[3] || '') + '</td><td class="dl-h">' + esc(range) + '</td>' +
        '<td class="dl-h">' + esc(count) + '</td><td class="dl-acts">' + acts + '</td></tr>' +
        '<tr class="dl-viewrow" data-for="' + i + '" hidden><td colspan="6"><div class="dl-view"></div></td></tr>';
    }
    function provOf(id) { var k = String(id).indexOf(':'); return k > 0 ? String(id).slice(0, k).toLowerCase() : 'instrument'; }
    function table(list, emptyText) {
      if (!list.length) return status(emptyText || 'Nothing here yet.');
      return '<div class="dl-scroll"><table class="dl-table"><thead><tr><th class="l">Series</th><th class="dl-h">Freq</th><th class="dl-h dl-u">Unit</th><th class="dl-h">From – to</th><th class="dl-h">Size</th><th></th></tr></thead><tbody>' +
        list.map(rowHTML).join('') + '</tbody></table></div>';
    }
    // stocks, funds and the S&P 500 index: month-end closes from the proxy's Yahoo route (as the long view does)
    function loadSeries(r, alt) {
      var sym = alt ? alt[0] : (r[2] === 'i' && String(r[0]).indexOf(':') < 0 ? String(r[0]).replace('.', '-') : null);
      if (!sym) return fetchJSON(PROXY + '/series?id=' + encodeURIComponent(r[0]));
      return fetchJSON(PROXY + '/yf-ohlc?symbol=' + encodeURIComponent(sym) + '&range=max&interval=1mo&nowarehouse=1').then(function (d) {
        var obs = ((d && d.bars) || []).map(function (b) { return [new Date((b.time || 0) * 1000).toISOString().slice(0, 10), b.close]; });
        return { id: r[0], name: r[1], unit: 'price', obs: obs, error: d && d.error };
      });
    }
    function wireViews(host, list) {
      host.querySelectorAll('[data-view]').forEach(function (b) {
        b.addEventListener('click', function () {
          var i = +b.getAttribute('data-view'), r = list[i], tr = host.querySelector('tr[data-for="' + i + '"]');
          if (!tr) return;
          if (!tr.hidden) { tr.hidden = true; b.textContent = 'View'; return; }
          tr.hidden = false; b.textContent = 'Hide';
          var box = tr.querySelector('.dl-view');
          box.innerHTML = '<div class="dl-chips">' + [['5', '5 years'], ['10', '10 years'], ['1996', 'Since 1996'], ['all', 'All']].map(function (c) {
            return '<button class="dl-chip" data-span="' + c[0] + '">' + c[1] + '</button>';
          }).join('') + '<a class="dl-chip" href="' + esc(chartHref(r)) + '" target="_blank" rel="noopener">Open on chart</a></div><div class="dl-plot">' + status('Loading ' + esc(r[1]) + '…') + '</div>';
          var plot = box.querySelector('.dl-plot');
          var alt = LONG_ALT[r[0]];
          loadSeries(r, alt).then(function (d) {
            if (!d || !(d.obs || []).length) { plot.innerHTML = status('The source sent no readings for this series just now' + (d && d.error ? ' (' + esc(String(d.error).slice(0, 120)) + ')' : '') + '. Open on chart tries every route.', true); return; }
            var firstYear = +String(d.obs[0][0]).slice(0, 4), span = firstYear <= 1996 ? '1996' : 'all';
            function pick(sp) {
              box.querySelectorAll('[data-span]').forEach(function (c) { c.classList.toggle('on', c.getAttribute('data-span') === sp); });
              drawChart(plot, d, sp);
              if (alt) plot.insertAdjacentHTML('beforeend', '<div class="dl-fine">' + esc(alt[1]) + '</div>');
            }
            box.querySelectorAll('[data-span]').forEach(function (c) { c.addEventListener('click', function () { pick(c.getAttribute('data-span')); }); });
            pick(span);
          }).catch(function (e) { plot.innerHTML = status('Could not load this series just now (' + esc(e.message) + '). Open on chart tries every route.', true); });
        });
      });
    }

    /* ---------------- home: every provider */
    function home() {
      rootEl.innerHTML = status('Loading the data library…');
      lib('index.json').then(function (ix) {
        index = ix;
        var t = ix.totals || {};
        var tiles = [['Providers', n0(t.providers), n0(t.with_series_pages) + ' list every series or dataset; the rest keep files'],
          ['Series you can open', big((t.series || 0) + (t.series_in_datasets || 0)), n0(t.series) + ' listed one by one, the rest inside datasets'],
          ['Datasets', n0(t.datasets), 'each opens to its series with filters'],
          ['Stocks, ETFs and funds', n0(t.symbols), 'S&P 500 first, then the industry leaders largest first']];
        var groups = (ix.groups || []).map(function (g) {
          var ps = (ix.providers || []).filter(function (p) { return p.group === g.id; });
          if (!ps.length) return '';
          return '<section class="dl-group" data-group="' + esc(g.id) + '"><h2>' + esc(g.name) + ' <span class="sub">' + ps.length + ' providers</span></h2><div class="dl-cards">' +
            ps.map(function (p) {
              return '<a class="dl-card" href="' + esc(libHref({ p: p.slug })) + '" data-name="' + esc((p.name + ' ' + p.slug + ' ' + (p.api || '')).toLowerCase()) + '">' +
                '<div class="dl-cn">' + esc(p.name) + '</div><div class="dl-cs">' + esc(holds(p)) + '</div>' +
                '<div class="dl-cm"><span class="dl-lv dl-lv-' + esc(p.level) + '">' + esc({ series: 'every series', datasets: 'every dataset', symbols: 'every symbol', files: 'files' }[p.level] || p.level) + '</span>' +
                (p.freshest_h != null ? '<span>' + esc(ago(p.freshest_h)) + '</span>' : '') + '</div></a>';
            }).join('') + '</div></section>';
        }).join('');
        rootEl.innerHTML = '<div class="dl-tiles">' + tiles.map(function (x) { return '<div class="dl-tile"><div class="dl-tl">' + x[0] + '</div><div class="dl-tv">' + x[1] + '</div><div class="dl-ts">' + esc(x[2]) + '</div></div>'; }).join('') + '</div>' +
          '<div class="dl-searchbar"><input id="dl-q" type="search" placeholder="Search every series, dataset and symbol (e.g. euro area inflation, 10-year yield, NVDA)" autocomplete="off" value="' + esc(S.q) + '"></div>' +
          '<div id="dl-results"></div>' + groups +
          '<p class="dl-fine">Built ' + esc(String(ix.generated_at || '').replace('T', ' ').slice(0, 16)) + ' UTC from the symbol directory of ' + esc(String((ix.directory || {}).built_at || '').slice(0, 10)) + '. ' + esc(ix.rule || '') + '</p>';
        var input = doc.getElementById('dl-q');
        input.addEventListener('input', function () {
          var q = input.value.trim().toLowerCase();
          rootEl.querySelectorAll('.dl-card').forEach(function (c) { c.hidden = q.length > 1 && c.getAttribute('data-name').indexOf(q) < 0; });
          rootEl.querySelectorAll('.dl-group').forEach(function (g) { g.hidden = !g.querySelector('.dl-card:not([hidden])'); });
          clearTimeout(timer);
          timer = setTimeout(function () { search(q, null, doc.getElementById('dl-results')); }, 350);
        });
        if (S.q) search(S.q, null, doc.getElementById('dl-results'));
      }).catch(function (e) { rootEl.innerHTML = status('The data library could not load (' + esc(e.message) + ').', true); });
    }

    function search(q, prov, host) {
      if (!host) return;
      if (!q || q.length < 2) { host.innerHTML = ''; return; }
      host.innerHTML = status('Searching…');
      var url = PROXY + '/symsearch?q=' + encodeURIComponent(q) + '&limit=60' + (prov ? '&provider=' + encodeURIComponent(prov) : '');
      // providers whose series are served from the library's own builds (EIA) answer a provider search of their own;
      // the all-provider search adds their best matches after the directory's
      var extra = prov ? Promise.resolve({ rows: [] }) : Promise.all(LOCAL_SEARCH.map(function (p) {
        return fetchJSON(PROXY + '/symsearch?q=' + encodeURIComponent(q) + '&limit=12&provider=' + p).catch(function () { return { rows: [] }; });
      })).then(function (all) { return { rows: [].concat.apply([], all.map(function (a) { return a.rows || []; })) }; });
      Promise.all([fetchJSON(url), extra]).then(function (both) {
        var j = { rows: (both[0].rows || both[0].results || []).concat(both[1].rows || []) };
        var list = (j.rows || j.results || []).map(function (r) {
          var kind = r.kind === 'dataset' ? 'd' : r.chartable === false ? 'x' : (r.kind === 'instrument' || r.kind === 'stock' || r.kind === 'etf') ? 'i' : 's';
          var id = r.id || r.symbol;
          return [kind === 'i' ? (r.symbol || id) : id, (r.name || r.title || id) + (r.provider_name && !prov ? ' · ' + r.provider_name : ''), kind, r.unit && typeof r.unit === 'string' ? r.unit : null, r.freq || null, r.first || null, r.last || null, isNum(r.n) ? r.n : null];
        }).filter(function (r) { return r[0]; });
        list.sort(function (a, b) { return (b[0] === 'fred:SP500' || b[0] === 'SPY') - (a[0] === 'fred:SP500' || a[0] === 'SPY'); });
        host.innerHTML = '<h2>Matches for “' + esc(q) + '”' + ' <span class="sub">' + list.length + (list.length >= 60 ? '+ (type more words to narrow)' : '') + '</span></h2>' + table(list, 'No matches. Try other words, a code, or a ticker.');
        wireViews(host, list);
      }).catch(function (e) { host.innerHTML = status('Search is not answering just now (' + esc(e.message) + '). The lists below still work.', true); });
    }

    /* ---------------- one provider */
    function provider() {
      rootEl.innerHTML = status('Loading…');
      lib('p/' + encodeURIComponent(S.p) + '.json').then(function (h) {
        head = h;
        if (doc.title) doc.title = h.name + ' · Data library · JustHodl.AI';
        var cats = h.categories || [];
        var nav = cats.map(function (c) {
          return '<a class="dl-cat' + (S.c === c.id ? ' on' : '') + '" href="' + esc(libHref({ p: S.p, c: c.id })) + '"><span>' + esc(c.name) + '</span><b>' + n0(c.n) + '</b></a>';
        }).join('');
        var sel = cats.length ? '<select id="dl-catsel" aria-label="Category"><option value="">Start here: most used</option>' + cats.map(function (c) {
          return '<option value="' + esc(c.id) + '"' + (S.c === c.id ? ' selected' : '') + '>' + esc(c.name) + ' (' + n0(c.n) + ')</option>';
        }).join('') + '</select>' : '';
        var desks = (h.desks || []).map(function (d) { return '<a href="' + esc(d[0]) + '">' + esc(d[1]) + '</a>'; }).join('');
        rootEl.innerHTML = '<nav class="dl-crumbs"><a href="/library.html">Data library</a> › <span>' + esc(h.name) + '</span></nav>' +
          '<div class="dl-head"><h2 class="dl-pn">' + esc(h.name) + '</h2><div class="dl-ps">' + esc(holds(h)) + (h.api ? ' · ' + esc(h.api) : '') + (h.freshest_h != null ? ' · ' + esc(ago(h.freshest_h)) : '') + '</div>' +
          '<div class="dl-links">' + desks + '<a href="/provider.html?p=' + encodeURIComponent(S.p) + '">Stored files' + (h.files ? ' (' + n0(h.files) + ')' : '') + '</a></div></div>' +
          (h.level === 'files' ? '' : '<div class="dl-searchbar"><input id="dl-q" type="search" placeholder="Search every ' + esc(h.name) + ' series" autocomplete="off" value="' + esc(S.q) + '"></div><div id="dl-results"></div>') +
          '<div class="dl-body">' + (cats.length ? '<aside class="dl-nav"><a class="dl-cat' + (!S.c ? ' on' : '') + '" href="' + esc(libHref({ p: S.p })) + '"><span>Start here: most used</span></a>' + nav + '</aside>' : '') +
          '<div class="dl-main">' + sel + '<div id="dl-list"></div></div></div>';
        var s = doc.getElementById('dl-catsel');
        if (s) s.addEventListener('change', function () { go({ p: S.p, c: s.value }); });
        var input = doc.getElementById('dl-q');
        if (input) {
          input.addEventListener('input', function () {
            var q = input.value.trim();
            localFilter(q);
            clearTimeout(timer);
            timer = setTimeout(function () { search(q, S.p, doc.getElementById('dl-results')); }, 400);
          });
          if (S.q) search(S.q, S.p, doc.getElementById('dl-results'));
        }
        if (S.ds) return dataset();
        if (h.level === 'files') return filesView();
        if (S.c) return categoryPage();
        rows = h.featured || [];
        var list = doc.getElementById('dl-list');
        list.innerHTML = '<h2>Start here: most used <span class="sub">' + rows.length + ' of ' + n0((h.series || 0) + (h.datasets || 0) + (h.symbols || 0)) + '</span></h2>' + table(rows) +
          '<h2>Every category</h2><div class="dl-catgrid">' + cats.map(function (c) {
            return '<a class="dl-card" href="' + esc(libHref({ p: S.p, c: c.id })) + '"><div class="dl-cn">' + esc(c.name) + '</div><div class="dl-cs">' + n0(c.n) + (h.level === 'datasets' ? ' datasets' : h.level === 'symbols' ? ' symbols' : ' series') + '</div></a>';
          }).join('') + '</div>';
        wireViews(list, rows);
      }).catch(function (e) {
        rootEl.innerHTML = '<nav class="dl-crumbs"><a href="/library.html">Data library</a></nav>' + status('No library page for “' + esc(S.p) + '” (' + esc(e.message) + ').', true);
      });
    }

    function localFilter(q) {
      var list = doc.getElementById('dl-list');
      if (!list) return;
      var ql = q.toLowerCase();
      list.querySelectorAll('tbody tr:not(.dl-viewrow)').forEach(function (tr) {
        tr.hidden = ql.length > 1 && tr.textContent.toLowerCase().indexOf(ql) < 0;
      });
    }

    function categoryPage() {
      var cat = (head.categories || []).filter(function (c) { return c.id === S.c; })[0];
      var list = doc.getElementById('dl-list');
      if (!cat) { list.innerHTML = status('That category is not in this provider any more.', true); return; }
      var pg = Math.max(0, Math.min(cat.pages - 1, S.pg));
      list.innerHTML = status('Loading ' + esc(cat.name) + '…');
      lib('p/' + encodeURIComponent(S.p) + '/' + encodeURIComponent(cat.id) + '/' + pg + '.json').then(function (d) {
        rows = d.rows || [];
        var pager = cat.pages > 1 ? '<div class="dl-pager">' + (pg > 0 ? '<a class="dl-btn" href="' + esc(libHref({ p: S.p, c: S.c, pg: pg - 1 })) + '">‹ Previous</a>' : '') +
          '<span>Page ' + (pg + 1) + ' of ' + n0(cat.pages) + ' · rows ' + n0(pg * 1000 + 1) + '–' + n0(pg * 1000 + rows.length) + ' of ' + n0(cat.n) + '</span>' +
          (pg < cat.pages - 1 ? '<a class="dl-btn" href="' + esc(libHref({ p: S.p, c: S.c, pg: pg + 1 })) + '">Next ›</a>' : '') +
          '<label class="dl-jump">Go to page <input id="dl-pg" type="number" min="1" max="' + cat.pages + '" value="' + (pg + 1) + '"></label></div>' : '';
        list.innerHTML = '<h2>' + esc(cat.name) + ' <span class="sub">' + n0(cat.n) + ', most used first</span></h2>' + pager + table(rows) + pager;
        wireViews(list, rows);
        var jump = doc.getElementById('dl-pg');
        if (jump) jump.addEventListener('change', function () { go({ p: S.p, c: S.c, pg: Math.max(0, (+jump.value || 1) - 1) }); });
      }).catch(function (e) { list.innerHTML = status('This page of the list could not load (' + esc(e.message) + ').', true); });
    }

    function dataset() {
      var list = doc.getElementById('dl-list');
      list.innerHTML = status('Opening ' + esc(S.ds) + '…');
      var url = PROXY + '/browse?ds=' + encodeURIComponent(S.ds) + '&limit=100&offset=' + S.off + (S.q ? '&q=' + encodeURIComponent(S.q) : '');
      fetchJSON(url).then(function (j) {
        var dsRows = (j.rows || []).map(function (r) {
          return [r.id, r.name || r.title || r.id, r.chartable === false ? 'x' : 's', typeof r.unit === 'string' ? r.unit : null, r.freq || null, r.first || null, r.last || null, isNum(r.n) ? r.n : null];
        });
        rows = dsRows.filter(function (r) { return r[2] === 's'; });
        var total = isNum(j.total) ? j.total : null, matched = isNum(j.matched) ? j.matched : dsRows.length;
        var facets = Object.keys(j.facets || {}).slice(0, 8).map(function (dim) {
          var vals = (j.facets[dim] || []).slice(0, 14);
          if (vals.length < 2) return '';
          return '<div class="dl-facet"><span class="dl-fn">' + esc(dim) + '</span>' + vals.map(function (v) {
            var q2 = (S.q ? S.q + ' ' : '') + v[0];
            return '<a class="dl-chip" href="' + esc(libHref({ p: S.p, ds: S.ds, q: q2 })) + '" title="' + esc(n0(v[1])) + ' series">' + esc(v[2] || v[0]) + '</a>';
          }).join('') + '</div>';
        }).join('');
        var pager = '<div class="dl-pager">' + (S.off > 0 ? '<a class="dl-btn" href="' + esc(libHref({ p: S.p, ds: S.ds, q: S.q, off: Math.max(0, S.off - 100) })) + '">‹ Previous</a>' : '') +
          '<span>' + (rows.length ? 'Series ' + n0(S.off + 1) + '–' + n0(S.off + dsRows.length) : 'No series') + (total ? ' of ' + n0(total) + ' in this dataset' : '') + (S.q ? ' matching “' + esc(S.q) + '”' : '') + '</span>' +
          (dsRows.length >= 100 ? '<a class="dl-btn" href="' + esc(libHref({ p: S.p, ds: S.ds, q: S.q, off: S.off + 100 })) + '">Next ›</a>' : '') + '</div>';
        list.innerHTML = '<h2>' + esc(S.ds) + (total ? ' <span class="sub">' + n0(total) + ' series</span>' : '') + '</h2>' +
          '<form class="dl-dsq" id="dl-dsq"><input name="q" type="search" placeholder="Narrow by words or codes (e.g. DE monthly)" value="' + esc(S.q) + '"><button class="dl-btn dl-pri">Filter</button>' +
          (S.q ? '<a class="dl-btn" href="' + esc(libHref({ p: S.p, ds: S.ds })) + '">Clear</a>' : '') + '</form>' + facets + pager + table(rows, 'No series match. Clear the filter or try a code.') + pager +
          (j.hint ? '<p class="dl-fine">' + esc(j.hint) + '</p>' : '');
        wireViews(list, rows);
        doc.getElementById('dl-dsq').addEventListener('submit', function (ev) { ev.preventDefault(); go({ p: S.p, ds: S.ds, q: ev.target.q.value.trim() }); });
      }).catch(function (e) { list.innerHTML = status('This dataset could not open just now (' + esc(e.message) + '). Try again in a minute; the first open of a large dataset can take a while.', true); });
    }

    function fileLabel(k) {
      var base = String(k).split('/').pop().replace(/\.(json|jsonl|csv|txt|zip|xlsx?|parquet)(\.gz)?$/i, '').replace(/\.gz$/i, '');
      return base.replace(/__/g, ' / ').replace(/[_-]+/g, ' ').replace(/([a-z])([A-Z])/g, '$1 $2').trim() || k;
    }
    var PRIVATE_RE = /(^|[\/_.-])(brain|notes?|private|backups?|keys?|secrets?|userdata|userstore|users?)([\/_.-]|$)/i;
    function mb(b) { return isNum(b) ? (b >= 1048576 ? (b / 1048576).toFixed(1) + ' MB' : Math.max(1, Math.round(b / 1024)) + ' KB') : '–'; }
    function filesView() {
      var h = head, list = doc.getElementById('dl-list');
      list.innerHTML = '<h2>What JustHodl keeps from ' + esc(h.name) + '</h2>' +
        status('This provider’s data is kept as ' + (h.files ? n0(h.files) + ' stored files' : 'stored files') + (h.mb ? ' (' + n0(h.mb) + ' MB)' : '') + ', read by the engines below, not yet as separate series you can chart one by one. ' +
          '<a href="/provider.html?p=' + encodeURIComponent(S.p) + '">Open the stored files</a>' + ((h.desks || []).length ? ' or the desk page above.' : '.')) +
        '<div id="dl-files"></div>' +
        ((h.engines || []).length ? '<h2>Engines that read it</h2><div class="dl-catgrid">' + h.engines.map(function (e) {
          return '<a class="dl-card" href="/engine.html?e=' + encodeURIComponent(e) + '"><div class="dl-cn">' + esc(e) + '</div></a>';
        }).join('') + '</div>' : '') + (h.note ? '<p class="dl-fine">' + esc(h.note) + '</p>' : '');
      var box = doc.getElementById('dl-files');
      fetchJSON('/data/providers/' + encodeURIComponent(S.p) + '.json').catch(function () {
        return fetchJSON('https://justhodl.ai/data/providers/' + encodeURIComponent(S.p) + '.json');
      }).then(function (j) {
        var keys = ((j && j.keys) || []).filter(function (k) { return k && k.key && !PRIVATE_RE.test(k.key); });
        if (!keys.length) return;
        var shown = keys.slice(0, 60);
        box.innerHTML = '<h2>Its files, largest first</h2><div class="dl-scroll"><table class="dl-table"><thead><tr><th class="l">File</th><th>Size</th><th>Updated</th><th>Read by</th></tr></thead><tbody>' +
          shown.map(function (k) {
            return '<tr><td class="l"><div class="dl-t">' + esc(fileLabel(k.key)) + '</div><div class="dl-id">' + esc(k.key) + '</div></td><td>' + esc(mb(k.bytes)) + '</td><td>' +
              esc(ago(k.age_h)) + '</td><td>' + esc((k.engines || []).join(', ') || '–') + '</td></tr>';
          }).join('') + '</tbody></table></div>' +
          (keys.length > shown.length || (j.n_pages || 0) > 0 ? '<p class="dl-fine">' + n0(j.n_keys || keys.length) + ' files in all. <a href="/provider.html?p=' + encodeURIComponent(S.p) + '">See every file</a>.</p>' : '');
      }).catch(function () { /* the provider catalogue may not list this provider; the link above still works */ });
    }

    if (S.p) provider(); else home();
    return { version: VERSION, state: S };
  }

  return { VERSION: VERSION, mount: mount, monthly: monthly, yearChange: yearChange, isRateUnit: isRateUnit, holds: holds, libHref: libHref, chartHref: chartHref };
});
