/* jh-em-baskets.js 1.0.1 — em-baskets.html. Reads data/em-baskets.json and data/em-baskets/history.json (justhodl-em-baskets).
   S&P 500 first in the table; every line has a change-on-a-year view. The map is the shared kit (jh-world-map.js). */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var WS = ['1D', '1W', '1M', '3M', '6M', 'YTD', '1Y'], CAP = { '1D': 1, '1W': 2, '1M': 4, '3M': 7, '6M': 10, YTD: 13, '1Y': 15 };
  var COLOR = { EMFX: '#4da3ff', FMFX: '#ff8a3d', EMUSD: '#39d98a', FMUSD: '#ffd23f', SPX: '#c9ced8', EMXUSD: '#1f9d8a', EMLCL: '#b388ff', FMLCL: '#ff5fa2', EMSPR: '#4da3ff', EMBI: '#c9ced8', FMSPR: '#ff8a3d', EMYLD: '#39d98a', FMYLD: '#ffd23f', EMLYLD: '#b388ff', FMLYLD: '#ff5fa2', EMFXALL: '#8fc4ff', FMFXALL: '#ffc199', EMFXUP: '#4da3ff', FMFXUP: '#ff8a3d' };
  var GROUPS = [['baskets', 'Baskets', ['EMFX', 'EMUSD', 'FMFX', 'FMUSD', 'SPX', 'EMLCL', 'FMLCL', 'EMXUSD', 'EMFXALL', 'FMFXALL'], 5], ['spreads', 'Spreads over Treasuries', ['EMSPR', 'FMSPR', 'EMBI'], 3],
    ['yields', 'Yields', ['EMYLD', 'FMYLD', 'EMLYLD', 'FMLYLD'], 4], ['share', 'Share of currencies rising', ['EMFXUP', 'FMFXUP'], 2]];
  var SETS = [['fx_em', 'EM currencies'], ['fx_fm', 'Frontier currencies'], ['usd_em', 'EM dollar bonds'], ['usd_fm', 'Frontier dollar bonds'], ['local_em', 'EM local bonds'], ['local_fm', 'Frontier local yields']];
  var HANG = ['FMUSD', 'EMXUSD', 'EMLCL', 'FMLCL'];
  var S = { doc: null, hist: null, group: 'baskets', on: {}, mode: 'level', range: 'all', set: 'fx_em', sort: null };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function sg(v, n) { return !ok(v) ? '–' : (v > 0 ? '+' : '') + v.toFixed(n == null ? (Math.abs(v) >= 100 ? 0 : 1) : n); }
  function pct(v) { return ok(v) ? sg(v, Math.abs(v) >= 100 ? 0 : Math.abs(v) < 1 ? 2 : 1) + '%' : '–'; }
  function pts(v) { return ok(v) ? sg(v, 2) : '–'; }
  function chg(l, v) { return l.pct ? pct(v) : pts(v); }
  function lvl(l) { return !ok(l.v) ? '–' : l.unit === 'index' ? l.v.toFixed(l.v >= 100 ? 0 : 1) : l.unit === '%' ? l.v.toFixed(2) + '%' : l.v.toFixed(0) + '%'; }
  function good(l, v) { return !ok(v) ? 0 : l.bad_up ? -v : v; }
  function cls(v) { return !ok(v) || v === 0 ? 'mut' : v > 0 ? 'up' : 'dn'; }
  function heat(v, cap) { if (!ok(v)) return 'transparent'; var a = Math.min(1, Math.abs(v) / cap) * 0.6 + 0.08; return v >= 0 ? 'rgba(57,255,20,' + a.toFixed(2) + ')' : 'rgba(255,23,68,' + a.toFixed(2) + ')'; }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function chips(id, list, cur, cb) {
    var el = $(id);
    el.innerHTML = list.map(function (x) { return '<button type="button" class="em-chip' + (x[0] === cur ? ' on' : '') + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function addDays(d, n) { return new Date(Date.parse(d + 'T00:00:00Z') + n * 864e5).toISOString().slice(0, 10); }
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + (d.length > 7 ? ' ' + (+d.slice(8, 10)) + ',' : '') + ' ' + d.slice(0, 4) : '–'; }
  function mon(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + d.slice(0, 4) : '–'; }

  /* ---------- series ---------- */
  function yearBack(p, asPct) {
    var out = [], j = 0;
    for (var i = 0; i < p.length; i++) {
      var y = p[i][0], want = (+y.slice(0, 4) - 1) + y.slice(4);
      while (j + 1 < p.length && p[j + 1][0] <= want) j++;
      if (p[j][0] <= want && p[j][0] >= addDays(want.replace('02-29', '02-28'), -35)) out.push([y, asPct ? (p[i][1] / p[j][1] - 1) * 100 : p[i][1] - p[j][1]]);
    }
    return out;
  }
  function group() { return GROUPS.filter(function (g) { return g[0] === S.group; })[0]; }
  function seriesOn() { return group()[2].filter(function (k) { return S.on[k] && S.hist && S.hist.s[k]; }); }
  /* the lines as drawn: cut to the range, change on a year, or every basket set to 100 on the first day they all have */
  function drawn() {
    var keys = seriesOn(), lines = keys.map(function (k) { var h = S.hist.s[k]; return { k: k, n: h.n, u: h.u, pct: h.pct, p: S.mode === 'yoy' ? yearBack(h.p, h.pct) : h.p }; }).filter(function (l) { return l.p.length > 1; });
    if (!lines.length) return { lines: [], base: null, late: [] };
    var last = lines.map(function (l) { return l.p[l.p.length - 1][0]; }).sort().pop(), from = S.range === 'all' ? '1900-01-01' : addDays(last, -365.25 * +S.range);
    var base = null, late = [];
    if (S.mode === 'level' && S.group === 'baskets') {
      /* set to 100 on the first day the early lines share; a bond line that begins later begins on the emerging dollar bonds' line */
      var host = lines.filter(function (l) { return l.k === 'EMUSD'; })[0], first = function (l) { return l.p[0][0]; };
      late = host ? lines.filter(function (l) { return HANG.indexOf(l.k) >= 0 && first(l) > first(host) && first(l) > from; }) : [];
      base = lines.filter(function (l) { return late.indexOf(l) < 0; }).map(first).concat([from]).sort().pop();
      from = base;
    }
    lines.forEach(function (l) {
      l.p = l.p.filter(function (x) { return x[0] >= from; });
      if (base && l.p.length && late.indexOf(l) < 0) { var b = l.p[0][1]; l.p = l.p.map(function (x) { return [x[0], x[1] / b * 100]; }); }
    });
    late = late.filter(function (l) { return l.p.length; });
    late.forEach(function (l) { var y = l.p[0][1], z = 100; host.p.forEach(function (x) { if (x[0] <= l.p[0][0]) z = x[1]; }); l.p = l.p.map(function (x) { return [x[0], x[1] / y * z]; }); });
    late = late.map(function (l) { return l.k; });
    return { lines: lines.filter(function (l) { return l.p.length > 1; }), base: base, late: late };
  }
  function label(v) {
    if (S.mode === 'yoy') return S.group === 'baskets' ? pct(v) : pts(v);
    return S.group === 'baskets' ? v.toFixed(v >= 100 ? 0 : 1) : S.group === 'share' ? v.toFixed(0) + '%' : v.toFixed(2) + '%';
  }
  function chart() {
    var svg = $('em-chart'), q = drawn(), W = Math.max(320, svg.clientWidth || 1000), H = Math.max(240, svg.clientHeight || 380), L = 8, R = 62, T = 14, B = 24, g = '';
    if (svg.setAttribute) svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    if (!q.lines.length) { svg.innerHTML = '<text x="20" y="40">Pick a line above</text>'; return; }
    var lo = 1e99, hi = -1e99, a = '9999', z = '0';
    q.lines.forEach(function (l) { l.p.forEach(function (x) { lo = Math.min(lo, x[1]); hi = Math.max(hi, x[1]); }); if (l.p[0][0] < a) a = l.p[0][0]; if (l.p[l.p.length - 1][0] > z) z = l.p[l.p.length - 1][0]; });
    if (hi === lo) { hi += 1; lo -= 1; }
    var log = S.mode === 'level' && S.group === 'baskets' && lo > 0 && hi / lo > 4, tr = function (v) { return log ? Math.log(v) : v; };
    var t0 = Date.parse(a), t1 = Date.parse(z), X = function (d) { return L + (W - L - R) * (Date.parse(d) - t0) / (t1 - t0 || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (tr(v) - tr(lo)) / (tr(hi) - tr(lo))); };
    for (var k = 0; k <= 4; k++) { var v = log ? Math.exp(tr(lo) + (tr(hi) - tr(lo)) * k / 4) : lo + (hi - lo) * k / 4, y = Y(v); g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '"/><text x="' + (W - R + 5) + '" y="' + (y + 4).toFixed(1) + '">' + esc(label(v)) + '</text>'; }
    if (lo < 0 && hi > 0) g += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '"/>';
    var y0 = +a.slice(0, 4), y1 = +z.slice(0, 4), step = Math.max(1, Math.ceil((y1 - y0 + 1) / (W / 62)));
    for (var u = y0 + 1; u <= y1; u += step) { var x = X(u + '-01-01'); g += '<line class="g" x1="' + x.toFixed(1) + '" x2="' + x.toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '"/><text x="' + (x + 3).toFixed(1) + '" y="' + (H - 7) + '">' + u + '</text>'; }
    q.lines.forEach(function (l) { g += '<path data-line="' + l.k + '" d="' + l.p.map(function (x, i) { return (i ? 'L' : 'M') + X(x[0]).toFixed(1) + ' ' + Y(x[1]).toFixed(1); }).join('') + '" fill="none" stroke="' + COLOR[l.k] + '" stroke-width="1.8"/>'; });
    svg.innerHTML = g + '<g class="h"></g><rect x="0" y="0" width="' + W + '" height="' + H + '" fill="transparent"/>';
    var hov = svg.querySelector ? svg.querySelector('g.h') : null;
    if (!hov) return;
    svg.onpointermove = function (e) {
      var box = svg.getBoundingClientRect(), px = (e.clientX - box.left) * W / box.width, t = t0 + (px - L) / (W - L - R) * (t1 - t0), rows = [], on = null;
      q.lines.forEach(function (l) {
        var a = 0, b = l.p.length - 1;
        while (a < b) { var m = (a + b + 1) >> 1; if (Date.parse(l.p[m][0]) <= t) a = m; else b = m - 1; }
        if (Date.parse(l.p[a][0]) > t + 40 * 864e5) return;
        rows.push([l, l.p[a]]); if (!on || l.p[a][0] > on) on = l.p[a][0];
      });
      if (!rows.length) { hov.innerHTML = ''; return; }
      rows.sort(function (x, y) { return y[1][1] - x[1][1]; });
      var hx = X(on), w = 0, txt = rows.map(function (r) { var s = short(r[0].k) + '  ' + label(r[1][1]); w = Math.max(w, s.length); return s; });
      w = Math.max(w, 13) * 6.8 + 16; var bx = hx + 12 + w > W - R ? hx - 12 - w : hx + 12;
      hov.innerHTML = '<line class="z" x1="' + hx + '" x2="' + hx + '" y1="' + T + '" y2="' + (H - B) + '"/><rect x="' + bx + '" y="' + T + '" width="' + w + '" height="' + (22 + rows.length * 16) + '" rx="6" fill="#14161c" stroke="#2a2f3a"/><text x="' + (bx + 8) + '" y="' + (T + 15) + '" style="fill:#fff">' + esc(day(on)) + '</text>' +
        rows.map(function (r, i) { return '<circle cx="' + X(r[1][0]) + '" cy="' + Y(r[1][1]) + '" r="3.5" fill="' + COLOR[r[0].k] + '"/><text x="' + (bx + 8) + '" y="' + (T + 31 + i * 16) + '" style="fill:' + COLOR[r[0].k] + '">' + esc(txt[i]) + '</text>'; }).join('');
    };
    svg.onpointerleave = function () { hov.innerHTML = ''; };
  }
  function short(k) { return k === 'SPX' ? 'S&P 500' : (S.doc.lines[k] || {}).short || k; }
  function history() {
    chips('em-group', GROUPS.map(function (g) { return [g[0], g[1]]; }), S.group, function (k) { S.group = k; defaults(); history(); });
    chips('em-mode', [['level', 'Level'], ['yoy', 'Change on a year']], S.mode, function (k) { S.mode = k; history(); });
    chips('em-range', [['all', 'All'], ['20', '20Y'], ['10', '10Y'], ['5', '5Y'], ['3', '3Y'], ['1', '1Y']], S.range, function (k) { S.range = k; history(); });
    var ks = group()[2].filter(function (k) { return S.hist && S.hist.s[k]; });
    $('em-keys').innerHTML = ks.map(function (k) { return '<button type="button" class="em-key' + (S.on[k] ? ' on' : '') + '" data-k="' + k + '"><i style="' + (S.on[k] ? 'background:' + COLOR[k] : '') + '"></i>' + esc(short(k)) + '</button>'; }).join('');
    $('em-keys').onclick = function (e) { var t = near(e, '[data-k]'); if (t) { S.on[t.getAttribute('data-k')] = !S.on[t.getAttribute('data-k')]; history(); } };
    chart();
    var q = drawn(), n = [];
    if (q.base) n.push('Set to 100 on ' + day(q.base) + '.');
    if (q.late.length) n.push(q.late.map(short).join(' and ') + ' begin' + ' later, on the EM dollar bonds line.');
    q.lines.forEach(function (l) { var d = S.doc.lines[l.k]; if (d) n.push(d.short + ' since ' + mon(d.from) + (d.daily_from ? ', daily from ' + mon(d.daily_from) : ', monthly') + '.'); });
    $('em-chart-note').textContent = n.join(' ');
    $('em-hist-sub').textContent = S.mode === 'yoy' ? 'change from a year before, to spot turns' : 'real prices only';
  }
  function defaults() { var g = group(); S.on = {}; g[2].slice(0, g[3]).forEach(function (k) { S.on[k] = true; }); }
  function show(k) {
    var g = GROUPS.filter(function (x) { return x[2].indexOf(k) >= 0; })[0];
    if (!g) return;
    if (S.group !== g[0]) { S.group = g[0]; defaults(); }
    if (k === 'SPX' || !S.doc.lines[k]) { S.on[k] = true; } else { S.on = {}; S.on[k] = true; if (g[0] === 'baskets') S.on.SPX = true; }
    tiles(); history();
    var el = $('s-hist'); if (el && el.scrollIntoView) el.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }

  /* ---------- top ---------- */
  function sides(l, w) { var s = l.sides && l.sides[w]; return s ? s.up + ' up, ' + s.down + ' down' : ''; }
  function tiles() {
    var q = S.doc.lines, twin = { EMUSD: 'EMXUSD' }, sp = { EMUSD: 'EMSPR', FMUSD: 'FMSPR' };
    $('em-tiles').innerHTML = S.doc.head.concat(['EMSPR', 'FMSPR', 'EMLCL', 'FMLCL', 'EMLYLD', 'FMLYLD'].filter(function (k) { return q[k]; })).map(function (k) {
      var l = q[k], m = l.moves, s = q[twin[k] || k], who = s.sides && s.sides['1Y'], big = l.pct ? pct(m['1Y']) : lvl(l), h = '';
      h += '<button type="button" data-jh-chrome="1" class="em-tile' + (S.on[k] && k !== 'SPX' && Object.keys(S.on).filter(function (x) { return S.on[x] && x !== 'SPX'; }).length === 1 ? ' on' : '') + '" data-s="' + k + '"><h3>' + esc(l.short) + '</h3><b class="' + (l.pct ? cls(good(l, m['1Y'])) : '') + '">' + big + '</b><div>' + (l.pct ? 'on a year' : 'now, year ' + '<span class="' + cls(good(l, m['1Y'])) + '">' + pts(m['1Y']) + '</span>') + '</div>';
      h += '<div>' + (ok(m['1W']) ? 'week <span class="' + cls(good(l, m['1W'])) + '">' + chg(l, m['1W']) + '</span> · ' : '') + 'month <span class="' + cls(good(l, m['1M'])) + '">' + chg(l, m['1M']) + '</span></div>';
      if (who) h += '<div>' + who.up + ' of ' + who.n + ' up on a year</div>';
      if (sp[k] && q[sp[k]]) h += '<div>' + q[sp[k]].v.toFixed(2) + ' pts over Treasuries</div>';
      if (!l.pct && l.date < addDays(S.doc.as_of, -40)) h += '<div>as of ' + mon(l.date) + '</div>';
      return h + '</button>';
    }).join('');
    $('em-tiles').onclick = function (e) { var t = near(e, '[data-s]'); if (t) show(t.getAttribute('data-s')); };
  }
  function board() {
    var q = S.doc.lines, sp = S.doc.spx, cell = function (l, w) { var v = l.moves[w]; return '<td class="c" style="background:' + heat(good(l, v), l.pct ? CAP[w] : CAP[w] / 6) + '">' + chg(l, v) + '</td>'; };
    var row = function (k, l) {
      return '<tr data-s="' + k + '"' + (k === 'SPX' ? ' class="bench"' : '') + '><th class="em-n em-long">' + esc(l.short) + '</th><td>' + lvl(l) + '</td>' + WS.map(function (w) { return cell(l, w); }).join('') +
        '<td>' + (l.sides ? sides(l, '1M') : '–') + '</td><td>' + (l.dd ? pct(l.dd.now) : '–') + '</td><td>' + (ok(l.year_rank) ? l.year_rank.toFixed(0) : '–') + '</td><td>' + (ok(l.corr_spx) ? l.corr_spx.toFixed(2) : '–') + '</td><td>' + mon(l.from) + '</td><td>' + (l.n ? l.n + (l.missing ? ' (' + l.missing + ' missing)' : '') : '–') + '</td></tr>';
    };
    var bench = { short: 'S&P 500', v: sp.v, unit: 'index', pct: true, moves: sp.moves, from: S.hist && S.hist.s.SPX ? S.hist.s.SPX.p[0][0] : null };
    $('em-board').innerHTML = '<table class="em-t"><thead><tr><th class="em-n">Basket</th><th>Now</th>' + WS.map(function (w) { return '<th>' + w + '</th>'; }).join('') + '<th>Members, 1M</th><th>From its high</th><th title="0 = the worst change on a year in its history, 100 = the best">Year change rank</th><th title="monthly moves, 1 = moves with it">With S&amp;P 500</th><th>Since</th><th>Countries</th></tr></thead><tbody>' +
      row('SPX', bench) + S.doc.order.map(function (k) { return row(k, q[k]); }).join('') + '</tbody></table>';
    $('em-board').onclick = function (e) { var t = near(e, 'tr[data-s]'); if (t) show(t.getAttribute('data-s')); };
  }

  /* ---------- members ---------- */
  function columns() {
    var w = WS.map(function (k) { return [k, k, function (r) { return (r.moves || {})[k]; }, pct, CAP[k]]; });
    if (S.set.indexOf('fx') === 0) return [['ccy', 'Currency', function (r) { return r.ccy; }, function (v, r) { return esc(v) + (r.peg ? ' <span class="mut">pegged to the ' + r.peg + '</span>' : ''); }, 0, 1], ['px', 'For a dollar', function (r) { return r.px; }, function (v) { return ok(v) ? (v >= 1000 ? Math.round(v).toLocaleString('en-US') : v.toPrecision(4)) : '–'; }]].concat(w);
    if (S.set.indexOf('usd') === 0) return [['y', 'Yield', function (r) { return r.y; }, function (v) { return ok(v) ? v.toFixed(2) + '%' : 'in distress'; }], ['s', 'Over Treasuries', function (r) { return r.s; }, function (v) { return ok(v) ? v.toFixed(2) : '–'; }],
      ['ds', 'Spread, 3M', function (r) { return ok((r.ds || {})['3M']) ? -r.ds['3M'] : null; }, function (v) { return ok(v) ? pts(-v) : '–'; }, 1.2], ['px', 'Average price', function (r) { return r.px; }, function (v) { return ok(v) ? v.toFixed(1) : '–'; }], ['n', 'Bonds', function (r) { return r.n; }, function (v) { return v; }]].concat(w);
    return [['y', 'Yield', function (r) { return r.y; }, function (v) { return ok(v) ? v.toFixed(2) + '%' : '–'; }], ['ago', 'A year before', function (r) { return r.ago; }, function (v) { return ok(v) ? v.toFixed(2) + '%' : '–'; }], ['ch', 'Change', function (r) { return ok(r.y) && ok(r.ago) ? r.ago - r.y : null; }, function (v) { return ok(v) ? pts(-v) : '–'; }, 4],
      ['date', 'As of', function (r) { return r.date; }, function (v) { return mon(v); }, 0]].concat(S.set === 'local_fm' ? [['kind', 'What', function (r) { return r.kind; }, function (v) { return v === 'bond' ? 'government bonds' : 'Treasury bills'; }, 0, 1]] : []);
  }
  function members() {
    chips('em-set', SETS.filter(function (x) { return (S.doc.members[x[0]] || []).length; }), S.set, function (k) { S.set = k; S.sort = null; members(); });
    var C = columns(), rows = (S.doc.members[S.set] || []).slice(), def = S.set.indexOf('local') === 0 ? 'y' : '1Y', srt = S.sort || [def, -1], c = C.filter(function (x) { return x[0] === srt[0]; })[0];
    if (window.innerWidth <= 760) C = [c].concat(C.filter(function (x) { return x !== c; }));      // a phone shows two or three columns: the one it is sorted by comes first
    rows.sort(function (a, b) {
      if (!!a.peg !== !!b.peg) return a.peg ? 1 : -1;
      var x = c[2](a), y = c[2](b), nx = x == null, ny = y == null;
      return nx && ny ? 0 : nx ? 1 : ny ? -1 : (x > y ? 1 : x < y ? -1 : 0) * srt[1];
    });
    $('em-members').innerHTML = '<table class="em-t"><thead><tr><th class="em-n">Country</th>' + C.map(function (x) { return '<th data-sort="' + x[0] + '"' + ' class="' + (x[0] === srt[0] ? 'on' : '') + (x[5] ? ' l' : '') + '">' + x[1] + '</th>'; }).join('') + '</tr></thead><tbody>' + rows.map(function (r) {
      return '<tr data-iso="' + r.iso + '"><th class="em-n">' + esc(r.name) + '</th>' + C.map(function (x) { var v = x[2](r); return '<td' + (x[4] ? ' class="c" style="background:' + heat(v, x[4]) + '"' : x[5] ? ' class="l"' : '') + '>' + x[3](v, r) + '</td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table>';
    $('em-members').onclick = function (e) { var t = near(e, 'th[data-sort]'); if (t) { var k = t.getAttribute('data-sort'); S.sort = srt[0] === k ? [k, -srt[1]] : [k, -1]; members(); } };
    var n = rows.filter(function (r) { return !r.peg; }).length, note = { fx: 'Pegged currencies are listed last and are not in the headline line: a peg shows no move until it breaks.', us: 'A country counts through its government bonds in two BlackRock funds. “In distress” means every bond trades under 50 cents on the dollar, so its yield says nothing; its price still counts in the return.', lo: S.set === 'local_fm' ? 'From the IMF, monthly and some months late. No free price index exists country by country; the return line uses two funds.' : 'Yields of the government bonds in a local currency bond fund (LEMB).' };
    $('em-mem-sub').textContent = n + (S.set === 'local_fm' ? ' countries' : ' in the basket') + (rows.length > n ? ', ' + (rows.length - n) + ' pegged' : '') + (S.sort ? '' : def === 'y' ? ', highest yield first' : ', best first');
    $('em-mem-note').textContent = note[S.set.slice(0, 2)];
  }

  /* ---------- map ---------- */
  function model() {
    var M = window.JHWorldMap, by = {}, put = function (set, key, tag) { (S.doc.members[set] || []).forEach(function (r) { by[r.iso] = by[r.iso] || {}; by[r.iso][key] = r; if (tag) by[r.iso].g = by[r.iso].g || tag; }); };
    put('fx_em', 'fx', 'Emerging'); put('fx_fm', 'fx', 'Frontier'); put('usd_em', 'usd', 'Emerging'); put('usd_fm', 'usd', 'Frontier'); put('local_em', 'loc'); put('local_fm', 'loc');
    if (by.WAEMU) { ['SEN', 'CIV', 'BEN', 'BFA', 'TGO', 'MLI', 'NER', 'GNB'].forEach(function (c) { by[c] = by[c] || { g: 'Frontier' }; if (!by[c].fx) by[c].fx = by.WAEMU.fx; }); delete by.WAEMU; }
    var W = WS.filter(function (w) { return w !== '1D'; }).map(function (w) { return [w, w]; }), mv = function (key) { return function (iso, st) { var r = by[iso] && by[iso][key], v = r && (r.moves || {})[st.win]; return ok(v) ? { v: v, text: pct(v), note: key === 'fx' ? r.ccy : '' } : null; }; };
    var span = function (w) { return CAP[w]; }, leg = function (v) { return pct(v); };
    return { key: 'embaskets', title: 'Emerging and frontier markets on the map', noneWord: 'on neither list, or no figure', source: 'from this page’s own document · ' + esc(day(S.doc.as_of)),
      layers: [{ key: 'fx', label: 'Currencies', title: 'Change against the dollar', windows: W, window: '1Y', span: span, legend: leg, value: mv('fx') }, { key: 'usd', label: 'Dollar bonds', title: 'Dollar bonds, with interest', windows: W, window: '1Y', span: span, legend: leg, value: mv('usd') },
        { key: 'spr', label: 'Spread over Treasuries', title: 'Points paid over US Treasuries', kind: 'seq', span: 9, legend: function (v) { return v.toFixed(1); }, value: function (iso) { var r = by[iso] && by[iso].usd; return r && ok(r.s) ? { v: r.s, text: r.s.toFixed(2) + ' pts' } : null; } },
        { key: 'loc', label: 'Local yields', title: 'Yield in its own currency', kind: 'seq', span: 20, legend: function (v) { return v.toFixed(0) + '%'; }, value: function (iso) { var r = by[iso] && by[iso].loc; return r && ok(r.y) ? { v: r.y, text: r.y.toFixed(1) + '%', note: mon(r.date) } : null; } }],
      countries: function () { return Object.keys(by); },
      columns: function () { return [{ k: 'g', label: 'List', left: true, get: function (i) { return by[i].g || null; } }, { k: 'fx', label: 'Currency, 1Y %', get: function (i) { return by[i].fx ? by[i].fx.moves['1Y'] : null; } }, { k: 'usd', label: 'Dollar bonds, 1Y %', get: function (i) { return by[i].usd ? by[i].usd.moves['1Y'] : null; } }, { k: 's', label: 'Over Treasuries', get: function (i) { return by[i].usd ? by[i].usd.s : null; } }, { k: 'y', label: 'Local yield', get: function (i) { return by[i].loc ? by[i].loc.y : null; } }]; },
      status: function () { return '<b>' + Object.keys(by).length + '</b> countries on the lists'; },
      tip: function (iso) { var b = by[iso], o = []; if (!b) return o; if (b.g) o.push(['List', b.g]); if (b.fx) o.push([b.fx.ccy, '1M ' + pct(b.fx.moves['1M']) + ' · 1Y ' + pct(b.fx.moves['1Y'])]); if (b.usd) o.push(['Dollar bonds', (ok(b.usd.y) ? b.usd.y.toFixed(2) + '% yield' : 'in distress') + ' · 1Y ' + pct(b.usd.moves['1Y'])]); return o; } };
  }

  /* ---------- tests and method ---------- */
  var SIG = { drop: 'Its three month change is among the worst fifth seen so far', trend: 'It is on the wrong side of its ten month average', year: 'It is worse than a year before' };
  var VERDICT = { edge: ['Worked in both periods', 'v-edge'], 'one period only': ['Worked in one period only', 'v-part'], 'later only': ['Worked since {y}, no earlier test', 'v-part'], 'no edge': ['No edge', 'v-none'], 'too few': ['Too few cases', 'v-none'] };
  function tests() {
    var T = S.doc.tests, per = function (p) { return p && ok(p.fall_on) ? p.fall_on.toFixed(0) + '% / ' + p.fall_off.toFixed(0) + '%' : '–'; };
    $('em-tests').innerHTML = '<table class="em-t"><thead><tr><th class="em-n">Basket</th><th class="l">Warning</th><th>Now</th><th>Falls after it / without it, to 2010</th><th>since 2011</th><th>S&amp;P 500 3M after, since 2011</th><th class="l">Verdict</th></tr></thead><tbody>' + Object.keys(T).map(function (k) {
      return ['drop', 'trend', 'year'].map(function (n) { var x = T[k][n], v = VERDICT[x.verdict] || [x.verdict, '']; return '<tr data-s="' + k + '"><th class="em-n em-long">' + esc(short(k)) + '</th><td class="w">' + SIG[n] + '</td><td class="' + (x.now ? 'dn' : 'mut') + '">' + (x.now == null ? '–' : x.now ? 'ON' : 'off') + '</td><td>' + per(x.early) + '</td><td>' + per(x.late) + '</td><td>' + (ok(x.late.next_on) ? pct(x.late.next_on) + ' / ' + pct(x.late.next_off) : '–') + '</td><td class="l ' + v[1] + '">' + v[0].replace('{y}', String((x.late || {}).from || '2011').slice(0, 4)) + '</td></tr>'; }).join('');
    }).join('') + '</tbody></table>';
    $('em-tests').onclick = function (e) { var t = near(e, 'tr[data-s]'); if (t) show(t.getAttribute('data-s')); };
    $('em-tests-note').textContent = 'Three plain warnings, fixed before looking and all listed. A warning worked in a period if falls came more often after it than without it, with at least five separate warnings, and if at most one in ten copies of it moved in time did as well.';
  }
  function method() {
    var d = S.doc, li = function (x) { return '<li>' + x + '</li>'; }, h = '<ul>';
    h += li('<b>Currencies.</b> Equal weights, set back to equal at each month end, price only: the interest those currencies pay is not counted. Countries follow MSCI’s emerging and frontier lists month by month as they stood then. MSCI began its frontier index in November 2007, so before that the first 19 frontier countries are carried back, a list nobody had yet.');
    h += li('Currencies pegged to the dollar or the euro are left out of the headline lines and kept in the lines “with pegs”. A country with no price is left out and counted as missing. Nothing is filled in.');
    h += li('Month ends since December 1994 come from the BIS, daily closes since 2008 from Financial Modeling Prep, used only once they agree with the BIS within 3% for six months running. The official rate is used, so where a black market existed the fall shows late.');
    h += li('<b>Emerging dollar bonds.</b> The average of four long-running bond funds until 2007, then the EMB fund, interest included and after costs. EMB also holds frontier countries; the line “without frontier” takes them out.');
    h += li('<b>Frontier dollar bonds.</b> Built bond by bond from BlackRock’s dated fund holdings: price change plus interest of the bonds held on both dates, countries weighted equally. Frontier follows J.P. Morgan’s NEXGEM country list of 2025, carried back because no older list is published free. That tilts older years toward countries that later stayed on the list. The line begins in ' + mon((d.lines.FMUSD || {}).from) + ' with ' + ((d.lines.FMUSD || {}).n_first || 0) + ' countries, the fewest it is allowed to have, and has ' + ((d.lines.FMUSD || {}).n || 0) + ' now, so its first years are thin. BlackRock has no holdings for January and February 2011 and the first half of 2017: the bonds held on both sides give one step across each hole.');
    h += li('Bonds held today: ' + esc(d.frontier_bond_held.join(', ')) + '.');
    h += li('<b>Yields and spreads.</b> Each bond against the US Treasury of the same maturity on the same day, averaged by country. The line is the middle country, because one country near default would swing an average. Bonds under 50 cents are left out of the yield and counted as in distress.');
    h += li('<b>Local currency bonds.</b> Emerging: a fund’s price in dollars with interest (PELBX to 2010, then EMLC). Frontier: no free price index exists. The line is the average of two frontier local currency funds in dollars, after costs, and Yahoo has their prices only since March 2022. Country yields come from the IMF.');
    h += '</ul><h2>Checked against other publishers</h2><div class="em-scroll"><table class="em-t"><thead><tr><th class="em-n">Basket</th><th class="l">Against</th><th>Months</th><th>Move together</th><th>Basket</th><th>The other</th></tr></thead><tbody>' + d.checks.map(function (c) { return '<tr><th class="em-n em-long">' + esc(short(c.line)) + '</th><td class="w">' + esc(c.against) + '</td><td>' + c.months + '</td><td>' + c.corr.toFixed(2) + '</td><td>' + (ok(c.a_year) ? pct(c.a_year) + ' a year' : c.a_now.toFixed(2)) + '</td><td>' + (ok(c.b_year) ? pct(c.b_year) + ' a year' : c.b_now.toFixed(2)) + '</td></tr>'; }).join('') + '</tbody></table></div>';
    var n = Object.keys(d.notes || {});
    if (n.length) h += '<p class="em-note">' + n.map(function (k) { return esc(k + ': ' + (typeof d.notes[k] === 'string' ? d.notes[k] : JSON.stringify(d.notes[k]))); }).join('<br>') + '</p>';
    h += '<p class="em-note">Sources: ' + d.sources.map(function (s) { return '<a href="' + esc(s[1]) + '" target="_blank" rel="noopener">' + esc(s[0]) + '</a>'; }).join(' · ') + '</p>';
    $('em-method').innerHTML = h;
  }

  function get(u) { return fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); }); }
  function start() {
    Promise.all([get('/data/em-baskets.json'), get('/data/em-baskets/history.json')]).then(function (a) {
      S.doc = a[0]; S.hist = a[1]; defaults();
      var d = S.doc, m = /[#&]s=([A-Z]+)/.exec(location.hash || '');
      $('em-status').textContent = 'Currencies ' + day(d.as_of) + ' · bonds ' + day(d.bonds_as_of) + ' · updated daily · version ' + d.version;
      $('em-read').innerHTML = d.read.map(function (x) { return '<p>' + esc(x) + '</p>'; }).join('');
      if (m && (d.lines[m[1]])) { S.on = {}; var g = GROUPS.filter(function (x) { return x[2].indexOf(m[1]) >= 0; })[0]; S.group = g[0]; S.on[m[1]] = true; if (g[0] === 'baskets') S.on.SPX = true; S.set = { EMFX: 'fx_em', FMFX: 'fx_fm', EMUSD: 'usd_em', EMXUSD: 'usd_em', FMUSD: 'usd_fm' }[m[1]] || S.set; }
      tiles(); history(); board(); members(); tests(); method();
      if (window.JHWorldMap && $('em-map')) S.map = window.JHWorldMap.mount($('em-map'), model());
      document.documentElement.setAttribute('data-em-ready', '1');
    }).catch(function (e) { $('em-status').textContent = 'The document could not be read (' + (e && e.message) + '). Reload in a minute.'; });
    var t; window.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (S.doc) chart(); }, 150); });
  }
  window.JHEmBaskets = { state: function () { return S; }, show: show, drawn: drawn, yearBack: yearBack, setMode: function (m) { S.mode = m; history(); }, setGroup: function (g) { S.group = g; defaults(); history(); }, setMembers: function (k) { S.set = k; S.sort = null; members(); }, model: model };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
