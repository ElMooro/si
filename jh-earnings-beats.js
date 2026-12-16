/* jh-earnings-beats.js 1.0.0 - S&P 500 companies that beat and missed analysts' estimates, a heat map of every
   company's quarters, and the companies beating or missing several quarters in a row (Khalid, 2026-12-16: "flag the
   companies that beat their earnings estimate and the ones who missed ... a heatmap for them also the companies that
   have been beating and the ones who have been underdelivering their estimate in a row").
   Data: data/earnings-beats.json (justhodl-earnings-season 1.1.0, daily, Financial Modeling Prep history since 1996).
   Mount: <div id="ebt" data-jh-own-order></div>; leaders (largest companies) first everywhere. */
(function () {
  'use strict';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var host = document.getElementById('ebt');
  if (!host || host.getAttribute('data-ebt-init')) return;
  host.setAttribute('data-ebt-init', '1');
  host.setAttribute('data-jh-own-order', '1');
  var D = null, BY = {};
  var S = {flag: 'all', fkind: 'eps', fall: false, hkind: 'eps', hcols: 20, hsec: '', hall: false, board: 'beating',
           border: 'size', hist: 'seasons', hseries: 'run'};

  var css = '' +
    '#ebt{margin:22px 0;color:#e6edf6;font-family:Inter,system-ui,-apple-system,Segoe UI,sans-serif}' +
    '#ebt h2{font-size:17px;font-weight:800;color:#fff;margin:0}#ebt h3{font-size:14px;font-weight:800;color:#fff;margin:18px 0 6px}' +
    '#ebt .eb-h{display:flex;flex-wrap:wrap;align-items:baseline;gap:10px;margin-bottom:6px}#ebt .eb-h span{font-size:12px;color:#8c97ab}' +
    '#ebt .eb-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(170px,1fr));gap:10px;margin:10px 0}' +
    '#ebt .eb-tile{background:#07090d;border:1px solid #1d2635;border-radius:10px;padding:10px 12px}' +
    '#ebt .eb-tile .k{font-size:11px;color:#8c97ab;text-transform:uppercase;letter-spacing:.4px}' +
    '#ebt .eb-tile .v{font-size:20px;font-weight:800;color:#fff;margin:3px 0}#ebt .eb-tile .s{font-size:12px;color:#a9b4c6}' +
    '#ebt .eb-bar{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:8px 0}' +
    '#ebt .eb-chip{font:600 12px/1 Inter,system-ui,sans-serif;padding:7px 11px;border-radius:999px;border:1px solid #2a3550;background:#07090d;color:#a9b4c6;cursor:pointer}' +
    '#ebt .eb-chip.on{background:#22d3ee;color:#001018;border-color:#22d3ee}' +
    '#ebt select{background:#07090d;color:#cfe3ff;border:1px solid #2a3550;border-radius:8px;padding:6px 8px;font-size:12px}' +
    '#ebt .eb-scroll{overflow-x:auto;border:1px solid #1d2635;border-radius:10px;background:#05070a}' +
    '#ebt table{border-collapse:collapse;width:100%;font-size:12.5px}' +
    '#ebt th,#ebt td{padding:7px 9px;border-bottom:1px solid #141b27;text-align:right;white-space:nowrap}' +
    '#ebt th{background:#0b0f16;color:#8c97ab;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.3px;position:sticky;top:0}' +
    '#ebt td.l,#ebt th.l{text-align:left}#ebt td a{color:#fff;text-decoration:none;font-weight:800}' +
    '#ebt .eb-n{display:block;font-size:11px;color:#8c97ab;max-width:190px;overflow:hidden;text-overflow:ellipsis}' +
    '#ebt .eb-v{display:inline-block;font-size:11px;font-weight:800;border-radius:999px;padding:2px 8px}' +
    '#ebt .eb-v.b{background:#0c3b23;color:#39ff14}#ebt .eb-v.m{background:#3b0c12;color:#ff4d6d}#ebt .eb-v.i{background:#1a1f29;color:#a9b4c6}' +
    '#ebt .up{color:#39ff14}#ebt .dn{color:#ff4d6d}#ebt .mu{color:#8c97ab}' +
    '#ebt .eb-heat{display:grid;gap:1px;font-size:11px}' +
    '#ebt .eb-heat .hl{position:sticky;left:0;background:#05070a;padding:2px 6px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;z-index:1}' +
    '#ebt .eb-heat .hl a{color:#fff;text-decoration:none;font-weight:800}' +
    '#ebt .eb-heat .hh{color:#8c97ab;font-size:10px;text-align:center;padding:2px 0;white-space:nowrap}' +
    '#ebt .eb-heat .c{height:16px;border-radius:2px;background:#0d1117}' +
    '#ebt .eb-heat .r{text-align:center;font-weight:800;padding:1px 0}' +
    '#ebt .eb-dots{display:inline-flex;gap:2px;vertical-align:middle}#ebt .eb-dots i{width:9px;height:9px;border-radius:2px;background:#1a1f29;display:inline-block}' +
    '#ebt .eb-two{display:grid;grid-template-columns:1fr 1fr;gap:12px}' +
    '#ebt .eb-chart{position:relative;background:#05070a;border:1px solid #1d2635;border-radius:10px;padding:8px}' +
    '#ebt .eb-chart svg{display:block;width:100%;height:auto}#ebt .eb-read{font-size:12px;color:#cfe3ff;min-height:18px;margin:4px 2px}' +
    '#ebt .eb-more{margin:8px 0}#ebt .eb-note{font-size:12px;color:#8c97ab;margin-top:8px;line-height:1.45}' +
    '#ebt .eb-key{display:inline-flex;align-items:center;gap:4px;font-size:11px;color:#a9b4c6;margin-right:8px}#ebt .eb-key i{width:12px;height:10px;border-radius:2px;display:inline-block}' +
    '@media (max-width:760px){#ebt .eb-two{grid-template-columns:1fr}#ebt .eb-n{max-width:120px}}';
  var st = document.createElement('style');
  st.textContent = css;
  document.head.appendChild(st);

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]; }); }
  function num(x) { return typeof x === 'number' && isFinite(x); }
  function sg(x, d) { return num(x) ? (x > 0 ? '+' : '') + x.toFixed(d == null ? 1 : d) : '—'; }
  function pc(x) { return num(x) ? x.toFixed(1) + '%' : '—'; }
  function cls(x) { return !num(x) ? 'mu' : x > 0 ? 'up' : x < 0 ? 'dn' : 'mu'; }
  function money(x) {
    if (!num(x)) return '—';
    var a = Math.abs(x);
    return a >= 1e9 ? '$' + (x / 1e9).toFixed(a >= 1e11 ? 0 : 1) + 'B' : a >= 1e6 ? '$' + (x / 1e6).toFixed(0) + 'M' : '$' + x.toFixed(2);
  }
  function mc(x) { return num(x) ? (x >= 1e12 ? '$' + (x / 1e12).toFixed(2) + 'T' : '$' + (x / 1e9).toFixed(0) + 'B') : '—'; }
  function label(k) { return k ? 'Q' + k.charAt(5) + ' ' + k.slice(0, 4) : ''; }
  function short(k) { return k ? 'Q' + k.charAt(5) + "'" + k.slice(2, 4) : ''; }
  function verdictPill(v) { return v === 1 ? '<span class="eb-v b">Beat</span>' : v === -1 ? '<span class="eb-v m">Miss</span>' : v === 0 ? '<span class="eb-v i">In line</span>' : '<span class="mu">—</span>'; }
  function tk(t) { return '<a href="/chart.html?s=' + encodeURIComponent(t) + '">' + esc(t) + '</a>'; }
  function cellColor(v, s) {
    if (v == null) return '#0d1117';
    if (v === 0) return '#3a4150';
    var m = Math.min(1, Math.abs(num(s) ? s : 0) / 15);
    var a = (0.35 + 0.65 * m).toFixed(2);
    return v === 1 ? 'rgba(57,255,20,' + a + ')' : 'rgba(255,23,68,' + a + ')';
  }
  function chips(id, opts, cur, key) {
    return '<div class="eb-bar" id="' + id + '">' + opts.map(function (o) {
      return '<button class="eb-chip' + (String(o[0]) === String(cur) ? ' on' : '') + '" data-k="' + key + '" data-v="' + esc(o[0]) + '">' + esc(o[1]) + '</button>';
    }).join('') + '</div>';
  }

  function tiles() {
    var f = D.flags || {}, s = D.summary || {}, seas = D.seasons || [];
    var last = null;
    for (var i = seas.length - 1; i >= 0; i--) { if (!seas[i].running && seas[i].n >= 100) { last = seas[i]; break; } }
    var t = [
      ['Latest reports', (f.beat || 0) + ' beat · ' + (f.miss || 0) + ' missed', (f.n || 0) + ' S&P 500 companies reported in the last 100 days, ' + (f.inline || 0) + ' in line'],
      ['Beating 4+ in a row', s.beating == null ? '—' : String(s.beating), 'on earnings per share; ' + (s.both || 0) + ' also beat revenue each time'],
      ['Missing 2+ in a row', s.missing == null ? '—' : String(s.missing), (s.rev_missing || 0) + ' missed revenue 2+ times in a row'],
      ['Longest run now', s.longest ? s.longest.t + ' · ' + s.longest.n : '—', 'reports in a row above the estimate']
    ];
    if (last) t.push(['Beat share ' + label(last.k), pc(last.beat), (num(last.beat_yoy) ? sg(last.beat_yoy) + ' pts on a year · ' : '') + pc(last.run4) + ' on a 4+ run']);
    return '<div class="eb-tiles">' + t.map(function (x) {
      return '<div class="eb-tile"><div class="k">' + esc(x[0]) + '</div><div class="v">' + esc(x[1]) + '</div><div class="s">' + esc(x[2]) + '</div></div>';
    }).join('') + '</div>';
  }

  function flags() {
    var rows = (D.companies || []).filter(function (c) { return c.recent && c.last; });
    var key = S.fkind === 'eps' ? 'ev' : 'rv';
    if (S.flag !== 'all') {
      var want = S.flag === 'beat' ? 1 : S.flag === 'miss' ? -1 : 0;
      rows = rows.filter(function (c) { return c.last[key] === want; });
    }
    var n = rows.length, show = S.fall ? rows : rows.slice(0, 40);
    var h = chips('eb-fl', [['all', 'All'], ['beat', 'Beat'], ['miss', 'Missed'], ['inline', 'In line']], S.flag, 'flag') +
      chips('eb-fk', [['eps', 'Earnings per share'], ['rev', 'Revenue']], S.fkind, 'fkind');
    h += '<div class="eb-scroll"><table><thead><tr><th class="l">#</th><th class="l">Company</th><th>Reported</th><th>EPS</th><th>Estimate</th><th>Surprise</th><th class="l">EPS</th>' +
      '<th>Revenue</th><th>Estimate</th><th>Surprise</th><th class="l">Revenue</th><th>Run</th></tr></thead><tbody>';
    h += show.map(function (c) {
      var L = c.last, run = c.eb >= 2 ? '<span class="up">' + c.eb + ' beats</span>' : c.em >= 2 ? '<span class="dn">' + c.em + ' misses</span>' : '<span class="mu">' + (c.eb ? '1 beat' : c.em ? '1 miss' : '—') + '</span>';
      return '<tr data-t="' + esc(c.t) + '"><td class="l mu">' + c.rank + '</td><td class="l">' + tk(c.t) + '<span class="eb-n">' + esc(c.name || '') + '</span></td><td>' + esc(L.date) + '</td>' +
        '<td>' + (num(L.ea) ? L.ea.toFixed(2) : '—') + '</td><td class="mu">' + (num(L.ee) ? L.ee.toFixed(2) : '—') + '</td><td class="' + cls(L.es) + '">' + (num(L.es) ? sg(L.es) + '%' : '—') + '</td><td class="l">' + verdictPill(L.ev) + '</td>' +
        '<td>' + money(L.ra) + '</td><td class="mu">' + money(L.re) + '</td><td class="' + cls(L.rs) + '">' + (num(L.rs) ? sg(L.rs) + '%' : '—') + '</td><td class="l">' + verdictPill(L.rv) + '</td><td>' + run + '</td></tr>';
    }).join('') || '<tr><td class="l" colspan="12">No company in this group reported in the last 100 days.</td></tr>';
    h += '</tbody></table></div>';
    if (n > 40) h += '<div class="eb-more"><button class="eb-chip" data-k="fall" data-v="' + (S.fall ? '0' : '1') + '">' + (S.fall ? 'Show the largest 40' : 'Show all ' + n) + '</button></div>';
    return h;
  }

  function heat() {
    var cols = D.cols || [], nc = Math.min(S.hcols, cols.length), off = cols.length - nc;
    var secs = {};
    (D.companies || []).forEach(function (c) { if (c.sector) secs[c.sector] = 1; });
    var rows = (D.companies || []).filter(function (c) { return c.n && (!S.hsec || c.sector === S.hsec); });
    var total = rows.length;
    if (!S.hall) rows = rows.slice(0, 100);
    var vi = S.hkind === 'eps' ? 0 : 2;
    var h = chips('eb-hk', [['eps', 'Earnings per share'], ['rev', 'Revenue']], S.hkind, 'hkind') +
      '<div class="eb-bar">' + [[12, '3 years'], [20, '5 years'], [40, '10 years']].map(function (o) {
        return '<button class="eb-chip' + (S.hcols === o[0] ? ' on' : '') + '" data-k="hcols" data-v="' + o[0] + '">' + o[1] + '</button>';
      }).join('') + '<select id="eb-hsec" aria-label="Sector"><option value="">All sectors</option>' + Object.keys(secs).sort().map(function (s) {
        return '<option' + (s === S.hsec ? ' selected' : '') + '>' + esc(s) + '</option>';
      }).join('') + '</select></div>';
    h += '<div class="eb-bar"><span class="eb-key"><i style="background:rgba(57,255,20,1)"></i>beat (brighter = bigger surprise)</span><span class="eb-key"><i style="background:#3a4150"></i>in line</span>' +
      '<span class="eb-key"><i style="background:rgba(255,23,68,1)"></i>missed</span><span class="eb-key"><i style="background:#0d1117;border:1px solid #2a3550"></i>no report or estimate</span></div>';
    var grid = 'grid-template-columns:118px 46px repeat(' + nc + ',minmax(15px,1fr))';
    var g = '<div class="eb-heat" style="' + grid + ';min-width:' + (170 + nc * 17) + 'px"><div class="hl hh" style="text-align:left">Company</div><div class="hh">Run</div>';
    for (var j = off; j < cols.length; j++) g += '<div class="hh">' + ((j - off) % (nc > 20 ? 4 : 2) === 0 || j === cols.length - 1 ? short(cols[j]) : '') + '</div>';
    rows.forEach(function (c) {
      var run = S.hkind === 'eps' ? (c.eb ? ['up', c.eb] : c.em ? ['dn', -c.em] : ['mu', 0]) : (c.rb ? ['up', c.rb] : c.rm ? ['dn', -c.rm] : ['mu', 0]);
      g += '<div class="hl" title="' + esc(c.name || '') + '">' + tk(c.t) + ' <span class="mu">' + esc((c.name || '').slice(0, 12)) + '</span></div><div class="r ' + run[0] + '">' + (run[1] > 0 ? '+' + run[1] : run[1] || '0') + '</div>';
      for (var j = off; j < cols.length; j++) {
        var q = c.q && c.q[j], v = q ? q[vi] : null, s = q ? q[vi + 1] : null;
        var tip = c.t + ' ' + label(cols[j]) + ': ' + (v === 1 ? 'beat' : v === -1 ? 'missed' : v === 0 ? 'in line' : 'no report or estimate') + (num(s) ? ' (' + sg(s) + '%)' : '');
        g += '<div class="c" style="background:' + cellColor(v, s) + '" title="' + esc(tip) + '"></div>';
      }
    });
    g += '</div>';
    h += '<div class="eb-scroll" style="padding:6px">' + g + '</div>';
    if (total > 100) h += '<div class="eb-more"><button class="eb-chip" data-k="hall" data-v="' + (S.hall ? '0' : '1') + '">' + (S.hall ? 'Show the largest 100' : 'Show all ' + total) + '</button></div>';
    return h;
  }

  function dots(c, n) {
    var cols = D.cols || [], out = '';
    for (var j = cols.length - n; j < cols.length; j++) {
      var q = c.q && c.q[j], v = q ? q[0] : null;
      out += '<i style="background:' + cellColor(v, q ? q[1] : null) + '" title="' + esc(label(cols[j])) + '"></i>';
    }
    return '<span class="eb-dots">' + out + '</span>';
  }

  function boards() {
    var B = D.boards || {}, list = (B[S.board] || []).map(function (t) { return BY[t]; }).filter(Boolean);
    var runKey = {beating: 'eb', missing: 'em', both: 'bb', rev_missing: 'rm', broke: 'broke', turned: 'turned'}[S.board];
    var what = {beating: 'beats in a row', missing: 'misses in a row', both: 'beat both in a row', rev_missing: 'revenue misses in a row', broke: 'beats in a row before this miss', turned: 'misses in a row before this beat'}[S.board];
    if (S.border === 'size') list.sort(function (a, b) { return a.rank - b.rank; });
    else list.sort(function (a, b) { return (b[runKey] || 0) - (a[runKey] || 0) || a.rank - b.rank; });
    var good = S.board === 'beating' || S.board === 'both' || S.board === 'turned';
    var h = chips('eb-bd', [['beating', 'Beating in a row (' + (B.beating || []).length + ')'], ['missing', 'Missing in a row (' + (B.missing || []).length + ')'],
      ['both', 'Beat EPS and revenue (' + (B.both || []).length + ')'], ['rev_missing', 'Missing revenue (' + (B.rev_missing || []).length + ')'],
      ['broke', 'Long run just broke (' + (B.broke || []).length + ')'], ['turned', 'Turned around (' + (B.turned || []).length + ')']], S.board, 'board') +
      chips('eb-bo', [['size', 'Largest first'], ['run', 'Longest run first']], S.border, 'border');
    h += '<div class="eb-scroll"><table><thead><tr><th class="l">#</th><th class="l">Company</th><th class="l">Sector</th><th>Market value</th><th>Run</th><th>Longest ever</th><th>Beats, last 4</th><th>A year before</th><th>Beat rate, 3 years</th><th class="l">Last 12 quarters (EPS)</th><th>Last report</th></tr></thead><tbody>';
    h += list.map(function (c) {
      var L = c.last || {};
      return '<tr data-t="' + esc(c.t) + '"><td class="l mu">' + c.rank + '</td><td class="l">' + tk(c.t) + '<span class="eb-n">' + esc(c.name || '') + '</span></td><td class="l mu">' + esc(c.sector || '') + '</td><td>' + mc(c.mc) + '</td>' +
        '<td class="' + (good ? 'up' : 'dn') + '"><b>' + (c[runKey] || 0) + '</b></td><td class="mu">' + (good ? c.lb : c.lm) + '</td><td>' + (c.b4 == null ? '—' : c.b4 + ' of 4') + '</td><td class="mu">' + (c.b4_prev == null ? '—' : c.b4_prev + ' of 4') + '</td>' +
        '<td>' + pc(c.rate12) + '</td><td class="l">' + dots(c, 12) + '</td><td>' + esc(L.date || '') + ' ' + (num(L.es) ? '<span class="' + cls(L.es) + '">' + sg(L.es) + '%</span>' : '') + '</td></tr>';
    }).join('') || '<tr><td class="l" colspan="11">No company on this board today.</td></tr>';
    h += '</tbody></table></div><p class="eb-note">Run: ' + esc(what) + ', counted on each company\'s own reports back to ' + esc((D.summary || {}).since ? label(D.summary.since) : '1996') + '.</p>';
    return h;
  }

  function lineChart(id, rows, series, xl) {
    var W = 900, H = 260, L = 34, R = 10, T = 10, Bm = 24, n = rows.length;
    if (!n) return '';
    var lo = 0, hi = 0;
    series.forEach(function (s) { rows.forEach(function (r) { if (num(r[s[0]])) hi = Math.max(hi, r[s[0]]); }); });
    hi = Math.ceil(hi / 10) * 10 || 10;
    function x(i) { return L + (W - L - R) * (n === 1 ? 0.5 : i / (n - 1)); }
    function y(v) { return T + (H - T - Bm) * (1 - (v - lo) / (hi - lo)); }
    var g = '';
    for (var v = 0; v <= hi; v += hi > 50 ? 20 : 10) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(v) + '" y2="' + y(v) + '" stroke="#1a2230"/><text x="' + (L - 4) + '" y="' + (y(v) + 4) + '" fill="#8c97ab" font-size="10" text-anchor="end">' + v + '%</text>';
    var step = Math.max(1, Math.round(n / 10));
    rows.forEach(function (r, i) { if (i % step === 0) g += '<text x="' + x(i) + '" y="' + (H - 6) + '" fill="#8c97ab" font-size="10" text-anchor="middle">' + esc(xl(r)) + '</text>'; });
    series.forEach(function (s) {
      var d = '', pen = false;
      rows.forEach(function (r, i) { var v = r[s[0]]; if (num(v)) { d += (pen ? 'L' : 'M') + x(i).toFixed(1) + ' ' + y(v).toFixed(1); pen = true; } else pen = false; });
      g += '<path d="' + d + '" fill="none" stroke="' + s[2] + '" stroke-width="2"/>';
    });
    var key = series.map(function (s) { return '<span class="eb-key"><i style="background:' + s[2] + '"></i>' + esc(s[1]) + '</span>'; }).join('');
    return '<div class="eb-chart" id="' + id + '"><div class="eb-bar">' + key + '</div><svg viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="none">' + g +
      '<line class="cur" x1="0" x2="0" y1="' + T + '" y2="' + (H - Bm) + '" stroke="#cfe3ff" stroke-opacity="0" /><rect x="' + L + '" y="0" width="' + (W - L - R) + '" height="' + H + '" fill="transparent" class="hit"/></svg><div class="eb-read"></div></div>';
  }

  function wireChart(id, rows, series, xl) {
    var box = document.getElementById(id);
    if (!box) return;
    var svg = box.querySelector('svg'), hit = box.querySelector('.hit'), cur = box.querySelector('.cur'), rd = box.querySelector('.eb-read');
    function show(i) {
      var r = rows[i]; if (!r) return;
      var X = 34 + (900 - 44) * (rows.length === 1 ? 0.5 : i / (rows.length - 1));
      cur.setAttribute('x1', X); cur.setAttribute('x2', X); cur.setAttribute('stroke-opacity', '.5');
      rd.innerHTML = '<b>' + esc(xl(r, true)) + '</b> · ' + series.map(function (s) {
        var ch = r[s[0] + '_yoy'];
        return esc(s[1]) + ' ' + pc(r[s[0]]) + (num(ch) ? ' <span class="' + cls(s[3] ? -ch : ch) + '">(' + sg(ch) + ' on a year)</span>' : '');
      }).join(' · ') + (num(r.n) ? ' · ' + r.n + ' reports' : '');
    }
    hit.addEventListener('mousemove', function (e) {
      var b = svg.getBoundingClientRect(), fx = (e.clientX - b.left) / b.width * 900;
      show(Math.max(0, Math.min(rows.length - 1, Math.round((fx - 34) / (900 - 44) * (rows.length - 1)))));
    });
    show(rows.length - 1);
  }

  var SERIES = {
    run: [['run4', 'On a 4+ beat run', '#39ff14'], ['miss2', 'On a 2+ miss run', '#ff4d6d', 1]],
    beat: [['beat', 'Beat EPS', '#22d3ee'], ['miss', 'Missed EPS', '#ff4d6d', 1], ['rbeat', 'Beat revenue', '#fbbf24']]
  };

  function history() {
    var rows = S.hist === 'years' ? (D.years || []) : (D.seasons || []).filter(function (s) { return s.n >= 100; });
    var h = chips('eb-hi', [['seasons', 'Every season'], ['years', 'Year by year']], S.hist, 'hist') +
      chips('eb-hs', [['run', 'Runs of beats and misses'], ['beat', 'Beat and miss shares']], S.hseries, 'hseries');
    h += lineChart('eb-hc', rows, SERIES[S.hseries], function (r, long) { return r.year ? String(r.year) : long ? label(r.k) : r.k.slice(0, 4); });
    var tr = (S.hist === 'years' ? (D.years || []) : (D.seasons || []).filter(function (s) { return s.n >= 100; })).slice().reverse();
    h += '<div class="eb-scroll" style="margin-top:8px;max-height:340px;overflow-y:auto"><table><thead><tr><th class="l">' + (S.hist === 'years' ? 'Year' : 'Season') + '</th>' + (S.hist === 'years' ? '<th>Seasons</th>' : '<th>Reports</th>') +
      '<th>Beat EPS</th><th>Change on a year</th><th>Missed EPS</th><th>Change on a year</th><th>Beat revenue</th><th>4+ beat run</th><th>Change on a year</th><th>2+ miss run</th><th>Change on a year</th></tr></thead><tbody>' +
      tr.map(function (r) {
        return '<tr><td class="l"><b>' + esc(r.year ? r.year : label(r.k)) + (r.running ? ' (running)' : '') + '</b></td><td class="mu">' + (r.year ? r.seasons : r.n) + '</td>' +
          '<td>' + pc(r.beat) + '</td><td class="' + cls(r.beat_yoy) + '">' + sg(r.beat_yoy) + '</td><td>' + pc(r.miss) + '</td><td class="' + cls(-r.miss_yoy) + '">' + sg(r.miss_yoy) + '</td>' +
          '<td>' + pc(r.rbeat) + '</td><td>' + pc(r.run4) + '</td><td class="' + cls(r.run4_yoy) + '">' + sg(r.run4_yoy) + '</td><td>' + pc(r.miss2) + '</td><td class="' + cls(-r.miss2_yoy) + '">' + sg(r.miss2_yoy) + '</td></tr>';
      }).join('') + '</tbody></table></div>';
    return h;
  }

  function sectorHeat() {
    var seas = (D.seasons || []).filter(function (s) { return s.n >= 100 && !s.running; }).slice(-20), secs = {};
    seas.forEach(function (s) { Object.keys(s.sectors || {}).forEach(function (k) { secs[k] = 1; }); });
    var names = Object.keys(secs).sort();
    var h = '<div class="eb-heat" style="grid-template-columns:150px repeat(' + seas.length + ',minmax(30px,1fr));min-width:' + (160 + seas.length * 32) + 'px"><div class="hl hh" style="text-align:left">Sector</div>';
    seas.forEach(function (s, i) { h += '<div class="hh">' + (i % 2 === 0 || i === seas.length - 1 ? short(s.k) : '') + '</div>'; });
    names.forEach(function (sec) {
      h += '<div class="hl">' + esc(sec) + '</div>';
      seas.forEach(function (s) {
        var x = (s.sectors || {})[sec], b = x ? x[1] : null;
        var col = !num(b) ? '#0d1117' : b >= 50 ? 'rgba(57,255,20,' + (0.2 + 0.8 * Math.min(1, (b - 50) / 40)).toFixed(2) + ')' : 'rgba(255,23,68,' + (0.2 + 0.8 * Math.min(1, (50 - b) / 40)).toFixed(2) + ')';
        h += '<div class="c" style="height:22px;background:' + col + ';color:#fff;font-size:10px;text-align:center;line-height:22px" title="' + esc(sec + ' ' + label(s.k) + ': ' + pc(b) + ' beat, ' + (x ? pc(x[2]) + ' missed, ' + x[0] + ' reports' : 'no reports')) + '">' + (num(b) ? Math.round(b) : '') + '</div>';
      });
    });
    return '<div class="eb-scroll" style="padding:6px">' + h + '</div>';
  }

  function render() {
    var s = D.summary || {};
    var h = '<div class="eb-h"><h2>Beats, misses and streaks · S&amp;P 500</h2><span>' + esc(s.members || 0) + ' companies, largest first · seasons since ' + esc(label(s.since)) + ' · as of ' + esc(D.as_of || '') + '</span></div>';
    h += tiles();
    h += '<h3 id="eb-s-flags">Who beat and who missed, newest reports</h3>' + flags();
    h += '<h3 id="eb-s-heat">Heat map, every company quarter by quarter</h3>' + heat();
    h += '<h3 id="eb-s-runs">Beating and missing in a row</h3>' + boards();
    h += '<h3 id="eb-s-hist">How common runs are, every season since 1996</h3>' + history();
    h += '<h3 id="eb-s-sec">Sectors: share that beat EPS, last 20 seasons</h3>' + sectorHeat();
    var R = D.rules || {};
    h += '<p class="eb-note">' + esc(R.verdict || '') + ' ' + esc(R.run || '') + ' ' + esc(R.members || '') + ' Source: ' + esc((D.source || {}).name || 'Financial Modeling Prep') + ', refreshed daily.</p>';
    host.innerHTML = h;
    var rows = S.hist === 'years' ? (D.years || []) : (D.seasons || []).filter(function (x) { return x.n >= 100; });
    wireChart('eb-hc', rows, SERIES[S.hseries], function (r, long) { return r.year ? String(r.year) : long ? label(r.k) : r.k.slice(0, 4); });
    var sel = document.getElementById('eb-hsec');
    if (sel) sel.addEventListener('change', function () { S.hsec = sel.value; render(); });
  }

  host.addEventListener('click', function (e) {
    var b = e.target.closest && e.target.closest('button.eb-chip');
    if (!b) return;
    var k = b.getAttribute('data-k'), v = b.getAttribute('data-v');
    if (k === 'hcols') v = +v;
    if (k === 'fall' || k === 'hall') v = v === '1';
    S[k] = v;
    var y = window.scrollY;
    render();
    window.scrollTo(0, y);
  });

  host.innerHTML = '<div class="eb-h"><h2>Beats, misses and streaks · S&amp;P 500</h2><span>Reading…</span></div>';
  fetch(PROXY + '/data/earnings-beats.json?t=' + Date.now()).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) {
    if (!d || !d.companies) { host.innerHTML = '<div class="eb-h"><h2>Beats, misses and streaks · S&amp;P 500</h2><span>Not published yet; the engine runs daily at 5:35 PM Chicago time.</span></div>'; return; }
    D = d;
    (d.companies || []).forEach(function (c) { BY[c.t] = c; });
    render();
    window.jhEarningsBeats = {data: d, state: S, render: render};
  }).catch(function () { host.innerHTML = '<div class="eb-h"><h2>Beats, misses and streaks · S&amp;P 500</h2><span>Could not read the data just now.</span></div>'; });
})();
