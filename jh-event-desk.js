/* jh-event-desk.js 1.0.0 - Event-Driven Desk (event-desk.html) over data/event-desk.json from justhodl-event-desk.
   Pending deals priced from SEC deal filings (spread, annualised, implied odds as an estimate), deal chart against offer and downside,
   S&P 500 addition candidates and addition effect since 1996, spin-offs, activist stakes, deal years since 1996 with change on a year.
   Khalid 2026-12-17: "I like these build all of them". */
(function () {
  'use strict';
  var BASE = 'https://justhodl-dashboard-live.s3.amazonaws.com/';
  var D = null, H = null, S = {kind: 'all', board: 'all', id: null, spin: 'fresh', ymode: 'deals', sort: null, dir: -1};
  var $ = function (id) { return document.getElementById(id); };
  var esc = function (s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); };
  var num = function (v, d) { return v == null || isNaN(v) ? '–' : Number(v).toFixed(d == null ? 2 : d); };
  var sgn = function (v, d) { return v == null || isNaN(v) ? '–' : (v > 0 ? '+' : '') + Number(v).toFixed(d == null ? 1 : d); };
  var money = function (v) { if (v == null || isNaN(v)) return '–'; v = Number(v); return v >= 1e12 ? '$' + (v / 1e12).toFixed(2) + 'T' : v >= 1e9 ? '$' + (v / 1e9).toFixed(1) + 'B' : v >= 1e6 ? '$' + (v / 1e6).toFixed(0) + 'M' : '$' + v.toFixed(0); };
  var EST = '<span class="est">estimate</span>';
  var safeUrl = function (u) { return /^https:\/\/(www\.sec\.gov|justhodl\.ai)\//.test(u || '') ? u : null; };
  function chips(el, opts, cur, fn) {
    el.innerHTML = opts.map(function (o) { return '<span class="ed-chip' + (o[0] === cur ? ' on' : '') + '" data-v="' + esc(o[0]) + '">' + esc(o[1]) + '</span>'; }).join('');
    Array.prototype.forEach.call(el.querySelectorAll('.ed-chip'), function (c) { c.onclick = function () { fn(c.getAttribute('data-v')); }; });
  }
  function tip(e, html) { var t = $('ed-tip'); if (!html) { t.style.display = 'none'; return; } t.innerHTML = html; t.style.display = 'block';
    t.style.left = Math.min(e.clientX + 14, window.innerWidth - 330) + 'px'; t.style.top = Math.min(e.clientY + 14, window.innerHeight - 160) + 'px'; }
  function spreadCol(v) {
    if (v == null) return '#15171c';
    if (v < 0) return 'rgba(179,136,255,.45)';
    var a = Math.min(1, v / 20);
    return 'rgba(255,' + Math.round(171 - 148 * a) + ',' + Math.round(0 + 68 * a) + ',' + (0.2 + 0.6 * a).toFixed(2) + ')';
  }
  function oddsCol(v) { if (v == null) return '#15171c'; return v >= 85 ? 'rgba(57,255,20,.45)' : v >= 65 ? 'rgba(255,171,0,.45)' : 'rgba(255,23,68,.55)'; }

  function load() {
    Promise.all([
      fetch(BASE + 'data/event-desk.json?t=' + Date.now()).then(function (r) { return r.json(); }),
      fetch(BASE + 'data/event-desk/history.json?t=' + Date.now()).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; })
    ]).then(function (x) { D = x[0]; H = x[1]; render(); }).catch(function (e) { $('ed-status').textContent = 'Could not read the desk: ' + e; });
  }

  function render() {
    var s = D.summary || {};
    $('ed-status').textContent = 'As of ' + D.as_of + ' · updated ' + (D.generated_at || '').replace('T', ' ').slice(0, 16) + ' UTC · ' + (s.deals || 0) + ' deals priced, ' + (s.not_read || 0) + ' not priced yet';
    $('ed-read').textContent = D.reading || '';
    var tiles = [
      ['Deals priced', s.priced || 0, (s.cash || 0) + ' cash · ' + (s.stock || 0) + ' stock · ' + (s.mixed || 0) + ' mixed'],
      ['S&P 500 targets', s.sp500 || 0, 'members being bought'],
      ['Median spread', s.median_spread_pct != null ? num(s.median_spread_pct, 2) + '%' : '–', 'to the offer value today'],
      ['Median annualised', s.median_annualized_pct != null ? num(s.median_annualized_pct, 1) + '%' : '–', 'to the expected close'],
      ['Median implied odds', s.median_odds_pct != null ? num(s.median_odds_pct, 0) + '%' : '–', 'model estimate'],
      ['Index candidates', s.index_candidates || 0, 'outside the S&P 500, ranked'],
      ['Spin-offs', s.spinoffs || 0, (s.pending_spinoffs || 0) + ' pending registrations'],
      ['New activist stakes', s.stakes_new || 0, '13D filings on the feed']
    ];
    $('ed-tiles').innerHTML = tiles.map(function (t) { return '<div class="ed-tile"><h3>' + esc(t[0]) + '</h3><b>' + esc(t[1]) + '</b><div>' + esc(t[2]) + '</div></div>'; }).join('');
    var kf = function (v) { S.kind = v; chips($('ed-kind'), [['all', 'All'], ['cash', 'Cash'], ['stock', 'Stock'], ['mixed', 'Cash and stock'], ['sp500', 'S&P 500 targets']], S.kind, kf); deals(); };
    kf(S.kind);
    var bf = function (v) { S.board = v; chips($('ed-boardf'), [['all', 'Every deal'], ['tight_carry', 'Tight carry'], ['doubted', 'Market doubts'], ['above_terms', 'Above the offer']], S.board, bf); deals(); };
    bf(S.board);
    picker(); odds(); hist(); index(); spins(); stakes(); years(); method();
    $('ed').setAttribute('data-ed-ready', '1');
    var h = decodeURIComponent((location.hash || '').replace('#deal=', ''));
    var first = (D.deals || [])[0];
    show(h && (D.deals || []).some(function (r) { return r.target === h; }) ? h : first && first.target);
  }

  var DCOLS = [['target', 'Target'], ['acquirer', 'Buyer'], ['kind', 'Terms'], ['price', 'Price'], ['offer_value', 'Offer value'], ['spread_pct', 'Spread'], ['annualized_pct', 'Annualised'],
    ['implied_odds_pct', 'Odds est.'], ['premium_pct', 'Premium'], ['days_to_close', 'Days left'], ['expected_close', 'Close by'], ['mcap', 'Size'], ['first_filed', 'First filing']];
  function deals() {
    var b = D.board || {}, set = S.board !== 'all' ? (b[S.board] || []) : null;
    var rows = (D.deals || []).filter(function (r) {
      if (set && set.indexOf(r.target) < 0) return false;
      if (S.kind === 'sp500') return r.sp500_target || r.sp500;
      if (S.kind === 'mixed') return r.kind === 'cash and stock' || r.kind === 'election';
      return S.kind === 'all' || r.kind === S.kind;
    });
    if (S.sort) {
      var k = S.sort;
      rows = rows.slice().sort(function (a, c) { var x = a[k], y = c[k]; if (x == null) return 1; if (y == null) return -1; return (x > y ? 1 : x < y ? -1 : 0) * S.dir; });
    }
    var h = '<table class="ed-t"><thead><tr>' + DCOLS.map(function (c, i) { return '<th' + (i === 0 ? ' class="ed-n"' : '') + (S.sort === c[0] ? ' style="color:var(--acc)"' : '') + ' data-k="' + c[0] + '">' + c[1] + '</th>'; }).join('') + '</tr></thead><tbody>';
    h += rows.map(function (r) {
      var terms = r.kind === 'cash' ? '$' + num(r.cash) + ' cash' : r.kind === 'stock' ? num(r.ratio, 4) + ' sh' : r.kind === 'election' ? 'election: $' + num(r.cash) + ' or ' + num(r.ratio, 4) + ' sh' : '$' + num(r.cash) + ' + ' + num(r.ratio, 4) + ' sh';
      if (r.cvr) terms += ' + CVR';
      return '<tr data-id="' + esc(r.target) + '" class="' + (r.sp500_target || r.sp500 ? 'bench' : '') + '"><th class="ed-n"><b>' + esc(r.target) + (r.sp500_target || r.sp500 ? ' ★' : '') + '</b><span>' + esc(r.target_name || '') + (r.tender ? ' · tender offer' : '') + '</span></th>' +
        '<td>' + esc(r.acquirer || r.acquirer_name || '–') + '</td><td class="ed-s">' + esc(terms) + '</td><td>' + num(r.price) + '</td><td>' + num(r.offer_value) + '</td>' +
        '<td class="ed-c" style="background:' + spreadCol(r.spread_pct) + '">' + sgn(r.spread_pct, 2) + '%</td><td>' + sgn(r.annualized_pct, 1) + '%</td>' +
        '<td class="ed-c" style="background:' + oddsCol(r.implied_odds_pct) + '">' + (r.implied_odds_pct != null ? num(r.implied_odds_pct, 0) + '%' : '–') + '</td>' +
        '<td>' + sgn(r.premium_pct, 0) + '%</td><td>' + (r.days_to_close != null ? r.days_to_close : '–') + '</td><td>' + esc(r.expected_close || '') + (r.close_basis === 'estimate' ? ' ~' : '') + '</td>' +
        '<td>' + money(r.mcap) + '</td><td>' + esc(r.first_filed || '') + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('ed-deals').innerHTML = rows.length ? h : '<p class="ed-note" style="padding:10px">No deal in this view.</p>';
    Array.prototype.forEach.call($('ed-deals').querySelectorAll('tbody tr'), function (tr) { tr.onclick = function () { show(tr.getAttribute('data-id'), true); }; });
    Array.prototype.forEach.call($('ed-deals').querySelectorAll('thead th'), function (th) { th.onclick = function () { var k = th.getAttribute('data-k'); if (S.sort === k) S.dir = -S.dir; else { S.sort = k; S.dir = -1; } deals(); }; });
    var np = D.not_priced || [];
    $('ed-deals-note').innerHTML = '★ S&amp;P 500 member. Odds = (price − downside) / (offer − downside), an estimate. "~" on the close date: no date read from the filing, a typical deal length used. ' +
      (np.length ? 'Not priced yet (' + np.length + '): ' + np.slice(0, 30).map(function (r) { return esc(r.target) + ' (' + esc(r.why) + ')'; }).join(', ') + (np.length > 30 ? '…' : '') : '');
  }

  function picker() {
    $('ed-pick').innerHTML = (D.deals || []).map(function (r) { return '<option value="' + esc(r.target) + '">' + esc(r.target + ' · ' + (r.target_name || '') + ' · spread ' + sgn(r.spread_pct, 2) + '%') + '</option>'; }).join('');
    $('ed-pick').onchange = function () { show(this.value, false); };
  }

  function show(t, scroll) {
    if (!t) return;
    S.id = t; $('ed-pick').value = t;
    Array.prototype.forEach.call(document.querySelectorAll('#ed-deals tbody tr'), function (tr) { tr.classList.toggle('sel', tr.getAttribute('data-id') === t); });
    var r = (D.deals || []).filter(function (x) { return x.target === t; })[0];
    if (!r) return;
    var link = safeUrl(r.doc);
    $('ed-detail-head').innerHTML = '<b>' + esc(r.target_name || r.target) + '</b> (' + esc(r.target) + ') being bought by <b>' + esc(r.acquirer_name || r.acquirer || '?') + '</b>' + (r.acquirer ? ' (' + esc(r.acquirer) + ' at ' + num(r.acquirer_price) + ')' : '') +
      '<br>Price ' + num(r.price) + ' (' + sgn(r.change_pct, 2) + '% today) · offer value ' + num(r.offer_value) + ' · spread <b>' + sgn(r.spread_pct, 2) + '%</b> · annualised ' + sgn(r.annualized_pct, 1) + '% to ' + esc(r.expected_close || '?') + (r.close_basis === 'estimate' ? EST : ' (' + esc(r.close_basis || '') + ')') +
      '<br>Unaffected close ' + num(r.unaffected_price) + ' on ' + esc(r.unaffected_date || '?') + (r.unaffected_basis === 'estimate' ? EST : '') + ' · downside if it breaks ' + num(r.downside) + EST + ' · implied odds <b>' + (r.implied_odds_pct != null ? num(r.implied_odds_pct, 0) + '%' : '–') + '</b>' + EST +
      '<br>Terms read from ' + esc(r.terms_form || '') + ' filed ' + esc(r.terms_filed || '') + (link ? ' · <a href="' + esc(link) + '" target="_blank" rel="noopener">open the filing</a>' : '') + (r.flags && r.flags.length ? ' · flags: ' + esc(r.flags.join(', ')) : '');
    $('ed-snip').textContent = r.snippet ? '“' + r.snippet + '”' : 'No snippet kept.';
    if (scroll) $('s-detail').scrollIntoView({behavior: 'smooth'});
    drawPath(r);
  }

  function axes(svg, opt) {
    var W = Math.max(320, svg.clientWidth || 1000), Hh = svg.clientHeight || 320, L = 50, R = 12, T = 12, B = 24;
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + Hh);
    var X = function (t) { return L + (W - L - R) * (t - opt.t0) / ((opt.t1 - opt.t0) || 1); };
    var Y = function (v) { return T + (Hh - T - B) * (opt.hi - v) / ((opt.hi - opt.lo) || 1); };
    var g = '';
    for (var i = 0; i <= 5; i++) { var v = opt.lo + (opt.hi - opt.lo) * i / 5; g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="4" y="' + (Y(v) + 4) + '">' + (opt.fmt ? opt.fmt(v) : v.toFixed(1)) + '</text>'; }
    return {W: W, H: Hh, L: L, R: R, T: T, B: B, X: X, Y: Y, g: g};
  }

  function drawPath(r) {
    var svg = $('ed-px'), pts = (r.path || []).filter(function (p) { return p[1] != null; });
    if (!pts.length) { svg.innerHTML = '<text x="20" y="40">No price path kept for this deal yet.</text>'; return; }
    var t0 = Date.parse(pts[0][0]), t1 = Date.parse(r.expected_close || pts[pts.length - 1][0]);
    if (!(t1 > Date.parse(pts[pts.length - 1][0]))) t1 = Date.parse(pts[pts.length - 1][0]);
    var vals = pts.map(function (p) { return p[1]; }).concat([r.offer_value, r.downside, r.unaffected_price].filter(function (v) { return v != null; }));
    var lo = Math.min.apply(null, vals) * 0.97, hi = Math.max.apply(null, vals) * 1.02;
    var a = axes(svg, {t0: t0, t1: t1, lo: lo, hi: hi, fmt: function (v) { return v.toFixed(v < 20 ? 2 : 0); }});
    var g = a.g;
    var m0 = new Date(t0), m1 = new Date(t1);
    for (var d = new Date(m0.getFullYear(), m0.getMonth() + 1, 1); d <= m1; d.setMonth(d.getMonth() + 2)) { var x = a.X(d.getTime()); g += '<line class="g" x1="' + x + '" x2="' + x + '" y1="' + a.T + '" y2="' + (a.H - a.B) + '"/><text x="' + (x + 3) + '" y="' + (a.H - 6) + '">' + d.toISOString().slice(0, 7) + '</text>'; }
    var hl = function (v, c, lab) { if (v == null) return ''; return '<line x1="' + a.L + '" x2="' + (a.W - a.R) + '" y1="' + a.Y(v) + '" y2="' + a.Y(v) + '" stroke="' + c + '" stroke-dasharray="6 4" stroke-width="1.3"/><text x="' + (a.W - a.R - 4) + '" y="' + (a.Y(v) - 4) + '" text-anchor="end" style="fill:' + c + '">' + lab + ' ' + num(v) + '</text>'; };
    g += hl(r.offer_value, '#39ff14', 'offer') + hl(r.downside, '#ff1744', 'downside (est.)');
    if (r.unaffected_date && Date.parse(r.unaffected_date) >= t0) { var ux = a.X(Date.parse(r.unaffected_date)); g += '<line x1="' + ux + '" x2="' + ux + '" y1="' + a.T + '" y2="' + (a.H - a.B) + '" stroke="#ffd54f" stroke-dasharray="3 3"/><text x="' + (ux + 4) + '" y="' + (a.T + 12) + '" style="fill:#ffd54f">unaffected ' + esc(r.unaffected_date) + '</text>'; }
    if (r.expected_close) { var cx = a.X(Date.parse(r.expected_close)); g += '<line x1="' + cx + '" x2="' + cx + '" y1="' + a.T + '" y2="' + (a.H - a.B) + '" stroke="#4fc3f7" stroke-dasharray="3 3"/><text x="' + (cx - 4) + '" y="' + (a.T + 12) + '" text-anchor="end" style="fill:#4fc3f7">close ' + esc(r.expected_close) + '</text>'; }
    g += '<path d="' + pts.map(function (p, k) { return (k ? 'L' : 'M') + a.X(Date.parse(p[0])).toFixed(1) + ',' + a.Y(p[1]).toFixed(1); }).join('') + '" fill="none" stroke="#e8ebf1" stroke-width="1.6"/>';
    svg.innerHTML = g;
    svg.onmousemove = function (e) {
      var rc = svg.getBoundingClientRect(), x = (e.clientX - rc.left) / rc.width * a.W, t = t0 + (x - a.L) / (a.W - a.L - a.R) * (t1 - t0);
      var best = null; pts.forEach(function (p) { if (Date.parse(p[0]) <= t) best = p; });
      if (!best) { tip(e, null); return; }
      tip(e, '<b>' + best[0] + '</b><br>' + esc(r.target) + ' ' + num(best[1]) + (r.offer_value ? '<br>gap to today\'s offer value ' + sgn(100 * (r.offer_value / best[1] - 1), 2) + '%' : ''));
    };
    svg.onmouseleave = function () { tip(null, null); };
  }

  function bars(el, rows, key, fmt, col, max) {
    el.innerHTML = rows.map(function (r) {
      var v = r[key], w = v == null ? 0 : Math.max(1, Math.min(100, 100 * Math.max(0, v) / max));
      return '<div class="n" data-id="' + esc(r.target) + '" title="' + esc(r.target_name || '') + '">' + esc(r.target) + (r.sp500_target || r.sp500 ? ' ★' : '') + '</div><div class="b"><i style="width:' + w + '%;background:' + col(v) + '"></i></div><div>' + fmt(v) + '</div>';
    }).join('');
    Array.prototype.forEach.call(el.querySelectorAll('.n'), function (n) { n.onclick = function () { show(n.getAttribute('data-id'), true); }; });
  }
  function odds() {
    var live = (D.deals || []).filter(function (r) { return r.implied_odds_pct != null; }).slice().sort(function (a, b) { return b.implied_odds_pct - a.implied_odds_pct; });
    bars($('ed-odds'), live.slice(0, 40), 'implied_odds_pct', function (v) { return num(v, 0) + '%'; }, function (v) { return v >= 85 ? '#39ff14' : v >= 65 ? '#ffab00' : '#ff1744'; }, 100);
    var carry = (D.deals || []).filter(function (r) { return r.annualized_pct != null; }).slice().sort(function (a, b) { return b.annualized_pct - a.annualized_pct; });
    var mx = Math.max.apply(null, carry.map(function (r) { return Math.min(60, r.annualized_pct); }).concat([10]));
    bars($('ed-carry'), carry.slice(0, 40), 'annualized_pct', function (v) { return sgn(v, 1) + '%'; }, function (v) { return v > 15 ? '#ff1744' : v > 6 ? '#ffab00' : '#4fc3f7'; }, mx);
    $('ed-odds').insertAdjacentHTML('beforebegin', '');
  }

  function hist() {
    var rows = (H && H.rows) || [], svg = $('ed-hist');
    if (rows.length < 2) { svg.innerHTML = '<text x="20" y="40">The daily line starts with the first run (' + esc(rows.length ? rows[0].date : D.as_of) + ') and fills in a point a day.</text>'; return; }
    var t0 = Date.parse(rows[0].date), t1 = Date.parse(rows[rows.length - 1].date);
    var a = axes(svg, {t0: t0, t1: t1, lo: 0, hi: 100, fmt: function (v) { return v.toFixed(0); }});
    var g = a.g, ln = function (k, c, sc) { return '<path d="' + rows.filter(function (r) { return r[k] != null; }).map(function (r, i) { return (i ? 'L' : 'M') + a.X(Date.parse(r.date)).toFixed(1) + ',' + a.Y(Math.min(100, r[k] * sc)).toFixed(1); }).join('') + '" fill="none" stroke="' + c + '" stroke-width="1.6"/>'; };
    g += ln('median_odds_pct', '#39ff14', 1) + ln('median_annualized_pct', '#ffab00', 1) + ln('median_spread_pct', '#4fc3f7', 5);
    g += '<text x="' + (a.L + 6) + '" y="' + (a.T + 12) + '" style="fill:#39ff14">odds %</text><text x="' + (a.L + 70) + '" y="' + (a.T + 12) + '" style="fill:#ffab00">annualised %</text><text x="' + (a.L + 180) + '" y="' + (a.T + 12) + '" style="fill:#4fc3f7">spread % × 5</text>';
    svg.innerHTML = g;
  }

  function index() {
    var ix = D.index || {}, c = D.index_candidates || [];
    $('ed-cands').innerHTML = c.length ? '<table class="ed-t"><thead><tr><th class="ed-n">Candidate</th><th>Size</th><th>Profit rule</th><th>Net income TTM</th><th>1Y</th><th>$ volume/day</th><th>Size rank</th><th style="text-align:left">Seen by</th></tr></thead><tbody>' +
      c.slice(0, 60).map(function (r) {
        return '<tr><th class="ed-n"><b>' + esc(r.ticker) + '</b><span>' + esc((r.name || '') + (r.sector ? ' · ' + r.sector : '')) + '</span></th><td>' + (r.mcap_bn != null ? '$' + num(r.mcap_bn, 1) + 'B' : '–') + '</td>' +
          '<td class="ed-c" style="background:' + (r.passes_profit_rule === true ? 'rgba(57,255,20,.4)' : r.passes_profit_rule === false ? 'rgba(255,23,68,.4)' : '#15171c') + '">' + (r.passes_profit_rule === true ? 'passes' : r.passes_profit_rule === false ? 'fails' : '–') + '</td>' +
          '<td>' + (r.ni_ttm_bn != null ? '$' + num(r.ni_ttm_bn, 2) + 'B' : '–') + '</td><td>' + sgn(r.one_year_pct, 0) + (r.one_year_pct != null ? '%' : '') + '</td><td>' + (r.adv_mil != null ? '$' + num(r.adv_mil, 0) + 'M' : '–') + '</td><td>' + (r.size_rank || '–') + '</td><td class="ed-s">' + esc((r.sources || []).join(', ')) + '</td></tr>';
      }).join('') + '</tbody></table>' : '<p class="ed-note" style="padding:10px">No candidate list today.</p>';
    var ey = ix.effect_years || [], svg = $('ed-eff');
    if (ey.length) {
      var vals = []; ey.forEach(function (y) { vals.push(y.run_in_pct, y.after_pct); });
      var lo = Math.min(0, Math.min.apply(null, vals)), hi = Math.max(1, Math.max.apply(null, vals));
      var W = Math.max(320, svg.clientWidth || 1000), Hh = svg.clientHeight || 260, L = 40, R = 8, T = 14, B = 22;
      svg.setAttribute('viewBox', '0 0 ' + W + ' ' + Hh);
      var Y = function (v) { return T + (Hh - T - B) * (hi - v) / ((hi - lo) || 1); }, bw = (W - L - R) / ey.length, g = '';
      for (var i = 0; i <= 4; i++) { var v = lo + (hi - lo) * i / 4; g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="2" y="' + (Y(v) + 4) + '">' + v.toFixed(0) + '%</text>'; }
      ey.forEach(function (y, k) {
        var x = L + k * bw, z = Y(0);
        [['run_in_pct', '#4fc3f7', 0], ['after_pct', '#ff8a80', 0.5]].forEach(function (s) { var yy = Y(y[s[0]]); g += '<rect x="' + (x + 1 + s[2] * (bw - 2) / 2) + '" y="' + Math.min(yy, z) + '" width="' + Math.max(1, (bw - 2) / 2) + '" height="' + Math.abs(z - yy) + '" fill="' + s[1] + '"><title>' + y.year + ' (' + y.n + ' adds): run-in ' + y.run_in_pct + '%, after ' + y.after_pct + '%</title></rect>'; });
        if (k % Math.max(1, Math.ceil(ey.length / 10)) === 0) g += '<text x="' + (x + 2) + '" y="' + (Hh - 6) + '">' + y.year + '</text>';
      });
      g += '<text x="' + (L + 6) + '" y="' + (T + 10) + '" style="fill:#4fc3f7">run-in: announcement to the day before joining</text><text x="' + (L + 6) + '" y="' + (T + 24) + '" style="fill:#ff8a80">after: first 20 sessions in the index</text>';
      svg.innerHTML = g;
    } else svg.innerHTML = '<text x="20" y="40">Addition effect still being measured.</text>';
    var tr = ix.typical_recent, cov = ix.effect_coverage || {};
    $('ed-eff-note').textContent = 'Each added stock against SPY. ' + (tr ? 'Last ' + tr.years + ' (' + tr.n + ' additions): run-in ' + sgn(tr.run_in_pct, 2) + '%, after ' + sgn(tr.after_pct, 2) + '%. ' : '') +
      'Measured: ' + (cov.done || 0) + ' additions' + (cov.pending ? ', ' + cov.pending + ' still to measure' : '') + (cov.missing ? ', ' + cov.missing + ' with no price history' : '') + '.';
    var rec = ix.recent || [];
    $('ed-changes').innerHTML = '<table class="ed-t"><thead><tr><th>Date</th><th class="ed-n">Added</th><th class="ed-n">Removed</th><th>Run-in</th><th>After</th></tr></thead><tbody>' +
      rec.map(function (r) { return '<tr><td>' + esc(r.date) + '</td><th class="ed-n"><b>' + esc(r.added || '–') + '</b><span>' + esc(r.added_name || '') + '</span></th><th class="ed-n"><b>' + esc(r.removed || '–') + '</b><span>' + esc(r.reason || r.removed_name || '') + '</span></th>' +
        '<td>' + (r.effect ? sgn(r.effect.run_in_pct, 1) + '%' : '–') + '</td><td>' + (r.effect ? sgn(r.effect.after_pct, 1) + '%' : '–') + '</td></tr>'; }).join('') + '</tbody></table>';
  }

  function spins() {
    var sp = D.spinoffs || {};
    var f = function (v) {
      S.spin = v; chips($('ed-spinf'), [['fresh', 'New (' + (sp.fresh || []).length + ')'], ['seasoned', 'Seasoned (' + (sp.seasoned || []).length + ')'], ['top', 'Top setups (' + (sp.top || []).length + ')'], ['pending', 'Pending (' + (sp.pending || []).length + ')']], S.spin, f);
      var rows = (sp[v] || []).slice();
      if (v === 'pending') {
        $('ed-spins').innerHTML = rows.length ? '<table class="ed-t"><thead><tr><th class="ed-n">Company</th><th>Filed</th><th style="text-align:left">Note</th><th>Filing</th></tr></thead><tbody>' +
          rows.map(function (r) { var u = safeUrl(r.filing_url); return '<tr><th class="ed-n"><b>' + esc(r.name) + '</b></th><td>' + esc(r.filed_date || '') + '</td><td class="ed-s">' + esc(r.note || '') + '</td><td>' + (u ? '<a href="' + esc(u) + '" target="_blank" rel="noopener">Form 10</a>' : '') + '</td></tr>'; }).join('') + '</tbody></table>' : '<p class="ed-note" style="padding:10px">None pending.</p>';
        return;
      }
      rows.sort(function (a, b) { return (b.sp500 ? 1 : 0) - (a.sp500 ? 1 : 0) || (b.market_cap || 0) - (a.market_cap || 0); });
      $('ed-spins').innerHTML = rows.length ? '<table class="ed-t"><thead><tr><th class="ed-n">Spin-off</th><th>Parent</th><th>Size</th><th>Price</th><th>From 52w high</th><th>Days trading</th><th>Score</th><th>Tier</th><th style="text-align:left">Thesis</th></tr></thead><tbody>' +
        rows.map(function (r) { return '<tr class="' + (r.sp500 ? 'bench' : '') + '"><th class="ed-n"><b>' + esc(r.symbol) + (r.sp500 ? ' ★' : '') + '</b><span>' + esc((r.name || '') + (r.sector ? ' · ' + r.sector : '')) + '</span></th><td>' + esc(r.parent || '–') + '</td><td>' + money(r.market_cap) + '</td><td>' + num(r.price) + '</td>' +
          '<td>' + sgn(r.from_52w_high_pct, 1) + '%</td><td>' + (r.days_trading != null ? r.days_trading : '–') + '</td><td>' + num(r.spinoff_score, 0) + '</td><td>' + esc(r.tier || '') + '</td><td class="ed-s" style="white-space:normal;min-width:260px">' + esc(r.thesis || '') + '</td></tr>'; }).join('') + '</tbody></table>' : '<p class="ed-note" style="padding:10px">None in this group.</p>';
    };
    f(S.spin);
  }

  function stakes() {
    var rows = (D.stakes || []).slice().sort(function (a, b) { return (b.sp500 ? 1 : 0) - (a.sp500 ? 1 : 0) || String(b.date || '').localeCompare(String(a.date || '')); });
    $('ed-stakes').innerHTML = rows.length ? '<table class="ed-t"><thead><tr><th>Filed</th><th class="ed-n">Target</th><th class="ed-n">Filer</th><th>Stake</th><th>Form</th><th style="text-align:left">Purpose (filer\'s words, cut)</th><th>Filing</th></tr></thead><tbody>' +
      rows.map(function (r) { var u = safeUrl(r.url); return '<tr class="' + (r.sp500 ? 'bench' : '') + '"><td>' + esc(r.date || '') + '</td><th class="ed-n"><b>' + esc(r.target || '–') + (r.sp500 ? ' ★' : '') + '</b><span>' + esc(r.target_name || '') + '</span></th><th class="ed-n"><b>' + esc(r.filer || '') + '</b><span>' + esc(r.filer_type || '') + '</span></th>' +
        '<td>' + (r.pct != null ? num(r.pct, 1) + '%' : '–') + '</td><td>' + esc(r.form || '') + '</td><td class="ed-s" style="white-space:normal;min-width:260px">' + esc(r.purpose || '') + '</td><td>' + (u ? '<a href="' + esc(u) + '" target="_blank" rel="noopener">13D</a>' : '') + '</td></tr>'; }).join('') + '</tbody></table>' : '<p class="ed-note" style="padding:10px">No new stakes on the feed.</p>';
    var sp = D.sp500_stakes || [];
    if (sp.length) $('ed-stakes').insertAdjacentHTML('afterend', '<p class="ed-note">Recent activist filings on S&amp;P 500 members: ' + sp.slice(0, 20).map(function (r) { return esc(r.ticker) + ' ' + esc(r.date) + ' (' + esc(r.form) + ')'; }).join(' · ') + '</p>');
  }

  var YK = [['mergers', 'Merger proxies'], ['tenders', 'Tender offers'], ['going_private', 'Going private'], ['activist', 'Activist 13D'], ['spinoffs', 'Spin-off Form 10'], ['proxy_fights', 'Proxy fights']];
  function years() {
    var ys = D.years || [];
    var f = function (v) { S.ymode = v; chips($('ed-ymode'), [['deals', 'Deal filings'], ['returns', 'Returns'], ['index', 'S&P 500 changes']], S.ymode, f); ychart(ys); };
    f(S.ymode);
    $('ed-years').innerHTML = '<table class="ed-t"><thead><tr><th class="ed-n">Year</th>' + YK.map(function (k) { return '<th>' + k[1] + '</th><th>chg</th>'; }).join('') + '<th>S&amp;P 500 adds</th><th>Removed in takeovers</th><th>SPY</th><th>Arb fund (MNA)</th></tr></thead><tbody>' +
      ys.slice().reverse().map(function (y) {
        return '<tr><th class="ed-n"><b>' + y.year + (y.partial_months ? ' (' + y.partial_months + ' mo)' : '') + '</b></th>' + YK.map(function (k) { var c = y[k[0] + '_yoy_pct']; return '<td>' + (y[k[0]] != null ? y[k[0]] : '–') + '</td><td style="color:' + (c == null ? 'var(--tx3)' : c >= 0 ? '#9ccc65' : '#ff8a80') + '">' + (c != null ? sgn(c, 0) + '%' : '–') + '</td>'; }).join('') +
          '<td>' + (y.sp500_added != null ? y.sp500_added : '–') + '</td><td>' + (y.sp500_removed_takeover != null ? y.sp500_removed_takeover : '–') + '</td><td>' + (y.spy_pct != null ? sgn(y.spy_pct, 1) + '%' : '–') + '</td><td>' + (y.arb_etf_pct != null ? sgn(y.arb_etf_pct, 1) + '%' : '–') + '</td></tr>';
      }).join('') + '</tbody></table>';
  }
  function ychart(ys) {
    var svg = $('ed-ychart'); if (!ys.length) { svg.innerHTML = ''; return; }
    var W = Math.max(320, svg.clientWidth || 1000), Hh = svg.clientHeight || 320, L = 46, R = 10, T = 30, B = 24;
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + Hh);
    var series = S.ymode === 'returns' ? [['spy_pct', 'SPY', '#4fc3f7'], ['arb_etf_pct', 'Merger arb fund MNA', '#39ff14']] : S.ymode === 'index' ? [['sp500_added', 'S&P 500 additions', '#4fc3f7'], ['sp500_removed_takeover', 'removed in takeovers', '#ff8a80']] :
      [['mergers', 'merger proxies', '#4fc3f7'], ['tenders', 'tender offers', '#39ff14'], ['going_private', 'going private', '#ffab00'], ['activist', 'activist 13D', '#ff8a80'], ['spinoffs', 'spin-off Form 10', '#b388ff']];
    var vals = []; ys.forEach(function (y) { series.forEach(function (s) { if (y[s[0]] != null) vals.push(y[s[0]]); }); });
    var lo = Math.min(0, Math.min.apply(null, vals)), hi = Math.max.apply(null, vals) || 1;
    var bw = (W - L - R) / ys.length, X = function (k) { return L + k * bw + bw / 2; }, Y = function (v) { return T + (Hh - T - B) * (hi - v) / ((hi - lo) || 1); }, g = '';
    for (var i = 0; i <= 4; i++) { var v = lo + (hi - lo) * i / 4; g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '"/><text x="2" y="' + (Y(v) + 4) + '">' + v.toFixed(0) + (S.ymode === 'returns' ? '%' : '') + '</text>'; }
    ys.forEach(function (y, k) { if (k % Math.max(1, Math.ceil(ys.length / 12)) === 0) g += '<text x="' + (X(k) - 12) + '" y="' + (Hh - 6) + '">' + y.year + '</text>'; });
    if (S.ymode === 'returns') {
      ys.forEach(function (y, k) { series.forEach(function (s, j) { var v = y[s[0]]; if (v == null) return; var yy = Y(v), z = Y(0); g += '<rect x="' + (L + k * bw + 1 + j * (bw - 2) / 2) + '" y="' + Math.min(yy, z) + '" width="' + Math.max(1, (bw - 2) / 2) + '" height="' + Math.abs(z - yy) + '" fill="' + s[2] + '"><title>' + y.year + ' ' + s[1] + ' ' + v + '%</title></rect>'; }); });
    } else {
      series.forEach(function (s) { var p = ys.map(function (y, k) { return y[s[0]] == null ? null : X(k).toFixed(1) + ',' + Y(y[s[0]]).toFixed(1); }).filter(Boolean); g += '<polyline points="' + p.join(' ') + '" fill="none" stroke="' + s[2] + '" stroke-width="2"/>'; });
    }
    var lx = L + 4; series.forEach(function (s) { g += '<text x="' + lx + '" y="16" style="fill:' + s[2] + '">' + esc(s[1]) + '</text>'; lx += 12 + 7 * s[1].length; });
    svg.innerHTML = g;
  }

  function method() {
    var li = function (xs) { return '<ul>' + (xs || []).map(function (x) { return '<li>' + esc(x) + '</li>'; }).join('') + '</ul>'; };
    $('ed-method').innerHTML = '<h3 style="font-size:13px">Method</h3>' + li(D.method) + '<h3 style="font-size:13px">Limits</h3>' + li(D.limitations) +
      '<h3 style="font-size:13px">Estimates on this page</h3>' + li(D.estimates) +
      '<h3 style="font-size:13px">Sources</h3><ul>' + (D.source || []).map(function (s) { return '<li><a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a> — ' + esc(s.note) + '</li>'; }).join('') + '</ul>';
  }

  window.jhEventDesk = {state: function () { return {deal: S.id, deals: D ? (D.deals || []).length : 0, candidates: D ? (D.index_candidates || []).length : 0}; }};
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', load); else load();
})();
