/* jh-asset-picker.js 1.0.0 — asset-picker.html
   Draws data/asset-picker.json (engine justhodl-asset-picker): one ranked list across stocks, funds and every asset
   class, each pick beside its own tested record (how often it worked, average gain, bad case), the blended stock
   score's record since 1996 with the clean test from 2011 shaded, every asset class, regime rotation and the ETF
   scorecard. The S&P 500 is the first row of every list. Nothing is drawn that the document does not hold. */
(function () {
  'use strict';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var OOS = '2011-01-01';
  var REG_COL = { Goldilocks: '#39ff14', Boom: '#ffb000', Stagflation: '#ff1744', Slowdown: '#4d8dff' };
  var REG_ORDER = ['Goldilocks', 'Boom', 'Stagflation', 'Slowdown'];
  var D = null;
  var S = { ideas: 'all', stock: 'picks', ssort: 'ret_risk', sdir: -1, aclass: 'all', fclass: 'all' };

  function $(id) { return document.getElementById(id); }
  function esc(s) { return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'); }
  function num(v) { return v != null && isFinite(v); }
  function pc(v, nd, sign) { if (!num(v)) return '—'; nd = nd == null ? 1 : nd; return (sign !== false && v > 0 ? '+' : '') + (v * 100).toFixed(nd) + '%'; }
  function pl(v, nd) { return pc(v, nd, false); }
  function fx(v, nd) { return num(v) ? (+v).toFixed(nd == null ? 2 : nd) : '—'; }
  function money(v) {
    if (!num(v)) return '—';
    var a = Math.abs(v), s = v < 0 ? '-' : '';
    if (a >= 1e12) return s + '$' + (a / 1e12).toFixed(2) + 'T';
    if (a >= 1e9) return s + '$' + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + 'B';
    if (a >= 1e6) return s + '$' + (a / 1e6).toFixed(0) + 'M';
    return s + '$' + a.toFixed(0);
  }
  function col(v, span) {
    if (!num(v)) return '#15171c';
    if (window.JHDesign && window.JHDesign.heat) return window.JHDesign.heat(v, span);
    var x = Math.max(-1, Math.min(1, v / span)), a = Math.abs(x);
    return x >= 0 ? 'rgba(34,171,148,' + (0.15 + 0.85 * a).toFixed(3) + ')' : 'rgba(242,54,69,' + (0.15 + 0.85 * a).toFixed(3) + ')';
  }
  function ink(bg) { return (window.JHDesign && window.JHDesign.ink && /^#/.test(bg)) ? window.JHDesign.ink(bg) : '#f2f4f7'; }
  function cs(v, span) { var b = col(v, span); return ' class="ap-c" style="background:' + b + ';color:' + ink(b) + '"'; }
  function gj(p) {
    function one(base) { return fetch(base + '/' + p + '?t=' + Date.now()).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one('https://justhodl.ai').catch(function () { return one(PX); }).catch(function () { return null; });
  }
  function chips(el, items, cur, onpick) {
    if (!el) return;
    el.innerHTML = items.map(function (it) { return '<button type="button" class="ap-chip' + (it[0] === cur ? ' on' : '') + '" data-k="' + esc(it[0]) + '">' + esc(it[1]) + '</button>'; }).join('');
    el.querySelectorAll('button').forEach(function (b) { b.onclick = function () { onpick(b.getAttribute('data-k')); }; });
  }
  // a currency held against the dollar is "FX:JPY"; the chart knows it as the pair JPYUSD
  function chartLink(sym) { return '/chart.html?s=' + encodeURIComponent(/^FX:/.test(sym) ? sym.slice(3) + 'USD' : sym); }
  function rowClicks(host) {
    host.querySelectorAll('tr[data-s]').forEach(function (tr) {
      tr.onclick = function () {
        var s = tr.getAttribute('data-s');
        if (typeof window.jhGoSymbol === 'function') { try { window.jhGoSymbol(s); return; } catch (e) { /* fall through */ } }
        window.open(chartLink(s), '_blank', 'noopener');
      };
    });
  }

  /* ------------------------------------------------------------------ tooltip */
  var tip = null;
  function showTip(ev, html) { tip = tip || $('ap-tip'); tip.innerHTML = html; tip.style.display = 'block'; var x = ev.clientX + 14, y = ev.clientY + 14; if (x + 330 > innerWidth) x = ev.clientX - 334; if (y + 160 > innerHeight) y = ev.clientY - 160; tip.style.left = x + 'px'; tip.style.top = y + 'px'; }
  function hideTip() { if (tip) tip.style.display = 'none'; }

  /* ------------------------------------------------------------------ line chart (growth of $1, log scale) */
  function lineChart(svg, series, opts) {
    if (!svg) return;
    opts = opts || {};
    var W = 1000, H = svg.viewBox.baseVal.height || 320, L = 54, R = 70, T = 14, B = 24;
    var all = [];
    series.forEach(function (s) { s.pts.forEach(function (p) { if (num(p[1]) && p[1] > 0) all.push(p); }); });
    if (!all.length) { svg.innerHTML = '<text x="20" y="40">No history in the document yet.</text>'; return; }
    var dates = all.map(function (p) { return p[0]; }).sort();
    var d0 = Date.parse(dates[0]), d1 = Date.parse(dates[dates.length - 1]);
    var lo = Math.min.apply(null, all.map(function (p) { return p[1]; })), hi = Math.max.apply(null, all.map(function (p) { return p[1]; }));
    var lg = opts.log !== false && hi / lo > 3;
    function fy(v) { var a = lg ? Math.log(lo) : lo, b = lg ? Math.log(hi) : hi, x = lg ? Math.log(v) : v; return T + (H - T - B) * (1 - (x - a) / ((b - a) || 1)); }
    function fx2(d) { return L + (W - L - R) * ((Date.parse(d) - d0) / ((d1 - d0) || 1)); }
    var h = '';
    if (Date.parse(OOS) > d0 && Date.parse(OOS) < d1) h += '<rect x="' + fx2(OOS).toFixed(1) + '" y="' + T + '" width="' + (W - R - fx2(OOS)).toFixed(1) + '" height="' + (H - T - B) + '" fill="var(--oos)"/>';
    var ticks = lg ? [0.25, 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256] : [];
    if (!lg) { var st = (hi - lo) / 4; for (var i = 0; i <= 4; i++) ticks.push(lo + st * i); }
    ticks.forEach(function (v) { if (v < lo * 0.98 || v > hi * 1.02) return; var y = fy(v).toFixed(1); h += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y + '" y2="' + y + '"/><text x="6" y="' + (+y + 4) + '">$' + (v >= 10 ? v.toFixed(0) : v.toFixed(2)) + '</text>'; });
    var y0 = +dates[0].slice(0, 4), y1 = +dates[dates.length - 1].slice(0, 4), step = y1 - y0 > 16 ? 4 : y1 - y0 > 8 ? 2 : 1;
    for (var yy = Math.ceil(y0 / step) * step; yy <= y1; yy += step) { var x = fx2(yy + '-01-01'); if (x >= L && x <= W - R) h += '<text x="' + (x - 14).toFixed(1) + '" y="' + (H - 6) + '">' + yy + '</text>'; }
    series.forEach(function (s) {
      var d = '';
      s.pts.forEach(function (p, i) { if (!num(p[1]) || p[1] <= 0) return; d += (d ? 'L' : 'M') + fx2(p[0]).toFixed(1) + ',' + fy(p[1]).toFixed(1); });
      h += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (s.w || 2) + '"/>';
      var last = s.pts[s.pts.length - 1];
      if (last && num(last[1])) h += '<text x="' + (W - R + 4) + '" y="' + (fy(last[1]) + 4).toFixed(1) + '" style="fill:' + s.color + '">$' + last[1].toFixed(last[1] >= 10 ? 1 : 2) + '</text>';
    });
    h += '<line id="ap-hl" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#5d6472" stroke-width="1" style="display:none"/>';
    svg.innerHTML = h;
    svg.onmousemove = function (ev) {
      var r = svg.getBoundingClientRect(), x = (ev.clientX - r.left) / r.width * W;
      var t = d0 + (x - L) / (W - L - R) * (d1 - d0);
      var best = null;
      series[0].pts.forEach(function (p) { if (!best || Math.abs(Date.parse(p[0]) - t) < Math.abs(Date.parse(best[0]) - t)) best = p; });
      if (!best) return;
      var hl = svg.querySelector('#ap-hl'); hl.setAttribute('x1', fx2(best[0])); hl.setAttribute('x2', fx2(best[0])); hl.style.display = '';
      showTip(ev, '<b>' + esc(best[0]) + '</b><br>' + series.map(function (s) {
        var p = s.pts.filter(function (q) { return q[0] === best[0]; })[0];
        return '<span style="color:' + s.color + '">' + esc(s.name) + '</span> $' + (p && num(p[1]) ? p[1].toFixed(2) : '—');
      }).join('<br>') + (best[0] >= OOS ? '<br><span class="mut">clean test period</span>' : ''));
    };
    svg.onmouseleave = function () { hideTip(); var hl = svg.querySelector('#ap-hl'); if (hl) hl.style.display = 'none'; };
  }
  function legend(el, items) { if (el) el.innerHTML = items.map(function (it) { return '<span><i style="background:' + it[1] + '"></i>' + esc(it[0]) + '</span>'; }).join(''); }

  /* ------------------------------------------------------------------ record cards */
  function recCard(title, r, kind) {
    if (!r) return '<div class="ap-rec"><h4>' + esc(title) + '</h4><div class="mut">no record yet</div></div>';
    var rows = [];
    rows.push(['Months tested', (r.months || '—') + (r.from ? ' (' + r.from.slice(0, 7) + ' to ' + (r.to || '').slice(0, 7) + ')' : '')]);
    if (kind === 'stock') {
      rows.push(['Months picks beat all members', pl(r.hit_rate, 0)]);
      rows.push(['Average lead a month', pc(r.avg_excess_m, 2)]);
      rows.push(['Yearly return, picks', pc(r.cagr_picks)]);
      rows.push(['Yearly return, all members', pc(r.cagr_all)]);
      rows.push(['Worst month, picks', pc(r.worst_month)]);
      rows.push(['Worst 12 months, picks', pc(r.worst_12m)]);
      rows.push(['Deepest fall, picks', pc(r.max_drawdown)]);
    } else {
      rows.push(['Yearly return', pc(r.cagr)]);
      rows.push(['Volatility', pl(r.vol)]);
      rows.push(['Return for the risk (Sharpe)', fx(r.sharpe)]);
      rows.push(['Months up', pl(r.hit_rate, 0)]);
      rows.push(['Worst month', pc(r.worst_month)]);
      rows.push(['Worst 12 months', pc(r.worst_12m)]);
      rows.push(['Deepest fall', pc(r.max_drawdown)]);
    }
    return '<div class="ap-rec"><h4>' + esc(title) + '</h4><dl>' + rows.map(function (x) { return '<dt>' + esc(x[0]) + '</dt><dd>' + esc(x[1]) + '</dd>'; }).join('') + '</dl></div>';
  }

  /* ------------------------------------------------------------------ years table with change on a year */
  function yearsTable(rows, a, b) {
    if (!rows || !rows.length) return '<div class="ap-note" style="padding:8px">No yearly record yet.</div>';
    var rs = rows.slice().sort(function (x, y) { return x.year < y.year ? 1 : -1; });
    return '<table class="ap-t"><thead><tr><th class="ap-n">Year</th><th>' + esc(a) + '</th><th>' + esc(b) + '</th><th>Lead</th><th>Lead change on a year</th><th>Months</th></tr></thead><tbody>' +
      rs.map(function (y) {
        return '<tr><th class="ap-n"><b>' + esc(y.year) + '</b></th><td' + cs(y.picks, 0.3) + '>' + pc(y.picks) + '</td><td' + cs(y.basket, 0.3) + '>' + pc(y.basket) + '</td><td' + cs(y.lead, 0.15) + '>' + pc(y.lead) + '</td><td' + cs(y.change, 0.2) + '>' + pc(y.change) + '</td><td>' + esc(y.months) + '</td></tr>';
      }).join('') + '</tbody></table>';
  }
  function yearsFromCurve(curve) {
    var out = [], prev = null, by = {};
    (curve || []).forEach(function (p) { by[p[0].slice(0, 4)] = p; });
    var ys = Object.keys(by).sort();
    var start = curve && curve.length ? [null, 1, 1] : null;
    ys.forEach(function (y) {
      var end = by[y], base = prev || start;
      var months = (curve || []).filter(function (p) { return p[0].slice(0, 4) === y; }).length;
      var pk = end[1] / base[1] - 1, al = end[2] / base[2] - 1;
      out.push({ year: y, picks: pk, basket: al, lead: pk - al, months: months });
      prev = end;
    });
    for (var i = 1; i < out.length; i++) out[i].change = out[i].lead - out[i - 1].lead;
    return out;
  }

  /* ------------------------------------------------------------------ read + tiles */
  function drawRead() {
    var reg = D.regime || {}, st = D.stocks || {}, bl = (st.blend || {}), late = bl.late || {}, idea = (D.ideas || [])[1];
    var parts = [];
    if (reg.now) parts.push('The economy reads as <b>' + esc(reg.now) + '</b> (' + esc(reg.meaning || '') + ').');
    if (num(late.hit_rate)) parts.push('Since 2011, the clean test, the stock picks beat all S&amp;P 500 members in ' + pl(late.hit_rate, 0) + ' of months, by ' + pc(late.avg_excess_m, 2) + ' a month on average; their worst month was ' + pc(late.worst_month) + '.');
    if (idea) parts.push('After the S&amp;P 500, the best idea for the risk is <b>' + esc(idea.name || idea.sym) + '</b> (' + esc(idea['class']) + '), expected ' + pc(idea.exp_12m) + ' over 12 months with ' + pl(idea.vol, 0) + ' volatility.');
    parts.push('These are estimates from history, not promises.');
    var ed = D.edge || {};
    var ev = ['stocks', 'assets', 'funds'].filter(function (k) { return ed[k] && ed[k].text; }).map(function (k) {
      return '<li><b style="color:' + (ed[k].backed ? 'var(--up)' : 'var(--dn)') + '">' + (ed[k].backed ? 'Proven' : 'Not proven') + '</b> ' + esc(ed[k].text) + '</li>';
    });
    $('ap-read').innerHTML = parts.join(' ') + (ev.length ? '<ul class="ap-edge">' + ev.join('') + '</ul>' : '');
    var a = D.assets || {}, f = D.funds || {};
    var tiles = [
      ['Regime', reg.now || '—', esc(reg.meaning || '') + (reg.basis ? '<br>' + esc(reg.basis) : '')],
      ['Stock picks', (st.picks || []).length, 'of ' + (st.count || 0) + ' S&P 500 members scored'],
      ['Picks beat members', pl(late.hit_rate, 0), 'of months since 2011 · ' + pc(late.avg_excess_m, 2) + ' a month'],
      ['Cross-asset picks', pc(((a.late || {})[a.method] || {}).cagr), 'a year since 2011 · Sharpe ' + fx(((a.late || {})[a.method] || {}).sharpe)],
      ['Funds scored', f.count || 0, (f.with_holdings || 0) + ' with holdings read'],
      ['Cash rate', pl(D.cash_rate, 2), 'Treasury bill, what any pick has to beat']
    ];
    $('ap-tiles').innerHTML = tiles.map(function (t) { return '<div class="ap-tile"><h3>' + esc(t[0]) + '</h3><b>' + esc(t[1]) + '</b><div>' + t[2] + '</div></div>'; }).join('');
  }

  /* ------------------------------------------------------------------ ideas */
  function drawIdeas() {
    var rows = D.ideas || [];
    var classes = {};
    rows.forEach(function (x) { classes[x['class']] = 1; });
    var items = [['all', 'All']].concat(Object.keys(classes).sort().map(function (c) { return [c, c]; }));
    chips($('ap-ideas-f'), items, S.ideas, function (k) { S.ideas = k; drawIdeas(); });
    var show = rows.filter(function (x, i) { return S.ideas === 'all' || x['class'] === S.ideas || x.sym === 'SPY'; });
    $('ap-ideas').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Idea</th><th>Class</th><th>Expected 12 months</th><th>Volatility</th><th>Return for the risk</th><th>Times it worked</th><th>Bad case (1 in 10)</th><th>Good case (1 in 10)</th><th>Method proven</th><th class="ap-l">Based on</th></tr></thead><tbody>' +
      show.map(function (x) {
        return '<tr data-s="' + esc(x.sym) + '"' + (x.sym === 'SPY' ? ' class="bench"' : '') + '><th class="ap-n"><b>' + esc(x.sym) + '</b><span>' + esc(x.name || '') + '</span></th><td class="ap-l">' + esc(x['class']) + '</td><td' + cs(x.exp_12m, 0.3) + '>' + pc(x.exp_12m) + '</td><td>' + pl(x.vol, 0) + '</td><td' + cs(x.score, 1) + '>' + fx(x.score) + '</td><td>' + pl(x.win, 0) + '</td><td' + cs(x.p10, 0.4) + '>' + pc(x.p10, 0) + '</td><td' + cs(x.p90, 0.6) + '>' + pc(x.p90, 0) + '</td><td style="color:' + (x.backed ? 'var(--up)' : 'var(--tx3)') + '">' + (x.sym === 'SPY' ? '—' : x.backed ? 'yes' : 'no') + '</td><td class="ap-l">' + esc(x.how || '') + '</td></tr>';
      }).join('') + '</tbody></table>';
    rowClicks($('ap-ideas'));
    $('ap-ideas-note').textContent = 'Expected return is the average next-12-month return in comparable past months, using only months already finished at the time. Times it worked = share of those months with a gain. Method proven = the method behind the idea beat its own plain basket from 2011 on, a test it never saw while it was built; proven ideas come first. ' + ((D.ideas_rule && D.ideas_rule.text) ? D.ideas_rule.text + (D.ideas_rule.left_out && D.ideas_rule.left_out.length ? ' Left off now: ' + D.ideas_rule.left_out.slice(0, 12).join(', ') + (D.ideas_rule.left_out.length > 12 ? ' and ' + (D.ideas_rule.left_out.length - 12) + ' more' : '') + '. ' : ' ') : '') + 'Click a row for its chart.';
  }

  /* ------------------------------------------------------------------ stocks */
  function drawStocks() {
    var st = D.stocks || {}, bl = st.blend || {};
    var cov = st.coverage || {};
    $('ap-stock-warn').innerHTML = cov.note && (cov.years_short_of_prices || []).length ? '<div class="ap-warn">' + esc(cov.note) + '</div>' : '';
    $('ap-blend-recs').innerHTML = recCard('Whole record', bl.all, 'stock') + recCard('Before 2011', bl.early, 'stock') + recCard('2011 onward, clean test', bl.late, 'stock');
    var curve = st.blend_curve || [];
    legend($('ap-blend-leg'), [['Picks (top two tenths, no red flag)', '#ffb000'], ['All S&P 500 members, equal weight', '#8b93a3']]);
    lineChart($('ap-blend-curve'), [
      { name: 'Picks', color: '#ffb000', pts: curve.map(function (p) { return [p[0], p[1]]; }), w: 2.2 },
      { name: 'All members', color: '#8b93a3', pts: curve.map(function (p) { return [p[0], p[2]]; }), w: 1.6 }
    ]);
    chips($('ap-stock-v'), [['picks', 'Picks'], ['top', 'Top scored']], S.stock, function (k) { S.stock = k; drawPickTable(); });
    drawPickTable();
    $('ap-blend-years').innerHTML = yearsTable(yearsFromCurve(curve), 'Picks', 'All members');
    drawDeciles(st.deciles || {});
    drawSignals(st.signals || {}, st.weights || {});
    drawVetoes(st.vetoes || {});
    drawCoverage(cov);
  }
  function drawPickTable() {
    var st = D.stocks || {}, dec = st.deciles || {};
    var rows = (S.stock === 'picks' ? st.picks : st.top) || [];
    rows = rows.slice().sort(function (a, b) { var x = a[S.ssort], y = b[S.ssort]; return S.sdir * ((num(x) ? x : -1e9) - (num(y) ? y : -1e9)); });
    var cols = [['exp_12m', 'Expected 12 months'], ['vol', 'Volatility'], ['ret_risk', 'Return for the risk'], ['tenth', 'Score tenth'], ['win', 'Times it worked'], ['p10', 'Bad case'], ['mcap', 'Market value']];
    var html = '<table class="ap-t"><thead><tr><th class="ap-n">Company</th><th class="ap-l">Sector</th>' +
      cols.map(function (c) { return '<th class="ap-h' + (S.ssort === c[0] ? ' on' : '') + '" data-k="' + c[0] + '">' + esc(c[1]) + '</th>'; }).join('') +
      '<th>Tenth record: avg</th><th>Momentum</th><th>Quality</th><th>Earnings drift</th><th>F-score</th><th>Insiders</th></tr></thead><tbody>';
    html += rows.map(function (x) {
      var d = dec[String(x.tenth)] || {}, s = x.sig || {};
      var flags = (x.flags || []).map(function (f) { return '<span class="ap-flag">' + esc(f) + '</span>'; }).join('');
      return '<tr data-s="' + esc(x.sym) + '"><th class="ap-n"><b>' + esc(x.sym) + flags + '</b><span>' + esc(x.name || '') + '</span></th><td class="ap-l">' + esc(x.sector || '') + '</td>' +
        '<td' + cs(x.exp_12m, 0.3) + '>' + pc(x.exp_12m) + '</td><td>' + pl(x.vol, 0) + '</td><td' + cs(x.ret_risk, 1) + '>' + fx(x.ret_risk) + '</td><td>' + esc(x.tenth) + '</td>' +
        '<td>' + pl(x.win, 0) + '</td><td' + cs(x.p10, 0.4) + '>' + pc(x.p10, 0) + '</td><td>' + money(x.mcap) + '</td>' +
        '<td' + cs(d.avg, 0.3) + '>' + pc(d.avg) + '</td><td' + cs(s.mom, 0.5) + '>' + pc(s.mom, 0) + '</td><td>' + fx(s.gpa) + '</td><td' + cs(s.drift, 0.5) + '>' + fx(s.drift) + '</td><td>' + (num(s.fscore) ? s.fscore : '—') + '</td><td' + cs(s.insider, 0.2) + '>' + fx(s.insider) + '</td></tr>';
    }).join('') + '</tbody></table>';
    $('ap-picks').innerHTML = html;
    $('ap-picks').querySelectorAll('th.ap-h').forEach(function (th) { th.onclick = function () { var k = th.getAttribute('data-k'); if (S.ssort === k) S.sdir = -S.sdir; else { S.ssort = k; S.sdir = k === 'tenth' || k === 'vol' ? 1 : -1; } drawPickTable(); }; });
    rowClicks($('ap-picks'));
    $('ap-picks-note').textContent = 'Expected 12 months, times it worked and bad case come from every past month of the same score tenth (1 = best). The tenth record column is that tenth\'s average next-12-month return since 1996. Click a column to sort, a row for its chart.';
  }
  function drawDeciles(dec) {
    var svg = $('ap-deciles'); if (!svg) return;
    var W = 1000, H = 200, L = 50, B = 22, T = 10, ks = Object.keys(dec).sort(function (a, b) { return a - b; });
    if (!ks.length) { svg.innerHTML = '<text x="20" y="40">No tenths yet.</text>'; return; }
    var vals = ks.map(function (k) { return dec[k].avg; }).filter(num);
    var hi = Math.max.apply(null, vals.concat([0])), lo = Math.min.apply(null, vals.concat([0]));
    function fy(v) { return T + (H - T - B) * (1 - (v - lo) / ((hi - lo) || 1)); }
    var bw = (W - L - 10) / ks.length, h = '<line class="g" x1="' + L + '" x2="' + W + '" y1="' + fy(0) + '" y2="' + fy(0) + '"/>';
    ks.forEach(function (k, i) {
      var v = dec[k].avg; if (!num(v)) return;
      var y = fy(Math.max(v, 0)), hh = Math.abs(fy(v) - fy(0));
      h += '<rect data-k="' + k + '" x="' + (L + i * bw + 6).toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + (bw - 12).toFixed(1) + '" height="' + Math.max(hh, 1).toFixed(1) + '" fill="' + col(v - (dec[ks[ks.length - 1]].avg || 0), 0.1) + '"/>';
      h += '<text x="' + (L + i * bw + bw / 2 - 6).toFixed(1) + '" y="' + (H - 6) + '">' + k + '</text><text x="' + (L + i * bw + bw / 2 - 18).toFixed(1) + '" y="' + (y - 4).toFixed(1) + '">' + pc(v, 0) + '</text>';
    });
    svg.innerHTML = h;
    svg.querySelectorAll('rect').forEach(function (r) {
      r.onmousemove = function (ev) { var d = dec[r.getAttribute('data-k')]; showTip(ev, '<b>Tenth ' + r.getAttribute('data-k') + '</b><br>average ' + pc(d.avg) + ', median ' + pc(d.median) + '<br>gain in ' + pl(d.win, 0) + ' of cases<br>1 in 10 worse than ' + pc(d.p10) + '<br>' + d.n + ' company-months'); };
      r.onmouseleave = hideTip;
    });
  }
  function drawSignals(sig, w) {
    var keys = Object.keys(sig);
    $('ap-signals').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Signal</th><th class="ap-l">What it measures</th><th>Weight now</th><th>Months beat, all</th><th>Lead a month, all</th><th>Months beat, since 2011</th><th>Lead a month, since 2011</th><th>Worst 12 months, since 2011</th><th>Rank link (IC)</th></tr></thead><tbody>' +
      keys.map(function (k) {
        var s = sig[k], r = s.record || {}, a = r.all || {}, l = r.late || {};
        return '<tr><th class="ap-n"><b>' + esc(s.name || k) + '</b></th><td class="ap-l">' + esc(s.what || '') + '</td><td>' + (num(w[k]) ? pl(w[k], 0) : '—') + '</td><td' + cs((a.hit_rate || 0.5) - 0.5, 0.1) + '>' + pl(a.hit_rate, 0) + '</td><td' + cs(a.avg_excess_m, 0.005) + '>' + pc(a.avg_excess_m, 2) + '</td><td' + cs((l.hit_rate || 0.5) - 0.5, 0.1) + '>' + pl(l.hit_rate, 0) + '</td><td' + cs(l.avg_excess_m, 0.005) + '>' + pc(l.avg_excess_m, 2) + '</td><td' + cs(l.worst_12m, 0.3) + '>' + pc(l.worst_12m) + '</td><td>' + fx(a.avg_ic, 3) + '</td></tr>';
      }).join('') + '</tbody></table>';
  }
  function drawVetoes(v) {
    var keys = Object.keys(v);
    $('ap-vetoes').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Red flag</th><th class="ap-l">Meaning</th><th>Months tested</th><th>Flagged did worse</th><th>Flagged minus the rest, 12 months</th><th>Flagged a month</th></tr></thead><tbody>' +
      keys.map(function (k) { var x = v[k] || {}; return '<tr><th class="ap-n"><b>' + esc(x.name || k) + '</b></th><td class="ap-l">' + esc(x.what || '') + '</td><td>' + (x.months || '—') + '</td><td>' + pl(x.flagged_did_worse, 0) + '</td><td' + cs(x.avg_flagged_minus_rest_12m, 0.2) + '>' + pc(x.avg_flagged_minus_rest_12m) + '</td><td>' + fx(x.avg_flagged_per_month, 0) + '</td></tr>'; }).join('') + '</tbody></table>';
  }
  function drawCoverage(cov) {
    var svg = $('ap-cov'); if (!svg) return;
    var mem = cov.members_by_year || {}, have = cov.with_prices_by_year || {}, ys = Object.keys(mem).sort();
    var W = 1000, H = 200, L = 40, B = 22, T = 10, hi = Math.max.apply(null, ys.map(function (y) { return mem[y] || 0; }).concat([1]));
    var bw = (W - L - 10) / Math.max(ys.length, 1), h = '';
    ys.forEach(function (y, i) {
      var x = L + i * bw, hm = (H - T - B) * (mem[y] || 0) / hi, hh = (H - T - B) * (have[y] || 0) / hi;
      h += '<rect x="' + (x + 2).toFixed(1) + '" y="' + (H - B - hm).toFixed(1) + '" width="' + (bw - 4).toFixed(1) + '" height="' + hm.toFixed(1) + '" fill="#2a2f3a"/>';
      h += '<rect data-y="' + y + '" x="' + (x + 2).toFixed(1) + '" y="' + (H - B - hh).toFixed(1) + '" width="' + (bw - 4).toFixed(1) + '" height="' + hh.toFixed(1) + '" fill="#ffb000"/>';
      if (i % 3 === 0) h += '<text x="' + x.toFixed(1) + '" y="' + (H - 6) + '">' + y + '</text>';
    });
    svg.innerHTML = h;
    svg.querySelectorAll('rect[data-y]').forEach(function (r) { r.onmousemove = function (ev) { var y = r.getAttribute('data-y'); showTip(ev, '<b>' + y + '</b><br>' + (have[y] || 0) + ' of ' + (mem[y] || 0) + ' members with prices'); }; r.onmouseleave = hideTip; });
    $('ap-cov-note').textContent = (cov.note || '') + ' Gold = members with prices, grey = members that year.';
  }

  /* ------------------------------------------------------------------ assets */
  function drawAssets() {
    var a = D.assets || {}, m = a.method;
    var mname = { state: 'regime and trend estimate', mom: '12-month momentum over cash', trend: 'trend rule' };
    $('ap-asset-recs').innerHTML = recCard('Picks, whole record (' + (mname[m] || m || '') + ')', (a.record || {})[m]) + recCard('Picks, 2011 onward', (a.late || {})[m]) + recCard('Equal basket of every asset', a.basket);
    legend($('ap-asset-leg'), [['Cross-asset picks', '#ffb000'], ['Equal basket of every asset', '#8b93a3']]);
    var c = a.curve || [], b = a.basket_curve || [];
    lineChart($('ap-asset-curve'), [{ name: 'Picks', color: '#ffb000', pts: c, w: 2.2 }, { name: 'Basket', color: '#8b93a3', pts: b, w: 1.6 }]);
    var rows = a.board || [], classes = {};
    rows.forEach(function (x) { classes[x['class']] = 1; });
    chips($('ap-asset-f'), [['all', 'All']].concat(Object.keys(classes).sort().map(function (k) { return [k, k]; })), S.aclass, function (k) { S.aclass = k; drawAssets(); });
    var show = rows.filter(function (x) { return S.aclass === 'all' || x['class'] === S.aclass || x.sym === 'SPY'; });
    $('ap-assets').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Asset</th><th class="ap-l">Class</th><th>Expected 12 months over cash</th><th>Volatility</th><th>Return for the risk</th><th>Times it worked</th><th>Bad case</th><th>Trend</th><th>Held now</th><th>Months picked</th><th>Picked: months up</th><th>Picked: avg month</th><th>Picked: worst month</th><th>Trend rule: yearly</th><th>Hold: yearly</th><th>Trend rule: deepest fall</th><th>Hold: deepest fall</th></tr></thead><tbody>' +
      show.map(function (x) {
        var tr = x.trend_rule || {}, ho = x.hold || {};
        return '<tr data-s="' + esc(x.sym) + '"' + (x.sym === 'SPY' ? ' class="bench"' : '') + '><th class="ap-n"><b>' + esc(x.sym) + '</b><span>' + esc(x.name || '') + (x.basis && x.basis !== 'total return' ? ' · ' + esc(x.basis) : '') + '</span></th><td class="ap-l">' + esc(x['class']) + '</td>' +
          '<td' + cs(x.exp_12m, 0.2) + '>' + pc(x.exp_12m) + '</td><td>' + pl(x.vol, 0) + '</td><td' + cs(x.score, 1) + '>' + fx(x.score) + '</td><td>' + pl(x.win, 0) + '</td><td' + cs(x.p10, 0.4) + '>' + pc(x.p10, 0) + '</td>' +
          '<td style="color:' + (x.trend_up ? 'var(--up)' : 'var(--dn)') + '">' + (x.trend_up ? 'up' : 'down') + '</td><td style="color:' + (x.held_now ? 'var(--up)' : 'var(--tx3)') + '">' + (x.held_now ? 'yes' : 'no') + '</td><td>' + (x.picked_months || 0) + '</td><td>' + pl(x.picked_hit, 0) + '</td><td' + cs(x.picked_avg, 0.03) + '>' + pc(x.picked_avg) + '</td><td' + cs(x.picked_worst, 0.2) + '>' + pc(x.picked_worst) + '</td>' +
          '<td' + cs(tr.cagr, 0.2) + '>' + pc(tr.cagr) + '</td><td' + cs(ho.cagr, 0.2) + '>' + pc(ho.cagr) + '</td><td' + cs(tr.max_drawdown, 0.6) + '>' + pc(tr.max_drawdown, 0) + '</td><td' + cs(ho.max_drawdown, 0.6) + '>' + pc(ho.max_drawdown, 0) + '</td></tr>';
      }).join('') + '</tbody></table>';
    rowClicks($('ap-assets'));
    $('ap-assets-note').textContent = 'The cross-asset method (' + (mname[m] || m || '—') + ') was chosen on 1996-2010 only; 2011 onward is a clean test. The list is ordered by that method today and Held now marks the ' + 5 + ' it would hold. Picked columns are the months the method held that asset and what it earned in them. Trend rule holds the asset only while its 10-month trend is up, cash otherwise.' + ((a.notes || []).length ? ' ' + a.notes.join(' ') : '');
    $('ap-asset-years').innerHTML = yearsTable(a.years, 'Picks', 'Basket');
  }

  /* ------------------------------------------------------------------ regime */
  function drawRegime() {
    var r = D.regime || {}, det = r.detail || {};
    $('ap-regime-now').innerHTML = '<p class="sub">Now: <b style="color:' + (REG_COL[r.now] || 'var(--tx)') + '">' + esc(r.now || '—') + '</b>, ' + esc(r.meaning || '') +
      (det.cfnai_3m != null ? '. Chicago Fed activity index (3-month average) ' + fx(det.cfnai_3m) + ' for ' + esc(det.growth_month || '') + ', from ' + fx(det.cfnai_3m_before) + ' three months earlier; consumer prices up ' + pl(det.cpi_yoy) + ' on a year for ' + esc(det.inflation_month || '') + ', from ' + pl(det.cpi_yoy_before) + '.' : '') +
      (r.basis ? ' <span class="mut">Activity values: ' + esc(r.basis) + '.</span>' : '') + '</p>';
    var hist = r.history || [];
    $('ap-regime-strip').innerHTML = hist.map(function (h) { return '<i data-d="' + esc(h[0]) + '" data-r="' + esc(h[1]) + '" style="background:' + (REG_COL[h[1]] || '#333') + '"></i>'; }).join('');
    $('ap-regime-strip').querySelectorAll('i').forEach(function (i) { i.onmousemove = function (ev) { showTip(ev, '<b>' + i.getAttribute('data-d').slice(0, 7) + '</b><br>' + esc(i.getAttribute('data-r'))); }; i.onmouseleave = hideTip; });
    $('ap-regime-keys').innerHTML = REG_ORDER.map(function (k) { return '<span><i style="background:' + REG_COL[k] + '"></i>' + esc(k) + ' <span class="mut">' + esc((r.notes || {})[k] || '') + '</span></span>'; }).join('') + (hist.length ? '<span class="mut">' + esc(hist[0][0].slice(0, 4)) + ' to ' + esc(hist[hist.length - 1][0].slice(0, 7)) + '</span>' : '');
    var as = r.assets || {}, syms = Object.keys(as), nameOf = {};
    ((D.assets || {}).board || []).forEach(function (x) { nameOf[x.sym] = x.name; });
    syms.sort(function (a, b) { return a === 'SPY' ? -1 : b === 'SPY' ? 1 : (((as[b][r.now] || {}).avg_m || 0) - ((as[a][r.now] || {}).avg_m || 0)); });
    $('ap-regime-table').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Asset</th>' + REG_ORDER.map(function (k) { return '<th style="color:' + REG_COL[k] + '">' + k + (k === r.now ? ' (now)' : '') + '</th>'; }).join('') + '</tr></thead><tbody>' +
      syms.map(function (s) {
        return '<tr data-s="' + esc(s) + '"' + (s === 'SPY' ? ' class="bench"' : '') + '><th class="ap-n"><b>' + esc(s) + '</b><span>' + esc(nameOf[s] || '') + '</span></th>' + REG_ORDER.map(function (k) { var c = as[s][k] || {}; return '<td' + cs(c.avg_m, 0.02) + ' title="' + (c.n || 0) + ' months, up in ' + pl(c.up, 0) + '">' + pc(c.avg_m, 2) + '</td>'; }).join('') + '</tr>';
      }).join('') + '</tbody></table>';
    rowClicks($('ap-regime-table'));
    var rot = D.rotation || {};
    $('ap-rot-recs').innerHTML = recCard('Sector rotation by regime', rot.record) + recCard('All sectors, equal weight', rot.basket);
    $('ap-rot-now').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Sector held in ' + esc(r.now || 'this regime') + '</th><th>Average month in this regime</th><th>Months seen</th></tr></thead><tbody>' +
      (rot.picks_now || []).map(function (x) { return '<tr data-s="' + esc(x.sym) + '"><th class="ap-n"><b>' + esc(x.sym) + '</b><span>' + esc(x.name || '') + '</span></th><td' + cs(x.avg_m, 0.02) + '>' + pc(x.avg_m, 2) + '</td><td>' + esc(x.months) + '</td></tr>'; }).join('') + '</tbody></table>';
    rowClicks($('ap-rot-now'));
    $('ap-rot-years').innerHTML = yearsTable(rot.years, 'Rotation', 'All sectors');
  }

  /* ------------------------------------------------------------------ funds */
  function drawFunds() {
    var f = D.funds || {}, rec = f.record || {};
    $('ap-fund-recs').innerHTML = recCard('Top-scored funds', rec.all) + recCard('All scored funds', rec.basket);
    var rows = f.rows || [], classes = {};
    rows.forEach(function (x) { if (x['class']) classes[x['class']] = 1; });
    chips($('ap-fund-f'), [['all', 'All']].concat(Object.keys(classes).sort().map(function (k) { return [k, k]; })), S.fclass, function (k) { S.fclass = k; drawFunds(); });
    var show = rows.filter(function (x) { return S.fclass === 'all' || x['class'] === S.fclass || x.sym === 'SPY'; });
    $('ap-funds').innerHTML = '<table class="ap-t"><thead><tr><th class="ap-n">Fund</th><th class="ap-l">Category</th><th>Score</th><th>Expected 12 months</th><th>Volatility</th><th>Times it worked</th><th>Fee</th><th>Assets</th><th>Flow 20 days</th><th>Flow 60 days</th><th>3-year yearly</th><th>3-year Sharpe</th><th>3-year deepest fall</th><th>1 year</th><th>Overlap with S&amp;P 500</th><th class="ap-l">Cheapest like it</th><th>Gap vs that fund a year</th><th>Holdings</th></tr></thead><tbody>' +
      show.map(function (x) {
        return '<tr data-s="' + esc(x.sym) + '"' + (x.sym === 'SPY' ? ' class="bench"' : '') + '><th class="ap-n"><b>' + esc(x.sym) + '</b><span>' + esc(x.name || '') + '</span></th><td class="ap-l">' + esc([x.cat, x.focus].filter(Boolean).join(' · ')) + '</td>' +
          '<td' + cs(x.score, 1) + '>' + fx(x.score) + '</td><td' + cs(x.exp_12m, 0.3) + '>' + pc(x.exp_12m) + '</td><td>' + pl(x.vol, 0) + '</td><td>' + pl(x.win, 0) + '</td><td>' + (num(x.fee) ? x.fee.toFixed(2) + '%' : '—') + '</td><td>' + money(x.aum) + '</td>' +
          '<td' + cs(x.flow_20d, Math.max(1e8, (x.aum || 0) * 0.02)) + '>' + money(x.flow_20d) + '</td><td' + cs(x.flow_60d, Math.max(1e8, (x.aum || 0) * 0.05)) + '>' + money(x.flow_60d) + '</td>' +
          '<td' + cs(x.ret3y, 0.2) + '>' + pc(x.ret3y) + '</td><td>' + fx(x.sharpe3y) + '</td><td' + cs(x.mdd3y, 0.5) + '>' + pc(x.mdd3y, 0) + '</td><td' + cs(x.ret1y, 0.3) + '>' + pc(x.ret1y) + '</td>' +
          '<td>' + pl(x.sp500_overlap, 0) + '</td><td class="ap-l">' + esc(x.leader && x.leader !== x.sym ? x.leader : '') + '</td><td>' + pc(x.tracking_vs_leader, 2) + '</td><td>' + (x.n_hold || '—') + '</td></tr>';
      }).join('') + '</tbody></table>';
    rowClicks($('ap-funds'));
    $('ap-funds-note').textContent = (rec.note || '') + ' Overlap = share of the fund (by weight) in today\'s S&P 500 members. Cheapest like it = the largest low-fee fund in the same category; the gap is how far behind it this fund ran a year.';
    $('ap-fund-years').innerHTML = yearsTable(rec.years, 'Top funds', 'All funds');
  }

  /* ------------------------------------------------------------------ method */
  function drawMethod() {
    var h = '<ul>' + (D.honesty || []).map(function (t) { return '<li>' + esc(t) + '</li>'; }).join('') + '</ul>';
    h += '<p class="ap-note">Sources: ' + (D.source || []).map(function (s) { return '<a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a> (' + esc(s.note || '') + ')'; }).join('; ') + '. Engine ' + esc(D.engine) + ' ' + esc(D.version) + ', data to ' + esc(D.as_of || '') + '.</p>';
    $('ap-method').innerHTML = h;
  }

  function draw() {
    var parts = [drawRead, drawIdeas, drawStocks, drawAssets, drawRegime, drawFunds, drawMethod];
    parts.forEach(function (fn) { try { fn(); } catch (e) { if (window.console) console.error('asset-picker', fn.name, e); } });
  }

  function start() {
    gj('data/asset-picker.json').then(function (d) {
      if (!d || !d.stocks) { $('ap-status').textContent = 'The picker has not published yet. It runs every day after the US close.'; return; }
      D = d;
      $('ap-status').textContent = 'Data to ' + (d.as_of || '?') + ' · month end ' + (d.month_end || '?') + ' · built ' + (d.generated_at || '').replace('T', ' ').slice(0, 16) + ' UTC';
      draw();
      window.jhAssetPicker = { doc: D, state: S, redraw: draw };
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
