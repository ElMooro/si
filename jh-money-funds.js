/* jh-money-funds.js 1.0.0 (jh-reskin-skip: green is money in, red is money out) — money in and out of US money market funds, first thing on inflows-outflows.html.
   Khalid, 2026-12-30: "In this engine you should also add inflows and outflows in and out of the money market fund". An add-on: the page's own cards stay below as they were.
   Reads data/money-fund-flows.json and data/money-fund-flows/history.json (engine justhodl-money-fund-flows, daily). The S&P 500 is first in the table and above the chart.
   A bar is money put in less money taken out where the filings say so; where only the funds' size is published it is a change in assets, and the page says which. */
(function (root) {
  'use strict';
  var UP = '#39ff14', DN = '#ff1744', BLUE = '#4da3ff', SPX = '#e8ebf1', GOLD = '#ffd23f', MUT = '#8b93a3', BG = '#0f1218', LINE = '#232833';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var FULL = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  var KINDS = [['all', 'All funds'], ['government', 'Government'], ['prime', 'Prime'], ['tax_exempt', 'Tax-exempt'], ['retail', 'Retail'], ['institutional', 'Institutional']];
  var STEPS = [['w', 'Week'], ['m', 'Month'], ['q', 'Quarter'], ['y', 'Year']], VIEWS = [['flow', 'In and out'], ['assets', 'Total assets'], ['yoy', 'Change on a year']];
  var RANGES = [['1', '1Y'], ['5', '5Y'], ['10', '10Y'], ['1996', 'Since 1996'], ['all', 'All']];

  /* ---------- plain helpers (tested in node) ---------- */
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function usd(v) { if (!ok(v)) return '–'; var a = Math.abs(v); return '$' + (a >= 999.5 ? (a / 1000).toFixed(2) + 'T' : a >= 99.95 ? a.toFixed(0) + 'B' : a.toFixed(1) + 'B'); }
  /* the newest week as the release prints it, to the hundredth of a billion */
  function usd2(v) { return ok(v) && Math.abs(v) < 99.995 ? '$' + Math.abs(v).toFixed(2) + 'B' : usd(v); }
  function sg2(v) { return !ok(v) ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + usd2(v); }
  function sg(v) { return !ok(v) ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + usd(v); }
  function pct(v, n) { return !ok(v) ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(n == null ? 1 : n) + '%'; }
  function cls(v) { return !ok(v) || v === 0 ? 'z' : v > 0 ? 'u' : 'd'; }
  function day(d) { return MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4); }
  function sday(d) { return MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)); }
  function mon(m) { return MON[+m.slice(5, 7) - 1] + ' ' + m.slice(0, 4); }
  function step(m, k) { var y = +m.slice(0, 4), q = +m.slice(5, 7) - 1 + k; return (y + Math.floor(q / 12)) + '-' + ('0' + ((q % 12 + 12) % 12 + 1)).slice(-2); }
  function endOf(m) { return m + '-' + new Date(Date.UTC(+m.slice(0, 4), +m.slice(5, 7), 0)).getUTCDate(); }
  /* one point per bar: {t: its last day, name, v, what: flow | assets, s: S&P 500, part: still running, a: assets, n: new money, i: interest} */
  function points(H, D, by, kind) {
    var c = {}, k = kind || 'all', out = [];
    H.cols[by].forEach(function (x, i) { c[x] = i; });
    if (by === 'w') H.w.forEach(function (r) { out.push({ t: r[0], name: 'Week to ' + day(r[0]), v: r[c[k]], what: k === 'retail' || k === 'institutional' ? 'assets' : r[c.measure], s: r[c.spx], a: k === 'all' ? r[c.assets] : null }); });
    if (by === 'm') H.m.forEach(function (r) { out.push({ t: endOf(r[0]), name: mon(r[0]), v: r[c[k]], what: k === 'retail' || k === 'institutional' ? 'assets' : r[c.measure], s: r[c.spx], a: r[c['a_' + k]] }); });
    if (by === 'q' || by === 'y') {
      var M = {}, sp = {}; points(H, D, 'm', k).forEach(function (p) { M[p.t.slice(0, 7)] = p; if (ok(p.s)) sp[p.t.slice(0, 7)] = p.s; });
      var rows = by === 'q' ? H.q.map(function (r) { var m = r[0].slice(0, 5) + ('0' + 3 * +r[0].slice(6)).slice(-2); return { m: m, n: 3, name: r[0].slice(5) + ' ' + r[0].slice(0, 4), v: r[1], part: !r[c.whole], a: r[c.assets] }; })
        : H.y.map(function (r) { return { m: r[0] + '-12', n: 12, name: r[0], v: r[1], part: r[c.months] < 12, a: r[c.assets], nw: r[c.new], i: r[c.interest], upto: r[c.new_months] }; });
      rows.forEach(function (r) {
        var v = r.v, a = r.a, what = 'flow', have = [], j;
        for (j = 0; j < r.n; j++) if (M[step(r.m, -j)]) have.push(M[step(r.m, -j)]);
        if (k !== 'all') {
          var vs = have.filter(function (p) { return ok(p.v); });
          v = vs.length && (vs.length === r.n || r.part) ? vs.reduce(function (z, p) { return z + p.v; }, 0) : null;
          a = have.length ? have[0].a : null; what = vs.length ? vs[0].what : 'assets';
        }
        var last = have.length ? have[0].t.slice(0, 7) : r.m;
        out.push({ t: endOf(r.m), name: r.name + (r.part ? ' so far' : ''), v: v, what: what, s: sp[last], part: r.part, a: a, n: k === 'all' ? r.nw : null, i: k === 'all' ? r.i : null, upto: r.upto });
      });
    }
    return out;
  }
  /* what the funds hold, and its change on a year in %: by month, the only step with every kind */
  function levels(H, kind) {
    var c = {}, at = {}, key = 'a_' + (kind || 'all'); H.cols.m.forEach(function (x, i) { c[x] = i; });
    H.m.forEach(function (r) { at[r[0]] = r; });
    return H.m.map(function (r) {
      var b = at[step(r[0], -12)], v = r[c[key]];
      /* the two counts do not hold the same funds, so no year's change is taken across the join (December 2010) */
      var same = b && ((r[c.measure] === b[c.measure] && r[0] !== '2010-12') || kind === 'retail' || kind === 'institutional') && !(r[c.measure] === 'flow' && b[0] < '2010-12' && kind !== 'retail' && kind !== 'institutional');
      return { t: endOf(r[0]), name: mon(r[0]), a: v, y: same && ok(v) && ok(b[c[key]]) && b[c[key]] > 0 ? 100 * (v / b[c[key]] - 1) : null, s: r[c.spx], sy: b && ok(b[c.spx]) && ok(r[c.spx]) ? 100 * (r[c.spx] / b[c.spx] - 1) : null };
    });
  }
  function cut(p, range) {
    if (range === 'all' || !p.length) return p;
    var from = range === '1996' ? '1996-01-01' : (+p[p.length - 1].t.slice(0, 4) - +range) + p[p.length - 1].t.slice(4);
    return p.filter(function (x) { return x.t >= from; });
  }
  function headline(D) {
    var by = {}; D.board.rows.forEach(function (r) { by[r.id] = r; });
    var a = by.all.w1, r = by.retail && by.retail.w1, i = by.institutional && by.institutional.w1, t = '';
    if (ok(r) && ok(i)) {
      if (r > 0 && i > 0) t = 'Both sides added: retail investors ' + usd2(r) + ', institutions ' + usd2(i) + '.';
      else if (r < 0 && i < 0) t = 'Both sides took money out: retail investors ' + usd2(r) + ', institutions ' + usd2(i) + '.';
      else t = (r > 0 ? 'Retail investors put in ' + usd2(r) + ', institutions took out ' + usd2(i) : 'Institutions put in ' + usd2(i) + ', retail investors took out ' + usd2(r)) + '.';
    }
    return { dir: a > 0 ? 'Money is coming in' : a < 0 ? 'Money is going out' : 'No change', v: a, who: t };
  }
  function verdict(T) {
    if (!T || !T.spans || !T.spans.length) return null;
    var y = T.spans[T.spans.length - 1], p = y.periods;
    if (p.length < 2) return null;
    var g = function (q, i) { return q.groups[i]; };
    return T.holds ? 'Money going into these funds has said something about stocks in both halves of history.'
      : 'Not a signal for stocks. After a year of heavy inflows the S&P 500 did ' + pct(g(p[0], 2).after) + ' on average over the next year in ' + p[0].label + ', and ' + pct(g(p[1], 2).after) + ' from ' + p[1].label + '. A rule that flips is no rule.';
  }

  /* ---------- drawing ---------- */
  var CSS = '#jh-mmf{margin:14px 16px 18px;padding:16px 18px;border:1px solid ' + LINE + ';border-radius:12px;background:' + BG + ';color:#e8ebf1;font:14px/1.5 Inter,system-ui,sans-serif;text-align:left;scroll-margin-top:70px;box-sizing:border-box}#jh-mmf *{box-sizing:border-box}' +
    '#jh-mmf .mf-top{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:6px 16px}#jh-mmf h2{margin:0;font-size:17px;font-weight:700;color:#fff}#jh-mmf .mf-etf{display:inline-block;padding:7px 12px;border:1px solid ' + BLUE + ';border-radius:8px;color:' + BLUE + ';text-decoration:none;font-weight:600;font-size:13px}#jh-mmf .mf-etf:hover{background:rgba(77,163,255,.14)}' +
    '#jh-mmf .mf-big{display:flex;flex-wrap:wrap;align-items:baseline;gap:2px 14px;margin:8px 0 2px}#jh-mmf .mf-big b{font-size:34px;line-height:1.15;font-weight:800;letter-spacing:-.5px}#jh-mmf .mf-big span{font-size:16px;color:#e8ebf1}#jh-mmf .mf-sub{color:#b6bdc9;margin:0 0 10px}#jh-mmf .u{color:' + UP + '}#jh-mmf .d{color:' + DN + '}#jh-mmf .z{color:' + MUT + '}#jh-mmf .m{color:' + MUT + '}' +
    '#jh-mmf .mf-tiles{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:8px;margin:10px 0}#jh-mmf .mf-tile{border:1px solid ' + LINE + ';border-radius:10px;padding:9px 11px;background:#0a0c11;min-width:0}#jh-mmf .mf-tile i{display:block;font-style:normal;font-size:12px;color:#b6bdc9}#jh-mmf .mf-tile b{display:block;font-size:20px;line-height:1.35}#jh-mmf .mf-tile small{font-size:11.5px;color:' + MUT + '}' +
    '#jh-mmf .mf-new{padding:9px 12px;border-left:3px solid ' + GOLD + ';background:rgba(255,210,63,.07);border-radius:0 8px 8px 0;margin:10px 0}#jh-mmf .mf-bar{display:flex;flex-wrap:wrap;gap:6px 14px;margin:14px 0 6px}#jh-mmf .mf-set{display:flex;flex-wrap:wrap;gap:4px}#jh-mmf button{font:600 12.5px Inter,system-ui,sans-serif;padding:7px 11px;border:1px solid ' + LINE + ';border-radius:8px;background:#0a0c11;color:#b6bdc9;cursor:pointer;min-height:32px;margin:0}#jh-mmf button.on{background:' + BLUE + ';border-color:' + BLUE + ';color:#000}#jh-mmf button:disabled{opacity:.35;cursor:default}' +
    '#jh-mmf svg{display:block;width:100%;height:380px;background:#0a0c11;border:1px solid ' + LINE + ';border-radius:10px;touch-action:pan-y}#jh-mmf svg text{font:11px Inter,system-ui,sans-serif;fill:' + MUT + '}#jh-mmf .mf-note{font-size:12.5px;color:#a7aebb;margin:6px 2px 0}' +
    '#jh-mmf .mf-scroll{overflow-x:auto;-webkit-overflow-scrolling:touch;margin:14px 0 4px;border:1px solid ' + LINE + ';border-radius:10px}#jh-mmf table{border-collapse:collapse;width:100%;font-size:13px;margin:0}#jh-mmf th,#jh-mmf td{padding:7px 10px;text-align:right;white-space:nowrap;border-bottom:1px solid #191d26;background:none}#jh-mmf thead th{color:' + MUT + ';font-weight:600;font-size:12px;vertical-align:bottom}#jh-mmf tbody th,#jh-mmf thead th:first-child{text-align:left;position:sticky;left:0;background:' + BG + ';font-weight:600;color:#e8ebf1}#jh-mmf tr.sp th,#jh-mmf tr.sp td{background:#141925}#jh-mmf tbody tr:last-child th,#jh-mmf tbody tr:last-child td{border-bottom:0}' +
    '#jh-mmf details{border-top:1px solid ' + LINE + ';margin-top:10px;padding-top:9px}#jh-mmf summary{cursor:pointer;font-weight:600;color:#e8ebf1}#jh-mmf summary span{font-weight:400;color:#b6bdc9}#jh-mmf td.now{outline:1px solid ' + GOLD + ';outline-offset:-2px}#jh-mmf .mf-two{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:0 16px}#jh-mmf p{margin:8px 0}#jh-mmf .mf-src a{color:' + BLUE + '}' +
    '@media(max-width:900px){#jh-mmf .mf-tiles{grid-template-columns:repeat(3,minmax(0,1fr))}#jh-mmf .mf-two{grid-template-columns:minmax(0,1fr)}}@media(max-width:560px){#jh-mmf{padding:13px 12px;margin:10px 8px 16px}#jh-mmf .mf-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}#jh-mmf .mf-big b{font-size:29px}#jh-mmf .mf-big span{font-size:15px}#jh-mmf svg{height:330px}#jh-mmf th,#jh-mmf td{padding:7px 8px}#jh-mmf tbody th{white-space:normal;min-width:92px}}';

  function monthName(m) { return FULL[+m.slice(5, 7) - 1]; }
  function top(D) {
    var b = D.board, by = {}; b.rows.forEach(function (r) { by[r.id] = r; });
    var h = headline(D), a = by.all, s = by.spx || {}, m = b.month, q = step(m, -2), n = D.new_money && D.new_money.all, nm = D.new_money && D.new_money.m, yr = (D.yearly || []).slice(-1)[0];
    var tile = function (name, v, sp, f) { return '<div class="mf-tile"><i>' + name + '</i><b class="' + cls(v) + '">' + (f || sg)(v) + '</b><small>S&amp;P 500 ' + pct(sp) + '</small></div>'; };
    return '<div class="mf-top"><h2>Money market funds: money in and out</h2><a class="mf-etf" href="/institutional-money.html?tab=flows">ETF inflows and outflows →</a></div>' +
      '<div class="mf-big"><b class="' + cls(h.v) + '">' + sg2(h.v) + '</b><span>' + h.dir + ', in the week to ' + day(b.week) + '</span></div><p class="mf-sub">' + h.who + ' The funds hold ' + usd(a.level) + '.</p>' +
      '<div class="mf-tiles">' + tile('1 week, to ' + sday(b.week), a.w1, s.w1, sg2) + tile('4 weeks', a.w4, s.w4) + tile('13 weeks', a.w13, s.w13) + tile(monthName(m), a.m1, s.m1) + tile(MON[+q.slice(5, 7) - 1] + ' to ' + mon(m), a.m3, s.m3) + tile('12 months to ' + mon(m), a.m12, s.m12) + '</div>' +
      (n ? '<div class="mf-new"><b>New money only, without interest:</b> <b class="' + cls(n.ytd) + '">' + sg(n.ytd) + '</b> from January to ' + monthName(nm) + ' ' + nm.slice(0, 4) + (ok(n.ytd_before) ? ', against <b class="' + cls(n.ytd_before) + '">' + sg(n.ytd_before) + '</b> in the same months of ' + (+nm.slice(0, 4) - 1) : '') + '. ' + (ok(n.ytd) && yr && yr[0] === nm.slice(0, 4) && yr[1] > 0 && n.ytd < yr[1] / 3 ? 'So the growth of ' + yr[0] + ' is mostly interest that holders left in the funds.' : '') + '</div>' : '');
  }
  function board(D) {
    var b = D.board, m = b.month, c = function (r, k) { var v = r[k]; return '<td class="' + cls(v) + '">' + (r.unit === '%' ? pct(v) : sg(v)) + '</td>'; };
    return '<div class="mf-scroll"><table data-jh-no-modes="1"><thead><tr><th></th><th>1 week<br>to ' + sday(b.week) + '</th><th>4 weeks</th><th>13 weeks</th><th>' + mon(m) + '</th><th>3 months<br>to ' + mon(m) + '</th><th>12 months<br>to ' + mon(m) + '</th><th>Now</th><th>Change<br>on a year</th></tr></thead><tbody>' +
      b.rows.map(function (r) { return '<tr' + (r.id === 'spx' ? ' class="sp"' : '') + '><th>' + esc(r.name) + '</th>' + ['w1', 'w4', 'w13', 'm1', 'm3', 'm12'].map(function (k) { return c(r, k); }).join('') + '<td>' + (r.id === 'spx' ? r.level.toLocaleString('en-US', { maximumFractionDigits: 0 }) : usd(r.level)) + '</td><td class="' + cls(r.year) + '">' + pct(r.year) + '</td></tr>'; }).join('') + '</tbody></table></div>' +
      '<p class="mf-note">Weeks: change in what the funds hold, mostly flows, some interest (Investment Company Institute). Months: money put in less money taken out, from every fund’s filing with the SEC; interest left in the fund counts as put in. Retail months are the Federal Reserve’s change in assets. A dash means no free official figure: institutions by month ended in 2021.</p>';
  }
  function study(D) {
    var T = D.test, v = verdict(T), h = '';
    if (v) {
      h += '<details id="jh-mmf-test"><summary>What it meant for stocks <span>' + esc(v) + '</span></summary><div class="mf-two">' + T.spans.map(function (o) {
        return '<div><p>Money in over ' + (o.n === 12 ? 'a year' : 'three months') + ', as a share of assets. Now ' + pct(o.now) + '.</p><div class="mf-scroll"><table data-jh-no-modes="1"><thead><tr><th></th><th>Least in</th><th>Middle</th><th>Most in</th></tr></thead><tbody>' + o.periods.map(function (p) {
          return '<tr><th>' + esc(p.label) + '<br><span class="m">S&amp;P 500, next 12 months</span></th>' + p.groups.map(function (g, i) { return '<td class="' + cls(g.after) + (p.today === i ? ' now' : '') + '">' + pct(g.after) + '</td>'; }).join('') + '</tr><tr><th><span class="m">fell 10% within the year</span></th>' + p.groups.map(function (g, i) { return '<td' + (p.today === i ? ' class="now"' : '') + '>' + g.fall + '%</td>'; }).join('') + '</tr>';
        }).join('') + '</tbody></table></div></div>'; }).join('') + '</div><p class="mf-note">Each period is cut in three equal groups; the framed one is where today falls. The reading is used a month late, when the filings are out. S&amp;P 500 without dividends. Falls of 10% came a little more often after heavy inflows before 2011; since then the link is no better than luck.</p></details>';
    }
    if (D.spikes) {
      var t = function (name, rows) { return '<div><p>' + name + '</p><div class="mf-scroll"><table data-jh-no-modes="1"><thead><tr><th>Month</th><th>In or out</th><th>Of assets</th><th>S&amp;P 500<br>that month</th><th>Next<br>12 months</th></tr></thead><tbody>' + rows.map(function (r) { return '<tr><th>' + mon(r.m) + (r.measure === 'assets' ? ' *' : '') + '</th><td class="' + cls(r.flow) + '">' + sg(r.flow) + '</td><td class="' + cls(r.pct) + '">' + pct(r.pct) + '</td><td class="' + cls(r.spx) + '">' + pct(r.spx) + '</td><td class="' + cls(r.after) + '">' + pct(r.after) + '</td></tr>'; }).join('') + '</tbody></table></div></div>'; };
      h += '<details><summary>The biggest months since 1996 <span>Most in: ' + D.spikes.in.slice(0, 3).map(function (r) { return mon(r.m); }).join(', ') + '. Most out: ' + D.spikes.out.slice(0, 3).map(function (r) { return mon(r.m); }).join(', ') + '.</span></summary><div class="mf-two">' + t('Most money in', D.spikes.in) + t('Most money out', D.spikes.out) + '</div><p class="mf-note">* Before December 2010 only the change in assets is published by month.</p></details>';
    }
    var f = D.filed || {}, k = f.check;
    h += '<details class="mf-src"><summary>Where the numbers come from</summary><p>' + (D.sources || []).map(function (s) { return '<a href="' + esc(s.url) + '" target="_blank" rel="noopener">' + esc(s.name) + '</a>: ' + esc(s.what) + '.'; }).join('<br>') + '</p><p class="m">' + mon(f.month) + ' adds up ' + f.funds + ' funds. ' + f.silent + ' funds report no flows (' + f.est + '% of assets); their change in assets is counted. ' + (k ? 'Over ' + k.quarters + ' quarters the sums differ from the Federal Reserve’s own count by $' + k.gap.toFixed(0) + 'B on average. ' : '') + 'The SEC publishes a month about five weeks after it ends; the weekly figure comes on Thursdays.</p></details>';
    return h;
  }

  function Panel(host, D, H) {
    var S = { by: 'm', view: 'flow', kind: 'all', range: host.clientWidth && host.clientWidth < 600 ? '10' : '1996' }, doc = host.ownerDocument;
    host.innerHTML = top(D) + '<div class="mf-bar"><div class="mf-set" data-set="view"></div><div class="mf-set" data-set="by"></div><div class="mf-set" data-set="kind"></div><div class="mf-set" data-set="range"></div></div><svg id="jh-mmf-chart" role="img" aria-label="Money in and out of money market funds, with the S&amp;P 500 above"></svg><p class="mf-note" id="jh-mmf-note"></p>' + board(D) + study(D);
    function sets() {
      var all = { view: VIEWS, by: STEPS, kind: KINDS, range: RANGES };
      Object.keys(all).forEach(function (k) {
        var el = host.querySelector('[data-set="' + k + '"]');
        el.style.display = k === 'by' && S.view !== 'flow' ? 'none' : '';
        el.innerHTML = all[k].map(function (x) { return '<button type="button" data-k="' + x[0] + '"' + (S[k] === x[0] ? ' class="on" aria-pressed="true"' : ' aria-pressed="false"') + '>' + x[1] + '</button>'; }).join('');
      });
    }
    host.addEventListener('click', function (e) {
      var b = e.target && e.target.closest ? e.target.closest('.mf-set [data-k]') : null;
      if (b) { S[b.parentNode.getAttribute('data-set')] = b.getAttribute('data-k'); sets(); draw(); }
    });
    function draw() {
      var svg = doc.getElementById('jh-mmf-chart'), W = Math.max(280, svg.clientWidth || 1000), Hh = svg.clientHeight || 380, L = 6, R = 52, T = 18, B = 22, gap = 26, top1 = Math.round(Hh * .33), g = '';
      var flow = S.view === 'flow', P = flow ? points(H, D, S.by, S.kind) : levels(H, S.kind), val = function (p) { return flow ? p.v : S.view === 'assets' ? p.a : p.y; }, spv = function (p) { return S.view === 'yoy' ? p.sy : p.s; };
      P = cut(P, S.range); while (P.length && !ok(val(P[0]))) P.shift();
      svg.setAttribute('viewBox', '0 0 ' + W + ' ' + Hh);
      var note = doc.getElementById('jh-mmf-note');
      if (P.length < 2) { svg.innerHTML = '<text x="16" y="40">No official figures for this choice in this period.</text>'; note.textContent = ''; return; }
      var n = P.length, bw = (W - L - R) / n, X = function (i) { return L + bw * (i + .5); };
      var stack = flow && S.by === 'y' && S.kind === 'all' && P.some(function (p) { return ok(p.n) && ok(p.i); });
      var ext = function (f) { var a = 1e99, z = -1e99; P.forEach(function (p) { var v = f(p); if (ok(v)) { a = Math.min(a, v); z = Math.max(z, v); } }); return [a, z]; };
      var sp = ext(spv), v = ext(val), log = S.view !== 'yoy' && sp[0] > 0;
      if (stack) P.forEach(function (p) { if (ok(p.n)) { v[0] = Math.min(v[0], p.n, 0); v[1] = Math.max(v[1], Math.max(p.n, 0) + (p.i || 0)); } });
      if (flow || S.view === 'yoy') { v[0] = Math.min(0, v[0]); v[1] = Math.max(0, v[1]); } else v[0] = 0;
      var pad = (v[1] - v[0] || 1) * .05; v = [v[0] < 0 ? v[0] - pad : v[0], v[1] + pad];
      var tr = function (x) { return log ? Math.log(x) : x; }, y1 = function (x) { return T + (top1 - T) * (1 - (tr(x) - tr(sp[0])) / (tr(sp[1]) - tr(sp[0]) || 1)); }, t2 = top1 + gap, y2 = function (x) { return t2 + (Hh - B - t2) * (1 - (x - v[0]) / (v[1] - v[0])); };
      var txt = function (x, y, s, c, a) { return '<text x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '"' + (c ? ' style="fill:' + c + '"' : '') + (a ? ' text-anchor="' + a + '"' : '') + '>' + esc(s) + '</text>'; }, ln = function (a, b, c, d, s, w) { return '<line x1="' + a.toFixed(1) + '" y1="' + b.toFixed(1) + '" x2="' + c.toFixed(1) + '" y2="' + d.toFixed(1) + '" stroke="' + s + '"' + (w ? ' stroke-width="' + w + '"' : '') + '/>'; };
      /* years */
      var last = '', every = Math.max(1, Math.ceil((+P[n - 1].t.slice(0, 4) - +P[0].t.slice(0, 4) + 1) / (W / 58)));
      P.forEach(function (p, i) { var y = p.t.slice(0, 4); if (y !== last) { if (last && +y % every === 0) g += ln(X(i) - bw / 2, T, X(i) - bw / 2, Hh - B, '#171b24') + txt(X(i) - bw / 2 + 3, Hh - 7, y); last = y; } });
      /* right-hand scale */
      var span = v[1] - v[0], raw = span / 4, mag = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), st = [1, 2, 2.5, 5, 10].map(function (x) { return x * mag; }).filter(function (x) { return x >= raw; })[0] || raw;
      for (var u = Math.ceil(v[0] / st) * st; u <= v[1]; u += st) { u = Math.round(u * 1e6) / 1e6; g += ln(L, y2(u), W - R, y2(u), u === 0 ? '#4a5160' : '#171b24') + txt(W - R + 5, y2(u) + 4, S.view === 'yoy' ? u + '%' : (u < 0 ? '−' : '') + (u === 0 ? '0' : '$' + (Math.abs(u) >= 1000 ? Math.abs(u) / 1000 + 'T' : Math.abs(u) + 'B'))); }
      if (S.view === 'yoy' && sp[0] < 0) g += ln(L, y1(0), W - R, y1(0), '#4a5160');
      g += txt(L + 4, T - 5, S.view === 'yoy' ? 'S&P 500, change on a year' : 'S&P 500', SPX) + txt(L + 4, t2 - 7, (KINDS.filter(function (k) { return k[0] === S.kind; })[0][1]) + (S.kind === 'all' ? '' : ' funds') + (flow ? ': money in and out by ' + STEPS.filter(function (k) { return k[0] === S.by; })[0][1].toLowerCase() : S.view === 'assets' ? ': total assets' : ': assets, change on a year'), '#c9ced8');
      var path = function (f, y) { var d = '', pen = false; P.forEach(function (p, i) { var a = f(p); if (ok(a)) { d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + y(a).toFixed(1); pen = true; } else pen = false; }); return d; };
      g += '<path d="' + path(spv, y1) + '" fill="none" stroke="' + SPX + '" stroke-width="1.6" data-line="spx"/>';
      var ls = null; P.forEach(function (p) { if (ok(spv(p))) ls = spv(p); });
      if (ok(ls)) g += txt(W - R + 5, y1(ls) + 4, S.view === 'yoy' ? pct(ls, 0) : Math.round(ls).toLocaleString('en-US'), SPX);
      if (flow || S.view === 'yoy') {
        var w = Math.max(.7, Math.min(bw * .78, 34)), bar = function (i, a, b, c, o) { var y = Math.min(y2(a), y2(b)), h = Math.max(.6, Math.abs(y2(a) - y2(b))); return '<rect x="' + (X(i) - w / 2).toFixed(2) + '" y="' + y.toFixed(1) + '" width="' + w.toFixed(2) + '" height="' + h.toFixed(1) + '" fill="' + c + '"' + (o ? ' opacity="' + o + '"' : '') + '/>'; };
        P.forEach(function (p, i) {
          var a = val(p);
          if (stack && ok(p.n)) { g += bar(i, 0, p.n, p.n >= 0 ? UP : DN) + (ok(p.i) ? bar(i, Math.max(p.n, 0), Math.max(p.n, 0) + p.i, GOLD) : ''); return; }
          if (ok(a)) g += bar(i, 0, a, a >= 0 ? UP : DN, p.part ? .55 : flow && p.what === 'assets' ? .72 : 0);
        });
      } else g += '<path d="' + path(val, y2) + 'L' + X(n - 1).toFixed(1) + ' ' + y2(0).toFixed(1) + 'L' + X(0).toFixed(1) + ' ' + y2(0).toFixed(1) + 'Z" fill="rgba(77,163,255,.16)" stroke="none"/>' + '<path d="' + path(val, y2) + '" fill="none" stroke="' + BLUE + '" stroke-width="2" data-line="assets"/>';
      svg.innerHTML = g + '<g class="mf-h"></g><rect x="0" y="0" width="' + W + '" height="' + Hh + '" fill="transparent"/>';
      var words = [];
      if (flow) {
        var first = P.filter(function (p) { return p.what === 'flow' && ok(p.v); })[0], as = P.filter(function (p) { return p.what === 'assets' && ok(p.v); }), fl = !!first;
        if (stack) words.push('Green and red are new money, yellow is interest left in the funds (Investment Company Institute, since 1984). ' + (P[n - 1].part && P[n - 1].upto ? P[n - 1].t.slice(0, 4) + ' runs to ' + monthName(P[n - 1].t.slice(0, 5) + ('0' + P[n - 1].upto).slice(-2)) + ', new money only.' : ''));
        else if (as.length && fl) words.push('Bright bars are money in less money out, including interest left in the fund. Paler bars are a change in assets: ' + (as[0].t < first.t ? 'before ' + (S.by === 'w' ? day(first.t) : first.name) : '') + (as[as.length - 1].t > first.t ? (as[0].t < first.t ? ' and ' : '') + 'the newest weeks' : '') + '.');
        else words.push(fl ? 'Money in less money out, including interest left in the fund.' : 'Change in what the funds hold, flows and interest together: no free official count splits these two.');
        if (P[n - 1].part && !stack) words.push('The last bar is still running.');
      } else words.push(S.view === 'assets' ? 'What the funds hold at each month’s end. In December 2010 the count moves from the Federal Reserve’s to the filings, about $150B wider.' : 'How much more or less the funds hold than a year before, in %. Where it turns, the trend turns.');
      if (S.kind === 'institutional') words.push('Institutions by month end in January 2021.');
      if ((S.kind === 'government' || S.kind === 'prime' || S.kind === 'tax_exempt')) words.push('By kind of fund since ' + (S.by === 'w' && flow ? 'October 2016' : 'December 2010') + '.');
      if (P[0].t < '1990-01-01') words.push('The S&P 500 starts in 1990 here.');
      note.textContent = words.join(' ');
      var hov = svg.querySelector('.mf-h');
      svg.onpointermove = function (e) {
        var box = svg.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.floor(((e.clientX - box.left) * W / box.width - L) / bw))), p = P[i], r = [[p.name, '#fff']];
        if (ok(spv(p))) r.push(['S&P 500  ' + (S.view === 'yoy' ? pct(p.sy) : Math.round(p.s).toLocaleString('en-US')), SPX]);
        if (stack && ok(p.n)) { r.push(['New money  ' + sg(p.n), p.n >= 0 ? UP : DN]); if (ok(p.i)) r.push(['Interest left in  ' + sg(p.i), GOLD]); }
        else if (flow) r.push([ok(p.v) ? (p.what === 'assets' ? 'Change in assets  ' : p.v >= 0 ? 'Money in  ' : 'Money out  ') + sg(p.v) : 'Not published', !ok(p.v) ? MUT : p.v >= 0 ? UP : DN]);
        else r.push([ok(val(p)) ? (S.view === 'assets' ? 'Assets  ' + usd(p.a) : 'Assets on a year  ' + pct(p.y)) : 'Not published', S.view === 'assets' ? BLUE : cls(p.y) === 'd' ? DN : UP]);
        if (flow && ok(p.a)) r.push(['Assets  ' + usd(p.a), BLUE]);
        var w = Math.max.apply(null, r.map(function (x) { return x[0].length; })) * 6.4 + 18, x = X(i) + 12 + w > W - R ? Math.max(2, X(i) - 12 - w) : X(i) + 12;
        hov.innerHTML = ln(X(i), T, X(i), Hh - B, '#6b7385') + '<rect x="' + x + '" y="' + (T + 4) + '" width="' + w + '" height="' + (r.length * 16 + 10) + '" rx="6" fill="#161a23" stroke="#2f3644"/>' + r.map(function (q, j) { return txt(x + 9, T + 20 + j * 16, q[0], q[1]); }).join('');
      };
      svg.onpointerleave = function () { hov.innerHTML = ''; };
    }
    sets(); draw();
    return { draw: draw, state: S };
  }

  function get(u) { return root.fetch(u, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function mount(win) {
    var doc = win.document, main = doc.querySelector('main');
    if (!main || doc.getElementById('jh-mmf')) return null;
    if (!doc.getElementById('jh-mmf-style')) { var st = doc.createElement('style'); st.id = 'jh-mmf-style'; st.textContent = CSS; doc.head.appendChild(st); }
    var host = doc.createElement('section'); host.id = 'jh-mmf';
    ['data-jh-own-order', 'data-jh-chrome', 'data-jh-no-badge', 'data-jh-no-modes'].forEach(function (a) { host.setAttribute(a, '1'); });
    host.innerHTML = '<div class="mf-top"><h2>Money market funds: money in and out</h2><a class="mf-etf" href="/institutional-money.html?tab=flows">ETF inflows and outflows →</a></div><p class="m">Reading the newest figures…</p>';
    main.insertBefore(host, main.firstChild);
    /* other add-ons also ask for the first place; this one is what he asked to see first */
    if (win.MutationObserver) new win.MutationObserver(function () { if (host.parentNode === main && main.firstElementChild !== host) main.insertBefore(host, main.firstChild); }).observe(main, { childList: true });
    var view = null;
    Promise.all([get('/data/money-fund-flows.json'), get('/data/money-fund-flows/history.json')]).then(function (x) {
      view = Panel(host, x[0], x[1]); host.setAttribute('data-mf-ready', '1');
      if ((win.location.hash || '') === '#jh-mmf') host.scrollIntoView();
    }).catch(function (e) { host.querySelector('p').textContent = 'The money fund figures could not be read just now. The page’s own cards are below.'; host.setAttribute('data-mf-ready', 'error'); if (win.console) win.console.warn('money funds', e && e.message); });
    var t = null, w0 = win.innerWidth; win.addEventListener('resize', function () { clearTimeout(t); t = setTimeout(function () { if (view && win.innerWidth !== w0) { w0 = win.innerWidth; view.draw(); } }, 200); });
    return host;
  }
  var api = { mount: mount, Panel: Panel, points: points, levels: levels, cut: cut, headline: headline, verdict: verdict, top: top, board: board, study: study, usd: usd, sg: sg };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  root.JHMoneyFunds = api;
})(typeof window !== 'undefined' ? window : globalThis);
