/* jh-market-ai.js 1.2.0 - the top of ai.html: what the market AI expects, how it did on years it never saw, and what it learned.
   Reads data/market-ai.json (today) and data/market-ai/history.json (its odds since 2003), written once a day by
   scripts/market_ai/daily.py. A prediction with no proven edge is shown at its usual odds and says so.
   jh-reskin-skip: blue and orange mean higher and lower than usual here. */
(function () {
  'use strict';
  var BASE = '/', DOC = 'data/market-ai.json', HIST = 'data/market-ai/history.json';
  var S = { d: null, h: null, hz: '28', grp: 'S&P 500', wk: 'stocks', back: '3', pick: 'spx_swings_28' };
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var AREA = { market: 'S&P 500 direction', risk: 'Risk', liquidity: 'Liquidity', plumbing: 'Financial plumbing' };
  var LEARN = { assets: 'Order of the asset classes', stocks: 'Stock ranking', funds: 'ETF ranking' };
  var STAND = { firm: ['Proven edge', 'ok', 'Beat the usual odds on 2011 to today, even after counting everything that was tried'], weak: ['Small edge, may be luck', 'mid', 'Ahead of the usual odds since 2011, but not by enough to rule out luck'], none: ['No edge: usual odds', 'no', 'Nothing tested beats the usual odds, so the usual odds are shown'] };
  function $(i) { return document.getElementById(i); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + ', ' + d.slice(0, 4) : '–'; }
  function in100(p) { return ok(p) ? Math.round(p * 100) : '–'; }
  function pc(v, n) { return ok(v) ? (v < 0 ? '−' : '+') + Math.abs(v * 100).toFixed(n == null ? 1 : n) + '%' : '–'; }
  function iso(n) { return new Date(n * 864e5).toISOString().slice(0, 10); }
  function by(id) { return S.d.macro.filter(function (m) { return m.id === id; })[0]; }
  function chips(id, list, cur, cb) {
    $(id).innerHTML = list.map(function (x) { return '<button type="button" class="mai-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    $(id).onclick = function (e) { var t = e.target.closest('[data-k]'); if (t) cb(t.getAttribute('data-k')); };
  }
  function tip(html, e) {
    var t = $('mai-tip'); if (!html) { t.hidden = true; return; }
    t.innerHTML = html; t.hidden = false;
    var w = t.offsetWidth, h = t.offsetHeight, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > innerWidth - 6) x = Math.max(6, e.clientX - w - 14);
    if (y + h > innerHeight - 6) y = Math.max(6, e.clientY - h - 14);
    t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  function hover(el, f) { el.onpointermove = function (e) { tip(f(e), e); }; el.onpointerdown = el.onpointermove; el.onpointerleave = function () { tip(null); }; }
  function chip(st) { var s = STAND[st] || STAND.none; return '<span class="mai-st ' + s[1] + '" title="' + esc(s[2]) + '">' + s[0] + '</span>'; }

  var CSS = '#mai{--ln:#1f232c;--t2:#a6acb8;--t3:#8a91a0;--up:#338ced;--dn:#e76624;margin:0 0 34px;font-size:13px}#mai h1{font-size:23px;margin:4px 0 2px;letter-spacing:0}#mai h2{font-family:inherit;font-size:16px;letter-spacing:0;text-transform:none;color:var(--fg-1);margin:30px 0 4px}#mai h2 span{color:var(--t3);font-size:12px;font-weight:400;margin-left:6px}' +
    '#mai p{color:var(--t2);line-height:1.55;max-width:1040px;margin:0 0 8px}#mai p b{color:var(--fg-1)}#mai-state{font-family:var(--font-mono);font-size:11.5px;color:var(--t3)}#mai-say p{font-size:14.5px;color:var(--fg-1)}' +
    '.mai-grid{display:grid;gap:12px;grid-template-columns:repeat(2,minmax(0,1fr));align-items:start}.mai-card{background:#0b0c0f;border:1px solid var(--ln);border-radius:10px;padding:12px 14px;min-width:0}.mai-card h3{font-size:12.5px;color:var(--t2);margin:0 0 4px;font-weight:600}' +
    '.mai-p{border-top:1px solid var(--ln);padding:9px 0}.mai-p summary{list-style:none;cursor:pointer}.mai-p summary::-webkit-details-marker{display:none}.mai-top{display:flex;justify-content:space-between;gap:10px;align-items:baseline}.mai-top b{font-weight:600}.mai-top .o{font-size:19px;font-weight:700;white-space:nowrap}.mai-top .o small{font-size:11.5px;color:var(--t3);font-weight:400}' +
    '.mai-bar{position:relative;height:8px;border-radius:4px;background:#1a1d24;margin:7px 0 6px}.mai-bar i{position:absolute;left:0;top:0;bottom:0;border-radius:4px;background:#5b6474}.mai-bar i.up{background:var(--up)}.mai-bar i.dn{background:var(--dn)}.mai-bar u{position:absolute;top:-3px;bottom:-3px;width:2px;background:#fff}' +
    '.mai-sub{display:flex;flex-wrap:wrap;gap:4px 10px;font-size:12px;color:var(--t3);align-items:center}.mai-st{font-size:11px;border-radius:999px;padding:1px 8px;border:1px solid #3a4150;color:var(--t2);white-space:nowrap}.mai-st.ok{border-color:#00a888;color:#45d3b8}.mai-st.mid{border-color:#d28e05;color:#e9b44c}.mai-more{font-size:12.5px;color:var(--t2);line-height:1.6;padding:8px 0 2px}.mai-more b{color:var(--fg-1)}' +
    '.mai-chips{display:flex;flex-wrap:wrap;gap:4px;margin:8px 0}.mai-chip{font-family:var(--font-mono);font-size:11.5px;padding:7px 10px;border:1px solid var(--ln);border-radius:8px;cursor:pointer;color:var(--t2);background:#0b0c0f}.mai-chip.on{background:#4da3ff;color:#000;font-weight:800;border-color:transparent}' +
    '.mai-as{display:grid;grid-template-columns:34px minmax(130px,230px) minmax(120px,1fr) 130px 92px;gap:4px 12px;align-items:center;padding:5px 8px;border-bottom:1px solid #14161c;font-size:12.5px}.mai-as.hd{color:var(--t3);font-size:11px}.mai-as.bench{background:#0d1a2a;border-radius:8px}.mai-as .r{font-family:var(--font-mono);font-size:11.5px;text-align:right;white-space:nowrap}.mai-as .n{min-width:0}.mai-as .n small{color:var(--t3);display:block;font-size:11px}.mai-band{position:relative;height:18px}.mai-band s{position:absolute;top:0;bottom:0;width:1px;background:#4a5261}.mai-band i{position:absolute;top:5px;height:8px;border-radius:4px}' +
    '.mai-nm{display:grid;grid-template-columns:62px minmax(0,1fr) 74px;gap:2px 10px;padding:6px 0;border-top:1px solid var(--ln);font-size:12.5px;align-items:baseline}.mai-nm b{font-family:var(--font-mono)}.mai-nm a{color:var(--fg-1)}.mai-nm small{color:var(--t3);display:block;font-size:11px;line-height:1.4}.mai-nm .r{text-align:right;font-family:var(--font-mono)}' +
    '.mai-svg{width:100%;height:270px;display:block;background:#0b0c0f;border:1px solid var(--ln);border-radius:10px;touch-action:pan-y}.mai-svg text{fill:#8a91a0;font-size:11px;font-family:var(--font-mono)}.mai-svg .g{stroke:#1a1d24}.mai-svg .z{stroke:#79808f}.mai-keys{display:flex;flex-wrap:wrap;gap:4px 14px;margin:6px 0;font-size:12px;color:var(--t2)}.mai-keys i{display:inline-block;width:11px;height:11px;border-radius:3px;margin-right:6px;vertical-align:-1px}' +
    '.mai-scroll{overflow:auto;border:1px solid var(--ln);border-radius:10px;max-height:460px}#mai table{min-width:640px;font-size:12px}#mai td,#mai th{white-space:nowrap}#mai th{text-transform:none;letter-spacing:0;font-size:11px;background:#000;position:sticky;top:0}#mai td.w{white-space:normal;min-width:190px}#mai td.r,#mai th.r{text-align:right;font-family:var(--font-mono)}' +
    '#mai-tip{position:fixed;z-index:90;pointer-events:none;background:#14161c;border:1px solid #2a2f3a;border-radius:8px;padding:7px 9px;font-size:12px;color:#e8ebf1;max-width:300px;line-height:1.5}#mai-tip[hidden]{display:none}.mai-pick{background:#0b0c0f;border:1px solid var(--ln);color:var(--fg-1);border-radius:8px;padding:8px;max-width:420px;margin:6px 0;font-family:inherit;font-size:12.5px}#mai ul{color:var(--t2);line-height:1.6;padding-left:18px;max-width:1040px}#mai ul b{color:var(--fg-1)}' +
    '@media(max-width:900px){.mai-grid{grid-template-columns:minmax(0,1fr)}}@media(max-width:700px){#mai h1{font-size:19px}.mai-as{grid-template-columns:26px minmax(0,1fr) auto;padding:7px 4px}.mai-as .mai-band{grid-column:1/4;grid-row:2}.mai-as .u{display:none}.mai-as.hd{display:none}.mai-svg{height:230px}}';
  var HTML = '<h1>Market AI</h1><p>It learns from every dated reading in the system, predicts, and is graded on every prediction. No model predicts markets perfectly, so each prediction carries its record on years it never saw.</p><div id="mai-state" role="status">Reading today’s predictions…</div><div id="mai-say"></div>' +
    '<div id="mai-in" hidden><h2>Risk, liquidity and plumbing <span>chances in 100; the white mark is the usual chance; press a line for its reasons</span></h2><div class="mai-grid" id="mai-macro"></div>' +
    '<h2>Asset classes <span id="mai-as-sub"></span></h2><p id="mai-as-note"></p><div class="mai-chips" id="mai-hz"></div><div id="mai-assets"></div>' +
    '<h2>Stocks and ETFs <span id="mai-nm-sub"></span></h2><p id="mai-nm-note"></p><div class="mai-chips" id="mai-grp"></div><div class="mai-grid"><div class="mai-card"><h3>Best chances of beating the middle one</h3><div id="mai-up"></div></div><div class="mai-card"><h3>Worst chances</h3><div id="mai-down"></div></div></div>' +
    '<h2>How the top fifth did, year by year <span id="mai-yr-sub"></span></h2><svg class="mai-svg" id="mai-years" role="img" aria-label="Each year: the top fifth by the AI less the whole group"></svg><p id="mai-yr-note"></p>' +
    '<h2>Its mistakes, and what it changed <span id="mai-wr-sub"></span></h2><p id="mai-wr-note"></p><div class="mai-chips" id="mai-wk"></div><div class="mai-grid"><div class="mai-card"><h3>Picked, then fell behind</h3><div id="mai-miss"></div></div><div class="mai-card"><h3>Picked, and went ahead</h3><div id="mai-hit"></div></div></div><p id="mai-wr-why"></p><div class="mai-scroll"><table id="mai-ways"></table></div><p id="mai-ways-note"></p>' +
    '<h2>What it took from your notes <span id="mai-nt-sub"></span></h2><p id="mai-nt-note"></p><div class="mai-grid"><div class="mai-card"><h3>How your notes like a company to look</h3><div id="mai-like"></div></div><div class="mai-card"><h3>Ideas from your notes that passed the history tests</h3><p>Each happened only a few times, so read them as hints.</p><div id="mai-held"></div></div></div>' +
    '<h2>What it said in the past <span>every point made without seeing that year</span></h2><select class="mai-pick" id="mai-pick" aria-label="Prediction to look back at"></select><div class="mai-chips" id="mai-span"></div><svg class="mai-svg" id="mai-back" role="img" aria-label="Its odds over time beside the usual odds"></svg><div class="mai-keys"><span><i style="background:#338ced"></i>Its odds</span><span><i style="background:#8a91a0"></i>Usual odds</span><span><i style="background:#e76624"></i>It happened</span></div><p id="mai-back-note"></p>' +
    '<h2>Record, and which model won <span>2011 to today, none of it seen while learning</span></h2><div class="mai-scroll"><table id="mai-rec"></table></div><p id="mai-rec-note"></p>' +
    '<h2>Live grades</h2><p id="mai-live"></p><h2>What it learned today <span id="mai-lr-sub"></span></h2><p><a href="/ai-progress.html">Its diary, day by day, since its first day</a></p><p id="mai-lr-note"></p><div class="mai-scroll"><table id="mai-learn"></table></div>' +
    '<h2>What it reads</h2><p id="mai-reads"></p><h2>What it reads from the web</h2><p id="mai-web-note"></p><ul id="mai-web"></ul><h2>What it can’t do</h2><ul id="mai-cant"></ul></div><div id="mai-tip" hidden></div>';

  /* ---------- in words ---------- */
  function lean(m) { var d = m.odds - m.base; return Math.abs(d) < 0.03 ? 'about as likely as usual' : d > 0 ? 'more likely than usual' : 'less likely than usual'; }
  function say() {
    var d = S.d, o = [], sw = by('spx_swings_28'), vx = by('vix_up_28'), cp = by('cp_strain_28'), sure = d.macro.filter(function (m) { return m.standing === 'none'; }).map(function (m) { return m.id; });
    if (sw) o.push('<b>S&amp;P 500 swings:</b> ' + in100(sw.odds) + ' in 100 that they grow over the next 4 weeks, against ' + in100(sw.base) + ' usually' + (vx ? '. A higher VIX: ' + in100(vx.odds) + ' in 100, against ' + in100(vx.base) + '.' : '.'));
    if (cp) o.push('<b>Plumbing:</b> strain in bank short-term borrowing within 4 weeks is ' + lean(cp) + ', ' + in100(cp.odds) + ' in 100.');
    if (sure.indexOf('spx_up_28') >= 0) o.push('<b>S&amp;P 500 direction and big falls:</b> nothing it tried beats the usual odds, so it makes no call.');
    $('mai-say').innerHTML = o.map(function (x) { return '<p>' + x + '</p>'; }).join('');
  }
  function skill(v) { return !v ? '–' : (v.skill >= 0 ? '' : '−') + Math.abs(v.skill * 100).toFixed(1) + '%'; }
  function method(r) { return r[0].indexOf('plain rival') === 0 ? 'a small model on its own latest readings' : r[0] === 'both together' ? 'weights and small trees' : r[0]; }
  function detail(m) {
    var g = m.leaned.groups.slice(0, 5).map(function (x) { return esc(x[0]) + ' ' + Math.round(x[1] * 100) + '% (' + (x[2] > 0 ? 'up' : 'down') + ')'; }).join(', '), r = m.leaned.readings.map(function (x) { return esc(x[0]) + ' (' + (x[1] > 0 ? 'up' : 'down') + ')'; }).join('; ');
    return '<div class="mai-more">' + (m.standing === 'none' ? '<b>Shown at the usual odds.</b> The version being tried says ' + in100(m.model) + ' in 100, and that isn’t reliable.<br>' : '') + '<b>Leaned on:</b> ' + g + '.<br><b>Pushed most by:</b> ' + r + '.<br><b>Method:</b> ' + esc(method(m.recipe)) + ', in use since ' + day(m.version) + '.<br><b>2011 to today:</b> ' +
      (m.unseen ? 'misses ' + (m.unseen.skill >= 0 ? skill(m.unseen) + ' smaller' : skill({ skill: -m.unseen.skill }) + ' larger') + ' than the usual odds over ' + m.unseen.n.toLocaleString('en-US') + ' weekly tests.' : 'too few tests yet.') + '</div>';
  }
  function macro() {
    $('mai-macro').innerHTML = ['market', 'risk', 'liquidity', 'plumbing'].map(function (a) {
      return '<div class="mai-card"><h3>' + AREA[a] + '</h3>' + S.d.macro.filter(function (m) { return m.area === a; }).map(function (m) {
        var c = m.standing === 'none' ? '' : m.odds > m.base ? 'up' : 'dn';
        return '<details class="mai-p" data-id="' + m.id + '"><summary><div class="mai-top"><b>' + esc(m.name) + '</b><span class="o">' + in100(m.odds) + '<small> in 100</small></span></div><div class="mai-bar"><i class="' + c + '" style="width:' + (m.odds * 100).toFixed(1) + '%"></i><u style="left:' + (m.base * 100).toFixed(1) + '%"></u></div><div class="mai-sub">' + chip(m.standing) +
          '<span>usual ' + in100(m.base) + '</span><span>graded ' + day(m.until) + '</span></div></summary>' + detail(m) + '</details>';
      }).join('') + '</div>';
    }).join('');
  }
  function assets() {
    var d = S.d, h = S.hz, b = d.bands[h] || {}, u = d.order.unseen, A = d.assets, sp = A.filter(function (a) { return a.id === 'SPY'; }), rest = A.filter(function (a) { return a.id !== 'SPY'; });
    var mx = 0; A.forEach(function (a) { var z = a.bands[h]; if (z && a.cls !== 'crypto') mx = Math.max(mx, -z[0], z[1]); });
    $('mai-as-sub').textContent = A.length + ' markets, strongest expected first, S&P 500 on top';
    $('mai-as-note').innerHTML = '<b>The bar is how far each may move:</b> ' + (ok(b.held) ? 'since 2011, ' + in100(b.held) + ' in 100 outcomes fell inside bars like these, close to the 80 it aims for. ' : '') + '<b>The order is weaker:</b> ' + (u.ai ? 'its top third made ' + pc(u.ai.top_y) + ' a year since 2011, all of them ' + pc(u.ai.all_y) + (u.momentum ? ', and plain momentum ordered them about as well.' : '.') : '');
    chips('mai-hz', [['28', 'Next 4 weeks'], ['91', 'Next 3 months']], h, function (k) { S.hz = k; assets(); });
    function x(v) { return 50 + 50 * Math.max(-1, Math.min(1, v / mx)); }
    $('mai-assets').innerHTML = '<div class="mai-as hd"><span>Place</span><span>Market</span><span>Likely range, 8 times in 10</span><span class="r">Range</span><span class="r">Usually beats cash</span></div>' + sp.concat(rest).map(function (a) {
      var z = a.bands[h];
      return '<div class="mai-as' + (a.id === 'SPY' ? ' bench' : '') + '" data-a="' + esc(a.id) + '"><span class="r">' + a.place + '</span><span class="n">' + esc(a.name) + '<small>' + esc(a.cls) + '</small></span><span class="mai-band"><s style="left:50%"></s>' +
        (z ? '<i style="left:' + x(z[0]).toFixed(1) + '%;width:' + (x(0) - x(z[0])).toFixed(1) + '%;background:var(--dn);border-radius:4px 0 0 4px"></i><i style="left:50%;width:' + (x(z[1]) - 50).toFixed(1) + '%;background:var(--up);border-radius:0 4px 4px 0"></i>' : '') + '</span><span class="r">' + (z ? pc(z[0]) + ' to ' + pc(z[1]) : '–') + '</span><span class="r u">' + in100(a.usual[h]) + ' in 100</span></div>';
    }).join('');
    hover($('mai-assets'), function (e) {
      var r = e.target.closest('[data-a]'); if (!r) return null; var a = A.filter(function (q) { return q.id === r.getAttribute('data-a'); })[0];
      return '<b>' + esc(a.name) + '</b><br>Place ' + a.place + ' of ' + A.length + '<br>Leaned on: ' + a.leaned.readings.map(function (q) { return esc(q[0]) + ' (' + (q[1] > 0 ? 'up' : 'down') + ')'; }).join('; ');
    });
  }
  var GR = [['S&P 500', 'S&P 500 stocks'], ['all', 'Largest 1,500 stocks'], ['funds', 'ETFs']];
  function cur() { return S.grp === 'funds' ? [S.d.funds, 'all'] : [S.d.stocks, S.grp]; }
  function names() {
    var c = cur(), p = c[0], g = p.groups[c[1]], j = p.judged[c[1]], u = j.fwd1_unseen, u3 = j.fwd3_unseen, mo = j.momentum_fwd1_unseen, dv = j.fwd1_dev;
    chips('mai-grp', GR, S.grp, function (k) { S.grp = k; names(); years(); });
    $('mai-nm-sub').textContent = g.n.toLocaleString('en-US') + ' ranked on prices to ' + day(p.as_of) + ', for the next 3 months';
    var won = u && u.t >= 2 && u.top > u.all;
    $('mai-nm-note').innerHTML = (won ? '<b>A small edge, not a sure thing:</b> since 2011' : '<b>No proven edge after costs:</b> since 2011') + ' its top fifth beat the middle one ' + (u3 ? in100(u3.beat) : '–') + ' times in 100 over 3 months. After costs it made ' + pc(u.top) + ' a year, the whole group ' + pc(u.all) + ', plain momentum ' + (mo ? pc(mo.top) : '–') + '.' + (dv && dv.top < dv.all ? ' In the years before 2011 it had no edge at all: ' + pc(dv.top) + ' against ' + pc(dv.all) + '.' : '') + (S.grp === 'funds' ? ' ETFs of every kind are ranked together, so much of it is US stock funds beating bonds and foreign funds.' : '');
    function row(x) { return '<div class="mai-nm"><b><a href="/chart.html?s=' + encodeURIComponent(x.t) + '">' + esc(x.t) + '</a></b><span>' + esc(x.name) + '<small>' + (x.sector ? esc(x.sector) + ' · ' : '') + esc(x.why.join(', ')) + '</small></span><span class="r">' + (x.odds3 * 100).toFixed(1) + '<small>in 100</small></span></div>'; }
    $('mai-up').innerHTML = g.up.map(row).join(''); $('mai-down').innerHTML = g.down.map(row).join('');
  }
  function wrong() {
    var d = S.d, w = d[S.wk] && d[S.wk].wrong; if (!w || !w.newest) { $('mai-wr-note').textContent = 'The first look back is written with the next daily run.'; return; }
    var N = w.newest, T = w.tests, c = w.common, ks = Object.keys(T);
    chips('mai-wk', [['stocks', 'S&P 500 stocks'], ['funds', 'ETFs']], S.wk, function (k) { S.wk = k; wrong(); });
    $('mai-wr-sub').textContent = 'picks from ' + MON[+N.month.slice(5) - 1] + ' ' + N.month.slice(0, 4) + ', ' + (w.horizon === 3 ? '3 months' : 'a month') + ' later';
    $('mai-wr-note').innerHTML = '<b>' + N.ahead + ' of its ' + N.picks + ' top picks finished in the better half.</b> Every finished pick, right or wrong, is in the next lesson. Until the live grades start, these are the picks it would have made without seeing that year. The numbers are places in the group: 100 is the best.';
    function row(x) { return '<div class="mai-nm"><b><a href="/chart.html?s=' + encodeURIComponent(x[0]) + '">' + esc(x[0]) + '</a></b><span>' + esc(x[1]) + '</span><span class="r">' + x[2] + ' to ' + x[3] + '</span></div>'; }
    $('mai-miss').innerHTML = N.misses.map(row).join(''); $('mai-hit').innerHTML = N.hits.map(row).join('');
    var sure = c.traits.filter(function (t) { return Math.abs(t[2]) >= 2; });
    $('mai-wr-why').innerHTML = '<b>What the wrong picks had in common</b> over the last ' + c.months + ' finished months: ' + (sure.length ? sure.map(function (t) { return (t[1] > 0 ? 'more ' : 'less ') + '“' + esc(t[0]) + '” than the right ones'; }).join('; ') + '.' : 'nothing clear enough to act on.') + (w.trust.length ? ' A correction would trust ' + w.trust.slice(0, 4).map(function (t) { return '“' + esc(t[0]) + '” ' + (t[1] > 0 ? 'more' : 'less'); }).join(', ') + '.' : '');
    $('mai-ways').innerHTML = '<thead><tr><th>Way of picking</th><th>Today</th><th class="r">Before 2011</th><th class="r">2011 to today</th><th class="r">Chance it is luck</th><th class="r">Live graded days</th></tr></thead><tbody>' + ['its own method'].concat(ks).map(function (k) {
      var t = T[k], L = w.live[k], u = t && t.unseen, v = t && t.dev; function g(x) { return !t ? 'the measure' : !x ? 'no data' : (x.gain >= 0 ? '+' : '−') + Math.abs(x.gain * 100).toFixed(2); }
      return '<tr><td class="w">' + esc(k.charAt(0).toUpperCase() + k.slice(1)) + '</td><td>' + (k === w.way ? '<span class="mai-st ok">In use</span>' : '<span class="mai-st">On trial</span>') + '</td><td class="r">' + g(v) + '</td><td class="r">' + g(u) + '</td><td class="r">' + (u && ok(u.luck) ? (u.luck < .001 ? 'under 0.1%' : (u.luck * 100).toFixed(1) + '%') : '–') + '</td><td class="r">' + (L ? L[1] : 0) + '</td></tr>';
    }).join('') + '</tbody>';
    var help = ks.filter(function (k) { var u = T[k].unseen; return u && u.gain > 0 && ok(u.luck) && u.luck < .05 / ks.length; });
    $('mai-ways-note').innerHTML = 'The numbers say how much better (+) or worse (−) each way ordered the names than its own method, on a scale where 100 is a perfect order. ' + (help.length ? '<b>' + esc(help.join(' and ')) + '</b> did clearly better in the past and must now also win on 40 live graded days before it takes over.' : '<b>None is clearly better in years it had not seen, so nothing was changed.</b> Each stays on trial and is graded every day; one takes over when it is clearly better there and ahead on 40 live graded days.');
  }
  function notes() {
    var n = S.d.notes; if (!n || !n.ok) { $('mai-nt-note').textContent = n && n.why ? 'Your notes could not be read today; yesterday’s rules are kept.' : 'The first reading of your notes is written with the next daily run.'; return; }
    var M = S.d.macro.filter(function (m) { return m.notes; }), help = M.filter(function (m) { return m.notes.gain > 0 && ok(m.notes.luck) && m.notes.luck < .05 / M.length; }), T = (S.d.stocks.wrong || {}).tests || {}, al = T['your notes’ way alone'] || T["your notes' way alone"], v = n.verdicts || {};
    $('mai-nt-sub').textContent = n.notes.toLocaleString('en-US') + ' notes read' + (n.new ? ', ' + n.new + ' new today' : '');
    $('mai-nt-note').innerHTML = 'A new note is read the same day and turned into a test by itself, with no paid AI. <b>' + (n.reviewed_rules + n.rules) + ' of your ideas are being tested</b>, ' + n.rules + ' of them found by the reader. ' + (help.length ? 'Added to everything else they clearly helped ' + help.length + ' of ' + M.length + ' predictions since 2011 (' + help.map(function (m) { return esc(m.name); }).join('; ') + '). They start to count there once that also beats the way in use on 40 live graded days.' : 'So far they don’t clearly help any of the ' + M.length + ' market predictions, so they stay on trial there.') +
      (al && al.unseen ? ' Ranking stocks your way alone ordered them ' + (al.unseen.luck < .05 ? 'better than' : al.unseen.gain < -.005 ? 'worse than' : 'about as well as') + ' its own method since 2011.' : '') + ' Your notes stay private: only the rule is shown, in our own words.';
    $('mai-like').innerHTML = n.like.map(function (x) { return '<div class="mai-as" style="grid-template-columns:minmax(0,1.3fr) minmax(80px,1fr)"><span><b style="display:inline-block;min-width:42px;color:' + (x[1] > 0 ? 'var(--up)' : 'var(--dn)') + '">' + (x[1] > 0 ? 'High' : 'Low') + '</b>' + esc(x[0]) + '</span><span class="mai-band"><s style="left:50%"></s><i style="' + (x[1] > 0 ? 'left:50%;background:var(--up)' : 'left:' + (50 + x[1] * 50) + '%;background:var(--dn)') + ';width:' + Math.abs(x[1] * 50) + '%"></i></span></div>'; }).join('');
    $('mai-held').innerHTML = n.held.length ? n.held.map(function (h) { return '<div class="mai-nm" style="grid-template-columns:minmax(0,1fr) 74px"><span>' + esc(h.words) + '<small>' + h.events + ' times since 1996' + (h.last ? ', last ' + MON[+h.last.slice(5, 7) - 1] + ' ' + h.last.slice(0, 4) : '') + '</small></span><span class="r">' + (h.on ? 'on now' : 'off') + '</span></div>'; }).join('') : '<p>None yet.</p>';
  }
  function size(s, h) { var W = Math.max(290, s.clientWidth || 900), H = s.clientHeight || h; s.setAttribute('viewBox', '0 0 ' + W + ' ' + H); return [W, H]; }
  function years() {
    var c = cur(), Y = c[0].years[c[1]] || [], s = $('mai-years'), wh = size(s, 270), W = wh[0], H = wh[1], L = 8, R = 48, T = 14, B = 26, v = Y.map(function (y) { return y[1] - y[2]; });
    if (!Y.length) return;
    var m = Math.max.apply(null, v.map(Math.abs)) * 1.12 || .1, bw = (W - L - R) / Y.length, y0 = function (z) { return T + (H - T - B) * (m - z) / (2 * m); }, g = '';
    [-m / 2, 0, m / 2].forEach(function (z) { g += '<line class="' + (z ? 'g' : 'z') + '" x1="' + L + '" x2="' + (W - R) + '" y1="' + y0(z) + '" y2="' + y0(z) + '"/><text x="' + (W - R + 5) + '" y="' + (y0(z) + 4) + '">' + pc(z, 0) + '</text>'; });
    var cut = -1; Y.forEach(function (y, i) { if (y[0] >= 2011 && cut < 0) cut = i; var a = y0(Math.max(0, v[i])), b = y0(Math.min(0, v[i])), w = Math.min(34, bw - 2); g += '<rect data-i="' + i + '" x="' + (L + bw * i + (bw - w) / 2) + '" y="' + a + '" width="' + w + '" height="' + Math.max(1, b - a) + '" rx="2" fill="' + (v[i] >= 0 ? '#338ced' : '#e76624') + '"' + (y[0] < 2011 ? ' opacity=".55"' : '') + '/>'; if (bw * i % 1e9 >= 0 && i % Math.ceil(42 / bw) === 0) g += '<text text-anchor="middle" x="' + (L + bw * (i + .5)) + '" y="' + (H - 8) + '">' + y[0] + '</text>'; });
    if (cut > 0) { var x = L + bw * cut; g += '<line x1="' + x + '" x2="' + x + '" y1="' + T + '" y2="' + (H - B) + '" stroke="#a6acb8" stroke-dasharray="3 4"/><text x="' + (x + 5) + '" y="' + (T + 8) + '">unseen from here</text>'; }
    s.innerHTML = g;
    $('mai-yr-sub').textContent = 'gain over holding the whole group, after costs';
    var n = 0, k = 0; Y.forEach(function (y, i) { if (y[0] >= 2011) { k++; if (v[i] > 0) n++; } });
    $('mai-yr-note').textContent = 'Ahead in ' + n + ' of ' + k + ' years since 2011. The paler years were used to pick the method.';
    hover(s, function (e) { var r = s.getBoundingClientRect(), i = Math.floor(((e.clientX - r.left) * W / r.width - L) / bw), y = Y[i]; return y ? '<b>' + y[0] + (y[3] < 12 ? ' (' + y[3] + ' months)' : '') + '</b><br>Top fifth ' + pc(y[1]) + '<br>Whole group ' + pc(y[2]) + '<br>Difference ' + pc(v[i]) : null; });
  }
  function back() {
    var sel = $('mai-pick'); if (!S.h) return;
    if (!sel.options.length) { sel.innerHTML = S.d.macro.map(function (m) { return '<option value="' + m.id + '">' + esc(m.name) + '</option>'; }).join(''); sel.value = S.pick; sel.onchange = function () { S.pick = sel.value; back(); }; }
    chips('mai-span', [['3', 'Last 3 years, week by week'], ['all', 'All years, 3-month average']], S.back, function (k) { S.back = k; back(); });
    var h = S.h.macro[S.pick], m = by(S.pick), s = $('mai-back'), wh = size(s, 270), W = wh[0], H = wh[1], L = 8, R = 40, T = 12, B = 30; if (!h) return;
    var d = h.d0, D = h.step.map(function (q) { d += q; return d; }), from = S.back === 'all' ? 0 : Math.max(0, D.length - 156);
    if (from) { D = D.slice(from); h = { p: h.p.slice(from), b: h.b.slice(from), y: h.y.slice(from) }; }
    var a = D[0], z = D[D.length - 1], X = function (t) { return L + (W - L - R) * (t - a) / (z - a); }, Yy = function (p) { return T + (H - T - B) * (1 - p); }, g = '';
    [0, .25, .5, .75, 1].forEach(function (p) { g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Yy(p) + '" y2="' + Yy(p) + '"/><text x="' + (W - R + 5) + '" y="' + (Yy(p) + 4) + '">' + p * 100 + '</text>'; });
    var y1 = +iso(z).slice(0, 4), st = z - a < 1500 ? 1 : W < 600 ? 5 : 2; for (var y = Math.ceil(+iso(a).slice(0, 4) / st) * st; y <= y1; y += st) { var t = Date.parse(y + '-01-01') / 864e5; if (t > a && X(t) < W - R - 10) g += '<text text-anchor="middle" x="' + X(t) + '" y="' + (H - 6) + '">' + y + '</text>'; }
    h.y.forEach(function (v, i) { if (v === 1) g += '<rect x="' + (X(D[i]) - .6).toFixed(1) + '" y="' + (H - B + 3) + '" width="1.4" height="7" fill="#e76624"/>'; });
    var P = S.back === 'all' ? h.p.map(function (_, i) { var q = 0, n = 0; for (var k = Math.max(0, i - 12); k <= i; k++) { q += h.p[k]; n++; } return q / n; }) : h.p;
    function path(v) { return 'M' + v.map(function (p, i) { return X(D[i]).toFixed(1) + ' ' + Yy(p).toFixed(1); }).join('L'); }
    g += '<path d="' + path(h.b) + '" fill="none" stroke="#8a91a0" stroke-width="1.5"/><path d="' + path(P) + '" fill="none" stroke="#338ced" stroke-width="1.8"/><line id="mai-x" y1="' + T + '" y2="' + (H - B) + '" stroke="#fff" opacity="0"/>';
    s.innerHTML = g;
    $('mai-back-note').innerHTML = m.standing === 'none' ? '<b>No edge here.</b> These odds were not better than the usual ones, so the page doesn’t use them.' : 'Its misses were ' + skill(m.unseen) + ' smaller than the usual odds’ from 2011 to today.';
    hover(s, function (e) { var r = s.getBoundingClientRect(), q = a + ((e.clientX - r.left) * W / r.width - L) / (W - L - R) * (z - a), i = 0; if (q < a || q > z + 20) return null; while (i < D.length - 1 && D[i + 1] <= q) i++; var l = $('mai-x'); l.setAttribute('x1', X(D[i])); l.setAttribute('x2', X(D[i])); l.setAttribute('opacity', '.35'); return '<b>' + day(iso(D[i])) + '</b><br>Its odds ' + in100(h.p[i]) + ' in 100<br>Usual ' + in100(h.b[i]) + '<br>' + (h.y[i] === null ? 'Not known yet' : h.y[i] ? 'It happened' : 'It did not happen'); });
  }
  function record() {
    var L = S.d.live.graded || {};
    $('mai-rec').innerHTML = '<thead><tr><th>Prediction</th><th>Standing</th><th class="r">Model on all the data</th><th class="r">Small model: its own latest readings</th><th class="r">Chance it is luck</th><th class="r">Weekly tests</th><th>In use</th></tr></thead><tbody>' + S.d.macro.map(function (m) {
      return '<tr><td class="w">' + esc(m.name) + '</td><td>' + chip(m.standing) + '</td><td class="r">' + skill(m.ai_unseen && ok(m.ai_unseen.skill) ? m.ai_unseen : null) + '</td><td class="r">' + skill(m.rival_unseen) + '</td><td class="r">' + (m.unseen && ok(m.unseen.luck) ? (m.unseen.luck < .001 ? 'under 0.1%' : (m.unseen.luck * 100).toFixed(1) + '%') : '–') + '</td><td class="r">' + (m.unseen ? m.unseen.n : '–') + '</td><td>' + esc(method(m.recipe)) + '</td></tr>';
    }).join('') + '</tbody>';
    $('mai-rec-note').textContent = 'The percentages say how much smaller the misses were than the usual odds’ (minus means worse). Whichever did better on 2003 to 2010 is the one in use, and a few right readings often beat all the data at once. ' + S.d.tries + ' ways were tried in all, and the bar for “proven” is raised to allow for that many tries.';
    var n = 0, k = Object.keys(L); k.forEach(function (i) { n += L[i].days; });
    $('mai-live').innerHTML = n ? '<b>' + n.toLocaleString('en-US') + ' published predictions graded</b> since ' + day(S.d.live.first) + '. ' + k.filter(function (i) { return L[i].miss < L[i].usual; }).length + ' of ' + k.length + ' kinds are nearer the truth than the usual odds so far.' : 'The first predictions were published on ' + day(S.d.live.first) + '. The first grades arrive on ' + day(S.d.live.first_grade) + ', when those 4 weeks are over. A published prediction is never changed. <a href="' + BASE + S.d.call_file.replace(/^\//, '') + '">See today’s file</a>.';
  }
  function learned() {
    var d = S.d, W = { first: 'First version', 'new': 'New version is in use', kept: 'New version was worse: old one kept', same: 'No new month yet: kept', closed: 'Markets closed: kept' }, nw = d.learning.filter(function (x) { return x.what === 'new'; }).length, kp = d.learning.filter(function (x) { return x.what === 'kept'; }).length;
    $('mai-lr-sub').textContent = d.log.length + (d.log.length === 1 ? ' day' : ' days') + ' of learning kept';
    $('mai-lr-note').textContent = 'Every day a new version of each prediction is taught with the newest outcomes, and it sits an exam on the latest year without having seen it. It is used only if it does at least as well as the one in use. ' + (nw || kp ? 'Today ' + nw + ' new versions passed and ' + kp + ' did not.' : d.learning.some(function (x) { return x.what === 'closed'; }) ? 'Markets were closed, so there was nothing new to teach: it studied your notes and the web.' : 'Today is the first set of versions.');
    $('mai-learn').innerHTML = '<thead><tr><th>Prediction</th><th>Result</th><th class="r">New version’s exam</th><th class="r">Old version’s exam</th><th>Better is</th><th>In use since</th></tr></thead><tbody>' + d.learning.map(function (x) {
      var m = by(x.id); return '<tr><td class="w">' + esc(m ? m.name : LEARN[x.id] || x.id) + '</td><td>' + W[x.what] + '</td><td class="r">' + (ok(x.exam_new) ? x.exam_new.toFixed(4) : '–') + '</td><td class="r">' + (ok(x.exam_old) ? x.exam_old.toFixed(4) : '–') + '</td><td>' + x.better + '</td><td>' + day(x.in_use) + '</td></tr>';
    }).join('') + '</tbody>';
    $('mai-reads').innerHTML = '<b>' + d.readings.toLocaleString('en-US') + ' dated readings</b> from ' + day(d.lessons_from) + ' on, each used only from the day it was public: ' + d.groups.map(function (g) { return esc(g[0]).toLowerCase() + ' ' + g[1]; }).join(', ') + '. Stocks and ETFs are taught on every large US company and fund as they were at the time, dead ones included.';
    var wb = d.macro.filter(function (m) { return m.web; }), help = wb.filter(function (m) { return m.web.gain > 0 && ok(m.web.luck) && m.web.luck < .05 / wb.length; }).length;
    $('mai-web-note').innerHTML = 'Web readings are tested every day against the same AI without them. <b>They clearly help ' + (help ? help : 'none') + ' of ' + wb.length + ' predictions so far</b>, so ' + (help ? 'they count only where they help.' : 'they are kept on trial and don’t count yet.') + ' Pages are read as numbers only and can’t change what the AI does.';
    $('mai-web').innerHTML = d.web.sources.map(function (s) { return '<li><a href="' + esc(s.url) + '" rel="noopener" target="_blank">' + esc(s.name) + '</a>, ' + esc(s.by) + ', since ' + s.from + (s.read ? '' : ' (no answer today)') + '</li>'; }).join('');
    var none = d.macro.filter(function (m) { return m.standing === 'none'; }).length;
    $('mai-cant').innerHTML = '<li><b>Call the market’s direction:</b> ' + none + ' of ' + d.macro.length + ' predictions here have no proven edge and are shown at their usual odds.</li><li><b>See surprises:</b> it learns from what has happened before, not from news that hasn’t come.</li><li><b>Act:</b> it can’t trade, start other engines, or change a spending limit.</li><li><b>Pay for training:</b> it learns on a free machine. The paid SageMaker training below stays off.</li>';
  }
  function draw() { say(); macro(); assets(); names(); years(); wrong(); notes(); back(); record(); learned(); }
  function get(k) { return fetch(BASE + k, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function start() {
    var host = $('mai'); if (!host) return;
    var st = document.createElement('style'); st.textContent = CSS; document.head.appendChild(st); host.innerHTML = HTML;
    get(DOC).then(function (d) {
      S.d = d; $('mai-in').hidden = false;
      var late = (Date.now() - Date.parse(d.at)) / 864e5;
      $('mai-state').textContent = 'Closes of ' + day(d.as_of) + ' · predicted ' + new Date(d.at).toLocaleString('en-US', { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + (late > 4.5 ? ' · LATE: no new predictions for ' + Math.floor(late) + ' days' : '');
      draw(); host.setAttribute('data-mai-ready', d.as_of);
      get(HIST).then(function (h) { S.h = h; back(); host.setAttribute('data-mai-history', '1'); }).catch(function () { $('mai-back-note').textContent = 'The past odds could not be read just now.'; });
      var w = innerWidth; addEventListener('resize', function () { if (innerWidth !== w) { w = innerWidth; years(); back(); } });
    }).catch(function () { $('mai-state').textContent = 'Today’s predictions could not be read just now. Try again in a minute.'; host.setAttribute('data-mai-ready', 'error'); });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
