/* jh-my-shares.js: the shares he holds, on the Portfolio page (Khalid 2026-12-28 14:15 UTC: "Fold the 9").
   The old My Portfolio page kept a list of tickers, shares and average cost in this browser. That list is shown here now, read
   from the same place, with today's price, what it is worth, and what the engines say about each name. The old copy is left as it
   is. When he is signed in the list follows his account, like his saved mixes (jh-nav-drawer.js). */
(function (root, make) { var api = make(); if (typeof module === 'object' && module.exports) module.exports = api; else root.JHMyShares = api; })(typeof window !== 'undefined' ? window : globalThis, function () {
  'use strict';
  var VERSION = '1.0.0', STORE = 'jh-my-shares', OLD = 'jh_my_portfolio', DONE = 'jh-my-shares-old', MIX = 'jh-portfolio-mix', BOOK = 'My shares', PX = 'https://justhodl-data-proxy.raafouis.workers.dev', MAX = 60;
  var COIN = { BTC: 1, ETH: 1, SOL: 1, XRP: 1, DOGE: 1 };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function pos(v) { if (v == null || v === '') return null; var n = +String(v).replace(/[$,\s]/g, ''); return isFinite(n) && n > 0 ? n : null; }
  function tick(s) { s = String(s == null ? '' : s).trim().toUpperCase(); return /^[A-Z0-9][A-Z0-9.^=-]{0,13}$/.test(s) ? s : ''; }
  /* any saved list -> [{tk, sh, pr}], one line a ticker, the first one kept */
  function rowsOf(list) { var seen = {}, o = []; (Array.isArray(list) ? list : []).forEach(function (x) { var t = tick(x && x.tk); if (!t || seen[t]) return; seen[t] = 1; o.push({ tk: t, sh: pos(x.sh), pr: pos(x.pr) }); }); return o.slice(0, MAX); }
  function parse(raw) { try { return JSON.parse(raw || 'null'); } catch (e) { return null; } }
  function read(raw) { var o = parse(raw); return o && typeof o === 'object' && Array.isArray(o.rows) ? { v: 1, ts: +o.ts || 0, rows: rowsOf(o.rows) } : null; }
  function union(a, b) { return rowsOf((a || []).concat(b || [])); }
  /* the list to show: his own, and the old page's lines once. A list made of old lines alone gets a small number as its time
     (`seed`), so a copy he changed on another device wins, and this device's old lines are then added to that copy */
  function join(store, old, done, seed) {
    var had = store ? store.rows : [], rows = done ? had : union(had, old), grew = rows.length > had.length;
    if (!rows.length && !store) return { store: null, done: !!done, save: false };
    return { store: { v: 1, ts: !store ? seed : grew ? null : store.ts, rows: rows }, done: !!(done || !old.length || (store && (grew || store.ts > 1000))), save: grew || !store };
  }
  function put(rows, tk, sh, pr) { var t = tick(tk), had = false; if (!t) return null; var o = rowsOf(rows).map(function (r) { if (r.tk !== t) return r; had = true; return { tk: t, sh: pos(sh), pr: pos(pr) }; }); if (!had) o.push({ tk: t, sh: pos(sh), pr: pos(pr) }); return o.slice(0, MAX); }
  function coin(t) { return COIN[t] ? t : /^[A-Z0-9]{2,6}-?USD$/.test(t) && t.length > 5 ? t.replace(/-?USD$/, '') : ''; }
  /* price lines -> what each holding is worth, largest first; those without shares or a price come last */
  function worth(rows, q) {
    var L = rowsOf(rows).map(function (r) { var p = q[r.tk] || {}, price = pos(p.price), val = price && r.sh ? price * r.sh : null; return { tk: r.tk, sh: r.sh, pr: r.pr, price: price, day: price && isFinite(p.changePct) && p.changePct != null ? +p.changePct : null, val: val, gain: price && r.pr ? price / r.pr - 1 : null, won: val && r.pr ? val - r.pr * r.sh : null }; });
    var t = L.reduce(function (a, r) { return a + (r.val || 0); }, 0); L.forEach(function (r) { r.part = r.val && t ? r.val / t : null; });
    L.sort(function (a, b) { return (b.val || 0) - (a.val || 0); }); var paid = L.filter(function (r) { return r.won != null; });
    return { rows: L, total: t, won: paid.length ? paid.reduce(function (a, r) { return a + r.won; }, 0) : null, cost: paid.reduce(function (a, r) { return a + r.pr * r.sh; }, 0) };
  }
  /* the weights for the page above: by worth, or an even split when no holding has a number of shares */
  function weights(w) { var L = w.rows.filter(function (r) { return r.part; }); if (!L.length) L = w.rows.map(function (r) { return { tk: r.tk, part: 1 / w.rows.length }; }); return L.slice(0, 40).map(function (r) { var c = coin(r.tk); return [c ? (c === 'BTC' || c === 'ETH' ? c : c + 'USD') : r.tk, Math.round(r.part * 1000) / 10]; }); }
  var SAY = { 'STRONG OPPORTUNITY': ['Looks very cheap', 'pos'], 'OPPORTUNITY': ['Looks cheap', 'pos'], 'FAIR VALUE': ['Fairly priced', ''], 'HOLD / NEUTRAL': ['No clear call', ''], 'EXPENSIVE': ['Looks expensive', 'warn'], 'HIGH RISK': ['High risk', 'neg'], 'VALUE_TRAP': ['Cheap for a reason', 'neg'], 'VALUE TRAP': ['Cheap for a reason', 'neg'] };
  /* the engines' words on one name: value, steady growth, large holders buying or selling */
  function views(docs) {
    var o = {}, at = function (t) { t = tick(t); return t ? (o[t] = o[t] || []) : []; }, opp = docs.opp, flow = docs.flow;
    ((opp && opp.all) || []).forEach(function (r) { var a = at(r.ticker), s = SAY[r.verdict]; if (s) a.push(s); if (+r.compounder_score >= 70) a.push(['Grows steadily, ' + Math.round(r.compounder_score) + ' of 100', 'pos']); var g = r.growth_intel && r.growth_intel.expected_company_growth_pct; if (g != null && isFinite(g)) a.push(['Growth expected ' + (g >= 0 ? '+' : '\u2212') + Math.abs(+g).toFixed(0) + '%', '']); });
    ((flow && flow.accumulating) || []).forEach(function (r) { at(r.ticker).push(['Large holders are buying', 'pos']); });
    ((flow && flow.distributing) || []).forEach(function (r) { at(r.ticker).push(['Large holders are selling', 'neg']); });
    return o;
  }
  function usd(v, sign) { if (v == null) return '\u2014'; var a = Math.abs(v), s = a.toLocaleString('en-US', { minimumFractionDigits: a < 1000 ? 2 : 0, maximumFractionDigits: a < 1 ? 4 : a < 1000 ? 2 : 0 }); return (v < 0 ? '\u2212' : sign ? '+' : '') + '$' + s; }
  function pct(v, d) { return v == null ? '\u2014' : (v >= 0 ? '+' : '\u2212') + Math.abs(v).toFixed(d == null ? 1 : d) + '%'; }
  function cls(v) { return v == null || Math.abs(v) < 1e-9 ? '' : v > 0 ? 'pos' : 'neg'; }
  function num(v) { return v == null ? '\u2014' : v.toLocaleString('en-US', { maximumFractionDigits: 6 }); }
  function table(w, spy, V) {
    var th = ['Holding', 'Shares', 'Average cost', 'Price', 'Today', 'Worth', 'Part of total', 'Since you bought', 'What the engines say', ''];
    var head = '<tr>' + th.map(function (t, i) { return '<th' + (i > 0 && i < 8 ? ' class="num"' : '') + '>' + t + '</th>'; }).join('') + '</tr>', td = function (h, c) { return '<td class="num ' + (c || '') + '">' + h + '</td>'; };
    var top = '<tr class="bench"><td>S&amp;P 500 <small>SPY</small></td>' + td('') + td('') + td(usd(spy && pos(spy.price))) + td(pct(spy && spy.changePct), cls(spy && spy.changePct)) + td('') + td('') + td('') + '<td></td><td></td></tr>';
    return '<div class="po-scroll"><table class="po-tbl"><thead>' + head + '</thead><tbody>' + top + w.rows.map(function (r) {
      var v = V && V[r.tk], say = V ? (v && v.length ? v.map(function (x) { return '<span class="' + x[1] + '">' + esc(x[0]) + '</span>'; }).join('<br>') : '<small>Not in the engines\u2019 lists today</small>') : '<small>Reading\u2026</small>';
      return '<tr data-ms="' + esc(r.tk) + '"><td><a class="tk" href="/chart.html?symbol=' + encodeURIComponent(coin(r.tk) ? coin(r.tk) + 'USD' : r.tk) + '">' + esc(r.tk) + '</a></td>' + td(num(r.sh)) + td(usd(r.pr)) + td(r.price ? usd(r.price) : '<small>no price</small>') + td(pct(r.day), cls(r.day)) + td(usd(r.val)) + td(r.part == null ? '\u2014' : (r.part * 100).toFixed(1) + '%') + td(r.gain == null ? '\u2014' : pct(r.gain * 100) + (r.won == null ? '' : '<br><small>' + usd(r.won, true) + '</small>'), cls(r.gain)) + '<td>' + say + '</td><td><button type="button" data-ms-del="' + esc(r.tk) + '" title="Take ' + esc(r.tk) + ' out" aria-label="Take ' + esc(r.tk) + ' out">\u00d7</button></td></tr>';
    }).join('') + '</tbody></table></div>';
  }
  function line(w) { if (!w.rows.length) return ''; var n = w.rows.length, s = n === 1 ? '1 holding' : n + ' holdings'; if (w.total) s += ', worth ' + usd(w.total); if (w.won != null && w.cost) s += ', ' + usd(w.won, true) + ' (' + pct(100 * w.won / w.cost) + ') since you bought'; return s + '.'; }

  function mount(win, host) {
    if (!host || host.getAttribute('data-ms-on')) return null; host.setAttribute('data-ms-on', VERSION);
    var d = win.document, st = { store: null, q: {}, spy: null, V: null, asked: '' };
    function get(k) { try { return win.localStorage.getItem(k); } catch (e) { return null; } }
    function set(k, v) { try { win.localStorage.setItem(k, v); return true; } catch (e) { return false; } }
    function push() { if (win.__jhUserSync) win.__jhUserSync.push(); }
    function load() {
      var j = join(read(get(STORE)), rowsOf(parse(get(OLD))), get(DONE) === '1', 2 + Math.floor(Math.random() * 900)); st.store = j.store || { v: 1, ts: 0, rows: [] };
      if (st.store.ts === null) st.store.ts = Date.now(); if (j.save) set(STORE, JSON.stringify(st.store)); if (j.done) set(DONE, '1'); if (j.save) push();
    }
    function save(rows) { st.store = { v: 1, ts: Date.now(), rows: rowsOf(rows) }; set(STORE, JSON.stringify(st.store)); set(DONE, '1'); push(); draw(); prices(); }
    host.innerHTML = '<h2>Shares I hold <span class="sub" data-ms-line></span></h2><div class="po-bar" data-jh-chrome><input type="text" data-ms-in="tk" placeholder="Ticker" size="9" maxlength="14" aria-label="Ticker"><input type="text" inputmode="decimal" data-ms-in="sh" placeholder="Shares" size="9" aria-label="Number of shares"><input type="text" inputmode="decimal" data-ms-in="pr" placeholder="Average cost" size="12" aria-label="Average cost a share"><button type="button" data-ms-add>Add</button><button type="button" class="main" data-ms-use hidden>Use these as my mix</button><span data-ms-msg role="status"></span></div><div data-ms-body></div><p class="po-note">Type a ticker again to change its shares or cost. The list stays on this device and, when you are signed in, in your private account.</p>';
    var $ = function (s) { return host.querySelector(s); }, say = function (t) { $('[data-ms-msg]').textContent = t; };
    function draw() {
      var R = st.store.rows, w = worth(R, st.q); $('[data-ms-use]').hidden = !R.length; $('[data-ms-line]').textContent = line(w);
      $('[data-ms-body]').innerHTML = R.length ? table(w, st.spy, st.V) : '<div class="po-empty">Nothing here yet. Add a ticker, and the shares and cost if you want to see what it is worth.</div>';
      host.setAttribute('data-ms-ready', String(R.length));
    }
    function json(u) { return win.fetch(u).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }); }
    function yahoo(t, s) { return json(PX + '/yf-ohlc?symbol=' + encodeURIComponent(s) + '&range=1mo&interval=1d').then(function (j) { var b = ((j && j.bars) || []).filter(function (x) { return +x.close > 0; }), a = b[b.length - 1], p = b[b.length - 2]; if (a) st.q[t] = { price: +a.close, changePct: p ? (a.close / p.close - 1) * 100 : null }; }).catch(function () { }); }
    function prices() {
      var R = st.store.rows.map(function (r) { return r.tk; }), key = R.slice().sort().join(','); if (!R.length || key === st.asked) return; st.asked = key;
      var stocks = R.filter(function (t) { return !coin(t); });
      json(PX + '/quotes?tickers=' + encodeURIComponent(['SPY'].concat(stocks.filter(function (t) { return t !== 'SPY'; })).slice(0, 60).join(','))).then(function (j) { var T = (j && j.tickers) || {}; st.spy = T.SPY || st.spy; stocks.forEach(function (t) { if (T[t] && T[t].price > 0) st.q[t] = T[t]; }); }).catch(function () { }).then(function () {
        draw(); return Promise.all(R.filter(function (t) { return !st.q[t]; }).slice(0, 20).map(function (t) { return yahoo(t, coin(t) ? coin(t) + '-USD' : t.replace(/\./g, '-')); }));
      }).then(function () { draw(); if (!st.V) opinions(); });
    }
    function opinions() { var f = function (p) { return json(PX + '/' + p + '?t=' + Math.floor(Date.now() / 6e5)).catch(function () { return null; }); }; Promise.all([f('data/opportunities.json'), f('data/capital-flow.json')]).then(function (a) { st.V = views({ opp: a[0], flow: a[1] }); draw(); }); }
    function add() { var v = function (n) { return $('[data-ms-in="' + n + '"]').value; }, rows = put(st.store.rows, v('tk'), v('sh'), v('pr')); if (!rows) { say('Type a ticker first, for example NVDA.'); $('[data-ms-in="tk"]').focus(); return; } var t = tick(v('tk')), had = st.store.rows.some(function (r) { return r.tk === t; }); ['tk', 'sh', 'pr'].forEach(function (n) { $('[data-ms-in="' + n + '"]').value = ''; }); say(t + (had ? ' changed.' : ' added.')); save(rows); }
    /* his holdings as a saved mix of the page above: that page reads its store again on this event */
    function use() {
      var o = parse(get(MIX)) || {}, w = worth(st.store.rows, st.q), left = w.rows.filter(function (r) { return w.total && !r.part; }).map(function (r) { return r.tk; }); if (!o.books || typeof o.books !== 'object') o.books = {}; o.v = 1; o.books[BOOK] = weights(w); o.name = BOOK; o.ts = Date.now(); if (w.total) o.amount = Math.round(w.total);
      if (!set(MIX, JSON.stringify(o))) return; win.dispatchEvent(new win.CustomEvent('jh-usersync', { detail: { key: 'folio' } })); push(); say('Saved as the mix \u201C' + BOOK + '\u201D.' + (left.length ? ' Left out, no shares or price: ' + left.join(', ') + '.' : '')); var m = d.getElementById('s-mine'); if (m && m.scrollIntoView) m.scrollIntoView({ block: 'start' });
    }
    host.addEventListener('click', function (e) { var b = e.target.closest && e.target.closest('button'); if (!b) return; if (b.hasAttribute('data-ms-add')) add(); else if (b.hasAttribute('data-ms-use')) use(); else if (b.hasAttribute('data-ms-del')) { var t = b.getAttribute('data-ms-del'); say(t + ' taken out.'); save(st.store.rows.filter(function (r) { return r.tk !== t; })); } });
    host.addEventListener('keydown', function (e) { if (e.key === 'Enter' && e.target.hasAttribute('data-ms-in')) { e.preventDefault(); add(); } });
    win.addEventListener('jh-usersync', function (e) { if (e.detail && e.detail.key === 'shares') { load(); draw(); prices(); } });
    load();
    /* /portfolio-engine.html?add=NVDA, from the menu on a ticker */
    try { var want = tick(new URLSearchParams(win.location.search).get('add')); if (want) { if (!st.store.rows.some(function (r) { return r.tk === want; })) { save(put(st.store.rows, want, null, null)); say(want + ' added.'); } host.scrollIntoView({ block: 'start' }); } } catch (e) { }
    draw(); prices(); return st;
  }
  return { VERSION: VERSION, STORE: STORE, OLD: OLD, rowsOf: rowsOf, read: read, union: union, join: join, put: put, coin: coin, worth: worth, weights: weights, views: views, table: table, line: line, mount: mount };
});
