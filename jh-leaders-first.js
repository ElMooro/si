/* jh-leaders-first.js - the S&P 500 first, then the industry leaders largest first, in every table of stocks.
   Khalid, 2026-12-12: "Always i want the leaders at the top of tables and sp500 at top in every data sorted out."
   Same rule as the tearsheet kit 1.8.0 (2026-11-23), now on every page that loads jh-engine-pages.js:
   - a row whose first cells name the S&P 500 (S&P 500, SPX, ^GSPC, SPY ...) goes to the top of any table;
   - in a table of stocks: the industry leaders (data/stock-order.json, written by justhodl-leaders) largest first,
     then every other stock by market value, then rows the index does not know in the page's own order;
   - nothing leaves a table and no figure changes; a bar above each table of stocks shows the S&P 500's own moves and
     switches between "Leaders first" and "The page's own order" (localStorage jh-stock-order, shared with the kit);
   - a column the reader clicks wins for that table; watchlists, tables a desk already arranges (its own order buttons)
     and the tearsheet kit's tables are left alone. Pure ASCII; non-ASCII characters are \u escapes. */
(function (w, d) {
  'use strict';
  if (w.__jhLeadersFirst) return;
  var VERSION = '1.0.0';
  var KEY = 'jh-stock-order', CACHE = 'jh-stock-order-index-v1', DOC = '/data/stock-order.json', MAX_ROWS = 6000;
  var SPX = /^(S&P\s?500|S&P500|SPX|\^GSPC|\^SPX|SPY|SP500|US500)(\b|$)/i;
  var TICK = /^\$?([A-Z][A-Z0-9]{0,5}(?:[.\-\/][A-Z0-9]{1,2})?)(?=$|[\s\u00a0,:;*()\u2022\u00b7|])/;
  var PAREN = /\(([A-Z][A-Z0-9]{0,5}(?:[.\-][A-Z]{1,2})?)\)/;
  var SKIP_PAGE = /^\/(chart|chart-pro|workspace|settings|index|portfolio|watchlist)(\.html)?$/;
  var SKIP_NEAR = '[data-jts-order],[data-ld-order],[data-sc-order],[data-stock-order],[data-jh-own-order]';
  var SKIP_HOST = /watch|portfolio|alert|basket|my-list|editor/i;
  var idx = null, asked = false, seq = 0, mo = null, timer = 0, busy = false;
  var api = w.__jhLeadersFirst = { version: VERSION, tables: [], ticker: tickerOf, isSpx: isSpx, order: order, mode: mode, set: set, index: function () { return idx; }, scan: scan };

  function mode() { try { return localStorage.getItem(KEY) === 'engine' ? 'engine' : 'priority'; } catch (e) { return 'priority'; } }
  function set(m) {
    try { localStorage.setItem(KEY, m === 'engine' ? 'engine' : 'priority'); } catch (e) { /* private mode */ }
    try { w.dispatchEvent(new CustomEvent('jh:stock-order', { detail: { mode: mode() } })); } catch (e) { /* old browser */ }
    scan(true);
  }
  function canon(t) { return String(t || '').toUpperCase().replace(/[\-\/]/g, '.'); }
  function first(el) { return String((el && (el.innerText || el.textContent)) || '').replace(/^\s+/, '').split('\n')[0].trim(); }
  function isSpx(text) { return SPX.test(String(text || '').trim()); }
  function tickerOf(text) {
    var s = String(text || '').trim(), a = TICK.exec(s), b = PAREN.exec(s), ta = a ? canon(a[1]) : null, tb = b ? canon(b[1]) : null;
    var known = function (t) { return !!(t && idx && (idx.caps[t] != null || idx.lead[t])); };
    if (known(ta)) return ta;
    if (known(tb)) return tb;
    return tb || ta;
  }

  // --- the index: localStorage copy kept 12 hours, else one fetch -------------------------------------------------
  function prep(doc) {
    if (!doc || !doc.caps_musd) return null;
    var caps = {}, lead = {}, k;
    for (k in doc.caps_musd) if (Object.prototype.hasOwnProperty.call(doc.caps_musd, k)) caps[canon(k)] = doc.caps_musd[k];
    (doc.leaders || []).forEach(function (t, i) { lead[canon(t)] = i + 1; });
    return { caps: caps, lead: lead, bench: doc.benchmark || null, asOf: doc.as_of || null, n: (doc.leaders || []).length };
  }
  function load() {
    if (idx || asked) return;
    try {
      var c = JSON.parse(localStorage.getItem(CACHE) || 'null');
      if (c && c.doc && Date.now() - c.t < 12 * 3600e3) { idx = prep(c.doc); if (idx) return; }
    } catch (e) { /* bad copy */ }
    asked = true;
    if (!w.fetch) return;
    w.fetch(DOC, { cache: 'no-cache' }).then(function (r) { return r.ok ? r.json() : null; }).then(function (doc) {
      var p = prep(doc);
      if (!p) return;
      idx = p;
      try { localStorage.setItem(CACHE, JSON.stringify({ t: Date.now(), doc: doc })); } catch (e) { /* full */ }
      scan(true);
    }).catch(function () { /* the tables keep their order */ });
  }

  // --- which tables ------------------------------------------------------------------------------------------------
  function bodyOf(t) {
    var best = null;
    for (var i = 0; i < t.tBodies.length; i++) if (!best || t.tBodies[i].rows.length > best.rows.length) best = t.tBodies[i];
    return best;
  }
  function leftAlone(t) {
    if (t.__jhlfOff) return true;
    if (t.closest('.jts,.jts-t,[data-jts],#jh-tearsheet,[data-jh-own-order],[contenteditable="true"]')) return true;
    var n = t;
    for (var k = 0; k < 4 && n; k++) {
      if (n.id && SKIP_HOST.test(n.id)) return true;
      if (typeof n.className === 'string' && SKIP_HOST.test(n.className)) return true;
      if (n.querySelector && n !== t && n.querySelector(SKIP_NEAR)) return true;
      n = n.parentElement;
    }
    return false;
  }
  function rowsOf(tb) {
    var out = [];
    for (var i = 0; i < tb.rows.length; i++) {
      var r = tb.rows[i];
      if (r.parentNode !== tb) continue;
      out.push(r);
    }
    return out;
  }
  function plain(rows) {
    // a table with detail rows, row groups or draggable rows keeps its order: moving rows would break them apart
    var n = 0;
    for (var i = 0; i < rows.length; i++) {
      var r = rows[i];
      if (r.draggable || r.getAttribute('draggable') === 'true') return false;
      for (var j = 0; j < r.cells.length; j++) if (r.cells[j].rowSpan > 1) return false;
      if (r.cells.length > n) n = r.cells.length;
    }
    if (n < 2) return false;
    for (i = 0; i < rows.length; i++) if (rows[i].cells.length === 1 && n > 2 && rows[i].cells[0].colSpan > 1 && first(rows[i])) return false;
    return true;
  }
  function tickerCol(rows) {
    if (!idx) return -1;
    var best = -1, bestN = 0, look = rows.slice(0, 80);
    for (var c = 0; c < 3; c++) {
      var n = 0, seen = 0;
      look.forEach(function (r) {
        var cell = r.cells[c];
        if (!cell) return;
        var t = tickerOf(first(cell));
        if (!t || isSpx(first(cell))) return;
        seen++;
        if (idx.caps[t] != null || idx.lead[t]) n++;
      });
      if (n > bestN && n >= Math.min(3, look.length) && n >= 0.5 * seen) { best = c; bestN = n; }
    }
    return best;
  }

  // --- the order ---------------------------------------------------------------------------------------------------
  function spxRow(r) { return isSpx(first(r.cells[0])) || (r.cells[1] && isSpx(first(r.cells[1]))); }
  function order(rows, col, m) {
    var keyed = rows.map(function (r, i) {
      var g = 3, cap = 0, t = null;
      if (spxRow(r)) g = 0;
      else if (col >= 0 && m === 'priority' && idx) {
        t = tickerOf(first(r.cells[col]));
        if (t && idx.lead[t]) { g = 1; cap = idx.caps[t] || 0; }
        else if (t && idx.caps[t] != null) { g = 2; cap = idx.caps[t]; }
      }
      return { r: r, g: g, cap: cap, i: r.__jhlfI != null ? r.__jhlfI : i };
    });
    keyed.sort(function (a, b) { return a.g - b.g || (a.g === 1 || a.g === 2 ? b.cap - a.cap : 0) || a.i - b.i; });
    return keyed.map(function (x) { return x.r; });
  }

  // --- the bar above a table of stocks -----------------------------------------------------------------------------
  function pct(v) { return v == null || isNaN(v) ? '\u2014' : (v > 0 ? '+' : v < 0 ? '\u2212' : '') + Math.abs(v).toFixed(2) + '%'; }
  function benchText() {
    var b = idx && idx.bench;
    if (!b || !b.h) return 'S&P 500';
    var s = 'S&P 500 (' + (b.ticker || 'SPY') + ')' + (b.px != null ? ' ' + Number(b.px).toFixed(2) : '');
    return s + ' \u00b7 day ' + pct(b.h.d) + ' \u00b7 week ' + pct(b.h.w) + ' \u00b7 month ' + pct(b.h.m) + ' \u00b7 quarter ' + pct(b.h.q) + ' \u00b7 year ' + pct(b.h.y) + (b.as_of ? ' \u00b7 ' + b.as_of : '');
  }
  function holder(t) {
    // the table's own box when the box holds nothing else (a scroll wrapper), so the bar sits outside the scroll
    var n = t;
    while (n.parentElement && n.parentElement.children.length === 1 && n.parentElement !== d.body && !/^(TD|TH|LI)$/.test(n.parentElement.tagName)) n = n.parentElement;
    return n;
  }
  function bar(t, info) {
    var h = holder(t), b = t.__jhlfBar;
    if (!b || !b.isConnected) {
      b = d.createElement('div');
      b.className = 'jhlf-bar';
      b.setAttribute('data-jh-chrome', '');
      b.style.cssText = 'display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;margin:0 0 6px;font-size:11px;line-height:1.5;color:var(--jh-text-2,var(--muted,#8a836f))';
      b.innerHTML = '<span class="jhlf-spx" style="font-variant-numeric:tabular-nums"></span><span style="flex:1"></span>' +
        '<button type="button" data-jhlf="priority" style="font:inherit;cursor:pointer;border-radius:999px;padding:1px 9px;border:1px solid currentColor;background:transparent;color:inherit" title="S&P 500 first, then the industry leaders largest first, then every other stock by market value. Nothing is left out.">Leaders first</button>' +
        '<button type="button" data-jhlf="engine" style="font:inherit;cursor:pointer;border-radius:999px;padding:1px 9px;border:1px solid currentColor;background:transparent;color:inherit" title="The order this page ranks the table in (the S&P 500 stays on top).">The page\u2019s own order</button>' +
        '<span class="jhlf-own" hidden style="opacity:.85">Ranked by the column you clicked</span>';
      b.addEventListener('click', function (e) {
        var x = e.target && e.target.closest ? e.target.closest('[data-jhlf]') : null;
        if (!x) return;
        t.__jhlfOwn = false;
        set(x.getAttribute('data-jhlf'));
      });
      if (h.parentNode) h.parentNode.insertBefore(b, h);
      t.__jhlfBar = b;
    }
    var m = mode();
    b.querySelector('.jhlf-spx').textContent = benchText();
    [].forEach.call(b.querySelectorAll('[data-jhlf]'), function (x) {
      var on = !t.__jhlfOwn && x.getAttribute('data-jhlf') === m;
      x.setAttribute('aria-pressed', on ? 'true' : 'false');
      x.style.fontWeight = on ? '600' : '400';
      x.style.opacity = on ? '1' : '.7';
    });
    b.querySelector('.jhlf-own').hidden = !t.__jhlfOwn;
    b.title = info;
  }

  // --- apply -------------------------------------------------------------------------------------------------------
  function watchHead(t) {
    if (t.__jhlfHead) return;
    t.__jhlfHead = 1;
    var head = t.tHead || (t.rows[0] && t.rows[0].parentNode !== bodyOf(t) ? t.rows[0] : null);
    if (!head) return;
    head.addEventListener('click', function (e) {
      var th = e.target && e.target.closest ? e.target.closest('th,td') : null;
      if (!th) return;
      t.__jhlfOwn = true;   // the page's own sort runs; this table is now the reader's
      if (t.__jhlfBar) bar(t, t.__jhlfBar.title);
    }, true);
  }
  function apply(t) {
    if (leftAlone(t)) return null;
    var tb = bodyOf(t);
    if (!tb) return null;
    var rows = rowsOf(tb);
    if (rows.length < 2 || rows.length > MAX_ROWS || !plain(rows)) return null;
    var max = -1;
    rows.forEach(function (r) { if (r.__jhlfI != null && r.__jhlfI > max) max = r.__jhlfI; });
    // rows a page drew since the last look keep the page's order among themselves (a redraw is a new order)
    var fresh = rows.filter(function (r) { return r.__jhlfI == null; });
    if (fresh.length === rows.length) rows.forEach(function (r, i) { r.__jhlfI = i; });
    else fresh.forEach(function (r) { r.__jhlfI = ++max; });
    var col = tickerCol(rows), hasSpx = rows.some(spxRow);
    if (col < 0 && !hasSpx) return null;
    watchHead(t);
    if (t.__jhlfOwn) { if (col >= 0) bar(t, 'Ranked by the column you clicked'); return { col: col, own: true }; }
    var m = mode(), want = order(rows, col, m), moved = false;
    for (var i = 0; i < want.length; i++) if (want[i] !== rows[i]) { moved = true; break; }
    if (moved) {
      var frag = d.createDocumentFragment();
      want.forEach(function (r) { frag.appendChild(r); });
      tb.appendChild(frag);
    }
    if (col >= 0) bar(t, (m === 'priority' ? 'Leaders first' : 'The page\u2019s own order') + (idx && idx.asOf ? ' \u00b7 market values as of ' + idx.asOf : ''));
    return { col: col, spx: hasSpx, moved: moved, rows: rows.length };
  }
  function scan(now) {
    if (busy) return;
    if (!now) {   // wait for a quiet moment, but never more than 1.5 s on a page that redraws all the time
      var t0 = scan.t0 || (scan.t0 = Date.now());
      clearTimeout(timer);
      timer = setTimeout(function () { scan(true); }, Date.now() - t0 > 1500 ? 0 : 350);
      return;
    }
    scan.t0 = 0;
    busy = true;
    if (mo) mo.disconnect();
    var out = [];
    try {
      [].forEach.call(d.querySelectorAll('table'), function (t) {
        var res = null;
        try { res = apply(t); } catch (e) { t.__jhlfOff = true; }
        if (res) out.push(res);
      });
      api.tables = out;
      seq++;
    } finally {
      busy = false;
      if (mo) mo.observe(d.body, { childList: true, subtree: true });
    }
  }
  function start() {
    var path = String(w.location && w.location.pathname || '/').replace(/\/+$/, '') || '/';
    if (SKIP_PAGE.test(path) || path === '/') return;
    load();
    scan(true);
    if (w.MutationObserver && d.body) {
      mo = new MutationObserver(function (list) {
        for (var i = 0; i < list.length; i++) {
          var t = list[i].target;
          if (t && t.closest && t.closest('.jhlf-bar')) continue;
          scan(false);
          return;
        }
      });
      mo.observe(d.body, { childList: true, subtree: true });
    }
    w.addEventListener('jh:stock-order', function () { scan(false); });
    w.addEventListener('storage', function (e) { if (e.key === KEY) scan(false); });
  }
  if (d.readyState === 'loading') d.addEventListener('DOMContentLoaded', start); else start();
})(window, document);
