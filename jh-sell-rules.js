/* jh-sell-rules.js 1.0.0 - when to sell (sell.html) and the sell chip beside every pick on other pages.

   Khalid, 2026-12-17: "And also we should add stratgies about when to sell not only when to buy".

   Reads what justhodl-sell-rules writes after the close: data/sell-rules.json (19 sell rules tested on every buy since
   1996 across stocks, funds, indexes, bonds, commodities, currencies and coins, against holding twelve months) and
   data/sell-signals.json (which rules fire today on every symbol: Sell, Watch or Hold, why, and the levels to watch).

   window.JHSellRules: pure helpers (also run by tests/sell-rules.test.js under node) and mount(window) for sell.html.
   window.JHSell: for any page that lists picks. JHSell.load() then JHSell.decorate(root) puts a sell chip into every
   element with data-sell-t="TICKER"; JHSell.get(t) gives the row; JHSell.chip(t) the chip's HTML. */
(function (root, factory) {
  var api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else {
    root.JHSellRules = api; root.JHSell = api.client(root);
    var me = root.document && root.document.currentScript, auto = me && me.getAttribute('data-sell-auto');
    if (auto != null) {
      var go = function () { root.JHSell.auto(auto || 'tr[data-s]'); };
      if (root.document.readyState === 'loading') root.document.addEventListener('DOMContentLoaded', go); else go();
    }
  }
})(typeof window === 'object' ? window : this, function () {
  'use strict';
  var VERSION = '1.0.0';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var CLASS_ORDER = ['stock', 'fund', 'index', 'bond', 'commodity', 'currency', 'crypto'];
  var VCOLOR = { Sell: '#e07a6a', Watch: '#F0B429', Hold: '#5cc8a8' };
  var GCOLOR = { works: '#5cc8a8', mixed: '#F0B429', hurts: '#e07a6a', untested: '#6a6455' };
  var GWORD = { works: 'works', mixed: 'mixed', hurts: 'hurts', untested: 'too few' };

  // ------------------------------------------------------------------ pure helpers
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function pct(v, d) { return v == null || !isFinite(v) ? '—' : (v * 100).toFixed(d == null ? 1 : d) + '%'; }
  function spct(v, d) { return v == null || !isFinite(v) ? '—' : (v > 0 ? '+' : '') + (v * 100).toFixed(d == null ? 1 : d) + '%'; }
  function pts(v, d) { return v == null || !isFinite(v) ? '—' : (v > 0 ? '+' : '') + (v * 100).toFixed(d == null ? 1 : d) + ' pts'; }
  function px(v) {
    if (v == null || !isFinite(v)) return '—';
    var a = Math.abs(v);
    return v.toLocaleString('en-US', { maximumFractionDigits: a >= 1000 ? 0 : a >= 10 ? 2 : 4, minimumFractionDigits: a >= 1000 ? 0 : 2 });
  }
  function big(v) {
    if (v == null || !isFinite(v)) return '—';
    if (v >= 1e12) return '$' + (v / 1e12).toFixed(2) + 'T';
    if (v >= 1e9) return '$' + (v / 1e9).toFixed(1) + 'B';
    if (v >= 1e6) return '$' + (v / 1e6).toFixed(0) + 'M';
    return '$' + Math.round(v).toLocaleString('en-US');
  }
  /* Reward for the risk gained over holding: the rule's average result over its worst 5%, less holding's. */
  function edge(s) { return s && s.rr != null && s.rr_hold != null ? s.rr - s.rr_hold : null; }
  /* rules ranked best first for one set ('picks' or 'all') and asset class ('all' or a class id) */
  function rankRules(doc, set, cls) {
    var out = [];
    (doc.rules || []).forEach(function (r) {
      var rec = (doc.records || {})[r.id]; if (!rec) return;
      var s = cls === 'all' ? (rec.all || {})[set] : ((rec.by_class || {})[cls] || {})[set];
      var g = cls === 'all' ? rec.verdict[set === 'picks' ? 'all' : 'all_every'] : rec.verdict[cls];
      out.push({ id: r.id, name: r.name, family: r.family, how: r.how, src: r.src, s: s || null, grade: g || 'untested', edge: edge(s) });
    });
    out.sort(function (a, b) { return (b.edge == null ? -1e9 : b.edge) - (a.edge == null ? -1e9 : a.edge); });
    return out;
  }
  /* each entry year's gain over holding: metric 'mean' (average result) or 'cvar' (worst 5%) */
  function yearEdges(rec, set, metric) {
    return (((rec || {}).years || {})[set] || []).map(function (y) {
      var e = metric === 'cvar' ? (y[4] - y[5]) : (y[2] - y[3]);
      return { y: y[0], n: y[1], e: isFinite(e) ? e : null };
    });
  }
  /* change on a year: this year's gain less last year's (turns in what the rule adds) */
  function yoy(list) {
    return list.map(function (p, i) { var q = list[i - 1]; return { y: p.y, n: p.n, e: q && p.e != null && q.e != null ? p.e - q.e : null }; });
  }
  function breadth(rows) {
    var c = { Sell: 0, Watch: 0, Hold: 0 };
    rows.forEach(function (r) { if (r.sp && c[r.v] != null) c[r.v]++; });
    return c;
  }
  /* signals in order: S&P 500 fund first, then largest first; filters by class, verdict and text */
  function filterRows(rows, f) {
    f = f || {};
    var q = String(f.q || '').trim().toUpperCase();
    var out = rows.filter(function (r) {
      if (f.cls && f.cls !== 'all' && r.cls !== f.cls) return false;
      if (f.v && f.v !== 'all' && r.v !== f.v) return false;
      if (f.picks && !r.pick) return false;
      if (q && String(r.t).toUpperCase().indexOf(q) < 0 && String(r.n || '').toUpperCase().indexOf(q) < 0) return false;
      return true;
    });
    out.sort(function (a, b) {
      if ((a.t === 'SPY') !== (b.t === 'SPY')) return a.t === 'SPY' ? -1 : 1;
      if (f.sort === 'sell') { var o = { Sell: 0, Watch: 1, Hold: 2 }; if (o[a.v] !== o[b.v]) return o[a.v] - o[b.v]; }
      return (b.mc || 0) - (a.mc || 0) || (a.t < b.t ? -1 : 1);
    });
    return out;
  }
  /* classes where fewer than two rules worked in the test can never read Sell: say so, or a Hold there looks like a clean bill */
  function cannotSell(doc, name) {
    if (!doc || !doc.can_sell) return '';
    var no = CLASS_ORDER.filter(function (c) { return doc.can_sell[c] === false; });
    if (!no.length) return '';
    var w = no.map(function (c) { return esc(String(name ? name(c) : c).toLowerCase()); });
    return '<b>Sell cannot appear for ' + (w.length > 1 ? w.slice(0, -1).join(', ') + ' or ' + w[w.length - 1] : w[0]) + '</b>, because fewer than two rules beat holding there in the test. The most those can read is Watch. ';
  }
  function chipHtml(row, names, brief) {
    if (!row || !row.v) return '';
    var tip = row.v + (row.why ? ' (' + row.why + ')' : '') + ((row.fire || []).length ? ': ' + row.fire.map(function (id) { return (names && names[id]) || id; }).join(', ') : ': no rule fires');
    return '<span class="jh-sell-chip" title="' + esc(tip) + '" style="display:inline-block;font:600 10px/1.4 ui-monospace,Menlo,Consolas,monospace;padding:0 6px;border-radius:9px;border:1px solid ' + VCOLOR[row.v] + ';color:' + VCOLOR[row.v] + ';margin-left:6px;white-space:nowrap">' + esc(row.v === 'Hold' || brief ? row.v : row.v + (row.why ? ' · ' + row.why : '')) + '</span>';
  }

  // ------------------------------------------------------------------ for other pages: window.JHSell
  function client(win) {
    var rows = null, names = {}, pending = null;
    function load() {
      if (pending) return pending;
      var base = win.location && /justhodl\.ai$/.test(win.location.hostname) ? '' : 'https://justhodl.ai';
      function one(b) { return win.fetch(b + '/data/sell-signals.json?t=' + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
      pending = one(base).catch(function () { return one(PX); }).then(function (d) {
        rows = {}; (d.rules || []).forEach(function (r) { names[r.id] = r.name; });
        (d.rows || []).forEach(function (r) { rows[r.t] = r; });
        return d;
      }).catch(function () { rows = {}; return null; });
      return pending;
    }
    function key(t) { return String(t || '').trim().toUpperCase().replace(/\./g, '-').replace(/^BTC$/, 'BTCUSD').replace(/^ETH$/, 'ETHUSD'); }
    return {
      version: VERSION, load: load,
      get: function (t) { return rows ? rows[key(t)] || null : null; },
      chip: function (t) { return rows ? chipHtml(rows[key(t)], names) : ''; },
      decorate: function (root) {
        return load().then(function () {
          var els = (root || win.document).querySelectorAll('[data-sell-t]');
          Array.prototype.forEach.call(els, function (el) {
            var r = rows[key(el.getAttribute('data-sell-t'))];
            var old = el.querySelector('.jh-sell-chip'); if (old) old.remove();
            if (r) el.insertAdjacentHTML('beforeend', chipHtml(r, names));
          });
          return els.length;
        });
      },
      // Pages that list picks load this script with data-sell-auto="<rows selector>": every matching row gets a chip
      // after the ticker in its first cell (the row's data-s, else the bold text of that cell), and again whenever
      // the page redraws. Rows whose ticker has no signal are left alone.
      auto: function (sel) {
        sel = sel || 'tr';
        var doc = win.document, busy = false, timer = null;
        function tickerOf(tr) {
          var t = tr.getAttribute('data-sell-t') || tr.getAttribute('data-s');
          var cell = tr.querySelector('th, td');
          if (!t && cell) { var b = cell.querySelector('b'); t = b ? b.textContent : ''; }
          return { t: t, cell: cell };
        }
        function run() {
          if (!rows) return;
          busy = true;
          var n = 0;
          Array.prototype.forEach.call(doc.querySelectorAll(sel), function (tr) {
            var x = tickerOf(tr);
            if (!x.cell || !x.t) return;
            var r = rows[key(x.t)], old = x.cell.querySelector('.jh-sell-chip');
            if (old && old.getAttribute('data-for') === (r ? r.t + r.v : '')) return;
            if (old) old.remove();
            if (!r) return;
            var at = x.cell.querySelector('b') || x.cell;
            at.insertAdjacentHTML(at === x.cell ? 'beforeend' : 'afterend', chipHtml(r, names, true).replace('<span ', '<span data-for="' + esc(r.t + r.v) + '" '));
            n++;
          });
          busy = false;
          return n;
        }
        return load().then(function () {
          run();
          if (win.MutationObserver) {
            new win.MutationObserver(function () {
              if (busy) return;
              clearTimeout(timer); timer = setTimeout(run, 250);
            }).observe(doc.body, { childList: true, subtree: true });
          }
          return true;
        });
      }
    };
  }

  // ------------------------------------------------------------------ charts
  function yearChart(lines, o) {
    o = o || {};
    var W = 1100, H = 280, L = 62, Rr = 12, T = 12, B = 26, xs = [], ys = [];
    lines.forEach(function (s) { s.pts.forEach(function (p) { if (p.e != null) { xs.push(p.y); ys.push(p.e); } }); });
    if (!xs.length) return '<p class="ps-note">No years yet.</p>';
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min(0, Math.min.apply(null, ys)), y1 = Math.max(0, Math.max.apply(null, ys));
    var pad = (y1 - y0) * 0.06 || 0.01; y0 -= pad; y1 += pad;
    var X = function (y) { return L + (y - x0) / ((x1 - x0) || 1) * (W - L - Rr); }, Y = function (v) { return T + (y1 - v) / (y1 - y0) * (H - T - B); };
    var g = '', i;
    for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(pts(v, 0)) + '</text>'; }
    g += '<line x1="' + L + '" x2="' + (W - Rr) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#8a836f"/>';
    for (var y = x0; y <= x1; y++) if ((y - x0) % (x1 - x0 > 20 ? 3 : 2) === 0 || y === x1) g += '<text class="ps-ax" x="' + X(y).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="middle">' + y + '</text>';
    lines.forEach(function (s) {
      var d = '', on = false;
      s.pts.forEach(function (p) { if (p.e == null) { on = false; return; } d += (on ? 'L' : 'M') + X(p.y).toFixed(1) + ',' + Y(p.e).toFixed(1); on = true; });
      g += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (s.width || 1.7) + '"' + (s.dash ? ' stroke-dasharray="4 3"' : '') + '/>';
      s.pts.forEach(function (p) { if (p.e != null) g += '<circle cx="' + X(p.y).toFixed(1) + '" cy="' + Y(p.e).toFixed(1) + '" r="2.4" fill="' + s.color + '"/>'; });
    });
    return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" data-x0="' + x0 + '" data-x1="' + x1 + '" data-l="' + L + '" data-r="' + Rr + '" data-w="' + W + '" role="img" aria-label="' + esc(o.label || 'gain over holding by year') + '">' + g + '<line class="sr-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="#8a836f" stroke-dasharray="2 3" style="display:none"/></svg>';
  }
  function heat(v, span) {
    if (v == null || !isFinite(v)) return '#1b1912';
    var t = Math.max(-1, Math.min(1, v / (span || 0.3)));
    return t < 0 ? 'rgba(224,122,106,' + (0.18 + 0.75 * -t).toFixed(3) + ')' : 'rgba(92,200,168,' + (0.18 + 0.75 * t).toFixed(3) + ')';
  }
  var PALETTE = ['#F0B429', '#5cc8a8', '#7aa7e0', '#c792ea', '#e07a6a', '#e8e2d4'];

  // ------------------------------------------------------------------ the page
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var R = null, S = null, st = { set: 'picks', cls: 'all', metric: 'mean', yoy: false, pick: null, f: { cls: 'all', v: 'all', q: '', sort: 'size', picks: false }, shown: 120 };
    function gj(p) {
      function one(base) { return win.fetch(base + '/' + p + '?t=' + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
      return one(win.location && /justhodl\.ai$/.test(win.location.hostname) ? '' : 'https://justhodl.ai').catch(function () { return one(PX); });
    }
    function btns(id, items, cur, fn) {
      var el = $(id); if (!el) return;
      el.innerHTML = items.map(function (it) { return '<button type="button" class="ps-btn" data-k="' + esc(it[0]) + '" aria-pressed="' + (it[0] === cur) + '">' + esc(it[1]) + '</button>'; }).join('');
      el.onclick = function (ev) { var b = ev.target.closest('button[data-k]'); if (b) fn(b.getAttribute('data-k')); };
    }
    function names() { var m = {}; (R ? R.rules : (S && S.rules) || []).forEach(function (r) { m[r.id] = r.name; }); return m; }
    function gradeChip(g) { return '<span class="ps-chip" style="color:' + (GCOLOR[g] || '#8a836f') + '">' + esc(GWORD[g] || g) + '</span>'; }
    function vChip(v) { return '<span class="ps-chip" style="color:' + VCOLOR[v] + '">' + esc(v) + '</span>'; }
    function clsName(c) { var x = ((R && R.classes) || []).filter(function (k) { return k.id === c; })[0]; return x ? x.name : c; }

    function renderNow() {
      if (!S) return;
      var spy = (S.rows || []).filter(function (r) { return r.t === 'SPY'; })[0], b = S.breadth_sp500 || breadth(S.rows || []), nm = names();
      var tot = (b.Sell + b.Watch + b.Hold) || 1, h = '';
      if (spy) {
        h += '<div class="ps-tile"><div class="ps-tl">S&amp;P 500 fund (SPY) now</div><div class="ps-tv" style="color:' + VCOLOR[spy.v] + '">' + esc(spy.v) + (spy.why ? ' · ' + esc(spy.why) : '') + '</div><div class="ps-ts">' + ((spy.fire || []).length ? 'Firing: ' + spy.fire.map(function (id) { return esc(nm[id] || id); }).join(', ') : 'No sell rule fires') + '</div></div>';
        h += '<div class="ps-tile"><div class="ps-tl">SPY levels to watch</div><div class="ps-ts">Close ' + px(spy.px) + ' on ' + esc(spy.d0) + '<br>Chandelier stop ' + px(spy.lv.chand) + ' · 200-day ' + px(spy.lv.ma200) + '<br>10-month average ' + px(spy.lv.ma10m) + ' · 20% off the high ' + px(spy.lv.trail20) + '</div></div>';
      }
      h += '<div class="ps-tile"><div class="ps-tl">S&amp;P 500 members today</div><div class="ps-tv"><span style="color:' + VCOLOR.Sell + '">' + b.Sell + '</span> / <span style="color:' + VCOLOR.Watch + '">' + b.Watch + '</span> / <span style="color:' + VCOLOR.Hold + '">' + b.Hold + '</span></div><div class="ps-ts">Sell / Watch / Hold · ' + pct(b.Sell / tot, 0) + ' of members read Sell</div></div>';
      if (R) {
        var top = rankRules(R, 'picks', 'all')[0], hold = (R.hold || {}).picks;
        if (top && hold) h += '<div class="ps-tile"><div class="ps-tl">Best rule on picks since 1996</div><div class="ps-tv" style="font-size:15px">' + esc(top.name) + '</div><div class="ps-ts">' + gradeChip(top.grade) + ' worst 5% ' + pct(top.s && top.s.cvar5) + ' against ' + pct(hold.cvar5_hold) + ' holding · average ' + spct(top.s && top.s.mean) + ' against ' + spct(hold.mean_hold) + '</div></div>';
      }
      $('sr-tiles').innerHTML = h;
      var bar = '<div style="display:flex;height:14px;border-radius:3px;overflow:hidden;margin:4px 0 2px">' + ['Sell', 'Watch', 'Hold'].map(function (k) { return '<i style="width:' + (100 * b[k] / tot).toFixed(2) + '%;background:' + VCOLOR[k] + '" title="' + k + ' ' + b[k] + '"></i>'; }).join('') + '</div>';
      $('sr-breadth').innerHTML = bar + '<p class="ps-fine">' + esc(S.verdict_rule || '') + ' Signals of ' + esc(S.as_of) + '; rules tested ' + esc((S.tested_at || '').slice(0, 10) || 'not yet') + '.</p>';
    }

    function renderBoard() {
      if (!R) { $('sr-board').innerHTML = '<p class="ps-note">The test has not run yet.</p>'; return; }
      btns('sr-set', (R.sets || []).map(function (s) { return [s.id, s.name]; }), st.set, function (k) { st.set = k; renderBoard(); renderYears(); });
      btns('sr-cls', [['all', 'All assets']].concat((R.classes || []).map(function (c) { return [c.id, c.name]; })), st.cls, function (k) { st.cls = k; renderBoard(); });
      var list = rankRules(R, st.set, st.cls), h0 = list.length && list[0].s;
      var hold = st.cls === 'all' ? (R.hold || {})[st.set] : h0;
      var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">#</th><th class="l">Sell rule</th><th class="l">Verdict</th><th>Reward for risk</th><th>vs holding</th><th>Average 12m</th><th>Worst 5%</th><th>Worst drop held</th><th>Saved on losers</th><th>Given up on winners</th><th>Win rate</th><th>Days held</th><th>Sold</th><th>Buys</th></tr></thead><tbody>';
      if (hold) h += '<tr class="ps-pin"><td class="l">—</td><td class="l">Hold all twelve months</td><td class="l"></td><td>' + (hold.rr_hold == null ? '—' : hold.rr_hold.toFixed(2)) + '</td><td></td><td>' + spct(hold.mean_hold) + '</td><td>' + pct(hold.cvar5_hold) + '</td><td>' + pct(hold.pain_hold) + '</td><td></td><td></td><td>' + pct(hold.win_hold, 0) + '</td><td>' + R.window.sessions + '</td><td></td><td>' + (hold.n || '') + '</td></tr>';
      list.forEach(function (r, i) {
        var s = r.s || {};
        h += '<tr data-rule="' + esc(r.id) + '" style="cursor:pointer"><td class="l">' + (i + 1) + '</td><td class="l" title="' + esc(r.how + ' Source: ' + r.src) + '">' + esc(r.name) + '<span class="ps-sym">' + esc(r.family) + '</span></td><td class="l">' + gradeChip(r.grade) + '</td>'
          + '<td>' + (s.rr == null ? '—' : s.rr.toFixed(2)) + '</td><td class="' + (r.edge > 0 ? 'ps-good' : r.edge < 0 ? 'ps-bad' : '') + '">' + (r.edge == null ? '—' : (r.edge > 0 ? '+' : '') + r.edge.toFixed(2)) + '</td>'
          + '<td>' + spct(s.mean) + '</td><td class="' + (s.cvar5 > s.cvar5_hold ? 'ps-good' : 'ps-bad') + '">' + pct(s.cvar5) + '</td><td>' + pct(s.pain) + '</td>'
          + '<td class="ps-good">' + pts(s.saved, 1) + '</td><td class="ps-bad">' + pts(s.given_up, 1) + '</td><td>' + pct(s.win, 0) + '</td><td>' + (s.days == null ? '—' : Math.round(s.days)) + '</td><td>' + pct(s.sold, 0) + '</td><td>' + (s.n || '—') + '</td></tr>';
      });
      $('sr-board').innerHTML = h + '</tbody></table></div>';
      $('sr-board').onclick = function (ev) { var tr = ev.target.closest('tr[data-rule]'); if (tr) { st.pick = tr.getAttribute('data-rule'); renderYears(); $('s-years').scrollIntoView({ behavior: 'smooth' }); } };
      var t = R.tally || {};
      $('sr-board-note').innerHTML = 'On the picks across all assets: <b>' + (t.works || 0) + '</b> rules worked, <b>' + (t.mixed || 0) + '</b> were mixed and <b>' + (t.hurts || 0) + '</b> hurt (did worse than holding in both halves of the history). Reward for risk is the average twelve-month result over the average of the worst 5% of results; higher is better. Click a rule for its record year by year.';
    }

    function renderYears() {
      if (!R) return;
      btns('sr-metric', [['mean', 'Average result'], ['cvar', 'Worst 5%']], st.metric, function (k) { st.metric = k; renderYears(); });
      var yb = $('sr-yoy'); yb.setAttribute('aria-pressed', String(st.yoy)); yb.onclick = function () { st.yoy = !st.yoy; renderYears(); };
      var ranked = rankRules(R, st.set, 'all'), ids = [];
      if (st.pick) ids.push(st.pick);
      ranked.forEach(function (r) { if (ids.length < 3 && ids.indexOf(r.id) < 0) ids.push(r.id); });
      if (ids.indexOf('stack_full') < 0) ids.push('stack_full');
      var nm = names();
      var lines = ids.map(function (id, i) { var e = yearEdges(R.records[id], st.set, st.metric); return { id: id, name: nm[id], color: PALETTE[i % PALETTE.length], pts: st.yoy ? yoy(e) : e, width: id === st.pick ? 2.6 : 1.7 }; });
      var el = $('sr-years');
      el.innerHTML = '<div class="ps-legend">' + lines.map(function (s) { return '<span><i style="background:' + s.color + '"></i>' + esc(s.name) + '</span>'; }).join('') + '</div>' + yearChart(lines, { label: 'each entry year: rule result less holding' });
      var svg = el.querySelector('svg'), tip = $('sr-years-tip');
      if (svg) {
        svg.addEventListener('mousemove', function (ev) {
          var box = svg.getBoundingClientRect(), W = 1100, L = 62, Rr = 12, x0 = +svg.getAttribute('data-x0'), x1 = +svg.getAttribute('data-x1');
          var y = Math.round(x0 + ((ev.clientX - box.left) / box.width * W - L) / (W - L - Rr) * (x1 - x0)); y = Math.max(x0, Math.min(x1, y));
          var cross = svg.querySelector('.sr-cross'), cx = L + (y - x0) / ((x1 - x0) || 1) * (W - L - Rr); cross.setAttribute('x1', cx); cross.setAttribute('x2', cx); cross.style.display = '';
          tip.innerHTML = '<b>' + y + '</b> buys · ' + lines.map(function (s) { var p = s.pts.filter(function (q) { return q.y === y; })[0]; return esc(s.name) + ' <b style="color:' + s.color + '">' + pts(p && p.e, 1) + '</b>' + (p ? ' (' + p.n + ')' : ''); }).join(' · ');
        });
        svg.addEventListener('mouseleave', function () { svg.querySelector('.sr-cross').style.display = 'none'; tip.innerHTML = tip.getAttribute('data-hint'); });
      }
      // the newest years first, as a table
      var r0 = R.records[ids[0]], yr = ((r0 || {}).years || {})[st.set] || [];
      var h = '<div class="ps-scroll" style="max-height:340px"><table class="ps-t"><thead><tr><th class="l">Buys in</th><th>Buys</th><th>' + esc(nm[ids[0]]) + ' average</th><th>Holding average</th><th>Gain</th><th>Worst 5%</th><th>Holding worst 5%</th><th>Gain</th></tr></thead><tbody>';
      yr.slice().reverse().forEach(function (y) {
        var a = y[2] - y[3], c = y[4] - y[5];
        h += '<tr><td class="l">' + y[0] + '</td><td>' + y[1] + '</td><td>' + spct(y[2]) + '</td><td>' + spct(y[3]) + '</td><td style="background:' + heat(a, 0.1) + '">' + pts(a) + '</td><td>' + pct(y[4]) + '</td><td>' + pct(y[5]) + '</td><td style="background:' + heat(c, 0.2) + '">' + pts(c) + '</td></tr>';
      });
      $('sr-years-table').innerHTML = h + '</tbody></table></div>';
    }

    function renderGrid() {
      if (!R) return;
      var cls = (R.classes || []).filter(function (c) { return c.trades && (c.trades.picks || c.trades.all); });
      var nm = names(), ranked = rankRules(R, 'picks', 'all');
      var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Sell rule (best first)</th>' + cls.map(function (c) { return '<th>' + esc(c.name) + '</th>'; }).join('') + '</tr></thead><tbody>';
      h += '<tr class="ps-pin"><td class="l">Buys tested (picks / every buy)</td>' + cls.map(function (c) { return '<td>' + (c.trades.picks || 0).toLocaleString('en-US') + ' / ' + (c.trades.all || 0).toLocaleString('en-US') + '</td>'; }).join('') + '</tr>';
      ranked.forEach(function (r) {
        var rec = R.records[r.id];
        h += '<tr><td class="l">' + esc(nm[r.id]) + '</td>' + cls.map(function (c) {
          var s = ((rec.by_class || {})[c.id] || {}).picks, e = edge(s), g = rec.verdict[c.id];
          return '<td style="background:' + heat(e, 0.6) + '" title="' + esc(c.name + ': ' + (GWORD[g] || g) + '; worst 5% ' + pct(s && s.cvar5) + ' vs ' + pct(s && s.cvar5_hold) + ' holding; average ' + spct(s && s.mean) + ' vs ' + spct(s && s.mean_hold)) + '">' + (e == null ? '—' : (e > 0 ? '+' : '') + e.toFixed(2)) + ' <span style="opacity:.75">' + esc((GWORD[g] || '').slice(0, 5)) + '</span></td>';
        }).join('') + '</tr>';
      });
      $('sr-grid').innerHTML = h + '</tbody></table></div>';
    }

    function renderSignals() {
      if (!S) return;
      var present = {}; (S.rows || []).forEach(function (r) { present[r.cls] = 1; });
      btns('sr-fcls', [['all', 'All']].concat(CLASS_ORDER.filter(function (c) { return present[c]; }).map(function (c) { return [c, clsName(c)]; })), st.f.cls, function (k) { st.f.cls = k; st.shown = 120; renderSignals(); });
      btns('sr-fv', [['all', 'Any'], ['Sell', 'Sell'], ['Watch', 'Watch'], ['Hold', 'Hold']], st.f.v, function (k) { st.f.v = k; st.shown = 120; renderSignals(); });
      btns('sr-fsort', [['size', 'Largest first'], ['sell', 'Sell first']], st.f.sort, function (k) { st.f.sort = k; renderSignals(); });
      var pk = $('sr-fpick'); pk.setAttribute('aria-pressed', String(st.f.picks)); pk.onclick = function () { st.f.picks = !st.f.picks; renderSignals(); };
      var rows = filterRows(S.rows || [], st.f), nm = names();
      var h = '<div class="ps-scroll" style="max-height:640px"><table class="ps-t"><thead><tr><th class="l">Name</th><th class="l">Class</th><th class="l">Now</th><th class="l">Rules firing</th><th>Close</th><th>Day</th><th>3 months</th><th>12 months</th><th>Chandelier stop</th><th>20% off high</th><th>200-day</th><th>10-month avg</th><th>+25% target</th><th>Size</th></tr></thead><tbody>';
      rows.slice(0, st.shown).forEach(function (r) {
        var lv = r.lv || {};
        h += '<tr' + (r.t === 'SPY' ? ' class="ps-pin"' : '') + '><td class="l">' + esc(r.n) + '<span class="ps-sym">' + esc(r.t) + '</span>' + (r.pick ? ' <span class="ps-chip">pick</span>' : '') + '</td><td class="l">' + esc(clsName(r.cls)) + '</td><td class="l">' + vChip(r.v) + (r.why ? ' <span class="ps-dim">' + esc(r.why) + '</span>' : '') + '</td>'
          + '<td class="l" style="white-space:normal;min-width:180px">' + ((r.fire || []).map(function (id) { return '<span style="color:' + (GCOLOR[(r.grade || {})[id]] || '#8a836f') + '">' + esc(nm[id] || id) + '</span>'; }).join(', ') || '<span class="ps-dim">none</span>') + '</td>'
          + '<td>' + px(r.px) + '</td><td class="' + (r.r1d > 0 ? 'ps-good' : r.r1d < 0 ? 'ps-bad' : '') + '">' + spct(r.r1d) + '</td><td>' + spct(r.r3m) + '</td><td>' + spct(r.r12m) + '</td>'
          + '<td class="' + (lv.chand != null && r.px <= lv.chand ? 'ps-bad' : '') + '">' + px(lv.chand) + '</td><td class="' + (r.px <= lv.trail20 ? 'ps-bad' : '') + '">' + px(lv.trail20) + '</td><td class="' + (lv.ma200 != null && r.px < lv.ma200 ? 'ps-bad' : '') + '">' + px(lv.ma200) + '</td><td class="' + (lv.ma10m != null && r.px < lv.ma10m ? 'ps-bad' : '') + '">' + px(lv.ma10m) + '</td><td>' + px(lv.tp25) + '</td><td>' + big(r.mc) + '</td></tr>';
      });
      h += '</tbody></table></div>';
      if (rows.length > st.shown) h += '<div class="ps-row" style="margin-top:8px"><button type="button" class="ps-btn" id="sr-more">Show all ' + rows.length + '</button></div>';
      $('sr-signals').innerHTML = h;
      var more = $('sr-more'); if (more) more.onclick = function () { st.shown = 1e9; renderSignals(); };
      $('sr-signals-note').innerHTML = rows.length + ' of ' + (S.rows || []).length + ' symbols. ' + cannotSell(S, clsName) + 'Rule names are coloured by how the rule tested for that asset class: <span style="color:' + GCOLOR.works + '">worked</span>, <span style="color:' + GCOLOR.mixed + '">mixed</span>, <span style="color:' + GCOLOR.hurts + '">hurt</span>. Levels in red are already broken. Stops at 8% and 15% and the +25% target are counted from today\'s close: count them from your own buy price.';
    }

    function renderResearch() {
      if (!R) return;
      var nm = names();
      var h = '<div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">How they decide to sell</th><th class="l">Who uses it</th><th class="l">Tested here as</th><th class="l">What the research says</th></tr></thead><tbody>';
      (R.research || []).forEach(function (x) {
        h += '<tr><td class="l" style="white-space:normal">' + esc(x.what) + '</td><td class="l" style="white-space:normal">' + esc(x.who) + '</td><td class="l" style="white-space:normal">' + (x.tested.length ? x.tested.map(function (id) { return gradeChip(R.records[id].verdict.all) + ' ' + esc(nm[id]); }).join('<br>') : '<span class="ps-dim">not tested yet</span>') + '</td><td class="l" style="white-space:normal;min-width:300px">' + esc(x.note) + '</td></tr>';
      });
      $('sr-research').innerHTML = h + '</tbody></table></div>';
    }

    function renderSources() {
      var h = '';
      if (R) {
        var sv = R.survivorship || {};
        h += '<ul class="ps-note">' + (R.method || []).map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul>';
        h += '<p class="ps-note"><b>Survivorship.</b> ' + esc(sv.note || '') + ' S&amp;P 500 members on ' + '1996-01-31: ' + (sv.members_1996 || '—') + '; members removed since 1996: ' + (sv.removed_since_1996 || 0) + ', of which ' + (sv.removed_with_prices || 0) + ' have prices' + (sv.reused_tickers_left_out ? ' (' + sv.reused_tickers_left_out + ' reused tickers left out)' : '') + '; member-quarters priced: ' + pct(sv.coverage, 0) + ' (' + (sv.member_quarters_with_prices || 0).toLocaleString('en-US') + ' of ' + (sv.member_quarters || 0).toLocaleString('en-US') + '). Membership changes listed from ' + esc(sv.changes_from || '—') + '.</p>';
        h += '<p class="ps-note">' + (R.trades ? R.trades.trades.toLocaleString('en-US') + ' buys tested, ' + R.trades.first_year + ' to ' + R.trades.last_year + '. ' : '') + 'Sources: ' + esc(Object.keys(R.source || {}).map(function (k) { return R.source[k]; }).join('; ')) + '. Rules re-tested weekly, signals daily after the close.</p>';
      }
      $('sr-sources').innerHTML = h;
    }

    function all() { renderNow(); renderBoard(); renderYears(); renderGrid(); renderSignals(); renderResearch(); renderSources(); }
    $('sr-q').addEventListener('input', function () { st.f.q = this.value; st.shown = 120; renderSignals(); });
    Promise.all([gj('data/sell-rules.json').catch(function () { return null; }), gj('data/sell-signals.json').catch(function () { return null; })]).then(function (x) {
      R = x[0]; S = x[1];
      if (!R && !S) { $('sr-status').innerHTML = '<span class="ps-warn">The sell rules have not been written yet.</span>'; return; }
      $('sr-status').innerHTML = (S ? '<b>Signals of ' + esc(S.as_of) + '</b> on ' + (S.rows || []).length + ' symbols. ' : '') + (R ? 'Rules tested on <b>' + (R.trades ? R.trades.trades.toLocaleString('en-US') : '—') + '</b> buys since ' + esc(R.window.from.slice(0, 4)) + ' (test of ' + esc(R.generated_at.slice(0, 10)) + ').' : 'The test of the rules has not run yet.');
      all();
      document.documentElement.setAttribute('data-sr-ready', '1');
    });
  }

  return { version: VERSION, esc: esc, pct: pct, spct: spct, edge: edge, rankRules: rankRules, yearEdges: yearEdges, yoy: yoy,
           breadth: breadth, filterRows: filterRows, chipHtml: chipHtml, cannotSell: cannotSell, client: client, yearChart: yearChart, mount: mount };
});
