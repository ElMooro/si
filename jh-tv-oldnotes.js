/* jh-tv-oldnotes.js 1.0.0: his old TradingView notes, shown on the matching rows of the JustHodl watchlist.
 *
 * Khalid, 2026-12-21: "Also add the old tradingview notes to the corresponding notes in the corresponding tickers in my
 * new watchlist". The notes were captured from his TradingView account into his private brain store, each one tagged
 * "[TV:SYMBOL]". They stay there: this module reads them only for the signed-in owner (data proxy /brain with his
 * Supabase token; anyone else gets 401 and sees nothing), so no note text is copied anywhere public.
 *
 * Matching is by what the instrument really is, not by TradingView's spelling (his standing rule):
 *   - the same text saved on several spellings (DXY, ICEUS:DXY) is one note; a spelled-out exchange beats a bare ticker;
 *   - a bare ticker takes the exchange it was saved with elsewhere in his notes;
 *   - a note and a row match when the chart's own router (window.jhWatchlistRoute, the reviewed real-instrument map
 *     the watchlist uses for its values) sends both to the same series, or when the ids are the same;
 *   - a bare ticker never seen with an exchange matches only when exactly one row in his lists has that ticker.
 * The watchlist shows them under its own notes as "From TradingView", read-only, with "Keep as my note" to copy one
 * into the editable notes (saved like any note).
 */
(function (root) {
  'use strict';
  var VERSION = '1.0.0';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var TAG = /^\[TV:([^\]]+)\]\s*/;
  var S = { state: 'idle', groups: [], byKey: {}, rows: null, err: null, waiters: [] };

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function norm(t) { return String(t || '').toLowerCase().replace(/\s+/g, ' ').trim(); }
  function ticker(id) { var s = String(id || ''); var i = s.lastIndexOf(':'); return (i >= 0 ? s.slice(i + 1) : s).toUpperCase(); }
  function route(id) {
    if (typeof root.jhWatchlistRoute !== 'function' || String(id).indexOf(':') < 0) return '';
    try { return String(root.jhWatchlistRoute(id) || ''); } catch (e) { return ''; }
  }
  function keysOf(id) {
    var u = String(id || '').toUpperCase(), out = ['i:' + u], r = route(id);
    if (r) out.push('r:' + r.toUpperCase());
    return out;
  }

  // notes: [{id, text, created}] from the brain store -> groups [{d, at, text, syms:[...], ids:[...]}]
  function group(notes) {
    var by = {}, order = [];
    (notes || []).forEach(function (n) {
      var m = TAG.exec(String(n && n.text || '')); if (!m) return;
      var sym = m[1].trim(), body = String(n.text).slice(m[0].length);
      if (!body.trim() || /^UNTAGGED$/i.test(sym)) return;
      var k = norm(body);
      if (!by[k]) { by[k] = { text: body, syms: [], ids: [], at: +n.created || 0 }; order.push(k); }
      var g = by[k];
      if (g.syms.indexOf(sym) < 0) g.syms.push(sym);
      g.ids.push(n.id);
      if (+n.created && (!g.at || +n.created < g.at)) g.at = +n.created;
    });
    return order.map(function (k) { var g = by[k]; g.d = g.at ? new Date(g.at).toISOString().slice(0, 10) : ''; return g; });
  }

  // which instruments each group is about: spelled-out ids first; a bare ticker takes the exchange seen with it
  function instruments(groups, rowIds) {
    var alias = {};
    groups.forEach(function (g) {
      g.syms.forEach(function (s) { if (s.indexOf(':') > 0) { var t = ticker(s); alias[t] = alias[t] || {}; alias[t][s] = (alias[t][s] || 0) + 1; } });
    });
    var best = function (t) { var a = alias[t]; if (!a) return null; return Object.keys(a).sort(function (x, y) { return a[y] - a[x]; })[0]; };
    var rowsByTicker = {};
    (rowIds || []).forEach(function (r) { var t = ticker(r); (rowsByTicker[t] = rowsByTicker[t] || {})[String(r).toUpperCase()] = 1; });
    groups.forEach(function (g) {
      var spelled = g.syms.filter(function (s) { return s.indexOf(':') > 0; }), ins = spelled.slice();
      g.syms.forEach(function (s) {
        if (s.indexOf(':') > 0) return;
        var t = s.toUpperCase();
        if (spelled.some(function (x) { return ticker(x) === t; })) return;
        var a = best(t);
        if (a) { ins.push(a); return; }
        var rs = Object.keys(rowsByTicker[t] || {});
        ins.push(rs.length === 1 ? rs[0] : t);
      });
      g.ins = ins;
    });
    return groups;
  }

  function index(groups) {
    var by = {};
    groups.forEach(function (g, gi) {
      g.ins.forEach(function (s) { keysOf(s).forEach(function (k) { (by[k] = by[k] || []); if (by[k].indexOf(gi) < 0) by[k].push(gi); }); });
    });
    return by;
  }

  function rowIdsOf(doc) {
    var out = {};
    var lists = (doc && doc.lists) || {};
    Object.keys(lists).forEach(function (k) { ((lists[k] || {}).items || []).forEach(function (s) { if (typeof s === 'string' && s.trim() && s.indexOf('###') !== 0) out[s.trim()] = 1; }); });
    return Object.keys(out);
  }

  function build(notes, rowIds) {
    S.groups = instruments(group(notes), rowIds || []);
    S.byKey = index(S.groups);
    S.state = 'ready';
    return S.groups.length;
  }

  function notesFor(id) {
    if (S.state !== 'ready' || !id) return [];
    var seen = {}, out = [];
    keysOf(id).forEach(function (k) { (S.byKey[k] || []).forEach(function (gi) { if (!seen[gi]) { seen[gi] = 1; out.push(S.groups[gi]); } }); });
    return out.sort(function (a, b) { return b.at - a.at; });
  }
  function count(id) { return notesFor(id).length; }

  function card(id) {
    var ns = notesFor(id);
    if (!ns.length) return '';
    var h = '<div class="nt-tv" data-tv-old="' + esc(id) + '"><div class="nt-h"><b>From TradingView</b><span class="nt-c">' + ns.length + '</span><span class="nt-tvs" title="Your notes from TradingView, kept private in your brain store">read only</span></div>';
    ns.forEach(function (g, i) {
      h += '<div class="nt-d">' + esc(g.d ? new Date(g.d + 'T12:00:00Z').toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' }) : '') + '</div>' +
        '<div class="nt-i nt-old"><div class="nt-t">' + esc(g.text).replace(/(https?:\/\/[^\s<]+)/g, '<a href="$1" target="_blank" rel="noopener">$1</a>').replace(/\n/g, '<br>') + '</div>' +
        '<div class="nt-m"><span>saved on ' + esc(g.syms.join(', ')) + '</span><button type="button" data-na="tvkeep" data-tvi="' + i + '" title="Copy this note into your own notes on this symbol, where you can edit it">Keep as my note</button></div></div>';
    });
    return h + '</div>';
  }
  function keepText(id, i) { var g = notesFor(id)[+i]; return g ? { d: g.d, text: g.text } : null; }

  function load(doc) {
    if (S.state === 'ready' || S.state === 'loading') return new Promise(function (res) { if (S.state === 'ready') res(S.groups.length); else S.waiters.push(res); });
    var A = root.JustHodlAuth;
    if (!A || !A.getAccessToken) return Promise.resolve(0);
    S.state = 'loading';
    return A.getAccessToken().then(function (t) {
      if (!t) throw new Error('not signed in');
      return root.fetch(PROXY + '/brain?t=' + Date.now(), { headers: { Authorization: 'Bearer ' + t }, cache: 'no-store' });
    }).then(function (r) {
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return r.json();
    }).then(function (j) {
      var n = build((j && j.notes) || [], rowIdsOf(doc));
      S.waiters.splice(0).forEach(function (f) { f(n); });
      return n;
    }).catch(function (e) {
      S.state = 'idle'; S.err = String(e && e.message || e);
      S.waiters.splice(0).forEach(function (f) { f(0); });
      return 0;
    });
  }

  var api = { VERSION: VERSION, load: load, build: build, notesFor: notesFor, count: count, card: card, keepText: keepText,
    group: group, instruments: instruments, ticker: ticker, state: function () { return S.state; }, error: function () { return S.err; } };
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.JHTvOldNotes = api;
})(typeof self !== 'undefined' ? self : this);
