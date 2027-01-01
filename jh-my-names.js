/* jh-reskin-skip */
/* jh-my-names.js 1.0.0: the US stocks and funds on his watchlists, list by list, for the calendar, the indicator screener and the news flow.
   His own lists and favourites come from the chart's watchlist store on this device, the lists he brought from TradingView from data/tv-watchlists.json.
   JHMyNames.load() -> {lists: [{id, name, t: [tickers]}], all: {TICKER: 1}}; nothing leaves the device. */
(function (root, make) { var api = make(root); if (typeof module === 'object' && module.exports) module.exports = api; else root.JHMyNames = api; })(typeof self !== 'undefined' ? self : this, function (root) {
  'use strict';
  var US = /^(NASDAQ|NYSE|NYSEARCA|AMEX|ARCA|BATS|CBOE|OTC|US)$/;
  /* NASDAQ:AAPL, AAPL and BRK.B are US names; TVC:US10Y, FRED:UNRATE, BTCUSDT or a spread are not */
  function tick(s) { var p = String(s == null ? '' : s).trim().toUpperCase().split(':'), t = p.pop(), x = p.join(':'); if (x && !US.test(x)) return ''; t = t.replace('-', '.').replace('/', '.'); return /^[A-Z]{1,5}(\.[A-Z])?$/.test(t) ? t : ''; }
  function gather(own, favs, copied) {
    var lists = [], all = {}, ids = {};
    function add(id, name, symbols) { if (ids[id]) return; var seen = {}, t = []; (symbols || []).forEach(function (s) { var x = tick(s); if (x && !seen[x]) { seen[x] = 1; t.push(x); all[x] = 1; } }); if (t.length) { ids[id] = 1; lists.push({ id: String(id), name: String(name), t: t, stocks: t.length > 2 && t.length >= 0.5 * (symbols || []).length || id === 'favorites' }); } }
    if (favs && favs.length) add('favorites', 'Favorites', favs); (own || []).forEach(function (l) { if (l && l.name) add(l.id || l.name, l.name, l.symbols); }); (copied || []).forEach(function (l) { if (l && l.name && Array.isArray(l.symbols)) add(l.id || l.name, l.name, l.symbols); });
    return { lists: lists, all: all };
  }
  var once = null;
  function load(again) {
    if (once && !again) return once; var w = root.jhWatchlistStore, read = function (k) { try { var v = w ? w.read(k) : JSON.parse(root.localStorage.getItem(k) || '[]'); return Array.isArray(v) ? v : []; } catch (e) { return []; } };
    once = Promise.resolve(w && w.ready).catch(function () {}).then(function () { return root.fetch('/data/tv-watchlists.json').then(function (r) { return r.ok ? r.json() : []; }).catch(function () { return []; }); }).then(function (d) { return gather(read('jh-chart-custom-lists'), read('jh-chart-favs'), Array.isArray(d) ? d : (d && d.lists) || []); }); return once;
  }
  /* a list counts as one of stocks when at least half of it, three names or more, is US stocks or funds */
  /* fills a <select> with his lists below the page's own choices: value "wl" = all of them, "wl:<id>" = one */
  function options(select, now) { return load().then(function (m) { if (!m.lists.length) return m; var d = root.document, g = d.createElement('optgroup'); g.label = 'One of my watchlists'; m.lists.filter(function (l) { return l.stocks; }).forEach(function (l) { var o = d.createElement('option'); o.value = 'wl:' + l.id; o.textContent = l.name + ' (' + l.t.length + ')'; if (now === o.value) o.selected = true; g.appendChild(o); }); select.appendChild(g); return m; }); }
  function pick(m, v) { if (v === 'wl') return m.all; var l = m.lists.filter(function (x) { return 'wl:' + x.id === v; })[0], o = {}; (l ? l.t : []).forEach(function (t) { o[t] = 1; }); return o; }
  return { tick: tick, gather: gather, load: load, options: options, pick: pick };
});
