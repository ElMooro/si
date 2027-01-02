/* jh-chart-pro-data.js — chart-pro (the second chart) draws from the main chart's own data.
   Khalid, Dec 15 2026: "Chart-pro needs a lot of the back end hooked up to it. Like for ex most its tickers either dont pull up or
   dont have the entire history etc so fuse all whats necessary from my regular chart to chart-pro."
   What was wrong: chart-pro had its own bar routes. A TradingView-style id (NASDAQ:NVDA, TVC:DXY, FX_IDC:...) went to a banked
   TradingView copy that stopped updating; crypto, FX and indexes went to a one-year Yahoo request; and on the default 1D view an
   equity was cut to its last 250 bars, so there was nothing to scroll back to.
   What this does: every market symbol (plain or EXCHANGE:SYMBOL, on day, week and month views) asks the main chart's own bar
   resolver first - window.jhKlines from jh-chart-engine.js, the same function the main chart, its watchlist quotes and its alias
   map use - and charts the whole history it returns, then opens on the chosen window (1D = last 250 days, 5Y, 1W, 1M, MAX). It
   asks the main chart already on screen when chart-pro is the VIP "Second chart"; on its own page (the desktop app's Chart tools
   entry) it opens the main chart once in a hidden frame and asks that. When the main chart has nothing for a symbol, chart-pro's
   own route runs exactly as before. Data series (FRED:, fred:, ecb:, ...) keep chart-pro's series route; one the warehouse has
   no observations for asks the main chart too. Intraday views (5m, 1H), ratios, seasonality, baskets and formulas are untouched.
   Off switch: ?jhprodata=0 in the address, or localStorage jh_pro_data = "0". chart.html never loads this file. */
(function () {
  'use strict';
  if (!/chart-pro\.html$/i.test(location.pathname) || window.jhProData) return;
  var off = /[?&]jhprodata=0\b/.test(location.search);
  try { if (localStorage.getItem('jh_pro_data') === '0') off = true; } catch (e) {}

  var stats = { asked: 0, main: 0, fallback: 0, last: null, bridge: 'none' };
  var cache = new Map();

  /* ---- the main chart's bar resolver ---- */
  var frame = null, frameReady = null;
  function parentKlines() {
    try { if (window.parent && window.parent !== window && typeof window.parent.jhKlines === 'function') return window.parent.jhKlines; } catch (e) {}
    return null;
  }
  function frameKlines() {
    try { var k = frame && frame.contentWindow && frame.contentWindow.jhKlines; return typeof k === 'function' ? k : null; } catch (e) { return null; }
  }
  function openFrame() {
    if (frameReady) return frameReady;
    frameReady = new Promise(function (res) {
      frame = document.createElement('iframe');
      frame.id = 'jhpro-bridge';
      frame.title = 'main chart data';
      frame.setAttribute('aria-hidden', 'true');
      frame.tabIndex = -1;
      /* laid out at a normal size off screen, so the main chart's page builds exactly as it does on screen */
      frame.style.cssText = 'position:fixed;left:-12000px;top:0;width:1280px;height:800px;border:0;opacity:0;pointer-events:none;visibility:hidden';
      frame.src = '/chart.html?jhbridge=1';
      (document.body || document.documentElement).appendChild(frame);
      var t0 = Date.now();
      (function poll() {
        if (frameKlines()) { stats.bridge = 'frame'; return res(true); }
        if (Date.now() - t0 > 60000) { stats.bridge = 'frame-timeout'; return res(false); }
        setTimeout(poll, 250);
      })();
    });
    return frameReady;
  }
  function withTimeout(p, ms) {
    return Promise.race([p, new Promise(function (res) { setTimeout(function () { res(null); }, ms); })]);
  }
  async function askOne(sym) {
    var k = parentKlines();
    if (k) { stats.bridge = 'parent'; return withTimeout(Promise.resolve().then(function () { return k(sym, '1d'); }), 45000); }
    for (var attempt = 0; attempt < 2; attempt++) {
      if (!(await openFrame())) return null;
      var fk = frameKlines();
      if (!fk) { frameReady = null; try { frame.remove(); } catch (e) {} frame = null; continue; }
      /* the main chart's page may reload itself once on a fresh browser (its one-time cache flush); a call cut off by that
         reload never settles, so it is timed out and asked again on the reloaded page */
      var got = await withTimeout(Promise.resolve().then(function () { return fk(sym, '1d'); }), 30000);
      if (got) return got;
      await new Promise(function (r) { setTimeout(r, 1500); });
    }
    return null;
  }

  /* ---- TradingView watchlist ids -> the names the main chart's resolver answers to ----
     ops 7993: NASDAQ:NVDA, FX:EURUSD, BINANCE:BTCUSDT, COINBASE:SOLUSD and CL1! came back empty from the main chart under
     their TradingView names, though it charts NVDA, BTC-USD, SOL-USD and CL=F. The chart keeps showing the id he typed. */
  var US_EX = /^(NASDAQ|NYSE|AMEX|ARCA|NYSEARCA|NYSEAMERICAN|NYSEMKT|BATS|CBOE|CBOEBZX|OTC|OTCMKTS|PINK)$/;
  var CRYPTO_EX = /^(BINANCE|BINANCEUS|COINBASE|KRAKEN|BITSTAMP|BYBIT|OKX|GEMINI|BITFINEX|KUCOIN|MEXC|BITGET|GATEIO|HTX|HUOBI|UPBIT|POLONIEX|BITTREX|CRYPTO|CRYPTOCOM|PHEMEX|DERIBIT|BITMEX)$/;
  var FX_EX = /^(FX|FX_IDC|OANDA|FOREXCOM|FXCM|PEPPERSTONE|SAXO|ICMARKETS|CAPITALCOM|EIGHTCAP|FXOPEN|BLACKBULL|TVC|CURRENCYCOM)$/;
  var CCY = ' USD EUR JPY GBP CHF CAD AUD NZD CNY CNH HKD SGD SEK NOK DKK MXN BRL INR KRW ZAR TRY PLN CZK HUF ILS THB IDR MYR PHP TWD SAR AED CLP COP PEN ';
  /* FRED's daily dollar rates: a last resort when no market feed for the pair is current (a close-only line, about a week behind) */
  var FRED_FX = { EURUSD: 'DEXUSEU', GBPUSD: 'DEXUSUK', AUDUSD: 'DEXUSAL', NZDUSD: 'DEXUSNZ', USDJPY: 'DEXJPUS', USDCAD: 'DEXCAUS',
    USDCHF: 'DEXSZUS', USDCNY: 'DEXCHUS', USDMXN: 'DEXMXUS', USDINR: 'DEXINUS', USDKRW: 'DEXKOUS', USDBRL: 'DEXBZUS', USDSEK: 'DEXSDUS',
    USDNOK: 'DEXNOUS', USDDKK: 'DEXDNUS', USDHKD: 'DEXHKUS', USDSGD: 'DEXSIUS', USDZAR: 'DEXSFUS', USDTHB: 'DEXTHUS', USDTWD: 'DEXTAUS' };
  var METAL = { XAUUSD: 'GC=F', XAGUSD: 'SI=F', XPTUSD: 'PL=F', XPDUSD: 'PA=F' };
  function candidates(t) {
    var raw = String(t || '').trim(), out = [];
    function add(x) { if (x && out.indexOf(x) < 0) out.push(x); }
    add(raw);
    var m = /^([A-Z0-9_]+):(.+)$/i.exec(raw), ex = m ? m[1].toUpperCase() : '', s = (m ? m[2] : raw).toUpperCase();
    var fut = /^([A-Z0-9]{1,4}?)[1-2]!$/.exec(s);
    if (fut) { add(fut[1] + '=F'); return out; }
    if (METAL[s]) { add(METAL[s]); return out; }
    if (US_EX.test(ex)) add(s);
    var c = /^([A-Z0-9]{2,12}?)(USDT|USDC|BUSD|USD)(\.P|PERP)?$/.exec(s);
    if (c && (CRYPTO_EX.test(ex) || (!ex && /(USDT|USDC|BUSD)$/.test(c[2] + (c[3] || ''))))) {
      add(c[1] + '-USD'); add(c[1] + 'USD'); add(c[1] + 'USDT');
    }
    var fx = /^([A-Z]{3})([A-Z]{3})$/.exec(s);
    if (fx && CCY.indexOf(' ' + fx[1] + ' ') >= 0 && CCY.indexOf(' ' + fx[2] + ' ') >= 0 && (!ex || FX_EX.test(ex))) {
      add(s + '=X'); add('C:' + s); add(s);
      if (FRED_FX[s]) add('FRED:' + FRED_FX[s]);
    }
    return out.slice(0, 6);
  }
  function lastDay(bars) {
    var b = bars && bars.length ? bars[bars.length - 1] : null;
    return b ? day(b.time) : '';
  }
  /* the first name that answers with current bars wins; failing that, the freshest answer, then the longest */
  async function askMain(sym) {
    var list = candidates(sym), best = null, bestAs = '';
    var fresh = new Date(Date.now() - 6 * 86400000).toISOString().slice(0, 10);
    for (var i = 0; i < list.length; i++) {
      var got = await askOne(list[i]);
      if (!got || got.length < 2) continue;
      var ld = lastDay(got);
      if (!best || ld > lastDay(best) || (ld === lastDay(best) && got.length > best.length)) { best = got; bestAs = list[i]; }
      if (ld >= fresh) break;
    }
    if (best) best.__as = bestAs;
    return best;
  }

  function day(t) {
    if (typeof t === 'number') return new Date(t > 1e12 ? t : t * 1000).toISOString().slice(0, 10);
    return String(t || '').slice(0, 10);
  }
  /* main chart bars -> the warehouse packet chart-pro's renderers read: ohlc rows [date, o, h, l, c, v] and obs rows [date, close] */
  function toPacket(sym, bars) {
    var rows = [], seen = Object.create(null), candles = false;
    for (var i = 0; i < (bars || []).length; i++) {
      var b = bars[i]; if (!b) continue;
      var d = day(b.time), o = +b.open, h = +b.high, l = +b.low, c = +b.close;
      if (!/^\d{4}-\d{2}-\d{2}$/.test(d) || !isFinite(c)) continue;
      if (!isFinite(o)) o = c; if (!isFinite(h)) h = Math.max(o, c); if (!isFinite(l)) l = Math.min(o, c);
      if (h !== l) candles = true;
      var v = +b.volume; if (!isFinite(v) || v < 0) v = 0;
      var row = [d, o, h, l, c, v];
      if (seen[d] != null) { rows[seen[d]] = row; continue; }
      seen[d] = rows.length; rows.push(row);
    }
    rows.sort(function (a, b) { return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0; });
    if (rows.length < 2) return null;
    return {
      id: sym, provider: candles ? 'equity' : 'series', kind: candles ? 'market' : 'series',
      ohlc: candles ? rows : [], obs: rows.map(function (r) { return [r[0], r[4]]; }),
      first: rows[0][0], last: rows[rows.length - 1][0], name: '',
      source: 'main chart data', jh_main_chart: true, candles: candles
    };
  }
  function mainPacket(sym) {
    var hit = cache.get(sym);
    if (hit && Date.now() - hit.at < 4 * 60000) return hit.p;
    stats.asked++;
    var p = askMain(sym).then(function (bars) { var pk = toPacket(sym, bars); if (pk && bars && bars.__as) pk.via_name = bars.__as; return pk; }).catch(function () { return null; });
    cache.set(sym, { at: Date.now(), p: p });
    p.then(function (pk) { if (!pk) cache.delete(sym); });
    if (cache.size > 80) cache.delete(cache.keys().next().value);
    return p;
  }

  /* ---- older history chart-pro's own routes reach ----
     ops 7993: the main chart starts SPX in 1970 and TVC:US10Y in 1970, while chart-pro's own routes had SPX from 1927 (Yahoo's
     full index history) and US10Y from 1962 (the warehouse copy). The older bars are put in front of the main chart's, only when
     the two agree where they overlap (median gap of the first 20 shared closes within 2%), so a series on another scale or
     another instrument is never joined on. */
  var olderCache = new Map();
  function proxy() { try { return PROXY; } catch (e) { return 'https://justhodl-data-proxy.raafouis.workers.dev'; } }
  function rowsOf(d) {
    if (!d) return [];
    if (Array.isArray(d.bars)) { var pk = toPacket('x', d.bars); return pk ? (pk.ohlc.length ? pk.ohlc : pk.obs.map(function (r) { return [r[0], r[1], r[1], r[1], r[1], 0]; })) : []; }
    var o = (d.ohlc || []).filter(function (r) { return r && isFinite(+r[4]); }).map(function (r) { return [day(r[0]), +r[1], +r[2], +r[3], +r[4], +r[5] || 0]; });
    if (o.length) return o;
    return (d.obs || []).filter(function (r) { return r && r[1] != null && isFinite(+r[1]); }).map(function (r) { var c = +r[1]; return [day(r[0]), c, c, c, c, 0]; });
  }
  function olderRows(ticker) {
    var hit = olderCache.get(ticker);
    if (hit) return hit;
    var bare = String(ticker).replace(/^[A-Z0-9_]+:/i, '').toUpperCase(), idx = null, g = '';
    try { idx = JH_INDEX_MAP[ticker] || (/^(TVC|SP|INDEX|DJ|CBOE|NASDAQ|TVC)$/i.test(String(ticker).split(':')[0]) ? JH_INDEX_MAP[bare] : null); } catch (e) {}
    try { g = NativeChart.guessType(ticker) || ''; } catch (e) {}
    var url = null;
    if (idx || (!/:/.test(ticker) && /index/i.test(g))) url = proxy() + '/yf-ohlc?symbol=' + encodeURIComponent(idx || '^' + bare) + '&range=max';
    else if (/:/.test(ticker)) url = proxy() + '/series?id=' + encodeURIComponent(ticker);
    var p = !url || typeof fetch !== 'function' ? Promise.resolve([]) :
      fetch(url).then(function (r) { return r.json(); }).then(rowsOf).catch(function () { return []; });
    olderCache.set(ticker, p);
    if (olderCache.size > 60) olderCache.delete(olderCache.keys().next().value);
    return p;
  }
  function withOlder(pk, older) {
    if (!pk || !older || older.length < 2) return pk;
    var first = pk.first, main = Object.create(null), gaps = [];
    pk.obs.forEach(function (r) { main[r[0]] = r[1]; });
    for (var i = 0; i < older.length && gaps.length < 20; i++) {
      var r = older[i];
      if (r[0] >= first && main[r[0]] > 0 && r[4] > 0) gaps.push(Math.abs(r[4] / main[r[0]] - 1));
    }
    if (gaps.length < 5) return pk;
    gaps.sort(function (a, b) { return a - b; });
    if (gaps[Math.floor(gaps.length / 2)] > 0.02) return pk;
    var pre = older.filter(function (r) { return r[0] < first; });
    if (!pre.length) return pk;
    var out = Object.assign({}, pk);
    out.ohlc = pk.candles ? pre.concat(pk.ohlc) : [];
    out.obs = pre.map(function (r) { return [r[0], r[4]]; }).concat(pk.obs);
    out.first = pre[0][0];
    out.older_rows = pre.length;
    return out;
  }

  /* ---- routing ---- */
  function seriesId(t) { try { return !!jhSeriesProvider(t) || /^FRED:/i.test(t); } catch (e) { return /^FRED:/i.test(t); } }
  function marketSymbol(t) {
    t = String(t || '');
    if (!t || /^(BASKET|DBN|COMPUTE):/i.test(t) || seriesId(t)) return false;
    if (/[\s+*\/()]/.test(t)) return false;              /* formulas and spreads keep chart-pro's own engine */
    try { if (ExpressionEngine.parse(t)) return false; } catch (e) {}
    return true;
  }

  function patch() {
    var N, S, D;
    try { N = NativeChart; S = State; D = SymDir; } catch (e) { return false; }
    if (!N || !S || !D || N.__jhProData) return !!(N && N.__jhProData);
    N.__jhProData = true;
    var origRender = N.render, origSeries = D.series;

    N.render = async function (ticker) {
      var self = this;
      if (off) return origRender.apply(self, arguments);
      var tf = S.tf || { mult: 1, span: 'day', days: 250 };
      if (!marketSymbol(ticker) || S.ratioSymbol || S.seasonality || !/^(day|week|month)$/.test(tf.span)) return origRender.apply(self, arguments);
      var paneIdx = S.activeChartPane;
      self._renderEpoch = self._renderEpoch || {};
      var epoch = self._renderEpoch[paneIdx] = (self._renderEpoch[paneIdx] || 0) + 1;
      try { self.disposePane(paneIdx); } catch (e) {}
      try { self._shell(paneIdx, ticker, ticker); } catch (e) {}
      var both = await Promise.all([mainPacket(ticker), withTimeout(olderRows(ticker), 8000)]);
      var pk = both[0] ? withOlder(both[0], both[1] || []) : null;
      if (S.activeTicker !== ticker || self._renderEpoch[paneIdx] !== epoch) return;
      if (!pk) { stats.fallback++; stats.last = { sym: ticker, route: 'chart-pro' }; self._renderEpoch[paneIdx] = epoch - 1; return origRender.apply(self, [ticker]); }
      stats.main++;
      stats.last = { sym: ticker, route: 'main chart', as: pk.via_name || ticker, bars: pk.ohlc.length || pk.obs.length, first: pk.first, last: pk.last, candles: pk.candles, older: pk.older_rows || 0 };
      /* the renderers read the symbol's packet through SymDir.series; hand them the main chart's */
      D._seriesCache.set(ticker, Promise.resolve(pk));
      if (!pk.candles) { self._renderEpoch[paneIdx] = epoch; return self.renderSeries(ticker); }
      /* the whole history goes on the chart; the view then opens on the chosen window, and the rest is a scroll away */
      var keep = S.tf;
      S.tf = Object.assign({}, tf, { days: 99999 });
      var done;
      try { done = self.renderEquity(ticker); } finally { S.tf = keep; }
      await done;
      if (S.activeTicker !== ticker || self._renderEpoch[paneIdx] !== epoch) return;
      var meta = document.getElementById('nch-meta-' + paneIdx);
      if (meta) meta.innerHTML = meta.innerHTML.replace(/JustHodl warehouse( · banked now)?/, 'main chart data');
      var days = +(tf.days || 250);
      if (days < 9999 && S.nativeChart && !(S.changeMode && S.changeMode !== 'price')) {
        var lastD = pk.last, from = new Date(Date.parse(lastD + 'T00:00:00Z') - days * 86400000).toISOString().slice(0, 10);
        if (from > pk.first) { try { S.nativeChart.timeScale().setVisibleRange({ from: from, to: lastD }); } catch (e) {} }
      }
    };

    /* a data series the warehouse has no observations for asks the main chart before giving up */
    D.series = function (id, nocache) {
      var p = origSeries.apply(this, arguments);
      if (off || !seriesId(id)) return p;
      return Promise.resolve(p).then(function (d) {
        if (d && ((d.obs || []).length || (d.ohlc || []).length)) return d;
        return mainPacket(id).then(function (pk) { return pk ? Object.assign({}, d || {}, pk, { id: id, provider: (d && d.provider) || jhSeriesProvider(id) || 'fred' }) : d; });
      });
    };

    /* the main chart's crypto, FX and index bars already end on today's bar; chart-pro's Polygon tail is for US stocks only */
    var tail = window.jhWarehouseDailyTail;
    if (typeof tail === 'function' && !tail.__jhPro) {
      var wrapped = function (rows) {
        var t = S.activeTicker || '', g = '';
        try { g = N.guessType(t) || (JH_INDEX_MAP[t] ? 'index' : ''); } catch (e) {}
        if (g) return [];
        return tail.apply(this, arguments);
      };
      wrapped.__jhPro = true;
      window.jhWarehouseDailyTail = wrapped;
    }

    /* the symbol on screen when chart-pro opened is drawn again from the main chart's data */
    if (!off && S.activeTicker && marketSymbol(S.activeTicker)) {
      var a = S.activeTicker;
      setTimeout(function () { try { if (S.activeTicker === a) N.render(a); } catch (e) {} }, 0);
    }
    return true;
  }

  window.jhProData = {
    stats: stats,
    off: function () { return off; },
    ask: function (sym) { return mainPacket(String(sym || '')); },
    names: candidates,
    joinOlder: withOlder,
    bridge: function () { return stats.bridge; }
  };
  var tries = 0;
  (function wait() { if (patch() || ++tries > 240) return; setTimeout(wait, 250); })();
})();
