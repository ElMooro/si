/* jh-chart-pro-vol.js -- Bloomberg-style volume panel and dark-pool (institutional) volume on chart-pro, the second chart only
   (jh-reskin-skip: own colours). chart.html never loads this file.
   Khalid, 2026-12-16 15:12 UTC: "On the second chart i want you to update the volume as bloomberg have it. I feel like theb volume on
   the second chart isnt accurate . Again second chart only dont touch main chart volume unless i tell you to"; 15:18 UTC: "For chart-pro
   volume ... it has to look like bloomberg volume. It had to be accurate as bloomberg volume"; "Also if you can add institutional
   volume that would be great".
   What a Bloomberg GP chart shows that chart-pro did not:
     1. Volume in its own panel under the price, with its own axis on the right, every bar a solid column coloured by the close
        against the close before (up green, down red), and the panel's legend reading "Volume" and "SMAVG (15)" (the 15-bar simple
        average of volume, drawn as a line) at the bar under the crosshair or the last bar.
     2. The crosshair runs through both panels; zoom and scroll move both together.
   Institutional volume: no free feed marks a trade as institutional. The closest measured figure the system holds is FINRA's weekly
   dark-pool (ATS) report, where block and institutional orders trade: data/dark-pool-weekly/t/<TICKER>.json (justhodl-dark-pool-
   weekly). On a weekly chart each week's dark-pool shares are drawn inside its volume column exactly as FINRA reported them; on a
   daily chart each day's column shows its share at that week's dark-pool percentage (an estimate, said so in the legend). FINRA
   publishes two to four weeks late, so the newest weeks have none. The "Inst" button turns it off and on (remembered).
   Accuracy (ops 8110, Dec 16): chart-pro took volume from the main chart's bars. For US stocks that was a little short of the
   consolidated tape on some days (SPY 3% on Oct 7, 8 and 15; AAPL 12% on Nov 2; NVDA 13% on Nov 11, its Nov 16 week 32%), while
   Yahoo and Nasdaq, both consolidated across every US exchange and off-exchange venue as Bloomberg's VOLUME is, agreed to the share.
   Bitcoin's history was dollars traded across exchanges but its last two days were coins on one exchange (20,907 for Dec 15 against
   $35.8B). The panel now draws Yahoo's consolidated volume for every day, week or month Yahoo has, and the chart's own figure only
   where Yahoo has none; a coin is always US dollars traded across the major exchanges (CoinMarketCap's aggregate, via Yahoo), and a
   coin bar in another unit is left out rather than drawn 1,000x too small. Only this panel changes; the main chart's volume is
   untouched. */
(function () {
  "use strict";
  if (typeof window === "undefined" || window.jhProVol) return;
  var onPage = /chart-pro\.html$/i.test((window.location && window.location.pathname) || "");

  var UP = "rgba(57,255,20,0.78)", DN = "rgba(255,23,68,0.78)", FLAT = "rgba(160,166,178,0.7)", AVG = "#f5a623", DARK = "rgba(179,136,255,0.95)";
  var SMA_N = 15, PANE_H = 150, PHONE_H = 104;

  function store(k, v) { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) {} return null; }
  var instOn = store("jh-pro-inst") !== "0";

  /* Bloomberg prints volume in thousands / millions / billions with three decimals: 52.181M */
  function fmtVol(v) {
    if (v == null || !isFinite(v)) return "—";
    var a = Math.abs(v), s = v < 0 ? "-" : "";
    if (a >= 1e9) return s + (a / 1e9).toFixed(3) + "B";
    if (a >= 1e6) return s + (a / 1e6).toFixed(3) + "M";
    if (a >= 1e3) return s + (a / 1e3).toFixed(3) + "k";
    return s + String(Math.round(a));
  }
  function volOf(b) { if (!b) return 0; var v = b.volume != null ? +b.volume : b.value != null ? +b.value : 0; return isFinite(v) && v > 0 ? v : 0; }
  function key(t) {
    if (t == null) return "";
    if (typeof t === "object") return t.year ? t.year + "-" + String(t.month).padStart(2, "0") + "-" + String(t.day).padStart(2, "0") : "";
    if (typeof t === "number") return new Date((t > 1e12 ? t : t * 1000)).toISOString().slice(0, 10);
    return String(t).slice(0, 10);
  }
  /* the Monday that starts a date's week, as FINRA dates its weeks */
  function monday(d) {
    var ms = Date.parse(String(d).slice(0, 10) + "T00:00:00Z"); if (isNaN(ms)) return "";
    var dt = new Date(ms), back = (dt.getUTCDay() + 6) % 7;
    return new Date(ms - back * 86400000).toISOString().slice(0, 10);
  }
  /* ---- consolidated volume (Yahoo's chart route through the data proxy) ---- */
  var COINS = /^(BTC|ETH|SOL|XRP|ADA|DOGE|AVAX|DOT|LINK|LTC|BCH|ATOM|NEAR|APT|SUI|PEPE|SHIB|BNB|TRX|TON|XLM|UNI|AAVE|ETC|FIL|ARB|OP|HBAR|ICP|INJ|RNDR|TIA|SEI|XMR|ALGO|MATIC|POL|WIF|BONK)$/;
  var COIN_EX = /^(BINANCE|BINANCEUS|COINBASE|KRAKEN|BITSTAMP|BYBIT|OKX|GEMINI|BITFINEX|KUCOIN|MEXC|BITGET|CRYPTO|CRYPTOCAP|CRYPTOCOM|BITMEX)$/;
  /* the Yahoo spelling for a stock, fund or coin; "" for anything else (futures, FX, indexes, data series) */
  function ySym(t) {
    var raw = String(t || "").toUpperCase().trim(), ex = "", m = /^([A-Z0-9_]+):(.+)$/.exec(raw);
    if (m) { ex = m[1]; raw = m[2]; }
    var c = /^([A-Z0-9]{2,10})-?(USDT|USDC|BUSD|USD)$/.exec(raw);
    if (c && (COINS.test(c[1]) || COIN_EX.test(ex) || c[2] !== "USD")) return c[1] + "-USD";
    if (COIN_EX.test(ex)) return "";
    if (ex && !/^(NASDAQ|NYSE|AMEX|ARCA|NYSEARCA|NYSEAMERICAN|NYSEMKT|BATS|CBOE|CBOEBZX|OTC|OTCMKTS|PINK)$/.test(ex)) return "";
    if (!/^[A-Z][A-Z0-9]{0,6}([.\-][A-Z]{1,2})?$/.test(raw)) return "";
    return raw.replace(".", "-");
  }
  function isCoin(ys) { return /-USD$/.test(ys || ""); }
  function bucket(t, sp) { var k = key(t); return sp === "week" ? monday(k) : sp === "month" ? k.slice(0, 7) : k; }
  /* copies of the bars with volume taken from the consolidated rows wherever they have it. A coin bar Yahoo lacks and whose
     volume is plainly in coins while the bars around it are in dollars (under 100 x price against 10,000 x) is left without volume. */
  function consolidate(bars, yrows, sp, coin) {
    var m = {}, i, out = [], fixed = 0, same = 0, own = 0, dropped = 0;
    (yrows || []).forEach(function (r) { var v = r && (r.value != null ? +r.value : +r.volume); if (r && r.time != null && isFinite(v) && v > 0) m[bucket(r.time, sp)] = v; });
    var ratios = [];
    for (i = 0; i < bars.length; i++) {
      var b = bars[i], k = bucket(b.time, sp), v = volOf(b), c = {}, f;
      for (f in b) c[f] = b[f];
      if (m[k] != null) { if (v && Math.abs(v / m[k] - 1) <= 0.005) same++; else fixed++; c.volume = m[k]; }
      else if (coin && v > 0 && +b.close > 0) {
        var r = v / +b.close, med = 0;
        if (ratios.length >= 5) { var srt = ratios.slice(-30).sort(function (a, z) { return a - z; }); med = srt[srt.length >> 1]; }
        if (med >= 1e4 && r < 100) { c.volume = 0; dropped++; } else own++;
      } else if (v > 0) own++;
      if (coin && volOf(c) > 0 && +c.close > 0) ratios.push(volOf(c) / +c.close);
      out.push(c);
    }
    return { bars: out, fixed: fixed, same: same, own: own, dropped: dropped };
  }
  var consCache = {};
  function loadCons(ys, sp) {
    var iv = sp === "week" ? "1wk" : sp === "month" ? "1mo" : sp === "day" ? "1d" : "";
    if (!ys || !iv || typeof fetch !== "function") return Promise.resolve(null);
    var k = ys + "|" + iv, base;
    try { base = PROXY; } catch (e) { base = "https://justhodl-data-proxy.raafouis.workers.dev"; }
    if (!consCache[k]) {
      consCache[k] = Promise.race([
        fetch(base + "/yf-ohlc?symbol=" + encodeURIComponent(ys) + "&range=max&interval=" + iv + "&nowarehouse=1")
          .then(function (r) { return r.ok ? r.json() : null; }).then(function (d) { return d && Array.isArray(d.bars) && d.bars.length ? d.bars : null; }),
        new Promise(function (res) { setTimeout(function () { res(null); }, 12000); })
      ]).catch(function () { return null; });
      consCache[k].then(function (v) { if (!v) setTimeout(function () { delete consCache[k]; }, 60000); });
    }
    return consCache[k];
  }

  /* volume columns coloured by the close against the close before, as Bloomberg does */
  function columns(bars) {
    var out = [], prev = null;
    for (var i = 0; i < bars.length; i++) {
      var b = bars[i], c = b && b.close != null ? +b.close : null;
      out.push({ time: b.time, value: volOf(b), color: prev == null || c == null ? FLAT : c > prev ? UP : c < prev ? DN : FLAT });
      if (c != null && isFinite(c)) prev = c;
    }
    return out;
  }
  /* SMAVG(n): the simple average of the last n volumes, from the n-th bar on */
  function smavg(bars, n) {
    n = n || SMA_N;
    var out = [], sum = 0, q = [];
    for (var i = 0; i < bars.length; i++) {
      var v = volOf(bars[i]); q.push(v); sum += v;
      if (q.length > n) sum -= q.shift();
      if (q.length === n) out.push({ time: bars[i].time, value: sum / n });
    }
    return out;
  }
  /* dark-pool part of each column from FINRA's weekly rows: [week, ats_shares, ats_usd, ats_trades, otc_shares, otc_usd, otc_trades,
     all_usd, ats_pct_of_volume, off_exchange_pct_of_volume]. span "week": the week's own shares; "day": the day's volume at the
     week's dark-pool percentage (dollars over dollars, as FINRA's page states it). Other spans get none. */
  function darkParts(bars, series, span) {
    var wk = {}, last = "";
    (series || []).forEach(function (r) { if (r && r[0]) { wk[r[0]] = r; if (r[0] > last) last = r[0]; } });
    var out = [];
    if (span !== "week" && span !== "day") return { points: out, last: last };
    for (var i = 0; i < bars.length; i++) {
      var b = bars[i], r = wk[monday(key(b.time))];
      if (!r) continue;
      var v = null;
      if (span === "week") v = +r[1];
      else if (r[8] != null && isFinite(+r[8])) v = volOf(b) * (+r[8]) / 100;
      if (v != null && isFinite(v) && v > 0) out.push({ time: b.time, value: Math.min(v, volOf(b) || v), pct: r[8] != null ? +r[8] : null, trades: +r[3] || 0, shares: +r[1] || 0 });
    }
    return { points: out, last: last };
  }
  function darkSym(t) {
    var s = String(t || "").toUpperCase().replace(/^[A-Z0-9_]+:/, "");
    if (!/^[A-Z][A-Z0-9.\-]{0,9}$/.test(s)) return "";
    return s.replace(/[^A-Z0-9.\-]/g, "_").slice(0, 24);
  }
  var darkCache = {};
  function loadDark(sym) {
    if (!sym) return Promise.resolve(null);
    if (!darkCache[sym]) {
      darkCache[sym] = typeof fetch !== "function" ? Promise.resolve(null) :
        fetch("/data/dark-pool-weekly/t/" + encodeURIComponent(sym) + ".json", { cache: "no-cache" })
          .then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
    }
    return darkCache[sym];
  }

  var api = { fmtVol: fmtVol, smavg: smavg, columns: columns, darkParts: darkParts, monday: monday, darkSym: darkSym, volOf: volOf, ySym: ySym, consolidate: consolidate };
  window.jhProVol = api;
  if (!onPage) return;

  var css = document.createElement("style");
  css.textContent =
    ".jhv-pane{position:relative;width:100%;flex:none;background:#000;border-top:1px solid #2a2e39}" +
    ".jhv-leg{position:absolute;top:3px;left:8px;z-index:6;display:flex;gap:10px;align-items:center;font:500 10.5px/1.4 'IBM Plex Mono',monospace;color:#8a8f98;pointer-events:none;white-space:nowrap}" +
    ".jhv-leg b{color:#fff;font-weight:600}.jhv-leg .a b{color:" + AVG + "}.jhv-leg .k{color:#d1d4dc}.jhv-leg .dp b{color:#b388ff}.jhv-leg .n{color:#6b7280}" +
    ".jhv-leg button{all:unset;pointer-events:auto;cursor:pointer;padding:0 5px;border:1px solid #2a2e39;border-radius:3px;color:#8a8f98;font:600 10px/1.5 'IBM Plex Mono',monospace}" +
    ".jhv-leg button.on{background:#3a2a5a;color:#e0d4ff;border-color:#5b4691}" +
    "@media (max-width:640px){.jhv-leg{gap:6px;font-size:9.5px}.jhv-leg .n{display:none}}";
  (document.head || document.documentElement).appendChild(css);

  var panes = {};
  function isPhone() { try { return window.matchMedia("(max-width:640px)").matches; } catch (e) { return false; } }
  function handle(p) { try { var H = (State._charts || {})[p]; return H && H.chart && H.series ? H : null; } catch (e) { return null; } }
  function span() { try { return (State.tf && State.tf.span) || "day"; } catch (e) { return "day"; } }

  function teardown(S) {
    try { if (S.pc) S.pc.remove(); } catch (e) {}
    try { if (S.el && S.el.parentNode) S.el.parentNode.removeChild(S.el); } catch (e) {}
    if (S.host && S.h0 != null) S.host.style.height = S.h0;
    try { if (S.inner) S.inner.applyOptions({ visible: true }); } catch (e) {}
    S.pc = S.el = S.chart = S.inner = null;
  }

  function legend(S, i) {
    if (!S.leg) return;
    var bars = S.bars, n = bars.length; if (!n) return;
    if (i == null || i < 0 || i >= n) i = n - 1;
    var b = bars[i], avg = S.avgAt[key(b.time)], dp = S.darkAt[key(b.time)];
    var h = "<span class='k'>Volume</span><b>" + fmtVol(volOf(b)) + "</b>" +
      "<span class='a'><span class='k'>SMAVG (" + SMA_N + ")</span> <b>" + fmtVol(avg) + "</b></span>";
    if (S.dark && S.dark.points.length) {
      if (instOn) {
        h += "<span class='dp'><span class='k'>Dark pools" + (S.span === "day" ? " est." : "") + "</span> <b>" + (dp ? fmtVol(dp.value) : "—") + "</b>" +
          (dp && dp.pct != null ? " " + dp.pct.toFixed(1) + "%" : "") + (dp && dp.trades && S.span === "week" ? " · " + Math.round(dp.shares / dp.trades) + " sh/trade" : "") + "</span>";
        h += "<span class='n'>FINRA weekly, to wk of " + S.dark.last + "</span>";
      }
      h += "<button class='" + (instOn ? "on" : "") + "' title='Institutional volume: FINRA dark-pool (ATS) shares, weekly'>Inst</button>";
    }
    if (S.cons && S.cons.ok) h += "<span class='n'>" + (S.coin ? "US$ traded, major exchanges" : "consolidated, all US venues") + "</span>";
    S.leg.innerHTML = h;
    var btn = S.leg.querySelector("button");
    if (btn) btn.onclick = function (e) {
      e.preventDefault(); e.stopPropagation(); instOn = !instOn; store("jh-pro-inst", instOn ? "1" : "0");
      Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.darkSeries) P.darkSeries.applyOptions({ visible: instOn }); legend(P, P.hover); });
    };
  }

  function widths(S) {
    try {
      var a = S.chart.priceScale("right").width(), b = S.pc.priceScale("right").width(), w = Math.max(a, b, 60);
      if (S.w !== w) { S.w = w; S.chart.applyOptions({ rightPriceScale: { minimumWidth: w } }); S.pc.applyOptions({ rightPriceScale: { minimumWidth: w } }); }
    } catch (e) {}
  }

  function build(p, host, H) {
    var S = panes[p] = panes[p] || { p: p };
    teardown(S);
    var bars = (H.bars || []).filter(function (b) { return b && b.time != null; });
    if (bars.length < 2 || !bars.some(function (b) { return volOf(b) > 0; })) return;
    S.chart = H.chart; S.series = H.series; S.bars = bars; S.host = host; S.span = span(); S.hover = null;
    S.inner = H.chart.__jhVolSeries || null;
    try { if (S.inner) S.inner.applyOptions({ visible: false }); } catch (e) {}
    var ph = isPhone() ? PHONE_H : PANE_H;
    if (S.h0 == null || host.dataset.jhvBase !== "1") { S.h0 = host.style.height || "100%"; host.dataset.jhvBase = "1"; }
    host.style.height = "calc(" + S.h0 + " - " + ph + "px)";
    var el = document.createElement("div"); el.className = "jhv-pane"; el.style.height = ph + "px";
    host.parentNode.insertBefore(el, host.nextSibling);
    S.el = el;
    var leg = document.createElement("div"); leg.className = "jhv-leg"; el.appendChild(leg); S.leg = leg;
    var LC = window.LightweightCharts;
    var pc = LC.createChart(el, {
      autoSize: true,
      layout: { background: { color: "#000000" }, textColor: "#d1d4dc", fontFamily: "'IBM Plex Mono',monospace", fontSize: 10 },
      grid: { vertLines: { color: "rgba(42,46,57,0.35)" }, horzLines: { color: "rgba(42,46,57,0.35)" } },
      rightPriceScale: { borderColor: "#2a2e39", scaleMargins: { top: 0.16, bottom: 0 } },
      timeScale: { visible: false, borderColor: "#2a2e39" },
      crosshair: { mode: 1 }, handleScroll: true, handleScale: true,
    });
    S.pc = pc;
    var vs = pc.addHistogramSeries({ priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: true, base: 0 });
    var as = pc.addLineSeries({ color: AVG, lineWidth: 1, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, priceFormat: { type: "volume" } });
    S.vs = vs; S.as = as;
    S.darkAt = {}; S.dark = null; S.darkSeries = null; S.cons = null;
    S.idx = {}; bars.forEach(function (b, i) { S.idx[key(b.time)] = i; });
    draw(S);
    /* zoom and scroll move both panels; the logical index is the bar index in both */
    var lock = false;
    H.chart.timeScale().subscribeVisibleLogicalRangeChange(function (r) {
      if (S.chart !== H.chart || !r || lock) return; lock = true; try { pc.timeScale().setVisibleLogicalRange(r); } catch (e) {} lock = false; widths(S);
    });
    pc.timeScale().subscribeVisibleLogicalRangeChange(function (r) {
      if (S.pc !== pc || !r || lock) return; lock = true; try { H.chart.timeScale().setVisibleLogicalRange(r); } catch (e) {} lock = false;
    });
    try { var r0 = H.chart.timeScale().getVisibleLogicalRange(); if (r0) pc.timeScale().setVisibleLogicalRange(r0); } catch (e) {}
    /* one crosshair through both panels */
    var xlock = false;
    H.chart.subscribeCrosshairMove(function (param) {
      if (S.chart !== H.chart || xlock) return;
      var k = param && param.time != null ? key(param.time) : null, i = k != null ? S.idx[k] : null;
      S.hover = i; legend(S, i);
      xlock = true;
      try { if (i != null) pc.setCrosshairPosition(volOf(S.bars[i]), S.bars[i].time, vs); else pc.clearCrosshairPosition(); } catch (e) {}
      xlock = false;
    });
    pc.subscribeCrosshairMove(function (param) {
      if (S.pc !== pc || xlock) return;
      var k = param && param.time != null ? key(param.time) : null, i = k != null ? S.idx[k] : null;
      S.hover = i; legend(S, i);
      xlock = true;
      try { if (i != null) H.chart.setCrosshairPosition(+S.bars[i].close, S.bars[i].time, H.series); else H.chart.clearCrosshairPosition(); } catch (e) {}
      xlock = false;
    });
    setTimeout(function () { widths(S); }, 50);
    /* consolidated volume first, then institutional volume (FINRA's weekly dark-pool shares) on top of it */
    var ys = ySym(H.ticker), want = S.span, sym = isCoin(ys) ? "" : darkSym(H.ticker);
    S.ys = ys; S.coin = isCoin(ys);
    loadCons(ys, want).then(function (rows) {
      if (S.pc !== pc) return;
      var c = consolidate(bars, rows || [], want, S.coin);
      S.cons = { ok: !!rows, fixed: c.fixed, same: c.same, own: c.own, dropped: c.dropped, sym: ys };
      if (rows || c.dropped) { S.bars = c.bars; draw(S); }
      else legend(S, S.hover);
    }).then(function () {
      if (S.pc !== pc || !sym || (want !== "day" && want !== "week")) return null;
      return loadDark(sym);
    }).then(function (doc) {
        if (S.pc !== pc || !doc || !Array.isArray(doc.series)) return;
        var d = darkParts(S.bars, doc.series, want);
        if (!d.points.length) return;
        S.dark = d;
        d.points.forEach(function (x) { S.darkAt[key(x.time)] = x; });
        var ds = pc.addHistogramSeries({ priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false, base: 0, color: DARK, visible: instOn });
        ds.setData(d.points.map(function (x) { return { time: x.time, value: x.value }; }));
        S.darkSeries = ds;
        legend(S, S.hover);
    });
  }
  /* columns, SMAVG and the legend from S.bars */
  function draw(S) {
    S.vs.setData(columns(S.bars));
    var avg = smavg(S.bars, SMA_N);
    S.as.setData(avg);
    S.avgAt = {}; avg.forEach(function (x) { S.avgAt[key(x.time)] = x.value; });
    legend(S, S.hover);
  }

  function scan() {
    Array.prototype.forEach.call(document.querySelectorAll('[id^="nch-chart-"]'), function (host) {
      var m = /nch-chart-(\d+)$/.exec(host.id || ""); if (!m) return;
      var p = +m[1], H = handle(p), S = panes[p];
      if (!H || !host.isConnected) return;
      try { if (State.changeMode && State.changeMode !== "price") { if (S && S.pc) teardown(S); return; } } catch (e) {}
      var sig = H.chart && H.bars ? (H.bars.length + ":" + key((H.bars[H.bars.length - 1] || {}).time)) : "";
      if (S && S.chart === H.chart && S.sig === sig && S.el && S.el.isConnected) { if (S.pc) widths(S); return; }
      if (!H.chart.__jhVolSeries) return;           /* only the candle view chart-pro draws volume on */
      if (S && S.chart !== H.chart) { S.h0 = null; delete host.dataset.jhvBase; }
      build(p, host, H);
      panes[p].sig = sig;
    });
    Object.keys(panes).forEach(function (k) { var S = panes[k]; if (S.el && S.host && !S.host.isConnected) teardown(S); });
  }
  setInterval(scan, 600);
  api.state = function (p) {
    var S = panes[p == null ? 0 : p];
    if (!S || !S.pc) return null;
    return { bars: S.bars.length, span: S.span, last: volOf(S.bars[S.bars.length - 1]), avg: S.avgAt[key(S.bars[S.bars.length - 1].time)],
      dark: S.dark ? { points: S.dark.points.length, last: S.dark.last } : null, inst: instOn, cons: S.cons, ys: S.ys || "",
      tail: S.bars.slice(-6).map(function (b) { return [key(b.time), volOf(b)]; }), legend: S.leg ? S.leg.textContent : "", width: S.w || null };
  };
})();
