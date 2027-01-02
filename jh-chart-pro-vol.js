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
   untouched.
   Volume modes (Khalid, 2026-12-16 17:05 UTC: "Give me ideas of different volume we can use for my 2nd chart ... i just want the volume
   to be perfect so i can view the wyckoff tape"). Buttons in the panel's legend, remembered as localStorage jh-pro-vmode:
     Vol    the Bloomberg columns above (dollars for coins, shares for stocks).
     RVol   relative volume: each bar against the median of the 50 bars before it (1.0x = a normal bar), with 2x+ climax bars
            lit white. Wyckoff's effort: climaxes, springs and tests show as spikes or as dry-ups under 0.5x.
     Buy/Sell  green = volume bought by takers, red = sold, stacked to the bar's total. Coins: exact, Binance USDT taker dollars
            from data/crypto-pressure/c/<COIN>.json (justhodl-crypto-pressure; the exchange marks the side of every trade), days,
            weeks and months. Stocks and everything else: an estimate by bulk volume classification (each bar's volume split by
            the normal curve of its close-to-close move over its own 50-bar spread; Easley, Lopez de Prado and O'Hara 2012),
            always labelled est. US stock feeds carry no trade side for free.
     Delta  buy minus sell per bar with the running total (cumulative volume delta) over the loaded bars; exact for coins,
            est. for the rest. Divergence between price and the running total is the Wyckoff tell. */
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

  /* Vol mode reads like a Wyckoff tape: climax bars (2x the 50-bar median or more) at full strength, normal bars softer, dry-up
     bars (under half the median) faint, each keeping its up / down colour */
  function emphasis(cols, rv) {
    var at = {}; (rv || []).forEach(function (x) { at[key(x.time)] = x.value; });
    return cols.map(function (c) {
      var r = at[key(c.time)], col = c.color, k = r == null ? "n" : r >= 2 ? "c" : r < 0.5 ? "d" : "n";
      var a = k === "c" ? 1 : k === "d" ? 0.3 : 0.62;
      col = String(col).replace(/rgba\(([^)]+),\s*[\d.]+\)/, function (m0, rgb) { return "rgba(" + rgb + "," + a + ")"; });
      return { time: c.time, value: c.value, color: col, tier: k };
    });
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
  /* RVOL: each bar's volume over the median of the n bars before it (needs 10 of them) */
  function relVol(bars, n) {
    n = n || 50;
    var out = [], q = [];
    for (var i = 0; i < bars.length; i++) {
      var v = volOf(bars[i]);
      if (q.length >= 10 && v > 0) {
        var srt = q.slice().sort(function (a, b) { return a - b; }), m = srt.length, med = m % 2 ? srt[m >> 1] : (srt[m / 2 - 1] + srt[m / 2]) / 2;
        if (med > 0) out.push({ time: bars[i].time, value: v / med, vol: v, med: med });
      }
      if (v > 0) { q.push(v); if (q.length > n) q.shift(); }
    }
    return out;
  }
  /* the normal curve, for bulk volume classification */
  function phi(z) {
    var t = 1 / (1 + 0.2316419 * Math.abs(z)), d = 0.3989422804 * Math.exp(-z * z / 2);
    var p = d * t * (0.3193815 + t * (-0.3565638 + t * (1.781478 + t * (-1.821256 + t * 1.330274))));
    return z > 0 ? 1 - p : p;
  }
  /* estimated buy part of each bar (BVC): volume x phi(close change / spread of the n close changes before it). Marked est. */
  function bvc(bars, n) {
    n = n || 50;
    var out = [], ch = [], prev = null;
    for (var i = 0; i < bars.length; i++) {
      var b = bars[i], c = b && b.close != null ? +b.close : null, v = volOf(b);
      if (prev != null && c != null && prev > 0 && c > 0) {
        var r = Math.log(c / prev);
        if (ch.length >= 10 && v > 0) {
          var mu = ch.reduce(function (a, x) { return a + x; }, 0) / ch.length;
          var sd = Math.sqrt(ch.reduce(function (a, x) { return a + (x - mu) * (x - mu); }, 0) / (ch.length - 1));
          if (sd > 0) out.push({ time: b.time, vol: v, buy: v * phi(r / sd), est: true });
        }
        ch.push(r); if (ch.length > n) ch.shift();
      }
      if (c != null && c > 0) prev = c;
    }
    return out;
  }
  /* exact taker buy and sell dollars per bar from the crypto pressure rows [date, close, usd_vol, usd_buy, ...], summed into the
     chart's weeks or months; a bar the rows do not cover gets none */
  function exactBS(bars, rows, sp) {
    var m = {}, out = [];
    (rows || []).forEach(function (r) { if (!r || !(+r[2] > 0)) return; var k = bucket(r[0], sp), x = m[k] || (m[k] = { vol: 0, buy: 0 }); x.vol += +r[2]; x.buy += +r[3] || 0; });
    for (var i = 0; i < bars.length; i++) { var k = bucket(bars[i].time, sp), x = m[k]; if (x && x.vol > 0) out.push({ time: bars[i].time, vol: x.vol, buy: Math.min(x.buy, x.vol), est: false }); }
    return out;
  }
  /* buy minus sell and its running total */
  function deltas(parts) {
    var s = 0;
    return parts.map(function (x) { var d = 2 * x.buy - x.vol; s += d; return { time: x.time, delta: d, cvd: s, est: x.est }; });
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


  /* ---- volume at price (Bloomberg VAP, TradingView's visible range volume profile) ----
     each bar's volume spread evenly over its own high-low range into equal price rows; up bars (close at or over open) and down
     bars kept apart, as TradingView shows them. POC = the row with the most volume; the value area grows from the POC one row at a
     time, taking the bigger neighbour, until it holds 70% of the volume (VAH / VAL its top and bottom prices). Daily bars carry
     no trades inside the bar, so the spread inside a bar is an even split, said so in the legend. */
  function profile(bars, nRows) {
    nRows = Math.max(4, Math.min(200, nRows || 24));
    var lo = Infinity, hi = -Infinity, i, b;
    for (i = 0; i < bars.length; i++) {
      b = bars[i]; if (!b || !(volOf(b) > 0)) continue;
      var l = +(b.low != null ? b.low : b.close), h = +(b.high != null ? b.high : b.close);
      if (isFinite(l) && l < lo) lo = l; if (isFinite(h) && h > hi) hi = h;
    }
    if (!isFinite(lo) || !isFinite(hi) || hi < lo) return null;
    if (hi === lo) { hi = lo * 1.001 + 1e-9; }
    var step = (hi - lo) / nRows, rows = [];
    for (i = 0; i < nRows; i++) rows.push({ lo: lo + i * step, hi: lo + (i + 1) * step, up: 0, dn: 0, v: 0 });
    var total = 0;
    for (i = 0; i < bars.length; i++) {
      b = bars[i]; var v = volOf(b); if (!(v > 0)) continue;
      var bl = +(b.low != null ? b.low : b.close), bh = +(b.high != null ? b.high : b.close), up = +b.close >= +(b.open != null ? b.open : b.close);
      if (!isFinite(bl) || !isFinite(bh)) continue;
      if (bh < bl) { var t = bh; bh = bl; bl = t; }
      var r0 = Math.max(0, Math.min(nRows - 1, Math.floor((bl - lo) / step))), r1 = Math.max(0, Math.min(nRows - 1, Math.floor((bh - lo) / step)));
      for (var r = r0; r <= r1; r++) {
        var part = bh > bl ? Math.max(0, Math.min(bh, rows[r].hi) - Math.max(bl, rows[r].lo)) / (bh - bl) : 1 / (r1 - r0 + 1);
        if (bh > bl && r0 === r1) part = 1;
        var x = v * part; rows[r].v += x; if (up) rows[r].up += x; else rows[r].dn += x;
      }
      total += v;
    }
    if (!(total > 0)) return null;
    var poc = 0; for (i = 1; i < nRows; i++) if (rows[i].v > rows[poc].v) poc = i;
    var a = poc, z = poc, inVa = rows[poc].v;
    while (inVa < 0.7 * total && (a > 0 || z < nRows - 1)) {
      var dnv = a > 0 ? rows[a - 1].v : -1, upv = z < nRows - 1 ? rows[z + 1].v : -1;
      if (upv >= dnv) { z++; inVa += rows[z].v; } else { a--; inVa += rows[a].v; }
    }
    var max = rows[poc].v;
    return { rows: rows, poc: poc, pocPrice: (rows[poc].lo + rows[poc].hi) / 2, vaLo: a, vaHi: z, val: rows[a].lo, vah: rows[z].hi, total: total, max: max, lo: lo, hi: hi, share: inVa / total };
  }
  /* anchored VWAP from bar `from` to the last bar: running sum of typical price (H+L+C)/3 x volume over running volume, with the
     volume-weighted standard deviation for +/-1 sigma bands */
  function avwap(bars, from) {
    var out = [], pv = 0, vv = 0, p2v = 0;
    for (var i = Math.max(0, from | 0); i < bars.length; i++) {
      var b = bars[i], v = volOf(b), c = +b.close;
      if (!isFinite(c)) continue;
      var tp = (+(b.high != null ? b.high : c) + +(b.low != null ? b.low : c) + c) / 3;
      if (v > 0) { pv += tp * v; vv += v; p2v += tp * tp * v; }
      if (vv > 0) { var m = pv / vv, sd = Math.sqrt(Math.max(0, p2v / vv - m * m)); out.push({ time: b.time, i: i, value: m, sd: sd }); }
    }
    return out;
  }
  /* the up/down volume ratio over n bars (volume on closes up over volume on closes down), as MarketSmith shows it */
  function udRatio(bars, n) {
    n = n || 50;
    var out = [], q = [], up = 0, dn = 0, prev = null;
    for (var i = 0; i < bars.length; i++) {
      var b = bars[i], c = +b.close, v = volOf(b), s = 0;
      if (prev != null && isFinite(c)) s = c > prev ? 1 : c < prev ? -1 : 0;
      q.push([s, v]); if (s > 0) up += v; else if (s < 0) dn += v;
      if (q.length > n) { var o = q.shift(); if (o[0] > 0) up -= o[1]; else if (o[0] < 0) dn -= o[1]; }
      if (q.length === n && dn > 0) out.push({ time: b.time, value: up / dn });
      if (isFinite(c)) prev = c;
    }
    return out;
  }

  var coinCache = {};
  function loadCoin(base) {
    if (!base || typeof fetch !== "function") return Promise.resolve(null);
    if (!coinCache[base]) coinCache[base] = fetch("/data/crypto-pressure/c/" + encodeURIComponent(base) + ".json", { cache: "no-cache" })
      .then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
    return coinCache[base];
  }
  var MODES = [["vol", "Vol", "Volume, Bloomberg columns"], ["rvol", "RVol", "Relative volume: the bar against the median of the 50 before it"],
    ["bs", "Buy/Sell", "Volume bought (green) and sold (red) by takers: exact for coins, estimated for the rest"],
    ["delta", "Delta", "Buy minus sell per bar and its running total"]];
  var mode = store("jh-pro-vmode") || "vol";
  if (!MODES.some(function (m) { return m[0] === mode; })) mode = "vol";
  var api = { fmtVol: fmtVol, smavg: smavg, columns: columns, darkParts: darkParts, monday: monday, darkSym: darkSym, volOf: volOf, ySym: ySym, consolidate: consolidate,
    relVol: relVol, bvc: bvc, phi: phi, exactBS: exactBS, deltas: deltas, profile: profile, avwap: avwap, udRatio: udRatio, emphasis: emphasis, modes: MODES.map(function (m) { return m[0]; }) };
  window.jhProVol = api;
  if (!onPage) return;

  var css = document.createElement("style");
  css.textContent =
    ".jhv-pane{position:relative;width:100%;flex:none;background:#000;border-top:1px solid #2a2e39}" +
    ".jhv-cv{position:absolute;left:0;right:0;top:0;bottom:0}.jhv-pane .jhcm{display:none!important}" +
    ".jhv-leg{position:absolute;top:3px;left:8px;z-index:6;display:flex;gap:10px;align-items:center;font:500 10.5px/1.4 'IBM Plex Mono',monospace;color:#8a8f98;pointer-events:none;white-space:nowrap}" +
    ".jhv-leg b{color:#fff;font-weight:600}.jhv-leg .a b{color:" + AVG + "}.jhv-leg .k{color:#d1d4dc}.jhv-leg .dp b{color:#b388ff}.jhv-leg .n{color:#6b7280}" +
    ".jhv-leg button{all:unset;pointer-events:auto;cursor:pointer;padding:0 5px;border:1px solid #2a2e39;border-radius:3px;color:#8a8f98;font:600 10px/1.5 'IBM Plex Mono',monospace}" +
    ".jhv-leg button.on{background:#3a2a5a;color:#e0d4ff;border-color:#5b4691}" +
    ".jhv-leg .md{display:inline-flex;gap:3px}.jhv-leg .md button.on{background:#3d2a05;color:#ffcc66;border-color:#8a5a00}.jhv-leg .bs b{color:#39ff14}.jhv-leg .ss b{color:#ff1744}.jhv-leg .cv b{color:#4fc3f7}.jhv-leg .est{color:#ffb74d}" +
    ".jhv-leg .sh{display:none}.jhf-vp{display:none!important}.jhv-leg .ovb{margin-left:2px;padding-left:6px;border-left:1px solid #2a2e39}.jhv-leg .ovb button.on{background:#0b3340;color:#7fe7ff;border-color:#13708a}.jhv-leg .ud b.g{color:#39ff14}.jhv-leg .ud b.r{color:#ff1744}" +
    "@media (max-width:640px){.jhv-leg{gap:5px;font-size:9.5px}.jhv-leg .n,.jhv-leg .ud,.jhv-leg .a,.jhv-leg .rv,.jhv-leg .lg,.jhv-leg .dp,.jhv-leg .inst{display:none}.jhv-leg .sh{display:inline}.jhv-leg .md button{padding:0 3px}}";
  (document.head || document.documentElement).appendChild(css);

  var panes = {};
  /* the main chart's design (jh-chart-pro-main.js, the VIP Second chart window): the dates sit at the very bottom, under the
     volume panel, like the main chart, not between the price and the volume */
  function mainLook() { try { return document.documentElement.classList.contains("jh-look-main"); } catch (e) { return false; } }
  function isPhone() { try { return window.matchMedia("(max-width:640px)").matches; } catch (e) { return false; } }
  function handle(p) { try { var H = (State._charts || {})[p]; return H && H.chart && H.series ? H : null; } catch (e) { return null; } }
  function span() { try { return (State.tf && State.tf.span) || "day"; } catch (e) { return "day"; } }

  function teardown(S) {
    try { if (S.pc) S.pc.remove(); } catch (e) {}
    try { if (S.el && S.el.parentNode) S.el.parentNode.removeChild(S.el); } catch (e) {}
    try { if (S.ov && S.ov.parentNode) S.ov.parentNode.removeChild(S.ov); } catch (e) {}
    S.ov = null; S.ovRead = null;
    if (S.host && S.h0 != null) S.host.style.height = S.h0;
    try { if (S.inner) S.inner.applyOptions({ visible: true }); } catch (e) {}
    /* only on a chart that stays on screen: a chart being replaced may already be removed, and options on a removed chart throw
       later, outside this try ("Object is disposed") */
    try { if (S.tsMoved && S.chart && S.host && S.host.isConnected) { var H0 = handle(S.p); if (H0 && H0.chart === S.chart) S.chart.applyOptions({ timeScale: { visible: true } }); } } catch (e) {}
    S.pc = S.el = S.chart = S.inner = null; S.tsMoved = false;
  }


  /* ---- on the price pane: volume at price and anchored VWAP, painted on a canvas laid over the price pane. Nothing is added to the
     price chart itself, so its dates, scale and legend never move. ----
     VP   volume at price over the bars on screen: rows split green / red by bar direction, the value area (70%) brighter, POC amber
          line, VAH / VAL dashed, their prices tagged on the axis. Redrawn as you zoom, scroll or stretch the price axis.
     VWAP anchored VWAP (Brian Shannon's AVWAP; Bloomberg's VWAP study anchored to a date): "L+H" from the lowest low and the
          highest high on screen, "YTD" from the year's first bar, "Pick" from a bar you click; one-anchor views add +/-1 sigma
          bands. Typical price (H+L+C)/3 weighted by the panel's volume (dollars for coins). Remembered: jh-pro-vp, jh-pro-vwap. */
  var vpOn = store("jh-pro-vp") !== "0";
  var VWM = [["lh", "VWAP L+H"], ["ytd", "VWAP YTD"], ["pick", "VWAP pick"], ["off", "VWAP"]];
  var vwMode = store("jh-pro-vwap") || "lh", vwPick = store("jh-pro-vwap-at") || "", pickWait = false;
  if (!VWM.some(function (m) { return m[0] === vwMode; })) vwMode = "lh";
  function tnum(t) {
    if (t == null) return NaN;
    if (typeof t === "number") return t > 1e12 ? t / 1000 : t;
    if (typeof t === "object") return Date.UTC(t.year, t.month - 1, t.day) / 1000;
    var x = String(t); return Date.parse(x.length <= 10 ? x + "T00:00:00Z" : x) / 1000;
  }
  function visIdx(S) {
    var r = null; try { r = S.chart.timeScale().getVisibleRange(); } catch (e) {}
    var n = S.bars.length; if (!n) return null;
    if (!r) return [0, n - 1];
    var a = tnum(r.from), z = tnum(r.to), i0 = -1, i1 = -1;
    for (var i = 0; i < n; i++) { var t = tnum(S.bars[i].time); if (t >= a && t <= z) { if (i0 < 0) i0 = i; i1 = i; } }
    return i0 < 0 ? null : [i0, i1];
  }
  function anchorsFor(S, v) {
    var bars = S.bars, out = [];
    if (vwMode === "lh") {
      var lo = v[0], hi = v[0];
      for (var i = v[0]; i <= v[1]; i++) {
        if (+bars[i].low < +bars[lo].low) lo = i;
        if (+bars[i].high > +bars[hi].high) hi = i;
      }
      out.push({ k: "low", i: lo, color: "#00e5ff", label: "AVWAP from low" });
      out.push({ k: "high", i: hi, color: "#ff4fa3", label: "AVWAP from high" });
    } else if (vwMode === "ytd") {
      var y = key(bars[bars.length - 1].time).slice(0, 4), j = 0;
      while (j < bars.length - 1 && key(bars[j].time).slice(0, 4) < y) j++;
      out.push({ k: "ytd", i: j, color: "#ffd54f", label: "AVWAP YTD", bands: true });
    } else if (vwMode === "pick" && vwPick) {
      var m = 0; while (m < bars.length - 1 && key(bars[m].time) < vwPick) m++;
      out.push({ k: "pick", i: m, color: "#ffd54f", label: "AVWAP from " + key(bars[m].time), bands: true });
    }
    return out;
  }
  function pfmt(S, x) { try { return S.series.priceFormatter().format(x); } catch (e) { return (+x).toPrecision(6); } }
  function tag(g, x, w, y, bg, fg, text) {
    if (!(y > -20)) return;
    g.font = "600 10px 'IBM Plex Mono',monospace";
    g.fillStyle = bg; g.fillRect(x, y - 8, w, 16);
    g.fillStyle = fg; g.textBaseline = "middle"; g.fillText(text, x + 4, y + 0.5);
  }
  function paint(S) {
    var O = S.ov; if (!O || !S.chart || !S.series || !S.host) return;
    var host = S.host, W = host.clientWidth, Hh = host.clientHeight, psw = 0, tsh = 0;
    try { psw = S.chart.priceScale("right").width(); } catch (e) {}
    try { tsh = S.chart.timeScale().height(); } catch (e) {}
    var pw = Math.max(0, W - psw), ph = Math.max(0, Hh - tsh), dpr = window.devicePixelRatio || 1;
    if (O.width !== Math.round(W * dpr) || O.height !== Math.round(ph * dpr)) {
      O.width = Math.round(W * dpr); O.height = Math.round(ph * dpr); O.style.width = W + "px"; O.style.height = ph + "px";
    }
    var g = O.getContext("2d"); g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, W, ph);
    S.ovRead = null;
    var v = visIdx(S); if (!v || (!vpOn && vwMode === "off")) return;
    var read = { from: key(S.bars[v[0]].time), to: key(S.bars[v[1]].time), vp: null, vwap: [] };
    var Y = function (p) { var y = S.series.priceToCoordinate(p); return y == null ? NaN : y; };
    g.save(); g.beginPath(); g.rect(0, 0, pw, ph); g.clip();
    var tags = [];
    if (vpOn) {
      var rowsN = Math.max(12, Math.min(48, Math.floor(ph / 11)));
      var P = profile(S.bars.slice(v[0], v[1] + 1), rowsN);
      if (P) {
        var wmax = pw * (isPhone() ? 0.3 : 0.22), xr = pw - 2;
        for (var r = 0; r < P.rows.length; r++) {
          var R = P.rows[r], y0 = Y(R.hi), y1 = Y(R.lo); if (!isFinite(y0) || !isFinite(y1)) continue;
          var hgt = Math.max(1, y1 - y0 - 1), len = R.v / P.max * wmax, ul = R.v > 0 ? len * R.up / R.v : 0, inVa = r >= P.vaLo && r <= P.vaHi;
          if (r === P.poc) { g.fillStyle = "rgba(255,193,7,0.78)"; g.fillRect(xr - len, y0, len, hgt); continue; }
          g.fillStyle = inVa ? "rgba(57,255,20,0.40)" : "rgba(57,255,20,0.15)"; g.fillRect(xr - len, y0, ul, hgt);
          g.fillStyle = inVa ? "rgba(255,23,68,0.40)" : "rgba(255,23,68,0.15)"; g.fillRect(xr - len + ul, y0, len - ul, hgt);
        }
        var yp = Y(P.pocPrice), yh = Y(P.vah), yl = Y(P.val);
        g.lineWidth = 1; g.strokeStyle = "rgba(255,193,7,0.9)"; g.setLineDash([]);
        if (isFinite(yp)) { g.beginPath(); g.moveTo(0, Math.round(yp) + 0.5); g.lineTo(pw, Math.round(yp) + 0.5); g.stroke(); }
        g.strokeStyle = "rgba(255,213,79,0.5)"; g.setLineDash([4, 4]);
        [yh, yl].forEach(function (y) { if (isFinite(y)) { g.beginPath(); g.moveTo(0, Math.round(y) + 0.5); g.lineTo(pw, Math.round(y) + 0.5); g.stroke(); } });
        g.setLineDash([]);
        tags.push([yp, "#ffc107", "#000", "POC " + pfmt(S, P.pocPrice)], [yh, "#5c4a12", "#ffe082", "VAH " + pfmt(S, P.vah)], [yl, "#5c4a12", "#ffe082", "VAL " + pfmt(S, P.val)]);
        read.vp = { poc: P.pocPrice, vah: P.vah, val: P.val, share: P.share, rows: P.rows.length, inPoc: P.max };
      }
    }
    if (vwMode !== "off") {
      anchorsFor(S, v).forEach(function (A) {
        var pts = avwap(S.bars, A.i), from = Math.max(A.i, v[0]);
        var vis = pts.filter(function (q) { return q.i >= from && q.i <= v[1]; });
        if (vis.length < 2) { if (vis.length) read.vwap.push({ k: A.k, at: key(S.bars[A.i].time), value: vis[0].value }); return; }
        var X = function (q) { var x = S.chart.timeScale().timeToCoordinate(q.time); return x == null ? NaN : x; };
        var line = function (f, dash, width, colr) {
          g.beginPath(); var on = false; g.setLineDash(dash); g.lineWidth = width; g.strokeStyle = colr;
          vis.forEach(function (q) { var x = X(q), y = Y(f(q)); if (!isFinite(x) || !isFinite(y)) return; if (on) g.lineTo(x, y); else { g.moveTo(x, y); on = true; } });
          g.stroke(); g.setLineDash([]);
        };
        if (A.bands) {
          line(function (q) { return q.value + q.sd; }, [5, 4], 1.2, A.color + "c0");
          line(function (q) { return q.value - q.sd; }, [5, 4], 1.2, A.color + "c0");
        }
        line(function (q) { return q.value; }, [], 1.6, A.color);
        var x0 = X(vis[0]), y0 = Y(vis[0].value);
        if (isFinite(x0) && isFinite(y0)) {
          g.fillStyle = A.color; g.beginPath(); g.arc(x0, y0, 3, 0, Math.PI * 2); g.fill();
          g.font = "500 10px 'IBM Plex Mono',monospace"; g.textBaseline = A.k === "high" ? "bottom" : "top"; g.fillText(A.label + " " + key(S.bars[A.i].time), x0 + 5, y0 + (A.k === "high" ? -3 : 3));
        }
        var last = vis[vis.length - 1];
        tags.push([Y(last.value), A.color, "#000", pfmt(S, last.value)]);
        read.vwap.push({ k: A.k, at: key(S.bars[A.i].time), value: last.value, sd: last.sd });
      });
    }
    g.restore();
    /* price tags on the axis, as the last-price tag is drawn, nudged apart so none hides another */
    tags = tags.filter(function (t) { return isFinite(t[0]) && t[0] > -8 && t[0] < ph + 8; }).sort(function (a, b) { return a[0] - b[0]; });
    for (var k = 1; k < tags.length; k++) if (tags[k][0] - tags[k - 1][0] < 16) tags[k][0] = tags[k - 1][0] + 16;
    tags.forEach(function (t) { tag(g, pw, Math.max(psw, 40), t[0], t[1], t[2], t[3].replace(/^(POC|VAH|VAL) /, psw >= 86 ? "$1 " : "")); });
    S.ovRead = read;
    S.ovSig = sigOf(S);
  }
  function sigOf(S) {
    try {
      var c = +S.bars[S.bars.length - 1].close, ts = S.chart.timeScale(), r = ts.getVisibleLogicalRange();
      return [S.host.clientWidth, S.host.clientHeight, Math.round(S.series.priceToCoordinate(c) || 0), Math.round(S.series.priceToCoordinate(c * 1.07) || 0),
        r ? Math.round(r.from * 4) : 0, r ? Math.round(r.to * 4) : 0, vpOn, vwMode, vwPick, S.bars.length].join("|");
    } catch (e) { return ""; }
  }
  function mountOverlay(S) {
    var host = S.host; if (!host) return;
    try { if (window.getComputedStyle(host).position === "static") host.style.position = "relative"; } catch (e) {}
    var O = document.createElement("canvas"); O.className = "jhv-ov";
    O.style.cssText = "position:absolute;left:0;top:0;pointer-events:none;z-index:3";
    host.appendChild(O); S.ov = O;
    var queued = false, again = function () { if (queued) return; queued = true; (window.requestAnimationFrame || function (f) { setTimeout(f, 16); })(function () { queued = false; paint(S); }); };
    S.repaint = again;
    try { S.chart.timeScale().subscribeVisibleLogicalRangeChange(function () { if (S.ov === O) again(); }); } catch (e) {}
    try {
      S.chart.subscribeClick(function (param) {
        if (S.ov !== O || vwMode !== "pick" || !pickWait || !param || param.time == null) return;
        vwPick = key(param.time); pickWait = false; store("jh-pro-vwap-at", vwPick);
        Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.ov) { paint(P); legend(P, P.hover); } });
      });
    } catch (e) {}
    again();
  }
  function ovBtns() {
    var lab = (VWM.filter(function (m) { return m[0] === vwMode; })[0] || VWM[0])[1];
    if (vwMode === "pick") lab = pickWait || !vwPick ? "VWAP: click a bar" : "VWAP " + vwPick;
    return "<span class='md ovb'><button class='vpb" + (vpOn ? " on" : "") + "' title='Volume at price over the bars on screen: point of control and 70% value area'>VP</button>" +
      "<button class='vwb" + (vwMode !== "off" ? " on" : "") + "' title='Anchored VWAP: from the low and high on screen, from the start of the year, from a bar you click, or off'><span class='lg'>" + lab + "</span><span class='sh'>" + lab.replace(/^VWAP: click a bar$/, "VW tap bar").replace(/^VWAP (\d{4})-(\d\d)-(\d\d)$/, "VW $2/$3").replace(/^VWAP /, "VW ") + "</span></button></span>";
  }
  function modeBtns() {
    return "<span class='md'>" + MODES.map(function (m) { return "<button class='mdb" + (m[0] === mode ? " on" : "") + "' data-m='" + m[0] + "' title='" + m[2] + "'>" + (m[0] === "bs" ? "<span class='lg'>Buy/Sell</span><span class='sh'>B/S</span>" : m[1]) + "</button>"; }).join("") + "</span>";
  }
  function srcNote(S, parts) {
    if (!parts || !parts.length) return "";
    return parts[0].est ? "<span class='est'>est. from price moves</span>" : "<span class='n'>Binance taker, exact</span>";
  }
  function legend(S, i) {
    if (!S.leg) return;
    var bars = S.bars, n = bars.length; if (!n) return;
    if (i == null || i < 0 || i >= n) i = n - 1;
    var b = bars[i], k = key(b.time), avg = S.avgAt[k], dp = S.darkAt[k];
    var h = modeBtns() + ovBtns();
    if (mode === "rvol") {
      var rv = (S.rvAt || {})[k];
      h += "<span class='k'>Rel vol</span><b>" + (rv ? rv.value.toFixed(2) + "x" : "—") + "</b>" +
        (rv ? "<span class='n'>of the 50-bar median " + fmtVol(rv.med) + "</span>" + (rv.value >= 2 ? "<span class='a'><b>climax</b></span>" : rv.value < 0.5 ? "<span class='k'>dry-up</span>" : "") : "");
    } else if (mode === "bs" || mode === "delta") {
      var x = (S.bsAt || {})[k], d = (S.dAt || {})[k], back = "";
      if (!x && !d && i === n - 1) {   /* at rest on a day the exchange split has not filled yet: show the last filled day */
        for (var j = n - 2; j >= Math.max(0, n - 8); j--) {
          var kj = key(bars[j].time); x = (S.bsAt || {})[kj]; d = (S.dAt || {})[kj];
          if (x || d) { back = "<span class='n'>" + kj + "</span>"; break; }
        }
      }
      if (mode === "bs") h += "<span class='bs'><span class='k'>Buy</span> <b>" + (x ? fmtVol(x.buy) : "—") + "</b></span><span class='ss'><span class='k'>Sell</span> <b>" + (x ? fmtVol(x.vol - x.buy) : "—") + "</b></span>" +
        (x ? "<span class='k'>" + (x.buy / x.vol * 100).toFixed(1) + "% bought</span>" : "");
      else h += "<span class='" + (d && d.delta < 0 ? "ss" : "bs") + "'><span class='k'>Delta</span> <b>" + (d ? (d.delta > 0 ? "+" : "") + fmtVol(d.delta) : "—") + "</b></span>" +
        "<span class='cv'><span class='k'>Running</span> <b>" + (d ? (d.cvd > 0 ? "+" : "") + fmtVol(d.cvd) : "—") + "</b></span>";
      h += back + srcNote(S, S.parts);
    } else {
      var rvv = (S.rvAt || {})[k], ud = (S.udAt || {})[k];
      h += "<span class='k'>Volume</span><b>" + fmtVol(volOf(b)) + "</b>" +
        "<span class='a'><span class='k'>SMAVG (" + SMA_N + ")</span> <b>" + fmtVol(avg) + "</b></span>" +
        (rvv ? "<span class='rv'><span class='k'>RVol</span> <b>" + rvv.value.toFixed(2) + "x</b>" + (rvv.value >= 2 ? " <span class='a'><b>climax</b></span>" : rvv.value < 0.5 ? " <span class='k'>dry-up</span>" : "") + "</span>" : "") +
        (ud ? "<span class='ud'><span class='k'>U/D 50</span> <b class='" + (ud.value >= 1 ? "g" : "r") + "'>" + ud.value.toFixed(2) + "</b></span>" : "");
      if (S.dark && S.dark.points.length) {
        if (instOn) {
          h += "<span class='dp'><span class='k'>Dark pools" + (S.span === "day" ? " est." : "") + "</span> <b>" + (dp ? fmtVol(dp.value) : "—") + "</b>" +
            (dp && dp.pct != null ? " " + dp.pct.toFixed(1) + "%" : "") + (dp && dp.trades && S.span === "week" ? " · " + Math.round(dp.shares / dp.trades) + " sh/trade" : "") + "</span>";
          h += "<span class='n'>FINRA weekly, to wk of " + S.dark.last + "</span>";
        }
        h += "<button class='inst" + (instOn ? " on" : "") + "' title='Institutional volume: FINRA dark-pool (ATS) shares, weekly'>Inst</button>";
      }
      if (S.cons && S.cons.ok) h += "<span class='n'>" + (S.coin ? "US$ traded, major exchanges" : "consolidated, all US venues") + "</span>";
    }
    S.leg.innerHTML = h;
    var btn = S.leg.querySelector("button.inst");
    if (btn) btn.onclick = function (e) {
      e.preventDefault(); e.stopPropagation(); instOn = !instOn; store("jh-pro-inst", instOn ? "1" : "0");
      Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.darkSeries) P.darkSeries.applyOptions({ visible: instOn && mode === "vol" }); legend(P, P.hover); });
    };
    var vb = S.leg.querySelector("button.vpb"), wb = S.leg.querySelector("button.vwb");
    var redrawAll = function () { Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.ov) paint(P); if (P.leg) legend(P, P.hover); }); };
    if (vb) vb.onclick = function (e) { e.preventDefault(); e.stopPropagation(); vpOn = !vpOn; store("jh-pro-vp", vpOn ? "1" : "0"); redrawAll(); };
    if (wb) wb.onclick = function (e) {
      e.preventDefault(); e.stopPropagation();
      var i = 0; while (i < VWM.length && VWM[i][0] !== vwMode) i++;
      vwMode = VWM[(i + 1) % VWM.length][0]; store("jh-pro-vwap", vwMode); pickWait = vwMode === "pick";
      redrawAll();
    };
    Array.prototype.forEach.call(S.leg.querySelectorAll("button.mdb"), function (mb) {
      mb.onclick = function (e) {
        e.preventDefault(); e.stopPropagation(); var m = mb.getAttribute("data-m"); if (m === mode) return;
        mode = m; store("jh-pro-vmode", m);
        Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.pc) draw(P); });
      };
    });
  }
  /* the panel's value at bar i in the current mode, for the crosshair */
  function valAt(S, i) {
    var k = key(S.bars[i].time);
    if (mode === "rvol") return ((S.rvAt || {})[k] || {}).value || 0;
    if (mode === "bs") return ((S.bsAt || {})[k] || {}).vol || 0;
    if (mode === "delta") return ((S.dAt || {})[k] || {}).delta || 0;
    return volOf(S.bars[i]);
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
    /* the chart sits in its own box inside the pane, so the site's Value / % chg / YoY switch (jh-chart-modes, which puts its
       buttons in the chart box's parent) lands inside .jhv-pane, where CSS hides it: changes of volume mean nothing */
    var cv = document.createElement("div"); cv.className = "jhv-cv"; el.appendChild(cv);
    var LC = window.LightweightCharts;
    var pc = LC.createChart(cv, {
      autoSize: true,
      layout: { background: { color: "#000000" }, textColor: "#d1d4dc", fontFamily: "'IBM Plex Mono',monospace", fontSize: 10 },
      grid: { vertLines: { color: "rgba(42,46,57,0.35)" }, horzLines: { color: "rgba(42,46,57,0.35)" } },
      rightPriceScale: { borderColor: "#2a2e39", scaleMargins: { top: 0.16, bottom: 0 } },
      timeScale: { visible: mainLook(), borderColor: "#2a2e39" },
      crosshair: { mode: 1 }, handleScroll: true, handleScale: true,
    });
    S.pc = pc;
    if (mainLook()) {
      try { H.chart.applyOptions({ timeScale: { visible: false } }); S.tsMoved = true; } catch (e) {}
      try { pc.applyOptions({ grid: { vertLines: { visible: false }, horzLines: { visible: false } } }); } catch (e) {}
      el.style.height = (ph + 26) + "px"; host.style.height = "calc(" + S.h0 + " - " + (ph + 26) + "px)";
    }
    var vs = pc.addHistogramSeries({ priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: true, base: 0 });
    var as = pc.addLineSeries({ color: AVG, lineWidth: 1, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, priceFormat: { type: "volume" } });
    S.vs = vs; S.as = as;
    S.darkAt = {}; S.dark = null; S.darkSeries = null; S.cons = null; S.exact = null; S.bsSeries = null; S.cvSeries = null;
    S.idx = {}; bars.forEach(function (b, i) { S.idx[key(b.time)] = i; });
    draw(S);
    mountOverlay(S);
    /* zoom and scroll move both panels; the logical index is the bar index in both */
    var lock = false;
    H.chart.timeScale().subscribeVisibleLogicalRangeChange(function (r) {
      if (S.chart !== H.chart || !r || lock) return; lock = true; try { pc.timeScale().setVisibleLogicalRange(r); } catch (e) {} lock = false; widths(S);
    });
    pc.timeScale().subscribeVisibleLogicalRangeChange(function (r) {
      if (S.pc !== pc || !r || lock || Date.now() < (S.holdUntil || 0)) return; lock = true; try { H.chart.timeScale().setVisibleLogicalRange(r); } catch (e) {} lock = false;
    });
    try { var r0 = H.chart.timeScale().getVisibleLogicalRange(); if (r0) pc.timeScale().setVisibleLogicalRange(r0); } catch (e) {}
    /* one crosshair through both panels */
    var xlock = false;
    H.chart.subscribeCrosshairMove(function (param) {
      if (S.chart !== H.chart || xlock) return;
      var k = param && param.time != null ? key(param.time) : null, i = k != null ? S.idx[k] : null;
      S.hover = i; legend(S, i);
      xlock = true;
      try { if (i != null) pc.setCrosshairPosition(valAt(S, i), S.bars[i].time, vs); else pc.clearCrosshairPosition(); } catch (e) {}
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
      if (!S.coin || (want !== "day" && want !== "week" && want !== "month")) return null;
      return loadCoin(ys.replace(/-USD$/, "")).then(function (doc) {
        if (S.pc !== pc || !doc || !Array.isArray(doc.rows)) return;
        var ex = exactBS(S.bars, doc.rows, want);
        if (ex.length) { S.exact = ex; S.exactSrc = doc.source || ""; if (mode === "bs" || mode === "delta") draw(S); }
      });
    }).then(function () {
      if (S.pc !== pc || !sym || (want !== "day" && want !== "week")) return null;
      return loadDark(sym);
    }).then(function (doc) {
        if (S.pc !== pc || !doc || !Array.isArray(doc.series)) return;
        var d = darkParts(S.bars, doc.series, want);
        if (!d.points.length) return;
        S.dark = d;
        d.points.forEach(function (x) { S.darkAt[key(x.time)] = x; });
        var ds = pc.addHistogramSeries({ priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false, base: 0, color: DARK, visible: instOn && mode === "vol" });
        ds.setData(d.points.map(function (x) { return { time: x.time, value: x.value }; }));
        S.darkSeries = ds;
        legend(S, S.hover);
    });
  }
  /* the panel from S.bars in the current mode */
  var VOLFMT = { type: "volume" }, XFMT = { type: "custom", minMove: 0.01, formatter: function (v) { return (+v).toFixed(2) + "x"; } };
  /* new data on the panel must not move the main chart's dates: hold the panel-to-chart sync,
     then put the panel back on the main chart's range */
  function keepRange(S) {
    var r0 = null;
    try { r0 = S.chart.timeScale().getVisibleLogicalRange(); } catch (e) {}
    S.holdUntil = Date.now() + 400;
    function back() {
      if (!r0) return;
      try { S.pc.timeScale().setVisibleLogicalRange(r0); } catch (e) {}
      try {
        var r1 = S.chart.timeScale().getVisibleLogicalRange();
        if (r1 && (Math.abs(r1.from - r0.from) > 0.5 || Math.abs(r1.to - r0.to) > 0.5)) S.chart.timeScale().setVisibleLogicalRange(r0);
      } catch (e) {}
    }
    return function () {
      back();
      var raf = window.requestAnimationFrame || function (f) { return setTimeout(f, 16); };
      raf(function () { back(); setTimeout(back, 120); });
    };
  }
  function draw(S) {
    var restore = S.pc && S.chart ? keepRange(S) : null;
    var avg = smavg(S.bars, SMA_N);
    S.avgAt = {}; avg.forEach(function (x) { S.avgAt[key(x.time)] = x.value; });
    var cols = columns(S.bars), colAt = {};
    cols.forEach(function (c) { colAt[key(c.time)] = c.color; });
    if (!S.bsSeries && (mode === "bs" || mode === "delta")) {
      S.bsSeries = S.pc.addHistogramSeries({ priceFormat: VOLFMT, priceLineVisible: false, lastValueVisible: false, base: 0 });
      S.cvSeries = S.pc.addLineSeries({ color: "#4fc3f7", lineWidth: 1.5, priceScaleId: "cvd", priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, priceFormat: VOLFMT });
      try { S.pc.priceScale("cvd").applyOptions({ scaleMargins: { top: 0.18, bottom: 0.1 } }); } catch (e) {}
    }
    if (S.darkSeries) S.darkSeries.applyOptions({ visible: instOn && mode === "vol" });
    S.rvAt = {}; S.bsAt = {}; S.dAt = {}; S.parts = null;
    try { S.pc.priceScale("right").applyOptions({ scaleMargins: { top: 0.16, bottom: mode === "delta" ? 0.08 : 0 } }); } catch (e) {}
    var empty = [];
    if (mode === "rvol") {
      var rv = relVol(S.bars, 50);
      rv.forEach(function (x) { S.rvAt[key(x.time)] = x; });
      S.vs.applyOptions({ priceFormat: XFMT });
      S.vs.setData(rv.map(function (x) {
        var c = x.value >= 2 ? "rgba(255,255,255,0.95)" : x.value < 0.5 ? "rgba(110,116,128,0.75)" : colAt[key(x.time)] || FLAT;
        return { time: x.time, value: x.value, color: c };
      }));
      S.as.applyOptions({ priceFormat: XFMT, color: AVG, lineStyle: 2 });
      S.as.setData(S.bars.map(function (b) { return { time: b.time, value: 1 }; }));   /* every bar's date, so the panel lines up */
    } else if (mode === "bs" || mode === "delta") {
      var parts = S.exact && S.exact.length ? S.exact : bvc(S.bars, 50);
      S.parts = parts;
      parts.forEach(function (x) { S.bsAt[key(x.time)] = x; });
      S.vs.applyOptions({ priceFormat: VOLFMT });
      /* the split can start later than the price history (Binance from 2017): blank points keep every bar's date on the
         panel's time axis, so bar N on the panel is bar N on the main chart */
      S.as.setData(S.bars.map(function (b) { return { time: b.time }; }));
      if (mode === "bs") {
        S.vs.setData(parts.map(function (x) { return { time: x.time, value: x.vol, color: DN }; }));
        S.bsSeries.setData(parts.map(function (x) { return { time: x.time, value: x.buy, color: UP }; }));
        S.cvSeries.setData(empty);
      } else {
        var d = deltas(parts);
        d.forEach(function (x) { S.dAt[key(x.time)] = x; });
        S.vs.setData(d.map(function (x) { return { time: x.time, value: x.delta, color: x.delta >= 0 ? UP : DN }; }));
        S.bsSeries.setData(empty);
        S.cvSeries.setData(d.map(function (x) { return { time: x.time, value: x.cvd }; }));
      }
    } else {
      var rv0 = relVol(S.bars, 50), ud0 = udRatio(S.bars, 50);
      rv0.forEach(function (x) { S.rvAt[key(x.time)] = x; });
      S.udAt = {}; ud0.forEach(function (x) { S.udAt[key(x.time)] = x; });
      S.vs.applyOptions({ priceFormat: VOLFMT });
      S.vs.setData(emphasis(cols, rv0).map(function (c) { return { time: c.time, value: c.value, color: c.color }; }));
      S.as.applyOptions({ priceFormat: VOLFMT, color: AVG, lineStyle: 0 });
      S.as.setData(avg);
    }
    if (mode !== "bs" && mode !== "delta" && S.bsSeries) { S.bsSeries.setData(empty); S.cvSeries.setData(empty); }
    legend(S, S.hover);
    if (restore) restore();
    if (S.repaint) S.repaint();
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
  /* chart-pro's own toolbar VP button (an older profile: whole bars at their typical price, the chart's own volume, no up / down)
     now turns this one on and off; the old canvas is hidden by CSS so there is one profile */
  document.addEventListener("click", function (e) {
    var b = e.target && e.target.closest && e.target.closest("#vp-btn"); if (!b) return;
    e.preventDefault(); e.stopImmediatePropagation();
    vpOn = !vpOn; store("jh-pro-vp", vpOn ? "1" : "0");
    Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.ov) paint(P); if (P.leg) legend(P, P.hover); });
  }, true);
  setInterval(function () { var b = document.getElementById("vp-btn"); if (b) b.classList.toggle("active", vpOn); }, 700);
  /* a stretched price axis or a resized window moves no time range: repaint the overlay when what it hangs on changes */
  setInterval(function () { Object.keys(panes).forEach(function (k) { var S = panes[k]; if (S.ov && sigOf(S) !== S.ovSig) paint(S); }); }, 250);
  function J(o) { return JSON.parse(JSON.stringify(o)); }
  api.setOverlay = function (o) {
    o = o || {};
    if (o.vp != null) { vpOn = !!o.vp; store("jh-pro-vp", vpOn ? "1" : "0"); }
    if (o.vwap && VWM.some(function (m) { return m[0] === o.vwap; })) { vwMode = o.vwap; store("jh-pro-vwap", vwMode); pickWait = vwMode === "pick" && !o.at; }
    if (o.at) { vwPick = String(o.at).slice(0, 10); store("jh-pro-vwap-at", vwPick); }
    Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.ov) paint(P); if (P.leg) legend(P, P.hover); });
    return { vp: vpOn, vwap: vwMode, at: vwPick };
  };
  api.setMode = function (m) { if (!MODES.some(function (x) { return x[0] === m; })) return false; mode = m; store("jh-pro-vmode", m); Object.keys(panes).forEach(function (k) { var P = panes[k]; if (P.pc) draw(P); }); return true; };
  function rng(c) { try { var r = c.timeScale().getVisibleLogicalRange(); return r ? [Math.round(r.from * 10) / 10, Math.round(r.to * 10) / 10] : null; } catch (e) { return null; } }
  function dts(c) { try { var r = c.timeScale().getVisibleRange(); return r ? [key(r.from), key(r.to)] : null; } catch (e) { return null; } }
  api.state = function (p) {
    var S = panes[p == null ? 0 : p];
    if (!S || !S.pc) return null;
    return { bars: S.bars.length, span: S.span, last: volOf(S.bars[S.bars.length - 1]), avg: S.avgAt[key(S.bars[S.bars.length - 1].time)],
      dark: S.dark ? { points: S.dark.points.length, last: S.dark.last } : null, inst: instOn, cons: S.cons, ys: S.ys || "",
      mode: mode, exact: S.exact ? S.exact.length : 0, parts: S.parts ? S.parts.length : 0, partsEst: S.parts && S.parts.length ? !!S.parts[0].est : null,
      tail: S.bars.slice(-6).map(function (b) { return [key(b.time), volOf(b)]; }), legend: S.leg ? S.leg.textContent : "", width: S.w || null,
      range: rng(S.chart), panelRange: rng(S.pc), dates: dts(S.chart), panelDates: dts(S.pc),
      vp: vpOn, vwapMode: vwMode, vwapPick: vwPick, overlay: S.ovRead ? J(S.ovRead) : null, overlaySize: S.ov ? [S.ov.style.width, S.ov.style.height] : null };
  };
})();
