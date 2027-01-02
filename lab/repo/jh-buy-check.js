/* jh-buy-check.js -- the buy checklist (buy-check.html) and its screener (buy-screener.html).

   Khalid (2026-12-21 16:59 UTC): "Add 2 engines: first that would help me analyze a stock , etf or any other asset class i wanna buy ...
   And at the top it should tell me if i should buy that stock or not based on macro and that stock and if not it should tell me why."
   17:03 UTC: "The 2nd engine would give a list of stocks and etfs and asset classes that fit that criteria. Also they have to be
   significantly down from their all time high at least 50% ... check technicals rsi, macd, bollinger bad, double tops, double bottoms,
   head and shoulders, inverse head and shoulders". 17:12 UTC: "check manufacturing, industrial production. And check all signs for
   black swans and financial crisis". 17:13 UTC: "unemployment yoy percentage change especially in las Vegas and California african
   American men".

   The market rules are read by the engine justhodl-buy-check (data/buy-check.json, every Friday since 1996 in history.json). The asset
   rules run here, in the browser, on the chart's own technical math (jh-chart-dock-tech.js, window.JHDockTech) over the full daily
   history of whatever symbol is typed; the engine runs the same rules (bc_rules.py) for the screener, and
   tests/buy-check-parity.test.js holds the two to the same answers on real bars. Financials, valuation, institutional money, the
   industry fund, peers and the technical read are the chart panel's own tabs (jh-chart-dock-research.js, jh-chart-dock-tech.js),
   drawn here through a small stand-in for the panel; news comes from the data proxy's /news route.
*/
(function (root) {
  "use strict";
  var doc = root && root.document;
  var DASH = "\u2014", MINUS = "\u2212";
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev";
  function fin(v) { return typeof v === "number" && isFinite(v); }

  // ================================================================ the asset rules (pure; bc_rules.py is the same rules in Python)
  var REQUIRED = ["own", "sector", "flows", "base", "resil", "tech"], PREFERRED = ["sr3m", "theme", "ath"];   // ath optional since 2026-12-23 (Khalid: "Make 50% under record high optional but still show it")
  var LABELS = { own: "Its own trend", sector: "Sector fund and its leaders in a clear uptrend", flows: "Institutional money coming in through ETFs",
    base: "In accumulation or just out of it, near the 250 or 200-day average, tight Bollinger band, not run from its base",
    sr3m: "Sitting at 3-month support or resistance", ath: "At least 50% below its all-time high", tech: "Technicals: RSI, MACD, Bollinger band and chart patterns",
    resil: "Held up in the last S&P 500 dump, then recovered higher", theme: "Its theme is warm or hot (theme heat)" };
  var NUM = { own: 9, sector: 10, flows: 11, base: 12, resil: 12.5, sr3m: 13, theme: 13.5, ath: 15, tech: 16 };

  function bigTrend(T, d) {
    var q = T.trendOf(T.resample(d, "Q"), 12, 1), m = T.trendOf(T.resample(d, "M"), 12, 1);
    if (q && q.dir !== "Sideways") return { dir: q.dir, tf: "3M", q: q.dir, m: m ? m.dir : null };
    if (m) return { dir: m.dir, tf: "1M", q: q ? q.dir : null, m: m.dir };
    return { dir: q ? q.dir : null, tf: "3M", q: q ? q.dir : null, m: null };
  }
  function breakout(d) {
    var n = d.length; if (n < 75) return null;
    var base = d.slice(n - 70, n - 10), hi = -Infinity, lo = Infinity;
    base.forEach(function (x) { if (x.high > hi) hi = x.high; if (x.low < lo) lo = x.low; });
    if (lo <= 0 || hi / lo - 1 > 0.25) return null;
    for (var i = n - 10; i < n; i++) if (d[i].close > hi && d[i - 1].close <= hi) return { level: hi, time: d[i].time, ago: n - 1 - i, width: hi / lo - 1 };
    return null;
  }
  function squeezeRecent(T, d) {
    var b = T.bollinger(d);
    if (b.squeeze) return { now: true, ago: 0, pctl: b.pctl, pb: b.pb };
    var bw = b.bw, n = bw.length;
    for (var back = 1; back <= 10; back++) {
      var i = n - 1 - back;
      if (i < 40 || bw[i] == null) break;
      var hist = bw.slice(Math.max(0, i + 1 - 756), i + 1).filter(fin);
      if (hist.length > 20 && hist.filter(function (x) { return x <= bw[i]; }).length / hist.length <= 0.1) return { now: false, ago: back, pctl: b.pctl, pb: b.pb };
    }
    return { now: false, ago: null, pctl: b.pctl, pb: b.pb };
  }
  /* Khalid 17:45: "it must be a stock that had held against sp500 dump in few sessions and recovered and went even higher as sp500
     recovred" - the deepest S&P 500 fall of 3%+ (a close against the highest close of the 10 sessions before it) in its last 63
     sessions: the asset fell less than half as much over those sessions and now trades above where it stood before the fall */
  function dayKey(t) { return Math.floor(t / 86400); }
  function resilience(d, spx) {
    var last = dayKey(d[d.length - 1].time), sp = spx.filter(function (x) { return dayKey(x.time) <= last; }).slice(-64);
    if (sp.length < 20) return { ok: null, why: "not enough S&P 500 bars" };
    var best = null;
    for (var j = 1; j < sp.length; j++) {
      var pk = Math.max(0, j - 10);
      for (var k = pk + 1; k < j; k++) if (sp[k].close > sp[pk].close) pk = k;
      var f = sp[j].close / sp[pk].close - 1;
      if (best === null || f < best[0]) best = [f, pk, j];
    }
    if (best === null || best[0] > -0.03) return { ok: null, why: "no S&P 500 fall of 3% or more inside 10 sessions in the last 3 months", spx_fall: best ? best[0] : null };
    function at(t) { var key = dayKey(t), v = null; for (var i = 0; i < d.length && dayKey(d[i].time) <= key; i++) v = d[i].close; return v; }
    var fall = best[0], a0 = at(sp[best[1]].time), a1 = at(sp[best[2]].time), an = d[d.length - 1].close;
    if (!a0 || !a1) return { ok: null, why: "no bars for it over the S&P 500 fall" };
    var af = a1 / a0 - 1, sRec = sp[sp.length - 1].close / sp[best[2]].close - 1, held = af >= fall / 2, higher = an > a0 && an >= a1, day = ymd(sp[best[2]].time);
    return { ok: held && higher, why: "S&P 500 " + pcS(fall) + " into " + day + ", it " + (held ? "held" : "fell with it") + " (" + pcS(af) + "); since then S&P 500 " + pcS(sRec) + ", it " + pcS(an / a1 - 1) + " and " + (higher ? "above" : "still under") + " its level before the fall",
      spx_fall: fall, asset_fall: af, spx_since: sRec, asset_since: an / a1 - 1, vs_before: an / a0 - 1, trough: day };
  }
  function pcS(v) { if (!fin(v)) return "n/a"; var s = Math.abs(100 * v).toFixed(1) + "%"; return (v < 0 ? "-" : "+") + s; }
  function pxS(v) { if (!fin(v)) return "n/a"; var a = Math.abs(v); return a >= 100 ? v.toFixed(0) : a >= 1 ? v.toFixed(2) : v.toFixed(4); }
  function moneyS(v) { var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]]; for (var i = 0; i < u.length; i++) if (a >= u[i][0]) return "$" + (a / u[i][0]).toFixed(1) + u[i][1]; return "$" + a.toFixed(0); }
  function res(id, ok, why, data) { return { id: id, n: NUM[id], label: LABELS[id], ok: ok, why: why, data: data || {}, required: REQUIRED.indexOf(id) >= 0 }; }
  function lastOf(a) { for (var i = a.length - 1; i >= 0; i--) if (a[i] != null) return a[i]; return null; }
  function ymd(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function lowerOr(v) { return v ? String(v).toLowerCase() : "n/a"; }

  function assetRules(d, ctx, T) {
    T = T || root.JHDockTech;
    ctx = ctx || {};
    var out = [], n = d ? d.length : 0;
    if (n < 60) return REQUIRED.concat(PREFERRED).map(function (r) { return res(r, null, "not enough daily bars (" + n + ")"); });
    var c = d[n - 1].close;
    var Q = T.trendOf(T.resample(d, "Q"), 12, 1), M = T.trendOf(T.resample(d, "M"), 12, 1), W = T.trendOf(T.resample(d, "W"), 13, 1), D = T.trendOf(d, 21, 2);
    var fr = { "3M": Q ? Q.dir : null, "1M": M ? M.dir : null, "1W": W ? W.dir : null, "1D": D ? D.dir : null };
    if (!fr["1M"] || !fr["1W"]) out.push(res("own", null, "not enough history for the monthly and weekly trends", { frames: fr }));
    else out.push(res("own", fr["1M"] !== "Descending" && fr["1W"] !== "Descending", "monthly " + lowerOr(fr["1M"]) + ", weekly " + lowerOr(fr["1W"]) + " (3-month " + lowerOr(fr["3M"]) + ", daily " + lowerOr(fr["1D"]) + ")", { frames: fr }));
    var sec = ctx.sector;
    if (!sec || !sec.etf) out.push(res("sector", null, "no sector fund found"));
    else {
      var L = sec.leaders || [], up = L.filter(function (x) { return x[1] === "Ascending"; }).length;
      var okS = sec.dir == null ? null : (sec.dir === "Ascending" && (!L.length || up * 2 >= L.length));
      out.push(res("sector", okS, sec.etf + " " + lowerOr(sec.dir) + "; leaders ascending " + up + " of " + L.length, { etf: sec.etf, dir: sec.dir, leaders: L }));
    }
    var fl = ctx.flow;
    if (!fl || !fin(fl.usd)) out.push(res("flows", null, (fl && fl.note) || "no ETF flow data for it"));
    else out.push(res("flows", fl.usd > 0, (fl.usd > 0 ? "in " : "out ") + moneyS(fl.usd) + " over " + (fl.basis || "the last month"), fl));
    var cl = d.map(function (x) { return x.close; });
    var m250 = n >= 250 ? lastOf(T.sma(cl, 250)) : null, m200 = n >= 200 ? lastOf(T.sma(cl, 200)) : null, m50 = lastOf(T.sma(cl, 50));
    var ad = T.accDist(d), ph = T.wyckoff(d, null).phase, bo = breakout(d);
    var acc = ad.score >= 2 || ph.indexOf("Accumulation") === 0 || ph.indexOf("Re-accumulation") === 0;
    var near250 = fin(m250) && c <= m250 * 1.05, near200 = fin(m200) && c <= m200 * 1.05;
    var sq = squeezeRecent(T, d), tight = sq.ago != null, rn = T.runs(d);
    var over50 = fin(m50) ? c / m50 - 1 : null, extOk = rn.fromLow3m <= 0.25 && (!fin(m50) || c <= m50 * 1.10);
    var parts = { accumulation: !!acc, breakout: bo, money_score: ad.score, money_word: ad.word, wyckoff: ph, ma250: m250, ma200: m200, ma50: m50, near250: near250, near200: near200,
      bb_pctl: sq.pctl, bb_ago: sq.ago, from_low3m: rn.fromLow3m, over50: over50, not_extended: extOk };
    if (!fin(m200)) out.push(res("base", null, "needs 200 days of bars", parts));
    else {
      var okB = !!((acc || bo) && (near250 || near200) && tight && extOk);
      var bits = [acc ? "accumulation (" + ph.split(" (")[0] + ", money-flow score " + (ad.score >= 0 ? "+" : "") + ad.score + ")" : bo ? "breakout " + bo.ago + " sessions ago" : "no accumulation or breakout",
        fin(m250) ? (near250 ? "near or under" : pcS(c / m250 - 1) + " over") + " the 250-day" : "no 250-day yet",
        (near200 ? "near or under" : pcS(c / m200 - 1) + " over") + " the 200-day",
        "Bollinger squeeze " + (sq.now ? "now" : tight ? sq.ago + " sessions ago" : "no (width at " + Math.round(100 * (sq.pctl || 0)) + "% of its 3 years)"),
        pcS(rn.fromLow3m) + " from the 3-month low, " + pcS(over50) + " vs the 50-day" + (extOk ? "" : ": run too far")];
      out.push(res("base", okB, bits.join("; "), parts));
    }
    if (ctx.spx && ctx.spx.length) {
      var rs = resilience(d, ctx.spx), rd = {};
      Object.keys(rs).forEach(function (k) { if (k !== "ok" && k !== "why") rd[k] = rs[k]; });
      out.push(res("resil", rs.ok, rs.why, rd));
    } else out.push(res("resil", null, "no S&P 500 bars to compare with"));
    var sr = T.srLevels(d), lv = [];
    sr.support.forEach(function (l) { lv.push(["support", l.v]); });
    sr.resistance.forEach(function (l) { lv.push(["resistance", l.v]); });
    sr.at.forEach(function (l) { lv.push(["level", l.v]); });
    if (!lv.length) out.push(res("sr3m", null, "no 3-month levels"));
    else {
      var near = lv.reduce(function (a, x) { return !a || Math.abs(x[1] / c - 1) < Math.abs(a[1] / c - 1) ? x : a; }, null), dist = near[1] / c - 1;
      out.push(res("sr3m", Math.abs(dist) <= 0.03, "nearest 3-month " + near[0] + " " + pxS(near[1]) + " (" + pcS(dist) + " away)", { kind: near[0], level: near[1], dist: dist }));
    }
    var th = ctx.theme || {}, thH = fin(th.theme_heat) ? th.theme_heat : null, ownH = fin(th.heat) ? th.heat : null;
    if (thH === null && ownH === null) out.push(res("theme", null, "no theme heat for it"));
    else {
      var rd = function (x) { return String(Math.floor(x + 0.5)); }, tv = thH !== null ? thH : ownH;
      var tb = [thH !== null ? (th.theme_name || "its") + " theme heat " + rd(thH) : "no theme; its own heat " + rd(ownH)];
      if (thH !== null && ownH !== null) tb.push("its own heat " + rd(ownH));
      if (th.state) tb.push(String(th.state));
      out.push(res("theme", tv >= 55, tb.join("; ") + " (warm from 55, hot from 75)", { theme_heat: thH, heat: ownH, theme: th.theme_name || null }));
    }
    var ath = ctx.ath || {}, hi = Math.max(rn.ath, ath.high || 0), dd = hi ? c / hi - 1 : null, since = ath.since || ymd(d[0].time);
    out.push(res("ath", dd != null && dd <= -0.5, pcS(dd) + " from its all-time high " + pxS(hi) + " (history since " + since + ")", { high: hi, from_high: dd, since: since }));
    var r = T.rsiRead(d), mc = T.macd(d), b = T.bollinger(d);
    var pats = T.patterns(d, { len: 250, k: 5, sep: 10, depth: 0.06 }).map(function (x) { x.tf = "Daily"; return x; })
      .concat(T.patterns(T.resample(d, "W"), { len: 156, k: 3, sep: 4, depth: 0.1 }).map(function (x) { x.tf = "Weekly"; return x; }));
    pats.forEach(function (p) { p.confirmed = /^Confirmed/.test(p.status || ""); });
    var bear = pats.filter(function (p) { return p.bear; }), bull = pats.filter(function (p) { return !p.bear; });
    var okT = fin(r.v) && r.v < 70 && fin(mc.h) && mc.h > 0 && !(fin(b.pb) && b.pb > 1) && !bear.length;
    var tb = [fin(r.v) ? "RSI " + r.v.toFixed(0) : "RSI n/a", "MACD " + (fin(mc.h) && mc.h > 0 ? "above" : "below") + " its signal", fin(b.pb) ? "Bollinger %b " + b.pb.toFixed(2) : "Bollinger n/a"];
    tb = tb.concat(pats.length ? pats.map(function (p) { return p.tf.toLowerCase() + " " + p.name.toLowerCase() + " (" + (p.confirmed ? "confirmed" : "forming") + ")"; }) : ["no chart pattern"]);
    out.push(res("tech", !!okT, tb.join("; "), { rsi: r.v, macd_h: mc.h, macd_cross: mc.cross, pb: b.pb, patterns: pats.map(function (p) { return { name: p.name, tf: p.tf, bear: p.bear, confirmed: p.confirmed, neck: p.neck, target: p.target }; }), bear: bear.length, bull: bull.length }));
    return out;
  }
  function verdict(rules) {
    var req = rules.filter(function (x) { return x.required; });
    var failed = req.filter(function (x) { return x.ok === false; }), unknown = req.filter(function (x) { return x.ok == null; }), passed = req.filter(function (x) { return x.ok === true; });
    return { pass: passed.length, fail: failed.length, unknown: unknown.length, of: req.length, ok: !failed.length && passed.length > 0,
      failed: failed.map(function (x) { return x.id; }), unknown_ids: unknown.map(function (x) { return x.id; }), preferred: rules.filter(function (x) { return !x.required && x.ok; }).map(function (x) { return x.id; }) };
  }

  var API = { _lean: function (dc, sym, rules) { DOC = dc; return leanHtml(sym, rules) + recordHtml(); }, assetRules: assetRules, resilience: resilience, _brain: function (b, d, rules, sym) { BRAIN = b; curSym = sym; return brainHtml(d, rules); }, verdict: verdict, bigTrend: bigTrend, breakout: breakout, squeezeRecent: squeezeRecent, REQUIRED: REQUIRED, PREFERRED: PREFERRED, LABELS: LABELS, NUM: NUM };
  root.JHBuyCheck = API;
  if (!doc) return;
  // ================================================================ the page
  var UP = "#22c55e", DN = "#ef4444", AMB = "#F0B429", WARN = "#f59e0b", GREY = "#8c8c8c";
  function $(id) { return doc.getElementById(id); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(v, d) { if (!fin(v)) return DASH; var s = Math.abs(100 * v).toFixed(d == null ? 1 : d) + "%"; return v > 0 ? "+" + s : v < 0 ? MINUS + s : s; }
  function f2(v, d) { return fin(v) ? v.toFixed(d == null ? 2 : d) : DASH; }
  function mark(ok) { return ok === true ? "<b class='bc-ok'>\u2713</b>" : ok === false ? "<b class='bc-no'>\u2717</b>" : "<b class='bc-na'>?</b>"; }
  function getJSON(u) { return fetch(u, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }); }
  function gunzipJSON(u) {
    return fetch(u, { credentials: "omit" }).then(function (r) { if (!r.ok) throw new Error(String(r.status)); return r.arrayBuffer(); }).then(function (buf) {
      var b = new Uint8Array(buf);
      if (b.length > 2 && b[0] === 0x1f && b[1] === 0x8b && root.DecompressionStream) return new Response(new Blob([b]).stream().pipeThrough(new DecompressionStream("gzip"))).text().then(JSON.parse);
      return JSON.parse(new TextDecoder("utf-8").decode(b));
    });
  }

  // ---------------------------------------------------------------- bars for any symbol: the TradingView bank (US stocks and funds), then Yahoo through the data proxy
  var barsC = {};
  function yahooSym(s) {
    var t = String(s || "").toUpperCase().trim();
    var m = /^([A-Z0-9]{2,10})(USDT|USD)$/.exec(t);
    if (m && ["BTC", "ETH", "SOL", "XRP", "ADA", "DOGE", "BNB", "AVAX", "LINK", "DOT", "LTC", "TRX", "SHIB", "SUI", "TON"].indexOf(m[1]) >= 0) return m[1] + "-USD";
    var alias = { SPX: "^GSPC", "S&P500": "^GSPC", GSPC: "^GSPC", NDX: "^NDX", DXY: "DX-Y.NYB", VIX: "^VIX", GOLD: "GC=F", XAUUSD: "GC=F", OIL: "CL=F", WTI: "CL=F", US10Y: "^TNX", RUT: "^RUT", DJI: "^DJI", NIKKEI: "^N225" };
    return alias[t] || t.replace(/\./g, "-");
  }
  function toBars(raw) {
    var rows = raw && (raw.bars || raw.ohlc || raw.rows || raw.data || raw.candles || raw.results || (Array.isArray(raw) ? raw : null));
    if (!Array.isArray(rows)) {
      var r0 = raw && raw.chart && raw.chart.result && raw.chart.result[0];
      if (r0 && r0.timestamp) { var q = r0.indicators.quote[0]; rows = r0.timestamp.map(function (t, i) { return [t, q.open[i], q.high[i], q.low[i], q.close[i], q.volume[i]]; }); }
      else return [];
    }
    var out = [];
    rows.forEach(function (r) {
      var t, o, h, l, c, v;
      if (Array.isArray(r)) { t = r[0]; o = r[1]; h = r[2]; l = r[3]; c = r[4]; v = r[5]; }
      else { t = r.time != null ? r.time : r.t != null ? r.t : r.date || r.d; o = r.open != null ? r.open : r.o; h = r.high != null ? r.high : r.h; l = r.low != null ? r.low : r.l; c = r.close != null ? r.close : r.c; v = r.volume != null ? r.volume : r.v; }
      if (typeof t === "string") t = Date.parse(t.slice(0, 10) + "T00:00:00Z") / 1000; else if (t > 1e12) t = t / 1000;
      if (!fin(t) || !fin(c) || !(c > 0)) return;
      o = fin(o) && o > 0 ? o : c; h = fin(h) ? Math.max(h, o, c) : Math.max(o, c); l = fin(l) && l > 0 ? Math.min(l, o, c) : Math.min(o, c);
      out.push({ time: Math.floor(t), open: o, high: h, low: l, close: c, volume: fin(v) ? v : 0 });
    });
    out.sort(function (a, b) { return a.time - b.time; });
    var T = root.JHDockTech;
    return T && T.sessions ? T.sessions(out) : out;
  }
  function loadBars(sym) {
    var k = String(sym || "").toUpperCase();
    if (barsC[k]) return barsC[k];
    var plain = /^[A-Z][A-Z0-9.\-]{0,9}$/.test(k) && !/=|\^|-USD$/.test(k);
    var ys = yahooSym(k);
    var tries = [];
    if (plain) tries.push(function () { return gunzipJSON("/data/warm/tv-bars/universe/US__" + encodeURIComponent(k) + ".json.gz").then(function (j) { return toBars({ bars: (j && j.bars) || [] }); }); });
    tries.push(function () { return getJSON(PROXY + "/yf-ohlc?symbol=" + encodeURIComponent(ys) + "&range=max&interval=1d").then(toBars); });
    if (ys !== k) tries.push(function () { return getJSON(PROXY + "/yf-ohlc?symbol=" + encodeURIComponent(k) + "&range=max&interval=1d").then(toBars); });
    barsC[k] = (function next(i, best) {
      if (i >= tries.length) return Promise.resolve(best || []);
      return tries[i]().catch(function () { return []; }).then(function (d) {
        // the bank can lag (its refresher can be held): take Yahoo when it reaches a later session or holds a longer history
        var better = d && d.length >= 60 && (!best || d[d.length - 1].time > best[best.length - 1].time + 3 * 86400 || (d[0].time < best[0].time - 365 * 86400 && d[d.length - 1].time >= best[best.length - 1].time));
        var nb = better ? d : best || (d && d.length >= 60 ? d : null);
        if (nb && i === 0 && plain) { var age = (Date.now() / 1000 - nb[nb.length - 1].time) / 86400; if (age <= 4) return nb; }
        return next(i + 1, nb);
      });
    })(0, null).then(function (d) { if (!d || !d.length) delete barsC[k]; return d || []; });
    return barsC[k];
  }

  // ---------------------------------------------------------------- the chart panel's tabs, drawn here through a stand-in for the panel
  var TABS = {}, TAB_ORDER = [], curTab = "over", curSym = null, curBars = null, spyBars = null;
  function retSince(d, t) { var lo = 0, hi = d.length - 1, a = -1; while (lo <= hi) { var m = (lo + hi) >> 1; if (d[m].time <= t) { a = m; lo = m + 1; } else hi = m - 1; } return a < 0 ? null : d[d.length - 1].close / d[a].close - 1; }
  var betaP = null;
  function needBeta() {
    if (root.JHBeta) return Promise.resolve(root.JHBeta);
    if (!betaP) betaP = new Promise(function (r) { var s = doc.createElement("script"); s.src = "/jh-beta.js?v=1"; s.async = true; s.onload = s.onerror = function () { r(root.JHBeta || null); }; doc.head.appendChild(s); setTimeout(function () { r(root.JHBeta || null); }, 6000); });
    return betaP;
  }
  var edocs = {};
  function engineDoc(sym) {
    var t = String(sym || "").toUpperCase();
    if (!/^[A-Z][A-Z.\-]{0,6}$/.test(t)) return Promise.resolve(null);
    if (!edocs[t]) edocs[t] = getJSON("/data/smart-money-footprints/t/" + encodeURIComponent(t) + ".json");
    return edocs[t];
  }
  var A = { bars: loadBars, engineDoc: engineDoc, retSince: retSince, needBeta: needBeta, closeOn: function (d, t) { var r = retSince(d, t); return r == null ? null : d[d.length - 1].close / (1 + r); } };
  if (!root.jhDockPlus) {
    root.jhDockPlus = {
      api: A,
      add: function (id, label, fn) { if (!TABS[id]) TAB_ORDER.push(id); TABS[id] = { label: label, fn: fn }; drawTabBar(); },
      redraw: function (id) { if (!id || id === curTab) drawTab(curTab); },
      open: function (id) { curTab = id; drawTabBar(); drawTab(id); },
      current: function () { return curTab; }
    };
  }
  root.jhOpenSymbol = function (s) { go(String(s || "")); };
  var NEWS_TAB = { label: "News" };
  function drawTabBar() {
    var bar = $("bc-tabs"); if (!bar) return;
    var ids = ["over"].concat(["fin", "val", "inst", "ietf", "peers", "tech"].filter(function (k) { return TABS[k]; })).concat(["news"]);
    var names = { over: "Overview", news: "News" };
    bar.innerHTML = ids.map(function (k) { return "<button type=button data-bc-tab='" + k + "' class='" + (k === curTab ? "on" : "") + "'>" + esc(names[k] || TABS[k].label) + "</button>"; }).join("");
  }
  var tabSeq = 0;
  function drawTab(id) {
    var body = $("jh-dp-body"); if (!body || !curSym) return;
    var my = ++tabSeq, ok = function () { return my === tabSeq; };
    body.innerHTML = "<div class=note>Loading\u2026</div>";
    var p;
    if (id === "over") p = (root.jhKeyMetrics ? Promise.resolve(root.jhKeyMetrics(curSym, curBars, spyBars)) : Promise.resolve("<div class=note>Loading the research tabs\u2026</div>"));
    else if (id === "news") p = newsHtml(curSym);
    else if (TABS[id]) p = Promise.resolve(TABS[id].fn(curSym, A, ok));
    else p = Promise.resolve("<div class=note>Not available.</div>");
    p.then(function (h) { if (ok() && h != null) body.innerHTML = h; }, function (e) { if (ok()) body.innerHTML = "<div class=note>Could not draw this tab (" + esc(e && e.message) + ").</div>"; });
  }
  function newsHtml(sym) {
    var t = yahooSym(sym).replace(/-USD$/, "").replace(/[\^=]/g, "");
    return getJSON(PROXY + "/news?ticker=" + encodeURIComponent(t)).then(function (j) {
      var rows = (j && (j.news || j.items)) || [];
      if (!rows.length) return "<div class=note>No recent headlines for " + esc(sym) + " from the news source.</div>";
      return "<h4>Latest headlines \u00b7 " + esc(sym) + "</h4>" + rows.slice(0, 20).map(function (n) {
        var u = String(n.url || n.link || ""), safe = /^https:\/\//.test(u) ? u : "";
        var line = esc(n.title || n.headline || "") + " <small>" + esc(n.site || n.source || n.publisher || "") + " \u00b7 " + esc(String(n.publishedDate || n.date || n.published || "").slice(0, 16)) + "</small>";
        return "<div class=bc-news>" + (safe ? "<a href='" + esc(safe) + "' target=_blank rel='noopener noreferrer'>" + line + "</a>" : line) + "</div>";
      }).join("") + "<div class=note>Headlines from Financial Modeling Prep through the data proxy. A headline is not a check and is not counted in the rules.</div>";
    });
  }

  // ---------------------------------------------------------------- the asset's context: sector fund and leaders, ETF money, all-time high
  /* the hottest themes engine's read for one ticker: [heat, theme id, theme heat, theme state] by its columns */
  var THEME_P = null;
  function themeFor(L, t) {
    if (!L || !L.tickers) return null;
    var row = L.tickers[t] || L.tickers[String(t).replace("-", ".")];
    if (!row) return null;
    var cols = L.columns || ["heat", "theme", "theme_heat", "theme_state"], g = function (c) { var i = cols.indexOf(c); return i >= 0 ? row[i] : null; };
    var tm = (L.themes || {})[g("theme")];
    return { heat: g("heat"), theme_name: tm ? tm[0] : null, theme_heat: g("theme_heat"), state: g("theme_state") };
  }
  function contextFor(sym, d) {
    var R = root.JHDockResearch, T = root.JHDockTech, t = String(sym).toUpperCase();
    var plain = R && R.plain ? R.plain(t) : null;
    var isFundP = plain ? getJSON("/data/etf-universe/f/" + encodeURIComponent(plain) + ".json") : Promise.resolve(null);
    var spxP = t === "^GSPC" ? Promise.resolve(d) : loadBars("^GSPC").catch(function () { return []; });
    if (!THEME_P) THEME_P = getJSON("/data/theme-heat/lookup.json").catch(function () { return null; });
    return Promise.all([isFundP, spxP, THEME_P]).then(function (z) {
      var F = z[0], ctx = { ath: { since: ymd(d[0].time) }, spx: z[1] || [], theme: themeFor(z[2], plain || t) };
      if (F && (F.series || fin(F.w20) || F.holdings)) {
        ctx.sector = { etf: t, dir: bigTrend(T, d).dir, leaders: [], fund: true };
        ctx.flow = fundFlow(F);
        return ctx;
      }
      if (!plain || !R) { ctx.sector = { etf: t, dir: bigTrend(T, d).dir, leaders: [], self: true }; ctx.flow = { usd: null, note: "no ETF flows for this kind of asset" }; return ctx; }
      return Promise.all([R.etfFor(plain, A), R.data.leaders(), R.data.etfStock(plain)]).then(function (x) {
        var etf = x[0], L = x[1] || {}, S = x[2];
        ctx.flow = stockFlow(S);
        if (!etf) { ctx.sector = null; return ctx; }
        return Promise.all([loadBars(etf), R.data.etfFund(etf)]).then(function (y) {
          var eb = y[0], FF = y[1];
          var lead = FF ? R.fundLeaders(FF, L, 5).map(function (r) { return String(r[0]).toUpperCase(); }).filter(function (s) { return s !== t && s !== etf; }).slice(0, 5) : [];
          return Promise.all(lead.map(function (s) { return loadBars(s).catch(function () { return []; }); })).then(function (lb) {
            ctx.sector = { etf: etf, dir: eb && eb.length > 300 ? bigTrend(T, eb).dir : null, leaders: lead.map(function (s, i) { return [s, lb[i] && lb[i].length > 300 ? bigTrend(T, lb[i]).dir : null]; }).filter(function (r) { return r[1]; }) };
            return ctx;
          });
        });
      });
    });
  }
  /* money in or out of a fund over its last 21 sessions of published flows */
  function fundFlow(F) {
    /* the ETF universe engine's fund file: w20 = net money in over the last 20 sessions; series = daily flows */
    if (fin(F.w20)) return { usd: F.w20, basis: "the last 20 sessions to " + (F.as_of || "the latest"), via: "fund" };
    var cols = F.series_columns || [], rows = F.series || [], ci = cols.indexOf("flow_usd"), di = cols.indexOf("date");
    if (ci < 0 || !rows.length) return { usd: null, note: "no published daily flows for this fund" };
    var last = rows.slice(-20), s = 0, n = 0;
    last.forEach(function (r) { if (fin(r[ci])) { s += r[ci]; n++; } });
    return n ? { usd: s, basis: n + " sessions to " + (di >= 0 ? last[last.length - 1][di] : "the latest"), via: "fund" } : { usd: null, note: "no published daily flows for this fund" };
  }
  /* money into a stock through the funds that hold it (each fund's flow times the stock's weight), as the Institutional tab works it out */
  function stockFlow(S) {
    if (!S) return { usd: null, note: "no fund holdings on record for it" };
    /* the ETF universe engine's stock file: flows_usd lines up with flow_columns (1d 1w 1m 1q 6m 1y) */
    var fc = S.flow_columns || [], fm = fc.indexOf("1m");
    if (fm >= 0 && S.flows_usd && fin(S.flows_usd[fm])) return { usd: S.flows_usd[fm], basis: "the last month, " + (S.n_funds || "the") + " funds", via: "funds holding it" };
    var keys = ["lookthrough_flow_1m_usd", "flow_1m_usd", "look_through_flow_1m", "flow_21d_usd", "lookthrough_flow_usd", "flow_usd_1m"];
    for (var i = 0; i < keys.length; i++) if (fin(S[keys[i]])) return { usd: S[keys[i]], basis: "the last month", via: "funds holding it" };
    var lt = S.look_through || S.lookthrough || S.flow || null;
    if (lt) for (i = 0; i < keys.length; i++) if (fin(lt[keys[i]])) return { usd: lt[keys[i]], basis: "the last month", via: "funds holding it" };
    var c = S.columns || [], fi = c.indexOf("fund_flow_1m_usd"), wi = c.indexOf("weight_pct");
    if (S.funds && fi >= 0 && wi >= 0) { var s = 0, n = 0; S.funds.forEach(function (r) { if (fin(r[fi]) && fin(r[wi])) { s += r[fi] * r[wi] / 100; n++; } }); if (n) return { usd: s, basis: "the last month, " + n + " funds", via: "funds holding it" }; }
    return { usd: null, note: "no look-through flow in the fund holdings record" };
  }

  // ---------------------------------------------------------------- drawing
  var DOC = null, HIST = null, STRICT = null;   // STRICT: data/tool-verdicts.json rows by id (strict test, 2026-12-23)
  var MACRO_SERIES = {
    spx: [["spx", "S&P 500", "level"]], dxy: [["dxy", "Dollar index (DXY)", "level"]], credit: [["ytw", "HY yield to worst %", "rate"], ["oas", "HY spread %", "rate"]],
    rates: [["y10", "US 10-year %", "rate"]], fed: [["assets", "Fed total assets $M", "level"], ["held", "Securities held outright $M", "level"], ["net_liq", "Net liquidity $M", "level"]],
    repo: [["sofr_gap", "Overnight rate minus top of Fed range (pts)", "rate"]], infl: [["cpi", "CPI on a year", "pct"], ["core", "Core CPI on a year", "pct"]],
    ciss: [["ciss_us", "CISS US", "rate"], ["ciss_ea", "CISS euro area", "rate"], ["ciss_sov", "Euro sovereign stress", "rate"]],
    world: [["em", "Emerging 13-week change", "pct"], ["fm", "Frontier 13-week change", "pct"]], mfg: [["ip", "Industrial production on a year", "pct"]],
    junk: [["hytr", "ICE BofA high yield total return", "level"]], angel: [["bbtr", "ICE BofA BB high yield total return", "level"]],
    lei: [["cli", "OECD leading indicator, US", "rate"]], cycle: [["gdp_y", "Real GDP on a year", "pct"], ["sahm", "Sahm rule", "rate"]],
    fails: [["fails", "Treasury fails to deliver + receive $bn a week", "level"]],
    jobs: [["unrate", "US unemployment %", "rate"], ["ca", "California %", "rate"], ["lv", "Las Vegas %", "rate"], ["bm", "Black men %", "rate"]],
    crisis: [["nfci", "Chicago Fed conditions", "rate"], ["stl", "St. Louis stress", "rate"], ["vix", "VIX", "rate"]]
  };
  var COLORS = ["#F0B429", "#4ea1ff", "#c678dd", "#56b6c2", "#98c379"];
  var chartRule = "spx", chartView = "level";
  function verdictWord(v) { return v === "edge" ? "edge" : v === "cuts risk" ? "cuts risk" : v === "late years only" ? "late years only" : v === "untested" ? "untested" : "no edge"; }
  function vCls(v) { return v === "edge" ? "edge" : v === "cuts risk" ? "risk" : "none"; }
  function recLine(rec) {
    if (!rec || !rec.late) return "";
    var L = rec.late;
    return "<span class='pm-v " + vCls(rec.verdict) + "'>" + esc(verdictWord(rec.verdict)) + "</span> <span class=bc-dim>since 2011: S&amp;P 500 next 13 weeks " + pc(L.pass.r13) + " after a pass (" + L.pass.weeks + " weeks), " + pc(L.fail.r13) + " after a fail (" + L.fail.weeks + "); worst fall " + pc(L.pass.dd13) + " vs " + pc(L.fail.dd13) + "</span>";
  }
  function macroCards() {
    var rows = (DOC.macro || {}).rules || [];
    return "<div class=bc-grid>" + rows.map(function (r) {
      return "<div class='bc-card " + (r.ok === true ? "ok" : r.ok === false ? "no" : "na") + "' data-bc-rule='" + esc(r.id) + "'><div class=bc-ch>" + mark(r.ok) + " <span>" + esc(r.label) + "</span></div><div class=bc-why>" + esc(r.why) + "</div><div class=bc-rec>" + recLine(r.record) + "</div></div>";
    }).join("") + "</div>";
  }
  function assetCards(rules) {
    return "<div class=bc-grid>" + rules.map(function (r) {
      return "<div class='bc-card " + (r.ok === true ? "ok" : r.ok === false ? "no" : "na") + "' data-bc-asset-rule='" + esc(r.id) + "'><div class=bc-ch>" + mark(r.ok) + " <span>" + esc(r.label) + (r.required ? "" : " <i class=bc-pref>" + (r.id === "ath" ? "optional: failed the strict test" : "preferred") + "</i>") + "</span></div><div class=bc-why>" + esc(r.why) + "</div>" + assetRec(r.id) + "</div>";
    }).join("") + "</div>";
  }
  /* 2026-12-23 strict test: the 50%-under-the-record-high rule re-tested on S&P 500 members as they were each month (no survivors) */
  function strictAth() {
    var t = STRICT && STRICT.ba_ath, st = t && t.strict;
    if (!st || st.net_ann == null || st.base_ann == null) return "";
    var gone = st.v === "fails";
    return "<div class=bc-rec data-bc-strict='" + esc(st.v) + "'><span class='pm-v " + (gone ? "none" : "edge") + "'>" + (gone ? "gone in the strict test" : "holds in the strict test") + "</span> <span class=bc-dim>on S&amp;P 500 members as they were each month, 2011 on, after costs: deepest fifth under its high " +
      pc(st.net_ann).replace("+", "") + " a year against " + pc(st.base_ann).replace("+", "") + " for all members, worst fall " + pc(st.net_worst) + " against " + pc(st.base_worst) + (gone ? ". The edge in the test above comes from stocks that survived." : ".") + "</span></div>";
  }
  function assetRec(id) {
    var A_ = ((DOC.record || {}).asset || {})[id];
    if (!A_ || !A_.late) return id === "sector" || id === "flows" ? "<div class=bc-rec><span class=bc-dim>no history to test (fund flows are kept only from 2024; sector funds start in 1998)</span></div>" : "";
    if (id === "ath" && STRICT) return assetRecBase(A_) + strictAth();
    return assetRecBase(A_);
  }
  function assetRecBase(A_) {
    return "<div class=bc-rec><span class='pm-v " + vCls(A_.verdict) + "'>" + esc(A_.verdict) + "</span> <span class=bc-dim>since 2011: " + A_.late.picks + " picks, " + pc(A_.late.excess_3m) + " vs the test stocks over 3 months, beat " + pc(A_.late.beat, 0).replace("+", "") + " of the time</span></div>";
  }
  /* Khalid's buy rule (jh-copp-gate.js). Until its reading is in, nothing is a buy. */
  function coppOf(sym) {
    var g = root && root.JHCoppGate && root.JHCoppGate.gate;
    return g ? g.of(sym) : { open: false, why: "the Copp reading is still being read." };
  }
  function verdictHtml(sym, d, rules) {
    var g = (DOC.macro || {}).gate || {}, v = verdict(rules), macroRows = (DOC.macro || {}).rules || [];
    var cg = coppOf(sym), buy = g.open && v.ok && !v.unknown && cg.open;
    var head = buy ? "BUY" : "DON'T BUY";
    var why = cg.open ? [] : ["<li><b>Your Copp rule:</b> " + esc(cg.why.replace(/^Watch, not a buy: /, "")) + "</li>"];
    macroRows.filter(function (r) { return r.ok === false; }).forEach(function (r) { why.push("<li><b>Market:</b> " + esc(r.label) + " \u2014 " + esc(r.why) + "</li>"); });
    rules.filter(function (r) { return r.required && r.ok === false; }).forEach(function (r) { why.push("<li><b>" + esc(sym) + ":</b> " + esc(r.label) + " \u2014 " + esc(r.why) + "</li>"); });
    var unk = rules.filter(function (r) { return r.required && r.ok == null; });
    var last = d[d.length - 1];
    var h = "<div class='bc-verdict " + (buy ? "buy" : "no") + "'><div class=bc-vh><b>" + head + "</b> <span>" + esc(sym) + " \u00b7 " + esc(f2(last.close, last.close >= 100 ? 2 : 4)) + " on " + esc(ymd(last.time)) + "</span></div>" +
      "<div class=bc-vs>Market rules: <b class='" + (g.open ? "pos" : "neg") + "'>" + (g.open ? "open" : "closed") + "</b> (" + (g.pass || 0) + " of " + (g.read || 0) + " pass) \u00b7 " + esc(sym) + "'s rules: <b class='" + (v.ok ? "pos" : "neg") + "'>" + v.pass + " of " + v.of + " pass</b>" + (v.unknown ? " (" + v.unknown + " could not be checked)" : "") + (v.preferred.length ? " \u00b7 plus: " + rules.filter(function (r) { return !r.required && r.ok; }).map(function (r) { return esc(r.label); }).join("; ") : "") + "</div>";
    if (!buy) h += "<div class=bc-vw>" + (why.length ? "Why not:<ul>" + why.join("") + "</ul>" : "") + (unk.length ? "<div class=bc-dim>Could not check: " + unk.map(function (r) { return esc(r.label) + " (" + esc(r.why) + ")"; }).join("; ") + "</div>" : "") + "</div>";
    else h += "<div class=bc-vw>Every market rule and every rule for " + esc(sym) + " passes.</div>";
    return h + leanHtml(sym, rules) + "</div>";
  }
  /* the softer read (Khalid, 2026-12-21 "Add the score"): the market rules weighted by their 1996-2010 edge, and the asset rules that
     beat the test stocks in 1996-2010; set on those years only, judged on 2011 on. It sits beside the strict verdict, never over it. */
  function assetLean(rules) {
    var lr = (((DOC.record || {}).asset || {}).lean_rules) || [], rd = [];
    rules.forEach(function (r) { if (lr.indexOf(r.id) >= 0 && r.ok != null) rd.push(r); });
    var n = rd.filter(function (r) { return r.ok; }).length;
    return { rules: lr, read: rd, pass: n, good: rd.length > 0 && n * 2 >= rd.length };
  }
  function leanHtml(sym, rules) {
    var L = (DOC.macro || {}).lean, R = (DOC.record || {}).lean;
    if (!L || L.score == null) return "";
    var a = assetLean(rules), on = !!L.on, buy = on && a.good;
    buy = buy && coppOf(sym).open;
    var word = buy ? "LEAN BUY" : "LEAN WAIT";
    var sw = (R && R.switch && R.switch.late) || null;
    return "<div class='bc-lean " + (buy ? "buy" : "no") + "'><b>" + word + "</b> <span class=bc-dim>softer score</span> \u00b7 market " + L.score.toFixed(0) + " of 100 (" + (on ? "at or over" : "under") + " its line of " + L.threshold + ")" +
      (a.rules.length ? " \u00b7 " + esc(sym) + " passes " + a.pass + " of " + a.read.length + " tested asset rules (" + a.rules.map(function (k) { var nm = { own: "own trend", base: "base", resil: "held in the dump", ath: "50% under the high", tech: "technicals", sr3m: "at a 3-month level", theme: "theme heat" }; return esc(nm[k] || k); }).join(", ") + ")" : "") +
      (R ? "<div class=bc-dim>Record: " + esc(verdictWord(R.verdict)) + (sw ? "; as a switch 2011 on " + pc(sw.gate_cagr) + " a year, worst fall " + pc(sw.gate_worst) + ", vs holding " + pc(sw.hold_cagr) + ", worst " + pc(sw.hold_worst) : "") + ". Weights and line set on 1996-2010 only.</div>" : "") + "</div>";
  }
  function recordHtml() {
    var rec = (DOC.record || {}).macro || {}, rows = (DOC.macro || {}).rules || [];
    var h = "<div class=pm-scroll><table class='pm-tbl'><thead><tr><th>Rule</th><th>Passes</th><th>Verdict</th><th class=num>1996-2010 after pass / fail, 13 weeks</th><th class=num>2011 on after pass / fail</th><th class=num>Worst fall after pass / fail (2011 on)</th><th>Read from</th></tr></thead><tbody>";
    rows.concat([{ id: "gate", label: "All market rules together (the gate)" }]).forEach(function (r) {
      var x = rec[r.id]; if (!x) return;
      var E = x.early || {}, L = x.late || {};
      h += "<tr" + (r.id === "gate" ? " class=bench" : "") + "><td class=nm>" + esc(r.label) + "</td><td class=num>" + pc(x.pass_share, 0).replace("+", "") + "</td><td><span class='pm-v " + vCls(x.verdict) + "'>" + esc(verdictWord(x.verdict)) + "</span></td><td class=num>" + pc((E.pass || {}).r13) + " / " + pc((E.fail || {}).r13) + "</td><td class=num>" + pc((L.pass || {}).r13) + " / " + pc((L.fail || {}).r13) + "</td><td class=num>" + pc((L.pass || {}).dd13) + " / " + pc((L.fail || {}).dd13) + "</td><td>" + esc(x.from || DASH) + "</td></tr>";
    });
    h += "</tbody></table></div>";
    var LR = (DOC.record || {}).lean;
    if (LR) {
      var E2 = LR.early || {}, L2 = LR.late || {}, wl = Object.keys(LR.weights || {}).sort(function (a, b) { return LR.weights[b] - LR.weights[a]; });
      h = h.replace("</tbody></table></div>", "<tr class=bench><td class=nm>Softer score (lean buy at " + LR.threshold + " of 100 or more)</td><td class=num>" + pc(LR.pass_share, 0).replace("+", "") + "</td><td><span class='pm-v " + vCls(LR.verdict) + "'>" + esc(verdictWord(LR.verdict)) + "</span></td><td class=num>" + pc((E2.pass || {}).r13) + " / " + pc((E2.fail || {}).r13) + "</td><td class=num>" + pc((L2.pass || {}).r13) + " / " + pc((L2.fail || {}).r13) + "</td><td class=num>" + pc((L2.pass || {}).dd13) + " / " + pc((L2.fail || {}).dd13) + "</td><td>1996</td></tr></tbody></table></div>") +
        "<p class=pm-note>The softer score weighs each market rule by how much better the S&amp;P 500 did over the next 13 weeks after it passed than after it failed in 1996-2010 (rules that did no better weigh nothing): " +
        wl.map(function (k) { var r = rows.filter(function (x) { return x.id === k; })[0]; return esc(r ? r.label.split(" (")[0] : k) + " " + Math.round(100 * LR.weights[k]) + "%"; }).join(", ") + ". Its lean-buy line was also picked on 1996-2010.</p>";
    }
    var sw = (rec.gate || {}).switch || {};
    if (sw.late) h += "<p class=pm-note>As a switch (in the S&amp;P 500 while every market rule passes, in 3-month bills otherwise): 2011 on " + pc(sw.late.gate_cagr) + " a year, worst fall " + pc(sw.late.gate_worst) + ", in the market " + pc(sw.late.time_in, 0).replace("+", "") + " of weeks; holding the S&amp;P 500 " + pc(sw.late.hold_cagr) + " a year, worst fall " + pc(sw.late.hold_worst) + ". 1996-2010: " + (sw.early ? pc(sw.early.gate_cagr) + " vs " + pc(sw.early.hold_cagr) + ", worst fall " + pc(sw.early.gate_worst) + " vs " + pc(sw.early.hold_worst) : DASH) + ".</p>";
    var ar = (DOC.record || {}).asset;
    if (ar) {
      var names = { own: "Own trend", base: "Base: accumulation, near 250/200-day, tight band, not extended", ath: "50% or more under the all-time high", resil: "Held in the last S&P 500 dump, then higher", tech: "Technicals", sr3m: "At 3-month support or resistance", theme: "Its theme warm or hot (theme heat; today's theme membership)", lean: "Softer asset read: half or more of the asset rules that beat the test stocks in 1996-2010", lean_market: "Softer asset read with the market's softer score on", bars_all: "All four bar rules together", bars_all_gate: "All four bar rules with the market gate open" };
      h += "<h3 class=bc-h3>Asset rules, tested on " + (ar.universe || 0) + " large US companies at each " + esc(ar.step || "month end") + " since " + esc(String(ar.first || "1996").slice(0, 4)) + " (" + (ar.readings || 0) + " readings)</h3><div class=pm-scroll><table class=pm-tbl><thead><tr><th>Rule</th><th>Verdict</th><th class=num>1996-2010 picks, 3 months vs the test stocks</th><th class=num>2011 on picks, 3 months vs the test stocks</th><th class=num>Beat (2011 on)</th></tr></thead><tbody>";
      Object.keys(names).forEach(function (k) { var x = ar[k]; if (!x) return; h += "<tr><td class=nm>" + esc(names[k]) + "</td><td><span class='pm-v " + vCls(x.verdict) + "'>" + esc(x.verdict) + "</span></td><td class=num>" + x.early.picks + " \u00b7 " + pc(x.early.excess_3m) + "</td><td class=num>" + x.late.picks + " \u00b7 " + pc(x.late.excess_3m) + "</td><td class=num>" + pc(x.late.beat, 0).replace("+", "") + "</td></tr>"; });
      h += "</tbody></table></div><p class=pm-note>The test stocks are today's large companies, so the record leans on survivors (a stock that fell 50% and never came back is missing). Sector-fund and ETF-flow rules have no long history and are not in this test.</p>";
    }
    return h;
  }
  function toTime(s) { return Date.parse(String(s).slice(0, 10) + "T00:00:00Z"); }
  function drawChart(host, opt) {
    if (!host) return;
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = opt.h || 280, dpr = root.devicePixelRatio || 1;
    var cv = doc.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = doc.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return; g.scale(dpr, dpr);
    var S = opt.series.map(function (s) { return { s: s, pts: s.pts.filter(function (p) { return fin(p[1]); }).map(function (p) { return [toTime(p[0]), p[1], p[0]]; }) }; });
    var t0 = Infinity, t1 = -Infinity, rng = { l: [Infinity, -Infinity], r: [Infinity, -Infinity] };
    S.forEach(function (x) { var ax = x.s.right ? "r" : "l"; x.pts.forEach(function (p) { t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); rng[ax][0] = Math.min(rng[ax][0], p[1]); rng[ax][1] = Math.max(rng[ax][1], p[1]); }); });
    if (t0 === Infinity) { host.innerHTML = "<div class=pm-empty>no data</div>"; return; }
    ["l", "r"].forEach(function (ax) { var R = rng[ax]; if (R[0] === Infinity) return; if (opt.zero && ax === "l") { R[0] = Math.min(R[0], 0); R[1] = Math.max(R[1], 0); } if (R[1] === R[0]) { R[1] += 1; R[0] -= 1; } var pad = (R[1] - R[0]) * 0.06; R[1] += pad; R[0] -= pad; });
    var hasR = rng.r[0] !== Infinity, L = 54, Rm = hasR ? 60 : 10, T = opt.ribbon ? 24 : 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - Rm); }
    function Y(v, ax) { var R = rng[ax || "l"]; return T + (R[1] - v) / (R[1] - R[0]) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    if (opt.ribbon) { var hw = 3.6 * 864e5; opt.ribbon.forEach(function (p) { var t = toTime(p[0]); if (p[1] == null || t < t0 || t > t1) return; g.fillStyle = p[1] ? "rgba(34,197,94,.75)" : "rgba(239,68,68,.55)"; g.fillRect(Math.max(L, X(t - hw)), 4, Math.max(1, X(t + hw) - X(t - hw)), 12); }); }
    g.strokeStyle = "#1c1c1c"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var k = 0; k <= 4; k++) {
      var yy = T + (H - T - B) * (1 - k / 4), vl = rng.l[0] + (rng.l[1] - rng.l[0]) * k / 4;
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - Rm, yy); g.stroke(); g.fillText(opt.fmt ? opt.fmt(vl) : vl.toFixed(1), 2, yy + 3);
      if (hasR) { var vr = rng.r[0] + (rng.r[1] - rng.r[0]) * k / 4; g.fillText(opt.fmtR ? opt.fmtR(vr) : vr.toFixed(0), W - Rm + 4, yy + 3); }
    }
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 80))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var tx = X(Date.UTC(yr, 0, 1)); g.fillText(String(yr), tx - 12, H - 6); g.beginPath(); g.moveTo(tx, T); g.lineTo(tx, H - B); g.stroke(); }
    var sx = X(Date.UTC(2011, 0, 1)); g.strokeStyle = "#F0B42966"; g.setLineDash([2, 4]); g.beginPath(); g.moveTo(sx, T); g.lineTo(sx, H - B); g.stroke(); g.setLineDash([]); g.fillStyle = "#F0B429"; g.fillText("judged from here", sx + 4, H - B - 6);
    if (opt.zero) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - Rm, Y(0)); g.stroke(); g.setLineDash([]); }
    S.forEach(function (x) {
      var s = x.s, ax = s.right ? "r" : "l";
      if (s.bars) { var bw = Math.max(1, (W - L - Rm) / Math.max(1, x.pts.length) * 0.8); x.pts.forEach(function (p) { g.fillStyle = p[1] >= 0 ? UP : DN; var y = Y(p[1], ax), yz = Y(0, ax); g.fillRect(X(p[0]) - bw / 2, Math.min(y, yz), bw, Math.abs(yz - y)); }); return; }
      g.strokeStyle = s.color; g.lineWidth = s.w || 1.5; g.beginPath();
      x.pts.forEach(function (p, i) { var px_ = X(p[0]), py = Y(p[1], ax); if (i) g.lineTo(px_, py); else g.moveTo(px_, py); });
      g.stroke();
    });
    var lx = L + 6; g.font = "10.5px IBM Plex Mono, monospace";
    opt.series.forEach(function (s) { if (!s.name) return; g.fillStyle = s.color || UP; g.fillRect(lx, T + 4, 9, 9); g.fillStyle = "#cfcfcf"; var t = s.name + (s.right ? " (right)" : ""); g.fillText(t, lx + 13, T + 12); lx += 22 + g.measureText(t).width; });
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, t = t0 + (x - L) / (W - L - Rm) * (t1 - t0), lines = [];
      S.forEach(function (Sx) {
        var best = null; for (var i = 0; i < Sx.pts.length; i++) { if (Sx.pts[i][0] <= t) best = Sx.pts[i]; else break; }
        if (best && Sx.s.name) { if (!lines.length) lines.push(String(best[2]).slice(0, 10)); var f = Sx.s.right ? opt.fmtR : opt.fmt; lines.push("<span style='color:" + (Sx.s.color || UP) + "'>\u25cf</span> " + esc(Sx.s.name) + " " + (f ? f(best[1]) : best[1].toFixed(2))); }
      });
      if (opt.ribbon && lines.length) { var rb = null; opt.ribbon.forEach(function (p) { if (toTime(p[0]) <= t) rb = p; }); if (rb) lines.push("rule " + (rb[1] == null ? "not readable" : rb[1] ? "passed" : "failed")); }
      if (!lines.length) return;
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 280, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  function yoy(dates, vals, kind) {
    var out = [];
    for (var i = 52; i < vals.length; i++) {
      var a = vals[i], b = vals[i - 52];
      if (!fin(a) || !fin(b)) { out.push([dates[i], null]); continue; }
      out.push([dates[i], kind === "level" ? (b ? 100 * (a / b - 1) : null) : a - b]);
    }
    return out;
  }
  function drawMacroChart() {
    if (!HIST || !$("bc-mchart")) return;
    var sp = MACRO_SERIES[chartRule] || [], dates = HIST.dates, ser = HIST.series || {};
    var rib = (HIST.rules[chartRule] || []).map(function (v, i) { return [dates[i], v == null ? null : !!v]; });
    var kind = (sp[0] || [])[2];
    var series = sp.map(function (s, i) {
      var vals = ser[s[0]] || [];
      if (chartView === "yoy") return { name: s[1] + (s[2] === "level" ? " % on a year" : " change on a year"), color: COLORS[i], bars: sp.length === 1, pts: yoy(dates, vals, s[2]) };
      return { name: s[1], color: COLORS[i], pts: dates.map(function (d, k) { return [d, s[2] === "pct" && fin(vals[k]) ? 100 * vals[k] : vals[k]]; }) };
    });
    if (chartRule !== "spx" && chartView === "level") series.push({ name: "S&P 500", color: "#555", right: true, w: 1, pts: dates.map(function (d, k) { return [d, ser.spx[k]]; }) });
    var fmt = chartView === "yoy" ? function (v) { return (v >= 0 ? "+" : "") + v.toFixed(1); } : kind === "pct" ? function (v) { return v.toFixed(1) + "%"; } : function (v) { return Math.abs(v) >= 1e5 ? (v / 1e6).toFixed(2) + "T" : Math.abs(v) >= 1000 ? v.toFixed(0) : v.toFixed(2); };
    drawChart($("bc-mchart"), { series: series, ribbon: rib, zero: chartView === "yoy" || kind === "pct", fmt: fmt, fmtR: function (v) { return v.toFixed(0); }, h: 300 });
  }
  function gateChart() {
    if (!HIST || !$("bc-gchart")) return;
    var rib = HIST.gate.map(function (v, i) { return [HIST.dates[i], !!v]; });
    drawChart($("bc-gchart"), { series: [{ name: "S&P 500 (green ribbon: every market rule passed that week)", color: AMB, pts: HIST.dates.map(function (d, k) { return [d, HIST.series.spx[k]]; }) }], ribbon: rib, h: 260, fmt: function (v) { return v.toFixed(0); } });
  }
  /* the rule's number as the page shows it: his rules in his order, the ones he added later lettered after the rule they sit beside */
  function numLabel(n) { var L = { 3.1: "3b", 3.2: "3c", 6.1: "6b", 8.5: "8b", 8.6: "8c", 8.7: "8d", 12.5: "12b", 14.5: "14b" }; return L[n] || String(n); }
  function ruleChips() {
    var rows = (DOC.macro || {}).rules || [];
    return rows.map(function (r) { return "<button type=button data-bc-chart='" + esc(r.id) + "' class='" + (r.id === chartRule ? "on" : "") + "'>" + esc(numLabel(r.n)) + ". " + esc(r.label.split(" (")[0]) + "</button>"; }).join("");
  }

  // ---------------------------------------------------------------- his brain-note principles (data/brain-check.json "wisdom", summarized
  // ideas only, never the notes themselves). Items the checklist already reads point to that rule; two more are worked out here from
  // the same bars; the rest are listed by theme as principles to keep in mind. None of them changes the verdict.
  var BRAIN = null, BRAIN_P = null;
  function brainDoc() { if (!BRAIN_P) BRAIN_P = getJSON("/data/brain-check.json").then(function (b) { BRAIN = b; return b; }).catch(function () { return null; }); return BRAIN_P; }
  function brainChecks(d, rules) {
    var T = root.JHDockTech, out = [], c = d[d.length - 1].close;
    try {
      var sr = T.srLevels(d), up = [], dn = [];
      sr.resistance.concat(sr.at).concat(sr.support).forEach(function (l) { if (l.v > c * 1.005) up.push(l.v); else if (l.v < c * 0.995) dn.push(l.v); });
      if (up.length && dn.length) {
        var res = Math.min.apply(null, up), sup = Math.max.apply(null, dn), rw = res / c - 1, rk = 1 - sup / c;
        out.push({ key: "g8_053", ok: rw >= rk, why: "next 3-month resistance " + pxS(res) + " (" + pcS(rw) + ") vs support " + pxS(sup) + " (" + pcS(-rk) + "): reward " + (rw / rk).toFixed(1) + " times the risk" });
      } else out.push({ key: "g8_053", ok: null, why: "no 3-month level on " + (up.length ? "the downside" : "the upside") });
    } catch (e) { out.push({ key: "g8_053", ok: null, why: "levels not read" }); }
    var own = rules.filter(function (r) { return r.id === "own"; })[0], fr = own && own.data && own.data.frames;
    if (fr && fr["1M"] && fr["1W"] && fr["1D"]) {
      var all = fr["1M"] === "Ascending" && fr["1W"] === "Ascending" && fr["1D"] === "Ascending";
      out.push({ key: "g7_104", ok: all, why: "monthly " + lowerOr(fr["1M"]) + ", weekly " + lowerOr(fr["1W"]) + ", daily " + lowerOr(fr["1D"]) });
    }
    return out;
  }
  function brainHtml(d, rules) {
    var W = BRAIN && BRAIN.wisdom;
    if (!W) return "<div class=pm-empty>Your principles appear here once the brain notes engine publishes them.</div>";
    var mine = [];
    ["checklist", "behavior"].forEach(function (k) { (W[k] || []).forEach(function (w) { if ((w.engines || []).indexOf("buy-check") >= 0) mine.push({ w: w, kind: k }); }); });
    if (!mine.length) return "<div class=pm-empty>No buying principles are marked for the checklist yet.</div>";
    var BRAIN_COVERED = { g7_016: "ath", g7_031: "base", g7_073: "sector", g7_030: "sector", g7_064: "sector", g7_052: "own", g7_025: "base", g7_029: "base", g7_096: "ath" };
    var byKey = {}; mine.forEach(function (m) { byKey[m.w.key] = m.w; });
    var checks = brainChecks(d, rules).filter(function (x) { return byKey[x.key]; });
    var rid = {}; rules.forEach(function (r) { rid[r.id] = r; });
    var h = "";
    if (checks.length) h += "<h4>Worked out for " + esc(curSym || "") + "</h4><div class=bc-grid>" + checks.map(function (x) {
      var w = byKey[x.key];
      return "<div class='bc-card " + (x.ok === true ? "ok" : x.ok === false ? "no" : "na") + "'><div class=bc-ch>" + mark(x.ok) + " <span>" + esc(w.theme) + ": " + esc(w.idea.slice(0, 140)) + "</span></div><div class=bc-why>" + esc(x.why) + "</div><div class=bc-rec>Not tested on history; shown beside the rules, not counted.</div></div>";
    }).join("") + "</div>";
    var cov = mine.filter(function (m) { return BRAIN_COVERED[m.w.key] && rid[BRAIN_COVERED[m.w.key]]; });
    if (cov.length) h += "<h4>Already read by a rule above</h4><ul class=pm-list>" + cov.map(function (m) { var r = rid[BRAIN_COVERED[m.w.key]]; return "<li>" + mark(r.ok) + " <b>" + esc(m.w.theme) + ":</b> " + esc(m.w.idea) + " <span class=bc-dim>(rule " + esc(String(r.n)) + ", " + esc(r.label) + ")</span></li>"; }).join("") + "</ul>";
    var done = {}; checks.forEach(function (x) { done[x.key] = 1; }); cov.forEach(function (m) { done[m.w.key] = 1; });
    var rest = mine.filter(function (m) { return !done[m.w.key]; }), themes = {};
    rest.forEach(function (m) { (themes[m.w.theme] = themes[m.w.theme] || []).push(m); });
    h += "<h4>Principles to keep in mind (" + rest.length + ")</h4>" + Object.keys(themes).sort().map(function (t) {
      return "<details class=pm-det><summary><b>" + esc(t) + "</b> \u00b7 " + themes[t].length + "</summary><ul class=pm-list>" + themes[t].map(function (m) {
        return "<li>" + esc(m.w.idea) + (m.w.investor ? " <span class=bc-dim>(" + esc(m.w.investor) + ")</span>" : "") + (m.kind === "behavior" ? " <i class=bc-pref>habit</i>" : "") + "</li>"; }).join("") + "</ul></details>";
    }).join("");
    return h + "<p class=pm-note>From your brain notes, as the brain check engine summarizes them (its own words; the notes stay private). The two worked-out checks are extra reads with no tested record yet, so the verdict at the top does not use them.</p>";
  }

  var seq = 0;
  function go(sym) {
    sym = String(sym || "").trim().toUpperCase();
    if (!sym) return;
    if ($("bc-sym")) $("bc-sym").value = sym;
    try { root.history.replaceState(null, "", "?s=" + encodeURIComponent(sym) + root.location.hash); } catch (e) {}
    var my = ++seq;
    curSym = sym; root.jhActive = sym;
    $("bc-verdict").innerHTML = "<div class=pm-empty>Reading " + esc(sym) + "\u2026</div>";
    $("bc-asset").innerHTML = "";
    Promise.all([loadBars(sym), spyBars ? Promise.resolve(spyBars) : loadBars("SPY")]).then(function (x) {
      if (my !== seq) return;
      var d = x[0]; spyBars = x[1];
      if (!d || d.length < 60) { $("bc-verdict").innerHTML = "<div class=pm-empty>No daily price history found for " + esc(sym) + ". Try the ticker as Yahoo spells it (BTC-USD, GC=F, ^GSPC).</div>"; return; }
      curBars = d;
      return contextFor(sym, d).then(function (ctx) {
        if (my !== seq) return;
        var rules = assetRules(d, ctx, root.JHDockTech);
        var say = function () { if (my === seq) $("bc-verdict").innerHTML = verdictHtml(sym, d, rules); };
        say(); if (!(root.JHCoppGate && root.JHCoppGate.gate)) doc.addEventListener("jh-copp-gate", say, { once: true });
        $("bc-asset").innerHTML = assetCards(rules) + "<p class=pm-note>Read in your browser from " + esc(sym) + "'s full daily history (" + esc(ymd(d[0].time)) + " to " + esc(ymd(d[d.length - 1].time)) + ") with the chart's own technical math; the screener reads every stock with the same rules.</p>";
        $("bc-coname").textContent = sym;
        drawTabBar(); drawTab(curTab);
        doc.body.setAttribute("data-bc-asset", sym);
        brainDoc().then(function () { if (my === seq && $("bc-brain")) { $("bc-brain").innerHTML = brainHtml(d, rules); doc.body.setAttribute("data-bc-brain", sym); } });
      });
    }).catch(function (e) { if (my === seq) $("bc-verdict").innerHTML = "<div class=pm-empty>Could not read " + esc(sym) + " (" + esc(e && e.message) + ").</div>"; });
  }
  function mount() {
    getJSON("/data/buy-check.json").then(function (d) {
      DOC = d;
      if (!d) { $("bc-macro").innerHTML = "<div class=pm-empty>The checklist engine has not published yet.</div>"; return; }
      var g = d.macro.gate;
      $("bc-gate").innerHTML = "<div class='bc-gatehead " + (g.open ? "open" : "closed") + "'>Market rules: <b>" + (g.open ? "OPEN" : "CLOSED") + "</b> \u00b7 " + g.pass + " of " + g.read + " pass" + (g.failed.length ? " \u00b7 failing: " + g.failed.map(function (k) { var r = d.macro.rules.filter(function (x) { return x.id === k; })[0]; return esc(r ? r.label.split(" (")[0] : k); }).join(", ") : "") + " <span class=bc-dim>as of " + esc(d.as_of) + "</span></div>";
      $("bc-macro").innerHTML = macroCards();
      $("bc-mchips").innerHTML = ruleChips();
      $("bc-record").innerHTML = recordHtml();
      getJSON("/data/tool-verdicts.json").then(function (tv) {
        if (!tv || !tv.tools) return; STRICT = {}; tv.tools.forEach(function (t) { STRICT[t.id] = t; });
        var x = strictAth(); if (x && $("bc-record")) $("bc-record").insertAdjacentHTML("beforeend", "<h3 class=bc-h3>Strict re-test of the 50% rule</h3>" + x);
        doc.body.setAttribute("data-bc-strict", "1");
      });
      if (d.inputs_missing && d.inputs_missing.length) $("bc-notes").textContent = "Inputs not read on the last run: " + d.inputs_missing.join("; ");
      $("bc-ready") && $("bc-ready").setAttribute("data-bc-ready", "1");
      doc.body.setAttribute("data-bc-ready", "1");
      var q = /[?&]s=([^&#]+)/.exec(root.location.search);
      go(q ? decodeURIComponent(q[1]) : "SPY");
    });
    getJSON("/data/buy-check/history.json").then(function (h) { HIST = h; if (h) { drawMacroChart(); gateChart(); doc.body.setAttribute("data-bc-hist", "1"); } });
    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-bc-tab],[data-bc-chart],[data-bc-view],[data-bc-go],[data-bc-rule]") : null;
      if (!t) return;
      if (t.hasAttribute("data-bc-tab")) { curTab = t.getAttribute("data-bc-tab"); drawTabBar(); drawTab(curTab); }
      else if (t.hasAttribute("data-bc-chart") || t.hasAttribute("data-bc-rule")) { chartRule = t.getAttribute("data-bc-chart") || t.getAttribute("data-bc-rule"); $("bc-mchips").innerHTML = ruleChips(); drawMacroChart(); if (t.hasAttribute("data-bc-rule") && $("s-mchart")) $("s-mchart").scrollIntoView({ behavior: "smooth" }); }
      else if (t.hasAttribute("data-bc-view")) { chartView = t.getAttribute("data-bc-view"); Array.prototype.forEach.call(doc.querySelectorAll("[data-bc-view]"), function (b) { b.classList.toggle("on", b === t); }); drawMacroChart(); }
      else if (t.hasAttribute("data-bc-go")) { e.preventDefault(); go(t.getAttribute("data-bc-go")); }
    });
    var f = $("bc-form");
    if (f) f.addEventListener("submit", function (e) { e.preventDefault(); go($("bc-sym").value); });
    root.addEventListener("resize", function () { drawMacroChart(); gateChart(); });
  }

  // ---------------------------------------------------------------- the screener page
  var SCR = null, filt = { show: "fits", kind: "all", sort: null };
  function screenRows() {
    var rows = (SCR && SCR.rows) || [];
    return rows.filter(function (r) {
      if (r.sym === "^GSPC") return true;
      if (filt.kind !== "all" && r.kind !== filt.kind) return false;
      if (filt.show === "fits") return r.fits_known;
      if (filt.show === "one") return r.fits_known || r.fail === 1;
      if (filt.show === "two") return r.fail <= 2;
      if (filt.show === "ath") return r.ok.ath === true;
      if (filt.show === "lean") return r.lean && r.lean !== "lean wait";
      return true;
    });
  }
  function drawScreen() {
    var rows = screenRows(), cols = SCR.rules, H = SCR.head;
    var short = { own: "Own trend", sector: "Sector + leaders", flows: "ETF money in", base: "Base", resil: "Held in dump", ath: "50% under high", tech: "Technicals", sr3m: "At 3M level", theme: "Theme heat" };
    var h = "<div class=pm-scroll><table class='pm-tbl bc-scr'><thead><tr><th>#</th><th>Symbol</th><th>Name</th><th>Kind</th><th>Sector / class</th>" + cols.map(function (c) { return "<th title='" + esc(SCR.labels[c]) + "'>" + esc(short[c] || c) + "</th>"; }).join("") + "<th>Softer score</th><th class=num>Rules passed</th><th class=num>From all-time high</th><th class=num>RSI</th><th>Patterns</th><th class=num>Price</th></tr></thead><tbody>";
    rows.slice(0, 600).forEach(function (r, i) {
      h += "<tr class='" + (r.sym === "^GSPC" ? "bench" : r.fits_known ? "pick" : "") + "' data-bc-go='" + esc(r.sym) + "'><td class=num>" + (i + 1) + "</td><td class=nm><a href='/buy-check.html?s=" + encodeURIComponent(r.sym) + "'>" + esc(r.sym) + "</a>" + (r.leader ? " <i class=bc-lead>leader</i>" : "") + "</td><td>" + esc(String(r.name || "").slice(0, 34)) + "</td><td>" + esc(r.kind) + "</td><td>" + esc(r.sector || DASH) + "</td>" +
        cols.map(function (c) { return "<td title='" + esc((r.why || {})[c] || "") + "'>" + mark(r.ok[c]) + "</td>"; }).join("") +
        "<td>" + esc(r.lean || DASH) + "</td><td class=num>" + r.pass + " of " + (r.pass + r.fail + r.unknown) + "</td><td class=num>" + pc(r.from_ath, 0) + "</td><td class=num>" + (fin(r.rsi) ? r.rsi.toFixed(0) : DASH) + "</td><td>" + esc((r.patterns || []).join(", ") || DASH) + "</td><td class=num>" + esc(f2(r.px, r.px >= 100 ? 2 : 4)) + "</td></tr>";
    });
    h += "</tbody></table></div>" + (rows.length > 600 ? "<p class=pm-note>First 600 of " + rows.length + " shown.</p>" : "");
    $("bs-table").innerHTML = rows.length > 1 ? h : h + "<div class=pm-empty>Nothing passes this filter today.</div>";
  }
  function mountScreener() {
    Promise.all([getJSON("/data/buy-check/screener.json"), getJSON("/data/buy-check.json")]).then(function (x) {
      SCR = x[0]; DOC = x[1];
      if (!SCR) { $("bs-table").innerHTML = "<div class=pm-empty>The screener has not published yet.</div>"; return; }
      var H = SCR.head, g = (DOC && DOC.macro && DOC.macro.gate) || { open: H.gate_open, failed: H.gate_failed || [] };
      $("bs-head").innerHTML = "<div class='bc-gatehead " + (g.open ? "open" : "closed") + "'>Market rules: <b>" + (g.open ? "OPEN" : "CLOSED") + "</b>" + (g.open ? "" : " \u00b7 no buy today, whatever passes below") + (g.failed && g.failed.length ? " \u00b7 failing: " + esc(g.failed.join(", ")) : "") + "</div>" +
        "<div class=pm-tiles><div class=pm-tile><div class=lbl>Screened</div><div class=big>" + H.screened + "</div><div class=say>" + H.stocks + " stocks, " + H.etfs + " ETFs, " + H.assets + " asset-class markets</div></div>" +
        "<div class=pm-tile><div class=lbl>Fit every asset rule</div><div class='big " + (H.fits ? "pos" : "") + "'>" + H.fits + "</div><div class=say>" + esc((H.top || []).join(", ") || "none today") + "</div></div>" +
        "<div class=pm-tile><div class=lbl>One rule away</div><div class=big>" + H.one_away + "</div><div class=say>" + esc((H.near || []).join(", ") || DASH) + "</div></div>" +
        (H.lean ? "<div class=pm-tile><div class=lbl>Softer score: lean buy</div><div class='big " + (H.lean.lean_buy ? "pos" : "") + "'>" + H.lean.lean_buy + "</div><div class=say>" + H.lean.asset_good + " lean good; market " + (H.lean.market && H.lean.market.score != null ? H.lean.market.score.toFixed(0) + " of 100, line " + H.lean.market.threshold : "n/a") + "</div></div>" : "") +
        "<div class=pm-tile><div class=lbl>Buy now (rules + market)</div><div class='big " + (H.buy_now ? "pos" : "neg") + "'>" + H.buy_now + "</div><div class=say>as of " + esc(H.as_of) + "</div></div></div>" +
        "<p class=pm-note>Each rule passed by: " + Object.keys(H.pass_counts || {}).map(function (k) { return esc(k) + " " + H.pass_counts[k]; }).join(" \u00b7 ") + "</p>";
      doc.body.setAttribute("data-bs-ready", "1");
      drawScreen();
    });
    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-bs-show],[data-bs-kind],tr[data-bc-go]") : null;
      if (!t) return;
      if (t.hasAttribute("data-bs-show")) { filt.show = t.getAttribute("data-bs-show"); Array.prototype.forEach.call(doc.querySelectorAll("[data-bs-show]"), function (b) { b.classList.toggle("on", b === t); }); drawScreen(); }
      else if (t.hasAttribute("data-bs-kind")) { filt.kind = t.getAttribute("data-bs-kind"); Array.prototype.forEach.call(doc.querySelectorAll("[data-bs-kind]"), function (b) { b.classList.toggle("on", b === t); }); drawScreen(); }
      else if (t.tagName === "TR" && !(e.target.closest && e.target.closest("a"))) root.location.href = "/buy-check.html?s=" + encodeURIComponent(t.getAttribute("data-bc-go"));
    });
  }
  API.mount = mount; API.mountScreener = mountScreener; API.loadBars = loadBars; API.yahooSym = yahooSym; API.toBars = toBars;
})(typeof window !== "undefined" ? window : this);
