/* jh-quant-tools.js 1.2.0 (2026-12-19) - the page behind /quant-tools.html. 1.2.0 adds the third batch (Khalid, 2026-12-19 12:57 UTC:
   "Add more proven hedge funds and institutional investors tools that my system dont have. Start with the most popular ones"):
   six timing tools (calendar effects, VIX term structure, SKEW, risk appetite, CAPE valuation, Fed net liquidity) with today's
   readings, their scorecard and six gauges since 1996 with a change-on-a-year view (/data/quant-tools/timing.json). 1.1.0 adds the second batch (Khalid, 2026-12-19 04:49 UTC:
   "I loveeeee these mathematical formulas keep adding whatever ones that you think would improve my system"): six more tools
   with their scorecard, three market gauges since 1996 (volatility risk premium, credit spread trend, fragility) with a
   change-on-a-year view, and a risk board of every market (drawdown, Ulcer, Martin, Sortino, Calmar, correlation and crash
   link with the S&P 500, CUSUM break), leaders by Martin ratio at the top and the S&P 500 pinned first.
   Khalid, 2026-12-19: "Any other mathematical tools worth adding to my system? Focus on the widely used by hedge funds and
   institutional invetsors first" ... "Test and add all 8".
   Reads /data/quant-tools.json and /data/quant-tools/history.json (engine justhodl-quant-tools, daily 23:15 UTC). Draws
   today's S&P 500 read, the eight tools' tested scorecard (picked on 1996-2010, checked on 2011-2026), the board of 43
   markets (S&P 500 first), the market regime since 1996 with how every market did in each state, the momentum portfolio,
   the carry basket and currency ranks, and the S&P 500's volatility, position size, tail loss and Hurst since 1996 with a
   change-on-a-year view. Pure helpers are exported for tests/quant-tools-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.3.0";
  function oldMonth() { var t = new Date(); t.setUTCMonth(t.getUTCMonth() - 3); return t.toISOString().slice(0, 7); }
  var COL = { up: "#22c55e", dn: "#ef4444", amber: "#f59e0b", blue: "#42a5f5", cyan: "#22d3ee", grey: "#8c8c8c", calm: "#22c55e", stressed: "#f59e0b", crisis: "#ef4444", acc: "#F0B429" };
  var TOOL_NAMES = { momentum: "12-1 momentum", voltarget: "Vol target size", garch: "GARCH volatility", regime: "Market regime (HMM)", hurst: "Hurst exponent", carry: "Carry", kalman: "Kalman trend", cvar: "CVaR (expected shortfall)" };
  var CLS = { equity: "Stocks", sector: "Sectors", bond: "Bonds", commodity: "Commodities", currency: "Currencies", crypto: "Crypto" };

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x * 100).toFixed(nd == null ? 1 : nd) + "%" : "\u2014"; }
  function p0(x) { return num(x) ? Math.round(x * 100) + "%" : "\u2014"; }
  function f2(x) { return num(x) ? x.toFixed(2) : "\u2014"; }
  function sgn(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x).toFixed(nd == null ? 1 : nd) : "\u2014"; }
  function verdictTag(v) { return v === "edge" ? "<span class='qt-v edge'>TESTED EDGE</span>" : (v === "risk" ? "<span class='qt-v risk'>CUTS RISK</span>" : "<span class='qt-v none'>NO EDGE</span>"); }

  /* yearly returns from monthly simple returns [[YYYY-MM, r], ...] (column c) */
  function yearly(rows, c) {
    var out = {}, order = [];
    (rows || []).forEach(function (x) { var y = String(x[0]).slice(0, 4), v = x[c == null ? 1 : c]; if (!num(v)) return; if (!(y in out)) { out[y] = 1; order.push(y); } out[y] *= 1 + v; });
    return order.map(function (y) { return [y, out[y] - 1]; });
  }
  function cumulative(rows, c) { var acc = 1; return (rows || []).filter(function (x) { return num(x[c]); }).map(function (x) { acc *= 1 + x[c]; return [x[0], acc]; }); }
  /* board order: S&P 500 pinned first, then by class in the engine's order, or by a column */
  function sortBoard(rows, key, dir) {
    var spx = rows.filter(function (r) { return r.id === "SPY"; }), rest = rows.filter(function (r) { return r.id !== "SPY"; });
    if (key) {
      rest = rest.slice().sort(function (a, b) {
        var x = key(a), y = key(b);
        if (!num(x) && !num(y)) return 0; if (!num(x)) return 1; if (!num(y)) return -1;
        return dir * (x - y);
      });
    }
    return spx.concat(rest);
  }
  function toTime(s) { s = String(s); if (s.length === 7) s += "-15"; return Date.parse(s + "T00:00:00Z"); }
  /* value a year earlier in a dated series (for the change-on-a-year view) */
  function yoyChange(pts) {
    var out = [], j = 0;
    for (var i = 0; i < pts.length; i++) {
      var t = pts[i][0] - 365.25 * 86400000;
      while (j + 1 < i && pts[j + 1][0] <= t) j++;
      if (pts[j][0] <= t && t - pts[j][0] < 40 * 86400000 && num(pts[j][1]) && num(pts[i][1])) out.push([pts[i][0], pts[i][1] - pts[j][1]]);
    }
    return out;
  }

  /* ---------------------------------------------------------------- small canvas charts */
  function lineChart(host, opt) {
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = opt.h || 240, dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = document.createElement("div"); tip.className = "qt-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr);
    var all = []; opt.series.forEach(function (s) { s.pts.forEach(function (p) { if (num(p[1])) all.push(p); }); });
    if (!all.length) { host.innerHTML = "<div class='qt-empty'>no data</div>"; return; }
    var t0 = Infinity, t1 = -Infinity, lo = Infinity, hi = -Infinity;
    all.forEach(function (p) { t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); var v = opt.log ? Math.log(p[1]) : p[1]; lo = Math.min(lo, v); hi = Math.max(hi, v); });
    if (opt.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) { hi += 1; lo -= 1; }
    var pad = (hi - lo) * 0.06; hi += pad; lo -= pad;
    var L = 52, R = 10, T = 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - R); }
    function Y(v) { v = opt.log ? Math.log(v) : v; return T + (hi - v) / (hi - lo) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    g.strokeStyle = "#1c1c1c"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var k = 0; k <= 4; k++) {
      var vv = lo + (hi - lo) * k / 4, yy = T + (H - T - B) * (1 - k / 4), lab = opt.log ? Math.exp(vv) : vv;
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - R, yy); g.stroke();
      g.fillText(opt.fmt ? opt.fmt(lab) : lab.toFixed(1), 4, yy + 3);
    }
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 90))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var tx = X(Date.UTC(yr, 0, 1)); g.fillText(String(yr), tx - 12, H - 6); g.beginPath(); g.moveTo(tx, T); g.lineTo(tx, H - B); g.stroke(); }
    if (opt.zero) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - R, Y(0)); g.stroke(); g.setLineDash([]); }
    (opt.bands || []).forEach(function (b) { g.fillStyle = b.color; g.fillRect(X(b.a), T, Math.max(1, X(b.b) - X(b.a)), H - T - B); });
    opt.series.forEach(function (s) {
      g.strokeStyle = s.color; g.lineWidth = s.w || 1.6; g.setLineDash(s.dash ? [4, 3] : []);
      g.beginPath(); var on = false;
      s.pts.forEach(function (p) { if (!num(p[1]) || (opt.log && p[1] <= 0)) { on = false; return; } var x = X(p[0]), y = Y(p[1]); if (on) g.lineTo(x, y); else { g.moveTo(x, y); on = true; } });
      g.stroke(); g.setLineDash([]);
    });
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, t = t0 + (x - L) / (W - L - R) * (t1 - t0);
      var lines = [new Date(t).toISOString().slice(0, opt.monthly ? 7 : 10)];
      opt.series.forEach(function (s) {
        var best = null; for (var i = 0; i < s.pts.length; i++) { if (s.pts[i][0] <= t) best = s.pts[i]; else break; }
        if (best && num(best[1])) lines.push("<span style='color:" + s.color + "'>\u25cf</span> " + esc(s.name) + " " + (opt.fmt ? opt.fmt(best[1]) : best[1].toFixed(2)));
      });
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 190, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  function stackChart(host, d, p) {
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = 200, dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px";
    var tip = document.createElement("div"); tip.className = "qt-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g || !d.length) return; g.scale(dpr, dpr);
    var t = d.map(toTime), t0 = t[0], t1 = t[t.length - 1], L = 40, R = 8, T = 8, B = 22;
    function X(x) { return L + (x - t0) / (t1 - t0 || 1) * (W - L - R); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    var cols = [COL.calm, COL.stressed, COL.crisis];
    for (var i = 0; i < d.length - 1; i++) {
      var x0 = X(t[i]), x1 = Math.max(x0 + 1, X(t[i + 1])), y = T;
      for (var s = 0; s < 3; s++) { var h = (p[i][s] || 0) / 100 * (H - T - B); g.fillStyle = cols[s]; g.globalAlpha = 0.85; g.fillRect(x0, y, x1 - x0, h); y += h; }
    }
    g.globalAlpha = 1; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace";
    ["100%", "50%", "0%"].forEach(function (lab, k) { g.fillText(lab, 2, T + (H - T - B) * k / 2 + 4); });
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 90))));
    for (var yr = y0 + 1; yr <= y1; yr += step) g.fillText(String(yr), X(Date.UTC(yr, 0, 1)) - 12, H - 6);
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, tt = t0 + (x - L) / (W - L - R) * (t1 - t0), j = 0;
      while (j + 1 < t.length && t[j + 1] <= tt) j++;
      tip.innerHTML = esc(d[j]) + "<br><span style='color:" + COL.calm + "'>calm</span> " + p[j][0] + "% \u00b7 <span style='color:" + COL.stressed + "'>stressed</span> " + p[j][1] + "% \u00b7 <span style='color:" + COL.crisis + "'>crisis</span> " + p[j][2] + "%";
      tip.style.display = "block"; tip.style.left = Math.min(W - 260, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  function yearBars(rows) {
    var mx = 0; rows.forEach(function (r) { mx = Math.max(mx, Math.abs(r[1])); });
    return "<div class='qt-years'>" + rows.map(function (r) {
      var w = mx ? Math.round(Math.abs(r[1]) / mx * 100) : 0;
      return "<div class='qt-yr'><span class='y'>" + r[0] + "</span><span class='bar'><i style='width:" + w + "%;background:" + (r[1] >= 0 ? COL.up : COL.dn) + "'></i></span><span class='v " + (r[1] >= 0 ? "pos" : "neg") + "'>" + pc(r[1]) + "</span></div>";
    }).join("") + "</div>";
  }

  /* ---------------------------------------------------------------- sections */
  /* 1.3.0 (Khalid, 2026-12-21 22:02 UTC, "Build all three": proven tools first, the ones with no edge in a reference group): every
     scorecard and today's tiles go by the verdict in this page's own record, so a tool moves by itself when its test changes */
  var V_ORDER = { edge: 0, risk: 1 }, V_HEAD = ["Proven: held up in testing", "Cuts risk: smaller falls, no extra return", "Reference: tested, no edge"];
  function vRank(v) { return v in V_ORDER ? V_ORDER[v] : 2; }
  function rowsByVerdict(html) {
    return html.replace(/<tbody>([\s\S]*?)<\/tbody>/, function (_, body) {
      var rows = (body.match(/<tr[\s\S]*?<\/tr>/g) || []).map(function (t, i) { var m = /class='qt-v (\w+)'/.exec(t); return { t: t, i: i, k: vRank(m && m[1]) }; });
      rows.sort(function (a, b) { return a.k - b.k || a.i - b.i; });
      var last = -1;
      return "<tbody>" + rows.map(function (x) { var h = x.k !== last ? "<tr class='grp' data-v='" + x.k + "'><td colspan='5'>" + V_HEAD[x.k] + "</td></tr>" : ""; last = x.k; return h + x.t; }).join("") + "</tbody>";
    });
  }
  /* keys: the record each tile belongs to, in the order the tiles are written */
  function tilesByVerdict(html, record, keys) {
    var open = "<div class='qt-tiles'>", parts = html.slice(open.length, -6).split("<div class='qt-tile'>").slice(1);
    if (html.indexOf(open) !== 0 || parts.length !== keys.length) return html;
    return open + parts.map(function (t, i) { var v = ((record || {})[keys[i]] || {}).verdict; return { t: t.replace("</div>", " " + (v ? verdictTag(v) : "") + "</div>"), i: i, k: v ? vRank(v) : 2 }; })
      .sort(function (a, b) { return a.k - b.k || a.i - b.i; }).map(function (x) { return "<div class='qt-tile'>" + x.t; }).join("") + "</div>";
  }
  function today(doc) { return tilesByVerdict(todayRaw(doc), doc.record, ["regime", "voltarget", "garch", "momentum", "kalman", "cvar", "hurst", "carry"]); }
  function todayRaw(doc) {
    var s = (doc.board || [])[0] || {}, rg = (doc.regime || {}).now || {}, cb = ((doc.carry || {}).basket || {}).now || [];
    var longs = cb.filter(function (x) { return x.side === "long"; }).map(function (x) { return x.cur; }).join(" "), shorts = cb.filter(function (x) { return x.side === "short"; }).map(function (x) { return x.cur; }).join(" ");
    function tile(lbl, big, cls, say) { return "<div class='qt-tile'><div class='lbl'>" + lbl + "</div><div class='big " + (cls || "") + "'>" + big + "</div><div class='say'>" + say + "</div></div>"; }
    var m = s.momentum || {}, g = s.garch || {}, v = s.voltarget || {}, k = s.kalman || {}, c = s.cvar || {}, h = s.hurst || {};
    return "<div class='qt-tiles'>" +
      tile("Market regime", esc(String(rg.state || "\u2014").toUpperCase()), rg.state === "crisis" ? "neg" : (rg.state === "calm" ? "pos" : "warn"),
        "calm " + p0((rg.p || [])[0]) + " \u00b7 stressed " + p0((rg.p || [])[1]) + " \u00b7 crisis " + p0((rg.p || [])[2]) + "<br>tested stock exposure <b>" + p0(rg.exposure) + "</b> \u00b7 " + (rg.days || 0) + " days in this state") +
      tile("S&P 500 position size", f2(v.size) + "x", v.size < 0.75 ? "warn" : "pos", "risk " + p0(g.vol_21d) + " a year vs normal " + p0(v.normal_vol) + "<br>" + (v.size < 0.75 ? "hold less than usual" : (v.size > 1.25 ? "calmer than usual" : "near normal size"))) +
      tile("GARCH volatility, next 21 days", p0(g.vol_21d), g.pct > 80 ? "warn" : "", Math.round(g.pct || 0) + "th percentile since 1996 \u00b7 long run " + p0(g.long_run) + "<br>shocks fade by half in " + Math.round(g.half_life || 0) + " days") +
      tile("12-1 momentum", pc(m.m12_1), m.signal > 0 ? "pos" : "neg", (m.signal > 0 ? "trend up" : "trend down") + " at the " + esc(m.month || "") + " month end \u00b7 live " + pc(m.live)) +
      tile("Kalman trend", k.up ? "UP" : "DOWN", k.up ? "pos" : "neg", "for " + (k.days || 0) + " days \u00b7 line at " + (num(k.line) ? k.line.toFixed(2) : "\u2014")) +
      tile("CVaR (worst 5% of days)", "\u2212" + (num(c.cvar_1d) ? (c.cvar_1d * 100).toFixed(1) : "\u2014") + "%", "neg", "VaR \u2212" + (num(c.var_1d) ? (c.var_1d * 100).toFixed(1) : "\u2014") + "% \u00b7 next 21 days about \u2212" + (num(c.cvar_21d) ? (c.cvar_21d * 100).toFixed(0) : "\u2014") + "%") +
      tile("Hurst exponent", f2(h.h), "", esc(h.read || "") + " \u00b7 no tested edge") +
      tile("Currency carry basket", "long " + esc(longs || "\u2014"), "", "short " + esc(shorts || "\u2014") + "<br>10-year minus 3-month bill " + sgn(((doc.carry || {}).bonds || {}).spread, 2) + " pts") +
      "</div>";
  }
  function scorecard(doc) { return rowsByVerdict(scorecardRaw(doc)); }
  function scorecardRaw(doc) {
    var R = doc.record || {}, live = { regime: (doc.regime || {}).record_live, momentum: (doc.momentum_portfolio || {}).record_live, carry: ((doc.carry || {}).basket || {}).record_live };
    function row(k, a, b, note) { return "<tr><td class='nm'>" + esc(TOOL_NAMES[k]) + "</td><td>" + verdictTag((R[k] || {}).verdict) + "</td><td>" + a + "</td><td>" + b + "</td><td class='note'>" + note + "</td></tr>"; }
    var g = R.garch || {}, cv = R.cvar || {}, vt = R.voltarget || {}, m = R.momentum || {}, rg = R.regime || {}, hu = R.hurst || {}, ca = R.carry || {}, ka = R.kalman || {};
    var lr = live.regime || {}, lm = live.momentum || {}, lc = live.carry || {};
    return "<div class='qt-scroll'><table class='qt-tbl'><thead><tr><th>Tool</th><th>Verdict</th><th>1996-2010 (rules picked)</th><th>2011-2026 (checked)</th><th>What it means for you</th></tr></thead><tbody>" +
      row("garch", "error " + g.qlike.train.garch + " vs " + g.qlike.train.last_month + " (last month's vol)", "error " + g.qlike.test.garch + " vs " + g.qlike.test.last_month + "; beat it on " + g.beats.test.last_month + "% of " + g.markets.test + " markets", "Best forecast of the next month's swings; use it to size positions.") +
      row("cvar", "losses past VaR " + cv.fhs.train.breach + "% of days (right 5%)", cv.fhs.test.breach + "% of days; loss " + cv.fhs.test.es + "x forecast (right 1.00)", "Honest worst-day loss; the bell curve understates it (" + cv.normal.test.es + "x).") +
      row("carry", "basket Sharpe " + ((lc.train || {}).sharpe != null ? lc.train.sharpe : ca.basket.train.sharpe), "Sharpe " + ((lc.test || {}).sharpe != null ? lc.test.sharpe : ca.basket.test.sharpe) + ", " + ((lc.test || {}).cagr != null ? lc.test.cagr : ca.basket.test.cagr) + "% a year", "Currencies paying more interest kept winning, with crashes in unwinds.") +
      row("voltarget", "S&P worst drop " + vt.spx.train.vt.mdd + "% vs " + vt.spx.train.hold.mdd + "%", "S&P worst drop " + vt.spx.test.vt.mdd + "% vs " + vt.spx.test.hold.mdd + "%; Sharpe " + vt.spx.test.vt.sharpe + " vs " + vt.spx.test.hold.sharpe, "Halves the S&P 500's worst drops at the same return per unit of risk.") +
      row("regime", "worst drop " + ((lr.train || {}).rule || rg.spx.train.rule).mdd + "% vs " + ((lr.train || {}).hold || rg.spx.train.hold).mdd + "%", "worst drop " + ((lr.test || {}).rule || rg.spx.test.rule).mdd + "% vs " + ((lr.test || {}).hold || rg.spx.test.hold).mdd + "%; Sharpe " + ((lr.test || {}).rule || rg.spx.test.rule).sharpe + " vs " + ((lr.test || {}).hold || rg.spx.test.hold).sharpe, "Crisis state: a 5% dip within a month " + rg.dip5.test.crisis + "% of the time vs " + rg.dip5.test.calm + "% when calm.") +
      row("kalman", "S&P worst drop " + ka.spx.train.kalman.mdd + "% vs " + ka.spx.train.hold.mdd + "%", "S&P worst drop " + ka.spx.test.kalman.mdd + "% vs " + ka.spx.test.hold.mdd + "%; Sharpe " + ka.spx.test.kalman.sharpe + " vs " + ka.spx.test.hold.sharpe, "Turns " + ka.lag_days.kalman + " days after big tops and bottoms vs " + ka.lag_days.sma200 + " for the 200-day average.") +
      row("momentum", "portfolio Sharpe " + ((lm.train || {}).long_short || {}).sharpe + " vs " + ((lm.train || {}).hold || {}).sharpe + " holding", "Sharpe " + ((lm.test || {}).long_short || {}).sharpe + " vs " + ((lm.test || {}).hold || {}).sharpe + " holding", "Strong before 2011, weak since; still keeps drawdowns smaller.") +
      row("hurst", "trend paid " + hu.trend_payoff.train.above_055 + " when high vs " + hu.trend_payoff.train.all, "trend paid " + hu.trend_payoff.test.above_055 + " when high vs " + hu.trend_payoff.test.all, "The effect flipped; shown for reference, not for decisions.") +
      "</tbody></table></div>";
  }
  var BS = { key: null, dir: -1 };
  function boardHtml(doc) {
    var COLS = [
      ["Market", null], ["12-1 mom", function (r) { return (r.momentum || {}).m12_1; }], ["Kalman", function (r) { return (r.kalman || {}).up ? (r.kalman.days || 0) : -((r.kalman || {}).days || 0); }],
      ["GARCH 21d", function (r) { return (r.garch || {}).vol_21d; }], ["Vol pct", function (r) { return (r.garch || {}).pct; }], ["Size", function (r) { return (r.voltarget || {}).size; }],
      ["CVaR 1d", function (r) { return (r.cvar || {}).cvar_1d; }], ["Hurst", function (r) { return (r.hurst || {}).h; }], ["Carry", function (r) { return (r.carry || {}).gap; }]];
    var rows = sortBoard(doc.board || [], BS.key != null ? COLS[BS.key][1] : null, BS.dir);
    var h = "<div class='qt-scroll'><table class='qt-tbl qt-board'><thead><tr>" + COLS.map(function (c, i) { return "<th data-qs='" + i + "'" + (i ? " class='num'" : "") + ">" + c[0] + (BS.key === i ? (BS.dir < 0 ? " \u25be" : " \u25b4") : "") + "</th>"; }).join("") + "</tr></thead><tbody>";
    var lastCls = null;
    rows.forEach(function (r) {
      if (BS.key == null && r.id !== "SPY" && r.cls !== lastCls) { h += "<tr class='grp'><td colspan='9'>" + esc(CLS[r.cls] || r.cls) + "</td></tr>"; lastCls = r.cls; }
      var m = r.momentum || {}, k = r.kalman || {}, g = r.garch || {}, v = r.voltarget || {}, c = r.cvar || {}, hu = r.hurst || {}, ca = r.carry;
      h += "<tr" + (r.id === "SPY" ? " class='bench'" : "") + " data-id='" + esc(r.id) + "'><td class='nm'>" + esc(r.n) + (r.stale ? " <span class='stale'>(late)</span>" : "") + "</td>" +
        "<td class='num " + (m.m12_1 >= 0 ? "pos" : "neg") + "'>" + pc(m.m12_1) + "</td>" +
        "<td class='num " + (k.up ? "pos" : "neg") + "'>" + (k.up ? "up " : "down ") + (k.days || 0) + "d</td>" +
        "<td class='num'>" + p0(g.vol_21d) + "</td><td class='num" + (g.pct > 80 ? " warn" : "") + "'>" + (num(g.pct) ? Math.round(g.pct) : "\u2014") + "</td>" +
        "<td class='num " + (v.size < 0.75 ? "warn" : "") + "'>" + f2(v.size) + "x</td>" +
        "<td class='num neg'>" + (num(c.cvar_1d) ? "\u2212" + (c.cvar_1d * 100).toFixed(1) + "%" : "\u2014") + "</td>" +
        "<td class='num'>" + f2(hu.h) + "</td><td class='num'>" + (ca && num(ca.gap) ? sgn(ca.gap, 2) : "") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function regimeHtml(doc) {
    var rg = doc.regime || {}, md = rg.model || {}, names = ["calm", "stressed", "crisis"], now = rg.now || {}, cur = names.indexOf(now.state);
    var states = "<div class='qt-states'>" + names.map(function (n, i) {
      return "<div class='qt-st" + (i === cur ? " on" : "") + "' style='border-color:" + COL[n] + "'><b style='color:" + COL[n] + "'>" + n.toUpperCase() + "</b> " + p0((now.p || [])[i]) + "<br><span>S&P " + sgn((md.mu_yr || [])[i], 0) + "% a year at " + Math.round((md.vol_yr || [])[i] || 0) + "% volatility \u00b7 lasts about " + Math.round((md.stay_days || [])[i] || 0) + " days</span></div>";
    }).join("") + "</div>";
    var tbl = (doc.regime_table || []).slice(), sk = names[cur >= 0 ? cur : 1];
    tbl.sort(function (a, b) { if (a.id === "SPY") return -1; if (b.id === "SPY") return 1; var x = (a[sk] || {}).ratio, y = (b[sk] || {}).ratio; return (num(y) ? y : -9) - (num(x) ? x : -9); });
    var t = "<div class='qt-scroll'><table class='qt-tbl'><thead><tr><th>Market (sorted by return per unit of risk in today's state)</th>" + names.map(function (n) { return "<th class='num'>" + n + ": a year / vol</th>"; }).join("") + "</tr></thead><tbody>" +
      tbl.map(function (r) { return "<tr" + (r.id === "SPY" ? " class='bench'" : "") + "><td class='nm'>" + esc(r.n) + "</td>" + names.map(function (n, i) { var c = r[n]; return "<td class='num" + (i === cur ? " cur" : "") + (c && c.ret >= 0 ? " pos" : " neg") + "'>" + (c ? sgn(c.ret, 0) + "% / " + Math.round(c.vol) + "%" : "\u2014") + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table></div>";
    return states + "<div id='qt-reg-chart' class='qt-chart'></div><p class='qt-note'>Each week since 1996: the chance of each state (green calm, amber stressed, red crisis), read only from S&P 500 moves up to that day. The model is fitted on all years before this one.</p>" + t +
      "<p class='qt-note'>Average yearly return and volatility of each market on the day after each S&P 500 state, since 1996. Crisis days are followed by big swings both ways: the day-after average can be positive because rebounds come in crisis too.</p>";
  }
  function momHtml(doc) {
    var mp = doc.momentum_portfolio || {}, pos = mp.positions || [];
    return "<div id='qt-mom-chart' class='qt-chart'></div><div id='qt-mom-years'></div>" +
      "<p class='qt-note'>32 stock index, commodity, currency and Treasury markets since 1996, each sized to the same risk. Long/short holds markets with an up 12-1 trend and shorts the rest; long or cash holds only the up ones. Index and commodity returns are price changes (no dividends or roll yield); currencies earn their interest gap; Treasuries earn their yield above bills.</p>" +
      "<div class='qt-chips'>" + pos.map(function (p) { return "<span class='qt-chip " + (p.signal > 0 ? "pos" : "neg") + "' title='12-1 " + pc(p.m12_1) + ", volatility " + p0(p.vol) + "'>" + esc(p.id.replace(/^FX:/, "")) + " " + (p.signal > 0 ? "\u25b2" : "\u25bc") + "</span>"; }).join("") + "</div>";
  }
  function carryHtml(doc) {
    var cb = (doc.carry || {}).basket || {}, now = cb.now || [], bd = (doc.carry || {}).bonds || {};
    return "<div id='qt-carry-chart' class='qt-chart'></div><div id='qt-carry-years'></div>" +
      "<div class='qt-scroll'><table class='qt-tbl'><thead><tr><th>Currency</th><th class='num'>Short rate</th><th class='num'>Gap with the dollar</th><th>Basket</th></tr></thead><tbody>" +
      now.map(function (x) { return "<tr><td class='nm'>" + esc(x.cur) + "</td><td class='num'>" + f2(x.rate) + "%" + (x.rate_month && x.rate_month < oldMonth() ? " <span class='qt-dim'>(as of " + esc(x.rate_month) + ")</span>" : "") + "</td><td class='num " + (x.gap >= 0 ? "pos" : "neg") + "'>" + sgn(x.gap, 2) + " pts</td><td>" + (x.side === "long" ? "<b class='pos'>long</b>" : (x.side === "short" ? "<b class='neg'>short</b>" : "")) + "</td></tr>"; }).join("") +
      "</tbody></table></div><p class='qt-note'>Treasury curve carry today: 10-year " + f2(bd.y10) + "% minus 3-month bill " + f2(bd.bill) + "% = <b>" + sgn(bd.spread, 2) + " pts</b> (" + esc(bd.d || "") + "). Commodity carry needs futures curves, which have no free history, so it is left out.</p>";
  }

  /* ---------------------------------------------------------------- second batch (1.1.0) */
  var MORE_NAMES = { vrp: "Volatility risk premium", corr: "Correlation & crash link", cusum: "Trend breaks (CUSUM)", credit: "Credit spread trend", pain: "Drawdown & Ulcer", fragility: "Fragility (absorption, turbulence)", momyoy: "12-1 momentum, change on a year", volyoy: "Volume, change on a year", spryoy: "Price spread, change on a year" };
  function moreToday(doc) { return tilesByVerdict(moreTodayRaw(doc), doc.record_more, ["vrp", "credit", "cusum", "pain", "fragility"]); }
  function moreTodayRaw(doc) {
    var mn = doc.market_now || {}, v = mn.vrp || {}, c = mn.credit || {}, f = mn.fragility || {}, s = (doc.board || [])[0] || {}, pn = s.pain || {}, cu = s.cusum || {};
    function tile(lbl, big, cls, say) { return "<div class='qt-tile'><div class='lbl'>" + lbl + "</div><div class='big " + (cls || "") + "'>" + big + "</div><div class='say'>" + say + "</div></div>"; }
    var gap = num(v.vix) && num(v.garch21) ? v.vix - v.garch21 : NaN;
    return "<div class='qt-tiles'>" +
      tile("Volatility risk premium", sgn(gap, 1) + " pts", gap >= 0 ? "pos" : "neg", "VIX " + f2(v.vix) + " vs GARCH " + f2(v.garch21) + " (S&P 500, next 21 days)<br>tested rule: <b>" + (v.hold ? "hold the S&P 500" : "step out until it turns positive") + "</b>" + (num(v.pct) ? " \u00b7 " + Math.round(v.pct) + "th pct since 1996" : "")) +
      tile("Credit spread trend", f2(c.spread) + "%", c.widening ? "neg" : "pos", "CCC & lower high yield \u00b7 " + (c.widening ? "above" : "below") + " its 1-year average by " + (num(c.vs_1y) ? Math.abs(c.vs_1y).toFixed(2) + " pts" : "\u2014") + (num(c.pct) ? " \u00b7 " + Math.round(c.pct) + "th pct since 1996" : "") + "<br>tested rule: <b>" + (c.widening ? "half position" : "full position") + "</b>") +
      tile("S&P 500 trend break (CUSUM)", cu.state > 0 ? "UP" : (cu.state < 0 ? "DOWN" : "\u2014"), cu.state > 0 ? "pos" : "neg", "last break " + esc(cu.since || "\u2014") + " (" + (cu.days || 0) + " days) \u00b7 sums +" + f2(cu.up) + " / " + f2(cu.down) + " of \u00b1" + (cu.h || 12) + "<br>tested rule: <b>" + (cu.state < 0 ? "half position" : "full position") + "</b>") +
      tile("S&P 500 drawdown", pc(pn.dd), pn.dd < -0.1 ? "neg" : "", "from the high of " + esc(pn.high_d || "\u2014") + " \u00b7 Ulcer " + (num(pn.ulcer) ? (pn.ulcer * 100).toFixed(1) + "%" : "\u2014") + "<br>3 years: Martin " + f2(pn.martin) + " \u00b7 Sortino " + f2(pn.sortino) + " \u00b7 Calmar " + f2(pn.calmar)) +
      tile("Fragility", f2(f.ar_shift) + " sd", num(f.ar_shift) && f.ar_shift >= 1 ? "warn" : "", "absorption shift across " + (f.markets || 41) + " large US stocks (above 1 = tightly coupled) \u00b7 turbulence " + (num(f.turb_pct) ? Math.round(f.turb_pct) + "th pct" : "\u2014") + "<br>no tested edge (reference)") +
      "</div>";
  }
  function moreScorecard(doc) { return rowsByVerdict(moreScorecardRaw(doc)); }
  function moreScorecardRaw(doc) {
    var R = doc.record_more || {};
    function row(k, a, b, note) { return "<tr><td class='nm'>" + esc(MORE_NAMES[k]) + "</td><td>" + verdictTag((R[k] || {}).verdict) + "</td><td>" + a + "</td><td>" + b + "</td><td class='note'>" + note + "</td></tr>"; }
    var v = R.vrp, c = R.corr, u = R.cusum, cr = R.credit, p = R.pain, f = R.fragility;
    if (!v || !c || !u || !cr || !p || !f) return "<div class='qt-empty'>the second batch's record is not in this data yet</div>";
    return "<div class='qt-scroll'><table class='qt-tbl'><thead><tr><th>Tool</th><th>Verdict</th><th>1996-2010 (rules picked)</th><th>2011-2026 (checked)</th><th>What it means for you</th></tr></thead><tbody>" +
      row("vrp", "S&P " + v.spx.train.rule.cagr + "% a year vs " + v.spx.train.hold.cagr + "% (Sharpe " + v.spx.train.rule.sharpe + " vs " + v.spx.train.hold.sharpe + ")", v.spx.test.rule.cagr + "% vs " + v.spx.test.hold.cagr + "% invested " + v.spx.test.invested + "% of the time; worst drop " + v.spx.test.rule.mdd + "% vs " + v.spx.test.hold.mdd + "%", "When options price in less risk than the model expects, the S&P 500 did worse; top fifth of the premium +" + v.next_3m.test.top + "% in 3 months vs " + v.next_3m.test.all + "%.") +
      row("corr", "miss " + c.miss.train.forecast + " vs " + c.miss.train.last_year + " (last year)", "miss " + c.miss.test.forecast + " vs " + c.miss.test.last_year + "; better on " + c.beats_last_year_pct.test + "% of " + c.markets.test + " markets", "Pick diversifiers: low crash link held up (lowest third fell " + c.capture_thirds.test.low + "x the S&P on its worst days the next year).") +
      row("cusum", "worst drop smaller on " + u.drawdown_better_pct.train + "% of markets", "smaller on " + u.drawdown_better_pct.test + "% (median " + u.median_mdd_cut.test + " pts); Sharpe better on " + u.sharpe_better_pct.test + "%", "A slow, statistical break signal (about " + u.switches.test + " a year) that keeps drawdowns smaller.") +
      row("credit", "S&P worst drop " + cr.spx.train.rule.mdd + "% vs " + cr.spx.train.hold.mdd + "%", "worst drop " + cr.spx.test.rule.mdd + "% vs " + cr.spx.test.hold.mdd + "%; Sharpe " + cr.spx.test.rule.sharpe + " vs " + cr.spx.test.hold.sharpe, "Widening credit: 5% dips " + cr.dip5.test.widening + "% of the time vs " + cr.dip5.test.all + "%.") +
      row("pain", "Ulcer ranks drawdowns " + p.predict_drawdown.train.ulcer + " (volatility " + p.predict_drawdown.train.volatility + ")", p.predict_drawdown.test.ulcer + " (volatility " + p.predict_drawdown.test.volatility + ")", "Reads how deep and long the pain is; as a signal, volatility does the job better.") +
      row("fragility", "absorption rule Sharpe " + f.absorb.train.rule.sharpe + " vs " + f.absorb.train.hold.sharpe, f.absorb.test.rule.sharpe + " vs " + f.absorb.test.hold.sharpe + "; turbulence " + f.turb.test.rule.sharpe + " vs " + f.turb.test.hold.sharpe, "Famous systemic risk gauges that stopped working after 2010; shown for reference.") +
      (R.momyoy ? row("momyoy", "worst drop smaller on " + R.momyoy.drawdown_better_pct.train + "% of markets; early warning " + R.momyoy.turn_down_6m.train[0] + "% vs " + R.momyoy.turn_down_6m.train[1] + "%", "smaller on " + R.momyoy.drawdown_better_pct.test + "% (median " + R.momyoy.median_mdd_cut.test + " pts); Sharpe better on " + R.momyoy.sharpe_better_pct.test + "%; early warning " + R.momyoy.turn_down_6m.test[0] + "% vs " + R.momyoy.turn_down_6m.test[1] + "%", "When a trend is still up but weaker than a year ago, it turned down within 6 months more often; useful as a warning, not a return edge.") : "") +
      (R.volyoy ? row("volyoy", "volume up with price up: +" + R.volyoy.confirm.train.edge + " pts over 3 months (ahead in " + R.volyoy.confirm.train.won + "% of quarters)", "+" + R.volyoy.confirm.test.edge + " pts (" + R.volyoy.confirm.test.won + "%); S&P 500 timing: none", "Rising volume behind a rising price helped clearly only after 2010; shown for reference.") : "") +
      (R.spryoy ? row("spryoy", "half while the spread is up " + R.spryoy.th + "%+ on a year: worst drop smaller on " + R.spryoy.drawdown_better_pct.train + "% of markets", R.spryoy.drawdown_better_pct.test + "% of markets; S&P 500 " + R.spryoy.spx.test.rule.mdd + "% vs " + R.spryoy.spx.test.hold.mdd + "%", "A price spread far wider than a year ago warned of deeper falls before 2011; after 2010 it still cut drawdowns but cost return.") : "") +
      "</tbody></table></div>" + (R.left_out && R.left_out.kelly ? "<p class='qt-note'><b>Tested and left out:</b> " + esc(R.left_out.kelly) + ".</p>" : "");
  }
  var RS = { key: 3, dir: -1 };
  function riskBoardHtml(doc) {
    var COLS = [
      ["Market", null], ["Drawdown", function (r) { return (r.pain || {}).dd; }], ["Ulcer", function (r) { return (r.pain || {}).ulcer; }],
      ["Martin 3y", function (r) { return (r.pain || {}).martin; }], ["Sortino 3y", function (r) { return (r.pain || {}).sortino; }], ["Calmar 3y", function (r) { return (r.pain || {}).calmar; }],
      ["Corr fcst", function (r) { return (r.corr || {}).forecast; }], ["Crash link", function (r) { return (r.corr || {}).capture; }], ["Down beta", function (r) { return (r.corr || {}).dbeta; }],
      ["CUSUM", function (r) { return (r.cusum || {}).state; }]];
    var rows = sortBoard(doc.board || [], RS.key != null ? COLS[RS.key][1] : null, RS.dir);
    var h = "<div class='qt-scroll'><table class='qt-tbl qt-board qt-rboard'><thead><tr>" + COLS.map(function (c, i) { return "<th data-rs='" + i + "'" + (i ? " class='num'" : "") + ">" + c[0] + (RS.key === i ? (RS.dir < 0 ? " \u25be" : " \u25b4") : "") + "</th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      var p = r.pain || {}, c = r.corr || {}, u = r.cusum || {};
      h += "<tr" + (r.id === "SPY" ? " class='bench'" : "") + " data-id='" + esc(r.id) + "'><td class='nm'>" + esc(r.n) + "</td>" +
        "<td class='num " + (p.dd < -0.2 ? "neg" : (p.dd < -0.1 ? "warn" : "")) + "'>" + pc(p.dd) + "</td>" +
        "<td class='num'>" + (num(p.ulcer) ? (p.ulcer * 100).toFixed(1) + "%" : "\u2014") + "</td>" +
        "<td class='num " + (p.martin >= 1 ? "pos" : (p.martin < 0 ? "neg" : "")) + "'>" + f2(p.martin) + "</td>" +
        "<td class='num'>" + f2(p.sortino) + "</td><td class='num'>" + f2(p.calmar) + "</td>" +
        "<td class='num'>" + f2(c.forecast) + "</td>" +
        "<td class='num " + (c.capture < 0.3 ? "pos" : (c.capture > 1.2 ? "neg" : "")) + "'>" + (num(c.capture) ? c.capture.toFixed(2) + "x" : "\u2014") + "</td>" +
        "<td class='num'>" + f2(c.dbeta) + "</td>" +
        "<td class='num " + (u.state > 0 ? "pos" : "neg") + "'>" + (u.state > 0 ? "up" : (u.state < 0 ? "down" : "\u2014")) + (u.since ? " <span class='qt-dim'>" + esc(String(u.since).slice(2)) + "</span>" : "") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }

  /* 1.2.0 third batch: six timing tools */
  function mdy(s) { if (!s) return "\u2014"; var M = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return M[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) + ", " + s.slice(0, 4); }
  function timingToday(doc) { return tilesByVerdict(timingTodayRaw(doc), doc.record_timing, ["liq", "vts", "rai", "val", "skew", "calendar"]); }
  function timingTodayRaw(doc) {
    var t = doc.timing_now;
    if (!t) return "<div class='qt-empty'>the timing tools are not in this data yet</div>";
    var v = t.vts || {}, k = t.skew || {}, a = t.rai || {}, w = t.val || {}, l = t.liq || {}, c = t.calendar || {};
    function tile(lbl, big, cls, say) { return "<div class='qt-tile'><div class='lbl'>" + lbl + "</div><div class='big " + (cls || "") + "'>" + big + "</div><div class='say'>" + say + "</div></div>"; }
    var weak = (a.parts || []).filter(function (p) { return num(p.z); }).sort(function (x, y) { return x.z - y.z; }).slice(0, 2).map(function (p) { return esc(p.n) + " " + sgn(p.z, 1); }).join(", ");
    return "<div class='qt-tiles'>" +
      tile("Fed net liquidity (S&amp;P 500 rule)", num(l.level_t) ? "$" + l.level_t.toFixed(2) + "T" : "\u2014", l.rising ? "pos" : "neg", (num(l.ch4_b) ? sgn(l.ch4_b, 0) + " bn in 4 weeks" : "") + " \u00b7 week of " + esc(l.d || "\u2014") + (num(l.year_ago_t) ? " \u00b7 a year ago $" + l.year_ago_t.toFixed(2) + "T" : "") + "<br>tested rule (small edge): <b>" + (l.rising ? "hold the S&P 500" : "hold cash this week") + "</b>") +
      tile("VIX term structure", num(v.ratio) ? v.ratio.toFixed(2) : "\u2014", v.backwardation ? "neg" : "pos", "VIX " + f2(v.vix) + " / 3-month VIX " + f2(v.vix3m) + " \u00b7 " + (v.backwardation ? "backwardation (short-dated fear)" : "contango (normal)") + "<br>tested rule (cuts risk): <b>" + (v.backwardation ? "cash" : "hold the S&P 500") + "</b>") +
      tile("Risk appetite", num(a.value) ? sgn(a.value, 2) : "\u2014", a.value >= 0.5 ? "pos" : (a.value <= -0.5 ? "neg" : ""), (a.value >= 0.5 ? "risk-on" : (a.value <= -0.5 ? "risk-off" : "neutral")) + (weak ? " \u00b7 weakest: " + weak : "") + "<br>a risk gauge: dips were more common in its lowest fifth, no timing edge") +
      tile("CAPE (Shiller)", f2(w.cape), w.cape_pct >= 0.9 ? "warn" : "", (num(w.cape_pct) ? Math.round(w.cape_pct * 100) + "th percentile since " + esc(String(w.since || "1881").slice(0, 4)) : "") + " \u00b7 excess CAPE yield " + f2(w.ecy) + "%<br>10-year real return forecast <b>" + f2(w.f10_real) + "% a year</b> (forecasts ran low since 2011; reference)") +
      tile("SKEW", f2(k.level), k.pct >= 0.9 ? "warn" : "", (num(k.pct) ? Math.round(k.pct * 100) + "th percentile since 1990" : "") + (num(k.year_ago) ? " \u00b7 a year ago " + f2(k.year_ago) : "") + "<br>priced crash risk; no tested edge (reference)") +
      tile("Calendar", c.tom ? mdy(c.tom.start).replace(/, \d{4}$/, "") + "\u2013" + mdy(c.tom.end).replace(/, \d{4}$/, "") : "\u2014", "", "next turn of month" + (c.pre_holiday ? " \u00b7 pre-holiday " + mdy(c.pre_holiday.day) : "") + (c.fomc ? " \u00b7 next FOMC " + mdy(c.fomc) : "") + "<br>strong before 2011, faded since; no tested edge (reference)") +
      "</div>";
  }
  var TIM_NAMES = { calendar: "Calendar effects", vts: "VIX term structure", skew: "SKEW (crash risk priced)", rai: "Risk appetite index", val: "CAPE and excess CAPE yield", liq: "Fed net liquidity" };
  function timingScorecard(doc) { return rowsByVerdict(timingScorecardRaw(doc)); }
  function timingScorecardRaw(doc) {
    var R = doc.record_timing || {};
    var c = R.calendar, v = R.vts, k = R.skew, a = R.rai, w = R.val, l = R.liq;
    if (!c || !v || !k || !a || !w || !l) return "<div class='qt-empty'>the third batch's record is not in this data yet</div>";
    function rs(o) { return o.rule.cagr + "% a year vs " + o.hold.cagr + "% (Sharpe " + o.rule.sharpe + " vs " + o.hold.sharpe + ", worst " + o.rule.mdd + "% vs " + o.hold.mdd + "%)"; }
    function row(key, a1, b1, note, p) { return "<tr><td class='nm'>" + esc(TIM_NAMES[key]) + "</td><td>" + verdictTag((R[key] || {}).verdict) + "</td><td>" + (p ? esc(p.train) + ": " : "") + a1 + "</td><td>" + (p ? esc(p.test) + ": " : "") + b1 + "</td><td class='note'>" + note + "</td></tr>"; }
    return "<div class='qt-scroll'><table class='qt-tbl'><thead><tr><th>Tool</th><th>Verdict</th><th>Rules picked</th><th>Checked</th><th>What it means for you</th></tr></thead><tbody>" +
      row("liq", rs(l.spx.train), rs(l.spx.test) + ", invested " + l.spx.test.invested + "%", "The week after net liquidity rose 4 weeks, the S&P 500 averaged " + l.spx.test.next_week.rising + "% vs " + l.spx.test.next_week.falling + "% after it fell. A small edge in return per unit of risk, not in total return.", l.periods) +
      row("vts", rs(v.spx.train), rs(v.spx.test), "Backwardation is rare (" + v.backwardation_pct.test + "% of days after 2015). Stepping out cut a little risk, but recent panics bounced fast (+" + v.next_3m.test.backwardation + "% in 3 months).", v.periods) +
      row("rai", "half below 0: " + rs(a.spx.train), rs(a.spx.test), "Dips of 5%+ came " + a.next_3m.test.dip5_low + "% of the time in its lowest fifth vs " + a.next_3m.test.dip5_all + "% overall after 2010, yet returns there were higher too. Read it as risk, not as a sell signal.") +
      row("calendar", "FOMC day " + c.fomc.train.in_bp + " bp vs " + c.fomc.train.out_bp + "; turn of month " + c.tom.train.in_bp + " vs " + c.tom.train.out_bp, "FOMC day " + c.fomc.test.in_bp + " vs " + c.fomc.test.out_bp + "; turn of month " + c.tom.test.in_bp + " vs " + c.tom.test.out_bp + "; Santa " + c.santa.test.in_bp + " vs " + c.santa.test.out_bp, "The best-known calendar effects were real before 2011 and faded once everyone traded them. Pre-holiday days still averaged about twice a normal day, too rare to matter.") +
      row("skew", "top fifth +" + k.next_3m.train.high + "% in 3 months vs " + k.next_3m.train.low + "% bottom fifth", "top fifth +" + k.next_3m.test.high + "% vs +" + k.next_3m.test.low + "%", "High SKEW did not warn of falls (5% dips " + k.next_3m.test.dip5_high + "% vs " + k.next_3m.test.dip5_all + "% after 2010).") +
      row("val", "10-year forecast explained " + Math.round(w.r2.ecy["10y"].train * 100) + "% (forecasts made 1996-2010)", Math.round(w.r2.ecy["10y"].test * 100) + "% for forecasts made 2011-2016; actual beat it by " + w.actual_minus_forecast.test + " pts a year", "Expensive markets kept rising for years. Useful as a long-run guide to returns, not for timing.") +
      "</tbody></table></div>" + (R.left_out ? "<p class='qt-note'><b>Popular but not testable on free data:</b> " + Object.keys(R.left_out).map(function (x) { return esc(R.left_out[x]); }).join("; ") + ".</p>" : "");
  }
  function weekly(tm, d) { var out = [], last = ""; for (var i = 0; i < d.length; i++) { var wk = Math.floor(tm[i] / (7 * 864e5)); if (wk !== last || i === d.length - 1) { out.push(i); last = wk; } } return out; }
  function drawTiming(win, doc0, tim) {
    function $(id) { return doc0.getElementById(id); }
    if (!tim || !tim.d) return;
    var tmAll = tim.d.map(toTime), ix = weekly(tmAll, tim.d);
    function ser(k, f) { return ix.map(function (i) { var v = (tim[k] || [])[i]; return [tmAll[i], num(v) ? (f ? f(v) : v) : NaN]; }); }
    var tmm = (tim.m || []).map(toTime);
    function mser(k) { return (tim[k] || []).map(function (v, i) { return [tmm[i], num(v) ? v : NaN]; }); }
    var mode = "lvl";
    function draw() {
      var y = mode === "yoy";
      function L(host, name, color, pts, fmt, extra) { lineChart($(host), { zero: y || (extra && extra.zero), monthly: extra && extra.monthly, fmt: fmt, series: [{ name: y ? name + ", change on a year" : name, color: color, pts: y ? yoyChange(pts) : pts }].concat(y ? [] : ((extra && extra.more) || [])) }); }
      L("qt-t-liq", "net liquidity $T", COL.amber, ser("liq").filter(function (p) { return num(p[1]); }), function (v) { return (y && v >= 0 ? "+" : "") + "$" + v.toFixed(2) + "T"; });
      var vts = ser("vts").filter(function (p) { return num(p[1]); });
      L("qt-t-vts", "VIX / VIX3M", COL.cyan, vts, function (v) { return (y && v >= 0 ? "+" : "") + v.toFixed(2); }, { more: [{ name: "1.0", color: "#555", dash: true, pts: vts.map(function (p) { return [p[0], 1]; }) }] });
      L("qt-t-rai", "risk appetite", COL.up, ser("rai"), function (v) { return (v >= 0 ? "+" : "") + v.toFixed(2); }, { zero: true });
      L("qt-t-skew", "SKEW", "#ab47bc", ser("skew"), function (v) { return (y && v >= 0 ? "+" : "") + v.toFixed(1); });
      L("qt-t-cape", "CAPE", COL.amber, mser("cape"), function (v) { return (y && v >= 0 ? "+" : "") + v.toFixed(1); }, { monthly: true });
      L("qt-t-ecy", "excess CAPE yield %", COL.blue, mser("ecy"), function (v) { return (v >= 0 ? "+" : "") + v.toFixed(2) + "%"; }, { monthly: true, zero: true, more: [
        { name: "10-year real yield %", color: COL.grey, pts: mser("real10") }, { name: "10-year real return forecast %", color: COL.cyan, pts: mser("f10") }, { name: "actual next 10 years %", color: COL.acc, dash: true, pts: mser("y10") }] });
    }
    draw();
    [].forEach.call(doc0.querySelectorAll("[data-qt-tm]"), function (b) { b.addEventListener("click", function () { mode = b.getAttribute("data-qt-tm"); [].forEach.call(doc0.querySelectorAll("[data-qt-tm]"), function (x) { x.classList.toggle("on", x === b); }); draw(); }); });
  }

  function mount(win) {
    var doc0 = win.document;
    function $(id) { return doc0.getElementById(id); }
    function set(id, h) { var e = $(id); if (e) e.innerHTML = h; }
    Promise.all([fetch("/data/quant-tools.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("board HTTP " + r.status); return r.json(); }),
      fetch("/data/quant-tools/history.json", { cache: "no-store" }).then(function (r) { return r.ok ? r.json() : {}; }).catch(function () { return {}; })])
      .then(function (res) {
        var doc = res[0], hist = res[1] || {};
        set("qt-status", "Data to <b>" + esc(doc.as_of) + "</b> \u00b7 " + (doc.board || []).length + " markets \u00b7 updated daily after the US close \u00b7 engine " + esc(doc.engine) + " " + esc(doc.version || ""));
        set("qt-today", today(doc));
        set("qt-score", scorecard(doc));
        function drawBoard() {
          set("qt-board", boardHtml(doc));
          [].forEach.call(doc0.querySelectorAll("#qt-board th[data-qs]"), function (th) {
            th.addEventListener("click", function () { var i = +th.getAttribute("data-qs"); if (!i) { BS.key = null; } else if (BS.key === i) BS.dir = -BS.dir; else { BS.key = i; BS.dir = -1; } drawBoard(); });
          });
          [].forEach.call(doc0.querySelectorAll("#qt-board tr[data-id]"), function (tr) {
            tr.addEventListener("click", function () { var id = tr.getAttribute("data-id"); if (/^(FX:|UST)/.test(id)) return; win.location.href = "/chart.html?s=" + encodeURIComponent(id); });
          });
        }
        drawBoard();
        set("qt-regime", regimeHtml(doc));
        if (hist.regime && hist.regime.d) stackChart($("qt-reg-chart"), hist.regime.d, hist.regime.p);
        set("qt-mom", momHtml(doc));
        var mp = hist.momentum_portfolio || [];
        if (mp.length) {
          lineChart($("qt-mom-chart"), { log: true, monthly: true, fmt: function (v) { return v.toFixed(2) + "x"; }, series: [
            { name: "long or cash", color: COL.up, pts: cumulative(mp, 2).map(function (x) { return [toTime(x[0]), x[1]]; }) },
            { name: "long/short", color: COL.cyan, pts: cumulative(mp, 1).map(function (x) { return [toTime(x[0]), x[1]]; }) },
            { name: "hold all", color: COL.grey, dash: true, pts: cumulative(mp, 3).map(function (x) { return [toTime(x[0]), x[1]]; }) }] });
          set("qt-mom-years", "<div class='qt-sub'>Long/short, each year (change on a year)</div>" + yearBars(yearly(mp, 1)));
        }
        set("qt-carry", carryHtml(doc));
        var cbs = hist.carry_basket || [];
        if (cbs.length) {
          lineChart($("qt-carry-chart"), { log: true, monthly: true, fmt: function (v) { return v.toFixed(2) + "x"; }, series: [{ name: "carry basket", color: COL.cyan, pts: cumulative(cbs, 1).map(function (x) { return [toTime(x[0]), x[1]]; }) }] });
          set("qt-carry-years", "<div class='qt-sub'>Carry basket, each year</div>" + yearBars(yearly(cbs, 1)));
        }
        set("qt-tim-today", timingToday(doc));
        set("qt-tim-score", timingScorecard(doc));
        fetch("/data/quant-tools/timing.json", { cache: "no-store" }).then(function (r) { return r.ok ? r.json() : null; }).then(function (tim) { drawTiming(win, doc0, tim); doc0.documentElement.setAttribute("data-qt-timing", tim ? "1" : "none"); }).catch(function () { doc0.documentElement.setAttribute("data-qt-timing", "err"); });
        set("qt-more-today", moreToday(doc));
        set("qt-more-score", moreScorecard(doc));
        function drawRisk() {
          set("qt-rboard", riskBoardHtml(doc));
          [].forEach.call(doc0.querySelectorAll("#qt-rboard th[data-rs]"), function (th) {
            th.addEventListener("click", function () { var i = +th.getAttribute("data-rs"); if (!i) { RS.key = null; } else if (RS.key === i) RS.dir = -RS.dir; else { RS.key = i; RS.dir = -1; } drawRisk(); });
          });
          [].forEach.call(doc0.querySelectorAll("#qt-rboard tr[data-id]"), function (tr) {
            tr.addEventListener("click", function () { var id = tr.getAttribute("data-id"); if (/^(FX:|UST)/.test(id)) return; win.location.href = "/chart.html?s=" + encodeURIComponent(id); });
          });
        }
        drawRisk();
        var hm2 = hist.market || {};
        if (hm2.d) {
          var tm = hm2.d.map(toTime);
          var ser = function (k, f) { return (hm2[k] || []).map(function (v, i) { return [tm[i], num(v) ? (f ? f(v) : v) : NaN]; }); };
          var gapS = (hm2.vix || []).map(function (v, i) { var g = (hm2.garch21 || [])[i]; return [tm[i], num(v) && num(g) ? v - g : NaN]; });
          var gm = "lvl";
          var drawGauges = function () {
            if (gm === "lvl") {
              lineChart($("qt-g-vrp"), { fmt: function (v) { return v.toFixed(0); }, series: [{ name: "VIX", color: COL.cyan, pts: ser("vix") }, { name: "GARCH 21-day forecast", color: COL.amber, pts: ser("garch21") }] });
              lineChart($("qt-g-cred"), { fmt: function (v) { return v.toFixed(2); }, series: [{ name: "CCC & lower spread (%)", color: COL.dn, pts: ser("spread") }] });
            } else {
              lineChart($("qt-g-vrp"), { zero: true, fmt: function (v) { return (v >= 0 ? "+" : "") + v.toFixed(0) + " pts"; }, series: [{ name: "VIX minus GARCH, change on a year", color: COL.cyan, pts: yoyChange(gapS) }] });
              lineChart($("qt-g-cred"), { zero: true, fmt: function (v) { return (v >= 0 ? "+" : "") + v.toFixed(2); }, series: [{ name: "CCC spread, change on a year", color: COL.dn, pts: yoyChange(ser("spread")) }] });
            }
            lineChart($("qt-g-frag"), { zero: true, fmt: function (v) { return v.toFixed(1); }, series: [{ name: "absorption shift (sd)", color: "#ab47bc", pts: ser("ar_shift") }, { name: "turbulence pct / 25", color: COL.grey, pts: ser("turb_pct", function (v) { return v / 25; }) }] });
          };
          drawGauges();
          [].forEach.call(doc0.querySelectorAll("[data-qt-gm]"), function (b) { b.addEventListener("click", function () { gm = b.getAttribute("data-qt-gm"); [].forEach.call(doc0.querySelectorAll("[data-qt-gm]"), function (x) { x.classList.toggle("on", x === b); }); drawGauges(); }); });
        }
        var sp = hist.spx || {};
        if (sp.d) {
          var t = sp.d.map(toTime);
          var vol = sp.vol.map(function (v, i) { return [t[i], v * 100]; }), size = sp.size.map(function (v, i) { return [t[i], v]; }), cvar = sp.cvar.map(function (v, i) { return [t[i], num(v) ? -v * 100 : NaN]; });
          var mode = "lvl";
          var drawVol = function () {
            if (mode === "lvl") lineChart($("qt-spx-vol"), { fmt: function (v) { return v.toFixed(0) + "%"; }, series: [{ name: "GARCH 21-day volatility", color: COL.amber, pts: vol }] });
            else lineChart($("qt-spx-vol"), { zero: true, fmt: function (v) { return (v >= 0 ? "+" : "") + v.toFixed(0) + " pts"; }, series: [{ name: "change on a year", color: COL.amber, pts: yoyChange(vol) }] });
          };
          drawVol();
          [].forEach.call(doc0.querySelectorAll("[data-qt-vm]"), function (b) { b.addEventListener("click", function () { mode = b.getAttribute("data-qt-vm"); [].forEach.call(doc0.querySelectorAll("[data-qt-vm]"), function (x) { x.classList.toggle("on", x === b); }); drawVol(); }); });
          lineChart($("qt-spx-size"), { fmt: function (v) { return v.toFixed(2) + "x"; }, series: [{ name: "position size", color: COL.blue, pts: size }] });
          lineChart($("qt-spx-cvar"), { fmt: function (v) { return v.toFixed(1) + "%"; }, series: [{ name: "CVaR 1 day", color: COL.dn, pts: cvar }] });
          var hm = (sp.hurst_m || []).map(function (x) { return [toTime(x[0]), x[1]]; });
          lineChart($("qt-spx-hurst"), { monthly: true, fmt: function (v) { return v.toFixed(2); }, series: [{ name: "Hurst", color: COL.grey, pts: hm }, { name: "0.5", color: "#444", dash: true, pts: hm.map(function (x) { return [x[0], 0.5]; }) }] });
        }
        doc0.documentElement.setAttribute("data-qt-ready", "1");
      })
      .catch(function (e) { set("qt-status", "Could not load the quant tools data (" + esc(e && e.message || e) + ")."); doc0.documentElement.setAttribute("data-qt-ready", "err"); });
  }

  var api = { version: VERSION, mount: mount, timingToday: timingToday, timingScorecard: timingScorecard, moreToday: moreToday, moreScorecard: moreScorecard, riskBoardHtml: riskBoardHtml, yearly: yearly, cumulative: cumulative, sortBoard: sortBoard, yoyChange: yoyChange, scorecard: scorecard, boardHtml: boardHtml, today: today, regimeHtml: regimeHtml, carryHtml: carryHtml, momHtml: momHtml };
  if (typeof window !== "undefined") window.JHQuantTools = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})();
