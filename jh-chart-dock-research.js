/* jh-chart-dock-research.js -- jh-reskin-skip (keeps the chart's own green and red) -- research tabs for the panel beside the chart.
 *
 * Khalid (Dec 14 2026, 02:41 UTC): "At the bottom bar next to Overview you should add financials which would pull all financials once
 * we click on it. And you should ads another tab called visuals which would turn all financials and different metrics such as p/e p/s
 * etc into visuals for easy data processing. Also you have a way to compare the stock price historically tonits financials and metrics
 * abd also add another tab called Institutional which would show etfs inflows and outflows, 13f filings correspondingnto this stock .
 * And aother tab for industry etf and add whatever other tab you deem necessary to analyze that stock perfectly and its industry etf.
 * Also make sure you have beta. In all the different etfs make sure you clearly post its leaders"
 *
 * Tabs added to the panel of jh-chart-dock-plus.js (root.jhDockPlus.add), in this order after Overview:
 *   Financials     every statement line the company filed (income, balance sheet, cash flow, ratios), by year or by quarter, with a
 *                  trailing-twelve-months column; values or growth.
 *   Visuals        price against earnings / sales / cash flow / book per share since the filings start, how much of the move came
 *                  from the business and how much from the multiple, P/E P/S P/B P/FCF and dividend yield history with their medians,
 *                  and every financial line as a chart.
 *   Valuation      today's multiples against the stock's own 5 and 10 years (median and where today ranks), its industry and the
 *                  S&P 500.
 *   Institutional  13F managers (holders, buyers, sellers, quarters) and the US-listed ETFs that hold it, with each fund's money in
 *                  or out and its leaders; ETF money into the stock worked out from the funds' flows times its weight.
 *   Industry ETF   the fund that follows its industry (or any fund that holds it): beta and correlation both ways, returns side by
 *                  side, relative strength, the fund's daily money in and out, its largest holdings with the industry leaders marked,
 *                  and which holdings lead and lag this month.
 *   Peers          its rank in the industry, the industry's largest companies side by side with the industry average and the
 *                  S&P 500, the scorecard stock against its fund, and a year of returns against each peer.
 *
 * Data, all already published by the system (nothing asked of a paid source, nothing made up; a figure that cannot be worked out is
 * a dash):
 *   /data/warm/fundamentals-history/t/<T>.json.gz   the company's own SEC filings (justhodl-fundamentals-history)
 *   /data/stock-compare/t/<T>.json                  industry, fund, peers, industry and S&P 500 averages (justhodl-stock-compare)
 *   /data/institutions/t/<T>.json                   13F managers (justhodl-institutions)
 *   /data/etf-universe/s/<T>.json, f/<FUND>.json    ETFs holding a stock, a fund's flows and holdings (justhodl-etf-universe)
 *   /data/stock-order.json                          the industry leaders (justhodl-leaders)
 *   daily bars from the chart engine (window.jhKlines) through jh-chart-dock-plus.js
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhDockResearch) return;
  root.__jhDockResearch = true;
  var doc = root.document;
  var UP = "#089981", DN = "#f23645", AMB = "#F0B429", GREY = "#8a836f", MUT = "#6a6455", LINE = "#2B2820";
  var INK = ["#F0B429", "#4ea1ff", "#c678dd", "#56b6c2", "#98c379", "#e06c75", "#d19a66", "#8a836f"];
  var SECTOR_ETF = { "Technology": "XLK", "Financial Services": "XLF", "Healthcare": "XLV", "Energy": "XLE", "Industrials": "XLI",
    "Consumer Cyclical": "XLY", "Consumer Defensive": "XLP", "Utilities": "XLU", "Real Estate": "XLRE", "Basic Materials": "XLB",
    "Communication Services": "XLC" };
  var DASH = "—", MINUS = "−";

  // ---------------------------------------------------------------- small pure helpers (exported for the tests)
  function fin(v) { return typeof v === "number" && isFinite(v); }
  function esc(v) { return String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;"); }
  function sign(v, s) { return (v < 0 ? MINUS : v > 0 ? "+" : "") + s; }
  function money(v, signed) {
    if (!fin(v)) return DASH;
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]], s = null;
    for (var i = 0; i < u.length && s == null; i++) if (a >= u[i][0]) s = "$" + (a / u[i][0]).toFixed(a / u[i][0] >= 100 ? 0 : a / u[i][0] >= 10 ? 1 : 2) + u[i][1];
    if (s == null) s = "$" + a.toFixed(0);
    return signed ? sign(v, s) : (v < 0 ? MINUS : "") + s;
  }
  function count(v) {
    if (!fin(v)) return DASH;
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]];
    for (var i = 0; i < u.length; i++) if (a >= u[i][0]) return (v < 0 ? MINUS : "") + (a / u[i][0]).toFixed(a / u[i][0] >= 100 ? 0 : 2) + u[i][1];
    return (v < 0 ? MINUS : "") + a.toLocaleString("en-US", { maximumFractionDigits: 0 });
  }
  function num(v, d) { return fin(v) ? (v < 0 ? MINUS : "") + Math.abs(v).toLocaleString("en-US", { minimumFractionDigits: d == null ? 2 : d, maximumFractionDigits: d == null ? 2 : d }) : DASH; }
  function pc(v, d, signed) { // v already in percent units
    if (!fin(v)) return DASH;
    var s = Math.abs(v).toFixed(d == null ? 1 : d) + "%";
    return signed === false ? (v < 0 ? MINUS : "") + s : sign(v, s);
  }
  function ud(v) { return fin(v) ? (v > 0 ? "jup" : v < 0 ? "jdn" : "") : ""; }
  function median(a) { var x = a.filter(fin).sort(function (p, q) { return p - q; }); if (!x.length) return null; var m = x.length >> 1; return x.length % 2 ? x[m] : (x[m - 1] + x[m]) / 2; }
  function rankPct(a, v) { var x = a.filter(fin); if (!x.length || !fin(v)) return null; return 100 * x.filter(function (y) { return y <= v; }).length / x.length; }
  function cagr(a, b, years) { return fin(a) && fin(b) && a > 0 && b > 0 && years > 0 ? 100 * (Math.pow(b / a, 1 / years) - 1) : null; }
  function isoDay(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function secOf(iso) { return Date.parse(iso + "T00:00:00Z") / 1000; }

  // A filed cell: [first filed, day] or [first filed, day, newest, day] -> the figure as it stands now.
  function cv(c) { if (Array.isArray(c)) { var v = c.length >= 4 ? c[2] : c[0]; return fin(v) ? v : null; } return fin(c) ? c : null; }
  // One line of a fundamentals document by year ("y") or quarter ("q"); per-share lines and share counts on today's shares.
  function lineOf(F, key, ax) {
    var it = F && F.items && F.items[key];
    if (!it) return null;
    var n = ax === "y" ? (F.years || []).length : (F.quarters || []).length, adj = it[ax + "a"], a = it[ax] || [], out = [], i;
    if (Array.isArray(adj) && adj.length === n) return adj.map(function (v) { return fin(v) ? v : null; });
    for (i = 0; i < n; i++) out.push(cv(a[i]));
    return out.some(fin) ? out : null;
  }
  function metricOf(F, key, ax) {
    var m = F && F.metrics && F.metrics[ax], a = m && m[key];
    return Array.isArray(a) ? a.map(function (v) { return fin(v) ? v : null; }) : null;
  }
  function kindOf(F, key) { var it = F && F.items && F.items[key]; return it ? it.kind : null; }
  // Free cash flow by period from the filed lines (operating cash flow less capital spending).
  function fcfOf(F, ax) {
    var o = lineOf(F, "operating_cash_flow", ax), c = lineOf(F, "capex", ax);
    if (!o) return null;
    return o.map(function (v, i) { return fin(v) ? v - (c && fin(c[i]) ? Math.abs(c[i]) : 0) : null; });
  }
  // Trailing twelve months at quarter i: four quarters summed (flows and per-share flows) or quarter i (balances, share counts).
  function ttmAt(arr, i, kind) {
    if (!arr || i < 0) return null;
    if (kind === "stock" || kind === "average") return fin(arr[i]) ? arr[i] : null;
    if (i < 3) return null;
    var s = 0;
    for (var k = i - 3; k <= i; k++) { if (!fin(arr[k])) return null; s += arr[k]; }
    return s;
  }
  // Month-end closes from daily bars.
  function monthly(d) {
    var out = [], last = null;
    (d || []).forEach(function (b) { var k = isoDay(b.time).slice(0, 7); if (last && last.k === k) { last.t = b.time; last.c = b.close; } else { last = { k: k, t: b.time, c: b.close }; out.push(last); } });
    return out.map(function (m) { return [m.t, m.c]; });
  }
  // Per-share fundamentals known at each month end (only quarters already filed by then: no look-ahead).
  function perShareHistory(F, d) {
    var Q = (F && F.quarters) || [];
    if (Q.length < 4) return [];
    var eps = lineOf(F, "eps_diluted", "q"), rev = lineOf(F, "revenue", "q"), sh = lineOf(F, "shares_diluted", "q"), so = lineOf(F, "shares_outstanding", "q") || sh,
      eq = lineOf(F, "equity", "q"), fcf = fcfOf(F, "q"), dps = lineOf(F, "dividends_per_share", "q"), ni = lineOf(F, "net_income", "q");
    var filed = Q.map(function (q) { return q.filed || q.end; });
    var out = [], qi = -1;
    monthly(d).forEach(function (m) {
      var iso = isoDay(m[0]);
      while (qi + 1 < Q.length && filed[qi + 1] && filed[qi + 1] <= iso) qi++;
      if (qi < 3) return;
      var shares = sh && fin(sh[qi]) ? sh[qi] : null, sout = so && fin(so[qi]) ? so[qi] : shares;
      var e = ttmAt(eps, qi, "per_share");
      if (!fin(e) && ni && shares) { var n4 = ttmAt(ni, qi, "flow"); e = fin(n4) ? n4 / shares : null; }
      var r = ttmAt(rev, qi, "flow"), f = ttmAt(fcf, qi, "flow"), b = eq && fin(eq[qi]) ? eq[qi] : null, dv = ttmAt(dps, qi, "per_share");
      out.push({ t: m[0], px: m[1], q: qi, eps: e, rps: fin(r) && shares ? r / shares : null, fps: fin(f) && shares ? f / shares : null,
        bps: fin(b) && sout ? b / sout : null, dps: dv, mcap: sout ? m[1] * sout : null });
    });
    return out;
  }
  function multiples(h) {
    return h.map(function (r) {
      return { t: r.t, pe: fin(r.eps) && r.eps > 0 ? r.px / r.eps : null, ps: fin(r.rps) && r.rps > 0 ? r.px / r.rps : null,
        pb: fin(r.bps) && r.bps > 0 ? r.px / r.bps : null, pfcf: fin(r.fps) && r.fps > 0 ? r.px / r.fps : null,
        dy: fin(r.dps) && r.dps > 0 ? 100 * r.dps / r.px : null, ey: fin(r.eps) ? 100 * r.eps / r.px : null };
    });
  }
  // Beta and correlation of a against b over the last n paired days; up and down beta from the days b rose or fell.
  function betaOf(ra, rb, n) {
    var keys = Object.keys(ra).filter(function (k) { return fin(ra[k]) && fin(rb[k]); }).sort().slice(-n);
    if (keys.length < Math.min(40, n * 0.6)) return null;
    function reg(ks) {
      if (ks.length < 15) return null;
      var x = ks.map(function (k) { return rb[k]; }), y = ks.map(function (k) { return ra[k]; });
      var mx = x.reduce(function (s, v) { return s + v; }, 0) / x.length, my = y.reduce(function (s, v) { return s + v; }, 0) / y.length, sxy = 0, sxx = 0, syy = 0;
      for (var i = 0; i < x.length; i++) { sxy += (x[i] - mx) * (y[i] - my); sxx += (x[i] - mx) * (x[i] - mx); syy += (y[i] - my) * (y[i] - my); }
      return sxx > 0 ? { beta: sxy / sxx, corr: syy > 0 ? sxy / Math.sqrt(sxx * syy) : null, n: ks.length } : null;
    }
    var all = reg(keys);
    if (!all) return null;
    var upB = reg(keys.filter(function (k) { return rb[k] > 0; })), dnB = reg(keys.filter(function (k) { return rb[k] < 0; }));
    var va = Math.sqrt(keys.reduce(function (s, k) { return s + ra[k] * ra[k]; }, 0) / keys.length) * Math.sqrt(252);
    return { beta: all.beta, corr: all.corr, n: all.n, up: upB ? upB.beta : null, down: dnB ? dnB.beta : null, vol: va };
  }

  // ---------------------------------------------------------------- pictures (SVG, no library)
  function niceTicks(lo, hi, n) {
    var span = hi - lo > Math.abs(hi) * 1e-9 ? hi - lo : Math.abs(hi) || 1, step = Math.pow(10, Math.floor(Math.log10(span / n))), err = span / n / step;
    step *= err >= 7.5 ? 10 : err >= 3.5 ? 5 : err >= 1.5 ? 2 : 1;
    var out = [];
    for (var v = Math.ceil(lo / step) * step, k = 0; v <= hi + step * 1e-9 && k < 50; v += step, k++) out.push(+v.toPrecision(12)); // a flat line cannot loop forever
    return out;
  }
  function shortNum(v) {
    if (!fin(v)) return "";
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]];
    for (var i = 0; i < u.length; i++) if (a >= u[i][0]) return (v < 0 ? MINUS : "") + +(a / u[i][0]).toFixed(1) + u[i][1];
    return (v < 0 ? MINUS : "") + +a.toFixed(a >= 100 ? 0 : a >= 10 ? 1 : 2);
  }
  /* A time chart: series [{name, color, pts: [[unix seconds, value]], axis: "r" for the right scale, dash}], opts {h, log, fmt,
     fmtR, refs: [{v, label, color, axis}], area}. The last value of each line is written at its end. */
  function lineChart(series, opts) {
    opts = opts || {};
    var z0 = opts.z ? opts.z[0] : -Infinity, z1 = opts.z ? opts.z[1] : Infinity;
    series = (series || []).map(function (s) {
      var src = s.pts || [];
      // a series may carry its daily points too; they are used when the zoomed window holds few enough of them to draw
      if (s.dense && opts.z) { var nd = 0; s.dense.forEach(function (p) { if (p[0] >= z0 && p[0] <= z1) nd++; }); if (nd > 1 && nd <= 1800) src = s.dense; }
      return Object.assign({}, s, { pts: src.filter(function (p) { return fin(p[0]) && fin(p[1]) && (!opts.log || p[1] > 0) && p[0] >= z0 && p[0] <= z1; }) });
    }).filter(function (s) { return s.pts.length > 1; });
    if (!series.length) return "";
    var W = opts.w || 520, H = opts.h || 150, hasR = series.some(function (s) { return s.axis === "r"; }), L = 46, R = hasR ? 46 : 40, T = 8, B = 18;
    var t0 = Infinity, t1 = -Infinity;
    series.forEach(function (s) { t0 = Math.min(t0, s.pts[0][0]); t1 = Math.max(t1, s.pts[s.pts.length - 1][0]); });
    function scale(axis) {
      var vs = [];
      series.forEach(function (s) { if ((s.axis === "r") === (axis === "r")) s.pts.forEach(function (p) { vs.push(p[1]); }); });
      (opts.refs || []).forEach(function (r) { if ((r.axis === "r") === (axis === "r") && fin(r.v)) vs.push(r.v); });
      if (!vs.length) return null;
      var lo = Math.min.apply(null, vs), hi = Math.max.apply(null, vs);
      if (opts.zero && lo > 0) lo = 0;
      if (hi === lo) { hi = hi * 1.05 + 1; lo = lo * 0.95 - (lo === 0 ? 1 : 0); }
      var log = opts.log && lo > 0;
      var f = log ? function (v) { return Math.log(v); } : function (v) { return v; };
      var a = f(lo), b = f(hi), pad = (b - a) * 0.06;
      a -= pad; b += pad;
      return { y: function (v) { return T + (H - T - B) * (1 - (f(v) - a) / ((b - a) || 1)); }, lo: lo, hi: hi, log: log };
    }
    var SL = scale("l"), SR = hasR ? scale("r") : null;
    function X(t) { return L + (W - L - R) * ((t - t0) / ((t1 - t0) || 1)); }
    var g = "<svg viewBox='0 0 " + W + " " + H + "' class=dr-svg role=img data-dr-lx='" + [L, R, T, B, W, H, t0, t1].join(",") + "'>";
    // y grid labels (left scale) and year ticks
    function yLabels(S, side, fmt) {
      if (!S) return "";
      var ticks = S.log ? (function () { var out = [], p = Math.pow(10, Math.floor(Math.log10(S.lo))); for (; p <= S.hi * 1.0001; p *= 10) [1, 2, 5].forEach(function (m) { var v = p * m; if (v >= S.lo * 0.95 && v <= S.hi * 1.05) out.push(v); }); return out.length >= 2 ? out : niceTicks(S.lo, S.hi, 4); })() : niceTicks(S.lo, S.hi, 4);
      return ticks.map(function (v) {
        var y = S.y(v).toFixed(1);
        return (side === "l" ? "<line x1=" + L + " x2=" + (W - R) + " y1=" + y + " y2=" + y + " class=dr-gl />" : "") +
          "<text x=" + (side === "l" ? L - 4 : W - R + 4) + " y=" + (+y + 3) + " class=dr-tx text-anchor=" + (side === "l" ? "end" : "start") + ">" + esc((fmt || shortNum)(v)) + "</text>";
      }).join("");
    }
    g += yLabels(SL, "l", opts.fmt) + (SR ? yLabels(SR, "r", opts.fmtR) : "");
    var y0 = new Date(t0 * 1000).getUTCFullYear(), y1 = new Date(t1 * 1000).getUTCFullYear(), span = y1 - y0, narrow = W < 400, stepY = span > 24 ? 5 : span > (narrow ? 6 : 12) ? 2 : 1;
    if (span <= 1) {
      for (var mt = Date.UTC(y0, new Date(t0 * 1000).getUTCMonth() + 1, 1) / 1000, k = 0; mt < t1 && k < 30; k++, mt = Date.UTC(new Date(mt * 1000).getUTCFullYear(), new Date(mt * 1000).getUTCMonth() + 2, 1) / 1000) {
        g += "<text x=" + X(mt).toFixed(1) + " y=" + (H - 5) + " class=dr-tx text-anchor=middle>" + "JFMAMJJASOND".charAt(new Date(mt * 1000).getUTCMonth()) + "</text>";
      }
    } else {
      for (var yy = y0 + 1; yy <= y1; yy++) {
        if ((yy % stepY) !== 0) continue;
        var tx = Date.UTC(yy, 0, 1) / 1000;
        g += "<line x1=" + X(tx).toFixed(1) + " x2=" + X(tx).toFixed(1) + " y1=" + T + " y2=" + (H - B) + " class=dr-gv /><text x=" + X(tx).toFixed(1) + " y=" + (H - 5) + " class=dr-tx text-anchor=middle>" + (span > 12 || narrow ? "'" + String(yy).slice(2) : yy) + "</text>";
      }
    }
    (opts.refs || []).forEach(function (r) {
      var S = r.axis === "r" ? SR : SL;
      if (!S || !fin(r.v)) return;
      var y = S.y(r.v).toFixed(1);
      g += "<line x1=" + L + " x2=" + (W - R) + " y1=" + y + " y2=" + y + " style='stroke:" + (r.color || GREY) + ";stroke-dasharray:4 3;stroke-width:1' />" +
        (r.label ? "<text x=" + (L + 4) + " y=" + (+y - 3) + " class=dr-tx style='fill:" + (r.color || GREY) + "'>" + esc(r.label) + "</text>" : "");
    });
    series.forEach(function (s) {
      var S = s.axis === "r" ? SR : SL;
      var path = s.pts.map(function (p, i) { return (i ? "L" : "M") + X(p[0]).toFixed(1) + " " + S.y(p[1]).toFixed(1); }).join("");
      if (opts.area && s === series[0]) g += "<path d='" + path + "L" + X(s.pts[s.pts.length - 1][0]).toFixed(1) + " " + (H - B) + "L" + X(s.pts[0][0]).toFixed(1) + " " + (H - B) + "Z' style='fill:" + s.color + ";opacity:.08' />";
      g += "<path d='" + path + "' style='fill:none;stroke:" + s.color + ";stroke-width:" + (s.w || 1.5) + "px" + (s.dash ? ";stroke-dasharray:" + s.dash : "") + "'><title>" + esc(s.name || "") + "</title></path>";
      var lp = s.pts[s.pts.length - 1];
      g += "<circle cx=" + X(lp[0]).toFixed(1) + " cy=" + S.y(lp[1]).toFixed(1) + " r=2.2 style='fill:" + s.color + "' />";
    });
    g += "</svg>";
    var legend = series.filter(function (s) { return s.name; }).map(function (s) {
      var lp = s.pts[s.pts.length - 1], f = s.axis === "r" ? (opts.fmtR || shortNum) : (opts.fmt || shortNum);
      return "<span><b style='background:" + s.color + "'></b>" + esc(s.name) + (s.noLast ? "" : " <em>" + esc(f(lp[1])) + "</em>") + (s.axis === "r" ? " <small>(right)</small>" : "") + "</span>";
    }).join("");
    return (legend ? "<div class=dr-lg>" + legend + "</div>" : "") + g;
  }
  /* Bars by period: labels [], values [], opts {h, color, fmt, signColors}. Negative bars red, the rest one colour. */
  function barChart(labels, values, opts) {
    opts = opts || {};
    var pts = values.map(function (v, i) { return [i, v]; }).filter(function (p) { return fin(p[1]); });
    if (pts.length < 2) return "";
    if (opts.z) { // zoomed: only the periods from z[0] to z[1]
      var a = Math.max(0, opts.z[0]), b = Math.min(values.length - 1, opts.z[1]);
      labels = labels.slice(a, b + 1); values = values.slice(a, b + 1);
      if (opts.line) opts = Object.assign({}, opts, { line: Object.assign({}, opts.line, { vals: (opts.line.vals || []).slice(a, b + 1) }) });
      pts = values.map(function (v, i) { return [i, v]; }).filter(function (p) { return fin(p[1]); });
      if (pts.length < 2) return "";
    }
    var LN = opts.line && (opts.line.vals || []).filter(fin).length >= 2 ? opts.line : null;
    var W = opts.w || 520, H = opts.h || 104, L = 44, R = LN ? 40 : 6, T = 10, B = 16, n = values.length;
    var lo = Math.min(0, Math.min.apply(null, pts.map(function (p) { return p[1]; }))), hi = Math.max(0, Math.max.apply(null, pts.map(function (p) { return p[1]; })));
    if (hi === lo) hi = lo + 1;
    function Y(v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); }
    var bw = (W - L - R) / n, g = "<svg viewBox='0 0 " + W + " " + H + "' class=dr-svg role=img data-dr-bx='" + [L, R, T, B, W, H, n].join(",") + "'>";
    niceTicks(lo, hi, 3).forEach(function (v) { g += "<line x1=" + L + " x2=" + (W - R) + " y1=" + Y(v).toFixed(1) + " y2=" + Y(v).toFixed(1) + " class=" + (v === 0 ? "dr-zl" : "dr-gl") + " /><text x=" + (L - 4) + " y=" + (Y(v) + 3).toFixed(1) + " class=dr-tx text-anchor=end>" + esc((opts.fmt || shortNum)(v)) + "</text>"; });
    var every = Math.max(1, Math.ceil(n / (W < 400 ? 5 : 10)));
    values.forEach(function (v, i) {
      var x = L + i * bw + bw * 0.14, w = Math.max(1, bw * 0.72);
      if (fin(v)) {
        var y = Y(Math.max(v, 0)), h = Math.abs(Y(v) - Y(0));
        g += "<rect x=" + x.toFixed(1) + " y=" + y.toFixed(1) + " width=" + w.toFixed(1) + " height=" + Math.max(0.6, h).toFixed(1) + " style='fill:" + (v < 0 ? DN : (opts.color || AMB)) + ";opacity:" + (i === n - 1 ? 1 : 0.8) + "'><title>" + esc(labels[i] + ": " + (opts.fmt || shortNum)(v)) + "</title></rect>";
      }
      if ((n - 1 - i) % every === 0) g += "<text x=" + (x + w / 2).toFixed(1) + " y=" + (H - 4) + " class=dr-tx text-anchor=middle>" + esc(labels[i]) + "</text>";
    });
    var last = pts[pts.length - 1];
    g += "<text x=" + (W - R) + " y=" + (T - 1) + " class=dr-tx text-anchor=end style='fill:#b5ad99'>" + esc(labels[last[0]] + " " + (opts.fmt || shortNum)(last[1])) + "</text>";
    if (LN) { // the price at the end of each period, on its own scale at the right
      var lv = LN.vals.filter(fin), llo = Math.min.apply(null, lv), lhi = Math.max.apply(null, lv), lp = (lhi - llo) * 0.08 || Math.abs(lhi) * 0.05 || 1;
      llo -= lp; lhi += lp;
      var YL = function (v) { return T + (H - T - B) * (1 - (v - llo) / (lhi - llo)); }, path = "";
      LN.vals.forEach(function (v, i) { if (fin(v)) path += (path ? "L" : "M") + (L + i * bw + bw / 2).toFixed(1) + " " + YL(v).toFixed(1); });
      g += "<path d='" + path + "' style='fill:none;stroke:" + PXC + ";stroke-width:1.2px;stroke-dasharray:3 2'><title>" + esc((LN.name || "Price") + " at the end of each period") + "</title></path>";
      niceTicks(llo, lhi, 3).forEach(function (v) { g += "<text x=" + (W - R + 4) + " y=" + (YL(v) + 3).toFixed(1) + " class=dr-tx style='fill:" + PXC + ";opacity:.75'>$" + esc(shortNum(v)) + "</text>"; });
      g += "<text x=" + (L + 2) + " y=" + (T - 1) + " class=dr-tx style='fill:" + PXC + ";opacity:.8'>┄ price, right</text>";
    }
    return g + "</svg>";
  }
  // A bar from low to high with a mark for where today sits (0..100).
  function rankBar(p) {
    if (!fin(p)) return "";
    var c = p >= 80 ? DN : p <= 20 ? UP : AMB;
    return "<span class=dr-rb title='Higher than " + Math.round(p) + "% of the readings'><b style='left:calc(" + p.toFixed(1) + "% - 1px);background:" + c + "'></b></span>";
  }

  // ---------------------------------------------------------------- data
  var J = {};
  function getJSON(path) {
    if (!(path in J)) J[path] = root.fetch("/" + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
    return J[path];
  }
  function unpack(buf) {
    var b = new Uint8Array(buf);
    if (b.length > 2 && b[0] === 0x1f && b[1] === 0x8b) {
      if (!root.DecompressionStream) return Promise.resolve(null);
      return new root.Response(new root.Blob([b]).stream().pipeThrough(new root.DecompressionStream("gzip"))).text().then(JSON.parse);
    }
    return Promise.resolve(JSON.parse(new root.TextDecoder("utf-8").decode(b)));
  }
  function getGz(path) {
    if (!(path in J)) J[path] = root.fetch("/" + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.arrayBuffer().then(unpack) : null; }).catch(function () { return null; });
    return J[path];
  }
  function plain(sym) { var t = String(sym || "").trim().toUpperCase(); return /^[A-Z][A-Z0-9]{0,6}([.\-][A-Z0-9]{1,3})?$/.test(t) ? t : null; }
  function variants(t) { var v = [t]; if (t.indexOf(".") > 0) v.push(t.replace(".", "-")); if (t.indexOf("-") > 0) v.push(t.replace("-", ".")); return v; }
  function firstOf(t, make, gz) {
    var v = variants(t), i = 0;
    function next() { if (i >= v.length) return Promise.resolve(null); var p = make(v[i++]); return (gz ? getGz(p) : getJSON(p)).then(function (d) { return d || next(); }); }
    return next();
  }
  function fundamentals(t) { return firstOf(t, function (x) { return "data/warm/fundamentals-history/t/" + encodeURIComponent(x) + ".json.gz"; }, true); }
  function compare(t) { return firstOf(t, function (x) { return "data/stock-compare/t/" + encodeURIComponent(x) + ".json"; }); }
  function inst(t) { return firstOf(t, function (x) { return "data/institutions/t/" + encodeURIComponent(x) + ".json"; }); }
  function etfStock(t) { return firstOf(t, function (x) { return "data/etf-universe/s/" + encodeURIComponent(x) + ".json"; }); }
  function etfFund(t) { return t ? getJSON("data/etf-universe/f/" + encodeURIComponent(t) + ".json") : Promise.resolve(null); }
  var leaderSet = null;
  function leaders() {
    if (leaderSet) return Promise.resolve(leaderSet);
    return getJSON("data/stock-order.json").then(function (d) { leaderSet = {}; ((d && d.leaders) || []).forEach(function (t) { leaderSet[String(t).toUpperCase()] = true; }); return leaderSet; });
  }

  // ---------------------------------------------------------------- statements from Financial Modeling Prep, for companies with no SEC history here
  // Khalid (Dec 14 2026, 14:31 UTC): "you used to have financias before ... maybe you were teying to get them feom sec ... you should have at least
  // 10 years worth of financials". About 1,844 companies (most that file their yearly report abroad, like TSM or ASML) have nothing in US dollars under
  // US accounting tags at the SEC, so the SEC record above is empty for them. For those, and for any company whose SEC record holds fewer than 10 years
  // when FMP holds more, the same tabs read FMP's statements through the data proxy, in the currency the company reports in, and say so.
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev";
  function fmpData(ep, t, extra) {
    var u = PROXY + "/fmp?ep=" + ep + "&symbol=" + encodeURIComponent(t) + (extra || "");
    if (!(u in J)) J[u] = root.fetch(u).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) { return d && d.data != null ? d.data : null; }).catch(function () { return null; });
    return J[u];
  }
  // [our line, kind, FMP fields to try in order, "abs" to keep a payment positive]
  var FMP_LINES = {
    income: [["revenue", "flow", ["revenue"]], ["cost_of_revenue", "flow", ["costOfRevenue"]], ["gross_profit", "flow", ["grossProfit"]],
      ["research", "flow", ["researchAndDevelopmentExpenses"]], ["selling_general_admin", "flow", ["sellingGeneralAndAdministrativeExpenses"]],
      ["operating_expenses", "flow", ["operatingExpenses"]], ["operating_income", "flow", ["operatingIncome"]], ["interest_expense", "flow", ["interestExpense"]],
      ["interest_income", "flow", ["interestIncome"]], ["pretax_income", "flow", ["incomeBeforeTax"]], ["income_tax", "flow", ["incomeTaxExpense"]],
      ["net_income", "flow", ["netIncome", "bottomLineNetIncome"]], ["eps_basic", "per_share", ["eps"]], ["eps_diluted", "per_share", ["epsDiluted", "epsdiluted"]],
      ["shares_diluted", "average", ["weightedAverageShsOutDil"]], ["shares_outstanding", "stock", ["weightedAverageShsOut"]]],
    balance: [["cash", "stock", ["cashAndCashEquivalents"]], ["short_term_investments", "stock", ["shortTermInvestments"]], ["receivables", "stock", ["netReceivables", "accountsReceivables"]],
      ["inventory", "stock", ["inventory"]], ["current_assets", "stock", ["totalCurrentAssets"]], ["property_plant_equipment", "stock", ["propertyPlantEquipmentNet"]],
      ["goodwill", "stock", ["goodwill"]], ["intangibles", "stock", ["intangibleAssets"]], ["long_term_investments", "stock", ["longTermInvestments"]],
      ["assets", "stock", ["totalAssets"]], ["payables", "stock", ["accountPayables", "accountsPayables"]], ["deferred_revenue", "stock", ["deferredRevenue"]],
      ["current_liabilities", "stock", ["totalCurrentLiabilities"]], ["debt_current", "stock", ["shortTermDebt"]], ["debt_long", "stock", ["longTermDebt"]],
      ["total_debt", "stock", ["totalDebt"]], ["liabilities", "stock", ["totalLiabilities"]], ["retained_earnings", "stock", ["retainedEarnings"]],
      ["equity", "stock", ["totalStockholdersEquity"]]],
    cash: [["operating_cash_flow", "flow", ["operatingCashFlow", "netCashProvidedByOperatingActivities"]], ["capex", "flow", ["capitalExpenditure", "investmentsInPropertyPlantAndEquipment"], "abs"],
      ["depreciation", "flow", ["depreciationAndAmortization"]], ["stock_compensation", "flow", ["stockBasedCompensation"]],
      ["change_receivables", "flow", ["accountsReceivables"]], ["change_inventory", "flow", ["inventory"]],
      ["investing_cash_flow", "flow", ["netCashProvidedByInvestingActivities", "netCashUsedForInvestingActivites"]], ["acquisitions", "flow", ["acquisitionsNet"]],
      ["financing_cash_flow", "flow", ["netCashProvidedByFinancingActivities", "netCashUsedProvidedByFinancingActivities"]],
      ["dividends_paid", "flow", ["commonDividendsPaid", "netDividendsPaid", "dividendsPaid"], "abs"], ["buybacks", "flow", ["commonStockRepurchased"], "abs"],
      ["debt_issued", "flow", ["netDebtIssuance"]], ["debt_repaid", "flow", ["debtRepayment"]], ["change_in_cash", "flow", ["netChangeInCash"]]]
  };
  function pickNum(row, fields) { for (var i = 0; i < fields.length; i++) { var v = row && row[fields[i]]; if (fin(v)) return v; } return null; }
  // Year-by-year and quarter-by-quarter ratios the SEC record carries in "metrics", worked out the same way from FMP's lines.
  function fmpMetrics(F, ax) {
    var P = ax === "y" ? F.years : F.quarters, n = P.length, L = function (k) { return lineOf(F, k, ax) || P.map(function () { return null; }); };
    var rev = L("revenue"), gp = L("gross_profit"), op = L("operating_income"), ni = L("net_income"), eq = L("equity"), as = L("assets"), debt = L("total_debt"),
      cash = L("cash"), sti = L("short_term_investments"), eps = L("eps_diluted"), sh = L("shares_diluted"), so = L("shares_outstanding"), tax = L("income_tax"),
      pre = L("pretax_income"), intx = L("interest_expense"), sbc = L("stock_compensation"), rd = L("research"), cx = L("capex"), dv = L("dividends_paid"), fcf = fcfOf(F, ax) || rev.map(function () { return null; });
    var back = P.map(function (p, i) {
      if (ax === "y") return i > 0 && p.fy - P[i - 1].fy === 1 ? i - 1 : null;
      for (var j = i - 1; j >= 0; j--) if (P[j].fy === p.fy - 1 && P[j].q === p.q) return j;
      return null;
    });
    function pct(a, b) { return fin(a) && fin(b) && b !== 0 ? 100 * a / b : null; }
    function gr(col, i) { var p = back[i] == null ? null : col[back[i]]; return fin(col[i]) && fin(p) && p !== 0 ? 100 * (col[i] - p) / Math.abs(p) : null; }
    var m = {}, i;
    function put(k, f) { var a = []; for (i = 0; i < n; i++) a.push(f(i)); if (a.some(fin)) m[k] = a; }
    put("revenue_growth_pct", function (i) { return gr(rev, i); });
    put("eps_growth_pct", function (i) { return gr(eps, i); });
    put("gross_margin_pct", function (i) { return pct(gp[i], rev[i]); });
    put("operating_margin_pct", function (i) { return pct(op[i], rev[i]); });
    put("net_margin_pct", function (i) { return pct(ni[i], rev[i]); });
    put("free_cash_flow", function (i) { return fcf[i]; });
    put("free_cash_flow_margin_pct", function (i) { return pct(fcf[i], rev[i]); });
    put("net_debt", function (i) { return fin(debt[i]) ? debt[i] - (cash[i] || 0) - (sti[i] || 0) : null; });
    if (ax === "y") {
      put("return_on_equity_pct", function (i) { var p = back[i] == null ? null : eq[back[i]], a = fin(p) && fin(eq[i]) ? (eq[i] + p) / 2 : eq[i]; return fin(a) && a > 0 ? pct(ni[i], a) : null; });
      put("return_on_assets_pct", function (i) { return pct(ni[i], as[i]); });
      put("debt_to_equity", function (i) { return fin(debt[i]) && fin(eq[i]) && eq[i] > 0 ? debt[i] / eq[i] : null; });
      put("tax_rate_pct", function (i) { return fin(pre[i]) && pre[i] > 0 ? pct(tax[i], pre[i]) : null; });
      put("interest_cover", function (i) { return fin(op[i]) && fin(intx[i]) && intx[i] > 0 ? op[i] / intx[i] : null; });
      put("stock_compensation_to_revenue_pct", function (i) { return pct(sbc[i], rev[i]); });
      put("research_to_revenue_pct", function (i) { return pct(rd[i], rev[i]); });
      put("capex_to_revenue_pct", function (i) { return pct(cx[i], rev[i]); });
      put("payout_pct", function (i) { return fin(ni[i]) && ni[i] > 0 ? pct(dv[i], ni[i]) : null; });
      put("share_count_change_pct", function (i) { return gr(sh, i); });
      put("book_value_per_share", function (i) { return fin(eq[i]) && fin(so[i]) && so[i] ? eq[i] / so[i] : null; });
    }
    return m;
  }
  // FMP's three statements (each a list, newest first) -> a document shaped like the SEC record, oldest first.
  function fromFmp(t, ann, qtr) {
    function periods(rows, ax) {
      var inc = (rows.income || []).filter(function (r) { return r && r.date; }).slice().sort(function (a, b) { return a.date < b.date ? -1 : 1; });
      var seen = {}, P = [];
      inc.forEach(function (r) {
        if (seen[r.date]) return;
        seen[r.date] = 1;
        var fy = parseInt(r.fiscalYear || r.calendarYear || String(r.date).slice(0, 4), 10), q = ax === "q" ? parseInt(String(r.period || "").replace(/\D/g, ""), 10) : null;
        if (!fin(fy) || (ax === "q" && !(q >= 1 && q <= 4))) return;
        P.push(ax === "y" ? { fy: fy, end: r.date, filed: r.filingDate || r.fillingDate || "" } : { fy: fy, q: q, end: r.date, filed: r.filingDate || r.fillingDate || "" });
      });
      return P;
    }
    var years = periods(ann, "y"), quarters = periods(qtr, "q");
    if (years.length < 2) return null;
    var items = {}, currency = null, last = "";
    [["y", years, ann], ["q", quarters, qtr]].forEach(function (x) {
      var ax = x[0], P = x[1], rows = x[2];
      Object.keys(FMP_LINES).forEach(function (st) {
        var by = {};
        (rows[st] || []).forEach(function (r) { if (r && r.date && !by[r.date]) by[r.date] = r; if (r && r.reportedCurrency && !currency) currency = r.reportedCurrency; });
        FMP_LINES[st].forEach(function (L) {
          var vals = P.map(function (p) { var v = pickNum(by[p.end], L[2]); return fin(v) && L[3] === "abs" ? Math.abs(v) : v; });
          if (!vals.some(fin)) return;
          var it = items[L[0]] || (items[L[0]] = { kind: L[1], statement: st, y: years.map(function () { return null; }), q: quarters.map(function () { return null; }) });
          it[ax] = vals;
        });
      });
      P.forEach(function (p) { if (p.filed > last) last = p.filed; });
    });
    var F = { ticker: t, name: t, currency: currency || "USD", source: "fmp", years: years, quarters: quarters, items: items, splits: [],
      depth: { years: years.length, first_fy: years[0].fy, last_fy: years[years.length - 1].fy, quarters: quarters.length, last_filed: String(last).slice(0, 10) } };
    F.metrics = { y: fmpMetrics(F, "y"), q: fmpMetrics(F, "q") };
    return F;
  }
  function fmpStatements(t) {
    var ep = { income: "income-statement", balance: "balance-sheet-statement", cash: "cash-flow-statement" }, keys = Object.keys(ep);
    function side(per, lim) {
      return Promise.all(keys.map(function (k) { return fmpData(ep[k], t, "&period=" + per + "&limit=" + lim); })).then(function (a) {
        var o = {}; keys.forEach(function (k, i) { o[k] = Array.isArray(a[i]) ? a[i] : []; }); return o;
      });
    }
    return Promise.all([side("annual", 40), side("quarter", 40)]).then(function (x) { return fromFmp(t, x[0], x[1]); }).catch(function () { return null; });
  }
  // The SEC record when it holds 10 years or more; otherwise whichever of the SEC record and FMP's statements reaches further back.
  var anyDocs = {};
  function fundamentalsAny(t) {
    if (anyDocs[t]) return anyDocs[t];
    anyDocs[t] = fundamentals(t).then(function (F) {
      if (F && (F.years || []).length >= 10) return F;
      return fmpStatements(t).then(function (G) {
        if (!G) return F;
        if (!F) return G;
        return G.years.length > (F.years || []).length ? G : F;
      });
    });
    return anyDocs[t];
  }

  // ---------------------------------------------------------------- state (toggles), saved between visits
  var ST = { finAx: "y", finSt: "income", finAll: false, finView: "v", visAx: "y", visFun: "eps", visSpan: "all", visPx: "on", visPxCard: "on", visAllV: 1, etfPick: {} };
  try { var saved = JSON.parse(root.localStorage.getItem("jh-dr-state") || "null"); if (saved) Object.keys(ST).forEach(function (k) { if (saved[k] != null && k !== "etfPick") ST[k] = saved[k]; });
    // Khalid (Dec 14 2026, 16:38 UTC): "The visuals should cover the entire stock history". A shorter span saved before that opens as All once.
    if (saved && !saved.visAllV) { ST.visSpan = "all"; ST.visAllV = 1; } } catch (e) {}
  function save() { try { var c = Object.assign({}, ST); delete c.etfPick; delete c._secYears; root.localStorage.setItem("jh-dr-state", JSON.stringify(c)); } catch (e) {} }
  function chips(name, list, cur) {
    return "<div class=dr-chips>" + list.map(function (o) { return "<button type=button data-dr='" + name + "=" + esc(o[0]) + "' class='" + (String(cur) === String(o[0]) ? "on" : "") + "'>" + esc(o[1]) + "</button>"; }).join("") + "</div>";
  }
  function symLink(t, label) { return "<a href='#' data-dr-sym='" + esc(t) + "' title='Open " + esc(t) + " on the chart'>" + esc(label || t) + "</a>"; }
  function note(s) { return "<div class=note>" + s + "</div>"; }
  function tile(label, value, klass, title) {
    return "<div class=dp-c" + (title ? " title='" + esc(title) + "'" : "") + "><span>" + esc(label) + "</span><i class='" + (klass || "") + "'>" + value + "</i></div>";
  }
  function plainOnly(sym) { return note("This tab reads company filings and fund holdings, so it needs a stock or fund ticker. " + esc(sym) + " is not one."); }

  // ---------------------------------------------------------------- Financials
  var STATEMENTS = {
    income: [["revenue", "Revenue"], ["cost_of_revenue", "Cost of revenue"], ["gross_profit", "Gross profit"], ["research", "Research and development"],
      ["selling_general_admin", "Selling, general and admin"], ["operating_expenses", "Operating expenses"], ["operating_income", "Operating income"],
      ["interest_expense", "Interest expense"], ["interest_income", "Interest income"], ["pretax_income", "Pretax income"], ["income_tax", "Income tax"],
      ["net_income", "Net income"], ["eps_basic", "EPS basic"], ["eps_diluted", "EPS diluted"], ["shares_diluted", "Shares diluted"], ["dividends_per_share", "Dividends per share"]],
    balance: [["cash", "Cash"], ["short_term_investments", "Short-term investments"], ["receivables", "Receivables"], ["inventory", "Inventory"],
      ["current_assets", "Current assets"], ["property_plant_equipment", "Property, plant, equipment"], ["goodwill", "Goodwill"], ["intangibles", "Intangibles"],
      ["long_term_investments", "Long-term investments"], ["assets", "Total assets"], ["payables", "Payables"], ["deferred_revenue", "Deferred revenue"],
      ["current_liabilities", "Current liabilities"], ["debt_current", "Debt due within a year"], ["debt_long", "Long-term debt"], ["total_debt", "Total debt"],
      ["liabilities", "Total liabilities"], ["retained_earnings", "Retained earnings"], ["equity", "Shareholders' equity"], ["shares_outstanding", "Shares outstanding"]],
    cash: [["operating_cash_flow", "Operating cash flow"], ["capex", "Capital spending"], ["_fcf", "Free cash flow"], ["depreciation", "Depreciation"],
      ["stock_compensation", "Stock compensation"], ["change_receivables", "Change in receivables"], ["change_inventory", "Change in inventory"],
      ["investing_cash_flow", "Investing cash flow"], ["acquisitions", "Acquisitions"], ["financing_cash_flow", "Financing cash flow"],
      ["dividends_paid", "Dividends paid"], ["buybacks", "Buybacks"], ["debt_issued", "Debt issued"], ["debt_repaid", "Debt repaid"], ["change_in_cash", "Change in cash"]],
    ratios: [["revenue_growth_pct", "Revenue growth %"], ["eps_growth_pct", "EPS growth %"], ["gross_margin_pct", "Gross margin %"], ["operating_margin_pct", "Operating margin %"],
      ["net_margin_pct", "Net margin %"], ["free_cash_flow_margin_pct", "Free cash flow margin %"], ["return_on_equity_pct", "Return on equity %"],
      ["return_on_assets_pct", "Return on assets %"], ["debt_to_equity", "Debt to equity"], ["net_debt", "Net debt"], ["interest_cover", "Interest cover"],
      ["tax_rate_pct", "Tax rate %"], ["research_to_revenue_pct", "R&D to revenue %"], ["stock_compensation_to_revenue_pct", "Stock pay to revenue %"],
      ["capex_to_revenue_pct", "Capex to revenue %"], ["payout_pct", "Payout %"], ["share_count_change_pct", "Share count change %"], ["book_value_per_share", "Book value per share"]]
  };
  function periodLabels(F, ax) {
    return ax === "y" ? (F.years || []).map(function (y) { return "FY" + String(y.fy).slice(2); }) : (F.quarters || []).map(function (q) { return String(q.fy).slice(2) + " Q" + q.q; });
  }
  function rowValues(F, key, ax) {
    if (key === "_fcf") return fcfOf(F, ax);
    if (/_pct$|^debt_to_equity$|^net_debt$|^interest_cover$|^book_value_per_share$|^free_cash_flow$/.test(key) && !(F.items || {})[key]) return metricOf(F, key, ax);
    return lineOf(F, key, ax);
  }
  function fmtLine(key, v) {
    if (!fin(v)) return DASH;
    if (/_pct$/.test(key)) return num(v, 1);
    if (/^eps_|per_share$/.test(key)) return num(v, 2);
    if (/^shares_/.test(key)) return count(v);
    if (/^debt_to_equity$|^interest_cover$/.test(key)) return num(v, 2);
    return shortNum(v);
  }
  function financials(sym, F) {
    var ax = ST.finAx, st = ST.finSt, labels = periodLabels(F, ax), n = labels.length;
    if (!n) return note("No " + (ax === "y" ? "yearly" : "quarterly") + " figures filed for " + esc(sym) + ".");
    var show = ST.finAll ? n : Math.min(n, ax === "y" ? 10 : 12), idx = [];
    for (var i = n - 1; i >= n - show; i--) idx.push(i);
    var lastY = (F.years || [])[F.years.length - 1], lastQ = (F.quarters || [])[F.quarters.length - 1];
    var addTTM = ax === "y" && st !== "balance" && st !== "ratios" && lastY && lastQ && lastQ.end > lastY.end;
    var h = "<div class=dr-bar>" + chips("finSt", [["income", "Income"], ["balance", "Balance sheet"], ["cash", "Cash flow"], ["ratios", "Ratios"]], st) +
      chips("finAx", [["y", "Annual"], ["q", "Quarterly"]], ax) + chips("finView", [["v", "Values"], ["g", "Growth %"]], ST.finView) + "</div>";
    h += "<div class=dr-scroll><table class=dr-ft><tr><th>" + esc(F.currency || "USD") + "</th>" + (addTTM ? "<th title='Trailing twelve months to " + esc(lastQ.end) + "'>TTM</th>" : "") +
      idx.map(function (i) { var p = ax === "y" ? F.years[i] : F.quarters[i]; return "<th title='Period ending " + esc(p.end) + ", filed " + esc(p.filed || "") + "'>" + esc(labels[i]) + "</th>"; }).join("") + "</tr>";
    var rows = 0;
    STATEMENTS[st].forEach(function (r) {
      var vals = rowValues(F, r[0], ax);
      if (!vals || !vals.some(fin)) return;
      rows++;
      var lag = ax === "y" ? 1 : 4, kind = r[0] === "_fcf" ? "flow" : kindOf(F, r[0]);
      var bold = /^(revenue|gross_profit|operating_income|net_income|eps_diluted|assets|liabilities|equity|operating_cash_flow|_fcf)$/.test(r[0]);
      h += "<tr" + (bold ? " class=b" : "") + "><td>" + esc(r[1]) + "</td>";
      if (addTTM) {
        var qv = r[0] === "_fcf" ? fcfOf(F, "q") : lineOf(F, r[0], "q"), tv = qv ? ttmAt(qv, qv.length - 1, kind || "flow") : null;
        h += "<td class=ttm>" + (ST.finView === "g" ? DASH : fmtLine(r[0], tv)) + "</td>";
      }
      idx.forEach(function (i) {
        var v = vals[i];
        if (ST.finView === "g" && st !== "ratios") {
          var p = vals[i - lag], g = fin(v) && fin(p) && p !== 0 ? 100 * (v - p) / Math.abs(p) : null;
          h += "<td class='" + ud(g) + "'>" + (fin(g) ? pc(g, Math.abs(g) >= 100 ? 0 : 1) : DASH) + "</td>";
        } else h += "<td" + (fin(v) && v < 0 ? " class=neg" : "") + ">" + fmtLine(r[0], v) + "</td>";
      });
      h += "</tr>";
    });
    h += "</table></div>";
    if (!rows) h += note("Nothing filed on this statement for " + esc(sym) + ".");
    if (n > show || ST.finAll) h += "<div class=dr-more><button type=button data-dr='finAll=" + (ST.finAll ? "" : "1") + "'>" + (ST.finAll ? "Show the last " + (ax === "y" ? 10 : 12) : "Show all " + n + (ax === "y" ? " years" : " quarters")) + "</button></div>";
    if (F.source === "fmp") return h + note("From Financial Modeling Prep's copy of " + esc(sym) + "'s yearly and quarterly reports, in " + esc(F.currency || "USD") +
      ", because the SEC record here has " + (ST._secYears ? "only " + ST._secYears + " years" : "nothing") + " for it (most companies that file their yearly report abroad report outside US dollars and US accounting tags). " +
      "Shares are the average for each period. Newest report filed " + esc((F.depth || {}).last_filed || "") + ".");
    var sp = (F.splits || []).map(function (s) { return s.ratio + " for 1 (" + s.after + " to " + s.by + ")"; }).join("; ");
    h += note("From " + esc(F.name || sym) + "'s own 10-K and 10-Q filings with the SEC, as they stand after any later restatement. Per-share figures and share counts are on today's shares" +
      (sp ? " (splits: " + esc(sp) + ")" : "") + ". " + (ax === "q" ? "A quarter the company did not file on its own is worked out from the year-to-date figures. " : "") +
      "Newest filing " + esc((F.depth || {}).last_filed || "") + ". <a href='/fundamentals-history.html?ticker=" + encodeURIComponent(F.ticker || sym) + "' target=_blank rel=noopener>Every line, as first filed and restated</a>.");
    return h;
  }

  // ---------------------------------------------------------------- Visuals
  var FUN = { eps: ["Earnings per share", "eps", "P/E"], rps: ["Sales per share", "rps", "P/S"], fps: ["Free cash flow per share", "fps", "P/FCF"], bps: ["Book value per share", "bps", "P/B"], dps: ["Dividends per share", "dps", "Dividend yield"] };
  function spanCut(rows, span) { if (span === "all" || !rows.length) return rows; var yrs = +span, cut = rows[rows.length - 1].t - yrs * 365.25 * 86400; return rows.filter(function (r) { return r.t >= cut; }); }
  function growthTable(H) {
    if (H.length < 14) return "";
    var last = H[H.length - 1], out = "<table class=dr-t><tr><th>Over</th><th>Price</th><th>Earnings/sh</th><th>Sales/sh</th><th>FCF/sh</th><th>P/E then → now</th></tr>", any = false;
    [1, 3, 5, 10, 15].forEach(function (y) {
      var then = null;
      for (var i = H.length - 1; i >= 0; i--) if (H[i].t <= last.t - y * 365.25 * 86400 + 20 * 86400) { then = H[i]; break; }
      if (!then) return;
      any = true;
      var pe0 = fin(then.eps) && then.eps > 0 ? then.px / then.eps : null, pe1 = fin(last.eps) && last.eps > 0 ? last.px / last.eps : null;
      var c = [cagr(then.px, last.px, y), cagr(then.eps, last.eps, y), cagr(then.rps, last.rps, y), cagr(then.fps, last.fps, y)];
      out += "<tr><td>" + y + (y === 1 ? " year" : " years") + "</td>" + c.map(function (v) { return "<td class='" + ud(v) + "'>" + pc(v) + "</td>"; }).join("") +
        "<td>" + num(pe0, 1) + " → " + num(pe1, 1) + "</td></tr>";
    });
    return any ? out + "</table>" + note("Yearly growth rate (compound). When the price grows faster than earnings the P/E rises: investors pay more for each dollar earned. When earnings grow faster, the stock got cheaper.") : "";
  }
  /* Khalid (Dec 14 2026, 15:41 UTC): "when i double click one it should pop up as full screen. On every visual add a price chart to see how price
     behaved. Also add a visual to price so i can delete it or view it as i please." Every chart in Visuals is kept in VIS so a double-click can draw
     it again, full screen and sharp. The price line on each chart and the price chart at the top each have their own switch, saved between visits. */
  var PXC = "#d1d4dc", VIS = [];
  function renderVis(v, size) {
    var z = v.zoom ? { z: v.zoom } : {};
    if (v.kind === "bar") return barChart(v.args[0], v.args[1], Object.assign({}, v.args[2] || {}, size || {}, z));
    return lineChart(v.args[0], Object.assign({}, v.args[1] || {}, size || {}, z));
  }
  function zoomBtn(v) { return v.zoom ? "<button type=button class=dr-zr data-dr-zr=1 title='Show the whole history again'>Reset zoom</button>" : ""; }
  /* One chart card. head may hold markup (already escaped); name is the plain title for the full-screen view. */
  function vcard(head, name, kind, args, klass, zoom) {
    var v = { name: name, kind: kind, args: args, zoom: zoom || null }, g = renderVis(v);
    if (!g) return "";
    var i = VIS.push(v) - 1;
    return "<div class='dr-mini" + (klass ? " " + klass : "") + "' data-dr-vis=" + i + " title='Hover for values, drag across to zoom in, double-click for full screen'>" + (head ? "<div class=dr-mh>" + head + "</div>" : "") + "<div class=dr-vb>" + g + "</div></div>";
  }
  /* Monthly closes between t0 and t1, for the price line on a time chart. */
  function pricePts(d, t0, t1) {
    return monthly(d).filter(function (m) { return m[0] >= t0 - 40 * 86400 && m[0] <= t1 + 40 * 86400; });
  }
  /* Adds the price on the right scale of a time chart, unless the chart already has a right scale or the switch is off. */
  function withPrice(series, opts, d) {
    if (ST.visPx !== "on" || !d || d.length < 2 || series.some(function (s) { return s.axis === "r"; })) return [series, opts];
    var t0 = Infinity, t1 = -Infinity;
    series.forEach(function (s) { (s.pts || []).forEach(function (p) { if (fin(p[0]) && fin(p[1])) { t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); } }); });
    if (!fin(t0)) return [series, opts];
    var pts = pricePts(d, t0, t1);
    if (pts.length < 2) return [series, opts];
    return [series.concat([{ name: "Price", color: PXC, axis: "r", dash: "3 2", w: 1.1, pts: pts }]), Object.assign({}, opts || {}, { fmtR: function (v) { return "$" + shortNum(v); } })];
  }
  function visuals(sym, F, d) {
    var ax = ST.visAx, h = "";
    VIS.length = 0;
    var local = F.currency && F.currency !== "USD";
    var H = local ? [] : perShareHistory(F, d), M = multiples(H), cut = spanCut(H, ST.visSpan), Mc = spanCut(M, ST.visSpan), f = FUN[ST.visFun] || FUN.eps;
    h += "<div class=dr-bar>" + chips("visPx", [["on", "Price on every chart"], ["off", "No price line"]], ST.visPx) +
      (ST.visPxCard === "on" ? "" : "<div class=dr-chips><button type=button data-dr='visPxCard=on'>Show the price chart</button></div>") +
      "<span class=dr-lab>Hover for values · drag across to zoom · double-click for full screen</span></div>";
    // the price on its own, at the top, which he can close and bring back
    var spanD = ST.visSpan === "all" ? d : d.filter(function (b) { return b.time >= d[d.length - 1].time - (+ST.visSpan) * 365.25 * 86400; });
    if (ST.visPxCard === "on" && spanD.length > 2) {
      var ppts = spanD.length > 1600 ? monthly(spanD) : spanD.map(function (b) { return [b.time, b.close]; });
      var p0 = spanD[0].close, p1 = spanD[spanD.length - 1].close;
      h += vcard(esc(sym) + " price <b>$" + num(p1, 2) + "</b> <span class='" + ud(p1 - p0) + "'>" + pc(100 * (p1 / p0 - 1)) + " over the span</span>" +
        "<button type=button class=dr-x data-dr='visPxCard=off' title='Remove the price chart (bring it back with Show the price chart)'>×</button>",
        sym + " price", "line", [[{ name: sym + " price", color: PXC, pts: ppts, dense: spanD.length > 1600 ? spanD.map(function (b) { return [b.time, b.close]; }) : null }], { h: 150, log: true, area: true, fmt: function (v) { return "$" + shortNum(v); } }], "dr-wide dr-pxc");
    }
    h += "<h4>Price against its fundamentals</h4><div class=dr-bar>" + chips("visFun", Object.keys(FUN).map(function (k) { return [k, FUN[k][0].replace(" per share", "")]; }), ST.visFun) +
      chips("visSpan", [["3", "3Y"], ["5", "5Y"], ["10", "10Y"], ["all", "All"]], ST.visSpan) + "</div>";
    if (cut.length > 3) {
      h += vcard("", sym + " price and " + f[0].toLowerCase(), "line", [[{ name: sym + " price", color: AMB, pts: cut.map(function (r) { return [r.t, r.px]; }) },
        { name: f[0] + " (trailing 12 months)", color: "#4ea1ff", axis: "r", pts: cut.map(function (r) { return [r.t, r[f[1]]]; }) }], { h: 170, log: true, fmt: function (v) { return "$" + shortNum(v); }, fmtR: function (v) { return "$" + shortNum(v); } }], "dr-wide");
      h += note("Both on a log scale, so equal heights are equal percent moves. Per-share figures use only the quarters already filed at each month end.");
      h += growthTable(H);
      var key = { eps: "pe", rps: "ps", fps: "pfcf", bps: "pb", dps: "dy" }[ST.visFun];
      var mv = Mc.map(function (r) { return [r.t, r[key]]; }).filter(function (p) { return fin(p[1]); });
      if (mv.length > 6) {
        var med = median(mv.map(function (p) { return p[1]; })), wp = withPrice([{ name: f[2], color: AMB, pts: mv }], { h: 130, refs: [{ v: med, label: "median " + num(med, 1), color: GREY }], fmt: function (v) { return shortNum(v) + (key === "dy" ? "%" : ""); } }, d);
        h += "<h4>" + esc(f[2]) + " over time</h4>" + vcard("", f[2] + " over time", "line", wp, "dr-wide");
      }
    } else h += note(local ? esc(sym) + " reports in " + esc(F.currency) + " while its chart is in US dollars (and one US-listed share can stand for several shares at home), so the price is not lined up against its reports here. Its reports are charted below" + (ST.visPx === "on" ? ", each with the US dollar price on the right" : "") + "."
      : "Not enough filed quarters and daily bars to line price up against the filings.");
    // every multiple, small
    var mm = [["pe", "P/E"], ["ps", "P/S"], ["pb", "P/B"], ["pfcf", "P/FCF"], ["dy", "Dividend yield %"], ["ey", "Earnings yield %"]];
    var small = mm.map(function (k) {
      var pts = Mc.map(function (r) { return [r.t, r[k[0]]]; }).filter(function (p) { return fin(p[1]); });
      if (pts.length < 8) return "";
      var med = median(pts.map(function (p) { return p[1]; })), now = pts[pts.length - 1][1];
      return vcard(esc(k[1]) + " <b>" + num(now, 1) + "</b> <span>median " + num(med, 1) + "</span>", k[1], "line", withPrice([{ name: ST.visPx === "on" ? k[1] : "", color: AMB, pts: pts, noLast: true }], { h: 96, w: 300, refs: [{ v: med, color: GREY }] }, d));
    }).join("");
    if (small) h += "<h4>Valuation history</h4><div class=dr-2>" + small + "</div>";
    // financial lines as bars, each with the price at the end of the period
    var P = ax === "y" ? F.years : F.quarters, labels = periodLabels(F, ax), n = labels.length, from = 0;
    var pxEnd = (P || []).map(function (p) { var t = secOf(p.end); return t > d[d.length - 1].time ? d[d.length - 1].close : pxAtIn(d, t); });
    function bars(title, vals, opt) {
      if (!vals || vals.slice(from).filter(fin).length < 2) return "";
      var o = Object.assign({ w: 300 }, opt);
      if (ST.visPx === "on" && pxEnd.slice(from).filter(fin).length >= 2) o.line = { vals: pxEnd.slice(from), name: "Price" };
      return vcard(esc(title), title, "bar", [labels.slice(from), vals.slice(from), o]);
    }
    function lines(title, list, opt) {
      var times = (ax === "y" ? F.years : F.quarters).map(function (p) { return secOf(p.end); });
      var ser = list.map(function (l, i) { var v = l[1]; return v ? { name: l[0], color: INK[i], pts: v.map(function (x, j) { return [times[j], x]; }).slice(from), noLast: false } : null; }).filter(Boolean);
      return vcard(esc(title), title, "line", withPrice(ser, Object.assign({ h: 120 }, opt || {}), d), "dr-wide");
    }
    h += "<h4>Financials as charts</h4><div class=dr-bar>" + chips("visAx", [["y", "Annual"], ["q", "Quarterly"]], ax) + "</div>";
    var rev = lineOf(F, "revenue", ax), ni = lineOf(F, "net_income", ax), eps = lineOf(F, "eps_diluted", ax), fcf = fcfOf(F, ax), ocf = lineOf(F, "operating_cash_flow", ax),
      dps = lineOf(F, "dividends_per_share", ax), so = lineOf(F, "shares_outstanding", ax), debt = lineOf(F, "total_debt", ax), cash = lineOf(F, "cash", ax), eq = lineOf(F, "equity", ax),
      bb = lineOf(F, "buybacks", ax), dv = lineOf(F, "dividends_paid", ax), rd = lineOf(F, "research", ax), sbc = lineOf(F, "stock_compensation", ax);
    var ret = bb || dv ? (bb || dv).map(function (_, i) { var a = bb && fin(bb[i]) ? Math.abs(bb[i]) : 0, b = dv && fin(dv[i]) ? Math.abs(dv[i]) : 0; return (bb && fin(bb[i])) || (dv && fin(dv[i])) ? a + b : null; }) : null;
    h += "<div class=dr-2>" + bars("Revenue", rev) + bars("Net income", ni) + bars("Earnings per share", eps, { fmt: function (v) { return num(v, 2); } }) + bars("Free cash flow", fcf) +
      bars("Operating cash flow", ocf) + bars("Dividends per share", dps, { fmt: function (v) { return num(v, 2); } }) + bars("Shares outstanding", so, { color: GREY }) +
      bars("Buybacks and dividends paid", ret, { color: "#56b6c2" }) + bars("Shareholders' equity", eq, { color: GREY }) + bars("Research and development", rd, { color: "#c678dd" }) +
      bars("Stock compensation", sbc, { color: "#d19a66" }) + "</div>";
    var mY = function (k) { return ax === "y" ? metricOf(F, k, "y") : metricOf(F, k, "q"); };
    h += lines("Margins %", [["Gross", mY("gross_margin_pct")], ["Operating", mY("operating_margin_pct")], ["Net", mY("net_margin_pct")], ["Free cash flow", mY("free_cash_flow_margin_pct")]], { fmt: function (v) { return shortNum(v) + "%"; } });
    h += lines("Growth % from a year before", [["Revenue", mY("revenue_growth_pct")], ["EPS", mY("eps_growth_pct")]], { fmt: function (v) { return shortNum(v) + "%"; } });
    h += lines("Debt against cash", [["Total debt", debt], ["Cash", cash]], { zero: true });
    if (ax === "y") {
      h += lines("Returns %", [["Return on equity", metricOf(F, "return_on_equity_pct", "y")], ["Return on assets", metricOf(F, "return_on_assets_pct", "y")]], { fmt: function (v) { return shortNum(v) + "%"; } });
      h += lines("Spending against revenue %", [["R&D", metricOf(F, "research_to_revenue_pct", "y")], ["Capex", metricOf(F, "capex_to_revenue_pct", "y")], ["Stock pay", metricOf(F, "stock_compensation_to_revenue_pct", "y")]], { fmt: function (v) { return shortNum(v) + "%"; } });
      h += lines("Debt to equity", [["Debt to equity", metricOf(F, "debt_to_equity", "y")]]);
    }
    return h + note((F.source === "fmp" ? "From Financial Modeling Prep's copy of the company's reports, in " + esc(F.currency || "USD") : "From the company's SEC filings") + " and the chart's daily bars. Every chart covers every year or quarter on record; hover for values, drag across a chart to zoom in." +
      (ST.visPx === "on" ? " The dotted light line on each chart is the share price in US dollars (right scale); on the bar charts it is the close at the end of each period." : ""));
  }
  // The full-screen view: a double-click on a chart card draws the same chart again at the size of the window. Esc, × or a click outside closes it.
  function closeFull() { var o = doc.getElementById("jh-dr-fs"); if (o) o.parentNode.removeChild(o); }
  function openFull(i) {
    var v = VIS[i];
    if (!v) return false;
    closeFull();
    var W = Math.max(600, (root.innerWidth || 1200) - 90), Hh = Math.max(300, (root.innerHeight || 800) - 170);
    var o = doc.createElement("div");
    o.id = "jh-dr-fs";
    o.setAttribute("data-dr-vis", String(i));
    o.innerHTML = "<div class=fs-in><div class=fs-hd><b>" + esc(String(root.jhActive || "").toUpperCase()) + "</b> " + esc(v.name) +
      "<button type=button class=fs-x title='Close (Esc)'>×</button>" + fsRanges(v) + "</div><div class=dr-vb>" + renderVis(v, { w: W, h: Hh }) + "</div>" +
      "<div class=fs-ft>Hover for values · drag across the chart to zoom in · mouse wheel zooms in and out · Esc closes</div></div>";
    o.addEventListener("click", function (e) { if (e.target === o || (e.target.closest && e.target.closest(".fs-x"))) closeFull(); });
    (doc.body || doc.documentElement).appendChild(o);
    return true;
  }

  /* Khalid (Dec 14 2026, 16:38 UTC): "The visuals shojld cover the entire stock history and it should be an interactive chart." Every chart in
     Visuals (and the Technical tab) answers the mouse: hover shows the date and each line's value, dragging across a stretch zooms into it, the
     mouse wheel zooms in and out in the full-screen view, and Reset zoom (or the All chip) shows the whole history again. */
  function fsRanges(v) {
    if (v.kind !== "line") return "";
    var t1 = -Infinity;
    (v.args[0] || []).forEach(function (s) { var p = (s.pts || [])[(s.pts || []).length - 1]; if (p && fin(p[0])) t1 = Math.max(t1, p[0]); });
    if (!fin(t1)) return "";
    return "<span class=fs-rg>" + [["1", "1Y"], ["3", "3Y"], ["5", "5Y"], ["10", "10Y"], ["all", "All"]].map(function (r) {
      return "<button type=button data-dr-fsr='" + r[0] + "' data-t1='" + t1 + "'>" + r[1] + "</button>";
    }).join("") + "</span>" + zoomBtn(v);
  }
  function visOf(el) { var c = el && el.closest ? el.closest("[data-dr-vis]") : null; return c ? { card: c, v: VIS[+c.getAttribute("data-dr-vis")] } : null; }
  function redraw(card, v) {
    var box = card.querySelector(".dr-vb");
    if (!box || !v) return;
    if (card.id === "jh-dr-fs") {
      var W = Math.max(600, (root.innerWidth || 1200) - 90), Hh = Math.max(300, (root.innerHeight || 800) - 190);
      box.innerHTML = renderVis(v, { w: W, h: Hh }) || note("Too few points in this stretch; press All.");
      var hd = card.querySelector(".fs-hd"), old = hd && hd.querySelector(".dr-zr");
      if (old) old.parentNode.removeChild(old);
      if (hd && v.zoom) hd.insertAdjacentHTML("beforeend", zoomBtn(v));
    } else box.innerHTML = zoomBtn(v) + (renderVis(v) || note("Too few points in this stretch."));
  }
  function geomOf(svg) {
    var a = svg.getAttribute("data-dr-lx"), b = svg.getAttribute("data-dr-bx");
    var g = (a || b || "").split(",").map(Number);
    if (g.length < 7) return null;
    return { line: !!a, L: g[0], R: g[1], T: g[2], B: g[3], W: g[4], H: g[5], t0: g[6], t1: g[7], n: g[6] };
  }
  function vbX(svg, clientX, G) { var r = svg.getBoundingClientRect(); return r.width ? (clientX - r.left) / r.width * G.W : 0; }
  function nearest(pts, t) {
    var lo = 0, hi = pts.length - 1;
    if (hi < 0) return null;
    while (hi - lo > 1) { var m = (lo + hi) >> 1; if (pts[m][0] < t) lo = m; else hi = m; }
    return Math.abs(pts[lo][0] - t) <= Math.abs(pts[hi][0] - t) ? pts[lo] : pts[hi];
  }
  function tipEl() {
    var t = doc.getElementById("jh-dr-tip");
    if (!t) { t = doc.createElement("div"); t.id = "jh-dr-tip"; (doc.body || doc.documentElement).appendChild(t); }
    return t;
  }
  function hideTip() {
    var t = doc.getElementById("jh-dr-tip");
    if (t) t.style.display = "none";
    Array.prototype.forEach.call(doc.querySelectorAll(".dr-hv"), function (l) { l.parentNode.removeChild(l); });
  }
  function hoverLine(svg, x, G) {
    var l = svg.querySelector(".dr-hv");
    if (!l) { l = doc.createElementNS("http://www.w3.org/2000/svg", "line"); l.setAttribute("class", "dr-hv"); svg.appendChild(l); }
    l.setAttribute("x1", x); l.setAttribute("x2", x); l.setAttribute("y1", G.T); l.setAttribute("y2", G.H - G.B);
  }
  function ymdOf(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function onHover(e) {
    var svg = e.target && e.target.closest ? e.target.closest("svg.dr-svg") : null, hit = svg && visOf(svg);
    if (!hit || !hit.v) { hideTip(); return; }
    var G = geomOf(svg);
    if (!G) return;
    var x = vbX(svg, e.clientX, G), v = hit.v, rows = [], head = "";
    if (x < G.L || x > G.W - G.R) { hideTip(); return; }
    if (G.line) {
      var t = G.t0 + (x - G.L) / ((G.W - G.L - G.R) || 1) * (G.t1 - G.t0), o = v.args[1] || {};
      head = ymdOf(t);
      (v.args[0] || []).forEach(function (s) {
        var src = (s.dense && v.zoom ? s.dense : s.pts) || [], p = nearest(src.filter(function (q) { return fin(q[1]); }), t);
        if (!p || Math.abs(p[0] - t) > Math.max(40 * 86400, (G.t1 - G.t0) / 40)) return;
        var f = s.axis === "r" ? (o.fmtR || shortNum) : (o.fmt || shortNum);
        rows.push("<span><b style='background:" + s.color + "'></b>" + esc(s.name || v.name) + " <em>" + esc(f(p[1])) + "</em> <small>" + ymdOf(p[0]) + "</small></span>");
      });
      hoverLine(svg, x, G);
    } else {
      var bw = (G.W - G.L - G.R) / G.n, k = Math.floor((x - G.L) / bw), off = v.zoom ? v.zoom[0] : 0, ix = k + off, ob = v.args[2] || {};
      if (k < 0 || k >= G.n) { hideTip(); return; }
      head = String((v.args[0] || [])[ix] || "");
      rows.push("<span><b style='background:" + (ob.color || AMB) + "'></b>" + esc(v.name) + " <em>" + esc((ob.fmt || shortNum)((v.args[1] || [])[ix])) + "</em></span>");
      if (ob.line && fin((ob.line.vals || [])[ix])) rows.push("<span><b style='background:" + PXC + "'></b>Price at period end <em>$" + esc(num(ob.line.vals[ix], 2)) + "</em></span>");
      hoverLine(svg, G.L + (k + 0.5) * bw, G);
    }
    var tip = tipEl();
    tip.innerHTML = "<div>" + esc(head) + "</div>" + rows.join("");
    tip.style.display = "block";
    var tw = tip.offsetWidth || 180, vw = root.innerWidth || 1200;
    tip.style.left = Math.min(vw - tw - 8, e.clientX + 14) + "px";
    tip.style.top = Math.max(4, e.clientY - 10 - (tip.offsetHeight || 40)) + "px";
  }
  var drag = null;
  function onDown(e) {
    if (e.button !== 0) return;
    var svg = e.target && e.target.closest ? e.target.closest("svg.dr-svg") : null, hit = svg && visOf(svg);
    if (!hit || !hit.v || e.detail >= 2) return;
    var G = geomOf(svg);
    if (!G) return;
    drag = { svg: svg, G: G, hit: hit, x0: vbX(svg, e.clientX, G), cx: e.clientX };
    e.preventDefault();
  }
  function onMove(e) {
    if (!drag) return;
    var x = vbX(drag.svg, e.clientX, drag.G), a = Math.min(x, drag.x0), b = Math.max(x, drag.x0), G = drag.G;
    var r = drag.svg.querySelector(".dr-sel");
    if (!r) { r = doc.createElementNS("http://www.w3.org/2000/svg", "rect"); r.setAttribute("class", "dr-sel"); drag.svg.appendChild(r); }
    r.setAttribute("x", Math.max(G.L, a)); r.setAttribute("width", Math.max(0, Math.min(G.W - G.R, b) - Math.max(G.L, a)));
    r.setAttribute("y", G.T); r.setAttribute("height", G.H - G.T - G.B);
  }
  function onUp(e) {
    if (!drag) return;
    var D = drag; drag = null;
    var r = D.svg.querySelector(".dr-sel");
    if (r) r.parentNode.removeChild(r);
    if (Math.abs(e.clientX - D.cx) < 8) return;
    var G = D.G, x1 = vbX(D.svg, e.clientX, G), a = Math.max(G.L, Math.min(x1, D.x0)), b = Math.min(G.W - G.R, Math.max(x1, D.x0)), v = D.hit.v;
    if (G.line) v.zoom = [G.t0 + (a - G.L) / (G.W - G.L - G.R) * (G.t1 - G.t0), G.t0 + (b - G.L) / (G.W - G.L - G.R) * (G.t1 - G.t0)];
    else {
      var bw = (G.W - G.L - G.R) / G.n, off = v.zoom ? v.zoom[0] : 0, i0 = off + Math.max(0, Math.floor((a - G.L) / bw)), i1 = off + Math.min(G.n - 1, Math.floor((b - G.L) / bw));
      if (i1 - i0 < 1) return;
      v.zoom = [i0, i1];
    }
    hideTip();
    redraw(D.hit.card, v);
  }
  function onWheel(e) {
    var fs = doc.getElementById("jh-dr-fs");
    if (!fs || !fs.contains(e.target)) return;
    var svg = e.target.closest ? e.target.closest("svg.dr-svg") : null, v = VIS[+fs.getAttribute("data-dr-vis")];
    if (!svg || !v) return;
    var G = geomOf(svg);
    if (!G) return;
    e.preventDefault();
    var f = e.deltaY > 0 ? 1.25 : 0.8, x = vbX(svg, e.clientX, G), at = (x - G.L) / ((G.W - G.L - G.R) || 1);
    if (G.line) {
      var span = (G.t1 - G.t0) * f, c = G.t0 + at * (G.t1 - G.t0);
      v.zoom = [c - at * span, c + (1 - at) * span];
    } else {
      var n = (v.args[1] || []).length, cur = v.zoom || [0, n - 1], w = Math.max(2, Math.round((cur[1] - cur[0] + 1) * f)), mid = cur[0] + at * (cur[1] - cur[0]);
      var i0 = Math.max(0, Math.round(mid - at * w)), i1 = Math.min(n - 1, i0 + w - 1);
      v.zoom = i0 === 0 && i1 === n - 1 ? null : [i0, i1];
    }
    redraw(fs, v);
  }
  function onVisClick(e) {
    var z = e.target && e.target.closest ? e.target.closest("[data-dr-zr],[data-dr-fsr]") : null, hit = z && visOf(z);
    if (!z || !hit || !hit.v) return false;
    e.preventDefault(); e.stopPropagation();
    var y = z.getAttribute("data-dr-fsr");
    if (y && y !== "all") { var t1 = +z.getAttribute("data-t1"); hit.v.zoom = [t1 - (+y) * 365.25 * 86400, t1 + 86400]; } else hit.v.zoom = null;
    redraw(hit.card, hit.v);
    return true;
  }
  function bindVisMouse() {
    if (root.__jhDrVisMouse) return;
    root.__jhDrVisMouse = true;
    doc.addEventListener("mousemove", function (e) { if (drag) onMove(e); else onHover(e); });
    doc.addEventListener("mousedown", onDown);
    doc.addEventListener("mouseup", onUp);
    doc.addEventListener("wheel", onWheel, { passive: false });
    doc.addEventListener("click", function (e) { onVisClick(e); }, true);
    doc.addEventListener("scroll", hideTip, true);
  }

  // ---------------------------------------------------------------- Key metrics (shown at the top of Overview)
  // Khalid (Dec 14 2026, 14:31 UTC): "overview should the stock important metrics such as number of stocks last week: last lonth. Last quarter, last 5
  // months , last year, the year before that, going back 5 yeats. p/e p/s peg, revenue growth, over 1 year, 5 year etc."
  // R = Financial Modeling Prep's trailing-twelve-months ratios (the same figures as the side bar); when there are none, P/E, P/S and PEG are worked out
  // from the reports and the last close (US dollar reports only).
  var KM_SPANS = [["1 week", 7], ["1 month", 30.4], ["1 quarter", 91.3], ["5 months", 152.2], ["1 year", 365.25], ["The year before (1 to 2 years ago)", 730.5, 365.25],
    ["2 to 3 years ago", 1095.75, 730.5], ["3 to 4 years ago", 1461, 1095.75], ["4 to 5 years ago", 1826.25, 1461], ["5 years in all", 1826.25]];
  function sharesTimeline(F) {
    if (!F) return [];
    var ax = (F.quarters || []).length >= 4 ? "q" : "y", P = ax === "q" ? F.quarters : F.years || [], so = lineOf(F, "shares_outstanding", ax) || lineOf(F, "shares_diluted", ax), out = [];
    if (so) P.forEach(function (p, i) { if (fin(so[i]) && so[i] > 0) out.push([secOf(p.end), so[i], p.end]); });
    return out;
  }
  function growthOver(F, key, years) {
    var y = F && (key === "_fcf" ? fcfOf(F, "y") : lineOf(F, key, "y")), Y = (F && F.years) || [];
    if (!y || !Y.length) return null;
    var L = -1, i;
    for (i = Y.length - 1; i >= 0; i--) if (fin(y[i])) { L = i; break; }
    if (L < 0) return null;
    for (i = L - 1; i >= 0; i--) if (Y[i].fy === Y[L].fy - years) {
      if (!fin(y[i])) return null;
      if (years === 1) return y[i] !== 0 ? 100 * (y[L] - y[i]) / Math.abs(y[i]) : null;
      return cagr(y[i], y[L], years);
    }
    return null;
  }
  // One year, on the latest four quarters against the four before them when the quarters are there; on the last two fiscal years when not.
  function growthTTM(F, key) {
    var Q = (F && F.quarters) || [], q = Q.length >= 8 ? (key === "_fcf" ? fcfOf(F, "q") : lineOf(F, key, "q")) : null, kind = key === "_fcf" ? "flow" : kindOf(F, key);
    if (q) {
      var n = q.length - 1, a = ttmAt(q, n - 4, kind || "flow"), b = ttmAt(q, n, kind || "flow");
      if (fin(a) && fin(b) && a !== 0) return { v: 100 * (b - a) / Math.abs(a), on: "latest 4 quarters against the 4 before" };
    }
    var g = growthOver(F, key, 1);
    return fin(g) ? { v: g, on: "last fiscal year against the one before" } : null;
  }
  function keyMetrics(sym, F, d, R, P, spy, X) {
    if (!d || d.length < 2) return "";
    var last = d[d.length - 1], now = last.time, DAY = 86400, h = profileTop(sym, F, d, R, P, spy) + worthHtml(sym, X, d) + "<h4>Key metrics · " + esc(isoDay(now)) + "</h4>";
    function pxAt(t) { for (var i = d.length - 1; i >= 0; i--) if (d[i].time <= t) return d[i].close; return null; }
    var S = sharesTimeline(F);
    function shAt(t) { var v = null; for (var i = 0; i < S.length; i++) if (S[i][0] <= t) v = S[i][1]; return v; }
    function ch(a, b) { return fin(a) && fin(b) && a > 0 ? 100 * (b / a - 1) : null; }
    // valuation now
    var local = F && F.currency && F.currency !== "USD", pe = R && fin(R.priceToEarningsRatioTTM) ? R.priceToEarningsRatioTTM : null,
      ps = R && fin(R.priceToSalesRatioTTM) ? R.priceToSalesRatioTTM : null, peg = R && fin(R.priceToEarningsGrowthRatioTTM) ? R.priceToEarningsGrowthRatioTTM : null, from = R ? "fmp" : null;
    var med = {};
    if (F && !local && (F.quarters || []).length >= 4) {
      var H = perShareHistory(F, d), M = multiples(H), cut = now - 5 * 365.25 * DAY;
      ["pe", "ps", "pb", "pfcf"].forEach(function (k) { med[k] = median(M.filter(function (r) { return r.t >= cut; }).map(function (r) { return r[k]; })); });
      if (!R && H.length) {
        var lh = H[H.length - 1], epsY = lineOf(F, "eps_diluted", "y"), g3 = epsY && epsY.length >= 4 ? cagr(epsY[epsY.length - 4], epsY[epsY.length - 1], 3) : null;
        pe = fin(lh.eps) && lh.eps > 0 ? last.close / lh.eps : null; ps = fin(lh.rps) && lh.rps > 0 ? last.close / lh.rps : null;
        peg = fin(pe) && fin(g3) && g3 > 0 ? pe / g3 : null; from = "filings";
      }
    }
    var val = [["P/E", pe, "pe", "Price over the last twelve months' earnings per share"], ["P/S", ps, "ps", "Market value over the last twelve months' sales"],
      ["PEG", peg, null, "P/E divided by the yearly earnings growth rate"]];
    if (R) val = val.concat([["P/B", R.priceToBookRatioTTM, "pb", "Price over book value per share"], ["P/FCF", R.priceToFreeCashFlowRatioTTM, "pfcf", "Price over free cash flow per share"],
      ["EV/EBITDA", R.enterpriseValueMultipleTTM, null, "Enterprise value over the last twelve months' EBITDA"],
      ["Dividend yield", fin(R.dividendYieldTTM) ? 100 * R.dividendYieldTTM : null, "%", "Dividends paid over the last twelve months against the price"],
      ["Net margin", fin(R.netProfitMarginTTM) ? 100 * R.netProfitMarginTTM : null, "%", "Net income over sales, last twelve months"]]);
    if (val.some(function (v) { return fin(v[1]); })) {
      h += "<div class=dp-grid>" + val.map(function (v) {
        var m = v[2] && v[2] !== "%" ? med[v[2]] : null, s = fin(v[1]) ? (v[2] === "%" ? num(v[1], 2) + "%" : num(v[1], v[0] === "PEG" ? 2 : 1)) : DASH;
        return tile(v[0], s + (fin(m) ? " <small style='color:" + MUT + "'>5y med " + num(m, 1) + "</small>" : ""), "", v[3] + (fin(m) ? ". Its own 5-year median is " + num(m, 1) + "." : ""));
      }).join("") + "</div>";
    }
    // price and share count over each span
    if (S.length) {
      var shNow = S[S.length - 1][1];
      h += "<table class=dr-t><tr><th>Over</th><th>Price</th><th>Shares outstanding</th><th>Market value</th><th>Shares then</th></tr>";
      KM_SPANS.forEach(function (r) {
        var t0 = now - r[1] * DAY, t1 = r[2] ? now - r[2] * DAY : now;
        if (d[0].time > t0 + 5 * DAY) return;
        var p0 = pxAt(t0), p1 = r[2] ? pxAt(t1) : last.close, s0 = shAt(t0), s1 = r[2] ? shAt(t1) : shNow;
        var pc0 = ch(p0, p1), sc = ch(s0, s1), mc = fin(pc0) && fin(sc) ? 100 * ((1 + pc0 / 100) * (1 + sc / 100) - 1) : null;
        h += "<tr><td>" + esc(r[0]) + "</td><td class='" + ud(pc0) + "'>" + pc(pc0) + "</td><td class='" + ud(fin(sc) ? -sc : null) + "'>" + pc(sc, 2) + "</td><td class='" + ud(mc) + "'>" + pc(mc) +
          "</td><td>" + count(s0) + "</td></tr>";
      });
      h += "</table>";
      h += note("Shares outstanding: " + count(shNow) + " in the report for the period ending " + esc(S[S.length - 1][2]) + ". The count moves only when a new report comes out, so the week and month rows " +
        "show a change only if one came out in that time. Fewer shares (buybacks) shows green, more shares (new stock issued) shows red.");
    }
    // growth
    if (F) {
      var G = [["revenue", "Revenue"], ["eps_diluted", "Earnings per share"], ["net_income", "Net income"], ["_fcf", "Free cash flow"], ["operating_income", "Operating income"]];
      var gt = "<table class=dr-t><tr><th>Growth</th><th>1 year</th><th>3 years, a year</th><th>5 years, a year</th><th>10 years, a year</th></tr>", any = false;
      G.forEach(function (g) {
        var one = growthTTM(F, g[0]), c = [one ? one.v : null, growthOver(F, g[0], 3), growthOver(F, g[0], 5), growthOver(F, g[0], 10)];
        if (!c.some(fin)) return;
        any = true;
        gt += "<tr" + (g[0] === "revenue" ? " class=b" : "") + "><td>" + esc(g[1]) + "</td>" + c.map(function (v, i) { return "<td class='" + ud(v) + "' title='" + (i === 0 && one ? esc(one.on) : "Compound yearly rate") + "'>" + pc(v) + "</td>"; }).join("") + "</tr>";
      });
      if (any) h += gt + "</table>";
      var rg = metricOf(F, "revenue_growth_pct", "y"), Y = F.years || [];
      if (rg) {
        var cells = [];
        for (var i = Y.length - 1; i >= 0 && cells.length < 6; i--) if (fin(rg[i])) cells.push(tile("FY" + String(Y[i].fy).slice(2) + " revenue", pc(rg[i]), ud(rg[i]), "Revenue growth in the year to " + Y[i].end));
        if (cells.length) h += "<div class=dp-grid>" + cells.join("") + "</div>";
      }
    }
    h += note((from === "fmp" ? "P/E, P/S, PEG and the other multiples: Financial Modeling Prep, last twelve months (the same as the side bar). " : from === "filings" ? "P/E, P/S and PEG worked out from the reports and the last close (PEG on 3-year yearly earnings growth). " : "") +
      (F ? "Shares and growth: " + (F.source === "fmp" ? "Financial Modeling Prep's copy of the company's reports" + (local ? ", in " + esc(F.currency) : "") : "the company's SEC filings") + ". " : "") +
      "Price: the chart's daily closes. 5y med = the stock's own 5-year median, where its reports are in US dollars.");
    return h;
  }
  function keyMetricsFor(sym, d, spy) {
    var t = plain(sym);
    if (!t || !d || d.length < 2) return Promise.resolve("");
    var cc = coinCodeOf(t);
    if (cc) return coinWorthData(cc).then(function (X) { return X ? coinWorthHtml(cc, X) : ""; }).catch(function () { return ""; });
    return Promise.all([fundamentalsAny(t), fmpData("ratios-ttm", t), fmpData("profile", t)]).then(function (x) {
      var R = Array.isArray(x[1]) ? x[1][0] || null : x[1], P = Array.isArray(x[2]) ? x[2][0] || null : x[2];
      if (!x[0] && !R && !P) return "";
      return worthData(t, d, P, R).catch(function () { return null; }).then(function (X) { return keyMetrics(t, x[0], d, R, P, spy, X); });
    }).catch(function () { return ""; });
  }
  root.jhKeyMetrics = keyMetricsFor;

  // ---------------------------------------------------------------- what the price pays for (Overview, under the market cap)
  // Khalid (Dec 14 2026, 17:31 UTC): "in overview when i pull a crypto etf company you should analzye its marking cap versus its NAV when its market cap is
  // underpriced in comparison to its crypto asset value it should flash in green and when its marketcap is overpriced in regards to its crypto net asset
  // value it shoild flash red and add all the metrics to stocks, etfs, crypot that would help with their valuation . For ex comparing them to their peers".
  // Crypto treasury companies: market cap over the coins they hold (mNAV), from data/crypto-treasuries.json (CoinGecko's public treasury list) at the
  // chart's latest coin price. Funds: price against the NAV per share (Financial Modeling Prep). Coins: Coin Metrics network figures. Stocks: valuation
  // against the largest companies of the same industry (Financial Modeling Prep, last twelve months). Free sources only; nothing is made up.
  var COIN_FUNDS = { BTC: ["IBIT", "FBTC", "GBTC", "ARKB", "BITB", "BTC", "HODL", "BRRR", "EZBC", "BTCO", "BTCW"],
    ETH: ["ETHA", "FETH", "ETHE", "ETH", "ETHW", "ETHV", "QETH", "CETH", "EZET"] };
  var COIN_NAMES = { BTC: "bitcoin", ETH: "ether", SOL: "solana" };
  var NAV_BAND = 0.25;     // a fund within 0.25% of its NAV is at NAV
  var MNAV_BAND = 0.05;    // a treasury company within 5% of its coins' value is at par
  function coinFundOf(t) { for (var k in COIN_FUNDS) if (COIN_FUNDS[k].indexOf(t) >= 0) return k; return null; }
  function coinCodeOf(sym) { var m = /^([A-Z0-9]{2,10})-USD$/.exec(String(sym || "").toUpperCase()); return m ? m[1] : null; }
  /* Market cap against the coins held. o = {mcap, ev, value} -> {mnav, mnavEv, gap (% the shares trade over (+) or under (-) the coins), state}. */
  function mnavOf(o) {
    if (!o || !fin(o.mcap) || !fin(o.value) || o.value <= 0 || o.mcap <= 0) return null;
    var m = o.mcap / o.value, r = { mnav: m, mnavEv: fin(o.ev) && o.ev > 0 ? o.ev / o.value : null, gap: 100 * (m - 1) };
    r.state = m < 1 - MNAV_BAND ? "cheap" : m > 1 + MNAV_BAND ? "dear" : "par";
    return r;
  }
  /* A fund's price against its NAV per share -> {prem (%), state}. */
  function premOf(price, nav) {
    if (!fin(price) || !fin(nav) || nav <= 0 || price <= 0) return null;
    var p = 100 * (price / nav - 1);
    return { prem: p, state: p < -NAV_BAND ? "cheap" : p > NAV_BAND ? "dear" : "par" };
  }
  function lastOf(s) { if (!s) return null; for (var i = s.length - 1; i >= 0; i--) if (fin(s[i][1])) return s[i]; return null; }
  function sumLast(s, n) { if (!s) return null; var t = 0, k = 0; for (var i = s.length - 1; i >= 0 && k < n; i--, k++) if (fin(s[i][1])) t += s[i][1]; return k >= n * 0.9 ? t : null; }
  /* Network figures for one coin from a Coin Metrics bank file {m: {metric: [[day, value]]}}. */
  function coinRead(cm, code) {
    var m = (cm && cm.m) || {}, o = { code: code };
    var px = m.PriceUSD || [], L = lastOf(px);
    if (!L) return null;
    o.day = L[0]; o.price = L[1];
    var mc = lastOf(m.CapMrktCurUSD), mv = lastOf(m.CapMVRVCur), sp = lastOf(m.SplyCur);
    o.mcap = mc ? mc[1] : null; o.mvrv = mv ? mv[1] : null; o.realized = fin(o.mcap) && fin(o.mvrv) && o.mvrv > 0 ? o.mcap / o.mvrv : null;
    o.realizedPx = fin(o.price) && fin(o.mvrv) && o.mvrv > 0 ? o.price / o.mvrv : null;
    o.mvrvRank = m.CapMVRVCur ? rankPct(m.CapMVRVCur.map(function (r) { return r[1]; }), o.mvrv) : null;
    var p200 = px.slice(-200).map(function (r) { return r[1]; }).filter(fin);
    o.mayer = p200.length >= 190 ? o.price / (p200.reduce(function (a, b) { return a + b; }, 0) / p200.length) : null;
    var iu = m.IssTotUSD || [], i1 = lastOf(iu), iy = sumLast(iu, 365);
    o.puell = i1 && fin(iy) && iy > 0 ? i1[1] / (iy / 365) : null;
    var inN = sumLast(m.IssTotNtv, 365);
    o.supply = sp ? sp[1] : null;
    o.issuance = fin(inN) && fin(o.supply) && o.supply > 0 ? 100 * inN / o.supply : null;
    var ex = lastOf(m.SplyExNtv);
    o.onExchanges = ex && fin(o.supply) && o.supply > 0 ? 100 * ex[1] / o.supply : null;
    var f10 = lastOf(m.SplyExpFut10yr);
    o.supply10 = f10 && fin(o.supply) && o.supply > 0 ? 100 * (f10[1] / o.supply - 1) : null;
    var roi = lastOf(m.ROI1yr); o.roi1 = roi ? roi[1] : null;
    var hi = 0; px.forEach(function (r) { if (fin(r[1]) && r[1] > hi) hi = r[1]; });
    o.fromHigh = hi > 0 ? 100 * (o.price / hi - 1) : null;
    var aa = m.AdrActCnt || [], a1 = sumLast(aa, 30), a0 = aa.length > 400 ? sumLast(aa.slice(0, aa.length - 365), 30) : null;
    o.active = fin(a1) ? a1 / 30 : null; o.activeYoY = fin(a1) && fin(a0) && a0 > 0 ? 100 * (a1 / a0 - 1) : null;
    var vol = sumLast(m.volume_reported_spot_usd_1d, 30);
    o.turnover = fin(vol) && fin(o.mcap) && o.mcap > 0 ? 100 * (vol / 30) / o.mcap : null;
    return o;
  }
  function mvrvState(v) { return !fin(v) ? "" : v < 1 ? "cheap" : v > 3.5 ? "dear" : ""; }
  function flashCard(state, label, big, line, title) {
    return "<div class='dr-nav dr-nav-" + (state || "par") + "' title='" + esc(title || "") + "'><span>" + esc(label) + "</span><b>" + big + "</b><i>" + esc(line) + "</i></div>";
  }
  function liveClose(sym) {
    if (!root.jhKlines) return Promise.resolve(null);
    return Promise.resolve(root.jhKlines(sym, "1d")).then(function (b) {
      var best = null; (b || []).forEach(function (x) { if (x && fin(x.time) && fin(x.close) && x.close > 0 && (!best || x.time > best.time)) best = x; });
      return best ? { px: best.close, t: best.time } : null;
    }, function () { return null; });
  }

  // treasury company: market cap against the coins held
  function treasuryHtml(t, X) {
    var T = X.treas, e = T && T.companies && T.companies[t];
    if (!e) return "";
    var value = 0, parts = [], live = true;
    Object.keys(e.holdings).forEach(function (c) {
      var lp = X.coinPx[c], px = lp ? lp.px : T.coins[c] && T.coins[c].price_usd;
      if (!lp) live = false;
      if (fin(px)) { value += e.holdings[c] * px; parts.push(count(e.holdings[c]) + " " + c); }
    });
    var mcap = X.mcap, M = mnavOf({ mcap: mcap, ev: X.KM && X.KM.enterpriseValueTTM, value: value });
    var share = fin(mcap) && mcap > 0 ? 100 * value / mcap : null;
    if (!M) return "";
    var h = "<h4>Market cap against the crypto it holds</h4>";
    if (share < 20) {   // a company whose coins are a small part of what it is worth: a line, not a verdict
      return h + "<p class=dr-say>" + esc(e.name + " holds " + parts.join(" and ") + " worth " + money(value) + ", " + num(share, 1) + "% of its market cap. That is too small a part to value it by its coins.") + "</p>";
    }
    var word = M.state === "cheap" ? "below" : M.state === "dear" ? "above" : "close to";
    var line = "The shares are worth " + num(M.mnav, 2) + " times the " + parts.join(" and ") + " it holds: " + (M.state === "par" ? "about the same" : pc(Math.abs(M.gap), 1, false) + " " + word) + " the coins' value.";
    h += "<div class=dr-navrow>" + flashCard(M.state, "mNAV · market cap over its crypto", num(M.mnav, 2) + "×", line,
      "Below 1 (green): the market values the whole company at less than the crypto it owns. Above 1 (red): you pay more for the shares than the coins are worth.") +
      "<div class=dp-grid>" + tile("Crypto held", esc(parts.join(" + ")), "", e.name) + tile("Worth now", money(value), "", live ? "Coins held times the chart's latest coin price" : "Coins held times CoinGecko's price on " + (T.as_of || "").slice(0, 10)) +
      tile("Market cap", money(mcap), "", X.mFrom || "") + tile("mNAV with debt", fin(M.mnavEv) ? num(M.mnavEv, 2) + "×" : DASH, "", "Enterprise value (market cap plus debt, less cash) over the coins' value, so borrowing to buy coins is counted") +
      tile("Cost of the coins", money(e.cost_usd), "", "What the company paid, as reported") + tile("Gain on the coins", fin(e.cost_usd) ? pc(100 * (value / e.cost_usd - 1)) : DASH, fin(e.cost_usd) ? ud(value - e.cost_usd) : "", "Value now against cost") +
      tile("Coins per 1,000 shares", fin(X.shares) && X.shares > 0 && Object.keys(e.holdings).length === 1 ? num(1000 * e.holdings[Object.keys(e.holdings)[0]] / X.shares, 3) : DASH, "", "Coins held divided by shares outstanding (market cap over price)") +
      tile("Share of all coins", Object.keys(e.supply_pct || {}).map(function (c) { return num(e.supply_pct[c], 3) + "%"; }).join(" · ") || DASH, "", "Its coins as a share of the coin's whole supply") + "</div></div>";
    // the other treasury companies
    // a market cap under a tenth of the coins is almost always a wrong share count at the data vendor, so those rows are left out
    var odd = (X.treasPeers || []).filter(function (p) { return p.M && p.t !== t && p.M.mnav < 0.1; });
    var P = (X.treasPeers || []).filter(function (p) { return p.M && (p.t === t || p.M.mnav >= 0.1); });
    if (P.length) {
      h += "<h4>Against the other crypto treasury companies</h4><div class=dr-scroll><table class=dr-t><tr><th>Company</th><th>Crypto held</th><th>Worth</th><th>Market cap</th><th>mNAV</th><th></th></tr>";
      P.forEach(function (p) {
        var k = p.M.state === "cheap" ? "jup" : p.M.state === "dear" ? "jdn" : "";
        h += "<tr" + (p.t === t ? " class=dr-me" : "") + "><td>" + (p.t === t ? esc(p.t) : symLink(p.t)) + " <small>" + esc(String(p.name || "").slice(0, 22)) + "</small></td><td>" + esc(p.held) + "</td><td>" + money(p.value) + "</td><td>" + money(p.mcap) +
          "</td><td class=" + k + "><b>" + num(p.M.mnav, 2) + "×</b></td><td class=" + k + ">" + (p.M.state === "cheap" ? "Below its coins" : p.M.state === "dear" ? "Above its coins" : "At its coins") + "</td></tr>";
      });
      var mm = median(P.map(function (p) { return p.M.mnav; }));
      h += "</table></div>" + (fin(mm) ? "<p class=dr-say>" + esc("The middle of these " + P.length + " companies trades at " + num(mm, 2) + "× its coins; " + t + " is at " + num(M.mnav, 2) + "×, " + (M.mnav < mm ? "cheaper" : "dearer") + " than the group.") + "</p>" : "");
    }
    var hist = X.treasHist && X.treasHist.rows, ch = "";
    if (hist && hist.length > 1) {
      var first = null; hist.forEach(function (r) { if (!first && r.h && r.h[t]) first = r; });
      if (first && first !== hist[hist.length - 1]) Object.keys(e.holdings).forEach(function (c) { var a = (first.h[t] || {})[c]; if (fin(a) && a !== e.holdings[c]) ch += " " + (e.holdings[c] > a ? "Added " : "Sold ") + count(Math.abs(e.holdings[c] - a)) + " " + c + " since " + first.d + "."; });
    }
    return h + note("Coins held: " + esc(T.source) + " (" + esc((T.as_of || "").slice(0, 10)) + "), as the companies report them." + esc(ch) +
      (odd.length ? esc(" Left out because the market cap looked wrong (under a tenth of its coins): " + odd.map(function (p) { return p.t; }).join(", ") + ".") : "") + " Coin prices: the chart's latest daily close. Market caps: Financial Modeling Prep. Green blinks when the shares trade under the coins' value, red when over (more than 5% either way).");
  }

  // fund: price against NAV per share
  function fundHtml(t, X, d) {
    var E = X.etf;
    if (!E || !fin(E.nav)) return "";
    var day = E.updatedAt ? String(E.updatedAt).slice(0, 10) : null, cut = day ? secOf(day) : null, ref = null;
    for (var i = d.length - 1; i >= 0; i--) if (!cut || d[i].time < cut) { ref = d[i]; break; }
    var px = ref ? ref.close : d[d.length - 1].close, P = premOf(px, E.nav), coin = coinFundOf(t);
    if (!P) return "";
    var h = "<h4>Price against the fund's net asset value</h4>";
    var line = (P.state === "par" ? "At its NAV" : pc(Math.abs(P.prem), 2, false) + (P.state === "cheap" ? " below" : " above") + " its NAV") + ": price " + num(px, 2) + " on " + (ref ? isoDay(ref.time) : "") + ", NAV " + num(E.nav, 2) + ".";
    h += "<div class=dr-navrow>" + flashCard(P.state, "Premium or discount to NAV", pc(P.prem, 2), line,
      "NAV = what the fund's holdings are worth per share. Green blinks when the price is under the NAV (a discount), red when over it (a premium), beyond 0.25% either way.") +
      "<div class=dp-grid>" + tile("NAV per share", num(E.nav, 2), "", "Financial Modeling Prep, read " + (E.updatedAt || "")) + tile("Expense ratio", fin(E.expenseRatio) ? num(E.expenseRatio, 2) + "%" : DASH, "", "Yearly fee taken from the fund") +
      tile("Assets", money(E.assetsUnderManagement)) + tile("Holdings", fin(E.holdingsCount) ? count(E.holdingsCount) : DASH) +
      tile("Average volume", fin(E.avgVolume) ? count(E.avgVolume) : DASH) + tile("Started", esc(E.inceptionDate || DASH)) + tile("Issuer", esc(E.etfCompany || E.issuer || DASH)) +
      tile("Fee per $10K", fin(E.expenseRatio) ? money(E.expenseRatio * 100) : DASH, "", "What the expense ratio costs a year on $10,000") + "</div></div>";
    var F = (X.fundPeers || []).filter(function (p) { return p.P; }).map(function (p) {
      // its own row uses the same day as the card above, so the two agree
      return p.t === t ? { t: p.t, aum: p.aum, fee: p.fee, px: px, nav: E.nav, P: P } : p;
    });
    if (F.length > 1) {
      h += "<h4>Other " + esc(COIN_NAMES[coin] || "") + " funds side by side</h4><div class=dr-scroll><table class=dr-t><tr><th>Fund</th><th>Assets</th><th>Fee</th><th>Price</th><th>NAV</th><th>Premium</th></tr>";
      F.forEach(function (p) {
        var k = p.P.state === "cheap" ? "jup" : p.P.state === "dear" ? "jdn" : "";
        h += "<tr" + (p.t === t ? " class=dr-me" : "") + "><td>" + (p.t === t ? esc(p.t) : symLink(p.t)) + "</td><td>" + money(p.aum) + "</td><td>" + (fin(p.fee) ? num(p.fee, 2) + "%" : DASH) + "</td><td>" + num(p.px, 2) + "</td><td>" + num(p.nav, 2) +
          "</td><td class=" + k + "><b>" + pc(p.P.prem, 2) + "</b></td></tr>";
      });
      var lo = F.slice().sort(function (a, b) { return (fin(a.fee) ? a.fee : 9) - (fin(b.fee) ? b.fee : 9); })[0];
      h += "</table></div><p class=dr-say>" + esc("Largest first. The lowest fee is " + lo.t + " at " + num(lo.fee, 2) + "% a year." + (fin(E.expenseRatio) && lo.t !== t ? " " + t + " costs " + num(E.expenseRatio - lo.fee, 2) + " points more a year." : "")) + "</p>";
    }
    return h + note("NAV, fees and assets: Financial Modeling Prep (fund data read " + esc(E.updatedAt || "") + "). The price is the close of the last session before that reading, so both are for the same day. Peers use their last close against their own NAV.");
  }

  // stock: valuation against the largest companies of its industry
  var PEER_COLS = [["pe", "P/E", 1, -1], ["ps", "P/S", 1, -1], ["pb", "P/B", 1, -1], ["eve", "EV/EBITDA", 1, -1], ["evs", "EV/Sales", 1, -1], ["pfcf", "P/FCF", 1, -1],
    ["fy", "FCF yield", 2, 1, "%"], ["ey", "Earnings yield", 2, 1, "%"], ["roe", "ROE", 1, 1, "%"], ["roic", "ROIC", 1, 1, "%"], ["nm", "Net margin", 1, 1, "%"], ["dy", "Dividend yield", 2, 1, "%"]];
  function valRow(R, K) {
    R = R || {}; K = K || {};
    function p(v) { return fin(v) ? 100 * v : null; }
    function pos(v) { return fin(v) && v > 0 ? v : null; }
    return { pe: pos(R.priceToEarningsRatioTTM), ps: pos(R.priceToSalesRatioTTM), pb: pos(R.priceToBookRatioTTM), eve: pos(K.evToEBITDATTM), evs: pos(K.evToSalesTTM),
      pfcf: pos(R.priceToFreeCashFlowRatioTTM), fy: p(K.freeCashFlowYieldTTM), ey: p(K.earningsYieldTTM), roe: p(K.returnOnEquityTTM), roic: p(K.returnOnInvestedCapitalTTM),
      nm: p(R.netProfitMarginTTM), dy: p(R.dividendYieldTTM), mcap: K.marketCap };
  }
  /* How many measures say cheaper / better than the peers' median. me, med: rows from valRow. -> {cheap, priced, better, rated} */
  function peerVerdict(me, med) {
    var o = { cheap: 0, priced: 0, better: 0, rated: 0 };
    PEER_COLS.forEach(function (c) {
      if (!fin(me[c[0]]) || !fin(med[c[0]])) return;
      if (c[3] < 0) { o.priced++; if (me[c[0]] < med[c[0]]) o.cheap++; }
      else if (["fy", "ey", "dy"].indexOf(c[0]) >= 0) { o.priced++; if (me[c[0]] > med[c[0]]) o.cheap++; }
      else { o.rated++; if (me[c[0]] > med[c[0]]) o.better++; }
    });
    return o;
  }
  function stockWorthHtml(t, X) {
    var K = X.KM, R = X.R, me = valRow(R, K), h = "";
    if (!K && !R) return "";
    var gr = K && fin(K.grahamNumberTTM) && K.grahamNumberTTM > 0 ? K.grahamNumberTTM : null, px = X.price;
    h += "<h4>Valuation now</h4><div class=dp-grid>" + tile("Enterprise value", money(K && K.enterpriseValueTTM), "", "Market cap plus debt, less cash") +
      tile("EV/EBITDA", num(me.eve, 1)) + tile("EV/Sales", num(me.evs, 1)) + tile("EV/FCF", num(K && K.evToFreeCashFlowTTM > 0 ? K.evToFreeCashFlowTTM : null, 1)) +
      tile("FCF yield", pc(me.fy, 2, false), ud(me.fy), "Free cash flow over market cap, last twelve months") + tile("Earnings yield", pc(me.ey, 2, false), ud(me.ey), "Earnings over market cap (1 / P/E)") +
      tile("ROE", pc(me.roe, 1, false), ud(me.roe), "Net income over shareholders' equity") + tile("ROIC", pc(me.roic, 1, false), ud(me.roic), "Return on the money invested in the business") +
      tile("Graham number", gr ? num(gr, 2) : DASH, "", "Square root of 22.5 x earnings per share x book value per share: Benjamin Graham's top price for a defensive investor") +
      tile("Price over Graham", gr && fin(px) ? num(px / gr, 2) + "×" : DASH, gr && fin(px) ? (px / gr <= 1 ? "jup" : px / gr >= 3 ? "jdn" : "") : "", "Below 1 the price is under the Graham number") +
      tile("Net debt / EBITDA", num(K && K.netDebtToEBITDATTM, 2), "", "Years of EBITDA to pay off debt less cash; below 0 means more cash than debt") + tile("Current ratio", num(K && K.currentRatioTTM, 2), "", "Short-term assets over short-term debts") + "</div>";
    var P = (X.peers || []).filter(function (p) { return p.v && (fin(p.v.pe) || fin(p.v.ps) || fin(p.v.eve)); });
    if (P.length) {
      var med = {};
      PEER_COLS.forEach(function (c) { med[c[0]] = median(P.map(function (p) { return p.v[c[0]]; })); });
      h += "<h4>Valuation against its industry's largest companies" + (X.C && X.C.industry ? " · " + esc(X.C.industry) : "") + "</h4><div class=dr-scroll><table class=dr-t><tr><th></th><th>Market cap</th>" +
        PEER_COLS.map(function (c) { return "<th>" + esc(c[1]) + "</th>"; }).join("") + "</tr>";
      function cell(c, v, m) {
        var k = "";
        if (fin(v) && fin(m) && v !== m) { var good = c[3] < 0 ? v < m : v > m; k = good ? "jup" : "jdn"; }
        return "<td class='" + k + "'>" + (c[4] ? pc(v, c[2], false) : num(v, c[2])) + "</td>";
      }
      h += "<tr class=dr-me><td>" + esc(t) + (X.L && X.L[t] ? " <span class=dr-tag>leader</span>" : "") + "</td><td>" + money(X.mcap) + "</td>" + PEER_COLS.map(function (c) { return cell(c, me[c[0]], med[c[0]]); }).join("") + "</tr>";
      P.forEach(function (p) {
        h += "<tr><td>" + symLink(p.t) + (X.L && X.L[p.t] ? " <span class=dr-tag>leader</span>" : "") + "</td><td>" + money(p.mcap) + "</td>" + PEER_COLS.map(function (c) { return "<td>" + (c[4] ? pc(p.v[c[0]], c[2], false) : num(p.v[c[0]], c[2])) + "</td>"; }).join("") + "</tr>";
      });
      h += "<tr class=b><td>Peer median</td><td>" + money(median(P.map(function (p) { return p.mcap; }))) + "</td>" + PEER_COLS.map(function (c) { return "<td>" + (c[4] ? pc(med[c[0]], c[2], false) : num(med[c[0]], c[2])) + "</td>"; }).join("") + "</tr>";
      var ia = (X.C && X.C.industry_avg) || {}, sp = (X.C && X.C.sp500 && X.C.sp500.agg) || {};
      if (fin(ia.pe) || fin(ia.ps)) h += "<tr class=b><td>Whole industry</td><td>" + money(ia.cap) + "</td>" + PEER_COLS.map(function (c) { var v = { pe: ia.pe, ps: ia.ps, pfcf: ia.pfcf, nm: ia.net }[c[0]]; return "<td>" + (c[4] ? pc(v, c[2], false) : num(v, c[2])) + "</td>"; }).join("") + "</tr>";
      if (fin(sp.pe) || fin(sp.ps)) h += "<tr class=b><td>S&amp;P 500</td><td>" + DASH + "</td>" + PEER_COLS.map(function (c) { var v = { pe: sp.pe, ps: sp.ps, nm: sp.net }[c[0]]; return "<td>" + (c[4] ? pc(v, c[2], false) : num(v, c[2])) + "</td>"; }).join("") + "</tr>";
      h += "</table></div>";
      var V = peerVerdict(me, med), say = [];
      if (V.priced) say.push(t + " is cheaper than its peers' median on " + V.cheap + " of " + V.priced + " price measures" + (V.cheap * 2 > V.priced ? ", so it looks cheap against them" : V.cheap * 2 < V.priced ? ", so it looks dear against them" : "") + ".");
      if (V.rated) say.push("Its returns and margins beat the median on " + V.better + " of " + V.rated + (V.better * 2 > V.rated ? ", which can justify paying more." : "."));
      if (say.length) h += "<p class=dr-say>" + esc(say.join(" ")) + "</p>";
    }
    return h + note("Financial Modeling Prep, last twelve months. Peers: the largest companies of the same industry from the stock comparison engine" + (X.C ? " (" + esc(X.C.as_of || "") + ")" : "") +
      ". Green in " + esc(t) + "'s row: cheaper or better than the peers' median on that measure; red: dearer or weaker. Whole industry and S&P 500: total value over total earnings or sales of the group.");
  }

  // coin: network valuation against bitcoin and ether
  function coinWorthHtml(code, X) {
    var me = X.coins && X.coins[code];
    if (!me) return "";
    var st = mvrvState(me.mvrv), h = "<h4>Valuation · " + esc(code) + " network figures to " + esc(me.day) + "</h4>";
    var line = fin(me.mvrv) ? "Market cap is " + num(me.mvrv, 2) + " times what holders paid on average (realized cap)" + (fin(me.mvrvRank) ? ", higher than on " + Math.round(me.mvrvRank) + "% of past days" : "") + "." : "";
    h += "<div class=dr-navrow>" + flashCard(st, "MVRV · market cap over realized cap", num(me.mvrv, 2) + "×", line,
      "Realized cap values every coin at the price it last moved. Below 1 (green blink): the average holder is at a loss, which in the past marked cheap zones. Above 3.5 (red blink): the average holder sits on big gains, which in the past marked tops.") +
      "<div class=dp-grid>" + tile("Market cap", money(me.mcap)) + tile("Realized cap", money(me.realized), "", "Every coin at the price it last moved on chain") +
      tile("Realized price", fin(me.realizedPx) ? num(me.realizedPx, me.realizedPx < 10 ? 4 : 0) : DASH, "", "Average price holders paid; price below it means most holders are at a loss") +
      tile("Mayer multiple", num(me.mayer, 2), me.mayer < 0.8 ? "jup" : me.mayer > 2.4 ? "jdn" : "", "Price over its 200-day average. Below 0.8 has been cheap, above 2.4 hot") +
      tile("Puell multiple", num(me.puell, 2), me.puell < 0.5 ? "jup" : me.puell > 4 ? "jdn" : "", "New coins' dollar value today over its 365-day average; low means miners earn little, which has marked bottoms") +
      tile("New coins a year", pc(me.issuance, 2, false), "", "Coins created in the last 365 days as a share of supply (inflation)") +
      tile("More coins in 10 years", pc(me.supply10, 1, false), "", "Expected supply 10 years from now over today's supply") + tile("On exchanges", pc(me.onExchanges, 1, false), "", "Share of all coins held on exchanges") +
      tile("Return, 1 year", pc(me.roi1), ud(me.roi1)) + tile("From the all-time high", pc(me.fromHigh), ud(me.fromHigh)) +
      tile("Active addresses", fin(me.active) ? count(me.active) : DASH, "", "Daily average over the last 30 days") + tile("Active, year change", pc(me.activeYoY), ud(me.activeYoY)) + "</div></div>";
    var keys = Object.keys(X.coins).filter(function (k) { return X.coins[k]; });
    if (keys.length > 1) {
      keys.sort(function (a, b) { return (X.coins[b].mcap || 0) - (X.coins[a].mcap || 0); });
      h += "<h4>Against the largest coins</h4><div class=dr-scroll><table class=dr-t><tr><th>Coin</th><th>Market cap</th><th>MVRV</th><th>MVRV rank</th><th>Mayer</th><th>New coins a year</th><th>On exchanges</th><th>Daily trading / cap</th><th>1Y</th><th>From high</th></tr>";
      keys.forEach(function (k) {
        var c = X.coins[k], s = mvrvState(c.mvrv);
        h += "<tr" + (k === code ? " class=dr-me" : "") + "><td>" + (k === code ? esc(k) : symLink(k + "-USD", k)) + "</td><td>" + money(c.mcap) + "</td><td class='" + (s === "cheap" ? "jup" : s === "dear" ? "jdn" : "") + "'><b>" + num(c.mvrv, 2) + "</b></td><td>" +
          (fin(c.mvrvRank) ? rankBar(c.mvrvRank) + " <small>" + Math.round(c.mvrvRank) + "%</small>" : DASH) + "</td><td>" + num(c.mayer, 2) + "</td><td>" + pc(c.issuance, 2, false) + "</td><td>" + pc(c.onExchanges, 1, false) +
          "</td><td>" + pc(c.turnover, 2, false) + "</td><td class='" + ud(c.roi1) + "'>" + pc(c.roi1) + "</td><td class='" + ud(c.fromHigh) + "'>" + pc(c.fromHigh) + "</td></tr>";
      });
      h += "</table></div>";
    }
    return h + note("Coin Metrics community network data (CC BY-NC 4.0, coinmetrics.io), daily. MVRV rank = where today's MVRV sits among every day on record. Not a forecast.");
  }

  function worthHtml(t, X, d) {
    if (!X) return "";
    if (X.kind === "coin") return coinWorthHtml(X.code, X);
    var h = "";
    if (X.etf) h += fundHtml(t, X, d);
    if (X.treas) h += treasuryHtml(t, X);
    if (!X.etf) h += stockWorthHtml(t, X);
    return h;
  }
  /* Everything worthHtml needs, read in parallel. P = FMP profile, R = FMP ratios-ttm. */
  function worthData(t, d, P, R) {
    var X = { kind: "stock", R: R, price: d[d.length - 1].close, coinPx: {} };
    X.mcap = P && fin(P.marketCap) && P.marketCap > 0 ? P.marketCap : null; X.mFrom = "Financial Modeling Prep";
    X.shares = fin(X.mcap) && X.price > 0 ? X.mcap / X.price : null;
    var isEtf = !!(P && (P.isEtf || P.isFund)) || !!coinFundOf(t);
    var jobs = [getJSON("data/crypto-treasuries.json").then(function (T) { X.treas = T; })];
    if (isEtf) {
      jobs.push(fmpData("etf/info", t).then(function (e) { X.etf = Array.isArray(e) ? e[0] || null : e; }));
      var cf = coinFundOf(t);
      if (cf) jobs.push(Promise.all(COIN_FUNDS[cf].map(function (f) {
        return Promise.all([fmpData("etf/info", f), fmpData("profile", f)]).then(function (z) {
          var e = Array.isArray(z[0]) ? z[0][0] : z[0], p = Array.isArray(z[1]) ? z[1][0] : z[1];
          if (!e || !p) return null;
          return { t: f, nav: e.nav, fee: e.expenseRatio, aum: e.assetsUnderManagement, px: p.price, P: premOf(p.price, e.nav) };
        });
      })).then(function (L) { X.fundPeers = L.filter(Boolean).sort(function (a, b) { return (b.aum || 0) - (a.aum || 0); }); }));
    } else {
      jobs.push(fmpData("key-metrics-ttm", t).then(function (k) { X.KM = Array.isArray(k) ? k[0] || null : k; }));
      jobs.push(Promise.all([compare(t), leaders()]).then(function (z) {
        X.C = z[0]; X.L = z[1] || {};
        var list = ((X.C && X.C.peers) || []).filter(function (p) { return p.t && p.t !== t && plain(p.t); });
        list.sort(function (a, b) { return (X.L[b.t] ? 1 : 0) - (X.L[a.t] ? 1 : 0) || (b.mcap || 0) - (a.mcap || 0); });
        return Promise.all(list.slice(0, 6).map(function (p) {
          // market cap from the stock comparison engine first: it is in US dollars, while FMP key metrics report it in the company's own currency (Sony in yen)
          return Promise.all([fmpData("ratios-ttm", p.t), fmpData("key-metrics-ttm", p.t)]).then(function (z2) {
            var r = Array.isArray(z2[0]) ? z2[0][0] : z2[0], k = Array.isArray(z2[1]) ? z2[1][0] : z2[1];
            return r || k ? { t: p.t, mcap: p.mcap || (k && k.marketCap), v: valRow(r, k) } : null;
          });
        })).then(function (L) { X.peers = L.filter(Boolean); });
      }));
    }
    return Promise.all(jobs).then(function () {
      var e = X.treas && X.treas.companies && X.treas.companies[t];
      if (!e) { X.treas = null; return X; }
      var codes = {};
      // the treasury peers: the largest US-listed holders of the same coin
      var peers = (X.treas.order || []).filter(function (k) { return /^[A-Z]{1,5}$/.test(k); }).filter(function (k) {
        var c = X.treas.companies[k]; return Object.keys(c.holdings).some(function (x) { return e.holdings[x]; });
      }).slice(0, 10);
      if (peers.indexOf(t) < 0) peers.push(t);
      peers.forEach(function (k) { Object.keys(X.treas.companies[k].holdings).forEach(function (c) { codes[c] = 1; }); });
      return Promise.all(Object.keys(codes).map(function (c) { return liveClose(c + "-USD").then(function (v) { if (v) X.coinPx[c] = v; }); })).then(function () {
        return Promise.all([getJSON("data/crypto-treasuries/history.json").then(function (H) { X.treasHist = H; })].concat(peers.map(function (k) {
          return (k === t ? Promise.resolve([P]) : fmpData("profile", k)).then(function (pp) {
            var p = Array.isArray(pp) ? pp[0] : pp, c = X.treas.companies[k], value = 0, held = [];
            Object.keys(c.holdings).forEach(function (x) { var px = X.coinPx[x] ? X.coinPx[x].px : X.treas.coins[x] && X.treas.coins[x].price_usd; if (fin(px)) { value += c.holdings[x] * px; held.push(count(c.holdings[x]) + " " + x); } });
            var mc = k === t ? X.mcap : p && p.marketCap;
            return { t: k, name: c.name, held: held.join(" + "), value: value, mcap: mc, M: mnavOf({ mcap: mc, value: value }), share: fin(mc) && mc > 0 ? value / mc : 0 };
          });
        }))).then(function (L) {
          X.treasPeers = L.slice(1).filter(function (p) { return p && p.share >= 0.2; }).sort(function (a, b) { return b.value - a.value; });
          return X;
        });
      });
    });
  }
  function coinWorthData(code) {
    var want = ["BTC", "ETH"]; if (want.indexOf(code) < 0) want.push(code);
    var X = { kind: "coin", code: code, coins: {} };
    return Promise.all(want.map(function (c) {
      return getGz("data/warm/coinmetrics/a/" + c.toLowerCase() + ".json.gz").then(function (cm) { X.coins[c] = coinRead(cm, c); });
    })).then(function () { return X.coins[code] ? X : null; });
  }

  // ---------------------------------------------------------------- the top of Overview: market cap, what kind of stock, beta, share dilution, strength
  // Khalid (Dec 14 2026, 15:41 UTC): "on overview the 1st thing it should show is market cap. Also you should add a metric about shares dilution if a
  // company has high share dilution it should blink in red and if it has share shrink it should blink in green ... add if its a blue chip stock or what
  // type of stock is it. Add its beta. Add that stock strength to sp500 in 1 w, 1 month, 1 quarter, 5 months, 1 year."
  var SIZE = [[200e9, "Mega cap"], [10e9, "Large cap"], [2e9, "Mid cap"], [300e6, "Small cap"], [50e6, "Micro cap"], [0, "Nano cap"]];
  var DEFENSIVE = { "Consumer Defensive": 1, "Utilities": 1, "Healthcare": 1 };
  var CYCLICAL = { "Energy": 1, "Basic Materials": 1, "Industrials": 1, "Consumer Cyclical": 1, "Financial Services": 1, "Real Estate": 1 };
  function sizeOf(mcap) { if (!fin(mcap) || mcap <= 0) return null; for (var i = 0; i < SIZE.length; i++) if (mcap >= SIZE[i][0]) return SIZE[i][1]; return null; }
  /* What kind of stock: x = {mcap, yearsReported, profitableYears (of the last 10), lastTen (how many of the last 10 are there), rev5 (yearly %), rev1 (%),
     pe, pb, divYield (%), netMargin (%), beta, sector, isEtf}. Returns {blue, size, tags: [[name, why]], head}. */
  function stockType(x) {
    x = x || {};
    var size = sizeOf(x.mcap), tags = [], blue = false;
    if (x.isEtf) return { blue: false, size: size, tags: [["Fund (ETF)", "An exchange-traded fund, not a single company"]], head: "Fund (ETF)" };
    if (fin(x.mcap) && x.mcap >= 50e9 && x.yearsReported >= 10 && x.lastTen >= 10 && x.profitableYears >= 9) {
      blue = true;
      tags.push(["Blue chip", "Worth $50B or more, with 10 or more years of reports and a profit in " + x.profitableYears + " of the last 10 years"]);
    }
    if (fin(x.netMargin) && x.netMargin < 0) tags.push(["Losing money", "Its net income over the last twelve months is below zero, so the price rests on what it may earn later"]);
    if ((fin(x.rev5) && x.rev5 >= 15) || (!fin(x.rev5) && fin(x.rev1) && x.rev1 >= 20)) tags.push(["Growth", fin(x.rev5) ? "Revenue grew " + x.rev5.toFixed(1) + "% a year over 5 years (15% or more)" : "Revenue grew " + x.rev1.toFixed(1) + "% in a year (20% or more)"]);
    if (fin(x.pe) && x.pe > 0 && x.pe <= 15) tags.push(["Value", "P/E of " + x.pe.toFixed(1) + " (15 or less)"]);
    else if (fin(x.pb) && x.pb > 0 && x.pb <= 1.5 && !(fin(x.netMargin) && x.netMargin < 0)) tags.push(["Value", "Price to book of " + x.pb.toFixed(2) + " (1.5 or less)"]);
    if (fin(x.divYield) && x.divYield >= 3) tags.push(["Dividend", "Pays " + x.divYield.toFixed(2) + "% a year in dividends (3% or more)"]);
    if (DEFENSIVE[x.sector]) tags.push(["Defensive", x.sector + ": people keep buying it in a downturn"]);
    else if (CYCLICAL[x.sector]) tags.push(["Cyclical", x.sector + ": earnings rise and fall with the economy"]);
    if (fin(x.beta) && x.beta >= 1.3) tags.push(["High beta", "Moves about " + x.beta.toFixed(2) + " times as much as the S&P 500"]);
    else if (fin(x.beta) && x.beta > 0 && x.beta <= 0.7) tags.push(["Low beta", "Moves about " + x.beta.toFixed(2) + " times as much as the S&P 500"]);
    var head = (blue ? "Blue chip" : "") + (size ? (blue ? " · " : "") + size : "");
    return { blue: blue, size: size, tags: tags, head: head || DASH };
  }
  /* Share count over time S = [[t, shares, end]] (from the reports). Returns {y1, y3, y5 (yearly %), state: "high"|"mild"|"steady"|"shrink", text}.
     High dilution: 3% or more new shares in a year (blinks red). Shrinking: 1% or more fewer shares in a year (blinks green). */
  function dilutionOf(S) {
    if (!S || S.length < 2) return null;
    var L = S[S.length - 1];
    function back(years) {
      var want = L[0] - years * 365.25 * 86400, best = null;
      S.forEach(function (s) { if (Math.abs(s[0] - want) <= 75 * 86400 && (!best || Math.abs(s[0] - want) < Math.abs(best[0] - want))) best = s; });
      return best && best[1] > 0 ? (years === 1 ? 100 * (L[1] / best[1] - 1) : 100 * (Math.pow(L[1] / best[1], 1 / years) - 1)) : null;
    }
    var o = { y1: back(1), y3: back(3), y5: back(5), now: L[1], end: L[2] }, v = fin(o.y1) ? o.y1 : o.y3;
    if (!fin(v)) return null;
    o.state = v >= 3 ? "high" : v >= 1 ? "mild" : v <= -1 ? "shrink" : "steady";
    o.text = { high: "High dilution", mild: "Some dilution", shrink: "Shares shrinking", steady: "Steady" }[o.state];
    return o;
  }
  function pxAtIn(d, t) { if (!d || !d.length || d[0].time > t + 5 * 86400) return null; for (var i = d.length - 1; i >= 0; i--) if (d[i].time <= t) return d[i].close; return null; }
  var STRENGTH_SPANS = [["1 week", 7], ["1 month", 30.4], ["1 quarter", 91.3], ["5 months", 152.2], ["1 year", 365.25]];
  /* The stock against the S&P 500 (SPY) over each span: [[label, stock %, S&P %, relative %]]. Relative = how much the stock / S&P 500 ratio moved. */
  function strengthRows(d, spy) {
    if (!d || d.length < 2 || !spy || spy.length < 2) return [];
    var now = d[d.length - 1].time, s1 = d[d.length - 1].close, b1 = pxAtIn(spy, now), out = [];
    STRENGTH_SPANS.forEach(function (r) {
      var t0 = now - r[1] * 86400, s0 = pxAtIn(d, t0), b0 = pxAtIn(spy, t0);
      if (!fin(s0) || !fin(b0) || !fin(b1) || s0 <= 0 || b0 <= 0) return;
      var a = 100 * (s1 / s0 - 1), b = 100 * (b1 / b0 - 1);
      out.push([r[0], a, b, 100 * ((1 + a / 100) / (1 + b / 100) - 1)]);
    });
    return out;
  }
  function profileTop(sym, F, d, R, P, spy) {
    var last = d[d.length - 1], local = F && F.currency && F.currency !== "USD", S = sharesTimeline(F), h = "";
    var mcap = P && fin(P.marketCap) && P.marketCap > 0 ? P.marketCap : null, mFrom = mcap ? "Financial Modeling Prep" : "";
    if (!mcap && S.length && !local) { mcap = last.close * S[S.length - 1][1]; mFrom = "the last close times the shares in the latest report"; }
    var B = root.JHBeta && spy && spy.length > 60 && sym !== "SPY" ? root.JHBeta.compute(d, spy) : { d1: null, m5: null };
    var beta = B.m5 ? B.m5.beta : B.d1 ? B.d1.beta : P && fin(P.beta) ? P.beta : null;
    var Y = (F && F.years) || [], ni = F ? lineOf(F, "net_income", "y") : null, lastTen = 0, prof = 0;
    if (ni) for (var i = Y.length - 1, k = 0; i >= 0 && k < 10; i--, k++) if (fin(ni[i])) { lastTen++; if (ni[i] > 0) prof++; }
    var g1 = F ? growthTTM(F, "revenue") : null;
    var T = stockType({ mcap: mcap, yearsReported: Y.length, profitableYears: prof, lastTen: lastTen, rev5: F ? growthOver(F, "revenue", 5) : null, rev1: g1 ? g1.v : null,
      pe: R && fin(R.priceToEarningsRatioTTM) ? R.priceToEarningsRatioTTM : null, pb: R && fin(R.priceToBookRatioTTM) ? R.priceToBookRatioTTM : null,
      divYield: R && fin(R.dividendYieldTTM) ? 100 * R.dividendYieldTTM : null, netMargin: R && fin(R.netProfitMarginTTM) ? 100 * R.netProfitMarginTTM : null,
      beta: beta, sector: P && P.sector, isEtf: !!(P && (P.isEtf || P.isFund)) });
    var D = dilutionOf(S);
    h += "<div class=dr-top><div class=dr-mc><span>Market cap</span><b>" + (mcap ? money(mcap) : DASH) + "</b><em>" + esc(T.size || "") + "</em></div>" +
      "<div class=dr-kind><span>What kind of stock</span><b class='" + (T.blue ? "dr-blue" : "") + "'>" + esc(T.head) + "</b><div class=dr-tags>" +
      T.tags.filter(function (t) { return t[0] !== "Blue chip"; }).map(function (t) { return "<i title='" + esc(t[1]) + "'>" + esc(t[0]) + "</i>"; }).join("") + "</div></div></div>";
    h += "<div class=dp-grid>";
    h += tile("Beta 5Y monthly", B.m5 ? num(B.m5.beta, 2) : P && fin(P.beta) ? num(P.beta, 2) : DASH, "", "Against the S&P 500 (SPY), 5 years of monthly returns" + (!B.m5 && P && fin(P.beta) ? " (Financial Modeling Prep's figure)" : "") + ". 1 means it moves with the market, 2 twice as much, 0.5 half.");
    h += tile("Beta 1Y daily", B.d1 ? num(B.d1.beta, 2) : DASH, "", "Against the S&P 500 (SPY), 1 year of daily returns");
    if (D) {
      h += "<div class='dp-c dr-dil dr-dil-" + D.state + "' title='" + esc("Shares outstanding " + count(D.now) + " in the report for the period ending " + D.end + ". High dilution: 3% or more new shares in a year. Shrinking: 1% or more fewer shares in a year (buybacks).") + "'><span>Share dilution</span><i>" +
        esc(D.text) + " · " + pc(D.y1, 1) + " in a year</i></div>";
      h += tile("Shares, 3Y a year", pc(D.y3, 1), ud(fin(D.y3) ? -D.y3 : null), "Yearly rate of change in shares outstanding over 3 years");
    } else h += tile("Share dilution", DASH, "", "No share counts in the reports");
    h += "</div>";
    var SR = sym === "SPY" ? [] : strengthRows(d, spy);
    if (SR.length) {
      h += "<h4>Strength against the S&amp;P 500</h4><table class=dr-t><tr><th>Over</th><th>" + esc(sym) + "</th><th>S&amp;P 500</th><th>Relative strength</th><th></th></tr>";
      SR.forEach(function (r) {
        h += "<tr><td>" + esc(r[0]) + "</td><td class='" + ud(r[1]) + "'>" + pc(r[1]) + "</td><td class='" + ud(r[2]) + "'>" + pc(r[2]) + "</td><td class='" + ud(r[3]) + "'><b>" + pc(r[3]) + "</b></td><td class='" + ud(r[3]) + "'>" +
          (r[3] > 0 ? "Stronger" : r[3] < 0 ? "Weaker" : "Even") + "</td></tr>";
      });
      h += "</table>";
    }
    h += note((mFrom ? "Market cap: " + mFrom + ". " : "") + "S&P 500 = SPY on the chart's daily closes. Relative strength = how much " + esc(sym) + " gained or lost against the S&P 500. Hover a tag to see why it is there.");
    return h;
  }

  // ---------------------------------------------------------------- Valuation
  function valuation(sym, F, d, C) {
    var H = perShareHistory(F, d), M = multiples(H), h = "";
    if (!M.length) return note("Not enough filed quarters to work out " + esc(sym) + "'s multiples over time.");
    var last = H[H.length - 1], lastPx = d[d.length - 1].close, Q = F.quarters, qi = last.q;
    var eps = last.eps, rps = last.rps, fps = last.fps, bps = last.bps, dps = last.dps;
    var so = lineOf(F, "shares_outstanding", "q") || lineOf(F, "shares_diluted", "q"), shares = so && fin(so[qi]) ? so[qi] : null;
    var mcap = shares ? lastPx * shares : null;
    var debt = lineOf(F, "total_debt", "q"), cash = lineOf(F, "cash", "q"), sti = lineOf(F, "short_term_investments", "q"), opi = lineOf(F, "operating_income", "q"), rev = lineOf(F, "revenue", "q");
    var ev = fin(mcap) ? mcap + (debt && fin(debt[qi]) ? debt[qi] : 0) - (cash && fin(cash[qi]) ? cash[qi] : 0) - (sti && fin(sti[qi]) ? sti[qi] : 0) : null;
    var ebit = ttmAt(opi, qi, "flow"), sales = ttmAt(rev, qi, "flow");
    var epsY = lineOf(F, "eps_diluted", "y"), g3 = epsY && epsY.length >= 4 ? cagr(epsY[epsY.length - 4], epsY[epsY.length - 1], 3) : null;
    var now = { pe: eps > 0 ? lastPx / eps : null, ps: rps > 0 ? lastPx / rps : null, pb: bps > 0 ? lastPx / bps : null, pfcf: fps > 0 ? lastPx / fps : null,
      dy: dps > 0 ? 100 * dps / lastPx : null, ey: fin(eps) ? 100 * eps / lastPx : null, fy: fin(fps) ? 100 * fps / lastPx : null,
      evs: fin(ev) && sales > 0 ? ev / sales : null, eve: fin(ev) && ebit > 0 ? ev / ebit : null };
    now.peg = fin(now.pe) && fin(g3) && g3 > 0 ? now.pe / g3 : null;
    function hist(key, yrs) { var cutT = M[M.length - 1].t - yrs * 365.25 * 86400; return M.filter(function (r) { return r.t >= cutT; }).map(function (r) { return key === "fy" ? (fin(r.pfcf) ? 100 / r.pfcf : null) : r[key]; }); }
    var ia = (C && C.industry_avg) || {}, sp = (C && C.sp500 && C.sp500.agg) || {};
    var rows = [["pe", "P/E", ia.pe, sp.pe], ["ps", "P/S", ia.ps, sp.ps], ["pb", "P/B"], ["pfcf", "P/FCF", ia.pfcf], ["evs", "EV / sales"], ["eve", "EV / operating income"],
      ["ey", "Earnings yield %"], ["fy", "Free cash flow yield %"], ["dy", "Dividend yield %"], ["peg", "PEG (P/E over 3-year EPS growth)"]];
    h += "<div class=dp-grid>" + tile("Market value", money(mcap)) + tile("Enterprise value", money(ev), "", "Market value plus debt, less cash and short-term investments, latest quarter") +
      tile("EPS, 12 months", num(eps, 2)) + tile("EPS growth 3Y", pc(g3), ud(g3), "Yearly, from the last three fiscal years") + "</div>";
    h += "<h4>Today against its own past, its industry and the S&P 500</h4><div class=dr-scroll><table class=dr-t><tr><th>Measure</th><th>Now</th><th>5Y median</th><th>10Y median</th><th>Where today ranks (10Y)</th><th>Industry</th><th>S&P 500</th></tr>";
    var lines = [];
    rows.forEach(function (r) {
      var v = now[r[0]];
      if (!fin(v) && !fin(r[2])) return;
      var h5 = hist(r[0], 5), h10 = hist(r[0], 10), m5 = median(h5), m10 = median(h10), rk = ["evs", "eve", "peg"].indexOf(r[0]) >= 0 ? null : rankPct(h10, v);
      h += "<tr><td>" + esc(r[1]) + "</td><td><b>" + num(v, r[0] === "peg" ? 2 : 1) + "</b></td><td>" + num(m5, 1) + "</td><td>" + num(m10, 1) + "</td><td>" + (fin(rk) ? rankBar(rk) + " <small>" + Math.round(rk) + "%</small>" : DASH) +
        "</td><td>" + num(r[2], 1) + "</td><td>" + num(r[3], 1) + "</td></tr>";
      if (r[0] === "pe" && fin(rk)) lines.push("By P/E it is " + (rk >= 50 ? "dearer than " + Math.round(rk) : "cheaper than " + Math.round(100 - rk)) + "% of its own last 10 years" + (fin(r[2]) ? ", and " + (v > r[2] ? "dearer" : "cheaper") + " than its industry's " + num(r[2], 1) : "") + ".");
      if (r[0] === "ps" && fin(rk)) lines.push("By sales it sits at the " + Math.round(rk) + "th percentile of its last 10 years.");
    });
    h += "</table></div>";
    if (lines.length) h += "<p class=dr-say>" + esc(lines.join(" ")) + "</p>";
    var vs = (C && C.vs_industry) || {};
    var vk = [["rev_growth", "Revenue growth (12 months)"], ["net", "Net margin"], ["eps_q_yoy", "EPS growth (last quarter)"], ["sh_y1", "Share count change (1 year)"], ["ret_m6", "Return 6 months"], ["ret_y1", "Return 1 year"]];
    var vrows = vk.filter(function (k) { return vs[k[0]]; });
    if (vrows.length) {
      h += "<h4>Business against its industry" + (C.group ? " · " + esc(C.group.name) : "") + "</h4><table class=dr-t><tr><th></th><th>" + esc(sym) + "</th><th>Industry</th><th>Gap</th></tr>";
      vrows.forEach(function (k) { var r = vs[k[0]]; h += "<tr><td>" + esc(k[1]) + "</td><td>" + pc(r[0], 1, false) + "</td><td>" + pc(r[1], 1, false) + "</td><td class='" + ud(k[0] === "sh_y1" ? -r[2] : r[2]) + "'>" + (fin(r[2]) ? pc(r[2], 1) + (r[3] === "pts" ? " pts" : "") : DASH) + "</td></tr>"; });
      h += "</table>";
    }
    var pe10 = M.slice(-121).map(function (r) { return [r.t, r.pe]; }).filter(function (p) { return fin(p[1]); });
    if (pe10.length > 12) {
      var vals = pe10.map(function (p) { return p[1]; }).sort(function (a, b) { return a - b; });
      var q25 = vals[Math.floor(vals.length * 0.25)], q75 = vals[Math.floor(vals.length * 0.75)], md = median(vals);
      h += "<h4>P/E, last 10 years, with its middle half</h4>" + lineChart([{ name: "P/E", color: AMB, pts: pe10 }], { h: 140, refs: [{ v: q75, label: "75th " + num(q75, 1), color: DN }, { v: md, label: "median " + num(md, 1), color: GREY }, { v: q25, label: "25th " + num(q25, 1), color: UP }].concat(fin(ia.pe) ? [{ v: ia.pe, label: "industry " + num(ia.pe, 1), color: "#4ea1ff" }] : []) });
    }
    return h + note("Multiples use the company's filed figures for the last twelve months known at each month end and the chart's daily close. Industry and S&P 500 figures from the stock comparison engine (" + esc((C && C.as_of) || "") + "): total market value over total earnings or sales of the group. Green ranks low against its own past, red high. Not a forecast.");
  }

  // ---------------------------------------------------------------- Institutional
  function holderTable(title, rows, cols, limit) {
    if (!rows || !rows.length) return "";
    var ci = function (n) { return cols.indexOf(n); };
    var h = "<h4>" + esc(title) + "</h4><table class=dr-t><tr><th>Manager</th><th>Shares</th><th>Value</th><th>Change</th></tr>";
    rows.slice(0, limit).forEach(function (r) {
      var chg = r[ci("change_usd")], st = r[ci("status")], cp = r[ci("change_pct")];
      h += "<tr><td title='" + esc(r[ci("manager")]) + "'>" + esc(String(r[ci("manager")]).slice(0, 34)) + "</td><td>" + count(r[ci("shares")]) + "</td><td>" + money(r[ci("value_usd")]) +
        "</td><td class='" + ud(chg) + "'>" + (st === "new" ? "new" : st === "closed" ? "sold all" : money(chg, true) + (fin(cp) ? " <small>" + pc(cp, 0) + "</small>" : "")) + "</td></tr>";
    });
    return h + "</table>";
  }
  function fundLeaders(F, L, n) {
    var rows = (((F || {}).holdings || {}).rows || []).filter(function (r) { return r[0] && fin(r[2]); }).sort(function (a, b) { return b[2] - a[2]; });
    var led = rows.filter(function (r) { return L[String(r[0]).toUpperCase()]; });
    return (led.length >= 3 ? led : rows).slice(0, n || 5);
  }
  function institutional(sym, T, S, L, funds) {
    var h = "";
    if (!T && !S) return note("No 13F manager reports " + esc(sym) + " and no US-listed fund lists it.");
    if (T && T.summary) {
      var s = T.summary;
      h += "<h4>13F managers · " + esc(T.period || "") + " against " + esc(T.prior || "") + "</h4><div class=dp-grid>" +
        tile("Managers holding", count(s.holders), "", "Quarter before: " + count(s.holders_before)) + tile("Change", fin(s.holders) && fin(s.holders_before) ? sign(s.holders - s.holders_before, count(Math.abs(s.holders - s.holders_before))) : DASH, ud(s.holders - s.holders_before)) +
        tile("Of shares out", pc(s.pct_out, 1, false)) + tile("Held, value", money(s.value)) +
        tile("Net bought", money(s.net_usd, true), ud(s.net_usd), "Bought " + money(s.bought_usd) + ", sold " + money(s.sold_usd)) + tile("New / sold all", count(s.new) + " / " + count(s.closed)) +
        tile("Added / cut", count(s.added) + " / " + count(s.cut)) + tile("Put / call holders", count(s.put_holders) + " / " + count(s.call_holders)) + "</div>";
      var q = T.quarters || [];
      if (q.length > 1) {
        h += "<div class=dr-2><div class=dr-mini><div class=dr-mh>Managers holding it, by quarter</div>" + barChart(q.map(function (x) { return "Q" + (Math.floor((+x[0].slice(5, 7) - 1) / 3) + 1) + " " + x[0].slice(2, 4); }), q.map(function (x) { return x[1]; }), { color: "#4ea1ff", fmt: count, w: 300 }) + "</div>" +
          "<div class=dr-mini><div class=dr-mh>Shares they hold</div>" + barChart(q.map(function (x) { return "Q" + (Math.floor((+x[0].slice(5, 7) - 1) / 3) + 1) + " " + x[0].slice(2, 4); }), q.map(function (x) { return x[2]; }), { color: GREY, fmt: count, w: 300 }) + "</div></div>";
      }
      h += holderTable("Largest holders", T.holders, T.columns, 12) + holderTable("Largest buyers", T.buyers, T.columns, 8) + holderTable("Largest sellers", T.sellers, T.columns, 8);
    } else h += note("No 13F manager reports " + esc(sym) + " under this ticker.");
    if (S && S.funds) {
      var c = S.columns || [], ci = function (k) { return c.indexOf(k); };
      var look5 = 0, n5 = 0;
      S.funds.forEach(function (r) { var f = r[ci("fund_flow_5d_usd")], w = r[ci("weight_pct")]; if (fin(f) && fin(w)) { look5 += f * w / 100; n5++; } });
      h += "<h4>ETFs holding it</h4><div class=dp-grid>" + tile("Funds holding it", count(S.n_funds)) + tile("They hold", money(S.etf_value_usd), "", count(S.etf_shares) + " shares") +
        tile("Of its shares", pc(S.pct_of_shares_out, 2, false)) + tile("ETF money in, 5 days", n5 ? money(look5, true) : DASH, ud(look5), "Each fund's money in or out over 5 days times this stock's weight in the fund, added up over " + n5 + " funds") + "</div>";
      var top = S.funds.slice().sort(function (a, b) { return (b[ci("value_usd")] || 0) - (a[ci("value_usd")] || 0); }).slice(0, 15);
      h += "<table class=dr-t><tr><th>Fund</th><th>Weight</th><th>Holds</th><th>Fund money 5d</th><th>Its leaders</th></tr>";
      top.forEach(function (r) {
        var t = r[ci("fund")], fl = r[ci("fund_flow_5d_usd")], Fd = funds[t];
        var led = Fd ? fundLeaders(Fd, L, 4).map(function (x) { return "<span class='" + (L[String(x[0]).toUpperCase()] ? "dr-ld" : "") + "'>" + esc(x[0]) + "</span>"; }).join(" ") : "<small>…</small>";
        h += "<tr><td title='" + esc(r[ci("name")]) + "'><a href='#' data-dr='etf=" + esc(t) + "'>" + esc(t) + "</a> <small>" + esc(String(r[ci("name")] || "").slice(0, 22)) + "</small></td><td>" + num(r[ci("weight_pct")], 2) + "%</td><td>" + money(r[ci("value_usd")]) +
          "</td><td class='" + ud(fl) + "'>" + money(fl, true) + "</td><td class=dr-lds>" + led + "</td></tr>";
      });
      h += "</table>" + note("A fund name opens it in the Industry ETF tab. Leaders are the fund's largest holdings that lead their industry (amber), else its largest holdings.");
    }
    return h + note("13F holdings as filed with the SEC for the quarter shown (filed up to 45 days after it). ETF holdings and flows from the issuers' and ETF Global's daily files. <a href='/institutional-money.html?t=" + encodeURIComponent(sym) + "' target=_blank rel=noopener>Every holder and fund</a>.");
  }

  // ---------------------------------------------------------------- Industry ETF
  function retRow(d, now) {
    var Y = 365.25 * 86400, jan1 = Date.UTC(new Date(now * 1000).getUTCFullYear(), 0, 1) / 1000 - 1;
    function r(t) { var c0 = null; for (var i = d.length - 1; i >= 0; i--) if (d[i].time <= t) { c0 = d[i].close; break; } return c0 && d[0].time <= t + 5 * 86400 ? 100 * (d[d.length - 1].close / c0 - 1) : null; }
    return [r(now - 7 * 86400), r(now - 30.4 * 86400), r(now - 91 * 86400), r(now - 182 * 86400), r(jan1), r(now - Y), r(now - 3 * Y), r(now - 5 * Y)];
  }
  function industryEtf(sym, etf, ctx) {
    var d = ctx.d, e = ctx.e, spy = ctx.spy, F = ctx.F, L = ctx.L, C = ctx.C, h = "";
    var opts = ctx.opts.map(function (o) { return [o[0], o[0] + (o[1] ? " · " + o[1] : "")]; });
    h += "<div class=dr-bar><span class=dr-lab>Fund</span>" + chips("etf", opts, etf) + "</div>";
    if (!e || e.length < 30) return h + note("No daily bars for " + esc(etf) + ".");
    var now = d[d.length - 1].time, A = ctx.api, ra = A.dailyRets(d), re = A.dailyRets(e), rs = spy && spy.length ? A.dailyRets(spy) : null;
    if (F) {
      h += "<h4>" + esc(etf) + " · " + esc(F.name || "") + "</h4><div class=dp-grid>" + tile("Assets", money(F.aum)) + tile("Money in, 1 day", money(F.w1, true), ud(F.w1)) +
        tile("Money in, 5 days", money(F.w5, true), ud(F.w5), fin(F.p5) ? pc(F.p5, 2) + " of assets" : "") + tile("Money in, 20 days", money(F.w20, true), ud(F.w20), fin(F.p20) ? pc(F.p20, 2) + " of assets" : "") +
        tile("Holdings", count(((F.holdings || {}).n) || F.n_hold)) + tile(sym + " weight", ctx.weight != null ? num(ctx.weight, 2) + "%" : "not held") +
        tile("Run", fin(F.run) ? (F.run > 0 ? F.run + " days in" : Math.abs(F.run) + " days out") : DASH, ud(F.run), "Days in a row of money in (or out)") + tile("Issuer", esc(F.issuer || DASH)) + "</div>";
    }
    // beta
    h += "<h4>Beta and correlation</h4><table class=dr-t><tr><th></th><th>Window</th><th>Beta</th><th>Up beta</th><th>Down beta</th><th>Corr</th><th>Vol/yr</th></tr>";
    [[sym + " vs " + etf, ra, re, d, e], [sym + " vs S&P 500", ra, rs, d, spy], [etf + " vs S&P 500", re, rs, e, spy]].forEach(function (p) {
      if (!p[2]) return;
      [[252, "1Y"], [756, "3Y"], [1260, "5Y"]].forEach(function (w, i) {
        var b = betaOf(p[1], p[2], w[0]);
        if (!b) return;
        h += "<tr><td>" + (i ? "" : esc(p[0])) + "</td><td>" + w[1] + " daily</td><td><b>" + num(b.beta, 2) + "</b></td><td>" + num(b.up, 2) + "</td><td>" + num(b.down, 2) + "</td><td>" + num(b.corr, 2) + "</td><td>" + pc(100 * b.vol, 0, false) + "</td></tr>";
      });
      // 5Y monthly from jh-beta.js, the method the side bar card and Overview use (completed months, month-end closes)
      var JB = root.JHBeta, bb = p[3], bx = p[4];
      if (JB && bb && bx) { var m = JB.reg(JB.monthlyRets(bb), JB.monthlyRets(bx), 60, 24); if (m) h += "<tr><td></td><td>5Y monthly</td><td><b>" + num(m.beta, 2) + "</b></td><td>" + DASH + "</td><td>" + DASH + "</td><td>" + num(m.corr, 2) + "</td><td>" + DASH + "</td></tr>"; }
    });
    h += "</table>" + note("Beta 1.3 means it moved 1.3% for each 1% of the other, on average. Daily rows use daily returns; the 5Y monthly row uses month-end closes of the last 60 completed months, the same figures as Overview and the side bar. Down beta above up beta: it falls harder than it rises with the other.");
    // returns side by side
    var rows = [[sym, retRow(d, now)], [etf, retRow(e, now)]];
    if (spy && spy.length) rows.push(["S&P 500", retRow(spy, now)]);
    h += "<h4>Returns</h4><div class=dr-scroll><table class=dr-t><tr><th></th><th>1W</th><th>1M</th><th>3M</th><th>6M</th><th>YTD</th><th>1Y</th><th>3Y</th><th>5Y</th></tr>";
    rows.forEach(function (r) { h += "<tr><td>" + esc(r[0]) + "</td>" + r[1].map(function (v) { return "<td class='" + ud(v) + "'>" + pc(v, Math.abs(v) >= 100 ? 0 : 1) + "</td>"; }).join("") + "</tr>"; });
    h += "<tr class=b><td>" + esc(sym) + " − " + esc(etf) + "</td>" + rows[0][1].map(function (v, i) { var g = fin(v) && fin(rows[1][1][i]) ? v - rows[1][1][i] : null; return "<td class='" + ud(g) + "'>" + (fin(g) ? pc(g, 1) + " pts" : DASH) + "</td>"; }).join("") + "</tr></table></div>";
    // relative strength, one year
    var cut = now - 365.25 * 86400, em = {}, sm = {};
    e.forEach(function (b) { em[isoDay(b.time)] = b.close; });
    if (spy) spy.forEach(function (b) { sm[isoDay(b.time)] = b.close; });
    var y1 = d.filter(function (b) { return b.time >= cut && em[isoDay(b.time)]; }), rel = [], relE = [];
    if (y1.length > 20) {
      var r0 = y1[0].close / em[isoDay(y1[0].time)];
      y1.forEach(function (b) { rel.push([b.time, 100 * (b.close / em[isoDay(b.time)]) / r0]); });
      var e1 = e.filter(function (b) { return b.time >= cut && sm[isoDay(b.time)]; });
      if (e1.length > 20) { var q0 = e1[0].close / sm[isoDay(e1[0].time)]; e1.forEach(function (b) { relE.push([b.time, 100 * (b.close / sm[isoDay(b.time)]) / q0]); }); }
      h += "<h4>Relative strength, 1 year (100 = even)</h4>" + lineChart([{ name: sym + " against " + etf, color: AMB, pts: rel }, { name: etf + " against S&P 500", color: "#4ea1ff", pts: relE }], { h: 140, refs: [{ v: 100, color: GREY }] });
    }
    // daily flows
    var ser = ((F && F.series) || []).slice(-60);
    if (ser.length > 5) {
      h += "<h4>" + esc(etf) + " money in and out, last " + ser.length + " reported days</h4>" + barChart(ser.map(function (x) { return x[0].slice(5); }), ser.map(function (x) { return x[1]; }), { color: UP, fmt: function (v) { return money(v, true); } });
    }
    // leaders
    var hold = (((F || {}).holdings || {}).rows || []).filter(function (r) { return r[0] && fin(r[2]); }).sort(function (a, b) { return b[2] - a[2]; });
    if (hold.length) {
      var led = fundLeaders(F, L, 6);
      h += "<h4>" + esc(etf) + " leaders</h4><p class=dr-say>" + led.map(function (r) { return "<b class=dr-ld>" + symLink(r[0]) + "</b> " + num(r[2], 1) + "%"; }).join(" · ") + "</p>";
      h += "<table class=dr-t><tr><th>#</th><th>Holding</th><th>Weight</th><th>Value</th><th></th></tr>";
      hold.slice(0, 15).forEach(function (r, i) {
        var t = String(r[0]).toUpperCase(), me = t === sym;
        h += "<tr" + (me ? " class=dr-me" : "") + "><td>" + (i + 1) + "</td><td>" + symLink(t) + " <small>" + esc(String(r[1] || "").slice(0, 24)) + "</small></td><td>" + num(r[2], 2) + "%</td><td>" + money(r[4]) + "</td><td>" + (L[t] ? "<span class=dr-tag>leader</span>" : "") + (me ? "<span class=dr-tag>this stock</span>" : "") + "</td></tr>";
      });
      h += "</table>" + note("Largest of " + count(F.holdings.n || hold.length) + " holdings as of " + esc(F.holdings.as_of || "") + " (" + esc(F.holdings.source || "") + "). Leader: one of the largest companies of its industry (the Leaders desk's set).");
      if (ctx.movers && ctx.movers.length) {
        var mv = ctx.movers.slice().sort(function (a, b) { return (b.m1 == null ? -999 : b.m1) - (a.m1 == null ? -999 : a.m1); });
        h += "<h4>Leading and lagging the fund this month</h4><table class=dr-t><tr><th>Holding</th><th>Weight</th><th>1M</th><th>3M</th><th>YTD</th></tr>";
        mv.forEach(function (m, i) { h += "<tr" + (i === 0 ? " class=b" : "") + "><td>" + symLink(m.t) + (L[m.t] ? " <span class=dr-tag>leader</span>" : "") + "</td><td>" + num(m.w, 1) + "%</td><td class='" + ud(m.m1) + "'>" + pc(m.m1) + "</td><td class='" + ud(m.m3) + "'>" + pc(m.m3) + "</td><td class='" + ud(m.ytd) + "'>" + pc(m.ytd) + "</td></tr>"; });
        h += "</table>" + note("The fund's " + mv.length + " largest holdings, best month first, from the chart's daily bars.");
      }
    } else if (F) h += note("No holdings file on record for " + esc(etf) + ".");
    if (C && C.fund && C.fund.t === etf && C.verdict) h += "<h4>Stock or fund?</h4><p class=dr-say>" + esc(C.verdict.line || "") + "</p>" + note(esc(C.verdict.caveat || ""));
    return h;
  }

  // ---------------------------------------------------------------- Peers
  function peersTab(sym, C, series, L) {
    if (!C) return note("No industry comparison on file for " + esc(sym) + " yet (the comparison covers US-listed common stocks with filings).");
    var h = "", rk = C.rank || {}, m = C.metrics || {}, ia = C.industry_avg || {}, sp = (C.sp500 && C.sp500.agg) || {};
    h += "<div class=dp-grid>" + tile("Industry", esc(C.industry || DASH)) + tile("Rank by size", rk.rank ? rk.rank + " of " + rk.of : DASH, "", fin(rk.share_pct) ? rk.share_pct + "% of the industry's value" : "") +
      tile("Size", esc(C.size || DASH)) + tile("Industry leader", rk.leader || L[sym] ? "yes" : "no", rk.leader || L[sym] ? "jup" : "") + "</div>";
    h += "<h4>Against the largest companies of its " + esc((C.group || {}).level || "industry") + "</h4><div class=dr-scroll><table class=dr-t><tr><th></th><th>Value</th><th>P/E</th><th>P/S</th><th>Sales growth</th><th>Net margin</th><th>1Y</th><th>Shares 1Y</th></tr>";
    h += "<tr class=dr-me><td>" + esc(sym) + (L[sym] ? " <span class=dr-tag>leader</span>" : "") + "</td><td>" + money(C.mcap) + "</td><td>" + num(m.pe, 1) + "</td><td>" + num(m.ps, 1) + "</td><td>" + pc(m.rev_ttm_yoy) + "</td><td>" + pc(m.net, 1, false) + "</td><td class='" + ud((C.ret || {}).y1) + "'>" + pc((C.ret || {}).y1) + "</td><td>" + pc((C.shares || {}).y1, 2) + "</td></tr>";
    (C.peers || []).forEach(function (p) {
      h += "<tr><td>" + symLink(p.t) + (L[p.t] ? " <span class=dr-tag>leader</span>" : "") + " <small>" + esc(String(p.n || "").slice(0, 18)) + "</small></td><td>" + money(p.mcap) + "</td><td>" + num(p.pe, 1) + "</td><td>" + num(p.ps, 1) + "</td><td>" + pc(p.rev_growth) + "</td><td>" + pc(p.net, 1, false) + "</td><td class='" + ud(p.y1) + "'>" + pc(p.y1) + "</td><td>" + pc(p.sh_y1, 2) + "</td></tr>";
    });
    h += "<tr class=b><td>Industry (" + count(ia.n) + ")</td><td>" + money(ia.cap) + "</td><td>" + num(ia.pe, 1) + "</td><td>" + num(ia.ps, 1) + "</td><td>" + pc(ia.rev_growth) + "</td><td>" + pc(ia.net, 1, false) + "</td><td class='" + ud((ia.ret || {}).y1) + "'>" + pc((ia.ret || {}).y1) + "</td><td>" + pc((ia.med || {}).sh_y1, 2) + "</td></tr>";
    h += "<tr class=b><td>S&P 500</td><td>" + DASH + "</td><td>" + num(sp.pe, 1) + "</td><td>" + num(sp.ps, 1) + "</td><td>" + pc(sp.rev_growth) + "</td><td>" + pc(sp.net, 1, false) + "</td><td class='" + ud(((C.sp500 || {}).ret || {}).y1) + "'>" + pc(((C.sp500 || {}).ret || {}).y1) + "</td><td>" + DASH + "</td></tr></table></div>";
    if (series.length > 1) h += "<h4>One year, everyone starting at 100</h4>" + lineChart(series, { h: 170, refs: [{ v: 100, color: GREY }] });
    var v = C.verdict;
    if (v) {
      h += "<h4>Stock or its fund " + esc((C.fund || {}).t || "") + "</h4><p class=dr-say>" + esc(v.line || "") + "</p>";
      var li = function (a, k) { return (a || []).map(function (x) { return "<li class=" + k + ">" + esc(x) + "</li>"; }).join(""); };
      h += "<ul class=dr-ul>" + li(v.for_stock, "jup") + li(v.against_stock, "jdn") + li(v.for_fund, "") + li(v.against_fund, "") + "</ul>";
    }
    var rr = C.retail && C.retail.read;
    if (rr && rr.line) h += "<h4>Retail attention</h4><p class=dr-say>" + esc(rr.line) + "</p>" + note(esc((rr.parts || []).join(" · ")));
    return h + note("From the stock comparison engine (" + esc(C.as_of || "") + "): the company's filings, market values and returns. Industry figures add the group up by size, the way a fund holding them would.");
  }

  // ---------------------------------------------------------------- tabs
  function init(dp) {
    var A = dp.api;
    bindVisMouse();
    var css = doc.createElement("style");
    css.id = "jh-dock-research-css";
    css.textContent =
      "#jh-dp .dr-bar{display:flex;flex-wrap:wrap;gap:6px 10px;align-items:center;margin:2px 0 8px}" +
      "#jh-dp .dr-lab{font-size:10px;color:" + MUT + ";text-transform:uppercase;letter-spacing:.06em}" +
      "#jh-dp .dr-chips{display:inline-flex;flex-wrap:wrap;gap:2px;background:var(--raised,#0C0B09);border-radius:5px;padding:2px}" +
      "#jh-dp .dr-chips button{border:0;background:none;color:" + MUT + ";font:inherit;font-size:11px;padding:2px 8px;border-radius:4px;cursor:pointer}" +
      "#jh-dp .dr-chips button.on{background:#1a1813;color:#e8e0cc;box-shadow:inset 0 -2px 0 " + AMB + "}" +
      "#jh-dp .dr-scroll{overflow-x:auto;margin:0 -2px}" +
      "#jh-dp table.dr-ft td,#jh-dp table.dr-ft th{padding:3px 6px;font-size:11px}#jh-dp table.dr-ft td:first-child{position:sticky;left:0;background:var(--bg,#000);min-width:150px;white-space:normal}" +
      "#jh-dp table.dr-ft tr.b td{color:#e8e0cc;font-weight:600}#jh-dp table.dr-ft td.ttm,#jh-dp table.dr-ft th:nth-child(2){color:" + AMB + "}" +
      "#jh-dp td.neg{color:" + DN + "}#jh-dp table.dr-t tr.b td{font-weight:600}#jh-dp tr.dr-me td{background:rgba(240,180,41,.08)}" +
      "#jh-dp .dr-more{margin:6px 0}#jh-dp .dr-more button{border:1px solid #2B2820;background:none;color:#b5ad99;font:inherit;font-size:11px;border-radius:4px;padding:3px 10px;cursor:pointer}" +
      "#jh-dp .dr-svg{display:block;width:100%;height:auto;overflow:visible}#jh-dp .dr-tx{font-size:9px;fill:" + MUT + ";font-family:inherit}" +
      "#jh-dp .dr-gl{stroke:#16140f;stroke-width:1}#jh-dp .dr-gv{stroke:#12110c;stroke-width:1}#jh-dp .dr-zl{stroke:#3a362b;stroke-width:1}" +
      "#jh-dp .dr-lg{display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11px;margin:2px 0 4px}#jh-dp .dr-lg b{display:inline-block;width:10px;height:3px;border-radius:2px;vertical-align:middle;margin-right:5px}" +
      "#jh-dp .dr-lg em{font-style:normal;color:#e8e0cc;font-variant-numeric:tabular-nums}#jh-dp .dr-lg small{color:" + MUT + "}" +
      "#jh-dp .dr-2{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px}" +
      "#jh-dp .dr-mini{background:var(--raised,#0C0B09);border-radius:5px;padding:6px 6px 4px;min-width:0}#jh-dp .dr-mini.dr-wide{grid-column:1/-1}" +
      "#jh-dp .dr-mh{font-size:11px;color:#b5ad99;margin-bottom:2px}#jh-dp .dr-mh b{color:#e8e0cc}#jh-dp .dr-mh span{color:" + MUT + ";font-size:10px;margin-left:6px}" +
      "#jh-dp .dr-rb{display:inline-block;position:relative;width:70px;height:6px;border-radius:3px;background:linear-gradient(90deg,rgba(8,153,129,.45),rgba(240,180,41,.3),rgba(242,54,69,.45));vertical-align:middle}" +
      "#jh-dp .dr-rb b{position:absolute;top:-3px;width:3px;height:12px;border-radius:1px}" +
      "#jh-dp .dr-say{margin:6px 0;line-height:1.5;color:#d6cfbd}#jh-dp .dr-ld{color:" + AMB + "!important}#jh-dp .dr-lds span{margin-right:4px}" +
      "#jh-dp .dr-tag{display:inline-block;font-size:9px;padding:0 5px;border-radius:8px;border:1px solid " + AMB + ";color:" + AMB + ";margin-left:3px;line-height:14px}" +
      "#jh-dp a[data-dr-sym],#jh-dp a[data-dr]{color:#e8e0cc;text-decoration:none;border-bottom:1px dotted #6a6455}#jh-dp a[data-dr-sym]:hover{color:" + AMB + "}" +
      "#jh-dp .dr-ul{margin:4px 0 0 16px;padding:0;line-height:1.55}" +
      // Dec 14 15:41 UTC round: full-screen charts, the price chart's ×, the top of Overview, the blinking share-dilution tile
      "#jh-dp [data-dr-vis]{cursor:zoom-in}#jh-dp .dr-pxc{margin-bottom:8px}#jh-dp .dr-mh .dr-x{float:right;border:0;background:none;color:" + MUT + ";font-size:14px;line-height:12px;cursor:pointer;padding:0 2px}#jh-dp .dr-mh .dr-x:hover{color:" + DN + "}" +
      "#jh-dp .dr-top{display:grid;grid-template-columns:minmax(150px,1fr) 2fr;gap:6px;margin:2px 0 6px}" +
      "#jh-dp .dr-mc,#jh-dp .dr-kind{background:var(--raised,#0C0B09);border-radius:5px;padding:7px 9px;min-width:0}" +
      "#jh-dp .dr-mc span,#jh-dp .dr-kind span{display:block;font-size:10px;color:" + MUT + ";text-transform:uppercase;letter-spacing:.06em}" +
      "#jh-dp .dr-mc b{display:block;font-size:22px;color:#e8e0cc;font-variant-numeric:tabular-nums;line-height:1.25}#jh-dp .dr-mc em{font-style:normal;font-size:11px;color:#b5ad99}" +
      "#jh-dp .dr-kind b{display:block;font-size:15px;color:#e8e0cc;line-height:1.5}#jh-dp .dr-kind b.dr-blue{color:#4ea1ff}" +
      "#jh-dp .dr-tags{display:flex;flex-wrap:wrap;gap:3px;margin-top:2px}#jh-dp .dr-tags i{font-style:normal;font-size:10px;padding:1px 7px;border-radius:9px;border:1px solid #3a362b;color:#d6cfbd;cursor:help}" +
      "@keyframes jhDrBlinkR{0%,100%{background:rgba(242,54,69,.32)}50%{background:rgba(242,54,69,.04)}}@keyframes jhDrBlinkG{0%,100%{background:rgba(8,153,129,.36)}50%{background:rgba(8,153,129,.04)}}" +
      "#jh-dp .dr-dil i{white-space:normal;font-size:12px;line-height:1.25}#jh-dp .dr-dil-high{animation:jhDrBlinkR 1.1s ease-in-out infinite}#jh-dp .dr-dil-high i,#jh-dp .dr-dil-mild i{color:" + DN + "!important}" +
      "#jh-dp .dr-dil-shrink{animation:jhDrBlinkG 1.1s ease-in-out infinite}#jh-dp .dr-dil-shrink i{color:" + UP + "!important}" +
      "#jh-dp .dr-navrow{display:grid;grid-template-columns:minmax(170px,1fr) 2.4fr;gap:6px;margin:2px 0 6px;align-items:start}" +
      "#jh-dp .dr-nav{background:var(--raised,#0C0B09);border-radius:5px;padding:8px 10px;min-width:0;border:1px solid " + LINE + "}" +
      "#jh-dp .dr-nav span{display:block;font-size:10px;color:" + MUT + ";text-transform:uppercase;letter-spacing:.06em}" +
      "#jh-dp .dr-nav b{display:block;font-size:24px;line-height:1.25;color:#e8e0cc;font-variant-numeric:tabular-nums}#jh-dp .dr-nav i{display:block;font-style:normal;font-size:12px;line-height:1.3;color:#b5ad99;white-space:normal}" +
      "#jh-dp .dr-nav-cheap{animation:jhDrBlinkG 1.1s ease-in-out infinite;border-color:" + UP + "}#jh-dp .dr-nav-cheap b{color:" + UP + "}" +
      "#jh-dp .dr-nav-dear{animation:jhDrBlinkR 1.1s ease-in-out infinite;border-color:" + DN + "}#jh-dp .dr-nav-dear b{color:" + DN + "}" +
      "@media (max-width:640px){#jh-dp .dr-navrow{grid-template-columns:1fr}}" +
      "#jh-dr-fs{position:fixed;inset:0;z-index:2147483000;background:rgba(0,0,0,.93);display:flex;align-items:center;justify-content:center}" +
      "#jh-dr-fs .fs-in{width:calc(100vw - 60px);max-height:calc(100vh - 40px);overflow:auto;background:#060504;border:1px solid #2B2820;border-radius:8px;padding:12px 14px;color:#d6cfbd;font:12px/1.4 system-ui,sans-serif}" +
      "#jh-dr-fs .fs-hd{font-size:14px;margin-bottom:6px;color:#b5ad99}#jh-dr-fs .fs-hd b{color:" + AMB + ";margin-right:4px}#jh-dr-fs .fs-x{float:right;border:0;background:none;color:#b5ad99;font-size:22px;line-height:18px;cursor:pointer}#jh-dr-fs .fs-x:hover{color:" + DN + "}" +
      "#jh-dr-fs .dr-svg{display:block;width:100%;height:auto;overflow:visible}#jh-dr-fs .dr-tx{font-size:11px;fill:" + MUT + ";font-family:inherit}" +
      "#jh-dr-fs .dr-gl{stroke:#1c1a14;stroke-width:1}#jh-dr-fs .dr-gv{stroke:#16140f;stroke-width:1}#jh-dr-fs .dr-zl{stroke:#3a362b;stroke-width:1}" +
      "#jh-dr-fs .dr-lg{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:12px;margin:2px 0 6px}#jh-dr-fs .dr-lg b{display:inline-block;width:12px;height:3px;border-radius:2px;vertical-align:middle;margin-right:5px}" +
      "#jh-dr-fs .dr-lg em{font-style:normal;color:#e8e0cc}#jh-dr-fs .dr-lg small{color:" + MUT + "}" +
      "#jh-dp .dr-svg,#jh-dr-fs .dr-svg{user-select:none;-webkit-user-select:none;cursor:crosshair}.dr-hv{stroke:#8a836f;stroke-width:1;stroke-dasharray:3 3;pointer-events:none}" +
      ".dr-sel{fill:rgba(240,180,41,.14);stroke:#F0B429;stroke-width:1;pointer-events:none}" +
      "#jh-dr-tip{position:fixed;z-index:2147483600;display:none;pointer-events:none;background:#0b0a08;border:1px solid #2B2820;border-radius:5px;padding:5px 8px;font:11px/1.45 system-ui,sans-serif;color:#d6cfbd;box-shadow:0 4px 14px rgba(0,0,0,.5);max-width:340px}" +
      "#jh-dr-tip div{color:#F0B429;font-weight:600;margin-bottom:2px}#jh-dr-tip span{display:block;white-space:nowrap}#jh-dr-tip b{display:inline-block;width:9px;height:3px;border-radius:2px;vertical-align:middle;margin-right:5px}#jh-dr-tip em{font-style:normal;color:#fff}#jh-dr-tip small{color:#6a6455;margin-left:4px}" +
      ".dr-zr{float:right;border:1px solid #2B2820;background:#14120e;color:#F0B429;border-radius:4px;font-size:10px;padding:1px 6px;cursor:pointer;margin:0 0 2px 6px}" +
      "#jh-dr-fs .fs-rg{margin-left:14px}#jh-dr-fs .fs-rg button{border:1px solid #2B2820;background:#14120e;color:#b5ad99;border-radius:4px;font-size:11px;padding:1px 8px;margin-right:4px;cursor:pointer}#jh-dr-fs .fs-rg button:hover{color:#F0B429}" +
      "#jh-dr-fs .fs-ft{font-size:11px;color:" + MUT + ";margin-top:6px}";
    (doc.head || doc.documentElement).appendChild(css);

    // clicks inside the panel: a toggle (data-dr="key=value"), a symbol to open on the chart (data-dr-sym)
    doc.addEventListener("click", function (e) {
      var t = e.target && e.target.closest ? e.target.closest("#jh-dp [data-dr],#jh-dp [data-dr-sym]") : null;
      if (!t) return;
      e.preventDefault();
      var s = t.getAttribute("data-dr-sym");
      if (s) { if (root.jhOpenSymbol) root.jhOpenSymbol(s); return; }
      var kv = String(t.getAttribute("data-dr")).split("="), k = kv[0], v = kv.slice(1).join("=");
      var sym = String(root.jhActive || "").toUpperCase();
      if (k === "etf") { ST.etfPick[sym] = v; if (dp.current && dp.current() === "ietf") dp.redraw("ietf"); else dp.open("ietf"); return; }
      if (k === "finAll") ST.finAll = !!v; else ST[k] = v;
      save();
      var tabOf = /^fin/.test(k) ? "fin" : /^vis/.test(k) ? "vis" : null;
      if (tabOf) dp.redraw(tabOf);
    });

    // double-click a chart in Visuals to see it full screen
    doc.addEventListener("dblclick", function (e) {
      var c = e.target && e.target.closest ? e.target.closest("#jh-dp [data-dr-vis]") : null;
      if (!c || (e.target.closest && e.target.closest("button"))) return;
      e.preventDefault();
      try { var sel = root.getSelection && root.getSelection(); if (sel) sel.removeAllRanges(); } catch (x) {}
      openFull(+c.getAttribute("data-dr-vis"));
    });
    doc.addEventListener("keydown", function (e) { if (e.key === "Escape" && doc.getElementById("jh-dr-fs")) { e.stopPropagation(); closeFull(); } }, true);
    function needBars(sym, ok) {
      return A.bars(sym).then(function (d) { if (!ok()) return null; return d; });
    }
    dp.add("fin", "Financials", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return plainOnly(sym);
      return Promise.all([fundamentalsAny(t), fundamentals(t)]).then(function (x) {
        var F = x[0];
        if (!ok()) return null;
        if (!F) return note("No yearly reports on record for " + esc(t) + ", at the SEC or at Financial Modeling Prep. Funds and very new listings have none.");
        ST._secYears = x[1] && F !== x[1] ? (x[1].years || []).length : 0;
        return financials(t, F);
      });
    }, "over");
    dp.add("vis", "Visuals", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return plainOnly(sym);
      return Promise.all([fundamentalsAny(t), needBars(sym, ok)]).then(function (x) {
        if (!ok()) return null;
        if (!x[0]) return note("No yearly reports on record for " + esc(t) + ", at the SEC or at Financial Modeling Prep, so there is nothing to chart beside the price.");
        return visuals(t, x[0], x[1] || []);
      });
    }, "fin");
    dp.add("val", "Valuation", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return plainOnly(sym);
      return Promise.all([fundamentals(t), needBars(sym, ok), compare(t)]).then(function (x) {
        if (!ok()) return null;
        if (!x[0] || !x[1] || x[1].length < 30) return note("Needs " + esc(t) + "'s SEC filings and daily bars; one of them is missing.");
        return valuation(t, x[0], x[1], x[2]);
      });
    }, "vis");
    dp.add("inst", "Institutional", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return plainOnly(sym);
      return Promise.all([inst(t), etfStock(t), leaders()]).then(function (x) {
        if (!ok()) return null;
        var S = x[1], funds = {};
        var c = (S && S.columns) || [], ci = c.indexOf("fund"), cv2 = c.indexOf("value_usd");
        var top = S && S.funds ? S.funds.slice().sort(function (a, b) { return (b[cv2] || 0) - (a[cv2] || 0); }).slice(0, 15).map(function (r) { return r[ci]; }) : [];
        return Promise.all(top.map(function (f) { return etfFund(f).then(function (d) { funds[f] = d; }); })).then(function () {
          if (!ok()) return null;
          return institutional(t, x[0], S, x[2], funds);
        });
      });
    }, "val");
    dp.add("ietf", "Industry ETF", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return plainOnly(sym);
      return Promise.all([compare(t), etfStock(t), leaders(), A.engineDoc(t), needBars(sym, ok), A.bars("SPY")]).then(function (x) {
        if (!ok()) return null;
        var C = x[0], S = x[1], L = x[2], ed = x[3], d = x[4];
        if (!d || d.length < 30) return note("Not enough daily bars for " + esc(t) + ".");
        var opts = [], seen = {};
        function addOpt(f, what) { if (f && f !== t && !seen[f]) { seen[f] = 1; opts.push([f, what]); } }
        if (C && C.fund) addOpt(C.fund.t, C.fund.what);
        var sec = (C && C.sector) || (ed && ed.sec);
        addOpt(SECTOR_ETF[sec], sec ? String(sec).toLowerCase() + " sector" : "");
        var weightIn = {};
        if (S && S.funds) {
          var c = S.columns || [], ci = c.indexOf("fund"), cw = c.indexOf("weight_pct"), ca = c.indexOf("fund_aum_usd");
          S.funds.forEach(function (r) { weightIn[r[ci]] = r[cw]; });
          S.funds.filter(function (r) { return (r[ca] || 0) >= 5e8; }).sort(function (a, b) { return (b[cw] || 0) - (a[cw] || 0); }).slice(0, 3).forEach(function (r) { addOpt(r[ci], "holds " + num(r[cw], 1) + "%"); });
        }
        addOpt("SPY", "S&P 500");
        var etf = ST.etfPick[t] || (opts[0] && opts[0][0]);
        if (etf && !seen[etf]) opts.unshift([etf, "picked"]);
        if (!etf) return note("No fund found that follows " + esc(t) + "'s industry.");
        return Promise.all([A.bars(etf), etfFund(etf)]).then(function (y) {
          if (!ok()) return null;
          var F = y[1], hold = (((F || {}).holdings || {}).rows || []).filter(function (r) { return r[0] && fin(r[2]); }).sort(function (a, b) { return b[2] - a[2]; }).slice(0, 12);
          var w = weightIn[etf];
          if (w == null) hold.forEach(function (r) { if (String(r[0]).toUpperCase() === t) w = r[2]; });
          return Promise.all(hold.map(function (r) {
            var tk = String(r[0]).toUpperCase();
            return A.bars(tk).then(function (b) {
              if (!b || b.length < 25) return null;
              var now = b[b.length - 1].time, jan1 = Date.UTC(new Date(now * 1000).getUTCFullYear(), 0, 1) / 1000 - 1;
              var f = function (x) { var v = A.retSince(b, x); return fin(v) ? 100 * v : null; };
              return { t: tk, w: r[2], m1: f(now - 30.4 * 86400), m3: f(now - 91 * 86400), ytd: f(jan1) };
            }).catch(function () { return null; });
          }).concat([A.needBeta ? A.needBeta() : null])).then(function (mv) {
            if (!ok()) return null;
            mv.pop();
            return industryEtf(t, etf, { d: d, e: y[0], spy: x[5], F: F, L: L, C: C, opts: opts, weight: w, movers: mv.filter(Boolean), api: A });
          });
        });
      });
    }, "inst");
    dp.add("peers", "Peers", function (sym, api, ok) {
      var t = plain(sym);
      if (!t) return plainOnly(sym);
      return Promise.all([compare(t), leaders(), needBars(sym, ok)]).then(function (x) {
        if (!ok()) return null;
        var C = x[0], L = x[1], d = x[2];
        if (!C) return peersTab(t, null, [], L);
        var list = [[t, d]].concat((C.peers || []).slice(0, 5).map(function (p) { return [p.t, null]; }));
        if (C.fund && C.fund.t) list.push([C.fund.t, null]);
        list.push(["SPY", null]);
        return Promise.all(list.map(function (p) { return p[1] ? Promise.resolve(p[1]) : A.bars(p[0]); })).then(function (bs) {
          if (!ok()) return null;
          var series = [];
          bs.forEach(function (b, i) {
            if (!b || b.length < 30) return;
            var cut = b[b.length - 1].time - 365.25 * 86400, y = b.filter(function (z) { return z.time >= cut; });
            if (y.length < 20) return;
            var base = y[0].close, name = list[i][0] === "SPY" ? "S&P 500" : list[i][0];
            series.push({ name: name, color: i === 0 ? AMB : list[i][0] === "SPY" ? GREY : INK[(i % (INK.length - 1)) || 1], w: i === 0 ? 2.2 : 1.2, dash: list[i][0] === "SPY" ? "4 3" : null, pts: y.map(function (z) { return [z.time, 100 * z.close / base]; }) });
          });
          return peersTab(t, C, series, L);
        });
      });
    }, "ietf");
  }
  function boot(n) {
    if (root.jhDockPlus && root.jhDockPlus.add && root.jhDockPlus.api) { init(root.jhDockPlus); return; }
    if ((n || 0) < 100) setTimeout(function () { boot((n || 0) + 1); }, 300);
  }
  root.JHDockResearch = { cv: cv, lineOf: lineOf, metricOf: metricOf, fcfOf: fcfOf, ttmAt: ttmAt, monthly: monthly, perShareHistory: perShareHistory, multiples: multiples,
    betaOf: betaOf, median: median, rankPct: rankPct, cagr: cagr, money: money, count: count, pc: pc, lineChart: lineChart, barChart: barChart, financials: financials,
    visuals: visuals, valuation: valuation, keyMetrics: keyMetrics, stockType: stockType, dilutionOf: dilutionOf, strengthRows: strengthRows, sizeOf: sizeOf, mnavOf: mnavOf, premOf: premOf, coinRead: coinRead, valRow: valRow, peerVerdict: peerVerdict, worthHtml: worthHtml, coinCodeOf: coinCodeOf, coinFundOf: coinFundOf, VIS: VIS, openFull: openFull, fromFmp: fromFmp, growthOver: growthOver, growthTTM: growthTTM, institutional: institutional, industryEtf: industryEtf, peersTab: peersTab, fundLeaders: fundLeaders, retRow: retRow, ST: ST,
    vcard: vcard, renderVis: renderVis, VISlist: VIS, data: { compare: compare, etfFund: etfFund, etfStock: etfStock, leaders: leaders, sectorEtf: SECTOR_ETF },
    etfFor: function (t, A) { // the industry fund the Industry ETF tab would open on for t
      if (ST.etfPick[t]) return Promise.resolve(ST.etfPick[t]);
      return Promise.all([compare(t), A && A.engineDoc ? A.engineDoc(t) : null, etfStock(t)]).then(function (x) {
        var C = x[0], ed = x[1], S = x[2];
        if (C && C.fund && C.fund.t && C.fund.t !== t) return C.fund.t;
        var sec = (C && C.sector) || (ed && ed.sec);
        if (SECTOR_ETF[sec] && SECTOR_ETF[sec] !== t) return SECTOR_ETF[sec];
        if (S && S.funds) {
          var c = S.columns || [], ci = c.indexOf("fund"), cw = c.indexOf("weight_pct"), ca = c.indexOf("fund_aum_usd");
          var big = S.funds.filter(function (r) { return (r[ca] || 0) >= 5e8 && r[ci] !== t; }).sort(function (a, b) { return (b[cw] || 0) - (a[cw] || 0); });
          if (big[0]) return big[0][ci];
        }
        return null;
      }).catch(function () { return null; });
    },
    fundLeaders: fundLeaders, plain: plain,
    ui: { tile: tile, note: note, esc: esc, num: num, pc: pc, ud: ud, symLink: symLink, money: money, shortNum: shortNum, zoomBtn: zoomBtn } };
  boot(0);
})(typeof window !== "undefined" ? window : this);
