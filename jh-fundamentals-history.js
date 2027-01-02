/* jh-reskin-skip
 * jh-fundamentals-history.js - the fundamentals history page (fundamentals-history.html?ticker=AAPL).
 *
 * Two documents, both written by justhodl-fundamentals-history from the SEC company-facts data the warehouse keeps:
 *   data/fundamentals-history.json                       the index: every company held, how deep, the counts
 *   data/warm/fundamentals-history/t/<TICKER>.json.gz    one company: fiscal years and quarters x about forty lines
 * A cell of a company's document is [the value first filed, the day] or, when a later filing changed it,
 * [first filed, the day, the newest value, the day]. The page shows each line either as it stands now (share counts
 * and per-share figures on today's shares) or as it was first filed, by fiscal year or by quarter, and says which
 * figures were changed after they were filed and which quarters were worked out rather than filed.
 *
 * These are the companies' own figures: no score, no advice. Colours are the validated three-series set on this
 * page's surface (#12110c); text never wears a series colour.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHFundamentalsHistory = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var INDEX = "data/fundamentals-history.json", COMPANY = "data/warm/fundamentals-history/t/";
  var INK = ["#c98500", "#3987e5", "#d95926"], GRID = "#2B2820", ZERO = "#4a463a", SURFACE = "#12110C";
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
  var STATEMENTS = [["income", "Income statement"], ["balance", "Balance sheet"], ["cash_flow", "Cash flow"], ["ratios", "What they give together"]];
  var RATIOS = [["revenue_growth_pct", "Revenue growth", "%+"], ["gross_margin_pct", "Gross margin", "%"], ["operating_margin_pct", "Operating margin", "%"],
    ["net_margin_pct", "Net margin", "%"], ["free_cash_flow", "Free cash flow", "money"], ["free_cash_flow_margin_pct", "Free cash flow margin", "%"],
    ["eps_growth_pct", "Earnings per share growth", "%+"], ["return_on_equity_pct", "Return on equity", "%"], ["return_on_assets_pct", "Return on assets", "%"],
    ["net_debt", "Net debt", "money"], ["debt_to_equity", "Debt to equity", "x"], ["interest_cover", "Interest cover", "x"], ["tax_rate_pct", "Tax rate", "%"],
    ["stock_compensation_to_revenue_pct", "Stock compensation to revenue", "%"], ["research_to_revenue_pct", "Research to revenue", "%"],
    ["capex_to_revenue_pct", "Capital spending to revenue", "%"], ["payout_pct", "Dividends to net income", "%"], ["share_count_change_pct", "Share count change", "%+"],
    ["book_value_per_share", "Book value per share", "per"]];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function neg(v) { return v < 0 ? "−" : ""; }
  function group(n, d) { return Math.abs(n).toLocaleString("en-US", { minimumFractionDigits: d || 0, maximumFractionDigits: d || 0 }); }
  function money(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v);
    return neg(v) + "$" + (a >= 1e12 ? (a / 1e12).toFixed(2) + "tn" : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 1 : 2) + "bn" : a >= 1e6 ? (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "m" : group(a));
  }
  function per(v) { return isNum(v) ? neg(v) + "$" + Math.abs(v).toFixed(Math.abs(v) < 0.1 && v !== 0 ? 4 : 2) : "–"; }
  function count(v) { if (!isNum(v)) return "–"; var a = Math.abs(v); return neg(v) + (a >= 1e9 ? (a / 1e9).toFixed(2) + "bn" : a >= 1e6 ? (a / 1e6).toFixed(1) + "m" : group(a)); }
  function pct(v, d) { return isNum(v) ? (v > 0 ? "+" : neg(v)) + Math.abs(v).toFixed(d == null ? 1 : d) + "%" : "–"; }
  function share(v, d) { return isNum(v) ? neg(v) + Math.abs(v).toFixed(d == null ? 1 : d) + "%" : "–"; }
  function times(v) { return isNum(v) ? neg(v) + Math.abs(v).toFixed(Math.abs(v) >= 100 ? 0 : 2) + "×" : "–"; }
  function millions(v) { if (!isNum(v)) return ""; var a = Math.abs(v) / 1e6; return neg(v) + group(a, a >= 100 || a === 0 ? 0 : a >= 1 ? 1 : 2); }
  function day(s) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return x ? Number(x[3]) + " " + MONTHS[Number(x[2]) - 1].slice(0, 3) + " " + x[1] : null; }
  function show(v, unit) { return unit === "money" ? money(v) : unit === "per" ? per(v) : unit === "count" ? count(v) : unit === "%+" ? pct(v) : unit === "x" ? times(v) : share(v); }
  function unitOf(row) { return row.unit === "USD/shares" ? "per" : row.unit === "shares" ? "count" : "money"; }
  function spell(t) { return String(t || "").trim().toUpperCase().replace(/[./]/g, "-").replace(/[^A-Z0-9-]/g, ""); }
  // the company an address asks for: ?ticker=AAPL (as the research desk writes it), or ?t= / ?s=. A long number is a cache-buster some tool added, not a company.
  function wanted(search) {
    var m = null, out = "";
    ["ticker", "t", "s"].forEach(function (k) { if (!out && (m = new RegExp("[?&]" + k + "=([^&#]*)").exec(String(search || "")))) { var v = decodeURIComponent(m[1].replace(/\+/g, " ")); if (!/^\d{6,}$/.test(v)) out = spell(v); } });
    return out;
  }

  // ---- one cell, one line
  function newest(cell) { return cell ? (cell.length === 4 ? cell[2] : cell[0]) : null; }
  function first(cell) { return cell ? cell[0] : null; }
  function restated(cell) { return !!cell && cell.length === 4; }
  function places(doc, axis) { return (axis === "q" ? doc.quarters : doc.years) || []; }
  function column(doc, key, axis, basis) {
    var row = (doc.items || {})[key], n = places(doc, axis).length, out = [];
    if (!row) { for (var i = 0; i < n; i++) out.push(null); return out; }
    if (basis === "first") return row[axis].map(first);
    return row[axis + "a"] ? row[axis + "a"].slice() : row[axis].map(newest);
  }
  function label(doc, axis, i, long) {
    var p = places(doc, axis)[i];
    if (!p) return "";
    if (axis === "q") return long ? "Fiscal " + p.fy + ", quarter " + p.q : "Q" + p.q + " " + String(p.fy).slice(2);
    return long ? "Fiscal " + p.fy : String(p.fy);
  }
  function when(doc, axis, i) {
    var p = places(doc, axis)[i];
    if (!p) return "";
    return (axis === "q" ? "quarter" : "year") + " ended " + day(p.end) + (p.filed ? ", " + (p.comparative ? "known from a filing of " : "filed ") + day(p.filed) : "");
  }
  function ratio(a, b) { return isNum(a) && isNum(b) && b !== 0 ? Math.round(10000 * a / b) / 100 : null; }
  // what the lines give together, on either basis (the bank keeps these for the figures as they stand; as first filed they are worked out here)
  function together(doc, axis, basis) {
    var c = function (k) { return column(doc, k, axis, basis); }, rev = c("revenue"), gp = c("gross_profit"), op = c("operating_income"), ni = c("net_income"),
      ocf = c("operating_cash_flow"), capex = c("capex"), cash = c("cash"), sti = c("short_term_investments");
    return {
      gross: rev.map(function (v, i) { return ratio(gp[i], v); }), operating: rev.map(function (v, i) { return ratio(op[i], v); }), net: rev.map(function (v, i) { return ratio(ni[i], v); }),
      fcf: ocf.map(function (v, i) { return isNum(v) && isNum(capex[i]) ? v - capex[i] : null; }),
      liquid: cash.map(function (v, i) { return isNum(v) ? v + (isNum(sti[i]) ? sti[i] : 0) : null; })
    };
  }

  var CHARTS = {
    revenue: { title: "Revenue", kind: "bars", unit: "money", lines: [["revenue", "Revenue"]] },
    profit: { title: "Net income", kind: "bars", unit: "money", lines: [["net_income", "Net income"]] },
    eps: { title: "Earnings per share, diluted", kind: "bars", unit: "per", lines: [["eps_diluted", "Earnings per share, diluted"]] },
    fcf: { title: "Free cash flow", kind: "bars", unit: "money", made: [["fcf", "Cash from operations less capital spending"]] },
    margins: { title: "Margins", kind: "lines", unit: "%", made: [["gross", "Gross margin"], ["operating", "Operating margin"], ["net", "Net margin"]] },
    shares: { title: "Shares, diluted", kind: "lines", unit: "count", lines: [["shares_diluted", "Weighted shares, diluted"]] },
    balance: { title: "Cash and debt", kind: "lines", unit: "money", made: [["liquid", "Cash and short-term investments"]], lines: [["total_debt", "Total debt"]] },
    returned: { title: "Paid out to shareholders", kind: "lines", unit: "money", lines: [["buybacks", "Shares bought back"], ["dividends_paid", "Dividends paid"]] }
  };
  var MADE_FROM = { fcf: ["operating_cash_flow", "capex"] };
  function chartModel(doc, id, axis, basis) {
    var spec = CHARTS[id];
    if (!spec || !doc) return null;
    var made = together(doc, axis, basis), n = places(doc, axis).length, series = [];
    (spec.made || []).forEach(function (m) {
      var worked = {};                      // a figure made from worked-out figures is itself worked out
      (MADE_FROM[m[0]] || []).forEach(function (k) { (((doc.items || {})[k] || {})[axis + "d"] || []).forEach(function (i) { worked[i] = true; }); });
      series.push({ key: m[0], name: m[1], values: made[m[0]], cells: null, worked: worked });
    });
    (spec.lines || []).forEach(function (l) {
      var row = (doc.items || {})[l[0]], worked = {};
      ((row || {})[axis + "d"] || []).forEach(function (i) { worked[i] = true; });
      series.push({ key: l[0], name: l[1], values: column(doc, l[0], axis, basis), cells: row ? row[axis] : null, worked: worked });
    });
    series = series.filter(function (s) { return s.values.some(isNum); });
    if (!series.length) return null;
    var lo = n, hi = -1;
    series.forEach(function (s) { s.values.forEach(function (v, i) { if (isNum(v)) { if (i < lo) lo = i; if (i > hi) hi = i; } }); });
    if (hi - lo < 1) return null;
    var at = [];
    for (var i = lo; i <= hi; i++) at.push(i);
    return { id: id, title: spec.title, kind: spec.kind, unit: spec.unit, axis: axis, basis: basis, at: at,
      labels: at.map(function (i) { return label(doc, axis, i); }), long: at.map(function (i) { return label(doc, axis, i, true); }), when: at.map(function (i) { return when(doc, axis, i); }),
      firstOfYear: at.map(function (i) { return axis === "y" || places(doc, axis)[i].q === 1; }), years: at.map(function (i) { return places(doc, axis)[i].fy; }),
      series: series.map(function (s, k) {
        return { key: s.key, name: s.name, ink: INK[k], values: at.map(function (i) { return isNum(s.values[i]) ? s.values[i] : null; }),
          cells: at.map(function (i) { return s.cells ? s.cells[i] : null; }), worked: at.map(function (i) { return !!s.worked[i]; }) };
      }) };
  }
  function scale(values, zero) {
    var lo = Infinity, hi = -Infinity;
    values.forEach(function (v) { if (isNum(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } });
    if (lo === Infinity) return null;
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    var pad = ((hi - lo) || Math.abs(hi) || 1) * 0.08;
    return [zero && lo === 0 ? 0 : lo - pad, zero && hi === 0 ? 0 : hi + pad];
  }
  function ticks(lo, hi) {
    var span = hi - lo, step = Math.pow(10, Math.floor(Math.log(span / 4) / Math.LN10)), out = [];
    [5, 2, 1].forEach(function (k) { if (span / (step * k) >= 3 && !out.length) step = step * k; });
    for (var v = Math.ceil(lo / step - 1e-9) * step; v <= hi + step * 1e-9; v += step) out.push(Math.abs(v) < step * 1e-9 ? 0 : v);
    return out;
  }
  function axisText(v, unit, top) {
    if (unit === "%") return share(v, 0);
    if (unit === "per") return neg(v) + "$" + Math.abs(v).toFixed(top < 1 ? 2 : top < 20 ? 1 : 0);
    var k = top >= 1e12 ? [1e12, "tn"] : top >= 1e9 ? [1e9, "bn"] : top >= 1e6 ? [1e6, "m"] : top >= 1e3 ? [1e3, "k"] : [1, ""], d = top / k[0] < 10 ? 1 : 0;
    return neg(v) + (unit === "money" ? "$" : "") + (Math.abs(v) / k[0]).toFixed(d) + k[1];
  }
  // the drawing is as wide, in its own units, as the box it sits in on the screen: a figure is the same size on a desk and on a phone
  function chartSvg(model, width) {
    if (!model) return "";
    var bars = model.kind === "bars", all = [].concat.apply([], model.series.map(function (s) { return s.values; })), sc = scale(all, bars || model.unit === "money" || model.unit === "count");
    if (!sc) return "";
    var w = Math.max(300, Math.min(1000, Math.round(width || 640))), narrow = w < 480, h = narrow ? 230 : 250, l = 58, r = bars ? 14 : (narrow ? 86 : 104), t = 14, b = 28,
      n = model.labels.length, lo = sc[0], hi = sc[1], top = Math.max(Math.abs(lo), Math.abs(hi)), step = (w - l - r) / n;
    function X(i) { return bars ? l + step * (i + 0.5) : l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    var out = ['<svg class="fh-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(model.title + (model.axis === "q" ? ", quarter by quarter" : ", fiscal year by fiscal year")) +
      '" data-fh-chart="' + esc(model.id) + '" data-w="' + w + '" data-l="' + l + '" data-r="' + r + '" data-n="' + n + '" data-mode="' + (bars ? "band" : "point") + '">'];
    ticks(lo, hi).forEach(function (v) {
      out.push('<line x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + (v === 0 ? ZERO : GRID) + '" stroke-width="1"/>');
      out.push('<text class="fh-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(axisText(v, model.unit, top)) + "</text>");
    });
    var perYear = model.axis === "q" ? step * 4 : (bars ? step : (w - l - r) / Math.max(1, n - 1)), every = Math.max(1, Math.ceil(34 / Math.max(1, perYear))), seen = -1;
    model.labels.forEach(function (text, i) {
      if (!model.firstOfYear[i]) return;
      seen += 1;
      if ((n - 1 - i) % (every * (model.axis === "q" ? 4 : 1)) !== 0 && model.axis === "y") return;
      if (model.axis === "q" && seen % every !== 0) return;
      out.push('<text class="fh-ax" x="' + X(i).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle">' + esc(perYear >= 34 || every > 1 ? String(model.years[i]) : String(model.years[i]).slice(2)) + "</text>");
    });
    if (bars) {
      var s = model.series[0], bw = Math.max(2, Math.min(30, step - 2)), y0 = Y(0), rad = Math.min(4, bw / 2);
      s.values.forEach(function (v, i) {
        if (!isNum(v)) return;
        var y = Y(v), x = X(i) - bw / 2, top2 = Math.min(y, y0), hgt = Math.max(1, Math.abs(y - y0)), rr = Math.min(rad, hgt);
        // a bar is rounded at its data end and square on the baseline
        var d = v >= 0
          ? "M" + x.toFixed(1) + "," + (top2 + hgt).toFixed(1) + "V" + (top2 + rr).toFixed(1) + "Q" + x.toFixed(1) + "," + top2.toFixed(1) + " " + (x + rr).toFixed(1) + "," + top2.toFixed(1) + "H" + (x + bw - rr).toFixed(1) + "Q" + (x + bw).toFixed(1) + "," + top2.toFixed(1) + " " + (x + bw).toFixed(1) + "," + (top2 + rr).toFixed(1) + "V" + (top2 + hgt).toFixed(1) + "Z"
          : "M" + x.toFixed(1) + "," + top2.toFixed(1) + "V" + (top2 + hgt - rr).toFixed(1) + "Q" + x.toFixed(1) + "," + (top2 + hgt).toFixed(1) + " " + (x + rr).toFixed(1) + "," + (top2 + hgt).toFixed(1) + "H" + (x + bw - rr).toFixed(1) + "Q" + (x + bw).toFixed(1) + "," + (top2 + hgt).toFixed(1) + " " + (x + bw).toFixed(1) + "," + (top2 + hgt - rr).toFixed(1) + "V" + top2.toFixed(1) + "Z";
        out.push('<path class="fh-bar' + (s.worked[i] ? " fh-worked" : "") + '" d="' + d + '" fill="' + s.ink + '"' + (s.worked[i] ? ' fill-opacity="0.55"' : "") + "/>");
      });
    } else {
      var ends = [];
      model.series.forEach(function (s2, k) {
        var runs = [], run = [];
        s2.values.forEach(function (v, i) { if (isNum(v)) run.push([X(i), Y(v)]); else if (run.length) { runs.push(run); run = []; } });
        if (run.length) runs.push(run);
        runs.forEach(function (p) {
          if (p.length === 1) out.push('<circle class="fh-lone" cx="' + p[0][0].toFixed(1) + '" cy="' + p[0][1].toFixed(1) + '" r="4" fill="' + s2.ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
          else out.push('<polyline fill="none" stroke="' + s2.ink + '" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" points="' + p.map(function (q) { return q[0].toFixed(1) + "," + q[1].toFixed(1); }).join(" ") + '"/>');
        });
        for (var i = s2.values.length - 1; i >= 0; i--) if (isNum(s2.values[i])) { ends.push([k, i, s2.values[i]]); break; }
      });
      ends.sort(function (a, b2) { return Y(a[2]) - Y(b2[2]); });
      var lastY = -99;
      ends.forEach(function (e) {
        var y = Math.max(Y(e[2]) + 4, lastY + 14), dot = model.series.length > 1; lastY = y;
        out.push('<circle cx="' + X(e[1]).toFixed(1) + '" cy="' + Y(e[2]).toFixed(1) + '" r="4" fill="' + model.series[e[0]].ink + '" stroke="' + SURFACE + '" stroke-width="2"/>');
        if (dot) out.push('<circle class="fh-key" cx="' + (w - r + 12) + '" cy="' + (y - 4).toFixed(1) + '" r="3" fill="' + model.series[e[0]].ink + '"/>');
        out.push('<text class="fh-val" x="' + (w - r + (dot ? 20 : 9)) + '" y="' + y.toFixed(1) + '">' + esc(show(e[2], model.unit)) + "</text>");
      });
    }
    out.push('<line class="fh-cross" x1="0" x2="0" y1="' + t + '" y2="' + (h - b) + '" stroke="#8a836f" stroke-width="1" visibility="hidden"/>');
    var legend = model.series.length > 1 ? '<div class="fh-legend">' + model.series.map(function (s3) { return '<span><i style="background:' + s3.ink + '"></i>' + esc(s3.name) + "</span>"; }).join("") + "</div>" : "";
    return legend + out.join("") + "</svg>" + '<div class="fh-tip" data-fh-tip="' + esc(model.id) + '">' + tipText(model, model.labels.length - 1) + "</div>";
  }
  function changed(cell, unit) {
    return restated(cell) ? "first filed " + show(cell[0], unit) + " on " + day(cell[1]) + ", changed to " + show(cell[2], unit) + " by a filing of " + day(cell[3]) : "";
  }
  function tipText(model, i) {
    if (!model || i < 0 || i >= model.labels.length) return "";
    var notes = [];
    var body = model.series.map(function (s) {
      var c = s.cells ? s.cells[i] : null;
      if (s.worked[i]) notes.push(s.name + ": worked out from other filed figures, not filed on its own");
      if (restated(c)) notes.push(s.name + ": " + changed(c, model.unit));
      if (model.basis !== "first" && c && isNum(s.values[i]) && Math.abs(newest(c) - s.values[i]) > 1e-9 * Math.max(1, Math.abs(newest(c))))
        notes.push(s.name + ": " + (restated(c) ? "" : "filed as " + show(c[0], model.unit) + ", ") + show(s.values[i], model.unit) + " on today's shares");
      return '<span><i style="background:' + s.ink + '"></i>' + esc(s.name) + " <b>" + esc(isNum(s.values[i]) ? show(s.values[i], model.unit) : "not filed") + "</b></span>";
    }).join("");
    return "<b>" + esc(model.long[i]) + "</b> <span>" + esc(model.when[i]) + "</span> " + body + (notes.length ? '<span class="fh-tipnote">' + esc(notes.join(" · ")) + "</span>" : "");
  }

  // ---- the glance
  function lastIndex(col) { for (var i = col.length - 1; i >= 0; i--) if (isNum(col[i])) return i; return -1; }
  function splitText(e) { return e.ratio >= 1 ? (Math.round(e.ratio * 100) / 100) + " for 1" : "1 for " + Math.round(1 / e.ratio); }
  function tiles(doc) {
    var d = doc.depth || {}, m = (doc.metrics || {}).y || {}, yrs = doc.years || [], last = yrs[yrs.length - 1] || {}, out = [];
    var pick = function (k) { var c = column(doc, k, "y", "now"); return c[c.length - 1]; }, met = function (k) { var c = m[k] || []; return c[c.length - 1]; };
    out.push({ id: "depth", label: "Fiscal years held", value: String(d.years), sub: "fiscal " + d.first_fy + " to fiscal " + d.last_fy + " · " + d.quarters + " quarters" });
    out.push({ id: "newest", label: "Newest year", value: "Fiscal " + last.fy, sub: "ended " + day(last.end) + (last.filed ? " · filed " + day(last.filed) : "") + (d.last_end && d.last_end > last.end ? " · newest quarter ended " + day(d.last_end) : "") });
    if (isNum(pick("revenue"))) out.push({ id: "revenue", label: "Revenue", value: money(pick("revenue")), sub: isNum(met("revenue_growth_pct")) ? pct(met("revenue_growth_pct")) + " on the year before" : "fiscal " + last.fy });
    if (isNum(pick("net_income"))) out.push({ id: "profit", label: "Net income", value: money(pick("net_income")), sub: isNum(met("net_margin_pct")) ? share(met("net_margin_pct")) + " of revenue" : "fiscal " + last.fy });
    if (isNum(pick("eps_diluted"))) out.push({ id: "eps", label: "Earnings per share, diluted", value: per(pick("eps_diluted")), sub: isNum(met("eps_growth_pct")) ? pct(met("eps_growth_pct")) + " on the year before" : "fiscal " + last.fy });
    if (isNum(met("free_cash_flow"))) out.push({ id: "fcf", label: "Free cash flow", value: money(met("free_cash_flow")), sub: isNum(met("free_cash_flow_margin_pct")) ? share(met("free_cash_flow_margin_pct")) + " of revenue" : "cash from operations less capital spending" });
    out.push({ id: "restated", label: "Changed after filing", value: d.cells ? share(100 * d.restated / d.cells) : "–", sub: group(d.restated || 0) + " of " + group(d.cells || 0) + " figures were stated differently by a later filing" });
    var sp = doc.splits || [];
    out.push({ id: "splits", label: "Share splits", value: String(sp.length), sub: sp.length ? sp.map(function (e) { return splitText(e) + " (" + String(e.by).slice(0, 4) + ")"; }).join(" · ") : "none seen in its filings" });
    return out;
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) {
      return '<div class="fh-tile" data-fh-tile="' + esc(t.id) + '"><div class="fh-tl">' + esc(t.label) + '</div><div class="fh-tv">' + esc(t.value) + '</div><div class="fh-ts">' + esc(t.sub) + "</div></div>";
    }).join("");
  }
  function statusHtml(doc) {
    if (!doc) return "";
    var d = doc.depth || {};
    return "<b>" + esc(doc.ticker) + "</b>" + (doc.name ? " · " + esc(doc.name) : "") + " · fiscal years end " + esc(monthDay(doc.fiscal_year_ends)) + " · newest filing read " + esc(day(d.last_filed) || "–") +
      " · built " + esc(day(doc.generated_at) || "–") + " from " + esc(doc.source || "its SEC filings");
  }
  function monthDay(md) { var x = /^(\d{2})-(\d{2})$/.exec(String(md || "")); return x ? "around " + Number(x[2]) + " " + MONTHS[Number(x[1]) - 1] : "–"; }

  // ---- the statements
  function statementRows(doc, statement, axis, basis) {
    if (statement === "ratios") {
      var m = (doc.metrics || {})[axis] || {}, made = together(doc, axis, basis), n = places(doc, axis).length;
      return RATIOS.filter(function (r) { return m[r[0]]; }).map(function (r) {
        var values = m[r[0]];
        if (basis === "first") {           // as first filed, only what the page works out itself is shown; the rest are the bank's, on the figures as they stand
          values = r[0] === "gross_margin_pct" ? made.gross : r[0] === "operating_margin_pct" ? made.operating : r[0] === "net_margin_pct" ? made.net : r[0] === "free_cash_flow" ? made.fcf : null;
        }
        return values ? { key: r[0], label: r[1], unit: r[2], values: values.slice(0, n), cells: null, worked: {} } : null;
      }).filter(Boolean);
    }
    return Object.keys(doc.items || {}).filter(function (k) { return doc.items[k].statement === statement; }).map(function (k) {
      var row = doc.items[k], worked = {};
      (row[axis + "d"] || []).forEach(function (i) { worked[i] = true; });
      return { key: k, label: row.label, unit: unitOf(row), values: column(doc, k, axis, basis), cells: row[axis], worked: worked };
    });
  }
  function cellText(v, unit) { return !isNum(v) ? "" : unit === "money" ? millions(v) : unit === "count" ? millions(v) : unit === "per" ? neg(v) + Math.abs(v).toFixed(Math.abs(v) < 0.1 && v !== 0 ? 4 : 2) : unit === "%+" ? pct(v) : unit === "x" ? times(v) : share(v); }
  function statementHtml(doc, statement, axis, basis, most) {
    var rows = statementRows(doc, statement, axis, basis), all = places(doc, axis), from = most && all.length > most ? all.length - most : 0, at = [];
    for (var i = from; i < all.length; i++) at.push(i);
    if (!rows.length) return '<p class="fh-note">Nothing of this statement is filed under the tags read.</p>';
    var head = '<tr><th class="l fh-stick">Line</th>' +
      at.map(function (i) { return '<th title="' + esc(when(doc, axis, i)) + '">' + esc(label(doc, axis, i)) + "</th>"; }).join("") + "</tr>";
    var body = rows.map(function (r) {
      return '<tr data-fh-line="' + esc(r.key) + '"><td class="l fh-stick">' + esc(r.label) + (r.unit === "money" || r.unit === "count" ? "" : ' <span class="fh-unit">' + esc(r.unit === "per" ? "$" : r.unit === "x" ? "×" : "%") + "</span>") + "</td>" +
        at.map(function (i) {
          var c = r.cells ? r.cells[i] : null, v = r.values[i], cls = [], tip = [];
          if (restated(c)) { cls.push("fh-re"); tip.push(changed(c, r.unit)); }
          if (r.worked[i]) { cls.push("fh-wo"); tip.push("worked out from other filed figures, not filed on its own"); }
          if (c && !restated(c)) tip.push("filed " + day(c[1]));
          return "<td" + (cls.length ? ' class="' + cls.join(" ") + '"' : "") + (tip.length ? ' title="' + esc(tip.join("; ")) + '"' : "") + ">" + esc(cellText(v, r.unit)) + "</td>";
        }).join("") + "</tr>";
    }).join("");
    return '<table class="fh-table"><thead>' + head + "</thead><tbody>" + body + "</tbody></table>";
  }

  // ---- what changed after it was filed
  function splitFactor(doc, from, to) {
    var f = 1;
    (doc.splits || []).forEach(function (e) { if (e.by > from && e.by <= to) f *= e.ratio; });
    return f;
  }
  function changes(doc, axis) {
    var out = [], bySplit = 0;
    Object.keys(doc.items || {}).forEach(function (k) {
      var row = doc.items[k], unit = unitOf(row);
      row[axis].forEach(function (c, i) {
        if (!restated(c)) return;
        if (unit !== "money") {
          var f = splitFactor(doc, c[1], c[3]), want = unit === "per" ? c[0] / f : c[0] * f;
          if (f !== 1 && c[2] !== 0 && Math.abs(want / c[2] - 1) <= 0.02) { bySplit += 1; return; }
        }
        out.push({ key: k, label: row.label, unit: unit, at: i, period: label(doc, axis, i, true), first: c[0], firstDay: c[1], now: c[2], nowDay: c[3],
          pct: c[0] !== 0 ? Math.round(1000 * (c[2] / c[0] - 1)) / 10 : null });
      });
    });
    out.sort(function (a, b) { return Math.abs(isNum(b.pct) ? b.pct : 1e9) - Math.abs(isNum(a.pct) ? a.pct : 1e9) || b.at - a.at; });
    return { rows: out, bySplit: bySplit };
  }
  function changesHtml(doc, axis, most) {
    var got = changes(doc, axis), rows = most ? got.rows.slice(0, most) : got.rows;
    if (!got.rows.length) return '<p class="fh-note">No ' + (axis === "q" ? "quarter" : "fiscal year") + " figure was stated differently by a later filing" + (got.bySplit ? " (apart from " + got.bySplit + " restated only for a share split)" : "") + ".</p>";
    return '<table class="fh-table"><thead><tr><th class="l">Line</th><th class="l">Period</th><th>First filed</th><th class="l">on</th><th>As it stands</th><th class="l">by a filing of</th><th>Change</th></tr></thead><tbody>' +
      rows.map(function (r) {
        return "<tr><td class=\"l\">" + esc(r.label) + '</td><td class="l">' + esc(r.period) + "</td><td>" + esc(show(r.first, r.unit)) + '</td><td class="l">' + esc(day(r.firstDay)) + "</td><td>" + esc(show(r.now, r.unit)) +
          '</td><td class="l">' + esc(day(r.nowDay)) + "</td><td>" + esc(pct(r.pct)) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  // ---- tags and splits
  function tagRows(doc) {
    var yrs = doc.years || [], lastFy = yrs.length ? yrs[yrs.length - 1].fy : null;
    return Object.keys(doc.items || {}).map(function (k) {
      var row = doc.items[k], tags = row.tags || [];
      return { key: k, label: row.label, changes: Math.max(0, tags.length - 1), worked: !tags.length,
        text: tags.length ? tags.map(function (t, i) { var until = i + 1 < tags.length ? tags[i + 1][0] - 1 : lastFy; return (t[0] === until ? t[0] : t[0] + "–" + until) + " " + t[1]; }).join(" · ") : "worked out from other lines" };
    });
  }
  function tagsHtml(doc, whole) {
    var rows = tagRows(doc), moved = rows.filter(function (r) { return r.changes > 0; }), shown = whole ? rows : moved;
    var splits = (doc.splits || []).map(function (e) {
      return "<li><b>" + esc(splitText(e)) + "</b> between the filings of " + esc(day(e.after)) + " and " + esc(day(e.by)) + " · the share count was restated in " + e.periods + " periods and earnings per share moved the other way in " + e.backed_by_eps + "</li>";
    }).join("");
    return (splits ? '<ul class="fh-rules">' + splits + "</ul>" : '<p class="fh-note">No share split is seen in its filings.</p>') +
      (shown.length ? '<div class="fh-scroll"><table class="fh-table fh-tags"><thead><tr><th class="l">Line</th><th class="l">The company\'s own tag, by fiscal year</th></tr></thead><tbody>' +
        shown.map(function (r) { return '<tr><td class="l">' + esc(r.label) + '</td><td class="l fh-wrap">' + esc(r.text) + "</td></tr>"; }).join("") + "</tbody></table></div>"
        : '<p class="fh-note">Every line is read from one tag in every year.</p>');
  }

  // ---- every company
  function indexRows(index, filter) {
    var rows = (index || {}).rows || [], q = String(filter || "").trim().toUpperCase();
    if (q) rows = rows.filter(function (r) { return String(r[0]).indexOf(q) === 0 || String(r[1]).toUpperCase().indexOf(q) >= 0; });
    return rows.slice().sort(function (a, b) { return (q && (b[0] === q) - (a[0] === q)) || b[4] - a[4] || (a[0] < b[0] ? -1 : 1); });
  }
  function indexHtml(index, filter, most) {
    var rows = indexRows(index, filter), shown = most ? rows.slice(0, most) : rows;
    if (!rows.length) return '<p class="fh-note">No company held matches that.</p>';
    return '<table class="fh-table"><thead><tr><th class="l">Ticker</th><th class="l">Company</th><th>Fiscal years</th><th>From</th><th>To</th><th>Quarters</th><th>Newest period</th><th>Newest filing</th><th>Changed after filing</th><th>Splits</th></tr></thead><tbody>' +
      shown.map(function (r) {
        return '<tr><td class="l"><a href="?ticker=' + encodeURIComponent(r[0]) + '" data-fh-open="' + esc(r[0]) + '">' + esc(r[0]) + '</a></td><td class="l">' + esc(r[1]) + "</td><td>" + r[4] + "</td><td>" + r[2] + "</td><td>" + r[3] + "</td><td>" + r[5] +
          "</td><td>" + esc(day(r[6]) || "") + "</td><td>" + esc(day(r[7]) || "") + "</td><td>" + group(r[8]) + "</td><td>" + (r[9] || "") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function indexTiles(index) {
    var c = (index || {}).counts || {}, d = ((index || {}).depth || {}).companies_by_years_held || {};
    return [
      { id: "companies", label: "Companies held", value: group(c.companies || 0), sub: group(c.without_a_history || 0) + " filers have none (foreign filers, funds)" },
      { id: "years", label: "Fiscal years", value: group(c.fiscal_years || 0), sub: group(c.quarters || 0) + " quarters" },
      { id: "deep", label: "With 15 years or more", value: group(d["15 years or more"] || 0), sub: group(d["10 to 14 years"] || 0) + " with 10 to 14 · " + group(d["5 to 9 years"] || 0) + " with 5 to 9" },
      { id: "restated", label: "Figures changed after filing", value: group(c.restated_cells || 0), sub: group(c.companies_with_a_split || 0) + " companies with a share split" }
    ];
  }
  function sourcesHtml(index) {
    var out = ['<ul class="fh-rules">',
      "<li><b>Whose figures:</b> each company's own, as it filed them with the U.S. Securities and Exchange Commission in its 10-K and 10-Q reports. The SEC publishes them as data; " +
      'they are public domain. <a href="https://www.sec.gov/edgar" rel="noopener" target="_blank">The SEC\'s data</a></li>',
      "<li><b>As first filed and as it stands:</b> a company often states an old period again in a later report, sometimes differently. Both are kept: the figure first filed with its day, and the newest one. A test of a rule on the past should use the first; a look at the trend, the newest.</li>",
      "<li><b>Worked out, not filed:</b> a fourth quarter is seldom filed on its own, and cash flow is filed for the year so far. Those quarters are the year so far less the quarter before; they are marked in the tables (~) and drawn lighter in the charts.</li>",
      "<li><b>Shares:</b> where a split is seen in the filings, share counts and per-share figures are also put on today's shares, so twenty years read on one footing.</li>"];
    ((index || {}).notes || []).forEach(function (n) { out.push("<li>" + esc(n) + "</li>"); });
    out.push("</ul>");
    var score = (index || {}).beside_the_paid_source;
    if (score && score.lines && Object.keys(score.lines).length) {
      out.push('<p class="fh-note">Held against the paid statements source for the years it has (' + esc((score.years_of_the_paid_source || []).join(", ")) + "): " + group(score.company_years || 0) + " company-years of " + group(score.companies || 0) + " companies, " + esc(day(score.as_of) || "") + ".</p>");
      out.push('<div class="fh-scroll"><table class="fh-table"><thead><tr><th class="l">Line</th><th>Company-years</th><th>Within 1%</th><th>Within 5%</th><th>Within 10%</th><th>Middle difference</th></tr></thead><tbody>' +
        Object.keys(score.lines).map(function (k) {
          var s = score.lines[k], lab = ((index.lines || []).filter(function (l) { return l.key === k; })[0] || {}).label || k;
          return '<tr><td class="l">' + esc(lab) + "</td><td>" + group(s.n) + "</td><td>" + share(100 * s.within_1 / s.n, 0) + "</td><td>" + share(100 * s.within_5 / s.n, 0) + "</td><td>" + share(100 * s.within_10 / s.n, 0) + "</td><td>" + share(s.median, 2) + "</td></tr>";
        }).join("") + "</tbody></table></div>");
    }
    return out.join("");
  }

  // ---- the page
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); }, D = null, I = null, models = {};
    var S = { axis: "y", basis: "now", statement: "income", wholeQuarters: false, wholeChanges: false, wholeTags: false, wholeIndex: false, filter: "" };
    function unpack(buf) {
      var bytes = new Uint8Array(buf);
      if (bytes.length > 2 && bytes[0] === 0x1f && bytes[1] === 0x8b && win.DecompressionStream) {
        return new win.Response(new win.Blob([bytes]).stream().pipeThrough(new win.DecompressionStream("gzip"))).text().then(JSON.parse);
      }
      return Promise.resolve(JSON.parse(new win.TextDecoder("utf-8").decode(bytes)));
    }
    function get(path) {
      var one = function (base) { return win.fetch(base + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.arrayBuffer(); }).then(unpack); };
      return one("/").catch(function (e) { if (/status 4/.test(String(e && e.message))) throw e; return one("https://justhodl.ai/"); });
    }
    function wide(el) { return Math.floor(el.clientWidth || 640); }
    function press(attr, value) { Array.prototype.forEach.call(doc.querySelectorAll("[" + attr + "]"), function (b) { b.setAttribute("aria-pressed", String(b.getAttribute(attr) === value)); }); }
    function charts() {
      models = {};
      Object.keys(CHARTS).forEach(function (id) {
        var host = $("fh-c-" + id);
        if (!host) return;
        models[id] = chartModel(D, id, S.axis, S.basis);
        host.innerHTML = chartSvg(models[id], wide(host));
        try {
          var mo = models[id], pl = places(D, S.axis);
          if (mo && mo.at.length >= 6) (win.__jhcmQ = win.__jhcmQ || []).push([host, { x: mo.at.map(function (i) { var p = pl[i] || {}; return S.axis === "q" ? p.fy + "-Q" + p.q : String(p.fy); }), series: mo.series.map(function (sr) { return sr.values; }), names: mo.series.map(function (sr) { return sr.name; }), colors: mo.series.map(function (sr) { return sr.ink; }), label: mo.title }]);
        } catch (e) {}
        host.parentNode.style.display = models[id] ? "" : "none";
      });
    }
    function tables() {
      var most = S.axis === "q" && !S.wholeQuarters ? 12 : 0, n = places(D, S.axis).length;
      $("fh-statement").innerHTML = statementHtml(D, S.statement, S.axis, S.basis, most);
      $("fh-statement-count").textContent = (most && n > most ? "the newest " + most + " of " + n + " quarters" : n + (S.axis === "q" ? " quarters" : " fiscal years")) + " · " + (S.basis === "first" ? "as first filed" : "as they stand now") +
        " · " + (S.statement === "ratios" ? "percent, times or dollars as marked" : "millions of dollars; per share in dollars; shares in millions");
      $("fh-statement-open").style.display = S.axis === "q" && n > 12 ? "" : "none";
      $("fh-statement-open").textContent = S.wholeQuarters ? "Show the newest 12 quarters" : "Open the whole history";
      var box = $("fh-statement"); box.scrollLeft = box.scrollWidth;
      var got = changes(D, S.axis);
      $("fh-changes").innerHTML = changesHtml(D, S.axis, S.wholeChanges ? 0 : 12);
      $("fh-changes-count").textContent = got.rows.length + (S.axis === "q" ? " quarter" : " fiscal year") + " figures stated differently by a later filing" + (got.bySplit ? " · " + got.bySplit + " more restated only for a share split" : "") + " · largest change first";
      $("fh-changes-open").style.display = got.rows.length > 12 ? "" : "none";
      $("fh-changes-open").textContent = S.wholeChanges ? "Show the 12 largest" : "Open the whole list";
      $("fh-tags").innerHTML = tagsHtml(D, S.wholeTags);
      $("fh-tags-open").textContent = S.wholeTags ? "Show only the lines whose tag changed" : "Open every line";
    }
    function company() {
      if (!D) return;
      $("fh-status").innerHTML = statusHtml(D);
      $("fh-tiles").innerHTML = tilesHtml(D);
      press("data-fh-axis", S.axis); press("data-fh-basis", S.basis); press("data-fh-statement", S.statement);
      charts(); tables();
      doc.title = D.ticker + " · Fundamentals History · JustHodl.AI";
    }
    function all() {
      if (!I) return;
      $("fh-index-tiles").innerHTML = indexTiles(I).map(function (t) { return '<div class="fh-tile" data-fh-tile="i-' + esc(t.id) + '"><div class="fh-tl">' + esc(t.label) + '</div><div class="fh-tv">' + esc(t.value) + '</div><div class="fh-ts">' + esc(t.sub) + "</div></div>"; }).join("");
      var rows = indexRows(I, S.filter), most = S.wholeIndex ? 0 : 40;
      $("fh-index").innerHTML = indexHtml(I, S.filter, most);
      $("fh-index-count").textContent = (most && rows.length > most ? "the " + most + " deepest of " : "") + group(rows.length) + " companies" + (S.filter ? ' matching "' + S.filter + '"' : "");
      $("fh-index-open").style.display = rows.length > 40 ? "" : "none";
      $("fh-index-open").textContent = S.wholeIndex ? "Show the 40 deepest" : "Open the whole list";
      $("fh-sources").innerHTML = sourcesHtml(I);
      var list = $("fh-tickers");
      if (list && !list.childNodes.length) list.innerHTML = (I.rows || []).slice(0, 8000).map(function (r) { return '<option value="' + esc(r[0]) + '">' + esc(r[1]) + "</option>"; }).join("");
    }
    function open(ticker, push) {
      var t = spell(ticker);
      if (!t) return Promise.resolve(null);
      $("fh-ticker").value = t;
      $("fh-status").innerHTML = "Reading " + esc(t) + "…";
      if (push && win.history && win.history.pushState) win.history.pushState(null, "", "?ticker=" + encodeURIComponent(t));
      return get(COMPANY + encodeURIComponent(t) + ".json.gz").then(function (d) {
        if (!d || !d.years || !d.items) throw new Error("not a history");
        D = d; doc.body.setAttribute("data-fh-ticker", t); company(); return d;
      }).catch(function () {
        D = null; doc.body.setAttribute("data-fh-ticker", "");
        $("fh-status").innerHTML = '<span class="fh-warn">No history is held for <b>' + esc(t) + "</b>.</span> A company has one when it files 10-K and 10-Q reports with the SEC in US dollars; a foreign filer, a fund or a ticker listed only lately has none. Pick one from the list of companies below.";
        ["fh-tiles", "fh-statement", "fh-changes", "fh-tags"].forEach(function (id) { $(id).innerHTML = ""; });
        Object.keys(CHARTS).forEach(function (id) { var h = $("fh-c-" + id); if (h) { h.innerHTML = ""; h.parentNode.style.display = "none"; } });
        return null;
      });
    }
    function hover(ev) {
      var svg = ev.target && ev.target.closest ? ev.target.closest("[data-fh-chart]") : null;
      if (!svg) return;
      var id = svg.getAttribute("data-fh-chart"), m = models[id], box = svg.getBoundingClientRect();
      if (!m || !box.width) return;
      var w = Number(svg.getAttribute("data-w")), l = Number(svg.getAttribute("data-l")), r = Number(svg.getAttribute("data-r")), n = Number(svg.getAttribute("data-n")), band = svg.getAttribute("data-mode") === "band";
      var x = (ev.clientX - box.left) * w / box.width, i = band ? Math.floor((x - l) / ((w - l - r) / n)) : Math.round((x - l) / ((w - l - r) / Math.max(1, n - 1)));
      i = Math.max(0, Math.min(n - 1, i));
      var cx = band ? l + (w - l - r) / n * (i + 0.5) : l + (w - l - r) * (n > 1 ? i / (n - 1) : 0.5), cross = svg.querySelector(".fh-cross");
      if (cross) { cross.setAttribute("x1", cx.toFixed(1)); cross.setAttribute("x2", cx.toFixed(1)); cross.setAttribute("visibility", "visible"); }
      var tip = doc.querySelector('[data-fh-tip="' + id + '"]');
      if (tip) tip.innerHTML = tipText(m, i);
    }
    doc.addEventListener("mousemove", hover);
    doc.addEventListener("touchstart", function (ev) { if (ev.touches && ev.touches[0]) hover({ target: ev.target, clientX: ev.touches[0].clientX }); }, { passive: true });
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    win.addEventListener("popstate", function () { open(wanted(win.location.search) || "AAPL", false); });
    doc.addEventListener("click", function (ev) {
      var el = ev.target && ev.target.closest ? ev.target.closest("[data-fh-axis],[data-fh-basis],[data-fh-statement],[data-fh-open],[data-fh-pick],#fh-statement-open,#fh-changes-open,#fh-tags-open,#fh-index-open") : null;
      if (!el) return;
      if (el.hasAttribute("data-fh-open") || el.hasAttribute("data-fh-pick")) {
        ev.preventDefault();
        open(el.getAttribute("data-fh-open") || el.getAttribute("data-fh-pick"), true).then(function () { var top = $("fh-host"); if (top && top.scrollIntoView) top.scrollIntoView(); });
        return;
      }
      if (el.id === "fh-index-open") { S.wholeIndex = !S.wholeIndex; all(); return; }
      if (!D) return;
      if (el.hasAttribute("data-fh-axis")) S.axis = el.getAttribute("data-fh-axis");
      else if (el.hasAttribute("data-fh-basis")) S.basis = el.getAttribute("data-fh-basis");
      else if (el.hasAttribute("data-fh-statement")) S.statement = el.getAttribute("data-fh-statement");
      else if (el.id === "fh-statement-open") S.wholeQuarters = !S.wholeQuarters;
      else if (el.id === "fh-changes-open") S.wholeChanges = !S.wholeChanges;
      else if (el.id === "fh-tags-open") S.wholeTags = !S.wholeTags;
      company();
    });
    var form = $("fh-form");
    if (form) form.addEventListener("submit", function (ev) { ev.preventDefault(); open($("fh-ticker").value, true); });
    var filter = $("fh-filter");
    if (filter) filter.addEventListener("input", function () { S.filter = filter.value; S.wholeIndex = false; all(); });
    var first = wanted(win.location.search) || "AAPL";
    get(INDEX).then(function (i) { I = i; all(); }).catch(function () { $("fh-index").innerHTML = '<p class="fh-note fh-warn">The list of companies could not be read.</p>'; });
    return open(first, false);
  }

  return { INDEX: INDEX, COMPANY: COMPANY, INK: INK, CHARTS: CHARTS, STATEMENTS: STATEMENTS, esc: esc, money: money, per: per, count: count, pct: pct, share: share, times: times, millions: millions, day: day,
    spell: spell, wanted: wanted, newest: newest, first: first, restated: restated, column: column, label: label, when: when, together: together, chartModel: chartModel, chartSvg: chartSvg, tipText: tipText,
    tiles: tiles, tilesHtml: tilesHtml, statusHtml: statusHtml, statementRows: statementRows, statementHtml: statementHtml, changes: changes, changesHtml: changesHtml, tagRows: tagRows, tagsHtml: tagsHtml,
    indexRows: indexRows, indexHtml: indexHtml, indexTiles: indexTiles, sourcesHtml: sourcesHtml, splitText: splitText, mount: mount };
});
