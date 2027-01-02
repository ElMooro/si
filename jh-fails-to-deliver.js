/* jh-fails-to-deliver.js - the Fails to deliver desk (fails-to-deliver.html).   jh-reskin-skip
 *
 * Draws what justhodl-fails-to-deliver publishes and computes nothing of its own beyond sorting, filtering and
 * re-deriving a board's whole list from the whole table by the engine's own rule:
 *   data/fails-to-deliver.json            totals by settlement date, the latest date's headline, the boards (60 rows each)
 *   data/fails-to-deliver/table.json      every symbol on the list (or just off it): read when a whole list is opened
 *   data/fails-to-deliver/h/<xx>.json     every symbol's whole series (xx = bucketOf(symbol)): read when a symbol is opened
 * The figures are the SEC's Fails-to-Deliver Data: the balance of shares that had failed to be delivered at the
 * clearing house on each settlement date. Not that day's new fails, not a count of short sales.
 * jh-reskin-skip: on this page a colour is a measurement (a class of security, a balance up or down). The site's
 * build recolours every other file; the data colours live here so they stay what they mean.
 * Every list opens whole, sorts both ways on every column and saves as a file.
 * Khalid 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHFailsToDeliver = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var KEYS = { desk: "data/fails-to-deliver.json", table: "data/fails-to-deliver/table.json", history: "data/fails-to-deliver/h/" };
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", line: "#2B2820", panel: "#12110C", acc: "#F0B429", up: "#f7525f", dn: "#2bb89f" };   // a balance growing is the warm colour
  var CLASSES = ["Fund", "Stock", "ADR", "Preferred", "Other", "Not on the exchange list"];        // ftd_build.CLASSES, in the engine's order
  // six slots of the charts' dark palette in its fixed order; checked on this page's surface (#12110C) for lightness, chroma,
  // colour-blind and full-colour separation of neighbours in the stack, and contrast. The names beside them carry the identity too.
  var CLASS_INK = { "Fund": "#3987e5", "Stock": "#d95926", "ADR": "#199e70", "Preferred": "#c98500", "Other": "#d55181", "Not on the exchange list": "#0ca30c" };
  var METRICS = [["usd", "Dollars"], ["shares", "Shares"], ["securities", "Securities"]];
  var BOARDS = [
    ["largest_usd", "Largest in dollars", "The largest balances on the latest date, at the SEC's previous-day price."],
    ["largest_stocks_usd", "Largest stocks", "Common stocks and ADRs only."],
    ["largest_funds_usd", "Largest funds", "Exchange-traded funds and notes. A large balance in a fund often reflects how fund shares are created and settled."],
    ["largest_of_shares_out", "Against shares outstanding", "The balance as a share of the company's shares outstanding, for balances of 10,000 shares or more. The count is the one on the balance's own date: it is taken back before any split executed since. A balance above half of it is set aside."],
    ["largest_days_of_volume", "Against a day's volume", "The balance in days of average volume over the twenty sessions to the date."],
    ["rises_usd", "Largest rises", "The largest increases in dollars from the settlement date before."],
    ["new_on_the_list", "New on the list", "Reported on the latest date and not on the date before."],
    ["threshold_like", "Threshold-like", "10,000 shares or more and at least 0.5% of shares outstanding, five settlement days in a row. This desk's arithmetic on Regulation SHO's test, not an exchange's official list."],
    ["dear_to_borrow", "Failing and dear to borrow", "Balances of 10,000 shares or more whose borrow costs 10% a year or more, dearest first. The fee and the shares on offer are one broker's indicative figures from its public file, read once a day: not a quote, and other lenders differ."],
    ["standing", "Standing 13 days or more", "On the list thirteen or more settlement days in a row, with 10,000 shares or more on the latest date."],
    ["cleared", "Cleared", "On the list the date before and not reported on the latest date."]
  ];
  var COLUMNS = [                                    // key, heading, kind, tip
    ["s", "Symbol", "sym", "The symbol as the SEC's file reports it"],
    ["n", "Name", "text", ""],
    ["k", "Class", "text", "What the exchange list says the ticker is"],
    ["sh", "Balance", "int", "Shares failed to deliver, outstanding on the latest settlement date"],
    ["px", "Price", "px", "The SEC's price column: the close of the day before"],
    ["usd", "Dollars", "usd", "Balance x price"],
    ["chg", "Change", "chg", "Shares, from the settlement date before"],
    ["run", "Days in a row", "int", "Settlement days in a row on the list, to the latest date"],
    ["days", "Days listed", "int", "Dates on the list within the window"],
    ["pso", "Of shares out", "pct", "Balance as a share of shares outstanding"],
    ["dov", "Days of volume", "dec", "Balance / average daily volume of the twenty sessions to the date"],
    ["mx", "Peak", "int", "Largest balance in the window"]
  ];

  // beside a board's rows when the desk carries the borrow bank's reading (desk.borrow.ok): shown for the rows on the boards only
  var BORROW_COLUMNS = [
    ["bf", "Borrow fee", "fee", "One broker's indicative fee to borrow the shares, percent a year (not a quote)"],
    ["ba", "To borrow", "avail", "Shares that broker shows on offer to borrow; its file stops counting at ten million"]
  ];
  // the two stand right after Dollars: what the fail is worth, then what it costs to borrow - seen without a sideways scroll
  function boardColumns() { var out = []; COLUMNS.forEach(function (c) { out.push(c); if (c[0] === "usd") out = out.concat(BORROW_COLUMNS); }); return out; }
  var CLOSED_BOARD = "dear_to_borrow";               // its whole list is in the desk document: the borrow table itself is not published

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function group(v) { return String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function fmtInt(v) { return isNum(v) ? group(v) : "–"; }
  function fmtUsd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), sg = v < 0 ? "−" : "";
    return sg + (a >= 1e9 ? "$" + (a / 1e9).toFixed(2) + "bn" : a >= 1e6 ? "$" + (a / 1e6).toFixed(1) + "m" : a >= 1e3 ? "$" + (a / 1e3).toFixed(0) + "k" : "$" + a.toFixed(0));
  }
  function fmtShares(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v);
    return a >= 1e9 ? (v / 1e9).toFixed(2) + "bn" : a >= 1e6 ? (v / 1e6).toFixed(1) + "m" : group(v);
  }
  function fmtPct(v, d) { return isNum(v) ? v.toFixed(d == null ? 2 : d) + "%" : "–"; }
  function fmtSigned(v) { return !isNum(v) ? "–" : (v > 0 ? "+" : v < 0 ? "−" : "") + group(Math.abs(v)); }
  function fmtPx(v) { return isNum(v) ? (v >= 1000 ? group(v) : v.toFixed(2)) : "–"; }
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function day(iso) { if (!iso || String(iso).length < 10) return "–"; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]) + ", " + p[0]; }
  function shortDay(iso) { if (!iso) return ""; var p = String(iso).slice(0, 10).split("-"); return MON[+p[1] - 1] + " " + (+p[2]); }

  /* the history file of a symbol: the low byte of the 32-bit FNV-1a hash of its UTF-8 bytes (ftd_build.bucket_of) */
  function bucketOf(symbol) {
    var s = unescape(encodeURIComponent(String(symbol))), h = 0x811c9dc5;
    for (var i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; }
    return ("0" + (h & 0xff).toString(16)).slice(-2);
  }

  function rowsOf(table) {
    var cols = (table && table.cols) || [];
    return ((table && table.rows) || []).map(function (r) { var o = {}; for (var i = 0; i < cols.length; i++) if (r[i] != null) o[cols[i]] = r[i]; return o; });
  }

  /* a board's whole list from the whole table, by the engine's own rule (ftd_build.boards), uncut */
  function boardRows(key, rows, rules) {
    rules = rules || {};
    var T = rules.threshold_shares || 10000, D = rules.threshold_days || 5, S = rules.standing_days || 13;
    var on = rows.filter(function (r) { return r.sh > 0; });
    var priced = on.filter(function (r) { return isNum(r.usd); });
    function by(list, f) { return list.slice().sort(function (a, b) { var x = f(a), y = f(b); for (var i = 0; i < x.length; i++) { if (x[i] < y[i]) return -1; if (x[i] > y[i]) return 1; } return 0; }); }
    switch (key) {
      case "largest_usd": return by(priced, function (r) { return [-r.usd, r.s]; });
      case "largest_stocks_usd": return by(priced.filter(function (r) { return r.k === "Stock" || r.k === "ADR"; }), function (r) { return [-r.usd, r.s]; });
      case "largest_funds_usd": return by(priced.filter(function (r) { return r.k === "Fund"; }), function (r) { return [-r.usd, r.s]; });
      case "largest_of_shares_out": return by(on.filter(function (r) { return isNum(r.pso) && r.sh >= T; }), function (r) { return [-r.pso, r.s]; });
      case "largest_days_of_volume": return by(on.filter(function (r) { return isNum(r.dov) && r.sh >= T; }), function (r) { return [-r.dov, r.s]; });
      case "rises_usd": return by(priced.filter(function (r) { return isNum(r.chg_usd) && r.chg_usd > 0; }), function (r) { return [-r.chg_usd, r.s]; });
      case "new_on_the_list": return by(priced.filter(function (r) { return r.run === 1 && !r.psh; }), function (r) { return [-r.usd, r.s]; });
      case "threshold_like": return by(on.filter(function (r) { return (r.thr || 0) >= D; }), function (r) { return [-r.thr, -(r.pso || 0), r.s]; });
      case "standing": return by(on.filter(function (r) { return r.run >= S && r.sh >= T; }), function (r) { return [-(r.usd || 0), r.s]; });
      case "cleared": return by(rows.filter(function (r) { return !r.sh && r.psh > 0; }), function (r) { return [-r.psh, r.s]; });
    }
    return [];
  }

  /* the reading a board row carries in the desk document, kept beside the same symbol when a board is opened whole from the table
     (the table has no borrow column: a symbol on no board shows a dash) */
  function withBorrow(rows, boards) {
    var by = {}, k, i, r;
    for (k in boards || {}) for (i = 0; i < boards[k].length; i++) { r = boards[k][i]; if (r.bf != null || r.ba != null) by[r.s] = r; }
    return rows.map(function (row) {
      var b = by[row.s];
      if (!b) return row;
      var o = {}, key;
      for (key in row) o[key] = row[key];
      o.bf = b.bf; o.ba = b.ba; o.bf5 = b.bf5; if (b.bc) o.bc = b.bc;
      return o;
    });
  }
  function borrowLine(b) {
    if (!b || !b.ok) return "";
    return "Read " + day(b.day) + ": " + fmtInt(b.dear) + " of the " + fmtInt(b.with_a_reading) + " balances of 10,000 shares or more that the broker lists cost 10% a year or more" +
      (isNum(b.very_dear) ? ", " + fmtInt(b.very_dear) + " of them 50% or more" : "") + (isNum(b.fee_median) ? "; the middle one costs " + b.fee_median.toFixed(2) + "%" : "") + ".";
  }
  function borrowTile(b) {
    if (!b || !b.ok || !isNum(b.dear)) return null;
    return ["Dear to borrow", fmtInt(b.dear), "of " + fmtInt(b.with_a_reading) + " failing 10,000+ shares cost 10% a year or more to borrow" + (isNum(b.very_dear) ? " · " + fmtInt(b.very_dear) + " cost 50%+" : "")];
  }

  function sortRows(rows, key, dir) {
    var text = key === "s" || key === "n" || key === "k";
    return rows.slice().sort(function (a, b) {
      var x = a[key], y = b[key], nx = x == null, ny = y == null;
      if (nx || ny) return nx && ny ? 0 : nx ? 1 : -1;                         // no figure sorts last, either way
      var c = text ? String(x).localeCompare(String(y)) : x - y;
      return (dir === "asc" ? c : -c) || String(a.s).localeCompare(String(b.s));
    });
  }
  function filterRows(rows, q, cls) {
    q = String(q || "").trim().toUpperCase();
    return rows.filter(function (r) {
      if (cls && cls !== "All" && r.k !== cls) return false;
      return !q || String(r.s).toUpperCase().indexOf(q) === 0 || String(r.n || "").toUpperCase().indexOf(q) >= 0;
    });
  }
  function csv(rows, dates) {
    var head = ["symbol", "name", "class", "balance_shares", "sec_previous_day_price", "dollars", "balance_date_before", "change_shares", "change_dollars",
                "days_in_a_row", "days_listed_in_window", "last_date_on_list", "peak_shares", "peak_date", "average_20_dates", "shares_outstanding",
                "pct_of_shares_outstanding", "threshold_like_days", "average_daily_volume", "days_of_volume"];
    var keys = ["s", "n", "k", "sh", "px", "usd", "psh", "chg", "chg_usd", "run", "days", "last", "mx", "mxd", "a20", "so", "pso", "thr", "adv", "dov"];
    if (rows.some(function (r) { return r.bf != null || r.ba != null; })) { head = head.concat(["borrow_fee_pct_a_year", "shares_on_offer_to_borrow"]); keys = keys.concat(["bf", "ba"]); }
    function cell(v) { v = v == null ? "" : String(v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; }
    return [head.join(",")].concat(rows.map(function (r) {
      return keys.map(function (k) { var v = r[k]; if ((k === "last" || k === "mxd") && isNum(v) && dates) v = dates[v]; return cell(v); }).join(",");
    })).join("\n") + "\n";
  }

  /* a symbol's series over every date of the window: a date it was not reported on carries no figure */
  function seriesOf(one, dates) {
    var at = {};
    ((one && one.d) || []).forEach(function (d, i) { at[d] = i; });
    return dates.map(function (date, i) {
      var j = at[i];
      if (j == null) return { date: date, sh: null, px: null, usd: null };
      var sh = one.sh[j], px = one.px[j];
      return { date: date, sh: sh, px: px, usd: isNum(px) ? sh * px : null };
    });
  }
  function symbolStats(series) {
    var on = series.filter(function (p) { return p.sh > 0; }), last = series[series.length - 1] || {}, run = 0;
    for (var i = series.length - 1; i >= 0 && series[i].sh > 0; i--) run++;
    var peak = on.reduce(function (m, p) { return !m || p.sh > m.sh ? p : m; }, null);
    return { latest: last.sh || 0, latestUsd: last.sh ? last.usd : 0, latestPx: last.px, run: run, days: on.length, of: series.length, peak: peak,
             lastOn: on.length ? on[on.length - 1].date : null };
  }

  /* the totals chart: per date, the stack by class (dollars) or one bar (shares, securities) */
  function stackModel(totals, metric) {
    var n = ((totals && totals.usd) || []).length, out = [], max = 0, i;
    var classes = metric === "usd" ? CLASSES.filter(function (c) { return totals.by_class && totals.by_class[c]; }) : [];
    for (i = 0; i < n; i++) {
      var parts = [], sum = 0;
      if (metric === "usd") {
        classes.forEach(function (c) { var v = totals.by_class[c][i] || 0; parts.push([c, v]); sum += v; });
        if (!classes.length) { sum = totals.usd[i]; parts.push(["All", sum]); }
      } else { sum = totals[metric][i]; parts.push(["All", sum]); }
      max = Math.max(max, sum);
      out.push({ total: sum, parts: parts });
    }
    return { bars: out, max: max, classes: classes };
  }
  /* ftd_build.off_scale, the same rule: date indexes over four times the value 96% of dates stand at or under; none when
     more than three would be (the series is simply uneven). Those bars are drawn broken, with their value written. */
  function offScale(values) {
    var n = values.length;
    if (n < 10) return [];
    var ref = values.slice().sort(function (a, b) { return b - a; })[Math.max(1, Math.ceil(0.04 * n))];
    if (!(ref > 0)) return [];
    var out = [];
    values.forEach(function (v, i) { if (v > 4 * ref) out.push(i); });
    return out.length <= 3 ? out : [];
  }
  function niceMax(v) {
    if (!(v > 0)) return 1;
    var p = Math.pow(10, Math.floor(Math.log(v) / Math.LN10)), m = v / p;
    return (m <= 1 ? 1 : m <= 2 ? 2 : m <= 2.5 ? 2.5 : m <= 5 ? 5 : 10) * p;
  }

  /* the chart's own symbol, when this page is open inside the chart and the symbol is a plain ticker */
  function chartSymbol(win) {
    try {
      if (!win || !win.top || win.top === win) return null;
      var s = win.top.jhActive;
      return typeof s === "string" && /^[A-Za-z][A-Za-z0-9.\-]{0,6}$/.test(s) ? s.toUpperCase() : null;
    } catch (e) { return null; }
  }

  /* ------------------------------------------------------------------------------------------------------------ draw */
  function cellHtml(r, col, dates) {
    var k = col[0], kind = col[2], v = r[k];
    if (kind === "sym") return '<button type="button" class="ftd-link" data-sym="' + esc(v) + '">' + esc(v) + "</button>";
    if (kind === "text") return k === "k" ? '<span class="ftd-cls"><i style="background:' + (CLASS_INK[v] || INK.dim) + '"></i>' + esc(v) + "</span>" : esc(v || "");
    if (kind === "int") return fmtInt(v);
    if (kind === "px") return fmtPx(v);
    if (kind === "usd") return fmtUsd(v);
    if (kind === "pct") return isNum(v) ? fmtPct(v, v < 1 ? 3 : 2) : "–";
    if (kind === "dec") return isNum(v) ? v.toFixed(v < 10 ? 2 : 1) : "–";
    if (kind === "fee") return !isNum(v) ? "–" : '<span' + (isNum(r.bf5) && r.bf5 ? ' title="' + (r.bf5 > 0 ? "+" : "−") + Math.abs(r.bf5).toFixed(2) + ' points over five sessions"' : "") + (v >= 10 ? ' style="font-weight:700"' : "") + ">" + (v >= 1000 ? group(v) : v >= 100 ? v.toFixed(0) : v.toFixed(v < 10 ? 2 : 1)) + "%</span>";
    if (kind === "avail") return r.bc ? "over 10m" : fmtShares(v);
    if (kind === "chg") return '<span style="color:' + (v > 0 ? INK.up : v < 0 ? INK.dn : INK.dim) + '">' + fmtSigned(v) + "</span>";
    return esc(v);
  }
  function tableHtml(rows, state, dates, limit, columns) {
    columns = columns || COLUMNS;
    var shown = limit && rows.length > limit ? rows.slice(0, limit) : rows;
    var h = '<table class="ftd-table' + (columns.length > COLUMNS.length ? " ftd-wide" : "") + '"><thead><tr>' + columns.map(function (c) {
      var on = state.sort === c[0];
      return '<th data-sort="' + c[0] + '" class="' + (c[2] === "sym" || c[2] === "text" ? "l" : "r") + (on ? " on" : "") + '" title="' + esc(c[3]) + '">' + esc(c[1]) + (on ? (state.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
    }).join("") + "</tr></thead><tbody>";
    h += shown.map(function (r) {
      return "<tr>" + columns.map(function (c) { return '<td class="' + (c[2] === "sym" || c[2] === "text" ? "l" : "r") + '">' + cellHtml(r, c, dates) + "</td>"; }).join("") + "</tr>";
    }).join("");
    return h + "</tbody></table>";
  }
  function barsSvg(model, dates, opt) {
    var totalsOf = model.bars.map(function (b) { return b.total; }), off = opt.full ? [] : offScale(totalsOf), isOff = {};
    off.forEach(function (i) { isOff[i] = true; });
    var body = off.length ? Math.max.apply(null, totalsOf.filter(function (v, i) { return !isOff[i]; })) : model.max;
    var W = 1000, H = opt.h || 250, L = 58, R = 8, T = off.length ? 26 : 10, B = 24, n = model.bars.length, top = niceMax(body), bw = (W - L - R) / Math.max(1, n);
    var y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = '<svg viewBox="0 0 ' + W + " " + H + '" class="ftd-chart" role="img" aria-label="' + esc(opt.label) + '">';
    [0, 0.25, 0.5, 0.75, 1].forEach(function (f) {
      var v = top * f, yy = y(v);
      s += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + yy.toFixed(1) + '" y2="' + yy.toFixed(1) + '" stroke="' + INK.line + '" stroke-width="1"/>' +
           '<text x="' + (L - 6) + '" y="' + (yy + 3).toFixed(1) + '" text-anchor="end" class="ftd-ax">' + esc(opt.fmt(v)) + "</text>";
    });
    model.bars.forEach(function (b, i) {
      var x = L + i * bw + 0.6, w = Math.max(1, bw - 1.2), base = 0, k = isOff[i] ? top / b.total : 1;      // a bar off the scale fills the height, its parts in proportion
      b.parts.forEach(function (p) {
        if (!(p[1] > 0)) return;
        var y1 = y(base + p[1] * k), y0 = y(base);
        s += '<rect x="' + x.toFixed(1) + '" y="' + y1.toFixed(1) + '" width="' + w.toFixed(1) + '" height="' + Math.max(0.5, y0 - y1).toFixed(1) + '" fill="' + (CLASS_INK[p[0]] || opt.ink || INK.acc) + '"/>';
        base += p[1] * k;
      });
      if (isOff[i]) {                                   // the break: two cuts through the bar, and the value it really stands at
        var mid = x + w / 2, anchor = mid < L + 60 ? "start" : mid > W - R - 60 ? "end" : "middle";
        s += '<rect class="ftd-cut" x="' + (x - 1.5).toFixed(1) + '" y="' + (T + 9) + '" width="' + (w + 3).toFixed(1) + '" height="3" fill="' + INK.panel + '"/>' +
             '<rect class="ftd-cut" x="' + (x - 1.5).toFixed(1) + '" y="' + (T + 16) + '" width="' + (w + 3).toFixed(1) + '" height="3" fill="' + INK.panel + '"/>' +
             '<text class="ftd-off" x="' + mid.toFixed(1) + '" y="' + (T - 8) + '" text-anchor="' + anchor + '">' + esc(opt.fmt(b.total)) + " ↑</text>";
      }
    });
    var step = Math.max(1, Math.round(n / 8));
    for (var i = 0; i < n; i += step) s += '<text x="' + (L + i * bw + bw / 2).toFixed(1) + '" y="' + (H - 7) + '" text-anchor="middle" class="ftd-ax">' + esc(shortDay(dates[i])) + "</text>";
    s += '<rect class="ftd-hit" x="' + L + '" y="' + T + '" width="' + (W - L - R) + '" height="' + (H - T - B) + '" fill="transparent" data-l="' + L + '" data-bw="' + bw + '" data-n="' + n + '"/>';
    s += '<line class="ftd-cross" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" stroke="' + INK.txt + '" stroke-width="1" opacity="0"/>';
    return s + "</svg>";
  }
  function scaleButtons(where, full) {
    return '<button type="button" data-scale="' + where + ':fit" class="' + (full ? "" : "on") + '">Readable scale</button><button type="button" data-scale="' + where + ':full" class="' + (full ? "on" : "") + '">Full scale</button>';
  }

  /* ------------------------------------------------------------------------------------------------------------ mount */
  function mount(win, opt) {
    opt = opt || {};
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { desk: null, table: null, rows: null, metric: "usd", board: BOARDS[0][0], boardSort: null, boardWhole: false,
              all: { sort: "usd", dir: "desc", q: "", cls: "All", limit: 400 }, sym: null, hist: {}, full: false, symFull: false };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function loadTable() {
      if (S.rows) return Promise.resolve(S.rows);
      if (!S.tableP) S.tableP = get(KEYS.table).then(function (t) { S.table = t; S.rows = rowsOf(t); return S.rows; });
      return S.tableP;
    }
    function hover(host, read, n, text) {
      var hit = host.querySelector(".ftd-hit"), cross = host.querySelector(".ftd-cross");
      if (!hit) return;
      function at(ev) {
        var box = hit.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.floor((ev.clientX - box.left) / box.width * n)));
        var L = +hit.getAttribute("data-l"), bw = +hit.getAttribute("data-bw"), x = L + i * bw + bw / 2;
        cross.setAttribute("x1", x); cross.setAttribute("x2", x); cross.setAttribute("opacity", "0.45");
        read.innerHTML = text(i);
      }
      hit.addEventListener("mousemove", at); hit.addEventListener("click", at);
      hit.addEventListener("mouseleave", function () { cross.setAttribute("opacity", "0"); read.innerHTML = text(n - 1); });
      read.innerHTML = text(n - 1);
    }
    function download(name, text) {
      var a = doc.createElement("a");
      a.href = win.URL.createObjectURL(new win.Blob([text], { type: "text/csv" })); a.download = name; doc.body.appendChild(a); a.click(); a.remove();
    }

    function drawStatus() {
      var d = S.desk, src = d.source || {}, wh = d.warehouse || {};
      $("ftd-status").innerHTML = "The SEC's Fails-to-Deliver Data to <b>" + esc(day(d.as_of)) + "</b>: " + fmtInt(src.observations) + " dated balances for " + fmtInt(src.symbols) +
        " symbols over " + d.dates.length + " settlement dates (" + esc(day(d.dates[0])) + " to " + esc(day(d.as_of)) + "). The SEC publishes each half month about two weeks after it ends, so the newest date is always a few weeks old. " +
        "Desk built " + esc(String(d.generated_at).slice(0, 16).replace("T", " ")) + " UTC." + ((wh.missing || []).length ? " <b>Not read this run:</b> " + esc(wh.missing.join("; ")) + "." : "");
    }
    function drawGlance() {
      var h = S.desk.headline || {}, tiles = [
        ["On the list", fmtInt(h.securities), "securities with a balance on " + shortDay(S.desk.as_of)],
        ["Dollars", fmtUsd(h.usd), (isNum(h.usd_change_pct) ? (h.usd_change_pct > 0 ? "+" : "") + h.usd_change_pct.toFixed(1) + "% from the date before" : "") + (h.no_price ? " · " + h.no_price + " with no price" : "")],
        ["Against 20 dates", isNum(h.usd_vs_avg_20_pct) ? (h.usd_vs_avg_20_pct > 0 ? "+" : "") + h.usd_vs_avg_20_pct.toFixed(0) + "%" : "–", "the twenty-date average is " + fmtUsd(h.usd_avg_20) + " · rank " + h.usd_rank_in_window + " of " + h.window_dates],
        ["Shares", fmtShares(h.shares), "failed to deliver, outstanding"],
        ["New · cleared", fmtInt(h.new_on_the_list) + " · " + fmtInt(h.cleared), "against the date before"],
        ["Standing 13+ days", fmtInt(h.standing), "in a row, 10,000 shares or more"],
        ["Threshold-like", fmtInt(h.threshold_like), "five days at 0.5% of shares out (this desk's arithmetic)" + (h.share_count_set_aside ? " · " + h.share_count_set_aside + " share counts set aside" : "")]
      ];
      var dearTile = borrowTile(S.desk.borrow);
      if (dearTile) tiles.push(dearTile);
      $("ftd-glance").innerHTML = tiles.map(function (t) { return '<div class="ftd-tile"><div class="ftd-tl">' + esc(t[0]) + '</div><div class="ftd-tv">' + esc(t[1]) + '</div><div class="ftd-ts">' + esc(t[2]) + "</div></div>"; }).join("");
      var cls = h.by_class || {}, names = CLASSES.filter(function (c) { return cls[c]; });
      $("ftd-classes").innerHTML = names.map(function (c) {
        return '<span class="ftd-cls"><i style="background:' + CLASS_INK[c] + '"></i>' + esc(c) + " <b>" + fmtUsd(cls[c].usd) + "</b> <em>" + fmtInt(cls[c].securities) + "</em></span>";
      }).join("");
    }
    function drawTotals() {
      var d = S.desk, m = stackModel(d.totals, S.metric), fmt = S.metric === "usd" ? fmtUsd : S.metric === "shares" ? fmtShares : fmtInt;
      $("ftd-metric").innerHTML = METRICS.map(function (x) { return '<button type="button" data-metric="' + x[0] + '" class="' + (S.metric === x[0] ? "on" : "") + '">' + x[1] + "</button>"; }).join("");
      var off = offScale(m.bars.map(function (b) { return b.total; })), named = ((d.totals.off_scale || {})[S.metric]) || [];
      $("ftd-scale").innerHTML = off.length ? scaleButtons("totals", S.full) : "";
      $("ftd-totals").innerHTML = barsSvg(m, d.dates, { fmt: fmt, label: "Fails to deliver by settlement date", ink: "#3987e5", full: S.full });
      $("ftd-totals-note").innerHTML = off.map(function (i) {
        var who = (named.filter(function (x) { return x.at === i; })[0] || {}).largest || [];
        return "<b>" + esc(day(d.dates[i])) + "</b> stands at " + fmt(m.bars[i].total) + ", far off the scale of every other date: one-day balances as the SEC published them" +
          (who.length ? ", the largest in " + who.map(function (w) { return '<button type="button" class="ftd-link" data-sym="' + esc(w[0]) + '">' + esc(w[0]) + "</button> " + fmt(w[1]); }).join(", ") : "") +
          ". " + (S.full ? "Drawn here at its full height." : "Its bar is drawn broken, with its value above it; Full scale draws it whole.");
      }).join("<br>");
      hover($("ftd-totals"), $("ftd-totals-read"), d.dates.length, function (i) {
        var b = m.bars[i];
        return "<b>" + esc(day(d.dates[i])) + "</b> " + fmt(b.total) + (b.parts.length > 1 ? b.parts.filter(function (p) { return p[1] > 0; }).map(function (p) {
          return '<span><i style="background:' + CLASS_INK[p[0]] + '"></i>' + esc(p[0]) + " " + fmt(p[1]) + "</span>"; }).join("") : "") +
          " <em>" + fmtInt(d.totals.securities[i]) + " securities</em>";
      });
    }
    function borrowOn() { return !!(S.desk && S.desk.borrow && S.desk.borrow.ok); }
    function boardList() {
      var whole = S.boardWhole && S.rows && S.board !== CLOSED_BOARD, rows = whole ? withBorrow(boardRows(S.board, S.rows, S.desk.rules), S.desk.boards) : (S.desk.boards[S.board] || []);
      if (S.boardSort) rows = sortRows(rows, S.boardSort.sort, S.boardSort.dir);
      return rows;
    }
    function drawBoards() {
      var closed = S.board === CLOSED_BOARD, bw = S.desk.borrow || {}, shownBoards = BOARDS.filter(function (b) { return b[0] !== CLOSED_BOARD || borrowOn(); });
      if (closed && !borrowOn()) { S.board = BOARDS[0][0]; closed = false; }
      var def = BOARDS.filter(function (b) { return b[0] === S.board; })[0], rows = boardList(), whole = closed ? !!S.boardOpen : S.boardWhole && S.rows;
      $("ftd-board-tabs").innerHTML = shownBoards.map(function (b) { return '<button type="button" data-board="' + b[0] + '" class="' + (S.board === b[0] ? "on" : "") + '">' + esc(b[1]) + "</button>"; }).join("");
      $("ftd-board-note").textContent = def[2] + (closed ? " " + borrowLine(bw) : "");
      var cut = whole ? rows.length : Math.min(rows.length, S.boardOpen ? rows.length : 15);
      var more = closed && isNum(bw.dear) && bw.dear > rows.length ? " (the first " + fmtInt(rows.length) + " of " + fmtInt(bw.dear) + ")" : "";
      $("ftd-board-body").innerHTML = rows.length ? tableHtml(rows, S.boardSort || {}, S.desk.dates, cut, borrowOn() ? boardColumns() : COLUMNS) : '<p class="ftd-fine">Nothing meets this rule on ' + esc(day(S.desk.as_of)) + ".</p>";
      $("ftd-board-tools").innerHTML = '<span class="ftd-count">' + (whole ? "The whole list: " + fmtInt(rows.length) + " rows" + more : closed ? "Showing " + cut + " of " + rows.length : "Showing " + cut + " of the first " + rows.length) + "</span>" +
        (whole ? "" : '<button type="button" class="ftd-btn" id="ftd-board-open">Open the whole list</button>') +
        '<button type="button" class="ftd-btn" id="ftd-board-csv">Save as a file</button>';
    }
    function allList() { var a = S.all; return sortRows(filterRows(S.rows || [], a.q, a.cls), a.sort, a.dir); }
    function drawAll() {
      if (!S.rows) { $("ftd-all-body").innerHTML = '<button type="button" class="ftd-btn" id="ftd-all-open">Open every symbol on the list (' + fmtInt(S.desk.table.rows) + " rows)</button>"; $("ftd-all-tools").innerHTML = ""; return; }
      var a = S.all, rows = allList(), present = ["All"].concat(CLASSES.filter(function (c) { return S.rows.some(function (r) { return r.k === c; }); }));
      $("ftd-all-tools").innerHTML = '<input id="ftd-q" type="search" placeholder="Symbol or name" value="' + esc(a.q) + '" aria-label="Filter by symbol or name">' +
        '<span class="ftd-seg">' + present.map(function (c) { return '<button type="button" data-cls="' + esc(c) + '" class="' + (a.cls === c ? "on" : "") + '">' + esc(c) + "</button>"; }).join("") + "</span>" +
        '<span class="ftd-count">' + fmtInt(rows.length) + " of " + fmtInt(S.rows.length) + " symbols</span>" + '<button type="button" class="ftd-btn" id="ftd-all-csv">Save as a file</button>';
      $("ftd-all-body").innerHTML = tableHtml(rows, a, S.desk.dates, a.limit) +
        (rows.length > a.limit ? '<p><button type="button" class="ftd-btn" id="ftd-all-more">Show all ' + fmtInt(rows.length) + " rows</button></p>" : "");
    }
    function drawSymbol() {
      var host = $("ftd-sym-body"), sym = S.sym;
      if (!sym) { host.innerHTML = '<p class="ftd-fine">Type a symbol, or click one in any list below, to see its balance on every settlement date.</p>'; return; }
      var file = S.hist[bucketOf(sym)];
      if (!file) { host.innerHTML = '<p class="ftd-fine">Reading ' + esc(sym) + "…</p>"; return; }
      var one = file.symbols && file.symbols[sym];
      if (!one) { host.innerHTML = "<p class=\"ftd-fine\"><b>" + esc(sym) + "</b> has no reported balance in the window (" + esc(day(S.desk.dates[0])) + " to " + esc(day(S.desk.as_of)) + "). The SEC's file lists only securities with a balance.</p>"; return; }
      var ser = seriesOf(one, S.desk.dates), st = symbolStats(ser), row = (S.rows || []).filter(function (r) { return r.s === sym; })[0] ||
        [].concat.apply([], Object.keys(S.desk.boards).map(function (k) { return S.desk.boards[k]; })).filter(function (r) { return r.s === sym; })[0] || {};
      var tiles = [
        ["Balance on " + shortDay(S.desk.as_of), st.latest ? fmtInt(st.latest) + " sh" : "None reported", st.latest ? fmtUsd(st.latestUsd) + " at " + fmtPx(st.latestPx) : (st.lastOn ? "last on the list " + shortDay(st.lastOn) : "")],
        ["Days in a row", String(st.run), st.days + " of " + st.of + " dates in the window"],
        ["Peak", st.peak ? fmtInt(st.peak.sh) + " sh" : "–", st.peak ? shortDay(st.peak.date) + (isNum(st.peak.usd) ? " · " + fmtUsd(st.peak.usd) : "") : ""],
        ["Of shares outstanding", isNum(row.pso) ? fmtPct(row.pso, row.pso < 1 ? 3 : 2) : "–", isNum(row.so) ? fmtShares(row.so) + " shares outstanding" : "no share count in the warehouse"],
        ["Days of volume", isNum(row.dov) ? row.dov.toFixed(2) : "–", isNum(row.adv) ? fmtShares(row.adv) + " a day over twenty sessions" : "no volume in the warehouse"]
      ];
      var model = { bars: ser.map(function (p) { return { total: p.sh || 0, parts: [["All", p.sh || 0]] }; }), max: st.peak ? st.peak.sh : 0 };
      var symOff = offScale(model.bars.map(function (b) { return b.total; }));
      host.innerHTML = '<div class="ftd-sym-h"><h3>' + esc(sym) + ' <span class="ftd-dim">' + esc(one.n || "") + '</span></h3><span class="ftd-cls"><i style="background:' + (CLASS_INK[one.k] || INK.dim) + '"></i>' + esc(one.k) + "</span>" +
        '<button type="button" class="ftd-btn" id="ftd-sym-chart">Open ' + esc(sym) + ' on the chart</button><button type="button" class="ftd-btn" id="ftd-sym-csv">Save as a file</button>' + (symOff.length ? '<span class="ftd-seg">' + scaleButtons("sym", S.symFull) + "</span>" : "") + "</div>" +
        '<div class="ftd-tiles">' + tiles.map(function (t) { return '<div class="ftd-tile"><div class="ftd-tl">' + esc(t[0]) + '</div><div class="ftd-tv">' + esc(t[1]) + '</div><div class="ftd-ts">' + esc(t[2]) + "</div></div>"; }).join("") + "</div>" +
        '<div class="ftd-chartwrap"><div id="ftd-sym-chartbox">' + barsSvg(model, S.desk.dates, { fmt: fmtShares, label: sym + " fails to deliver by settlement date", ink: INK.acc, h: 220, full: S.symFull }) + '</div><div class="ftd-read" id="ftd-sym-read"></div></div>' +
        '<details class="ftd-det"><summary>Every reported date (' + st.days + ")</summary>" + '<table class="ftd-table"><thead><tr><th class="l">Settlement date</th><th class="r">Balance</th><th class="r">Price</th><th class="r">Dollars</th><th class="r">Change</th></tr></thead><tbody>' +
        ser.map(function (p, i) { return [p, i]; }).filter(function (x) { return x[0].sh != null; }).reverse().map(function (x) {
          var p = x[0], prev = ser[x[1] - 1], chg = prev ? (p.sh || 0) - (prev.sh || 0) : null;
          return '<tr><td class="l">' + esc(day(p.date)) + '</td><td class="r">' + fmtInt(p.sh) + '</td><td class="r">' + fmtPx(p.px) + '</td><td class="r">' + fmtUsd(p.usd) + '</td><td class="r" style="color:' + (chg > 0 ? INK.up : chg < 0 ? INK.dn : INK.dim) + '">' + (chg == null ? "–" : fmtSigned(chg)) + "</td></tr>";
        }).join("") + "</tbody></table></details>";
      hover($("ftd-sym-chartbox"), $("ftd-sym-read"), ser.length, function (i) {
        var p = ser[i];
        return "<b>" + esc(day(p.date)) + "</b> " + (p.sh == null ? "not reported" : fmtInt(p.sh) + " shares" + (isNum(p.usd) ? " · " + fmtUsd(p.usd) + " at " + fmtPx(p.px) : ""));
      });
    }
    function openSymbol(sym) {
      sym = String(sym || "").trim().toUpperCase();
      if (!sym) return;
      S.sym = sym;
      var box = $("ftd-sym-q"); if (box) box.value = sym;
      var b = bucketOf(sym);
      drawSymbol();
      if (!S.hist[b]) get(KEYS.history + b + ".json").then(function (f) { S.hist[b] = f; if (S.sym === sym) drawSymbol(); }).catch(function () { S.hist[b] = { symbols: {} }; if (S.sym === sym) drawSymbol(); });
      var sec = $("s-symbol"); if (sec && sec.scrollIntoView && !opt.quiet) sec.scrollIntoView({ block: "start" });
    }
    function drawNotes() {
      var d = S.desk, src = d.source || {}, wh = d.warehouse || {};
      $("ftd-notes").innerHTML = '<ul class="ftd-rules">' + (d.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") + "</ul>" +
        '<p class="ftd-fine">Read from: the SEC\'s half-month files ' + esc((src.archives || []).join(", ")) + ", kept whole by " + esc(src.kept_by || "") + " (" + fmtInt(src.records) + " security records). A symbol reported under more than one record on a date is summed (" +
        fmtInt(src.symbols_under_several_records) + " on the latest date). Class from the exchange list for " + fmtInt(wh.classes) + " symbols, shares outstanding for " + fmtInt(wh.share_counts) + ", volume for " + fmtInt(wh.volume) +
        " (sessions " + esc(shortDay((wh.volume_sessions || [])[0])) + " to " + esc(shortDay((wh.volume_sessions || []).slice(-1)[0])) + "). Documents: <a href=\"/" + KEYS.desk + '">' + KEYS.desk + '</a>, <a href="/' + KEYS.table + '">' + KEYS.table + "</a>.</p>";
    }
    function drawAllParts() { drawStatus(); drawGlance(); drawTotals(); drawBoards(); drawAll(); drawSymbol(); drawNotes(); }

    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("button, th") : null;
      if (!t) return;
      var a;
      if ((a = t.getAttribute("data-sym"))) return openSymbol(a);
      if ((a = t.getAttribute("data-metric"))) { S.metric = a; return drawTotals(); }
      if ((a = t.getAttribute("data-scale"))) { if (a.indexOf("sym:") === 0) { S.symFull = a === "sym:full"; return drawSymbol(); } S.full = a === "totals:full"; return drawTotals(); }
      if ((a = t.getAttribute("data-board"))) { S.board = a; S.boardSort = null; S.boardOpen = false; return drawBoards(); }
      if ((a = t.getAttribute("data-cls"))) { S.all.cls = a; return drawAll(); }
      if ((a = t.getAttribute("data-sort"))) {
        var inAll = !!t.closest("#ftd-all-body"), st = inAll ? S.all : (S.boardSort = S.boardSort || { sort: null, dir: "desc" });
        if (!inAll && !t.closest("#ftd-board-body")) return;
        st.dir = st.sort === a ? (st.dir === "desc" ? "asc" : "desc") : (a === "s" || a === "n" || a === "k" ? "asc" : "desc"); st.sort = a;
        return inAll ? drawAll() : drawBoards();
      }
      if (t.id === "ftd-board-open" && S.board === CLOSED_BOARD) { S.boardOpen = true; return drawBoards(); }
      if (t.id === "ftd-board-csv" && S.board === CLOSED_BOARD) return download("fails-to-deliver-" + S.board + "-" + S.desk.as_of + ".csv", csv(boardList(), S.desk.dates));
      if (t.id === "ftd-board-open") { S.boardOpen = true; drawBoards(); return loadTable().then(function () { S.boardWhole = true; drawBoards(); drawAll(); }); }
      if (t.id === "ftd-board-csv") return (S.boardWhole ? Promise.resolve() : loadTable().then(function () { S.boardWhole = true; drawBoards(); drawAll(); })).then(function () { download("fails-to-deliver-" + S.board + "-" + S.desk.as_of + ".csv", csv(boardList(), S.desk.dates)); });
      if (t.id === "ftd-all-open") { t.textContent = "Reading the whole table…"; return loadTable().then(function () { S.boardWhole = true; drawAll(); drawBoards(); }); }
      if (t.id === "ftd-all-more") { S.all.limit = 1e9; return drawAll(); }
      if (t.id === "ftd-all-csv") return download("fails-to-deliver-" + S.desk.as_of + ".csv", csv(allList(), S.desk.dates));
      if (t.id === "ftd-sym-go") return openSymbol($("ftd-sym-q").value);
      if (t.id === "ftd-sym-chart") { try { if (win.top && win.top.jhOpenSymbol) return win.top.jhOpenSymbol(S.sym); } catch (e) {} win.location.href = "/chart.html?symbol=" + encodeURIComponent(S.sym); return; }
      if (t.id === "ftd-sym-csv") {
        var one = S.hist[bucketOf(S.sym)].symbols[S.sym], ser = seriesOf(one, S.desk.dates).filter(function (p) { return p.sh != null; });
        return download("fails-to-deliver-" + S.sym + ".csv", "settlement_date,balance_shares,sec_previous_day_price,dollars\n" + ser.map(function (p) { return [p.date, p.sh, p.px == null ? "" : p.px, p.usd == null ? "" : p.usd.toFixed(2)].join(","); }).join("\n") + "\n");
      }
    });
    doc.addEventListener("input", function (ev) { if (ev.target.id === "ftd-q") { S.all.q = ev.target.value; S.all.limit = 400; var at = ev.target.selectionStart; drawAll(); var q = $("ftd-q"); if (q) { q.focus(); try { q.setSelectionRange(at, at); } catch (e) {} } } });
    doc.addEventListener("keydown", function (ev) { if (ev.key === "Enter" && ev.target.id === "ftd-sym-q") openSymbol(ev.target.value); });

    return get(KEYS.desk).then(function (d) {
      S.desk = d;
      drawAllParts();
      var from = opt.symbol || chartSymbol(win) || (function () { try { return new win.URLSearchParams(win.location.search).get("symbol"); } catch (e) { return null; } })();
      if (from) { opt.quiet = true; openSymbol(from); opt.quiet = false; }
      return S;
    }).catch(function (e) {
      $("ftd-status").innerHTML = "<b>The desk's document could not be read</b> (" + esc(e && e.message) + "). Nothing is shown rather than something stale.";
      return null;
    });
  }

  return { mount: mount, KEYS: KEYS, BOARDS: BOARDS, COLUMNS: COLUMNS, CLASSES: CLASSES, CLASS_INK: CLASS_INK, METRICS: METRICS, bucketOf: bucketOf, rowsOf: rowsOf, boardRows: boardRows, BORROW_COLUMNS: BORROW_COLUMNS, boardColumns: boardColumns, CLOSED_BOARD: CLOSED_BOARD, withBorrow: withBorrow, borrowLine: borrowLine, borrowTile: borrowTile, cellHtml: cellHtml, offScale: offScale,
           sortRows: sortRows, filterRows: filterRows, csv: csv, seriesOf: seriesOf, symbolStats: symbolStats, stackModel: stackModel, niceMax: niceMax, chartSymbol: chartSymbol,
           fmtUsd: fmtUsd, fmtShares: fmtShares, fmtInt: fmtInt, fmtPct: fmtPct, fmtSigned: fmtSigned, fmtPx: fmtPx, day: day, shortDay: shortDay, tableHtml: tableHtml, barsSvg: barsSvg };
});
