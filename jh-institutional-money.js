/* jh-institutional-money.js - the Institutional money desk (institutional-money.html).   jh-reskin-skip
 *
 * Reads what three engines publish and computes nothing of its own:
 *   data/institutions.json (+ /stocks.json, /managers.json, /t/<TICKER>.json, /m/<CIK>.json)
 *       justhodl-institutions: every 13F filer, every security - who holds it, who bought, who sold
 *   data/etf-universe.json (+ /funds.json, /stocks.json, /f/<FUND>.json, /s/<TICKER>.json)
 *       justhodl-etf-universe: every US-listed fund's flows and holdings, which funds hold each stock, and what
 *       their flows make them buy or sell
 * Every list opens whole, sorts both ways on every column, can be searched and saved as a file.
 * jh-reskin-skip: on this desk a colour is a measurement (money in, money out), and money out is also hatched,
 * because hue alone must never carry a sign.
 * Khalid 2026-11-29: "etf flows and holding and institutional money and actions buying and selling is extremely
 * important to me and i want to implement it to the fullest".
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHInstitutionalMoney = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var IN = "#3987e5", OUT = "#d95926", INK = "#e6eaf2", MUTE = "#a8b3c7", DIM = "#6f7b91", LINE = "#1c2433";
  var MINUS = "−", DASH = "–";
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var SHORT = 8;                       // rows a list shows before it is opened whole
  var PAGE = 250;                      // rows drawn at a time in a list opened whole
  /* Desks added beside the first three (jh-institutional-money-more.js): tabs, whole tables read on demand, and parts
     of a stock's own sheet. tabs: {id, label, docs: [paths], html(docs, L)}; lazy: {id: [path, fn(doc) -> list or lists]};
     parts: {path(ticker), html(ticker, docs, L)}. */
  var EXTRA = { tabs: [], lazy: {}, parts: [] };
  EXTRA.after = {};                    // {tab: [{docs, html}]}: what a later file adds at the foot of a tab, or at the head of a sheet ("m")

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function group(n) { return String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function trim(s) { return s.replace(/\.0+$/, "").replace(/(\.\d*?)0+$/, "$1"); }
  /* 1234567890 -> "1.23B"; whole below a thousand. */
  function compact(v, dp) {
    var a = Math.abs(v), d = dp == null ? 2 : dp;
    if (a >= 1e12) return (a / 1e12).toFixed(d) + "T";
    if (a >= 1e9) return (a / 1e9).toFixed(a >= 1e11 ? 0 : a >= 1e10 ? 1 : d) + "B";
    if (a >= 1e6) return (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M";
    if (a >= 1e3) return (a / 1e3).toFixed(a >= 1e5 ? 0 : 1) + "K";
    return String(Math.round(a));
  }
  function money(v) { return isNum(v) ? (v < 0 ? MINUS : "") + "$" + compact(v) : DASH; }
  function moneySigned(v) { return isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + "$" + compact(v) : DASH; }
  function count(v) { return isNum(v) ? group(Math.round(v)) : DASH; }
  function countSigned(v) { return isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + group(Math.abs(Math.round(v))) : DASH; }
  function shares(v) { return isNum(v) ? (v < 0 ? MINUS : "") + compact(v) : DASH; }
  function sharesSigned(v) { return isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + compact(v) : DASH; }
  function pct(v, d) { return isNum(v) ? (v < 0 ? MINUS : "") + Math.abs(v).toFixed(d == null ? 2 : d) + "%" : DASH; }
  function pctSigned(v, d) { return isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + Math.abs(v).toFixed(d == null ? 2 : d) + "%" : DASH; }
  function day(s) { var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return m ? MONTHS[+m[2] - 1] + " " + (+m[3]) + ", " + m[1] : DASH; }
  function quarter(s) { var m = /^(\d{4})-(\d{2})/.exec(String(s || "")); return m ? "Q" + Math.ceil(+m[2] / 3) + " " + m[1] : DASH; }
  function sign(v) { return isNum(v) && v !== 0 ? (v > 0 ? "in" : "out") : ""; }

  /* One cell by the kind of its column -> [text, class]. */
  var STATUS_IN = ["new", "added", "new listing", "bought", "raised", "new activist stake", "new passive stake"], STATUS_OUT = ["closed", "cut", "gone", "sold", "below 5%"];
  function cell(kind, v) {
    switch (kind) {
      case "usd": return [money(v), ""];
      case "usds": return [moneySigned(v), sign(v)];
      case "usdn": return [moneySigned(v), ""];           /* a change in dollars that is not money in or out: signed, in ink */
      case "int": return [count(v), ""];
      case "ints": return [countSigned(v), sign(v)];
      case "sh": return [shares(v), ""];
      case "shs": return [sharesSigned(v), sign(v)];
      case "pct": return [pct(v), ""];
      case "pcts": return [pctSigned(v), sign(v)];
      case "bp": return [isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + Math.abs(v).toFixed(1) + " bp" : DASH, sign(v)];
      case "pctn": return [pctSigned(v, 1), ""];            /* a change that is not money in or out: signed, in ink */
      case "pp": return [isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + Math.abs(v).toFixed(2) + " pt" : DASH, ""];
      case "score": return [isNum(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + Math.abs(v).toFixed(0) : DASH, sign(v)];      /* a reading from -100 to +100 */
      case "px": return [isNum(v) ? "$" + trim(v.toFixed(2)) : DASH, ""];
      case "date": return [v ? day(v) : DASH, ""];
      case "run": return [isNum(v) && v !== 0 ? Math.abs(v) + (Math.abs(v) === 1 ? " day " : " days ") + (v > 0 ? "in" : "out") : DASH, sign(v)];
      case "bool": return [v === true ? "yes" : v === false ? "no" : DASH, ""];
      case "list": return [v && v.length ? v.join(", ") : DASH, ""];
      case "pair": return [v && v[0] ? v[0] + " " + moneySigned(v[1]) : DASH, ""];
      case "status": return [v || DASH, STATUS_IN.indexOf(v) >= 0 ? "in" : STATUS_OUT.indexOf(v) >= 0 ? "out" : ""];
      default: return [v == null || v === "" ? DASH : String(v), ""];
    }
  }
  function sortKey(kind, v) { return kind === "pair" ? (v ? v[1] : null) : kind === "list" ? (v && v.length ? v.join(", ") : null) : v; }
  /* Rows by one column, either way; a row without the figure is last both ways; ties keep their order. */
  function sorted(rows, j, dir, kind) {
    var s = dir === "asc" ? 1 : -1;
    return rows.map(function (r, i) { return [r, i]; }).sort(function (a, b) {
      var x = sortKey(kind, a[0][j]), y = sortKey(kind, b[0][j]), nx = x == null || x === "", ny = y == null || y === "";
      if (nx || ny) return nx && ny ? a[1] - b[1] : nx ? 1 : -1;
      var c = typeof x === "number" && typeof y === "number" ? x - y : typeof x === "boolean" || typeof y === "boolean" ? (x === y ? 0 : x ? 1 : -1)
        : String(x).localeCompare(String(y), "en", { numeric: true, sensitivity: "base" });
      return c ? s * c : a[1] - b[1];
    }).map(function (p) { return p[0]; });
  }
  function filtered(rows, q) {
    q = String(q || "").trim().toLowerCase();
    if (!q) return rows;
    return rows.filter(function (r) { return r.some(function (v) { return typeof v === "string" && v.toLowerCase().indexOf(q) >= 0; }); });
  }
  function csv(cols, rows) {
    function q(v) { v = v == null ? "" : Array.isArray(v) ? v.join(" ") : String(v); return /[",\r\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; }
    return [cols.map(function (c) { return q(c.label); }).join(",")].concat(rows.map(function (r) { return cols.map(function (c, j) { return q(r[j]); }).join(","); })).join("\r\n") + "\r\n";
  }
  function shown(g) { var rows = filtered(g.rows, g.q); return g.sort ? sorted(rows, g.sort.j, g.sort.dir, g.cols[g.sort.j].kind) : rows; }

  /* A list: a title, a few rows, and - opened - the whole of it with search, sorting on every column and a file.
     g = {id, title, sub, cols: [{label, kind, open}], rows, sort: {j, dir}, q, open (bool), more (rows drawn), unit, note,
          pin: rows that stay on top whatever the sort (the S&P 500)} */
  function gridHtml(g) {
    var all = shown(g), open = !!g.open, cap = open ? (g.more || PAGE) : (g.short || SHORT), rows = all.slice(0, cap);
    var h = '<div class="im-card' + (open ? " open" : "") + '" data-im-grid="' + esc(g.id) + '">';
    h += '<div class="im-cardhead"><button type="button" class="im-title" data-im-toggle="' + esc(g.id) + '" aria-expanded="' + open + '">' + esc(g.title) +
      ' <span class="im-n">' + group(g.rows.length) + " " + esc(g.unit || "rows") + "</span>" + '<span class="im-view">' + (open ? "show fewer" : (g.rows.length > (g.short || SHORT) ? "view all" : "open")) + "</span></button>" +
      (g.sub ? '<span class="im-cardsub">' + esc(g.sub) + "</span>" : "") + "</div>";
    if (open) {
      h += '<div class="im-tools"><input type="search" data-im-q="' + esc(g.id) + '" value="' + esc(g.q || "") + '" placeholder="Find in this list" aria-label="Find in ' + esc(g.title) + '">' +
        '<span class="im-count">' + group(all.length) + (all.length !== g.rows.length ? " of " + group(g.rows.length) : "") + " " + esc(g.unit || "rows") + "</span>" +
        '<button type="button" class="im-btn" data-im-csv="' + esc(g.id) + '">Download as a file</button></div>';
    }
    h += '<div class="im-scroll" tabindex="0"><table class="im-t" data-jh-nosort><thead><tr>' + g.cols.map(function (c, j) {
      var on = g.sort && g.sort.j === j, left = !c.kind || c.kind === "text" || c.kind === "list" || c.kind === "status" || c.kind === "date";
      return '<th class="' + (left ? "l" : "r") + '" aria-sort="' + (on ? (g.sort.dir === "asc" ? "ascending" : "descending") : "none") + '"' + (c.tip ? ' title="' + esc(c.tip) + '"' : "") +
        '><button type="button" data-im-sort="' + esc(g.id) + '" data-j="' + j + '">' + esc(c.label) + (on ? (g.sort.dir === "asc" ? " ▲" : " ▼") : "") + "</button></th>";
    }).join("") + "</tr></thead><tbody>" + (g.pin || []).concat(rows).map(function (r, i) {
      return (i < (g.pin || []).length ? '<tr class="im-pin">' : "<tr>") + g.cols.map(function (c, j) {
        var cv = cell(c.kind, r[j]), left = !c.kind || c.kind === "text" || c.kind === "list" || c.kind === "status" || c.kind === "date";
        var inner = esc(cv[0]);
        if (c.open && i >= (g.pin || []).length && r[c.key == null ? j : c.key] != null && r[c.key == null ? j : c.key] !== "") inner = '<button type="button" class="im-link" data-im-open="' + c.open + ":" + esc(r[c.key == null ? j : c.key]) + '">' + inner + "</button>";
        return '<td class="' + (left ? "l" : "r") + (cv[1] ? " " + cv[1] : "") + '">' + inner + "</td>";
      }).join("") + "</tr>";
    }).join("") + (rows.length ? "" : '<tr><td class="l im-none" colspan="' + g.cols.length + '">' + (g.rows.length ? "Nothing matches." : "None this period.") + "</td></tr>") + "</tbody></table></div>";
    if (open && all.length > rows.length) h += '<button type="button" class="im-btn im-morebtn" data-im-more="' + esc(g.id) + '">Show ' + group(Math.min(PAGE * 4, all.length - rows.length)) + " more of " + group(all.length) + "</button>";
    if (g.note) h += '<p class="im-note">' + esc(g.note) + "</p>";
    return h + "</div>";
  }

  /* ------------------------------------------------------------------------------------------------- pictures */
  function hatch(id) {
    return '<defs><pattern id="' + id + '" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><rect width="6" height="6" fill="' + OUT + '" fill-opacity="0.35"/>' +
      '<line x1="0" y1="0" x2="0" y2="6" stroke="' + OUT + '" stroke-width="3"/></pattern></defs>';
  }
  /* On a phone a picture is drawn narrow, so its letters stay readable instead of shrinking with it. */
  function narrow() { return typeof window !== "undefined" && window.innerWidth > 0 && window.innerWidth < 640; }
  /* Two bars a row from a centre line: what came in (solid, right) and what went out (hatched, left).
     rows = [{label, in, out, note}] */
  function pairBars(rows, id, fmt, words) {
    var f = fmt || money, max = 0, w = words || {};
    rows.forEach(function (r) { max = Math.max(max, r.in || 0, r.out || 0); });
    if (!rows.length || !max) return "";
    var phone = narrow(), W = phone ? 400 : 720, lab = phone ? 124 : 190, most = phone ? 18 : 28, mid = lab + (W - lab) / 2, half = (W - lab) / 2 - (phone ? 46 : 64), rh = 26, H = rows.length * rh + 26;
    var h = '<svg class="im-svg" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(w.aria || "Bought and sold, by row") + '">' + hatch(id) +
      '<text x="' + (mid - 8) + '" y="12" text-anchor="end" fill="' + DIM + '" font-size="10.5">' + esc(w.out || "sold") + '</text><text x="' + (mid + 8) + '" y="12" fill="' + DIM + '" font-size="10.5">' + esc(w.in || "bought") + "</text>";
    rows.forEach(function (r, i) {
      var y = 20 + i * rh, wi = half * (r.in || 0) / max, wo = half * (r.out || 0) / max;
      h += '<g><title>' + esc(r.label + ": bought " + f(r.in) + ", sold " + f(r.out) + (r.note ? " · " + r.note : "")) + "</title>" +
        '<text x="' + (lab - 8) + '" y="' + (y + 14) + '" text-anchor="end" fill="' + INK + '" font-size="12">' + esc(r.label.length > most ? r.label.slice(0, most - 1) + "…" : r.label) + "</text>" +
        '<rect x="' + (mid - wo).toFixed(1) + '" y="' + (y + 3) + '" width="' + wo.toFixed(1) + '" height="16" rx="2" fill="url(#' + id + ')" stroke="' + OUT + '" stroke-width="0.6"/>' +
        '<rect x="' + mid + '" y="' + (y + 3) + '" width="' + wi.toFixed(1) + '" height="16" rx="2" fill="' + IN + '"/>' +
        '<text x="' + (mid - wo - 5).toFixed(1) + '" y="' + (y + 15) + '" text-anchor="end" fill="' + MUTE + '" font-size="10.5">' + esc(f(r.out)) + "</text>" +
        '<text x="' + (mid + wi + 5).toFixed(1) + '" y="' + (y + 15) + '" fill="' + MUTE + '" font-size="10.5">' + esc(f(r.in)) + "</text></g>";
    });
    return h + '<line x1="' + mid + '" y1="16" x2="' + mid + '" y2="' + (H - 4) + '" stroke="' + LINE + '"/></svg>';
  }
  /* One signed bar a row from a centre line. rows = [{label, v, note}] */
  function signedBars(rows, id, fmt, labelWidth) {
    var f = fmt || moneySigned, max = 0;
    rows.forEach(function (r) { max = Math.max(max, Math.abs(r.v || 0)); });
    if (!rows.length || !max) return "";
    var phone = narrow(), W = phone ? 400 : 720, lab = phone ? 130 : labelWidth || 190, chars = Math.floor(lab / 6.8), mid = lab + (W - lab) / 2, half = (W - lab) / 2 - (phone ? 50 : 70), rh = 26, H = rows.length * rh + 26;
    var h = '<svg class="im-svg" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Net flow, by row">' + hatch(id) +
      '<text x="' + (mid - 8) + '" y="12" text-anchor="end" fill="' + DIM + '" font-size="10.5">money out</text><text x="' + (mid + 8) + '" y="12" fill="' + DIM + '" font-size="10.5">money in</text>';
    rows.forEach(function (r, i) {
      var y = 20 + i * rh, v = r.v || 0, w = half * Math.abs(v) / max;
      h += '<g><title>' + esc(r.label + ": " + f(v) + (r.note ? " · " + r.note : "")) + "</title>" +
        '<text x="' + (lab - 8) + '" y="' + (y + 14) + '" text-anchor="end" fill="' + INK + '" font-size="12">' + esc(r.label.length > chars ? r.label.slice(0, chars - 1) + "…" : r.label) + "</text>" +
        (v < 0 ? '<rect x="' + (mid - w).toFixed(1) + '" y="' + (y + 3) + '" width="' + w.toFixed(1) + '" height="16" rx="2" fill="url(#' + id + ')" stroke="' + OUT + '" stroke-width="0.6"/>'
          : '<rect x="' + mid + '" y="' + (y + 3) + '" width="' + w.toFixed(1) + '" height="16" rx="2" fill="' + IN + '"/>') +
        '<text x="' + (v < 0 ? (mid - w - 5).toFixed(1) : (mid + w + 5).toFixed(1)) + '" y="' + (y + 15) + '" text-anchor="' + (v < 0 ? "end" : "start") + '" fill="' + MUTE + '" font-size="10.5">' + esc(f(v)) + "</text></g>";
    });
    return h + '<line x1="' + mid + '" y1="16" x2="' + mid + '" y2="' + (H - 4) + '" stroke="' + LINE + '"/></svg>';
  }
  /* Columns over time; a negative column hangs below the line and is hatched. points = [{x, v, tip}] */
  function columns(points, id, opt) {
    opt = opt || {};
    if (!points.length) return "";
    var W = opt.W || (narrow() ? 400 : 720), H = opt.h || 170, padL = 6, padR = 6, top = 14, bot = 22, max = 0, min = 0;
    points.forEach(function (p) { max = Math.max(max, p.v || 0); min = Math.min(min, p.v || 0); });
    if (max === 0 && min === 0) return "";
    var span = max - min, zero = top + (H - top - bot) * (max / span), bw = (W - padL - padR) / points.length;
    var h = '<svg class="im-svg' + (opt.W ? " im-wide" : "") + '" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opt.label || "Over time") + '">' + hatch(id);
    points.forEach(function (p, i) {
      var v = p.v || 0, hh = (H - top - bot) * Math.abs(v) / span, x = padL + i * bw + bw * 0.12, w = Math.max(1, bw * 0.76);
      h += '<rect x="' + x.toFixed(1) + '" y="' + (v >= 0 ? zero - hh : zero).toFixed(1) + '" width="' + w.toFixed(1) + '" height="' + Math.max(0.6, hh).toFixed(1) + '" rx="1.5" fill="' + (v >= 0 ? IN : "url(#" + id + ")") + '"' +
        (v < 0 ? ' stroke="' + OUT + '" stroke-width="0.5"' : "") + "><title>" + esc(p.tip || (p.x + ": " + (opt.fmt || moneySigned)(v))) + "</title></rect>";
    });
    h += '<line x1="' + padL + '" y1="' + zero.toFixed(1) + '" x2="' + (W - padR) + '" y2="' + zero.toFixed(1) + '" stroke="' + DIM + '" stroke-width="0.8"/>';
    h += '<text x="' + padL + '" y="' + (H - 6) + '" fill="' + DIM + '" font-size="10.5">' + esc(points[0].x) + '</text><text x="' + (W - padR) + '" y="' + (H - 6) + '" text-anchor="end" fill="' + DIM + '" font-size="10.5">' + esc(points[points.length - 1].x) + "</text>";
    h += '<text x="' + padL + '" y="10" fill="' + DIM + '" font-size="10.5">' + esc((opt.fmt || moneySigned)(max)) + "</text>" + (min < 0 ? '<text x="' + (W - padR) + '" y="10" text-anchor="end" fill="' + DIM + '" font-size="10.5">low ' + esc((opt.fmt || moneySigned)(min)) + "</text>" : "");
    return h + "</svg>";
  }
  /* words: {in, out} where a desk's money in and out are not buying and selling (a fund's shares sold to investors and redeemed) */
  function key(words) {
    var w = words || {};
    return '<p class="im-key"><span class="im-sw" style="background:' + IN + '"></span>money in · ' + esc(w.in || "bought") + ' <span class="im-sw im-hatch"></span>money out · ' + esc(w.out || "sold") + "</p>";
  }
  function tile(label, big, sub, cls) {
    return '<div class="im-tile"><div class="im-lbl">' + esc(label) + '</div><div class="im-big' + (cls ? " " + cls : "") + '">' + esc(big) + '</div><div class="im-sub">' + esc(sub || "") + "</div></div>";
  }

  /* ------------------------------------------------------------------------------------- lists from documents */
  var STOCK_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Net bought", kind: "usds", tip: "Shares bought less shares sold by managers that filed in both quarters, at the filers' own median price" },
    { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Holders", kind: "int" }, { label: "Holders change", kind: "ints" }, { label: "New", kind: "int", tip: "Managers that hold it now and did not the quarter before" },
    { label: "Closed", kind: "int", tip: "Managers that held it the quarter before and do not now" }, { label: "Added", kind: "int" }, { label: "Cut", kind: "int" }, { label: "Held", kind: "usd" },
    { label: "Of shares out", kind: "pct" }, { label: "Industry" }];
  function stockRow(s) { return [s.t, s.n, s.net, s.buy, s.sell, s.h, (s.h || 0) - (s.hb || 0), s.new, s.closed, s.add, s.cut, s.val, s.out, s.ind || (s.etf ? "ETF" : null)]; }
  /* The column a list is ranked by stands right after the name, so it shows in a narrow card. */
  function lead(cols, rows, j, at) {
    if (j === at) return { cols: cols, rows: rows, j: j };
    function move(a) { var b = a.slice(), x = b.splice(j, 1)[0]; b.splice(at, 0, x); return b; }
    return { cols: move(cols).map(function (c) { return c.key == null ? c : { label: c.label, kind: c.kind, open: c.open, tip: c.tip, key: c.key === j ? at : c.key + (c.key < j && c.key >= at ? 1 : 0) }; }), rows: rows.map(move), j: at };
  }
  function board(id, title, sub, list, sortJ, dir, extra) {
    var L = lead(STOCK_COLS, (list || []).map(stockRow), sortJ, 2);
    var g = { id: id, title: title, sub: sub, cols: L.cols, rows: L.rows, sort: { j: L.j, dir: dir || "desc" }, unit: "names" };
    if (extra) for (var k in extra) if (k !== "sp") g[k] = extra[k];
    if (extra && extra.sp) g.pin = lead(STOCK_COLS, [stockRow(extra.sp)], sortJ, 2).rows;       // the S&P 500 first: the funds that track it, taken together
    return g;
  }
  var LIFE_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Holders now", kind: "int" }, { label: "Holders before", kind: "int" }, { label: "Held now", kind: "usd" }, { label: "Held before", kind: "usd" }, { label: "Industry" }];
  var OPT_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Shares under puts", kind: "sh" }, { label: "Shares under calls", kind: "sh" }, { label: "Holders", kind: "int" }, { label: "Held", kind: "usd" }, { label: "Net bought", kind: "usds" }];
  var GROUP_COLS = [{ label: "Name" }, { label: "Stocks", kind: "int" }, { label: "Held", kind: "usd" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Net bought", kind: "usds" },
    { label: "Net, of held", kind: "pcts" }, { label: "New positions", kind: "int" }, { label: "Closed", kind: "int" }, { label: "Bought most", kind: "list" }, { label: "Sold most", kind: "list" }];
  var MOVE_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Manager", open: "m", key: 7 }, { label: "Dollars", kind: "usds" }, { label: "Shares", kind: "shs" }, { label: "Change", kind: "pcts" }, { label: "What", kind: "status" }];
  var MANAGER_COLS = [{ label: "Manager", open: "m", key: 13 }, { label: "Holds", kind: "usd" }, { label: "Positions", kind: "int" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Net bought", kind: "usds" },
    { label: "New", kind: "int" }, { label: "Closed", kind: "int" }, { label: "Added", kind: "int" }, { label: "Cut", kind: "int" }, { label: "Largest buy", kind: "pair" }, { label: "Largest sale", kind: "pair" }, { label: "Filed", kind: "date" }];
  function managerRow(m) { return [m.name, m.value, m.n, m.bought, m.sold, m.net, m.new, m.closed, m.added, m.cut, m.top_buy, m.top_sell, m.filed, m.cik]; }

  function institutionsLists(H) {
    var b = H.boards || {}, out = [], sp = { sp: H.sp500 };
    out.push(board("i-bought", "Bought most", "net dollars, managers in both quarters", b.bought, 2, "desc", sp));
    out.push(board("i-sold", "Sold most", "net dollars, managers in both quarters", b.sold, 2, "asc", sp));
    out.push(board("i-new", "Most new positions", "managers that hold it now and did not before", b.new_positions, 7, "desc", sp));
    out.push(board("i-closed", "Most closed positions", "managers that held it before and do not now", b.closed_positions, 8, "desc", sp));
    out.push(board("i-up", "Holders rising", "count of managers holding it, against the quarter before", b.holders_up, 6, "desc", sp));
    out.push(board("i-down", "Holders falling", "count of managers holding it, against the quarter before", b.holders_down, 6, "asc", sp));
    out.push(board("i-etfb", "ETFs institutions bought", "net dollars", b.etfs_bought, 2, "desc", sp));
    out.push(board("i-etfs", "ETFs institutions sold", "net dollars", b.etfs_sold, 2, "asc", sp));
    out.push(board("i-held", "Held by the most managers", "", b.most_held, 5, "desc", sp));
    out.push(board("i-large", "Largest positions of all managers together", "", b.largest, 11, "desc", sp));
    return out;
  }
  function optionLists(H) {
    var b = H.boards || {};
    function rows(list) { return (list || []).map(function (s) { return [s.t, s.n, s.puts, s.calls, s.h, s.val, s.net]; }); }
    return [{ id: "i-puts", title: "Most shares under puts", sub: "listed put options managers report, in shares of the stock", cols: OPT_COLS, rows: rows(b.puts), sort: { j: 2, dir: "desc" }, unit: "names" },
      { id: "i-calls", title: "Most shares under calls", sub: "listed call options managers report, in shares of the stock", cols: OPT_COLS, rows: rows(b.calls), sort: { j: 3, dir: "desc" }, unit: "names" }];
  }
  function lifeLists(H) {
    var b = H.boards || {};
    function rows(list) { return (list || []).map(function (s) { return [s.t, s.n, s.h, s.hb, s.val, s.valb, s.ind || (s.etf ? "ETF" : null)]; }); }
    return [{ id: "i-listed", title: "New listings", sub: "nearly nobody held them the quarter before: IPOs and spin-offs, not counted as buying", cols: LIFE_COLS, rows: rows(b.new_listings), sort: { j: 4, dir: "desc" }, unit: "names" },
      { id: "i-gone", title: "Gone", sub: "nearly nobody holds them now: acquired or delisted, not counted as selling", cols: LIFE_COLS, rows: rows(b.gone), sort: { j: 5, dir: "desc" }, unit: "names" }];
  }
  function groupList(id, title, sub, list, withSector) {
    var cols = GROUP_COLS.slice();
    if (withSector) cols.splice(1, 0, { label: "Sector" });
    return { id: id, title: title, sub: sub, cols: cols, unit: withSector ? "industries" : "sectors", sort: { j: withSector ? 6 : 5, dir: "desc" }, short: withSector ? 12 : 11,
      rows: (list || []).map(function (g) { var r = [g.name, g.n, g.val, g.buy, g.sell, g.net, g.net_pct, g.new, g.closed, g.bought_most, g.sold_most]; if (withSector) r.splice(1, 0, g.sector || null); return r; }) };
  }
  function moveList(id, title, sub, list, dir) {
    return { id: id, title: title, sub: sub, cols: MOVE_COLS, unit: "moves", sort: { j: 3, dir: dir }, rows: (list || []).map(function (m) { return [m.t, m.name, m.manager, m.usd, m.sh, m.pct, m.status, m.cik]; }) };
  }
  function managerList(id, title, sub, list, j, dir) {
    return { id: id, title: title, sub: sub, cols: MANAGER_COLS, unit: "managers", sort: { j: j, dir: dir }, rows: (list || []).map(managerRow) };
  }
  /* The whole tables (columnar documents) as lists. */
  function allStocks(doc) {
    var c = doc.columns, ix = {};
    c.forEach(function (k, i) { ix[k] = i; });
    return { id: "i-all", title: "Every security", sub: "the whole table: " + quarter(doc.period) + " against " + quarter(doc.prior), cols: STOCK_COLS.concat([{ label: "Sector" }, { label: "Shares held", kind: "sh" }, { label: "Price", kind: "px" },
      { label: "Under puts", kind: "sh" }, { label: "Under calls", kind: "sh" }, { label: "Note" }]), unit: "securities", sort: { j: 11, dir: "desc" }, open: true,
      rows: doc.rows.map(function (r) { return [r[ix.t], r[ix.n], r[ix.net], r[ix.buy], r[ix.sell], r[ix.h], (r[ix.h] || 0) - (r[ix.hb] || 0), r[ix.new], r[ix.closed], r[ix.add], r[ix.cut], r[ix.val], r[ix.out],
        r[ix.ind] || (r[ix.etf] ? "ETF" : null), r[ix.sec], r[ix.sh], r[ix.px], r[ix.puts], r[ix.calls], r[ix.life] || (r[ix.split] ? "split " + r[ix.split] : null)]; }) };
  }
  function allManagers(doc) {
    var c = doc.columns, ix = {};
    c.forEach(function (k, i) { ix[k] = i; });
    return { id: "i-allm", title: "Every manager", sub: "the whole table; the " + group(doc.paged || 0) + " largest open on their own page", cols: MANAGER_COLS, unit: "managers", sort: { j: 1, dir: "desc" }, open: true,
      rows: doc.rows.map(function (r) { return [r[ix.name], r[ix.value], r[ix.n], r[ix.bought], r[ix.sold], r[ix.net], r[ix.new], r[ix.closed], r[ix.added], r[ix.cut], r[ix.top_buy], r[ix.top_sell], r[ix.filed], r[ix.cik]]; }) };
  }

  var FUND_COLS = [{ label: "Fund", open: "f" }, { label: "Name" }, { label: "Issuer" }, { label: "Class" }, { label: "1 day", kind: "usds" }, { label: "5 days", kind: "usds" }, { label: "20 days", kind: "usds" },
    { label: "5 days, of assets", kind: "pcts", tip: "The flow against the fund's assets before or after it, whichever is larger" }, { label: "Assets", kind: "usd" }, { label: "Run", kind: "run", tip: "Days in a row of money in, or of money out" }, { label: "As of", kind: "date" }, { label: "Source", tip: "issuer = the fund issuer's own shares outstanding; etfg = ETF Global's daily file; fmp = an estimate from FMP's shares, which lag" },
    { label: "Note", tip: "A share split taken out, shares created and redeemed again within days (a heartbeat trade, counted only for what stayed), or a day set aside; the fund's own page has the whole note" }];
  function fundRow(f) { return [f.t, f.name, f.issuer, f.cls, f.w1, f.w5, f.w20, f.p5, f.aum, f.run, f.as_of, f.src, f.note || null]; }
  function fundBoard(id, title, sub, list, j, dir) { var L = lead(FUND_COLS, (list || []).map(fundRow), j, 2); return { id: id, title: title, sub: sub, cols: L.cols, unit: "funds", sort: { j: L.j, dir: dir }, rows: L.rows }; }
  var FGROUP_COLS = [{ label: "Name" }, { label: "Funds", kind: "int" }, { label: "Assets", kind: "usd" }, { label: "1 day", kind: "usds" }, { label: "5 days", kind: "usds" }, { label: "20 days", kind: "usds" }, { label: "60 days", kind: "usds" },
    { label: "5 days, of assets", kind: "pcts" }, { label: "Funds with money in", kind: "int" }, { label: "With money out", kind: "int" }, { label: "Most in", kind: "list" }, { label: "Most out", kind: "list" }];
  function fundGroup(id, title, sub, list, unit, short) {
    return { id: id, title: title, sub: sub, cols: FGROUP_COLS, unit: unit, short: short || SHORT, sort: { j: 2, dir: "desc" },
      rows: (list || []).map(function (g) { return [g.name, g.n, g.aum, g.w1, g.w5, g.w20, g.w60, g.pct5, g.in5, g.out5, g.top_in, g.top_out]; }) };
  }
  function flowLists(U) {
    var b = U.boards || {};
    return [fundBoard("f-in1", "Largest inflows, 1 day", "", b.in1, 4, "desc"), fundBoard("f-out1", "Largest outflows, 1 day", "", b.out1, 4, "asc"),
      fundBoard("f-in5", "Largest inflows, 5 days", "", b.in5, 5, "desc"), fundBoard("f-out5", "Largest outflows, 5 days", "", b.out5, 5, "asc"),
      fundBoard("f-in20", "Largest inflows, 20 days", "", b.in20, 6, "desc"), fundBoard("f-out20", "Largest outflows, 20 days", "", b.out20, 6, "asc"),
      fundBoard("f-inp", "Largest inflows against the fund's size, 5 days", "funds of $100 million and more", b.in5_pct, 7, "desc"), fundBoard("f-outp", "Largest outflows against the fund's size, 5 days", "funds of $100 million and more", b.out5_pct, 7, "asc"),
      fundBoard("f-runin", "Longest runs of money in", "days in a row", b.runs_in, 9, "desc"), fundBoard("f-runout", "Longest runs of money out", "days in a row", b.runs_out, 9, "asc")];
  }
  function allFunds(doc) {
    var c = doc.columns, ix = {};
    c.forEach(function (k, i) { ix[k] = i; });
    return { id: "f-all", title: "Every fund", sub: "the whole table, as of " + day(doc.as_of), unit: "funds", sort: { j: 8, dir: "desc" }, open: true,
      cols: FUND_COLS.concat([{ label: "60 days", kind: "usds" }, { label: "Category" }, { label: "Focus" }, { label: "Region" }, { label: "Leveraged", kind: "bool" }, { label: "Active", kind: "bool" }, { label: "Holdings", kind: "int" }, { label: "Current", kind: "bool" }]),
      rows: doc.rows.map(function (r) { return [r[ix.t], r[ix.name], r[ix.issuer], r[ix.cls], r[ix.w1], r[ix.w5], r[ix.w20], r[ix.p5], r[ix.aum], r[ix.run], r[ix.as_of], r[ix.src], ix.note == null ? null : r[ix.note], r[ix.w60], r[ix.cat], r[ix.focus], r[ix.region], r[ix.lev], r[ix.active], r[ix.n_hold], r[ix.current]]; }) };
  }
  var LOOK_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Funds' buying, 5 days", kind: "usds", tip: "Each unleveraged fund's 5-day flow times its weight in the stock" }, { label: "1 day", kind: "usds" }, { label: "20 days", kind: "usds" },
    { label: "5 days, of market value", kind: "bp" }, { label: "Funds holding", kind: "int" }, { label: "Funds own, of shares", kind: "pct" }, { label: "Funds hold", kind: "usd" }, { label: "Industry" }];
  function lookRow(s) { return [s.t, s.n, s.lt5, s.lt1, s.lt20, s.lt5_bp, s.funds, s.out, s.val, s.ind]; }
  function lookLists(U) {
    var l = U.lookthrough || {};
    function g(id, title, sub, list, j, dir) { var L = lead(LOOK_COLS, (list || []).map(lookRow), j, 2); return { id: id, title: title, sub: sub, cols: L.cols, unit: "stocks", sort: { j: L.j, dir: dir }, rows: L.rows }; }
    return [g("l-b", "Stocks funds' inflows are buying", "dollars, 5 days", l.bought, 2, "desc"), g("l-s", "Stocks funds' outflows are selling", "dollars, 5 days", l.sold, 2, "asc"),
      g("l-bb", "Bought hardest against their size", "5 days, in hundredths of a percent of market value; $2 billion and more", l.bought_bp, 5, "desc"),
      g("l-sb", "Sold hardest against their size", "5 days, in hundredths of a percent of market value; $2 billion and more", l.sold_bp, 5, "asc"),
      g("l-own", "Stocks funds own most of", "share of the company's shares held by US-listed funds; $1 billion and more", l.most_owned, 7, "desc")];
  }
  function allLook(doc) {
    var c = doc.columns, ix = {};
    c.forEach(function (k, i) { ix[k] = i; });
    return { id: "l-all", title: "Every security a fund holds", sub: "the whole table, as of " + day(doc.as_of), cols: LOOK_COLS.concat([{ label: "Sector" }, { label: "Market value", kind: "usd" }, { label: "Is a fund", kind: "bool" }]), unit: "securities",
      sort: { j: 8, dir: "desc" }, open: true, rows: doc.rows.map(function (r) { return [r[ix.t], r[ix.n], r[ix.lt5], r[ix.lt1], r[ix.lt20], r[ix.lt5_bp], r[ix.funds], r[ix.out], r[ix.val], r[ix.ind], r[ix.sec], r[ix.cap], r[ix.etf]]; }) };
  }

  /* -------------------------------------------------------------------------------------------------- sheets */
  var HOLDER_COLS = [{ label: "Manager", open: "m", key: 7 }, { label: "Shares", kind: "sh" }, { label: "Worth", kind: "usd" }, { label: "Change, shares", kind: "shs" }, { label: "Change", kind: "pcts" }, { label: "Change, dollars", kind: "usds" }, { label: "What", kind: "status" }];
  function holderRows(list) { return (list || []).map(function (h) { return [h[1], h[2], h[3], h[4], h[5], h[6], h[7], h[0]]; }); }
  function tickerLists(T) {
    return [].concat((T.followed || []).length ? [{ id: "t-big", title: "The big names in it", sub: "followed managers that hold it or left it", cols: HOLDER_COLS, rows: holderRows(T.followed), sort: { j: 2, dir: "desc" }, unit: "managers", short: 10,
      note: "Banks and index houses hold mostly for clients and indexes." }] : [], [{ id: "t-hold", title: "Largest holders", sub: quarter(T.period), cols: HOLDER_COLS, rows: holderRows(T.holders), sort: { j: 1, dir: "desc" }, unit: "managers", short: 10 },
      { id: "t-buy", title: "Largest buyers", sub: "against " + quarter(T.prior), cols: HOLDER_COLS, rows: holderRows(T.buyers), sort: { j: 5, dir: "desc" }, unit: "managers" },
      { id: "t-sell", title: "Largest sellers", sub: "against " + quarter(T.prior), cols: HOLDER_COLS, rows: holderRows(T.sellers), sort: { j: 5, dir: "asc" }, unit: "managers" }]);
  }
  function tickerTiles(T) {
    var s = T.summary;
    if (T.life) {
      return tile("Managers holding", count(s.holders), count(s.holders_before) + " the quarter before") + tile("They hold", money(s.value), shares(s.shares) + " shares" + (isNum(s.pct_out) ? " · " + pct(s.pct_out, 1) + " of shares out" : "")) +
        tile(T.life === "gone" ? "Gone" : "New listing", T.life === "gone" ? "acquired or delisted" : "IPO or spin-off", "not counted as buying or selling");
    }
    return tile("Managers holding", count(s.holders), countSigned(s.holders - s.holders_before) + " against " + quarter(T.prior)) +
      tile("They hold", money(s.value), shares(s.shares) + " shares" + (isNum(s.pct_out) ? " · " + pct(s.pct_out, 1) + " of shares out" : "")) +
      tile("Net bought", moneySigned(s.net_usd), "bought " + money(s.bought_usd) + ", sold " + money(s.sold_usd), sign(s.net_usd)) +
      tile("New · closed", count(s.new) + " · " + count(s.closed), "managers opening and closing a position") +
      tile("Added · cut", count(s.added) + " · " + count(s.cut), count(s.unchanged) + " unchanged") +
      tile("Puts · calls", shares(s.put_sh) + " · " + shares(s.call_sh), "shares under listed options, " + count(s.put_holders) + " and " + count(s.call_holders) + " managers");
  }
  function quartersPicture(T) {
    var q = T.quarters || [];
    if (q.length < 2) return "";
    return '<div class="im-pic"><h3>Managers holding it, quarter by quarter</h3>' + columns(q.map(function (x) { return { x: quarter(x[0]), v: x[1], tip: quarter(x[0]) + ": " + count(x[1]) + " managers, " + shares(x[2]) + " shares, " + money(x[3]) }; }),
      "im-h-q", { fmt: count, label: "Managers holding it by quarter", h: 150 }) + "</div>";
  }
  var SFUND_COLS = [{ label: "Fund", open: "f" }, { label: "Name" }, { label: "Issuer" }, { label: "Shares", kind: "sh" }, { label: "Weight in the fund", kind: "pct" }, { label: "Worth", kind: "usd" }, { label: "Fund's flow, 5 days", kind: "usds" }, { label: "Fund's assets", kind: "usd" }];
  function stockFundsList(S) {
    return { id: "t-funds", title: "Funds holding it", sub: "the largest positions of " + group(S.n_funds) + " funds", cols: SFUND_COLS, rows: (S.funds || []).map(function (f) { return f.slice(); }), sort: { j: 5, dir: "desc" }, unit: "funds", short: 10 };
  }
  var MHOLD_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Industry" }, { label: "Shares", kind: "sh" }, { label: "Worth", kind: "usd" }, { label: "Of the book", kind: "pct" }, { label: "Change, shares", kind: "shs" }, { label: "Change", kind: "pcts" },
    { label: "Change, dollars", kind: "usds" }, { label: "What", kind: "status" }];
  function managerLists(M) {
    var opt = (M.options || []).filter(function (o) { return o[2] || o[4] || o[6] || o[7]; });
    return [{ id: "m-hold", title: "Largest positions", sub: quarter(M.period), cols: MHOLD_COLS, rows: M.holdings || [], sort: { j: 4, dir: "desc" }, unit: "positions", short: 12 },
      { id: "m-buy", title: "Largest buys", sub: "against " + quarter(M.prior), cols: MHOLD_COLS, rows: M.buys || [], sort: { j: 8, dir: "desc" }, unit: "positions" },
      { id: "m-sell", title: "Largest sales", sub: "against " + quarter(M.prior), cols: MHOLD_COLS, rows: M.sells || [], sort: { j: 8, dir: "asc" }, unit: "positions" }].concat(opt.length ? [{ id: "m-opt", title: "Puts and calls", sub: "listed options it reports, sized by the shares they cover", cols: MOPT_COLS,
        rows: opt.map(function (o) { return [o[0], o[1], o[3], o[5], o[6], o[7], o[2], o[4]]; }), sort: { j: 2, dir: "desc" }, unit: "names", note: "Not what was paid for them, and a 13F does not say whether an option is bought to protect a holding or as a bet." }] : []);
  }
  var MOPT_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Under puts", kind: "usd" }, { label: "Under calls", kind: "usd" }, { label: "Puts before", kind: "usd" }, { label: "Calls before", kind: "usd" }, { label: "Shares, puts", kind: "sh" }, { label: "Shares, calls", kind: "sh" }];
  var FHOLD_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Weight", kind: "pct" }, { label: "Shares", kind: "sh" }, { label: "Worth", kind: "usd" }];
  var FCHG_COLS = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Now", kind: "sh" }, { label: "Before", kind: "sh" }, { label: "Change", kind: "shs" }, { label: "Dollars", kind: "usds" }, { label: "What", kind: "status" }];
  function fundLists(F) {
    var out = [{ id: "fd-hold", title: "Holdings", sub: (F.holdings.n > F.holdings.rows.length ? "the largest " + F.holdings.rows.length + " of " + group(F.holdings.n) : group(F.holdings.n) + " lines") +
      (F.holdings.as_of ? ", as of " + day(F.holdings.as_of) : "") + (F.holdings.source ? " · " + F.holdings.source : ""), cols: FHOLD_COLS, rows: F.holdings.rows || [], sort: { j: 2, dir: "desc" }, unit: "lines", short: 15 }];
    if (F.mix && F.mix.length) {
      out.push({ id: "fd-mix", title: "What its lines are", sub: "stocks, bonds, cash and the rest, as a share of what it holds", cols: [{ label: "What the lines are" }, { label: "Share of the fund", kind: "pct" }], rows: F.mix, sort: { j: 1, dir: "desc" }, unit: "classes", short: 10 });
    }
    if (F.changes && F.changes.lines && F.changes.lines.length) {
      out.push({ id: "fd-chg", title: "What it bought and sold", sub: "between its holdings of " + day(F.changes.since) + " and " + day(F.holdings.as_of), cols: FCHG_COLS, rows: F.changes.lines, sort: { j: 5, dir: "desc" }, unit: "lines", short: 12 });
    }
    var cols = [{ label: "Day", kind: "date" }, { label: "Flow", kind: "usds" }, { label: "Shares outstanding", kind: "int" }, { label: "NAV", kind: "px" }, { label: "Source" }];
    out.push({ id: "fd-days", title: "Day by day", sub: "the fund's own reported days", cols: cols, rows: (F.series || []).slice().reverse(), sort: { j: 0, dir: "desc" }, unit: "days", short: 10 });
    return out;
  }
  function fundTiles(F) {
    return tile("Assets", money(F.aum), shares(F.shares) + " shares at $" + (isNum(F.nav) ? F.nav.toFixed(2) : DASH)) + tile("1 day", moneySigned(F.w1), "as of " + day(F.as_of), sign(F.w1)) +
      tile("5 days", moneySigned(F.w5), isNum(F.p5) ? pctSigned(F.p5) + " of assets" : "", sign(F.w5)) + tile("20 days", moneySigned(F.w20), isNum(F.p20) ? pctSigned(F.p20) + " of assets" : "", sign(F.w20)) +
      tile("60 days", moneySigned(F.w60), F.days + " days on file", sign(F.w60)) + tile("Run", cell("run", F.run)[0], "source: " + sourceWord(F.src), sign(F.run));
  }
  function sourceWord(s) { return s === "issuer" ? "the issuer's own shares outstanding" : s === "etfg" ? "ETF Global's daily file" : s === "copy" ? "the issuer's own net assets, as FMP carries them" : s === "fmp" ? "an estimate from FMP's shares" : (s || DASH); }

  /* ---------------------------------------------------------------------------------------------------- mount */
  /* ---------------------------------------------------------------------------------------------------- pages */
  function pairsHtml(L, lists) { return '<div class="im-two">' + lists.map(L).join("") + "</div>"; }
  function lazyHtml(id, label, what) { return '<div class="im-card"><button type="button" class="im-title" data-im-load="' + id + '">' + esc(label) + ' <span class="im-view">open</span></button><span class="im-cardsub">' + esc(what) + "</span></div>"; }
  function institutionsHtml(H, L) {
    L = L || gridHtml;
    if (!H) return '<p class="im-none">The institutions document is not on file yet.</p>';
    var t = H.totals, q = H.quality, h = "";
    h += '<p class="im-asof">' + esc(quarter(H.period)) + " (holdings as of " + esc(day(H.period)) + ") against " + esc(quarter(H.prior)) + " · " + count(t.managers) + " managers filed, " + count(t.managers_in_both) + " in both quarters · SEC Form 13F</p>";
    h += '<div class="im-tiles">' + tile("Managers", count(t.managers), count(t.managers_in_both) + " filed in both quarters") + tile("They hold", money(t.value_usd), "stocks " + money(t.stocks_value_usd) + ", ETFs " + money(t.etfs_value_usd)) +
      tile("Bought", money(t.bought_usd), "by managers in both quarters", "in") + tile("Sold", money(t.sold_usd), "by managers in both quarters", "out") +
      tile("Net bought", moneySigned(t.net_usd), "stocks " + moneySigned(t.stocks_net_usd) + ", ETFs " + moneySigned(t.etfs_net_usd), sign(t.net_usd)) +
      tile("New listings · gone", money(t.new_listings_value_usd) + " · " + money(t.gone_value_usd), "counted apart from buying and selling") + "</div>";
    var sec = (H.sectors || []).slice(0, 11);
    h += '<h2>Sectors <span class="sub">what managers bought and sold, in dollars</span></h2>' + key() + '<div class="im-pic">' +
      pairBars(sec.map(function (g) { return { label: g.name, in: g.buy, out: g.sell, note: "net " + moneySigned(g.net) }; }), "im-h-sec") + "</div>" + L(groupList("i-sec", "Sectors", "", H.sectors, false)) +
      L(groupList("i-ind", "Industries", "", H.industries, true));
    h += '<h2>Stocks and ETFs <span class="sub">net dollars and counts of managers</span></h2>' + pairsHtml(L, institutionsLists(H));
    h += lazyHtml("i-all", "Every security", "the whole table: every ticker a manager holds, all columns") + '<div id="im-slot-i-all"></div>';
    h += '<h2>Largest single moves <span class="sub">one manager, one name</span></h2>' + pairsHtml(L, [moveList("i-mb", "Largest buys", "", (H.moves || {}).buys, "desc"), moveList("i-ms", "Largest sales", "", (H.moves || {}).sells, "asc")]);
    var m = H.managers || {};
    h += '<h2>Managers</h2>' + L(managerList("i-ml", "Largest managers", "by what they hold", m.largest, 1, "desc")) +
      pairsHtml(L, [managerList("i-mbm", "Bought most", "net dollars", m.bought_most, 5, "desc"), managerList("i-msm", "Sold most", "net dollars", m.sold_most, 5, "asc")]) +
      lazyHtml("i-allm", "Every manager", "the whole table: every 13F filer") + '<div id="im-slot-i-allm"></div>';
    h += '<h2>Options <span class="sub">listed puts and calls managers report</span></h2>' + pairsHtml(L, optionLists(H));
    h += '<h2>New listings and delistings</h2>' + pairsHtml(L, lifeLists(H));
    h += '<h2>How to read this</h2><div class="im-card im-text"><p>' + esc(H.note || "") + "</p><p>" +
      esc(count(q.rows_value_and_shares_disagree) + " rows whose value and share count disagree with every other filer's price were set aside; " + count(q.splits_read) + " share splits were read from the filings; " +
        count(q.same_security_new_cusip) + " securities that changed identifier were joined; " + count(q.managers_whose_book_changed_size) + " managers whose book changed size more than four-fold are not counted as buying or selling; " +
        pct(q.named_share_pct) + " of the dollars held are named by ticker.") + "</p><p>" +
      esc("Quarters on file: " + (H.quarters || []).map(function (x) { return quarter(x.period) + " (" + count(x.filers) + ")"; }).join(", ") + ". Generated " + String(H.generated_at || "").replace("T", " ").slice(0, 16) + " UTC.") + "</p></div>";
    return h;
  }
  function flowsHtml(U, L) {
    L = L || gridHtml;
    if (!U) return '<p class="im-none">The fund flows document is not on file yet.</p>';
    var t = U.totals, s = U.sources || {}, by = U.by || {}, h = "";
    h += '<p class="im-asof">As of ' + esc(day(U.as_of)) + " · " + count(t.current) + " funds with a current reading of " + count(t.funds) + " US-listed · flow = shares created or redeemed × NAV</p>";
    h += '<div class="im-tiles">' + tile("Funds", count(t.current), money(t.aum) + " of assets") + tile("1 day", moneySigned(t.w1), "all funds together", sign(t.w1)) + tile("5 days", moneySigned(t.w5), count(t.in5) + " funds in, " + count(t.out5) + " out", sign(t.w5)) +
      tile("20 days", moneySigned(t.w20), "", sign(t.w20)) + tile("From issuers' own figures", count((s.funds || {}).issuer || 0) + " funds", money((s.aum_usd || {}).issuer || 0) + " of assets") +
      tile("From ETF Global · estimated", count((s.funds || {}).etfg || 0) + " · " + count((s.funds || {}).fmp || 0), "ETF Global's daily file · FMP's shares") +
      ((s.funds || {}).copy ? tile("From issuers' net assets", count(s.funds.copy) + " funds", money((s.aum_usd || {}).copy || 0) + " of assets, as FMP carries them") : "") + "</div>";
    var cls = (by.asset_class || []).filter(function (g) { return g.name !== "Not classified"; });
    h += '<h2>Asset classes <span class="sub">net flow, 5 days</span></h2>' + key() + '<div class="im-pic">' + signedBars(cls.map(function (g) { return { label: g.name, v: g.w5, note: count(g.n) + " funds, " + money(g.aum) }; }), "im-h-cls") + "</div>" +
      L(fundGroup("f-cls", "Asset classes", "", by.asset_class, "classes", 8));
    var cat = (by.category || []).filter(function (g) { return g.name !== "Not classified"; }).slice().sort(function (a, b) { return Math.abs(b.w5) - Math.abs(a.w5); }).slice(0, 14);
    h += '<h2>Categories <span class="sub">the fourteen that moved most, 5 days</span></h2><div class="im-pic">' + signedBars(cat.map(function (g) { return { label: g.name, v: g.w5, note: count(g.n) + " funds, " + money(g.aum) }; }), "im-h-cat", null, 250) + "</div>" +
      L(fundGroup("f-cat", "Categories", "", by.category, "categories", 10)) + L(fundGroup("f-focus", "What the funds focus on", "", by.focus, "focuses", 10));
    h += '<h2>Funds <span class="sub">where the money went</span></h2>' + pairsHtml(L, flowLists(U)) + L(fundBoard("f-large", "Largest funds", "", (U.boards || {}).largest, 8, "desc")) +
      lazyHtml("f-all", "Every fund", "the whole table: every US-listed fund, all columns") + '<div id="im-slot-f-all"></div>';
    h += '<h2>Issuers, regions, leverage, management</h2>' + L(fundGroup("f-iss", "Issuers", "", by.issuer, "issuers", 10)) +
      pairsHtml(L, [fundGroup("f-reg", "Regions", "", by.region, "regions"), fundGroup("f-lev", "Leveraged and unleveraged", "", by.leverage, "kinds"), fundGroup("f-act", "Active and passive", "", by.management, "kinds")]);
    h += '<h2>How to read this</h2><div class="im-card im-text"><p>' + esc(U.note || "") + "</p><p>" + esc(count(s.splits_taken_out || 0) + " share splits were taken out of the series and " + count(s.days_set_aside || 0) +
      " days whose flow exceeded 60% of a fund's assets were set aside; " + count(s.round_trips_netted || 0) + " round trips of shares created and redeemed again within days (heartbeat trades) count only for what stayed. Holdings: " + Object.keys(s.holdings || {}).map(function (k) { return count(s.holdings[k]) + " funds from " + (k === "none" ? "no source" : k); }).join(", ") +
      ". Generated " + String(U.generated_at || "").replace("T", " ").slice(0, 16) + " UTC.") + "</p></div>";
    return h;
  }
  function lookHtml(U, L) {
    L = L || gridHtml;
    if (!U) return '<p class="im-none">The fund holdings document is not on file yet.</p>';
    var h = '<p class="im-asof">As of ' + esc(day(U.as_of)) + " · each unleveraged fund's flow times its weight in a stock: what the fund must buy or sell to stay in proportion</p>" + key();
    var b = ((U.lookthrough || {}).bought || []).slice(0, 10), s = ((U.lookthrough || {}).sold || []).slice(0, 10);
    h += '<div class="im-pic">' + signedBars(b.concat(s.slice().reverse()).map(function (x) { return { label: x.t + " " + (x.n || ""), v: x.lt5, note: count(x.funds) + " funds hold it" }; }), "im-h-lt", null, 250) + "</div>";
    h += pairsHtml(L, lookLists(U)) + lazyHtml("l-all", "Every security a fund holds", "the whole table, all columns") + '<div id="im-slot-l-all"></div>';
    var cls = (U.lookthrough || {}).classes || [];
    if (cls.length) {
      /* every line of every fund - stocks, bonds, bills, cash, swaps - and what the funds' flows put into each */
      h += '<h2>Every asset class <span class="sub">what the funds hold, line by line, and where their flows went · 5 days</span></h2>' + key() + '<div class="im-pic">' +
        signedBars(cls.filter(function (c) { return c.name !== "Not told"; }).map(function (c) { return { label: c.name, v: c.lt5, note: "funds hold " + money(c.val) + " of it" }; }), "im-h-lc", null, 250) + "</div>" +
        L({ id: "l-cls", title: "Asset classes, line by line", sub: "each unleveraged fund's flow times the share of it in that class", cols: [{ label: "What the lines are" }, { label: "Funds' flows into it, 5 days", kind: "usds" },
          { label: "1 day", kind: "usds" }, { label: "20 days", kind: "usds" }, { label: "Held by funds", kind: "usd" }, { label: "Funds with 1% or more in it", kind: "int" }],
        rows: cls.map(function (c) { return [c.name, c.lt5, c.lt1, c.lt20, c.val, c.funds]; }), sort: { j: 4, dir: "desc" }, unit: "classes", short: 12 });
    }
    h += '<div class="im-card im-text"><p>Type a fund’s ticker in the box above to open its holdings, its daily flows and what it bought and sold since it last published; type a stock’s ticker to see every fund that holds it.</p></div>';
    return h;
  }
  function sheetHtml(sh, docs, L) {
    L = L || gridHtml;
    var h = '<button type="button" class="im-btn im-back" data-im-back="1">← Back to the desk</button>';
    if (sh.kind === "m") {
      var M = docs["data/institutions/m/" + sh.id + ".json"];
      if (M === undefined) return h + '<p class="im-none">Reading the manager…</p>';
      if (!M) return h + '<p class="im-none">This manager has no page of its own: only the ' + "largest managers do. Its row is in “Every manager”.</p>";
      h += '<h2 class="im-sheet">' + esc(M.name) + ' <span class="sub">13F manager · ' + esc(quarter(M.period)) + (M.filed ? ", filed " + esc(day(M.filed)) : "") + (M.amended ? " · amended" : "") + (M.thousands ? " · files in thousands" : "") + "</span></h2>";
      h += '<div class="im-tiles">' + tile("Holds", money(M.value), count(M.n) + " positions") + tile("Bought", money(M.bought), M.comparable ? "against " + quarter(M.prior) : "not compared: no like filing the quarter before", "in") +
        tile("Sold", money(M.sold), "", "out") + tile("Net bought", moneySigned(M.net), "", sign(M.net)) + tile("New · closed", count(M.new) + " · " + count(M.closed), "positions") + tile("Added · cut", count(M.added) + " · " + count(M.cut), "positions") + "</div>";
      var sec = (M.sectors || []).slice(0, 12);
      h += '<div class="im-pic"><h3>Its book by sector, and where it added and cut</h3>' + signedBars(sec.map(function (x) { return { label: x[0], v: x[2], note: "holds " + money(x[1]) }; }), "im-h-msec") + "</div>" + key();
      return h + managerLists(M).map(L).join("");
    }
    if (sh.kind === "t") {
      var T = docs["data/institutions/t/" + sh.id + ".json"], S = docs["data/etf-universe/s/" + sh.id + ".json"], F = docs["data/etf-universe/f/" + sh.id + ".json"];
      if (T === undefined || S === undefined || F === undefined) return h + '<p class="im-none">Reading ' + esc(sh.id) + "…</p>";
      var name = (T && T.name) || (F && F.name) || (S && S.name) || "";
      h += '<h2 class="im-sheet">' + esc(sh.id) + ' <span class="sub">' + esc(name) + (T && T.industry ? " · " + esc(T.industry) : "") + '</span> <a class="im-chartlink" href="/chart.html?s=' + encodeURIComponent(sh.id) + '" data-im-chart="' + esc(sh.id) + '" target="_top">open on the chart</a></h2>';
      var more = EXTRA.parts.map(function (p) { return p.html(sh.id, docs, L) || ""; }).join("");
      if (!T && !S && !F && !more) return h + '<p class="im-none">No 13F manager reports ' + esc(sh.id) + " and no US-listed fund lists it. Check the ticker.</p>";
      if (F) {
        h += '<h3 class="im-part">The fund · flows and holdings <span class="sub">' + esc([F.issuer, F.cls, F.cat, F.focus].filter(Boolean).join(" · ")) + "</span></h3>" + '<div class="im-tiles">' + fundTiles(F) + "</div>";
        var ser = (F.series || []).slice(-90);
        if (ser.length > 1) h += '<div class="im-pic"><h3>Daily flow, last ' + ser.length + " reported days</h3>" + columns(ser.map(function (x) { return { x: day(x[0]), v: x[1] }; }), "im-h-fs", { label: "Daily flow" }) + "</div>" + key();
        if (F.notes && F.notes.length) h += '<p class="im-note">' + esc(F.notes.map(function (n) { return day(n[0]) + ": " + n[1]; }).join("; ")) + "</p>";
        h += fundLists(F).map(L).join("");
      }
      if (T) {
        h += '<h3 class="im-part">Institutions · 13F managers <span class="sub">' + esc(quarter(T.period)) + " against " + esc(quarter(T.prior)) + "</span></h3>" + '<div class="im-tiles">' + tickerTiles(T) + "</div>";
        if (T.summary.split) h += '<p class="im-note">A share split of ' + esc(String(T.summary.split)) + " for 1 between the two quarters was read from the filings; the earlier quarter is restated by it.</p>";
        h += quartersPicture(T) + tickerLists(T).map(L).join("");
      } else {
        h += '<p class="im-note">No 13F manager reports ' + esc(sh.id) + " under this ticker.</p>";
      }
      if (S) {
        h += '<h3 class="im-part">Funds holding it <span class="sub">US-listed ETFs</span></h3><div class="im-tiles">' + tile("Funds holding it", count(S.n_funds), "") +
          tile("They hold", money(S.etf_value_usd), shares(S.etf_shares) + " shares") + tile("Of its shares", isNum(S.pct_of_shares_out) ? pct(S.pct_of_shares_out, 2) : DASH, "held by US-listed funds") + "</div>" + L(stockFundsList(S));
      }
      h += more;
      h += '<p class="im-note">More on this name: <a href="/institutional-money.html?tab=insiders">insiders</a> · <a href="/13f.html">the 18 managers’ 13F book</a> · <a href="/short-interest-research.html">short interest</a> · <a href="/why.html?ticker=' + encodeURIComponent(sh.id) + '">research</a></p>';
      return h;
    }
    return h;
  }

  /* The symbol on the chart this desk was opened from, when it is a plain ticker; else null. */
  function chartSymbol(win) {
    var s = null;
    try { if (win.top && win.top !== win && typeof win.top.jhActive === "string") s = win.top.jhActive.trim().toUpperCase(); } catch (e) { s = null; }
    return s && /^[A-Z][A-Z0-9]{0,5}(?:[.\-][A-Z0-9]{1,3})?$/.test(s) ? s : null;
  }

  /* The stock or fund an address asks for: ?t= (this desk's own), ?f=, or the site's ?ticker= and ?s=. A long run of
     digits is a cache stamp some link added, not a ticker. */
  function askedSymbol(qs) {
    var v = [qs.t, qs.f, qs.ticker, qs.s].filter(function (x) { return x && /^[A-Za-z0-9][A-Za-z0-9.\-]{0,11}$/.test(x) && !/^\d{7,}$/.test(x); })[0];
    return v ? v.toUpperCase() : null;
  }

  var STYLE = ".im-t td.in,.im-big.in{color:#7db3f2}.im-t td.out,.im-big.out{color:#f0946a}" +
    ".im-t tr.im-pin td{background:#121a26;font-weight:600;border-bottom:1px solid #2b3850}" +
    ".im-sw{display:inline-block;width:14px;height:10px;border-radius:2px;margin:0 6px 0 14px;vertical-align:baseline}.im-sw:first-child{margin-left:0}" +
    ".im-sw.im-hatch{background:repeating-linear-gradient(45deg," + OUT + " 0 3px,rgba(217,89,38,.35) 3px 6px);outline:0.6px solid " + OUT + "}";

  function mount(win) {
    var doc = win.document, view = doc.getElementById("im-view");
    if (!view) return;
    if (!doc.getElementById("im-data-style")) {
      var css = doc.createElement("style");
      css.id = "im-data-style";
      css.textContent = STYLE;
      doc.head.appendChild(css);
    }
    var st = { tab: "institutions", sheet: null, grids: {}, lists: {}, docs: {}, wait: {} };
    var BASE = (win.JH_DATA_BASE || "") + "/";

    function get(path) {
      if (st.docs[path] !== undefined) return Promise.resolve(st.docs[path]);
      if (!st.wait[path]) {
        st.wait[path] = win.fetch(BASE + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }).then(function (d) { st.docs[path] = d; return d; });
      }
      return st.wait[path];
    }
    function listHtml(g) {
      var s = st.grids[g.id];
      if (s) { g.sort = s.sort || g.sort; g.q = s.q; g.open = s.open == null ? g.open : s.open; g.more = s.more; }
      st.lists[g.id] = g;
      return gridHtml(g);
    }

    function render(keepScroll) {
      var y = win.scrollY;
      st.lists = {};
      var tabs = [["institutions", "Institutions · 13F"], ["flows", "ETF flows"], ["look", "ETF holdings · look-through"]].concat(EXTRA.tabs.map(function (x) { return [x.id, x.label]; }));
      var extra = EXTRA.tabs.filter(function (x) { return x.id === st.tab; })[0];
      var h = '<div class="im-tabs" role="tablist">' + tabs.map(function (t) {
        return '<button type="button" role="tab" class="im-tab' + (!st.sheet && st.tab === t[0] ? " on" : "") + '" aria-selected="' + (!st.sheet && st.tab === t[0]) + '" data-im-tab="' + t[0] + '">' + esc(t[1]) + "</button>";
      }).join("") + "</div>";
      h += '<div class="im-body">' + (st.sheet ? sheetHtml(st.sheet, st.docs, listHtml) : extra ? extra.html(st.docs, listHtml) : st.tab === "flows" ? flowsHtml(st.docs["data/etf-universe.json"], listHtml) : st.tab === "look" ? lookHtml(st.docs["data/etf-universe.json"], listHtml) : institutionsHtml(st.docs["data/institutions.json"], listHtml)) +
        (st.sheet ? "" : (EXTRA.after[st.tab] || []).map(function (x) { return x.html(st.docs, listHtml) || ""; }).join("")) + "</div>";
      view.innerHTML = h;
      var bar = view.querySelector && view.querySelector(".im-tabs"), on = bar && bar.querySelector && bar.querySelector(".im-tab.on");
      if (on && bar.scrollWidth > bar.clientWidth) bar.scrollLeft = Math.max(0, on.offsetLeft - 90);   // one line of tabs on a phone: the open one in sight
      Object.keys(LAZY).forEach(function (id) { if (st.loaded && st.loaded[id]) fillLazy(id); });
      if (keepScroll) win.scrollTo(0, y);
    }
    var LAZY = { "i-all": ["data/institutions/stocks.json", allStocks], "i-allm": ["data/institutions/managers.json", allManagers], "f-all": ["data/etf-universe/funds.json", allFunds], "l-all": ["data/etf-universe/stocks.json", allLook] };
    Object.keys(EXTRA.lazy).forEach(function (id) { LAZY[id] = EXTRA.lazy[id]; });
    function fillLazy(id) {
      var slot = doc.getElementById("im-slot-" + id), d = st.docs[LAZY[id][0]];
      if (slot && d) slot.innerHTML = [].concat(LAZY[id][1](d)).map(listHtml).join("");
    }
    function showTab(id) {
      st.tab = id; st.sheet = null; url(); render();
      var x = EXTRA.tabs.filter(function (t) { return t.id === id; })[0];
      var need = (x ? x.docs : []).concat.apply(x ? x.docs : [], (EXTRA.after[id] || []).map(function (y) { return y.docs; }));
      if (need.some(function (p) { return st.docs[p] === undefined; })) Promise.all(need.map(get)).then(function () { if (!st.sheet && st.tab === id) render(); });
    }
    function redraw(id) {
      var g = st.lists[id], el = view.querySelector('[data-im-grid="' + id + '"]');
      if (!g || !el) return;
      var s = st.grids[id] || {};
      g.sort = s.sort || g.sort; g.q = s.q; g.open = s.open == null ? g.open : s.open; g.more = s.more;
      var box = doc.createElement("div");
      box.innerHTML = gridHtml(g);
      el.parentNode.replaceChild(box.firstChild, el);
    }
    function url() {
      var p = [];
      if (st.sheet) p.push(st.sheet.kind + "=" + encodeURIComponent(st.sheet.id)); else if (st.tab !== "institutions") p.push("tab=" + st.tab);
      try { win.history.replaceState(null, "", win.location.pathname + (p.length ? "?" + p.join("&") : "")); } catch (e) { /* a sandboxed frame */ }
    }
    function openSheet(kind, id) {
      id = String(id).trim().toUpperCase();
      if (!id) return;
      if (kind === "f") kind = "t";
      st.sheet = { kind: kind, id: id };
      url();
      render();
      win.scrollTo(0, 0);
      var need = kind === "m" ? ["data/institutions/m/" + id + ".json"] : ["data/institutions/t/" + id + ".json", "data/etf-universe/s/" + id + ".json", "data/etf-universe/f/" + id + ".json"].concat(EXTRA.parts.map(function (p) { return p.path(id); }));
      Promise.all(need.map(get)).then(function () { if (st.sheet && st.sheet.id === id) render(); });
    }
    view.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-im-tab],[data-im-toggle],[data-im-sort],[data-im-more],[data-im-csv],[data-im-open],[data-im-back],[data-im-load],[data-im-chart]") : null;
      if (!t) return;
      var id;
      if (t.hasAttribute("data-im-chart")) {
        if (win.top !== win && typeof win.top.jhOpenSymbol === "function") { e.preventDefault(); win.top.jhOpenSymbol(t.getAttribute("data-im-chart")); }
        return;
      }
      if (t.hasAttribute("data-im-tab")) { showTab(t.getAttribute("data-im-tab")); return; }
      if (t.hasAttribute("data-im-back")) { st.sheet = null; url(); render(); return; }
      if (t.hasAttribute("data-im-open")) { var p = t.getAttribute("data-im-open"); openSheet(p.slice(0, 1), p.slice(2)); return; }
      if (t.hasAttribute("data-im-load")) {
        id = t.getAttribute("data-im-load");
        t.querySelector(".im-view").textContent = "reading…";
        get(LAZY[id][0]).then(function (d) { st.loaded = st.loaded || {}; if (d) { st.loaded[id] = true; fillLazy(id); t.parentNode.style.display = "none"; } else t.querySelector(".im-view").textContent = "not on file"; });
        return;
      }
      id = t.getAttribute("data-im-toggle") || t.getAttribute("data-im-sort") || t.getAttribute("data-im-more") || t.getAttribute("data-im-csv");
      var g = st.lists[id], s = st.grids[id] = st.grids[id] || {};
      if (!g) return;
      if (t.hasAttribute("data-im-toggle")) { s.open = !(s.open == null ? g.open : s.open); s.more = null; }
      else if (t.hasAttribute("data-im-sort")) {
        var j = +t.getAttribute("data-j"), cur = s.sort || g.sort, k = g.cols[j].kind, text = !k || k === "text" || k === "list" || k === "status";
        s.sort = cur && cur.j === j ? { j: j, dir: cur.dir === "asc" ? "desc" : "asc" } : { j: j, dir: text ? "asc" : "desc" };
      } else if (t.hasAttribute("data-im-more")) { s.more = (s.more || PAGE) + PAGE * 4; }
      else if (t.hasAttribute("data-im-csv")) {
        g.sort = s.sort || g.sort; g.q = s.q;
        var blob = new win.Blob([csv(g.cols, shown(g))], { type: "text/csv" }), a = doc.createElement("a");
        a.href = win.URL.createObjectURL(blob); a.download = "institutional-money-" + id + ".csv"; doc.body.appendChild(a); a.click(); a.remove();
        return;
      }
      redraw(id);
    });
    view.addEventListener("input", function (e) {
      var t = e.target;
      if (!t.hasAttribute || !t.hasAttribute("data-im-q")) return;
      var id = t.getAttribute("data-im-q"), pos = t.selectionStart;
      (st.grids[id] = st.grids[id] || {}).q = t.value;
      st.grids[id].more = null;
      redraw(id);
      var again = view.querySelector('[data-im-q="' + id + '"]');
      if (again) { again.focus(); try { again.setSelectionRange(pos, pos); } catch (err) { /* not a text field */ } }
    });
    var form = doc.getElementById("im-find");
    if (form) form.addEventListener("submit", function (e) {
      e.preventDefault();
      var v = doc.getElementById("im-ticker").value;
      if (/^\d{4,10}$/.test(v.trim())) openSheet("m", v); else openSheet("t", v);
    });
    /* Opened in the chart's workspace, the desk offers the chart's own symbol. */
    var chip = doc.getElementById("im-from-chart"), sym = chartSymbol(win);
    if (chip && sym) {
      chip.textContent = sym + " · the chart’s symbol";
      chip.hidden = false;
      chip.addEventListener("click", function () { openSheet("t", sym); });
    }
    var qs = {};
    String(win.location.search || "").replace(/^\?/, "").split("&").forEach(function (kv) { var i = kv.indexOf("="); if (i > 0) qs[kv.slice(0, i)] = decodeURIComponent(kv.slice(i + 1)); });
    if (qs.tab === "flows" || qs.tab === "look" || EXTRA.tabs.some(function (x) { return x.id === qs.tab; })) st.tab = qs.tab;
    if (qs.tab === "flows") flowsFirst(win, doc);
    var asked = askedSymbol(qs);
    view.innerHTML = '<p class="im-none">Reading the desk’s documents…</p>';
    Promise.all([get("data/institutions.json"), get("data/etf-universe.json")]).then(function () {
      if (asked) openSheet("t", asked); else if (/^\d{1,10}$/.test(qs.m || "")) openSheet("m", qs.m); else showTab(st.tab);
      win.JHInstitutionalMoneyState = st;
    });
  }

  /* Khalid, 2026-12-30: "I cant find the engine and page for etfs inflows and outflows": opened by that name, the page says so and shows the
     flows right under its title; what the watchlists say here follows below them. The plain page keeps its order. */
  function flowsFirst(win, doc) {
    var desk = doc.getElementById("s-desk"), find = doc.getElementById("im-find"), box = desk && desk.parentNode, head = box && box.querySelector ? box.querySelector("header") : null, h1 = head && head.querySelector("h1");
    if (!head || !find || !win.MutationObserver) return;
    if (h1) h1.textContent = "ETF inflows and outflows";
    doc.title = "ETF inflows and outflows · JustHodl";
    function place() {
      if (head.nextElementSibling !== find) box.insertBefore(find, head.nextSibling);
      if (find.nextElementSibling !== desk) box.insertBefore(desk, find.nextSibling);
    }
    place();
    new win.MutationObserver(place).observe(box, { childList: true });
  }

  return { addTab: function (x) { EXTRA.tabs.push(x); }, addLazy: function (id, path, fn) { EXTRA.lazy[id] = [path, fn]; }, addPart: function (x) { EXTRA.parts.push(x); }, addAfter: function (tab, x) { (EXTRA.after[tab] = EXTRA.after[tab] || []).push(x); },
    key: key, pairsHtml: pairsHtml, lazyHtml: lazyHtml, isNum: isNum, sign: sign, group: group, hatch: hatch, INK: INK, MUTE: MUTE, DIM: DIM, LINE: LINE,
    mount: mount, chartSymbol: chartSymbol, askedSymbol: askedSymbol, institutionsHtml: institutionsHtml, flowsHtml: flowsHtml, lookHtml: lookHtml, sheetHtml: sheetHtml, esc: esc, compact: compact, money: money, moneySigned: moneySigned, count: count, countSigned: countSigned, shares: shares, pct: pct, pctSigned: pctSigned, day: day, quarter: quarter,
    cell: cell, sorted: sorted, filtered: filtered, csv: csv, shown: shown, gridHtml: gridHtml, narrow: narrow, pairBars: pairBars, signedBars: signedBars, columns: columns, tile: tile,
    lead: lead, institutionsLists: institutionsLists, optionLists: optionLists, lifeLists: lifeLists, groupList: groupList, moveList: moveList, managerList: managerList, allStocks: allStocks, allManagers: allManagers,
    flowLists: flowLists, fundGroup: fundGroup, allFunds: allFunds, lookLists: lookLists, allLook: allLook, tickerLists: tickerLists, tickerTiles: tickerTiles, quartersPicture: quartersPicture,
    stockFundsList: stockFundsList, managerLists: managerLists, fundLists: fundLists, fundTiles: fundTiles, sourceWord: sourceWord, SHORT: SHORT, PAGE: PAGE, IN: IN, OUT: OUT };
});
