/* Borrow cost desk - borrow-cost.html.
   Reads data/borrow-desk.json (justhodl-borrow-desk): one broker's indicative borrow fee and shares on offer, cut into the
   market's counts, fee bands, their day-by-day history and four boards. The boards are an excerpt: the whole table is
   kept unpublished. Every function that turns the document into markup is pure, so the page's tests run them on a
   document made by the engine's own code. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHBorrowCost = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEY = "data/borrow-desk.json";
  var HUE = "#f0b429";                 // the site's accent: one series, one hue
  // [column, heading, what it is, text column]
  var HEADS = [
    ["ticker", "Ticker", "open the chart", 1], ["name", "Name", "from the warehouse's list of listings", 1], ["class", "Kind", "", 1],
    ["fee", "Fee a year", "the indicative cost of borrowing the stock, percent a year"],
    ["available", "Shares on offer", "shares the broker has to lend; 'over' when above its cap"],
    ["fee_1d", "Fee, 1 session", "change in the fee since the session before, in points"],
    ["fee_5d", "Fee, 5 sessions", "change in the fee over five sessions, in points"],
    ["available_5d_pct", "Shares, 5 sessions", "change in shares on offer over five sessions"],
    ["days", "Sessions held", "sessions the bank holds for this ticker"]
  ];
  var SERIES = [["over_100", "Names over 100%"], ["over_50", "Names over 50%"], ["over_10", "Names over 10%"], ["fee_median", "Median fee, % a year"]];
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fmtInt(v) { return isNum(v) ? String(Math.round(v)).replace(/\B(?=(\d{3})+(?!\d))/g, ",") : "–"; }
  function fmtFee(v) { return !isNum(v) ? "–" : (v >= 100 ? fmtInt(v) : v.toFixed(2)) + "%"; }
  function fmtPts(v) { return !isNum(v) ? "–" : (v > 0 ? "+" : v < 0 ? "−" : "") + (Math.abs(v) >= 100 ? fmtInt(Math.abs(v)) : Math.abs(v).toFixed(2)); }
  function fmtChg(v) { return !isNum(v) ? "–" : (v > 0 ? "+" : v < 0 ? "−" : "") + (Math.abs(v) >= 100 ? fmtInt(Math.abs(v)) : Math.abs(v).toFixed(1)) + "%"; }
  function fmtShares(v, capped) { return !isNum(v) ? "–" : (capped ? "over " : "") + fmtInt(v); }
  function day(s) { var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(s || "")); return m ? Number(m[3]) + " " + MONTHS[Number(m[2]) - 1] + " " + m[1] : "–"; }
  function share(n, of) { return isNum(n) && isNum(of) && of > 0 ? (100 * n / of).toFixed(1) + "%" : "–"; }

  function boardOf(doc, key) { var hit = null; (doc.boards || []).forEach(function (b) { if (b.key === key) hit = b; }); return hit; }
  function rowsOf(doc, key) {
    var b = boardOf(doc, key), cols = doc.columns || [];
    return !b ? [] : b.rows.map(function (r, i) { var o = { rank: i + 1 }; cols.forEach(function (c, k) { o[c] = r[k]; }); return o; });
  }
  function sortRows(rows, col, dir) {
    if (!col) return rows.slice();
    var sign = dir === "asc" ? 1 : -1;
    return rows.slice().sort(function (a, b) {
      var x = a[col], y = b[col], nx = x == null || x === "", ny = y == null || y === "";
      if (nx || ny) return nx && ny ? a.rank - b.rank : nx ? 1 : -1;            // a missing figure sorts last both ways
      if (typeof x === "string" || typeof y === "string") return sign * String(x).localeCompare(String(y)) || a.rank - b.rank;
      return sign * (x - y) || a.rank - b.rank;
    });
  }
  function filterRows(rows, q) {
    q = String(q || "").trim().toUpperCase();
    return !q ? rows : rows.filter(function (r) { return String(r.ticker).toUpperCase().indexOf(q) === 0 || String(r.name || "").toUpperCase().indexOf(q) >= 0; });
  }

  function tiles(doc) {
    var m = doc.market || {};
    return [
      ["Tickers read", fmtInt(m.tickers), fmtInt(m.with_fee) + " carry a fee"],
      ["Median fee", fmtFee(m.fee_median), "nine in ten cost under " + fmtFee(m.fee_p90) + " a year"],
      ["Over 10% a year", fmtInt(m.over_10), share(m.over_10, m.with_fee) + " of the names with a fee"],
      ["Over 50% a year", fmtInt(m.over_50), share(m.over_50, m.with_fee) + " of the names with a fee"],
      ["Over 100% a year", fmtInt(m.over_100), share(m.over_100, m.with_fee) + " of the names with a fee"],
      ["Under 10,000 shares on offer", fmtInt(m.under_10k_shares), fmtInt(m.capped) + " names have more than ten million"]
    ];
  }
  function tilesHtml(doc) {
    return tiles(doc).map(function (t) { return '<div class="bc-tile"><div class="bc-tl">' + esc(t[0]) + '</div><div class="bc-tv">' + esc(t[1]) + '</div><div class="bc-ts">' + esc(t[2]) + "</div></div>"; }).join("");
  }

  function bandsSvg(bands) {
    bands = bands || [];
    var top = 0, total = 0;
    bands.forEach(function (b) { top = Math.max(top, b.tickers || 0); total += b.tickers || 0; });
    if (!top) return "";
    var rowH = 30, w = 1000, x0 = 130, span = 640, out = ['<svg class="bc-chart" viewBox="0 0 ' + w + " " + (bands.length * rowH + 6) + '" role="img" aria-label="Tickers in each band of the yearly borrow fee">'];
    bands.forEach(function (b, i) {
      var y = i * rowH + 5, len = Math.max(2, span * (b.tickers || 0) / top);
      out.push('<text class="bc-ax" x="' + (x0 - 10) + '" y="' + (y + 15) + '" text-anchor="end">' + esc(b.label) + "</text>");
      out.push('<rect x="' + x0 + '" y="' + y + '" width="' + len.toFixed(1) + '" height="20" rx="4" fill="' + HUE + '"><title>' + esc(b.label + " a year: " + fmtInt(b.tickers) + " tickers, " + share(b.tickers, total)) + "</title></rect>");
      out.push('<text class="bc-val" x="' + (x0 + len + 8).toFixed(1) + '" y="' + (y + 15) + '">' + fmtInt(b.tickers) + " · " + share(b.tickers, total) + "</text>");
    });
    return out.join("") + "</svg>";
  }

  function historySvg(history, key) {
    var pts = (history || []).filter(function (h) { return isNum(h[key]); });
    if (pts.length < 2) return "";
    var w = 1000, h = 230, l = 56, r = 20, t = 14, b = 28, lo = Infinity, hi = -Infinity, label = "";
    SERIES.forEach(function (s) { if (s[0] === key) label = s[1]; });
    pts.forEach(function (p) { lo = Math.min(lo, p[key]); hi = Math.max(hi, p[key]); });
    if (hi === lo) { hi += 1; lo -= 1; }
    var pad = (hi - lo) * 0.12; lo -= pad; hi += pad;
    function X(i) { return l + (w - l - r) * i / (pts.length - 1); }
    function Y(v) { return t + (h - t - b) * (1 - (v - lo) / (hi - lo)); }
    function f(v) { return key === "fee_median" ? v.toFixed(2) + "%" : fmtInt(v); }
    var out = ['<svg class="bc-chart" viewBox="0 0 ' + w + " " + h + '" role="img" aria-label="' + esc(label + " by session") + '">'];
    [lo + pad, (lo + hi) / 2, hi - pad].forEach(function (v) {
      out.push('<line x1="' + l + '" x2="' + (w - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820" stroke-width="1"/>');
      out.push('<text class="bc-ax" x="' + (l - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + f(v) + "</text>");
    });
    out.push('<polyline fill="none" stroke="' + HUE + '" stroke-width="2" stroke-linejoin="round" points="' + pts.map(function (p, i) { return X(i).toFixed(1) + "," + Y(p[key]).toFixed(1); }).join(" ") + '"/>');
    pts.forEach(function (p, i) {
      out.push('<circle cx="' + X(i).toFixed(1) + '" cy="' + Y(p[key]).toFixed(1) + '" r="' + (pts.length > 60 ? 2 : 4) + '" fill="' + HUE + '" stroke="#12110C" stroke-width="2"><title>' + esc(day(p.day) + ": " + f(p[key])) + "</title></circle>");
    });
    out.push('<text class="bc-ax" x="' + l + '" y="' + (h - 8) + '">' + esc(day(pts[0].day)) + "</text>");
    out.push('<text class="bc-ax" x="' + (w - r) + '" y="' + (h - 8) + '" text-anchor="end">' + esc(day(pts[pts.length - 1].day)) + "</text>");
    return out.join("") + "</svg>";
  }

  function cell(col, r) {
    if (col === "ticker") return '<a class="bc-link" href="/chart.html?s=' + encodeURIComponent(r.ticker) + '" data-chart="' + esc(r.ticker) + '">' + esc(r.ticker) + "</a>";
    if (col === "name") return r.name ? '<span title="' + esc(r.name) + '">' + esc(r.name) + "</span>" : '<span class="bc-dim">–</span>';
    if (col === "class") return esc(r["class"] || "–");
    if (col === "fee") return fmtFee(r.fee);
    if (col === "available") return fmtShares(r.available, r.capped);
    if (col === "fee_1d" || col === "fee_5d") return fmtPts(r[col]);
    if (col === "available_5d_pct") return fmtChg(r[col]);
    return fmtInt(r[col]);
  }
  function boardHtml(rows, state) {
    state = state || {};
    var head = "<tr><th>#</th>" + HEADS.map(function (h) {
      var on = state.sort === h[0];
      return "<th" + (h[3] ? ' class="l' + (on ? " on" : "") + '"' : on ? ' class="on"' : "") + ' data-sort="' + h[0] + '" title="' + esc(h[2]) + '">' + esc(h[1]) + (on ? (state.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
    }).join("") + "</tr>";
    var body = rows.map(function (r) {
      return "<tr><td>" + r.rank + "</td>" + HEADS.map(function (h) { return "<td" + (h[3] ? ' class="l"' : "") + ">" + cell(h[0], r) + "</td>"; }).join("") + "</tr>";
    }).join("");
    return '<table class="bc-table"><thead>' + head + "</thead><tbody>" + (body || '<tr><td class="l" colspan="' + (HEADS.length + 1) + '">No ticker to show.</td></tr>') + "</tbody></table>";
  }
  function boardNote(doc, key) {
    var b = boardOf(doc, key), basis = doc.change_basis_sessions, rules = doc.rules || {};
    if (!b) return "";
    if (key === "rising" || key === "falling") {
      if (!basis) return "A change needs two sessions and the bank holds " + fmtInt(doc.sessions_held) + ": it began on " + day(doc.history_from) + ". This board fills at the next session.";
      return esc(b.title) + ": " + esc(b.by) + " over " + (basis === 5 ? "five sessions" : "one session") + ", in points of fee. A fee under " + rules.mover_floor + "% is left out. Up to " + fmtInt(rules.movers) + " names.";
    }
    if (key === "scarce") return "The fewest shares the broker has to lend, " + esc(b.by) + ". Up to " + fmtInt(rules.scarce) + " names.";
    return "The " + fmtInt(b.rows.length) + " tickers with " + esc(b.by) + ", as the engine ordered them. Click a heading to sort, again to turn it over.";
  }

  function statusHtml(doc) {
    var s = doc.shown || {};
    return "One broker's indicative rates, read <b>" + esc(doc.file_time_new_york || "–") + " New York</b> and filed under <b>" + esc(day(doc.day)) + "</b>. " +
      "<b>" + fmtInt((doc.market || {}).tickers) + " tickers</b>; " + fmtInt(doc.sessions_held) + " session" + (doc.sessions_held === 1 ? "" : "s") + " held, from " + esc(day(doc.history_from)) + ". " +
      "The boards show " + fmtInt(s.tickers) + " of " + fmtInt(s.of) + " tickers: the whole table is kept private. Desk built " + esc(String(doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC." +
      (doc.stale ? " <b>The broker's file was more than a day old when it was read.</b>" : "");
  }
  function notesHtml(doc) {
    var src = doc.source || {}, r = doc.rules || {};
    return '<ul class="bc-rules">' + [
      "<b>Source.</b> " + esc(src.name || "") + ": " + esc(src.what || "") + ".",
      "<b>What it is not.</b> Not " + esc(src.not || "") + ". Other lenders quote other rates; a fee here is where one large broker would lend today.",
      "<b>Fee a year.</b> What a short seller pays to borrow the stock, as a percent of its value a year. 0.25% is the floor for a stock that is easy to borrow.",
      "<b>Shares on offer.</b> How many shares the broker has to lend. Above " + fmtInt(r.capped_above) + " it says only “over”.",
      "<b>The boards are an excerpt.</b> The dearest " + fmtInt(r.dearest) + ", up to " + fmtInt(r.movers) + " risers and fallers, and the " + fmtInt(r.scarce) + " scarcest among names costing " + r.scarce_fee + "% or more. The whole table stays unpublished: the broker states no terms for showing its file to others.",
      "<b>History.</b> The file is a snapshot with no past: the bank keeps one reading a session from " + esc(day(doc.history_from)) + " on. Changes and the chart above fill in as sessions are added.",
      "No score and no advice: these are readings."
    ].map(function (t) { return "<li>" + t + "</li>"; }).join("") + "</ul>";
  }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { desk: null, board: "dearest", sort: null, dir: "desc", q: "", series: SERIES[0][0] };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function drawHistory() {
      $("bc-series").innerHTML = SERIES.map(function (s) { return '<button type="button" data-series="' + s[0] + '"' + (S.series === s[0] ? ' class="on"' : "") + ">" + esc(s[1]) + "</button>"; }).join("");
      var svg = historySvg(S.desk.history, S.series);
      $("bc-history").innerHTML = svg || '<p class="bc-fine">The bank holds ' + fmtInt((S.desk.history || []).length) + " session" + ((S.desk.history || []).length === 1 ? "" : "s") +
        " (from " + esc(day(S.desk.history_from)) + "). The line draws from the second.</p>";
      try {
        if (svg) {
          var hp = (S.desk.history || []).filter(function (h) { return isNum(h[S.series]); }), nm = S.series;
          SERIES.forEach(function (s) { if (s[0] === S.series) nm = s[1]; });
          (win.__jhcmQ = win.__jhcmQ || []).push([$("bc-history"), { x: hp.map(function (h) { return String(h.day).slice(0, 10); }), series: [hp.map(function (h) { return h[S.series]; })], names: [nm], colors: [HUE], label: nm }]);
        }
      } catch (e) {}
    }
    function drawBoard() {
      $("bc-tabs").innerHTML = (S.desk.boards || []).map(function (b) { return '<button type="button" data-board="' + esc(b.key) + '"' + (S.board === b.key ? ' class="on"' : "") + ">" + esc(b.title) + " · " + b.rows.length + "</button>"; }).join("");
      $("bc-note").textContent = boardNote(S.desk, S.board);
      var all = rowsOf(S.desk, S.board), rows = sortRows(filterRows(all, S.q), S.sort, S.dir);
      $("bc-count").textContent = rows.length === all.length ? "all " + all.length + " shown" : rows.length + " of " + all.length + " shown";
      $("bc-board").innerHTML = boardHtml(rows, S);
    }
    function draw() {
      $("bc-status").innerHTML = statusHtml(S.desk);
      $("bc-tiles").innerHTML = tilesHtml(S.desk);
      $("bc-bands").innerHTML = bandsSvg(S.desk.bands);
      drawHistory(); drawBoard();
      $("bc-notes").innerHTML = notesHtml(S.desk);
    }
    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("[data-board],[data-sort],[data-series],[data-chart]") : null;
      if (!t || !S.desk) return;
      if (t.hasAttribute("data-chart")) {
        try { if (win.top && win.top !== win && typeof win.top.jhOpenSymbol === "function") { ev.preventDefault(); win.top.jhOpenSymbol(t.getAttribute("data-chart")); } } catch (e) {}
        return;
      }
      if (t.hasAttribute("data-board")) { S.board = t.getAttribute("data-board"); S.sort = null; S.dir = "desc"; drawBoard(); return; }
      if (t.hasAttribute("data-series")) { S.series = t.getAttribute("data-series"); drawHistory(); return; }
      var col = t.getAttribute("data-sort");
      if (S.sort === col) S.dir = S.dir === "desc" ? "asc" : "desc"; else { S.sort = col; S.dir = col === "ticker" || col === "name" || col === "class" ? "asc" : "desc"; }
      drawBoard();
    });
    doc.addEventListener("input", function (ev) { if (ev.target && ev.target.id === "bc-q" && S.desk) { S.q = ev.target.value; drawBoard(); } });
    return get(KEY).then(function (d) { S.desk = d; win.jhBorrowDesk = d; draw(); return d; }).catch(function (e) {
      $("bc-status").innerHTML = "The desk's document could not be read (" + esc(e && e.message) + "). The bank writes on weekdays at 14:40 New York; the desk ten minutes later.";
    });
  }

  return { KEY: KEY, HEADS: HEADS, SERIES: SERIES, esc: esc, fmtInt: fmtInt, fmtFee: fmtFee, fmtPts: fmtPts, fmtChg: fmtChg, fmtShares: fmtShares, day: day, share: share, boardOf: boardOf, rowsOf: rowsOf,
    sortRows: sortRows, filterRows: filterRows, tiles: tiles, tilesHtml: tilesHtml, bandsSvg: bandsSvg, historySvg: historySvg, boardHtml: boardHtml, boardNote: boardNote, statusHtml: statusHtml,
    notesHtml: notesHtml, mount: mount };
});
