/* jh-share-flows-desk.js - the Share Flows desk: buybacks, dilution and insider money.   jh-reskin-skip
 *
 * Khalid, 2026-12-03: "rebuild share flows". The desk he had (kept as
 * tests/fixtures/legacy-capital-structure-research-page.html.txt) read FMP statements; this one reads
 * justhodl-share-flows-desk, which works every company out from its own SEC filings:
 *
 *   data/share-flows-desk.json          headline, eight boards of 60 rows, the rules, the notes
 *   data/share-flows-desk/table.json    every company (columns + rows), read when a whole list or a company is asked for
 *
 * A board shows fifteen rows and opens whole; every company can be looked up; nothing here is a call to buy or sell.
 * UMD: the functions are tested in Node (tests/share-flows-desk-page.test.js); mount() draws the page.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHShareFlowsDesk = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var KEYS = { desk: "data/share-flows-desk.json", table: "data/share-flows-desk/table.json" };
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", line: "#2B2820", panel: "#12110C", acc: "#F0B429", back: "#3987e5", out: "#d95926" };
  /* the reads run from a shrinking count to an exploding one: two hues either side of a neutral grey, lighter the further
     from the middle (each arm checked as an ordered ramp on this page's surface). The name stands beside every mark. */
  var READS = [
    ["BUYBACK_HEAVY", "Buyback heavy", "#5598e7", "share count down 3% or more in a year"],
    ["SHRINKING", "Shrinking", "#256abf", "down 1% to 3%"],
    ["NEUTRAL", "Neutral", "#5c5c57", "between 1% down and 2% up"],
    ["DILUTING", "Diluting", "#a64545", "up 2% to 10%"],
    ["HEAVY_DILUTION", "Heavy dilution", "#d05555", "up 10% to 80%"],
    ["EXTREME_DILUTION", "Extreme dilution", "#f08a8a", "up 80% or more"]
  ];
  var READ_OF = {};
  READS.forEach(function (r) { READ_OF[r[0]] = r; });
  var FLAGS = {
    SBC_WASH: ["SBC wash", "A buyback of 1% of the market value or more, of which stock pay and stock sold make up at least 60%, while the share count is not falling.", "SBC wash"],
    BUYBACK_BLUFF: ["Buyback bluff", "A buyback of 1% of the market value or more while the share count rose 1% to 10%.", "Bluff"],
    MGMT_SELLING_INTO_BUYBACK: ["Mgmt selling into the buyback", "A buyback of 1.5% of the market value or more while insiders sold, net, $2M or more and at least 0.02% of the market value.", "Mgmt selling"],
    INSIDER_CONVICTION: ["Insider conviction", "A shrinking share count and open-market insider buys of $100K, or two buyers.", "Insiders buying"],
    DEATH_SPIRAL: ["Death spiral", "Three years of filings, share count up 80% or more, stock sold for a fifth of the market value or more, and cash from operations negative.", "Death spiral"]
  };
  var BOARDS = [
    ["top_buybacks", "Top buybacks", "The largest buybacks against the company's own market value, last twelve months. Companies of $250M or more that bought back $10M or more. Check the share count beside it: cash spent with a flat count means stock pay is eating the buyback."],
    ["largest_buybacks_usd", "Largest in dollars", "The most cash spent on buybacks in the last twelve months, any size."],
    ["shrinking_fastest", "Shrinking fastest", "The share count falling fastest against a year before. Companies of $250M or more."],
    ["insider_conviction", "Insider conviction", "A shrinking share count and insiders buying on the open market: capital returned, and skin in the game."],
    ["mgmt_selling_into_buyback", "Mgmt selling into the buyback", "The company buys its stock back while its insiders sell theirs: shareholder cash supports the price, management supplies the shares."],
    ["sbc_washers", "SBC washers", "A real buyback that shrinks nothing: stock pay and stock sold make up 60% or more of it and the count is not falling."],
    ["top_diluters", "Top diluters", "The share count growing fastest, short of extreme. A merger paid in stock or an offering shows here too: that is what the filings say."],
    ["extreme_diluters", "Extreme dilution", "Share count up 80% or more in a year, the largest companies first. A company that listed or merged within the year stands beside the ones printing shares to cover a burn; Death spiral marks the second kind."]
  ];
  var COLUMNS = [                                     // key, heading, kind, tip
    ["ticker", "Symbol", "sym", "Click for the company's whole picture"],
    ["name", "Name", "text", ""],
    ["read", "Read", "read", "A threshold on the share count against a year before"],
    ["sh_yoy_pct", "Share count", "count", "Weighted average shares outstanding, newest period against the same period a year before, both from one filing"],
    ["sh_3y_cagr_pct", "3y /yr", "pct", "The yearly rate of change in the share count over three years"],
    ["buyback_ttm_usd", "Buyback", "usd", "Cash paid to buy back stock, last twelve months"],
    ["buyback_yield_pct", "Yield", "pct1", "The buyback as a share of the market value"],
    ["issuance_ttm_usd", "Stock sold", "usd", "Cash raised by selling stock, last twelve months"],
    ["buyback_net_yield_pct", "Net yield", "signed", "Buyback less stock sold, as a share of the market value"],
    ["sbc_pct_mcap", "Stock pay", "pct1", "Stock-based compensation as a share of the market value"],
    ["total_shareholder_yield_pct", "Total yield", "signed", "Buyback less stock sold, plus dividends, as a share of the market value"],
    ["insider_net", "Insiders", "net", "Insiders' open-market buys less sells, in the window named above the boards"],
    ["market_cap", "Mkt value", "usd", "The newest close times shares outstanding"],
    ["flags", "Flags", "flags", ""]
  ];

  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;"); }
  function fmtInt(v) { return isNum(v) ? Math.round(v).toLocaleString("en-US") : "–"; }
  function fmtUsd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−" : "";
    return s + (a >= 1e12 ? "$" + (a / 1e12).toFixed(2) + "tn" : a >= 1e9 ? "$" + (a / 1e9).toFixed(a >= 1e10 ? 1 : 2) + "bn" : a >= 1e6 ? "$" + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "m" : a >= 1e3 ? "$" + (a / 1e3).toFixed(0) + "k" : "$" + a.toFixed(0));
  }
  function fmtShares(v) { return !isNum(v) ? "–" : v >= 1e9 ? (v / 1e9).toFixed(2) + "bn" : v >= 1e6 ? (v / 1e6).toFixed(1) + "m" : fmtInt(v); }
  function fmtPct(v, d) { return isNum(v) ? v.toFixed(d == null ? 1 : d) + "%" : "–"; }
  function fmtSigned(v, d) { return !isNum(v) ? "–" : (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(d == null ? 1 : d) + "%"; }
  /* a share count that doubled or more is written as a multiple: "+235,335,346%" tells nobody anything */
  function fmtCount(v) {
    if (!isNum(v)) return "–";
    if (v >= 100) { var m = 1 + v / 100; return "×" + (m >= 1000 ? fmtInt(m) : m >= 10 ? m.toFixed(0) : m.toFixed(1)); }
    return fmtSigned(v, Math.abs(v) < 10 ? 2 : 1);
  }
  function day(iso) {
    var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(iso || ""));
    return m ? ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][+m[2] - 1] + " " + (+m[3]) + ", " + m[1] : "–";
  }
  function insiderNet(r) { var b = r.insider_buy_usd || 0, s = r.insider_sell_usd || 0; return b || s ? b - s : null; }

  function rowsOf(table) {
    var cols = (table && table.cols) || [];
    return ((table && table.rows) || []).map(function (r) { var o = {}; cols.forEach(function (c, i) { o[c] = r[i]; }); return o; });
  }
  /* sf_build.boards, the same lists, uncut - so a board's whole list is the engine's own list continued */
  function boardRows(key, rows, rules) {
    var b = (rules && rules.boards) || {}, minCap = b.min_market_value_usd || 250e6, minCash = b.min_buyback_usd || 10e6;
    var fresh = rows.filter(function (r) { return !r.old; }), sized = fresh.filter(function (r) { return (r.market_cap || 0) >= minCap; });
    var has = function (r, f) { return (r.flags || []).indexOf(f) >= 0; }, by = function (f) { return function (a, c) { var x = f(a), y = f(c); return x < y ? -1 : x > y ? 1 : a.ticker < c.ticker ? -1 : a.ticker > c.ticker ? 1 : 0; }; };
    switch (key) {
      case "top_buybacks": return sized.filter(function (r) { return isNum(r.buyback_yield_pct) && (r.buyback_ttm_usd || 0) >= minCash; }).sort(by(function (r) { return -r.buyback_yield_pct; }));
      case "largest_buybacks_usd": return fresh.filter(function (r) { return (r.buyback_ttm_usd || 0) > 0; }).sort(by(function (r) { return -r.buyback_ttm_usd; }));
      case "shrinking_fastest": return sized.filter(function (r) { return isNum(r.sh_yoy_pct) && r.sh_yoy_pct <= -1 && !r.data_suspect; }).sort(by(function (r) { return r.sh_yoy_pct; }));
      case "insider_conviction": return fresh.filter(function (r) { return has(r, "INSIDER_CONVICTION"); }).sort(by(function (r) { return -(r.insider_buy_usd || 0); }));
      case "mgmt_selling_into_buyback": return fresh.filter(function (r) { return has(r, "MGMT_SELLING_INTO_BUYBACK"); }).sort(by(function (r) { return -((r.insider_sell_usd || 0) - (r.insider_buy_usd || 0)); }));
      case "sbc_washers": return sized.filter(function (r) { return has(r, "SBC_WASH"); }).sort(by(function (r) { return -(r.buyback_ttm_usd || 0); }));
      case "top_diluters": return sized.filter(function (r) { return isNum(r.sh_yoy_pct) && r.sh_yoy_pct >= 2 && r.sh_yoy_pct < 80 && !r.data_suspect; }).sort(by(function (r) { return -r.sh_yoy_pct; }));
      case "extreme_diluters": return fresh.filter(function (r) { return r.extreme; }).sort(function (a, c) { return (c.market_cap || 0) - (a.market_cap || 0) || c.sh_yoy_pct - a.sh_yoy_pct || (a.ticker < c.ticker ? -1 : 1); });
    }
    return [];
  }
  function valueOf(r, key) { return key === "insider_net" ? insiderNet(r) : key === "flags" ? (r.flags || []).length : key === "read" ? (r.read ? READS.map(function (x) { return x[0]; }).indexOf(r.read) : null) : r[key]; }
  function sortRows(rows, key, dir) {
    var sign = dir === "asc" ? 1 : -1;
    return rows.slice().sort(function (a, b) {
      var x = valueOf(a, key), y = valueOf(b, key), nx = x == null || x === "", ny = y == null || y === "";
      if (nx || ny) return nx && ny ? 0 : nx ? 1 : -1;                    // a missing figure sorts last both ways
      return (typeof x === "string" ? (x < y ? -1 : x > y ? 1 : 0) : x - y) * sign;
    });
  }
  function filterRows(rows, q, read, flag) {
    q = String(q || "").trim().toUpperCase();
    return rows.filter(function (r) {
      if (read && read !== "All" && r.read !== read) return false;
      if (flag && flag !== "All" && (r.flags || []).indexOf(flag) < 0) return false;
      return !q || String(r.ticker).toUpperCase().indexOf(q) === 0 || String(r.name || "").toUpperCase().indexOf(q) >= 0;
    });
  }
  function csv(rows) {
    var cols = ["ticker", "name", "read", "flags", "sh_yoy_pct", "sh_dil_yoy_pct", "sh_qoq_pct", "sh_3y_cagr_pct", "buyback_ttm_usd", "issuance_ttm_usd", "sbc_ttm_usd", "tax_withheld_ttm_usd", "div_ttm_usd",
      "buyback_yield_pct", "issuance_pct_mcap", "buyback_net_yield_pct", "sbc_pct_mcap", "div_yield_pct", "total_shareholder_yield_pct", "price", "market_cap", "shares_outstanding",
      "insider_buy_usd", "insider_n_buyers", "insider_sell_usd", "insider_n_sellers", "ocf_ttm_usd", "through", "filed", "late", "old", "cash_suspect"];
    var cell = function (v) { v = Array.isArray(v) ? v.join(" ") : v == null ? "" : String(v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
    return cols.join(",") + "\n" + rows.map(function (r) { return cols.map(function (c) { return cell(r[c]); }).join(","); }).join("\n") + "\n";
  }

  /* the chart's own symbol, when this page is open inside the chart and the symbol is a plain ticker */
  function chartSymbol(win) {
    try {
      if (!win || !win.top || win.top === win) return null;
      var s = win.top.jhActive;
      return typeof s === "string" && /^[A-Za-z][A-Za-z0-9.\-]{0,6}$/.test(s) ? s.toUpperCase() : null;
    } catch (e) { return null; }
  }

  function readHtml(v) { var r = READ_OF[v]; return r ? '<span class="sfd-read"><i style="background:' + r[2] + '"></i>' + esc(r[1]) + "</span>" : '<span class="sfd-dim">–</span>'; }
  /* in a table a flag wears its short name (the row is narrow); its full name and rule are the tip */
  function flagsHtml(f, short) { return (f || []).map(function (x) { var d = FLAGS[x] || [x, "", x]; return '<span class="sfd-flag" title="' + esc(short ? d[0] + ": " + d[1] : d[1]) + '">' + esc(short ? d[2] : d[0]) + "</span>"; }).join(""); }
  function cellHtml(r, c) {
    var k = c[0], kind = c[2], v = k === "insider_net" ? insiderNet(r) : r[k];
    if (kind === "sym") return '<button type="button" class="sfd-link" data-sym="' + esc(v) + '">' + esc(v) + "</button>";
    if (kind === "text") return esc(v || "");
    if (kind === "read") return readHtml(v);
    if (kind === "flags") return flagsHtml(v, true);
    if (kind === "count") return esc(fmtCount(v)) + (r.data_suspect ? '<span class="sfd-mark" title="The year-ago count comes from another filing: a split between them is not ruled out">*</span>' : "");
    if (kind === "usd" || kind === "net") return esc(fmtUsd(v)) + (kind === "usd" && (r.cash_suspect || []).indexOf(k === "buyback_ttm_usd" ? "buybacks" : k === "issuance_ttm_usd" ? "issuance" : "-") >= 0 ? '<span class="sfd-mark" title="The company’s own reports contradict each other on this line, so no figure is given">?</span>' : "") + (kind === "usd" && (r.late || []).indexOf(k === "buyback_ttm_usd" ? "buybacks" : k === "issuance_ttm_usd" ? "issuance" : "-") >= 0 ? '<span class="sfd-mark" title="The last full year: the newest quarterly filing does not break this line out">†</span>' : "");
    if (kind === "signed") return esc(fmtSigned(v));
    if (kind === "pct") return esc(fmtSigned(v, 2));
    return esc(fmtPct(v));
  }
  function tableHtml(rows, limit, sort) {
    var shown = limit ? rows.slice(0, limit) : rows;
    var h = '<table class="sfd-table"><thead><tr>' + COLUMNS.map(function (c) {
      var on = sort && sort.sort === c[0];
      return '<th class="' + (c[2] === "sym" || c[2] === "text" || c[2] === "read" || c[2] === "flags" ? "l" : "r") + (on ? " on" : "") + '" data-sort="' + c[0] + '" title="' + esc(c[3]) + '">' + esc(c[1]) + (on ? (sort.dir === "asc" ? " ▲" : " ▼") : "") + "</th>";
    }).join("") + "</tr></thead><tbody>";
    h += shown.map(function (r) {
      return "<tr>" + COLUMNS.map(function (c) { return '<td class="' + (c[2] === "sym" || c[2] === "text" || c[2] === "read" || c[2] === "flags" ? "l" : "r") + '">' + cellHtml(r, c) + "</td>"; }).join("") + "</tr>";
    }).join("");
    return h + "</tbody></table>";
  }

  /* one stacked bar of the six reads: how many companies stand in each */
  function readsBar(reads) {
    var total = READS.reduce(function (s, r) { return s + (reads[r[0]] || 0); }, 0), W = 1000, x = 0, s = "";
    if (!total) return "";
    READS.forEach(function (r) {
      var n = reads[r[0]] || 0, w = W * n / total;
      if (n) s += '<rect x="' + (x + 1).toFixed(1) + '" y="0" width="' + Math.max(0.5, w - 2).toFixed(1) + '" height="22" rx="3" fill="' + r[2] + '"><title>' + esc(r[1] + ": " + fmtInt(n) + " companies (" + r[3] + ")") + "</title></rect>";
      x += w;
    });
    return '<svg viewBox="0 0 ' + W + ' 22" class="sfd-bar" role="img" aria-label="Companies by read of their share count" preserveAspectRatio="none">' + s + "</svg>";
  }
  /* one company: where its cash went, each line against the market value. Blue is cash handed back, orange new stock handed out. */
  function cashModel(r) {
    return [["Buyback", r.buyback_ttm_usd, r.buyback_yield_pct, 1], ["Dividends", r.div_ttm_usd, r.div_yield_pct, 1],
            ["Stock sold", r.issuance_ttm_usd, r.issuance_pct_mcap, -1], ["Stock pay", r.sbc_ttm_usd, r.sbc_pct_mcap, -1]];
  }
  function cashSvg(r) {
    var m = cashModel(r), max = Math.max.apply(null, m.map(function (x) { return isNum(x[2]) ? Math.abs(x[2]) : 0; }).concat([0.01])), W = 1000, L = 150, span = 430, H = 30, s = "";
    m.forEach(function (x, i) {
      var y = i * H + 6, v = isNum(x[2]) ? Math.abs(x[2]) : 0, w = v ? Math.max(3, span * v / max) : 0;
      s += '<text x="' + (L - 12) + '" y="' + (y + 13) + '" text-anchor="end" class="sfd-ax">' + esc(x[0]) + "</text>";
      if (w) s += '<rect x="' + L + '" y="' + y + '" width="' + w.toFixed(1) + '" height="18" rx="4" fill="' + (x[3] > 0 ? INK.back : INK.out) + '"/>';
      s += '<text x="' + (L + w + 8).toFixed(1) + '" y="' + (y + 13) + '" class="sfd-val">' + esc(isNum(x[1]) ? fmtUsd(x[1]) + (isNum(x[2]) ? " · " + fmtPct(Math.abs(x[2]), 2) + " of the market value" : "") : "not reported") + "</text>";
    });
    return '<svg viewBox="0 0 ' + W + " " + (m.length * H + 8) + '" class="sfd-cash" role="img" aria-label="Where the cash went, last twelve months">' +
      '<line x1="' + L + '" x2="' + L + '" y1="2" y2="' + (m.length * H + 4) + '" stroke="' + INK.line + '" stroke-width="1"/>' + s + "</svg>";
  }

  /* ------------------------------------------------------------------------------------------------------------ mount */
  function mount(win, opt) {
    opt = opt || {};
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var S = { desk: null, rows: null, board: BOARDS[0][0], boardSort: null, boardWhole: false, boardOpen: false, all: { sort: "market_cap", dir: "desc", q: "", read: "All", flag: "All", limit: 400 }, sym: null };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function loadTable() {
      if (S.rows) return Promise.resolve(S.rows);
      if (!S.tableP) S.tableP = get(KEYS.table).then(function (t) { S.rows = rowsOf(t); return S.rows; });
      return S.tableP;
    }
    function download(name, text) {
      var a = doc.createElement("a");
      a.href = win.URL.createObjectURL(new win.Blob([text], { type: "text/csv" })); a.download = name; doc.body.appendChild(a); a.click(); a.remove();
    }
    function drawStatus() {
      var d = S.desk, src = d.source || {}, f = src.filers || {}, w = d.insider_window || {};
      $("sfd-status").innerHTML = "Worked out from the companies' own filings with the SEC: <b>" + fmtInt(d.headline.companies) + " companies</b> out of " + fmtInt(f.read) + " filers read. Market values at the close of <b>" + esc(day(d.price_day)) +
        "</b>. Insider trades from " + esc(day(w.since)) + (w.days ? " (" + w.days + " days)" : "") + ". Desk built " + esc(String(d.generated_at).slice(0, 16).replace("T", " ")) + " UTC." +
        ((src.missing || []).length ? " <b>Not read this run:</b> " + esc(src.missing.join("; ")) + "." : "");
    }
    function drawGlance() {
      var h = S.desk.headline, r = h.reads || {};
      var shrinking = (r.BUYBACK_HEAVY || 0) + (r.SHRINKING || 0), growing = (r.DILUTING || 0) + (r.HEAVY_DILUTION || 0) + (r.EXTREME_DILUTION || 0);
      var tiles = [
        ["Buybacks", fmtUsd(h.buybacks_ttm_usd), "cash paid for their own stock, last twelve months"],
        ["Dividends", fmtUsd(h.div_ttm_usd), "paid to shareholders"],
        ["Stock pay", fmtUsd(h.sbc_ttm_usd), "paid to employees in stock"],
        ["Stock sold", fmtUsd(h.issuance_ttm_usd), "new stock sold for cash"],
        ["Shrinking", fmtInt(shrinking), "companies whose share count fell 1% or more"],
        ["Growing", fmtInt(growing), "companies whose share count rose 2% or more"],
        ["The middle company", fmtSigned(h.median_sh_yoy_pct, 2), "median change in share count over a year"]
      ];
      $("sfd-glance").innerHTML = tiles.map(function (t) { return '<div class="sfd-tile"><div class="sfd-tl">' + esc(t[0]) + '</div><div class="sfd-tv">' + esc(t[1]) + '</div><div class="sfd-ts">' + esc(t[2]) + "</div></div>"; }).join("");
      $("sfd-reads").innerHTML = readsBar(r) + '<div class="sfd-legend">' + READS.map(function (x) {
        return '<button type="button" class="sfd-leg" data-read="' + x[0] + '" title="' + esc(x[3]) + '"><i style="background:' + x[2] + '"></i>' + esc(x[1]) + " <b>" + fmtInt(r[x[0]] || 0) + "</b></button>"; }).join("") + "</div>" +
        '<p class="sfd-fine">' + fmtInt(h.with_share_count) + " of " + fmtInt(h.companies) + " companies report a share count that can be read. Click a read to list its companies below.</p>";
      var f = h.flags || {};
      $("sfd-flags").innerHTML = Object.keys(FLAGS).map(function (k) {
        return '<button type="button" class="sfd-leg" data-flag="' + k + '" title="' + esc(FLAGS[k][1]) + '"><span class="sfd-flag">' + esc(FLAGS[k][0]) + "</span> <b>" + fmtInt(f[k] || 0) + "</b></button>"; }).join("");
    }
    function boardList() {
      var whole = S.boardWhole && S.rows, rows = whole ? boardRows(S.board, S.rows, S.desk.rules) : (S.desk.boards[S.board] || []);
      return S.boardSort && S.boardSort.sort ? sortRows(rows, S.boardSort.sort, S.boardSort.dir) : rows;
    }
    function drawBoards() {
      var b = BOARDS.filter(function (x) { return x[0] === S.board; })[0], whole = S.boardWhole && S.rows, rows = boardList();
      $("sfd-board-tabs").innerHTML = BOARDS.map(function (x) { return '<button type="button" data-board="' + x[0] + '" class="' + (x[0] === S.board ? "on" : "") + '">' + esc(x[1]) + "</button>"; }).join("");
      $("sfd-board-note").textContent = b[2];
      var shown = whole ? rows.length : Math.min(S.boardOpen ? rows.length : 15, rows.length);
      $("sfd-board-tools").innerHTML = '<span class="sfd-count">' + (whole ? "The whole list: " + fmtInt(rows.length) + " rows" : "Showing " + shown + " of the first " + rows.length) + "</span>" +
        (whole ? "" : '<button type="button" class="sfd-btn" id="sfd-board-open">Open the whole list</button>') + '<button type="button" class="sfd-btn" id="sfd-board-csv">Save as a file</button>';
      $("sfd-board-body").innerHTML = rows.length ? tableHtml(rows, whole || S.boardOpen ? 0 : 15, S.boardSort) : '<p class="sfd-fine" style="padding:12px">None on this run.</p>';
    }
    function allList() { var a = S.all; return sortRows(filterRows(S.rows || [], a.q, a.read, a.flag), a.sort, a.dir); }
    function drawAll() {
      var a = S.all;
      if (!S.rows) {
        $("sfd-all-tools").innerHTML = '<button type="button" class="sfd-btn" id="sfd-all-open">Open every company (' + fmtInt(S.desk.table.rows) + " rows)</button>";
        $("sfd-all-body").innerHTML = "";
        return;
      }
      var rows = allList(), had = doc.activeElement && doc.activeElement.id === "sfd-q", pos = had ? doc.activeElement.selectionStart : 0;
      $("sfd-all-tools").innerHTML = '<input id="sfd-q" type="search" placeholder="Symbol or name" aria-label="Filter by symbol or name" value="' + esc(a.q) + '">' +
        '<span class="sfd-seg">' + [["All", "All"]].concat(READS.map(function (x) { return [x[0], x[1]]; })).map(function (x) { return '<button type="button" data-readf="' + x[0] + '" class="' + (a.read === x[0] ? "on" : "") + '">' + esc(x[1]) + "</button>"; }).join("") + "</span>" +
        (a.flag !== "All" ? '<button type="button" class="sfd-btn on" data-flag="All">' + esc((FLAGS[a.flag] || [a.flag])[0]) + " ✕</button>" : "") +
        '<span class="sfd-count">' + fmtInt(rows.length) + " of " + fmtInt(S.rows.length) + "</span>" + '<button type="button" class="sfd-btn" id="sfd-all-csv">Save as a file</button>' +
        (rows.length > a.limit ? '<button type="button" class="sfd-btn" id="sfd-all-more">Show all ' + fmtInt(rows.length) + "</button>" : "");
      $("sfd-all-body").innerHTML = tableHtml(rows, a.limit, a);
      if (had) { var box = $("sfd-q"); box.focus(); try { box.setSelectionRange(pos, pos); } catch (e) {} }
    }
    function drawSymbol() {
      var host = $("sfd-sym-body"), sym = S.sym;
      if (!sym) { host.innerHTML = '<p class="sfd-fine">Type a symbol, or click one in any list below, for the company\'s whole picture.</p>'; return; }
      if (!S.rows) { host.innerHTML = '<p class="sfd-fine">Reading ' + esc(sym) + "…</p>"; return; }
      var r = S.rows.filter(function (x) { return x.ticker === sym; })[0];
      if (!r) { host.innerHTML = "<p class=\"sfd-fine\"><b>" + esc(sym) + "</b> is not on the desk. It covers companies that file a 10-K and 10-Q in US dollars; a foreign filer, a fund or a company with no full year under its present SEC registration is not covered.</p>"; return; }
      var net = insiderNet(r), w = S.desk.insider_window || {};
      var tiles = [
        ["Share count, a year", fmtCount(r.sh_yoy_pct), isNum(r.sh_yoy_pct) ? (r.sh_basis === "diluted" ? "diluted" : "basic") + " weighted average, to " + day(r.sh_end || r.through) + (r.data_suspect ? " · from two filings" : "") : "no count that can be read"],
        ["Diluted count", fmtCount(r.sh_dil_yoy_pct), "counting options and convertibles"],
        ["Three years", isNum(r.sh_3y_cagr_pct) ? fmtSigned(r.sh_3y_cagr_pct, 2) + " a year" : "–", "the yearly rate of change in the count" + (isNum(r.sh_qoq_pct) ? " · against the quarter before: " + fmtCount(r.sh_qoq_pct) : "")],
        ["Net buyback yield", fmtSigned(r.buyback_net_yield_pct, 2), "buyback less stock sold, of the market value"],
        ["Total shareholder yield", fmtSigned(r.total_shareholder_yield_pct, 2), "adding dividends"],
        ["Insiders, net", fmtUsd(net), (r.insider_buy_usd ? "bought " + fmtUsd(r.insider_buy_usd) + " (" + (r.insider_n_buyers || 0) + ")" : "no buys") + " · " + (r.insider_sell_usd ? "sold " + fmtUsd(r.insider_sell_usd) + " (" + (r.insider_n_sellers || 0) + ")" : "no sells") + (w.days ? " in " + w.days + " days" : "")]
      ];
      host.innerHTML = '<div class="sfd-sym-h"><h3>' + esc(sym) + ' <span class="sfd-dim">' + esc(r.name || "") + "</span></h3>" + readHtml(r.read) + flagsHtml(r.flags) +
        '<button type="button" class="sfd-btn" id="sfd-sym-chart">Open ' + esc(sym) + " on the chart</button></div>" +
        '<div class="sfd-kv">' + [["Price", isNum(r.price) ? "$" + r.price.toFixed(2) : "–"], ["Market value", fmtUsd(r.market_cap)], ["Shares outstanding", fmtShares(r.shares_outstanding)],
          ["Cash from operations", fmtUsd(r.ocf_ttm_usd)], ["Twelve months to", day(r.through)], ["Newest filing", day(r.filed)]].map(function (x) { return "<span>" + esc(x[0]) + " <b>" + esc(x[1]) + "</b></span>"; }).join("") + "</div>" +
        '<div class="sfd-tiles">' + tiles.map(function (t) { return '<div class="sfd-tile"><div class="sfd-tl">' + esc(t[0]) + '</div><div class="sfd-tv">' + esc(t[1]) + '</div><div class="sfd-ts">' + esc(t[2]) + "</div></div>"; }).join("") + "</div>" +
        '<div class="sfd-chartwrap"><div class="sfd-capt"><span><i style="background:' + INK.out + '"></i>new stock handed out</span><span><i style="background:' + INK.back + '"></i>cash handed back</span><em>last twelve months, each against the market value</em></div>' + cashSvg(r) + "</div>" +
        ((r.cash_suspect || []).length ? '<p class="sfd-fine">No figure for ' + esc(r.cash_suspect.join(", ").replace("stock_comp", "stock pay").replace("tax_withheld", "tax withheld on vesting").replace("issuance", "stock sold")) + ": the company’s own reports contradict each other on it (a minus sign, or a year smaller than its own nine months).</p>" : "") +
        ((r.late || []).length ? '<p class="sfd-fine">† ' + esc(r.late.join(", ").replace("stock_comp", "stock pay").replace("tax_withheld", "tax withheld on vesting")) + ": the last full year, because the newest quarterly filing does not break the line out.</p>" : "") +
        (isNum(r.tax_withheld_ttm_usd) ? '<p class="sfd-fine">Also paid: ' + fmtUsd(r.tax_withheld_ttm_usd) + " of tax withheld when employees' shares vested (shares kept back instead of issued; not counted in the buyback).</p>" : "") +
        (r.old ? '<p class="sfd-fine"><b>Old figures:</b> the twelve months ended more than 200 days ago; the company is kept off the boards.</p>' : "");
    }
    function openSymbol(sym) {
      sym = String(sym || "").trim().toUpperCase();
      if (!sym) return;
      S.sym = sym;
      var box = $("sfd-sym-q"); if (box) box.value = sym;
      drawSymbol();
      loadTable().then(function () { drawSymbol(); if (S.rows && !$("sfd-all-body").innerHTML) drawAll(); }).catch(function () { $("sfd-sym-body").innerHTML = '<p class="sfd-fine">The table could not be read. Try again in a moment.</p>'; });
      var sec = $("s-symbol"); if (sec && sec.scrollIntoView && !opt.quiet) try { sec.scrollIntoView({ block: "start", behavior: "smooth" }); } catch (e) {}
    }
    function drawNotes() {
      var d = S.desk, ru = d.rules || {}, b = ru.boards || {};
      $("sfd-notes").innerHTML = '<ul class="sfd-rules">' + (d.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") + "</ul>" +
        '<h4 class="sfd-h4">The rules, exactly</h4><ul class="sfd-rules">' + READS.map(function (x) { return "<li><b>" + esc(x[1]) + ":</b> " + esc(x[3]) + ".</li>"; }).join("") +
        Object.keys(FLAGS).map(function (k) { return "<li><b>" + esc(FLAGS[k][0]) + ":</b> " + esc(FLAGS[k][1]) + "</li>"; }).join("") +
        "<li>The boards of yields list companies of " + fmtUsd(b.min_market_value_usd) + " or more; figures older than " + (ru.old_after_days || 200) + " days keep a company off the boards.</li></ul>" +
        '<p class="sfd-fine">Documents: <a href="/' + KEYS.desk + '">' + KEYS.desk + '</a>, <a href="/' + KEYS.table + '">' + KEYS.table + '</a>. The recorded research view of capital structure is kept at <a href="/share-flows.html">share-flows.html</a>.</p>';
    }
    function drawAllParts() { drawStatus(); drawGlance(); drawBoards(); drawAll(); drawSymbol(); drawNotes(); }

    doc.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target.closest("button, th") : null;
      if (!t) return;
      var a;
      if ((a = t.getAttribute("data-sym"))) return openSymbol(a);
      if ((a = t.getAttribute("data-board"))) { S.board = a; S.boardSort = null; S.boardOpen = false; return drawBoards(); }
      if ((a = t.getAttribute("data-read")) || (a = t.getAttribute("data-readf"))) { S.all.read = a; S.all.limit = 400; return loadTable().then(function () { drawAll(); if (t.getAttribute("data-read")) try { $("s-all").scrollIntoView({ block: "start", behavior: "smooth" }); } catch (e) {} }); }
      if ((a = t.getAttribute("data-flag"))) { S.all.flag = a; S.all.limit = 400; return loadTable().then(function () { drawAll(); if (a !== "All") try { $("s-all").scrollIntoView({ block: "start", behavior: "smooth" }); } catch (e) {} }); }
      if ((a = t.getAttribute("data-sort"))) {
        var inAll = !!t.closest("#sfd-all-body"), st = inAll ? S.all : (S.boardSort = S.boardSort || { sort: null, dir: "desc" });
        if (!inAll && !t.closest("#sfd-board-body")) return;
        st.dir = st.sort === a ? (st.dir === "desc" ? "asc" : "desc") : (a === "ticker" || a === "name" ? "asc" : "desc"); st.sort = a;
        return inAll ? drawAll() : drawBoards();
      }
      if (t.id === "sfd-board-open") { S.boardOpen = true; drawBoards(); return loadTable().then(function () { S.boardWhole = true; drawBoards(); drawAll(); }); }
      if (t.id === "sfd-board-csv") return loadTable().then(function () { S.boardWhole = true; drawBoards(); drawAll(); download("share-flows-" + S.board + "-" + S.desk.price_day + ".csv", csv(boardList())); });
      if (t.id === "sfd-all-open") { t.textContent = "Reading every company…"; return loadTable().then(function () { S.boardWhole = true; drawAll(); drawBoards(); }); }
      if (t.id === "sfd-all-csv") return download("share-flows-" + S.desk.price_day + ".csv", csv(allList()));
      if (t.id === "sfd-all-more") { S.all.limit = 0; return drawAll(); }
      if (t.id === "sfd-sym-go") return openSymbol($("sfd-sym-q").value);
      if (t.id === "sfd-sym-chart") { try { if (win.top && win.top !== win && typeof win.top.jhOpenSymbol === "function") return win.top.jhOpenSymbol(S.sym); } catch (e) {} win.location.href = "/chart.html?s=" + encodeURIComponent(S.sym); }
    });
    doc.addEventListener("input", function (ev) { if (ev.target && ev.target.id === "sfd-q") { S.all.q = ev.target.value; S.all.limit = 400; drawAll(); } });
    doc.addEventListener("keydown", function (ev) { if (ev.key === "Enter" && ev.target && ev.target.id === "sfd-sym-q") openSymbol(ev.target.value); });

    return get(KEYS.desk).then(function (desk) {
      if (!desk || !desk.headline || !desk.boards) throw new Error("not the desk's document");
      S.desk = desk;
      drawAllParts();
      var q = null;
      try { var p = new win.URLSearchParams(win.location.search); q = p.get("symbol") || p.get("ticker"); } catch (e) {}
      var first = (q && /^[A-Za-z][A-Za-z0-9.\-]{0,6}$/.test(q) ? q.toUpperCase() : null) || chartSymbol(win);
      if (first) { opt.quiet = true; openSymbol(first); opt.quiet = false; }
      return S;
    }).catch(function (e) {
      var st = $("sfd-status");
      if (st) st.innerHTML = "<b>The desk's document could not be read</b> (" + esc(e && e.message) + "). The engine publishes once a day at 08:20 UTC.";
      return null;
    });
  }

  return { mount: mount, KEYS: KEYS, READS: READS, FLAGS: FLAGS, BOARDS: BOARDS, COLUMNS: COLUMNS, rowsOf: rowsOf, boardRows: boardRows, sortRows: sortRows, filterRows: filterRows, csv: csv,
           insiderNet: insiderNet, chartSymbol: chartSymbol, tableHtml: tableHtml, readsBar: readsBar, cashModel: cashModel, cashSvg: cashSvg,
           fmtUsd: fmtUsd, fmtPct: fmtPct, fmtSigned: fmtSigned, fmtCount: fmtCount, fmtInt: fmtInt, fmtShares: fmtShares, day: day };
});
