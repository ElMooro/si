/* jh-institutional-money-fold.js - what the older institutional pages held, on the Institutional money desk.   jh-reskin-skip
 *
 * Three desks and three additions. It computes nothing the documents do not say:
 *   Big names    data/institutions/followed.json (justhodl-institutions): about a hundred managers people follow by name,
 *                read from the same filings, prices and rules as every other 13F filer. Was: Whales, Smart money,
 *                Holdings research. data/crowding-board.json: how alike the stock pickers' books are since 2013.
 *   Positioning  data/smart-money-footprints/assets.json, data/institutional-footprint.json (posture and its history),
 *                data/cot-desk.json (CFTC), data/dix.json + dix-history.json, data/nyfed-primary-dealer.json. Was:
 *                Institutional footprint.
 *   Insiders     data/insider-history.json (since 2006), data/insider-clusters.json, data/insider-radar.json,
 *                data/insider-industry-cluster.json, data/insider-sell-cluster.json, data/insider-buyback-confluence.json,
 *                data/who-buys.json. Was: seven insider pages.
 *   ETF flows    + leveraged bets by market; Stakes + the activists followed by name (data/activist-13d.json).
 * Khalid 2026-12-24: "Fold the weak pages in".
 */
(function (root, factory) {
  var desk = typeof module === "object" && module.exports ? require("./jh-institutional-money.js") : (root && root.JHInstitutionalMoney);
  var more = typeof module === "object" && module.exports ? require("./jh-institutional-money-more.js") : (root && root.JHInstitutionalMoneyMore);
  var api = factory(desk, more, root);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHInstitutionalMoneyFold = api;
})(typeof window !== "undefined" ? window : null, function (M, X, win) {
  "use strict";
  if (!M) return {};
  var esc = M.esc, money = M.money, moneySigned = M.moneySigned, count = M.count, countSigned = M.countSigned, pct = M.pct, pctSigned = M.pctSigned, day = M.day, quarter = M.quarter, tile = M.tile, isNum = M.isNum, sign = M.sign;
  var IN = M.IN, OUT = M.OUT, DIM = M.DIM, INK = M.INK, LINE = M.LINE, MUTE = M.MUTE, DASH = "–";
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function month(s) { var m = /^(\d{4})-(\d{2})/.exec(String(s || "")); return m ? MONTHS[+m[2] - 1] + " " + m[1] : DASH; }
  function stamp(d) { return "Generated " + String((d && d.generated_at) || "").replace("T", " ").slice(0, 16) + " UTC."; }
  function none(what) { return '<p class="im-none">' + esc(what) + "</p>"; }
  function list(id, title, sub, cols, rows, j, dir, unit, short, extra) {
    var g = { id: id, title: title, sub: sub, cols: cols, rows: rows, sort: j == null ? null : { j: j, dir: dir || "desc" }, unit: unit || "rows", short: short };
    for (var k in extra || {}) g[k] = extra[k];
    return g;
  }
  function first(rows, key, value) { return rows.filter(function (r) { return r[key] === value; }).concat(rows.filter(function (r) { return r[key] !== value; })); }
  function ordinal(v) { var n = Math.round(v), t = n % 100, u = n % 10; return n + (t > 10 && t < 14 ? "th" : u === 1 ? "st" : u === 2 ? "nd" : u === 3 ? "rd" : "th"); }

  /* ------------------------------------------------------------------------------------------------- pictures */
  var DRAWN = {};
  // Drawn at the width it is shown at, so the letters keep their size on a phone and the line uses a wide screen.
  function room() { var v = win && isNum(win.innerWidth) ? win.innerWidth - 110 : 720; return Math.round(Math.max(320, Math.min(1250, win && win.innerWidth < 700 ? win.innerWidth - 56 : v))); }
  /* A line over time with its own scale, the days under the pointer read out, and marks where asked.
     series = [{name, color, dash, points: [[x label, value]]}], every series on the same x. */
  function lines(id, series, opt) {
    opt = opt || {};
    var f = opt.fmt || function (v) { return v.toFixed(1); }, n = Math.max.apply(null, [0].concat(series.map(function (s) { return s.points.length; }))), lo = Infinity, hi = -Infinity;
    series.forEach(function (s) { s.points.forEach(function (p) { if (isNum(p[1])) { lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]); } }); });
    if (n < 2 || lo === Infinity) return "";
    if (opt.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) hi = lo + 1;
    var W = room(), H = opt.h || 190, l = 6, r = 58, t = 12, b = 22, X_ = function (i) { return l + (W - l - r) * i / (n - 1); }, Y = function (v) { return t + (H - t - b) * (hi - v) / (hi - lo); };
    var h = '<svg class="im-svg im-wide im-lines" data-im-lines="' + esc(id) + '" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opt.label || "Over time") + '">';
    [hi, (hi + lo) / 2, lo].forEach(function (v) { h += '<line x1="' + l + '" x2="' + (W - r) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="' + LINE + '" stroke-width="0.7"/><text x="' + (W - r + 6) + '" y="' + (Y(v) + 3.5).toFixed(1) + '" fill="' + DIM + '" font-size="10.5">' + esc(f(v)) + "</text>"; });
    if (lo < 0 && hi > 0) h += '<line x1="' + l + '" x2="' + (W - r) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="' + DIM + '" stroke-width="0.9"/>';
    if (isNum(opt.mark)) h += '<line x1="' + l + '" x2="' + (W - r) + '" y1="' + Y(opt.mark).toFixed(1) + '" y2="' + Y(opt.mark).toFixed(1) + '" stroke="' + MUTE + '" stroke-width="0.8" stroke-dasharray="3 4"/>' +
      '<text x="' + (l + 4) + '" y="' + (Y(opt.mark) - 4).toFixed(1) + '" fill="' + MUTE + '" font-size="10.5">' + esc(opt.markLabel || "") + "</text>";
    series.forEach(function (s) {
      var d = "", pen = false;
      s.points.forEach(function (p, i) { if (!isNum(p[1])) { pen = false; return; } d += (pen ? "L" : "M") + X_(i).toFixed(1) + " " + Y(p[1]).toFixed(1); pen = true; });
      h += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="1.7" stroke-linejoin="round"' + (s.dash ? ' stroke-dasharray="' + s.dash + '"' : "") + "/>";
    });
    var P = series[0].points;
    [0, Math.floor((n - 1) / 2), n - 1].forEach(function (i, k) { h += '<text x="' + X_(i).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="' + ["start", "middle", "end"][k] + '" fill="' + DIM + '" font-size="10.5">' + esc(P[i][0]) + "</text>"; });
    DRAWN[id] = { n: n, l: l, r: r, W: W, series: series, fmt: f };
    return h + '<line class="im-cross" y1="' + t + '" y2="' + (H - b) + '" stroke="' + INK + '" stroke-width="0.7" visibility="hidden"/></svg><p class="im-key im-read" data-im-read="' + esc(id) + '">' + readout(id, n - 1) + "</p>";
  }
  function readout(id, i) {
    var g = DRAWN[id];
    return "<b>" + esc((g.series[0].points[i] || [""])[0]) + "</b> " + g.series.map(function (s) {
      var p = s.points[i];
      return '<span class="im-sw" style="background:' + s.color + '"></span>' + esc(s.name) + " " + esc(p && isNum(p[1]) ? g.fmt(p[1]) : DASH);
    }).join(" ");
  }
  function watch(w) {
    if (!w || !w.document) return;
    ["pointermove", "pointerdown"].forEach(function (ev) {
      w.document.addEventListener(ev, function (e) {
        var svg = e.target && e.target.closest ? e.target.closest("svg[data-im-lines]") : null;
        if (!svg) return;
        var id = svg.getAttribute("data-im-lines"), g = DRAWN[id], box = svg.getBoundingClientRect(), read = w.document.querySelector('[data-im-read="' + id + '"]');
        if (!g || !box.width) return;
        var x = (e.clientX - box.left) * g.W / box.width, i = Math.max(0, Math.min(g.n - 1, Math.round((x - g.l) / (g.W - g.l - g.r) * (g.n - 1)))), at = g.l + (g.W - g.l - g.r) * i / (g.n - 1), c = svg.querySelector(".im-cross");
        c.setAttribute("x1", at); c.setAttribute("x2", at); c.setAttribute("visibility", "visible");
        if (read) read.innerHTML = readout(id, i);
      });
    });
  }
  /* The change on a year of a monthly, quarterly or daily line: [[label, value]] -> [{x, v, tip}] */
  function onYear(points, back, fmt) {
    var out = [];
    for (var i = back; i < points.length; i++) if (isNum(points[i][1]) && isNum(points[i - back][1])) out.push({ x: points[i][0], v: points[i][1] - points[i - back][1], tip: points[i][0] + ": " + fmt(points[i][1] - points[i - back][1]) + " on a year (" + fmt(points[i][1]).replace(/^\+/, "") + " now)" });
    return out;
  }
  function thin(points, most) { var step = Math.max(1, Math.ceil(points.length / most)), out = points.filter(function (_p, i) { return (points.length - 1 - i) % step === 0; }); return out; }

  /* ================================================================ big names ================================================================ */
  var BOARD = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Net bought", kind: "usds", tip: "Shares bought less shares sold by the followed managers that filed both quarters, at the filers' own median price. Banks and index houses are left out" },
    { label: "Buyers", kind: "int" }, { label: "Sellers", kind: "int" }, { label: "Started", kind: "int", tip: "Managers that hold it now and did not the quarter before" }, { label: "Left", kind: "int" }, { label: "Hold it", kind: "int" }, { label: "They hold", kind: "usd" },
    { label: "Largest bet", tip: "The manager with the most of its book in it, and how much" }, { label: "5% bets", kind: "int", tip: "Managers with 5% or more of their book in it" }, { label: "Who bought", kind: "list" }, { label: "Who sold", kind: "list" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Sector" }];
  function boardRow(b) { return [b.t, b.n, b.net, b.buyers, b.sellers, b.new, b.closed, b.holders, b.value, b.max_pct ? b.max_pct[0] + " " + pct(b.max_pct[1], 1) : null, b.big, b.who_in, b.who_out, b.buy, b.sell, b.sec || (b.t === "S&P 500" ? "Index" : b.etf ? "ETF" : null)]; }
  function board(F, id, title, sub, rows, j, dir) {
    var L = M.lead(BOARD, (rows || []).map(boardRow), j, 2);
    return list(id, title, sub, L.cols, L.rows, L.j, dir, "names", null, F.sp500 ? { pin: M.lead(BOARD, [boardRow(F.sp500)], j, 2).rows } : null);
  }
  var NAMES = [{ label: "Manager", open: "m", key: 17 }, { label: "Holds", kind: "usd" }, { label: "Net bought", kind: "usds" }, { label: "Of its book", kind: "pcts", tip: "Net bought against what it holds" }, { label: "Largest position" }, { label: "Largest buy" }, { label: "Largest sale" },
    { label: "Positions", kind: "int" }, { label: "Top ten", kind: "pct", tip: "Share of the book in its ten largest positions" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "New", kind: "int" }, { label: "Closed", kind: "int" }, { label: "Under puts", kind: "usd", tip: "Value of the shares its put options cover, not what was paid" },
    { label: "Under calls", kind: "usd" }, { label: "Kind" }, { label: "Filed", kind: "date" }];
  function nameRow(m, label) {
    function top(a, v) { var x = (a || [])[0]; return x ? (x[0] || x[1]) + " " + (v === 4 ? pct(x[4], 1) : moneySigned(x[v])) : null; }
    return [m.name, m.value, m.comparable ? m.net : null, m.comparable && m.value ? 100 * m.net / m.value : null, top(m.holdings, 4), top(m.buys, 6), top(m.sells, 6), m.n, m.top10_pct, m.comparable ? m.bought : null, m.comparable ? m.sold : null, m.comparable ? m.new : null, m.comparable ? m.closed : null,
      m.puts_usd, m.calls_usd, label[m.group] || m.group, m.filed, m.cik];
  }
  function shade(v, max) { return "rgba(57,135,229," + (0.10 + 0.80 * Math.min(1, Math.max(0, v) / max)).toFixed(2) + ")"; }
  function heldGrid(F) {
    var g = F.held;
    if (!g || !g.rows || !g.rows.length) return "";
    var h = '<div class="im-scroll" tabindex="0"><table class="im-heat" data-jh-nosort data-im-heat="held"><thead><tr><th></th>' + g.names.map(function (n, i) { return '<th><button type="button" class="im-link" data-im-open="m:' + esc(g.ciks[i]) + '"><span>' + esc(n) + "</span></button></th>"; }).join("") + "</tr></thead><tbody>";
    g.rows.forEach(function (r) {
      h += '<tr><th><button type="button" class="im-link" data-im-open="t:' + esc(r[0]) + '">' + esc(r[0]) + "</button></th>" + r[3].map(function (c, i) {
        if (!c) return "<td></td>";
        var up = c[1] === "new" || c[1] === "added", down = c[1] === "closed" || c[1] === "cut", w = c[1] === "closed" ? "left it" : pct(c[0], c[0] >= 10 ? 0 : 1);
        return '<td class="' + (up ? "in" : down ? "out" : "") + '" style="background:' + (c[1] === "closed" ? "none" : shade(c[0] || 0, 12)) + '" title="' + esc(g.names[i] + ", " + r[0] + ": " + (c[1] === "closed" ? "left it this quarter" : pct(c[0], 2) + " of its book, " + c[1])) + '">' + (up ? "▲ " : down ? "▼ " : "") + esc(w) + "</td>";
      }).join("") + "</tr>";
    });
    return h + "</tbody></table></div>";
  }
  function alikeGrid(F) {
    var g = F.matrix;
    if (!g || !g.names || g.names.length < 3) return "";
    return '<div class="im-scroll" tabindex="0"><table class="im-heat" data-jh-nosort data-im-heat="alike"><thead><tr><th></th>' + g.names.map(function (n) { return "<th><span>" + esc(n) + "</span></th>"; }).join("") + "</tr></thead><tbody>" + g.names.map(function (n, i) {
      return '<tr><th><button type="button" class="im-link" data-im-open="m:' + esc(g.ciks[i]) + '">' + esc(n) + "</button></th>" + g.pct[i].map(function (v, j) {
        return v == null ? '<td class="self"></td>' : '<td style="background:' + shade(v, 45) + '" title="' + esc(n + " and " + g.names[j] + ": " + pct(v, 1) + " of their books in common") + '">' + (v >= 1 ? Math.round(v) : "") + "</td>";
      }).join("") + "</tr>";
    }).join("") + "</tbody></table></div>";
  }
  function namesHtml(docs, L) {
    L = L || M.gridHtml;
    var F = docs["data/institutions/followed.json"], C = docs["data/crowding-board.json"];
    if (F === undefined) return none("Reading what the big names hold…");
    if (!F) return none("The followed managers are not on file yet: they come with the next reading of the 13F filings.");
    var t = F.totals, b = F.boards, label = {}, h = "";
    F.groups.forEach(function (g) { label[g.id] = g.label; });
    var own = F.managers.filter(function (m) { return m.conviction; }), client = F.managers.filter(function (m) { return !m.conviction; });
    h += '<p class="im-asof">' + esc(quarter(F.period)) + " against " + esc(quarter(F.prior)) + " · " + count(t.reported) + " of " + count(t.followed) + " followed managers filed · SEC Form 13F, the same figures as the first tab · click a manager or a ticker to open it</p>";
    h += '<div class="im-tiles">' + tile("Managers picking for themselves", count(t.conviction), "banks and index houses shown apart") + tile("They hold", money(t.value), "US-listed stocks and funds") + tile("Bought", money(t.bought), count(t.conviction_in_both) + " filed both quarters", "in") +
      tile("Sold", money(t.sold), "", "out") + tile("Net bought", moneySigned(t.net), "", sign(t.net)) + tile("Under puts · calls", money(t.puts) + " · " + money(t.calls), "shares their options cover, not what was paid") + "</div>";
    var mv = own.filter(function (m) { return m.comparable; }).slice().sort(function (x, y) { return Math.abs(y.net) - Math.abs(x.net); }).slice(0, 14);
    h += '<h2>Who bought and who sold <span class="sub">the fourteen whose books moved most, in dollars</span></h2>' + M.key() + '<div class="im-pic">' + M.pairBars(mv.map(function (m) { return { label: m.name, in: m.bought, out: m.sold, note: "net " + moneySigned(m.net) + " of " + money(m.value) }; }), "im-h-bn") + "</div>";
    h += L(list("w-own", "The big names", "largest first · " + F.groups.filter(function (g) { return g.conviction; }).map(function (g) { return g.label.charAt(1) === g.label.charAt(1).toUpperCase() ? g.label : g.label.toLowerCase(); }).join(", "), NAMES, own.map(function (m) { return nameRow(m, label); }), 1, "desc", "managers", 15)) +
      L(list("w-client", "Banks and index houses", "they hold mostly for clients and indexes, so the boards below leave them out", NAMES, client.map(function (m) { return nameRow(m, label); }), 1, "desc", "managers", 6));
    h += '<h2>What they did, stock by stock <span class="sub">the S&amp;P 500 is the funds that track it, taken together</span></h2>' + M.pairsHtml(L, [
      board(F, "w-b", "Bought most", "net dollars", b.bought, 2, "desc"), board(F, "w-s", "Sold most", "net dollars", b.sold, 2, "asc"),
      board(F, "w-big", "The largest companies", "by market value: what the big names did in each", b.largest, 8, "desc"), board(F, "w-held", "Held by the most of them", "", b.most_held, 7, "desc"),
      board(F, "w-new", "Started by several at once", "two or more opened it this quarter", b.started, 5, "desc"), board(F, "w-left", "Left by several at once", "two or more closed it this quarter", b.left, 6, "desc"),
      board(F, "w-mb", "More buyers than sellers", "five or more of them traded it", b.more_buyers, 3, "desc"), board(F, "w-ms", "More sellers than buyers", "", b.more_sellers, 4, "desc"),
      board(F, "w-bet", "Their largest bets", "5% or more of someone's book", b.big_bets, 10, "desc")]);
    var grid = heldGrid(F);
    if (grid) h += '<h2>Who holds what <span class="sub">share of each book in each stock · ▲ bought or started, ▼ cut or left this quarter · darker is a larger bet</span></h2><div class="im-pic">' + grid + "</div>";
    var sec = F.sectors || [];
    if (sec.length) h += '<h2>Sectors <span class="sub">what the big names bought and sold</span></h2>' + M.key() + '<div class="im-pic">' + M.pairBars(sec.map(function (s) { return { label: s.sector, in: s.bought, out: s.sold, note: "net " + moneySigned(s.net) + (s.bought_most.length ? " · bought " + s.bought_most.join(", ") : "") + (s.sold_most.length ? " · sold " + s.sold_most.join(", ") : "") }; }), "im-h-bs") + "</div>" +
      L(list("w-sec", "Sectors", "", [{ label: "Sector" }, { label: "Net bought", kind: "usds" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Bought most", kind: "list" }, { label: "Sold most", kind: "list" }], sec.map(function (s) { return [s.sector, s.net, s.bought, s.sold, s.bought_most, s.sold_most]; }), 1, "desc", "sectors", 11));
    var OPT = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Covered", kind: "usd", tip: "Value of the shares the options cover" }, { label: "Managers", kind: "int" }, { label: "Who", kind: "list" }];
    function opt(rows) { return (rows || []).map(function (o) { return [o.t, o.n, o.usd, o.managers, o.who]; }); }
    h += '<h2>Puts and calls <span class="sub">sized by the shares they cover · the form does not say whether an option protects a holding or is a bet</span></h2>' + M.pairsHtml(L, [list("w-put", "Most under puts", "", OPT, opt(F.puts), 2, "desc", "names"), list("w-call", "Most under calls", "", OPT, opt(F.calls), 2, "desc", "names")]);
    var alike = alikeGrid(F);
    if (alike || (F.pairs || []).length) h += '<h2>Whose books are alike <span class="sub">percent of two books that is the same stocks</span></h2>' + (alike ? '<div class="im-pic">' + alike + "</div>" : "") +
      L(list("w-pair", "Closest pairs", "the smaller weight in each stock both hold, added up", [{ label: "Manager", open: "m", key: 3 }, { label: "And", open: "m", key: 4 }, { label: "In common", kind: "pct" }], F.pairs || [], 2, "desc", "pairs", 10));
    var q = ((C && C.quarters) || []).filter(function (x) { return x.complete && isNum(x.overlap); });
    if (q.length > 5) {
      var pts = q.map(function (x) { return [quarter(x.period), x.overlap]; }), top = q.map(function (x) { return [quarter(x.period), x.top20_share]; });
      h += '<h2>How crowded together they are, since ' + esc(q[0].period.slice(0, 4)) + ' <span class="sub">hedge funds followed on the crowding page</span></h2><div class="im-pic"><h3>Average share of two books in common</h3>' + lines("w-over", [{ name: "In common", color: IN, points: pts }], { fmt: function (v) { return v.toFixed(1) + "%"; }, label: "Average overlap of two books by quarter" }) +
        "<h3>Change on a year, points</h3>" + M.columns(onYear(pts, 4, function (v) { return (v < 0 ? "−" : "+") + Math.abs(v).toFixed(2); }), "im-h-ov", { W: room(), h: 110, fmt: function (v) { return v.toFixed(2); }, label: "Change on a year" }) +
        "<h3>Share of their money in the twenty names they hold most</h3>" + lines("w-top20", [{ name: "Top twenty", color: IN, points: top }], { h: 150, fmt: function (v) { return v.toFixed(1) + "%"; }, label: "Top twenty share by quarter" }) + "</div>";
    }
    if ((F.late || []).length) h += '<p class="im-note">No report for ' + esc(quarter(F.period)) + ": " + esc(F.late.map(function (x) { return x.name; }).join(", ")) + ".</p>";
    h += '<h2>More on them</h2><div class="im-card im-text"><p><a href="/13f.html">13F book</a>: eighteen managers in depth, quarter by quarter · <a href="/hf-crowding.html">Hedge fund crowding</a>: which crowded names are at risk · <a href="/who-buys.html">Who is buying</a>: insiders, big funds and retail tested since 1996 · <a href="/smart-money-footprints.html">Smart money footprints</a>: every signal on one stock</p><p>' + esc(F.note) + " " + esc(stamp(F)) + "</p></div>";
    return h;
  }

  /* =============================================================== positioning =============================================================== */
  var LEG = { positioning: "Futures", flows: "Fund flows", tape: "Tape", inst13f: "13F managers", exchange: "Exchanges" };
  function gauge(v) { return !isNum(v) ? DASH : (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(0); }
  var MARKET = [{ label: "Market" }, { label: "Reading", kind: "score", tip: "From -100 (being sold) to +100 (being bought): futures positioning, fund flows, the tape and 13F managers together" }, { label: "Says" }, { label: "Funds, 5 days", kind: "usds" }, { label: "Funds, 20 days", kind: "usds" }, { label: "Of assets", kind: "pcts" },
    { label: "Futures: speculators", tip: "Net position of managed money or leveraged funds and where it stands in its own three years" }, { label: "Futures, 4 weeks", kind: "pp", tip: "Change in that net position, points of open interest" }, { label: "13F managers" }, { label: "Assets of its funds", kind: "usd" }, { label: "Kind" }];
  function marketRow(m, cls) {
    var g = (m.cot || {}).groups || {}, s = g.mm || g.lf || g.nc, leg = (m.legs || {}).inst13f, f = m.flows || {};
    return [m.name, m.score, m.verdict ? m.verdict.charAt(0) + m.verdict.slice(1).toLowerCase() : null, f.w5, f.w20, isNum(f.w20) && f.aum ? 100 * f.w20 / f.aum : null, s ? (s.net > 0 ? "long " : "short ") + pct(Math.abs(s.pct), 1) + " of open interest" + (isNum(s.p3y) ? ", " + ordinal(s.p3y) + " of 100 in 3 years" : "") : null,
      s ? s.d4_pct : null, leg && leg.why ? leg.why.replace(/^13F managers /, "").replace(/ of \d+ of its ETFs over the quarter/, "") : null, f.aum, cls[m.cls] || m.cls];
  }
  function positionHtml(docs, L) {
    L = L || M.gridHtml;
    var A = docs["data/smart-money-footprints/assets.json"], P = docs["data/institutional-footprint.json"], H = docs["data/history/institutional-footprint.json"], C = docs["data/cot-desk.json"], D = docs["data/dix.json"], DH = docs["data/dix-history.json"], N = docs["data/nyfed-primary-dealer.json"];
    if (A === undefined) return none("Reading how money is placed…");
    if (!A && !P && !C) return none("The positioning documents are not on file yet.");
    var h = "", cls = {}, po = (P || {}).posture || {};
    ((A || {}).classes || []).forEach(function (c) { cls[c.id] = c.label; });
    h += '<p class="im-asof">' + (A ? "Funds and tape as of " + esc(day(A.as_of || (A.etf_summary || {}).flows_as_of)) + " · " : "") + (C ? "futures as of " + esc(day(C.report_date)) + " (CFTC) · " : "") + "every market: stocks, bonds, currencies, metals, energy, farm goods, crypto</p>";
    var sp = ((A || {}).markets || []).filter(function (m) { return m.id === "sp500"; })[0], lev = ((A || {}).leverage || {}), md = lev.margin_debt || {};
    h += '<div class="im-tiles">' + (sp ? tile("S&P 500", gauge(sp.score), (sp.verdict || "").toLowerCase() + ", from −100 to +100", sign(sp.score)) : "") + (isNum(po.risk_now) ? tile("Risk they carry now", gauge(po.risk_now), String(po.now_label || "").toLowerCase() + " · active managers' exposure and leverage", sign(po.risk_now)) : "") +
      (isNum(po.risk_forward) ? tile("Risk ahead", gauge(po.risk_forward), String(po.forward_label || "").toLowerCase() + " · hedging demand and buyback calendar", sign(po.risk_forward)) : "") +
      (D && D.current ? tile("Dark pool buying (DIX)", pct(D.current.dix_pct, 1), ordinal(D.statistics.dix_percentile_1y) + " of 100 in a year · " + day(D.data_date)) + tile("Dealer gamma (GEX)", moneySigned(D.current.gex_billions * 1e9), D.current.gex_billions > 0 ? "dealers dampen moves" : "dealers amplify moves", sign(D.current.gex_billions)) : "") +
      (isNum(md.latest_b) ? tile("Margin debt", money(md.latest_b * 1e9), pctSigned(md.yoy_pct, 1) + " on a year · " + month(md.month)) : "") + "</div>";
    if (A) {
      var ms = first(A.markets || [], "id", "sp500"), rank = ms.filter(function (m) { return isNum(m.score) && m.id !== "sp500"; }).sort(function (x, y) { return y.score - x.score; });
      var bars = (sp ? [sp] : []).concat(rank.length > 20 ? rank.slice(0, 10).concat(rank.slice(-10)) : rank);
      h += '<h2>Every market <span class="sub">the S&amp;P 500, then the ten most bought and the ten most sold · futures, fund flows, tape and 13F managers together</span></h2>' + M.key() + '<div class="im-pic">' + M.signedBars(bars.map(function (m) { return { label: m.name, v: m.score, note: (m.verdict || "").toLowerCase() }; }), "im-h-pm", gauge, 210) + "</div>";
      h += L(list("p-mk", "Every market, line by line", "what pushes each reading", MARKET, ms.filter(function (m) { return m.id !== "sp500"; }).map(function (m) { return marketRow(m, cls); }), 1, "desc", "markets", 16, { pin: sp ? [marketRow(sp, cls)] : null }));
      var by = (A.flows || {}).by_class || [];
      if (by.length) h += '<h2>Where fund money went, by class <span class="sub">20 trading days · created less redeemed</span></h2>' + M.key({ in: "shares created", out: "redeemed" }) + '<div class="im-pic">' + M.signedBars(by.map(function (g) { return { label: g.cls, v: g.w20, note: count(g.n) + " funds, " + money(g.aum) + "; 5 days " + moneySigned(g.w5) }; }), "im-h-pc") + "</div>";
    }
    var hist = H && !Array.isArray(H) ? Object.keys(H).filter(function (k) { return /^\d{4}-\d{2}-\d{2}$/.test(k); }).sort() : [];
    if (hist.length > 5) h += '<h2>Risk now and risk ahead, day by day <span class="sub">on file since ' + esc(day(hist[0])) + "</span></h2><div class=\"im-pic\">" + lines("p-risk", [{ name: "Now", color: IN, points: hist.map(function (k) { return [day(k), H[k].now]; }) }, { name: "Ahead", color: MUTE, dash: "5 3", points: hist.map(function (k) { return [day(k), H[k].fwd]; }) }],
      { zero: true, fmt: gauge, label: "Risk carried now and risk ahead by day" }) + "</div>";
    if (C && (C.markets || []).length) {
      var core = C.markets.filter(function (m) { return m.core && (m.g || {}).nc; }), es = core.filter(function (m) { return m.t === "ES"; })[0], FUT = [{ label: "Market" }, { label: "Speculators, net", kind: "usds", tip: "Large speculators (CFTC legacy report), contracts at the report day's price" }, { label: "Of open interest", kind: "pcts" }, { label: "Rank, 3 years", kind: "int", tip: "0 is the most short of three years, 100 the most long" },
        { label: "Rank, all years", kind: "int" }, { label: "Week", kind: "pp", tip: "Change in points of open interest" }, { label: "4 weeks", kind: "pp" }, { label: "Commercials", kind: "pcts" }, { label: "Funds", kind: "pcts", tip: "Leveraged funds or managed money" }, { label: "On file since", kind: "date" }];
      var fr = function (m) { var g = m.g, s = g.nc, u = g.lf || g.mm, p = s.p || {}; return [m.name, s.usd, s.pct, p["3y"], p.all, s.d1_pct, s.d4_pct, (g.cm || {}).pct, u ? u.pct : null, m.first]; };
      h += '<h2>Futures <span class="sub">what speculators hold, with each market’s own history</span></h2>' + L(list("p-fut", "The main futures markets", "CFTC, positions of " + day(C.report_date), FUT, core.filter(function (m) { return m !== es; }).map(fr), 3, "desc", "markets", 14, { pin: es ? [fr(es)] : null, note: "Every market and every trader group: the COT page." })) + '<p class="im-note"><a href="/cot-extremes.html">Open the COT page</a></p>';
    }
    if (N && (N.by_tenor_usd_b || {}).TREASURY_COUPONS) {
      var tc = N.by_tenor_usd_b.TREASURY_COUPONS, ti = N.by_tenor_usd_b.TIPS || {}, co = N.corporate || {}, yr = Object.keys(tc).map(Number).sort(function (a, b) { return a - b; });
      h += '<h2>Dealers’ books <span class="sub">New York Fed primary dealers, week of ' + esc(day(N.as_of)) + " · newest issue of each maturity, net</span></h2>" + M.key({ in: "long", out: "short" }) + '<div class="im-pic">' +
        M.signedBars(yr.map(function (y) { return { label: y + "-year Treasury", v: tc[y] * 1e9, note: isNum(ti[y]) ? "inflation-linked " + moneySigned(ti[y] * 1e9) : "" }; }).concat(isNum(co.net_bonds_b) ? [{ label: "Corporate bonds", v: co.net_bonds_b * 1e9, note: "under 5 years " + moneySigned(co.net_under5y_b * 1e9) + ", 5 years and more " + moneySigned(co.net_5yplus_b * 1e9) }] : []), "im-h-pd") + "</div>";
    }
    if (DH && (DH.dates || []).length > 300) {
      var pts = DH.dates.map(function (d, i) { return [d, DH.dix_pct[i]]; }), avg = [], sum = 0, buf = [];
      pts.forEach(function (p) { buf.push(p[1]); sum += p[1] || 0; if (buf.length > 20) sum -= buf.shift() || 0; avg.push([p[0], buf.length === 20 ? sum / 20 : null]); });
      var a2 = thin(avg, 700).map(function (p) { return [day(p[0]), p[1]]; }), bk = (((D || {}).backtest_forward_returns_by_dix_bucket || {}).forward_20d) || {};
      h += '<h2>Dark pool buying since ' + esc(DH.dates[0].slice(0, 4)) + ' <span class="sub">DIX: the share of dark-pool volume in S&amp;P 500 stocks that is short sales by market makers, read as buying · 20-day average</span></h2><div class="im-pic">' + lines("p-dix", [{ name: "20-day average", color: IN, points: a2 }], { fmt: function (v) { return v.toFixed(1) + "%"; }, mark: 45, markLabel: "45%: heavy buying", label: "DIX since 2011" }) +
        "<h3>Change on a year, points</h3>" + M.columns(thin(onYear(avg, 252, function (v) { return (v < 0 ? "−" : "+") + Math.abs(v).toFixed(1); }), 240).map(function (p) { return { x: day(p.x), v: p.v, tip: p.tip.replace(p.x, day(p.x)) }; }), "im-h-dx", { W: room(), h: 110, fmt: function (v) { return v.toFixed(1); }, label: "Change on a year" }) + "</div>" +
        L(list("p-dixb", "What the S&P 500 did next", "20 trading days after each level of DIX", [{ label: "DIX" }, { label: "Days", kind: "int" }, { label: "Average", kind: "pcts" }, { label: "Middle", kind: "pcts" }, { label: "Up", kind: "pct" }], Object.keys(bk).map(function (k) { return [k.replace("<", "under ").replace(">=", "over ") + "%", bk[k].n, bk[k].avg_return_pct, bk[k].median, bk[k].win_rate_pct]; }), null, null, "levels", 8)) +
        '<p class="im-note"><a href="/dix/index.html">DIX and GEX in full</a></p>';
    }
    h += '<h2>How to read this</h2><div class="im-card im-text"><p>A reading joins four things: how speculators stand in futures, money going into or out of a market’s funds, whether its funds trade like something being accumulated, and what 13F managers did in those funds. Fewer than two of them on file: no reading.</p><p>' + esc(stamp(A || C)) + ' More: <a href="/smart-money-footprints.html">footprints for each stock and fund</a> · <a href="/etf-holdings-desk.html">crowding and risk heat maps</a> · <a href="/money-flow-map.html">money flow map</a></p></div>';
    return h;
  }

  /* ================================================================= insiders ================================================================= */
  var ICO = [{ label: "Ticker", open: "t" }, { label: "Company" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Net", kind: "usds" }, { label: "Buyers", kind: "int" }, { label: "Sellers", kind: "int" }, { label: "CEO or CFO", kind: "int", tip: "Chief executives and finance chiefs among the buyers" },
    { label: "Last buy", kind: "date" }, { label: "Last sale", kind: "date" }, { label: "S&P 500", kind: "bool" }];
  function icoRow(r) { return [r.ticker, r.name, r.buy_usd, r.sell_usd, r.net_usd, r.buyers, r.sellers, r.ceo_cfo_buyers, r.last_buy || null, r.last_sell || null, r.aggregate ? null : !!r.sp500]; }
  function ico(id, title, sub, rows, j, dir) {
    var all = rows || [], agg = all.filter(function (r) { return r.aggregate; }), L = M.lead(ICO, all.filter(function (r) { return !r.aggregate; }).map(icoRow), j, 2);
    return list(id, title, sub, L.cols, L.rows, L.j, dir, "companies", null, agg.length ? { pin: M.lead(ICO, agg.map(icoRow), j, 2).rows } : null);
  }
  /* Who is in a cluster: officers, directors, and holders above ten percent (a fund, usually) told apart. */
  function people(c) {
    var o = { exec: 0, dir: 0, big: 0, execUsd: 0, bigUsd: 0 };
    (c.insiders || []).forEach(function (x) {
      var r = String(x.role || ""), large = /10 ?%|10 percent|ten percent/i.test(r), exec = /chief|ceo|cfo|coo|president|officer|\bevp\b|\bsvp\b|\bvp\b|treasurer|counsel|chair/i.test(r);
      if (exec) { o.exec++; o.execUsd += x.total_value || 0; } else if (large) { o.big++; o.bigUsd += x.total_value || 0; } else o.dir++;
    });
    return o;
  }
  var CLU = [{ label: "Ticker", open: "t" }, { label: "Company" }, { label: "People", kind: "int" }, { label: "Bought", kind: "usd" }, { label: "Executives", kind: "int" }, { label: "Directors", kind: "int" }, { label: "Holders above 10%", kind: "int", tip: "Usually a fund, not someone who works there" }, { label: "By executives", kind: "usd" },
    { label: "Average paid", kind: "px" }, { label: "Price now", kind: "px" }, { label: "Since", kind: "pcts", tip: "Price now against what they paid on average" }, { label: "Company worth", kind: "usd" }, { label: "Last buy", kind: "date" }, { label: "Sector" }];
  function cluRow(c) { var p = people(c), f = c.fundamentals || {}, off = (c.n_off_tape || 0) > 0; return [c.ticker, c.company, c.n_insiders, c.total_value, p.exec, p.dir, p.big, p.execUsd, c.avg_price, f.price_now, !off && c.avg_price && f.price_now ? 100 * (f.price_now / c.avg_price - 1) : null, f.market_cap, c.last_buy, f.sector]; }
  function insidersHtml(docs, L) {
    L = L || M.gridHtml;
    var S = docs["data/insider-history.json"], C = docs["data/insider-clusters.json"], R = docs["data/insider-radar.json"], I = docs["data/insider-industry-cluster.json"], Z = docs["data/insider-sell-cluster.json"], B = docs["data/insider-buyback-confluence.json"], W = docs["data/who-buys.json"];
    if (S === undefined) return none("Reading insiders’ trades…");
    if (!S && !C) return none("The insiders’ documents are not on file yet.");
    var h = "";
    if (S) {
      var q = S.last_90_days, m30 = S.last_30_days, y = S.year_change || {}, col = S.monthly_columns, at = function (r, k) { return r[col.indexOf(k)]; };
      h += '<p class="im-asof">' + esc(S.reading) + " Trades filed through " + esc(day(S.as_of)) + " · SEC Form 4, open-market buys and sales only · grants, options and gifts left out</p>";
      h += '<div class="im-tiles">' + tile("Buyers among those trading", pct(100 * q.buyer_share, 0), "last 90 days · " + ordinal(q.buyer_share_pct_rank_since_2006) + " of 100 since 2006, usual " + pct(100 * q.buyer_share_median_since_2006, 0)) + tile("Bought, 90 days", money(q.buy_usd), count(q.buyers) + " insiders", "in") + tile("Sold, 90 days", money(q.sell_usd), count(q.sellers) + " insiders", "out") +
        tile("Last 30 days", pct(100 * m30.buyer_share, 0), "buyers among those trading · " + ordinal(m30.buyer_share_pct_rank_since_2006) + " of 100") + tile("Buyers on a year", pctSigned(y.buyers_pct, 0), month(y.month) + " against " + month(y.vs), sign(y.buyers_pct)) + tile("Sellers on a year", pctSigned(y.sellers_pct, 0), month(y.month) + " against " + month(y.vs)) + "</div>";
      var share = S.monthly.map(function (r) { return [month(at(r, "month")), 100 * at(r, "buyer_share")]; }), roll = (S.rolling_3m_buyer_share || []).map(function (r) { return [month(r[0]), 100 * r[1]]; }), pc = function (v) { return v.toFixed(0) + "%"; };
      h += '<h2>Buyers against sellers since ' + esc(String(at(S.monthly[0], "month")).slice(0, 4)) + ' <span class="sub">share of insiders trading that month who bought · high marks were lows in the market: ' + esc((S.most_buying_months || []).slice(0, 3).map(function (x) { return month(x[0]); }).join(", ")) + '</span></h2><div class="im-pic">' +
        lines("s-share", [{ name: "Three months", color: IN, points: roll.length === share.length ? roll : share }], { fmt: pc, mark: 100 * q.buyer_share_median_since_2006, markLabel: "usual", label: "Share of insiders buying, by month" }) + "<h3>Change on a year, points</h3>" +
        M.columns(onYear(roll.length ? roll : share, 12, function (v) { return (v < 0 ? "−" : "+") + Math.abs(v).toFixed(0); }), "im-h-iy", { W: room(), h: 110, fmt: function (v) { return v.toFixed(0); }, label: "Change on a year" }) + "</div>";
      var sq = S.sp500_quarterly_columns || [], six = function (r, k) { return r[sq.indexOf(k)]; }, sp = (S.sp500_quarterly || []).filter(function (r) { return isNum(six(r, "buyer_share")); });
      if (sp.length > 6) h += '<div class="im-pic"><h3>The same for S&amp;P 500 companies, by quarter</h3>' + lines("s-sp", [{ name: "S&P 500 buyers", color: IN, points: sp.map(function (r) { return [String(six(r, "quarter")).replace(/^(\d{4})Q(\d)$/, "Q$2 $1"), 100 * six(r, "buyer_share")]; }) }], { h: 150, fmt: pc, label: "S&P 500 share of insiders buying by quarter" }) + "</div>";
      h += L(list("s-mon", "Every month", "", [{ label: "Month" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Buyers", kind: "int" }, { label: "Sellers", kind: "int" }, { label: "Buyers' share", kind: "pct" }, { label: "CEO and CFO buyers", kind: "int" }, { label: "Directors", kind: "int" }, { label: "Holders above 10%", kind: "int" }, { label: "Companies bought", kind: "int" }],
        S.monthly.map(function (r) { return [at(r, "month"), at(r, "buy_usd"), at(r, "sell_usd"), at(r, "buyers"), at(r, "sellers"), 100 * at(r, "buyer_share"), at(r, "ceo_cfo_buyers"), at(r, "director_buyers"), at(r, "owner10_buyers"), at(r, "companies_bought")]; }), 0, "desc", "months", 6));
      h += '<h2>Companies <span class="sub">last 90 days · all S&amp;P 500 companies together on top</span></h2>' + M.pairsHtml(L, [ico("s-b", "Bought most", "dollars", S.top_buys_90d, 2, "desc"), ico("s-s", "Sold most", "dollars", S.top_sales_90d, 3, "desc"),
        ico("s-c", "Bought by the chief executive or finance chief", "", S.ceo_cfo_buys_90d, 2, "desc"), ico("s-3", "Several people buying at once", "last 30 days, three or more", S.buying_clusters_30d, 5, "desc")]);
    }
    if (C && (C.clusters || []).length) {
      var two = C.clusters.filter(function (c) { return c.n_insiders >= 2; }), led = two.filter(function (c) { return people(c).exec > 0; });
      h += '<h2>Two or more people buying <span class="sub">last ' + esc(count(C.lookback_days)) + ' days · executives told apart from holders above 10%</span></h2>' + M.pairsHtml(L, [list("s-cl", "With an executive among them", "someone who runs the company is buying", CLU, led.map(cluRow), 3, "desc", "companies"), list("s-cl2", "Directors and large holders only", "", CLU, two.filter(function (c) { return !people(c).exec; }).map(cluRow), 3, "desc", "companies")]);
    }
    if (R && ((R.decline_buys || []).length || (R.set_aside || []).length)) {
      var fell = {}, keep = (R.decline_buys || []).filter(function (x) { var k = x.ticker + "|" + x.insider_name; if (fell[k]) return false; fell[k] = 1; return true; });
      h += '<h2>Bought after a fall</h2>' + L(list("s-fall", "Buying while the price was down", "the 60 days before the purchase", [{ label: "Ticker", open: "t" }, { label: "Fell", kind: "pcts" }, { label: "Dollars", kind: "usd" }, { label: "Insider" }, { label: "Role" }, { label: "Price", kind: "px" }, { label: "Traded", kind: "date" }],
        keep.map(function (x) { return [x.ticker, x.ret_60d_pct, x.value, x.insider_name, String(x.title || "").replace(/:\s*$/, ""), x.price, x.txn_date]; }), 2, "desc", "purchases", 10, { note: "A falling price alone is not a reason to buy: many of these are very small companies." }));
    }
    var pair = [];
    if (I && (I.industries || []).length) pair.push(list("s-ind", "Industries where many companies' insiders buy", "distinct companies, last " + count(I.lookback_days) + " days", [{ label: "Industry" }, { label: "Companies", kind: "int" }, { label: "Of those listed", kind: "pct" }, { label: "Against its own past", tip: "Standard deviations from this industry's own history" }, { label: "Insiders", kind: "int" }, { label: "Bought", kind: "usd" }, { label: "Largest part", tip: "The company with the most of the dollars, and its share" }, { label: "Sector" }],
      I.industries.map(function (x) { return [x.industry, x.n_companies, x.thin_universe ? null : x.participation_pct, isNum(x.z_vs_own_history) ? (x.z_vs_own_history > 0 ? "+" : "−") + Math.abs(x.z_vs_own_history).toFixed(1) + " sd" : null, x.n_insiders, x.total_value_usd, x.top_company ? x.top_company + " " + pct(x.top_company_share_pct, 0) : null, x.sector]; }), 2, "desc", "industries", 10));
    if (Z && (Z.all_clusters || []).length) pair.push(list("s-sell", "Three or more people selling", "14 days, planned sales left out", [{ label: "Ticker", open: "t" }, { label: "Company" }, { label: "People", kind: "int" }, { label: "Sold", kind: "usd" }, { label: "Most of a holding", kind: "pct", tip: "The largest share of a holding one of them sold" }, { label: "Price", kind: "px" }, { label: "Company worth", kind: "usd" }],
      Z.all_clusters.map(function (x) { return [x.ticker, x.name, x.n_distinct_sellers, x.total_sale_value_usd, x.max_pct_holdings_sold, x.price, x.market_cap_usd]; }), 3, "desc", "companies", 10));
    if (B && (B.all_confluences || []).length) pair.push(list("s-bb", "Insiders buying and a buyback announced", "", [{ label: "Ticker", open: "t" }, { label: "Company" }, { label: "Buyback, of the company", kind: "pct" }, { label: "Announced", kind: "date" }, { label: "Insiders", kind: "int" }, { label: "Bought", kind: "usd" }],
      B.all_confluences.map(function (x) { var b = x.buyback_stats || {}, s = x.insider_stats || {}; return [x.ticker, x.name, b.pct_market_cap, b.announcement_date, s.n_buyers, s.total_value_usd]; }), 2, "desc", "companies"));
    if (pair.length) h += "<h2>Industries, sellers and buybacks</h2>" + M.pairsHtml(L, pair);
    var rec = W && W.record && W.record.cluster;
    h += '<h2>Does it work</h2><div class="im-card im-text">' + (rec && rec.words ? "<p>Tested on every month since 2006, after costs: " + esc(rec.words) + "</p>" : "") + '<p><a href="/who-buys.html">Who is buying</a> tests insiders, big funds and retail together; <a href="/insider-desk.html">the insider desk</a> has each trade; stakes above five percent are under Stakes.</p>' +
      (S ? "<p>" + esc(S.method) + " " + esc((S.limitations || []).join(" ")) + " " + esc(stamp(S)) + "</p>" : "") + "</div>";
    return h;
  }

  /* ============================================================== additions to two tabs ============================================================== */
  function leverageHtml(docs, L) {
    L = L || M.gridHtml;
    var A = docs["data/smart-money-footprints/assets.json"];
    if (!A) return "";
    var ms = first((A.markets || []).filter(function (m) { return m.leveraged && (m.leveraged.bull_n || m.leveraged.bear_n); }), "id", "sp500");
    if (!ms.length) return "";
    var COL = [{ label: "Market" }, { label: "Bull funds, 20 days", kind: "usds", tip: "Money into (out of) leveraged funds that gain when it rises" }, { label: "Bear funds, 20 days", kind: "usds", tip: "Money into (out of) funds that gain when it falls" }, { label: "Lean", kind: "usds", tip: "Bull less bear: positive is money betting on a rise" }, { label: "Lean, 5 days", kind: "usds" }, { label: "Bull assets", kind: "usd" }, { label: "Bear assets", kind: "usd" }, { label: "Funds", kind: "int" }];
    var row = function (m) { var v = m.leveraged; return [m.name, v.bull_w20, v.bear_w20, (v.bull_w20 || 0) - (v.bear_w20 || 0), (v.bull_w5 || 0) - (v.bear_w5 || 0), v.bull_aum, v.bear_aum, (v.bull_n || 0) + (v.bear_n || 0)]; };
    var sp = ms[0].id === "sp500" ? ms[0] : null, big = ms.slice().sort(function (a, b) { return Math.abs(row(b)[3]) - Math.abs(row(a)[3]); }).slice(0, 12);
    return '<h2>Leveraged bets, market by market <span class="sub">money into bull funds less money into bear funds, 20 trading days · fast money, often wrong at turns</span></h2>' + M.key({ in: "betting on a rise", out: "betting on a fall" }) + '<div class="im-pic">' + M.signedBars((sp ? [sp] : []).concat(big.filter(function (m) { return m !== sp; })).map(function (m) { return { label: m.name, v: row(m)[3] }; }), "im-h-lv") + "</div>" +
      L(list("f-levm", "Leveraged and inverse funds", "short-term bond funds that hedge are counted with the bear funds of bonds", COL, ms.filter(function (m) { return m !== sp; }).map(row), 3, "desc", "markets", 10, { pin: sp ? [row(sp)] : null }));
  }
  function brief(s) { s = String(s || "").replace(/&quot;/g, '"').replace(/&amp;/g, "&").replace(/\s+/g, " ").trim(); return s ? (s.length > 170 ? s.slice(0, s.lastIndexOf(" ", 168)) + "…" : s) : null; }
  function activistsHtml(docs, L) {
    L = L || M.gridHtml;
    var A = docs["data/activist-13d.json"];
    if (!A) return "";
    var known = (A.all_setups || A.top_setups || []).concat(A.stakes_not_scored || []);
    var COL = [{ label: "Ticker", open: "t" }, { label: "Company" }, { label: "Who" }, { label: "Stake", kind: "pct" }, { label: "Before", kind: "pct" }, { label: "Went" }, { label: "Company worth", kind: "usd" }, { label: "Filed", kind: "date" }, { label: "Form" }, { label: "Why, in its words" }];
    var row = function (x) { return [x.target_ticker, x.target_name, x.activist_name || x.filer, x.pct_owned, isNum(x.pct_owned_previous) ? x.pct_owned_previous : x.stake_direction === "new" ? null : x.pct_owned_first_in_window, { up: "raised", down: "cut", new: "new" }[x.stake_direction] || x.stake_direction || null, (x.market_data || {}).mcap, x.filing_date, String(x.form || "").replace("SCHEDULE ", ""), brief(x.purpose)]; };
    return '<h2>Activists <span class="sub">' + esc(count((A.summary || {}).activists_tracked)) + ' followed by name, and every new 13D</span></h2>' + M.pairsHtml(L, [list("o-act", "Known activists, latest filings", "", COL, known.map(row), 7, "desc", "filings"), list("o-13d", "New 13D filings", "any filer that may seek to influence a company", COL, (A.new_13d_all_filers || []).map(row), 7, "desc", "filings")]);
  }

  var STYLE = ".im-heat{border-collapse:separate;border-spacing:2px;font-size:11px;font-variant-numeric:tabular-nums}.im-heat td{min-width:44px;height:24px;text-align:center;color:#e6eaf2;border-radius:3px;padding:0 4px;white-space:nowrap}.im-heat td.self{background:#1c2433}" +
    ".im-heat tbody th{position:sticky;left:0;background:#0f131a;text-align:left;font-weight:600;padding-right:8px;white-space:nowrap;z-index:1}.im-heat thead th{vertical-align:bottom;height:118px;padding:0;font-weight:500}.im-heat thead span{writing-mode:vertical-rl;transform:rotate(180deg);white-space:nowrap;color:#a8b3c7;max-height:114px;overflow:hidden;text-overflow:ellipsis;font-size:11px}" +
    ".im-svg.im-wide{max-width:none}.im-heat td.in{color:#fff}.im-heat td.out{color:#ffb28f}.im-lines{cursor:crosshair;touch-action:pan-y}.im-read{min-height:18px}.im-read b{color:#e6eaf2;font-weight:600;margin-right:4px}";
  if (win && win.document) {
    var css = win.document.createElement("style");
    css.id = "im-fold-style"; css.textContent = STYLE;
    win.document.head.appendChild(css);
    watch(win);
  }

  M.addTab({ id: "whales", label: "Big names", docs: ["data/institutions/followed.json", "data/crowding-board.json"], html: namesHtml });
  M.addTab({ id: "insiders", label: "Insiders · since 2006", docs: ["data/insider-history.json", "data/insider-clusters.json", "data/insider-radar.json", "data/insider-industry-cluster.json", "data/insider-sell-cluster.json", "data/insider-buyback-confluence.json", "data/who-buys.json"], html: insidersHtml });
  M.addTab({ id: "positioning", label: "Positioning · every market", docs: ["data/smart-money-footprints/assets.json", "data/institutional-footprint.json", "data/history/institutional-footprint.json", "data/cot-desk.json", "data/dix.json", "data/dix-history.json", "data/nyfed-primary-dealer.json"], html: positionHtml });
  M.addAfter("flows", { docs: ["data/smart-money-footprints/assets.json"], html: leverageHtml });
  M.addAfter("stakes", { docs: ["data/activist-13d.json"], html: activistsHtml });

  return { namesHtml: namesHtml, positionHtml: positionHtml, insidersHtml: insidersHtml, leverageHtml: leverageHtml, activistsHtml: activistsHtml, lines: lines, readout: readout, onYear: onYear, people: people, heldGrid: heldGrid, alikeGrid: alikeGrid, ordinal: ordinal };
});
