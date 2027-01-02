/* jh-institutional-money-more.js - three desks added beside the Institutional money desk's first three.   jh-reskin-skip
 *
 * Reads what three more engines publish and computes nothing of its own:
 *   data/fund-owners.json (+ /stocks.json, /funds.json, /t/<TICKER>.json)
 *       justhodl-fund-owners: every registered fund's N-PORT report - which mutual funds and ETFs hold each stock,
 *       what they bought and sold, each fund's dollars in and out, what funds hold by asset class
 *   data/dark-pool-weekly.json (+ /stocks.json, /t/<TICKER>.json)
 *       justhodl-dark-pool-weekly: FINRA's weekly file of what traded in dark pools and off exchange, per stock
 *   data/ownership-feed.json (+ /feed.json, /stocks.json, /t/<TICKER>.json)
 *       justhodl-ownership-feed: Schedule 13D / 13G stakes beside insiders' Form 4 buys and sells
 * Every list opens whole, sorts both ways on every column, can be searched and saved as a file (the desk's own lists).
 * Colour: money in is solid blue and money out is hatched orange, as on the rest of the desk; dollars that are only
 * TRADED (dark pools) carry no side and are drawn in a neutral ink.
 * Khalid 2026-11-30: "Per-stock mutual-fund ownership from SEC N-PORT. FINRA's dark-pool file. A feed of 13D/13G stakes
 * and insider Form 4s ... cover all asset classes not just stocks ... focus on the dollar flow in and out."
 */
(function (root, factory) {
  var desk = typeof module === "object" && module.exports ? require("./jh-institutional-money.js") : (root && root.JHInstitutionalMoney);
  var api = factory(desk);
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHInstitutionalMoneyMore = api;
})(typeof window !== "undefined" ? window : null, function (M) {
  "use strict";
  if (!M) return {};
  var NEUTRAL = "#8b96ab";
  var esc = M.esc, money = M.money, moneySigned = M.moneySigned, count = M.count, pct = M.pct, pctSigned = M.pctSigned, day = M.day, tile = M.tile, isNum = M.isNum, sign = M.sign;
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function month(s) { var m = /^(\d{4})-(\d{2})/.exec(String(s || "")); return m ? MONTHS[+m[2] - 1] + " " + m[1] : "–"; }
  function rowsOf(doc) { return doc && doc.columns ? doc.rows.map(function (r) { var o = {}; doc.columns.forEach(function (c, i) { o[c] = r[i]; }); return o; }) : []; }
  function list(id, title, sub, cols, rows, j, dir, unit, short) { return { id: id, title: title, sub: sub, cols: cols, rows: rows, sort: j == null ? null : { j: j, dir: dir || "desc" }, unit: unit || "rows", short: short }; }
  function stamp(doc) { return "Generated " + String((doc && doc.generated_at) || "").replace("T", " ").slice(0, 16) + " UTC."; }

  /* Columns over time for a figure that has no side (dollars traded, a count): one neutral ink. points = [{x, v, tip}] */
  function magnitude(points, opt) {
    opt = opt || {};
    var f = opt.fmt || money, max = 0;
    points.forEach(function (p) { max = Math.max(max, p.v || 0); });
    if (!points.length || !max) return "";
    var W = M.narrow && M.narrow() ? 400 : 720, H = opt.h || 150, padL = 6, padR = 6, top = 14, bot = 22, bw = (W - padL - padR) / points.length, base = H - bot;
    var h = '<svg class="im-svg" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opt.label || "Over time") + '">';
    points.forEach(function (p, i) {
      var hh = (base - top) * (p.v || 0) / max, x = padL + i * bw + bw * 0.12, w = Math.max(1, bw * 0.76);
      h += '<rect x="' + x.toFixed(1) + '" y="' + (base - hh).toFixed(1) + '" width="' + w.toFixed(1) + '" height="' + Math.max(0.6, hh).toFixed(1) + '" rx="1.5" fill="' + NEUTRAL + '"><title>' + esc(p.tip || (p.x + ": " + f(p.v))) + "</title></rect>";
    });
    h += '<line x1="' + padL + '" y1="' + base + '" x2="' + (W - padR) + '" y2="' + base + '" stroke="' + M.DIM + '" stroke-width="0.8"/>';
    h += '<text x="' + padL + '" y="' + (H - 6) + '" fill="' + M.DIM + '" font-size="10.5">' + esc(points[0].x) + '</text><text x="' + (W - padR) + '" y="' + (H - 6) + '" text-anchor="end" fill="' + M.DIM + '" font-size="10.5">' + esc(points[points.length - 1].x) + "</text>";
    return h + '<text x="' + padL + '" y="10" fill="' + M.DIM + '" font-size="10.5">high ' + esc(f(max)) + "</text></svg>";
  }

  /* ============================================================ registered funds: N-PORT ============================================================ */
  var FSTOCK = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Net bought", kind: "usds", tip: "Funds that report in both quarters: shares added less shares cut, in dollars" }, { label: "Bought", kind: "usd" },
    { label: "Sold", kind: "usd" }, { label: "Funds", kind: "int" }, { label: "Funds change", kind: "ints" }, { label: "New", kind: "int", tip: "Funds that hold it now and did not in their report before" },
    { label: "Closed", kind: "int" }, { label: "Added", kind: "int" }, { label: "Cut", kind: "int" }, { label: "Held", kind: "usd" }, { label: "Of shares out", kind: "pct" }, { label: "Sector" }];
  function fstockRow(s) { return [s.t, s.n, s.net, s.buy, s.sell, s.funds, (s.funds || 0) - (s.funds_b || 0), s.new, s.closed, s.add, s.cut, s.val, s.out, s.sec || (s.etf ? "ETF" : null)]; }
  function fboard(id, title, sub, rows, j, dir) { var L = M.lead(FSTOCK, (rows || []).map(fstockRow), j, 2); return list(id, title, sub, L.cols, L.rows, L.j, dir, "names"); }
  var RESHAPED = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Shares now for one before" }, { label: "Funds", kind: "int" }, { label: "Held now", kind: "usd" }, { label: "Held before", kind: "usd" },
    { label: "Net bought beyond it", kind: "usds" }, { label: "Sector" }];
  var LIFE_NOTE = { "new listing": "No fund held it the quarter before: its holders are not counted as buyers.", "gone": "No fund holds it now: its holders are not counted as sellers.",
    "more shares to every holder": "Every holder’s shares rose together with no split (a merger paid in shares): only what a fund did beyond that counts as buying or selling.",
    "fewer shares to every holder": "Every holder’s shares fell together with no split: only what a fund did beyond that counts as buying or selling." };
  var LIFE = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Funds now", kind: "int" }, { label: "Funds before", kind: "int" }, { label: "Held now", kind: "usd" }, { label: "Held before", kind: "usd" }, { label: "Sector" }];
  function lifeRows(rows) { return (rows || []).map(function (s) { return [s.t, s.n, s.funds, s.funds_b, s.val, s.val_b, s.sec]; }); }
  var FFUND = [{ label: "Fund" }, { label: "Family" }, { label: "New money", kind: "usds", tip: "Shares sold to investors less shares redeemed, the three months of the fund's report" }, { label: "Of its assets", kind: "pcts", tip: "New money against what the fund is worth now, or what it was worth before money left, whichever is larger. Above 100%: the fund is worth less now than the money it took in" },
    { label: "Sold", kind: "usd" }, { label: "Redeemed", kind: "usd" }, { label: "Reinvested", kind: "usd", tip: "Distributions reinvested: not new money" }, { label: "Assets", kind: "usd" }, { label: "Kind" }, { label: "Wrapper" },
    { label: "Index or active" }, { label: "Stocks", kind: "usd" }, { label: "Bonds", kind: "usd" }, { label: "Other funds", kind: "usd" }, { label: "Cash", kind: "usd" }, { label: "Report", kind: "date" }];
  function ffundRow(f) { return [f.name, f.family, f.flow, f.flow_pct, f.sales, f.redeem, f.reinvest, f.net, f.kind, f.wrapper, f.index, f.stocks, f.bonds, f.funds, f.cash, f.as_of]; }
  /* The months the funds' newest reports are for: a month one fund in a hundred reports for, not a lone straggler's. */
  function reportMonths(p) {
    var m = p.report_months || {}, all = Object.keys(m).sort(), n = all.reduce(function (a, k) { return a + (m[k] || 0); }, 0);
    var kept = all.filter(function (k) { return (m[k] || 0) >= 0.01 * n; });
    return kept.length ? kept : all;
  }
  /* A card is half a screen wide: its figures stand right after the name, the family and the dates after them
     (the live proof showed cards of two names and no number). order = the columns' places as they are read. */
  function arrange(cols, rows, j, order) {
    return { cols: order.map(function (i) { return cols[i]; }), rows: (rows || []).map(function (r) { return order.map(function (i) { return r[i]; }); }), j: j == null ? null : order.indexOf(j) };
  }
  var FFUND_ORDER = [0, 2, 3, 7, 4, 5, 6, 1, 8, 9, 10, 11, 12, 13, 14, 15];
  function ffunds(id, title, sub, rows, j, dir) { var A = arrange(FFUND, (rows || []).map(ffundRow), j, FFUND_ORDER); return list(id, title, sub, A.cols, A.rows, A.j, dir, "funds"); }
  var FGROUP = [{ label: "Name" }, { label: "New money", kind: "usds" }, { label: "Of assets", kind: "pcts" }, { label: "Sold", kind: "usd" }, { label: "Redeemed", kind: "usd" }, { label: "Reinvested", kind: "usd" }, { label: "Assets", kind: "usd" }, { label: "Funds", kind: "int" }];
  function fgroup(id, title, sub, rows, j, dir, unit, short) { return list(id, title, sub, FGROUP, (rows || []).map(function (g) { return [g.name, g.flow, g.flow_pct, g.sales, g.redeem, g.reinvest, g.net, g.funds]; }), j == null ? 1 : j, dir, unit || "groups", short); }
  /* A fund's money in is shares sold to investors, its money out shares redeemed: not buying and selling. */
  var FLOW_WORDS = { in: "sold to investors", out: "redeemed", aria: "Sold to investors and redeemed, by row" };
  var FHOLD = [{ label: "Asset class" }, { label: "Held now", kind: "usd" }, { label: "Same funds, before", kind: "usd", tip: "Funds that report in both quarters" }, { label: "Same funds, now", kind: "usd" }, { label: "Change", kind: "usdn", tip: "Price moves and trading together: not money in or out" }, { label: "Change %", kind: "pctn" }];
  /* A whole table fetched by a click opens whole, as the first three desks' do. */
  function whole(x) { [].concat(x).forEach(function (l) { l.open = true; }); return x; }
  function allFundStocks(doc) { return whole(list("n-all", "Every stock a fund holds", "", FSTOCK.concat([{ label: "Listing" }]), rowsOf(doc).map(function (s) { return fstockRow(s).concat([s.life]); }), 11, "desc", "names")); }
  function allFundFunds(doc) { return whole(ffunds("n-allf", "Every fund", "", rowsOf(doc), 7, "desc")); }
  function fundsHtml(H, L) {
    L = L || M.gridHtml;
    if (H === undefined) return '<p class="im-none">Reading the funds’ reports…</p>';
    if (!H) return '<p class="im-none">The fund owners document is not on file yet.</p>';
    var t = H.totals, p = H.period || {}, b = H.boards || {}, h = "", months = reportMonths(p);
    h += '<p class="im-asof">Reports for ' + esc(months.length ? month(months[0]) + " to " + month(months[months.length - 1]) : "–") + " · " + count(t.funds) + " registered funds, " + count(t.funds_in_both) +
      " in both quarters · mutual funds, ETFs and closed-end funds · SEC Form N-PORT</p>";
    h += '<div class="im-tiles">' + tile("Funds", count(t.funds), money(t.net_assets) + " of assets") + tile("Sold to investors", money(t.sales), "three months of each fund's report", "in") +
      tile("Redeemed", money(t.redeem), "", "out") + tile("New money", moneySigned(t.flow), "sold less redeemed", sign(t.flow)) + tile("Reinvested", money(t.reinvest), "distributions; not new money") +
      tile("Stocks: bought · sold", money(t.bought) + " · " + money(t.sold), count(t.stocks) + " US-listed stocks held") + "</div>";
    var full = (H.months || []).filter(function (m) { return m.full; });
    if (full.length) h += '<h2>Dollars in and out, month by month <span class="sub">all funds together · months nine funds in ten have reported</span></h2>' + M.key(FLOW_WORDS) + '<div class="im-pic">' +
      M.pairBars(full.map(function (m) { return { label: month(m.month), in: m.sales, out: m.redeem, note: "new money " + moneySigned(m.flow) + ", " + count(m.funds) + " funds" }; }), "im-h-nm", null, FLOW_WORDS) + "</div>" +
      L(list("n-months", "Every month on file", "a whole month is one nine funds in ten have reported", [{ label: "Month" }, { label: "New money", kind: "usds" }, { label: "Sold", kind: "usd" }, { label: "Redeemed", kind: "usd" },
        { label: "Reinvested", kind: "usd" }, { label: "Funds reporting", kind: "int" }, { label: "Stock funds", kind: "usds" }, { label: "Bond funds", kind: "usds" }, { label: "Mixed", kind: "usds" }, { label: "Whole", kind: "bool" }],
      (H.months || []).map(function (m) { var k = m.by_kind || {}; return [m.month, m.flow, m.sales, m.redeem, m.reinvest, m.funds, k.Stock, k.Bond, k.Mixed, m.full]; }), 0, "desc", "months", 6));
    h += '<h2>Kinds of fund <span class="sub">by what each fund holds · sold to investors and redeemed</span></h2><div class="im-pic">' +
      M.pairBars((H.by_kind || []).map(function (g) { return { label: g.name + " funds", in: g.sales, out: g.redeem, note: "new money " + moneySigned(g.flow) + ", " + count(g.funds) + " funds" }; }), "im-h-nk", null, FLOW_WORDS) + "</div>" +
      M.pairsHtml(L, [fgroup("n-kind", "Kinds of fund", "", H.by_kind, 1, "desc", "kinds"), fgroup("n-wrap", "ETFs and mutual funds", "by the SEC's fund census", H.by_wrapper, 1, "desc", "kinds"),
        fgroup("n-mgmt", "Index funds and active funds", "by the SEC's fund census", H.by_management, 1, "desc", "kinds")]);
    var hold = (H.holdings || []).filter(function (g) { return g.val > 0; });
    h += '<h2>What funds hold, by asset class <span class="sub">every line of every fund</span></h2><div class="im-pic">' +
      magnitude(hold.map(function (g) { return { x: g.name, v: g.val, tip: g.name + ": " + money(g.val) }; }), { label: "Dollars held by asset class", h: 130 }) +
      '<p class="im-key">' + esc(hold.map(function (g) { return g.name + " " + money(g.val); }).join(" · ")) + "</p></div>" +
      L(list("n-hold", "Asset classes", "", FHOLD, (H.holdings || []).map(function (g) { return [g.name, g.val, g.before, g.same, g.chg, g.chg_pct]; }), 1, "desc", "classes", 15));
    h += '<h2>Stocks <span class="sub">what funds bought and sold, quarter on quarter</span></h2>' + M.pairsHtml(L, [fboard("n-b", "Bought most", "net dollars", b.bought, 2, "desc"), fboard("n-s", "Sold most", "net dollars", b.sold, 2, "asc"),
      fboard("n-new", "Most new holders", "funds that did not hold it before", b.new, 7, "desc"), fboard("n-cl", "Most holders gone", "funds that closed it", b.closed, 8, "desc"),
      fboard("n-mf", "Held by most funds", "", b.most_funds, 5, "desc"), fboard("n-sh", "Most of the shares in funds", "of shares outstanding", b.share, 12, "desc")]) +
      L(fboard("n-held", "Largest holdings of all funds", "", b.held, 11, "desc")) + M.lazyHtml("n-all", "Every stock a fund holds", "the whole table, all columns") + '<div id="im-slot-n-all"></div>';
    h += '<h2>Funds <span class="sub">where investors put money and took it out</span></h2>' + M.pairsHtml(L, [ffunds("n-fi", "Largest inflows", "new money, dollars", H.funds_in, 2, "desc"), ffunds("n-fo", "Largest outflows", "", H.funds_out, 2, "asc"),
      ffunds("n-fip", "Largest inflows against assets", "funds of $50 million and more", H.funds_in_pct, 3, "desc"), ffunds("n-fop", "Largest outflows against assets", "", H.funds_out_pct, 3, "asc")]) +
      M.pairsHtml(L, [fgroup("n-ri", "Fund trusts: largest inflows", "as registered with the SEC", (H.registrants || {}).in, 1, "desc", "trusts"), fgroup("n-ro", "Fund trusts: largest outflows", "", (H.registrants || {}).out, 1, "asc", "trusts")]) +
      M.lazyHtml("n-allf", "Every fund", "the whole table: every registered fund, its assets by class and its dollars in and out") + '<div id="im-slot-n-allf"></div>';
    h += '<h2>New listings and delistings <span class="sub">not counted as buying or selling</span></h2>' + M.pairsHtml(L, [list("n-nl", "New in funds", "no fund held it the quarter before", LIFE, lifeRows(b.listed), 4, "desc", "names"),
      list("n-gn", "Gone from funds", "no fund holds it now", LIFE, lifeRows(b.gone), 5, "desc", "names")]);
    if ((b.reshaped || []).length) h += '<h2>Share count changed for every holder <span class="sub">a merger paid in shares, or a share count shrunk for all · not counted as buying or selling</span></h2>' +
      M.pairsHtml(L, [list("n-rs", "Every holder’s shares moved together", "shares now for each share before, the median fund", RESHAPED,
        b.reshaped.map(function (s) { return [s.t, s.n, isNum(s.every) ? String(s.every) + " for 1" : "", s.funds, s.val, s.val_b, s.net, s.sec]; }), 4, "desc", "names")]);
    var q = H.quality || {};
    h += '<h2>How to read this</h2><div class="im-card im-text">' + (H.notes || []).map(function (n) { return "<p>" + esc(n) + "</p>"; }).join("") + "<p>" +
      esc("Archives " + [p.newest, p.before].join(" and ") + ". " + count(q.splits_read) + " share splits were read from the holders; " + count((q.joined_by_name || []).length) +
        " companies whose identifier changed were joined by name; the SEC's census knows " + count(q.funds_in_the_census) + " of the funds. " + stamp(H)) + "</p></div>";
    return h;
  }
  var NHOLDER_ORDER = [0, 3, 6, 4, 7, 2, 5, 1, 8, 9, 10];
  var NHOLDER = [{ label: "Fund" }, { label: "Family" }, { label: "Shares", kind: "sh" }, { label: "Worth", kind: "usd" }, { label: "Of the fund", kind: "pct" }, { label: "Change, shares", kind: "shs" }, { label: "Change, dollars", kind: "usds" },
    { label: "What it did", kind: "status" }, { label: "Report", kind: "date" }, { label: "ETF", kind: "bool" }, { label: "Kind" }];
  function fundsPart(id, docs, L) {
    var T = docs["data/fund-owners/t/" + id + ".json"];
    if (!T) return "";
    var s = T.summary || {}, months = reportMonths(T.period || {});
    var h = '<h3 class="im-part">Registered funds · mutual funds and ETFs <span class="sub">N-PORT reports for ' + esc(months.length ? month(months[0]) + " to " + month(months[months.length - 1]) : "–") + "</span></h3>";
    h += '<div class="im-tiles">' + tile("Funds holding it", count(s.funds), M.countSigned((s.funds || 0) - (s.funds_b || 0)) + " against the quarter before") + tile("They hold", money(s.val), M.shares(s.sh) + " shares") +
      tile("Of its shares", isNum(s.out) ? pct(s.out, 2) : "–", "held by registered funds") + tile("Bought", money(s.buy), "funds that report in both quarters", "in") + tile("Sold", money(s.sell), "", "out") +
      tile("Net bought", moneySigned(s.net), count(s.new) + " new · " + count(s.closed) + " closed", sign(s.net)) + "</div>";
    if (s.life) h += '<p class="im-note">' + esc(LIFE_NOTE[s.life] || s.life) + (isNum(s.every) ? " Shares now for each share before, the median fund: " + esc(String(s.every)) + "." : "") + "</p>";
    if (s.split) h += '<p class="im-note">A share split of ' + esc(String(s.split)) + " for 1 between the two reports was read from the holders; a fund's earlier shares are restated where its two reports stand either side of it.</p>";
    var held = function (lid, title, sub, rows, j, dir) { var A = arrange(NHOLDER, rows, j, NHOLDER_ORDER); return list(lid, title, sub, A.cols, A.rows, A.j, dir, "funds"); };
    h += L(held("nt-h-" + id, "Largest fund holders", "the " + count((T.holders || []).length) + " largest of " + count(s.funds), T.holders || [], 3, "desc")) +
      M.pairsHtml(L, [held("nt-b-" + id, "Funds that bought most", "", T.buyers || [], 6, "desc"), held("nt-s-" + id, "Funds that sold most", "", T.sellers || [], 6, "asc")]);
    return h;
  }

  /* ================================================================ dark pools: FINRA ================================================================ */
  var DSTOCK = [{ label: "Ticker", open: "t" }, { label: "Name" }, { label: "Dark pools", kind: "usd", tip: "Dollars traded in alternative trading systems that week. Traded, not bought or sold: the file carries no side" },
    { label: "Of its volume", kind: "pct", tip: "Dark-pool dollars over all the dollars the stock traded that week" }, { label: "All off-exchange", kind: "pct", tip: "Dark pools and wholesalers together, of all its volume" },
    { label: "Against its 4 weeks", kind: "pctn", tip: "Dark-pool dollars against the average of the four weeks before" }, { label: "Share change", kind: "pp", tip: "Dark pools' share of its volume against the four weeks before, in points" },
    { label: "Other off-exchange", kind: "usd", tip: "Wholesalers and internalisers" }, { label: "Average trade, shares", kind: "int" }, { label: "Trades", kind: "int" }, { label: "Week", kind: "date" }, { label: "Tier" }, { label: "Weeks on file", kind: "int" }];
  function dstockRow(s) { return [s.t, s.n, s.ats, s.ats_pct, s.off_pct, s.ats_chg, s.ats_pct_chg, s.otc, s.trade, s.ats_tr, s.wk, s.tier === "T1" ? "Largest stocks" : "Other listed", s.weeks]; }
  function dboard(id, title, sub, rows, j, dir) { var L = M.lead(DSTOCK, (rows || []).map(dstockRow), j, 2); return list(id, title, sub, L.cols, L.rows, L.j, dir, "names"); }
  var DVENUE = [{ label: "Name" }, { label: "Dollars traded", kind: "usd" }, { label: "Share", kind: "pct" }, { label: "Against its 4 weeks", kind: "pctn" }, { label: "Shares", kind: "sh" }, { label: "Trades", kind: "int" }, { label: "Average trade, shares", kind: "int" }];
  function dvenues(id, title, sub, v) { return list(id, title, sub, DVENUE, ((v || {}).rows || []).map(function (x) { return [x.name, x.usd, x.share, x.chg, x.sh, x.trades, x.trade]; }), 1, "desc", "names", 10); }
  function allDark(doc) { return whole(list("d-all", "Every listed stock", "", DSTOCK, rowsOf(doc).map(dstockRow), 2, "desc", "names")); }
  function darkHtml(D, L) {
    L = L || M.gridHtml;
    if (D === undefined) return '<p class="im-none">Reading FINRA’s weeks…</p>';
    if (!D) return '<p class="im-none">The dark-pool document is not on file yet.</p>';
    var a = D.as_of || {}, tot = D.totals || [], last = tot[tot.length - 1] || [], b = D.boards || {}, tiers = D.tiers || {}, h = "";
    h += '<p class="im-asof">Largest stocks: week of ' + esc(day(a.T1)) + " · other listed stocks: week of " + esc(day(a.T2)) + " · published two to four weeks late · FINRA OTC transparency</p>";
    h += '<div class="im-tiles">' + tile("Dark pools, a week", money(last[1]), "all listed stocks, week of " + day(last[0])) + tile("Other off-exchange", money(last[2]), "wholesalers and internalisers") +
      tile("Dark pools' share", isNum(last[6]) ? pct(last[6], 1) : "–", "of all dollars traded") + tile("All off-exchange", isNum(last[7]) ? pct(last[7], 1) : "–", "of all dollars traded") +
      tile("Largest stocks", money((tiers.T1 || {}).ats), count((tiers.T1 || {}).stocks) + " stocks, week of " + day((tiers.T1 || {}).week)) + tile("Other listed stocks", money((tiers.T2 || {}).ats), count((tiers.T2 || {}).stocks) + " stocks") + "</div>";
    h += '<h2>Dark pools, week by week <span class="sub">dollars traded in alternative trading systems, all listed stocks</span></h2><div class="im-pic">' +
      magnitude(tot.map(function (x) { return { x: day(x[0]), v: x[1], tip: "Week of " + day(x[0]) + ": dark pools " + money(x[1]) + (isNum(x[6]) ? ", " + pct(x[6], 1) + " of volume" : "") + "; other off-exchange " + money(x[2]) }; }), { label: "Dark-pool dollars by week" }) + "</div>" +
      L(list("d-weeks", "Every week on file", "", [{ label: "Week", kind: "date" }, { label: "Dark pools", kind: "usd" }, { label: "Other off-exchange", kind: "usd" }, { label: "Dark pools' share", kind: "pct" }, { label: "All off-exchange", kind: "pct" },
        { label: "All dollars traded", kind: "usd" }], tot.map(function (x) { return [x[0], x[1], x[2], x[6], x[7], x[5]]; }), 0, "desc", "weeks", 6));
    h += '<h2>Stocks <span class="sub">the newest reported week against each stock’s own four weeks before</span></h2>' + M.pairsHtml(L, [dboard("d-big", "Most dollars in dark pools", "", b.largest, 2, "desc"),
      dboard("d-share", "Largest share of volume in dark pools", "stocks with $25 million and more there", b.share, 3, "desc"), dboard("d-rise", "Dark-pool dollars rose most", "against its four weeks", b.rise, 5, "desc"),
      dboard("d-fall", "Dark-pool dollars fell most", "", b.fall, 5, "asc"), dboard("d-sr", "Share of volume rose most", "points", b.share_rise, 6, "desc"), dboard("d-sf", "Share of volume fell most", "", b.share_fall, 6, "asc"),
      dboard("d-off", "Most of the volume off exchange", "dark pools and wholesalers", b.off_share, 4, "desc"), dboard("d-blk", "Largest average trade", "shares a trade, in dark pools", b.blocks, 8, "desc")]) +
      M.lazyHtml("d-all", "Every listed stock", "the whole table, all columns") + '<div id="im-slot-d-all"></div>';
    h += '<h2>Venues and firms</h2>' + M.pairsHtml(L, [dvenues("d-ven", "Dark pools", "week of " + day((D.venues || {}).week), D.venues), dvenues("d-firm", "Wholesalers and internalisers", "week of " + day((D.firms || {}).week), D.firms)]);
    h += '<h2>How to read this</h2><div class="im-card im-text"><p>' + esc(D.note || "") + "</p><p>" + esc("FINRA last updated its file " + day(D.finra_updated) + ". " + stamp(D)) + "</p></div>";
    return h;
  }
  function darkPart(id, docs, L) {
    var T = docs["data/dark-pool-weekly/t/" + id + ".json"];
    if (!T) return "";
    var ser = T.series || [], h = '<h3 class="im-part">Dark pools and off-exchange trading <span class="sub">FINRA, week of ' + esc(day(T.wk)) + " · dollars traded, no side</span></h3>";
    h += '<div class="im-tiles">' + tile("Dark pools", money(T.ats), M.shares(T.ats_sh) + " shares, " + count(T.ats_tr) + " trades") + tile("Of its volume", isNum(T.ats_pct) ? pct(T.ats_pct, 2) : "–", "dark-pool dollars over all it traded") +
      tile("All off-exchange", isNum(T.off_pct) ? pct(T.off_pct, 1) : "–", "with wholesalers " + money(T.otc)) + tile("Against its 4 weeks", isNum(T.ats_chg) ? pctSigned(T.ats_chg, 1) : "–", "average " + money(T.ats_4w)) +
      tile("Average trade", count(T.trade), "shares, in dark pools") + tile("Weeks on file", count(T.weeks), "") + "</div>";
    if (ser.length > 1) h += '<div class="im-pic"><h3>Dark-pool dollars, last ' + ser.length + " reported weeks</h3>" +
      magnitude(ser.map(function (x) { return { x: day(x[0]), v: x[2], tip: "Week of " + day(x[0]) + ": " + money(x[2]) + (isNum(x[8]) ? ", " + pct(x[8], 2) + " of its volume" : "") }; }), { label: "Dark-pool dollars by week" }) + "</div>";
    h += M.pairsHtml(L, [list("dt-w-" + id, "Week by week", "", [{ label: "Week", kind: "date" }, { label: "Dark pools", kind: "usd" }, { label: "Of its volume", kind: "pct" }, { label: "All off-exchange", kind: "pct" }, { label: "Other off-exchange", kind: "usd" },
      { label: "Dark-pool shares", kind: "sh" }, { label: "Trades", kind: "int" }, { label: "All it traded", kind: "usd" }], ser.map(function (x) { return [x[0], x[2], x[8], x[9], x[5], x[1], x[3], x[7]]; }), 0, "desc", "weeks"),
    list("dt-v-" + id, "Where it trades in the dark", "its newest " + count(T.venue_weeks) + " reported weeks", [{ label: "Venue" }, { label: "Dollars", kind: "usd" }, { label: "Share", kind: "pct" }, { label: "Shares", kind: "sh" }],
      (T.venues || []).map(function (v) { return [v[0], v[1], v[3], v[2]]; }), 1, "desc", "venues")]);
    return h;
  }

  /* ========================================================= stakes and insiders: 13D, 13G, Form 4 ========================================================= */
  var STAKE = [{ label: "Filed", kind: "date" }, { label: "Ticker", open: "t" }, { label: "Company" }, { label: "Filer" }, { label: "What happened", kind: "status" }, { label: "Stake", kind: "pct" }, { label: "Before", kind: "pct" },
    { label: "Change", kind: "pp" }, { label: "Worth", kind: "usd", tip: "Its shares at the stock's latest price" }, { label: "Change, dollars", kind: "usds" }, { label: "Shares", kind: "sh" }, { label: "Form" }, { label: "Filer is" }, { label: "Its stated purpose" }];
  function stakeRow(r) { return [r.filed, r.t, r.company, r.filer, r.what, r.pct, r.pct_prev, r.chg_pt, r.usd, r.chg_usd, r.shares, r.form, r.filer_type, r.purpose]; }
  var STAKE_ORDER = [1, 2, 5, 7, 8, 3, 4, 0, 6, 9, 10, 11, 12, 13];
  function stakes(id, title, sub, rows, j, dir) { var A = arrange(STAKE, (rows || []).map(stakeRow), j, STAKE_ORDER); return list(id, title, sub, A.cols, A.rows, A.j, dir, "filings"); }
  var INSIDER = [{ label: "Filed", kind: "date" }, { label: "Ticker", open: "t" }, { label: "Company" }, { label: "Insider" }, { label: "Role" }, { label: "Dollars", kind: "usd" }, { label: "Shares", kind: "sh" }, { label: "Price", kind: "px" }, { label: "Bought or sold", kind: "status" }, { label: "Traded", kind: "date" }, { label: "Sector" }];
  function insiderRow(r) { return [r.filed, r.t, r.company, r.insider, r.role, r.usd, r.shares, r.price, r.side === "buy" ? "bought" : "sold", r.txn_date, r.sector]; }
  var INSIDER_ORDER = [1, 2, 5, 3, 4, 0, 6, 7, 8, 9, 10];
  function insiders(id, title, sub, rows, j, dir) { var A = arrange(INSIDER, (rows || []).map(insiderRow), j, INSIDER_ORDER); return list(id, title, sub, A.cols, A.rows, A.j, dir, "trades"); }
  var OSTOCK = [{ label: "Ticker", open: "t" }, { label: "Company" }, { label: "Insiders: net", kind: "usds" }, { label: "Bought", kind: "usd" }, { label: "Sold", kind: "usd" }, { label: "Buyers", kind: "int" }, { label: "Sellers", kind: "int" },
    { label: "Stake filings", kind: "int" }, { label: "13D", kind: "int", tip: "Filings by holders who may seek to influence the company" }, { label: "New stakes", kind: "int" }, { label: "Raised", kind: "int" }, { label: "Cut", kind: "int" },
    { label: "Holders above 5%", kind: "int" }, { label: "They hold", kind: "pct" }, { label: "Newest", kind: "date" }, { label: "Sector" }];
  function ostockRow(s) { return [s.t, s.company, s.net, s.bought, s.sold, s.buyers, s.sellers, s.stake_filings, s.activist, s.new_stakes, s.raised, s.cut, s.holders, s.held_pct, s.newest, s.sector]; }
  function ostocks(id, title, sub, rows, j, dir) { var L = M.lead(OSTOCK, (rows || []).map(ostockRow), j, 2); return list(id, title, sub, L.cols, L.rows, L.j, dir, "names"); }
  function objs(cols, rows) { return (rows || []).map(function (r) { var o = {}; cols.forEach(function (c, i) { o[c] = r[i]; }); return o; }); }
  function allFeed(doc) { return whole([stakes("o-all", "Every stake filing", "Schedules 13D and 13G since " + day(doc.since), objs(doc.stake_columns, doc.stakes), 0, "desc"), insiders("o-alli", "Every insider trade", "open-market buys and sales", objs(doc.insider_columns, doc.insiders), 0, "desc")]); }
  function allOwnStocks(doc) { return whole(ostocks("o-alls", "Every stock in the feed", "", rowsOf(doc), 14, "desc")); }
  function stakesHtml(O, L) {
    L = L || M.gridHtml;
    if (O === undefined) return '<p class="im-none">Reading the filings…</p>';
    if (!O) return '<p class="im-none">The stakes and insiders document is not on file yet.</p>';
    var c = O.counts || {}, w = c.by_what || {}, b = O.boards || {}, a = O.as_of || {}, h = "";
    h += '<p class="im-asof">Stake filings through ' + esc(day(a.stakes)) + " · insiders’ trades through " + esc(day(a.insiders)) + " · the last " + count((O.window || {}).days) + " days · SEC Schedules 13D and 13G, Form 4</p>";
    h += '<div class="im-tiles">' + tile("New activist stakes", count(w["new activist stake"] || 0), "Schedule 13D, first filings") + tile("New passive stakes", count(w["new passive stake"] || 0), "Schedule 13G, first filings") +
      tile("Raised · cut", count(w.raised || 0) + " · " + count(w.cut || 0), "amendments against the filing before") + tile("Fell below 5%", count(w["below 5%"] || 0), "holders who left the list") +
      tile("Insiders bought", money(c.insider_bought), count(c.insider_buys) + " purchases", "in") + tile("Insiders sold", money(c.insider_sold), count(c.insider_sells) + " sales", "out") + "</div>";
    var days = O.days || [];
    if (days.length > 1) h += '<h2>Day by day <span class="sub">insiders’ purchases and sales, in dollars</span></h2>' + M.key() + '<div class="im-pic">' +
      M.columns(days.map(function (d) { return { x: day(d.day), v: (d.bought || 0) - (d.sold || 0), tip: day(d.day) + ": insiders bought " + money(d.bought) + ", sold " + money(d.sold) + "; " + count(d.d13 + d.d13a) + " 13D and " + count(d.g13 + d.g13a) + " 13G filings" }; }), "im-h-od", { label: "Insiders' net dollars by day" }) +
      "<h3>Stake filings a day</h3>" + magnitude(days.map(function (d) { var n = d.d13 + d.d13a + d.g13 + d.g13a; return { x: day(d.day), v: n, tip: day(d.day) + ": " + count(d.d13) + " new 13D, " + count(d.d13a) + " 13D amendments, " + count(d.g13) + " new 13G, " + count(d.g13a) + " 13G amendments" }; }), { label: "Stake filings by day", fmt: count, h: 110 }) + "</div>";
    h += '<h2>Stakes <span class="sub">who took, raised and cut holdings above five percent</span></h2>' + L(stakes("o-na", "New activist stakes", "Schedule 13D: a holder who may seek to influence the company", b.new_activist, 0, "desc")) +
      M.pairsHtml(L, [stakes("o-up", "Raised most", "points of the company", b.raised, 7, "desc"), stakes("o-dn", "Cut most", "", b.cut, 7, "asc"), stakes("o-big", "Largest new stakes", "dollars", b.largest_stakes, 8, "desc"),
        stakes("o-out", "Fell below five percent", "", b.below_5, 0, "desc")]) + L(stakes("o-np", "New passive stakes", "Schedule 13G", b.new_passive, 8, "desc"));
    h += '<h2>Insiders <span class="sub">officers, directors and ten-percent owners · open-market trades</span></h2>' + M.pairsHtml(L, [insiders("o-ib", "Largest purchases", "", b.insider_buys, 5, "desc"), insiders("o-is", "Largest sales", "", b.insider_sells, 5, "desc"),
      ostocks("o-cl", "Clusters", "three insiders or more buying the same stock", b.clusters, 5, "desc"), ostocks("o-both", "Insiders buying where a stake was taken or raised", "", b.both, 3, "desc")]);
    var sec = (b.sectors || []).filter(function (s) { return s.name !== "Not stated"; });
    if (sec.length) h += '<h2>Sectors <span class="sub">insiders’ purchases and sales</span></h2><div class="im-pic">' + M.pairBars(sec.map(function (s) { return { label: s.name, in: s.bought, out: s.sold, note: "net " + moneySigned(s.net) + ", " + count(s.buys) + " purchases, " + count(s.sells) + " sales" }; }), "im-h-os") + "</div>";
    h += M.lazyHtml("o-all", "Every filing and trade in the feed", "the whole feed: every stake filing and insider trade, all columns") + '<div id="im-slot-o-all"></div>' +
      M.lazyHtml("o-alls", "Every stock in the feed", "the whole table") + '<div id="im-slot-o-alls"></div>';
    h += '<h2>How to read this</h2><div class="im-card im-text">' + (O.notes || []).map(function (n) { return "<p>" + esc(n) + "</p>"; }).join("") + "<p>" + esc(count(c.named) + " of " + count(c.stake_filings) + " stake filings are on a company with a US ticker. " + stamp(O)) + "</p></div>";
    return h;
  }
  function stakesPart(id, docs, L) {
    var T = docs["data/ownership-feed/t/" + id + ".json"];
    if (!T) return "";
    var s = T.summary || {}, h = '<h3 class="im-part">Stakes and insiders <span class="sub">Schedules 13D and 13G · Form 4</span></h3>';
    h += '<div class="im-tiles">' + tile("Holders above 5%", count((T.holders || []).length), isNum(s.held_pct) ? "the newest filings add to " + pct(s.held_pct, 1) : "by their newest filings") +
      tile("Stake filings", count((T.stakes || []).length), count(s.new_stakes) + " new · " + count(s.raised) + " raised · " + count(s.cut) + " cut, last 45 days") +
      tile("Insiders bought", money(s.bought), count(s.buyers) + " insiders", "in") + tile("Insiders sold", money(s.sold), count(s.sellers) + " insiders", "out") + tile("Insiders, net", moneySigned(s.net), "", sign(s.net)) + "</div>";
    h += L(list("ot-h-" + id, "Holders above five percent", "each filer's newest filing", [{ label: "Holder" }, { label: "Stake", kind: "pct" }, { label: "Worth", kind: "usd" }, { label: "Shares", kind: "sh" }, { label: "Form" }, { label: "Filed", kind: "date" },
      { label: "What happened", kind: "status" }, { label: "Holder is" }], (T.holders || []).map(function (x) { return [x[0], x[2], x[4], x[3], x[1], x[5], x[6], x[7]]; }), 1, "desc", "holders")) +
      M.pairsHtml(L, [stakes("ot-s-" + id, "Stake filings", "", objs(T.stake_columns, T.stakes), 0, "desc"), insiders("ot-i-" + id, "Insiders’ trades", "", objs(T.insider_columns, T.insiders), 0, "desc")]);
    return h;
  }

  M.addTab({ id: "funds", label: "Mutual funds & ETFs · N-PORT", docs: ["data/fund-owners.json"], html: function (docs, L) { return fundsHtml(docs["data/fund-owners.json"], L); } });
  M.addTab({ id: "dark", label: "Dark pools · FINRA", docs: ["data/dark-pool-weekly.json"], html: function (docs, L) { return darkHtml(docs["data/dark-pool-weekly.json"], L); } });
  M.addTab({ id: "stakes", label: "Stakes & insiders · 13D / 13G / Form 4", docs: ["data/ownership-feed.json"], html: function (docs, L) { return stakesHtml(docs["data/ownership-feed.json"], L); } });
  M.addLazy("n-all", "data/fund-owners/stocks.json", allFundStocks);
  M.addLazy("n-allf", "data/fund-owners/funds.json", allFundFunds);
  M.addLazy("d-all", "data/dark-pool-weekly/stocks.json", allDark);
  M.addLazy("o-all", "data/ownership-feed/feed.json", allFeed);
  M.addLazy("o-alls", "data/ownership-feed/stocks.json", allOwnStocks);
  M.addPart({ path: function (id) { return "data/fund-owners/t/" + id + ".json"; }, html: fundsPart });
  M.addPart({ path: function (id) { return "data/dark-pool-weekly/t/" + id + ".json"; }, html: darkPart });
  M.addPart({ path: function (id) { return "data/ownership-feed/t/" + id + ".json"; }, html: stakesPart });

  return { fundsHtml: fundsHtml, darkHtml: darkHtml, stakesHtml: stakesHtml, fundsPart: fundsPart, darkPart: darkPart, stakesPart: stakesPart, magnitude: magnitude, allFundStocks: allFundStocks, allFundFunds: allFundFunds,
    allDark: allDark, allFeed: allFeed, allOwnStocks: allOwnStocks, NEUTRAL: NEUTRAL };
});
