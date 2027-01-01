/* Smart money footprints: reads data/smart-money-footprints.json (market panel, boards, sectors), its stocks table
   and history, one stock's or ETF's file data/smart-money-footprints/t/<T>.json, and (1.1.0) every asset market,
   ETF flows and leverage (data/smart-money-footprints/assets.json) and every ETF (.../etfs.json). Written by justhodl-smart-money-footprints
   (daily). Read only; nothing here computes a score: every number is the engine's. */
(function (win) {
  "use strict";
  var doc = win.document;
  var BASE = (win.JH_DATA_BASE || "") + "/";
  var MAIN = "data/smart-money-footprints.json", STOCKS = "data/smart-money-footprints/stocks.json", HIST = "data/smart-money-footprints/history.json",
      ASSETS = "data/smart-money-footprints/assets.json", ETFS = "data/smart-money-footprints/etfs.json";
  var FLOW_BOARDS = [
    ["in_5d", "Most money in, 5 days"], ["out_5d", "Most money out, 5 days"], ["in_20d", "Most money in, 20 days"], ["out_20d", "Most money out, 20 days"],
    ["in_20d_pct", "Biggest inflow for its size, 20 days"], ["out_20d_pct", "Biggest outflow for its size, 20 days"], ["lev_in_20d", "Leveraged bets: money in"], ["lev_out_20d", "Leveraged bets: money out"]
  ];
  var MKT_LEGS = [["positioning", "Futures"], ["flows", "ETF flows"], ["tape", "Tape"], ["inst13f", "13F"], ["exchange", "Exchanges"]];
  var BOARDS = [
    ["buying", "Buying", "Companies worth $1B or more with at least 4 footprints and a combined score of +15 or more."],
    ["selling", "Selling", "Companies worth $1B or more with at least 4 footprints and a combined score of -15 or less."],
    ["confluence_buying", "All agree: buying", "Three or more footprints buying and none selling."],
    ["confluence_selling", "All agree: selling", "Three or more footprints selling and none buying."],
    ["turned_buying", "Turned to buying", "Crossed +15 since the previous run."],
    ["turned_selling", "Turned to selling", "Crossed -15 since the previous run."],
    ["small_buying", "Smaller stocks buying", "Under $1B, at least 4 footprints, +15 or more."],
    ["insider_buying", "Insider buying", "Two or more insiders bought in the open market in the last 45 days."],
    ["tape_accumulation", "Tape accumulation", "Strongest buying pressure in the daily tape (money flow, up/down volume, OBV, accumulation days)."],
    ["tape_distribution", "Tape distribution", "Strongest selling pressure in the daily tape."]
  ];
  var st = { docs: {}, wait: {}, board: "buying", page: 200, filter: "", sort: null, cls: "all", mkt: null, flow: "in_20d", epage: 200, efilter: "", esort: null };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(v) { var x = typeof v === "number" ? v : parseFloat(v); return isFinite(x) ? x : null; }
  function get(path) {
    if (!st.wait[path]) st.wait[path] = win.fetch(BASE + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
    return st.wait[path];
  }
  function usd(v) {
    var x = num(v); if (x === null) return "—";
    var a = Math.abs(x), s = x < 0 ? "-$" : "$";
    if (a >= 1e12) return s + (a / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return s + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B";
    if (a >= 1e6) return s + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M";
    if (a >= 1e3) return s + (a / 1e3).toFixed(0) + "K";
    return s + a.toFixed(0);
  }
  function signedUsd(v) { var x = num(v); return x === null ? "—" : (x > 0 ? "+" : "") + usd(x); }
  function pct(v, d) { var x = num(v); return x === null ? "—" : x.toFixed(d == null ? 1 : d) + "%"; }
  function sgn(v, d) { var x = num(v); return x === null ? "—" : (x > 0 ? "+" : "") + x.toFixed(d == null ? 0 : d); }
  function tone(v) { var x = num(v); return x === null ? "" : x >= 15 ? "up" : x <= -15 ? "dn" : ""; }
  function vclass(v) { return /BUY/.test(v || "") ? "up" : /SELL/.test(v || "") ? "dn" : ""; }
  function tlink(t) { return '<button type="button" class="fp-link" data-fp-t="' + esc(t) + '">' + esc(t) + "</button>"; }
  function bar(s) {
    var x = num(s); if (x === null) return '<span class="fp-none">—</span>';
    var w = Math.min(50, Math.abs(x) * 50), left = x >= 0 ? 50 : 50 - w;
    return '<span class="fp-bar" title="' + x.toFixed(2) + '"><i style="left:' + left + "%;width:" + w + '%" class="' + (x >= 0 ? "up" : "dn") + '"></i></span>';
  }
  function tile(lbl, big, sub, cls) {
    return '<div class="fp-tile"><div class="fp-lbl">' + esc(lbl) + '</div><div class="fp-big ' + (cls || "") + '">' + big + '</div><div class="fp-sub">' + (sub || "") + "</div></div>";
  }
  function qs() {
    var q = {};
    String(win.location.search || "").replace(/^\?/, "").split("&").forEach(function (kv) { var i = kv.indexOf("="); if (i > 0) q[kv.slice(0, i)] = decodeURIComponent(kv.slice(i + 1)); });
    return q;
  }
  function chartSymbol() {
    var s = null;
    try { if (win.top && win.top !== win && typeof win.top.jhActive === "string") s = win.top.jhActive.trim().toUpperCase(); } catch (e) { s = null; }
    return s && /^[A-Z][A-Z0-9]{0,5}(?:[.\-][A-Z0-9]{1,3})?$/.test(s) ? s : null;
  }

  /* ---------- the market panel ---------- */
  function market(d) {
    var m = d.market || {}, f = m.footprints || {}, tp = m.tape || {}, i13 = m.institutions_13f || {}, fn = m.funds_nport || {}, ef = m.etf_flows || {},
        ins = m.insiders || {}, dp = m.dark_pool || {}, ftd = m.fails_to_deliver || {}, bv = f.by_verdict || {};
    var h = '<div class="fp-tiles">';
    h += tile("Footprints buying · $1B+", pct(f.buying_share_pct, 0), (bv["STRONG BUYING"] || 0) + " strong, " + (bv.BUYING || 0) + " buying of " + (f.over_1b || 0) + " companies", "up");
    h += tile("Footprints selling · $1B+", pct(f.selling_share_pct, 0), (bv["STRONG SELLING"] || 0) + " strong, " + (bv.SELLING || 0) + " selling; mean score " + sgn(f.mean_score, 1), "dn");
    h += tile("Tape accumulation", pct(tp.accumulation_share_pct, 0), "of " + (tp.stocks || "—") + " stocks; " + pct(tp.distribution_share_pct, 0) + " under distribution", num(tp.accumulation_share_pct) > num(tp.distribution_share_pct) ? "up" : "dn");
    h += tile("13F managers, net", signedUsd(i13.net_usd), (i13.managers || "—") + " managers, quarter to " + esc(i13.period || "—") + ": bought " + usd(i13.bought_usd) + ", sold " + usd(i13.sold_usd), num(i13.net_usd) >= 0 ? "up" : "dn");
    h += tile("Mutual funds (N-PORT), net", signedUsd(fn.net), (fn.funds || "—") + " funds, reports to " + esc(fn.period && typeof fn.period === "object" ? (fn.period.newest_report || "") : (fn.period || "")) + "; money into the funds " + signedUsd(fn.flow), num(fn.net) >= 0 ? "up" : "dn");
    h += tile("ETF creations, 5 days", signedUsd(ef.w5), "20 days " + signedUsd(ef.w20) + "; " + (ef.in5 || 0) + " funds in, " + (ef.out5 || 0) + " out", num(ef.w5) >= 0 ? "up" : "dn");
    h += tile("Insider buys, " + (ins.window_days || 45) + " days", pct(ins.buy_share_pct, 0), (ins.buys || 0) + " buys (" + usd(ins.bought) + ") vs " + (ins.sells || 0) + " sells (" + usd(ins.sold) + ")");
    h += tile("Dark pool share", pct(dp.ats_pct_of_volume), "week " + esc(dp.week || "—") + "; off exchange " + pct(dp.off_exchange_pct_of_volume) + " · shown, not scored");
    h += tile("Fails to deliver", usd(ftd.usd), (ftd.securities || "—") + " securities; " + sgn(ftd.usd_change_pct, 1) + "% on the period · shown, not scored");
    h += "</div>";
    var cot = m.cot || [];
    if (cot.length) {
      h += '<div class="fp-card"><h3>Index futures positioning (CFTC, weekly) <span class="fp-sub">net contracts, the change on the week, and where the net stands in 3 years</span></h3><div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Market</th><th class="l">Report</th><th class="r">Asset managers</th><th class="r">Hedge funds</th><th class="r">Dealers</th></tr></thead><tbody>';
      cot.forEach(function (c) {
        function cell(g) { return g ? '<span class="' + (num(g.d1) > 0 ? "up" : num(g.d1) < 0 ? "dn" : "") + '">' + sgn(g.net) + "</span> <span class=\"fp-sub\">(" + sgn(g.d1) + ", 3-year percentile " + (g.p && num(g.p["3y"]) !== null ? Math.round(num(g.p["3y"])) : "—") + ")</span>" : "—"; }
        h += '<tr><td class="l">' + esc(c.t) + ' <span class="fp-sub">' + esc(c.name || "") + '</span></td><td class="l">' + esc(c.date || "") + '</td><td class="r">' + cell(c.am) + '</td><td class="r">' + cell(c.lf) + '</td><td class="r">' + cell(c.dl) + "</td></tr>";
      });
      h += "</tbody></table></div></div>";
    }
    return h;
  }

  function history(hd) {
    var rows = ((hd || {}).rows || []).filter(function (r) { return r.date; });
    if (rows.length < 2) return '<p class="fp-note">The daily history starts with the first run and grows one row a day; the lines draw from the second day.</p>';
    var W = 860, H = 170, P = 28;
    function line(key, cls) {
      var pts = [];
      rows.forEach(function (r, i) { var v = num(r[key]); if (v !== null) pts.push((P + i * (W - 2 * P) / (rows.length - 1)).toFixed(1) + "," + (H - P - v / 100 * (H - 2 * P)).toFixed(1)); });
      return pts.length > 1 ? '<polyline class="' + cls + '" fill="none" points="' + pts.join(" ") + '"/>' : "";
    }
    return '<div class="fp-card"><h3>Every day: share of companies the footprints buy and sell, and of stocks under tape accumulation and distribution</h3>' +
      '<svg class="fp-svg" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Footprint shares by day">' +
      [0, 25, 50].map(function (g) { var y = H - P - g / 100 * (H - 2 * P); return '<line x1="' + P + '" x2="' + (W - P) + '" y1="' + y + '" y2="' + y + '" class="grid"/><text x="2" y="' + (y + 4) + '" class="ax">' + g + "%</text>"; }).join("") +
      line("buying_pct", "l-up") + line("selling_pct", "l-dn") + line("tape_acc_pct", "l-up2") + line("tape_dist_pct", "l-dn2") +
      '<text x="' + P + '" y="' + (H - 6) + '" class="ax">' + esc(rows[0].date) + '</text><text x="' + (W - P) + '" y="' + (H - 6) + '" class="ax" text-anchor="end">' + esc(rows[rows.length - 1].date) + "</text></svg>" +
      '<p class="fp-key"><span class="k up"></span>footprints buying <span class="k dn"></span>footprints selling <span class="k up2"></span>tape accumulation <span class="k dn2"></span>tape distribution</p></div>';
  }

  /* ---------- boards ---------- */
  function boards(d) {
    var b = d.boards || {}, meta = BOARDS.filter(function (x) { return x[0] === st.board; })[0] || BOARDS[0], rows = b[meta[0]] || [];
    var h = '<div class="fp-tabs" role="tablist">' + BOARDS.map(function (x) {
      return '<button type="button" role="tab" class="fp-tab' + (x[0] === st.board ? " on" : "") + '" data-fp-board="' + x[0] + '" aria-selected="' + (x[0] === st.board) + '">' + esc(x[1]) + ' <span class="fp-n">' + ((b[x[0]] || []).length) + "</span></button>";
    }).join("") + "</div>";
    h += '<p class="fp-key">' + esc(meta[2]) + "</p>";
    if (!rows.length) return h + '<p class="fp-none">No stock is on this board today.</p>';
    h += '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Stock</th><th class="l">Name</th><th class="l">Sector</th><th class="r">Market value</th><th class="r">Footprint</th><th class="l">Read</th><th class="r">Buying / selling of</th><th class="r">Tape</th><th class="r">Tape 21d change</th><th class="r">13F net</th><th class="r">Insiders buy / sell</th><th class="l">Chart marks</th><th class="r">Previous</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      h += "<tr><td class=\"l\">" + tlink(r.t) + '</td><td class="l">' + esc(r.n || "") + '</td><td class="l">' + esc(r.sec || "") + '</td><td class="r">' + usd(r.mcap) +
        '</td><td class="r ' + tone(r.score) + '"><b>' + sgn(r.score) + '</b></td><td class="l ' + vclass(r.verdict) + '">' + esc(r.verdict || "") + '</td><td class="r">' + (r.n_buy || 0) + " / " + (r.n_sell || 0) + " of " + (r.n_legs || 0) +
        '</td><td class="r ' + tone(r.tape) + '">' + sgn(r.tape) + '</td><td class="r">' + sgn(r.d21) + '</td><td class="r">' + signedUsd(r.inst_net) + '</td><td class="r">' + (r.ins_b == null ? "—" : r.ins_b) + " / " + (r.ins_s == null ? "—" : r.ins_s) +
        '</td><td class="l">' + esc(r.marks || "") + '</td><td class="r">' + sgn(r.prev_score) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }

  function sectors(d) {
    var s = d.sectors || [];
    if (!s.length) return "";
    var h = '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Sector</th><th class="r">Companies $1B+</th><th class="r">Buying</th><th class="r">Selling</th><th class="r">Mean score</th><th class="r">Size-weighted score</th></tr></thead><tbody>';
    s.forEach(function (g) {
      h += '<tr><td class="l">' + esc(g.sector) + '</td><td class="r">' + g.n + '</td><td class="r up">' + g.buying + '</td><td class="r dn">' + g.selling + '</td><td class="r ' + tone(g.mean) + '">' + sgn(g.mean, 1) + '</td><td class="r ' + tone(g.weighted) + '"><b>' + sgn(g.weighted, 1) + "</b></td></tr>";
    });
    return h + "</tbody></table></div>";
  }

  /* ---------- every stock ---------- */
  var ALL_COLS = [["t", "Stock", "l"], ["n", "Name", "l"], ["sec", "Sector", "l"], ["mcap", "Market value", "r", usd], ["score", "Footprint", "r", sgn], ["verdict", "Read", "l"],
    ["n_legs", "Footprints", "r"], ["s_tape", "Tape", "r", lg], ["s_inst13f", "13F", "r", lg], ["s_insiders", "Insiders", "r", lg], ["s_funds", "Funds", "r", lg], ["s_stakes", "5% holders", "r", lg],
    ["s_marks", "Marks", "r", lg], ["s_etf", "ETF", "r", lg], ["s_short", "Short", "r", lg], ["s_buyback", "Buyback", "r", lg], ["dp_pct", "Dark pool %", "r", function (v) { return pct(v); }],
    ["fee", "Borrow fee", "r", function (v) { return pct(v, 2); }], ["prev_score", "Previous", "r", sgn]];
  function lg(v) { var x = num(v); return x === null ? "" : sgn(x * 100); }
  function allStocks(sd) {
    if (!sd || !sd.columns) return '<p class="fp-none">The stocks table is not readable right now.</p>';
    var at = {}; sd.columns.forEach(function (c, i) { at[c] = i; });
    var q = st.filter.trim().toUpperCase(), rows = sd.rows;
    if (q) rows = rows.filter(function (r) { return String(r[at.t] || "").toUpperCase().indexOf(q) === 0 || String(r[at.n] || "").toUpperCase().indexOf(q) >= 0 || String(r[at.sec] || "").toUpperCase().indexOf(q) >= 0 || String(r[at.verdict] || "").toUpperCase() === q; });
    if (st.sort) {
      var k = at[st.sort[0]], dir = st.sort[1];
      rows = rows.slice().sort(function (a, b) { var x = a[k], y = b[k]; if (x == null) return 1; if (y == null) return -1; return (typeof x === "number" ? x - y : String(x).localeCompare(String(y))) * dir; });
    }
    var h = '<div class="fp-tools"><input id="fp-filter" type="search" placeholder="Filter: ticker, name, sector or a read like SELLING" value="' + esc(st.filter) + '" aria-label="Filter the stocks"> <span class="fp-count">' + rows.length + " of " + sd.rows.length + " stocks; footprint legs shown -100..+100</span></div>";
    h += '<div class="fp-scroll tall"><table class="fp-t"><thead><tr>' + ALL_COLS.map(function (c) {
      var on = st.sort && st.sort[0] === c[0];
      return '<th class="' + c[2] + '"' + (on ? ' aria-sort="' + (st.sort[1] > 0 ? "ascending" : "descending") + '"' : "") + '><button type="button" data-fp-sort="' + c[0] + '">' + esc(c[1]) + (on ? (st.sort[1] > 0 ? " ▲" : " ▼") : "") + "</button></th>";
    }).join("") + "</tr></thead><tbody>";
    rows.slice(0, st.page).forEach(function (r) {
      h += "<tr>" + ALL_COLS.map(function (c) {
        var v = r[at[c[0]]];
        if (c[0] === "t") return '<td class="l">' + tlink(v) + "</td>";
        var cls = c[2] + (c[0] === "score" || c[0] === "prev_score" ? " " + tone(v) : c[0] === "verdict" ? " " + vclass(v) : /^s_/.test(c[0]) ? " " + tone(num(v) === null ? null : num(v) * 100) : "");
        return '<td class="' + cls + '">' + (c[3] ? c[3](v) : esc(v == null ? "" : v)) + "</td>";
      }).join("") + "</tr>";
    });
    h += "</tbody></table></div>";
    if (rows.length > st.page) h += '<button type="button" class="fp-btn" data-fp-more="1">Show 200 more</button>';
    return h;
  }

  /* ---------- every asset market ---------- */
  function legCell(m, k) {
    var g = (m.legs || {})[k];
    if (!g) return '<td class="r fp-none">—</td>';
    var v = num(g.s) * 100;
    return '<td class="r ' + tone(v) + '" title="' + esc(g.why || "") + '">' + sgn(v) + "</td>";
  }
  function assetsView(a) {
    if (!a || !a.markets) return '<p class="fp-none">The asset footprints are not readable right now.</p>';
    var cls = a.classes || [], h = '<div class="fp-tiles">';
    cls.forEach(function (c) {
      h += tile(c.label, c.mean == null ? "—" : sgn(c.mean), (c.scored || 0) + " of " + (c.markets || 0) + " markets scored; " + (c.buying || 0) + " buying, " + (c.selling || 0) + " selling" + (c.top ? "; strongest " + esc(c.top) : "") + (c.bottom && c.bottom !== c.top ? ", weakest " + esc(c.bottom) : ""), tone(c.mean));
    });
    h += "</div>";
    h += '<div class="fp-tabs" role="tablist"><button type="button" role="tab" class="fp-tab' + (st.cls === "all" ? " on" : "") + '" data-fp-cls="all">Every asset <span class="fp-n">' + a.markets.length + "</span></button>" +
      cls.map(function (c) { return '<button type="button" role="tab" class="fp-tab' + (st.cls === c.id ? " on" : "") + '" data-fp-cls="' + esc(c.id) + '">' + esc(c.label) + ' <span class="fp-n">' + (c.markets || 0) + "</span></button>"; }).join("") + "</div>";
    h += '<p class="fp-key">Each footprint reads -100 (heavy selling) to +100 (heavy buying); hover a number for what it saw. Click a market for its detail. Futures: the CFTC\'s weekly positioning of managed money (commodities) or asset managers and hedge funds (financial futures); ETF flows: money into its unleveraged ETFs; Tape: the accumulation read of those ETFs; 13F: managers\' quarter; Exchanges: coins moved onto or off exchanges (crypto).</p>';
    var rows = a.markets.filter(function (m) { return st.cls === "all" || m.cls === st.cls; });
    h += '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Market</th><th class="r">Footprint</th><th class="l">Read</th>' + MKT_LEGS.map(function (l) { return '<th class="r">' + l[1] + "</th>"; }).join("") +
      '<th class="r">ETF money, 5 days</th><th class="r">20 days</th><th class="r">Leveraged bull / bear, 20 days</th><th class="l">Its ETFs</th></tr></thead><tbody>';
    rows.forEach(function (m) {
      var f = m.flows || {}, lv = m.leveraged || {};
      h += '<tr><td class="l"><button type="button" class="fp-link" data-fp-mkt="' + esc(m.id) + '">' + esc(m.name) + "</button></td>" +
        '<td class="r ' + tone(m.score) + '"><b>' + (m.score == null ? "—" : sgn(m.score)) + '</b></td><td class="l ' + vclass(m.verdict) + '">' + esc(m.verdict || (m.n_legs === 1 && (m.legs || {}).positioning ? "futures only, not scored" : m.n_legs ? "too few footprints" : "no data")) + "</td>" +
        MKT_LEGS.map(function (l) { return legCell(m, l[0]); }).join("") +
        '<td class="r ' + (num(f.w5) > 0 ? "up" : num(f.w5) < 0 ? "dn" : "") + '">' + (m.etfs_n ? signedUsd(f.w5) : "—") + '</td><td class="r ' + (num(f.w20) > 0 ? "up" : num(f.w20) < 0 ? "dn" : "") + '">' + (m.etfs_n ? signedUsd(f.w20) : "—") +
        '</td><td class="r">' + (lv.bull_n || lv.bear_n ? signedUsd(lv.bull_w20) + " / " + signedUsd(lv.bear_w20) : "—") + '</td><td class="l">' + (m.etfs || []).slice(0, 3).map(function (e) { return tlink(e.t); }).join(" ") + "</td></tr>";
      if (st.mkt === m.id) h += '<tr><td colspan="' + (8 + MKT_LEGS.length) + '" class="wrap">' + marketDetail(m) + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function marketDetail(m) {
    var h = '<div class="fp-card">', legs = m.legs || {}, labels = ((st.assets || {}).leg_labels || {}).market || {}, w = ((st.assets || {}).weights || {}).market || {};
    h += "<h3>" + esc(m.name) + ' <span class="fp-sub">' + (m.score == null ? "not scored: fewer than 2 footprints" : sgn(m.score) + " " + esc(m.verdict || "")) + "</span></h3>";
    var keys = Object.keys(legs);
    if (keys.length) {
      h += '<table class="fp-t"><thead><tr><th class="l">Footprint</th><th class="r">Weight</th><th class="l">Read</th><th class="r">Score</th><th class="l">What it saw</th></tr></thead><tbody>';
      keys.sort(function (x, y) { return (w[y] || 0) - (w[x] || 0); }).forEach(function (k) {
        var g = legs[k];
        h += '<tr><td class="l">' + esc(labels[k] || k) + '</td><td class="r">' + Math.round((w[k] || 0) * 100) + '%</td><td class="l">' + bar(g.s) + '</td><td class="r ' + tone(num(g.s) * 100) + '">' + sgn(num(g.s) * 100) + '</td><td class="l wrap">' + esc(g.why || "") + "</td></tr>";
      });
      h += "</tbody></table>";
    }
    var c = m.cot;
    if (c && c.groups) {
      h += '<h3 class="fp-part">Futures positioning, ' + esc(c.t || "") + " " + esc(c.name || "") + ", week of " + esc(c.date || "") + "</h3>" +
        '<table class="fp-t"><thead><tr><th class="l">Who</th><th class="r">Net contracts</th><th class="r">Week</th><th class="r">4 weeks</th><th class="r">4 weeks, % of open interest</th><th class="r">3-year percentile</th><th class="r">Net, dollars</th></tr></thead><tbody>';
      Object.keys(c.groups).forEach(function (k) {
        var g = c.groups[k];
        h += '<tr><td class="l">' + esc(g.label) + '</td><td class="r">' + sgn(g.net) + '</td><td class="r">' + sgn(g.d1) + '</td><td class="r">' + sgn(g.d4) + '</td><td class="r ' + tone(num(g.d4_pct) * 5) + '">' + sgn(g.d4_pct, 1) + '</td><td class="r">' + (num(g.p3y) === null ? "—" : Math.round(num(g.p3y))) + '</td><td class="r">' + signedUsd(g.usd) + "</td></tr>";
      });
      h += "</tbody></table>";
      var px = c.price || {};
      if (px.last != null) h += '<p class="fp-note">Price ' + esc(px.last) + "; 1 week " + sgn(px.chg1w, 1) + "%, 4 weeks " + sgn(px.chg4w, 1) + "%" + (px.regime_4w ? " (" + esc(String(px.regime_4w).toLowerCase().replace(/_/g, " ")) + ")" : "") + ".</p>";
    }
    var es = m.etfs || [];
    if (es.length) {
      h += '<h3 class="fp-part">Its unleveraged ETFs (' + (m.etfs_n || es.length) + "), largest first</h3>" +
        '<table class="fp-t"><thead><tr><th class="l">ETF</th><th class="l">Name</th><th class="r">Assets</th><th class="r">Money, 5 days</th><th class="r">20 days</th><th class="r">20 days, % of fund</th><th class="r">Tape</th></tr></thead><tbody>';
      es.forEach(function (e) {
        h += '<tr><td class="l">' + tlink(e.t) + '</td><td class="l">' + esc(e.name || "") + '</td><td class="r">' + usd(e.aum) + '</td><td class="r">' + signedUsd(e.w5) + '</td><td class="r">' + signedUsd(e.w20) + '</td><td class="r ' + tone(num(e.p20) * 5) + '">' + sgn(e.p20, 2) + '</td><td class="r ' + tone(e.tape) + '">' + sgn(e.tape) + "</td></tr>";
      });
      h += "</tbody></table>";
    }
    var lv = m.leveraged || {};
    if (lv.bull_n || lv.bear_n) h += '<p class="fp-note"><b>Leveraged bets</b> (shown, not scored): ' + (lv.bull_n || 0) + " leveraged bull funds (" + usd(lv.bull_aum) + "; " + signedUsd(lv.bull_w20) + " over 20 days; " + (lv.bull_funds || []).map(esc).join(", ") + ") against " +
      (lv.bear_n || 0) + " bear or inverse funds (" + usd(lv.bear_aum) + "; " + signedUsd(lv.bear_w20) + "; " + (lv.bear_funds || []).map(esc).join(", ") + ").</p>";
    return h + "</div>";
  }

  /* ---------- ETF inflows and outflows ---------- */
  function flowsView(a) {
    if (!a || !a.flows) return "";
    var es = a.etf_summary || {}, fl = a.flows, b = fl.boards || {}, h = '<div class="fp-tiles">';
    h += tile("Money into ETFs, 5 days", signedUsd(es.w5), "unleveraged US ETFs that publish their share count; 20 days " + signedUsd(es.w20) + "; assets " + usd(es.aum) + (es.flows_as_of ? "; flows to " + esc(es.flows_as_of) : ""), num(es.w5) >= 0 ? "up" : "dn");
    h += tile("ETF footprints buying · $250M+", pct(es.buying_share_pct, 0), (es.over_250m || 0) + " unleveraged ETFs; " + pct(es.selling_share_pct, 0) + " selling", num(es.buying_share_pct) >= num(es.selling_share_pct) ? "up" : "dn");
    (fl.by_class || []).slice(0, 6).forEach(function (c) { h += tile(c.cls + " ETFs, 20 days", signedUsd(c.w20), "5 days " + signedUsd(c.w5) + "; " + sgn(c.p20, 2) + "% of " + usd(c.aum) + " in " + (c.n || 0) + " funds", num(c.w20) >= 0 ? "up" : "dn"); });
    h += "</div>";
    var meta = FLOW_BOARDS.filter(function (x) { return x[0] === st.flow; })[0] || FLOW_BOARDS[2], rows = b[meta[0]] || [];
    h += '<div class="fp-tabs" role="tablist">' + FLOW_BOARDS.map(function (x) { return '<button type="button" role="tab" class="fp-tab' + (x[0] === st.flow ? " on" : "") + '" data-fp-flow="' + x[0] + '">' + esc(x[1]) + "</button>"; }).join("") + "</div>";
    if (/_pct$/.test(meta[0])) h += '<p class="fp-key">Funds with $250M or more in assets.</p>';
    if (/^lev/.test(meta[0])) h += '<p class="fp-key">Leveraged and inverse funds: borrowed or short bets, kept out of every market\'s flows.</p>';
    h += '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">ETF</th><th class="l">Name</th><th class="l">Class</th><th class="l">Focus</th><th class="r">Assets</th><th class="r">Money, 5 days</th><th class="r">20 days</th><th class="r">20 days, % of fund</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      h += '<tr><td class="l">' + tlink(r.t) + (r.bear ? ' <span class="fp-sub">bear</span>' : r.lev ? ' <span class="fp-sub">leveraged</span>' : "") + '</td><td class="l">' + esc(r.n || "") + '</td><td class="l">' + esc(r.cls || "") + '</td><td class="l">' + esc(r.focus || "") + '</td><td class="r">' + usd(r.aum) +
        '</td><td class="r ' + (num(r.w5) > 0 ? "up" : num(r.w5) < 0 ? "dn" : "") + '">' + signedUsd(r.w5) + '</td><td class="r ' + (num(r.w20) > 0 ? "up" : num(r.w20) < 0 ? "dn" : "") + '">' + signedUsd(r.w20) + '</td><td class="r">' + sgn(r.p20, 2) + "</td></tr>";
    });
    h += "</tbody></table></div>";
    var cats = fl.by_category || [];
    if (cats.length) {
      h += '<h3 class="fp-part">Flows by kind of ETF, largest first</h3><div class="fp-scroll tall"><table class="fp-t"><thead><tr><th class="l">Class</th><th class="l">Kind</th><th class="r">Funds</th><th class="r">Assets</th><th class="r">Money, 1 day</th><th class="r">5 days</th><th class="r">20 days</th><th class="r">20 days, %</th><th class="r">60 days</th><th class="r">Tape accumulation / distribution</th></tr></thead><tbody>';
      cats.forEach(function (c) {
        h += '<tr><td class="l">' + esc(c.cls) + '</td><td class="l">' + esc(c.cat) + '</td><td class="r">' + c.n + '</td><td class="r">' + usd(c.aum) + '</td><td class="r">' + signedUsd(c.w1) + '</td><td class="r ' + (num(c.w5) > 0 ? "up" : num(c.w5) < 0 ? "dn" : "") + '">' + signedUsd(c.w5) +
          '</td><td class="r ' + (num(c.w20) > 0 ? "up" : num(c.w20) < 0 ? "dn" : "") + '">' + signedUsd(c.w20) + '</td><td class="r">' + sgn(c.p20, 2) + '</td><td class="r">' + signedUsd(c.w60) + '</td><td class="r"><span class="up">' + (c.acc || 0) + '</span> / <span class="dn">' + (c.dist || 0) + "</span> of " + (c.read || 0) + "</td></tr>";
      });
      h += "</tbody></table></div>";
    }
    return h;
  }

  /* ---------- leverage ---------- */
  function leverageView(a) {
    var l = (a || {}).leverage;
    if (!l) return "";
    var cy = l.cycle || {}, md = l.margin_debt || {}, fc = l.financial_conditions || {}, scn = l.stablecoins || {}, btc = (l.crypto || {}).btc || {}, h = '<div class="fp-tiles">';
    h += tile("Leverage cycle", cy.score == null ? "—" : num(cy.score).toFixed(1), esc(String(cy.phase || "").toLowerCase()) + (cy.change != null ? "; " + sgn(cy.change, 1) + " on the previous reading" : "") + "; " + (cy.layers_live || "—") + " layers live");
    h += tile("Margin debt (FINRA)", md.latest_b == null ? "—" : "$" + Number(md.latest_b).toLocaleString(undefined, { maximumFractionDigits: 0 }) + "B", esc(md.month || "") + ": " + sgn(md.yoy_pct, 1) + "% on the year, " + sgn(md.m6_pct, 1) + "% in 6 months" + (md.pct_of_market_cap != null ? "; " + pct(md.pct_of_market_cap, 2) + " of the market's value" : ""), num(md.m6_pct) < 0 ? "dn" : "up");
    h += tile("Leverage conditions (Chicago Fed)", fc.nfci_leverage == null ? "—" : num(fc.nfci_leverage).toFixed(2), "below zero is looser, leverage building; 4 weeks " + sgn(fc.chg_4w, 2) + "; " + esc(fc.date || ""));
    h += tile("Hedge funds short Treasury futures", l.treasury_shorts_usd ? usd(l.treasury_shorts_usd) : "—", "net short dollars across 2-year to ultra-bond futures; the size of the basis trade, which runs on borrowed money");
    h += tile("Stablecoins, 30 days", signedUsd(scn.d30_usd), sgn(scn.d30_pct, 2) + "% of " + usd(scn.total_usd) + "; " + esc(String(scn.state || "").toLowerCase()), num(scn.d30_usd) >= 0 ? "up" : "dn");
    h += tile("Bitcoin futures carry (Deribit)", btc.basis_30d_annual_pct == null ? "—" : sgn(btc.basis_30d_annual_pct, 2) + "%", "30-day basis a year; perpetual funding " + (btc.funding_annual_pct == null ? "—" : sgn(btc.funding_annual_pct, 2) + "%") + " a year; options " + esc(String(btc.options_positioning || "—").toLowerCase()));
    h += "</div>";
    var hist = md.history || [];
    if (hist.length > 1) {
      var W = 860, H = 140, P = 30, vals = hist.map(function (x) { return num(x.b); }).filter(function (v) { return v !== null; }), lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals), span = hi - lo || 1;
      var pts = hist.map(function (x, i) { return (P + i * (W - 2 * P) / (hist.length - 1)).toFixed(1) + "," + (H - P - (num(x.b) - lo) / span * (H - 2 * P)).toFixed(1); }).join(" ");
      h += '<div class="fp-card"><h3>Margin debt by month, $ billions <span class="fp-sub">FINRA debit balances in margin accounts</span></h3><svg class="fp-svg" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Margin debt by month">' +
        '<text x="2" y="' + (P) + '" class="ax">' + Math.round(hi) + '</text><text x="2" y="' + (H - P) + '" class="ax">' + Math.round(lo) + '</text><polyline class="l-up2" fill="none" points="' + pts + '"/>' +
        '<text x="' + P + '" y="' + (H - 6) + '" class="ax">' + esc(hist[0].date) + '</text><text x="' + (W - P) + '" y="' + (H - 6) + '" class="ax" text-anchor="end">' + esc(hist[hist.length - 1].date) + "</text></svg></div>";
    }
    var fut = l.hedge_funds_in_futures || [];
    if (fut.length) {
      h += '<div class="fp-card"><h3>Hedge funds in futures (CFTC "leveraged funds") <span class="fp-sub">their net position, the change, and where it stands in 3 years</span></h3><div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Market</th><th class="l">Week</th><th class="r">Net contracts</th><th class="r">Week</th><th class="r">4 weeks</th><th class="r">4 weeks, % of open interest</th><th class="r">3-year percentile</th><th class="r">Net, dollars</th></tr></thead><tbody>';
      fut.forEach(function (f) {
        h += '<tr><td class="l">' + esc(f.t) + ' <span class="fp-sub">' + esc(f.name) + '</span></td><td class="l">' + esc(f.date || "") + '</td><td class="r">' + sgn(f.net) + '</td><td class="r">' + sgn(f.d1) + '</td><td class="r">' + sgn(f.d4) + '</td><td class="r">' + sgn(f.d4_pct, 1) + '</td><td class="r">' + (num(f.p3y) === null ? "—" : Math.round(num(f.p3y))) + '</td><td class="r">' + signedUsd(f.usd) + "</td></tr>";
      });
      h += "</tbody></table></div></div>";
    }
    var bets = l.leveraged_etfs || [];
    if (bets.length) {
      h += '<div class="fp-card"><h3>Leveraged and inverse ETFs: bull bets against bear bets</h3><div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Class</th><th class="r">Bull funds</th><th class="r">Bull assets</th><th class="r">Bull money, 5 days</th><th class="r">20 days</th><th class="r">Bear funds</th><th class="r">Bear assets</th><th class="r">Bear money, 5 days</th><th class="r">20 days</th></tr></thead><tbody>';
      bets.forEach(function (x) {
        h += '<tr><td class="l">' + esc(x.cls) + '</td><td class="r">' + x.bull_n + '</td><td class="r">' + usd(x.bull_aum) + '</td><td class="r">' + signedUsd(x.bull_w5) + '</td><td class="r ' + (num(x.bull_w20) > 0 ? "up" : num(x.bull_w20) < 0 ? "dn" : "") + '">' + signedUsd(x.bull_w20) +
          '</td><td class="r">' + x.bear_n + '</td><td class="r">' + usd(x.bear_aum) + '</td><td class="r">' + signedUsd(x.bear_w5) + '</td><td class="r ' + (num(x.bear_w20) > 0 ? "dn" : num(x.bear_w20) < 0 ? "up" : "") + '">' + signedUsd(x.bear_w20) + "</td></tr>";
      });
      h += "</tbody></table></div></div>";
    }
    var cr = l.crypto || {};
    if (cr.btc || cr.eth) {
      h += '<div class="fp-card"><h3>Crypto leverage <span class="fp-sub">CME futures (CFTC), Deribit carry and options</span></h3><div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Coin</th><th class="l">CME asset managers</th><th class="l">CME hedge funds</th><th class="r">30-day basis, a year</th><th class="r">Perpetual funding, a year</th><th class="l">Options</th><th class="r">30-day risk reversal</th></tr></thead><tbody>';
      ["btc", "eth"].forEach(function (k) {
        var c = cr[k]; if (!c) return;
        function g(x) { return x ? sgn(x.net) + ' <span class="fp-sub">(' + sgn(x.wk_change) + " on the week; 3-year percentile " + (x.net_pctile_3y == null ? "—" : x.net_pctile_3y) + (x.extreme ? ", " + esc(String(x.extreme).toLowerCase()) : "") + ")</span>" : "—"; }
        h += '<tr><td class="l">' + (k === "btc" ? "Bitcoin" : "Ether") + '</td><td class="l">' + g(c.cme_asset_managers) + '</td><td class="l">' + g(c.cme_hedge_funds) + '</td><td class="r">' + (c.basis_30d_annual_pct == null ? "—" : sgn(c.basis_30d_annual_pct, 2) + "%") +
          '</td><td class="r">' + (c.funding_annual_pct == null ? "—" : sgn(c.funding_annual_pct, 2) + "%") + '</td><td class="l">' + esc(String(c.options_positioning || "—").toLowerCase()) + '</td><td class="r">' + sgn(c.risk_reversal_30d, 1) + "</td></tr>";
      });
      h += "</tbody></table></div>";
      if (cr.btc && cr.btc.divergence) h += '<p class="fp-note">' + esc(cr.btc.divergence) + "</p>";
      h += "</div>";
    }
    (l.stale || []).forEach(function (x) { h += '<p class="fp-note">Not used: ' + esc(x.what) + " is " + Math.round(num(x.age_days) || 0) + " days old.</p>"; });
    return h;
  }

  /* ---------- every ETF ---------- */
  var ETF_COLS = [["t", "ETF", "l"], ["n", "Name", "l"], ["cls", "Class", "l"], ["focus", "Focus", "l"], ["aum", "Assets", "r", usd], ["score", "Footprint", "r", sgn], ["verdict", "Read", "l"],
    ["n_legs", "Footprints", "r"], ["s_tape", "Tape", "r", lg], ["s_flows", "Flows", "r", lg], ["s_inst13f", "13F", "r", lg], ["s_funds", "Funds", "r", lg], ["s_short", "Short", "r", lg],
    ["w5", "Money, 5 days", "r", signedUsd], ["w20", "20 days", "r", signedUsd], ["p20", "20 days, %", "r", function (v) { return sgn(v, 2); }], ["inst_net", "13F net", "r", signedUsd], ["si_chg", "Short change %", "r", function (v) { return sgn(v, 1); }]];
  function allEtfs(ed) {
    if (!ed || !ed.columns) return '<p class="fp-none">The ETF table is not readable right now.</p>';
    var at = {}; ed.columns.forEach(function (c, i) { at[c] = i; });
    var q = st.efilter.trim().toUpperCase(), rows = ed.rows;
    if (q) rows = rows.filter(function (r) { return String(r[at.t] || "").toUpperCase().indexOf(q) === 0 || [r[at.n], r[at.cls], r[at.cat], r[at.focus]].some(function (v) { return String(v || "").toUpperCase().indexOf(q) >= 0; }) || String(r[at.verdict] || "").toUpperCase() === q; });
    if (st.esort) {
      var k = at[st.esort[0]], dir = st.esort[1];
      rows = rows.slice().sort(function (a, b) { var x = a[k], y = b[k]; if (x == null) return 1; if (y == null) return -1; return (typeof x === "number" ? x - y : String(x).localeCompare(String(y))) * dir; });
    }
    var h = '<div class="fp-tools"><input id="fp-efilter" type="search" placeholder="Filter: ticker, name, class or focus like Gold, Bitcoin, Treasury" value="' + esc(st.efilter) + '" aria-label="Filter the ETFs"> <span class="fp-count">' + rows.length + " of " + ed.rows.length + " ETFs, largest first</span></div>";
    h += '<div class="fp-scroll tall"><table class="fp-t"><thead><tr>' + ETF_COLS.map(function (c) {
      var on = st.esort && st.esort[0] === c[0];
      return '<th class="' + c[2] + '"><button type="button" data-fp-esort="' + c[0] + '">' + esc(c[1]) + (on ? (st.esort[1] > 0 ? " ▲" : " ▼") : "") + "</button></th>";
    }).join("") + "</tr></thead><tbody>";
    rows.slice(0, st.epage).forEach(function (r) {
      h += "<tr>" + ETF_COLS.map(function (c) {
        var v = r[at[c[0]]];
        if (c[0] === "t") return '<td class="l">' + tlink(v) + (r[at.bear] ? ' <span class="fp-sub">bear</span>' : r[at.lev] ? ' <span class="fp-sub">leveraged</span>' : "") + "</td>";
        var cls = c[2] + (c[0] === "score" ? " " + tone(v) : c[0] === "verdict" ? " " + vclass(v) : /^s_/.test(c[0]) ? " " + tone(num(v) === null ? null : num(v) * 100) : "");
        return '<td class="' + cls + '">' + (c[3] ? c[3](v) : esc(v == null ? "" : v)) + "</td>";
      }).join("") + "</tr>";
    });
    h += "</tbody></table></div>";
    if (rows.length > st.epage) h += '<button type="button" class="fp-btn" data-fp-emore="1">Show 200 more</button>';
    return h;
  }
  function drawAssets() {
    get(ASSETS).then(function (a) {
      st.assets = a;
      doc.getElementById("fp-assets").innerHTML = assetsView(a);
      doc.getElementById("fp-flows").innerHTML = flowsView(a) || '<p class="fp-none">The ETF flows are not readable right now.</p>';
      doc.getElementById("fp-leverage").innerHTML = leverageView(a) || '<p class="fp-none">The leverage panel is not readable right now.</p>';
      try { var mh = ((((a || {}).leverage || {}).margin_debt || {}).history) || [], ms = doc.querySelector('#fp-leverage svg[aria-label="Margin debt by month"]'); if (ms && mh.length) (win.__jhcmQ = win.__jhcmQ || []).push([ms.parentNode, { svg: ms, x: mh.map(function (x) { return x.date; }), series: [mh.map(function (x) { return num(x.b); })], names: ["Margin debt $B"], label: "Margin debt (FINRA)" }]); } catch (e) {}
    });
  }
  function drawEtfs(keepFocus) {
    get(ETFS).then(function (ed) {
      var host = doc.getElementById("fp-etfs"), pos = null, f = doc.getElementById("fp-efilter");
      if (keepFocus && f) pos = f.selectionStart;
      host.innerHTML = allEtfs(ed);
      if (keepFocus) { f = doc.getElementById("fp-efilter"); if (f) { f.focus(); try { f.setSelectionRange(pos, pos); } catch (e) {} } }
    });
  }

  /* ---------- one stock ---------- */
  function stockView(t, x, d) {
    if (!x) return '<div class="fp-card"><h3>' + esc(t) + '</h3><p class="fp-none">' + esc(t) + " has no footprint: it is not a common stock or an ETF in the universe, or too few of the footprints cover it (3 for a stock, 2 for an ETF).</p>" +
      '<p class="fp-note"><a href="/institutional-money.html?t=' + encodeURIComponent(t) + '">Institutional money for ' + esc(t) + "</a></p></div>";
    var labels = (d && d.leg_labels) || {};
    if (x.kind === "etf") labels = (((st.assets || {}).leg_labels || {}).etf) || { tape: "Tape accumulation", flows: "Creations and redemptions", inst13f: "13F managers", funds: "Mutual funds (N-PORT)", short: "Short interest" };
    var h = '<div class="fp-card fp-stock"><h2 class="fp-sheet">' + esc(x.t) + ' <span class="fp-sub">' + esc(x.n || "") + (x.sec ? " · " + esc(x.sec) : "") + (x.ind ? " · " + esc(x.ind) : "") + (x.kind === "etf" && x.fund ? " · ETF · " + esc([x.fund.cls, x.fund.cat, x.fund.focus].filter(Boolean).join(" / ")) + (x.leveraged ? " · leveraged" : "") + (x.inverse ? " · inverse" : "") : "") + " · " + usd(x.mcap) + "</span>" +
      ' <a class="fp-chartlink" href="/chart.html?s=' + encodeURIComponent(x.t) + '" target="_top">open on the chart</a> <a class="fp-chartlink" href="/institutional-money.html?t=' + encodeURIComponent(x.t) + '">who holds it</a></h2>';
    h += '<div class="fp-tiles">' + tile("Smart money footprint", sgn(x.score), esc(x.verdict || "") + (x.prev_score != null ? "; previous run " + sgn(x.prev_score) : ""), tone(x.score)) +
      tile("Footprints buying", (x.buying || []).length, (x.buying || []).map(function (k) { return labels[k] || k; }).join(", ") || "none", "up") +
      tile("Footprints selling", (x.selling || []).length, (x.selling || []).map(function (k) { return labels[k] || k; }).join(", ") || "none", "dn") + "</div>";
    var legs = x.legs || {};
    h += '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Footprint</th><th class="r">Weight</th><th class="l">Read, -100 to +100</th><th class="r">Score</th><th class="l">What it saw</th></tr></thead><tbody>';
    Object.keys(legs).sort(function (a, b) { return (legs[b].weight || 0) - (legs[a].weight || 0); }).forEach(function (k) {
      var g = legs[k];
      h += '<tr><td class="l">' + esc(g.label || k) + '</td><td class="r">' + Math.round((g.weight || 0) * 100) + '%</td><td class="l">' + bar(g.s) + '</td><td class="r ' + tone(num(g.s) * 100) + '">' + sgn(num(g.s) * 100) + '</td><td class="l wrap">' + esc(g.why || "") + "</td></tr>";
    });
    h += "</tbody></table></div>";
    var td = x.tape_detail;
    if (td) h += '<p class="fp-note">Tape ' + esc(td.date || "") + ": " + sgn(td.score) + " " + esc(td.label || "") + " (grade " + esc(td.grade || "") + "); money flow 21 days " + sgn(num(td.cmf21) * 100, 1) + ", 63 days " + sgn(num(td.cmf63) * 100, 1) +
      "; up/down volume 50 days " + (num(td.ud50) === null ? "—" : num(td.ud50).toFixed(2)) + "; " + (td.acc_days == null ? "—" : td.acc_days) + " accumulation and " + (td.dist_days == null ? "—" : td.dist_days) + " distribution days; change in 21 days " + sgn(td.delta_21) + ".</p>";
    var fd = x.kind === "etf" ? x.fund : null;
    if (fd) h += '<p class="fp-note">Money into or out of the fund (creations and redemptions), to ' + esc(fd.as_of || "") + ": 1 day " + signedUsd(fd.w1) + ", 5 days " + signedUsd(fd.w5) + " (" + sgn(fd.p5, 2) + "%), 20 days " + signedUsd(fd.w20) + " (" + sgn(fd.p20, 2) + "%), 60 days " + signedUsd(fd.w60) +
      (fd.run ? "; " + esc(fd.run) + " for " + esc(fd.days) + " days" : "") + ". Assets " + usd(fd.aum) + (fd.issuer ? "; " + esc(fd.issuer) : "") + ".</p>";
    var side = [];
    var dp = x.dark_pool;
    if (dp) side.push("<li><b>Dark pool</b>, week of " + esc(dp.wk || "") + ": " + pct(dp.ats_pct) + " of volume (4-week " + pct(dp.ats_pct_4w) + "); " + usd(dp.ats) + " traded. <a href=\"/dark-pool.html\">Dark pool</a></li>");
    var sh = x.short;
    if (sh && sh.shares) side.push("<li><b>Short interest</b> " + esc(sh.settlement || "") + ": " + Number(sh.shares).toLocaleString() + " shares" + (sh.before ? " (before " + Number(sh.before).toLocaleString() + ")" : "") + "; " + pct(sh.pct_float, 2) + " of the float; " + (num(sh.days_to_cover) === null ? "—" : num(sh.days_to_cover).toFixed(1)) + " days to cover.</li>");
    var br = x.borrow;
    if (br && br.fee != null) side.push("<li><b>Borrow</b>: fee " + pct(br.fee, 2) + (br.available != null ? ", " + Number(br.available).toLocaleString() + " shares on offer" : "") + ". <a href=\"/borrow-cost.html\">Borrow cost</a></li>");
    var ftd = x.ftd;
    if (ftd && ftd.usd) side.push("<li><b>Fails to deliver</b>: " + usd(ftd.usd) + (ftd.date ? " on " + esc(ftd.date) : "") + ". <a href=\"/fails-to-deliver.html\">Fails to deliver</a></li>");
    (x.congress || []).slice(0, 6).forEach(function (c) { side.push("<li><b>Congress</b>: " + esc(c.who || c.filer || "a senator") + ", " + esc(c.type || "") + " " + esc(c.amount || "") + (c.date || c.tx_date ? " on " + esc(c.date || c.tx_date) : "") + "</li>"); });
    if (side.length) h += '<h3 class="fp-part">Shown, not scored</h3><ul class="fp-list">' + side.join("") + "</ul>";
    h += '<p class="fp-note">As of ' + esc(x.as_of || "") + ". Each footprint has its own clock: the tape and ETF flows are daily, insiders and 5% holders cover 45 days, 13F and fund holdings are the last reported quarter.</p></div>";
    return h;
  }

  function sourcesNote(d) {
    var s = d.sources || [], defs = d.definitions || {}, lim = d.limitations || [];
    var h = '<div class="fp-card fp-text">';
    ["score", "verdict", "weights", "legs", "etf_score", "market_score", "leveraged", "shown_not_scored", "dates"].forEach(function (k) { if (defs[k]) h += "<p>" + esc(defs[k]) + "</p>"; });
    if (lim.length) h += "<p><b>Limits.</b> " + lim.map(esc).join(" ") + "</p>";
    if (d.signals) h += "<p><b>Graded signals.</b> " + esc(d.signals.rule || "") + " Logged this run: " + esc(d.signals.logged) + "." + (d.signals.assets ? " " + esc(d.signals.assets.rule || "") + " Logged this run: " + esc(d.signals.assets.logged) + "." : "") + "</p>";
    h += '<div class="fp-scroll"><table class="fp-t"><thead><tr><th class="l">Source</th><th class="l">Engine</th><th class="l">Made</th><th class="r">Age, days</th><th class="l">Used</th></tr></thead><tbody>';
    s.forEach(function (x) {
      h += '<tr><td class="l">' + esc(x.what || x.name) + '</td><td class="l">' + esc(x.engine || "") + '</td><td class="l">' + esc(String(x.made || "").slice(0, 16)) + '</td><td class="r">' + (num(x.age_days) === null ? "—" : num(x.age_days).toFixed(1)) + '</td><td class="l ' + (x.used ? "up" : "dn") + '">' + (x.used ? "yes" : "no: " + esc(x.why_not || "")) + "</td></tr>";
    });
    return h + "</tbody></table></div></div>";
  }

  /* ---------- wiring ---------- */
  function openStock(t, push) {
    t = String(t || "").trim().toUpperCase();
    if (!/^[A-Z0-9][A-Z0-9.\-]{0,11}$/.test(t)) return;
    var host = doc.getElementById("fp-stock");
    host.innerHTML = '<p class="fp-none">Reading ' + esc(t) + "…</p>";
    if (push !== false) try { win.history.replaceState(null, "", "?t=" + encodeURIComponent(t)); } catch (e) {}
    Promise.all([get("data/smart-money-footprints/t/" + t.replace(/\./g, "-") + ".json").then(function (x) { return x || get("data/smart-money-footprints/t/" + t + ".json"); }), get(MAIN)]).then(function (got) {
      host.innerHTML = stockView(t, got[0], got[1]);
      host.scrollIntoView({ behavior: "smooth", block: "start" });
    });
  }

  function mount() {
    var form = doc.getElementById("fp-find"), input = doc.getElementById("fp-ticker"), chip = doc.getElementById("fp-from-chart");
    form.addEventListener("submit", function (e) { e.preventDefault(); openStock(input.value); });
    var sym = chartSymbol();
    if (sym) { chip.hidden = false; chip.textContent = "On the chart: " + sym; chip.addEventListener("click", function () { input.value = sym; openStock(sym); }); }
    doc.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("[data-fp-t],[data-fp-board],[data-fp-sort],[data-fp-more],[data-fp-cls],[data-fp-mkt],[data-fp-flow],[data-fp-esort],[data-fp-emore]");
      if (!b) return;
      if (b.hasAttribute("data-fp-t")) { input.value = b.getAttribute("data-fp-t"); openStock(b.getAttribute("data-fp-t")); }
      else if (b.hasAttribute("data-fp-board")) { st.board = b.getAttribute("data-fp-board"); get(MAIN).then(function (d) { doc.getElementById("fp-boards").innerHTML = boards(d || {}); }); }
      else if (b.hasAttribute("data-fp-sort")) { var k = b.getAttribute("data-fp-sort"); st.sort = st.sort && st.sort[0] === k ? [k, -st.sort[1]] : [k, k === "t" || k === "n" || k === "sec" ? 1 : -1]; drawAll(); }
      else if (b.hasAttribute("data-fp-more")) { st.page += 200; drawAll(); }
      else if (b.hasAttribute("data-fp-cls")) { st.cls = b.getAttribute("data-fp-cls"); doc.getElementById("fp-assets").innerHTML = assetsView(st.assets); }
      else if (b.hasAttribute("data-fp-mkt")) { var id = b.getAttribute("data-fp-mkt"); st.mkt = st.mkt === id ? null : id; doc.getElementById("fp-assets").innerHTML = assetsView(st.assets); }
      else if (b.hasAttribute("data-fp-flow")) { st.flow = b.getAttribute("data-fp-flow"); doc.getElementById("fp-flows").innerHTML = flowsView(st.assets); }
      else if (b.hasAttribute("data-fp-esort")) { var ek = b.getAttribute("data-fp-esort"); st.esort = st.esort && st.esort[0] === ek ? [ek, -st.esort[1]] : [ek, /^(t|n|cls|focus|verdict)$/.test(ek) ? 1 : -1]; drawEtfs(); }
      else if (b.hasAttribute("data-fp-emore")) { st.epage += 200; drawEtfs(); }
    });
    doc.addEventListener("input", function (e) {
      if (e.target && e.target.id === "fp-filter") { st.filter = e.target.value; st.page = 200; drawAll(true); }
      else if (e.target && e.target.id === "fp-efilter") { st.efilter = e.target.value; st.epage = 200; drawEtfs(true); }
    });
    get(MAIN).then(function (d) {
      if (!d) { doc.getElementById("fp-market").innerHTML = '<p class="fp-none">The footprints are not readable right now.</p>'; return; }
      doc.getElementById("fp-asof").textContent = "Bank close " + (d.as_of || "—") + " · made " + String(d.generated_at || "").slice(0, 16).replace("T", " ") + " UTC · " + ((d.market || {}).footprints || {}).stocks + " stocks" + (d.assets && d.assets.etf_summary ? ", " + d.assets.etf_summary.etfs + " ETFs and " + (d.assets.markets || []).filter(function (m) { return m.score != null; }).length + " asset markets" : "") + " scored";
      doc.getElementById("fp-market").innerHTML = market(d);
      doc.getElementById("fp-boards").innerHTML = boards(d);
      doc.getElementById("fp-sectors").innerHTML = sectors(d);
      doc.getElementById("fp-about").innerHTML = sourcesNote(d);
    });
    get(HIST).then(function (hd) {
      doc.getElementById("fp-history").innerHTML = history(hd);
      try { var hr = ((hd || {}).rows || []).filter(function (r) { return r.date; }), hs = doc.querySelector("#fp-history svg"); if (hs) (win.__jhcmQ = win.__jhcmQ || []).push([hs.parentNode, { svg: hs, x: hr.map(function (r) { return r.date; }), series: ["buying_pct", "selling_pct", "tape_acc_pct", "tape_dist_pct"].map(function (k) { return hr.map(function (r) { return num(r[k]); }); }), names: ["Buying", "Selling", "Tape acc", "Tape dist"], label: "Footprint shares" }]); } catch (e) {}
    });
    drawAssets();
    drawEtfs();
    drawAll();
    var q = qs(), want = [q.t, q.ticker, q.s].filter(function (v) { return v && /^[A-Za-z0-9][A-Za-z0-9.\-]{0,11}$/.test(v); })[0];
    if (want) { input.value = want.toUpperCase(); openStock(want, false); }
  }
  function drawAll(keepFocus) {
    get(STOCKS).then(function (sd) {
      var host = doc.getElementById("fp-all"), pos = null, f = doc.getElementById("fp-filter");
      if (keepFocus && f) pos = f.selectionStart;
      host.innerHTML = allStocks(sd);
      if (keepFocus) { f = doc.getElementById("fp-filter"); if (f) { f.focus(); try { f.setSelectionRange(pos, pos); } catch (e) {} } }
    });
  }

  win.JHSmartMoneyFootprints = { mount: mount, version: "1.1.0" };
})(window);
