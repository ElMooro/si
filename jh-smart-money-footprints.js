/* Smart money footprints: reads data/smart-money-footprints.json (market panel, boards, sectors), its stocks table
   and history, and one stock's file data/smart-money-footprints/t/<T>.json. Written by justhodl-smart-money-footprints
   (daily). Read only; nothing here computes a score: every number is the engine's. */
(function (win) {
  "use strict";
  var doc = win.document;
  var BASE = (win.JH_DATA_BASE || "") + "/";
  var MAIN = "data/smart-money-footprints.json", STOCKS = "data/smart-money-footprints/stocks.json", HIST = "data/smart-money-footprints/history.json";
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
  var st = { docs: {}, wait: {}, board: "buying", page: 200, filter: "", sort: null };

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

  /* ---------- one stock ---------- */
  function stockView(t, x, d) {
    if (!x) return '<div class="fp-card"><h3>' + esc(t) + '</h3><p class="fp-none">' + esc(t) + " has no footprint: it is not a common stock in the universe, or fewer than 3 of the footprints cover it.</p>" +
      '<p class="fp-note"><a href="/institutional-money.html?t=' + encodeURIComponent(t) + '">Institutional money for ' + esc(t) + "</a></p></div>";
    var labels = (d && d.leg_labels) || {};
    var h = '<div class="fp-card fp-stock"><h2 class="fp-sheet">' + esc(x.t) + ' <span class="fp-sub">' + esc(x.n || "") + (x.sec ? " · " + esc(x.sec) : "") + (x.ind ? " · " + esc(x.ind) : "") + " · " + usd(x.mcap) + "</span>" +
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
    ["score", "verdict", "weights", "legs", "shown_not_scored", "dates"].forEach(function (k) { if (defs[k]) h += "<p>" + esc(defs[k]) + "</p>"; });
    if (lim.length) h += "<p><b>Limits.</b> " + lim.map(esc).join(" ") + "</p>";
    if (d.signals) h += "<p><b>Graded signals.</b> " + esc(d.signals.rule || "") + " Logged this run: " + esc(d.signals.logged) + ".</p>";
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
      var b = e.target.closest && e.target.closest("[data-fp-t],[data-fp-board],[data-fp-sort],[data-fp-more]");
      if (!b) return;
      if (b.hasAttribute("data-fp-t")) { input.value = b.getAttribute("data-fp-t"); openStock(b.getAttribute("data-fp-t")); }
      else if (b.hasAttribute("data-fp-board")) { st.board = b.getAttribute("data-fp-board"); get(MAIN).then(function (d) { doc.getElementById("fp-boards").innerHTML = boards(d || {}); }); }
      else if (b.hasAttribute("data-fp-sort")) { var k = b.getAttribute("data-fp-sort"); st.sort = st.sort && st.sort[0] === k ? [k, -st.sort[1]] : [k, k === "t" || k === "n" || k === "sec" ? 1 : -1]; drawAll(); }
      else if (b.hasAttribute("data-fp-more")) { st.page += 200; drawAll(); }
    });
    doc.addEventListener("input", function (e) { if (e.target && e.target.id === "fp-filter") { st.filter = e.target.value; st.page = 200; drawAll(true); } });
    get(MAIN).then(function (d) {
      if (!d) { doc.getElementById("fp-market").innerHTML = '<p class="fp-none">The footprints are not readable right now.</p>'; return; }
      doc.getElementById("fp-asof").textContent = "Bank close " + (d.as_of || "—") + " · made " + String(d.generated_at || "").slice(0, 16).replace("T", " ") + " UTC · " + ((d.market || {}).footprints || {}).stocks + " stocks scored";
      doc.getElementById("fp-market").innerHTML = market(d);
      doc.getElementById("fp-boards").innerHTML = boards(d);
      doc.getElementById("fp-sectors").innerHTML = sectors(d);
      doc.getElementById("fp-about").innerHTML = sourcesNote(d);
    });
    get(HIST).then(function (hd) { doc.getElementById("fp-history").innerHTML = history(hd); });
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

  win.JHSmartMoneyFootprints = { mount: mount, version: "1.0.0" };
})(window);
