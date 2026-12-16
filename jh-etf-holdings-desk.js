/* jh-etf-holdings-desk.js - the ETF holdings desk (etf-holdings-desk.html).
 *
 * Reads justhodl-etf-holdings' documents: data/etf-holdings.json (boards), data/etf-holdings/funds.json and stocks.json
 * (the whole tables), data/etf-holdings/f/<FUND>.json (one fund) and data/etf-holdings/s/<TICKER>.json (one stock), and
 * draws what active funds bought and sold, a fund's every line with its sector mix against the S&P 500, what it added and
 * cut, its weights over time and the funds it overlaps, and every fund holding a stock with what each did.
 * The S&P 500 funds come first in every fund list. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHEtfHoldingsDesk = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var HEAD = "data/etf-holdings.json", FUNDS = "data/etf-holdings/funds.json", STOCKS = "data/etf-holdings/stocks.json";
  var SP500 = ["SPY", "IVV", "VOO", "SPYM", "SPLG"];
  var WINDOWS = [["last", "Since its last file"], ["m1", "About a month"], ["m3", "About a quarter"], ["y1", "About a year"]];
  var KIND = { "new": "New", added: "Added", cut: "Cut", closed: "Sold out" };
  var COLORS = ["#F0B429", "#5cc8a8", "#7aa7e0", "#e07a6a", "#c39be8", "#e6b3a0", "#a9d6b8", "#d6c36a", "#8fd0e0", "#b5ad99"];
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function usd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−$" : "$";
    if (a >= 1e12) return s + (a / 1e12).toFixed(2) + "tn";
    if (a >= 1e9) return s + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "bn";
    if (a >= 1e6) return s + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "m";
    if (a >= 1e3) return s + (a / 1e3).toFixed(0) + "k";
    return s + a.toFixed(0);
  }
  function susd(v) { return isNum(v) && v > 0 ? "+" + usd(v) : usd(v); }
  function count(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−" : "";
    if (a >= 1e9) return s + (a / 1e9).toFixed(2) + "bn";
    if (a >= 1e6) return s + (a / 1e6).toFixed(2) + "m";
    if (a >= 1e4) return s + (a / 1e3).toFixed(0) + "k";
    return s + (a >= 100 ? a.toFixed(0) : a.toFixed(a >= 1 ? 1 : 3));
  }
  function pct(v, n) { return isNum(v) ? v.toFixed(n == null ? 2 : n) + "%" : "–"; }
  function spct(v) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(2) + " pts" : "–"; }
  function day(d) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(d || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + Number(x[3]) + ", " + x[1] : "–"; }
  function rows(doc) { var c = (doc && doc.columns) || []; return ((doc && doc.rows) || []).map(function (r) { var o = {}; c.forEach(function (k, i) { o[k] = r[i]; }); return o; }); }
  function tone(v) { return !isNum(v) || v === 0 ? "" : v > 0 ? "eh-up" : "eh-down"; }
  function fundLink(t) { return t ? '<a class="eh-open" href="#f=' + encodeURIComponent(t) + '" data-eh-fund="' + esc(t) + '">' + esc(t) + "</a>" : "–"; }
  function stockLink(t) { return t ? '<a class="eh-open" href="#s=' + encodeURIComponent(t) + '" data-eh-stock="' + esc(t) + '">' + esc(t) + "</a>" : ""; }
  function spRank(t) { var i = SP500.indexOf(t); return i < 0 ? 99 : i; }

  // ------------------------------------------------------------------------------------------------------- status
  function statusHtml(head) {
    if (!head) return '<span class="ws-warn">The holdings document could not be read.</span>';
    var months = Object.keys(head.holdings_month || {}).sort().reverse();
    var fresh = months.length ? head.holdings_month[months[0]] : 0;
    return "<b>" + (head.funds || 0).toLocaleString("en-US") + " funds</b> and <b>" + (head.lines || 0).toLocaleString("en-US") + " holdings lines</b> from the funds' own files" +
      " (" + (fresh || 0).toLocaleString("en-US") + " dated " + esc(months[0] || "–") + "). " +
      (head.with_changes || 0).toLocaleString("en-US") + " funds show what they added and cut since their last file, " + (head.with_month || 0).toLocaleString("en-US") +
      " against about a month back. " + (head.n_active || 0).toLocaleString("en-US") + " are actively managed. Updated " + esc(day(head.generated_at)) + ".";
  }

  // ------------------------------------------------------------------------------------------------------- boards
  function boardHtml(board, which, win) {
    var r = rows(board);
    if (!r.length) return '<p class="ws-note">Nothing yet: no fund has two holdings files to compare.</p>';
    var active = which === "active", month = win !== "last";
    var h = (month ? "" : '<p class="ws-note">Each fund\'s newest holdings file against its previous one. These become month boards once a month of files is kept (from mid January 2027).</p>') +
      '<table class="ws-table"><thead><tr><th class="l">Stock</th>' +
      (active ? (month ? "<th>Active funds, month</th><th>Adding</th><th>Cutting</th>" : "<th>Active funds, last files</th>") : (month ? "<th>All funds, month</th>" : "")) +
      (active && !month ? "" : "<th>All funds, last files</th>") + "<th>Funds holding</th><th>Held by funds</th></tr></thead><tbody>";
    r.forEach(function (s) {
      h += '<tr><td class="l" title="' + esc((s.n || "") + (s.sec ? " · " + s.sec : "")) + '">' + stockLink(s.t) + ' <span class="eh-sub">' + esc(String(s.n || "").slice(0, 26)) + "</span></td>" +
        (active ? (month ? '<td class="' + tone(s.a_net_m1) + '">' + susd(s.a_net_m1) + "</td><td>" + (s.a_added_m1 || 0) + "</td><td>" + (s.a_cut_m1 || 0) + "</td>" : '<td class="' + tone(s.a_net) + '">' + susd(s.a_net) + "</td>") :
          (month ? '<td class="' + tone(s.net_m1) + '">' + susd(s.net_m1) + "</td>" : "")) +
        (active && !month ? "" : '<td class="' + tone(s.net) + '">' + susd(s.net) + "</td>") + "<td>" + (s.funds || 0) + "</td><td>" + usd(s.val) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function newHtml(head) {
    var r = (head && head.active_new) || [];
    if (!r.length) return '<p class="ws-note">No active fund opened a new US stock position in its newest file.</p>';
    var h = '<table class="ws-table"><thead><tr><th class="l">Fund</th><th class="l">Stock</th><th class="l">Name</th><th>Bought</th></tr></thead><tbody>';
    r.slice(0, 30).forEach(function (x) { h += "<tr><td class=\"l\">" + fundLink(x[0]) + '</td><td class="l">' + stockLink(x[1]) + '</td><td class="l eh-name">' + esc(x[2]) + '</td><td class="eh-up">' + usd(x[3]) + "</td></tr>"; });
    return h + "</tbody></table>";
  }

  function activeFundsHtml(head) {
    var r = rows({ columns: head && head.active_funds_columns, rows: head && head.active_funds });
    if (!r.length) return '<p class="ws-note">No active fund has two holdings files to compare yet.</p>';
    var month = head.boards_window !== "last", b = month ? "m1_bought" : "bought", s = month ? "m1_sold" : "sold", w = month ? "month" : "last file";
    var h = '<table class="ws-table"><thead><tr><th class="l">Fund</th><th class="l">Name</th><th class="l">Issuer</th><th>Net assets</th><th>Bought, ' + w + "</th><th>Sold, " + w + "</th><th>Net</th><th>File</th></tr></thead><tbody>";
    r.forEach(function (f) {
      var net = (f[b] || 0) + (f[s] || 0);
      h += "<tr><td class=\"l\">" + fundLink(f.t) + '</td><td class="l eh-name">' + esc(f.name) + '</td><td class="l">' + esc(f.issuer || "–") + "</td><td>" + usd(f.aum) +
        '</td><td class="eh-up">' + usd(f[b]) + '</td><td class="eh-down">' + usd(isNum(f[s]) ? -f[s] : null) + '</td><td class="' + tone(net) + '">' + susd(net) + "</td><td>" + esc(day(f.as_of)) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  // --------------------------------------------------------------------------------------------------------- a fund
  function fundTiles(f) {
    var t = [["Net assets", usd(f.aum), esc(f.issuer || "") + (f.active ? " · actively managed" : f.active === false ? " · index fund" : "")],
      ["Holdings lines", (f.n_lines || 0).toLocaleString("en-US"), "file of " + esc(day(f.as_of)) + " · " + esc(f.source || "")],
      ["Ten largest lines", pct(f.top10_pct, 1), "of the fund · it behaves like " + (isNum(f.effective_lines) ? f.effective_lines.toFixed(0) : "–") + " equal lines"]];
    var spy = (f.overlap || []).filter(function (o) { return o[0] === "SPY"; })[0];
    if (spy) t.push(["Shared with the S&P 500", pct(spy[2], 1), "the smaller weight of every stock both hold, summed"]);
    var last = f.changes && f.changes.last;
    if (last) t.push(["Since " + day(last.since), susd(last.bought_usd + last.sold_usd), "bought " + usd(last.bought_usd) + " · sold " + usd(-last.sold_usd) + " of its own choosing"]);
    return t.map(function (x) { return '<div class="ws-tile"><div class="ws-tl">' + esc(x[0]) + '</div><div class="ws-tv">' + x[1] + '</div><div class="ws-ts">' + x[2] + "</div></div>"; }).join("");
  }

  function mixSvg(f) {
    var mix = f.tilt && f.tilt.length ? f.tilt.slice() : (f.mix || []).map(function (m) { return [m[0], m[1], null, null]; });
    mix.sort(function (a, b) { return Math.max(b[1] || 0, b[2] || 0) - Math.max(a[1] || 0, a[2] || 0); });
    mix = mix.filter(function (m) { return (m[1] || 0) >= 0.05 || (m[2] || 0) >= 0.05; }).slice(0, 16);
    if (!mix.length) return '<p class="ws-note">No sector mix for this fund.</p>';
    var W = 640, lab = 190, row = 24, H = mix.length * row + 26, max = 0;
    mix.forEach(function (m) { max = Math.max(max, m[1] || 0, m[2] || 0); });
    var sc = function (v) { return (W - lab - 70) * (v || 0) / (max || 1); };
    var h = '<svg class="ws-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Sector mix of ' + esc(f.t) + ' against the S&amp;P 500">';
    mix.forEach(function (m, i) {
      var y = 8 + i * row;
      h += '<text class="ws-ax" x="' + (lab - 8) + '" y="' + (y + 12) + '" text-anchor="end">' + esc(String(m[0]).slice(0, 28)) + "</text>";
      h += '<rect x="' + lab + '" y="' + (y + 1) + '" width="' + sc(m[1]).toFixed(1) + '" height="9" rx="2" fill="#F0B429"><title>' + esc(f.t + ": " + pct(m[1])) + "</title></rect>";
      if (m[2] != null) h += '<rect x="' + lab + '" y="' + (y + 12) + '" width="' + sc(m[2]).toFixed(1) + '" height="6" rx="2" fill="#7aa7e0" opacity=".85"><title>' + esc("S&P 500: " + pct(m[2])) + "</title></rect>";
      h += '<text class="ws-val" x="' + (lab + Math.max(sc(m[1]), sc(m[2])) + 6).toFixed(1) + '" y="' + (y + 12) + '">' + esc(pct(m[1], 1)) + (m[3] != null ? " (" + esc(spct(m[3])) + ")" : "") + "</text>";
    });
    return h + "</svg>" + (f.tilt && f.tilt.length ? '<div class="ws-legend"><span><i style="background:#F0B429"></i>' + esc(f.t) + '</span><span><i style="background:#7aa7e0"></i>S&amp;P 500 (SPY)</span><span>in brackets: more or less than the S&amp;P 500</span></div>' : "");
  }

  function changesHtml(f, win) {
    var c = f.changes && f.changes[win];
    if (!c) {
      return '<p class="ws-note">' + (win === "last" ? "This fund's file has nothing to compare against yet: what it added and cut shows from its next file." :
        "Files are kept from December 2026 on, so this comparison fills in as the history grows.") + "</p>";
    }
    var r = rows({ columns: c.columns, rows: c.lines });
    var kinds = c.kinds || {};
    var h = '<p class="ws-note">Against its file of <b>' + esc(day(c.since)) + "</b>: " + ((kinds["new"] || 0) + (kinds.added || 0)) + " lines bought (" + (kinds["new"] || 0) + " new), " +
      ((kinds.cut || 0) + (kinds.closed || 0)) + " sold (" + (kinds.closed || 0) + " sold out); " + usd(c.bought_usd) + " bought and " + usd(-c.sold_usd) + " sold of its own choosing." +
      (isNum(c.scale) && Math.abs(c.scale - 1) > 0.001 ? " Money " + (c.scale > 1 ? "coming in" : "going out") + " moved every line by " + spct(100 * (c.scale - 1)).replace(" pts", "%") + ", which is taken out." : "") + "</p>";
    if (!r.length) return h;
    h += '<table class="ws-table"><thead><tr><th class="l">Line</th><th class="l">Name</th><th class="l">What it did</th><th>Its decision</th><th>In shares</th><th>Shares now</th><th>Weight now</th><th>Weight before</th></tr></thead><tbody>';
    r.forEach(function (x) {
      h += "<tr><td class=\"l\">" + (x.ticker ? stockLink(x.ticker) : "") + '</td><td class="l eh-name">' + esc(x.name || "") + '</td><td class="l ' + tone(x.decision_shares) + '">' + esc(KIND[x.kind] || x.kind) +
        '</td><td class="' + tone(x.decision_usd) + '">' + susd(x.decision_usd) + '</td><td class="' + tone(x.decision_shares) + '">' + count(x.decision_shares) + "</td><td>" + count(x.shares_now) + "</td><td>" + pct(x.weight_now) + "</td><td>" + pct(x.weight_before) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function weightsSvg(f) {
    var wh = f.weights_over_time || {}, dates = wh.dates || [], lines = (wh.lines || []).filter(function (l) { return l[2].filter(isNum).length >= 2; });
    if (dates.length < 2 || !lines.length) return '<p class="ws-note">Weights over time draw once two or more of this fund\'s files are kept (from December 2026 on).</p>';
    var W = 640, H = 240, L = 44, R = 110, T = 10, B = 26, max = 0;
    lines.forEach(function (l) { l[2].forEach(function (v) { if (isNum(v)) max = Math.max(max, v); }); });
    var x = function (i) { return L + (W - L - R) * i / (dates.length - 1); }, y = function (v) { return T + (H - T - B) * (1 - v / (max * 1.08 || 1)); };
    var h = '<svg class="ws-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Weights of ' + esc(f.t) + "'s largest lines over time\">";
    [0, 0.5, 1].forEach(function (p) { var v = max * p; h += '<text class="ws-ax" x="' + (L - 6) + '" y="' + (y(v) + 4) + '" text-anchor="end">' + v.toFixed(1) + '%</text><line x1="' + L + '" x2="' + (W - R) + '" y1="' + y(v) + '" y2="' + y(v) + '" stroke="#2B2820"/>'; });
    h += '<text class="ws-ax" x="' + L + '" y="' + (H - 6) + '">' + esc(day(dates[0])) + '</text><text class="ws-ax" x="' + (W - R) + '" y="' + (H - 6) + '" text-anchor="end">' + esc(day(dates[dates.length - 1])) + "</text>";
    var labels = [];
    lines.forEach(function (l, k) {
      var pts = [], last = null;
      l[2].forEach(function (v, i) { if (isNum(v)) { pts.push(x(i).toFixed(1) + "," + y(v).toFixed(1)); last = [i, v]; } });
      h += '<polyline fill="none" stroke="' + COLORS[k % COLORS.length] + '" stroke-width="1.8" points="' + pts.join(" ") + '"><title>' + esc((l[1] || l[0]) + ": " + l[2].map(function (v, i) { return day(dates[i]) + " " + pct(v); }).join(" · ")) + "</title></polyline>";
      if (last) labels.push({ x: x(last[0]) + 5, y: y(last[1]) + 4, c: COLORS[k % COLORS.length], t: String(l[0]).slice(0, 10) + " " + pct(last[1], 1) });
    });
    labels.sort(function (a, b) { return a.y - b.y; });
    labels.forEach(function (a, i) { if (i && a.y - labels[i - 1].y < 12) a.y = labels[i - 1].y + 12; });   // keep end labels apart
    labels.forEach(function (a) { h += '<text class="ws-val" x="' + a.x.toFixed(1) + '" y="' + a.y.toFixed(1) + '" fill="' + a.c + '">' + esc(a.t) + "</text>"; });
    return h + "</svg>";
  }

  function holdingsHtml(f, opts) {
    opts = opts || {};
    var r = rows(f.holdings), q = String(opts.filter || "").trim().toUpperCase(), key = opts.sort || "weight_pct", dir = opts.dir || -1, shown = opts.shown || 100;
    if (q) r = r.filter(function (x) { return String(x.ticker || "").toUpperCase().indexOf(q) >= 0 || String(x.name || "").toUpperCase().indexOf(q) >= 0 || String(x.sector || x.what_the_line_is || "").toUpperCase().indexOf(q) >= 0; });
    r.sort(function (a, b) { var u = a[key], v = b[key]; if (u == null) return 1; if (v == null) return -1; return (typeof u === "string" ? u.localeCompare(v) : u - v) * dir; });
    var cols = [["ticker", "Line", "l"], ["name", "Name", "l"], ["sector", "Sector or kind", "l"], ["weight_pct", "Weight", ""], ["shares", "Shares or par", ""], ["value_usd", "Value", ""]];
    var h = '<table class="ws-table"><thead><tr>' + cols.map(function (c) { return '<th class="' + c[2] + '"><button type="button" class="eh-sort" data-eh-sort="' + c[0] + '">' + c[1] + (key === c[0] ? (dir < 0 ? " ▼" : " ▲") : "") + "</button></th>"; }).join("") + "</tr></thead><tbody>";
    r.slice(0, shown).forEach(function (x) {
      h += "<tr><td class=\"l\">" + (x.ticker ? stockLink(x.ticker) : "") + '</td><td class="l eh-name">' + esc(x.name || "") + '</td><td class="l">' + esc(x.sector || x.what_the_line_is || "") + "</td><td>" + pct(x.weight_pct) +
        '<span class="ws-bar eh-wbar" style="width:' + Math.min(60, Math.max(1, (x.weight_pct || 0) * 6)).toFixed(0) + 'px"></span></td><td>' + count(x.shares) + "</td><td>" + usd(x.value_usd) + "</td></tr>";
    });
    h += "</tbody></table>";
    return { html: h, total: r.length, shown: Math.min(shown, r.length) };
  }

  function overlapHtml(f) {
    var r = f.overlap || [];
    if (!r.length) return '<p class="ws-note">This fund holds no US stocks the 500 largest stock funds hold.</p>';
    var h = '<table class="ws-table"><thead><tr><th class="l">Fund</th><th class="l">Name</th><th>Shared weight</th><th>Stocks in common</th><th>Net assets</th></tr></thead><tbody>';
    r.forEach(function (o) {
      h += "<tr><td class=\"l\">" + fundLink(o[0]) + '</td><td class="l eh-name">' + esc(o[1] || "") + "</td><td>" + pct(o[2], 1) + '<span class="ws-bar eh-wbar" style="width:' + Math.round(Math.min(100, o[2] || 0) * 0.8) + 'px"></span></td><td>' + (o[3] == null ? "–" : o[3]) + "</td><td>" + usd(o[4]) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  // -------------------------------------------------------------------------------------------------------- a stock
  function stockOrder(r) {
    return r.slice().sort(function (a, b) { var x = spRank(a.fund), y = spRank(b.fund); return x !== y ? x - y : (b.value_usd || 0) - (a.value_usd || 0); });
  }

  function stockHtml(s, opts) {
    opts = opts || {};
    var r = stockOrder(rows(s)), only = opts.active, shown = opts.shown || 100;
    if (only) r = r.filter(function (x) { return x.active; });
    var tiles = [["Funds holding it", String(s.funds || 0), usd(s.val) + " worth" + (isNum(s.out) ? " · " + pct(s.out, 1) + " of its shares" : "")],
      ["Active funds, about a month", susd(s.a_net_m1), (s.a_added_m1 || 0) + " adding · " + (s.a_cut_m1 || 0) + " cutting · " + (s.a_funds || 0) + " hold it"],
      ["All funds, last files", susd(s.net), (s.added || 0) + " added · " + (s.cut || 0) + " cut, beyond their own flows"],
      ["All funds, about a month", susd(s.net_m1), "every fund's own decisions, in dollars at today's prices"]];
    var h = '<div class="ws-tiles">' + tiles.map(function (x) { return '<div class="ws-tile"><div class="ws-tl">' + esc(x[0]) + '</div><div class="ws-tv">' + x[1] + '</div><div class="ws-ts">' + esc(x[2]) + "</div></div>"; }).join("") + "</div>";
    h += '<div class="ws-scroll eh-gap"><table class="ws-table"><thead><tr><th class="l">Fund</th><th class="l">Name</th><th class="l">Issuer</th><th>Weight in fund</th><th>Shares</th><th>Value</th><th class="l">Last file</th><th>Its decision</th><th>About a month</th><th>File</th></tr></thead><tbody>';
    r.slice(0, shown).forEach(function (x) {
      h += "<tr><td class=\"l\">" + fundLink(x.fund) + (x.active ? ' <span class="eh-tag">active</span>' : "") + '</td><td class="l eh-name">' + esc(x.name || "") + '</td><td class="l">' + esc(x.issuer || "–") + "</td><td>" + pct(x.weight_pct) +
        "</td><td>" + count(x.shares) + "</td><td>" + usd(x.value_usd) + '</td><td class="l ' + (x.last_kind === "cut" || x.last_kind === "closed" ? "eh-down" : x.last_kind ? "eh-up" : "") + '">' + esc(KIND[x.last_kind] || "–") +
        '</td><td class="' + tone(x.last_decision_usd) + '">' + susd(x.last_decision_usd) + '</td><td class="' + tone(x.month_decision_usd) + '">' + susd(x.month_decision_usd) + "</td><td>" + esc(day(x.fund_as_of)) + "</td></tr>";
    });
    h += "</tbody></table></div>";
    return { html: h, total: r.length, shown: Math.min(shown, r.length) };
  }

  // ------------------------------------------------------------------------------------------------- every fund
  function fundsTable(doc, opts) {
    opts = opts || {};
    var r = rows(doc), q = String(opts.filter || "").trim().toUpperCase(), shown = opts.shown || 100, key = opts.sort, dir = opts.dir || -1;
    if (q) r = r.filter(function (f) { return String(f.t).indexOf(q) >= 0 || String(f.name || "").toUpperCase().indexOf(q) >= 0 || String(f.issuer || "").toUpperCase().indexOf(q) >= 0; });
    if (opts.active) r = r.filter(function (f) { return f.active; });
    if (key) r.sort(function (a, b) { var u = a[key], v = b[key]; if (u == null) return 1; if (v == null) return -1; return (typeof u === "string" ? u.localeCompare(v) : u - v) * dir; });
    else r.sort(function (a, b) { var x = spRank(a.t), y = spRank(b.t); return x !== y ? x - y : (b.aum || 0) - (a.aum || 0); });
    var cols = [["t", "Fund", "l"], ["name", "Name", "l"], ["issuer", "Issuer", "l"], ["aum", "Net assets", ""], ["lines", "Lines", ""], ["top10", "Top 10", ""], ["sector", "Largest sector", "l"],
      ["ovl_spy", "Shared with S&P 500", ""], ["bought", "Bought, last file", ""], ["sold", "Sold, last file", ""], ["m1_bought", "Bought, month", ""], ["m1_sold", "Sold, month", ""], ["as_of", "File", ""]];
    var h = '<table class="ws-table"><thead><tr>' + cols.map(function (c) { return '<th class="' + c[2] + '"><button type="button" class="eh-sort" data-eh-fsort="' + c[0] + '">' + c[1] + (key === c[0] ? (dir < 0 ? " ▼" : " ▲") : "") + "</button></th>"; }).join("") + "</tr></thead><tbody>";
    r.slice(0, shown).forEach(function (f) {
      h += "<tr" + (spRank(f.t) < 99 ? ' class="eh-pin"' : "") + "><td class=\"l\">" + fundLink(f.t) + (f.active ? ' <span class="eh-tag">active</span>' : "") + (f.lev ? ' <span class="eh-tag">leveraged</span>' : "") + '</td><td class="l eh-name">' + esc(f.name || "") + '</td><td class="l">' + esc(f.issuer || "–") +
        "</td><td>" + usd(f.aum) + "</td><td>" + (f.lines || 0).toLocaleString("en-US") + "</td><td>" + pct(f.top10, 1) + '</td><td class="l">' + esc(f.sector || "–") + (isNum(f.sector_pct) ? " " + pct(f.sector_pct, 0) : "") +
        "</td><td>" + pct(f.ovl_spy, 1) + '</td><td class="eh-up">' + usd(f.bought) + '</td><td class="eh-down">' + usd(isNum(f.sold) ? -f.sold : null) + '</td><td class="eh-up">' + usd(f.m1_bought) + '</td><td class="eh-down">' + usd(isNum(f.m1_sold) ? -f.m1_sold : null) + "</td><td>" + esc(day(f.as_of)) + "</td></tr>";
    });
    h += "</tbody></table>";
    return { html: h, total: r.length, shown: Math.min(shown, r.length) };
  }

  // ---------------------------------------------------------------------------------------------------------- mount
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    if (!$("eh-host")) return;
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    var S = { board: "active", win: "last", hold: { shown: 100 }, funds: { shown: 100 }, stockShown: 100, stockActive: false, fund: null, stock: null, fundsDoc: null, stocksDoc: null };

    function drawFund() {
      var f = S.fund;
      if (!f) return;
      $("eh-fund-title").textContent = f.t + " · " + (f.name || "");
      $("eh-fund-tiles").innerHTML = fundTiles(f);
      $("eh-mix").innerHTML = mixSvg(f);
      $("eh-weights").innerHTML = weightsSvg(f);
      $("eh-wins").innerHTML = WINDOWS.map(function (w) { return '<button type="button" class="ws-btn" data-eh-win="' + w[0] + '" aria-pressed="' + (S.win === w[0]) + '">' + w[1] + "</button>"; }).join("");
      $("eh-changes").innerHTML = changesHtml(f, S.win);
      var h = holdingsHtml(f, S.hold);
      $("eh-holdings").innerHTML = h.html;
      $("eh-hold-count").textContent = "showing " + h.shown.toLocaleString("en-US") + " of " + h.total.toLocaleString("en-US") + " lines";
      $("eh-hold-more").hidden = h.shown >= h.total;
      $("eh-overlap").innerHTML = overlapHtml(f);
    }
    function drawStock() {
      var s = S.stock;
      if (!s) return;
      $("eh-stock-title").textContent = s.t + " · " + (s.name || "") + (s.sector ? " · " + s.sector : "");
      var h = stockHtml(s, { shown: S.stockShown, active: S.stockActive });
      $("eh-stock").innerHTML = h.html + '<div class="ws-row eh-gap"><span class="ws-count">showing ' + h.shown + " of " + h.total + " funds</span>" + (h.shown < h.total ? '<button type="button" class="ws-btn" data-eh-stock-more="1">Show 200 more</button>' : "") +
        '<button type="button" class="ws-btn" data-eh-stock-active="1" aria-pressed="' + S.stockActive + '">Active funds only</button></div>';
    }
    function drawFunds() {
      if (!S.fundsDoc) return;
      var h = fundsTable(S.fundsDoc, S.funds);
      $("eh-funds").innerHTML = h.html;
      $("eh-funds-count").textContent = "showing " + h.shown.toLocaleString("en-US") + " of " + h.total.toLocaleString("en-US") + " funds";
      $("eh-funds-more").hidden = h.shown >= h.total;
    }
    function openFund(t) {
      t = String(t || "").toUpperCase();
      $("eh-fund-status").textContent = "Reading " + t + "…";
      return get("data/etf-holdings/f/" + encodeURIComponent(t.replace(/[^A-Z0-9.\-]/g, "_")) + ".json").then(function (f) {
        S.fund = f; S.hold = { shown: 100 }; $("eh-fund-status").textContent = ""; drawFund();
      }).catch(function () { $("eh-fund-status").textContent = "No holdings file for " + t + "."; });
    }
    function openStock(t) {
      t = String(t || "").toUpperCase();
      $("eh-stock-status").textContent = "Reading " + t + "…";
      return get("data/etf-holdings/s/" + encodeURIComponent(t.replace(/[^A-Z0-9.\-]/g, "_")) + ".json").then(function (s) {
        S.stock = s; S.stockShown = 100; $("eh-stock-status").textContent = ""; drawStock();
      }).catch(function () { $("eh-stock-status").textContent = "No fund holds " + t + " in the files read."; });
    }
    function route() {
      var m = /#(f|s)=([A-Za-z0-9.\-_]+)/.exec(win.location.hash || "");
      if (m && m[1] === "s") { openStock(m[2]); $("s-stock").scrollIntoView({ block: "start" }); }
      else if (m) { openFund(m[2]); $("s-fund").scrollIntoView({ block: "start" }); }
    }
    function find(q) {
      q = String(q || "").trim().toUpperCase();
      if (!q) return;
      var isFund = S.fundsDoc && rows(S.fundsDoc).some(function (f) { return f.t === q; });
      win.location.hash = (isFund ? "f=" : "s=") + q;
    }

    get(HEAD).then(function (head) {
      $("eh-status").innerHTML = statusHtml(head);
      var drawBoards = function () {
        var a = S.board === "active";
        $("eh-bought").innerHTML = boardHtml(head[a ? "active_bought" : "all_bought"], S.board, head.boards_window);
        $("eh-sold").innerHTML = boardHtml(head[a ? "active_sold" : "all_sold"], S.board, head.boards_window);
        [].forEach.call(doc.querySelectorAll("[data-eh-board]"), function (b) { b.setAttribute("aria-pressed", String(b.getAttribute("data-eh-board") === S.board)); });
      };
      drawBoards();
      $("eh-new").innerHTML = newHtml(head);
      $("eh-afunds").innerHTML = activeFundsHtml(head);
      $("eh-notes").innerHTML = "<ul class=\"ws-rules\">" + (head.notes || []).map(function (n) { return "<li>" + esc(n) + "</li>"; }).join("") + "</ul>";
      doc.addEventListener("click", function (e) {
        var b = e.target.closest && e.target.closest("[data-eh-board]");
        if (b) { S.board = b.getAttribute("data-eh-board"); drawBoards(); }
      });
    }).catch(function () { $("eh-status").innerHTML = statusHtml(null); });
    get(FUNDS).then(function (d) {
      S.fundsDoc = d; drawFunds();
      var list = $("eh-list");
      if (list) list.innerHTML = rows(d).slice(0, 3000).map(function (f) { return '<option value="' + esc(f.t) + '">' + esc(f.name || "") + "</option>"; }).join("");
    }).catch(function () { $("eh-funds").innerHTML = '<p class="ws-warn">The fund table could not be read.</p>'; });

    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target : null;
      if (!t) return;
      var x;
      if ((x = t.closest("[data-eh-win]"))) { S.win = x.getAttribute("data-eh-win"); drawFund(); }
      else if ((x = t.closest("[data-eh-sort]"))) { var k = x.getAttribute("data-eh-sort"); S.hold.dir = S.hold.sort === k ? -(S.hold.dir || -1) : (k === "ticker" || k === "name" || k === "sector" ? 1 : -1); S.hold.sort = k; drawFund(); }
      else if ((x = t.closest("[data-eh-fsort]"))) { var fk = x.getAttribute("data-eh-fsort"); S.funds.dir = S.funds.sort === fk ? -(S.funds.dir || -1) : (fk === "t" || fk === "name" || fk === "issuer" || fk === "sector" ? 1 : -1); S.funds.sort = fk; drawFunds(); }
      else if ((x = t.closest("[data-eh-stock-more]"))) { S.stockShown += 200; drawStock(); }
      else if ((x = t.closest("[data-eh-stock-active]"))) { S.stockActive = !S.stockActive; drawStock(); }
    });
    $("eh-hold-more").addEventListener("click", function () { S.hold.shown = (S.hold.shown || 100) + 400; drawFund(); });
    $("eh-hold-all").addEventListener("click", function () { S.hold.shown = 1e9; drawFund(); });
    $("eh-hold-filter").addEventListener("input", function (e) { S.hold.filter = e.target.value; S.hold.shown = 100; drawFund(); });
    $("eh-funds-more").addEventListener("click", function () { S.funds.shown += 200; drawFunds(); });
    $("eh-funds-filter").addEventListener("input", function (e) { S.funds.filter = e.target.value; S.funds.shown = 100; drawFunds(); });
    $("eh-funds-active").addEventListener("click", function (e) { S.funds.active = !S.funds.active; e.target.setAttribute("aria-pressed", String(S.funds.active)); drawFunds(); });
    $("eh-find").addEventListener("submit", function (e) { e.preventDefault(); find($("eh-q").value); });
    win.addEventListener("hashchange", route);
    var m0 = /#(f|s)=/.exec(win.location.hash || "");
    if (!m0 || m0[1] !== "f") openFund("SPY");                     // the S&P 500 fund and the largest stock until one is picked
    if (!m0 || m0[1] !== "s") openStock("NVDA");
    if (m0) route();
  }

  return { mount: mount, statusHtml: statusHtml, boardHtml: boardHtml, newHtml: newHtml, activeFundsHtml: activeFundsHtml, fundTiles: fundTiles, mixSvg: mixSvg,
    changesHtml: changesHtml, weightsSvg: weightsSvg, holdingsHtml: holdingsHtml, overlapHtml: overlapHtml, stockHtml: stockHtml, stockOrder: stockOrder, fundsTable: fundsTable,
    usd: usd, rows: rows };
});
