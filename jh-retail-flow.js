/* jh-retail-flow.js - the retail trading page (retail-flow.html).
 *
 * Reads data/retail-flow.json, data/retail-flow/history.json and data/retail-flow/t/<T>.json (justhodl-retail-flow,
 * built from Nasdaq's Retail Trading Activity Tracker) and draws: where retail stands today, every group with the
 * S&P 500 first, a heat map of what retail is buying and selling (sized by retail dollars), where retail is capitulating,
 * chasing, buying the dip or selling into strength, the boards (leaders first), month-by-month history from the record's first day with
 * the change against a year earlier, how concentrated retail money is, retail against smart money, what happened next
 * in the past, and one ticker's own history. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./jh-month-charts.js"));
  else root.JHRetailFlow = factory(root.JHMonthCharts);
})(typeof self !== "undefined" ? self : this, function (MC) {
  "use strict";
  var KEY = "data/retail-flow.json", HIST = "data/retail-flow/history.json", TDIR = "data/retail-flow/t/";
  var BOARD = ["sp500", "all", "stocks", "etf", "etf_stock", "lev", "inv", "crypto", "metals", "etf_bond", "etf_cash"];
  var VIEWS = [["sen", "Net buying"], ["z", "Against its own normal"], ["chg5", "5-day change"], ["surge", "Activity surge"], ["state", "State"], ["sm", "Retail vs smart money"]];
  var LISTS = [["buying", "Buying most"], ["selling", "Selling most"], ["capitulating", "Capitulating"], ["buying_dip", "Buying the dip"], ["chasing", "Chasing"],
    ["selling_rip", "Selling into strength"], ["turning_up", "Turning to buy"], ["turning_down", "Turning to sell"], ["surges", "Activity surges"], ["most_traded", "Most traded"],
    ["retail_heavy", "Retail-heavy names"], ["retail_buys_sm_sells", "Retail buys, smart money sells"], ["retail_sells_sm_buys", "Retail sells, smart money buys"]];
  var EXTREMES = [["capitulating", "Capitulating", "Selling far beyond normal, on heavy activity, into a falling price"],
    ["buying_dip", "Buying the dip", "Buying beyond normal while the price fell 10% or more in a month"],
    ["chasing", "Chasing", "Buying far beyond normal on a surge, after a 20%+ month"],
    ["selling_rip", "Selling into strength", "Selling beyond normal after a 15%+ month"]];
  var GRIDS = [["sen", "Net buying"], ["sen_yoy", "Net buying vs a year ago"], ["share", "Share of retail dollars"], ["share_yoy", "Share vs a year ago"], ["z", "Against its own normal"]];
  var STATE_INK = { CAPITULATING: "#d6452f", SELLING: "#8c3b2e", SELLING_RIP: "#c4703a", NEUTRAL: "#3a3628", BUYING: "#2c7a57", BUYING_DIP: "#38a37f", CHASING: "#d9a326" };
  var MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function fix(v, n) { return isNum(v) ? Math.abs(v).toFixed(n == null ? 1 : n) : "–"; }
  function sgn(v, n, unit) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + fix(v, n) + (unit || "") : "–"; }
  function num(v, n) { return isNum(v) ? (v < 0 ? "−" : "") + fix(v, n) : "–"; }
  function pc(v, n) { return isNum(v) ? num(v * 100, n == null ? 2 : n) + "%" : "–"; }        // a share (0..1) as a percent
  function pcs(v, n) { return isNum(v) ? sgn(v * 100, n == null ? 1 : n, "%") : "–"; }        // a return (0..1) as a signed percent
  function dayName(d) { var x = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(d || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + Number(x[3]) + ", " + x[1] : "–"; }
  function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }

  /* ---------- colour ---------- */
  function mix(a, b, t) {
    var pa = [1, 3, 5].map(function (i) { return parseInt(a.substr(i, 2), 16); }), pb = [1, 3, 5].map(function (i) { return parseInt(b.substr(i, 2), 16); });
    return "#" + pa.map(function (x, i) { var v = Math.round(x + (pb[i] - x) * t); return (v < 16 ? "0" : "") + v.toString(16); }).join("");
  }
  // diverging: red for selling, green for buying, dark brown at zero; scale = the value that reaches full colour
  function heat(v, scale) {
    if (!isNum(v)) return "#1d1b15";
    var t = clamp(Math.abs(v) / (scale || 1), 0, 1);
    return v >= 0 ? mix("#2a2720", "#1f9e6e", t) : mix("#2a2720", "#d6452f", t);
  }
  function surgeInk(v) { return !isNum(v) ? "#1d1b15" : v >= 1 ? mix("#2a2720", "#d9a326", clamp((v - 1) / 1.5, 0, 1)) : mix("#2a2720", "#3987e5", clamp((1 - v) / 0.6, 0, 1)); }
  function smInk(r) {
    if (!isNum(r.sen) || !isNum(r.sm) || Math.abs(r.sen) < 5 || r.sm === 0) return "#2a2720";
    if (r.sen > 0 && r.sm > 0) return "#1f9e6e";
    if (r.sen < 0 && r.sm < 0) return "#d6452f";
    return r.sen > 0 ? "#d9a326" : "#3987e5";
  }
  function smWord(r) {
    if (!isNum(r.sm) || !isNum(r.sen)) return "no smart money read";
    if (r.sm === 0 || Math.abs(r.sen) < 5) return "no clear split";
    if (r.sen > 0 && r.sm > 0) return "both buying";
    if (r.sen < 0 && r.sm < 0) return "both selling";
    return r.sen > 0 ? "retail buys, smart money sells" : "retail sells, smart money buys";
  }
  function tileInk(r, view) {
    if (view === "z") return heat(r.z, 2.5);
    if (view === "chg5") return heat(r.chg5, 25);
    if (view === "surge") return surgeInk(r.surge);
    if (view === "state") return STATE_INK[r.state] || "#2a2720";
    if (view === "sm") return smInk(r);
    return heat(r.sen, 40);
  }

  /* ---------- the document ---------- */
  function rowsOf(D, list) { var c = (D && D.row_cols) || []; return (list || []).map(function (a) { var o = {}; c.forEach(function (k, i) { o[k] = a[i]; }); return o; }); }
  function stateName(D, s) { return ((D && D.state_label) || {})[s] || s || "–"; }
  function live(D) { return !!(D && D.tiles && D.tiles.length && D.status !== "waiting"); }
  // the page's order: the S&P 500 fund first, then the leaders (data/stock-order.json) in their order, then the rest as ranked
  function leadersFirst(rows, mode) {
    if (mode === "rank") return rows.slice();
    var spy = rows.filter(function (r) { return r.t === "SPY"; });
    var lead = rows.filter(function (r) { return r.t !== "SPY" && isNum(r.lead); }).sort(function (a, b) { return a.lead - b.lead; });
    var sp = rows.filter(function (r) { return r.t !== "SPY" && !isNum(r.lead) && r.sp; });
    var rest = rows.filter(function (r) { return r.t !== "SPY" && !isNum(r.lead) && !r.sp; });
    return spy.concat(lead, sp, rest);
  }
  function groupsInOrder(D) {
    var by = {}; (D.groups || []).forEach(function (g) { by[g.key] = g; });
    return BOARD.filter(function (k) { return by[k]; }).map(function (k) { return by[k]; });
  }

  function statusHtml(D) {
    if (!D) return "Reading the document…";
    var src = D.source || {}, link = src.link ? ' <a href="' + esc(src.link) + '" rel="noopener" target="_blank">' + esc(src.name || "Nasdaq") + "</a>" : "";
    if (!live(D)) {
      return "<b>Waiting on Nasdaq.</b> " + esc(D.status_note || "The tracker has not been read yet.") + " Source:" + link + ".";
    }
    var c = D.coverage || {};
    return "<b>Retail on " + esc(dayName(D.as_of)) + "</b> · " + esc(String(c.tickers_today || "–")) + " tickers in the tracker that day · history from " + esc(dayName(c.first_day)) +
      " (" + esc(String(c.days || "–")) + " trading days) · prices through " + esc(dayName(c.prices_through)) + (D.status_note ? " · " + esc(D.status_note) : "") + ". Source:" + link + ", one day behind.";
  }

  function tilesHtml(D) {
    if (!live(D)) return "";
    var h = D.headline || {}, sp = h.sp500 || {}, c = D.concentration || {}, spy = rowsOf(D, h.spy ? [h.spy] : [])[0];
    var tone = function (v) { return !isNum(v) ? "" : v > 0 ? "rf-up" : v < 0 ? "rf-down" : ""; };
    var tiles = [
      ['S&P 500 stocks', '<span class="' + tone(sp.sen) + '">' + sgn(sp.sen, 1) + "</span>", "net buying over 10 days, −100 to +100 · " + sgn(sp.z, 1) + " sd against its year · " + pc(sp.share, 1) + " of retail dollars"],
      ["The S&P 500 fund (SPY)", spy ? '<span class="' + tone(spy.sen) + '">' + sgn(spy.sen, 1) + "</span>" : "–", spy ? stateName(D, spy.state) + " · " + sgn(spy.z, 1) + " sd · " + pc(spy.act20, 2) + " of retail dollars (20 days)" : "not in the tracker today"],
      ["All stocks", '<span class="' + tone(h.stocks_sen) + '">' + esc(h.state || "–") + "</span>", sgn(h.stocks_sen, 1) + " net · " + sgn(h.stocks_z, 1) + " sd against its year · " + pc(h.stocks_buy_share, 0) + " of stock dollars on names retail is buying"],
      ["Capitulating now", '<span class="' + (h.capitulating ? "rf-down" : "") + '">' + esc(String(h.capitulating || 0)) + "</span>", (h.buying_dip || 0) + " buying the dip · " + (h.chasing || 0) + " chasing · " + (h.selling_rip || 0) + " selling into strength"],
      ["Concentration", pc(c.top10, 1), "of retail dollars in the 10 biggest names" + (isNum(c.top10_1y_ago) ? " · " + pc(c.top10_1y_ago, 1) + " a year ago" : "") + " · about " + num(c.eff, 0) + " names' worth of spread"]
    ];
    return tiles.map(function (t) { return '<div class="ws-tile"><div class="ws-tl">' + esc(t[0]) + '</div><div class="ws-tv">' + t[1] + '</div><div class="ws-ts">' + esc(t[2]) + "</div></div>"; }).join("");
  }

  function boardHtml(D) {
    if (!live(D)) return "";
    var gs = groupsInOrder(D);
    var head = "<tr><th class=\"l\">Group</th><th>Share of retail $</th><th>Share vs a year ago</th><th>Net buying</th><th>5-day change</th><th>Against its year</th><th>Year average</th><th>Dollars on buyers</th><th>Names</th></tr>";
    var body = gs.map(function (g) {
      return '<tr' + (g.key === "sp500" ? ' class="rf-pin"' : "") + '><td class="l"><b>' + esc(g.name) + "</b></td><td>" + pc(g.share, 1) + "</td><td>" + (isNum(g.share_yoy) ? sgn(g.share_yoy * 100, 1, " pts") : "–") +
        '</td><td class="rf-cell" style="background:' + heat(g.sen, 40) + '">' + sgn(g.sen, 1) + "</td><td>" + sgn(g.sen_chg5, 1) + '</td><td class="rf-cell" style="background:' + heat(g.z, 2.5) + '">' + sgn(g.z, 1) +
        " sd</td><td>" + sgn(g.sen_avg_1y, 1) + "</td><td>" + pc(g.buy, 0) + "</td><td>" + esc(String(g.names || "–")) + "</td></tr>";
    }).join("");
    return '<table class="ws-table"><thead>' + head + "</thead><tbody>" + body + "</tbody></table>";
  }

  /* ---------- the heat map: a squarified treemap, grouped, S&P 500 first ---------- */
  function squarify(items, x, y, w, h) {
    var list = items.filter(function (d) { return isNum(d.size) && d.size > 0; }).slice().sort(function (a, b) { return b.size - a.size; });
    var total = list.reduce(function (s, d) { return s + d.size; }, 0), out = [];
    if (!total || w <= 0 || h <= 0) return out;
    var scale = (w * h) / total, rest = list.map(function (d) { return { item: d, area: d.size * scale }; });
    function worst(row, side) {
      var s = 0, mx = 0, mn = Infinity;
      row.forEach(function (r) { s += r.area; mx = Math.max(mx, r.area); mn = Math.min(mn, r.area); });
      return Math.max(side * side * mx / (s * s), (s * s) / (side * side * mn));
    }
    function lay(row, rx, ry, rw, rh) {
      var s = row.reduce(function (t, r) { return t + r.area; }, 0);
      if (rw >= rh) {
        var cw = s / rh, cy = ry;
        row.forEach(function (r) { var hh = r.area / cw; out.push({ x: rx, y: cy, w: cw, h: hh, item: r.item }); cy += hh; });
        return [rx + cw, ry, rw - cw, rh];
      }
      var ch = s / rw, cx = rx;
      row.forEach(function (r) { var ww = r.area / ch; out.push({ x: cx, y: ry, w: ww, h: ch, item: r.item }); cx += ww; });
      return [rx, ry + ch, rw, rh - ch];
    }
    var box = [x, y, w, h], row = [];
    while (rest.length) {
      var side = Math.min(box[2], box[3]), next = rest[0];
      if (!row.length || worst(row.concat([next]), side) <= worst(row, side)) { row.push(next); rest.shift(); }
      else { box = lay(row, box[0], box[1], box[2], box[3]); row = []; }
    }
    if (row.length) lay(row, box[0], box[1], box[2], box[3]);
    return out;
  }
  function tileValue(r, view) {
    if (view === "z") return sgn(r.z, 1) + " sd";
    if (view === "chg5") return sgn(r.chg5, 0);
    if (view === "surge") return num(r.surge, 1) + "×";
    if (view === "state") return "";
    if (view === "sm") return smWord(r) === "no clear split" ? "" : smWord(r).split(",")[0];
    return sgn(r.sen, 0);
  }
  function tipOf(D, r) {
    return r.t + (r.n ? " " + r.n : "") + " · " + pc(r.act20, 2) + " of retail dollars (20 days) · net buying " + sgn(r.sen, 1) + " (" + sgn(r.chg5, 1) + " in 5 days) · " +
      sgn(r.z, 1) + " sd against its year · " + stateName(D, r.state) + " · 1 month " + pcs(r.r1m) + " · " + smWord(r);
  }
  function heatMap(D, view, focus) {
    if (!live(D)) return "";
    var rows = rowsOf(D, D.tiles);
    if (focus && focus !== "all") rows = rows.filter(function (r) { return r.g === focus; });
    var order = (D.tile_groups || []).slice(), W = 1000, H = focus && focus !== "all" ? 460 : 620, by = {};
    rows.forEach(function (r) { (by[r.g] = by[r.g] || []).push({ size: r.act20, row: r }); });
    var groups = order.filter(function (g) { return by[g]; }).map(function (g) { return { key: g, size: by[g].reduce(function (s, d) { return s + d.size; }, 0) }; });
    // the S&P 500 block goes top left whatever its size: it is laid out first, on its own strip
    var rects = [], gl = [], first = groups[0] && groups[0].key === "S&P 500" && groups.length > 1 ? groups.shift() : null;
    var total = groups.reduce(function (s, g) { return s + g.size; }, 0) + (first ? first.size : 0), x0 = 0;
    if (first) {
      var fw = Math.max(260, Math.min(W * 0.62, W * first.size / total));
      gl.push({ x: 0, y: 0, w: fw, h: H, item: first });
      x0 = fw;
    }
    gl = gl.concat(squarify(groups, x0, 0, W - x0, H));
    gl.forEach(function (g) { rects = rects.concat(squarify(by[g.item.key], g.x + 1, g.y + 15, g.w - 2, g.h - 16)); });
    var s = '<svg class="rf-tm" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Retail buying and selling heat map" preserveAspectRatio="none">';
    gl.forEach(function (g) {
      s += '<rect x="' + g.x.toFixed(1) + '" y="' + g.y.toFixed(1) + '" width="' + g.w.toFixed(1) + '" height="' + g.h.toFixed(1) + '" fill="#12110c" stroke="#3a3628"></rect>';
      if (g.w > 50) s += '<text class="rf-gl" x="' + (g.x + 4).toFixed(1) + '" y="' + (g.y + 11).toFixed(1) + '">' + esc(g.item.key) + "</text>";
    });
    rects.forEach(function (rc) {
      var r = rc.item.row, big = rc.w > 30 && rc.h > 16, two = rc.w > 44 && rc.h > 30, tip = tipOf(D, r);
      s += '<g class="rf-tile" data-rf-tip="' + esc(tip) + '" data-rf-t="' + esc(r.t) + '"><rect x="' + rc.x.toFixed(1) + '" y="' + rc.y.toFixed(1) + '" width="' + Math.max(0, rc.w - 1).toFixed(1) +
        '" height="' + Math.max(0, rc.h - 1).toFixed(1) + '" fill="' + tileInk(r, view) + '"><title>' + esc(tip) + "</title></rect>";
      if (big) {
        var fs = Math.max(8.5, Math.min(20, Math.min(rc.w / Math.max(3, r.t.length) * 1.5, rc.h / 2.4))), sub = tileValue(r, view);
        s += '<text class="rf-tl" x="' + (rc.x + rc.w / 2).toFixed(1) + '" y="' + (rc.y + rc.h / 2 + (two && sub ? -2 : fs / 3)).toFixed(1) + '" font-size="' + fs.toFixed(1) + '" text-anchor="middle">' + esc(r.t) + "</text>";
        if (two && sub) s += '<text class="rf-ts" x="' + (rc.x + rc.w / 2).toFixed(1) + '" y="' + (rc.y + rc.h / 2 + fs * 0.85).toFixed(1) + '" font-size="' + Math.max(8, fs * 0.6).toFixed(1) + '" text-anchor="middle">' + esc(sub) + "</text>";
      }
      s += "</g>";
    });
    return s + "</svg>";
  }
  function legendHtml(view) {
    var parts = {
      sen: ["Selling (−40 or less)", "Buying (+40 or more)"], z: ["Selling far beyond its normal", "Buying far beyond its normal"], chg5: ["Turning to sell", "Turning to buy"],
      surge: ["Quieter than usual", "Much busier than usual"]
    }[view];
    if (view === "state") return '<div class="rf-legend">' + ["CAPITULATING", "SELLING_RIP", "SELLING", "NEUTRAL", "BUYING", "BUYING_DIP", "CHASING"].map(function (k) {
      return '<span><i style="background:' + STATE_INK[k] + '"></i>' + esc({ CAPITULATING: "Capitulating", SELLING_RIP: "Selling into strength", SELLING: "Selling", NEUTRAL: "Even", BUYING: "Buying", BUYING_DIP: "Buying the dip", CHASING: "Chasing" }[k]) + "</span>";
    }).join("") + "</div>";
    if (view === "sm") return '<div class="rf-legend"><span><i style="background:#1f9e6e"></i>Both buying</span><span><i style="background:#d6452f"></i>Both selling</span><span><i style="background:#d9a326"></i>Retail buys, smart money sells</span><span><i style="background:#3987e5"></i>Retail sells, smart money buys</span><span><i style="background:#2a2720"></i>No clear split or no smart money read</span></div>';
    return '<div class="rf-legend"><span>' + esc(parts[0]) + '</span><i class="rf-bar' + (view === "surge" ? " rf-bar-surge" : "") + '"></i><span>' + esc(parts[1]) + "</span></div>";
  }

  /* ---------- the boards ---------- */
  function listTable(D, key, mode, limit) {
    var rows = leadersFirst(rowsOf(D, (D.lists || {})[key]), mode).slice(0, limit || 40);
    if (!rows.length) return '<p class="ws-note">No names in this group today.</p>';
    var head = '<tr><th class="l">Ticker</th><th class="l">Name</th><th class="l">Group</th><th>Retail $ share (20d)</th><th>Net buying</th><th>5-day change</th><th>Against its year</th><th>Activity vs usual</th><th class="l">State</th><th>1 month</th><th>3 months</th><th>From 3-month high</th><th>Retail intensity</th><th class="l">Smart money</th></tr>';
    var body = rows.map(function (r) {
      return '<tr' + (r.t === "SPY" ? ' class="rf-pin"' : "") + '><td class="l"><button type="button" class="rf-t" data-rf-t="' + esc(r.t) + '">' + esc(r.t) + "</button>" + (r.sp ? ' <span class="rf-tag">S&amp;P</span>' : "") + (isNum(r.lead) ? ' <span class="rf-tag">leader</span>' : "") +
        '</td><td class="l rf-n">' + esc(r.n || "") + '</td><td class="l">' + esc(r.sub || r.g || "") + "</td><td>" + pc(r.act20, 2) + '</td><td class="rf-cell" style="background:' + heat(r.sen, 40) + '">' + sgn(r.sen, 1) + "</td><td>" + sgn(r.chg5, 1) +
        '</td><td class="rf-cell" style="background:' + heat(r.z, 2.5) + '">' + sgn(r.z, 1) + "</td><td>" + num(r.surge, 2) + '×</td><td class="l"><span class="rf-state" style="border-color:' + (STATE_INK[r.state] || "#3a3628") + '">' + esc(stateName(D, r.state)) +
        "</span></td><td>" + pcs(r.r1m) + "</td><td>" + pcs(r.r3m) + "</td><td>" + pcs(r.off3m) + "</td><td>" + num(r.intensity, 2) + '×</td><td class="l">' + (isNum(r.sm) ? esc((r.sm_verdict || "") + " " + sgn(r.sm, 0)) : "–") + "</td></tr>";
    }).join("");
    return '<table class="ws-table"><thead>' + head + "</thead><tbody>" + body + "</tbody></table>";
  }
  function listTabs(D, on) {
    return LISTS.map(function (l) {
      var n = ((D.lists || {})[l[0]] || []).length;
      return '<button type="button" class="ws-btn" data-rf-list="' + l[0] + '" aria-pressed="' + (l[0] === on ? "true" : "false") + '">' + esc(l[1]) + ' <span class="rf-ct">' + n + "</span></button>";
    }).join("");
  }
  function extremesHtml(D) {
    if (!live(D)) return "";
    return EXTREMES.map(function (e) {
      var rows = leadersFirst(rowsOf(D, (D.lists || {})[e[0]]), "lead").slice(0, 12);
      return '<div class="ws-chartwrap"><h3 class="ws-h4" style="border-left:3px solid ' + STATE_INK[e[0].toUpperCase()] + ';padding-left:7px">' + esc(e[1]) + " · " + ((D.lists || {})[e[0]] || []).length + '</h3><p class="ws-ts">' + esc(e[2]) + ".</p>" +
        (rows.length ? '<table class="ws-table"><tbody>' + rows.map(function (r) {
          return '<tr><td class="l"><button type="button" class="rf-t" data-rf-t="' + esc(r.t) + '">' + esc(r.t) + '</button></td><td class="l rf-n">' + esc(r.n || r.sub || "") + "</td><td>" + sgn(r.sen, 0) + "</td><td>" + sgn(r.z, 1) + " sd</td><td>" + pcs(r.r1m) + "</td></tr>";
        }).join("") + "</tbody></table>" : '<p class="ws-note">None today.</p>') + "</div>";
    }).join("");
  }
  function stateBar(D) {
    var c = D.state_counts || {}, total = 0, keys = ["CAPITULATING", "SELLING_RIP", "SELLING", "NEUTRAL", "BUYING", "BUYING_DIP", "CHASING"];
    keys.forEach(function (k) { total += c[k] || 0; });
    if (!total) return "";
    return '<div class="rf-statebar">' + keys.filter(function (k) { return c[k]; }).map(function (k) {
      return '<i style="background:' + STATE_INK[k] + ";flex:" + c[k] + '" title="' + esc(stateName(D, k) + ": " + c[k]) + '"></i>';
    }).join("") + '</div><p class="ws-fine">' + keys.filter(function (k) { return c[k]; }).map(function (k) { return esc(stateName(D, k)) + " " + c[k]; }).join(" · ") + " of the " + total + " names retail trades most.</p>";
  }

  /* ---------- history: monthly rows built from the weekly history ---------- */
  function monthly(weeks, cols) {
    var by = {}, order = [];
    weeks.forEach(function (w, i) {
      var m = String(w).slice(0, 7);
      if (!by[m]) { by[m] = { m: m, _n: {} }; order.push(m); }
      Object.keys(cols).forEach(function (k) {
        var v = cols[k][i];
        if (isNum(v)) { by[m][k] = (by[m][k] || 0) + v; by[m]._n[k] = (by[m]._n[k] || 0) + 1; }
      });
    });
    return order.map(function (m) { var o = { m: m }; Object.keys(by[m]._n).forEach(function (k) { o[k] = by[m][k] / by[m]._n[k]; }); return o; });
  }
  function groupRows(H, key) {
    var g = H && H.groups ? H.groups[key] : null;
    if (!g) return [];
    var pct = function (a) { return (a || []).map(function (v) { return isNum(v) ? v * 100 : null; }); };
    return monthly(H.weeks || [], { sen: g.sen, sen_yoy: g.sen_yoy, share: pct(g.share), share_yoy: pct(g.share_yoy), z: g.z, buy: pct(g.buy) });
  }
  function concRows(H) {
    var c = (H && H.conc) || {}, pct = function (a) { return (a || []).map(function (v) { return isNum(v) ? v * 100 : null; }); };
    return monthly(H.weeks || [], { top10: pct(c.top10), top10_yoy: pct(c.top10_yoy), top50: pct(c.top50) });
  }
  function gridScale(kind) { return { sen: 40, sen_yoy: 30, share: null, share_yoy: 5, z: 2.5 }[kind]; }
  function historyGrid(D, H, kind, span) {
    if (!H || !H.weeks || !H.weeks.length) return '<p class="ws-note">The history fills in as the tracker loads.</p>';
    var keys = BOARD.filter(function (k) { return H.groups && H.groups[k]; });
    var rowsBy = {}; keys.forEach(function (k) { rowsBy[k] = groupRows(H, k); });
    var months = rowsBy[keys[0]].map(function (r) { return r.m; });
    var keep = span === "all" ? months.length : Math.min(months.length, Number(span) * 12);
    months = months.slice(months.length - keep);
    var cw = Math.max(4, Math.min(22, Math.floor(900 / Math.max(1, months.length)))), lw = 190, W = lw + cw * months.length + 6, rh = 22, Hh = 24 + rh * keys.length;
    var s = '<svg class="rf-grid" viewBox="0 0 ' + W + " " + Hh + '" style="min-width:' + Math.min(W, 640) + 'px" role="img" aria-label="Retail by group, month by month">';
    months.forEach(function (m, i) { if (/-01$/.test(m) && (cw >= 6 || Number(m.slice(0, 4)) % 2 === 0)) s += '<text class="rf-ax" x="' + (lw + i * cw) + '" y="12">' + m.slice(0, 4) + "</text>"; });
    keys.forEach(function (k, j) {
      var y = 18 + j * rh, rows = rowsBy[k].slice(rowsBy[k].length - keep), name = (H.groups[k] || {}).name || k;
      s += '<text class="rf-gn" x="0" y="' + (y + 15) + '">' + esc(name) + "</text>";
      var shareMax = 0;
      if (kind === "share") rows.forEach(function (r) { if (isNum(r.share)) shareMax = Math.max(shareMax, r.share); });
      rows.forEach(function (r, i) {
        var v = r[kind], ink = kind === "share" ? (isNum(v) && shareMax ? mix("#2a2720", "#d9a326", clamp(v / shareMax, 0, 1)) : "#1d1b15") : heat(v, gridScale(kind));
        var label = kind === "share" || kind === "share_yoy" ? (kind === "share" ? num(v, 1) + "%" : sgn(v, 1, " pts")) : kind === "z" ? sgn(v, 1) + " sd" : sgn(v, 1);
        s += '<rect x="' + (lw + i * cw) + '" y="' + y + '" width="' + (cw - 1) + '" height="' + (rh - 2) + '" fill="' + ink + '"><title>' + esc(name + " · " + monthName(r.m) + ": " + label) + "</title></rect>";
      });
    });
    return s + "</svg>";
  }
  function monthName(m) { var x = /^(\d{4})-(\d{2})/.exec(String(m || "")); return x ? MONTHS[Number(x[2]) - 1] + " " + x[1] : "–"; }

  function concHtml(D) {
    if (!live(D)) return "";
    var c = D.concentration || {};
    var names = (c.top_names || []).map(function (p, i) {
      return '<tr><td class="l">' + (i + 1) + '</td><td class="l"><button type="button" class="rf-t" data-rf-t="' + esc(p[0]) + '">' + esc(p[0]) + '</button></td><td class="rf-barcell"><i class="rf-hbar" style="width:' + clamp((p[1] / ((c.top_names[0] || [0, 1])[1] || 1)) * 100, 2, 100).toFixed(0) + '%"></i></td><td>' + pc(p[1], 2) + "</td></tr>";
    }).join("");
    return '<div class="ws-tiles"><div class="ws-tile"><div class="ws-tl">Top 10 names</div><div class="ws-tv">' + pc(c.top10, 1) + '</div><div class="ws-ts">of all retail dollars' + (isNum(c.top10_1y_ago) ? "; " + pc(c.top10_1y_ago, 1) + " a year ago (" + sgn((c.top10 - c.top10_1y_ago) * 100, 1, " pts") + ")" : "") + '</div></div>' +
      '<div class="ws-tile"><div class="ws-tl">Top 50 names</div><div class="ws-tv">' + pc(c.top50, 1) + '</div><div class="ws-ts">of all retail dollars</div></div>' +
      '<div class="ws-tile"><div class="ws-tl">Spread</div><div class="ws-tv">' + num(c.eff, 0) + '</div><div class="ws-ts">retail money is as spread out as if it sat in this many equal names</div></div></div>' +
      '<div class="ws-scroll rf-gap"><table class="ws-table"><thead><tr><th class="l">#</th><th class="l">Ticker</th><th class="l">Share of retail dollars today</th><th></th></tr></thead><tbody>' + names + "</tbody></table></div>";
  }
  function sectorsHtml(D) {
    var rows = (D && D.sectors) || [];
    if (!rows.length) return "";
    return '<table class="ws-table"><thead><tr><th class="l">Sector (stocks)</th><th>Share of retail $</th><th>Net buying</th><th>Against its year</th><th>Dollars on buyers</th><th>Names</th></tr></thead><tbody>' + rows.map(function (r) {
      return '<tr><td class="l">' + esc(r.sec) + "</td><td>" + pc(r.share, 1) + '</td><td class="rf-cell" style="background:' + heat(r.sen, 40) + '">' + sgn(r.sen, 1) + '</td><td class="rf-cell" style="background:' + heat(r.z, 2.5) + '">' + sgn(r.z, 1) + " sd</td><td>" + pc(r.buy, 0) + "</td><td>" + r.names + "</td></tr>";
    }).join("") + "</tbody></table>";
  }

  /* ---------- what happened next ---------- */
  function statCell(s) { return s && s.n ? sgn(s.median, 1, "%") + ' <span class="rf-dim">' + num(s.up, 0) + "% up · " + s.n + "</span>" : '<span class="rf-dim">–</span>'; }
  function researchHtml(D) {
    var R = (D && D.research) || {}, m = R.market || {}, out = "";
    [["stocks", "Stocks"], ["crypto", "Crypto"], ["metals", "Metals"]].forEach(function (k) {
      var x = m[k[0]];
      if (!x || !x.buckets) return;
      out += '<div class="ws-chartwrap"><h3 class="ws-h4">' + esc(k[1]) + ": retail's week, then " + esc(x.against || "") + '</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Retail that week, against its year</th><th>1 month later</th><th>3 months later</th><th>1 year later</th></tr></thead><tbody>' +
        x.buckets.map(function (b) { return '<tr><td class="l">' + esc(b.bucket) + "</td><td>" + statCell(b["1 month"]) + "</td><td>" + statCell(b["3 months"]) + "</td><td>" + statCell(b["1 year"]) + "</td></tr>"; }).join("") +
        '<tr class="ws-total"><td class="l">Every week</td><td>' + statCell((x.all_weeks || {})["1 month"]) + "</td><td>" + statCell((x.all_weeks || {})["3 months"]) + "</td><td>" + statCell((x.all_weeks || {})["1 year"]) + "</td></tr></tbody></table></div></div>";
    });
    var e = R.events;
    if (e && e.states) {
      out += '<div class="ws-chartwrap ws-wide"><h3 class="ws-h4">Single names: after a state first shows, against the S&amp;P 500 (SPY)</h3><div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">State</th><th>5 days</th><th>20 days</th><th>60 days</th></tr></thead><tbody>' +
        ["CAPITULATING", "BUYING_DIP", "CHASING", "SELLING_RIP"].map(function (k) { var s = e.states[k] || {}; return '<tr><td class="l">' + esc(stateName(D, k)) + "</td><td>" + statCell(s["5d"]) + "</td><td>" + statCell(s["20d"]) + "</td><td>" + statCell(s["60d"]) + "</td></tr>"; }).join("") +
        '<tr class="ws-total"><td class="l">Any day (same names)</td><td>' + statCell((e.all_days || {})["5d"]) + "</td><td>" + statCell((e.all_days || {})["20d"]) + "</td><td>" + statCell((e.all_days || {})["60d"]) + "</td></tr></tbody></table></div>" +
        '<p class="ws-fine">' + esc(e.note || "") + " Since " + esc(dayName(e.from)) + ", " + esc(String(e.tickers || "–")) + " names. Each cell: median return beyond the benchmark, share of cases that beat it, and how many cases.</p></div>";
    }
    return out || '<p class="ws-note">The test runs once enough history has loaded.</p>';
  }
  function rulesHtml(D) {
    var r = (D && D.rules) || {}, src = (D && D.source) || {};
    var items = ["<li><b>Share of retail dollars</b>: " + esc(r.retail_share || "") + "</li>", "<li><b>Net buying</b>: " + esc(r.net_buying || "") + "</li>",
      "<li><b>Against its year</b>: " + esc(r.z || "") + "</li>", "<li><b>Activity vs usual</b>: " + esc(r.surge || "") + "</li>", "<li><b>Retail intensity</b>: " + esc(r.intensity || "") + "</li>",
      "<li><b>Groups</b>: " + esc(r.groups || "") + "</li>"];
    return '<ul class="ws-rules">' + items.join("") + '</ul><pre class="rf-pre">' + esc(r.states || "") + "</pre>" +
      '<p class="ws-credit">Source: <a href="' + esc(src.link || "https://data.nasdaq.com/databases/RTAT") + '" rel="noopener" target="_blank">' + esc(src.name || "Nasdaq Retail Trading Activity Tracker") + "</a>, " + esc(src.publisher || "Nasdaq Data Link") + ". " + esc(src.note || "") + "</p>";
  }

  /* ---------- one ticker ---------- */
  function tickerRows(T) {
    return monthly((T && T.weeks) || [], { sen: T.sen, sen_yoy: T.sen_yoy, act: T.act_pct });
  }
  function tickerHtml(D, T) {
    if (!T || !T.read) return '<p class="ws-note">Pick a name in the heat map or a board, or type a ticker.</p>';
    var r = T.read;
    var cells = [["State", esc(T.state_label || stateName(D, r.state))], ["Net buying", sgn(r.sen, 1) + " (" + sgn(r.chg5, 1) + " in 5 days)"], ["Against its year", sgn(r.z, 1) + " sd · higher than " + num(isNum(r.pct) ? r.pct * 100 : null, 0) + "% of its last 2 years"],
      ["Share of retail dollars", pc(r.act20, 2) + " (20 days) · " + pc(r.act252, 2) + " a year"], ["Activity vs usual", num(r.surge, 2) + "×"], ["Streak", isNum(r.streak) ? Math.abs(r.streak) + " days of " + (r.streak > 0 ? "buying" : "selling") : "–"],
      ["Price", "1 day " + pcs(r.r1d) + " · 1 month " + pcs(r.r1m) + " · 3 months " + pcs(r.r3m) + " · from 3-month high " + pcs(r.off3m)]];
    return '<div class="ws-tiles">' + cells.map(function (c) { return '<div class="ws-tile"><div class="ws-tl">' + esc(c[0]) + '</div><div class="ws-ts rf-big">' + c[1] + "</div></div>"; }).join("") + "</div>";
  }

  function hashTicker(h) { var x = /(?:^|[#&])t=([A-Za-z0-9.\-]{1,12})/.exec(String(h || "")); return x ? x[1].toUpperCase() : null; }

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, T = null, view = "sen", focus = "all", list = "buying", mode = "lead", grid = "sen", gspan = "all", span = "all", pick = "stocks", specs = {};
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function set(id, html) { var el = $(id); if (el) el.innerHTML = html; }
    function wide(el) { return Math.floor((el && el.clientWidth) || 640); }
    function press(attr, val) { Array.prototype.forEach.call(doc.querySelectorAll("[" + attr + "]"), function (b) { b.setAttribute("aria-pressed", b.getAttribute(attr) === val ? "true" : "false"); }); }
    function rowsFor(id) {
      if (id === "conc") return concRows(H);
      if (id === "tk") return tickerRows(T || {});
      return groupRows(H, pick);
    }
    function charts() {
      if (!MC || !H) return;
      var name = ((H.groups || {})[pick] || {}).name || pick;
      specs.sen = { title: name + ": net buying", series: [["sen", "Net buying"], ["sen_yoy", "Change vs a year ago"]], zero: true, digits: 1 };
      specs.share = { title: name + ": share of retail dollars", series: [["share", "Share of retail dollars"], ["share_yoy", "Change vs a year ago (pts)"]], zero: true, digits: 2, unit: "pc" };
      specs.conc = { title: "Concentration", series: [["top10", "Top 10 names"], ["top50", "Top 50 names"], ["top10_yoy", "Top 10 vs a year ago (pts)"]], zero: true, digits: 1, unit: "pc" };
      ["sen", "share", "conc"].forEach(function (id) {
        var el = $("rf-chart-" + id);
        if (el) el.innerHTML = MC.lineSvg(id, rowsFor(id), specs[id], span, wide(el)) || '<p class="ws-note">The history fills in as the tracker loads.</p>';
      });
      set("rf-chart-sen-title", esc(name) + ": net buying, month by month");
      set("rf-chart-share-title", esc(name) + ": share of retail dollars");
      if (T) {
        specs.tk = { title: T.t, series: [["sen", "Net buying"], ["sen_yoy", "Change vs a year ago"], ["act", "Share of retail dollars (%)"]], zero: true, digits: 1 };
        var el = $("rf-chart-tk");
        if (el) el.innerHTML = MC.lineSvg("tk", rowsFor("tk"), specs.tk, span, wide(el)) || "";
      }
    }
    function drawMap() { set("rf-map", heatMap(D, view, focus)); set("rf-legend", legendHtml(view)); press("data-rf-view", view); press("data-rf-focus", focus); }
    function drawList() { set("rf-list-tabs", listTabs(D, list)); set("rf-list", listTable(D, list, mode)); press("data-rf-mode", mode); }
    function drawGrid() { set("rf-hgrid", historyGrid(D, H, grid, gspan)); press("data-rf-grid", grid); press("data-rf-gspan", gspan); }
    function draw() {
      set("rf-status", statusHtml(D));
      var since = (D && D.coverage && D.coverage.first_day) ? "since " + dayName(D.coverage.first_day) : "since the record began";
      Array.prototype.forEach.call(doc.querySelectorAll("[data-rf-since]"), function (s) { s.textContent = since; });
      var on = live(D);
      Array.prototype.forEach.call(doc.querySelectorAll("[data-rf-live]"), function (s) { s.hidden = !on; });
      var w = $("rf-waiting"); if (w) w.hidden = on;
      if (!on) return;
      set("rf-tiles", tilesHtml(D));
      set("rf-board", boardHtml(D));
      drawMap();
      set("rf-extremes", extremesHtml(D));
      set("rf-states", stateBar(D));
      drawList();
      set("rf-conc", concHtml(D));
      set("rf-sectors", sectorsHtml(D));
      set("rf-research", researchHtml(D));
      set("rf-rules", rulesHtml(D));
      var sel = $("rf-pick");
      if (sel) sel.innerHTML = groupsInOrder(D).map(function (g) { return '<option value="' + g.key + '"' + (g.key === pick ? " selected" : "") + ">" + esc(g.name) + "</option>"; }).join("");
    }
    function openTicker(t, scroll) {
      if (!t) return;
      t = String(t).toUpperCase().replace(/[^A-Z0-9.\-]/g, "").slice(0, 12);
      set("rf-tk-title", esc(t));
      set("rf-tk", '<p class="ws-note">Reading ' + esc(t) + "…</p>");
      var inp = $("rf-tk-input"); if (inp) inp.value = t;
      return get(TDIR + t + ".json").then(function (x) { T = x; set("rf-tk", tickerHtml(D, T)); charts(); })
        .catch(function () { T = null; set("rf-tk", '<p class="ws-note">' + esc(t) + " is not among the names retail trades most, so it has no page of its own here.</p>"); set("rf-chart-tk", ""); })
        .then(function () { var sec = $("s-ticker"); if (scroll && sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth", block: "start" }); });
    }
    if (MC) {
      MC.style(doc);
      MC.wire(win, function (id) { return H ? MC.chartData(rowsFor(id), specs[id], span) : null; }, function (s) { span = s; charts(); });
    }
    var again = null;
    win.addEventListener("resize", function () { if (!D) return; win.clearTimeout(again); again = win.setTimeout(charts, 150); });
    doc.addEventListener("change", function (ev) { if (ev.target && ev.target.id === "rf-pick") { pick = ev.target.value; charts(); } });
    doc.addEventListener("submit", function (ev) { if (ev.target && ev.target.id === "rf-tk-form") { ev.preventDefault(); var v = ($("rf-tk-input") || {}).value; if (v) win.location.hash = "t=" + v.trim().toUpperCase(); } });
    doc.addEventListener("click", function (ev) {
      var b = ev.target && ev.target.closest ? ev.target.closest("[data-rf-view],[data-rf-focus],[data-rf-list],[data-rf-mode],[data-rf-grid],[data-rf-gspan],[data-rf-t]") : null;
      if (!b || !D) return;
      if (b.hasAttribute("data-rf-view")) { view = b.getAttribute("data-rf-view"); drawMap(); }
      else if (b.hasAttribute("data-rf-focus")) { focus = b.getAttribute("data-rf-focus"); drawMap(); }
      else if (b.hasAttribute("data-rf-list")) { list = b.getAttribute("data-rf-list"); drawList(); }
      else if (b.hasAttribute("data-rf-mode")) { mode = b.getAttribute("data-rf-mode"); drawList(); }
      else if (b.hasAttribute("data-rf-grid")) { grid = b.getAttribute("data-rf-grid"); drawGrid(); }
      else if (b.hasAttribute("data-rf-gspan")) { gspan = b.getAttribute("data-rf-gspan"); drawGrid(); }
      else if (b.hasAttribute("data-rf-t")) { win.location.hash = "t=" + b.getAttribute("data-rf-t"); }
    });
    doc.addEventListener("mousemove", function (ev) {
      var g = ev.target && ev.target.closest ? ev.target.closest("[data-rf-tip]") : null, tip = $("rf-tip");
      if (g && tip) tip.textContent = g.getAttribute("data-rf-tip");
    });
    win.addEventListener("hashchange", function () { var t = hashTicker(win.location.hash); if (t) openTicker(t, true); });
    return get(KEY).then(function (d) {
      D = d; draw();
      if (!live(D)) return d;
      var first = hashTicker(win.location.hash);
      return get(HIST).then(function (h) { H = h; drawGrid(); charts(); }).catch(function () { drawGrid(); })
        .then(function () { return openTicker(first || "SPY", !!first); }).then(function () { return d; });
    }).catch(function (e) {
      set("rf-status", "<b>The reading could not be read</b> (" + esc(e && e.message) + "). The engine writes it once a day.");
    });
  }

  return { KEY: KEY, HIST: HIST, TDIR: TDIR, BOARD: BOARD, VIEWS: VIEWS, LISTS: LISTS, EXTREMES: EXTREMES, GRIDS: GRIDS, rowsOf: rowsOf, live: live, leadersFirst: leadersFirst,
    groupsInOrder: groupsInOrder, statusHtml: statusHtml, tilesHtml: tilesHtml, boardHtml: boardHtml, heatMap: heatMap, legendHtml: legendHtml, listTable: listTable, listTabs: listTabs,
    extremesHtml: extremesHtml, stateBar: stateBar, monthly: monthly, groupRows: groupRows, concRows: concRows, historyGrid: historyGrid, concHtml: concHtml, sectorsHtml: sectorsHtml,
    researchHtml: researchHtml, rulesHtml: rulesHtml, tickerRows: tickerRows, tickerHtml: tickerHtml, hashTicker: hashTicker, heat: heat, mount: mount };
});
