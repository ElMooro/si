/* jh-theme-heat.js 1.1.0 - the hottest themes desk (/theme-heat.html).
 * Khalid, 2026-12-21: "pick the hottest theme and etf thats gaining momentum and atrraction and huge etf inflows ... a hearmap
 * that would rank the etfs and stocks based on that".
 * Reads data/theme-heat.json, /history.json, /etfs.json and /stocks.json (justhodl-theme-heat). S&P 500 first in every list,
 * hottest next; every chart has a change-on-a-year view and history from 1996.
 * 1.1.0 (2026-12-30): a press on a theme tile opens its winners and losers over the map (jh-theme-moves.js) and still fills section 4; tile
 * names wrap instead of being cut; the colour key is drawn with the tiles' own colours. */
(function (root) {
  "use strict";
  var VERSION = "1.1.0";
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/'/g, "&#39;").replace(/"/g, "&quot;"); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pct(x, d) { if (!num(x)) return "&ndash;"; if (x > 500) return ">+500%"; d = d == null ? 1 : d; return (x > 0 ? "+" : x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(d) + "%"; }
  function pts(x) { if (!num(x)) return "&ndash;"; return (x > 0 ? "+" : x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(1); }
  function usd(x) {
    if (!num(x)) return "&ndash;";
    var a = Math.abs(x), s = x < 0 ? "\u2212$" : (x > 0 ? "+$" : "$");
    if (a >= 1e12) return s + (a / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return s + (a / 1e9).toFixed(2) + "B";
    if (a >= 1e6) return s + (a / 1e6).toFixed(1) + "M";
    if (a >= 1e3) return s + (a / 1e3).toFixed(0) + "K";
    return s + a.toFixed(0);
  }
  function size(x) { if (!num(x)) return "&ndash;"; return usd(x).replace("+", ""); }
  function cls(x) { return !num(x) ? "" : x > 0 ? "pos" : x < 0 ? "neg" : ""; }
  function heatColor(h) {
    if (!num(h)) return "#1a1a1a";
    var t = Math.max(0, Math.min(1, h / 100));
    // red (cold) -> dark grey (neutral) -> green (hot)
    var r, g, b;
    if (t < 0.5) { var k = t / 0.5; r = Math.round(185 + (38 - 185) * k); g = Math.round(28 + (38 - 28) * k); b = Math.round(28 + (38 - 28) * k); }
    else { var q = (t - 0.5) / 0.5; r = Math.round(38 + (22 - 38) * q); g = Math.round(38 + (163 - 38) * q); b = Math.round(38 + (74 - 38) * q); }
    return "rgb(" + r + "," + g + "," + b + ")";
  }
  function divColor(x, span) {
    if (!num(x)) return "#1a1a1a";
    return heatColor(50 + 50 * Math.max(-1, Math.min(1, x / span)));
  }
  function get(o, path) { var p = path.split("."); for (var i = 0; i < p.length; i++) { if (o == null) return null; o = o[p[i]]; } return o; }
  function sortRows(rows, key, dir) {
    var m = dir === "asc" ? 1 : -1;
    return rows.slice().sort(function (a, b) {
      var x = get(a, key), y = get(b, key);
      if (typeof x === "string" || typeof y === "string") return m * String(x || "").localeCompare(String(y || ""));
      if (!num(x) && !num(y)) return 0; if (!num(x)) return 1; if (!num(y)) return -1;
      return m * (x - y);
    });
  }
  function stateBadge(s) {
    if (!s) return "";
    var c = /hot/.test(s) ? "hot" : /warm|turning/.test(s) ? "warm" : /cool|cold/.test(s) ? "cold" : "neu";
    return "<span class='th-st " + c + "'>" + esc(s) + "</span>";
  }

  /* ---------------- squarified treemap ---------------- */
  function squarify(items, x, y, w, h) {
    // items: [{v:size>0, ...}] sorted desc; returns [{item, x, y, w, h}]
    var out = [], rest = items.filter(function (i) { return i.v > 0; }), total = rest.reduce(function (s, i) { return s + i.v; }, 0);
    if (!total) return out;
    var scale = (w * h) / total;
    rest = rest.map(function (i) { return { it: i, a: i.v * scale }; });
    function worst(row, side) {
      var s = 0, mx = 0, mn = Infinity; row.forEach(function (r) { s += r.a; mx = Math.max(mx, r.a); mn = Math.min(mn, r.a); });
      return Math.max(side * side * mx / (s * s), (s * s) / (side * side * mn));
    }
    function layout(row, rx, ry, rw, rh) {
      var s = row.reduce(function (a, r) { return a + r.a; }, 0);
      if (rw >= rh) { var cw = s / rh, cy = ry; row.forEach(function (r) { var hh = r.a / cw; out.push({ item: r.it, x: rx, y: cy, w: cw, h: hh }); cy += hh; }); return [rx + cw, ry, rw - cw, rh]; }
      var ch = s / rw, cx = rx; row.forEach(function (r) { var ww = r.a / ch; out.push({ item: r.it, x: cx, y: ry, w: ww, h: ch }); cx += ww; }); return [rx, ry + ch, rw, rh - ch];
    }
    var row = [], box = [x, y, w, h];
    while (rest.length) {
      var side = Math.min(box[2], box[3]), c = rest[0];
      if (!row.length || worst(row.concat([c]), side) <= worst(row, side)) { row.push(c); rest.shift(); }
      else { box = layout(row, box[0], box[1], box[2], box[3]); row = []; }
    }
    if (row.length) layout(row, box[0], box[1], box[2], box[3]);
    return out;
  }

  var MODES = {
    heat: { label: "Heat", val: function (r) { return r.heat; }, color: function (v) { return heatColor(v); }, fmt: function (v) { return num(v) ? v.toFixed(0) : "&ndash;"; } },
    momentum: { label: "Momentum", val: function (r) { return get(r, "pillars.momentum"); }, color: function (v) { return heatColor(v); }, fmt: function (v) { return num(v) ? v.toFixed(0) : "&ndash;"; } },
    attention: { label: "Attention", val: function (r) { return get(r, "pillars.attention"); }, color: function (v) { return heatColor(v); }, fmt: function (v) { return num(v) ? v.toFixed(0) : "&ndash;"; } },
    inflows: { label: "Inflows", val: function (r) { return get(r, "pillars.inflows"); }, color: function (v) { return heatColor(v); }, fmt: function (v) { return num(v) ? v.toFixed(0) : "&ndash;"; } },
    change: { label: "Heat change, 1 month", val: function (r) { return r.heat_change; }, color: function (v) { return divColor(v, 30); }, fmt: pts },
    year: { label: "Return on a year vs S&P 500", val: function (r) { return num(get(r, "ret.12m")) && num(r._spx12) ? (1 + r.ret["12m"] / 100) / (1 + r._spx12 / 100) * 100 - 100 : null; }, color: function (v) { return divColor(v, 40); }, fmt: function (v) { return pct(v, 0); } }
  };

  // the biggest type and the lines a name needs to stand whole in a tile (no word broken); the figure under it only where both fit.
  // A tile too small for "Drones and modern warfare" says "Drones": its press and its tooltip carry the whole name.
  function fitText(text, w, h, min) {
    var words = String(text || "").split(/\s+/), longest = Math.max.apply(null, words.map(function (x) { return x.length; }));
    for (var fs = w > 150 && h > 70 ? 13 : 11; fs >= min; fs--) {
      var per = Math.floor((w - 13) / (fs * 0.61)), lh = fs * 1.2, lines = 1, at = 0;
      if (per < longest) continue;
      words.forEach(function (x) { if (at && at + 1 + x.length > per) { lines++; at = 0; } at += (at ? 1 : 0) + x.length; });
      if (lines * lh <= h - 7) return { text: text, fs: fs, lines: lines, val: (lines + 1) * lh <= h - 7 };
    }
    return null;
  }
  var NICK = { Cybersecurity: "Cyber", Shipping: "Ships", Agriculture: "Food", Infrastructure: "Infra", Airlines: "Air", Homebuilders: "Homes", Semiconductors: "Chips", Electric: "EVs", Artificial: "AI",
    Disruptive: "ARK", Quantum: "Quantum", Robotics: "Robots", Technology: "Tech", Communication: "Media", Industrials: "Industry", Financials: "Finance" };
  function fitLabel(text, w, h) {
    var short = String(text || "").split(" and ")[0], first = short.split(" ")[0];
    return fitText(text, w, h, 9) || (short !== text && fitText(short, w, h, 9)) || (NICK[first] && fitText(NICK[first], w, h, 8)) || fitText(text, w, h, 7) || fitText(short, w, h, 7) || fitText(first, w, h, 5) || null;
  }

  function treemapHtml(rows, opts) {
    opts = opts || {};
    var W = opts.w || 1000, H = opts.h || 520, mode = MODES[opts.mode || "heat"] || MODES.heat;
    var items = rows.map(function (r) { return { v: Math.max(1, Math.sqrt(Math.max(0, opts.size(r) || 0))), r: r }; }).filter(function (i) { return i.v > 0; })
      .sort(function (a, b) { return (b.r.heat || 0) - (a.r.heat || 0) || b.v - a.v; });
    var cells = squarify(items, 0, 0, W, H);
    var html = "<div class='th-tm' style='height:" + H + "px' data-th-map='" + esc(opts.id || "") + "'>";
    cells.forEach(function (c) {
      var r = c.item.r, v = mode.val(r), key = r.id || r.t, lbl = opts.label(r), fit = fitLabel(lbl, c.w, c.h);
      html += "<div class='th-cell' data-key='" + esc(key) + "' style='left:" + (100 * c.x / W).toFixed(3) + "%;top:" + (100 * c.y / H).toFixed(3) + "%;width:" + (100 * c.w / W).toFixed(3) + "%;height:" + (100 * c.h / H).toFixed(3) + "%;background:" + mode.color(v) + "' title='" + esc(opts.title(r) + " \u00b7 " + mode.label + " " + String(mode.fmt(v)).replace(/&[a-z]+;/g, "-")) + "'>" +
        (fit ? "<b style='font-size:" + fit.fs + "px;-webkit-line-clamp:" + fit.lines + "'>" + esc(fit.text) + "</b>" + (fit.val ? "<i style='font-size:" + fit.fs + "px'>" + mode.fmt(v) + "</i>" : "") : "") + "</div>";
    });
    return html + "</div>";
  }

  /* ---------------- tables ---------------- */
  function benchRow(b, cols) {
    return "<tr class='bench'><td>&ndash;</td><td class='nm'>S&amp;P 500 <span class='pm-dim'>(" + esc((b.funds || []).join(", ")) + ")</span></td>" + cols + "</tr>";
  }
  function themesHtml(doc, rows, sort) {
    var b = doc.benchmark || {};
    var head = "<tr><th data-sort='rank'>#</th><th data-sort='name'>Theme</th><th data-sort='heat'>Heat</th><th data-sort='heat_change'>1m change</th><th>State</th><th data-sort='pillars.momentum'>Momentum</th><th data-sort='pillars.attention'>Attention</th><th data-sort='pillars.inflows'>Inflows</th><th data-sort='ret.1m'>1 month</th><th data-sort='ret.3m'>3 months</th><th data-sort='ret.12m'>12 months</th><th data-sort='rel.m3'>3m vs S&amp;P</th><th data-sort='volume_surge_pct'>Trading vs usual</th><th data-sort='reads_surge_pct'>Readers vs usual</th><th data-sort='flows.w20'>Inflows 20d</th><th data-sort='flows.p20'>20d % of assets</th><th data-sort='flows.p60'>60d %</th><th data-sort='aum'>Fund assets</th></tr>";
    var bcols = "<td class='num'>&ndash;</td><td class='num'>&ndash;</td><td></td><td></td><td></td><td></td><td class='num " + cls(get(b, "ret.1m")) + "'>" + pct(get(b, "ret.1m")) + "</td><td class='num " + cls(get(b, "ret.3m")) + "'>" + pct(get(b, "ret.3m")) + "</td><td class='num " + cls(get(b, "ret.12m")) + "'>" + pct(get(b, "ret.12m")) + "</td><td class='num'>&ndash;</td><td class='num'>" + pct(b.volume_surge_pct, 0) + "</td><td></td><td class='num " + cls(get(b, "flows.w20")) + "'>" + usd(get(b, "flows.w20")) + "</td><td class='num " + cls(get(b, "flows.p20")) + "'>" + pct(get(b, "flows.p20"), 2) + "</td><td class='num " + cls(get(b, "flows.p60")) + "'>" + pct(get(b, "flows.p60"), 2) + "</td><td class='num'>" + size(b.aum) + "</td>";
    var body = benchRow(b, bcols);
    var list = sort ? sortRows(rows, sort.key, sort.dir) : rows;
    list.forEach(function (r) {
      var P = r.pillars || {};
      body += "<tr data-id='" + esc(r.id) + "'" + (r.kind !== "theme" ? " class='ctx'" : "") + "><td class='num'>" + r.rank + "</td><td class='nm'>" + esc(r.name) + (r.kind !== "theme" ? " <span class='pm-dim'>" + esc(r.kind) + "</span>" : "") + "</td>" +
        "<td class='num'><span class='th-h' style='background:" + heatColor(r.heat) + "'>" + (num(r.heat) ? r.heat.toFixed(0) : "&ndash;") + "</span></td>" +
        "<td class='num " + cls(r.heat_change) + "'>" + pts(r.heat_change) + "</td><td>" + stateBadge(r.state) + "</td>" +
        ["momentum", "attention", "inflows"].map(function (k) { return "<td class='num'>" + (num(P[k]) ? P[k].toFixed(0) : "&ndash;") + "</td>"; }).join("") +
        ["1m", "3m", "12m"].map(function (k) { var v = get(r, "ret." + k); return "<td class='num " + cls(v) + "'>" + pct(v) + "</td>"; }).join("") +
        "<td class='num " + cls(get(r, "rel.m3")) + "'>" + pct(get(r, "rel.m3")) + "</td>" +
        "<td class='num " + cls(r.volume_surge_pct) + "'>" + pct(r.volume_surge_pct, 0) + "</td><td class='num " + cls(r.reads_surge_pct) + "'>" + pct(r.reads_surge_pct, 0) + "</td>" +
        "<td class='num " + cls(get(r, "flows.w20")) + "'>" + usd(get(r, "flows.w20")) + (num(r.flow_days) && r.flow_days > 0 && r.flow_days < 20 ? " <span class='pm-dim' title='its funds publish fewer days'>" + r.flow_days + "d</span>" : "") + "</td><td class='num " + cls(get(r, "flows.p20")) + "'>" + pct(get(r, "flows.p20"), 2) + "</td><td class='num " + cls(get(r, "flows.p60")) + "'>" + pct(get(r, "flows.p60"), 2) + "</td><td class='num'>" + size(r.aum) + "</td></tr>";
    });
    return "<div class='pm-scroll'><table class='pm-tbl th-themes'><thead>" + head + "</thead><tbody>" + body + "</tbody></table></div>";
  }
  function etfsHtml(bench, rows, sort, limit) {
    var head = "<tr><th data-sort='rank'>#</th><th data-sort='t'>Fund</th><th data-sort='theme_name'>Theme</th><th data-sort='heat'>Heat</th><th data-sort='pillars.momentum'>Momentum</th><th data-sort='pillars.attention'>Attention</th><th data-sort='pillars.inflows'>Inflows</th><th data-sort='ret.1m'>1 month</th><th data-sort='ret.3m'>3 months</th><th data-sort='ret.12m'>12 months</th><th data-sort='volume_surge_pct'>Trading vs usual</th><th data-sort='flows.w5'>Inflows 5d</th><th data-sort='flows.w20'>20d</th><th data-sort='flows.p20'>20d % of assets</th><th data-sort='flows.run'>Days in a row</th><th data-sort='aum'>Assets</th></tr>";
    var b = bench || {};
    var body = benchRow(b, "<td></td><td class='num'>&ndash;</td><td></td><td></td><td></td><td class='num " + cls(get(b, "ret.1m")) + "'>" + pct(get(b, "ret.1m")) + "</td><td class='num " + cls(get(b, "ret.3m")) + "'>" + pct(get(b, "ret.3m")) + "</td><td class='num " + cls(get(b, "ret.12m")) + "'>" + pct(get(b, "ret.12m")) + "</td><td class='num'>" + pct(b.volume_surge_pct, 0) + "</td><td></td><td class='num " + cls(get(b, "flows.w20")) + "'>" + usd(get(b, "flows.w20")) + "</td><td class='num " + cls(get(b, "flows.p20")) + "'>" + pct(get(b, "flows.p20"), 2) + "</td><td></td><td class='num'>" + size(b.aum) + "</td>");
    var list = sort ? sortRows(rows, sort.key, sort.dir) : rows;
    (limit ? list.slice(0, limit) : list).forEach(function (r) {
      var P = r.pillars || {}, F = r.flows || {};
      body += "<tr data-t='" + esc(r.t) + "'><td class='num'>" + r.rank + "</td><td class='nm'><b>" + esc(r.t) + "</b> <span class='pm-dim'>" + esc(r.name || "") + "</span></td><td>" + esc(r.theme_name) + "</td>" +
        "<td class='num'><span class='th-h' style='background:" + heatColor(r.heat) + "'>" + (num(r.heat) ? r.heat.toFixed(0) : "&ndash;") + "</span></td>" +
        ["momentum", "attention", "inflows"].map(function (k) { return "<td class='num'>" + (num(P[k]) ? P[k].toFixed(0) : "&ndash;") + "</td>"; }).join("") +
        ["1m", "3m", "12m"].map(function (k) { var v = get(r, "ret." + k); return "<td class='num " + cls(v) + "'>" + pct(v) + "</td>"; }).join("") +
        "<td class='num " + cls(r.volume_surge_pct) + "'>" + pct(r.volume_surge_pct, 0) + "</td><td class='num " + cls(F.w5) + "'>" + usd(F.w5) + "</td><td class='num " + cls(F.w20) + "'>" + usd(F.w20) + (num(F.days20) && F.days20 > 0 && F.days20 < 20 ? " <span class='pm-dim'>" + F.days20 + "d</span>" : "") + "</td><td class='num " + cls(F.p20) + "'>" + pct(F.p20, 2) + "</td><td class='num " + cls(F.run) + "'>" + (num(F.run) ? (F.run > 0 ? "+" : "") + F.run : "&ndash;") + "</td><td class='num'>" + size(r.aum) + "</td></tr>";
    });
    return "<div class='pm-scroll'><table class='pm-tbl th-etfs'><thead>" + head + "</thead><tbody>" + body + "</tbody></table></div>";
  }
  function stocksHtml(bench, rows, sort, limit, themeNames) {
    var head = "<tr><th data-sort='rank'>#</th><th data-sort='t'>Stock</th><th>Theme</th><th data-sort='heat'>Heat</th><th data-sort='theme_heat'>Theme heat</th><th data-sort='pillars.momentum'>Momentum</th><th data-sort='pillars.attention'>Attention</th><th data-sort='pillars.inflows'>Fund buying</th><th data-sort='ret.1m'>1 month</th><th data-sort='ret.3m'>3 months</th><th data-sort='ret.12m'>12 months</th><th data-sort='volume_surge_pct'>Trading vs usual</th><th data-sort='fund_flow_20d'>Fund flow 20d</th><th data-sort='fund_flow_20d_bp'>bp of value</th><th data-sort='cap'>Market value</th></tr>";
    var b = bench || {};
    var body = benchRow(b, "<td></td><td class='num'>&ndash;</td><td></td><td></td><td></td><td></td><td class='num " + cls(get(b, "ret.1m")) + "'>" + pct(get(b, "ret.1m")) + "</td><td class='num " + cls(get(b, "ret.3m")) + "'>" + pct(get(b, "ret.3m")) + "</td><td class='num " + cls(get(b, "ret.12m")) + "'>" + pct(get(b, "ret.12m")) + "</td><td class='num'>" + pct(b.volume_surge_pct, 0) + "</td><td></td><td></td><td></td>");
    var list = sort ? sortRows(rows, sort.key, sort.dir) : rows;
    (limit ? list.slice(0, limit) : list).forEach(function (r) {
      var P = r.pillars || {};
      body += "<tr data-sym='" + esc(r.t) + "'><td class='num'>" + r.rank + "</td><td class='nm'><b>" + esc(r.t) + "</b> <span class='pm-dim'>" + esc(r.name || "") + "</span></td><td>" + esc((r.themes || []).map(function (t) { return (themeNames && themeNames[t]) || t; }).slice(0, 2).join(", ")) + "</td>" +
        "<td class='num'><span class='th-h' style='background:" + heatColor(r.heat) + "'>" + (num(r.heat) ? r.heat.toFixed(0) : "&ndash;") + "</span></td><td class='num'>" + (num(r.theme_heat) ? r.theme_heat.toFixed(0) : "&ndash;") + "</td>" +
        ["momentum", "attention", "inflows"].map(function (k) { return "<td class='num'>" + (num(P[k]) ? P[k].toFixed(0) : "&ndash;") + "</td>"; }).join("") +
        ["1m", "3m", "12m"].map(function (k) { var v = get(r, "ret." + k); return "<td class='num " + cls(v) + "'>" + pct(v) + "</td>"; }).join("") +
        "<td class='num " + cls(r.volume_surge_pct) + "'>" + pct(r.volume_surge_pct, 0) + "</td><td class='num " + cls(r.fund_flow_20d) + "'>" + usd(r.fund_flow_20d) + "</td><td class='num " + cls(r.fund_flow_20d_bp) + "'>" + (num(r.fund_flow_20d_bp) ? r.fund_flow_20d_bp.toFixed(1) : "&ndash;") + "</td><td class='num'>" + size(r.cap) + "</td></tr>";
    });
    return "<div class='pm-scroll'><table class='pm-tbl th-stocks'><thead>" + head + "</thead><tbody>" + body + "</tbody></table></div>";
  }

  function todayHtml(doc) {
    var th = (doc.themes || []).filter(function (r) { return r.kind === "theme"; });
    var hot = th[0] || {}, up = sortRows(th, "heat_change", "desc")[0] || {}, inf = sortRows(th, "flows.p20", "desc")[0] || {}, att = sortRows(th, "pillars.attention", "desc")[0] || {};
    var b = doc.benchmark || {};
    function tile(lbl, big, say) { return "<div class='pm-tile'><div class='lbl'>" + lbl + "</div><div class='big'>" + big + "</div><div class='say'>" + say + "</div></div>"; }
    return "<div class='pm-tiles'>" +
      tile("S&amp;P 500", pct(get(b, "ret.1m")) + " <span class='pm-dim'>1m</span>", "3 months " + pct(get(b, "ret.3m")) + ", 12 months " + pct(get(b, "ret.12m")) + ". Funds tracking it: " + usd(get(b, "flows.w20")) + " in 20 days (" + pct(get(b, "flows.p20"), 2) + " of assets).") +
      tile("Hottest theme", esc(hot.name || "&ndash;"), "Heat <b>" + (num(hot.heat) ? hot.heat.toFixed(0) : "&ndash;") + "</b>/100, " + esc(hot.state || "") + ". 3 months " + pct(get(hot, "ret.3m")) + ", inflows " + pct(get(hot, "flows.p20"), 2) + " of assets in 20 days.") +
      tile("Heating up fastest", esc(up.name || "&ndash;"), "Heat " + pts(up.heat_change) + " in a month, to <b>" + (num(up.heat) ? up.heat.toFixed(0) : "&ndash;") + "</b>.") +
      tile("Biggest inflows", esc(inf.name || "&ndash;"), usd(get(inf, "flows.w20")) + " in 20 days, <b>" + pct(get(inf, "flows.p20"), 2) + "</b> of its funds' assets.") +
      tile("Most attention", esc(att.name || "&ndash;"), "Trading " + pct(att.volume_surge_pct, 0) + " vs its usual year" + (num(att.reads_surge_pct) ? ", Wikipedia readers " + pct(att.reads_surge_pct, 0) : "") + ".") +
      "</div>";
  }

  function recordHtml(doc) {
    var R = doc.record || {}, rule = R.rule || {}, s = R.set || {}, j = R.judged || {};
    var names = { m3: "3-month", m6: "6-month", m12_1: "12-month (skipping the last month)", mblend: "3-, 6- and 12-1-month blend" };
    function row(lbl, a, b, f) { return "<tr><td class='nm'>" + lbl + "</td><td class='num'>" + f(a) + "</td><td class='num'>" + f(b) + "</td></tr>"; }
    var v = (R.verdict || "").toUpperCase();
    var vc = /EDGE/.test(v) ? "edge" : v === "REVERSES" ? "risk" : "none";
    var h = "<p class='pm-note'>Rule: each month rank the themes by <b>" + esc(names[rule.momentum] || rule.momentum) + "</b> momentum against the S&amp;P 500" + (rule.volume_weight > 0 ? " (" + Math.round(100 * (1 - rule.volume_weight)) + "%) and the trading-volume surge (" + Math.round(100 * rule.volume_weight) + "%)" : "") + ", hold the hottest <b>" + (rule.top || 5) + "</b> the next month. Picked on " + esc((rule.set || []).join(" to ")) + ", judged " + esc((rule.judged || []).join(" to ")) + ". <span class='pm-v " + vc + "'>" + esc(v) + "</span></p>";
    h += "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th></th><th>Set years " + esc((s.from || "").slice(0, 4) + "-" + (s.to || "").slice(0, 4)) + "</th><th>Judged " + esc((j.from || "").slice(0, 4) + "-" + (j.to || "").slice(0, 4)) + "</th></tr></thead><tbody>" +
      "<tr class='bench'><td class='nm'>S&amp;P 500, a year</td><td class='num'>" + pct(s.spx_ann_pct) + "</td><td class='num'>" + pct(j.spx_ann_pct) + "</td></tr>" +
      row("Hottest five themes, a year", s.top_ann_pct, j.top_ann_pct, function (x) { return pct(x); }) +
      row("Average theme, a year", s.all_ann_pct, j.all_ann_pct, function (x) { return pct(x); }) +
      row("Hottest five minus average, a month", s.spread_pct, j.spread_pct, function (x) { return pct(x, 2); }) +
      row("t-statistic", s.t, j.t, function (x) { return num(x) ? x.toFixed(2) : "&ndash;"; }) +
      row("Months the hottest five beat the average", s.hit_pct, j.hit_pct, function (x) { return num(x) ? x.toFixed(0) + "%" : "&ndash;"; }) +
      row("Worst fall: hottest five", s.top_worst_pct, j.top_worst_pct, function (x) { return pct(x); }) +
      row("Worst fall: S&amp;P 500", s.spx_worst_pct, j.spx_worst_pct, function (x) { return pct(x); }) +
      "</tbody></table></div>";
    var SN = typeof window !== "undefined" && window.JHStrictNote, st = R.strict || {};
    if (SN) h += SN.html(st.published, "The published rule") + SN.html(st.fund_only, "On fund prices only, where the fund existed");
    var al = R.alone || {};
    h += "<h3 class='pm-sub'>Each part alone (hottest five against the average theme, next month)</h3><div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Measure</th><th>Set: a month</th><th>t</th><th>Judged: a month</th><th>t</th><th>Verdict</th></tr></thead><tbody>";
    Object.keys(al).forEach(function (k) { var a = al[k]; h += "<tr><td class='nm'>" + esc(k) + "</td><td class='num " + cls(a.set.spread_pct) + "'>" + pct(a.set.spread_pct, 2) + "</td><td class='num'>" + (num(a.set.t) ? a.set.t.toFixed(2) : "&ndash;") + "</td><td class='num " + cls(a.judged.spread_pct) + "'>" + pct(a.judged.spread_pct, 2) + "</td><td class='num'>" + (num(a.judged.t) ? a.judged.t.toFixed(2) : "&ndash;") + "</td><td>" + esc(a.verdict) + "</td></tr>"; });
    var c = R.coldest || {};
    if (c.judged) h += "<tr><td class='nm'>Coldest five (lowest heat)</td><td class='num " + cls(get(c, "set.spread_pct")) + "'>" + pct(get(c, "set.spread_pct"), 2) + "</td><td class='num'>" + (num(get(c, "set.t")) ? c.set.t.toFixed(2) : "&ndash;") + "</td><td class='num " + cls(get(c, "judged.spread_pct")) + "'>" + pct(get(c, "judged.spread_pct"), 2) + "</td><td class='num'>" + (num(get(c, "judged.t")) ? c.judged.t.toFixed(2) : "&ndash;") + "</td><td>" + esc(c.judged.spread_pct < 0 ? "cold keeps lagging" : "cold catches up") + "</td></tr>";
    h += "</tbody></table></div>";
    var rd = R.readership || {}, inf = R.inflows || {};
    var pick = (rd.table || []).filter(function (x) { return x.weight === rd.picked_weight; })[0] || {};
    h += "<p class='pm-note'><b>Wikipedia readers</b> (from July 2015): tried on 2016-2020 with weights 0, 25% and 50% inside attention; picked " + (rd.picked_weight ? Math.round(100 * rd.picked_weight) + "%" : "none") + ". " + (pick.judged ? "Judged 2021 on: " + pct(pick.judged.spread_pct, 2) + " a month (t " + (num(pick.judged.t) ? pick.judged.t.toFixed(2) : "&ndash;") + "). " : "") + "Verdict: " + esc(rd.verdict || "") + ".</p>";
    h += "<p class='pm-note'><b>Fund inflows</b>: " + esc(inf.note || "") + " " + (inf.months ? "Over " + inf.months + " months (" + esc(inf.from) + " to " + esc(inf.to) + ") the five themes with the biggest inflows as a share of assets did " + pct(inf.spread_pct, 2) + " a month against the average theme (t " + (num(inf.t) ? inf.t.toFixed(2) : "&ndash;") + "): " : "") + esc(inf.verdict || "") + ".</p>";
    return h;
  }

  /* ---------------- charts ---------------- */
  function ymTime(ym) { return Date.UTC(+ym.slice(0, 4), +ym.slice(5, 7) - 1, 15); }
  function yoy(pairs) {
    var m = {}, out = [];
    pairs.forEach(function (p) { m[p[0]] = p[1]; });
    pairs.forEach(function (p) { var y = (+p[0].slice(0, 4) - 1) + p[0].slice(4); if (num(m[y]) && m[y] !== 0 && num(p[1])) out.push([p[0], (p[1] / m[y] - 1) * 100]); });
    return out;
  }
  function yoyDiff(pairs) {
    var m = {}, out = [];
    pairs.forEach(function (p) { m[p[0]] = p[1]; });
    pairs.forEach(function (p) { var y = (+p[0].slice(0, 4) - 1) + p[0].slice(4); if (num(m[y]) && num(p[1])) out.push([p[0], p[1] - m[y]]); });
    return out;
  }
  function cumul(rets) { var g = 1, out = []; rets.forEach(function (r) { g *= 1 + r[1]; out.push([r[0], g]); }); return out; }

  function drawChart(el, series, opts) {
    if (!el) return;
    opts = opts || {};
    var dpr = (root.devicePixelRatio || 1), W = el.clientWidth || 800, H = opts.h || 260;
    el.innerHTML = "";
    el.style.position = "relative";
    var cv = document.createElement("canvas");
    cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px";
    el.appendChild(cv);
    var g = cv.getContext("2d"); g.scale(dpr, dpr);
    var L = 52, R = 12, T = 22, B = 24;
    var xs = [], ys = [];
    series.forEach(function (s) { s.pts.forEach(function (p) { xs.push(p[0]); if (num(p[1])) ys.push(opts.log ? Math.log(p[1]) : p[1]); }); });
    if (!xs.length || !ys.length) { el.innerHTML = "<div class='pm-empty'>No history</div>"; return; }
    var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    if (opts.zero) { y0 = Math.min(y0, 0); y1 = Math.max(y1, 0); }
    if (opts.min != null) y0 = opts.min; if (opts.max != null) y1 = opts.max;
    if (y1 === y0) { y1 += 1; y0 -= 1; }
    var pad = (y1 - y0) * 0.06; if (opts.min == null) y0 -= pad; if (opts.max == null) y1 += pad;
    function X(t) { return L + (W - L - R) * (t - x0) / (x1 - x0 || 1); }
    function Y(v) { var u = opts.log ? Math.log(v) : v; return T + (H - T - B) * (1 - (u - y0) / (y1 - y0)); }
    (opts.bands || []).forEach(function (b) { g.fillStyle = b.color; g.fillRect(X(b.from), T, Math.max(1, X(b.to) - X(b.from)), H - T - B); });
    g.strokeStyle = "#222"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var i = 0; i <= 4; i++) {
      var yv = y0 + (y1 - y0) * i / 4, yy = T + (H - T - B) * (1 - i / 4);
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - R, yy); g.stroke();
      var lv = opts.log ? Math.exp(yv) : yv;
      g.fillText(opts.fmt ? opts.fmt(lv) : (Math.abs(lv) >= 100 ? lv.toFixed(0) : lv.toFixed(1)), 4, yy + 3);
    }
    var ya = new Date(x0).getUTCFullYear(), yb = new Date(x1).getUTCFullYear(), step = Math.max(1, Math.ceil((yb - ya) / 10));
    for (var y = ya; y <= yb; y += step) { var tx = X(Date.UTC(y, 0, 1)); if (tx >= L && tx <= W - R) { g.fillText(String(y), tx - 12, H - 8); } }
    if (opts.zero || (y0 < 0 && y1 > 0 && !opts.log)) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - R, Y(0)); g.stroke(); g.setLineDash([]); }
    (opts.refs || []).forEach(function (rv) { g.strokeStyle = "#333"; g.setLineDash([2, 4]); g.beginPath(); g.moveTo(L, Y(rv)); g.lineTo(W - R, Y(rv)); g.stroke(); g.setLineDash([]); });
    series.forEach(function (s) {
      g.strokeStyle = s.color; g.lineWidth = s.width || 1.6; g.beginPath(); var on = false;
      s.pts.forEach(function (p) { if (!num(p[1]) || (opts.log && p[1] <= 0)) { on = false; return; } var px = X(p[0]), py = Y(p[1]); if (!on) { g.moveTo(px, py); on = true; } else g.lineTo(px, py); });
      g.stroke();
    });
    var lx = L + 4; g.font = "11px IBM Plex Mono, monospace";
    series.forEach(function (s) { g.fillStyle = s.color; g.fillRect(lx, 7, 10, 3); g.fillStyle = "#cfcfcf"; g.fillText(s.name, lx + 14, 12); lx += 22 + g.measureText(s.name).width; });
    var tip = document.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none"; el.appendChild(tip);
    cv.addEventListener("mousemove", function (ev) {
      var rc = cv.getBoundingClientRect(), mx = ev.clientX - rc.left, t = x0 + (x1 - x0) * (mx - L) / (W - L - R), d = new Date(t);
      var lines = [MONTHS[d.getUTCMonth()] + " " + d.getUTCFullYear()];
      series.forEach(function (s) { var best = null, bd = Infinity; s.pts.forEach(function (p) { var dd = Math.abs(p[0] - t); if (dd < bd) { bd = dd; best = p; } }); if (best && num(best[1])) lines.push(s.name + ": " + (opts.fmt ? opts.fmt(best[1]) : best[1].toFixed(2))); });
      tip.innerHTML = lines.map(esc).join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(mx + 12, W - 180) + "px"; tip.style.top = "26px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }

  /* ---------------- mount ---------------- */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var state = { doc: null, hist: null, etfs: null, stocks: null, mapMode: "heat", kinds: "theme", tsort: null, esort: null, ssort: null, theme: null, chart: "level", rec: "curve", sTheme: "", eAll: false, sAll: false };
    function j(u) { return fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(u + " " + r.status); return r.json(); }); }
    Promise.all([j("/data/theme-heat.json"), j("/data/theme-heat/history.json"), j("/data/theme-heat/etfs.json").catch(function () { return null; }), j("/data/theme-heat/stocks.json").catch(function () { return null; })])
      .then(function (a) { state.doc = a[0]; state.hist = a[1]; state.etfs = a[2]; state.stocks = a[3]; render(); })
      .catch(function (e) { var s = $("th-status"); if (s) s.innerHTML = "Could not load the theme ranking: " + esc(e.message); });

    function themeNames() { var m = {}; (state.doc.themes || []).forEach(function (r) { m[r.id] = r.name; }); return m; }
    function visibleThemes() {
      var rows = state.doc.themes || [];
      if (state.kinds === "theme") return rows.filter(function (r) { return r.kind === "theme"; });
      if (state.kinds === "assets") return rows.filter(function (r) { return r.kind !== "sector"; });
      return rows;
    }
    function render() {
      var doc = state.doc;
      var spx12 = get(doc, "benchmark.ret.12m");
      (doc.themes || []).forEach(function (r) { r._spx12 = spx12; });
      $("th-status").innerHTML = "<b>" + esc(doc.summary || "") + "</b> As of " + esc(doc.as_of) + ". Heat = momentum " + Math.round(100 * (doc.weights.momentum || 0)) + "% + attention " + Math.round(100 * (doc.weights.attention || 0)) + "% + inflows " + Math.round(100 * (doc.weights.inflows || 0)) + "%, each ranked 0-100 against every theme.";
      $("th-today").innerHTML = todayHtml(doc);
      [].forEach.call(d.querySelectorAll(".th-legend span"), function (x) { x.style.background = "linear-gradient(90deg," + heatColor(0) + "," + heatColor(50) + "," + heatColor(100) + ")"; });
      drawMap(); drawThemes(); drawEtfs(); drawStocks(); drawRecord();
      $("th-record").innerHTML = recordHtml(doc);
      openTheme(state.theme || ((doc.themes || []).filter(function (r) { return r.kind === "theme"; })[0] || {}).id);
      d.body.setAttribute("data-th-ready", "1");
    }
    function drawMap() {
      var rows = visibleThemes();
      var w = ($("th-map").clientWidth || 1000), h = w < 600 ? (state.kinds === "theme" ? 680 : 860) : 480;
      $("th-map").innerHTML = treemapHtml(rows, { id: "themes", mode: state.mapMode, w: w, h: h, size: function (r) { return Math.max(r.aum || 0, w < 600 ? 3e9 : 1.2e9); }, label: function (r) { return r.name; }, title: function (r) { return r.name + " \u00b7 heat " + (num(r.heat) ? r.heat.toFixed(0) : "-") + " \u00b7 " + (r.state || ""); } });
      var b = state.doc.benchmark || {};
      $("th-map-bench").innerHTML = "<div class='th-bench'><b>S&amp;P 500</b> 1 month " + pct(get(b, "ret.1m")) + " \u00b7 3 months " + pct(get(b, "ret.3m")) + " \u00b7 12 months " + pct(get(b, "ret.12m")) + " \u00b7 index funds " + usd(get(b, "flows.w20")) + " in 20 days. Tiles: size = fund assets (the smallest themes are drawn at a minimum size), colour = " + esc(MODES[state.mapMode].label.toLowerCase()) + " (green hot, red cold); hottest at the top left.</div>";
    }
    function drawThemes() { $("th-themes").innerHTML = themesHtml(state.doc, visibleThemes(), state.tsort); }
    function drawEtfs() {
      var rows = (state.etfs && state.etfs.etfs) || state.doc.top_etfs || [];
      var bench = (state.etfs && state.etfs.benchmark) || state.doc.benchmark;
      var w = ($("th-etfmap").clientWidth || 1000);
      $("th-etfmap").innerHTML = treemapHtml(rows, { id: "etfs", mode: state.mapMode === "year" ? "heat" : state.mapMode, w: w, h: w < 600 ? 460 : 420, size: function (r) { return Math.max(r.aum || 0, 5e7); }, label: function (r) { return r.t; }, title: function (r) { return r.t + " " + (r.name || "") + " \u00b7 " + r.theme_name; } });
      $("th-etfs").innerHTML = etfsHtml(bench, rows, state.esort, state.eAll ? 0 : 40);
      $("th-etf-all").textContent = state.eAll ? "Show fewer" : "Show all " + rows.length;
    }
    function drawStocks() {
      var rows = (state.stocks && state.stocks.stocks) || state.doc.top_stocks || [];
      if (state.sTheme) rows = rows.filter(function (r) { return (r.themes || []).indexOf(state.sTheme) >= 0; });
      var bench = (state.stocks && state.stocks.benchmark) || state.doc.benchmark;
      var w = ($("th-stockmap").clientWidth || 1000);
      var mapRows = rows.slice(0, state.sTheme ? rows.length : 160);
      $("th-stockmap").innerHTML = treemapHtml(mapRows, { id: "stocks", mode: state.mapMode === "year" ? "heat" : state.mapMode, w: w, h: w < 600 ? 520 : 480, size: function (r) { return Math.max(r.cap || 0, 1e9); }, label: function (r) { return r.t; }, title: function (r) { return r.t + " " + (r.name || ""); } });
      $("th-stocks").innerHTML = stocksHtml(bench, rows, state.ssort, state.sAll ? 0 : 60, themeNames());
      $("th-stock-all").textContent = state.sAll ? "Show fewer" : "Show all " + rows.length;
    }
    function drawRecord() {
      var H = state.hist && state.hist.record; if (!H) return;
      var spx = {}; (state.hist.spx || []).forEach(function (p) { spx[p[0]] = p[1]; });
      var top = H.top || [], all = H.all || [];
      function nextm(ym) { var y = +ym.slice(0, 4), m = +ym.slice(5, 7); m++; if (m > 12) { m = 1; y++; } return y + "-" + (m < 10 ? "0" : "") + m; }
      var sr = top.map(function (p) { var n = nextm(p[0]); return [p[0], num(spx[n]) && num(spx[p[0]]) ? spx[n] / spx[p[0]] - 1 : 0]; });
      var el = $("th-rec-chart");
      if (state.rec === "years") {
        var by = {}; top.forEach(function (p, i) { var y = p[0].slice(0, 4); by[y] = by[y] || [1, 1]; by[y][0] *= 1 + p[1]; by[y][1] *= 1 + all[i][1]; });
        var bars = Object.keys(by).sort().map(function (y) { return [Date.UTC(+y, 6, 1), (by[y][0] / by[y][1] - 1) * 100]; });
        drawChart(el, [{ name: "Hottest five minus average theme, each year (%)", color: "#F0B429", pts: bars, width: 2 }], { zero: true, fmt: function (v) { return v.toFixed(1) + "%"; }, bands: [{ from: Date.UTC(2011, 0, 1), to: Date.now(), color: "rgba(240,180,41,0.06)" }] });
      } else {
        function pts2(r) { return cumul(r).map(function (p) { return [ymTime(p[0]), p[1]]; }); }
        drawChart(el, [{ name: "Hottest five themes", color: "#22c55e", pts: pts2(top), width: 2 }, { name: "Average theme", color: "#9ca3af", pts: pts2(all) }, { name: "S&P 500", color: "#F0B429", pts: pts2(sr) }],
          { log: true, fmt: function (v) { return "$" + v.toFixed(v >= 10 ? 0 : 2); }, bands: [{ from: Date.UTC(2011, 0, 1), to: Date.now(), color: "rgba(240,180,41,0.06)" }] });
      }
    }
    function openTheme(id) {
      if (!id) return;
      state.theme = id;
      var r = (state.doc.themes || []).filter(function (x) { return x.id === id; })[0]; if (!r) return;
      var h = (state.hist.themes || {})[id] || {};
      $("th-d-title").innerHTML = esc(r.name) + " <span class='pm-dim'>heat " + (num(r.heat) ? r.heat.toFixed(0) : "&ndash;") + " \u00b7 " + esc(r.state || "") + (h.fund_from ? " \u00b7 funds from " + esc(h.fund_from) + ", basket before (survivorship)" : "") + "</span>";
      var sel = $("th-d-sel"); if (sel && sel.value !== id) sel.value = id;
      drawThemeChart(r, h);
      if (moves) moves.theme(id, state.doc);
      var etfs = ((state.etfs && state.etfs.etfs) || []).filter(function (e) { return e.theme === id; });
      var stocks = ((state.stocks && state.stocks.stocks) || []).filter(function (s) { return (s.themes || []).indexOf(id) >= 0; });
      $("th-d-etfs").innerHTML = etfs.length ? etfsHtml(state.doc.benchmark, etfs, null, 0) : "<p class='pm-note'>No fund rows.</p>";
      $("th-d-stocks").innerHTML = stocks.length ? stocksHtml(state.doc.benchmark, stocks, null, 0, themeNames()) : "<p class='pm-note'>A theme of a single asset: no stocks.</p>";
    }
    function drawThemeChart(r, h) {
      var line = (h.line || []).map(function (p) { return [p[0], p[1]]; });
      var spxm = {}; (state.hist.spx || []).forEach(function (p) { spxm[p[0]] = p[1]; });
      var start = line.length ? line[0][0] : null;
      var spx = start ? (state.hist.spx || []).filter(function (p) { return p[0] >= start; }) : [];
      var base = spx.length ? spx[0][1] : 1, lb = line.length ? line[0][1] : 1;
      var el = $("th-d-chart"), mode = state.chart;
      var basketEnd = h.fund_from ? ymTime(h.fund_from) : null;
      var bands = basketEnd && line.length ? [{ from: ymTime(line[0][0]), to: basketEnd, color: "rgba(255,255,255,0.05)" }] : [];
      if (mode === "yoy") {
        drawChart(el, [{ name: r.name + ", % on a year", color: "#22c55e", pts: yoy(line).map(function (p) { return [ymTime(p[0]), p[1]]; }), width: 2 }, { name: "S&P 500, % on a year", color: "#F0B429", pts: yoy(spx).map(function (p) { return [ymTime(p[0]), p[1]]; }) }], { zero: true, fmt: function (v) { return v.toFixed(0) + "%"; }, bands: bands });
      } else if (mode === "heat") {
        drawChart(el, [{ name: r.name + " heat (price and trading volume)", color: "#F0B429", pts: (h.heat || []).map(function (p) { return [ymTime(p[0]), p[1]]; }), width: 1.6 }], { min: 0, max: 100, refs: [25, 50, 75], fmt: function (v) { return v.toFixed(0); }, bands: bands });
      } else if (mode === "heatyoy") {
        drawChart(el, [{ name: r.name + " heat, change on a year (points)", color: "#a78bfa", pts: yoyDiff(h.heat || []).map(function (p) { return [ymTime(p[0]), p[1]]; }), width: 1.6 }], { zero: true, fmt: function (v) { return v.toFixed(0); }, bands: bands });
      } else if (mode === "attn") {
        drawChart(el, [{ name: "Trading vs the year before (%)", color: "#38bdf8", pts: (h.vol || []).map(function (p) { return [ymTime(p[0]), (Math.exp(p[1]) - 1) * 100]; }) }, { name: "Wikipedia readers vs the year before (%)", color: "#f472b6", pts: (h.reads || []).map(function (p) { return [ymTime(p[0]), (Math.exp(p[1]) - 1) * 100]; }) }], { zero: true, fmt: function (v) { return v.toFixed(0) + "%"; }, bands: bands });
      } else {
        drawChart(el, [{ name: r.name, color: "#22c55e", pts: line.map(function (p) { return [ymTime(p[0]), p[1] / lb * 100]; }), width: 2 }, { name: "S&P 500", color: "#F0B429", pts: spx.map(function (p) { return [ymTime(p[0]), p[1] / base * 100]; }) }], { log: true, fmt: function (v) { return v.toFixed(0); }, bands: bands });
      }
    }
    var moves = win.JHThemeMoves ? win.JHThemeMoves.mount(win, api) : null;
    if (moves) win.JHThemeMoves.onOpen = openTheme;
    // controls
    d.addEventListener("click", function (ev) {
      var t = ev.target.closest ? ev.target : null; if (!t) return;
      var b = t.closest("[data-th-mode]"); if (b) { state.mapMode = b.getAttribute("data-th-mode"); seg(b); drawMap(); drawEtfs(); drawStocks(); return; }
      b = t.closest("[data-th-kind]"); if (b) { state.kinds = b.getAttribute("data-th-kind"); seg(b); drawMap(); drawThemes(); return; }
      b = t.closest("[data-th-chart]"); if (b) { state.chart = b.getAttribute("data-th-chart"); seg(b); openTheme(state.theme); return; }
      b = t.closest("[data-th-rec]"); if (b) { state.rec = b.getAttribute("data-th-rec"); seg(b); drawRecord(); return; }
      b = t.closest(".th-cell"); if (b) {
        var key = b.getAttribute("data-key"), map = b.parentNode.getAttribute("data-th-map");
        if (map === "themes") { openTheme(key); if (moves) moves.open(key, ev); else scrollTo("s-theme"); }
        else if (map === "etfs") { var e = ((state.etfs && state.etfs.etfs) || []).filter(function (x) { return x.t === key; })[0]; if (e) { openTheme(e.theme); scrollTo("s-theme"); } }
        else if (map === "stocks") goSym(key);
        return;
      }
      b = t.closest("th[data-sort]"); if (b) {
        var tbl = b.closest("table"), k = b.getAttribute("data-sort"), which = tbl.classList.contains("th-themes") ? "tsort" : tbl.classList.contains("th-etfs") ? "esort" : "ssort";
        var cur = state[which]; state[which] = { key: k, dir: cur && cur.key === k && cur.dir === "desc" ? "asc" : "desc" };
        if (which === "tsort") drawThemes(); else if (which === "esort") drawEtfs(); else drawStocks();
        return;
      }
      b = t.closest("tr[data-id]"); if (b) { openTheme(b.getAttribute("data-id")); scrollTo("s-theme"); return; }
      b = t.closest("tr[data-t]"); if (b) { var et = ((state.etfs && state.etfs.etfs) || []).filter(function (x) { return x.t === b.getAttribute("data-t"); })[0]; if (et) { openTheme(et.theme); scrollTo("s-theme"); } return; }
      b = t.closest("tr[data-sym]"); if (b) { goSym(b.getAttribute("data-sym")); return; }
      if (t.id === "th-etf-all") { state.eAll = !state.eAll; drawEtfs(); return; }
      if (t.id === "th-stock-all") { state.sAll = !state.sAll; drawStocks(); return; }
    });
    d.addEventListener("change", function (ev) {
      if (ev.target.id === "th-d-sel") openTheme(ev.target.value);
      if (ev.target.id === "th-s-sel") { state.sTheme = ev.target.value; drawStocks(); }
    });
    function seg(b) { var p = b.parentNode; [].forEach.call(p.querySelectorAll("button"), function (x) { x.classList.toggle("on", x === b); }); }
    function scrollTo(id) { var e = $(id); if (e && e.scrollIntoView) e.scrollIntoView({ behavior: "smooth", block: "start" }); }
    function goSym(s) {
      try { if (win.parent && win.parent !== win && win.parent.jhGoSymbol) { win.parent.jhGoSymbol(s); return; } } catch (e) { /* cross-frame */ }
      win.location.href = "/chart.html?symbol=" + encodeURIComponent(s);
    }
    var resizeT = null;
    win.addEventListener("resize", function () { clearTimeout(resizeT); resizeT = setTimeout(function () { if (state.doc) { drawMap(); drawEtfs(); drawStocks(); drawRecord(); openTheme(state.theme); } }, 250); });
    // selects
    var fill = function () {
      if (!state.doc) return setTimeout(fill, 300);
      var opts = (state.doc.themes || []).map(function (r) { return "<option value='" + esc(r.id) + "'>" + esc(r.name) + "</option>"; }).join("");
      $("th-d-sel").innerHTML = opts; $("th-s-sel").innerHTML = "<option value=''>Every theme</option>" + (state.doc.themes || []).filter(function (r) { return r.kind !== "asset"; }).map(function (r) { return "<option value='" + esc(r.id) + "'>" + esc(r.name) + "</option>"; }).join("");
      if (state.theme) $("th-d-sel").value = state.theme;
    };
    fill();
  }

  var api = { VERSION: VERSION, mount: mount, esc: esc, pct: pct, usd: usd, heatColor: heatColor, squarify: squarify, fitLabel: fitLabel, fitText: fitText, treemapHtml: treemapHtml, themesHtml: themesHtml, etfsHtml: etfsHtml, stocksHtml: stocksHtml, todayHtml: todayHtml, recordHtml: recordHtml, sortRows: sortRows, yoy: yoy, yoyDiff: yoyDiff, cumul: cumul, MODES: MODES };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHThemeHeat = api;
})(typeof window !== "undefined" ? window : globalThis);
