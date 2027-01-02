/* jh-buyback-heat.js - the buyback heat maps on Buyback accounting research (buybacks.html).
 *
 * Khalid, 2026-12-16: "Buyback accounting research needs a heatmap".
 *
 * Reads justhodl-buyback-heat's data/buyback-heat.json (and data/buyback-heat/years.json for the company years) and
 * draws four views, every one a heat map, S&P 500 first and the biggest companies first:
 *   Today        tiles sized by market value, coloured by share count change, buyback yields or stock pay,
 *                for the S&P 500 by sector, this page's buyback announcers, or the next 300 US companies
 *   Since 1996   every fiscal year: S&P 500, its sectors and each company; level or change on the year before
 *   Sectors      sector by measure today
 *   Fed          US companies' net buybacks by year since 1980 (Fed Z.1) and the last quarters
 * Green = fewer shares / more bought back, red = more shares / dilution. A tile opens the company's own years.
 * It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHBuybackHeat = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOC = "data/buyback-heat.json";
  var VIEWS = [["now", "Today"], ["years", "Since 1996"], ["sectors", "Sectors"], ["fed", "Fed: all US companies"]];
  var UNIVERSES = [["sp500", "S&P 500"], ["issuers", "This page's buyback announcers"], ["others", "Next 300 US companies"]];
  /* measure id, label, column, colour scale, invert (true = lower is greener), unit */
  var MEASURES = [
    ["sh_yoy", "Share count, 1 year", "sh_yoy", 4, true, "%"],
    ["sh_3y", "Share count, a year over 3 years", "sh_3y", 3, true, "%"],
    ["net_yield", "Net buyback yield", "net_yield", 3, false, "%"],
    ["gross_yield", "Buyback yield", "gross_yield", 3, false, "%"],
    ["sbc_offset", "Stock pay as % of buybacks", "sbc_offset", 50, "offset", "%"]
  ];
  var YMEAS = [["chg", "Share count change"], ["payout", "Buybacks as % of profit"], ["net", "Net buybacks, $"]];
  var READS = { BUYBACK_HEAVY: "Buyback heavy", SHRINKING: "Shrinking", NEUTRAL: "Flat", DILUTING: "Diluting", HEAVY_DILUTION: "Heavy dilution", EXTREME_DILUTION: "Extreme dilution" };
  var FLAGS = { SBC_WASH: "Buybacks only cover stock pay", BUYBACK_BLUFF: "Buyback announced, shares still rising", MGMT_SELLING_INTO_BUYBACK: "Insiders selling into the buyback", INSIDER_CONVICTION: "Insiders buying too", DEATH_SPIRAL: "Shares multiplying" };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function usd(v) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "−$" : "$";
    if (a >= 1e12) return s + (a / 1e12).toFixed(2) + "tn";
    if (a >= 1e9) return s + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "bn";
    if (a >= 1e6) return s + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "m";
    return s + (a / 1e3).toFixed(0) + "k";
  }
  function sgn(v, d, unit) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(d) + (unit || "") : "–"; }
  function pct(v, d) { return isNum(v) ? v.toFixed(d == null ? 0 : d) + "%" : "–"; }

  /* Diverging colour: green good (fewer shares, more bought back), red bad, dark at zero. */
  function heat(v, scale) {
    if (!isNum(v) || !scale) return "#161616";
    var t = Math.max(-1, Math.min(1, v / scale)), a = Math.pow(Math.abs(t), 0.8);
    var z = [30, 30, 30], to = t >= 0 ? [22, 163, 110] : [205, 64, 52];
    return "rgb(" + z.map(function (x, i) { return Math.round(x + (to[i] - x) * a); }).join(",") + ")";
  }
  function goodness(m, v) {
    if (!isNum(v)) return null;
    if (m[4] === "offset") return 50 - Math.min(v, 150);
    return m[4] ? -v : v;
  }

  /* Squarified treemap (Bruls, Huizing, van Wijk), largest first so the leaders sit top left. */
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

  function treemapSvg(items, opts) {
    opts = opts || {};
    var W = 1000, H = opts.height || 540, rects = [], groups = [];
    if (opts.grouped) {
      var by = {}, order = [];
      items.forEach(function (d) { var g = d.group || "Other"; if (!by[g]) { by[g] = []; order.push(g); } by[g].push(d); });
      var gs = order.map(function (g) { return { key: g, size: by[g].reduce(function (s, d) { return s + (d.size || 0); }, 0) }; });
      squarify(gs, 0, 0, W, H).forEach(function (g) {
        groups.push(g);
        rects = rects.concat(squarify(by[g.item.key], g.x + 1, g.y + 15, g.w - 2, g.h - 16));
      });
    } else rects = squarify(items, 0, 0, W, H);
    var s = '<svg class="bh-tm" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opts.label || "heat map") + '" preserveAspectRatio="none">';
    groups.forEach(function (g) {
      s += '<rect x="' + g.x.toFixed(1) + '" y="' + g.y.toFixed(1) + '" width="' + g.w.toFixed(1) + '" height="' + g.h.toFixed(1) + '" fill="#050505" stroke="#2a2a2a"></rect>';
      if (g.w > 60) s += '<text class="bh-gl" x="' + (g.x + 4).toFixed(1) + '" y="' + (g.y + 11).toFixed(1) + '">' + esc(g.item.key) + "</text>";
    });
    rects.forEach(function (r) {
      var d = r.item, big = r.w > 30 && r.h > 16, two = r.w > 44 && r.h > 30;
      s += '<g class="bh-tile" data-bh-t="' + esc(d.key) + '" data-bh-tip="' + esc(d.tip || d.label) + '">' +
        '<rect x="' + r.x.toFixed(1) + '" y="' + r.y.toFixed(1) + '" width="' + Math.max(0, r.w - 1).toFixed(1) + '" height="' + Math.max(0, r.h - 1).toFixed(1) + '" fill="' + heat(d.value, opts.scale) + '"><title>' + esc(d.tip || d.label) + "</title></rect>";
      if (big) {
        var fit = function (txt, room) { return room / (Math.max(2, String(txt).length) * 0.62); };
        var fs = Math.max(8, Math.min(20, fit(d.label, r.w - 6), r.h / 2.4));
        s += '<text class="bh-tl" x="' + (r.x + r.w / 2).toFixed(1) + '" y="' + (r.y + r.h / 2 + (two ? -2 : fs / 3)).toFixed(1) + '" font-size="' + fs.toFixed(1) + '" text-anchor="middle">' + esc(d.label) + "</text>";
        var ss = Math.min(fs * 0.66, fit(d.sub || "", r.w - 6));
        if (two && d.sub && ss >= 7) s += '<text class="bh-ts" x="' + (r.x + r.w / 2).toFixed(1) + '" y="' + (r.y + r.h / 2 + fs * 0.85).toFixed(1) + '" font-size="' + ss.toFixed(1) + '" text-anchor="middle">' + esc(d.sub) + "</text>";
      }
      s += "</g>";
    });
    return s + "</svg>";
  }

  function legend(left, right) {
    return '<div class="bh-legend"><span>' + esc(left) + '</span><i class="bh-bar"></i><span>' + esc(right) + "</span></div>";
  }
  function measure(id) { return MEASURES.filter(function (m) { return m[0] === id; })[0] || MEASURES[0]; }
  function col(doc, name) { return (doc.now.cols || []).indexOf(name); }

  /* ---------- headline ---------- */
  function tilesHtml(doc) {
    var sp = (doc.headline || {}).sp500 || {}, h = (doc.headline || {}).history || {}, z = doc.z1 || {};
    var t = function (label, val, sub, v) {
      return '<div class="bh-tile-box" style="border-color:' + heat(v, 2) + '"><div class="bh-k">' + esc(label) + '</div><div class="bh-v">' + esc(val) + '</div><div class="bh-s">' + esc(sub) + "</div></div>";
    };
    return '<div class="bh-tiles">' +
      t("S&P 500 share count, 1 year", sgn(sp.mcw_sh_yoy, 2, "%"), "weighted by market value; median " + sgn(sp.median_sh_yoy, 1, "%"), isNum(sp.mcw_sh_yoy) ? -sp.mcw_sh_yoy * 2 : null) +
      t("Members shrinking", pct(sp.shrinking_pct), pct(sp.diluting_pct) + " diluting 2% or more", isNum(sp.shrinking_pct) ? (sp.shrinking_pct - 40) / 10 : null) +
      t("Net buyback yield", pct(sp.net_yield, 2), "buybacks " + pct(sp.gross_yield, 2) + " of market value, " + usd(sp.bb_usd) + " in 12 months", sp.net_yield) +
      t("Stock pay vs buybacks", pct(sp.sbc_offset), "share of buyback dollars that only offsets stock pay", isNum(sp.sbc_offset) ? (40 - sp.sbc_offset) / 15 : null) +
      t("Last full year (" + (h.year || "–") + ")", pct(h.shrinking_pct, 1) + " shrank", (h.prev_year ? h.prev_year + ": " + pct(h.prev_shrinking_pct, 1) + "; " : "") + "buybacks " + pct(h.payout) + " of profit", isNum(h.shrinking_pct) && isNum(h.prev_shrinking_pct) ? (h.shrinking_pct - h.prev_shrinking_pct) / 3 : null) +
      t("Fed: all US companies", isNum(z.last4) ? "$" + Math.round(z.last4) + "bn" : "–", "net stock retired, last 4 quarters" + (isNum(z.prev4) ? "; $" + Math.round(z.prev4) + "bn the 4 before" : ""), isNum(z.last4) && isNum(z.prev4) ? (z.last4 - z.prev4) / 150 : null) +
      "</div>";
  }
  function statusHtml(doc) {
    var st = doc.stamps || {}, c = doc.coverage || {};
    return "Built " + esc((doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC. Today's figures: last 12 months of SEC filings from the share flows desk (" + esc((st.share_flows || "").slice(0, 10)) +
      "), market values at the " + esc(st.price_day || "last") + " close. Years: SEC filings bank since 2007" + (c.fmp ? ", FMP yearly statements before that (" + c.fmp + " companies)" : "") +
      ". Fed Z.1 series " + esc((doc.z1 || {}).series || "") + " to " + esc(((doc.z1 || {}).through || "").slice(0, 7)) + "." +
      ((doc.notes || []).length ? ' <span class="bh-warn">' + esc(doc.notes.join("; ")) + ".</span>" : "");
  }

  /* ---------- today ---------- */
  function nowRows(doc, uni) { return (doc.now || {})[uni] || []; }
  function nowMap(doc, uni, mid, phone) {
    var m = measure(mid), rows = nowRows(doc, uni), it = {
      t: col(doc, "t"), name: col(doc, "name"), s: col(doc, "s"), mc: col(doc, "mc"), v: col(doc, m[2]), read: col(doc, "read"), flags: col(doc, "flags"), sus: col(doc, "suspect")
    };
    var items = rows.map(function (r) {
      var v = r[it.v], flags = (r[it.flags] || []).map(function (f) { return FLAGS[f] || f; });
      return { key: r[it.t], label: r[it.t], sub: isNum(v) ? sgn(v, 1, m[5]) : "–", size: isNum(r[it.mc]) && r[it.mc] > 0 ? r[it.mc] : (uni === "issuers" ? 2e8 : 0),
               value: goodness(m, v), group: uni === "sp500" ? (r[it.s] || "Other") : null,
               tip: r[it.t] + " · " + (r[it.name] || "") + " · " + m[1] + " " + (isNum(v) ? sgn(v, 2, m[5]) : "n/a") + " · " + (READS[r[it.read]] || "no read") + " · " + usd(r[it.mc]) + (flags.length ? " · " + flags.join(", ") : "") + (r[it.sus] ? " · figures look off" : "") };
    });
    var scale = m[4] === "offset" ? 50 : m[3];
    return treemapSvg(items, { grouped: uni === "sp500", scale: scale, height: phone ? 620 : 540, label: m[1] + " heat map" }) +
      legend(m[4] === "offset" ? "stock pay eats the buybacks" : m[4] ? "more shares (dilution)" : "little or none", m[4] === "offset" ? "buybacks well above stock pay" : m[4] ? "fewer shares (bought back)" : "big buyback yield");
  }
  function nowTable(doc, uni, all) {
    var rows = nowRows(doc, uni), c = function (n) { return col(doc, n); }, n = all ? rows.length : Math.min(rows.length, 30);
    var h = '<table class="bh-table"><thead><tr><th class="l">#</th><th class="l">Company</th><th>Market value</th><th>Shares 1y</th><th>Shares 3y/yr</th><th>Buybacks 12m</th><th>Buyback yield</th><th>Net yield</th><th>Stock pay / buybacks</th><th class="l">Read</th></tr></thead><tbody>';
    for (var i = 0; i < n; i++) {
      var r = rows[i], y1 = r[c("sh_yoy")], y3 = r[c("sh_3y")];
      h += '<tr data-bh-t="' + esc(r[0]) + '"><td class="l">' + (i + 1) + '</td><td class="l"><b>' + esc(r[0]) + "</b> " + esc(r[c("name")] || "") + "</td><td>" + usd(r[c("mc")]) +
        '</td><td style="background:' + heat(isNum(y1) ? -y1 : null, 4) + '">' + sgn(y1, 1, "%") + '</td><td style="background:' + heat(isNum(y3) ? -y3 : null, 3) + '">' + sgn(y3, 1, "%") +
        "</td><td>" + usd(r[c("bb_usd")]) + '</td><td style="background:' + heat(r[c("gross_yield")], 3) + '">' + pct(r[c("gross_yield")], 2) + '</td><td style="background:' + heat(r[c("net_yield")], 3) + '">' + pct(r[c("net_yield")], 2) +
        '</td><td style="background:' + heat(isNum(r[c("sbc_offset")]) ? 50 - Math.min(r[c("sbc_offset")], 150) : null, 50) + '">' + pct(r[c("sbc_offset")]) + '</td><td class="l">' + esc(READS[r[c("read")]] || "") + "</td></tr>";
    }
    h += "</tbody></table>";
    if (!all && rows.length > n) h += '<button type="button" class="bh-btn" data-bh-all="1">Show all ' + rows.length + "</button>";
    return h;
  }

  /* ---------- since 1996 ---------- */
  function yval(agg, i, meas, mode) {
    var key = meas === "chg" ? "mcw" : meas === "payout" ? "payout" : "net";
    var a = agg[key] || [], v = a[i], p = a[i - 1];
    if (meas === "net" && isNum(v)) v = v / 1e9;
    if (meas === "net" && isNum(p)) p = p / 1e9;
    if (mode === "yoy") return isNum(v) && isNum(p) ? v - p : null;
    return isNum(v) ? v : null;
  }
  function yscale(meas, mode) { return meas === "chg" ? (mode === "yoy" ? 1.5 : 2) : meas === "payout" ? (mode === "yoy" ? 25 : 60) : (mode === "yoy" ? 150 : 600); }
  function ygood(meas, mode, v) {
    if (!isNum(v)) return null;
    if (meas === "chg") return -v;
    if (meas === "payout" && mode !== "yoy") return v - 40;
    if (meas === "net" && mode !== "yoy") return v;
    return v;
  }
  function yfmt(meas, v) { return !isNum(v) ? "" : meas === "chg" ? sgn(v, 1) : meas === "payout" ? Math.round(v) + "" : Math.round(v) + ""; }
  function yearsHtml(doc, yd, meas, mode, all) {
    var Y = doc.years || {}, ys = Y.years || [], first = ys.indexOf(1996), part = Y.partial || [];
    var head = '<table class="bh-table bh-years"><thead><tr><th class="l bh-stick">' + esc((YMEAS.filter(function (x) { return x[0] === meas; })[0] || [])[1] + (mode === "yoy" ? ": change on the year before" : "")) + "</th>" +
      ys.map(function (y, i) { return "<th" + (part[i] ? ' title="not every company has filed this year yet"' : "") + ">" + (part[i] ? "<i>" + y + "*</i>" : y) + "</th>"; }).join("") + "</tr></thead><tbody>";
    var sc = yscale(meas, mode);
    function row(label, cls, getter) {
      var h = '<tr class="' + (cls || "") + '"><td class="l bh-stick">' + label + "</td>", prev = null;
      ys.forEach(function (y, i) {
        var v = getter(i), turn = mode !== "yoy" && isNum(v) && isNum(prev) && (v > 0) !== (prev > 0) && Math.abs(v - prev) > sc * 0.1;
        h += '<td style="background:' + heat(ygood(meas, mode, v), sc) + '"' + (turn ? ' class="bh-turn" title="turned this year"' : "") + ">" + yfmt(meas, v) + "</td>";
        if (isNum(v)) prev = v;
      });
      return h + "</tr>";
    }
    var h = head + row("<b>S&P 500</b> " + (meas === "chg" ? "(by market value)" : "(sum)"), "bh-sp", function (i) { return yval(Y.sp500 || {}, i, meas, mode); });
    if (meas === "chg") {
      var sp = Y.sp500 || {};
      h += '<tr class="bh-sub"><td class="l bh-stick">S&P 500 members shrinking, %</td>' + ys.map(function (y, i) { var v = mode === "yoy" ? (isNum((sp.shrinking_pct || [])[i]) && isNum((sp.shrinking_pct || [])[i - 1]) ? sp.shrinking_pct[i] - sp.shrinking_pct[i - 1] : null) : (sp.shrinking_pct || [])[i]; return '<td style="background:' + heat(isNum(v) ? (mode === "yoy" ? v : v - 40) : null, mode === "yoy" ? 8 : 20) + '">' + (isNum(v) ? Math.round(v) : "") + "</td>"; }).join("") + "</tr>";
      h += '<tr class="bh-sub"><td class="l bh-stick">S&P 500 members diluting, %</td>' + ys.map(function (y, i) { var v = mode === "yoy" ? (isNum((sp.diluting_pct || [])[i]) && isNum((sp.diluting_pct || [])[i - 1]) ? sp.diluting_pct[i] - sp.diluting_pct[i - 1] : null) : (sp.diluting_pct || [])[i]; return '<td style="background:' + heat(isNum(v) ? (mode === "yoy" ? -v : 15 - v) : null, mode === "yoy" ? 8 : 12) + '">' + (isNum(v) ? Math.round(v) : "") + "</td>"; }).join("") + "</tr>";
      h += '<tr class="bh-sub"><td class="l bh-stick">Companies counted</td>' + ys.map(function (y, i) { return "<td>" + ((sp.n || [])[i] || "") + "</td>"; }).join("") + "</tr>";
    }
    (Y.sectors || []).forEach(function (s) { h += row(esc(s.s), "bh-sec", function (i) { return yval(s, i, meas, mode); }); });
    if (Y.issuers) h += row("This page's announcers", "bh-sec", function (i) { return yval(Y.issuers, i, meas, mode); });
    if (yd && yd.rows) {
      var n = all ? yd.rows.length : Math.min(yd.rows.length, 40), key = meas === "chg" ? "chg" : meas === "payout" ? "payout" : "net_musd";
      var off = ys.length ? ys[0] - yd.years[0] : 0;
      for (var k = 0; k < n; k++) {
        (function (k) {
          var r = yd.rows[k], arr = yd[key][k] || [];
          var get = function (i) {
            var j = i - off, v = arr[j], p = arr[j - 1];
            if (key === "net_musd") { v = isNum(v) ? v / 1000 : v; p = isNum(p) ? p / 1000 : p; }
            if (meas === "chg" && isNum(v) && Math.abs(v) > 40) return null;
            if (mode === "yoy") return isNum(v) && isNum(p) ? v - p : null;
            return isNum(v) ? v : null;
          };
          h += row('<span data-bh-t="' + esc(r[0]) + '"><b>' + esc(r[0]) + "</b> " + esc((r[1] || "").slice(0, 22)) + (r[4] ? "" : ' <i class="bh-x">not in S&P 500</i>') + "</span>", "bh-co", get);
        })(k);
      }
      if (!all && yd.rows.length > n) h += '<tr><td class="l bh-stick" colspan="2"><button type="button" class="bh-btn" data-bh-yall="1">Show all ' + yd.rows.length + " companies</button></td></tr>";
    } else h += '<tr><td class="l bh-stick" colspan="3">Loading each company’s years…</td></tr>';
    return h + "</tbody></table>" + '<p class="bh-note">' + (first > 0 ? "" : "") + "Fiscal years. * = not every company has filed that year yet. Share counts are on today's shares, so splits do not show as dilution; a change beyond ±40% (a merger or spin-off) is left out, and so are FMP-only years that jump more than 25% or swing one way and back (mostly records from before a company listed). The S&P 500 row is today's members, weighted by today's market value, so early years show the companies that became today's leaders. " +
      (meas === "net" ? "Net buybacks in $ billions (buybacks less new stock sold). " : meas === "payout" ? "Buybacks as % of net income. " : "Share count change in %, green = fewer shares. ") + "A white edge marks the year a row turned.</p>";
  }

  /* ---------- sectors ---------- */
  function sectorsHtml(doc) {
    var sp = (doc.headline || {}).sp500 || {}, rows = [["S&P 500", sp]].concat((doc.now.sectors || []).map(function (s) { return [s.s, s]; }));
    var h = '<table class="bh-table"><thead><tr><th class="l">Sector</th><th>Companies</th><th>Share count 1y</th><th>Median</th><th>Shrinking</th><th>Diluting</th><th>Buyback yield</th><th>Net yield</th><th>Stock pay / buybacks</th><th>Buybacks 12m</th><th>Only covering stock pay</th></tr></thead><tbody>';
    rows.forEach(function (r, i) {
      var s = r[1];
      h += "<tr" + (i === 0 ? ' class="bh-sp"' : "") + '><td class="l">' + esc(r[0]) + "</td><td>" + (s.n || 0) + '</td><td style="background:' + heat(isNum(s.mcw_sh_yoy) ? -s.mcw_sh_yoy : null, 2) + '">' + sgn(s.mcw_sh_yoy, 2, "%") +
        '</td><td style="background:' + heat(isNum(s.median_sh_yoy) ? -s.median_sh_yoy : null, 2) + '">' + sgn(s.median_sh_yoy, 1, "%") + '</td><td style="background:' + heat(isNum(s.shrinking_pct) ? s.shrinking_pct - 45 : null, 25) + '">' + pct(s.shrinking_pct) +
        '</td><td style="background:' + heat(isNum(s.diluting_pct) ? 12 - s.diluting_pct : null, 15) + '">' + pct(s.diluting_pct) + '</td><td style="background:' + heat(s.gross_yield, 3) + '">' + pct(s.gross_yield, 2) +
        '</td><td style="background:' + heat(s.net_yield, 3) + '">' + pct(s.net_yield, 2) + '</td><td style="background:' + heat(isNum(s.sbc_offset) ? 40 - s.sbc_offset : null, 40) + '">' + pct(s.sbc_offset) +
        "</td><td>" + usd(s.bb_usd) + "</td><td>" + (((s.flags || {}).SBC_WASH) || 0) + "</td></tr>";
    });
    return h + '</tbody></table><p class="bh-note">Share count change weighted by market value. Shrinking = 1% fewer shares or more on a year; diluting = 2% more or more. Yields are 12 months of buybacks (net = less new stock sold) over market value.</p>';
  }

  /* ---------- Fed Z.1 ---------- */
  function fedHtml(doc, phone) {
    var z = doc.z1 || {}, ys = (z.years || []).filter(function (r) { return r[0] >= 1980; });
    if (!ys.length) return '<p class="bh-warn">The Fed series did not load this time.</p>';
    var W = 1000, H = phone ? 300 : 260, pad = 34, mx = 0, mn = 0;
    ys.forEach(function (r) { mx = Math.max(mx, r[1]); mn = Math.min(mn, r[1]); });
    var span = (mx - mn) || 1, bw = (W - pad - 4) / ys.length, y0 = 8 + (H - 28) * mx / span;
    var s = '<svg class="bh-fed" viewBox="0 0 ' + W + " " + H + '" preserveAspectRatio="none" role="img" aria-label="US companies net buybacks by year">';
    s += '<line x1="' + pad + '" x2="' + W + '" y1="' + y0.toFixed(1) + '" y2="' + y0.toFixed(1) + '" stroke="#444"></line>';
    [mx, mn].forEach(function (v) { s += '<text class="bh-ax" x="2" y="' + (8 + (H - 28) * (mx - v) / span + 4).toFixed(1) + '">' + Math.round(v) + "</text>"; });
    ys.forEach(function (r, i) {
      var x = pad + i * bw, h = (H - 28) * Math.abs(r[1]) / span, y = r[1] >= 0 ? y0 - h : y0;
      s += '<rect x="' + (x + 1).toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + Math.max(1, bw - 2).toFixed(1) + '" height="' + Math.max(0.5, h).toFixed(1) + '" fill="' + (r[0] < 1996 ? "#3b3b3b" : r[1] >= 0 ? "#16a36e" : "#cd4034") + '" opacity="' + (r[2] < 4 ? 0.55 : 1) + '"><title>' + r[0] + ": $" + Math.round(r[1]) + "bn net buybacks" + (r[2] < 4 ? " (" + r[2] + " quarters so far)" : "") + (isNum(r[3]) ? ", " + sgn(r[3], 0) + "bn on the year before" : "") + "</title></rect>";
      if (r[0] % 5 === 0) s += '<text class="bh-ax" x="' + (x + bw / 2).toFixed(1) + '" y="' + (H - 4) + '" text-anchor="middle">' + r[0] + "</text>";
    });
    s += "</svg>";
    var strip = '<table class="bh-table bh-years"><thead><tr><th class="l bh-stick">$bn a year</th>' + ys.filter(function (r) { return r[0] >= 1996; }).map(function (r) { return "<th>" + r[0] + (r[2] < 4 ? "*" : "") + "</th>"; }).join("") + "</tr></thead><tbody>";
    strip += '<tr class="bh-sp"><td class="l bh-stick">Net buybacks</td>' + ys.filter(function (r) { return r[0] >= 1996; }).map(function (r) { return '<td style="background:' + heat(r[1], 600) + '">' + Math.round(r[1]) + "</td>"; }).join("") + "</tr>";
    strip += '<tr class="bh-sub"><td class="l bh-stick">Change on the year before</td>' + ys.filter(function (r) { return r[0] >= 1996; }).map(function (r) { return '<td style="background:' + heat(r[3], 200) + '">' + (isNum(r[3]) ? sgn(r[3], 0) : "") + "</td>"; }).join("") + "</tr></tbody></table>";
    var q = (z.quarters || []).slice(-12);
    var qs = '<table class="bh-table"><thead><tr><th class="l">Quarter</th>' + q.map(function (r) { var m = +r[0].slice(5, 7); return "<th>Q" + Math.ceil(m / 3) + " " + r[0].slice(2, 4) + "</th>"; }).join("") + '</tr></thead><tbody><tr><td class="l">$bn</td>' + q.map(function (r) { return '<td style="background:' + heat(r[1], 180) + '">' + Math.round(r[1]) + "</td>"; }).join("") + "</tr></tbody></table>";
    return s + strip + qs + '<p class="bh-note">All US nonfinancial companies, listed or not (Fed Z.1, FRED ' + esc(z.series || "") + "): stock retired through buybacks and takeovers paid in cash, less new stock sold. Above zero = more retired than sold. * = year to date.</p>";
  }

  function detailHtml(doc, yd, t) {
    var all = [].concat(nowRows(doc, "sp500"), nowRows(doc, "issuers"), nowRows(doc, "others")), r = null;
    for (var i = 0; i < all.length; i++) if (all[i][0] === t) { r = all[i]; break; }
    var c = function (n) { return col(doc, n); }, h = "";
    if (r) {
      h += "<b>" + esc(t) + "</b> " + esc(r[c("name")] || "") + " · " + usd(r[c("mc")]) + " · shares " + sgn(r[c("sh_yoy")], 2, "%") + " on a year, " + sgn(r[c("sh_3y")], 2, "%") + " a year over 3 · buybacks " + usd(r[c("bb_usd")]) +
        " (" + pct(r[c("gross_yield")], 2) + "), new stock " + usd(r[c("iss_usd")]) + ", stock pay " + usd(r[c("sbc_usd")]) + " · " + esc(READS[r[c("read")]] || "no read") +
        ((r[c("flags")] || []).length ? " · " + esc(r[c("flags")].map(function (f) { return FLAGS[f] || f; }).join(", ")) : "") + (r[c("through")] ? " · 12 months to " + esc(r[c("through")]) : "");
    }
    if (yd && yd.rows) {
      var k = -1;
      for (var j = 0; j < yd.rows.length; j++) if (yd.rows[j][0] === t) { k = j; break; }
      if (k >= 0) {
        var ys = yd.years, cells = "";
        ys.forEach(function (y, i) {
          var v = yd.chg[k][i], b = yd.bb_musd[k][i];
          if (!isNum(v) && !isNum(b)) return;
          cells += '<td style="background:' + heat(isNum(v) && Math.abs(v) <= 40 ? -v : null, 4) + '" title="' + y + ": buybacks " + (isNum(b) ? usd(b * 1e6) : "n/a") + '"><div>' + y + "</div>" + (isNum(v) ? sgn(v, 1) : "–") + "</td>";
        });
        if (cells) h += '<div class="bh-scroll"><table class="bh-table bh-strip"><tbody><tr>' + cells + '</tr></tbody></table></div><div class="bh-note">Share count change by fiscal year (hover for buybacks).</div>';
      }
    }
    return h || esc(t) + ": no figures.";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    if (!$("bh")) return;
    var S = { view: "now", uni: "sp500", m: "sh_yoy", ym: "chg", mode: "level", all: false, yall: false, doc: null, yd: null, pick: null };
    var phone = function () { return (win.innerWidth || 1200) < 640; };
    function get(path) {
      return win.fetch("/" + path + "?t=" + Date.now(), { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); })
        .catch(function () { return win.fetch("https://justhodl.ai/" + path + "?t=" + Date.now()).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); });
    }
    function pressed(attr, val) {
      Array.prototype.forEach.call(d.querySelectorAll("[" + attr + "]"), function (b) { b.setAttribute("aria-pressed", String(b.getAttribute(attr) === val)); });
    }
    function draw() {
      var doc = S.doc;
      if (!doc) return;
      pressed("data-bh-view", S.view); pressed("data-bh-uni", S.uni); pressed("data-bh-m", S.m); pressed("data-bh-ym", S.ym); pressed("data-bh-mode", S.mode);
      VIEWS.forEach(function (v) { var el = $("bh-v-" + v[0]); if (el) el.hidden = v[0] !== S.view; });
      if (S.view === "now") { $("bh-map").innerHTML = nowMap(doc, S.uni, S.m, phone()); $("bh-list").innerHTML = nowTable(doc, S.uni, S.all); }
      else if (S.view === "years") $("bh-years").innerHTML = yearsHtml(doc, S.yd, S.ym, S.mode, S.yall);
      else if (S.view === "sectors") $("bh-sectors").innerHTML = sectorsHtml(doc);
      else $("bh-fed").innerHTML = fedHtml(doc, phone());
      if (S.pick) { $("bh-detail").hidden = false; $("bh-detail").innerHTML = detailHtml(doc, S.yd, S.pick); }
    }
    function loadYears() {
      if (S.yd || !S.doc) return;
      get(S.doc.years_doc || "data/buyback-heat/years.json").then(function (yd) { S.yd = yd; draw(); })
        .catch(function () { S.yd = { rows: [] }; draw(); });
    }
    $("bh").addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-bh-view],[data-bh-uni],[data-bh-m],[data-bh-ym],[data-bh-mode],[data-bh-all],[data-bh-yall],[data-bh-t]") : null;
      if (!t) return;
      if (t.hasAttribute("data-bh-all")) S.all = true;
      if (t.hasAttribute("data-bh-yall")) S.yall = true;
      ["view", "uni", "m", "ym", "mode"].forEach(function (k) { if (t.hasAttribute("data-bh-" + k)) S[k] = t.getAttribute("data-bh-" + k); });
      if (t.hasAttribute("data-bh-uni")) S.all = false;
      if (t.hasAttribute("data-bh-t")) { S.pick = t.getAttribute("data-bh-t"); loadYears(); }
      if (S.view === "years") loadYears();
      draw();
    });
    $("bh").addEventListener("mouseover", function (e) {
      var t = e.target.closest ? e.target.closest("[data-bh-tip]") : null, tip = $("bh-tip");
      if (t && tip) tip.textContent = t.getAttribute("data-bh-tip");
    });
    get(DOC).then(function (doc) {
      S.doc = doc;
      $("bh-read").textContent = (doc.headline || {}).text || "";
      $("bh-tiles").innerHTML = tilesHtml(doc);
      $("bh-status").innerHTML = statusHtml(doc);
      draw();
      loadYears();
    }).catch(function () { $("bh-status").innerHTML = '<span class="bh-warn">The buyback heat maps did not load. They are rebuilt every morning at 09:05 UTC.</span>'; });
  }

  return { mount: mount, squarify: squarify, treemapSvg: treemapSvg, heat: heat, tilesHtml: tilesHtml, statusHtml: statusHtml, nowMap: nowMap, nowTable: nowTable,
           yearsHtml: yearsHtml, sectorsHtml: sectorsHtml, fedHtml: fedHtml, detailHtml: detailHtml, VIEWS: VIEWS, MEASURES: MEASURES, UNIVERSES: UNIVERSES };
});
