/* jh-smart-money-heat.js - the smart money heat maps on the ETF holdings desk (etf-holdings-desk.html).
 *
 * Khalid, 2026-12-16: "the stock and etf concentration which are hold by most managers. Include money market and bonds
 * and crypto and commodities and metals. Inflows between money market, bonds and stocks ... risk on or risk off. Which
 * new stocks and etfs is smart money buying which are they selling. Which are they accumulating, which are they
 * distributing. New stocks and etfs they just starting to accumuate. All of the above should be in heatmaps".
 *
 * Reads justhodl-smart-money-heat's data/smart-money-heat.json and draws five views, every one a heat map:
 *   risk on / risk off (fund flows by bucket now, Fed Z.1 flows by year since 1996, recent quarters, money funds),
 *   crowded stocks and crowded funds (share of 13F managers holding, a quarter and a year back, quarter by quarter),
 *   stocks held by the most ETFs, the five smart money boards for stocks and for funds, and every market by leg.
 * Tiles open the stock or the fund further down the desk. It sends nothing anywhere.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHSmartMoneyHeat = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOC = "data/smart-money-heat.json";
  var VIEWS = [["risk", "Risk on / risk off"], ["stocks", "Crowded stocks"], ["funds", "Crowded funds"], ["boards", "Buying and selling"], ["markets", "Every market"]];
  var BOARDS = [["buying", "Buying"], ["selling", "Selling"], ["accumulating", "Accumulating"], ["distributing", "Distributing"], ["starting", "Just starting to accumulate"]];
  var WIN = [["w1", "p1", "1 day", 0.3], ["w5", "p5", "1 week", 1], ["w20", "p20", "1 month", 3], ["w60", "p60", "3 months", 6]];
  var LEGS = [["positioning", "Futures positioning (CFTC)"], ["flows", "Fund flows"], ["tape", "Tape"], ["inst13f", "13F managers"], ["exchange", "Exchange flows"]];
  var CLS = { stocks: "Stocks", bonds: "Bonds and T-bills", currencies: "Currencies", crypto: "Crypto", metals: "Metals", energy: "Energy", commodities: "Commodities", farm: "Farm goods", volatility: "Volatility", real_estate: "Real estate" };
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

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
  function bn(v) { return isNum(v) ? (v < 0 ? "−$" : "$") + Math.abs(v).toLocaleString("en-US", { maximumFractionDigits: Math.abs(v) >= 100 ? 0 : 1 }) + "bn" : "–"; }
  function sgn(v, d, unit) { return isNum(v) ? (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(d) + (unit || "") : "–"; }
  function day(s) { var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(s || ""); return m ? MONTHS[+m[2] - 1] + " " + (+m[3]) + ", " + m[1] : (s || ""); }
  function qlabel(s) { var m = /^(\d{4})-(\d{2})/.exec(s || ""); return m ? "Q" + Math.ceil(+m[2] / 3) + " " + m[1].slice(2) : s; }

  /* Diverging colour: red for selling and outflows, green for buying and inflows, dark at zero. */
  function heat(v, scale) {
    if (!isNum(v) || !scale) return "#1c1a14";
    var t = Math.max(-1, Math.min(1, v / scale)), a = Math.pow(Math.abs(t), 0.8);
    var z = [36, 33, 26], to = t >= 0 ? [22, 163, 110] : [205, 64, 52];
    var c = z.map(function (x, i) { return Math.round(x + (to[i] - x) * a); });
    return "rgb(" + c.join(",") + ")";
  }
  function level(v, lo, hi) {   // sequential amber for how crowded
    if (!isNum(v)) return "#1c1a14";
    var t = Math.max(0, Math.min(1, (v - lo) / ((hi - lo) || 1)));
    var z = [36, 33, 26], to = [240, 180, 41];
    return "rgb(" + z.map(function (x, i) { return Math.round(x + (to[i] - x) * t); }).join(",") + ")";
  }
  function quantileAbs(vals, q) {
    var a = vals.filter(isNum).map(Math.abs).sort(function (x, y) { return x - y; });
    if (!a.length) return 1;
    return a[Math.min(a.length - 1, Math.floor(q * (a.length - 1)))] || a[a.length - 1] || 1;
  }

  /* Squarified treemap (Bruls, Huizing, van Wijk). items: [{size}]; returns rects {x, y, w, h, item} in the order given,
   * largest first, so the leaders sit top left. */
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

  /* items: {key, label, sub, size, value, tip, link, group}. opts: {scale, color: "heat"|"level", lo, hi, height, grouped}. */
  function treemapSvg(items, opts) {
    opts = opts || {};
    var W = 1000, H = opts.height || 520, rects = [], groups = [];
    if (opts.grouped) {
      var by = {}, order = [];
      items.forEach(function (d) { var g = d.group || "Other"; if (!by[g]) { by[g] = []; order.push(g); } by[g].push(d); });
      var gs = order.map(function (g) { return { key: g, size: by[g].reduce(function (s, d) { return s + (d.size || 0); }, 0) }; });
      squarify(gs, 0, 0, W, H).forEach(function (g) {
        groups.push(g);
        rects = rects.concat(squarify(by[g.item.key], g.x + 1, g.y + 15, g.w - 2, g.h - 16));
      });
    } else rects = squarify(items, 0, 0, W, H);
    var fill = function (d) { return opts.color === "level" ? level(d.value, opts.lo, opts.hi) : heat(d.value, opts.scale); };
    var s = '<svg class="smh-tm" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opts.label || "heat map") + '" preserveAspectRatio="none">';
    groups.forEach(function (g) {
      s += '<rect x="' + g.x.toFixed(1) + '" y="' + g.y.toFixed(1) + '" width="' + g.w.toFixed(1) + '" height="' + g.h.toFixed(1) + '" fill="#12110c" stroke="#3a3628"></rect>';
      if (g.w > 60) s += '<text class="smh-gl" x="' + (g.x + 4).toFixed(1) + '" y="' + (g.y + 11).toFixed(1) + '">' + esc(g.item.key) + "</text>";
    });
    rects.forEach(function (r) {
      var d = r.item, big = r.w > 34 && r.h > 17, two = r.w > 46 && r.h > 32;
      s += '<g class="smh-tile" data-smh-tip="' + esc(d.tip || d.label) + '"' + (d.link ? ' data-smh-link="' + esc(d.link) + '"' : "") + ">" +
        '<rect x="' + r.x.toFixed(1) + '" y="' + r.y.toFixed(1) + '" width="' + Math.max(0, r.w - 1).toFixed(1) + '" height="' + Math.max(0, r.h - 1).toFixed(1) + '" fill="' + fill(d) + '"><title>' + esc(d.tip || d.label) + "</title></rect>";
      if (big) {
        var fit = function (txt, room) { return room / (Math.max(2, String(txt).length) * 0.62); };
        var fs = Math.max(9, Math.min(20, fit(d.label, r.w - 6), r.h / 2.4));
        s += '<text class="smh-tl" x="' + (r.x + r.w / 2).toFixed(1) + '" y="' + (r.y + r.h / 2 + (two ? -2 : fs / 3)).toFixed(1) + '" font-size="' + fs.toFixed(1) + '" text-anchor="middle">' + esc(d.label) + "</text>";
        var ss = Math.min(fs * 0.62, fit(d.sub || "", r.w - 6));
        if (two && d.sub && ss >= 7) s += '<text class="smh-ts" x="' + (r.x + r.w / 2).toFixed(1) + '" y="' + (r.y + r.h / 2 + fs * 0.85).toFixed(1) + '" font-size="' + ss.toFixed(1) + '" text-anchor="middle">' + esc(d.sub) + "</text>";
      }
      s += "</g>";
    });
    return s + "</svg>";
  }

  function legend(left, right, mid) {
    return '<div class="smh-legend"><span>' + esc(left) + '</span><i class="smh-bar"></i><span>' + esc(right) + "</span>" + (mid ? '<span class="smh-mid">' + esc(mid) + "</span>" : "") + "</div>";
  }

  /* ---------- risk on / risk off ---------- */
  function riskTiles(doc) {
    return (doc.risk || []).map(function (r) {
      var cls = r.verdict === "RISK ON" ? "eh-up" : r.verdict === "RISK OFF" ? "eh-down" : "";
      var u = r.usd || {};
      return '<div class="ws-tile" style="background:' + heat(r.score, 100) + '22"><div class="ws-tl">Last ' + esc(r.label) + '</div><div class="ws-tv ' + cls + '">' + esc(r.verdict) + (isNum(r.score) ? ' <span class="smh-score">' + sgn(r.score, 0) + "</span>" : "") + "</div>" +
        (isNum(r.stocks_share) ? '<div class="ws-ts"><b>' + Math.round(r.stocks_share) + " of every $100</b> that moved went to stock funds; their size alone would give " + Math.round(r.stocks_size) + ". Read " + esc(r.basis || "") + ".</div>" : "") +
        '<div class="ws-ts">Stock funds ' + usd(u.Stocks) + " (" + sgn(r.stocks_pct, 2, "%") + ") · bond funds " + usd(u.Bonds) + " (" + sgn(r.bonds_pct, 2, "%") + ") · money market and T-bill funds " + usd(u["Money market"]) + " (" + sgn(r.money_pct, 2, "%") + ")</div></div>";
    }).join("");
  }

  function flowGridHtml(doc) {
    var rows = doc.buckets || [], groups = {};
    (doc.groups || []).forEach(function (g) { groups[g.group] = g; });
    var h = '<table class="ws-table smh-grid"><thead><tr><th class="l">Where the money went</th><th>Funds</th><th>Assets</th>' + WIN.map(function (w) { return "<th>" + w[2] + "</th>"; }).join("") + "</tr></thead><tbody>";
    var last = null;
    rows.forEach(function (r) {
      if (r.group !== last) {
        last = r.group;
        var g = groups[r.group] || {};
        h += '<tr class="smh-ghead"><td class="l"><b>' + esc(r.group) + "</b></td><td>" + (g.n || "") + "</td><td>" + usd(g.aum) + "</td>" +
          WIN.map(function (w) { return cell(g[w[0]], g[w[1]], w[3]); }).join("") + "</tr>";
      }
      h += '<tr><td class="l smh-ind" title="Largest: ' + esc((r.top || []).join(", ")) + '">' + esc(r.bucket) + ' <span class="eh-sub">' + esc((r.top || []).slice(0, 2).join(" ")) + "</span></td><td>" + r.n + "</td><td>" + usd(r.aum) + "</td>" +
        WIN.map(function (w) { return cell(r[w[0]], r[w[1]], w[3]); }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
    function cell(d, p, scale) {
      return '<td class="smh-c" style="background:' + heat(p, scale) + '" title="' + esc(sgn(p, 2, "% of assets")) + '">' + usd(d) + '<span class="smh-p">' + sgn(p, 2, "%") + "</span></td>";
    }
  }

  function yearsHtml(doc, mode) {
    var rows = doc.flows_years || [];
    if (!rows.length) return '<p class="ws-note">The Fed\'s fund flow figures did not load this time.</p>';
    var years = {};
    rows.forEach(function (r) { r.years.forEach(function (c) { years[c.y] = 1; }); });
    var ys = Object.keys(years).map(Number).sort(function (a, b) { return a - b; });
    var h = '<table class="ws-table smh-grid smh-years"><thead><tr><th class="l smh-stick">' + (mode === "yoy" ? "Change vs the year before" : "Net buying, $bn a year") + "</th>" + ys.map(function (y) { return "<th>" + y + "</th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      var by = {};
      r.years.forEach(function (c) { by[c.y] = c; });
      var vals = r.years.map(function (c) { return mode === "yoy" ? c.yoy_b : c.pct; });
      var scale = quantileAbs(vals, 0.9);
      h += '<tr><td class="l smh-stick"><b>' + esc(r.cls) + "</b></td>" + ys.map(function (y) {
        var c = by[y];
        if (!c) return "<td></td>";
        var v = mode === "yoy" ? c.yoy_b : c.pct, txt = mode === "yoy" ? sgn(c.yoy_b, 0) : (c.flow_b < 0 ? "−" : "") + Math.abs(c.flow_b).toFixed(0);
        var tip = r.cls + " " + y + ": " + bn(c.flow_b) + (isNum(c.pct) ? " (" + sgn(c.pct, 1, "% of assets") + ")" : "") + (isNum(c.yoy_b) ? ", " + sgn(c.yoy_b, 0) + "bn vs " + (y - 1) : "") + (c.quarters ? " · " + c.quarters + " quarters so far" : "");
        return '<td class="smh-c" style="background:' + heat(v, scale) + '" title="' + esc(tip) + '">' + txt + (c.quarters ? "*" : "") + "</td>";
      }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function quartersHtml(doc) {
    var rows = doc.flows_quarters || [];
    if (!rows.length) return "";
    var qs = rows[0].q.map(function (x) { return x.d; });
    var h = '<table class="ws-table smh-grid"><thead><tr><th class="l">Net buying, $bn at an annual rate</th>' + qs.map(function (d) { return "<th>" + qlabel(d) + "</th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      var scale = quantileAbs(r.q.map(function (x) { return x.flow_b; }), 0.9), by = {};
      r.q.forEach(function (x) { by[x.d] = x.flow_b; });
      h += '<tr><td class="l"><b>' + esc(r.cls) + "</b></td>" + qs.map(function (d) { var v = by[d]; return '<td class="smh-c" style="background:' + heat(v, scale) + '">' + (isNum(v) ? (v < 0 ? "−" : "") + Math.abs(v).toFixed(0) : "") + "</td>"; }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function moneyFundsHtml(doc) {
    var wk = (doc.mmf || {}).weekly || [], mo = (doc.mmf || {}).monthly || [];
    var h = "";
    if (wk.length) {
      var chg = wk.map(function (w, i) { return isNum(w.mmf_wow_b) ? w.mmf_wow_b : (i && isNum(w.mmf_b) && isNum(wk[i - 1].mmf_b) ? w.mmf_b - wk[i - 1].mmf_b : null); });
      var sc = quantileAbs(chg, 0.9);
      h += '<table class="ws-table smh-grid"><thead><tr><th class="l">Money fund assets, week (ICI)</th>' + wk.map(function (w) { return "<th>" + esc(day(w.d).replace(/, \d{4}$/, "")) + "</th>"; }).join("") + "</tr></thead><tbody>" +
        '<tr><td class="l">Change in the week</td>' + chg.map(function (v, i) { return '<td class="smh-c" style="background:' + heat(v, sc) + '" title="' + esc("Assets " + bn(wk[i].mmf_b)) + '">' + (isNum(v) ? sgn(v, 0) : "") + "</td>"; }).join("") + "</tr>" +
        (wk.some(function (w) { return isNum(w.eq_dom_flow_b); }) ? '<tr><td class="l">US stock funds (mutual funds and ETFs)</td>' + wk.map(function (w) { return '<td class="smh-c" style="background:' + heat(w.eq_dom_flow_b, 10) + '">' + (isNum(w.eq_dom_flow_b) ? sgn(w.eq_dom_flow_b, 1) : "") + "</td>"; }).join("") + "</tr>" : "") +
        (wk.some(function (w) { return isNum(w.bond_flow_b); }) ? '<tr><td class="l">Bond funds</td>' + wk.map(function (w) { return '<td class="smh-c" style="background:' + heat(w.bond_flow_b, 10) + '">' + (isNum(w.bond_flow_b) ? sgn(w.bond_flow_b, 1) : "") + "</td>"; }).join("") + "</tr>" : "") +
        "</tbody></table>";
    }
    if (mo.length) {
      var sm = quantileAbs(mo.map(function (m) { return m.chg_b; }), 0.9);
      h += '<table class="ws-table smh-grid eh-gap"><thead><tr><th class="l">Money fund assets, month (SEC filings)</th>' + mo.map(function (m) { return "<th>" + esc(MONTHS[+m.m.slice(5, 7) - 1] + " " + m.m.slice(2, 4)) + "</th>"; }).join("") + "</tr></thead><tbody>" +
        '<tr><td class="l">Change in the month, $bn</td>' + mo.map(function (m) { return '<td class="smh-c" style="background:' + heat(m.chg_b, sm) + '" title="' + esc("Assets " + bn(m.assets_b) + ", " + sgn(m.yoy_pct, 1, "% over a year")) + '">' + (isNum(m.chg_b) ? sgn(m.chg_b, 0) : "") + "</td>"; }).join("") + "</tr>" +
        '<tr><td class="l">Over a year</td>' + mo.map(function (m) { return '<td class="smh-c" style="background:' + heat(m.yoy_pct, 25) + '">' + (isNum(m.yoy_pct) ? sgn(m.yoy_pct, 0, "%") : "") + "</td>"; }).join("") + "</tr></tbody></table>";
    }
    return h;
  }

  /* ---------- crowding ---------- */
  function crowdItems(rows, mode, isFund) {
    return (rows || []).map(function (c) {
      var v = mode === "year" ? c.dy : c.dq;
      return { key: c.t, label: c.t, sub: (isNum(c.pct) ? c.pct.toFixed(0) + "%" : "") + " " + sgn(v, 1, "pp"), size: c.pct, value: v, group: c.group,
               link: (isFund ? "f=" : "s=") + c.t,
               tip: c.t + " · " + (c.n || "") + " · held by " + (isNum(c.pct) ? c.pct.toFixed(1) : "–") + "% of 13F managers (" + (c.h || 0).toLocaleString("en-US") + ") · " +
                 sgn(c.dq, 2, " pp since last quarter") + " · " + sgn(c.dy, 2, " pp over a year") + " · " + (c.new || 0) + " new holders · net " + usd(c.net) + (c.bucket ? " · " + c.bucket : "") };
    });
  }

  function crowdMap(doc, kind, mode) {
    var rows = ((doc.crowd || {})[kind === "funds" ? "etfs" : "stocks"]) || [];
    var items = crowdItems(rows, mode, kind === "funds");
    var vals = items.map(function (d) { return d.value; });
    var scale = Math.max(0.5, quantileAbs(vals, 0.9));
    return treemapSvg(items, { scale: scale, grouped: kind === "funds", label: kind === "funds" ? "Funds held by the most 13F managers" : "Stocks held by the most 13F managers", height: kind === "funds" ? 600 : 540 }) +
      legend("fewer managers hold it", "more managers hold it", "tile size: share of all 13F managers holding · colour: change " + (mode === "year" ? "over a year" : "since last quarter"));
  }

  function etfOwnedMap(doc) {
    var rows = ((doc.crowd || {}).etf_owned) || [];
    var items = rows.map(function (r) {
      return { key: r.t, label: r.t, sub: r.funds + " funds", size: r.funds, value: r.net_pct, link: "s=" + r.t,
               tip: r.t + " · " + (r.n || "") + " · held by " + r.funds + " ETFs (" + (r.a_funds || 0) + " active) · ETFs own " + (isNum(r.out) ? r.out.toFixed(1) + "% of its shares" : "–") + " · funds' own net buying " + usd(r.net) + " (" + sgn(r.net_pct, 2, "%") + ")" };
    });
    return treemapSvg(items, { scale: Math.max(0.05, quantileAbs(items.map(function (d) { return d.value; }), 0.9)), label: "Stocks held by the most ETFs", height: 460 }) +
      legend("funds cut it", "funds added it", "tile size: number of ETFs holding it · colour: what the funds bought or cut beyond their own flows");
  }

  function crowdGridHtml(doc, kind) {
    var g = (doc.crowd || {}).grid || {}, qs = g.quarters || [], rows = g[kind === "funds" ? "etfs" : "stocks"] || [];
    if (!rows.length) return "";
    var h = '<table class="ws-table smh-grid"><thead><tr><th class="l smh-stick">Share of 13F managers holding</th>' + qs.map(function (q) { return "<th>" + qlabel(q) + "</th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (r) {
      h += '<tr><td class="l smh-stick"><a class="eh-open" href="#' + (kind === "funds" ? "f=" : "s=") + esc(r.t) + '">' + esc(r.t) + '</a> <span class="eh-sub eh-name">' + esc(r.n || "") + "</span></td>" +
        r.pct.map(function (v, i) {
          var yb = i >= 4 ? r.pct[i - 4] : null, d = isNum(v) && isNum(yb) ? v - yb : null;
          return '<td class="smh-c" style="background:' + heat(d, 6) + '" title="' + esc(qlabel(qs[i]) + ": " + (isNum(v) ? v.toFixed(1) + "% of managers" : "–") + (isNum(d) ? ", " + sgn(d, 1, " pp over a year") : "")) + '">' + (isNum(v) ? v.toFixed(0) : "") + "</td>";
        }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  /* ---------- boards ---------- */
  function boardItems(rows, kind) {
    return (rows || []).map(function (x) {
      var size = kind === "funds" ? Math.sqrt(x.size || 0) : Math.sqrt(x.size || 0);
      return { key: x.t, label: x.t, sub: sgn(x.score, 0), size: size, value: x.score, group: x.group, link: (kind === "funds" ? "f=" : "s=") + x.t,
               tip: x.t + " · " + (x.n || "") + " · smart money score " + sgn(x.score, 0) + (isNum(x.held) ? " (held " + sgn(x.held, 0) + " lately)" : "") +
                 (kind === "funds" ? " · " + (x.bucket || "") + " · flows " + sgn(x.p20, 2, "% in a month") : " · 13F managers net " + usd(x.net13)) + (x.why ? " · " + x.why : "") };
    });
  }

  function boardsHtml(doc, kind) {
    var b = ((doc.boards || {})[kind === "funds" ? "etfs" : "stocks"]) || {};
    return '<div class="smh-boards">' + BOARDS.map(function (k) {
      var rows = b[k[0]] || [];
      return '<div class="ws-chartwrap" data-smh-board="' + k[0] + '"><h3 class="ws-h4">' + esc(k[1]) + ' <span class="ws-count">' + rows.length + "</span></h3>" +
        (rows.length ? treemapSvg(boardItems(rows, kind), { scale: 100, label: k[1], height: 360 }) : '<p class="ws-note">None today.</p>') + "</div>";
    }).join("") + "</div>" + legend("selling", "buying", "tile size: market value · colour: smart money score, −100 to +100");
  }

  /* ---------- every market ---------- */
  function marketsHtml(doc) {
    var rows = doc.markets || [], labels = doc.leg_labels || {};
    var h = '<table class="ws-table smh-grid"><thead><tr><th class="l">Market</th><th>Score</th>' + LEGS.map(function (l) { return "<th>" + esc(labels[l[0]] || l[1]) + "</th>"; }).join("") + "</tr></thead><tbody>";
    var last = null;
    rows.forEach(function (m) {
      if (m.cls !== last) { last = m.cls; h += '<tr class="smh-ghead"><td class="l" colspan="' + (LEGS.length + 2) + '"><b>' + esc(CLS[m.cls] || m.cls) + "</b></td></tr>"; }
      h += '<tr><td class="l">' + esc(m.name) + '</td><td class="smh-c" style="background:' + heat(m.score, 100) + '">' + sgn(m.score, 0) + "</td>" +
        LEGS.map(function (l) { var v = (m.legs || {})[l[0]]; return '<td class="smh-c" style="background:' + heat(v, 1) + '" title="' + esc(((m.why || {})[l[0]]) || "not read") + '">' + (isNum(v) ? sgn(v * 100, 0) : "") + "</td>"; }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function statusHtml(doc) {
    var r = (doc.risk || [])[2] || {};
    return "<b>" + esc(r.verdict || "") + "</b> over the last month by fund flows. 13F holdings as of <b>" + esc(day(doc.period_13f)) + "</b> (" + (doc.filers || 0).toLocaleString("en-US") +
      " managers), fund flows and smart money scores as of <b>" + esc(day(doc.as_of)) + "</b>, futures positioning week of " + esc(day(doc.cot_date)) + ". Updated " + esc(day((doc.generated_at || "").slice(0, 10))) + "." +
      ((doc.missing || []).length ? ' <span class="ws-warn">Not read this time: ' + esc(doc.missing.join(", ")) + ".</span>" : "");
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    if (!$("smh-host")) return;
    var S = { view: "risk", years: "flow", stocks: "quarter", funds: "quarter", board: "stocks", doc: null };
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
      pressed("data-smh-view", S.view);
      VIEWS.forEach(function (v) { var el = $("smh-v-" + v[0]); if (el) el.hidden = v[0] !== S.view; });
      if (S.view === "risk") {
        $("smh-risk").innerHTML = riskTiles(doc);
        $("smh-flows").innerHTML = flowGridHtml(doc);
        pressed("data-smh-years", S.years);
        $("smh-years").innerHTML = yearsHtml(doc, S.years);
        $("smh-quarters").innerHTML = quartersHtml(doc);
        $("smh-mmf").innerHTML = moneyFundsHtml(doc);
      } else if (S.view === "stocks") {
        pressed("data-smh-stocks", S.stocks);
        $("smh-crowd-stocks").innerHTML = crowdMap(doc, "stocks", S.stocks);
        $("smh-etf-owned").innerHTML = etfOwnedMap(doc);
        $("smh-grid-stocks").innerHTML = crowdGridHtml(doc, "stocks");
      } else if (S.view === "funds") {
        pressed("data-smh-funds", S.funds);
        $("smh-crowd-funds").innerHTML = crowdMap(doc, "funds", S.funds);
        $("smh-grid-funds").innerHTML = crowdGridHtml(doc, "funds");
      } else if (S.view === "boards") {
        pressed("data-smh-board", S.board);
        $("smh-boards").innerHTML = boardsHtml(doc, S.board);
      } else {
        $("smh-markets").innerHTML = marketsHtml(doc);
      }
    }
    $("smh-host").addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-smh-view],[data-smh-years],[data-smh-stocks],[data-smh-funds],[data-smh-board],[data-smh-link]") : null;
      if (!t) return;
      if (t.hasAttribute("data-smh-link")) { win.location.hash = t.getAttribute("data-smh-link"); return; }
      ["view", "years", "stocks", "funds", "board"].forEach(function (k) { if (t.hasAttribute("data-smh-" + k)) S[k] = t.getAttribute("data-smh-" + k); });
      draw();
    });
    $("smh-host").addEventListener("mouseover", function (e) {
      var t = e.target.closest ? e.target.closest("[data-smh-tip]") : null, tip = $("smh-tip");
      if (t && tip) tip.textContent = t.getAttribute("data-smh-tip");
    });
    get(DOC).then(function (doc) { S.doc = doc; $("smh-status").innerHTML = statusHtml(doc); draw(); })
      .catch(function () { $("smh-status").innerHTML = '<span class="ws-warn">The smart money heat maps did not load. They are rebuilt every day after the close.</span>'; });
  }

  return { mount: mount, squarify: squarify, treemapSvg: treemapSvg, heat: heat, level: level, riskTiles: riskTiles, flowGridHtml: flowGridHtml,
           yearsHtml: yearsHtml, quartersHtml: quartersHtml, moneyFundsHtml: moneyFundsHtml, crowdMap: crowdMap, crowdGridHtml: crowdGridHtml,
           etfOwnedMap: etfOwnedMap, boardsHtml: boardsHtml, marketsHtml: marketsHtml, statusHtml: statusHtml, VIEWS: VIEWS, BOARDS: BOARDS };
});
