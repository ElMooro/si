/* jh-crops.js 1.0.0 - Crop book page (crops.html): world supply, use and stocks of 13 crops from USDA's records, stocks-to-use
   against price, the biggest producers, exporters and holders, monthly revisions. Reads /data/crop-book.json and
   /data/crop-book/c/<crop>.json from justhodl-crop-book. Bloomberg CROP / WASDE for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function n1(v, d) { return v == null || !isFinite(v) ? "–" : Number(v).toLocaleString("en-US", { minimumFractionDigits: d == null ? 1 : d, maximumFractionDigits: d == null ? 1 : d }); }
  function pct(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(1) + "%"; }
  function sg(v, unit) {
    if (v == null || !isFinite(v)) return "<span class='mut'>–</span>";
    return "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(1) + (unit || "%") + "</span>";
  }
  var TIGHT = { "very tight": "#ff5c6c", tight: "#ff9f43", normal: "#a6acb8", loose: "#4da3ff", "very loose": "#2fbf71" };

  function boardHtml(rows) {
    var h = "<table class='cr-t' data-cr-board='1'><thead><tr><th class='l'>Crop</th><th>Market year</th><th>World output</th><th>Change</th><th>World use</th><th>Change</th>" +
      "<th>Stocks to use</th><th>Without China</th><th>Change on a year</th><th>Rank since 1996</th><th>Supply read</th><th>Price</th><th>Price on a year</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      h += "<tr class='pick' data-cr-k='" + esc(r.k) + "'><th class='l'>" + esc(r.n) + "<br><span class='mut'>" + esc(r.unit) + "</span></th><td>" + esc(r.years) + "</td><td>" + n1(r.prod) + "</td><td>" + sg(r.prod_yoy) +
        "</td><td>" + n1(r.use) + "</td><td>" + sg(r.use_yoy) + "</td><td>" + pct(r.stu) + "</td><td><b>" + pct(r.stu_xc) + "</b></td><td>" + sg(r.stu_xc_chg, " pts") + "</td><td>" + (r.rank_xc == null ? "–" : Math.round(r.rank_xc) + "th pct") +
        "</td><td><span class='cr-tag' style='color:" + (TIGHT[r.tight] || "#a6acb8") + "'>" + esc(r.tight || "–") + "</span></td><td>" + (r.price == null ? "–" : "$" + n1(r.price, r.price < 10 ? 2 : 0)) + "<br><span class='mut'>" + esc(r.price_at || "") + "</span></td><td>" + sg(r.price_yoy) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* stocks-to-use (without China) as bars, the market-year price as a line on its own scale */
  function stuSvg(d, w) {
    w = w || 900;
    var rows = (d.rows || []).filter(function (r) { return r.y >= 1996 && r.stu_xc != null; });
    if (rows.length < 3) return "<p class='mut'>Too few years.</p>";
    var H = 280, L = 48, R = 56, T = 14, B = 26, n = rows.length, bw = (w - L - R) / n;
    var smax = Math.max.apply(null, rows.map(function (r) { return r.stu_xc; })) * 1.1;
    var ps = rows.filter(function (r) { return r.price; }).map(function (r) { return r.price; });
    var pmax = ps.length ? Math.max.apply(null, ps) * 1.1 : 1, pmin = ps.length ? Math.min.apply(null, ps) * 0.8 : 0;
    var Y = function (v) { return T + (H - T - B) * (1 - v / smax); }, P = function (v) { return T + (H - T - B) * (1 - (v - pmin) / (pmax - pmin || 1)); };
    var s = "<svg class='cr-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(d.n) + " stocks to use and price'>";
    for (var g = 0; g <= 4; g++) {
      var gv = smax * g / 4, gy = Y(gv);
      s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + gy.toFixed(1) + "' y2='" + gy.toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 6) + "' y='" + (gy + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(gv) + "%</text>";
      if (ps.length) s += "<text x='" + (w - R + 6) + "' y='" + (P(pmin + (pmax - pmin) * g / 4) + 4).toFixed(1) + "' class='ax'>$" + Math.round(pmin + (pmax - pmin) * g / 4) + "</text>";
    }
    var line = [];
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.15, bwi = bw * 0.7, y = Y(r.stu_xc), last = i === n - 1;
      s += "<rect x='" + x.toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + (H - B - y).toFixed(1) + "' fill='" + (last ? "#e76624" : "#4da3ff") + "' opacity='" + (last ? 1 : 0.8) +
        "' data-cr-bar='" + r.y + "' data-tip='" + esc(r.y + "/" + String((r.y + 1) % 100).padStart(2, "0") + ": stocks to use without China " + pct(r.stu_xc) + ", with China " + pct(r.stu) + (r.price ? ", price $" + n1(r.price, 0) : "") + (last ? " (USDA's projection)" : "")) + "'/>";
      if (r.price) line.push((x + bwi / 2).toFixed(1) + "," + P(r.price).toFixed(1));
      if (i % Math.ceil(n / 12) === 0 || last) s += "<text x='" + (x + bwi / 2).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + String(r.y).slice(2) + "</text>";
    });
    if (line.length > 1) s += "<polyline points='" + line.join(" ") + "' fill='none' stroke='#d28e05' stroke-width='2' data-cr-price='1'/>";
    return s + "</svg>";
  }

  /* each year as a dot: stocks-to-use (without China) across, price up; the newest year ringed */
  function curveSvg(d, w) {
    w = w || 560;
    var rows = (d.rows || []).filter(function (r) { return r.y >= 1996 && r.stu_xc != null && r.price; });
    if (rows.length < 6) return "<p class='mut'>Too few years with a price.</p>";
    var H = 300, L = 52, R = 14, T = 14, B = 34;
    var xs = rows.map(function (r) { return r.stu_xc; }), ys = rows.map(function (r) { return r.price; });
    var x0 = Math.min.apply(null, xs) * 0.9, x1 = Math.max.apply(null, xs) * 1.05, y0 = Math.min.apply(null, ys) * 0.85, y1 = Math.max.apply(null, ys) * 1.08;
    var X = function (v) { return L + (w - L - R) * (v - x0) / (x1 - x0 || 1); }, Y = function (v) { return T + (H - T - B) * (1 - (v - y0) / (y1 - y0 || 1)); };
    var s = "<svg class='cr-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='stocks to use against price'>";
    for (var g = 0; g <= 4; g++) {
      var xv = x0 + (x1 - x0) * g / 4, yv = y0 + (y1 - y0) * g / 4;
      s += "<text x='" + X(xv).toFixed(1) + "' y='" + (H - 14) + "' text-anchor='middle' class='ax'>" + Math.round(xv) + "%</text><text x='" + (L - 6) + "' y='" + (Y(yv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>$" + Math.round(yv) + "</text>";
      s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(yv).toFixed(1) + "' y2='" + Y(yv).toFixed(1) + "' stroke='#1f232c'/>";
    }
    s += "<text x='" + ((L + w - R) / 2) + "' y='" + (H - 1) + "' text-anchor='middle' class='ax'>stocks to use without China</text>";
    rows.forEach(function (r, i) {
      var last = i === rows.length - 1;
      s += "<circle cx='" + X(r.stu_xc).toFixed(1) + "' cy='" + Y(r.price).toFixed(1) + "' r='" + (last ? 6 : 4) + "' fill='" + (last ? "#e76624" : "#4da3ff") + "' " + (last ? "stroke='#fff' stroke-width='1.5'" : "opacity='0.75'") +
        " data-cr-dot='" + r.y + "' data-tip='" + esc(r.y + ": " + pct(r.stu_xc) + " stocks to use, $" + n1(r.price, 0)) + "'/>";
    });
    return s + "</svg>";
  }

  function sheetHtml(d) {
    var rows = (d.rows || []).slice(-10);
    var h = "<table class='cr-t' data-cr-sheet='1'><thead><tr><th class='l'>World, " + esc(d.unit) + "</th>" + rows.map(function (r) { return "<th>" + r.y + "/" + String((r.y + 1) % 100).padStart(2, "0") + "</th>"; }).join("") + "</tr></thead><tbody>";
    [["prod", "Output", 1], ["use", "Use", 1], ["gap", "Output minus use", 1], ["exports", "Exports", 1], ["stocks", "Ending stocks", 1], ["stu", "Stocks to use", 0], ["stocks_xc", "Stocks without China", 1], ["stu_xc", "Stocks to use without China", 0], ["yield", "Yield, per hectare", 2], ["price", "Price, market-year average", 3]].forEach(function (f) {
      h += "<tr><th class='l'>" + esc(f[1]) + "</th>" + rows.map(function (r) {
        var v = r[f[0]];
        return "<td>" + (f[2] === 0 ? pct(v) : f[2] === 3 ? (v == null ? "–" : "$" + n1(v, v < 10 ? 2 : 0)) : n1(v, f[2] === 2 ? 2 : 1)) + "</td>";
      }).join("") + "</tr>";
    });
    return h + "</tbody></table>";
  }

  function whoHtml(list, title, unit) {
    if (!list || !list.length) return "";
    return "<div class='cr-who'><h3>" + esc(title) + "</h3><table class='cr-t'><tbody>" + list.map(function (r) {
      return "<tr><th class='l'>" + esc(r.n) + "</th><td>" + n1(r.v) + "</td><td><span class='cr-bar' style='width:" + Math.max(2, Math.min(100, r.share)) + "px'></span>" + pct(r.share) + "</td><td>" + sg(r.yoy) + "</td></tr>";
    }).join("") + "</tbody></table></div>";
  }

  function usHtml(d) {
    var r = d.us || [];
    if (!r.length) return "";
    return "<table class='cr-t' data-cr-us='1'><thead><tr><th class='l'>United States</th>" + r.map(function (x) { return "<th>" + x.y + "/" + String((x.y + 1) % 100).padStart(2, "0") + "</th>"; }).join("") + "</tr></thead><tbody>" +
      [["prod", "Output"], ["use", "Use at home"], ["exports", "Exports"], ["stocks", "Ending stocks"], ["stu", "Stocks to total use"]].map(function (f) {
        return "<tr><th class='l'>" + f[1] + "</th>" + r.map(function (x) { return "<td>" + (f[0] === "stu" ? pct(x[f[0]]) : n1(x[f[0]])) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  }

  function readLine(d) {
    var n = d.now || {}, rk = d.rank || {}, t = d.test, c = d.curve;
    var s = esc(d.n) + " " + esc(d.years_label) + ": USDA sees world stocks at " + pct(n.stu_xc) + " of a year's use outside China" +
      (n.stu_chg != null ? " (" + (n.stu_chg >= 0 ? "up " : "down ") + Math.abs(n.stu_chg).toFixed(1) + " points with China on a year)" : "") +
      (rk.stu_xc != null ? ", tighter than " + Math.round(100 - rk.stu_xc) + "% of years since 1996" : "") + ".";
    if (c) s += " Since 1996 a point more of stocks to use has gone with a price " + Math.abs(c.slope_pct).toFixed(1) + "% " + (c.slope_pct < 0 ? "lower" : "higher") + " (correlation " + c.corr.toFixed(2) + ").";
    if (t) s += " After its tightest third of years the price rose the next year " + t.low_up + "% of the time, " + (t.low_avg >= 0 ? "+" : "") + t.low_avg + "% on average, against " + t.other_up + "% and " + (t.other_avg >= 0 ? "+" : "") + t.other_avg + "% otherwise (" + t.low_n + " and " + t.other_n + " years, USDA's revised numbers).";
    return s;
  }

  function revHtml(doc) {
    var r = doc.revisions || [], names = {};
    (doc.board || []).forEach(function (b) { names[b.k] = b.n; });
    if (!r.length) return "<p class='mut'>USDA's month-to-month changes show from the next monthly report on (the book keeps one copy a month; the first was taken " + esc(doc.usda_month || "") + ").</p>";
    return "<table class='cr-t' data-cr-rev='1'><thead><tr><th class='l'>Crop</th><th>Market year</th><th>Output</th><th>Use</th><th>Ending stocks</th><th>Stocks to use</th></tr></thead><tbody>" +
      r.map(function (x) { return "<tr><th class='l'>" + esc(names[x.k] || x.k) + "</th><td>" + x.y + "</td><td>" + sg(x.prod, "") + "</td><td>" + sg(x.use, "") + "</td><td>" + sg(x.stocks, "") + "</td><td>" + sg(x.stu, " pts") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  // livestock, meat and dairy (round two, 2026-12-30): calendar years, no stocks-to-use
  function meatBoardHtml(rows) {
    if (!rows || !rows.length) return "<p class='mut'>Livestock lines show after the crop book's next run.</p>";
    return "<table class='cr-t' data-cr-meat='1'><thead><tr><th class='l'>Line</th><th class='l'>Year</th><th>World output</th><th>Change</th><th>Use</th><th>Change</th><th>Exports</th><th>Change</th><th>Herd at start of year</th><th>Change</th><th>World price, cents a pound</th><th>Price on a year</th></tr></thead><tbody>" +
      rows.map(function (r) {
        return "<tr data-cr-m='" + esc(r.k) + "' style='cursor:pointer'><th class='l'>" + esc(r.n) + "<br><span class='mut'>" + esc(r.unit) + "</span></th><td class='l'>" + r.year + "</td><td>" + n1(r.prod) + "</td><td>" + sg(r.prod_yoy) +
          "</td><td>" + n1(r.use) + "</td><td>" + sg(r.use_yoy) + "</td><td>" + n1(r.exports) + "</td><td>" + sg(r.exports_yoy) + "</td><td>" + n1(r.herd) + "</td><td>" + sg(r.herd_yoy) +
          "</td><td>" + (r.price == null ? "–" : n1(r.price, 1) + "¢/lb") + "<br><span class='mut'>" + esc(r.price_at || "") + "</span></td><td>" + sg(r.price_yoy) + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function meatSvg(d, w) {
    w = w || 900;
    var key = d.kind === "herd" ? "begin" : "prod";
    var rows = (d.rows || []).filter(function (r) { return r[key] != null; });
    if (rows.length < 2) return "<p class='mut'>Too few years.</p>";
    var H = 250, L = 52, R = 52, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n;
    var vmax = Math.max.apply(null, rows.map(function (r) { return r[key]; })) * 1.08 || 1;
    var ps = rows.filter(function (r) { return r.price; }).map(function (r) { return r.price; });
    var pmin = ps.length ? Math.min.apply(null, ps) * 0.9 : 0, pmax = ps.length ? Math.max.apply(null, ps) * 1.05 : 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / vmax); }, P = function (v) { return T + (H - T - B) * (1 - (v - pmin) / (pmax - pmin || 1)); };
    var s = "<svg class='cr-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='" + esc(d.n) + " by year' data-cr-meat-svg='" + esc(d.k) + "'>";
    for (var g = 0; g <= 4; g++) { var gv = vmax * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + n1(gv, gv >= 100 ? 0 : 1) + "</text>"; }
    var line = "";
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.15, last = i === n - 1;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[key]).toFixed(1) + "' width='" + (bw * 0.7).toFixed(1) + "' height='" + Math.max(0.5, Y(0) - Y(r[key])).toFixed(1) + "' fill='" + (last ? "#e76624" : "#4da3ff") + "' opacity='" + (last ? 0.9 : 0.75) +
        "' data-cr-mbar='" + r.y + "' data-tip='" + esc(r.y + ": " + (d.kind === "herd" ? "herd " : "output ") + n1(r[key]) + " " + d.unit + (r.price ? ", price " + n1(r.price, 1) + " US cents a pound" : "") + (last ? " (USDA's projection)" : "")) + "'/>";
      if (r.price) line += (line ? "L" : "M") + (x + bw * 0.35).toFixed(1) + " " + P(r.price).toFixed(1);
      if (i % Math.ceil(n / 12) === 0 || last) s += "<text x='" + (x + bw * 0.35).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r.y + "</text>";
    });
    if (line) s += "<path d='" + line + "' fill='none' stroke='#ffd23f' stroke-width='1.8'/><text x='" + (w - R + 4) + "' y='" + (P(pmax) + 10).toFixed(1) + "' class='ax'>" + n1(pmax, 0) + "¢</text><text x='" + (w - R + 4) + "' y='" + P(pmin).toFixed(1) + "' class='ax'>" + n1(pmin, 0) + "¢</text>";
    return s + "</svg><p class='mut' style='font-size:12px;margin:2px 0 8px'>Bars: world " + (d.kind === "herd" ? "herd at the start of each year" : "output") + " (" + esc(d.unit) + "), the orange bar is USDA's projection." + (line ? " Yellow line: the IMF's world price, yearly average, US cents a pound." : "") + "</p>";
  }

  function meatSheetHtml(d) {
    var rows = (d.rows || []).slice(-10);
    var f = d.kind === "herd" ? [["begin", "Herd at start of year"], ["begin_yoy", "Change on a year, %"], ["prod", "Born in the year"], ["slaughter", "Slaughtered"], ["exports", "Exported"]]
      : [["prod", "Output"], ["prod_yoy", "Output change, %"], ["use", "Use"], ["use_yoy", "Use change, %"], ["exports", "Exports"], ["exports_yoy", "Exports change, %"], ["price", "World price, US cents a pound"]];
    return "<table class='cr-t' data-cr-meat-sheet='1'><thead><tr><th class='l'>World, " + esc(d.unit) + "</th>" + rows.map(function (r) { return "<th>" + r.y + "</th>"; }).join("") + "</tr></thead><tbody>" +
      f.map(function (x) {
        return "<tr><th class='l'>" + esc(x[1]) + "</th>" + rows.map(function (r) { var v = r[x[0]]; return "<td>" + (/_yoy$/.test(x[0]) ? sg(v) : x[0] === "price" ? (v == null ? "–" : n1(v, 1) + "¢") : n1(v)) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  }

  function fetchJson(url) { return root.fetch(url, { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error(url + " " + r.status); return r.json(); }); }

  function mount(win) {
    win = win || root;
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var wide = function (id) { return Math.max(360, Math.min(1100, ($(id) || d.body).clientWidth || 900)); };
    function open(k) {
      return fetchJson("/data/crop-book/c/" + encodeURIComponent(k) + ".json").then(function (c) {
        $("cr-crop-h").textContent = c.n + " · " + c.years_label + (c.updated ? " · USDA estimate of " + c.updated : "");
        $("cr-read").innerHTML = readLine(c);
        $("cr-stu").innerHTML = stuSvg(c, wide("cr-stu"));
        $("cr-curve").innerHTML = curveSvg(c, Math.min(640, wide("cr-curve")));
        $("cr-sheet").innerHTML = sheetHtml(c);
        $("cr-who").innerHTML = whoHtml(c.producers, "Biggest producers", c.unit) + whoHtml(c.exporters, "Biggest exporters", c.unit) + whoHtml(c.importers, "Biggest importers", c.unit) + whoHtml(c.holders, "Biggest stock holders", c.unit);
        $("cr-us").innerHTML = usHtml(c);
        d.body.setAttribute("data-cr-k", c.k);
        Array.prototype.forEach.call(d.querySelectorAll("#cr-board tr[data-cr-k]"), function (tr) { tr.classList.toggle("on", tr.getAttribute("data-cr-k") === k); });
        try { win.history.replaceState(null, "", "#c=" + k); } catch (e) { /* ignore */ }
      });
    }
    function openMeat(k) {
      if (!k) return Promise.resolve();
      return fetchJson("/data/crop-book/c/" + encodeURIComponent(k) + ".json").then(function (c) {
        $("cr-meat-h").textContent = c.n + " · " + c.year + (c.updated ? " · USDA estimate of " + c.updated : "");
        $("cr-meat-svg").innerHTML = meatSvg(c, wide("cr-meat-svg"));
        $("cr-meat-sheet").innerHTML = meatSheetHtml(c);
        $("cr-meat-who").innerHTML = (c.kind === "herd" ? whoHtml(c.herds, "Biggest herds", c.unit) : whoHtml(c.producers, "Biggest producers", c.unit)) + whoHtml(c.exporters, "Biggest exporters", c.unit) + whoHtml(c.importers, "Biggest importers", c.unit);
        d.body.setAttribute("data-cr-m", c.k);
        Array.prototype.forEach.call(d.querySelectorAll("#cr-meat tr[data-cr-m]"), function (tr) { tr.classList.toggle("on", tr.getAttribute("data-cr-m") === k); });
      }).catch(function (e) { $("cr-meat-h").textContent = "Could not open that line (" + (e && e.message || e) + ")."; });
    }
    d.addEventListener("click", function (e) {
      var tm = e.target.closest && e.target.closest("tr[data-cr-m]");
      if (tm) { openMeat(tm.getAttribute("data-cr-m")); return; }
      var tr = e.target.closest && e.target.closest("tr[data-cr-k]");
      if (tr) { open(tr.getAttribute("data-cr-k")); var s = $("s-crop"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth" }); }
    });
    var tip = $("cr-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 280) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    fetchJson("/data/crop-book.json").then(function (doc) {
      $("cr-status").textContent = "USDA estimate of " + (doc.usda_month || "?") + " · " + (doc.board || []).length + " crops · built " + String(doc.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("cr-board").innerHTML = boardHtml(doc.board || []);
      $("cr-rev").innerHTML = revHtml(doc);
      $("cr-meat").innerHTML = meatBoardHtml(doc.meat_board || []);
      var meat = openMeat(((doc.meat_board || [])[0] || {}).k);
      var m = /[#&]c=([a-z]+)/.exec(win.location.hash);
      // ready only once the meat line has drawn too (the Windows app's check once read the page before it had)
      return Promise.all([open(m ? m[1] : ((doc.board || [])[0] || {}).k), meat]);
    }).then(function () { d.body.setAttribute("data-cr-ready", "1"); })
      .catch(function (e) { d.body.setAttribute("data-cr-ready", "error"); $("cr-status").textContent = "Could not read the crop book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, meatBoardHtml: meatBoardHtml, meatSvg: meatSvg, meatSheetHtml: meatSheetHtml, boardHtml: boardHtml, stuSvg: stuSvg, curveSvg: curveSvg, sheetHtml: sheetHtml, readLine: readLine, revHtml: revHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHCrops = api;
})(typeof window !== "undefined" ? window : globalThis);
