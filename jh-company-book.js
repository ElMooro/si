/* jh-company-book.js 1.0.1 - Company book page (company-book.html): sales by product line and by place, management and pay,
   the S&P 500's sales by region, chief executives' pay, coming listings. Reads /data/company-book.json and
   /data/company-book/t/<T>.json from justhodl-company-book. Bloomberg FA SEG / PGEO / MGMT / IPO for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  var COLORS = ["#4da3ff", "#e76624", "#2fbf71", "#d28e05", "#b36bff", "#ff5c8a", "#21c7c7", "#a6acb8", "#7f8cff", "#c9d14a", "#ff9f43", "#6fd3ff"];
  var REG_ORDER = ["us", "europe", "china", "japan", "asia", "latam", "other"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function money(v) {
    if (v == null || !isFinite(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "-" : "";
    if (a >= 1e12) return s + "$" + (a / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return s + "$" + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B";
    if (a >= 1e6) return s + "$" + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M";
    if (a >= 1e3) return s + "$" + Math.round(a / 1e3) + "K";
    return s + "$" + Math.round(a);
  }
  function pct(v, d) { return v == null || !isFinite(v) ? "–" : v.toFixed(d == null ? 1 : d) + "%"; }
  function chg(v) {
    if (v == null || !isFinite(v)) return "<span class='mut'>–</span>";
    return "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(1) + "%</span>";
  }
  function fyLabel(r) { return r.p === "FY" ? "FY" + r.y : r.p + " " + r.y; }

  /* lines in the order of the newest period's size, then lines that only older periods carry */
  function lineOrder(rows) {
    if (!rows || !rows.length) return [];
    var last = rows[rows.length - 1].items, seen = {}, out = [];
    Object.keys(last).sort(function (a, b) { return (last[b] || 0) - (last[a] || 0); }).forEach(function (k) { seen[k] = 1; out.push(k); });
    rows.slice().reverse().forEach(function (r) { Object.keys(r.items).forEach(function (k) { if (!seen[k]) { seen[k] = 1; out.push(k); } }); });
    return out;
  }

  /* stacked bars, one bar a period; mode "abs" in dollars or "share" in percent of the period */
  function stackSvg(rows, keys, labelOf, mode, w) {
    w = w || 900;
    var H = 260, L = 56, R = 10, T = 12, B = 26, n = rows.length;
    if (!n) return "<p class='mut'>Not reported.</p>";
    var tot = rows.map(function (r) { return keys.reduce(function (a, k) { return a + Math.max(0, r.items[k] || 0); }, 0); });
    var top = mode === "share" ? 100 : Math.max.apply(null, tot) * 1.05 || 1;
    var bw = (w - L - R) / n, s = "<svg class='cb-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='stacked sales'>";
    for (var g = 0; g <= 4; g++) {
      var gv = top * g / 4, gy = T + (H - T - B) * (1 - g / 4);
      s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + gy.toFixed(1) + "' y2='" + gy.toFixed(1) + "' stroke='#1f232c'/>";
      s += "<text x='" + (L - 6) + "' y='" + (gy + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + (mode === "share" ? Math.round(gv) + "%" : money(gv)) + "</text>";
    }
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.12, y = H - B, bwi = bw * 0.76;
      keys.forEach(function (k, j) {
        var v = Math.max(0, r.items[k] || 0);
        if (!v) return;
        var hv = mode === "share" ? (tot[i] ? 100 * v / tot[i] : 0) : v, hh = (H - T - B) * hv / top;
        y -= hh;
        s += "<rect x='" + x.toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + Math.max(0, hh).toFixed(1) + "' fill='" + COLORS[j % COLORS.length] +
          "' data-cb-seg='" + esc(k) + "' data-tip='" + esc(labelOf(r) + " · " + k + ": " + money(v) + " (" + pct(tot[i] ? 100 * v / tot[i] : null) + ")") + "'/>";
      });
      if (n <= 14 || i % 2 === n % 2 - 1 + 1 || i === n - 1) s += "<text x='" + (x + bwi / 2).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + esc(labelOf(r)) + "</text>";
    });
    return s + "</svg>";
  }
  function keyHtml(keys) {
    return "<div class='cb-keys'>" + keys.map(function (k, j) { return "<span class='cb-key'><i style='background:" + COLORS[j % COLORS.length] + "'></i>" + esc(k) + "</span>"; }).join("") + "</div>";
  }

  function lineTable(rows, yoy, keys) {
    if (!rows.length) return "";
    var show = rows.slice(-8), off = rows.length - show.length;
    var h = "<table class='cb-t' data-cb-lines='1'><thead><tr><th class='l'>Line</th>" + show.map(function (r) { return "<th>" + esc(fyLabel(r)) + "</th>"; }).join("") +
      "<th>Change on a year</th><th>Share now</th></tr></thead><tbody>";
    var last = rows[rows.length - 1], lastY = yoy[yoy.length - 1] || {};
    keys.forEach(function (k, j) {
      h += "<tr><th class='l'><i class='dot' style='background:" + COLORS[j % COLORS.length] + "'></i>" + esc(k) + "</th>";
      show.forEach(function (r) { h += "<td>" + money(r.items[k]) + "</td>"; });
      h += "<td>" + chg(lastY[k]) + "</td><td>" + pct(last.total && last.items[k] > 0 ? 100 * last.items[k] / last.total : null) + "</td></tr>";
    });
    h += "<tr class='tot'><th class='l'>Lines together</th>" + show.map(function (r) { return "<td>" + money(r.total) + "</td>"; }).join("") + "<td></td><td></td></tr>";
    return h + "</tbody></table>";
  }

  function regionsSvg(doc, w) {
    var rows = (doc.regions || []).filter(function (r) { return r.n >= 40; });
    var labels = doc.region_labels || {};
    var conv = rows.map(function (r) { var it = {}; REG_ORDER.forEach(function (k) { if (r.share[k]) it[labels[k] || k] = r.share[k]; }); return { y: r.y, p: "FY", items: it }; });
    var keys = REG_ORDER.map(function (k) { return labels[k] || k; });
    return { svg: stackSvg(conv, keys, function (r) { return String(r.y); }, "share", w), keys: keys, rows: rows };
  }

  function regionTable(doc) {
    var rows = (doc.regions || []).filter(function (r) { return r.n >= 40; }), labels = doc.region_labels || {};
    if (!rows.length) return "";
    var show = rows.slice(-8);
    var h = "<table class='cb-t' data-cb-regions='1'><thead><tr><th class='l'>Region</th>" + show.map(function (r) { return "<th>FY" + r.y + "<br><span class='mut'>" + r.n + " cos</span></th>"; }).join("") + "<th>Share change on a year</th></tr></thead><tbody>";
    var same = show[show.length - 1].same;
    REG_ORDER.forEach(function (k, j) {
      var d = same && same.change ? same.change[k] : null;
      h += "<tr><th class='l'><i class='dot' style='background:" + COLORS[j] + "'></i>" + esc(labels[k] || k) + "</th>" + show.map(function (r) { return "<td>" + pct(r.share[k]) + "</td>"; }).join("") +
        "<td>" + (d != null ? "<span class='" + (d >= 0 ? "up" : "dn") + "'>" + (d >= 0 ? "+" : "") + d.toFixed(1) + " pts</span>" : "–") + "</td></tr>";
    });
    if (same) h += "<tr class='tot'><th class='l' colspan='" + (show.length + 2) + "'>Change on a year among the " + same.n + " companies that reported both years</th></tr>";
    return h + "</tbody></table>";
  }

  function payHtml(c) {
    var p = c.pay || {}, ppl = p.people || [];
    if (!ppl.length) return "<p class='mut'>No proxy pay on file for this company.</p>";
    var h = "<table class='cb-t' data-cb-pay='1'><thead><tr><th class='l'>Officer (" + esc(p.year) + ")</th><th>Salary</th><th>Bonus</th><th>Stock</th><th>Options</th><th>Incentive plan</th><th>Other</th><th>Total</th><th>Filing</th></tr></thead><tbody>";
    ppl.forEach(function (r) {
      h += "<tr" + (r.ceo ? " class='ceo'" : "") + "><th class='l'>" + esc(r.who) + "</th><td>" + money(r.salary) + "</td><td>" + money(r.bonus) + "</td><td>" + money(r.stock) + "</td><td>" + money(r.options) +
        "</td><td>" + money(r.incentive) + "</td><td>" + money(r.other) + "</td><td><b>" + money(r.total) + "</b></td><td>" + (r.link ? "<a href='" + esc(r.link) + "' target='_blank' rel='noopener'>" + esc(r.filed || "proxy") + "</a>" : esc(r.filed || "")) + "</td></tr>";
    });
    h += "</tbody></table>";
    var ceo = p.ceo || [];
    if (ceo.length > 1) {
      var rows = ceo.map(function (x) { return { y: x[0], p: "FY", items: { "Chief executive's pay": x[1] } }; });
      h += "<h3>Chief executive's total pay by year</h3>" + stackSvg(rows, ["Chief executive's pay"], function (r) { return String(r.y); }, "abs", 900);
    }
    return h;
  }

  function execHtml(c) {
    var e = c.execs || [];
    if (!e.length) return "<p class='mut'>No management list on file.</p>";
    return "<table class='cb-t' data-cb-execs='1'><thead><tr><th class='l'>Name</th><th class='l'>Title</th><th>Born</th></tr></thead><tbody>" +
      e.map(function (r) { return "<tr><th class='l'>" + esc(r.name) + "</th><td class='l'>" + esc(r.title) + "</td><td>" + esc(r.born || "–") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function ceoBoard(doc) {
    var rows = doc.ceo_pay || [];
    return "<table class='cb-t' data-cb-ceo='1'><thead><tr><th class='l'>Company</th><th class='l'>Chief executive</th><th>Year</th><th>Total pay</th><th>In stock and options</th><th>Change on a year</th></tr></thead><tbody>" +
      rows.map(function (r) { return "<tr class='pick' data-cb-go='" + esc(r.t) + "'><th class='l'>" + esc(r.t) + " <span class='mut'>" + esc(r.name || "") + "</span></th><td class='l'>" + esc(r.who) + "</td><td>" + esc(r.year) + "</td><td>" + money(r.total) + "</td><td>" + pct(r.stock_share, 0) + "</td><td>" + chg(r.change) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function ipoHtml(rows, ahead) {
    if (!rows || !rows.length) return "<p class='mut'>" + (ahead ? "No listings on the calendar." : "None in the last two months.") + "</p>";
    return "<table class='cb-t' data-cb-ipo='" + (ahead ? "ahead" : "past") + "'><thead><tr><th class='l'>Day</th><th class='l'>Company</th><th>Ticker</th><th>Exchange</th><th>State</th><th>Price or range</th><th>Deal size</th><th>Prospectus</th></tr></thead><tbody>" +
      rows.map(function (r) {
        return "<tr><td class='l'>" + esc(r.date) + "</td><th class='l'>" + esc(r.name || "") + "</th><td>" + esc(r.t) + "</td><td>" + esc(r.exchange || "–") + "</td><td>" + esc(r.state || "–") + "</td><td>" +
          (r.price != null ? "$" + r.price.toFixed(2) : esc(r.range || "–")) + "</td><td>" + money(r.size) + "</td><td>" + (r.link ? "<a href='" + esc(r.link) + "' target='_blank' rel='noopener'>" + esc(r.form || "filing") + "</a>" : "–") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function headline(doc, c) {
    var s = "";
    var rg = (doc.regions || []).filter(function (r) { return r.n >= 40; });
    if (rg.length) {
      var last = rg[rg.length - 1], us = last.share.us, d = last.same && last.same.change ? last.same.change.us : null;
      s += "S&P 500 companies that split their sales by place sold " + pct(us) + " in the United States and Canada in fiscal " + last.y +
        (d != null ? " (" + (d >= 0 ? "up " : "down ") + Math.abs(d).toFixed(1) + " points on a year for the same companies)" : "") +
        ", " + pct(last.share.china) + " in Greater China and " + pct(last.share.europe) + " in Europe, the Middle East and Africa. ";
    }
    if (c && c.product && c.product.now && c.product.now.length) {
      var top = c.product.now[0], y = (c.product.years || []).slice(-1)[0];
      s += esc(c.t) + ": " + esc(top[0]) + " is " + pct(top[2]) + " of the lines it reports" + (y ? " in " + fyLabel(y) : "") + ".";
    }
    return s;
  }

  function fetchJson(url) {
    return root.fetch(url, { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error(url + " " + r.status); return r.json(); });
  }

  function mount(win) {
    win = win || root;
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var state = { doc: null, t: null };
    var wide = function () { return Math.max(420, Math.min(1100, ($("cb-lines-chart") || d.body).clientWidth || 900)); };

    function drawCompany(c) {
      var p = c.product || {}, g = c.geo || {};
      $("cb-co-h").textContent = c.t + (c.name ? " · " + c.name : "") + (c.sector ? " · " + c.sector : "") + (c.checked ? " · read " + c.checked : "");
      var keys = lineOrder(p.years || []);
      $("cb-lines-chart").innerHTML = (p.years && p.years.length ? stackSvg(p.years, keys, fyLabel, state.mode || "abs", wide()) + keyHtml(keys) : "<p class='mut'>" + esc(c.t) + " reports no sales by product line.</p>");
      $("cb-lines").innerHTML = lineTable(p.years || [], p.yoy || [], keys);
      var qk = lineOrder(p.quarters || []);
      $("cb-q").innerHTML = p.quarters && p.quarters.length ? stackSvg(p.quarters, qk, fyLabel, "abs", wide()) + lineTable(p.quarters, p.qyoy || [], qk) : "<p class='mut'>No quarterly split.</p>";
      var gk = lineOrder(g.years || []);
      $("cb-geo-chart").innerHTML = g.years && g.years.length ? stackSvg(g.years, gk, fyLabel, state.mode || "abs", wide()) + keyHtml(gk) : "<p class='mut'>" + esc(c.t) + " reports no sales by place.</p>";
      $("cb-geo").innerHTML = lineTable(g.years || [], g.yoy || [], gk);
      $("cb-execs").innerHTML = execHtml(c);
      $("cb-pay").innerHTML = payHtml(c);
      $("cb-read").innerHTML = headline(state.doc || {}, c);
      d.body.setAttribute("data-cb-t", c.t);
    }

    function open(t) {
      t = String(t || "").toUpperCase().trim();
      if (!t) return;
      state.t = t;
      $("cb-pick").value = t;
      $("cb-co-h").textContent = t + " · loading…";
      return fetchJson("/data/company-book/t/" + encodeURIComponent(t) + ".json").then(function (c) { state.c = c; drawCompany(c); try { win.history.replaceState(null, "", "#t=" + t); } catch (e) { /* ignore */ } })
        .catch(function () { $("cb-co-h").textContent = t + " · not in the book (S&P 500 members only for now)"; });
    }

    $("cb-pick").addEventListener("change", function () { open(this.value); });
    $("cb-pick").addEventListener("keydown", function (e) { if (e.key === "Enter") open(this.value); });
    Array.prototype.forEach.call(d.querySelectorAll("[data-cb-mode]"), function (b) {
      b.addEventListener("click", function () {
        state.mode = b.getAttribute("data-cb-mode");
        Array.prototype.forEach.call(d.querySelectorAll("[data-cb-mode]"), function (x) { x.classList.toggle("on", x === b); });
        if (state.c) drawCompany(state.c);
      });
    });
    d.addEventListener("click", function (e) {
      var row = e.target.closest && e.target.closest("[data-cb-go]");
      if (row) { open(row.getAttribute("data-cb-go")); var s = $("s-company"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth" }); }
    });
    var tip = $("cb-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 280) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });

    fetchJson("/data/company-book.json").then(function (doc) {
      state.doc = doc;
      var c = doc.counts || {};
      $("cb-status").textContent = "As of " + doc.as_of + " · " + (c.in_bank || 0) + " of " + (c.members || 0) + " S&P 500 members read · " + (c.with_lines || 0) + " split by product line, " +
        (c.with_places || 0) + " by place, " + (c.with_pay || 0) + " with proxy pay · each company re-read about once a week";
      var rg = regionsSvg(doc, wide());
      $("cb-sp-chart").innerHTML = rg.rows.length ? rg.svg + keyHtml(rg.keys) : "<p class='mut'>Filling in: the S&P 500 view appears once 40 companies of a year are read.</p>";
      $("cb-sp").innerHTML = regionTable(doc);
      $("cb-ceo").innerHTML = ceoBoard(doc);
      $("cb-ipo-ahead").innerHTML = ipoHtml((doc.ipos || {}).ahead, true);
      $("cb-ipo-past").innerHTML = ipoHtml((doc.ipos || {}).past, false);
      var list = $("cb-list");
      list.innerHTML = (doc.index || []).map(function (r) { return "<option value='" + esc(r.t) + "'>" + esc(r.n || "") + "</option>"; }).join("");
      var m = /[#&?]t=([A-Za-z0-9.\-]+)/.exec(win.location.hash + "&" + win.location.search);
      var first = m ? m[1] : ((doc.index || []).some(function (r) { return r.t === "AAPL"; }) ? "AAPL" : ((doc.index || [])[0] || {}).t);
      $("cb-read").innerHTML = headline(doc, null);
      return open(first);
    }).then(function () { d.body.setAttribute("data-cb-ready", "1"); })
      .catch(function (e) { d.body.setAttribute("data-cb-ready", "error"); $("cb-status").textContent = "Could not read the company book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, money: money, lineOrder: lineOrder, stackSvg: stackSvg, lineTable: lineTable, regionTable: regionTable, ipoHtml: ipoHtml, headline: headline, ceoBoard: ceoBoard };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHCompanyBook = api;
})(typeof window !== "undefined" ? window : globalThis);
