/* jh-dividend-book.js 1.0.0 - Dividend book page (dividend-book.html): forecast payments, the ex-date calendar, a dividend
   discount model with the growth each price assumes, and how many S&P 500 companies raised or cut since 1996. Reads
   /data/dividend-book.json and /data/dividend-book/t/<T>.json from justhodl-dividend-book. Bloomberg BDVD / DDM for JustHodl. */
(function (root) {
  "use strict";
  var MON = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function usd(v, d) { return v == null || !isFinite(v) ? "–" : "$" + Number(v).toFixed(d == null ? 2 : d); }
  function pct(v) { return v == null || !isFinite(v) ? "–" : v.toFixed(1) + "%"; }
  function sg(v, u) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(1) + (u || "%") + "</span>"; }

  function boardHtml(rows, limit) {
    var h = "<table class='dv-t' data-dv-board='1'><thead><tr><th class='l'>Company</th><th>Price</th><th>Yield</th><th>Forward yield</th><th>Growth 5 yrs</th><th>Growth 10 yrs</th><th>Years without a cut</th>" +
      "<th>Usual raise</th><th>Next payment (forecast)</th><th>Model value</th><th>Vs price</th><th>Growth the price assumes</th></tr></thead><tbody>";
    rows.slice(0, limit || rows.length).forEach(function (r) {
      var nx = r.next || {};
      h += "<tr class='pick" + (r.bench ? " bench" : "") + "' data-dv-t='" + esc(r.t) + "'><th class='l'>" + esc(r.t) + " <span class='mut'>" + esc(r.name || "") + "</span></th><td>" + usd(r.price) + "</td><td>" + pct(r.yield) +
        "</td><td><b>" + pct(r.fwd_yield) + "</b></td><td>" + sg(r.g5) + "</td><td>" + sg(r.g10) + "</td><td>" + (r.streak == null ? "–" : r.streak) + (r.cuts ? " <span class='mut'>(" + r.cuts + " cut" + (r.cuts > 1 ? "s" : "") + " since 1996)</span>" : "") +
        "</td><td>" + (r.raise_pct ? "+" + r.raise_pct.toFixed(1) + "% in " + MON[r.raise_month] : "–") + "</td><td>" + (nx.ex ? esc(nx.ex) + " · " + usd(nx.amount, 3) + (nx.raise ? " <span class='up'>raise</span>" : "") : "–") +
        "</td><td>" + usd(r.ddm) + "</td><td>" + sg(r.ddm_vs_price) + "</td><td>" + (r.implied_g == null ? "–" : r.implied_g.toFixed(1) + "% a yr") + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  function calHtml(rows, names) {
    if (!rows || !rows.length) return "<p class='mut'>No ex-dates on the calendar for the next 45 days.</p>";
    return "<table class='dv-t' data-dv-cal='1'><thead><tr><th class='l'>Ex-date</th><th class='l'>Company</th><th>Amount</th><th>Paid</th><th>Declared</th><th>How often</th></tr></thead><tbody>" +
      rows.map(function (r) { return "<tr class='pick' data-dv-t='" + esc(r.t) + "'><td class='l'>" + esc(r.ex) + "</td><th class='l'>" + esc(r.t) + " <span class='mut'>" + esc(names[r.t] || "") + "</span></th><td>" + usd(r.amount, 3) + "</td><td>" + esc(r.pay || "–") + "</td><td>" + esc(r.declared || "–") + "</td><td>" + esc(r.freq || "–") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  /* raised and cut as bars a year since 1996, share raising as the line's story */
  function breadthSvg(rows, w) {
    w = w || 900;
    if (!rows || rows.length < 3) return "<p class='mut'>Too few years.</p>";
    var H = 250, L = 44, R = 10, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n, mid = T + (H - T - B) * 0.72;
    var up = function (v) { return (mid - T) * v / 100; }, dn = function (v) { return (H - B - mid) * v / 40; };
    var s = "<svg class='dv-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='share of companies raising and cutting'>";
    [0, 25, 50, 75, 100].forEach(function (g) { var y = mid - up(g); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 6) + "' y='" + (y + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + g + "%</text>"; });
    rows.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.15, bwi = bw * 0.7;
      s += "<rect x='" + x.toFixed(1) + "' y='" + (mid - up(r.raised_pct)).toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + up(r.raised_pct).toFixed(1) + "' fill='#2fbf71' data-dv-up='" + r.y + "' data-tip='" + esc(r.y + ": " + r.raised + " of " + r.n + " raised (" + pct(r.raised_pct) + "), median change " + (r.median_ch >= 0 ? "+" : "") + r.median_ch + "%") + "'/>";
      s += "<rect x='" + x.toFixed(1) + "' y='" + mid.toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + Math.min(H - B - mid, dn(r.cut_pct)).toFixed(1) + "' fill='#ff5c6c' data-dv-cut='" + r.y + "' data-tip='" + esc(r.y + ": " + r.cut + " of " + r.n + " cut (" + pct(r.cut_pct) + ")") + "'/>";
      if (i % Math.ceil(n / 12) === 0 || i === n - 1) s += "<text x='" + (x + bwi / 2).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + String(r.y).slice(2) + "</text>";
    });
    return s + "</svg>";
  }

  function yearsSvg(c, w) {
    w = w || 900;
    var ys = (c.years || []).filter(function (y) { return y[0] >= 1996; });
    if (ys.length < 2) return "<p class='mut'>Too few years of dividends.</p>";
    var H = 230, L = 52, R = 10, T = 12, B = 26, n = ys.length + (c.fwd ? 1 : 0), bw = (w - L - R) / n;
    var top = Math.max.apply(null, ys.map(function (y) { return y[1]; }).concat([c.fwd || 0])) * 1.1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='dv-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='dividends a year'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 6) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>$" + gv.toFixed(gv < 2 ? 2 : 1) + "</text>"; }
    ys.forEach(function (y, i) {
      var x = L + i * bw + bw * 0.15, bwi = bw * 0.7;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(y[1]).toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + (H - B - Y(y[1])).toFixed(1) + "' fill='" + (y[2] != null && y[2] < -0.5 ? "#ff5c6c" : "#4da3ff") + "' data-dv-year='" + y[0] + "' data-tip='" + esc(y[0] + ": " + usd(y[1], 3) + (y[2] != null ? " (" + (y[2] >= 0 ? "+" : "") + y[2] + "% on a year)" : "")) + "'/>";
      if (i % Math.ceil(n / 12) === 0) s += "<text x='" + (x + bwi / 2).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + String(y[0]).slice(2) + "</text>";
    });
    if (c.fwd) {
      var x = L + ys.length * bw + bw * 0.15, bwi = bw * 0.7;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(c.fwd).toFixed(1) + "' width='" + bwi.toFixed(1) + "' height='" + (H - B - Y(c.fwd)).toFixed(1) + "' fill='#e76624' data-dv-year='next' data-tip='" + esc("Next 12 months, forecast: " + usd(c.fwd, 3)) + "'/><text x='" + (x + bwi / 2).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>next</text>";
    }
    return s + "</svg>";
  }

  function companyHtml(c) {
    var h = "<div class='dv-facts'>";
    [["Last payment", c.last ? c.last.ex + " · " + usd(c.last.amount, 3) : "–"], ["Pays", c.freq ? c.freq + " times a year" : "–"], ["Past 12 months", usd(c.ttm, 3)], ["Next 12 months, forecast", usd(c.fwd, 3)],
     ["Discount rate", c.r ? pct(c.r) : "–"], ["Model value", usd(c.ddm)], ["Growth the price assumes", c.implied_g == null ? "–" : c.implied_g.toFixed(1) + "% a year for 5 years"], ["Special payments, 5 years", (c.specials || []).length ? (c.specials || []).map(function (s) { return s[0] + " " + usd(s[1], 3); }).join(", ") : "none"]]
      .forEach(function (f) { h += "<div><span class='mut'>" + esc(f[0]) + "</span><b>" + esc(f[1]) + "</b></div>"; });
    h += "</div>";
    if ((c.next || []).length) {
      h += "<h3>Next payments, forecast</h3><table class='dv-t' data-dv-next='1'><thead><tr><th class='l'>Ex-date (about)</th><th>Amount</th><th></th></tr></thead><tbody>" +
        c.next.map(function (p) { return "<tr><td class='l'>" + esc(p.ex) + "</td><td>" + usd(p.amount, 4) + "</td><td>" + (p.raise ? "<span class='up'>includes its usual +" + p.raise.toFixed(1) + "% raise</span>" : "") + "</td></tr>"; }).join("") + "</tbody></table>";
    }
    return h;
  }

  function readLine(doc) {
    var b = doc.breadth || [], last = null;
    for (var i = b.length - 1; i >= 0; i--) { if (b[i].n >= 300) { last = b[i]; break; } }
    var spy = (doc.rows || []).filter(function (r) { return r.bench; })[0];
    var s = "";
    if (spy) s += "The S&P 500 fund yields " + pct(spy.yield) + " on the past year's payouts" + (spy.g5 != null ? ", which grew " + spy.g5.toFixed(1) + "% a year over five years" : "") + ". ";
    if (last) s += "In " + last.y + ", " + pct(last.raised_pct) + " of members raised their dividend and " + pct(last.cut_pct) + " cut it" + (last.raised_chg != null ? " (raisers " + (last.raised_chg >= 0 ? "up " : "down ") + Math.abs(last.raised_chg).toFixed(1) + " points on the year before)" : "") + ". ";
    var r = doc.rates || {};
    if (r.rf != null) s += "Model rate: 10-year Treasury " + pct(r.rf) + " plus beta times a " + pct(r.erp) + " equity premium; " + r.stage_years + " years at each company's own growth, then " + r.long_run_g + "% a year.";
    return s;
  }

  function fetchJson(url) { return root.fetch(url, { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error(url + " " + r.status); return r.json(); }); }

  function mount(win) {
    win = win || root;
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var state = { all: false };
    var wide = function (id) { return Math.max(360, Math.min(1100, ($(id) || d.body).clientWidth || 900)); };
    function drawBoard() {
      var rows = (state.doc.rows || []).filter(function (r) { return !state.q || r.t.indexOf(state.q) === 0 || String(r.name || "").toUpperCase().indexOf(state.q) >= 0; });
      $("dv-board").innerHTML = boardHtml(rows, state.all || state.q ? 0 : 60);
      $("dv-more").textContent = state.all ? "Show the first 60" : "Show all " + (state.doc.rows || []).length;
    }
    function open(t) {
      t = String(t || "").toUpperCase().trim();
      if (!t) return Promise.resolve();
      return fetchJson("/data/dividend-book/t/" + encodeURIComponent(t) + ".json").then(function (c) {
        $("dv-co-h").textContent = c.t + (c.name ? " · " + c.name : "");
        $("dv-years").innerHTML = yearsSvg(c, wide("dv-years"));
        $("dv-co").innerHTML = companyHtml(c);
        d.body.setAttribute("data-dv-t", c.t);
        try { win.history.replaceState(null, "", "#t=" + c.t); } catch (e) { /* ignore */ }
      }).catch(function () { $("dv-co-h").textContent = t + " · no dividend record"; });
    }
    d.addEventListener("click", function (e) {
      var tr = e.target.closest && e.target.closest("tr[data-dv-t]");
      if (tr) { open(tr.getAttribute("data-dv-t")); var s = $("s-company"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth" }); }
    });
    $("dv-more").addEventListener("click", function () { state.all = !state.all; drawBoard(); });
    $("dv-find").addEventListener("input", function () { state.q = this.value.toUpperCase().trim(); drawBoard(); });
    var tip = $("dv-tip");
    d.addEventListener("mousemove", function (e) {
      var el = e.target.closest && e.target.closest("[data-tip]");
      if (!el) { tip.hidden = true; return; }
      tip.textContent = el.getAttribute("data-tip"); tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 280) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    fetchJson("/data/dividend-book.json").then(function (doc) {
      state.doc = doc;
      var c = doc.counts || {}, names = {};
      (doc.rows || []).forEach(function (r) { names[r.t] = r.name; });
      $("dv-status").textContent = "As of " + doc.as_of + " · " + (c.payers || 0) + " of " + (c.members || 0) + " S&P 500 members pay a dividend · " + (c.calendar || 0) + " ex-dates in the next 45 days";
      $("dv-read").textContent = readLine(doc);
      drawBoard();
      $("dv-cal").innerHTML = calHtml(doc.calendar, names);
      $("dv-breadth").innerHTML = breadthSvg((doc.breadth || []).filter(function (r) { return r.n >= 50; }), wide("dv-breadth"));
      var m = /[#&]t=([A-Za-z0-9.\-]+)/.exec(win.location.hash);
      return open(m ? m[1] : "SPY");
    }).then(function () { d.body.setAttribute("data-dv-ready", "1"); })
      .catch(function (e) { d.body.setAttribute("data-dv-ready", "error"); $("dv-status").textContent = "Could not read the dividend book (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, boardHtml: boardHtml, calHtml: calHtml, breadthSvg: breadthSvg, yearsSvg: yearsSvg, companyHtml: companyHtml, readLine: readLine };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHDividendBook = api;
})(typeof window !== "undefined" ? window : globalThis);
