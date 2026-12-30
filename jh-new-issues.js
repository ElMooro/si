/* jh-new-issues.js 1.0.0 - New issues page (new-issues.html): new bond deals of S&P 500 companies outside banks and brokers, read
   from their own SEC pricing term sheets (form FWP) and prospectus supplements (424B2). The last 45 days of deals with amount,
   coupons, maturities, spread over Treasuries and ratings; deal filings month by month since 2006 with the change on a year; each
   year against the one before; a heat map of the last 26 weeks by sector; the busiest issuers of the last year. Reads
   /data/new-issues.json from justhodl-new-issues. Bloomberg NIM / NI for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function n0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function money(v) { if (v == null || !isFinite(v)) return "–"; return v >= 1e9 ? "$" + (v / 1e9).toFixed(v >= 1e10 ? 1 : 2) + "B" : "$" + Math.round(v / 1e6) + "M"; }
  function pct(v) { if (v == null || !isFinite(v)) return "<span class='mut'>–</span>"; return "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(1) + "%</span>"; }

  /* weekly filings -> months */
  function months(doc) {
    var by = {};
    ((doc.weekly || {}).rows || []).forEach(function (r) { var m = r[0].slice(0, 7); by[m] = (by[m] || 0) + r[1]; });
    var keys = Object.keys(by).sort();
    return keys.map(function (m) {
      var y = (parseInt(m.slice(0, 4), 10) - 1) + m.slice(4), prev = by[y];
      return [m, by[m], prev ? Math.round(1000 * (by[m] / prev - 1)) / 10 : null];
    });
  }

  function tiles(doc) {
    var s = doc.summary || {}, lw = s.last_week || [];
    var t = [["Deals in the last 30 days", n0(s.deals_30d)], ["Raised in the last 30 days", money(s.amount_30d)],
      ["Middle spread over Treasuries", s.median_spread_30d == null ? "–" : s.median_spread_30d + " bp"],
      ["Filings last week", n0(lw[1]) + (s.avg_same_month != null ? " <small>usual for the month " + s.avg_same_month + "</small>" : "")]];
    return t.map(function (x) { return "<div class='ni-tile'><div class='ni-k'>" + esc(x[0]) + "</div><div class='ni-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function dealsHtml(doc) {
    var rows = doc.deals || [];
    if (!rows.length) return "<p class='mut'>No term sheets read in the last 45 days.</p>";
    var h = "<table class='ni-t' data-ni-deals='1'><thead><tr><th class='l'>Date</th><th class='l'>Company</th><th class='l'>Sector</th><th>Size</th><th class='l'>Notes</th><th>Spread</th><th>Yield</th><th class='l'>Ratings</th><th class='l'>Filing</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      var notes = (r.tranches || []).map(function (t) { return t.coupon.toFixed(3).replace(/0$/, "") + "% " + t.due; }).join(", ") + (r.floating ? (r.tranches && r.tranches.length ? ", " : "") + "floating" : "");
      h += "<tr data-ni-t='" + esc(r.t) + "'><td class='l'>" + esc(r.date) + "</td><td class='l'><a href='/chart.html?symbol=" + encodeURIComponent(r.t || "") + "' data-ni-go='" + esc(r.t) + "'><b>" + esc(r.t) + "</b></a> " + esc(r.name) +
        "</td><td class='l mut'>" + esc(r.sector) + "</td><td>" + money(r.amount) + "</td><td class='l'>" + (esc(notes) || "<span class='mut'>–</span>") + "</td><td>" + (r.spread_bp == null ? "<span class='mut'>–</span>" : "+" + r.spread_bp + " bp") +
        "</td><td>" + (r.yield == null ? "<span class='mut'>–</span>" : r.yield.toFixed(3) + "%") + "</td><td class='l'>" + (esc(r.ratings) || "<span class='mut'>–</span>") + "</td><td class='l'>" + (r.link ? "<a href='" + esc(r.link) + "' target='_blank' rel='noopener'>" + esc(r.form) + "</a>" : esc(r.form)) + "</td></tr>";
    });
    return h + "</tbody></table>";
  }

  /* months since 2006: bars, with a 12-month average line */
  function monthsSvg(doc, w) {
    w = w || 1000;
    var rows = months(doc);
    if (rows.length < 12) return "<p class='mut'>Too few months.</p>";
    var H = 240, L = 44, R = 10, T = 12, B = 26, n = rows.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, rows.map(function (r) { return r[1]; })) * 1.1 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='ni-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='bond deal filings by month'>";
    for (var g = 0; g <= 4; g++) { var gv = top * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + n0(gv) + "</text>"; }
    var line = [];
    rows.forEach(function (r, i) {
      var x = L + i * bw;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + Math.max(1, bw * 0.8).toFixed(1) + "' height='" + (H - B - Y(r[1])).toFixed(1) + "' fill='" + (i === n - 1 ? "#e76624" : "#4da3ff") +
        "' opacity='0.85' data-ni-month='" + r[0] + "' data-tip='" + esc(r[0] + ": " + r[1] + " filings" + (r[2] != null ? ", " + (r[2] >= 0 ? "+" : "") + r[2] + "% on a year" : "") + (i === n - 1 ? " (month so far)" : "")) + "'/>";
      if (i >= 11) { var a = 0; for (var k = i - 11; k <= i; k++) a += rows[k][1]; line.push((x + bw * 0.4).toFixed(1) + "," + Y(a / 12).toFixed(1)); }
      if (r[0].slice(5) === "01" && (parseInt(r[0].slice(0, 4), 10) % 2 === 0)) s += "<text x='" + x.toFixed(1) + "' y='" + (H - 8) + "' class='ax'>" + r[0].slice(0, 4) + "</text>";
    });
    if (line.length > 1) s += "<polyline points='" + line.join(" ") + "' fill='none' stroke='#e8ebf1' stroke-width='1.5' data-ni-avg='1'/>";
    return s + "</svg>";
  }

  function yearsHtml(doc) {
    var rows = ((doc.yearly || {}).rows || []).slice().reverse();
    return "<table class='ni-t' data-ni-years='1'><thead><tr><th class='l'>Year</th><th>Deal filings</th><th>Change on the year before</th></tr></thead><tbody>" +
      rows.map(function (r) { return "<tr" + (r[3] ? " class='bench'" : "") + "><td class='l'>" + r[0] + (r[3] ? " <span class='mut'>so far, against the same weeks</span>" : "") + "</td><td>" + n0(r[1]) + "</td><td>" + pct(r[2]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function heatHtml(doc) {
    var sx = doc.sectors || {}, weeks = sx.weeks || [], rows = sx.rows || [];
    if (!rows.length) return "<p class='mut'>No filings in the last 26 weeks.</p>";
    var top = 1;
    rows.forEach(function (r) { r[1].forEach(function (v) { if (v > top) top = v; }); });
    var h = "<table class='ni-heat' data-ni-heat='1'><thead><tr><th class='l'>Sector</th>" + weeks.map(function (w, i) { return "<th>" + (i % 4 === 0 || i === weeks.length - 1 ? esc(w.slice(5)) : "") + "</th>"; }).join("") + "<th>26 weeks</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      h += "<tr><th class='l'>" + esc(r[0]) + "</th>" + r[1].map(function (v, i) {
        var a = v ? 0.15 + 0.85 * v / top : 0;
        return "<td style='background:rgba(77,163,255," + a.toFixed(2) + ")' data-tip='" + esc(r[0] + ", week of " + weeks[i] + ": " + v + " filings") + "'>" + (v || "") + "</td>";
      }).join("") + "<td><b>" + r[2] + "</b></td></tr>";
    });
    return h + "</tbody></table>";
  }

  function issuersHtml(doc) {
    var rows = (doc.issuers || {}).rows || [];
    return "<table class='ni-t' data-ni-issuers='1'><thead><tr><th class='l'>Company</th><th class='l'>Sector</th><th>Deal filings, last 365 days</th></tr></thead><tbody>" +
      rows.slice(0, 40).map(function (r) { return "<tr><td class='l'><a href='/chart.html?symbol=" + encodeURIComponent(r[0] || "") + "'><b>" + esc(r[0]) + "</b></a> " + esc(r[1]) + "</td><td class='l mut'>" + esc(r[2]) + "</td><td>" + n0(r[3]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function readLine(doc) {
    var s = doc.summary || {}, y = ((doc.yearly || {}).rows || []).slice(-1)[0];
    var bits = [];
    if (s.deals_30d != null) bits.push(s.deals_30d + " bond deals by S&P 500 companies outside finance in the last 30 days" + (s.amount_30d ? ", raising about " + money(s.amount_30d) : ""));
    if (s.median_spread_30d != null) bits.push("the middle deal priced " + s.median_spread_30d + " bp over Treasuries");
    if (y && y[2] != null) bits.push(y[0] + (y[3] ? " so far" : "") + " has " + (y[2] >= 0 ? y[2] + "% more" : Math.abs(y[2]) + "% fewer") + " deal filings than the same weeks of " + (y[0] - 1));
    return bits.length ? bits.join("; ") + "." : "No deals read yet.";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var tip = $("ni-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 260) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/new-issues.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("new issues " + r.status); return r.json(); }).then(function (j) {
      var c = j.coverage || {};
      $("ni-status").textContent = (c.members_kept || "?") + " S&P 500 companies outside finance · " + (c.sheets_read || 0) + " term sheets read · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("ni-read").textContent = readLine(j);
      $("ni-tiles").innerHTML = tiles(j);
      $("ni-deals").innerHTML = dealsHtml(j);
      $("ni-months").innerHTML = monthsSvg(j, Math.max(600, Math.min(1500, ($("ni-months").clientWidth || 1000))));
      $("ni-years").innerHTML = yearsHtml(j);
      $("ni-heat").innerHTML = heatHtml(j);
      $("ni-issuers").innerHTML = issuersHtml(j);
      d.body.setAttribute("data-ni-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-ni-ready", "error"); $("ni-status").textContent = "Could not read new issues (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, months: months, tiles: tiles, dealsHtml: dealsHtml, monthsSvg: monthsSvg, yearsHtml: yearsHtml, heatHtml: heatHtml, issuersHtml: issuersHtml, readLine: readLine };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHNewIssues = api;
})(typeof window !== "undefined" ? window : globalThis);
