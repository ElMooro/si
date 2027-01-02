/* jh-lobbying.js 1.0.0 - Lobbying spend page (lobbying-spend.html): federal lobbying by S&P 500 company each quarter since 2008 from
   lda.gov's Lobbying Disclosure Act filings (the lobbying bank), read by justhodl-lobbying: biggest spenders, a company's quarters, firms and issues,
   risers and fallers, S&P 500 total a year and sectors. Reads /data/lobbying.json. Bloomberg Government's lobbying data for JustHodl,
   2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function usd(v) {
    if (v == null || !isFinite(v)) return "–";
    var a = Math.abs(v);
    return (v < 0 ? "-" : "") + (a >= 1e9 ? "$" + (a / 1e9).toFixed(2) + "B" : a >= 1e6 ? "$" + (a / 1e6).toFixed(1) + "M" : a >= 1e3 ? "$" + Math.round(a / 1e3) + "k" : "$" + Math.round(a));
  }
  function pct(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v > 0 ? "+" : "") + v.toFixed(0) + "%</span>"; }
  function full(doc) { return (doc.totals || []).filter(function (t) { return t[3] >= 4; }); }

  function tiles(doc) {
    var f = full(doc), top = (doc.top || [])[0], w = doc.window || [], rows = doc.companies || [], tot = 0, prev = 0, n = 0;
    rows.forEach(function (r) { tot += r.spend || 0; prev += r.prev || 0; if (r.spend) n++; });
    var t = [["S&P 500 lobbying, " + (w.length ? w[0] + " to " + w[w.length - 1] : "last four quarters"), w.length ? usd(tot) + (doc.window_before && prev ? " <small class='" + (tot >= prev ? "up" : "dn") + "'>" + (tot >= prev ? "+" : "") + (100 * (tot / prev - 1)).toFixed(0) + "%</small>" : "") : "–"],
      ["Companies that lobbied", n + " <small>of " + (doc.members || "?") + "</small>"],
      ["Biggest spender", top ? esc(top.n) + " <small>" + usd(top.spend) + "</small>" : "–"],
      ["Whole years read", f.length + " <small>since 2008</small>"]];
    return t.map(function (x) { return "<div class='lb-tile'><div class='lb-k'>" + esc(x[0]) + "</div><div class='lb-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function topHtml(doc, q, sel) {
    q = String(q || "").trim().toUpperCase();
    var rows = (doc.companies || []).filter(function (r) { return !q || r.t.toUpperCase().indexOf(q) === 0 || String(r.n).toUpperCase().indexOf(q) >= 0; });
    return "<table class='lb-t' data-lb-top='1'><thead><tr><th class='l'>#</th><th class='l'>Company</th><th class='l'>Ticker</th><th class='l'>Sector</th><th>Last four quarters</th><th>Four quarters before</th><th>Change</th><th>Paid to outside firms</th></tr></thead><tbody>" +
      rows.slice(0, q ? 60 : 200).map(function (r, i) {
        return "<tr data-lb-t='" + esc(r.t) + "'" + (r.t === sel ? " class='sel'" : "") + "><td class='l mut'>" + (i + 1) + "</td><td class='l'>" + esc(r.n) + "</td><td class='l'>" + esc(r.t) + "</td><td class='l mut'>" + esc(r.sector) + "</td><td>" + usd(r.spend) + "</td><td>" + usd(r.prev) + "</td><td>" + pct(r.chg_pct) + "</td><td>" + usd(r.outside_paid) + "</td></tr>";
      }).join("") + "</tbody></table>" + (rows.length ? "" : "<p class='mut' style='padding:8px'>No company found.</p>");
  }

  function quartersSvg(r, w) {
    w = w || 1000;
    var q = (r.quarters || []).slice(-48);
    if (!q.length) return "<p class='mut'>No quarters read yet.</p>";
    var H = 200, L = 52, R = 10, T = 12, B = 26, bw = (w - L - R) / q.length;
    var top = Math.max.apply(null, q.map(function (x) { return x[2]; })) * 1.12 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='lb-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='lobbying a quarter'>";
    for (var g = 0; g <= 4; g++) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(top * g / 4).toFixed(1) + "' y2='" + Y(top * g / 4).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(top * g / 4) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + usd(top * g / 4) + "</text>";
    q.forEach(function (x, i) {
      var xx = L + i * bw + bw * 0.12;
      s += "<rect x='" + xx.toFixed(1) + "' y='" + Y(x[2]).toFixed(1) + "' width='" + Math.max(1, bw * 0.76).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(x[2])).toFixed(1) + "' fill='#4da3ff' data-lb-q='" + x[0] + x[1] + "' data-tip='" + esc(x[0] + " " + x[1] + ": " + usd(x[2])) + "'/>";
      if (x[1] === "Q1" || x[1] === "H1") s += "<text x='" + xx.toFixed(1) + "' y='" + (H - 8) + "' class='ax'>" + x[0] + "</text>";
    });
    return s + "</svg>";
  }

  function firmsHtml(r) {
    return "<table class='lb-t'><thead><tr><th class='l'>Outside firms, last four quarters</th><th>Paid</th></tr></thead><tbody>" +
      ((r.firms || []).length ? r.firms.map(function (f) { return "<tr><td class='l'>" + esc(f[0]) + "</td><td>" + usd(f[1]) + "</td></tr>"; }).join("") : "<tr><td class='l mut' colspan='2'>None reported</td></tr>") + "</tbody></table>";
  }
  function issuesHtml(r) {
    return "<table class='lb-t'><thead><tr><th class='l'>Issues lobbied on, last four quarters</th><th>Reports</th></tr></thead><tbody>" +
      ((r.issues || []).length ? r.issues.map(function (f) { return "<tr><td class='l'>" + esc(f[0]) + "</td><td>" + f[1] + "</td></tr>"; }).join("") : "<tr><td class='l mut' colspan='2'>None reported</td></tr>") + "</tbody></table>";
  }
  function coYearsHtml(r) {
    var y = (r.years || []).slice().reverse();
    return "<table class='lb-t' data-lb-cy='1'><thead><tr><th class='l'>Year</th><th>Spend</th><th>Change on a year</th></tr></thead><tbody>" + y.map(function (x, i) {
      var p = y[i + 1];
      return "<tr><td class='l'>" + x[0] + "</td><td>" + usd(x[1]) + "</td><td>" + (p && p[1] ? pct(100 * (x[1] / p[1] - 1)) : "<span class='mut'>–</span>") + "</td></tr>";
    }).join("") + "</tbody></table>";
  }

  function moversHtml(rows, title) {
    return "<table class='lb-t'><thead><tr><th class='l'>" + esc(title) + "</th><th>Last four quarters</th><th>Four before</th><th>Change</th></tr></thead><tbody>" +
      (rows || []).map(function (r) { return "<tr data-lb-t='" + esc(r.t) + "'><td class='l'>" + esc(r.n) + " <span class='mut'>" + esc(r.t) + "</span></td><td>" + usd(r.spend) + "</td><td>" + usd(r.prev) + "</td><td>" + pct(r.chg_pct) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function historySvg(doc, w) {
    w = w || 1000;
    var h = doc.totals || [];
    if (!h.length) return "";
    var H = 220, L = 52, R = 10, T = 12, B = 26, bw = (w - L - R) / h.length;
    var top = Math.max.apply(null, h.map(function (r) { return r[1]; })) * 1.12 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='lb-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='S&P 500 lobbying a year'>";
    for (var g = 0; g <= 4; g++) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(top * g / 4).toFixed(1) + "' y2='" + Y(top * g / 4).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(top * g / 4) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + usd(top * g / 4) + "</text>";
    h.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.15, done = r[3] >= 4;
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + (bw * 0.7).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(r[1])).toFixed(1) + "' fill='" + (done ? "#4da3ff" : "none") + "' stroke='#4da3ff' stroke-dasharray='" + (done ? "0" : "3,2") + "' data-lb-y='" + r[0] + "' data-tip='" + esc(r[0] + ": " + usd(r[1]) + " from " + r[2] + " companies" + (done ? "" : " (" + r[3] + " of 4 quarters read so far)")) + "'/>";
      s += "<text x='" + (x + bw * 0.35).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + (h.length > 14 ? String(r[0]).slice(2) : r[0]) + "</text>";
    });
    return s + "</svg>";
  }

  function yearsHtml(doc) {
    var h = (doc.totals || []).slice().reverse();
    return "<table class='lb-t' data-lb-yrs='1'><thead><tr><th class='l'>Year</th><th>S&P 500 lobbying</th><th>Change on a year</th><th>Companies that lobbied</th><th>Quarters read</th></tr></thead><tbody>" +
      h.map(function (r, i) {
        var p = h[i + 1], ok = r[3] >= 4 && p && p[3] >= 4;
        return "<tr><td class='l'>" + r[0] + "</td><td>" + usd(r[1]) + "</td><td>" + (ok && p[1] ? pct(100 * (r[1] / p[1] - 1)) : "<span class='mut'>–</span>") + "</td><td>" + r[2] + "</td><td>" + r[3] + " of 4</td></tr>";
      }).join("") + "</tbody></table>";
  }

  function sectorsHtml(doc) {
    var s = doc.sectors || [], top = s.length ? s[0][1] : 1;
    return "<table class='lb-t'><thead><tr><th class='l'>Sector</th><th>Spend</th><th>Companies</th><th class='l'></th></tr></thead><tbody>" +
      s.map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + usd(r[1]) + "</td><td>" + r[2] + "</td><td class='l'><span style='display:inline-block;height:9px;border-radius:2px;background:#4da3ff;width:" + Math.round(180 * r[1] / top) + "px'></span></td></tr>"; }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null, sel = "";
    var tip = $("lb-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    function show(t) {
      var r = (doc.companies || []).filter(function (x) { return x.t === t; })[0];
      if (!r) return;
      sel = t;
      $("s-company").hidden = false;
      var w = doc.window || [];
      $("lb-co-h").innerHTML = esc(r.n) + " <span>" + esc(r.t) + " · " + usd(r.spend) + " in the four quarters to " + esc(w[w.length - 1] || "?") + ", lobbying a quarter</span>";
      $("lb-co-svg").innerHTML = quartersSvg(r, Math.max(600, Math.min(1500, $("lb-co-svg").clientWidth || 1000)));
      $("lb-co-firms").innerHTML = firmsHtml(r);
      $("lb-co-issues").innerHTML = issuesHtml(r);
      $("lb-co-years").innerHTML = coYearsHtml(r);
      $("lb-top").innerHTML = topHtml(doc, $("lb-search").value, sel);
      d.body.setAttribute("data-lb-sel", t);
    }
    d.addEventListener("click", function (e) {
      var tr = e.target && e.target.closest && e.target.closest("tr[data-lb-t]");
      if (!tr || !doc) return;
      show(tr.getAttribute("data-lb-t"));
      if (tr.closest("#lb-risers,#lb-fallers")) $("s-company").scrollIntoView({ behavior: "smooth", block: "start" });
    });
    $("lb-search").addEventListener("input", function () { if (doc) $("lb-top").innerHTML = topHtml(doc, this.value, sel); });
    win.fetch("/data/lobbying.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("lobbying " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      var cov = (j.coverage || {}).quarters_by_year || [];
      $("lb-status").textContent = "lda.gov filings · " + (j.companies || []).length + " S&P 500 companies with spend · years in the bank " + (cov.length ? cov[0][0] + "-" + cov[cov.length - 1][0] : "none yet") + " · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("lb-read").textContent = j.read || "Reading the filings; the first full year is still being read.";
      $("lb-tiles").innerHTML = tiles(j);
      $("lb-top").innerHTML = topHtml(j, "", "");
      $("lb-risers").innerHTML = moversHtml(j.risers, "Raised the most");
      $("lb-fallers").innerHTML = moversHtml(j.fallers, "Cut the most");
      $("lb-hist").innerHTML = historySvg(j, Math.max(600, Math.min(1500, $("lb-hist").clientWidth || 1000)));
      $("lb-years").innerHTML = yearsHtml(j);
      $("lb-sectors").innerHTML = sectorsHtml(j);
      var want = (win.location.hash.match(/#t=([A-Za-z.\-]+)/) || [])[1];
      if (want) show(want.toUpperCase()); else if ((j.companies || []).length) show(j.companies[0].t);
      d.body.setAttribute("data-lb-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-lb-ready", "error"); $("lb-status").textContent = "Could not read the lobbying data (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, topHtml: topHtml, quartersSvg: quartersSvg, firmsHtml: firmsHtml, issuesHtml: issuesHtml, coYearsHtml: coYearsHtml, moversHtml: moversHtml, historySvg: historySvg, yearsHtml: yearsHtml, sectorsHtml: sectorsHtml, usd: usd };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHLobbying = api;
})(typeof window !== "undefined" ? window : globalThis);
