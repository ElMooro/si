/* jh-drug-approvals.js 1.0.0 - Drug approvals page (drug-approvals.html): every FDA drug approval since 1985 from Drugs@FDA, read by
   justhodl-drug-approvals: new medicines a year with the change on a year, new uses, generics and biosimilars, the S&P 500 drug makers,
   the newest approvals, month by month and by drug class. Reads /data/drug-approvals.json. Bloomberg's FDA and pharma data for JustHodl,
   2026-12-30. */
(function (root) {
  "use strict";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function n0(v) { return v == null || !isFinite(v) ? "–" : Math.round(v).toLocaleString("en-US"); }
  function sgn(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v > 0 ? "+" : "") + v + "</span>"; }
  var KIND = { novel: "New medicine", new_use: "New use", biosimilar: "Biosimilar", generic: "Generic" };

  function tiles(doc) {
    var ys = doc.years || [], last = ys[ys.length - 1] || [], ytd = doc.ytd || [0, 0], best = null;
    ys.slice(0, -1).forEach(function (r) { if (!best || r[1] > best[1]) best = r; });
    var co = (doc.companies || [])[0];
    var t = [["New medicines in " + (last[0] || "?") + " so far", n0(ytd[0]) + " <small>" + n0(ytd[1]) + " a year earlier</small>"],
      ["Record before this year", best ? n0(best[1]) + " <small>in " + best[0] + "</small>" : "–"],
      ["Priority reviews among them", last[3] == null ? "–" : last[3].toFixed(0) + "%"],
      ["New uses approved so far", n0((doc.ytd_uses || [])[0]) + " <small>" + n0((doc.ytd_uses || [])[1]) + " a year earlier</small>"]];
    if (co) t.push(["Most new medicines, S&P 500, 12 months", esc(co.n) + " <small>" + n0(co.novel_1y) + "</small>"]);
    return t.map(function (x) { return "<div class='da-tile'><div class='da-k'>" + esc(x[0]) + "</div><div class='da-v'>" + x[1] + "</div></div>"; }).join("");
  }

  /* bars: new molecules and new biologics stacked a year; line: new uses */
  function historySvg(doc, w) {
    w = w || 1000;
    var h = doc.years || [];
    if (h.length < 3) return "<p class='mut'>Too few years.</p>";
    var H = 260, L = 40, R = 46, T = 12, B = 26, n = h.length, bw = (w - L - R) / n;
    var top = Math.max.apply(null, h.map(function (r) { return r[1]; })) * 1.12 || 1, ut = Math.max.apply(null, h.map(function (r) { return r[4]; })) * 1.1 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); }, Yu = function (v) { return T + (H - T - B) * (1 - v / ut); };
    var s = "<svg class='da-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='new medicines a year'>";
    for (var g = 0; g <= 4; g++) { s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(top * g / 4).toFixed(1) + "' y2='" + Y(top * g / 4).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(top * g / 4) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + Math.round(top * g / 4) + "</text><text x='" + (w - R + 5) + "' y='" + (Yu(ut * g / 4) + 4).toFixed(1) + "' class='ax'>" + Math.round(ut * g / 4) + "</text>"; }
    var line = [];
    h.forEach(function (r, i) {
      var x = L + i * bw + bw * 0.14, mol = r[1] - r[2];
      s += "<rect x='" + x.toFixed(1) + "' y='" + Y(mol).toFixed(1) + "' width='" + (bw * 0.72).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(mol)).toFixed(1) + "' fill='#4da3ff' data-da-y='" + r[0] + "' data-tip='" + esc(r[0] + ": " + r[1] + " new medicines (" + mol + " molecules, " + r[2] + " biologics), " + r[4] + " new uses" + (r[7] == null ? "" : ", " + (r[7] >= 0 ? "+" : "") + r[7] + " on the year")) + "'/>";
      if (r[2]) s += "<rect x='" + x.toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + (bw * 0.72).toFixed(1) + "' height='" + Math.max(0, Y(mol) - Y(r[1])).toFixed(1) + "' fill='#b36bff' data-da-y='" + r[0] + "'/>";
      line.push((x + bw * 0.36).toFixed(1) + "," + Yu(r[4]).toFixed(1));
      if (i % 3 === 0 || i === n - 1) s += "<text x='" + (x + bw * 0.36).toFixed(1) + "' y='" + (H - 8) + "' text-anchor='middle' class='ax'>" + r[0] + "</text>";
    });
    s += "<polyline points='" + line.join(" ") + "' fill='none' stroke='#ffd23f' stroke-width='1.5'/>";
    return s + "</svg><div class='da-keys'><span class='da-key'><i style='background:#4da3ff'></i>new molecules (left)</span><span class='da-key'><i style='background:#b36bff'></i>new biologics (left)</span><span class='da-key'><i style='background:#ffd23f'></i>new uses (right)</span></div>";
  }

  function yearsHtml(doc) {
    var h = (doc.years || []).slice().reverse();
    return "<table class='da-t' data-da-years='1'><thead><tr><th class='l'>Year</th><th>New medicines</th><th>Change on a year</th><th>Of them biologics</th><th>Priority review</th><th>New uses</th><th>Generics</th><th>Biosimilars</th></tr></thead><tbody>" +
      h.map(function (r) { return "<tr><td class='l'>" + r[0] + "</td><td>" + n0(r[1]) + "</td><td>" + sgn(r[7]) + "</td><td>" + n0(r[2]) + "</td><td>" + (r[3] == null ? "–" : r[3].toFixed(0) + "%") + "</td><td>" + n0(r[4]) + "</td><td>" + n0(r[5]) + "</td><td>" + n0(r[6]) + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function companiesHtml(doc) {
    return "<table class='da-t' data-da-co='1'><thead><tr><th class='l'>Company</th><th class='l'>Ticker</th><th>New medicines, 12 months</th><th>New uses, 12 months</th><th>New medicines, 5 years</th><th>Since 2000</th><th class='l'>Latest new medicine</th></tr></thead><tbody>" +
      (doc.companies || []).map(function (c) { return "<tr data-da-t='" + esc(c.t) + "'><td class='l'>" + esc(c.n) + "</td><td class='l'>" + esc(c.t) + "</td><td>" + n0(c.novel_1y) + "</td><td>" + n0(c.uses_1y) + "</td><td>" + n0(c.novel_5y) + "</td><td>" + n0(c.novel_2000) + "</td><td class='l'>" + (c.last_novel ? esc(c.last_brand) + " <span class='mut'>" + esc(c.last_novel) + "</span>" : "<span class='mut'>none since 1985</span>") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function keysHtml(only) {
    return [["", "All"], ["novel", "New medicines"], ["new_use", "New uses"], ["biosimilar", "Biosimilars"], ["sp", "S&P 500 only"]].map(function (k) {
      return "<button class='da-btn" + ((only || "") === k[0] ? " on" : "") + "' data-da-kind='" + k[0] + "'>" + esc(k[1]) + "</button>";
    }).join("");
  }

  function recentHtml(doc, only) {
    var rows = (doc.recent || []).filter(function (r) { return !only || (only === "sp" ? !!r[5] : r[1] === only); });
    if (!rows.length) return "<p class='mut'>None in the last 120 days.</p>";
    return "<table class='da-t' data-da-recent='1'><thead><tr><th class='l'>Approved</th><th class='l'>What</th><th class='l'>Medicine</th><th class='l'>Ingredient</th><th class='l'>Company</th><th class='l'>Kind of drug</th></tr></thead><tbody>" +
      rows.map(function (r) { return "<tr data-da-k='" + r[1] + "'><td class='l'>" + esc(r[0]) + "</td><td class='l'><span class='pill" + (r[7] ? " p" : "") + "'>" + esc(KIND[r[1]] || r[1]) + (r[7] ? ", priority" : "") + "</span></td><td class='l'>" + esc(r[2]) + "</td><td class='l'>" + esc(r[3]) + "</td><td class='l'>" + esc(r[4]) + (r[5] ? " <b>" + esc(r[5]) + "</b>" : "") + "</td><td class='l'>" + (esc(r[6]) || "<span class='mut'>–</span>") + "</td></tr>"; }).join("") + "</tbody></table>";
  }

  function monthsSvg(doc, w) {
    w = w || 1000;
    var m = doc.months || [];
    if (!m.length) return "";
    var H = 180, L = 34, R = 10, T = 10, B = 24, bw = (w - L - R) / m.length;
    var top = Math.max.apply(null, m.map(function (r) { return Math.max(r[1], r[2]); })) * 1.15 || 1;
    var Y = function (v) { return T + (H - T - B) * (1 - v / top); };
    var s = "<svg class='da-svg' viewBox='0 0 " + w + " " + H + "' role='img' aria-label='approvals a month'>";
    m.forEach(function (r, i) {
      var x = L + i * bw;
      s += "<rect x='" + (x + bw * 0.1).toFixed(1) + "' y='" + Y(r[1]).toFixed(1) + "' width='" + (bw * 0.38).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(r[1])).toFixed(1) + "' fill='#4da3ff' data-da-m='" + r[0] + "' data-tip='" + esc(r[0] + ": " + r[1] + " new medicines, " + r[2] + " new uses, " + r[3] + " generics") + "'/>";
      s += "<rect x='" + (x + bw * 0.5).toFixed(1) + "' y='" + Y(r[2]).toFixed(1) + "' width='" + (bw * 0.38).toFixed(1) + "' height='" + Math.max(0, Y(0) - Y(r[2])).toFixed(1) + "' fill='#ffd23f'/>";
      if (i % 3 === 0) s += "<text x='" + (x + bw / 2).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + esc(r[0]) + "</text>";
    });
    return s + "</svg><div class='da-keys'><span class='da-key'><i style='background:#4da3ff'></i>new medicines</span><span class='da-key'><i style='background:#ffd23f'></i>new uses</span></div>";
  }

  function classesHtml(doc) {
    var c = doc.classes || [], top = c.length ? c[0][1] : 1;
    if (!c.length) return "<p class='mut'>No drug classes named.</p>";
    return "<table class='da-t' data-da-cls='1'><thead><tr><th class='l'>Kind of drug</th><th>New medicines</th><th class='l'></th></tr></thead><tbody>" +
      c.map(function (r) { return "<tr><td class='l'>" + esc(r[0]) + "</td><td>" + n0(r[1]) + "</td><td class='l'><span style='display:inline-block;height:9px;border-radius:2px;background:#4da3ff;width:" + Math.round(220 * r[1] / top) + "px'></span></td></tr>"; }).join("") + "</tbody></table>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null, only = "";
    var tip = $("da-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 320) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    d.addEventListener("click", function (e) {
      var b = e.target && e.target.closest && e.target.closest("button[data-da-kind]");
      if (!b || !doc) return;
      only = b.getAttribute("data-da-kind");
      $("da-keys").innerHTML = keysHtml(only);
      $("da-recent").innerHTML = recentHtml(doc, only);
      d.body.setAttribute("data-da-view", only || "all");
    });
    win.fetch("/data/drug-approvals.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("drug approvals " + r.status); return r.json(); }).then(function (j) {
      doc = j;
      $("da-status").textContent = "FDA Drugs@FDA file of " + (j.export_date || "?") + " · " + n0((j.years || []).length) + " years · built " + String(j.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("da-read").textContent = j.read || "";
      $("da-tiles").innerHTML = tiles(j);
      $("da-hist").innerHTML = historySvg(j, Math.max(600, Math.min(1500, $("da-hist").clientWidth || 1000)));
      $("da-years").innerHTML = yearsHtml(j);
      $("da-companies").innerHTML = companiesHtml(j);
      $("da-keys").innerHTML = keysHtml("");
      $("da-recent").innerHTML = recentHtml(j, "");
      $("da-months").innerHTML = monthsSvg(j, Math.max(600, Math.min(1500, $("da-months").clientWidth || 1000)));
      $("da-classes").innerHTML = classesHtml(j);
      d.body.setAttribute("data-da-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-da-ready", "error"); $("da-status").textContent = "Could not read the drug approvals (" + (e && e.message || e) + ")."; });
  }

  var api = { mount: mount, tiles: tiles, historySvg: historySvg, yearsHtml: yearsHtml, companiesHtml: companiesHtml, keysHtml: keysHtml, recentHtml: recentHtml, monthsSvg: monthsSvg, classesHtml: classesHtml };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHDrugApprovals = api;
})(typeof window !== "undefined" ? window : globalThis);
