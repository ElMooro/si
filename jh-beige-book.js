/* jh-beige-book.js 1.0.0 - Beige Book page (beige-book.html): every Fed Beige Book since 1970 scored for tone by JustHodl's own word
   lists, national and by district and topic, with recession bands, the change on a year and the tested record of weak readings.
   Reads /data/beige-book.json from justhodl-beige-book. Bloomberg's BEIGE function for JustHodl, 2026-12-30. */
(function (root) {
  "use strict";
  var TOPIC_COL = { labor: "#4da3ff", prices: "#e76624", consumer: "#2fbf71", manufacturing: "#b36bff", realestate: "#ffd23f", banking: "#22c3c3", energy: "#9acd32" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function f1(v) { return v == null || !isFinite(v) ? "–" : (v > 0 ? "+" : "") + v.toFixed(1); }
  function chg(v) { return v == null || !isFinite(v) ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + f1(v) + "</span>"; }
  function heat(v) {
    if (v == null || !isFinite(v)) return "transparent";
    var a = Math.min(1, Math.abs(v) / 60) * 0.55 + 0.08;
    return v >= 0 ? "rgba(47,191,113," + a.toFixed(2) + ")" : "rgba(255,92,108," + a.toFixed(2) + ")";
  }
  function ord(n) { n = Math.round(n); var t = n % 100, u = n % 10; return n + (t >= 11 && t <= 13 ? "th" : u === 1 ? "st" : u === 2 ? "nd" : u === 3 ? "rd" : "th"); }
  function mlabel(m) { var M = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return M[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }

  function tiles(doc) {
    var l = doc.latest || {}, ds = (doc.districts || []).filter(function (r) { return r[2] != null; }).slice().sort(function (a, b) { return b[2] - a[2]; });
    var t = [["Newest report", esc(l.label || "–")], ["National tone", f1(l.tone) + " <small>" + (l.pct == null ? "" : ord(l.pct) + " pct since 1970") + "</small>"],
      ["Change on a year", chg(l.chg_1y)], ["Mentions of recession", String(l.recession == null ? "–" : l.recession)], ["Mentions of uncertainty", String(l.uncertain == null ? "–" : l.uncertain)],
      ["Warmest district", ds[0] ? esc(ds[0][1]) + " <small>" + f1(ds[0][2]) + "</small>" : "–"], ["Coolest district", ds.length ? esc(ds[ds.length - 1][1]) + " <small>" + f1(ds[ds.length - 1][2]) + "</small>" : "–"]];
    return t.map(function (x) { return "<div class='bb-tile'><div class='bb-k'>" + esc(x[0]) + "</div><div class='bb-v'>" + x[1] + "</div></div>"; }).join("");
  }

  function bands(rec) {
    // recession months -> [[start, end], ...]
    var out = [], cur = null;
    (rec || []).forEach(function (m) {
      if (cur && next(cur[1]) === m) cur[1] = m; else { if (cur) out.push(cur); cur = [m, m]; }
    });
    if (cur) out.push(cur);
    return out;
    function next(m) { var y = +m.slice(0, 4), mo = +m.slice(5, 7) + 1; if (mo > 12) { mo = 1; y++; } return y + "-" + String(mo).padStart(2, "0"); }
  }

  function lineSvg(pts, rec, opts) {
    // pts [[month, value]], drawn on a month axis; opts {w, h, col, zero, attr, unit}
    opts = opts || {};
    var w = opts.w || 1000, H = opts.h || 260, L = 44, R = 10, T = 10, B = 24;
    var v = pts.filter(function (p) { return p[1] != null; });
    if (v.length < 2) return "<p class='mut'>Too few reports.</p>";
    var t0 = mi(v[0][0]), t1 = mi(v[v.length - 1][0]);
    var vals = v.map(function (p) { return p[1]; }), hi = Math.max.apply(null, vals), lo = Math.min.apply(null, vals);
    if (opts.zero) { hi = Math.max(hi, 0); lo = Math.min(lo, 0); }
    if (hi === lo) hi = lo + 1;
    var X = function (m) { return L + (w - L - R) * (mi(m) - t0) / (t1 - t0 || 1); }, Y = function (x) { return T + (H - T - B) * (1 - (x - lo) / (hi - lo)); };
    var s = "<svg class='bb-svg' viewBox='0 0 " + w + " " + H + "' role='img' " + (opts.attr || "") + ">";
    bands(rec).forEach(function (b) { if (mi(b[1]) < t0 || mi(b[0]) > t1) return; var x0 = Math.max(L, X(b[0])), x1 = Math.min(w - R, X(b[1]) + 2); s += "<rect x='" + x0.toFixed(1) + "' y='" + T + "' width='" + Math.max(1, x1 - x0).toFixed(1) + "' height='" + (H - T - B) + "' fill='#ffffff' opacity='0.07' data-bb-rec='" + b[0] + "'/>"; });
    for (var g = 0; g <= 4; g++) { var gv = lo + (hi - lo) * g / 4; s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(gv).toFixed(1) + "' y2='" + Y(gv).toFixed(1) + "' stroke='#1f232c'/><text x='" + (L - 5) + "' y='" + (Y(gv) + 4).toFixed(1) + "' text-anchor='end' class='ax'>" + gv.toFixed(0) + "</text>"; }
    if (opts.zero) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#5a6170'/>";
    for (var y = Math.ceil(+v[0][0].slice(0, 4) / 5) * 5; y <= +v[v.length - 1][0].slice(0, 4); y += 5) s += "<text x='" + X(y + "-01").toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle' class='ax'>" + y + "</text>";
    if (opts.bars) {
      v.forEach(function (p) { var y0 = Y(0), y1 = Y(p[1]); s += "<rect x='" + (X(p[0]) - 1.2).toFixed(1) + "' y='" + Math.min(y0, y1).toFixed(1) + "' width='2.4' height='" + Math.max(0.5, Math.abs(y1 - y0)).toFixed(1) + "' fill='" + (p[1] >= 0 ? "#2fbf71" : "#ff5c6c") + "' data-bb-bar='" + p[0] + "' data-tip='" + esc(mlabel(p[0]) + ": " + f1(p[1]) + " on a year") + "'/>"; });
    } else {
      s += "<path d='" + v.map(function (p, i) { return (i ? "L" : "M") + X(p[0]).toFixed(1) + " " + Y(p[1]).toFixed(1); }).join("") + "' fill='none' stroke='" + (opts.col || "#4da3ff") + "' stroke-width='1.6' data-bb-line='1'/>";
      v.forEach(function (p) { s += "<circle cx='" + X(p[0]).toFixed(1) + "' cy='" + Y(p[1]).toFixed(1) + "' r='3' fill='transparent' data-bb-pt='" + p[0] + "' data-tip='" + esc(mlabel(p[0]) + ": " + f1(p[1]) + (opts.unit || "")) + "'/>"; });
    }
    return s + "</svg>";
    function mi(m) { return +m.slice(0, 4) * 12 + (+m.slice(5, 7) - 1); }
  }

  function districtsHtml(doc) {
    var topics = doc.topics || [];
    return "<table class='bb-t bb-heat' data-bb-dist='1'><thead><tr><th class='l'>District</th><th>Tone</th><th>Change on last report</th><th>Change on a year</th><th>Rank in own record</th>" +
      topics.map(function (t) { return "<th>" + esc(t[1]) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      (doc.districts || []).map(function (r) {
        return "<tr data-bb-d='" + esc(r[0]) + "'><td class='l'><b>" + esc(r[1]) + "</b></td><td style='background:" + heat(r[2]) + "'>" + f1(r[2]) + "</td><td>" + chg(r[3]) + "</td><td>" + chg(r[4]) + "</td><td>" + (r[5] == null ? "–" : ord(r[5]) + " pct") + "</td>" +
          topics.map(function (t) { var v = (r[6] || {})[t[0]]; return "<td style='background:" + heat(v) + "'>" + f1(v) + "</td>"; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  }

  function testHtml(doc) {
    var t = doc.test || {};
    function row(k, nm) {
      var x = t[k] || {};
      return "<tr><td class='l'><b>" + esc(nm) + "</b><br><span class='mut'>" + esc((x.from || "") + " to " + (x.to || "")) + "</span></td><td>" + (x.low_reports == null ? "–" : x.low_reports) + "</td><td>" + (x.recession_after_low == null ? "–" : x.recession_after_low + "%") +
        "</td><td>" + (x.recession_after_other == null ? "–" : x.recession_after_other + "%") + "</td><td>" + (x.spx6_after_low == null ? "–" : f1(x.spx6_after_low) + "% <span class='mut'>(" + x.spx6_up_after_low + "% up)</span>") +
        "</td><td>" + (x.spx6_after_other == null ? "–" : f1(x.spx6_after_other) + "% <span class='mut'>(" + x.spx6_up_after_other + "% up)</span>") + "</td></tr>";
    }
    var verdict = t.warns_of_recession ? "Weak readings came before more recessions in both periods." : "Weak readings did not come before more recessions in both periods.";
    verdict += t.low_beats_for_stocks ? " The S&P 500 did better six months after weak readings in both periods (bad news was usually priced in)." : " After weak readings the S&P 500 did not do better in both periods.";
    return "<table class='bb-t' data-bb-test='1'><thead><tr><th class='l'>Period</th><th>Weak reports</th><th>Recession began within a year, after weak</th><th>After the rest</th><th>S&amp;P 500 six months later, after weak</th><th>After the rest</th></tr></thead><tbody>" +
      row("early", "Rule set: 1970 to 2005") + row("late", "Checked: 2006 on") + "</tbody></table><p class='bb-note'>" + esc(verdict) + "</p>";
  }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, body = d.body;
    var tip = $("bb-tip");
    d.addEventListener("mousemove", function (e) {
      var t = e.target && e.target.getAttribute && e.target.getAttribute("data-tip");
      if (!tip) return;
      if (!t) { tip.hidden = true; return; }
      tip.textContent = t; tip.hidden = false;
      tip.style.left = Math.min(e.clientX + 12, win.innerWidth - 300) + "px"; tip.style.top = (e.clientY + 14) + "px";
    });
    win.fetch("/data/beige-book.json", { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(function (doc) {
      var cv = doc.coverage || {}, cols = doc.series_cols || [], S = doc.series || [];
      $("bb-status").textContent = cv.reports_scored + " reports scored, " + mlabel(cv.first || "1970-05") + " to " + mlabel(cv.last || "1970-05") + (cv.left_to_read ? " · " + cv.left_to_read + " older reports still being read" : "") + " · built " + String(doc.generated_at || "").slice(0, 16).replace("T", " ") + " UTC";
      $("bb-read").textContent = doc.read || "";
      $("bb-tiles").innerHTML = tiles(doc);
      $("bb-line").innerHTML = lineSvg(S.map(function (r) { return [r[0], r[1]]; }), doc.recessions, { zero: true, attr: "data-bb-national='1' aria-label='national tone'" });
      $("bb-yoy").innerHTML = lineSvg(S.map(function (r) { return [r[0], r[3]]; }), doc.recessions, { zero: true, bars: true, h: 200, attr: "data-bb-yoyc='1' aria-label='change on a year'" });
      $("bb-dist").innerHTML = districtsHtml(doc);
      $("bb-test").innerHTML = testHtml(doc);
      var topics = doc.topics || [];
      function showTopic(k) {
        var i = cols.indexOf(k), nm = (topics.filter(function (t) { return t[0] === k; })[0] || [k, k])[1];
        $("bb-topic").innerHTML = lineSvg(S.map(function (r) { return [r[0], r[i]]; }), doc.recessions, { zero: true, col: TOPIC_COL[k], attr: "data-bb-topicline='" + esc(k) + "' aria-label='" + esc(nm) + "'" });
        Array.prototype.forEach.call(d.querySelectorAll("#bb-chips [data-bb-t]"), function (c) { c.classList.toggle("on", c.getAttribute("data-bb-t") === k); });
        body.setAttribute("data-bb-topic", k);
      }
      $("bb-chips").innerHTML = topics.map(function (t) { return "<button type='button' class='bb-chip' data-bb-t='" + esc(t[0]) + "'>" + esc(t[1]) + "</button>"; }).join("");
      d.addEventListener("click", function (e) { var b = e.target.closest && e.target.closest("button[data-bb-t]"); if (b) showTopic(b.getAttribute("data-bb-t")); });
      showTopic((topics[0] || ["labor"])[0]);
      $("bb-method").innerHTML = (doc.method || []).concat(doc.limitations || []).map(function (x) { return "<p style='margin:4px 0'>" + esc(x) + "</p>"; }).join("");
      body.setAttribute("data-bb-ready", "1");
    }).catch(function (e) { $("bb-status").textContent = "Could not read the Beige Book scores (" + e.message + ")."; body.setAttribute("data-bb-ready", "error"); });
  }

  var api = { mount: mount, ord: ord, tiles: tiles, bands: bands, lineSvg: lineSvg, districtsHtml: districtsHtml, testHtml: testHtml };
  root.JHBeigeBook = api;
  if (typeof module === "object" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : this);
