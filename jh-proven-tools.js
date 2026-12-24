/* jh-proven-tools.js 1.2.0 (2026-12-23; 1.2.0 adds the strict test: costs, survivors and the luck bar beside every verdict, section
 * s-strict) jh-reskin-skip - the page behind /proven-tools.html.
 *
 * Khalid, 2026-12-21 22:02 UTC: "Build all three" - the third: "Proven tools first: many tools showed no edge in testing, so move
 * those into a reference group".
 *
 * Reads /data/tool-verdicts.json (engine justhodl-tool-verdicts, daily 05:20 UTC). Draws the counts, a picture of every tool that was
 * tested against simply holding (x: extra return a year, y: how much smaller the worst fall was, per half of the test), and the four
 * lists: proven, cuts risk, reference (tested, no edge), not tested. The S&P 500 bought and held is the first row of every list. */
(function (root) {
  "use strict";
  var VERSION = "1.3.0";
  var COL = { edge: "#22c55e", risk: "#38bdf8", weak: "#8a8a8a", none: "#8a8a8a" };
  var WORD = { edge: "PROVEN", risk: "CUTS RISK", weak: "WEAK EDGE", none: "NO EDGE", untested: "NOT TESTED" };
  var BASIS = { engine: "the tool's own record", numbers: "read from its test numbers", study: "the chart module's own study", none: "" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function sg(x, d) { return num(x) ? (x < 0 ? "\u2212" : "+") + Math.abs(x).toFixed(d == null ? 1 : d) : "\u2014"; }
  function pct(x) { return num(x) ? (x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(1) + "%" : "\u2014"; }
  function tag(v) { return "<span class='pt-v " + esc(v) + "'>" + esc(WORD[v] || v) + "</span>"; }
  function by(doc, vs, kind) { return (doc.tools || []).filter(function (t) { return t.kind === (kind || "tool") && vs.indexOf(t.verdict) >= 0; }); }
  /* the two halves of a tool's test against holding: [extra return a year, points taken off the worst fall] */
  function gain(t, half) {
    var p = t.cmp && t.cmp[half]; if (!p || !p[0] || !p[1]) return null;
    var r = p[0], h = p[1]; if (!num(r[0]) || !num(h[0]) || !num(r[1]) || !num(h[1])) return null;
    return { x: r[0] - h[0], y: r[1] - h[1], rule: r, hold: h };
  }
  function tiles(doc) {
    var c = doc.counts || {}, g = doc.groups || {};
    function t(v, n, big, say, href) { return "<a class='pt-tile " + v + "' href='" + href + "'><span class='lbl'>" + n + "</span><span class='big'>" + big + "</span><span class='say'>" + say + "</span></a>"; }
    return "<div class='pt-tiles'>" +
      t("edge", "Proven", c.edge || 0, "held up in testing", "#s-proven") +
      t("risk", "Cuts risk", c.risk || 0, "smaller falls, no extra return", "#s-risk") +
      t("none", "Reference", g.ref || 0, "tested, no edge to rely on", "#s-ref") +
      t("untested", "Not tested", c.untested || 0, "no test yet, not a failure", "#s-untested") + "</div>";
  }
  function benchRow(doc) {
    var b = doc.bench; if (!b) return "";
    var f = function (x) { return x ? pct(x[0]) + " a year, worst fall " + pct(x[1]) : "\u2014"; };
    return "<tr class='bench' data-t='SPY'><td class='nm'>" + esc(b.name) + "<div class='pt-dim'>what every tool has to beat</div></td><td>benchmark</td><td class='note'>" + esc(b.periods[1]) + ": " + f(b.late) + "; " + esc(b.periods[0]) + ": " + f(b.early) + ".</td><td class='num mt'>\u2014</td><td class='num mt'>\u2014</td></tr>";
  }
  /* a difference under half a point is the same fall */
  function fallCell(g) { return !g ? "" : Math.abs(g.y) < 0.5 ? "the same" : Math.abs(g.y).toFixed(0) + " pts " + (g.y > 0 ? "smaller" : "bigger"); }
  /* 2026-12-23 strict test (Khalid, Dec 23 03:36 UTC: "...exactly how would hedge funds and institutional investors want it") */
  var SV = { pass: "PASSES STRICT", after_costs: "HOLDS AFTER COSTS", still_risk: "STILL CUTS RISK", weak: "WEAK AFTER COSTS", fails: "GONE AFTER COSTS",
    risk_gone: "NO LESS FALL AFTER COSTS", no_trades: "FORECAST", not_checked: "NOT CHECKED", untested: "NOT CHECKED" };
  var SURV = { free: "names as they were at the time", partly: "some early names missing", risk: "today's names used back in time" };
  function stag(st) { return st ? "<span class='pt-st " + esc(st.v) + "' title='" + esc(st.label + ". " + (st.words || "")) + "'>" + esc(SV[st.v] || st.v) + "</span>" : ""; }
  function strictTiles(doc) {
    var c = (doc.strict || {}).counts || {};
    function t(v, n, say) { return "<div class='pt-stile " + v + "' data-st='" + v + "'><span class='lbl'>" + n + "</span><span class='big'>" + (c[v] || 0) + "</span><span class='say'>" + say + "</span></div>"; }
    return "<div class='pt-stiles'>" + t("pass", "Passes the strict test", "after costs, names as they were, t 3 on the whole record") + t("after_costs", "Holds after costs", "ahead after costs from 2011 with t 2, but not the full bar") +
      t("still_risk", "Still cuts risk after costs", "falls a fifth less, gives up under 1.5 points a year") + t("weak", "Weak after costs", "still ahead, t 1 to 2") +
      t("fails", "Gone after costs", "no lead once costs or survivors are counted") + t("risk_gone", "No smaller fall after costs", "sold on smaller falls, not after costs") + "</div>";
  }
  function strictTable(doc) {
    var rows = (doc.tools || []).filter(function (t) { return t.strict && ["pass", "after_costs", "still_risk", "weak", "fails", "risk_gone"].indexOf(t.strict.v) >= 0; });
    var ord = { pass: 0, after_costs: 1, still_risk: 2, weak: 3, fails: 4, risk_gone: 5 };
    rows.sort(function (a, b) { return ord[a.strict.v] - ord[b.strict.v] || (b.strict.late_t || -9) - (a.strict.late_t || -9); });
    if (!rows.length) return "<div class='pt-empty'>The engines have not published their strict test yet.</div>";
    var h = "<div class='pt-scroll'><table class='pt-tbl pt-stbl'><thead><tr><th>Tool</th><th>Its verdict</th><th>Strict test</th><th class='num' title='After costs, 2011 on, a year'>After costs</th><th class='num' title='The field it is compared with, 2011 on, a year'>Field</th><th class='num' title='t of the lead after costs, 2011 on (2 needed)'>t from 2011</th><th class='num' title='t of the lead after costs on the whole record (3 needed)'>t whole</th><th class='num' title='What trading costs took, a year'>Costs</th><th>Data</th></tr></thead><tbody>";
    h += "<tr class='bench'><td class='nm'>The field</td><td colspan='8' class='note'>Each rule is compared with what it picks from, held equally: S&amp;P 500 members, all themes, all markets or all government bonds.</td></tr>";
    rows.forEach(function (t) {
      var s = t.strict, f = function (x) { return num(x) ? pct(x * 100) : "\u2014"; };
      h += "<tr data-id='" + esc(t.id) + "' data-st='" + esc(s.v) + "'><td class='nm'><a href='" + esc(where(t)) + "'>" + esc(t.name) + "</a><div class='pt-dim'>" + esc(s.words || "") + "</div></td><td>" + tag(t.verdict) + "</td><td>" + stag(s) + "</td>" +
        "<td class='num" + (num(s.net_ann) && num(s.base_ann) ? (s.net_ann >= s.base_ann ? " pos" : " neg") : "") + "' data-l='After costs'>" + f(s.net_ann) + "</td><td class='num' data-l='Field'>" + f(s.base_ann) + "</td>" +
        "<td class='num' data-l='t from 2011'>" + (num(s.late_t) ? s.late_t.toFixed(1) : "\u2014") + "</td><td class='num' data-l='t whole'>" + (num(s.whole_t) ? s.whole_t.toFixed(1) : "\u2014") + "</td>" +
        "<td class='num' data-l='Costs'>" + f(s.cost_ann) + "</td><td data-l='Data'>" + esc(SURV[s.survivor] || "") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function where(t) {
    if (t.href === "/chart.html") return "/chart.html";
    return t.href;
  }
  function table(doc, rows, opts) {
    opts = opts || {};
    if (!rows.length) return "<div class='pt-empty'>None today.</div>";
    if (opts.family) { var fo = []; rows.forEach(function (t) { if (fo.indexOf(t.family) < 0) fo.push(t.family); }); rows = [].concat.apply([], fo.map(function (f) { return rows.filter(function (t) { return t.family === f; }); })); }
    var fam = null, h = "<div class='pt-scroll'><table class='pt-tbl'><thead><tr><th>Tool</th><th>Verdict</th><th>What its test found</th>" + (opts.plain ? "" : "<th class='num' title='Return a year minus holding, on the years it had not seen'>Return vs holding</th><th class='num' title='Points taken off the worst fall, on the years it had not seen'>Worst fall</th>") + "</tr></thead><tbody>";
    if (!opts.plain) h += benchRow(doc);
    rows.forEach(function (t) {
      if (opts.family && t.family !== fam) { fam = t.family; h += "<tr class='grp'><td colspan='" + (opts.plain ? 3 : 5) + "'>" + esc(fam) + "</td></tr>"; }
      var g = gain(t, "late");
      h += "<tr data-id='" + esc(t.id) + "' data-v='" + esc(t.verdict) + "'><td class='nm'><a href='" + esc(where(t)) + "'>" + esc(t.name) + "</a>" + (t.does ? "<div class='pt-dim'>" + esc(t.does) + "</div>" : "") + "</td><td>" + tag(t.verdict) +
        (t.stale ? "<div class='pt-dim'>last read " + esc(t.as_of || "earlier") + "</div>" : "") + (t.strict && t.strict.v !== "no_trades" ? "<div>" + stag(t.strict) + "</div>" : "") + "</td><td class='note' title='" + esc((t.basis && BASIS[t.basis] ? "Source: " + BASIS[t.basis] : "") + (t.as_of ? ", " + t.as_of : "")) + "'>" + esc(t.record || "") + "</td>" +
        (opts.plain ? "" : "<td class='num" + (g ? (g.x >= 0 ? " pos" : " neg") : " mt") + "' data-l='Return vs holding'>" + (g ? sg(g.x) + " pts" : "") + "</td><td class='num" + (g ? (Math.abs(g.y) < 0.5 ? "" : g.y > 0 ? " pos" : " neg") : " mt") + "' data-l='Worst fall'>" + fallCell(g) + "</td>") + "</tr>";
    });
    return h + "</tbody></table></div>";
  }
  /* one dot per tool whose record compares it with holding; right = more return, up = smaller worst fall */
  function mapPoints(doc, half) {
    return (doc.tools || []).filter(function (t) { return t.kind === "tool"; }).map(function (t) { var g = gain(t, half); return g ? { t: t, x: g.x, y: g.y, g: g } : null; }).filter(Boolean);
  }
  function mark(v, x, y, r) {
    var c = COL[v] || COL.none;
    if (v === "edge") return "<circle cx='" + x + "' cy='" + y + "' r='" + r + "' fill='" + c + "' stroke='#000' stroke-width='2'/>";
    if (v === "risk") return "<path d='M" + x + " " + (y - r - 1) + "l" + (r + 1) + " " + (r + 1) + "l-" + (r + 1) + " " + (r + 1) + "l-" + (r + 1) + " -" + (r + 1) + "z' fill='" + c + "' stroke='#000' stroke-width='2'/>";
    return "<rect x='" + (x - r + 1) + "' y='" + (y - r + 1) + "' width='" + (2 * r - 2) + "' height='" + (2 * r - 2) + "' fill='none' stroke='" + c + "' stroke-width='2'/>";
  }
  function mapSvg(doc, half, W) {
    var pts = mapPoints(doc, half), phone = W < 560, H = phone ? 420 : 500, m = { l: 46, r: 16, t: 26, b: 44 };
    if (pts.length < 3) return "<div class='pt-empty'>Not enough tools have this half of the test.</div>";
    var xs = pts.map(function (p) { return p.x; }), ys = pts.map(function (p) { return p.y; });
    var x0 = Math.min(-2, Math.min.apply(null, xs)) - 1, x1 = Math.max(2, Math.max.apply(null, xs)) + 1, y0 = Math.min(-4, Math.min.apply(null, ys)) - 3, y1 = Math.max(4, Math.max.apply(null, ys)) + 3;
    function X(v) { return +(m.l + (v - x0) / (x1 - x0) * (W - m.l - m.r)).toFixed(1); }
    function Y(v) { return +(H - m.b - (v - y0) / (y1 - y0) * (H - m.t - m.b)).toFixed(1); }
    function step(a, b, n) { var s = (b - a) / n, k = [1, 2, 5, 10, 20, 50]; for (var i = 0; i < k.length; i++) if (k[i] >= s) return k[i]; return 50; }
    var h = "<svg viewBox='0 0 " + W + " " + H + "' width='" + W + "' height='" + H + "' role='img' aria-label='Every tested tool against simply holding'>", v, sx = step(x0, x1, phone ? 5 : 9), sy = step(y0, y1, 7);
    for (v = Math.ceil(x0 / sx) * sx; v <= x1; v += sx) h += "<line x1='" + X(v) + "' x2='" + X(v) + "' y1='" + m.t + "' y2='" + (H - m.b) + "' stroke='" + (v === 0 ? "#6b6b6b" : "#1c1c1c") + "'/><text x='" + X(v) + "' y='" + (H - m.b + 15) + "' text-anchor='middle'>" + (v === 0 ? "0" : sg(v, 0)) + "</text>";
    for (v = Math.ceil(y0 / sy) * sy; v <= y1; v += sy) h += "<line y1='" + Y(v) + "' y2='" + Y(v) + "' x1='" + m.l + "' x2='" + (W - m.r) + "' stroke='" + (v === 0 ? "#6b6b6b" : "#1c1c1c") + "'/><text x='" + (m.l - 6) + "' y='" + (Y(v) + 4) + "' text-anchor='end'>" + (v === 0 ? "0" : sg(v, 0)) + "</text>";
    h += "<text class='ax' x='" + (W - m.r) + "' y='" + (H - 8) + "' text-anchor='end'>" + (phone ? "Extra return a year, points" : "Extra return a year against holding, points") + "</text><text class='ax' x='" + m.l + "' y='14'>Smaller worst fall, points</text>";
    if (!phone) h += "<text class='q' x='" + (W - m.r - 6) + "' y='" + (m.t + 14) + "' text-anchor='end'>more return and smaller falls</text><text class='q' x='" + (m.l + 6) + "' y='" + (H - m.b - 8) + "'>less return and bigger falls</text>";
    var ord = { none: 0, weak: 0, risk: 1, edge: 2 };
    pts.sort(function (a, b) { return (ord[a.t.verdict] || 0) - (ord[b.t.verdict] || 0); });
    /* names beside the proven ones, where they do not cover another name */
    var used = [], names = "";
    pts.slice().reverse().forEach(function (p) {
      if (p.t.verdict !== "edge" || phone && used.length > 5) return;
      var n = p.t.name.replace(/^Picking model: /, ""); if (n.length > 30) n = n.slice(0, 29) + "\u2026";
      /* beside the mark, or just above or below it: the first place that covers no other name and no other mark */
      var w = n.length * 6.4, cx = X(p.x), cy = Y(p.y), spot = null;
      [[10, 4], [-10 - w, 4], [8, -9], [8, 17], [-8 - w, -9], [-8 - w, 17], [-w / 2, -12], [-w / 2, 21]].some(function (o) {
        var b = [cx + o[0], cy + o[1] - 10, cx + o[0] + w, cy + o[1] + 3];
        if (b[0] < m.l || b[2] > W - 4 || b[1] < m.t || b[3] > H - m.b) return false;
        if (used.some(function (u) { return b[0] < u[2] && b[2] > u[0] && b[1] < u[3] && b[3] > u[1]; })) return false;
        if (pts.some(function (q) { var qx = X(q.x), qy = Y(q.y); return q !== p && qx + 7 > b[0] && qx - 7 < b[2] && qy + 7 > b[1] && qy - 7 < b[3]; })) return false;
        spot = b; return true;
      });
      if (!spot) return;
      used.push(spot); names += "<text class='nm' x='" + spot[0].toFixed(1) + "' y='" + (spot[3] - 3).toFixed(1) + "'>" + esc(n) + "</text>";
    });
    pts.forEach(function (p, i) { h += "<g class='pt-dot' data-i='" + i + "' data-id='" + esc(p.t.id) + "' tabindex='0'><circle cx='" + X(p.x) + "' cy='" + Y(p.y) + "' r='13' fill='transparent'/>" + mark(p.t.verdict, X(p.x), Y(p.y), 6) + "</g>"; });
    return h + names + "</svg>";
  }
  function legend(n) {
    function k(v, w) { return "<span><svg width='16' height='16' aria-hidden='true'>" + mark(v, 8, 8, 5) + "</svg>" + w + "</span>"; }
    return "<div class='pt-legend'>" + k("edge", "Proven") + k("risk", "Cuts risk") + k("none", "Reference: no edge") + "<span class='pt-dim'>" + n + " tools whose test compares them with holding; the rest are in the lists below</span></div>";
  }
  function changesHtml(doc) {
    var c = doc.changes || []; if (!c.length) return "<div class='pt-empty'>No tool has changed group since the list began on Dec 21, 2026.</div>";
    return "<div class='pt-scroll'><table class='pt-tbl'><thead><tr><th>Date</th><th>Tool</th><th>Was</th><th>Now</th></tr></thead><tbody>" + c.map(function (x) { return "<tr><td>" + esc(x.date) + "</td><td class='nm'>" + esc(x.name) + "</td><td>" + tag(x.from) + "</td><td>" + tag(x.to) + "</td></tr>"; }).join("") + "</tbody></table></div>";
  }
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, doc = null, half = "late";
    function put(id, h) { var e = $(id); if (e) e.innerHTML = h; }
    function drawMap() {
      var box = $("pt-map"); if (!box || !doc) return;
      var W = Math.max(300, Math.min(1360, box.clientWidth || 900));
      box.innerHTML = legend(mapPoints(doc, half).length) + "<div class='pt-plot'>" + mapSvg(doc, half, W) + "<div class='pt-tip' hidden></div></div>";
      var tip = box.querySelector(".pt-tip"), map = {}; mapPoints(doc, half).forEach(function (p) { map[p.t.id] = p; });
      function show(g) {
        var p = map[g.getAttribute("data-id")]; if (!p) return;
        tip.innerHTML = "<b>" + esc(p.t.name) + "</b> " + tag(p.t.verdict) + "<br>" + pct(p.g.rule[0]) + " a year against " + pct(p.g.hold[0]) + "<br>worst fall " + pct(p.g.rule[1]) + " against " + pct(p.g.hold[1]) + "<br><span class='pt-dim'>against " + esc(p.t.cmp.vs) + ", " + esc(p.t.cmp.periods[half === "late" ? 1 : 0]) + "</span>";
        tip.hidden = false;
        var a = g.getBoundingClientRect(), b = tip.parentNode.getBoundingClientRect(), x = a.left - b.left + 22, y = a.top - b.top + 22;
        if (x + tip.offsetWidth > b.width) x = Math.max(0, a.left - b.left - tip.offsetWidth - 4);
        tip.style.left = x + "px"; tip.style.top = Math.min(y, b.height - tip.offsetHeight - 4) + "px";
      }
      [].forEach.call(box.querySelectorAll(".pt-dot"), function (g) {
        g.addEventListener("mouseenter", function () { show(g); }); g.addEventListener("focus", function () { show(g); });
        g.addEventListener("mouseleave", function () { tip.hidden = true; }); g.addEventListener("blur", function () { tip.hidden = true; });
        g.addEventListener("click", function () {
          show(g); var r = d.querySelector(".pt-tbl tr[data-id='" + g.getAttribute("data-id") + "']"); if (!r) return;
          [].forEach.call(d.querySelectorAll(".pt-tbl tr.hit"), function (x) { x.classList.remove("hit"); }); r.classList.add("hit"); r.scrollIntoView({ block: "center", behavior: "smooth" });
        });
      });
    }
    function paint() {
      put("pt-status", "<b>" + esc(doc.headline) + "</b> Read " + esc(String(doc.generated_at || "").slice(0, 10)) + " from each tool's own test record" + ((doc.missing || []).length ? "; " + doc.missing.length + " could not be read today and keep their last verdict" : "") + ".");
      put("pt-tiles", tiles(doc));
      var st = doc.strict || {};
      put("pt-strict", "<p class='pt-shead' id='pt-shead'>" + esc(st.headline || "") + "</p>" + strictTiles(doc) + strictTable(doc) +
        "<ul class='pt-list'><li>" + esc(st.bar || "") + "</li><li>Trading costs: " + esc(st.costs || "") + "</li><li>A forecast (volatility, a call on inflation) makes no trades, so costs do not apply; a switch between the market and cash trades a few times a year and is marked not checked until its engine counts it.</li></ul>");
      put("pt-proven", table(doc, by(doc, ["edge"]), { family: true }));
      put("pt-risk", table(doc, by(doc, ["risk"]), { family: true }));
      put("pt-ref", table(doc, by(doc, ["weak", "none"]), { family: true }));
      put("pt-untested", table(doc, by(doc, ["untested"]), { family: true, plain: true }));
      put("pt-rules", table(doc, by(doc, ["edge", "risk", "weak", "none", "untested"], "rule"), { plain: true }));
      put("pt-changes", changesHtml(doc));
      put("pt-method", "<ul class='pt-list'>" + (doc.method || []).map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>");
      drawMap();
      win.fetch("/data/proven-mix.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(function (mx) {
        var box = $("pt-mix"); if (!box) return;
        box.innerHTML = mixTable(mx) + mixCurve(mx, Math.max(320, Math.min(1100, box.clientWidth || 900))) + mixNote(mx) + mixYears(mx);
        d.body.setAttribute("data-pt-mix", "1");
      }).catch(function () { put("pt-mix", "<div class='pt-empty'>The mix has not been published yet.</div>"); });
      if (win.location.hash) { var e = $(win.location.hash.slice(1)); if (e) setTimeout(function () { e.scrollIntoView(); }, 60); }
    }
    [].forEach.call(d.querySelectorAll("[data-pt-half]"), function (b) {
      b.addEventListener("click", function () { half = b.getAttribute("data-pt-half"); [].forEach.call(d.querySelectorAll("[data-pt-half]"), function (x) { x.classList.toggle("on", x === b); }); drawMap(); });
    });
    var rt = 0; win.addEventListener("resize", function () { clearTimeout(rt); rt = setTimeout(drawMap, 150); });
    win.fetch("/data/tool-verdicts.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(function (x) { doc = x; paint(); })
      .catch(function (e) { put("pt-status", "The tool list could not be read right now (" + esc(e.message) + "). Every tool still works from its own page."); });
  }
  /* 2026-12-23 the proven tools held together (justhodl-proven-mix; Khalid, Dec 23 17:39 UTC "Get creative...") */
  var MIXC = { index: "#8c8c8c", proven6040: "#F0B429", three: "#22c55e", balanced: "#38bdf8", credit: "#c084fc" };
  function mixP(x, nd) { return num(x) ? (x * 100).toFixed(nd == null ? 1 : nd) + "%" : "\u2014"; }
  function mixTable(mx) {
    var ms = (mx && mx.mixes) || [];
    if (!ms.length) return "<div class='pt-empty'>The mix has not been published yet.</div>";
    var bench = ms.filter(function (m) { return m.id === "index"; }), rest = ms.filter(function (m) { return m.id !== "index"; });
    rest.sort(function (a, b) { return (((b.periods || {}).late || {}).ratio || -9) - (((a.periods || {}).late || {}).ratio || -9); });
    function row(m) {
      var L = (m.periods || {}).late || {}, E = (m.periods || {}).early || {}, st = m.strict;
      return "<tr data-mix='" + esc(m.id) + "' class='" + (m.id === "index" ? "bench" : m.id === mx.best_late ? "best" : "") + "'><td class='nm'><i style='display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:6px;background:" + (MIXC[m.id] || "#666") + "'></i><b>" + esc(m.name) + "</b><div class='pt-dim'>" + esc(m.what) + "</div></td>" +
        "<td class='num' data-l='2011 on, a year'>" + mixP(L.ann) + "</td><td class='num' data-l='Swings a year'>" + mixP(L.vol) + "</td><td class='num' data-l='Worst fall'>" + mixP(L.worst, 0) + "</td><td class='num' data-l='Return per unit of swing'>" + (num(L.ratio) ? L.ratio.toFixed(2) : "\u2014") + "</td>" +
        "<td class='num' data-l='1997-2010'>" + mixP(E.ann) + " <span class='pt-dim'>(" + mixP(E.worst, 0) + ")</span></td><td data-l='Against the 60/40'>" + (st ? stag({ v: st.verdict, label: st.label }) : "<span class='pt-dim'>the yardstick</span>") + "</td></tr>";
    }
    return "<div class='pt-scroll'><table class='pt-tbl pt-mixt'><thead><tr><th>Mix</th><th class='num'>2011 on, a year</th><th class='num'>Swings a year</th><th class='num'>Worst fall</th><th class='num'>Return per swing</th><th class='num'>1997-2010 (worst)</th><th>Against the 60/40</th></tr></thead><tbody>" +
      bench.concat(rest).map(row).join("") + "</tbody></table></div>";
  }
  function mixCurve(mx, W) {
    var ms = (mx && mx.mixes) || [], H = W < 560 ? 240 : 300, L = 44, R = 10, T = 10, B = 24;
    var all = []; ms.forEach(function (m) { (m.curve || []).forEach(function (p) { all.push(p[1]); }); });
    if (all.length < 24) return "";
    var lo = Math.log(Math.min.apply(null, all)), hi = Math.log(Math.max.apply(null, all)), n = (ms[0].curve || []).length;
    function X(i) { return L + i * (W - L - R) / Math.max(1, n - 1); }
    function Y(v) { return T + (hi - Math.log(v)) / (hi - lo || 1) * (H - T - B); }
    var s = "<svg viewBox='0 0 " + W + " " + H + "'>";
    [1, 2, 4, 8].forEach(function (g) { if (Math.log(g) >= lo && Math.log(g) <= hi) s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(g).toFixed(1) + "' y2='" + Y(g).toFixed(1) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (Y(g) + 3).toFixed(1) + "' text-anchor='end'>" + g + "\u00d7</text>"; });
    (ms[0].curve || []).forEach(function (p, i) { if (p[0].slice(5, 7) === "01" && +p[0].slice(0, 4) % 4 === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 7) + "' text-anchor='middle'>" + p[0].slice(0, 4) + "</text>"; });
    ms.forEach(function (m) { var c = m.curve || []; var off = n - c.length; s += "<polyline class='mixline' fill='none' stroke='" + (MIXC[m.id] || "#666") + "' stroke-width='" + (m.id === "index" ? 1.4 : 1.8) + "' points='" + c.map(function (p, i) { return X(i + off).toFixed(1) + "," + Y(p[1]).toFixed(1); }).join(" ") + "'/>"; });
    return "<div class='pt-mixkey'>" + ms.map(function (m) { return "<span><i style='background:" + (MIXC[m.id] || "#666") + "'></i>" + esc(m.name) + "</span>"; }).join("") + "<span class='pt-dim'>growth of 1 since 1997, log scale</span></div><div class='pt-mixcv'>" + s + "</svg></div>";
  }
  function mixYears(mx) {
    var ms = (mx && mx.mixes) || [], yrs = Object.keys((ms[0] || {}).years || {}).sort().reverse();
    if (!yrs.length) return "";
    return "<details><summary class='pt-dim'>Every year since 1997, with the change on the year before</summary><div class='pt-scroll'><table class='pt-tbl pt-mixt pt-yrs'><thead><tr><th>Year</th>" + ms.map(function (m) { return "<th class='num'>" + esc(m.name) + "</th>"; }).join("") + "</tr></thead><tbody>" +
      yrs.map(function (y) { return "<tr><td>" + y + "</td>" + ms.map(function (m) { var v = (m.years || {})[y], p = (m.years || {})[String(+y - 1)]; return "<td class='num' style='color:" + (v > 0 ? "var(--up)" : v < 0 ? "var(--down)" : "inherit") + "'>" + mixP(v) + (num(v) && num(p) ? " <span class='pt-dim'>" + ((v - p) >= 0 ? "+" : "") + ((v - p) * 100).toFixed(0) + "</span>" : "") + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table></div></details>";
  }
  function mixNote(mx) {
    var ms = (mx && mx.mixes) || [], ix = ms.filter(function (m) { return m.id === "index"; })[0], best = ms.filter(function (m) { return m.id === mx.best_late; })[0];
    if (!ix || !best) return "";
    var a = best.periods.late, b = ix.periods.late;
    return "<p class='pt-note'>From 2011, <b>" + esc(best.name) + "</b> made " + mixP(a.ann) + " a year with a worst fall of " + mixP(a.worst, 0) + ", against " + mixP(b.ann) + " and " + mixP(b.worst, 0) + " for the index 60/40. " +
      esc((mx.notes || []).join(" ")) + "</p>";
  }
  var api = { version: VERSION, mount: mount, mixTable: mixTable, mixCurve: mixCurve, mixYears: mixYears, strictTable: strictTable, strictTiles: strictTiles, stag: stag, fallCell: fallCell, tiles: tiles, table: table, mapSvg: mapSvg, mapPoints: mapPoints, gain: gain, by: by, changesHtml: changesHtml, benchRow: benchRow };
  root.JHProvenTools = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : this);
