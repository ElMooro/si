/* jh-decision-desk.js 1.0.0 (2026-12-21) - the page behind /decisions.html.
   Khalid, 2026-12-21 14:45 UTC: "keep working on my system unifiying different data from different engines and pages to come with
   with one unified decision is the main goal we should work on. Bcs we have different engines with different data but we need one
   final decision that takes all the data from all the the different engines for that topic. Analyze them all , rank them based on
   their importance and grade them all and finally come up with one final conclusion".
   Reads /data/decision-desk.json and /data/decision-desk/history.json (engine justhodl-decision-desk, daily 05:10 UTC).
   Draws the final conclusion, one graded decision per topic (markets with the S&P 500 first, the macro calls, US sectors), every
   engine on a topic ranked by importance with its A-F grade, each decision since 1996 against what happened (with a change on a
   year view), the tested record and the sector board. Pure helpers are exported for tests/decision-desk-page.test.js.
   1.1.0 (2026-12-21 16:37 UTC, his "Improve it even further. Keep whats in there dont change it. Just add things to it ... add visuals"):
   adds, without changing what was there: every call on one scale with a year ago, reward vs risk map, engine agreement, grade mix,
   the overall call month by month since 1996 (with change on a year, markets favored vs reduced and what the S&P 500 did after each
   call), what pushes each decision, an engine map of who agrees, every decision since 1996 as one heat map, rule vs hold since 2011
   and sector bars. */
(function () {
  "use strict";
  var VERSION = "1.1.0";
  var COL = { up: "#22c55e", dn: "#ef4444", flat: "#8c8c8c", amber: "#f59e0b", blue: "#42a5f5", acc: "#F0B429", cyan: "#00e5ff" };
  var GCOL = { A: "#22c55e", B: "#84cc16", C: "#f59e0b", D: "#9ca3af", E: "#6b7280", F: "#ef4444" };
  var GNAME = { A: "Proven", B: "Holds up", C: "Faded", D: "No edge", E: "Today only", F: "Stale" };

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function sp(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x).toFixed(nd == null ? 2 : nd) : "\u2014"; }
  function f1(x) { return num(x) ? x.toFixed(1) : "\u2014"; }
  function pct(x) { return num(x) ? Math.round(x) + "%" : "\u2014"; }
  function monthWord(k) { if (!k) return ""; var m = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]; return m[+k.slice(5, 7) - 1] + " " + k.slice(0, 4); }
  function gradeTag(g, big) { return "<span class='dd-g" + (big ? " big" : "") + "' style='color:" + (GCOL[g] || "#888") + ";border-color:" + (GCOL[g] || "#888") + "' title='" + esc(GNAME[g] || "") + "'>" + esc(g || "?") + "</span>"; }
  function callCls(t) {
    var c = t && t.call;
    if (c !== "up" && c !== "down") return "warn";
    if (!t || t.group === "Markets" || t.id === "risk" || t.id === "credit" || t.id === "liquidity" || t.id === "growth") return c === "up" ? "pos" : "neg";
    return c === "up" ? "warn" : "dd-cool";
  }
  function leanTxt(l) { return l === "up" ? "<span class='pos'>\u25b2 up</span>" : (l === "down" ? "<span class='neg'>\u25bc down</span>" : (l === "flat" ? "<span class='pm-dim'>\u25cf flat</span>" : "\u2014")); }
  function verdictWord(v) { return { "edge": "tested edge", "cuts risk": "cuts risk", "weak edge": "weak edge", "no edge": "no edge since 2011" }[v] || "not tested"; }

  /* markets first with the S&P 500 at the top, then the macro calls (risk first), then sectors */
  function topicOrder(topics) {
    var g = { Markets: 0, Macro: 1, Sectors: 2 };
    return (topics || []).map(function (t, i) { return [g[t.group] == null ? 9 : g[t.group], t.id === "spy" || t.id === "risk" ? -1 : 0, i, t]; })
      .sort(function (a, b) { return a[0] - b[0] || a[1] - b[1] || a[2] - b[2]; }).map(function (x) { return x[3]; });
  }
  /* reward for the risk: S&P 500 pinned first, then leaders by what followed today's call over the swing */
  function rewardOrder(rows) {
    var spx = (rows || []).filter(function (r) { return r.id === "spy"; });
    var rest = (rows || []).filter(function (r) { return r.id !== "spy"; }).slice().sort(function (a, b) { return (num(b.reward_risk) ? b.reward_risk : -9) - (num(a.reward_risk) ? a.reward_risk : -9); });
    return spx.concat(rest);
  }
  function yoyDiff(months, vals) {
    var out = [];
    for (var i = 12; i < (months || []).length; i++) out.push([months[i], num(vals[i]) && num(vals[i - 12]) ? vals[i] - vals[i - 12] : null]);
    return out;
  }
  function pairs(months, vals, from) {
    var out = [];
    for (var i = 0; i < (months || []).length; i++) if (!from || months[i] >= from) out.push([months[i], num(vals[i]) ? vals[i] : null]);
    return out;
  }

  function statusHtml(doc) {
    if (!doc) return "Loading&hellip;";
    var c = doc.counts || {}, g = c.by_grade || {};
    return "<b>" + esc((doc.conclusion || {}).text) + "</b> Read " + esc(doc.as_of || "") + ": " + (c.topics || 0) + " topics, " + (c.readings || 0) + " engine readings graded (" +
      (c.weighted || 0) + " carry weight after testing; A " + (g.A || 0) + ", B " + (g.B || 0) + ", C " + (g.C || 0) + ", D " + (g.D || 0) + ", E " + (g.E || 0) + ", F " + (g.F || 0) +
      "). Weights set on 1996-2010, judged on 2011 onward.";
  }
  // what followed the same reading since the test began, beside any month: the honest odds
  function oddsTxt(t, who) {
    if (!num(t.p_up)) return "";
    return " (after this reading " + who + " beat bills over 3 months " + pct(t.p_up) + " of the time since 2011" + (num(t.p_any) ? ", any month " + pct(t.p_any) : "") + ")";
  }
  function conclusionHtml(doc) {
    var c = doc.conclusion || {}, T = {};
    (doc.topics || []).forEach(function (t) { T[t.id] = t; });
    var spx = T.spy || {}, risk = T.risk || {};
    var cls = !/^(Offensive|Defensive|Cautious)/.test(c.stance || "") ? "" : c.stance === "Offensive" ? "pos" : (c.stance === "Defensive" ? "neg" : "warn");
    var h = "<div class='rv-head'><div class='rv-call " + cls + "'>" + esc(String(c.stance || "").toUpperCase()) + "</div>" +
      "<div class='rv-call2'>" + esc(c.stance_text ? c.stance_text[0].toUpperCase() + c.stance_text.slice(1) : "") + "</div>" +
      "<div class='rv-why'>US stocks: <b>" + esc(spx.label || "\u2014") + "</b> " + gradeTag(spx.grade) + oddsTxt(spx, "the S&amp;P 500") + " \u00b7 " +
      "Market regime: <b>" + esc(risk.label || "\u2014") + "</b> " + gradeTag(risk.grade) + (c.macro ? " \u00b7 Backdrop: " + esc(c.macro) : "") + "</div>";
    var f = c.fall || {};
    if (num(f.odds)) h += "<div class='rv-why'>Chance of a 10% fall in the S&amp;P 500 within 26 weeks: <b>" + Math.round(f.odds * 100) + "%</b> with <a href='/barometers.html'>your watchlists</a> in this reading, " +
      Math.round(f.own_odds * 100) + "% without them, " + Math.round(f.usual * 100) + "% usually.</div>";
    function chips(list, word, cls2) {
      if (!list || !list.length) return "";
      return "<div class='rv-why'>" + word + ": " + list.map(function (x) { return "<span class='pm-chip " + cls2 + "' data-dd-go='" + esc(x.id) + "'>" + esc(x.short || x.name) + " " + gradeTag(x.grade) + "</span>"; }).join(" ") + "</div>";
    }
    h += chips(c.favor, "Favor", "pos") + chips(c.avoid, "Hold less", "neg") +
      chips((c.leans || []).filter(function (x) { return x.call === "up"; }), "Leans up, no tested edge (not counted)", "") +
      chips((c.leans || []).filter(function (x) { return x.call === "down"; }), "Leans down, no tested edge (not counted)", "");
    var tr = (c.trusted || []);
    if (tr.length) h += "<div class='rv-why'>Calls you can lean on most (grade A or B): " + tr.map(function (x) { return "<b>" + esc(x.name) + "</b> " + esc(x.label) + " " + gradeTag(x.grade); }).join(" \u00b7 ") + "</div>";
    return h + "</div>";
  }
  function rewardHtml(doc) {
    var rows = rewardOrder((doc.conclusion || {}).reward_risk || []);
    if (!rows.length) return "";
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Market</th><th>Decision</th><th>Grade</th><th class='num'>Avg 3-month return over bills after this call (2011 on)</th><th class='num'>3-month swing (sd)</th><th class='num'>Reward for the risk</th></tr></thead><tbody>";
    rows.forEach(function (r) {
      h += "<tr class='" + (r.id === "spy" ? "bench" : "") + "' data-dd-go='" + esc(r.id) + "' style='cursor:pointer'><td class='nm'>" + esc(r.short) + "</td><td class='" + (r.call === "up" ? "pos" : (r.call === "down" ? "neg" : "warn")) + "'>" + esc(r.label) +
        "</td><td>" + gradeTag(r.grade) + "</td><td class='num'>" + sp(r.expected_3m, 1) + "%</td><td class='num'>" + f1(r.vol_3m) + "%</td><td class='num'>" + (num(r.reward_risk) ? r.reward_risk.toFixed(2) : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function tilesHtml(doc) {
    var h = "", grp = null;
    topicOrder(doc.topics).forEach(function (t) {
      if (t.group !== grp) { if (grp) h += "</div>"; grp = t.group; h += "<h3 class='pm-sub'>" + esc({ Markets: "Markets (next 3 months)", Macro: "Macro calls (from the market regime verdict)", Sectors: "US sectors" }[grp] || grp) + "</h3><div class='pm-tiles dd-tiles'>"; }
      var c = t.counts || {}, te = (t.record || {}).test || {};
      h += "<div class='pm-tile dd-tile' data-dd-topic='" + esc(t.id) + "'><div class='lbl'>" + esc(t.name) + "</div>" +
        "<div class='big " + callCls(t) + "'>" + esc(t.label) + " " + gradeTag(t.grade, true) + "</div>" +
        (num(t.score) ? "<div class='say'>Score <b>" + sp(t.score) + "</b>" + (num(t.p_up) ? " \u00b7 up " + pct(t.p_up) + " of the time after this reading since " + (((t.record || {}).test_from || "2011").slice(0, 4)) + (num(t.p_any) ? " (any month " + pct(t.p_any) + ")" : "") : "") + (num(t.agreement) ? " \u00b7 " + pct(t.agreement) + " of weight agrees" : "") + "</div>" : "") +
        "<div class='say'>" + esc(verdictWord(t.verdict)) + (num(te.hit) ? ": right " + f1(te.hit) + "% of called months since 2011 (base " + f1(te.best_guess) + "%)" : "") + "</div>" +
        "<div class='say'>" + (c.engines || 0) + " engines graded, " + (c.weighted || 0) + " carry weight" + (num(t.year_change) ? " \u00b7 change on a year <b>" + sp(t.year_change) + "</b>" : "") + "</div>" +
        (t.drivers && t.drivers.length ? "<div class='say pm-dim'>Driven by " + t.drivers.slice(0, 2).map(function (d) { return esc(d.name) + " (" + (d.lean === "up" ? "\u25b2" : "\u25bc") + ")"; }).join(", ") + "</div>" : "") + "</div>";
    });
    return h + (grp ? "</div>" : "");
  }
  function gradeChips(t) {
    var g = (t.counts || {}).by_grade || {};
    return "<div class='pm-chips'>" + "ABCDEF".split("").map(function (k) { return "<span class='pm-chip'>" + gradeTag(k) + " " + esc(GNAME[k]) + ": " + (g[k] || 0) + "</span>"; }).join("") + "</div>";
  }
  function enginesHtml(t) {
    if (!t) return "";
    var h = "<p class='pm-note'><b>" + esc(t.name) + "</b>: " + esc(t.label) + " " + gradeTag(t.grade) + " \u00b7 forecasts " + esc(t.outcome || "") + ". Engines are ranked by importance: those that carry weight in the decision first, then by grade, weight and how strongly they held up after 2010.</p>" + gradeChips(t);
    h += "<div class='pm-scroll'><table class='pm-tbl dd-eng'><thead><tr><th class='num'>#</th><th>Grade</th><th>Engine reading</th><th>From</th><th class='num'>Weight</th><th>Leans</th><th class='num'>Now (z)</th><th class='num'>1996-2010 t</th><th class='num'>Since 2011 t</th><th class='num'>Since 2011 hit</th><th>Today</th></tr></thead><tbody>";
    (t.engines || []).forEach(function (r) {
      var te = r.test || {}, tr = r.train || {};
      h += "<tr class='" + ((r.w || 0) > 0 ? "pick" : "") + "'><td class='num'>" + r.rank + "</td><td>" + gradeTag(r.grade) + "</td><td class='nm'>" + (r.page ? "<a href='" + esc(r.page) + "'>" + esc(r.name) + "</a>" : esc(r.name)) +
        "</td><td class='pm-dim'>" + esc(r.kind === "context" ? (r.abstains ? "abstains by design" : (r.own ? "own test: " + r.own.verdict : "today only")) : r.source) + "</td><td class='num'>" + ((r.w || 0) > 0 ? r.w.toFixed(2) : "0") +
        "</td><td>" + leanTxt(r.lean) + "</td><td class='num " + (num(r.z) ? (r.z >= 0 ? "pos" : "neg") : "") + "'>" + (num(r.z) ? sp(r.z * 2.5) : "\u2014") + "</td><td class='num'>" + (num(tr.t) ? tr.t.toFixed(1) : "\u2014") +
        "</td><td class='num " + (num(te.t) ? (te.t >= 1 ? "pos" : (te.t <= -1 ? "neg" : "")) : "") + "'>" + (num(te.t) ? te.t.toFixed(1) : "\u2014") + "</td><td class='num'>" + (num(te.hit) ? f1(te.hit) + "%" : "\u2014") +
        "</td><td class='note'>" + esc(r.read || "") + (r.grade === "F" && num(r.age_h) ? " <span class='stale'>(written " + Math.round(r.age_h / 24) + " days ago)</span>" : "") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function recordHtml(doc) {
    var h = "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th>Topic</th><th>Grade</th><th>Verdict</th><th class='num'>Since 2011 hit</th><th class='num'>Base</th><th class='num'>IC t</th>" +
      "<th class='num'>Rule a year</th><th class='num'>Rule worst fall</th><th class='num'>Hold a year</th><th class='num'>Hold worst fall</th></tr></thead><tbody>";
    topicOrder(doc.topics).forEach(function (t) {
      var rc = t.record || {}, te = rc.test || {}, tm = (rc.timing || {}).test || {}, r = tm.rule || {}, hd = tm.hold || {};
      if (t.id === "sectors") { var st = rc.test || {}; h += "<tr data-dd-go='sectors'><td class='nm'>" + esc(t.name) + "</td><td>" + gradeTag(t.grade) + "</td><td>" + esc(verdictWord(t.verdict)) + "</td><td class='num'>" + (num(st.beat_pct) ? f1(st.beat_pct) + "% of months top 3 beat all" : "\u2014") + "</td><td class='num'>50%</td><td class='num'>" + (num(st.t) ? st.t.toFixed(1) : "\u2014") + "</td><td class='num'>" + f1((st.top || {}).cagr) + "%</td><td class='num neg'>" + f1((st.top || {}).worst) + "%</td><td class='num'>" + f1((st.all || {}).cagr) + "%</td><td class='num neg'>" + f1((st.all || {}).worst) + "%</td></tr>"; return; }
      h += "<tr class='" + (t.id === "spy" ? "bench" : "") + "' data-dd-go='" + esc(t.id) + "' style='cursor:pointer'><td class='nm'>" + esc(t.name) + "</td><td>" + gradeTag(t.grade) + "</td><td>" + esc(verdictWord(t.verdict)) + "</td><td class='num'>" + (num(te.hit) ? f1(te.hit) + "%" : "\u2014") +
        "</td><td class='num'>" + (num(te.best_guess) ? f1(te.best_guess) + "%" : "\u2014") + "</td><td class='num'>" + (num(te.t) ? te.t.toFixed(1) : "\u2014") + "</td><td class='num'>" + (num(r.cagr) ? f1(r.cagr) + "%" : "\u2014") + "</td><td class='num neg'>" + (num(r.worst) ? f1(r.worst) + "%" : "\u2014") +
        "</td><td class='num'>" + (num(hd.cagr) ? f1(hd.cagr) + "%" : "\u2014") + "</td><td class='num neg'>" + (num(hd.worst) ? f1(hd.worst) + "%" : "\u2014") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function sectorsHtml(doc) {
    var t = (doc.topics || []).filter(function (x) { return x.id === "sectors"; })[0];
    if (!t) return "";
    var h = "<p class='pm-note'>Ranked by the combined score (leaders first). " + gradeTag(t.grade) + " " + esc(verdictWord(t.verdict)) + ": since 2011 the top 3 " + (t.record && t.record.test ? "grew " + f1((t.record.test.top || {}).cagr) + "% a year against " + f1((t.record.test.all || {}).cagr) + "% for all sectors (t " + f1(t.record.test.t) + ")" : "have no record yet") + ".</p>";
    h += "<div class='pm-scroll'><table class='pm-tbl'><thead><tr><th class='num'>Rank</th><th>Sector</th><th>Decision</th><th class='num'>Combined score</th><th class='num'>Change on a year</th><th class='num'>3 months</th></tr></thead><tbody>";
    (t.board || []).forEach(function (r) {
      h += "<tr class='" + (r.call === "up" ? "pick" : "") + "'><td class='num'>" + r.rank + "</td><td class='nm'>" + esc(r.name) + " <span class='pm-dim'>" + esc(r.sym) + "</span></td><td class='" + (r.call === "up" ? "pos" : (r.call === "down" ? "neg" : "warn")) + "'>" + (r.call === "up" ? "Favor" : (r.call === "down" ? "Reduce" : "Neutral")) +
        "</td><td class='num'>" + f1(r.score) + "</td><td class='num'>" + sp(r.year_change, 1) + "</td><td class='num'>" + sp(r.r3m, 1) + "%</td></tr>";
    });
    return h + "</tbody></table></div>";
  }

  /* ---------------------------------------------------------------- canvas chart (same drawing as the market regime verdict page) */
  function toTime(s) { s = String(s); return Date.parse((s.length === 7 ? s + "-15" : s.slice(0, 10)) + "T00:00:00Z"); }
  function chart(host, opt) {
    if (!host) return;
    host.innerHTML = "";
    var W = host.clientWidth || 800, H = opt.h || 280, dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = document.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr);
    var series = opt.series.map(function (s) { return { s: s, pts: s.pts.map(function (p) { return [toTime(p[0]), p[1], p[0]]; }) }; });
    var t0 = Infinity, t1 = -Infinity, rng = { l: [Infinity, -Infinity], r: [Infinity, -Infinity] };
    series.forEach(function (S) { var ax = S.s.right ? "r" : "l"; S.pts.forEach(function (p) { if (!num(p[1])) return; t0 = Math.min(t0, p[0]); t1 = Math.max(t1, p[0]); rng[ax][0] = Math.min(rng[ax][0], p[1]); rng[ax][1] = Math.max(rng[ax][1], p[1]); }); });
    if (t0 === Infinity) { host.innerHTML = "<div class='pm-empty'>no data</div>"; return; }
    ["l", "r"].forEach(function (ax) { var R = rng[ax]; if (R[0] === Infinity) return; if (opt.zero && ax === "l") { R[0] = Math.min(R[0], 0); R[1] = Math.max(R[1], 0); } if (R[1] === R[0]) { R[1] += 1; R[0] -= 1; } var pad = (R[1] - R[0]) * 0.06; R[1] += pad; R[0] -= pad; });
    var hasR = rng.r[0] !== Infinity, L = 50, Rm = hasR ? 56 : 10, T = opt.ribbon ? 24 : 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - Rm); }
    function Y(v, ax) { var R = rng[ax || "l"]; return T + (R[1] - v) / (R[1] - R[0]) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    if (opt.ribbon) { var rb = opt.ribbon.map(function (p) { return [toTime(p[0]), p[1]]; }), hw = 15.2 * 864e5; rb.forEach(function (p) { if (!p[1] || p[0] < t0 - hw || p[0] > t1 + hw) return; var xa = Math.max(L, X(p[0] - hw)), xb = Math.min(W - Rm, X(p[0] + hw)); g.fillStyle = p[1]; g.fillRect(xa, 4, Math.max(1, xb - xa + 0.4), 12); }); }
    g.strokeStyle = "#1c1c1c"; g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.lineWidth = 1;
    for (var k = 0; k <= 4; k++) {
      var yy = T + (H - T - B) * (1 - k / 4), vl = rng.l[0] + (rng.l[1] - rng.l[0]) * k / 4;
      g.beginPath(); g.moveTo(L, yy); g.lineTo(W - Rm, yy); g.stroke(); g.fillText(opt.fmt ? opt.fmt(vl) : vl.toFixed(0), 4, yy + 3);
      if (hasR) { var vr = rng.r[0] + (rng.r[1] - rng.r[0]) * k / 4; g.fillText(opt.fmtR ? opt.fmtR(vr) : vr.toFixed(0), W - Rm + 4, yy + 3); }
    }
    var y0 = new Date(t0).getUTCFullYear(), y1 = new Date(t1).getUTCFullYear(), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor(W / 80))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var tx = X(Date.UTC(yr, 0, 1)); g.fillText(String(yr), tx - 12, H - 6); g.beginPath(); g.moveTo(tx, T); g.lineTo(tx, H - B); g.stroke(); }
    if (opt.split) { var sx = X(toTime(opt.split)); g.strokeStyle = "#F0B42966"; g.setLineDash([2, 4]); g.beginPath(); g.moveTo(sx, T); g.lineTo(sx, H - B); g.stroke(); g.setLineDash([]); g.fillStyle = "#F0B429"; g.fillText("tested from here", sx + 4, H - B - 6); }
    if (opt.zero && rng.l[0] < 0) { g.strokeStyle = "#555"; g.setLineDash([3, 3]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - Rm, Y(0)); g.stroke(); g.setLineDash([]); }
    series.forEach(function (S) {
      var s = S.s, ax = s.right ? "r" : "l";
      if (s.bars) { var bw = Math.max(1, (W - L - Rm) / S.pts.length * 0.8); S.pts.forEach(function (p) { if (!num(p[1])) return; g.fillStyle = p[1] >= 0 ? (s.color || COL.up) : (s.colorDn || COL.dn); var y = Y(p[1], ax), yz = Y(0, ax); g.fillRect(X(p[0]) - bw / 2, Math.min(y, yz), bw, Math.abs(yz - y)); }); return; }
      g.strokeStyle = s.color; g.lineWidth = s.w || 1.6; g.beginPath(); var on = false;
      S.pts.forEach(function (p) { if (!num(p[1])) { on = false; return; } var x = X(p[0]), y = Y(p[1], ax); if (on) g.lineTo(x, y); else { g.moveTo(x, y); on = true; } });
      g.stroke();
    });
    var lx = L + 6; g.font = "10.5px IBM Plex Mono, monospace";
    opt.series.filter(function (s) { return s.name; }).forEach(function (s) { g.fillStyle = s.color; g.fillRect(lx, T + 4, 9, 9); g.fillStyle = "#cfcfcf"; var t = s.name + (s.right ? " (right)" : ""); g.fillText(t, lx + 13, T + 12); lx += 22 + g.measureText(t).width; });
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, t = t0 + (x - L) / (W - L - Rm) * (t1 - t0), lines = [];
      series.forEach(function (S) {
        var best = null; for (var i = 0; i < S.pts.length; i++) { if (S.pts[i][0] <= t) best = S.pts[i]; else break; }
        if (best && num(best[1]) && S.s.name) { if (!lines.length) { lines.push(monthWord(String(best[2]).slice(0, 7))); if (opt.tipExtra) { var ex = opt.tipExtra(String(best[2]).slice(0, 7)); if (ex) lines.push(ex); } } var f = S.s.right ? opt.fmtR : opt.fmt; lines.push("<span style='color:" + S.s.color + "'>\u25cf</span> " + esc(S.s.name) + " " + (f ? f(best[1]) : best[1].toFixed(1))); }
      });
      if (!lines.length) return;
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 260, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  var TRUTH = { risk: "rv_spx", growth: "rv_ip_yoy", inflation: "rv_cpi_yoy", liquidity: "rv_nfci", credit: "rv_hy", rates: "rv_y10", dollar: "rv_dxy" };

  /* ================================================================ 1.1.0 visuals (Khalid, 2026-12-21 16:37 UTC: "Final conclusion in
     final Decisions is amazing. Improve it even further. Keep whats in there dont change it. Just add things to it that would improve
     it and add visuals to process all the data easily. I love visuals"). Everything below only adds to the page. */
  var STANCE_COL = { "Offensive": "#22c55e", "Balanced, leaning in": "#84cc16", "Balanced": "#8c8c8c", "Cautious": "#f59e0b", "Defensive": "#ef4444" };
  var STANCES = ["Offensive", "Balanced, leaning in", "Balanced", "Cautious", "Defensive"];
  var GR = "ABCDEF".split("");
  var GSIZE = { A: 9, B: 8, C: 6.5, D: 5.5, E: 4.5, F: 4.5 };
  function clamp(x, a, b) { return Math.max(a, Math.min(b, x)); }
  function warmTopic(t) { return !(t && (t.group === "Markets" || t.id === "risk" || t.id === "credit" || t.id === "liquidity" || t.id === "growth")); }
  /* colour of a score for a topic, same meaning as the tiles: markets and risk-type calls green up / red down; inflation, rates and
     the dollar amber up / blue down */
  function scoreCol(t, v, band) {
    band = band == null ? 0.1 : band;
    if (!num(v) || Math.abs(v) <= band) return COL.flat;
    if (warmTopic(t)) return v > 0 ? COL.amber : COL.blue;
    return v > 0 ? COL.up : COL.dn;
  }
  function hexA(hex, a) { var h = hex.replace("#", ""), r = parseInt(h.slice(0, 2), 16), g = parseInt(h.slice(2, 4), 16), b = parseInt(h.slice(4, 6), 16); return "rgba(" + r + "," + g + "," + b + "," + a.toFixed(3) + ")"; }
  function scored(doc) { return topicOrder(doc.topics).filter(function (t) { return t.id !== "sectors"; }); }
  /* markets with the S&P 500 first, then the other markets from most favored to most reduced, then the macro calls (risk first) */
  function meterOrder(doc) {
    var ts = scored(doc), spx = ts.filter(function (t) { return t.id === "spy"; });
    var mk = ts.filter(function (t) { return t.group === "Markets" && t.id !== "spy"; }).sort(function (a, b) { return (num(b.score) ? b.score : -9) - (num(a.score) ? a.score : -9); });
    return spx.concat(mk, ts.filter(function (t) { return t.group !== "Markets"; }));
  }
  function pos100(v) { return 50 + clamp(v, -1, 1) * 50; }

  /* 1. every call on one scale: today's score as a bar from the middle, a year ago as a hollow mark, the neutral band shaded */
  function meterHtml(doc) {
    var band = (doc.rule || {}).band || 0.1, grp = null;
    var h = "<div class='dd-meter'><div class='dd-mrow dd-mhead'><div></div><div class='dd-mscale'><span>Reduce \u25c0</span><span>neutral</span><span>\u25b6 Favor</span></div><div></div></div>";
    meterOrder(doc).forEach(function (t) {
      if (t.group !== grp) { grp = t.group; h += "<div class='dd-mgrp'>" + esc(grp === "Markets" ? "Markets, S&P 500 first, then most favored to most reduced" : "Macro calls (up = risk on, faster growth, rising inflation, easier liquidity, easing credit, rising yields, stronger dollar)") + "</div>"; }
      var v = t.score, ya = t.year_ago, c = scoreCol(t, v, band);
      var bar = num(v) ? "<i class='dd-mbar' style='left:" + Math.min(50, pos100(v)) + "%;width:" + Math.abs(pos100(v) - 50) + "%;background:" + c + "'></i>" : "<span class='dd-mna'>no tested reading</span>";
      var ghost = num(ya) ? "<i class='dd-mya' style='left:" + pos100(ya) + "%' title='a year ago " + sp(ya) + "'></i>" : "";
      h += "<div class='dd-mrow" + (t.id === "spy" ? " bench" : "") + "' data-dd-go='" + esc(t.id) + "'><div class='dd-mname'>" + esc(t.short || t.name) + " " + gradeTag(t.grade) + "</div>" +
        "<div class='dd-mtrack'><i class='dd-mband' style='left:" + pos100(-band) + "%;width:" + (pos100(band) - pos100(-band)) + "%'></i><i class='dd-mmid'></i>" + ghost + bar + "</div>" +
        "<div class='dd-mval'><b style='color:" + c + "'>" + esc(t.label || "\u2014") + "</b> " + sp(v) + (num(t.p_up) ? " <span class='pm-dim'>odds up " + pct(t.p_up) + "</span>" : "") +
        (num(t.year_change) ? " <span class='pm-dim'>" + (t.year_change >= 0 ? "\u25b2" : "\u25bc") + sp(t.year_change) + " on a year</span>" : "") + "</div></div>";
    });
    return h + "<div class='pm-dim' style='margin-top:6px'>Bar: today's decision score (scale \u22121 to +1; inside the shaded band is neutral). Hollow mark: the score a year ago. Press a row for every engine behind it.</div></div>";
  }

  /* 2. reward vs risk map: what followed today's call since 2011 (up) against each market's 3-month swing (right) */
  function rewardMapSvg(doc) {
    var rows = rewardOrder((doc.conclusion || {}).reward_risk || []).filter(function (r) { return num(r.expected_3m) && num(r.vol_3m); });
    if (!rows.length) return "";
    var W = 640, H = 360, L = 52, R = 18, T = 18, B = 40;
    var xm = Math.max.apply(null, rows.map(function (r) { return r.vol_3m; })) * 1.12;
    var ylo = Math.min(0, Math.min.apply(null, rows.map(function (r) { return r.expected_3m; }))), yhi = Math.max(0.5, Math.max.apply(null, rows.map(function (r) { return r.expected_3m; })));
    var pad = (yhi - ylo) * 0.12; ylo -= pad; yhi += pad;
    function X(v) { return L + v / xm * (W - L - R); }
    function Y(v) { return T + (yhi - v) / (yhi - ylo) * (H - T - B); }
    var s = "<svg class='dd-svg' viewBox='0 0 " + W + " " + H + "' preserveAspectRatio='xMidYMid meet' role='img' aria-label='Reward against risk for each market'>";
    for (var k = 0; k <= 4; k++) { var yv = ylo + (yhi - ylo) * k / 4, xv = xm * k / 4; s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(yv) + "' y2='" + Y(yv) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (Y(yv) + 3) + "' text-anchor='end' class='dd-ax'>" + sp(yv, 1) + "%</text>" + "<text x='" + X(xv) + "' y='" + (H - B + 14) + "' text-anchor='middle' class='dd-ax'>" + xv.toFixed(0) + "%</text>"; }
    s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(0) + "' y2='" + Y(0) + "' stroke='#555' stroke-dasharray='3 3'/>";
    [0.25, 0.5].forEach(function (k2) { var x2 = Math.min(xm, (yhi) / k2); s += "<line x1='" + X(0) + "' y1='" + Y(0) + "' x2='" + X(x2) + "' y2='" + Y(x2 * k2) + "' stroke='#F0B42955' stroke-dasharray='2 4'/><text x='" + (X(x2) - 4) + "' y='" + (Y(x2 * k2) + 12) + "' text-anchor='end' class='dd-ax' fill='#F0B429'>reward/risk " + k2 + "</text>"; });
    s += "<text x='" + ((L + W - R) / 2) + "' y='" + (H - 6) + "' text-anchor='middle' class='dd-ax'>3-month swing (risk) \u2192</text><text x='12' y='" + ((T + H - B) / 2) + "' text-anchor='middle' class='dd-ax' transform='rotate(-90 12 " + ((T + H - B) / 2) + ")'>avg 3-month return after the call \u2192</text>";
    /* labels never sit on top of each other: each takes the nearest free line beside its dot, S&P 500 placed first */
    var placed = [], lab = {};
    rows.forEach(function (r) {
      var x = X(r.vol_3m) + (GSIZE[r.grade] || 5) + 4, y0 = Y(r.expected_3m) + 4, w = (String(r.short).length + 2) * 6.7, tries = [0, 12, -12, 24, -24, 36, -36, 48, -48, 60, -60];
      for (var i = 0; i < tries.length; i++) {
        var y = y0 + tries[i], hit = placed.some(function (b) { return x < b[0] + b[2] && x + w > b[0] && Math.abs(y - b[1]) < 12; });
        if (!hit && y > T + 8 && y < H - B) { placed.push([x, y, w]); lab[r.id] = [x, y]; return; }
      }
      placed.push([x, y0, w]); lab[r.id] = [x, y0];
    });
    rows.slice().reverse().forEach(function (r) {
      var c = r.call === "up" ? COL.up : (r.call === "down" ? COL.dn : COL.amber), x = X(r.vol_3m), y = Y(r.expected_3m), rr = GSIZE[r.grade] || 5, lp = lab[r.id] || [x + rr + 4, y + 4];
      s += "<g class='dd-dot' data-dd-go='" + esc(r.id) + "'><circle cx='" + x + "' cy='" + y + "' r='" + rr + "' fill='" + hexA(c, 0.55) + "' stroke='" + (r.id === "spy" ? COL.acc : c) + "' stroke-width='" + (r.id === "spy" ? 2.5 : 1.2) + "'><title>" + esc(r.short + ": " + r.label + " (grade " + r.grade + "), avg " + sp(r.expected_3m, 1) + "% after this call, swing " + f1(r.vol_3m) + "%, reward for the risk " + (num(r.reward_risk) ? r.reward_risk.toFixed(2) : "\u2014")) + "</title></circle>" +
        (Math.abs(lp[1] - (y + 4)) > 2 ? "<line x1='" + (x + rr) + "' y1='" + y + "' x2='" + (lp[0] - 2) + "' y2='" + (lp[1] - 4) + "' stroke='#444'/>" : "") + "<text x='" + lp[0] + "' y='" + lp[1] + "' class='dd-lbl'" + (r.id === "spy" ? " fill='#F0B429'" : "") + ">" + esc(r.short) + " " + esc(r.grade) + "</text></g>";
    });
    return s + "</svg><div class='pm-dim'>Higher and further left is better: more return for each unit of swing. Green favor, red reduce; the bigger the dot, the better the decision's grade. Gold ring: the S&amp;P 500.</div>";
  }

  /* 3. agreement: for each topic, how the weight of the tested engines splits up vs down, and how the other engines lean today */
  function agreeRows(doc) {
    return scored(doc).map(function (t) {
      var up = 0, dn = 0, cu = 0, cd = 0, cf = 0, ab = 0;
      (t.engines || []).forEach(function (e) {
        if ((e.w || 0) > 0 && num(e.pull)) { if (e.pull > 0) up += e.pull; else dn -= e.pull; }
        else if (e.kind === "context") { if (e.abstains) ab++; else if (e.lean === "up") cu++; else if (e.lean === "down") cd++; else cf++; }
      });
      return { t: t, up: up, dn: dn, cu: cu, cd: cd, cf: cf, ab: ab };
    });
  }
  function agreeHtml(doc) {
    var h = "<div class='dd-agree'><div class='dd-arow dd-ahead'><div>Topic</div><div>Tested engines' weight: \u25bc down | up \u25b2</div><div>Other engines today \u25b2 \u25cf \u25bc</div></div>";
    agreeRows(doc).forEach(function (a) {
      var tot = a.up + a.dn, pu = tot ? a.up / tot * 100 : 0, pd = tot ? a.dn / tot * 100 : 0, ct = a.cu + a.cd + a.cf, t = a.t;
      var cu = scoreCol(t, 1), cd = scoreCol(t, -1);
      h += "<div class='dd-arow" + (t.id === "spy" ? " bench" : "") + "' data-dd-go='" + esc(t.id) + "'><div class='dd-mname'>" + esc(t.short || t.name) + " " + gradeTag(t.grade) + "</div>" +
        "<div class='dd-split'>" + (tot ? "<i style='width:" + pd + "%;background:" + cd + "'></i><i style='width:" + pu + "%;background:" + cu + "'></i><span>" + (pd >= pu ? Math.round(pd) + "% down" : Math.round(pu) + "% up") + "</span>" : "<span class='pm-dim'>no weighted engine</span>") + "</div>" +
        "<div class='dd-split dd-ctx'>" + (ct ? "<i style='width:" + (a.cu / ct * 100) + "%;background:" + cu + "'></i><i style='width:" + (a.cf / ct * 100) + "%;background:#444'></i><i style='width:" + (a.cd / ct * 100) + "%;background:" + cd + "'></i><span>" + a.cu + " \u00b7 " + a.cf + " \u00b7 " + a.cd + (a.ab ? " (+" + a.ab + " abstain)" : "") + "</span>" : "<span class='pm-dim'>none</span>") + "</div></div>";
    });
    return h + "<div class='pm-dim' style='margin-top:6px'>Left bar: the decision's tested engines, each counted by how hard it pulls (its weight times today's reading). Right bar: the engines with no tested history, by how they lean today (up, flat, down); they are shown, never counted.</div></div>";
  }

  /* 4. grade mix: all readings in one ring, then each topic's engines by grade */
  function gradeDonutSvg(counts) {
    var g = (counts || {}).by_grade || {}, tot = GR.reduce(function (a, k) { return a + (g[k] || 0); }, 0);
    if (!tot) return "";
    var cx = 90, cy = 90, r = 70, w = 22, a0 = -Math.PI / 2, s = "<svg class='dd-donut' viewBox='0 0 180 180' role='img' aria-label='Engine readings by grade'>";
    GR.forEach(function (k) {
      var n = g[k] || 0; if (!n) return;
      var a1 = a0 + n / tot * Math.PI * 2, large = a1 - a0 > Math.PI ? 1 : 0;
      var x0 = cx + r * Math.cos(a0), y0 = cy + r * Math.sin(a0), x1 = cx + r * Math.cos(a1), y1 = cy + r * Math.sin(a1);
      s += "<path d='M" + x0.toFixed(2) + " " + y0.toFixed(2) + " A" + r + " " + r + " 0 " + large + " 1 " + x1.toFixed(2) + " " + y1.toFixed(2) + "' stroke='" + GCOL[k] + "' stroke-width='" + w + "' fill='none'><title>" + k + " " + esc(GNAME[k]) + ": " + n + "</title></path>";
      a0 = a1;
    });
    return s + "<text x='90' y='86' text-anchor='middle' class='dd-dbig'>" + tot + "</text><text x='90' y='104' text-anchor='middle' class='dd-ax'>readings graded</text><text x='90' y='118' text-anchor='middle' class='dd-ax'>" + ((counts || {}).weighted || 0) + " carry weight</text></svg>";
  }
  function gradeMixHtml(doc) {
    var ts = topicOrder(doc.topics), mx = Math.max.apply(null, ts.map(function (t) { return (t.counts || {}).engines || 0; }).concat([1]));
    var h = "<div class='dd-gmix'><div class='dd-gring'>" + gradeDonutSvg(doc.counts) + "<div class='pm-chips'>" + GR.map(function (k) { return "<span class='pm-chip'>" + gradeTag(k) + " " + esc(GNAME[k]) + " " + (((doc.counts || {}).by_grade || {})[k] || 0) + "</span>"; }).join("") + "</div></div><div class='dd-gbars'>";
    ts.forEach(function (t) {
      var c = t.counts || {}, g = c.by_grade || {}, n = c.engines || 0;
      h += "<div class='dd-grow" + (t.id === "spy" ? " bench" : "") + "' data-dd-go='" + esc(t.id) + "'><div class='dd-mname'>" + esc(t.short || t.name) + "</div><div class='dd-gtrack'><div style='width:" + (n / mx * 100) + "%'>" +
        GR.map(function (k) { return g[k] ? "<i style='flex:" + g[k] + ";background:" + GCOL[k] + "' title='" + k + " " + esc(GNAME[k]) + ": " + g[k] + "'></i>" : ""; }).join("") + "</div></div><div class='dd-gn'>" + n + " <span class='pm-dim'>(" + (c.weighted || 0) + " weighted)</span></div></div>";
    });
    return h + "</div></div>";
  }

  /* 5. what pushes the selected decision: each weighted engine's pull, then the other engines' leans */
  function pullHtml(t) {
    if (!t) return "";
    var ws = (t.engines || []).filter(function (e) { return (e.w || 0) > 0 && num(e.pull); }).sort(function (a, b) { return Math.abs(b.pull) - Math.abs(a.pull); });
    var cx = (t.engines || []).filter(function (e) { return !((e.w || 0) > 0); });
    var mx = Math.max.apply(null, ws.map(function (e) { return Math.abs(e.pull); }).concat([0.0001]));
    var h = "<div class='dd-pull'><div class='pm-sub'>What pushes the " + esc(t.short || t.name) + " decision: each weighted engine's pull (weight \u00d7 today's reading), strongest first</div>";
    if (!ws.length) h += "<div class='pm-dim'>No engine carries weight on this topic, so it has no tested decision.</div>";
    ws.forEach(function (e) {
      var c = scoreCol(t, e.pull, 0), wv = Math.abs(e.pull) / mx * 50;
      h += "<div class='dd-prow'><div class='dd-pname'>" + gradeTag(e.grade) + " " + esc(e.name) + "</div><div class='dd-ptrack'><i class='dd-mmid'></i><i class='dd-mbar' style='left:" + (e.pull < 0 ? 50 - wv : 50) + "%;width:" + wv + "%;background:" + c + "'></i></div><div class='dd-pval' style='color:" + c + "'>" + sp(e.pull) + "</div></div>";
    });
    var leans = { up: [], flat: [], down: [], abstain: [] };
    cx.forEach(function (e) { leans[e.abstains ? "abstain" : (e.lean === "up" ? "up" : (e.lean === "down" ? "down" : "flat"))].push(e); });
    if (cx.length) {
      h += "<div class='pm-sub'>The other " + cx.length + " engines today (shown, not counted)</div><div class='dd-leans'>";
      [["up", "\u25b2 leans up", scoreCol(t, 1)], ["flat", "\u25cf flat or no lean", "#8c8c8c"], ["down", "\u25bc leans down", scoreCol(t, -1)], ["abstain", "abstains by design", "#666"]].forEach(function (L) {
        var arr = leans[L[0]]; if (!arr.length) return;
        h += "<div class='dd-lcol'><div class='dd-lhead' style='color:" + L[2] + "'>" + L[1] + " (" + arr.length + ")</div>" + arr.map(function (e) { return "<div class='dd-litem'>" + gradeTag(e.grade) + " " + esc(e.name) + "</div>"; }).join("") + "</div>";
      });
      h += "</div>";
    }
    return h + "</div>";
  }

  /* 6. engine map: each engine source against every topic it speaks to, coloured by which way it leans there */
  /* an engine's row: context desks by name without the topic, FRED readings by the series they read (FRED is a data source, not one
     engine), everything else by its engine */
  function srcKey(e) {
    if (e.kind === "context") return String(e.name || "").replace(/\s*\([^)]*\)\s*$/, "");
    if (/^FRED/.test(e.source || "")) return String(e.name || "").replace(/\s*\([^)]*\)\s*$/, "") + " (FRED)";
    return e.source || e.name || "";
  }
  function engineMap(doc) {
    var ts = scored(doc), M = {};
    ts.forEach(function (t) {
      (t.engines || []).forEach(function (e) {
        var k = srcKey(e); if (!k) return;
        var m = M[k] || (M[k] = { name: k, w: 0, cells: {}, n: 0 });
        var c = m.cells[t.id] || (m.cells[t.id] = { pull: 0, w: 0, up: 0, dn: 0, fl: 0, ab: 0, best: "F", n: 0 });
        c.n++; c.w += e.w || 0; m.w += e.w || 0;
        if ((e.w || 0) > 0 && num(e.pull)) c.pull += e.pull;
        if (e.abstains) c.ab++; else if (e.lean === "up") c.up++; else if (e.lean === "down") c.dn++; else c.fl++;
        if (GR.indexOf(e.grade) >= 0 && GR.indexOf(e.grade) < GR.indexOf(c.best)) c.best = e.grade;
      });
    });
    var rows = Object.keys(M).map(function (k) {
      var m = M[k], agree = 0, against = 0;
      ts.forEach(function (t) {
        var c = m.cells[t.id]; if (!c) return; m.n++;
        var lean = c.w > 0 ? (c.pull > 0 ? "up" : (c.pull < 0 ? "down" : "flat")) : (c.ab ? "abstain" : (c.up > c.dn ? "up" : (c.dn > c.up ? "down" : "flat")));
        c.lean = lean;
        if ((t.call === "up" || t.call === "down") && (lean === "up" || lean === "down")) { if (lean === t.call) agree++; else against++; }
      });
      m.agree = agree; m.against = against;
      return m;
    });
    rows.sort(function (a, b) { return (b.w > 0) - (a.w > 0) || b.w - a.w || b.n - a.n || (a.name < b.name ? -1 : 1); });
    return { topics: ts, rows: rows };
  }
  function engineMapHtml(doc, all) {
    var E = engineMap(doc), rows = all ? E.rows : E.rows.slice(0, 30);
    var h = "<div class='pm-scroll'><table class='pm-tbl dd-emap'><thead><tr><th>Engine</th><th class='num'>Agrees / against today's calls</th>" +
      E.topics.map(function (t) { return "<th class='dd-ecol' title='" + esc(t.name) + "'>" + esc(t.short || t.name) + "<br><span class='" + callCls(t) + "'>" + esc(t.call === "up" ? "\u25b2" : (t.call === "down" ? "\u25bc" : "\u25cf")) + "</span></th>"; }).join("") + "</tr></thead><tbody>";
    rows.forEach(function (m) {
      h += "<tr class='" + (m.w > 0 ? "pick" : "") + "'><td class='nm'>" + esc(m.name) + (m.w > 0 ? " <span class='pm-dim'>weight " + m.w.toFixed(1) + "</span>" : "") + "</td><td class='num'><span class='pos'>" + m.agree + "</span> / <span class='neg'>" + m.against + "</span></td>";
      E.topics.forEach(function (t) {
        var c = m.cells[t.id];
        if (!c) { h += "<td class='dd-ecell'></td>"; return; }
        var col = c.lean === "up" ? scoreCol(t, 1) : (c.lean === "down" ? scoreCol(t, -1) : "#555"), a = c.w > 0 ? 0.85 : 0.35;
        var mark = c.lean === "up" ? "\u25b2" : (c.lean === "down" ? "\u25bc" : (c.lean === "abstain" ? "\u2013" : "\u25cf"));
        h += "<td class='dd-ecell' data-dd-go='" + esc(t.id) + "' style='background:" + (c.lean === "up" || c.lean === "down" ? hexA(col, a * 0.55) : "transparent") + ";color:" + (c.lean === "up" || c.lean === "down" ? "#fff" : col) + "' title='" + esc(m.name + " on " + t.name + ": " + (c.lean || "") + (c.w > 0 ? ", weight " + c.w.toFixed(2) + ", pull " + sp(c.pull) : ", not weighted") + ", best grade " + c.best + (c.n > 1 ? ", " + c.n + " readings" : "")) + "'>" + mark + "<sub>" + c.best + "</sub></td>";
      });
      h += "</tr>";
    });
    h += "</tbody></table></div>";
    if (!all && E.rows.length > rows.length) h += "<button class='pm-btn' data-dd-emall='1'>Show all " + E.rows.length + " engines</button>";
    return h;
  }

  /* 7. the overall call month by month since 1996, rebuilt from the S&P 500 and risk decisions the same way as today's stance */
  function stanceOf(risk, spy, band) {
    function c(v) { return !num(v) ? null : (v > band ? "up" : (v < -band ? "down" : "mixed")); }
    var rc = c(risk), sc = c(spy);
    if (rc == null && sc == null) return null;
    if (rc === "up" && sc === "up") return "Offensive";
    if (rc === "down" && sc === "down") return "Defensive";
    if (rc === "down" || sc === "down") return "Cautious";
    if (rc === "up" || sc === "up") return "Balanced, leaning in";
    return "Balanced";
  }
  function stanceSeries(hist, doc) {
    var ms = (hist || {}).months || [], T = (hist || {}).topics || {}, band = (hist || {}).band || 0.1;
    var mkIds = ((doc || {}).topics || []).filter(function (t) { return t.group === "Markets"; }).map(function (t) { return t.id; });
    if (!mkIds.length) mkIds = ["spy", "qqq", "efa", "eem", "bonds", "gold", "oil", "copper", "btc"];
    return ms.map(function (m, i) {
      var r = (T.risk || [])[i], s = (T.spy || [])[i], fav = 0, red = 0;
      mkIds.forEach(function (id) { var v = (T[id] || [])[i]; if (num(v)) { if (v > band) fav++; else if (v < -band) red++; } });
      var both = [r, s].filter(num);
      return { m: m, stance: stanceOf(r, s, band), score: both.length ? both.reduce(function (a, b) { return a + b; }, 0) / both.length : null, fav: fav, red: red };
    });
  }
  /* what the S&P 500 did in the 3 months after each stance, before 2011 (the years the weights were set on) and since */
  function stanceRecord(hist, doc, testFrom) {
    var ss = stanceSeries(hist, doc), px = ((hist || {}).truth || {}).spy || [], out = {};
    testFrom = testFrom || "2011-01";
    STANCES.forEach(function (k) { out[k] = { train: [], test: [] }; });
    ss.forEach(function (s, i) {
      if (!s.stance || !num(px[i]) || !num(px[i + 3]) || px[i] <= 0) return;
      out[s.stance][s.m >= testFrom ? "test" : "train"].push((px[i + 3] / px[i] - 1) * 100);
    });
    function st(a) { if (!a.length) return null; var sum = a.reduce(function (x, y) { return x + y; }, 0); return { n: a.length, avg: sum / a.length, up: a.filter(function (x) { return x > 0; }).length / a.length * 100, worst: Math.min.apply(null, a) }; }
    return STANCES.map(function (k) { return { stance: k, train: st(out[k].train), test: st(out[k].test) }; });
  }
  function stanceNow(hist, doc) {
    var ss = stanceSeries(hist, doc).filter(function (s) { return s.stance; });
    if (!ss.length) return null;
    var last = ss[ss.length - 1], i = ss.length - 1;
    while (i > 0 && ss[i - 1].stance === last.stance) i--;
    var counts = {}; STANCES.forEach(function (k) { counts[k] = 0; });
    ss.forEach(function (s) { counts[s.stance]++; });
    return { stance: last.stance, since: ss[i].m, months: ss.length - i, counts: counts, total: ss.length };
  }
  function stanceSummaryHtml(hist, doc) {
    var n = stanceNow(hist, doc); if (!n) return "";
    var h = "<div class='dd-stsum'><div class='dd-stnow' style='border-color:" + STANCE_COL[n.stance] + "'><div class='lbl'>Overall call now</div><div class='big' style='color:" + STANCE_COL[n.stance] + "'>" + esc(n.stance) + "</div><div class='say'>since " + monthWord(n.since) + " (" + n.months + " month" + (n.months === 1 ? "" : "s") + " in a row, month-end scores)</div></div><div class='dd-stmix'><div class='lbl'>Share of months in each call since 1996</div><div class='dd-stbar'>";
    STANCES.forEach(function (k) { var c = n.counts[k]; if (c) h += "<i style='flex:" + c + ";background:" + STANCE_COL[k] + "' title='" + esc(k) + ": " + c + " months'></i>"; });
    h += "</div><div class='pm-chips'>" + STANCES.map(function (k) { return "<span class='pm-chip'><span style='color:" + STANCE_COL[k] + "'>\u25a0</span> " + esc(k) + " " + Math.round(n.counts[k] / n.total * 100) + "%</span>"; }).join("") + "</div></div></div>";
    return h;
  }
  function stanceRecordHtml(hist, doc) {
    var rec = stanceRecord(hist, doc), mx = 0;
    rec.forEach(function (r) { ["train", "test"].forEach(function (p) { if (r[p]) mx = Math.max(mx, Math.abs(r[p].avg)); }); });
    mx = mx || 1;
    var h = "<div class='pm-scroll'><table class='pm-tbl dd-strec'><thead><tr><th>Overall call</th><th>S&amp;P 500 next 3 months, 1996-2010</th><th class='num'>Up</th><th class='num'>Worst</th><th class='num'>Months</th><th>S&amp;P 500 next 3 months, 2011 on</th><th class='num'>Up</th><th class='num'>Worst</th><th class='num'>Months</th></tr></thead><tbody>";
    rec.forEach(function (r) {
      function cell(x) {
        if (!x) return "<td class='pm-dim'>never</td><td></td><td></td><td></td>";
        var w = Math.abs(x.avg) / mx * 50, c = x.avg >= 0 ? COL.up : COL.dn;
        return "<td><div class='dd-ptrack dd-sttrack'><i class='dd-mmid'></i><i class='dd-mbar' style='left:" + (x.avg < 0 ? 50 - w : 50) + "%;width:" + w + "%;background:" + c + "'></i><span>" + sp(x.avg, 1) + "%</span></div></td><td class='num'>" + Math.round(x.up) + "%</td><td class='num neg'>" + f1(x.worst) + "%</td><td class='num'>" + x.n + "</td>";
      }
      h += "<tr><td class='nm'><span style='color:" + STANCE_COL[r.stance] + "'>\u25a0</span> " + esc(r.stance) + "</td>" + cell(r.train) + cell(r.test) + "</tr>";
    });
    return h + "</tbody></table></div>";
  }

  /* 8. every decision since 1996 at once: one row per topic, one column per month */
  function heatRows(doc, hist, view) {
    var ms = (hist || {}).months || [], T = (hist || {}).topics || {};
    return scored(doc).filter(function (t) { return (T[t.id] || []).some(num); }).map(function (t) {
      var v = T[t.id] || [];
      return { t: t, vals: view === "yoy" ? ms.map(function (m, i) { return i >= 12 && num(v[i]) && num(v[i - 12]) ? v[i] - v[i - 12] : null; }) : ms.map(function (m, i) { return num(v[i]) ? v[i] : null; }) };
    });
  }
  function drawHeat(host, doc, hist, view) {
    if (!host || !hist) return;
    host.innerHTML = "";
    var rows = heatRows(doc, hist, view), ms = hist.months || [], band = hist.band || 0.1;
    if (!rows.length || !ms.length) { host.innerHTML = "<div class='pm-empty'>no data</div>"; return; }
    var W = host.clientWidth || 800, narrow = W < 560, L = narrow ? 82 : 132, Rm = 8, T = 6, B = 22, rh = narrow ? 15 : 18, H = T + rows.length * rh + B;
    var dpr = (typeof window !== "undefined" && window.devicePixelRatio) || 1;
    var cv = document.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.width = W + "px"; cv.style.height = H + "px"; cv.style.display = "block";
    var tip = document.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none";
    host.style.position = "relative"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr); g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
    var cw = (W - L - Rm) / ms.length, scale = view === "yoy" ? 0.8 : 0.7;
    rows.forEach(function (R, j) {
      var y = T + j * rh;
      g.fillStyle = R.t.id === "spy" ? "#F0B429" : "#cfcfcf"; g.font = (narrow ? "10px" : "11px") + " IBM Plex Mono, monospace";
      g.fillText(String(R.t.short || R.t.name).slice(0, narrow ? 11 : 18), 4, y + rh - 5);
      R.vals.forEach(function (v, i) {
        if (!num(v)) return;
        var b = view === "yoy" ? 0 : band, c = scoreCol(R.t, v, b), a = Math.abs(v) <= b ? 0.18 : 0.25 + 0.75 * clamp(Math.abs(v) / scale, 0, 1);
        g.fillStyle = c === COL.flat ? "rgba(140,140,140,0.18)" : hexA(c, a);
        g.fillRect(L + i * cw, y + 1, Math.max(1, cw + 0.4), rh - 2);
      });
    });
    g.fillStyle = "#8c8c8c"; g.font = "10px IBM Plex Mono, monospace"; g.strokeStyle = "#1c1c1c";
    var y0 = +ms[0].slice(0, 4), y1 = +ms[ms.length - 1].slice(0, 4), step = Math.max(1, Math.ceil((y1 - y0) / Math.max(4, Math.floor((W - L) / 70))));
    for (var yr = y0 + 1; yr <= y1; yr += step) { var i0 = ms.indexOf(yr + "-01"); if (i0 < 0) continue; var x = L + i0 * cw; g.fillText(String(yr), x - 12, H - 6); }
    var si = ms.indexOf("2011-01");
    if (si > 0) { var sx = L + si * cw; g.strokeStyle = "#F0B429"; g.setLineDash([2, 3]); g.beginPath(); g.moveTo(sx, T); g.lineTo(sx, H - B); g.stroke(); g.setLineDash([]); }
    cv.addEventListener("mousemove", function (e) {
      var rc = cv.getBoundingClientRect(), x = e.clientX - rc.left, y = e.clientY - rc.top, i = Math.floor((x - L) / cw), j = Math.floor((y - T) / rh);
      if (i < 0 || i >= ms.length || j < 0 || j >= rows.length) { tip.style.display = "none"; return; }
      var R = rows[j], v = R.vals[i];
      tip.innerHTML = esc(R.t.short || R.t.name) + " \u00b7 " + monthWord(ms[i]) + "<br>" + (view === "yoy" ? "change on a year " : "score ") + (num(v) ? sp(v) : "\u2014");
      tip.style.display = "block"; tip.style.left = Math.min(W - 200, Math.max(0, x + 12)) + "px"; tip.style.top = Math.max(0, y - 40) + "px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }

  /* 9. rule vs holding since 2011 for every market: return a year and the worst fall, side by side */
  function timingRows(doc) {
    var mk = topicOrder(doc.topics).filter(function (t) { return t.group === "Markets"; });
    return mk.map(function (t) { var tm = (((t.record || {}).timing || {}).test) || {}; return { t: t, rule: tm.rule || {}, hold: tm.hold || {} }; }).filter(function (r) { return num(r.rule.cagr) && num(r.hold.cagr); });
  }
  function timingHtml(doc) {
    var rows = timingRows(doc); if (!rows.length) return "";
    var cg = rows.reduce(function (a, r) { return [Math.min(a[0], r.rule.cagr, r.hold.cagr), Math.max(a[1], r.rule.cagr, r.hold.cagr)]; }, [0, 1]);
    var wf = rows.reduce(function (a, r) { return Math.min(a, num(r.rule.worst) ? r.rule.worst : 0, num(r.hold.worst) ? r.hold.worst : 0); }, -1);
    function px(v, lo, hi) { return (v - lo) / (hi - lo || 1) * 100; }
    function dumb(a, b, lo, hi, fmt) {
      var pa = px(a, lo, hi), pb = px(b, lo, hi);
      return "<div class='dd-dtrack'><i class='dd-dline' style='left:" + Math.min(pa, pb) + "%;width:" + Math.abs(pa - pb) + "%'></i><i class='dd-ddot hold' style='left:" + pb + "%' title='hold " + fmt(b) + "'></i><i class='dd-ddot rule' style='left:" + pa + "%' title='decision rule " + fmt(a) + "'></i></div><div class='dd-dval'><b class='dd-rule'>" + fmt(a) + "</b> vs " + fmt(b) + "</div>";
    }
    var h = "<div class='dd-dumb'><div class='dd-drow dd-dhead'><div>Market</div><div>Return a year since 2011 (<span class='dd-rule'>\u25cf rule</span> vs <span class='pm-dim'>\u25cf hold</span>)</div><div>Worst fall since 2011 (further right = smaller fall)</div></div>";
    rows.forEach(function (r) {
      function pf(v) { return sp(v, 1) + "%"; }
      h += "<div class='dd-drow" + (r.t.id === "spy" ? " bench" : "") + "' data-dd-go='" + esc(r.t.id) + "'><div class='dd-mname'>" + esc(r.t.short || r.t.name) + " " + gradeTag(r.t.grade) + "</div>" +
        "<div class='dd-dcell'>" + dumb(r.rule.cagr, r.hold.cagr, Math.min(0, cg[0]), cg[1], pf) + "</div><div class='dd-dcell'>" + dumb(num(r.rule.worst) ? r.rule.worst : 0, num(r.hold.worst) ? r.hold.worst : 0, wf, 0, pf) + "</div></div>";
    });
    return h + "<div class='pm-dim' style='margin-top:6px'>Rule: hold the market when favored, half when neutral, 3-month bills when reduced, rebalanced monthly. This is where most of the decisions earn their keep: much smaller falls, often for less return.</div></div>";
  }

  /* 10. US sectors as bars: combined score, leaders first, with the change on a year */
  function sectorBarsHtml(doc) {
    var t = (doc.topics || []).filter(function (x) { return x.id === "sectors"; })[0];
    if (!t || !(t.board || []).length) return "";
    var h = "<div class='dd-secbars'>";
    t.board.forEach(function (r) {
      var c = r.call === "up" ? COL.up : (r.call === "down" ? COL.dn : COL.amber), w = clamp(num(r.score) ? r.score : 0, 0, 100);
      h += "<div class='dd-srow'><div class='dd-mname'>" + esc(r.rank) + ". " + esc(r.name) + "</div><div class='dd-strack'><i style='width:" + w + "%;background:" + hexA(c, 0.75) + "'></i><i class='dd-s50'></i></div><div class='dd-mval'><b style='color:" + c + "'>" + f1(r.score) + "</b> <span class='pm-dim'>" + (num(r.year_change) ? (r.year_change >= 0 ? "\u25b2" : "\u25bc") + sp(r.year_change, 1) + " on a year" : "") + "</span></div></div>";
    });
    return h + "<div class='pm-dim' style='margin-top:6px'>Combined score 0 to 100 (line at 50). Green: among the top 3 the decision favors.</div></div>";
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, hist: null, topic: "spy", htopic: "spy", hview: "score", heat: "score", sv: "score", emAll: false };
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
    function byId(id) { return ((st.doc || {}).topics || []).filter(function (t) { return t.id === id; })[0]; }
    function bars(attr, cur) { return topicOrder((st.doc || {}).topics).map(function (t) { return "<button " + attr + "='" + esc(t.id) + "' class='" + (t.id === cur ? "on" : "") + "'>" + esc(t.short || t.name) + "</button>"; }).join(""); }
    function drawEngines() { $("dd-engines").innerHTML = enginesHtml(byId(st.topic)); $("dd-topicbar").innerHTML = bars("data-dd-t", st.topic); if ($("dd-pull")) $("dd-pull").innerHTML = pullHtml(byId(st.topic)); }
    function drawStance() {
      if (!st.hist || !$("dd-stchart")) return;
      Array.prototype.forEach.call(d.querySelectorAll("[data-dd-sv]"), function (b) { b.classList.toggle("on", b.getAttribute("data-dd-sv") === st.sv); });
      var ss = stanceSeries(st.hist, st.doc), ms = st.hist.months || [], rib = ss.map(function (s) { return [s.m, s.stance ? STANCE_COL[s.stance] : null]; }), SM = {};
      ss.forEach(function (s) { SM[s.m] = s; });
      var tip = function (m) { var s = SM[m]; return s && s.stance ? "<span style='color:" + STANCE_COL[s.stance] + "'>\u25a0</span> overall call: " + esc(s.stance) + " \u00b7 favored " + s.fav + ", reduced " + s.red : ""; };
      var base = { zero: true, split: "2011-01", ribbon: rib, tipExtra: tip, h: 300 };
      if (st.sv === "yoy") { base.fmt = function (v) { return sp(v, 2); }; base.series = [{ name: "overall score change on a year", color: COL.up, colorDn: COL.dn, bars: true, pts: yoyDiff(ms, ss.map(function (s) { return s.score; })).filter(function (p) { return p[0] >= "1997-01"; }) }]; }
      else if (st.sv === "breadth") { base.fmt = function (v) { return Math.round(v); }; base.series = [{ name: "markets favored", color: COL.up, bars: true, pts: ss.map(function (s) { return [s.m, s.fav]; }) }, { name: "markets reduced", color: COL.dn, colorDn: COL.dn, bars: true, pts: ss.map(function (s) { return [s.m, -s.red]; }) }, { name: "S&P 500", color: COL.amber, right: true, w: 1.3, pts: pairs(ms, (st.hist.truth || {}).spy || [], "1996-01") }]; base.fmtR = function (v) { return v.toFixed(0); }; }
      else { base.fmt = function (v) { return sp(v, 2); }; base.fmtR = function (v) { return v.toFixed(0); }; base.series = [{ name: "overall score (S&P 500 and risk decisions)", color: COL.up, colorDn: COL.dn, bars: true, pts: ss.map(function (s) { return [s.m, s.score]; }) }, { name: "S&P 500", color: COL.amber, right: true, w: 1.4, pts: pairs(ms, (st.hist.truth || {}).spy || [], "1996-01") }]; }
      chart($("dd-stchart"), base);
    }
    function drawHeatNow() { if (!st.hist || !$("dd-heat")) return; Array.prototype.forEach.call(d.querySelectorAll("[data-dd-hm]"), function (b) { b.classList.toggle("on", b.getAttribute("data-dd-hm") === st.heat); }); drawHeat($("dd-heat"), st.doc, st.hist, st.heat); }
    function drawMap() { if ($("dd-emap")) $("dd-emap").innerHTML = engineMapHtml(st.doc, st.emAll); }
    function drawHist() {
      if (!st.hist) return;
      $("dd-htopicbar").innerHTML = bars("data-dd-ht", st.htopic);
      Array.prototype.forEach.call(d.querySelectorAll("[data-dd-hv]"), function (b) { b.classList.toggle("on", b.getAttribute("data-dd-hv") === st.hview); });
      var ms = st.hist.months || [], id = st.htopic, t = byId(id) || {};
      if (id === "sectors") {
        chart($("dd-hist"), { zero: true, split: "2011-01", fmt: function (v) { return sp(v, 1) + "%"; }, series: [{ name: "top 3 sectors minus all sectors, next month", color: COL.up, bars: true, pts: pairs(ms, st.hist.sector_lead || [], "2001-01") }] });
        return;
      }
      var sc = (st.hist.topics || {})[id] || [], truthKey = t.group === "Markets" ? id : TRUTH[id], truth = (st.hist.truth || {})[truthKey] || [];
      var tname = t.group === "Markets" ? (t.short || t.name) + " (month end)" : ((st.hist.truth_names || {})[truthKey] || "what happened");
      if (st.hview === "yoy") {
        chart($("dd-hist"), { zero: true, split: "2011-01", fmt: function (v) { return sp(v, 2); }, series: [{ name: "decision score change on a year", color: COL.acc, bars: true, pts: yoyDiff(ms, sc).filter(function (p) { return p[0] >= "1997-01"; }) }] });
      } else {
        chart($("dd-hist"), { zero: true, split: (t.record && t.record.test_from) || "2011-01", fmt: function (v) { return sp(v, 2); }, fmtR: function (v) { return Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(2); }, series: [
          { name: "decision score (above +" + (st.hist.band || 0.1) + " favor, below \u2212" + (st.hist.band || 0.1) + " reduce)", color: COL.cyan, bars: true, colorDn: COL.dn, pts: pairs(ms, sc, "1996-01") },
          { name: tname, color: COL.amber, right: true, w: 1.4, pts: pairs(ms, truth, "1996-01") }] });
      }
    }
    function go(id) { st.topic = st.htopic = id; drawEngines(); drawHist(); var s = $("s-engines"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
    get("/data/decision-desk.json").then(function (doc) {
      st.doc = doc;
      $("dd-status").innerHTML = statusHtml(doc);
      $("dd-head").innerHTML = conclusionHtml(doc);
      $("dd-reward").innerHTML = rewardHtml(doc);
      $("dd-tiles").innerHTML = tilesHtml(doc);
      $("dd-record").innerHTML = recordHtml(doc);
      $("dd-sectors").innerHTML = sectorsHtml(doc);
      [["dd-meter", meterHtml], ["dd-rmap", rewardMapSvg], ["dd-agree", agreeHtml], ["dd-gmix", gradeMixHtml], ["dd-recviz", timingHtml], ["dd-secviz", sectorBarsHtml]].forEach(function (x) {
        try { if ($(x[0])) $(x[0]).innerHTML = x[1](doc); } catch (e) { if ($(x[0])) $(x[0]).innerHTML = "<div class='pm-empty'>could not draw (" + esc(e && e.message) + ")</div>"; }
      });
      drawMap();
      d.body.setAttribute("data-dd-viz", "1");
      var q = String(win.location && win.location.hash || "").match(/topic=([a-z]+)/);
      if (q && byId(q[1])) st.topic = st.htopic = q[1];
      drawEngines();
      d.body.setAttribute("data-dd-ready", "1");
      get("/data/decision-desk/history.json").then(function (h) { st.hist = h; drawHist(); d.body.setAttribute("data-dd-hist", "1");
          try { if ($("dd-stsum")) $("dd-stsum").innerHTML = stanceSummaryHtml(h, st.doc); if ($("dd-strec")) $("dd-strec").innerHTML = stanceRecordHtml(h, st.doc); drawStance(); drawHeatNow(); d.body.setAttribute("data-dd-viz2", "1"); }
          catch (e) { if ($("dd-stchart")) $("dd-stchart").innerHTML = "<div class='pm-empty'>could not draw (" + esc(e && e.message) + ")</div>"; } })
        .catch(function (e) { $("dd-hist").innerHTML = "<div class='pm-empty'>could not load the history (" + esc(e && e.message) + ")</div>"; });
    }).catch(function (e) { $("dd-status").innerHTML = "Could not load the decisions (" + esc(e && e.message) + ")."; });
    d.addEventListener("click", function (e) {
      var t = e.target && e.target.closest ? e.target.closest("[data-dd-t],[data-dd-ht],[data-dd-hv],[data-dd-topic],[data-dd-go]") : null;
      if (!t) return;
      if (t.hasAttribute("data-dd-t")) { st.topic = t.getAttribute("data-dd-t"); drawEngines(); }
      else if (t.hasAttribute("data-dd-ht")) { st.htopic = t.getAttribute("data-dd-ht"); drawHist(); }
      else if (t.hasAttribute("data-dd-hv")) { st.hview = t.getAttribute("data-dd-hv"); drawHist(); }
      else go(t.getAttribute("data-dd-topic") || t.getAttribute("data-dd-go"));
    });
    d.addEventListener("click", function (e) {
      var t = e.target && e.target.closest ? e.target.closest("[data-dd-sv],[data-dd-hm],[data-dd-emall]") : null;
      if (!t) return;
      if (t.hasAttribute("data-dd-sv")) { st.sv = t.getAttribute("data-dd-sv"); drawStance(); }
      else if (t.hasAttribute("data-dd-hm")) { st.heat = t.getAttribute("data-dd-hm"); drawHeatNow(); }
      else { st.emAll = true; drawMap(); }
    });
    var rt = null;
    win.addEventListener("resize", function () { clearTimeout(rt); rt = setTimeout(drawHist, 250); });
    var rt2 = null;
    win.addEventListener("resize", function () { clearTimeout(rt2); rt2 = setTimeout(function () { drawStance(); drawHeatNow(); }, 260); });
  }

  var API = { VERSION: VERSION, mount: mount, topicOrder: topicOrder, rewardOrder: rewardOrder, yoyDiff: yoyDiff, pairs: pairs, gradeTag: gradeTag,
    statusHtml: statusHtml, conclusionHtml: conclusionHtml, rewardHtml: rewardHtml, tilesHtml: tilesHtml, enginesHtml: enginesHtml, recordHtml: recordHtml, sectorsHtml: sectorsHtml,
    meterOrder: meterOrder, meterHtml: meterHtml, rewardMapSvg: rewardMapSvg, agreeRows: agreeRows, agreeHtml: agreeHtml, gradeDonutSvg: gradeDonutSvg, gradeMixHtml: gradeMixHtml,
    pullHtml: pullHtml, engineMap: engineMap, engineMapHtml: engineMapHtml, stanceOf: stanceOf, stanceSeries: stanceSeries, stanceRecord: stanceRecord, stanceNow: stanceNow,
    stanceSummaryHtml: stanceSummaryHtml, stanceRecordHtml: stanceRecordHtml, heatRows: heatRows, timingRows: timingRows, timingHtml: timingHtml, sectorBarsHtml: sectorBarsHtml, scoreCol: scoreCol };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHDecisionDesk = API;
})();
