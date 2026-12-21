/* jh-decision-desk.js 1.0.0 (2026-12-21) - the page behind /decisions.html.
   Khalid, 2026-12-21 14:45 UTC: "keep working on my system unifiying different data from different engines and pages to come with
   with one unified decision is the main goal we should work on. Bcs we have different engines with different data but we need one
   final decision that takes all the data from all the the different engines for that topic. Analyze them all , rank them based on
   their importance and grade them all and finally come up with one final conclusion".
   Reads /data/decision-desk.json and /data/decision-desk/history.json (engine justhodl-decision-desk, daily 05:10 UTC).
   Draws the final conclusion, one graded decision per topic (markets with the S&P 500 first, the macro calls, US sectors), every
   engine on a topic ranked by importance with its A-F grade, each decision since 1996 against what happened (with a change on a
   year view), the tested record and the sector board. Pure helpers are exported for tests/decision-desk-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.0.0";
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
  function conclusionHtml(doc) {
    var c = doc.conclusion || {}, T = {};
    (doc.topics || []).forEach(function (t) { T[t.id] = t; });
    var spx = T.spy || {}, risk = T.risk || {};
    var cls = c.stance === "Offensive" ? "pos" : (c.stance === "Defensive" ? "neg" : "warn");
    var h = "<div class='rv-head'><div class='rv-call " + cls + "'>" + esc(String(c.stance || "").toUpperCase()) + "</div>" +
      "<div class='rv-call2'>" + esc(c.stance_text ? c.stance_text[0].toUpperCase() + c.stance_text.slice(1) : "") + "</div>" +
      "<div class='rv-why'>US stocks: <b>" + esc(spx.label || "\u2014") + "</b> " + gradeTag(spx.grade) + " (odds the S&amp;P 500 beats bills in 3 months: " + pct(spx.p_up) + ") \u00b7 " +
      "Market regime: <b>" + esc(risk.label || "\u2014") + "</b> " + gradeTag(risk.grade) + (c.macro ? " \u00b7 Backdrop: " + esc(c.macro) : "") + "</div>";
    function chips(list, word, cls2) {
      if (!list || !list.length) return "";
      return "<div class='rv-why'>" + word + ": " + list.map(function (x) { return "<span class='pm-chip " + cls2 + "' data-dd-go='" + esc(x.id) + "'>" + esc(x.short || x.name) + " " + gradeTag(x.grade) + "</span>"; }).join(" ") + "</div>";
    }
    h += chips(c.favor, "Favor", "pos") + chips(c.avoid, "Reduce", "neg");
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
        (num(t.score) ? "<div class='say'>Score <b>" + sp(t.score) + "</b>" + (num(t.p_up) ? " \u00b7 odds up " + pct(t.p_up) : "") + (num(t.agreement) ? " \u00b7 " + pct(t.agreement) + " of weight agrees" : "") + "</div>" : "") +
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
    var hasR = rng.r[0] !== Infinity, L = 50, Rm = hasR ? 56 : 10, T = 10, B = 22;
    function X(t) { return L + (t - t0) / (t1 - t0 || 1) * (W - L - Rm); }
    function Y(v, ax) { var R = rng[ax || "l"]; return T + (R[1] - v) / (R[1] - R[0]) * (H - T - B); }
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H);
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
        if (best && num(best[1]) && S.s.name) { if (!lines.length) lines.push(monthWord(String(best[2]).slice(0, 7))); var f = S.s.right ? opt.fmtR : opt.fmt; lines.push("<span style='color:" + S.s.color + "'>\u25cf</span> " + esc(S.s.name) + " " + (f ? f(best[1]) : best[1].toFixed(1))); }
      });
      if (!lines.length) return;
      tip.innerHTML = lines.join("<br>"); tip.style.display = "block"; tip.style.left = Math.min(W - 260, Math.max(0, x + 12)) + "px"; tip.style.top = "8px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }
  var TRUTH = { risk: "rv_spx", growth: "rv_ip_yoy", inflation: "rv_cpi_yoy", liquidity: "rv_nfci", credit: "rv_hy", rates: "rv_y10", dollar: "rv_dxy" };

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, hist: null, topic: "spy", htopic: "spy", hview: "score" };
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
    function byId(id) { return ((st.doc || {}).topics || []).filter(function (t) { return t.id === id; })[0]; }
    function bars(attr, cur) { return topicOrder((st.doc || {}).topics).map(function (t) { return "<button " + attr + "='" + esc(t.id) + "' class='" + (t.id === cur ? "on" : "") + "'>" + esc(t.short || t.name) + "</button>"; }).join(""); }
    function drawEngines() { $("dd-engines").innerHTML = enginesHtml(byId(st.topic)); $("dd-topicbar").innerHTML = bars("data-dd-t", st.topic); }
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
      var q = String(win.location && win.location.hash || "").match(/topic=([a-z]+)/);
      if (q && byId(q[1])) st.topic = st.htopic = q[1];
      drawEngines();
      d.body.setAttribute("data-dd-ready", "1");
      get("/data/decision-desk/history.json").then(function (h) { st.hist = h; drawHist(); d.body.setAttribute("data-dd-hist", "1"); })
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
    var rt = null;
    win.addEventListener("resize", function () { clearTimeout(rt); rt = setTimeout(drawHist, 250); });
  }

  var API = { VERSION: VERSION, mount: mount, topicOrder: topicOrder, rewardOrder: rewardOrder, yoyDiff: yoyDiff, pairs: pairs, gradeTag: gradeTag,
    statusHtml: statusHtml, conclusionHtml: conclusionHtml, rewardHtml: rewardHtml, tilesHtml: tilesHtml, enginesHtml: enginesHtml, recordHtml: recordHtml, sectorsHtml: sectorsHtml };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHDecisionDesk = API;
})();
