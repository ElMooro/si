/* jh-best-trades.js 1.0.0 (2026-12-21) - the page behind /best-trades.html.
   Khalid, 2026-12-21 22:02 UTC: "Build all three" (idea 1: one short list, only methods that held up after 2010 may pick, each pick
   with why, its risk against reward and when to sell).
   Reads /data/best-trades.json and /data/best-trades/history.json from engine justhodl-best-trades (daily 13:05 UTC). The market
   banner comes first because the tested rule waits in Treasury bills when the market regime reads risk off. The S&P 500 is the
   first row of every list. Pure helpers are exported for tests/best-trades-page.test.js. */
(function () {
  "use strict";
  var VERSION = "1.0.0";
  var COL = { list: "#22c55e", nogate: "#42a5f5", spx: "#F0B429", grey: "#8c8c8c", up: "#22c55e", dn: "#ef4444" };
  var LISTS = { vmq: "Value, momentum, quality", etf: "Regime board funds", asset: "Regime board asset classes", theme: "Hottest themes", score: "Combined score" };
  var MON = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function pc(x, nd) { return num(x) ? (x >= 0 ? "+" : "\u2212") + Math.abs(x * 100).toFixed(nd == null ? 1 : nd) + "%" : "\u2014"; }
  function pp(x) { return num(x) ? (x < 0 ? "\u2212" : "") + Math.abs(x * 100).toFixed(1) + "%" : "\u2014"; }
  function f2(x) { return num(x) ? (x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(2) : "\u2014"; }
  function px(x) { return num(x) ? "$" + (x >= 1000 ? Math.round(x).toLocaleString("en-US") : x.toFixed(2)) : "\u2014"; }
  function cls(x) { return num(x) ? (x >= 0 ? "pos" : "neg") : ""; }
  function monthName(m) { return MON[+m.slice(5, 7) - 1] + " " + m.slice(0, 4); }
  function dayName(d) { return d ? MON[+d.slice(5, 7) - 1].slice(0, 3) + " " + (+d.slice(8, 10)) + ", " + d.slice(0, 4) : ""; }
  function cap(s) { s = String(s || ""); return s.charAt(0).toUpperCase() + s.slice(1); }
  function chartHref(t) { return "/chart.html?symbol=" + encodeURIComponent(/^FX:/.test(t) ? t.slice(3) + "USD" : t); }

  /* ---------------------------------------------------------------- banner */
  function bannerHtml(doc) {
    var m = doc.market || {}, h = doc.held || {}, wait = m.action === "wait", by = m.by && m.by.of ? m.by : null;
    var say = wait
      ? "<b>The tested rule holds Treasury bills, not these trades</b>" + (h.position === "cash" && h.since ? ", as it has since the end of " + monthName(h.since) : "") + (by ? ". It buys the list at a month end once the market reads risk on. Today " + by.on + " of " + by.of + " metrics say so, and " + by.more + " more " + (by.more === 1 ? "has" : "have") + " to join them." : ". It buys the list at a month end once the market risk score is above " + f2(m.flips_at) + ". Today it is " + f2(m.risk_score) + ".")
      : "<b>The tested rule holds its list.</b> " + (by ? by.on + " of " + by.of + " metrics say risk on. It moves to Treasury bills at a month end that reads risk off." : "The market risk score is " + f2(m.risk_score) + ". At " + f2(m.flips_at) + " or lower it moves to Treasury bills.");
    var shut = doc.copp && doc.copp.open === false;
    if (shut) say = "<b>Your Copp rule closes every stock and fund buy.</b> The names below are to watch. " + say;
    return "<div><div class='bt-act'>" + (wait || shut ? "Don't buy yet" : "Buy") + "</div><div class='bt-say'>" + say + "</div><div class='bt-say'>" + (m.wait_count || 0) + " of " + (m.of || 0) + " market reads say wait.</div></div>" +
      "<div class='bt-reads'>" + (m.reads || []).map(function (r) {
        return "<a class='bt-read " + esc(r.lean) + "' href='" + esc(r.page) + "'><div class='l'>" + esc(r.name) + "</div><div class='r'>" + esc(shut && /^(lean |strong )?buy$/i.test(r.read) ? "Watch" : r.read) + "</div><div class='n'>" + esc(r.note) + (shut && /^(lean |strong )?buy$/i.test(r.read) ? " Closed by your Copp rule." : "") + "</div></a>";
      }).join("") + "</div>";
  }

  /* ---------------------------------------------------------------- the list */
  /* one scale for every row, so the bars can be compared by eye */
  function scaleOf(doc) {
    var lo = 0, hi = 0;
    (doc.picks || []).concat([doc.benchmark || {}]).forEach(function (p) { if (num(p.bad_3m)) lo = Math.min(lo, p.bad_3m); if (num(p.good_3m)) hi = Math.max(hi, p.good_3m); });
    return [Math.floor(lo * 20 - 0.2) / 20, Math.ceil(hi * 20 + 0.2) / 20];
  }
  function rangeBar(p, sc) {
    if (!num(p.bad_3m) || !num(p.good_3m)) return "";
    var W = 300, X = function (v) { return (v - sc[0]) / (sc[1] - sc[0]) * W; }, z = X(0), a = X(p.bad_3m), b = X(p.good_3m), e = X(p.exp_3m);
    var lab = "Bad case " + pc(p.bad_3m) + ", expected " + pc(p.exp_3m) + ", good case " + pc(p.good_3m) + " over three months";
    var ta = Math.max(0, Math.min(a, z - 44)), tb = Math.min(W, Math.max(b, z + 50));
    return "<svg class='bt-bar' viewBox='0 0 " + W + " 46' preserveAspectRatio='none' role='img' aria-label='" + esc(lab) + "'><title>" + esc(lab) + "</title>" +
      "<rect x='0' y='19' width='" + W + "' height='1' fill='#222'/><rect x='" + a.toFixed(1) + "' y='13' width='" + (z - a).toFixed(1) + "' height='12' fill='" + COL.dn + "' opacity='.85'/>" +
      "<rect x='" + z.toFixed(1) + "' y='13' width='" + (b - z).toFixed(1) + "' height='12' fill='" + COL.up + "' opacity='.75'/><rect x='" + (z - 0.75).toFixed(1) + "' y='8' width='1.5' height='22' fill='#8c8c8c'/>" +
      "<rect x='" + (e - 1.5).toFixed(1) + "' y='9' width='3' height='20' fill='#fff'/></svg>" +
      "<div style='display:flex;justify-content:space-between;font:11.5px var(--mono);margin-top:-10px'><span class='neg'>" + pc(p.bad_3m) + "</span><span>" + pc(p.exp_3m) + "</span><span class='pos'>" + pc(p.good_3m) + "</span></div>";
  }
  function spark(v, up) {
    v = (v || []).filter(num);
    if (v.length < 5) return "";
    var lo = Math.min.apply(null, v), hi = Math.max.apply(null, v), W = 150, H = 30;
    return "<svg width='" + W + "' height='" + H + "' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='Price over the last year' style='display:block;margin-top:4px'><polyline fill='none' stroke='" + (up ? COL.up : COL.dn) + "' stroke-width='1.5' points='" +
      v.map(function (x, i) { return (i / (v.length - 1) * W).toFixed(1) + "," + (H - 2 - (x - lo) / (hi - lo || 1) * (H - 4)).toFixed(1); }).join(" ") + "'/></svg>";
  }
  function yearMove(p) { var v = (p.spark || []).filter(num); return v.length > 5 ? v[v.length - 1] / v[0] - 1 : null; }
  function sellTag(s) { return s && s.v ? "<span class='bt-tag " + (s.v === "Sell" ? "sell" : (s.v === "Watch" ? "watch" : "hold")) + "'>Sell signals: " + esc(s.v) + "</span>" : ""; }
  function sellHtml(p, doc) {
    var h = "<span class='bt-m'>When to sell</span>" + esc(p.sell_rule || "").replace("Sell at the month end", "<b>Sell at the month end</b>");
    if (num(p.stop)) h += "<div style='margin-top:4px'>Optional stop: <b>" + px(p.stop) + "</b>, 15% down.</div>";
    if (p.earnings) h += "<div style='margin-top:4px' class='warn'>Reports earnings " + esc(dayName(p.earnings)) + ".</div>";
    return h;
  }
  function rowHtml(p, sc, bench) {
    var ym = yearMove(p);
    var also = (p.also || []).map(function (k) { return LISTS[k]; }).filter(function (x, i, a) { return x && a.indexOf(x) === i; });
    var name = bench ? "S&amp;P 500" : esc(p.name || "");
    var why = bench ? "<li>What every trade below has to beat.</li><li>These cases use its own three-month results since 2011.</li>"
      : (p.why || []).map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + (also.length ? "<li>Also in the first five of: " + esc(also.join(", ")) + ".</li>" : "") +
        (p.against || []).map(function (x) { return "<li class='con'>" + esc(x) + "</li>"; }).join("");
    return "<div class='bt-row" + (bench ? " bench" : "") + "' data-t='" + esc(p.t) + "'><div class='rk'>" + (bench ? "\u2014" : p.rank) + "</div>" +
      "<div class='c-nm'><a class='tk' href='" + chartHref(p.t) + "'>" + esc(p.t) + "</a><div class='nm'>" + name + "</div><div class='px'>" + px(p.px) + (num(ym) ? " \u00b7 1 year <span class='" + cls(ym) + "'>" + pc(ym, 0) + "</span>" : "") + "</div>" +
      spark(p.spark, ym >= 0) + (bench ? "<span class='bt-tag'>Benchmark</span>" : "<span class='bt-tag'>" + esc(p.asset_class) + "</span><span class='bt-tag'>" + esc(LISTS[p.list] || p.list) + "</span>") + sellTag(p.sell_signal) + "</div>" +
      "<div class='c-bar'><span class='bt-m'>Next three months: bad, expected, good</span>" + rangeBar(p, sc) + "</div>" +
      "<div class='c-rr'><div class='bt-rr'>" + f2(p.reward_risk) + "</div><span class='bt-m' style='text-align:right'>reward / risk</span></div>" +
      "<div class='c-why'><span class='bt-m'>Why</span><ul class='bt-why'>" + why + "</ul></div>" +
      "<div class='bt-sell'>" + (bench ? "<span class='bt-m'>When to sell</span>Held all the time in the test." : sellHtml(p)) + "</div></div>";
  }
  function listHtml(doc) {
    var sc = scaleOf(doc);
    return "<div class='bt-head'><span>#</span><span>Trade</span><span>Next three months: bad, expected, good</span><span style='text-align:right'>Reward / risk</span><span>Why, and what argues against it</span><span class='hs'>When to sell</span></div>" +
      rowHtml(doc.benchmark || {}, sc, true) + (doc.picks || []).map(function (p) { return rowHtml(p, sc, false); }).join("");
  }
  function listNote(doc) {
    var b = doc.benchmark || {}, r = doc.record || {}, o = r.order || {}, q = r.bands || {};
    var better = (doc.picks || []).filter(function (p) { return num(p.reward_risk) && num(b.reward_risk) && p.reward_risk > b.reward_risk; }).length;
    var a = [];
    if (r.none_qualified) a.push("None of the methods passes its own test since 2011, so read this list as ideas, not as tested trades.");
    a.push(better ? better + " of " + doc.picks.length + " trades show more reward for risk than the S&P 500." : "None of these trades shows more reward for risk than the S&P 500 itself.");
    a.push("Within a method, reward for risk mostly says how calm a name is: the expected gain is sized to its own swings.");
    a.push("The bad case is what 1 in 10 past picks did or worse, the good case what 1 in 10 did or better, sized to each name's own swings." + (num(q.below_bad_pct) ? " Checked after 2010, " + q.below_bad_pct.toFixed(0) + "% ended below the bad case." : ""));
    if (o.first_half && o.second_half) a.push(o.first_half.sharpe > o.second_half.sharpe ? "The top half of the list did better for its risk than the bottom half since 2011." : "The order is by reward for risk, but since 2011 the top half has not done better than the bottom half. The test held all of them equally.");
    a.push("The 15% stop is optional: across stocks it cut the worst losses by more than half and cost part of the average gain.");
    return a.join(" ");
  }

  /* ---------------------------------------------------------------- record */
  function verdictHtml(doc) {
    var r = doc.record, l = r.late, e = r.early, b = r.beats_spx || {}, v = l.versus || {};
    var good = b.proven, head = b.proven ? "Yes, on the years it never saw." : (b.growth || b.per_risk ? "Not proven." : "No, not since 2011.");
    return { good: good, html: "<b>" + head + "</b> From 2011 on the list grew " + pp(l.rule.cagr) + " a year against " + pp(l.spx.cagr) + " for simply holding the S&amp;P 500, and its worst fall was " + pp(l.rule.mdd) + " against " + pp(l.spx.mdd) + "." +
      "<span>Before 2011 it was far ahead: " + pp(e.rule.cagr) + " a year against " + pp(e.spx.cagr) + ". The rule was chosen on those years, so they prove little. " +
      (r.grid_beat ? r.grid_beat + " of the " + r.grid.length + " rules tried beat" : "None of the " + r.grid.length + " rules tried beat") + " the S&amp;P 500's return for its risk after 2010." +
      (num(v.beta) ? " The list moved " + Math.round(v.beta * 100) + "% as much as the market, so it can still spread risk." : "") + "</span>" };
  }
  function statsHtml(doc) {
    var r = doc.record, row = function (n, k, c) {
      var e = r.early[k], l = r.late[k];
      return "<tr" + (c ? " class='" + c + "'" : "") + "><td>" + n + "</td><td class='num'>" + pp(l.cagr) + "</td><td class='num'>" + f2(l.sharpe) + "</td><td class='num'>" + pp(l.mdd) + "</td><td class='num'>" + pp(l.vol) + "</td><td class='num'>" + pp(e.cagr) + "</td><td class='num'>" + f2(e.sharpe) + "</td><td class='num'>" + pp(e.mdd) + "</td><td class='num'>" + pp(e.vol) + "</td></tr>";
    };
    return "<div class='bt-scroll'><table class='bt-tbl'><thead><tr><th></th><th class='num' colspan='4'>2011 to " + esc(r.late.rule.to) + ", judged</th><th class='num' colspan='4'>1996 to 2010, rule chosen here</th></tr><tr><th>Held</th>" +
      ["Growth a year", "Return for risk", "Worst fall", "Swing a year", "Growth a year", "Return for risk", "Worst fall", "Swing a year"].map(function (x) { return "<th class='num'>" + x + "</th>"; }).join("") + "</tr></thead><tbody>" +
      row("S&amp;P 500, dividends in", "spx", "bench") + row("Best trades list", "rule", "sel") + row("The list without the market switch", "no_gate") + "</tbody></table></div>" +
      "<p class='bt-note'>The market switch moves the list to Treasury bills when the market regime reads risk off. It halved the worst fall before 2011 and has cost about " + Math.abs((r.late.no_gate.cagr - r.late.rule.cagr) * 100).toFixed(1) + " points a year since. Every buy and sell is charged 0.10%.</p>";
  }
  function yearsHtml(years) {
    var ys = (years || []).slice().reverse(), mx = 0;
    ys.forEach(function (y) { mx = Math.max(mx, Math.abs(y[1]), Math.abs(y[2])); });
    var bar = function (v, c) { return "<div style='display:grid;grid-template-columns:1fr 1fr;height:9px'><div style='display:flex;justify-content:flex-end'>" + (v < 0 ? "<i style='display:block;width:" + (-v / mx * 100).toFixed(0) + "%;background:" + c + "'></i>" : "") + "</div><div>" + (v >= 0 ? "<i style='display:block;height:9px;width:" + (v / mx * 100).toFixed(0) + "%;background:" + c + "'></i>" : "") + "</div></div>"; };
    return "<table class='bt-tbl'><thead><tr><th>Year</th><th class='num'>S&amp;P 500</th><th class='num'>Best trades</th><th class='num'>Gap</th><th style='width:45%'>S&amp;P 500 above, best trades below</th></tr></thead><tbody>" + ys.map(function (y) {
      var g = y[1] - y[2];
      return "<tr><td>" + y[0] + (y[3] < 12 ? " (" + y[3] + " months)" : "") + "</td><td class='num " + cls(y[2]) + "'>" + pc(y[2]) + "</td><td class='num " + cls(y[1]) + "'>" + pc(y[1]) + "</td><td class='num " + cls(g) + "'>" + pc(g) + "</td><td>" + bar(y[2], COL.spx) + bar(y[1], COL.list) + "</td></tr>";
    }).join("") + "</tbody></table>";
  }

  /* ---------------------------------------------------------------- past lists, methods, rules */
  function pastHtml(hist, m) {
    var i = -1; (hist.picks || []).forEach(function (r, k) { if (r[0] === m) i = k; });
    if (i < 0) return "<div class='bt-empty'>No list for this month.</div>";
    var r = hist.picks[i], cv = hist.curve || [], held = null, spx = null, avg = 0;
    for (var k = 0; k < cv.length; k++) if (cv[k][0] > m) { var p = k ? cv[k - 1] : [0, 1, 1, 1]; held = cv[k][1] / p[1] - 1; spx = cv[k][3] / p[3] - 1; break; }
    r[2].forEach(function (x) { avg += x[2] / r[2].length; });
    var rows = r[2].slice().sort(function (a, b) { return b[2] - a[2]; });
    return "<p class='bt-note'>" + (r[1] ? "<b>The market read risk off at the end of " + monthName(m) + ", so the rule held Treasury bills</b> (" + pc(held) + " after costs). The names below are what it would have bought." : "<b>Bought at the end of " + monthName(m) + ", held one month.</b> The list made " + pc(held) + " after costs.") + "</p>" +
      "<div class='bt-scroll'><table class='bt-tbl'><thead><tr><th>Name</th><th>Picked by</th><th class='num'>Next month</th><th class='num'>Against the S&amp;P 500</th></tr></thead><tbody><tr class='bench'><td>S&amp;P 500</td><td>benchmark</td><td class='num'>" + pc(spx) + "</td><td></td></tr>" +
      rows.map(function (x) { return "<tr><td><b>" + esc(String(x[0]).replace(/^T:/, "Theme: ")) + "</b></td><td>" + esc(LISTS[x[1]] || x[1]) + "</td><td class='num " + cls(x[2]) + "'>" + pc(x[2]) + "</td><td class='num " + cls(x[2] - spx) + "'>" + pc(x[2] - spx) + "</td></tr>"; }).join("") +
      "<tr class='grp'><td>Average of the names</td><td></td><td class='num'>" + pc(avg) + "</td><td class='num'>" + pc(avg - spx) + "</td></tr></tbody></table></div>";
  }
  function methodsHtml(doc) {
    var spx = doc.record.late.spx;
    var ms = (doc.methods || []).slice().sort(function (a, b) { var g = function (m) { var l = m.record.late; return l.picks.cagr - l.group.cagr; }; return g(b) - g(a); });
    var h = "<div class='bt-scroll'><table class='bt-tbl'><thead><tr><th>Method</th><th>May pick</th><th class='num'>First five, a year</th><th class='num'>Its own field</th><th class='num'>Lead</th><th class='num'>t</th><th class='num'>Return for risk</th><th class='num'>Worst fall</th><th>What it does</th></tr></thead><tbody>" +
      "<tr class='bench'><td>S&amp;P 500</td><td>benchmark</td><td class='num'>" + pp(spx.cagr) + "</td><td></td><td></td><td></td><td class='num'>" + f2(spx.sharpe) + "</td><td class='num'>" + pp(spx.mdd) + "</td><td class='note'>Held all the time, dividends in.</td></tr>";
    h += ms.map(function (m) {
      var l = m.record.late, g = l.picks.cagr - l.group.cagr;
      return "<tr><td><a href='" + esc(m.page) + "'>" + esc(m.name) + "</a></td><td class='" + (m.may_pick ? "pos" : "neg") + "'>" + (m.may_pick ? "Yes" : "No") + "</td><td class='num'>" + pp(l.picks.cagr) + "</td><td class='num'>" + pp(l.group.cagr) + "</td><td class='num " + cls(g) + "'>" + pc(g) + "</td><td class='num'>" + f2(l.t_group) + "</td><td class='num'>" + f2(l.picks.sharpe) + "</td><td class='num'>" + pp(l.picks.mdd) + "</td><td class='note'>" + esc(cap(m.what)) + "." + (m.may_pick || !m.why_not ? "" : " <b>Left out:</b> " + esc(m.why_not)) + "</td></tr>";
    }).join("");
    h += "<tr class='grp'><td colspan='9'>Tested the same way and left out</td></tr>" + (doc.not_picking || []).map(function (x) {
      return "<tr><td><a href='" + esc(x[1]) + "'>" + esc(x[0]) + "</a></td><td class='neg'>No</td><td class='num'>" + pp(x[2]) + "</td><td class='num'>" + pp(x[3]) + "</td><td class='num neg'>" + pc(x[2] - x[3]) + "</td><td></td><td></td><td></td><td class='note'>" + esc(x[4]) + "</td></tr>";
    }).join("");
    return h + "</tbody></table></div>";
  }
  function nextHtml(doc) {
    return (doc.methods || []).filter(function (m) { return m.may_pick !== false; }).map(function (m) {
      return "<div class='bt-card'><h3><a href='" + esc(m.page) + "'>" + esc(m.name) + "</a></h3><p>" + esc(cap(m.what)) + ".</p><ol>" + ((doc.lists || {})[m.id] || []).map(function (x) { return "<li><b>" + esc(x.t) + "</b> " + esc(x.name) + "</li>"; }).join("") + "</ol></div>";
    }).join("");
  }
  var SEL = { top1: "First name of each list", top2: "First two of each list", rr5: "Best five by reward for risk", rr10: "Best ten by reward for risk", calm5: "Calmest five", calm10: "Calmest ten" };
  var GATE = { none: "Always in", half: "Half in bills when risk off", cash: "All in bills when risk off" };
  function gridHtml(doc) {
    var r = doc.record, s = r.late.spx, e = r.early.spx, isR = function (g) { return g.select === r.rule.select && g.weight === r.rule.weight && g.gate === r.rule.gate; };
    return "<table class='bt-tbl'><thead><tr><th>Names</th><th>Weights</th><th>Market switch</th><th class='num'>1996-2010 return for risk</th><th class='num'>a year</th><th class='num'>2011 on, return for risk</th><th class='num'>a year</th><th class='num'>Worst fall since 2011</th></tr></thead><tbody>" +
      "<tr class='bench'><td colspan='3'>S&amp;P 500</td><td class='num'>" + f2(e.sharpe) + "</td><td class='num'>" + pp(e.cagr) + "</td><td class='num'>" + f2(s.sharpe) + "</td><td class='num'>" + pp(s.cagr) + "</td><td class='num'>" + pp(s.mdd) + "</td></tr>" +
      (r.grid || []).map(function (g) { return "<tr" + (isR(g) ? " class='sel'" : "") + "><td>" + SEL[g.select] + (isR(g) ? " <span class='bt-tag hold'>chosen</span>" : "") + "</td><td>" + (g.weight === "eq" ? "Equal" : "Calmer names larger") + "</td><td>" + GATE[g.gate] + "</td><td class='num'>" + f2(g.early.sharpe) + "</td><td class='num'>" + pp(g.early.cagr) + "</td><td class='num'>" + f2(g.late.sharpe) + "</td><td class='num'>" + pp(g.late.cagr) + "</td><td class='num'>" + pp(g.late.mdd) + "</td></tr>"; }).join("") + "</tbody></table>";
  }
  function daysHtml(doc) {
    return "<table class='bt-tbl'><thead><tr><th>Day</th><th>Market</th><th>List, first to last</th></tr></thead><tbody>" + (doc.recent_days || []).slice().reverse().map(function (d) {
      return "<tr><td>" + esc(dayName(d.date)) + "</td><td class='" + (d.action === "wait" ? "warn" : "pos") + "'>" + (d.action === "wait" ? "Don't buy yet" : "Buy") + "</td><td class='note'>" + esc((d.t || []).join(", ")) + "</td></tr>"; }).join("") + "</tbody></table>";
  }
  /* what can be said of the rule's choice: it led its field on the prices of the day it was chosen; prices corrected later can put others ahead */
  function chosen(r) {
    var me = r.grid.filter(function (g) { return g.select === r.rule.select && g.weight === r.rule.weight && g.gate === r.rule.gate; })[0];
    var n = me ? r.grid.filter(function (g) { return g.early.sharpe > me.early.sharpe; }).length : 0;
    var then = " and was judged on the years after, which it never saw.";
    if (r.rule_is_best_early !== false || !n) return "That rule had the best return for risk of " + r.grid.length + " on 1996-2010" + then;
    return "That rule was chosen for its return for risk on 1996-2010" + then + " On prices corrected since, " + n + " of the " + r.grid.length + " ways did better in those years. The rule stays, because switching now would be choosing with hindsight.";
  }
  function howText(doc) {
    var r = doc.record;
    return "Each of the five methods puts forward its first two names, no name or same-exposure fund twice, and never the S&P 500 itself. All ten are held equally from one month end to the next. When the market regime reads risk off the money sits in Treasury bills. " + chosen(r) + " Between month ends the page shows how the list would look if the month ended today.";
  }

  /* ---------------------------------------------------------------- chart */
  function drawChart(host, hist, view) {
    var doc = host.ownerDocument, win = doc.defaultView, rows = view === "yoy" ? hist.yoy : hist.curve, log = view !== "yoy";
    host.innerHTML = "";
    if (!rows || rows.length < 3) { host.innerHTML = "<div class='bt-empty'>No history.</div>"; return; }
    var W = host.clientWidth || 800, H = W < 600 ? 260 : 340, dpr = win.devicePixelRatio || 1, L = 52, R = 12, T = 14, B = 24;
    var cv = doc.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.cssText = "display:block;width:" + W + "px;height:" + H + "px";
    var tip = doc.createElement("div"); tip.className = "bt-tip"; host.appendChild(cv); host.appendChild(tip);
    var g = cv.getContext("2d"); if (!g) return;
    g.scale(dpr, dpr);
    var S = [[3, COL.spx, "S&P 500", 2], [1, COL.list, "Best trades", 2.2], [2, COL.nogate, "Without the market switch", 1.3]];
    var tr = function (v) { return log ? Math.log(v) : v; }, lo = Infinity, hi = -Infinity;
    rows.forEach(function (r) { S.forEach(function (s) { var v = tr(r[s[0]]); lo = Math.min(lo, v); hi = Math.max(hi, v); }); });
    if (!log) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    var pad = (hi - lo) * 0.05; lo -= pad; hi += pad;
    var X = function (i) { return L + i / (rows.length - 1) * (W - L - R); }, Y = function (v) { return T + (hi - tr(v)) / (hi - lo) * (H - T - B); };
    g.fillStyle = "#000"; g.fillRect(0, 0, W, H); g.font = "10.5px IBM Plex Mono, monospace"; g.lineWidth = 1;
    var ticks = log ? [0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500] : [-0.6, -0.4, -0.2, 0, 0.2, 0.4, 0.6, 0.8, 1, 1.2];
    ticks.forEach(function (t) { var y = Y(t); if (y < T - 1 || y > H - B + 1) return; g.strokeStyle = t === 0 && !log ? "#555" : "#1c1c1c"; g.beginPath(); g.moveTo(L, y); g.lineTo(W - R, y); g.stroke(); g.fillStyle = "#8c8c8c"; g.fillText(log ? "$" + t : pc(t, 0), 6, y + 3); });
    var every = Math.max(1, Math.ceil(31 / Math.max(4, Math.floor(W / 80))));
    rows.forEach(function (r, i) {
      if (r[0].slice(5) === "01" && (+r[0].slice(0, 4)) % every === 0) { g.fillStyle = "#8c8c8c"; g.fillText(r[0].slice(0, 4), X(i) - 12, H - 7); }
      if (r[0] === "2011-01") { g.strokeStyle = "#F0B42988"; g.setLineDash([3, 4]); g.beginPath(); g.moveTo(X(i), T); g.lineTo(X(i), H - B); g.stroke(); g.setLineDash([]); g.fillStyle = "#F0B429"; g.fillText("judged from here", X(i) + 5, T + 8); }
    });
    S.slice().reverse().forEach(function (s) { g.strokeStyle = s[1]; g.lineWidth = s[3]; g.beginPath(); rows.forEach(function (r, i) { var x = X(i), y = Y(r[s[0]]); if (i) g.lineTo(x, y); else g.moveTo(x, y); }); g.stroke(); });
    var show = function (cx) {
      var i = Math.max(0, Math.min(rows.length - 1, Math.round((cx - L) / (W - L - R) * (rows.length - 1)))), r = rows[i];
      tip.innerHTML = monthName(r[0]) + S.map(function (s) { return "<br><span style='color:" + s[1] + "'>\u25cf</span> " + esc(s[2]) + " " + (log ? "$" + r[s[0]].toFixed(2) : pc(r[s[0]])); }).join("");
      tip.style.display = "block"; tip.style.left = Math.min(W - 230, Math.max(0, X(i) + 12)) + "px"; tip.style.top = "30px";
    };
    cv.addEventListener("mousemove", function (e) { show(e.clientX - cv.getBoundingClientRect().left); });
    cv.addEventListener("touchstart", function (e) { if (e.touches[0]) show(e.touches[0].clientX - cv.getBoundingClientRect().left); }, { passive: true });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, st = { doc: null, hist: null, view: "lvl" };
    function drawRecord() {
      var c = $("bt-chart");
      $("bt-key").innerHTML = [[COL.spx, "S&amp;P 500"], [COL.list, "Best trades list"]].concat(st.view === "years" ? [] : [[COL.nogate, "The list without the market switch"]]).map(function (k) { return "<span><i style='background:" + k[0] + "'></i>" + k[1] + "</span>"; }).join("");
      c.style.maxHeight = st.view === "years" ? "520px" : ""; c.style.overflow = st.view === "years" ? "auto" : "hidden";
      if (st.view === "years") c.innerHTML = yearsHtml(st.doc.record.years); else if (st.hist) drawChart(c, st.hist, st.view);
    }
    function render() {
      var doc = st.doc, b = $("bt-banner"), v = verdictHtml(doc);
      b.className = "bt-banner " + (doc.market.action === "wait" ? "wait" : "buy"); b.innerHTML = bannerHtml(doc);
      $("bt-asof").textContent = "prices of " + dayName(doc.as_of) + ", ranked by reward for risk";
      $("bt-list").innerHTML = listHtml(doc);
      $("bt-list-note").textContent = listNote(doc);
      $("bt-verdict").className = "bt-verdict" + (v.good ? " good" : ""); $("bt-verdict").innerHTML = v.html;
      $("bt-stats").innerHTML = statsHtml(doc);
      $("bt-methods").innerHTML = methodsHtml(doc);
      $("bt-next").innerHTML = nextHtml(doc);
      $("bt-how").textContent = howText(doc);
      $("bt-caveats").innerHTML = (doc.caveats || []).map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("");
      $("bt-grid").innerHTML = gridHtml(doc);
      $("bt-days").innerHTML = daysHtml(doc);
      drawRecord();
    }
    d.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("button[data-bt-view]");
      if (!b) return;
      st.view = b.getAttribute("data-bt-view");
      Array.prototype.forEach.call(d.querySelectorAll("button[data-bt-view]"), function (x) { x.classList.toggle("on", x === b); x.setAttribute("aria-pressed", x === b ? "true" : "false"); });
      if (st.doc) drawRecord();
    });
    var t; win.addEventListener("resize", function () { clearTimeout(t); t = setTimeout(function () { if (st.hist && st.view !== "years") drawRecord(); }, 200); });
    win.fetch("/data/best-trades.json", { cache: "no-cache" }).then(function (r) { return r.json(); }).then(function (doc) {
      st.doc = doc; render();
      return win.fetch("/data/best-trades/history.json", { cache: "no-cache" }).then(function (r) { return r.json(); });
    }).then(function (h) {
      st.hist = h; drawRecord();
      var s = $("bt-month"); s.innerHTML = h.picks.slice().reverse().map(function (r) { return "<option value='" + r[0] + "'>" + monthName(r[0]) + (r[1] ? " (bills)" : "") + "</option>"; }).join("");
      s.addEventListener("change", function () { $("bt-past").innerHTML = pastHtml(h, s.value); });
      $("bt-past").innerHTML = pastHtml(h, s.value);
      d.body.setAttribute("data-bt-ready", "1");
    }).catch(function (e) {
      if (!st.doc) $("bt-banner").innerHTML = "<div class='bt-say'>Could not load today's list (" + esc(e && e.message) + ").</div>";
      else $("bt-chart").innerHTML = "<div class='bt-empty'>Could not load the history.</div>";
    });
  }

  var API = { VERSION: VERSION, mount: mount, bannerHtml: bannerHtml, listHtml: listHtml, listNote: listNote, rangeBar: rangeBar, scaleOf: scaleOf, verdictHtml: verdictHtml, statsHtml: statsHtml,
    yearsHtml: yearsHtml, pastHtml: pastHtml, methodsHtml: methodsHtml, nextHtml: nextHtml, gridHtml: gridHtml, daysHtml: daysHtml, howText: howText, monthName: monthName };
  if (typeof module !== "undefined" && module.exports) module.exports = API;
  if (typeof window !== "undefined") window.JHBestTrades = API;
})();
