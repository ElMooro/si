/* jh-start-of-day.js 1.1.0 (2026-12-23; 1.1.0 shows how old each source is; 1.2.0 stress scenarios in the pre-trade check; 1.3.0 what moved the book; 1.4.0 says where the tools disagree on a holding) jh-reskin-skip - the page behind /start-of-day.html.
 *
 * Khalid, 2026-12-23 03:36 UTC: "Keep working in improving my system and adding features to it to get it exactly how would hedge
 * funds and institutional investors want it". A fund's morning meeting starts from the book: what the house thinks today, what in the
 * book needs a decision, what changed since yesterday, what is coming, and whether a new buy makes the book better or worse.
 *
 * Reads only published documents (no new engine): data/decision-desk.json (the one graded call per topic), data/sell-signals.json
 * (sell rules on every holding), data/crisis-score.json, data/buy-check.json, data/earnings.json, data/econ-calendar.json,
 * data/tool-verdicts.json (strict test) and data/portfolio-engine.json + /weekly.json (the portfolio engine's market paths).
 * The book is the mix saved on /portfolio-engine.html (localStorage "jh-portfolio-mix", synced to his private store). It never
 * leaves the browser: the pre-trade check runs the portfolio engine's own math (jh-portfolio-core.js, jh-portfolio-engine.js) here.
 * "Since your last visit" compares with a snapshot this page keeps on this device (one a day, last 10 days). */
(function (root) {
  "use strict";
  var VERSION = "1.4.0", STORE = "jh-portfolio-mix", SNAP = "jh-sod-snap", PX = "https://justhodl-data-proxy.raafouis.workers.dev";
  var NAMES = { SPY: "S&P 500", BILL: "T-bills", BTC: "Bitcoin", ETH: "Ether", QQQ: "Nasdaq 100", TLT: "20+ year Treasuries", GLD: "Gold" };
  /* portfolio symbol -> the symbol the sell rules use, and -> the decision topic that speaks for it */
  var SELL = { BTC: "BTCUSD", ETH: "ETHUSD" };
  var TOPIC = { SPY: "spy", VOO: "spy", IVV: "spy", QQQ: "qqq", EFA: "efa", EEM: "eem", TLT: "bonds", IEF: "bonds", GLD: "gold", IAU: "gold",
    BTC: "btc", USO: "oil", DBC: "oil", CPER: "copper" };
  var DEFAULT = [["SPY", 30], ["BILL", 30], ["BTC", 10], ["ETH", 10], ["MSTR", 10], ["BMNR", 5], ["BTBT", 5]];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pc(x, nd) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(nd == null ? 1 : nd); return (+v === 0 ? "" : x > 0 ? "+" : "\u2212") + v + "%"; }
  function pp(x, nd) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(nd == null ? 1 : nd); return (x < 0 && +v ? "\u2212" : "") + v + "%"; }
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + " " + (+d.slice(8, 10)) : ""; }
  function addDays(d, n) { var t = new Date(Date.parse(d + "T12:00:00Z") + n * 864e5); return t.toISOString().slice(0, 10); }
  function name(s) { return NAMES[s] || s; }

  /* ------------------------------------------------------------ the book */
  function clean(h) {
    var seen = {}, o = [];
    (h || []).forEach(function (x) { var s = String(x && x[0] || "").toUpperCase().replace(/[^A-Z0-9.^=-]/g, "").slice(0, 14), w = +(x && x[1]); if (!s || seen[s] || !(w > 0)) return; seen[s] = 1; o.push([s, Math.min(w, 1000)]); });
    return o.slice(0, 40);
  }
  /* the active saved mix, else the portfolio engine's starting list; weights as shares that add to one (T-bills fill the rest) */
  function book(raw) {
    var o = null; try { o = JSON.parse(raw || "null"); } catch (e) { o = null; }
    var h = o && o.books && o.books[o.name] ? clean(o.books[o.name]) : [], saved = h.length > 0;
    if (!saved) h = DEFAULT.slice();
    var t = 0, w = {}; h.forEach(function (x) { w[x[0]] = x[1] / 100; t += x[1] / 100; });
    if (t > 1.00001) Object.keys(w).forEach(function (s) { w[s] /= t; });
    else if (t < 0.99999) w.BILL = (w.BILL || 0) + 1 - t;
    var list = Object.keys(w).sort(function (a, b) { return (a === "SPY" ? -1 : b === "SPY" ? 1 : 0) || w[b] - w[a]; });
    return { saved: saved, name: saved ? o.name : "Starting list", w: w, list: list, amount: o && +o.amount > 0 ? +o.amount : null };
  }

  /* ------------------------------------------------------------ one row per holding */
  function rows(bk, docs) {
    var sell = {}; ((docs.sell || {}).rows || []).forEach(function (r) { sell[r.t] = r; });
    var top = {}; ((docs.dd || {}).topics || []).forEach(function (t) { top[t.id] = t; });
    var earn = {}; ((docs.earn || {}).upcoming || []).forEach(function (e) { if (!earn[e.t]) earn[e.t] = e; });
    var fits = {}, scr = (docs.bc || {}).screener || {}; (scr.top || []).forEach(function (s) { fits[s] = "fits"; }); (scr.near || []).forEach(function (s) { if (!fits[s]) fits[s] = "one rule away"; });
    return bk.list.map(function (s) {
      var sr = sell[SELL[s] || s] || null, tp = top[TOPIC[s]] || null, e = earn[s] || null;
      return { s: s, n: name(s), w: bk.w[s], sell: sr ? { v: sr.v, why: sr.why, r1d: sr.r1d, r3m: sr.r3m, r12m: sr.r12m, stop: sr.lv && sr.lv.stop8, recheck: sr.recheck } : null,
        topic: tp ? { id: tp.id, label: tp.label, grade: tp.grade, verdict: tp.verdict, call: tp.call } : null, earn: e ? { date: e.date, time: e.time } : null,
        fit: fits[s] || null, cash: s === "BILL" };
    });
  }

  /* ------------------------------------------------------------ what moved the book (today's weights held over each span) */
  function perf(rs, billAnn, spy) {
    var b = num(billAnn) ? billAnn : 0.04, H = [["r1d", 1 / 252], ["r3m", 0.25], ["r12m", 1]], out = { spans: {}, missing: [] };
    H.forEach(function (h) {
      var tot = 0, cov = 0, parts = [];
      rs.forEach(function (r) {
        var x = r.cash ? Math.pow(1 + b, h[1]) - 1 : (r.sell && num(r.sell[h[0]]) ? r.sell[h[0]] : null);
        if (x === null) { if (h[0] === "r3m" && out.missing.indexOf(r.s) < 0) out.missing.push(r.s); return; }
        tot += r.w * x; cov += r.w; parts.push({ s: r.s, c: r.w * x });
      });
      parts.sort(function (p, q) { return p.c - q.c; });
      out.spans[h[0]] = { book: cov > 0 ? tot / cov : null, cover: cov, spy: spy && num(spy[h[0]]) ? spy[h[0]] : null, drag: parts[0] || null, lift: parts.length ? parts[parts.length - 1] : null };
    });
    return out;
  }
  function perfHtml(p) {
    var L = { r1d: "1 day", r3m: "3 months", r12m: "1 year" };
    var h = "<div class='sd-tiles sd-perf'>" + ["r1d", "r3m", "r12m"].map(function (k) {
      var x = p.spans[k] || {}, d = num(x.book) && num(x.spy) ? x.book - x.spy : null;
      return "<div class='sd-tile' data-span='" + k + "'><span class='lbl'>Your book, " + L[k] + "</span><span class='big " + (num(x.book) ? (x.book >= 0 ? "pos" : "neg") : "") + "'>" + pc(x.book) + "</span><span class='say'>S&amp;P 500 " + pc(x.spy) + (num(d) ? ", " + (d >= 0 ? "ahead by " : "behind by ") + pp(Math.abs(d)) : "") +
        (x.drag && x.drag.c < 0 ? "; most drag " + esc(name(x.drag.s)) + " " + pc(x.drag.c) : "") + (x.lift && x.lift.c > 0 ? "; most help " + esc(name(x.lift.s)) + " " + pc(x.lift.c) : "") + "</span></div>";
    }).join("") + "</div>";
    if (p.missing.length) h += "<p class='sd-dim'>No price record for " + esc(p.missing.join(", ")) + "; the book's figures leave " + (p.missing.length > 1 ? "them" : "it") + " out.</p>";
    return h + "<p class='sd-dim'>Today's weights held over each span, so this shows what moved the book, not your own trades; drag and help are points of the book's return.</p>";
  }

  /* ------------------------------------------------------------ what needs a decision today */
  function asks(rs, docs, today) {
    var out = [], soon = addDays(today, 7);
    rs.forEach(function (r) {
      if (r.sell && r.sell.v === "Sell") out.push({ k: "sell", p: 1, s: r.s, t: name(r.s) + ": the sell rules that worked in testing say sell (" + esc(r.sell.why || "two or more fired") + ")." });
      if (r.earn && r.earn.date >= today && r.earn.date <= soon) out.push({ k: "earn", p: 2, s: r.s, t: name(r.s) + " reports earnings " + day(r.earn.date) + (r.earn.time === "BMO" ? " before the open" : r.earn.time === "AMC" ? " after the close" : "") + "." });
      /* where the system's own tools disagree on a holding: say so once, with which way each points */
      if (r.sell && (r.fit || (r.topic && r.topic.call === "up")) && (r.sell.v === "Sell" || r.sell.v === "Watch")) {
        var pro = [r.fit ? "the buy checklist (" + r.fit + ")" : null, r.topic && r.topic.call === "up" ? "the final decision (" + r.topic.label.toLowerCase() + ")" : null].filter(Boolean).join(" and ");
        out.push({ k: "split", p: 2.5, s: r.s, t: name(r.s) + ": the tools disagree. " + pro.charAt(0).toUpperCase() + pro.slice(1) + " point" + (pro.indexOf(" and ") > 0 ? "" : "s") + " to buying, the sell rules say " + r.sell.v.toLowerCase() + ". The tested records decide which to lean on: see Proven tools." });
      }
      if (r.topic && r.topic.call === "down" && r.topic.verdict !== "no edge" && r.w >= 0.05) out.push({ k: "topic", p: 3, s: r.s, t: name(r.s) + ": the final decision says " + esc(r.topic.label.toLowerCase()) + " (grade " + esc(r.topic.grade) + ", " + esc(r.topic.verdict) + ")." });
    });
    var cs = docs.crisis || {};
    if (num(cs.score) && num(cs.alarm_at) && cs.score >= cs.alarm_at) out.push({ k: "crisis", p: 0, t: "The crisis score is " + cs.score.toFixed(0) + ", at or over its alarm line of " + cs.alarm_at + "." });
    var ev = ((docs.econ || {}).upcoming || []).filter(function (x) { return x.date >= today && x.date <= addDays(today, 2) && (x.impact === "HIGH" || x.tier1) && /US|United States/.test(x.country || ""); });
    if (ev.length) out.push({ k: "macro", p: 4, t: "US releases in the next two days: " + ev.slice(0, 4).map(function (x) { return esc(x.event) + " (" + day(x.date) + ")"; }).join(", ") + "." });
    out.sort(function (a, b) { return a.p - b.p; });
    return out;
  }

  /* ------------------------------------------------------------ since the last visit (snapshot kept on this device) */
  function snapOf(rs, docs, today) {
    var t = {}; ((docs.dd || {}).topics || []).forEach(function (x) { t[x.id] = x.label; });
    var h = {}; rs.forEach(function (r) { if (r.sell) h[r.s] = r.sell.v; });
    return { d: today, topics: t, hold: h, crisis: (docs.crisis || {}).band || null };
  }
  function changes(prev, cur, ddTopics) {
    if (!prev) return null;
    var nm = {}; (ddTopics || []).forEach(function (x) { nm[x.id] = x.name; });
    var out = [];
    Object.keys(cur.hold).forEach(function (s) { if (prev.hold[s] && prev.hold[s] !== cur.hold[s]) out.push(name(s) + ": sell rules moved from " + prev.hold[s] + " to " + cur.hold[s] + "."); });
    Object.keys(cur.topics).forEach(function (k) { if (prev.topics[k] && prev.topics[k] !== cur.topics[k]) out.push((nm[k] || k) + ": " + prev.topics[k] + " \u2192 " + cur.topics[k] + "."); });
    if (prev.crisis && cur.crisis && prev.crisis !== cur.crisis) out.push("Crisis score band: " + prev.crisis + " \u2192 " + cur.crisis + ".");
    return out;
  }
  function keepSnap(raw, snap) {
    var all = []; try { all = JSON.parse(raw || "[]"); } catch (e) { all = []; } if (!Array.isArray(all)) all = [];
    var prev = null; for (var i = all.length - 1; i >= 0; i--) if (all[i] && all[i].d < snap.d) { prev = all[i]; break; }
    all = all.filter(function (x) { return x && x.d !== snap.d; }); all.push(snap); all = all.slice(-10);
    return { prev: prev, raw: JSON.stringify(all) };
  }

  /* ------------------------------------------------------------ pre-trade check */
  /* w: the book; add: share of the book for the new name, taken evenly from everything else ("all") or from T-bills ("bill") */
  function after(w, sym, add, from) {
    var o = {}, k; for (k in w) o[k] = w[k];
    var cur = o[sym] || 0, d = Math.max(-cur, Math.min(add, 1 - cur));
    if (from === "bill" && (o.BILL || 0) >= d) o.BILL -= d;
    else { var rest = 1 - cur, f = rest > 1e-9 ? (rest - d) / rest : 0; for (k in o) if (k !== sym) o[k] *= f; }
    o[sym] = cur + d; for (k in o) if (o[k] < 1e-6) delete o[k];
    return o;
  }
  /* before / after reads -> plain verdict. better: more middle-year return for each point of bad-year loss, or less loss for the same */
  function judge(a, b) {
    var ra = a.y.mid / Math.max(0.01, -a.y.bad), rb = b.y.mid / Math.max(0.01, -b.y.bad), dm = b.y.mid - a.y.mid, dl = b.y.bad - a.y.bad;
    var v = rb > ra * 1.03 && dl > -0.03 ? "better" : rb < ra * 0.97 || (dl < -0.02 && dm < 0.005) ? "worse" : "about the same";
    var say = v === "better" ? "Makes the book better: more return for each point of bad-year loss." : v === "worse" ? "Makes the book worse: more bad-year loss for the return it adds." : "Leaves the book about the same for return against risk.";
    return { v: v, say: say, dmid: dm, dbad: dl, dfall: b.fall - a.fall, dbets: b.bets - a.bets };
  }
  function readOf(bench, w) { var r = bench.read(w); return { y: r.h[2], m3: r.h[1], fall: r.fall.bad, bets: r.bets, share: r.vshare }; }

  /* ------------------------------------------------------------ html */
  var VC = { Sell: "neg", Watch: "warn", Hold: "pos" };
  function holdHtml(rs, bk) {
    var h = "<div class='sd-scroll'><table class='sd-tbl'><thead><tr><th>Holding</th><th class='num'>Weight</th><th class='num'>1 day</th><th class='num'>3 months</th><th>Sell rules</th><th>Final decision</th><th>Buy checklist</th><th>Earnings</th></tr></thead><tbody>";
    rs.forEach(function (r) {
      var s = r.sell;
      h += "<tr data-s='" + esc(r.s) + "'" + (r.s === "SPY" ? " class='bench'" : "") + "><td class='nm'><a href='/chart.html?s=" + encodeURIComponent(SELL[r.s] || r.s) + "'>" + esc(r.n) + "</a>" + (r.n !== r.s ? " <small>" + esc(r.s) + "</small>" : "") + "</td>" +
        "<td class='num' data-l='Weight'>" + pp(r.w, 0) + (bk.amount ? "<div class='sd-dim'>$" + Math.round(bk.amount * r.w).toLocaleString("en-US") + "</div>" : "") + "</td>" +
        "<td class='num " + (s && num(s.r1d) ? (s.r1d >= 0 ? "pos" : "neg") : "") + "' data-l='1 day'>" + (s ? pc(s.r1d) : "") + "</td><td class='num " + (s && num(s.r3m) ? (s.r3m >= 0 ? "pos" : "neg") : "") + "' data-l='3 months'>" + (s ? pc(s.r3m) : "") + "</td>" +
        "<td data-l='Sell rules'>" + (r.cash ? "<span class='sd-dim'>cash</span>" : s ? "<span class='sd-v " + (VC[s.v] || "") + "'>" + esc(s.v) + "</span> <span class='sd-dim'>" + esc(s.why || "") + (num(s.stop) ? ", 8% stop " + s.stop.toFixed(2) : "") + "</span>" : "<span class='sd-dim'>not covered</span>") + "</td>" +
        "<td data-l='Final decision'>" + (r.topic ? "<a href='/decisions.html'>" + esc(r.topic.label) + "</a> <span class='sd-dim'>grade " + esc(r.topic.grade) + "</span>" : "<span class='sd-dim'>no topic</span>") + "</td>" +
        "<td data-l='Buy checklist'>" + (r.fit ? "<span class='sd-v pos'>" + esc(r.fit) + "</span>" : "<span class='sd-dim'>\u2014</span>") + "</td>" +
        "<td data-l='Earnings'>" + (r.earn ? day(r.earn.date) + (r.earn.time ? " " + esc(r.earn.time) : "") : "<span class='sd-dim'>\u2014</span>") + "</td></tr>";
    });
    return h + "</tbody></table></div>";
  }
  function asksHtml(a) {
    if (!a.length) return "<p class='sd-ok'>Nothing in your book needs a decision today.</p>";
    return "<ol class='sd-asks'>" + a.map(function (x) { return "<li data-k='" + x.k + "'>" + x.t + "</li>"; }).join("") + "</ol>";
  }
  function trustHtml(tv) {
    var rows = (tv && tv.tools || []).filter(function (t) { return t.strict && ["pass", "after_costs", "still_risk"].indexOf(t.strict.v) >= 0; });
    if (!rows.length) return "<p class='sd-dim'>No tool passes the strict test today.</p>";
    var W = { pass: "passes the strict test", after_costs: "holds after costs", still_risk: "still cuts risk after costs" };
    return "<ul class='sd-list'>" + rows.slice(0, 10).map(function (t) { return "<li><a href='" + esc(t.href || "/proven-tools.html") + "'>" + esc(t.name) + "</a> <span class='sd-dim'>" + W[t.strict.v] + "</span></li>"; }).join("") + "</ul><p class='sd-dim'>" + esc((tv.strict || {}).headline || "") + " <a href='/proven-tools.html#s-strict'>Strict test</a></p>";
  }
  function eventsHtml(docs, rs, today) {
    var mine = {}; rs.forEach(function (r) { mine[r.s] = 1; });
    var end = addDays(today, 7), ev = ((docs.econ || {}).upcoming || []).filter(function (x) { return x.date >= today && x.date <= end && (x.impact === "HIGH" || x.tier1); }).slice(0, 12);
    var er = ((docs.earn || {}).upcoming || []).filter(function (e) { return e.date >= today && e.date <= end && (mine[e.t] || (e.sp500 && e.mcap_b >= 100)); }).slice(0, 10);
    var h = "<div class='sd-two'><div><h3>Economy (high impact, next 7 days)</h3>" + (ev.length ? "<ul class='sd-list'>" + ev.map(function (x) { return "<li>" + day(x.date) + " " + esc(x.time_utc || "") + " UTC <b>" + esc(x.country) + "</b> " + esc(x.event) + (x.consensus != null ? " <span class='sd-dim'>expected " + esc(x.consensus) + (x.unit ? esc(x.unit) : "") + "</span>" : "") + "</li>"; }).join("") + "</ul>" : "<p class='sd-dim'>None listed.</p>") + "</div>";
    h += "<div><h3>Earnings (your holdings and the largest S&amp;P 500 names)</h3>" + (er.length ? "<ul class='sd-list'>" + er.map(function (e) { return "<li>" + day(e.date) + " " + esc(e.time || "") + " <b>" + esc(e.t) + "</b> " + esc(e.name || "") + (mine[e.t] ? " <span class='sd-v warn'>yours</span>" : "") + "</li>"; }).join("") + "</ul>" : "<p class='sd-dim'>None in the next 7 days.</p>") + "</div></div>";
    return h;
  }
  /* coming rebalances and expiries (data/flow-dates.json, justhodl-flow-dates): dates, expected size, nothing to do unless it says so */
  function flowDatesHtml(fd, today) {
    var end = addDays(today, 10), rows = ((fd || {}).events || []).filter(function (e) { return e.date >= today && e.date <= end; });
    if (!fd || !fd.now) return "";
    var h = "<h3><a href='/flow-dates.html'>Rebalances and expiries (next 10 days)</a></h3><p id='sd-flow'>" + esc(fd.now.title) + ". " + esc(fd.now.action || "") + "</p>";
    return h + (rows.length ? "<ul class='sd-list'>" + rows.map(function (e) { var o = e.options; return "<li>" + day(e.date) + " <b>" + esc(e.title) + "</b> <span class='sd-dim'>" + (o && num(o.total_bn) ? "options on $" + (Math.round((o.total_bn - (o.financing_bn || 0)) / 100) / 10) + " trillion of stocks end, estimated" : esc(e.sub || "")) + "</span></li>"; }).join("") + "</ul>" : "<p class='sd-dim'>None in the next 10 days.</p>");
  }
  function checkHtml(sym, a, b, j, bk) {
    function row(lbl, x, y, f, good) { var d = y - x, cl = Math.abs(d) < 1e-4 ? "" : (good === "up" ? d > 0 : d < 0) ? "pos" : "neg"; return "<tr><td>" + lbl + "</td><td class='num'>" + f(x) + "</td><td class='num'>" + f(y) + "</td><td class='num " + cl + "'>" + (Math.abs(d) < 1e-4 ? "same" : (d > 0 ? "+" : "\u2212") + f(Math.abs(d)).replace(/^[+\u2212]/, "")) + "</td></tr>"; }
    var f2 = function (x) { return num(x) ? x.toFixed(2) : "\u2014"; };
    return "<p class='sd-verdict " + (j.v === "better" ? "pos" : j.v === "worse" ? "neg" : "") + "' id='sd-verdict' data-v='" + j.v + "'>" + esc(j.say) + "</p>" +
      "<div class='sd-scroll'><table class='sd-tbl sd-ck'><thead><tr><th>One year ahead, from the portfolio engine's paths</th><th class='num'>Book now</th><th class='num'>With " + esc(sym) + "</th><th class='num'>Change</th></tr></thead><tbody>" +
      row("Middle year", a.y.mid, b.y.mid, pc, "up") + row("Bad year (1 in 10)", a.y.bad, b.y.bad, pc, "up") + row("Average of the worst 1 in 20", a.y.es, b.y.es, pc, "up") +
      row("Worst fall along the way (1 in 10)", -a.fall, -b.fall, pc, "up") + row("Chance of a losing year", a.y.loss, b.y.loss, function (x) { return pp(x, 0); }, "down") +
      row("Separate bets", a.bets, b.bets, f2, "up") + "</tbody></table></div>" +
      "<p class='sd-dim'>" + esc(sym) + " would carry " + pp((b.share || {})[sym], 0) + " of the book's swings. Taken from " + (bk.from === "bill" ? "T-bills" : "everything else evenly") + ". Model paths, not a promise; the portfolio engine's own test is on its page.</p>";
  }

  /* ------------------------------------------------------------ how old each source is (a desk acts only on fresh numbers) */
  var SRC = [["dd", "Final decisions", "/decisions.html"], ["sell", "Sell rules", "/sell.html"], ["crisis", "Crisis score", "/crisis-score.html"], ["bc", "Buy checklist", "/buy-check.html"],
    ["earn", "Earnings calendar", "/earnings.html"], ["econ", "Economic calendar", "/econ-calendar.html"], ["tv", "Tool verdicts", "/proven-tools.html"]];
  function ages(docs, nowMs) {
    return SRC.map(function (x) {
      var d = docs[x[0]], g = d && (d.generated_at || d.as_of), t = g ? Date.parse(String(g).length <= 10 ? g + "T23:59:00Z" : g) : NaN, h = isFinite(t) ? (nowMs - t) / 36e5 : null;
      return { k: x[0], n: x[1], href: x[2], at: g || null, h: h, late: h == null || h > 48 };
    });
  }
  function agesHtml(a) {
    return "<div class='sd-ages'>" + a.map(function (x) {
      var w = x.h == null ? "not read" : x.h < 1 ? "under an hour old" : x.h < 1.5 ? "1 hour old" : x.h < 48 ? Math.round(x.h) + " hours old" : Math.round(x.h / 24) + " days old";
      return "<span class='sd-age" + (x.late ? " late" : "") + "' data-k='" + x.k + "'>" + esc(x.n) + ": " + w + "</span>";
    }).join("") + "</div>";
  }

  /* stress scenarios (the portfolio engine's own shocks): middle outcome for the book now and with the change */
  function stress(bench, w0, w1) {
    return ((bench.doc || {}).scenarios || []).map(function (sc) { var a = bench.scen(sc, 1, w0), b = bench.scen(sc, 1, w1); return { id: sc.id, n: sc.n, months: sc.months, a: a.all[0], b: b.all[0], abad: a.all[1], bbad: b.all[1] }; });
  }
  function stressHtml(sym, rows) {
    if (!rows.length) return "";
    return "<h3 class='sd-h3'>In the portfolio engine's stress scenarios</h3><div class='sd-scroll'><table class='sd-tbl sd-ck sd-stress'><thead><tr><th>Scenario</th><th class='num'>Book now</th><th class='num'>With " + esc(sym) + "</th><th class='num'>Change</th><th class='num'>Bad case now / with</th></tr></thead><tbody>" +
      rows.map(function (r) { var d = r.b - r.a; return "<tr data-sc='" + esc(r.id) + "'><td>" + esc(r.n) + " <span class='sd-dim'>" + esc(r.months) + " months</span></td><td class='num " + (r.a >= 0 ? "pos" : "neg") + "'>" + pc(r.a) + "</td><td class='num " + (r.b >= 0 ? "pos" : "neg") + "'>" + pc(r.b) + "</td><td class='num " + (Math.abs(d) < 0.0005 ? "" : d > 0 ? "pos" : "neg") + "'>" + (Math.abs(d) < 0.0005 ? "same" : pc(d)) + "</td><td class='num'>" + pc(r.abad) + " / " + pc(r.bbad) + "</td></tr>"; }).join("") +
      "</tbody></table></div><p class='sd-dim'>Middle outcome over each scenario; the bad case is 1 in 10. Shocks and lengths are the portfolio engine's, set from past episodes.</p>";
  }

  /* ------------------------------------------------------------ page */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }, docs = {}, bk = null, bench = null, wk = null, E = win.JHPortfolioEngine;
    function put(id, h) { var e = $(id); if (e) e.innerHTML = h; }
    function safe(k) { try { return win.localStorage.getItem(k); } catch (e) { return null; } }
    function gj(p) { function one(b) { return win.fetch(b + "/" + p + "?t=" + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); } return one("").catch(function () { return one(PX); }); }
    function opt(p) { return gj(p).catch(function () { return null; }); }
    var today = new Date().toISOString().slice(0, 10);
    Promise.all(["data/decision-desk.json", "data/sell-signals.json", "data/crisis-score.json", "data/buy-check.json", "data/earnings.json", "data/econ-calendar.json", "data/tool-verdicts.json", "data/flow-dates.json"].map(opt)).then(function (x) {
      docs = { dd: x[0], sell: x[1], crisis: x[2], bc: x[3], earn: x[4], econ: x[5], tv: x[6], flow: x[7] };
      bk = book(safe(STORE));
      var rs = rows(bk, docs), c = (docs.dd || {}).conclusion || {}, cs = docs.crisis || {};
      put("sd-status", "<b>" + esc(bk.saved ? "Your book: " + bk.name : "Starting list") + "</b> " + (bk.saved ? "saved on the portfolio page." : "Save your own mix on the <a href='/portfolio-engine.html'>portfolio page</a> and this desk follows it.") +
        " Read " + esc(today) + "; sell rules as of " + esc((docs.sell || {}).as_of || "\u2014") + ", decisions " + esc((docs.dd || {}).as_of || "\u2014") + ".");
      put("sd-house", "<div class='sd-tiles'><div class='sd-tile'><span class='lbl'>Stocks today</span><span class='big'>" + esc(c.stance || "\u2014") + "</span><span class='say'>" + esc(c.stance_text || "") + "</span></div>" +
        "<div class='sd-tile'><span class='lbl'>Favor</span><span class='big pos'>" + esc((c.favor || []).map(function (x) { return x.short; }).join(", ") || "nothing") + "</span><span class='say'>graded final decisions</span></div>" +
        "<div class='sd-tile'><span class='lbl'>Hold less</span><span class='big neg'>" + esc((c.avoid || []).map(function (x) { return x.short; }).join(", ") || "nothing") + "</span><span class='say'>graded final decisions</span></div>" +
        "<div class='sd-tile'><span class='lbl'>Crisis score</span><span class='big " + (num(cs.score) && cs.score >= (cs.alarm_at || 999) ? "neg" : "") + "'>" + (num(cs.score) ? cs.score.toFixed(0) : "\u2014") + "</span><span class='say'>" + esc(cs.band || "") + (cs.alarm_at ? ", alarm line " + cs.alarm_at : "") + "</span></div></div>" +
        "<p class='sd-line'>" + esc(c.text || "") + "</p>");
      var a = asks(rs, docs, today);
      put("sd-asks", asksHtml(a));
      var spyRow = ((docs.sell || {}).rows || []).filter(function (r) { return r.t === "SPY"; })[0] || null;
      put("sd-hold", perfHtml(perf(rs, null, spyRow)) + holdHtml(rs, bk));
      var snap = snapOf(rs, docs, today), k = keepSnap(safe(SNAP), snap); try { win.localStorage.setItem(SNAP, k.raw); } catch (e) { }
      var ch = changes(k.prev, snap, (docs.dd || {}).topics);
      put("sd-changes", ch === null ? "<p class='sd-dim'>This is the first visit kept on this device; tomorrow this lists what moved since today.</p>" : ch.length ? "<p class='sd-dim'>Since your last visit on " + esc(day(k.prev.d)) + ":</p><ul class='sd-list'>" + ch.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>" : "<p class='sd-ok'>Nothing moved since your last visit on " + esc(day(k.prev.d)) + ".</p>");
      put("sd-events", eventsHtml(docs, rs, today) + flowDatesHtml(docs.flow, today));
      put("sd-trust", trustHtml(docs.tv));
      var ag = ages(docs, Date.now()), late = ag.filter(function (x) { return x.late; });
      put("sd-ages", agesHtml(ag) + (late.length ? "<p class='sd-dim'>" + esc(late.map(function (x) { return x.n; }).join(", ")) + (late.length > 1 ? " are" : " is") + " more than two days old, so read " + (late.length > 1 ? "them" : "it") + " with care.</p>" : ""));
      d.body.setAttribute("data-sd-ready", "1");
      return Promise.all([gj("data/portfolio-engine.json"), gj("data/portfolio-engine/weekly.json")]);
    }).then(function (p) {
      if (!E) throw new Error("portfolio math not loaded");
      bench = E.Bench(p[0], 4000); wk = p[1];
      var miss = bk.list.filter(function (s) { return !bench.can(s); });
      return Promise.all(miss.map(fit)).then(function () { $("sd-run").disabled = false; put("sd-ckmsg", "Type a symbol and a share of the book, then Check."); d.body.setAttribute("data-sd-check", "1"); });
    }).catch(function (e) { put("sd-ckmsg", "The pre-trade check could not start (" + esc(e.message) + ")."); });

    /* fit a symbol the engine does not carry from its daily prices, the way the portfolio page does */
    function fit(s) {
      if (bench.can(s)) return Promise.resolve(true);
      var y = /^[A-Z0-9]{2,6}USD$/.test(s) && s.length > 5 ? s.slice(0, -3) + "-USD" : s;
      return win.fetch(PX + "/yf-ohlc?symbol=" + encodeURIComponent(y) + "&range=max&interval=1d").then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).then(function (j) {
        var m = {}; ((j && j.bars) || []).forEach(function (b) { var c = b.adjclose != null ? +b.adjclose : +b.close; if (isFinite(b.time) && c > 0) m[new Date(b.time * 1000).toISOString().slice(0, 10)] = c; });
        var bars = Object.keys(m).map(function (k) { return [k, m[k]]; }); if (bars.length < 130) return false;
        var pr = E.describe(s, E.weeklyOf(bars, wk.weeks), wk, bench.cal); if (!pr) return false; bench.P[s] = pr; return true;
      }).catch(function () { return false; });
    }
    function run() {
      var sym = String($("sd-sym").value || "").toUpperCase().replace(/[^A-Z0-9.^=-]/g, "").slice(0, 14), add = Math.max(-100, Math.min(100, parseFloat($("sd-add").value) || 0)) / 100;
      bk.from = $("sd-from").value; if (!sym || !add) { put("sd-ckmsg", "Type a symbol and a share of the book."); return; }
      put("sd-ckmsg", "Working out " + esc(sym) + "\u2026");
      fit(sym).then(function (ok) {
        if (!ok) { put("sd-ckmsg", "No usable price history for " + esc(sym) + "; it needs at least half a year."); return; }
        var w0 = {}; Object.keys(bk.w).forEach(function (s) { if (bench.can(s)) w0[s] = bk.w[s]; });
        var w1 = after(w0, sym, add, bk.from), a = readOf(bench, w0), b = readOf(bench, w1), j = judge(a, b);
        var sr = ((docs.sell || {}).rows || []).filter(function (r) { return r.t === (SELL[sym] || sym); })[0], tp = ((docs.dd || {}).topics || []).filter(function (t) { return t.id === TOPIC[sym]; })[0];
        var scr = (docs.bc || {}).screener || {}, fitw = (scr.top || []).indexOf(sym) >= 0 ? "fits the buy checklist" : (scr.near || []).indexOf(sym) >= 0 ? "one rule away from the buy checklist" : null;
        var extra = [sr ? "Sell rules on " + sym + " today: " + sr.v + (sr.why ? " (" + sr.why + ")" : "") : null, tp ? "Final decision: " + tp.label + ", grade " + tp.grade : null, fitw ? sym + " " + fitw : null].filter(Boolean);
        var sx = []; try { sx = stress(bench, w0, w1); } catch (e) { sx = []; }
        put("sd-ckout", checkHtml(sym, a, b, j, bk) + stressHtml(sym, sx) + (extra.length ? "<ul class='sd-list'>" + extra.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>" : ""));
        put("sd-ckmsg", ""); d.body.setAttribute("data-sd-checked", sym);
      });
    }
    var b = $("sd-run"); if (b) b.addEventListener("click", run);
    var i = $("sd-sym"); if (i) i.addEventListener("keydown", function (e) { if (e.key === "Enter") { e.preventDefault(); run(); } });
  }

  var api = { version: VERSION, mount: mount, perf: perf, perfHtml: perfHtml, stress: stress, stressHtml: stressHtml, ages: ages, agesHtml: agesHtml, book: book, rows: rows, asks: asks, snapOf: snapOf, changes: changes, keepSnap: keepSnap, after: after, judge: judge, holdHtml: holdHtml, asksHtml: asksHtml, eventsHtml: eventsHtml, flowDatesHtml: flowDatesHtml, trustHtml: trustHtml, checkHtml: checkHtml };
  root.JHStartOfDay = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : this);
