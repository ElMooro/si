/* jh-crypto-strategies.js 1.0.0 - crypto-strategies.html: data/crypto-strategies.json + /curves.json from justhodl-crypto-strategies. Khalid,
   2026-12-31, crypto tools; 2026-12-17: "Im more focused on biggest gains smallest risk in all asset classes". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg;
  var V = { more: ["g", "More gain, smaller fall", "In both periods it earned at least as much as holding and its worst fall was smaller"], calmer: ["g", "Smaller fall", "In both periods it earned more for each point of its worst fall, but not always more money"], mixed: ["y", "Helped in one period", "It beat holding on gain for the fall in one period, not in both"], no: ["r", "No help", "It did not beat holding in either period"], new: ["", "Too short", "Too few years to judge"] };
  var WAY = { trend: "Trend", momentum: "Momentum", size: "Sizing", value: "Value", calendar: "Calendar", mood: "Mood", money: "Money" };
  function g1(s) { return s && s.gain_per_fall != null ? s.gain_per_fall.toFixed(2) : "–"; }
  function where(w) { return w >= 0.95 ? "<span class='jc-chip g'>In</span>" : w <= 0.02 ? "<span class='jc-chip r'>Out</span>" : "<span class='jc-chip y'>" + Math.round(w * 100) + "% in</span>"; }
  function chip(r) { var v = V[r.verdict] || V.new; return "<span class='jc-chip " + v[0] + "' data-tip='" + v[2] + "'>" + v[1] + "</span>" + (r.sure ? " <span class='jc-chip g' data-tip='In both periods fewer than 5 in 100 random timings did as well'>Passes luck test</span>" : ""); }
  function two(s) { return s ? sg(s.ann, 0) + " <small>/ " + pct(s.worst, 0) + "</small>" : "<span class='mut'>–</span>"; }

  function ruleRows(doc) {
    var top = [], b = doc.bench && doc.bench.spy; if (b) top.push({ _c: "bench", name: "S&P 500 with dividends", early: b.early, late: b.late, whole: b.whole });
    top.push({ _c: "base", name: "Bitcoin, just held", early: doc.hold.early, late: doc.hold.late, whole: doc.hold.whole, id: "hold" });
    return { top: top, rows: doc.rules };
  }
  function ruleCols() {
    return [
      { k: "name", h: "Rule", l: 1, f: function (r) { return r.what ? "<span data-tip='" + esc(r.what + (r.note ? " " + r.note : "")) + "'>" + esc(r.name) + "</span>" : esc(r.name); } },
      { k: "now", h: "Today", s: function (r) { return r.now && r.now.w; }, f: function (r) { return r.now && r.group !== "base" && !r._c ? where(r.now.w) : ""; } },
      { k: "since", h: "Since", s: function (r) { return r.now && r.now.since; }, f: function (r) { return r.now && !r._c ? K.dt(r.now.since) : ""; } },
      { k: "v", h: "Against holding", l: 1, f: function (r) { return r._c ? "" : chip(r); } },
      { k: "l", h: "Recent: a year<br>/ worst fall", s: function (r) { return r.late && r.late.ann; }, f: function (r) { return two(r.late); } },
      { k: "lg", h: "Recent: gain<br>per fall", tip: "Gain a year divided by the worst fall: higher is better", s: function (r) { return r.late && r.late.gain_per_fall; }, f: function (r) { return g1(r.late); } },
      { k: "e", h: "Early: a year<br>/ worst fall", s: function (r) { return r.early && r.early.ann; }, f: function (r) { return two(r.early); } },
      { k: "eg", h: "Early: gain<br>per fall", s: function (r) { return r.early && r.early.gain_per_fall; }, f: function (r) { return g1(r.early); } },
      { k: "p", h: "Chance it<br>was luck", tip: "Share of 400 random timings that did as well, recent period", s: function (r) { return r.late && r.late.p != null ? -r.late.p : null; }, f: function (r) { return r.late && r.late.p != null ? pct(r.late.p, 0) : ""; } },
      { k: "in", h: "Time<br>in", s: function (r) { return r.whole && r.whole["in"]; }, f: function (r) { return r.whole && r.whole["in"] != null && !r._c ? pct(r.whole["in"], 0) : ""; } },
      { k: "t", h: "Trades<br>a year", s: function (r) { return r.whole && r.whole.trades; }, f: function (r) { return r.whole && r.whole.trades != null && !r._c ? (r.whole.trades < 1 ? "under 1" : Math.round(r.whole.trades)) : ""; } }
    ];
  }
  function read(doc) {
    var v = doc.vote, s = doc.rules.filter(function (r) { return r.sure; }), h = doc.hold.late, p = doc.picks, w = v.trend_in === 0 ? "None of the " + v.trend_n + " trend rules is in Bitcoin today." : v.trend_in === v.trend_n ? "All " + v.trend_n + " trend rules are in Bitcoin today." : v.trend_in + " of the " + v.trend_n + " trend rules are in Bitcoin today.";
    var li = [];
    if (s.length) li.push("<b>What held up:</b> " + s.map(function (r) { return esc(r.name.toLowerCase()) + " (" + (r.now.w > .5 ? "in" : "out") + ")"; }).join(", ") + ". These beat holding in both periods by more than luck would.");
    li.push("<b>What to expect:</b> just holding Bitcoin since 2018 made " + pct(h.ann, 0) + " a year with a fall of " + pct(-h.worst, 0) + " on the way.");
    if (p && p.lost_since_listing) li.push("<b>Other coins:</b> " + p.lost_since_listing.lost + " of " + p.lost_since_listing.n + " coins are worth less than on the day they were listed. No way of picking them beat Bitcoin in both periods.".replace("No way", p.rules.some(function (r) { return r.beats_btc !== "no"; }) ? "Few ways" : "No way"));
    return "<b>" + w + "</b><ul>" + li.map(function (x) { return "<li>" + x + "</li>"; }).join("") + "</ul>";
  }
  function yearsHtml(doc, id) {
    var r = id === "hold" ? null : doc.rules.filter(function (x) { return x.id === id; })[0], b = doc.bench.spy, ys = Object.keys(doc.hold.years).sort().reverse();
    function row(n, y, c) { return "<tr><th class='l' scope='row'>" + esc(n) + "</th>" + ys.map(function (q) { return "<td style='" + K.heat(y && y[q], c) + "'>" + pct(y && y[q], 0) + "</td>"; }).join("") + "</tr>"; }
    return "<table class='jc-heat' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'></th>" + ys.map(function (y, i) { return "<th>" + y + (i ? "" : " so far") + "</th>"; }).join("") + "</tr></thead><tbody>" + (b ? row("S&P 500", b.years, .4) : "") + row("Bitcoin held", doc.hold.years, 1.2) + (r ? row(r.name, r.years, 1.2) : "") + "</tbody></table>";
  }
  function spreadRows(doc) { var s = doc.picks.spread, nm = {}; doc.rules.forEach(function (r) { nm[r.id] = r; }); return Object.keys(s.rules).map(function (k) { var x = s.rules[k]; return { name: nm[k] ? nm[k].name : k, what: nm[k] && nm[k].what, n: x.n, less: x.less_fall / x.n, more: x.more_gain / x.n, ann: x.ann, hold: x.hold, worst: x.worst }; }); }
  function mixName(m) { var w = m.w, b = Math.round((w.b || 0) * 1000) / 10; if (m.id === "s0") return "S&P 500 alone"; if (m.id === "gold20") return "20% gold"; return b + "% Bitcoin" + (w.g ? " and " + Math.round(w.g * 100) + "% gold" : "") + (m.trend ? ", only above its 200-day average" : ""); }

  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }; K.start(win);
    Promise.all([K.get(win, "/data/crypto-strategies.json"), K.get(win, "/data/crypto-strategies/curves.json")]).then(function (z) {
      var doc = z[0], cur = z[1], R = ruleRows(doc), sel = (doc.sure && doc.sure.filter(function (k) { return k !== "halving"; })[0]) || doc.rules[0].id, byId = {}; doc.rules.forEach(function (r) { byId[r.id] = r; });
      $("x-status").textContent = "Prices through " + K.dt(doc.as_of) + " · built " + String(doc.generated_at).slice(0, 16).replace("T", " ") + " UTC";
      $("x-read").innerHTML = read(doc);
      var i = doc.inputs || {}, t200 = byId.ma200;
      $("x-tiles").innerHTML = K.tiles([
        ["Bitcoin", K.price(doc.price), "at the last close"], ["Trend rules in", doc.vote.trend_in + " of " + doc.vote.trend_n, doc.vote.word === "in" ? "most say hold" : "most say stay out"],
        ["200-day average", t200 && t200.now.w ? "Above" : "Below", t200 ? "since " + K.dt(t200.now.since) : ""], ["Price to what holders paid", i.mvrv ? i.mvrv.toFixed(2) + "x" : "–", "under 1 has been cheap, over 3.5 dear"],
        ["Fear and greed", i.fear_greed == null ? "–" : i.fear_greed, "0 is fear, 100 is greed"], ["Cost to stay long", pct(i.funding, 0), "a year, what futures traders pay"]]);
      /* the rules */
      var cols = ruleCols(), coin = "BTC", T;
      function other(a) {
        var o = doc.other[a], hold = o.rules.hold; hold = { _c: "base", name: (doc.names[a] || a) + ", just held", whole: hold.whole, late: hold.late };
        var rows = Object.keys(o.rules).filter(function (k) { return k !== "hold"; }).map(function (k) { var q = o.rules[k], n = byId[k] || { name: k }; return { id: k, name: n.name, what: n.what, now: { w: q.w, since: q.since }, verdict: q.verdict, whole: q.whole, late: q.late }; });
        rows.sort(function (p, q) { return (q.whole.gain_per_fall || -9) - (p.whole.gain_per_fall || -9); });
        var c2 = [cols[0], cols[1], cols[2], cols[3], { k: "w", h: "Since " + o.from.slice(0, 4) + ": a year<br>/ worst fall", s: function (r) { return r.whole && r.whole.ann; }, f: function (r) { return two(r.whole); } }, { k: "wg", h: "Gain<br>per fall", s: function (r) { return r.whole && r.whole.gain_per_fall; }, f: function (r) { return g1(r.whole); } }, { k: "l", h: "Later half: a year<br>/ worst fall", s: function (r) { return r.late && r.late.ann; }, f: function (r) { return two(r.late); } }];
        var top = [hold]; if (R.top[0]._c === "bench") top.unshift({ _c: "bench", name: "S&P 500 with dividends, since 2011", whole: R.top[0].whole, late: R.top[0].late });
        var el = $("x-rules").cloneNode(false); $("x-rules").replaceWith(el); K.table(el, c2, rows, { top: top, id: "x-rules-t" });
        $("x-rules-n").textContent = "The rules were not chosen for this coin. Both halves of its own history are judged apart, split on " + K.dt(o.split) + ".";
      }
      function btc() {
        var el = $("x-rules").cloneNode(false); $("x-rules").replaceWith(el);
        T = K.table(el, cols, R.rows, { top: R.top, id: "x-rules-t", pick: choose, after: mark });
        $("x-rules-n").textContent = doc.tested + " rules were tried. With that many, about one would look good by luck alone, so trust the ones that pass the luck test, and trust the halving calendar least: it rests on four events. Fear and greed starts in 2018 and borrowing costs in 2020, so their early periods are later and short.";
      }
      function mark(el) { el.querySelectorAll("tr[data-id]").forEach(function (r) { r.classList.toggle("on", r.getAttribute("data-id") === sel); }); }
      var cs = ["BTC"].concat(Object.keys(doc.other || {}));
      $("x-coin").innerHTML = cs.map(function (c) { return "<button data-c='" + c + "'" + (c === "BTC" ? " class='on'" : "") + ">" + esc(doc.names[c] || c) + "</button>"; }).join("");
      $("x-coin").onclick = function (e) { var b = e.target.closest("[data-c]"); if (!b) return; coin = b.dataset.c; $("x-coin").querySelectorAll("button").forEach(function (q) { q.classList.toggle("on", q === b); }); if (coin === "BTC") btc(); else other(coin); };
      btc();
      /* the chart */
      var sl = $("x-pick"); sl.innerHTML = doc.rules.map(function (r) { return "<option value='" + r.id + "'>" + esc(r.name) + "</option>"; }).join("");
      function ser(k, n, c, w, sh) { var q = cur.rules[k]; return { id: k, name: n, short: sh, color: c, d: q.d, v: q.v, w: w }; }
      var ch;
      function draw() {
        var a = [ser(sel, byId[sel].name, K.COL.rule, 2.4, "this rule"), ser("hold", "Bitcoin held", K.COL.btc, 1.8, "held")]; if (cur.rules.spy) a.push(ser("spy", "S&P 500", K.COL.spy, 1.8));
        var from = a[0].d[0]; a = a.map(function (s) { var i = 0; while (i < s.d.length && s.d[i] < from) i++; return Object.assign({}, s, { d: s.d.slice(i), v: s.v.slice(i) }); });
        if (ch) ch.set({ series: a }); else ch = K.line($("x-chart"), { series: a, log: true, rebase: true, fall: true, levelName: "Growth", fmt: function (v) { return "$" + (v >= 1000 ? K.big(v, false) : v >= 100 ? v.toFixed(0) : v.toFixed(2)); }, label: "What one dollar became" });
        $("x-years").innerHTML = yearsHtml(doc, sel); sl.value = sel;
      }
      function choose(k) { if (!byId[k]) return; sel = k; if (coin === "BTC") mark($("x-rules")); draw(); var s = $("s-grow"); if (s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
      sl.onchange = function () { sel = sl.value; if (coin === "BTC") mark($("x-rules")); draw(); }; draw();
      /* other coins */
      var sp = doc.picks.spread, sr = spreadRows(doc);
      K.table($("x-spread"), [
        { k: "n", h: "Rule", l: 1, f: function (r) { return "<span" + (r.what ? " data-tip='" + esc(r.what) + "'" : "") + ">" + esc(r.name) + "</span>"; } },
        { k: "m", h: "Coins where it<br>earned more", s: function (r) { return r.more; }, f: function (r) { return r.more == null ? "" : pct(r.more, 0); } }, { k: "f", h: "Coins where it<br>fell less", s: function (r) { return r.less; }, f: function (r) { return r.less == null ? "" : pct(r.less, 0); } },
        { k: "a", h: "Middle coin,<br>a year", s: function (r) { return r.ann; }, f: function (r) { return sg(r.ann, 0); } }, { k: "w", h: "Middle coin,<br>worst fall", s: function (r) { return r.worst; }, f: function (r) { return pct(r.worst, 0); } }],
        sr, { sort: "m", id: "x-spread-t", top: [{ _c: "base", name: "Just held, " + sp.n + " coins", ann: sr[0] && sr[0].hold }] });
      /* picking */
      var p = doc.picks, ls = p.lost_since_listing, best = p.rules.filter(function (r) { return r.id !== "field"; })[0], hot = p.rules.filter(function (r) { return r.id === "mom28"; })[0];
      $("x-picks-r").innerHTML = "<b>Of " + ls.n + " coins listed for over a year, " + ls.lost + " are worth less than when they were listed, and the middle one lost " + pct(-ls.middle, 0) + ".</b> Buying the month's biggest gainers lost " + pct(-hot.plain.late.ann, 0) + " a year since 2023. The least bad way was " + esc(best.name.toLowerCase()) + ", " + pct(best.plain.late.ann, 0) + " a year, against " + pct(p.btc.late.ann, 0) + " for Bitcoin.";
      var none = p.rules.every(function (r) { return r.beats_btc === "no"; });
      K.table($("x-picks"), [
        { k: "n", h: "Ten coins, chosen by", l: 1, f: function (r) { return "<span" + (r.what ? " data-tip='" + esc(r.what) + "'" : "") + ">" + esc(r.name) + "</span>"; } },
        { k: "l", h: "Since 2023: a year<br>/ worst fall", s: function (r) { return r.plain.late.ann; }, f: function (r) { return two(r.plain.late); } }, { k: "e", h: "2020 to 2022: a year<br>/ worst fall", s: function (r) { return r.plain.early.ann; }, f: function (r) { return two(r.plain.early); } },
        { k: "bl", h: "With the brake,<br>since 2023", tip: "The brake: in dollars while Bitcoin is under its 200-day average", s: function (r) { return r.brake && r.brake.late.ann; }, f: function (r) { return r.brake ? two(r.brake.late) : ""; } }, { k: "be", h: "With the brake,<br>2020 to 2022", s: function (r) { return r.brake && r.brake.early.ann; }, f: function (r) { return r.brake ? two(r.brake.early) : ""; } },
        { k: "b", h: "Beat Bitcoin in<br>both periods?", l: 1, f: function (r) { return r.beats_btc ? "<span class='jc-chip " + (r.beats_btc === "no" ? "r" : "g") + "'>" + (r.beats_btc === "no" ? "No" : "Yes, " + r.beats_btc) + "</span>" : ""; } },
        { k: "t", h: "Its picks today", w: 1, f: function (r) { var q = p.today[r.id]; return q ? q.map(function (x) { return "<span data-tip='4 weeks " + pct(x[1], 0, true) + ", 3 months " + pct(x[2], 0, true) + "'>" + esc(x[0].replace(/#\d+$/, "")) + "</span>"; }).join(" ") : ""; } }],
        p.rules, { top: [{ _c: "base", name: "Bitcoin, just held", plain: p.btc }], id: "x-picks-t" });
      if (none) $("x-picks").insertAdjacentHTML("afterend", "<p class='jc-note'>None of the twelve is a reason to buy. The names in the last column are shown so you can see what each way would hold, not as picks." + (p.brake_on ? " With the brake, every one of them would be in dollars today." : "") + "</p>");
      var ps = $("x-ppick"); ps.innerHTML = p.rules.map(function (r) { return "<option value='" + r.id + "'>" + esc(r.name) + "</option>"; }).join(""); ps.value = "mom28"; var pc;
      function pdraw() { var k = ps.value, a = [["btc", "Bitcoin held", K.COL.btc, "Bitcoin"], [k, "These coins", K.COL.pink, "coins"], [k + "+", "These coins with the brake", K.COL.eth, "with brake"]].map(function (q) { var s = cur.picks[q[0]]; return { id: q[0], name: q[1], color: q[2], short: q[3], d: s.d, v: s.v }; }); if (pc) pc.set({ series: a }); else pc = K.line($("x-pchart"), { series: a, log: true, rebase: true, fall: true, levelName: "Growth", ranges: ["1Y", "3Y", "All"], fmt: function (v) { return "$" + (v >= 100 ? v.toFixed(0) : v >= .1 ? v.toFixed(2) : v.toPrecision(1)); } }); }
      ps.onchange = pdraw; pdraw();
      /* mixes */
      var mx = doc.mixes.filter(function (m) { return m.id !== "s0"; }), m0 = doc.mixes.filter(function (m) { return m.id === "s0"; })[0];
      if (m0) {
        m0._c = "bench";
        K.table($("x-mix"), [{ k: "n", h: "Mix", l: 1, f: function (m) { return esc(mixName(m)); } }, { k: "l", h: "Since 2018: a year<br>/ worst fall", s: function (m) { return m.late.ann; }, f: function (m) { return two(m.late); } }, { k: "g", h: "Since 2018:<br>gain per fall", s: function (m) { return m.late.gain_per_fall; }, f: function (m) { return g1(m.late); } },
          { k: "v", h: "Swings<br>a year", s: function (m) { return -m.late.vol; }, f: function (m) { return pct(m.late.vol, 0); } }, { k: "e", h: "2011 to 2017: a year<br>/ worst fall", s: function (m) { return m.early.ann; }, f: function (m) { return two(m.early); } }, { k: "eg", h: "2011 to 2017:<br>gain per fall", s: function (m) { return m.early.gain_per_fall; }, f: function (m) { return g1(m.early); } }], mx, { top: [m0], sort: "g", id: "x-mix-t" });
        var by = {}; doc.mixes.forEach(function (m) { by[m.id] = m; });
        $("x-mix-n").innerHTML = "<b>In plain words:</b> 5% in Bitcoin took the S&P 500 from " + pct(m0.late.ann, 1) + " to " + pct(by.s5.late.ann, 1) + " a year since 2018 with a worst fall of " + pct(-by.s5.late.worst, 0) + " against " + pct(-m0.late.worst, 0) + ". At 30% the worst fall grows to " + pct(-by.s30.late.worst, 0) + ". Bitcoin's huge early gains won't come back, so read the years since 2018.";
      }
      $("x-method").innerHTML = "A rule's position is set at a day's close from what was known then and earns the next day's move. Money that is out earns Treasury bills. Each change costs 0.50% to 2017 and 0.25% since. Luck: the same positions are slid round the calendar 400 times, and the figure is the share that did as well. Coins: the " + p.coins + " coins Binance ever listed against the dollar since 2017, " + p.gone + " of them gone since; every four weeks the ten best of the 100 most traded are bought, on four start days side by side. Taxes are not counted. " + esc(doc.credit) + " <a href='/proven-tools.html'>What proven means here</a>.".replace(" <a href='/proven-tools.html'>What proven means here</a>.", "");
      d.body.setAttribute("data-cst-ready", "1");
      if (win.location.hash) { var h = d.getElementById(win.location.hash.slice(1)); if (h) h.scrollIntoView(); }
    }).catch(function (e) { d.body.setAttribute("data-cst-ready", "error"); $("x-status").textContent = "Could not read the strategies (" + (e && e.message || e) + ")."; $("x-read").textContent = "The file did not load. It is written once a day; try again in a minute."; if (win.console) win.console.error(e); });
  }
  var api = { mount: mount, read: read, ruleRows: ruleRows, spreadRows: spreadRows, mixName: mixName, yearsHtml: yearsHtml, where: where };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHCryptoStrategies = api;
})(typeof window !== "undefined" ? window : globalThis);
