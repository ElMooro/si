/* jh-khalid-bases.js 1.0.0 - Khalid's best setup, first section of khalid.html: a long tight base, a breakout with force on heavy volume, a retest of
   the old top that holds.  Every US stock and fund, stock indexes, commodities, currencies and coins, by stage, sortable, the S&P 500 first.
   Reads /data/khalid-bases.json, /data/khalid-bases/charts.json (justhodl-khalid-bases) and /data/khalid-bases/record.json.
   Khalid, 2027-01-02: "This is my best set ups that i want you to look for in khalid engine that looks for best opportunities".
   While the one Copp switch is closed for a name it is shown as a watch with the reason, never as a buy. */
(function (root) {
  "use strict";
  var MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");
  var STAGES = [["held", "Retest held", "Came back to the old top in the last three months and closed over it again: the entry in your setup"], ["testing", "Testing the top", "Broke out, and is back within 10% of the old top or a little under it: not decided yet"],
    ["breakout", "Just broke out", "Left the range with force in the last three months, no retest yet"], ["base", "Still in the base", "Three years or more in the range, and the monthly Bollinger bands among the narrowest quarter of its own last ten years"],
    ["off", "Already taken off", "Far over the old top or long past its retest: not a fresh entry"], ["failed", "Failed", "Closed a month under the middle of the old range within the last year"]];
  var KINDS = [["stock", "Stocks"], ["etf", "Funds"], ["index", "Indexes abroad"], ["commodity", "Commodities"], ["currency", "Currencies"], ["coin", "Coins"]];
  /* key: [heading, first press sorts from the low end?, what it is] */
  var COLS = {
    act: ["Buy or watch", 1, "A buy setup only while the S&P 500, its sector's fund and the stock itself rise in Copp and the dollar doesn't"],
    signs: ["Conviction,<br>your extras", 0, "How many of your seven extras say yes: a finished double bottom, a base of 5 years or more, 3 times the volume, firm in falls, back first, ETF money in, sales growing 10%"],
    far: ["Against the<br>range top", 1, "Last close against the top of the old range. The entry of your setup is close to it"],
    yrs: ["Base", 0, "How long the closes went nowhere before the breakout, or until now"],
    bo: ["Breakout", 0, "Month of the first close over the range, how many of its usual monthly swings it moved, and volume against the year before"],
    held: ["Retests<br>held", 0, "Last month a retest of the old top held, and how many so far"],
    dbl: ["Double<br>bottom", 0, "Two lows within 5% of each other after a fall of 20%, with a rise of 12% between them. Done once it closes over the high between them, and it counts for 26 bars. It raises conviction and never opens a buy the Copp switch keeps shut"],
    bw: ["Band<br>width", 1, "Width of the monthly Bollinger bands at their tightest, as a share of the price, and its rank in the name's own last ten years: 0 = the tightest"],
    firm: ["Share of the<br>market's falls", 1, "Median share of the S&P 500's falls of 7% or more it took in the last six years: 0.5 = half, under 0 = it rose"],
    fast: ["Back before<br>the S&P 500", 0, "In how many of those falls it was back at its old level sooner than the S&P 500"],
    mon: ["ETF money,<br>3 months", 0, "New money into its industry's funds over three months, as a share of what they held, and its rank in the last three years"],
    sales: ["Sales on<br>a year", 0, "Sales of the last four quarters against the four before, as filed"],
    cap: ["Market<br>value", 0, "What the whole company is worth"],
    adv: ["Traded<br>a day", 0, "Dollars traded a day, average of three months. Under $250,000 it is hard to get in and out"],
    copp: ["Copp: S&P 500, sector,<br>itself, dollar", 0, "The four readings of the buy switch. Green helps, red shuts"]
  };
  var S = { doc: null, rec: null, ch: null, st: "held", k: "all", sort: null, low: false, n: 25, q: "" };

  function esc(x) { return String(x == null ? "" : x).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function month(m) { return m ? MON[+m.slice(5, 7) - 1] + " " + m.slice(0, 4) : ""; }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + " " + (+d.slice(8, 10)) + ", " + d.slice(0, 4) : ""; }
  function pct(v, d) { return v == null ? null : (v > 0 ? "+" : v < 0 ? "\u2212" : "") + Math.abs(v).toFixed(d == null ? (Math.abs(v) < 10 ? 1 : 0) : d) + "%"; }
  function usd(v) { if (v == null) return null; var a = Math.abs(v), u = a >= 1e12 ? [1e12, "T"] : a >= 1e9 ? [1e9, "B"] : a >= 1e6 ? [1e6, "M"] : a >= 1e3 ? [1e3, "K"] : [1, ""], x = a / u[0]; return (v < 0 ? "\u2212$" : "$") + (x >= 100 || !u[1] ? x.toFixed(0) : x >= 10 ? x.toFixed(1) : x.toFixed(2)) + u[1]; }
  function tone(v, s, flip) { return s == null ? blank() : "<span class='" + (v === 0 ? "" : (v > 0) !== !!flip ? "kb-up" : "kb-dn") + "'>" + s + "</span>"; }
  function blank(why) { return "<span class='kb-no'" + (why ? " title='" + esc(why) + "'" : "") + ">\u2013</span>"; }
  function num(n, one, more) { return n.toLocaleString("en-US") + " " + (n === 1 ? one : more || one + "s"); }

  function rows(doc) { return doc.rows.map(function (r) { var o = {}; doc.cols.forEach(function (c, i) { o[c] = r[i]; }); return o; }); }
  function fresh(r) { return r.st === "held" || r.st === "breakout"; }
  function act(r) {
    if (r.sp) return "";
    if (r.st === "off") return "<span class='kb-tag'>Not a fresh entry</span>";
    if (r.st === "failed") return "<span class='kb-tag'>Failed " + esc(month(r.fail)) + "</span>";
    if (fresh(r) && r.k !== "stock" && r.k !== "etf") return "<span class='kb-tag fit'>" + (r.st === "held" ? "Retest held" : "Just broke out") + "</span><small>" + (r.k === "coin" ? "a coin: the Copp rules don't cover it" : "a market, not a fund you can buy") + "</small>";
    if (fresh(r) && r.open) return "<span class='kb-tag buy'>" + (r.st === "held" ? "Buy setup: retest held" : "Breakout, retest to come") + "</span>";
    var w = { spx: "S&P 500", sector: "sector", own: "itself", dxy: "dollar", stale: "no reading" };
    var by = (r.by || []).map(function (k) { return w[k] || k; });
    return "<span class='kb-tag watch' title='" + esc(r.why || "") + "'>Watch</span>" + (by.length ? "<small title='" + esc(r.why) + "'>shut by: " + esc(by.join(", ")) + "</small>" : "<small>" + (r.st === "base" ? "waiting for the breakout" : "waiting for the retest to hold") + "</small>");
  }
  function val(r, k) {
    if (k === "act") return fresh(r) && r.open ? 0 : (r.by || []).length + 1;
    if (k === "copp") return (r.spx === "rising") + (r.sector === "rising") + (r.own === "rising") + (r.dxy === "falling");
    if (k === "signs") return r.of ? r.signs + r.of / 100 : null;
    if (k === "dbl") { var z = twin(r); return z ? (z.s === "done" ? 1e6 : 0) + Date.parse(z.day || z.b[0]) / 864e5 : null; }
    return r[k];
  }
  /* the double bottom worth showing: a finished one before a forming one, weeks before months */
  function twoMark(r) { var d = twin(r); if (!d) return ""; return "<small class='" + (d.s === "done" ? "kb-up" : "") + "' title='Two lows, " + esc(low(d.a, d.bar) + " and " + low(d.b, d.bar)) + "'>" + (d.s === "done" ? "double bottom" : "double bottom forming") + "</small>"; }
  function twin(r) { var w = r.dbw, m = r.dbm; if (w) w.bar = "weekly"; if (m) m.bar = "monthly"; return w && w.s === "done" ? w : m && m.s === "done" ? m : w || m || null; }
  function low(x, bar) { return month(x[0]).replace(" ", bar === "weekly" ? " " + (+x[0].slice(8, 10)) + ", " : " ") + " at " + (x[1] >= 1000 ? x[1].toLocaleString("en-US") : x[1]); }
  function light(s, good, what) { return "<i class='kb-l " + (s == null || s === "unknown" || s === "no reading" || s === "too new" ? "" : s === good ? "g" : "r") + "' title='" + esc(what + ": " + (s || "no reading")) + "'></i>"; }
  function cell(r, k) {
    var W = (S.doc && S.doc.why) || {};
    switch (k) {
      case "act": return act(r);
      case "far": return r.far == null ? blank() : tone(r.far, pct(r.far)) + "<small>" + (r.px != null ? price(r) : "") + "</small>";
      case "yrs": return r.yrs == null ? blank() : "<b>" + (r.yrs % 1 ? r.yrs.toFixed(1) : r.yrs) + " years</b><small>" + esc(month(r.b0)) + " to " + esc(month(r.b1)) + "</small>";
      case "bw": return r.bw == null ? blank() : r.bw + "%<small>rank " + r.tight + " of 100</small>";
      case "bo": return !r.bo ? blank("No breakout yet") : "<b>" + esc(month(r.bo)) + (r.run ? " so far" : "") + "</b><small>" + r.force + " swings, " + (r.vol == null ? "no volume figure" : r.vol + "\u00d7 volume") + "</small>";
      case "held": return !r.bo ? blank("No breakout yet") : r.held ? "<b>" + esc(month(r.held)) + "</b><small>" + num(r.nheld, "time") + "</small>" : "<span class='kb-no'>none yet</span>";
      case "dbl": var z = twin(r); return !z ? (r.sp ? blank() : "<span class='kb-no'>none</span>") : "<b class='" + (z.s === "done" ? "kb-up" : "") + "'>" + (z.s === "done" ? "Done " + month(z.day) : "Forming") + "</b><small>" + z.bar + ": " + esc(low(z.a, z.bar)) + "<br>and " + esc(low(z.b, z.bar)) + (z.s === "done" ? "" : ", needs a close over " + z.top) + "</small>";
      case "firm": return r.firm == null ? blank(W.firm) : "<span class='" + (r.firm <= 0.5 ? "kb-up" : r.firm > 1 ? "kb-dn" : "") + "'>" + r.firm.toFixed(2).replace("-", "\u2212") + "</span>" + (r.nf ? "<small>" + num(r.nf, "fall") + "</small>" : "");
      case "fast": return r.fast == null || !r.nf ? blank(W.firm) : "<span class='" + (r.fast > 0.5 ? "kb-up" : "") + "'>" + Math.round(r.fast * r.nf) + " of " + r.nf + "</span>";
      case "mon": return r.mon == null ? blank(r.k === "stock" || r.k === "etf" ? W.mon : "") : tone(r.mon, pct(r.mon)) + "<small title='" + esc(r.fund) + "'>" + (r.monr == null ? "" : "rank " + r.monr + ", ") + esc(String(r.fund).split(", ")[0]) + "</small>";
      case "sales": return r.sales == null ? blank(W.sales) : tone(r.sales, pct(r.sales)) + (r.profit == null ? "" : "<small>" + (r.profit ? "profit" : "loss") + "</small>");
      case "cap": return r.cap == null ? blank(W.cap) : usd(r.cap * 1e6);
      case "adv": return r.adv == null ? blank(W.vol) : (r.adv < 250000 ? "<span class='kb-dn'>" + usd(r.adv) + "</span>" : usd(r.adv));
      case "copp": return r.k === "stock" || r.k === "etf" ? "<span class='kb-ls'>" + light(r.spx, "rising", "S&P 500") + (r.k === "stock" ? light(r.sector, "rising", "Sector fund" + (r.sf ? " " + r.sf : "")) : "") + light(r.own, "rising", r.sp ? "S&P 500" : "The name itself") + light(r.dxy, "falling", "Dollar") + "</span>" : blank("The Copp rules are for stocks and funds");
      case "signs": return !r.of ? blank() : "<b>" + r.signs + "</b> of " + r.of + twoMark(r);
    }
    return blank();
  }
  function price(r) { var c = r.k === "currency" || r.k === "index" ? "" : "$"; return c + (r.px >= 1000 ? r.px.toLocaleString("en-US") : r.px); }

  /* the little monthly chart: volume at the foot, the old range shaded behind the price, its top as a thin line behind the price */
  function spark(c, wide) {
    if (!c) return "";
    var W = wide || 168, H = wide ? 190 : 54, V = wide ? 34 : 11, n = c.c.length, v = c.c.filter(function (x) { return x != null; });
    var hi = Math.max.apply(0, v.concat(100)), lo = Math.min.apply(0, v.concat(c.lo)), lh = Math.log(hi * 1.05), ll = Math.log(Math.max(0.5, lo * 0.93));
    var x = function (i) { return (i + 0.5) * W / n; }, y = function (p) { return 2 + (H - V - 4) * (lh - Math.log(Math.max(p, 0.5))) / (lh - ll); }, d = "", on = 0;
    c.c.forEach(function (p, i) { if (p == null) { on = 0; return; } d += (on ? "L" : "M") + x(i).toFixed(1) + " " + y(p).toFixed(1); on = 1; });
    var bars = (c.v || []).map(function (q, i) { return q ? "<rect x='" + (x(i) - W / n * 0.4).toFixed(1) + "' y='" + (H - q / 99 * (V - 1)).toFixed(1) + "' width='" + Math.max(0.6, W / n * 0.8).toFixed(1) + "' height='" + (q / 99 * (V - 1)).toFixed(1) + "' class='" + (i === c.bo || (c.bo != null && i > c.b1 && i < c.bo) ? "kb-v on" : "kb-v") + "'/>" : ""; }).join("");
    return "<svg class='kb-s' viewBox='0 0 " + W + " " + H + "' width='" + W + "' height='" + H + "' preserveAspectRatio='none' aria-hidden='true'><rect class='kb-r' x='" + (c.b0 * W / n).toFixed(1) + "' y='" + y(100).toFixed(1) + "' width='" + ((c.b1 - c.b0 + 1) * W / n).toFixed(1) + "' height='" + Math.max(1, y(c.lo) - y(100)).toFixed(1) + "'/>" +
      "<path class='kb-t' d='M" + (c.b0 * W / n).toFixed(1) + " " + y(100).toFixed(1) + "H" + W + "'/>" + bars + "<path class='kb-p' d='" + d + "'/></svg>";
  }
  function picked() {
    var v = S.all.filter(function (r) { return (S.st === "all" || r.st === S.st) && (S.k === "all" || r.k === S.k) && (!S.q || (r.t + " " + r.n + " " + (r.ind || "") + " " + (r.se || "")).toLowerCase().indexOf(S.q) >= 0); });
    if (S.sort) v = v.slice().sort(function (a, b) { var x = val(a, S.sort), y = val(b, S.sort); if (x == null || y == null) return (x == null) - (y == null); return (x < y ? -1 : x > y ? 1 : 0) * (S.low ? 1 : -1); });
    return v;
  }
  function link(r) { return r.k === "coin" ? "/chart.html?s=" + encodeURIComponent(r.t + "USD") : "/chart.html?s=" + encodeURIComponent(r.t); }
  function tr(r, cols) {
    var c = S.ch && S.ch[(r.k === "coin" ? "coin:" : "") + r.t], b = r.sp ? "" : spark(c);
    return "<tr data-t='" + esc(r.t) + "' data-href='" + esc(link(r)) + "'" + (r.sp ? " class='kb-sp'" : "") + "><th class='kb-n'><a href='" + esc(link(r)) + "'>" + esc(r.sp ? "S&P 500" : r.k === "stock" || r.k === "etf" || r.k === "coin" ? r.t : r.n) + "</a>" + (r.lead ? "<em>leader</em>" : "") + "<small>" + esc(r.sp ? "the market itself" : r.k === "stock" || r.k === "etf" ? r.n : r.k === "coin" ? "coin" : r.t) + "</small>" + (r.ind && !r.sp ? "<small>" + esc(r.ind) + "</small>" : "") +
      "</th><td class='kb-c'>" + (b || (r.sp ? "" : "<span class='kb-wait'></span>")) + "</td>" + cols.map(function (k) { return "<td data-c='" + k + "'>" + cell(r, k) + "</td>"; }).join("") + "</tr>";
  }
  function table() {
    var cols = Object.keys(COLS).filter(function (k) { return !(S.st === "base" && (k === "bo" || k === "held")); }), v = picked(), show = v.slice(0, S.n), sp = {};
    S.doc.cols.forEach(function (c, i) { sp[c] = S.doc.spx[i]; });
    sp.sp = true;
    $("kb-table").innerHTML = "<table data-jhx-off='1' data-jh-own-order='1'><thead><tr><th class='kb-n' data-k='t'>Name</th><th class='kb-c'>Month by month</th>" + cols.map(function (k) { return "<th data-k='" + k + "' title='" + esc(COLS[k][2]) + "'" + (S.sort === k ? " class='on' aria-sort='" + (S.low ? "ascending" : "descending") + "'" : "") + "><button type='button'>" + COLS[k][0] + "</button></th>"; }).join("") + "</tr></thead><tbody>" +
      [sp].concat(show).map(function (r) { return tr(r, cols); }).join("") + "</tbody></table>";
    $("kb-more").innerHTML = v.length > show.length ? "<button type='button' id='kb-next'>Show " + Math.min(50, v.length - show.length) + " more of " + v.length + "</button>" : v.length ? "" : "<p class='k-empty'>Nothing stands at this stage today.</p>";
    host.dataset.kbRows = show.length;
  }
  function chips() {
    var n = S.doc.counts, sum = function (o) { return Object.keys(o).reduce(function (a, k) { return a + o[k]; }, 0); };
    $("kb-stages").innerHTML = STAGES.map(function (s) { var c = S.k === "all" ? sum(n[s[0]]) : n[s[0]][S.k] || 0; return "<button type='button' data-kb-st='" + s[0] + "' class='" + (S.st === s[0] ? "active" : "") + "' title='" + esc(s[2]) + "'>" + s[1] + " <b>" + c + "</b></button>"; }).join("");
    $("kb-kinds").innerHTML = [["all", "Everything"]].concat(KINDS).map(function (k) { var c = k[0] === "all" ? sum(n[S.st]) : n[S.st][k[0]] || 0; return "<button type='button' data-kb-k='" + k[0] + "' class='" + (S.k === k[0] ? "active" : "") + "'>" + k[1] + " <b>" + c + "</b></button>"; }).join("");
    $("kb-what").textContent = STAGES.filter(function (s) { return s[0] === S.st; })[0][2] + ".";
  }
  function moved() {
    var m = S.doc.moved || [], name = {}; STAGES.forEach(function (s) { name[s[0]] = s[1].toLowerCase(); });
    $("kb-moved").innerHTML = m.length ? "<b>New since the last session:</b> " + m.slice(0, 14).map(function (x) { return "<a href='" + esc(link({ t: x[0], k: x[1] })) + "'>" + esc(x[0]) + "</a> " + esc(name[x[3]]); }).join(", ") + (m.length > 14 ? " and " + (m.length - 14) + " more" : "") + "." : "";
  }
  function gate() {
    var g = S.doc.gate || {};
    $("kb-gate").className = "kb-gate " + (g.open ? "open" : "shut");
    $("kb-gate").innerHTML = "<b>" + (g.open ? "The market's half of the buy switch is open" : "No buys today, every stock and fund is a watch") + "</b><span>" + esc(g.why || "") + "</span>";
  }
  /* ---- the test */
  function sg(v) { return v == null ? blank() : tone(v, (v > 0 ? "+" : v < 0 ? "\u2212" : "") + Math.abs(v).toFixed(1)); }
  function trio(x) { return !x || x.avg12 == null ? "<td>" + blank("Under 15 cases") + "</td><td>" + blank() + "</td>" : "<td>" + pct(x.avg12, 0) + "<small>" + num(x.n, "case") + "</small></td><td>" + sg(x.gap12) + "<small>certainty " + (x.t12 == null ? "\u2013" : Math.abs(x.t12).toFixed(1)) + "</small></td>"; }
  function record() {
    var R = S.rec; if (!R) return;
    var st = R.stages, L = [["inside", "Bought inside the tight base"], ["breakout", "Bought the breakout"], ["first", "Bought the first retest that held"], ["held", "Bought every retest that held"]];
    var three = R.with.filter(function (x) { return x.id === "three"; })[0].first, es = R.cases.filter(function (c) { return c.t === "ESOA" && !c.miss; })[0];
    var h = "<div class='k-section-head'><div><p class='k-eyebrow'>HELD AGAINST HISTORY</p><h2>Does it pay?</h2></div></div>" +
      "<p class='kb-say'>" + (R.verdict || []).map(esc).join(" ") + "</p>" +
      "<div class='kb-scroll'><table data-jhx-off='1' data-jh-own-order='1'><thead><tr><th class='kb-n'>A year after</th><th>To 2010,<br>average</th><th>Points over<br>similar stocks</th><th>Since 2011,<br>average</th><th>Points over<br>similar stocks</th><th>S&amp;P 500,<br>same years</th><th>Worst fall in the<br>year, middle case</th><th>Failed in<br>3 years</th><th>Tripled in 3 years<br>(similar stocks)</th><th>Five times<br>(similar stocks)</th></tr></thead><tbody>" +
      L.map(function (l) { var a = st[l[0]].old, b = st[l[0]].new; return "<tr><th class='kb-n'><b>" + l[1] + "</b></th>" + trio(a) + trio(b) + "<td>" + pct(a.spx12, 0) + " / " + pct(b.spx12, 0) + "</td><td>" + pct(b.dip, 0) + "<small>similar " + pct(b.dip_peer, 0) + "</small></td><td>" + (b.failed == null ? blank() : b.failed.toFixed(0) + "%") + "</td><td>" + (b.x3 == null ? blank() : b.x3.toFixed(0) + "% (" + b.x3_peer.toFixed(0) + "%)") + "</td><td>" + (b.x5 == null ? blank() : b.x5.toFixed(0) + "% (" + b.x5_peer.toFixed(0) + "%)") + "</td></tr>"; }).join("") + "</tbody></table></div>" +
      "<p class='k-note'>Certainty 2 or more would be proof. Similar = the same month, a like amount traded, like swings, a like year behind it. The last four columns are since 2011.</p>";
    h += "<h3>Your rules and your extras, first retest that held</h3><div class='kb-scroll'><table data-jhx-off='1' data-jh-own-order='1'><thead><tr><th class='kb-n'>Only when</th><th>To 2010,<br>average</th><th>Points over<br>similar stocks</th><th>Since 2011,<br>average</th><th>Points over<br>similar stocks</th></tr></thead><tbody>" + R.with.map(function (x) { return "<tr><th class='kb-n'><b>" + esc(x.name) + "</b></th>" + trio(x.first.old) + trio(x.first.new) + "</tr>"; }).join("") + "</tbody></table></div>";
    h += "<h3>In the crises</h3><div class='kb-scroll'><table data-jhx-off='1' data-jh-own-order='1'><thead><tr><th class='kb-n'>Signals given in</th><th>How many</th><th>With all four<br>rules open</th><th>A year later</th><th>Similar<br>stocks</th><th>S&amp;P 500</th><th>Worst fall in the<br>year, middle case</th><th>With a double<br>bottom</th><th>Without<br>one</th></tr></thead><tbody>" + R.crises.map(function (c) { var a = c.all || {}; return "<tr><th class='kb-n'><b>" + esc(c.crisis) + "</b><small>" + (c.stage === "breakout" ? "breakouts" : "held retests") + (c.note ? ", " + esc(c.note) : "") + "</small></th><td>" + (a.n || 0) + "</td><td>" + ((c.open && c.open.n) || 0) + "</td><td>" + (a.avg12 == null ? blank() : tone(a.avg12, pct(a.avg12, 0))) + "</td><td>" + (a.peer12 == null ? blank() : pct(a.peer12, 0)) + "</td><td>" + (a.spx12 == null ? blank() : pct(a.spx12, 0)) + "</td><td>" + (a.dip == null ? blank() : pct(a.dip, 0)) + "</td>" + [c.double, c.single].map(function (q) { return "<td>" + (!q || q.avg12 == null ? blank("Under 5 cases") + (q && q.n ? "<small>" + num(q.n, "case") + "</small>" : "") : tone(q.avg12, pct(q.avg12, 0)) + "<small>" + num(q.n, "case") + "</small>") + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table></div>";
    h += "<h3>Cases you know</h3><div class='kb-scroll'><table data-jhx-off='1' data-jh-own-order='1'><thead><tr><th class='kb-n'>Stock</th><th>Base</th><th>Breakout</th><th>First retest<br>that held</th><th>Rules then</th><th>Double<br>bottom then</th><th>Best close in the<br>3 years after</th><th>Ended</th></tr></thead><tbody>" + R.cases.map(function (c) {
      if (c.miss) return "<tr><th class='kb-n'><b>" + esc(c.t) + "</b><small>" + esc(c.n) + "</small></th><td colspan='7'><span class='kb-no'>Never drew this setup: its base was not flat or its breakout had no volume</span></td></tr>";
      var f = c.held[0], w = { spx: "S&P 500", sector: "sector", own: "itself", dxy: "dollar" }, s = f ? f.shut : c.bo.shut;
      return "<tr><th class='kb-n'><b>" + esc(c.t) + "</b><small>" + esc(c.n) + "</small></th><td>" + c.yrs + " years<small>top $" + c.top + "</small></td><td><b>" + month(c.bo.m) + "</b><small>$" + c.bo.px + "</small></td><td>" + (f ? "<b>" + month(f.m) + "</b><small>$" + f.px + "</small>" : blank("No retest held")) + "</td><td>" + (s.length ? "shut by " + esc(s.map(function (k) { return w[k]; }).join(", ")) : "<span class='kb-up'>all open</span>") + "</td><td>" + ((f || c.bo).double ? "<span class='kb-up'>done</span>" : "<span class='kb-no'>none</span>") + "</td><td>" + (f || c.bo).best + "\u00d7</td><td>" + (c.fail ? "failed " + month(c.fail) : "<span class='kb-up'>didn't fail</span>") + "</td></tr>";
    }).join("") + "</tbody></table></div><p class='k-note'>Prices in today's share count. " + esc(R.stocks.toLocaleString("en-US")) + " US stocks since " + esc(R.first.slice(0, 4)) + ", " + esc(R.gone.toLocaleString("en-US")) + " of them gone. Known winners are here to check the finder, not to prove it.</p>";
    $("kb-test").innerHTML = h;
  }
  function how() {
    var r = S.doc.rules;
    $("kb-how").innerHTML = "<summary>How a name gets here</summary><ul><li><b>Base:</b> 3 to 10 years in which the monthly closes went nowhere for their own usual swings, highest close at most " + r.ratio + " times the lowest.</li><li><b>Tight:</b> the monthly Bollinger bands (20, 2) among the narrowest quarter of its own last ten years.</li><li><b>Breakout:</b> a month of " + r.force + " usual swings or more on " + r.vol + " times the usual volume or more, and a close over the range.</li><li><b>Retest:</b> back within 10% of the old top; it holds when a month closes over the top and over the month before.</li><li><b>Failed:</b> a month closed under the middle of the old range.</li><li><b>Left out:</b> under $" + (S.doc.floor / 1000) + ",000 traded a day, takeover bids, funds that multiply or bet against.</li></ul><p class='k-note'>" + S.doc.sources.map(function (s) { return esc(s.name) + ": " + esc(s.note) + "."; }).join(" ") + "</p>";
  }

  var host = null;
  function $(id) { return document.getElementById(id); }
  function get(u) { return fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw Error(r.status); return r.json(); }); }
  function build() {
    host.innerHTML = "<div class='k-section-head'><div><p class='k-eyebrow'>KHALID'S BEST SETUP</p><h2>Long tight base, strong breakout, a retest that holds</h2></div><span class='kb-asof' id='kb-asof'></span></div><div class='kb-gate' id='kb-gate'></div><div class='k-segments kb-seg' id='kb-stages' aria-label='Stage'></div><p class='kb-what' id='kb-what'></p><div class='kb-tools'><div class='k-segments kb-seg kb-small' id='kb-kinds' aria-label='Market'></div><label class='k-search'><span>FIND</span><input id='kb-q' type='search' autocomplete='off' placeholder='Ticker, name or industry'></label></div><p class='kb-moved' id='kb-moved'></p><div class='kb-scroll kb-main' id='kb-table'></div><div id='kb-more'></div><details class='kb-how' id='kb-how'></details>";
    host.addEventListener("click", function (e) {
      var q = function (s) { return e.target.closest(s); }, b;
      if ((b = q("[data-kb-st]"))) { S.st = b.dataset.kbSt; S.n = 25; S.sort = null; note(); chips(); table(); return; }
      if ((b = q("[data-kb-k]"))) { S.k = b.dataset.kbK; S.n = 25; chips(); table(); return; }
      if (q("#kb-next")) { S.n += 50; table(); return; }
      if ((b = q("#kb-table th[data-k]")) && b.dataset.k !== "t") { var k = b.dataset.k; if (S.sort === k) S.low = !S.low; else { S.sort = k; S.low = !!COLS[k][1]; } table(); return; }
      if ((b = q("#kb-table tr[data-href]")) && !q("a") && !String(root.getSelection ? root.getSelection() : "")) root.location.href = b.dataset.href;
    });
    $("kb-q").addEventListener("input", function () { S.q = this.value.trim().toLowerCase(); S.n = 25; table(); });
  }
  function note() { if (root.history && root.history.replaceState) root.history.replaceState(null, "", "#bases/" + S.st); }
  function hash() { var h = (root.location.hash || "").replace("#", "").split("/"); if (h[0] === "bases" && STAGES.some(function (s) { return s[0] === h[1]; })) S.st = h[1]; return h[0]; }
  function load() {
    host = $("k-bases-host"); if (!host) return;
    var h = hash(); $("bases").hidden = !(h === "" || h === "bases" || h === "kb-test");
    get("/data/khalid-bases.json").then(function (d) {
      S.doc = d; S.all = rows(d); build();
      if (!/^#bases\//.test(root.location.hash || "") && !S.all.some(function (r) { return r.st === "held"; })) S.st = "testing";
      $("kb-asof").textContent = "Closes of " + day(d.as_of); gate(); chips(); moved(); table(); how(); host.dataset.kbReady = "1";
      get("/data/khalid-bases/charts.json").then(function (c) { S.ch = c; table(); host.dataset.kbCharts = "1"; }).catch(function () { host.dataset.kbCharts = "0"; });
      get("/data/khalid-bases/record.json").then(function (r) { S.rec = r; record(); host.dataset.kbRecord = "1"; if (hash() === "kb-test") $("kb-test").scrollIntoView(); }).catch(function () { host.dataset.kbRecord = "0"; });
    }).catch(function () { host.innerHTML = "<div class='k-error'><b>NOT LOADED</b><p>The list of today's setups didn't arrive. Reload the page in a minute.</p></div>"; host.dataset.kbReady = "0"; });
    root.addEventListener("hashchange", function () { var was = S.st; if (hash() === "bases" && S.doc && was !== S.st) { chips(); table(); } if (hash() === "kb-test") $("kb-test").scrollIntoView(); });
  }
  var api = { spark: spark, rows: rows, act: act, cell: cell, val: val, state: S, pct: pct, usd: usd, month: month };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  else { root.JHKhalidBases = api; if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", load); else load(); }
}(typeof window !== "undefined" ? window : globalThis));
