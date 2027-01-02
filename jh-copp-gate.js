/* jh-copp-gate.js 1.0.0 (2027-01-02) jh-reskin-skip - Khalid's buy rule on every page that names stocks or funds to buy.
 * "Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp", the same for the stock's sector
 * fund and the stock itself, and "never suggest buying a stock or etf whdn Dxy rising in Coppock". The reading is data/copp-gate.json +
 * data/copp-gate/names.json (justhodl-copp-gate, every morning); this file is the page half of aws/shared/copp_gate.py and answers the same.
 * It draws one line under the title, three small marks beside each ticker (S&P 500, sector, the name itself), and turns a buy word left on the page
 * for a closed name into "Watch". The marks are painted in the ticker's own cell, never over a chart. No reading, or an old one = closed. */
(function (root) {
  "use strict";
  var PAGES = /^\/(pick-models|asset-picker|best-trades|best-ideas|katlin|fortress|buy-check|buy-screener|opportunity-finder|opportunities|investor-styles|leaders|theme-heat|whats-hot|ways-in|portfolio-builder|strategist|decisions|regime-board|regime|risk-reward|risk-sizer|fallen-giants|boom-signs|boom-board|boom-radar|bottom|bottom-signals|capitulation-desk|wyckoff-desk|wyckoff|momentum|deep-value|compounders|compound-signals|conviction|allocator|master-allocator|desk-allocator|sizing|alpha-atlas|early-signals|top-signals|trading-signals|signals|signal-board|pead-signals|squeeze|squeeze-fuel|microcap-float-squeeze|insider-buys|buyback-scanner|stock-buying|finviz-signals|alerts|calls|brief|ai|ai-interpret|ai-rerating|asset-compass|compass|combined-score|nobrainers|baggers|bottleneck|bottleneck-boom|scarcity-radar|supply-inflection|capture-gap|event-desk|merger-arb|spinoff-desk|index-recon|floor|industry-rotation|rotation-chains|rotation-dashboard|sector-emergence|pairs-arb|stat-arb|sell|start-of-day|today|attention|season|explosive|smart-money-footprints|accumulation|accum-composite|strong|value-bands|gf-value|dividend-growth|earnings-growth|ticker|why|quantum-desk|options-confluence|spx-beaters)(\.html)?$/;
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], UP = "#6fb1ff", DOWN = "#ff7a3d", NONE = "#7d8592";
  var WORDS = /^(ALL|NOW|ON|LOW|IT|KEY|SO|ARE|CAN|HAS|BE|A|C|D|F|V|T|MA|BILL|CASH|OPEN|FAST|REAL|GOOD|COST|PE|EPS|ETF|ROE|FCF|PEG|USD|EUR|GDP|CPI|AI|YES|NO|BUY|SELL|HOLD|WATCH|TOP|NEW|HIGH|DAY|DATE|RANK|NAME|SIZE|RISK|FLOW|BEST|PLAY|NEXT|GO|UP|OUT|ONE|TWO|SEE|FOR|YOU|ANY|MAIN|TECH|CARE|LIFE|FUND|GAIN|LOSS|STEP|PAY|HE|WELL|FREE|OPEN|TRUE|LOVE|LINK|CORE|BOOM|BUST|PUMP|DUMP|EDGE|SAFE|FULL|FIVE|BOND|GOLD|OIL|GAS)$/;
  var BUYS = /^[^A-Za-z]*(strong buy|buy now|buy|lean buy|ready to buy|accumulate|actionable|go long)[^A-Za-z]*$/i, FACT = /analyst|street|consensus|insider|congress|rating|wall|retail|13f|filing|bought|who|trade type|transaction/i;
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + " " + +d.slice(8, 10) + ", " + d.slice(0, 4) : ""; }
  function key(t) { t = String(t || "").trim().toUpperCase().replace(/^\$/, ""); if (t.indexOf(":") >= 0) t = t.split(":").pop(); return t.length > 2 && /[-.][A-Z]$/.test(t) ? t.replace("-", ".") : t; }
  function Gate(head, names, now) {
    var h = head || {}, m = h.market || {}; this.head = h; this.rows = (names || {}).rows || {}; this.spx = m.spx || {}; this.dxy = m.dxy || {}; this.sec = {};
    (h.sectors || []).forEach(function (r) { this.sec[r.t] = r; }, this);
    this.stale = !h.good_until || new Date(now || Date.now()).toISOString().slice(0, 16) > h.good_until.slice(0, 16);
  }
  Gate.prototype.find = function (t) { var k = key(t); return this.rows[k] || this.rows[k.replace(".", "-")] || this.rows[k.replace(".", "")] || null; };
  /* the same answer as copp_gate.Gate.of */
  Gate.prototype.of = function (t, kind) {
    var idx = /^\^(GSPC|SPX|NDX|DJI|IXIC|RUT)$/.test(key(t)) || key(t) === "SPX", r = idx ? ["f", null, this.spx.s, this.spx.since] : this.find(t);
    if (!r && (kind === "outside" || /(-USDT?|=[FX])$|^\^/.test(key(t)) || /^(BTC|ETH|SOL|XRP|DOGE|ADA)(USDT?)?$/.test(key(t)))) return { t: t, k: "outside", open: true, by: [], why: "" };
    var k = r ? { s: "stock", f: "fund", o: "other", c: "cash" }[r[0]] : "stock", by = [], say = [], s = r && r[1] ? this.sec[r[1]] || {} : null;
    if (k === "cash") return { t: t, k: k, open: true, by: [], why: "" };
    if (this.stale) { by.push("stale"); say.push("the Copp reading is missing or too old"); } else {
      if (k !== "other" && this.spx.s !== "r") { by.push("spx"); say.push(this.spx.s ? "the S&P 500's Copp is falling since " + day(this.spx.since) : "the S&P 500 has no Copp reading"); }
      if (this.dxy.s !== "f") { by.push("dxy"); say.push(this.dxy.s ? "the dollar's Copp is rising since " + day(this.dxy.since) : "the dollar has no Copp reading"); }
      if (k === "stock" && !(s && s.s === "r")) { by.push("sector"); say.push(!s ? "its sector is not known" : s.s ? "its sector's Copp (" + r[1] + ") is falling since " + day(s.since) : "its sector (" + r[1] + ") has no Copp reading"); }
      if (!r || r[2] !== "r") { by.push("own"); say.push(!r ? "it has no Copp reading" : r[2] === "f" ? "its own Copp is falling" + (r[3] ? " since " + day(r[3]) : "") : r[2] === "y" ? "it has under two years of prices, too few for Copp" : "it has no Copp reading"); }
    }
    return { t: t, k: k, fund: r && r[1], spx: k === "other" ? undefined : this.spx.s || null, sector: k === "stock" ? (s && s.s) || null : undefined, own: r && (r[2] === "r" || r[2] === "f") ? r[2] : null, dxy: this.dxy.s || null,
      open: !by.length, by: by, why: by.length ? "Watch, not a buy: " + say.join("; ") + "." : "" };
  };
  Gate.prototype.market = function () {
    if (this.stale) return { open: false, by: ["stale"] };
    var by = []; if (this.spx.s !== "r") by.push("spx"); if (this.dxy.s !== "f") by.push("dxy"); return { open: !by.length, by: by };
  };
  var WORD = { r: "rising", f: "falling" };
  function tip(v) {
    if (v.k === "cash") return "A Treasury bill or cash fund: the buy rule doesn't apply";
    return (v.open ? v.t + " may be bought under your Copp rule" : v.t + " is to watch, not to buy") + ". Copp of " + (v.spx === undefined ? "" : "the S&P 500: " + (WORD[v.spx] || "no reading") + ", ") + (v.sector === undefined ? "" : "its sector" + (v.fund ? " " + v.fund : "") + ": " + (WORD[v.sector] || "no reading") + ", ") +
      v.t + " itself: " + (WORD[v.own] || "no reading") + ", the dollar: " + (WORD[v.dxy] || "no reading") + ".";
  }
  /* three small triangles in one picture: S&P 500, sector, the name itself */
  function marks(v) {
    var l = [v.spx, v.sector, v.own].filter(function (x) { return x !== undefined; }), w = l.length * 9 - 1;
    return { w: w, n: l.length, svg: "<svg xmlns='http://www.w3.org/2000/svg' width='" + w + "' height='8' viewBox='0 0 " + w + " 8'>" + l.map(function (s, i) {
      var x = i * 9; return s === "r" ? "<path d='M" + (x + 4) + " .5L" + (x + 7.8) + " 7.5H" + (x + 0.2) + "Z' fill='" + UP + "'/>" : s === "f" ? "<path d='M" + (x + 4) + " 7.5L" + (x + 7.8) + " .5H" + (x + 0.2) + "Z' fill='" + DOWN + "'/>" : "<circle cx='" + (x + 4) + "' cy='4' r='2' fill='" + NONE + "'/>";
    }).join("") + "</svg>" };
  }
  function sectors(g) {
    var up = (g.head.sectors || []).filter(function (x) { return x.s === "r"; }).map(function (x) { return x.name; });
    return up.length ? "Sectors with a rising Copp: " + up.join(", ") + "." : "No sector's Copp is rising.";
  }
  function bar(g, seen, under) {
    var m = g.market(), tri = function (up, good, t) { return "<span class='cb-" + (good ? "up" : "dn") + "'>" + (up ? "▲" : "▼") + "</span> " + t; }, n = seen || [];
    var near = n.filter(function (t) { var v = g.of(t); return v.k === "stock" && v.sector === "r" && v.own === "r" || v.k !== "stock" && v.k !== "cash" && v.own === "r"; }).length;
    if (m.by[0] === "stale") return "<b>No stock or fund buys now.</b> The Copp reading is missing or too old, so nothing here is a buy until it is back.";
    var s = tri(g.spx.s === "r", g.spx.s === "r", "S&amp;P 500 Copp " + (WORD[g.spx.s] || "no reading") + (g.spx.since ? " since " + day(g.spx.since) : "")) + " · " + tri(g.dxy.s === "r", g.dxy.s === "f", "dollar Copp " + (WORD[g.dxy.s] || "no reading") + (g.dxy.since ? " since " + day(g.dxy.since) : ""));
    if (under && !m.open) s = "Both wait for " + (m.by.length > 1 ? "the S&amp;P 500's Copp to rise and the dollar's to fall" : m.by[0] === "spx" ? "the S&amp;P 500's Copp to rise" : "the dollar's Copp to fall");      /* the crisis strip above says since when */
    return (m.open ? "<b>Stock and fund buys are open.</b> " + s + ". A name also needs its sector's and its own Copp rising." : m.by.indexOf("dxy") >= 0 ? "<b>No stock or fund buys now.</b> " + s + ". Names here are to watch." : "<b>No stock buys now.</b> " + s + ". Names here are to watch.") +
      (n.length > 2 ? " Of the " + n.length + " names here, " + near + (near === 1 ? " has its" : " have their") + " own and sector Copp rising." : "") + " <span class='cb-key'>Marks beside a ticker: S&amp;P 500, sector, the name itself.</span> <a href='/copp-rule.html' data-copp-skip>The rule and its record</a>";
  }
  /* ---- the page ---- */
  function row(e) { return e.closest("tr,li,article,[class*='card'],[class*='row'],[class*='tile'],[class*='pick'],[class*='idea']"); }
  function candidates(doc) {
    var out = [], put = function (e, t, sure) {
      t = String(t || "").trim(); if (!/^\$?[A-Z][A-Z0-9]{0,5}([.\-][A-Z])?$/.test(t) || !sure && WORDS.test(t) || e.closest("nav,header,svg,select,button,textarea,#jh-crisis-alarm,#jh-copp-bar,#jh-boom-note,[data-copp-skip],[class*='chart'],[id*='chart']")) return;
      out.push([e, t]);
    };
    [].forEach.call(doc.querySelectorAll("main a,main b,main strong,main td,main th[scope=row],main span,main h3,main h4,main div,.wrap a,.wrap b,.wrap strong,.wrap td,.wrap span,.wrap h3,.wrap h4,.wrap div,.container td,.container a,.container b,.container span,.container div,td,td a,td b,td span"), function (e) {
      if (e.__jhcm || e.children.length || !e.firstChild) return;
      var x = e.textContent; if (!x || x.length > 9) return; x = x.trim(); if (x !== x.toUpperCase()) return;
      var c = typeof e.className === "string" ? e.className : "", href = e.tagName === "A" ? e.getAttribute("href") || "" : "", a = e.getAttribute("data-t") || e.getAttribute("data-sym") || e.getAttribute("data-ticker");
      var named = a === x || /(^|[-_ ])(tk|tkr|tick|ticker|sym|symbol)([-_ ]|$)/i.test(c) || href.toUpperCase().indexOf("=" + x) >= 0;
      if (named || e.tagName === "TD" || e.closest("td") || /^(B|STRONG|H3|H4|A)$/.test(e.tagName)) put(e, x, named);
    });
    return out;
  }
  function head(e) { var td = e.closest("td"), tb = td && td.closest("table"), th = tb && tb.querySelectorAll("thead tr:last-child th,tr:first-child th"); return th && th[td.cellIndex] ? th[td.cellIndex].textContent : ""; }
  function near(e) { var s = e.closest("section,article,[class*='panel'],[class*='card']"), h = s && s.querySelector("h2,h3,h4"); return h ? h.textContent : ""; }
  /* a buy written into a longer line: "sell GILD · buy PFE" */
  function soften(x, g) {
    return x.replace(/\b([Bb]uy|BUY) ([A-Z][A-Z.\-]{0,5})\b(?! ?%)/g, function (all, w, t) { var v = g.find(t) && g.of(t); return v && !v.open ? (w === "BUY" ? "WATCH " : w === "Buy" ? "Watch " : "watch ") + t : all; })
      .replace(/^Inverse S&P 500 fund to buy$/, function (all) { return g.dxy.s === "f" ? all : "Inverse S&P 500 fund, closed to buy while the dollar's Copp rises"; });
  }
  function pass(doc, g, seen) {
    var n = 0;
    candidates(doc).some(function (p) {
      var e = p[0], t = p[1], v; if (!g.find(t)) return false;
      v = g.of(t); e.__jhcm = v; if (!seen[key(t)]) seen[key(t)] = 1;
      if (v.k !== "cash") {
        var k = marks(v); e.setAttribute("data-cm", v.open ? "open" : "shut"); e.style.setProperty("--cm", "url(\"data:image/svg+xml," + encodeURIComponent(k.svg) + "\")"); e.style.setProperty("--cmw", k.w + "px");
        if (!e.title) e.title = tip(v);
      }
      return ++n > 900;
    });
    [].forEach.call(doc.querySelectorAll("td,span,b,strong,div,em,i,h3,h4,p"), function (e) {
      if (e.children.length || e.__jhcw || !e.firstChild) return; var x = e.textContent; if (!x || x.length > 90 || !/buy|accumulate|actionable|go long/i.test(x) || e.closest("nav,header,button,select,svg,#jh-crisis-alarm,[data-copp-skip]")) return;
      e.__jhcw = 1; var y = soften(x, g); if (y !== x) { e.firstChild.nodeValue = y; return; } if (!BUYS.test(x)) return; if (FACT.test(head(e)) || FACT.test(near(e))) return;
      var r = row(e), q = r && (r.querySelector("[data-cm]") || (r.parentElement && r.parentElement.closest("tr,article,[class*='card']") || r).querySelector("[data-cm]")), v = q && q.__jhcm; if (!v || v.open) return;
      e.firstChild.nodeValue = x.replace(/[A-Za-z][A-Za-z ]*[A-Za-z]/, x === x.toUpperCase() ? "WATCH" : "Watch"); e.title = "The page's own word was “" + x.trim() + "”. " + v.why;
    });
    return Object.keys(seen);
  }
  var CSS = "#jh-copp-bar{box-sizing:border-box;margin:8px 0 12px;padding:9px 12px;border:1px solid #2b303b;border-left:3px solid var(--cb);border-radius:6px;background:#0b0c0f;color:#c4c8d0;font-size:13px;line-height:1.55;max-width:1560px;width:100%;clear:both;flex-basis:100%}#jh-copp-bar b{color:#eceff4;font-weight:700}#jh-copp-bar a{color:#6fb1ff}#jh-copp-bar .cb-up{color:#6fb1ff}#jh-copp-bar .cb-dn{color:#ff7a3d}#jh-copp-bar .cb-key{color:#8d95a3}" +
    "[data-cm]::after{content:'';display:inline-block;width:var(--cmw);height:8px;margin-left:5px;background:var(--cm) no-repeat 0 0/var(--cmw) 8px;vertical-align:.06em}@media (max-width:600px){#jh-copp-bar{font-size:12.5px;padding:8px 10px}}";
  function place(doc, el) {
    var a = doc.getElementById("jh-crisis-alarm"); if (a && a.parentNode) { if (a.nextSibling !== el) a.parentNode.insertBefore(el, a.nextSibling); return true; }
    if (el.parentNode) { if (el.getBoundingClientRect().top + root.scrollY > 560 && root.scrollY < 200) { var m = doc.querySelector("main,.wrap,.container,#app,#root"); if (m && m.firstChild !== el && !m.contains(el) || m && m.firstChild !== el && el.getBoundingClientRect().top - m.getBoundingClientRect().top > 300) m.insertBefore(el, m.firstChild); } return true; }
    var h = doc.querySelector("main .subtitle,.wrap .subtitle,.subtitle") || doc.querySelector("main h1,.wrap h1,h1"); if (!h || !h.parentNode) return false;
    while (h.parentElement && h.parentElement !== doc.body) { var c = root.getComputedStyle(h.parentElement); if (/flex|grid/.test(c.display) || /sticky|fixed/.test(c.position) || /^(HEADER|NAV)$/.test(h.parentElement.tagName)) h = h.parentElement; else break; }
    h.parentNode.insertBefore(el, h.nextSibling); return true;
  }
  function json(u) { return root.fetch(u + "?t=" + Math.floor(Date.now() / 9e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).catch(function () { return null; }); }
  function start() {
    if (!PAGES.test(root.location.pathname)) return;
    Promise.all([json("/data/copp-gate.json"), json("/data/copp-gate/names.json")]).then(function (x) {
      var doc = root.document, g = new Gate(x[0], x[1]), seen = {}, el = doc.createElement("div"), st = doc.createElement("style"), timer = 0, last = 0;
      api.gate = g; doc.dispatchEvent(new root.CustomEvent("jh-copp-gate")); st.textContent = CSS; doc.head.appendChild(st); el.id = "jh-copp-bar"; el.setAttribute("data-open", g.market().open ? "1" : "0"); el.style.setProperty("--cb", g.market().open ? UP : DOWN);
      var go = function () {
        timer = 0; last = Date.now(); var l = pass(doc, g, seen), h = (place(doc, el), bar(g, l, doc.getElementById("jh-crisis-alarm")));
        if (el.getAttribute("data-k") !== h) { el.innerHTML = h; el.setAttribute("data-k", h); } el.setAttribute("data-names", l.length);
      };
      go(); [1500, 4000, 9000].forEach(function (ms) { root.setTimeout(go, ms); });
      new root.MutationObserver(function () { if (!timer) timer = root.setTimeout(go, Math.max(700, 2500 - (Date.now() - last))); }).observe(doc.body, { childList: true, subtree: true });
    });
  }
  var api = { version: "1.0.0", Gate: Gate, tip: tip, marks: marks, bar: bar, soften: soften, sectors: sectors, pages: PAGES, pass: pass, candidates: candidates };
  root.JHCoppGate = api;
  if (typeof module !== "undefined" && module.exports) { module.exports = api; return; }
  if (root.document.readyState === "loading") root.document.addEventListener("DOMContentLoaded", start); else start();
})(typeof window !== "undefined" ? window : this);
