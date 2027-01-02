/* jh-crisis-alarm.js 1.0.2 jh-reskin-skip - the crisis alarm, one strip at the top of the home page and of every page that suggests buys.
 * Reads data/crisis-alarm.json (justhodl-crisis-alarm, every morning) and data/copp-gate.json (the S&P 500's half of the same switch).
 * Khalid, 2027-01-02: "never suggest buying a stock or etf whdn Dxy rising in Coppock ... Dxy and ice boa ccc semiworst rising on copp is a major major
 * warning sign ... sofr repo rate starting to spike overnight is your final straw to flash red crisis and to suggest to go all inncash immediately".
 * It stands in the page's own flow and never lies over anything. Only level 3 flashes. A missing or old reading is grey, never red.
 * Any page with ?alarm=2008-09-15 shows that past day, marked as a replay. */
(function (root) {
  "use strict";
  var PAGES = /^\/(index|pick-models|asset-picker|best-trades|best-ideas|katlin|fortress|buy-check|buy-screener|opportunity-finder|opportunities|investor-styles|leaders|explosive|theme-heat|who-buys|whats-hot|ways-in|portfolio-builder|portfolio|portfolio-engine|portfolio-lab|portfolio-manager|my-portfolio|proven-portfolio|strategy-portfolio|strategist|strategy-backtest|khalid|khalidrisk|decisions|pm-decision|regime-board|regime-verdict|risk-on-off|risk-engine|fallen-giants|boom-signs|smart-money-footprints|strong|accumulation|accum-composite|bottom|bottom-signals|capitulation-desk|wyckoff-desk|wyckoff|momentum|momentum-map|deep-value|deep-value-overlap|compounders|compound-signals|conviction|allocator|master-allocator|desk-allocator|alpha-atlas|alpha-compass|alpha-council|alpha-scoreboard|early-signals|top-signals|trading-signals|signals|signal-board|proven-alpha|pead-signals|squeeze|squeeze-fuel|microcap-float-squeeze|insider-buys|buyback-scanner|value-bands|gf-value|dividend-growth|earnings-growth|fund-screener|etf-research|indicator-screener|stock-buying|finviz-signals|trend-engine|launcher|why|capital-flow|season|where-to-hide|market-cycle|regime|risk-reward|risk-sizer|boom-board|boom-radar|sizing|alerts|calls|brief|ai|ai-interpret|ai-rerating|asset-compass|compass|combined-score|nobrainers|baggers|bottleneck|bottleneck-boom|scarcity-radar|supply-inflection|capture-gap|event-desk|merger-arb|spinoff-desk|index-recon|floor|industry-rotation|rotation-chains|rotation-dashboard|sector-emergence|pairs-arb|stat-arb|sell|start-of-day|today|attention|ticker|quantum-desk|options-confluence|spx-beaters)?(\.html)?$/;
  var HOURS = 52, DAYS = ["2008-09-15", "2007-08-10", "2000-08-15", "1998-08-31", "2019-09-18", "2020-03-16"];
  var TONE = ["#6fb1ff", "#ffc14d", "#ff7a3d", "#ff2d45"], GREY = "#9aa3b2";
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function day(d) { return d ? MON[+d.slice(5, 7) - 1] + " " + +d.slice(8, 10) + ", " + d.slice(0, 4) : ""; }
  function num(v, n) { return v == null || !isFinite(v) ? "–" : (v < 0 ? "−" : "") + Math.abs(v).toFixed(n); }
  /* what may be shown of a document: the level, or nothing when it is missing or too old */
  function state(d, now) {
    if (!d || !d.readings) return { level: null, old: false };
    if (d.replay) return { level: d.level, replay: true };
    var age = ((now || Date.now()) - Date.parse(d.generated_at)) / 36e5;
    return age > HOURS || d.level == null ? { level: null, old: age > HOURS, was: d.level } : { level: d.level };
  }
  var WORD = { rising: "rising", falling: "not rising", missing: "no fresh reading", spike: "spiking", calendar: "calendar jump", calm: "calm" };
  function chip(r) {
    var n = r.id === "dollar" ? "Dollar" : r.id === "ccc" ? "CCC bonds" : "Repo (" + (/survey/.test(r.name) ? "survey" : "SOFR") + ")";
    return "<span class='ca-chip" + (r.bad ? " bad" : r.ok ? "" : " no") + "' title='" + esc(r.name + ". " + r.words) + "'><i aria-hidden='true'>" + (r.bad ? "▲" : !r.ok ? "?" : r.id === "repo" ? "●" : "▼") + "</i><b>" + n + "</b> " + WORD[r.state] + (r.id !== "repo" && r.ok ? "<span class='ca-x'> in Copp</span>" : "") + (r.bad && r.since ? " since " + day(r.since) : r.id === "repo" && r.value != null ? ", " + num(r.value, 2) + "%" : "") + "</span>";
  }
  function spx(g) {
    var m = g && g.market && g.market.spx;
    return !m || !m.s ? "" : "<span class='ca-chip" + (m.s === "f" ? " bad" : "") + "' title='Stock buys also need the S&amp;P 500&apos;s Copp to rise'><i aria-hidden='true'>" + (m.s === "f" ? "▼" : "▲") + "</i><b>S&amp;P 500</b> " + (m.s === "f" ? "falling<span class='ca-x'> in Copp</span> since " + day(m.since) : "rising<span class='ca-x'> in Copp</span>") + "</span>";
  }
  function html(d, g, now) {
    var s = state(d, now), L = s.level, name = ["Calm", "Warning", "Major warning", "Red crisis"][L];
    if (L == null) return { level: null, html: "<div class='ca-top'><strong>Crisis alarm: no fresh reading</strong><span class='ca-say'>" + (s.old && s.was != null ? "The last one is from " + day(String(d.generated_at).slice(0, 10)) + " (level " + s.was + "). " : "") + "Stock and ETF buys stay closed until it is back. Missing data never counts as a crisis.</span></div>" + (d && d.readings ? "<div class='ca-chips'>" + d.readings.map(chip).join("") + "</div>" : "") };
    var shut = L > 0 ? "" : g && g.market && g.market.spx && g.market.spx.s === "f" ? " Stock buys are still closed by the S&amp;P 500's own Copp." : "";
    return { level: L, html: (s.replay ? "<div class='ca-rep'>Replay of " + day(d.as_of) + ". This is not today.</div>" : "") +
      "<div class='ca-top'><strong>" + (L === 3 ? "RED CRISIS" : L ? name : "Crisis alarm: calm") + "</strong><span class='ca-lv'>" + (L ? "level " + L + " of 3, since " + day(d.since) : "since " + day(d.since)) + "</span><span class='ca-say'>" + esc(d.say) + shut + "</span></div>" +
      "<div class='ca-chips'>" + (s.replay ? "" : spx(g)) + d.readings.map(chip).join("") + (root.location && /^\/crisis-alarm(\.html)?$/.test(root.location.pathname) ? "" : "<a href='/crisis-alarm.html'>Crisis alarm page</a>") + "</div>" + (L === 3 ? "<div class='ca-cash'>" + esc(d.cash) + "</div>" : "") };
  }
  var CSS = "#jh-crisis-alarm,.jh-ca{--ca:#9aa3b2;box-sizing:border-box;display:block;width:100%;max-width:1560px;margin:10px 0 14px;padding:11px 15px 12px;border:1px solid var(--ca);border-left-width:6px;border-radius:9px;background:#0b0c0f;color:#dfe3ea;font:400 13.5px/1.5 Inter,system-ui,sans-serif;text-align:left;clear:both;flex:0 0 100%;letter-spacing:0;text-transform:none}" +
    ".jh-ca *{box-sizing:border-box}.jh-ca .ca-top{display:flex;flex-wrap:wrap;gap:2px 12px;align-items:baseline}.jh-ca strong{font-size:17px;font-weight:800;color:var(--ca)}.jh-ca .ca-lv{color:#aab1be;font-size:12.5px}.jh-ca .ca-say{flex:1 1 320px;color:#e9ecf2}" +
    ".jh-ca .ca-chips{display:flex;flex-wrap:wrap;gap:6px 8px;margin-top:8px;align-items:center}.jh-ca .ca-chip{display:inline-block;border:1px solid #2b303b;border-radius:7px;padding:4px 9px;font-size:12.5px;color:#b9c0cc;background:#101218}.jh-ca .ca-chip b{color:#eceff4;font-weight:600}.jh-ca .ca-chip i{font-style:normal;font-size:10px;margin-right:6px;color:#6fb1ff}.jh-ca .ca-chip.bad{border-color:#8a3b24}.jh-ca .ca-chip.bad i{color:#ff6a4d}.jh-ca .ca-chip.no{border-style:dashed}.jh-ca .ca-chip.no i{color:#9aa3b2}.jh-ca a{color:#8cc0ff;font-size:12.5px;margin-left:4px;padding:4px 2px}" +
    ".jh-ca .ca-cash{margin-top:8px;font-size:12.5px;color:#ffe3e6}.jh-ca .ca-rep{display:inline-block;margin:0 0 7px;padding:3px 9px;border-radius:6px;background:#e8ebf1;color:#000;font-weight:700;font-size:12.5px}" +
    ".jh-ca.red{background:#3a0008;border-width:2px;border-left-width:8px;animation:jhCaRed 1.3s ease-in-out infinite}.jh-ca.red strong{color:#fff;font-size:22px;letter-spacing:.02em}.jh-ca.red .ca-say{color:#fff;font-size:16px;font-weight:700}.jh-ca.red .ca-lv{color:#ffc9cf}.jh-ca.red .ca-chip{background:#1a0004;border-color:#a3222f;color:#ffd6da}.jh-ca.red .ca-chip i{color:#ff8a96}.jh-ca.red a{color:#fff}" +
    "@keyframes jhCaRed{0%,100%{background:#3a0008;border-color:#ff2d45}50%{background:#b30018;border-color:#ffd0d5}}@media (prefers-reduced-motion:reduce){.jh-ca.red{animation:none;background:#8f0013}}@media (max-width:600px){.jh-ca{padding:10px 12px}.jh-ca .ca-top{gap:1px 8px}.jh-ca .ca-lv{font-size:12px}.jh-ca .ca-say{flex-basis:100%}.jh-ca .ca-chips{display:grid;grid-template-columns:1fr 1fr;gap:6px}.jh-ca .ca-chip{font-size:11px;line-height:1.4;padding:4px 7px}.jh-ca .ca-chip b{font-size:12px}.jh-ca .ca-chip b:after{content:\"\\A\";white-space:pre}.jh-ca .ca-x{display:none}.jh-ca a{grid-column:1/-1;margin:0;padding:3px 0}}";
  function paint(el, d, g, now) {
    var x = html(d, g, now), k = x.html;
    el.className = "jh-ca" + (x.level === 3 ? " red" : ""); el.style.setProperty("--ca", x.level == null ? GREY : TONE[x.level]);
    el.setAttribute("data-level", x.level == null ? "none" : x.level); el.setAttribute("role", x.level === 3 ? "alert" : "status");
    if (el.getAttribute("data-k") !== k) { el.innerHTML = k; el.setAttribute("data-k", k); }
    return x.level;
  }
  /* a place in the page's own flow: above the title, outside any bar or row that lays its children side by side */
  function place(doc) {
    var own = doc.querySelector("[data-ca-here]"); if (own) return { in: own, before: null };            // a page that keeps a place for it (khalid.html: its first view has no title)
    var hot = doc.getElementById("hd-hot"); if (hot) { var cap = hot.parentNode.querySelector(":scope > .hd-authority"); return { in: hot.parentNode, before: cap || hot }; }
    var h = doc.querySelector("main h1,.wrap h1,h1"), e = h, bar = null, css; if (!h || !h.getBoundingClientRect().height) return null;
    for (var p = h; p && p !== doc.body; p = p.parentElement) { if (/^(HEADER|NAV)$/.test(p.tagName)) bar = p; }
    if (bar) { css = root.getComputedStyle(bar); return { in: bar.parentNode, before: /sticky|fixed/.test(css.position) || bar.getBoundingClientRect().height < 76 ? bar.nextSibling : bar }; }
    while (e.parentElement && e.parentElement !== doc.body) { css = root.getComputedStyle(e.parentElement); if (/flex|grid/.test(css.display) || css.position === "sticky" || css.position === "fixed") e = e.parentElement; else break; }
    return { in: e.parentNode, before: e };
  }
  /* a page whose title never shows: the top of its main part */
  function top(doc) { var m = doc.querySelector("main,.wrap,.container,#app,#root"); return m ? { in: m, before: m.firstChild } : { in: doc.body, before: doc.body.firstChild }; }
  function style(doc) { if (!doc.getElementById("jh-ca-css")) { var st = doc.createElement("style"); st.id = "jh-ca-css"; st.textContent = CSS; doc.head.appendChild(st); } }
  function json(u) { return root.fetch(u + "?t=" + Math.floor(Date.now() / 3e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function asked() { if (root.location.hash === "#r2008") return DAYS[0]; var m = /[?&#]alarm=(\d{4}-\d\d-\d\d)/.exec(root.location.search + root.location.hash); return m && DAYS.indexOf(m[1]) >= 0 ? m[1] : null; }
  function load(past) { return Promise.all([json(past ? "/data/crisis-alarm/day/" + past + ".json" : "/data/crisis-alarm.json").catch(function () { return null; }), json("/data/copp-gate.json").catch(function () { return null; })]); }
  function start() {
    if (!PAGES.test(root.location.pathname)) return;
    var doc = root.document, tries = 0, go = function () {
      load(asked()).then(function (x) {
        var el = doc.getElementById("jh-crisis-alarm");
        if (!el) { var at = place(doc) || (++tries > 12 ? top(doc) : null); if (!at) { root.setTimeout(go, 800); return; } style(doc); el = doc.createElement("section"); el.id = "jh-crisis-alarm"; el.setAttribute("aria-label", "Crisis alarm"); el.setAttribute("data-jh-chrome", ""); el.setAttribute("data-jh-own-order", ""); at.in.insertBefore(el, at.before); }
        paint(el, x[0], x[1]);
        /* drawings that came in above it later push it down: then it takes the top of the page's main part */
        [2500, 7000].forEach(function (ms) { root.setTimeout(function () { if (!el.closest("[data-ca-here]") && el.getBoundingClientRect().top + root.scrollY > 560 && root.scrollY < 200) { var at = top(doc); if (at.before !== el) at.in.insertBefore(el, at.before); } }, ms); });
      });
    };
    go(); root.setInterval(go, 15 * 6e4);
  }
  var api = { version: "1.0.0", pages: PAGES, days: DAYS, tone: TONE, state: state, html: html, paint: paint, style: style, load: load, asked: asked, css: CSS };
  root.JHCrisisAlarm = api;
  if (typeof module !== "undefined" && module.exports) { module.exports = api; return; }
  if (root.document.readyState === "loading") root.document.addEventListener("DOMContentLoaded", start); else start();
})(typeof window !== "undefined" ? window : this);
