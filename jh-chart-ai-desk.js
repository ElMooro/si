/* What the public AI + risk-gate will admit onto the chart.
   Private notes / constitution are NOT read here (401 by design). */
(function () {
  function line(id, text) {
    var q = document.getElementById("quote");
    if (!q) return;
    var n = document.getElementById(id);
    if (!n) {
      n = document.createElement("div");
      n.id = id;
      n.style.cssText = "flex-basis:100%;font-size:10px;color:var(--mut)";
      q.appendChild(n);
    }
    n.textContent = text;
  }
  async function pull() {
    var ai = null, rg = null;
    try { ai = await (await fetch("/data/ai.json", { cache: "no-store" })).json(); } catch (e) {}
    try { rg = await (await fetch("/data/risk-gate.json", { cache: "no-store" })).json(); } catch (e) {}
    var parts = [];
    if (ai && ai.market_read && ai.market_read.stances) {
      var s = ai.market_read.stances;
      parts.push("AI " + (s.stocks || "—") + " eq / " + (s.bonds || "—") + " bd / " + (s.crypto || "—") + " cry");
    }
    if (ai && ai.scoreboard) {
      var sb = ai.scoreboard;
      var learned = (sb.categories_learned || []).join(",");
      var excl = (sb.categories_excluded || []).join(",");
      parts.push("notes " + (sb.notes_studied || 0) + " learned[" + learned + "] excluded[" + excl + "]");
    }
    if (rg) {
      var fund = (rg.legs && rg.legs.funding) || {};
      parts.push("gate " + (rg.posture || "?") + " size " + (rg.sizing_multiplier != null ? rg.sizing_multiplier : "?") +
        " fund " + (fund.score != null ? fund.score : "?"));
      if ((fund.why || [])[0]) parts.push(String(fund.why[0]).slice(0, 90));
    }
    line("jh-ai-desk", parts.join(" | ") || "AI desk feed missing");
    var mk = [];
    if (rg && rg.posture && window.lastBars && window.lastBars.length) {
      var t = window.lastBars[window.lastBars.length - 1].time;
      var bad = String(rg.posture).indexOf("OFF") >= 0 || String(rg.posture).indexOf("SEVERE") >= 0;
      var fundS = rg.legs && rg.legs.funding && rg.legs.funding.score;
      if (fundS != null && fundS <= -1.5)
        mk.push({ time: t, position: "aboveBar", color: "#f23645", shape: "square", text: "GATE-PLUMB" });
      if (bad)
        mk.push({ time: t, position: "aboveBar", color: "#f23645", shape: "arrowDown", text: String(rg.posture) });
    }
    return mk;
  }
  window.jhAiDesk = pull;
  setInterval(pull, 120000);
  window.addEventListener("load", function () { setTimeout(pull, 1200); });
})();

/* Boot Demand/Supply buttons on chart.html even if the page missed the script tag. */
(function (root) {
  if (root.__jhSdUiBoot) return;
  root.__jhSdUiBoot = true;
  function go() {
    if (root.__jhSdUiV3) return;
    if (document.querySelector('script[src*="jh-chart-sd-ui.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-sd-ui.js?v=5";
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);

/* Desks and pages side tab ("TOP" in the right rail): moves every desk and page button off the top bar,
   leaving the chart controls there. See jh-chart-desk-side.js. */
(function (root) {
  if (!root || !root.document || root.__jhDeskSideBoot) return;
  root.__jhDeskSideBoot = true;
  function go() {
    if (root.__jhDeskSide) return;
    if (document.querySelector('script[src*="jh-chart-desk-side.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-desk-side.js?v=8"; /* bump with each change of jh-chart-desk-side.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* Khalid menu (2026-12-13, Khalid: "add a drop down called: khalid everything i favorite in chart tools should go there"):
   a star on every chart-tool menu and a "Khalid" button on the top bar that lists what is starred. See jh-chart-khalid.js. */
(function (root) {
  if (!root || !root.document || root.__jhKhalidBoot) return;
  root.__jhKhalidBoot = true;
  function go() {
    if (root.__jhKhalid) return;
    if (document.querySelector('script[src*="jh-chart-khalid.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-khalid.js?v=14"; /* bump with each change of jh-chart-khalid.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* Near-black dark theme around the plot and the bottom-left range row (2026-12-13, Khalid: "make the background in my system very very
   dark black" and "Learn from [TradingView] and improve my system organization"). See jh-chart-look.js. */
(function (root) {
  if (!root || !root.document || root.__jhLookBoot) return;
  root.__jhLookBoot = true;
  function go() {
    if (root.__jhChartLook) return;
    if (document.querySelector('script[src*="jh-chart-look.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-look.js?v=1"; /* bump with each change of jh-chart-look.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* Legend under Volume with hide and close for every indicator and drawing, and no crosshair readout line across the plot
   (2026-12-14, Khalid: "Remove that line tahat says 2026-06-15 etc also when i add any indicator it should pull under volume so i can
   close it"). See jh-chart-legend-plus.js. */
(function (root) {
  if (!root || !root.document || root.__jhLegendPlusBoot) return;
  root.__jhLegendPlusBoot = true;
  function go() {
    if (root.__jhLegendPlus) return;
    if (document.querySelector('script[src*="jh-chart-legend-plus.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-legend-plus.js?v=2"; /* bump with each change of jh-chart-legend-plus.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* The row under the chart keeps Screen, the ranges, Overview, Season and Corr, and the three open beside the chart with more data
   (2026-12-14, Khalid: "we should keep screen, 1D, 5D, 1M, 3M, 6M, UTD, 1Y, 5Y, , overview, season , Corr . Overview , season, corr
   should be improved to contain more data and when i click on them they should.opne of a new page next to the chart"). See
   jh-chart-dock-plus.js. */
(function (root) {
  if (!root || !root.document || root.__jhDockPlusBoot) return;
  root.__jhDockPlusBoot = true;
  function go() {
    if (root.__jhDockPlus) return;
    if (document.querySelector('script[src*="jh-chart-dock-plus.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-dock-plus.js?v=23"; /* bump with each change of jh-chart-dock-plus.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* VIP menu and indicator colour marks (2026-12-14, Khalid: "The indicators should have 2 color tags bright marker red and bright marker
   yellow the ones i color tag red should automatically move under a new drop drop down tab called VIP which sits right next to
   indicators"). See jh-chart-vip.js. */
(function (root) {
  if (!root || !root.document || root.__jhVipBoot) return;
  root.__jhVipBoot = true;
  function go() {
    if (root.__jhVip) return;
    if (document.querySelector('script[src*="jh-chart-vip.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-vip.js?v=5"; /* bump with each change of jh-chart-vip.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* The S&P 500 drop box (2026-12-30, Khalid: "add more sp 500 indicator to my chart under a drop box sp500 also add ccc semi worst
   indicator there and financial conditions indicator and us treasuries total fails"). See jh-chart-spx.js. */
(function (root) {
  if (!root || !root.document || root.__jhSpxBoot) return;
  root.__jhSpxBoot = true;
  function go() {
    if (root.JHSpx) return;
    if (document.querySelector('script[src*="jh-chart-spx.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-spx.js?v=7"; /* bump with each change of jh-chart-spx.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* Engine signals for the stock on the chart (2026-12-15, Khalid: "You should analyze and audit chart-pro bcs you will find a lot of
   things that would improve my system exponentially"): the Signals tab beside the chart, and fair value, analysts' target, Congress
   and insider buys drawn on the chart, from justhodl-stock-signals. See jh-chart-signals.js. */
(function (root) {
  if (!root || !root.document || root.__jhSignalsBoot) return;
  root.__jhSignalsBoot = true;
  function go() {
    if (root.__jhSignals) return;
    if (document.querySelector('script[src*="jh-chart-signals.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-chart-signals.js?v=2"; /* bump with each change of jh-chart-signals.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
/* Post this chart to X (2026-12-24, Khalid: "a feature of you can view and post charts on x"). See jh-post-x.js. */
(function (root) {
  if (!root || !root.document || root.__jhPostXBoot) return;
  root.__jhPostXBoot = true;
  function go() {
    if (root.JHPostX) return;
    if (document.querySelector('script[src*="jh-post-x.js"]')) return;
    var s = document.createElement("script");
    s.src = "/jh-post-x.js?v=4"; /* bump with each change of jh-post-x.js */
    s.async = true;
    (document.head || document.documentElement).appendChild(s);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", go);
  else go();
})(typeof window !== "undefined" ? window : this);
