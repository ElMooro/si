/* jh-reskin-skip */
/* jh-uni-search-look.js 1.0.0 -- JustHodl's look for the "search everything" dialog (jh-uni-search.js), both charts.
 *
 * Khalid (Dec 16 2026, 15:40 UTC, with a photo of a search dialog): "I sant my search bar to be designed like this search
 * everything. Color tabs etc".
 * The dialog already searches everything (every stock, fund, future, currency, coin, index, bond, economic series, option,
 * dataset and stored file, S&P 500 and the largest names first). This layer only changes how it looks:
 *   - black glass panel, no title line, a big search line with a "Clear" button
 *   - every category tab has its own colour (outline + text; filled in its colour when picked)
 *   - each row's type badge takes its category colour; the matched letters glow green
 * Only CSS and a small observer that tags badges with their category; jh-uni-search.js itself is unchanged.
 */
(function (root) {
  "use strict";
  var doc = root.document;
  if (!doc || root.JHUniSearchLook) return;
  // category -> colour (our own palette: black page, fluorescent colours)
  var COL = {
    all: "#39ff14", stocks: "#00e5ff", funds: "#b388ff", futures: "#ffb000", forex: "#64ffda", crypto: "#ff9100",
    indices: "#ff4081", bonds: "#ffea00", economy: "#76ff03", options: "#e040fb", datasets: "#40c4ff", files: "#9e9e9e"
  };
  // badge text -> category
  function badgeCat(t) {
    t = String(t || "").toLowerCase();
    if (/option/.test(t)) return "options";
    if (/crypto|coin|token|defi|onchain/.test(t)) return "crypto";
    if (/etf|fund|etn|trust|mutual/.test(t)) return "funds";
    if (/future|commodit/.test(t)) return "futures";
    if (/forex|fx|currency/.test(t)) return "forex";
    if (/index|indices/.test(t)) return "indices";
    if (/bond|yield|treasury|rate|note|bill/.test(t)) return "bonds";
    if (/econ|series|macro|indicator/.test(t)) return "economy";
    if (/stock|equity|share|adr|reit|common|preferred/.test(t)) return "stocks";
    return "";
  }
  function hexA(h, a) { var n = parseInt(h.slice(1), 16); return "rgba(" + (n >> 16 & 255) + "," + (n >> 8 & 255) + "," + (n & 255) + "," + a + ")"; }
  function css() {
    var r = [
      "#jhus{background:rgba(0,0,0,.55)!important}",
      "#jhus .us-dlg{--bg:#030303!important;--bg2:#101410!important;--bd:#1d241d!important;--fg:#e8f0e8!important;--mut:#7d877d!important;--blue:#39ff14!important;--hov:#0b140b!important;--sel:#0e220e!important;color:#e8f0e8!important;" +
        "background:rgba(3,3,3,.97)!important;border:1px solid #1d241d!important;border-radius:14px!important;box-shadow:0 30px 80px rgba(0,0,0,.85),0 0 0 1px rgba(57,255,20,.06)!important;backdrop-filter:blur(10px)}",
      "#jhus .us-hd{padding:10px 18px 0!important}",
      "#jhus .us-hd h2{font-size:0!important;height:0;overflow:hidden}",
      "#jhus .us-in{margin:0 22px!important;border-bottom:1px solid #1d241d!important}",
      "#jhus .us-in svg{color:#39ff14!important}",
      "#jhus .us-in input{font-size:22px!important;font-weight:600;color:#fff!important;caret-color:#39ff14}",
      "#jhus .us-clear{font-size:0!important;padding:4px 8px}",
      "#jhus .us-clear::after{content:'Clear';font:500 14px 'IBM Plex Sans',system-ui,sans-serif;color:#9aa39a}",
      "#jhus .us-clear:hover::after{color:#fff}",
      "#jhus .us-chips{gap:7px!important;padding:12px 22px 8px!important}",
      "#jhus .us-chip{font:600 13px 'IBM Plex Sans',system-ui,sans-serif!important;padding:6px 14px!important;background:#070707!important;border-radius:18px!important}",
      "#jhus mark{color:#39ff14!important;text-shadow:0 0 8px rgba(57,255,20,.35)}",
      "#jhus .us-sym{color:#fff}",
      "#jhus .us-row:hover{background:#0b140b!important}",
      "#jhus .us-row.sel{background:#0e220e!important;box-shadow:inset 3px 0 0 #39ff14}",
      "#jhus .us-badge{background:#111!important;border:1px solid #2a2f2a;color:#9aa39a!important}",
      "#jhus .us-mark{background:#111!important;border:1px solid #2a2f2a}",
      "#jhus .us-act button{background:#050505!important;border-color:#2a2f2a!important}",
      "#jhus .us-act button:hover{background:#39ff14!important;color:#000!important;border-color:#39ff14!important}",
      "#jhus .us-foot{border-top-color:#1d241d!important}#jhus .us-foot a{color:#39ff14!important}",
      "#jhus .us-loaded-all .us-ga,#jhus .us-ga{border-color:#2a5a2a!important;color:#39ff14!important}",
      "#jhus .us-loaded-all .us-ga:hover,#jhus .us-ga:hover{background:#39ff14!important;color:#000!important}",
      "#jhus .us-f.on{background:#39ff14!important;color:#000!important}#jhus .us-f.on b{color:#103010!important}"
    ];
    Object.keys(COL).forEach(function (k) {
      var c = COL[k];
      r.push("#jhus .us-chip[data-tab=" + k + "]{color:" + c + "!important;border-color:" + hexA(c, 0.45) + "!important}");
      r.push("#jhus .us-chip[data-tab=" + k + "]:hover{background:" + hexA(c, 0.12) + "!important;border-color:" + c + "!important}");
      r.push("#jhus .us-chip[data-tab=" + k + "].on{background:" + c + "!important;color:#000!important;border-color:" + c + "!important;box-shadow:0 0 12px " + hexA(c, 0.35) + "}");
      r.push("#jhus .us-badge[data-c=" + k + "]{color:" + c + "!important;border-color:" + hexA(c, 0.45) + "!important;background:" + hexA(c, 0.08) + "!important}");
    });
    var st = doc.createElement("style"); st.id = "jhus-look"; st.textContent = r.join("\n");
    (doc.head || doc.documentElement).appendChild(st);
  }
  function tagBadges(scope) {
    var n = 0;
    (scope || doc).querySelectorAll("#jhus .us-badge:not([data-c])").forEach(function (b) {
      var c = badgeCat(b.textContent); b.setAttribute("data-c", c || "x"); n++;
    });
    return n;
  }
  function watch() {
    var box = doc.getElementById("jhus");
    if (!box) return false;
    var list = box.querySelector(".us-list");
    if (list && !list.__jhusLook) { list.__jhusLook = 1; new MutationObserver(function () { tagBadges(list); }).observe(list, { childList: true, subtree: true }); tagBadges(list); }
    return true;
  }
  function boot() {
    if (!doc.getElementById("jhus-look")) css();
    // the dialog is built on first open; watch the body until it exists
    if (!watch()) {
      var mo = new MutationObserver(function () { if (watch()) mo.disconnect(); });
      mo.observe(doc.body || doc.documentElement, { childList: true });
    }
  }
  root.JHUniSearchLook = { VERSION: "1.0.0", COL: COL, badgeCat: badgeCat, tagBadges: tagBadges };
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
