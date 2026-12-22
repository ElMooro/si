/* jh-chart-pro-dock.js -- loads chart-pro's helper scripts (the floating warehouse box it used to draw is gone, Dec 15 2026) */
(function () {
  if (!/chart-pro\.html/i.test(location.pathname || "")) return;
  ["jh-chart-pro-look", "jh-chart-pro-data", "jh-chart-pro-main", "jh-chart-search-guard", "jh-chart-series-fallback", "jh-chart-suggest", "jh-chart-internals", "jh-chart-pro-tvux", "jh-chart-tf-fix", "jh-tv-lists-bridge", "jh-chart-audit-fix", "jh-chart-pro-zoom", "jh-chart-pro-bbg", "jh-chart-pro-vol", "jh-draw-kit", "jh-chart-quickbar", "jh-chart-drawpro", "jh-chart-pro-draw", "jh-chart-switch", "jh-chart-pro-search", "jh-fred-ui"].forEach(function (name) {
    if (document.querySelector('script[src*="' + name + '"]')) return;
    var ux = document.createElement("script");
    ux.src = "/" + name + ".js?t=" + Date.now();
    ux.defer = true;
    (document.head || document.documentElement).appendChild(ux);
  });
  /* Khalid, 2026-12-15: "On the chart pro remove this side bar." The floating Plumbing / Internals box (and its WH button) that
     used to be drawn here is gone, so the chart has the room. jh-chart-internals.js only fills that box, so it now draws nothing. */
})();
