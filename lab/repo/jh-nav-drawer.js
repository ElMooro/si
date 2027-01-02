/* jh-nav-drawer.js — universal navigation drawer, present on every page.
   Closed by default; pull the edge handle (or press Ctrl/Cmd+B) to search or browse
   sideways across all pages, grouped by category. Picking a page just navigates —
   real <a href> links, no click interception. Degrades silently if the manifest
   can't be fetched. Namespaced (jhnav- prefix, no :root vars) so it can't collide
   with any existing page's own styles. */
(function () {
  "use strict";
  if (window.__jhNavDrawer) return; window.__jhNavDrawer = true;

  /* JH_FRESH_GUARD (ops 3335) — stale-client self-heal.
     Some clients kept serving old HTML through an outdated service
     worker + browser HTTP cache. One-time per generation: unregister
     every SW, delete every Cache Storage entry, then reload once.
     Loop-guarded via sessionStorage; no-ops forever after.
     GEN bumped 3310->3335: benzinga.html 'Failed to fetch' traced to a
     stale SW intercepting the agent Function URL; force clients fresh. */
  try {
    var GEN = "3372"; /* 3372: Supercharts chart.html cache flush */
    if (localStorage.getItem("jh_sw_gen") !== GEN &&
        sessionStorage.getItem("jh_fresh_try") !== GEN) {
      sessionStorage.setItem("jh_fresh_try", GEN);
      var done = function () {
        try { localStorage.setItem("jh_sw_gen", GEN); } catch (e) {}
        try { location.reload(); } catch (e) {}
      };
      var jobs = [];
      if (navigator.serviceWorker && navigator.serviceWorker.getRegistrations) {
        jobs.push(navigator.serviceWorker.getRegistrations()
          .then(function (rs) { return Promise.all(rs.map(function (r) { return r.unregister(); })); })
          .catch(function () {}));
      }
      if (window.caches && caches.keys) {
        jobs.push(caches.keys()
          .then(function (ks) { return Promise.all(ks.map(function (k) { return caches.delete(k); })); })
          .catch(function () {}));
      }
      if (jobs.length) { Promise.all(jobs).then(done, done); }
      else { try { localStorage.setItem("jh_sw_gen", GEN); } catch (e) {} }
    } else if (localStorage.getItem("jh_sw_gen") !== GEN) {
      /* second pass after the reload: mark generation complete (new SW
         re-registers itself naturally from the page). */
      try { localStorage.setItem("jh_sw_gen", GEN); } catch (e) {}
    }
  } catch (e) {}

  /* JH_USERSYNC_V1 — theme + per-user sync (ops 3157) */
  try {
    var __th = localStorage.getItem("jh_theme");
    if (__th === "light" || __th === "dark") document.documentElement.setAttribute("data-theme", __th);
  } catch (e) {}

  /* Amber Terminal theme + sitewide chrome (phase 2). /screener PROTECTED-excluded. */
  try {
    var _themed = location.pathname.indexOf("/screener") !== 0;
    if (_themed && !document.getElementById("jh-theme")) {
      var _jt = document.createElement("link");
      _jt.id = "jh-theme"; _jt.rel = "stylesheet"; _jt.href = "/jh-theme.css?v=1057f9c8";
      (document.head || document.documentElement).prepend(_jt);
    }
    /* shared page design kit (Khalid 2026-12-14: heat maps and engine pages redesign). Appended last so its
       hairline table / panel rules sit after the page's own; jh-design.js decides per page whether it applies. */
    if (_themed && !document.getElementById("jh-design")) {
      var _jd = document.createElement("link");
      _jd.id = "jh-design"; _jd.rel = "stylesheet"; _jd.href = "/jh-design.css?v=20261214d";
      (document.head || document.documentElement).appendChild(_jd);
      var _jds = document.createElement("script");
      _jds.src = "/jh-design.js?v=20261214d"; _jds.defer = true;
      (document.head || document.documentElement).appendChild(_jds);
    }
    /* The crisis alarm on the home page and every page that suggests buys (Khalid 2027-01-02: "flash red crisis"): jh-crisis-alarm.js holds the list of pages */
    if (!window.JHCrisisAlarm && !/^\/chart(-pro|-macro)?(\.html)?$/.test(location.pathname)) {
      var _ca = document.createElement("script"); _ca.src = "/jh-crisis-alarm.js?v=20270102a"; _ca.defer = true;
      (document.head || document.documentElement).appendChild(_ca);
    }
    /* Khalid's buy rule on every page that names stocks or funds to buy (2027-01-02: "never ever ... suggest to buy any stock when sp500 index is in a decline in copp"): jh-copp-gate.js holds the list of pages */
    if (!window.JHCoppGate && !/^\/chart(-pro|-macro)?(\.html)?$/.test(location.pathname)) {
      var _cg = document.createElement("script"); _cg.src = "/jh-copp-gate.js?v=20270102a"; _cg.defer = true;
      (document.head || document.documentElement).appendChild(_cg);
    }
    /* Industry signs on the pages that pick stocks (Khalid 2026-12-30: "give us and edge and intel to predict which stocks would.boom"): jh-boom-note.js */
    if (!window.JHBoomNote && /^\/(pick-models|asset-picker|best-trades|katlin|fortress|buy-check|buy-screener|opportunity-finder|investor-styles|leaders|explosive|theme-heat|who-buys|industry-cycle|port-cargo|manufacturing|commodity-monitor|import-canary|korea-trade|grid-queue)(\.html)?$/.test(location.pathname)) {
      var _bn = document.createElement("script"); _bn.src = "/jh-boom-note.js?v=20261230d"; _bn.defer = true;
      (document.head || document.documentElement).appendChild(_bn);
    }
    /* Post a chart to X (Khalid 2026-12-24: "a feature of you can view and post charts on x"): jh-post-x.js puts its button in the top bar */
    if (!window.JHPostX && !document.querySelector("script[src*='jh-post-x.js']")) {
      var _px = document.createElement("script"); _px.src = "/jh-post-x.js?v=20270101b"; _px.defer = true;
      (document.head || document.documentElement).appendChild(_px);
    }
    /* what his watchlists add to an engine, on that engine's page (Khalid 2026-12-26: "implement those finding into all my different engines") */
    /* the pages scripts/watch_barometers/topics.py names (its test keeps the two equal) */
    var _wp = " accumulation accuracy alarm-board alts-vs-btc altseason analogs apac asset-compass asset-picker auction-crisis auction-inputs auctions best-trades blackswan-watch bls boj-detail bond-map bonds boom-board boom-radar boom-stage bottleneck-boom bottom breadth-thrust btc-cycle buy-check canaries capital-flow capital-inflows capitulation-desk carry carry-trade cb-injection cds central-banks china-money ciss combined-score comeback commodity-map commodity-monitor construction-housing consumer-pulse corpbonds cost-of-capital cot-extremes credit-before-equity credit-desk crisis crisis-score cross-asset crypto-liquidity crypto-map crypto-narratives crypto-opportunities crypto-positioning crypto-pressure crypto-risk dealer-gamma debt-due decisions divergence-v2 dollar-indexes drawdowns earnings-growth earnings-quality ecb econ-calendar econ-forecasts economic-surprise em-baskets episode-compass equity-confluence eu-dump-radar euro-fragmentation eurodollar factor-regime fed-buying fedwatch flow-dates foreign-flows freight-pulse fundamental-census funding-plumbing futures-curves fx-matrix geo-risk global-cycle global-flow-desk global-liquidity global-markets global-recession global-sovereign grid-queue ice-bofa-indices import-canary index-movers industry-cycle industry-rotation inflows-outflows institutional-money inventory-drawdown investor-styles korea-trade leaders liquidity liquidity-reversal livermore ma200-radar macro-predict manufacturing market-extremes market-leaders market-machine market-map metals-miners momentum money-flow-map movers news-tape nowcast-desk ofr onchain orderbook physical-economy physical-trade pick-models plumbing port-cargo portfolio-builder portfolio-engine portwatch ppi-acceleration primary-dealers private-markets quant-tools regime-board regime-map regime-verdict rents-housing repo retail-flow return-outlook risk-engine risk-regime sector-tilt sectors securities-held-outright sell short-book signal-board smart-money-footprints snb-detail sovereign-desk sovereign-stress sp500 start-of-day strategist strong supply-chain systematic-flows tail-risk taiwan-revenue term-premium theme-heat treasury-buyers treasury-noise trend-reversal trend-turns unemployment valuations value-bands vol-desk world-curves world-indices wyckoff-desk yield-curve ";
    if (_wp.indexOf(" " + location.pathname.replace(/^\/+|\/(index\.html)?$|\.html$/g, "") + " ") >= 0 && !window.JHWatchEdge) {
      var _we = document.createElement("script"); _we.src = "/jh-watch-edge.js?v=20261227-3"; _we.defer = true;
      (document.head || document.documentElement).appendChild(_we);
    }
    /* the small buttons in one row, and the side handles out of a chart's way on a phone: pages without the sidebar (home, Wyckoff desk) get it here */
    if (!window.__jhToolRowHook) {
      window.__jhToolRowHook = true; var _tr = document.createElement("script"); _tr.src = "/jh-tool-row.js?v=20270101b"; _tr.defer = true;
      (document.head || document.documentElement).appendChild(_tr);
    }
    if (_themed && !document.querySelector("[data-jh-no-chrome]") && !document.getElementById("jh-chrome")) {
      var bar = document.createElement("div");
      bar.id = "jh-chrome"; bar.className = "jh-topbar";
      bar.innerHTML = '<a class="jhc-brand" href="/">JUSTHODL·AI</a>'
        + '<div class="jhc-tape" id="jhc-tape"></div>'
        + '<span class="jhc-clock" id="jhc-clock"></span>'
        + '<a class="jhc-cc" href="/bb-go.html" title="GO: every engine by command">COMMAND CENTER →</a>'; /* Khalid 2026-12-15: Command Center goes back to GO, not the sign-in page */
      var mount = function () {
        document.body.insertBefore(bar, document.body.firstChild);
        var ck = document.getElementById("jhc-clock");
        var jt = function () { var dd = new Date();
          ck.textContent = dd.toLocaleTimeString("en-US", {hour12:false, timeZone:"America/New_York"}) + " ET"; };
        jt(); setInterval(jt, 1000);
        var tapeReady = window.JHMarketTape ? Promise.resolve() : new Promise(function (resolve, reject) {
          var script = document.createElement("script"); script.src = "/jh-market-tape.js?v=f32262fc";
          script.onload = resolve; script.onerror = reject; document.head.appendChild(script);
        });
        var refreshTape = function () {
          Promise.all([tapeReady, fetch("/data/market-tape.json?t=" + Date.now(), {cache:"no-store"})
            .then(function (r) { if (!r.ok) throw new Error("Market data unavailable"); return r.json(); })])
            .then(function (values) { var tp = document.getElementById("jhc-tape");
              if (tp) window.JHMarketTape.render(document, tp, values[1]); })
            .catch(function () { var tp = document.getElementById("jhc-tape");
              if (tp) tp.textContent = "Market observations unavailable"; });
        };
        refreshTape(); setInterval(refreshTape, 300000); };
      if (document.body) mount(); else document.addEventListener("DOMContentLoaded", mount);
    }
  } catch (e) {}


  var CSS = ".jhnav-handle{position:fixed;top:50%;left:0;transform:translateY(-50%);width:22px;height:64px;background:#0C0B09;border:1px solid #17150E;border-left:none;border-radius:0 10px 10px 0;display:flex;align-items:center;justify-content:center;cursor:pointer;z-index:999997;color:#3A3628;font-size:15px;transition:left .22s cubic-bezier(.4,0,.2,1),color .15s,border-color .15s;padding:0;font-family:inherit;box-shadow:2px 0 10px rgba(0,0,0,.25)}"
    + ".jhnav-handle:hover{color:#C9942E;border-color:#C9942E}"
    + ".jhnav-handle.jhnav-open{left:280px}"
    + ".jhnav-backdrop{position:fixed;inset:0;background:rgba(12,11,9,.55);opacity:0;pointer-events:none;transition:opacity .2s ease;z-index:999996}"
    + ".jhnav-backdrop.jhnav-open{opacity:1;pointer-events:auto}"
    + ".jhnav-drawer{position:fixed;left:0;top:0;bottom:0;width:280px;background:#0C0B09;border-right:1px solid #17150E;padding:16px 12px;overflow-y:auto;transform:translateX(-100%);visibility:hidden;transition:transform .22s cubic-bezier(.4,0,.2,1);z-index:999998;box-shadow:12px 0 34px rgba(0,0,0,.45);font-family:Inter,system-ui,sans-serif;box-sizing:border-box}"
    + ".jhnav-drawer *{box-sizing:border-box}"
    + ".jhnav-drawer.jhnav-open{transform:translateX(0);visibility:visible}"
    + ".jhnav-head{display:flex;align-items:center;gap:8px;margin-bottom:12px;padding:0 2px}"
    + ".jhnav-dot{width:8px;height:8px;background:#6fce8a;border-radius:50%;box-shadow:0 0 8px #6fce8a;flex-shrink:0}"
    + ".jhnav-brand{font-family:'IBM Plex Mono',monospace;font-weight:800;font-size:13px;color:#e8e2d4}"
    + ".jhnav-brand b{color:#3A3628;font-weight:600}"
    + ".jhnav-count{margin-left:auto;font-size:10.5px;color:#3A3628;font-family:'IBM Plex Mono',monospace}"
    + ".jhnav-search{width:100%;background:#12110C;border:1px solid #17150E;border-radius:8px;padding:9px 11px;color:#e8e2d4;font-size:12.5px;margin-bottom:12px;font-family:Inter,system-ui,sans-serif}"
    + ".jhnav-search:focus{outline:none;border-color:#C9942E}"
    + ".jhnav-group{margin-bottom:2px}"
    + ".jhnav-ghead{display:flex;justify-content:space-between;align-items:center;padding:9px 8px;cursor:pointer;border-radius:7px;font-size:12.5px;color:#8a836f;user-select:none}"
    + ".jhnav-ghead:hover{background:#12110C}"
    + ".jhnav-ghead .jhnav-n{color:#3A3628;font-size:11px}"
    + ".jhnav-chev{transition:transform .15s;color:#3A3628;font-size:10px;display:inline-block}"
    + ".jhnav-group.jhnav-gopen .jhnav-chev{transform:rotate(90deg)}"
    + ".jhnav-items{display:none;padding:2px 0 8px 14px}"
    + ".jhnav-group.jhnav-gopen .jhnav-items{display:block}"
    + ".jhnav-item{display:block;padding:6px 8px;font-size:12px;color:#c8c1b1;border-radius:6px;text-decoration:none}"
    + ".jhnav-item:hover{color:#C9942E;background:#12110C}"
    + ".jhnav-item.jhnav-here{color:#6fce8a;font-weight:600}";

  var backdrop, handle, drawer, previousFocus = null, hereCatIndex = -1;

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&amp;/g, "&").replace(/&middot;/g, "\u00b7").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#39;/g, "'")
      .replace(/&/g, "&amp;").replace(/</g, "&lt;");
  }

  function escText(s) {
    return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;")
      .replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function open() {
    if (drawer.classList.contains("jhnav-open")) return;
    previousFocus = document.activeElement;
    drawer.inert = false;
    drawer.setAttribute("aria-hidden", "false");
    drawer.classList.add("jhnav-open"); backdrop.classList.add("jhnav-open");
    handle.classList.add("jhnav-open"); handle.textContent = "\u2039";
    handle.setAttribute("aria-label", "Close navigation");
    handle.setAttribute("aria-expanded", "true");
    var search = document.getElementById("jhnav-search");
    (search || drawer).focus({preventScroll: true});
  }
  function close() {
    if (!drawer.classList.contains("jhnav-open")) return;
    // Move focus out before hiding the region. A closed drawer never steals focus.
    if (drawer.contains(document.activeElement) || document.activeElement === handle) {
      var target = previousFocus && previousFocus.isConnected && !previousFocus.disabled ? previousFocus : handle;
      try { target.focus({preventScroll: true}); } catch (e) {}
      if (drawer.contains(document.activeElement)) handle.focus({preventScroll: true});
    }
    closeTagPop();
    drawer.inert = true;
    drawer.setAttribute("aria-hidden", "true");
    drawer.classList.remove("jhnav-open"); backdrop.classList.remove("jhnav-open");
    handle.classList.remove("jhnav-open"); handle.textContent = "\u203a";
    handle.setAttribute("aria-label", "Open navigation");
    handle.setAttribute("aria-expanded", "false");
    previousFocus = null;
  }
  function toggle() { drawer.classList.contains("jhnav-open") ? close() : open(); }

  var lastM = null;
  function getFavs(){ try { return JSON.parse(localStorage.getItem("jh_favs") || "[]"); } catch(e){ return []; } }
  function setFavs(a){ try { localStorage.setItem("jh_favs", JSON.stringify(a.slice(0, 80))); } catch(e){} }
  /* ops 3368: color tags — per-page, per-user, unlimited per color. */
  var TAG_COLORS = ["red","orange","yellow","green","blue"];
  /* Khalid 2026-12-15: the same five colours as the desktop app's side bar (desktop/src/shared/favs.js). Written without
     the leading # so the site-wide reskin, which recolours every literal hex, can't fold three of them into amber again. */
  var TAG_HEX = { red:"#"+"ff2d55", orange:"#"+"ff8f1f", yellow:"#"+"ffea00", green:"#"+"3dff5a", blue:"#"+"1fb4ff" };
  var activeTagFilter = null;
  function getTags(){ try { var o = JSON.parse(localStorage.getItem("jh_tags") || "{}"); return (o && typeof o === "object") ? o : {}; } catch(e){ return {}; } }
  function setTags(o){ try {
    var clean = {}, keys = Object.keys(o || {}).slice(0, 500);
    for (var i = 0; i < keys.length; i++) {
      var cs = (o[keys[i]] || []).filter(function(c){ return TAG_COLORS.indexOf(c) >= 0; });
      cs = cs.filter(function(c, j){ return cs.indexOf(c) === j; });
      if (cs.length) clean[keys[i]] = cs;
    }
    localStorage.setItem("jh_tags", JSON.stringify(clean));
  } catch(e){} }
  function tagDotsHtml(href){
    var t = getTags()[href] || []; if (!t.length) return "";
    return t.map(function(c){ return '<i class="jhtag-d" style="background:' + TAG_HEX[c] + '"></i>'; }).join("");
  }
  function toggleTag(href, color){
    var o = getTags(); var a = o[href] || []; var i = a.indexOf(color);
    if (i >= 0) a.splice(i, 1); else a.push(color);
    o[href] = a; setTags(o); queueSync(); favsChanged();
    var ds = document.querySelectorAll('.jhtag-dots[data-dots="' + href + '"]');
    for (var j = 0; j < ds.length; j++) ds[j].innerHTML = tagDotsHtml(href);
    if (activeTagFilter && lastM) render(lastM); else buildTagFilter();
  }
  function toggleFav(h){ var f = getFavs(); var i = f.indexOf(h); if (i >= 0) f.splice(i, 1); else f.unshift(h); setFavs(f); queueSync(); favsChanged(); }
  /* Khalid 2026-12-15: GO stars and colour-tags its commands in this same store (account-synced), so a
     command starred on the GO page shows in this side bar's Favorites with its colour, and the other way round. */
  function favsChanged(){ try { window.dispatchEvent(new Event("jh-favs-changed")); } catch(e){} }
  function setFavColor(h, color){
    if (!h || typeof h !== "string") return;
    var f = getFavs(), i = f.indexOf(h), o = getTags();
    if (color === null) { if (i >= 0) f.splice(i, 1); delete o[h]; }
    else { if (i < 0) f.unshift(h); if (TAG_COLORS.indexOf(color) >= 0) o[h] = [color]; else delete o[h]; }
    setFavs(f); setTags(o); queueSync();
    if (lastM) render(lastM); else buildTagFilter();
    favsChanged();
  }
  window.jhNav = { favs: function(){ return getFavs(); }, tags: function(){ return getTags(); },
    colors: function(){ return TAG_COLORS.map(function(c){ return { key: c, hex: TAG_HEX[c] }; }); },
    set: setFavColor };


  // ── theme + per-user sync (ops 3157) ────────────────────────────────
  function getTheme(){ try { return localStorage.getItem("jh_theme") || "dark"; } catch(e){ return "dark"; } }
  function setTheme(t, fromServer){
    if (t !== "light" && t !== "dark") return;
    try { localStorage.setItem("jh_theme", t); localStorage.setItem("jh_theme_ts", String(Date.now())); } catch(e){}
    try { document.documentElement.setAttribute("data-theme", t); } catch(e){}
    var b = document.getElementById("jhnav-themebtn");
    if (b) b.textContent = (t === "light" ? "\u263E Dark mode" : "\u2600 Light mode");
    if (!fromServer) queueSync();
  }
  window.__jhTheme = { get: getTheme, set: setTheme };

  function sbToken(){
    try {
      for (var i = 0; i < localStorage.length; i++) {
        var k = localStorage.key(i);
        if (/^sb-.*-auth-token$/.test(k)) {
          var v = JSON.parse(localStorage.getItem(k) || "null");
          if (!v) return null;
          return v.access_token || (v.currentSession && v.currentSession.access_token) || null;
        }
      }
    } catch(e){}
    return null;
  }
  var SYNC_URL = "https://justhodl-data-proxy.raafouis.workers.dev/userdata/self";
  var syncTimer = null;
  function queueSync(){ if (!sbToken()) return; clearTimeout(syncTimer); syncTimer = setTimeout(pushSync, 1500); }
  /* Dec 17: page lists that follow the account to every device (my-heatmap.html). Each value is a JSON object with its own ts;
     the newer copy wins on both sides. Pages read window.__jhUserSync and listen for the "jh-usersync" event. */
  var SYNC_EXTRA = { myheat: "jh_myheat", navicons: "jh_navicons" /* Khalid 2026-12-19: his icon order, shared with the Windows app */,
    watchicons: "jh-watch-pins" /* Khalid 2026-12-27: his order of the watchlist icons at the right edge (jh-watch-rail.js) */,
    folio: "jh-portfolio-mix" /* Khalid 2026-12-22: his own portfolios (portfolio-engine.html), private to his account */,
    shares: "jh-my-shares" /* Khalid 2026-12-28: the shares he holds (jh-my-shares.js, portfolio-engine.html), private to his account */,
    xdesk: "jh_xdesk" /* Khalid 2026-12-24: the X accounts, lists and searches he picked (x-desk.html), private to his account */,
    fundscreens: "jh-fund-screens", indscreens: "jh-indicator-screens" /* 2027-01-01: the screens he saved (fund-screener.html, indicator-screener.html) */,
    compare: "jh-compare-graphs" /* Khalid 2027-01-01: the comparisons he saved (compare-graphs.html), private to his account */,
    xposts: "jh_xposts" /* Khalid 2026-12-31: the posts he sent to X, to come back to their replies, private to his account */ };
  function getExtras(){
    var o = {};
    for (var k in SYNC_EXTRA) { try { var v = JSON.parse(localStorage.getItem(SYNC_EXTRA[k]) || "null"); if (v && typeof v === "object") o[k] = v; } catch(e){} }
    return o;
  }
  function mergeExtras(rx){
    var pushBack = false; rx = (rx && typeof rx === "object") ? rx : {};
    for (var k in SYNC_EXTRA) {
      try {
        var r = rx[k], l = JSON.parse(localStorage.getItem(SYNC_EXTRA[k]) || "null");
        var rts = r && typeof r === "object" ? +r.ts || 0 : -1, lts = l && typeof l === "object" ? +l.ts || 0 : -1;
        if (rts > lts) {
          localStorage.setItem(SYNC_EXTRA[k], JSON.stringify(r));
          try { window.dispatchEvent(new CustomEvent("jh-usersync", { detail: { key: k } })); } catch(e){}
        } else if (lts > rts && lts > 0) pushBack = true;
      } catch(e){}
    }
    return pushBack;
  }
  window.__jhUserSync = { push: function(){ queueSync(); }, pull: function(){ pullSync(); }, signedIn: function(){ return !!sbToken(); } };
  function pushSync(){
    var t = sbToken(); if (!t) return;
    var blob = { v: 1, favs: getFavs(), theme: getTheme(), tags: getTags() /* ops 3368 */, ext: getExtras(), updated_at: Date.now() };
    try {
      fetch(SYNC_URL, { method: "PUT",
        headers: { "Content-Type": "application/json", "Authorization": "Bearer " + t },
        body: JSON.stringify(blob) }).catch(function(){});
    } catch(e){}
  }
  function pullSync(){
    var t = sbToken(); if (!t) return;
    try {
      fetch(SYNC_URL, { headers: { "Authorization": "Bearer " + t } })
        .then(function(r){ return r.ok ? r.json() : null; })
        .then(function(b){
          if (!b) return;
          if (b.empty) return pushSync();
          try {
            var local = getFavs();
            var remote = (b.favs || []).filter(function(x){ return typeof x === "string"; });
            var merged = remote.concat(local.filter(function(x){ return remote.indexOf(x) < 0; }));
            setFavs(merged);
            /* ops 3368: tags union-merge per page — remote \u222a local, never shrink */
            var tagsGrew = false;
            try {
              var rT = (b.tags && typeof b.tags === "object") ? b.tags : {};
              var lT = getTags(); var mT = {};
              var ks = Object.keys(rT).concat(Object.keys(lT));
              for (var ti = 0; ti < ks.length; ti++) {
                var k = ks[ti]; if (mT[k]) continue;
                var u = (rT[k] || []).slice();
                (lT[k] || []).forEach(function(c){ if (u.indexOf(c) < 0) { u.push(c); tagsGrew = true; } });
                if (u.length) mT[k] = u;
              }
              setTags(mT);
            } catch(e){}
            var localTs = 0; try { localTs = +(localStorage.getItem("jh_theme_ts") || 0); } catch(e){}
            if (b.theme && (b.updated_at || 0) > localTs) setTheme(b.theme, true);
            if (lastM) render(lastM);
            favsChanged();
            var extBack = mergeExtras(b.ext);
            if (merged.length !== remote.length || tagsGrew || extBack) pushSync();
          } catch(e){}
        }).catch(function(){});
    } catch(e){}
  }

  // ── account + favorites-sync surface (ops 3292): favorites are
  //    ACCOUNT-BACKED via /userdata; this makes sign-in reachable from
  //    every page so sync actually happens. Reuses auth.js (no rebuild).
  function jwtEmail(t){
    try { var p = JSON.parse(atob(t.split(".")[1].replace(/-/g,"+").replace(/_/g,"/")));
          return p.email || null; } catch(e){ return null; }
  }
  var authLoading = false;
  function ensureAuth(cb){
    if (window.JustHodlAuth) { try { window.JustHodlAuth.init(); } catch(e){} cb && cb(); return; }
    if (authLoading) { var w=setInterval(function(){ if(window.JustHodlAuth){clearInterval(w); cb&&cb();} },200); return; }
    authLoading = true;
    function load(src, next){ var sc=document.createElement("script"); sc.src=src; sc.onload=next;
      sc.onerror=function(){ authLoading=false; }; document.head.appendChild(sc); }
    load("/auth-config.js?v=d35cea03", function(){
      load("https://cdn.jsdelivr.net/npm/@supabase/supabase-js@2", function(){
        load("/auth.js?v=c4675b92", function(){
          try { window.JustHodlAuth.init(); } catch(e){}
          try { window.JustHodlAuth.onChange(function(){ renderAccount(); pullSync(); }); } catch(e){}
          cb && cb();
        });
      });
    });
  }
  function renderAccount(){
    var el = document.getElementById("jhnav-account"); if (!el) return;
    var t = sbToken(), app = (function () { try { var d = window.jhDesktop || (window.top !== window && window.top.jhDesktop); return !!(d && typeof d.link === "function"); } catch (e) { return false; } })();   /* Khalid 2026-12-25: no sign-in in the Windows app */
    if (app && !t) { el.innerHTML = ""; return; }
    if (t) {
      var em = jwtEmail(t) || "signed in";
      el.innerHTML = '<div style="display:flex;align-items:center;gap:8px;font-size:11px;color:#8a836f;padding:2px 2px">'
        + '<span style="width:7px;height:7px;border-radius:50%;background:#6fce8a;flex:none"></span>'
        + '<span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;flex:1" title="favorites + theme sync to your account">' + em + '</span>'
        + '<a href="/settings.html" title="Account & settings" style="color:#F0B429;text-decoration:none;flex:none;margin-right:2px">\u2699</a>'
        + (app ? '' : '<a href="#" id="jhnav-signout" style="color:#3A3628;text-decoration:none;flex:none">sign out</a>') + '</div>';
      var so = document.getElementById("jhnav-signout");
      if (so) so.addEventListener("click", function(e){ e.preventDefault();
        ensureAuth(function(){ window.JustHodlAuth.signOut().then(function(){ renderAccount(); }); }); });
    } else {
      el.innerHTML = '<button id="jhnav-signin" style="width:100%;background:#12110C;border:1px solid #17150E;border-radius:8px;padding:9px 11px;color:#F0B429;font-size:12px;cursor:pointer;font-family:inherit">\u2605 Sign in \u2014 sync favorites across devices</button>';
      var si = document.getElementById("jhnav-signin");
      if (si) si.addEventListener("click", function(){ ensureAuth(function(){ window.JustHodlAuth.openSignIn(); }); });
    }
  }

  /* Khalid 2026-12-19 15:22 UTC: "Put an icon for each tools category below go and other icosn also i should be able to drag
     and change icons location". Under GO: Chart and one icon per tools category (jh-tool-cats.js, the same set as the Windows
     app's left bar). A tap opens the category's pages right under the icons; drag with the mouse, or on a phone press and hold
     then drag, to move an icon. His order is kept in this browser (jh_navicons), in his account when signed in, and in the app. */
  var tilesPending = false, openTile = "";
  function TC() { return window.JHToolCats || null; }
  function loadToolCats() {
    if (TC() || document.querySelector("script[src*='jh-tool-cats.js']")) return;
    var sc = document.createElement("script"); sc.src = "/jh-tool-cats.js?v=20261230t"; sc.defer = true;
    sc.onload = function () { if (lastM) render(lastM); syncAppOrder(); };
    (document.head || document.documentElement).appendChild(sc);
    /* each tool's test verdict (2026-12-21): the category panels show proven tools first and the ones with no edge last */
    var again = function () { if (openTile && lastM && !document.documentElement.classList.contains("jh-dragging")) render(lastM); };
    if (window.JHToolVerdicts) { window.JHToolVerdicts.on(again); return; }
    var sv = document.createElement("script"); sv.src = "/jh-tool-verdicts.js?v=20261221a"; sv.defer = true;
    sv.onload = function () { if (window.JHToolVerdicts) window.JHToolVerdicts.on(again); };
    (document.head || document.documentElement).appendChild(sv);
  }
  /* Khalid 2026-12-27: "add a design for my tradingview watchlist just like GO Design": his watchlists as icons behind a handle at the right
     edge, opposite this one, colors first. The Windows app and the chart have them as a bar already (jh-watch-rail.js decides). */
  function loadWatchMenu() {
    var go = function () { var W = window.JHWatchRail; if (!W || !W.menu) return; W.menu(); W.onKeep(function (p) { queueSync(); try { if (window.jhDesktop && window.jhDesktop.setWatchIcons) window.jhDesktop.setWatchIcons(p); } catch (e) {} });
      try { if (window.jhDesktop && window.jhDesktop.watchIcons) window.jhDesktop.watchIcons().then(function (a) { if (!a) return; if (W.take(a)) queueSync(); else if (W.pins().ts > (+a.ts || 0)) window.jhDesktop.setWatchIcons(W.pins()); }).catch(function () {}); } catch (e) {} };
    /* the names he gave his tickers and lists (jh-names.js, 2026-12-28), before the menu that shows them */
    if (!window.JHNames && !document.querySelector("script[src*='jh-names.js']")) { var nj = document.createElement("script"); nj.src = "/jh-names.js?v=20261228-1"; nj.async = false; (document.head || document.documentElement).appendChild(nj); }
    if (window.JHWatchRail) { go(); return; }
    var on = document.querySelector("script[src*='jh-watch-rail.js']");
    if (!on) { on = document.createElement("script"); on.src = "/jh-watch-rail.js?v=20261228-2"; on.async = false; (document.head || document.documentElement).appendChild(on); }
    on.addEventListener("load", go);
  }
  function getIconRec() { try { var o = JSON.parse(localStorage.getItem("jh_navicons") || "null"); return o && typeof o === "object" ? o : { order: [], ts: 0 }; } catch (e) { return { order: [], ts: 0 }; } }
  function setIconRec(rec, quiet) {
    var t = TC(); rec = t ? t.clean(rec) : rec;
    try { localStorage.setItem("jh_navicons", JSON.stringify(rec)); } catch (e) {}
    if (!quiet) { queueSync(); try { if (window.jhDesktop && window.jhDesktop.setIconOrder) window.jhDesktop.setIconOrder(rec); } catch (e) {} }
  }
  /* inside the Windows app: the newer of the app's order and this browser's wins */
  function syncAppOrder() {
    try {
      var d = window.jhDesktop; if (!d || !d.iconOrder || !TC()) return;
      d.iconOrder().then(function (a) {
        if (!a) return; var l = TC().clean(getIconRec()), r = TC().clean(a);
        if (r.ts > l.ts) { setIconRec(r, true); queueSync(); if (lastM) render(lastM); }
        else if (l.ts > r.ts) d.setIconOrder(l);
      }).catch(function () {});
    } catch (e) {}
  }
  function tileDefs() {
    var t = TC(), defs = [{ id: "home", label: "Chart", href: "/chart.html", rgb: "34,197,94",
      svg: '<svg class="ic" viewBox="0 0 24 24" aria-hidden="true"><path d="M4 19h16"/><path d="M7 15v-4M7 8V6"/><rect x="5.5" y="8" width="3" height="7"/><path d="M12 17v-3M12 8V5"/><rect x="10.5" y="8" width="3" height="6"/><path d="M17 13v-2M17 6V4"/><rect x="15.5" y="6" width="3" height="5"/></svg>',
      tip: "The chart" }];
    (t ? t.cats : []).forEach(function (c) { var dd = { id: c.id, label: c.label, rgb: c.rgb, svg: t.svg(c.icon), tip: c.tip, cat: c }; if (c.open) dd.href = c.open; defs.push(dd); }); // first places: the ones marked top right under GO, his AI icons right under Chart (firstOrder)
    return t ? t.firstOrder(defs.map(function (d) { return d.id; })).map(function (id) { return defs.filter(function (d) { return d.id === id; })[0]; }) : defs;
  }
  /* a category's pages: grouped by test verdict when the verdicts are known, its plain list otherwise. Every link is always there. */
  function catLinksHtml(cat, here) {
    var a = function (href, title, x) { return '<a class="jhnav-tlink' + (href.split("#")[0] === here ? " jhnav-here" : "") + '" href="' + esc(href) + '">' + escText(title) + (x && window.JHToolVerdicts ? window.JHToolVerdicts.badge(x) : "") + "</a>"; };
    var g = window.JHToolVerdicts && window.JHToolVerdicts.groupCat(cat);
    if (!g) return cat.links.map(function (l) { return a(l[0], l[1]); }).join("");
    return g.map(function (k) {
      return '<div class="jhnav-tgrp" data-tv="' + k.key + '"><div class="jhnav-tgh">' + escText(k.title) + " <i>" + k.items.length + "</i></div>"
        + k.items.map(function (it) { return a(it.href, it.title, k.key === "proven" || k.key === "risk" ? null : it.x); }).join("") + "</div>";
    }).join("");
  }
  function tilesHtml() {
    var t = TC(); if (!t) return "";
    var defs = tileDefs(), by = {}; defs.forEach(function (d) { by[d.id] = d; });
    var rec = getIconRec(), ids = t.order(defs.map(function (d) { return d.id; }), rec.order);
    var here = (location.pathname || "/").replace(/\/$/, "") || "/";
    var h = '<div class="jhnav-tiles" id="jhnav-tiles">';
    ids.forEach(function (id) {
      var d = by[id]; if (!d) return;
      var tip = d.tip + "\nDrag to move it (on a phone: press and hold, then drag).";
      var attrs = ' data-icon="' + esc(d.id) + '" style="--qc:' + d.rgb + '" title="' + escText(tip) + '"';
      if (d.href) h += '<a class="jhnav-tile' + (d.href.split("#")[0] === here ? " jhnav-here" : "") + '" href="' + d.href + '"' + attrs + ' draggable="false">' + d.svg + "<span>" + escText(d.label) + "</span></a>";
      else h += '<button type="button" class="jhnav-tile' + (openTile === d.id ? " on" : "") + '"' + attrs + ">" + d.svg + "<span>" + escText(d.label) + "</span></button>";
    });
    h += "</div>";
    var oc = openTile && by[openTile] && by[openTile].cat;
    if (oc) {
      h += '<div class="jhnav-tpanel" style="--qc:' + oc.rgb + '"><div class="jhnav-tph">' + escText(oc.label) + '<span class="jhnav-tpx" data-tclose="1" title="Close">\u00d7</span></div>'
        + '<div class="jhnav-tpn">' + escText(oc.note || "") + "</div>"
        + catLinksHtml(oc, here) + "</div>";
    }
    if ((rec.order || []).length) h += '<button type="button" class="jhnav-treset" data-treset="1" title="Put every icon back in its first place">\u21ba Default icon order</button>';
    return h;
  }
  function wireTiles(box) {
    if (!box.__jhTilesWired) { box.__jhTilesWired = true;
    box.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("button.jhnav-tile, [data-tclose], [data-treset]"); if (!b) return;
      e.preventDefault();
      if (b.hasAttribute("data-treset")) { setIconRec({ order: [], ts: Date.now() }); openTile = ""; }
      else if (b.hasAttribute("data-tclose")) openTile = "";
      else { var id = b.getAttribute("data-icon"); openTile = openTile === id ? "" : id; }
      if (lastM) render(lastM);
    }); }
    var t = TC(); if (!t || box.__jhDragSort) return;
    t.dragSort(box, { item: ".jhnav-tile", idOf: function (el) { return el.getAttribute("data-icon"); }, scroller: drawer,
      onEnd: function (changed, ids) { if (changed) setIconRec({ order: ids, ts: Date.now() }); if ((changed || tilesPending) && lastM) render(lastM); } });
  }
  function onUserSync(e) {
    if (e.detail && e.detail.key === "watchicons") { try { if (window.jhDesktop && window.jhDesktop.setWatchIcons && window.JHWatchRail) window.jhDesktop.setWatchIcons(window.JHWatchRail.pins()); } catch (x) {} return; }
    if (!e.detail || e.detail.key !== "navicons") return;
    try { if (window.jhDesktop && window.jhDesktop.setIconOrder) window.jhDesktop.setIconOrder(getIconRec()); } catch (x) {}
    if (lastM) render(lastM);
  }

  function render(m) {
    lastM = m;
    var here = (location.pathname || "/").replace(/\/$/, "") || "/";
    var groupsEl = document.getElementById("jhnav-groups");
    var countEl = document.getElementById("jhnav-count");
    if (countEl) countEl.textContent = m.n_pages + " pages";
    var favs = getFavs();
    var titleByHref = {};
    (m.categories || []).forEach(function (c) { (c.pages || []).forEach(function (p) { titleByHref[p.href] = p.title; }); });
    (m.folded || []).forEach(function (p) { titleByHref[p.href] = p.title; });   // a star on a page folded into another keeps its name
    function itemHtml(p) {
      var isHere = p.href === here;
      var on = favs.indexOf(p.href) >= 0;
      return '<a class="jhnav-item' + (isHere ? " jhnav-here" : "") + '" href="' + esc(p.href) + '">'
        + '<span class="jhnav-t">' + (m.title_encoding === "unicode_text" ? escText(p.title) : esc(p.title)) + (isHere ? " \u2014 you\u2019re here" : "") + '</span>'
        + (p.href !== "#" ? '<span class="jhtag-dots" data-dots="' + esc(p.href) + '">' + tagDotsHtml(p.href) + '</span>'
          + '<span class="jhnav-tagbtn" data-tag="' + esc(p.href) + '" title="Color tags">\ud83c\udfa8</span>' : "")
        + '<span class="jhnav-star' + (on ? " on" : "") + '" data-fav="' + esc(p.href) + '" title="' + (on ? "Unfavorite" : "Favorite") + '">' + (on ? "\u2605" : "\u2606") + '</span></a>';
    }
    /* Khalid 2026-12-15: "bloomberg go should be at the top page of my sidebar" - pinned above Favorites, never filtered away */
    var html = '<a class="jhnav-go' + (here === "/bb-go.html" || here === "/bb-go" ? " jhnav-here" : "") + '" href="/bb-go.html" title="Every engine by command">'
      + '<b>GO</b><span>Every engine by command</span></a>'
      + '<a class="jhnav-go jhnav-wl" href="/barometers.html#wl" title="Your TradingView watchlists, by color and by kind"><b>WL</b><span>Your watchlists</span></a>' /* Khalid 2026-12-16: "change the Bloomberg Go name to just GO" */;
    var favPages = favs.map(function (h) { var fm = /^\/chart\.html\?fn=([A-Z0-9]+)$/.exec(h); return { href: h, title: titleByHref[h] || (fm ? fm[1] + " <GO> on the chart" : h.replace(/^\//,"").replace(/\.html$/,"").replace(/-/g," ")) }; }); /* ops 3269: a star never vanishes even if the manifest misses the page */
    html += tilesHtml();
    if(!favs.length){favPages=[{href:'#',title:'No stars in THIS browser yet — favorites are per-browser; sign in on the browser that has them to sync (ops 3275)'}];}
    if (favPages.length) {
      html += '<div class="jhnav-group jhnav-gopen jhnav-favgroup">'
        + '<div class="jhnav-ghead"><span>\u2b50 Favorites <span class="jhnav-n">' + favPages.length + '</span></span><span class="jhnav-chev">\u25b8</span></div>'
        + '<div class="jhnav-items">' + favPages.map(itemHtml).join("") + '</div></div>';
    }
    (m.categories || []).forEach(function (cat, i) {
      var hasHere = (cat.pages || []).some(function (p) { return p.href === here; });
      if (hasHere) hereCatIndex = i;
      html += '<div class="jhnav-group' + (hasHere ? " jhnav-gopen" : "") + '" data-i="' + i + '">'
        + '<div class="jhnav-ghead"><span>' + esc(String(cat.name).replace(/^[^A-Za-z0-9]+ */,"")) + ' <span class="jhnav-n">' + cat.count + '</span></span><span class="jhnav-chev">\u25b8</span></div>'
        + '<div class="jhnav-items">' + (cat.pages || []).map(itemHtml).join("") + '</div>'
        + '</div>';
    });
    if (groupsEl.__jhDragActive && groupsEl.__jhDragActive()) { tilesPending = true; return; } /* an icon is being dragged: draw after the drop */
    tilesPending = false;
    groupsEl.innerHTML = html;
    wireTiles(groupsEl);
    if (!groupsEl.__jhFavWired) {
      groupsEl.__jhFavWired = true;
      groupsEl.addEventListener("click", function (e) {
        if (e.target && e.target.closest && e.target.closest(".jhnav-wl")) { var wm = window.JHWatchRail && window.JHWatchRail.menu && window.JHWatchRail.menu(); if (wm) { e.preventDefault(); close(); if (!wm.isOpen()) wm.open(); } return; }
        var tb = e.target && e.target.classList && e.target.classList.contains("jhnav-tagbtn") ? e.target : null;
        if (tb) { e.preventDefault(); e.stopPropagation(); openTagPop(tb.getAttribute("data-tag"), tb); return; }
        var st = e.target && e.target.classList && e.target.classList.contains("jhnav-star") ? e.target : null;
        if (!st) return;
        e.preventDefault(); e.stopPropagation();
        toggleFav(st.getAttribute("data-fav"));
        if (lastM) render(lastM);
      }, true);
    }
    var groups = groupsEl.querySelectorAll(".jhnav-group");
    for (var gi = 0; gi < groups.length; gi++) {
      (function (g) {
        g.querySelector(".jhnav-ghead").addEventListener("click", function () {
          g.classList.toggle("jhnav-gopen");
        });
      })(groups[gi]);
    }
    var search = document.getElementById("jhnav-search");
    function filterPages() {
      var q = search.value.toLowerCase();
      var gs = groupsEl.querySelectorAll(".jhnav-group");
      for (var i = 0; i < gs.length; i++) {
        var g = gs[i], any = false;
        var items = g.querySelectorAll(".jhnav-item");
        for (var j = 0; j < items.length; j++) {
          var it = items[j];
          var hit = !q || it.textContent.toLowerCase().indexOf(q) !== -1;
          it.style.display = hit ? "" : "none";
          if (hit) any = true;
        }
        g.classList.toggle("jhnav-gopen", q ? any : (g.getAttribute("data-i") == hereCatIndex));
        g.style.display = (q && !any) ? "none" : "";
      }
    }
    if (!search.__jhSearchWired) {
      search.__jhSearchWired = true;
      search.addEventListener("input", filterPages);
    }
    filterPages();
    /* ops 3368: tag filter strip + re-apply after the search pass runs */
    buildTagFilter(); applyTagFilter();
    if (!search.__jhTagWired) { search.__jhTagWired = true;
      search.addEventListener("input", function(){ applyTagFilter(); }); }
  }

  /* ops 3368: color-tag UI — filter chips + swatch popover */
  function buildTagFilter(){
    var el = document.getElementById("jhnav-tagfilter"); if (!el) return;
    var tags = getTags(), counts = {};
    TAG_COLORS.forEach(function(c){ counts[c] = 0; });
    Object.keys(tags).forEach(function(h){ (tags[h] || []).forEach(function(c){ counts[c]++; }); });
    el.innerHTML = TAG_COLORS.map(function(c){
      return '<span class="jhtag-chip' + (activeTagFilter === c ? " on" : "") + '" data-tf="' + c + '">'
        + '<i class="jhtag-d" style="background:' + TAG_HEX[c] + '"></i>' + (counts[c] || 0) + '</span>';
    }).join("") + (activeTagFilter ? '<span class="jhtag-chip jhtag-clear" data-tf="">\u2715</span>' : "");
    if (!el.__wired) { el.__wired = true;
      el.addEventListener("click", function(e){
        var ch = e.target.closest ? e.target.closest(".jhtag-chip") : null; if (!ch) return;
        var c = ch.getAttribute("data-tf") || null;
        activeTagFilter = (c && activeTagFilter !== c) ? c : null;
        if (lastM) render(lastM); else { buildTagFilter(); applyTagFilter(); }
      });
    }
  }
  function applyTagFilter(){
    var groupsEl = document.getElementById("jhnav-groups"); if (!groupsEl) return;
    if (!activeTagFilter) return; /* search pass already set base visibility */
    var tags = getTags();
    var gs = groupsEl.querySelectorAll(".jhnav-group");
    for (var i = 0; i < gs.length; i++) {
      var g = gs[i], any = false, items = g.querySelectorAll(".jhnav-item");
      for (var j = 0; j < items.length; j++) {
        var it = items[j];
        if (it.style.display === "none") continue; /* respect search hits */
        var st = it.querySelector(".jhnav-star");
        var href = st ? st.getAttribute("data-fav") : null;
        var hit = href && (tags[href] || []).indexOf(activeTagFilter) >= 0;
        it.style.display = hit ? "" : "none";
        if (hit) any = true;
      }
      g.style.display = any ? "" : "none";
      if (any) g.classList.add("jhnav-gopen");
    }
  }
  var tagPop = null;
  function closeTagPop(){ if (tagPop) { tagPop.style.display = "none"; tagPop.__href = null; } }
  function openTagPop(href, btn){
    if (!tagPop) {
      tagPop = document.createElement("div");
      tagPop.className = "jhtag-pop";
      document.body.appendChild(tagPop);
      document.addEventListener("click", function(e){
        if (tagPop.style.display !== "none" && !tagPop.contains(e.target)
            && !(e.target.classList && e.target.classList.contains("jhnav-tagbtn"))) closeTagPop();
      }, true);
      document.addEventListener("keydown", function(e){ if (e.key === "Escape") closeTagPop(); });
      tagPop.addEventListener("click", function(e){
        var sw = e.target.closest ? e.target.closest(".jhtag-sw") : null; if (!sw) return;
        e.preventDefault(); e.stopPropagation();
        toggleTag(tagPop.__href, sw.getAttribute("data-c"));
        renderTagPop();
      });
    }
    if (tagPop.__href === href && tagPop.style.display !== "none") { closeTagPop(); return; }
    tagPop.__href = href;
    renderTagPop();
    var r = btn.getBoundingClientRect();
    tagPop.style.display = "flex";
    var pw = 5 * 26 + 16;
    tagPop.style.top = Math.max(6, Math.min(window.innerHeight - 44, r.bottom + 6)) + "px";
    tagPop.style.left = Math.max(6, Math.min(window.innerWidth - pw - 6, r.left - pw + r.width)) + "px";
  }
  function renderTagPop(){
    if (!tagPop || !tagPop.__href) return;
    var on = getTags()[tagPop.__href] || [];
    tagPop.innerHTML = TAG_COLORS.map(function(c){
      return '<span class="jhtag-sw' + (on.indexOf(c) >= 0 ? " on" : "") + '" data-c="' + c + '" style="background:' + TAG_HEX[c] + '" title="' + c + '"></span>';
    }).join("");
  }

  function inject() {
    /* Khalid 2026-12-16 (tools like GO): Ctrl+G opens GO from any page, "?" lists every shortcut, GO shows recent pages */
    try {
      if (!window.__jhGoKeys && !document.querySelector("script[src*='jh-go-keys.js']")) {
        var gk = document.createElement("script"); gk.src = "/jh-go-keys.js?v=20261216"; gk.defer = true; document.head.appendChild(gk);
      }
    } catch (e) {}
    loadToolCats(); loadWatchMenu();
    try { window.addEventListener("jh-usersync", onUserSync); } catch (e) {}
    var styleEl = document.createElement("style");
    styleEl.textContent = CSS
      + ".jhnav-item{display:flex;justify-content:space-between;align-items:center;gap:8px}"
      + ".jhnav-item .jhnav-t{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}"
      + ".jhnav-star{flex:none;color:#3A3628;font-size:13px;padding:0 3px;cursor:pointer}"
      + ".jhnav-star.on{color:#F0B429}.jhnav-star:hover{color:#F0B429}"
      + ".jhnav-favgroup .jhnav-ghead{color:#F0B429}"
      + ".jhnav-go{display:flex;align-items:center;gap:9px;padding:9px 10px;margin:0 0 8px;border:1px solid #5a4a1e;border-radius:8px;background:#16130b;color:#e8e2d4;text-decoration:none;font-size:12.5px}"
      + ".jhnav-go b{font-family:'IBM Plex Mono',monospace;color:#0b0c0e;background:#F0B429;padding:2px 6px;border-radius:4px;font-size:11px;letter-spacing:.06em}"
      + ".jhnav-go span{font-weight:700}.jhnav-go i{margin-left:auto;font-style:normal;color:#8a836f;font-size:10.5px}"
      + ".jhnav-go:hover,.jhnav-go.jhnav-here{border-color:#F0B429}"
      + ".jhnav-wl{border-color:#24415f;background:#0b1420;margin-top:-2px}.jhnav-wl b{background:#4da3ff}.jhnav-wl:hover{border-color:#4da3ff}"
      /* Khalid 2026-12-19: Chart and the tools category icons under GO, draggable */
      + ".jhnav-tiles{display:grid;grid-template-columns:1fr 1fr;gap:5px;margin:0 0 8px}"
      + ".jhnav-tile{--qc:34,197,94;display:flex;align-items:center;gap:7px;min-width:0;min-height:34px;padding:4px 8px;border:1px solid rgba(var(--qc),.35);border-radius:8px;background:linear-gradient(90deg,rgba(var(--qc),.16),rgba(var(--qc),.04));color:#e8e2d4!important;font:600 11.5px/1.15 Inter,system-ui,sans-serif;text-decoration:none!important;cursor:pointer;text-align:left;user-select:none;-webkit-user-select:none;-webkit-touch-callout:none;touch-action:manipulation}"
      + ".jhnav-tile span{min-width:0;overflow-wrap:anywhere}"
      + ".jhnav-tile .ic{flex:none;width:16px;height:16px;fill:none;stroke:rgb(var(--qc));stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}"
      + ".jhnav-tile:hover{border-color:rgba(var(--qc),.75)}.jhnav-tile.on,.jhnav-tile.jhnav-here{border-color:rgba(var(--qc),.95);box-shadow:inset 3px 0 0 rgb(var(--qc))}"
      + ".jhnav-tile.jh-drag-src{opacity:.3;outline:1px dashed rgba(var(--qc),.9)}"
      + "html.jh-dragging,html.jh-dragging *{cursor:grabbing!important}"
      + ".jhnav-tpanel{margin:0 0 8px;border:1px solid rgba(var(--qc),.45);border-radius:8px;background:#100f0b;padding:6px}"
      + ".jhnav-tph{display:flex;align-items:center;font:700 12px Inter,system-ui,sans-serif;color:rgb(var(--qc));padding:2px 4px 4px}"
      + ".jhnav-tpx{margin-left:auto;cursor:pointer;color:#8a836f;font-size:15px;padding:0 4px}"
      + ".jhnav-tpn{font-size:10.5px;color:#8a836f;padding:0 4px 4px;line-height:1.35}"
      + ".jhnav-tlink{display:block;padding:5px 6px;font-size:12px;color:#c8c1b1;border-radius:6px;text-decoration:none}"
      + ".jhnav-tgh{font-size:10.5px;letter-spacing:.04em;color:#8d8674;padding:7px 6px 2px}.jhnav-tgh i{font-style:normal;opacity:.7}.jhnav-tgrp[data-tv=proven] .jhnav-tgh{color:#22c55e}.jhnav-tgrp[data-tv=risk] .jhnav-tgh{color:#38bdf8}.jhnav-tgrp[data-tv=ref] .jhnav-tlink{color:#8d8674}"
      + ".jhnav-tlink:hover{color:#C9942E;background:#12110C}.jhnav-tlink.jhnav-here{color:#6fce8a}"
      + ".jhnav-treset{display:block;width:100%;margin:-2px 0 8px;padding:3px 6px;font:11px Inter,system-ui,sans-serif;color:#8a836f;background:none;border:1px dashed #2a271c;border-radius:6px;cursor:pointer}"
      + ".jhnav-treset:hover{color:#e8e2d4}"
      /* ops 3368: color tags */
      + ".jhtag-dots{flex:none;display:inline-flex;gap:3px;align-items:center}"
      + ".jhtag-d{display:inline-block;width:7px;height:7px;border-radius:50%}"
      + ".jhnav-tagbtn{flex:none;font-size:11px;padding:0 2px;cursor:pointer;opacity:.35;filter:grayscale(1)}"
      + ".jhnav-item:hover .jhnav-tagbtn,.jhnav-tagbtn:hover{opacity:1;filter:none}"
      + ".jhtag-filter{display:flex;gap:6px;align-items:center;margin:8px 0 2px;flex-wrap:wrap}"
      + ".jhtag-chip{display:inline-flex;align-items:center;gap:5px;font-size:10px;color:#8a836f;background:#12110C;border:1px solid #17150E;border-radius:20px;padding:3px 8px;cursor:pointer;font-family:ui-monospace,monospace}"
      + ".jhtag-chip.on{border-color:#F0B429;color:#e8e2d4}"
      + ".jhtag-clear{padding:3px 7px}"
      + ".jhtag-pop{position:fixed;z-index:2147483647;display:none;gap:8px;background:#0C0B09;border:1px solid #17150E;border-radius:10px;padding:8px;box-shadow:0 8px 28px rgba(0,0,0,.5)}"
      + ".jhtag-sw{width:18px;height:18px;border-radius:50%;cursor:pointer;border:2px solid transparent;box-sizing:border-box}"
      + ".jhtag-sw.on{border-color:#fff;box-shadow:0 0 0 2px rgba(255,255,255,.25)}";
    document.head.appendChild(styleEl);

    backdrop = document.createElement("div");
    backdrop.className = "jhnav-backdrop";

    handle = document.createElement("button");
    handle.className = "jhnav-handle";
    handle.type = "button";
    handle.title = "Search & browse all pages (Ctrl/Cmd+B)";
    handle.setAttribute("aria-label", "Open navigation");
    handle.setAttribute("aria-expanded", "false");
    handle.setAttribute("aria-controls", "jhnav-drawer");
    handle.textContent = "\u203a";

    drawer = document.createElement("div");
    drawer.className = "jhnav-drawer";
    drawer.id = "jhnav-drawer";
    drawer.setAttribute("role", "navigation");
    drawer.setAttribute("aria-label", "Page navigation");
    drawer.setAttribute("aria-hidden", "true");
    drawer.tabIndex = -1;
    drawer.inert = true;
    drawer.innerHTML =
      '<div class="jhnav-head"><span class="jhnav-dot"></span><span class="jhnav-brand">JustHodl<b>.AI</b></span><span class="jhnav-count" id="jhnav-count"></span></div>'
      + '<input class="jhnav-search" id="jhnav-search" aria-label="Search pages" placeholder="Search pages\u2026" autocomplete="off">'
      + '<div id="jhnav-tagfilter" class="jhtag-filter"></div>'
      + '<div id="jhnav-groups"></div>'
      + '<div style="margin-top:12px;border-top:1px solid #17150E;padding-top:10px">'
      +   '<button id="jhnav-themebtn" style="width:100%;background:#12110C;border:1px solid #17150E;border-radius:8px;padding:9px 11px;color:#8a836f;font-size:12px;cursor:pointer;font-family:inherit">theme</button>'
      +   '<div id="jhnav-account" style="margin-top:8px"></div>'
      + '</div>';

    document.body.appendChild(backdrop);
    document.body.appendChild(handle);
    document.body.appendChild(drawer);

    try {
      var tb = document.getElementById("jhnav-themebtn");
      if (tb) {
        tb.textContent = (getTheme() === "light" ? "\u263E Dark mode" : "\u2600 Light mode");
        tb.addEventListener("click", function(){ setTheme(getTheme() === "light" ? "dark" : "light"); });
      }
      renderAccount();
      if (sbToken()) { ensureAuth(function(){ setTimeout(function(){ renderAccount(); pullSync(); }, 400); }); }
      pullSync();
    } catch(e){}

    handle.addEventListener("click", toggle);
    backdrop.addEventListener("click", close);
    document.addEventListener("keydown", function (e) {
      if ((e.metaKey || e.ctrlKey) && (e.key === "b" || e.key === "B")) { e.preventDefault(); toggle(); }
      if (e.key === "Escape") close();
    });

    try{if(navigator.serviceWorker&&navigator.serviceWorker.getRegistrations)navigator.serviceWorker.getRegistrations().then(function(rs){rs.forEach(function(r){r.update();});});}catch(e){}
    /* ops 6592 (2026-10-21): the ops 3276 diag beacon (one Lambda URL call per page view per session) is gone - a crawler without session storage fired it ~5,000 times an hour and tripped the anomaly sentinel on justhodl-wl-series-api; telemetry belongs at the edge, not on a Function URL. */
    fetch("/nav-manifest.json?v="+Math.floor(Date.now()/36e5)) /* ops 3272: hourly bust — stale CDN hid new pages+stars */.then(function (r) { return r.ok ? r.json() : null; })
      .then(function (m) { if (m) render(m); })
      .catch(function () {});
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", inject);
  } else {
    inject();
  }
})();
