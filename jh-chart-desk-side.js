/* jh-chart-desk-side.js -- the chart's desks and pages live in a side tab, not on the top bar.
 *
 * Khalid (Dec 13 2026): "Put all the tabs and pages that are on top of chart to the side tab under TOP.
 * Only leave the chart ones as time frames, indicators etc."
 *
 * What it does
 *   - Khalid (Dec 13, 21:55 UTC): "You have Top icon on the right..it should be on the left side". So the "TOP" tab is the
 *     first (topmost) button of the left drawing-tools rail (#rail) and the panel opens on the left, beside that rail.
 *     The engine rewrites #rail's innerHTML when a tool changes, so an observer puts the tab back each time. On a phone,
 *     where the rail is hidden, the same tab sits in the symbol bar.
 *   - The tab opens a side panel that holds every desk button the engine draws in #tfbar (class .wsdesk),
 *     grouped, with a search box, plus the two page links that sat on top: Data (engine-data) and Pro (chart-pro).
 *   - The top bar keeps only what acts on the chart: time frames, views, chart type, change mode, scale,
 *     indicators, full screen, theme and settings.
 *   - Khalid (Dec 13, 18:41 UTC): "Remove tbe go bar. Remove compare and replay from there. Remove demand and supply from
 *     there and add them to indicators. Remove snapshot abd alwrt from there . Remove quick search from there , remove the
 *     go to date from there". Those controls are hidden on the top bar (CSS, so their keys still work: Ctrl+K, Ctrl+S, Space for replay,
 *     the symbol bar's + for compare, the rail's bell for alerts), and Demand / Supply become two rows of the Indicators menu.
 *   - Khalid (Dec 13, 18:55 UTC): "Remiver Data , file.from there . Add a visiable tab next to the tabs so that i can choose whether
 *     to keep them visible or not . They should be under the search bar on the own line and other chart icons should go next to
 *     search bar". So the symbol search block (#tv-symwrap) moves to the start of #tfbar, next to the chart icons; the chart tabs
 *     (#tabbar) show on their own line under it; a "Tabs" switch in the search block shows or hides that line (remembered in
 *     localStorage "jh-tabs-line"); Data and File go into the TOP panel's Pages group (Ctrl+Shift+O and dropping a file still work).
 *     The engine rewrites #tfbar's innerHTML on every redraw, so the observer puts the same search block (same nodes, same handlers)
 *     back at the front each time.
 *   - Khalid (Dec 13, 18:26 UTC): "Put all the icons thats on the drop down menu above the chart on a the side window under
 *     TOP and color tag them in orange color". So every icon moves, the Accum / Bottom / Dist marks included (their own
 *     group), and every entry in the panel carries an orange colour tag (#ff8f1f, the desktop app's Orange).
 *
 * How (no change to jh-chart-engine.js, jh-chart-tvrail.js or chart.html, which are byte-ledgered):
 *   The engine re-creates #tfbar on every interval or mode change and binds each desk button by id right after.
 *   A MutationObserver then MOVES the new buttons into their slots in the panel (the old copies are dropped),
 *   so every button keeps the exact click handler the engine gave it and still opens what it opened before.
 *   The ids stay in the page, so window.jhOpenWorkspace, the desktop app and tests that read ids are unaffected.
 *   window.jhDeskSide.open() / .close() / .toggle() are there for scripts and browser checks.
 *   Loaded by a small loader at the end of jh-chart-ai-desk.js.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhDeskSide) return;
  root.__jhDeskSide = true;
  var doc = root.document;

  // Nothing stays on top: Khalid asked for all the icons to move (the marks get their own group).
  var KEEP_ON_TOP = {};
  var ORANGE = "#ff8f1f";

  // Groups follow the desktop app's menu sections. A desk the engine adds later and that is not listed here
  // still moves; it lands in "More desks", in the engine's order.
  // Khalid (Dec 14, 00:04 UTC): "Put all the different hear maps under TOP tab". Every heat map and map desk is gathered in the
  // first group, with the heat map pages that had no button on the chart (HEAT_PAGES below, each opens in a new tab).
  var GROUPS = [
    ["Heat maps", ["btn-heat", "btn-rmap", "btn-corm", "btn-gmac", "btn-gcyc", "btn-data", "hm-mmap", "hm-ind", "hm-xa", "hm-sig", "hm-cry"]],
    ["Stocks", ["btn-ldr", "btn-str", "btn-rsch", "btn-val", "btn-eva", "btn-svol", "btn-brd", "btn-rev", "btn-etf"]],
    ["Smart money and flows", ["btn-smfp", "btn-instm", "btn-13f", "btn-ins", "btn-flows", "btn-mflow", "btn-cot", "btn-ftd", "btn-brw", "btn-hbf"]],
    ["Marks on this chart", ["btn-acc", "btn-bot", "btn-dist"]],
    ["Setups", ["btn-snip", "btn-wysc", "btn-bc", "btn-capit", "btn-spr", "btn-nr", "btn-pump", "btn-opta"]],
    ["Macro and economy", ["btn-macro", "btn-grec", "btn-indc", "btn-mfg", "btn-unemp", "btn-cal"]],
    ["Rates, credit and money", ["btn-bnd", "btn-auc", "btn-cbe", "btn-cbond", "btn-cds", "btn-bofa", "btn-sov", "btn-usd", "btn-soma", "btn-repo", "btn-plumb", "btn-liq", "btn-coc", "btn-can"]],
    ["World and trade", ["btn-gm", "btn-tic", "btn-bis", "btn-euro", "btn-geo", "btn-port", "btn-ptrd", "btn-twn", "btn-wsts", "btn-kor"]],
    ["Crypto and alerts", ["btn-cryp", "btn-alrt"]]
  ];
  var HEAT_PAGES = [
    ["hm-mmap", "▦", "S&P 500 market map", "/market-map.html", "Every S&P 500 stock as a tile, sized by market value, coloured by the move"],
    ["hm-ind", "▦", "Industry heat map", "/heatmap.html", "Industries and sectors by performance"],
    ["hm-xa", "▦", "Cross-asset heat map", "/cross-asset.html", "Stocks, bonds, currencies and commodities side by side"],
    ["hm-sig", "▦", "Signal correlation heat map", "/signal-orthogonality.html", "How alike the system's signals are"],
    ["hm-cry", "▦", "Crypto heat map", "/crypto/", "Coins by move and size"]
  ];
  var GROUP_OF = {};
  GROUPS.forEach(function (g, i) { g[1].forEach(function (id) { GROUP_OF[id] = i; }); });

  var CSS =
    "#jh-ds{position:fixed;top:0;left:0;bottom:0;width:340px;max-width:100vw;z-index:47;display:none;flex-direction:column;" +
      "background:var(--bg,#131722);color:var(--fg,#d1d4dc);border-right:1px solid var(--line,#2a2e39);box-shadow:10px 0 28px rgba(0,0,0,.35);font-size:13px}" +
    "#jh-ds.on{display:flex}" +
    "#jh-ds .ds-hd{display:flex;align-items:center;gap:8px;padding:10px 12px 6px;font-weight:600;font-size:14px}" +
    "#jh-ds .ds-hd span{flex:1}" +
    "#jh-ds .ds-x{width:28px;height:28px;border-radius:4px;color:var(--mut,#787b86);font-size:18px;line-height:1;background:none;border:0;cursor:pointer}" +
    "#jh-ds .ds-x:hover{background:var(--raised,#2a2e39);color:var(--fg,#d1d4dc)}" +
    "#jh-ds .ds-q{margin:0 12px 8px;height:30px;padding:0 10px;border-radius:4px;border:1px solid var(--line,#2a2e39);background:var(--raised,#1e222d);color:inherit;font-size:13px;outline:none}" +
    "#jh-ds .ds-q:focus{border-color:#2962ff}" +
    "#jh-ds .ds-body{flex:1;overflow:auto;padding:0 8px 14px}" +
    "#jh-ds .ds-sec{margin:4px 0 8px}" +
    "#jh-ds .ds-sec.empty{display:none}" +
    "#jh-ds .ds-t{font-size:10px;letter-spacing:.07em;text-transform:uppercase;font-weight:700;color:var(--mut,#787b86);padding:8px 6px 4px}" +
    "#jh-ds .ds-grid{display:grid;grid-template-columns:1fr 1fr;gap:2px}" +
    "#jh-ds .ds-slot{display:block;min-width:0}" +
    "#jh-ds .ds-slot.off,#jh-ds .ds-slot:empty{display:none}" +
    "#jh-ds .ds-slot>button,#jh-ds .ds-slot>a{display:flex!important;flex-direction:row!important;align-items:center!important;justify-content:flex-start!important;" +
      "gap:8px!important;width:100%!important;min-width:0!important;height:32px!important;padding:0 8px!important;border-radius:4px!important;" +
      "background:none!important;border:0!important;color:var(--fg,#d1d4dc)!important;text-decoration:none!important;cursor:pointer;text-align:left;font:inherit!important;line-height:1.1!important;box-sizing:border-box}" +
    "#jh-ds .ds-slot>button::before,#jh-ds .ds-slot>a::before{content:'';flex:none;width:3px;align-self:stretch;margin:6px 0;border-radius:2px;background:" + ORANGE + "}" +
    "#jh-ds .ds-slot>button:hover,#jh-ds .ds-slot>a:hover,#jh-ds .ds-slot>button.on{background:var(--raised,#2a2e39)!important}" +
    "#jh-ds .ds-slot .g{flex:none;width:26px;text-align:center;font-size:14px!important;line-height:1!important;color:" + ORANGE + "!important;overflow:hidden;white-space:nowrap}" +
    "#jh-ds .ds-slot .l{flex:1;min-width:0;font-size:13px!important;letter-spacing:0!important;text-transform:none!important;font-weight:500!important;color:inherit!important;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}" +
    "#jh-ds .ds-none{display:none;padding:14px 8px;color:var(--mut,#787b86)}" +
    "#jh-ds.nohit .ds-none{display:block}" +
    "#jh-ds .ds-hd i{width:9px;height:9px;border-radius:50%;background:" + ORANGE + ";flex:none}" +
    "#rail #btn-desks-rail{flex:none;width:40px;height:28px;border-radius:4px;margin-bottom:3px;font-size:10px;font-weight:700;letter-spacing:.02em;color:" + ORANGE + ";background:none;border:0;cursor:pointer;padding:0}" +
    "#rail #btn-desks-rail:hover{background:#2a2e39}" +
    "#rail #btn-desks-rail.on{background:#2a2e39;color:" + ORANGE + ";box-shadow:inset 0 0 0 1px " + ORANGE + "}" +
    "#btn-desks-top{display:none;align-items:center;height:28px;padding:0 9px;border-radius:4px;font-size:12px;font-weight:700;color:" + ORANGE + ";background:var(--raised,#2a2e39);border:0;cursor:pointer;flex:none}" +
    "@media(max-width:720px){#btn-desks-top{display:inline-flex}#jh-ds{width:100vw;border-right:0}}" +
    /* Khalid, Dec 13 18:41 UTC: off the top bar. Hidden, not deleted, so the engine's bindings and the keyboard keys keep working. */
    "#tfbar #goyell,#tfbar #btn-go,#tfbar #btn-go+.sep,#tfbar #btn-cmp,#tfbar #btn-rep,#tfbar #btn-demand2,#tfbar #btn-supply2," +
      "#tfbar #btn-al,#tfbar #btn-al+.sep,#tfbar #btn-shot,#tfbar #btn-cmd,#tfbar #goto{display:none!important}" +
    /* Khalid, Dec 13 18:55 UTC: search and chart icons on one line, the tabs on their own line under it, with a show/hide switch. */
    "#app>#tfbar,#jh-ah-top>#tfbar{order:-2}#app>#tabbar,#jh-ah-top>#tabbar{order:-1}" +
    "html body #tfbar{height:auto!important;min-height:52px!important;align-items:center}" +
    "#tfbar>#tv-symwrap{height:44px;padding:0 8px 0 0;margin-right:6px;background:transparent;flex:none;gap:4px}" +
    "#tfbar #tv-symwrap .tv-symchip{padding:0 8px 0 4px;color:var(--fg,#d1d4dc);height:34px}" +
    "#tfbar #tv-symwrap .tv-iconbtn{padding:0;color:var(--fg,#d1d4dc)}" +
    "#tfbar #tv-symwrap label.tab-search{padding:0 10px}" +
    "#tfbar #tv-symwrap.searching{min-width:min(460px,92vw)}" +
    "#tfbar #tv-symwrap #jh-ah-unpin{margin:auto 2px;height:30px;font-size:0;padding:0 9px}" +
    "#tfbar #tv-symwrap #jh-ah-unpin::before{content:\"\\2922\";font-size:15px}" + /* icon only, so the bar fits one line on a 1440 px screen; its tooltip still says Full page */
    "#tfbar #tv-symwrap #jh-tabs-tog{height:30px;padding:0 9px;font-size:12px;border:1px solid var(--line,#2a2e39);border-radius:4px;color:var(--mut,#787b86);background:none;cursor:pointer;flex:none}" +
    "#tfbar #tv-symwrap #jh-tabs-tog.on{color:var(--fg,#d1d4dc);border-color:" + ORANGE + "}" +
    "html.jh-notabs body #tabbar{display:none!important}" +
    /* Dec 17 (Khalid 18:04 UTC: the top tabs should show the live price and the % change): full screen no longer hides the tab line (it slides
       in with the tool bar at the top edge), a phone drops the 1M / YTD extras so two or three tabs fit, and a price that moves flashes. */
    "@media (max-width:759px){#tabs .tab em.tperf{display:none!important}#tabs .tab{padding-left:10px!important;padding-right:8px!important}}" +
    "#tabs .tab span.up,#tabs .tab span.dn{font-variant-numeric:tabular-nums;font-weight:600;border-radius:3px;padding:1px 3px;transition:background-color .6s ease}" +
    "#tabs .tab span.jh-tq-flash-up{background:rgba(57,255,20,.28)}#tabs .tab span.jh-tq-flash-dn{background:rgba(255,23,68,.30)}";

  var OFF_TOP = ["goyell", "btn-go", "btn-cmp", "btn-rep", "btn-demand2", "btn-supply2", "btn-al", "btn-shot", "btn-cmd", "goto"];

  var panel = null, body = null, query = null, opener = null, observed = {};

  function el(id) { return doc.getElementById(id); }

  function addCss() {
    if (el("jh-ds-css")) return;
    var st = doc.createElement("style");
    st.id = "jh-ds-css";
    st.textContent = CSS;
    (doc.head || doc.documentElement).appendChild(st);
  }

  function section(title, key) {
    var s = doc.createElement("div");
    s.className = "ds-sec";
    s.setAttribute("data-sec", key);
    s.innerHTML = "<div class=ds-t></div><div class=ds-grid></div>";
    s.firstChild.textContent = title;
    body.appendChild(s);
    return s;
  }

  function build() {
    if (panel) return panel;
    panel = doc.createElement("aside");
    panel.id = "jh-ds";
    panel.setAttribute("aria-label", "Desks and pages");
    panel.innerHTML =
      "<div class=ds-hd><i title='Orange tag'></i><span>TOP · desks and pages</span><button type=button class=ds-x title='Close (Esc)' aria-label='Close'>×</button></div>" +
      "<input class=ds-q type=search placeholder='Find a desk or page' aria-label='Find a desk or page' autocomplete=off>" +
      "<div class=ds-body><div class=ds-none>Nothing matches.</div></div>";
    body = panel.querySelector(".ds-body");
    query = panel.querySelector(".ds-q");
    GROUPS.forEach(function (g, i) {
      var s = section(g[0], "g" + i);
      var grid = s.querySelector(".ds-grid");
      g[1].forEach(function (id) {
        var slot = doc.createElement("div");
        slot.className = "ds-slot";
        slot.setAttribute("data-slot", id);
        slot.setAttribute("data-tag", "orange");
        grid.appendChild(slot);
      });
    });
    HEAT_PAGES.forEach(function (h) {
      var slot = body.querySelector('.ds-slot[data-slot="' + h[0] + '"]');
      if (!slot) return;
      var a = doc.createElement("a");
      a.id = h[0]; a.href = h[3]; a.target = "_blank"; a.rel = "noopener"; a.title = h[4];
      a.innerHTML = "<span class=g></span><span class=l></span>";
      a.firstChild.textContent = h[1]; a.lastChild.textContent = h[2];
      slot.appendChild(a);
    });
    section("More desks", "more");
    // Spread and formula charts (Dec 14): one tap charts a ready-made ratio or spread; any formula can be typed in the symbol search.
    var fm = section("Spreads and ratios", "spreads").querySelector(".ds-grid");
    (root.jhFormulaPresets || []).forEach(function (p, i) {
      var slot = doc.createElement("div");
      slot.className = "ds-slot";
      slot.setAttribute("data-slot", "fm-" + i);
      slot.setAttribute("data-tag", "orange");
      var b = doc.createElement("button");
      b.type = "button"; b.title = p[1] + " · type any formula in the symbol search, e.g. XLK/SPY or US10Y - US02Y";
      b.innerHTML = "<span class=g>÷</span><span class=l></span>";
      b.lastChild.textContent = p[0];
      b.onclick = function () { root.dispatchEvent(new CustomEvent("jh-chart-open", { detail: { symbol: p[0] } })); };
      slot.appendChild(b);
      fm.appendChild(slot);
    });
    var pages = section("Pages", "pages").querySelector(".ds-grid");
    ["chart-data-sources", "jh-imp-btn", "jh-ds-pro"].forEach(function (id) {
      var slot = doc.createElement("div");
      slot.className = "ds-slot";
      slot.setAttribute("data-slot", id);
      slot.setAttribute("data-tag", "orange");
      pages.appendChild(slot);
    });
    panel.querySelector(".ds-x").onclick = function () { close(); };
    query.oninput = filter;
    query.onkeydown = function (e) {
      if (e.key === "Enter") {
        var first = panel.querySelector(".ds-slot:not(.off)>button,.ds-slot:not(.off)>a");
        if (first) { e.preventDefault(); first.click(); }
      }
    };
    // Opening a desk or a page closes the panel; the button's own handler still runs first.
    panel.addEventListener("click", function (e) {
      var t = e.target && e.target.closest ? e.target.closest(".ds-slot>button,.ds-slot>a") : null;
      if (t) setTimeout(close, 0);
    });
    // Appended last so the engine's getElementById finds the freshly drawn #tfbar copy, not the one in here.
    doc.body.appendChild(panel);
    return panel;
  }

  function slotFor(id) {
    var s = body.querySelector('.ds-slot[data-slot="' + id + '"]');
    if (s) return s;
    s = doc.createElement("div");
    s.className = "ds-slot";
    s.setAttribute("data-slot", id);
    s.setAttribute("data-tag", "orange");
    body.querySelector('[data-sec="more"] .ds-grid').appendChild(s);
    return s;
  }

  // Dec 17: in full page (html.jh-ah) the tool bar sits in #jh-ah-top, which jh-chart-autohide.js may add to <body> after this
  // panel. Then, when the engine redraws #tfbar and binds each desk button with getElementById, it finds the previous copy here
  // (earlier in the page) and binds that one, and the fresh copy that replaces it had no click handler: the desk button did
  // nothing until the next redraw. So the handler is carried over to the fresh copy, and the panel is kept after the tool bar.
  function place(node, id) {
    if (!node || !id) return false;
    var slot = slotFor(id);
    if (node.parentNode === slot) return false;
    var prev = slot.firstChild;
    if (prev && prev.id === node.id && typeof prev.onclick === "function" && typeof node.onclick !== "function") node.onclick = prev.onclick;
    while (slot.firstChild) slot.removeChild(slot.firstChild);   // the copy from the previous render
    slot.appendChild(node);
    return true;
  }
  function keepAfterBar() {
    var bar = el("tfbar");
    if (!panel || !bar || !panel.parentNode || typeof panel.compareDocumentPosition !== "function") return;
    if (panel.compareDocumentPosition(bar) & 4) doc.body.appendChild(panel);   // 4: the bar comes after the panel
  }

  function sweep() {
    if (!build()) return;
    keepAfterBar();
    var moved = false;
    var bar = el("tfbar");
    if (bar) {
      Array.prototype.slice.call(bar.querySelectorAll(".wsdesk")).forEach(function (b) {
        if (!b.id || KEEP_ON_TOP[b.id]) return;
        moved = place(b, b.id) || moved;
      });
    }
    var data = el("chart-data-sources");
    if (data && !panel.contains(data)) {
      if (!data.querySelector(".l")) {
        data.innerHTML = "<span class=g>⛁</span><span class=l>Chart data sources</span>";
      }
      moved = place(data, "chart-data-sources") || moved;
    }
    var file = el("jh-imp-btn");
    if (file && !panel.contains(file)) {
      file.innerHTML = "<span class=g>\u21ea</span><span class=l>Chart a file (CSV, JSON)</span>";
      moved = place(file, "jh-imp-btn") || moved;
    }
    layout();
    var tabs = el("tabs");
    var pro = tabs && tabs.querySelector("a.tab.pro");
    if (pro) {
      pro.classList.remove("tab");
      pro.id = "jh-ds-pro";
      pro.title = "Chart Pro: the full charting terminal";
      pro.innerHTML = "<span class=g>📈</span><span class=l>Chart Pro</span>";
      moved = place(pro, "jh-ds-pro") || moved;
    }
    tidy();
    if (moved) filter();
  }

  // A tab whose price or day change moves flashes green or red for a moment, so a live price is seen to be live.
  var tqLast = {};
  function tqNum(t) { var m = String(t || "").match(/^([0-9][0-9,]*\.?[0-9]*)/); return m ? parseFloat(m[1].replace(/,/g, "")) : NaN; }
  function tabFlash() {
    var strip = el("tabs");
    if (!strip) return;
    var tabs = strip.querySelectorAll(".tab[data-id]");
    for (var i = 0; i < tabs.length; i++) {
      var id = tabs[i].getAttribute("data-id"), sp = tabs[i].querySelector("span.up,span.dn");
      if (!sp) continue;
      var txt = sp.textContent, was = tqLast[id];
      tqLast[id] = txt;
      if (was == null || was === txt) continue;
      var a = tqNum(was), b = tqNum(txt), up = isFinite(a) && isFinite(b) ? b >= a : sp.classList.contains("up");
      (function (node, c) {
        node.classList.remove("jh-tq-flash-up", "jh-tq-flash-dn");
        node.classList.add(c);
        setTimeout(function () { node.classList.remove(c); }, 900);
      })(sp, up ? "jh-tq-flash-up" : "jh-tq-flash-dn");
    }
  }
  root.jhTabFlash = function () { return { seen: Object.keys(tqLast).length }; };
  function watchFlash() {
    var n = el("tabs");
    if (!n || observed.flash === n || typeof MutationObserver !== "function") return;
    observed.flash = n;
    tabFlash();
    new MutationObserver(function () { tabFlash(); }).observe(n, { childList: true, subtree: true, characterData: true });
  }

  function tabsOn() {
    try { return localStorage.getItem("jh-tabs-line") !== "0"; } catch (e) { return true; }
  }
  function paintTabs() {
    var on = tabsOn(), t = el("jh-tabs-tog");
    doc.documentElement.classList.toggle("jh-notabs", !on);
    if (t) {
      t.classList.toggle("on", on);
      t.setAttribute("aria-pressed", on ? "true" : "false");
      t.textContent = on ? "Tabs \u25b4" : "Tabs \u25be";
      t.title = on ? "Hide the chart tabs line" : "Show the chart tabs line";
    }
  }
  function layout() {
    var wrap = el("tv-symwrap"), bar = el("tfbar");
    if (!wrap || !bar) return;
    if (!el("jh-tabs-tog")) {
      var t = doc.createElement("button");
      t.type = "button"; t.id = "jh-tabs-tog";
      t.onclick = function (e) {
        e.stopPropagation();
        try { localStorage.setItem("jh-tabs-line", tabsOn() ? "0" : "1"); } catch (e2) {}
        paintTabs();
        try { root.dispatchEvent(new Event("resize")); } catch (e3) {}
      };
      wrap.appendChild(t);
      paintTabs();
    }
    var top = el("btn-desks-top");
    if (top && top.parentNode !== wrap) wrap.insertBefore(top, wrap.firstChild);
    var un = el("jh-ah-unpin");
    if (un && un.parentNode !== wrap) wrap.appendChild(un);
    if (wrap.parentNode !== bar || bar.firstChild !== wrap) {
      var focused = doc.activeElement;
      bar.insertBefore(wrap, bar.firstChild);
      if (focused && wrap.contains(focused) && doc.activeElement !== focused) { try { focused.focus({ preventScroll: true }); } catch (e) {} }
    }
  }

  function tidy() {
    Array.prototype.slice.call(body.querySelectorAll(".ds-sec")).forEach(function (s) {
      var any = s.querySelector(".ds-slot>button,.ds-slot>a");
      s.classList.toggle("empty", !any);
    });
  }

  function filter() {
    if (!panel) return;
    var q = String(query.value || "").trim().toLowerCase();
    var hits = 0;
    Array.prototype.slice.call(body.querySelectorAll(".ds-slot")).forEach(function (slot) {
      var n = slot.firstElementChild;
      if (!n) return;
      var text = ((n.textContent || "") + " " + (n.getAttribute("title") || "")).toLowerCase();
      var ok = !q || text.indexOf(q) >= 0;
      slot.classList.toggle("off", !ok);
      if (ok) hits++;
    });
    Array.prototype.slice.call(body.querySelectorAll(".ds-sec")).forEach(function (s) {
      if (s.classList.contains("empty")) return;
      s.style.display = s.querySelector(".ds-slot:not(.off)>button,.ds-slot:not(.off)>a") ? "" : "none";
    });
    panel.classList.toggle("nohit", hits === 0);
  }

  function visible(node) {
    if (!node) return null;
    var r = node.getBoundingClientRect();
    if (!r.width || !r.height || r.left >= root.innerWidth || r.right <= 0) return null;
    return r;
  }

  function position() {
    if (root.innerWidth <= 720) { panel.style.top = "0px"; panel.style.left = "0px"; return; }
    var rail = visible(el("rail"));
    var left = rail ? Math.max(0, Math.round(rail.right)) : 0;
    var top = 0;
    if (!doc.documentElement.classList.contains("jh-ah")) {
      var row = rail ? rail : visible(el("tfbar"));
      top = row ? Math.max(0, Math.round(rail ? row.top : row.bottom)) : 0;
    }
    panel.style.left = left + "px";
    panel.style.top = top + "px";
  }

  function mark(on) {
    ["btn-desks-rail", "btn-desks-top"].forEach(function (id) {
      var b = el(id);
      if (b) { b.classList.toggle("on", on); b.setAttribute("aria-expanded", on ? "true" : "false"); }
    });
  }

  function open(from) {
    sweep();
    opener = from || null;
    position();
    panel.classList.add("on");
    mark(true);
    if (root.innerWidth > 720) { try { query.focus({ preventScroll: true }); } catch (e) { query.focus(); } }
  }
  function close() {
    if (!panel || !panel.classList.contains("on")) return;
    panel.classList.remove("on");
    query.value = "";
    filter();
    mark(false);
    opener = null;
  }
  function toggle(from) { if (panel && panel.classList.contains("on")) close(); else open(from); }

  function railButton() {
    var rail = el("rail");
    if (!rail || el("btn-desks-rail")) return;
    var b = doc.createElement("button");
    b.type = "button";
    b.id = "btn-desks-rail";
    b.title = "TOP: every desk and page that used to sit on the top bar";
    b.setAttribute("aria-label", "Desks and pages");
    b.setAttribute("aria-expanded", "false");
    b.textContent = "TOP";
    b.onclick = function (e) { e.stopPropagation(); toggle(b); };
    rail.insertBefore(b, rail.firstChild);
  }

  function topButton() {
    var bar = el("tabbar");
    if (!bar || el("btn-desks-top")) return;
    var b = doc.createElement("button");
    b.type = "button";
    b.id = "btn-desks-top";
    b.title = "TOP: every desk and page that used to sit on the top bar";
    b.setAttribute("aria-label", "Desks and pages");
    b.setAttribute("aria-expanded", "false");
    b.textContent = "TOP";
    b.onclick = function (e) { e.stopPropagation(); toggle(b); };
    var tabs = el("tabs");
    if (tabs && tabs.parentNode === bar) bar.insertBefore(b, tabs); else bar.appendChild(b);
  }

  function watch(id) {
    var n = el(id);
    if (!n || observed[id] === n || typeof MutationObserver !== "function") return;
    observed[id] = n;
    new MutationObserver(function () { sweep(); }).observe(n, { childList: true });
  }

  /* Demand and Supply move from the top bar into the Indicators menu (Khalid, Dec 13 18:41 UTC). The rows press the same
     switches the old buttons pressed (window.jhToggleDemand / jhToggleSupply from jh-chart-sd-ui.js). */
  function sdOn(side) {
    var b = el(side === "demand" ? "btn-demand-rail" : "btn-supply-rail");
    if (b) return b.classList.contains("on");
    var s = root.__jhSdShow || {};
    return !!s[side];
  }
  function sdPaint(btn, side) {
    var on = sdOn(side);
    btn.parentNode.className = "irow" + (on ? " on" : "");
    btn.textContent = (on ? "\u2713  " : "") + (side === "demand" ? "Demand zones" : "Supply zones");
  }
  function sdRows() {
    var m = el("menu");
    if (!m || !m.querySelector("[data-tog]") || m.querySelector("[data-jhsd]")) return;
    var anchor = m.querySelector("[data-fib]");
    if (!anchor) return;
    var lab = doc.createElement("div");
    lab.className = "lab";
    lab.setAttribute("data-jhsd", "lab");
    lab.textContent = "SUPPLY AND DEMAND";
    anchor.parentNode.insertBefore(lab, anchor);
    ["demand", "supply"].forEach(function (side) {
      var row = doc.createElement("div"), b = doc.createElement("button");
      row.className = "irow";
      b.type = "button"; b.className = "nm"; b.setAttribute("data-jhsd", side);
      row.appendChild(b);
      anchor.parentNode.insertBefore(row, anchor);
      sdPaint(b, side);
      b.onclick = function (e) {
        e.preventDefault(); e.stopPropagation();
        var fn = side === "demand" ? root.jhToggleDemand : root.jhToggleSupply;
        if (typeof fn === "function") fn();
        else { var hb = el(side === "demand" ? "btn-demand2" : "btn-supply2"); if (hb) hb.click(); }
        try { if (root.jhSdUiSync) root.jhSdUiSync(); } catch (e2) {}
        sdPaint(b, side);
      };
    });
  }
  /* the engine rewrites #rail on each tool change; put the TOP tab back at its top */
  function watchRail() {
    var r = el("rail");
    if (!r || observed.rail === r || typeof MutationObserver !== "function") return;
    observed.rail = r;
    new MutationObserver(function () { railButton(); mark(!!(panel && panel.classList.contains("on"))); }).observe(r, { childList: true });
  }
  function watchMenu() {
    var m = el("menu");
    if (!m || observed.menu === m || typeof MutationObserver !== "function") return;
    observed.menu = m;
    new MutationObserver(function () { sdRows(); }).observe(m, { childList: true });
  }

  function boot() {
    addCss();
    if (!doc.body) return false;
    build();
    railButton();
    topButton();
    watch("tfbar");
    watchRail();
    watch("tabs");
    watch("tabbar");
    watchFlash();
    watchMenu();
    sweep();
    return !!el("tfbar");
  }

  doc.addEventListener("keydown", function (e) {
    if (e.key === "Escape" && panel && panel.classList.contains("on")) close();
  });
  doc.addEventListener("mousedown", function (e) {
    if (!panel || !panel.classList.contains("on")) return;
    var t = e.target;
    if (panel.contains(t)) return;
    if (t && t.closest && t.closest("#btn-desks-rail,#btn-desks-top")) return;
    close();
  }, true);
  root.addEventListener("resize", function () { if (panel && panel.classList.contains("on")) position(); });

  root.jhDeskSide = { open: function () { open(null); }, close: close, toggle: function () { toggle(null); }, sweep: sweep, offTop: OFF_TOP };

  function start() {
    var tries = 0;
    (function again() {
      var ok = false;
      try { ok = boot(); } catch (e) { ok = false; }
      // #tfbar, #rail and #tabs can arrive late (engine, tvrail); keep checking for a while.
      if (++tries < 60 && !(ok && el("btn-desks-rail") && observed.rail && observed.tabs && observed.menu && el("jh-imp-btn") && el("jh-tabs-tog"))) setTimeout(again, 500);
    })();
  }
  addCss();
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", start); else start();
})(typeof window !== "undefined" ? window : this);
