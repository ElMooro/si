/* jh-chart-vip.js - colour marker tags on chart.html's indicators, and the "VIP" menu.
 * Khalid, 2026-12-14: "The indicators should have 2 color tags bright marker red and bright marker yellow the ones i color tag red
 * should automatically move under a new drop drop down tab called VIP which sits right next to indicators".
 *
 *   - Every indicator row in the Indicators drop-down (its own rows and the search module's rows) and in the full indicator list gets a small dot. One tap marks it bright red,
 *     a second tap bright yellow, a third tap clears it. The row's name is painted like a highlighter in that colour.
 *   - Red-marked indicators leave the Indicators drop-down and show under the "VIP" button, which sits right after Indicators on the
 *     top bar. One click there switches the indicator on or off, the same way the Indicators drop-down does (window.jhToggleIndicator).
 *     The full indicator list (search) still shows them, highlighted, so a search always finds everything.
 *   - Tags are kept in localStorage "jh-chart-ind-tags" as {id:"red"|"yellow"}; nothing leaves the browser.
 *   - The engine redraws #tfbar and #menu with innerHTML, so observers put the button, the dots and the colours back after each redraw.
 * Loaded by jh-chart-ai-desk.js, so the byte-ledgered files keep their bytes for this part.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhVip) return;
  root.__jhVip = true;
  var doc = root.document, KEY = "jh-chart-ind-tags", NAMES = "jh-vip-names";
  var RED = "#ff1744", YEL = "#ffea00";
  var ORDER = ["", "red", "yellow"];

  function read(k, fb) { try { var v = JSON.parse(root.localStorage.getItem(k) || "null"); return v == null ? fb : v; } catch (e) { return fb; } }
  function write(k, v) { try { root.localStorage.setItem(k, JSON.stringify(v)); } catch (e) {} }
  function tags() { var t = read(KEY, {}); return t && typeof t === "object" && !Array.isArray(t) ? t : {}; }
  function tagOf(id) { var t = tags()[id]; return t === "red" || t === "yellow" ? t : ""; }
  function setTag(id, c) {
    var t = tags();
    if (c === "red" || c === "yellow") t[id] = c; else delete t[id];
    write(KEY, t);
    return tagOf(id);
  }
  function nextTag(c) { return ORDER[(ORDER.indexOf(c || "") + 1) % ORDER.length]; }
  function cycle(id) { return setTag(id, nextTag(tagOf(id))); }
  function redIds() { var t = tags(); return Object.keys(t).filter(function (k) { return t[k] === "red"; }); }
  function nameOf(id) {
    var a = read(NAMES, {}) || {}, b = read("jh-khalid-names", {}) || {};
    return a[id] || b[id] || String(id).toUpperCase();
  }
  function learn(id, txt) {
    txt = String(txt || "").replace(/^✓\s*/, "").replace(/\s+/g, " ").trim();
    if (!id || !txt) return;
    var n = read(NAMES, {}) || {};
    if (n[id] !== txt) { n[id] = txt; write(NAMES, n); }
  }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function textOf(el) {
    var c = el.cloneNode(true);
    Array.prototype.slice.call(c.querySelectorAll(".jhv-tag,.jhk-star")).forEach(function (x) { x.parentNode.removeChild(x); });
    return c.textContent || "";
  }

  function css() {
    if (doc.getElementById("jhv-css")) return;
    var st = doc.createElement("style");
    st.id = "jhv-css";
    st.textContent =
      ".jhv-tag{display:inline-block;flex:0 0 auto;width:11px;height:11px;border-radius:50%;border:1.5px solid #787b86;margin:0 6px;cursor:pointer;vertical-align:middle;box-sizing:border-box;opacity:.6}" +
      ".jhv-tag:hover{opacity:1;border-color:#d1d4dc}" +
      ".jhv-tag.red{background:" + RED + ";border-color:" + RED + ";opacity:1}.jhv-tag.yellow{background:" + YEL + ";border-color:" + YEL + ";opacity:1}" +
      ".jhv-red{background:" + RED + "!important;color:#fff!important;border-radius:3px}" +
      ".jhv-yellow{background:" + YEL + "!important;color:#000!important;border-radius:3px}" +
      "#menu .irow.jhv-gone{display:none!important}" +
      /* Khalid (Dec 14 2026, 16:56 UTC): "The red tag on indicators isnt really alligned with the indicators perfectly". The drop-down rows
         stretch their items (align-items:stretch), so the fixed-size dot sat at the top of the row; it is centred on the row now. */
      "#menu .irow>.jhv-tag,#indlist .irow>.jhv-tag,#jhv-menu .row>.jhv-tag{align-self:center;margin-top:0;margin-bottom:0}" +
      "#menu .jhv-note{padding:5px 12px;color:#787b86;font-size:11px;cursor:pointer}#menu .jhv-note b{color:" + RED + "}#menu .jhv-note:hover{color:#d1d4dc}" +
      "#indlist .irow .jhv-tag{float:right;margin-top:3px}" +
      "#tfbar #btn-vip{color:var(--fg,#d1d4dc);border-color:" + RED + "}" +
      "#tfbar #btn-vip b{color:" + RED + ";font-weight:400;margin-right:4px}" +
      "#jhv-menu{position:fixed;z-index:100000;display:none;min-width:250px;max-width:340px;max-height:72vh;overflow:auto;background:var(--bg2,#1e222d);" +
      "border:1px solid var(--line,#2a2e39);border-radius:6px;box-shadow:0 8px 24px rgba(0,0,0,.4);padding:6px 0;font:13px -apple-system,Segoe UI,Roboto,sans-serif;color:var(--fg,#d1d4dc)}" +
      "#jhv-menu.on{display:block}#jhv-menu .lab{padding:6px 12px 3px;color:#787b86;font-size:11px;letter-spacing:.04em;text-transform:uppercase}" +
      "#jhv-menu .row{display:flex;align-items:center;padding-left:6px}" +
      "#jhv-menu .row button.go{flex:1;text-align:left;border:0;padding:5px 8px;margin:2px 4px 2px 0;cursor:pointer;font:inherit}" +
      "#jhv-menu .row button.go:hover{filter:brightness(1.15)}" +
      "#jhv-menu .row button.un{background:none;border:0;color:#787b86;cursor:pointer;padding:6px 10px;font-size:12px}#jhv-menu .row button.un:hover{color:" + RED + "}" +
      "#jhv-menu .none{padding:10px 12px;color:#787b86;line-height:1.45;white-space:normal}";
    (doc.head || doc.documentElement).appendChild(st);
  }

  function dot(id) {
    var s = doc.createElement("span"), c = tagOf(id);
    s.className = "jhv-tag" + (c ? " " + c : "");
    s.setAttribute("data-jhv-id", id);
    s.title = c === "red" ? "Marked red, in VIP. Tap for yellow." : c === "yellow" ? "Marked yellow. Tap to clear." : "Tap to mark red and move it to VIP. Tap again for yellow.";
    return s;
  }
  function paintDot(s) {
    var id = s.getAttribute("data-jhv-id"), c = tagOf(id);
    s.className = "jhv-tag" + (c ? " " + c : "");
  }
  function paintName(el, c) {
    el.classList.toggle("jhv-red", c === "red");
    el.classList.toggle("jhv-yellow", c === "yellow");
  }

  // ---- the Indicators drop-down (#menu, rows: .irow > button.nm[data-tog] + button.fv + button.gr) --------------------------
  var busy = false;
  function decorateMenu() {
    var box = doc.getElementById("menu");
    if (!box || busy) return;
    var rows = box.querySelectorAll(".irow");
    if (!rows.length || !box.querySelector("button[data-tog],button[data-jh-tog]")) return;
    busy = true;
    try {
      var nRed = 0, seenRed = {}, q = box.querySelector("#jh-indq"), searching = !!(q && q.value && q.value.trim());
      Array.prototype.slice.call(rows).forEach(function (row) {
        var nm = row.querySelector("button[data-tog],button[data-jh-tog]");
        if (!nm) return;
        var id = nm.getAttribute("data-tog") || nm.getAttribute("data-jh-tog"), c = tagOf(id);
        learn(id, textOf(nm));
        var d = row.querySelector(".jhv-tag");
        if (!d) { d = dot(id); row.insertBefore(d, nm.nextSibling); } else paintDot(d);
        paintName(nm, c);
        row.classList.toggle("jhv-gone", c === "red" && !searching); /* a search in the drop-down still finds a VIP indicator */
        if (c === "red" && !seenRed[id]) { seenRed[id] = 1; nRed++; }
      });
      var note = box.querySelector(".jhv-note");
      var reds = redIds().length;
      if (reds) {
        if (!note) {
          note = doc.createElement("div"); note.className = "jhv-note";
          var bar = box.querySelector("[data-jh-findbar]");
          if (bar && bar.parentNode === box) box.insertBefore(note, bar.nextSibling); else box.insertBefore(note, box.firstChild);
        }
        var txt = "<b>●</b> " + reds + " red-marked indicator" + (reds === 1 ? " is" : "s are") + " in VIP";
        if (note.innerHTML !== txt) note.innerHTML = txt;
      } else if (note) note.parentNode.removeChild(note);
    } finally { busy = false; }
  }
  // ---- the full indicator list (#indlist, rows: button.irow[data-add]) --------------------------------------------------------
  function decorateList() {
    var box = doc.getElementById("indlist");
    if (!box || busy) return;
    busy = true;
    try {
      Array.prototype.slice.call(box.querySelectorAll("button.irow[data-add]")).forEach(function (b) {
        var id = b.getAttribute("data-add");
        if (!id) return;
        var name = b.querySelector("span") || b;
        learn(id, textOf(name));
        var d = b.querySelector(".jhv-tag");
        if (!d) b.appendChild(dot(id)); else paintDot(d);
        paintName(name === b ? b : name, tagOf(id));
      });
    } finally { busy = false; }
  }
  // ---- the Khalid menu's indicator rows -------------------------------------------------------------------------------------
  function decorateKhalid() {
    var box = doc.getElementById("jhk-menu");
    if (!box) return;
    Array.prototype.slice.call(box.querySelectorAll("button.go[data-t=ind]")).forEach(function (b) { paintName(b, tagOf(b.getAttribute("data-id"))); });
  }
  function decorateAll() { decorateMenu(); decorateList(); decorateKhalid(); paintVip(); }

  doc.addEventListener("input", function (e) { if (e.target && e.target.id === "jh-indq") decorateMenu(); });
  // A tap on a dot never also fires the row it sits on.
  doc.addEventListener("click", function (e) {
    var s = e.target && e.target.closest ? e.target.closest(".jhv-tag") : null;
    if (!s) return;
    e.preventDefault(); e.stopPropagation(); if (e.stopImmediatePropagation) e.stopImmediatePropagation();
    var c = cycle(s.getAttribute("data-jhv-id"));
    s.className = "jhv-tag" + (c ? " " + c : "");
    decorateAll();
  }, true);

  // ---- the VIP button and its menu ------------------------------------------------------------------------------------------
  var menu = null, btn = null;
  function isOn(id) { try { return !!(root.jhIndicatorOn && root.jhIndicatorOn(id)); } catch (e) { return false; } }
  function paintVip() {
    if (!menu || !menu.classList.contains("on")) return;
    var ids = redIds(), html = "";
    if (ids.length) {
      html += "<div class=lab>VIP indicators</div>";
      ids.forEach(function (id) {
        var on = isOn(id);
        html += "<div class=row><span class='jhv-tag red' data-jhv-id='" + esc(id) + "' title='Marked red. Tap for yellow, which moves it back to Indicators.'></span>" +
          "<button type=button class='go jhv-red' data-id='" + esc(id) + "'>" + (on ? "✓ " : "") + esc(nameOf(id)) + "</button>" +
          "<button type=button class=un data-id='" + esc(id) + "' title='Clear the red mark and move it back to Indicators'>×</button></div>";
      });
    } else {
      html = "<div class=none>Nothing marked red yet. In Indicators, tap the dot next to any indicator once to mark it red, and it moves here. Tap it twice for yellow.</div>";
    }
    menu.innerHTML = html;
  }
  function place() {
    if (!btn || !menu) return;
    var r = btn.getBoundingClientRect(), w = Math.max(250, menu.offsetWidth || 260);
    menu.style.left = Math.max(8, Math.min(r.left, root.innerWidth - w - 8)) + "px";
    menu.style.top = (r.bottom + 4) + "px";
  }
  function closeMenu() { if (menu) menu.classList.remove("on"); }
  function openMenu() {
    if (!menu) {
      menu = doc.createElement("div");
      menu.id = "jhv-menu";
      menu.setAttribute("role", "menu");
      doc.body.appendChild(menu);
      menu.addEventListener("click", function (e) {
        var b = e.target.closest ? e.target.closest("button[data-id]") : null;
        if (!b) return;
        e.stopPropagation();
        var id = b.getAttribute("data-id");
        if (b.classList.contains("un")) { setTag(id, ""); decorateAll(); return; }
        if (root.jhToggleIndicator) root.jhToggleIndicator(id);
        setTimeout(paintVip, 60);
      });
    }
    var m = doc.getElementById("menu"); if (m) m.className = "menu";
    var k = doc.getElementById("jhk-menu"); if (k) k.classList.remove("on");
    menu.classList.add("on");
    paintVip();
    place();
  }
  doc.addEventListener("click", function (e) {
    if (!menu || !menu.classList.contains("on")) return;
    if (menu.contains(e.target) || (btn && btn.contains(e.target))) return;
    if (e.target && e.target.closest && e.target.closest(".jhv-tag")) return;
    closeMenu();
  });
  doc.addEventListener("keydown", function (e) { if (e.key === "Escape") closeMenu(); });
  /* the red line under the menu's note opens VIP */
  doc.addEventListener("click", function (e) {
    var n = e.target && e.target.closest ? e.target.closest("#menu .jhv-note") : null;
    if (!n) return;
    e.stopPropagation();
    openMenu();
  }, true);

  function ensureButton() {
    var bar = doc.getElementById("tfbar");
    if (!bar) return;
    var ind = doc.getElementById("btn-ind");
    var cur = doc.getElementById("btn-vip");
    if (!cur || !bar.contains(cur)) {
      cur = doc.createElement("button");
      cur.className = "drop";
      cur.id = "btn-vip";
      cur.type = "button";
      cur.title = "VIP: the indicators you marked red";
      cur.innerHTML = "<b>●</b>VIP ▾";
      cur.onclick = function (e) { e.stopPropagation(); if (menu && menu.classList.contains("on")) closeMenu(); else openMenu(); };
    }
    /* order on the bar: Indicators, VIP, Khalid */
    if (ind && ind.parentNode === bar) { if (ind.nextSibling !== cur) bar.insertBefore(cur, ind.nextSibling); }
    else if (!bar.contains(cur)) bar.appendChild(cur);
    var k = doc.getElementById("btn-khalid");
    if (k && k.parentNode === bar && cur.nextSibling !== k) bar.insertBefore(k, cur.nextSibling);
    btn = cur;
  }

  var seen = {};
  function observe(id, fn, deep) {
    var n = doc.getElementById(id);
    if (!n || seen[id] === n || typeof MutationObserver !== "function") return;
    seen[id] = n;
    new MutationObserver(function () { fn(n); }).observe(n, { childList: true, subtree: !!deep });
    fn(n);
  }
  function tick() {
    css();
    ensureButton();
    observe("tfbar", ensureButton, false);
    observe("menu", decorateMenu, true); /* deep: the search bar module (jh-chart-find.js) redraws its favourites block inside #menu */
    observe("indlist", decorateList, false);
    observe("jhk-menu", decorateKhalid, false);
  }
  root.jhIndTags = { get: tagOf, set: setTag, cycle: cycle, next: nextTag, red: redIds, open: openMenu };
  function boot() { tick(); setInterval(tick, 1500); }
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
