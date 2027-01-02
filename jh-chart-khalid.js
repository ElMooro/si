/* jh-chart-khalid.js - the "Khalid" menu on chart.html's top bar.
 * Khalid, 2026-12-13: "add a drop down called: khalid everything i favorite in chart tools should go there".
 *
 *   - Every chart-tool menu gets a star: Change views, chart types, scales, timeframes (the menus), drawing tools (the left rail's
 *     fly-outs) and the desks and pages under TOP. Indicators keep the star they already have (jh-chart-indux.js, "jh-chart-ind-favs").
 *   - The "Khalid" button sits on the top bar right after Indicators. It lists everything starred, grouped, and one click runs it
 *     the same way the original menu does (indicators switch on or off, a view or type is applied, a drawing tool is picked, a desk opens).
 *   - Stars other than indicators are kept in localStorage "jh-khalid-favs" as [{t:type,id,l:label}]; nothing leaves the browser.
 *   - The engine redraws #tfbar and #menu with innerHTML, so observers put the button and the stars back after every redraw.
 *   - 2026-12-28, his ask: every indicator here can carry a marker color (jh-chart-khalid-tags.js); tagged ones stand at the top.
 * Loaded by jh-chart-ai-desk.js, so the byte-ledgered files keep their bytes for this part.
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhKhalid) return;
  root.__jhKhalid = true;
  var doc = root.document, KEY = "jh-khalid-favs", NAMES = "jh-khalid-names", GOLD = "#f0b429";
  var TYPES = [
    ["ind", "Indicators"], ["mode", "Change views"], ["kind", "Chart types"], ["sc", "Scales"],
    ["tf", "Timeframes"], ["tool", "Drawing tools"], ["top", "Desks and pages"]
  ];
  // menu attribute -> star type (the engine's own data attributes)
  var ATTR = { m: "mode", k: "kind", sc: "sc", tf: "tf", t: "tool" };

  function read(k, fb) { try { var v = JSON.parse(root.localStorage.getItem(k) || "null"); return v == null ? fb : v; } catch (e) { return fb; } }
  function write(k, v) { try { root.localStorage.setItem(k, JSON.stringify(v)); } catch (e) {} }
  function favs() { var a = read(KEY, []); return Array.isArray(a) ? a.filter(function (x) { return x && x.t && x.id != null; }) : []; }
  function has(t, id) { return favs().some(function (x) { return x.t === t && String(x.id) === String(id); }); }
  function toggle(t, id, label) {
    var a = favs(), i, on = false;
    for (i = 0; i < a.length; i++) if (a[i].t === t && String(a[i].id) === String(id)) break;
    if (i < a.length) a.splice(i, 1); else { a.push({ t: t, id: String(id), l: String(label || id).trim() }); on = true; }
    write(KEY, a);
    return on;
  }
  function indFavs() { try { return root.jhIndFavList ? root.jhIndFavList() : (read("jh-chart-ind-favs", []) || []); } catch (e) { return []; } }
  function indName(id) { var n = read(NAMES, {}) || {}; return n[id] || String(id).toUpperCase(); }
  function learnNames(scope) {
    var n = read(NAMES, {}) || {}, changed = false;
    Array.prototype.slice.call(scope.querySelectorAll("[data-tog]")).forEach(function (b) {
      var id = b.getAttribute("data-tog"), txt = (b.textContent || "").replace(/^✓\s*/, "").trim();
      if (id && txt && n[id] !== txt) { n[id] = txt; changed = true; }
    });
    if (changed) write(NAMES, n);
  }
  function labelOf(btn) {
    var c = btn.cloneNode(true), s = c.querySelector(".jhk-star");
    if (s) s.parentNode.removeChild(s);
    return (c.textContent || "").replace(/\s+/g, " ").trim();
  }

  function css() {
    if (doc.getElementById("jhk-css")) return;
    var st = doc.createElement("style");
    st.id = "jhk-css";
    st.textContent =
      ".jhk-star{display:inline-block;margin-left:10px;padding:0 3px;color:#787b86;opacity:.45;cursor:pointer;font-size:12px;line-height:1;float:right}" +
      ".jhk-star:hover{opacity:1;color:" + GOLD + "}.jhk-star.on{color:" + GOLD + ";opacity:1}" +
      "#jh-ds .ds-slot{position:relative}#jh-ds .ds-slot>.jhk-star{position:absolute;top:2px;right:2px;float:none;margin:0;z-index:2}" +
      /* the bar keeps one line on a 1440 px screen with the Khalid button in it: 2 px less side padding, and the Day/Night switch shows as an icon */
      "#tfbar>button{padding-left:8px;padding-right:8px}" +
      /* 2026-12-13, his ask: the quote lines, the ETF line and the volume line above the chart are gone so the chart gets the room (the nodes stay for scripts that read them) */
      "#quote,#etfhud,#volhud{display:none!important}" +
      "#tfbar #btn-theme[data-ic]{font-size:0}#tfbar #btn-theme[data-ic]::before{content:attr(data-ic);font-size:15px}" +
      "#tfbar #btn-khalid{color:var(--fg,#d1d4dc);border-color:" + GOLD + "}" +
      "#tfbar #btn-khalid b{color:" + GOLD + ";font-weight:400;margin-right:4px}" +
      "#jhk-menu{position:fixed;z-index:100000;display:none;min-width:240px;max-width:340px;max-height:72vh;overflow:auto;background:var(--bg2,#1e222d);" +
      "border:1px solid var(--line,#2a2e39);border-radius:6px;box-shadow:0 8px 24px rgba(0,0,0,.4);padding:6px 0;font:13px -apple-system,Segoe UI,Roboto,sans-serif;color:var(--fg,#d1d4dc)}" +
      "#jhk-menu.on{display:block}#jhk-menu .lab{padding:6px 12px 3px;color:#787b86;font-size:11px;letter-spacing:.04em;text-transform:uppercase}" +
      "#jhk-menu .row{display:flex;align-items:center}#jhk-menu .row button.go{flex:1;text-align:left;background:none;border:0;color:inherit;padding:6px 12px;cursor:pointer;font:inherit}" +
      "#jhk-menu .row button.go:hover{background:var(--hover,#2a2e39)}#jhk-menu .row button.go.on{color:" + GOLD + "}" +
      "#jhk-menu .row button.un{background:none;border:0;color:#787b86;cursor:pointer;padding:6px 10px;font-size:12px}#jhk-menu .row button.un:hover{color:#f23645}" +
      "#jhk-menu .none{padding:10px 12px;color:#787b86;line-height:1.45;white-space:normal}";
    (doc.head || doc.documentElement).appendChild(st);
    /* the chart takes the freed height */
    if (typeof root.dispatchEvent === "function" && typeof root.Event === "function") setTimeout(function () { root.dispatchEvent(new root.Event("resize")); }, 0);
  }

  // ---- stars ---------------------------------------------------------------------------------------------------------------
  function starEl(t, id, label) {
    var s = doc.createElement("span");
    s.className = "jhk-star" + (has(t, id) ? " on" : "");
    s.textContent = "★";
    s.title = "Add to the Khalid menu";
    s.setAttribute("data-jhk-t", t);
    s.setAttribute("data-jhk-id", id);
    if (label) s.setAttribute("data-jhk-l", label);
    return s;
  }
  function starMenu(box) {
    if (!box) return;
    if (box.querySelector("[data-tog]")) learnNames(box);
    Object.keys(ATTR).forEach(function (a) {
      Array.prototype.slice.call(box.querySelectorAll("button[data-" + a + "]")).forEach(function (b) {
        if (b.querySelector(".jhk-star")) return;
        var id = b.getAttribute("data-" + a);
        if (!id || id.charAt(0) === "_") return;
        b.appendChild(starEl(ATTR[a], id, labelOf(b)));
      });
    });
  }
  function starTop() {
    var p = doc.getElementById("jh-ds");
    if (!p) return;
    Array.prototype.slice.call(p.querySelectorAll(".ds-slot")).forEach(function (slot) {
      var id = slot.getAttribute("data-slot"), b = slot.querySelector(":scope>button,:scope>a");
      if (!id || !b || slot.querySelector(":scope>.jhk-star")) return;
      slot.appendChild(starEl("top", id, (b.getAttribute("title") || labelOf(b) || id).split(" · ")[0]));
    });
  }
  // Capture phase, so the star never also fires the menu item it sits on.
  doc.addEventListener("click", function (e) {
    var s = e.target && e.target.closest ? e.target.closest(".jhk-star") : null;
    if (!s) return;
    e.preventDefault(); e.stopPropagation(); if (e.stopImmediatePropagation) e.stopImmediatePropagation();
    var on = toggle(s.getAttribute("data-jhk-t"), s.getAttribute("data-jhk-id"), s.getAttribute("data-jhk-l"));
    s.classList.toggle("on", on);
    paintMenu();
  }, true);

  // ---- the button and its menu ---------------------------------------------------------------------------------------------
  var menu = null, btn = null;
  function view() { try { return root.jhGetView ? root.jhGetView() : {}; } catch (e) { return {}; } }
  function isOn(t, id) {
    var v = view();
    if (t === "ind") { try { return !!(root.jhIndicatorOn && root.jhIndicatorOn(id)); } catch (e) { return false; } }
    if (t === "mode") return v.mode === id;
    if (t === "kind") return v.kind === id;
    if (t === "sc") return String(v.scale) === String(id);
    if (t === "tf") return v.tf === id;
    return false;
  }
  function run(t, id) {
    if (t === "ind" && root.jhToggleIndicator) return root.jhToggleIndicator(id);
    if (t === "mode" && root.jhSetMode) return root.jhSetMode(id);
    if (t === "kind" && root.jhSetKind) return root.jhSetKind(id);
    if (t === "sc" && root.jhSetScale) return root.jhSetScale(id);
    if (t === "tf" && root.jhSetTf) return root.jhSetTf(id);
    if (t === "tool" && root.jhSetTool) return root.jhSetTool(id);
    if (t === "top") {
      var b = doc.querySelector('#jh-ds .ds-slot[data-slot="' + id + '"]>button,#jh-ds .ds-slot[data-slot="' + id + '"]>a') || doc.getElementById(id);
      if (b) b.click();
    }
  }
  function items() {
    var out = favs().slice();
    indFavs().forEach(function (id) { out.unshift({ t: "ind", id: String(id), l: indName(id) }); });
    return out;
  }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function rowHtml(x, top) {
    var on = isOn(x.t, x.id), T = x.t === "ind" ? root.JHKhalidTags : null, l = x.l || x.id, n = (on ? "✓ " : "") + esc(l);
    return "<div class=row data-row='" + esc(x.id) + "'>" + (T ? T.button(x.id, l) : "") + "<button type=button class='go" + (on ? " on" : "") + "' data-t='" + esc(x.t) + "' data-id='" + esc(x.id) + "'>" + (top && T ? "<span" + T.mark(x.id) + ">" + n + "</span>" : n) +
      "</button><button type=button class=un data-t='" + esc(x.t) + "' data-id='" + esc(x.id) + "' title='Remove from the Khalid menu'>×</button></div>" + (T ? T.strip(x.id, l) : "");
  }
  function paintMenu() {
    if (!menu || !menu.classList.contains("on")) return;
    var all = items(), html = "", T = root.JHKhalidTags, KI = root.JHKhalidInd, tagged = {}, top = "";
    if (T) {
      T.css();
      T.list().forEach(function (x) {
        var own = /^kh-/.test(x.id) && KI && KI.item ? KI.item(x.id.slice(3)) : null, star = own ? null : all.filter(function (y) { return y.t === "ind" && String(y.id) === x.id; })[0];
        if (own || star) { tagged[x.id] = 1; top += own ? KI.rowHtml(own, true) : rowHtml(star, true); }
      });
      if (top) top = "<div class=jhkt-top><div class=lab>Your color tags</div>" + top + "</div>";
    }
    TYPES.forEach(function (ty) {
      var rows = all.filter(function (x) { return x.t === ty[0] && !(x.t === "ind" && (/^kh-/.test(x.id) || tagged[x.id])); });
      if (!rows.length) return;
      html += "<div class=lab>" + ty[1] + "</div>";
      rows.forEach(function (x) { html += rowHtml(x); });
    });
    /* 2026-12-28: indicators written from his brain notes come first (jh-chart-khalid-ind.js) */
    var own = "";
    try { own = root.JHKhalidInd ? root.JHKhalidInd.menuHtml() : ""; } catch (e) {}
    menu.classList.toggle("khi", !!own);
    if (!html) html = "<div class=none>Nothing starred yet. Tap the ★ next to any indicator, Change view, chart type, scale, timeframe, drawing tool, or desk under TOP, and it shows up here.</div>";
    var at = menu.scrollTop;
    menu.innerHTML = top + (root.JHKhalidTools ? root.JHKhalidTools.menuHtml() : "") + own + html;
    menu.scrollTop = at;
  }
  function place() {
    if (!btn || !menu) return;
    var r = btn.getBoundingClientRect(), w = Math.max(240, menu.offsetWidth || 260);
    menu.style.left = Math.max(8, Math.min(r.left, root.innerWidth - w - 8)) + "px";
    menu.style.top = (r.bottom + 4) + "px";
  }
  function closeMenu() { if (menu) menu.classList.remove("on"); if (root.JHKhalidTags) root.JHKhalidTags.shut(); }
  function openMenu() {
    if (!menu) {
      menu = doc.createElement("div");
      menu.id = "jhk-menu";
      menu.setAttribute("role", "menu");
      doc.body.appendChild(menu);
      menu.addEventListener("click", function (e) {
        var T = root.JHKhalidTags, p = T ? T.press(e.target) : "";
        if (p) {
          e.stopPropagation(); paintMenu();
          var row = menu.querySelector("[data-row='" + p.id + "']"), next = row && row.nextElementSibling, see = !p.moved && next && next.classList.contains("jhkt-s") ? next : row;
          if (see && see.scrollIntoView) see.scrollIntoView({ block: "nearest" });
          var f = row && row.querySelector(".jhkt"); if (f && f.focus) f.focus({ preventScroll: true });
          return;
        }
        var kt = root.JHKhalidTools ? root.JHKhalidTools.press(e.target) : "";
        if (kt) { e.stopPropagation(); if (kt === "then") closeMenu(); else paintMenu(); return; }
        var b = e.target.closest ? e.target.closest("button[data-t]") : null;
        if (!b) return;
        e.stopPropagation();
        var t = b.getAttribute("data-t"), id = b.getAttribute("data-id");
        if (b.classList.contains("un")) {
          if (t === "ind") { if (root.jhIndFavToggle) root.jhIndFavToggle(id); }
          else toggle(t, id);
          paintMenu();
          return;
        }
        if (t !== "ind") closeMenu();
        run(t, id);
        if (t === "ind") setTimeout(paintMenu, 60);
      });
    }
    var m = doc.getElementById("menu"); if (m) m.className = "menu";
    menu.classList.add("on");
    paintMenu();
    place();
    if (root.JHKhalidTags) root.JHKhalidTags.pull();   /* a tag set on another device */
  }
  doc.addEventListener("click", function (e) {
    if (!menu || !menu.classList.contains("on")) return;
    if (menu.contains(e.target) || (btn && btn.contains(e.target))) return;
    closeMenu();
  });
  doc.addEventListener("keydown", function (e) { if (e.key === "Escape") closeMenu(); });

  function ensureButton() {
    var bar = doc.getElementById("tfbar");
    if (!bar) return;
    var cur = doc.getElementById("btn-khalid");
    if (cur && bar.contains(cur)) { btn = cur; return; }
    var b = doc.createElement("button");
    b.className = "drop";
    b.id = "btn-khalid";
    b.type = "button";
    b.title = "Khalid: everything you starred in the chart tools";
    b.innerHTML = "<b>★</b>Khalid ▾";
    b.onclick = function (e) { e.stopPropagation(); if (menu && menu.classList.contains("on")) closeMenu(); else openMenu(); };
    var after = doc.getElementById("btn-ind");
    if (after && after.parentNode === bar) bar.insertBefore(b, after.nextSibling); else bar.appendChild(b);
    btn = b;
  }
  function themeIcon() {
    var t = doc.getElementById("btn-theme");
    if (!t) return;
    var day = /day/i.test(t.textContent || "");
    var ic = day ? "\u2600" : "\u263E";
    if (t.getAttribute("data-ic") !== ic) { t.setAttribute("data-ic", ic); t.title = day ? "Switch to the day theme" : "Switch to the night theme"; }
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
    themeIcon();
    observe("tfbar", function () { ensureButton(); themeIcon(); }, false);
    observe("menu", starMenu, false);
    observe("fly", starMenu, false);
    observe("jh-ds", starTop, true);
  }
  root.jhKhalid = { list: items, toggle: toggle, has: has, open: openMenu, paint: function () { paintMenu(); place(); } };
  /* bump the number with each change of the file it names */
  [["jh-chart-khalid-tags.js", 3], ["jh-chart-khalid-ind.js", 7], ["jh-chart-khalid-tools.js", 7], ["jh-chart-khalid-lessons.js", 3], ["jh-chart-khalid-group.js", 1]].forEach(function (f) {
    var at = doc.head || doc.documentElement;
    if (!at || !at.appendChild || doc.querySelector && doc.querySelector('script[src*="' + f[0] + '"]')) return;
    var s = doc.createElement("script");
    s.src = "/" + f[0] + "?v=" + f[1];
    s.async = true;
    if (f[0] === "jh-chart-khalid-tags.js") s.onload = function () { if (root.JHKhalidTags) root.JHKhalidTags.on(paintMenu); paintMenu(); };
    at.appendChild(s);
  });
  function boot() { tick(); setInterval(tick, 1500); }
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(typeof window !== "undefined" ? window : this);
