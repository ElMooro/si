/* GO keys (Khalid 2026-12-16: "Also think of other features like go that would make my system versatile and easy to use").
   One small script on every page (the side bar loads it; the chart loads it with GO):
   - Ctrl+G (Cmd+G on a Mac) opens GO full screen from any page: on the chart it opens GO's window, inside a chart window it
     asks the chart, anywhere else it goes to /bb-go.html. Inside GO it puts the cursor back in the command box.
   - "?" shows every keyboard shortcut of the site, the chart and the desktop app on one sheet. Esc closes it.
   - Every page opened is kept as a recent page in this browser (title + path, last 24, nothing sent anywhere), so GO can show
     Recent commands and Recent pages at its top. GO's own commands are kept by jh-chart-bbgo.js in jh_go_recent_cmd. */
(function () {
  "use strict";
  var root = window, doc = document;
  if (root.__jhGoKeys) return;
  root.__jhGoKeys = "1.0.0";

  var PK = "jh_go_recent_pg", CK = "jh_go_recent_cmd", MAX = 24;
  function read(k) { try { var v = JSON.parse(localStorage.getItem(k) || "[]"); return Array.isArray(v) ? v : []; } catch (e) { return []; } }
  function write(k, a) { try { localStorage.setItem(k, JSON.stringify(a.slice(0, MAX))); } catch (e) {} }
  function push(k, item, key) {
    var a = read(k).filter(function (x) { return x && x[key] !== item[key]; });
    a.unshift(item);
    write(k, a);
  }
  function framed() { try { return root.top !== root; } catch (e) { return true; } }
  function cleanTitle(t) {
    return String(t || "").replace(/\s*[·|–—-]\s*JustHodl(\.AI)?\s*$/i, "").replace(/\s*[·|]\s*JustHodl(\.AI)?\b.*$/i, "").trim().slice(0, 80);
  }

  /* recent pages: only real pages, opened at the top level, never GO itself, the home page or sign-in pages */
  function rememberPage() {
    if (framed()) return;
    var p = location.pathname || "/";
    if (/^\/(index\.html)?$/.test(p) || /\/bb-go(\.html)?$/.test(p) || /(signin|sign-in|login|auth|callback)/i.test(p)) return;
    if (!/\.html$|\/$/.test(p)) return;
    var t = cleanTitle(doc.title) || p.replace(/^\//, "").replace(/\.html$/, "").replace(/-/g, " ");
    push(PK, { h: p, t: t, at: Date.now() }, "h");
  }
  function rememberCommand(cmd, name) {
    cmd = String(cmd || "").toUpperCase().replace(/<GO>/g, " ").replace(/\s+/g, " ").trim();
    if (!cmd || cmd.length > 40) return;
    push(CK, { c: cmd, t: String(name || "").slice(0, 80), at: Date.now() }, "c");
  }

  /* Ctrl+G opens GO */
  function openGo() {
    if (/\/bb-go(\.html)?$/.test(location.pathname)) {
      var q = doc.getElementById("q");
      if (q) { q.focus(); q.select(); }
      return "focus";
    }
    if (typeof root.jhOpenWorkspace === "function" && doc.getElementById("ws-overlay")) { root.jhOpenWorkspace("go"); return "chart"; }
    try {
      var P = root.parent;
      if (P && P !== root && typeof P.jhOpenWorkspace === "function" && P.document.getElementById("ws-overlay")) { P.jhOpenWorkspace("go"); return "parent"; }
    } catch (e) {}
    try { (framed() ? root.top : root).location.href = "/bb-go.html"; } catch (e) { location.href = "/bb-go.html"; }
    return "page";
  }

  /* the shortcut sheet */
  var SHEET = [
    ["Everywhere on the site", [
      ["Ctrl+G", "Open GO, every engine by command (Cmd+G on a Mac)"],
      ["?", "This sheet of shortcuts"],
      ["Ctrl+B", "Open or close the side bar"],
      ["Esc", "Close GO, a window or this sheet"]
    ]],
    ["In GO", [
      ["Type + Enter", "Run a command: REPO, LEAD, HM, or a ticker with a function such as AAPL DES"],
      ["Esc", "Clear the box, then close GO"],
      ["Right-click", "Star a command and colour-tag it"]
    ]],
    ["On the chart", [
      ["/", "Search a symbol"],
      ["Ctrl+K", "Chart commands"],
      ["Ctrl+I", "Indicators"],
      ["Alt+T / H / V / F / R", "Trend line, horizontal line, vertical line, Fib, rectangle"],
      ["Alt+E", "Eraser"],
      ["Ctrl+Z / Ctrl+Y", "Undo / redo a drawing"],
      ["Ctrl+S", "Save a picture of the chart"],
      ["Alt+W", "Add the chart's symbol to the watchlist"],
      ["Shift+H", "Hide or show the side panels"],
      ["Ctrl+Shift+O", "Load your own data file"]
    ]],
    ["In the desktop app", [
      ["Ctrl+K", "Search everything: stocks, funds, series, desks, pages, engines"],
      ["Ctrl+T", "New chart tab"],
      ["Ctrl+W", "Close the tab"],
      ["Ctrl+Tab / Ctrl+1..9", "Next tab / go to a tab"],
      ["Alt+1 / 2 / 4", "One, two or four charts"],
      ["Ctrl+Shift+S", "Picture of the chart"],
      ["Ctrl+Shift+D / E", "Chart desks / engines"],
      ["Ctrl+H", "Home chart"],
      ["F11", "Full screen"]
    ]]
  ];
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function sheetHtml() {
    var h = "<div class=jgk-box role=dialog aria-modal=true aria-label='Keyboard shortcuts'><div class=jgk-hd><b>Keyboard shortcuts</b>" +
      "<button type=button class=jgk-x aria-label='Close' title='Close (Esc)'>&times;</button></div><div class=jgk-cols>";
    SHEET.forEach(function (g) {
      h += "<section><h3>" + esc(g[0]) + "</h3>";
      g[1].forEach(function (r) { h += "<div class=jgk-r><kbd>" + esc(r[0]) + "</kbd><span>" + esc(r[1]) + "</span></div>"; });
      h += "</section>";
    });
    return h + "</div></div>";
  }
  function style() {
    if (doc.getElementById("jgk-css")) return;
    var st = doc.createElement("style");
    st.id = "jgk-css";
    st.textContent =
      "#jgk{position:fixed;inset:0;z-index:2147482000;background:rgba(0,0,0,.72);display:flex;align-items:flex-start;justify-content:center;padding:6vh 16px;overflow:auto}" +
      "#jgk .jgk-box{background:#000;border:1px solid #f6ae2d;border-radius:8px;max-width:980px;width:100%;color:#e8e6e1;font:13px/1.45 'IBM Plex Sans',system-ui,sans-serif;box-shadow:0 20px 60px rgba(0,0,0,.7)}" +
      "#jgk .jgk-hd{display:flex;align-items:center;justify-content:space-between;padding:12px 16px;border-bottom:1px solid #2a2a28}" +
      "#jgk .jgk-hd b{color:#f6ae2d;letter-spacing:.08em;text-transform:uppercase;font-size:12px}" +
      "#jgk .jgk-x{width:36px;height:36px;background:#000;color:#f6ae2d;border:1px solid #f6ae2d;border-radius:6px;font:400 24px/1 system-ui,sans-serif;cursor:pointer;padding:0 0 3px}" +
      "#jgk .jgk-x:hover{background:#f6ae2d;color:#000}" +
      "#jgk .jgk-cols{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:4px 24px;padding:10px 16px 16px}" +
      "#jgk h3{font-size:11px;letter-spacing:.12em;text-transform:uppercase;color:#8a8680;margin:10px 0 6px}" +
      "#jgk .jgk-r{display:flex;gap:10px;align-items:baseline;padding:3px 0}" +
      "#jgk kbd{flex:0 0 auto;min-width:96px;font:600 11.5px 'IBM Plex Mono',monospace;color:#39ff14;background:#0b0c0e;border:1px solid #2a2a28;border-radius:4px;padding:2px 6px}" +
      "#jgk .jgk-r span{color:#d8d4cc}";
    (doc.head || doc.documentElement).appendChild(st);
  }
  function closeSheet() { var o = doc.getElementById("jgk"); if (o) o.remove(); }
  function openSheet() {
    if (doc.getElementById("jgk")) { closeSheet(); return; }
    style();
    var o = doc.createElement("div");
    o.id = "jgk";
    o.innerHTML = sheetHtml();
    o.addEventListener("click", function (e) { if (e.target === o || (e.target.closest && e.target.closest(".jgk-x"))) closeSheet(); });
    doc.body.appendChild(o);
    var x = o.querySelector(".jgk-x"); if (x) x.focus();
  }

  function typing(t) { return t && (/^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName) || t.isContentEditable); }
  doc.addEventListener("keydown", function (e) {
    if ((e.ctrlKey || e.metaKey) && !e.shiftKey && !e.altKey && (e.key === "g" || e.key === "G")) { e.preventDefault(); e.stopPropagation(); closeSheet(); openGo(); return; }
    if (e.key === "Escape" && doc.getElementById("jgk")) { e.preventDefault(); e.stopPropagation(); closeSheet(); return; }
    if (e.key === "?" && !e.ctrlKey && !e.metaKey && !e.altKey && !typing(e.target)) { e.preventDefault(); e.stopPropagation(); openSheet(); }
  }, true);

  root.jhGoKeys = {
    open: openGo, sheet: openSheet, closeSheet: closeSheet,
    recentPages: function () { return read(PK); }, recentCommands: function () { return read(CK); },
    rememberCommand: rememberCommand, rememberPage: rememberPage,
    clear: function () { write(PK, []); write(CK, []); },
    _cleanTitle: cleanTitle, _sheet: SHEET
  };
  if (doc.readyState === "complete") setTimeout(rememberPage, 0);
  else root.addEventListener("load", function () { setTimeout(rememberPage, 0); });
})();
