/* jh-table-export.js 1.0.0 - every table on every JustHodl page can go to a spreadsheet (Bloomberg's Excel export, XLTP, for
   JustHodl; Khalid, 2026-12-30: "Keep adding all the features from Bloomberg that my system dont have yet").
   A small bar appears over each table of three rows or more when the mouse comes near (always on a phone): "Spreadsheet" saves
   the table as a CSV file Excel and Google Sheets open as is, "Copy" puts it on the clipboard as tab-separated text that pastes
   into cells. Ctrl+Shift+E saves every table of the page in one file. Loaded on every page by jh-engine-pages.js. Reads only
   what the table shows; nothing is sent anywhere. */
(function (w, d) {
  "use strict";
  if (w.JHTableExport) return;
  var MIN_ROWS = 3;

  function cellText(c) {
    var t = (c.innerText != null ? c.innerText : c.textContent) || "";
    return t.replace(/\s+/g, " ").trim();
  }
  function rows(table) {
    var out = [];
    Array.prototype.forEach.call(table.rows || [], function (tr) {
      if (tr.closest && tr.closest("table") !== table) return;
      var r = [];
      Array.prototype.forEach.call(tr.cells || [], function (c) {
        r.push(cellText(c));
        var span = Math.min(20, Number(c.colSpan) || 1);
        for (var k = 1; k < span; k++) r.push("");
      });
      if (r.some(function (x) { return x !== ""; })) out.push(r);
    });
    return out;
  }
  /* a figure like "+5.2%", "$1.2B" or "1,234" stays as written; a cell that starts like a formula is made plain text so a
     spreadsheet never runs it */
  function csvCell(v) {
    v = String(v == null ? "" : v);
    if (/^[=+\-@\t\r]/.test(v) && !/^[+\-]?[\d.,]+%?$/.test(v)) v = "'" + v;
    return /[",\n\r]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v;
  }
  function toCsv(rs) { return rs.map(function (r) { return r.map(csvCell).join(","); }).join("\r\n"); }
  function toTsv(rs) { return rs.map(function (r) { return r.map(function (v) { return String(v).replace(/[\t\r\n]+/g, " "); }).join("\t"); }).join("\n"); }

  function titleOf(table) {
    var sec = table.closest && table.closest("section");
    var h = sec && sec.querySelector("h2,h3");
    var cap = table.querySelector("caption");
    var head = h ? ((h.firstChild && h.firstChild.nodeType === 3 ? h.firstChild.textContent : cellText(h)) || "").trim() : "";
    return (cap && cellText(cap)) || head || d.title || "table";
  }
  function fileName(t) {
    var page = String((w.location && w.location.pathname) || "page").replace(/^\/+|\.html$/g, "").replace(/[^a-z0-9]+/gi, "-") || "page";
    var day = new Date().toISOString().slice(0, 10);
    return ("justhodl-" + page + "-" + String(t || "table").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 40) + "-" + day + ".csv").replace(/-+/g, "-");
  }
  function save(name, text) {
    var blob = new Blob(["\ufeff" + text], { type: "text/csv;charset=utf-8" });   // the mark lets Excel read accents and symbols right
    var a = d.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = name;
    d.body.appendChild(a);
    a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 1500);
  }
  function copy(text, done) {
    var ok = function () { done(true); }, no = function () { done(false); };
    if (w.navigator && w.navigator.clipboard && w.navigator.clipboard.writeText) { w.navigator.clipboard.writeText(text).then(ok, no); return; }
    try {
      var ta = d.createElement("textarea"); ta.value = text; ta.style.position = "fixed"; ta.style.opacity = "0";
      d.body.appendChild(ta); ta.select(); var r = d.execCommand("copy"); ta.remove(); (r ? ok : no)();
    } catch (e) { no(); }
  }

  var CSS = ".jhx-bar{position:absolute;top:4px;right:6px;z-index:5;display:flex;gap:4px;opacity:0;transition:opacity .15s;pointer-events:none}" +
    ".jhx-wrap:hover>.jhx-bar,.jhx-bar:focus-within,.jhx-touch .jhx-bar{opacity:1;pointer-events:auto}" +
    ".jhx-bar button{font:11px 'IBM Plex Mono',ui-monospace,monospace;background:#0b0c0f;color:#a6acb8;border:1px solid #2a2f3a;border-radius:6px;padding:2px 7px;cursor:pointer}" +
    ".jhx-bar button:hover{color:#e8ebf1;border-color:#4da3ff}.jhx-wrap{position:relative}";

  function eligible(t) {
    if (!t || t.getAttribute("data-jhx") || t.closest("[data-jhx-off]")) return false;
    if (t.closest("svg")) return false;
    return (t.rows || []).length >= MIN_ROWS + 1;
  }
  function attach(t) {
    t.setAttribute("data-jhx", "1");
    var host = t.parentElement;
    if (!host) return;
    host.classList.add("jhx-wrap");
    var bar = d.createElement("div");
    bar.className = "jhx-bar";
    bar.innerHTML = "<button type='button' data-jhx-save title='Save this table as a spreadsheet file'>Spreadsheet</button><button type='button' data-jhx-copy title='Copy this table to paste into Excel or Google Sheets'>Copy</button>";
    host.insertBefore(bar, host.firstChild);
    bar.querySelector("[data-jhx-save]").addEventListener("click", function (e) { e.stopPropagation(); save(fileName(titleOf(t)), toCsv(rows(t))); });
    bar.querySelector("[data-jhx-copy]").addEventListener("click", function (e) {
      e.stopPropagation(); var b = this;
      copy(toTsv(rows(t)), function (ok) { b.textContent = ok ? "Copied" : "Couldn't copy"; setTimeout(function () { b.textContent = "Copy"; }, 1500); });
    });
  }
  function scan() { Array.prototype.forEach.call(d.querySelectorAll("table"), function (t) { if (eligible(t)) attach(t); }); }
  function saveAll() {
    var all = [];
    Array.prototype.forEach.call(d.querySelectorAll("table"), function (t) {
      if (!eligible(t) && !t.getAttribute("data-jhx")) return;
      if (all.length) all.push([]);
      all.push([titleOf(t)]);
      all = all.concat(rows(t));
    });
    if (all.length) save(fileName("all-tables"), toCsv(all));
  }

  function start() {
    var st = d.createElement("style"); st.textContent = CSS; d.head.appendChild(st);
    if (w.matchMedia && w.matchMedia("(hover: none)").matches) d.documentElement.classList.add("jhx-touch");
    scan();
    var pending = null;
    if (w.MutationObserver) new MutationObserver(function () { if (pending) return; pending = setTimeout(function () { pending = null; scan(); }, 400); }).observe(d.body, { childList: true, subtree: true });
    d.addEventListener("keydown", function (e) { if (e.ctrlKey && e.shiftKey && (e.key === "E" || e.key === "e")) { e.preventDefault(); saveAll(); } });
  }

  w.JHTableExport = { rows: rows, toCsv: toCsv, toTsv: toTsv, csvCell: csvCell, fileName: fileName, scan: scan, saveAll: saveAll };
  if (typeof module === "object" && module.exports) module.exports = w.JHTableExport;
  if (d && d.addEventListener && d.head) { if (d.readyState === "loading") d.addEventListener("DOMContentLoaded", start); else start(); }
})(typeof window !== "undefined" ? window : globalThis, typeof document !== "undefined" ? document : null);
