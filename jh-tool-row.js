/* jh-tool-row.js 1.0.0 (2027-01-01) jh-reskin-skip - the site's small buttons in one quiet row under the page's title.
 * Khalid, 2027-01-01, on labels at the right edge: "it blocks the most current data . Like i cant see it"; 2026-12-31: "i need all the space i can get".
 * Up to seven of them floated over the lower corners (Post to X, Page explanation, All engine data, the research notes and the status), on a phone
 * over half the chart. Each keeps its own action; only its place changes. A page that opens on an engine view has them in that view's head
 * (jh-engine-view.js). A page with no title, the chart, the home page and his own pages stay as they are. */
(function (root) {
  "use strict";
  var WHAT = "#jhpx-btn.float,#jhpai-fab,.jed-jump,.jh-tenor-pill,.jh-liq-pill,.jh-lce-pill,.jhi-fab", OFF = /^\/?(index|chart|chart-pro|workspace|khalid|khalidrisk|404)?(\.html)?$|^\/khalid\//;
  var CSS = ".jh-tool-row{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:8px 0 10px}.jh-tool-row:empty{display:none}body>.jh-tool-row{max-width:min(1400px,calc(100% - 32px));margin-left:auto;margin-right:auto}"
    + ".jh-tool-row>*,.jev-tools>*{position:static!important;box-sizing:border-box!important;display:inline-flex!important;align-items:center!important;height:24px!important;width:auto!important;padding:0 9px!important;margin:0!important;border-radius:5px!important;border:1px solid #23262f!important;background:none!important;box-shadow:none!important;transform:none!important;animation:none!important;font:500 11.5px/22px Inter,system-ui,sans-serif!important;letter-spacing:0!important;text-transform:none!important;color:#a9adb7!important;text-decoration:none!important;white-space:nowrap;cursor:pointer}"
    + ".jh-tool-row>*:hover,.jev-tools>*:hover{color:#dfe2e8!important;border-color:#7d828f!important}#jhpx-btn{order:-1}"
    + "@media(max-width:720px){.jh-tool-row{flex-wrap:nowrap;overflow-x:auto;scrollbar-width:none}.jh-tool-row>*{flex:none!important}}";
  function seen(e) { return e && e.offsetHeight > 0; }
  /* right after the block that holds the title, never inside the title's own line */
  function seat(doc) {
    var h = Array.prototype.filter.call(doc.querySelectorAll("h1"), seen)[0]; if (!h) return null;
    var at = h, up = h.parentElement, n = 0, cs;
    while (up && up !== doc.body && up.tagName !== "MAIN" && n++ < 5) { cs = root.getComputedStyle(up); if (/flex/.test(cs.display) && !/^column/.test(cs.flexDirection) || /grid/.test(cs.display)) at = up; up = up.parentElement; }
    return at.parentNode && at !== doc.body ? at : null;
  }
  function tidy(doc) {
    var list = Array.prototype.filter.call(doc.querySelectorAll(WHAT), function (b) { return b.parentNode === doc.body; }), view = doc.querySelector(".jev .jev-tools"), row = doc.querySelector(".jh-tool-row");
    if (view && !seen(view.parentElement)) view = null;
    if (view && row) { while (row.firstChild) view.appendChild(row.firstChild); row.parentNode.removeChild(row); row = null; }
    if (!list.length) return 0;
    if (!doc.getElementById("jh-tool-row-css")) { var s = doc.createElement("style"); s.id = "jh-tool-row-css"; s.textContent = CSS; doc.head.appendChild(s); }
    var to = view || row;
    if (!to) { var at = seat(doc); if (!at) return 0; to = doc.createElement("div"); to.className = "jh-tool-row"; to.setAttribute("data-jh-chrome", "1"); at.parentNode.insertBefore(to, at.nextSibling); }
    list.forEach(function (b) { to.appendChild(b); });
    return list.length;
  }
  root.JHToolRow = { tidy: tidy, seat: seat, OFF: OFF };
  var doc = root.document; if (!doc || !doc.documentElement || OFF.test(String(root.location && root.location.pathname || "")) || /[?&](embed|jhframe)=/.test(String(root.location && root.location.search || ""))) return;
  /* a page's first picture needs a moment: looked at for half a minute, so late buttons join the row too */
  var n = 0, t = root.setInterval(function () { try { if (doc.body && n > 0) tidy(doc); } catch (e) { /* they stay where they were */ } if (++n > 24) root.clearInterval(t); }, 1300);
})(typeof window !== "undefined" ? window : this);
