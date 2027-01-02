/* jh-tool-verdicts.js 1.0.0 (2026-12-21) jh-reskin-skip (green, blue and grey are the verdict, not theme)
 *
 * Khalid, 2026-12-21 22:02 UTC: "Build all three" - the third: tools whose tests showed an edge come first, the many that showed none
 * go into a reference group. Moved, never removed: every icon, page and command still opens.
 *
 * Reads /data/tool-verdicts.json (engine justhodl-tool-verdicts, daily 05:20 UTC: each tool's verdict from its own tested record) and
 * tells every menu which group a tool is in today, so the groups follow the tests by themselves:
 *   edge = Proven, risk = Cuts risk, weak / none = Reference (tested, no edge), untested = Not tested (never called a failure).
 * Without the document (first visit offline, or the engine down) every menu stays exactly as it was before.
 *
 * One file, two places, byte for byte (tests/tool-verdicts.test.js): the site (/jh-tool-verdicts.js) and the Windows app
 * (desktop/src/shared/toolverdicts.js; the app reads the document itself and hands it over with set()).
 */
(function (root) {
  "use strict";
  var VERSION = "1.0.0", KEY = "jh_toolverdicts", URL_ = "/data/tool-verdicts.json", FRESH = 3600000;
  var LABEL = { edge: "Proven", risk: "Cuts risk", weak: "Weak edge", none: "No edge", untested: "Not tested", mixed: "Mixed" };
  var TITLE = { proven: "Proven", risk: "Cuts risk", pages: "More", ref: "Reference: tested, no edge" };
  var GROUP = { edge: "proven", risk: "risk", weak: "ref", none: "ref", untested: "untested" };
  var HEX = { edge: "#22c55e", risk: "#38bdf8", weak: "#a3a3a3", none: "#8a8a8a", untested: "#8a8a8a", mixed: "#a3a3a3" };
  var D = null, subs = [], asked = false;

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  /* only what the menus need, so the kept copy stays small; the page reads the whole document itself */
  function slim(d) {
    if (!d || typeof d !== "object" || !d.icons || !d.links || !d.counts) return null;
    var say = {};
    var list = d.list || { proven: [], risk: [] };
    (d.tools || []).forEach(function (t) {
      if (!t) return;
      if (t.icon) say[t.icon] = t.record;
      if (!d.list && t.kind === "tool" && list[t.group] && t.href && t.href !== "/chart.html") list[t.group].push([t.href, t.name]);
    });
    return { icons: d.icons, links: d.links, counts: d.counts, groups: d.groups || {}, generated_at: d.generated_at || "", headline: d.headline || "", say: d.say || say, list: list };
  }
  function set(d) {
    var s = slim(d); if (!s) return false;
    var same = D && JSON.stringify(D) === JSON.stringify(s);
    D = s;
    if (!same) subs.slice().forEach(function (f) { try { f(D); } catch (e) {} });
    return true;
  }
  function store() { try { return root.localStorage || null; } catch (e) { return null; } }
  /* the kept copy first (no wait, no jump), then today's document when that copy is over an hour old */
  function load() {
    if (asked) return; asked = true;
    var ls = store(), at = 0;
    try { var c = ls && JSON.parse(ls.getItem(KEY) || "null"); if (c && c.d && set(c.d)) at = +c.at || 0; } catch (e) {}
    if (at && Date.now() - at < FRESH) return;
    if (typeof root.fetch !== "function") return;
    root.fetch(URL_).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }).then(function (d) {
      if (set(d) && ls) try { ls.setItem(KEY, JSON.stringify({ at: Date.now(), d: D })); } catch (e) {}
    }).catch(function () { asked = false; });
  }
  function on(f) { subs.push(f); if (D) f(D); load(); }

  function icon(id) { return (D && D.icons[id]) || null; }
  /* a page or section: { v, g, n }; a section holding tools of several groups is "mixed" and stays among the plain pages */
  function link(href) {
    var x = D && D.links[href]; if (!x) return null;
    if (!x.mixed) return { v: x.v, g: x.g || GROUP[x.v], n: x.n };
    return { v: "mixed", g: "pages", n: x.n };
  }
  function counted(n) {
    return ["edge", "risk", "weak", "none", "untested"].filter(function (k) { return n && n[k]; }).map(function (k) { return n[k] + " " + LABEL[k].toLowerCase(); }).join(", ");
  }
  function badge(x) {
    if (!x) return "";
    var tip = x.v === "mixed" ? "Several tools here: " + counted(x.n) : { edge: "Held up in testing", risk: "Smaller falls in testing, no extra return", weak: "Helped a little in testing", none: "Tested, no edge", untested: "Nobody has tested it yet; that is not a failure" }[x.v];
    var word = x.v === "mixed" ? (x.n && x.n.edge ? x.n.edge + " proven" : "mixed") : LABEL[x.v].toLowerCase();
    return '<i class="jhtv" data-v="' + esc(x.v) + '" title="' + esc(tip) + '" style="font-style:normal;font-size:10px;line-height:1.5;margin-left:6px;padding:0 5px;border-radius:3px;white-space:nowrap;color:' + HEX[x.v] + ";border:1px " + (x.v === "untested" ? "dashed" : "solid") + " " + HEX[x.v] + '55">' + esc(word) + "</i>";
  }
  /* a list of [href, title] in groups, its own order kept inside each: proven, cuts risk, the pages without one verdict, reference.
     null = nothing to group (no document, or no tool in the list), so the caller draws its plain list. */
  function groupLinks(links) {
    if (!D) return null;
    var g = { proven: [], risk: [], pages: [], ref: [] }, hit = 0;
    links.forEach(function (l) { var x = link(l[0]); if (x) hit++; g[x && g[x.g] ? x.g : "pages"].push({ href: l[0], title: l[1], x: x }); });
    if (!hit) return null;
    return ["proven", "risk", "pages", "ref"].filter(function (k) { return g[k].length; }).map(function (k) { return { key: k, title: TITLE[k], items: g[k] }; });
  }
  /* the Proven tools category: its own page's sections, then every proven tool and every tool that cuts risk, by name */
  function groupCat(cat) {
    if (!D || !cat) return null;
    if (cat.id !== "t-proven") return groupLinks(cat.links);
    var mk = function (l) { return { href: l[0], title: l[1], x: null }; };
    return [{ key: "pages", title: "The list", items: cat.links.map(mk) }, { key: "proven", title: TITLE.proven, items: D.list.proven.map(mk) }, { key: "risk", title: TITLE.risk, items: D.list.risk.map(mk) }]
      .filter(function (g) { return g.items.length; });
  }
  /* a verdict in plain words for places that show text only (the app's left bar); empty when the group's title already says it */
  function word(x) { return !x ? "" : x.v === "untested" ? "not tested" : x.v === "mixed" ? (x.n && x.n.edge ? x.n.edge + " proven" : "") : ""; }
  /* icon ids in groups, own order kept; an icon the document does not know stays with the proven ones it stood beside */
  function groupIcons(ids) {
    if (!D) return null;
    var g = { proven: [], risk: [], ref: [] }, hit = 0;
    ids.forEach(function (id) { var x = icon(id); if (x) hit++; g[!x ? "proven" : x.g === "risk" ? "risk" : x.g === "proven" ? "proven" : "ref"].push(id); });
    return hit ? g : null;
  }

  /* the chart's Indicators menu: its QUANT part in groups, a verdict beside each Core six and Quant row. Rows are moved, never
     removed, and the menu's own search, stars and settings keep working because they are the same rows. */
  function chartMenu(menu) {
    if (!menu || !D || !menu.querySelectorAll) return;
    var doc = menu.ownerDocument, labs = [].slice.call(menu.querySelectorAll(".lab")), i, at = null;
    [].slice.call(menu.querySelectorAll(".irow button[data-tog]")).forEach(function (b) {
      var id = b.getAttribute("data-tog"), x = icon(id === "xyoy" ? "yoyf" : id);
      if (!x || b.querySelector(".jhtv")) return;
      b.insertAdjacentHTML("beforeend", badge(x));
      if (D.say[id === "xyoy" ? "yoyf" : id]) b.title = D.say[id === "xyoy" ? "yoyf" : id];
    });
    for (i = 0; i < labs.length; i++) if (/^QUANT \(HEDGE FUND TOOLS\)$/.test((labs[i].textContent || "").trim())) at = labs[i];
    if (!at) return;
    var rows = [], n = at.nextElementSibling, by = {};
    while (n && n.classList && n.classList.contains("irow")) { rows.push(n); n = n.nextElementSibling; }
    var ids = rows.map(function (r) { var id = r.querySelector("[data-tog]").getAttribute("data-tog"); by[id] = r; return id; });
    var g = groupIcons(ids); if (!g) return;
    var end = n, par = at.parentNode;
    [["proven", "QUANT \u00b7 PROVEN IN TESTING"], ["risk", "QUANT \u00b7 CUTS RISK"], ["ref", "QUANT \u00b7 REFERENCE, TESTED AND NO EDGE"]].forEach(function (k) {
      if (!g[k[0]].length) return;
      var l = doc.createElement("div"); l.className = "lab"; l.setAttribute("data-jhtv", k[0]); l.textContent = k[1];
      par.insertBefore(l, end);
      g[k[0]].forEach(function (id) { par.insertBefore(by[id], end); });
    });
    par.removeChild(at);
  }
  function watchMenu() {
    var doc = root.document; if (!doc || typeof root.MutationObserver === "undefined") return;
    var tries = 0;
    function go() {
      var m = doc.getElementById("menu"); if (!m) return false;
      if (m.getAttribute("data-tv-watch")) return true;
      m.setAttribute("data-tv-watch", "1");
      var run = function () { try { chartMenu(m); } catch (e) {} };
      new root.MutationObserver(run).observe(m, { childList: true });
      on(run); return true;
    }
    if (!go()) { var t = setInterval(function () { if (go() || ++tries > 120) clearInterval(t); }, 500); }
  }

  var api = { version: VERSION, load: load, set: set, on: on, data: function () { return D; }, icon: icon, link: link, badge: badge, word: word, groupLinks: groupLinks, groupCat: groupCat, groupIcons: groupIcons,
    chartMenu: chartMenu, watchMenu: watchMenu, label: LABEL, hex: HEX, group: GROUP };
  root.JHToolVerdicts = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : this);
