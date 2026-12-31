/* jh-chart-khalid-tags.js 1.1.0 (2026-12-31) - marker color tags for the indicators in the Khalid menu on chart.html,
   and in the S&P 500 drop box (jh-chart-spx.js) since 1.1.0; one indicator has one color, whichever menu shows it.
   Khalid, Dec 28 2026 18:23 UTC: "Add market yellow, green, orange, red color tags all in marker super bright to khalid indicators
   so i can color tag them. The ones i color tag move to the top".

   One color per indicator, or none. Tagged ones stand in a group of their own at the top of the menu: yellow, green, orange, red (the
   order he named them), the newest tag first inside a color. Kept in this browser (jh-khalid-tags) and at the door for all his devices
   (/_door/tags, the same store as his names). Every tag has its own date and the newer one stays, so two devices never undo each other;
   an empty color is a tag he took off. A menu can ask for one color ahead of the others: list("red"). jh-chart-khalid.js draws the menu and loads this file.
   jh-reskin-skip: the four colors are the point of it. */
(function (root) {
  "use strict";
  if (root.JHKhalidTags && root.document) return;
  var KEY = "jh-khalid-tags", MOST = 500;
  var COLORS = [["yellow", "#fff200"], ["green", "#2bff2b"], ["orange", "#ff9500"], ["red", "#ff2d2d"]];
  var HEX = {}, RANK = {};
  COLORS.forEach(function (c, i) { HEX[c[0]] = c[1]; RANK[c[0]] = i; });

  /* ---------------------------------------------------------------- the store: {v:1, m:{"l:<indicator>":{n:"yellow", at}}} */
  function tidy(d) {
    var m = {}, s = d && d.m && typeof d.m === "object" ? d.m : {};
    Object.keys(s).slice(0, MOST).forEach(function (k) { var x = s[k]; if (/^l:[\w.:-]{1,80}$/.test(k) && x && +x.at > 0) m[k] = { n: HEX[x.n] ? x.n : "", at: Math.round(+x.at) }; });
    return { v: 1, m: m };
  }
  function merge(a, b) { a = tidy(a); b = tidy(b); Object.keys(b.m).forEach(function (k) { if (!a.m[k] || b.m[k].at > a.m[k].at) a.m[k] = b.m[k]; }); return a; }
  function same(a, b) { var x = Object.keys(a.m); return x.length === Object.keys(b.m).length && x.every(function (k) { return b.m[k] && a.m[k].at === b.m[k].at && a.m[k].n === b.m[k].n; }); }
  function put(d, id, color, now) { d = tidy(d); var k = "l:" + id, was = d.m[k]; d.m[k] = { n: HEX[color] ? color : "", at: Math.max(now || Date.now(), was ? was.at + 1 : 0) }; return d; }
  function order(d, first) {                       // first: a color that goes ahead of the others
    var rank = function (c) { return c === first ? -1 : RANK[c]; };
    return Object.keys(d.m).filter(function (k) { return d.m[k].n; }).map(function (k) { return { id: k.slice(2), color: d.m[k].n, at: d.m[k].at }; })
      .sort(function (a, b) { return rank(a.color) - rank(b.color) || b.at - a.at || (a.id < b.id ? -1 : 1); });
  }
  var pure = { version: "1.1.0", KEY: KEY, COLORS: COLORS, tidy: tidy, merge: merge, same: same, put: put, order: order };
  if (typeof module !== "undefined" && module.exports) module.exports = pure;
  if (!root.document || !root.localStorage) return;

  var D = null, raw = null, heard = [], pushT = 0, asked = 0;
  function read() { var s = null; try { s = root.localStorage.getItem(KEY); } catch (e) {} if (!D || s !== raw) { raw = s; try { D = tidy(JSON.parse(s || "null")); } catch (e) { D = tidy(null); } } return D; }
  function write(d) { D = d; raw = JSON.stringify(d); try { root.localStorage.setItem(KEY, raw); } catch (e) {} }
  function tell() { heard.forEach(function (f) { try { f(); } catch (e) {} }); }
  function take(d) { var n = merge(read(), d); if (same(n, D)) return false; write(n); tell(); return true; }
  function there() { return root.location && root.location.protocol === "https:" && root.fetch; }
  function pull(now) {
    if (!there() || (!now && Date.now() - asked < 5000)) return Promise.resolve(false);
    asked = Date.now();
    return root.fetch("/_door/tags", { credentials: "same-origin", cache: "no-store" }).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) {
      if (!d || !d.m) return false;
      var newer = !same(merge(d, read()), tidy(d));   // a tag this device set while it was offline
      take(d); if (newer) push();
      return true;
    }).catch(function () { return false; });
  }
  function push() {
    clearTimeout(pushT); if (!there()) return;
    pushT = setTimeout(function () {
      root.fetch("/_door/tags", { method: "POST", credentials: "same-origin", keepalive: true, headers: { "Content-Type": "application/json" }, body: JSON.stringify(read()) })
        .then(function (r) { return r.ok ? r.json() : null; }).then(function (d) { if (d && d.m) take(d); }).catch(function () {});
    }, 300);
  }
  function get(id) { var x = read().m["l:" + id]; return x ? x.n : ""; }
  function set(id, color) { write(put(read(), id, color)); tell(); push(); }

  /* ---------------------------------------------------------------- the button on each row and the four colors it opens */
  var open = "";
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function button(id, name) {
    var c = get(id);
    return "<button type=button class='jhkt" + (c ? " on" : "") + "' data-ktag='" + esc(id) + "' aria-expanded=" + (open === id) + " title='" + (c ? "Tagged " + c + ". Change or remove the color" : "Give it a color tag") + "' aria-label='Color tag for " + esc(name) + (c ? ", " + c : "") + "'><span" + (c ? " style='background:" + HEX[c] + "'" : "") + "></span></button>";
  }
  function strip(id, name) {
    if (open !== id) return "";
    var c = get(id);
    return "<div class=jhkt-s role=group aria-label='Colors for " + esc(name) + "'>" + COLORS.map(function (x) {
      return "<button type=button class=jhkt-c data-kid='" + esc(id) + "' data-kcol='" + x[0] + "' style='background:" + x[1] + "' aria-pressed=" + (c === x[0]) + " aria-label='" + x[0] + "' title='" + x[0].charAt(0).toUpperCase() + x[0].slice(1) + "'>" + (c === x[0] ? "✓" : "") + "</button>";
    }).join("") + (c ? "<button type=button class=jhkt-n data-kid='" + esc(id) + "' data-kcol=''>Remove</button>" : "") + "</div>";
  }
  function mark(id) { var c = get(id); return c ? " class=jhkt-m style='background:" + HEX[c] + "'" : ""; }
  /* a press inside the menu; true when it was one of these buttons */
  function press(target) {
    var b = target && target.closest ? target.closest("[data-ktag],[data-kcol]") : null;
    if (!b) return "";
    if (b.hasAttribute("data-ktag")) { var id = b.getAttribute("data-ktag"); open = open === id ? "" : id; return { id: id }; }
    var to = b.getAttribute("data-kid"), col = b.getAttribute("data-kcol");
    open = "";
    if (get(to) !== col) set(to, col);
    return { id: to, moved: true };
  }
  function css() {
    if (root.document.getElementById("jhkt-css")) return;
    var s = root.document.createElement("style"); s.id = "jhkt-css";
    s.textContent = ":is(#jhk-menu,#jhsp-menu) .jhkt{flex:none;background:none;border:0;padding:0 2px 0 10px;width:30px;align-self:stretch;cursor:pointer;display:flex;align-items:center}:is(#jhk-menu,#jhsp-menu) .jhkt span{width:15px;height:15px;border-radius:4px;box-sizing:border-box;opacity:.5;background:conic-gradient(from 45deg,#fff200 0 25%,#2bff2b 0 50%,#ff9500 0 75%,#ff2d2d 0)}" +
      ":is(#jhk-menu,#jhsp-menu) .jhkt:hover span,:is(#jhk-menu,#jhsp-menu) .jhkt[aria-expanded=true] span,:is(#jhk-menu,#jhsp-menu) .jhkt.on span{opacity:1}:is(#jhk-menu,#jhsp-menu) .jhkt+button.go{padding-left:6px}" +
      ":is(#jhk-menu,#jhsp-menu) .jhkt-m{color:#000!important;font-weight:600;padding:3px 7px;border-radius:3px;min-width:0}:is(#jhk-menu,#jhsp-menu) .jhkt-vd{display:block;color:#868b99;font-size:11px;padding:1px 7px 0}" +
      ":is(#jhk-menu,#jhsp-menu) .jhkt-s{display:flex;gap:8px;align-items:center;padding:4px 12px 8px 36px}:is(#jhk-menu,#jhsp-menu) .jhkt-c{flex:none;width:44px;height:30px;border:2px solid transparent;border-radius:5px;color:#000;font:700 15px/1 -apple-system,Segoe UI,Roboto,sans-serif;cursor:pointer;padding:0}:is(#jhk-menu,#jhsp-menu) .jhkt-c:hover,:is(#jhk-menu,#jhsp-menu) .jhkt-c[aria-pressed=true]{border-color:var(--fg,#fff)}" +
      ":is(#jhk-menu,#jhsp-menu) .jhkt-n{background:none;border:1px solid var(--line,#2a2e39);border-radius:5px;color:inherit;font:inherit;height:30px;padding:0 9px;cursor:pointer}" +
      ":is(#jhk-menu,#jhsp-menu) .jhkt-top{border-bottom:1px solid var(--line,#2a2e39);padding-bottom:6px;margin-bottom:2px}@media(pointer:coarse){:is(#jhk-menu,#jhsp-menu) .jhkt-c,:is(#jhk-menu,#jhsp-menu) .jhkt-n{height:38px}#jhk-menu .row button.go,#jhk-menu .khi-r button.go{padding-top:9px;padding-bottom:9px}}";
    (root.document.head || root.document.documentElement).appendChild(s);
  }
  root.addEventListener("storage", function (e) { if (e.key === KEY) { read(); tell(); } });
  root.document.addEventListener("visibilitychange", function () { if (!root.document.hidden) pull(); });
  root.JHKhalidTags = { version: pure.version, COLORS: COLORS, get: get, set: set, list: function (first) { return order(read(), first); }, button: button, strip: strip, mark: mark, press: press, css: css, pull: pull, shut: function () { open = ""; }, on: function (f) { heard.push(f); }, pure: pure };
  if (root.jhKhalid && root.jhKhalid.paint) root.jhKhalid.paint();
  setTimeout(function () { pull(true); }, 1500);
})(typeof window !== "undefined" ? window : globalThis);
