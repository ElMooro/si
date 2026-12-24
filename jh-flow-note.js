/* jh-flow-note.js 1.0.0 (2026-12-24) jh-reskin-skip - one line of timing under a page's title, from data/flow-dates.json
 * (justhodl-flow-dates): the next date on which big funds trade back to their mix or a lot of options end, and whether the
 * tested record gives a reason to act. It never changes a pick's rank: the effect lasts days, a pick is held for months. */
(function (root) {
  "use strict";
  var PX = "https://justhodl-data-proxy.raafouis.workers.dev/data/flow-dates.json";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function day(d) { return new Date(d + "T12:00:00Z").toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" }); }
  function html(d, today) {
    if (!d || !d.now || !d.now.title) return "";
    var r = d.now.reading || {}, ex = (d.events || []).filter(function (e) { return e.date >= today && /^opex/.test(e.kind); })[0], t = [];
    if (r.date >= today) t.push("<b style='color:#ececec'>" + esc(d.now.title) + ".</b> " + esc(d.now.action || ""));
    if (ex) t.push("Next options expiry: " + esc(day(ex.date)) + (ex.options && ex.options.total_bn ? ", about $" + Math.round((ex.options.total_bn - (ex.options.financing_bn || 0)) / 100) / 10 + " trillion of index options" : "") + ".");
    if (!t.length) return "";
    return "<p class='jh-flow-line' data-side='" + esc(r.side || "") + "' style='margin:8px 0;font-size:13px;line-height:1.6;color:#b8b8b8'>" + t.join(" ") + " <a href='/flow-dates.html' style='color:#2dd4bf'>Dates and sizes</a></p>";
  }
  var api = { version: "1.0.0", html: html };
  root.JHFlowNote = api;
  if (typeof module !== "undefined" && module.exports) { module.exports = api; return; }
  var d = root.document, host = d && d.querySelector("[data-flow-note]");
  if (!host) return;
  function one(u) { return root.fetch(u + "?t=" + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
  one("/data/flow-dates.json").catch(function () { return one(PX); }).then(function (x) { host.innerHTML = html(x, new Date().toISOString().slice(0, 10)); }).catch(function () { host.innerHTML = ""; });
})(typeof window !== "undefined" ? window : this);
