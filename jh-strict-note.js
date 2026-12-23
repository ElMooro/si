/* jh-strict-note.js 1.0.0 (2026-12-23) jh-reskin-skip - one line under a tested record: what is left of it after the strict test.
 * Khalid, 2026-12-23 03:36 UTC: "...get it exactly how would hedge funds and institutional investors want it". The engines' strict
 * blocks (aws/shared/strict_test.py): trading costs from the names replaced each month, survivors, and the luck bar (t 2 in the years
 * the rule never saw, t 3 on the whole record). Used by hottest themes, combined score and regime board; Proven tools has all of them. */
(function (root) {
  "use strict";
  var W = { pass: "PASSES THE STRICT TEST", after_costs: "HOLDS AFTER COSTS", weak: "WEAK AFTER COSTS", fails: "GONE AFTER COSTS", untested: "NOT CHECKED" };
  var C = { pass: "#22c55e", after_costs: "#86efac", weak: "#fcd34d", fails: "#fca5a5", untested: "#8c8c8c" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function chip(v) { return "<span class='jh-st' data-st='" + esc(v) + "' style='display:inline-block;font-family:ui-monospace,Menlo,Consolas,monospace;font-size:10.5px;padding:1px 6px;border-radius:4px;border:1px solid " + (C[v] || "#383838") + ";color:" + (C[v] || "#8c8c8c") + ";white-space:nowrap;margin-right:6px'>" + esc(W[v] || v) + "</span>"; }
  /* st: an engine's strict block; label: what was tested (optional) */
  function html(st, label) {
    if (!st || !st.verdict) return "";
    if (st.error) return "";
    return "<p class='jh-st-line' data-st='" + esc(st.verdict) + "' style='margin:8px 0;font-size:13px;line-height:1.6;color:#b8b8b8'>" + chip(st.verdict) + (label ? "<b style='color:#ececec'>" + esc(label) + ":</b> " : "") + esc(st.words || "") +
      " <a href='/proven-tools.html#s-strict' style='color:#F0B429'>Strict test</a></p>";
  }
  var api = { version: "1.0.0", html: html, chip: chip, WORDS: W };
  root.JHStrictNote = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : this);
