/* jh-dark-pool-live.js 1.0.0 (2026-12-17)
 * Live FINRA dark-pool panel at the top of the Off-exchange research page
 * (dark-pool.html / offexchange-research.html, GO OFFX).
 * The page's own record (data/dark-pool.json) comes from justhodl-dark-pool,
 * switched off on 2026-12-03, so its numbers stopped in October. This panel
 * reads the live weekly engine justhodl-dark-pool-weekly (data/dark-pool-weekly.json):
 * dark-pool and off-exchange share of all dollars traded, week by week, and the
 * newest week's largest names and biggest movers, with a link to the full desk
 * (institutional-money.html?tab=dark). Dollars are traded, not bought or sold.
 */
(function () {
  "use strict";
  var DOC = "/data/dark-pool-weekly.json", OLD = "/data/dark-pool.json", DESK = "/institutional-money.html?tab=dark";
  var SPX = /^(SPY|IVV|VOO|SPX)$/;

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(v) { return typeof v === "number" && isFinite(v); }
  function money(v) {
    if (!num(v)) return "\u2013";
    var a = Math.abs(v);
    if (a >= 1e12) return "$" + (v / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return "$" + (v / 1e9).toFixed(1) + "B";
    if (a >= 1e6) return "$" + (v / 1e6).toFixed(0) + "M";
    return "$" + Math.round(v).toLocaleString("en-US");
  }
  function pct(v, d) { return num(v) ? v.toFixed(d == null ? 1 : d) + "%" : "\u2013"; }
  function signed(v, d) { return num(v) ? (v > 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) : "\u2013"; }
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  function day(s) { var m = /^(\d{4})-(\d\d)-(\d\d)/.exec(String(s || "")); return m ? MON[+m[2] - 1] + " " + (+m[3]) + ", " + m[1] : "\u2013"; }

  /* Leaders first: S&P 500 funds on top, the rest keep the board's own order. */
  function spxFirst(rows) {
    rows = (rows || []).slice();
    return rows.filter(function (r) { return SPX.test(r.t); }).concat(rows.filter(function (r) { return !SPX.test(r.t); }));
  }

  /* Two lines over the weeks: dark pools' share and all off-exchange share of every dollar traded. */
  function chart(tot) {
    var pts = (tot || []).filter(function (x) { return num(x[6]) && num(x[7]); });
    if (pts.length < 2) return "";
    var W = 760, H = 210, L = 42, R = 12, T = 12, B = 28, lo = 0, hi = 0;
    pts.forEach(function (x) { hi = Math.max(hi, x[7], x[6]); });
    hi = Math.ceil((hi + 2) / 10) * 10;
    function X(i) { return L + (W - L - R) * i / (pts.length - 1); }
    function Y(v) { return T + (H - T - B) * (1 - (v - lo) / (hi - lo)); }
    function path(j) { return pts.map(function (x, i) { return (i ? "L" : "M") + X(i).toFixed(1) + " " + Y(x[j]).toFixed(1); }).join(""); }
    var g = "";
    for (var v = 0; v <= hi; v += 10) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v) + '" y2="' + Y(v) + '" stroke="#24364b"/><text x="' + (L - 6) + '" y="' + (Y(v) + 4) + '" text-anchor="end" fill="#8ea3bb" font-size="11">' + v + "%</text>";
    var step = Math.max(1, Math.round(pts.length / 6));
    pts.forEach(function (x, i) { if (i % step === 0 || i === pts.length - 1) g += '<text x="' + X(i) + '" y="' + (H - 8) + '" text-anchor="middle" fill="#8ea3bb" font-size="11">' + esc(day(x[0]).replace(/,.*$/, "")) + "</text>"; });
    var dots = pts.map(function (x, i) {
      return '<rect x="' + (X(i) - (W - L - R) / pts.length / 2) + '" y="' + T + '" width="' + ((W - L - R) / pts.length) + '" height="' + (H - T - B) + '" fill="transparent"><title>Week of ' + esc(day(x[0])) + ": dark pools " + pct(x[6]) + ", all off-exchange " + pct(x[7]) + " of all dollars traded (" + esc(money(x[1])) + " in dark pools)</title></rect>";
    }).join("");
    var last = pts[pts.length - 1];
    return '<svg class="dpl-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Dark pools\u2019 and all off-exchange share of every dollar traded, by week">' + g +
      '<path d="' + path(7) + '" fill="none" stroke="#f0b35a" stroke-width="2.2"/><path d="' + path(6) + '" fill="none" stroke="#5fd0f2" stroke-width="2.2"/>' +
      '<circle cx="' + X(pts.length - 1) + '" cy="' + Y(last[7]) + '" r="3.5" fill="#f0b35a"/><circle cx="' + X(pts.length - 1) + '" cy="' + Y(last[6]) + '" r="3.5" fill="#5fd0f2"/>' + dots + "</svg>" +
      '<p class="dpl-key"><span style="color:#f0b35a">\u25cf All off-exchange</span> <span style="color:#5fd0f2">\u25cf Dark pools</span> \u00b7 share of all dollars traded on the consolidated tape, ' + pts.length + " weeks</p>";
  }

  function board(title, sub, rows, col) {
    rows = spxFirst(rows).slice(0, 10);
    if (!rows.length) return "";
    var h = '<div class="dpl-board"><h3>' + esc(title) + (sub ? ' <span>' + esc(sub) + "</span>" : "") + '</h3><div class="or-scroll"><table><thead><tr><th>Ticker</th><th>Dark pools</th><th>Of its volume</th><th>Against 4 weeks</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      var c = num(r.ats_chg) ? (r.ats_chg >= 0 ? "#4ade80" : "#ff6b6b") : "";
      h += '<tr' + (SPX.test(r.t) ? ' class="dpl-spx"' : "") + '><td><a href="/chart.html?s=' + encodeURIComponent(r.t) + '" title="' + esc(r.n) + '">' + esc(r.t) + "</a></td><td>" + esc(money(r.ats)) + "</td><td>" + esc(pct(r.ats_pct)) +
        '</td><td style="color:' + c + '">' + esc(signed(r.ats_chg)) + "%</td></tr>";
    });
    return h + "</tbody></table></div></div>";
  }

  function html(D, oldDate) {
    var tot = D.totals || [], last = tot[tot.length - 1] || [], prev = tot[tot.length - 2] || [], a = D.as_of || {}, b = D.boards || {};
    var dShare = num(last[6]) && num(prev[6]) ? last[6] - prev[6] : null;
    var h = '<div class="or-section-heading"><h2>FINRA dark pools, every week</h2><a class="dpl-open" href="' + DESK + '">Open the full dark-pool desk \u2192</a></div>';
    h += '<p>Live from FINRA\u2019s weekly file. Largest stocks: week of ' + esc(day(a.T1)) + "; other listed stocks: week of " + esc(day(a.T2)) + ". FINRA publishes two to four weeks late. Dollars traded, not bought or sold: the file has no side.</p>";
    h += '<div class="or-stats"><div><strong>' + esc(money(last[1])) + "</strong><span>in dark pools, week of " + esc(day(last[0])) + "</span></div>" +
      "<div><strong>" + esc(pct(last[6])) + "</strong><span>dark pools\u2019 share of all dollars traded" + (num(dShare) ? " (" + signed(dShare) + " pts on the week)" : "") + "</span></div>" +
      "<div><strong>" + esc(pct(last[7])) + "</strong><span>all off-exchange share, with wholesalers</span></div>" +
      "<div><strong>" + esc(money(last[2])) + "</strong><span>wholesalers and internalisers</span></div></div>";
    h += chart(tot);
    h += '<div class="dpl-boards">' + board("Most dollars in dark pools", "newest week", b.largest) + board("Dark-pool dollars rose most", "against its 4 weeks before", b.rise) +
      board("Share of volume rose most", "points of its volume", b.share_rise) + board("Dark-pool dollars fell most", "", b.fall) + "</div>";
    h += '<p class="or-note">The sections below are the older off-exchange record' + (oldDate ? ", last updated " + esc(oldDate) : "") + ". Its engine was switched off on Dec 3, 2026; the weekly figures above replace it.</p>";
    return h;
  }

  function css() {
    if (document.getElementById("dpl-css")) return;
    var s = document.createElement("style"); s.id = "dpl-css";
    s.textContent = ".dpl-chart{width:100%;height:auto;display:block;margin:6px 0 0}.dpl-key{font-size:13px;margin:4px 0 16px}.dpl-key span{margin-right:14px}" +
      ".dpl-boards{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px}.dpl-board h3{font-size:16px;margin:8px 0 0}.dpl-board h3 span{font-size:12px;color:var(--or-muted,#b3c0d1);font-weight:400}" +
      ".dpl-board .or-scroll{margin:8px 0}.dpl-board td,.dpl-board th{padding:7px 10px}.dpl-spx td{background:#14263a}.dpl-open{white-space:nowrap}" +
      "@media(max-width:800px){.dpl-boards{grid-template-columns:1fr}}";
    document.head.appendChild(s);
  }

  function mount() {
    var desk = document.querySelector("[data-offexchange]");
    if (!desk || document.getElementById("dpl")) return;
    var sec = document.createElement("section");
    sec.id = "dpl"; sec.className = "or-panel"; sec.setAttribute("data-jh-key", "offexchange-live-weekly");
    sec.innerHTML = "<p>Reading FINRA\u2019s weekly dark-pool file\u2026</p>";
    var head = desk.querySelector(".or-header");
    var status = desk.querySelector("[data-oe-status]");
    var after = status || head;
    if (after && after.parentNode === desk) desk.insertBefore(sec, after.nextSibling); else desk.insertBefore(sec, desk.firstChild);
    css();
    var oldDate = "";
    var oldP = fetch(OLD, { method: "HEAD", cache: "no-store" }).then(function (r) {
      var lm = r.ok && r.headers.get("last-modified"); if (lm) { var d = new Date(lm); if (!isNaN(d)) oldDate = MON[d.getUTCMonth()] + " " + d.getUTCDate() + ", " + d.getUTCFullYear(); }
    }).catch(function () {});
    fetch(DOC, { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
      .then(function (D) { return oldP.then(function () { sec.innerHTML = html(D, oldDate); }); })
      .catch(function () { sec.innerHTML = '<p>The weekly dark-pool file did not load. <a href="' + DESK + '">Open the dark-pool desk</a>.</p>'; });
  }

  window.JHDarkPoolLive = { html: html, spxFirst: spxFirst, chart: chart };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount, { once: true }); else mount();
})();
