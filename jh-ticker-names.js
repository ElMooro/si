/* jh-ticker-names.js - the ticker library on data.html (2026-12-26, his words: "add to my data.html a library that convert every tradingview
 * ticker symbol on my list to its full name so its easy for me to look for it in other databases").
 *
 * data/watch-barometers/names.json is written once a day by the watchlist barometers: every ticker on his TradingView lists with its full
 * name, where the name comes from, what kind of thing it is, where it trades, its code in other databases and whether it has live data.
 * A ticker nobody names any more says so. The list is read only when the section comes near the screen. */
(function (root) {
  "use strict";
  var doc = root.document, STEP = 60;
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function fmt(n) { return Number(n || 0).toLocaleString("en-US"); }
  function plain(s) { return String(s || "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-z0-9]+/g, " ").trim(); }
  /* One object per row, with the words a search looks through. */
  function open(d) {
    return d.rows.map(function (r) {
      var p = d.places[r[4]] || ["", ""], o = { t: r[0], n: r[1], from: r[2] < 0 ? "" : d.from[r[2]], k: d.kinds[r[3]], place: p[0], land: p[1], codes: r[5], live: !!r[6], by: r[6] ? r[7] : "", why: r[6] ? "" : d.why[r[7]], lists: r[8] };
      o.code = r[0].split(":").pop().toLowerCase(); o.name = " " + plain(r[1]); o.words = " " + plain([r[0], r[1], root.JHNames && root.JHNames.t ? root.JHNames.t(r[0]) : "", p[0], p[1], o.k, r[5].join(" ")].join(" ")) + " ";
      return o;
    });
  }
  /* The ticker itself first, then tickers and names that start with the words, then every row that holds them all; the order of the list stays inside each group. */
  function find(rows, q, show, kind) {
    var w = plain(q).split(" ").filter(Boolean), whole = String(q || "").trim().toLowerCase(), out = [[], [], [], []];
    rows.forEach(function (r) {
      if ((show === "live" && !r.live) || (show === "blank" && r.live) || (show === "unnamed" && r.n) || (kind && r.k !== kind)) return;
      if (!w.length) { out[0].push(r); return; }
      if (r.t.toLowerCase() === whole || r.code === whole) out[0].push(r);
      else if (w.every(function (x) { return r.words.indexOf(x) >= 0; })) out[r.code.indexOf(whole) === 0 || r.name.indexOf(" " + w.join(" ")) === 0 ? 1 : w.every(function (x) { return r.words.indexOf(" " + x) >= 0; }) ? 2 : 3].push(r);
    });
    return out[0].concat(out[1], out[2], out[3]);
  }
  function csv(rows) {
    function q(s) { return '"' + String(s).replace(/"/g, '""').replace(/^([=+\-@])/, "'$1") + '"'; }
    return "\ufeff" + ["Ticker,Full name,Kind,Where,Country,Code in other databases,Live data,Note"].concat(rows.map(function (r) {
      return [r.t, r.n || "No name found", r.k, r.place, r.land, r.codes.join("; "), r.live ? "Yes" : "No", r.by || r.why].map(q).join(",");
    })).join("\r\n");
  }
  function look(r) {
    var q = encodeURIComponent(r.n.slice(0, 120));
    return '<a target="_blank" rel="noopener noreferrer" href="https://fred.stlouisfed.org/searchresults/?st=' + q + '">FRED</a><a target="_blank" rel="noopener noreferrer" href="https://finance.yahoo.com/lookup/?s=' + q + '">Yahoo</a><a target="_blank" rel="noopener noreferrer" href="https://www.google.com/search?q=' + q + '">Google</a>';
  }
  function row(r) {
    return '<li class="jtn-r"><div class="jtn-t"><a href="/chart.html?symbol=' + encodeURIComponent(r.t) + '" data-tick="' + esc(r.t) + '" data-tn="' + esc(r.n) + '"' + (r.live ? "" : " data-dead") + ' title="' + (r.live ? "Open its chart" : "Why it has no chart") + '">' + esc(r.t.length > 60 ? r.t.slice(0, 58) + "\u2026" : r.t) + "</a>" +
      '<span class="jtn-s ' + (r.live ? "jtn-on" : "jtn-off") + '">' + (r.live ? "Live data" : "No live data") + "</span></div>" +
      '<div class="jtn-m"><div class="jtn-n' + (r.n ? "" : " jtn-no") + '">' + (r.n ? esc(r.n) : "No name found") + "</div>" + (root.JHNames && root.JHNames.t && root.JHNames.t(r.t) ? '<div class="jtn-w" style="color:#F0B429">Your name for it: ' + esc(root.JHNames.t(r.t)) + "</div>" : "") +
      '<div class="jtn-g">' + [r.k, r.place, r.land].filter(Boolean).map(esc).join(" \u00b7 ") + "</div>" +
      (r.by || r.why ? '<div class="jtn-w">' + esc(r.by ? r.by.charAt(0).toUpperCase() + r.by.slice(1) : r.why) + "</div>" : "") + "</div>" +
      '<div class="jtn-c">' + (r.codes.length ? r.codes.map(function (c) { return '<button type="button" data-copy="' + esc(c.replace(/^(FRED|Yahoo|ISIN|ECB|Cboe|CFTC market code|Eurostat|OECD|BIS|IMF|World Bank|Data library) /, "")) + '" title="Copy this code">' + esc(c) + "</button>"; }).join("") : '<span class="jtn-g">No code elsewhere known</span>') + "</div>" +
      '<div class="jtn-a">' + (r.n ? '<button type="button" class="jtn-copy" data-copy="' + esc(r.n) + '">Copy name</button><span class="jtn-l">' + look(r) + "</span>" : "") + "</div></li>";
  }
  function css() {
    if (doc.getElementById("jtn-css")) return;
    var s = doc.createElement("style"); s.id = "jtn-css";
    s.textContent = ".jtn{margin:0 0 20px;padding:16px;background:#0d141c;border:1px solid #1c2733;border-radius:10px;font-family:system-ui,-apple-system,'Segoe UI',sans-serif;min-height:220px}" +
      ".jtn h2{margin:0 0 4px;font-size:17px;color:#e8f1f8}.jtn p{margin:0 0 12px;color:#9db4c6;font-size:13px;line-height:1.45}" +
      ".jtn input,.jtn select{box-sizing:border-box;background:#070b10;color:#e8f1f8;border:1px solid #2f4a6a;border-radius:8px;padding:10px 12px;font-size:16px}.jtn input{width:100%;margin:0 0 10px}" +
      ".jtn-f{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 6px}.jtn-f button,.jtn-more,.jtn-copy,.jtn-c button{font:inherit;font-size:13px;color:#cfe0ec;background:#121c27;border:1px solid #2a3b4d;border-radius:8px;padding:7px 11px;cursor:pointer}" +
      ".jtn-f select{font-size:13px;padding:7px 10px;max-width:100%}.jtn-f button[aria-pressed=true]{border-color:#F0B429;color:#F0B429}.jtn button:hover{border-color:#8fd0ff}.jtn button:focus-visible,.jtn a:focus-visible,.jtn input:focus-visible,.jtn select:focus-visible{outline:2px solid #8fd0ff;outline-offset:2px}" +
      ".jtn-k{margin:8px 0!important;color:#b6c8d6!important}.jtn ul{list-style:none;margin:0;padding:0}" +
      ".jtn-r{display:grid;grid-template-columns:minmax(150px,1.1fr) minmax(220px,2.4fr) minmax(150px,1.3fr) minmax(170px,auto);gap:4px 18px;padding:10px 0;border-top:1px solid #16202b;align-items:start}.jtn-r>div{min-width:0}" +
      ".jtn-t a{color:#8fd0ff;font-weight:700;font-size:13px;text-decoration:none;overflow-wrap:anywhere;display:block}.jtn-t a:hover,.jtn-l a:hover{text-decoration:underline}" +
      ".jtn-s{font-size:11px;display:inline-block;margin-top:3px}.jtn-on{color:#4cc38a}.jtn-off{color:#f0a060}" +
      ".jtn-n{font-size:14px;color:#e8f1f8;line-height:1.35;overflow-wrap:anywhere}.jtn-no{color:#f0a060}.jtn-g{font-size:12px;color:#9db4c6;margin-top:2px;overflow-wrap:anywhere}.jtn-w{font-size:12px;color:#b6c8d6;margin-top:2px;overflow-wrap:anywhere}" +
      ".jtn-c{display:flex;flex-wrap:wrap;gap:5px}.jtn-c button{font-size:11.5px;padding:3px 8px;text-align:left;overflow-wrap:anywhere;max-width:100%}.jtn-a{display:flex;flex-wrap:wrap;gap:6px 12px;align-items:center}.jtn-copy{padding:5px 10px}" +
      ".jtn-l{display:inline-flex;gap:10px}.jtn-l a{color:#9db4c6;font-size:12px;text-decoration:none}.jtn-more{display:block;margin:12px auto 0}" +
      "@media(max-width:820px){.jtn-r{grid-template-columns:1fr}.jtn-t{display:flex;justify-content:space-between;gap:10px;align-items:baseline}.jtn-s{flex:none}.jtn-c button{padding:7px 10px}.jtn-copy{padding:9px 14px}.jtn-l{gap:18px}.jtn-l a{padding:8px 0;font-size:13px}}";
    doc.head.appendChild(s);
  }
  function copy(text) {
    if (root.navigator && root.navigator.clipboard && root.navigator.clipboard.writeText) return root.navigator.clipboard.writeText(text).catch(function () { return old(text); });
    return old(text);
  }
  function old(text) {
    return new Promise(function (ok, no) {
      var a = doc.createElement("textarea"); a.value = text; a.style.cssText = "position:fixed;opacity:0"; doc.body.appendChild(a); a.select();
      var done = false; try { done = doc.execCommand("copy"); } catch (e) { /* told below */ }
      a.remove(); if (done) ok(); else no(new Error("no clipboard"));
    });
  }
  function draw(host, d) {
    var rows = open(d), none = d.n - d.named, show = "all", kind = "", shown = STEP;
    var kinds = d.kinds.filter(Boolean).slice().sort();
    host.innerHTML = '<div class="jtn"><h2>Your TradingView tickers by their real names: ' + fmt(d.n) + "</h2><p>Every ticker on your watchlists with its full name, so you can look it up anywhere. " + fmt(d.named) + " have a name, " + fmt(d.live) + " have live data. New tickers join the day after you add them.</p>" +
      '<input type="search" id="jtn-q" placeholder="Type a ticker or a name" aria-label="Find a ticker by its symbol or its name" autocomplete="off" spellcheck="false">' +
      '<div class="jtn-f" role="group" aria-label="Which tickers to show">' + [["all", "All"], ["live", "Live data"], ["blank", "No live data"], ["unnamed", "No name found"]].map(function (b) { return '<button type="button" data-show="' + b[0] + '" aria-pressed="' + (b[0] === "all") + '">' + b[1] + " " + fmt({ all: d.n, live: d.live, blank: d.n - d.live, unnamed: none }[b[0]]) + "</button>"; }).join("") +
      '<select id="jtn-kind" aria-label="Kind of ticker"><option value="">Every kind</option>' + kinds.map(function (k) { return "<option>" + esc(k) + "</option>"; }).join("") + '</select><button type="button" id="jtn-csv">Download this list</button></div>' +
      '<p class="jtn-k" id="jtn-k" aria-live="polite"></p><ul id="jtn-b" data-jh-chrome></ul><button type="button" class="jtn-more" id="jtn-more">Show more</button></div>';
    var box = doc.getElementById("jtn-q"), body = doc.getElementById("jtn-b"), count = doc.getElementById("jtn-k"), more = doc.getElementById("jtn-more"), hit = [];
    function paint(keep) {
      if (!keep) { shown = STEP; hit = find(rows, box.value, show, kind); }
      body.innerHTML = hit.slice(0, shown).map(row).join("");
      count.textContent = hit.length ? fmt(hit.length) + (hit.length === 1 ? " ticker" : " tickers") : "No ticker on your lists matches that.";
      more.hidden = hit.length <= shown; more.style.display = more.hidden ? "none" : "";
    }
    var wait;
    box.addEventListener("input", function () { clearTimeout(wait); wait = setTimeout(paint, 90); });
    doc.getElementById("jtn-kind").addEventListener("change", function (e) { kind = e.target.value; paint(); });
    more.addEventListener("click", function () { var at = shown; shown += STEP * 2; paint(true); var a = body.children[at] && body.children[at].querySelector("a"); if (a) a.focus({ preventScroll: true }); });
    host.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest("button"); if (!b) return;
      if (b.dataset.show) { show = b.dataset.show; host.querySelectorAll("[data-show]").forEach(function (x) { x.setAttribute("aria-pressed", String(x === b)); }); paint(); }
      else if (b.dataset.copy) { var was = b.textContent; copy(b.dataset.copy).then(function () { b.textContent = "Copied"; }, function () { b.textContent = "Could not copy"; }).then(function () { setTimeout(function () { b.textContent = was; }, 1200); }); }
      else if (b.id === "jtn-csv") {
        var u = root.URL.createObjectURL(new root.Blob([csv(hit)], { type: "text/csv;charset=utf-8" })), a = doc.createElement("a");
        a.href = u; a.download = "tradingview-tickers-by-name-" + d.day + ".csv"; doc.body.appendChild(a); a.click(); a.remove(); setTimeout(function () { root.URL.revokeObjectURL(u); }, 4000);
      }
    });
    var asked = new root.URLSearchParams(root.location.search).get("ticker");
    if (asked) box.value = asked;
    paint();
    host.setAttribute("data-jtn-ready", String(d.n));
  }
  function start() {
    var host = doc.getElementById("jh-ticker-names"), gone = false;
    if (!host) return;
    if (!root.JHTicker && !doc.querySelector("script[src*='jh-ticker-pop.js']")) { var tp = doc.createElement("script"); tp.src = "/jh-ticker-pop.js?v=20261226-1"; tp.defer = true; doc.head.appendChild(tp); }      // a click opens the chart in a window over the page
    css(); host.innerHTML = '<div class="jtn"><h2>Your TradingView tickers by their real names</h2><p>Reading the list.</p></div>';
    function load() {
      if (gone) return; gone = true;
      root.fetch("/data/watch-barometers/names.json").then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }).then(function (d) { draw(host, d); })
        .catch(function () { host.innerHTML = '<div class="jtn"><h2>Your TradingView tickers by their real names</h2><p>The list could not be read. Reload the page to try again.</p></div>'; });
    }
    if (root.IntersectionObserver && root.location.hash !== "#jh-ticker-names") { var o = new root.IntersectionObserver(function (e) { if (e.some(function (x) { return x.isIntersecting; })) { o.disconnect(); load(); } }, { rootMargin: "900px" }); o.observe(host); } else load();
  }
  var api = { open: open, find: find, row: row, csv: csv };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHTickerNames = api;
  if (!doc) return;
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", start); else start();
})(typeof window !== "undefined" ? window : globalThis);
