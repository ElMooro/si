/* jh-data-search — one search box over every series, symbol and dataset JustHodl holds (data.html).
 *
 * 2026-12-14 (Khalid: "see how you can improve it so that i can search every single data in my system and pull it in a
 * chart very easily ... If you have to create a library for all the data in my system ... add it to data.html").
 * The index is built once a day by justhodl-search-library from data/library (every provider) plus the well-known
 * market names, and read here through jh-search-lib.js: static files, no server lookups while typing.
 * Mounts into <section id="jh-data-search">. Rows open on the chart (/chart.html?s=<id>); datasets open their page in the
 * data library.
 */
(function (root) {
  "use strict";
  var doc = root.document;
  var CATS = [["", "All"], ["s", "Stocks"], ["f", "Funds"], ["u", "Futures"], ["x", "Forex"], ["c", "Crypto"], ["i", "Indices"], ["b", "Bonds"], ["e", "Economy"], ["o", "Options"], ["d", "Datasets"]];
  var TAG = { s: "stock", f: "fund", u: "futures", x: "forex", c: "crypto", i: "index", b: "bond", e: "economic", o: "options", d: "dataset" };
  var S = { q: "", cat: "", seq: 0, man: null };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function fmt(n) { return Number(n || 0).toLocaleString("en-US"); }
  function load() {
    if (root.JHSearchLib) return Promise.resolve(root.JHSearchLib);
    return new Promise(function (res, rej) {
      var s = doc.createElement("script"); s.src = "/jh-search-lib.js?v=20261214b";
      s.onload = function () { res(root.JHSearchLib); }; s.onerror = rej; doc.head.appendChild(s);
    });
  }
  function href(r) {
    if (r.cat === "d") {
      var id = String(r.id), p = id.indexOf(":") > 0 ? id.split(":")[0].toLowerCase() : "instrument";
      return "/library.html?p=" + encodeURIComponent(p) + "&ds=" + encodeURIComponent(id);
    }
    return "/chart.html?s=" + encodeURIComponent(r.id);
  }
  function mark(text, q) {
    var t = String(text || ""), words = String(q || "").toLowerCase().split(/[^a-z0-9]+/).filter(function (w) { return w.length > 0; });
    if (!words.length) return esc(t);
    var low = t.toLowerCase(), hit = [];
    words.forEach(function (w) { var i = low.indexOf(w); if (i >= 0) hit.push([i, i + w.length]); });
    if (!hit.length) return esc(t);
    hit.sort(function (a, b) { return a[0] - b[0]; });
    var out = "", at = 0;
    hit.forEach(function (h) { if (h[0] < at) return; out += esc(t.slice(at, h[0])) + "<b>" + esc(t.slice(h[0], h[1])) + "</b>"; at = h[1]; });
    return out + esc(t.slice(at));
  }
  function row(r) {
    var sym = r.sym || r.id, chart = r.cat !== "d";
    return "<a class='jds-row' href='" + esc(href(r)) + "'" + (chart ? "" : " target='_blank' rel='noopener'") + ">" +
      "<span class='jds-sym'>" + mark(sym, S.q) + "</span>" +
      "<span class='jds-nm'>" + mark(r.name, S.q) + (sym !== r.id ? "<i>" + esc(r.id) + "</i>" : "") + "</span>" +
      "<span class='jds-tag'>" + esc(TAG[r.cat] || "") + "</span>" +
      "<span class='jds-src'>" + esc(r.src || "") + (r.info ? "<i>" + esc(r.info) + "</i>" : "") + "</span>" +
      "<span class='jds-go'>" + (chart ? "Chart" : "Open") + "</span></a>";
  }
  function catCount(id) {
    var c = (S.man && S.man.categories) || [];
    for (var i = 0; i < c.length; i++) if (c[i].id === id) return c[i].n;
    return null;
  }
  function chips(counts) {
    return CATS.map(function (k) {
      var n = S.q ? (counts && k[0] ? counts[k[0]] || 0 : null) : (k[0] ? catCount(k[0]) : S.man && S.man.docs);
      return "<button type='button' class='jds-chip" + (S.cat === k[0] ? " on" : "") + "' data-cat='" + k[0] + "'>" + esc(k[1]) +
        (n != null ? " <span>" + fmt(n) + "</span>" : "") + "</button>";
    }).join("");
  }
  function paint(rows, total, counts, note) {
    var host = doc.getElementById("jds-out"), ch = doc.getElementById("jds-chips");
    if (ch) ch.innerHTML = chips(counts);
    if (!host) return;
    host.innerHTML = (note ? "<div class='jds-note'>" + note + "</div>" : "") + (rows.length ? rows.map(row).join("") : (S.q ? "<div class='jds-note'>Nothing matches “" + esc(S.q) + "”. Try fewer words, or another category.</div>" : ""));
  }
  function run() {
    var seq = ++S.seq, q = S.q.trim();
    load().then(function (L) {
      if (!q) return L.popular(S.cat, 30).then(function (rows) { if (seq === S.seq) paint(rows || [], 0, null, S.cat ? "Most used in this category" : "Well-known names first. Type any name, symbol or code: 10y, unemployment, gold, eur usd, btc, cpi."); });
      return L.search(q, { cat: S.cat, limit: 60 }).then(function (res) {
        if (seq !== S.seq) return;
        paint(res.rows || [], res.total, res.counts, fmt(res.total) + (res.capped ? "+" : "") + " matches" + (res.total > 60 ? " · showing the best 60" : ""));
      });
    }).catch(function () { if (seq === S.seq) paint([], 0, null, "The search library is not available right now."); });
  }
  function cover(man) {
    var el = doc.getElementById("jds-cover"), when = String(man.generated_at || "").slice(0, 16).replace("T", " ");
    if (!el) return;
    el.innerHTML = fmt(man.docs) + " series, symbols and datasets from " + fmt(man.providers) + " sources · rebuilt daily" + (when ? " · last " + esc(when) + " UTC" : "");
  }
  function mount() {
    var host = doc.getElementById("jh-data-search");
    if (!host || host.getAttribute("data-on")) return;
    host.setAttribute("data-on", "1");
    var st = doc.createElement("style");
    st.textContent = "#jh-data-search{margin:0 0 18px;padding:14px;background:#0d141c;border:1px solid #1c2733;border-radius:10px}" +
      "#jh-data-search h2{margin:0 0 4px;font-size:13px;letter-spacing:2px;color:#8fd0ff}" +
      "#jds-cover{font-size:10px;color:#5d7285;margin-bottom:10px}" +
      "#jds-q{width:100%;box-sizing:border-box;padding:11px 14px;font:15px 'SF Mono',Consolas,monospace;background:#070b10;color:#e8f1f8;border:1px solid #2f4a6a;border-radius:8px;outline:none}" +
      "#jds-q:focus{border-color:#4a8fd0}" +
      "#jds-chips{display:flex;flex-wrap:wrap;gap:6px;margin:10px 0}" +
      ".jds-chip{background:#101a24;color:#9db4c6;border:1px solid #1c2733;border-radius:14px;padding:4px 11px;font:11px 'SF Mono',Consolas,monospace;cursor:pointer}" +
      ".jds-chip span{color:#5d7285}.jds-chip.on{background:#18324a;color:#e8f1f8;border-color:#2f4a6a}" +
      ".jds-note{font-size:10px;color:#5d7285;padding:4px 2px 6px}" +
      "#jds-out{max-height:520px;overflow:auto}" +
      "a.jds-row{display:grid;grid-template-columns:150px 1fr 70px 190px 48px;gap:10px;align-items:baseline;padding:7px 6px;border-top:1px solid #131c26;text-decoration:none;color:inherit;font-size:12px}" +
      "a.jds-row:hover{background:#101a24}.jds-sym{color:#e8f1f8;font-weight:700;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}" +
      ".jds-nm{color:#cfe3f5;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.jds-nm i,.jds-src i{display:block;font-style:normal;font-size:10px;color:#4f6a7d;overflow:hidden;text-overflow:ellipsis}" +
      ".jds-row b{color:#F0B429;font-weight:700}.jds-tag{font-size:10px;color:#69808f}.jds-src{font-size:11px;color:#9db4c6;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}" +
      ".jds-go{font-size:10px;color:#F0B429;text-align:right}" +
      "@media(max-width:760px){a.jds-row{grid-template-columns:100px 1fr 48px}.jds-tag,.jds-src{display:none}}";
    doc.head.appendChild(st);
    host.innerHTML = "<h2>SEARCH EVERY SERIES</h2><div id='jds-cover'>Loading the search library…</div>" +
      "<input id='jds-q' type='search' autocomplete='off' spellcheck='false' placeholder='Symbol, name or code: US10Y, unemployment rate, gold, EUR USD, BTC, CPI…' aria-label='Search every series'>" +
      "<div id='jds-chips'></div><div id='jds-out'></div>";
    var inp = doc.getElementById("jds-q"), t = 0;
    inp.addEventListener("input", function () { S.q = inp.value; clearTimeout(t); t = setTimeout(run, 120); });
    inp.addEventListener("keydown", function (e) { if (e.key === "Enter") { var a = doc.querySelector("#jds-out a.jds-row"); if (a) root.location.href = a.getAttribute("href"); } });
    doc.getElementById("jds-chips").addEventListener("click", function (e) {
      var b = e.target.closest ? e.target.closest(".jds-chip") : null; if (!b) return;
      S.cat = b.getAttribute("data-cat") || ""; run();
    });
    load().then(function (L) { return L.manifest(); }).then(function (m) { S.man = m; cover(m); run(); })
      .catch(function () { var el = doc.getElementById("jds-cover"); if (el) el.textContent = "The search library is not available right now."; });
  }
  root.JHDataSearch = { mount: mount, href: href };
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", mount); else mount();
})(window);
