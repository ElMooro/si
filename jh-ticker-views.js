/* jh-ticker-views.js 1.2.1 - "What every JustHodl engine says" on the symbol page's "Every engine" and "Peers" tabs (symbol.html?tab=views / peers) and, on Start of day (#s-book-views), for each holding of
   the saved book (localStorage jh-portfolio-mix), on the same page (#s-book-views). Reads /data/ticker-views/index.json and
   /data/ticker-views/<letter>.json from justhodl-ticker-views. Each engine's reading sits beside that engine's own test record.
   2027-01-01. jh-reskin-skip */
(function (root) {
  "use strict";
  var STORE = "jh-portfolio-mix";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function shard(t) { var c = String(t || "").charAt(0).toUpperCase(); return c >= "A" && c <= "Z" ? c : "_"; }
  var VLAB = { edge: ["Proven", "#2fbf71"], risk: ["Cuts risk", "#4da3ff"], weak: ["Weak edge", "#f0b429"], none: ["No edge", "#8a93a6"], untested: ["Untested", "#8a93a6"] };
  function badge(v) { var x = VLAB[v]; if (!x) return "<span style='color:#8a93a6;font-size:11px'>not graded</span>"; return "<span style='font-size:11px;padding:1px 6px;border-radius:6px;border:1px solid " + x[1] + ";color:" + x[1] + "'>" + x[0] + "</span>"; }
  function lean(l) { return l == null ? "" : l > 0 ? "<b style='color:#2fbf71'>▲ leans up</b>" : l < 0 ? "<b style='color:#ff5c6c'>▼ leans down</b>" : "<span style='color:#8a93a6'>neutral</span>"; }
  function f(v, d, s) { return v == null || !isFinite(v) ? "–" : (+v).toFixed(d) + (s || ""); }

  function line(k, x) {
    switch (k) {
      case "pick": return "Ranked " + x.rank + " of " + x.of + " S&P 500 members" + (x.traps && x.traps.length ? "; warnings: " + esc(x.traps.join(", ")) : "");
      case "score": return "Score " + f(x.score, 0) + " of 100" + (x.read ? ", reads <b>" + esc(x.read) + "</b>" : "");
      case "drift": return "Last earnings surprise " + f(x.sue, 1) + " standard units" + (x.date ? " on " + esc(x.date) : "");
      case "sell": return (x.v ? "<b>" + esc(x.v) + "</b>" : "–") + (x.fire && x.fire.length ? "; rules that fired: " + esc(x.fire.join(", ")) : "; no rule fired");
      case "boom": return "Its industry, " + esc(x.industry) + ", ranks " + x.place + " of " + x.of;
      case "best": return "On today's list";
      case "rb": return "On the regime board's picks";
      case "finder": return "A current setup" + (x.p_target != null ? ", chance of reaching its target " + f(100 * x.p_target, 0, "%") : "");
      case "ideas": return "Among the asset picker's ideas";
      case "explosive": return "Explosiveness " + f(x.score, 0) + " of 100" + (x.now ? "; now " + esc(x.now) : "");
      case "hide": return "Crisis score " + f(x.score, 0) + " (100 = fell like the S&P 500; lower fell less)";
      case "style": return (x.mix ? "Behaves like " + esc(x.mix) + ". " : "") + "Beta " + f(x.beta, 2) + ", caught " + f(x.up, 0, "%") + " of up months and " + f(x.down, 0, "%") + " of down months; deepest fall " + f(x.maxdd, 0, "%");
      case "rr": return "Chance of a rise in 3 months " + f(100 * x.p_up3, 0, "%") + ", gains to losses " + f(x.omega3, 2) + " to 1" + (x.from && x.from.length ? " (from " + esc(x.from.join(", ")) + ")" : "");
      case "etf": return f(x.pct, 1, "%") + " of its shares held by " + (x.n_funds || "–") + " ETFs";
    }
    return "";
  }

  function viewsHtml(idx, t, v) {
    if (!v) return "<p style='color:#8a93a6'>No JustHodl engine reads " + esc(t) + " today (it may be too small, too new or not listed in the US).</p>";
    var s = v._sum || {};
    var head = "<p style='font-size:14px;margin:0 0 8px'><b>" + esc(t) + "</b>: " + s.views + " engines read it today; of the " + (s.leaning || 0) + " that lean one way, <b style='color:#2fbf71'>" + (s.up_all || 0) + " lean up</b> and <b style='color:#ff5c6c'>" + (s.down_all || 0) + " lean down</b>. " +
      (s.proven ? "Only " + s.proven + " of those passed their own test or cut risk (" + s.up + " up, " + s.down + " down)." : "None of those has a proven record, so read them as views, not forecasts.") + "</p>";
    var order = (idx.order || []).slice().sort(function (a, b) {
      var ra = v[a] ? 0 : 1, rb = v[b] ? 0 : 1; if (ra !== rb) return ra - rb;
      var g = { edge: 0, risk: 1, weak: 2, none: 3, untested: 4 }, va = ((idx.tools[a] || {}).verdict in g) ? g[idx.tools[a].verdict] : 5, vb = ((idx.tools[b] || {}).verdict in g) ? g[idx.tools[b].verdict] : 5;
      return va - vb;
    });
    var h = "<div style='overflow-x:auto'><table data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1' style='width:100%;border-collapse:collapse;font-size:13px'><thead><tr>" +
      ["Engine", "Its reading today", "Lean", "Its own test"].map(function (x, i) { return "<th style='text-align:left;padding:5px 8px;border-bottom:1px solid #2a2f3a;color:#8a93a6;white-space:nowrap'>" + x + "</th>"; }).join("") + "</tr></thead><tbody>";
    order.forEach(function (k) {
      var x = v[k], tl = idx.tools[k] || {};
      if (!x || k === "comps") return;
      h += "<tr data-tv-k='" + k + "'><td style='padding:5px 8px;border-bottom:1px solid #1f232c;white-space:nowrap'><a href='" + esc(tl.href || "#") + "' style='color:#46c8ff'>" + esc(tl.title || k) + "</a></td><td style='padding:5px 8px;border-bottom:1px solid #1f232c'>" + line(k, x) +
        "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c;white-space:nowrap'>" + lean(x.lean) + "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c' title='" + esc(tl.text || "") + "'>" + badge(tl.verdict) + "</td></tr>";
    });
    return head + h + "</tbody></table></div>";
  }

  function compsHtml(t, c) {
    if (!c || !c.m || !c.m.length) return "<p style='color:#8a93a6'>No peer table for " + esc(t) + ": the SEC ratios bank or the industry list doesn't cover it.</p>";
    var th = function (x, l) { return "<th style='text-align:" + (l ? "left" : "right") + ";padding:5px 8px;border-bottom:1px solid #2a2f3a;color:#8a93a6;white-space:nowrap'>" + x + "</th>"; };
    var td = function (x, l) { return "<td style='text-align:" + (l ? "left" : "right") + ";padding:5px 8px;border-bottom:1px solid #1f232c;white-space:nowrap'>" + x + "</td>"; };
    var h = "<p style='font-size:13px;margin:0 0 6px'>" + esc(t) + " ($" + f(c.cap_b, 1) + " billion) against the " + (c.n - 1) + " other companies in <b>" + esc(c.industry) + "</b> that file with the SEC. Rank 0 is the lowest of the group, 100 the highest.</p>";
    h += "<div style='overflow-x:auto'><table data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1' data-tv-comps='" + esc(t) + "' style='width:100%;border-collapse:collapse;font-size:13px'><thead><tr>" + th("Measure", 1) + th(esc(t)) + th("Peer middle") + th("Rank among peers") + "</tr></thead><tbody>";
    c.m.forEach(function (m) { h += "<tr data-tv-m='" + esc(m[0]) + "'>" + td(esc(m[0]), 1) + td(f(m[1], 1)) + td(f(m[2], 1)) + td(m[3] == null ? "–" : m[3] + " of 100") + "</tr>"; });
    h += "</tbody></table></div>";
    if (c.peers && c.peers.length) {
      h += "<p style='font-size:13px;margin:12px 0 6px'>Closest in size, largest first:</p><div style='overflow-x:auto'><table data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1' style='width:100%;border-collapse:collapse;font-size:13px'><thead><tr>" + th("Company", 1) + th("Value, $ billion") + th("P/E") + th("EV/EBITDA") + th("ROE %") + "</tr></thead><tbody>";
      c.peers.forEach(function (p) { h += "<tr class='pick' data-tv-peer='" + esc(p[0]) + "' style='cursor:pointer'>" + td("<span style='color:#46c8ff'>" + esc(p[0]) + "</span>", 1) + td(f(p[1], 1)) + td(f(p[2], 1)) + td(f(p[3], 1)) + td(f(p[4], 1)) + "</tr>"; });
      h += "</tbody></table></div>";
    }
    return h + "<p style='font-size:11px;color:#8a93a6;margin-top:6px'>Twelve months to the latest filing, from the companies' own SEC filings; negative earnings are left out of P/E and the multiples.</p>";
  }

  function bookOf(raw) {
    var o = null; try { o = JSON.parse(raw || "null"); } catch (e) { o = null; }
    if (!o || !o.books) return null;
    var name = o.name && o.books[o.name] ? o.name : Object.keys(o.books)[0];
    var rows = (o.books[name] || []).filter(function (x) { return x && x[0]; }).map(function (x) { return [String(x[0]).toUpperCase(), +x[1] || 0]; });
    rows.sort(function (a, b) { return b[1] - a[1]; });
    return { name: name, rows: rows };
  }

  function bookHtml(idx, book, got) {
    if (!book || !book.rows.length) return "<p style='color:#8a93a6'>No saved portfolio on this computer yet. Save one on the Portfolio page and each holding shows here.</p>";
    var h = "<div style='overflow-x:auto'><table data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1' style='width:100%;border-collapse:collapse;font-size:13px'><thead><tr>" +
      ["Holding", "Weight", "Sell rules", "Proven engines leaning up", "leaning down", "Crisis score"].map(function (x) { return "<th style='text-align:left;padding:5px 8px;border-bottom:1px solid #2a2f3a;color:#8a93a6;white-space:nowrap'>" + x + "</th>"; }).join("") + "</tr></thead><tbody>";
    book.rows.forEach(function (r) {
      var v = got[r[0]], s = (v && v._sum) || {}, sell = v && v.sell;
      var sc = sell && sell.v === "Sell" ? "#ff5c6c" : sell && sell.v === "Watch" ? "#f0b429" : "inherit";
      h += "<tr class='pick' data-tv-b='" + esc(r[0]) + "' style='cursor:pointer'><td style='padding:5px 8px;border-bottom:1px solid #1f232c;color:#46c8ff'>" + esc(r[0]) + "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c'>" + f(r[1], 0, "%") +
        "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c;color:" + sc + "'>" + (sell ? esc(sell.v || "–") : "–") + "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c'>" + (v ? s.up : "–") + "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c'>" + (v ? s.down : "–") +
        "</td><td style='padding:5px 8px;border-bottom:1px solid #1f232c'>" + (v && v.hide ? f(v.hide.score, 0) : "–") + "</td></tr>";
    });
    return "<p style='font-size:13px;margin:0 0 6px'>Book: <b>" + esc(book.name) + "</b>, largest first. Press a holding to see every engine's reading on it.</p>" + h + "</tbody></table></div>";
  }

  function mount(win) {
    var d = win.document, host = d.getElementById("tv-host"), bhost = d.getElementById("tv-book");
    if (!host && !bhost) return;
    var idx = null, cache = {};
    function load(letter) {
      if (cache[letter]) return cache[letter];
      cache[letter] = win.fetch("/data/ticker-views/" + letter + ".json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("views " + r.status); return r.json(); }).then(function (j) { return j.t || {}; });
      return cache[letter];
    }
    function show(t) {
      t = String(t || "").trim().toUpperCase();
      if (!t || !idx || !host) return;
      load(shard(t)).then(function (m) { host.innerHTML = viewsHtml(idx, t, m[t]); var ch = d.getElementById("tv-comps"); if (ch) ch.innerHTML = compsHtml(t, m[t] && m[t].comps); d.body.setAttribute("data-tv-ticker", t); }).catch(function (e) { host.innerHTML = "<p>Could not read the views (" + esc(e.message) + ").</p>"; });
    }
    root.JHTickerViews.show = show;
    win.fetch("/data/ticker-views/index.json", { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error("index " + r.status); return r.json(); }).then(function (j) {
      idx = j;
      var tk = d.getElementById("tk"), q = (win.location.search.match(/[?&](?:t|symbol)=([^&]+)/) || [])[1];
      if (q && tk) tk.value = decodeURIComponent(q).toUpperCase();
      if (host) show(tk ? tk.value : q || "SPY");
      if (typeof win.show === "function" && !win.show.__tv) { var old = win.show; win.show = function () { var r = old.apply(this, arguments); show(tk ? tk.value : ""); return r; }; win.show.__tv = true; }
      if (tk) tk.addEventListener("keydown", function (e) { if (e.key === "Enter") setTimeout(function () { show(tk.value); }, 0); });
      var ch0 = d.getElementById("tv-comps");
      if (ch0) ch0.addEventListener("click", function (e) { var tr = e.target.closest && e.target.closest("tr[data-tv-peer]"); if (!tr) return; var t = tr.getAttribute("data-tv-peer"); if (tk) tk.value = t; if (typeof win.show === "function") win.show(); else show(t); });
      if (bhost) {
        var raw = null, later = false; try { raw = win.localStorage.getItem(STORE); } catch (e) { raw = null; }
        var book = bookOf(raw);
        if (!book || !book.rows.length) { bhost.innerHTML = bookHtml(j, book, {}); }
        else {
          var letters = {}; book.rows.forEach(function (r) { letters[shard(r[0])] = 1; });
          Promise.all(Object.keys(letters).map(function (L) { return load(L).catch(function () { return {}; }); })).then(function (ms) {
            var got = {}; ms.forEach(function (m) { Object.keys(m).forEach(function (k) { got[k] = m[k]; }); });
            bhost.innerHTML = bookHtml(j, book, got);
            d.body.setAttribute("data-tv-ready", "1");
          });
          later = true;
        }
        bhost.addEventListener("click", function (e) { var tr = e.target.closest && e.target.closest("tr[data-tv-b]"); if (!tr) return; var t = tr.getAttribute("data-tv-b"); if (!host) { win.location.href = "/symbol.html?s=" + encodeURIComponent(t) + "&tab=views"; return; } if (tk) tk.value = t; if (typeof win.show === "function") win.show(); else show(t); var sec = d.getElementById("s-views"); if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth" }); });
      }
      if (!(bhost && later)) d.body.setAttribute("data-tv-ready", "1");
    }).catch(function (e) { (host || bhost).innerHTML = "<p>Could not read the ticker views (" + esc(e && e.message || e) + ").</p>"; d.body.setAttribute("data-tv-ready", "error"); });
  }

  // one ticker's view into any element (the symbol page's "Every engine" and "Peers" tabs); kind "views" or "comps"
  var idxP = null, shardP = {};
  function into(el, t, kind) {
    var win = root, d = win.document;
    t = String(t || "").trim().toUpperCase();
    var get = function (u) { return win.fetch(u, { credentials: "same-origin" }).then(function (r) { if (!r.ok) throw new Error(u.split("/").pop() + " " + r.status); return r.json(); }); };
    idxP = idxP || get("/data/ticker-views/index.json");
    var L = shard(t);
    shardP[L] = shardP[L] || get("/data/ticker-views/" + L + ".json").then(function (j) { return j.t || {}; });
    return Promise.all([idxP, shardP[L]]).then(function (a) {
      var v = a[1][t];
      if (kind === "comps") el.innerHTML = "<h2>Compared with its peers <span>valuation, margins and returns against the other companies in its industry</span></h2>" + compsHtml(t, v && v.comps);
      else el.innerHTML = "<h2>Every engine <span>what each JustHodl engine says about " + esc(t) + ", tested engines first</span></h2>" + viewsHtml(a[0], t, v);
      el.addEventListener("click", function (e) { var tr = e.target.closest && e.target.closest("tr[data-tv-peer]"); if (tr) win.location.href = "?s=" + encodeURIComponent(tr.getAttribute("data-tv-peer")) + "&tab=peers"; });
      d.body.setAttribute("data-tv-ticker", t);
      d.body.setAttribute("data-tv-ready", "1");
    }).catch(function (e) { idxP = null; shardP[L] = null; el.innerHTML = "<p>Could not read the engines' views (" + esc(e && e.message || e) + ").</p>"; d.body.setAttribute("data-tv-ready", "error"); });
  }

  var api = { mount: mount, into: into, viewsHtml: viewsHtml, compsHtml: compsHtml, bookHtml: bookHtml, bookOf: bookOf, shard: shard, line: line };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHTickerViews = api;
  if (typeof window !== "undefined" && window.document) {
    if (window.document.readyState === "loading") window.document.addEventListener("DOMContentLoaded", function () { mount(window); }); else mount(window);
  }
})(typeof window !== "undefined" ? window : globalThis);
