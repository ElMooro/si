/* jh-reskin-skip */
/* jh-x-desk.js 2.0.0 - X inside JustHodl: charts to post, his posts and their replies, and who he follows (x-desk.html).
 *
 * Khalid, 2026-12-24 21:49 UTC: "Im thinking a feature of you can view and post charts on x".
 *
 * 2026-12-31 (2.0.0), Khalid: "I should have the option to post charts directly on x and chat about them". Posts he sends with
 * jh-post-x.js are listed here (localStorage "jh_xposts", to his account as SYNC_EXTRA.xposts). "Open it and reply" goes to the post
 * when he gave its link, else to X's own search for his words under his name; "Replies to you" is X's mentions tab.
 *
 * Every button opens X itself: a tab of the Windows app (its own X tab, signed in once), the X app on a phone, a browser tab elsewhere.
 * Nothing of X is loaded into this page: X's embedded timelines come with its developer terms, which are his to accept, and they have
 * no search and no ticker view. X's own pages have both, free, once he is signed in there.
 * His list is one record {v, ts, items:[{k:"a"|"l"|"s", v, n}]} in localStorage "jh_xdesk", copied to his account by jh-nav-drawer.js
 * (SYNC_EXTRA.xdesk) when he is signed in. The repository and the public bucket never hold it.
 */
(function (w) {
  "use strict";
  var d = w.document, KEY = "jh_xdesk", X = "https://x.com/";
  var OFFICIAL = [["federalreserve", "Federal Reserve"], ["NewYorkFed", "New York Fed"], ["USTreasury", "US Treasury"], ["BLS_gov", "Labor Statistics"], ["SECGov", "SEC"], ["ecb", "European Central Bank"], ["EIAgov", "Energy data (EIA)"], ["CFTC", "CFTC"]];
  // quick subjects, S&P 500 first
  var SUBJECTS = [["S&P 500", "$SPY OR $SPX"], ["Nasdaq", "$QQQ OR $NDX"], ["Treasuries", "$TLT OR \"10-year yield\""], ["Gold", "$GLD OR $GC_F"], ["Oil", "$USO OR $CL_F"], ["Dollar", "$DXY"], ["Bitcoin", "$BTC"], ["Repo & liquidity", "\"repo market\" OR SOFR OR \"net liquidity\""]];

  // charts whose data everyone may see (jh-post-x-rules.js says so again when one is opened)
  var C = function (id) { return "/chart.html?post=1#s=" + id; };
  var READY = [["US unemployment", C("fred:UNRATE")], ["US consumer prices", C("fred:CPIAUCSL")], ["US 10-year yield", C("fred:DGS10")], ["Yield curve, 10-year minus 3-month", C("fred:T10Y3M")], ["Fed balance sheet", C("fred:WALCL")], ["Money supply M2", C("fred:WM2NS")], ["Overnight repo rate", C("fred:SOFR")], ["Jobless claims", C("fred:ICSA")], ["Oil price", C("fred:DCOILWTICO")], ["Bitcoin price", C("lib:coinmetrics/btc.PriceUSD")], ["Ether price", C("lib:coinmetrics/eth.PriceUSD")], ["Treasury auctions", "/auctions.html?post=1"], ["Fed Treasury buying", "/fed-buying.html?post=1"], ["Repo market", "/repo.html?post=1"], ["Term premium", "/term-premium.html?post=1"], ["Systemic stress in Europe", "/systemic-stress.html?post=1"], ["Central banks", "/central-banks.html?post=1"]];

  /* ---------- pure parts (tests/x-desk-page.test.js) ---------- */
  // what X's search is asked to find one of his posts: his first words, as he wrote them
  function firstWords(t) {
    var l = String(t || "").split("\n").map(function (x) { return x.trim(); }).filter(Boolean)[0] || "", ws = l.replace(/["\u201c\u201d]/g, " ").split(/\s+/).filter(function (x) { return x && !/^https?:/.test(x); }), out = "";
    for (var i = 0; i < ws.length && (out + " " + ws[i]).length <= 60; i++) out += (out ? " " : "") + ws[i];
    return out;
  }
  function postUrl(q, me) { if (q.u) return q.u; var f = firstWords(q.x); return searchUrl((me ? "from:" + me + " " : "") + (f ? '"' + f + '"' : "")); }
  function nameOf(s) { var x = parse(/^@|\.com\//.test(String(s || "").trim()) ? s : "@" + String(s || "").trim()); return x && x.k === "a" ? x.v : ""; }
  function statusOf(s) { var m = /^(?:https?:\/\/)?(?:www\.|mobile\.)?(?:x|twitter)\.com\/([A-Za-z0-9_]{1,15})\/status\/(\d{5,25})/i.exec(String(s || "").trim()); return m ? { me: m[1], u: X + m[1] + "/status/" + m[2] } : null; }
  // what he typed or pasted -> {k, v} or null: @name, x.com/name, x.com/i/lists/123, a search
  function parse(s) {
    s = String(s || "").trim(); if (!s || s.length > 300) return null;
    var m = /^(?:https?:\/\/)?(?:www\.|mobile\.)?(?:x|twitter)\.com\/(.*)$/i.exec(s);
    if (m) {
      var p = m[1].split(/[?#]/)[0], l = /^i\/lists\/(\d{3,25})\/?$/.exec(p), a = /^@?([A-Za-z0-9_]{1,15})(?:\/|$)/.exec(p);
      if (l) return { k: "l", v: l[1] };
      if (/^search/.test(p)) { var q = /[?&]q=([^&#]+)/.exec(s); if (!q) return null; try { return { k: "s", v: decodeURIComponent(q[1].replace(/\+/g, " ")).slice(0, 200) }; } catch (e) { return null; } }
      return a && !/^(i|home|explore|search|settings|messages|notifications|intent|compose|hashtag|login|share)$/i.test(a[1]) ? { k: "a", v: a[1] } : null;
    }
    if (/^https?:\/\//i.test(s)) return null;
    if (/^@[A-Za-z0-9_]{1,15}$/.test(s)) return { k: "a", v: s.slice(1) };
    return { k: "s", v: s.slice(0, 200) };
  }
  function cleanRec(r) {
    var out = { v: 1, ts: r && +r.ts || 0, items: [] }, seen = {};
    (r && Array.isArray(r.items) ? r.items : []).forEach(function (x) {
      if (!x || out.items.length >= 200) return; var v = String(x.v || "");
      var good = x.k === "a" ? /^[A-Za-z0-9_]{1,15}$/.test(v) : x.k === "l" ? /^\d{3,25}$/.test(v) : x.k === "s" ? v.length > 0 && v.length <= 200 : false;
      var id = x.k + ":" + v.toLowerCase(); if (!good || seen[id]) return; seen[id] = 1;
      out.items.push({ k: x.k, v: v, n: String(x.n || "").slice(0, 60) });
    });
    return out;
  }
  // NVDA -> $NVDA; words stay words
  function subject(t) { t = String(t || "").trim(); return /^\$?[A-Za-z]{1,5}(?:[._][A-Za-z]{1,2})?$/.test(t) && (t.charAt(0) === "$" || t === t.toUpperCase()) ? "$" + t.replace(/^\$/, "").toUpperCase() : t; }
  function searchUrl(q, latest) { return X + "search?q=" + encodeURIComponent(q) + "&src=typed_query" + (latest === false ? "" : "&f=live"); }
  // X cuts very long searches: a long list of accounts becomes several, 18 names each
  function fromMine(names, what) {
    var out = [], i; for (i = 0; i < names.length; i += 18) out.push("(" + names.slice(i, i + 18).map(function (n) { return "from:" + n; }).join(" OR ") + ")" + (what ? " (" + what + ")" : "") + " -filter:replies");
    return out;
  }
  function urlOf(x) { return x.k === "a" ? X + x.v : x.k === "l" ? X + "i/lists/" + x.v : searchUrl(subject(x.v)); }
  var pure = { parse: parse, cleanRec: cleanRec, subject: subject, searchUrl: searchUrl, fromMine: fromMine, urlOf: urlOf, firstWords: firstWords, postUrl: postUrl, nameOf: nameOf, statusOf: statusOf, READY: READY, OFFICIAL: OFFICIAL, SUBJECTS: SUBJECTS };
  w.JHXDesk = { version: "2.0.0", pure: pure };
  if (!d || !d.getElementById("xd-list")) return;

  /* ---------- the page ---------- */
  var $ = function (i) { return d.getElementById(i); }, app = !!(w.jhDesktop && w.jhDesktop.isDesktop), say = function (t) { $("xd-say").textContent = t || ""; };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function load() { try { return cleanRec(JSON.parse(w.localStorage.getItem(KEY) || "null")); } catch (e) { return cleanRec(null); } }
  var R = load();
  function save() { R.ts = Date.now(); try { w.localStorage.setItem(KEY, JSON.stringify(R)); } catch (e) { say("This browser is not keeping the list (its storage is full or closed)."); } try { if (w.__jhUserSync) w.__jhUserSync.push(); } catch (e) {} draw(); }
  function names() { return R.items.filter(function (x) { return x.k === "a"; }).map(function (x) { return x.v; }); }
  /* ---------- his posts ---------- */
  var PKEY = "jh_xposts";
  function loadP() { var r = null; try { r = JSON.parse(w.localStorage.getItem(PKEY) || "null"); } catch (e) {} r = r && typeof r === "object" ? r : {}; return { v: 1, ts: +r.ts || 0, me: nameOf(r.me || ""), items: (Array.isArray(r.items) ? r.items : []).filter(function (q) { return q && q.at && typeof q.x === "string"; }).slice(0, 60) }; }
  var Q = loadP(), linkFor = "", nameOpen = false;
  function saveP() { Q.ts = Date.now(); try { w.localStorage.setItem(PKEY, JSON.stringify(Q)); } catch (e) {} try { if (w.__jhUserSync) w.__jhUserSync.push(); } catch (e) {} drawP(); }
  function when(t) { return new Date(t).toLocaleString("en-US", { month: "short", day: "numeric", year: "numeric", hour: "numeric", minute: "2-digit" }); }
  function drawP() {
    $("xd-me").style.display = Q.me && !nameOpen ? "none" : ""; if (Q.me && !nameOpen) $("xd-name").value = "@" + Q.me;
    $("xd-chat").innerHTML = '<button type="button" class="p" data-u="' + X + 'notifications/mentions">Replies to you</button>' + (Q.me ? '<button type="button" data-u="' + X + esc(Q.me) + '">All my posts on X</button><button type="button" data-rename>@' + esc(Q.me) + ", change</button>" : "");
    $("xd-posts").innerHTML = Q.items.length ? Q.items.map(function (q, i) {
      var back = /^\/[^\/\\]/.test(q.p || "") ? q.p : "";
      return '<div class="xd-p"><div class="h"><b>' + esc(q.t || q.s || "Post") + "</b><span>" + esc(when(q.at)) + "</span></div><p>" + esc(q.x) + '</p><div class="b"><button type="button" class="p" data-u="' + esc(postUrl(q, Q.me)) + '">Open it and reply</button>'
        + (q.u ? "" : '<button type="button" data-link="' + i + '">Add its link</button>') + (back ? '<button type="button" data-chart="' + esc(back) + '">Open the chart</button>' : "") + '<button type="button" class="x" data-pdel="' + i + '" aria-label="Remove this post from the list">Remove</button></div>'
        + (linkFor === String(q.id) ? '<form data-lform="' + i + '"><input type="text" placeholder="Paste the post\'s link from X" aria-label="The post\'s link" autocomplete="off"><button type="submit">Save</button></form>' : "") + "</div>";
    }).join("") : '<p class="xd-none">Nothing yet. What you send with Post to X is listed here, so you can come back to its replies.</p>';
  }
  function go(u) { w.open(u, "_blank", "noopener"); }
  function what() { return subject($("xd-q").value); }
  function add(x, n) {
    if (!x) { say("I can't read that. Try @name, a link to an X list, or words to search for."); return false; }
    var id = (x.k + ":" + x.v).toLowerCase();
    if (R.items.some(function (y) { return (y.k + ":" + y.v).toLowerCase() === id; })) { say("That one is already in your list."); return false; }
    R.items.push({ k: x.k, v: x.v, n: n || "" }); say(""); save(); return true;
  }
  function card(x, i) {
    var a = x.k === "a", l = x.k === "l", t = a ? (x.n || "@" + x.v) : l ? (x.n || "List " + x.v) : (x.n || x.v), s = a ? (x.n ? "@" + x.v : "") : l ? "X list" : "Search";
    var q = what();
    return '<div class="xd-c"><div class="t"><b>' + esc(t) + "</b><span>" + esc(s) + '</span></div><div class="b"><button type="button" data-u="' + esc(urlOf(x)) + '">' + (a ? "Latest posts" : l ? "Open the list" : "See posts") + "</button>"
      + (a && q ? '<button type="button" data-u="' + esc(searchUrl("from:" + x.v + " (" + q + ")")) + '">On ' + esc(q) + "</button>" : "")
      + (l ? '<button type="button" data-name="' + i + '">Name it</button>' : "") + '<button type="button" class="x" data-del="' + i + '" aria-label="Remove ' + esc(t) + '">Remove</button></div></div>';
  }
  function draw() {
    var N = names(), q = what();
    $("xd-list").innerHTML = R.items.length ? R.items.map(card).join("") : '<p class="xd-none">Your list is empty. Add an account, a list or a search above, or start with one of the official ones below.</p>';
    $("xd-mine").innerHTML = N.length ? fromMine(N, "").map(function (s, i, all) { return '<button type="button" class="p" data-u="' + esc(searchUrl(s)) + '">Latest from all my accounts' + (all.length > 1 ? " (" + (i + 1) + " of " + all.length + ")" : "") + "</button>"; }).join("")
      + (q ? fromMine(N, q).map(function (s, i, all) { return '<button type="button" data-u="' + esc(searchUrl(s)) + '">What they say about ' + esc(q) + (all.length > 1 ? " (" + (i + 1) + ")" : "") + "</button>"; }).join("") : "") : "";
    $("xd-off").innerHTML = OFFICIAL.filter(function (o) { return !N.some(function (n) { return n.toLowerCase() === o[0].toLowerCase(); }); }).map(function (o) { return '<button type="button" data-off="' + o[0] + '">+ ' + esc(o[1]) + "</button>"; }).join("") || '<span class="xd-none">All of them are in your list.</span>';
    d.documentElement.setAttribute("data-xd-ready", "1");
  }
  $("xd-sub").innerHTML = SUBJECTS.map(function (s) { return '<button type="button" data-u="' + esc(searchUrl(s[1])) + '">' + esc(s[0]) + "</button>"; }).join("");
  $("xd-how").textContent = app ? "Posts open in a tab of this app. Sign in to X there once and it stays signed in." : (w.matchMedia && w.matchMedia("(pointer: coarse)").matches ? "Posts open in your X app, or in the browser if you don't have it. Searches need you signed in to X." : "Posts open on X in a new tab. Searches need you signed in to X there.");
  $("xd-find").addEventListener("submit", function (e) { e.preventDefault(); var q = what(); if (!q) { $("xd-q").focus(); return; } go(searchUrl(q, $("xd-top").checked ? false : true)); });
  $("xd-q").addEventListener("input", function () { draw(); });
  $("xd-add").addEventListener("submit", function (e) { e.preventDefault(); if (add(parse($("xd-new").value))) $("xd-new").value = ""; });
  d.addEventListener("click", function (e) {
    var b = e.target.closest && e.target.closest("button"); if (!b) return;
    if (b.hasAttribute("data-u")) go(b.getAttribute("data-u"));
    else if (b.hasAttribute("data-chart")) w.location.href = b.getAttribute("data-chart");
    else if (b.hasAttribute("data-rename")) { nameOpen = true; drawP(); $("xd-name").focus(); }
    else if (b.hasAttribute("data-link")) { linkFor = String(Q.items[+b.getAttribute("data-link")].id); drawP(); var li = d.querySelector("[data-lform] input"); if (li) li.focus(); }
    else if (b.hasAttribute("data-pdel")) { var k = +b.getAttribute("data-pdel"), was = Q.items.splice(k, 1)[0]; saveP(); $("xd-psay").innerHTML = "Removed from this list. The post itself stays on X. <button type=\"button\" id=\"xd-pundo\">Put it back</button>"; $("xd-pundo").onclick = function () { Q.items.splice(k, 0, was); $("xd-psay").textContent = ""; saveP(); }; }
    else if (b.hasAttribute("data-off")) { var o = OFFICIAL.filter(function (x) { return x[0] === b.getAttribute("data-off"); })[0]; add({ k: "a", v: o[0] }, o[1]); }
    else if (b.hasAttribute("data-del")) { var i = +b.getAttribute("data-del"), gone = R.items.splice(i, 1)[0]; save(); $("xd-say").innerHTML = "Removed. <button type=\"button\" id=\"xd-undo\">Put it back</button>"; $("xd-undo").onclick = function () { R.items.splice(i, 0, gone); say(""); save(); }; }
    else if (b.hasAttribute("data-name")) {
      var it = R.items[+b.getAttribute("data-name")], box = b.closest(".xd-c").querySelector(".t"); box.innerHTML = '<input type="text" maxlength="60" aria-label="Name for this list">'; var f = box.firstChild; f.value = it.n; f.focus();
      f.onkeydown = function (k) { if (k.key === "Enter") f.blur(); }; f.onblur = function () { it.n = f.value.trim(); save(); };
    }
  });
  $("xd-me").addEventListener("submit", function (e) { e.preventDefault(); var n = nameOf($("xd-name").value); if (!n) { $("xd-psay").textContent = "That doesn't look like an X name. It has up to 15 letters, digits or _."; return; } Q.me = n; nameOpen = false; $("xd-psay").textContent = ""; saveP(); });
  d.addEventListener("submit", function (e) {
    var f = e.target; if (!f.hasAttribute || !f.hasAttribute("data-lform")) return; e.preventDefault(); var s = statusOf(f.querySelector("input").value);
    if (!s) { $("xd-psay").textContent = "That isn't a link to a post. On X, open the post and copy its address."; return; }
    Q.items[+f.getAttribute("data-lform")].u = s.u; if (!Q.me) Q.me = s.me; linkFor = ""; $("xd-psay").textContent = ""; saveP();
  });
  $("xd-ready").innerHTML = READY.map(function (x) { return '<button type="button" data-chart="' + esc(x[1]) + '">' + esc(x[0]) + "</button>"; }).join("");
  w.addEventListener("jh-usersync", function (e) { if (e.detail && e.detail.key === "xposts") { Q = loadP(); drawP(); } });
  w.addEventListener("storage", function (e) { if (e.key === PKEY) { Q = loadP(); drawP(); } });
  w.addEventListener("focus", function () { var n = loadP(); if (n.ts > Q.ts) { Q = n; drawP(); } });
  w.addEventListener("jh-usersync", function (e) { if (e.detail && e.detail.key === "xdesk") { R = load(); draw(); } });
  w.addEventListener("storage", function (e) { if (e.key === KEY) { R = load(); draw(); } });
  var m = /[?&#]q=([^&]+)/.exec(w.location.search + w.location.hash); if (m) try { $("xd-q").value = decodeURIComponent(m[1]).slice(0, 80); } catch (e) {}
  drawP(); draw();
  if (/^#s-[a-z]+$/.test(w.location.hash)) { var at = d.querySelector(w.location.hash); if (at) at.scrollIntoView(); }
})(typeof window !== "undefined" ? window : {});
