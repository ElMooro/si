/* jh-reskin-skip */
/* jh-post-x.js 2.0.1 - post a chart to X with his view, and keep the list of what he sent.
 *
 * Khalid, 2026-12-24 21:49 UTC: "Im thinking a feature of you can view and post charts on x".
 *
 * 2026-12-31 (2.0.0), Khalid: "I should have the option to post charts directly on x and chat about them. I dont see that feature". The old
 * button sat in chart.html's top bar, which hides until the mouse reaches the edge, and showed only a cross. Now a white "Post to X"
 * button stays on the chart's own ticker line, a pill stays in the corner of every other page, and each chart shows one under the mouse.
 * He writes his view with the chart; what he sends is listed on x-desk.html (localStorage "jh_xposts"), each with a way to its replies.
 *
 * A "Post to X" button on every page and on the chart. It asks which chart (when there are several), makes a clean picture of it
 * and a caption he can edit, and hands both to X. HE presses Post on X; this file never posts, signs in or calls X's API.
 *   - Phone: the share sheet takes the picture and the caption together; he picks X.
 *   - Desktop and the Windows app: the picture goes on the clipboard and X's own post window opens with the caption; Ctrl+V adds it.
 *   (X's post window takes a caption by address but has no way to take a picture.)
 *
 * Which charts (jh-post-x-rules.js, made by scripts/build_x_post_rules.py; the terms were read on 2026-12-24):
 *   ok       open figures: the source is written on the picture and in the caption
 *   stop     the data's owner does not allow it (FMP, Massive, Yahoo, TradingView, Sharadar, S&P, ICE ...): no picture is made; his words
 *            can go, and for a price chart TradingView's own picture of it
 *   private  his portfolio, notes, lists, or data licensed to him alone: no button at all
 *   check    terms not read for this chart: he is told so and must tick that he looked
 * FRED series are held against data/x-post/fred-rights.json (series whose owner wants permission first; refreshed monthly).
 * The words of the chosen chart, the title and the caption are also read for owned indexes, e-mail addresses and his account name.
 */
(function (w) {
  "use strict";
  var d = w.document;
  if (!d || w.JHPostX) return;

  var BUCKET_DOC = "/data/x-post/fred-rights.json", MAX_AGE_D = 70;
  var INTENT = "https://x.com/intent/tweet";
  // owned indexes and price names: a chart that shows one is stopped even on a page of open figures
  var OWNED = [
    [/S\s?&(?:amp;)?\s?P\s?(?:500|400|600|1500)|\bSPX\b|\bSPY\b|\bGSPC\b/i, "the S&P 500 (S&P Dow Jones)"],
    [/\bDow Jones\b|\bDJIA\b/i, "the Dow (S&P Dow Jones)"], [/\bNasdaq\b|\bNDX\b|\bQQQ\b/i, "a Nasdaq index"], [/\bRussell\s?\d{3,4}/i, "a Russell index (FTSE Russell)"],
    [/\bMSCI\b/i, "an MSCI index"], [/\bFTSE\b/i, "a FTSE index"], [/\bICE BofA\b|\bBofA\b|\bjunk (?:bond )?(?:spread|yield)|\bhigh[- ]yield (?:spread|yield)/i, "an ICE BofA bond index"],
    [/\bCase[- ]Shiller\b/i, "the Case-Shiller index (S&P)"], [/\bVIX\b|\bMOVE index\b/i, "a volatility index"], [/\bNikkei\b/i, "the Nikkei"], [/\bHang Seng\b/i, "the Hang Seng"],
    [/\bISM\b|\bPMI\b/, "a purchasing managers index"], [/\bSharadar\b/i, "Sharadar data"], [/\bCoinMarketCap\b/i, "CoinMarketCap data"]
  ];

  /* ---------- pure parts (tests/post-x.test.js) ---------- */
  // X counts most letters as 1, emoji and CJK as 2, any link as 23
  function xLength(t) {
    t = String(t || ""); var n = 0;
    t = t.replace(/https?:\/\/[^\s]+/g, function () { n += 23; return ""; });
    Array.from(t.normalize ? t.normalize("NFC") : t).forEach(function (c) {
      var p = c.codePointAt(0);
      n += (p <= 4351 || (p >= 8192 && p <= 8205) || (p >= 8208 && p <= 8223) || (p >= 8242 && p <= 8247)) ? 1 : 2;
    });
    return n;
  }
  function intentUrl(text) { return INTENT + "?text=" + encodeURIComponent(String(text || "")); }
  function worst(list) {
    var rank = { ok: 0, check: 1, stop: 2, "private": 3 }, out = { level: "ok", credits: [], why: [] };
    list.forEach(function (x) {
      if (rank[x.level] > rank[out.level]) { out.level = x.level; out.why = []; }
      if (x.level === out.level && x.why) out.why.push(x.why);
      if (x.level === "ok" && x.credit && out.credits.indexOf(x.credit) < 0) out.credits.push(x.credit);
    });
    if (!list.length) out.level = "check";
    return out;
  }
  function ownedIn(text) {
    var hit = []; OWNED.forEach(function (o) { if (o[0].test(String(text || "")) && hit.indexOf(o[1]) < 0) hit.push(o[1]); });
    return hit;
  }
  // what must never leave: e-mail addresses, his account name, links into his own system
  function leaks(text, me) {
    var t = String(text || ""), out = [];
    if (/[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+\.[A-Za-z]{2,}/.test(t)) out.push("an e-mail address");
    (me || []).forEach(function (n) { if (n && n.length > 3 && t.toLowerCase().indexOf(String(n).toLowerCase()) >= 0 && out.indexOf("your account name") < 0) out.push("your account name"); });
    if (/(?:justhodl\.ai\/|justhodl-[a-z-]+\.(?:s3|raafouis)|\.workers\.dev)/i.test(t)) out.push("a link into your system");
    return out;
  }
  // the ids a chart shows: one symbol, or every leg of a formula such as FRED:M2SL/FRED:GDP
  function legs(id) {
    id = String(id || "").trim();
    if (!id) return [];
    if (/^[a-z][a-z0-9-]*:/.test(id) && !/\s/.test(id)) return [id];            // provider series: fred:UNRATE, lib:dol/ar539...
    var toks = id.split(/[\s()*+,]+|\/|(?:^|\s)-|-(?=[A-Z]+:)/).filter(function (x) { return x && !/^[\d.]+$/.test(x); });
    return toks.length ? toks : [id];
  }
  // rules: jh-post-x-rules.js; rights: {ids:{ID:1}, fresh:true} or null; route: the chart's own answer for a TradingView-style id
  function judgeId(id, rules, rights, route) {
    var s = String(id || "").trim(), m = /^([A-Za-z][A-Za-z0-9-]*):(.+)$/.exec(s), S = (rules && rules.series) || {};
    var p = m ? m[1].toLowerCase() : "", rest = m ? m[2] : "";
    if (p === "lib") { var lm = /^([a-z0-9-]+)\//i.exec(rest); p = lm ? lm[1].toLowerCase() : ""; if (!p) return { level: "check", why: s }; }
    if (p === "fred") {
      var fid = rest.split(/[~@]/)[0].toUpperCase();
      if (!rights) return { level: "check", why: "FRED's list of owned series could not be read, so " + fid + " is not checked" };
      if (rights.ids[fid]) return { level: "stop", why: "FRED marks " + fid + " as owned by someone who wants written permission first" };
      if (!rights.fresh) return { level: "check", why: "FRED's list of owned series is over " + MAX_AGE_D + " days old" };
      return { level: "ok", credit: "FRED, Federal Reserve Bank of St. Louis (" + fid + ")" };
    }
    if (p && Object.prototype.hasOwnProperty.call(S, p)) {
      var r = S[p];
      return r[0] === "ok" ? { level: "ok", credit: r[1] } : { level: r[0], why: r[1] + " does not allow its figures in public pictures without permission" };
    }
    if (route) {
      var to = ""; try { to = String(route(s) || ""); } catch (e) { to = ""; }
      if (to && to !== s && /^[a-z][a-z0-9-]*:/i.test(to)) return judgeId(to, rules, rights, null);
    }
    if (m && /^[a-z]/.test(m[1])) return { level: "check", why: "the terms of this source (" + m[1] + ") have not been read" };
    return { level: "stop", price: s, why: "market prices" };
  }
  function pageName(path) {
    var p = String(path || "/").replace(/^\/+/, "");
    if (!p || /\/$/.test(p)) p += "index.html"; else if (!/\.html$/.test(p)) p += ".html";
    return p;
  }
  function judgePage(name, part, rules) {
    var r = (part && rules.parts && rules.parts[part]) || (part ? null : (rules.pages || {})[name] || (rules.pages || {})[name.replace(/\.html$/, "/index.html")]);
    if (!r) return { level: "check", why: "the terms of this page's sources have not been read" };
    if (r[0] === "ok") return { level: "ok", credit: r[1] };
    if (r[0] === "stop") return { level: "stop", why: "this page uses " + r[1] + ", which does not allow its data in public pictures without permission" };
    return { level: r[0], why: r[1] };
  }
  function tvSymbol(id) {
    var s = String(id || "").trim(), fix = { "^GSPC": "SP:SPX", "^SPX": "SP:SPX", "SPX": "SP:SPX", "^IXIC": "NASDAQ:IXIC", "^NDX": "NASDAQ:NDX", "^DJI": "DJ:DJI", "^VIX": "TVC:VIX", "DX-Y.NYB": "TVC:DXY", "^TNX": "TVC:US10Y" };
    if (fix[s.toUpperCase()]) return fix[s.toUpperCase()];
    if (/^[A-Z0-9_]+:[A-Z0-9._!-]+$/i.test(s)) return s.toUpperCase();
    var m;
    if ((m = /^([A-Z0-9]{2,10})-USD$/i.exec(s))) return m[1].toUpperCase() + "USD";
    if ((m = /^([A-Z]{6})=X$/i.exec(s))) return "FX:" + m[1].toUpperCase();
    if ((m = /^([A-Z0-9]{1,4})=F$/i.exec(s))) return m[1].toUpperCase() + "1!";
    return /^[A-Z][A-Z0-9.]{0,6}$/i.test(s) ? s.toUpperCase() : "";
  }
  function coinOf(id) {
    var m = /^(?:[A-Z]+:)?(BTC|ETH|XRP|LTC|BCH|DOGE|ADA|ETC|XLM|LINK|UNI|AAVE|DASH|ZEC)(?:-?USDT?C?)?$/i.exec(String(id || "").trim());
    return m ? m[1].toLowerCase() : "";
  }
  function captionOf(title, credits) {
    var src = credits.length ? "\n\nSource: " + credits.join("; ") : "", t = String(title || "").trim();
    while (xLength(t + src) > 280 && t.length > 10) t = t.slice(0, t.length - 6).replace(/\s+\S*$/, "") + "…";
    return t + src;
  }
  // what X gets: his view first, then the chart's name and source
  function textOf(view, under) { view = String(view || "").trim(); under = String(under || "").trim(); return view && under ? view + "\n\n" + under : view || under; }
  // words for a chart whose picture stays here: the ticker X knows it by, and whose picture he adds
  function coinName(s) { var m = /^lib:coinmetrics\/(\w+)\.PriceUSD$/i.exec(String(s || "")), c = m && m[1].toLowerCase(); return c ? ({ btc: "Bitcoin", eth: "Ether", sol: "Solana", xrp: "XRP", doge: "Dogecoin", ada: "Cardano", ltc: "Litecoin" }[c] || c.toUpperCase()) + " price in US dollars" : ""; }
  function wordsFor(sym, tv) {
    var t = coinOf(sym) || (/^[A-Z]{1,5}(?:[.-][A-Z])?$/.exec(String(sym || "").toUpperCase().replace(/^[A-Z]+:/, "")) || [""])[0];
    return (t ? "$" + t.toUpperCase().replace("-", ".") : "") + (tv ? (t ? "\n" : "") + "Chart: TradingView" : "");
  }
  // his sent posts: {v, ts, me, items:[{id, at, t, s, p, x, u}]}, newest first, 60 kept
  function cleanPosts(r) {
    var o = { v: 1, ts: r && +r.ts || 0, me: r && /^[A-Za-z0-9_]{1,15}$/.test(r.me || "") ? r.me : "", items: [] };
    (r && Array.isArray(r.items) ? r.items : []).forEach(function (q) {
      if (!q || o.items.length >= 60 || !q.at || !q.x) return;
      o.items.push({ id: String(q.id || q.at).slice(0, 24), at: +q.at, t: String(q.t || "").slice(0, 120), s: String(q.s || "").slice(0, 120), p: /^\/[^\/\\]/.test(q.p || "") ? String(q.p).slice(0, 300) : "", x: String(q.x).slice(0, 1000), u: /^https:\/\/x\.com\/[A-Za-z0-9_]{1,15}\/status\/\d{5,25}$/.test(q.u || "") ? q.u : "" });
    });
    return o;
  }
  // "What it plans to buy" says little away from its page: the page's name goes in front, unless the two share a word that carries it
  function fullTitle(page, t) {
    page = String(page || "").trim(); t = String(t || "").trim();
    if (!page || page.length > 46 || !t) return t || page;
    var key = function (s) { return s.toLowerCase().match(/[a-z0-9]{4,}/g) || []; }, P = key(page), T = key(t);
    if (page.toLowerCase() === t.toLowerCase() || t.length > 70 || (P.length && P.every(function (x) { return T.indexOf(x) >= 0; }))) return t;
    return page + ": " + (/^[A-Z][a-z]/.test(t) && !/^(Fed|Treasury|Bank|Bitcoin|China|Japan|Europe|Britain|Germany)\b/.test(t) ? t.charAt(0).toLowerCase() + t.slice(1) : t);
  }
  // 2:1 for a wide chart, taller for a tall one, never past 4:5
  function frameOf(cw, ch, W) {
    var head = 118, foot = 78, side = 44, k = (W - 2 * side) / cw, h = ch * k;
    var H = Math.round(Math.max(W / 2, Math.min(W * 5 / 4, h + head + foot)));
    var room = H - head - foot, kk = Math.min(k, room / ch);
    return { W: W, H: H, k: kk, x: Math.round((W - cw * kk) / 2), y: Math.round(head + (room - ch * kk) / 2), head: head, foot: foot, side: side };
  }

  var pure = { xLength: xLength, intentUrl: intentUrl, worst: worst, ownedIn: ownedIn, leaks: leaks, legs: legs, judgeId: judgeId, judgePage: judgePage, pageName: pageName, tvSymbol: tvSymbol, coinOf: coinOf, captionOf: captionOf, fullTitle: fullTitle, textOf: textOf, wordsFor: wordsFor, coinName: coinName, cleanPosts: cleanPosts, frameOf: frameOf };

  /* ---------- where it runs ---------- */
  var path = String(w.location && w.location.pathname || "/"), PAGE = pageName(path);
  var CHART = PAGE === "chart.html";
  function rules() { return w.JHPostXRules || { pages: {}, parts: {}, series: {} }; }
  function here(part) { return judgePage(PAGE, part, rules()); }
  function phone() { try { return w.matchMedia("(pointer: coarse)").matches && w.matchMedia("(max-width: 1100px)").matches; } catch (e) { return false; } }

  var rightsP = null;
  function rights() {
    if (!rightsP) rightsP = w.fetch(BUCKET_DOC).then(function (r) { if (!r.ok) throw Error("no list"); return r.json(); }).then(function (doc) {
      if (!doc || !Array.isArray(doc.ids) || doc.ids.length < 1000) return null;
      var ids = {}; doc.ids.forEach(function (x) { ids[x] = 1; });
      return { ids: ids, fresh: (Date.now() - Date.parse(doc.generated_at)) / 864e5 < MAX_AGE_D };
    }).catch(function () { rightsP = null; return null; });
    return rightsP;
  }
  // his own name and address, only to keep them out of a post; read from the sign-in he already has and never sent
  function me() {
    var out = [];
    try {
      for (var i = 0; i < w.localStorage.length; i++) {
        var k = w.localStorage.key(i);
        if (!/^sb-.+-auth-token$/.test(k)) continue;
        var v = JSON.parse(w.localStorage.getItem(k) || "null"), u = v && (v.user || (v.currentSession && v.currentSession.user));
        if (!u) continue;
        if (u.email) out.push(u.email, String(u.email).split("@")[0]);
        var md = u.user_metadata || {}; [md.full_name, md.name].forEach(function (n) { if (n) out.push(n); });
      }
    } catch (e) {}
    return out;
  }

  /* ---------- what he sent ---------- */
  var POSTS = "jh_xposts";
  function keepPost(text, info) {
    try {
      var R = cleanPosts(JSON.parse(w.localStorage.getItem(POSTS) || "null")), now = Date.now(), first = R.items[0];
      if (first && first.x === text && now - first.at < 6e5) { first.at = now; }
      else R.items.unshift({ id: String(now), at: now, t: info.title || "", s: info.symbol || "", p: CHART ? "/chart.html" + (info.symbol ? "#s=" + encodeURIComponent(info.symbol) : "") : path + String(w.location.hash || "").slice(0, 80), x: text, u: "" });
      R.ts = now; R.items = R.items.slice(0, 60); w.localStorage.setItem(POSTS, JSON.stringify(R)); if (w.__jhUserSync) w.__jhUserSync.push();
    } catch (e) {}
  }

  /* ---------- finding the charts ---------- */
  function shown(el) {
    var r = el.getBoundingClientRect(); if (r.width < 230 || r.height < 90 || r.width * r.height < 30000) return false;
    if (el.checkVisibility && !el.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true })) return false;
    var s = w.getComputedStyle(el); return s.visibility !== "hidden" && s.display !== "none";
  }
  function hostOf(el) {
    var h = el.closest(".tv-lightweight-charts,.svg-container,[_echarts_instance_]"); if (h) return h;
    var p = el.parentElement;
    if (p && el.tagName.toLowerCase() === "canvas" && p.querySelectorAll(":scope > canvas").length > 1) return p;
    return el;
  }
  function charts() {
    if (CHART) { var c = d.getElementById("stage"), o = d.getElementById("ws-overlay"); if (c && !(o && o.className === "on") && shown(c)) return [c]; }
    var out = [];
    [].forEach.call(d.querySelectorAll("svg,canvas"), function (el) {
      if (el.closest("#jhpx,#jhpx-pick,nav,header,button,a,[data-jh-chrome]:not(.jhf),.jhnav,#jh-chrome,.jhr-wrap,#ws-overlay") || (el.parentElement && el.parentElement.closest("svg"))) return;
      if (!shown(el)) return;
      var h = hostOf(el); if (out.indexOf(h) < 0) out.push(h);
    });
    return out.filter(function (x) { return !out.some(function (y) { return y !== x && y.contains(x); }); });
  }
  function partOf(el) { var p = el.closest(".jhf-part"); return p ? p.id.replace(/^part-/, "") : ""; }
  function words(el) {                                                          // every word the chart itself shows, and its own legend
    var box = around(el), t = [];
    [].forEach.call(el.querySelectorAll ? el.querySelectorAll("text,title,desc") : [], function (x) { t.push(x.textContent); });
    if (el.tagName && el.tagName.toLowerCase() === "svg") t.push(el.getAttribute("aria-label") || "");
    legend(el).forEach(function (l) { t.push(l.label); });
    t.push(headingOf(el, box));
    return t.join(" \n ");
  }
  function around(el) {                                                         // the card that holds this chart and no other big one
    var r = el.getBoundingClientRect(), a = r.width * r.height, box = el, p = el.parentElement;
    while (p && p !== d.body && p.tagName !== "MAIN") {
      var q = p.getBoundingClientRect(); if (q.width * q.height > a * 2.6) break;
      var others = [].filter.call(p.querySelectorAll("svg,canvas"), function (x) { return !el.contains(x) && !x.contains(el) && shown(x); });
      if (others.length) break;
      box = p; p = p.parentElement;
    }
    return box;
  }
  function clean(t) { return String(t || "").replace(/[\u00a7]\s?[\d.]+/g, "").replace(/\s+/g, " ").trim(); }
  function headText(h) {
    var c = h.cloneNode(true); [].forEach.call(c.querySelectorAll("span,small,button,i,.jh-secbadge,select"), function (x) { x.parentNode.removeChild(x); });
    return clean(c.textContent) || clean(h.textContent);
  }
  function pageTitle(el) {                                                       // the page's own name, or the folded part's
    var part = el.closest(".jhf-part"), h = part ? part.querySelector("h1,h2") : d.querySelector("h1"), t = h ? headText(h) : "";
    return t || clean(d.title.split(/\s[|\u2014-]\s/)[0]);
  }
  function headingOf(el, box) {
    var hs = "h1,h2,h3,h4,h5,figcaption,.jcard-t,[data-title]", h = box !== el && box.querySelector ? box.querySelector(hs) : null;
    if (h && clean(h.textContent)) return headText(h);
    var all = [].filter.call(d.querySelectorAll(hs), function (x) { return !x.closest("#jhpx,nav,#jh-chrome,.jhnav") && (x.compareDocumentPosition(el) & 4) && x.getBoundingClientRect().height > 0 && clean(x.textContent); });
    return all.length ? headText(all[all.length - 1]) : clean(d.title.split(/\s[|\u2014-]\s/)[0]);
  }
  function legend(el) {                                                         // little colour marks beside words, near the chart
    var box = around(el), out = [], seen = {};
    [].forEach.call(box.querySelectorAll("i,b,span,em,div"), function (x) {
      if (out.length >= 12 || el.contains(x) || x.childElementCount || clean(x.textContent) || x.closest("button,select,a")) return;
      var r = x.getBoundingClientRect(); if (r.width < 4 || r.width > 30 || r.height < 1 || r.height > 22) return;
      var s = w.getComputedStyle(x), c = s.backgroundColor;
      if (/^rgba\(.*,\s*0\)$|transparent/.test(c)) c = parseFloat(s.borderTopWidth) ? s.borderTopColor : "";
      var label = x.parentElement ? clean(x.parentElement.textContent) : "";
      if (!c || !label || label.length > 60 || seen[label]) return;
      seen[label] = 1; out.push({ color: c, label: label });
    });
    return out;
  }

  /* ---------- the picture ---------- */
  var KEEP = ["fill", "fill-opacity", "stroke", "stroke-width", "stroke-opacity", "stroke-dasharray", "stroke-linecap", "stroke-linejoin", "opacity", "font-size", "font-weight", "font-style", "text-anchor", "dominant-baseline", "letter-spacing", "visibility", "display", "paint-order", "clip-path", "mask", "stop-color", "stop-opacity", "transform", "transform-origin", "transform-box"];
  function svgImage(svg) {
    var r = svg.getBoundingClientRect(), c = svg.cloneNode(true), a = [svg].concat([].slice.call(svg.querySelectorAll("*"))), b = [c].concat([].slice.call(c.querySelectorAll("*")));
    for (var i = 0; i < a.length; i++) {
      var s = w.getComputedStyle(a[i]), css = "";
      for (var j = 0; j < KEEP.length; j++) { var v = s.getPropertyValue(KEEP[j]); if (v) css += KEEP[j] + ":" + v + ";"; }
      if (/^(text|tspan)$/i.test(a[i].tagName)) css += "font-family:" + (/mono/i.test(s.fontFamily) ? "Consolas,Menlo,'Roboto Mono',monospace" : "Inter,'Segoe UI',Roboto,Arial,sans-serif") + ";";
      b[i].setAttribute("style", i ? css : css + "background:none;");
      b[i].removeAttribute("class");
    }
    [].forEach.call(c.querySelectorAll("script,foreignObject,animate,animateTransform,image"), function (x) { x.parentNode.removeChild(x); });
    if (!c.getAttribute("viewBox")) c.setAttribute("viewBox", "0 0 " + r.width + " " + r.height);
    c.setAttribute("xmlns", "http://www.w3.org/2000/svg"); c.setAttribute("width", r.width); c.setAttribute("height", r.height);
    var img = new w.Image();
    return new Promise(function (ok, no) {
      img.onload = function () { ok(img); }; img.onerror = function () { no(Error("the chart could not be drawn")); };
      img.src = "data:image/svg+xml;charset=utf-8," + encodeURIComponent(new w.XMLSerializer().serializeToString(c));
    });
  }
  function ground(el) {
    for (var p = el; p; p = p.parentElement) { var c = w.getComputedStyle(p).backgroundColor; if (c && !/^rgba\(.*,\s*0\)$|transparent/.test(c)) return c; }
    return "#000";
  }
  function snap(el, opt) {                                                      // -> canvas with the chart as it stands, nothing round it
    var R = el.getBoundingClientRect(), k = Math.min(3, Math.max(2, 1500 / R.width)), out = d.createElement("canvas");
    out.width = Math.round(R.width * k); out.height = Math.round(R.height * k);
    var g = out.getContext("2d"); g.fillStyle = ground(el); g.fillRect(0, 0, out.width, out.height);
    var self = /^(svg|canvas)$/i.test(el.tagName) ? [el] : [].filter.call(el.querySelectorAll("svg,canvas"), function (x) {
      if (x.parentElement.closest("svg") || x.closest("button,a,#tv-zoom,#obj,#props,#dwin,#jh-dp")) return false;
      if (opt && opt.drawings === false && x.id === "draw") return false;
      var r = x.getBoundingClientRect(); return r.width > 1 && r.height > 1 && w.getComputedStyle(x).visibility !== "hidden";
    });
    return self.reduce(function (p, x) {
      return p.then(function () {
        var r = x.getBoundingClientRect(), o = parseFloat(w.getComputedStyle(x).opacity); g.globalAlpha = isFinite(o) ? o : 1;
        var put = function (im) { g.drawImage(im, (r.left - R.left) * k, (r.top - R.top) * k, r.width * k, r.height * k); g.globalAlpha = 1; };
        if (x.tagName.toLowerCase() === "canvas") { if (x.width && x.height) put(x); return null; }
        g.globalAlpha = 1; return svgImage(x).then(put);
      });
    }, Promise.resolve()).then(function () { return out; });
  }
  function fit(g, text, max) { if (g.measureText(text).width <= max) return text; while (text.length > 4 && g.measureText(text + "…").width > max) text = text.slice(0, -1); return text.trim() + "…"; }
  function compose(chart, o) {
    var F = frameOf(chart.width, chart.height, 1600), c = d.createElement("canvas"), g = c.getContext("2d"), font = "Inter,'Segoe UI',Roboto,Arial,sans-serif";
    c.width = F.W; c.height = F.H; g.fillStyle = o.ground || "#000"; g.fillRect(0, 0, F.W, F.H);
    var light = lum(o.ground) > 0.5, ink = light ? "#0b0c0e" : "#ffffff", soft = light ? "#4a4f5a" : "#a9adb7";
    g.textBaseline = "alphabetic"; g.fillStyle = ink; g.font = "700 40px " + font; g.fillText(fit(g, o.title, F.W - 2 * F.side), F.side, 58);
    g.font = "400 24px " + font; var x = F.side;
    if (o.legend && o.legend.length) o.legend.forEach(function (l) {
      var lw = g.measureText(l.label).width; if (x + lw + 40 > F.W - F.side) return;
      g.fillStyle = l.color; g.fillRect(x, 82, 18, 18); g.fillStyle = soft; g.fillText(l.label, x + 27, 99); x += lw + 60;
    }); else if (o.sub) { g.fillStyle = soft; g.fillText(fit(g, o.sub, F.W - 2 * F.side), F.side, 98); }
    g.imageSmoothingQuality = "high"; g.drawImage(chart, F.x, F.y, chart.width * F.k, chart.height * F.k);
    g.fillStyle = soft; g.font = "400 22px " + font; g.textAlign = "right"; g.fillText(o.date, F.W - F.side, F.H - 28); var dw = g.measureText(o.date).width;
    g.textAlign = "left"; if (o.source) g.fillText(fit(g, "Source: " + o.source, F.W - 2 * F.side - dw - 40), F.side, F.H - 28);
    return c;
  }
  function lum(c) { var m = /(\d+(?:\.\d+)?)\D+(\d+(?:\.\d+)?)\D+(\d+(?:\.\d+)?)/.exec(String(c || "")); return m ? (0.2126 * m[1] + 0.7152 * m[2] + 0.0722 * m[3]) / 255 : 0; }
  function toBlob(c) { return new Promise(function (ok, no) { try { c.toBlob(function (b) { b ? ok(b) : no(Error("no picture")); }, "image/png"); } catch (e) { no(e); } }); }

  /* ---------- what this chart is, and may it go ---------- */
  function readChart(el) {
    if (CHART && el.id === "stage") {
      var v = w.jhGetView ? w.jhGetView() : { symbol: "", mode: "price" }, ev = w.jhChartEvidence, pk = ev && ev.observations && ev.observations.whole_packet;
      var cmp = (Array.isArray(w.compare) ? w.compare : []).map(function (c) { return typeof c === "string" ? c : c && (c.s || c.symbol || c.id) || ""; }).filter(Boolean);
      var ids = legs(v.symbol); cmp.forEach(function (c) { ids = ids.concat(legs(c)); });
      return rights().then(function (R) {
        var j = worst(ids.map(function (i) { return judgeId(i, rules(), R, w.jhWatchlistRoute); })), name = coinName(v.symbol) || clean(pk && pk.name) || (w.jhDisplayTicker ? w.jhDisplayTicker(v.symbol) : v.symbol);
        var how = { yoy: "change from a year earlier", pct: "% change", pch: "% change" }[v.mode] || (v.mode && v.mode !== "price" ? String(v.mode) : "");
        return { judge: j, symbol: v.symbol, title: name + (cmp.length ? " and " + cmp.join(", ") : "") + (how ? ", " + how : ""), sub: pk && pk.unit ? String(pk.unit) : "", legend: [], main: true };
      });
    }
    var card = el.closest(".jlh-card"), j;
    if (card) {                                                                 // the long view names its own series
      var id = clean((card.querySelector("h3 i") || {}).textContent), nm = headText(card.querySelector("h3"));
      return rights().then(function (R) { return { judge: worst([judgeId(/^[A-Z0-9]+$/.test(id) && !/^(SPY|GLD|TLT)$/.test(id) ? "fred:" + id : id, rules(), R, null)]), title: nm, legend: [], sub: "Change from a year earlier underneath" }; });
    }
    j = here(partOf(el)); var owned = j.level === "ok" || j.level === "check" ? ownedIn(words(el)) : [];
    if (owned.length) j = { level: "stop", why: "it shows " + owned.join(" and ") + ", and its owner wants permission first" };
    return Promise.resolve({ judge: worst([j]), title: fullTitle(pageTitle(el), headingOf(el, around(el))), legend: legend(el), sub: "" });
  }

  /* ---------- the window ---------- */
  var CSS = "#jhpx-btn,#jhpx-chip{all:unset;box-sizing:border-box;cursor:pointer;flex:none;display:inline-flex;align-items:center;gap:6px;color:#000;background:#fff;border:1px solid #fff;font:700 12px Inter,system-ui,sans-serif;white-space:nowrap}#jhpx-btn:hover,#jhpx-chip:hover{background:#d9e8ff;border-color:#d9e8ff}#jhpx-btn:focus-visible,#jhpx-chip:focus-visible{outline:2px solid #4da3ff;outline-offset:2px}#jhpx-btn svg,#jhpx-chip svg{width:11px;height:11px;flex:none}"
    + "#jhpx-btn.line{height:20px;padding:0 8px;border-radius:4px;font-size:11.5px;margin:0 6px 0 4px;vertical-align:middle;pointer-events:auto}#jhpx-btn.on{position:absolute;left:10px;bottom:64px;z-index:7;height:28px;padding:0 11px;border-radius:14px}"
    + "#jhpx-btn.home{height:30px;padding:0 11px;border-radius:8px;font-size:12px;white-space:nowrap}#jhpx-btn.float{position:fixed;right:16px;bottom:calc(16px + env(safe-area-inset-bottom));z-index:99990;height:38px;padding:0 15px;border-radius:19px;font-size:13.5px;box-shadow:0 6px 20px rgba(0,0,0,.6)}#jhpx-chip{position:fixed;z-index:99989;height:28px;padding:0 11px;border-radius:14px;box-shadow:0 4px 14px rgba(0,0,0,.6)}#jhpx-pick{position:absolute;inset:0;z-index:2147483000;pointer-events:none}#jhpx-pick button{all:unset;box-sizing:border-box;position:absolute;pointer-events:auto;cursor:pointer;border:2px solid #fff;border-radius:8px;background:rgba(255,255,255,.05)}#jhpx-pick button:hover,#jhpx-pick button:focus-visible{background:rgba(255,255,255,.16)}#jhpx-pick button span{position:absolute;left:8px;top:8px;background:#fff;color:#000;border-radius:14px;padding:5px 11px;font:600 12.5px Inter,system-ui,sans-serif}"
    + "#jhpx-bar{position:fixed;left:50%;top:14px;transform:translateX(-50%);z-index:2147483001;display:flex;gap:12px;align-items:center;background:#fff;color:#000;border-radius:22px;padding:8px 10px 8px 16px;font:600 13.5px Inter,system-ui,sans-serif;box-shadow:0 10px 30px rgba(0,0,0,.6);width:max-content;max-width:94vw}#jhpx-bar button{all:unset;cursor:pointer;background:#000;color:#fff;border-radius:16px;padding:6px 12px;flex:none}"
    + "#jhpx{position:fixed;inset:0;z-index:2147483002;background:rgba(0,0,0,.78);display:flex;align-items:center;justify-content:center;padding:14px}#jhpx .w{box-sizing:border-box;width:min(760px,100%);max-height:100%;overflow:auto;background:#0b0c0f;border:1px solid #2a2f3a;border-radius:14px;padding:16px 18px 18px;color:#e8ebf1;font:14px/1.5 Inter,system-ui,sans-serif;text-align:left}#jhpx .h{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px}#jhpx .h b{font-size:16px}#jhpx .h button{all:unset;cursor:pointer;padding:4px 10px;font-size:20px;line-height:1;color:#a9adb7}"
    + "#jhpx img{display:block;width:100%;border:1px solid #23262f;border-radius:8px;background:#000}#jhpx label.f{display:block;margin:12px 0 4px;color:#a9adb7;font-size:12.5px}#jhpx input[type=text],#jhpx textarea{box-sizing:border-box;width:100%;background:#000;color:#fff;border:1px solid #2a2f3a;border-radius:8px;padding:9px 11px;font:14px/1.45 Inter,system-ui,sans-serif}#jhpx textarea{min-height:104px;resize:vertical}#jhpx .n{display:flex;justify-content:space-between;gap:10px;color:#8a91a0;font-size:12.5px;margin-top:4px}#jhpx .n .over{color:#ff9458;font-weight:700}"
    + "#jhpx .m{margin:12px 0 0;padding:10px 12px;border-radius:8px;border:1px solid #2a2f3a;background:#11141a}#jhpx .m.warn{border-color:#7a4425;background:#1a110a}#jhpx .c{display:flex;gap:9px;align-items:flex-start;margin:8px 0 0;cursor:pointer}#jhpx .c input{margin-top:4px;flex:none}#jhpx .a{display:flex;flex-wrap:wrap;gap:8px;margin-top:14px}#jhpx .a button{all:unset;box-sizing:border-box;cursor:pointer;padding:10px 16px;border-radius:20px;border:1px solid #3a3f4b;font-weight:600;color:#e8ebf1}#jhpx .a button.p{background:#fff;color:#000;border-color:#fff}#jhpx .a button[disabled]{opacity:.4;cursor:not-allowed}#jhpx .a button:focus-visible{outline:2px solid #4da3ff;outline-offset:2px}#jhpx ol{margin:10px 0 0;padding-left:20px}#jhpx ol li{margin:4px 0}#jhpx label.f.v{color:#fff;font-size:14px;font-weight:600}#jhpx #jhpx-c{min-height:76px}#jhpx .sent{margin:12px 0 0;padding:12px;border-radius:8px;background:#0d1f14;border:1px solid #1f6b3f}#jhpx .sent a{color:#7db8ff}"
    + "@media(min-width:900px){#jhpx .w.two{width:min(1120px,100%)}#jhpx .two .g{display:grid;grid-template-columns:minmax(0,1.15fr) minmax(0,1fr);gap:0 20px;align-items:start}#jhpx .two .g>div:last-child label.f:first-child{margin-top:0}}"
    + "@media(max-width:560px){#jhpx{padding:0;align-items:flex-end}#jhpx .w{border-radius:14px 14px 0 0;max-height:94vh;padding:14px 14px calc(16px + env(safe-area-inset-bottom))}#jhpx .a button{flex:1 1 100%;text-align:center}}";
  function css() { if (d.getElementById("jhpx-css")) return; var s = d.createElement("style"); s.id = "jhpx-css"; s.textContent = CSS; (d.head || d.documentElement).appendChild(s); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  var MARK = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" aria-hidden="true"><path d="M4 4l16 16M20 4L4 20"/></svg>';
  var back = null;
  function shut() { var x = d.getElementById("jhpx"); if (x) x.parentNode.removeChild(x); d.removeEventListener("keydown", esckey, true); if (back && back.focus) try { back.focus(); } catch (e) {} }
  function esckey(e) { if (e.key === "Escape") { e.stopPropagation(); unpick(); shut(); } }
  function win(html, label) {
    css(); shut(); var x = d.createElement("div"); x.id = "jhpx"; x.setAttribute("role", "dialog"); x.setAttribute("aria-modal", "true"); x.setAttribute("aria-label", label);
    x.innerHTML = '<div class="w"><div class="h"><b>' + esc(label) + '</b><button type="button" data-x aria-label="Close">×</button></div>' + html + "</div>";
    x.addEventListener("click", function (e) { if (e.target === x || e.target.closest("[data-x]")) shut(); });
    ["keydown", "keyup", "keypress"].forEach(function (t) { x.addEventListener(t, function (e) { if (e.key !== "Escape") e.stopPropagation(); }); });   // typing here is not a chart shortcut
    d.body.appendChild(x); d.addEventListener("keydown", esckey, true); return x;
  }
  function say(t) { var x = win('<p style="margin:0">' + esc(t) + "</p>", "Post to X"); return x; }

  function sentNote(x) {                                                        // the last word of the window: where the replies come
    var o = x.querySelector(".sent"); if (!o) { o = d.createElement("div"); o.className = "sent"; x.querySelector(".w").appendChild(o); }
    o.innerHTML = 'X is open with your words. Once you press Post there, come back to it any time under <a href="/x-desk.html#s-mine" target="_blank" rel="noopener">your posts</a> to read and answer replies.';
    if (o.scrollIntoView) o.scrollIntoView({ block: "nearest" });
  }
  // this chart's picture stays here: his words can go, and for a price chart TradingView's own picture with them
  function refuse(info) {
    var j = info.judge, sym = info.main && (info.symbol || ""), tv = info.main ? tvSymbol(sym) : "", coin = info.main ? coinOf(sym) : "", price = info.main && j.why.indexOf("market prices") >= 0, who = me();
    var why = price ? "These prices are licensed for you to look at, not to publish, so this picture stays in JustHodl. TradingView lets its own picture of the same chart be posted." : "This picture stays in JustHodl: " + j.why.join("; ") + ". Your own words about it can go.";
    var html = '<p style="margin:0">' + esc(why) + '</p><label class="f v" for="jhpx-v">Your view</label><textarea id="jhpx-v" placeholder="What do you see here? End with a question to get replies."></textarea><label class="f" for="jhpx-c">Under it</label><input type="text" id="jhpx-c"><div class="n"><span data-w></span><span data-n></span></div>';
    if (price) html += "<ol><li>Open " + esc(tv || "the ticker") + " on TradingView, press the camera there and copy the picture.</li><li>Open X with your view, press " + (phone() ? "and hold to paste" : "Ctrl+V") + ", then Post.</li></ol>";
    html += '<div class="a">' + (price ? '<button type="button" class="p" data-tv>1. Open TradingView</button>' : "") + '<button type="button" class="p" data-go>' + (price ? "2. " : "") + "Open X with my view</button>" + (coin ? '<button type="button" data-coin>Use a ' + esc(coin.toUpperCase()) + " line I can post</button>" : "") + "</div>";
    var x = win(html, price ? "Post " + (w.jhDisplayTicker ? w.jhDisplayTicker(sym) : sym) + " to X" : "Post to X"), b, V = x.querySelector("#jhpx-v"), C = x.querySelector("#jhpx-c"), G = x.querySelector("[data-go]");
    x.setAttribute("data-stop", "1"); C.value = (price ? wordsFor(sym, true) : info.title || "").replace(/\n/g, "  ");
    function text() { return textOf(V.value, C.value.replace(/ {2,}/g, "\n")); }
    function state() {
      var n = xLength(text()), bad = leaks(text(), who), W = x.querySelector("[data-w]"), N = x.querySelector("[data-n]");
      W.className = bad.length ? "over" : ""; W.textContent = bad.length ? "Take out " + bad.join(" and ") + " first" : ""; N.textContent = n + " / 280"; N.className = n > 280 ? "over" : ""; G.disabled = bad.length > 0 || !V.value.trim();
    }
    V.oninput = C.oninput = state; state();
    G.onclick = function () { keepPost(text(), info); w.open(intentUrl(text()), "_blank", "noopener"); sentNote(x); };
    if ((b = x.querySelector("[data-tv]"))) b.onclick = function () { w.open("https://www.tradingview.com/chart/" + (tv ? "?symbol=" + encodeURIComponent(tv) : ""), "_blank", "noopener"); };
    if ((b = x.querySelector("[data-coin]"))) b.onclick = function () { shut(); if (w.jhGoSymbol) w.jhGoSymbol("lib:coinmetrics/" + coin + ".PriceUSD"); };
    V.focus(); return x;
  }

  function open(el) {
    back = d.activeElement;
    return readChart(el).then(function (info) {
      var j = info.judge;
      if (j.level === "stop" || j.level === "private") return refuse(info);
      var notes = CHART && w.jhDrawCore ? w.jhDrawCore.drawings().length : 0, bg = ground(el), who = me();
      var S = { title: info.title, drawings: true, blob: null, canvas: null, looked: j.level === "ok" };
      var credit = j.credits.join("; ");
      var x = win('<div class="g"><div><img alt="The picture that will go into the post"></div><div><label class="f v" for="jhpx-v">Your view</label><textarea id="jhpx-v" placeholder="What do you see here? End with a question to get replies."></textarea><label class="f" for="jhpx-c">Under it</label><textarea id="jhpx-c"></textarea><div class="n"><span data-w></span><span data-n></span></div><label class="f" for="jhpx-t">Title on the picture</label><input type="text" id="jhpx-t" maxlength="110">'
        + (notes ? '<label class="c"><input type="checkbox" data-d checked><span>Keep my drawings and notes in the picture</span></label>' : "")
        + (j.level === "check" ? '<div class="m warn">I can\'t confirm that this chart\'s data may be published: ' + esc(j.why.join("; ")) + '.<label class="c"><input type="checkbox" data-k><span>I looked at where this data comes from and it may be shown in public</span></label></div>' : "")
        + '<div class="m" data-how></div><div class="a"></div></div></div>', "Post to X");
      x.querySelector(".w").classList.add("two"); var V = x.querySelector("#jhpx-v"); function text() { return textOf(V.value, C.value); }
      var img = x.querySelector("img"), T = x.querySelector("#jhpx-t"), C = x.querySelector("#jhpx-c"), A = x.querySelector(".a"), how = x.querySelector("[data-how]"), touched = false;
      T.value = S.title; C.value = captionOf(S.title, j.credits);
      var files = function () { return [new w.File([S.blob], "chart.png", { type: "image/png" })]; };
      var canShare = phone() && !!(w.navigator.canShare && w.navigator.share);
      how.textContent = canShare ? "Pick X in the list that opens. The picture and your words go with it, and you press Post there."
        : phone() ? "X opens with your words. Hold your finger on the text there, choose Paste to add the picture, then press Post."
        : "X opens with your words. Press Ctrl+V there to add the picture, then press Post.";
      A.innerHTML = (canShare ? '<button type="button" class="p" data-share>Share to X</button>' : '<button type="button" class="p" data-go>Copy picture and open X</button>') + '<button type="button" data-copy>Copy words</button><button type="button" data-save>Save picture</button>';
      function state() {
        var n = xLength(text()), bad = leaks(text() + " \n " + T.value, who), own = ownedIn(C.value + " " + T.value), W = x.querySelector("[data-w]"), N = x.querySelector("[data-n]");
        W.className = bad.length ? "over" : ""; W.textContent = bad.length ? "Take out " + bad.join(" and ") + " first" : (own.length ? "It names " + own.join(" and ") : (credit ? "The source is on the picture" : ""));
        N.textContent = n + " / 280"; N.className = n > 280 ? "over" : "";
        var off = !S.blob || !S.looked || bad.length > 0;
        [].forEach.call(A.querySelectorAll("[data-share],[data-go],[data-save]"), function (b) { b.disabled = off; });
      }
      var seq = 0;
      function draw(fresh) {
        var me2 = ++seq; S.blob = null; state();
        return (fresh || !S.canvas ? snap(el, { drawings: S.drawings }).then(function (c) { S.canvas = c; }) : Promise.resolve()).then(function () {
          return toBlob(compose(S.canvas, { title: T.value, sub: info.sub, legend: info.legend, source: credit, ground: bg, date: new Date().toLocaleDateString("en-US", { year: "numeric", month: "short", day: "numeric" }) }));
        }).then(function (b) {
          if (me2 !== seq) return; S.blob = b; if (S.url) w.URL.revokeObjectURL(S.url); S.url = w.URL.createObjectURL(b); img.src = S.url; state(); x.setAttribute("data-ready", "1");
        }).catch(function (e) { how.textContent = "The picture could not be made: " + (e && e.message || "unknown") + "."; x.setAttribute("data-ready", "failed"); });
      }
      var tt; T.oninput = function () { if (!touched) C.value = captionOf(T.value, j.credits); clearTimeout(tt); tt = setTimeout(function () { draw(false); }, 250); state(); };
      C.oninput = function () { touched = true; state(); }; V.oninput = state;
      var k = x.querySelector("[data-k]"), dr = x.querySelector("[data-d]"); if (k) k.onchange = function () { S.looked = k.checked; state(); };
      if (dr) dr.onchange = function () { S.drawings = dr.checked; draw(true); };
      function copyText() { return w.navigator.clipboard ? w.navigator.clipboard.writeText(text()) : Promise.reject(Error("no clipboard")); }
      A.onclick = function (e) {
        var b = e.target.closest("button"); if (!b || b.disabled) return;
        if (b.hasAttribute("data-copy")) { copyText().then(function () { b.textContent = "Words copied"; }, function () { C.focus(); C.select(); }); return; }
        if (b.hasAttribute("data-save")) { var a = d.createElement("a"); a.href = S.url; a.download = (T.value.replace(/[^A-Za-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 60) || "chart") + ".png"; a.click(); return; }
        if (b.hasAttribute("data-share")) {
          copyText().catch(function () {});                                     // some versions of X drop the words: they are on the clipboard too
          w.navigator.share({ files: files(), text: text() }).then(function () { keepPost(text(), info); sentNote(x); }).catch(function (er) { if (er && er.name !== "AbortError") { how.textContent = "This phone would not share the picture. Save it, then add it in X."; } });
          return;
        }
        var go = function () { keepPost(text(), info); w.open(intentUrl(text()), "_blank", "noopener"); sentNote(x); };
        if (!(w.navigator.clipboard && w.ClipboardItem)) { how.textContent = "This browser can't copy pictures. Save it, then add it in X."; return; }
        w.navigator.clipboard.write([new w.ClipboardItem({ "image/png": S.blob })]).then(function () { how.textContent = "Picture copied. In X, " + (phone() ? "hold your finger on the text and choose Paste" : "press Ctrl+V") + " to add it, then press Post."; go(); }, function () { how.textContent = "The picture could not be copied. Save it, then add it in X."; });
      };
      state(); V.focus(); return draw(true).then(function () { return x; });
    });
  }

  /* ---------- choosing a chart ---------- */
  function unpick() { ["jhpx-pick", "jhpx-bar"].forEach(function (i) { var x = d.getElementById(i); if (x) x.parentNode.removeChild(x); }); }
  function pick() {
    css(); unpick(); shut();
    var o = d.getElementById("ws-overlay"), f = o && o.className === "on" ? o.querySelector("iframe") : null;       // a desk open over the chart
    if (f) { try { if (f.contentWindow.JHPostX) return f.contentWindow.JHPostX.pick(); } catch (e) {} }
    if (!CHART && here("").level === "private") { say("This page is private, so its charts stay here."); return []; }
    var L = charts();
    if (!L.length) { refuse({ judge: { level: "stop", why: ["no chart is drawn on this page right now"] }, title: clean(pageTitle(d.body)), symbol: "" }); return L; }
    if (L.length === 1) { open(L[0]); return L; }
    var P = d.createElement("div"); P.id = "jhpx-pick"; P.style.height = d.documentElement.scrollHeight + "px"; var bx = d.body.getBoundingClientRect(), fixed = w.getComputedStyle(d.body).position !== "static";
    L.forEach(function (el) {
      var r = el.getBoundingClientRect(), b = d.createElement("button"); b.type = "button"; b.innerHTML = "<span>Post this one</span>"; b.setAttribute("aria-label", "Post this chart: " + headingOf(el, around(el)));
      b.style.cssText = "left:" + (r.left + (fixed ? -bx.left : w.scrollX)) + "px;top:" + (r.top + (fixed ? -bx.top : w.scrollY)) + "px;width:" + r.width + "px;height:" + r.height + "px";
      b.onclick = function () { unpick(); open(el); }; P.appendChild(b);
    });
    d.body.appendChild(P);
    var B = d.createElement("div"); B.id = "jhpx-bar"; B.innerHTML = "<span>" + (phone() ? "Tap" : "Click") + ' the chart to post</span><button type="button">Cancel</button>'; B.querySelector("button").onclick = unpick; d.body.appendChild(B);
    d.addEventListener("keydown", esckey, true);
    return L;
  }

  /* ---------- the button ---------- */
  function button(cls) {
    var b = d.createElement("button"); b.id = "jhpx-btn"; b.type = "button"; b.title = "Post this chart to X with your view: picture and words ready, you press Post"; b.setAttribute("aria-label", "Post a chart to X"); b.className = cls;
    b.innerHTML = "<span>Post to X</span>"; b.onclick = function (e) { e.preventDefault(); e.stopPropagation(); back = b; unchip(); pick(); };
    ["mousedown", "pointerdown", "touchstart", "dblclick"].forEach(function (t) { b.addEventListener(t, function (e) { e.stopPropagation(); }, { passive: true }); });   // not a drag of the chart
    return b;
  }
  function vis(x) { var r = x && x.getBoundingClientRect(); return !!(r && r.width > 2 && r.height > 2 && r.bottom > 0 && r.right > 0 && r.top < w.innerHeight && w.getComputedStyle(x).visibility !== "hidden"); }
  // chart.html: on the ticker line (beside "Value"), which is always on the chart; with that line hidden, on the chart's corner
  function placeChart() {
    var have = d.getElementById("jhpx-btn"), st = d.getElementById("stage"); if (!st) return;
    var wrap = [].filter.call(d.querySelectorAll(".jhfu-u"), function (x) { return x.querySelector(".jhfu-q,.jhfu-pin") && vis(x.querySelector("button")); })[0];
    if (wrap) { if (have && wrap.contains(have)) return; if (have) have.parentNode.removeChild(have); css(); wrap.insertBefore(button("line"), wrap.firstChild); return; }
    if (have && st.contains(have) && have.className === "on") return; if (have) have.parentNode.removeChild(have); css(); st.appendChild(button("on"));
  }
  // the corner pill stands above the site's own corner buttons
  function stack() {
    var b = d.getElementById("jhpx-btn"); if (!b || b.className !== "float") return; b.style.bottom = "";
    for (var n = 0; n < 6; n++) {
      var a = b.getBoundingClientRect(), top = null;
      ["jhpai-fab", "cmdk-fab", "symbar-fab"].concat([].slice.call(d.querySelectorAll("body>a,body>button,body>div"))).forEach(function (q) {
        var e = typeof q === "string" ? d.getElementById(q) : q; if (!e || e === b || e.id === "jhpx-chip") return;
        var s = w.getComputedStyle(e), r = e.getBoundingClientRect(); if (s.position !== "fixed" || s.display === "none" || s.visibility === "hidden" || s.pointerEvents === "none" || +s.opacity === 0 || r.width < 8 || r.width > 340 || r.height > 90) return;
        if (Math.min(a.right, r.right) - Math.max(a.left, r.left) > 2 && Math.min(a.bottom, r.bottom) - Math.max(a.top, r.top) > 2) top = top == null ? r.top : Math.min(top, r.top);
      });
      if (top == null) break; b.style.bottom = Math.round(w.innerHeight - top + 8) + "px";
    }
  }
  function place() {
    if (CHART) return placeChart();
    if (d.getElementById("jhpx-btn")) return stack();
    if (here("").level === "private" || PAGE === "x-desk.html" || PAGE === "index.html" || PAGE === "404.html") return;
    if (!(rules().pages || {})[PAGE] && !charts().length) return;
    // a page that keeps a place for it in its own header (data-jhpx-home) has it there, never over the newest data (Khalid, 2027-01-01: "it blocks the most current data")
    var home = d.querySelector("[data-jhpx-home]"); css(); if (home) { home.appendChild(button("home")); return; }
    d.body.appendChild(button("float")); stack();
  }
  // a mouse over any chart of a page brings that chart's own button
  var chipFor = null;
  function unchip() { var c = d.getElementById("jhpx-chip"); if (c) c.parentNode.removeChild(c); chipFor = null; }
  function chips() {
    if (CHART || phone() || here("").level === "private" || PAGE === "x-desk.html") return;
    d.addEventListener("mouseover", function (e) {
      var t = e.target; if (!t || !t.closest || d.getElementById("jhpx-pick") || d.getElementById("jhpx")) return; if (t.closest("#jhpx-chip")) return;
      var g = t.closest("svg,canvas"); while (g && g.parentElement && g.parentElement.closest("svg")) g = g.parentElement.closest("svg");
      var h = g && hostOf(g); if (h && h === chipFor) return;
      if (!h || !shown(h) || h.closest("nav,header,button,a,#jh-chrome,.jhnav,.jhr-wrap")) { unchip(); return; }
      unchip(); css(); var r = h.getBoundingClientRect(), c = d.createElement("button"); if (r.width < 300 || r.height < 120 || r.top < -200) return;
      c.id = "jhpx-chip"; c.type = "button"; c.innerHTML = "<span>Post to X</span>"; c.style.cssText = "top:" + Math.max(8, r.top + 6) + "px;left:" + Math.max(8, Math.min(w.innerWidth, r.right) - 112) + "px"; c.setAttribute("aria-label", "Post this chart to X");
      c.onclick = function (ev) { ev.stopPropagation(); var el = h; unchip(); open(el); }; d.body.appendChild(c); chipFor = h;
    });
    w.addEventListener("scroll", unchip, { passive: true, capture: true });
  }
  // x-desk.html's ready charts open with ?post=1: the window comes up by itself once the chart is drawn
  function auto() {
    var at = ""; try { at = w.performance.getEntriesByType("navigation")[0].name; } catch (e) {}                  // the chart rewrites its address early and drops ?post=1
    at = at || w.location.href; if (!/[?&]post=1\b/.test(at)) return; var n = 0, want = /[#&]s=([^&]+)/.exec(at); want = want ? decodeURIComponent(want[1]).toLowerCase() : "";
    var t = setInterval(function () {
      if (++n > 60) return clearInterval(t); if (!charts().length) return;
      if (CHART) { var v = w.jhGetView && w.jhGetView(), o = w.jhChartEvidence && w.jhChartEvidence.observations; if (!v || (want && String(v.symbol).toLowerCase() !== want) || !(w.lastBars || o) || n < 5) return; }
      clearInterval(t); setTimeout(pick, 900);
    }, 500);
  }
  w.JHPostX = { version: "2.0.1", pick: pick, open: open, charts: charts, read: readChart, close: shut, pure: pure };
  function boot() { place(); chips(); auto(); var n = 0, t = setInterval(function () { place(); if (!CHART && ++n > 40) clearInterval(t); }, CHART ? 700 : 1500); }
  if (w.JHPostXRules) ready(); else { var s = d.createElement("script"); s.src = "/jh-post-x-rules.js?v=20261231a"; s.onload = ready; s.onerror = ready; (d.head || d.documentElement).appendChild(s); }
  function ready() { if (d.readyState === "loading") d.addEventListener("DOMContentLoaded", boot); else boot(); }
})(typeof window !== "undefined" ? window : {});
