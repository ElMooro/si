/* jh-reskin-skip */
/* jh-post-x.js 1.0.1 - post a chart to X.
 *
 * Khalid, 2026-12-24 21:49 UTC: "Im thinking a feature of you can view and post charts on x".
 *
 * A "Post to X" button on every page and on the chart. It asks which chart (when there are several), makes a clean picture of it
 * and a caption he can edit, and hands both to X. HE presses Post on X; this file never posts, signs in or calls X's API.
 *   - Phone: the share sheet takes the picture and the caption together; he picks X.
 *   - Desktop and the Windows app: the picture goes on the clipboard and X's own post window opens with the caption; Ctrl+V adds it.
 *   (X's post window takes a caption by address but has no way to take a picture.)
 *
 * Which charts (jh-post-x-rules.js, made by scripts/build_x_post_rules.py; the terms were read on 2026-12-24):
 *   ok       open figures: the source is written on the picture and in the caption
 *   stop     the data's owner does not allow it (FMP, Massive, Yahoo, TradingView, Sharadar, S&P, ICE ...): no picture is made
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

  var pure = { xLength: xLength, intentUrl: intentUrl, worst: worst, ownedIn: ownedIn, leaks: leaks, legs: legs, judgeId: judgeId, judgePage: judgePage, pageName: pageName, tvSymbol: tvSymbol, coinOf: coinOf, captionOf: captionOf, fullTitle: fullTitle, frameOf: frameOf };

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
        var j = worst(ids.map(function (i) { return judgeId(i, rules(), R, w.jhWatchlistRoute); })), name = clean(pk && pk.name) || (w.jhDisplayTicker ? w.jhDisplayTicker(v.symbol) : v.symbol);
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
  var CSS = "#jhpx-btn{all:unset;box-sizing:border-box;cursor:pointer;flex:none;display:inline-flex;align-items:center;gap:6px;height:28px;padding:0 10px;border:1px solid #3a3f4b;border-radius:14px;color:#fff;background:#000;font:600 12px Inter,system-ui,sans-serif;white-space:nowrap}#jhpx-btn:hover,#jhpx-btn:focus-visible{border-color:#fff}#jhpx-btn svg{width:12px;height:12px}#jhpx-btn.float{position:fixed;right:14px;bottom:calc(14px + env(safe-area-inset-bottom));z-index:9000;height:36px;padding:0 14px;border-radius:18px;box-shadow:0 6px 20px rgba(0,0,0,.6)}"
    + "#tfbar #jhpx-btn{height:30px;padding:0 9px;border-radius:4px;border-color:var(--line,#2a2e39);margin:auto 4px}#jhpx-pick{position:absolute;inset:0;z-index:2147483000;pointer-events:none}#jhpx-pick button{all:unset;box-sizing:border-box;position:absolute;pointer-events:auto;cursor:pointer;border:2px solid #fff;border-radius:8px;background:rgba(255,255,255,.05)}#jhpx-pick button:hover,#jhpx-pick button:focus-visible{background:rgba(255,255,255,.16)}#jhpx-pick button span{position:absolute;left:8px;top:8px;background:#fff;color:#000;border-radius:14px;padding:5px 11px;font:600 12.5px Inter,system-ui,sans-serif}"
    + "#jhpx-bar{position:fixed;left:50%;top:14px;transform:translateX(-50%);z-index:2147483001;display:flex;gap:12px;align-items:center;background:#fff;color:#000;border-radius:22px;padding:8px 10px 8px 16px;font:600 13.5px Inter,system-ui,sans-serif;box-shadow:0 10px 30px rgba(0,0,0,.6);width:max-content;max-width:94vw}#jhpx-bar button{all:unset;cursor:pointer;background:#000;color:#fff;border-radius:16px;padding:6px 12px;flex:none}"
    + "#jhpx{position:fixed;inset:0;z-index:2147483002;background:rgba(0,0,0,.78);display:flex;align-items:center;justify-content:center;padding:14px}#jhpx .w{box-sizing:border-box;width:min(760px,100%);max-height:100%;overflow:auto;background:#0b0c0f;border:1px solid #2a2f3a;border-radius:14px;padding:16px 18px 18px;color:#e8ebf1;font:14px/1.5 Inter,system-ui,sans-serif;text-align:left}#jhpx .h{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px}#jhpx .h b{font-size:16px}#jhpx .h button{all:unset;cursor:pointer;padding:4px 10px;font-size:20px;line-height:1;color:#a9adb7}"
    + "#jhpx img{display:block;width:100%;border:1px solid #23262f;border-radius:8px;background:#000}#jhpx label.f{display:block;margin:12px 0 4px;color:#a9adb7;font-size:12.5px}#jhpx input[type=text],#jhpx textarea{box-sizing:border-box;width:100%;background:#000;color:#fff;border:1px solid #2a2f3a;border-radius:8px;padding:9px 11px;font:14px/1.45 Inter,system-ui,sans-serif}#jhpx textarea{min-height:104px;resize:vertical}#jhpx .n{display:flex;justify-content:space-between;gap:10px;color:#8a91a0;font-size:12.5px;margin-top:4px}#jhpx .n .over{color:#ff9458;font-weight:700}"
    + "#jhpx .m{margin:12px 0 0;padding:10px 12px;border-radius:8px;border:1px solid #2a2f3a;background:#11141a}#jhpx .m.warn{border-color:#7a4425;background:#1a110a}#jhpx .c{display:flex;gap:9px;align-items:flex-start;margin:8px 0 0;cursor:pointer}#jhpx .c input{margin-top:4px;flex:none}#jhpx .a{display:flex;flex-wrap:wrap;gap:8px;margin-top:14px}#jhpx .a button{all:unset;box-sizing:border-box;cursor:pointer;padding:10px 16px;border-radius:20px;border:1px solid #3a3f4b;font-weight:600;color:#e8ebf1}#jhpx .a button.p{background:#fff;color:#000;border-color:#fff}#jhpx .a button[disabled]{opacity:.4;cursor:not-allowed}#jhpx .a button:focus-visible{outline:2px solid #4da3ff;outline-offset:2px}"
    + "@media(max-width:560px){#jhpx{padding:0;align-items:flex-end}#jhpx .w{border-radius:14px 14px 0 0;max-height:94vh;padding:14px 14px calc(16px + env(safe-area-inset-bottom))}#jhpx .a button{flex:1 1 100%;text-align:center}#jhpx-btn .l{display:none}#jhpx-btn.float .l{display:inline}}";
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

  function refuse(info) {
    var j = info.judge, sym = info.main && (info.symbol || ""), tv = info.main ? tvSymbol(sym) : "", coin = info.main ? coinOf(sym) : "", price = info.main && j.why.indexOf("market prices") >= 0;
    var why = price ? "This chart draws market prices from sources that let you look at them but not publish them." : "This chart can't go into a public post: " + j.why.join("; ") + ".";
    var html = '<p style="margin:0 0 8px">' + esc(why) + "</p>";
    if (price) html += '<p style="margin:0">TradingView lets its own chart pictures be posted. Open ' + esc(tv || "the ticker") + " there, press the camera, and share it to X.</p>";
    if (coin) html += '<p style="margin:8px 0 0">Coin Metrics\' daily ' + esc(coin.toUpperCase()) + " price is free to show, so the chart here can use that line instead.</p>";
    html += '<div class="a">' + (coin ? '<button type="button" class="p" data-coin>Use that price line</button>' : "") + (price ? '<button type="button" ' + (coin ? "" : 'class="p" ') + "data-tv>Open on TradingView</button>" : "") + '<button type="button" data-x>Close</button></div>';
    var x = win(html, "This one can't be posted"), b;
    if ((b = x.querySelector("[data-tv]"))) b.onclick = function () { w.open("https://www.tradingview.com/chart/" + (tv ? "?symbol=" + encodeURIComponent(tv) : ""), "_blank", "noopener"); shut(); };
    if ((b = x.querySelector("[data-coin]"))) b.onclick = function () { shut(); if (w.jhGoSymbol) w.jhGoSymbol("lib:coinmetrics/" + coin + ".PriceUSD"); };
    (x.querySelector(".a button") || x).focus();
    return x;
  }

  function open(el) {
    back = d.activeElement;
    return readChart(el).then(function (info) {
      var j = info.judge;
      if (j.level === "stop" || j.level === "private") return refuse(info);
      var notes = CHART && w.jhDrawCore ? w.jhDrawCore.drawings().length : 0, bg = ground(el), who = me();
      var S = { title: info.title, drawings: true, blob: null, canvas: null, looked: j.level === "ok" };
      var credit = j.credits.join("; ");
      var x = win('<img alt="The picture that will go into the post"><label class="f" for="jhpx-t">Title on the picture</label><input type="text" id="jhpx-t" maxlength="110"><label class="f" for="jhpx-c">Caption</label><textarea id="jhpx-c"></textarea><div class="n"><span data-w></span><span data-n></span></div>'
        + (notes ? '<label class="c"><input type="checkbox" data-d checked><span>Keep my drawings and notes in the picture</span></label>' : "")
        + (j.level === "check" ? '<div class="m warn">I can\'t confirm that this chart\'s data may be published: ' + esc(j.why.join("; ")) + '.<label class="c"><input type="checkbox" data-k><span>I looked at where this data comes from and it may be shown in public</span></label></div>' : "")
        + '<div class="m" data-how></div><div class="a"></div>', "Post to X");
      var img = x.querySelector("img"), T = x.querySelector("#jhpx-t"), C = x.querySelector("#jhpx-c"), A = x.querySelector(".a"), how = x.querySelector("[data-how]"), touched = false;
      T.value = S.title; C.value = captionOf(S.title, j.credits);
      var files = function () { return [new w.File([S.blob], "chart.png", { type: "image/png" })]; };
      var canShare = phone() && !!(w.navigator.canShare && w.navigator.share);
      how.textContent = canShare ? "Pick X in the list that opens. The picture and caption go with it, and you press Post there."
        : phone() ? "X opens with your caption. Hold your finger on the text there, choose Paste to add the picture, then press Post."
        : "X opens with your caption. Press Ctrl+V there to add the picture, then press Post.";
      A.innerHTML = (canShare ? '<button type="button" class="p" data-share>Share to X</button>' : '<button type="button" class="p" data-go>Copy picture and open X</button>') + '<button type="button" data-copy>Copy caption</button><button type="button" data-save>Save picture</button>';
      function state() {
        var n = xLength(C.value), bad = leaks(C.value + " \n " + T.value, who), own = ownedIn(C.value + " " + T.value), W = x.querySelector("[data-w]"), N = x.querySelector("[data-n]");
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
      C.oninput = function () { touched = true; state(); };
      var k = x.querySelector("[data-k]"), dr = x.querySelector("[data-d]"); if (k) k.onchange = function () { S.looked = k.checked; state(); };
      if (dr) dr.onchange = function () { S.drawings = dr.checked; draw(true); };
      function copyText() { return w.navigator.clipboard ? w.navigator.clipboard.writeText(C.value) : Promise.reject(Error("no clipboard")); }
      A.onclick = function (e) {
        var b = e.target.closest("button"); if (!b || b.disabled) return;
        if (b.hasAttribute("data-copy")) { copyText().then(function () { b.textContent = "Caption copied"; }, function () { C.focus(); C.select(); }); return; }
        if (b.hasAttribute("data-save")) { var a = d.createElement("a"); a.href = S.url; a.download = (T.value.replace(/[^A-Za-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 60) || "chart") + ".png"; a.click(); return; }
        if (b.hasAttribute("data-share")) {
          copyText().catch(function () {});                                     // some versions of X drop the words: they are on the clipboard too
          w.navigator.share({ files: files(), text: C.value }).catch(function (er) { if (er && er.name !== "AbortError") { how.textContent = "This phone would not share the picture. Save it, then add it in X."; } });
          return;
        }
        var go = function () { w.open(intentUrl(C.value), "_blank", "noopener"); };
        if (!(w.navigator.clipboard && w.ClipboardItem)) { how.textContent = "This browser can't copy pictures. Save it, then add it in X."; return; }
        w.navigator.clipboard.write([new w.ClipboardItem({ "image/png": S.blob })]).then(function () { how.textContent = "Picture copied. In X, " + (phone() ? "hold your finger on the text and choose Paste" : "press Ctrl+V") + " to add it, then press Post."; go(); }, function () { how.textContent = "The picture could not be copied. Save it, then add it in X."; });
      };
      state(); C.focus(); return draw(true).then(function () { return x; });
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
    if (!L.length) { say("There's no chart on this page yet. If it's still loading, try again in a moment."); return L; }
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
  function button(float) {
    var b = d.createElement("button"); b.id = "jhpx-btn"; b.type = "button"; b.title = "Post a chart to X: picture and caption ready, you press Post"; b.setAttribute("aria-label", "Post a chart to X"); if (float) b.className = "float";
    b.innerHTML = MARK + '<span class="l">Post</span>'; b.onclick = function (e) { e.stopPropagation(); back = b; pick(); }; return b;
  }
  function place() {
    var have = d.getElementById("jhpx-btn");
    if (CHART) {
      var bar = d.getElementById("tfbar"); if (!bar || (have && bar.contains(have))) return;
      var after = d.getElementById("btn-khalid") || d.getElementById("btn-vip") || d.getElementById("btn-ind"); css(); var b = button(false); b.querySelector(".l").textContent = "";
      if (after && after.parentNode === bar) bar.insertBefore(b, after.nextSibling); else bar.appendChild(b); return;
    }
    if (have || here("").level === "private" || PAGE === "x-desk.html" || PAGE === "chart-pro.html") return;
    var top = d.getElementById("jh-chrome"), seen = top && top.getBoundingClientRect().height > 0 && w.getComputedStyle(top).visibility !== "hidden";
    if (!charts().length) return;                                               // no chart, no button; looked at again below
    css(); if (seen) { var cc = top.querySelector(".jhc-clock"); top.insertBefore(button(false), cc || null); } else d.body.appendChild(button(true));
  }
  // a badge pinned to the corner ("data 9 h old") can lie on the button: the button steps to its left
  function uncover() {
    var b = d.getElementById("jhpx-btn"); if (!b || CHART || b.className === "float") return;
    var r = b.getBoundingClientRect(), e = r.width && d.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
    if (!e || b.contains(e) || e.contains(b) || e.closest("#jhpx,#jhpx-pick,#jhpx-bar,#jhnav-drawer,.jhnav-drawer")) return;
    var by = r.right - e.getBoundingClientRect().left + 8; if (by > 0 && by < 260) b.style.marginRight = (parseFloat(b.style.marginRight) || 0) + by + "px";
  }
  w.JHPostX = { version: "1.0.1", pick: pick, open: open, charts: charts, read: readChart, close: shut, pure: pure };
  function boot() { place(); var n = 0, t = setInterval(function () { place(); uncover(); if (!CHART && ++n > 40) clearInterval(t); }, 1500); }
  if (w.JHPostXRules) ready(); else { var s = d.createElement("script"); s.src = "/jh-post-x-rules.js?v=20261224a"; s.onload = ready; s.onerror = ready; (d.head || d.documentElement).appendChild(s); }
  function ready() { if (d.readyState === "loading") d.addEventListener("DOMContentLoaded", boot); else boot(); }
})(typeof window !== "undefined" ? window : {});
