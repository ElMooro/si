/* jh-reskin-skip */
/* jh-color-tags 1.0.1 — colour tags on anything (Khalid 2026-12-21: "In Economic calendar i should be able to color tag
 * anyone i want also i should be able to see all the tickers and data based on color tag. For ex: i should have a
 * watchlist that have everything i tagged red").
 *
 * One store for every page: the chart watchlist document ("jh-tvwl-v1", or "jh-tvwl-v1:<account id>" when signed in),
 * the same document jh-tv-watchlist.js keeps and saves to the JustHodl account as "chart-watchlist".
 *   D.flags[symbol] = colour      tickers: the chart watchlist's own colour flags, so "Red list" there IS the red watchlist
 *   D.ctags[key]   = { c, at, k, s, l, n }   the dated log of every tag: k "t" ticker or "e" calendar release,
 *                  s symbol (a release's chart series), l label, n country, c "" = removed (kept so a second device
 *                  cannot bring a removed tag back). Two copies merge tag by tag, newest wins.
 * Tagging a release also tags the series it charts (CPI -> FRED:CPIAUCSL), so the colour's watchlist shows its data.
 * On chart.html the watchlist module does the writing (JHTvWatchlist.colorTag); elsewhere this file writes the
 * document itself and, when signed in, saves it to the account (only tags are taken from this page).
 */
(function (root) {
  "use strict";
  if (root.JHColorTags) return;
  var doc = root.document;
  var KEY = "jh-tvwl-v1";
  var COLORS = [["red", "#f23645"], ["blue", "#2962ff"], ["green", "#089981"], ["orange", "#ff9800"], ["purple", "#9c27b0"], ["cyan", "#00bcd4"], ["pink", "#e91e63"]];
  var HEX = {}; COLORS.forEach(function (c) { HEX[c[0]] = c[1]; });
  var MONTHS = "jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec";
  var PERIOD = new RegExp("\\((?:(?:" + MONTHS + ")[a-z]*\\.?(?:\\s*[\\/\\-]?\\s*\\d{2,4})?|q[1-4](?:\\s*\\d{2,4})?|h[12]|\\d{4})\\)", "gi");
  var SPX = { "SPY": 1, "^GSPC": 1, "SPX": 1, "SP:SPX": 1, "TVC:SPX": 1, "CBOE:SPX": 1, "INDEX:SPX": 1, "ES1!": 1, "CME_MINI:ES1!": 1, "FRED:SP500": 1, "VOO": 1, "IVV": 1 };

  // ------------------------------------------------------------------ pure helpers (tested in tests/color-tags.test.js)
  function isColor(c) { return Object.prototype.hasOwnProperty.call(HEX, c); }
  function normTitle(t) { return String(t == null ? "" : t).replace(PERIOD, " ").toLowerCase().replace(/\s+/g, " ").trim(); }
  function eventKey(country, title) { return "e:" + String(country || "").trim().toUpperCase() + "|" + normTitle(title); }
  function tickerKey(sym) { return "t:" + String(sym || "").trim(); }
  function isSpx(sym) { return !!SPX[String(sym || "").toUpperCase()]; }
  // S&P 500 first, then the leaders (best change today) first, symbols with no reading last
  function leadersFirst(rows, chgOf) {
    return rows.slice().sort(function (a, b) {
      var sa = isSpx(a) ? 1 : 0, sb = isSpx(b) ? 1 : 0;
      if (sa !== sb) return sb - sa;
      var x = chgOf(a), y = chgOf(b), nx = typeof x === "number" && isFinite(x), ny = typeof y === "number" && isFinite(y);
      if (nx !== ny) return nx ? -1 : 1;
      if (nx && x !== y) return y - x;
      return String(a).localeCompare(String(b));
    });
  }
  function mergeTags(a, b) {
    var out = {};
    [a || {}, b || {}].forEach(function (src) {
      Object.keys(src).forEach(function (k) {
        var t = src[k];
        if (!t || typeof t !== "object" || (t.c && !isColor(t.c))) return;
        if (!out[k] || (+t.at || 0) > (+out[k].at || 0)) out[k] = t;
      });
    });
    return out;
  }
  // Ticker tags set the chart watchlist's colour flags; a removed tag clears the flag only if it still has that colour
  // or no newer colour was set from the watchlist itself.
  function applyTickerTags(flags, ctags) {
    flags = flags || {};
    Object.keys(ctags || {}).forEach(function (k) {
      var t = ctags[k];
      if (!t || t.k !== "t" || !t.s) return;
      if (t.c) flags[t.s] = t.c; else if (Object.prototype.hasOwnProperty.call(flags, t.s) && (!t.was || flags[t.s] === t.was)) delete flags[t.s];
    });
    return flags;
  }
  function mergeNotes(a, b) {
    var out = {}, keys = {};
    [a || {}, b || {}].forEach(function (src) { Object.keys(src).forEach(function (k) { keys[k] = 1; }); });
    Object.keys(keys).forEach(function (k) {
      var by = {};
      ((a || {})[k] || []).concat(((b || {})[k]) || []).forEach(function (n) { if (n && n.id && (!by[n.id] || (n.u || 0) > (by[n.id].u || 0))) by[n.id] = n; });
      out[k] = Object.keys(by).map(function (id) { return by[id]; });
    });
    return out;
  }
  // Two copies of the watchlist document: the newer one is the base (as the chart already does); tags and notes are
  // joined item by item from both, and the ticker tags are written back into the base's flags.
  // preferA: the caller's copy wins ties (the chart's open copy).
  function mergeDocs(a, b, opts) {
    opts = opts || {};
    if (!a || a.v !== 1) return b && b.v === 1 ? b : a;
    if (!b || b.v !== 1) return a;
    var ua = +a.updated || 0, ub = +b.updated || 0;
    var base = opts.base === "b" ? b : opts.base === "a" ? a : (ub > ua ? b : a);
    var out = JSON.parse(JSON.stringify(base));
    out.ctags = mergeTags(a.ctags, b.ctags);
    out.notes = mergeNotes(a.notes, b.notes);
    out.flags = applyTickerTags(out.flags || {}, out.ctags);
    out.updated = Math.max(ua, ub);
    return out;
  }
  function blankDoc() { return { v: 1, lists: {}, order: [], active: null, recent: [], flags: {}, ctags: {}, notes: {}, alias: {}, stars: [], seeded: false, updated: 0 }; }
  // A tag change on a document (used by both writers): returns the new document.
  function tagDoc(D, item, color, now) {
    D = D && D.v === 1 ? D : blankDoc();
    if (!D.flags || typeof D.flags !== "object") D.flags = {};
    if (!D.ctags || typeof D.ctags !== "object") D.ctags = {};
    color = color && isColor(color) ? color : "";
    now = now || Date.now();
    var sym = String(item && (item.sym || item.s) || "").trim();
    if (item && item.k === "e") {
      var ek = eventKey(item.country, item.title), old = D.ctags[ek];
      D.ctags[ek] = { c: color, at: now, k: "e", s: sym, l: String(item.title || "").slice(0, 140), n: String(item.country || "").slice(0, 40) };
      // the release's series joins (or leaves) the same colour's watchlist
      if (sym) {
        var was = D.flags[sym] || "";
        if (color) { D.flags[sym] = color; D.ctags[tickerKey(sym)] = { c: color, at: now, k: "t", s: sym, l: String(item.what || item.title || "").slice(0, 140), via: ek }; }
        else if (old && old.c && was === old.c) { delete D.flags[sym]; D.ctags[tickerKey(sym)] = { c: "", at: now, k: "t", s: sym, was: old.c, via: ek }; }
      }
    } else if (sym) {
      var prev = D.flags[sym] || "";
      if (color) D.flags[sym] = color; else delete D.flags[sym];
      D.ctags[tickerKey(sym)] = { c: color, at: now, k: "t", s: sym, l: String(item.label || "").slice(0, 140), was: color ? undefined : prev || undefined };
    }
    D.updated = now;
    return D;
  }
  function eventColor(D, country, title) { var t = D && D.ctags && D.ctags[eventKey(country, title)]; return t && t.c ? t.c : ""; }
  function tickerColor(D, sym) { return D && D.flags && sym && D.flags[sym] && isColor(D.flags[sym]) ? D.flags[sym] : ""; }
  function byColor(D, c) {
    var tickers = [], events = [];
    Object.keys((D && D.flags) || {}).forEach(function (s) { if (D.flags[s] === c) tickers.push(s); });
    Object.keys((D && D.ctags) || {}).forEach(function (k) { var t = D.ctags[k]; if (t && t.k === "e" && t.c === c) events.push({ key: k, title: t.l, country: t.n, sym: t.s }); });
    events.sort(function (a, b) { return (a.country === "US" ? 0 : 1) - (b.country === "US" ? 0 : 1) || String(a.title).localeCompare(String(b.title)); });
    return { tickers: tickers, events: events };
  }
  function counts(D) {
    var out = {}; COLORS.forEach(function (c) { var x = byColor(D, c[0]); out[c[0]] = { tickers: x.tickers.length, events: x.events.length, total: x.tickers.length + x.events.length }; });
    return out;
  }
  var pure = { COLORS: COLORS, HEX: HEX, isColor: isColor, normTitle: normTitle, eventKey: eventKey, tickerKey: tickerKey, isSpx: isSpx, leadersFirst: leadersFirst,
    mergeTags: mergeTags, mergeNotes: mergeNotes, mergeDocs: mergeDocs, applyTickerTags: applyTickerTags, tagDoc: tagDoc, blankDoc: blankDoc,
    eventColor: eventColor, tickerColor: tickerColor, byColor: byColor, counts: counts };
  if (!doc) { root.JHColorTags = pure; if (typeof module !== "undefined" && module.exports) module.exports = pure; return; }

  // ------------------------------------------------------------------ the browser store
  var listeners = [];
  function fire() { listeners.forEach(function (cb) { try { cb(); } catch (e) {} }); try { root.dispatchEvent(new CustomEvent("jh-color-tags-changed")); } catch (e) {} }
  // the signed-in account, read from the site's Supabase session (the same id the watchlist keys its copy with)
  function session() {
    try {
      for (var i = 0; i < root.localStorage.length; i++) {
        var k = root.localStorage.key(i);
        if (!/^sb-[a-z0-9]+-auth-token$/.test(k)) continue;
        var s = JSON.parse(root.localStorage.getItem(k) || "null");
        var u = s && (s.user || (s.currentSession && s.currentSession.user));
        if (u && u.id) return { uid: u.id };
      }
    } catch (e) {}
    return null;
  }
  function storeKey() { var s = session(); return s ? KEY + ":" + s.uid : KEY; }
  // the chart's watchlist module, in this page or in the chart page this one is embedded in (the chart's side rail)
  function wl() {
    var w = root.JHTvWatchlist;
    if (!(w && w.colorTag)) { try { if (root.top !== root && root.top.JHTvWatchlist && root.top.JHTvWatchlist.colorTag) w = root.top.JHTvWatchlist; } catch (e) {} }
    return w && w.colorTag && w._data ? w : null;
  }
  function readLocal() { try { var d = JSON.parse(root.localStorage.getItem(storeKey()) || "null"); return d && d.v === 1 ? d : null; } catch (e) { return null; } }
  function current() { var w = wl(); return w ? w._data() : (readLocal() || blankDoc()); }
  function writeLocal(D) {
    try { root.localStorage.setItem(storeKey(), JSON.stringify(D)); } catch (e) { return false; }
    return true;
  }
  // ---- account (only when this browser holds a signed-in session)
  var acct = null;
  function account() {
    if (acct) return acct;
    if (!session()) return Promise.resolve(null);
    acct = new Promise(function (res) {
      function ready() { var A = root.JHAccountSync; if (!A) { res(null); return; } A.boot().then(function () { res(A.user() ? A : null); }, function () { res(null); }); }
      if (root.JHAccountSync) { ready(); return; }
      var s = doc.createElement("script"); s.src = "/jh-account-sync.js?v=20261006-as1"; s.async = true;
      s.onload = ready; s.onerror = function () { res(null); };
      (doc.head || doc.documentElement).appendChild(s);
      setTimeout(function () { res(root.JHAccountSync && root.JHAccountSync.user() ? root.JHAccountSync : null); }, 15000);
    });
    return acct;
  }
  var status = { cloud: "local", at: 0 };
  // The account's copy is the base here (this page never edits lists), unless this browser's chart copy is newer.
  function joinCloud(local, cloud) {
    if (!cloud || cloud.v !== 1) return local;
    if (!local) return cloud;
    var base = local.seeded && (+local.updated || 0) > (+cloud.updated || 0) ? "a" : "b";
    return mergeDocs(local, cloud, { base: base });
  }
  function pull() {
    if (wl()) return Promise.resolve(false);   // on the chart the watchlist module owns the account copy
    return account().then(function (A) {
      if (!A) return false;
      return A.get("chart-watchlist").then(function (r) {
        var cloud = r && r.doc && r.doc.v === 1 ? r.doc : null, local = readLocal();
        if (!cloud) return false;
        var next = joinCloud(local, cloud);
        if (JSON.stringify(next) !== JSON.stringify(local)) { writeLocal(next); fire(); }
        status = { cloud: "synced", at: Date.now() };
        return true;
      });
    }).catch(function () { status = { cloud: "error", at: Date.now() }; return false; });
  }
  var pushT = 0;
  function pushSoon() {
    clearTimeout(pushT);
    pushT = setTimeout(function () {
      account().then(function (A) {
        if (!A) return;
        // join the newest account copy first so lists edited on another device are never replaced from here
        return A.get("chart-watchlist").then(function (r) {
          var cloud = r && r.doc && r.doc.v === 1 ? r.doc : null, next = joinCloud(readLocal(), cloud);
          if (!next) return;
          writeLocal(next);
          return A.put("chart-watchlist", next, next.updated || Date.now()).then(function () { status = { cloud: "saved", at: Date.now() }; fire(); });
        });
      }).catch(function () { status = { cloud: "error", at: Date.now() }; fire(); });
    }, 900);
  }
  function set(item, color) {
    var w = wl();
    if (w) { w.colorTag(function (D) { tagDoc(D, item, color); }); fire(); return true; }
    var D = tagDoc(readLocal() || blankDoc(), item, color);
    if (!writeLocal(D)) return false;
    fire(); pushSoon();
    return true;
  }
  function snapshot() {
    var D = current(), ev = {}, tk = {};
    Object.keys(D.ctags || {}).forEach(function (k) { var t = D.ctags[k]; if (t && t.k === "e" && t.c) ev[k] = t.c; });
    Object.keys(D.flags || {}).forEach(function (s) { if (isColor(D.flags[s])) tk[s] = D.flags[s]; });
    return { colors: COLORS, events: ev, tickers: tk, counts: counts(D), lists: COLORS.map(function (c) { var x = byColor(D, c[0]); return { color: c[0], hex: c[1], tickers: x.tickers, events: x.events }; }) };
  }
  // On the chart page: open that colour's list in the watchlist panel
  function openList(c) {
    if (!isColor(c)) return false;
    var w = wl();
    if (w && w.open) { w.open("flag:" + c); if (w.show) w.show(); return true; }
    root.location.href = "/chart.html#wl=flag:" + c;
    return true;
  }
  // ------------------------------------------------------------------ the colour picker
  var pop = null;
  function closePicker() { if (pop) { pop.remove(); pop = null; } }
  // the dots and the picker share one style sheet, put in at once so a page's tag dots show before any picker opens
  function ensureCss() {
    if (!doc.getElementById("jh-ctag-css")) {
      var st = doc.createElement("style"); st.id = "jh-ctag-css";
      st.textContent = ".jh-ctag-pop{position:fixed;z-index:2147483000;background:#131722;border:1px solid #2a2e39;border-radius:8px;padding:8px 10px;box-shadow:0 8px 28px rgba(0,0,0,.55);font:12px -apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;color:#d1d4dc;max-width:280px}" +
        ".jh-ctag-pop .h{color:#9aa3b5;font-size:11px;margin:0 0 7px;line-height:1.35}.jh-ctag-pop .r{display:flex;gap:8px;flex-wrap:wrap;align-items:center}" +
        ".jh-ctag-pop button{width:26px;height:26px;border-radius:50%;border:2px solid transparent;cursor:pointer;padding:0}.jh-ctag-pop button.on,.jh-ctag-pop button:hover{border-color:#fff}" +
        ".jh-ctag-pop button.x{width:auto;border-radius:5px;background:#2a2e39;color:#d1d4dc;padding:0 9px;height:26px;font-size:11px;border:1px solid #363a45}" +
        ".jh-ctag{display:inline-block;width:12px;height:12px;border-radius:50%;border:1.5px dashed #5d6577;cursor:pointer;vertical-align:middle;flex:0 0 12px;box-sizing:border-box}" +
        ".jh-ctag.set{border:0}.jh-ctag:hover{border-color:#d1d4dc}";
      (doc.head || doc.documentElement).appendChild(st);
    }
  }
  ensureCss();
  function picker(anchor, cur, onPick, title) {
    closePicker(); ensureCss();
    pop = doc.createElement("div"); pop.className = "jh-ctag-pop"; pop.setAttribute("role", "dialog");
    pop.innerHTML = (title ? '<div class="h">' + String(title).replace(/[<>&]/g, function (c) { return { "<": "&lt;", ">": "&gt;", "&": "&amp;" }[c]; }) + "</div>" : "") +
      '<div class="r">' + COLORS.map(function (c) { return '<button type="button" data-c="' + c[0] + '" class="' + (cur === c[0] ? "on" : "") + '" style="background:' + c[1] + '" title="' + c[0].charAt(0).toUpperCase() + c[0].slice(1) + '" aria-label="Tag ' + c[0] + '"></button>'; }).join("") +
      (cur ? '<button type="button" class="x" data-c="">Remove tag</button>' : "") + "</div>";
    doc.body.appendChild(pop);
    var r = anchor.getBoundingClientRect(), w = pop.offsetWidth, h = pop.offsetHeight;
    var x = Math.min(Math.max(6, r.left - 8), root.innerWidth - w - 6), y = r.bottom + 6;
    if (y + h > root.innerHeight - 6) y = Math.max(6, r.top - h - 6);
    pop.style.left = x + "px"; pop.style.top = y + "px";
    pop.addEventListener("click", function (ev) {
      var b = ev.target.closest("button[data-c]"); if (!b) return;
      ev.preventDefault(); ev.stopPropagation();
      var c = b.getAttribute("data-c"); closePicker(); onPick(c);
    });
  }
  doc.addEventListener("mousedown", function (ev) { if (pop && !pop.contains(ev.target)) closePicker(); }, true);
  doc.addEventListener("keydown", function (ev) { if (ev.key === "Escape") closePicker(); });
  // tags made in another tab or frame of this site
  root.addEventListener("storage", function (e) { if (e.key && e.key.indexOf(KEY) === 0) fire(); });
  root.addEventListener("jh-tvwl-changed", fire);
  doc.addEventListener("visibilitychange", function () { if (!doc.hidden) pull(); });
  var api = Object.assign({}, pure, {
    version: "1.0.1",
    get: current, set: set, snapshot: snapshot, openList: openList, picker: picker, closePicker: closePicker,
    pull: pull, status: function () { return status; },
    onChange: function (cb) { listeners.push(cb); },
    colorOfEvent: function (country, title) { return eventColor(current(), country, title); },
    colorOfTicker: function (sym) { return tickerColor(current(), sym); },
    list: function (c) { return byColor(current(), c); }
  });
  root.JHColorTags = api;
  setTimeout(pull, 0);
})(typeof window !== "undefined" ? window : globalThis);
