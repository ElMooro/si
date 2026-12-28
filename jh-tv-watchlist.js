/* jh-reskin-skip */
/* jh-tv-watchlist — TradingView-style watchlist for chart.html.
 * Lists, sections (###NAME), colour flags + flagged lists, sortable columns, multi-select, drag & drop,
 * context menus, keyboard navigation, import/export (TradingView .txt format), details panel.
 * Storage: localStorage "jh-tvwl-v1" (seeded once from the chart's existing lists, Chart Pro lists and the
 * 492 TradingView lists in /data/tv-watchlists.json). Quotes: PROXY /quote?ids= (same endpoint Chart Pro uses).
 */
(function (root) {
  "use strict";
  if (root.JHTvWatchlist) return;
  var doc = root.document;
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev";
  // TradingView-style details card lives in its own file; loaded once, the panel re-renders when it arrives
  if (!root.JHTvDetails && doc && doc.head) {
    var tvd = doc.createElement("script"); tvd.src = "/jh-tv-details.js?v=20261006e"; tvd.async = true;
    tvd.onload = function () { try { if (det) { det._sig = null; renderDetails(); } } catch (e) {} };
    doc.head.appendChild(tvd);
  }
  // colour tags on calendar releases and any ticker (jh-color-tags.js, Khalid 2026-12-21): the same document as the flags
  if (!root.JHColorTags && doc && doc.head) {
    var ctg = doc.createElement("script"); ctg.src = "/jh-color-tags.js?v=20261221"; ctg.async = true; doc.head.appendChild(ctg);
  }
  // extra details sections + joined ETF flow history (jh-tv-signals.js); the flow strip waits for it (max 6 s)
  var sigReady = new Promise(function (res) {
    if (root.JHTvSignals) { res(root.JHTvSignals); return; }
    if (!doc || !doc.head) { res(null); return; }
    var sg = doc.createElement("script"); sg.src = "/jh-tv-signals.js?v=20261214l"; sg.async = true;
    sg.onload = function () { res(root.JHTvSignals || null); }; sg.onerror = function () { res(null); };
    doc.head.appendChild(sg); setTimeout(function () { res(root.JHTvSignals || null); }, 6000);
  });
  var KEY = "jh-tvwl-v1";
  var FLAGS = [["red", "#f23645"], ["blue", "#2962ff"], ["green", "#089981"], ["orange", "#ff9800"], ["purple", "#9c27b0"], ["cyan", "#00bcd4"], ["pink", "#e91e63"]];
  var FLAG_HEX = {}; FLAGS.forEach(function (f) { FLAG_HEX[f[0]] = f[1]; });
  var COLS = [
    ["last", "Last", true], ["chg", "Chg", true], ["chgp", "Chg%", true],
    ["m1", "1M%", false], ["m3", "3M%", false], ["y1", "1Y%", false], ["date", "Date", false], ["spark", "Spark", false],
    ["ma", "MAs", false], ["ins", "Insiders", false], ["flow", "Ind 1W", false], ["er", "Earnings", false],
    ["vol", "Vol", true], ["rvol", "Rel vol", false], ["rng", "Range", false], ["ext", "Ext hrs", false]
  ];

  // ------------------------------------------------------------------ helpers
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function uid() { return "l" + Date.now().toString(36) + Math.random().toString(36).slice(2, 7); }
  function isSec(s) { return typeof s === "string" && s.indexOf("###") === 0; }
  function secName(s) { return String(s).slice(3); }
  var EXCH = /^(NASDAQ|NYSE|AMEX|ARCA|BATS|CBOE|TVC|INDEX|FX|FX_IDC|OANDA|FOREXCOM|FXCM|COINBASE|BINANCE|BITSTAMP|KRAKEN|CRYPTOCAP|CME|CME_MINI|COMEX|NYMEX|CBOT|ICE|ICEUS|ICEEUR|EUREX|LSE|TSX|ECONOMICS|FRED|USI|DJ|SP|FTSE|SGX|SSE|SZSE|HKEX|TSE|ASX|NSE|BSE|XETR|EURONEXT|SWB|BYBIT|OKX|GLASSNODE|INTOTHEBLOCK|COT|COT3|QUANDL|OTC|1-TVC)$/;
  function short(id) {
    id = String(id || "");
    var i = id.indexOf(":"); if (i < 0) return id;
    var p = id.slice(0, i), rest = id.slice(i + 1);
    if (EXCH.test(p) || /^[a-z0-9-]+$/.test(p) || p === "X" || p === "C") return rest;
    return id;
  }
  function norm(id) { return String(id || "").trim(); }
  function sameId(a, b) { return String(a).toUpperCase() === String(b).toUpperCase(); }
  function fmt(v, d) {
    if (v == null || isNaN(v)) return "—";
    var a = Math.abs(v);
    if (d == null) d = a >= 1000 ? 2 : a >= 1 ? 2 : a >= 0.01 ? 4 : 6;
    if (a >= 1e9) return (v / 1e9).toFixed(2) + "B";
    if (a >= 1e6 && a < 1e9) return (v / 1e6).toFixed(2) + "M";
    return Number(v).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function pct(v) { return v == null || isNaN(v) ? "—" : (v > 0 ? "+" : "") + Number(v).toFixed(2) + "%"; }
  function sgn(v) { return v == null || isNaN(v) || v === 0 ? "" : v > 0 ? "up" : "dn"; }
  function hashC(s) { var h = 0; s = String(s); for (var i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0; return ["#2962ff", "#089981", "#f23645", "#ff9800", "#9c27b0", "#00bcd4", "#e91e63", "#4caf50", "#795548", "#607d8b"][Math.abs(h) % 10]; }
  function getJSON(u) { return root.fetch(u).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
  function toast(m) {
    var t = doc.getElementById("jhwl-toast");
    if (!t) { t = doc.createElement("div"); t.id = "jhwl-toast"; t.setAttribute("role", "status"); doc.body.appendChild(t); }
    t.textContent = m; t.className = "on"; clearTimeout(t._t); t._t = setTimeout(function () { t.className = ""; }, 2200);
  }
  function download(name, text) {
    var a = doc.createElement("a"); a.href = URL.createObjectURL(new Blob([text], { type: "text/plain" })); a.download = name; doc.body.appendChild(a); a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 800);
  }

  // ------------------------------------------------------------------ store
  var D = null;
  function blank() {
    return { v: 1, lists: {}, order: [], active: null, recent: [], flags: {}, cols: COLS.reduce(function (o, c) { o[c[0]] = c[2]; return o; }, {}), sort: { col: null, dir: 0 }, collapsed: {}, details: true, detH: 230, desc: false, seeded: false, alias: {}, stars: [], notes: {}, alertCfg: { on: true, cross: true, ins: true, flow: true, flowPct: 1, flowUsd: 500 }, updated: 0 };
  }
  // account-scoped cache: the signed-in account keeps its own copy in this browser; signed out uses the device copy
  var acctUid = null, applying = false, pushT = 0;
  function storeKey() { return acctUid ? KEY + ":" + acctUid : KEY; }
  function fill(x) {
    if (!x || x.v !== 1 || typeof x.lists !== "object") x = blank();
    var b = blank(); Object.keys(b).forEach(function (k) { if (x[k] === undefined) x[k] = b[k]; });
    return x;
  }
  // ---- colour tag log (D.ctags): every flag change is dated so two devices merge tag by tag (newest wins), the same way
  // jh-color-tags.js merges them; a removed flag keeps a dated empty entry so the other copy cannot bring it back.
  var prevFlags = {};
  function snapFlags() { prevFlags = Object.assign({}, D && D.flags || {}); }
  function logFlags() {
    if (!D) return;
    if (!D.ctags || typeof D.ctags !== "object") D.ctags = {};
    var now = Date.now(), cur = D.flags || {}, seen = {};
    Object.keys(cur).concat(Object.keys(prevFlags)).forEach(function (s) {
      if (seen[s]) return; seen[s] = 1;
      var a = prevFlags[s] || "", b = cur[s] || "";
      if (a === b) return;
      D.ctags["t:" + s] = b ? { c: b, at: now, k: "t", s: s } : { c: "", at: now, k: "t", s: s, was: a };
    });
    snapFlags();
  }
  function mergeTagLogs(a, b) {
    var out = {};
    [a || {}, b || {}].forEach(function (src) { Object.keys(src).forEach(function (k) { var t = src[k]; if (t && typeof t === "object" && (!t.c || FLAG_HEX[t.c]) && (!out[k] || (+t.at || 0) > (+out[k].at || 0))) out[k] = t; }); });
    return out;
  }
  // base keeps its lists and settings; tags (and the flags they set) are joined from both copies
  function joinTags(base, other) {
    if (!base || !other) return base;
    base.ctags = mergeTagLogs(base.ctags, other.ctags);
    if (!base.flags) base.flags = {};
    Object.keys(base.ctags).forEach(function (k) {
      var t = base.ctags[k]; if (!t || t.k !== "t" || !t.s) return;
      if (t.c) base.flags[t.s] = t.c; else if (Object.prototype.hasOwnProperty.call(base.flags, t.s) && (!t.was || base.flags[t.s] === t.was)) delete base.flags[t.s];
    });
    return base;
  }
  // 2026-12-25: the Windows app kept its lists on this computer only until it was allowed (no sign-in there). The first time the
  // account opens in it nothing is lost: the copy edited last leads, and lists only the other copy has are added after it.
  function joinLists(cloud, cloudAt, device) {
    if (!device || !device.lists || !Object.keys(device.lists).length) return { doc: cloud, added: 0 };
    var newer = (+device.updated || 0) > (+cloudAt || 0), base = JSON.parse(JSON.stringify(newer ? device : cloud)), other = newer ? cloud : device, names = {}, added = 0;
    Object.keys(base.lists).forEach(function (id) { names[String(base.lists[id].name || "").trim().toLowerCase()] = 1; });
    (other.order || []).concat(Object.keys(other.lists)).forEach(function (id) {
      var l = other.lists[id]; if (!l || base.lists[id] || names[String(l.name || "").trim().toLowerCase()]) return;
      base.lists[id] = JSON.parse(JSON.stringify(l)); if (!Array.isArray(base.order)) base.order = []; base.order.push(id); added++;
    });
    base.alias = Object.assign({}, other.alias || {}, base.alias || {});
    (other.stars || []).forEach(function (id) { if (base.lists[id] && Array.isArray(base.stars) && base.stars.indexOf(id) < 0) base.stars.push(id); });
    return { doc: base, added: added, changed: newer || added > 0 };
  }
  function load() {
    try { D = JSON.parse(root.localStorage.getItem(storeKey()) || "null"); } catch (e) { D = null; }
    if (!D || D.v !== 1 || typeof D.lists !== "object") D = blank();
    var b = blank(); Object.keys(b).forEach(function (k) { if (D[k] === undefined) D[k] = b[k]; });
    if (D.cols && D.cols.vol === undefined) D.cols.vol = true;   // 2026-12-11: volume column joins the defaults, like TradingView's
    snapFlags();
    return D;
  }
  var saveT = 0;
  function save() {
    clearTimeout(saveT);
    if (!applying) { D.updated = Date.now(); logFlags(); }
    saveT = setTimeout(function () {
      if (acctUid && !applying) schedulePush();
      try { root.localStorage.setItem(storeKey(), JSON.stringify(D)); }
      catch (e) { toast("Watchlist storage is full — export lists to keep a copy"); }
      try { root.dispatchEvent(new CustomEvent("jh-tvwl-changed")); } catch (e) {}
    }, 120);
  }
  function addList(name, items, opts) {
    opts = opts || {};
    var id = opts.id || uid();
    if (D.lists[id]) id = uid();
    D.lists[id] = { id: id, name: String(name || "Watchlist").slice(0, 120), items: (items || []).slice(), origin: opts.origin || "user", created: Date.now() };
    if (opts.front) D.order.unshift(id); else D.order.push(id);
    return id;
  }
  // ------------------------------------------------------------------ account sync (jh-account-sync.js)
  function S() { return root.JHAccountSync || null; }
  function schedulePush() {
    clearTimeout(pushT);
    pushT = setTimeout(function () {
      var A = S(); if (!A || !acctUid || !A.user() || A.user().id !== acctUid) return;
      A.put("chart-watchlist", D, D.updated).catch(function (e) { toast("Could not save to your account: " + e.message); });
      paintAcct();
    }, 1500);
  }
  function applyDoc(x) {
    applying = true; D = fill(x); snapFlags(); takeNames(); sel = {}; anchor = null;
    try { root.localStorage.setItem(storeKey(), JSON.stringify(D)); } catch (e) {}
    applying = false; QT = {}; render();
    try { root.dispatchEvent(new CustomEvent("jh-tvwl-changed")); } catch (e) {}
    setTimeout(function () { if (takeStars()) render(); topUpTV(); }, 0);
  }
  function onAccount(u) {
    var uid = u && u.id ? u.id : null;
    if (uid === acctUid) { paintAcct(); return; }
    var device = D;
    acctUid = uid;
    if (uid) setTimeout(oldNotesBoot, 2500);
    if (!uid) { var dv = null; try { dv = JSON.parse(root.localStorage.getItem(KEY) || "null"); } catch (e) {} applyDoc(dv || device); paintAcct(); return; }
    var cached = null; try { cached = JSON.parse(root.localStorage.getItem(storeKey()) || "null"); } catch (e) {}
    S().get("chart-watchlist").then(function (r) {
      if (acctUid !== uid) return;
      var cloud = r && r.doc && r.doc.v === 1 ? r.doc : null, cu = (r && r.updated_at) || (cloud && cloud.updated) || 0;
      // notes are merged note-by-note from both copies (a note written on either side is never dropped)
      var mergedN = mergeNotes(cloud && cloud.notes, (cached || device || {}).notes), notesDiffer = cloud && JSON.stringify(mergedN) !== JSON.stringify(cloud.notes || {});
      if (cloud) cloud.notes = mergedN;
      var tagsDiffer = cloud && JSON.stringify(mergeTagLogs(cloud.ctags, (cached || device || {}).ctags)) !== JSON.stringify(cloud.ctags || {});
      if (cloud && !cached && root.jhDesktop && typeof root.jhDesktop.link === "function") {
        try { root.localStorage.setItem(KEY + ":account-before", JSON.stringify(cloud)); } catch (e) { /* no room: the account's own copy was read a moment ago */ }
        var both = joinLists(cloud, cu, device); cloud = both.doc; cloud.notes = mergeNotes(cloud.notes, mergedN);
        if (both.changed) tagsDiffer = true;
      }
      if (cloud && (!cached || cu >= (cached.updated || 0))) { applyDoc(joinTags(cloud, cached || device)); toast("Watchlists loaded from your account"); if (notesDiffer || tagsDiffer) { D.updated = Date.now(); S().put("chart-watchlist", D, D.updated); } }
      else {
        // first sign-in on this account (or a newer edit made here): this browser's lists become the account's lists
        var base = cached || device; base.notes = mergeNotes(base.notes, cloud && cloud.notes);
        applyDoc(joinTags(base, cloud));
        S().put("chart-watchlist", D, D.updated || Date.now()).then(function () { toast(cloud ? "Saved your latest edits to your account" : "Your watchlists are now saved to your account"); paintAcct(); });
      }
      paintAcct();
    }).catch(function (e) { toast("Account sync unavailable: " + e.message); applyDoc(cached || device); paintAcct(); });
  }
  function paintAcct() {
    var b = panel && panel.querySelector('[data-a="acct"]'); if (!b) return;
    var A = S(), u = A && A.user(), st = A ? A.status() : { state: "local" };
    b.classList.toggle("on", !!u);
    b.title = u ? "Saved to " + (u.email || "your account") + (st.state === "error" ? " — last save failed: " + st.error : st.state === "saving" ? " — saving…" : "") : "Sign in to keep watchlists, names, colour tags and files in your account";
  }
  function acctMenu(btn) {
    var r = btn.getBoundingClientRect(), A = S(), u = A && A.user(), st = A ? A.status() : {};
    var html = u
      ? '<div class="lab">Account</div><div style="padding:2px 14px 8px;font-size:12px">' + esc(u.email || u.id) + '<br><span style="color:#787b86">' + (st.state === "error" ? "Last save failed: " + esc(st.error) : "Watchlists, names, colour tags, favourites and imported files are saved to this account" + (st.at ? " · " + new Date(st.at).toLocaleTimeString() : "")) + "</span></div><hr>" +
        '<button data-m="sync">Save now</button><button data-m="pull">Reload from account</button><hr><button data-m="out">Sign out</button>'
      : '<div style="padding:6px 14px 8px;font-size:12px;max-width:260px">Lists, renamed symbols, colour tags and imported files are kept in this browser only. Sign in to save them to your JustHodl account and see them on every device.</div><button data-m="in">Sign in…</button>';
    menu(r.right - 260, r.bottom + 4, html, function (m) {
      if (m === "in") A ? A.signIn() : toast("Sign-in is loading…");
      if (m === "out") A.signOut();
      if (m === "sync") { A.put("chart-watchlist", D, D.updated || Date.now()).then(function () { toast("Saved to your account"); A.syncFiles(); }, function (e) { toast("Save failed: " + e.message); }); }
      if (m === "pull") { A.get("chart-watchlist").then(function (x) { if (x && x.doc) { x.doc.notes = mergeNotes(x.doc.notes, D.notes); applyDoc(x.doc); toast("Reloaded from your account"); } else toast("Nothing saved in the account yet"); }); }
    });
  }
  /* the names he gave anywhere in JustHodl (jh-names.js, 2026-12-28): the newer one stands here too, for tickers, for his TradingView
     lists and for the seven colours. Names given here before that store existed go into it once. */
  function takeNames() {
    var N = root.JHNames; if (!N || !N.seed || !D) return false;
    var was = JSON.stringify([D.alias, D.order.map(function (id) { return D.lists[id] && D.lists[id].name; })]);
    D.alias = D.alias || {};
    Object.keys(D.alias).forEach(function (k) { if (!N.has("t", k)) N.seed("t", k, D.alias[k]); });
    N.all().forEach(function (x) { if (x.k === "t") D.alias[x.id] = x.n; });
    Object.keys(D.alias).forEach(function (k) { if (N.has("t", k) && !N.t(k)) delete D.alias[k]; });
    Object.keys(D.lists).forEach(function (id) {
      var L = D.lists[id]; if (!/^tv\d+$/.test(id) || !L) return;
      var n = N.l(id.slice(2)); if (n) { if (!L.tvName) L.tvName = L.name; L.name = n; } else if (L.tvName) { L.name = L.tvName; delete L.tvName; }
    });
    return JSON.stringify([D.alias, D.order.map(function (id) { return D.lists[id] && D.lists[id].name; })]) !== was;
  }
  function colourName(c) { return root.JHNames && root.JHNames.l && root.JHNames.l("c:" + c) || c.charAt(0).toUpperCase() + c.slice(1) + " list"; }
  function aliasOf(id) {
    var N = root.JHNames, n; if (N && N.has && id) { n = N.t(id); if (n || N.has("t", id)) return n; }
    return (D.alias && id && D.alias[String(id).toUpperCase()]) || "";
  }
  function hookNames(n) {
    var N = root.JHNames;
    if (N && N.on && N.set) { N.on(function () { if (!D) return; if (takeNames()) save(); QT = {}; render(); }); if (takeNames()) save(); render(); return; }
    if (n === 4 && !doc.querySelector("script[src*='jh-names.js']")) { var sc = doc.createElement("script"); sc.src = "/jh-names.js?v=20261228-1"; (doc.head || doc.documentElement).appendChild(sc); }
    if (n < 80) setTimeout(function () { hookNames(n + 1); }, 250);
  }
  function disp(id) { return aliasOf(id) || short(id); }
  var INFO_SVG = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 11v6M12 7.5v.5"/></svg>';
  // Stocks and funds get the overview page; macro series, spreads, futures and FX do not.
  function infoTarget(id) {
    id = String(id || "");
    if (!id || isSec(id) || (root.JHChartExpr && root.JHChartExpr.isExpr && root.JHChartExpr.isExpr(id))) return null;
    var t = chartTarget(id);
    if (t !== id) return t;
    var nm = (root.JH_WL_NAMES || {})[id];
    if (/^[A-Z]{1,5}([.\-][A-Z])?$/.test(id) && (!nm || /^(stock|fund|dr)$/.test(nm[1]))) return id;
    return null;
  }
  function openInfo(id) { var t = infoTarget(id); if (t) root.open("/symbol.html?s=" + encodeURIComponent(t), "_blank", "noopener"); }
  function listName(id) { var l = D.lists[id]; return l ? l.name : /^flag:/.test(id) ? colourName(id.slice(5)) : id; }
  function toggleStar(id) {
    if (!id) return;
    var i = D.stars.indexOf(id);
    if (i >= 0) D.stars.splice(i, 1); else D.stars.push(id);
    save(); render(); toast(i >= 0 ? "Removed " + listName(id) + " from favourites" : "Added " + listName(id) + " to favourites");
  }
  function paintExpress() {
    var bar = panel && panel.querySelector(".wl-exp"); if (!bar) return;
    D.stars = D.stars.filter(function (id) { return D.lists[id] || /^flag:/.test(id); });
    bar.innerHTML = D.stars.map(function (id) {
      var fc = /^flag:/.test(id) ? FLAG_HEX[id.slice(5)] : (D.lists[id] && D.lists[id].flag ? FLAG_HEX[D.lists[id].flag] : null);
      // TradingView-style express bar: one lettered circle per favourite list, full name on hover
      var ini = String(listName(id) || "?").replace(/^[^A-Za-z0-9]+/, "").charAt(0).toUpperCase() || "?";
      return '<button type="button" role="tab" data-a="exp" data-id="' + esc(id) + '" class="ci' + (id === D.active ? " on" : "") + '" aria-selected="' + (id === D.active) + '" aria-label="' + esc(listName(id)) + '" title="' + esc(listName(id)) + '">' + esc(ini) + (fc ? '<i style="background:' + fc + '"></i>' : "") + "</button>";
    }).join("");
  }
  // Preferred names: shown everywhere in the watchlist and searchable, while the row keeps pulling the original data id.
  function setAlias(id, name) {
    var k = String(id || "").toUpperCase(); if (!k) return;
    name = String(name || "").trim().slice(0, 80);
    if (name && name.toUpperCase() !== short(id).toUpperCase()) D.alias[k] = name; else { delete D.alias[k]; name = ""; }
    if (root.JHNames && root.JHNames.set) root.JHNames.set("t", k, name);
    save(); render();
    try { root.dispatchEvent(new CustomEvent("jh-tvwl-changed")); } catch (e) {}
  }
  function editSym(id) {
    if (!id) return;
    var cur0 = aliasOf(id), fl0 = D.flags[id] || "", nm = (Q[id] && Q[id].name) || ((root.JH_WL_NAMES || {})[id] || [])[0] || "";
    dlg("Rename & colour tag", '<div class="ed" style="padding:4px 20px 18px">' +
      '<label for="jhwl-al">Your name for this symbol</label><input id="jhwl-al" type="text" maxlength="80" value="' + esc(cur0) + '" placeholder="' + esc(short(id)) + '" style="width:100%;box-sizing:border-box">' +
      '<label>Colour tag</label><div class="sw"><i data-c="" class="' + (!fl0 ? "on" : "") + '" style="background:#363a45" title="No tag">×</i>' + FLAGS.map(function (f) { return '<i data-c="' + f[0] + '" class="' + (fl0 === f[0] ? "on" : "") + '" style="background:' + f[1] + '" title="' + f[0] + '"></i>'; }).join("") + "</div>" +
      '<div class="src">Data is still pulled from <b>' + esc(id) + "</b>" + (nm ? " — " + esc(nm) : "") + ". The name shows everywhere in JustHodl, on all your devices.</div>" +
      '<div class="ft" style="padding:14px 0 0"><button type="button" data-save>Save</button><button type="button" class="sec" data-reset>Use original name</button></div></div>',
      function (d, close) {
        var inp = d.querySelector("#jhwl-al"), fl = fl0;
        d.querySelector(".sw").onclick = function (e) { var i = e.target.closest("[data-c]"); if (!i) return; fl = i.getAttribute("data-c"); d.querySelectorAll(".sw i").forEach(function (x) { x.classList.toggle("on", x === i); }); };
        function done(alias) { if (fl) D.flags[id] = fl; else delete D.flags[id]; if (fl) D.lastFlag = fl; setAlias(id, alias); close(); toast(alias ? "Saved — search \u201c" + alias + "\u201d to find " + short(id) : "Using the original name"); }
        d.querySelector("[data-save]").onclick = function () { done(inp.value); };
        d.querySelector("[data-reset]").onclick = function () { done(""); };
        inp.addEventListener("keydown", function (e) { if (e.key === "Enter") { e.preventDefault(); done(inp.value); } });
        inp.focus(); inp.select();
      });
  }

  // Symbols the warehouse /quote cannot price (e.g. TradingView-only feeds) are quoted from the same bars the chart draws,
  // so the row shows the number the chart shows. Long histories can take a while; the row shows … until they arrive.
  var BQ = [], bqRun = 0, BQN = {};
  // chart routes learnt when a row is opened (the chart's own handoff, e.g. EUREX:FMOG1! → the series it actually draws)
  var RTK = "jh-tvwl-route-v1", RT = {};
  try { RT = JSON.parse(localStorage.getItem(RTK) || "{}") || {}; } catch (e) { RT = {}; }
  function learnRoute(id) {
    var n = 0, t = setInterval(function () {
      var h = root.jhWatchlistHandoff;
      if (h && h.requested === id && h.handoff) {
        clearInterval(t);
        if (h.handoff !== id && RT[id] !== h.handoff) { RT[id] = h.handoff; try { localStorage.setItem(RTK, JSON.stringify(RT)); } catch (e) {} }
        if (!(Q[id] && Q[id].ok)) { BQN[id] = 0; barQuote(id); }
      } else if (++n > 30) clearInterval(t);
    }, 500);
  }
  function isExprId(x) { try { return !!(root.JHChartExpr && root.JHChartExpr.isExpr && root.JHChartExpr.isExpr(x)); } catch (e) { return false; } }
  function barQuote(id, failed) {
    if (typeof root.jhKlines !== "function" || /^FILE[:\-]/i.test(id)) return;
    var n = BQN[id] = (BQN[id] || 0) + 1; if (n > 3) return;
    Q[id] = { ok: false, pending: true, error: failed && failed.error };
    if (BQ.indexOf(id) < 0) BQ.push(id);
    bqPump();
  }
  function bqPump() {
    while (bqRun < 2 && BQ.length) {
      var id = BQ.shift(); bqRun++;
      (function (id) {
        var m = mapped(id), done = false, cands = barCands(id, m);
        var to = setTimeout(function () { fin(null, "timed out"); }, 45000);
        function fin(bars, err) {
          if (done) return; done = true; clearTimeout(to); bqRun--;
          var q = bars && bars.length ? fromBars(id, bars) : null;
          if (q) { if (m) q = mappedQuote(q, m); Q[id] = q; delete BQN[id]; }
          else { Q[id] = { ok: false, error: err || "no data yet" }; if (BQN[id] < 3) setTimeout(function () { barQuote(id, Q[id]); }, 60000 * BQN[id]); }
          QT[id] = Date.now(); paintQuotes([id]); bqPump();
        }
        (function next(i) {
          if (done) return;
          if (i >= cands.length) { fin(null, "no bars under " + cands.join(", ")); return; }
          var p; try { p = Promise.resolve(isExprId(cands[i]) ? root.JHChartExpr.evaluate(cands[i]) : root.jhKlines(cands[i], "1d")); } catch (e) { p = Promise.reject(e); }
          p.then(function (r) { var b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null; if (b && b.length) fin(b); else next(i + 1); }, function () { next(i + 1); });
        })(0);
      })(id);
    }
  }
  // the names the chart itself resolves for a TradingView id: US listings without the exchange, the id as given,
  // the bare symbol (TVC:DXY → DXY), and continuous futures in Yahoo form (COMEX:GC1! → GC=F)
  var DB = {};
  function detBars(id) {
    var c = DB[id]; if (c && Date.now() - c.t < 300000) return c.p;
    var m = mapped(id), cands = barCands(id, m);
    var p = new Promise(function (res) {
      (function next(i) {
        if (i >= cands.length || typeof root.jhKlines !== "function") { res([]); return; }
        var pr; try { pr = Promise.resolve(isExprId(cands[i]) ? root.JHChartExpr.evaluate(cands[i]) : root.jhKlines(cands[i], "1d")); } catch (e) { pr = Promise.reject(e); }
        pr.then(function (r) { var b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null; if (b && b.length) res(b); else next(i + 1); }, function () { next(i + 1); });
      })(0);
    });
    DB[id] = { t: Date.now(), p: p };
    return p;
  }
  /* 2026-12-12 (Khalid: "Make sure you have all my watchlists imported and all the data inside them work properly. They might be named differently
     or under a different ticker"; ops 7641-7643): a row's price now also tries the route the chart itself opens for the id (jhWatchlistRoute:
     worldbank:, imf:, FRED:, cboeindex:, the Yahoo form of a foreign listing ...); about 2,900 of his rows had a chart route but stayed blank.
     The bare symbol is tried only where it names the same instrument (TVC:DXY, BOATS:PKW, BMV:VWO): ECONOMICS:SOFI, INDEX:ASHR, FTSE:SMX and
     EURONEXT:AIR used to show SoFi, the ASHR fund, a US small cap and AAR Corp. Futures fall back to the front-month =F form only for a front
     month (1!) on a US futures exchange, so ZN2! no longer shows ZN1!'s price. */
  var BARE_OK = /^(TVC|BOATS|CFI|BMV|BIVA|CAPITALCOM|BINANCE|BINANCEUS|COINBASE|BITSTAMP|KRAKEN|BYBIT|GEMINI|BITFINEX|OKX|KUCOIN|CRYPTO)$/;
  var US_FUT = /^(CME|CME_MINI|CBOT|CBOT_MINI|NYMEX|NYMEX_MINI|COMEX|COMEX_MINI|ICEUS)$/;
  function barCands(id, m) {
    if (m) return [m.id];
    var out = [];
    function add(x) { if (x && out.indexOf(x) < 0) out.push(x); }
    if (RT[id]) add(RT[id]);
    if (isExprId(id)) { add(id); return out; }
    var t = chartTarget(id), cut = id.indexOf(":"), ns = cut > 0 ? id.slice(0, cut).toUpperCase() : "", bare = cut > 0 ? id.slice(cut + 1) : id, rt = "";
    if (t !== id) add(t);
    else if (ns && typeof root.jhWatchlistRoute === "function") { try { rt = root.jhWatchlistRoute(id) || ""; } catch (e) { rt = ""; } add(rt); }
    add(id);
    if (BARE_OK.test(ns)) add(bare);
    if (US_FUT.test(ns) && /^[A-Z0-9]{1,4}1!$/.test(bare)) add(bare.replace(/1!$/, "") + "=F");
    return out;
  }
  function fromBars(id, bars) {
    var b = bars.filter(function (x) { return x && x.time != null && isFinite(+x.close); }); if (!b.length) return null;
    var L = b[b.length - 1], P = b.length > 1 ? b[b.length - 2] : null;
    function day(t) { return new Date((typeof t === "number" ? t : Date.parse(t) / 1000) * 1000).toISOString().slice(0, 10); }
    function ts(t) { return typeof t === "number" ? t : Date.parse(t) / 1000; }
    function back(days) { var t = ts(L.time) - days * 86400; for (var i = b.length - 1; i >= 0; i--) if (ts(b[i].time) <= t) return b[i].close ? (L.close / b[i].close - 1) * 100 : null; return null; }
    var gap = b.length > 2 ? (ts(L.time) - ts(b[0].time)) / (b.length - 1) / 86400 : 1;
    return { ok: true, id: id, name: ((root.JH_WL_NAMES || {})[id] || [])[0] || "", last: +L.close, prev: P ? +P.close : null,
      chg: P ? L.close - P.close : null, chg_pct: P && P.close ? (L.close / P.close - 1) * 100 : null,
      mom_pct: back(30), qoq_pct: back(91), yoy_pct: back(365), last_date: day(L.time), prev_date: P ? day(P.time) : null,
      first: day(b[0].time), n: b.length, freq: gap < 1.6 ? "D" : gap < 8 ? "W" : gap < 40 ? "M" : gap < 120 ? "Q" : "A",
      spark: b.slice(-40).map(function (x) { return +x.close; }), source: "chart bars",
      day: { o: +L.open, h: +L.high, l: +L.low, v: barVol(L) }, vavg: avgVol(b.slice(-21, -1)) };
  }
  function barVol(x) { var v = x && (x.volume != null ? x.volume : x.v); return v != null && isFinite(+v) && +v > 0 ? +v : null; }
  function avgVol(arr) { var t = 0, n = 0; arr.forEach(function (x) { var v = barVol(x); if (v) { t += v; n++; } }); return n >= 5 ? t / n : null; }

  // ------------------------------------------------------------------ insights under the symbol (flows, fund changes, valuation)
  var INS = {};
  function getJ(u) { return root.fetch(u).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }); }
  function shardOf(t) { return (String(t).toUpperCase() + "__").slice(0, 2).replace(/[^A-Z0-9]/g, "_"); }
  function money(v) { if (v == null || !isFinite(v)) return "—"; var a = Math.abs(v), s = v < 0 ? "−" : v > 0 ? "+" : ""; return s + "$" + (a >= 1e12 ? (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? (a / 1e9).toFixed(2) + "B" : a >= 1e6 ? (a / 1e6).toFixed(1) + "M" : a >= 1e3 ? (a / 1e3).toFixed(0) + "K" : a.toFixed(0)); }
  function big(v) { if (v == null || !isFinite(v)) return "—"; var a = Math.abs(v); return "$" + (a >= 1e12 ? (v / 1e12).toFixed(2) + "T" : a >= 1e9 ? (v / 1e9).toFixed(2) + "B" : a >= 1e6 ? (v / 1e6).toFixed(1) + "M" : Math.round(v).toLocaleString("en-US")); }
  function num2(v, suf) { return v == null || !isFinite(v) ? "—" : (+v).toFixed(2) + (suf || ""); }
  function sgnPct(v, dp) { if (v == null || !isFinite(v)) return "—"; return '<span class="' + (v > 0 ? "up" : v < 0 ? "dn" : "") + '">' + (v > 0 ? "+" : "") + v.toFixed(dp == null ? 2 : dp) + "%</span>"; }
  function cnt(n) { return Number(n || 0).toLocaleString("en-US"); }
  function lastCompleteQuarter() {
    // 13F reports are due 45 days after quarter end; use the latest quarter whose deadline has passed
    var d = new Date(Date.now() - 46 * 864e5), q = Math.floor(d.getUTCMonth() / 3), y = d.getUTCFullYear();
    q -= 1; if (q < 0) { q = 3; y--; }
    return { year: y, quarter: q + 1 };
  }
  function flowSum(fh, days) {
    if (!fh || !fh.d || !fh.f || !fh.d.length) return null;
    var end = Date.parse(fh.d[fh.d.length - 1]), from = end - days * 864e5, s = 0, n = 0;
    for (var i = fh.d.length - 1; i >= 0 && Date.parse(fh.d[i]) > from; i--) { if (isFinite(fh.f[i])) { s += +fh.f[i]; n++; } }
    return n ? s : null;
  }
  function ytdSum(fh) {
    if (!fh || !fh.d || !fh.d.length) return null;
    var y = fh.d[fh.d.length - 1].slice(0, 4), s = 0, n = 0;
    for (var i = fh.d.length - 1; i >= 0 && fh.d[i].slice(0, 4) === y; i--) if (isFinite(fh.f[i])) { s += +fh.f[i]; n++; }
    return n ? s : null;
  }
  function loadInsights(id, el) {
    var t = infoTarget(id); if (!t) return;
    var c = INS[t];
    if (c && c.html) { el.innerHTML = c.html; return; }
    if (!c) {
      var qq = lastCompleteQuarter();
      c = INS[t] = { p: Promise.all([
        getJ(PROXY + "/fundamentals?ticker=" + encodeURIComponent(t)),
        getJ(PROXY + "/data/watchlist-insights/etf/" + encodeURIComponent(t) + ".json"),
        sigReady.then(function (S0) { return S0 && S0.flowHist ? S0.flowHist(t).then(function (x) { return x || getJ(PROXY + "/data/etf-flow-hist/" + encodeURIComponent(t) + ".json"); }) : getJ(PROXY + "/data/etf-flow-hist/" + encodeURIComponent(t) + ".json"); }),
        getJ(PROXY + "/data/watchlist-insights/stock/" + shardOf(t) + ".json"),
        getJ(PROXY + "/fmp?ep=institutional-ownership/symbol-positions-summary&symbol=" + encodeURIComponent(t) + "&year=" + qq.year + "&quarter=" + qq.quarter)
      ]).then(function (a) { c.html = insightsHtml(t, a[0], a[1], a[2], a[3] && a[3].rows ? a[3].rows[t] : null, a[3] && a[3].managers, a[4] && a[4].data && a[4].data[0], qq); return c.html; }) };
    }
    c.p.then(function (h) { if (el.isConnected) el.innerHTML = h; else { var e2 = det && det.querySelector('.wl-ins[data-ins]'); if (e2 && infoTarget(e2.getAttribute("data-ins")) === t) e2.innerHTML = h; } });
  }
  function insightsHtml(t, f, etf, fh, st, managers, inst, qq) {
    var h = "", isEtf = !!(etf || (f && (f.isEtf || f.isFund)) || fh);
    var link = '<a href="/symbol.html?s=' + encodeURIComponent(t) + '" target="_blank" rel="noopener">Full overview ↗</a>';
    if (fh && fh.d && fh.d.length) {
      h += '<h4>ETF flows <span>as of ' + esc(fh.asof || fh.d[fh.d.length - 1]) + "</span></h4><div class=\"g\">" +
        [["1D", flowSum(fh, 1)], ["1W", flowSum(fh, 7)], ["1M", flowSum(fh, 30)], ["3M", flowSum(fh, 91)], ["YTD", ytdSum(fh)], ["1Y", flowSum(fh, 365)]].map(function (x) {
          return "<div><small>" + x[0] + '</small><b class="' + (x[1] > 0 ? "up" : x[1] < 0 ? "dn" : "") + '">' + money(x[1]) + "</b></div>";
        }).join("") + "</div>";
    } else if (isEtf) h += '<div class="mu">No daily flow history for ' + esc(t) + " in the flows desk (it covers 117 ETFs).</div>";
    if (etf) {
      var pe = (etf.prior_effective || [])[0], ef = (etf.effective || [])[0];
      h += "<h4>Holdings changes <span>" + esc(pe || "?") + " → " + esc(ef || "?") + "</span></h4>" +
        '<div class="ln"><span class="up">+' + (etf.added || []).length + " added</span> · <span class=\"dn\">−" + (etf.removed || []).length + " removed</span> · " + cnt(etf.increased) + " increased · " + cnt(etf.decreased) + " decreased · " + cnt(etf.constituents) + " holdings</div>" +
        ((etf.added || []).length ? '<div class="mu">Added: ' + etf.added.slice(0, 8).map(function (x) { return esc(x[0] || x[1]); }).join(", ") + "</div>" : "") +
        ((etf.removed || []).length ? '<div class="mu">Removed: ' + etf.removed.slice(0, 8).map(function (x) { return esc(x[0] || x[1]); }).join(", ") + "</div>" : "") +
        ((etf.holdings || []).length ? '<div class="mu">Top: ' + etf.holdings.slice(0, 5).map(function (x) { return esc(x[0] || x[1]) + " " + (x[2] != null ? (+x[2]).toFixed(2) + "%" : ""); }).join(" · ") + "</div>" : "");
    }
    if (st && st.etf && !etf) {
      var e = st.etf, chg = e.sh_prior > 0 ? (e.sh_cur / e.sh_prior - 1) * 100 : null;
      h += "<h4>ETF holders — last ~30 days <span>constituent snapshots</span></h4>" +
        '<div class="ln">Held by ' + cnt(e.n_held) + " tracked ETFs · shares held " + sgnPct(chg) + " · " + cnt(e.up) + " ↑ " + cnt(e.down) + " ↓</div>" +
        ((e.added || []).length ? '<div class="mu"><span class="up">Added by</span> ' + e.added.slice(0, 8).map(function (x) { return esc(x[0]); }).join(", ") + "</div>" : "") +
        ((e.removed || []).length ? '<div class="mu"><span class="dn">Removed by</span> ' + e.removed.slice(0, 8).map(function (x) { return esc(x[0]); }).join(", ") + "</div>" : "");
    }
    if (inst && !isEtf) {
      var shc = inst.lastNumberOf13Fshares ? inst.numberOf13FsharesChange / inst.lastNumberOf13Fshares * 100 : null;
      h += "<h4>Big funds — Q" + qq.quarter + " " + qq.year + " 13F <span>all filers · quarter ended " + esc(inst.date || "") + "</span></h4>" +
        '<div class="ln">Shares held by institutions ' + sgnPct(shc) + " · ownership " + num2(inst.ownershipPercent, "%") + " (" + (inst.ownershipPercentChange > 0 ? "+" : "") + num2(inst.ownershipPercentChange, " pp") + ")</div>" +
        '<div class="mu">' + cnt(inst.investorsHolding) + " holders (" + (inst.investorsHoldingChange > 0 ? "+" : "") + cnt(inst.investorsHoldingChange) + ") · " + cnt(inst.newPositions) + " new · " + cnt(inst.increasedPositions) + " added · " + cnt(inst.reducedPositions) + " trimmed · " + cnt(inst.closedPositions) + " exited</div>";
    }
    if (st && st.f13 && st.f13.rows && st.f13.rows.length) {
      var R = st.f13.rows, cur1 = 0, pri = 0, k = { inc: 0, dec: 0, nw: 0, ex: 0 };
      R.forEach(function (r) { cur1 += +r[2] || 0; pri += +r[5] || 0; if (/increased/.test(r[1])) k.inc++; else if (/decreased/.test(r[1])) k.dec++; else if (/^newly/.test(r[1])) k.nw++; else if (/^not_present/.test(r[1])) k.ex++; });
      h += "<h4>Tracked managers <span>" + R.length + " of " + ((managers || []).length || 15) + " · " + esc(st.f13.period || "") + "</span></h4>" +
        '<div class="ln">Net shares ' + sgnPct(pri ? (cur1 / pri - 1) * 100 : null) + " · " + k.inc + " increased · " + k.dec + " decreased · " + k.nw + " new · " + k.ex + " exited</div>" +
        '<div class="mu">' + R.slice().sort(function (a, b) { return Math.abs(b[3]) - Math.abs(a[3]); }).slice(0, 4).map(function (r) { return esc(r[0]) + " " + (r[3] > 0 ? '<span class="up">+' : r[3] < 0 ? '<span class="dn">' : "<span>") + Math.round(r[3]).toLocaleString("en-US") + "</span>"; }).join(" · ") + "</div>";
    }
    if (f && !f.error) {
      h += "<h4>Valuation <span>" + esc(f.exchange || "") + "</span></h4><div class=\"g\">" +
        [[isEtf ? "AUM / Mkt cap" : "Mkt cap", big(f.marketCap)], ["P/E", num2(f.pe)], ["P/S", num2(f.ps)], ["PEG", num2(f.peg)], ["Div yield", f.dividendYield == null ? "—" : (f.dividendYield * 100).toFixed(2) + "%"], [isEtf ? "Beta 5Y mo (vendor)" : "EV/EBITDA", isEtf ? num2(f.beta) : num2(f.evToEbitda)]].map(function (x) {
          return "<div><small>" + x[0] + "</small><b>" + x[1] + "</b></div>";
        }).join("") + "</div>";
    }
    if (!h) return '<div class="mu">No flow, fund-holding or valuation data for ' + esc(t) + ". " + link + "</div>";
    return h + '<div class="mu" style="margin-top:4px">' + link + "</div>";
  }

  function cur() {
    if (D.active && /^flag:/.test(D.active)) {
      var col = D.active.slice(5);
      return { id: D.active, name: colourName(col), items: Object.keys(D.flags).filter(function (s) { return D.flags[s] === col; }), flag: col };
    }
    return D.lists[D.active] || D.lists[D.order[0]] || null;
  }
  function setActive(id) {
    if (!D.lists[id] && !/^flag:/.test(id)) return;
    D.active = id; D.recent = [id].concat(D.recent.filter(function (x) { return x !== id; })).slice(0, 8);
    sel = {}; anchor = null; save(); render();
  }

  // Seed once from every existing source; afterwards this store is authoritative for chart.html.
  function seed() {
    if (D.seeded) return Promise.resolve();
    var tasks = [];
    var wsP = root.jhWatchlistStore && root.jhWatchlistStore.ready ? Promise.resolve(root.jhWatchlistStore.ready).then(function () {
      try {
        var lists = root.jhWatchlistStore.read("jh-chart-custom-lists") || [];
        var flags = root.jhWatchlistStore.read("jh-chart-flags") || {};
        var favs = root.jhWatchlistStore.read("jh-chart-favs") || [];
        return { lists: lists, flags: flags, favs: favs };
      } catch (e) { return { lists: [], flags: {}, favs: [] }; }
    }).catch(function () { return { lists: [], flags: {}, favs: [] }; }) : Promise.resolve({ lists: [], flags: {}, favs: [] });
    tasks.push(wsP);
    tasks.push(getJSON("/data/tv-watchlists.json").catch(function () { return getJSON(PROXY + "/data/tv-watchlists.json"); }).catch(function () { return { lists: [] }; }));
    return Promise.all(tasks).then(function (a) {
      var ws = a[0], tv = a[1];
      var hexToName = {}; FLAGS.forEach(function (f) { hexToName[f[1].toLowerCase()] = f[0]; });
      hexToName["#ff6d00"] = "orange"; hexToName["#fdd835"] = "orange"; hexToName["#22d3ee"] = "cyan"; hexToName["#ab47bc"] = "purple";
      // chart.html's own lists first
      (ws.lists || []).forEach(function (l) { if (l && l.name && Array.isArray(l.symbols)) addList(l.name, l.symbols, { origin: "chart" }); });
      if ((ws.favs || []).length) addList("Favorites", ws.favs, { origin: "chart" });
      Object.keys(ws.flags || {}).forEach(function (s) { var c = hexToName[String(ws.flags[s]).toLowerCase()] || (FLAG_HEX[ws.flags[s]] ? ws.flags[s] : "red"); D.flags[s] = c; });
      // Chart Pro lists
      try {
        var cp = JSON.parse(root.localStorage.getItem("jh_custom_watchlists") || "{}");
        Object.keys(cp).forEach(function (k) { var w = cp[k]; if (w && w.name && Array.isArray(w.tickers)) addList(w.name, w.tickers, { origin: "chart-pro" }); });
      } catch (e) {}
      // The user's TradingView account lists (flag lists become colour flags)
      ((tv && tv.lists) || []).forEach(function (l) {
        if (!l || !Array.isArray(l.symbols)) return;
        if (l.color && (FLAG_HEX[l.color] || l.name === "Red list")) { l.symbols.forEach(function (s) { D.flags[s] = FLAG_HEX[l.color] ? l.color : "red"; }); return; }
        addList(l.name || String(l.id), l.symbols, { origin: "tradingview", id: "tv" + l.id });
      });
      if (!D.order.length) addList("Watchlist", ["SPY", "QQQ", "IWM", "###MACRO", "fred:DGS10", "fred:WALCL", "BTCUSD", "GLD"], { origin: "user" });
      if (!D.active) D.active = D.order[0];
      D.seeded = true; save();
    });
  }

  /* 2026-12-12 (Khalid: "Make sure you have all my watchlists imported"; ops 7641): seed() runs once, so a newer
     TradingView capture never reached lists that were already set up. topUpTV() brings it in: the first time it
     runs it only notes the capture's date; when a newer capture arrives it adds the symbols that are new to each
     TradingView list (not ones he removed here, kept in D.tvDrop) and lists that are new on TradingView (not ones he
     deleted here). Colour lists keep becoming colour flags. Nothing is ever removed. */
  var tvP = null;
  function tvFile() {
    if (!tvP) tvP = getJSON("/data/tv-watchlists.json").catch(function () { return getJSON(PROXY + "/data/tv-watchlists.json"); }).catch(function () { tvP = null; return null; });
    return tvP;
  }
  function topUpTV() {
    if (!D.seeded) return Promise.resolve();
    return tvFile().then(function (tv) {
      if (!tv || !Array.isArray(tv.lists) || !D.seeded) return;
      var at = String(tv.generated_at || "");
      if (!at) return;
      if (!D.tvAt) { D.tvAt = at; save(); return; }
      if (at <= D.tvAt) return;
      var drop = D.tvDrop || {}, gone = D.tvGone || {}, added = 0, made = 0;
      tv.lists.forEach(function (l) {
        if (!l || !Array.isArray(l.symbols)) return;
        if (l.color && (FLAG_HEX[l.color] || l.name === "Red list")) {
          l.symbols.forEach(function (s) { if (!D.flags[s] && !(drop.flag && drop.flag.indexOf(s) >= 0)) { D.flags[s] = FLAG_HEX[l.color] ? l.color : "red"; added++; } });
          return;
        }
        var id = "tv" + l.id, L = D.lists[id];
        if (!L) { if (!gone[id]) { addList(l.name || String(l.id), l.symbols, { origin: "tradingview", id: id }); if (D.lists[id]) made++; } return; }
        var have = {}; L.items.forEach(function (x) { have[x] = 1; });
        var dl = drop[id] || [];
        l.symbols.forEach(function (s) { if (!have[s] && dl.indexOf(s) < 0) { L.items.push(s); have[s] = 1; added++; } });
      });
      D.tvAt = at; save(); render();
      if (added || made) toast("TradingView update: " + added + " new symbols" + (made ? ", " + made + " new lists" : ""));
    });
  }
  // The star on a stock's research page (why.html) saves to an older list of this browser that only one old page still shows.
  // Each starred ticker comes into a list "Starred" once; one that is already in a list, or was taken out here, stays as it is.
  function takeStars() {
    if (!D.seeded) return 0;
    var st = []; try { st = JSON.parse(root.localStorage.getItem("justhodl_watchlist_v1") || "[]"); } catch (e) {}
    if (!Array.isArray(st) || !st.length) return 0;
    var took = D.starTaken = D.starTaken || [], fresh = [], all = {};
    Object.keys(D.lists).forEach(function (k) { (D.lists[k].items || []).forEach(function (x) { all[String(x).toUpperCase().replace(/^[A-Z]+:/, "")] = 1; }); });
    st.forEach(function (t) {
      t = String(t || "").trim().toUpperCase(); if (!/^[A-Z0-9][A-Z0-9.\-]{0,11}$/.test(t) || took.indexOf(t) >= 0) return;
      took.push(t); if (!all[t]) fresh.push(t);
    });
    if (fresh.length) { if (D.lists.stars) D.lists.stars.items = D.lists.stars.items.concat(fresh); else addList("Starred", fresh, { id: "stars", front: true }); save(); }
    return fresh.length;
  }
  function noteTvDrop(L, items) {
    if (!L || !items.length) return;
    var key = L.flag ? "flag" : (L.origin === "tradingview" ? L.id : "");
    if (!key) return;
    D.tvDrop = D.tvDrop || {};
    var a = D.tvDrop[key] = D.tvDrop[key] || [];
    items.forEach(function (s) { if (a.indexOf(s) < 0) a.push(s); });
    if (a.length > 3000) D.tvDrop[key] = a.slice(-3000);
  }

  // ------------------------------------------------------------------ quotes
  var Q = {}, QT = {}, inflight = {}, queue = [], running = 0;
  function needQuote(id) { var t = QT[id]; return !inflight[id] && (!t || Date.now() - t > 60000); }
  // TradingView ECONOMICS:* codes (provider denied) → reviewed warehouse equivalents in /jh-econ-map.js (window.JH_ECON_MAP).
  // Each entry names the series, its basis and the transform (yoy/mom/qoq/chg) that reproduces the TradingView figure.
  var EMAP = null, EMAPP = null, mapModeSaved = null;
  function econMap() {
    if (!EMAPP) EMAPP = new Promise(function (res) {
      if (root.JH_ECON_MAP) { res(root.JH_ECON_MAP); return; }
      var sc = doc.createElement("script"); sc.src = "/jh-econ-map.js?v=20261005-em1"; sc.async = true;
      sc.onload = function () { res(root.JH_ECON_MAP || { map: {} }); }; sc.onerror = function () { res({ map: {} }); };
      (doc.head || doc.documentElement).appendChild(sc);
    }).then(function (d) { EMAP = (d && d.map) || {}; root.JHEconMap = d; return EMAP; });
    return EMAPP;
  }
  function mapped(id) { return EMAP ? EMAP[String(id || "").toUpperCase()] || null : null; }
  var PPY = { D: 252, W: 52, M: 12, Q: 4, A: 1 };
  function mappedQuote(q, m) {
    if (!q || !q.ok) return q;
    var o = {}; for (var k in q) o[k] = q[k];
    o.mapped = m; o.src_last = q.last;
    var sp = Array.isArray(q.spark) ? q.spark : [], n = sp.length, ppy = PPY[q.freq] || 0;
    function back(k) { return n > k && k > 0 && sp[n - 1 - k] ? (sp[n - 1] / sp[n - 1 - k] - 1) * 100 : null; }
    var v = null;
    if (m.mode === "yoy") v = ppy && ppy <= 12 ? back(ppy) : q.yoy_pct;
    else if (m.mode === "mom") v = q.freq === "M" ? back(1) : q.mom_pct;
    else if (m.mode === "qoq") v = q.freq === "Q" ? back(1) : q.freq === "M" ? back(3) : q.qoq_pct;
    else if (m.mode === "chg") v = q.chg;
    if (m.mode && m.mode !== "price") { o.last = v; o.chg = null; o.chg_pct = null; o.unit = m.mode === "chg" ? q.unit : "%"; }
    return o;
  }
  /* 2026-12-13 (ops 7681/7682): a row whose chart route is a provider series (worldbank:, imf:, bisfx:, FRED:, oecd: ...) is quoted
     through the batched /quote call under that route, twenty rows to a request, instead of one /series download per row. Opening a
     long list of ECONOMICS: rows used to send hundreds of single-series requests at the series service, enough to trip the spend
     governor's hourly sentinel. Exchange routes (NASDAQ:BKX) and calculated series keep the old path. */
  var QR = {};
  function quoteRoute(id) { var ut = usTicker(id); if (ut && TCH[ut]) return id.slice(0, id.indexOf(":") + 1).toUpperCase() + nowCalled(ut);
    if (Object.prototype.hasOwnProperty.call(QR, id)) return QR[id];
    var rt = RT[id] || "";
    if (!rt && typeof root.jhWatchlistRoute === "function" && String(id).indexOf(":") > 0 && !isExprId(id)) { try { rt = root.jhWatchlistRoute(id) || ""; } catch (e) { rt = ""; } }
    var ok = rt && rt !== id && /^([a-z][a-z0-9_]*|FRED|NYFED):/.test(rt) && !/^calc:/i.test(rt) && !isExprId(rt);
    if (typeof root.jhWatchlistRoute === "function") QR[id] = ok ? rt : "";
    return ok ? rt : "";
  }
  // SEEN: rows the reader has had on screen (or opened). A prefetched row only asks the warehouse /quote (batched, 20 a
  // call); the slower chart-bar lookup for a row the warehouse cannot price starts once the row is seen.
  var SEEN = {}, PREF = {};
  function requestQuotes(ids, pre) {
    if (pre) {
      ids.forEach(function (id) { if (needQuote(id) && queue.indexOf(id) < 0) queue.push(id); });
      if (!EMAP && ids.some(function (id) { return /^ECONOMICS:/i.test(id); })) { econMap().then(pump); return; }
      pump(); return;
    }
    ids.forEach(function (id) {
      SEEN[id] = 1;
      var q = Q[id]; if (q && !q.ok && !q.pending && !inflight[id] && !BQN[id]) barQuote(id, q);
    });
    if (ids.length && (colsOn().some(function (c) { return SCAN_COLS[c[0]]; }) || aCfg().on)) needScan(ids);
    ids.forEach(function (id) { if (needQuote(id) && queue.indexOf(id) < 0) queue.push(id); });
    if (!EMAP && ids.some(function (id) { return /^ECONOMICS:/i.test(id); })) { econMap().then(pump); return; }
    pump();
  }
  function pump() {
    while (running < 3 && queue.length) {
      var batch = queue.splice(0, 20);
      // imported CSV/JSON files are quoted from the rows stored in this browser, never from the proxy
      var files = batch.filter(function (id) { return /^FILE[:\-]/i.test(id) && root.JHChartImport && root.JHChartImport.quote; });
      if (files.length) {
        batch = batch.filter(function (id) { return files.indexOf(id) < 0; });
        files.forEach(function (id) { inflight[id] = 1; root.JHChartImport.quote(id).then(function (q) { Q[id] = q; QT[id] = Date.now(); delete inflight[id]; paintQuotes([id]); if (det && det.getAttribute("data-id") === id) renderDetails(); }); });
        if (!batch.length) continue;
      }
      batch.forEach(function (id) { inflight[id] = 1; });
      running++;
      (function (b) {
        var qb = b.map(function (id) { var m = mapped(id); return m ? m.id : (quoteRoute(id) || id); });
        // the warehouse quote can stall on provider-denied feeds; give up after 9 s and quote from chart bars instead
        var ctl = root.AbortController ? new AbortController() : null, qto = setTimeout(function () { if (ctl) ctl.abort(); }, 9000);
        root.fetch(PROXY + "/quote?ids=" + encodeURIComponent(qb.join(",")), ctl ? { signal: ctl.signal } : undefined).then(function (r) { clearTimeout(qto); return r; }).then(function (r) { return r.ok ? r.json() : { quotes: {} }; }).catch(function () { return { quotes: {} }; }).then(function (d) {
          var qs = d.quotes || {};
          b.forEach(function (id) {
            var mm = mapped(id), qid = mm ? mm.id : (quoteRoute(id) || id);
            var q = qs[qid]; if (!q) { var k = Object.keys(qs).filter(function (x) { return sameId(x, qid); })[0]; q = k ? qs[k] : null; }
            if (mm && q) q = mappedQuote(q, mm);
            Q[id] = q || { ok: false, error: "no quote" }; QT[id] = Date.now(); delete inflight[id];
            if (!Q[id].ok && SEEN[id]) barQuote(id, Q[id]);
          });
          b.forEach(applyLive);
          running--; paintQuotes(b); pump();
          liveQuotes(b);
        });
      })(batch);
    }
  }
  // ------------------------------------------------------------------ notes (TradingView "Notes": any symbol, dated, editable)
  // Stored in the watchlist document (D.notes) so they are kept in this browser and, when signed in, in the account
  // with the lists. Shape: D.notes[KEY] = [{ id, d: "YYYY-MM-DD", at: created ms, u: updated ms, text, del? }].
  // Deletes keep a tombstone so a second device cannot resurrect them; mergeNotes() joins two copies note by note.
  function noteKey(id) { return String((infoTarget(id) && usTicker(id)) || id || "").toUpperCase(); }   // his notes stay under the ticker he wrote them for
  function todayNY() { try { return new Date().toLocaleDateString("en-CA", { timeZone: "America/New_York" }); } catch (e) { return new Date().toISOString().slice(0, 10); } }
  function notesOf(id) { var a = (D.notes || {})[noteKey(id)] || []; return a.filter(function (n) { return !n.del; }).sort(function (x, y) { return x.d < y.d ? 1 : x.d > y.d ? -1 : y.at - x.at; }); }
  function mergeNotes(a, b) {
    var out = {}, keys = {};
    [a || {}, b || {}].forEach(function (src) { Object.keys(src).forEach(function (k) { keys[k] = 1; }); });
    Object.keys(keys).forEach(function (k) {
      var by = {};
      ((a || {})[k] || []).concat(((b || {})[k]) || []).forEach(function (n) { if (n && n.id && (!by[n.id] || (n.u || 0) > (by[n.id].u || 0))) by[n.id] = n; });
      var arr = Object.keys(by).map(function (i) { return by[i]; });
      if (arr.length) out[k] = arr;
    });
    return out;
  }
  function fmtNoteDate(d) { try { return new Date(d + "T12:00:00Z").toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", year: "numeric", timeZone: "UTC" }); } catch (e) { return d; } }
  function fmtNoteTime(ms) { try { return new Date(ms).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" }); } catch (e) { return ""; } }
  function noteText(t) { return esc(t).replace(/(https?:\/\/[^\s<]+)/g, '<a href="$1" target="_blank" rel="noopener">$1</a>').replace(/\n/g, "<br>"); }
  function saveNote(id, noteId, d, text) {
    var k = noteKey(id), now = Date.now(); D.notes = D.notes || {}; var arr = D.notes[k] = D.notes[k] || [];
    text = String(text || "").replace(/\s+$/, "");
    var n = noteId ? arr.filter(function (x) { return x.id === noteId; })[0] : null;
    if (!text) { if (n) { n.del = true; n.text = ""; n.u = now; } }
    else if (n) { n.text = text.slice(0, 20000); n.d = d || n.d; n.u = now; }
    else arr.push({ id: "n" + now.toString(36) + Math.random().toString(36).slice(2, 6), d: d || todayNY(), at: now, u: now, text: text.slice(0, 20000), sym: id });
    save(); paintNoteTags(id);
  }
  function delNote(id, noteId) { var arr = (D.notes || {})[noteKey(id)] || []; arr.forEach(function (x) { if (x.id === noteId) { x.del = true; x.text = ""; x.u = Date.now(); } }); save(); paintNoteTags(id); }
  function noteTag(id) {
    var n = notesOf(id).length, o = oldNotesCount(id); if (!n && !o) return "";
    return '<sup class="wl-ntag" title="' + (n ? n + " note" + (n > 1 ? "s" : "") + " · latest " + esc(fmtNoteDate(notesOf(id)[0].d)) : "") + (o ? (n ? " · " : "") + o + " from TradingView" : "") + '">' + NOTE_SVG + "</sup>";
  }
  // his old TradingView notes (jh-tv-oldnotes.js, read only for the signed-in owner from his private brain store)
  function oldNotesCount(id) { var M = root.JHTvOldNotes; return M && M.state() === "ready" ? M.count(id) : 0; }
  function oldNotesBoot() {
    if (!acctUid) return;
    var go = function () {
      var M = root.JHTvOldNotes; if (!M) return;
      M.load(D).then(function (n) {
        if (!n || !body) return;
        body.querySelectorAll(".wl-row").forEach(function (row) { var rid = row.getAttribute("data-id"); if (rid && M.count(rid)) paintNoteTags(rid); });
        var host = det && det.querySelector(".wl-notes"); if (host && host.getAttribute("data-for") && !host.querySelector(".nt-ed")) host.innerHTML = notesCard(host.getAttribute("data-for"));
      });
    };
    if (root.JHTvOldNotes) return go();
    if (doc.getElementById("jh-tv-oldnotes")) return;
    var sc = doc.createElement("script"); sc.id = "jh-tv-oldnotes"; sc.src = "/jh-tv-oldnotes.js?v=20261221a"; sc.onload = go; (doc.head || doc.documentElement).appendChild(sc);
  }
  var NOTE_SVG = '<svg viewBox="0 0 16 16" width="10" height="10" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M3 2.5h7l3 3v8H3z"/><path d="M5.5 7h5M5.5 9.5h5M5.5 12h3"/></svg>';
  function paintNoteTags(id) {
    if (!body) return;
    var k = noteKey(id);
    body.querySelectorAll(".wl-row").forEach(function (row) {
      var rid = row.getAttribute("data-id"); if (!rid || noteKey(rid) !== k) return;
      var tb = row.querySelector(".wl-tk b"); if (!tb) return;
      var o = tb.querySelector(".wl-ntag"); if (o) o.remove();
      var t = noteTag(rid); if (t) tb.insertAdjacentHTML("beforeend", t);
    });
  }
  function notesCard(id, editing) {
    var ns = notesOf(id), html = "", lastD = null;
    ns.forEach(function (n) {
      if (n.d !== lastD) { html += '<div class="nt-d">' + esc(fmtNoteDate(n.d)) + "</div>"; lastD = n.d; }
      if (editing === n.id) { html += editorHtml(n); return; }
      html += '<div class="nt-i" data-note="' + esc(n.id) + '"><div class="nt-t">' + noteText(n.text) + '</div><div class="nt-m"><span>' + esc(fmtNoteTime(n.at)) + (n.u && n.u - n.at > 60000 ? " · edited " + esc(new Date(n.u).toLocaleDateString("en-US", { month: "short", day: "numeric" })) : "") + '</span><button type="button" data-na="edit" title="Edit note">Edit</button><button type="button" data-na="del" title="Delete note">Delete</button></div></div>';
    });
    var total = Object.keys(D.notes || {}).reduce(function (s, k) { return s + D.notes[k].filter(function (n) { return !n.del; }).length; }, 0);
    return '<div class="nt-h"><b>Notes</b><span class="nt-c">' + (ns.length ? ns.length : "") + '</span><button type="button" data-na="new" title="Write a note about ' + esc(short(id)) + '">+ Add note</button>' + (total ? '<button type="button" data-na="all" title="Every note on every symbol">All notes (' + total + ")</button>" : "") + "</div>" +
      (editing === "new" ? editorHtml(null) : "") + (html || (editing === "new" ? "" : '<div class="nt-e">No notes on ' + esc(short(id)) + " yet. Notes are saved by date" + (acctUid ? " to your account" : " in this browser (sign in to keep them in your account)") + ".</div>")) +
      (root.JHTvOldNotes && root.JHTvOldNotes.state() === "ready" ? root.JHTvOldNotes.card(id) : "");
  }
  function editorHtml(n) {
    return '<div class="nt-ed" data-note="' + esc(n ? n.id : "") + '"><textarea rows="4" placeholder="Write a note… (Ctrl+Enter to save)" aria-label="Note text">' + esc(n ? n.text : "") + '</textarea><div class="nt-r"><label>Date <input type="date" value="' + esc(n ? n.d : todayNY()) + '" max="2100-12-31"></label><span style="flex:1"></span><button type="button" data-na="cancel">Cancel</button><button type="button" data-na="save" class="pri">Save</button></div></div>';
  }
  function mountNotes(id) {
    if (!det || !id) return;
    var host = det.querySelector(".wl-notes");
    if (!host) {
      host = doc.createElement("div"); host.className = "wl-notes";
      var anchorEl = det.querySelector('.tvd [data-k="facts"]') || det.querySelector(".acts");
      if (anchorEl) anchorEl.parentNode.insertBefore(host, anchorEl); else det.appendChild(host);
      ["keydown", "keypress", "keyup"].forEach(function (ev) { host.addEventListener(ev, function (e) { e.stopPropagation(); if (ev === "keydown" && e.key === "Enter" && (e.ctrlKey || e.metaKey)) { var sb = host.querySelector('[data-na="save"]'); if (sb) sb.click(); } if (ev === "keydown" && e.key === "Escape") { var cb = host.querySelector('[data-na="cancel"]'); if (cb) cb.click(); } }); });
      host.addEventListener("click", function (e) {
        var b = e.target.closest("[data-na]"); if (!b) return; e.stopPropagation();
        var a = b.getAttribute("data-na"), sid = host.getAttribute("data-for"), item = b.closest("[data-note]"), nid = item && item.getAttribute("data-note");
        if (a === "new") { host.innerHTML = notesCard(sid, "new"); focusEd(); }
        else if (a === "edit") { host.innerHTML = notesCard(sid, nid); focusEd(); }
        else if (a === "cancel") host.innerHTML = notesCard(sid);
        else if (a === "save") { var ed = b.closest(".nt-ed"), ta = ed.querySelector("textarea"), dt = ed.querySelector("input[type=date]"); var dv = /^\d{4}-\d{2}-\d{2}$/.test(dt.value) ? dt.value : todayNY(); saveNote(sid, ed.getAttribute("data-note") || null, dv, ta.value); host.innerHTML = notesCard(sid); toast(ta.value.trim() ? "Note saved" + (acctUid ? " to your account" : "") : "Empty note removed"); }
        else if (a === "del") { if (root.confirm("Delete this note?")) { delNote(sid, nid); host.innerHTML = notesCard(sid); toast("Note deleted"); } }
        else if (a === "all") allNotes();
        else if (a === "tvkeep") { var kt = root.JHTvOldNotes && root.JHTvOldNotes.keepText(sid, b.getAttribute("data-tvi")); if (kt) { saveNote(sid, null, kt.d || todayNY(), kt.text); host.innerHTML = notesCard(sid); toast("Copied into your notes" + (acctUid ? " in your account" : "")); } }
      });
    }
    function focusEd() { var t = host.querySelector("textarea"); if (t) { t.focus(); t.setSelectionRange(t.value.length, t.value.length); } }
    if (host.getAttribute("data-for") === id && host.querySelector(".nt-ed")) return;   // never wipe a note being written
    host.setAttribute("data-for", id); host.innerHTML = notesCard(id);
  }
  function allNotes() {
    var rows = [];
    Object.keys(D.notes || {}).forEach(function (k) { D.notes[k].forEach(function (n) { if (!n.del) rows.push({ k: k, n: n }); }); });
    rows.sort(function (a, b) { return a.n.d < b.n.d ? 1 : a.n.d > b.n.d ? -1 : b.n.at - a.n.at; });
    dlg("All notes", '<input type="text" placeholder="Search notes or symbols" aria-label="Search notes"><div class="ls nt-all"></div><div class="ft"><button type="button" data-exp>Export (Markdown)</button><button type="button" class="sec" data-csv>Export (CSV)</button></div>', function (d, close) {
      var inp = d.querySelector("input"), ls = d.querySelector(".ls");
      function draw() {
        var q = inp.value.trim().toLowerCase(), last = null, h = "";
        rows.filter(function (r) { return !q || r.k.toLowerCase().indexOf(q) >= 0 || r.n.text.toLowerCase().indexOf(q) >= 0 || (aliasOf(r.n.sym || r.k) || "").toLowerCase().indexOf(q) >= 0; }).forEach(function (r) {
          if (r.n.d !== last) { h += '<div class="nt-d">' + esc(fmtNoteDate(r.n.d)) + "</div>"; last = r.n.d; }
          h += '<div class="nt-i nt-x" data-sym="' + esc(r.n.sym || r.k) + '"><b>' + esc(aliasOf(r.n.sym || r.k) || r.k) + '</b><div class="nt-t">' + noteText(r.n.text.length > 600 ? r.n.text.slice(0, 600) + "…" : r.n.text) + "</div></div>";
        });
        ls.innerHTML = h || '<div class="nt-e">' + (rows.length ? "No note matches." : "No notes yet. Select a symbol and use + Add note in its details.") + "</div>";
      }
      inp.oninput = draw; draw(); inp.focus();
      ls.onclick = function (e) { var it = e.target.closest(".nt-x"); if (!it || e.target.closest("a")) return; var sid = it.getAttribute("data-sym"); close(); activeSym = sid; D.details = true; goChart(sid); renderDetails(); };
      function dl(name, text, type) { var a = doc.createElement("a"); a.href = URL.createObjectURL(new Blob([text], { type: type })); a.download = name; doc.body.appendChild(a); a.click(); setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 500); }
      d.querySelector("[data-exp]").onclick = function () { var last = null, out = "# JustHodl notes\n"; rows.forEach(function (r) { if (r.n.d !== last) { out += "\n## " + r.n.d + "\n"; last = r.n.d; } out += "\n**" + r.k + "**\n\n" + r.n.text + "\n"; }); dl("justhodl-notes-" + todayNY() + ".md", out, "text/markdown"); };
      d.querySelector("[data-csv]").onclick = function () { var q = function (s) { return '"' + String(s).replace(/"/g, '""') + '"'; }; dl("justhodl-notes-" + todayNY() + ".csv", "date,symbol,created,updated,note\n" + rows.map(function (r) { return [r.n.d, r.k, new Date(r.n.at).toISOString(), new Date(r.n.u || r.n.at).toISOString(), r.n.text].map(q).join(","); }).join("\n"), "text/csv"); };
    });
  }
  // ------------------------------------------------------------------ live session quotes (US stocks & ETFs)
  // The warehouse quote is the newest stored daily bar; during and after the session the price comes from the
  // licensed Polygon snapshot behind PROXY /quotes (the same feed the site's quote strips use), refreshed every 30 s
  // while the watchlist is on screen. The stored history is untouched; the card states both.
  var LIVE = {}, LIVEQ = {}, liveTimer = null;
  function liveTicker(id) {
    var m = /^(?:(?:US|NASDAQ|NYSE|AMEX|ARCA|NYSEARCA|BATS|CBOE|OTC):)?([A-Z][A-Z0-9]{0,5}(?:\.[A-Z])?)$/.exec(String(id || "").toUpperCase());
    if (!m) return null;
    if (id.indexOf(":") < 0) { var nm = (root.JH_WL_NAMES || {})[id]; if (nm && !/^(stock|fund|dr)$/.test(nm[1])) return null; }
    return nowCalled(m[1]);
  }
  function nyDate(ms) { try { return new Date(ms).toLocaleDateString("en-CA", { timeZone: "America/New_York" }); } catch (e) { return new Date(ms).toISOString().slice(0, 10); } }
  // New York session phase: "pre" 04:00–09:30, "open" 09:30–16:00, "post" 16:00–20:00, else "closed" (weekends, and with jh-us-session.js holidays)
  if (doc && doc.querySelector && !root.jhUsSession && !doc.querySelector('script[src*="jh-us-session.js"]')) { var uss = doc.createElement("script"); uss.src = "/jh-us-session.js?v=20261222"; uss.async = true; (doc.head || doc.documentElement).appendChild(uss); }
  function nyPhase(ms) {
    try {
      if (root.jhUsSession) return root.jhUsSession(ms || Date.now()).state;
      var p = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", weekday: "short", hour: "numeric", minute: "numeric", hour12: false }).formatToParts(new Date(ms || Date.now()));
      var g = {}; p.forEach(function (x) { g[x.type] = x.value; });
      if (g.weekday === "Sat" || g.weekday === "Sun") return "closed";
      var m = (+g.hour % 24) * 60 + (+g.minute);
      return m >= 240 && m < 570 ? "pre" : m >= 570 && m < 960 ? "open" : m >= 960 && m < 1200 ? "post" : "closed";
    } catch (e) { return "open"; }
  }
  function nyMinutes(ms) { try { var p = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hour: "numeric", minute: "numeric", hour12: false }).formatToParts(new Date(ms)); var g = {}; p.forEach(function (x) { g[x.type] = x.value; }); return (+g.hour % 24) * 60 + (+g.minute); } catch (e) { return 0; } }
  // TradingView convention: the watchlist price is the regular-session price (live during the session, the
  // official close after it); pre-/post-market trades are shown separately in the details card.
  function applyLive(id) {
    var t = liveTicker(id), s = t && LIVE[t], q = Q[id];
    if (!s || !(s.price > 0)) return false;
    var o = {}; if (q && q.ok) for (var k in q) o[k] = q[k];
    if (o.mapped) return false;   // transformed economics rows keep their own basis
    var now = s.ts || Date.now(), phase = nyPhase(now), today = nyDate(now);
    var ltTs = s.lastTradeTs || s.updatedTs || 0, sessDate = ltTs ? nyDate(ltTs) : (s.volume > 0 ? today : null);
    var hasDay = s.volume > 0 && sessDate;
    var bankDate = q && q.ok ? (q.bar_last_date || q.last_date) : null;
    o.ok = true; o.bar_last_date = bankDate; o.ext = null;
    o.live_src = "Polygon snapshot via JustHodl proxy (may lag the tape by up to 15 min)";
    if (phase === "open" && hasDay && sessDate === today) {
      o.live = true; o.last = s.price; o.prev = s.prevClose || o.prev; o.chg = s.change; o.chg_pct = s.changePct;
    } else if (hasDay) {
      // session over: official close (the stored Polygon daily bar when it has today, else the snapshot's day close)
      var reg = bankDate === sessDate && q && q.ok ? +q.last : s.dayClose > 0 ? +s.dayClose : null;
      if (!(reg > 0)) reg = s.price;
      o.live = true; o.last = reg; o.prev = s.prevClose || o.prev;
      o.chg = o.prev ? reg - o.prev : s.change; o.chg_pct = o.prev ? (reg / o.prev - 1) * 100 : s.changePct;
      if (ltTs && nyDate(ltTs) === sessDate && nyMinutes(ltTs) >= 960 && Math.abs(s.price - reg) > 1e-9) o.ext = { kind: "Post-market", px: s.price, chg: s.price - reg, pct: (s.price / reg - 1) * 100, ts: ltTs };
      o.reg_src = bankDate === sessDate ? "official close (stored Polygon daily bar)" : "session close (Polygon snapshot day bar)";
    } else {
      // before the open (snapshot reset) or a weekend: keep the stored daily close; show pre-market trades apart
      if (!(q && q.ok)) return false;
      o.live = false;
      if (phase === "pre" && ltTs && nyDate(ltTs) === today && nyMinutes(ltTs) >= 240 && +q.last > 0) o.ext = { kind: "Pre-market", px: s.price, chg: s.price - q.last, pct: (s.price / q.last - 1) * 100, ts: ltTs };
      Q[id] = o; return !!o.ext;
    }
    o.day = { o: s.open, h: s.high, l: s.low, v: s.volume }; o.live_ts = ltTs || now;
    o.last_date = sessDate || o.last_date;
    if (!o.name && q && q.name) o.name = q.name;
    Q[id] = o; return true;
  }
  function liveQuotes(ids, force) {
    var want = {};
    ids.forEach(function (id) { var t = liveTicker(id); if (t && (force || !LIVEQ[t] || Date.now() - LIVEQ[t] > 30000)) (want[t] = want[t] || []).push(id); });
    var ts = Object.keys(want); if (!ts.length) return;
    for (var i = 0; i < ts.length; i += 50) (function (chunk) {
      chunk.forEach(function (t) { LIVEQ[t] = Date.now(); });
      root.fetch(PROXY + "/quotes?tickers=" + encodeURIComponent(chunk.join(","))).then(function (r) { return r.ok ? r.json() : {}; }).catch(function () { return {}; }).then(function (d) {
        var got = (d && d.tickers) || {}, now = (d && d.ts) || Date.now(), changed = [];
        chunk.forEach(function (t) { if (got[t]) { got[t].ts = now; LIVE[t] = got[t]; want[t].forEach(function (id) { if (applyLive(id)) changed.push(id); }); } });
        if (changed.length) paintQuotes(changed);
      });
    })(ts.slice(i, i + 50));
  }
  function liveTick() {
    if (!panel || doc.hidden || !panel.offsetParent) return;
    var ids = view.filter(function (r) { return !r.sec && liveTicker(r.id); }).map(function (r) { return r.id; }).slice(0, 300);
    if (ids.length) liveQuotes(ids);
  }

  // ------------------------------------------------------------------ DOM
  var panel, body, det, hdr, menuEl, sel = {}, anchor = null, focusIdx = -1, view = [], activeSym = "";
  function css() {
    if (doc.getElementById("jhwl-css")) return;
    var st = doc.createElement("style"); st.id = "jhwl-css";
    st.textContent = [
      "#watch.jhwl-on>:not(#jhwl):not(#w-split){display:none!important}",
      "#jhwl{--bg:#131722;--bg2:#1e222d;--bd:#2a2e39;--fg:#d1d4dc;--mut:#787b86;--hov:#2a2e39;--sel:#142e61;--act:#1c2a4a;--blue:#2962ff;--up:#089981;--dn:#f23645;display:none;flex-direction:column;height:100%;min-height:0;background:var(--bg);color:var(--fg);font:13px/1.3 -apple-system,BlinkMacSystemFont,'Trebuchet MS',Roboto,Ubuntu,sans-serif;position:relative;user-select:none}",
      "html[data-theme=light] #jhwl{--bg:#fff;--bg2:#f8f9fd;--bd:#e0e3eb;--fg:#131722;--mut:#787b86;--hov:#f0f3fa;--sel:#bbd9fb;--act:#e3effd}",
      "#watch.jhwl-on #jhwl{display:flex}",
      "#jhwl .wl-top{display:flex;align-items:center;gap:2px;padding:6px 6px 6px 10px;border-bottom:1px solid var(--bd);flex:0 0 auto}",
      "#jhwl .wl-name{display:flex;align-items:center;gap:4px;background:none;border:0;color:var(--fg);font-weight:600;font-size:14px;cursor:pointer;padding:5px 6px;border-radius:4px;min-width:0;flex:1;text-align:left}",
      "#jhwl .wl-name span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}",
      "#jhwl .wl-name:hover,#jhwl .wl-ib:hover{background:var(--hov)}",
      "#jhwl .wl-name i{font-style:normal;color:var(--mut);font-size:10px;flex:0 0 auto}",
      "#jhwl .wl-ib{width:30px;height:30px;flex:0 0 30px;display:inline-flex;align-items:center;justify-content:center;background:none;border:0;border-radius:4px;color:var(--fg);cursor:pointer;font-size:17px}",
      "#jhwl .wl-cols{display:grid;align-items:center;padding:0 8px 0 10px;height:28px;color:var(--mut);font-size:11px;border-bottom:1px solid var(--bd);flex:0 0 auto}",
      "#jhwl .wl-cols span{cursor:pointer;text-align:right;white-space:nowrap;padding:0 2px}",
      "#jhwl .wl-cols span:first-child{text-align:left}",
      "#jhwl .wl-cols span:hover{color:var(--fg)}",
      "#jhwl .wl-cols span.s{color:var(--fg)}",
      "#jhwl .wl-body{flex:1 1 auto;overflow-y:auto;overflow-x:hidden;min-height:60px;outline:none;scrollbar-width:thin}",
      "#jhwl .wl-row{display:grid;align-items:center;height:30px;padding:0 8px 0 10px;cursor:pointer;position:relative;border-left:2px solid transparent}",
      "#jhwl .wl-row.desc{height:40px}",
      "#jhwl .wl-row.miss{opacity:.62}",
      "#jhwl .wl-row.miss:hover,#jhwl .wl-row.miss.act,#jhwl .wl-row.miss.sel{opacity:1}",
      "#jhwl .wl-row.miss1{margin-top:22px;overflow:visible}",
      "#jhwl .wl-row.miss1::before{content:attr(data-miss);position:absolute;left:0;right:0;top:-20px;height:18px;line-height:18px;padding-left:10px;font-size:10.5px;letter-spacing:.02em;color:var(--mut);border-top:1px dashed var(--bd);pointer-events:none;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}",
      "#jhwl .wl-row:hover{background:var(--hov)}",
      "#jhwl .wl-row.act{background:var(--act);border-left-color:var(--blue)}",
      "#jhwl .wl-row.sel{background:var(--sel)}",
      "#jhwl .wl-row.foc{box-shadow:inset 0 0 0 1px var(--blue)}",
      "#jhwl .wl-sym{display:flex;align-items:center;gap:6px;min-width:0}",
      "#jhwl .wl-flag{width:10px;height:10px;flex:0 0 10px;border-radius:2px;border:1px solid transparent;cursor:pointer;margin-left:-4px}",
      "#jhwl .wl-row:hover .wl-flag:not([data-c]){border-color:var(--mut)}",
      "#jhwl .wl-logo{width:18px;height:18px;flex:0 0 18px;border-radius:50%;display:inline-flex;align-items:center;justify-content:center;font-size:10px;font-weight:700;color:#fff;font-style:normal}",
      "#jhwl .wl-tk{overflow:hidden;min-width:0}",
      "#jhwl .wl-tk b{display:block;font-weight:500;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}",
      "#jhwl .wl-tk small{display:block;color:var(--mut);font-size:11px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}",
      "#jhwl .wl-c{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums;padding:0 2px;overflow:hidden;text-overflow:ellipsis}",
      "#jhwl .up{color:var(--up)}#jhwl .dn{color:var(--dn)}#jhwl .na{color:var(--mut)}",
      "#jhwl .wl-x{position:absolute;right:4px;top:50%;transform:translateY(-50%);width:20px;height:20px;border:0;border-radius:3px;background:var(--bg2);color:var(--mut);cursor:pointer;display:none;font-size:14px;line-height:1}",
      "#jhwl .wl-row:hover .wl-x{display:block}",
      "#jhwl .wl-x:hover{color:var(--fg);background:var(--bd)}",
      // 2026-10-06: favourites bar, account button, info icon, renamed symbols, insights strip, rename dialog
      "#jhwl .wl-star{font-size:15px;color:var(--mut)}#jhwl .wl-star.on{color:#f7b500}",
      "#jhwl .wl-acct svg{width:17px;height:17px}#jhwl .wl-acct.on{color:#2962ff}",
      "#jhwl .wl-exp{display:flex;gap:4px;padding:4px 8px;border-bottom:1px solid var(--bd);overflow-x:auto;scrollbar-width:none;flex:0 0 auto}#jhwl .wl-exp:empty{display:none}#jhwl .wl-exp::-webkit-scrollbar{display:none}",
      "#jhwl .wl-exp button{flex:0 0 auto;max-width:150px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;height:24px;padding:0 9px;border:1px solid var(--bd);border-radius:12px;background:none;color:var(--fg);font:12px/22px inherit;cursor:pointer;display:inline-flex;align-items:center;gap:5px}",
      "#jhwl .wl-exp button:hover{background:var(--hov)}#jhwl .wl-exp button.on{background:var(--blue);border-color:var(--blue);color:#fff}#jhwl .wl-exp i{width:8px;height:8px;border-radius:2px;flex:0 0 8px}",
      "#jhwl .wl-info{position:absolute;right:26px;top:50%;transform:translateY(-50%);width:20px;height:20px;border:0;border-radius:50%;background:var(--bg2);color:var(--mut);cursor:pointer;display:none;padding:0;line-height:0}",
      "#jhwl .wl-info svg{width:14px;height:14px}#jhwl .wl-row:hover .wl-info{display:inline-flex;align-items:center;justify-content:center}#jhwl .wl-info:hover{color:var(--blue);background:var(--bd)}",
      "#jhwl .wl-logo{position:relative;overflow:hidden}#jhwl .wl-logo img{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;background:#fff;border-radius:50%}",
      "#jhwl .wl-tk b{display:flex!important;align-items:center;gap:4px}#jhwl .wl-tk b .t{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}",
      "#jhwl .wl-ed{flex:0 0 auto;width:11px;height:11px;color:#f0b90b;display:inline-flex}#jhwl .wl-ed svg{width:11px;height:11px}",
      "#jhwl .wl-tk sup{flex:0 0 auto;font-size:9px;color:#f0b90b;font-weight:600;vertical-align:super;margin-left:1px}",
      "#jhwl .wl-tk sup.wl-ntag{color:var(--mut);margin-left:3px;display:inline-flex}#jhwl .wl-row:hover sup.wl-ntag{color:var(--fg)}",
      "#jhwl .wl-tk sup.wl-er{font-size:9px;font-weight:700;margin-left:4px;padding:0 3px;border-radius:3px;border:1px solid #f0b90b;color:#f0b90b;line-height:12px;vertical-align:2px}#jhwl .wl-tk sup.wl-er.soon{background:#f0b90b;color:#131722}",
      "#jhwl .wl-c em.wl-gx{font-style:normal;font-size:9px;font-weight:700;margin-left:3px;padding:0 3px;border-radius:2px;background:#f0b90b;color:#131722}#jhwl .wl-c em.wl-gx.dn{background:#f23645;color:#fff}#jhwl .wl-c.soon{color:#f0b90b}",
      "#jhwl .wl-bell svg{width:17px;height:17px}.jhwl-menu{max-height:86vh;overflow-y:auto}#jhwl .wl-bell{position:relative}#jhwl .wl-bell em{position:absolute;top:1px;right:0;font-style:normal;font-size:9px;font-weight:700;min-width:13px;height:13px;line-height:13px;border-radius:7px;background:#f23645;color:#fff;padding:0 3px;display:none}#jhwl .wl-bell.on em{display:block}",
      ".jhwl-menu .wl-al{display:flex !important;gap:8px;align-items:flex-start;white-space:normal !important;text-align:left;line-height:1.35;max-width:330px}.jhwl-menu .wl-al span{flex:1}.jhwl-menu .wl-al small{display:block;color:#787b86;font-size:11px}.jhwl-menu .wl-al.new span{font-weight:600}",
      ".jhwl-menu .wl-al i.k{flex:0 0 8px;height:8px;border-radius:50%;margin-top:5px;background:#787b86}.jhwl-menu .wl-al i.k.golden{background:#089981}.jhwl-menu .wl-al i.k.death,.jhwl-menu .wl-al i.k.outflow{background:#f23645}.jhwl-menu .wl-al i.k.insider{background:#2962ff}",
      "#jhwl .wl-notes{margin:4px 0 14px;padding:10px 0 4px;border-top:1px solid var(--bd);border-bottom:1px solid var(--bd);user-select:text}",
      "#jhwl .wl-notes .nt-h{display:flex;align-items:center;gap:6px;margin-bottom:6px}#jhwl .wl-notes .nt-h b{font-size:14px}#jhwl .wl-notes .nt-c{color:var(--mut);font-size:12px;flex:1}",
      "#jhwl .wl-notes .nt-h button,#jhwl .wl-notes .nt-m button,#jhwl .wl-notes .nt-r button{background:none;border:1px solid var(--bd);color:var(--fg);border-radius:4px;padding:3px 8px;font:inherit;font-size:12px;cursor:pointer}",
      "#jhwl .wl-notes .nt-h button:hover,#jhwl .wl-notes .nt-m button:hover,#jhwl .wl-notes .nt-r button:hover{background:var(--hov)}#jhwl .wl-notes button.pri{background:var(--blue);border-color:var(--blue);color:#fff}",
      "#jhwl .wl-notes .nt-d,#jhwl-dlg .nt-d{color:var(--mut,#787b86);font-size:11px;text-transform:uppercase;letter-spacing:.05em;margin:10px 0 4px}",
      "#jhwl .wl-notes .nt-i{background:var(--bg2);border-radius:6px;padding:8px 10px;margin:0 0 6px}#jhwl .wl-notes .nt-t,#jhwl-dlg .nt-t{font-size:13px;line-height:1.45;word-wrap:break-word;overflow-wrap:anywhere}",
      "#jhwl .wl-notes .nt-t a,#jhwl-dlg .nt-t a{color:#5b8cff}#jhwl .wl-notes .nt-m{display:flex;gap:6px;align-items:center;margin-top:6px;color:var(--mut);font-size:11px}#jhwl .wl-notes .nt-m span{flex:1}",
      "#jhwl .wl-notes .nt-m button{opacity:0;padding:1px 6px;font-size:11px}#jhwl .wl-notes .nt-i:hover .nt-m button,#jhwl .wl-notes .nt-i:focus-within .nt-m button{opacity:1}",
      "#jhwl .wl-notes .nt-ed{margin:4px 0 8px}#jhwl .wl-notes textarea{width:100%;box-sizing:border-box;min-height:84px;resize:vertical;background:var(--bg);color:var(--fg);border:1px solid var(--blue);border-radius:6px;padding:8px;font:13px/1.45 inherit;outline:0}",
      "#jhwl .wl-notes .nt-r{display:flex;align-items:center;gap:6px;margin-top:6px;font-size:12px;color:var(--mut)}#jhwl .wl-notes .nt-r input{background:var(--bg);color:var(--fg);border:1px solid var(--bd);border-radius:4px;padding:2px 4px;font:inherit;color-scheme:dark}",
      "#jhwl .wl-notes .nt-e,#jhwl-dlg .nt-e{color:var(--mut,#787b86);font-size:12px;padding:4px 0 8px}",
      "#jhwl .wl-notes .nt-tv{margin-top:10px;border-top:1px solid var(--line,#2a2e39);padding-top:8px}#jhwl .wl-notes .nt-tvs{color:var(--mut,#787b86);font-size:11px}#jhwl .wl-notes .nt-old{border-left:2px solid #2962ff}#jhwl .wl-notes .nt-old .nt-t{max-height:240px;overflow:auto}",
      "#jhwl-dlg .nt-all .nt-x{display:block;padding:8px 10px;border-radius:6px;cursor:pointer;margin-bottom:4px;background:rgba(255,255,255,.03)}#jhwl-dlg .nt-all .nt-x:hover{background:rgba(41,98,255,.15)}#jhwl-dlg .nt-all .nt-x b{display:block;margin-bottom:3px}",
      "#jhwl .wl-c em.tk{font-style:normal}#jhwl .wl-c em.tk.up{color:#22ab94}#jhwl .wl-c em.tk.dn{color:#f7525f}",
      "#jhwl .wl-exp{gap:6px!important;padding:6px 8px!important}#jhwl .wl-exp button.ci{width:22px;height:22px;max-width:none;padding:0;justify-content:center;border-radius:50%;font-size:11px;font-weight:600;position:relative}",
      "#jhwl .wl-exp button.ci i{position:absolute;right:-1px;bottom:-1px;width:7px;height:7px;border-radius:50%;flex:none;border:1px solid var(--bg)}",
      "#jhwl .wl-tk b.al{font-weight:600}#jhwl .wl-tk b em{font-style:normal;color:var(--mut);font-weight:400;font-size:11px;margin-left:4px}",
      "#jhwl .wl-ins{border:1px solid var(--bd);border-radius:6px;padding:7px 8px;margin:6px 0 8px;font-size:12px}",
      "#jhwl .wl-ins h4{margin:0 0 4px;font-size:11px;font-weight:600;color:var(--mut);text-transform:uppercase;letter-spacing:.04em;display:flex;justify-content:space-between;gap:6px}#jhwl .wl-ins h4 span{font-weight:400;text-transform:none;letter-spacing:0}",
      "#jhwl .wl-ins .g{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px 8px;margin-bottom:6px}#jhwl .wl-ins .g div{min-width:0}#jhwl .wl-ins .g small{display:block;color:var(--mut);font-size:10px}#jhwl .wl-ins .g b{font-weight:500;white-space:nowrap}",
      "#jhwl .wl-ins .ln{color:var(--fg);margin:2px 0;line-height:1.35}#jhwl .wl-ins .mu{color:var(--mut);font-size:11px}#jhwl .wl-ins a{color:var(--blue);text-decoration:none}#jhwl .wl-ins a:hover{text-decoration:underline}",
      "#jhwl .wl-det h3 a.nfo{margin-left:auto;color:var(--mut);display:inline-flex}#jhwl .wl-det h3 a.nfo:hover{color:var(--blue)}#jhwl .wl-det h3 a.nfo svg{width:16px;height:16px}",
      "#jhwl-dlg .ed label{display:block;color:#787b86;font-size:12px;margin:10px 0 4px}#jhwl-dlg .ed .sw{display:flex;gap:8px;flex-wrap:wrap}#jhwl-dlg .ed .sw i{width:22px;height:22px;border-radius:4px;cursor:pointer;border:2px solid transparent;display:inline-flex;align-items:center;justify-content:center;font-style:normal;font-size:12px;color:#fff}#jhwl-dlg .ed .sw i.on{border-color:#d1d4dc}",
      "#jhwl-dlg .ed .src{font-size:12px;color:#787b86;margin-top:10px;word-break:break-all}#jhwl-dlg .li .st{background:none;border:0;color:#787b86;cursor:pointer;font-size:15px;padding:0 6px}#jhwl-dlg .li .st.on{color:#f7b500}",
      "#jhwl .wl-sec{display:flex;align-items:center;gap:6px;height:28px;padding:0 8px 0 8px;font-size:11px;font-weight:600;letter-spacing:.04em;text-transform:uppercase;color:var(--mut);cursor:pointer;position:relative;border-top:1px solid var(--bd)}",
      "#jhwl .wl-sec:hover{background:var(--hov);color:var(--fg)}",
      "#jhwl .wl-sec i{font-style:normal;display:inline-block;transition:transform .12s;width:10px}",
      "#jhwl .wl-sec.col i{transform:rotate(-90deg)}",
      "#jhwl .wl-sec em{font-style:normal;font-weight:400;opacity:.7}",
      "#jhwl .wl-sec:hover .wl-x{display:block}",
      "#jhwl .drop-a{box-shadow:inset 0 2px 0 var(--blue)}#jhwl .drop-b{box-shadow:inset 0 -2px 0 var(--blue)}",
      "#jhwl .wl-empty{padding:28px 16px;text-align:center;color:var(--mut)}",
      "#jhwl .wl-empty button{margin-top:10px;background:var(--blue);color:#fff;border:0;border-radius:4px;padding:7px 14px;cursor:pointer}",
      "#jhwl .wl-split{flex:0 0 5px;cursor:ns-resize;border-top:1px solid var(--bd);background:transparent}",
      "#jhwl .wl-split:hover{background:var(--blue)}",
      "#jhwl .wl-det{flex:0 0 auto;overflow:auto;padding:10px 12px 12px;border-top:0}",
      "#jhwl .wl-det h3{margin:0;font-size:15px;display:flex;align-items:center;gap:8px}",
      "#jhwl .wl-det .nm{color:var(--mut);font-size:12px;margin:2px 0 8px;overflow:hidden;text-overflow:ellipsis}",
      "#jhwl .wl-det .px{font-size:26px;font-weight:600;font-variant-numeric:tabular-nums}",
      "#jhwl .wl-det .ch{font-size:14px;margin-left:6px}",
      "#jhwl .wl-det .asof{color:var(--mut);font-size:11px;margin:2px 0 8px}",
      "#jhwl .wl-det .perf{display:grid;grid-template-columns:repeat(4,1fr);gap:4px;margin-top:8px}",
      "#jhwl .wl-det .perf div{background:var(--bg2);border-radius:4px;padding:5px 4px;text-align:center;font-size:12px}",
      "#jhwl .wl-det .perf small{display:block;color:var(--mut);font-size:10px}",
      "#jhwl .wl-det .kv{display:grid;grid-template-columns:auto 1fr;gap:3px 10px;margin-top:8px;font-size:12px}",
      "#jhwl .wl-det .kv span:nth-child(odd){color:var(--mut)}",
      "#jhwl .wl-det .acts{display:flex;gap:6px;margin-top:10px;flex-wrap:wrap}",
      "#jhwl .wl-det .acts button{background:var(--bg2);border:1px solid var(--bd);color:var(--fg);border-radius:4px;padding:4px 10px;cursor:pointer;font-size:12px}",
      "#jhwl .wl-det .acts button:hover{border-color:var(--blue)}",
      ".jhwl-menu{position:fixed;z-index:10040;min-width:220px;max-width:320px;max-height:75vh;overflow:auto;background:#1e222d;color:#d1d4dc;border:1px solid #363a45;border-radius:6px;box-shadow:0 8px 28px rgba(0,0,0,.5);padding:6px 0;font:13px/1.3 -apple-system,BlinkMacSystemFont,'Trebuchet MS',Roboto,sans-serif}",
      "html[data-theme=light] .jhwl-menu{background:#fff;color:#131722;border-color:#e0e3eb}",
      ".jhwl-menu button{display:flex;align-items:center;gap:10px;width:100%;text-align:left;background:none;border:0;color:inherit;padding:7px 14px;cursor:pointer;font:inherit}",
      ".jhwl-menu button:hover,.jhwl-menu button.f{background:#2a2e39}",
      "html[data-theme=light] .jhwl-menu button:hover{background:#f0f3fa}",
      ".jhwl-menu button kbd{margin-left:auto;color:#787b86;font:11px sans-serif}",
      ".jhwl-menu hr{border:0;border-top:1px solid #363a45;margin:5px 0}",
      ".jhwl-menu .lab{padding:6px 14px 3px;color:#787b86;font-size:11px;text-transform:uppercase;letter-spacing:.05em}",
      ".jhwl-menu .flags{display:flex;gap:8px;padding:6px 14px}",
      ".jhwl-menu .flags i{width:18px;height:18px;border-radius:3px;cursor:pointer;display:inline-block;border:2px solid transparent}",
      ".jhwl-menu .flags i.on,.jhwl-menu .flags i:hover{border-color:#fff}",
      ".jhwl-menu .chk{width:14px;display:inline-block;color:#2962ff}",
      "#jhwl-dlg{position:fixed;inset:0;z-index:10045;background:rgba(0,0,0,.45);display:flex;align-items:flex-start;justify-content:center}",
      "#jhwl-dlg .box{margin-top:9vh;width:min(560px,calc(100vw - 16px));max-height:76vh;display:flex;flex-direction:column;background:#1e222d;color:#d1d4dc;border:1px solid #363a45;border-radius:6px;box-shadow:0 12px 48px rgba(0,0,0,.55);font:13px/1.35 -apple-system,BlinkMacSystemFont,'Trebuchet MS',Roboto,sans-serif}",
      "html[data-theme=light] #jhwl-dlg .box{background:#fff;color:#131722;border-color:#e0e3eb}",
      "#jhwl-dlg .hd{display:flex;align-items:center;padding:14px 18px 8px}#jhwl-dlg .hd h2{flex:1;margin:0;font-size:19px;font-weight:600}",
      "#jhwl-dlg .hd button{background:none;border:0;color:#787b86;font-size:22px;cursor:pointer}",
      "#jhwl-dlg input[type=text]{margin:0 18px 10px;padding:8px 10px;background:transparent;border:1px solid #434651;border-radius:4px;color:inherit;font-size:14px;outline:none}",
      "#jhwl-dlg input[type=text]:focus{border-color:#2962ff}",
      "#jhwl-dlg .tabs{display:flex;gap:6px;padding:0 18px 8px;flex-wrap:wrap}",
      "#jhwl-dlg .tabs button{border:1px solid #434651;background:none;color:inherit;border-radius:16px;padding:4px 11px;cursor:pointer;font-size:12px}",
      "#jhwl-dlg .tabs button.on{background:#d1d4dc;color:#131722;border-color:#d1d4dc}",
      "#jhwl-dlg .ls{overflow:auto;flex:1;border-top:1px solid #2a2e39}",
      "#jhwl-dlg .li{display:flex;align-items:center;gap:10px;padding:8px 18px;cursor:pointer}",
      "#jhwl-dlg .li:hover,#jhwl-dlg .li.f{background:#2a2e39}",
      "html[data-theme=light] #jhwl-dlg .li:hover{background:#f0f3fa}",
      "#jhwl-dlg .li .n{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}",
      "#jhwl-dlg .li .n.on{color:#2962ff;font-weight:600}",
      "#jhwl-dlg .li small{color:#787b86;white-space:nowrap}",
      "#jhwl-dlg .li .del{visibility:hidden;background:none;border:0;color:#787b86;cursor:pointer;font-size:15px}",
      "#jhwl-dlg .li:hover .del{visibility:visible}",
      "#jhwl-dlg .li .del:hover{color:#f23645}",
      "#jhwl-dlg .ft{display:flex;gap:8px;padding:10px 18px;border-top:1px solid #2a2e39}",
      "#jhwl-dlg .ft button{background:#2962ff;color:#fff;border:0;border-radius:4px;padding:7px 14px;cursor:pointer}",
      "#jhwl-dlg .ft button.sec{background:none;border:1px solid #434651;color:inherit}",
      "#jhwl-dlg .sw{width:12px;height:12px;border-radius:3px;flex:0 0 12px}",
      /* 2026-12-22: at the top of the screen, over the toolbars; at the bottom it sat on the newest bars of the indicator window on a phone */
      "#jhwl-toast{position:fixed;left:50%;top:max(8px,env(safe-area-inset-top));transform:translateX(-50%);pointer-events:none;max-width:calc(100vw - 24px);background:#2a2e39;color:#fff;padding:8px 14px;border-radius:4px;font:13px sans-serif;z-index:10060;box-shadow:0 4px 18px rgba(0,0,0,.4);display:none}",
      "#jhwl-toast.on{display:block}",
      "#jhwl .wl-sum{display:flex;align-items:center;gap:8px;padding:3px 10px 4px;font-size:11px;color:var(--mut);border-bottom:1px solid var(--bd);font-variant-numeric:tabular-nums}#jhwl .wl-sum .up,#jhwl .wl-sum em.up{color:#089981}#jhwl .wl-sum .dn,#jhwl .wl-sum em.dn{color:#f23645}#jhwl .wl-sum em{font-style:normal}",
      "#jhwl .wl-c.hot{color:#ff9800;font-weight:600}",
      "#jhwl .wl-shut{display:none!important}@media(max-width:720px){#jhwl .wl-shut{display:inline-flex!important;font-size:20px}}",
      "#jhwl{container-type:inline-size}@container (max-width:360px){#jhwl.wl-many .wl-logo{display:none!important}}",
      "#jhwl .wl-rng{display:flex;align-items:center}#jhwl .wl-rng i{position:relative;display:block;width:100%;height:4px;border-radius:2px;background:linear-gradient(90deg,#f2364566,#78788055,#08998166)}#jhwl .wl-rng b{position:absolute;top:-3px;width:2px;height:10px;margin-left:-1px;border-radius:1px;background:var(--fg)}"
    ].join("\n");
    doc.head.appendChild(st);
  }
  function colsOn() { return COLS.filter(function (c) { return D.cols[c[0]]; }); }
  function gridTpl() {
    var w = { last: "minmax(54px,1fr)", chg: "minmax(44px,.8fr)", chgp: "minmax(52px,.8fr)", m1: "minmax(48px,.7fr)", m3: "minmax(48px,.7fr)", y1: "minmax(48px,.7fr)", date: "minmax(62px,.8fr)", spark: "56px", ma: "minmax(40px,.6fr)", ins: "minmax(52px,.8fr)", flow: "minmax(50px,.7fr)", er: "minmax(46px,.7fr)", vol: "minmax(46px,.7fr)", rvol: "minmax(40px,.6fr)", rng: "minmax(56px,.8fr)", ext: "minmax(50px,.7fr)" };
    return (colsOn().length > 3 ? "minmax(58px,1.1fr) " : "minmax(84px,1.6fr) ") + colsOn().map(function (c) { return w[c[0]]; }).join(" ");
  }

  function mount() {
    var w = doc.getElementById("watch");
    if (!w) return false;
    if (doc.getElementById("jhwl")) return true;
    css();
    panel = doc.createElement("div"); panel.id = "jhwl";
    panel.innerHTML =
      '<div class="wl-top"><button type="button" class="wl-name" data-a="listmenu" aria-haspopup="menu" title="Watchlist menu"><span></span><i>▼</i></button>' +
      '<button type="button" class="wl-ib wl-star" data-a="star" title="Add this list to favourites" aria-label="Favourite list" aria-pressed="false">☆</button>' +
      '<button type="button" class="wl-ib" data-a="add" title="Add symbol" aria-label="Add symbol">+</button>' +
      '<button type="button" class="wl-ib wl-acct" data-a="acct" title="Account" aria-label="Account and sync"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><circle cx="12" cy="8" r="4"/><path d="M4 21c1.5-4 4.5-6 8-6s6.5 2 8 6"/></svg></button>' +
      '<button type="button" class="wl-ib wl-bell" data-a="alerts" title="Signal alerts" aria-label="Signal alerts"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15z"/><path d="M10 20.5a2 2 0 0 0 4 0"/></svg><em></em></button>' +
      '<button type="button" class="wl-ib" data-a="settings" title="Columns & view settings" aria-label="Watchlist settings">⋯</button>' +
      '<button type="button" class="wl-ib wl-shut" data-a="shut" title="Close the watchlist" aria-label="Close the watchlist">×</button></div>' +
      '<div class="wl-exp" role="tablist" aria-label="Favourite watchlists"></div>' +
      '<div class="wl-cols" role="row"></div>' +
      '<div class="wl-sum" aria-label="Up and down count for this list"></div>' +
      '<div class="wl-body" tabindex="0" role="listbox" aria-label="Watchlist symbols" aria-multiselectable="true"></div>' +
      '<div class="wl-split" title="Drag to resize details"></div>' +
      '<div class="wl-det"></div>';
    w.appendChild(panel);
    w.classList.add("jhwl-on");
    body = panel.querySelector(".wl-body"); det = panel.querySelector(".wl-det"); hdr = panel.querySelector(".wl-cols");
    if (!liveTimer) liveTimer = setInterval(liveTick, 30000);
    if (!alertTimer) { setTimeout(alertPass, 12000); alertTimer = setInterval(alertPass, 30 * 60000); }
    wire(); paintBell();
    return true;
  }

  // ------------------------------------------------------------------ screener columns · earnings chip · signal alerts
  // Per-symbol scan records come from jh-tv-signals.js (moving averages, Form 4, industry ETF flow, earnings),
  // cached there for a few hours. Only visible rows are scanned, plus the whole list when it is sorted by a
  // scan column or checked for alerts (capped).
  var SCAN_COLS = { ma: 1, ins: 1, flow: 1, er: 1 }, SCQ = [], SCRUN = 0, SCWANT = {};
  function scanOf(id) { var t = infoTarget(id), S0 = root.JHTvSignals; return t && S0 && S0.scanCached ? S0.scanCached(t) : null; }
  function needScan(ids, force) {
    ids.forEach(function (id) { if (!infoTarget(id) || SCWANT[id] || (!force && scanOf(id))) return; SCWANT[id] = 1; SCQ.push(id); });
    pumpScan();
  }
  function pumpScan() {
    sigReady.then(function (S0) {
      if (!S0 || !S0.scan) return;
      while (SCRUN < 3 && SCQ.length) {
        var id = SCQ.shift(); SCRUN++;
        (function (id) {
          S0.scan(infoTarget(id), detBars).then(function (rec) { SCRUN--; delete SCWANT[id]; if (rec) { paintScan(id); checkAlerts(id, rec); } pumpScan(); },
            function () { SCRUN--; delete SCWANT[id]; pumpScan(); });
        })(id);
      }
    });
  }
  function moneyS(v) { if (v == null || !isFinite(v)) return "—"; var a = Math.abs(v), s = v < 0 ? "−" : v > 0 ? "+" : ""; return s + "$" + (a >= 1e9 ? (a / 1e9).toFixed(1) + "B" : a >= 1e6 ? (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M" : a >= 1e3 ? (a / 1e3).toFixed(0) + "K" : a.toFixed(0)); }
  function shortDate(s) { if (!s) return ""; var d = new Date(s + "T12:00:00Z"); return d.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" }); }
  function scanCell(id, k) {
    var r = scanOf(id);
    if (!infoTarget(id)) return '<span class="wl-c na" data-k="' + k + '">—</span>';
    if (!r) return '<span class="wl-c na" data-k="' + k + '" title="Scanning…">…</span>';
    var v = "—", cl = "", tt = "";
    if (k === "ma" && r.have) { v = r.above + "/" + r.have; cl = r.above >= r.have - 1 ? "up" : r.above <= 2 ? "dn" : ""; tt = "Above " + r.above + " of " + r.have + " moving averages (9–300 day)"; if (r.gx && r.gx.ago != null && r.gx.ago <= 10) { v += '<em class="wl-gx ' + (r.gx.up ? "up" : "dn") + '">' + (r.gx.up ? "GC" : "DC") + "</em>"; tt += " · " + (r.gx.up ? "golden" : "death") + " cross " + shortDate(r.gx.date); } }
    else if (k === "ins") { if (r.isEtf) { v = ""; tt = "Funds have no Form 4 filings"; } else if (r.ins) { v = r.ins.net === 0 ? "0" : moneyS(r.ins.net); cl = sgn(r.ins.net); tt = r.ins.nb + " buys, " + r.ins.ns + " sales in 90 days (SEC Form 4)"; } }
    else if (k === "flow" && r.flow) { v = r.flow.pct != null ? pct(r.flow.pct) : moneyS(r.flow.v); cl = sgn(r.flow.v); tt = (r.etf || "") + " last-week flow " + moneyS(r.flow.v) + (r.flow.pct != null ? " (" + pct(r.flow.pct) + " of AUM)" : "") + " · through " + r.flow.asof; }
    else if (k === "er" && r.earn && r.earn.next) { v = shortDate(r.earn.next); cl = r.earn.days != null && r.earn.days <= 7 ? "soon" : ""; tt = "Next earnings " + r.earn.next + " (in " + r.earn.days + " days)" + (r.earn.react != null ? " · last report reaction " + pct(r.earn.react) : ""); }
    return '<span class="wl-c ' + cl + '" data-k="' + k + '"' + (tt ? ' title="' + esc(tt) + '"' : "") + ">" + v + "</span>";
  }
  function erTag(id) {
    var r = scanOf(id); if (!r || !r.earn || !r.earn.next || r.earn.days == null || r.earn.days > 30 || r.earn.days < 0) return "";
    return '<sup class="wl-er' + (r.earn.days <= 7 ? " soon" : "") + '" title="Earnings ' + esc(shortDate(r.earn.next)) + " · in " + r.earn.days + " day" + (r.earn.days === 1 ? "" : "s") + (r.earn.react != null ? " · last report reaction " + pct(r.earn.react) : "") + '">E' + (r.earn.days <= 14 ? " " + r.earn.days + "d" : "") + "</sup>";
  }
  function paintScan(id) {
    if (!panel) return;
    body.querySelectorAll('.wl-row[data-id="' + cssEsc(id) + '"]').forEach(function (row) {
      Object.keys(SCAN_COLS).forEach(function (k) { var c = row.querySelector('.wl-c[data-k="' + k + '"]'); if (c) { var t = doc.createElement("div"); t.innerHTML = scanCell(id, k); c.replaceWith(t.firstChild); } });
      var tb = row.querySelector(".wl-tk b"); if (tb) { var o = tb.querySelector(".wl-er"); if (o) o.remove(); var e = erTag(id); if (e) tb.insertAdjacentHTML("beforeend", e); }
    });
    if (D.sort.col && SCAN_COLS[D.sort.col] && D.sort.dir) { clearTimeout(paintScan._t); paintScan._t = setTimeout(render, 600); }
  }
  function scanSort(id, c) {
    var r = scanOf(id); if (!r) return null;
    if (c === "ma") return r.have ? r.above + (r.gx && r.gx.up && r.gx.ago != null && r.gx.ago <= 10 ? 0.5 : 0) : null;
    if (c === "ins") return r.ins ? r.ins.net : null;
    if (c === "flow") return r.flow ? (r.flow.pct != null ? r.flow.pct : r.flow.v / 1e9) : null;
    if (c === "er") return r.earn && r.earn.days != null ? -r.earn.days : null;   // high-first sort = soonest first
    return null;
  }
  function scanList() { var L = cur(); if (!L) return; needScan(L.items.filter(function (s) { return !isSec(s); }).slice(0, 300)); }

  // alerts: golden/death crosses (last 2 sessions), insider cluster buying, big weekly outflows from the industry ETF
  var ALOG_KEY = "jh-tvwl-alerts", ASEEN_KEY = "jh-tvwl-alert-seen";
  function aCfg() { var c = D.alertCfg || {}; return { on: c.on !== false, cross: c.cross !== false, ins: c.ins !== false, flow: c.flow !== false, flowPct: c.flowPct > 0 ? +c.flowPct : 1, flowUsd: c.flowUsd > 0 ? +c.flowUsd : 500 }; }
  function aLog() { try { return JSON.parse(root.localStorage.getItem(ALOG_KEY) || "[]"); } catch (e) { return []; } }
  function aSeen() { try { return JSON.parse(root.localStorage.getItem(ASEEN_KEY) || "{}"); } catch (e) { return {}; } }
  function inLists(id) { return Object.keys(D.lists).some(function (k) { var L = D.lists[k]; return L && !L.flag && Array.isArray(L.items) && L.items.indexOf(id) >= 0; }); }
  function checkAlerts(id, r) {
    var c = aCfg(); if (!c.on || !r || !inLists(id)) return;
    var s = short(id), ev = [];
    if (c.cross && r.gx && r.gx.ago != null && r.gx.ago <= 2) ev.push({ k: "x:" + r.t + ":" + r.gx.date + ":" + (r.gx.up ? 1 : 0), kind: r.gx.up ? "golden" : "death", msg: s + ": " + (r.gx.up ? "golden cross" : "death cross") + " — 50-day crossed " + (r.gx.up ? "above" : "below") + " the 200-day on " + shortDate(r.gx.date) });
    if (c.ins && r.ins && r.ins.nb >= 2 && r.ins.net > 0 && (r.ins.buyers >= 2 || /CLUSTER_BUY/.test(r.ins.label))) ev.push({ k: "i:" + r.t + ":" + r.ins.nb, kind: "insider", msg: s + ": insider cluster buying — " + r.ins.nb + " open-market buys by " + Math.max(r.ins.buyers, 2) + "+ insiders in 90 days, net " + moneyS(r.ins.net) });
    if (c.flow && r.flow && r.flow.v < 0 && ((r.flow.pct != null && r.flow.pct <= -c.flowPct) || r.flow.v <= -c.flowUsd * 1e6)) ev.push({ k: "f:" + r.etf + ":" + r.flow.asof, kind: "outflow", msg: (r.isEtf ? s : s + "'s industry ETF " + r.etf) + ": big weekly outflow " + moneyS(r.flow.v) + (r.flow.pct != null ? " (" + pct(r.flow.pct) + " of AUM)" : "") + " through " + shortDate(r.flow.asof) });
    if (!ev.length) return;
    var seen = aSeen(), log = aLog(), fresh = ev.filter(function (e) { return !seen[e.k]; });
    if (!fresh.length) return;
    fresh.forEach(function (e) { seen[e.k] = Date.now(); log.unshift({ id: id, k: e.k, kind: e.kind, msg: e.msg, at: Date.now(), read: false }); });
    try { root.localStorage.setItem(ASEEN_KEY, JSON.stringify(seen)); root.localStorage.setItem(ALOG_KEY, JSON.stringify(log.slice(0, 200))); } catch (e) {}
    toast(fresh[0].msg + (fresh.length > 1 ? " (+" + (fresh.length - 1) + " more)" : ""));
    try { if (root.Notification && Notification.permission === "granted") fresh.forEach(function (e) { new Notification("JustHodl watchlist alert", { body: e.msg, tag: e.k }); }); } catch (e) {}
    paintBell();
  }
  function paintBell() {
    if (!panel) return; var b = panel.querySelector('[data-a="alerts"]'); if (!b) return;
    var n = aLog().filter(function (x) { return !x.read; }).length;
    b.querySelector("em").textContent = n ? (n > 99 ? "99+" : String(n)) : ""; b.classList.toggle("on", n > 0);
    b.title = n ? n + " new signal alert" + (n > 1 ? "s" : "") : "Signal alerts";
  }
  function alertsMenu(btn) {
    var r = btn.getBoundingClientRect(), c = aCfg(), log = aLog();
    function chk(on) { return '<span class="chk">' + (on ? "✓" : "") + "</span>"; }
    var perm = root.Notification ? Notification.permission : "unsupported";
    var html = '<div class="lab">Signal alerts · ' + (c.on ? "on" : "off") + "</div>" +
      (log.length ? log.slice(0, 25).map(function (x, i) { return '<button data-m="go" data-i="' + i + '" class="wl-al' + (x.read ? "" : " new") + '" title="' + esc(x.msg) + '"><i class="k ' + esc(x.kind) + '"></i><span>' + esc(x.msg) + "<small>" + esc(new Date(x.at).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })) + "</small></span></button>"; }).join("") : '<div class="lab" style="text-transform:none;letter-spacing:0">No alerts yet. Symbols in your lists are checked while this page is open.</div>') +
      '<hr><button data-m="on">' + chk(c.on) + "Alerts on</button>" +
      '<button data-m="cross">' + chk(c.cross) + "Golden / death crosses (50/200-day)</button>" +
      '<button data-m="ins">' + chk(c.ins) + "Insider cluster buying</button>" +
      '<button data-m="flow">' + chk(c.flow) + "Big weekly industry-ETF outflow (≥ " + c.flowPct + "% of AUM or $" + c.flowUsd + "M)</button>" +
      '<button data-m="thr">Change outflow threshold…</button>' +
      (perm === "default" ? '<button data-m="perm">Enable desktop notifications</button>' : perm === "granted" ? '<div class="lab" style="text-transform:none;letter-spacing:0">Desktop notifications enabled</div>' : "") +
      '<button data-m="now">Check this list now</button>' + (log.length ? '<button data-m="clear">Clear alerts</button>' : "");
    log.forEach(function (x) { x.read = true; }); try { root.localStorage.setItem(ALOG_KEY, JSON.stringify(log)); } catch (e) {}
    paintBell();
    function setC(k, v) { D.alertCfg = Object.assign({}, aCfg(), D.alertCfg || {}); D.alertCfg[k] = v; save(); }
    menu(r.right - 330, r.bottom + 4, html, function (m, b) {
      if (m === "go") { var x = log[+b.getAttribute("data-i")]; if (x) goChart(x.id); }
      if (m === "on" || m === "cross" || m === "ins" || m === "flow") { setC(m, !aCfg()[m]); b.querySelector(".chk").textContent = aCfg()[m] ? "✓" : ""; return true; }
      if (m === "thr") { var p = root.prompt("Alert when a week's outflow is at least this % of the ETF's assets:", String(c.flowPct)); if (p != null && +p > 0) setC("flowPct", +p); var u = root.prompt("…or at least this many US$ millions:", String(c.flowUsd)); if (u != null && +u > 0) setC("flowUsd", +u); }
      if (m === "perm") { try { Notification.requestPermission().then(function (s) { toast(s === "granted" ? "Desktop notifications enabled" : "Desktop notifications not allowed"); }); } catch (e) {} }
      if (m === "now") { var L = cur(); if (L) { needScan(L.items.filter(function (s) { return !isSec(s); }).slice(0, 300), true); toast("Checking " + Math.min(300, L.items.length) + " symbols…"); } }
      if (m === "clear") { try { root.localStorage.setItem(ALOG_KEY, "[]"); } catch (e) {} paintBell(); }
    });
  }
  // background pass over every list symbol (stocks / funds), every 30 minutes while the page is open
  var alertTimer = 0;
  function alertPass() {
    if (!aCfg().on || !D || !D.lists) return;
    var ids = [];
    Object.keys(D.lists).forEach(function (k) { var L = D.lists[k]; if (L && !L.flag && Array.isArray(L.items)) L.items.forEach(function (s) { if (!isSec(s) && infoTarget(s) && ids.indexOf(s) < 0) ids.push(s); }); });
    var S0 = root.JHTvSignals;
    ids.slice(0, 250).forEach(function (id) { var r = scanOf(id); if (r) checkAlerts(id, r); });
    needScan(ids.slice(0, 250));
  }

  // ------------------------------------------------------------------ rendering
  function buildView() {
    var L = cur(); view = [];
    if (!L) return view;
    var items = L.items, coll = D.collapsed[L.id] || {}, secIdx = -1, secTitle = "";
    // sections: an item "###NAME" opens a section until the next "###"
    var groups = [{ title: null, rows: [] }];
    items.forEach(function (s, i) {
      if (isSec(s)) { groups.push({ title: secName(s), idx: i, rows: [] }); return; }
      groups[groups.length - 1].rows.push({ id: s, idx: i });
    });
    var sc = D.sort.col, dir = D.sort.dir;
    groups.forEach(function (g) {
      if (g.title !== null) view.push({ sec: true, title: g.title, idx: g.idx, n: g.rows.length, col: !!coll[g.title] });
      if (g.title !== null && coll[g.title]) return;
      var rows = g.rows.slice();
      if (sc && dir) {
        rows.sort(function (a, b) {
          var A = sortVal(a.id, sc), B = sortVal(b.id, sc);
          if (A == null && B == null) return 0; if (A == null) return 1; if (B == null) return -1;
          return (A < B ? -1 : A > B ? 1 : 0) * dir;
        });
      }
      // Khalid, 2026-12-17: symbols with data on top (the S&P 500 first), symbols still loading next, and the ones
      // we could not find yet at the bottom. Stable: inside each tier the list's own (or the chosen sort's) order stays.
      rows.forEach(function (r, i) { r.t = rowTier(r.id); r.o = i; });
      rows.sort(function (a, b) { return a.t - b.t || a.o - b.o; });
      var miss = 0, nMiss = rows.filter(function (r) { return r.t === 3; }).length;
      rows.forEach(function (r) { r.miss1 = r.t === 3 && !miss++ ? nMiss : 0; view.push(r); });
    });
    return view;
  }
  // 0 = S&P 500 with data, 1 = has data, 2 = not asked yet / loading, 3 = no data found yet (still retried)
  var SPX_RE = /^(SPX|SPY|\^GSPC|\^SPX|SP500|SPX500|US500|SPXUSD|S&P ?500)$/i;
  function isSpxId(id) { var s = short(id); return SPX_RE.test(s) || SPX_RE.test(String(id)); }
  function rowTier(id) {
    var q = Q[id];
    if (q && q.ok) return isSpxId(id) ? 0 : 1;
    if (!q || (q.pending && !q.error) || inflight[id]) return 2;
    return 3;
  }
  // a row whose tier changed since the list was drawn moves to its place (one redraw for a burst of quotes)
  function tierMoved(ids) {
    if (!view.length) return false;
    var at = {}; view.forEach(function (r) { if (!r.sec) at[r.id] = r.t; });
    return ids.some(function (id) { return Object.prototype.hasOwnProperty.call(at, id) && at[id] !== rowTier(id); });
  }
  function sortVal(id, c) {
    if (c === "sym") return disp(id).toUpperCase();
    if (SCAN_COLS[c]) return scanSort(id, c);
    var q = Q[id]; if (!q || !q.ok) return null;
    if (c === "vol") return q.day && q.day.v || null;
    if (c === "rvol") return relVol(q);
    if (c === "rng") return dayPos(q);
    if (c === "ext") return q.ext ? q.ext.pct : null;
    return { last: q.last, chg: q.chg, chgp: q.chg_pct, m1: q.mom_pct, m3: q.qoq_pct, y1: q.yoy_pct, date: q.last_date }[c];
  }
  function cells(id) {
    var q = Q[id] || null, ok = q && q.ok;
    return colsOn().map(function (c) {
      var k = c[0], v, cl = "";
      if (SCAN_COLS[k]) return scanCell(id, k);
      if (!ok) return '<span class="wl-c na" data-k="' + k + '"' + (q && q.error ? ' title="' + esc(q.pending ? "Loading the full history the chart uses…" : q.error) + '"' : "") + ">" + (k === "spark" ? "" : (q && !q.pending ? "—" : "…")) + "</span>";
      if (k === "last") v = tickHtml(id, fmt(q.last), +q.last);
      else if (k === "chg") { v = (q.chg > 0 ? "+" : "") + fmt(q.chg); cl = sgn(q.chg); }
      else if (k === "chgp") { v = pct(q.chg_pct); cl = sgn(q.chg_pct); }
      else if (k === "m1") { v = pct(q.mom_pct); cl = sgn(q.mom_pct); }
      else if (k === "m3") { v = pct(q.qoq_pct); cl = sgn(q.qoq_pct); }
      else if (k === "y1") { v = pct(q.yoy_pct); cl = sgn(q.yoy_pct); }
      else if (k === "date") v = esc(q.last_date || "");
      else if (k === "spark") return '<span class="wl-c" data-k="spark">' + spark(q.spark, 52, 16) + "</span>";
      else if (k === "vol") { var dv = q.day && q.day.v; v = dv ? volS(dv) : "—"; if (!dv) cl = "na"; }
      else if (k === "rvol") { var rv = relVol(q); v = rv == null ? "—" : rv.toFixed(rv >= 10 ? 0 : 1) + "×"; cl = rv == null ? "na" : rv >= 1.5 ? "hot" : ""; }
      else if (k === "rng") return rangeCell(q);
      else if (k === "ext") { if (q.ext) { v = pct(q.ext.pct); cl = sgn(q.ext.pct); return '<span class="wl-c ' + cl + '" data-k="ext" title="' + esc(q.ext.kind + " " + fmt(q.ext.px)) + '">' + v + "</span>"; } v = ""; }
      return '<span class="wl-c ' + cl + '" data-k="' + k + '">' + v + "</span>";
    }).join("");
  }
  function spark(arr, w, h) {
    if (!Array.isArray(arr) || arr.length < 2) return "";
    var lo = Math.min.apply(null, arr), hi = Math.max.apply(null, arr), r = hi - lo || 1;
    var pts = arr.map(function (v, i) { return (i * (w / (arr.length - 1))).toFixed(1) + "," + (h - ((v - lo) / r) * (h - 2) - 1).toFixed(1); }).join(" ");
    var col = arr[arr.length - 1] >= arr[0] ? "#089981" : "#f23645";
    return '<svg width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + " " + h + '" aria-hidden="true"><polyline fill="none" stroke="' + col + '" stroke-width="1.3" points="' + pts + '"/></svg>';
  }
  function volS(v) { var a = Math.abs(v); return a >= 1e9 ? (v / 1e9).toFixed(2) + "B" : a >= 1e6 ? (v / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M" : a >= 1e3 ? (v / 1e3).toFixed(0) + "K" : String(Math.round(v)); }
  function relVol(q) { var v = q && q.day && q.day.v; return v && q.vavg ? v / q.vavg : null; }
  function dayPos(q) { var d = q && q.day; if (!d || !(d.h > d.l) || !(q.last > 0)) return null; return Math.max(0, Math.min(1, (q.last - d.l) / (d.h - d.l))); }
  function rangeCell(q) {
    var p = dayPos(q); if (p == null) return '<span class="wl-c na" data-k="rng">—</span>';
    return '<span class="wl-c wl-rng" data-k="rng" title="Day range ' + esc(fmt(q.day.l)) + " – " + esc(fmt(q.day.h)) + '"><i><b style="left:' + (p * 100).toFixed(1) + '%"></b></i></span>';
  }
  // Open a symbol in a chart of its own: a new tab in the desktop app, a new browser tab on the site.
  function openNewChart(id) {
    var t = chartTarget(id) || id;
    if (root.jhDesktop && typeof root.jhDesktop.openChart === "function") { root.jhDesktop.openChart(t, false); return; }
    root.open("/chart.html#s=" + encodeURIComponent(t), "_blank", "noopener");
  }
  // Breadth line under the headers: how many rows are up and down, and the average change.
  function paintSum() {
    var el = panel && panel.querySelector(".wl-sum"); if (!el) return;
    var up = 0, dn = 0, t = 0, n = 0;
    view.forEach(function (r) { if (r.sec) return; var q = Q[r.id]; if (!q || !q.ok || q.chg_pct == null || !isFinite(q.chg_pct)) return; n++; t += q.chg_pct; if (q.chg_pct > 0) up++; else if (q.chg_pct < 0) dn++; });
    if (!n) { el.innerHTML = ""; el.style.display = "none"; return; }
    var avg = t / n;
    el.style.display = "";
    el.innerHTML = '<span class="up">▲ ' + up + '</span><span class="dn">▼ ' + dn + "</span>" + (n - up - dn ? "<span>= " + (n - up - dn) + "</span>" : "") +
      '<i style="flex:1;display:flex;height:4px;border-radius:2px;overflow:hidden;background:var(--bd)"><b style="width:' + (up / n * 100).toFixed(1) + '%;background:#089981"></b><b style="width:' + (dn / n * 100).toFixed(1) + '%;background:#f23645;margin-left:auto"></b></i>' +
      '<span title="Average change of the ' + n + ' symbols with a quote">avg <em class="' + sgn(avg) + '">' + pct(avg) + "</em></span>";
  }
  var EDIT_SVG = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" aria-hidden="true"><path d="M4 20h4L19 9l-4-4L4 16v4z"/></svg>';
  // "D" like TradingView's delayed-data mark: a market symbol whose newest daily bar is older than the last weekday session
  function delayTag(id) {
    var ch = TCH[usTicker(id) || id];
    if (ch && ch.to && infoTarget(id)) return '<sup title="' + esc((ch.name || "This listing") + " changed its ticker to " + ch.to + " on " + ch.on) + '">now ' + esc(ch.to) + "</sup>";
    var q = Q[id]; if (!q || !q.ok || !q.last_date || !infoTarget(id) || q.live) return "";
    var d = new Date(), k = 0; d.setUTCHours(12, 0, 0, 0);
    do { d.setUTCDate(d.getUTCDate() - 1); k++; } while ((d.getUTCDay() === 0 || d.getUTCDay() === 6) && k < 5);
    if (Date.now() - Date.parse(q.last_date) > 30 * 864e5 && (q.freq || "D") === "D") return '<sup title="No longer trading under this ticker: last bar ' + esc(q.last_date) + '">ended</sup>';
    return q.last_date < d.toISOString().slice(0, 10) ? '<sup title="Delayed: newest bar is ' + esc(q.last_date) + '">D</sup>' : "";
  }
  // TradingView colours the digits that changed on the last tick
  var TICK = {};
  function tickHtml(id, v, last) {
    var t = TICK[id];
    if (!t) { TICK[id] = { s: v, n: last, i: -1, dir: "" }; return v; }
    if (t.s !== v) { var i = 0; while (i < v.length && v[i] === t.s[i]) i++; TICK[id] = t = { s: v, n: last, i: i, dir: last > t.n ? "up" : last < t.n ? "dn" : "" }; }
    return t.i >= 0 && t.dir ? esc(v.slice(0, t.i)) + '<em class="tk ' + t.dir + '">' + esc(v.slice(t.i)) + "</em>" : v;
  }
  function rowHtml(r, vi) {
    if (r.sec) {
      return '<div class="wl-sec' + (r.col ? " col" : "") + '" data-vi="' + vi + '" data-sec="' + esc(r.title) + '" draggable="true"><i>▾</i>' + esc(r.title) + " <em>" + r.n + '</em><button type="button" class="wl-x" data-a="delsec" title="Remove section (keep symbols)">×</button></div>';
    }
    var id = r.id, fl = D.flags[id], q = Q[id], s = short(id), al = aliasOf(id);
    var name = q && q.name ? q.name : ((root.JH_WL_NAMES || {})[id] || [])[0] || "";
    var cls = "wl-row" + (D.desc ? " desc" : "") + (sel[r.idx] ? " sel" : "") + (sameId(id, activeSym) || sameId(short(id), activeSym) ? " act" : "") + (vi === focusIdx ? " foc" : "") + (r.t === 3 ? " miss" : "") + (r.miss1 ? " miss1" : "");
    return '<div class="' + cls + '" data-vi="' + vi + '" data-id="' + esc(id) + '"' + (r.miss1 ? ' data-miss="No data found yet \u00b7 ' + r.miss1 + '"' : "") + ' role="option" aria-selected="' + (!!sel[r.idx]) + '" draggable="' + (!(D.sort.col && D.sort.dir)) + '" title="' + esc((al ? al + " · " : "") + id + (name ? " — " + name : "") + "\nDouble-click to rename or colour-tag") + '" style="grid-template-columns:' + gridTpl() + '">' +
      '<span class="wl-sym"><i class="wl-flag" data-a="flag"' + (fl ? ' data-c="' + fl + '" style="background:' + FLAG_HEX[fl] + '"' : "") + ' title="Flag"></i>' +
      '<i class="wl-logo" style="background:' + hashC(s) + '">' + esc(s.replace(/^[^A-Za-z0-9]+/, "").charAt(0).toUpperCase() || "?") + (infoTarget(id) ? '<img alt="" loading="lazy" src="https://images.financialmodelingprep.com/symbol/' + encodeURIComponent(infoTarget(id)) + '.png" onerror="this.remove()">' : "") + "</i>" +
      '<span class="wl-tk">' + (al ? '<b class="al"><span class="t">' + esc(al) + '</span><i class="wl-ed" title="Your name for ' + esc(id) + '">' + EDIT_SVG + "</i>" + delayTag(id) + noteTag(id) + erTag(id) + "</b>" + (D.desc ? "<small>" + esc(s + (name ? " · " + name : "")) + "</small>" : "") : '<b><span class="t">' + esc(s) + "</span>" + delayTag(id) + noteTag(id) + erTag(id) + "</b>" + (D.desc ? "<small>" + esc(name || id) + "</small>" : "")) + "</span></span>" +
      cells(id) + (infoTarget(id) ? '<button type="button" class="wl-info" data-a="info" title="Symbol overview: key stats, financials, holdings, ownership" aria-label="Overview of ' + esc(s) + '">' + INFO_SVG + "</button>" : "") + '<button type="button" class="wl-x" data-a="rm" title="Remove from watchlist" aria-label="Remove ' + esc(s) + '">×</button></div>';
  }
  function render() {
    if (!panel) return;
    var L = cur();
    panel.querySelector(".wl-name span").textContent = L ? L.name : "Watchlist";
    var fl = L && L.flag ? FLAG_HEX[L.flag] : null;
    panel.querySelector(".wl-name").style.color = fl || "";
    var stb = panel.querySelector('[data-a="star"]'), starred = D.stars.indexOf(D.active) >= 0;
    stb.textContent = starred ? "★" : "☆"; stb.classList.toggle("on", starred); stb.setAttribute("aria-pressed", String(starred));
    stb.title = starred ? "Remove this list from favourites" : "Add this list to favourites (shows in the bar below)";
    paintExpress(); paintAcct();
    // header
    var sc = D.sort.col, dir = D.sort.dir;
    function h(k, lab) { return '<span data-sort="' + k + '" class="' + (sc === k && dir ? "s" : "") + '">' + lab + (sc === k && dir ? (dir > 0 ? " ▲" : " ▼") : "") + "</span>"; }
    hdr.style.gridTemplateColumns = gridTpl();
    panel.classList.toggle("wl-many", colsOn().length > 3);
    hdr.innerHTML = h("sym", "Symbol") + colsOn().map(function (c) { return h(c[0], c[1]); }).join("");
    buildView();
    if (!L || !view.length) {
      body.innerHTML = '<div class="wl-empty">' + (L && L.flag ? "No symbols flagged " + esc(L.flag) + ". Click the flag square next to any symbol." : "This list is empty.") + '<br><button type="button" data-a="add">+ Add symbol</button></div>';
    } else body.innerHTML = view.map(rowHtml).join("");
    paintSum();
    observe();
    renderDetails();
  }
  function paintQuotes(ids) {
    if (!panel) return;
    ids.forEach(function (id) {
      body.querySelectorAll('.wl-row[data-id="' + cssEsc(id) + '"]').forEach(function (row) {
        var tmp = doc.createElement("div"); tmp.innerHTML = cells(id);
        row.querySelectorAll(".wl-c").forEach(function (c) { c.remove(); });
        var x = row.querySelector(".wl-x");
        Array.prototype.slice.call(tmp.children).forEach(function (c) { row.insertBefore(c, x); });
        var q = Q[id]; if (q && q.name) row.title = id + " — " + q.name;
        var tb = row.querySelector(".wl-tk b"); if (tb) { tb.querySelectorAll("sup").forEach(function (o) { o.remove(); }); var dt = delayTag(id) + noteTag(id) + erTag(id); if (dt) tb.insertAdjacentHTML("beforeend", dt); }
        if (D.desc && q && q.name) { var sm = row.querySelector(".wl-tk small"); if (sm) sm.textContent = aliasOf(id) ? short(id) + " · " + q.name : q.name; }
      });
      if (sameId(id, detId())) renderDetails();
    });
    clearTimeout(paintSum._t); paintSum._t = setTimeout(paintSum, 150);
    if ((D.sort.col && D.sort.dir && D.sort.col !== "sym") || tierMoved(ids)) { clearTimeout(paintQuotes._t); paintQuotes._t = setTimeout(reflow, 400); }
  }
  // redraw for a new order, but not while the reader is dragging a row or has a menu open
  var dragging = false;
  function reflow() {
    if (!panel) return;
    if (dragging || menuEl) { clearTimeout(paintQuotes._t); paintQuotes._t = setTimeout(reflow, 800); return; }
    render();
  }
  function cssEsc(s) { return root.CSS && CSS.escape ? CSS.escape(s) : String(s).replace(/["\\]/g, "\\$&"); }
  var io = null;
  function observe() {
    if (!root.IntersectionObserver) { requestQuotes(view.filter(function (r) { return !r.sec; }).map(function (r) { return r.id; })); return; }
    if (io) io.disconnect();
    io = new IntersectionObserver(function (ents) {
      var ids = [];
      ents.forEach(function (e) { if (e.isIntersecting) { var id = e.target.getAttribute("data-id"); if (id) ids.push(id); } });
      if (ids.length) requestQuotes(ids);
    }, { root: body, rootMargin: "200px 0px" });
    body.querySelectorAll(".wl-row").forEach(function (r) { io.observe(r); });
    // the whole list (up to 600 rows) is asked once, so found and not-found rows take their places without scrolling
    var L = cur();
    if (L && !L.flag && !(PREF[L.id] > Date.now() - 300000)) PREF[L.id] = Date.now(), setTimeout(function () { requestQuotes(L.items.filter(function (s) { return !isSec(s); }).slice(0, 600), true); }, 250);
  }
  function detId() {
    var L = cur(); if (!L) return activeSym;
    var inList = L.items.filter(function (s) { return !isSec(s) && (sameId(s, activeSym) || sameId(short(s), activeSym)); })[0];
    if (inList) return inList;
    var f = focusIdx >= 0 && view[focusIdx] && !view[focusIdx].sec ? view[focusIdx].id : null;
    return activeSym || f;
  }
  function renderDetails() {
    if (!det) return;
    var split = panel.querySelector(".wl-split");
    if (!D.details) { det.style.display = "none"; split.style.display = "none"; return; }
    det.style.display = ""; split.style.display = ""; det.style.height = Math.max(90, Math.min(D.detH, Math.round((panel.clientHeight || 600) * 0.45))) + "px";
    var id = detId(); if (!id) { det.innerHTML = ""; return; }
    var q = Q[id]; if (!q) { requestQuotes([id]); }
    var s = short(id), ok = q && q.ok;
    if (root.JHTvDetails && typeof root.JHTvDetails.render === "function") {
      // TradingView-style details card (jh-tv-details.js); re-rendered only when the symbol, quote or alias changes
      var it = infoTarget(id), sig = id + "|" + (q ? (q.ok ? "ok" : q.pending ? "p" : "e") : "n") + "|" + (aliasOf(id) || "") + "|" + (cur() ? cur().id : "");
      det.setAttribute("data-id", id);
      // same symbol, new price: repaint the header and ranges in place (keeps scroll position and any note being typed)
      if (det._sig === sig && det.querySelector(".tvd")) { if (q && q.ok && typeof root.JHTvDetails.update === "function") root.JHTvDetails.update(det, q); return; }
      det._sig = sig;
      var inList = cur() && cur().items.indexOf(id) >= 0;
      root.JHTvDetails.render(det, {
        id: id, sym: s, alias: aliasOf(id), color: hashC(s), q: q, info: it,
        name: (ok && q.name) || ((root.JH_WL_NAMES || {})[id] || [])[0] || id,
        insights: it ? (INS[it] && INS[it].html || '<div class="mu">Loading flows, fund changes and valuation…</div>') : "",
        bars: function () { return detBars(id); }, barsFor: function (sym) { return detBars(sym); }, sigReady: sigReady,
        act: {
          chart: function () { goChart(id); }, goto: function (sym) { goChart(sym); }, compare: function () { if (root.jhAddCompare) root.jhAddCompare(id); },
          rename: function () { editSym(id); }, flag: function () { var r0 = det.getBoundingClientRect(); flagMenu(r0.left + 12, r0.top + 40, id); },
          remove: function () { var L0 = cur(), i0 = L0 ? L0.items.indexOf(id) : -1; if (i0 >= 0) removeIdx([i0]); }
        }
      });
      det.insertAdjacentHTML("beforeend", (q && !ok && !q.pending ? '<div class="alts" data-for="' + esc(id) + '"><div class="asof">Looking for the same data under other names…</div></div>' : "") +
        '<div class="acts"><button type="button" data-a="dchart">Chart</button><button type="button" data-a="dcompare">Compare</button><button type="button" data-a="dflag">Flag</button><button type="button" data-a="dren">Rename</button>' + (inList ? '<button type="button" data-a="drm">Remove</button>' : '<button type="button" data-a="dadd">+ Add</button>') + "</div>");
      var insE = det.querySelector(".wl-ins"); if (insE) loadInsights(id, insE);
      var altE = det.querySelector(".alts"); if (altE) loadAlts(id, (q && q.name) || ((root.JH_WL_NAMES || {})[id] || [])[0] || "", altE);
      mountNotes(id);
      return;
    }
    det.innerHTML =
      '<h3><i class="wl-logo" style="background:' + hashC(s) + ';width:24px;height:24px;flex:0 0 24px;font-size:12px;border-radius:50%;display:inline-flex;align-items:center;justify-content:center;color:#fff;font-style:normal">' + esc(s.charAt(0).toUpperCase()) + "</i>" + esc(disp(id)) + (aliasOf(id) ? ' <span style="color:var(--mut);font-weight:400;font-size:12px">' + esc(s) + "</span>" : "") + (D.flags[id] ? '<i style="width:10px;height:10px;border-radius:2px;background:' + FLAG_HEX[D.flags[id]] + '"></i>' : "") +
        (infoTarget(id) ? '<a class="nfo" href="/symbol.html?s=' + encodeURIComponent(infoTarget(id)) + '" target="_blank" rel="noopener" title="Full overview: key stats, financials, holdings, ownership, flows">' + INFO_SVG + "</a>" : "") + "</h3>" +
      '<div class="nm" title="' + esc(id) + '">' + esc((ok && q.name) || ((root.JH_WL_NAMES || {})[id] || [])[0] || id) + "</div>" +
      (infoTarget(id) ? '<div class="wl-ins" data-ins="' + esc(id) + '">' + (INS[infoTarget(id)] && INS[infoTarget(id)].html || '<div class="mu">Loading flows, fund changes and valuation…</div>') + "</div>" : "") +
      (q && q.mapped ? '<div class="asof" style="color:#f0b90b">Mapped equivalent: ' + esc(q.mapped.id) + (q.mapped.mode && q.mapped.mode !== "price" ? " shown as " + esc({ yoy: "% change from year ago", mom: "% change from prior month", qoq: "% change from prior quarter", chg: "change from prior period" }[q.mapped.mode] || q.mapped.mode) : "") + " · " + esc(q.mapped.basis || "") + " · TradingView feed not available</div>" : "") +
      (ok ? '<div><span class="px">' + fmt(q.last) + '</span><span class="ch ' + sgn(q.chg) + '">' + (q.chg > 0 ? "+" : "") + fmt(q.chg) + " (" + pct(q.chg_pct) + ")</span>" + (q.unit ? ' <span style="color:var(--mut)">' + esc(q.unit) + "</span>" : "") + "</div>" +
        '<div class="asof">As of ' + esc(q.last_date || "?") + (q.freq ? " · " + esc(q.freq) : "") + (q.prev_date ? " · prev " + esc(q.prev_date) : "") + "</div>" +
        (Array.isArray(q.spark) ? '<div>' + spark(q.spark, Math.max(120, (panel.clientWidth || 300) - 28), 46) + "</div>" : "") +
        '<div class="perf"><div><small>1D</small><span class="' + sgn(q.chg_pct) + '">' + pct(q.chg_pct) + '</span></div><div><small>1M</small><span class="' + sgn(q.mom_pct) + '">' + pct(q.mom_pct) + '</span></div><div><small>3M</small><span class="' + sgn(q.qoq_pct) + '">' + pct(q.qoq_pct) + '</span></div><div><small>1Y</small><span class="' + sgn(q.yoy_pct) + '">' + pct(q.yoy_pct) + "</span></div></div>" +
        '<div class="kv"><span>Symbol</span><span>' + esc(id) + "</span><span>History</span><span>" + esc(q.first || "?") + " → " + esc(q.last_date || "?") + (q.n ? " · " + Number(q.n).toLocaleString("en-US") + " obs" : "") + "</span></div>"
        : '<div class="asof">' + (q && q.pending ? "Loading the full history the chart uses…" : q ? "No quote from the warehouse for this symbol" + (q.error ? ": " + esc(String(q.error).split("(")[0].slice(0, 140)) : "") : "Loading quote…") + "</div>" +
          (q ? '<div class="alts" data-for="' + esc(id) + '"><div class="asof">Looking for the same data under other names…</div></div>' : "")) +
      '<div class="acts"><button type="button" data-a="dchart">Chart</button><button type="button" data-a="dcompare">Compare</button><button type="button" data-a="dflag">Flag</button><button type="button" data-a="dren">Rename</button>' + (cur() && cur().items.indexOf(id) >= 0 ? '<button type="button" data-a="drm">Remove</button>' : '<button type="button" data-a="dadd">+ Add</button>') + "</div>";
    det.setAttribute("data-id", id);
    var insEl = det.querySelector(".wl-ins"); if (insEl) loadInsights(id, insEl);
    var altEl = det.querySelector(".alts"); if (altEl && !(q && q.pending)) loadAlts(id, (q && q.name) || ((root.JH_WL_NAMES || {})[id] || [])[0] || "", altEl);
  }

  // Same data under other names: the warehouse's own alternatives first, then a name search across every provider.
  var ALTS = {};
  function loadAlts(id, name, el) {
    var p = ALTS[id];
    if (!p) {
      var q1 = root.fetch(PROXY + "/series?id=" + encodeURIComponent(id)).then(function (r) { return r.json(); }).then(function (d) { return (d.alternatives || []).map(function (a) { return { id: a.id, name: a.note || a.id, why: "warehouse alternative" }; }); }).catch(function () { return []; });
      var nm = String(name || "").replace(/\(.*?\)/g, " ").trim();
      var q2 = nm.length >= 4 ? root.fetch(PROXY + "/symsearch?q=" + encodeURIComponent(nm.slice(0, 90)) + "&kind=series&limit=6").then(function (r) { return r.json(); }).then(function (d) { return (d.rows || []).map(function (r) { return { id: r.id, name: r.name || r.id, why: (r.provider_name || r.provider || "") + (r.first ? " · " + String(r.first).slice(0, 4) + "→" + String(r.last || "").slice(0, 4) : "") }; }); }).catch(function () { return []; }) : Promise.resolve([]);
      p = ALTS[id] = Promise.all([q1, q2]).then(function (a) { var seen = {}; return a[0].concat(a[1]).filter(function (x) { var k = String(x.id).toUpperCase(); if (seen[k] || k === String(id).toUpperCase()) return false; seen[k] = 1; return true; }).slice(0, 6); });
    }
    p.then(function (rows) {
      if (!el.isConnected) return;
      if (!rows.length) { el.innerHTML = '<div class="asof">No equivalent found in the warehouse under another name.</div>'; return; }
      el.innerHTML = '<div class="asof" style="margin-top:6px">Similar data you can chart (equivalence not verified):</div>' + rows.map(function (r) {
        return '<div class="alt" style="display:flex;gap:6px;align-items:center;padding:3px 0"><button type="button" data-a="altchart" data-alt="' + esc(r.id) + '" style="flex:1;min-width:0;text-align:left;background:none;border:0;color:var(--fg);cursor:pointer;padding:0" title="' + esc(r.id) + '"><b style="font-weight:500">' + esc(short(r.id)) + '</b> <span style="color:var(--mut);font-size:11px">' + esc(String(r.name).slice(0, 70)) + " · " + esc(r.why) + '</span></button><button type="button" data-a="altuse" data-alt="' + esc(r.id) + '" title="Replace ' + esc(short(id)) + ' with this in the list" style="background:var(--bg2);border:1px solid var(--bd);color:var(--fg);border-radius:4px;font-size:11px;cursor:pointer;padding:2px 6px">Use</button></div>';
      }).join("");
    });
  }

  // ------------------------------------------------------------------ mutations
  function add(id, meta) {
    id = norm(id); if (!id) return false;
    var L = cur();
    if (!L) { var nid = addList("Watchlist", []); D.active = nid; L = cur(); }
    if (L.flag) { D.flags[id] = L.flag; save(); render(); return true; }
    if (L.items.some(function (s) { return sameId(s, id); })) { flash(id); return "dup"; }
    L.items.push(id); save(); render(); flash(id);
    return true;
  }
  function flash(id) {
    setTimeout(function () {
      var row = body && body.querySelector('.wl-row[data-id="' + cssEsc(id) + '"]');
      if (row) { row.scrollIntoView({ block: "nearest" }); row.animate && row.animate([{ background: "rgba(41,98,255,.45)" }, { background: "transparent" }], { duration: 900 }); }
    }, 30);
  }
  function selectedIdx() { return Object.keys(sel).map(Number).filter(function (i) { return sel[i]; }).sort(function (a, b) { return a - b; }); }
  function removeIdx(idxs) {
    var L = cur(); if (!L || !idxs.length) return;
    noteTvDrop(L, idxs.map(function (i) { return L.items[i]; }));
    if (L.flag) { idxs.forEach(function (i) { delete D.flags[L.items[i]]; }); }
    else { var set = {}; idxs.forEach(function (i) { set[i] = 1; }); L.items = L.items.filter(function (_, i) { return !set[i]; }); }
    sel = {}; save(); render();
  }
  function moveIdx(idxs, to) {
    var L = cur(); if (!L || L.flag) return;
    var set = {}; idxs.forEach(function (i) { set[i] = 1; });
    var moving = idxs.map(function (i) { return L.items[i]; });
    var before = 0; idxs.forEach(function (i) { if (i < to) before++; });
    var rest = L.items.filter(function (_, i) { return !set[i]; });
    var at = Math.max(0, Math.min(rest.length, to - before));
    L.items = rest.slice(0, at).concat(moving, rest.slice(at));
    sel = {}; for (var k = 0; k < moving.length; k++) sel[at + k] = true;
    if (D.sort.dir) D.sort = { col: null, dir: 0 };
    save(); render();
  }
  function setFlag(id, color) { if (color) D.flags[id] = color; else delete D.flags[id]; save(); render(); }
  // TradingView ids → the chart's routes: spreads/ratios go to the expression engine (jh-chart-expr.js); plain US listings
  // drop their exchange prefix (the chart resolves AAPL, not NASDAQ:AAPL); everything else uses the reviewed watchlist route.
  function usTicker(id) {
    var m = /^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA|NYSEMKT|CBOE):([A-Z][A-Z0-9.]{0,6})$/i.exec(id);
    return m ? m[2].toUpperCase() : null;
  }
  function chartTarget(id) { var t = usTicker(id); return t ? nowCalled(t) : nowCalled(id); }
  // A stock or fund that changed its ticker (BK is BNY since May 2026) keeps its row; prices, chart and overview follow the new one.
  // data/ticker-changes.json holds only old tickers nobody else trades under today.
  var TCH = {};
  function nowCalled(t) { var x = TCH[t]; return x && x.to ? x.to : t; }
  function changesBoot() {
    getJSON("/data/ticker-changes.json").catch(function () { return getJSON(PROXY + "/data/ticker-changes.json"); }).then(function (d) {
      TCH = d && d.renamed || {}; if (!Object.keys(TCH).length) return;
      Object.keys(Q).forEach(function (id) { if (TCH[usTicker(id)]) { delete Q[id]; delete QT[id]; } });   // quoted before the list came: ask again under the new ticker
      if (body) render();
    }).catch(function () {});
  }
  var navAt = 0, lastSeen = "";
  function route(id) {
    if (/^ECONOMICS:/i.test(id) && !EMAP) { econMap().then(function () { route(id); }); return; }
    var mm = mapped(id);
    if (mm && typeof root.jhGoSymbol === "function") {
      var want = mm.mode || "price";
      if (root.jhGetView && root.jhSetMode) { if (mapModeSaved == null) mapModeSaved = root.jhGetView().mode; root.jhSetMode(want); }
      root.jhGoSymbol(mm.id, "chart");
      return;
    }
    if (mapModeSaved != null && root.jhSetMode) { root.jhSetMode(mapModeSaved); mapModeSaved = null; }
    var t = chartTarget(id), ex = root.JHChartExpr && root.JHChartExpr.isExpr(id);
    if (!ex && t === id && typeof root.jhWatchlistOpen === "function") root.jhWatchlistOpen(id);
    else if (typeof root.jhGoSymbol === "function") root.jhGoSymbol(t, "chart");
  }
  function goChart(id) {
    activeSym = id; navAt = Date.now();
    route(id); learnRoute(id);
    if (!body) return;
    body.querySelectorAll(".wl-row.act").forEach(function (r) { r.classList.remove("act"); });
    var row = body.querySelector('.wl-row[data-id="' + cssEsc(id) + '"]'); if (row) row.classList.add("act");
    renderDetails();
  }
  function exportText(L) {
    // TradingView format: comma separated, sections as ###NAME
    return L.items.join(",");
  }
  function parseImport(text) {
    return String(text || "").split(/[\s,;]+/).map(function (s) { return s.trim(); }).filter(Boolean);
  }

  // ------------------------------------------------------------------ menus & dialogs
  function closeMenu() { if (menuEl) { menuEl.remove(); menuEl = null; } doc.removeEventListener("mousedown", outside, true); }
  function outside(e) { if (menuEl && !menuEl.contains(e.target)) closeMenu(); }
  function menu(x, y, html, onAct) {
    closeMenu();
    menuEl = doc.createElement("div"); menuEl.className = "jhwl-menu"; menuEl.setAttribute("role", "menu"); menuEl.innerHTML = html;
    doc.body.appendChild(menuEl);
    var r = menuEl.getBoundingClientRect();
    menuEl.style.left = Math.max(4, Math.min(x, root.innerWidth - r.width - 6)) + "px";
    menuEl.style.top = Math.max(4, Math.min(y, root.innerHeight - r.height - 6)) + "px";
    menuEl.addEventListener("click", function (e) {
      var b = e.target.closest("[data-m]"); if (!b) return;
      var keep = onAct(b.getAttribute("data-m"), b);
      if (!keep) closeMenu();
    });
    menuEl.addEventListener("keydown", function (e) {
      e.stopPropagation();
      var bs = Array.prototype.slice.call(menuEl.querySelectorAll("button")), i = bs.indexOf(doc.activeElement);
      if (e.key === "Escape") { closeMenu(); body.focus(); }
      if (e.key === "ArrowDown") { e.preventDefault(); (bs[i + 1] || bs[0]).focus(); }
      if (e.key === "ArrowUp") { e.preventDefault(); (bs[i - 1] || bs[bs.length - 1]).focus(); }
    });
    setTimeout(function () { doc.addEventListener("mousedown", outside, true); var f = menuEl && menuEl.querySelector("button"); if (f) f.focus(); }, 0);
  }
  function listMenu(btn) {
    var r = btn.getBoundingClientRect(), L = cur();
    var rec = D.recent.filter(function (id) { return id !== D.active && (D.lists[id] || /^flag:/.test(id)); }).slice(0, 5);
    var fav = D.stars.indexOf(D.active) >= 0;
    var html =
      '<button data-m="fav">' + (fav ? "★ Remove from favourites" : "☆ Add to favourites") + "</button>" +
      (D.stars.length ? '<div class="lab">Favourites</div>' + D.stars.filter(function (id) { return D.lists[id] || /^flag:/.test(id); }).map(function (id) { return '<button data-m="go" data-id="' + esc(id) + '">★ ' + esc(listName(id)) + "</button>"; }).join("") : "") + "<hr>" +
      (L && !L.flag ? '<button data-m="addsec">Add section</button><hr>' : "") +
      '<button data-m="share">Copy list to clipboard</button>' +
      (L && !L.flag ? '<button data-m="copy">Make a copy…</button><button data-m="rename">Rename…</button>' : L ? '<button data-m="rename">Rename…</button>' : "") +
      '<button data-m="clear">Clear list</button>' +
      (L && !L.flag ? '<button data-m="delete">Delete list</button>' : "") +
      "<hr>" +
      '<button data-m="new">Create new list…</button>' +
      (L && !L.flag ? '<button data-m="upload">Upload list…</button>' : "") +
      '<button data-m="export">Export list…</button>' +
      "<hr>" +
      '<button data-m="open">Open list…<kbd>' + Object.keys(D.lists).length + "</kbd></button>" +
      (rec.length ? '<div class="lab">Recently used</div>' + rec.map(function (id) { var l = D.lists[id]; var nm = l ? l.name : (id.slice(5) + " list"); return '<button data-m="go" data-id="' + esc(id) + '">' + (l ? "" : '<i class="sw" style="width:10px;height:10px;border-radius:2px;background:' + FLAG_HEX[id.slice(5)] + '"></i>') + esc(nm) + "</button>"; }).join("") : "");
    menu(r.left, r.bottom + 4, html, function (m, b) {
      var L = cur();
      if (m === "go") setActive(b.getAttribute("data-id"));
      else if (m === "fav") toggleStar(D.active);
      else if (m === "addsec") { var n = root.prompt("Section name", "NEW SECTION"); if (n) { L.items.unshift("###" + n.trim().toUpperCase()); save(); render(); } }
      else if (m === "share") { var t = exportText(L); (navigator.clipboard ? navigator.clipboard.writeText(t) : Promise.reject()).then(function () { toast("Copied " + L.items.filter(function (s) { return !isSec(s); }).length + " symbols"); }, function () { root.prompt("Copy the list", t); }); }
      else if (m === "copy") { var n2 = root.prompt("Name of the copy", L.name + " (copy)"); if (n2) { var id = addList(n2, L.items, { front: true }); setActive(id); } }
      else if (m === "rename") { var n3 = root.prompt("Rename list", L.name); if (n3 && n3.trim()) {
        if (L.flag) { if (root.JHNames && root.JHNames.set) root.JHNames.set("l", "c:" + L.flag, n3.trim()); render(); }
        else { if (/^tv\d+$/.test(L.id) && root.JHNames && root.JHNames.set) { if (!L.tvName) L.tvName = L.name; root.JHNames.set("l", L.id.slice(2), n3.trim() === L.tvName ? "" : n3.trim()); } L.name = n3.trim(); save(); render(); }
      } }
      else if (m === "clear") { if (root.confirm("Remove all symbols from " + L.name + "?")) { if (L.flag) Object.keys(D.flags).forEach(function (s) { if (D.flags[s] === L.flag) delete D.flags[s]; }); else L.items = []; save(); render(); } }
      else if (m === "delete") deleteList(L.id);
      else if (m === "new") { var n4 = root.prompt("New list name", "Watchlist"); if (n4 && n4.trim()) { var nid = addList(n4.trim(), [], { front: true }); setActive(nid); } }
      else if (m === "upload") upload();
      else if (m === "export") download((L.name || "watchlist").replace(/[^\w.-]+/g, "_") + ".txt", exportText(L));
      else if (m === "open") openLists();
    });
  }
  function deleteList(id) {
    var L = D.lists[id]; if (!L) return;
    if (!root.confirm('Delete the list "' + L.name + '"? This cannot be undone.')) return;
    if (L.origin === "tradingview") { D.tvGone = D.tvGone || {}; D.tvGone[id] = 1; }
    delete D.lists[id]; D.order = D.order.filter(function (x) { return x !== id; }); D.recent = D.recent.filter(function (x) { return x !== id; });
    if (!D.order.length) addList("Watchlist", []);
    if (D.active === id) D.active = D.recent[0] && (D.lists[D.recent[0]] || /^flag:/.test(D.recent[0])) ? D.recent[0] : D.order[0];
    save(); render();
  }
  function upload() {
    var f = doc.createElement("input"); f.type = "file"; f.accept = ".txt,.csv,text/plain";
    f.onchange = function () {
      var file = f.files && f.files[0]; if (!file) return;
      file.text().then(function (t) {
        var items = parseImport(t); if (!items.length) { toast("No symbols found in file"); return; }
        var id = addList(file.name.replace(/\.(txt|csv)$/i, ""), items, { front: true }); setActive(id);
        toast("Imported " + items.filter(function (s) { return !isSec(s); }).length + " symbols");
      });
    };
    f.click();
  }
  function settingsMenu(btn) {
    var r = btn.getBoundingClientRect();
    function chk(on) { return '<span class="chk">' + (on ? "✓" : "") + "</span>"; }
    var html = '<div class="lab">Columns</div>' + COLS.map(function (c) { return '<button data-m="col" data-k="' + c[0] + '">' + chk(D.cols[c[0]]) + c[1] + "</button>"; }).join("") +
      '<hr><button data-m="desc">' + chk(D.desc) + "Show description</button>" +
      '<button data-m="det">' + chk(D.details) + "Show symbol details</button>" +
      '<hr><div class="lab">Sort</div><button data-m="sort" data-k="sym">Symbol A→Z</button><button data-m="sort" data-k="chgp">Change % (high first)</button>' +
      '<button data-m="sort" data-k="ma">Above most moving averages</button><button data-m="sort" data-k="ins">Insider net buying (most first)</button><button data-m="sort" data-k="flow">Industry ETF 1W flow (inflows first)</button><button data-m="sort" data-k="er">Next earnings (soonest first)</button>' +
      '<button data-m="sort" data-k="none">Custom order</button>' +
      '<hr><button data-m="refresh">Refresh quotes</button>';
    menu(r.right - 230, r.bottom + 4, html, function (m, b) {
      if (m === "col") { var k = b.getAttribute("data-k"); D.cols[k] = !D.cols[k]; save(); render(); if (D.cols[k] && SCAN_COLS[k]) observe(); b.querySelector(".chk").textContent = D.cols[k] ? "✓" : ""; return true; }
      if (m === "desc") { D.desc = !D.desc; save(); render(); }
      if (m === "det") { D.details = !D.details; save(); render(); }
      if (m === "sort") { var s = b.getAttribute("data-k"); D.sort = s === "none" ? { col: null, dir: 0 } : { col: s, dir: s === "sym" ? 1 : -1 }; if (SCAN_COLS[s]) { D.cols[s] = true; scanList(); } save(); render(); }
      if (m === "refresh") { QT = {}; observe(); toast("Refreshing quotes…"); }
    });
  }
  function rowMenu(x, y, vi) {
    var r = view[vi]; if (!r) return;
    if (r.sec) {
      menu(x, y, '<button data-m="rensec">Rename section…</button><button data-m="delsec">Remove section</button><button data-m="delsecall">Remove section and its symbols</button>', function (m) {
        var L = cur();
        if (m === "rensec") { var n = root.prompt("Rename section", r.title); if (n) { L.items[r.idx] = "###" + n.trim().toUpperCase(); save(); render(); } }
        if (m === "delsec") removeIdx([r.idx]);
        if (m === "delsecall") { var idx = [r.idx], j = r.idx + 1; while (j < L.items.length && !isSec(L.items[j])) idx.push(j++); removeIdx(idx); }
      });
      return;
    }
    if (!sel[r.idx]) { sel = {}; sel[r.idx] = true; anchor = r.idx; render(); }
    var idxs = selectedIdx(), n = idxs.length, others = D.order.filter(function (id) { return id !== D.active; });
    var html = '<button data-m="chart">Open chart<kbd>↵</kbd></button><button data-m="newtab">Open in a new chart tab<kbd>Mid-click</kbd></button><button data-m="compare">Add to compare</button>' +
      '<button data-m="edit">Rename & colour tag…<kbd>F2</kbd></button>' + (infoTarget(r.id) ? '<button data-m="info">Symbol overview ↗</button>' : "") + '<button data-m="note">Add note…</button>' +
      '<div class="lab">Flag</div><div class="flags">' + FLAGS.map(function (f) { return '<i data-m="flag" data-c="' + f[0] + '" class="' + (D.flags[r.id] === f[0] ? "on" : "") + '" style="background:' + f[1] + '" title="' + f[0] + '"></i>'; }).join("") + '</div><button data-m="unflag">Remove flag</button><hr>' +
      (cur().flag ? "" : '<button data-m="secabove">Add section above</button><button data-m="top">Move to top</button><button data-m="bottom">Move to bottom</button>') +
      '<button data-m="copyto">Add ' + (n > 1 ? n + " symbols" : "to another list") + "…</button>" +
      '<button data-m="copysym">Copy symbol' + (n > 1 ? "s" : "") + "</button><hr>" +
      '<button data-m="rm">Remove ' + (n > 1 ? n + " symbols" : "from watchlist") + "<kbd>Del</kbd></button>";
    menu(x, y, html, function (m, b) {
      var L = cur(), ids = idxs.map(function (i) { return L.items[i]; });
      if (m === "chart") goChart(r.id);
      else if (m === "newtab") ids.slice(0, 8).forEach(openNewChart);
      else if (m === "edit") editSym(r.id);
      else if (m === "info") openInfo(r.id);
      else if (m === "note") { activeSym = r.id; D.details = true; renderDetails(); var nh = det && det.querySelector(".wl-notes"); if (nh) { nh.innerHTML = notesCard(r.id, "new"); nh.scrollIntoView({ block: "nearest" }); var ta = nh.querySelector("textarea"); if (ta) ta.focus(); } }
      else if (m === "compare") ids.forEach(function (id) { if (root.jhAddCompare) root.jhAddCompare(id); else if (root.jhGoSymbol) root.jhGoSymbol(id, "compare"); });
      else if (m === "flag") { ids.forEach(function (id) { D.flags[id] = b.getAttribute("data-c"); }); save(); render(); }
      else if (m === "unflag") { ids.forEach(function (id) { delete D.flags[id]; }); save(); render(); }
      else if (m === "secabove") { var nm = root.prompt("Section name", "NEW SECTION"); if (nm) { L.items.splice(idxs[0], 0, "###" + nm.trim().toUpperCase()); sel = {}; save(); render(); } }
      else if (m === "top") moveIdx(idxs, 0);
      else if (m === "bottom") moveIdx(idxs, L.items.length);
      else if (m === "copyto") pickList(function (lid) { var T = D.lists[lid]; ids.forEach(function (id) { if (!T.items.some(function (s) { return sameId(s, id); })) T.items.push(id); }); save(); toast("Added " + ids.length + " to " + T.name); });
      else if (m === "copysym") { var t = ids.join(","); if (navigator.clipboard) navigator.clipboard.writeText(t).then(function () { toast("Copied"); }); }
      else if (m === "rm") removeIdx(idxs);
    });
  }
  function flagMenu(x, y, id) {
    menu(x, y, '<div class="flags">' + FLAGS.map(function (f) { return '<i data-m="flag" data-c="' + f[0] + '" class="' + (D.flags[id] === f[0] ? "on" : "") + '" style="background:' + f[1] + '" title="' + f[0] + '"></i>'; }).join("") + '</div><button data-m="unflag">Remove flag</button>', function (m, b) {
      if (m === "flag") { D.lastFlag = b.getAttribute("data-c"); setFlag(id, D.lastFlag); }
      if (m === "unflag") setFlag(id, null);
    });
  }
  function dlg(title, inner, onReady) {
    var old = doc.getElementById("jhwl-dlg"); if (old) old.remove();
    var d = doc.createElement("div"); d.id = "jhwl-dlg";
    d.innerHTML = '<div class="box" role="dialog" aria-modal="true" aria-label="' + esc(title) + '"><div class="hd"><h2>' + esc(title) + '</h2><button type="button" data-x aria-label="Close">×</button></div>' + inner + "</div>";
    doc.body.appendChild(d);
    function close() { d.remove(); body && body.focus(); }
    d.addEventListener("mousedown", function (e) { if (e.target === d) close(); });
    d.querySelector("[data-x]").onclick = close;
    d.addEventListener("keydown", function (e) { e.stopPropagation(); if (e.key === "Escape") close(); }, true);
    d.addEventListener("keypress", function (e) { e.stopPropagation(); }, true);
    onReady(d, close);
  }
  function openLists(pickMode, onPick) {
    var tab = "all";
    dlg(pickMode ? "Add to list" : "Watchlists", '<input type="text" placeholder="Search lists" aria-label="Search lists"><div class="tabs">' +
      [["all", "All lists"], ["mine", "Created lists"], ["tradingview", "TradingView"], ["flag", "Flagged lists"]].filter(function (t) { return !pickMode || t[0] !== "flag"; }).map(function (t) { return '<button type="button" data-t="' + t[0] + '" class="' + (t[0] === "all" ? "on" : "") + '">' + t[1] + "</button>"; }).join("") +
      '</div><div class="ls"></div><div class="ft"><button type="button" data-new>Create new list</button>' + (pickMode ? "" : '<button type="button" class="sec" data-up>Upload list</button>') + "</div>",
      function (d, close) {
        var inp = d.querySelector("input"), ls = d.querySelector(".ls"), f = 0, items = [];
        function draw() {
          var q = inp.value.trim().toLowerCase();
          items = [];
          if (tab === "flag" || (tab === "all" && !pickMode)) FLAGS.forEach(function (c) {
            var n = Object.keys(D.flags).filter(function (s) { return D.flags[s] === c[0]; }).length;
            var nm = colourName(c[0]);
            if (!q || nm.toLowerCase().indexOf(q) >= 0) items.push({ id: "flag:" + c[0], name: nm, n: n, sw: c[1] });
          });
          if (tab !== "flag") D.order.forEach(function (id) {
            var l = D.lists[id]; if (!l) return;
            if (tab === "mine" && l.origin === "tradingview") return;
            if (tab === "tradingview" && l.origin !== "tradingview") return;
            if (q && l.name.toLowerCase().indexOf(q) < 0) return;
            items.push({ id: id, name: l.name, n: l.items.filter(function (s) { return !isSec(s); }).length, origin: l.origin });
          });
          if (f >= items.length) f = Math.max(0, items.length - 1);
          ls.innerHTML = items.slice(0, 1500).map(function (it, i) {
            return '<div class="li' + (i === f ? " f" : "") + '" data-i="' + i + '">' + (it.sw ? '<i class="sw" style="background:' + it.sw + '"></i>' : "") + '<span class="n' + (it.id === D.active ? " on" : "") + '">' + esc(it.name) + "</span><small>" + it.n + (it.origin === "tradingview" ? " · TV" : "") + "</small>" + (!pickMode ? '<button type="button" class="st' + (D.stars.indexOf(it.id) >= 0 ? " on" : "") + '" data-star="' + esc(it.id) + '" title="' + (D.stars.indexOf(it.id) >= 0 ? "Remove from favourites" : "Add to favourites") + '">' + (D.stars.indexOf(it.id) >= 0 ? "★" : "☆") + "</button>" : "") + (!it.sw && !pickMode ? '<button type="button" class="del" data-del="' + esc(it.id) + '" title="Delete list">🗑</button>' : "") + "</div>";
          }).join("") || '<div class="li"><span class="n" style="color:#787b86">No lists match</span></div>';
        }
        function choose(it) { if (!it) return; close(); if (pickMode) onPick(it.id); else setActive(it.id); }
        inp.oninput = function () { f = 0; draw(); };
        d.querySelector(".tabs").onclick = function (e) { var b = e.target.closest("[data-t]"); if (!b) return; tab = b.getAttribute("data-t"); d.querySelectorAll(".tabs button").forEach(function (x) { x.classList.toggle("on", x === b); }); f = 0; draw(); };
        ls.onclick = function (e) {
          var stb = e.target.closest("[data-star]"); if (stb) { e.stopPropagation(); toggleStar(stb.getAttribute("data-star")); draw(); return; }
          var del = e.target.closest("[data-del]"); if (del) { e.stopPropagation(); deleteList(del.getAttribute("data-del")); draw(); return; }
          var li = e.target.closest("[data-i]"); if (li) choose(items[+li.getAttribute("data-i")]);
        };
        inp.addEventListener("keydown", function (e) {
          if (e.key === "ArrowDown") { e.preventDefault(); f = Math.min(items.length - 1, f + 1); draw(); var el = ls.querySelector(".li.f"); if (el) el.scrollIntoView({ block: "nearest" }); }
          if (e.key === "ArrowUp") { e.preventDefault(); f = Math.max(0, f - 1); draw(); var el2 = ls.querySelector(".li.f"); if (el2) el2.scrollIntoView({ block: "nearest" }); }
          if (e.key === "Enter") { e.preventDefault(); choose(items[f]); }
        });
        d.querySelector("[data-new]").onclick = function () { var n = root.prompt("New list name", "Watchlist"); if (n && n.trim()) { var id = addList(n.trim(), [], { front: true }); save(); close(); if (pickMode) onPick(id); else setActive(id); } };
        var up = d.querySelector("[data-up]"); if (up) up.onclick = function () { close(); upload(); };
        draw(); inp.focus();
      });
  }
  function pickList(cb) { openLists(true, cb); }

  // ------------------------------------------------------------------ events
  function rowFromEvent(e) { return e.target.closest(".wl-row,.wl-sec"); }
  function wire() {
    panel.addEventListener("click", function (e) {
      var a = e.target.closest("[data-a]"), act = a && a.getAttribute("data-a");
      if (act === "listmenu") { listMenu(a); return; }
      if (act === "add") { openAdd(); return; }
      if (act === "settings") { settingsMenu(a); return; }
      if (act === "shut") { if (root.jhWatchUnpin) root.jhWatchUnpin(); else if (root.jhWatchSet) root.jhWatchSet(false); return; } // on a phone the list lies over the button that opened it
      if (act === "alerts") { alertsMenu(a); return; }
      if (act === "star") { toggleStar(D.active); return; }
      if (act === "acct") { acctMenu(a); return; }
      if (act === "exp") { setActive(a.getAttribute("data-id")); return; }
      if (act === "dren") { editSym(det.getAttribute("data-id")); return; }
      if (act === "info") { e.stopPropagation(); var rw = a.closest(".wl-row"); if (rw) openInfo(rw.getAttribute("data-id")); return; }
      if (act === "dchart") { goChart(det.getAttribute("data-id")); return; }
      if (act === "dcompare") { var did = det.getAttribute("data-id"); if (root.jhAddCompare) root.jhAddCompare(did); return; }
      if (act === "dflag") { var r0 = a.getBoundingClientRect(); flagMenu(r0.left, r0.bottom + 4, det.getAttribute("data-id")); return; }
      if (act === "drm") { var L0 = cur(), i0 = L0.items.indexOf(det.getAttribute("data-id")); if (i0 >= 0) removeIdx([i0]); return; }
      if (act === "dadd") { add(det.getAttribute("data-id")); return; }
      if (act === "altchart") { var aid = a.getAttribute("data-alt"); if (root.jhGoSymbol) root.jhGoSymbol(aid, "chart"); return; }
      if (act === "altuse") {
        var L1 = cur(), from = det.getAttribute("data-id"), to = a.getAttribute("data-alt"), ix = L1 && !L1.flag ? L1.items.indexOf(from) : -1;
        if (ix >= 0) { L1.items[ix] = to; if (D.flags[from]) { D.flags[to] = D.flags[from]; } save(); render(); toast("Replaced " + short(from) + " with " + short(to)); goChart(to); }
        return;
      }
      var srt = e.target.closest("[data-sort]");
      if (srt) {
        var k = srt.getAttribute("data-sort");
        if (D.sort.col !== k) D.sort = { col: k, dir: k === "sym" ? 1 : -1 };
        else if (D.sort.dir === (k === "sym" ? 1 : -1)) D.sort.dir = -D.sort.dir;
        else D.sort = { col: null, dir: 0 };
        if (SCAN_COLS[k] && D.sort.dir) scanList();
        save(); render(); return;
      }
      var row = rowFromEvent(e); if (!row) return;
      var vi = +row.getAttribute("data-vi"), r = view[vi]; if (!r) return;
      if (r.sec) {
        if (act === "delsec") { removeIdx([r.idx]); return; }
        var L = cur(); D.collapsed[L.id] = D.collapsed[L.id] || {}; D.collapsed[L.id][r.title] = !D.collapsed[L.id][r.title]; save(); render(); return;
      }
      if (act === "rm") { removeIdx(sel[r.idx] ? selectedIdx() : [r.idx]); return; }
      if (act === "flag") {
        e.stopPropagation();
        if (D.flags[r.id]) { setFlag(r.id, null); } else { var c = D.lastFlag || "red"; setFlag(r.id, c); }
        return;
      }
      focusIdx = vi;
      if (e.shiftKey && anchor != null) {
        sel = {}; var a1 = Math.min(anchor, vi), b1 = Math.max(anchor, vi);
        for (var i = a1; i <= b1; i++) if (view[i] && !view[i].sec) sel[view[i].idx] = true;
        render(); return;
      }
      if (e.ctrlKey || e.metaKey) { sel[r.idx] = !sel[r.idx]; anchor = vi; render(); return; }
      sel = {}; sel[r.idx] = true; anchor = vi;
      body.querySelectorAll(".wl-row.sel,.wl-row.foc").forEach(function (x) { x.classList.remove("sel", "foc"); });
      row.classList.add("sel", "foc");
      goChart(r.id);
      body.focus({ preventScroll: true });
    });
    panel.addEventListener("auxclick", function (e) {
      if (e.button !== 1) return;
      var row = rowFromEvent(e); if (!row || e.target.closest("[data-a]")) return; var r = view[+row.getAttribute("data-vi")];
      if (r && !r.sec) { e.preventDefault(); openNewChart(r.id); }
    });
    panel.addEventListener("mousedown", function (e) { if (e.button === 1 && rowFromEvent(e)) e.preventDefault(); });
    panel.addEventListener("dblclick", function (e) {
      var row = rowFromEvent(e); if (!row) return; var r = view[+row.getAttribute("data-vi")];
      if (r && r.sec) { var n = root.prompt("Rename section", r.title); if (n) { cur().items[r.idx] = "###" + n.trim().toUpperCase(); save(); render(); } }
      else if (r && !e.target.closest("[data-a]")) editSym(r.id);
    });
    panel.addEventListener("contextmenu", function (e) {
      var fl = e.target.closest(".wl-flag");
      var row = rowFromEvent(e); if (!row) return;
      e.preventDefault();
      var vi = +row.getAttribute("data-vi");
      if (fl && view[vi] && !view[vi].sec) { flagMenu(e.clientX, e.clientY, view[vi].id); return; }
      rowMenu(e.clientX, e.clientY, vi);
    });
    body.addEventListener("keydown", function (e) {
      var k = e.key;
      if (k === "F2" && view[focusIdx] && !view[focusIdx].sec) { e.preventDefault(); editSym(view[focusIdx].id); return; }
      if (["ArrowDown", "ArrowUp", "Delete", "Backspace", "Enter", "Home", "End"].indexOf(k) < 0 && !(k === "a" && (e.ctrlKey || e.metaKey))) return;
      e.preventDefault(); e.stopPropagation();
      if (k === "a") { sel = {}; view.forEach(function (r) { if (!r.sec) sel[r.idx] = true; }); render(); return; }
      if (k === "Delete" || k === "Backspace") { var s = selectedIdx(); if (s.length) removeIdx(s); return; }
      var rows = view.map(function (r, i) { return r.sec ? -1 : i; }).filter(function (i) { return i >= 0; });
      if (!rows.length) return;
      var p = rows.indexOf(focusIdx);
      if (k === "Enter") { if (view[focusIdx]) goChart(view[focusIdx].id); return; }
      if (k === "Home") p = 0; else if (k === "End") p = rows.length - 1;
      else p = p < 0 ? 0 : Math.max(0, Math.min(rows.length - 1, p + (k === "ArrowDown" ? 1 : -1)));
      focusIdx = rows[p];
      var r = view[focusIdx];
      if (e.shiftKey) { sel[r.idx] = true; } else { sel = {}; sel[r.idx] = true; anchor = focusIdx; }
      body.querySelectorAll(".wl-row.sel,.wl-row.foc").forEach(function (x) { x.classList.remove("sel", "foc"); });
      body.querySelectorAll(".wl-row").forEach(function (x) { var i = +x.getAttribute("data-vi"); var rr = view[i]; if (rr && sel[rr.idx]) x.classList.add("sel"); if (i === focusIdx) { x.classList.add("foc"); x.scrollIntoView({ block: "nearest" }); } });
      if (!e.shiftKey) goChart(r.id);
    });
    // drag & drop (multi-select aware)
    var dragIdx = null;
    body.addEventListener("dragstart", function (e) {
      var row = rowFromEvent(e); if (!row) return;
      var r = view[+row.getAttribute("data-vi")]; if (!r) return;
      if (r.sec) { var L = cur(); dragIdx = [r.idx]; var j = r.idx + 1; while (j < L.items.length && !isSec(L.items[j])) dragIdx.push(j++); }
      else dragIdx = sel[r.idx] ? selectedIdx() : [r.idx];
      e.dataTransfer.effectAllowed = "move"; dragging = true;
      try { e.dataTransfer.setData("text/plain", dragIdx.map(function (i) { return cur().items[i]; }).join(",")); } catch (x) {}
    });
    body.addEventListener("dragover", function (e) {
      if (!dragIdx) return; e.preventDefault();
      body.querySelectorAll(".drop-a,.drop-b").forEach(function (x) { x.classList.remove("drop-a", "drop-b"); });
      var row = rowFromEvent(e); if (!row) return;
      var rc = row.getBoundingClientRect(); row.classList.add(e.clientY < rc.top + rc.height / 2 ? "drop-a" : "drop-b");
      var br = body.getBoundingClientRect(); if (e.clientY < br.top + 24) body.scrollTop -= 12; else if (e.clientY > br.bottom - 24) body.scrollTop += 12;
    });
    body.addEventListener("dragleave", function (e) { if (!body.contains(e.relatedTarget)) body.querySelectorAll(".drop-a,.drop-b").forEach(function (x) { x.classList.remove("drop-a", "drop-b"); }); });
    body.addEventListener("drop", function (e) {
      if (!dragIdx) return; e.preventDefault();
      var row = rowFromEvent(e), L = cur(), to = L.items.length;
      if (row) {
        var r = view[+row.getAttribute("data-vi")], rc = row.getBoundingClientRect(), after = e.clientY >= rc.top + rc.height / 2;
        to = r.idx + (after ? 1 : 0);
        if (r.sec && after) to = r.idx + 1;
      }
      body.querySelectorAll(".drop-a,.drop-b").forEach(function (x) { x.classList.remove("drop-a", "drop-b"); });
      var d = dragIdx; dragIdx = null; dragging = false;
      if (d.indexOf(to) >= 0 && d.length === 1) return;
      moveIdx(d, to);
    });
    body.addEventListener("dragend", function () { dragIdx = null; dragging = false; body.querySelectorAll(".drop-a,.drop-b").forEach(function (x) { x.classList.remove("drop-a", "drop-b"); }); });
    // details splitter
    var sp = panel.querySelector(".wl-split");
    sp.addEventListener("pointerdown", function (e) {
      e.preventDefault(); var y0 = e.clientY, h0 = D.detH; sp.setPointerCapture(e.pointerId);
      function mv(ev) { D.detH = Math.max(90, Math.min(panel.clientHeight - 120, h0 - (ev.clientY - y0))); det.style.height = D.detH + "px"; }
      function up() { sp.removeEventListener("pointermove", mv); sp.removeEventListener("pointerup", up); save(); renderDetails(); }
      sp.addEventListener("pointermove", mv); sp.addEventListener("pointerup", up);
    });
  }
  function openAdd() {
    if (root.JHUniSearch) root.JHUniSearch.open({ dest: "add" });
    else { var s = root.prompt("Add symbol"); if (s) add(s); }
  }

  // Show our panel for the Watchlist rail button; give Details/News/Alerts back to the legacy panel.
  function railHook() {
    doc.addEventListener("click", function (e) {
      var b = e.target.closest("#rrail [data-rail], [data-rail]"); if (!b) return;
      var w = doc.getElementById("watch"); if (!w) return;
      var r = b.getAttribute("data-rail");
      if (r === "watch") w.classList.add("jhwl-on"); else w.classList.remove("jhwl-on");
    }, true);
  }
  function trackActive() {
    setInterval(function () {
      var a = root.jhActive || "";
      if (a && a !== lastSeen) {
        lastSeen = a;
        if (Date.now() - navAt < 20000) { if (body) renderDetails(); return; } // the chart shows the row just picked (possibly under a resolved id)
        if (a === activeSym) return;
        activeSym = a;
        if (body) {
          body.querySelectorAll(".wl-row.act").forEach(function (r) { r.classList.remove("act"); });
          body.querySelectorAll(".wl-row").forEach(function (r) { var id = r.getAttribute("data-id"); if (sameId(id, a) || sameId(short(id), a)) r.classList.add("act"); });
          renderDetails();
        }
      }
    }, 600);
    setInterval(function () { if (panel && !doc.hidden && doc.getElementById("watch") && doc.getElementById("watch").classList.contains("is-open")) observe(); }, 60000);
  }
  // Global shortcut like TradingView: Alt+W adds the current chart symbol to the active list.
  function keys() {
    doc.addEventListener("keydown", function (e) {
      if (e.altKey && !e.ctrlKey && !e.metaKey && (e.key === "w" || e.key === "W" || e.code === "KeyW")) {
        var t = e.target; if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.isContentEditable)) return;
        e.preventDefault(); var a = root.jhActive; if (a) { var r = add(a); toast(r === "dup" ? a + " is already in " + cur().name : "Added " + a + " to " + cur().name); }
      }
    });
  }

  // one-time, additive: notes written in the chart's older single-note box (localStorage "jh-chart-notes")
  // become dated notes here; the old store is left untouched
  function importLegacyNotes() {
    if (D.notesImported) return;
    var old = null; try { old = JSON.parse(root.localStorage.getItem("jh-chart-notes") || "null"); } catch (e) {}
    D.notes = D.notes || {}; var nImp = 0;
    Object.keys(old || {}).forEach(function (sym) {
      var o = old[sym], t = o && typeof o === "object" ? o.text : typeof o === "string" ? o : ""; if (!t) return;
      var k = noteKey(sym), lid = "legacy-" + sym; D.notes[k] = D.notes[k] || [];
      if (D.notes[k].some(function (n) { return n.id === lid; })) return;
      var at = Date.parse(String(o.at || "").replace(" ", "T") + "Z"); if (!(at > 0)) at = Date.now();
      D.notes[k].push({ id: lid, d: new Date(at).toISOString().slice(0, 10), at: at, u: at, text: String(t).slice(0, 20000), sym: sym }); nImp++;
    });
    D.notesImported = true; if (nImp) save();
  }
  function boot() {
    // the big faint symbol name behind the chart (#wm, drawn by jh-chart-engine.js) is hidden on request (2026-10-06);
    // done here because the engine and chart.html are byte-preserved by their review fixtures
    try { if (!doc.getElementById("jh-no-wm")) { var st = doc.createElement("style"); st.id = "jh-no-wm"; st.textContent = "#wm{display:none!important}"; (doc.head || doc.documentElement).appendChild(st); } } catch (e) {}
    load();
    importLegacyNotes();
    setTimeout(oldNotesBoot, 2500);
    var tries = 0;
    (function tryMount() {
      if (!mount()) { if (++tries < 120) setTimeout(tryMount, 250); return; }
      render();
      seed().then(function () { takeStars(); render(); changesBoot(); return topUpTV(); });
    })();
    railHook(); trackActive(); keys();
    // tags written by another page or frame of the site (the economic calendar): join them into the open copy
    root.addEventListener("storage", function (e) {
      if (!D || e.key !== storeKey() || !e.newValue) return;
      var other = null; try { other = JSON.parse(e.newValue); } catch (x) { return; }
      if (!other || other.v !== 1) return;
      var base = (+other.updated || 0) > (+D.updated || 0) ? other : JSON.parse(JSON.stringify(D));
      base = joinTags(base, base === other ? D : other);
      if (JSON.stringify(base) !== JSON.stringify(D)) applyDoc(base);
    });
    // chart.html#wl=flag:red opens that colour's list (the calendar's "Open in the chart watchlist")
    (function wlHash(n) {
      var m = /(?:^|[#&])wl=flag:([a-z]+)/.exec(String(root.location.hash || ""));
      if (!m || !FLAG_HEX[m[1]]) return;
      if (!panel) { if (n < 80) setTimeout(function () { wlHash(n + 1); }, 250); return; }
      setActive("flag:" + m[1]);
      var w = doc.getElementById("watch"); if (w) w.classList.add("jhwl-on"); if (root.jhWatchSet) root.jhWatchSet(true);
    })(0);
    hookNames(0);
    (function hookAcct(n) {
      if (root.JHAccountSync) { root.JHAccountSync.onChange(function (u) { onAccount(u); }); var u0 = root.JHAccountSync.user(); if (u0) onAccount(u0); return; }
      if (n < 80) setTimeout(function () { hookAcct(n + 1); }, 250);
    })(0);
  }

  // warm the ECONOMICS map shortly after load so the first click on a TradingView economics code charts immediately
  setTimeout(function () { try { econMap(); } catch (e) {} }, 3000);
  root.JHTvWatchlist = {
    add: function (id) { var r = add(id); return r; },
    // bulk add (search "+" on a category / dataset): one save and one render for the whole batch
    addMany: function (ids) {
      var L = cur();
      if (!L) { var nid = addList("Watchlist", []); D.active = nid; L = cur(); }
      var added = 0, dup = 0, seen = {};
      (ids || []).forEach(function (x) {
        var id = norm(x); if (!id || seen[id.toUpperCase()]) return; seen[id.toUpperCase()] = 1;
        if (L.flag) { if (!D.flags[id]) { D.flags[id] = L.flag; added++; } else dup++; return; }
        if (L.items.some(function (s) { return sameId(s, id); })) { dup++; return; }
        L.items.push(id); added++;
      });
      if (added) { save(); render(); }
      return { added: added, dup: dup, list: L.name };
    },
    remove: function (id) { var L = cur(); if (!L) return; var i = L.items.findIndex(function (s) { return sameId(s, id); }); if (i >= 0) removeIdx([i]); },
    route: function (id) { activeSym = id; navAt = Date.now(); route(id); if (body) { body.querySelectorAll(".wl-row.act").forEach(function (r) { r.classList.remove("act"); }); renderDetails(); } },
    activeName: function () { var L = cur(); return L ? L.name : "watchlist"; },
    econMap: econMap, mapped: function (id) { return mapped(id); },
    lists: function () { return D.order.map(function (id) { return { id: id, name: D.lists[id].name, n: D.lists[id].items.length }; }); },
    open: function (id) { setActive(id); },
    show: function () { var w = doc.getElementById("watch"); if (w) w.classList.add("jhwl-on"); if (root.jhWatchSet) root.jhWatchSet(true); },
    _data: function () { return D; },
    alias: function (id) { return aliasOf(id); },
    setAlias: function (id, name) { setAlias(id, name); },
    stars: function () { return D.stars.slice(); },
    render: function () { render(); },
    // jh-color-tags.js writes its tags through here on the chart page (one copy, one save, one account push)
    colorTag: function (mut) { if (!D) return false; mut(D); snapFlags(); D.updated = Date.now(); applying = true; save(); applying = false; render(); return true; }
  };
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", boot); else boot();
})(window);
