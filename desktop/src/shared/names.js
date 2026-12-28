/* jh-names.js 1.0.0 -- the names Khalid gives his tickers and lists (2026-12-28: "make sure i can edit the name and once i do.it
   shoild change it even in my watchlist"). One store for every page and app:
     JHNames.t('NASDAQ:IHI')   his name for a ticker, '' when he gave none      JHNames.l('20077791') / l('c:red')   the same for a list
     JHNames.tn(id, usual), ln(id, usual)   his name, else the usual one        JHNames.set('t', id, 'My name')      '' = the original again
     JHNames.edit(el, { k: 't', id, usual })   the name becomes a field in place: Enter keeps, Esc leaves, empty = the original
   Kept in this browser (jh-names), at the door for all his devices (/_door/names) and by the Windows app. Every name has its own
   date, so two devices never undo each other. The ticker, its data and what an engine reads are never changed, and nothing is
   written to TradingView. The same file is desktop/src/shared/names.js (a test compares them) and is read by the phone app.
   jh-reskin-skip */
(function (root) {
  "use strict";
  if (root.JHNames && root.document) return;
  var KEY = "jh-names", US = /^(NASDAQ|NYSE|AMEX|ARCA|NYSEARCA|BATS|CBOE|OTC):([A-Z][A-Z0-9.]{0,5})$/, BARE = /^[A-Z][A-Z0-9.]{0,5}$/, MOST = 5000;
  function clean(n) { return String(n == null ? "" : n).replace(/[\u0000-\u001f\u007f<>]/g, " ").replace(/\s+/g, " ").trim().slice(0, 90); }
  function key(k, id) { id = String(id == null ? "" : id).trim(); return id && id.length <= 200 ? (k === "l" ? "l:" + id : "t:" + id.toUpperCase()) : ""; }
  function tidy(d) {
    var m = {}, s = d && d.m && typeof d.m === "object" ? d.m : {};
    Object.keys(s).slice(0, MOST).forEach(function (k) { var x = s[k]; if (/^[tl]:./.test(k) && k.length < 210 && x && typeof x === "object" && +x.at > 0) m[k] = { n: clean(x.n), at: Math.round(+x.at) }; });
    return { v: 1, m: m };
  }
  /* item by item, the newer one stays */
  function merge(a, b) {
    a = tidy(a); b = tidy(b);
    Object.keys(b.m).forEach(function (k) { if (!a.m[k] || b.m[k].at > a.m[k].at) a.m[k] = b.m[k]; });
    return a;
  }
  function same(a, b) { var x = Object.keys(a.m), y = Object.keys(b.m); return x.length === y.length && x.every(function (k) { return b.m[k] && a.m[k].at === b.m[k].at && a.m[k].n === b.m[k].n; }); }
  /* a US share is one thing on every exchange tag: a name given to AMEX:IHI also stands on IHI */
  function share(id) { var x = US.exec(id); return x ? x[2] : BARE.test(id) ? id : ""; }
  function book(doc) {
    var by = {}, names = [];
    Object.keys(doc.m).forEach(function (k) { if (k.charAt(0) !== "t") return; var s = share(k.slice(2)), x = doc.m[k]; if (s && (!by[s] || x.at > by[s].at)) by[s] = x; });
    Object.keys(doc.m).forEach(function (k) { if (doc.m[k].n) names.push({ k: k.charAt(0), id: k.slice(2), n: doc.m[k].n }); });
    return {
      t: function (id) { id = String(id == null ? "" : id).trim().toUpperCase(); var s = share(id), x = s ? by[s] : doc.m["t:" + id]; return x ? x.n : ""; },
      l: function (id) { var x = doc.m["l:" + id]; return x ? x.n : ""; },
      has: function (k, id) { return !!doc.m[key(k, id)]; },
      all: function () { return names.slice(); },
      find: function (q) { var w = String(q || "").toLowerCase().split(/\s+/).filter(Boolean); return w.length ? names.filter(function (x) { var t = x.n.toLowerCase(); return w.every(function (y) { return t.indexOf(y) >= 0; }); }) : []; }
    };
  }
  function put(doc, k, id, n, at) { var q = key(k, id); if (!q) return doc; doc = tidy(doc); doc.m[q] = { n: clean(n), at: at || Date.now() }; return doc; }
  var pure = { version: "1.0.0", KEY: KEY, clean: clean, key: key, tidy: tidy, merge: merge, same: same, book: book, put: put };
  if (typeof module !== "undefined" && module.exports) module.exports = pure;
  var win = root.document && root.localStorage ? root : null;
  if (!win) { if (!root.JHNames) root.JHNames = pure; return; }

  /* ---------- the browser's side ---------- */
  var doc = win.document, raw = null, D = tidy(null), B = book(D), heard = [], pushT = 0;
  function read() { var s = null; try { s = win.localStorage.getItem(KEY); } catch (e) {} if (s !== raw) { raw = s; try { D = tidy(JSON.parse(s || "null")); } catch (e) { D = tidy(null); } B = book(D); } return B; }
  function write(d) { D = d; B = book(D); raw = JSON.stringify(D); try { win.localStorage.setItem(KEY, raw); } catch (e) {} }
  function tell() { heard.forEach(function (f) { try { f(); } catch (e) {} }); try { win.dispatchEvent(new CustomEvent("jh-names")); } catch (e) {} }
  function app(d) { try { if (win.jhDesktop && win.jhDesktop.setNames) win.jhDesktop.setNames(d); } catch (e) {} }
  /* a newer copy from the door, the app or another tab */
  function take(d) { read(); var n = merge(D, d); if (same(n, D)) return false; write(n); app(D); tell(); return true; }
  function there() { return win.location && win.location.protocol === "https:" && win.fetch; }
  function pull(now) {
    if (!there()) return Promise.resolve(false);
    try { var at = +win.localStorage.getItem(KEY + "-at") || 0; if (!now && Date.now() - at < 60000) return Promise.resolve(false); win.localStorage.setItem(KEY + "-at", String(Date.now())); } catch (e) {}
    return win.fetch("/_door/names", { credentials: "same-origin", cache: "no-store" }).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) {
      if (!d || !d.m) return false; read(); var mine = !same(merge(d, D), tidy(d)); take(d); if (mine) push(); return true;
    }).catch(function () { return false; });
  }
  function push() {
    clearTimeout(pushT); if (!there()) return;
    pushT = setTimeout(function () { read(); win.fetch("/_door/names", { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(D) }).then(function (r) { return r.ok ? r.json() : null; }).then(function (d) { if (d && d.m) take(d); }).catch(function () {}); }, 500);
  }
  function set(k, id, n) { read(); if (!key(k, id)) return false; write(put(D, k, id, n)); app(D); tell(); push(); return true; }
  /* a name he had already given in the chart's watchlist before this store existed: older than anything given here */
  function seed(k, id, n) { read(); if (B.has(k, id) || !clean(n)) return; write(put(D, k, id, n, 1)); push(); }
  function css() {
    if (doc.getElementById("jhn-css")) return; var s = doc.createElement("style"); s.id = "jhn-css";
    s.textContent = ".jhn-f{display:block;width:100%;box-sizing:border-box}.jhn-f input{width:100%;box-sizing:border-box;background:#000;color:#fff;border:1px solid #f0a92c;border-radius:5px;font:inherit;font-size:max(13px,1em);padding:5px 7px;outline:0}.jhn-f i{display:flex;gap:6px;margin-top:4px;font-style:normal;flex-wrap:wrap}" +
      ".jhn-f button{flex:none;border:1px solid #3a3f4b;border-radius:5px;background:#1a1d24;color:#dfe2e8;font:600 11px/1 Inter,system-ui,sans-serif;padding:6px 8px;cursor:pointer}.jhn-f button[data-j=ok]{background:#f0a92c;border-color:#f0a92c;color:#111}@media(pointer:coarse){.jhn-f input{font-size:16px;padding:8px}.jhn-f button{padding:10px 12px;font-size:13px}}";
    doc.head.appendChild(s);
  }
  function edit(el, o) {
    if (!el || el.querySelector(".jhn-f")) return; css();
    var was = el.innerHTML, cur = o.k === "l" ? B.l(o.id) : B.t(o.id), f = doc.createElement("span"), over = false; f.className = "jhn-f";
    f.innerHTML = '<input type="text" maxlength="90" aria-label="Your name" autocomplete="off"><i><button type="button" data-j="ok">Save</button><button type="button" data-j="no">Cancel</button>' + (cur ? '<button type="button" data-j="was">Original name</button>' : "") + "</i>";
    var inp = f.querySelector("input"); inp.value = cur || o.usual || ""; inp.placeholder = o.usual || String(o.id);
    function done(n) { if (over) return; over = true; el.innerHTML = was; if (n != null) { n = clean(n); if (n === clean(o.usual)) n = ""; if (n !== cur) set(o.k, o.id, n); } if (o.done) o.done(n); }
    ["click", "mousedown", "pointerdown", "contextmenu", "dblclick"].forEach(function (e) { f.addEventListener(e, function (x) { x.stopPropagation(); if (e === "click") { x.preventDefault(); var b = x.target.closest && x.target.closest("[data-j]"); if (b) done(b.getAttribute("data-j") === "ok" ? inp.value : b.getAttribute("data-j") === "was" ? "" : null); } }); });
    inp.addEventListener("keydown", function (e) { e.stopPropagation(); if (e.key === "Enter") { e.preventDefault(); done(inp.value); } else if (e.key === "Escape") { e.preventDefault(); done(null); } });
    inp.addEventListener("keyup", function (e) { e.stopPropagation(); }); inp.addEventListener("keypress", function (e) { e.stopPropagation(); });
    el.textContent = ""; el.appendChild(f); inp.focus(); inp.select(); inp.scrollLeft = 0;
  }
  read();
  win.addEventListener("storage", function (e) { if (e.key === KEY) { read(); tell(); } });
  doc.addEventListener("visibilitychange", function () { if (!doc.hidden) pull(); });
  setInterval(function () { if (!doc.hidden) pull(); }, 300000);
  root.JHNames = { version: pure.version, pure: pure, t: function (id) { return read().t(id); }, l: function (id) { return read().l(id); }, tn: function (id, u) { return read().t(id) || u || ""; }, ln: function (id, u) { return read().l(id) || u || ""; },
    has: function (k, id) { return read().has(k, id); }, all: function () { return read().all(); }, find: function (q) { return read().find(q); }, set: set, seed: seed, take: take, pull: pull, edit: edit, doc: function () { read(); return D; }, on: function (f) { heard.push(f); } };
  try { if (win.jhDesktop && win.jhDesktop.names) win.jhDesktop.names().then(function (d) { if (d) take(d); app(D); }).catch(function () {}); } catch (e) {}
  setTimeout(pull, 1200);

  /* ---------- the chart: his name stands before the ticker at the top left ---------- */
  if (doc.getElementById("legend") && doc.getElementById("rrail")) (function () {
    var lg = doc.getElementById("legend"), t = 0;
    function mark() {
      var s = lg.querySelector(".leg-sym"); if (!s) return;
      var tx = [].filter.call(s.childNodes, function (x) { return x.nodeType === 3 && x.nodeValue.trim(); })[0], id = tx ? tx.nodeValue.split(" \u00b7 ")[0].trim() : "", n = id && B.t(id), b = s.querySelector(".jhn-own");
      if (!n) { if (b) b.remove(); return; }
      if (b && b.textContent === n) return; if (b) b.remove();
      b = doc.createElement("b"); b.className = "jhn-own"; b.style.cssText = "color:#f0a92c;margin:0 2px 0 4px;font-weight:700"; b.title = "Your name for " + id; b.textContent = n; s.insertBefore(b, tx);
    }
    new MutationObserver(function () { clearTimeout(t); t = setTimeout(mark, 60); }).observe(lg, { childList: true, subtree: true }); heard.push(mark); mark();
  })();
})(typeof window !== "undefined" ? window : globalThis);
