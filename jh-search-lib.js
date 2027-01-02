/* jh-reskin-skip */
/* jh-search-lib.js 2.0.0 — one search over every data series JustHodl holds (the search library).
 *
 * Khalid, 2026-12-14: "I like tradingview search bar. Mine should be like it ... so that i can search every single
 * data in my system and pull it in a chart very easily. You should have name suggestions. Make sure you cover all data
 * in my system: stocks, crypto, macro, bonds, yields, unemployment everything."
 *
 * Reads static files that justhodl-search-library writes once a day (data/search-lib/v2/, see that engine's search_core.py):
 *   manifest.json            the live build ("base", "gen"), counts per category, the list of split shard keys
 *   <base>t/<key>.json       postings of the words starting with <key>      (a word's postings: "12s4e..." = gaps + category letter)
 *   <base>b/<word>.json      postings of a very common word
 *   <base>top/<c>.json       best documents for every 1-2 letter start that begins with <c>;  top/~.json best of each category
 *   <base>d/<k>.json         documents k*chunk ..: [id, name, category, source, frequency · last date]
 * Files keep their names from build to build, so each is asked for with ?g=<build>. If the 2.x manifest can't be read, the
 * last 1.x build (data/search-lib/manifest.json: three-letter shards, one top file per start) still answers.
 * A query costs one to four small files per word plus one document file, each fetched once and kept in memory. No server
 * is asked to search: files come straight from the public bucket (the data proxy only if that fails), so typing never
 * makes a burst of requests at the data proxy or a Lambda.
 *
 * window.JHSearchLib = {
 *   CATS,                      [[letter, tab name], ...]
 *   manifest() -> Promise       the live manifest
 *   search(q, {cat, limit}) -> Promise<{rows, total, capped}>   rows: {id, sym, name, cat, src, info, n}
 *   popular(cat, limit)         the first documents of a category (empty query on a tab)
 *   tokens(q), shortId(id)      the same word rules the engine uses
 * }
 * Every row opens on the chart with /chart.html?s=<id> (window.jhGoSymbol(id) inside the chart); a dataset (cat "d")
 * opens its series list instead.
 */
(function (root) {
  "use strict";
  var VERSION = "2.0.0";
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev";
  var CATS = [["s", "Stocks"], ["f", "Funds"], ["u", "Futures"], ["x", "Forex"], ["c", "Crypto"], ["i", "Indices"],
    ["b", "Bonds"], ["e", "Economy"], ["o", "Options"], ["d", "Datasets"]];
  var STOP = {};
  "the of and for in on to by a an with from at per all its as or be is".split(" ").forEach(function (w) { STOP[w] = 1; });
  var TOKEN_MAX = 24, EXPAND = 120, BIG_FETCH = 3, LIMIT = 60, CACHE_MAX = 400;

  var cache = new Map(), inflight = new Map(), man = null, manAt = 0, manP = null;

  function fetchJSON(url) {
    return root.fetch(url, { cache: "default" }).then(function (r) {
      if (r.status === 404 || r.status === 403) return null;
      if (!r.ok) throw new Error("status " + r.status);
      return r.json();
    });
  }
  // the public bucket first (plain files, cached by the browser; no Worker or Lambda involved), then the data proxy
  var BUCKET = "https://justhodl-dashboard-live.s3.amazonaws.com";
  function getData(path) {
    return fetchJSON(BUCKET + "/" + path).catch(function () { return fetchJSON(PROXY + "/" + path); });
  }
  function getFile(rel) {
    var key = rel;
    if (cache.has(key)) { var v = cache.get(key); cache.delete(key); cache.set(key, v); return Promise.resolve(v); }
    if (inflight.has(key)) return inflight.get(key);
    var p = manifest().then(function (m) { return getData(m.base + rel + (m.top === "packed" ? "?g=" + encodeURIComponent(m.gen) : "")); }).then(function (v) {
      inflight.delete(key);
      cache.set(key, v);
      if (cache.size > CACHE_MAX) cache.delete(cache.keys().next().value);
      return v;
    }, function (e) { inflight.delete(key); throw e; });
    inflight.set(key, p);
    return p;
  }
  function manifest() {
    if (man && Date.now() - manAt < 10 * 60 * 1000) return Promise.resolve(man);
    if (manP) return manP;
    var at = "manifest.json?t=" + Math.floor(Date.now() / 600000);
    manP = getData("data/search-lib/v2/" + at).catch(function () { return null; }).then(function (m) {
      return m && m.base ? m : getData("data/search-lib/" + at);
    }).then(function (m) {
      manP = null;
      if (!m || !m.base) throw new Error("search library not built yet");
      if (man && man.gen !== m.gen) { cache.clear(); }
      man = m; manAt = Date.now(); man._split = {};
      (m.split || []).forEach(function (k) { man._split[k] = 1; });
      return man;
    }, function (e) { manP = null; throw e; });
    return manP;
  }

  function top(p) {
    return manifest().then(function (m) {
      if (m.top !== "packed") return getFile("top/" + p + ".json");
      return getFile("top/" + p.charAt(0) + ".json").then(function (f) { return (f && Object.prototype.hasOwnProperty.call(f, p) && f[p]) || ""; });
    });
  }

  function tokens(text) {
    var s = String(text || "").toLowerCase().replace(/&/g, " ");
    var out = [];
    s.split(/[^0-9a-z]+/).forEach(function (t) { if (t && !STOP[t] && t.length <= TOKEN_MAX && out.indexOf(t) < 0) out.push(t); });
    return out;
  }
  function compact(s) { return String(s || "").toLowerCase().replace(/[^0-9a-z]/g, ""); }
  function shortId(id) {
    id = String(id || "");
    if (id.indexOf("lib:") === 0) { var rest = id.slice(4), k = rest.indexOf("/"); return k >= 0 ? rest.slice(k + 1) : rest; }
    if (id.indexOf(":") >= 0 && !/^[A-Z0-9]{1,6}:[A-Z]/.test(id)) return id.slice(id.indexOf(":") + 1);
    return id;
  }
  // postings "12s4e" -> [[docNumber, cat], ...]
  function dec(s) {
    var out = [], prev = -1, re = /(\d+)([a-z])/g, m;
    s = s || "";
    while ((m = re.exec(s))) { prev += +m[1] + 1; out.push([prev, m[2]]); }
    return out;
  }
  function firstNum(s) { var m = /^(\d+)/.exec(s || ""); return m ? +m[1] : 1e12; }

  // one word of the query as a prefix: Map docNumber -> cat
  function term(q) {
    return manifest().then(function (m) {
      if (q.length < 3) return top(q).then(function (s) { return new Map(dec(s)); });
      var key = q.slice(0, m.key || 3);
      while (m._split[key] && q.length > key.length) key = q.slice(0, key.length + 1);
      var exactSplit = m._split[key] && q.length === key.length;
      return getFile("t/" + key + ".json").then(function (sh) {
        sh = sh || {};
        var cands = Object.keys(sh).filter(function (t) { return t.indexOf(q) === 0; });
        var exact = cands.indexOf(q) >= 0 ? [q] : [];
        var rest = cands.filter(function (t) { return t !== q; });
        var small = rest.filter(function (t) { return sh[t] !== 1; }).sort(function (a, b) { return firstNum(sh[a]) - firstNum(sh[b]); });
        var big = rest.filter(function (t) { return sh[t] === 1; }).sort(function (a, b) { return a.length - b.length; });
        var pick = exact.concat(big.slice(0, BIG_FETCH), small).slice(0, EXPAND);
        var nBig = 0;
        return Promise.all(pick.map(function (t) {
          if (sh[t] !== 1) return Promise.resolve(sh[t]);
          if (++nBig > BIG_FETCH && t !== q) return Promise.resolve("");
          return getFile("b/" + t + ".json").then(function (v) { return v || ""; });
        })).then(function (lists) {
          var res = new Map();
          lists.forEach(function (s) { dec(s).forEach(function (p) { res.set(p[0], p[1]); }); });
          if (!exactSplit) return res;
          return top(key).then(function (s) { dec(s).forEach(function (p) { res.set(p[0], p[1]); }); return res; });
        });
      });
    });
  }
  function docs(nums) {
    return manifest().then(function (m) {
      var chunks = {};
      nums.forEach(function (n) { chunks[Math.floor(n / m.chunk)] = 1; });
      var keys = Object.keys(chunks);
      return Promise.all(keys.map(function (k) { return getFile("d/" + k + ".json"); })).then(function (files) {
        var byK = {};
        keys.forEach(function (k, i) { byK[k] = files[i]; });
        return nums.map(function (n) {
          var f = byK[Math.floor(n / m.chunk)];
          var r = f && f.r && f.r[n - f.b];
          return r ? { n: n, id: r[0], sym: shortId(r[0]), name: r[1], cat: r[2], src: r[3], info: r[4] } : null;
        }).filter(Boolean);
      });
    });
  }
  function popular(cat, limit) {
    limit = limit || LIMIT;
    if (!cat) return docs(Array.from({ length: Math.min(limit, 60) }, function (_, i) { return i; }));
    return top("~" + cat).then(function (s) { return docs(dec(s).slice(0, limit).map(function (p) { return p[0]; })); });
  }
  function rerank(rows, q) {
    var cq = compact(q), low = String(q || "").toLowerCase().trim(), heads = (man && man.headline_docs) || 0;
    function score(r) {
      var s = compact(r.sym), id = compact(r.id), nm = String(r.name || "").toLowerCase();
      if (s === cq || id === cq) return 0;
      if (r.n < heads) return 0;             // a well-known name (US10Y, SPX, gold): found by its usual name

      if (s.indexOf(cq) === 0 && s.length <= cq.length + 2) return 1;
      if (nm.indexOf(low) === 0) return 2;
      return 3;
    }
    rows.forEach(function (r) { r.head = r.n < heads; });   // a well-known name: the search box can lead with it
    return rows.map(function (r) { return [score(r), r.n, r]; }).sort(function (a, b) { return a[0] - b[0] || a[1] - b[1]; }).map(function (x) { return x[2]; });
  }

  function search(q, opts) {
    opts = opts || {};
    var cat = opts.cat || "", limit = opts.limit || LIMIT;
    var toks = tokens(q);
    if (!toks.length) return popular(cat, limit).then(function (rows) { return { rows: rows, total: rows.length, capped: false, q: q }; });
    var cq = compact(q);
    var whole = toks.length > 1 && cq.length >= 3 && cq.length <= TOKEN_MAX ? term(cq) : Promise.resolve(null);
    return Promise.all(toks.map(term).concat([whole])).then(function (maps) {
      var w = maps.pop();
      maps.sort(function (a, b) { return a.size - b.size; });
      var hits = [];
      maps[0].forEach(function (c, n) {
        for (var i = 1; i < maps.length; i++) if (!maps[i].has(n)) return;
        hits.push([n, c]);
      });
      hits.sort(function (a, b) { return a[0] - b[0]; });
      if (w && w.size) {                       // "eur usd" also finds EURUSD
        var have = new Set(hits.map(function (h) { return h[0]; }));
        Array.from(w.entries()).sort(function (a, b) { return a[0] - b[0]; }).slice(0, 20).forEach(function (h) { if (!have.has(h[0])) hits.push(h); });
        hits.sort(function (a, b) { return a[0] - b[0]; });
      }
      var counts = {};                         // per category, before the filter (the chips show every category's count)
      hits.forEach(function (h) { counts[h[1]] = (counts[h[1]] || 0) + 1; });
      if (cat) hits = hits.filter(function (h) { return h[1] === cat; });
      var capped = maps.some(function (mm) { return mm.size >= 20000; });
      return docs(hits.slice(0, limit).map(function (h) { return h[0]; })).then(function (rows) {
        return { rows: rerank(rows, q), total: hits.length, counts: counts, capped: capped, q: q };
      });
    });
  }

  root.JHSearchLib = { VERSION: VERSION, CATS: CATS, manifest: manifest, search: search, popular: popular, tokens: tokens,
    shortId: shortId, compact: compact, _dec: dec, _cache: cache };
})(typeof window !== "undefined" ? window : globalThis);
