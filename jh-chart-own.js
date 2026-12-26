/* jh-chart-own.js 1.0.0 -- the chart's last word for a ticker on Khalid's watchlists: when the chart has no history of its own for it, or
   takes too long, the weekly line his barometers read is drawn, and the source line says so.
   Khalid, 2026-12-26: "when i click on any tickers it should pop up in full chart".
   Lines: data/watch-barometers/s/<nn>.json, written once a day by scripts/watch_barometers/shards.py. A ticker that is not on his lists is
   never touched, and a chart with real daily bars keeps them. */
(function (root) {
  'use strict';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev', WAIT = 7000, files = {}, ready = {};
  function slot(s) { var h = 0; for (var i = 0; i < s.length; i++) h = (Math.imul(h, 31) + s.charCodeAt(i)) >>> 0; return h % 256; }
  function own(s) {
    var k = slot(s), n = (k < 16 ? '0' : '') + k.toString(16);
    if (!files[n]) files[n] = root.fetch('/data/watch-barometers/s/' + n + '.json').then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).catch(function () { delete files[n]; return {}; });
    return files[n].then(function (d) { return Object.prototype.hasOwnProperty.call(d, s) ? d[s] : null; });
  }
  function late(p, ms) { return new Promise(function (y, n) { var t = setTimeout(function () { y({ late: 1 }); }, ms); Promise.resolve(p).then(function (v) { clearTimeout(t); y({ v: v }); }, function () { clearTimeout(t); y({ v: null }); }); }); }
  function days(o) { var d = 0; return o.d.map(function (x, i) { d = i ? d + x : x; return d; }); }
  /* closes only: each bar runs from the close before to its own, which is what the line did, and the source line says it */
  function bars(D, V) { return D.map(function (d, i) { var c = V[i], b = i ? V[i - 1] : c; return { time: d * 86400, open: b, high: Math.max(b, c), low: Math.min(b, c), close: c, volume: 0 }; }); }
  function pack(sym, o) {
    var D = days(o), src = 'Your watchlist line · weekly closes' + (o.h ? ' · ' + o.h : '') + ' · updated once a day', C = root.JHChartCatalog, H = root.JHObservationSeries;
    if (H && typeof H.warehouse === 'function' && C && typeof C.isWarehouse === 'function' && (C.isWarehouse(sym) || root.JHChartExpr && root.JHChartExpr.isExpr(sym))) {
      try {
        var r = H.warehouse({ id: sym, name: o.n || sym, unit: o.u || null, freq: null, source: 'watch-barometers', obs: D.map(function (d, i) { return [new Date(d * 864e5).toISOString().slice(0, 10), o.v[i]]; }) }, sym, '/data/watch-barometers/s/');
        if (r && r.d && r.d.length) { r.src = src; return r; }
      } catch (e) {}
    }
    return { d: bars(D, o.v), src: src };
  }
  function good(r) { return !!(r && Array.isArray(r.d) && r.d.length >= 8); }
  /* the chart's own next step for an exchange ticker, asked here once; the answer is handed on, so nothing is asked twice */
  function probe(sym) {
    var u = PROXY + '/series?id=' + encodeURIComponent(sym);
    return root.fetch(u).then(function (r) { return r.ok ? r.clone().json().then(function (j) { ready[u] = r; return j; }) : null; });
  }
  function flat(a) { for (var i = Math.max(0, a.length - 60); i < a.length; i++) if (a[i][2] !== a[i][3]) return false; return true; }
  function klines(orig, me, args) {
    var sym = String(args[0] || ''), quiet = args[2];
    if (quiet || !/:/.test(sym) || /^(CQ|CISS|DESK|DATA|provider|calc|lib|CQ[A-Z]+):/i.test(sym)) return orig.apply(me, args);
    var mine = own(sym).catch(function () { return null; });
    return late(mine, 3000).then(function (m) {
      var o = m.v; if (o && o.k === 's') return pack(sym, o);
      if (!o) return orig.apply(me, args);
      var first = orig.apply(me, args);
      return late(first, WAIT).then(function (a) {
        if (a.late) return pack(sym, o);
        if (good(a.v)) return a.v;
        if (a.v) return pack(sym, o);                           // the chart answered, with nothing in it
        return late(probe(sym), WAIT).then(function (b) {
          var j = b.v; if (b.late || !j || !Array.isArray(j.ohlc) || j.ohlc.length < 8) return pack(sym, o);
          if (j.via || j.routing_evidence || j.freq !== 'D' || String(j.id).toUpperCase() !== sym.toUpperCase()) return pack(sym, o);
          if (!flat(j.ohlc)) return null;                        // real daily bars: the chart reads them itself
          var L = j.ohlc.filter(function (r) { return typeof r[4] === 'number' && isFinite(r[4]); }).sort(function (x, y) { return x[0] < y[0] ? -1 : 1; });
          return { d: bars(L.map(function (r) { return Date.parse(r[0] + 'T00:00:00Z') / 864e5; }), L.map(function (r) { return r[4]; })), src: 'Daily closes, no open, high or low reported' };
        });
      });
    });
  }
  function hook() {
    var C = root.JHChartCatalog; if (!C || typeof C.klines !== 'function' || !C.__exprHooked) return false; if (C.__ownHooked) return true;
    var orig = C.klines; C.klines = function () { return klines(orig, this, arguments); }; C.__ownHooked = true;
    var f = root.fetch; root.fetch = function (u) { var k = typeof u === 'string' ? u : ''; if (ready[k]) { var r = ready[k]; delete ready[k]; return Promise.resolve(r); } return f.apply(this, arguments); };
    return true;
  }
  root.JHChartOwn = { slot: slot, own: own, pack: pack, klines: klines, hook: hook };
  /* the page may have asked for its first ticker before this file was here: when nothing has been drawn, it asks once more */
  function again() {
    var s = ''; try { s = new URLSearchParams(root.location.search).get('symbol') || ''; } catch (e) {}
    if (!/:/.test(s) || root.lastBars && root.lastBars.length || typeof root.jhGoSymbol !== 'function') return;
    own(s).then(function (o) { if (o && !(root.lastBars && root.lastBars.length)) root.jhGoSymbol(s); }).catch(function () {});
  }
  function start() { if (!hook()) return false; if (root.document) setTimeout(again, 300); return true; }
  if (!start()) { var n = 0, t = setInterval(function () { if (start() || ++n > 80) clearInterval(t); }, 100); }
})(typeof window !== 'undefined' ? window : globalThis);
