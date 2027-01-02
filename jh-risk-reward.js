/* jh-risk-reward.js 1.0.0 - the risk versus reward meter (window.JHRiskReward).

   Khalid, 2026-12-17 05:28 UTC, "Build all of them", on a list of ways funds weigh what they risk against what they
   could make: reward to risk, expected value, Sharpe / Sortino / Calmar, excursion (how far trades went against him
   before working), Monte Carlo ranges, capture against the S&P 500. He is a small retail investor after the biggest
   gains for the smallest risk in every asset class.

   Data: justhodl-risk-reward writes data/risk-reward.json (one row per symbol, the S&P 500 fund first) and
   data/risk-reward/s/<SYMBOL>.json (windows, years since 1996, rolling record, stretches, plan tests, Monte Carlo and
   the daily log returns since 1996). This file:
     * mount(win)            draws risk-reward.html
     * meter(el, opts)       draws the meter for one symbol into el (levels optional: target, stop, horizon in days)
     * attach(root)          draws a compact meter in every [data-jh-rr="SYM"] element (data-target, data-stop,
                             data-horizon); a click opens the full meter on risk-reward.html
     * mc, blocks, planTest, levelPlan, mulberry32, fnv1a, pctl: the same math as the engine (tests/fixtures/
       risk-reward/parity.json holds the engine's answers for a fixed input)
   No paid source, nothing sent anywhere: levels typed in are worked out in the browser. */
(function (root) {
  'use strict';
  var VERSION = '1.0.0';
  var PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var PCTS = [5, 10, 25, 50, 75, 90, 95];
  var FAN = [5, 25, 50, 75, 95];
  var ALIAS = { 'BTC': 'BTCUSD', 'BTC-USD': 'BTCUSD', 'XBT': 'BTCUSD', 'ETH': 'ETHUSD', 'ETH-USD': 'ETHUSD', 'SOL': 'SOLUSD',
    'SOL-USD': 'SOLUSD', 'BRK.B': 'BRK-B', 'BF.B': 'BF-B' };
  var KIND = { fund: 'Fund', stock: 'Stock', coin: 'Coin' };

  // ------------------------------------------------------------------ math (same as rr_math.py)
  function mulberry32(a) {
    return function () {
      a |= 0; a = a + 0x6D2B79F5 | 0;
      var t = Math.imul(a ^ a >>> 15, 1 | a);
      t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
      return ((t ^ t >>> 14) >>> 0) / 4294967296;
    };
  }
  function fnv1a(text) {
    var h = 0x811c9dc5, s = unescape(encodeURIComponent(String(text)));
    for (var i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; }
    return h >>> 0;
  }
  function pctl(v, q) {               // v sorted ascending; linear interpolation like numpy
    var n = v.length;
    if (!n) return null;
    if (n === 1) return v[0];
    var pos = (n - 1) * q / 100, lo = Math.floor(pos), hi = Math.min(lo + 1, n - 1);
    return v[lo] + (v[hi] - v[lo]) * (pos - lo);
  }
  function asc(a, b) { return a - b; }
  function mean(xs) { var t = 0; for (var i = 0; i < xs.length; i++) t += xs[i]; return xs.length ? t / xs.length : null; }

  function blocks(lr, B) {
    var out = [], n = lr.length;
    for (var i = 1; i < n - B + 1; i++) {
      var c = 0, hi = -1e9, lo = 1e9, pk = 0, d = 0;
      for (var k = i; k < i + B; k++) {
        c += lr[k];
        if (c > hi) hi = c;
        if (c < lo) lo = c;
        if (c > pk) pk = c;
        if (pk - c > d) d = pk - c;
      }
      out.push([c, hi, lo, d]);
    }
    return out;
  }

  // Moving-block bootstrap: paths of whole months of real days. plans: [[stop log level, target log level], ...]
  function mc(lr, B, months, N, seed, scale, plans, bl) {
    bl = bl || blocks(lr, B);
    var ns = bl.length;
    if (ns < 24) return null;
    var rng = mulberry32(seed), K = Math.max.apply(null, months), m, q, k;
    plans = plans || [];
    var ends = {}, dds = {}, fan = [], out = [];
    months.forEach(function (mm) { ends[mm] = []; dds[mm] = []; });
    for (k = 0; k <= K; k++) fan.push([]);
    for (q = 0; q < plans.length; q++) { var o = {}; months.forEach(function (mm) { o[mm] = [0, 0, 0]; }); out.push(o); }
    for (var p = 0; p < N; p++) {
      var c = 0, run = 0, mdd = 0, state = [];
      for (q = 0; q < plans.length; q++) state.push(null);
      for (k = 0; k < K; k++) {
        var i = Math.floor(rng() * ns), b = bl[i];
        var s = b[0] * scale, hi = b[1] * scale, lo = b[2] * scale, d = b[3] * scale;
        if (d > mdd) mdd = d;
        if (run - (c + lo) > mdd) mdd = run - (c + lo);
        for (q = 0; q < plans.length; q++) {
          if (state[q] !== null) continue;
          var S = plans[q][0], T = plans[q][1], ht = c + hi >= T, hs = c + lo <= S;
          if (ht && hs) {
            var x = c;
            for (var j = i + 1; j < i + 1 + B; j++) {   // block i starts at lr[i + 1]
              x += lr[j] * scale;
              if (x <= S) { state[q] = 'S'; break; }
              if (x >= T) { state[q] = 'T'; break; }
            }
          } else if (ht) state[q] = 'T';
          else if (hs) state[q] = 'S';
        }
        if (c + hi > run) run = c + hi;
        c += s;
        m = k + 1;
        fan[m].push(c);
        if (ends[m]) {
          ends[m].push(c); dds[m].push(mdd);
          for (q = 0; q < plans.length; q++) {
            var oo = out[q][m];
            if (state[q] === 'T') { oo[0]++; oo[2] += Math.exp(plans[q][1]) - 1; }
            else if (state[q] === 'S') { oo[1]++; oo[2] += Math.exp(plans[q][0]) - 1; }
            else oo[2] += Math.exp(c) - 1;
          }
        }
      }
    }
    var res = { n: N, block: B, scale: scale, h: {}, fan: [] };
    months.forEach(function (mm) {
      var r = ends[mm].slice().sort(asc).map(function (x) { return Math.exp(x) - 1; });
      var dd = dds[mm].map(function (x) { return 1 - Math.exp(-x); }).sort(asc);
      var cnt = function (f) { var t = 0; r.forEach(function (x) { if (f(x)) t++; }); return t / N; };
      res.h[String(mm)] = {
        p: PCTS.map(function (qq) { return pctl(r, qq); }), mean: mean(r),
        p_loss: cnt(function (x) { return x < 0; }), p_loss10: cnt(function (x) { return x <= -0.10; }),
        p_loss20: cnt(function (x) { return x <= -0.20; }), p_gain10: cnt(function (x) { return x >= 0.10; }),
        dd: [pctl(dd, 50), pctl(dd, 95)],
        plans: out.map(function (o) { return { target: o[mm][0] / N, stop: o[mm][1] / N, ev: o[mm][2] / N }; })
      };
    });
    for (k = 0; k <= K; k++) {
      if (k === 0) { res.fan.push([0, FAN.map(function () { return 0; })]); continue; }
      var v = fan[k].map(function (x) { return Math.exp(x) - 1; }).sort(asc);
      res.fan.push([k, FAN.map(function (qq) { return pctl(v, qq); })]);
    }
    return res;
  }

  // A plan entered every `step` closes: exit at the first close at or past the stop or target, or after H closes.
  // closes: daily closes; a, b: stop and target as fractions below / above the entry.
  function planTest(closes, H, a, b, step) {
    step = step || 5;
    var trades = [], n = closes.length;
    for (var t = 0; t < n - H; t += step) {
      var c0 = closes[t], S = c0 * (1 - a), T = c0 * (1 + b), risk = a;
      if (!(risk > 0)) continue;
      var mae = 0, mfe = 0, out = 'time', kx = H;
      for (var k = 1; k <= H; k++) {
        var p = closes[t + k], x = p / c0 - 1;
        if (x < mae) mae = x;
        if (x > mfe) mfe = x;
        if (p <= S) { out = 'stop'; kx = k; break; }
        if (p >= T) { out = 'target'; kx = k; break; }
      }
      var ret = closes[t + kx] / c0 - 1;
      trades.push({ ret: ret, r: ret / risk, mae: mae / risk, mfe: mfe / risk, out: out, k: kx });
    }
    var N = trades.length;
    if (N < 10) return null;
    var tg = 0, st = 0, w = 0, maes = [], rets = [], rs = [];
    trades.forEach(function (x) { if (x.out === 'target') tg++; else if (x.out === 'stop') st++; if (x.ret > 0) w++; maes.push(-x.mae); rets.push(x.ret); rs.push(x.r); });
    maes.sort(asc);
    return { n: N, win: w / N, hit_target: tg / N, hit_stop: st / N, timed_out: (N - tg - st) / N, ev: mean(rets), ev_r: mean(rs),
      mae_r: [pctl(maes, 50), pctl(maes, 75), pctl(maes, 90)] };
  }

  function levelPlan(px, target, stop, entry) {
    if (px && target && stop && target < px && px < stop) {
      var s = { ok: true, side: 'short', rr: (px - target) / (stop - px), up: px / target - 1, down: px / stop - 1 };
      if (entry && target < entry && entry < stop) s.rr_entry = (entry - target) / (stop - entry);
      return s;
    }
    if (!(px && target && stop) || !(stop < px && px < target)) {
      var why = 'levels missing';
      if (px && target && px >= target) why = 'price is at or above the target';
      else if (px && stop && px <= stop) why = 'price is at or below the stop';
      else if (target && stop && target <= stop) why = 'target is not above the stop';
      return { ok: false, why: why };
    }
    var o = { ok: true, side: 'long', rr: (target - px) / (px - stop), up: target / px - 1, down: stop / px - 1 };
    if (entry && stop < entry && entry < target) o.rr_entry = (target - entry) / (entry - stop);
    return o;
  }

  // The meter for levels a reader gives: same Monte Carlo as the engine plus a test of the same distances since 1996.
  function custom(d, target, stop, hDays) {
    var lr = (d.lr && d.lr.v || []).map(function (x) { return x / d.lr.scale; });
    var B = d.block || (d.lr && d.lr.block) || 21, px = d.px;
    var lp = levelPlan(px, target, stop);
    if (!lp.ok || lr.length < 300) return { lv: lp };
    var H = Math.max(5, Math.min(hDays || B * 3, B * 24)), m = Math.max(1, Math.min(12, Math.round(H / B)));
    var scale = d.sigma && d.sigma.scale ? Math.max(0.4, Math.min(2.5, d.sigma.scale)) : 1;
    var short = lp.side === 'short';
    var plan = short ? [Math.log(target / px), Math.log(stop / px)] : [Math.log(stop / px), Math.log(target / px)];
    var res = mc(lr, B, [m], 2000, fnv1a(d.s + '|' + d.as_of + '|' + target + '|' + stop), scale, [plan]);
    var o = res && res.h[String(m)].plans[0];
    if (o && short) o = { target: o.stop, stop: o.target, ev: -o.ev };
    var closes = [1], k;
    for (k = 1; k < lr.length; k++) closes.push(closes[k - 1] * Math.exp(lr[k]));
    if (short) closes = closes.map(function (c) { return 1 / c; });
    var t = planTest(closes, H, -lp.down, lp.up, 5);
    return { lv: lp, m: m, H: H, odds: o, test: t, range: res && res.h[String(m)] };
  }

  // ------------------------------------------------------------------ formatting
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function ok(v) { return v != null && isFinite(v); }
  function pct(v, d) { return ok(v) ? (v * 100).toFixed(d == null ? 0 : d) + '%' : '—'; }
  function spct(v, d) { return ok(v) ? (v > 0 ? '+' : '') + (v * 100).toFixed(d == null ? 1 : d) + '%' : '—'; }
  function f2(v, d) { return ok(v) ? (+v).toFixed(d == null ? 2 : d) : '—'; }
  function sr(v) { return ok(v) ? (v > 0 ? '+' : '') + v.toFixed(2) + 'R' : '—'; }
  function price(v) { return !ok(v) ? '—' : v >= 1000 ? v.toLocaleString('en-US', { maximumFractionDigits: 0 }) : v >= 1 ? v.toFixed(2) : v.toPrecision(3); }
  function heat(v, span) {
    if (!ok(v)) return '';
    var x = Math.max(-1, Math.min(1, v / (span || 0.2))), a = 0.12 + 0.55 * Math.abs(x);
    return x >= 0 ? 'background:rgba(92,200,168,' + a.toFixed(2) + ')' : 'background:rgba(224,122,106,' + a.toFixed(2) + ')';
  }
  function cls(v) { return !ok(v) ? 'ps-dim' : v > 0 ? 'ps-good' : v < 0 ? 'ps-bad' : ''; }
  function norm(s) { s = String(s || '').trim().toUpperCase(); return ALIAS[s] || s; }

  // ------------------------------------------------------------------ data
  var cache = {};
  function getJson(win, p) {
    var host = win.location && win.location.hostname || '';
    var base = /justhodl\.ai$/.test(host) ? '' : 'https://justhodl.ai';
    function one(b) { return win.fetch(b + '/' + p + (p.indexOf('?') < 0 ? '?' : '&') + 't=' + Math.floor(Date.now() / 6e5)).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    return one(base).catch(function () { return one(PX); });
  }
  function board(win) {
    if (!cache.board) cache.board = getJson(win, 'data/risk-reward.json').then(function (doc) {
      var cols = doc.columns, by = {};
      doc.list = doc.rows.map(function (r) { var o = {}; cols.forEach(function (c, i) { o[c] = r[i]; }); by[o.s] = o; return o; });
      doc.by = by;
      return doc;
    });
    return cache.board;
  }
  function detail(win, sym) {
    sym = norm(sym);
    if (!cache['s:' + sym]) cache['s:' + sym] = getJson(win, 'data/risk-reward/s/' + encodeURIComponent(sym) + '.json').catch(function () { return outside(win, sym); });
    return cache['s:' + sym];
  }
  // A ticker the engine does not keep: its own daily closes from the data proxy, worked out here.
  function outside(win, sym) {
    var y = sym.replace(/USD$/, '-USD').replace(/^([A-Z]+)-USD-USD$/, '$1-USD');
    return win.fetch(PX + '/yf-ohlc?symbol=' + encodeURIComponent(y) + '&range=max&interval=1d')
      .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
      .then(function (d) {
        var m = {}, keys;
        ((d && d.bars) || []).forEach(function (b) { var c = b && (b.adjclose != null ? +b.adjclose : +b.close); if (b && isFinite(b.time) && isFinite(c) && c > 0) m[new Date(b.time * 1000).toISOString().slice(0, 10)] = c; });
        keys = Object.keys(m).sort().filter(function (k) { return k >= '1995-12-29'; });
        if (keys.length < 300) return null;
        var wk = 0, last = keys.slice(-400);
        last.forEach(function (k) { var g = new Date(k + 'T12:00:00Z').getUTCDay(); if (g === 0 || g === 6) wk++; });
        var A = wk / last.length > 0.1 ? 365 : 252, B = Math.round(A / 12), lr = [0], i;
        for (i = 1; i < keys.length; i++) lr.push(Math.log(m[keys[i]] / m[keys[i - 1]]));
        var sd = function (xs) { var mu = mean(xs), t = 0; xs.forEach(function (x) { t += (x - mu) * (x - mu); }); return Math.sqrt(t / (xs.length - 1)); };
        var sNow = sd(lr.slice(-63)), sAll = sd(lr.slice(1));
        var peak = 0, dd = 0, c = 0, ddnow;
        lr.forEach(function (x) { c += x; if (c > peak) peak = c; if (c - peak < dd) dd = c - peak; ddnow = c - peak; });
        return { s: sym, outside: true, as_of: keys[keys.length - 1], first: keys[0], px: m[keys[keys.length - 1]], per_year: A, block: B,
          sigma: { now: sNow, hist: sAll, scale: sNow / sAll }, ddnow: Math.exp(ddnow) - 1, ddall: Math.exp(dd) - 1,
          lr: { from: keys[0], scale: 1, block: B, v: lr } };
      }).catch(function () { return null; });
  }

  // ------------------------------------------------------------------ the meter
  function verdict(rr, pt, ps, ev) {
    if (!ok(rr) || !ok(pt)) return { t: 'Not enough history', c: 'ps-dim' };
    if (ev > 0 && pt >= ps && rr >= 2) return { t: 'Odds and payoff both favour it', c: 'ps-good' };
    if (ev > 0) return { t: 'Small edge for the risk', c: '' };
    if (rr >= 2 && pt < ps) return { t: 'Big payoff, but the stop usually comes first', c: 'ps-bad' };
    return { t: 'The risk outweighs the reward', c: 'ps-bad' };
  }
  function bar(up, down) {
    var u = Math.abs(up || 0), dn = Math.abs(down || 0), tot = u + dn || 1;
    return '<div class="rr-bar" role="img" aria-label="reward against risk"><i class="rr-dn" style="width:' + (100 * dn / tot).toFixed(1) + '%"></i><i class="rr-up" style="width:' + (100 * u / tot).toFixed(1) + '%"></i></div>';
  }
  // Everything the meter shows for one symbol, with the reader's levels when given.
  function read(d, o) {
    o = o || {};
    var hd = d.mc && (d.mc.now || d.mc.hist), r = { s: d.s, px: d.px, as_of: d.as_of };
    if (o.target && o.stop) {
      var cu = custom(d, +o.target, +o.stop, +o.horizon || 0);
      r.lv = cu.lv; r.src = 'your levels';
      if (cu.lv.ok) { r.m = cu.m; r.pt = cu.odds && cu.odds.target; r.ps = cu.odds && cu.odds.stop; r.ev = cu.odds && cu.odds.ev; r.test = cu.test; r.range = cu.range; }
    } else {
      var pk = (d.picks || []).filter(function (p) { return p.lv && p.lv.ok; })[0], pid;
      if (pk) { pid = 'pick' + d.picks.indexOf(pk); r.lv = pk.lv; r.src = pk.src; r.test = pk.test; r.target = pk.target; r.stop = pk.stop; }
      else {
        var pl = (d.plans || [])[0];
        if (pl && pl.now) { pid = pl.id; r.lv = { ok: true, side: 'long', rr: pl.now.rr, up: pl.now.up, down: pl.now.down }; r.src = pl.name; r.test = pl.test; r.target = pl.now.target; r.stop = pl.now.stop; }
      }
      var po = hd && hd.plans && hd.plans[pid];
      if (po) { r.pt = po.target; r.ps = po.stop; r.ev = po.ev; r.m = po.m; }
      r.range = hd && hd.h && hd.h[String(r.m || 3)];
    }
    if (r.lv && r.lv.ok && !r.target) { r.target = o.target; r.stop = o.stop; }
    r.v = verdict(r.lv && r.lv.rr, r.pt, r.ps, r.ev);
    return r;
  }
  function meterHtml(d, o) {
    if (!d) return '<p class="ps-note">No price history found for this symbol.</p>';
    var r = read(d, o), w = d.win || {}, y1 = w['1y'] || {}, y3 = w['3y'] || {}, y5 = w['5y'] || {}, al = w.all || {};
    var cap = (y5.cap || {}), lv = r.lv || {}, t = r.test || {}, rg = r.range || {};
    var h = '<div class="rr-meter">';
    h += '<div class="rr-head"><b>' + esc(d.n || d.s) + '</b> <span class="ps-sym">' + esc(d.s) + '</span> <span class="ps-dim">' + esc(price(d.px)) + ' · ' + esc(d.as_of) + '</span>' +
      (r.src ? ' <span class="ps-chip">' + esc(r.src) + '</span>' : '') + '</div>';
    if (lv.ok) {
      h += '<div class="rr-big"><span class="rr-ratio">' + f2(lv.rr, 1) + ' : 1</span> reward to risk' + (lv.side === 'short' ? ' (a sell: target below, stop above)' : '') +
        '<span class="rr-v ' + r.v.c + '">' + esc(r.v.t) + '</span></div>';
      h += bar(lv.up, lv.down);
      h += '<div class="rr-lv"><span class="ps-bad">stop ' + esc(price(r.stop)) + ' (' + spct(lv.side === 'short' ? -lv.down : lv.down) + ')</span><span>now ' + esc(price(d.px)) + '</span><span class="ps-good">target ' + esc(price(r.target)) + ' (' + spct(lv.side === 'short' ? -lv.up : lv.up) + ')</span></div>';
      h += '<div class="rr-grid">' +
        cell('Target first', pct(r.pt), 'odds in ' + (r.m || 3) + ' month' + ((r.m || 3) > 1 ? 's' : '') + ' (Monte Carlo of real months)') +
        cell('Stop first', pct(r.ps), 'neither: ' + pct(ok(r.pt) && ok(r.ps) ? 1 - r.pt - r.ps : null)) +
        cell('Expected value', spct(r.ev), 'average result of the plan across the paths') +
        cell('Since 1996', t.n ? pct(t.win) + ' won' : '—', t.n ? t.n + ' tries at these distances, ' + sr(t.ev_r) + ' a trade' : 'not enough history') +
        cell('Went against first', t.mae_r ? f2(t.mae_r[0], 2) + 'R' : '—', 'typical dip before the close (half of trades went further)') +
        '</div>';
    } else if (lv.why) {
      h += '<p class="ps-note">' + esc(lv.why) + '.</p>';
    }
    h += '<div class="rr-grid">' +
      cell((r.m || 3) + '-month range', rg.p ? spct(rg.p[0], 0) + ' to ' + spct(rg.p[6], 0) : '—', rg.p ? 'middle ' + spct(rg.p[3], 1) + ', 5% and 95% of paths' : '') +
      cell('Odds of a 10% loss', pct(rg.p_loss10), 'worst fall along the way, 1 in 20: ' + pct(rg.dd && rg.dd[1])) +
      (d.outside ? cell('Worst fall since 1996', pct(d.ddall), 'now ' + pct(d.ddnow) + ' below its high') :
        cell('Sharpe, 1 year', f2(y1.sharpe), 'a year ago ' + f2((d.prev1y || {}).sharpe) + ' · Sortino ' + f2(y1.sortino)) +
        cell('Calmar, since 1996', f2(al.calmar), 'worst fall ' + pct(al.dd) + ', now ' + pct(d.ddnow)) +
        cell('Capture vs S&P 500', ok(cap.up) ? pct(cap.up) + ' up / ' + pct(cap.down) + ' down' : '—', '5 years of months · beta ' + f2(cap.beta))) +
      '</div>';
    if (d.outside) h += '<p class="ps-fine">Not on the daily list yet: worked out here from its own daily closes since ' + esc(d.first) + '.</p>';
    return h + '</div>';
  }
  function cell(l, v, s) { return '<div class="rr-c"><div class="ps-tl">' + esc(l) + '</div><div class="rr-cv">' + v + '</div><div class="ps-ts">' + esc(s || '') + '</div></div>'; }
  function compactHtml(d, o) {
    if (!d) return '<span class="ps-dim">risk/reward: no history</span>';
    var r = read(d, o), lv = r.lv || {};
    if (!lv.ok) return '<span class="ps-dim">risk/reward: ' + esc(lv.why || 'no levels') + '</span>';
    return '<span class="rr-mini ' + r.v.c + '" title="' + esc(r.v.t) + '">' + bar(lv.up, lv.down) + '<b>' + f2(lv.rr, 1) + ':1</b> · ' + pct(r.pt) + ' target first · EV ' + spct(r.ev) + '</span>';
  }

  var CSS = '.ps-scroll{overflow-x:auto;max-width:100%;-webkit-overflow-scrolling:touch}' + '.rr-meter{background:var(--panel,#12110C);border:1px solid var(--line,#2B2820);border-radius:8px;padding:12px 14px;font-size:12.5px}' +
    '.rr-head{font-family:var(--mono,monospace);margin-bottom:6px}.rr-big{font-family:var(--mono,monospace);font-size:13px;margin:4px 0 6px;display:flex;flex-wrap:wrap;gap:6px 12px;align-items:baseline}' +
    '.rr-ratio{font-size:24px;font-weight:600;color:var(--acc,#F0B429)}.rr-v{font-size:12px;padding:1px 8px;border:1px solid currentColor;border-radius:10px}' +
    '.rr-bar{display:flex;height:10px;border-radius:5px;overflow:hidden;background:#1b1912;margin:2px 0}.rr-bar i{display:block;height:10px}.rr-up{background:#5cc8a8}.rr-dn{background:#e07a6a}' +
    '.rr-lv{display:flex;justify-content:space-between;gap:8px;font-family:var(--mono,monospace);font-size:11px;margin:2px 0 8px;flex-wrap:wrap}' +
    '.rr-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(170px,100%),1fr));gap:8px;margin:6px 0}' +
    '.rr-c{background:var(--panel2,#17150E);border:1px solid var(--line,#2B2820);border-radius:6px;padding:7px 9px}.rr-cv{font-family:var(--mono,monospace);font-size:16px;font-weight:600}' +
    '.rr-opt-g td{background:#0d0c08;color:var(--acc,#F0B429);font-size:11px;letter-spacing:.04em;text-transform:uppercase}.rr-opt-on td{background:#1f1c12}.rr-opt-t td .ps-ts{max-width:320px}' +
    '.rr-mini{display:inline-flex;align-items:center;gap:6px;font-family:var(--mono,monospace);font-size:11px;cursor:pointer}.rr-mini .rr-bar{width:46px;height:7px}';
  function style(doc) {
    if (doc.getElementById('rr-css')) return;
    var s = doc.createElement('style'); s.id = 'rr-css'; s.textContent = CSS; doc.head.appendChild(s);
  }
  function meter(el, o) {
    var win = el.ownerDocument.defaultView || root;
    style(el.ownerDocument);
    el.innerHTML = '<p class="ps-note">Reading the risk versus reward meter…</p>';
    return detail(win, o.sym).then(function (d) {
      if (d && !d.n) return board(win).then(function (b) { var row = b.by[d.s]; if (row) d.n = row.n; return d; }, function () { return d; });
      return d;
    }).then(function (d) { el.innerHTML = meterHtml(d, o); return d; });
  }
  function attach(rootEl) {
    var doc = rootEl.ownerDocument || rootEl, win = doc.defaultView || root;
    style(doc);
    var els = rootEl.querySelectorAll('[data-jh-rr]:not([data-rr-done])');
    Array.prototype.forEach.call(els, function (el) {
      el.setAttribute('data-rr-done', '1');
      var o = { sym: el.getAttribute('data-jh-rr'), target: +el.getAttribute('data-target') || null, stop: +el.getAttribute('data-stop') || null, horizon: +el.getAttribute('data-horizon') || null };
      detail(win, o.sym).then(function (d) {
        el.innerHTML = compactHtml(d, o);
        el.onclick = function () {
          var q = '#t=' + encodeURIComponent(norm(o.sym)) + (o.target && o.stop ? '&tg=' + o.target + '&st=' + o.stop + (o.horizon ? '&h=' + o.horizon : '') : '');
          win.open('/risk-reward.html' + q, '_blank');
        };
      });
    });
  }

  // ------------------------------------------------------------------ picks lists (this page and any page with [data-jh-rr-list])
  var SRC_NAME = { 'asset-picker': 'Asset picker', 'opportunity-finder': 'Opportunity finder', 'portfolio-builder': 'Portfolio builder', 'sell-strategies': 'Sell strategies' };
  function picksDoc(win) {
    if (!cache.picks) cache.picks = getJson(win, 'data/risk-reward/picks.json');
    return cache.picks;
  }
  // One row per pick: its levels, reward to risk, the odds of target before stop and its expected value (Monte Carlo,
  // volatility now), and how the same distances did since 1996. Best reward to risk first; picks without levels last.
  function picksTable(pk, src, limit) {
    var items = [];
    (pk.symbols || []).forEach(function (s) { (s.picks || []).forEach(function (p) { if (!src || p.src === src) items.push({ s: s, p: p }); }); });
    if (!items.length) return '<p class="ps-note">No picks from ' + esc(SRC_NAME[src] || src || 'the pickers') + ' in today\'s risk versus reward file yet.</p>';
    var spx = items.filter(function (it) { return it.s.s === 'SPY'; });
    items = spx.concat(items.filter(function (it) { return it.s.s !== 'SPY'; }).sort(function (a, b) {
      var x = a.p.lv && a.p.lv.ok ? a.p.lv.rr : -1, y = b.p.lv && b.p.lv.ok ? b.p.lv.rr : -1; return y - x;
    }));
    var h = '<table class="ps-t rr-picks"><thead><tr><th class="l">Pick</th>' + (src ? '' : '<th class="l">From</th>') + '<th>Price</th><th>Stop</th><th>Target</th><th>Reward : risk</th>' +
      '<th title="odds the target comes before the stop at the pick\'s horizon, Monte Carlo of its own real months scaled to volatility now">Target 1st</th><th>Stop 1st</th><th title="average result of the plan across the paths">EV</th>' +
      '<th title="the same distances tried every week since 1996, levels from the price at each entry">Won since 96</th><th>EV in R</th><th class="l">Read</th></tr></thead><tbody>';
    items.slice(0, limit || 400).forEach(function (it) {
      var p = it.p, lv = p.lv || {}, t = p.test || {}, o = p.odds || {}, v = verdict(lv.rr, o.target, o.stop, o.ev);
      var q = '/risk-reward.html#t=' + encodeURIComponent(it.s.s) + (lv.ok ? '&tg=' + (+p.target).toPrecision(6) + '&st=' + (+p.stop).toPrecision(6) + (p.h ? '&h=' + p.h : '') : '');
      h += '<tr data-s="' + esc(it.s.s) + '"><td class="l"><a class="ps-name" href="' + q + '">' + esc(it.s.n || it.s.s) + '</a> <span class="ps-sym">' + esc(it.s.s) + '</span></td>' +
        (src ? '' : '<td class="l">' + esc(SRC_NAME[p.src] || p.src) + '</td>') + '<td>' + price(it.s.px) + '</td>';
      if (!lv.ok) { h += '<td colspan="8" class="l ps-dim">' + esc(lv.why || 'no stop or target given: the standard plan is on its page') + '</td><td class="l"></td></tr>'; return; }
      h += '<td class="ps-bad">' + price(p.stop) + '</td><td class="ps-good">' + price(p.target) + '</td><td><b>' + f2(lv.rr, 1) + ':1</b>' + (lv.side === 'short' ? ' <span class="ps-chip">sell</span>' : '') + (p.from_range ? ' <span class="ps-chip" title="from the picker\'s 10% and 90% range for the next 12 months">range</span>' : '') + '</td>' +
        '<td>' + pct(o.target) + '</td><td>' + pct(o.stop) + '</td><td class="' + cls(o.ev) + '">' + spct(o.ev) + '</td><td>' + (t.n ? pct(t.win) : '—') + '</td><td class="' + cls(t.ev_r) + '">' + sr(t.ev_r) + '</td><td class="l ' + v.c + '">' + esc(v.t) + '</td></tr>';
    });
    return '<div class="ps-scroll">' + h + '</tbody></table></div><p class="ps-fine">Odds and ranges are history\'s, built from each one\'s own months since 1996; not a forecast. As of ' + esc(pk.as_of || '') + '.</p>';
  }
  function attachLists(rootEl) {
    var doc = rootEl.ownerDocument || rootEl, win = doc.defaultView || root;
    var els = rootEl.querySelectorAll('[data-jh-rr-list]:not([data-rr-done])');
    if (!els.length) return;
    style(doc);
    Array.prototype.forEach.call(els, function (el) {
      el.setAttribute('data-rr-done', '1');
      el.innerHTML = '<p class="ps-note">Reading risk versus reward…</p>';
      picksDoc(win).then(function (pk) { el.innerHTML = picksTable(pk, el.getAttribute('data-jh-rr-list') || null, +el.getAttribute('data-limit') || 60); })
        .catch(function () { el.innerHTML = '<p class="ps-note">The risk versus reward file is not ready yet.</p>'; });
    });
  }

  // Holdings: the standard plan for each (stop one 3-month volatility move down, target two up, so 2 to 1) with its
  // odds, record since 1996 and its return for the risk, from the daily board. S&P 500 first, then as listed.
  function holdingsTable(b, syms) {
    var seen = {}, list = [];
    syms.map(norm).forEach(function (x) { if (x && !seen[x]) { seen[x] = 1; list.push(x); } });
    if (!list.length) return '<p class="ps-note">No holdings yet. Type them in the box above or pick a ready-made portfolio, and each one\'s risk versus reward shows here.</p>';
    list = ['SPY'].concat(list.filter(function (x) { return x !== 'SPY'; }));
    var h = '<table class="ps-t rr-hold"><thead><tr><th class="l">Holding</th><th title="standard plan: one 3-month volatility move down">Stop</th><th title="two moves up: 2 to 1 reward to risk">Target</th>' +
      '<th title="odds the target comes before the stop within 3 months, volatility now">Target 1st</th><th>Stop 1st</th><th>Plan EV</th><th title="the same plan entered every week since 1996">Won since 96</th>' +
      '<th title="5% and 95% of 3-month paths">3m range</th><th>Sharpe 1y</th><th title="Sharpe now minus a year ago">Chg on yr</th><th>Sortino 3y</th><th>Calmar 5y</th><th title="share of the S&P 500\'s up / down months taken, 5 years">Capture up / down</th><th class="l">Read</th></tr></thead><tbody>';
    list.forEach(function (x, i) {
      var r = b.by[x], link = '/risk-reward.html#t=' + encodeURIComponent(x);
      if (!r) { h += '<tr data-s="' + esc(x) + '"><td class="l"><a class="ps-name" href="' + link + '">' + esc(x) + '</a></td><td colspan="13" class="l ps-dim">not on the daily list: open it to work it out from its own history</td></tr>'; return; }
      var c = ok(r.sh1) && ok(r.sh1p) ? r.sh1 - r.sh1p : null, v = verdict(2, r.mtg, r.mst, r.mev);
      h += '<tr data-s="' + esc(x) + '"' + (i === 0 ? ' class="ps-pin"' : '') + '><td class="l"><a class="ps-name" href="' + link + '">' + esc(r.n || x) + '</a> <span class="ps-sym">' + esc(x) + '</span></td>' +
        '<td class="ps-bad">' + spct(r.pdn, 0) + '</td><td class="ps-good">' + spct(r.pup, 0) + '</td><td>' + pct(r.mtg) + '</td><td>' + pct(r.mst) + '</td><td class="' + cls(r.mev) + '">' + spct(r.mev) + '</td>' +
        '<td>' + pct(r.pw) + '</td><td>' + (r.m3 ? spct(r.m3[0], 0) + ' / ' + spct(r.m3[2], 0) : '—') + '</td><td>' + f2(r.sh1) + '</td><td class="' + cls(c) + '">' + (ok(c) ? (c > 0 ? '+' : '') + c.toFixed(2) : '—') + '</td>' +
        '<td>' + f2(r.so3) + '</td><td>' + f2(r.ca5) + '</td><td>' + pct(r.up5) + ' / ' + pct(r.dn5) + '</td><td class="l ' + v.c + '">' + esc(v.t) + '</td></tr>';
    });
    return '<div class="ps-scroll">' + h + '</tbody></table></div><p class="ps-fine">Standard plan for every holding: stop one 3-month volatility move below today\'s close, target two moves above (2 to 1). Odds from thousands of paths of each one\'s own months since 1996; as of ' + esc(b.as_of) + '. Open a name to try your own levels.</p>';
  }
  function holdingSyms(doc, spec) {
    if (spec.charAt(0) === '#') {   // a holdings box: the first word of each line, as the portfolio risk engine reads it
      var el = doc.querySelector(spec);
      return String(el && el.value || '').split(/[\n,;]+/).map(function (l) { return (l.trim().split(/\s+/)[0] || '').replace(/^[A-Z]+:/i, ''); })
        .filter(function (t) { return /^[A-Za-z][A-Za-z0-9.\-^=]{0,14}$/.test(t); });
    }
    return spec.split(/[\s,]+/).filter(Boolean);
  }
  function attachHoldings(rootEl) {
    var doc = rootEl.ownerDocument || rootEl, win = doc.defaultView || root;
    var els = rootEl.querySelectorAll('[data-jh-rr-holdings]:not([data-rr-done])');
    if (!els.length) return;
    style(doc);
    Array.prototype.forEach.call(els, function (el) {
      el.setAttribute('data-rr-done', '1');
      var spec = el.getAttribute('data-jh-rr-holdings') || '';
      function draw() {
        board(win).then(function (b) {
          if (spec.charAt(0) === '#' || spec.indexOf(',') >= 0 || /^[A-Z]/.test(spec)) { el.innerHTML = holdingsTable(b, holdingSyms(doc, spec)); return; }
          return picksDoc(win).then(function (pk) {   // a picker's name: its symbols
            var syms = [];
            (pk.symbols || []).forEach(function (s) { if ((s.picks || []).some(function (p) { return p.src === spec; })) syms.push(s.s); });
            el.innerHTML = syms.length ? holdingsTable(b, syms) : '<p class="ps-note">No holdings from ' + esc(SRC_NAME[spec] || spec) + ' in today\'s risk versus reward file yet.</p>';
          });
        }).catch(function () { el.innerHTML = '<p class="ps-note">The risk versus reward file is not ready yet.</p>'; });
      }
      el.innerHTML = '<p class="ps-note">Reading risk versus reward…</p>';
      draw();
      if (spec.charAt(0) === '#') {
        var box = doc.querySelector(spec), t = null;
        if (box) box.addEventListener('input', function () { win.clearTimeout(t); t = win.setTimeout(draw, 900); });
        Array.prototype.forEach.call(doc.querySelectorAll(el.getAttribute('data-redraw-on') || '#re-run,#re-presets'), function (b) { b.addEventListener('click', function () { win.setTimeout(draw, 300); }); });
      }
    });
  }

  // ------------------------------------------------------------------ charts
  // ------------------------------------------------------------------ options payoff maps
  function optIndex(win) {
    if (!cache.optIndex) cache.optIndex = getJson(win, 'data/risk-reward/options.json').catch(function () { return null; });
    return cache.optIndex;
  }
  function optDoc(win, sym) {
    sym = norm(sym);
    if (!cache['o:' + sym]) cache['o:' + sym] = getJson(win, 'data/risk-reward/o/' + encodeURIComponent(sym) + '.json').catch(function () { return null; });
    return cache['o:' + sym];
  }
  function legText(m, st) {
    return st.legs.map(function (l) {
      if (l.k === 'S') return (l.q > 0 ? 'own' : 'short') + ' the shares';
      return (l.q > 0 ? 'buy' : 'sell') + ' ' + Math.abs(l.q) + ' ' + (l.k === 'C' ? 'call' : 'put') + ' ' + price(l.K) + ' at ' + f2(l.p);
    }).join(', ');
  }
  function optPct(v) { return ok(v) ? (v > 0 ? '+' : '') + (+v).toFixed(1) + '%' : '—'; }
  function payoffSvg(m, st) {
    var W = 1100, H = 300, L = 54, R = 12, T = 12, Bm = 28, lo = m.grid[0], hi = m.grid[1], nb = m.grid[2];
    var stock = null;
    (m.strategies || []).forEach(function (x) { if (x.key === 'stock') stock = x; });
    var ys = [];
    st.curve.forEach(function (p) { ys.push(p[1]); });
    if (stock) stock.curve.forEach(function (p) { ys.push(p[1]); });
    var y0 = Math.max(-110, Math.min.apply(null, ys.concat([0]))), y1 = Math.min(400, Math.max.apply(null, ys.concat([0])));
    if (y1 - y0 < 10) { y1 += 5; y0 -= 5; }
    var X = function (r) { return L + (r - lo) / (hi - lo) * (W - L - R); }, Y = function (v) { return T + (y1 - Math.max(y0, Math.min(y1, v))) / (y1 - y0) * (H - T - Bm); };
    var g = '', i;
    var hh = m.hist_hist || [], mh = m.mkt_hist || [], top = Math.max.apply(null, hh.concat(mh).concat([0.0001])), bw = (W - L - R) / nb;
    for (i = 0; i < nb; i++) {
      var hgt = (hh[i] || 0) / top * (H - T - Bm) * 0.45;
      if (hgt > 0) g += '<rect x="' + (L + i * bw + 1).toFixed(1) + '" y="' + (H - Bm - hgt).toFixed(1) + '" width="' + Math.max(1, bw - 2).toFixed(1) + '" height="' + hgt.toFixed(1) + '" fill="#5cc8a8" fill-opacity=".22"/>';
    }
    var md = '';
    for (i = 0; i < nb; i++) { var yy = H - Bm - (mh[i] || 0) / top * (H - T - Bm) * 0.45; md += (i ? 'L' : 'M') + (L + i * bw).toFixed(1) + ',' + yy.toFixed(1) + 'L' + (L + (i + 1) * bw).toFixed(1) + ',' + yy.toFixed(1); }
    if (mh.length) g += '<path d="' + md + '" fill="none" stroke="#8fb3ff" stroke-width="1.2" stroke-opacity=".8"/>';
    for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + Math.round(v) + '%</text>'; }
    g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#6a6455"/>';
    for (i = 0; i <= 8; i++) { var r = lo + (hi - lo) * i / 8; g += '<text class="ps-ax" x="' + X(r).toFixed(1) + '" y="' + (H - 8) + '" text-anchor="middle">' + esc(price(m.spot * r)) + (Math.abs(r - 1) < 1e-9 ? ' now' : '') + '</text>'; }
    g += '<line x1="' + X(1).toFixed(1) + '" x2="' + X(1).toFixed(1) + '" y1="' + T + '" y2="' + (H - Bm) + '" stroke="#8a836f" stroke-dasharray="2 3"/>';
    function path(c) { return c.map(function (p, j) { return (j ? 'L' : 'M') + X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1); }).join(''); }
    if (stock && st.key !== 'stock') g += '<path d="' + path(stock.curve) + '" fill="none" stroke="#8a836f" stroke-width="1.2" stroke-dasharray="4 3"/>';
    g += '<path d="' + path(st.curve) + '" fill="none" stroke="#F0B429" stroke-width="2.4"/>';
    (st.be || []).forEach(function (b) { var r = b / m.spot; if (r > lo && r < hi) g += '<circle cx="' + X(r).toFixed(1) + '" cy="' + Y(0).toFixed(1) + '" r="4" fill="#000" stroke="#F0B429" stroke-width="1.6"/>'; });
    return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Profit and loss at expiry for ' + esc(st.name) + '">' + g + '</svg>';
  }
  function optHtml(m, sel) {
    var sts = m.strategies || [], st = null;
    sts.forEach(function (x) { if (x.key === sel) st = x; });
    if (!st) { st = sts.slice().filter(function (x) { return x.hist; }).sort(function (a, b) { return b.hist.ev - a.hist.ev; })[0] || sts[0]; }
    var exp = new Date(m.expiry * 1000).toISOString().slice(0, 10), h = '';
    h += '<p class="ps-note"><b>' + esc(m.n || m.s) + '</b> at ' + esc(price(m.spot)) + ' · options expiring <b>' + esc(exp) + '</b> (' + Math.round(m.cal_days) + ' days, ' + m.trading_days + ' trading days)' +
      (ok(m.iv) ? ' · the market prices a yearly swing of <b>' + pct(m.iv) + '</b>' : '') + ' · tap a row to draw it.</p>';
    var views = [['up', 'For a rise'], ['flat', 'For a flat or slow market'], ['down', 'For a fall or a hedge']];
    h += '<div class="ps-tablewrap"><table class="ps-table rr-opt-t"><thead><tr><th>Structure</th><th>Put up</th><th>Worst</th><th>Best</th><th>Break-even</th>' +
      '<th title="Share of every stretch of the same length since 1996 that ended in profit">Wins, history</th><th title="The option market\'s own odds at its implied volatility">Wins, market</th>' +
      '<th title="Average result over every stretch since 1996">Average, history</th><th>Bad 1 in 10</th><th>Good 1 in 10</th><th>Best : worst</th></tr></thead><tbody>';
    views.forEach(function (v) {
      var grp = sts.filter(function (x) { return x.view === v[0]; });
      if (!grp.length) return;
      h += '<tr class="rr-opt-g"><td colspan="11">' + esc(v[1]) + '</td></tr>';
      grp.forEach(function (x) {
        var hs = x.hist || {}, mk = x.mkt || {};
        h += '<tr data-opt="' + esc(x.key) + '"' + (x === st ? ' aria-selected="true" class="rr-opt-on"' : '') + ' style="cursor:pointer">' +
          '<td><b>' + esc(x.name) + '</b>' + (x.model ? ' <span class="ps-dim" title="No live bid on a leg; priced from its last trade or its own implied volatility">*</span>' : '') + '<div class="ps-ts">' + esc(legText(m, x)) + '</div></td>' +
          '<td>' + esc(price(x.capital)) + '</td><td class="ps-bad">' + optPct(x.max_loss) + '</td><td class="ps-good">' + (x.max_gain == null ? 'no cap' : optPct(x.max_gain)) + '</td>' +
          '<td>' + (x.be && x.be.length ? x.be.map(function (b) { return esc(price(b)) + ' (' + spct(b / m.spot - 1) + ')'; }).join('<br>') : '—') + '</td>' +
          '<td>' + pct(hs.pop) + '</td><td>' + pct(mk.pop) + '</td><td class="' + cls(hs.ev) + '">' + optPct(hs.ev) + '</td>' +
          '<td class="ps-bad">' + optPct(hs.p10) + '</td><td class="ps-good">' + optPct(hs.p90) + '</td><td>' + (ok(x.rr) ? f2(x.rr, 1) + ' : 1' : '—') + '</td></tr>';
      });
    });
    h += '</tbody></table></div>';
    h += '<div class="ps-chartwrap" id="rr-opt-chart">' + payoffSvg(m, st) + '</div>';
    var hs2 = st.hist || {};
    h += '<p class="ps-note"><b style="color:#F0B429">' + esc(st.name) + '</b>: ' + esc(legText(m, st)) + '. Money put up ' + esc(price(st.capital)) + ' a share. ' +
      (ok(hs2.pop) ? 'In every ' + m.trading_days + '-day stretch since 1996 it would have made money ' + pct(hs2.pop) + ' of the time, ' + optPct(hs2.ev) + ' on average; ' + pct(hs2.big_loss) + ' of stretches lost half or more. ' : '') +
      (ok(st.spread_cost) && st.spread_cost > 0 ? 'Crossing the bid/ask spread costs about ' + f2(st.spread_cost, 1) + '% more. ' : '') + '</p>';
    h += '<p class="ps-note">Gold line: profit or loss at expiry as a share of the money put up. Dashed grey: just owning the shares. Green bars: where the price ended over every stretch of the same length since 1996. Blue steps: where the option market expects it to end. Circles mark break-even prices. Results are at expiry only; dividends, early exercise and commissions are left out.</p>';
    return h;
  }
  function attachOptions(el, win, sym) {
    if (!el) return;
    el.innerHTML = '<p class="ps-note">Reading option quotes for ' + esc(sym) + '…</p>';
    return optDoc(win, sym).then(function (m) {
      if (!m) {
        optIndex(win).then(function (ix) {
          var list = ((ix && ix.symbols) || []).slice(0, 60);
          el.innerHTML = '<p class="ps-note">No payoff map for ' + esc(sym) + ' today. Maps are made each evening from real option quotes for the S&amp;P 500 fund, the key markets and the picks with the best odds' +
            (list.length ? ': ' + list.map(function (r) { return '<button class="ps-btn" data-optsym="' + esc(r.s) + '">' + esc(r.s) + '</button>'; }).join(' ') : '.') + '</p>';
        });
        return;
      }
      var sel = null;
      function draw() { el.innerHTML = optHtml(m, sel); }
      draw();
      el.onclick = function (ev) {
        var tr = ev.target.closest('tr[data-opt]');
        if (tr) { sel = tr.getAttribute('data-opt'); draw(); }
      };
    });
  }
  function lineChart(series, xs, o) {
    o = o || {};
    var W = o.w || 1100, H = o.h || 240, L = 54, R = 12, T = 10, Bm = 24, ys = [];
    series.forEach(function (s) { s.v.forEach(function (v) { if (ok(v)) ys.push(v); }); });
    if (!ys.length) return '<p class="ps-note">No data.</p>';
    var y0 = Math.min.apply(null, ys), y1 = Math.max.apply(null, ys);
    if (o.zero) { y0 = Math.min(y0, 0); y1 = Math.max(y1, 0); }
    if (y1 === y0) { y1 += 0.01; y0 -= 0.01; }
    var n = xs.length, X = function (i) { return L + i / Math.max(1, n - 1) * (W - L - R); }, Y = function (v) { return T + (y1 - v) / (y1 - y0) * (H - T - Bm); };
    var g = '', i, fmt = o.fmt || function (v) { return f2(v, 1); };
    for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + esc(fmt(v)) + '</text>'; }
    if (o.zero) g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#6a6455"/>';
    for (i = 0; i <= 6; i++) { var k = Math.round((n - 1) * i / 6); g += '<text class="ps-ax" x="' + X(k).toFixed(1) + '" y="' + (H - 6) + '" text-anchor="' + (i === 0 ? 'start' : i === 6 ? 'end' : 'middle') + '">' + esc(o.xfmt ? o.xfmt(xs[k]) : String(xs[k]).slice(0, 4)) + '</text>'; }
    (o.areas || []).forEach(function (a) {
      var top = '', bot = '';
      for (var j = 0; j < n; j++) { top += (j ? 'L' : 'M') + X(j).toFixed(1) + ',' + Y(a.hi[j]).toFixed(1); }
      for (j = n - 1; j >= 0; j--) bot += 'L' + X(j).toFixed(1) + ',' + Y(a.lo[j]).toFixed(1);
      g += '<path d="' + top + bot + 'Z" fill="' + a.fill + '"/>';
    });
    series.forEach(function (s) {
      var d = '', on = false;
      s.v.forEach(function (v, j) { if (!ok(v)) { on = false; return; } d += (on ? 'L' : 'M') + X(j).toFixed(1) + ',' + Y(v).toFixed(1); on = true; });
      g += '<path d="' + d + '" fill="none" stroke="' + s.color + '" stroke-width="' + (s.width || 1.6) + '"' + (s.dash ? ' stroke-dasharray="4 3"' : '') + '/>';
    });
    return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(o.label || 'chart') + '" data-n="' + n + '" data-l="' + L + '" data-r="' + R + '" data-w="' + W + '">' + g + '<line class="rr-x" x1="0" x2="0" y1="' + T + '" y2="' + (H - Bm) + '" stroke="#8a836f" stroke-dasharray="2 3" style="display:none"/></svg>';
  }
  function hover(wrap, tip, fn) {
    var svg = wrap.querySelector('svg'); if (!svg) return;
    var cross = svg.querySelector('.rr-x'), n = +svg.getAttribute('data-n'), W = +svg.getAttribute('data-w'), L = +svg.getAttribute('data-l'), R = +svg.getAttribute('data-r');
    function at(ev) {
      var b = svg.getBoundingClientRect(), x = (ev.clientX - b.left) / b.width * W;
      var k = Math.max(0, Math.min(n - 1, Math.round((x - L) / (W - L - R) * (n - 1))));
      var px = L + k / Math.max(1, n - 1) * (W - L - R);
      if (cross) { cross.setAttribute('x1', px); cross.setAttribute('x2', px); cross.style.display = ''; }
      tip.innerHTML = fn(k);
    }
    svg.addEventListener('mousemove', at);
    svg.addEventListener('click', at);
    svg.addEventListener('mouseleave', function () { if (cross) cross.style.display = 'none'; tip.innerHTML = tip.getAttribute('data-hint') || ''; });
  }
  function scatter(pts, o) {
    var W = 1100, H = o.h || 420, L = 54, R = 14, T = 12, Bm = 30;
    var xs = pts.map(function (p) { return p.x; }), ys = pts.map(function (p) { return p.y; });
    var qx = xs.slice().sort(asc), qy = ys.slice().sort(asc);
    var x0 = 0, x1 = Math.max(pctl(qx, 98), 0.05), y0 = Math.min(pctl(qy, 2), -0.05), y1 = Math.max(pctl(qy, 98), 0.05);
    var X = function (v) { return L + (Math.max(x0, Math.min(x1, v)) - x0) / (x1 - x0) * (W - L - R); }, Y = function (v) { return T + (y1 - Math.max(y0, Math.min(y1, v))) / (y1 - y0) * (H - T - Bm); };
    var g = '', i;
    for (i = 0; i <= 4; i++) { var v = y0 + (y1 - y0) * i / 4; g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 6) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + pct(v) + '</text>'; }
    for (i = 0; i <= 5; i++) { var u = x0 + (x1 - x0) * i / 5; g += '<text class="ps-ax" x="' + X(u).toFixed(1) + '" y="' + (H - 10) + '" text-anchor="middle">' + pct(u) + '</text>'; }
    g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '" stroke="#6a6455"/>';
    var spx = pts.filter(function (p) { return p.s === 'SPY'; })[0];
    if (spx && spx.x > 0) {   // the S&P 500's own return for the risk: above the line beats it
      var k = spx.y / spx.x;
      g += '<line x1="' + X(0) + '" y1="' + Y(0) + '" x2="' + X(x1).toFixed(1) + '" y2="' + Y(k * x1).toFixed(1) + '" stroke="#F0B429" stroke-dasharray="4 4" opacity=".6"/>';
    }
    pts.forEach(function (p) {
      g += '<circle data-s="' + esc(p.s) + '" cx="' + X(p.x).toFixed(1) + '" cy="' + Y(p.y).toFixed(1) + '" r="' + (p.s === 'SPY' ? 6 : p.big ? 4 : 2.6) + '" fill="' + p.c + '" fill-opacity="' + (p.s === 'SPY' ? 1 : 0.75) + '"><title>' + esc(p.t) + '</title></circle>';
    });
    if (spx) g += '<text class="ps-val" x="' + (X(spx.x) + 8).toFixed(1) + '" y="' + (Y(spx.y) - 6).toFixed(1) + '">S&amp;P 500</text>';
    g += '<text class="ps-ax" x="' + (W - R) + '" y="' + (H - 0) + '" text-anchor="end">' + esc(o.xl) + '</text>';
    return '<svg class="ps-chart ps-scatter" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="' + esc(o.label) + '">' + g + '</svg>';
  }

  // ------------------------------------------------------------------ the page
  var COLS = [
    { k: 'n', l: 'Name', cls: 'l' },
    { k: 'px', l: 'Price', f: price },
    { k: 'pdn', l: 'Stop', f: function (v) { return spct(v, 0); }, t: 'stop of the standard plan (one 3-month volatility move down)' },
    { k: 'pup', l: 'Target', f: function (v) { return spct(v, 0); }, t: 'target of the standard plan (two moves up): 2 to 1 reward to risk' },
    { k: 'mtg', l: 'Target 1st', f: pct, heat: 0.5, mid: 0.33, t: 'odds the target comes before the stop within 3 months (Monte Carlo, volatility now)' },
    { k: 'mev', l: 'Plan EV', f: spct, heat: 0.06, t: 'expected value of the standard plan across the Monte Carlo paths' },
    { k: 'pw', l: 'Won since 96', f: pct, t: 'share of the standard plan\'s past tries that ended in profit (entered every 5 days since 1996)' },
    { k: 'pev', l: 'EV in R', f: sr, heat: 0.4, t: 'average result of those tries in multiples of the risk taken' },
    { k: 'p_up3', l: 'Up in 3m', f: pct, t: 'share of all 3-month stretches since 1996 that ended higher' },
    { k: 'ev3', l: '3m EV', f: spct, heat: 0.05, t: 'average 3-month stretch since 1996' },
    { k: 'omega3', l: 'Omega', f: f2, t: 'sum of 3-month gains over sum of 3-month losses since 1996 (above 1: gains outweigh losses)' },
    { k: 'm3', l: '3m range', f: function (v) { return v ? spct(v[0], 0) + ' / ' + spct(v[2], 0) : '—'; }, sortv: function (v) { return v ? v[0] : null; }, t: '5% and 95% of 3-month Monte Carlo paths' },
    { k: 'r1', l: '1y return', f: spct, heat: 0.4 },
    { k: 'sh1', l: 'Sharpe 1y', f: f2, heat: 1.5, t: 'return over the 3-month bill rate per unit of volatility' },
    { k: 'sh1c', l: 'Chg on yr', f: function (v) { return ok(v) ? (v > 0 ? '+' : '') + v.toFixed(2) : '—'; }, heat: 1.5, t: 'Sharpe now minus Sharpe a year ago: a turn shows here first' },
    { k: 'so3', l: 'Sortino 3y', f: f2, t: 'like Sharpe but only falls count as risk' },
    { k: 'ca5', l: 'Calmar 5y', f: f2, t: 'yearly return over the worst fall' },
    { k: 'dd', l: 'Worst fall', f: function (v) { return pct(v, 0); }, t: 'worst fall since 1996 (or since it started trading)' },
    { k: 'ddnow', l: 'Below high', f: function (v) { return pct(v, 0); } },
    { k: 'up5', l: 'Up capture', f: pct, t: 'share of the S&P 500\'s up months it captured (5 years)' },
    { k: 'dn5', l: 'Down capture', f: pct, t: 'share of the S&P 500\'s down months it took (5 years); lower is better' }
  ];

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    style(doc);
    var S = { sort: 'score', dir: -1, kind: 'all', q: '', sel: null, limit: 120, fanNow: true, roll: 'sharpe' };
    var B = null;
    function status(h) { $('rr-status').innerHTML = h; }

    function score(r) {   // biggest gains for the smallest risk: Sortino over three years, then the plan's edge
      var a = ok(r.so3) ? r.so3 : ok(r.so1) ? r.so1 * 0.5 : -9;
      return a + (ok(r.pev) ? r.pev : 0);
    }
    function rows() {
      var q = S.q.toUpperCase(), out = B.list.filter(function (r) {
        if (r.s === 'SPY') return false;
        if (S.kind === 'picks' && !r.src) return false;
        if (S.kind !== 'all' && S.kind !== 'picks' && S.kind !== 'sp' && r.k !== S.kind) return false;
        if (S.kind === 'sp' && !r.sp) return false;
        if (q && (r.s + ' ' + (r.n || '')).toUpperCase().indexOf(q) < 0) return false;
        return true;
      });
      var col = COLS.filter(function (c) { return c.k === S.sort; })[0];
      var key = S.sort === 'score' ? score : function (r) { var v = r[S.sort]; return col && col.sortv ? col.sortv(v) : v; };
      out.sort(function (a, b) {
        var x = key(a), y = key(b);
        if (typeof x === 'string' || typeof y === 'string') return S.dir * String(x || '').localeCompare(String(y || ''));
        if (!ok(x)) return 1; if (!ok(y)) return -1;
        return S.dir * (x - y);
      });
      return out;
    }
    function rowHtml(r, pin) {
      return '<tr' + (pin ? ' class="ps-pin"' : '') + ' data-s="' + esc(r.s) + '">' + COLS.map(function (c) {
        var v = r[c.k];
        if (c.k === 'n') return '<td class="l"><button type="button" class="ps-name" data-open="' + esc(r.s) + '">' + esc(r.n || r.s) + '</button><span class="ps-sym">' + esc(r.s) + '</span>' + (r.src ? ' <span class="ps-chip" title="' + esc(r.src.join(', ')) + '">pick</span>' : '') + '</td>';
        var st = c.heat ? heat(c.mid != null ? v - c.mid : v, c.heat) : '';
        return '<td' + (st ? ' style="' + st + ';color:#0C0B09;font-weight:600"' : '') + '>' + (c.f ? c.f(v) : esc(v)) + '</td>';
      }).join('') + '</tr>';
    }
    function drawBoard() {
      B.list.forEach(function (r) { r.sh1c = ok(r.sh1) && ok(r.sh1p) ? r.sh1 - r.sh1p : null; });
      var list = rows(), spx = B.by.SPY;
      var h = '<table class="ps-t rr-board"><thead><tr>' + COLS.map(function (c) {
        return '<th class="ps-sort' + (c.cls ? ' ' + c.cls : '') + (S.sort === c.k ? ' ps-on' : '') + '" data-k="' + c.k + '"' + (c.t ? ' title="' + esc(c.t) + '"' : '') + '>' + esc(c.l) + (S.sort === c.k ? (S.dir < 0 ? ' ▼' : ' ▲') : '') + '</th>';
      }).join('') + '</tr></thead><tbody>';
      if (spx) h += rowHtml(spx, true);
      list.slice(0, S.limit).forEach(function (r) { h += rowHtml(r, false); });
      h += '</tbody></table>';
      $('rr-board').innerHTML = h;
      $('rr-more').style.display = list.length > S.limit ? '' : 'none';
      $('rr-more').textContent = 'Show all ' + list.length;
      $('rr-count').textContent = list.length + ' shown' + (S.sort === 'score' ? ' · best return for the risk first (Sortino over 3 years plus the plan\'s edge)' : '');
    }
    function drawTiles() {
      var r = B.by.SPY || {}, h = '';
      function tile(l, v, s) { h += '<div class="ps-tile"><div class="ps-tl">' + esc(l) + '</div><div class="ps-tv">' + v + '</div><div class="ps-ts">' + s + '</div></div>'; }
      tile('S&P 500: up in 3 months', pct(r.p_up3), 'share of 3-month stretches since 1996 · average ' + spct(r.ev3) + ' · Omega ' + f2(r.omega3));
      tile('Standard plan, target first', pct(r.mtg), 'stop ' + spct(r.pdn) + ', target ' + spct(r.pup) + ' · stop first ' + pct(r.mst) + ' · EV ' + spct(r.mev));
      tile('Since 1996 at those distances', pct(r.pw) + ' won', r.pn + ' tries · ' + sr(r.pev) + ' a trade · typical dip ' + f2(r.pmae) + 'R');
      tile('Next 3 months, 5% to 95%', r.m3 ? spct(r.m3[0], 0) + ' to ' + spct(r.m3[2], 0) : '—', 'odds of a loss ' + pct(r.ml3) + ', of 10% or more ' + pct(r.ml10));
      tile('Sharpe, 1 year', f2(r.sh1), 'a year ago ' + f2(r.sh1p) + ' · 3y ' + f2(r.sh3) + ' · since 1996 ' + f2(r.sha));
      tile('Worst fall since 1996', pct(r.dd, 0), 'now ' + pct(r.ddnow) + ' below its high · Calmar ' + f2(r.cal));
      $('rr-tiles').innerHTML = h;
    }
    function drawScatter() {
      var col = { fund: '#7aa2f7', stock: '#b5ad99', coin: '#F0B429' };
      var pts = B.list.filter(function (r) { return ok(r.v1) && ok(r.r1); }).map(function (r) {
        return { s: r.s, x: r.v1, y: r.r1, c: r.s === 'SPY' ? '#F0B429' : r.src ? '#5cc8a8' : col[r.k] || '#b5ad99', big: !!r.src || r.key,
          t: (r.n || r.s) + ' (' + r.s + '): 1y ' + spct(r.r1) + ', volatility ' + pct(r.v1) + ', Sharpe ' + f2(r.sh1) };
      });
      $('rr-scatter').innerHTML = '<div class="ps-legend"><span><i style="background:#F0B429"></i>S&amp;P 500 (dashed: its return for the risk)</span><span><i style="background:#5cc8a8"></i>picks</span><span><i style="background:#7aa2f7"></i>funds</span><span><i style="background:#b5ad99"></i>stocks</span></div>' +
        scatter(pts, { xl: 'volatility, last year →', label: 'one-year return against volatility' });
      Array.prototype.forEach.call($('rr-scatter').querySelectorAll('circle'), function (c) { c.addEventListener('click', function () { open(c.getAttribute('data-s')); }); });
    }
    function drawPicks() {
      var syms = B.list.filter(function (r) { return r.src; });
      if (!syms.length) {
        $('rr-picks').innerHTML = '<p class="ps-note">No picks published yet by the asset picker, the opportunity finder or the portfolio builder. Each one shows here, with its own levels, as soon as it is.</p>' +
          '<p class="ps-fine">Read: ' + esc((B.picks_found || []).map(function (f) { return f.name + ' (' + f.rows + ')'; }).join(', ') || 'none found') + '</p>';
        return;
      }
      picksDoc(win).then(function (pk) { $('rr-picks').innerHTML = picksTable(pk, null, 200); })
        .catch(function () { $('rr-picks').innerHTML = '<p class="ps-note">Picks file not read.</p>'; });
    }
    // one symbol in full
    function open(sym, o, quiet) {
      sym = norm(sym);
      S.sel = sym;
      if (!quiet) try { win.history.replaceState(null, '', '#t=' + encodeURIComponent(sym) + (o && o.target ? '&tg=' + o.target + '&st=' + o.stop + (o.horizon ? '&h=' + o.horizon : '') : '')); } catch (e) {}
      $('rr-sym').value = sym;
      if (o) { $('rr-tg').value = o.target || ''; $('rr-st').value = o.stop || ''; $('rr-h').value = o.horizon || ''; }
      if (!quiet) $('s-one').scrollIntoView({ behavior: 'smooth', block: 'start' });
      $('rr-one').innerHTML = '<p class="ps-note">Reading ' + esc(sym) + '…</p>';
      return detail(win, sym).then(function (d) {
        if (!d) { $('rr-one').innerHTML = '<p class="ps-note">No daily history found for ' + esc(sym) + '.</p>'; $('rr-deep').innerHTML = ''; return; }
        if (B && B.by[d.s]) d.n = d.n || B.by[d.s].n;
        var lv = { sym: sym, target: +$('rr-tg').value || null, stop: +$('rr-st').value || null, horizon: +$('rr-h').value || null };
        $('rr-one').innerHTML = meterHtml(d, lv);
        drawDeep(d);
        if ($('rr-opt')) return attachOptions($('rr-opt'), win, d.s || sym);
      });
    }
    function drawDeep(d) {
      var el = $('rr-deep');
      if (d.outside) { el.innerHTML = fanBlock(d, true); bindFan(d); return; }
      var w = d.win || {}, prev = d.prev1y || {}, h = '';
      // windows
      h += '<div class="ps-h4">Return for the risk, by window <span class="ps-dim">(S&amp;P 500 beside it in grey)</span></div><div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Window</th><th>Yearly return</th><th>Volatility</th><th>Sharpe</th><th>Sortino</th><th>Worst fall</th><th>Calmar</th><th>Up capture</th><th>Down capture</th><th>Beta</th></tr></thead><tbody>';
      var spx = cache.spxDetail;
      [['1y', '1 year'], ['3y', '3 years'], ['5y', '5 years'], ['10y', '10 years'], ['all', 'Since 1996']].forEach(function (k) {
        var x = w[k[0]]; if (!x) return;
        var c = x.cap || {}, s = spx && spx.win && spx.win[k[0]];
        h += '<tr><td class="l">' + k[1] + ' <span class="ps-dim">' + esc(x.from) + '</span></td><td class="' + cls(x.ret) + '">' + spct(x.ret) + (s && d.s !== 'SPY' ? ' <span class="ps-dim">' + spct(s.ret) + '</span>' : '') + '</td><td>' + pct(x.vol) + '</td><td>' + f2(x.sharpe) + (s && d.s !== 'SPY' ? ' <span class="ps-dim">' + f2(s.sharpe) + '</span>' : '') + '</td><td>' + f2(x.sortino) + '</td><td>' + pct(x.dd, 0) + '</td><td>' + f2(x.calmar) + '</td><td>' + pct(c.up) + '</td><td>' + pct(c.down) + '</td><td>' + f2(c.beta) + '</td></tr>';
        if (k[0] === '1y' && prev.ret != null) h += '<tr class="ps-dim"><td class="l">the year before <span class="ps-dim">' + esc(prev.from) + '</span></td><td>' + spct(prev.ret) + '</td><td>' + pct(prev.vol) + '</td><td>' + f2(prev.sharpe) + '</td><td>' + f2(prev.sortino) + '</td><td>' + pct(prev.dd, 0) + '</td><td>' + f2(prev.calmar) + '</td><td colspan="3"></td></tr>';
      });
      h += '</tbody></table></div>';
      // plans
      h += '<div class="ps-h4" style="margin-top:16px">Stop-and-target plans tried on its own history since 1996 <span class="ps-dim">levels from the days before each entry · R = the distance to the stop</span></div><div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Plan</th><th>Tries</th><th>Won</th><th>Target first</th><th>Stop first</th><th>Ran out of time</th><th>EV a trade</th><th>EV in R</th><th>Profit factor</th><th>Dip before close (half / 1 in 10)</th><th>Winners that dipped 0.5R+</th><th>Today: stop / target</th><th>Target 1st now</th></tr></thead><tbody>';
      var mcn = d.mc && (d.mc.now || d.mc.hist) || {};
      (d.plans || []).forEach(function (p) {
        var t = p.test || {}, no = p.now || {}, po = (mcn.plans || {})[p.id] || {};
        h += '<tr><td class="l">' + esc(p.name) + ' <span class="ps-dim">' + p.m + 'm</span></td><td>' + (t.n || '—') + '</td><td>' + pct(t.win) + '</td><td>' + pct(t.hit_target) + '</td><td>' + pct(t.hit_stop) + '</td><td>' + pct(t.timed_out) + '</td><td class="' + cls(t.ev) + '">' + spct(t.ev) + '</td><td class="' + cls(t.ev_r) + '">' + sr(t.ev_r) + '</td><td>' + f2(t.profit_factor) + '</td><td>' + (t.mae_r ? f2(t.mae_r[0]) + 'R / ' + f2(t.mae_r[2]) + 'R' : '—') + '</td><td>' + pct(t.heat_wins) + '</td><td>' + price(no.stop) + ' / ' + price(no.target) + '</td><td>' + pct(po.target) + '</td></tr>';
      });
      h += '</tbody></table></div>';
      // excursion scatter of the head plan
      var hp = (d.plans || [])[0];
      if (hp && hp.test && hp.test.sample && hp.test.sample.length) h += '<div class="ps-two" style="margin-top:14px"><div class="ps-chartwrap"><div class="ps-h4">How far each try went against it, and how it ended <span class="ps-dim">' + esc(hp.name) + ' · last ' + hp.test.sample.length + ' tries</span></div>' + maeSvg(hp.test.sample) + '<p class="ps-fine">Each dot is one try. Left: the deepest dip before it closed, in R. Up: the result. Green hit the target, red the stop, grey ran out of time. Winners rarely dip far: a stop beyond the cluster of green dots cuts few winners.</p></div>' +
        '<div class="ps-chartwrap"><div class="ps-h4">The plan\'s record by year</div>' + yearsPlan(hp.test.years) + '</div></div>';
      h += fanBlock(d, false);
      // years quilt
      h += '<div class="ps-h4" style="margin-top:16px">Each year since 1996 against the S&amp;P 500 <span class="ps-dim">newest first · change on a year in the Sharpe column</span></div><div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Year</th><th>Return</th><th>S&amp;P 500</th><th>Ahead by</th><th>Volatility</th><th>Sharpe</th><th>Chg on yr</th><th>Sortino</th><th>Worst fall</th><th>Up capture</th><th>Down capture</th></tr></thead><tbody>';
      var ys = (d.years || []).slice();
      ys.forEach(function (y, i) { y._c = i > 0 && ok(y.sharpe) && ok(ys[i - 1].sharpe) ? y.sharpe - ys[i - 1].sharpe : null; });
      ys.reverse().forEach(function (y) {
        var ah = ok(y.ret) && ok(y.spx) ? y.ret - y.spx : null;
        h += '<tr><td class="l">' + y.y + (y.partial ? ' <span class="ps-dim">so far</span>' : '') + '</td><td style="' + heat(y.ret, 0.4) + ';color:#0C0B09;font-weight:600">' + spct(y.ret) + '</td><td class="ps-dim">' + spct(y.spx) + '</td><td class="' + cls(ah) + '">' + spct(ah) + '</td><td>' + pct(y.vol) + '</td><td>' + f2(y.sharpe) + '</td><td class="' + cls(y._c) + '">' + (ok(y._c) ? (y._c > 0 ? '+' : '') + y._c.toFixed(2) : '—') + '</td><td>' + f2(y.sortino) + '</td><td>' + pct(y.dd, 0) + '</td><td>' + pct(y.up) + '</td><td>' + pct(y.down) + '</td></tr>';
      });
      h += '</tbody></table></div>';
      // rolling
      if (d.roll && d.roll.length) h += '<div class="ps-chartwrap" style="margin-top:14px"><div class="ps-h4">Rolling 3-year record at each month end</div><div class="ps-row"><button type="button" class="ps-btn" data-roll="sharpe" aria-pressed="' + (S.roll === 'sharpe') + '">Sharpe</button><button type="button" class="ps-btn" data-roll="sortino" aria-pressed="' + (S.roll === 'sortino') + '">Sortino</button><button type="button" class="ps-btn" data-roll="cagr" aria-pressed="' + (S.roll === 'cagr') + '">Yearly return</button><button type="button" class="ps-btn" data-roll="yoy" aria-pressed="' + (S.roll === 'yoy') + '">Sharpe change on a year</button></div><div id="rr-roll"></div><div class="ps-tip" id="rr-roll-tip" data-hint="Point at the chart for each month."></div></div>';
      // stretches
      var str = d.str || {};
      h += '<div class="ps-h4" style="margin-top:16px">Every stretch since 1996 <span class="ps-dim">a new stretch starts every day · last 5 years beside it</span></div><div class="ps-scroll"><table class="ps-t"><thead><tr><th class="l">Held for</th><th>Ended higher</th><th>Average gain</th><th>Average loss</th><th>Expected value</th><th>Omega</th><th>Worst 5%</th><th>Middle</th><th>Best 5%</th><th>Last 5y: higher / EV</th></tr></thead><tbody>';
      ['1', '3', '6', '12'].forEach(function (m) {
        var a = (str[m] || {}).all || {}, f = (str[m] || {})['5y'] || {};
        h += '<tr><td class="l">' + m + ' month' + (m === '1' ? '' : 's') + '</td><td>' + pct(a.p_up) + '</td><td class="ps-good">' + spct(a.gain) + '</td><td class="ps-bad">' + spct(a.loss) + '</td><td class="' + cls(a.ev) + '">' + spct(a.ev) + '</td><td>' + f2(a.omega) + '</td><td>' + spct(a.p && a.p[0], 0) + '</td><td>' + spct(a.p && a.p[3], 1) + '</td><td>' + spct(a.p && a.p[6], 0) + '</td><td>' + pct(f.p_up) + ' / ' + spct(f.ev) + '</td></tr>';
      });
      h += '</tbody></table></div>';
      el.innerHTML = h;
      bindFan(d);
      drawRoll(d);
      Array.prototype.forEach.call(el.querySelectorAll('[data-roll]'), function (b) { b.onclick = function () { S.roll = b.getAttribute('data-roll'); drawDeep(d); }; });
    }
    function drawRoll(d) {
      var el = $('rr-roll'); if (!el) return;
      var xs = d.roll.map(function (r) { return r[0]; }), idx = { sharpe: 1, sortino: 2, cagr: 3 }[S.roll] || 1, v;
      if (S.roll === 'yoy') v = d.roll.map(function (r, i) { return i >= 12 && ok(r[1]) && ok(d.roll[i - 12][1]) ? r[1] - d.roll[i - 12][1] : null; });
      else v = d.roll.map(function (r) { return r[idx]; });
      var fmt = S.roll === 'cagr' ? function (x) { return pct(x); } : function (x) { return f2(x, 1); };
      el.innerHTML = lineChart([{ v: v, color: '#F0B429' }], xs, { zero: true, fmt: fmt, label: 'rolling three-year record' });
      hover(el, $('rr-roll-tip'), function (k) { return '<b>' + esc(xs[k]) + '</b> · ' + (S.roll === 'cagr' ? spct(v[k]) : f2(v[k])); });
    }
    function fanBlock(d) {
      return '<div class="ps-chartwrap" style="margin-top:14px"><div class="ps-h4">Monte Carlo: where the next 12 months could land <span class="ps-dim">thousands of paths built from whole months of its own real days since 1996</span></div>' +
        '<div class="ps-row"><button type="button" class="ps-btn" id="rr-fan-now" aria-pressed="' + S.fanNow + '">Scaled to volatility now</button><button type="button" class="ps-btn" id="rr-fan-hist" aria-pressed="' + !S.fanNow + '">History as it was</button></div><div id="rr-fan"></div><div id="rr-fan-tab"></div></div>';
    }
    function bindFan(d) {
      var el = $('rr-fan'); if (!el) return;
      $('rr-fan-now').onclick = function () { S.fanNow = true; bindFan(d); $('rr-fan-now').setAttribute('aria-pressed', 'true'); $('rr-fan-hist').setAttribute('aria-pressed', 'false'); };
      $('rr-fan-hist').onclick = function () { S.fanNow = false; bindFan(d); $('rr-fan-now').setAttribute('aria-pressed', 'false'); $('rr-fan-hist').setAttribute('aria-pressed', 'true'); };
      var m = d.mc && (S.fanNow && d.mc.now || d.mc.hist);
      if (!m && d.lr) {   // a ticker worked out here
        var lr = d.lr.v.map(function (x) { return x / d.lr.scale; });
        m = mc(lr, d.block, [1, 3, 6, 12], 2000, fnv1a(d.s + '|' + d.as_of), S.fanNow ? Math.max(0.4, Math.min(2.5, d.sigma.scale)) : 1, []);
      }
      if (!m) { el.innerHTML = '<p class="ps-note">Not enough history.</p>'; return; }
      var xs = m.fan.map(function (f) { return f[0]; });
      var g = function (i) { return m.fan.map(function (f) { return f[1][i]; }); };
      el.innerHTML = lineChart([{ v: g(2), color: '#F0B429', width: 2 }, { v: g(0), color: '#e07a6a', dash: true, width: 1 }, { v: g(4), color: '#5cc8a8', dash: true, width: 1 }], xs,
        { zero: true, fmt: function (v) { return pct(v); }, xfmt: function (x) { return x + 'm'; }, areas: [{ hi: g(4), lo: g(0), fill: 'rgba(240,180,41,.07)' }, { hi: g(3), lo: g(1), fill: 'rgba(240,180,41,.14)' }], h: 230, label: 'Monte Carlo fan' });
      var h = '<table class="ps-t" style="margin-top:8px"><thead><tr><th class="l">Months</th><th>Worst 5%</th><th>25%</th><th>Middle</th><th>75%</th><th>Best 5%</th><th>Odds of a loss</th><th>Of losing 10%+</th><th>Of losing 20%+</th><th>Of gaining 10%+</th><th>Worst fall along the way (half / 1 in 20)</th></tr></thead><tbody>';
      ['1', '3', '6', '12'].forEach(function (k) {
        var x = m.h[k]; if (!x) return;
        h += '<tr><td class="l">' + k + '</td><td class="ps-bad">' + spct(x.p[0]) + '</td><td>' + spct(x.p[2]) + '</td><td>' + spct(x.p[3]) + '</td><td>' + spct(x.p[4]) + '</td><td class="ps-good">' + spct(x.p[6]) + '</td><td>' + pct(x.p_loss) + '</td><td>' + pct(x.p_loss10) + '</td><td>' + pct(x.p_loss20) + '</td><td>' + pct(x.p_gain10) + '</td><td>' + pct(x.dd[0]) + ' / ' + pct(x.dd[1]) + '</td></tr>';
      });
      $('rr-fan-tab').innerHTML = '<div class="ps-scroll">' + h + '</tbody></table></div>' + (m.scale && m.scale !== 1 ? '<p class="ps-fine">Days scaled by ' + f2(m.scale) + ': its volatility over the last 63 days against its average since 1996.</p>' : '');
    }
    function maeSvg(sample) {
      var W = 540, H = 260, L = 44, R = 10, T = 10, Bm = 26, xs = sample.map(function (s) { return s[1]; }), ys = sample.map(function (s) { return s[2]; });
      var x0 = Math.min(-1.2, Math.min.apply(null, xs)), y0 = Math.min(-1.2, Math.min.apply(null, ys)), y1 = Math.max(2.2, Math.max.apply(null, ys));
      var X = function (v) { return L + (v - x0) / (0 - x0) * (W - L - R); }, Y = function (v) { return T + (y1 - v) / (y1 - y0) * (H - T - Bm); };
      var g = '';
      [y0, -1, 0, 1, 2, y1].forEach(function (v) { g += '<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" stroke="#2B2820"/><text class="ps-ax" x="' + (L - 5) + '" y="' + (Y(v) + 4).toFixed(1) + '" text-anchor="end">' + v.toFixed(1) + 'R</text>'; });
      [x0, -1, -0.5, 0].forEach(function (v) { g += '<text class="ps-ax" x="' + X(v).toFixed(1) + '" y="' + (H - 8) + '" text-anchor="middle">' + v.toFixed(1) + 'R</text>'; });
      sample.forEach(function (s) { g += '<circle cx="' + X(s[1]).toFixed(1) + '" cy="' + Y(s[2]).toFixed(1) + '" r="2.4" fill="' + (s[3] === 1 ? '#5cc8a8' : s[3] === -1 ? '#e07a6a' : '#8a836f') + '" fill-opacity=".75"><title>' + esc(s[0]) + ': dipped ' + s[1] + 'R, ended ' + s[2] + 'R</title></circle>'; });
      return '<svg class="ps-chart" viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="excursion of each try">' + g + '</svg>';
    }
    function yearsPlan(years) {
      if (!years || !years.length) return '<p class="ps-note">No years.</p>';
      var h = '<div class="ps-scroll" style="max-height:260px"><table class="ps-t"><thead><tr><th class="l">Year</th><th>Tries</th><th>Won</th><th>Target first</th><th>Average</th></tr></thead><tbody>';
      years.slice().reverse().forEach(function (y) { h += '<tr><td class="l">' + y[0] + '</td><td>' + y[1] + '</td><td>' + pct(y[2]) + '</td><td>' + pct(y[4]) + '</td><td style="' + heat(y[3], 0.06) + ';color:#0C0B09;font-weight:600">' + spct(y[3]) + '</td></tr>'; });
      return h + '</tbody></table></div>';
    }
    function drawCal() {
      var c = B.calibration || [];
      if (!c.length) { $('rr-cal').innerHTML = '<p class="ps-note">The weekly check has not run yet.</p>'; return; }
      var h = '<table class="ps-t"><thead><tr><th class="l">Market</th><th>Quarters checked</th><th>Landed inside the 5-95% band</th><th>Below it</th><th>Above it</th></tr></thead><tbody>';
      c.forEach(function (x) { var n = (B.by[x.s] || {}).n || x.s; h += '<tr><td class="l">' + esc(n) + ' <span class="ps-sym">' + esc(x.s) + '</span></td><td>' + x.n + '</td><td>' + pct(x.inside) + '</td><td>' + pct(x.below) + '</td><td>' + pct(x.above) + '</td></tr>'; });
      $('rr-cal').innerHTML = '<div class="ps-scroll">' + h + '</tbody></table></div><p class="ps-fine">At every quarter end since 2001 the Monte Carlo is run again with only the days before that date, and the real next three months are checked against its 5-95% band. A fair band holds about 90% of them; more landing below than above means the range understated falls.</p>';
    }
    function drawSources() {
      $('rr-sources').innerHTML = '<ul class="ps-note">' + (B.method || []).map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul>' +
        '<p class="ps-credit">Prices: <a href="' + esc(B.source.url) + '" target="_blank" rel="noopener">Financial Modeling Prep</a> (dividend-adjusted daily closes). Cash return: <a href="' + esc(B.source.fred) + '" target="_blank" rel="noopener">FRED, 3-month Treasury bill</a>. Engine ' + esc(B.engine) + ' ' + esc(B.version) + ', as of ' + esc(B.as_of) + '.</p>';
    }

    function bind() {
      $('rr-board').addEventListener('click', function (ev) {
        var th = ev.target.closest('th[data-k]'), b = ev.target.closest('[data-open]');
        if (th) { var k = th.getAttribute('data-k'); if (S.sort === k) S.dir = -S.dir; else { S.sort = k; S.dir = k === 'n' || k === 'dn5' ? 1 : -1; } drawBoard(); }
        else if (b) open(b.getAttribute('data-open'));
      });
      $('rr-picks').addEventListener('click', function (ev) { var b = ev.target.closest('[data-open]'); if (b) open(b.getAttribute('data-open')); });
      if ($('rr-opt')) $('rr-opt').addEventListener('click', function (ev) { var b = ev.target.closest('[data-optsym]'); if (b) open(b.getAttribute('data-optsym')); });
      Array.prototype.forEach.call(doc.querySelectorAll('#rr-kinds [data-kind]'), function (b) {
        b.onclick = function () { S.kind = b.getAttribute('data-kind'); Array.prototype.forEach.call(doc.querySelectorAll('#rr-kinds [data-kind]'), function (x) { x.setAttribute('aria-pressed', String(x === b)); }); drawBoard(); };
      });
      $('rr-sort-score').onclick = function () { S.sort = 'score'; S.dir = -1; drawBoard(); };
      $('rr-find').oninput = function () { S.q = this.value.trim(); drawBoard(); };
      $('rr-more').onclick = function () { S.limit = 100000; drawBoard(); };
      $('rr-go').onclick = function () { var s = $('rr-sym').value.trim(); if (s) open(s, { target: +$('rr-tg').value || null, stop: +$('rr-st').value || null, horizon: +$('rr-h').value || null }); };
      ['rr-sym', 'rr-tg', 'rr-st', 'rr-h'].forEach(function (id) { $(id).addEventListener('keydown', function (ev) { if (ev.key === 'Enter') $('rr-go').click(); }); });
    }
    function fromHash() {
      var h = String(win.location.hash || '').replace(/^#/, ''), o = {};
      h.split('&').forEach(function (kv) { var p = kv.split('='); if (p[0]) o[p[0]] = decodeURIComponent(p[1] || ''); });
      return o;
    }

    function toSec(sec, pr) {
      /* GO opens a symbol on a section (#t=NVDA&sec=s-opt): scroll there once the symbol has drawn */
      if (!sec || !/^s-[a-z0-9-]+$/.test(sec)) return;
      Promise.resolve(pr).then(function () { var el = doc.getElementById(sec); if (el && el.scrollIntoView) el.scrollIntoView({ block: 'start' }); }, function () {});
    }

    bind();
    win.addEventListener('hashchange', function () {
      var hs = fromHash();
      if (hs.t && norm(hs.t) !== S.sel) toSec(hs.sec, open(hs.t, { target: +hs.tg || null, stop: +hs.st || null, horizon: +hs.h || null }));
      else if (hs.t && hs.tg) open(hs.t, { target: +hs.tg || null, stop: +hs.st || null, horizon: +hs.h || null });
    });
    board(win).then(function (b) {
      B = b;
      var c = b.coverage || {};
      status('<b>' + b.list.length + '</b> markets, funds, stocks and coins, as of <b>' + esc(b.as_of) + '</b> · S&amp;P 500 fund first · ' + (b.picks_found || []).reduce(function (t, f) { return t + f.rows; }, 0) + ' picks read' + (c.behind && c.behind.length ? ' · ' + c.behind.length + ' to catch up next run' : ''));
      var dl = $('rr-symlist');
      if (dl) dl.innerHTML = b.list.map(function (r) { return '<option value="' + esc(r.s) + '">' + esc(r.n || '') + '</option>'; }).join('');
      drawTiles(); drawBoard(); drawScatter(); drawPicks(); drawCal(); drawSources();
      detail(win, 'SPY').then(function (d) { cache.spxDetail = d; var hs = fromHash(); if (hs.t) { var pr = open(hs.t, { target: +hs.tg || null, stop: +hs.st || null, horizon: +hs.h || null }); toSec(hs.sec, pr); } else open('SPY', null, true); });
    }).catch(function (e) { status('<span class="ps-warn">The risk versus reward file is not ready yet (' + esc(e && e.message) + '). It is written each evening after the US close.</span>'); });
  }

  var api = { VERSION: VERSION, mulberry32: mulberry32, fnv1a: fnv1a, pctl: pctl, blocks: blocks, mc: mc, planTest: planTest,
    levelPlan: levelPlan, custom: custom, read: read, meter: meter, attach: attach, attachLists: attachLists, picksTable: picksTable, holdingsTable: holdingsTable, holdingSyms: holdingSyms, attachHoldings: attachHoldings, optHtml: optHtml, attachOptions: attachOptions, mount: mount, meterHtml: meterHtml, compactHtml: compactHtml };
  root.JHRiskReward = api;
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  if (root.document && root.document.addEventListener) {
    var go = function () { if (root.document.querySelector('[data-jh-rr]')) attach(root.document); if (root.document.querySelector('[data-jh-rr-list]')) attachLists(root.document); if (root.document.querySelector('[data-jh-rr-holdings]')) attachHoldings(root.document); };
    if (root.document.readyState === 'loading') root.document.addEventListener('DOMContentLoaded', go); else go();
  }
})(typeof window !== 'undefined' ? window : this);
