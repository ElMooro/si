/* jh-strategy-backtest.js 1.0.0 (2026-12-17) — GO BTST: test a trading rule on any symbol since 1996,
   against buy and hold and the S&P 500. Close-based rules only: a signal read at one day's close is held
   from that close to the next, so no rule sees a price before it could have traded on it.
   Pure core (window.JHBacktest.run / compare / series) + page renderer when #bt exists. */
(function () {
  'use strict';
  var root = typeof window !== 'undefined' ? window : globalThis;
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';

  var RULES = {
    hold:  { n: 'Buy and hold', p: [], d: 'Always in the market.' },
    ma:    { n: 'Above its moving average', p: [['Days', 200]], d: 'In when the close is above its {0}-day average, in cash when below.' },
    cross: { n: 'Moving-average cross', p: [['Fast', 50], ['Slow', 200]], d: 'In while the {0}-day average is above the {1}-day average (golden cross), out after the death cross.' },
    mom:   { n: '12-month momentum', p: [['Months', 12]], d: 'Checked at each month end: in for the next month when the price is above where it was {0} months before, in cash when not.' },
    rsi:   { n: 'RSI dip buy', p: [['RSI days', 14], ['Buy below', 30], ['Sell above', 70]], d: 'Buy when the {0}-day RSI closes below {1}, sell when it closes above {2}.' },
    boll:  { n: 'Bollinger reversion', p: [['Days', 20], ['Bands σ', 2]], d: 'Buy on a close below the lower {0}-day band ({1}σ), sell on a close back above the middle line.' },
    dip:   { n: 'Buy the drawdown', p: [['Fall %', 20], ['Days high', 252]], d: 'Buy when the price is {0}% or more below its {1}-day high, sell when it gets back to that high.' }
  };
  var ORDER = ['hold', 'ma', 'cross', 'mom', 'rsi', 'boll', 'dip'];

  function sma(c, n) {
    var out = new Array(c.length), s = 0;
    for (var i = 0; i < c.length; i++) { s += c[i]; if (i >= n) s -= c[i - n]; out[i] = i >= n - 1 ? s / n : null; }
    return out;
  }
  function stdev(c, n, m) {
    var out = new Array(c.length);
    for (var i = 0; i < c.length; i++) {
      if (m[i] == null) { out[i] = null; continue; }
      var v = 0; for (var k = i - n + 1; k <= i; k++) v += (c[k] - m[i]) * (c[k] - m[i]);
      out[i] = Math.sqrt(v / n);
    }
    return out;
  }
  function rsi(c, n) {
    var out = new Array(c.length), g = 0, l = 0;
    out[0] = null;
    for (var i = 1; i < c.length; i++) {
      var ch = c[i] - c[i - 1], up = ch > 0 ? ch : 0, dn = ch < 0 ? -ch : 0;
      if (i <= n) { g += up; l += dn; if (i === n) { g /= n; l /= n; out[i] = l === 0 ? 100 : 100 - 100 / (1 + g / l); } else out[i] = null; continue; }
      g = (g * (n - 1) + up) / n; l = (l * (n - 1) + dn) / n;
      out[i] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
    }
    return out;
  }
  function num(v, d) { v = Number(v); return isFinite(v) && v > 0 ? v : d; }

  /* positions: pos[i] = 1 if the rule is in the market at the close of day i (held through day i+1) */
  function positions(d, c, rule, p) {
    var n = c.length, pos = new Array(n), i;
    p = p || [];
    if (rule === 'hold') { for (i = 0; i < n; i++) pos[i] = 1; return pos; }
    if (rule === 'ma') {
      var m = sma(c, Math.round(num(p[0], 200)));
      for (i = 0; i < n; i++) pos[i] = m[i] != null && c[i] > m[i] ? 1 : 0; return pos;
    }
    if (rule === 'cross') {
      var f = sma(c, Math.round(num(p[0], 50))), s = sma(c, Math.round(num(p[1], 200)));
      for (i = 0; i < n; i++) pos[i] = f[i] != null && s[i] != null && f[i] > s[i] ? 1 : 0; return pos;
    }
    if (rule === 'mom') {
      var months = Math.round(num(p[0], 12)), cur = 0;
      for (i = 0; i < n; i++) {
        var monthEnd = i === n - 1 || d[i + 1].slice(0, 7) !== d[i].slice(0, 7);
        if (monthEnd) {
          var target = shiftMonth(d[i], -months), j = lastOnOrBefore(d, target, i);
          cur = j >= 0 && d[0] <= target ? (c[i] > c[j] ? 1 : 0) : 0;
        }
        pos[i] = cur;
      }
      return pos;
    }
    if (rule === 'rsi') {
      var r = rsi(c, Math.round(num(p[0], 14))), lo = num(p[1], 30), hi = num(p[2], 70), on = 0;
      for (i = 0; i < n; i++) { if (r[i] != null) { if (!on && r[i] < lo) on = 1; else if (on && r[i] > hi) on = 0; } pos[i] = on; }
      return pos;
    }
    if (rule === 'boll') {
      var bn = Math.round(num(p[0], 20)), k = num(p[1], 2), mid = sma(c, bn), sd = stdev(c, bn, mid), in2 = 0;
      for (i = 0; i < n; i++) { if (mid[i] != null) { if (!in2 && c[i] < mid[i] - k * sd[i]) in2 = 1; else if (in2 && c[i] > mid[i]) in2 = 0; } pos[i] = in2; }
      return pos;
    }
    if (rule === 'dip') {
      var fall = num(p[0], 20) / 100, look = Math.round(num(p[1], 252)), in3 = 0, hiAt = null;
      for (i = 0; i < n; i++) {
        var hh = -Infinity; for (var q = Math.max(0, i - look + 1); q <= i; q++) if (c[q] > hh) hh = c[q];
        if (!in3 && i >= look - 1 && c[i] <= hh * (1 - fall)) { in3 = 1; hiAt = hh; }
        else if (in3 && c[i] >= hiAt) { in3 = 0; hiAt = null; }
        pos[i] = in3;
      }
      return pos;
    }
    throw new Error('Unknown rule ' + rule);
  }
  function shiftMonth(day, k) {
    var y = +day.slice(0, 4), m = +day.slice(5, 7) - 1 + k, dd = day.slice(8, 10);
    y += Math.floor(m / 12); m = ((m % 12) + 12) % 12;
    return y + '-' + String(m + 1).padStart(2, '0') + '-' + dd;
  }
  function lastOnOrBefore(d, day, hi) {
    var lo = 0, ans = -1; hi = hi == null ? d.length - 1 : hi;
    while (lo <= hi) { var mid = (lo + hi) >> 1; if (d[mid] <= day) { ans = mid; lo = mid + 1; } else hi = mid - 1; }
    return ans;
  }

  /* bars: [{d:'YYYY-MM-DD', c:number}] ascending. opts: {rule, params, start, end, cost_bps} */
  function run(bars, opts) {
    opts = opts || {};
    var rule = opts.rule || 'hold', cost = Math.max(0, Number(opts.cost_bps) || 0) / 1e4;
    var all = clean(bars);
    if (all.length < 30) return { ok: false, err: 'Not enough price history' };
    var d = all.map(function (b) { return b.d; }), c = all.map(function (b) { return b.c; });
    var pos = positions(d, c, rule, opts.params);   /* rule warms up on all history before the start */
    var s = opts.start ? Math.max(1, lastOnOrBefore(d, opts.start) + 1) : 1;
    if (opts.start && d[0] > opts.start) s = 1;
    var e = opts.end ? lastOnOrBefore(d, opts.end) : d.length - 1;
    if (e - s < 20) return { ok: false, err: 'The range is too short' };
    var eq = [1], dates = [d[s - 1]], rets = [], held = 0, trades = [], open = null, prevPos = 0, switches = 0;
    for (var i = s; i <= e; i++) {
      var inPos = pos[i - 1] ? 1 : 0, r = inPos ? c[i] / c[i - 1] - 1 : 0;
      var cst = 0;
      if (inPos !== prevPos) { cst = cost; switches++; }
      if (inPos && !prevPos) open = { in: d[i - 1], px: c[i - 1] };
      if (!inPos && prevPos && open) { trades.push(closeTrade(open, d[i - 1], c[i - 1])); open = null; }
      prevPos = inPos;
      var net = (1 + r) * (1 - cst) - 1;
      rets.push(net); held += inPos;
      eq.push(eq[eq.length - 1] * (1 + net)); dates.push(d[i]);
    }
    if (open) { var t = closeTrade(open, d[e], c[e]); t.open = true; trades.push(t); }
    var st = stats(dates, eq, rets);
    st.in_market_pct = rets.length ? 100 * held / rets.length : 0;
    st.trades = trades.length; st.switches = switches;
    var done = trades.filter(function (x) { return !x.open; });
    var wins = done.filter(function (x) { return x.ret > 0; });
    st.win_rate = done.length ? 100 * wins.length / done.length : null;
    st.avg_win = wins.length ? 100 * avg(wins.map(function (x) { return x.ret; })) : null;
    var losses = done.filter(function (x) { return x.ret <= 0; });
    st.avg_loss = losses.length ? 100 * avg(losses.map(function (x) { return x.ret; })) : null;
    st.avg_days = done.length ? avg(done.map(function (x) { return x.days; })) : null;
    return { ok: true, rule: rule, params: opts.params || [], dates: dates, equity: eq, returns: rets, trades: trades, stats: st,
      position_now: pos[e] ? 1 : 0, first: dates[0], last: dates[dates.length - 1] };
  }
  function closeTrade(open, day, px) {
    return { in: open.in, out: day, ret: px / open.px - 1, days: Math.round((Date.parse(day) - Date.parse(open.in)) / 864e5) };
  }
  function clean(bars) {
    var seen = {}, out = [];
    (bars || []).forEach(function (b) {
      var d = String(b.d || '').slice(0, 10), c = Number(b.c);
      if (d.length === 10 && isFinite(c) && c > 0 && !seen[d]) { seen[d] = 1; out.push({ d: d, c: c }); }
    });
    return out.sort(function (a, b) { return a.d < b.d ? -1 : a.d > b.d ? 1 : 0; });
  }
  function avg(a) { var s = 0; a.forEach(function (v) { s += v; }); return a.length ? s / a.length : null; }
  function stats(dates, eq, rets) {
    var years = (Date.parse(dates[dates.length - 1]) - Date.parse(dates[0])) / (365.25 * 864e5);
    var total = eq[eq.length - 1] - 1, cagr = years > 0 ? Math.pow(eq[eq.length - 1], 1 / years) - 1 : null;
    var m = avg(rets), v = 0, dn = 0, nd = 0;
    rets.forEach(function (r) { v += (r - m) * (r - m); if (r < 0) { dn += r * r; nd++; } });
    var vol = rets.length > 1 ? Math.sqrt(v / (rets.length - 1)) * Math.sqrt(252) : null;
    var dvol = rets.length ? Math.sqrt(dn / rets.length) * Math.sqrt(252) : null;
    var peak = eq[0], pk = 0, mdd = 0, mddPeak = 0, mddLow = 0, dd = new Array(eq.length);
    for (var i = 0; i < eq.length; i++) {
      if (eq[i] > peak) { peak = eq[i]; pk = i; }
      dd[i] = eq[i] / peak - 1;
      if (dd[i] < mdd) { mdd = dd[i]; mddPeak = pk; mddLow = i; }
    }
    var rec = null; for (var k = mddLow; k < eq.length; k++) if (eq[k] >= eq[mddPeak]) { rec = k; break; }
    var yr = {}, mo = {};
    for (var j = 1; j < eq.length; j++) {
      var y = dates[j].slice(0, 4), ym = dates[j].slice(0, 7);
      if (!(y in yr)) yr[y] = { a: eq[j - 1] }; yr[y].b = eq[j];
      if (!(ym in mo)) mo[ym] = { a: eq[j - 1] }; mo[ym].b = eq[j];
    }
    var years_ret = {}, months_ret = {};
    Object.keys(yr).forEach(function (y) { years_ret[y] = 100 * (yr[y].b / yr[y].a - 1); });
    Object.keys(mo).forEach(function (x) { months_ret[x] = 100 * (mo[x].b / mo[x].a - 1); });
    var yv = Object.keys(years_ret).map(function (y) { return [y, years_ret[y]]; });
    yv.sort(function (a, b) { return b[1] - a[1]; });
    return {
      total_pct: 100 * total, cagr_pct: cagr == null ? null : 100 * cagr, vol_pct: vol == null ? null : 100 * vol,
      sharpe: vol ? (m * 252) / (vol) : null, sortino: dvol ? (m * 252) / dvol : null,
      max_dd_pct: 100 * mdd, max_dd_peak: dates[mddPeak], max_dd_low: dates[mddLow], max_dd_recovered: rec == null ? null : dates[rec],
      calmar: mdd < 0 && cagr != null ? cagr / -mdd : null, years: years,
      best_year: yv[0] || null, worst_year: yv[yv.length - 1] || null,
      by_year: years_ret, by_month: months_ret, drawdown: dd
    };
  }

  function compare(bars, base) {
    base = base || {};
    return ORDER.map(function (k) {
      var r = run(bars, { rule: k, params: (base.params && base.params[k]) || RULES[k].p.map(function (x) { return x[1]; }), start: base.start, end: base.end, cost_bps: base.cost_bps });
      return r.ok ? { rule: k, name: RULES[k].n, stats: r.stats, position_now: r.position_now } : { rule: k, name: RULES[k].n, err: r.err };
    });
  }

  function describe(rule, params) {
    var R = RULES[rule]; if (!R) return '';
    var p = params && params.length ? params : R.p.map(function (x) { return x[1]; });
    return R.d.replace(/\{(\d)\}/g, function (_, i) { return p[+i]; });
  }

  /* any of the site's bar formats into [{d, c}] */
  function toBars(j) {
    if (!j) return [];
    var rows = j.bars || j.ohlc || j.results || j.obs || j.points || j.data || (Array.isArray(j) ? j : []), out = [];
    rows.forEach(function (b) {
      var t, c;
      if (Array.isArray(b)) { t = b[0]; c = b.length >= 5 && b[4] != null ? b[4] : b[1]; }
      else { t = b.time != null ? b.time : (b.t != null ? b.t : b.date); c = b.close != null ? b.close : (b.c != null ? b.c : b.value); }
      var d = dayOf(t); c = Number(c);
      if (d && isFinite(c) && c > 0) out.push({ d: d, c: c });
    });
    if (!out.length && j.chart && j.chart.result && j.chart.result[0]) {
      var res = j.chart.result[0], q = ((res.indicators || {}).quote || [])[0] || {}, ts = res.timestamp || [];
      ts.forEach(function (tt, i) { var cc = Number(q.close && q.close[i]); if (isFinite(cc) && cc > 0) out.push({ d: dayOf(tt), c: cc }); });
    }
    return clean(out);
  }
  function dayOf(t) {
    if (t == null) return null;
    if (typeof t === 'string') { if (/^\d{4}-\d{2}-\d{2}/.test(t)) return t.slice(0, 10); t = Date.parse(t); if (!isFinite(t)) return null; return new Date(t).toISOString().slice(0, 10); }
    t = Number(t); if (!isFinite(t) || t <= 0) return null;
    if (t < 1e12) t *= 1000;
    /* day bars come stamped early on the session date in UTC (Massive 02:00, New York midnight, Yahoo's open) */
    return new Date(t).toISOString().slice(0, 10);
  }

  var API = { version: '1.0.0', RULES: RULES, ORDER: ORDER, run: run, compare: compare, describe: describe, toBars: toBars, dayOf: dayOf, sma: sma, rsi: rsi, positions: positions };
  root.JHBacktest = API;
  if (typeof module !== 'undefined' && module.exports) module.exports = API;
  if (typeof document === 'undefined') return;

  /* ---------------- page ---------------- */
  var S = { sym: 'SPY', rule: 'ma', params: {}, start: '1996-01-01', cost: 5, bars: null, spx: null, res: null, view: 'log' };
  var $ = function (id) { return document.getElementById(id); };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (ch) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]; }); }
  function pct(v, dp) { if (v == null || !isFinite(v)) return '—'; dp = dp == null ? 1 : dp; return (v > 0 ? '+' : '') + v.toFixed(dp) + '%'; }
  function fx(v, dp) { return v == null || !isFinite(v) ? '—' : v.toFixed(dp == null ? 2 : dp); }
  function cls(v) { return v == null ? '' : v > 0 ? 'up' : v < 0 ? 'dn' : ''; }
  function heat(v, span) {
    if (v == null || !isFinite(v)) return 'background:transparent;color:var(--tx3)';
    var a = Math.min(1, Math.abs(v) / (span || 10)), g = v >= 0;
    return 'background:rgba(' + (g ? '57,255,20,' : '255,23,68,') + (0.12 + 0.55 * a).toFixed(2) + ');color:' + (a > 0.55 ? '#000' : '#e8ebf1');
  }
  function symFromPage() {
    var q = new URLSearchParams(location.search), h = new URLSearchParams(location.hash.replace(/^#/, ''));
    var s = q.get('s') || q.get('t') || h.get('t') || h.get('s');
    if (!s) { try { var p = window.parent; if (p && p !== window && (p.jhActive || p.active)) s = String(p.jhActive || p.active).split(':').pop(); } catch (e) { } }
    return String(s || 'SPY').toUpperCase().replace(/[^A-Z0-9.^=\-]/g, '').slice(0, 15) || 'SPY';
  }
  var cache = {};
  function load(sym) {
    if (cache[sym]) return cache[sym];
    var ys = sym === 'BTCUSD' ? 'BTC-USD' : sym === 'ETHUSD' ? 'ETH-USD' : sym;
    var urls = [PROXY + '/ohlc?ticker=' + encodeURIComponent(sym) + '&span=day&mult=1&days=12000',
      PROXY + '/yf-ohlc?symbol=' + encodeURIComponent(ys) + '&range=max&interval=1d'];
    var best = [];
    cache[sym] = urls.reduce(function (p, u) {
      return p.then(function (got) {
        if (got && got.length && got[0].d <= '1996-02-01') return got;
        return fetch(u).then(function (r) { return r.ok ? r.json() : null; }).then(function (j) {
          var b = toBars(j); if (b.length > best.length || (b.length && best.length && b[0].d < best[0].d && b.length > 200)) best = b; return best;
        }).catch(function () { return best; });
      });
    }, Promise.resolve(null)).then(function () { return best; });
    return cache[sym];
  }

  function paramsFor(rule) { return S.params[rule] || RULES[rule].p.map(function (x) { return x[1]; }); }

  function renderControls() {
    $('bt-rules').innerHTML = ORDER.filter(function (k) { return k !== 'hold'; }).map(function (k) {
      return '<button class="bt-chip' + (S.rule === k ? ' on' : '') + '" data-rule="' + k + '">' + esc(RULES[k].n) + '</button>';
    }).join('');
    var R = RULES[S.rule], p = paramsFor(S.rule);
    $('bt-params').innerHTML = R.p.map(function (x, i) {
      return '<label>' + esc(x[0]) + '<input type="number" step="any" min="0" data-pi="' + i + '" value="' + esc(p[i]) + '"></label>';
    }).join('') + '<label>Start<input type="date" id="bt-start" value="' + esc(S.start) + '" min="1990-01-01"></label>' +
      '<label>Cost per trade (bps)<input type="number" step="any" min="0" id="bt-cost" value="' + esc(S.cost) + '"></label>';
    $('bt-rule-d').textContent = describe(S.rule, p);
  }

  function go() {
    var sym = S.sym;
    $('bt-status').textContent = 'Reading ' + sym + ' price history…';
    Promise.all([load(sym), sym === 'SPY' ? null : load('SPY')]).then(function (x) {
      if (sym !== S.sym) return;
      S.bars = x[0]; S.spx = x[1];
      if (!S.bars || S.bars.length < 60) { $('bt-status').textContent = 'No daily price history found for ' + sym + '. Try another symbol, such as SPY, QQQ, AAPL or BTCUSD.'; clearOut(); return; }
      compute();
    });
  }
  function clearOut() { ['bt-tiles', 'bt-read', 'bt-eq', 'bt-dd', 'bt-years', 'bt-months', 'bt-cmp', 'bt-trades'].forEach(function (id) { if ($(id)) $(id).innerHTML = ''; }); }

  function compute() {
    var opts = { rule: S.rule, params: paramsFor(S.rule), start: S.start, cost_bps: S.cost };
    var res = run(S.bars, opts), bh = run(S.bars, { rule: 'hold', start: S.start, cost_bps: 0 });
    var spx = S.spx ? run(S.spx, { rule: 'hold', start: res.ok ? res.first : S.start, end: res.ok ? res.last : null }) : null;
    if (!res.ok) { $('bt-status').textContent = res.err; clearOut(); return; }
    S.res = res;
    var firstBar = S.bars[0].d;
    $('bt-status').textContent = S.sym + ' · daily closes ' + res.first + ' to ' + res.last + (firstBar > S.start ? ' (history starts ' + firstBar + ')' : '') +
      ' · price return, dividends not included · cash earns nothing · cost ' + S.cost + ' bps each time the rule switches';
    renderRead(res, bh, spx);
    renderTiles(res, bh);
    renderEquity(res, bh, spx);
    renderYears(res, bh, spx);
    renderMonths(res);
    renderCompare();
    renderTrades(res);
    try { history.replaceState(null, '', '#t=' + encodeURIComponent(S.sym) + '&r=' + S.rule); } catch (e) { }
  }

  function renderRead(res, bh, spx) {
    var a = res.stats, b = bh.stats, s = spx && spx.ok ? spx.stats : null;
    var beat = a.cagr_pct - b.cagr_pct, ddBetter = a.max_dd_pct - b.max_dd_pct;
    var txt = '<b>' + esc(RULES[S.rule].n) + '</b> on ' + esc(S.sym) + ' made ' + pct(a.cagr_pct) + ' a year against ' + pct(b.cagr_pct) + ' for buy and hold' +
      (s && S.sym !== 'SPY' ? ' and ' + pct(s.cagr_pct) + ' for the S&amp;P 500' : '') + ', ' + (beat >= 0 ? '<span class="up">' + beat.toFixed(1) + ' points a year better</span>' : '<span class="dn">' + (-beat).toFixed(1) + ' points a year worse</span>') +
      '. Its worst fall was ' + pct(a.max_dd_pct) + ' against ' + pct(b.max_dd_pct) + (ddBetter > 0 ? ' (shallower)' : ddBetter < 0 ? ' (deeper)' : '') +
      ', and it was in the market ' + a.in_market_pct.toFixed(0) + '% of days. Today the rule is <b class="' + (res.position_now ? 'up' : 'dn') + '">' + (res.position_now ? 'IN' : 'OUT (cash)') + '</b>.';
    $('bt-read').innerHTML = txt;
  }

  function tile(h, v, sub, c) { return '<div class="bt-tile"><h3>' + h + '</h3><b class="' + (c || '') + '">' + v + '</b><div>' + sub + '</div></div>'; }
  function renderTiles(res, bh) {
    var a = res.stats, b = bh.stats;
    $('bt-tiles').innerHTML = [
      tile('Return a year', pct(a.cagr_pct), 'buy and hold ' + pct(b.cagr_pct), cls(a.cagr_pct - b.cagr_pct)),
      tile('Total return', pct(a.total_pct, 0), 'buy and hold ' + pct(b.total_pct, 0), cls(a.total_pct - b.total_pct)),
      tile('Worst fall', pct(a.max_dd_pct), a.max_dd_peak + ' to ' + a.max_dd_low + (a.max_dd_recovered ? ', back ' + a.max_dd_recovered : ', not yet back'), 'dn'),
      tile('Sharpe', fx(a.sharpe), 'buy and hold ' + fx(b.sharpe) + ' · Sortino ' + fx(a.sortino), cls(a.sharpe - b.sharpe)),
      tile('Volatility', fx(a.vol_pct, 1) + '%', 'buy and hold ' + fx(b.vol_pct, 1) + '%', ''),
      tile('In the market', a.in_market_pct.toFixed(0) + '%', a.trades + ' trades · ' + (a.avg_days != null ? Math.round(a.avg_days) + ' days on average' : '—'), ''),
      tile('Winning trades', a.win_rate == null ? '—' : a.win_rate.toFixed(0) + '%', 'wins ' + pct(a.avg_win) + ' · losses ' + pct(a.avg_loss), ''),
      tile('Best and worst year', a.best_year ? a.best_year[0] + ' ' + pct(a.best_year[1], 0) : '—', a.worst_year ? a.worst_year[0] + ' ' + pct(a.worst_year[1], 0) : '—', '')
    ].join('');
  }

  function align(target, other) {
    /* other run's equity on target's dates, rebased to 1 at target's first date */
    if (!other || !other.ok) return null;
    var map = {}; other.dates.forEach(function (d, i) { map[d] = other.equity[i]; });
    var out = [], last = null, base = null;
    target.dates.forEach(function (d) { if (map[d] != null) last = map[d]; if (base == null && last != null) base = last; out.push(last == null ? null : last / base); });
    return out;
  }

  function renderEquity(res, bh, spx) {
    var svg = $('bt-eq'), W = 1000, H = 320, L = 8, R = 62, T = 10, B = 22;
    var lines = [{ y: res.equity, c: '#f7931a', n: RULES[S.rule].n, w: 2.2 }, { y: align(res, bh), c: '#9aa3b2', n: 'Buy and hold ' + S.sym, w: 1.4 }];
    if (spx && spx.ok && S.sym !== 'SPY') lines.push({ y: align(res, spx), c: '#5fd0f2', n: 'S&P 500 (SPY)', w: 1.2, dash: '5 4' });
    var log = S.view === 'log', vals = [];
    lines.forEach(function (l) { l.y.forEach(function (v) { if (v != null && v > 0) vals.push(log ? Math.log(v) : v); }); });
    var mn = Math.min.apply(null, vals), mx = Math.max.apply(null, vals); if (mx === mn) mx = mn + 1;
    var n = res.dates.length, X = function (i) { return L + (W - L - R) * i / (n - 1); }, Y = function (v) { v = log ? Math.log(v) : v; return T + (H - T - B) * (1 - (v - mn) / (mx - mn)); };
    var h = '';
    /* year grid */
    var lastY = null;
    res.dates.forEach(function (d, i) {
      var y = d.slice(0, 4);
      if (y !== lastY) { if (lastY != null && (+y % (n > 4000 ? 4 : n > 1500 ? 2 : 1) === 0)) h += '<line class="g" x1="' + X(i).toFixed(1) + '" x2="' + X(i).toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '"/><text x="' + (X(i) + 3).toFixed(1) + '" y="' + (H - 6) + '">' + y + '</text>'; lastY = y; }
    });
    var ticks = log ? [0.25, 0.5, 1, 2, 4, 8, 16, 32, 64, 128, 256] : null;
    if (!ticks) { ticks = []; var step = niceStep((mx - mn) / 5); for (var t = Math.ceil(mn / step) * step; t <= mx; t += step) ticks.push(t); }
    ticks.forEach(function (t) { var lv = log ? Math.log(t) : t; if (lv < mn || lv > mx) return; var y = Y(t); h += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '"/><text x="' + (W - R + 4) + '" y="' + (y + 4).toFixed(1) + '">$' + (t >= 10 ? t.toFixed(0) : t.toFixed(2)) + '</text>'; });
    lines.slice().reverse().forEach(function (l) {
      var pts = [], seg = '';
      l.y.forEach(function (v, i) { if (v == null || v <= 0) { if (pts.length) { seg += '<polyline points="' + pts.join(' ') + '" fill="none" stroke="' + l.c + '" stroke-width="' + l.w + '"' + (l.dash ? ' stroke-dasharray="' + l.dash + '"' : '') + ' vector-effect="non-scaling-stroke"/>'; pts = []; } return; } pts.push(X(i).toFixed(1) + ',' + Y(v).toFixed(1)); });
      if (pts.length) seg += '<polyline points="' + pts.join(' ') + '" fill="none" stroke="' + l.c + '" stroke-width="' + l.w + '"' + (l.dash ? ' stroke-dasharray="' + l.dash + '"' : '') + ' vector-effect="non-scaling-stroke"/>';
      h += seg;
    });
    svg.innerHTML = h + '<line id="bt-x" class="z" x1="0" x2="0" y1="' + T + '" y2="' + (H - B) + '" style="display:none"/>';
    $('bt-eq-legend').innerHTML = lines.map(function (l) {
      var last = l.y[l.y.length - 1];
      return '<span><i style="background:' + l.c + '"></i>' + esc(l.n) + ' <b>$' + (last == null ? '—' : last.toFixed(2)) + '</b></span>';
    }).join('') + '<span class="mut">growth of $1 from ' + res.first + '</span>';
    hover(svg, res, lines, X, n, W, L, R);
    /* drawdown */
    var dd = $('bt-dd'), DH = 130, dmin = Math.min.apply(null, res.stats.drawdown.concat(bh.stats.drawdown)), Yd = function (v) { return 6 + (DH - 24) * (v / (dmin || -1)); };
    var bhd = bh.stats.drawdown, off = bh.dates.length - res.dates.length;
    var area = 'M' + X(0).toFixed(1) + ',' + Yd(0).toFixed(1) + ' ' + res.stats.drawdown.map(function (v, i) { return 'L' + X(i).toFixed(1) + ',' + Yd(v).toFixed(1); }).join(' ') + ' L' + X(n - 1).toFixed(1) + ',' + Yd(0).toFixed(1) + 'Z';
    var bhl = bhd.slice(Math.max(0, off)).map(function (v, i) { return X(i).toFixed(1) + ',' + Yd(v).toFixed(1); }).join(' ');
    var dt = ''; [-0.1, -0.2, -0.3, -0.5, -0.7].forEach(function (v) { if (v < dmin) return; dt += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + Yd(v).toFixed(1) + '" y2="' + Yd(v).toFixed(1) + '"/><text x="' + (W - R + 4) + '" y="' + (Yd(v) + 4).toFixed(1) + '">' + (v * 100) + '%</text>'; });
    dd.innerHTML = dt + '<path d="' + area + '" fill="rgba(255,23,68,.28)" stroke="#ff1744" stroke-width="1" vector-effect="non-scaling-stroke"/><polyline points="' + bhl + '" fill="none" stroke="#9aa3b2" stroke-width="1" stroke-dasharray="4 3" vector-effect="non-scaling-stroke"/>';
  }
  function niceStep(x) { var p = Math.pow(10, Math.floor(Math.log10(x || 1))), f = x / p; return (f < 1.5 ? 1 : f < 3 ? 2 : f < 7 ? 5 : 10) * p; }
  function hover(svg, res, lines, X, n, W, L, R) {
    var tip = $('bt-tip');
    function at(ev) {
      var r = svg.getBoundingClientRect(), x = (ev.clientX - r.left) / r.width * W, i = Math.round((x - L) / (W - L - R) * (n - 1));
      i = Math.max(0, Math.min(n - 1, i));
      var ln = svg.querySelector('#bt-x'); ln.setAttribute('x1', X(i)); ln.setAttribute('x2', X(i)); ln.style.display = '';
      tip.innerHTML = '<b>' + res.dates[i] + '</b><br>' + lines.map(function (l) { var v = l.y[i]; return '<span style="color:' + l.c + '">' + esc(l.n) + '</span> $' + (v == null ? '—' : v.toFixed(2)); }).join('<br>') +
        '<br>drawdown ' + pct(100 * res.stats.drawdown[i]);
      tip.style.display = 'block'; tip.style.left = Math.min(window.innerWidth - 250, ev.clientX + 14) + 'px'; tip.style.top = (ev.clientY + 14) + 'px';
    }
    svg.onmousemove = at; svg.onmouseleave = function () { tip.style.display = 'none'; var ln = svg.querySelector('#bt-x'); if (ln) ln.style.display = 'none'; };
  }

  function renderYears(res, bh, spx) {
    var ys = Object.keys(res.stats.by_year).sort().reverse(), s = spx && spx.ok ? spx.stats.by_year : null;
    var head = '<tr><th class="bt-n">Year</th><th>' + esc(RULES[S.rule].n) + '</th><th>Buy and hold</th><th>Rule minus hold</th>' + (s && S.sym !== 'SPY' ? '<th>S&amp;P 500</th>' : '') + '<th>Change on a year</th></tr>';
    var body = ys.map(function (y, i) {
      var a = res.stats.by_year[y], b = bh.stats.by_year[y], ex = b == null ? null : a - b, prev = ys[i + 1] ? res.stats.by_year[ys[i + 1]] : null;
      return '<tr><th class="bt-n">' + y + (i === 0 ? ' <span class="mut">so far</span>' : '') + '</th><td style="' + heat(a, 30) + '">' + pct(a) + '</td><td style="' + heat(b, 30) + '">' + pct(b) + '</td><td style="' + heat(ex, 20) + '">' + pct(ex) + '</td>' +
        (s && S.sym !== 'SPY' ? '<td style="' + heat(s[y], 30) + '">' + pct(s[y]) + '</td>' : '') + '<td class="' + cls(prev == null ? null : a - prev) + '">' + (prev == null ? '—' : pct(a - prev) + ' pts') + '</td></tr>';
    }).join('');
    $('bt-years').innerHTML = '<table class="bt-t"><thead>' + head + '</thead><tbody>' + body + '</tbody></table>';
    /* bars: rule minus hold each year */
    var svg = $('bt-ybar'), W = 1000, H = 150, n = ys.length, asc = ys.slice().reverse(), ex2 = asc.map(function (y) { var b = bh.stats.by_year[y]; return b == null ? 0 : res.stats.by_year[y] - b; });
    var m = Math.max.apply(null, ex2.map(Math.abs).concat([1])), bw = (W - 40) / Math.max(1, n), z = H / 2, h = '<line class="z" x1="0" x2="' + W + '" y1="' + z + '" y2="' + z + '"/>';
    asc.forEach(function (y, i) {
      var v = ex2[i], bh2 = (H / 2 - 14) * Math.abs(v) / m, x = 20 + i * bw;
      h += '<rect x="' + (x + 1).toFixed(1) + '" y="' + (v >= 0 ? z - bh2 : z).toFixed(1) + '" width="' + Math.max(1, bw - 2).toFixed(1) + '" height="' + bh2.toFixed(1) + '" fill="' + (v >= 0 ? '#39ff14' : '#ff1744') + '" opacity=".8"><title>' + y + ': ' + pct(v) + ' vs buy and hold</title></rect>';
      if (n <= 16 || i % Math.ceil(n / 16) === 0) h += '<text x="' + (x + bw / 2).toFixed(1) + '" y="' + (H - 2) + '" text-anchor="middle">' + y.slice(2) + '</text>';
    });
    svg.innerHTML = h;
  }

  function renderMonths(res) {
    var bm = res.stats.by_month, ys = {}; Object.keys(bm).forEach(function (k) { ys[k.slice(0, 4)] = 1; });
    var M = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    var rows = Object.keys(ys).sort().reverse().map(function (y) {
      return '<tr><th class="bt-n">' + y + '</th>' + M.map(function (_, i) { var v = bm[y + '-' + String(i + 1).padStart(2, '0')]; return '<td style="' + heat(v, 8) + '">' + (v == null ? '' : v.toFixed(1)) + '</td>'; }).join('') +
        '<td style="' + heat(res.stats.by_year[y], 30) + '"><b>' + pct(res.stats.by_year[y], 0) + '</b></td></tr>';
    });
    var avgRow = '<tr class="bt-avg"><th class="bt-n">Average</th>' + M.map(function (_, i) {
      var v = [], k = String(i + 1).padStart(2, '0'); Object.keys(bm).forEach(function (x) { if (x.slice(5) === k) v.push(bm[x]); });
      var a = avg(v), up = v.filter(function (x) { return x > 0; }).length; return '<td style="' + heat(a, 3) + '" title="up ' + up + ' of ' + v.length + ' years">' + (a == null ? '' : a.toFixed(1)) + '</td>';
    }).join('') + '<td></td></tr>';
    $('bt-months').innerHTML = '<table class="bt-t sm"><thead><tr><th class="bt-n">Year</th>' + M.map(function (m) { return '<th>' + m + '</th>'; }).join('') + '<th>Year</th></tr></thead><tbody>' + avgRow + rows.join('') + '</tbody></table>';
  }

  function renderCompare() {
    var rows = compare(S.bars, { start: S.start, cost_bps: S.cost, params: S.params });
    var hold = rows[0], rest = rows.slice(1).filter(function (r) { return r.stats; }).sort(function (a, b) { return b.stats.cagr_pct - a.stats.cagr_pct; });
    var head = '<tr><th class="bt-n">Rule</th><th>Return a year</th><th>Worst fall</th><th>Sharpe</th><th>In market</th><th>Trades</th><th>Today</th></tr>';
    function row(r, bench) {
      var s = r.stats;
      return '<tr data-rule="' + r.rule + '"' + (bench ? ' class="bench"' : '') + '><th class="bt-n"><b>' + esc(r.name) + '</b><span>' + esc(describe(r.rule, paramsFor(r.rule))) + '</span></th>' +
        '<td style="' + heat(s.cagr_pct - (bench ? 0 : hold.stats.cagr_pct), 6) + '">' + pct(s.cagr_pct) + '</td><td style="' + heat(s.max_dd_pct - (bench ? 0 : hold.stats.max_dd_pct), 25) + '">' + pct(s.max_dd_pct) + '</td>' +
        '<td>' + fx(s.sharpe) + '</td><td>' + s.in_market_pct.toFixed(0) + '%</td><td>' + s.trades + '</td><td class="' + (r.position_now ? 'up' : 'dn') + '">' + (r.position_now ? 'IN' : 'OUT') + '</td></tr>';
    }
    $('bt-cmp').innerHTML = '<table class="bt-t"><thead>' + head + '</thead><tbody>' + (hold.stats ? row(hold, true) : '') + rest.map(function (r) { return row(r, false); }).join('') + '</tbody></table>';
    Array.prototype.forEach.call($('bt-cmp').querySelectorAll('tr[data-rule]'), function (tr) {
      tr.onclick = function () { var k = tr.getAttribute('data-rule'); if (k === 'hold') return; S.rule = k; renderControls(); compute(); $('s-curve').scrollIntoView({ behavior: 'smooth' }); };
    });
  }

  function renderTrades(res) {
    var t = res.trades.slice(-30).reverse();
    if (!t.length) { $('bt-trades').innerHTML = '<p class="bt-note">No trades in this range.</p>'; return; }
    $('bt-trades').innerHTML = '<table class="bt-t"><thead><tr><th class="bt-n">Bought</th><th>Sold</th><th>Days</th><th>Return</th></tr></thead><tbody>' +
      t.map(function (x) { return '<tr><th class="bt-n">' + x.in + '</th><td>' + (x.open ? '<span class="up">still held</span>' : x.out) + '</td><td>' + x.days + '</td><td style="' + heat(100 * x.ret, 15) + '">' + pct(100 * x.ret) + '</td></tr>'; }).join('') +
      '</tbody></table><p class="bt-note">The newest ' + t.length + ' of ' + res.trades.length + ' trades.</p>';
  }

  function boot() {
    if (!$('bt')) return;
    S.sym = symFromPage();
    var h = new URLSearchParams(location.hash.replace(/^#/, '')), r = h.get('r');
    if (r && RULES[r] && r !== 'hold') S.rule = r;
    $('bt-sym').value = S.sym;
    renderControls();
    $('bt-quick').innerHTML = ['SPY', 'QQQ', 'IWM', 'DIA', 'TLT', 'GLD', 'AAPL', 'MSFT', 'NVDA', 'BTCUSD'].map(function (s) { return '<button class="bt-chip" data-s="' + s + '">' + s + '</button>'; }).join('');
    $('bt-form').onsubmit = function (e) { e.preventDefault(); var v = String($('bt-sym').value || '').toUpperCase().trim(); if (v) { S.sym = v.replace(/[^A-Z0-9.^=\-]/g, '').slice(0, 15); go(); } };
    $('bt-quick').onclick = function (e) { var b = e.target.closest('[data-s]'); if (!b) return; S.sym = b.getAttribute('data-s'); $('bt-sym').value = S.sym; go(); };
    $('bt-rules').onclick = function (e) { var b = e.target.closest('[data-rule]'); if (!b) return; S.rule = b.getAttribute('data-rule'); renderControls(); if (S.bars) compute(); };
    $('bt-params').onchange = function (e) {
      var el = e.target;
      if (el.id === 'bt-start') S.start = el.value || '1996-01-01';
      else if (el.id === 'bt-cost') S.cost = Math.max(0, Number(el.value) || 0);
      else if (el.hasAttribute('data-pi')) { var p = paramsFor(S.rule).slice(); p[+el.getAttribute('data-pi')] = Number(el.value); S.params[S.rule] = p; $('bt-rule-d').textContent = describe(S.rule, p); }
      if (S.bars) compute();
    };
    $('bt-view').onclick = function (e) { var b = e.target.closest('[data-v]'); if (!b) return; S.view = b.getAttribute('data-v'); Array.prototype.forEach.call($('bt-view').children, function (c) { c.classList.toggle('on', c === b); }); if (S.res) compute(); };
    window.addEventListener('hashchange', function () {
      var hh = new URLSearchParams(location.hash.replace(/^#/, '')), t = hh.get('t') || hh.get('s'), rr = hh.get('r');
      if (!t && !rr) return;
      var ns = t ? String(t).toUpperCase().replace(/[^A-Z0-9.^=\-]/g, '').slice(0, 15) : S.sym;
      var nr = rr && RULES[rr] && rr !== 'hold' ? rr : S.rule;
      if (ns === S.sym && nr === S.rule) return;
      var symChanged = ns !== S.sym;
      S.sym = ns; S.rule = nr; $('bt-sym').value = S.sym; renderControls();
      if (symChanged || !S.bars) go(); else compute();
    });
    go();
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
