/* jh-reskin-skip */
/* jh-compare-core.js 1.0.0: the arithmetic behind compare-graphs.html (Khalid, 2027-01-01: "Comparing two or 3 graphs is extremely
   important to me"). Pure: no network, no page, so tests/compare-core.test.js can hold every figure against a hand count.
   A line is a list of [day, value] with day = whole days since 1970-01-01, oldest first, one value a day. Nothing is filled in: a day
   without a figure has no point, and a figure stands for later days only where two lines must be read on the same day (`at`). */
(function (root, make) { if (typeof module === 'object' && module.exports) module.exports = make(); else root.JHCompare = make(); })(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var DAY = 86400000, MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function dayOf(s) {
    if (typeof s === 'number') return Math.floor((s > 1e11 ? s / 1000 : s) / 86400);
    s = String(s || ''); if (/^\d{4}$/.test(s)) s += '-12-31'; else if (/^\d{4}-\d{2}$/.test(s)) s += '-01';
    var t = Date.parse(s.slice(0, 10) + 'T00:00:00Z'); return isNaN(t) ? null : Math.round(t / DAY);
  }
  function iso(d) { return new Date(d * DAY).toISOString().slice(0, 10); }
  function parts(d) { var x = new Date(d * DAY); return [x.getUTCFullYear(), x.getUTCMonth(), x.getUTCDate()]; }
  function addMonths(d, n) { var p = parts(d), last = new Date(Date.UTC(p[0], p[1] + n + 1, 0)).getUTCDate(); return Math.round(Date.UTC(p[0], p[1] + n, Math.min(p[2], last)) / DAY); }

  /* ---------- reading ---------- */
  function tidy(rows) { var m = new Map(), i; for (i = 0; i < rows.length; i++) if (rows[i][0] != null && ok(rows[i][1])) m.set(rows[i][0], rows[i][1]); return Array.from(m.entries()).sort(function (a, b) { return a[0] - b[0]; }); }
  /* daily closes; an exchange's bar stamped at its own midnight abroad can land on a Saturday or Sunday: that is the Friday before */
  function parseBars(doc, weekdays) {
    var rows = Array.isArray(doc) ? doc : (doc && doc.bars) || [];
    return tidy(rows.map(function (b) {
      if (!b) return [null];
      var c = b.close != null ? +b.close : b.c != null ? +b.c : NaN, d = dayOf(b.time != null ? b.time : b.t != null ? b.t : b.date);
      if (!(c > 0) && !(c < 0)) return [null];
      if (weekdays && d != null) { var w = ((d + 4) % 7 + 7) % 7; if (w === 6) d -= 1; else if (w === 0) d -= 2; }
      return [d, c];
    }));
  }
  function parseObs(doc) { return tidy(((doc && doc.obs) || []).map(function (o) { return [dayOf(o[0]), o[1] === null || o[1] === '' ? NaN : +o[1]]; })); }
  function parseGap(f) { var x = f.d0, out = []; for (var k = 0; k < f.v.length; k++) { x += f.gap[k]; out.push([x, f.v[k]]); } return tidy(out); }
  function freqOf(p) {
    if (p.length < 3) return 'Y';
    var g = [], i, from = Math.max(1, p.length - 200); for (i = from; i < p.length; i++) g.push(p[i][0] - p[i - 1][0]);
    g.sort(function (a, b) { return a - b; }); var m = g[g.length >> 1]; return m <= 4 ? 'D' : m <= 10 ? 'W' : m <= 45 ? 'M' : m <= 135 ? 'Q' : 'Y';
  }
  var SLACK = { D: 12, W: 20, M: 50, Q: 140, Y: 400 };

  /* ---------- a company's own numbers, from its filings (data/warm/fundamentals-history) ---------- */
  /* [key, name, unit, how]: how = f flow of a period, s state at the end of it, r ratio of two, d worked out every day with the price */
  var COMPANY = [
    ['revenue', 'Revenue', '$', 'f'], ['gross_profit', 'Gross profit', '$', 'f'], ['operating_income', 'Operating income', '$', 'f'], ['net_income', 'Net income', '$', 'f'], ['eps', 'Earnings per share', '$/sh', 'f'],
    ['fcf', 'Free cash flow', '$', 'f'], ['operating_cash_flow', 'Cash from operations', '$', 'f'], ['capex', 'Capital spending', '$', 'f'], ['research', 'Research and development', '$', 'f'], ['stock_compensation', 'Stock-based pay', '$', 'f'],
    ['buybacks', 'Shares bought back', '$', 'f'], ['dividends_paid', 'Dividends paid', '$', 'f'],
    ['gross_margin', 'Gross margin', '%', 'r', 'gross_profit', 'revenue'], ['operating_margin', 'Operating margin', '%', 'r', 'operating_income', 'revenue'], ['net_margin', 'Net margin', '%', 'r', 'net_income', 'revenue'], ['fcf_margin', 'Free cash flow margin', '%', 'r', 'fcf', 'revenue'],
    ['roe', 'Return on equity', '%', 'r', 'net_income', 'equity'],
    ['pe', 'Price to earnings', 'x', 'd', 'eps'], ['ps', 'Price to sales', 'x', 'd', 'revenue'], ['pfcf', 'Price to free cash flow', 'x', 'd', 'fcf'], ['pb', 'Price to book value', 'x', 'd', 'equity'], ['mcap', 'Market value', '$', 'd', 'shares'],
    ['cash', 'Cash', '$', 's'], ['total_debt', 'Total debt', '$', 's'], ['equity', 'Shareholders’ equity', '$', 's'], ['assets', 'Total assets', '$', 's'], ['inventory', 'Inventory', '$', 's'], ['shares', 'Shares, diluted', 'sh', 's']
  ];
  var ITEM = { eps: 'eps_diluted', shares: 'shares_diluted' }, PERIODS = { q: 'quarter', t: 'last 12 months', y: 'fiscal year' };
  function metric(k) { for (var i = 0; i < COMPANY.length; i++) if (COMPANY[i][0] === k) return COMPANY[i]; return null; }
  function newest(c) { return !c ? null : c.length === 4 ? c[2] : c[0]; }
  /* [{end, filed, v}] for one line, by quarter or by year; earnings per share and share counts are on today's shares (qa, ya) */
  function rawLine(doc, key, per) {
    var axis = per === 'y' ? doc.years : doc.quarters, k = per === 'y' ? 'y' : 'q', out = [], i;
    if (key === 'fcf') {
      var o = rawLine(doc, 'operating_cash_flow', per), c = new Map(rawLine(doc, 'capex', per).map(function (x) { return [x.end, x.v]; }));
      return o.filter(function (x) { return c.has(x.end); }).map(function (x) { return { end: x.end, filed: x.filed, v: x.v - c.get(x.end) }; });
    }
    var it = (doc.items || {})[ITEM[key] || key]; if (!it || !axis) return out;
    for (i = 0; i < axis.length; i++) {
      var cell = (it[k] || [])[i], adj = it[k + 'a'], v = adj && adj[i] != null ? adj[i] : newest(cell);
      if (!cell || !ok(v)) continue;
      var end = dayOf(axis[i].end), filed = dayOf(cell[1]);
      if (filed == null || filed - end > 150 || filed < end) filed = end + 60;          /* known only from a later report that repeats it: taken as out 60 days after the period */
      out.push({ end: end, filed: filed, v: v });
    }
    return out;
  }
  /* four quarters that follow each other, added up */
  function lastYear(rows) {
    var out = [];
    for (var i = 3; i < rows.length; i++) { var span = rows[i].end - rows[i - 3].end; if (span >= 255 && span <= 290) out.push({ end: rows[i].end, filed: Math.max(rows[i].filed, rows[i - 1].filed), v: rows[i].v + rows[i - 1].v + rows[i - 2].v + rows[i - 3].v }); }
    return out;
  }
  function periodLine(doc, key, per) {
    var m = metric(key), state = m ? m[3] === 's' : false;
    if (per === 'y') return rawLine(doc, key, 'y');
    var q = rawLine(doc, key, 'q'); return per === 't' && !state ? lastYear(q) : q;
  }
  /* the line to draw: [[day, value]], at the end of each period; a valuation has a value every trading day and changes its earnings on the day they were filed */
  function company(doc, key, per, price) {
    var m = metric(key); if (!m) return [];
    if (m[3] === 'd') {
      if (!price || !price.length) return [];
      var base = periodLine(doc, m[4], 't'), sh = m[4] === 'eps' ? null : rawLine(doc, 'shares', 'q'), out = [], a = -1, b = -1;
      base = base.slice().sort(function (x, y) { return x.filed - y.filed; }); if (sh) sh = sh.slice().sort(function (x, y) { return x.filed - y.filed; });
      for (var i = 0; i < price.length; i++) {
        var d = price[i][0]; while (a + 1 < base.length && base[a + 1].filed <= d) a++; if (sh) while (b + 1 < sh.length && sh[b + 1].filed <= d) b++;
        if (a < 0 || (sh && b < 0) || d - base[a].end > 400) continue;
        var cap = sh ? price[i][1] * sh[b].v : price[i][1];
        if (key === 'mcap') out.push([d, cap]); else if (base[a].v > 0) out.push([d, cap / base[a].v]);     /* a loss has no price to earnings */
      }
      return out;
    }
    if (m[3] === 'r') {
      var eq = key === 'roe', n = periodLine(doc, m[4], eq && per === 'q' ? 't' : per), q = new Map(periodLine(doc, m[5], per).map(function (x) { return [x.end, x.v]; }));
      return tidy(n.filter(function (x) { return q.get(x.end) > 0; }).map(function (x) { return [x.end, x.v / q.get(x.end) * 100]; }));
    }
    return tidy(periodLine(doc, key, per).map(function (x) { return [x.end, x.v]; }));
  }

  /* ---------- changing what a line shows ---------- */
  function lowIndex(p, d) { var lo = 0, hi = p.length; while (lo < hi) { var m = (lo + hi) >> 1; if (p[m][0] < d) lo = m + 1; else hi = m; } return lo; }      /* first point on or after d */
  function at(p, d, slack) { var i = lowIndex(p, d + 1) - 1; return i < 0 || d - p[i][0] > slack ? null : p[i]; }
  function window_(p, a, b) { return p.slice(lowIndex(p, a), lowIndex(p, b + 1)); }
  function rateLike(u) { return /^%|percent|pct|^pts|point|ratio|index|^x$|score|sd/i.test(String(u || '')); }
  function pointsUnit(u) { return /^%|percent|pct|^pts|percentage/i.test(String(u || '')); }
  /* the change on a year: percent for an amount, points for a figure that is a percentage already or that goes under zero */
  function yearKind(p, unit) { if (pointsUnit(unit)) return 'pts'; for (var i = 0; i < p.length; i++) if (p[i][1] <= 0) return 'pts'; return '%'; }
  function yearChange(p, kind, freq) {
    var out = [], j = 0, slack = { D: 10, W: 12, M: 20, Q: 50, Y: 60 }[freq || freqOf(p)];
    for (var i = 0; i < p.length; i++) {
      var want = addMonths(p[i][0], -12); while (j + 1 < p.length && p[j + 1][0] <= want) j++;
      var k = j; if (p[k][0] > want || want - p[k][0] > slack) { if (k + 1 < p.length && freq !== 'D' && Math.abs(p[k + 1][0] - want) <= slack && p[k + 1][0] < p[i][0]) k++; else if (Math.abs(p[k][0] - want) > slack) continue; }
      out.push([p[i][0], kind === '%' ? (p[i][1] / p[k][1] - 1) * 100 : p[i][1] - p[k][1]]);
    }
    return out;
  }
  function fromStart(p, base) { return base > 0 ? p.map(function (x) { return [x[0], (x[1] / base - 1) * 100]; }) : []; }
  /* how far from its own average of the five years before, in usual swings (standard deviations); two years are needed */
  function unusual(p, years) {
    var out = [], a = 0, s = 0, s2 = 0, n = 0, span = (years || 5) * 365.25, c = p.length ? p[p.length >> 1][1] : 0;
    for (var i = 0; i < p.length; i++) {
      var v = p[i][1] - c; s += v; s2 += v * v; n++;
      while (p[i][0] - p[a][0] > span) { var w = p[a][1] - c; s -= w; s2 -= w * w; n--; a++; }
      if (p[i][0] - p[0][0] < 730 || n < 8) continue;
      var sd = Math.sqrt(Math.max(0, s2 / n - (s / n) * (s / n))); if (sd > 1e-9 * (Math.abs(c) + 1)) out.push([p[i][0], (v - s / n) / sd]);
    }
    return out;
  }
  function fall(p) { var top = -Infinity; return p.map(function (x) { top = Math.max(top, x[1]); return [x[0], top > 0 ? (x[1] / top - 1) * 100 : NaN]; }).filter(function (x) { return ok(x[1]); }); }
  function average(p, n) { var s = 0, out = []; for (var i = 0; i < p.length; i++) { s += p[i][1]; if (i >= n) s -= p[i - n][1]; if (i >= n - 1) out.push([p[i][0], s / n]); } return out; }
  function rsi(p, n) {
    n = n || 14; var g = 0, l = 0, out = [];
    for (var i = 1; i < p.length; i++) {
      var d = p[i][1] - p[i - 1][1], u = Math.max(d, 0), w = Math.max(-d, 0);
      if (i <= n) { g += u / n; l += w / n; if (i < n) continue; } else { g = (g * (n - 1) + u) / n; l = (l * (n - 1) + w) / n; }
      out.push([p[i][0], g + l === 0 ? 50 : 100 * g / (g + l)]);
    }
    return out;
  }
  var AS = [['', 'Same as the page'], ['v', 'Its value'], ['pc', '% from the start'], ['yy', 'Change on a year'], ['z', 'How unusual'], ['dd', 'Fall from its high'], ['ma', '200-day average'], ['rsi', 'RSI 14']];
  /* {p, unit, as}: as tells what was really possible (a line under zero has no percent from the start, so it keeps its value) */
  function show(line, as, from, to) {
    var p = line.p, u = line.unit, f = line.freq;
    if (as === 'pc' && pointsUnit(u)) as = 'v';                                       /* a yield is a percentage already: 3% after 0.1% is not +2,900% */
    if (as === 'pc') { var w = window_(p, from, to), low = Infinity; w.forEach(function (x) { if (x[1] < low) low = x[1]; }); if (w.length && low > 0 && w[0][1] > 0) return { p: fromStart(p, w[0][1]), unit: 'pc', as: 'pc', base: w[0] }; as = 'v'; }
    if (as === 'yy') { var k = yearKind(p, u); return { p: yearChange(p, k, f), unit: k === '%' ? 'yy%' : 'yypts', as: 'yy' }; }
    if (as === 'z') return { p: unusual(p), unit: 'sd', as: 'z' };
    if (as === 'dd') return { p: fall(p), unit: 'pc', as: 'dd' };
    if (as === 'rsi') return { p: rsi(p), unit: 'rsi', as: 'rsi' };
    if (as === 'ma') return { p: average(p, { D: 200, W: 40, M: 10, Q: 4, Y: 3 }[f] || 10), unit: u, as: 'ma' };
    return { p: p, unit: u, as: 'v' };
  }
  function shift(p, months) { return months ? p.map(function (x) { return [addMonths(x[0], months), x[1]]; }) : p; }

  /* ---------- two lines together ---------- */
  /* the last value of every week, month or quarter: {key: [day, value]}, keyed by a running number */
  function bucket(p, by) {
    var m = new Map();
    for (var i = 0; i < p.length; i++) { var q = by === 'W' ? [Math.floor((p[i][0] + 3) / 7)] : parts(p[i][0]), k = by === 'W' ? q[0] : by === 'M' ? q[0] * 12 + q[1] : by === 'Q' ? q[0] * 4 + Math.floor(q[1] / 3) : q[0]; m.set(k, p[i]); }
    return m;
  }
  var ORDER = { D: 0, W: 1, M: 2, Q: 3, Y: 4 };
  function stepFor(list) { var w = Math.max.apply(null, list.map(function (x) { return ORDER[x.freq]; })); return w <= 1 ? 'W' : w === 2 ? 'M' : w === 3 ? 'Q' : 'Y'; }
  /* changes from one period to the next: percent for an amount, points for a percentage or a line that goes under zero */
  function changes(line, by, a, b) {
    var p = a == null ? line.p : window_(line.p, a, b), m = bucket(p, by), kind = yearKind(p, line.unit), out = new Map(), last = null;
    m.forEach(function (x, k) { if (last && k - last[0] === 1) out.set(k, kind === '%' ? Math.log(x[1] / last[1][1]) : x[1] - last[1][1]); last = [k, x]; });
    return out;
  }
  function pearson(x, y) {
    var n = x.length, i, sx = 0, sy = 0, a = 0, b = 0, c = 0; if (n < 3) return null;
    for (i = 0; i < n; i++) { sx += x[i]; sy += y[i]; } sx /= n; sy /= n;
    for (i = 0; i < n; i++) { a += (x[i] - sx) * (y[i] - sy); b += (x[i] - sx) * (x[i] - sx); c += (y[i] - sy) * (y[i] - sy); }
    return b > 0 && c > 0 ? a / Math.sqrt(b * c) : null;
  }
  function pairs(A, B, lag) { var x = [], y = []; A.forEach(function (v, k) { var w = B.get(k + (lag || 0)); if (w !== undefined) { x.push(v); y.push(w); } }); return [x, y]; }
  function together(a, b, from, to) {
    var by = stepFor([a, b]), q = pairs(changes(a, by, from, to), changes(b, by, from, to));
    return { by: by, n: q[0].length, r: q[0].length >= 12 ? pearson(q[0], q[1]) : null };
  }
  /* does one move first? changes of a against changes of b a number of steps later (+) or earlier (-). It counts only when the best step
     is clear of chance for that many tries, and clearly better than moving together. */
  function leadLag(a, b, from, to, most) {
    var by = stepFor([a, b]); if (by === 'W') by = 'M'; most = most || (by === 'M' ? 18 : by === 'Q' ? 8 : 3);
    var A = changes(a, by, from, to), B = changes(b, by, from, to), rows = [], best = null, zero = null;
    for (var l = -most; l <= most; l++) { var q = pairs(A, B, l), n = q[0].length, r = n >= 24 ? pearson(q[0], q[1]) : null; rows.push([l, r, n]); if (r == null) continue; if (!l) zero = r; if (!best || Math.abs(r) > Math.abs(best[1])) best = [l, r, n]; }
    var bar = best ? 3.3 / Math.sqrt(best[2]) : null;
    return { by: by, rows: rows, best: best, bar: bar, clear: !!(best && best[0] && Math.abs(best[1]) > bar && Math.abs(best[1]) > Math.abs(zero || 0) + 0.1) };
  }
  /* correlation of the changes over a moving stretch: a year of weeks, three years of months, five years of quarters */
  function rolling(a, b) {
    var by = stepFor([a, b]), n = { W: 52, M: 36, Q: 20, Y: 10 }[by], A = changes(a, by), B = changes(b, by), D = bucket(a.p, by), ks = [], out = [];
    A.forEach(function (v, k) { if (B.has(k)) ks.push(k); });
    for (var i = n - 1; i < ks.length; i++) { var s = ks.slice(i - n + 1, i + 1), r = pearson(s.map(function (k) { return A.get(k); }), s.map(function (k) { return B.get(k); })); if (r != null) out.push([D.get(ks[i])[0], r]); }
    return { by: by, n: n, p: out };
  }
  /* a divided by b, or a minus b, on the days of the one that reports less often; the other is read as it stood that day */
  function against(a, b, how) {
    var slow = ORDER[a.freq] >= ORDER[b.freq] ? a : b, fast = slow === a ? b : a, s = SLACK[fast.freq], out = [];
    slow.p.forEach(function (x) { var y = at(fast.p, x[0], s); if (!y) return; var u = slow === a ? x[1] : y[1], v = slow === a ? y[1] : x[1]; if (how === '-') out.push([x[0], u - v]); else if (v) out.push([x[0], u / v]); });
    return out;
  }
  /* what the table says about one line over the stretch on screen */
  function figures(line, a, b) {
    var w = window_(line.p, a, b), last = w[w.length - 1], first = w[0]; if (!w.length) return null;
    var lo = first, hi = first, under = 0; w.forEach(function (x) { if (x[1] < lo[1]) lo = x; if (x[1] > hi[1]) hi = x; if (x[1] <= last[1]) under++; });
    var k = yearKind(w, line.unit), yr = yearChange(window_(line.p, a - 420, b), yearKind(line.p, line.unit), line.freq), y = yr[yr.length - 1], yrs = (last[0] - first[0]) / 365.25;
    return { first: first, last: last, low: lo, high: hi, rank: w.length > 20 ? Math.round(100 * under / w.length) : null, kind: k, change: k === '%' ? (last[1] / first[1] - 1) * 100 : last[1] - first[1], yearly: k === '%' && yrs >= 2 ? (Math.pow(last[1] / first[1], 1 / yrs) - 1) * 100 : null, year: y && y[0] === last[0] ? y[1] : null, yearKind: yearKind(line.p, line.unit) };
  }

  /* ---------- numbers and axes ---------- */
  function group(v, d) { return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d }); }
  function neg(v) { return v < 0 ? '−' : ''; }
  function scaleOf(unit) { var u = String(unit || ''); return /^\s*(mil|million)/i.test(u) ? 1e6 : /^\s*(bil|billion)/i.test(u) ? 1e9 : /^\s*(thous)/i.test(u) ? 1e3 : 1; }
  function big(v) { var a = Math.abs(v); return a >= 1e12 ? group(a / 1e12, 2) + 'T' : a >= 1e9 ? group(a / 1e9, a >= 1e11 ? 0 : 1) + 'B' : a >= 1e6 ? group(a / 1e6, a >= 1e8 ? 0 : 1) + 'M' : a >= 1e5 ? group(a / 1e3, 0) + 'K' : null; }
  function fmt(v, unit, signed) {
    if (!ok(v)) return '–';
    var a = Math.abs(v), s = signed && v > 0 ? '+' : neg(v), u = String(unit || '');
    if (u === 'pc' || u === 'yy%') return (v > 0 ? '+' : neg(v)) + group(a, a >= 100 ? 0 : 1) + '%';
    if (u === 'yypts') return (v > 0 ? '+' : neg(v)) + a.toFixed(2);
    if (u === 'sd') return (v > 0 ? '+' : neg(v)) + a.toFixed(1); if (u === 'rsi') return a.toFixed(0); if (u === 'r') return (v > 0 ? '+' : neg(v)) + a.toFixed(2);
    if (u === 'x') return s + group(a, a >= 100 ? 0 : 1) + '×';
    if (u === '$/sh') return s + '$' + a.toFixed(2);
    if (u === 'sh') return s + (big(v) || group(a, 0));
    if (pointsUnit(u)) return s + group(a, a >= 100 ? 0 : 2) + (/^%|percent|pct/i.test(u) ? '%' : '');
    var k = scaleOf(u), b = big(v * k), money = /\$|dollar|usd/i.test(u);
    if (k > 1 || (money && b)) return s + (money ? '$' : '') + (b || group(a * k, 0));
    return s + (money && u === '$' ? '$' : '') + (a >= 1e6 ? big(v) : group(a, a >= 1000 ? 0 : a >= 1 ? 2 : a >= 0.1 ? 3 : a >= 0.01 ? 4 : a === 0 ? 0 : 6));
  }
  function niceStep(span, n) { var r = span / Math.max(1, n), e = Math.pow(10, Math.floor(Math.log10(r))), f = r / e; return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * e; }
  function ticks(lo, hi, n, log) {
    var out = [], v, s;
    if (log && lo > 0) {
      var span = Math.log10(hi / lo);
      if (span > 0.7) { var ms = span > 3.5 ? [1] : span > 1.6 ? [1, 3] : [1, 2, 5]; for (var e = Math.floor(Math.log10(lo)); e <= Math.ceil(Math.log10(hi)); e++) ms.forEach(function (m) { v = m * Math.pow(10, e); if (v >= lo && v <= hi) out.push(v); }); return out; }
    }
    s = niceStep(hi - lo, n); for (v = Math.ceil(lo / s - 1e-9) * s; v <= hi + s * 1e-9; v += s) out.push(Math.abs(v) < s * 1e-9 ? 0 : +v.toPrecision(12)); return out;
  }
  /* dates under a chart: [[day, label]] about every 90 pixels */
  function dateTicks(a, b, n) {
    var out = [], span = b - a, steps = [[0.25, 1], [1, 1], [2, 1], [3, 1], [6, 1], [12, 1], [24, 1], [36, 1], [60, 1], [120, 1], [240, 1]], m = null, i;
    if (span / n < 9) { var s = Math.max(1, Math.ceil(span / n)); for (i = Math.ceil(a); i <= b; i += s) { var p = parts(i); out.push([i, MON[p[1]] + ' ' + p[2]]); } return out; }
    for (i = 1; i < steps.length; i++) if (span / (steps[i][0] * 30.44) <= n) { m = steps[i][0]; break; } m = m || 480;
    var q = parts(Math.floor(a)), k = Math.ceil((q[0] * 12 + q[1]) / m) * m;
    for (;; k += m) { var d = Math.round(Date.UTC(Math.floor(k / 12), k % 12, 1) / DAY); if (d > b) break; if (d >= a) out.push([d, m >= 12 ? String(Math.floor(k / 12)) : k % 12 === 0 ? String(Math.floor(k / 12)) : MON[k % 12]]); }
    return out;
  }
  function sayDay(d, f) { var p = parts(d); return f === 'M' ? MON[p[1]] + ' ' + p[0] : f === 'Y' ? String(p[0]) : MON[p[1]] + ' ' + p[2] + ', ' + p[0]; }

  /* ---------- a comparison as an address, and back ---------- */
  /* id~as~period... : each graph is its id and only what differs from the usual, so an address stays short */
  var KEYS = ['as', 's', 'sh', 'c', 'inv', 'off'];
  function encode(st) {
    var q = [];
    [['m', st.mode, 'time'], ['l', st.layout, 'one'], ['y', st.scale, 'pc'], ['r', st.range, '10y'], ['a', st.from, ''], ['z', st.to, ''], ['log', st.log ? 1 : 0, 0], ['up', st.lined ? 1 : 0, 0], ['rec', st.rec === false ? 0 : 1, 1]].forEach(function (x) { if (x[1] != null && String(x[1]) !== String(x[2])) q.push(x[0] + '=' + encodeURIComponent(x[1])); });
    (st.g || []).forEach(function (g) { var o = [encodeURIComponent(g.id)]; KEYS.forEach(function (k) { if (g[k] !== undefined && g[k] !== '' && g[k] !== 0 && g[k] !== false && g[k] !== null) o.push(k + ':' + encodeURIComponent(g[k] === true ? 1 : g[k])); }); q.push('g=' + o.join('~')); });
    (st.k || []).forEach(function (c) { q.push('k=' + encodeURIComponent(c.cc) + (c.d ? '~' + c.d : '')); });
    return q.join('&');
  }
  function decode(s) {
    var st = { mode: 'time', layout: 'one', scale: 'pc', range: '10y', from: '', to: '', log: false, lined: false, rec: true, g: [], k: [], add: [] };
    String(s || '').replace(/^[#?]/, '').split('&').forEach(function (x) {
      var i = x.indexOf('='); if (i < 0) return; var k = x.slice(0, i), v = x.slice(i + 1), t; try { t = decodeURIComponent(v); } catch (e) { t = v; }
      if (k === 'm' && /^(time|curve)$/.test(t)) st.mode = t; else if (k === 'l' && /^(one|stack|side)$/.test(t)) st.layout = t; else if (k === 'y' && /^(own|same|pc|yy|z)$/.test(t)) st.scale = t; else if (k === 'r') st.range = t;
      else if (k === 'a') st.from = /^\d{4}-\d\d-\d\d$/.test(t) ? t : ''; else if (k === 'z') st.to = /^\d{4}-\d\d-\d\d$/.test(t) ? t : ''; else if (k === 'log') st.log = t === '1'; else if (k === 'up') st.lined = t === '1'; else if (k === 'rec') st.rec = t !== '0'; else if (k === 'add' || k === 's') st.add.push(t);
      else if (k === 'g') { var q = v.split('~'), g = {}; try { g.id = decodeURIComponent(q[0]); } catch (e) { return; } q.slice(1).forEach(function (y) { var j = y.indexOf(':'), n = y.slice(0, j), w; if (KEYS.indexOf(n) < 0) return; try { w = decodeURIComponent(y.slice(j + 1)); } catch (e) { return; } g[n] = n === 'sh' ? +w || 0 : n === 'inv' || n === 'off' ? w === '1' : n === 'c' ? +w : w; }); if (g.id && st.g.length < 8) st.g.push(g); }
      else if (k === 'k') { var z = t.split('~'); if (/^[A-Z]{2}$/.test(z[0])) st.k.push({ cc: z[0], d: z[1] || '' }); }
    });
    return st;
  }

  return { ok: ok, dayOf: dayOf, iso: iso, parts: parts, addMonths: addMonths, MON: MON, parseBars: parseBars, parseObs: parseObs, parseGap: parseGap, freqOf: freqOf, SLACK: SLACK, COMPANY: COMPANY, PERIODS: PERIODS, metric: metric, company: company, lastYear: lastYear, at: at, window: window_, lowIndex: lowIndex, rateLike: rateLike, pointsUnit: pointsUnit,
    yearKind: yearKind, yearChange: yearChange, fromStart: fromStart, unusual: unusual, fall: fall, average: average, rsi: rsi, AS: AS, show: show, shift: shift, changes: changes, pearson: pearson, together: together, leadLag: leadLag, rolling: rolling, against: against, figures: figures, fmt: fmt, ticks: ticks, dateTicks: dateTicks, sayDay: sayDay, encode: encode, decode: decode };
});
