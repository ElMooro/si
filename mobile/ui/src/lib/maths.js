// Indicator arithmetic on closing bars. null until there are enough bars; nothing is guessed.
export const sma = (x, n) => { let s = 0; return x.map((v, i) => { s += v; if (i >= n) s -= x[i - n]; return i >= n - 1 ? s / n : null; }); };
export const ema = (x, n) => { const k = 2 / (n + 1); let e = null, s = 0; return x.map((v, i) => { if (i < n) { s += v; if (i === n - 1) e = s / n; return i === n - 1 ? e : null; } e = v * k + e * (1 - k); return e; }); };
export function boll(x, n = 20, m = 2) { const mid = sma(x, n); return mid.map((a, i) => { if (a == null) return null; let s = 0; for (let j = i - n + 1; j <= i; j++) s += (x[j] - a) ** 2; const d = Math.sqrt(s / n) * m; return [a + d, a, a - d]; }); }
export function rsi(x, n = 14) { let g = 0, l = 0; return x.map((v, i) => { if (!i) return null; const d = v - x[i - 1], u = Math.max(d, 0), w = Math.max(-d, 0); if (i <= n) { g += u / n; l += w / n; } else { g = (g * (n - 1) + u) / n; l = (l * (n - 1) + w) / n; } return i < n ? null : l === 0 ? 100 : 100 - 100 / (1 + g / l); }); }
export function macd(x, f = 12, s = 26, sg = 9) { const a = ema(x, f), b = ema(x, s), m = x.map((_, i) => (a[i] == null || b[i] == null ? null : a[i] - b[i])), from = m.findIndex((v) => v != null); if (from < 0) return []; const sig = ema(m.slice(from), sg); return m.map((v, i) => (v == null || sig[i - from] == null ? null : [v, sig[i - from], v - sig[i - from]])); }
export function vwap(bars) { let day = null, pv = 0, vol = 0; return bars.map((b) => { const d = Math.floor(b.time / 86400); if (d !== day) { day = d; pv = vol = 0; } if (b.value == null) return null; pv += (b.high + b.low + b.close) / 3 * b.value; vol += b.value; return vol ? pv / vol : null; }); }
// Change from a year earlier, against the last bar at or before the same day a year ago (his turn-spotting view).
export function yoy(bars) { let j = 0; const Y = 365.25 * 86400; return bars.map((b) => { const t = b.time - Y; while (j + 1 < bars.length && bars[j + 1].time <= t) j++; const a = bars[j]; return a.time <= t && t - a.time < 45 * 86400 && a.close ? { time: b.time, value: (b.close / a.close - 1) * 100 } : null; }).filter(Boolean); }
export function heikin(bars) { let po = null, pc = null; return bars.map((b) => { const c = (b.open + b.high + b.low + b.close) / 4, o = po == null ? (b.open + b.close) / 2 : (po + pc) / 2; po = o; pc = c; return { ...b, open: o, close: c, high: Math.max(b.high, o, c), low: Math.min(b.low, o, c) }; }); }
// Strength against the S&P 500: the price divided by SPY's, 100 at the first shared bar on screen.
export function against(bars, bench, from = 0) { const m = new Map(bench.map((b) => [b.time, b.close])); let first = null; return bars.map((b) => { const s = m.get(b.time); if (!s) return null; const r = b.close / s; return [b.time, r]; }).filter(Boolean).map(([time, r], i, l) => { if (i === 0) { const at = l.find((x) => x[0] >= from) || l[0]; first = at[1]; } return { time, value: r / first * 100 }; }); }
// Coppock curve (classic monthly, as on chart.html's Copp icon): weighted 10-month average of the 14- and 11-month % change.
// Each bar looks back whole calendar months to the last bar on or before that day (within 10 days), so daily and monthly
// history give the same curve. The buy signal of the book is a turn up below 0.
export function copp(bars) {
  const t = bars.map((b) => b.time), D = 86400;
  const back = (arr, i, m) => { const d = new Date(arr[i] * 1000), y = d.getUTCFullYear(), mo = d.getUTCMonth() - m, day = d.getUTCDate();
    const last = new Date(Date.UTC(y, mo + 1, 0)).getUTCDate(), want = Date.UTC(y, mo, Math.min(day, last)) / 1000;
    let lo = 0, hi = i - 1, k = -1; while (lo <= hi) { const md = (lo + hi) >> 1; if (arr[md] <= want) { k = md; lo = md + 1; } else hi = md - 1; }
    return k >= 0 && want - arr[k] <= 10 * D ? k : -1; };
  const sv = [], st = [];
  for (let i = 0; i < bars.length; i++) { const a = back(t, i, 14), b = back(t, i, 11), x = bars[i].close;
    if (a < 0 || b < 0 || !(x > 0) || !(bars[a].close > 0) || !(bars[b].close > 0)) continue;
    sv.push((x / bars[a].close - 1) * 100 + (x / bars[b].close - 1) * 100); st.push(t[i]); }
  const out = [];
  for (let i = 0; i < sv.length; i++) { let tot = 0, ok = true;
    for (let w = 10; w >= 1; w--) { const k = w === 10 ? i : back(st, i, 10 - w); if (k < 0) { ok = false; break; } tot += w * sv[k]; }
    if (ok) out.push({ time: st[i], value: tot / 55 }); }
  return out;
}
// Z-score against its own history to date (as chart.html's Z icon): each bar against only the bars up to it, from 5 years on.
// A series that grows over the years (all closes above 0, log-linear trend over 2% a year) is read as log price against its own
// long-run trend line; anything else as the level against its own average.
export function zMode(bars) {
  const n = bars.length; if (n < 3 || bars.some((b) => !(b.close > 0))) return 'level';
  const t0 = bars[0].time, yrs = (bars[n - 1].time - t0) / 31557600; if (yrs < 5) return 'level';
  let sx = 0, sy = 0, sxx = 0, sxy = 0; for (const b of bars) { const x = (b.time - t0) / 31557600, y = Math.log(b.close); sx += x; sy += y; sxx += x * x; sxy += x * y; }
  return (sxy - sx * sy / n) / (sxx - sx * sx / n) > 0.02 ? 'trend' : 'level';
}
export function zToDate(bars) {
  const mode = zMode(bars), out = [], t0 = bars.length ? bars[0].time : 0; let k = 0, sx = 0, sy = 0, sxx = 0, sxy = 0, syy = 0;
  for (const b of bars) {
    const t = Math.floor(b.time / 86400) - Math.floor(t0 / 86400), y = mode === 'trend' ? Math.log(b.close) : b.close;
    k++; sx += t; sy += y; sxx += t * t; sxy += t * y; syy += y * y;
    if (t < 1826 || k < 3) continue;
    const xm = sx / k, ym = sy / k; let z = null;
    if (mode === 'trend') { const vx = sxx - k * xm * xm; if (!(vx > 0)) continue; const sl = (sxy - k * xm * ym) / vx, a = ym - sl * xm, ssr = syy - k * ym * ym - sl * sl * vx; if (ssr > 0) z = (y - (a + sl * t)) / Math.sqrt(ssr / (k - 2)); }
    else { const sd = Math.sqrt(Math.max(0, (syy - k * ym * ym) / (k - 1))); if (sd > 0) z = (y - ym) / sd; }
    if (z != null && isFinite(z)) out.push({ time: b.time, value: z });
  }
  return out;
}
// YoY z-score against its own history to date (as chart.html's YoY Z icon), from 5 years of YoY on.
export function yoyZ(bars) {
  const y = yoy(bars), out = []; let s = 0, q = 0, k = 0;
  for (const p of y) { s += p.value; q += p.value * p.value; k++; if (p.time - y[0].time < 1826 * 86400 || k < 3) continue;
    const m = s / k, sd = Math.sqrt(Math.max(0, (q - k * m * m) / (k - 1))); if (sd > 0) out.push({ time: p.time, value: (p.value - m) / sd }); }
  return out;
}

// A coin's first years can move by thousands of percent (Bitcoin's Coppock +206,587 in 2011, then its 2013 and 2017 bubbles) and flatten
// the rest of a change view at zero (Khalid, 2027-01-01: "Why doesn't coppock work on btc and eth"). From the left, the years before the
// point after which the line never again reaches a fifth of the height before it are left off the scale, as long as 40% of the points in
// view and four years stay; repeated while that holds. The scale fits the rest (zero kept in view). Values are never changed.
export function launchFit(pts, from = -Infinity, to = Infinity) {
  const vis = (pts || []).filter((q) => q && Number.isFinite(q.value) && q.time >= from && q.time <= to), n = vis.length;
  if (n < 20) return null;
  const tail = new Array(n + 1); tail[n] = 0; for (let k = n - 1; k >= 0; k--) tail[k] = Math.max(tail[k + 1], Math.abs(vis[k].value));
  let start = 0, big = 0;
  for (let round = 0; round < 6; round++) { const top = tail[start]; let cut = -1; for (let k = start; k < n; k++) if (tail[k] <= top / 5) { cut = k; break; }
    if (cut < 0 || n - cut < Math.max(12, Math.ceil(0.4 * n)) || vis[n - 1].time - vis[cut].time < 4 * 365.25 * 86400) break;
    for (let e = start; e < cut; e++) if (Math.abs(vis[e].value) > Math.abs(big)) big = vis[e].value; start = cut; }
  if (!start) return null;
  let rmin = Infinity, rmax = -Infinity; for (let k = start; k < n; k++) { if (vis[k].value < rmin) rmin = vis[k].value; if (vis[k].value > rmax) rmax = vis[k].value; }
  const pad = (rmax - rmin) * 0.08 || Math.abs(rmax) * 0.1 || 1, lo = Math.min(rmin - pad, 0), hi = Math.max(rmax + pad, 0);
  const off = vis.slice(0, start).filter((q) => q.value > hi || q.value < lo); if (!off.length) return null;
  const y0 = new Date(off[0].time * 1000).getUTCFullYear(), y1 = new Date(off[off.length - 1].time * 1000).getUTCFullYear();
  return { lo, hi, years: y0 === y1 ? String(y0) : `${y0}-${y1}`, big };
}

// Two of the percent-change tools added beside Copp on chart.html on 2027-01-02 (jh-chart-turnx.js), the two with the best record there,
// though neither beat chance after its turns: they add information, Copp stays the rule for buys. Each returns, per bar, the value (or null),
// and the state (+1 up, -1 down, 0 none) built only from bars up to that bar.
const perYear = (bars) => { const n = bars.length; return n > 30 ? Math.max(1, Math.round(31557600 / ((bars[n - 1].time - bars[n - 31].time) / 30) * 252 / 365.25)) : 252; };
// ROC set: the % change over about 1, 3, 6 and 12 months; up when all four are above zero, down when all four are below
export function rocSet(bars) {
  const c = bars.map((b) => b.close), a = perYear(bars), L = [21, 63, 126, 252].map((x) => Math.max(1, Math.round(a * x / 252))); let s = 0;
  return c.map((v, i) => { if (i < L[3]) return { v: null, st: 0 }; const r = L.map((l) => 100 * (v / c[i - l] - 1)); if (r.every((x) => x > 0)) s = 1; else if (r.every((x) => x < 0)) s = -1; return { v: r.reduce((x, y) => x + y, 0) / 4, st: s }; });
}
// risk-adjusted momentum: six months' log change over the swings of those six months; up through +0.5, down through -0.5
export function riskMom(bars) {
  const c = bars.map((b) => b.close), L = Math.max(5, Math.round(perYear(bars) * 126 / 252)), r = c.map((v, i) => (i ? Math.log(v / c[i - 1]) : null)); let s = 0, prev = null;
  return c.map((v, i) => { if (i < L + 1) return { v: null, st: 0 }; let m = 0, q = 0; for (let j = i - L + 1; j <= i; j++) { m += r[j]; q += r[j] * r[j]; } const sd = Math.sqrt(Math.max(0, (q - m * m / L) / (L - 1)));
    const x = sd > 0 ? Math.log(v / c[i - L]) / (sd * Math.sqrt(L)) : null; if (x != null && prev != null) { if (prev <= 0.5 && x > 0.5) s = 1; else if (prev >= -0.5 && x < -0.5) s = -1; } prev = x; return { v: x, st: s }; });
}
