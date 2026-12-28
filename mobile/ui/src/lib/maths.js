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
