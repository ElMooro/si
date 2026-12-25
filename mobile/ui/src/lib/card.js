// A picture made to be posted: one figure, one chart, its source. 1200 by 1200, so it fills the width of a phone on X.
// Only official figures come through here (the Treasury, the Federal Reserve and its banks): free to show to anyone, with the source.
const F = (w, s) => `${w} ${s}px Geist, system-ui, sans-serif`;
const day = (d) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', month: 'short', year: 'numeric' });
const T = (d) => Date.parse(d + 'T12:00:00Z');
export function lines(x, text, width, most = 3) {
  const out = []; let l = '';
  for (const w of String(text).split(/\s+/)) { const n = l ? l + ' ' + w : w; if (x.measureText(n).width <= width || !l) l = n; else { out.push(l); l = w; } }
  if (l) out.push(l);
  if (out.length > most) { out.length = most; out[most - 1] = out[most - 1].replace(/\W*\w+$/, '') + '…'; }
  return out;
}
export function picture({ title, big, sub, v, band, bars, mid, midName, color = '#5b9dff', source, axis }) {
  const W = 1200, H = 1200, P = 72, c = document.createElement('canvas'), x = c.getContext('2d'); c.width = W; c.height = H;
  x.fillStyle = '#0a0c13'; x.fillRect(0, 0, W, H); x.textBaseline = 'alphabetic';
  x.fillStyle = '#a7aec2'; x.font = F(560, 40); let y = 104; for (const l of lines(x, title, W - 2 * P, 2)) { x.fillText(l, P, y); y += 50; }
  x.fillStyle = '#f5f6fa'; x.font = F(680, 116); y += 74; let k = 116; while (x.measureText(big).width > W - 2 * P && k > 60) { k -= 4; x.font = F(680, k); } x.fillText(big, P, y);
  y += 66; x.fillStyle = '#d3d7e4'; x.font = F(450, 40); for (const l of lines(x, sub, W - 2 * P, 3)) { x.fillText(l, P, y); y += 52; }
  const top = y + 26, bot = H - 176, R = W - P, p = v.filter((a) => a[1] != null), B = band ? band[0].map((a, i) => [a[0], a[1], (band[1][i] || a)[1]]).filter((a) => T(a[0]) >= T(p[0][0]) - 5 * 864e5) : null;
  const all = [...p.map((a) => a[1]), ...(B || []).flatMap((a) => [a[1], a[2]]), ...(mid != null ? [mid] : [])], lo0 = Math.min(...all), hi0 = Math.max(...all), pad = (hi0 - lo0) * 0.08 || 1, zero = bars || lo0 >= 0 && lo0 < hi0 * 0.25, lo = zero ? Math.min(0, lo0) : lo0 - pad, hi = hi0 + pad;
  x.font = F(500, 28); const L = P + Math.ceil(Math.max(...[1, 2, 3].map((i) => x.measureText(axis(lo + (hi - lo) * i / 3)).width))) + 22;
  const a = T(p[0][0]), z = T(p[p.length - 1][0]), Y = (n) => bot - (n - lo) / (hi - lo || 1) * (bot - top), XT = (t) => L + (Math.max(a, Math.min(z, t)) - a) / (z - a || 1) * (R - L);
  x.font = F(500, 28); for (let i = 0; i < 4; i++) { const n = lo + (hi - lo) * i / 3, q = Y(n); x.strokeStyle = 'rgba(255,255,255,.08)'; x.lineWidth = 2; x.beginPath(); x.moveTo(L, q); x.lineTo(R, q); x.stroke(); if (i) { x.fillStyle = '#7f879e'; x.fillText(axis(n), P, q + 10); } }
  if (B) { x.fillStyle = 'rgba(255,255,255,.12)'; for (let i = 0, j; i < B.length; i = j) { for (j = i + 1; j < B.length && B[j][1] === B[i][1] && B[j][2] === B[i][2];) j++; const l = XT(T(B[i][0])), r = j < B.length ? XT(T(B[j][0])) : R; x.fillRect(l, Y(B[i][2]), Math.ceil(r - l), Y(B[i][1]) - Y(B[i][2])); } }
  if (bars) { const w = (R - L) / p.length; p.forEach((q, i) => { x.fillStyle = i === p.length - 1 ? color : 'rgba(160,172,205,.42)'; const t = Math.min(Y(q[1]), Y(0)), h = Math.max(3, Math.abs(Y(q[1]) - Y(0))); x.beginPath(); x.roundRect(L + i * w + w * 0.14, t, w * 0.72, h, Math.min(8, w * 0.25)); x.fill(); }); }
  else { x.strokeStyle = color; x.lineWidth = 7; x.lineJoin = 'round'; x.beginPath(); p.forEach((q, i) => { const X = XT(T(q[0])), V = Y(q[1]); if (i) x.lineTo(X, V); else x.moveTo(X, V); }); x.stroke(); x.fillStyle = color; x.beginPath(); x.arc(XT(z), Y(p[p.length - 1][1]), 14, 0, 7); x.fill(); }
  if (mid != null) { x.strokeStyle = '#d3d7e4'; x.lineWidth = 3; x.setLineDash([12, 12]); x.beginPath(); x.moveTo(L, Y(mid)); x.lineTo(R, Y(mid)); x.stroke(); x.setLineDash([]); if (midName) { x.fillStyle = '#d3d7e4'; x.fillText(midName, L + 6, Y(mid) - 14); } }
  x.fillStyle = '#7f879e'; x.font = F(500, 30); x.fillText(day(p[0][0]), L, bot + 46); x.textAlign = 'right'; x.fillText(day(p[p.length - 1][0]), R, bot + 46);
  x.font = F(450, 28); x.fillText('Source: ' + source, R, H - 52); x.textAlign = 'left'; x.fillStyle = '#ffc145'; x.font = F(700, 36); x.fillText('justhodl.ai', P, H - 50);
  return c;
}
