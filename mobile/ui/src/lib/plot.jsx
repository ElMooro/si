// One chart for the Money screen: lines, a band or bars over dates (bars that `hot` names are red), read with a finger. Values are [["2026-12-24", 4.17], ...].
import { useEffect, useRef, useState } from 'preact/hooks';

const date = (d, long) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', month: 'short', ...(long ? { day: 'numeric', year: 'numeric' } : { year: 'numeric' }) });
const T = (d) => Date.parse(d + 'T12:00:00Z');
export function Plot({ v, h = 190, color = 'var(--blue)', bars, band, mid, say, zero, words, months, year, hot }) {
  const day = year ? (d) => d.slice(0, 4) : date;
  const box = useRef(null), [w, setW] = useState(0), [at, setAt] = useState(null), p = (v || []).filter((x) => x[1] != null);
  useEffect(() => { const f = () => box.current && setW(box.current.clientWidth), ro = new ResizeObserver(f); f(); ro.observe(box.current); return () => ro.disconnect(); }, []);
  if (p.length < 2) return <div ref={box} class="plt" style={{ height: h }} />;
  const B = band ? band[0].map((x, i) => [x[0], x[1], (band[1][i] || x)[1]]).filter((x) => T(x[0]) >= T(p[0][0]) - 5 * 864e5) : null;
  const all = [...p.map((x) => x[1]), ...(B ? B.flatMap((x) => [x[1], x[2]]) : []), ...(mid != null ? [mid] : [])], lo0 = Math.min(...all), hi0 = Math.max(...all), pad = (hi0 - lo0) * 0.07 || 1, lo = bars || zero ? Math.min(0, lo0) : lo0 - pad, hi = hi0 + (bars || zero ? pad * 0.6 : pad), H = h - 24, R = 4;
  const a = T(p[0][0]), z = T(p[p.length - 1][0]), n = p.length, bw = (w - R) / n, X = bars ? (i) => (i + 0.5) * bw : (i) => 1 + (T(p[i][0]) - a) / (z - a || 1) * (w - R - 2), XT = (t) => 1 + (Math.max(a, Math.min(z, t)) - a) / (z - a || 1) * (w - R - 2), Y = (x) => 4 + (hi - x) / (hi - lo || 1) * (H - 8);
  const i = at == null ? n - 1 : at, pick = (e) => { const r = box.current.getBoundingClientRect(), x = e.touches[0].clientX - r.left; let b = 0, m = 1e9; for (let k = 0; k < n; k++) { const g = Math.abs(X(k) - x); if (g < m) { m = g; b = k; } } setAt(b); };
  const line = p.map((x, k) => `${k ? 'L' : 'M'}${X(k).toFixed(1)} ${Y(x[1]).toFixed(1)}`).join('');
  const edge = B && B.map((x, k) => `${k ? `H${XT(T(x[0])).toFixed(1)}V` : `M${XT(T(x[0])).toFixed(1)} `}${Y(x[2]).toFixed(1)}`).join('') + `H${w - R}` + `V${Y(B[B.length - 1][1]).toFixed(1)}` + [...B].reverse().map((x, k, l) => `H${XT(T(x[0])).toFixed(1)}${l[k + 1] ? `V${Y(l[k + 1][1]).toFixed(1)}` : ''}`).join('') + 'Z';
  return <div class="plt" ref={box} onTouchStart={pick} onTouchMove={pick} onTouchEnd={() => setAt(null)} onTouchCancel={() => setAt(null)} role="img" aria-label={words || ''}>
    <div class="rd n"><b style={{ color: at == null ? undefined : color }}>{say(p[i][1])}</b><span>{day(p[i][0], !months)}</span></div>
    {w ? <svg width={w} height={h} style="display:block"><line x1="0" x2={w} y1={Y(bars || zero ? 0 : lo + pad)} y2={Y(bars || zero ? 0 : lo + pad)} stroke="var(--line)" />
      {edge ? <path d={edge} fill="var(--s3)" /> : null}{mid != null ? <line x1="0" x2={w} y1={Y(mid)} y2={Y(mid)} stroke="var(--mut)" stroke-dasharray="3 4" /> : null}
      {bars ? p.map((x, k) => <rect key={k} x={X(k) - bw * 0.36} width={Math.max(1.5, bw * 0.72)} y={Math.min(Y(x[1]), Y(0))} height={Math.max(1.5, Math.abs(Y(x[1]) - Y(0)))} rx={Math.min(3, bw * 0.3)} fill={hot && hot(x) ? 'var(--dn)' : k === i ? color : 'var(--s3)'} style={k === i || (hot && hot(x)) ? null : { filter: 'brightness(1.5)' }} />) : <><path d={line} fill="none" stroke={color} stroke-width="2" stroke-linejoin="round" /><circle cx={X(i)} cy={Y(p[i][1])} r="4.5" fill={color} />{at != null ? <line x1={X(i)} x2={X(i)} y1="4" y2={H} stroke="var(--mut)" stroke-width="1" /> : null}</>}
      <text x="0" y={h - 5} class="ax">{day(p[0][0])}</text><text x={w - R} y={h - 5} class="ax" text-anchor="end">{day(p[n - 1][0])}</text></svg> : null}</div>;
}
