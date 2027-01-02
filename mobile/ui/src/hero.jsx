// The big price line: drawn once, read with a finger. The page still scrolls under it up and down.
import { useEffect, useRef, useState } from 'preact/hooks';
import { Canvas } from './lib/ui.jsx';
import { buzz } from './lib/native.js';
import { slots } from './lib/session.js';

export function Line({ d, h = 190, onAt, up }) {
  const [i, setI] = useState(null), box = useRef(null), geo = useRef(null), grown = useRef(''), l = d.l, key = l.length + ':' + l[0].t;
  const col = up ? '47,219,147' : '255,96,118';
  const draw = (x, w, H) => {
    const v = l.map((p) => p.v), lo = Math.min(...v, d.base), hi = Math.max(...v, d.base), k = hi - lo || 1, at = slots(d), N = Math.max((d.whole || 0) - 1, at[at.length - 1]) || 1, X = (j) => 20 + at[j] / N * (w - 40), Y = (p) => 12 + (hi - p) / k * (H - 30);
    geo.current = { at, N }; let raf = 0; const t0 = performance.now(), fresh = grown.current !== key; grown.current = key;
    const paint = (now) => {
      const e = fresh ? 1 - Math.pow(1 - Math.min(1, (now - t0) / 650), 3) : 1; x.clearRect(0, 0, w, H);
      if (d.inside) { x.strokeStyle = 'rgba(167,174,194,.35)'; x.setLineDash([2, 5]); x.lineWidth = 1.5; x.beginPath(); x.moveTo(20, Y(d.base)); x.lineTo(w - 20, Y(d.base)); x.stroke(); x.setLineDash([]); }
      x.save(); x.beginPath(); x.rect(0, 0, 20 + (w - 20) * e, H); x.clip();
      const path = () => { x.beginPath(); l.forEach((p, j) => (j ? x.lineTo(X(j), Y(p.v)) : x.moveTo(X(j), Y(p.v)))); };
      path(); x.lineTo(X(l.length - 1), H); x.lineTo(20, H); x.closePath(); const g = x.createLinearGradient(0, 0, 0, H); g.addColorStop(0, `rgba(${col},.26)`); g.addColorStop(1, `rgba(${col},0)`); x.fillStyle = g; x.fill();
      path(); x.strokeStyle = `rgb(${col})`; x.lineWidth = 2.6; x.lineJoin = x.lineCap = 'round'; x.stroke(); x.restore();
      const m = i == null ? l.length - 1 : i;
      if (e === 1) { if (i != null) { x.strokeStyle = 'rgba(245,246,250,.4)'; x.lineWidth = 1.2; x.beginPath(); x.moveTo(X(m), 0); x.lineTo(X(m), H); x.stroke(); } x.fillStyle = '#0a0c13'; x.beginPath(); x.arc(X(m), Y(v[m]), 7, 0, 7); x.fill(); x.fillStyle = `rgb(${col})`; x.beginPath(); x.arc(X(m), Y(v[m]), 4.5, 0, 7); x.fill(); }
      if (e < 1) raf = requestAnimationFrame(paint);
    };
    paint(t0); return () => cancelAnimationFrame(raf);
  };
  useEffect(() => { if (onAt) onAt(i == null ? null : l[i]); }, [i]);
  useEffect(() => setI(null), [key]);
  const at = (e) => { if (!geo.current) return; const r = box.current.getBoundingClientRect(), want = (e.clientX - r.left - 20) / (r.width - 40) * geo.current.N, a = geo.current.at; let j = 0; while (j < a.length - 1 && Math.abs(a[j + 1] - want) <= Math.abs(a[j] - want)) j++; if (j !== i) { setI(j); if (i != null && j % 4 === 0) buzz(); } };
  return <div class="line" ref={box} onPointerDown={at} onPointerMove={(e) => i != null && at(e)} onPointerUp={() => setI(null)} onPointerCancel={() => setI(null)} onPointerLeave={() => setI(null)}><Canvas draw={draw} h={() => h} deps={[d, i, up]} /></div>;
}
