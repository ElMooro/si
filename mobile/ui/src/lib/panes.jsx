// A screen of several pages: their names in a row on top, a swipe turns to the one beside it.
import { useRef } from 'preact/hooks';
import { Chips } from './ui.jsx';
import { buzz } from './native.js';
import { useStore } from './store.js';

const top = () => { const e = document.querySelector('.tab.on'); if (e) e.scrollTo({ top: 0 }); };
export function Panes({ title, of, name, children }) {
  const [k0, set] = useStore(name, of[0][0]), k = of.some((p) => p[0] === k0) ? k0 : of[0][0], from = useRef(null);
  const to = (x) => { set(x); top(); }, turn = (n) => { const i = of.findIndex((p) => p[0] === k) + n; if (of[i]) { buzz(); to(of[i][0]); } };
  const down = (e) => { from.current = e.target.closest('.plt,.hs,.seg,.pills') ? null : [e.touches[0].clientX, e.touches[0].clientY]; };
  const up = (e) => { const f = from.current, t = e.changedTouches[0]; if (!f) return; const x = t.clientX - f[0], y = t.clientY - f[1]; if (Math.abs(x) > 64 && Math.abs(x) > 2 * Math.abs(y)) turn(x < 0 ? 1 : -1); };
  return <div onTouchStart={down} onTouchEnd={up} style="min-height:100%"><div class="top"><h1>{title}</h1></div><div style="padding:2px 0 0"><Chips of={of} v={k} set={to} /></div><div key={k}>{children(k)}</div><div style="height:32px" /></div>;
}
