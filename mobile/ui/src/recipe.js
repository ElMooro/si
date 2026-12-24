// A shared chart that travelled as a recipe, drawn here: same range, style, studies and drawings, with the figures up to
// the day it was posted. One at a time, out of sight, and kept while the app is open.
import { Chart } from './chartcore.js';
import { barsFor } from './lib/market.js';
import { back } from './chart.jsx';
import { draw } from './compose.jsx';

const kept = new Map();
let line = Promise.resolve();
const frame = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
async function make(p) {
  const h = p.how, bars = (await barsFor(p.sym, h.iv)).filter((b) => b.time * 1000 <= p.at);
  if (bars.length < 2) throw new Error('no figures');
  const box = document.createElement('div'), ink = document.createElement('canvas'), w = Math.min(430, window.innerWidth);
  box.style.cssText = `position:fixed;left:-2000px;top:0;width:${w}px;height:${Math.round(w * 0.92)}px`;
  document.body.append(box, ink); ink.style.display = 'none';
  const c = new Chart(box, ink);
  try {
    c.set({ bars, style: ['line', 'area'].includes(h.style) ? h.style : 'line', view: h.view, log: h.log, inds: h.inds, daily: true, span: h.r === 'All' ? 0 : back(h.r, bars[bars.length - 1].time) });
    c.setShapes(h.ink || []);
    await frame();
    const a = bars[bars.length - 1].close, b = bars[bars.length - 2].close;
    return draw({ shot: c.picture(), sym: p.sym, name: h.src, px: a, pct: p.sym.startsWith('feed:') && b > 0 && /^feed:(btc|eth|xrp|doge|ada|ltc|bch|link|xlm|etc)$/.test(p.sym) ? (a / b - 1) * 100 : null, r: h.r, view: h.view, source: '' }).toDataURL('image/webp', 0.86);
  } finally { c.gone(); box.remove(); ink.remove(); }
}
export function drawn(p) {
  if (!kept.has(p.id)) { const job = line.then(() => make(p)); line = job.catch(() => {}); kept.set(p.id, job); job.catch(() => kept.delete(p.id)); }
  return kept.get(p.id);
}
