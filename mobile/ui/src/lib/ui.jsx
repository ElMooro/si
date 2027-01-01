// Shared pieces of every screen.
import { useEffect, useRef, useState } from 'preact/hooks';
import { signal, useSignal } from './store.js';
import { buzz, on } from './native.js';

const I = {
  giant: '<path d="M4 4.500v15.500h16"/><path d="M7.500 7l4 4.500 2.500-2 5 6.500"/><path d="M19 12v4h-4"/>',
  cash: '<rect x="3" y="6.500" width="18" height="11" rx="2"/><circle cx="12" cy="12" r="2.500"/><path d="M6.500 12h.01M17.500 12h.01"/>',
  hot: '<path d="M12 3.5c.6 3.2 5.500 5 5.500 10.200a5.500 5.500 0 0 1-11 0c0-2.200 1.100-3.600 2.300-4.700.2 1.400.8 2.200 1.600 2.600C10.200 8.600 10.800 5.600 12 3.500z"/>',
  moves: '<path d="M3 12.5h4l2.5-7 4.5 13 2.5-6H21"/>', money: '<path d="M4 9.500L12 4.500l8 5M5.5 9.500h13M7 12.500v4.500M12 12.500v4.500M17 12.500v4.500M4.500 20h15"/>',
  num: '<path d="M4 17a8 8 0 1 1 16 0"/><path d="M12 17l4-5.500"/><circle cx="12" cy="17" r="1.300"/><path d="M4 20.500h16"/>',
  lend: '<circle cx="15.500" cy="7.500" r="4"/><path d="M15.500 5.800v3.400"/><path d="M3 14.500h3.500c1.500 0 2.500 1.300 4 1.300h3a1.400 1.400 0 0 1 0 2.800H10"/><path d="M14.800 17.300l4.400-2.300a1.500 1.500 0 0 1 1.500 2.600L14.500 21H3"/>',
  repo: '<path d="M4 9.500h14l-3.500-4M20 14.500H6l3.500 4"/>', bank: '<path d="M4 9.500L12 4.500l8 5z"/><path d="M6.500 12.500v4M11 12.500v4M4 20h9"/><path d="M18 13v7.500M14.800 17.300l3.200 3.200 3.200-3.200"/>',
  today: '<path d="M12 3v2M12 19v2M3 12h2M19 12h2M5.6 5.6l1.4 1.4M17 17l1.4 1.4M18.4 5.6L17 7M7 17l-1.4 1.4"/><circle cx="12" cy="12" r="4"/>',
  video: '<rect x="3" y="3.500" width="18" height="11.500" rx="3"/><path d="M10.200 6.600v5.300l4.600-2.650z"/><path d="M4 18.300h16M4 21h10.500"/>',
  model: '<rect x="6" y="6" width="12" height="12" rx="3"/><path d="M9.5 6V3M14.5 6V3M9.5 21v-3M14.5 21v-3M6 9.5H3M6 14.5H3M21 9.500h-3M21 14.500h-3"/><path d="M8.800 14l2.200-2.600 1.700 1.600 2.600-3.400"/>', code: '<rect x="3" y="4.500" width="18" height="15" rx="2.500"/><path d="M9.500 9.500L7 12l2.500 2.500M14.500 9.500L17 12l-2.500 2.500M12.800 8.800l-1.600 6.400"/>',
  chart: '<path d="M7 4v3M7 15v4M17 5v4M17 16v3"/><rect x="4.6" y="7" width="4.8" height="8" rx="1.2"/><rect x="14.6" y="9" width="4.8" height="7" rx="1.2"/>',
  floor: '<path d="M20 12.5a7.5 7 0 0 1-7.5 7H5l1.4-2.6A6.8 6.8 0 0 1 5 12.5a7.5 7 0 0 1 15 0z"/><path d="M9.2 14l2.2-2.6 1.8 1.7 2.6-3.2"/>',
  tools: '<rect x="4" y="4" width="6.5" height="6.5" rx="1.8"/><rect x="13.5" y="4" width="6.5" height="6.5" rx="1.8"/><rect x="4" y="13.5" width="6.5" height="6.5" rx="1.8"/><path d="M16.75 13.8v6M13.8 16.75h6"/>',
  you: '<circle cx="12" cy="8.5" r="4"/><path d="M4.5 20c1-3.7 4-5.5 7.5-5.5s6.5 1.8 7.5 5.5"/>',
  search: '<circle cx="11" cy="11" r="6.5"/><path d="M16 16l4.5 4.5"/>', back: '<path d="M14.5 5L8 12l6.5 7"/>', close: '<path d="M6 6l12 12M18 6L6 18"/>', next: '<path d="M9.5 5.500L16 12l-6.5 6.5"/>', down: '<path d="M6 9.500l6 6 6-6"/>',
  star: '<path d="M12 3.600l2.6 5.3 5.8.800-4.2 4.1 1 5.8-5.2-2.7-5.2 2.7 1-5.800L3.6 9.700l5.8-.800z"/>', bell: '<path d="M6 10a6 6 0 0 1 12 0c0 5 2 6 2 7H4c0-1 2-2 2-7z"/><path d="M10 20.500a2.2 2.2 0 0 0 4 0"/>',
  up: '<path d="M7.5 21H5a1.5 1.5 0 0 1-1.5-1.500v-8A1.5 1.5 0 0 1 5 10h2.500zM7.5 10l3.7-6.800A2.3 2.3 0 0 1 13.5 5.500V9h5a2 2 0 0 1 2 2.400l-1.5 7.800A2.3 2.3 0 0 1 16.7 21H7.5"/>',
  xpost: '<path d="M5 4.500l14 15M19 4.500l-14 15" stroke-width="2.600"/>', chat: '<path d="M20.5 12a8 7.5 0 0 1-8 7.500H4.500L6 16.800A7.2 7.2 0 0 1 4.5 12a8 7.5 0 0 1 16 0z"/>', share: '<path d="M12 15V4M8 7.500L12 3.500l4 4M5 12.500V19a1.5 1.5 0 0 0 1.5 1.500h11A1.5 1.5 0 0 0 19 19v-6.5"/>', send: '<path d="M12 19.500v-15M5.5 11L12 4.500l6.5 6.5"/>', dots: '<circle cx="5.5" cy="12" r=".6"/><circle cx="12" cy="12" r=".6"/><circle cx="18.5" cy="12" r=".6"/>',
  pen: '<path d="M4 20l1-4L16.5 4.500a2 2 0 0 1 3 3L8 19z"/><path d="M14.5 6.500l3 3"/>', ind: '<path d="M3.5 14c2.5 0 2.5-7 5-7s2.5 10 5 10 2.5-7 7-7"/>', style: '<path d="M4 17l5-6 4 3 7-8"/><path d="M4 21h16"/>', vs: '<path d="M4 16c4 0 5-9 9-9 3 0 4 2 7 2"/><path d="M4 9c4 0 6 8 10 8 2.5 0 4-1.5 6-1.5" stroke-dasharray="2.5 2.5"/>', read: '<path d="M12 4.500l1.8 4.7 4.7 1.8-4.7 1.800L12 17.500l-1.8-4.700L5.5 11l4.7-1.800z"/><path d="M18.5 16.500v4M16.5 18.500h4"/>', more: '<path d="M4 7h16M4 12h16M4 17h10"/>',
  line: '<path d="M5 19L19 5"/><circle cx="5" cy="19" r="1.6"/><circle cx="19" cy="5" r="1.6"/>', level: '<path d="M3.5 12h17"/><path d="M8 8.500V7M8 17v-1.5" opacity="0"/>', zone: '<rect x="4" y="7.5" width="16" height="9" rx="1"/>', fib: '<path d="M4 5h16M4 10h16M4 14h16M4 19h16"/>', free: '<path d="M4 17c3-9 5-9 6-5s2 5 4 1 3-6 6-7"/>', arrow: '<path d="M5 19L18.5 5.500M10.5 5.500h8v8"/>', text: '<path d="M5 6.500V5h14v1.500M12 5v14M9.5 19h5"/>', undo: '<path d="M8.5 5L4.5 9l4 4"/><path d="M4.5 9H14a5.5 5.5 0 0 1 0 11h-4"/>', bin: '<path d="M5 7h14M10 7V4.500h4V7M7 7l.8 12.500h8.400L17 7"/>', ok: '<path d="M5 12.500l4.5 4.500L19 7.5"/>',
  sort: '<path d="M8 4v15M4.500 15.500L8 19l3.500-3.500M16 20V5M12.500 8.500L16 5l3.500 3.500"/>', heat: '<rect x="3.5" y="3.5" width="9.5" height="10.5" rx="1.5"/><rect x="15.5" y="3.5" width="5" height="6" rx="1.2"/><rect x="15.5" y="12" width="5" height="8.5" rx="1.2"/><rect x="3.5" y="16.5" width="9.5" height="4" rx="1.2"/>', trophy: '<path d="M8 4h8v5a4 4 0 0 1-8 0zM8 5.500H4.500c0 3 1.5 4.5 3.7 4.700M16 5.500h3.500c0 3-1.5 4.5-3.7 4.700M12 13v4M8.5 20.500h7M10 17h4v3.5"/>', brain: '<path d="M12 5.500a3 3 0 0 0-5.5 1A3.2 3.2 0 0 0 4.5 12a3.3 3.3 0 0 0 2.3 5A3 3 0 0 0 12 18z"/><path d="M12 5.500a3 3 0 0 1 5.5 1 3.2 3.2 0 0 1 2 5.5 3.3 3.3 0 0 1-2.3 5A3 3 0 0 1 12 18z"/>', scale: '<path d="M12 4v16M7.5 20h9M5 7h14"/><path d="M5 7l-2.7 6a2.9 2.9 0 0 0 5.4 0zM19 7l-2.7 6a2.9 2.9 0 0 0 5.4 0z"/>', siren: '<path d="M6 17v-5a6 6 0 0 1 12 0v5M4 20.500h16M4.5 17h15"/><path d="M12 2.500V4M4 5l1.2 1M20 5l-1.2 1"/>', whale: '<path d="M3.5 13c0 4 3.5 6.5 8 6.5 5 0 8-3 8-7.5 0-2 1-3 1.5-4.5-2 0-3 .5-4 1.5-1-1-2-1.5-4-1.5 0 1.5.8 2.5 2.2 3C13 13 8 9 5.5 9.500c-1.3.3-2 1.7-2 3.500z"/><path d="M7.5 14h.01"/>', filter: '<path d="M4 5h16l-6.3 7.500V19l-3.4-2v-4.500z"/>', curve: '<path d="M4 4v16h16"/><path d="M7 16.500C9.5 10.5 13.5 8 20 7"/>', globe: '<circle cx="12" cy="12" r="8.5"/><path d="M3.5 12h17M12 3.500c5 5.5 5 11.5 0 17M12 3.500c-5 5.5-5 11.5 0 17"/>', cal: '<rect x="3.5" y="5" width="17" height="15.5" rx="2.5"/><path d="M3.5 10h17M8 3v4M16 3v4"/>', news: '<rect x="3.5" y="5" width="17" height="14.5" rx="2"/><path d="M7 9.500h6M7 13h10M7 16h10"/>', crown: '<path d="M4 18.500h16M4.5 15L3.5 7l5 3.500L12 5l3.5 5.5 5-3.5-1 8z"/>', target: '<circle cx="12" cy="12" r="8.5"/><circle cx="12" cy="12" r="4.5"/><circle cx="12" cy="12" r=".6"/>', gear: '<circle cx="12" cy="12" r="3"/><path d="M12 3.500v2.300M12 18.200v2.300M3.5 12h2.300M18.2 12h2.300M6 6l1.6 1.600M16.4 16.400L18 18M18 6l-1.6 1.600M7.6 16.400L6 18"/>', flag: '<path d="M5.5 21V4M5.5 4.500h11l-2 4 2 4h-11"/>', block: '<circle cx="12" cy="12" r="8.5"/><path d="M6 6l12 12"/>', turn: '<path d="M4 9V5.500A1.5 1.5 0 0 1 5.5 4H9M15 4h3.500A1.5 1.5 0 0 1 20 5.500V9M20 15v3.500a1.5 1.5 0 0 1-1.5 1.500H15M9 20H5.500A1.5 1.5 0 0 1 4 18.500V15"/>', plus: '<path d="M12 5v14M5 12h14"/>', out: '<path d="M14 4h6v6M20 4l-9 9M18 14v4.500a1.5 1.5 0 0 1-1.5 1.500h-11A1.5 1.5 0 0 1 4 18.500v-11A1.5 1.5 0 0 1 5.5 6H10"/>', google: '',
};
export const Icon = ({ n, s, ...p }) => <svg class="i" viewBox="0 0 24 24" style={s ? { width: s, height: s } : undefined} {...p} dangerouslySetInnerHTML={{ __html: I[n] || '' }} />;

/* ---------- pages and cards on top of the tabs; the phone's back button closes the newest first ---------- */
export const stack = signal([]);
let sid = 0;
export function open(render, { low = false, title = '', key = '', onClose } = {}) {
  if (key && stack.value.some((s) => s.key === key && !s.away)) return;
  const id = ++sid;
  stack.set((l) => [...l, { id, render, low, title, key, onClose }]);
  return id;
}
export function close(id) {
  const up = stack.value.filter((s) => !s.away), it = id ? stack.value.find((s) => s.id === id) : up[up.length - 1];
  if (!it) return false;
  stack.set((l) => l.filter((s) => s !== it));
  if (it.onClose) it.onClose();
  return true;
}
export const backs = [];     // screens that want the back button first (drawing mode, full-screen chart)
on('back', () => { if (stack.value.some((s) => !s.away)) { close(); return; } for (let i = backs.length - 1; i >= 0; i--) if (backs[i]()) return; window.__home && window.__home(); });

const HID = { visibility: 'hidden', pointerEvents: 'none', animation: 'none' };
export function Stack() {
  const list = useSignal(stack);
  return list.map((s) => (s.low
    ? <div key={s.id} style={s.away ? HID : undefined}><div class="dim-bg" onClick={() => close(s.id)} /><div class="low" role="dialog" aria-label={s.title}><div class="grab" />{s.title ? <h2>{s.title}</h2> : null}{s.render({ close: () => close(s.id) })}</div></div>
    : <div class="sheet" key={s.id} style={s.away ? HID : undefined} role="dialog" aria-label={s.title}>{s.render({ close: () => close(s.id) })}</div>));
}
export const Top = ({ title, right, sub }) => <div class="top"><button class="ib" aria-label="Back" onClick={() => close()}><Icon n="back" /></button><h1>{title}{sub ? <small class="mut" style="display:block;font-size:12.5px;font-weight:450;letter-spacing:0">{sub}</small> : null}</h1>{right}</div>;
export const page = (title, Body, o = {}) => open(() => <><Top title={title} sub={o.sub} right={o.right && o.right()} /><div class="scroll">{Body}</div></>, { title, key: o.key || title });

const say = signal(null);
let sayT = 0;
export function toast(text) { clearTimeout(sayT); say.set({ text, k: Date.now() }); sayT = setTimeout(() => say.set(null), 2600); }
export function Toast() { const t = useSignal(say); return t ? <div class="toast" role="status"><span key={t.k}>{t.text}</span></div> : null; }

export const Seg = ({ of, v, set }) => <div class="seg" role="tablist">{of.map(([k, l]) => <button key={k} role="tab" aria-selected={v === k} class={v === k ? 'on' : ''} onClick={() => { buzz(); set(k); }}>{l}</button>)}</div>;
export function Chips({ of, v, set, gold }) {
  const box = useRef(null);           // the chosen one is always in view, also when the list opens on a late one
  useEffect(() => { const b = box.current, el = b && b.querySelector('.on'); if (el) b.scrollTo({ left: Math.max(0, el.offsetLeft - b.offsetLeft - (b.clientWidth - el.offsetWidth) / 2) }); }, [v]);
  return <div class="hs" ref={box}>{of.map(([k, l]) => <button key={k} class={'chip' + (gold ? ' gold' : '') + (v === k ? ' on' : '')} onClick={() => { buzz(); set(k); }}>{l}</button>)}</div>;
}
export const Sec = ({ title, more, on: go, children, style }) => <section class="sec" style={style}><header><h2>{title}</h2>{more ? <button class="lnk" onClick={go}>{more}</button> : null}</header>{children}</section>;
export const Skel = ({ h = 64, n = 1 }) => Array.from({ length: n }, (_, i) => <div class="sk" key={i} style={{ height: h, margin: '0 0 8px' }} />);
export const Empty = ({ title, children }) => <div class="empty"><h3>{title}</h3><div>{children}</div></div>;
// What a screen shows while its document is not there: a placeholder first, then a plain sentence.
export const Wait = ({ s, h, n = 3 }) => (s && s.err && !s.busy ? <Empty title="No answer right now"><p>Check your connection.</p>{s.again ? <button class="btn line" style="margin-top:18px" onClick={s.again}>Try again</button> : null}</Empty> : <div class="sec"><Skel h={h || 64} n={n} /></div>);
export const Switch = ({ on: v, set, label }) => <button class={'sw' + (v ? ' on' : '')} role="switch" aria-checked={!!v} aria-label={label} onClick={() => { buzz(); set(!v); }} />;

const AV = ['#ffc145', '#7fd1ae', '#8fb7ff', '#f29b8b', '#c9a6ff', '#7ed3e6', '#f0a6cf', '#b8d67a'];
export const hue = (s) => AV[[...String(s || '?')].reduce((a, c) => (a * 31 + c.charCodeAt(0)) >>> 0, 7) % AV.length];
export const Avatar = ({ name, s = 36 }) => <span class="av" style={{ background: hue(name), width: s, height: s, fontSize: s * 0.42 }}>{String(name || '?').charAt(0).toUpperCase()}</span>;

export function Spark({ v, w = 88, h = 34, color, base }) {
  const p = (v || []).filter((x) => typeof x === 'number' && isFinite(x));
  if (p.length < 2) return null;
  const lo = Math.min(...p), hi = Math.max(...p), k = hi - lo || 1, c = color || (p[p.length - 1] >= p[0] ? 'var(--up)' : 'var(--dn)');
  const at = (x, i) => `${(i / (p.length - 1) * (w - 3) + 1.5).toFixed(1)},${(h - 3 - (x - lo) / k * (h - 6)).toFixed(1)}`;
  return <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`} style="display:block;flex:none" aria-hidden="true">{base ? <path d={`M0 ${h - 3 - (p[0] - lo) / k * (h - 6)}H${w}`} stroke="var(--line)" stroke-dasharray="2 3" /> : null}<polyline points={p.map(at).join(' ')} fill="none" stroke={c} stroke-width="1.7" stroke-linejoin="round" stroke-linecap="round" /></svg>;
}
// A canvas that knows its own size and the phone's pixel density.
export function Canvas({ draw, h, deps = [], style, ...p }) {
  const ref = useRef(null);
  const [w, setW] = useState(0);
  useEffect(() => { const el = ref.current, ro = new ResizeObserver(() => setW(el.parentElement.clientWidth)); ro.observe(el.parentElement); setW(el.parentElement.clientWidth); return () => ro.disconnect(); }, []);
  useEffect(() => {
    if (!w) return;
    const c = ref.current, d = window.devicePixelRatio || 1, H = typeof h === 'function' ? h(w) : h;
    c.width = Math.round(w * d); c.height = Math.round(H * d); c.style.width = w + 'px'; c.style.height = H + 'px';
    const x = c.getContext('2d'); x.scale(d, d);
    return draw(x, w, H, c);
  }, [w, ...deps]);
  return <canvas ref={ref} style={{ display: 'block', ...style }} {...p} />;
}
export const heat = (v, full = 3) => {
  if (v == null || !isFinite(v)) return '#1c2130';
  const k = Math.min(1, Math.abs(v) / full), a = Math.round(20 + k * 80) / 100, mix = (c) => `rgb(${c.map((x, i) => Math.round([30, 36, 52][i] + (x - [30, 36, 52][i]) * a)).join(',')})`;
  return mix(v >= 0 ? [18, 176, 108] : [226, 48, 78]);
};
