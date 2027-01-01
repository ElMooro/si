// Maps: the most important heat maps, sized for a thumb (Khalid, 2026-12-31: "The most important heatmaps"). Six of them, one span
// for all, the S&P 500 always first. Figures: data/moves/maps.json, one small file made after each close from maps the system draws anyway.
import { useMemo, useRef, useState } from 'preact/hooks';
import { Pictures } from './pics.jsx';
import { Canvas, Chips, Icon, Sec, Wait, heat, open } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { big, pct, tone } from './lib/fmt.js';
import { SPX, closeName, learn, nameOf, useLive } from './lib/market.js';
import { useNames } from './lib/names.js';
import { openChart } from './chart.jsx';
import { openStock } from './stock.jsx';
import * as T from './lib/tree.js';
import * as M from './lib/maps.js';
import * as L from './lib/live.js';
import { useSession } from './movers.jsx';

const SPANS = ['1D', '1W', '1M', '3M', '6M', '1Y'];
const named = (t) => nameOf(t.sym) || t.name || t.sym;
const short = (t) => (/^[A-Z.]{1,6}$/.test(t.sym) ? t.sym : t.sym.replace(/-USD$/, ''));
// One market of a map: every span of it, and its chart.
function Card({ t, m, close }) {
  const [, again] = useState(0); if (!t.name && !nameOf(t.sym)) closeName(t.sym).then((n) => n && again((k) => k + 1));
  return <div style="padding:0 var(--pad) 6px"><p class="mut" style="margin:-8px 0 14px">{[named(t) === t.sym ? '' : short(t), typeof t.g === 'number' ? `heat ${t.g} of 100` : M.sector(t.g || ''), t.size ? big(t.size * 1e9, '$') : ''].filter(Boolean).join(', ')}</p>
    <div class="spans">{m.win.map((w) => <div key={w} style={{ background: heat(t.ch[w], M.full(m.id, w)) }}><small>{w}</small><b class="n">{pct(t.ch[w], 1)}</b></div>)}</div>
    {m.id === 'stocks' ? <button class="btn line" style="margin-top:16px" onClick={() => { close(); openStock(t.sym, named(t))(); }}><Icon n="read" /> Everything about it</button> : null}<button class="btn gold" style={{ marginTop: m.id === 'stocks' ? '10px' : '16px' }} onClick={() => { close(); learn(t.sym, named(t)); openChart(t.sym, named(t)); }}><Icon n="chart" /> Open the chart</button></div>;
}
export const openTile = (t, m) => { buzz(); open((x) => <Card t={t} m={m} {...x} />, { low: true, title: named(t), key: 'tile' }); };

/* ---------- stocks and coins: each as large as the company ---------- */
function Tree({ m, span, only, zoom, tall }) {
  const l = useMemo(() => M.tiles(m).filter((t) => t.size && (!only || t.g === only)).map((t) => ({ ...t, v: t.size })), [m, only]), geo = useRef(null), F = M.full(m.id, span);
  const draw = (x, w, h) => {
    x.clearRect(0, 0, w, h); x.textAlign = 'center'; x.textBaseline = 'middle';
    const secs = only || m.id !== 'stocks' ? [{ g: '', x: 0, y: 0, w, h, named: false, t: T.squarify(l, 0, 0, w, h) }] : T.sectors(l, w, h); geo.current = secs;
    for (const s of secs) {
      if (s.named) { x.fillStyle = '#c9cede'; x.font = '600 11.5px Geist'; x.textAlign = 'left'; let n = M.sector(s.g); while (n.length > 3 && x.measureText(n).width > s.w - 8) n = n.slice(0, -1); if (n !== M.sector(s.g)) n = n.slice(0, -1) + '…'; x.fillText(n, s.x + 4, s.y + 10); x.textAlign = 'center'; }
      for (const r of s.t) {
        const v = r.i.ch[span], X = r.x + 0.5, Y = r.y + 0.5, W = r.w - 1, H = r.h - 1; if (W < 0.6 || H < 0.6) continue;
        x.fillStyle = heat(v, F); x.beginPath(); x.roundRect(X, Y, W, H, Math.min(4, W / 6, H / 6)); x.fill();
        const n = short(r.i), size = Math.min(26, W / Math.max(2.6, n.length * 0.72), H * 0.44); if (size < 8) continue;
        const two = v != null && H > size * 2.5 && W > 30; x.fillStyle = '#fff'; x.font = `680 ${size}px Geist`; x.fillText(n, X + W / 2, Y + H / 2 - (two ? size * 0.42 : 0));
        if (two) { x.font = `520 ${Math.max(9, size * 0.6)}px Geist`; x.fillText(pct(v, 1), X + W / 2, Y + H / 2 + size * 0.62); }
      }
    }
  };
  // A stock too small for a fingertip opens its sector instead, where it is larger.
  const tap = (e) => { const b = e.currentTarget.getBoundingClientRect(), x = e.clientX - b.left, y = e.clientY - b.top, s = T.at(geo.current || [], x, y); if (!s) return; const r = T.at(s.t, x, y); if (s.g && (!r || r.w < 34 || r.h < 26)) { buzz(); zoom(s.g); } else if (r) openTile(r.i, m); };
  return <Canvas draw={draw} h={(w) => Math.round(Math.max(360, Math.min(tall, w * 1.62)))} deps={[l, span]} onClick={tap} role="img" aria-label={`Heat map of ${only || (m.id === 'stocks' ? 'the S&P 500' : 'the largest coins')}`} />;
}
/* ---------- everything else: one tile each, the same size ---------- */
export const Tile = ({ t, m, span, wide, tiny }) => <button class={'ht' + (wide ? ' wide' : '')} style={{ background: heat(t.ch[span], M.full(m.id, span)) }} onClick={() => openTile(t, m)}><span>{tiny && t.name === 'Communications' ? 'Comms' : named(t)}</span><b class="n">{t.ch[span] == null ? '–' : pct(t.ch[span], 1)}</b></button>;
function Grid({ m, span }) {
  const l = M.tiles(m), f = M.first(m), by = m.id === 'themes' ? [['', l]] : M.groups(l), sort = (a) => (m.id === 'assets' ? a : [...a].sort((x, y) => (y.ch[span] ?? -1e9) - (x.ch[span] ?? -1e9)));
  return <div style="padding:0 var(--pad)">{f ? <div class="heatg"><Tile t={f} m={m} span={span} wide /></div> : null}
    {by.map(([g, a]) => <div key={g}>{g ? <h3 class="hg">{g}</h3> : <div style="height:6px" />}<div class="heatg">{sort(a).map((t) => <Tile key={t.sym + t.name} t={t} m={m} span={span} />)}</div></div>)}</div>;
}
function Ends({ m, span }) {
  const b = M.best(M.tiles(m), span), row = (t) => <button class="row" key={t.sym} onClick={() => openTile(t, m)}><span class="m"><b>{named(t)}</b>{named(t) !== short(t) ? <small>{short(t)}</small> : null}</span><span class={'r n ' + tone(t.ch[span])} style="font-weight:620">{pct(t.ch[span], 1)}</span></button>;
  return <>{b.up.length ? <Sec title={`Furthest up ${M.SAID[span]}`}><div class="card">{b.up.map(row)}</div></Sec> : null}{b.down.length ? <Sec title={`Furthest down ${M.SAID[span]}`}><div class="card">{b.down.map(row)}</div></Sec> : null}</>;
}
export function MapsTab({ on }) {
  useNames();
  const [d, s] = useDoc(M.DOC, { every: on ? 1800000 : 0 }), [k, setK] = useStore('mapKind', 'stocks'), [span0, setSpan] = useStore('mapSpan', '1D'), [sec, setSec] = useState(''), box = useRef(null);
  const has = M.KINDS.filter(([x]) => !d || d.maps[x]), id = has.some(([x]) => x === k) ? k : (has[0] || [])[0], [l] = useSession(on), base = d && d.maps[id], own = base ? [SPX, ...(id === 'assets' ? base.t.map((r) => r[0]).filter((x) => /=X$|^DX-/.test(x)) : [])] : [SPX], q = useLive(on ? own : []), seen = own.map((x) => [x, (q.get(x) || {}).pct]), m = useMemo(() => L.fresh(base, l, Object.fromEntries(seen)), [base, l, seen.join()]), span = m && !m.win.includes(span0) ? '3M' : span0, tree = id === 'stocks' || id === 'crypto', c = m && M.how(M.tiles(m).filter((t) => !sec || t.g === sec), span);
  const pics = k === 'pics', chips = [...has, ['pics', 'Pictures']];
  const pick = (x) => { setK(x); setSec(''); const e = document.querySelector('.tab.on'); if (e) e.scrollTo({ top: 0 }); };
  return <><div class="top"><h1>Maps</h1>{m && m.now && m.now.live && span === '1D' && k !== 'pics' ? <span class="lv"><span class="live" /> Live</span> : null}</div><div style="padding:2px 0 12px"><Chips of={chips} v={pics ? k : id} set={pick} /></div>
    {pics ? <Pictures /> : <>
    <div class="pills tight">{(m ? m.win : SPANS).map((w) => <button key={w} class={w === span ? 'on' : ''} onClick={() => { buzz(); setSpan(w); }}>{w}</button>)}</div>
    {!m ? <Wait s={s} h={420} n={1} /> : <div ref={box}>
      <p class="count">{sec ? <button class="lnk" style="padding-left:0" onClick={() => { buzz(); setSec(''); }}><Icon n="back" s={17} style="vertical-align:-3px" /> All sectors</button> : null}<span><b class="up n">{c.up}</b> up, <b class="dn n">{c.down}</b> down {M.SAID[span]}</span></p>
      {tree ? <div style="padding:0 10px"><div><Tree m={m} span={span} only={sec} zoom={setSec} tall={Math.max(400, innerHeight - 352)} /></div></div> : <Grid m={m} span={span} />}
      <p class="note" style="padding-top:12px">{m.now && span === '1D' ? `${L.when(m.now)}. ` : M.close(m.d) ? `${m.id === 'crypto' ? 'Prices of' : 'Close of'} ${M.close(m.d)}. ` : ''}{sec ? `${M.sector(sec)}: ` : ''}{m.id === 'stocks' ? (sec ? 'tap a stock for more.' : 'Larger tiles are larger companies. Tap one, or a sector’s name to go into it.') : m.id === 'crypto' ? 'Larger tiles are larger coins. Coins pegged to a dollar are left out.' : m.id === 'themes' ? 'Each theme through its main fund.' : m.id === 'world' ? 'Each country’s main index in its own money.' : m.id === 'assets' ? 'Currencies are against the dollar.' : 'Each through the fund that follows it.'}</p>
      <Ends m={sec ? { ...m, t: m.t.filter((r) => r[2] === sec) } : m} span={span} /></div>}</>}
    <div style="height:32px" /></>;
}
