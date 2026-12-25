// The Today tab: the S&P 500 as a ring of all its members, the markets, his list, what the system says, what is due.
import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import watch from 'desk/main/watch';
import { Icon, open, close, toast, Sec, Skel, Spark, Canvas, heat, page } from './lib/ui.jsx';
import { useDoc, docOrNull } from './lib/net.js';
import { useStore, useSignal } from './lib/store.js';
import { px, pct, tone, clock, cap, low } from './lib/fmt.js';
import { MAP, SPX, canon, learn, dailyBars, nameOf, shortOf, useLive } from './lib/market.js';
import { openChart } from './chart.jsx';
import { SearchSheet } from './search.jsx';
import { goTool, openPage } from './tools.jsx';
import { feedVersion, api } from './lib/floor.js';
import { me } from './lib/auth.js';

const TAPE = ['^IXIC', '^DJI', '^RUT', '^TNX', '^VIX', 'DX-Y.NYB', 'GC=F', 'CL=F', 'BTC-USD', 'ETH-USD'];
const T = { good: 'up', bad: 'dn', warn: 'warnc' };
// 500 bars around the S&P 500, sector by sector: outward and green when up, inward and red when down. They grow in once.
function Ring({ d, q }) {
  const w0 = Math.min(window.innerWidth, 430), seen = useRef(false), base = useMemo(() => { const by = new Map(); for (const t of d.tiles) { if (!by.has(t.s)) by.set(t.s, []); by.get(t.s).push(t); } return [...by.values()].sort((a, b) => b.reduce((x, y) => x + y.mc, 0) - a.reduce((x, y) => x + y.mc, 0)).map((l) => l.sort((a, b) => b.c - a.c)); }, [d]);
  const draw = (x, w, h) => {
    const n = d.tiles.length, gap = 0.035, R = w * 0.33, C = w / 2, span = Math.PI * 2 - gap * base.length; let raf = 0; const t0 = performance.now(), slow = seen.current ? 1 : 900;
    const paint = (t) => {
      const e = 1 - Math.pow(1 - Math.min(1, (t - t0) / slow), 3); x.clearRect(0, 0, w, h); let a = -Math.PI / 2 + gap / 2, i = 0;
      for (const s of base) { for (const m of s) { const A = a + span / n / 2, v = Math.max(-5, Math.min(5, m.c || 0)), k = Math.max(0, Math.min(1, e * 1.6 - i / n * 0.6)), L = (3 + Math.sqrt(Math.abs(v)) * w * 0.056) * k, r2 = v >= 0 ? R + L : R - L; x.strokeStyle = heat(v, 1.6); x.lineWidth = Math.max(1.3, R * span / n * 0.72); x.beginPath(); x.moveTo(C + Math.cos(A) * R, h / 2 + Math.sin(A) * R); x.lineTo(C + Math.cos(A) * r2, h / 2 + Math.sin(A) * r2); x.stroke(); a += span / n; i++; } a += gap; }
      if (e < 1) raf = requestAnimationFrame(paint); else seen.current = true;
    };
    raf = requestAnimationFrame(paint); return () => cancelAnimationFrame(raf);
  };
  const b = d.breadth || {}, spx = q || null;
  return <div class="ring" style={{ width: w0, height: w0 * 0.93 }}><Canvas draw={draw} h={() => w0 * 0.93} deps={[d]} />
    <button aria-label="Open the heat map" style="position:absolute;inset:0" onClick={() => goTool('heat')} />
    <button class="mid" style="pointer-events:auto" onClick={() => openChart(SPX)}><span class="k">S&P 500</span><span class="v n" style="display:block">{spx ? px(spx.px) : '–'}</span><span class={'c n ' + tone(spx ? spx.pct : b.mcap_weighted_chg)}>{pct(spx ? spx.pct : b.mcap_weighted_chg)}</span><span class="s" style="display:block"><span class="up">{b.advancers} up</span>  <span class="dn">{b.decliners} down</span></span></button></div>;
}
const kept = new Map();
export function MiniBars({ sym, w = 74 }) {
  const [v, set] = useState(kept.get(sym) || null);
  useEffect(() => { let on = true; if (!kept.has(sym)) dailyBars(sym).then((b) => { const c = b.slice(-60).map((x) => x.close); kept.set(sym, c); if (on) set(c); }, () => {}); else set(kept.get(sym)); return () => { on = false; }; }, [sym]);
  return v ? <Spark v={v} w={w} h={30} /> : <span style={{ width: w }} />;
}
function useWatch(on) {
  const [r, set] = useState(null);
  useEffect(() => { if (!on) return undefined; let live = true; const go = async () => { const ids = Object.keys(watch.WATCH_DOCS), docs = {}; await Promise.all(ids.map(async (i) => { docs[i] = await docOrNull(watch.WATCH_DOCS[i], { ttl: 900000 }); if (live && docs[i]) set(watch.readings(docs)); })); }; go(); const t = setInterval(go, 900000); return () => { live = false; clearInterval(t); }; }, [on]);
  return r;
}
export function TodayTab({ on }) {
  const [map] = useDoc(MAP, { every: 300000, ttl: 240000 }), [stars] = useStore('stars', []), live = useLive(on ? [SPX, ...TAPE, ...stars] : []), reads = useWatch(on);
  const [dec] = useDoc('data/decision-desk.json'), [cal] = useDoc('data/catalyst-calendar.json'), who = useSignal(me), v = useSignal(feedVersion), [top, setTop] = useState(null);
  useEffect(() => { if (!who || !on) return; api('feed', { sort: 'top', span: 'all', n: 3 }).then((r) => setTop(r.list), () => setTop(null)); }, [who && who.email, on, v]);
  const next = cal ? watch.upcoming(cal, Date.now()).slice(0, 4) : [], spx = live.get(SPX);
  return <>
    <div class="top"><span class="brand">JustHodl</span><button class="ib" aria-label="Search" onClick={() => open(() => <SearchSheet title="Any market, series or page" pages pick={(s, n) => openChart(s, n)} />, { key: 'search' })}><Icon n="search" /></button></div>
    {map ? <Ring d={map} q={spx} /> : <div style="padding:16px"><Skel h={Math.min(window.innerWidth, 430) * 0.85} n={1} /></div>}
    <div class="hs tape">{TAPE.map((s) => { const q = live.get(s); return <button key={s} onClick={() => openChart(s)}><small>{shortOf(s)}</small><span class="n">{q ? px(q.px) : '–'}</span><span class={'n c ' + tone(q && q.pct)}>{q ? pct(q.pct) : ' '}</span></button>; })}</div>
    {dec && dec.conclusion ? <Sec title="What your system says" more="All calls" on={() => goTool('decide')}><p class="say">{firstOf(dec.conclusion.text)}</p><div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:13px">{(dec.conclusion.favor || []).map((x) => <span class="tag up" key={x.id}>Favor {x.short}</span>)}{(dec.conclusion.avoid || []).map((x) => <span class="tag dn" key={x.id}>Less {x.short}</span>)}</div></Sec> : null}
    <Sec title="Your list" more={stars.length ? 'Add' : null} on={() => open(() => <Add />, { key: 'search' })}>{stars.length ? <div class="card">{[...stars].sort((a, b) => (b === SPX) - (a === SPX)).map((s) => { const q = live.get(s); return <button class="row" key={s} onClick={() => openChart(s)}><div class="m"><b>{shortOf(s)}</b><small>{nameOf(s)}</small></div><MiniBars sym={s} /><div class="r n" style="min-width:76px"><b style="font-size:15px">{q ? px(q.px) : '–'}</b><small class={tone(q && q.pct)}>{q ? pct(q.pct) : ' '}</small></div></button>; })}</div> : <button class="card row" onClick={() => open(() => <Add />, { key: 'search' })}><Icon n="star" class="i goldc" /><div class="m"><b>Add what you follow</b><small>Or tap the star on any chart</small></div><Icon n="plus" /></button>}</Sec>
    {top && top.length ? <Sec title="Top of the feed" more="Feed" on={() => window.__go('feed')}><div class="card">{top.map((p, i) => <button class="row" key={p.id} onClick={() => window.__go('feed')}><b class={'n ' + (i ? 'dim' : 'goldc')} style="width:16px">{i + 1}</b><div class="m"><b>{shortOf(p.sym)} <span class="mut" style="font-weight:450">{p.by.name}</span></b><small>{p.view || 'A chart'}</small></div><span class="tag gold"><Icon n="up" s={14} /> {p.up}</span></button>)}</div></Sec> : null}
    <Sec title="The big picture">{reads ? <div class="grid2">{reads.map((r) => { const n = /(\d+)\/100/.exec(r.value); const hot = r.tone === 'bad' && (r.id === 'crisis' || r.id === 'canary'), [a, ...b] = r.value.split(' · '); return <button class={'gauge' + (hot ? ' hot' : '')} key={r.id} onClick={() => page(r.title, <><div class="sec"><p class={'say ' + (T[r.tone] || '')}>{r.value}</p><p class="why" style="margin-top:14px">{r.detail}</p></div><div class="acts"><button class="btn line" onClick={() => openPage(r.href, r.title)}>Open the full page</button></div></>, { key: 'read' })}><b>{r.title}</b><strong class={T[r.tone] || ''}>{cap(a.replace(/\b[A-Z]{4,}\b/g, (x) => low(x)))}</strong>{n ? <div class="bar"><i style={{ width: n[1] + '%', background: r.tone === 'bad' ? 'var(--dn)' : r.tone === 'warn' ? 'var(--warn)' : 'var(--up)' }} /></div> : null}{b.length ? <small>{b.join(' · ')}</small> : null}</button>; })}</div> : <Skel h={86} n={4} />}</Sec>
    {next.length ? <Sec title="Coming up" more="Calendar" on={() => goTool('cal')}><div class="card">{next.map((x) => <button class="row" key={x.id} onClick={() => (x.chart ? openChart(x.chart, x.chartWhat && cap(x.chartWhat)) : goTool('cal'))}><div style="width:50px;flex:none;text-align:center"><b class="n" style="font-size:18px">{new Date(x.at).getDate()}</b><small>{new Date(x.at).toLocaleDateString('en-US', { month: 'short' })}</small></div><div class="m"><b>{x.title}</b><small>{clock(x.at)} · {x.subtitle}</small></div></button>)}</div></Sec> : null}
    <div style="height:26px" /></>;
}
const firstOf = (t) => { const p = String(t).split(/(?<=\.)\s+/); return p.slice(0, 2).join(' ').replace(/^([^:]+): /, '$1. '); };
function Add() { const [stars, set] = useStore('stars', []); return <SearchSheet title="Add to your list" pick={(s, n) => { add(s, n, stars, set); }} />; }
function add(s, n, stars, set) { const c = canon(s); learn(c, n); if (!stars.includes(c)) set([...stars, c]); close(); toast(`${shortOf(c)} is on your list`); }
