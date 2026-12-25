// Today: the S&P 500, what is due next, the markets, the verdict on trades, his list, and how much risk there is.
import { useEffect, useMemo, useState } from 'preact/hooks';
import watch from 'desk/main/watch';
import { Icon, open, close, toast, Sec, Skel, Spark, page, Empty } from './lib/ui.jsx';
import { useDoc, docOrNull, useLoad } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { px, pct, tone, cap, low } from './lib/fmt.js';
import { MAP, SPX, canon, learn, lineOf, season, nameOf, shortOf, useLive } from './lib/market.js';
import { session } from './lib/session.js';
import { openChart } from './chart.jsx';
import { SearchSheet } from './search.jsx';
import { goTool, openPage } from './tools.jsx';
import { Line } from './hero.jsx';
import { NextUp } from './calendar.jsx';

const T = { good: 'up', bad: 'dn', warn: 'warnc' };
export const Lens = () => <button class="ib" aria-label="Search" onClick={() => open(() => <SearchSheet title="Any market, series or page" pages pick={(s, n) => openChart(s, n)} />, { key: 'search' })}><Icon n="search" /></button>;

const SPANS = ['1D', '1M', '6M', '1Y', '5Y', 'All'];
const dayOf = (t, o) => new Date(t * 1000).toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
// A New York hour on the chart, said in his own time (an hour behind).
const hourOf = (t) => new Date((t - 3600) * 1000).toLocaleTimeString('en-US', { timeZone: 'UTC', hour: 'numeric', minute: '2-digit' });
function Hero({ on, q }) {
  const [r, setR] = useStore('todaySpan', '1D'), [at, setAt] = useState(null), [again, retry] = useState(0), s = session();
  const [d, st] = useLoad(() => lineOf(SPX, r), [r, again, on && s.open ? Math.floor(Date.now() / 300000) : 0]), [was, keep] = useState(null);
  useEffect(() => { if (d) keep({ d, r }); }, [d]);
  const show = d ? { d, r } : was, line = show && show.d, last = q ? q.px : line ? line.l[line.l.length - 1].v : null, v = at ? at.v : last, base = line && line.base, ch = r === '1D' && !at && q ? q.pct : line && v && show.r === r ? (v / base - 1) * 100 : null;
  const what = at ? (line.inside ? hourOf(at.t) : dayOf(at.t, { month: 'short', day: 'numeric', year: 'numeric' })) : { '1D': line && line.day ? (s.open ? 'today' : dayOf(line.day, { weekday: 'long' })) : '', '1M': 'past month', '6M': 'past 6 months', '1Y': 'past year', '5Y': 'past 5 years', All: line && line.l[0] ? 'since ' + dayOf(line.l[0].t, { year: 'numeric' }) : '' }[r];
  return <>
    <div class="hero"><button class="k" onClick={() => openChart(SPX)}>S&P 500 <Icon n="next" s={15} /></button><div class="v n">{v != null ? px(v) : <span class="dim">–</span>}</div><div class={'c n ' + tone(ch)}>{ch != null ? pct(ch) : ''} <span>{what}</span></div></div>
    {line ? <Line d={line} up={(ch == null ? line.l[line.l.length - 1].v - base : ch) >= 0} onAt={setAt} /> : st.err ? <button class="card pad" style="margin:14px var(--pad);width:calc(100% - 2*var(--pad))" onClick={() => retry(again + 1)}><b>The line did not come.</b> <span class="goldc">Try again</span></button> : <div style="padding:14px var(--pad) 0"><Skel h={176} /></div>}
    <div class="pills" role="tablist">{SPANS.map((k) => <button key={k} role="tab" aria-selected={r === k} class={r === k ? 'on' : ''} onClick={() => { buzz(); setAt(null); setR(k); }}>{k}</button>)}</div></>;
}
function Breadth() {
  const [d] = useDoc(MAP, { every: 300000, ttl: 240000 }); if (!d || !d.breadth) return null;
  const { advancers: a, decliners: b } = d.breadth, f = Math.max(0, d.tiles.length - a - b);
  return <button class="breadth" aria-label="Open the heat map" onClick={() => goTool('heat')}><div class="bar"><i style={{ flex: a, background: 'var(--up)' }} />{f ? <i style={{ flex: f, background: 'var(--s3)' }} /> : null}<i style={{ flex: b, background: 'var(--dn)' }} /></div><div class="t"><span class="up">{a} up</span><span class="dn">{b} down</span></div></button>;
}
const kept = new Map();
export function MiniBars({ sym, w = 74, h = 32 }) {
  const [v, set] = useState(kept.get(sym) || null);
  useEffect(() => { let on = true; if (!kept.has(sym)) season(sym).then((c) => { kept.set(sym, c); if (on) set(c); }, () => {}); else set(kept.get(sym)); return () => { on = false; }; }, [sym]);
  return v ? <Spark v={v} w={w} h={h} /> : <span style={{ width: w, height: h }} />;
}
const MARKETS = ['^IXIC', '^TNX', 'DX-Y.NYB', 'GC=F', 'CL=F', 'BTC-USD'];
const FIRST = [SPX, 'NVDA', 'AAPL', 'MSFT', 'AMZN'];
function Verdict() {
  const [d] = useDoc('data/best-trades.json'); if (!d) return <Skel h={96} />;
  const m = d.market || {}, wait = m.action === 'wait', p = d.picks || [];
  return <button class="card pad" style="width:100%;text-align:left;display:block" onClick={() => goTool('trades')}><div style="display:flex;align-items:center;gap:12px"><span class="big" style={{ color: wait ? 'var(--warn)' : 'var(--up)' }}>{wait ? 'Wait' : cap(m.action)}</span><Icon n="next" s={18} style="margin-left:auto;color:var(--dim)" /></div><p class="why" style="margin-top:10px">{wait ? `${m.wait_count} of ${m.of} market reads say hold cash for now.` : `${m.of - (m.wait_count || 0)} of ${m.of} market reads allow buying.`}{p.length ? ` ${wait ? 'First in line' : 'The list'}: ${p.slice(0, 3).map((x) => x.t).join(', ')}.` : ''}</p></button>;
}
export const BAND = { CALM: 'var(--up)', WATCH: 'var(--warn)', ELEVATED: '#ff8f45', STRESSED: 'var(--dn)', CRISIS: 'var(--dn)' };
export function Meters({ areas, most = 9 }) { return <div class="meter">{areas.slice(0, most).map((a) => <div key={a.name}><div class="l"><span>{a.name}</span><b class="n">{Math.round(a.pct)}</b></div><div class="g"><i style={{ width: a.pct + '%', background: BAND[a.band] || 'var(--dim)' }} /></div></div>)}</div>; }
function Risk() {
  const [c] = useDoc('data/crisis-score.json'), r = useMemo(() => (c ? watch.readings({ crisis: c }).find((x) => x.id === 'crisis') : null), [c]); if (!r) return <Skel h={190} />;
  const n = /(\d+)\/100/.exec(r.value), areas = [...(r.areas || [])].sort((a, b) => b.pct - a.pct);
  return <button class="card pad" style="width:100%;text-align:left;display:block" onClick={() => page('Risk', <Readings />, { key: 'risk' })}><div style="display:flex;align-items:flex-end;gap:10px"><span class="big n">{n ? n[1] : '–'}</span><span class="mut" style="padding-bottom:3px">of 100</span><b style={{ marginLeft: 'auto', color: BAND[r.state] || 'var(--tx)', fontWeight: 640, fontSize: 18 }}>{cap(low(r.state))}</b></div><Meters areas={areas} most={3} /></button>;
}
// Every reading, asked for only when this page is opened.
export function Readings() {
  const [reads, set] = useState(null), [done, end] = useState(false);
  useEffect(() => { let live = true; const ids = Object.keys(watch.WATCH_DOCS), docs = {}; Promise.all(ids.map(async (i) => { docs[i] = await docOrNull(watch.WATCH_DOCS[i], { ttl: 900000 }); if (live && docs[i]) set(watch.readings(docs)); })).then(() => live && end(true)); return () => { live = false; }; }, []);
  const c = reads && reads.find((r) => r.id === 'crisis');
  if (!reads) return done ? <Empty title="No answer right now"><p>Check your connection, then open this again.</p></Empty> : <div class="sec"><Skel h={86} n={6} /></div>;
  return <>{c && c.areas ? <div class="sec" style="padding-top:8px"><div class="card pad"><div style="display:flex;align-items:baseline;gap:10px"><b style="font-size:19px;font-weight:650">Crisis score</b><b style={{ marginLeft: 'auto', color: BAND[c.state], fontWeight: 640 }}>{cap(low(c.state))}</b></div><Meters areas={c.areas} /><p class="note" style="padding:16px 0 0">Each area against its own last ten years. The alarm line is 85.</p></div></div> : null}
    <Sec title="Other readings"><div class="card">{reads.filter((r) => r.id !== 'crisis').map((r) => { const [a, ...b] = r.value.split(' · '), t = (x) => cap(x.replace(/\b[A-Z]{4,}\b/g, (y) => low(y))); return <button class="row" key={r.id} onClick={() => page(r.title, <><div class="sec"><p class={'say ' + (T[r.tone] || '')}>{t(a)}{b.length ? '. ' + t(b.join(', ')) : ''}</p><p class="why" style="margin-top:16px">{r.detail}</p></div><div class="acts"><button class="btn line" onClick={() => openPage(r.href, r.title)}>Open the full page</button></div></>, { key: 'read' })}><div class="m"><b>{r.title}</b><small class="wrap"><span class={T[r.tone] || ''}>{t(a)}</span>{b.length ? ', ' + b.join(', ') : ''}</small></div><Icon n="next" s={16} style="color:var(--dim)" /></button>; })}</div></Sec></>;
}
export function TodayTab({ on }) {
  const [stars] = useStore('stars', []), mine = stars.length ? [...stars].sort((a, b) => (b === SPX) - (a === SPX)) : FIRST, live = useLive(on ? [SPX, ...MARKETS, ...mine] : []), s = session();
  return <>
    <div class="top"><h1>Today<small>{s.open ? <span class="live" style="margin-right:7px" /> : null}{s.text}</small></h1><Lens /></div>
    <Hero on={on} q={live.get(SPX)} />
    <Breadth />
    <Sec title="Next release" more="Calendar" on={() => window.__go('cal')}><NextUp on={on} /></Sec>
    <Sec title="Markets"><div class="mk">{MARKETS.map((m) => { const q = live.get(m); return <button key={m} onClick={() => openChart(m)}><span class="a"><b>{shortOf(m)}</b><MiniBars sym={m} w={54} h={26} /></span><span class="p n">{q ? px(q.px) + (m === '^TNX' ? '%' : '') : '–'}</span><span class={'q n ' + tone(q && (m === '^TNX' ? q.chg : q.pct))}>{!q ? ' ' : m === '^TNX' ? `${Math.abs(q.chg) < 0.005 ? '' : q.chg < 0 ? '−' : '+'}${Math.abs(q.chg).toFixed(2)} points` : pct(q.pct)}</span></button>; })}</div></Sec>
    <Sec title="Best trades"><Verdict /></Sec>
    <Sec title={stars.length ? 'Your list' : 'Leaders'} more="Add" on={() => open(() => <Add />, { key: 'search' })}><div class="card">{mine.map((m) => { const q = live.get(m); return <button class="row" key={m} onClick={() => openChart(m)}><div class="m"><b>{shortOf(m)}</b><small>{nameOf(m) === shortOf(m) ? 'The whole market' : nameOf(m) || LEAD[m] || ''}</small></div><MiniBars sym={m} /><div class="r n" style="min-width:82px"><b>{q ? px(q.px) : '–'}</b><small class={tone(q && q.pct)} style="font-weight:580">{q ? pct(q.pct) : ' '}</small></div></button>; })}</div></Sec>
    <Sec title="Risk"><Risk /></Sec>
    <div style="height:32px" /></>;
}
const LEAD = { NVDA: 'NVIDIA', AAPL: 'Apple', MSFT: 'Microsoft', AMZN: 'Amazon' };
function Add() { const [stars, set] = useStore('stars', []); return <SearchSheet title="Add to your list" pick={(s, n) => { add(s, n, stars, set); }} />; }
function add(s, n, stars, set) { const c = canon(s); learn(c, n); if (!stars.includes(c)) set([...stars, c]); close(); toast(`${shortOf(c)} is on your list`); }
