// Moves, the first screen: the S&P 500, the markets against their own usual day, and every rare move the system found
// (Khalid, 2026-12-25: "the app should be about displaying data and moves more than tools ... Unusual activity anywhere in
// the system"). The figures: live prices through the day, data/moves.json once a day after the close.
import { useEffect, useRef, useState } from 'preact/hooks';
import { Icon, Sec, Skel, Wait, page } from './lib/ui.jsx';
import { useDoc, useLoad } from './lib/net.js';
import { buzz } from './lib/native.js';
import { px, pct, tone, clock } from './lib/fmt.js';
import { SPX, learn, lineOf, nameOf, shortOf, useLive } from './lib/market.js';
import { session } from './lib/session.js';
import * as M from './lib/moves.js';
import { openChart } from './chart.jsx';
import { openPage } from './lib/go.js';
import { MinuteCard } from './minute.jsx';
import { Lens } from './search.jsx';
import { Line } from './hero.jsx';
import { Videos } from './videos.jsx';
import { Newer } from './newer.jsx';
import { signInFirst } from './you.jsx';
import { me, owns } from './lib/auth.js';
import { mineList, useNames } from './lib/names.js';

const DOC = 'data/moves.json';
const today = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Chicago' });
const hueOf = (m) => (m.tone > 0 ? 'var(--up)' : m.tone < 0 ? 'var(--dn)' : 'var(--blue)');
export const named = (m) => M.nameIn(m, m.sym && ['Stocks', 'Volume'].includes(m.grp) ? { [m.sym]: nameOf(m.sym) || m.sym } : {});

// The line that led there, its last stretch and where it stands now.
export function Trail({ v, h = 56, color, wide }) {
  const box = useRef(null), [w, setW] = useState(0), p = (v || []).filter((x) => x != null);
  useEffect(() => { const f = () => box.current && setW(box.current.clientWidth), ro = new ResizeObserver(f); f(); ro.observe(box.current); return () => ro.disconnect(); }, []);
  const lo = Math.min(...p), hi = Math.max(...p), k = hi - lo || 1, x = (i) => 2 + i / Math.max(1, p.length - 1) * (w - 9), y = (a) => h - 6 - (a - lo) / k * (h - 12), line = p.map((a, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)} ${y(a).toFixed(1)}`).join('');
  return <div ref={box} style={{ height: h }}>{w && p.length > 1 ? <svg width={w} height={h} style="display:block" aria-hidden="true">{wide ? <path d={`${line}L${x(p.length - 1)} ${h}L2 ${h}Z`} fill={color} opacity=".1" /> : null}<path d={line} fill="none" stroke="var(--dim)" stroke-width="1.6" stroke-linejoin="round" /><path d={`M${x(p.length - 2)} ${y(p[p.length - 2])}L${x(p.length - 1)} ${y(p[p.length - 1])}`} stroke={color} stroke-width="2.6" stroke-linecap="round" /><circle cx={x(p.length - 1)} cy={y(p[p.length - 1])} r="4" fill={color} /></svg> : null}</div>;
}
// How far a market went against the size of its own ordinary day: the inner band is an ordinary day, the ends are three of them.
function Usual({ z }) {
  const a = Math.min(3, Math.abs(z)) / 6 * 100, c = Math.abs(z) < 1 ? 'var(--dim)' : z > 0 ? 'var(--up)' : 'var(--dn)';
  return <span class="usual" aria-hidden="true"><i /><b style={{ left: z < 0 ? 50 - a + '%' : '50%', width: Math.max(a, 1) + '%', background: c }} /></span>;
}
// The main markets with their live prices, each beside its own ordinary day.
export function useMain(on, doc) { const live = useLive(on ? M.MAIN : []); return { live, band: doc ? M.watching(doc, live) : null }; }
// The S&P 500 first, as in every list of his: its price, and the line of the day under it.
function Head({ on, band, live }) {
  const s = session(), [d] = useLoad(() => lineOf(SPX, '1D'), [on && s.open ? Math.floor(Date.now() / 300000) : 0]), [kept, keep] = useState(null), q = live.get(SPX);
  useEffect(() => { if (d) keep(d); }, [d]);
  const line = d || kept, end = line && line.l && line.l.length ? line.l[line.l.length - 1].v : null, p = q ? q.px : end, c = q ? q.pct : end && line.base ? (end / line.base - 1) * 100 : null;
  return <><button class="hero" style="width:100%;text-align:left;display:block" onClick={() => openChart(SPX)}><span class="k">S&P 500 <Icon n="next" s={15} /></span><div class="v n">{p ? px(p) : '–'}</div><div class={'c n ' + tone(c)}>{c != null ? pct(c) : ''} <span>{s.open ? 'today' : 'last session'}</span></div></button>
    {line && line.l && line.l.length > 1 ? <Line d={line} h={112} up={(c || 0) >= 0} /> : <div style="height:112px" />}
    {band ? <p class="mood">{M.mood(M.against(band))}.</p> : null}</>;
}
function Against({ band }) {
  const [all, setAll] = useState(false), l = M.against(band); if (!band) return <div class="sec"><Skel h={260} /></div>; if (!l.length) return null;
  return <Sec title="Markets against a usual day" more={l.length > 6 ? (all ? 'Fewer' : `All ${l.length}`) : ''} on={() => { buzz(); setAll(!all); }}><div class="card">{(all ? l : l.slice(0, 6)).map((x) => <button class="row usl" key={x.id} onClick={() => { learn(x.sym, x.label); openChart(x.sym, x.label); }}><b>{x.label}</b><Usual z={x.z} /><span class={'n ' + tone(x.chg)}>{M.chgText(x)}</span></button>)}</div><p class="note" style="padding:10px 4px 0">The shaded middle is an ordinary day for that market. The ends are three times that.</p></Sec>;
}
export function MoveCard({ m }) {
  return <button class="card pad mvc" onClick={() => page(named(m), <Detail m={m} />, { sub: M.dayName(m.day, today()), key: 'move' })}>
    <span class="h"><b>{named(m)}</b><span class="tag">{M.first(m) ? (m.grp === 'Flows' ? 'First in 6 months' : 'Record') : `1 in ${M.odds(m)}`}</span></span>
    <span class="s"><strong class="n" style={{ color: hueOf(m) }}>{M.size(m)}</strong> <span>{M.what(m)}</span></span>
    <Trail v={m.spark} h={48} color={hueOf(m)} />
    <span class="w">{M.rare(m)}</span></button>;
}
function Bar({ label, med, up, on }) { const w = Math.min(100, Math.abs(med) / 6 * 100); return <div class="ab"><span>{label}</span><i><u style={{ width: Math.max(2, w) + '%', background: on ? (med >= 0 ? 'var(--up)' : 'var(--dn)') : 'var(--dim)' }} /></i><b class="n">{pct(med, 1)}</b><small class="n">{up}% up</small></div>; }
export function Detail({ m }) {
  const a = M.after(m), chart = m.sym && !m.sym.startsWith('auc:');
  return <>
    <div class="sec" style="padding-top:6px"><div class="big2"><strong class="n" style={{ color: hueOf(m) }}>{M.size(m)}</strong><span>{M.what(m)}</span></div><div style="padding-top:14px"><Trail v={m.spark} h={170} color={hueOf(m)} wide /></div><p class="note" style="padding:8px 0 0">{m.grp === 'Volume' ? 'Each day against its usual volume' : m.grp === 'Flows' ? 'Money in and out over each week, as a share of the fund' : m.grp === 'Releases' ? 'Each report against what was expected' : m.grp === 'Auctions' ? 'Each auction against the twelve before it' : `The last ${m.spark.length} ${M.unitOf(m)}`}</p></div>
    <Sec title="How rare"><div class="card pad"><p class="say" style="font-size:19px">{M.rare(m)}.</p><p class="why" style="margin-top:10px">{m.span === 'record' ? `Checked against ${m.n.toLocaleString('en-US')} ${M.unitOf(m)} going back to ${m.from}.` : M.first(m) ? `None of the ${m.n.toLocaleString('en-US')} ${M.unitOf(m)} on record, going back to ${m.from}, moved this much, this way.` : `About 1 in ${M.odds(m)} ${M.unitOf(m)} moved this much, this way. That rests on ${m.n.toLocaleString('en-US')} ${M.unitOf(m)} going back to ${m.from}.`}</p></div></Sec>
    <Sec title="The S&P 500 a month later"><div class="card pad">{a.few ? null : <div style="margin-bottom:14px"><Bar label="After moves like it" med={a.med} up={a.up} on /><Bar label="Any month" med={a.any} up={a.anyUp} /></div>}<p class="why">{a.text}</p></div></Sec>
    {chart ? <div class="acts"><button class="btn gold" onClick={() => { learn(m.sym, named(m)); openChart(m.sym, named(m)); }}><Icon n="chart" /> Open the chart</button></div> : null}
    <div style="height:30px" /></>;
}
// The rare moves of the last sessions, newest first and the rarest of each day on top. The first few, then the markets, then the rest.
const Days = ({ days }) => days.map(([day, l]) => <section class="sec dy" key={day}><h3>{M.dayName(day, today())}</h3>{l.map((m) => <MoveCard key={m.id + m.day} m={m} />)}</section>);
// His AI, right underneath the chart (Khalid, 2026-12-27: "Pur my ai icons right underneath the chart icon for easy access").
// The assistant itself answers only on his computer, so it has no button here.
const MINE = [['model', 'My AI model', '/ai-progress.html'], ['code', 'My coding AI', '/ai-progress.html#code']];
const Mine = () => <div class="myai">{MINE.map(([i, t, href]) => <button key={t} class="chip" onClick={() => { buzz(); openPage(href, t); }}><Icon n={i} style="width:20px;height:20px;color:var(--gold)" />{t}</button>)}</div>;
// His YouTube transcripts, right below his AI (Khalid, 2026-12-28: "Put the youtube transcript icon right below the ai icon"): paste a
// link, read and copy the text. They belong to his account alone, so nobody else who is signed in has the button.
export const openVideos = () => page('YouTube transcripts', <Videos />, { key: 'videos' });
const Tube = () => (me.value && !owns() ? null : <div class="myai yt"><button class="chip" onClick={() => { buzz(); if (me.value) openVideos(); else signInFirst(() => owns() && openVideos()); }}><Icon n="video" style="width:21px;height:21px;color:#ff5a3c" />YouTube transcripts</button></div>);
// His TradingView watchlists by color tag, the colors first (Khalid, 2026-12-27: "add a design for my tradingview watchlist just like GO
// Design also sort tradingview by color tag and that should be the first icons in there"). WL opens every list, a color its own list.
const FLAGS = { red: '242,54,69', blue: '71,122,255', green: '24,176,148', orange: '255,152,0', purple: '186,85,211', cyan: '0,188,212', pink: '255,92,150' };
function Lists({ on }) {
  const [d] = useDoc('data/watch-barometers/menu.json', { every: on ? 3600000 : 0 }), c = ((d && d.colors) || []).filter((x) => FLAGS[x[0]]);
  useNames(); const said = (k) => mineList('c:' + k) || k[0].toUpperCase() + k.slice(1);
  const go = (h, t) => { buzz(); openPage(h, t); };
  return <div class="wls"><button style="--qc:77,163,255" onClick={() => go('/barometers.html#wl', 'Your watchlists')}><b class="k">WL</b><span>All lists</span><em class="n">{d ? d.lists : ''}</em></button>
    {c.map(([k, id, n, say]) => <button key={k} style={`--qc:${FLAGS[k]}`} aria-label={`${k} color tag, ${n} tickers. ${say}`} onClick={() => go('/barometers.html#l=' + id, mineList('c:' + k) || k[0].toUpperCase() + k.slice(1) + ' list')}><svg viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" d="M5 5.5h14l-4 6.5 4 6.500H5z" /></svg><span>{said(k)}</span><em class="n">{n}</em></button>)}</div>;
}
export function MovesTab({ on, account }) {
  const [d, st] = useDoc(DOC, { every: on ? 900000 : 0 }), s = session(), { live, band } = useMain(on, d), days = M.byDay(d && d.moves);
  let n = 0, k = 0; while (k < days.length && n < 3) n += days[k++][1].length;
  return <>
    <div class="top"><h1>Moves<small>{s.open ? <span class="live" style="margin-right:7px" /> : null}{s.text}</small></h1><Lens />{account ? <button class="ib" aria-label="Account and settings" onClick={account}><Icon n="you" /></button> : null}</div>
    <Newer />
    <Head on={on} band={band} live={live} />
    <Mine />
    <Tube />
    <Lists on={on} />
    <div class="sec" style="padding-top:18px"><MinuteCard on={on} band={band} /></div>
    {!d ? <Wait s={st} h={150} n={2} /> : <><div class="sec" style="padding-bottom:0"><div class="hd" style="margin-bottom:4px"><h2>Rare moves</h2></div><p class="why">{days.length ? `${d.watched.toLocaleString('en-US')} measures checked against their own past, after every close.` : `None of ${d.watched.toLocaleString('en-US')} measures moved in a rare way in the last ten sessions.`}</p></div><Days days={days.slice(0, k)} /></>}
    <Against band={band} />
    {d && days.length > k ? <><div class="sec" style="padding-bottom:0"><div class="hd" style="margin-bottom:0"><h2>Earlier</h2></div></div><Days days={days.slice(k)} /></> : null}
    {d ? <p class="note" style="padding:22px var(--pad) 0">Last checked {clock(Date.parse(d.generated_at))} Central.</p> : null}
    <div style="height:32px" /></>;
}
