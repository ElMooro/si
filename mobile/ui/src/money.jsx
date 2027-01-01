// Treasury auctions (under Treasuries on the Markets screen, treasuries.jsx), the repo market and the Fed (numbers.jsx). Figures: data/moves/money.json, worked out
// after each close by aws/lambdas/justhodl-moves (Treasury, the New York Fed and FRED; official figures, all of them free to show).
import { useState } from 'preact/hooks';
import { Sec, Seg, Chips, page } from './lib/ui.jsx';
import { buzz } from './lib/native.js';
import { useStore } from './lib/store.js';
import { Plot } from './lib/plot.jsx';
import { dayName } from './lib/moves.js';
import { posts } from './lib/posts.js';
import { postIt } from './share.jsx';
import * as Y from './lib/yields.js';
import { auctionWord, billions, lastWeek, repoWord } from './lib/cash.js';

const DOC = 'data/moves/money.json';
// Every chart here rests on official figures, so each can go out as a picture.
const send = (d, id) => { const p = posts(d).find((x) => x.id === id); return p ? { more: 'Post', on: () => { buzz(); postIt(p); } } : {}; };
const today = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Chicago' });
const ahead = (d) => { const n = Math.round((Date.parse(d) - Date.parse(today())) / 864e5); return n === 0 ? 'Today' : n === 1 ? 'Tomorrow' : new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', weekday: 'long', month: 'short', day: 'numeric' }); };
const tl = (t) => t.replace(/-([WYD])/, (m) => m.toLowerCase());        // "10-Year" in the source, "10-year" on the screen
const kind = (t) => (/Week|Day/.test(t) ? 'bill' : /^(20|30)-/.test(t) ? 'bond' : 'note');
const groups = (l, k) => { const m = new Map(); for (const x of l) { if (!m.has(x[k])) m.set(x[k], []); m.get(x[k]).push(x); } return [...m.entries()]; };
const rankHue = (r) => (r == null ? 'var(--dim)' : r >= 65 ? 'var(--up)' : r <= 25 ? 'var(--dn)' : 'var(--blue)');

function Sale({ a, go }) {
  return <button class="card pad sale" onClick={() => go(a)}><span class="h"><b>{tl(a.t)} {kind(a.t)}</b><span class="n">{billions(a.size)}</span></span>
    <span class="dm"><i style={{ width: (a.rank == null ? 50 : Math.max(3, a.rank)) + '%', background: rankHue(a.rank) }} /></span>
    <span class="w">{auctionWord(a)}</span>
    <span class="s n">{a.btc.toFixed(2)} bids per dollar sold, lately {a.btc0 == null ? '–' : a.btc0.toFixed(2)}{a.pd != null ? `. Dealers left with ${Math.round(a.pd)}%, lately ${Math.round(a.pd0)}%` : ''}</span></button>;
}
function SaleHistory({ d, a }) {
  const t = d.auctions.terms[a.t], usual = a.btc0;
  return <><div class="sec" style="padding-top:6px"><p class="say">{auctionWord(a)}.</p></div>
    {t ? <><Sec title="Bids for each dollar sold"><div class="card pad"><Plot v={t.d.map((x, i) => [x, t.btc[i]])} mid={usual} color="var(--blue)" say={(v) => v.toFixed(2)} words={`Bids per dollar sold at the last ${t.d.length} ${tl(a.t)} auctions`} /></div><p class="note" style="padding:10px 4px 0">The dashed line is the middle of the twelve sales before this one. Fewer bids mean the Treasury had to look harder for buyers.</p></Sec>
      <Sec title="Yield it paid"><div class="card pad"><Plot v={t.d.map((x, i) => [x, t.y[i]])} color="var(--gold)" say={(v) => v.toFixed(3) + '%'} words="The yield at each auction" /></div></Sec></> : <p class="note">This maturity is sold too rarely for a chart.</p>}
    <Sec title="Who took it"><div class="card pad"><div class="who"><i style={{ width: (a.pd || 0) + '%', background: 'var(--dn)' }} /><i style={{ width: (a.ind || 0) + '%', background: 'var(--up)' }} /><i style="flex:1;background:var(--s3)" /></div><p class="why" style="margin-top:12px">Dealers, who must bid: {Math.round(a.pd || 0)}%. Indirect bidders, foreign central banks among them: {Math.round(a.ind || 0)}%. Direct bidders: the rest.</p></div></Sec><div style="height:30px" /></>;
}
// The sales still to come, by day: what is sold, when, and how much where the Treasury has said so.
const name = (q) => `${tl(q.t)} ${q.kind === 'TIPS' ? 'inflation note' : q.kind === 'FRN' ? 'floating note' : kind(q.t)}`;
const coming = (d) => groups((d.auctions.next || []).filter((x) => x.d >= today() && !d.auctions.recent.some((r) => r.d === x.d && r.t === x.t)), 'd');
export const nextSales = (d) => coming(d).map(([day, x]) => ({ when: ahead(day), what: x.map(name).join(', '), size: x.some((q) => q.size) ? billions(x.reduce((s, q) => s + q.size, 0)) : '' }));
// Every maturity's sales by quarter since 1996, and against the year before.
function Long({ d }) {
  const T = Object.keys(d.auctions.terms).filter((t) => (d.auctions.terms[t].q || []).length > 12).sort((x, y) => (/Week/.test(y) - /Week/.test(x)) || parseInt(x, 10) - parseInt(y, 10)), [t0, setT] = useStore('term', '10-Year'), [m, setM] = useState('btc'), [k, set] = useState('level'), t = T.includes(t0) ? t0 : T[0]; if (!t) return null;
  const q = d.auctions.terms[t].q, v = Y.quarters(q, m, k === 'year');
  return <Sec title={`Since ${q[0][0].slice(0, 4)}`}><div style="margin:0 calc(-1*var(--pad)) 12px"><Chips of={T.map((x) => [x, tl(x)])} v={t} set={setT} /></div><div style="margin-bottom:8px"><Seg of={Y.WHAT} v={m} set={setM} /></div><div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div>{v.length > 2 ? <div class="card pad"><Plot key={t + m + k} v={v} h={210} months mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={(k === 'year' ? Y.QYEAR : Y.QSAY)[m]} words={`${tl(t)} auctions by quarter`} /></div> : <p class="note" style="padding:0 4px">The Treasury published this only later.</p>}<p class="note" style="padding:10px 4px 0">{m === 'btc' ? 'Bids for each dollar sold, the average of each quarter’s sales. More is stronger demand. Before March 2001 they are worked out from the Treasury’s totals.' : m === 'pd' ? 'What dealers, who must bid, were left with. Less is stronger demand.' : 'The yield the Treasury paid.'}</p></Sec>;
}
function Auctions({ d }) {
  const l = groups(d.auctions.recent, 'd'), nx = coming(d), go = (a) => page(`${tl(a.t)} ${kind(a.t)}`, <SaleHistory d={d} a={a} />, { sub: `Sold ${dayName(a.d, today()).toLowerCase() === 'today' ? 'today' : dayName(a.d, today())}, ${billions(a.size)}`, key: 'sale' }), [more, setMore] = useState(false), [all, setAll] = useState(false);
  return <>
    {nx.length ? <Sec title="Coming up"><div class="card">{nx.slice(0, all ? 30 : 5).map(([day, x]) => <div class="row" key={day}><div class="m"><b>{ahead(day)}</b><small class="wrap">{x.map(name).join(', ')}</small></div><div class="r n">{x.some((q) => q.size) ? <b>{billions(x.reduce((s, q) => s + q.size, 0))}</b> : <span class="mut">Size to come</span>}</div></div>)}</div>{nx.length > 5 && !all ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); setAll(true); }}>All {nx.length} days</button></div> : null}</Sec> : null}
    {l.slice(0, more ? 12 : 3).map(([day, x], i) => <section class="sec dy" key={day}><h3>{i === 0 ? 'Latest results, ' + dayName(day, today()).replace(/^(Today|Yesterday)$/, (w) => w.toLowerCase()) : dayName(day, today())}</h3>{x.map((a) => <Sale key={a.t} a={a} go={go} />)}</section>)}
    {l.length > 3 ? <div class="acts" style="padding-top:4px"><button class="btn line" onClick={() => { buzz(); setMore(!more); }}>{more ? 'Show fewer' : 'Earlier results'}</button></div> : null}
    <Long d={d} />
    {d.buybacks.length ? <Sec title="Treasury buying back its bonds" {...send(d, 'buybacks')}><div class="card pad"><Plot v={[...d.buybacks].reverse().map((b) => [b.d, b.bn])} bars color="var(--violet)" say={(v) => billions(v)} words="Bonds the Treasury bought back at each operation" /></div></Sec> : null}</>;
}
function Repo({ d }) {
  const r = d.repo, w = repoWord(r);
  return <>
    <div class="sec"><p class="say">{w.text}</p></div>
    <Sec title="Overnight repo rate" {...send(d, 'repo')}><div class="card pad"><Plot v={r.sofr} band={[r.low, r.high]} say={(v) => v.toFixed(2) + '%'} words="SOFR with the Fed's target range" /></div><p class="note" style="padding:10px 4px 0">SOFR, what it costs to borrow cash overnight against Treasuries. The shaded band is the Fed's target range. Above it, cash is short.</p></Sec>
    <Sec title="Borrowed each night"><div class="card pad"><Plot v={r.vol} color="var(--violet)" say={(v) => billions(v)} words="Overnight repo volume" /></div></Sec>
    <Sec title="Deliveries that failed" {...send(d, 'fails')}><div class="card pad"><Plot v={r.fails} color="var(--dn)" zero say={(v) => billions(v)} words="Treasuries dealers did not deliver on time" /></div><p class="note" style="padding:10px 4px 0">Treasuries that dealers did not hand over on time, week by week. Jumps mean a bond is hard to find.</p></Sec>
    <Sec title="Cash parked at the Fed" {...send(d, 'rrp')}><div class="card pad"><Plot v={r.rrp} color="var(--gold)" zero say={(v) => billions(v)} words="The Fed's reverse repo" /></div><p class="note" style="padding:10px 4px 0">The reverse repo facility. When it is empty, there is no spare cash left to draw on before bank reserves shrink.</p></Sec></>;
}
function Fed({ d }) {
  const f = d.fed, t = (v) => `$${v.toFixed(2)} trillion`;
  return <>
    <div class="sec"><p class="say">{lastWeek(f)}</p></div>
    <Sec title="Bought each week" {...send(d, 'buying')}><div class="card pad"><Plot v={f.weeks.map((x) => [x[0], x[1] || 0])} bars color="var(--up)" say={(v) => billions(v)} words="Treasuries the Fed bought each week" /></div></Sec>
    <Sec title="The Fed's balance sheet" {...send(d, 'assets')}><div class="card pad"><Plot v={f.assets} color="var(--blue)" say={t} zero words="Everything the Fed owns" /></div></Sec>
    <Sec title="Bank reserves" {...send(d, 'reserves')}><div class="card pad"><Plot v={f.reserves} color="var(--violet)" zero say={t} words="Cash banks hold at the Fed" /></div><p class="note" style="padding:10px 4px 0">Cash that banks keep at the Fed. Repo trouble in 2019 began when it had shrunk for two years.</p></Sec>
    <Sec title="The Treasury's cash" {...send(d, 'cash')}><div class="card pad"><Plot v={f.cash} color="var(--gold)" zero say={(v) => billions(v)} words="The Treasury's account at the Fed" /></div><p class="note" style="padding:10px 4px 0">When this account fills up it takes cash out of the markets. When it is spent the cash comes back.</p></Sec></>;
}
export const MONEY = { auctions: Auctions, repo: Repo, fed: Fed }, MONEYDOC = DOC;
