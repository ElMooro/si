// Money markets: what cash costs and earns tonight, who pays up, where the cash sits, and the signs that it runs short (Khalid, 2027-01-01).
import { useState } from 'preact/hooks';
import { Chips, Sec, Seg, Spark, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { pct, tone } from './lib/fmt.js';
import { Plot } from './lib/plot.jsx';
import { Spans, chartOf } from './bars.jsx';
import { SPX } from './lib/market.js';
import { moved, short, tiny } from './lib/fed.js';
import * as M from './lib/mmkt.js';

const Note = ({ children }) => <p class="note" style="padding:10px 4px 0">{children}</p>;
// One line since 1996, its level or its change on a year.
function Long({ id, h0 = 220 }) {
  const [h, s] = useDoc(M.line(id)), [k, set] = useState('level'), [w, setW] = useState('5Y'); if (!h) return <Wait s={s} h={h0} n={1} />;
  const end = new Date(h.t.reduce((a, b) => a + b, 0) * 864e5).toISOString().slice(0, 10), v = M.long(h, { year: k === 'year', from: M.since(w, end) });
  return <Sec title="The record"><div style="margin-bottom:10px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div><Spans of={M.SPANS.map((x) => x[0])} v={w} set={setW} />{v.length > 2 ? <div class="card pad" style="margin-top:12px"><Plot key={k + w} v={v} h={h0} months={w !== '1Y'} zero={k === 'year'} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={k === 'year' ? M.yearSay(h) : (x) => M.show(x, h.u)} words={h.n} /></div> : <Note>Not a year of readings yet.</Note>}<Note>{h.say} Source: {h.src}.</Note></Sec>;
}
const One = ({ t, now }) => <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{M.show(t.v, t.u)}</strong><span>{M.sub(t, now)}</span></div></div><Long id={t.id} /><div style="height:26px" /></>;
const openOne = (t, now) => { buzz(); page(M.SHORT[t.id] || t.n, <One t={t} now={now} />, { sub: M.SHORT[t.id] === t.n ? '' : t.n, key: 'mm' }); };
function Sign({ s }) {
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{M.show(s.v, s.u)}</strong><span>usual {M.show(s.usual, s.u)}, <b class={s.l ? 'dn' : 'up'}>{M.LEVEL[s.l].toLowerCase()}</b></span></div></div>
    <Sec title="In each crisis"><div class="card">{M.CRISIS.map(([k, n]) => { const t = M.TOLD[(s.crises || {})[k]] || M.TOLD.none; return <div class="row wr" key={k}><span class="m"><b>{n}</b></span><span class={'r ' + t[1]} style="font-weight:600">{t[0]}</span></div>; })}</div></Sec><Long id={'s_' + s.k} /><div style="height:26px" /></>;
}
const openSign = (s) => { buzz(); page(s.n, <Sign s={s} />, { key: 'mmsign' }); };

export function MoneyMarkets() {
  const [d, s] = useDoc(M.DOC), [fam, setFam] = useStore('mmFam', 0), [all, more] = useState(false), [words, tell] = useState(false), [hist, past] = useState(false); if (!d || !d.tiles) return <Wait s={s} h={76} n={7} />;
  const now = d.as_of, l = d.curve.lines[fam] || d.curve.lines[0], tr = M.terms(l), top = Math.max(...d.curve.lines.flatMap((x) => M.terms(x).map((t) => t.v))), sg = M.signs(d), lit = sg.filter((x) => x.l), f = d.funds, big = Math.max(...f.board.map((x) => Math.abs(x.w1 || 0)), 1), ab = M.abroad(d), bd = d.band && M.band(d.band), sp = M.spikes(d);
  return <>
    <div class="sec"><p class="say">{d.head}.</p></div>
    <Sec title="Rates and cash now"><div class="card"><button class="row lead" onClick={chartOf(SPX, 'S&P 500')}><span class="m"><b>S&P 500</b><small>{pct(d.sp.y1, 1)} on a year</small></span><Spark v={d.sp.spark} w={64} h={26} /><span class="r n" style="min-width:74px"><b class={tone(d.sp.p)}>{pct(d.sp.p, 1)}</b></span></button>
      {d.tiles.map((t) => <button class="row wr" key={t.id} onClick={() => openOne(t, now)}><span class="m"><b>{M.SHORT[t.id] || t.n}</b><small class="wrap">{M.sub(t, now)}</small></span><Spark v={t.spark} w={64} h={26} color="var(--blue)" /><span class="r n" style="min-width:74px"><b>{M.show(t.v, t.u)}</b></span></button>)}</div></Sec>
    {d.band ? <Sec title="Overnight cash in the Fed’s range"><div class="card pad"><div class="fband" aria-hidden="true"><i style={{ left: bd.from + '%', width: bd.to - bd.from + '%' }} />{bd.dots.map((x) => <u key={x.k} class={x.over ? 'over' : ''} style={{ left: x.at + '%' }} />)}</div><div class="ends"><span>{d.band.bot.toFixed(2)}% bottom</span><span>top {d.band.top.toFixed(2)}%</span></div></div><div class="card" style="margin-top:10px">{bd.dots.map((x) => <div class="row cl" key={x.k}><span class="m"><b>{x.n}</b></span><span class={'r n ' + (x.over ? 'dn' : '')} style="font-weight:600">{x.v.toFixed(2)}%</span></div>)}</div><Note>{short(d.band.d)}. A dot past the right end is cash that costs more than the Fed wants.</Note></Sec> : null}
    <Sec title="Warning signs"><p class="why" style="margin:-4px 0 12px">{d.lit} of {d.of} lit. Each is held against its own usual level.</p><div class="card">{(all ? sg : sg.slice(0, Math.max(4, lit.length))).map((x) => <button class="row wr" key={x.k} onClick={() => openSign(x)}><span class="m"><b>{x.n}</b><small class="wrap">{M.signSub(x)}</small><small class="wrap">{M.record(x)}</small></span><span class={'r ' + (x.l ? 'dn' : 'mut')} style="font-weight:600">{M.LEVEL[x.l]}</span></button>)}</div><div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); more(!all); }}>{all ? 'Show fewer' : `All ${sg.length} signs`}</button></div></Sec>
    <Sec title="Signs lit, month by month"><div class="card pad"><Plot v={M.months(d)} bars months h={170} hot={(x) => x[1] >= 4} color="var(--blue)" say={(v) => `${v} sign${v === 1 ? '' : 's'}`} words="Warning signs lit in each month since 1998" /></div><Note>The most on any day of the month. Red is four or more. {M.worst(d)}</Note></Sec>
    <Sec title="Newest spikes"><div class="card">{(hist ? sp : sp.slice(0, 4)).map((x) => <div class="row wr" key={x.d + x.n}><span class="m"><b>{x.n}</b><small class="wrap">{x.sub}</small></span><span class="r n"><b>{M.show(x.v, x.u)}</b></span></div>)}</div><div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); past(!hist); }}>{hist ? 'Show fewer' : `All ${sp.length}`}</button></div></Sec>
    <Sec title="What each maturity pays"><div style="margin:0 calc(-1*var(--pad)) 12px"><Chips of={d.curve.lines.map((x, i) => [i, x.n])} v={fam} set={setFam} /></div><div class="card">{tr.map((t) => <div class="row io" key={t.x}><span class="m"><b>{t.n}</b><small>{t.y == null ? '' : `${t.y < 0 ? '−' : '+'}${Math.abs(t.y).toFixed(2)} on a year`}</small></span><span class="r"><b class="n">{t.v.toFixed(2)}%</b><i class="two"><u style={{ left: 0, width: `${(100 * t.v) / top}%`, background: 'var(--blue)' }} /></i></span></div>)}</div><Note>A year, as of {short(d.curve.d.now)}. Paper is what banks and companies sell to borrow for days or weeks.</Note></Sec>
    <Sec title="Money funds, in and out"><div class="card">{f.board.map((x) => <div class="row io" key={x.id}><span class="m"><b>{x.name}</b><small>{[tiny(x.level), x.w4 == null ? '' : `${moved(x.w4)} in four weeks`].filter(Boolean).join(', ')}</small></span><span class="r"><b class={'n ' + tone(x.w1)}>{moved(x.w1)}</b><i class="two"><u style={{ left: 0, width: `${Math.max(2, (100 * Math.abs(x.w1 || 0)) / big)}%`, background: x.w1 < 0 ? 'var(--dn)' : 'var(--up)' }} /></i></span></div>)}</div><Note>The week to {short(f.week)}.</Note></Sec>
    <Sec title="What money funds hold"><div class="card">{f.hold.map((x) => <div class="row io" key={x[0]}><span class="m"><b>{x[0]}</b><small>{x[3] == null ? '' : `${moved(x[3])} on a year`}</small></span><span class="r"><b class="n">{tiny(x[1])}</b><i class="two"><u style={{ left: 0, width: `${Math.max(2, (100 * x[2]) / f.hold[0][2])}%`, background: 'var(--violet)' }} /></i></span></div>)}</div></Sec>
    <Sec title="Short money abroad"><div class="card">{ab.map((r) => <div class="row wr" key={r.a}><span class="m"><b>{r.n}</b><small class="wrap">{[r.policy == null ? '' : `Central bank ${M.show(r.policy, '%')}`, r.y == null ? '' : `${r.y < 0 ? '−' : '+'}${Math.abs(r.y).toFixed(2)} on a year`].filter(Boolean).join(', ')}</small></span><span class="r n"><b class={r.tight ? 'dn' : ''}>{M.show(r.v, '%')}</b><small>{r.what}</small></span></div>)}</div><Note>Red: three-month money stands far above the central bank’s rate, more than usual there.</Note></Sec>
    <Sec title="In words" more={words ? 'Fewer' : 'All'} on={() => { buzz(); tell(!words); }}><div class="card">{(words ? d.say : d.say.slice(-1)).map(([n, t]) => <div class="row wr" key={n}><span class="m"><b>{n}</b><small class="wrap" style="font-size:15px;margin-top:4px">{t}</small></span></div>)}</div></Sec>
    <div style="height:24px" /></>;
}
