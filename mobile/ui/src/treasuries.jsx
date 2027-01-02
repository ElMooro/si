// US Treasuries (Khalid, 2027-01-01: "Also add us treasury auctions and us treasury yields to my app"): every yield, the curve against
// earlier days, the gaps and what is left after inflation, then the auctions. Figures: data/moves/yields.json and money.json, every evening;
// the 5-, 10- and 30-year also live while they trade.
import { useState } from 'preact/hooks';
import { Chips, Icon, Sec, Seg, Skel, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { set as keep, useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { cap } from './lib/fmt.js';
import { useLive } from './lib/market.js';
import { Plot } from './lib/plot.jsx';
import { Bar, Spans, chartOf } from './bars.jsx';
import { MONEY, MONEYDOC, nextSales } from './money.jsx';
import * as K from './lib/marks.js';
import * as Y from './lib/yields.js';

const PANES = [['yields', 'Yields'], ['auctions', 'Auctions']], LIVE = [['^FVX', '5-year'], ['^TNX', '10-year'], ['^TYX', '30-year']];
// What each maturity pays, today against an earlier day: even steps along the bottom, so the short end can be read too.
function Curve({ c, w }) {
  const n = c.k.length, old = c[w] || [], all = [...c.now, ...old].filter((v) => v != null), lo = Math.min(...all), hi = Math.max(...all), p = (hi - lo) * 0.14 || 0.1, X = (i) => 14 + i * (312 / (n - 1)), T = (v) => 12 + (hi + p - v) / (hi - lo + 2 * p) * 138;
  const path = (l) => { let s = ''; l.forEach((v, i) => { if (v != null) s += `${s ? 'L' : 'M'}${X(i).toFixed(1)} ${T(v).toFixed(1)}`; }); return s; }, mark = [0, c.k.indexOf('2Y'), c.k.indexOf('10Y'), n - 1];
  return <svg viewBox="0 0 340 176" style="display:block;width:100%" role="img" aria-label="The Treasury yield curve">{[0, 1, 2].map((i) => <line key={i} x1="0" x2="340" y1={14 + i * 67} y2={14 + i * 67} stroke="var(--line)" />)}<path d={path(old)} fill="none" stroke="var(--mut)" stroke-width="2" stroke-dasharray="4 5" /><path d={path(c.now)} fill="none" stroke="var(--gold)" stroke-width="2.6" stroke-linejoin="round" />{c.now.map((v, i) => <circle key={i} cx={X(i)} cy={T(v)} r="3.2" fill="var(--gold)" />)}{mark.map((i) => <text key={i} x={X(i) + (i && i < n - 1 ? 4 : 0)} y={T(c.now[i]) - 10} class="ax" text-anchor={i === 0 ? 'start' : i === n - 1 ? 'end' : 'end'} style="fill:var(--tx);font-size:12px">{c.now[i].toFixed(2)}</text>)}{c.k.map((k, i) => <text key={k} x={X(i)} y="171" class="ax" text-anchor="middle" style="fill:var(--mut);font-size:11.5px">{k}</text>)}</svg>;
}
/* ---------- one maturity, or one gap ---------- */
function One({ d, r }) {
  const [k, set] = useState('level'), [s, setS] = useState('long'), diff = d.gaps.includes(r), say = diff ? Y.gap : Y.rate, v = s === 'year' ? Y.daily(d, r.k) : Y.monthly(d.months[r.k], k === 'year'), yr = s === 'long' && k === 'year', sym = { '10Y': '^TNX', '5Y': '^FVX', '30Y': '^TYX' }[r.k] || (/^\d+[MY]$/.test(r.k) ? 'FRED:DGS' + (r.k.endsWith('M') ? r.k.slice(0, -1) + 'MO' : r.k.slice(0, -1)) : { '10Y2Y': 'FRED:T10Y2Y', '10Y3M': 'FRED:T10Y3M', E5: 'FRED:T5YIE', E10: 'FRED:T10YIE', R5: 'FRED:DFII5', R10: 'FRED:DFII10', R30: 'FRED:DFII30' }[r.k]);
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{say(r.v)}</strong><span><b class={'n ' + (diff ? '' : K.tone(r.ch[2]))} style="font-weight:600">{K.bp(r.ch[2])}</b> in a month, <b class={'n ' + (diff ? '' : K.tone(r.ch[5]))} style="font-weight:600">{K.bp(r.ch[5])}</b> in a year</span></div><p class="why" style="margin-top:12px">{Y.standing(r)}.{r.since ? ` ${r.v < 0 ? 'Below' : 'Above'} zero since ${K.month(r.since)}.` : ''}</p></div>
    <Sec title={yr ? 'Change on a year' : s === 'year' ? 'The last year' : `Since ${d.months[r.k][0].slice(0, 4)}`}><div style="margin-bottom:8px"><Seg of={[['long', 'Every month'], ['year', 'The last year']]} v={s} set={setS} /></div>{s === 'long' ? <div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div> : null}{v.length > 2 ? <div class="card pad"><Plot key={s + k} v={v} h={220} months={s === 'long'} mid={yr || diff ? 0 : undefined} color={yr ? 'var(--gold)' : 'var(--blue)'} say={yr ? (x) => Y.gap(x) : say} words={`${r.n}, ${yr ? 'change on a year' : 'level'}`} /></div> : <p class="note">Not enough readings yet.</p>}</Sec>
    <Sec title="Every span"><div class="card">{d.win.map((w, i) => (r.ch[i] == null ? null : <div class="row" key={w}><span class="m"><b>{cap(Y.SPAN[w])}</b></span><span class={'r n ' + (diff ? '' : K.tone(r.ch[i]))} style="font-weight:620">{K.bp(r.ch[i])}</span></div>))}<div class="row"><span class="m"><b>Lowest of the year</b><small>{K.dated(r.lo[1])}</small></span><span class="r n"><b>{say(r.lo[0])}</b></span></div><div class="row"><span class="m"><b>Highest of the year</b><small>{K.dated(r.hi[1])}</small></span><span class="r n"><b>{say(r.hi[0])}</b></span></div></div></Sec>
    {sym ? <div class="acts"><button class="btn gold" onClick={chartOf(sym, r.n)}><Icon n="chart" /> Open the chart</button></div> : null}<div style="height:26px" /></>;
}
const open = (d, r) => { buzz(); page(r.n, <One d={d} r={r} />, { sub: `US Treasury, ${K.dated(r.d)}`, key: 'yield' }); };
function Now() {
  const q = useLive(LIVE.map((x) => x[0])), l = LIVE.map(([s, n]) => [s, n, q.get(s)]); if (!l.every((x) => x[2])) return null;
  return <Sec title="Latest trade"><div class="now">{l.map(([s, n, x]) => <button key={s} onClick={chartOf(s, n + ' Treasury yield')}><span>{n}</span><b class="n">{x.px.toFixed(2)}%</b><small class={'n ' + K.tone(x.chg * 100)}>{K.bp(x.chg * 100)}</small></button>)}</div></Sec>;
}
function Yields() {
  const [d, s] = useDoc(Y.YIELDS), [span0, setSpan] = useStore('ySpan', '1M'), [w, setW] = useStore('yCurve', '1M'); if (!d) return <Wait s={s} h={170} n={4} />;
  const span = d.win.includes(span0) ? span0 : '1M', i = d.win.indexOf(span), max = K.full(d.rows.map((r) => r.ch[i])), line = (r, say) => <button class="row" key={r.k} onClick={() => open(d, r)}><span class="m"><b>{r.n}</b><small><span class={'n ' + (r.k[0] === 'R' ? K.tone(r.ch[2]) : '')}>{K.bp(r.ch[2])}</span> in a month{r.v < 0 && r.since ? `, below zero since ${K.month(r.since)}` : ''}</small></span><span class="r n"><b>{say(r.v)}</b></span></button>;
  return <><div class="sec" style="padding-top:18px"><p class="say">{Y.said(d)}</p></div><Now />
    <Sec title="The yield curve"><div class="card pad"><Curve c={d.curve} w={w} /></div><div style="margin-top:12px"><Seg of={[['1W', 'A week ago'], ['1M', 'A month ago'], ['1Y', 'A year ago']]} v={w} set={setW} /></div><p class="note" style="padding:10px 4px 0">Gold is {K.dated(d.curve.d)}, the dashes are {K.dated(d.curve['d' + w])}{d.curve['d' + w].slice(0, 4) !== d.curve.d.slice(0, 4) ? `, ${d.curve['d' + w].slice(0, 4)}` : ''}.</p></Sec>
    <Sec title="Every maturity"><div style="margin-bottom:10px"><Spans of={d.win} v={span} set={setSpan} /></div><div class="card">{d.rows.map((r) => <Bar key={r.k} n={r.n} sub={r.ch[i] == null ? '' : `${K.bp(r.ch[i])} ${Y.SPAN[span]}`} v={r.ch[i]} max={max} say={Y.rate(r.v)} t=" " flip go={() => open(d, r)} />)}</div><p class="note" style="padding:10px 4px 0">A bar to the right means the yield rose, so those bonds lost value. Tap one for its history since 1996.</p></Sec>
    <Sec title="Between maturities"><div class="card">{d.gaps.map((r) => line(r, Y.gap))}</div></Sec>
    {d.real.length ? <Sec title="After inflation"><div class="card">{[...d.real, ...d.hope].map((r) => line(r, Y.rate))}</div></Sec> : null}
    <p class="note" style="padding-top:12px">The Treasury’s own closing yields of {K.dated(d.d)}.</p></>;
}
function Auctions() { const [d, s] = useDoc(MONEYDOC), P = MONEY.auctions; return d ? <P d={d} /> : <Wait s={s} h={170} n={3} />; }
export function Treasuries() {
  const [k0, set] = useStore('tsyPane', 'yields'), k = PANES.some((x) => x[0] === k0) ? k0 : 'yields';
  return <><div style="padding-top:12px"><Chips of={PANES} v={k} set={set} gold /></div>{k === 'yields' ? <Yields /> : <Auctions />}</>;
}
/* ---------- on the first screen ---------- */
const go = (k) => () => { buzz(); keep('mktPane', 'tsy'); keep('tsyPane', k); window.__go('mkt'); };
export function TreasuryCard({ Box = Sec }) {
  const [d] = useDoc(Y.YIELDS), [m] = useDoc(MONEYDOC), nx = m && nextSales(m)[0], l = d && ['3M', '2Y', '5Y', '10Y', '30Y', '10Y2Y'].map((k) => Y.find(d, k)).filter(Boolean); if (d && l.length < 4) return null;
  return <Box title="US Treasuries" more="All yields" on={go('yields')}>{l ? <div class="now">{l.map((r) => <button key={r.k} onClick={() => open(d, r)}><span>{r.k === '10Y2Y' ? '10Y less 2Y' : r.n}</span><b class="n">{r.k === '10Y2Y' ? Y.gap(r.v) : Y.rate(r.v)}</b><small class={'n ' + (r.k === '10Y2Y' ? 'mut' : K.tone(r.ch[0]) || 'mut')}>{K.bp(r.ch[0])}</small></button>)}</div> : <Skel h={180} />}
    {nx ? <div class="card" style="margin-top:10px"><button class="row wr" onClick={go('auctions')}><span class="m"><b>Next auction: {nx.what}</b><small>{nx.when}</small></span><span class="r n">{nx.size ? <b>{nx.size}</b> : null}</span></button></div> : null}</Box>;
}
export const toAuctions = () => { keep('mktPane', 'tsy'); keep('tsyPane', 'auctions'); };
