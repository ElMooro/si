// The world's economies side by side (Khalid, 2027-01-01: "popular financial and macro ... data features"): growth, inflation, what
// central banks charge, yields, jobs, the leading index and consumers, then orders, surprises and how investors feel. Figures:
// data/moves/economies.json, once a day.
import { useState } from 'preact/hooks';
import { Chips, Icon, Sec, Seg, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { cap, tone } from './lib/fmt.js';
import { Plot } from './lib/plot.jsx';
import { Globe } from './lib/globe.jsx';
import { Bar } from './bars.jsx';
import * as K from './lib/marks.js';
import * as S from './lib/shares.js';

const KEYS = Object.keys(S.LAND);
const Line = ({ n, sub, v, t }) => <div class="row wr"><span class="m"><b>{n}</b>{sub ? <small class="wrap">{sub}</small> : null}</span><span class={'r n ' + (t || '')} style="font-weight:620">{v}</span></div>;
function Economy({ r }) {
  const has = (k) => typeof r[k] === 'number';
  return <><div class="sec" style="padding-top:6px"><div class="card">
    {has('gdp') ? <Line n="Economic growth" sub={`On a year, ${S.quarter(r.gdq)}. A year before ${S.land('gdp', r.gdw)}`} v={S.land('gdp', r.gdp)} t={tone(r.gdp)} /> : null}
    {has('cpi') ? <Line n="Inflation" sub={`On a year, ${K.month(r.cpm)}. A year before ${S.land('cpi', r.cpw)}`} v={S.land('cpi', r.cpi)} /> : null}
    {has('un') ? <Line n="Unemployment" sub={has('und') ? (Math.abs(r.und) < 0.05 ? 'No change in three months' : `${r.und > 0 ? 'Up' : 'Down'} ${Math.abs(r.und).toFixed(1)} points in three months`) : ''} v={S.land('un', r.un)} /> : null}</div></div>
    {has('rate') || has('y10') ? <Sec title="Interest rates"><div class="card">{has('rate') ? <Line n={r.eur ? 'European Central Bank rate' : 'Central bank rate'} sub={r.move ? `Last ${r.move[1] > 0 ? 'raised' : 'cut'} by ${Math.abs(r.move[1] / 100).toFixed(2)} on ${K.dated(r.move[0])}, ${r.move[0].slice(0, 4)}` : ''} v={S.land('rate', r.rate)} /> : null}{has('real') ? <Line n="Left after inflation" sub={r.real < 0 ? 'Under zero: money is cheap' : ''} v={S.land('real', r.real)} /> : null}{has('y10') ? <Line n="10-year yield" sub={has('y10m') ? `${cap(K.bp(r.y10m))} on the month` : ''} v={S.land('y10', r.y10)} /> : null}</div></Sec> : null}
    {has('cli') || has('cons') || has('bus') ? <Sec title="Where it may be going"><div class="card">{has('cli') ? <Line n="Leading index" sub={`100 is its usual. ${r.cli > r.clp ? 'Rising' : r.cli < r.clp ? 'Falling' : 'Flat'} on the month`} v={S.land('cli', r.cli)} /> : null}{has('cons') ? <Line n="Consumer mood" sub="Months since 2001 that were gloomier" v={S.land('cons', r.cons)} /> : null}{has('bus') ? <Line n="Business mood" sub="Months since 2001 that were gloomier" v={S.land('cons', r.bus)} /> : null}</div></Sec> : null}
    {has('st') || has('fx') ? <Sec title="Its markets, on a year"><div class="card">{has('st') ? <Line n="Stocks" sub="In its own money" v={S.land('gdp', r.st)} t={tone(r.st)} /> : null}{has('fx') ? <Line n="Currency" sub="Against the dollar" v={S.land('gdp', r.fx)} t={tone(r.fx)} /> : null}</div></Sec> : null}<div style="height:26px" /></>;
}
const SIDE = [['US totals', 'US orders'], ['US surveys', 'US surveys'], ['Abroad', 'Abroad']];
function Orders({ l }) {
  const [g, set] = useState('US totals');
  return <Sec title="New orders, before they become sales"><div style="margin-bottom:12px"><Seg of={SIDE} v={g} set={set} /></div><div class="card">{l.filter((x) => x[1] === g).map((x) => { const pt = x[3] === 'pt' || (x[3] === 'ix' && x[4] < 60); return <Line key={x[0]} n={cap(x[0])} sub={`${K.month(x[2])}${pt ? `, ${Math.abs(x[5]) < 0.05 ? 'as a year before' : `${Math.abs(x[5]).toFixed(1)} points ${x[5] > 0 ? 'above' : 'under'} a year before`}` : ', on a year'}`} v={pt ? `${x[4] > 0 && x[3] === 'pt' ? '+' : x[4] < 0 ? '−' : ''}${Math.abs(x[4]).toFixed(1)}` : S.land('gdp', x[5])} t={pt ? '' : tone(x[5])} />; })}</div>
    <p class="note" style="padding:10px 4px 0">{g === 'US totals' ? 'Dollars ordered from factories against a year before.' : 'Survey readings: above zero more companies see orders rise than fall. China’s splits at 50.'}</p></Sec>;
}
function Mood({ m }) {
  const r = m.rows[m.rows.length - 1], v = m.rows.map((x) => [x[0], x[1] - x[2]]), u = m.usual[0] != null ? m.usual[0] - m.usual[1] : null;
  return <Sec title="How US private investors feel"><div class="card pad"><Plot v={v} h={170} mid={u} color="var(--gold)" say={(x) => `${x < 0 ? '−' : '+'}${Math.abs(x).toFixed(1)}`} words="Bulls less bears, each week" /></div><p class="note" style="padding:10px 4px 0">{r[1].toFixed(0)}% expect stocks to rise in six months, {r[2].toFixed(0)}% to fall, week of {K.dated(r[0])}. The line is the first less the second, the dashes its usual level. Extremes have often been wrong.</p></Sec>;
}
export function Economies() {
  const [d, s] = useDoc(S.ECON), [k0, setK] = useStore('lMetric', 'gdp'), [up, setUp] = useState(null); if (!d) return <Wait s={s} h={230} n={3} />;
  const k = S.LAND[k0] ? k0 : 'gdp', M = S.LAND[k], hi = up == null ? !M.low : up, us = d.rows.find((r) => r.n === 'United States'), l = d.rows.filter((r) => r !== us && typeof r[k] === 'number').sort((a, b) => (hi ? b[k] - a[k] : a[k] - b[k])), two = k === 'gdp' || k === 'real', max = Math.max(...l.map((r) => Math.abs(r[k])), 0.1), of = d.rows.filter((r) => typeof r[k] === 'number').map((r) => r[k]).sort((a, b) => a - b);
  const open = (r) => { buzz(); page(r.n, <Economy r={r} />, { key: 'economy' }); };
  const row = (r, lead) => (two ? <Bar key={r.n} n={r.n} sub={r.rec && k === 'gdp' ? 'Shrinking two quarters in a row' : ''} v={r[k]} max={max} say={S.land(k, r[k])} go={() => open(r)} lead={lead} /> : <button class={'row' + (lead ? ' lead' : '')} key={r.n} onClick={() => open(r)}><span class="m"><b>{r.n}</b>{S.beside(k, r) ? <small>{S.beside(k, r)}</small> : null}</span><span class="r n"><b>{S.land(k, r[k])}</b></span></button>);
  return <><div style="padding-top:12px"><Chips of={KEYS.map((x) => [x, S.LAND[x].c])} v={k} set={(x) => { setK(x); setUp(null); }} gold /></div>
    <div style="padding:12px 10px 0"><Globe rows={d.rows} color={(r) => S.shade(k, r[k], of)} words={`Map of the world, ${M.n}`} open={open} /></div>
    <p class="count"><button class="lnk turn" onClick={() => { buzz(); setUp(!hi); }}><Icon n="sort" s={17} /> {hi ? 'Highest first' : 'Lowest first'}</button><span>{l.length + 1} economies</span></p>
    <div style="padding:0 var(--pad)"><div class="card">{row(us, true)}{l.map((r) => row(r, false))}</div></div><p class="note" style="padding-top:12px">{M.say}. Each country’s newest figure; tap one for its date and the rest.</p>
    {d.lead ? <Sec title="Where the world economy is heading"><div class="card pad"><p class="say">The leading index is rising in {d.lead[0]} of {d.lead[1]} large economies.</p><p class="why" style="margin-top:8px">{K.month(d.lead[2])}, from the OECD. It tends to turn a few months before the economy does.</p></div></Sec> : null}
    {d.surprise && d.surprise.length ? <Sec title="Better or worse than expected"><div class="card">{d.surprise.slice(0, 12).map((x, i) => <Bar key={x[0]} n={x[0] === 'World (weighted by size)' ? 'World' : x[0]} sub={x[2] == null ? '' : `${S.land('real', x[2]).replace(/\.0%$/, '')} three months ago`} v={x[1]} max={60} say={S.land('real', x[1]).replace(/\.0%$/, '')} lead={i === 0} />)}</div><p class="note" style="padding:10px 4px 0">Economic releases against forecasts, from −100 to +100, as of {K.dated(d.surprise_d)}. Above zero, the news has been better than economists expected.</p></Sec> : null}
    {d.orders && d.orders.length ? <Orders l={d.orders} /> : null}{d.mood ? <Mood m={d.mood} /> : null}</>;
}
