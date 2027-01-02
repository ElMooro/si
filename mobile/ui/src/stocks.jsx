// The figures people look up most (Khalid, 2027-01-01: "popular financial and macro and stocks and etfs data features"): every S&P 500
// stock and the large ETFs, ranked by any of them. Figures: data/moves/stocks.json and funds.json, once a day after the close.
import { useState } from 'preact/hooks';
import { Icon, Wait } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { big, pct, tone } from './lib/fmt.js';
import { sector } from './lib/maps.js';
import { Bar, Choice, Spans, chartOf } from './bars.jsx';
import { openStock } from './stock.jsx';
import { useSession } from './movers.jsx';
import * as L from './lib/live.js';
import * as K from './lib/marks.js';
import * as S from './lib/shares.js';

const Turn = ({ up, set, words }) => <button class="lnk turn" onClick={() => { buzz(); set(!up); }}><Icon n="sort" s={17} /> {words[up ? 0 : 1]}</button>;
const More = ({ n, of, set }) => (n < of ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); set(n + 60); }}>Show more</button></div> : null);

/* ---------- stocks ---------- */
export function Stocks({ on }) {
  const [d0, s] = useDoc(S.STOCKS), [lv] = useSession(on), rows = d0 && L.renew(d0.rows, 6 + d0.cols.indexOf('d'), lv, d0.d, 'stocks'), d = rows ? { ...d0, rows, whole: { ...d0.whole, d: lv.funds.SPY ?? null } } : d0, [k0, setK] = useStore('sMetric', 'd'), [g, setG] = useState(''), [up, setUp] = useState(true), [n, setN] = useState(40); if (!d) return <Wait s={s} h={64} n={9} />;
  const k = S.META[k0] ? k0 : 'd', M = S.META[k], i = 6 + d.cols.indexOf(k), span = S.SPAN.some((x) => x[0] === k), have = d.rows.filter((r) => r[i] != null && (!g || r[2] === g)), lead = M.low ? !up : up, l = [...have].sort((a, b) => (lead ? b[i] - a[i] : a[i] - b[i])), sp = S.index(d, k), max = K.full([...have.map((r) => r[i])]), two = M.two !== false;
  const line = (r) => { const go = openStock(r[0], r[1]); return two ? <Bar key={r[0]} n={r[1]} sub={`${r[0]}, ${sector(r[2])}`} v={r[i]} max={max} say={S.say(k, r[i])} t={S.hue(k, r[i])} go={go} /> : <button class="row wr" key={r[0]} onClick={go}><span class="m"><b>{r[1]}</b><small>{r[0]}, {sector(r[2])}</small></span><span class="r n"><b>{S.say(k, r[i])}</b></span></button>; };
  return <><div class="two1"><Choice label="Rank by" of={S.LIST.map((x) => [x, S.META[x].c || S.META[x].n])} v={span ? 'd' : k} set={(x) => { setK(x); setUp(true); setN(40); }} gold /><Choice label="Sector" of={[['', 'All sectors'], ...[...new Set(d.rows.map((r) => r[2]))].sort().map((x) => [x, sector(x)])]} v={g} set={(x) => { setG(x); setN(40); }} /></div>
    {span ? <div style="padding:10px 0 0"><Spans of={S.SPAN.map((x) => x[2])} v={S.SPAN.find((x) => x[0] === k)[2]} set={(w) => setK(S.SPAN.find((x) => x[2] === w)[0])} /></div> : null}
    <p class="count"><Turn up={up} set={setUp} words={M.low ? ['Lowest first', 'Highest first'] : ['Highest first', 'Lowest first']} /><span>{have.length} stocks</span></p>
    <div style="padding:0 var(--pad)"><div class="card">{two ? <Bar n="S&P 500" sub={sp.sub} v={sp.v} max={max} say={S.say(k, sp.v)} t={S.hue(k, sp.v)} lead /> : <div class="row lead"><span class="m"><b>S&P 500</b><small>{sp.sub}</small></span><span class="r n"><b>{S.say(k, sp.v)}</b></span></div>}{l.slice(0, n).map(line)}</div><More n={n} of={l.length} set={setN} /></div>
    <p class="note" style="padding-top:12px">{M.note || M.say || ''} {span ? (rows && k === 'd' ? `${L.when(lv)}.` : `Close of ${K.dated(d.d)}.`) : k === 'short' || k === 'days' ? `As of ${K.dated(d.short)}.` : `As of ${K.dated(d.f)}.`}</p></>;
}

/* ---------- ETFs ---------- */
const F = [['sz', 'Largest'], ['m', 'Returns'], ['f5', 'Money in and out']], W = ['1D', '1W', '1M', '3M', '6M', '1Y'];
export function Funds({ on }) {
  const [d0, s] = useDoc(S.FUNDS), [lv] = useSession(on), rows = d0 && L.renew(d0.rows, 5, lv, d0.d, 'funds'), d = rows ? { ...d0, rows } : d0, [by, setBy] = useStore('eBy', 'sz'), [w, setW] = useStore('eSpan', '1M'), [g, setG] = useState(''), [up, setUp] = useState(true), [n, setN] = useState(40); if (!d) return <Wait s={s} h={64} n={9} />;
  const wi = 5 + W.indexOf(w), i = by === 'sz' ? 4 : by === 'f5' ? 11 : wi, spy = d.rows.find((r) => r[0] === 'SPY'), rest = d.rows.filter((r) => r !== spy && (!g || r[2] === g) && r[i] != null), l = [...rest].sort((a, b) => (up ? b[i] - a[i] : a[i] - b[i])), max = K.full(rest.map((r) => r[by === 'f5' ? 11 : wi]));
  const kinds = [...new Set(d.rows.map((r) => r[2]))], KIND = { Equity: 'Stocks', 'Fixed Income': 'Bonds', Commodities: 'Commodities', Currency: 'Currency, crypto', 'Real Estate': 'Real estate', 'Multi Asset': 'Mixed' };
  const line = (r, lead) => (by === 'sz' ? <button class={'row wr' + (lead ? ' lead' : '')} key={r[0]} onClick={chartOf(r[0], r[1])}><span class="m"><b>{lead ? 'S&P 500' : r[1]}</b><small>{r[0]}, <span class={tone(r[wi])}>{pct(r[wi], 1)}</span> {K.SPAN[w]}</small></span><span class="r n"><b>{big(r[4] * 1e9, '$')}</b></span></button>
    : <Bar key={r[0]} n={lead ? 'S&P 500' : r[1]} sub={`${r[0]}, ${big(r[4] * 1e9, '$')}`} v={r[i]} max={max} say={by === 'f5' ? K.money(r[i]) : null} t={by === 'f5' ? (r[i] > 0 ? 'up' : r[i] < 0 ? 'dn' : 'flat') : null} go={chartOf(r[0], r[1])} lead={lead} />);
  return <><div class="two1"><Choice label="Rank by" of={F} v={by} set={(x) => { setBy(x); setUp(true); setN(40); }} gold /><Choice label="Kind of fund" of={[['', 'All funds'], ...kinds.map((x) => [x, KIND[x] || x])]} v={g} set={(x) => { setG(x); setN(40); }} /></div>
    {by === 'f5' ? null : <div style="padding:10px 0 0"><Spans of={W} v={w} set={setW} /></div>}
    <p class="count"><Turn up={up} set={setUp} words={by === 'f5' ? ['Most money in first', 'Most money out first'] : by === 'sz' ? ['Largest first', 'Smallest first'] : ['Best first', 'Worst first']} /><span>{rest.length + 1} funds</span></p>
    <div style="padding:0 var(--pad)"><div class="card">{line(spy, true)}{l.slice(0, n).map((r) => line(r, false))}</div><More n={n} of={l.length} set={setN} /></div>
    <p class="note" style="padding-top:12px">The {d.rows.length} largest ETFs{rows && w === '1D' && by !== 'f5' ? `. ${L.when(lv)}` : `, close of ${K.dated(d.d)}`}.{by === 'f5' ? ' Money put in less money taken out over the last five sessions. Vanguard and others that do not publish it daily are left out.' : ' Prices without dividends.'}</p></>;
}
