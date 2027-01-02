// Numbers: what the system says today and the figures that matter most, then repo and the Fed (fed.jsx) (Khalid,
// 2026-12-31: "most important metrics and data from my system"). Money in and out of funds and the Treasury auctions moved to the Markets screen on 2027-01-01.
import { useState } from 'preact/hooks';
import { Icon, Sec, Seg, Wait, Chips, Spark, page } from './lib/ui.jsx';
import { Alarm } from './alarm.jsx';
import { useDoc } from './lib/net.js';
import { buzz } from './lib/native.js';
import { Panes } from './lib/panes.jsx';
import { Plot } from './lib/plot.jsx';
import { openChart } from './chart.jsx';
import { SPX, learn } from './lib/market.js';
import { openPage } from './lib/go.js';
import { together } from './lib/views.js';
import { pct } from './lib/fmt.js';
import * as B from './lib/board.js';
import { MONEY, MONEYDOC } from './money.jsx';
import { Calls } from './calls.jsx';
import { Signs } from './signs.jsx';
import { MoneyMarkets } from './mmkt.jsx';
import { Buying, Holdings, Lending, Repo } from './fed.jsx';

const PANES = [['calls', 'Daily calls'], ['key', 'Key numbers'], ['signs', 'S&P 500 signs'], ['cash', 'Money markets'], ['repo', 'Repo and SOFR'], ['lend', 'Fed lending'], ['buy', 'Fed buying'], ['held', 'Fed holdings'], ['fed', 'Balance sheet']];
const hue = (t) => (t === 'up' ? 'var(--up)' : t === 'dn' ? 'var(--dn)' : 'var(--blue)');
// Where the reading stands among all of its own: left end the lowest ever, right end the highest.
const Place = ({ r }) => (r.rank == null ? null : <span class="plc" aria-hidden="true"><i style={{ left: `${Math.max(2, Math.min(98, r.rank))}%` }} /></span>);

/* ---------- one number, whole ---------- */
export const openNumber = (r) => { buzz(); page(r.n, <Number r={r} />, { sub: B.when(r), key: 'number' }); };
function Number({ r }) {
  const [h, s] = useDoc(B.LONG), [k, set] = useState('level'), v = h ? B.long(h.series[r.id], k === 'year', r) : null, y = B.year(r), t = B.tone(r.chg, r);
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{B.show(r.v, r)}{r.u && r.u.startsWith(' of') ? <small style="font-size:22px;color:var(--mut)">{r.u}</small> : null}</strong><span><b class={'n ' + t} style="font-weight:600">{B.moved(r.chg, r)}</b> {B.span(r)}{y ? <>, <b class={'n ' + B.tone(r.yr, r)} style="font-weight:600">{y}</b> on a year</> : null}</span></div><p class="why" style="margin-top:14px">{r.say}</p></div>
    <Sec title="Since the record began">{r.yk ? <div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div> : null}{v && v.length > 2 ? <div class="card pad"><Plot key={k} v={v} h={220} months zero={k === 'year'} mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={(x) => (k === 'year' ? (r.yk === 'pct' ? pct(x, 1) : B.moved(x, r)) : B.show(x, r))} words={`${r.n} since ${v[0][0].slice(0, 4)}`} /></div> : <Wait s={s} h={240} n={1} />}<p class="note" style="padding:10px 4px 0">One reading a month. Move a finger over the line.</p></Sec>
    {r.rank != null ? <Sec title="How unusual"><div class="card pad"><p class="say" style="font-size:18px">{B.place(r)}.</p><div style="margin-top:16px"><Place r={r} /></div><div class="ends"><span>Lowest</span><span>Highest</span></div></div></Sec> : null}
    {r.sym ? <div class="acts"><button class="btn gold" onClick={() => { learn(r.sym, r.n); openChart(r.sym, r.n); }}><Icon n="chart" /> Open the chart</button>{r.sym === SPX ? null : <button class="btn line" style="margin-top:10px" onClick={() => { buzz(); openPage(together([SPX, r.sym], 'max', true), 'Compare graphs'); }}><Icon n="vs" /> Beside the S&P 500</button>}</div> : null}<div style="height:26px" /></>;
}
export function NumRow({ r, all = [] }) {
  const y = B.year(r);
  return <button class="row nr" onClick={() => openNumber(r)}><span class="m"><b>{r.n}</b><small class="wrap">{B.late(r, all)}<span class={'n ' + B.tone(r.chg, r)}>{B.moved(r.chg, r)}</span> {B.span(r)}{y ? <>, <span class={'n ' + B.tone(r.yr, r)}>{y}</span> on a year</> : null}</small><Place r={r} /></span><span class="r"><strong class="n">{B.show(r.v, r)}{r.u && r.u.startsWith(' of') ? <small style="display:inline;font-size:13px">{r.u}</small> : null}</strong><Spark v={r.sp} w={74} h={26} color={hue(B.tone(r.sp[r.sp.length - 1] - r.sp[0], r))} /></span></button>;
}
export const NumTile = ({ r, name }) => <button class="nt" onClick={() => openNumber(r)}><span>{name || r.n}</span><b class="n">{B.show(r.v, r)}</b><small class={'n ' + (B.tone(r.chg, r) || 'mut')}>{B.moved(r.chg, r)}</small></button>;
function Key() {
  const [d, s] = useDoc(B.DOC), [g, set] = useState(''); if (!d) return <Wait s={s} h={76} n={7} />;
  const gs = d.groups.filter((x) => d.rows.some((r) => r.g === x));
  return <><div style="margin:12px 0 0"><Chips of={[['', 'All'], ...gs.map((x) => [x, x])]} v={g} set={set} /></div>{gs.filter((x) => !g || x === g).map((x) => <Sec key={x} title={x}><div class="card">{d.rows.filter((r) => r.g === x).map((r) => <NumRow key={r.id} r={r} all={d.rows} />)}</div></Sec>)}
    <p class="note" style="padding-top:18px">Green is good for stocks and the economy, red is bad, blue is neither. The dot shows where today stands between the lowest and the highest since the record began.</p></>;
}

const FED = { cash: () => <MoneyMarkets />, repo: () => <Repo />, lend: () => <Lending />, buy: () => <Buying />, held: () => <Holdings /> };
function Money({ k }) { const [d, s] = useDoc(MONEYDOC), P = MONEY[k]; return d ? <P d={d} /> : <Wait s={s} h={170} n={3} />; }
export function NumbersTab({ on }) {
  return <Panes title="Numbers" of={PANES} name="numPane">{(k) => (k === 'calls' ? <><div style="padding-top:10px"><Alarm on={on} /></div><Calls on={on} /></> : k === 'key' ? <Key /> : k === 'signs' ? <Signs /> : FED[k] ? FED[k]() : <Money k={k} />)}</Panes>;
}
