// Numbers: what the system says today and the figures that matter most, then auctions, repo, the Fed and money in and out of funds
// (Khalid, 2026-12-31: "most important metrics and data from my system"). A swipe turns the page.
import { useRef, useState } from 'preact/hooks';
import { Icon, Sec, Seg, Wait, Chips, Spark, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { buzz } from './lib/native.js';
import { useStore } from './lib/store.js';
import { Plot } from './lib/plot.jsx';
import { openChart } from './chart.jsx';
import { learn } from './lib/market.js';
import { pct } from './lib/fmt.js';
import { billions } from './lib/cash.js';
import * as B from './lib/board.js';
import { MONEY, MONEYDOC } from './money.jsx';
import { Calls } from './calls.jsx';

const PANES = [['calls', 'Daily calls'], ['key', 'Key numbers'], ['flows', 'Money in and out'], ['auctions', 'Auctions'], ['repo', 'Repo'], ['fed', 'The Fed']];
const hue = (t) => (t === 'up' ? 'var(--up)' : t === 'dn' ? 'var(--dn)' : 'var(--blue)');
// Where the reading stands among all of its own: left end the lowest ever, right end the highest.
const Place = ({ r }) => (r.rank == null ? null : <span class="plc" aria-hidden="true"><i style={{ left: `${Math.max(2, Math.min(98, r.rank))}%` }} /></span>);

/* ---------- one number, whole ---------- */
export const openNumber = (r) => { buzz(); page(r.n, <Number r={r} />, { sub: B.when(r), key: 'number' }); };
function Number({ r }) {
  const [h, s] = useDoc(B.LONG), [k, set] = useState('level'), v = h ? B.long(h.series[r.id], k === 'year', r) : null, y = B.year(r), t = B.tone(r.chg, r);
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{B.show(r.v, r)}{r.u && r.u.startsWith(' of') ? <small style="font-size:22px;color:var(--mut)">{r.u}</small> : null}</strong><span><b class={'n ' + t} style="font-weight:600">{B.moved(r.chg, r)}</b> {B.span(r)}{y ? <>, <b class={'n ' + B.tone(r.yr, r)} style="font-weight:600">{y}</b> on a year</> : null}</span></div><p class="why" style="margin-top:14px">{r.say}</p></div>
    <Sec title="Since the record began">{r.yk ? <div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div> : null}{v && v.length > 2 ? <div class="card pad"><Plot key={k} v={v} h={220} bars={false} zero={k === 'year'} mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={(x) => (k === 'year' ? (r.yk === 'pct' ? pct(x, 1) : B.moved(x, r)) : B.show(x, r))} words={`${r.n} since ${v[0][0].slice(0, 4)}`} /></div> : <Wait s={s} h={240} n={1} />}<p class="note" style="padding:10px 4px 0">One reading a month. Move a finger over the line.</p></Sec>
    {r.rank != null ? <Sec title="How unusual"><div class="card pad"><p class="say" style="font-size:18px">{B.place(r)}.</p><div style="margin-top:16px"><Place r={r} /></div><div class="ends"><span>Lowest</span><span>Highest</span></div></div></Sec> : null}
    {r.sym ? <div class="acts"><button class="btn gold" onClick={() => { learn(r.sym, r.n); openChart(r.sym, r.n); }}><Icon n="chart" /> Open the chart</button></div> : null}<div style="height:26px" /></>;
}
export function NumRow({ r }) {
  const y = B.year(r);
  return <button class="row nr" onClick={() => openNumber(r)}><span class="m"><b>{r.n}</b><small class="wrap"><span class={'n ' + B.tone(r.chg, r)}>{B.moved(r.chg, r)}</span> {B.span(r)}{y ? <>, <span class={'n ' + B.tone(r.yr, r)}>{y}</span> on a year</> : null}</small><Place r={r} /></span><span class="r"><strong class="n">{B.show(r.v, r)}{r.u && r.u.startsWith(' of') ? <small style="display:inline;font-size:13px">{r.u}</small> : null}</strong><Spark v={r.sp} w={74} h={26} color={hue(B.tone(r.sp[r.sp.length - 1] - r.sp[0], r))} /></span></button>;
}
export const NumTile = ({ r }) => <button class="nt" onClick={() => openNumber(r)}><span>{r.n.replace(/,.*| \(.*/, '')}</span><b class="n">{B.show(r.v, r)}</b><small class={'n ' + (B.tone(r.chg, r) || 'mut')}>{B.moved(r.chg, r)}</small></button>;
function Key() {
  const [d, s] = useDoc(B.DOC), [g, set] = useState(''); if (!d) return <Wait s={s} h={76} n={7} />;
  const gs = d.groups.filter((x) => d.rows.some((r) => r.g === x));
  return <><div style="margin:4px 0 0"><Chips of={[['', 'All'], ...gs.map((x) => [x, x])]} v={g} set={set} /></div>{gs.filter((x) => !g || x === g).map((x) => <Sec key={x} title={x}><div class="card">{d.rows.filter((r) => r.g === x).map((r) => <NumRow key={r.id} r={r} />)}</div></Sec>)}
    <p class="note" style="padding-top:18px">Green is good for stocks and the economy, red is bad, blue is neither. The dot shows where today stands between the lowest and the highest since the record began.</p></>;
}

/* ---------- money in and out ---------- */
const mil = (v) => (v == null ? '–' : `${v < 0 ? '−' : '+'}${billions(Math.abs(v) / 1000)}`);
const side = (v) => (v > 0 ? 'up' : v < 0 ? 'dn' : 'flat');
function Both({ l, max }) { return l.map(([n, v, sub, go]) => { const W = Math.max(1.5, Math.abs(v) / max * 50); return <button class="row io" key={n + sub} disabled={!go} onClick={go}><span class="m"><b>{n}</b>{sub ? <small>{sub}</small> : null}</span><span class="r"><b class={'n ' + side(v)}>{mil(v)}</b><i class="two"><u style={{ width: W + '%', left: v < 0 ? 50 - W + '%' : '50%', background: v < 0 ? 'var(--dn)' : 'var(--up)' }} /></i></span></button>; }); }
export function Flows() {
  const [m, s] = useDoc('data/moves/maps.json'), [f] = useDoc('data/money-fund-flows.json'), x = m && m.flows, b = f && f.board, [w, set] = useState('w1'); if (!x && !b) return <Wait s={s} h={120} n={3} />;
  const rows = b ? b.rows.filter((r) => r.id !== 'spx' && r[w] != null) : [], sp = b && b.rows.find((r) => r.id === 'spx'), ms = Math.max(1, ...rows.map((r) => Math.abs(r[w]) * 1000)), kinds = x ? x.kinds.filter((k) => k[2] > 40) : [], mk = Math.max(1, ...kinds.map((k) => Math.abs(k[1]))), funds = x ? [...x.in, ...x.out] : [], mf = Math.max(1, ...funds.map((k) => Math.abs(k[2])));
  const at = x && x.d, turn = at && ((+at.slice(5, 7) % 3 === 0 && +at.slice(8) >= 10) || (+at.slice(5, 7) % 3 === 1 && +at.slice(8) <= 9)), go = (k) => () => { learn(k[0], k[1]); openChart(k[0], k[1]); };
  return <>{x ? <><Sec title="Funds, last five sessions"><div class="card"><Both max={mk} l={kinds.map((k) => [k[0], k[1], `${billions(k[2])} in all`])} /></div>{turn ? <p class="note" style="padding:10px 4px 0">Around a quarter’s end the largest investors move tens of billions in and out of index funds within days. Much of it goes back.</p> : null}</Sec>
      <Sec title="Most money in"><div class="card"><Both max={mf} l={x.in.map((k) => [k[0], k[2], k[1], go(k)])} /></div></Sec><Sec title="Most money out"><div class="card"><Both max={mf} l={x.out.map((k) => [k[0], k[2], k[1], go(k)])} /></div></Sec></> : null}
    {b ? <Sec title="Money market funds"><div style="margin-bottom:12px"><Seg of={[['w1', 'A week'], ['w4', '4 weeks'], ['w13', '13 weeks'], ['m12', 'A year']]} v={w} set={set} /></div><div class="card">{sp && sp[w] != null ? <div class="row io"><span class="m"><b>S&P 500</b><small>For comparison</small></span><span class="r"><b class={'n ' + side(sp[w])}>{pct(sp[w], 1)}</b></span></div> : null}<Both max={ms} l={rows.map((r) => [r.name, r[w] * 1000, r.level ? `${billions(r.level)} in all` : ''])} /></div><p class="note" style="padding:10px 4px 0">Cash parked for the overnight rate. Weeks to {new Date(b.week + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', month: 'long', day: 'numeric' })}, the last one out.</p></Sec> : null}</>;
}
function Money({ k }) { const [d, s] = useDoc(MONEYDOC), P = MONEY[k]; return d ? <P d={d} /> : <Wait s={s} h={170} n={3} />; }
export function NumbersTab({ on }) {
  const [k0, set] = useStore('numPane', 'calls'), k = PANES.some((p) => p[0] === k0) ? k0 : 'calls', from = useRef(null), top = () => { const e = document.querySelector('.tab.on'); if (e) e.scrollTo({ top: 0 }); }, to = (x) => { set(x); top(); }, turn = (n) => { const i = PANES.findIndex((p) => p[0] === k) + n; if (PANES[i]) { buzz(); to(PANES[i][0]); } };
  const down = (e) => { from.current = e.target.closest('.plt,.hs,.seg') ? null : [e.touches[0].clientX, e.touches[0].clientY]; }, up = (e) => { const f = from.current, t = e.changedTouches[0]; if (!f) return; const x = t.clientX - f[0], y = t.clientY - f[1]; if (Math.abs(x) > 64 && Math.abs(x) > 2 * Math.abs(y)) turn(x < 0 ? 1 : -1); };
  return <div onTouchStart={down} onTouchEnd={up} style="min-height:100%"><div class="top"><h1>Numbers</h1></div><div style="padding:2px 0 0"><Chips of={PANES} v={k} set={to} /></div><div key={k}>{k === 'calls' ? <Calls on={on} /> : k === 'key' ? <Key /> : k === 'flows' ? <Flows /> : <Money k={k} />}</div><div style="height:32px" /></div>;
}
