// What moves most (Khalid, 2026-12-25: "displaying data and moves"): every US stock that trades enough, live while New York trades,
// the last session otherwise. The S&P 500 stands first.
import { Sec, Seg, Skel, Wait } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { pct, px, tone } from './lib/fmt.js';
import { nameOf, useLive, SPX } from './lib/market.js';
import { useNames } from './lib/names.js';
import { Bar, chartOf } from './bars.jsx';
import { openStock } from './stock.jsx';
import * as K from './lib/marks.js';
import * as L from './lib/live.js';

export const useSession = (on) => useDoc(L.LIVE, { every: on ? 240000 : 0, ttl: 120000 });
const named = (x) => nameOf(x.sym) || x.name;
// How many rise and how many fall, as one bar.
export function Breadth({ w, more }) {
  const all = w.up + w.down + w.flat || 1;
  return <div class="brd"><div class="bar" aria-hidden="true"><i style={{ flex: w.up / all, background: 'var(--up)' }} /><i style={{ flex: w.flat / all, background: 'var(--s3)' }} /><i style={{ flex: w.down / all, background: 'var(--dn)' }} /></div><div class="t"><span class="up n">{w.up.toLocaleString('en-US')} up</span><span class="dn n">{w.down.toLocaleString('en-US')} down</span></div>{more ? <p class="note" style="padding:6px 0 0">{w.high} at their highest close of a year, {w.low} at their lowest.</p> : null}</div>;
}
export function MoversCard({ on }) {
  const [d, s] = useSession(on), go = (k) => () => { buzz(); window.__open('mkt', { mktPane: 'movers', ...(k ? { mvList: k } : {}) }); }; useNames(); if (!d) return s.err ? null : <Sec title="Moving most"><Skel h={190} /></Sec>;
  const cell = (x) => <button key={x.sym} onClick={openStock(x.sym, named(x))}><span>{x.sym}</span><b class={'n ' + tone(x.ch)}>{pct(x.ch, 1)}</b><small class="mut">{named(x)}</small></button>, up = L.list(d, 'up').slice(0, 3), dn = L.list(d, 'down').slice(0, 3); if (!up.length && !dn.length) return null;
  return <Sec title={L.title(d)} more="All movers" on={go('')}><div class="now mv">{up.map(cell)}{dn.map(cell)}</div><Breadth w={d.wide} /></Sec>;
}
export function Movers({ on }) {
  const [d, s] = useSession(on), [k0, set] = useStore('mvList', 'up'), k = L.LISTS.some((x) => x[0] === k0) ? k0 : 'up', q = useLive(on ? [SPX] : []).get(SPX); useNames(); if (!d) return <Wait s={s} h={64} n={9} />;
  const l = L.list(d, k), sp = q ? q.pct : d.funds.SPY ?? null, max = K.full(l.map((x) => x.ch));
  return <><div style="padding:12px var(--pad) 0"><Seg of={L.LISTS} v={k} set={set} /></div><div class="sec" style="padding-top:14px"><Breadth w={d.wide} more /></div>
    <div style="padding:16px var(--pad) 0"><div class="card"><Bar n="S&P 500" sub={L.when(d)} v={sp} max={max} go={chartOf(SPX, 'S&P 500')} lead />{l.map((x) => <Bar key={x.sym} n={named(x)} sub={[x.sym, L.traded(x) || px(x.px)].join(', ')} v={x.ch} max={max} go={openStock(x.sym, named(x))} />)}{l.length ? null : <p class="also">Nothing to show for this list yet.</p>}</div></div>
    <p class="note" style="padding-top:12px">{L.SAID[k]} {d.rule.replace(/^US stocks/, 'Stocks')}. Up and down counts cover {d.wide.n.toLocaleString('en-US')} US stocks.</p></>;
}
