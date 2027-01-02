// His buy rule on a stock's or fund's own page: the four Copp readings, each with the day it turned.
import { gate as core } from 'site:copp-gate';
import { Sec } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import * as R from './lib/rule.js';

export function Rule({ sym }) {
  const [h] = useDoc(R.HEAD), [p] = useDoc(R.shard(sym)), c = R.card(core, h, p, sym); if (!c) return null;
  return <Sec title="Your buy rule"><div class="card" data-rule={c.open ? 'open' : 'shut'}><div class="row"><span class="m"><b style={{ color: c.open ? 'var(--up)' : 'var(--warn)' }}>{c.big}</b><small class="wrap">{c.stale ? 'The reading is missing or too old, so buys stay closed.' : 'By Copp, the momentum line on your chart.'}</small></span></div>
    {c.rows.map((r) => <div class="row" key={r.n}><span class="m"><b>{r.n}</b><small>{r.since}</small></span><span class={'tag ' + (r.ok ? 'up' : r.s === 'No reading' ? '' : 'dn')}>{r.s}</span></div>)}</div></Sec>;
}
