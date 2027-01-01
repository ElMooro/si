// What's hot (Khalid, 2027-01-01: "you should highlight hottest themes, hottest etfs, hottest stocks. Etfs and stocks with biggest inflows and
// outflows. Stocks and etfs and themes with biggest mentions"): a short block on Today and the whole of it under Markets. Every ranking is
// the system's own (lib/hot.js reads it); the S&P 500 stands on top of each list.
import { Chips, Icon, Sec, Seg, Skel, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz, native } from './lib/native.js';
import { pct, tone } from './lib/fmt.js';
import { Plot } from './lib/plot.jsx';
import { nameOf } from './lib/market.js';
import { useNames } from './lib/names.js';
import { Spans, chartOf } from './bars.jsx';
import { openStock } from './stock.jsx';
import { MoversTiles } from './movers.jsx';
import * as H from './lib/hot.js';

const named = (r) => (r.kind === 'themes' ? r.name : r.spx ? 'S&P 500' : nameOf(r.id) || r.name);
// One row: the figure, and a bar from the left. A mention's white mark is its usual week.
const Line = ({ k, r, max, go }) => { const w = (v) => Math.max(2, Math.min(100, (100 * Math.abs(v || 0)) / max)), v = H.val(k, r); return <button class={'row io' + (r.spx ? ' lead' : '')} onClick={go}><span class="m"><b>{named(r)}</b><small>{H.sub(k, r)}</small></span><span class="r"><b class={'n ' + H.hue(k, r)}>{H.say(k, r)}</b>{v == null ? null : <i class="two"><u style={{ left: 0, width: w(v) + '%', background: k === 'hot' ? 'var(--gold)' : k === 'in' || k === 'out' ? (v < 0 ? 'var(--dn)' : 'var(--up)') : '#4da3ff' }} />{k === 'said' || k === 'jump' ? (r.usual ? <s style={{ left: w(r.usual) + '%' }} /> : null) : null}</i>}</span></button>; };

const Weeks = ({ x, name }) => <><div class="card pad"><Plot v={x.weeks} bars h={170} months color="#4da3ff" say={(v) => Math.round(v).toLocaleString('en-US')} words={`${name}, mentions in each of ${x.weeks.length} weeks`} /></div><p class="note" style="padding:10px 4px 0">{x.n == null ? '' : `${Math.round(x.n).toLocaleString('en-US')} this week${x.usual == null ? '' : `, a usual week brings ${Math.round(x.usual).toLocaleString('en-US')}`}. `}Each week is counted at this week’s amount of talk.</p></>;
// The same on the page of a stock or fund, when it is on one of the lists.
export function HotHere({ sym }) {
  const [d] = useDoc(H.DOC), r = H.fine(d) && H.find(d, sym), x = r && H.one(d, r); if (!r) return null;
  return <Sec title="Talk and heat">{x.heat == null ? null : <div class="card" style="margin-bottom:10px"><div class="row wr"><span class="m"><b>Heat</b><small>Out of 100, among the hottest {r.kind === 'etfs' ? 'ETFs' : 'stocks'} now</small></span><span class="r n goldc" style="font-weight:620">{Math.round(x.heat)}</span></div></div>}{x.weeks.length > 2 ? <Weeks x={x} name={r.name} /> : null}</Sec>;
}
function One({ r, d }) {
  const x = H.one(d, r), row = (q) => <button class="row" key={q.id} onClick={openStock(q.id, q.name)}><span class="m"><b>{nameOf(q.id) || q.name}</b><small>{q.id}</small></span>{q.v == null ? null : <span class={'r n ' + tone(q.v)} style="font-weight:620">{pct(q.v, 1)}</span>}</button>;
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class={x.heat == null ? '' : 'n goldc'}>{x.heat == null ? H.say('said', { n: x.n || 0 }) : Math.round(x.heat)}</strong><span>{x.heat == null ? 'mentions this week' : 'heat of 100'}{x.v == null ? '' : <>, price <b class={tone(x.v)}>{pct(x.v, 1)}</b> this week</>}</span></div></div>
    {r.kind !== 'themes' || x.fund ? <div class="acts" style="padding-top:12px"><button class="btn gold" onClick={r.kind === 'themes' ? openStock(x.fund) : openStock(r.id, r.name)}><Icon n="chart" /> {r.kind === 'themes' ? `Its fund, ${x.fund}` : `Open ${r.id}`}</button></div> : null}
    {x.weeks.length > 2 ? <Sec title="Mentions, week by week"><Weeks x={x} name={r.name} /></Sec> : null}
    {x.ex.length ? <Sec title="What was written"><div class="card">{x.ex.map((e) => <button class="row" key={e.u} onClick={() => { buzz(); native('tab', { url: e.u }); }}><span class="m"><b class="wrap">{e.t}</b><small>{e.site}</small></span></button>)}</div></Sec> : null}
    {x.facts.length ? <Sec title="Why it is hot"><div class="card">{x.facts.map(([n, v, t]) => <div class="row wr" key={n}><span class="m"><b>{n}</b></span><span class={'r n ' + t} style="font-weight:600">{v}</span></div>)}</div></Sec> : null}
    {x.stocks.length ? <Sec title="Hottest stocks in it"><div class="card">{x.stocks.map(row)}</div></Sec> : null}<div style="height:26px" /></>;
}
const go = (r, d, k) => (r.spx ? chartOf('^GSPC', 'S&P 500') : r.kind === 'themes' || k === 'said' || k === 'jump' ? () => { buzz(); page(named(r), <One r={r} d={d} />, { sub: r.kind === 'themes' ? 'Theme' : r.id, key: 'hotone' }); } : openStock(r.id, named(r)));

export function HotCard({ on }) {
  const [d0, s] = useDoc(H.DOC, { every: on ? 1800000 : 0 }), [k0, set] = useStore('hotView', 'hot'); useNames(); if (!d0 && !s.err) return <Sec title="What’s hot"><Skel h={230} /></Sec>;
  const d = H.fine(d0) ? d0 : null, views = d ? H.views(d) : [], k = d && views.some((x) => x[0] === k0) ? k0 : d && k0 !== 'moves' ? 'hot' : 'moves', all = () => { buzz(); window.__open('mkt', k === 'moves' ? { mktPane: 'movers' } : { mktPane: 'hot', hotWhat: k, hotKind: k === 'hot' ? 'themes' : 'etfs' }); };
  return <Sec title="What’s hot" more={k === 'moves' ? 'All movers' : 'See all'} on={all}>{d ? <div class="wide2"><Chips of={[...views, ['moves', 'Movers']]} v={k} set={set} /></div> : null}
    {k === 'moves' ? <MoversTiles on={on} /> : <><div class="now mv">{H.few(d, k).map((r) => <button key={r.kind + r.id} onClick={go(r, d, k)}><span>{r.kind === 'themes' ? 'Theme' : r.id}</span><b class={'n ' + H.hue(k, r)}>{H.say(k, r)}</b><small class="mut">{named(r)}</small></button>)}</div><p class="note" style="padding:10px 4px 0">{k === 'hot' ? 'Heat out of 100: the price over six months, money coming in and trading.' : k === 'said' ? 'Mentions this week in headlines and on Reddit.' : 'Over one week. For stocks it is an estimate from trading.'}</p></>}</Sec>;
}
export function Hot({ on }) {
  const [d, s] = useDoc(H.DOC, { every: on ? 1800000 : 0 }), [kind0, setKind] = useStore('hotKind', 'themes'), [k0, set] = useStore('hotWhat', 'hot'), [span, setSpan] = useStore('hotSpan', 'w'); useNames(); if (!H.fine(d)) return <Wait s={s} h={64} n={9} />;
  const kind = H.KINDS.some((x) => x[0] === kind0) ? kind0 : 'themes', views = H.views(d, kind), k = views.some((x) => x[0] === k0) ? k0 : 'hot', flow = k === 'in' || k === 'out', l = H.list(d, kind, k, span), sp = H.spx(d, k, span), max = k === 'hot' ? 100 : Math.max(1, ...l.map((r) => Math.max(Math.abs(H.val(k, r)), r.usual || 0)));
  return <><div style="padding:12px var(--pad) 12px"><Seg of={H.KINDS} v={kind} set={setKind} /></div><Chips of={views} v={k} set={set} />{flow ? <div style="padding:10px 0 0"><Spans of={H.SPANS.map((x) => x[1])} v={H.SPANS.find((x) => x[0] === span)[1]} set={(w) => setSpan(H.SPANS.find((x) => x[1] === w)[0])} /></div> : null}
    <div style="padding:14px var(--pad) 0"><div class="card">{[sp, ...l].filter(Boolean).map((r) => <Line key={r.kind + r.id + !!r.spx} k={k} r={r} max={max} go={go(r, d, k)} />)}{l.length ? null : <p class="also">Nothing stands out today.</p>}</div></div>
    <p class="note" style="padding-top:12px">{H.said(d, k, kind, span)} {k === 'hot' ? H.proof(d) : ''}</p></>;
}
