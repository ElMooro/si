// Your watchlists (2026-12-27: "I have spent years in these watchlists so i trust them a lot"): his colors with red first, then every
// list with its question, today's answer and the way its gauge went; inside, the answer in words, the gauge since it began and every ticker.
import { useState } from 'preact/hooks';
import { Chips, Empty, Icon, Sec, Seg, Skel, Spark, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { mine, mineList, useNames } from './lib/names.js';
import { canon, kindOf, learn, SPX } from './lib/market.js';
import { openPage } from './lib/go.js';
import { Plot } from './lib/plot.jsx';
import { openChart } from './chart.jsx';
import { openStock } from './stock.jsx';
import { together } from './lib/views.js';
import * as L from './lib/lists.js';
import * as K from './lib/marks.js';

const named = (x) => (x.color ? mineList('c:' + x.color[1]) || x.color[1][0].toUpperCase() + x.color[1].slice(1) + ' list' : mineList(x.id) || x.title), sign = (v) => `${v < 0 ? '−' : '+'}${Math.abs(Math.round(v))}`;
const Flag = ({ c }) => <svg class="flg" viewBox="0 0 24 24" aria-hidden="true" style={{ color: `rgb(${c[2]})` }}><path fill="currentColor" d="M5 5.5h14l-4 6.500 4 6.5H5z" /></svg>;
export function openList(id, x) { buzz(); const c = L.colorOf(id); page(x ? named(x) : c ? named({ color: c }) : mineList(id) || 'Watchlist', <One id={id} x={x} />, { sub: x && x.ask, key: 'list:' + id }); }
const Row = ({ x }) => <button class="row lst" onClick={() => openList(x.id, x)}>{x.color ? <Flag c={x.color} /> : null}<span class="m"><b>{named(x)}</b><small class="wrap">{x.ans || x.ask || x.words}</small></span>{x.sp.length > 4 ? <Spark v={x.sp} w={62} h={28} color="var(--gold)" /> : null}<span class="r n"><b>{x.v == null ? '–' : Math.round(x.v)}</b><small>{x.month == null ? '' : sign(x.month)}</small></span></button>;
export function Lists() {
  useNames(); const [d, s] = useDoc(L.INDEX), [g, setG] = useState(''), [q, setQ] = useState(''), [by, setBy] = useStore('listsBy', 'move'), [n, more] = useState(40); if (!d) return <Wait s={s} h={72} n={9} />;
  const l = L.rows(d), c = L.COLORS.map((k) => l.find((x) => x.id === k[0])).filter(Boolean), show = L.pick(l, { g, q, by });
  return <><div class="sec" style="padding-top:12px"><p class="why" style="margin:0 0 12px">0 to 100 is where a list stands in its own past, and the small figure is its change in a month. Read on {K.dated(d.day)}.</p>
    {c.length && !q ? <div class="card">{c.map((x) => <Row key={x.id} x={x} />)}</div> : null}</div>
    <section class="sec" style="padding-top:22px"><div class="find" style="margin:0 0 12px;width:auto"><Icon n="search" s={19} /><input value={q} placeholder={`Find one of ${l.length} lists`} aria-label="Find a list" onInput={(e) => { setQ(e.target.value); more(40); }} /></div>
      <div class="wide"><Chips of={[['', 'All'], ...L.groups(d, l)]} v={g} set={(x) => { setG(x); more(40); }} /></div><div style="margin:2px 0 12px"><Seg of={L.SORTS} v={by} set={setBy} /></div>
      {show.length ? <div class="card">{show.slice(0, n).map((x) => <Row key={x.id} x={x} />)}</div> : <Empty title="No list by that name"><p>Try one word of it.</p></Empty>}{show.length > n ? <button class="btn line" style="margin-top:14px" onClick={() => more(n + 60)}>Show more</button> : null}</section></>;
}
// A ticker that is no US stock: the line his lists read, whole, with the full chart one press away where there is one.
function Own({ r, c }) {
  const [d, s] = useDoc(L.shard(r.s)), [k, set] = useState('level'), o = d ? L.own(d, r.s, k === 'year') : null, base = d ? L.own(d, r.s) : null, last = base && base.v.length ? base.v[base.v.length - 1] : null, name = mine(r.s) || L.plainName(r), pt = (v) => (o.rate ? `${v < 0 ? '−' : '+'}${Math.abs(v).toFixed(2)}` : `${v < 0 ? '−' : '+'}${Math.abs(v).toFixed(1)}%`);
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{last ? L.level(last[1]) : '–'}</strong><span>{[r.q == null ? '' : `${L.change(r, 'q')} in three months`, r.y == null ? '' : `${L.change(r, 'y')} on a year`].filter(Boolean).join(', ')}</span></div></div>
    <Sec title="Its history"><div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div>{o && o.v.length > 2 ? <div class="card pad"><Plot key={k} v={o.v} h={230} mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={k === 'year' ? pt : L.level} words={`${name} since ${o.v[0][0].slice(0, 4)}`} /></div> : d ? <p class="why">No line long enough for this yet.</p> : <Wait s={s} h={240} n={1} />}{last ? <p class="note" style="padding:10px 4px 0">One figure a week, the last of {K.dated(last[0])}.{r.by ? ` Read from the ${r.by.replace(/\.$/, '')}.` : ''}</p> : null}</Sec>
    {/[+*/()]|:.*:/.test(r.s) ? <p class="note" style="word-break:break-word">{r.s}</p> : null}
    {c ? <div class="two1" style="padding-top:18px"><button class="btn gold" onClick={() => { buzz(); learn(c, name); openChart(c, name); }}><Icon n="chart" /> Full chart</button><button class="btn line" onClick={() => { buzz(); openPage(together([SPX, c]), 'Compare graphs'); }}><Icon n="vs" /> Compare</button></div> : null}<div style="height:24px" /></>;
}
function press(r) {
  if (r.spx) return () => { buzz(); learn(SPX, 'S&P 500'); openChart(SPX); };
  const x = L.single(r.s) ? canon(r.s) : '', c = x && !/^[A-Z_0-9]+:/.test(x) ? x : '';
  return c && kindOf(c) === 'stock' ? openStock(c, L.plainName(r)) : () => { buzz(); page(mine(r.s) || L.plainName(r), <Own r={r} c={c} />, { sub: L.code(r.s), key: 'tick:' + r.s }); };
}
const Tick = ({ r }) => { const go = press(r), b = L.beats(r.h); return <button class={'row tkr' + (r.spx ? ' spx' : '')} onClick={go}><span class="m"><b>{mine(r.s) || L.plainName(r)}</b><small>{L.code(r.s)}</small>{b.some((v) => v != null) ? <i class="beat" aria-hidden="true">{b.map((v, i) => <u key={i} class={v == null ? '' : v > 0.4 ? 'u' : v < -0.4 ? 'd' : 'z'} style={v == null ? undefined : { opacity: Math.min(1, 0.3 + Math.abs(v) / 3) }} />)}</i> : null}</span><span class="two2 n"><span class={L.side(r, 'q')}>{L.change(r, 'q')}</span><span class={L.side(r, 'y')}>{L.change(r, 'y')}</span></span></button>; };
function One({ id, x }) {
  useNames(); const [d, s] = useDoc(L.one(id)), [m] = useDoc(L.MARKET), [by, setBy] = useState('own'), [q, setQ] = useState(''), [n, more] = useState(60); if (!d) return <Wait s={s} h={80} n={7} />;
  const v = L.line(d), now = d.now || {}, l = L.tickers(d, by, q), top = L.spx(m), say = (d.deep && d.deep.say) || (d.ans && d.ans[2]) || '', [, words] = L.split(d.n), c = now.g != null && now.w4 != null ? now.g - now.w4 : null, y = now.g != null && now.w52 != null ? now.g - now.w52 : null;
  return <><div class="sec" style="padding-top:4px">{say ? <p class="say">{say}</p> : null}{words ? <p class="why" style="padding-top:8px">{words}</p> : null}</div>
    {v.length > 8 ? <Sec title="Where it stands in its own past"><div class="card pad"><Plot v={v} h={190} mid={50} color="var(--gold)" say={(z) => `${Math.round(z)} of 100`} words={`The list since ${v[0][0].slice(0, 4)}`} /></div>{c == null ? null : <p class="note" style="padding:10px 4px 0">{sign(c)} in a month{y == null ? '' : `, ${sign(y)} in a year`}. 50 is its usual place.</p>}</Sec> : null}
    <Sec title={`${d.rows.length} tickers`}>{d.rows.length > 12 ? <><div class="find" style="margin:0 0 12px;width:auto"><Icon n="search" s={19} /><input value={q} placeholder="Find a ticker in it" aria-label="Find a ticker" onInput={(e) => setQ(e.target.value)} /></div></> : null}<div style="margin-bottom:12px"><Seg of={L.TSORT} v={by} set={setBy} /></div>
      <div class="hd"><span>Bars: each week of two years against its usual change</span><span class="two2"><span>3 months</span><span>1 year</span></span></div><div class="card">{top && !q ? <Tick r={top} /> : null}{l.slice(0, n).map((r) => <Tick key={r.s} r={r} />)}</div>{l.length > n ? <button class="btn line" style="margin-top:14px" onClick={() => more(n + 100)}>Show more</button> : null}
      {(d.blank || []).length ? <p class="note" style="padding:10px 4px 0">{d.blank.length} more {d.blank.length === 1 ? 'has' : 'have'} no free source yet.</p> : null}</Sec>
    <div class="acts"><button class="btn line" onClick={() => openPage('/barometers.html#l=' + id, x ? named(x) : 'Watchlist')}><Icon n="read" /> Its whole page, with the tests</button></div></>;
}
export const openLists = () => { buzz(); page('Your watchlists', <Lists />, { key: 'lists' }); };
