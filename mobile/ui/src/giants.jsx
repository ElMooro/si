// Fallen giants (Khalid, 2027-01-01: "tracks the biggest names in sp500 with the biggest declines and also how far are they from their all
// time low"): the S&P 500 on top, the deepest falls first, then any figure he picks; one company with its whole record a tap away.
import { useState } from 'preact/hooks';
import { Chips, Icon, Sec, Seg, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { pct } from './lib/fmt.js';
import { Plot } from './lib/plot.jsx';
import { Bar, Choice, Spans, chartOf } from './bars.jsx';
import { SPX } from './lib/market.js';
import { openStock } from './stock.jsx';
import * as G from './lib/giants.js';

const VIEWS = [['price', 'Price'], ['high', 'Under its high'], ['year', 'On a year']];
function One({ r, why }) {
  const [x, s] = useDoc(G.file(r.t)), [v, setV] = useState('price'), [w, setW] = useState('All'), sp = r.t === G.SP, l = x ? G.long(x, v, w, r.dn) : [], dollar = (n) => (sp ? '' : '$') + n.toLocaleString('en-US', { minimumFractionDigits: n < 1000 ? 2 : 0, maximumFractionDigits: n < 1 ? 3 : n < 1000 ? 2 : 0 }), said = G.words(r, x), ev = x ? [...x.ev].reverse().filter((e) => G.WORD[e[0]]).slice(0, 8) : [];
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n dn">{pct(r.dn, 1)}</strong><span>from its highest close, {dollar(r.hi)} on {G.day(r.hi_d)}</span></div><div class="card" style="margin-top:14px"><div class="row wr"><span class="m"><b>Over its lowest price</b><small>{dollar(r.low)} on {G.day(r.low_d)}</small></span><span class="r n"><b>{G.times(r.up_low)}</b></span></div><div class="row wr"><span class="m"><b>Last closed lower</b></span><span class="r n"><b>{r.low_since ? G.day(r.low_since) : 'Never'}</b></span></div>{r.lost ? <div class="row wr"><span class="m"><b>Value lost since the high</b></span><span class="r n"><b>{G.say(r, 'lost')}</b></span></div> : null}</div></div>
    <Sec title="The record">{x ? <><div style="margin-bottom:10px"><Seg of={VIEWS} v={v} set={setV} /></div><Spans of={G.SPANS.map((q) => q[0])} v={w} set={setW} />{l.length > 2 ? <div class="card pad" style="margin-top:12px"><Plot key={v + w} v={l} h={220} months={w !== '1Y'} zero={v !== 'price'} color={v === 'price' ? 'var(--blue)' : v === 'high' ? 'var(--dn)' : 'var(--gold)'} say={v === 'price' ? dollar : (n) => pct(n, 1)} words={r.name} /></div> : <p class="note" style="padding:10px 4px 0">Not a year of prices yet.</p>}</> : <Wait s={s} h={220} n={1} />}</Sec>
    {said.length ? <Sec title="Its signals"><p class="why">{said.join(' ')}</p>{ev.length ? <div class="card" style="margin-top:12px">{ev.map((e) => <div class="row wr" key={e[0] + e[1]}><span class="m"><b class="wrap">{G.WORD[e[0]]}</b></span><span class={'r n ' + G.side(e[0])}>{G.near(e[1])}, {e[1].slice(0, 4)}</span></div>)}</div> : null}</Sec> : null}
    {G.GROUPS.map(([n, ks]) => <Sec key={n} title={n}><div class="card">{ks.map((k) => { const no = r[k] == null, y = no && why[k]; return no && !y ? null : <div class="row wr" key={k}><span class="m"><b>{G.M[k][0]}</b>{y ? <small class="wrap">{y}</small> : k === 'ord' && r.ord_d ? <small class="wrap">{/backlog/.test(r.ord_k) ? 'Signed work not yet delivered' : 'As told on its call'}, {G.near(r.ord_d)}</small> : null}</span><span class={'r n ' + G.hue(r, k)} style="font-weight:620">{G.say(r, k)}</span></div>; })}</div></Sec>)}
    <div class="two1" style="padding-top:20px"><button class="btn gold" onClick={chartOf(sp ? SPX : r.t, r.name)}><Icon n="chart" /> Full chart</button>{sp ? null : <button class="btn line" onClick={openStock(r.t, r.name)}>Its own page</button>}</div><div style="height:26px" /></>;
}
const openOne = (r, d) => () => { buzz(); page(r.name, <One r={r} why={d.why[r.t] || {}} />, { sub: [r.t === G.SP ? '' : r.t, r.industry].filter(Boolean).join(', ') + (r.t === G.SP ? 'the index as one company' : ''), key: 'giant' }); };

function After() {
  const [r] = useDoc(G.RECORD); if (!r) return null; const a = G.after(r);
  return <Sec title="What came after such falls"><p class="why" style="margin:-4px 0 12px">{a.said}</p><div class="card">{a.back.map((x) => <div class="row wr" key={x.fall}><span class="m"><b>Down {x.fall}%</b><small>{x.y1} of 100 within a year</small></span><span class="r n"><b>{x.y5} of 100</b><small>back at the high in 5 years</small></span></div>)}</div>
    {a.crises.length ? <><p class="why" style="margin:18px 0 12px">The year after a fall by half, in each crisis:</p><div class="card">{a.crises.map((x) => <div class="row wr" key={x.n}><span class="m"><b>{x.n}</b><small>S&P 500 {pct(x.sp, 0)}. {x.more} of 100 first fell 20% more</small></span><span class={'r n ' + (x.ret < 0 ? 'dn' : 'up')}><b>{pct(x.ret, 0)}</b></span></div>)}</div></> : null}</Sec>;
}

export function Giants() {
  const [d, s] = useDoc(G.DOC), [k0, setK] = useStore('gMetric', 'dn'), [size, setSize] = useStore('gSize', 200), [f, setF] = useState(''), [flip, setFlip] = useState(false), [n, setN] = useState(25), [all, setAll] = useState(false); if (!d) return <Wait s={s} h={64} n={9} />;
  const k = G.M[k0] ? k0 : 'dn', low = !!G.M[k][2] !== flip, rs = G.rows(d), sp = rs[0], base = G.pick(rs, size, ''), l = G.order(G.pick(rs, size, f), k, low), bars = G.M[k][1] === 'pct', max = bars ? Math.max(1, ...l.slice(0, n).concat(sp).map((r) => Math.abs(r[k] || 0)).sort((a, b) => a - b).slice(0, -1)) : 0, news = G.fresh(d, base);
  const line = (r, lead) => { const g = lead ? [] : G.signs(r), under = <>{G.sub(r, k)}{g.length ? <><br /><span style="color:var(--gold)">{g.join(', ')}</span></> : null}</>, go = openOne(r, d); return bars ? <Bar key={r.t} n={lead ? 'S&P 500' : r.name} sub={under} v={r[k]} max={max} say={G.say(r, k)} t={G.hue(r, k)} go={go} lead={lead} /> : <button class={'row wr' + (lead ? ' lead' : '')} key={r.t} onClick={go}><span class="m"><b>{lead ? 'S&P 500' : r.name}</b><small class="wrap">{under}</small></span><span class={'r n ' + G.hue(r, k)}><b>{G.say(r, k)}</b></span></button>; };
  return <><div class="sec" style="padding-top:16px"><p class="say">{G.head(base, sp, size)}</p></div>
    <div class="two1" style="padding-top:16px"><Choice label="Rank by" of={Object.keys(G.M).map((x) => [x, G.M[x][0]])} v={k} set={(x) => { setK(x); setFlip(false); setN(25); }} gold /><Choice label="Companies" of={G.SIZES} v={size} set={(x) => { setSize(x); setN(25); }} /></div>
    <div style="padding-top:12px"><Chips of={G.ONLY} v={f} set={(x) => { setF(x); setN(25); }} /></div>
    <p class="count"><button class="lnk turn" onClick={() => { buzz(); setFlip(!flip); }}><Icon n="sort" s={17} /> {/^dn/.test(k) ? (low ? 'Deepest fall first' : 'Smallest fall first') : low ? 'Lowest first' : 'Highest first'}</button><span>{l.length} {l.length === 1 ? 'company' : 'companies'}</span></p>
    <div style="padding:0 var(--pad)"><div class="card">{line(sp, true)}{l.slice(0, n).map((r) => line(r))}</div>{n < l.length ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); setN(n + 50); }}>Show more</button></div> : null}</div>
    {news.length ? <Sec title="New in two weeks" more={news.length > 6 ? (all ? 'Fewer' : `All ${news.length}`) : ''} on={() => { buzz(); setAll(!all); }}><div class="card">{(all ? news : news.slice(0, 6)).map((x) => <button class="row wr" key={x.r.t} onClick={openOne(x.r, d)}><span class="m"><b>{x.r.name}</b><small class={'wrap ' + G.side(x.k)}>{G.WORD[x.k]}</small></span><span class="r n"><b>{G.near(x.d)}</b><small>{pct(x.r.dn, 0)}</small></span></button>)}</div></Sec> : null}
    <After />
    <p class="note" style="padding-top:12px">Closes of {G.near(d.as_of)}. Splits are taken out, so an old company's lowest price can be a few cents.</p></>;
}
