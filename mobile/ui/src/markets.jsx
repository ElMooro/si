// Markets (Khalid, 2027-01-01: "Global stock market performance. All different ice boa metrics to it. All different asset class
// performance. Asset classes that are holding against dumps. Which are dumping even harder", "institutional data such as inflows and
// outflows"). The S&P 500 stands first in every list, leaders follow. Figures: data/moves/*.json, made once a day after the close.
import { useState } from 'preact/hooks';
import { Chips, Icon, Sec, Seg, Spark, Wait, heat, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { pct, tone } from './lib/fmt.js';
import { Panes } from './lib/panes.jsx';
import { Plot } from './lib/plot.jsx';
import { Bar, Spans, chartOf } from './bars.jsx';
import * as K from './lib/marks.js';
import { Globe } from './lib/globe.jsx';
import { Flows } from './inflows.jsx';
import { Credit } from './credit.jsx';
import { Funds, Stocks } from './stocks.jsx';
import { Movers } from './movers.jsx';
import { Hot } from './hot.jsx';
import { Giants } from './giants.jsx';
import { Alarm } from './alarm.jsx';
import { Crypto } from './crypto.jsx';
import { Treasuries } from './treasuries.jsx';
import { Economies } from './economies.jsx';

const PANES = [['hot', 'What’s hot'], ['movers', 'Movers'], ['world', 'World'], ['assets', 'Asset classes'], ['fall', 'In a fall'], ['giants', 'Fallen giants'], ['tsy', 'Treasuries'], ['stocks', 'Stocks'], ['etfs', 'ETFs'], ['coins', 'Crypto'], ['econ', 'Economies'], ['flows', 'Money in and out'], ['credit', 'ICE BofA bonds']];
const FULL = { '1D': 2, '1W': 4, '1M': 8, '3M': 16, '6M': 22, YTD: 30, '1Y': 30, '3Y': 25, '5Y': 20, '10Y': 20 };
const Tiles = ({ win, r }) => <div class="spans">{win.map((w, i) => r[i] == null ? null : <div key={w} style={{ background: heat(r[i], FULL[w]) }}><small>{w}</small><b class="n">{pct(r[i], 1)}</b></div>)}</div>;

/* ---------- the world ---------- */
function Country({ r, win }) {
  const l = r.lead['1M'], row = (x) => <button class="row" key={x[0]} onClick={chartOf(x[0], x[1])}><span class="m"><b>{x[1]}</b><small>{x[0]}</small></span><span class={'r n ' + tone(x[2])} style="font-weight:620">{pct(x[2], 1)}</span></button>;
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class={'n ' + tone(r.l[2])}>{pct(r.l[2], 1)}</strong><span>on the month, {r.hi ? `${r.hi}% under its high of the last year` : 'at its high of the last year'}</span></div>{r.why['1M'] ? <p class="why" style="margin-top:14px">{r.why['1M']}</p> : null}</div>
    {r.sp.length > 8 ? <Sec title="Last three months, in dollars"><div class="card pad"><Spark v={r.sp} w={300} h={84} /></div></Sec> : null}
    <Sec title={r.fund ? 'Every span, in dollars' : 'Every span, in its own money'}><Tiles win={win} r={r.l} /></Sec>{r.fund ? null : <Sec title="In dollars"><Tiles win={win} r={r.u} /></Sec>}
    {r.y10 != null || r.cds != null ? <Sec title="Its bonds"><div class="card">{r.y10 != null ? <div class="row"><span class="m"><b>10-year yield</b><small>{r.y10m == null ? '' : `${K.bp(r.y10m)} on the month`}</small></span><span class="r n"><b>{r.y10.toFixed(2)}%</b></span></div> : null}{r.cds != null ? <div class="row"><span class="m"><b>Insurance against default</b><small>A year, for five years{r.cdsm ? `, ${K.bp(r.cdsm)} on the month` : ''}</small></span><span class="r n"><b>{(r.cds / 100).toFixed(2)}%</b></span></div> : null}{r.rate ? <div class="row"><span class="m"><b>Credit rating</b></span><span class="r"><b>{r.rate}</b></span></div> : null}</div></Sec> : null}
    {l && l[0].length ? <Sec title="Lifted it most this month"><div class="card">{l[0].map(row)}</div></Sec> : null}{l && l[1].length ? <Sec title="Weighed on it most"><div class="card">{l[1].map(row)}</div></Sec> : null}
    {r.s ? <div class="acts"><button class="btn gold" onClick={chartOf(r.s, r.x)}><Icon n="chart" /> Open the chart</button></div> : null}<div style="height:26px" /></>;
}
function World() {
  const [d, s] = useDoc(K.WORLD), [span0, setSpan] = useStore('wSpan', '1M'), [own, setOwn] = useStore('wOwn', 'l'), [g, setG] = useState(''); if (!d) return <Wait s={s} h={230} n={3} />;
  const span = d.win.includes(span0) ? span0 : '1M', i = d.win.indexOf(span), v = (r) => r[own][i], l = K.ranked(d.rows.filter((r) => r.i !== 'USA' && (!g || r.g === g)), v), us = d.rows.find((r) => r.i === 'USA'), all = [us, ...l], max = K.full(all.map(v)), up = all.filter((r) => v(r) > 0).length, dn = all.filter((r) => v(r) < 0).length;
  const open = (r) => { buzz(); page(r.n, <Country r={r} win={d.win} />, { sub: `${K.gauge(r.x)}, close of ${K.short(r.d)}`, key: 'country' }); };
  return <><div style="padding:12px 0 8px"><Spans of={d.win} v={span} set={setSpan} /></div>
    <div style="padding:4px 10px 0"><Globe rows={d.rows} color={(r) => heat(r[own][i], FULL[span])} g={g} words={`Map of the world's stock markets, ${K.SPAN[span]}`} open={open} /></div>
    <p class="count"><span><b class="up n">{up}</b> up, <b class="dn n">{dn}</b> down {K.SPAN[span]}</span></p>
    <Chips of={[['', 'Everywhere'], ...[...new Set(d.regions.map((x) => x[0]))].map((x) => [x, x])]} v={g} set={setG} />
    <div class="sec" style="padding-top:14px"><div style="margin-bottom:12px"><Seg of={[['l', 'In its own money'], ['u', 'In dollars']]} v={own} set={setOwn} /></div><div class="card">{all.map((r, n) => <Bar key={r.i} n={r.i === 'USA' ? 'S&P 500' : r.n} sub={r.i === 'USA' ? 'United States' : K.gauge(r.x)} v={v(r)} max={max} lead={n === 0} go={() => open(r)} />)}</div></div>
    <Sec title="Regions, in dollars"><div class="card">{K.ranked(d.sides.map((x) => ({ n: x[0], v: x[i + 1] })), (x) => x.v).map((x) => <Bar key={x.n} n={x.n} v={x.v} max={K.full(d.sides.map((y) => y[i + 1]))} />)}</div></Sec>
    <p class="note" style="padding-top:12px">Closes of {K.dated(d.d)}; a market that was shut shows its last one. Tap a country for its bonds and the companies behind the move.</p></>;
}

/* ---------- every asset class ---------- */
const SHOW = ['1D', '1W', '1M', '3M', 'YTD', '1Y', '5Y', '10Y'];
function Asset({ r, d }) {
  const f = r.f, sp = K.spx(d.rows).f, y = r.y ? r.y[1].map((v, i) => [`${r.y[0] + i}-07-01`, v]) : [];
  return <><div class="sec" style="padding-top:6px"><Tiles win={d.win} r={r.r} /><p class="note" style="padding:10px 4px 0">{r.k === 't' ? 'With dividends and interest.' : 'Price alone, without dividends or interest.'} Three, five and ten years are the rate a year.{r.hi ? ` It stands ${Math.abs(r.hi).toFixed(1)}% under its high.` : ''}</p></div>
    {y.length > 2 ? <Sec title="Year by year"><div class="card pad"><Plot v={y} bars h={200} months color={y[y.length - 1][1] < 0 ? 'var(--dn)' : 'var(--up)'} say={(v) => pct(v, 1)} words={`${r.n}, change of each year`} year /></div></Sec> : null}
    {f && sp ? <Sec title="While stocks fell"><div class="card">{[['Since the S&P 500’s high', f.now, sp.now], ['At the S&P 500’s low', f.low, sp.low], ['At its own lowest', f.dip, sp.dip]].map(([n, v, q]) => <div class="row" key={n}><span class="m"><b>{n}</b>{r.s === '^GSPC' ? null : <small>S&P 500 {pct(q, 1)}</small>}</span><span class={'r n ' + tone(v)} style="font-weight:620">{pct(v, 1)}</span></div>)}{f.bad != null ? <div class="row"><span class="m"><b>On the worst 15 days of the year</b><small class="wrap">S&P 500 {pct(sp.bad, 1)} on average; this one rose on {f.rose} of {f.of}</small></span><span class={'r n ' + tone(f.bad)} style="font-weight:620">{pct(f.bad, 1)}</span></div> : null}</div></Sec> : null}
    <div class="acts"><button class="btn gold" onClick={chartOf(r.s, r.n)}><Icon n="chart" /> Open the chart</button></div><div style="height:26px" /></>;
}
const openAsset = (r, d) => { buzz(); page(r.n, <Asset r={r} d={d} />, { sub: `${r.g}, close of ${K.short(r.d)}`, key: 'asset' }); };
const pickOf = (d, g) => { const sp = K.spx(d.rows), l = d.rows.filter((r) => r !== sp && (g === '' ? r.c != null : g === '*' || r.g === g)); return [sp, l]; };
const kinds = (d) => [['', 'One of each'], ...[...new Set(d.rows.map((r) => r.g))].map((g) => [g, g]), ['*', 'All ' + d.rows.length]];
function Assets() {
  const [d, s] = useDoc(K.ASSETS), [span0, setSpan] = useStore('aSpan', '1M'), [g0, setG] = useStore('aKind', ''), [all, setAll] = useState(false); if (!d) return <Wait s={s} h={64} n={9} />;
  const span = SHOW.includes(span0) ? span0 : '1M', i = d.win.indexOf(span), ks = kinds(d), g = ks.some((x) => x[0] === g0) ? g0 : '', [sp, l0] = pickOf(d, g), v = (r) => r.r[i], l = K.ranked(l0.filter((r) => v(r) != null), v), max = K.full([sp, ...l].map(v)), y = K.winners(d.rows.filter((r) => r.c != null));
  const best = l.filter((r) => v(r) > v(sp)).length;
  return <><div style="padding:12px 0 10px"><Spans of={SHOW} v={span} set={setSpan} /></div><Chips of={ks} v={g} set={setG} />
    <p class="count"><span><b class="n">{best}</b> of {l.length} did better than the S&P 500 {K.SPAN[span]}</span></p>
    <div style="padding:0 var(--pad)"><div class="card">{[sp, ...l].map((r, n) => <Bar key={r.s} n={r.n} sub={g === '' || g === '*' ? (r === sp ? 'US stocks' : r.g) : ''} v={v(r)} max={max} lead={n === 0} go={() => openAsset(r, d)} />)}</div></div>
    <p class="note" style="padding-top:12px">Closes of {K.dated(sp.d)}. Funds count their dividends and interest, {l.some((r) => r.k === 'p') ? 'the rest is price alone' : 'currencies and coins have none'}. {/^[3510]+Y$/.test(span) && span !== '1Y' ? 'The rate a year.' : 'Tap one for every year since 1996.'}</p>
    {y.length ? <Sec title="Best and worst class of each year"><div class="card">{y.slice(0, all ? 40 : 8).map((x) => <div class="row yr" key={x.y}><b class="n">{x.y}</b><span class="m"><small><i class="up n">{pct(x.best[1], 0)}</i> {x.best[0]}</small><small><i class="dn n">{pct(x.worst[1], 0)}</i> {x.worst[0]}</small></span><span class="r"><small>S&P 500</small><b class={'n ' + tone(x.sp && x.sp[1])}>{x.sp ? pct(x.sp[1], 0) : ''}</b></span></div>)}</div>{y.length > 8 && !all ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); setAll(true); }}>Every year since {y[y.length - 1].y}</button></div> : null}</Sec> : null}</>;
}

/* ---------- what holds up in a fall, what falls harder ---------- */
function Split({ rows, f, sp, d, sub, most = 99 }) {
  const m = K.parts(rows, f, sp), max = K.full([...rows.map(f), sp]);
  return <>{K.SIDES.map(([k, t]) => (m[k].length ? <Sec key={k} title={`${t}`} more={String(m[k].length)}><div class="card">{m[k].slice(0, most).map((r) => <Bar key={r.s || r.id} n={r.n} sub={sub ? sub(r) : r.g} v={f(r)} max={max} go={r.s ? () => openAsset(r, d) : null} />)}</div></Sec> : null))}</>;
}
const Same = ({ v, sub }) => <div class="sec" style="padding-top:14px"><div class="card"><Bar n="S&P 500" sub={sub} v={v} max={Math.abs(v) * 1.2} lead /></div></div>;
function Names({ h }) {
  const [k, setK] = useState('stocks'), [w, setW] = useState('worst'), x = h[k]; if (!h.stocks || !h.stocks.n) return null;
  const l = x[w], max = K.full(l.map((r) => r[2]));
  return <Sec title="Single names, from the high to the low"><div style="margin-bottom:8px"><Seg of={[['stocks', 'S&P 500 stocks'], ['funds', 'Funds']]} v={k} set={setK} /></div><div style="margin-bottom:12px"><Seg of={[['worst', 'Hit hardest'], ['best', 'Held up best']]} v={w} set={setW} /></div>
    <div class="card">{l.map((r) => <Bar key={r[0]} n={r[1]} sub={k === 'stocks' ? `${r[0]}, ${r[3]}` : `${r[0]}, $${r[3]} billion`} v={r[2]} max={max} go={chartOf(r[0], r[1])} />)}</div>
    <p class="note" style="padding:10px 4px 0">{x.up} of {x.n} {k === 'stocks' ? 'stocks' : 'funds of a billion dollars and more'} rose over those days. Funds that borrow are left out.</p></Sec>;
}
function Past({ h }) {
  const cs = h.crises.map((c, i) => [i, c]).reverse(), [k, set] = useState('all'), c = k === 'all' ? null : h.crises[k], sp = h.rows.find((r) => r.id === 'SP500'), rest = h.rows.filter((r) => r !== sp);
  const v = (r) => (r.cr[k] ? r.cr[k][0] : null), l = [...rest].sort((a, b) => b.less / b.of - a.less / a.of || b.up / b.of - a.up / a.of);
  return <><div style="padding-top:12px"><Chips of={[['all', `All ${h.crises.length} falls`], ...cs.map(([i, x]) => [i, x[1].replace(/, (\d{4}).*/, ' $1')])]} v={k} set={set} /></div>
    {c ? <><p class="count"><span>From {K.dated(c[0])}, {c[0].slice(0, 4)} to {c[5] ? 'its lowest so far, ' : ''}{K.dated(c[3])}{c[3].slice(0, 4) !== c[0].slice(0, 4) ? `, ${c[3].slice(0, 4)}` : ''}</span></p><Same v={sp.cr[k][0]} sub={c[4] ? `Back at its high by ${K.month(c[4].slice(0, 7))}` : 'Not back at its high yet'} /><Split rows={rest.filter((r) => v(r) != null)} f={v} sp={sp.cr[k][0]} /></>
      : <Sec title="How often each held up"><div class="card">{l.map((r) => <div class="row held" key={r.id}><span class="m"><b>{r.n}</b><small>Rose in {r.up} of {r.of}</small><i class="dots" aria-hidden="true">{r.cr.map((x, i) => <u key={i} class={!x ? '' : x[0] > 0 ? 'up' : x[0] >= sp.cr[i][0] ? 'less' : 'more'} />)}</i></span><span class="r"><b class="n">{r.less} of {r.of}</b><small>fell less</small></span></div>)}</div><p class="note" style="padding:10px 4px 0">Every fall of 10% and more of the S&P 500 since 1987, oldest first. Green rose, gray fell less than the S&P 500, red fell harder, empty did not trade yet.</p></Sec>}</>;
}
function Fall() {
  const [d, s] = useDoc(K.ASSETS), [h] = useDoc(K.FALL), [k, set] = useStore('fKind', 'now'), [g0, setG] = useState(''), [low, setLow] = useState('now'); if (!d) return <Wait s={s} h={120} n={4} />;
  const f = d.fall, [sp, l] = pickOf(d, g0), key = k === 'worst' ? 'bad' : low, v = (r) => (r.f ? r.f[key] : null);
  return <><div style="padding:14px var(--pad) 0"><Seg of={[['now', 'This fall'], ['worst', 'Worst days'], ['past', 'Past falls']]} v={k} set={set} /></div>
    {k === 'past' ? (h ? <Past h={h} /> : <Wait s={s} h={64} n={6} />) : !f ? <p class="note">No figures yet.</p> : <>
      {k === 'now' ? <div class="sec" style="padding-top:18px"><p class="say">{K.fallSaid(f)}</p><div class="card pad" style="margin-top:14px"><Plot v={f.line} h={150} mid={0} color="var(--dn)" say={(x) => pct(x, 1)} words="The S&P 500 against its high of the last year" /></div><div style="margin-top:12px"><Seg of={[['now', 'To the last close'], ['low', `To the low of ${K.short(f.low[0])}`]]} v={low} set={setLow} /></div></div>
        : <div class="sec" style="padding-top:18px"><p class="say">On the 15 worst days of the last year the S&P 500 lost {Math.abs(f.worst_mean).toFixed(1)}% on average. This is what everything else did on those days.</p></div>}
      <div style="padding-top:14px"><Chips of={kinds(d)} v={g0} set={setG} /></div>
      <Same v={v(sp)} sub={k === 'worst' ? 'Average of its 15 worst days' : key === 'low' ? `High of ${K.short(f.high[0])} to low of ${K.short(f.low[0])}` : `High of ${K.short(f.high[0])} to ${K.short(f.now[0])}`} />
      <Split rows={l.filter((r) => v(r) != null)} f={v} sp={v(sp)} d={d} sub={k === 'worst' ? (r) => `Rose on ${r.f.rose} of ${r.f.of}` : g0 === '' || g0 === '*' ? null : () => ''} />
      {k === 'now' && h && h.stocks ? <Names h={h} /> : null}</>}</>;
}
// the lists a buy could come from carry the crisis alarm (Khalid, 2027-01-02)
const BUYS = ['hot', 'movers', 'giants', 'stocks', 'etfs', 'flows'];
export function MarketsTab({ on }) {
  return <Panes title="Markets" of={PANES} name="mktPane">{(k) => <>{BUYS.includes(k) ? <div style="padding-top:10px"><Alarm on={on} /></div> : null}{k === 'hot' ? <Hot on={on} /> : k === 'movers' ? <Movers on={on} /> : k === 'world' ? <World on={on} /> : k === 'assets' ? <Assets /> : k === 'fall' ? <Fall /> : k === 'giants' ? <Giants /> : k === 'tsy' ? <Treasuries /> : k === 'stocks' ? <Stocks on={on} /> : k === 'etfs' ? <Funds on={on} /> : k === 'coins' ? <Crypto on={on} /> : k === 'econ' ? <Economies /> : k === 'flows' ? <Flows /> : <Credit />}</>}</Panes>;
}
