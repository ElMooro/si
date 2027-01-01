// The signs for the S&P 500 (Khalid, 2026-12-31: "Keep adding popula tools and metrics that hedge funds and institutions use to predict
// direction of future sp500 moves"): the gauges of his S&P 500 box, sized for a phone. Each line says where today stands in the gauge's own
// past; the ones that were worth something in tests stand first, and the page says plainly that most were not.
import { useState } from 'preact/hooks';
import { gauges } from 'site:spx-gauges';
import { Chips, Icon, Sec, Seg, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { buzz } from './lib/native.js';
import { SPX, learn } from './lib/market.js';
import { Plot } from './lib/plot.jsx';
import { openChart } from './chart.jsx';
import * as G from './lib/signs.js';
import * as K from './lib/marks.js';

const Place = ({ h }) => <span class="plc hope" aria-hidden="true"><i style={{ left: `${Math.max(2, Math.min(98, h))}%` }} /></span>;
const open = (x, d) => { buzz(); page(x.name, <One x={x} d={d} />, { sub: `${K.dated(x.at)}, ${x.f.every}`, key: 'sign' }); };
const Row = ({ x, d, turn }) => <button class="row nr sg" onClick={() => open(x, d)}><span class="m"><b>{x.name}</b>{turn ? <small class="wrap"><span class={x.turn.bad ? 'dn' : 'up'}>{G.turnWord(x.turn)}</span> since {K.short(x.turn.at)}</small> : <small class="wrap">{G.WORD(x.h)}{x.year == null ? '' : `, ${G.show(x.f, x.year, true)} on a year`}</small>}</span><span class="r"><strong class="n">{G.show(x.f, x.v)}</strong></span><Place h={x.h} /></button>;
function One({ x, d }) {
  const [l, s] = useDoc(G.one(x.id)), [k, set] = useState('level'), v = l ? G.line(l, k === 'year') : null;
  return <><div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{G.show(x.f, x.v)}</strong><span><b class={G.tone(x.h)} style="font-weight:600">{G.WORD(x.h)}</b>{x.year == null ? '' : `, ${G.show(x.f, x.year, true)} on a year`}</span></div><p class="why" style="margin-top:14px">{x.f.what}</p><div style="margin-top:18px"><Place h={x.h} /></div><div class="ends"><span>Gloomiest since {x.from}</span><span>Most hopeful</span></div></div>
    <Sec title="Its history"><div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div>{v && v.length > 2 ? <div class="card pad"><Plot key={k} v={v} h={220} mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={(y) => G.show(x.f, y, k === 'year')} words={`${x.name} since ${v[0][0].slice(0, 4)}`} /></div> : <Wait s={s} h={240} n={1} />}</Sec>
    <Sec title="What it was worth"><div class="card pad"><p class="say" style="font-size:17px">{G.worth(d, x.id)}</p></div><p class="note" style="padding:10px 4px 0">Source: {x.f.src.replace(/\.$/, '')}.</p></Sec>
    <div class="acts"><button class="btn gold" onClick={() => { learn(SPX, 'S&P 500'); openChart(SPX); }}><Icon n="chart" /> Open the S&P 500</button></div></>;
}
export function Signs() {
  const [d, s] = useDoc(G.SIGNS), [t] = useDoc(G.TURNS), [g, setG] = useState(''); if (!d) return <Wait s={s} h={76} n={8} />;
  const l = G.signs(d, t, gauges), best = l.filter((x) => x.best), rest = l.filter((x) => !x.best), gs = [...new Set(Object.values(gauges).map((f) => f.g))].filter((x) => rest.some((r) => r.group === x)), turn = l.filter((x) => x.turn).sort((a, b) => b.turn.bad - a.turn.bad || (a.turn.at < b.turn.at ? 1 : -1)), c = G.count(l);
  return <><div class="sec" style="padding-top:18px"><p class="say"><b class="up n">{c.up}</b> of {c.of} signs lean hopeful against their own past, <b class="dn n">{c.dn}</b> lean gloomy.</p><p class="note" style="padding:10px 0 0">Only {d.best.length} of more than a hundred put days in the right order in both halves of history. Averaging them all did not call the direction better.</p></div>
    {best.length ? <Sec title="The ones that held up in tests"><div class="card">{best.map((x) => <Row key={x.id} x={x} d={d} />)}</div></Sec> : null}
    {turn.length ? <Sec title="Turning now"><div class="card">{turn.slice(0, 6).map((x) => <Row key={x.id} x={x} d={d} turn />)}</div><p class="note" style="padding:10px 4px 0">Their change on a year is turning. A turn has not called the S&P 500 by itself.</p></Sec> : null}
    <section class="sec"><header><h2>All the others</h2></header><div class="wide"><Chips of={[['', 'All'], ...gs.map((x) => [x, x])]} v={g} set={setG} /></div><div class="card">{rest.filter((x) => !g || x.group === g).sort((a, b) => b.h - a.h).map((x) => <Row key={x.id} x={x} d={d} />)}</div><p class="note" style="padding:12px 4px 0">The dot shows where today stands in its own past: left is the gloomiest for stocks, right the most hopeful. Readings of {K.dated(d.as_of)}.</p></section></>;
}
