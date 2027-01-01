// Money in and out (Khalid, 2027-01-01: "you should add institutional data such as inflows and outflows"): funds, cash, the large
// managers, company insiders, investors abroad, futures traders and borrowed money. Dollars come in millions.
import { useState } from 'preact/hooks';
import { Chips, Sec, Seg, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { pct } from './lib/fmt.js';
import { billions } from './lib/cash.js';
import { Plot } from './lib/plot.jsx';
import * as K from './lib/marks.js';
import { Bar, chartOf } from './bars.jsx';

const KINDS = [['etf', 'Funds'], ['big', 'Big managers'], ['insiders', 'Insiders'], ['cash', 'Cash'], ['abroad', 'From abroad'], ['futures', 'Futures traders'], ['borrowed', 'Borrowed money']];
const sign = (v) => (v > 0 ? 'up' : v < 0 ? 'dn' : 'flat');
const Money = ({ n, sub, v, max, go, lead }) => <Bar n={n} sub={sub} v={v} max={max} go={go} lead={lead} t={sign(v)} say={K.money(v)} />;
const Two = ({ l }) => <div class="now two">{l.map(([n, v, t, sub]) => <button key={n} disabled><span>{n}</span><b class={'n ' + (t || '')}>{v}</b>{sub ? <small class="mut">{sub}</small> : null}</button>)}</div>;

/* ---------- funds ---------- */
const WHEN = [['w1', 'A day'], ['w5', 'A week'], ['w20', 'A month']];
function Etf({ d, m }) {
  const [w0, set] = useStore('ioSpan', 'w5'), w = WHEN.some((x) => x[0] === w0) ? w0 : 'w5', i = 2 + WHEN.findIndex((x) => x[0] === w), [all, setAll] = useState(false), what = [...d.what].filter((x) => x[i] != null).sort((a, b) => b[i] - a[i]), mw = K.full(what.map((x) => x[i])), mk = K.full(d.kinds.map((x) => x[i])), e = d.ends[w], me = K.full([...e[0], ...e[1]].map((x) => x[2])), total = d.all[i - 1];
  const at = d.d, turn = at && ((+at.slice(5, 7) % 3 === 0 && +at.slice(8) >= 10) || (+at.slice(5, 7) % 3 === 1 && +at.slice(8) <= 9)), fund = (x) => <Money key={x[0]} n={x[1]} sub={`${x[0]}${x[3] == null ? '' : `, ${Math.abs(x[3])}% of the fund`}`} v={x[2]} max={me} go={chartOf(x[0], x[1])} />;
  const show = all || what.length < 14 ? what : [...what.slice(0, 6), ...what.slice(-6)];
  return <><div class="sec" style="padding-top:16px"><Seg of={WHEN} v={w} set={set} /><p class="say" style="margin-top:18px">{total >= 0 ? 'Investors put' : 'Investors took'} {K.money(Math.abs(total), false).replace(' B', ' billion').replace(' M', ' million')} {total >= 0 ? 'into' : 'out of'} exchange-traded funds in {w === 'w1' ? 'a day' : w === 'w5' ? 'a week' : 'a month'}.</p></div>
    <Sec title="By kind of fund"><div class="card">{d.kinds.map((x) => <Money key={x[0]} n={x[0]} sub={`${K.money(x[1], false)} in all`} v={x[i]} max={mk} />)}</div>{turn ? <p class="note" style="padding:10px 4px 0">Around a quarter’s end the largest investors move tens of billions in and out of index funds within days. Much of it goes back.</p> : null}</Sec>
    <Sec title="Where it went"><div class="card">{show.map((x, n) => <Money key={x[0]} n={x[0]} sub={!all && what.length >= 14 && n === 6 ? 'From here on, most money out' : ''} v={x[i]} max={mw} />)}</div>{!all && what.length >= 14 ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); setAll(true); }}>All {what.length}</button></div> : null}</Sec>
    <Sec title="Funds that took in most"><div class="card">{e[0].map(fund)}</div></Sec><Sec title="Funds that lost most"><div class="card">{e[1].map(fund)}</div></Sec>
    <p class="note" style="padding-top:12px">{d.n.toLocaleString('en-US')} funds, {K.dated(d.d)}: shares created less shares taken back, at the fund’s value.</p>
    {m ? <Sec title="Mutual funds and ETFs together"><div class="card">{m.rows.map((x) => <Money key={x[0]} n={x[0]} sub={`${K.money(x[2])} in four weeks`} v={x[1]} max={K.full(m.rows.map((y) => y[1]))} />)}</div><p class="note" style="padding:10px 4px 0">The fund industry’s own weekly count, week to {K.dated(m.d)}.</p></Sec> : null}</>;
}
/* ---------- cash ---------- */
function Cash({ d }) {
  const S = [['w1', 'A week'], ['w4', '4 weeks'], ['w13', '13 weeks'], ['m12', 'A year']], [w, set] = useState('w1'), i = 2 + S.findIndex((x) => x[0] === w), rows = d.rows.filter((x) => x[i] != null), max = K.full(rows.map((x) => x[i])), sp = d.spx[i - 2];
  return <><div class="sec" style="padding-top:16px"><p class="say">{billions(d.rows[0][1])} sits in money market funds, cash parked for the overnight rate.</p><div style="margin-top:16px"><Seg of={S} v={w} set={set} /></div></div>
    <div class="sec" style="padding-top:12px"><div class="card">{sp != null ? <Bar n="S&P 500" sub="For comparison" v={sp} max={Math.abs(sp) * 1.4} lead /> : null}{rows.map((x) => <Money key={x[0]} n={x[0]} sub={`${billions(x[1])} in all`} v={x[i] * 1000} max={max * 1000} />)}</div><p class="note" style="padding:10px 4px 0">Week to {K.dated(d.d)}, the last one out.</p></div>
    <Sec title="Every year since 1996"><div class="card pad"><Plot v={d.years.map(([y, v]) => [`${y}-07-01`, v])} bars h={200} months year color="var(--gold)" say={(v) => (v < 0 ? '−' : '+') + billions(Math.abs(v)).replace('−', '')} words="Money into money market funds each year" /></div></Sec></>;
}
/* ---------- the large managers ---------- */
function Manager({ x }) {
  const act = (l) => l.map((h) => <Money key={h[0] + h[3]} n={h[1]} sub={`${h[0]}${h[3] === 'new' ? ', new' : h[3] === 'closed' || h[3] === 'sold out' ? ', sold all' : ''}`} v={h[2]} max={K.full(l.map((y) => y[2]))} go={chartOf(h[0], h[1])} />);
  return <><div class="sec" style="padding-top:6px"><Two l={[['Stocks it reports', K.money(x.v, false)], ['Bought less sold', x.net == null ? '–' : K.money(x.net), sign(x.net)]]} /></div>
    <Sec title="Largest holdings"><div class="card">{x.top.map((h) => <button class="row" key={h[0]} onClick={chartOf(h[0], h[1])}><span class="m"><b>{h[1]}</b><small>{h[0]}, {K.money(h[2], false)}</small></span><span class="r n"><b>{h[3].toFixed(1)}%</b></span></button>)}</div></Sec>
    {x.buy.length ? <Sec title="Bought most"><div class="card">{act(x.buy)}</div></Sec> : null}{x.sell.length ? <Sec title="Sold most"><div class="card">{act(x.sell)}</div></Sec> : null}<p class="note">Filed {K.dated(x.filed)}. Managers report their US stocks 45 days after a quarter ends, without short positions.</p></>;
}
function Big() {
  const [d, s] = useDoc(K.MANAGERS), [k, set] = useState('smart'), [more, setMore] = useState(10); if (!d) return <Wait s={s} h={90} n={5} />;
  const a = k === 'smart' && d.smart ? d.smart : d, row = (l) => l.map((x) => <Money key={x[0]} n={x[1]} sub={k === 'smart' && d.smart ? `${x[0]}, ${x[3]} bought, ${x[4]} sold` : `${x[0]}, held by ${x[3].toLocaleString('en-US')}`} v={x[2]} max={K.full(l.map((y) => y[2]))} go={chartOf(x[0], x[1])} />), sec = [...d.sectors].sort((x, y) => y[1] - x[1]);
  return <><div class="sec" style="padding-top:16px"><p class="say">{d.n.toLocaleString('en-US')} managers bought {K.money(d.bought, false).replace(' T', ' trillion').replace(' B', ' billion')} and sold {K.money(d.sold, false).replace(' T', ' trillion').replace(' B', ' billion')} in the quarter to {K.dated(d.q)}.</p>{d.smart ? <div style="margin-top:16px"><Seg of={[['smart', `The ${d.smart.n} best known`], ['all', 'Every manager']]} v={k} set={set} /></div> : null}</div>
    <Sec title="Bought most"><div class="card">{row(a.in)}</div></Sec><Sec title="Sold most"><div class="card">{row(a.out)}</div></Sec>
    {k === 'all' ? <><Sec title="Funds they bought"><div class="card">{row(d.ein)}</div></Sec><Sec title="Funds they sold"><div class="card">{row(d.eout)}</div></Sec></> : null}
    <Sec title="By sector, every manager"><div class="card">{sec.map((x) => <Money key={x[0]} n={x[0]} sub={x[2] == null ? '' : `${pct(x[2], 1)} of what they hold`} v={x[1]} max={K.full(sec.map((y) => y[1]))} />)}</div></Sec>
    {d.people ? <Sec title="Manager by manager"><div class="card">{d.people.slice(0, more).map((x) => <button class="row" key={x.n} onClick={() => { buzz(); page(x.n, <Manager x={x} />, { sub: x.g, key: 'manager' }); }}><span class="m"><b>{x.n}</b><small>{x.g}, {K.money(x.v, false)}</small></span><span class={'r n ' + sign(x.net)} style="font-weight:620">{x.net == null ? '' : K.money(x.net)}</span></button>)}</div>{d.people.length > more ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); setMore(999); }}>All {d.people.length}</button></div> : null}</Sec> : null}
    <p class="note" style="padding-top:12px">What managers must report to the SEC, 45 days after each quarter. The next round is due in the middle of February, May, August and November.</p></>;
}
/* ---------- insiders ---------- */
const role = (r) => (/chief exec|ceo/i.test(r) ? 'chief executive' : /10%/.test(r) && !/director/i.test(r) ? 'large owner' : /director/i.test(r) ? 'director' : /cfo|chief fin/i.test(r) ? 'finance chief' : 'insider');
function Insiders({ d }) {
  const row = (x, sell) => <button class="row" key={x[0] + x[3]} onClick={chartOf(x[0], x[1])}><span class="m"><b>{x[1]}</b><small class="wrap">{x[0]}. {x[3]}, {role(x[4])}, {K.short(x[5])}</small></span><span class={'r n ' + (sell ? 'dn' : 'up')} style="font-weight:620">{K.money(x[2], false)}</span></button>;
  const stake = (x) => <button class="row" key={x[0] + x[3] + x[4]} onClick={chartOf(x[0], x[1])}><span class="m"><b>{x[1]}</b><small class="wrap">{x[0]}. {x[3]}, {K.short(x[4])}{x[6] ? `, from ${x[6]}%` : ''}</small></span><span class="r n"><b>{x[2] == null ? '' : `${x[2]}%`}</b><small>{x[5] ? K.money(x[5], false) : ''}</small></span></button>;
  return <><div class="sec" style="padding-top:16px"><p class="say">Company insiders bought {K.money(d.bought, false).replace(' B', ' billion').replace(' M', ' million')} of their own stock since {K.dated(d.from)} and sold {K.money(d.sold, false).replace(' B', ' billion').replace(' M', ' million')}.</p><p class="note" style="padding:8px 0 0">Selling is normal, much of their pay comes in stock. Buying with their own money is the rarer sign.</p></div>
    <Sec title="Largest purchases"><div class="card">{d.buys.map((x) => row(x))}</div></Sec>{d.stakes.length ? <Sec title="New stakes that seek influence"><div class="card">{d.stakes.map(stake)}</div><p class="note" style="padding:10px 4px 0">Holders of more than 5% who may press the company to change.</p></Sec> : null}
    {d.raised.length ? <Sec title="Large holders who bought more"><div class="card">{d.raised.map(stake)}</div></Sec> : null}<Sec title="Largest sales"><div class="card">{d.sells.map((x) => row(x, true))}</div></Sec><p class="note" style="padding-top:12px">SEC filings up to {K.dated(d.d)}.</p></>;
}
/* ---------- from abroad, futures, borrowed money ---------- */
function Abroad({ d }) {
  const S = [['1', 'A month'], ['2', '3 months'], ['3', 'A year']], [w, set] = useState('3'), i = +w, max = K.full(d.rows.map((x) => x[i])), b = (v) => K.money(v * 1000);
  return <><div class="sec" style="padding-top:16px"><p class="say">What investors outside the US bought of its stocks and bonds, less what they sold.</p><div style="margin-top:16px"><Seg of={S} v={w} set={set} /></div></div>
    <div class="sec" style="padding-top:12px"><div class="card">{d.rows.map((x) => <Bar key={x[0]} n={x[0]} v={x[i]} max={max} t={sign(x[i])} say={b(x[i])} />)}</div><p class="note" style="padding:10px 4px 0">{K.month(d.m)}, the newest month the Treasury has published.</p></div>
    {[['equity', 'US stocks, over twelve months'], ['treas', 'Treasuries, over twelve months']].map(([k, t]) => (d.line[k] && d.line[k].length > 5 ? <Sec key={k} title={t}><div class="card pad"><Plot v={d.line[k].map(([m, v]) => [m + '-15', v])} zero mid={0} months color={k === 'equity' ? 'var(--up)' : 'var(--blue)'} say={(v) => b(v)} words={t} /></div></Sec> : null))}
    <Sec title="Who holds Treasury notes and bonds"><div class="card">{d.own.map((x) => <div class="row" key={x[0]}><span class="m"><b>{x[0]}</b><small>{x[3] == null ? '' : `${b(x[3])} in a year`}</small></span><span class="r n"><b>{billions(x[1])}</b></span></div>)}</div><p class="note" style="padding:10px 4px 0">By where the account is kept; London and Brussels hold for others.</p></Sec></>;
}
function Futures({ d }) {
  return <><div class="sec" style="padding-top:16px"><p class="say">Where large speculators stand against the last three years: far right is their most bullish, far left their most bearish.</p></div>
    <div class="sec" style="padding-top:14px"><div class="card">{d.rows.map((x) => <div class="row nr" key={x[0]}><span class="m"><b>{x[0]}</b><small class="wrap">{K.stance(x[3])}. {x[5] == null ? '' : `${Math.abs(x[5]).toLocaleString('en-US')} ${x[5] >= 0 ? 'bought' : 'sold'} in four weeks`}{x[6] ? `, turned ${x[6]} this week` : ''}</small><span class="plc" aria-hidden="true"><i style={{ left: `${Math.max(2, Math.min(98, x[3]))}%`, background: x[3] >= 90 || x[3] <= 10 ? 'var(--gold)' : undefined }} /></span></span><span class="r"><strong class={'n ' + sign(x[1])}>{x[1] < 0 ? '−' : '+'}{Math.abs(x[1]).toLocaleString('en-US')}</strong><small>contracts</small></span></div>)}</div>
      <p class="note" style="padding:10px 4px 0">The regulator’s weekly report, positions of {K.dated(d.d)}. A crowded side has less money left to join it.</p></div></>;
}
function Borrowed({ d }) {
  const v = d.line[1].map((x, i) => { const t = new Date(Date.UTC(+d.line[0].slice(0, 4), +d.line[0].slice(5, 7) - 1 + i, 28)); return [t.toISOString().slice(0, 10), x]; }), y = v.map(([t, x], i) => [t, i >= 12 ? (x / v[i - 12][1] - 1) * 100 : null]), [k, set] = useState('level'), t = d.three;
  return <><div class="sec" style="padding-top:16px"><p class="say">Investors owe their brokers {billions(d.debt)}, {Math.abs(d.yoy).toFixed(0)}% {d.yoy >= 0 ? 'more' : 'less'} than a year before{d.off < -1 ? ` and ${Math.abs(d.off).toFixed(0)}% under the record of ${K.month(d.record.month)}` : ''}.</p></div>
    <Sec title="Money borrowed to buy stocks"><div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div><div class="card pad"><Plot key={k} v={k === 'level' ? v : y} h={210} months zero={k === 'year'} mid={k === 'year' ? 0 : undefined} color={k === 'level' ? 'var(--violet)' : 'var(--gold)'} say={(x) => (k === 'level' ? billions(x) : pct(x, 0))} words="Margin debt since 1997" /></div><p class="note" style="padding:10px 4px 0">{K.month(d.m)}, FINRA. Borrowing that grows by more than half in a year has come near past tops.</p></Sec>
    {t && t.bull ? <Sec title="Funds that triple the market’s move"><div class="card">{[['Bets on a rise', t.bull], ['Bets on a fall', t.bear]].filter((x) => x[1]).map(([n, x]) => <div class="row" key={n}><span class="m"><b>{n}</b><small>{K.money(x[0], false)} in all, {K.money(x[2])} in a week</small></span><span class={'r n ' + sign(x[3])}><b>{K.money(x[3])}</b><small>in a month</small></span></div>)}</div></Sec> : null}</>;
}
export function Flows() {
  const [d, s] = useDoc(K.INFLOWS), [k0, set] = useStore('ioKind', 'etf'); if (!d) return <Wait s={s} h={120} n={4} />;
  const of = KINDS.filter(([x]) => x === 'big' || d[x]), k = of.some((x) => x[0] === k0) ? k0 : 'etf';
  return <><div style="padding-top:12px"><Chips of={of} v={k} set={set} gold /></div><div key={k}>{k === 'etf' ? <Etf d={d.etf} m={d.mutual} /> : k === 'big' ? <Big /> : k === 'insiders' ? <Insiders d={d.insiders} /> : k === 'cash' ? <Cash d={d.cash} /> : k === 'abroad' ? <Abroad d={d.abroad} /> : k === 'futures' ? <Futures d={d.futures} /> : <Borrowed d={d.borrowed} />}</div></>;
}
