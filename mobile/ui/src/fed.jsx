// The repo market, what the Fed lends, what it buys and what it owns (Khalid, 2027-01-01: "Repo market and rever repo and sofr overnight activity i
// wanna pick any spikes also icon for fed lending in repo market ... fed individual lending and total so far ... daily buying amount and total amount",
// "Also add swaps", "Also add Discount Window borrowing and emergency liquidity facility loans", "And different Securities held outright metrics").
// The New York Fed's operations, the Federal Reserve's weekly release and the Treasury's auctions: official figures, all free to show.
import { useState } from 'preact/hooks';
import { Chips, Sec, Seg, Skel, Spark, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { set as keep, useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { Plot } from './lib/plot.jsx';
import { MONEYDOC, send } from './money.jsx';
import * as F from './lib/fed.js';

// A name, a figure and a bar from the left.
const Meter = ({ n, sub, v, w, hue, go }) => <button class="row io" disabled={!go} onClick={go}><span class="m"><b>{n}</b>{sub ? <small>{sub}</small> : null}</span><span class="r"><b class="n">{v}</b><i class="two"><u style={{ left: 0, width: `${w > 0 ? Math.max(2, Math.min(100, 100 * w)) : 0}%`, background: hue }} /></i></span></button>;
const Note = ({ children }) => <p class="note" style="padding:10px 4px 0">{children}</p>;
const Line = ({ n, sub, v, s2, go, big }) => <button class="row wr" disabled={!go} onClick={go}><span class="m"><b>{n}</b>{sub ? <small class="wrap">{sub}</small> : null}</span><span class="r n"><b style={big ? 'font-size:19px' : ''}>{v}</b>{s2 ? <small>{s2}</small> : null}</span></button>;
// A list that opens whole: the first few, then everything.
function Some({ l, n = 6, word, children }) {
  const [all, set] = useState(false);
  return <><div class="card">{(all ? l : l.slice(0, n)).map(children)}</div>{l.length > n ? <div class="acts" style="padding-top:12px"><button class="btn line" onClick={() => { buzz(); set(!all); }}>{all ? 'Show fewer' : `All ${l.length} ${word}`}</button></div> : null}</>;
}
// A long line of one reading a week, and against the year before.
function Long({ id, title, color = 'var(--blue)', say = F.bil, year = (v) => `${F.moved(v)} on a year` }) {
  const [d, s] = useDoc(F.line(id)), [k, set] = useState('level'), v = d ? F.weekly(d, k === 'year') : null;
  return <Sec title={title || (d ? `Since ${d.from.slice(0, 4)}` : 'The whole record')}><div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div>{v && v.length > 2 ? <div class="card pad"><Plot key={k} v={v} h={220} zero={k !== 'year' && say === F.bil} mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : color} say={k === 'year' ? year : say} words={`${d.n} since ${d.from.slice(0, 4)}`} /></div> : d ? <p class="note" style="padding:0 4px">Too short for a year’s change.</p> : <Wait s={s} h={240} n={1} />}{d ? <Note>{d.note}</Note> : null}</Sec>;
}
const Big = ({ v, children }) => <div class="sec" style="padding-top:6px"><div class="big2"><strong class="n">{v}</strong><span>{children}</span></div></div>;
// The highest day of every year, as bars.
const Years = ({ l, title, note, color = 'var(--blue)' }) => <Sec title={title}><div class="card pad"><Plot v={l.map((y) => [`${y[0]}-07-01`, y[1]])} bars year color={color} say={F.bil} words={title} /></div>{note ? <Note>{note}</Note> : null}</Sec>;

/* ---------- repo and SOFR ---------- */
export function Repo() {
  const [d, s] = useDoc(F.REPO), [l] = useDoc(F.LEND), [m] = useDoc(MONEYDOC), [k, set] = useState('year'), [q, setQ] = useState('rate'); if (!d) return <Wait s={s} h={170} n={3} />;
  const g = F.mid(d), hot = new Set(d.year.map((x) => x[0])), list = k === 'year' ? d.top : d.ever, max = Math.max(...list.map((x) => x[2]).sort((a, b) => b - a).slice(k === 'ever' ? 1 : 0)), last = d.fan[d.fan.length - 1];
  return <>
    <div class="sec"><p class="say">{F.repoSaid(d)}</p></div>
    <Sec title="SOFR against the Fed’s target"><div class="card pad"><Plot v={g} bars h={200} hot={(x) => hot.has(x[0])} color="var(--blue)" say={(v) => `${F.points(v)} points`} words="SOFR less the middle of the Fed's range, by day" /></div><Note>How far the overnight rate stood above the middle of the Fed’s range, in points. Red days are spikes: far above the usual of the sixty days before, by 0.08 or more.</Note></Sec>
    <Sec title="Spikes"><div style="margin-bottom:12px"><Seg of={[['year', 'Last 12 months'], ['ever', `Since ${d.since.slice(0, 4)}`]]} v={k} set={set} /></div><div class="card">{list.map((x) => <Meter key={x[0]} n={F.when(x[0], d.d)} sub={F.WHY[x[3]]} v={F.points(x[2])} w={x[2] / max} hue="var(--dn)" />)}</div><Note>The {k === 'year' ? 'largest jumps of the last 12 months, spikes or not' : 'largest spikes on record'}: points above the usual of the sixty days before.</Note></Sec>
    <Sec title="Spikes each year"><div class="card pad"><Plot v={years(d.count).map((x) => [`${x[0]}-07-01`, x[1]])} bars year color="var(--dn)" say={(v) => `${v} day${v === 1 ? '' : 's'}`} words="Days with a spike, by year" /></div></Sec>
    <Sec title="The rate itself" {...(m ? send(m, 'repo') : {})}><div style="margin-bottom:12px"><Seg of={[['rate', 'SOFR'], ['top', 'Dearest loans'], ['low', 'Cheapest loans']]} v={q} set={setQ} /></div><div class="card pad"><Plot key={q} v={d.fan.map((x) => [x[0], x[q === 'rate' ? 3 : q === 'top' ? 5 : 1]])} band={[d.low, d.high]} color={q === 'top' ? 'var(--dn)' : q === 'low' ? 'var(--up)' : 'var(--blue)'} say={(v) => v.toFixed(2) + '%'} words="The overnight rate with the Fed's range" /></div><Note>{q === 'rate' ? 'SOFR, what it costs to borrow cash overnight against Treasuries. The shaded band is the Fed’s range.' : q === 'top' ? `One dollar in a hundred paid this much or more, ${last[5].toFixed(2)}% on ${F.short(last[0])}. This is where a shortage shows first.` : 'One dollar in a hundred paid this little or less.'}</Note></Sec>
    <Long id="gap" color="var(--dn)" say={(v) => `${F.points(v)} points`} year={(v) => `${F.points(v)} on a year`} />
    {l ? <Sec title="Reverse repo" more="All of it" on={() => open('rrp', l)}><div class="card pad"><Plot v={l.rrp.days} bars color="var(--gold)" say={F.bil} words="Cash parked at the Fed overnight, by day" /></div><Note>Cash that money funds park at the Fed overnight: {F.bil(l.rrp.last[1])} on {F.short(l.rrp.last[0])}{l.rrp.n ? `, from ${l.rrp.n} of them` : ''}. It jumps at the ends of quarters.</Note></Sec> : null}
    <Sec title="Other overnight rates"><div class="card">{d.ladder.map((x) => <Line key={x[0]} n={x[1].replace(/^SOFR: all Treasury repo$/, 'SOFR, all Treasury repo')} sub={`${x[5] ? F.bil(x[5]) + ', ' : ''}${F.short(x[2])}`} v={`${x[3].toFixed(2)}%`} s2={x[4] == null ? '' : Math.abs(x[3] - x[4]) < 0.005 ? 'no change' : F.points((x[3] - x[4]) * 100)} />)}</div></Sec>
    <Sec title="Under the surface"><div class="card">{d.more.map((x) => <Line key={x[0]} n={x[1]} sub={x[6] == null ? F.short(x[3]) : `${F.short(x[3])}, a year ago ${F.unit(x[2], x[6])}`} v={F.unit(x[2], x[4])} />)}</div><Note>Gaps are in points, the rest in dollars. B is billion, T is trillion.</Note></Sec>
    {m ? <><Sec title="Borrowed each night"><div class="card pad"><Plot v={m.repo.vol} color="var(--violet)" say={F.bil} words="Overnight repo volume" /></div></Sec>
      <Sec title="Deliveries that failed" {...send(m, 'fails')}><div class="card pad"><Plot v={m.repo.fails} color="var(--dn)" zero say={F.bil} words="Treasuries dealers did not deliver on time" /></div><Note>Treasuries that dealers did not hand over on time, week by week. Jumps mean a bond is hard to find.</Note></Sec></> : null}</>;
}
const years = (l) => { const m = new Map(l), out = []; for (let y = +l[0][0]; y <= new Date().getFullYear(); y++) if (m.has(String(y)) || y < new Date().getFullYear()) out.push([String(y), m.get(String(y)) || 0]); return out; };

/* ---------- the Fed's lending ---------- */
const Loan = ({ x, now }) => <div class="row wr"><span class="m"><b>{F.when(x.d, now)}</b><small class="wrap">{F.behind(x.by)}. Due {F.short(x.due)}, {F.nights(x.d, x.due) === 1 ? 'one night' : `${F.nights(x.d, x.due)} nights`}{x.rate != null ? `, at ${x.rate.toFixed(2)}%` : ''}</small></span><span class="r n"><b>{F.bil(x.bn)}</b></span></div>;
const Totals = ({ l, one, since }) => <div class="card">{l.map((x) => <Line key={x[0]} n={F.since(x, since)} sub={`${x[3].toLocaleString('en-US')} ${one}${x[3] === 1 ? '' : 's'}`} v={F.bil(x[2])} />)}</div>;
function RepoLoans({ d }) {
  const r = d.repo, y = r.years;
  return <><Big v={F.bil(r.now)}>out now. The last repo was on {F.named(r.day.d)}: {F.bil(r.day.bn)}</Big>
    <Sec title="Lent each day"><div class="card pad"><Plot v={r.days} bars hot={(x) => x[1] >= 1} color="var(--dn)" say={F.bil} words="Repo loans of the Fed by day" /></div><Note>The Fed’s standing offer to lend cash overnight against bonds. It is there every morning and afternoon, and banks and dealers use it when cash elsewhere costs more.</Note></Sec>
    <Sec title="Each loan"><Some l={r.recent} word="loans">{(x, i) => <Loan key={i} x={x} now={d.today} />}</Some><Note>Tests under $50 million are left out.</Note></Sec>
    <Sec title="Lent so far"><Totals l={r.lent} one="loan" since={r.sum[1]} /><Note>Every loan counted once. Most last one night and are paid back, so this is not money still out.</Note></Sec>
    <Long id="repo" color="var(--dn)" />
    <Sec title="Lent in each year"><div class="card pad"><Plot v={y.filter((x) => x[5] != null).map((x) => [`${x[0]}-07-01`, x[5]])} bars year color="var(--blue)" say={F.bil} words="Repo loans added up by year" /></div><Note>Since July 2000. Until 2008 the Fed lent this way every day to steer rates.</Note></Sec>
    {r.foreign.peak ? <Sec title="To foreign central banks"><div class="card pad"><p class="why">{F.bil(r.foreign.bn)} on {F.short(r.foreign.d)}. The most was {F.bil(r.foreign.peak[0])} on {F.full(r.foreign.peak[1])}.</p></div></Sec> : null}<div style="height:26px" /></>;
}
function Parked({ d }) {
  const r = d.rrp;
  return <><Big v={F.bil(r.last[1])}>parked at the Fed on {F.named(r.last[0])}{r.rate != null ? `, earning ${r.rate.toFixed(2)}%` : ''}</Big>
    <Sec title="Each day"><div class="card pad"><Plot v={r.days} bars color="var(--gold)" say={F.bil} words="Reverse repo by day" /></div><Note>The reverse repo: cash the Fed takes in overnight from money funds and others. Near zero means there is no spare cash left outside the banks.</Note></Sec>
    <Long id="rrp" color="var(--gold)" /><Years l={r.years.map((y) => [y[0], y[3]])} title="Highest day of each year" color="var(--gold)" />
    <Sec title="From foreign central banks"><div class="card"><Line n="Parked now" sub={`Week to ${F.short(r.foreign.d)}`} v={F.bil(r.foreign.bn)} s2={`${F.moved(r.foreign.w52)} on a year`} /><Line n="The most" sub={F.full(r.foreign.peak[1])} v={F.bil(r.foreign.peak[0])} /></div><Note>They keep their own account at the Fed, so it is left out of the charts above.</Note></Sec><div style="height:26px" /></>;
}
function Swaps({ d }) {
  const w = d.swaps, name = (n) => (w.banks.find((b) => b.n === n) || { c: n }).c, max = Math.max(...w.banks.map((b) => b.peak[0]));
  return <><Big v={F.bil(w.now)}>lent to other central banks now</Big>
    <Sec title="Still out"><div class="card">{w.out.length ? w.out.map((x, i) => <Line key={i} n={name(x[0])} sub={`${x[0]}. Paid out ${F.short(x[2])}, due ${F.short(x[3])}, at ${x[4].toFixed(2)}%`} v={F.bil(x[1])} />) : <div class="row"><div class="m"><b>Nothing</b></div></div>}</div><Note>The Fed hands another central bank dollars against its currency, and that bank lends them on to its own banks. It grows when dollars are hard to get abroad.</Note></Sec>
    <Sec title="Each loan"><Some l={w.recent} word="loans">{(x, i) => <Line key={i} n={F.when(x[0], d.today)} sub={`${name(x[1])}. Due ${F.short(x[4])}${x[5] != null ? `, at ${x[5].toFixed(2)}%` : ''}`} v={F.bil(x[2])} />}</Some></Sec>
    <Sec title="By central bank"><div class="card">{w.banks.map((b) => <Meter key={b.n} n={b.c} sub={`${F.bil(b.now)} now. Most on ${F.full(b.peak[1])}`} v={F.tiny(b.peak[0])} w={b.peak[0] / max} hue="var(--blue)" />)}</div><Note>The bar is the most each ever owed at once.</Note></Sec>
    <Sec title="Lent so far"><Totals l={w.lent} one="loan" since={w.sum && w.sum[1]} /><Note>Every loan counted once, paid back or not.</Note></Sec>
    <Long id="swaps" /><div style="height:26px" /></>;
}
const Waves = ({ l }) => <div class="card">{l.map((x) => <Line key={x.d} n={F.wave(x)} sub={`${x.weeks > 1 ? `Highest on ${F.full(x.d)}. ` : ''}Usual before: ${F.bil(x.usual)}`} v={F.bil(x.bn)} />)}</div>;
function Window({ d }) {
  const w = d.window;
  return <><Big v={F.bil(w.bn)}>on {F.named(w.d)}, <b class={'n ' + (w.w1 > 0 ? 'dn' : 'up')} style="font-weight:600">{F.moved(w.w1)}</b> in a week, <b class="n" style="font-weight:600">{F.moved(w.w52)}</b> on a year</Big>
    <div class="sec"><p class="why">{F.windowSaid(w)} The Fed gives this once a week, for Wednesday. Which banks borrowed comes out about two years later.</p></div>
    <Long id="window" color="var(--dn)" />
    <Sec title="When borrowing jumped"><Waves l={w.waves} /><Note>At least $1 billion and twice the usual of the year before. A wave that lasts is one line.</Note></Sec>
    <Sec title="Who can borrow"><div class="card">{w.parts.map((p) => <Line key={p[0]} n={p[1]} sub={{ primary: 'Primary credit', secondary: 'Secondary credit', seasonal: 'Seasonal credit' }[p[0]]} v={F.bil(p[2])} />)}{w.rate ? <Line n="What it costs" sub={`Since ${F.full(w.rate[2])}`} v={`${w.rate[0].toFixed(2)}%`} /> : null}</div></Sec>
    <Years l={w.years} title="Highest week of each year" color="var(--dn)" /><div style="height:26px" /></>;
}
function Program({ p }) { return <><Big v={F.bil(p.peak[0])}>at most, on {F.full(p.peak[1])}. {p.now >= 0.0005 ? `${F.bil(p.now)} still out` : 'Nothing is out now'}</Big><div class="sec"><p class="why">{p.say}</p></div><Long id={'p-' + p.id} title="Week by week" color="var(--violet)" /><div style="height:26px" /></>; }
function Rescue({ d }) {
  const r = d.rescue, l = [...d.programmes].sort((a, b) => b.now - a.now || b.peak[0] - a.peak[0]), max = Math.max(...l.map((p) => p.peak[0]));
  return <><Big v={F.bil(r.bn)}>still out on {F.named(r.d)}. The most was {F.bil(r.peak[0])} on {F.full(r.peak[1])}</Big>
    <Long id="rescue" color="var(--violet)" title="All of them together" />
    <Sec title="Each program"><div class="card">{l.map((p) => <Meter key={p.id} n={p.n} sub={`${p.era}. ${p.now >= 0.0005 ? `${F.bil(p.now)} still out` : 'Paid back'}`} v={F.tiny(p.peak[0])} w={p.peak[0] / max} hue="var(--violet)" go={() => { buzz(); page(p.n, <Program p={p} />, { sub: p.era, key: 'program' }); }} />)}</div><Note>The bar is the most each ever had out. Where a program of 2020 bought through a company of its own, this is the Fed’s loan to it, without the Treasury’s money. Weekly, for Wednesday.</Note></Sec>
    <Sec title="The three waves"><Waves l={r.waves} /></Sec><div style="height:26px" /></>;
}
const PAGES = { repo: ['The Fed’s repo loans', RepoLoans], rrp: ['Reverse repo', Parked], swaps: ['Dollar swaps', Swaps], window: ['Discount window', Window], rescue: ['Emergency programs', Rescue] };
const HUE = { repo: 'var(--dn)', window: 'var(--gold)', swaps: 'var(--blue)', rescue: 'var(--violet)' };
function open(k, d) { const [t, P] = PAGES[k]; buzz(); page(t, <P d={d} />, { key: 'fed-' + k, sub: 'New York Fed and Federal Reserve' }); }
export function Lending() {
  const [d, s] = useDoc(F.LEND); if (!d) return <Wait s={s} h={170} n={3} />;
  const o = F.owed(d), max = Math.max(...o.rows.map((r) => r.v), 0.001);
  return <>
    <div class="sec"><p class="say">{F.lendSaid(d)}</p></div>
    <Sec title="Lent out now"><div class="card">{o.rows.map((r) => <Meter key={r.k} n={r.n} sub={r.sub} v={F.tiny(r.v)} w={r.v >= 0.0005 ? r.v / max : 0} hue={HUE[r.k]} go={() => open(r.k, d)} />)}<Line n="All together" v={F.tiny(o.sum)} big /></div><Note>Tap one for every loan and its history. Repo and swaps are known each day, the other two once a week, for Wednesday.</Note></Sec>
    <Sec title="Repo loans by day" more="Each loan" on={() => open('repo', d)}><div class="card pad"><Plot v={d.repo.days} bars hot={(x) => x[1] >= 1} color="var(--dn)" say={F.bil} words="Repo loans of the Fed by day" /></div></Sec>
    <Sec title="Latest repo loans"><div class="card">{d.repo.recent.slice(0, 4).map((x, i) => <Loan key={i} x={x} now={d.today} />)}</div></Sec>
    <Sec title="Lent in repo so far"><Totals l={d.repo.lent} one="loan" since={d.repo.sum[1]} /><Note>Every loan counted once. Nearly all last one night and are paid back.</Note></Sec>
    <Sec title="The other way round"><div class="card"><Line n="Cash parked at the Fed" sub={`Reverse repo, ${F.short(d.rrp.last[0])}`} v={F.bil(d.rrp.last[1])} go={() => open('rrp', d)} /></div></Sec>
    <Sec title="In past crises"><div class="card">{d.crises.map((c) => <div class="row wr" key={c.n}><span class="m"><b>{c.n}</b><small class="wrap">{F.month(c.from)} to {F.month(c.to)}. {[['repo', 'Repo'], ['swaps', 'Swaps']].filter(([k]) => c[k] && c[k][0] >= 0.5).map(([k, n]) => `${n} ${F.tiny(c[k][0])}`).join(', ') || 'Little was lent'}{c.spx ? `. S&P 500 fell as much as ${Math.abs(c.spx).toFixed(0)}%` : ''}</small></span></div>)}</div><Note>The highest day of each.</Note></Sec></>;
}

/* ---------- the Fed's buying ---------- */
const WHO = [['market', 'Bought'], ['auction', 'At auctions'], ['treasury', 'By the Treasury']];
function Market({ b }) {
  const now = b.today;
  return <><div class="sec"><p class="say">{F.buySaid(b)}</p></div>
    <Sec title="Bought each day"><div class="card pad"><Plot v={b.days.map((x) => [x[0], x[1]])} bars color="var(--up)" say={F.bil} words="Treasuries the Fed bought, by day" /></div><Note>New buying: the New York Fed buys these from dealers, in the market and not at auctions.</Note></Sec>
    <Sec title="Total so far"><div class="card">{F.spans(b).map((t) => <Line key={t.id} n={t.n} sub={`${t.ops.toLocaleString('en-US')} purchases and sales${t.sold >= 0.5 ? `, ${F.bil(t.sold)} sold` : ''}`} v={F.bil(t.v)} />)}</div></Sec>
    <Sec title="Each purchase"><Some l={b.recent.filter((x) => x.side === 1)} word="purchases">{(x) => <Line key={x.id} n={F.when(x.d, now)} sub={`${x.k === 'bill' ? 'Bills' : 'Notes and bonds'} due ${F.full(x.lo)} to ${F.full(x.hi)}${x.cover ? `. Dealers offered ${x.cover} times as much` : ''}`} v={F.bil(x.bn)} />}</Some></Sec>
    {b.plan.rows.length ? <Sec title="This month’s plan"><div class="card">{b.plan.rows.map((x) => <Line key={x[0]} n={F.named(x[0])} sub={F.sector(x[3])} v={F.bil(x[1])} s2={x[2] === 'done' ? 'Bought' : 'To come'} />)}</div><Note>{F.bil(b.plan.total)} from {F.short(b.plan.from)} to {F.short(b.plan.to)}{b.plan.amounts && b.plan.amounts.reserve ? `: about ${F.bil(b.plan.amounts.reserve)} to keep bank reserves ample and ${F.bil(b.plan.amounts.reinvest)} to replace mortgage bonds that were paid off` : ''}.</Note></Sec> : null}
    <Sec title="Month by month since 2005"><div class="card pad"><Plot v={b.months.map((x) => [x[0] + '-15', x[1]])} bars months color="var(--up)" say={F.bil} words="Treasuries the Fed bought, by month" /></div></Sec>
    <Sec title="Each time it bought"><div class="card">{b.programmes.map((p) => <Line key={p[0]} n={p[0]} sub={`${F.month(p[1])} to ${p[2] ? F.month(p[2]) : 'now'}${p[4] >= 0.5 ? `, ${F.bil(p[4])} sold` : ''}`} v={F.bil(p[3])} />)}</div></Sec></>;
}
function Taken({ b }) {
  const [d, s] = useDoc(F.ROLLED), [k, set] = useState('months'), l = d ? d.days : b.rolled, y = d && d.years[d.years.length - 1], p = d && d.years[d.years.length - 2];
  return <><div class="sec"><p class="say">At {F.named(l[0][0])}’s auction{l[0][2].length > 1 ? 's' : ''} the Fed took {F.bil(l[0][1])}. It replaces what it held and was paid back for, so it is not new buying.</p></div>
    <Sec title="Taken each auction day"><div class="card pad"><Plot v={[...l].reverse().map((x) => [x[0], x[1]])} bars color="var(--blue)" say={F.bil} words="What the Fed took at Treasury auctions, by day" /></div></Sec>
    <Sec title="Each day"><Some l={l} word="days">{(x) => <Line key={x[0]} n={F.when(x[0], b.today)} sub={x[2].map((t) => `${t[0].replace(/-([WYDM])/g, (m) => m.toLowerCase())} ${F.tiny(t[1])}`).join(', ')} v={F.bil(x[1])} />}</Some></Sec>
    {d ? <><Sec title="Total so far"><div class="card"><Line n={`In ${y[0]}`} sub={`${y[2]} auction days`} v={F.bil(y[1])} />{p ? <Line n={`In ${p[0]}`} sub={`${p[2]} auction days`} v={F.bil(p[1])} /> : null}<Line n={`Since ${F.month(d.from)}`} v={F.bil(d.years.reduce((a, x) => a + x[1], 0))} /></div></Sec>
      <Sec title={`Since ${d.from.slice(0, 4)}`}><div style="margin-bottom:12px"><Seg of={[['months', 'By month'], ['years', 'By year']]} v={k} set={set} /></div><div class="card pad"><Plot key={k} v={d[k].map((x) => [k === 'years' ? x[0] + '-07-01' : x[0] + '-15', x[1]])} bars months={k === 'months'} year={k === 'years'} color="var(--blue)" say={F.bil} words="What the Fed took at Treasury auctions" /></div></Sec></> : s && s.err ? null : <Skel h={220} />}
    {b.due.weeks.length ? <Sec title="Falling due next"><div class="card">{b.due.weeks.slice(0, 6).map((x) => <Line key={x[0]} n={`Week of ${F.short(x[0])}`} v={F.bil(x[1] + x[2])} />)}</div><Note>The Fed rolls this into new auctions.</Note></Sec> : null}</>;
}
function Theirs() {
  const [d, s] = useDoc(F.ROLLED), b = d && d.buyback; if (!d) return <Wait s={s} h={170} n={3} />; if (!b) return <p class="note" style="padding-top:20px">No buybacks are on record.</p>;
  return <><div class="sec"><p class="say">The Treasury itself bought back {F.bil(b.days[0][1])} of its bonds on {F.named(b.days[0][0])}. This is not the Fed.</p></div>
    <Sec title="Each buyback day"><div class="card pad"><Plot v={[...b.days].reverse().map((x) => [x[0], x[1]])} bars color="var(--violet)" say={F.bil} words="Bonds the Treasury bought back, by day" /></div><Note>The Treasury buys older bonds from investors so they trade more easily, and pays with new ones.</Note></Sec>
    <Sec title="Total so far"><div class="card">{[...b.years].reverse().map((y) => <Line key={y[0]} n={`In ${y[0]}`} sub={`${y[2]} buyback${y[2] === 1 ? '' : 's'}`} v={F.bil(y[1])} />)}<Line n={`Since ${F.month(b.from)}`} sub={`${b.n} buybacks`} v={F.bil(b.total)} /></div></Sec>
    <Sec title="Each one"><Some l={b.days} word="buybacks">{(x, i) => <Line key={i} n={F.full(x[0])} sub={`${x[3] ? `Due in ${String(x[3]).replace(/(\d+)Y/g, '$1 years').replace(/(\d+)Mo?\b/g, '$1 months')}. ` : ''}${x[2] ? `${F.bil(x[2])} offered` : ''}`} v={F.bil(x[1])} />}</Some></Sec></>;
}
export function Buying() {
  const [b, s] = useDoc(F.BUY), [k, set] = useStore('buyWho', 'market'); if (!b) return <Wait s={s} h={170} n={3} />;
  return <><div class="sec" style="padding-top:18px"><Seg of={WHO} v={WHO.some((x) => x[0] === k) ? k : 'market'} set={set} /></div>{k === 'auction' ? <Taken b={b} /> : k === 'treasury' ? <Theirs /> : <Market b={b} />}</>;
}

/* ---------- what the Fed owns ---------- */
const C = ['var(--blue)', 'var(--up)', 'var(--gold)', '#ff8a5c', 'var(--violet)', 'var(--mut)'];
function Owned({ r, d }) {
  const [h, s] = useDoc(F.part(r.id)), [k, set] = useState('level'), v = h ? F.monthly(h.h, k === 'year') : null;
  return <><Big v={F.bil(r.v)}><b class="n" style="font-weight:600">{F.moved(r.c[4])}</b> on a year{r.share != null && r.id !== 'WSHOSHO' ? `, ${r.share}% of everything held outright` : ''}</Big>
    <Sec title="Since the record began"><div style="margin-bottom:12px"><Seg of={[['level', 'Level'], ['year', 'Change on a year']]} v={k} set={set} /></div>{v && v.length > 2 ? <div class="card pad"><Plot key={k} v={v} h={220} months zero={k === 'level'} mid={k === 'year' ? 0 : undefined} color={k === 'year' ? 'var(--gold)' : 'var(--blue)'} say={(x) => (k === 'year' ? `${F.moved(x)} on a year` : F.bil(x))} words={`${r.n} since ${v[0][0].slice(0, 4)}`} /></div> : <Wait s={s} h={240} n={1} />}<Note>Month ends.{r.hi ? ` The most was ${F.bil(r.hi[0])} on ${F.full(r.hi[1])}.` : ''}</Note></Sec>
    {h && h.wk.length > 2 ? <Sec title="Week by week"><div class="card pad"><Plot v={h.wk} bars color="var(--up)" hot={(x) => x[1] < 0} say={F.moved} words="Change each week" /></div></Sec> : null}
    <Sec title="Change"><div class="card">{d.spans.map((q, i) => (r.c[i] == null ? null : <div class="row cl" key={q}><span class="m">{F.WEEK[q]}</span><span class={'r n ' + (r.c[i] > 0.0005 ? 'up' : r.c[i] < -0.0005 ? 'dn' : '')} style="font-weight:600">{F.moved(r.c[i])}</span></div>))}</div></Sec>
    {h && h.y.length ? <Sec title="Each year"><div class="card">{[...h.y].reverse().map((y) => <div class="row cl" key={y[0]}><span class="t">{y[0]}</span><span class="m">{F.bil(y[1])}</span><span class={'r n ' + (y[2] > 0 ? 'up' : y[2] < 0 ? 'dn' : '')}>{y[2] == null ? '' : F.moved(y[2])}</span></div>)}</div></Sec> : null}<div style="height:26px" /></>;
}
export function Holdings() {
  const [d, s] = useDoc(F.HELD), [g0, set] = useStore('heldGroup', 'tot'); if (!d) return <Wait s={s} h={76} n={7} />;
  const g = d.groups.some((x) => x[0] === g0) ? g0 : 'tot', all = d.rows[0], sum = d.parts.reduce((a, x) => a + x[1], 0), t = d.rows.find((r) => r.id === 'WSHOTSL'), m = d.rows.find((r) => r.id === 'WSHOMCB'), grew = (r) => `${F.bil(Math.abs(r.c[4]))} ${r.c[4] > 0 ? 'more' : 'less'}`;
  return <><div class="sec"><p class="say">The Fed owns {F.bil(all.v)} of bonds outright{t && m ? `. Over a year it has ${grew(t)} Treasuries and ${grew(m).replace('less', 'fewer')} mortgage bonds` : ''}.</p>
    <div class="who" style="margin-top:18px">{d.parts.map((x, i) => <i key={x[0]} style={{ width: 100 * x[1] / sum + '%', background: C[i] }} />)}</div>
    <div style="display:flex;flex-wrap:wrap;gap:6px 16px;margin-top:12px;font-size:13.5px;color:var(--mut)">{d.parts.filter((x) => x[1] / sum > 0.005).map((x) => <span key={x[0]}><i style={{ display: 'inline-block', width: '9px', height: '9px', borderRadius: '5px', marginRight: '7px', background: C[d.parts.indexOf(x)] }} />{x[0]} {Math.round(100 * x[1] / sum)}%</span>)}</div></div>
    <div style="padding-top:16px"><Chips of={d.groups} v={g} set={set} /></div>
    <div class="sec" style="padding-top:14px"><div class="card">{d.rows.filter((r) => r.g === g).map((r) => <button class="row nr" key={r.id} onClick={() => { buzz(); page(r.n, <Owned r={r} d={d} />, { sub: `Held by the Fed, ${F.short(r.d)}`, key: 'held' }); }}><span class="m"><b>{r.n}</b><small class="wrap"><span class={'n ' + (r.c[1] > 0.0005 ? 'up' : r.c[1] < -0.0005 ? 'dn' : '')}>{F.moved(r.c[1])}</span> in 4 weeks, <span class={'n ' + (r.c[4] > 0.0005 ? 'up' : r.c[4] < -0.0005 ? 'dn' : '')}>{F.moved(r.c[4])}</span> on a year</small></span><span class="r"><strong class="n">{F.tiny(r.v)}</strong><Spark v={r.sp} w={74} h={26} color="var(--blue)" /></span></button>)}</div><Note>Securities held outright, from the Fed’s weekly release, Wednesday {F.short(d.d)}. Green means the Fed owns more.</Note></div>
    {d.waves.length ? <Sec title="Growing and shrinking"><div class="card">{d.waves.slice(0, 10).map((w) => <Line key={w[1]} n={`${F.month(w[1])} to ${F.month(w[2])}`} sub={w[0] === 'buying' ? 'Growing' : w[0] === 'shrinking' ? 'Shrinking' : 'Steady'} v={F.moved(w[3])} />)}</div></Sec> : null}</>;
}

/* ---------- on Today ---------- */
export const goFed = (k) => () => { buzz(); keep('numPane', k); window.__go('num'); };
export function FedCard({ Box = Sec }) {
  const [r, e] = useDoc(F.REPO), [l] = useDoc(F.LEND), [b] = useDoc(F.BUY); if (!r && e.err) return null;
  if (!r || !l || !b) return <Box title="Repo and the Fed"><Skel h={180} /></Box>;
  const t = [[`SOFR`, r.rate.toFixed(2) + '%', r.spike ? 'Spike' : F.points((r.rate - r.prev) * 100), r.spike ? 'dn' : 'mut', 'repo'], ['Fed repo loans', F.tiny(l.repo.now), F.short(l.repo.day.d), 'mut', 'lend'], ['Reverse repo', F.tiny(l.rrp.last[1]), F.short(l.rrp.last[0]), 'mut', 'repo'],
    ['Disc. window', F.tiny(l.window.bn), F.moved(l.window.w1), l.window.w1 > 0.5 ? 'dn' : 'mut', 'lend'], ['Dollar swaps', F.tiny(l.swaps.now), F.short(l.swaps.d), 'mut', 'lend'], ['Fed bought', F.tiny(b.last.bought), F.short(b.last.d), 'mut', 'buy']];
  return <Box title="Repo and the Fed" more="All Fed lending" on={goFed('lend')}><div class="now">{t.map((x) => <button key={x[0]} onClick={goFed(x[4])}><span>{x[0]}</span><b class="n">{x[1]}</b><small class={'n ' + x[3]}>{x[2]}</small></button>)}</div></Box>;
}
