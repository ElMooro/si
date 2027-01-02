// The system's daily calls, each a tile that opens to the evidence behind it. The small documents are read as the engines write
// them, so a call here is as fresh as in the app on his computer; the large ones only when he opens them.
import { useState } from 'preact/hooks';
import { Icon, Sec, Seg, Skel, Spark, Wait, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { buzz } from './lib/native.js';
import { pct, tone } from './lib/fmt.js';
import { learn } from './lib/market.js';
import { set as keep } from './lib/store.js';
import { openPage } from './lib/go.js';
import { openChart } from './chart.jsx';
import { DOC as BOARD } from './lib/board.js';
import * as C from './lib/calls.js';

const hue = (t) => (t > 0 ? 'var(--up)' : t < 0 ? 'var(--dn)' : 'var(--tx)'), side = (t) => (t > 0 ? 'up' : t < 0 ? 'dn' : 'mut');
const PATH = { risk: 'data/risk-on-off.json', decision: 'data/decision-desk.json', crisis: 'data/crisis-score.json', trades: 'data/best-trades.json', cycle: 'data/market-cycle.json', boom: 'data/boom-signs.json', hide: 'data/where-to-hide.json', his: 'data/khalid-indicators.json' };
const FULL = { risk: ['/risk-on-off.html', 'Risk on, risk off'], decision: ['/decisions.html', 'Final decisions'], fall: ['/decisions.html', 'Final decisions'], crisis: ['/crisis-score.html', 'Crisis score'], trades: ['/best-trades.html', 'Best trades'], cycle: ['/market-cycle.html', 'Market cycle'], boom: ['/boom-signs.html', 'Booms and busts ahead'], hide: ['/where-to-hide.html', 'Where to hide'] };
const More = ({ id }) => (FULL[id] ? <div class="acts"><button class="btn line" onClick={() => { buzz(); openPage(...FULL[id]); }}>Everything on this page</button></div> : null);
const chart = (s, n) => () => { learn(s, n); openChart(s, n); };

export const CallTile = ({ c, on }) => <button class="gauge call" onClick={() => { buzz(); on ? on() : openCall(c); }}><b>{c.name}</b><strong style={{ color: hue(c.tone) }}>{c.big}</strong>{c.bar != null ? <span class="bar mark"><i style={{ width: c.bar + '%', background: c.tone < 0 ? 'var(--dn)' : c.tone > 0 ? 'var(--up)' : 'var(--blue)' }} />{c.mark ? <u style={{ left: c.mark + '%' }} /> : null}</span> : null}<small>{c.say}</small></button>;
export const openCall = (c) => { if (c.id === 'theme') { keep('mapKind', 'themes'); window.__go('maps'); return; } const P = PAGES[c.id]; page(c.name, <P c={c} />, { key: 'call' }); };

/* ---------- the four that lead ---------- */
export function useLead(on) {
  const every = on ? 900000 : 0, [r, a] = useDoc(PATH.risk, { every }), [d, b] = useDoc(PATH.decision, { every }), [k, c] = useDoc(PATH.crisis, { every });
  return { list: [C.risk(r), C.decision(d), C.crisis(k), C.fall(d)].filter(Boolean), wait: (!r && !a.err) || (!d && !b.err) || (!k && !c.err), dead: !r && !d && !k };
}
export function Lead({ on }) {
  const { list, wait } = useLead(on); if (!list.length) return wait ? <div class="grid2"><Skel h={132} n={2} /></div> : <p class="mut">The daily calls did not come.</p>;
  return <div class="grid2">{list.map((c) => <CallTile key={c.id} c={c} />)}</div>;
}
export function Calls({ on }) {
  const [t] = useDoc(PATH.trades), [b] = useDoc(BOARD), l = [C.trades(t), ...C.rest(b && b.calls)].filter(Boolean);
  return <div class="sec" style="padding-top:16px"><Lead on={on} /><div class="grid2" style="margin-top:10px">{l.map((c) => <CallTile key={c.id} c={c} />)}</div>
    <p class="note" style="padding:16px 4px 0">What the system says today. Each one shows how it did in the past when you open it.</p></div>;
}

/* ---------- each call, whole ---------- */
const Big = ({ c, children }) => <div class="sec" style="padding-top:6px"><div class="big2"><strong style={{ color: hue(c.tone) }}>{c.big}</strong><span>{c.say}</span></div>{children}</div>;
const Meter = ({ v, mark, tone: t }) => <span class="bar mark tall"><i style={{ width: v + '%', background: hue(t) }} />{mark ? <u style={{ left: mark + '%' }} /> : null}</span>;
function Risk({ c: c0 }) {
  const [d, s] = useDoc(PATH.risk), [k, set] = useState('all'), c = C.risk(d) || c0, m = d ? d.metrics.filter((x) => x.votes && (k === 'all' || (k === 'on' ? x.vote > 0 : x.vote < 0))) : [];
  return <><Big c={c}><p class="why" style="margin-top:14px">{c.more}</p></Big>
    {d ? <><Sec title="The S&P 500 after it, since 2011"><div class="card">{[['While it said on', d.record.late.fall_on], ['While it said off', d.record.late.fall_off], ['Any time', d.record.late.fall_all]].map(([n, v]) => <div class="row" key={n}><span class="m"><b>{n}</b><small>Fell 7% within three months</small></span><span class="r n" style="font-weight:640">{Math.round(v)}%</span></div>)}</div></Sec>
      <Sec title="What it counts"><div style="margin-bottom:12px"><Seg of={[['all', `All ${d.call.of}`], ['on', `On ${d.call.on}`], ['off', `Off ${d.call.off}`]]} v={k} set={set} /></div><div class="card">{m.map((x) => <div class="row" key={x.id}><span class="m"><b style="white-space:normal">{x.name}</b><small class="wrap">{C.stand(x)}, since {C.day(x.since)}</small></span><span class={'tag ' + (x.vote > 0 ? 'up' : x.vote < 0 ? 'dn' : '')}>{x.vote > 0 ? 'On' : x.vote < 0 ? 'Off' : 'Between'}</span></div>)}</div></Sec></> : <Wait s={s} h={64} n={6} />}<More id="risk" /></>;
}
const GRADE = { A: 'Proven', B: 'Holds up', C: 'Faded', D: 'No tested edge', E: 'No history' };
const CALL = { up: ['Up', 'up'], down: ['Down', 'dn'], mixed: ['Mixed', ''], none: ['None', ''], rank: ['Ranked', ''] };
function Decision({ c: c0 }) {
  const [d, s] = useDoc(PATH.decision), c = C.decision(d) || c0, l = d ? [...d.topics].sort((a, b) => (/S&P 500/.test(b.name) - /S&P 500/.test(a.name)) || 'ABCDE'.indexOf(a.grade) - 'ABCDE'.indexOf(b.grade)) : [];
  return <><Big c={c}><p class="why" style="margin-top:14px">{d ? d.conclusion.text : c.more}</p></Big>
    {d ? <><Sec title="Topic by topic"><div class="card">{l.map((t) => <div class="row" key={t.id}><span class="m"><b>{t.name}</b><small class="wrap">{t.label.replace(/, no tested edge/, '')}. {GRADE[t.grade] || ''}</small></span><span class={'tag ' + (t.group === 'Macro' ? '' : (CALL[t.call] || ['', ''])[1])}>{(CALL[t.call] || [t.call])[0]}</span></div>)}</div><p class="note" style="padding:10px 4px 0">Proven means it carried weight and still worked after 2010. No tested edge means it is shown but counts for nothing.</p></Sec></> : <Wait s={s} h={64} n={6} />}<More id="decision" /></>;
}
function Fall({ c }) { return <><Big c={c}><Meter v={c.bar} mark={c.mark} tone={c.tone} /><p class="why" style="margin-top:16px">{c.more}</p></Big><More id="fall" /></>; }
function Crisis({ c: c0 }) {
  const [d, s] = useDoc(PATH.crisis), c = C.crisis(d) || c0;
  return <><Big c={c}><Meter v={c.bar} mark={c.mark} tone={c.tone} /></Big>{d ? <Sec title="What drives it"><div class="card">{[...d.parts].sort((a, b) => b.pct - a.pct).map((p) => <div class="row" key={p.channel}><span class="m"><b>{p.channel.charAt(0).toUpperCase() + p.channel.slice(1)}</b><span class="bar thin"><i style={{ width: p.pct + '%', background: p.pct >= 80 ? 'var(--dn)' : p.pct >= 60 ? 'var(--warn)' : 'var(--up)' }} /></span></span><span class="r n" style="font-weight:640">{Math.round(p.pct)}</span></div>)}</div><p class="note" style="padding:10px 4px 0">Each against its own past, 100 is the most stress on record. At {d.alarm_at} the score has flagged {d.own_line.episodes_hit} of {d.own_line.episodes_covered} crises since 2001, with {d.own_line.false_alarms} false alarms.</p></Sec> : <Wait s={s} h={64} n={6} />}<More id="crisis" /></>;
}
const p1 = (v) => pct(v * 100, 1);
function Trades({ c: c0 }) {
  const [d, s] = useDoc(PATH.trades), c = C.trades(d) || c0, r = d && d.record && d.record.late;
  return <><Big c={c}>{d ? <p class="why" style="margin-top:14px">{c.shut ? 'Your Copp rule is shut, so nothing here is a buy. These are the names to watch.' : d.market.action === 'wait' ? 'The market call is off, so its rule holds cash. These are what it would buy once the call turns on.' : 'What its rule holds now, best first.'}</p> : null}</Big>
    {d ? <><Sec title={c.shut ? 'To watch, not to buy' : d.market.action === 'wait' ? 'Next in line' : 'Today’s picks'}>{d.picks.map((p) => <button class="card pad pick1" key={p.t} onClick={chart(p.t, p.name)}><span class="h"><b>{p.t}</b><span>{p.name}</span></span><Spark v={p.spark} w={92} h={34} /><span class="k3"><span><small>Next 3 months</small><b class={'n ' + tone(p.exp_3m)}>{p1(p.exp_3m)}</b></span><span><small>A bad quarter</small><b class="n dn">{p1(p.bad_3m)}</b></span><span><small>Sell below</small><b class="n">{p.stop == null ? '–' : p.stop.toFixed(2)}</b></span></span></button>)}</Sec>
      {r ? <Sec title="How it did since 2011"><div class="card">{[['Its rule', r.rule], ['S&P 500', r.spx]].sort((a) => (a[0] === 'S&P 500' ? -1 : 1)).map(([n, x]) => <div class="row" key={n}><span class="m"><b>{n}</b><small>Worst fall {p1(x.mdd)}</small></span><span class="r"><b class="n">{p1(x.cagr)}</b><small>a year</small></span></div>)}</div><p class="note" style="padding:10px 4px 0">{r.rule.cagr < r.spx.cagr ? 'It made less than simply holding the S&P 500, with smaller falls.' : 'After costs. The past is no promise.'}</p></Sec> : null}</> : <Wait s={s} h={120} n={4} />}<More id="trades" /></>;
}
function Cycle({ c }) {
  const [d, s] = useDoc(PATH.cycle), gs = d ? [...new Set(d.rows.map((r) => r.group))] : [];
  return <><Big c={c} />{d ? gs.map((g) => <Sec key={g} title={g}><div class="card">{d.rows.filter((r) => r.group === g).map((r) => <div class="row" key={r.id}><span class="m"><b>{r.name}</b><small class="wrap">{C.years(r.age)} since {C.month(r.since)}, {pct(r.gain, 0)}. Over if it {r.state === 'bull' ? 'falls' : 'rises'} {Math.abs(r.to_flip).toFixed(0)}%</small></span><span class={'tag ' + (r.state === 'bull' ? 'up' : 'dn')}>{r.state === 'bull' ? 'Bull' : 'Bear'}</span></div>)}</div></Sec>) : <Wait s={s} h={64} n={8} />}<More id="cycle" /></>;
}
function Boom({ c }) {
  const [d, s] = useDoc(PATH.boom), l = d ? [...d.industries].sort((a, b) => b.s - a.s) : [], row = (x) => <div class="row" key={x.n}><span class="m"><b style="white-space:normal">{C.trade(x.n)}</b><small class="wrap">{x.r && x.r.m3 != null ? `Its stocks ${p1(x.r.m3)} in three months` : ''}</small></span><span class="r n" style={{ fontWeight: 660, color: x.s >= 60 ? 'var(--up)' : x.s <= 40 ? 'var(--dn)' : undefined }}>{x.s}</span></div>;
  const st = (x) => <button class="row" key={x.t} onClick={chart(x.t, C.name(x.n))}><span class="m"><b>{x.t}</b><small>{C.name(x.n)}, {C.trade(x.i).toLowerCase()}</small></span><span class={'r n ' + tone(x.y1)} style="font-weight:620">{p1(x.y1)}<small style="font-weight:450">on a year</small></span></button>;
  return <><Big c={c}><p class="why" style="margin-top:14px">Orders, prices, capacity, customers and sales of {d ? d.industries.length : 'over 140'} industries, from 0 to 100.{d ? ` Since 2011 the ones with the best signs made ${Math.round(100 * d.test.best.since.year)}% a year, the S&P 500 ${Math.round(100 * d.test.best.since.sp)}%, with larger swings.` : ''}</p></Big>
    {d ? <><Sec title="Strongest signs"><div class="card">{l.slice(0, 8).map(row)}</div></Sec><Sec title="Weakest signs"><div class="card">{l.slice(-8).reverse().map(row)}</div></Sec><Sec title="Stocks with the best signs"><div class="card">{d.stocks.best.slice(0, 8).map(st)}</div></Sec><Sec title="Stocks with the worst signs"><div class="card">{d.stocks.worst.slice(0, 8).map(st)}</div></Sec></> : <Wait s={s} h={64} n={8} />}<More id="boom" /></>;
}
function Hide({ c }) {
  const [d, s] = useDoc(PATH.hide), l = d ? C.hiders(d) : [];
  return <><Big c={c}><p class="why" style="margin-top:14px">How each did while the S&P 500 fell 10% or more{d ? `, ${d.crises.length} times since 1987` : ''}.</p></Big>
    {d ? <><Sec title="Kinds of assets"><div class="card">{l.map((a) => <div class="row" key={a.n}><span class="m"><b style="white-space:normal">{a.n}</b><small class="wrap">{a.buy || ''}</small></span><span class="r"><b class={'n ' + tone(Math.round(a.mean))}>{pct(a.mean, 0)}</b><small>rose {a.rose} of {a.of}</small></span></div>)}</div><p class="note" style="padding:10px 4px 0">The figure is the average over those falls.</p></Sec><Sec title="Stocks that fell least"><div class="card">{d.stocks.slice(0, 10).map((x) => <button class="row" key={x.t} onClick={chart(x.t, x.n)}><span class="m"><b>{x.t}</b><small>{x.n}</small></span><span class="r"><b class="n">{x.less} of {x.lived}</b><small>fell less</small></span></button>)}</div><p class="note" style="padding:10px 4px 0">Fell less than the S&P 500 in so many of the falls they lived through.</p></Sec></> : <Wait s={s} h={64} n={8} />}<More id="hide" /></>;
}
const VERDICT = { held: 'Held up in both halves of its past', hint: 'A hint, not proven', short: 'Too short a past', none: 'No proof so far' };
function His({ c }) {
  const [d, s] = useDoc(PATH.his), [k, set] = useState('danger'), l = d ? d.items.filter((x) => x.kind === k && x.today && x.today.v != null).sort((a, b) => b.today.v - a.today.v) : [];
  return <><Big c={c}><p class="why" style="margin-top:14px">Worked out from your own notes, 0 to 100 against their past. From {d ? d.high : 80} up a sign is lit.</p></Big>
    {d ? <div class="sec"><div style="margin-bottom:12px"><Seg of={[['danger', 'Danger signs'], ['chance', 'Chance signs']]} v={k} set={set} /></div><div class="card">{l.map((x) => { const v = Math.round(x.today.v), hot = v >= (d.high || 80); return <div class="row" key={x.id}><span class="m"><b style="white-space:normal">{x.name}</b><span class="bar thin"><i style={{ width: v + '%', background: !hot ? 'var(--dim)' : k === 'danger' ? 'var(--dn)' : 'var(--up)' }} /></span><small class="wrap" style="margin-top:7px">{VERDICT[x.verdict] || ''}</small></span><span class="r n" style={{ fontWeight: 660, color: hot ? (k === 'danger' ? 'var(--dn)' : 'var(--up)') : undefined }}>{v}</span></div>; })}</div></div> : <Wait s={s} h={64} n={8} />}<More id="his" /></>;
}
const PAGES = { risk: Risk, decision: Decision, fall: Fall, crisis: Crisis, trades: Trades, cycle: Cycle, boom: Boom, hide: Hide, his: His };
