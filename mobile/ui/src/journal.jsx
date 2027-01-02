// The trading journal (Khalid, 2027-01-01: "I just came across a cool feature: Trading journal"), sized for a phone: what his trades made
// beside the same dollars in the S&P 500, every trade, a new one in a few taps, and "I sold it". Brokers' files and the long study of his
// habits stay on the big screen. Private: the trades live in his own account and only his sign-in opens them.
import { useEffect, useState } from 'preact/hooks';
import { Empty, Icon, Sec, Seg, Skel, close, page, toast } from './lib/ui.jsx';
import { proxyOrNull } from './lib/net.js';
import { buzz, native } from './lib/native.js';
import { token } from './lib/auth.js';
import { signal, useSignal } from './lib/store.js';
import { learn, nameOf, useLive } from './lib/market.js';
import { pct, px as price, tone } from './lib/fmt.js';
import { openChart } from './chart.jsx';
import { core } from 'site:trade-core';
import { API, kit } from './lib/journal.js';
import * as K from './lib/marks.js';

const YEAR = new Date().toISOString().slice(0, 4), on = (d, f = K.short) => (d ? f(d) + (d.slice(0, 4) === YEAR ? '' : ', ' + d.slice(0, 4)) : '');      // trades reach back years: a day of another year says which
const J = kit(core), box = signal(null), today = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Chicago' });    // { doc } | { err }
async function ask(path, body) {
  const t = await token(); if (!t) throw new Error('Sign in first, under your name on Today.');
  const r = await native('post', { url: API + path, method: body ? 'POST' : 'GET', headers: { Authorization: 'Bearer ' + t, 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : '' });
  let j = null; try { j = JSON.parse(r.body); } catch (e) { /* no answer worth reading */ }
  if (r.status !== 200 || !j || !j.trades) { const e = new Error((j && j.err) || (r.status === 401 || r.status === 403 ? 'Your sign-in does not open the journal.' : 'The journal did not answer. Try again in a minute.')); e.status = r.status; throw e; }
  return j.trades;
}
const load = () => ask('').then((doc) => { box.set({ doc }); return doc; }, (e) => { if (!box.value || !box.value.doc) box.set({ err: e.message }); throw e; });
// A journal changed on another screen is read again and the same change goes on top.
async function save(put, drop, tries = 0) { try { const doc = await ask('/update', { apply: { base: (box.value.doc.version || 0), put, drop } }); box.set({ doc }); return doc; } catch (e) { if (e.status === 409 && tries < 3) { await load(); return save(put, drop, tries + 1); } throw e; } }

const F = ({ n, v, set, k, hint, ...more }) => <label class="jf"><span>{n}{hint ? <em>{hint}</em> : null}</span><input class="fld n" aria-label={n} value={v[k] || ''} onInput={(e) => set({ ...v, [k]: e.target.value })} {...more} /></label>;
const Save = ({ go, text, busy, bad }) => <>{bad ? <p class="goldc" role="alert" style="padding:4px 0 12px">{bad}</p> : null}<button class="btn gold" disabled={busy} onClick={go}>{busy ? 'Saving' : text}</button></>;
function useSave() { const [s, set] = useState({}); return [s, async (made, done) => { if (made.bad) { set({ bad: made.bad }); return; } set({ busy: true }); try { await save(made.put || [made.trade], made.drop || []); buzz('ok'); close(); toast(done); } catch (e) { set({ bad: e.message }); } }]; }
function Add() {
  const [v, set] = useState({ kind: 'stock', dir: 'LONG', d: today() }), [s, go] = useSave(), sym = String(v.sym || '').trim().toUpperCase(), key = sym && (v.kind === 'coin' ? sym + '-USD' : sym.replace(/\./g, '-')), q = useLive(/^[A-Z0-9.\-]{1,20}$/.test(key) ? [key] : []).get(key);
  return <div style="padding:6px var(--pad) 30px"><div style="margin-bottom:12px"><Seg of={[['stock', 'Stock or ETF'], ['coin', 'Coin']]} v={v.kind} set={(x) => set({ ...v, kind: x })} /></div><div style="margin-bottom:16px"><Seg of={[['LONG', 'Bought'], ['SHORT', 'Sold short']]} v={v.dir} set={(x) => set({ ...v, dir: x })} /></div>
    <div class="jg"><F n="Symbol" k="sym" v={v} set={set} placeholder="NVDA" autocapitalize="characters" autocomplete="off" spellcheck={false} /><F n="Day" k="d" v={v} set={set} type="date" max={today()} /><F n="Price each" k="p" v={v} set={set} inputmode="decimal" placeholder={q ? price(q.px) : ''} /><F n="How many" k="q" v={v} set={set} placeholder="10 or $500" /><F n="Stop" hint="if any" k="stop" v={v} set={set} inputmode="decimal" /><F n="Target" hint="if any" k="target" v={v} set={set} inputmode="decimal" /></div>
    {q && !v.p ? <button class="btn line" style="margin:0 0 14px" onClick={() => { buzz(); set({ ...v, p: String(+q.px.toFixed(q.px < 1 ? 6 : 2)) }); }}>Use the price of now, {price(q.px)}</button> : null}
    <label class="jf"><span>Why this trade<em>if you like</em></span><textarea class="fld" rows={3} maxLength={4000} aria-label="Why this trade" value={v.why || ''} onInput={(e) => set({ ...v, why: e.target.value })} /></label>
    <Save go={() => go(J.make(v, today(), Date.now()), 'In your journal')} text="Save this trade" {...s} /></div>;
}
function Sold({ z }) {
  const [v, set] = useState({ d: today(), p: z.price ? String(+z.price.toFixed(z.price < 1 ? 6 : 2)) : '', q: '' }), [s, go] = useSave();
  return <div style="padding:6px var(--pad) 30px"><p class="why" style="margin-bottom:14px">You hold {J.shares(z.x.held)}. Leave the number empty for all of it.</p><div class="jg"><F n="Price each" k="p" v={v} set={set} inputmode="decimal" /><F n="Day" k="d" v={v} set={set} type="date" max={today()} /><F n="How many" k="q" v={v} set={set} inputmode="decimal" placeholder="All" /></div>
    <Save go={() => go(J.sell(z, v, today(), Date.now()), 'Saved')} text={z.x.long ? 'Save the sale' : 'Save the buy back'} {...s} /></div>;
}
const Against = ({ z }) => (z.spxPct == null ? null : <span>The same dollars in the S&P 500: <b class={tone(z.spxPct)}>{pct(z.spxPct, 1)}</b></span>);
function One({ id }) {
  const l = useTrades(), z = l && l.find((x) => x.t.id === id), [sure, ask2] = useState(false), [s, set] = useState({}); if (!z) return <Skel h={200} />;
  const t = z.t, x = z.x, row = (n, v) => (v == null || v === '' ? null : <div class="row wr" key={n}><span class="m"><b>{n}</b></span><span class="r n" style="font-weight:600">{v}</span></div>);
  return <><div class="hero" style="padding-top:0"><div class={'v n ' + tone(z.all)} style="font-size:38px">{J.usd(z.all, true)}</div><div class="c n">{z.pct == null ? '' : <b class={tone(z.pct)}>{pct(z.pct, 1)}</b>} <span>{x.closed ? `closed after ${x.days} ${x.days === 1 ? 'day' : 'days'}` : 'open, at the price of now'}</span></div></div><p class="note" style="padding-bottom:4px"><Against z={z} /></p>
    <div class="two1" style="padding-top:14px">{x.closed ? null : <button class="btn gold" onClick={() => { buzz(); page(x.long ? 'I sold it' : 'I bought it back', <Sold z={z} />, { sub: t.ticker, key: 'sold' }); }}>{x.long ? 'I sold it' : 'I bought it back'}</button>}<button class="btn line" onClick={() => { buzz(); learn(z.key, nameOf(z.key) || t.ticker); openChart(z.key); }}><Icon n="chart" /> Chart</button></div>
    <Sec title="The trade"><div class="card">{row(x.long ? 'Paid on average' : 'Sold at on average', price(x.entry))}{row(x.closed ? (x.long ? 'Sold at on average' : 'Bought back at') : 'Price now', x.closed ? price(x.exit) : z.price ? price(z.price) : '–')}{row(x.closed ? 'How many' : 'Still held', J.shares(x.closed ? x.qty : x.held))}{row('Put in', J.usd(x.bought))}{row('Stop', t.stop ? price(t.stop) : '')}{row('Target', t.target ? price(t.target) : '')}</div></Sec>
    <Sec title="Buys and sales"><div class="card">{x.legs.map((f) => <div class="row wr" key={f.i}><span class="m"><b>{f.s === 'B' ? 'Bought' : 'Sold'} {J.shares(f.q)}</b><small>{on(f.d, K.dated)}</small></span><span class="r n">{price(f.p)}</span></div>)}</div></Sec>
    {t.thesis ? <Sec title="Why"><p class="why">{t.thesis}</p></Sec> : null}{t.lesson ? <Sec title="What it taught you"><p class="why">{t.lesson}</p></Sec> : null}
    <div class="acts"><button class="btn line" disabled={s.busy} onClick={async () => { buzz(); if (!sure) { ask2(true); return; } set({ busy: true }); try { await save([], [t.id]); close(); toast(`${t.ticker} is out of your journal`); } catch (e) { set({ bad: e.message }); } }}>{sure ? 'Press again to delete it' : 'Delete this trade'}</button>{s.bad ? <p class="goldc" role="alert">{s.bad}</p> : null}</div></>;
}
let spy = null;
function useTrades() {
  const b = useSignal(box), [s, set] = useState(spy), doc = b && b.doc, open = doc ? [...new Set(doc.trades.filter((t) => t.status !== 'CLOSED').map(J.keyOf))].slice(0, 60) : [], q = useLive(open);
  useEffect(() => { if (!spy && doc && doc.trades.length) proxyOrNull('yf-ohlc?symbol=SPY&range=max&interval=1d', { ttl: 21600000, ms: 30000 }).then((d) => { const x = d ? J.bars(d) : []; if (x.length > 50) { spy = x; set(x); } }); }, [!!(doc && doc.trades.length)]);
  return doc ? J.read(doc, Object.fromEntries(open.map((k) => [k, (q.get(k) || {}).px])), s) : null;
}
export function Journal() {
  const b = useSignal(box), l = useTrades(); useEffect(() => { load().catch(() => {}); }, []);
  if (!l) return b && b.err ? <Empty title="Your journal did not open"><p>{b.err}</p><button class="btn line" style="margin-top:18px" onClick={() => { box.set(null); load().catch(() => {}); }}>Try again</button></Empty> : <div class="sec"><Skel h={90} /><Skel h={72} n={4} /></div>;
  const c = J.total(l), add = <button class="btn gold" onClick={() => { buzz(); page('Add a trade', <Add />, { key: 'addtrade' }); }}><Icon n="plus" /> Add a trade</button>;
  if (!l.length) return <div style="padding:10px var(--pad)"><p class="say">No trades yet.</p><p class="why" style="padding:8px 0 18px">Add one here in a few taps. Each stands beside the same dollars in the S&P 500. To bring in all your past trades at once, load your broker’s file in the journal on your computer.</p>{add}</div>;
  const Row = (z) => <button class="row wr" key={z.t.id} onClick={() => { buzz(); page(z.t.ticker, <One id={z.t.id} />, { sub: nameOf(z.key) !== z.t.ticker ? nameOf(z.key) : '', key: 'trade' }); }}><span class="m"><b>{z.t.ticker}</b><small class="wrap">{z.x.long ? '' : 'Short, '}{z.x.closed ? `${z.x.from.slice(0, 4) === z.x.to.slice(0, 4) ? K.short(z.x.from) : on(z.x.from)} to ${on(z.x.to)}` : `since ${on(z.x.from)}, paid ${price(z.x.avg)}`}</small></span><span class="r n"><b class={tone(z.all)}>{J.usd(z.all, true)}</b><small>{z.pct == null ? '' : pct(z.pct, 1)}{z.spxPct == null ? '' : `, S&P ${pct(z.spxPct, 1)}`}</small></span></button>, open = l.filter((z) => !z.x.closed), done = l.filter((z) => z.x.closed);
  return <><div class="hero" style="padding-top:0"><div class={'v n ' + tone(c.all)} style="font-size:38px">{J.usd(c.all, true)}</div><div class="c"><span>{c.spx == null ? 'made by all your trades' : <>against <b class={tone(c.spx)}>{J.usd(c.spx, true)}</b> for the same dollars in the S&P 500</>}</span></div></div><p class="note">{c.closed ? `${c.won} of ${c.closed} closed trades made money. ` : ''}{c.open ? `${c.open} still open, at the price of now.` : ''}</p><div style="padding:16px var(--pad) 0">{add}</div>
    {open.length ? <Sec title="Open"><div class="card">{open.map(Row)}</div></Sec> : null}{done.length ? <Sec title="Closed"><div class="card">{done.map(Row)}</div></Sec> : null}<p class="note" style="padding-top:16px">Only you can open this. Brokers’ files and the study of your habits are in the journal on your computer.</p><div style="height:24px" /></>;
}
export const openJournal = () => { buzz(); page('Trading journal', <Journal />, { key: 'journal' }); };
