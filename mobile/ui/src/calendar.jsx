// The Calendar tab: what comes out, when in his own time, what was expected, and what it showed the minute it is out.
import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import calchart from 'desk/shared/calchart';
import quickfeeds from 'desk/main/quickfeeds';
import { Icon, page, Seg, Chips, Sec, Skel, Empty, Canvas } from './lib/ui.jsx';
import { doc, useDoc, useLoad } from './lib/net.js';
import { api } from './lib/floor.js';
import { get, set as keep, signal, useSignal, useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { big, cap, pct, tone } from './lib/fmt.js';
import { dailyBars } from './lib/market.js';
import * as E from './lib/econ.js';
import * as O from './lib/official.js';
import * as G from './lib/guess.js';
import { openChart } from './chart.jsx';
import { openStock } from './stock.jsx';
import * as P from './lib/corp.js';
import { holidays } from './lib/session.js';

/* ---------- one calendar for the whole app: the copy on the phone first, then the live one, else the day's document ---------- */
const cal = signal(get('cal', null) ? { ...get('cal', null), kept: true } : null);          // { at, rows, live, kept, err }
// A figure that is out and not in the calendar comes from where it is published, once the calendar itself stands.
const points = (id) => dailyBars(id).then((b) => b.map((x) => [new Date(x.time * 1000).toISOString().slice(0, 10), x.close]));
async function official() { const c = cal.value; if (!c || !c.rows) return; try { const rows = await O.fill(c.rows, points); if (rows && cal.value === c) { const v = { ...c, rows }; cal.set(v); keep('cal', v); } } catch { /* the calendar stands without them */ } }
let asked = 0, busy = null;
export function refresh(force) {
  if (busy || (!force && Date.now() - asked < 45000)) return busy;
  asked = Date.now();
  busy = api('calendar').then((r) => { const v = { at: r.at, rows: r.rows, live: true }; keep('cal', v); cal.set(v); }, async () => {
    try { const d = await doc('data/econ-calendar.json', { ttl: 600000 }), rows = E.fromDoc(d), at = Date.parse(d.generated_at || d.generated || '') || Date.now(); if (!rows.length) throw new Error('empty'); if (cal.value && cal.value.at > at) cal.set({ ...cal.value, kept: true }); else cal.set({ at, rows, live: false }); } catch (e) { cal.set(cal.value ? { ...cal.value, kept: true, err: true } : { err: true, rows: null }); }
  }).then(official).finally(() => { busy = null; });
  return busy;
}
export function useCal(on) {
  const c = useSignal(cal), [now, tick] = useState(Date.now());
  const list = useMemo(() => (c && c.rows ? E.releases(E.events(c.rows), Math.max(now, Date.now()), calchart.chartFor) : null), [c, Math.floor(now / 60000)]);
  useEffect(() => {
    if (!on) return undefined;
    refresh();
    const t = setInterval(() => { if (document.hidden) return; const n = Date.now(); tick(n); const due = (cal.value && cal.value.rows ? E.events(cal.value.rows) : []).some((x) => !x.bare && x.a == null && (x.p != null || x.e != null) && n > x.at - 60000 && n < x.at + 45 * 60000); if (n - asked > (due ? 60000 : 600000)) refresh(); }, 30000);
    const wake = () => { if (!document.hidden) { tick(Date.now()); refresh(); } };
    document.addEventListener('visibilitychange', wake);
    return () => { clearInterval(t); document.removeEventListener('visibilitychange', wake); };
  }, [on]);
  return { list, now, c };
}

/* ---------- his own guess before a release, and who was closer ---------- */
const gid = (r, x) => `${E.dayKey(r.at)}|${x.base}`;
function useGuesses(list) {
  const [all, set] = useStore('guesses', {});
  useEffect(() => { if (!list) return; const now = G.settle(all, list.flatMap((r) => r.rows.filter((x) => x.a != null).map((x) => ({ id: gid(r, x), a: x.a, e: x.e })))); if (now !== all) set(now); }, [list, all]);
  return [all, set];
}
function Guess({ r, x, all, set }) {
  const id = gid(r, x), q = all[id], [v, setV] = useState(q ? q.g : x.e ?? x.p), s = G.step(x), shut = Date.now() > r.at - 30000, w = q && G.verdict(q), sc = G.score(all);
  if (!q && (shut || x.a != null || x.said)) return null;
  const by = (n) => { buzz(); setV(G.move(v, n, s)); };
  return <Sec title={q ? 'Your guess' : 'Your guess first'}><div class="card pad gs">{q ? <><div class="is"><span>You said</span><b class="n">{E.show(q.g, x.unit)}</b></div>{w ? <p class={w === 'won' ? 'up' : ''}>{G.verdictWord[w]}.</p> : <p class="mut">Locked in. It is held against the forecast of {E.show(q.e, x.unit) || 'the day'} once the figure is out.</p>}{!w && !shut ? <button class="lnk" style="padding-left:0" onClick={() => { const n = { ...all }; delete n[id]; set(n); }}>Change it</button> : null}</>
    : <><div class="pick"><button aria-label="Lower" onClick={() => by(-1)}>−</button><b class="n">{E.show(v, x.unit)}</b><button aria-label="Higher" onClick={() => by(1)}>+</button></div><button class="btn gold" onClick={() => { buzz('ok'); set({ ...all, [id]: { name: x.base, unit: x.unit, at: r.at, g: v, e: x.e } }); }}>Lock it in</button></>}</div>{sc.n ? <p class="note" style="padding:10px 4px 0">{G.said(sc)}.</p> : null}</Sec>;
}

// What the main markets did on the day a figure came out: the whole day, not the figure's doing alone, and said so.
const THAT = [['^GSPC', 'S&P 500'], ['^TNX', '10-year yield'], ['DX-Y.NYB', 'Dollar'], ['GC=F', 'Gold']];
function ThatDay({ r }) {
  const day = E.dayKey(r.at), [l] = useLoad(() => Promise.all(THAT.map(([s, n]) => dailyBars(s).then((b) => { const i = b.findIndex((x) => new Date(x.time * 1000).toISOString().slice(0, 10) === day); return i > 0 ? { s, n, v: s === '^TNX' ? b[i].close - b[i - 1].close : (b[i].close / b[i - 1].close - 1) * 100 } : null; }).catch(() => null))).then((x) => x.filter(Boolean)), [day]);
  if (!l || !l.length) return null;
  return <Sec title="The markets that day"><div class="card tday">{l.map((x) => <button key={x.s} onClick={() => openChart(x.s, x.n)}><small>{x.n}</small><b class={'n ' + tone(x.v)}>{x.s === '^TNX' ? `${x.v < 0 ? '−' : '+'}${Math.abs(x.v).toFixed(2)}` : pct(x.v, 1)}</b></button>)}</div><p class="note" style="padding:10px 4px 0">Close to close, so other news of that day is in it too.</p></Sec>;
}

/* ---------- pieces ---------- */
const val = (x, k) => (x.said ? x.said[{ p: 0, e: 1, a: 2 }[k]] : E.show(x[k], x.unit));
const Word = ({ x }) => { const w = E.against(x); return w ? <span class={w.c || 'mut'}>{w.t}</span> : null; };
const has = (x) => x.p != null || x.e != null || x.a != null;
export function NextUp({ on }) {
  const { list, now, c } = useCal(on); if (!list) return c && c.err ? <button class="card pad" style="width:100%;text-align:left" onClick={() => refresh(true)}>The calendar did not come. <span class="goldc">Try again</span></button> : <Skel h={96} />;
  const r = E.nextKey(list, now); if (!r) return <div class="card pad mut">Nothing big in the next three weeks.</div>;
  const x = r.rows[0], k = E.dayKey(r.at), w = E.dayWord(k, now), d = E.noon(k);
  return <button class="card next" onClick={() => openRelease(r)}><div class="d"><small>{new Date(d).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short' })}</small><b class="n">{+k.slice(8)}</b></div><div style="flex:1;min-width:0"><b style="display:block;font-size:18px;font-weight:640;letter-spacing:-.02em;line-height:1.25">{r.title}</b><span class="mut" style="display:block;font-size:15px;margin-top:3px">{w || new Date(d).toLocaleDateString('en-US', { timeZone: 'America/Chicago', weekday: 'long' })}, {E.hour(r.at)}</span>{x.e != null ? <span class="mut" style="display:block;font-size:15px">Expected <b class="n" style="color:var(--tx);font-weight:620">{val(x, 'e')}</b>, before {val(x, 'p')}</span> : x.p != null ? <span class="mut" style="display:block;font-size:15px">Before <b class="n" style="color:var(--tx);font-weight:620">{val(x, 'p')}</b></span> : null}</div><Icon n="next" s={18} style="color:var(--dim)" /></button>;
}
function Card({ r, now }) {
  const x = r.rows[0], more = r.rows.slice(1).filter(has), first = more.slice(0, 2), rest = more.length - first.length, soon = !r.out && !r.bare && r.at > now && r.at - now < 3600000 * 3, w = x && E.against(x);
  return <button class={'rel' + (soon && r.key ? ' due' : '')} onClick={() => openRelease(r)}>
    <div class="h"><span class="n">{r.bare ? 'All day' : E.hour(r.at)}</span>{r.c !== 'US' ? <span>{E.WHERE[r.c]}</span> : null}<span class={'w ' + (w ? w.c : soon ? 'goldc' : '')}>{w ? w.t : r.out ? '' : soon ? E.until(r.at - now) : r.late ? 'Figure not in yet' : ''}</span></div>
    <h3>{r.title}{r.period ? <span>{'  '}{r.period}</span> : null}</h3>
    {has(x) ? <><div class="fig"><div><small>Actual</small><b class={'n ' + (x.a == null ? 'no' : w ? w.c : '')}>{x.a == null ? '–' : val(x, 'a')}</b></div><div><small>Expected</small><b class={'n' + (val(x, 'e') ? '' : ' no')}>{val(x, 'e') || '–'}</b></div><div><small>Before</small><b class={'n' + (val(x, 'p') ? '' : ' no')}>{val(x, 'p') || '–'}</b></div></div>
      {more.length ? <div class="subs">{first.map((y) => <div key={y.name}><span>{E.label(y.name)}</span><b class={'n ' + (y.a != null ? (E.against(y) || {}).c || '' : 'mut')}>{y.a != null ? val(y, 'a') : val(y, 'e') || val(y, 'p')}</b><span class="mut" style="font-size:13.5px;min-width:64px;text-align:right">{y.a != null ? (y.e != null ? 'exp. ' + val(y, 'e') : '') : val(y, 'e') ? 'expected' : 'before'}</span></div>)}{rest > 0 ? <div><span class="goldc">{rest} more</span></div> : null}</div> : null}</> : null}
  </button>;
}

// The first screen's calendar: what counts next with the time left, then today's figures and the big days after it.
function Line({ r, now }) {
  const x = r.rows[0], w = x && E.against(x), k = E.dayKey(r.at), today = k === E.dayKey(now);
  return <button class="row cl" onClick={() => openRelease(r)}><span class="t n">{today ? E.hour(r.at) : new Date(E.noon(k)).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' })}</span><span class="m"><b>{r.title}</b></span><span class="r n">{x && x.a != null ? <b class={w ? w.c : ''}>{val(x, 'a')}</b> : x && x.e != null ? <span class="mut">exp. {val(x, 'e')}</span> : x && x.p != null ? <span class="mut">was {val(x, 'p')}</span> : null}</span></button>;
}
export function Soon({ on, few }) {
  const { list, now, c } = useCal(on), r = list && E.nextKey(list, now), l = list ? E.agenda(list, now, r) : [], today = E.dayKey(now), some = l.filter((x) => E.dayKey(x.at) === today), later = l.filter((x) => E.dayKey(x.at) !== today).slice(0, few ? 2 : 99);
  return <Sec title="Economic calendar" more="All dates" on={() => { buzz(); window.__go('cal'); }}><div class="card">{list ? null : c && c.err ? <button class="row" onClick={() => refresh(true)}><span class="m">The calendar did not come.</span><span class="goldc">Try again</span></button> : <Skel h={96} />}
    {r ? <button class="next lead" onClick={() => openRelease(r)}><div class="d"><small>{new Date(r.at).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short' })}</small><b class="n">{+E.dayKey(r.at).slice(8)}</b></div><div class="m"><b>{r.title}</b><small>{E.dayWord(E.dayKey(r.at), now) || new Date(r.at).toLocaleDateString('en-US', { timeZone: 'America/Chicago', weekday: 'long' })}, {E.hour(r.at)}<span class="left">{E.until(r.at - now)}</span></small>{r.rows[0].e != null || r.rows[0].p != null ? <small>{r.rows[0].e != null ? `Expected ${val(r.rows[0], 'e')}, before ${val(r.rows[0], 'p') || '–'}` : `Before ${val(r.rows[0], 'p')}`}</small> : null}</div></button> : null}
    {some.length ? <p class="dl">Today</p> : null}{some.map((x) => <Line key={x.id} r={x} now={now} />)}{later.length ? <p class="dl">Then</p> : null}{later.map((x) => <Line key={x.id} r={x} now={now} />)}</div></Sec>;
}

/* ---------- one release, whole ---------- */
export const openRelease = (r) => page(r.title, <Release r0={r} />, { sub: [E.shortDay(r.at), r.bare ? '' : E.hour(r.at) + ' Central', r.c !== 'US' ? E.WHERE[r.c] : ''].filter(Boolean).join(', '), key: 'release' });
function Release({ r0 }) {
  const { list } = useCal(true), r = (list && list.find((x) => x.id === r0.id)) || r0, [all, setAll] = useGuesses(list), l = r.rows.filter(has), words = r.rows.filter((x) => !has(x)), [k, setK] = useState(0), x = l[Math.min(k, l.length - 1)];
  const [h, hs] = useLoad(() => (x && r.c === 'US' ? api('release', { name: x.base }) : Promise.resolve(null)), [x && x.base]);
  const past = useMemo(() => { if (!h || !h.past) return []; const p = h.past.map(([d, a, e]) => { const m = ['K', 'M', 'B', 'T'].includes(x.unit); return { d, a, e: m ? E.scaled(e, a) : e }; }); if (x.a != null && !p.some((y) => y.d === E.dayKey(r.at))) p.push({ d: E.dayKey(r.at), a: x.a, e: x.e }); return p.slice(-24); }, [h, x && x.a]);
  return <>
    {r.what ? <div class="sec" style="padding-top:8px"><p class="why" style="font-size:17px">{r.what}</p></div> : null}
    {l.length ? <div class="sec"><div class="card pad"><table class="tab3"><thead><tr><th>{cap(r.period) || ''}</th><th>Actual</th><th>Expected</th><th>Before</th></tr></thead><tbody>{l.map((y, i) => { const w = E.against(y); return <tr key={y.name} onClick={() => { buzz(); setK(i); }}><td style={i === k && l.length > 1 ? 'color:var(--gold)' : ''}>{E.label(y.name)}</td><td class={'n ' + (w ? w.c : '')}>{val(y, 'a') || '–'}</td><td class="n">{val(y, 'e') || '–'}</td><td class="n mut">{val(y, 'p') || '–'}</td></tr>; })}</tbody></table></div>{x && x.a != null && E.against(x) ? <p class="note" style="padding:12px 4px 0;font-size:15px"><Word x={x} /></p> : r.late ? <p class="note" style="padding:12px 4px 0;font-size:15px">It was due at {E.hour(r.at)}. The figure shows here as soon as it's in.</p> : null}</div> : null}
    {x && r.c === 'US' && !r.bare && l[0] && l[0].e != null ? <Guess key={gid(r, l[0])} r={r} x={l[0]} all={all} set={setAll} /> : null}
    {words.length && words.some((y) => E.label(y.name) !== r.title) ? <div class="sec"><p class="mut">Also at this hour: {words.map((y) => E.label(y.name)).join(', ')}.</p></div> : null}
    {r.out && r.c === 'US' && r.i > 1 ? <ThatDay r={r} /> : null}
    {past.length > 3 ? <Sec title={E.label(x.name)}><div class="card" style="padding:16px 0 12px"><Past p={past} unit={x.unit} how={x.how} /></div><p class="note" style="padding:12px 4px 0">The last {past.length} times. Bars are what came out, white marks what was expected.</p></Sec> : hs.busy && x && r.c === 'US' ? <div class="sec"><Skel h={210} /></div> : null}
    <div class="acts" style="padding-top:26px">{r.chart ? <button class="btn gold" onClick={() => openChart(r.chart, cap(r.chartWhat))}>Chart {r.chartWhat}</button> : null}</div></>;
}
function Past({ p, unit, how }) {
  const [i, set] = useState(p.length - 1), v = p.flatMap((y) => [y.a, y.e]).filter((y) => y != null), at = p[Math.min(i, p.length - 1)], geo = useRef(null);
  const draw = (x, w, h) => {
    let lo = Math.min(...v), hi = Math.max(...v); const near = lo > 0 && hi / lo < 1.6; if (near) lo -= (hi - lo) * 0.6 || 1; else { lo = Math.min(0, lo); hi = Math.max(0, hi); } const k = hi - lo || 1, W = (w - 32) / p.length, Y = (q) => 10 + (hi - q) / k * (h - 20), z = Y(near ? lo : 0);
    geo.current = W; x.clearRect(0, 0, w, h);
    p.forEach((q, j) => { const X = 16 + j * W, y = Y(q.a), on = j === i, d = q.e == null ? 0 : q.a - q.e, good = how === 'good' ? d > 0 : d < 0; x.fillStyle = how === 'flat' || !d ? '#6aa8ff' : good ? '#2fdb93' : '#ff6076'; x.globalAlpha = on ? 1 : 0.5; x.beginPath(); x.roundRect(X + W * 0.16, Math.min(y, z), W * 0.68, Math.max(2, Math.abs(z - y)), 3); x.fill(); x.globalAlpha = 1; if (q.e != null) { x.fillStyle = '#f5f6fa'; x.fillRect(X + W * 0.06, Y(q.e) - 1, W * 0.88, 2); } });
    if (!near && lo < 0) { x.fillStyle = 'rgba(255,255,255,.25)'; x.fillRect(16, z - 0.5, w - 32, 1); }
  };
  return <><div style="display:flex;align-items:baseline;gap:8px;padding:0 18px 6px;font-size:14.5px;white-space:nowrap"><b class="n" style="font-size:22px;font-weight:660;letter-spacing:-.03em">{E.show(at.a, unit)}</b><span class="mut">{at.e != null ? 'expected ' + E.show(at.e, unit) : ''}</span><span class="mut" style="margin-left:auto">{new Date(at.d + 'T18:00:00Z').toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', year: 'numeric' })}</span></div>
    <Canvas draw={draw} h={() => 168} deps={[p, i]} onPointerDown={(e) => { const r = e.currentTarget.getBoundingClientRect(), j = Math.floor((e.clientX - r.left - 16) / geo.current); if (j >= 0 && j < p.length) { buzz(); set(j); } }} /></>;
}

/* ---------- the tab ---------- */
// A day without anything is said, so the list always starts from today.
const quiet = (k, f) => { const h = holidays(+k.slice(0, 4)).h.get(Date.parse(k + 'T00:00:00Z')); return `${h ? `${h}: the US market is closed. ` : ''}${f === 'earn' ? 'No company of size reports today.' : f === 'div' ? 'No large company goes ex-dividend today.' : f === 'split' ? 'No split today.' : f === 'ipo' ? 'No new listing today.' : f === 'key' ? 'Nothing big is due today.' : 'Nothing is due today.'}`; };
// What else falls on a day: Treasury auctions, options expiries, index changes. Drawn small under the day's reports.
const bn = (v) => (v ? ` $${v} billion` : '');
function Also({ x }) {
  return <div class="card also">{x.ev.map((e) => <p key={e[2]}><b>{e[2]}</b>{e[3] ? `. ${e[3].charAt(0).toUpperCase() + e[3].slice(1)}` : ''}</p>)}{x.auc.length ? <p><b>Treasury auctions</b> {x.auc.map((a) => a.t.replace(/-([WYD])/, (m) => m.toLowerCase()) + bn(a.size)).join(', ')}</p> : null}</div>;
}
const WHICH = [['key', 'Big ones'], ['us', 'All US'], ['world', 'World'], ['earn', 'Earnings'], ['div', 'Dividends'], ['split', 'Splits'], ['ipo', 'New listings']];
export function CalendarTab({ on }) {
  const { list, now, c } = useCal(on), [guesses] = useGuesses(list), [f, setF] = useStore('calWhich', 'key'), box = useRef(null), strip = useRef(null), today = E.dayKey(now), [sel, setSel] = useState(today), jump = useRef(0), put = useRef('');
  const [e] = useDoc(f === 'earn' ? 'data/earnings.json' : null), er = useMemo(() => (e ? quickfeeds.earningsSoon({ upcoming: (e.upcoming || []).filter((x) => x && (x.sp500 || +x.mcap_b >= 0.5)) }, Date.now(), { days: 21, limit: 300 }) : null), [e]);
  const firm = !!P.KINDS[f], [cd] = useDoc(firm ? P.CORP : null), who = f === 'earn' || firm;
  const days = useMemo(() => { if (firm) return P.corpDays(cd, f); const m = new Map(); if (f === 'earn') { for (const x of er || []) { if (!m.has(x.date)) m.set(x.date, []); m.get(x.date).push(x); } return m; } for (const r of list || []) if (E.FILTER[f](r)) { const k = E.dayKey(r.at); if (!m.has(k)) m.set(k, []); m.get(k).push(r); } return m; }, [list, f, er, cd]);
  const [bd] = useDoc('data/moves/board.json'), [mny] = useDoc('data/moves/money.json'), also = useMemo(() => { const m = new Map(), at = (k) => { if (!m.has(k)) m.set(k, { ev: [], auc: [] }); return m.get(k); }; for (const e of (bd && bd.dates) || []) at(e[0]).ev.push(e); for (const a of (mny && mny.auctions.next) || []) at(a.d).auc.push(a); return m; }, [bd, mny]), more = f === 'key' || f === 'us';
  const marks = useMemo(() => { const m = {}; for (const r of list || []) { const k = E.dayKey(r.at); if (E.FILTER.key(r)) m[k] = 'key'; else if (!m[k] && r.c === 'US' && r.i > 1) m[k] = 'has'; } return m; }, [list]);
  const all = useMemo(() => { const k0 = E.noon(today); return Array.from({ length: 7 + 22 }, (_, i) => E.dayKey(k0 + (i - 7) * 86400000)).filter((k) => ![0, 6].includes(new Date(E.noon(k)).getUTCDay()) || k === today || days.has(k)); }, [today, days]);
  const shown = [...new Set([...days.keys(), ...(days.size ? [today] : []), ...(days.size && more ? [...also].filter(([k, x]) => x.ev.length && k >= today).map(([k]) => k) : [])])].sort(), scroller = () => box.current && box.current.parentElement;
  const go = (k, smooth) => { const t = scroller(); if (!t || !box.current) return; const target = shown.find((x) => x >= k) || shown[shown.length - 1], el = target && box.current.querySelector(`[data-day="${target}"]`); if (!el) return; jump.current = Date.now(); setSel(k); t.scrollTo({ top: el.offsetTop - 2, behavior: smooth ? 'smooth' : 'auto' }); };
  const centre = (k) => { const b = strip.current && strip.current.querySelector(`[data-k="${k}"]`); if (b) strip.current.scrollTo({ left: b.offsetLeft - strip.current.clientWidth / 2 + 24, behavior: 'smooth' }); };
  // It opens on today, and stays where he left it afterwards.
  const left = useRef(false), put0 = useRef(null);
  // While he has not moved the list, what arrives above today does not push today down.
  useEffect(() => { left.current = false; }, [f, today]);
  useEffect(() => { const k = f + today + (days.size ? 1 : 0), again = put.current === k; if (!on || !days.size || (again && (left.current || put0.current === days))) return; put.current = k; put0.current = days; requestAnimationFrame(() => { go(today, false); if (!again) centre(today); }); }, [on, days, f, today]);
  // Auctions, earnings and the year's dates arrive after the releases and make the days above taller: today is put back each time.
  const hold = useRef(null); hold.current = () => { if (on && days.size && !left.current) go(today, false); };
  useEffect(() => { if (!box.current || typeof ResizeObserver === 'undefined') return undefined; const o = new ResizeObserver(() => hold.current()); o.observe(box.current); return () => o.disconnect(); }, []);
  useEffect(() => { centre(sel); }, [sel]);
  useEffect(() => { const t = scroller(); if (!t) return undefined; let raf = 0; const g = () => { cancelAnimationFrame(raf); raf = requestAnimationFrame(() => { if (Date.now() - jump.current < 700 || !box.current) return; const y = t.scrollTop + 60; let k = ''; for (const el of box.current.children) if (el.dataset.day && el.offsetTop <= y) k = el.dataset.day; if (k) setSel(k); }); }; t.addEventListener('scroll', g, { passive: true }); return () => { t.removeEventListener('scroll', g); cancelAnimationFrame(raf); }; }, [!!list]);
  return <>
    <div class="top" style="padding-right:var(--pad)"><h1>Calendar</h1>{sel !== today ? <button class="lnk" onClick={() => { buzz(); go(today, true); }}>Today</button> : null}</div>
    <div class="calhead">
      <Chips of={WHICH} v={f} set={setF} />
      <div class="strip" ref={strip} style="padding-top:12px">{all.map((k) => { const d = new Date(E.noon(k)); return <button key={k} data-k={k} aria-label={E.longDay(k)} class={(sel === k ? 'on' : '') + (k === today ? ' now' : '') + (days.has(k) ? '' : ' off')} onClick={() => { buzz(); left.current = true; go(k, true); }}><small>{d.toLocaleDateString('en-US', { weekday: 'short', timeZone: 'UTC' })}</small><b class="n">{d.getUTCDate()}</b><i class={who ? (days.has(k) ? 'has' : '') : marks[k] || ''} /></button>; })}</div>
    </div>
    <div class="scroller" onTouchStart={() => { left.current = true; }}>
    {who ? ((firm ? cd : er) ? null : <div class="sec"><Skel h={64} n={6} /></div>) : !list ? (c && c.err ? <Empty title="The calendar did not come"><p>Check your connection.</p><button class="btn line" style="margin-top:18px" onClick={() => refresh(true)}>Try again</button></Empty> : <div class="sec"><Skel h={150} n={4} /></div>) : null}
    <div ref={box} style="position:relative">{shown.map((k) => <section class="day" key={k} data-day={k}><h2>{E.dayWord(k, now) || new Date(E.noon(k)).toLocaleDateString('en-US', { timeZone: 'America/Chicago', weekday: 'long' })}<span>{new Date(E.noon(k)).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'long', day: 'numeric' })}</span></h2>
      {!days.has(k) ? (more && also.has(k) && also.get(k).ev.length ? null : <div class="card pad mut">{quiet(k, f)}</div>) : f === 'earn' ? <div class="card">{days.get(k).sort((a, b) => (b.capB || 0) - (a.capB || 0)).map((x) => <button class="row" key={x.t} onClick={openStock(x.t, x.name)}><div class="m"><b>{x.t}</b><small>{x.name}</small></div><div class="r"><b class="n">{x.capB ? big(x.capB * 1e9, '$') : ''}</b><small>{x.time === 'BMO' ? 'Before the open' : x.time === 'AMC' ? 'After the close' : ''}</small></div></button>)}</div> : firm ? <div class="card">{days.get(k).map((x) => <button class="row" key={x.t + x.right} onClick={openStock(x.t, x.name)}><div class="m"><b>{x.name}</b><small>{x.t}{x.pay ? `, paid ${new Date(E.noon(x.pay)).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' })}` : ''}</small></div><div class="r"><b class="n">{x.right}</b><small>{x.small}</small></div></button>)}</div> : days.get(k).map((r) => <Card key={r.id} r={r} now={now} />)}{more && also.has(k) ? <Also x={also.get(k)} /> : null}</section>)}
      {(firm ? cd : f === 'earn' ? er : list) && !shown.length ? <Empty title="Nothing in these weeks">Choose another list above.</Empty> : null}</div>
    {firm && days.size ? <p class="note" style="padding-top:18px">{P.NOTE[f]}</p> : null}{list && !who ? <p class="note" style="padding-top:18px">{G.score(guesses).n ? G.said(G.score(guesses)) + '. ' : ''}Hours are Central time. {c.live && !c.kept ? 'Figures arrive the minute they are published.' : `No live answer right now: this is the copy of ${E.shortDay(c.at)}, ${E.hour(c.at)}.`}</p> : null}
    <div style="height:30vh" /></div></>;
}
