// The Tools tab: his strongest engines drawn for a phone, and every other page of the system one tap away.
import { useMemo, useRef, useState } from 'preact/hooks';
import alarms from 'desk/main/alarms';
import boards from 'desk/main/boards';
import spxwatch from 'desk/main/spxwatch';
import quickfeeds from 'desk/main/quickfeeds';
import { Icon, open, page, Top, Seg, Chips, Sec, Wait, Spark, Canvas, heat, Empty, Avatar } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { me } from './lib/auth.js';
import { member } from './lib/floor.js';
import { native, buzz } from './lib/native.js';
import { get, set as keep, useSignal, useStore } from './lib/store.js';
import { px, pct, big, tone, num, day, dayYear, clock, cap, low } from './lib/fmt.js';
import { MAP, SPX, shortOf } from './lib/market.js';
import { nyParts } from './lib/session.js';
import { openChart } from './chart.jsx';
import { SearchSheet } from './search.jsx';
import { You, Alerts } from './you.jsx';

// A page of the system, inside the app; anything else on the web in the phone's own browser tab.
export function openPage(href, title) {
  if (!href) return;
  const u = new URL(href, 'https://justhodl.ai/');
  if (u.protocol !== 'https:') return;
  const s = u.searchParams.get('symbol') || u.searchParams.get('t');
  if (u.hostname === 'justhodl.ai' && /^\/chart(\.html)?$/.test(u.pathname) && s) { openChart(s); return; }
  if (u.hostname === 'justhodl.ai') { const o = OWN[u.pathname]; if (o && !u.hash) { o(); return; } keep('pages', [[u.pathname + u.hash, title || ''], ...get('pages', []).filter((p) => p[0] !== u.pathname + u.hash)].slice(0, 6)); native('site', { url: u.href, title: String(title || '').split(':')[0] }); } else native('tab', { url: u.href });
}
const f100 = (v) => (num(v) == null ? null : v * 100);
const More = ({ href, label = 'Open the full page' }) => <div class="acts"><button class="btn line" onClick={() => { native('site', { url: 'https://justhodl.ai' + href, title: '' }); }}>{label}</button></div>;
const Stk = ({ t, n, v, c, sub, spark, go }) => <button class="row" onClick={() => (go ? go() : openChart(t, n))}><div class="m"><b>{shortOf(t)}</b><small>{n}</small></div>{spark}<div class="r"><b class={'n ' + (c || '')} style="font-size:15px">{v}</b>{sub ? <small>{sub}</small> : null}</div></button>;

/* ---------- heat map: every S&P 500 member, sized by market value, coloured by its move ---------- */
function slice(items, x, y, w, h, out) {           // squarified treemap
  const total = items.reduce((a, b) => a + b.v, 0); if (!total || w <= 0 || h <= 0) return;
  const k = (w * h) / total; let i = 0;
  while (i < items.length) {
    const side = Math.min(w, h); let row = [], sum = 0, worst = Infinity;
    while (i + row.length < items.length) {
      const it = items[i + row.length], s = sum + it.v * k, L = s / side, mx = Math.max(...row.map((r) => r.v), it.v) * k, mn = Math.min(...row.map((r) => r.v), it.v) * k, W = Math.max(mx / L / L, L * L / mn);
      if (row.length && W > worst) break; row.push(it); sum = s; worst = W;
    }
    const L = sum / side; let p = 0;
    for (const r of row) { const q = r.v * k / L; out.push(w >= h ? { r, x, y: y + p, w: L, h: q } : { r, x: x + p, y, w: q, h: L }); p += q; }
    if (w >= h) { x += L; w -= L; } else { y += L; h -= L; }
    i += row.length;
  }
}
const SPANS = [['c', 'Day'], ['w', 'Week'], ['m1', 'Month'], ['m3', '3 months'], ['y1', 'Year']], FULL = { c: 3, w: 6, m1: 12, m3: 20, y1: 50 };
export function HeatMap() {
  const [d, s] = useDoc(MAP, { every: 300000, ttl: 240000 }), [k, set] = useState('c'), [sec, setSec] = useState(''), boxes = useRef([]);
  if (!d) return <><Top title="S&P 500 heat map" /><div class="scroll"><Wait s={s} h={460} n={1} /></div></>;
  const draw = (x, w, h) => {
    const all = [], by = new Map(); boxes.current = [];
    for (const t of d.tiles) if (t.mc > 0 && (!sec || t.s === sec)) { if (!by.has(t.s)) by.set(t.s, { v: 0, k: t.s, l: [] }); const g = by.get(t.s); g.v += t.mc; g.l.push({ v: t.mc, t }); }
    slice([...by.values()].sort((a, b) => b.v - a.v), 0, 0, w, h, all);
    x.fillStyle = '#0a0c13'; x.fillRect(0, 0, w, h); x.textAlign = 'center'; x.textBaseline = 'middle';
    for (const g of all) {
      const inner = [], top = !sec && g.h > 40 && g.w > 50 ? 15 : 0;
      slice(g.r.l.sort((a, b) => b.v - a.v), g.x + 1, g.y + top + 1, g.w - 2, g.h - top - 2, inner);
      if (top) { x.fillStyle = '#a7aec2'; x.font = '560 10.5px Geist'; x.textAlign = 'left'; let n = g.r.k; while (n && x.measureText(n).width > g.w - 8) n = n.slice(0, -1); x.fillText(n, g.x + 4, g.y + 9); x.textAlign = 'center'; }
      for (const b of inner) {
        const v = b.r.t[k]; x.fillStyle = heat(v, FULL[k]); x.fillRect(b.x + 0.5, b.y + 0.5, Math.max(0, b.w - 1), Math.max(0, b.h - 1)); boxes.current.push({ ...b, t: b.r.t });
        const f = Math.min(30, (b.w - 5) / (b.r.t.t.length * 0.74), b.h / 2.1); if (f < 7) continue;
        const two = b.h > f * 2.3 && b.w > 30; x.fillStyle = '#fff'; x.font = `640 ${f}px Geist`; x.fillText(b.r.t.t, b.x + b.w / 2, b.y + b.h / 2 - (two ? f * 0.45 : 0));
        if (two) { x.font = `500 ${Math.max(8, f * 0.62)}px Geist`; x.fillStyle = 'rgba(255,255,255,.85)'; x.fillText(pct(v, 1), b.x + b.w / 2, b.y + b.h / 2 + f * 0.6); }
      }
    }
  };
  const tap = (e) => { const r = e.currentTarget.getBoundingClientRect(), X = e.clientX - r.left, Y = e.clientY - r.top, b = boxes.current.find((o) => X >= o.x && X < o.x + o.w && Y >= o.y && Y < o.y + o.h); if (!b) return; buzz(); const t = b.t; open((p) => <div style="padding:0 var(--pad) 6px"><div class="kv">{SPANS.map(([q, l]) => <div key={q}><small>{l}</small><b class={'n ' + tone(t[q])}>{pct(t[q], 1)}</b></div>)}<div><small>From its high</small><b class="n">{pct(t.hi, 1)}</b></div></div><div class="acts" style="padding:18px 0 0"><button class="btn gold" onClick={() => { p.close(); openChart(t.t); }}>Open the chart</button>{!sec ? <button class="btn line" onClick={() => { p.close(); setSec(t.s); }}>Only {t.s}</button> : null}</div></div>, { low: true, title: `${t.t} · ${t.s} · ${big(t.mc, '$')}` }); };
  const br = d.breadth || {};
  return <><Top title="S&P 500 heat map" sub={`${br.advancers} up, ${br.decliners} down${d.live && d.live.as_of ? ' · ' + clock(Date.parse(d.live.as_of)) : ''}`} />
    <Chips of={SPANS} v={k} set={set} /><div style="height:10px" />
    <div class="scroll" style="padding-bottom:0;display:flex;flex-direction:column">{sec ? <button class="chip on" style="align-self:flex-start;margin:0 var(--pad) 8px" onClick={() => setSec('')}>{sec} <Icon n="close" s={14} /></button> : null}<Canvas draw={draw} h={() => Math.max(420, window.innerHeight - (sec ? 190 : 146))} deps={[k, sec, d]} onClick={tap} /></div></>;
}

/* ---------- best trades ---------- */
export function Trades() {
  const [d, s] = useDoc('data/best-trades.json');
  if (!d) return <Wait s={s} h={110} n={5} />;
  const m = d.market || {}, all = [{ ...d.benchmark, bench: true }, ...(d.picks || [])], wait = m.action === 'wait';
  const see = (p) => page(p.name || p.t, <><div class="sec"><div class="card pad"><Spark v={p.spark} w={window.innerWidth - 66} h={90} base /><div class="kv" style="margin-top:14px">{[['Price', px(p.px)], ['Usual 3 months', pct(f100(p.exp_3m), 1), tone(p.exp_3m)], ['Weight', p.weight ? pct(f100(p.weight), 0, false) : null], ['Good case', pct(f100(p.good_3m), 1), 'up'], ['Bad case', pct(f100(p.bad_3m), 1), 'dn'], ['Stop', p.stop ? px(p.stop) : null]].map(([a, b, c]) => (b ? <div key={a}><small>{a}</small><b class={'n ' + (c || '')}>{b}</b></div> : null))}</div></div></div>{(p.why || []).length ? <Sec title="Why">{p.why.map((w) => <p class="why" key={w} style="margin-bottom:8px">{w}</p>)}</Sec> : null}{(p.against || []).length ? <Sec title="Against it">{p.against.map((w) => <p class="why" key={w} style="margin-bottom:8px">{w}</p>)}</Sec> : null}{p.sell_rule ? <Sec title="When to sell"><p class="why">{p.sell_rule}</p></Sec> : null}<div class="acts"><button class="btn gold" onClick={() => openChart(p.t, p.name)}>Open the chart</button></div></>, { sub: p.t, key: 'trade' });
  return <><div class="sec"><div class="card pad"><span class={'tag ' + (wait ? 'warn' : 'up')}>{wait ? 'Wait' : m.action === 'buy' ? 'Buy' : cap(m.action)}</span><p class="why" style="margin-top:10px">{wait ? `${m.wait_count} of ${m.of} market reads say wait, so the tested rule holds cash.` : `${m.of - (m.wait_count || 0)} of ${m.of} market reads allow buying.`}</p></div></div>
    <Sec title="Today's list"><div class="card">{all.map((p) => <button class="row" key={p.t} style="padding:14px 16px" onClick={() => see(p)}><div class="m"><b>{p.t}</b><small>{p.name}</small></div><Spark v={p.spark} w={74} h={32} /><div class="r" style="min-width:70px"><b class={'n ' + tone(p.exp_3m)}>{pct(f100(p.exp_3m), 1)}</b><small>in 3 months</small></div></button>)}</div><p class="note">What each did on average in similar months. A record, not a promise.</p></Sec>
    <Sec title="The market reads"><div class="card">{(m.reads || []).map((r) => <button class="row" key={r.id} onClick={() => openPage(r.page, r.name)}><div class="m"><b>{r.name}</b><small class="wrap">{r.note}</small></div><span class={'tag ' + (r.lean === 'wait' ? 'warn' : r.lean === 'buy' ? 'up' : '')}>{r.read}</span></button>)}</div></Sec><More href="/best-trades.html" /></>;
}

/* ---------- famous investors ---------- */
const COLS = ['#ffc145', '#5aa2ff', '#2fdb93', '#f29b8b', '#b08cff', '#7ed3e6', '#ff8f3f', '#4d525c', '#ff6076'];
const REC = { ahead: ['Beat the S&P 500 since 2000', 'up'], safer: ['Smaller falls than the S&P 500', 'gold'], weak: ['Behind the S&P 500 since 2000', ''] };
function Mix({ mix }) { const l = Object.entries(mix || {}).filter(([, v]) => v > 0.004); return <><div class="mix">{l.map(([k, v]) => <i key={k} style={{ flex: v, background: COLS[Object.keys(mix).indexOf(k) % 9] }} />)}</div><small class="mut" style="font-size:12.5px;display:block">{l.map(([k, v]) => `${k.replace(' (Treasury bills)', '')} ${Math.round(v * 100)}%`).join(' · ')}</small></>; }
export function Investors() {
  const [d, s] = useDoc('data/investor-styles.json');
  if (!d) return <Wait s={s} h={130} n={5} />;
  return <>{d.families.map(([f, title, line]) => <Sec key={f} title={title}><p class="mut" style="margin:-6px 0 12px;font-size:14px">{line}</p>{d.order.filter((k) => d.styles[k].family === f).map((k) => { const y = d.styles[k], r = REC[y.record]; return <button class="card pad" key={k} style="display:block;width:100%;text-align:left;margin-bottom:10px" onClick={() => page(y.name, <Style y={y} />, { sub: y.who })}><div style="display:flex;align-items:center;gap:8px"><b style="font-weight:600;font-size:17px;flex:1">{y.name}</b>{r ? <span class={'tag ' + r[1]}>{r[0].split(' since')[0].replace('S&P 500', 'S&P')}</span> : null}</div><Mix mix={y.mix} /><small class="mut" style="display:block;margin-top:8px;font-size:13px">{y.holdings.length ? y.holdings.slice(0, 7).map((h) => h.t).join('  ') : 'Nothing passes the rules today'}</small></button>; })}</Sec>)}<p class="note">{d.what}</p><More href="/investor-styles.html" /></>;
}
function Style({ y }) {
  return <><div class="sec"><p class="say">{y.idea}</p><div style="height:14px" /><Mix mix={y.mix} />{y.note ? <p class="why" style="margin-top:14px">{y.note}</p> : null}</div>
    {y.holdings.length ? <Sec title="Owns today"><div class="card">{y.holdings.map((h) => <button class="row" key={h.t + h.since} style="align-items:flex-start" onClick={() => page(h.name || h.t, <><div class="sec"><div class="card pad"><div class="kv">{[['Bought', dayYear(h.since)], ['Paid', px(h.px_in)], ['Now', px(h.px)], ['Result', pct(f100(h.result), 1), tone(h.result)], ['Weight', pct(f100(h.weight), 0, false)], ['Stop', h.plan && h.plan.stop ? px(h.plan.stop) : null]].map(([a, b, c]) => (b ? <div key={a}><small>{a}</small><b class={'n ' + (c || '')}>{b}</b></div> : null))}</div></div></div><Sec title="The rule behind it"><p class="why">{h.principle}.</p><p class="why" style="margin-top:8px">{h.why}</p></Sec>{h.plan && h.plan.exit ? <Sec title="What makes it sell"><p class="why">{h.plan.exit}</p>{h.plan.wrong ? <p class="why" style="margin-top:8px">Wrong if: {low(h.plan.wrong).charAt(0).toLowerCase() + h.plan.wrong.slice(1)}</p> : null}</Sec> : null}<div class="acts"><button class="btn gold" onClick={() => openChart(h.t, h.name)}>Open the chart</button></div></>, { sub: h.t, key: 'hold' })}><div class="m"><b>{h.t}{h.side === 'short' ? <span class="tag dn" style="margin-left:6px">short</span> : null}</b><small>{h.principle}</small></div><div class="r"><b class={'n ' + tone(h.result)}>{pct(f100(h.result), 1)}</b><small class="n">{pct(f100(h.weight), 0, false)}</small></div></button>)}</div></Sec> : null}
    {y.exits.length ? <Sec title="Sold lately"><div class="card">{y.exits.slice(0, 6).map((h) => <button class="row" key={h.t + h.out} onClick={() => openChart(h.t, h.name)}><div class="m"><b>{h.t}</b><small class="wrap">{day(h.out)}: {h.rule}</small></div><b class={'n ' + tone(h.result)}>{pct(f100(h.result), 1)}</b></button>)}</div></Sec> : null}
    <Sec title="What the rules can't copy"><p class="why">{y.cannot}</p></Sec></>;
}

/* ---------- market AI ---------- */
const STAND = { firm: ['Better than guessing', 'up'], weak: ['Small edge', 'gold'], none: ['No edge yet', ''] };
export function MarketAI() {
  const [d, s] = useDoc('data/market-ai.json'), [g, set] = useState('up');
  if (!d) return <Wait s={s} />;
  const m = [...d.macro].sort((a, b) => 'fwn'.indexOf(a.standing[0]) - 'fwn'.indexOf(b.standing[0])), sp = d.stocks.groups['S&P 500'];
  return <><Sec title="What happens next"><div class="card">{m.map((x) => { const st = STAND[x.standing] || STAND.none; return <div class="pad" key={x.id} style="border-bottom:1px solid var(--line)"><div style="display:flex;gap:10px;align-items:baseline"><b style="flex:1;font-weight:540">{x.name}</b><b class="n" style={{ fontSize: 19, opacity: x.standing === 'none' ? 0.55 : 1 }}>{Math.round(x.odds * 100)}%</b></div><div style="position:relative;height:5px;border-radius:3px;background:var(--s3);margin:9px 0"><i style={{ position: 'absolute', left: 0, top: 0, bottom: 0, borderRadius: 3, width: x.odds * 100 + '%', background: x.standing === 'none' ? '#565b66' : 'var(--gold)' }} /><i style={{ position: 'absolute', top: -3, height: 11, width: 2, left: x.base * 100 + '%', background: '#fff' }} /></div><small class="mut" style="font-size:12.5px"><span class={st[1] === 'up' ? 'up' : st[1] === 'gold' ? 'goldc' : ''}>{st[0]}</span> · usual {Math.round(x.base * 100)}%</small></div>; })}</div><p class="note">The white mark is how often it happens anyway. "No edge yet" means the forecast is just that usual rate.</p></Sec>
    <Sec title="Asset classes, best first"><div class="card">{d.assets.slice(0, 12).map((a) => <div class="row" key={a.id}><b class="n dim" style="width:22px">{a.place}</b><div class="m"><b>{a.name}</b><small>{cap(a.cls)}</small></div>{a.bands && a.bands['91'] ? <small class="n mut" style="text-align:right">{pct(f100(a.bands['91'][0]), 1)} to {pct(f100(a.bands['91'][1]), 1)}<small>next 3 months</small></small> : null}</div>)}</div></Sec>
    {sp ? <Sec title="S&P 500 stocks"><Seg of={[['up', 'Most likely ahead'], ['down', 'Most likely behind']]} v={g} set={set} /><div class="card" style="margin-top:10px">{sp[g].slice(0, 12).map((x) => <Stk key={x.t} t={x.t} n={(x.why || []).slice(0, 2).join(', ')} v={(x.odds1 * 100).toFixed(1) + '%'} />)}</div><p class="note">Odds of beating the average member next month. Single stocks have shown no edge so far.</p></Sec> : null}<More href="/ai.html" /></>;
}

/* ---------- final decisions ---------- */
export function Decisions() {
  const [d, s] = useDoc('data/decision-desk.json'); if (!d) return <Wait s={s} />;
  const c = d.conclusion, g = [...new Set(d.topics.map((t) => t.group))];
  return <><div class="sec"><p class="say">{c.text}</p><div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:14px">{(c.favor || []).map((x) => <span class="tag up" key={x.id}>Favor {x.short}</span>)}{(c.avoid || []).map((x) => <span class="tag dn" key={x.id}>Less {x.short}</span>)}</div></div>{g.map((k) => <Sec title={k} key={k}><div class="card">{d.topics.filter((t) => t.group === k).map((t) => <button class="row" key={t.id} onClick={() => openPage(t.page, t.name)}><span class={'n ' + (t.grade === 'A' || t.grade === 'B' ? 'goldc' : 'dim')} style="width:16px;font-weight:650">{t.grade}</span><div class="m"><b>{t.name}</b><small class="wrap">{t.label}</small></div><b class={t.call === 'up' ? 'up' : t.call === 'down' ? 'dn' : 'dim'}>{t.call === 'up' ? '▲' : t.call === 'down' ? '▼' : '–'}</b></button>)}</div></Sec>)}<p class="note">A and B carried weight and still worked after 2010. D and E have no tested edge.</p><More href="/decisions.html" /></>;
}

/* ---------- alarms and risk ---------- */
const BAND = (b) => (/CALM|NORMAL|LOW/.test(b) ? 'up' : /WATCH/.test(b) ? 'warn' : 'dn');
export function Alarms() {
  const [d, s] = useDoc('data/alarm-board.json'), a = useMemo(() => d && alarms.alarmsFrom(d), [d]);
  if (!a) return <Wait s={s} h={120} n={4} />;
  const up = a.blocks.filter((b) => BAND(b.band) !== 'up').length, l = [...a.blocks].sort((x, y) => HARD(y.band) - HARD(x.band) || y.score - x.score);
  return <><div class="sec" style="padding-top:8px"><p class="say">{up ? `${up} of ${a.blocks.length} alarms are up.` : 'All calm.'}</p></div>
    <div class="sec" style="padding-top:18px">{l.map((b) => <button class="card pad alarm" key={b.id} onClick={() => page(b.title, <AlarmPage b={b} />, { key: 'alarm' })}><div style="display:flex;align-items:center;gap:10px"><b style="font-size:18px;font-weight:640;letter-spacing:-.02em;flex:1">{b.title}</b><span class={'tag ' + BAND(b.band)}>{low(b.band)}</span></div><div style="display:flex;align-items:center;gap:14px;margin-top:14px"><div class="gbar"><i style={{ width: Math.max(2, Math.min(100, b.score > 0 ? b.score : b.flagged / (b.parts || 1) * 100)) + '%', background: INK[BAND(b.band)] }} /></div><b class="n" style="font-size:20px;font-weight:660;letter-spacing:-.03em;min-width:30px;text-align:right">{b.score > 0 ? Math.round(b.score) : `${b.flagged}/${b.parts}`}</b></div><small class="mut" style="display:block;margin-top:10px;font-size:14.5px">{b.flagged ? `${b.flagged} of ${b.parts} parts show stress` : 'No part shows stress'}</small></button>)}<p class="note" style="padding:6px 4px 0">Scores run from 0 to 100, against each one's own past.</p></div><More href="/alarm-board.html" /></>;
}
const HARD = (b) => ['CALM', 'NORMAL', 'LOW', 'WATCH', 'ELEVATED', 'STRESSED', 'CRISIS'].indexOf(String(b).toUpperCase()), INK = { up: 'var(--up)', warn: 'var(--warn)', dn: 'var(--dn)' };
function AlarmPage({ b }) {
  return <><div class="sec" style="padding-top:8px"><div class="card pad"><div style="display:flex;align-items:flex-end;gap:10px"><span class="big n">{b.score > 0 ? Math.round(b.score) : b.flagged}</span><span class="mut" style="padding-bottom:3px">of {b.score > 0 ? 100 : `${b.parts} parts`}</span><b style={{ marginLeft: 'auto', color: INK[BAND(b.band)], fontWeight: 640, fontSize: 18 }}>{low(b.band)}</b></div>{b.why.slice(0, 2).map((w) => <p class="why" key={w} style="margin-top:14px">{w}</p>)}</div></div>
    {b.top.length ? <Sec title="What moves it"><div class="card">{b.top.map((t) => <button class="row" key={t.id} onClick={() => openPage(b.href, b.title)}><div class="m"><b style="white-space:normal;font-size:14.5px">{t.name}</b><small>{day(t.date)}</small></div><div class="r"><b class="n">{t.value}</b><small class={BAND(t.band) === 'up' ? '' : BAND(t.band)}>{low(t.band)}</small></div></button>)}</div></Sec> : null}<div class="acts"><button class="btn line" onClick={() => openPage(b.href, b.title)}>Open the full page</button></div></>;
}

/* ---------- smart money, S&P 500 screens ---------- */
const T = { good: 'up', bad: 'dn', warn: 'warnc' };
function Tabs({ lists, row, foot }) {
  const [k, set] = useState(lists[0].id), b = lists.find((x) => x.id === k) || lists[0];
  return <><div style="padding-top:8px"><Chips of={lists.map((x) => [x.id, x.label])} v={k} set={set} /></div><Sec title={b.title}>{b.why ? <p class="mut" style="margin:-6px 0 10px;font-size:14px">{b.why}</p> : null}<div class="card">{b.rows.length ? b.rows.map(row) : <div class="pad mut">None today.</div>}</div>{b.total > b.rows.length ? <p class="note">{b.rows.length} of {b.total}, the strongest first.</p> : null}</Sec>{foot}</>;
}
export function Smart() {
  const [d, s] = useDoc('data/smart-money-footprints.json'), b = useMemo(() => d && boards.buildBoards(d), [d]); if (!b) return <Wait s={s} n={8} />;
  return <><div class="sec" style="padding-bottom:6px"><p class="say">{b.breadth}</p></div><Tabs lists={b.boards.filter((x) => x.rows.length)} row={(r) => <button class="row" key={r.t} onClick={() => openChart(r.t, r.name)}><div class="m"><b>{r.t}</b>{r.name ? <small>{r.name}</small> : null}{r.sub ? <small>{r.sub}</small> : null}</div><div class="r"><b class={'n ' + (T[r.tone] || '')}>{r.value}</b></div></button>} /><More href="/smart-money-footprints.html" /></>;
}
export function Screens() {
  const [d, s] = useDoc('data/sp500-watch.json'), b = useMemo(() => d && spxwatch.spxFrom(d), [d]); if (!b) return <Wait s={s} n={8} />;
  return <Tabs lists={b.lists.filter((x) => x.rows.length)} row={(r) => <button class="row" key={r.t} onClick={() => openChart(r.t, r.name)}><div class="m"><b>{r.t}</b><small>{r.note || r.name}</small></div><div class="r"><b class={'n ' + (T[r.tone] || '')}>{r.value}</b><small class="n">{px(r.px)}</small></div></button>} foot={<p class="note">Read from {b.rule}, close of {day(b.asOf)}.</p>} />;
}

/* ---------- yield curves ---------- */
export function Curves() {
  const [d, s] = useDoc('data/world-curves.json'), [cc, set] = useState('US'); if (!d) return <Wait s={s} h={260} n={2} />;
  const c = d.curves.find((x) => x.cc === cc) || d.curves[0], at = (t) => Math.sqrt(t), pts = [...c.now, ...(c.ago || [])], lo = Math.min(...pts.map((p) => p[1])), hi = Math.max(...pts.map((p) => p[1])), xm = at(Math.max(...pts.map((p) => p[0])));
  const draw = (x, w, h) => {
    const X = (t) => 14 + at(t) / xm * (w - 60), Y = (v) => 14 + (hi - v) / (hi - lo || 1) * (h - 44);
    x.clearRect(0, 0, w, h); x.font = '500 11px Geist';
    for (let i = 0; i < 4; i++) { const v = lo + (hi - lo) * i / 3; x.strokeStyle = '#1c2130'; x.beginPath(); x.moveTo(14, Y(v)); x.lineTo(w - 44, Y(v)); x.stroke(); x.fillStyle = '#7f879e'; x.fillText(v.toFixed(2), w - 38, Y(v) + 4); }
    let was = -99; for (const [t] of c.now) { if (X(t) - was < 26) continue; was = X(t); x.fillText(t < 1 ? Math.round(t * 12) + 'M' : t + 'Y', X(t) - 7, h - 8); }
    const line = (l, col, wd, dash) => { x.strokeStyle = col; x.lineWidth = wd; x.setLineDash(dash); x.beginPath(); l.forEach(([t, v], i) => (i ? x.lineTo(X(t), Y(v)) : x.moveTo(X(t), Y(v)))); x.stroke(); x.setLineDash([]); };
    if (c.ago) line(c.ago, '#7f879e', 1.5, [4, 4]); line(c.now, '#ffc145', 2.5, []); x.fillStyle = '#ffc145'; for (const [t, v] of c.now) { x.beginPath(); x.arc(X(t), Y(v), 3, 0, 7); x.fill(); }
  };
  const lead = (d.lead || []).map((i) => d.lines.find((l) => l.id === i)).filter(Boolean);
  return <><Chips of={d.curves.map((x) => [x.cc, x.n])} v={cc} set={set} /><Sec title={c.n}><div class="card" style="padding:10px 0 4px"><Canvas draw={draw} h={240} deps={[cc, d]} /></div><p class="note"><span class="goldc">Now</span> against a year ago, dashed.</p></Sec><Sec title="Spreads to watch"><div class="card">{lead.map((l) => <button class="row" key={l.id} onClick={() => openPage('/world-curves.html#' + l.id, l.n)}><div class="m"><b>{l.s || l.n}</b><small>{l.neg ? 'Below zero' : cap(l.state)}, year {num(l.moves && l.moves['1Y']) != null ? (l.moves['1Y'] > 0 ? '+' : '−') + Math.abs(l.moves['1Y']).toFixed(2) : '–'}</small></div><b class={'n ' + (l.v < 0 ? 'dn' : '')}>{l.v < 0 ? '−' : ''}{Math.abs(l.v).toFixed(2)}</b></button>)}</div></Sec>{(d.read || []).slice(0, 3).map((t) => <p class="why" key={t} style="padding:14px 18px 0">{t}</p>)}<More href="/world-curves.html" /></>;
}

/* ---------- world markets ---------- */
const FLAG = (c) => (/^[A-Z]{2}$/.test(c || '') ? String.fromCodePoint(...[...c].map((x) => 127397 + x.charCodeAt(0))) : '');
export function World() {
  const [d, s] = useDoc('data/world-indices.json'), [k, set] = useState('1M'); if (!d) return <Wait s={s} n={8} />;
  const l = [...d.markets].filter((m) => num(m.ch && m.ch[k]) != null).sort((a, b) => (b.sym === SPX) - (a.sym === SPX) || b.ch[k] - a.ch[k]), full = { '1D': 2, '1W': 5, '1M': 9, '3M': 15, '1Y': 40 }[k];
  return <><div class="sec"><div class="grid2">{d.groups.slice(0, 4).map((g) => <div class="gauge" key={g.id}><b>{g.short}</b><strong class={g.now.net > 5 ? 'up' : g.now.net < -5 ? 'dn' : ''}>{g.now.label}</strong><small>{g.now.counts.BOOMING + g.now.counts.RISING} rising, {g.now.counts.FALLING + g.now.counts.DUMPING} falling</small></div>)}</div></div><div style="padding:18px 16px 12px"><Seg of={['1D', '1W', '1M', '3M', '1Y'].map((x) => [x, x])} v={k} set={set} /></div><div style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px;padding:0 var(--pad)">{l.map((m) => <button key={m.sym} style={{ background: heat(m.ch[k], full), borderRadius: 11, minHeight: 70, padding: '8px 9px', textAlign: 'left' }} onClick={() => openChart(m.sym, m.name)}><small style="font-size:12px;display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">{FLAG(m.iso2)} {m.name}</small><b class="n" style="font-size:17px;font-weight:570">{pct(m.ch[k], 1)}</b></button>)}</div><p class="note">Each market in its own currency, S&P 500 first.</p></>;
}

/* ---------- news ---------- */
const newsAt = (d) => { const p = nyParts(Date.now()), off = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute) - Math.floor(Date.now() / 60000) * 60000, ms = Date.parse(String(d).slice(0, 16).replace(' ', 'T') + ':00Z') - off; return isFinite(ms) ? new Date(ms).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : ''; };
export function News() {
  const [d, s] = useDoc('data/finviz-news.json', { every: 600000 }); if (!d) return <Wait s={s} h={76} n={8} />;
  return <div class="sec"><div class="card">{quickfeeds.marketNews(d).map((n) => <button class="row" key={n.url} style="align-items:flex-start" onClick={() => openPage(n.url, n.source)}><div class="m"><b style="white-space:normal;font-weight:500">{n.title}</b><small>{n.source} · {newsAt(n.date)}{n.tickers.length ? ' · ' + n.tickers.join(' ') : ''}</small></div></button>)}</div></div>;
}

/* ---------- industry leaders ---------- */
export function Leaders() {
  const [d, s] = useDoc('data/industry-leaders-map.json'), [k, set] = useState('d');
  const l = useMemo(() => { if (!d) return []; const by = new Map(); for (const t of d.tiles) { if (!by.has(t.ind)) by.set(t.ind, []); by.get(t.ind).push(t); } return [...by].map(([ind, a]) => ({ ind, a: a.sort((x, y) => (x.ind_rank || 9) - (y.ind_rank || 9)).slice(0, 4), v: a.reduce((x, y) => x + (y[k] || 0) * y.mc, 0) / a.reduce((x, y) => x + y.mc, 0) })).sort((x, y) => y.v - x.v); }, [d, k]);
  if (!d) return <Wait s={s} n={8} />;
  const full = { d: 3, w: 7, m: 14, q: 24, y: 50 }[k];
  return <><div style="padding:8px var(--pad) 0"><Seg of={[['d', 'Day'], ['w', 'Week'], ['m', 'Month'], ['q', '3M'], ['y', 'Year']]} v={k} set={set} /></div>{l.map((g) => <section class="sec" key={g.ind} style="padding-top:16px"><header style="margin-bottom:7px"><h2 style="font-size:15px">{g.ind}</h2><b class={'n ' + tone(g.v)}>{pct(g.v, 1)}</b></header><div style="display:grid;grid-template-columns:repeat(4,1fr);gap:4px">{g.a.map((t) => <button key={t.t} style={{ background: heat(t[k], full), borderRadius: 10, padding: '8px 4px', minHeight: 54 }} onClick={() => openChart(t.t, t.n)}><b style="display:block;font-weight:620;font-size:14px">{t.t}</b><small class="n" style="font-size:12px">{pct(t[k], 1)}</small></button>)}</div></section>)}</>;
}

/* ---------- everything else ---------- */
const deskTitle = (d) => String((d && d.title) || '').replace(/&amp;/g, '&');
export function AllTools() {
  const [d, s] = useDoc('data/desktop/app-index.json', { ttl: 3600000 }), [q, set] = useState(''); if (!d) return <><Top title="All tools" /><div class="scroll"><Wait s={s} n={9} /></div></>;
  const by = new Map(d.desks.map((x) => [x.key, x])), item = (i) => { const k = i.type === 'desk' ? by.get(i.key) : null, t = i.title || deskTitle(k), [a, ...b] = t.split(': '); return { href: i.href || (k && k.href), t: a, sub: b.join(': ') || (k && k.subtitle) || '' }; };
  const n = q.trim().toLowerCase(), hit = (x) => x.href && (!n || (x.t + ' ' + x.sub).toLowerCase().includes(n)), secs = d.sections.map((x) => ({ ...x, l: x.items.map(item).filter(hit) })).filter((x) => x.l.length), seen = new Set(secs.flatMap((x) => x.l.map((y) => y.href.split('?')[0]))), rest = n ? d.pages.filter((p) => p.title.toLowerCase().includes(n) && !seen.has(p.href)).slice(0, 40) : [];
  const R = (x) => <button class="row" key={x.href + x.t} onClick={() => openPage(x.href, x.t)}><div class="m"><b>{x.t}</b>{x.sub ? <small>{cap(x.sub)}</small> : null}</div><Icon n="next" style="width:16px;color:var(--dim)" /></button>;
  return <><Top title="All tools" /><div class="find"><Icon n="search" s={19} /><input placeholder="Search your tools" aria-label="Search your tools" value={q} onInput={(e) => set(e.target.value)} /></div><div class="scroll">{secs.map((x) => <Sec key={x.id} title={x.title} style="padding-top:12px;padding-bottom:12px"><div class="card">{x.l.map(R)}</div></Sec>)}{rest.length ? <Sec title="More pages"><div class="card">{rest.map((p) => R({ href: p.href, t: p.title, sub: p.category }))}</div></Sec> : null}{!secs.length && !rest.length ? <Empty title="No tool by that name">Try a shorter word.</Empty> : null}</div></>;
}

const show = (title, B, sub) => () => page(title, <B />, { sub });
const P = {
  heat: () => open(() => <HeatMap />, { key: 'heat' }), trades: show('Best trades', Trades), stars: show('Famous investors', Investors), ai: show('Market AI', MarketAI), decide: show('Final decisions', Decisions), alarms: show('Alarms', Alarms), smart: show('Smart money', Smart), screens: show('S&P 500 screens', Screens), curves: show('Yield curves', Curves), world: show('World markets', World), cal: () => window.__go('cal'), news: show('News', News), leaders: show('Industry leaders', Leaders),
};
export const goTool = (k) => P[k]();
// Pages that have a phone version open as that.
const OWN = { '/market-map.html': P.heat, '/best-trades.html': P.trades, '/investor-styles.html': P.stars, '/ai.html': P.ai, '/decisions.html': P.decide, '/alarm-board.html': P.alarms, '/smart-money-footprints.html': P.smart, '/world-curves.html': P.curves, '/world-indices.html': P.world, '/industry-leaders-map.html': P.leaders };
const MAIN = [['trades', 'trophy', 'Best trades', 'What to buy, and when to sell'], ['heat', 'heat', 'Heat map', 'All 500 stocks of the S&P 500'], ['alarms', 'siren', 'Alarms', 'Stress, liquidity and black swans']];
const REST = [['smart', 'whale', 'Smart money', 'What informed money buys and sells'], ['stars', 'crown', 'Famous investors', 'What their rules own today'], ['screens', 'filter', 'S&P 500 screens', 'Lows, highs and squeezes'], ['leaders', 'target', 'Industry leaders', 'The top four of 142 industries'], ['ai', 'brain', 'Market AI', 'Odds, with their record'], ['decide', 'scale', 'Final decisions', 'One call per topic'], ['world', 'globe', 'World markets', 'Who is rising, who is falling'], ['curves', 'curve', 'Yield curves', '39 countries'], ['news', 'news', 'News', 'Latest headlines'], ['all', 'tools', 'All tools', 'Every page you built']];
const go = (k) => { buzz(); if (k === 'all') open(() => <AllTools />, { key: 'all' }); else P[k](); };
export function MoreTab() {
  const who = useSignal(me), m = useSignal(member), [al] = useStore('alerts', []), wait = al.filter((a) => !a.hit).length;
  return <><div class="top"><h1>More</h1><button class="ib" aria-label="Account and settings" onClick={() => page('Account', <You inPage />, { key: 'you' })}><Avatar name={(m && m.name) || (who && who.email)} s={36} /></button></div>
    <button class="find" onClick={() => open(() => <SearchSheet title="Any market, series or page" pages pick={(s, n) => openChart(s, n)} />, { key: 'search' })}><Icon n="search" s={20} />Any market, series or page</button>
    <div class="sec" style="padding-top:8px">{MAIN.map(([k, ic, t, s]) => <button class="tool" key={k} onClick={() => go(k)}><span class="ic"><Icon n={ic} s={25} /></span><span class="m"><b>{t}</b><small>{s}</small></span><Icon n="next" s={18} /></button>)}
      <button class="tool" onClick={() => page('Price alerts', <Alerts />)}><span class="ic"><Icon n="bell" s={25} /></span><span class="m"><b>Price alerts</b><small>{wait ? `${wait} waiting` : 'None set yet'}</small></span><Icon n="next" s={18} /></button></div>
    <Sec title="Also here"><div class="card">{REST.map(([k, ic, t, s]) => <button class="row" key={k} onClick={() => go(k)}><Icon n={ic} style="color:var(--mut)" /><div class="m"><b>{t}</b><small>{s}</small></div><Icon n="next" s={16} style="color:var(--dim)" /></button>)}</div></Sec><div style="height:32px" /></>;
}
