// The chart feed: shared charts, most thumbs up on top, each with its view, its survey and its own chat.
import { useEffect, useLayoutEffect, useRef, useState } from 'preact/hooks';
import { Icon, open, close, toast, Top, Seg, Chips, Avatar, Empty, Skel } from './lib/ui.jsx';
import { api, picture, member, feedVersion, changed, whoami, join, RULES } from './lib/floor.js';
import { me, owns, JOIN } from './lib/auth.js';
import { buzz, native } from './lib/native.js';
import { judge } from 'site:rights';
import { words } from './compose.jsx';
import { get, set as keep, useSignal, useStore } from './lib/store.js';
import { ago, px, pct, tone, clock } from './lib/fmt.js';
import { shortOf, useLive, learn, openChartData } from './lib/market.js';
import { openChart } from './chart.jsx';
import { signInFirst } from './you.jsx';
import { drawn } from './recipe.js';
import { RulesCard } from './rules.jsx';

const SORT = [['top', 'Top'], ['new', 'New'], ['talk', 'Most talked']];
const SPAN = [['day', 'Today'], ['week', 'This week'], ['month', 'This month'], ['all', 'All time']];
const STANCE = { up: ['Bullish', 'up'], dn: ['Bearish', 'dn'], flat: ['Watching', ''] };

// Cards slide to their new place when a vote moves them.
function useSlide(ref, key) {
  const was = useRef(new Map());
  useLayoutEffect(() => {
    const el = ref.current; if (!el) return;
    const now = new Map(), y0 = el.getBoundingClientRect().top;
    for (const c of el.children) if (c.dataset.id) now.set(c.dataset.id, c.getBoundingClientRect().top - y0);
    for (const c of el.children) { const a = was.current.get(c.dataset.id), b = now.get(c.dataset.id); if (a != null && b != null && Math.abs(a - b) > 4 && c.animate) c.animate([{ transform: `translateY(${a - b}px)`, zIndex: 2 }, { transform: 'none', zIndex: 2 }], { duration: 480, easing: 'cubic-bezier(.22,.9,.3,1)' }); }
    was.current = now;
  }, [key]);
}

export function FeedTab({ on, inner }) {
  const who = useSignal(me), v = useSignal(feedVersion), m = useSignal(member);
  const [sort, setSort] = useStore('feedSort', 'top'), [span, setSpan] = useStore('feedSpan', 'all');
  const [s, set] = useState({ list: null, busy: false, err: null, more: null }), box = useRef(null), run = useRef(0);
  const ranks = useRef(get('ranks', {})), fab = useRef(null);
  useEffect(() => { const t = fab.current && fab.current.closest('.tab'); if (!t) return undefined; let y0 = t.scrollTop; const f = () => { const y = t.scrollTop, el = fab.current; if (el && Math.abs(y - y0) > 6) { el.classList.toggle('away', y > y0 && y > 60); y0 = y; } }; t.addEventListener('scroll', f, { passive: true }); return () => t.removeEventListener('scroll', f); }, [!!who]);
  const load = async (more) => {
    const id = ++run.current; set((x) => ({ ...x, busy: true, err: null }));
    try {
      const r = await api('feed', { sort, span, ...(more ? { after: more } : {}) });
      if (id !== run.current) return;
      set((x) => { const list = more ? [...x.list, ...r.list.filter((p) => !x.list.some((o) => o.id === p.id))] : r.list; return { list, busy: false, err: null, more: r.more }; });
      if (!more && sort === 'top') { const n = {}; r.list.forEach((p, i) => { n[p.id] = i + 1; }); keep('ranks', n); }
    } catch (e) { if (id === run.current) set((x) => ({ ...x, busy: false, err: e })); }
  };
  useEffect(() => { if (!who) { set({ list: null, busy: false, err: null, more: null }); return; } if (on) { if (!m) whoami().catch(() => {}); load(); } }, [who && who.email, sort, span, on, v]);
  const list = s.list || [];
  useSlide(box, list.map((p) => p.id).join());
  const vote = async (p) => {
    const up = !p.mine; buzz(up ? 'ok' : 'tick');
    const put = (o) => set((x) => { const l = x.list.map((q) => (q.id === p.id ? { ...q, ...o } : q)); if (sort === 'top') l.sort((a, b) => b.up - a.up || b.at - a.at); return { ...x, list: l }; });
    put({ mine: up, up: p.up + (up ? 1 : -1), pop: up });
    try { const r = await api('up', { id: p.id, on: up }); put({ up: r.up, mine: r.mine }); } catch (e) { put({ mine: p.mine, up: p.up, pop: false }); toast(e.message); }
  };
  const patch = (id, o) => set((x) => ({ ...x, list: x.list.map((q) => (q.id === id ? { ...q, ...o } : q)) }));
  return <>
    {inner && !(m && m.owner && JOIN) ? null : <div class="top" style={inner ? 'min-height:0;padding-top:0;padding-bottom:0' : ''}><h1>{inner ? '' : 'Feed'}</h1>{m && m.owner && JOIN ? <button class="ib" aria-label="Who can join, reports" onClick={() => open(() => <Desk />, { key: 'desk' })}><Icon n="flag" /></button> : null}</div>}
    {!who ? <SignCard /> : <>
      <div style="padding:0 var(--pad) 10px"><Seg of={SORT} v={sort} set={setSort} /></div>
      {sort !== 'new' ? <Chips of={SPAN} v={span} set={setSpan} /> : null}
      <div style="height:8px" />
      {!s.list && s.busy ? <div class="sec" style="padding-top:8px"><Skel h={420} n={2} /></div> : null}
      {s.err && !s.list ? (s.err.code === 'rules' ? <Rules /> : s.err.code === 'code' ? <Empty title="You need a code"><p>{s.err.message}</p><Invite /></Empty> : <Empty title={{ closed: 'Not open yet', confirm: 'One step left', signin: 'Sign in for the feed' }[s.err.code] || 'The feed did not open'}><p>{s.err.message}</p><button class="btn line" style="margin-top:18px" onClick={() => (s.err.code === 'signin' ? signInFirst() : load())}>{s.err.code === 'signin' ? 'Sign in' : 'Try again'}</button></Empty>) : null}
      {s.list && !list.length ? <Empty title={span === 'all' || sort === 'new' ? 'No charts yet' : 'Nothing in this time'}><p>{span === 'all' || sort === 'new' ? 'Open any chart, draw on it and press Share. The chart with the most thumbs up sits on top.' : 'Pick a longer time.'}</p>{span === 'all' || sort === 'new' ? <button class="btn gold" style="margin-top:20px" onClick={() => window.__go('chart')}>Open a chart</button> : null}</Empty> : null}
      <div ref={box}>{list.map((p, i) => <Post key={p.id} p={p} i={i} ranked={sort === 'top'} was={ranks.current[p.id]} vote={() => vote(p)} patch={(o) => patch(p.id, o)} />)}</div>
      {s.more ? <div class="acts"><button class="btn line" disabled={s.busy} onClick={() => load(s.more)}>Show more</button></div> : <div style="height:90px" />}
      <button class="fab" ref={fab} onClick={() => { buzz(); if (owns()) { window.__go('chart'); toast('Set up the chart, then press Post to X'); } else open((x) => <What {...x} />, { low: true, title: 'What do you want to share?' }); }}><Icon n="plus" />Share a chart</button>
    </>}
  </>;
}
const What = ({ close: x }) => <div class="card" style="margin:0 var(--pad) 8px"><button class="row" onClick={() => { x(); window.__go('chart'); toast('Set up the chart, then press Post to X'); }}><Icon n="chart" /><div class="m"><b>A chart</b><small class="wrap">Coins, interest rates, the US economy</small></div></button><button class="row" onClick={() => { x(); words(); }}><Icon n="chat" /><div class="m"><b>A view on a stock</b><small class="wrap">Your words, levels and a survey, no price chart</small></div></button></div>;
const SignCard = () => <Empty title="Share charts, talk, vote"><p>Sign in with your JustHodl account to post a chart, chat about it and vote.</p><button class="btn gold" style="margin-top:20px" onClick={() => signInFirst()}>Sign in</button></Empty>;
function Invite() { const [c, set] = useState(''), [b, busy] = useState(false); return <div style="margin-top:20px"><input class="fld" placeholder="Invite code" value={c} onInput={(e) => set(e.target.value)} /><button class="btn gold" style="margin-top:10px" disabled={b || !c.trim()} onClick={async () => { busy(true); try { await join({ invite: c.trim(), agree: RULES }); changed(); } catch (e) { toast(e.message); } busy(false); }}>Join</button></div>; }

// A person's first time: what the feed is, its rules, one tick, in.
function Rules() {
  const [ok, set] = useState(false), [b, busy] = useState(false);
  return <div class="sec"><p class="say">Share a chart, say what you see, and let people vote on it.</p><RulesCard /><button class="row card" role="checkbox" aria-checked={ok} style="margin-top:12px" onClick={() => { buzz(); set(!ok); }}><span style={{ width: 24, height: 24, borderRadius: 7, border: '2px solid ' + (ok ? 'var(--gold)' : 'var(--dim)'), background: ok ? 'var(--gold)' : 'none', color: '#1c1303', display: 'grid', placeItems: 'center', flex: 'none' }}>{ok ? <Icon n="ok" s={17} /> : null}</span><div class="m" style="font-weight:530">I am 18 or older and I'll keep to these rules</div></button><button class="btn gold" style="margin:14px 0 30px" disabled={!ok || b} onClick={async () => { busy(true); try { await join({ agree: RULES }); buzz('ok'); changed(); } catch (e) { toast(e.message); } busy(false); }}>Join the feed</button></div>;
}
// A member's chart is drawn on this phone from its recipe, with the prices up to the day it was posted.
function Drawn({ p }) {
  const [src, set] = useState(null), ref = useRef(null);
  useEffect(() => { let live = true; const o = new IntersectionObserver((e) => { if (e.some((x) => x.isIntersecting)) { o.disconnect(); drawn(p).then((u) => live && set(u), () => live && set('')); } }, { rootMargin: '500px' }); o.observe(ref.current); return () => { live = false; o.disconnect(); }; }, [p.id]);
  return <button ref={ref} style={{ display: 'block', width: '100%', aspectRatio: src ? 'auto' : '1080/1000', background: 'var(--s1)' }} aria-label={'Open the chart of ' + p.name} onClick={() => src && open(() => <Look src={src} p={p} />, { key: 'look' })}>{src ? <img src={src} alt={`Chart of ${p.name}`} style="width:100%;display:block" /> : src === '' ? <span class="dim">The chart did not come</span> : null}</button>;
}
function Pic({ p }) {
  const [src, set] = useState(null), ref = useRef(null);
  useEffect(() => { let live = true; const o = new IntersectionObserver((e) => { if (e.some((x) => x.isIntersecting)) { o.disconnect(); picture(p.id).then((u) => live && set(u), () => live && set('')); } }, { rootMargin: '600px' }); o.observe(ref.current); return () => { live = false; o.disconnect(); }; }, [p.id]);
  return <button ref={ref} style={{ display: 'block', width: '100%', aspectRatio: `${p.pic.w}/${p.pic.h}`, background: 'var(--s1)' }} aria-label={'Open the chart of ' + p.name} onClick={() => src && open(() => <Look src={src} p={p} />, { key: 'look' })}>{src ? <img src={src} alt={`Chart of ${p.name}`} style="width:100%;display:block" /> : src === '' ? <span class="dim">Picture not here</span> : null}</button>;
}
const tvOf = (sym) => { const t = judge.tvSymbol(sym); return t ? 'https://www.tradingview.com/chart/?symbol=' + encodeURIComponent(t) : ''; };
const can = (sym) => owns() || sym.startsWith('feed:');
const Look = ({ src, p }) => <><Top title={shortOf(p.sym)} sub={p.by.name} /><div style="flex:1;overflow:auto;display:grid;place-items:center;touch-action:pan-x pan-y pinch-zoom"><img src={src} alt={`Chart of ${p.name}`} style="width:100%" /></div>{can(p.sym) ? <div class="acts"><button class="btn gold" onClick={() => { close(); openChart(p.sym, p.name); }}>Open the live chart</button></div> : null}</>;

export function Post({ p, i, ranked, was, vote, patch, full }) {
  const [all, setAll] = useState(!!full), st = STANCE[p.stance] || STANCE.flat, mine = owns(), live = useLive(mine && p.px != null ? p.sym : ''), q = live.get(p.sym), [grown, setGrown] = useState(null);
  useEffect(() => { if (!p.how) return; let on = true; openChartData(p.sym).then((d) => { const day = new Date(p.at).toISOString().slice(0, 10), then = d.obs.filter((o) => o[0] <= day).pop(), now = d.obs[d.obs.length - 1]; if (on && then && now[0] > then[0] && then[1] > 0) setGrown((now[1] / then[1] - 1) * 100); }, () => {}); return () => { on = false; }; }, [p.id]);
  const since = p.how ? (/^feed:(us|curve|fed|sofr|jobless|inwork)/.test(p.sym) ? null : grown) : q && p.px ? (q.px / p.px - 1) * 100 : null, mv = ranked && was ? was - (i + 1) : 0, right = since != null && p.stance !== 'flat' && Math.abs(since) >= 0.1 ? (since > 0) === (p.stance === 'up') : null;
  learn(p.sym, p.name);
  const talk = () => open(() => <Talk p={p} patch={patch} />, { key: 'talk' });
  return <article class={'post' + (ranked && i === 0 && p.up > 0 ? ' first' : '')} data-id={p.id}>
    <div class="by">{ranked ? <div><div class="rk n">{i + 1}</div>{mv ? <span class={'mv ' + (mv > 0 ? 'up' : 'dn')}>{mv > 0 ? '▲' : '▼'}{Math.abs(mv)}</span> : null}</div> : <Avatar name={p.by.name} />}
      <div class="m"><b class="t1">{p.by.name}</b><small class="t2">{ago(p.at)}{p.r ? ' · ' + p.r + ' chart' : ''}</small></div>
      <button class="tap" aria-label={`Open ${shortOf(p.sym)}`} onClick={() => openChart(p.sym, p.name)}><span class="tag" style="height:28px;color:var(--tx)">{shortOf(p.sym)}</span></button><span class={'tag ' + st[1]} style="height:28px">{st[0]}</span>
      <button class="ib" style="width:34px;margin-right:-8px" aria-label="More" onClick={() => open((x) => <More p={p} {...x} />, { low: true, title: 'This chart' })}><Icon n="dots" /></button></div>
    {p.hidden ? <p class="note warnc">Hidden from others: several people reported it.</p> : null}{p.how ? <Drawn p={p} /> : p.pic ? <Pic p={p} /> : <div class="held"><b class="t1" style="font-size:20px">{p.name || shortOf(p.sym)}</b><p class="mut" style="margin:4px 0 0">{owns() ? p.held || 'This chart has no picture.' : 'Stock prices can\'t be shown on this feed. The view, survey and chat are open.'}</p>{tvOf(p.sym) ? <button class="lnk" style="padding:12px 0;margin:0" onClick={() => native('tab', { url: tvOf(p.sym) })}>See the chart on TradingView</button> : null}</div>}
    {p.src && !p.how ? <p class="dim" style="font-size:11.5px;padding:6px 16px 0">Source: {p.src}</p> : null}
    {p.view ? <p class={'vw' + (all ? '' : ' cut')} style="padding-top:11px" onClick={() => setAll(true)}>{p.view}</p> : null}
    {Object.keys(p.lv || {}).length || since != null ? <div class="lv">{since != null ? <span class={'tag ' + (right == null ? tone(since) : right ? 'up' : 'dn')}>{pct(since, 1)} since posted</span> : null}{[['entry', 'Entry', ''], ['target', 'Target', 'up'], ['stop', 'Stop', 'dn']].map(([k, l, c]) => (p.lv && p.lv[k] != null ? <span class={'tag ' + c} key={k}>{l} <span class="n">{px(p.lv[k])}</span></span> : null))}</div> : null}
    {p.sv ? <Survey p={p} patch={patch} /> : null}
    <div class="act"><button class={'th' + (p.mine ? ' on' : '') + (p.pop ? ' pop' : '')} aria-pressed={!!p.mine} aria-label={`Thumbs up, ${p.up}`} onClick={vote}><Icon n="up" /><span class="n">{p.up}</span></button><button aria-label={`Chat, ${p.talk} messages`} onClick={talk}><Icon n="chat" /><span>{p.talk ? p.talk : 'Chat'}</span></button><span class="sp" />{can(p.sym) ? <button aria-label="Open the live chart" onClick={() => openChart(p.sym, p.name)}><Icon n="chart" /></button> : null}</div>
  </article>;
}
function Survey({ p, patch }) {
  const s = p.sv, total = s.n.reduce((a, b) => a + b, 0), over = s.ends < Date.now(), show = s.mine != null || over;
  const pick = async (k) => {
    if (over || s.mine === k) return; buzz('ok');
    const n = s.n.slice(); if (s.mine != null) n[s.mine]--; n[k]++;
    patch({ sv: { ...s, n, mine: k } });
    try { const r = await api('answer', { id: p.id, k }); patch({ sv: { ...s, n: r.n, mine: r.mine } }); } catch (e) { patch({ sv: s }); toast(e.message); }
  };
  return <div class="sv"><div class="q">{s.q}</div>{s.o.map((o, k) => { const w = total ? s.n[k] / total * 100 : 0; return <button key={k} class={s.mine === k ? 'mine' : ''} aria-pressed={s.mine === k} onClick={() => pick(k)}><i style={{ width: show ? w + '%' : 0 }} /><span>{o}</span>{show ? <em class="n">{Math.round(w)}%</em> : null}</button>; })}<small>{total} {total === 1 ? 'vote' : 'votes'} · {over ? 'closed' : 'open until ' + new Date(s.ends).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' })}{s.mine != null && !over ? ' · tap another answer to change yours' : ''}</small></div>;
}
const WHY = [['spam', 'Spam or a scam'], ['abuse', 'Abuse or harassment'], ['advice', 'Misleading or pumping a price'], ['other', 'Something else']];
export function reportIt(kind, ids, done) { open((x) => <div class="scroll">{WHY.map(([k, l]) => <button class="row" key={k} onClick={async () => { try { await api('report', { kind, ...ids, why: k }); toast('Reported. Thank you.'); if (done) done(); } catch (e) { toast(e.message); } x.close(); }}><div class="m"><b>{l}</b></div></button>)}</div>, { low: true, title: 'What is wrong with it?' }); }
function askSure(title, text, yes, go) { open((x) => <div style="padding:0 var(--pad) 8px"><p class="why">{text}</p><div class="acts" style="padding:16px 0 0"><button class="btn bad" onClick={async () => { x.close(); try { await go(); } catch (e) { toast(e.message); } }}>{yes}</button><button class="btn line" onClick={x.close}>Keep it</button></div></div>, { low: true, title }); }
function More({ p, close: shut }) {
  const m = member.value || {}, mine = p.by.id === m.id;
  return <div class="scroll">
    {can(p.sym) ? <button class="row" onClick={() => { shut(); openChart(p.sym, p.name); }}><Icon n="chart" /><div class="m"><b>Open the live chart</b></div></button> : null}
    {mine || m.owner ? <button class="row dn" onClick={() => { shut(); askSure('Remove this chart?', 'Its votes, survey and chat go with it. This can\'t be undone.', 'Remove it', async () => { await api('remove', { id: p.id }); changed(); toast('Removed'); }); }}><Icon n="bin" /><div class="m"><b>Remove it</b></div></button> : null}
    {!mine ? <><button class="row" onClick={() => { shut(); reportIt('post', { id: p.id }); }}><Icon n="flag" /><div class="m"><b>Report</b></div></button><button class="row" onClick={async () => { shut(); try { await api('block', { who: p.by.id, on: true }); changed(); toast(`You won't see ${p.by.name} any more`); } catch (e) { toast(e.message); } }}><Icon n="block" /><div class="m"><b>Block {p.by.name}</b><small>Their charts and messages disappear for you</small></div></button></> : null}
  </div>;
}

/* ---------- the chat under a chart ---------- */
export function Talk({ p, patch }) {
  const [l, set] = useState(null), [t, setT] = useState(''), [re, setRe] = useState(null), [busy, setBusy] = useState(false), end = useRef(null), box = useRef(null), stay = useRef(true), last = useRef(''), quiet = useRef(0), inp = useRef(null);
  const m = useSignal(member) || {};
  const add = (a) => { if (!a.length) return; set((x) => { const o = new Map((x || []).map((k) => [k.id, k])); a.forEach((k) => (k.gone ? o.delete(k.id) : o.set(k.id, k))); return [...o.values()].sort((A, B) => A.at - B.at); }); };
  useEffect(() => {
    let live = true, h = 0;
    const go = async () => {
      if (!live) return;
      if (!document.hidden) { try { const r = await api('talk', { id: p.id, after: last.current }); if (!live) return; if (!last.current) set([]); quiet.current = r.list.length ? 0 : quiet.current + 1; last.current = r.at; add(r.list); if (patch) patch({ talk: r.n }); } catch (e) { if (live && !last.current) { set([]); toast(e.message); } } }
      h = setTimeout(go, Math.min(4000 + quiet.current * 1500, 30000));           // quick while people talk, slower when it is quiet
    };
    go();
    return () => { live = false; clearTimeout(h); };
  }, [p.id]);
  useEffect(() => { if (stay.current && box.current) box.current.scrollTop = 1e9; }, [l]);
  const send = async () => {
    const text = t.trim(); if (!text || busy) return;
    setBusy(true);
    try { const r = await api('say', { id: p.id, text, ...(re ? { re: re.id } : {}) }); stay.current = true; quiet.current = 0; add([r.msg]); setT(''); setRe(null); buzz(); if (patch) patch({ talk: r.n }); } catch (e) { toast(e.message); }
    setBusy(false);
  };
  const menu = (k) => { buzz(); open((x) => <div class="scroll"><button class="row" onClick={() => { x.close(); setRe(k); inp.current.focus(); }}><Icon n="chat" /><div class="m"><b>Reply</b></div></button>{k.by.id === m.id || m.owner ? <button class="row dn" onClick={async () => { x.close(); try { await api('unsay', { id: p.id, msg: k.id }); add([{ ...k, gone: true }]); if (patch) patch({ talk: Math.max(0, p.talk - 1) }); } catch (e) { toast(e.message); } }}><Icon n="bin" /><div class="m"><b>Delete</b></div></button> : null}{k.by.id !== m.id ? <><button class="row" onClick={() => { x.close(); reportIt('msg', { id: p.id, msg: k.id }); }}><Icon n="flag" /><div class="m"><b>Report</b></div></button><button class="row" onClick={async () => { x.close(); try { await api('block', { who: k.by.id, on: true }); set((o) => o.filter((y) => y.by.id !== k.by.id)); changed(); toast(`You won't see ${k.by.name} any more`); } catch (e) { toast(e.message); } }}><Icon n="block" /><div class="m"><b>Block {k.by.name}</b></div></button></> : null}</div>, { low: true, title: k.by.name }); };
  return <>
    <Top title={'Chat on ' + shortOf(p.sym)} sub={`${p.by.name}'s chart`} right={can(p.sym) ? <button class="ib" aria-label="Open the live chart" onClick={() => openChart(p.sym, p.name)}><Icon n="chart" /></button> : null} />
    <div class="msgs" ref={box} onScroll={(e) => { const b = e.currentTarget; stay.current = b.scrollHeight - b.scrollTop - b.clientHeight < 80; }}>
      {p.view ? <div class="card pad" style="margin-bottom:6px"><p class="why" style="user-select:text;-webkit-user-select:text">{p.view}</p></div> : null}
      {l == null ? <div style="padding-top:14px"><Skel h={52} n={4} /></div> : !l.length ? <Empty title="Say the first word">What do you think of this chart?</Empty> : l.map((k, j) => { const mine = k.by.id === m.id, same = j && l[j - 1].by.id === k.by.id && k.at - l[j - 1].at < 300000; return <div key={k.id} class={'msg' + (mine ? ' me' : '')} style={same ? 'margin-top:4px' : ''}>{!mine ? (same ? <span style="width:32px;flex:none" /> : <Avatar name={k.by.name} s={32} />) : null}<div style="min-width:0;max-width:82%">{!same ? <div class="w">{mine ? '' : <b>{k.by.name} </b>}{ago(k.at) === 'now' ? clock(k.at) : ago(k.at)}</div> : null}<div class="bub" onClick={() => menu(k)}>{k.re ? <span class="re">{k.re.name}: {k.re.text}</span> : null}{k.text}</div></div></div>; })}<div ref={end} />
    </div>
    {re ? <div class="row" style="min-height:0;padding:8px 16px;border-top:1px solid var(--line)"><div class="m"><small>Reply to {re.by.name}: {re.text}</small></div><button aria-label="Cancel reply" onClick={() => setRe(null)}><Icon n="close" s={18} /></button></div> : null}
    <div class="say-in" style="padding-bottom:calc(max(var(--sb),var(--kb)) + 8px)"><textarea ref={inp} class="fld" rows={1} maxLength={1000} placeholder="Message" aria-label="Message" value={t} onInput={(e) => { setT(e.target.value); e.target.style.height = 'auto'; e.target.style.height = Math.min(120, e.target.scrollHeight) + 'px'; }} /><button class="go" aria-label="Send" disabled={busy || !t.trim()} onClick={send}><Icon n="send" /></button></div>
  </>;
}

/* ---------- the owner's desk: who may join, what was reported ---------- */
export function Desk() {
  const [d, set] = useState(null), [hit, setHit] = useState(null), load = () => api('desk').then(set, (e) => toast(e.message));
  useEffect(() => { load(); }, []);
  const act = async (op, a, say) => { try { await api(op, a); if (say) toast(say); load(); changed(); } catch (e) { toast(e.message); } };
  return <><Top title="People and reports" /><div class="scroll">{!d ? <div class="sec"><Skel h={60} n={5} /></div> : <>
    <div class="sec"><header><h2>Who can join</h2></header><Seg of={[['closed', 'Nobody'], ['invite', 'With my code'], ['open', 'Anyone']]} v={d.joining} set={(v) => (v === d.joining ? 0 : v === 'closed' ? act('joining', { mode: v }, 'Joining is closed') : askOpen(v, () => act('joining', { mode: v }, v === 'open' ? 'Anyone who signs up can join' : 'People with your code can join')))} /><p class="note" style="padding:10px 2px 0">{d.joining === 'closed' ? 'Nobody new can join. People who are in already stay in.' : d.joining === 'open' ? 'Anyone who signs up can join. They see the feed and nothing else of your system.' : 'A person needs a code from you and an account. They see the feed and nothing else of your system.'}</p></div>
    {d.joining === 'invite' ? <div class="sec"><header><h2>Codes</h2><button class="lnk goldc" onClick={() => act('invite', {}, 'New code made')}>New code</button></header><div class="card">{d.codes.length ? d.codes.map((c) => <div class="row" key={c.code}><div class="m"><b class="n">{c.code}</b><small>{c.used ? 'Used by ' + c.used : 'For one person, until ' + new Date(c.ends).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' })}</small></div>{!c.used ? <button class="lnk" onClick={() => act('uninvite', { code: c.code }, 'Code cancelled')}>Cancel</button> : null}</div>) : <div class="pad mut">No codes yet.</div>}</div></div> : null}
    <div class="sec"><header><h2>Reports</h2></header><div class="card">{d.reports.length ? d.reports.map((r) => <div class="pad" key={r.id} style="border-bottom:1px solid var(--line)"><small class="mut">{r.by} reported {r.whose} · {(WHY.find((w) => w[0] === r.why) || [0, r.why])[1]}</small><p class="why" style="margin:6px 0 10px">{r.text || 'A chart without words'}</p><div style="display:flex;gap:8px"><button class="chip" onClick={() => act('settle', { report: r.id, do: 'keep' }, 'Kept')}>Keep it</button><button class="chip dn" onClick={() => act('settle', { report: r.id, do: 'remove' }, 'Removed')}>Remove it</button><button class="chip dn" onClick={() => act('settle', { report: r.id, do: 'ban' }, 'Removed, and they are out')}>Remove and ban</button></div></div>) : <div class="pad mut">Nothing was reported.</div>}</div></div>
    <div class="sec"><header><h2>People</h2><span class="mut n">{d.total}</span></header>{d.total > 20 ? <input class="fld" style="margin-bottom:10px" placeholder="Find by name" aria-label="Find a person" onInput={(e) => { const n = e.target.value.trim(); if (n) api('find', { name: n }).then((r) => setHit(r.people), () => {}); else setHit(null); }} /> : null}<div class="card">{(hit || d.people).map((x) => <div class="row" key={x.id}><Avatar name={x.name} /><div class="m"><b>{x.name}</b><small>{x.owner ? 'Owner' : x.out ? 'Out' : 'Joined ' + new Date(x.at).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' })}</small></div>{x.owner ? null : <button class="lnk" onClick={() => act('ban', { who: x.id, on: !x.out }, x.out ? 'Back in' : 'Out')}>{x.out ? 'Let back in' : 'Ban'}</button>}</div>)}</div></div>
  </>}</div></>;
}
const askOpen = (v, yes) => open((x) => <div style="padding:0 var(--pad) 8px"><p class="why">{v === 'open' ? 'Anybody with the app can make an account, post, chat and vote.' : 'People you give a code to can post, chat and vote.'} Pictures of prices licensed to you alone stay hidden from them. You can remove anything and anyone, and close joining again here.</p><div class="acts" style="padding:16px 0 0"><button class="btn gold" onClick={() => { x.close(); yes(); }}>{v === 'open' ? 'Open it to anyone' : 'Allow people with my code'}</button><button class="btn line" onClick={x.close}>Keep it closed</button></div></div>, { low: true, title: 'Open the feed?' });

