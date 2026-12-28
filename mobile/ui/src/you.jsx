// The You tab: the account, his name on the feed, price alerts, his computer's watchlists, updates. Also signing in.
import { useEffect, useState } from 'preact/hooks';
import { Icon, open, close, page, stack, toast, Sec, Avatar, Empty, Skel, Canvas } from './lib/ui.jsx';
import { native, buzz, on } from './lib/native.js';
import { get, set as keep, useStore, useSignal } from './lib/store.js';
import { me, owns, token, withPassword, withGoogle, withLink, signUp, askCode, giveCode, arrived, out, JOIN } from './lib/auth.js';
import { RulesCard } from './rules.jsx';
import { allowComputer } from './computer.jsx';
import { Videos } from './videos.jsx';
import { api, join, member, forget, changed, erase } from './lib/floor.js';
import { canon, kindOf, liveOf, nameOf, shortOf, useLive } from './lib/market.js';
import { px, pct, tone, num } from './lib/fmt.js';
import { openChart } from './chart.jsx';
import { Desk } from './feed.jsx';
import { VERSION, askNow, news } from './lib/renew.js';

/* ---------- signing in ---------- */
export function signInFirst(then) { open(({ close: x }) => <SignIn done={() => { x(); if (then) then(); }} />, { low: true, title: 'Sign in', key: 'signin' }); }
const G = () => <svg width="20" height="20" viewBox="0 0 24 24" aria-hidden="true"><path fill="#4285F4" d="M22.6 12.2c0-.8-.1-1.500-.2-2.200H12v4.200h5.900a5 5 0 0 1-2.200 3.300v2.700h3.600c2.100-1.900 3.300-4.800 3.300-8z" /><path fill="#34A853" d="M12 23c3 0 5.500-1 7.300-2.700l-3.600-2.700c-1 .700-2.300 1-3.700 1-2.900 0-5.300-1.900-6.200-4.500H2.200v2.800A11 11 0 0 0 12 23z" /><path fill="#FBBC05" d="M5.800 14.100a6.600 6.600 0 0 1 0-4.200V7.100H2.200a11 11 0 0 0 0 9.800z" /><path fill="#EA4335" d="M12 5.400c1.600 0 3.100.600 4.200 1.600l3.200-3.200A11 11 0 0 0 2.200 7.100l3.600 2.800C6.700 7.300 9.100 5.400 12 5.400z" /></svg>;
export function SignIn({ done, isNew }) {
  const a = useSignal(arrived), [e, setE] = useState(''), [p, setP] = useState(''), [mail, setMail] = useState(false), [b, setB] = useState(false), [note, setNote] = useState(''), [fresh, setFresh] = useState(!!isNew);
  useEffect(() => { if (a && a.ok) { arrived.set(null); finish(); } else if (a && a.err) { setB(false); setNote(a.err); arrived.set(null); } else if (a && a.busy) { setB(true); setNote(''); } }, [a]);
  const finish = async () => { buzz('ok'); try { await join(); } catch (x) { if (!x.code) toast(x.message); } changed(); done(); toast('Signed in'); };
  const go = async (f) => { setB(true); setNote(''); try { await f(); } catch (x) { setNote(x.message); } setB(false); };
  return <div class="scroll" style="padding:0 var(--pad) 6px">
    <p class="mut" style="margin-bottom:16px">{fresh ? 'Your e-mail is only for signing in. Nobody on the feed sees it.' : 'Use the account you use on JustHodl.'}</p>
    <button class="btn" style="background:#fff;color:#1f1f1f" disabled={b} onClick={() => go(withGoogle)}><G />Continue with Google</button><div style="height:10px" />
    {!mail ? <button class="btn line" onClick={() => setMail(true)}>Use your e-mail</button> : <form onSubmit={(x) => { x.preventDefault(); go(async () => { if (fresh) { if (await signUp(e.trim(), p)) await finish(); else setNote('We sent you a mail. Open the link in it on this phone.'); } else { await withPassword(e.trim(), p); await finish(); } }); }}>
      <input class="fld" type="email" autocomplete="username" placeholder="E-mail" aria-label="E-mail" value={e} onInput={(x) => setE(x.target.value)} /><div style="height:8px" />
      <input class="fld" type="password" autocomplete={fresh ? 'new-password' : 'current-password'} placeholder="Password" aria-label="Password" value={p} onInput={(x) => setP(x.target.value)} /><div style="height:12px" />
      <button class="btn gold" disabled={b || !e.includes('@') || p.length < (fresh ? 8 : 1)}>{fresh ? 'Create account' : 'Sign in'}</button>
      {fresh ? null : <button type="button" class="lnk" style="width:100%;padding:14px;margin:0" disabled={b || !e.includes('@')} onClick={() => go(async () => { await withLink(e.trim()); setNote('Check your mail and open the link on this phone.'); })}>E-mail me a link instead</button>}</form>}
    {JOIN ? <button class="lnk goldc" style="width:100%;padding:14px;margin:0" onClick={() => { setFresh(!fresh); setNote(''); }}>{fresh ? 'I have an account' : 'New here? Create an account'}</button> : null}
    {note ? <p role="alert" class="mut" style="padding:12px 0 0;text-align:center">{note}</p> : b ? <p class="mut" style="padding:12px 0 0;text-align:center">One moment…</p> : null}
  </div>;
}

// When the sign-in service is down, the owner still gets in: a code to his own mail.
function Code({ done }) {
  const [c, set] = useState(''), [sent, setSent] = useState(false), [b, busy] = useState(false), go = async (f) => { busy(true); try { await f(); } catch (e) { toast(e.message); } busy(false); };
  return <div style="padding:0 var(--pad) 6px"><p class="mut" style="margin-bottom:14px">If this is your own system, a code can go to the owner's mail address. It works once, for 15 minutes.</p>{sent ? <><input class="fld n" placeholder="XXXX-XXXX" aria-label="Code" autocapitalize="characters" value={c} onInput={(e) => set(e.target.value)} /><div style="height:12px" /><button class="btn gold" disabled={b || c.length < 8} onClick={() => go(async () => { await giveCode(c); done(); })}>Open my system</button></> : <button class="btn gold" disabled={b} onClick={() => go(async () => { await askCode(); setSent(true); })}>Send the code</button>}</div>;
}
export function Welcome() {
  const start = (isNew) => open(({ close: x }) => <SignIn done={x} isNew={isNew} />, { low: true, title: isNew ? 'Create an account' : 'Sign in', key: 'signin' });
  // Android may have closed the app while the browser was open: what the browser brought back still opens the sheet that says it.
  const back = useSignal(arrived); useEffect(() => { if (back && (back.err || back.busy) && !stack.value.some((x) => x.key === 'signin')) start(false); }, [back]);
  return <main class="tab on" style="bottom:0;display:flex;flex-direction:column;justify-content:flex-end;padding:0 24px calc(var(--sb) + 26px)"><Rays /><div class="brand" style="font-size:46px;flex:none">JustHodl</div><p class="say" style="margin:10px 0 28px;color:#c5c9d1">{JOIN ? <>Charts, views and votes.<br />The best chart rises to the top.</> : <>Your whole system,<br />on your phone.</>}</p>{JOIN ? <><button class="btn gold" onClick={() => start(true)}>Create an account</button><div style="height:10px" /></> : null}<button class={'btn ' + (JOIN ? 'line' : 'gold')} onClick={() => start(false)}>Sign in</button><button class="lnk" style="padding:16px 0;margin:0 0 -12px" onClick={() => open(({ close: x }) => <Code done={x} />, { low: true, title: 'Trouble signing in?' })}>Trouble signing in?</button>{VERSION ? <p class="dim" style="font-size:13px;text-align:center;padding-top:6px">Version {VERSION}</p> : null}</main>;
}
const Rays = () => <Canvas h={() => window.innerHeight * 0.56} style={{ position: 'absolute', top: 0, left: 0 }} draw={(x, w, h) => { let raf = 0; const t0 = performance.now(), N = 180, v = Array.from({ length: N }, (_, i) => Math.sin(i * 0.31) * 0.5 + Math.sin(i * 0.083 + 1) * 0.8 + Math.sin(i * 1.7) * 0.25); const go = (t) => { const e = Math.min(1, (t - t0) / 1400), k = 1 - (1 - e) ** 3; x.clearRect(0, 0, w, h); const cx = w / 2, cy = h * 0.52, R = Math.min(w, h) * 0.29; for (let i = 0; i < N; i++) { const a = i / N * 6.2832 - 1.57 + (t - t0) / 90000, q = v[i] * Math.min(1, Math.max(0, k * 1.7 - i / N * 0.7)), r = R + q * R * 0.42; x.strokeStyle = q >= 0 ? `rgba(255,193,69,${0.35 + q * 0.6})` : `rgba(140,146,158,${0.25 - q * 0.4})`; x.lineWidth = 2.4; x.lineCap = 'round'; x.beginPath(); x.moveTo(cx + Math.cos(a) * R, cy + Math.sin(a) * R); x.lineTo(cx + Math.cos(a) * r, cy + Math.sin(a) * r); x.stroke(); } raf = requestAnimationFrame(go); }; raf = requestAnimationFrame(go); return () => cancelAnimationFrame(raf); }} />;

/* ---------- price alerts: kept on the phone, checked while the app is open and about every 15 minutes when it is not ---------- */
export const alertsList = () => get('alerts', []);
export function saveAlerts(l) { keep('alerts', l); return native('alerts', { list: l.filter((a) => !a.hit).map((a) => ({ id: a.id, sym: a.sym, name: shortOf(a.sym), op: a.op, px: a.px, stock: kindOf(a.sym) === 'stock' })) }).then((r) => { if (r && r.fired && r.fired.length) keep('alerts', get('alerts', []).map((a) => (r.fired.includes(a.id) ? { ...a, hit: a.hit || Date.now() } : a))); }).catch(() => {}); }
export function checkAlerts() {          // called when live prices came in
  const l = alertsList(), hits = [];
  const n = l.map((a) => { const q = liveOf(a.sym); if (a.hit || !q || !(a.op === 'up' ? q.px >= a.px : q.px <= a.px)) return a; hits.push(a); return { ...a, hit: Date.now() }; });
  if (hits.length) { saveAlerts(n); buzz('ok'); toast(`${shortOf(hits[0].sym)} is ${hits[0].op === 'up' ? 'above' : 'below'} ${px(hits[0].px)}`); }
}
export function AlertSheet({ sym, px: now, close: x }) {
  const [v, set] = useState(''), [l] = useStore('alerts', []), mine = l.filter((a) => a.sym === sym), n = num(v.replace(/,/g, '')), quick = now ? [-10, -5, 5, 10].map((p) => [p, now * (1 + p / 100)]) : [];
  const add = async (p) => {
    if (!(p > 0) || !now) return; buzz('ok');
    const ok = await native('notify').catch(() => 'denied');
    await saveAlerts([...alertsList(), { id: Date.now().toString(36), sym, op: p >= now ? 'up' : 'dn', px: +p.toPrecision(8), at: Date.now() }]); x(); toast(ok === 'granted' ? `I'll tell you when ${shortOf(sym)} gets to ${px(p)}` : 'Set. Allow notifications in your phone\'s settings to hear it.');
  };
  return <div style="padding:0 var(--pad) 6px"><p class="mut" style="margin-bottom:12px">Now {px(now)}. Checked about every 15 minutes, live while the app is open.</p>
    <div style="display:flex;gap:8px"><input class="fld n" inputmode="decimal" placeholder="Price" aria-label="Alert price" value={v} onInput={(e) => set(e.target.value)} /><button class="btn gold" style="width:auto" disabled={!n || !now} onClick={() => add(n)}>Set</button></div>
    <div style="display:flex;gap:8px;margin-top:10px">{quick.map(([p, t]) => <button key={p} class="chip" style="flex:1;height:48px;justify-content:center;flex-direction:column;gap:0" onClick={() => add(t)}><b class={tone(p)}>{pct(p, 0)}</b><small class="n" style="font-size:11.5px">{px(t)}</small></button>)}</div>
    {mine.length ? <div class="card" style="margin-top:14px">{mine.map((a) => <AlertRow key={a.id} a={a} />)}</div> : null}</div>;
}
const AlertRow = ({ a, sym }) => <div class="row"><div class="m" onClick={sym ? () => openChart(a.sym) : undefined}><b>{sym ? shortOf(a.sym) + ' ' : ''}{a.op === 'up' ? 'Above' : 'Below'} <span class="n">{px(a.px)}</span></b><small>{a.hit ? 'Reached ' + new Date(a.hit).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : 'Waiting'}</small></div><button class="ib" aria-label="Delete alert" onClick={() => saveAlerts(alertsList().filter((x) => x.id !== a.id))}><Icon n="bin" s={19} /></button></div>;
export function Alerts() {
  const [l] = useStore('alerts', []); useLive(l.map((a) => a.sym));
  return l.length ? <div class="sec"><div class="card">{l.slice().sort((a, b) => (a.hit || 0) - (b.hit || 0)).map((a) => <AlertRow key={a.id} a={a} sym />)}</div></div> : <Empty title="No alerts yet">Open a chart and tap the bell.</Empty>;
}

/* ---------- his lists from the computer: read with his sign-in, kept on this phone only ---------- */
function Lists() {
  const [s, set] = useState({ busy: true });
  useEffect(() => { (async () => { try { const t = await token(); if (!t) { set({ err: 'Sign in first.' }); return; } const r = await native('post', { url: 'https://justhodl-data-proxy.raafouis.workers.dev/userstore/chart-watchlist', method: 'GET', headers: { Authorization: 'Bearer ' + t }, body: '' }), j = JSON.parse(r.body || '{}'); if (r.status !== 200) throw new Error(); const d = j.doc || {}, l = Object.values(d.lists || {}).filter((x) => x && Array.isArray(x.items) && x.items.length); const st = new Set(d.stars || []); set({ l: l.sort((a, b) => st.has(b.id) - st.has(a.id) || b.items.length - a.items.length) }); } catch (e) { set({ err: 'Your lists did not come. Try again in a moment.' }); } })(); }, []);
  if (s.busy) return <div class="sec"><Skel n={6} /></div>;
  if (s.err) return <Empty title="No lists here yet">{s.err}</Empty>;
  if (!s.l.length) return <Empty title="No lists saved">Save a watchlist on your computer first.</Empty>;
  return <div class="sec"><div class="card">{s.l.slice(0, 80).map((l) => { const items = l.items.filter((x) => typeof x === 'string' && !x.startsWith('###')); return <button class="row" key={l.id} onClick={() => page(l.name, <List items={items} />, { sub: `${items.length} symbols`, key: 'list' })}><div class="m"><b>{l.name}</b><small>{items.slice(0, 6).map((x) => x.split(':').pop()).join('  ')}</small></div><small class="n mut">{items.length}</small></button>; })}</div></div>;
}
function List({ items }) {
  const [n, more] = useState(40), l = [...new Set(items.map(canon))], sh = l.slice(0, n), live = useLive(sh), [stars, setStars] = useStore('stars', []);
  return <div class="sec"><div class="card">{sh.map((s) => { const q = live.get(s); return <div class="row" key={s}><button class="m" style="text-align:left" onClick={() => openChart(s)}><b>{shortOf(s)}</b><small>{nameOf(s)}</small></button>{q ? <div class="r n"><b>{px(q.px)}</b><small class={tone(q.pct)}>{pct(q.pct)}</small></div> : null}<button class={'ib' + (stars.includes(s) ? ' on' : '')} aria-label="On your Today list" onClick={() => { buzz(); setStars((x) => (x.includes(s) ? x.filter((y) => y !== s) : [...x, s])); }}><Icon n="star" /></button></div>; })}</div>{l.length > n ? <button class="btn line" style="margin-top:12px" onClick={() => more(n + 40)}>Show more</button> : null}<p class="note">A star puts it on Today. These lists stay on your phone and never reach the feed.</p></div>;
}

function Name() {
  const m = useSignal(member) || {}, [v, set] = useState(m.name || ''), [b, busy] = useState(false);
  return <div style="padding:0 var(--pad) 6px"><p class="mut" style="margin-bottom:12px">People on the feed see this name, never your e-mail.</p><input class="fld" maxLength={24} value={v} aria-label="Name on the feed" onInput={(e) => set(e.target.value)} /><div style="height:12px" /><button class="btn gold" disabled={b || v.trim().length < 2} onClick={async () => { busy(true); try { const r = await api('rename', { name: v.trim() }); member.set(r.me); changed(); close(); toast('Saved'); } catch (e) { toast(e.message); } busy(false); }}>Save</button></div>;
}
function Leave({ close: x }) {
  const [b, busy] = useState(false);
  return <div style="padding:0 var(--pad) 8px"><p class="why">Your charts, messages, votes, answers and name are deleted now, and your sign-in the same night. This can't be undone.</p><div class="acts" style="padding:16px 0 0"><button class="btn bad" disabled={b} onClick={async () => { busy(true); try { await erase(); await out(); x(); toast('Your account is deleted'); } catch (e) { toast(e.message); busy(false); } }}>{b ? 'Deleting…' : 'Delete everything'}</button><button class="btn line" onClick={x}>Keep my account</button></div></div>;
}
function Blocked() {
  const [l, set] = useState(null); useEffect(() => { api('blocked').then((r) => set(r.list), () => set([])); }, []);
  return !l ? <div class="sec"><Skel n={3} /></div> : !l.length ? <Empty title="Nobody is blocked">Block someone from the dots on their chart or message.</Empty> : <div class="sec"><div class="card">{l.map((p) => <div class="row" key={p.id}><Avatar name={p.name} /><div class="m"><b>{p.name}</b></div><button class="lnk" onClick={async () => { try { await api('block', { who: p.id, on: false }); set((x) => x.filter((y) => y.id !== p.id)); changed(); } catch (e) { toast(e.message); } }}>Unblock</button></div>)}</div></div>;
}
const CREDITS = [['Prices and company figures', 'Financial Modeling Prep, Yahoo Finance, Coinbase. Licensed for your own use.'], ['Economic series', 'FRED, the Federal Reserve, the US Treasury, BLS, BEA, OECD, Eurostat, the ECB and 1,000 more, each named on its own page.']];
const About = () => <><Sec title="Data"><div class="card">{CREDITS.map(([a, b]) => <div class="row" key={a}><div class="m"><b>{a}</b><small class="wrap">{b}</small></div></div>)}</div></Sec><Sec title="Software"><div class="card"><button class="row" onClick={() => native('tab', { url: 'https://www.tradingview.com/' })}><div class="m"><b>Charts by TradingView</b><small class="wrap">Lightweight Charts, Copyright (c) 2025 TradingView, Inc. Apache License 2.0. tradingview.com</small></div></button><div class="row"><div class="m"><b>Preact</b><small class="wrap">MIT License, Copyright (c) 2015-present Jason Miller</small></div></div><div class="row"><div class="m"><b>Geist</b><small class="wrap">SIL Open Font License 1.1, Copyright 2024 The Geist Project Authors</small></div></div></div></Sec><p class="note">Nothing here is investment advice. Records describe the past.</p></>;

// Which version runs, and when it last looked for a newer one. A tap looks now.
function Renew() {
  const n = useSignal(news), [, tick] = useState(0); useEffect(() => { const t = setInterval(() => tick((x) => x + 1), 20000); return () => clearInterval(t); }, []);
  const m = n.looked ? Math.floor((Date.now() - n.looked) / 60000) : null;
  return <button class="row" onClick={askNow}><Icon n="ok" style="color:var(--gold)" /><div class="m"><b>Version {VERSION || 'in test'}</b><small>{n.busy ? 'Looking for a newer one' : n.next ? `Version ${n.next} starts in a moment` : m == null ? 'Updates itself' : `Updates itself, last looked ${m < 1 ? 'just now' : m < 60 ? `${m} min ago` : m < 1440 ? `${Math.floor(m / 60)} h ago` : `${Math.floor(m / 1440)} days ago`}`}</small></div><span class="lnk" style="margin:0;padding:0">Look now</span></button>;
}
export const YouTab = () => <You />;
export function You({ inPage }) {
  const who = useSignal(me), m = useSignal(member), [al] = useStore('alerts', []), [info, setInfo] = useState(null), [up, setUp] = useState(null);
  useEffect(() => { native('info').then(setInfo, () => {}); return on('update', setUp); }, []);
  const R = ({ i, t, s, go, r }) => <button class="row" onClick={go}><Icon n={i} style="color:var(--gold)" /><div class="m"><b>{t}</b>{s ? <small>{s}</small> : null}</div>{r || <Icon n="next" style="width:16px;color:var(--dim)" />}</button>;
  return <>{inPage ? null : <div class="top"><h1>You</h1></div>}
    <div class="sec" style="padding-top:4px">{who ? <div class="card"><div class="row" style="padding:16px"><Avatar name={(m && m.name) || who.email} s={48} /><div class="m"><b style="font-size:18px">{(m && m.name) || 'Signed in'}</b><small>{who.email}</small></div></div>{m ? <R i="pen" t="Name on the feed" s={m.name} go={() => open(() => <Name />, { low: true, title: 'Your name on the feed' })} /> : null}</div> : <div class="card pad"><b style="font-size:18px;font-weight:620">Sign in</b><p class="mut" style="margin:4px 0 14px">For the feed and your watchlists.</p><button class="btn gold" onClick={() => signInFirst()}>Sign in</button></div>}</div>
    {up ? <div class="sec"><button class="card pad" style="width:100%;text-align:left;border-color:rgba(255,193,69,.5)" onClick={() => native('update', { go: true }).catch((e) => toast(e.message))}><b class="goldc">Update ready</b><small class="mut" style="display:block">Version {up.version}. Tap to put it on.</small></button></div> : null}
    {owns() ? <div class="sec"><div class="card"><R i="bell" t="Price alerts" s={al.length ? `${al.filter((a) => !a.hit).length} waiting` : 'None set'} go={() => page('Price alerts', <Alerts />)} /><R i="ok" t="Allow your computer" s="For the Windows app, once" go={() => allowComputer()} /><R i="brain" t="YouTube transcripts" s="Paste a link, read and copy the text" go={() => (who ? page('YouTube transcripts', <Videos />, { key: 'videos' }) : signInFirst(() => page('YouTube transcripts', <Videos />, { key: 'videos' })))} /><R i="star" t="Watchlists from your computer" go={() => (who ? page('Your watchlists', <Lists />) : signInFirst(() => page('Your watchlists', <Lists />)))} /></div></div> : null}
    {m && JOIN ? <div class="sec"><div class="card">{m.owner ? <R i="you" t="Who can join the feed" s={{ invite: 'People with your code', open: 'Anyone who signs up' }[m.joining] || 'Nobody new'} go={() => open(() => <Desk />, { key: 'desk' })} /> : null}<R i="block" t="Blocked people" go={() => page('Blocked people', <Blocked />)} /><R i="flag" t="Rules and privacy" go={() => page('Rules and privacy', <div class="sec"><RulesCard all /></div>)} /></div></div> : null}
    <div class="sec"><div class="card"><Renew /><R i="globe" t="About and data sources" s={info ? `App shell ${info.version}` : ''} go={() => page('About', <About />)} />{who ? <button class="row dn" onClick={() => open((x) => <div style="padding:0 var(--pad) 8px"><p class="why">Your alerts and drawings stay on this phone.</p><div class="acts" style="padding:16px 0 0"><button class="btn bad" onClick={async () => { x.close(); await out(); forget(); toast('Signed out'); }}>Sign out</button></div></div>, { low: true, title: 'Sign out?' })}><Icon n="out" /><div class="m"><b>Sign out</b></div></button> : null}{m && !m.owner ? <button class="row dn" onClick={() => open((x) => <Leave {...x} />, { low: true, title: 'Delete your account?' })}><Icon n="bin" /><div class="m"><b>Delete my account</b></div></button> : null}</div></div><div style="height:26px" /></>;
}

