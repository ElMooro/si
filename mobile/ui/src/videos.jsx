// Videos to notes: a link pasted here, or the name of a channel or playlist, goes on his list. This phone (lib/reader.js) or the JustHodl app on
// his computer writes the videos out on his own connection, and the text is read and copied here. It is in his brain by then. (Khalid, 2026-12-27 and 28)
import { useEffect, useRef, useState } from 'preact/hooks';
import { Empty, Icon, Sec, Skel, page, toast } from './lib/ui.jsx';
import { native, buzz } from './lib/native.js';
import { useSignal, useStore } from './lib/store.js';
import { HERE, able, ask, at, find, fresh, look, plan, shared } from './lib/reader.js';
import { about, checked, clock, doing, idOf, link, listIdOf, nameOf, waits, aroundOf, pieces, whole, odd, shelfOf } from './lib/video.js';
import { Playlists } from './playlists.jsx';
import { Newer } from './newer.jsx';

async function copy(text) {
  let ok = false;
  try { await navigator.clipboard.writeText(text); ok = true; } catch (e) { const a = document.createElement('textarea'); a.value = text; a.style.cssText = 'position:fixed;top:0;opacity:0'; document.body.append(a); a.select(); try { ok = document.execCommand('copy'); } catch (x) { ok = false; } a.remove(); }
  buzz(ok ? 'ok' : 'tick'); toast(ok ? 'Copied' : 'Hold the text to copy it');
}
function One({ id }) {
  const [d, set] = useState(null); useEffect(() => { ask('GET', '?id=' + id).then((r) => set(r.status === 200 ? r.doc : { err: 1 }), () => set({ err: 1 })); }, []);
  if (!d) return <div class="sec"><Skel n={6} /></div>;
  if (d.err) return <Empty title="No answer right now">Try again in a moment.</Empty>;
  return <div class="sec"><p class="mut" style="margin-bottom:12px">{about(d.video)}. In your brain, marked as the video's words. {checked(d.video)}</p>
    <div style="display:flex;gap:8px;margin-bottom:16px"><button class="btn gold" onClick={() => copy(whole(d))}>Copy text</button><button class="btn line" style="margin:0" onClick={() => native("tab", { url: link(id) })}>Open video</button></div>
    <div style="user-select:text;-webkit-user-select:text;font-size:16px;line-height:1.6">{d.lines.map((l, i) => <p key={i} style="margin:0 0 12px;overflow-wrap:anywhere">{pieces(l[1], (d.doubts || []).filter((x) => x.line === i)).map((x, k) => x.d ? <span key={k}><span style="text-decoration:underline wavy var(--gold,#f5a524)">{x.t}</span><small class="mut"> or “{x.d.maybe}”? {clock(x.d.at / 1000)} </small></span> : x.t)}</p>)}</div></div>;
}
// what this phone does by itself while the app is open
function Here() {
  const [ok, set] = useState(false), [away, can] = useState(false), [o, keep] = useStore('tube', {}), now = useSignal(at); useEffect(() => { able().then(set); plan().then(can); }, []);
  if (!ok) return null; const c = { ...HERE, ...o }, flip = (k) => { buzz('tick'); keep({ ...c, [k]: !c[k] }); setTimeout(() => { plan(); look(); }, 50); };
  const T = ({ k, t, s }) => <button class="row" role="switch" aria-checked={!!c[k]} onClick={() => flip(k)}><span class={'tick' + (c[k] ? ' on' : '')} aria-hidden="true" /><div class="m"><b>{t}</b><small class="wrap">{s}</small></div></button>;
  return <Sec title="On this phone">{now ? <p class="mut" role="status" style="margin-bottom:12px">Reading {now.title === 'a video' || now.title === 'a list of videos' ? now.title : `“${now.title}”`} now.</p> : null}
    <div class="card"><T k="on" t="Write videos out here" s="While JustHodl is open on the screen. Videos without captions are left for your computer." />{c.on ? <>{away ? <T k="behind" t="Go on while JustHodl is closed" s="A few minutes at a time while the phone charges on Wi-Fi, also with the screen off. Nothing runs on the battery alone." /> : null}<T k="data" t="Channels and playlists on mobile data too" s="Otherwise they wait for Wi-Fi. A link you add yourself always works." /><T k="awake" t="Keep the screen on" s="So it goes on by itself while the phone lies there. Best on the charger." /></> : null}</div></Sec>;
}
const NONE = 'YouTube shows no channel or public playlist with this name. Try it as it is written on YouTube, or paste its link.';
function Which({ f, take, all, close }) {
  return <Sec title={f.matches && f.matches.length ? 'Which one?' : 'Looking it up'} more="Close" on={close}>{f.matches && f.matches.length ? <>{f.matches.length > 1 && /\/playlists$/.test(f.q || '') ? <button class="btn gold" style="margin:0 0 12px" onClick={() => all(f.matches)}>Take all {f.matches.length} playlists</button> : null}<div class="card">{f.matches.map((m) => <button class="row" key={m.id} onClick={() => take(m)}><div class="m"><b>{m.title}</b><small class="wrap">{[/^UC/.test(m.id) ? 'Channel' : 'Playlist', m.by, m.about].filter(Boolean).join(' · ')}</small></div><Icon n="next" style="width:16px;color:var(--dim)" /></button>)}</div></> : <p class="mut" role="status">{f.say}</p>}</Sec>;
}
export function Videos() {
  const [s, set] = useState(null), [v, type] = useState(''), given = useSignal(shared), [b, busy] = useState(false), [round, again] = useState(0), [f, which] = useState(null), [around, stands] = useState(''), [more, setMore] = useState([]), [bad, warn] = useState(''), live = useRef(true), asked = useRef(0), here = useRef(false), news = useSignal(fresh);
  const read = () => ask('GET').then((r) => { if (live.current) set(r.status === 200 ? r.doc : { err: 1 }); }, (e) => { if (live.current) set((o) => o && o.videos ? o : { err: e.message }); });
  useEffect(() => { able().then((x) => { here.current = x; }); const t = setInterval(() => { if (!document.hidden) read(); }, 20000); return () => { live.current = false; clearInterval(t); }; }, []);
  useEffect(() => { if (given) { type(given); shared.set(''); } }, [given]);                                        // a link shared from the YouTube app waits here for his Add
  useEffect(() => { read(); if (news) again((n) => n + 1); }, [news]);
  const add = async (id, title = '') => {
    const ch = !/^PL|^FL|^OL/.test(id); busy(true);
    try { const r = await ask('PUT', '', { addlist: id, title, ...(ch ? { channel: true } : {}) }); if (r.status !== 200) throw new Error((r.doc && r.doc.error) || ''); type(''); which(null); stands(''); buzz('ok'); toast((ch ? 'Channel' : 'Playlist') + ' added, newest video first'); again((n) => n + 1); look(); } catch (e) { warn(e.message || 'No answer right now. Try again.'); }
    busy(false);
  };
  const every = async (ms) => { which(null); busy(true); try { for (const m of ms) { const r = await ask('PUT', '', { addlist: m.id, title: m.title }); if (r.status !== 200) throw new Error((r.doc && r.doc.error) || ''); } type(''); buzz('ok'); toast(ms.length + ' playlists added'); again((n) => n + 1); look(); } catch (e) { warn(e.message || 'No answer right now. Try again.'); } busy(false); };
  const seek = async (q) => {
    const n = ++asked.current, mine = () => live.current && n === asked.current, put = (x) => { if (mine()) which({ q, ...x }); }; put({ say: `Looking on YouTube for “${q}”` });
    if (here.current) { const r = await find(q); return put({ matches: r.matches || [], say: r.stage === 'found' ? NONE : r.why }); }
    try { const p = await ask('PUT', '', { find: q }); if (p.status !== 200) throw new Error(); } catch (e) { return put({ say: 'That did not go through. Try again in a moment.' }); }
    put({ say: `Your computer looks “${q}” up when JustHodl is open there. Its link works right away.` });
    for (let i = 0; i < 120 && mine(); i++) { await new Promise((ok) => setTimeout(ok, i < 12 ? 5000 : 20000)); if (document.hidden || !mine()) continue; const r = await ask('GET', '?find=1').catch(() => ({})); if (r.status === 200 && r.doc.q === q && r.doc.at) return put({ matches: r.doc.matches, say: r.doc.why || NONE }); }
  };
  const go = async (text) => {
    const list = listIdOf(text), id = idOf(text), q = nameOf(text);
    warn(''); if (!id && odd(text)) { buzz('tick'); return warn(odd(text)); } if (shelfOf(text)) return seek(shelfOf(text)); if (list) return add(list); if (!id) return q ? seek(q) : toast('That is not a link to a YouTube video, playlist or channel');
    busy(true); stands(aroundOf(text));
    try { const r = await ask('PUT', '', { want: id }); if (r.status !== 200) throw new Error(); type(''); buzz('ok'); if (r.doc.already) { toast('Already in your brain'); page('Video', <One id={id} />, { key: 'video' }); } else { toast('On your list'); look(); } await read(); } catch (e) { toast(e.message || 'No answer right now. Try again.'); }
    busy(false);
  };
  const off = async (id) => { try { await ask('PUT', '', { forget: id }); await read(); } catch (e) { toast('No answer right now'); } };
  const have = s && s.videos ? [...s.videos, ...more.filter((x) => !s.videos.some((y) => y.id === x.id))] : [], later = async () => { const r = await ask('GET', '?videos=' + have.length).catch(() => ({})); if (r.status === 200) setMore((o) => [...o, ...r.doc.videos]); };
  return <><Newer why="With it this phone reads your videos, playlists and channels itself. Android asks you once to confirm it." /><div class="sec"><p class="mut" style="margin-bottom:12px">Paste a link to a video, a playlist or a channel, or type a channel’s name. What is said is written out and saved to your brain.</p>
    <form style="display:flex;gap:8px" onSubmit={(e) => { e.preventDefault(); go(v); }}><input class="fld" type="text" autocomplete="off" autocapitalize="off" spellcheck={false} enterkeyhint="go" placeholder="Link or channel name" aria-label="YouTube link, or the name of a channel or playlist" value={v} onInput={(e) => type(e.target.value)} /><button class="btn gold" style="width:auto" disabled={b || !v.trim()}>{!idOf(v) && !listIdOf(v) && nameOf(v) ? 'Find' : 'Add'}</button></form></div>
    {bad ? <div class="sec" style="padding-top:0"><p role="alert" style="color:var(--gold,#f5a524)">{bad}</p></div> : null}
    {around ? <Sec title="This video stands in a playlist"><p class="mut" style="margin-bottom:12px">Only the video was taken.</p><div style="display:flex;gap:8px"><button class="btn gold" onClick={() => add(around)}>Take the whole playlist</button><button class="btn line" style="margin:0;width:auto" onClick={() => stands('')}>No</button></div></Sec> : null}
    {f ? <Which f={f} take={(m) => add(m.id, m.title)} all={every} close={() => { asked.current++; which(null); }} /> : null}
    {!s ? <div class="sec"><Skel n={4} /></div> : s.err ? <Empty title="No answer right now">{typeof s.err === 'string' ? s.err : 'Try again in a moment.'}</Empty> : <>
      {s.better && doing(s.work, s.videos, Date.now()) ? <div class="sec" style="padding-bottom:0"><p class="mut">{doing(s.work, s.videos, Date.now())}</p></div> : null}
      {s.queue.length ? <Sec title="Waiting"><div class="card">{s.queue.map((q) => <div class="row" key={q.id}><div class="m"><b>{q.title || 'youtu.be/' + q.id}</b><small class="wrap">{waits(q, Date.now(), here.current ? 'This phone or your computer takes it next' : 'Written out when JustHodl is open on your computer')}</small></div><button class="ib" aria-label="Take it off the list" onClick={() => off(q.id)}><Icon n="close" /></button></div>)}</div></Sec> : null}</>}
    <Playlists key={round} ask={ask} open={(x) => page(x.title, <One id={x.id} />, { key: 'video' })} />
    <Here />
    {!s || s.err ? null : have.length ? <Sec title={`In your brain (${(s.total || have.length).toLocaleString('en-US')})`}><div class="card">{have.map((x) => <button class="row" key={x.id} onClick={() => page(x.title, <One id={x.id} />, { key: 'video' })}><div class="m"><b>{x.title}</b><small>{about(x)}</small></div><Icon n="next" style="width:16px;color:var(--dim)" /></button>)}</div>{s.total > have.length ? <button class="btn line" onClick={later}>Show more</button> : null}</Sec> : s.queue.length ? null : <Empty title="No videos yet">Your first one shows here once it is written out.</Empty>}</>;
}
