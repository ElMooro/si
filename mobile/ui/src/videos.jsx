// Videos to notes: a YouTube link pasted here waits on his list, the JustHodl app on his computer writes the video out on his own
// connection, and the text is read and copied here. It is in his brain by then. (Khalid, 2026-12-27)
import { useEffect, useRef, useState } from 'preact/hooks';
import { Empty, Icon, Sec, Skel, page, toast } from './lib/ui.jsx';
import { native, buzz } from './lib/native.js';
import { token } from './lib/auth.js';
import { about, checked, clock, doing, idOf, link, listIdOf, pieces, whole } from './lib/video.js';
import { Playlists } from './playlists.jsx';

async function ask(method, query, body) {
  const t = await token(); if (!t) throw new Error('Sign in first.');
  const r = await native('post', { url: 'https://justhodl-data-proxy.raafouis.workers.dev/userstore/brain-videos' + (query || ''), method, headers: { Authorization: 'Bearer ' + t, 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : '' });
  let doc = null; try { doc = JSON.parse(r.body || 'null'); } catch (e) { doc = null; }
  return { status: r.status, doc };
}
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
export function Videos() {
  const [s, set] = useState(null), [v, type] = useState(''), [b, busy] = useState(false), [round, again] = useState(0), live = useRef(true);
  const read = () => ask('GET').then((r) => { if (live.current) set(r.status === 200 ? r.doc : { err: 1 }); }, (e) => { if (live.current) set((o) => o && o.videos ? o : { err: e.message }); });
  useEffect(() => { read(); const t = setInterval(() => { if (!document.hidden) read(); }, 20000); return () => { live.current = false; clearInterval(t); }; }, []);
  const go = async (text) => {
    const list = listIdOf(text);
    if (list) { busy(true); try { const r = await ask('PUT', '', { addlist: list }); if (r.status !== 200) throw new Error((r.doc && r.doc.error) || ''); type(''); buzz('ok'); toast('Playlist added. Your computer reads it next.'); again((n) => n + 1); } catch (e) { toast(e.message || 'No answer right now. Try again.'); } busy(false); return; }
    const id = idOf(text); if (!id) { toast('That is not a link to a YouTube video'); return; }
    busy(true);
    try { const r = await ask('PUT', '', { want: id }); if (r.status !== 200) throw new Error(); type(''); buzz('ok'); if (r.doc.already) { toast('Already in your brain'); page('Video', <One id={id} />, { key: 'video' }); } else toast('On your list'); await read(); } catch (e) { toast(e.message || 'No answer right now. Try again.'); }
    busy(false);
  };
  const off = async (id) => { try { await ask('PUT', '', { forget: id }); await read(); } catch (e) { toast('No answer right now'); } };
  return <><div class="sec"><p class="mut" style="margin-bottom:12px">Paste a link to a video or a playlist. The JustHodl app on your computer writes it out and saves it to your brain. It has to be on for that.</p>
    <form style="display:flex;gap:8px" onSubmit={(e) => { e.preventDefault(); go(v); }}><input class="fld" type="url" inputmode="url" autocomplete="off" placeholder="YouTube link" aria-label="YouTube link" value={v} onInput={(e) => type(e.target.value)} /><button class="btn gold" style="width:auto" disabled={b || !v.trim()}>Add</button></form></div>
    <Playlists key={round} ask={ask} open={(x) => page(x.title, <One id={x.id} />, { key: 'video' })} />
    {!s ? <div class="sec"><Skel n={4} /></div> : s.err ? <Empty title="No answer right now">{typeof s.err === 'string' ? s.err : 'Try again in a moment.'}</Empty> : <>
      {s.better && doing(s.work, s.videos, Date.now()) ? <div class="sec" style="padding-bottom:0"><p class="mut">{doing(s.work, s.videos, Date.now())}</p></div> : null}
      {s.queue.length ? <Sec title="Waiting for your computer"><div class="card">{s.queue.map((q) => <div class="row" key={q.id}><div class="m"><b>{q.title || 'youtu.be/' + q.id}</b><small class="wrap">{q.why || 'Written out when JustHodl is open on your computer'}</small></div><button class="ib" aria-label="Take it off the list" onClick={() => off(q.id)}><Icon n="close" /></button></div>)}</div></Sec> : null}
      {s.videos.length ? <Sec title="In your brain"><div class="card">{s.videos.slice(0, 100).map((x) => <button class="row" key={x.id} onClick={() => page(x.title, <One id={x.id} />, { key: 'video' })}><div class="m"><b>{x.title}</b><small>{about(x)}</small></div><Icon n="next" style="width:16px;color:var(--dim)" /></button>)}</div></Sec> : s.queue.length ? null : <Empty title="No videos yet">Your first one shows here once it is written out.</Empty>}</>}</>;
}
