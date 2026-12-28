// His YouTube playlists: connect once, tick the ones he wants, and the JustHodl app on his computer writes their videos out into
// his brain (Khalid, 2026-12-28: "Add playlist to my YouTube extractor ... i can check in which playlist i want videos of extracted").
import { useEffect, useRef, useState } from 'preact/hooks';
import { Empty, Icon, Sec, Skel, page, toast } from './lib/ui.jsx';
import { native, buzz } from './lib/native.js';
import { useSignal } from './lib/store.js';
import { tube, withYouTube } from './lib/auth.js';
import { about, listLine, toGo, SAYS, BLOCKED, TESTERS } from './lib/video.js';

const API_PAGE = 'https://console.cloud.google.com/apis/library/youtube.googleapis.com?project=grok-458714';
function One({ list, ask, open }) {
  const [d, set] = useState(null); useEffect(() => { ask('GET', '?list=' + list.id).then((r) => set(r.status === 200 ? r.doc : { err: r.status }), () => set({ err: 1 })); }, []);
  if (!d) return <div class="sec"><Skel n={6} /></div>;
  if (d.err) return <Empty title={d.err === 404 ? 'Not read yet' : 'No answer right now'}>{d.err === 404 ? (list.src === 'link' ? 'Your computer reads it when JustHodl is open there.' : 'Press Update to read it again.') : 'Try again in a moment.'}</Empty>;
  return <div class="sec"><div class="card">{d.items.slice(0, 500).map((v) => { const s = SAYS[v.state] + (v.state === 'failed' && v.why ? ': ' + v.why : ''), in_ = <div class="m"><b>{v.title || 'A video that is not there any more'}</b><small class="wrap">{[about(v), s].filter(Boolean).join(' · ')}</small></div>;
    return v.state === 'done' ? <button class="row" key={v.id} onClick={() => open(v)}>{in_}<Icon n="next" style="width:16px;color:var(--dim)" /></button> : <div class="row" key={v.id}>{in_}</div>; })}</div>{d.items.length > 500 ? <p class="mut" style="margin-top:10px">The first 500 of {d.items.length.toLocaleString('en-US')}.</p> : null}</div>;
}
export function Playlists({ ask, open }) {
  const [d, set] = useState(null), [say, tell] = useState(''), [off, setOff] = useState(false), [sent, setSent] = useState(false), k = useSignal(tube), live = useRef(true);
  const read = () => ask('GET', '?lists=1').then((r) => { if (live.current) set(r.status === 200 ? r.doc : { err: 1 }); }, () => { if (live.current) set((o) => o || { err: 1 }); });
  useEffect(() => { read(); const t = setInterval(() => { if (!document.hidden) read(); }, 30000); return () => { live.current = false; clearInterval(t); }; }, []);
  // the key from Google: used for this one reading, a playlist at a time, and then forgotten
  useEffect(() => {
    if (!k) return; if (k.busy) { tell('Connecting'); return; } tube.set(null); setSent(!!k.err); if (k.err) { tell(k.err); return; }
    (async () => {
      tell('Reading your playlists');
      const r = await ask('PUT', '', { google: { token: k.key } });
      if (r.status !== 200) { setOff(r.doc && r.doc.kind === 'off'); tell((r.doc && r.doc.error) || 'No answer right now. Try again.'); return; }
      setOff(false); set(r.doc); const mine = r.doc.lists.filter((l) => l.src === 'google'); let n = 0;
      for (const l of mine) { if (live.current) tell(`Reading “${l.title}” (${++n} of ${mine.length})`); const x = await ask('PUT', '', { google: { token: k.key, list: l.id } }); if (x.doc && /^(again|quota)$/.test(x.doc.kind)) { tell(x.doc.error); return read(); } }
      tell(mine.length ? 'Tick the playlists you want in your brain.' : 'There are no playlists on this YouTube account.'); buzz('ok'); read();
    })().catch(() => tell('No answer right now. Try again.'));
  }, [k]);
  const pick = async (l) => { const on = !l.on; set((o) => ({ ...o, lists: o.lists.map((x) => (x.id === l.id ? { ...x, on } : x)) })); buzz('tick'); try { const r = await ask('PUT', '', { pick: { id: l.id, on } }); if (r.status !== 200) throw new Error(); set(r.doc); } catch (e) { toast('That did not go through'); read(); } };
  const go = () => { tell(''); withYouTube().then(() => setSent(true), () => tell('Google did not open. Try again.')); };
  const lists = (d && d.lists) || [], note = d && d.lists ? toGo(d, Date.now()) : '';
  return <Sec title="Your playlists" more={d && d.at ? 'Update' : ''} on={go}>
    {say ? <p class="mut" role="status" style="margin-bottom:12px">{say}</p> : null}
    {off ? <button class="btn line" style="margin:0 0 12px" onClick={() => native('tab', { url: API_PAGE })}>Open Google’s switch</button> : null}
    {sent ? <><p class="mut" style="margin-bottom:12px">{BLOCKED}</p><button class="btn line" style="margin:0 0 12px" onClick={() => native('tab', { url: TESTERS })}>Open the list of test users</button></> : null}
    {!d ? <Skel n={2} /> : <>
      {!d.at ? <><p class="mut" style="margin-bottom:12px">Connect YouTube to see your playlists here, private ones too. JustHodl can only look, never change anything.</p><button class="btn gold" onClick={go}>Connect YouTube</button></> : null}
      {note ? <p class="mut" style="margin-bottom:12px">{note}</p> : null}
      {lists.length ? <div class="card" style={d.at ? '' : 'margin-top:14px'}>{lists.map((l) => <div class="row" key={l.id}><button class={'tick' + (l.on ? ' on' : '')} role="checkbox" aria-checked={!!l.on} aria-label={'Write out ' + (l.title || l.id)} onClick={() => pick(l)} /><button class="m" onClick={() => page(l.title || 'Playlist', <One list={l} ask={ask} open={open} />, { key: 'playlist' })}><b>{l.title || 'youtube.com/playlist'}</b><small class="wrap">{listLine(l)}</small></button><Icon n="next" style="width:16px;color:var(--dim)" /></div>)}</div> : null}</>}
  </Sec>;
}
