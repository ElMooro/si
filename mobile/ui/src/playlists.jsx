// His YouTube playlists: connect once, tick the ones he wants, and the JustHodl app on his computer writes their videos out into
// his brain (Khalid, 2026-12-28: "Add playlist to my YouTube extractor ... i can check in which playlist i want videos of extracted").
import { useEffect, useRef, useState } from 'preact/hooks';
import { Empty, Icon, Sec, Skel, page, toast } from './lib/ui.jsx';
import { native, buzz } from './lib/native.js';
import { useSignal } from './lib/store.js';
import { tube, withYouTube } from './lib/auth.js';
import { look } from './lib/reader.js';
import { about, daily, listLine, newest, stand, toGo, trouble, SAYS, BLOCKED, TESTERS } from './lib/video.js';

const API_PAGE = 'https://console.cloud.google.com/apis/library/youtube.googleapis.com?project=grok-458714';
const up = (v) => (v.state === 'reading' ? 2 : v.state === 'failed' || v.state === 'later' ? 1 : 0);                        // what did not work stands first
function One({ list, ask, open }) {
  const [d, set] = useState(null), get = (from) => ask('GET', '?list=' + encodeURIComponent(list.id) + (from ? '&from=' + from : '')); useEffect(() => { get(0).then((r) => set(r.status === 200 ? r.doc : { err: r.status }), () => set({ err: 1 })); }, []);
  const more = () => get(d.items.length).then((r) => { if (r.status === 200) set((o) => ({ ...o, items: [...o.items, ...r.doc.items] })); }, () => toast('No answer right now'));
  if (!d) return <div class="sec"><Skel n={6} /></div>;
  if (d.err) return <Empty title={d.err === 404 ? 'Not read yet' : 'No answer right now'}>{d.err === 404 ? (list.src === 'link' ? 'It is read as soon as JustHodl is open on your computer or phone.' : 'Press Update to read it again.') : 'Try again in a moment.'}</Empty>;
  return <div class="sec"><div class="card">{d.items.slice().sort((x, y) => up(y) - up(x)).map((v) => { const s = SAYS[v.state] + ((v.state === 'failed' || v.state === 'later') && v.why ? ': ' + v.why : ''), in_ = <div class="m"><b>{v.title || 'A video that is not there any more'}</b><small class="wrap">{[about(v), s].filter(Boolean).join(' · ')}</small></div>;
    return v.state === 'done' ? <button class="row" key={v.id} onClick={() => open(v)}>{in_}<Icon n="next" style="width:16px;color:var(--dim)" /></button> : <div class="row" key={v.id}>{in_}</div>; })}</div>{d.n > d.items.length ? <button class="btn line" onClick={more}>Show more, {(d.n - d.items.length).toLocaleString('en-US')} left</button> : null}</div>;
}
// what a list does right now; in gold when it waits for him
function Now({ l, d }) { const [t, you] = stand(l, d, Date.now()); return t ? <small class="wrap" role={you ? 'alert' : undefined} style={you ? 'color:var(--gold,#f5a524)' : 'color:var(--txt,inherit)'}>{t}</small> : null; }
export function Playlists({ ask, open }) {
  const [d, set] = useState(null), [say, tell] = useState(''), [off, setOff] = useState(false), [sent, setSent] = useState(false), k = useSignal(tube), live = useRef(true);
  const read = () => ask('GET', '?lists=1').then((r) => { if (live.current) set(r.status === 200 ? r.doc : { err: 1 }); }, () => { if (live.current) set((o) => o || { err: 1 }); });
  useEffect(() => { read(); const t = setInterval(() => { if (!document.hidden) read(); }, 10000); return () => { live.current = false; clearInterval(t); }; }, []);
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
  const lists = (d && d.lists) || [], note = d && d.lists ? toGo(d, Date.now()) : '', found = d && d.lists ? daily(d, Date.now()) : ['', false], news = (d && d.daily && d.daily.news) || [];
  const again = async (l) => { try { const r = await ask('PUT', '', { retry: l.id }); if (r.status !== 200) throw new Error(); set(r.doc); toast('It is tried again now'); look(); } catch (e) { toast('That did not go through'); } };
  const check = async () => { try { const r = await ask('PUT', '', { scan: true }); if (r.status !== 200) throw new Error(); set(r.doc); look(); } catch (e) { toast('That did not go through'); } };
  const drop = async (l) => { try { const r = await ask('PUT', '', { droplist: l.id }); if (r.status !== 200) throw new Error(); set(r.doc); } catch (e) { toast('That did not go through'); } };
  return <Sec title="Channels and playlists" more={d && d.at ? 'Update' : ''} on={go}>
    {say ? <p class="mut" role="status" style="margin-bottom:12px">{say}</p> : null}
    {off ? <button class="btn line" style="margin:0 0 12px" onClick={() => native('tab', { url: API_PAGE })}>Open Google’s switch</button> : null}
    {sent ? <><p class="mut" style="margin-bottom:12px">{BLOCKED}</p><button class="btn line" style="margin:0 0 12px" onClick={() => native('tab', { url: TESTERS })}>Open the list of test users</button></> : null}
    {!d ? <Skel n={2} /> : <>
      {note ? <p class="mut" style="margin-bottom:12px">{note}</p> : null}
      {found[0] ? <p class="mut" style={'margin-bottom:12px' + (found[1] ? ';color:var(--gold,#f5a524)' : '')}>{found[0]}</p> : null}
      {found[0] && !d.daily.waiting ? <button class="btn line" style="margin:0 0 12px" onClick={check}>Check now</button> : null}
      {news.length ? <button class="btn line" style="margin:0 0 12px" onClick={() => page('New in your playlists', <div class="sec"><div class="card">{news.map((x) => <div class="row" key={x.id}><div class="m"><b>{x.title}</b><small class="wrap">{[x.list, x.done ? SAYS.done : 'Waiting'].filter(Boolean).join(' · ')}</small></div></div>)}</div></div>, { key: 'playlist-news' })}>New in the last 7 days ({news.length})</button> : null}
      {lists.length ? <div class="card">{lists.map((l) => <div class="row" key={l.id}><button class={'tick' + (l.on ? ' on' : '')} role="checkbox" aria-checked={!!l.on} aria-label={'Write out ' + (l.title || l.id)} onClick={() => pick(l)} /><button class="m" onClick={() => page(l.title || 'Playlist', <One list={l} ask={ask} open={open} />, { key: 'playlist' })}><b>{l.title || (l.channel ? 'YouTube channel' : 'Playlist')}</b><small class="wrap">{listLine(l)}</small><Now l={l} d={d} />{l.kept ? <span role="progressbar" aria-valuemin="0" aria-valuemax={l.kept} aria-valuenow={l.done || 0} style="display:flex;height:5px;border-radius:3px;overflow:hidden;background:var(--line,#333);margin:7px 0 5px"><i style={`width:${100 * (l.done || 0) / l.kept}%;background:var(--gold,#f5a524)`} /><i style={`width:${100 * (l.failed || 0) / l.kept}%;background:var(--dim)`} /></span> : null}{l.last ? <small class="wrap">{newest(l, Date.now())}</small> : null}{trouble(l) ? <small class="wrap">{trouble(l)}</small> : null}</button>{(l.whys || []).length || (l.why && !l.kept) ? <button class="btn line" style="width:auto;margin:0;padding:6px 10px" onClick={() => again(l)}>Try again</button> : null}{l.src === 'link' ? <button class="ib" aria-label={'Take ' + (l.title || 'it') + ' off this list'} onClick={() => drop(l)}><Icon n="close" /></button> : <Icon n="next" style="width:16px;color:var(--dim)" />}</div>)}</div> : <p class="mut">None yet. Add one above.</p>}
      {!d.at ? <><p class="mut" style="margin:14px 0 10px">Only for your private playlists: connect YouTube. JustHodl can look there, never change anything.</p><button class="btn line" style="margin:0" onClick={go}>Connect YouTube</button></> : null}</>}
  </Sec>;
}
