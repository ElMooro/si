// Share: charts that are ready to post, with words to start from and his own view, then his feed. He presses Post himself: the
// phone's own share list opens with the picture and the words, and X is one of the choices there.
import { useEffect, useMemo, useState } from 'preact/hooks';
import { Empty, Icon, Seg, Top, Wait, open, toast } from './lib/ui.jsx';
import { MENTIONS, findUrl, keepPost, nameOf } from './lib/xposts.js';
import { useDoc } from './lib/net.js';
import { useSignal, useStore } from './lib/store.js';
import { me, owns } from './lib/auth.js';
import { buzz, native } from './lib/native.js';
import { picture } from './lib/card.js';
import { posts } from './lib/posts.js';
import { FeedTab } from './feed.jsx';
import { symbol } from './chart.jsx';
import { shortOf } from './lib/market.js';
import { Trail } from './moves.jsx';

const LIMIT = 280, len = (t) => [...t].reduce((n, c) => n + (c.codePointAt(0) > 4351 ? 2 : 1), 0);
export const postIt = (p) => open(() => <Post p={p} />, { key: 'post' });
function Post({ p }) {
  const [t, set] = useState(p.words), [pic, setPic] = useState(null), n = len(t);
  useEffect(() => { let on = true; (document.fonts ? document.fonts.ready : Promise.resolve()).then(() => { if (on) setPic(picture(p).toDataURL('image/png')); }); return () => { on = false; }; }, [p.id]);
  const image = () => pic.split(',')[1], file = `justhodl-${p.id}.png`;
  const send = async () => { buzz('ok'); try { await native('share', { image: image(), name: file, text: t.trim() }); keepPost({ x: t.trim(), t: p.title }); } catch (e) { toast('The share list did not open'); } };
  return <><Top title="Post this chart" /><div class="scroll" style="padding:4px var(--pad) 0">
    {pic ? <img class="shot" src={pic} alt={`${p.title}: ${p.big}`} /> : <div class="shot" style="aspect-ratio:1;background:var(--s1)" />}
    <textarea class="fld" style="margin-top:14px" rows={5} aria-label="Your words" placeholder="What do you see here?" value={t} onInput={(e) => set(e.target.value)} />
    <div class="cnt"><button class="lnk" onClick={() => { buzz(); set(t === '' ? p.words : ''); }}>{t === '' ? 'Bring the words back' : 'Write my own'}</button><span class={'n' + (n > LIMIT ? ' dn' : '')}>{n} of {LIMIT}</span></div>
    <button class="btn x" disabled={!pic} onClick={send}><Icon n="xpost" /> Post to X</button>
    <button class="btn line" style="margin-top:10px" disabled={!pic} onClick={async () => { try { await native('save', { image: image(), name: file }); toast('Saved to your photos'); } catch (e) { toast('It could not be saved'); } }}>Save the picture</button>
    <p class="note" style="padding:12px 2px 32px">Your phone asks where it goes: pick X. The source stands on the picture. Nothing goes out until you press Post there.</p></div></>;
}
function Ready() {
  const [d, s] = useDoc('data/moves/money.json'), l = useMemo(() => posts(d), [d]), sym = useSignal(symbol);
  if (!d) return <Wait s={s} h={120} n={4} />;
  return <div class="sec" style="padding-top:6px">
    <button class="card pad any" onClick={() => { buzz(); window.__go('chart'); toast('Set up the chart, then press Post to X'); }}><Icon n="chart" s={26} /><span><b>Any other chart</b><small>Last open: {shortOf(sym)}. Draw on it, then press Post to X.</small></span><Icon n="next" s={18} /></button>
    <h3 class="rdy">Ready to post</h3>
    {l.map((p) => <button class="card pad rp" key={p.id} onClick={() => postIt(p)}><span class="a"><b>{p.name}</b><strong class="n">{p.short || p.big}</strong></span><Trail v={p.v.map((x) => x[1])} h={54} color={p.color || 'var(--blue)'} /></button>)}
    <p class="note" style="padding:10px 4px 0">All official figures, from the Treasury and the Federal Reserve, so anyone may see them.</p><div style="height:32px" /></div>;
}
// His posts: back to each one on X, to read its replies and answer them there.
function Sent() {
  const [l, setL] = useStore('xposts', []), [who, setWho] = useStore('xname', ''), [n, setN] = useState(''), go = (url) => { buzz(); native('tab', { url }).catch((e) => toast(e.message)); };
  return <div class="sec" style="padding-top:6px"><button class="btn x" onClick={() => go(MENTIONS)}><Icon n="chat" /> Replies to you on X</button>
    {who ? <button class="btn line" style="margin-top:10px" onClick={() => go('https://x.com/' + who)}>All my posts on X</button>
      : <form style="display:flex;gap:8px;margin-top:10px" onSubmit={(e) => { e.preventDefault(); const k = nameOf(n); if (!k) { toast('An X name has up to 15 letters, digits or _'); return; } setWho(k); }}><input class="fld" style="flex:1" placeholder="Your X name, like @name" aria-label="Your X name" autocapitalize="off" autocomplete="off" spellcheck={false} value={n} onInput={(e) => setN(e.target.value)} /><button class="btn line" style="width:auto">Save</button></form>}
    {l.length ? l.map((q) => <div class="card pad xq" key={q.id}><small class="mut">{new Date(q.at).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })}{q.t ? ', ' + q.t : ''}</small><p>{q.x}</p><div style="display:flex;gap:8px"><button class="btn line" onClick={() => go(findUrl(q, who))}>Open it and reply</button><button class="ib" aria-label="Remove from this list" onClick={() => { buzz(); setL((x) => x.filter((y) => y.id !== q.id)); toast('Removed here. The post stays on X.'); }}><Icon n="bin" s={20} /></button></div></div>)
      : <Empty title="No posts yet"><p>What you send with Post to X is listed here, so you can come back to its replies.</p></Empty>}
    {who ? <button class="lnk" style="padding:14px 4px" onClick={() => { setN('@' + who); setWho(''); }}>Posting as @{who}. Change</button> : null}<div style="height:32px" /></div>;
}
export function ShareTab({ on }) {
  useSignal(me); const all = owns(), [k, set] = useStore('sharePane', 'ready');
  if (!all) return <FeedTab on={on} />;
  return <><div class="top" style="padding-left:6px"><button class="ib" aria-label="Back" onClick={() => window.__go('today')}><Icon n="back" /></button><h1>Post to X</h1></div><div style="padding:0 var(--pad) 12px"><Seg of={[['ready', 'To post'], ['sent', 'My posts'], ['feed', 'My feed']]} v={k} set={set} /></div>{k === 'feed' ? <FeedTab on={on} inner /> : k === 'sent' ? <Sent /> : <Ready />}</>;
}
