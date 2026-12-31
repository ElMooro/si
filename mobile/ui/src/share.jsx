// Share: charts that are ready to post, with words to start from and his own view, then his feed. He presses Post himself: the
// phone's own share list opens with the picture and the words, and X is one of the choices there.
import { useEffect, useMemo, useState } from 'preact/hooks';
import { Icon, Seg, Top, Wait, open, toast } from './lib/ui.jsx';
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
  const send = async () => { buzz('ok'); try { await native('share', { image: image(), name: file, text: t.trim() }); } catch (e) { toast('The share list did not open'); } };
  return <><Top title="Post this chart" /><div class="scroll" style="padding:4px var(--pad) 0">
    {pic ? <img class="shot" src={pic} alt={`${p.title}: ${p.big}`} /> : <div class="shot" style="aspect-ratio:1;background:var(--s1)" />}
    <textarea class="fld" style="margin-top:14px" rows={5} aria-label="Your words" placeholder="What do you see here?" value={t} onInput={(e) => set(e.target.value)} />
    <div class="cnt"><button class="lnk" onClick={() => { buzz(); set(t === '' ? p.words : ''); }}>{t === '' ? 'Bring the words back' : 'Write my own'}</button><span class={'n' + (n > LIMIT ? ' dn' : '')}>{n} of {LIMIT}</span></div>
    <button class="btn gold" disabled={!pic} onClick={send}><Icon n="share" /> Post</button>
    <button class="btn line" style="margin-top:10px" disabled={!pic} onClick={async () => { try { await native('save', { image: image(), name: file }); toast('Saved to your photos'); } catch (e) { toast('It could not be saved'); } }}>Save the picture</button>
    <p class="note" style="padding:12px 2px 32px">Your phone asks where it goes: pick X. The source stands on the picture. Nothing goes out until you press Post there.</p></div></>;
}
function Ready() {
  const [d, s] = useDoc('data/moves/money.json'), l = useMemo(() => posts(d), [d]), sym = useSignal(symbol);
  if (!d) return <Wait s={s} h={120} n={4} />;
  return <div class="sec" style="padding-top:6px">
    <button class="card pad any" onClick={() => { buzz(); window.__go('chart'); toast('Set up the chart, then press Share'); }}><Icon n="chart" s={26} /><span><b>Any other chart</b><small>Last open: {shortOf(sym)}. Draw on it, then press Share.</small></span><Icon n="next" s={18} /></button>
    <h3 class="rdy">Ready to post</h3>
    {l.map((p) => <button class="card pad rp" key={p.id} onClick={() => postIt(p)}><span class="a"><b>{p.name}</b><strong class="n">{p.short || p.big}</strong></span><Trail v={p.v.map((x) => x[1])} h={54} color={p.color || 'var(--blue)'} /></button>)}
    <p class="note" style="padding:10px 4px 0">All official figures, from the Treasury and the Federal Reserve, so anyone may see them.</p><div style="height:32px" /></div>;
}
export function ShareTab({ on }) {
  useSignal(me); const all = owns(), [k, set] = useStore('sharePane', 'ready');
  if (!all) return <FeedTab on={on} />;
  return <><div class="top" style="padding-left:6px"><button class="ib" aria-label="Back" onClick={() => window.__go('today')}><Icon n="back" /></button><h1>Share</h1></div><div style="padding:0 var(--pad) 12px"><Seg of={[['ready', 'To post'], ['feed', 'My charts']]} v={k} set={set} /></div>{k === 'feed' ? <FeedTab on={on} inner /> : <Ready />}</>;
}
