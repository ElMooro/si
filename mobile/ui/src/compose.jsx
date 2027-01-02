// Sharing a chart: the picture, his view, levels and a survey, then on the feed or out through the phone's share sheet.
import { useEffect, useMemo, useState } from 'preact/hooks';
import { judge, rules } from 'site:rights';
import { Icon, open, close, toast, Top, Seg, Switch } from './lib/ui.jsx';
import { native, buzz } from './lib/native.js';
import { set as keep, useSignal } from './lib/store.js';
import { docOrNull } from './lib/net.js';
import { api, changed, member } from './lib/floor.js';
import { me } from './lib/auth.js';
import { px, pct, num } from './lib/fmt.js';
import { openChartData, shortOf } from './lib/market.js';
import { keepPost } from './lib/xposts.js';
import { signInFirst } from './you.jsx';

const W = 1080;
// The picture everybody sees: name and price on top, the chart as it was on screen, one gold line of ours below.
export function draw({ shot, sym, name, px: p, pct: ch, r, view, source }) {
  const k = W / shot.width, ph = Math.min(1720, Math.max(620, Math.round(shot.height * k))), H = 150 + ph + 58, c = document.createElement('canvas');
  c.width = W; c.height = H;
  const x = c.getContext('2d'); x.fillStyle = '#0a0c13'; x.fillRect(0, 0, W, H);
  x.fillStyle = '#f5f6fa'; x.font = '680 52px Geist'; x.fillText(shortOf(sym), 40, 72); const sw = x.measureText(shortOf(sym)).width;
  if (r) { x.fillStyle = '#a7aec2'; x.font = '560 26px Geist'; x.fillText(r + ({ yoy: ' · change from a year ago', cop: ' · Coppock curve', zs: ' · Z-score vs own history', yzs: ' · YoY Z-score vs own history' }[view] || ''), 40 + sw + 20, 70); }
  x.fillStyle = '#a7aec2'; x.font = '450 28px Geist'; let n = String(name || ''); if (x.measureText(n).width > 600) { while (n && x.measureText(n + '…').width > 600) n = n.slice(0, -1); n = n.trim() + '…'; } x.fillText(n, 40, 116);
  x.textAlign = 'right';
  if (p != null) { x.fillStyle = '#f5f6fa'; x.font = '580 48px Geist'; x.fillText(px(p), W - 40, 72); }
  if (ch != null) { x.fillStyle = ch >= 0 ? '#2fdb93' : '#ff6076'; x.font = '560 30px Geist'; x.fillText(pct(ch), W - 40, 116); }
  x.textAlign = 'left';
  const sh = ph / k; x.drawImage(shot, 0, 0, shot.width, Math.min(shot.height, sh), 0, 150, W, Math.min(ph, shot.height * k));
  x.fillStyle = '#ffc145'; x.font = '700 27px Geist'; x.fillText('justhodl.ai', 40, H - 20);
  x.fillStyle = '#7f879e'; x.font = '450 23px Geist'; x.textAlign = 'right'; x.fillText((source ? source + ' · ' : '') + new Date().toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', year: 'numeric' }), W - 40, H - 20);
  return c;
}
const MAX = 70;
export async function rightsOf(sym, also = []) {
  if (sym.startsWith('feed:')) return { level: 'ok', credit: (await openChartData(sym)).src };
  const f = await docOrNull('data/x-post/fred-rights.json', { ttl: 86400000 });
  const ids = {}; let ok = null;
  if (f) { const l = f.ids || f.series || []; (Array.isArray(l) ? l : Object.keys(l)).forEach((i) => { ids[typeof i === 'string' ? i : i.id] = 1; }); ok = { ids, fresh: Date.now() - Date.parse(f.generated_at || f.at || 0) < MAX * 86400000 }; }
  const all = [sym, ...also].map((s) => judge.judgeId(s, rules, ok, null)), bad = all.find((x) => x.level !== 'ok');
  return bad || { level: 'ok', credit: [...new Set(all.map((x) => x.credit))].join('; ') };
}
const STANCE = [['up', 'Bullish'], ['flat', 'Watching'], ['dn', 'Bearish']];
const ASK = (s) => [[`Where does ${s} go next?`, ['Up', 'Sideways', 'Down']], ['Do you agree with this view?', ['Agree', 'Not sure', 'Disagree']], [`Would you buy ${s} here?`, ['Yes', 'Wait for lower', 'No']]];
const ENDS = [[24, '1 day'], [72, '3 days'], [168, '1 week'], [720, '1 month']];

export function compose(ctx) { open(() => <Compose ctx={ctx} />, { key: 'compose' }); }
// A member's word on a stock: stock prices belong to the exchanges, so this one travels without a chart.
export function words() { open(() => <Words />, { key: 'words' }); }
function Words() {
  const [t, set] = useState(''), s = t.trim().toUpperCase(), ok = /^[A-Z]{1,5}([.-][A-Z]{1,2})?$/.test(s);
  return <><Top title="A view on a stock" /><form style="padding:8px 16px" onSubmit={(e) => { e.preventDefault(); if (ok) { close(); compose({ words: true, sym: s, name: s, set: {}, also: [] }); } }}><input class="fld" placeholder="Ticker, like AAPL" aria-label="Ticker" autocapitalize="characters" autocomplete="off" spellcheck={false} maxLength={8} value={t} onInput={(e) => set(e.target.value)} /><button class="btn gold" style="margin-top:12px" disabled={!ok}>Next</button></form></>;
}
function Compose({ ctx }) {
  const m = useSignal(member), who = useSignal(me), s = shortOf(ctx.sym);
  const [view, setView] = useState(''), [stance, setStance] = useState('flat'), [lv, setLv] = useState({}), [lvOn, setLvOn] = useState(false);
  const [svOn, setSvOn] = useState(true), [q, setQ] = useState(ASK(s)[0][0]), [ops, setOps] = useState(ASK(s)[0][1]), [ends, setEnds] = useState(168);
  const [busy, setBusy] = useState(false), [ok, setOk] = useState(null);
  const pic = useMemo(() => !ctx.words && draw({ ...ctx, view: ctx.set.view, source: ok && ok.level === 'ok' ? ok.credit : '' }), [ok]);
  const src = useMemo(() => pic && pic.toDataURL('image/webp', 0.86), [pic]);
  useEffect(() => { if (ctx.words) return; rightsOf(ctx.sym, ctx.also).then(setOk, () => setOk({ level: 'check' })); }, []);
  const lvl = (k, l) => <label style="flex:1"><small class="mut" style="font-size:12.5px">{l}</small><input class="fld n" inputmode="decimal" placeholder={k === 'entry' && ctx.px != null ? px(ctx.px) : '–'} value={lv[k] || ''} onInput={(e) => setLv((x) => ({ ...x, [k]: e.target.value }))} /></label>;
  const post = async () => {
    if (!me.value) { signInFirst(); return; }
    setBusy(true);
    try {
      const L = {}; if (lvOn) for (const k of ['entry', 'target', 'stop']) { const v = num(String(lv[k] || '').replace(/,/g, '')); if (v != null) L[k] = v; }
      const clean = ops.map((o) => o.trim()).filter(Boolean);
      if (svOn && (!q.trim() || clean.length < 2)) throw new Error('A survey needs a question and two answers.');
      if (ctx.words && !view.trim()) throw new Error('Write what you see first.');
      await api('post', ctx.words ? { sym: ctx.sym, view: view.trim(), stance, lv: L, ...(svOn ? { sv: { q: q.trim(), o: clean, hours: ends } } : {}) } : { sym: ctx.sym, name: ctx.name, view: view.trim(), stance, lv: L, px: ctx.px, r: ctx.r, iv: ctx.iv, also: ctx.also, ...(ctx.sym.startsWith('feed:') ? { how: { iv: ctx.iv, r: ctx.r, style: ctx.set.style, view: ctx.set.view, log: ctx.set.log, inds: ctx.set.inds, ink: ctx.ink } } : { w: pic.width, h: pic.height, pic: src.slice(src.indexOf(',') + 1), type: src.slice(5, src.indexOf(';')) }), ...(svOn ? { sv: { q: q.trim(), o: clean, hours: ends } } : {}) });
      buzz('ok'); changed(); close(); keep('sharePane', 'feed'); window.__go && window.__go('feed'); setTimeout(() => { const t = document.querySelector('.tab.on'); if (t) t.scrollTo(0, 0); }, 60); toast(ctx.words ? 'Your view is on the feed' : 'Your chart is on the feed');
    } catch (e) { setBusy(false); toast(e.message); }
  };
  const share = async () => {
    const text = [view.trim(), ok && ok.level === 'ok' && ok.credit ? 'Source: ' + ok.credit : ''].filter(Boolean).join('\n\n');
    const sent = (x) => { keepPost({ x, t: ctx.words ? 'Your view on ' + s : ctx.name || s, sym: ctx.sym }); toast('Your post is listed under My posts'); };
    if (!ctx.words && (!ok || ok.level === 'ok')) { await native('share', { image: pic.toDataURL('image/png').split(',')[1], name: s.replace(/\W+/g, '-').toLowerCase() + '.png', text }); sent(text); return; }
    const tv = judge.tvSymbol(ctx.sym), say = `${view.trim() || `${ctx.name || s}: my view`}${tv ? `\n\nhttps://www.tradingview.com/chart/?symbol=${encodeURIComponent(tv)}` : ''}`;
    if (ctx.words) { await native('share', { text: say }); sent(say); return; }
    open((p) => <div style="padding:0 var(--pad) 8px"><p class="why">This price data is licensed to you alone, so its picture stays inside JustHodl. Your words can go out with a link to the same chart on TradingView.</p><div class="acts" style="padding:16px 0 0"><button class="btn gold" onClick={() => { native('share', { text: say }); sent(say); p.close(); }}>Post my words and the link</button><button class="btn line" onClick={async () => { await native('save', { image: pic.toDataURL('image/png').split(',')[1], name: `justhodl-${Date.now()}.png` }); toast('Saved to your photos'); p.close(); }}>Keep the picture for myself</button></div></div>, { low: true, title: 'About this picture' });
  };
  return <>
    <Top title={ctx.words ? 'Your view on ' + s : 'Post this chart'} />
    <div class="scroll" style="padding-left:16px;padding-right:16px">
      {pic ? <><img class="shot" src={src} alt={`Chart of ${ctx.name || s}`} /><div style="height:14px" /></> : null}<Seg of={STANCE} v={stance} set={setStance} />
      <div style="height:12px" /><textarea class="fld" rows={4} maxLength={1500} placeholder={`What do you see in ${s}?`} aria-label="Your view" value={view} onInput={(e) => setView(e.target.value)} />
      <button class="btn x" style="margin-top:12px" onClick={share}><Icon n="xpost" /> Post to X</button>
      <p class="note" style="padding:10px 2px 0">Your phone asks where it goes: pick X, then press Post there.</p>
      <div class="lab" style="padding:20px 2px 0">Or on your own feed</div>
      <div class="row" style="padding:12px 2px"><div class="m"><b>Survey</b><small>Let people vote on it</small></div><Switch on={svOn} set={setSvOn} label="Survey" /></div>
      {svOn ? <div class="card pad"><div class="hs" style="padding:0;margin:0 -16px 12px;padding-left:16px">{ASK(s).map(([a, o]) => <button class={'chip' + (q === a ? ' on' : '')} key={a} onClick={() => { buzz(); setQ(a); setOps(o); }}>{a}</button>)}</div>
        <input class="fld" value={q} maxLength={120} aria-label="Question" onInput={(e) => setQ(e.target.value)} />
        {ops.map((o, i) => <div style="display:flex;gap:6px;margin-top:8px;align-items:center" key={i}><input class="fld" value={o} maxLength={40} aria-label={'Answer ' + (i + 1)} placeholder={'Answer ' + (i + 1)} onInput={(e) => setOps((l) => l.map((x, j) => (j === i ? e.target.value : x)))} />{ops.length > 2 ? <button class="ib" aria-label="Remove answer" onClick={() => setOps((l) => l.filter((_, j) => j !== i))}><Icon n="close" s={18} /></button> : null}</div>)}
        {ops.length < 5 ? <button class="lnk" style="padding:12px 2px;margin:0" onClick={() => setOps((l) => [...l, ''])}>Add an answer</button> : null}
        <div class="lab" style="padding-left:0">Open for</div><Seg of={ENDS} v={ends} set={setEnds} /></div> : null}
      <div class="row" style="padding:12px 2px"><div class="m"><b>My levels</b><small>Entry, target and stop</small></div><Switch on={lvOn} set={setLvOn} label="My levels" /></div>
      {lvOn ? <div style="display:flex;gap:8px;padding-bottom:12px">{lvl('entry', 'Entry')}{lvl('target', 'Target')}{lvl('stop', 'Stop')}</div> : null}
      <button class="btn line" disabled={busy} onClick={post}>{busy ? 'Posting…' : who ? 'Post to the feed' : 'Sign in to post'}</button>
      <p class="note" style="padding:12px 2px">{ctx.words ? 'Stock prices can\'t be shown on this feed, so your view goes out in words. Readers can open the chart on TradingView.' : ok && ok.level !== 'ok' ? 'This picture uses price data licensed to you alone. Others see your view, levels, survey and chat, and the picture stays with you.' : 'Everyone on the feed can see this chart.'}{m && m.alone ? ' Today the feed is only yours.' : ''}</p>
    </div>
  </>;
}
