// Pictures: one after the other, each drawn when he comes near it. A press on "Numbers" shows its table, on a stock its page, on a bar
// or a dot its words, on the
// name the engine's whole page.
import { useEffect, useRef, useState } from 'preact/hooks';
import { Chips, Icon, Skel, toast } from './lib/ui.jsx';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { openPage } from './lib/go.js';
import { openStock } from './stock.jsx';
import { picture } from './lib/kit.js';
import * as P from './lib/pics.js';

function Card({ K, sp }) {
  const box = useRef(null);
  const draw = () => { const el = box.current; if (el && el.clientWidth) el.innerHTML = P.touch(K.card(sp, 0, el.clientWidth - 30)); };
  useEffect(draw, [sp]);
  const press = (e) => {
    const b = e.target.closest('button'); if (b) { buzz(); if (b.hasAttribute('data-ev-tbl')) sp._tbl = !sp._tbl; else sp._span = +b.getAttribute('data-ev-span') || 0; draw(); return; }
    const k = e.target.closest('[data-k],[data-h]'), t = e.target.closest('[data-t]'); if (!k) { if (t && t.getAttribute('data-t')) { buzz(); toast(t.getAttribute('data-t').split('\n').filter(Boolean).join(', ')); } return; } if (k.getAttribute('data-h')) { buzz(); openPage(k.getAttribute('data-h')); } else openStock(k.getAttribute('data-k'))();
  };
  return <div class="jev-card" ref={box} data-type={sp.type} onClick={press} />;
}
export function Picture({ page, name, first }) {
  const box = useRef(null), [near, come] = useState(!!first), [p, set] = useState(undefined), [n, again] = useState(0);
  useEffect(() => { if (near) return undefined; const o = new IntersectionObserver((l) => { if (l.some((x) => x.isIntersecting)) { come(true); o.disconnect(); } }, { rootMargin: '500px 0px' }); o.observe(box.current); return () => o.disconnect(); }, [near]);
  useEffect(() => { let on = true; if (near) picture(page).then((x) => on && set(x), () => on && set(false)); return () => { on = false; }; }, [near, page, n]);
  const a = p && P.age(p.K, p.v), what = p === null ? 'Nothing to show today.' : p === false ? 'No answer just now.' : '';
  return <section class="pic" ref={box} data-pic={page} data-state={p ? 'drawn' : p === null ? 'empty' : p === false ? 'failed' : 'waiting'}>
    <button class="pic-t" onClick={() => { buzz(); openPage('/' + page + '.html', name); }}><h2>{name}</h2><Icon n="next" /></button>
    {p ? <><p class="say pic-r">{p.v.read}</p>{p.v.sub ? <p class="why">{p.v.sub}</p> : null}{p.v.panels.map((sp, i) => <Card key={i} K={p.K} sp={sp} />)}{a ? <p class={'note' + (a.old ? ' gold' : '')} style="padding:8px 4px 0">Data from {a.say}{a.old ? `, ${a.old} days old` : ''}.</p> : null}</> : what ? <p class="why">{what}{p === false ? <> <button class="lnk" onClick={() => { set(undefined); again(n + 1); }}>Try again</button></> : null}</p> : <Skel h={280} />}</section>;
}
export function Pictures() {
  const [g, set] = useStore('picGroup', 'now'), s = P.SHELF.find((x) => x[0] === g) || P.SHELF[0];
  return <div class="sec" style="padding-top:0"><div class="wide"><Chips of={P.SHELF.map((x) => [x[0], x[1]])} v={s[0]} set={set} /></div><div class="jev">{s[2].map(([page, name], i) => <Picture key={page} page={page} name={name} first={i === 0} />)}</div></div>;
}
