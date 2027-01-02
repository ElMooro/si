// One stock or fund, whole (Khalid, 2027-01-01: "popular ... stocks and etfs data features"): its price and line first, what every engine
// of the system says with that engine's own test beside it, its figures, and where it stands among its industry.
import { useEffect, useState } from 'preact/hooks';
import { Icon, Sec, Seg, Skel, heat, page } from './lib/ui.jsx';
import { proxyOrNull, useDoc, useLoad } from './lib/net.js';
import { buzz, native } from './lib/native.js';
import { big, pct, px, tone } from './lib/fmt.js';
import { closeName, learn, lineOf, nameOf, useLive, SPX } from './lib/market.js';
import { openPage } from './lib/go.js';
import { sector } from './lib/maps.js';
import { Line } from './hero.jsx';
import { chartOf } from './bars.jsx';
import * as H from './lib/heads.js';
import * as K from './lib/marks.js';
import * as S from './lib/shares.js';
import { HotHere } from './hot.jsx';
import { Alarm } from './alarm.jsx';
import { covers } from './lib/alarm.js';
import { Rule } from './rule.jsx';
import * as V from './lib/views.js';

const FULL = { d: 2, w: 4, m: 8, q: 16, h: 22, y: 30 }, SPANS = [['1D', '1D'], ['1M', '1M'], ['6M', '6M'], ['1Y', '1Y'], ['5Y', '5Y']];
export const openStock = (sym, name) => () => { buzz(); learn(sym, name); page(nameOf(sym) || name || sym, <Stock sym={sym} name={name} />, { sub: sym, key: 'stock:' + sym }); };
function Price({ sym }) {
  const q = useLive([sym]).get(sym), [r, set] = useState('1D'), [d, s] = useLoad(() => lineOf(sym, r), [sym, r]), [kept, keep] = useState(null); useEffect(() => { if (d) keep(d); }, [d]);
  const l = d || kept, end = l && l.l.length ? l.l[l.l.length - 1].v : null, c = r === '1D' ? (q ? q.pct : null) : l && l.base && d ? ((q ? q.px : end) / l.base - 1) * 100 : null;
  return <><div class="hero" style="padding-top:0"><div class="v n" style="font-size:38px">{q ? px(q.px) : end ? px(end) : '–'}</div><div class={'c n ' + tone(c)}>{c == null ? '' : pct(c)} <span>{{ '1D': 'on the day', '1M': 'in a month', '6M': 'in six months', '1Y': 'in a year', '5Y': 'in five years' }[r]}</span></div></div>
    {l && l.l.length > 1 ? <Line d={l} h={120} up={(c ?? 0) >= 0} /> : s.err ? <p class="note" style="padding:20px var(--pad)">No line came for this one.</p> : <div style="padding:0 var(--pad)"><Skel h={112} /></div>}<div class="pills tight">{SPANS.map(([k, n]) => <button key={k} class={k === r ? 'on' : ''} onClick={() => { buzz(); set(k); }}>{n}</button>)}</div></>;
}
function Views({ sym }) {
  const [i] = useDoc(V.INDEX), [d, s] = useDoc(V.shard(sym)), [all, set] = useState(false), v = d && (d.t || {})[sym.replace('-', '.')] || (d && (d.t || {})[sym]); if (!d || !i) return s.err ? null : <Sec title="What your system says"><Skel h={190} /></Sec>; if (!v) return null;
  const l = V.rows(i, v), c = v.comps, p = V.peers(c);
  return <>{l.length ? <Sec title="What your system says" more={l.length > 5 ? (all ? 'Fewer' : `All ${l.length}`) : ''} on={() => { buzz(); set(!all); }}><p class="why" style="margin:-4px 0 12px">{V.sum(v)}</p><div class="card">{(all ? l : l.slice(0, 5)).map((x) => <button class="row wr" key={x.k} disabled={!x.href} onClick={() => { buzz(); openPage(x.href, x.title); }}><span class="m"><b>{x.name}</b><small class="wrap">{x.text}.</small></span><span class="r"><b class={x.lean > 0 ? 'up' : x.lean < 0 ? 'dn' : 'mut'} style="font-size:15px">{x.lean > 0 ? 'Leans up' : x.lean < 0 ? 'Leans down' : 'Neutral'}</b><small class={x.test ? x.test[1] : ''} style="font-size:12.5px">{x.test ? x.test[0] : 'Not graded'}</small></span></button>)}</div></Sec> : null}
    {p.length ? <Sec title="Against its industry"><p class="why" style="margin:-4px 0 12px">{c.n - 1} other companies in {c.industry}.</p><div class="card">{p.map((m) => <div class="row wr" key={m.name}><span class="m"><b>{m.name}</b><small>The one in the middle: {m.mid}</small></span><span class={'r n ' + (m.side > 0 ? 'up' : m.side < 0 ? 'dn' : '')} style="font-weight:620">{m.v}</span></div>)}</div>
      {c.peers && c.peers.length ? <div class="card" style="margin-top:10px">{c.peers.map((x) => <button class="row" key={x[0]} onClick={openStock(x[0])}><span class="m"><b>{nameOf(x[0]) || x[0]}</b><small>{[nameOf(x[0]) ? x[0] : '', big(x[1] * 1e9, '$')].filter(Boolean).join(', ')}</small></span><span class="r n"><b>{x[2] == null ? '–' : x[2].toFixed(1) + '×'}</b><small>earnings</small></span></button>)}</div> : null}</Sec> : null}</>;
}
// The headlines on it, asked for only when its page is open and only from the free feed (src=yahoo, never the paid one).
function Heads({ sym, name }) {
  const [d] = useLoad(() => proxyOrNull(`news?ticker=${sym}&src=yahoo`, { ttl: 600000 }), [sym]), [n, more] = useState(4), l = d ? H.about(H.merge([{ sym, name, news: d.news }], Date.now(), 10), sym, name) : []; if (!l.length) return null;
  return <Sec title="Headlines" more={l.length > n ? 'More' : ''} on={() => { buzz(); more(20); }}><div class="card">{l.slice(0, n).map((x) => <button class="row wr" key={x.url} onClick={() => native('tab', { url: x.url })}><span class="m"><b class="wrap">{x.title}</b><small>{x.site}, {H.since(x.at)}</small></span></button>)}</div></Sec>;
}
export function Stock({ sym, name }) {
  const [d] = useDoc(S.STOCKS), r = d && d.rows.find((x) => x[0].replace('.', '-') === sym.replace('.', '-')), o = r && S.stock(d, r), [, again] = useState(0);
  useEffect(() => { if (!name && !nameOf(sym)) closeName(sym).then((n) => n && again((k) => k + 1)); }, [sym]);
  const mid = (k) => S.say(k, S.middle(d, k));
  return <><Price sym={sym} />
    <div class="two1" style="padding-top:14px"><button class="btn gold" onClick={chartOf(sym, name)}><Icon n="chart" /> Full chart</button><button class="btn line" onClick={() => { buzz(); openPage(V.together([SPX, sym]), 'Compare graphs'); }}><Icon n="vs" /> Compare</button></div>
    {r ? <><p class="note" style="padding:14px var(--pad) 0">{[r[4] || sector(r[2]), `worth ${big(r[3] * 1e9, '$')}`].join(', ')}.</p><div class="sec" style="padding-top:12px"><div class="spans">{S.SPAN.map(([k, , w]) => <div key={k} style={{ background: heat(o[k], FULL[k]) }}><small>{w}</small><b class="n">{pct(o[k], 1)}</b></div>)}</div><p class="note" style="padding:8px 4px 0">To the close of {K.dated(d.d)}.</p></div></> : null}
    {covers(sym) ? <div style="padding-top:16px"><Alarm /></div> : null}
    {covers(sym) ? <Rule sym={sym} /> : null}
    <Views sym={sym} />
    <HotHere sym={sym} />
    <Heads sym={sym} name={name || nameOf(sym) || ''} />
    {r ? <>{S.GROUPS.map(([g, ks]) => <Sec key={g} title={g}><div class="card">{ks.filter((k) => o[k] != null).map((k) => <div class="row wr" key={k}><span class="m"><b>{S.META[k].n}</b><small>{S.META[k].sum || S.middle(d, k) == null ? S.META[k].say || '' : `The middle stock: ${mid(k)}`}</small></span><span class={'r n ' + S.hue(k, o[k])} style="font-weight:620">{S.say(k, o[k])}</span></div>)}{g === 'What analysts say' && r[5] ? <div class="row"><span class="m"><b>Their verdict together</b></span><span class="r"><b>{r[5]}</b></span></div> : null}</div></Sec>)}
      <p class="note">Company figures of {K.dated(d.f)}. Shares sold short as of {K.dated(d.short)}, published twice a month.</p></> : null}<div style="height:26px" /></>;
}
