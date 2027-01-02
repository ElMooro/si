// Crypto on the phone (Khalid, 2026-12-31: "My system barely have any crypto tool"): the largest coins beside the S&P 500, the mood, the
// money in and out of the funds, and what each of the system's crypto tools says today, each opening its own page.
import { useState } from 'preact/hooks';
import { Chips, Icon, Sec, Wait } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { useStore } from './lib/store.js';
import { buzz } from './lib/native.js';
import { big, pct, tone } from './lib/fmt.js';
import { useLive } from './lib/market.js';
import { openPage } from './lib/go.js';
import { Bar, Spans, chartOf } from './bars.jsx';
import * as K from './lib/marks.js';
import * as C from './lib/coins.js';

const coin = (s) => `${s}-USD`;
export function Crypto({ on }) {
  const [d, s] = useDoc(C.DESK), [f] = useDoc(C.FLOWS), [w0, setW] = useStore('cSpan', 'd1'), [g, setG] = useState(''), live = useLive(on ? ['BTC-USD', 'ETH-USD', '^GSPC'] : []); if (!d) return <Wait s={s} h={76} n={7} />;
  const w = C.SPANS.some((x) => x[0] === w0) ? w0 : 'd1', now = (sym, r) => { const q = w === 'd1' && live.get(sym); return q ? q.pct : C.pc(r[w]); }, l = d.big, max = K.full(l.map((r) => C.pc(r[w]))), gs = C.groups(d), tools = d.tools.filter((t) => t.g === (g || gs[0])), fl = C.flows(f), btc = live.get('BTC-USD'), eth = live.get('ETH-USD');
  const tile = (n, v, sub, t, go) => <button onClick={go} disabled={!go}><span>{n}</span><b class="n">{v}</b><small class={'n ' + (t || 'mut')}>{sub}</small></button>, page = (h, t) => () => { buzz(); openPage(h, t); };
  const line = (r) => <Bar key={r.s} n={r.n} sub={`${r.s}, ${big(r.mc, '$')}`} v={now(coin(r.s), r)} max={max} go={chartOf(coin(r.s), r.n)} />;
  return <><div class="sec" style="padding-top:14px"><div class="now">{tile('Bitcoin', btc ? '$' + Math.round(btc.px).toLocaleString('en-US') : '–', btc ? pct(btc.pct, 1) : '', btc && tone(btc.pct), chartOf('BTC-USD', 'Bitcoin'))}{tile('Ether', eth ? '$' + Math.round(eth.px).toLocaleString('en-US') : '–', eth ? pct(eth.pct, 1) : '', eth && tone(eth.pct), chartOf('ETH-USD', 'Ether'))}{typeof d.fg === 'number' ? tile('Fear and greed', `${d.fg} of 100`, C.mood(d.fg), d.fg <= 45 ? 'dn' : d.fg >= 55 ? 'up' : '', page('/crypto-mood.html', 'Mood and odds')) : null}
      {[['btc', 'Bitcoin’s share', '%'], ['stable', 'In stablecoins', '%'], ['alt', 'Altseason', ' of 100']].map(([k, n, u]) => { const x = d.dom && d.dom[k]; return x ? tile(n, `${x.v.toFixed(u === '%' ? 1 : 0)}${u}`, `${x.m < 0 ? '−' : '+'}${Math.abs(x.m).toFixed(u === '%' ? 1 : 0)} in a month`, '', page('/crypto-dominance.html', 'Dominance and altseason')) : null; })}</div></div>
    <Sec title="The largest coins"><div style="margin:-4px -6px 10px"><Spans of={C.SPANS.map((x) => x[1])} v={C.SPANS.find((x) => x[0] === w)[1]} set={(x) => setW(C.SPANS.find((y) => y[1] === x)[0])} /></div><div class="card"><Bar n="S&P 500" sub="US stocks" v={now('^GSPC', d.spy)} max={max} go={chartOf('^GSPC', 'S&P 500')} lead />{l.map(line)}</div>
      <p class="note" style="padding:10px 4px 0">{d.sum.up7} of the {d.sum.top} largest coins rose in the week to {K.dated(d.as_of)}, {d.sum.over200} stand above their 200-day line.</p></Sec>
    {[['Up most in a week', d.up], ['Down most in a week', d.down]].map(([t, x]) => <Sec key={t} title={t}><div class="card">{x.slice(0, 5).map((r) => <Bar key={r.s} n={r.n} sub={`${r.s}, ${big(r.mc, '$')}`} v={C.pc(r.d7)} max={K.full([...d.up, ...d.down].map((y) => C.pc(y.d7)))} go={chartOf(coin(r.s), r.n)} />)}</div></Sec>)}
    {fl.length ? <Sec title="Money into the US funds"><div class="card">{fl.map((x) => <button class="row wr" key={x.n} onClick={page('/crypto-funds.html', 'Crypto funds')}><span class="m"><b>{x.n}</b><small class="wrap"><span class={tone(x.d)}>{K.money(x.d)}</span> on {K.dated(x.day)}, <span class={tone(x.w)}>{K.money(x.w)}</span> in five days. {K.money(x.all, false)} since they began</small></span><span class="r"><b class={'n ' + tone(x.m)}>{K.money(x.m)}</b><small>in 30 days</small></span></button>)}</div></Sec> : null}
    <section class="sec"><header><h2>What each crypto tool says</h2></header><div class="wide"><Chips of={gs.map((x) => [x, x])} v={g || gs[0]} set={setG} /></div><div class="card">{tools.map((t) => <button class="row wr" key={t.n} onClick={page(t.href, t.n)}><span class="m"><b>{t.n}</b><small class="wrap">{C.plain(t.now)}</small></span><Icon n="next" s={17} style="color:var(--dim);flex:none" /></button>)}</div></section></>;
}
