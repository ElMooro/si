// News: what happened, beside the market it is about and how far that market has gone today. Headlines come live from the data
// proxy (kept ten minutes there), for the main markets and for the stocks that move most today.
import { useEffect, useMemo, useState } from 'preact/hooks';
import { Icon, Chips, Wait, Empty } from './lib/ui.jsx';
import { useDoc, useLoad, proxyOrNull } from './lib/net.js';
import { get, set as save } from './lib/store.js';
import { native } from './lib/native.js';
import { pct, tone } from './lib/fmt.js';
import { learn, useLive } from './lib/market.js';
import { MARKETS, general, merge, movers, since } from './lib/heads.js';
import { openChart } from './chart.jsx';

const LIST = 24;
export function NewsTab({ on }) {
  const [band, bs] = useDoc('data/top-band.json', { ttl: 110000 }), ready = !!(band || bs.err), [day] = useDoc('data/finviz-news.json'), [n, again] = useState(0), [k, set] = useState('all'), [most, more] = useState(LIST);
  const mv = useMemo(() => movers(band), [band && band.generated_at]), asks = [...MARKETS, ['NVDA', 'NVDA', 'Nvidia'], ['KRE', 'KRE', 'Regional banks'], ...mv.filter((m) => m[0] !== 'NVDA' && m[0] !== 'IBIT')];
  const [got, s] = useLoad(() => (ready ? Promise.all(asks.map(([t, sym, name]) => proxyOrNull('news?ticker=' + t, { ttl: 600000 }).then((d) => ({ sym, name, news: d && d.news })))).then((l) => { if (!l.some((x) => x.news && x.news.length)) throw new Error('none'); return l; }) : new Promise(() => {})), [ready, mv.join(), n, on ? Math.floor(Date.now() / 600000) : 0]);
  const [kept, keep] = useState(null); if (got && got !== kept) keep(got);
  // The last headlines stay on the phone, so there is something to read without a signal.
  const old = useMemo(() => get('heads', null), []), all = useMemo(() => (kept ? merge([...kept, ...general(day)]) : old || []), [kept, day]);
  useEffect(() => { if (kept && all.length) save('heads', all.slice(0, 40)); }, [all]);
  const has = asks.filter((a) => all.some((x) => x.beside.some((b) => b.sym === a[1])));
  const l = k === 'all' ? all : all.filter((x) => x.beside.some((b) => b.sym === k)), shown = l.slice(0, most), live = useLive(on ? [...new Set(shown.flatMap((x) => x.beside.map((b) => b.sym)))] : []);
  const move = (y) => { const q = live.get(y); return !q ? ['', ''] : y === '^TNX' ? [`${q.chg < 0 ? '−' : '+'}${Math.abs(q.chg).toFixed(2)}`, tone(q.chg)] : [pct(q.pct, 1), tone(q.pct)]; };
  return <><div class="top"><h1>News</h1></div>
    <div style="padding:2px 0 10px"><Chips of={[['all', 'All'], ...has.map((a) => [a[1], a[2]])]} v={k} set={(x) => { set(x); more(LIST); }} /></div>
    {!kept && !old ? <Wait s={{ ...s, again: () => again(n + 1) }} h={104} n={5} /> : <div class="sec" style="padding-top:4px">
      {shown.map((x) => <article class="hl" key={x.url}><button class="t" onClick={() => native('tab', { url: x.url })}><b>{x.title}</b><small>{x.site}, {since(x.at)}</small></button>
        <div class="bs">{x.beside.map((b) => { const [v, c] = move(b.sym); return <button key={b.sym} onClick={() => { learn(b.sym, b.name); openChart(b.sym, b.name); }}>{b.name} <span class={'n ' + c}>{v}</span></button>; })}</div></article>)}
      {!l.length ? <Empty title="Quiet here"><p>No headline on this in the last four days.</p></Empty> : null}
      {l.length > most ? <button class="btn line" style="margin-top:16px" onClick={() => more(most + LIST)}>Show more</button> : null}</div>}
    <div style="height:32px" /></>;
}
