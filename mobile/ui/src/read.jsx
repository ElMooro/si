// "Read": what every engine says about the symbol on the chart. The arithmetic is the desktop app's own (desktop/src/main).
import briefs from 'desk/main/brief';
import reads from 'desk/main/stockread';
import { Icon, Top, Seg, Skel, Empty, Sec } from './lib/ui.jsx';
import { useState } from 'preact/hooks';
import { useLoad, fetchDoc, fetchJson, deskProxy } from './lib/net.js';
import { px, pct, big, tone, num, low } from './lib/fmt.js';
import { nameOf, shortOf, kindOf } from './lib/market.js';
import { openPage } from './lib/go.js';
import { openChart } from './chart.jsx';

const T = { good: 'up', bad: 'dn', warn: 'warnc' };
let brief, stock;
const DESK = { '^GSPC': 'SPY', 'BTC-USD': 'BTCUSD', 'ETH-USD': 'ETHUSD', 'GC=F': 'GOLD', 'SI=F': 'SILVER', 'CL=F': 'USOIL' };
export function ReadSheet({ sym, name }) {
  const s = DESK[sym] || sym, [tab, setTab] = useState('all');
  const [b, bs] = useLoad(async () => { if (kindOf(sym) === 'series') return null; brief = brief || new briefs.SymbolBrief({ fetchDoc }); return brief.show(s); }, [s]);
  const [r, rs] = useLoad(async () => { if (kindOf(s) !== 'stock') return null; stock = stock || new reads.StockRead({ fetchDoc, fetchJson, proxy: deskProxy }); return stock.show(s); }, [s]);
  const f = r && r.fundamentals, p = r && r.price, pr = r && r.profile, cat = pr && (pr.categoryOdds || pr.marketOdds), run = pr && pr.history, v = r && r.compare && r.compare.verdict;
  const kv = (l) => <div class="card pad"><div class="kv">{l.filter((x) => x[1] != null && x[1] !== '–').map(([k, val, c]) => <div key={k}><small>{k}</small><b class={'n ' + (c || '')}>{val}</b></div>)}</div></div>;
  return <>
    <Top title={(name || nameOf(sym) || shortOf(sym))} sub={b && b.sector ? b.sector : shortOf(sym)} />
    <div class="scroll">
      {!b && !r ? (bs.busy || rs.busy ? <div class="sec"><Skel h={76} n={7} /></div> : <Empty title="No engine covers this one">The stocks, funds, metals and coins your engines follow have a full read.</Empty>) : <>
        {pr && pr.line ? <div class="sec"><p class="say">{pr.line}</p>{pr.types ? <div style="display:flex;gap:6px;flex-wrap:wrap;margin-top:12px">{pr.types.map((t) => <span class="tag gold" key={t.id}>{t.label}</span>)}</div> : null}</div> : null}
        {p ? <Sec title="Price">{kv([['Day', pct(p.chg.d, 1), tone(p.chg.d)], ['Week', pct(p.chg.w, 1), tone(p.chg.w)], ['Month', pct(p.chg.m, 1), tone(p.chg.m)], ['Quarter', pct(p.chg.q, 1), tone(p.chg.q)], ['Year', pct(p.chg.y, 1), tone(p.chg.y)], ['Year vs S&P', p.vsSpx ? pct(p.vsSpx.y, 1) : null, p.vsSpx && tone(p.vsSpx.y)]])}
          <p class="why" style="margin-top:12px"><b class={T[p.trend && p.trend.tone] || ''}>{p.trend ? p.trend.label : ''}</b>{p.trend ? ': ' + p.trend.why + '.' : ''}{p.cross ? ` ${p.cross.kind === 'death' ? 'Death' : 'Golden'} cross on ${p.cross.date}.` : ''}</p></Sec> : null}
        {cat ? <Sec title="In months like now"><div class="card pad"><div class="kv">{[['1m', '1 month'], ['3m', '3 months'], ['12m', '1 year']].map(([k, l]) => { const h = cat.similar && cat.similar[k]; return h ? <div key={k}><small>{l}</small><b class={'n ' + tone(h.median)}>{pct(h.median, 1)}</b><small>up {Math.round(h.up <= 1 ? h.up * 100 : h.up)}% of times</small></div> : null; })}</div><p class="note" style="padding:10px 0 0">What {String(cat.label || '').replace(/^The /, 'the ')} did after similar months since {String(cat.since).slice(0, 4)}. A record, not a forecast.</p></div></Sec> : null}
        {b && b.rows.length ? <Sec title="Who is buying, who is selling"><div class="card">{b.rows.map((x) => <button class="row" key={x.id} onClick={() => x.href && openPage(x.href, x.title)}><div class="m"><small>{x.title}</small><b class={T[x.tone] || ''} style="white-space:normal">{x.value}</b>{x.sub ? <small class="wrap">{x.sub}</small> : null}</div><Icon n="next" s={16} style="color:var(--dim);width:16px" /></button>)}</div></Sec> : null}
        {f ? <Sec title="Business">{kv([['Market value', big(f.mcap, '$')], ['P/E', f.loss ? 'loss' : num(f.pe) != null ? f.pe.toFixed(1) : null], ['P/S', num(f.ps) != null ? f.ps.toFixed(1) : null], ['Sales, year', big(f.revTtm, '$')], ['Sales growth', pct(f.revTtmYoy, 0), tone(f.revTtmYoy)], ['EPS growth', pct(f.epsQYoy, 0), tone(f.epsQYoy)], ['Net margin', pct(f.net, 0, false)], ['Price / cash', num(f.pfcf) != null ? f.pfcf.toFixed(1) : null], ['Shares, year', r.issuance ? pct(r.issuance.shYoy, 1) : null, r.issuance && (r.issuance.shYoy < 0 ? 'up' : r.issuance.shYoy > 1 ? 'dn' : '')]])}<p class="note" style="padding:10px 2px 0">From the company's own filings, quarter ended {f.quarterEnd}.</p></Sec> : null}
        {v ? <Sec title="This stock or its fund?"><p class="why">{v.line}</p><p class="note" style="padding:8px 0 0">{v.caveat}</p></Sec> : null}
        {r && r.compare && r.compare.peers ? <Sec title="Against its peers"><div class="card">{r.compare.peers.map((x) => <button class="row" key={x.t} onClick={() => openChart(x.t, x.n)}><div class="m"><b>{x.t}</b><small>{x.n}</small></div><div class="r n" style="font-size:13.5px"><span class={tone(x.y1)}>{pct(x.y1, 0)}</span><small>P/E {x.pe != null ? x.pe.toFixed(0) : '–'}</small></div></button>)}</div></Sec> : null}
        {b && b.news && b.news.length ? <Sec title="Headlines"><div class="card">{b.news.slice(0, 6).map((n) => <button class="row" key={n.url || n.title} onClick={() => openPage(n.url, n.source)}><div class="m"><b style="white-space:normal;font-weight:500">{n.title}</b><small>{n.source}</small></div></button>)}</div></Sec> : null}
        {b && b.asOf ? <p class="note">Read of {b.asOf}.</p> : null}
      </>}
    </div>
  </>;
}
export { low };
