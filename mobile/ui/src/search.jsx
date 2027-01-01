// One search: his watchlist first, then well-known markets, then all 2.1 million series.
import { useEffect, useRef, useState } from 'preact/hooks';
import { searchLib } from 'site:search-lib';
import { Icon, open, close, Chips, Empty, Top, Skel, Sec } from './lib/ui.jsx';
import { get } from './lib/store.js';
import { api } from './lib/floor.js';
import { canon, learn, NAMES, nameOf, shortOf, SPX } from './lib/market.js';
import { openChart } from './chart.jsx';
import { FED } from './rules.jsx';
import { mine, findMine, useNames } from './lib/names.js';
import { findPlace } from './lib/places.js';
import { openPlace } from './all.jsx';
import { openList } from './lists.jsx';
import { owns } from './lib/auth.js';
import * as L from './lib/lists.js';
import { useDoc } from './lib/net.js';

const BUCKET = 'https://justhodl-dashboard-live.s3.amazonaws.com/', PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev/';
const lib = searchLib({ fetch: (u) => fetch(u.startsWith(BUCKET) ? '/_jh/b/' + u.slice(BUCKET.length) : '/_jh/p/' + u.slice(PROXY.length)) });
const CATS = [['', 'All'], ['s', 'Stocks'], ['f', 'Funds'], ['c', 'Crypto'], ['i', 'Indices'], ['u', 'Futures'], ['x', 'Currencies'], ['e', 'Economy'], ['b', 'Bonds']];
const FIRST = [SPX, 'NVDA', 'AAPL', 'BTC-USD', 'GC=F', '^TNX', 'DX-Y.NYB', '^VIX', 'CL=F', '^NDX'];

export function SearchSheet({ pick, title = 'Search', extra, places }) {
  const [q, setQ] = useState(''), [cat, setCat] = useState(''), [r, setR] = useState({ rows: [], busy: false }), box = useRef(null), run = useRef(0), [lists] = useDoc(places && owns() && q.trim().length > 2 ? L.INDEX : null, { ttl: 3600000 }); useNames();
  useEffect(() => { setTimeout(() => box.current && box.current.focus(), 320); }, []);
  useEffect(() => {
    const me = ++run.current, s = q.trim();
    if (!s && !cat) { setR({ rows: [], busy: false }); return undefined; }
    setR((x) => ({ ...x, busy: true }));
    const t = setTimeout(async () => {
      try { const a = s ? await lib.search(s, { cat: cat || undefined, limit: 40 }) : { rows: await lib.popular(cat, 40) }; if (me === run.current) setR({ rows: a.rows || [], busy: false }); } catch (e) { if (me === run.current) setR({ rows: [], busy: false, err: true }); }
    }, 160);
    return () => clearTimeout(t);
  }, [q, cat]);
  const own = [...new Set([...get('stars', []), ...get('recent', []), ...FIRST])].slice(0, 16), s = q.trim().toLowerCase();
  const near = s && !cat ? [...new Set([...findMine(s).slice(0, 4).map((x) => x.id), ...get('stars', []), ...Object.keys(NAMES)])].filter((x) => (mine(x) && findMine(s).some((y) => y.id === x)) || shortOf(x).toLowerCase().startsWith(s) || (s.length > 2 && nameOf(x).toLowerCase().includes(s))).slice(0, 4) : [];
  const typed = /^[A-Za-z]{1,5}([.-][A-Za-z])?$/.test(q.trim()) ? q.trim().toUpperCase() : '';
  const known = r.rows.some((x) => String(x.sym || '').toUpperCase() === typed);
  const Row = ({ id, sym, name, sub }) => <button class="row" onClick={() => { learn(canon(id), name); pick(id, name); }}><div class="m"><b>{sym}</b><small>{name}</small></div>{sub ? <span class="tag">{sub}</span> : null}</button>;
  return <>
    <div class="top" style="padding-right:12px"><button class="ib" aria-label="Back" onClick={() => close()}><Icon n="back" /></button><div class="find" style="margin:0;flex:1;width:auto"><Icon n="search" s={19} /><input ref={box} value={q} placeholder={title} aria-label={title} autocapitalize="characters" autocomplete="off" spellcheck={false} onInput={(e) => setQ(e.target.value)} />{q ? <button aria-label="Clear" onClick={() => { setQ(''); box.current.focus(); }}><Icon n="close" s={18} /></button> : null}</div></div>
    <div style="padding:4px 0 10px"><Chips of={CATS} v={cat} set={setCat} /></div>{extra}
    <div class="scroll">
      {places && s && !cat ? findPlace(s, 3).map((x) => <button class="row" key={'p' + x.n} onClick={() => openPlace(x)}><Icon n={x.i} style="color:var(--gold);flex:none" /><div class="m"><b>{x.n}</b><small>{x.page ? 'A page of your system' : 'A screen of this app'}</small></div></button>) : null}
      {places && !cat && s.length > 2 && lists ? L.pick(L.rows(lists), { q: s, by: 'name' }).slice(0, 3).map((x) => <button class="row" key={'l' + x.id} onClick={() => openList(x.id, x)}><Icon n="star" style="color:var(--gold);flex:none" /><div class="m"><b>{x.title}</b><small>Your watchlist{x.ans ? `. ${x.ans}` : ''}</small></div></button>) : null}
      {!s && !cat ? own.map((x) => <Row key={x} id={x} sym={shortOf(x)} name={nameOf(x)} />) : <>
        {typed && !known && !near.length && !r.busy ? <Row id={typed} sym={typed} name="Open this ticker" /> : null}
        {near.map((x) => <Row key={'n' + x} id={x} sym={shortOf(x)} name={nameOf(x) || (r.rows.find((y) => canon(y.id) === x) || {}).name || ''} />)}
        {r.rows.filter((x) => !near.includes(canon(x.id))).map((x) => <Row key={x.id} id={x.id} sym={x.sym || x.id} name={mine(x.id) || x.name} sub={x.src} />)}
        {!r.busy && !r.rows.length && !typed ? <Empty title={r.err ? 'Search is not answering' : 'Nothing under that name'}><p>{r.err ? 'Check your connection.' : 'Try the company or series name.'}</p></Empty> : null}
      </>}
    </div>
  </>;
}
// What a member can chart: the feed's own list, open to everybody.
export function OpenList({ pick, title = 'Charts', extra }) {
  const [l, set] = useState(null), [err, setErr] = useState('');
  useEffect(() => { api('charts').then((r) => { r.list.forEach((x) => learn(x.id, x.name)); set(r.list); }, (e) => setErr(e.message)); }, []);
  const groups = l ? ['Coins', 'Interest rates', 'US economy'].map((g) => [g, l.filter((x) => x.group === g)]).filter((g) => g[1].length) : [];
  return <><Top title={title} />{extra}<div class="scroll">{err ? <Empty title="No answer right now">{err}</Empty> : !l ? <div class="sec"><Skel n={8} /></div> : groups.map(([g, a]) => <Sec title={g} key={g}><div class="card">{a.map((x) => <button class="row" key={x.id} onClick={() => pick(x.id, x.name)}><div class="m"><b>{x.name}</b><small>{x.src}</small></div><Icon n="next" style="width:16px;color:var(--dim)" /></button>)}</div></Sec>)}{l ? <p class="note">{FED}</p> : null}</div></>;
}
export const Lens = () => <button class="ib" aria-label="Search" onClick={() => open(() => <SearchSheet places title="Any market, series or screen" pick={(s, n) => openChart(s, n)} />, { key: 'search' })}><Icon n="search" /></button>;
