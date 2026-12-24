// One search: his watchlist first, then well-known markets, then all 2.1 million series, then the system's pages.
import { useEffect, useRef, useState } from 'preact/hooks';
import { searchLib } from 'site:search-lib';
import { Icon, close, Chips, Empty, Top, Skel, Sec } from './lib/ui.jsx';
import { get } from './lib/store.js';
import { doc } from './lib/net.js';
import { api } from './lib/floor.js';
import { canon, learn, NAMES, nameOf, shortOf, SPX } from './lib/market.js';
import { openPage } from './tools.jsx';
import { FED } from './rules.jsx';

const BUCKET = 'https://justhodl-dashboard-live.s3.amazonaws.com/', PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev/';
const lib = searchLib({ fetch: (u) => fetch(u.startsWith(BUCKET) ? '/_jh/b/' + u.slice(BUCKET.length) : '/_jh/p/' + u.slice(PROXY.length)) });
const CATS = [['', 'All'], ['s', 'Stocks'], ['f', 'Funds'], ['c', 'Crypto'], ['i', 'Indices'], ['u', 'Futures'], ['x', 'Currencies'], ['e', 'Economy'], ['b', 'Bonds']];
const FIRST = [SPX, 'NVDA', 'AAPL', 'BTC-USD', 'GC=F', '^TNX', 'DX-Y.NYB', '^VIX', 'CL=F', '^NDX'];

export function SearchSheet({ pick, title = 'Search', extra, pages }) {
  const [q, setQ] = useState(''), [cat, setCat] = useState(''), [r, setR] = useState({ rows: [], busy: false }), box = useRef(null), run = useRef(0);
  const [index, setIndex] = useState(null);
  useEffect(() => { setTimeout(() => box.current && box.current.focus(), 320); if (pages) doc('data/desktop/app-index.json', { ttl: 3600000 }).then(setIndex, () => {}); }, []);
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
  const hit = s && index ? index.pages.filter((p) => p.title.toLowerCase().includes(s)).slice(0, 5) : [];
  const near = s && !cat ? [...new Set([...get('stars', []), ...Object.keys(NAMES)])].filter((x) => shortOf(x).toLowerCase().startsWith(s) || (s.length > 2 && nameOf(x).toLowerCase().includes(s))).slice(0, 4) : [];
  const typed = /^[A-Za-z]{1,5}([.-][A-Za-z])?$/.test(q.trim()) ? q.trim().toUpperCase() : '';
  const known = r.rows.some((x) => String(x.sym || '').toUpperCase() === typed);
  const Row = ({ id, sym, name, sub }) => <button class="row" onClick={() => { learn(canon(id), name); pick(id, name); }}><div class="m"><b>{sym}</b><small>{name}</small></div>{sub ? <span class="tag">{sub}</span> : null}</button>;
  return <>
    <div class="top" style="padding-right:12px"><button class="ib" aria-label="Back" onClick={() => close()}><Icon n="back" /></button><div class="find" style="margin:0;flex:1;width:auto"><Icon n="search" s={19} /><input ref={box} value={q} placeholder={title} aria-label={title} autocapitalize="characters" autocomplete="off" spellcheck={false} onInput={(e) => setQ(e.target.value)} />{q ? <button aria-label="Clear" onClick={() => { setQ(''); box.current.focus(); }}><Icon n="close" s={18} /></button> : null}</div></div>
    <div style="padding:4px 0 10px"><Chips of={CATS} v={cat} set={setCat} /></div>{extra}
    <div class="scroll">
      {!s && !cat ? own.map((x) => <Row key={x} id={x} sym={shortOf(x)} name={nameOf(x)} />) : <>
        {hit.map((p) => <button class="row" key={p.href} onClick={() => { close(); openPage(p.href, p.title); }}><div class="m"><b>{p.title}</b><small>{p.category || 'Page'}</small></div><Icon n="next" s={17} /></button>)}
        {typed && !known && !near.length && !r.busy ? <Row id={typed} sym={typed} name="Open this ticker" /> : null}
        {near.map((x) => <Row key={'n' + x} id={x} sym={shortOf(x)} name={nameOf(x) || (r.rows.find((y) => canon(y.id) === x) || {}).name || ''} />)}
        {r.rows.filter((x) => !near.includes(canon(x.id))).map((x) => <Row key={x.id} id={x.id} sym={x.sym || x.id} name={x.name} sub={x.src} />)}
        {!r.busy && !r.rows.length && !hit.length && !typed ? <Empty title={r.err ? 'Search is not answering' : 'Nothing under that name'}><p>{r.err ? 'Check your connection.' : 'Try the company or series name.'}</p></Empty> : null}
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
