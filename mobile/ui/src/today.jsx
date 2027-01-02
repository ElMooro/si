// Today, the first screen: the S&P 500, what comes out next, what moves most, the markets now and one card that turns between the rest,
// each a door to its own screen (Khalid, 2026-12-31: "It should have the economic calendar. The most important heatmaps ... most important metrics and
// data from my system ... make it more useful").
import { useMemo } from 'preact/hooks';
import { Chips, Icon, Sec, Skel, page } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { get, set as keep, useStore } from './lib/store.js';
import { buzz, native } from './lib/native.js';
import { pct, px, tone } from './lib/fmt.js';
import { useLive } from './lib/market.js';
import { session } from './lib/session.js';
import * as M from './lib/moves.js';
import { general, merge, since } from './lib/heads.js';
import { openChart } from './chart.jsx';
import { openPage } from './lib/go.js';
import { MinuteDoor } from './minute.jsx';
import { useSession } from './movers.jsx';
import { HotCard } from './hot.jsx';
import { Alarm } from './alarm.jsx';
import { openAll } from './all.jsx';
import { openJournal } from './journal.jsx';
import { openList, openLists } from './lists.jsx';
import { fresh, when } from './lib/live.js';
import { Lens } from './search.jsx';
import { Videos } from './videos.jsx';
import { Newer } from './newer.jsx';
import { Soon } from './calendar.jsx';
import { Lead } from './calls.jsx';
import { FedCard, goFed } from './fed.jsx';
import { TreasuryCard } from './treasuries.jsx';
import { NumTile } from './numbers.jsx';
import { Tile } from './maps.jsx';
import * as K from './lib/marks.js';
import { DOC as MAPS, close, first, tiles } from './lib/maps.js';
import { DOC as BOARD } from './lib/board.js';
import { Head, Rare, openMoves, useMain } from './moves.jsx';
import { signInFirst } from './you.jsx';
import { me, owns } from './lib/auth.js';
import { mineList, useNames } from './lib/names.js';

// His YouTube transcripts, right below his AI (Khalid, 2026-12-28: "Put the youtube transcript icon right below the ai icon"): paste a
// link, read and copy the text. They belong to his account alone, so nobody else who is signed in has the button.
export const openVideos = () => page('YouTube transcripts', <Videos />, { key: 'videos' });
const videos = () => { if (me.value) openVideos(); else signInFirst(() => owns() && openVideos()); };
const FLAGS = { red: '242,54,69', blue: '71,122,255', green: '24,176,148', orange: '255,152,0', purple: '186,85,211', cyan: '0,188,212', pink: '255,92,150' };
// One row right under the chart: his AI first (2026-12-27: "right underneath the chart icon for easy access"), his transcripts, then
// every list and his seven colors. The assistant itself answers only on his computer, so it has no button here.
function Doors({ on, band }) {
  const [d] = useDoc('data/watch-barometers/menu.json', { every: on ? 3600000 : 0 }), c = ((d && d.colors) || []).filter((x) => FLAGS[x[0]]); useNames();
  const said = (k) => mineList('c:' + k) || k[0].toUpperCase() + k.slice(1), go = (h, t) => { buzz(); openPage(h, t); };
  return <div class="doors hs">
    <button aria-label="All screens" onClick={openAll}><i><Icon n="tools" style="color:var(--tx)" /></i><span>All</span></button>
    <button aria-label="Compare graphs" onClick={() => go('/compare-graphs.html', 'Compare graphs')}><i><Icon n="vs" style="color:#ff8fc7" /></i><span>Compare</span></button>
    <button aria-label="Pictures" onClick={() => { buzz(); window.__open('maps', { mapKind: 'pics' }); }}><i><Icon n="heat" style="color:#5fd6c3" /></i><span>Pictures</span></button>
    <MinuteDoor on={on} band={band} />
    {me.value && !owns() ? null : <button aria-label="Trading journal" onClick={() => (me.value ? openJournal() : signInFirst(() => owns() && openJournal()))}><i><Icon n="pen" style="color:#ffb13d" /></i><span>Journal</span></button>}
 <button aria-label="Money markets" onClick={goFed('cash')}><i><Icon n="cash" style="color:var(--up)" /></i><span>Money</span></button>
    <button aria-label="Fed lending" onClick={goFed('lend')}><i><Icon n="lend" style="color:#4db6ff" /></i><span>Fed lending</span></button>
    <button aria-label="Repo market" onClick={goFed('repo')}><i><Icon n="repo" style="color:#b69cff" /></i><span>Repo</span></button>
    <button aria-label="Fed buying" onClick={goFed('buy')}><i><Icon n="bank" style="color:var(--up)" /></i><span>Fed buying</span></button>
    <button aria-label="My AI model" onClick={() => go('/ai-progress.html', 'My AI model')}><i><Icon n="model" style="color:var(--gold)" /></i><span>My AI</span></button>
    <button aria-label="My coding AI" onClick={() => go('/ai-progress.html#code', 'My coding AI')}><i><Icon n="code" style="color:var(--gold)" /></i><span>Coding AI</span></button>
    {me.value && !owns() ? null : <button aria-label="YouTube transcripts" onClick={() => { buzz(); videos(); }}><i><Icon n="video" style="color:#ff5a3c" /></i><span>YouTube</span></button>}
    <button class="wl" style="--qc:77,163,255" aria-label="All your watchlists" onClick={openLists}><i><b>WL</b></i><span>All lists</span></button>
    {c.map(([k, id, n, say]) => <button class="wl" key={k} style={`--qc:${FLAGS[k]}`} aria-label={`${k} color tag, ${n} tickers. ${say}`} onClick={() => openList(id, null)}><i><svg viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" d="M5 5.5h14l-4 6.5 4 6.500H5z" /></svg></i><span>{said(k)}</span></button>)}</div>;
}
// The markets now, live, in the order a day is read.
const NOW = [['^IXIC', 'Nasdaq'], ['^RUT', 'Small caps'], ['SMH', 'Chips'], ['^TNX', '10-year'], ['^VIX', 'VIX'], ['DX-Y.NYB', 'Dollar'], ['GC=F', 'Gold'], ['CL=F', 'Oil'], ['BTC-USD', 'Bitcoin']];
function Now({ live }) {
  return <Sec title="Markets now" more="All moves" on={openMoves}><div class="now">{NOW.map(([s, n]) => { const q = live.get(s), y = s === '^TNX', bad = s === '^VIX'; return <button key={s} onClick={() => openChart(s, n)}><span>{n}</span><b class="n">{q ? (y ? q.px.toFixed(2) + '%' : px(q.px).replace(/\.\d+$/, (d) => (q.px >= 10000 ? '' : d))) : '–'}</b><small class={'n ' + (!q ? 'mut' : bad ? { up: 'dn', dn: 'up' }[tone(q.pct)] || 'flat' : y ? 'mut' : tone(Math.round(q.pct * 10)))}>{!q ? '' : y ? `${q.chg < 0 ? '−' : '+'}${Math.abs(q.chg).toFixed(2)}` : pct(q.pct, 1)}</small></button>; })}</div></Sec>;
}
// One card that turns between five views, so the first screen stays short: the sectors, the yields, the Fed, what holds up, the key numbers.
const Bare = ({ more, on, children }) => <>{children}{more ? <button class="lnk all1" onClick={on}>{more} <Icon n="next" s={15} /></button> : null}</>;
function Heat({ on }) {
  const [d] = useDoc(MAPS), [l] = useSession(on), m = d && fresh(d.maps.sectors, l), go = () => { buzz(); keep('mapKind', 'sectors'); window.__go('maps'); }; if (d && !m) return null;
  return <Bare more="All heat maps" on={go}>{m ? <><div class="heatg four">{[first(m), ...tiles(m).filter((t) => t.g === 'Sectors')].filter(Boolean).slice(0, 12).map((t) => <Tile key={t.sym} t={t} m={m} span="1D" tiny />)}</div><p class="note" style="padding:10px 4px 0">{m.now ? when(m.now) : `Close of ${close(m.d)}`}.</p></> : <Skel h={210} />}</Bare>;
}
// What holds up while stocks fall and what falls harder (Khalid, 2027-01-01); in calmer times the best and the worst class of the month.
function Hold() {
  const [d] = useDoc(K.ASSETS), sp = d && K.spx(d.rows); if (!d) return <Skel h={190} />; if (!sp) return null;
  const on = d.fall && d.fall.on, v = on ? (r) => r.f && r.f.now : (r) => r.r[2], l = K.ranked(d.rows.filter((r) => r.c != null && r !== sp && v(r) != null), v), go = () => { buzz(); keep('mktPane', on ? 'fall' : 'assets'); window.__go('mkt'); }, cell = (r) => <button key={r.s} onClick={go}><span>{r.n}</span><b class={'n ' + tone(v(r))}>{pct(v(r), 1)}</b></button>; if (l.length < 8) return null;
  return <Bare more="All classes" on={go}><div class="now">{l.slice(0, 3).map(cell)}{l.slice(-3).reverse().map(cell)}</div><p class="note" style="padding:10px 4px 0">{on ? `Best and worst since the S&P 500’s high of ${K.dated(d.fall.high[0])}. The index itself: ${pct(v(sp), 1)}.` : `Best and worst this month. The S&P 500: ${pct(v(sp), 1)}.`}</p></Bare>;
}
const LEAD = ['cpi', 'un', 'hy', 'netliq', 'pe', 'a200'], SHORT = { cpi: 'Inflation', un: 'Jobless rate', hy: 'Junk spread', netliq: 'Net liquidity', pe: 'S&P 500 P/E', a200: 'Over 200-day' };
function Key() {
  const [d] = useDoc(BOARD), l = d ? LEAD.map((k) => d.rows.find((r) => r.id === k)).filter(Boolean) : null, go = () => { buzz(); keep('numPane', 'key'); window.__go('num'); }; if (l && !l.length) return null;
  return <Bare more={d ? `All ${d.rows.length} key numbers` : ''} on={go}>{l ? <div class="now">{l.map((r) => <NumTile key={r.id} r={r} name={SHORT[r.id]} />)}</div> : <Skel h={180} />}</Bare>;
}
const VIEWS = [['heat', 'Sectors'], ['tsy', 'Yields'], ['fed', 'The Fed'], ['hold', 'Holding up'], ['key', 'Key numbers']];
function Glance({ on }) {
  const [k0, set] = useStore('glance', 'heat'), k = VIEWS.some((x) => x[0] === k0) ? k0 : 'heat';
  return <section class="sec"><header><h2>At a glance</h2></header><div class="wide"><Chips of={VIEWS} v={k} set={set} /></div>{k === 'heat' ? <Heat on={on} /> : k === 'tsy' ? <TreasuryCard Box={Bare} /> : k === 'fed' ? <FedCard Box={Bare} /> : k === 'hold' ? <Hold /> : <Key />}</section>;
}
// The last headlines the News screen kept and the day's general ones: nothing is asked for again here.
function News({ on }) {
  const [day] = useDoc('data/finviz-news.json'), l = useMemo(() => { const seen = new Set(); return [...(get('heads', null) || []), ...merge(general(day))].filter((x) => Date.now() - x.at < 3 * 864e5 && !seen.has(x.url) && seen.add(x.url)).sort((a, b) => b.at - a.at).slice(0, 3); }, [day, on]);
  return l.length ? <Sec title="News" more="All news" on={() => { buzz(); window.__go('news'); }}><div class="card">{l.map((x) => <button class="row" key={x.url} onClick={() => native('tab', { url: x.url })}><span class="m"><b style="white-space:normal;line-height:1.35">{x.title}</b><small>{x.site}, {since(x.at)}</small></span></button>)}</div></Sec> : null;
}
export function TodayTab({ on, account }) {
  const [d] = useDoc('data/moves.json', { every: on ? 900000 : 0 }), s = session(), { live, band } = useMain(on, d), n = d ? d.moves.length : 0; useLive(on ? ['^VIX'] : []);
  return <>
    <div class="top"><h1>Today<small>{s.open ? <span class="live" style="margin-right:7px" /> : null}{s.text}</small></h1><Lens /><button class="xpill" aria-label="Post a chart to X" onClick={() => { buzz(); keep('sharePane', 'ready'); window.__go('share'); }}><Icon n="xpost" s={13} />Post</button>{account ? <button class="ib" aria-label="Account and settings" onClick={account}><Icon n="you" /></button> : null}</div>
    <Newer />
    <Alarm on={on} />
    <Head on={on} band={band} live={live} />
    <Doors on={on} band={band} />
    <Soon on={on} few />
    <HotCard on={on} />
    <Now live={live} />
    <Glance on={on} />
    <Sec title="What the system says" more="All calls" on={() => { buzz(); keep('numPane', 'calls'); window.__go('num'); }}><Lead on={on} /></Sec>
    {n ? <Sec title="Rare moves" more={n > 2 ? `All ${n}` : ''} on={openMoves}><Rare d={d} most={2} /></Sec> : null}
    <News on={on} />
    <div style="height:32px" /></>;
}
