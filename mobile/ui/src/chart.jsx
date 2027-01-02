// The Chart tab: search, ranges, styles, indicators, compare, drawing, what the engines say, and Share.
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'preact/hooks';
import { Icon, open, close, toast, backs, Skel, Empty, Seg } from './lib/ui.jsx';
import { get, set as keep, signal, useSignal, useStore } from './lib/store.js';
import { buzz, native } from './lib/native.js';
import { barsFor, quickBars, followOf, canon, closeName, hasIntraday, kindOf, learn, nameOf, shortOf, SPX, useLive } from './lib/market.js';
import { px, pct, tone, big } from './lib/fmt.js';
import { Chart, INDS, STYLES, VIEWS, C } from './chartcore.js';
import { SearchSheet, OpenList } from './search.jsx';
import { ReadSheet } from './read.jsx';
import { compose } from './compose.jsx';
import { me, owns } from './lib/auth.js';
import { useNames } from './lib/names.js';
import { AlertSheet } from './you.jsx';

export const symbol = signal(canon(get('sym', owns() ? SPX : 'feed:btc')));
let goTab = () => {};
export const onTab = (f) => { goTab = f; };
export function openChart(sym, name) {
  const s = canon(sym), was = symbol.value; if (!s) return;
  if (!owns() && !s.startsWith('feed:')) { toast('This chart opens only for its owner'); return; }
  if (name) learn(s, name);
  keep('sym', s); keep('recent', [s, ...get('recent', []).filter((x) => x !== s)].slice(0, 12));
  symbol.set(s); goTab('chart', was);
}

const DAY = 86400;
const RANGES = [['1D', '5m'], ['1W', '15m'], ['1M', '1h'], ['3M', '1d'], ['1Y', '1d'], ['5Y', '1w'], ['All', '1M']];
const IVS = [['5m', '5 min'], ['15m', '15 min'], ['1h', '1 hour'], ['4h', '4 hours'], ['1d', '1 day'], ['1w', '1 week'], ['1M', '1 month']];
export const back = (r, last) => { const d = new Date(last * 1000); if (r === '1D') return Math.floor(last / DAY) * DAY; const n = { '1W': 7, '1M': 31, '3M': 92, '1Y': 366, '5Y': 5 * 365.25 }[r]; if (r === 'YTD') return Date.UTC(d.getUTCFullYear(), 0, 1) / 1000; return n ? last - n * DAY : 0; };
const PENS = [['pick', 'arrow', 'Move or delete'], ['line', 'line', 'Trend line'], ['level', 'level', 'Price level'], ['zone', 'zone', 'Zone'], ['arrow', 'share', 'Arrow with % move'], ['fib', 'fib', 'Fibonacci'], ['free', 'free', 'Free hand'], ['text', 'text', 'Note']];
const INKS = [C.gold, C.up, C.dn, C.blue, '#ffffff'];

export function ChartTab({ on }) {
  const sym = useSignal(symbol), kind = kindOf(sym);
  const [set, setSet] = useStore('chart', { r: '1Y', iv: '1d', style: 'candle', view: 'px', log: false, inds: ['vol', 'ma'] });
  const [cmp, setCmp] = useState([]);
  const [draw, setDraw] = useState(false), [tool, setTool] = useState('line'), [ink, setInk] = useState(INKS[0]), [sel, setSel] = useState(null);
  const [st, setSt] = useState({ busy: true, err: null, n: 0 }), [hover, setHover] = useState(null), [wide, setWide] = useState(false);
  const [stars, setStars] = useStore('stars', []);
  const plot = useRef(null), inkEl = useRef(null), chart = useRef(null), run = useRef(0), data = useRef(null), whose = useRef('');
  const live = useLive(on ? sym : ''), q = live.get(sym);
  const [name, setName] = useState(nameOf(sym));
  const given = useNames(); useEffect(() => { const n = nameOf(sym); if (n) setName(n); }, [given]);
  const intra = hasIntraday(sym), daily = !['5m', '15m', '1h', '4h'].includes(set.iv);
  const iv = !intra && !daily ? '1d' : set.iv, r = !intra && !daily ? '3M' : set.r;
  const inksOf = (s) => get('ink:' + s, []);

  useEffect(() => {
    const c = chart.current = new Chart(plot.current, inkEl.current, { onMove: (b, i, before) => setHover(b && { ...b, was: before ? before.close : null }), onInk: (what, v) => {
      const s = symbol.value;
      if (what === 'add') {
        if (v.k === 'text') { askNote((t) => { if (t) put([...inksOf(s), { ...v, t }]); }); return; }
        buzz(); put([...inksOf(s), v]);
      } else if (what === 'pick') { setSel(v); if (v != null) buzz(); } else if (what === 'moved') put([...v]);
    } });
    function put(l) { keep('ink:' + s0(), l); c.setShapes(l); }
    const s0 = () => symbol.value;
    window.__chart = c;
    return () => c.gone();
  }, []);

  async function load(keepView) {
    const me = ++run.current;
    if (!keepView) setSt((x) => ({ ...x, busy: true, err: null }));
    let whole = false;
    // Another symbol never stands on the last one's bars, and its price never moves them.
    if (whose.current !== sym) { whose.current = sym; data.current = null; chart.current.set({ bars: [], inds: [] }); chart.current.setShapes([]); setSt({ busy: true, err: null, n: 0 }); }
    // The whole history can take a while on a weak signal: two years stand in until it is here.
    if (!keepView && iv === '1d' && ['3M', '1Y'].includes(r) && set.view === 'px') setTimeout(() => { if (whole || me !== run.current) return; quickBars(sym).then((b) => { if (whole || me !== run.current || b.length < 60) return; data.current = b; chart.current.set({ bars: b, style: set.style, view: 'px', log: set.log, inv: !!set.inv, inds: set.inds.filter((i) => i !== 'rs'), daily: true, span: back(r, b[b.length - 1].time) }); chart.current.setShapes(inksOf(sym)); setSt({ busy: true, err: null, n: b.length, first: b[0].time, last: b[b.length - 1] }); }).catch(() => {}); }, 900);
    const blank = () => { chart.current.set({ bars: [], inds: [] }); chart.current.setShapes([]); };
    try {
      const need = set.inds.includes('rs') && kind !== 'series';
      const [bars, bench, others] = await Promise.all([barsFor(sym, iv), need && daily ? barsFor('SPY', iv).catch(() => []) : [], Promise.all(cmp.map((s) => barsFor(s, iv).then((b) => ({ s, name: shortOf(s), bars: b })).catch(() => null)))]);
      whole = true; if (me !== run.current) return;
      if (bars.length < 2) { blank(); setSt({ busy: false, err: 'none', n: 0 }); return; }
      data.current = bars;
      chart.current.set({ bars, style: kind === 'series' && set.style !== 'area' ? 'line' : set.style, view: set.view, log: set.log, inv: !!set.inv, inds: set.inds, bench, compare: others.filter(Boolean), daily, span: r === 'All' || r === 'free' ? 0 : back(r, bars[bars.length - 1].time), keep: keepView });
      chart.current.setShapes(inksOf(sym));
      setSt({ busy: false, err: null, n: bars.length, first: bars[0].time, last: bars[bars.length - 1] });
      if (!nameOf(sym)) closeName(sym).then(setName); else setName(nameOf(sym));
    } catch (e) { whole = true; if (me === run.current) { if (!keepView) blank(); } if (me === run.current) setSt({ busy: false, err: e.status === 404 || e.status === 400 ? 'none' : 'net', n: 0 }); }
  }
  useEffect(() => { setHover(null); setSel(null); setName(nameOf(sym)); setCmp((c) => c.filter((x) => x !== sym)); if (set.inv) setSet((x) => ({ ...x, inv: false })); }, [sym]);   // a new symbol opens the right way up
  useEffect(() => { load(); }, [sym, iv, r, set.style, set.view, set.log, set.inv, set.inds.join(), cmp.join()]);
  useEffect(() => { if (q && chart.current && data.current && whose.current === sym) chart.current.tick(q.px); }, [q && q.px]);
  // before the screen shows the pen, so the first stroke counts however quick the finger is
  useLayoutEffect(() => { const c = chart.current; if (!c) return; c.setTool(draw ? tool : null); c.color = ink; }, [draw, tool, ink]);
  useEffect(() => { const c = chart.current; c.setTool(draw ? tool : null); c.color = ink; }, []);
  useEffect(() => { const b = () => { if (draw) { setDraw(false); return true; } if (wide) { turn(false); return true; } return false; }; backs.push(b); return () => backs.splice(backs.indexOf(b), 1); }, [draw, wide]);

  const mine = (useSignal(me), owns());
  const turn = (w) => { setWide(w); native('turn', { wide: w }).catch(() => {}); };
  const starred = stars.includes(sym), code = sym.startsWith('^') && shortOf(sym) === sym, title = ((kind === 'series' || code) && !sym.startsWith('feed:') && (name || nameOf(sym)).replace(/ \([A-Z]+\)$/, '')) || shortOf(sym);
  const last = st.last, prev = q && q.prev, shown = hover || null;
  const pxNow = q ? q.px : last && last.close, move = shown && data.current ? null : q ? q.pct : null;
  const turnView = ['yoy', 'cop', 'zs', 'yzs'].includes(set.view), ho = shown && !turnView ? shown : null;
  const patch = (o) => setSet((x) => ({ ...x, ...o }));
  const share = () => { if (!data.current || st.err) return; buzz('ok'); const c = chart.current, shot = c.picture(); if (wide) turn(false); compose({ sym, name: name || nameOf(sym) || shortOf(sym), px: pxNow, pct: q ? q.pct : null, r: r === 'free' ? '' : r, iv, set, shot, also: [...cmp, ...(set.inds.includes('rs') ? ['SPY'] : [])], ink: inksOf(sym) }); };
  const undo = () => { const l = inksOf(sym), n = sel != null ? l.filter((_, i) => i !== sel) : l.slice(0, -1); keep('ink:' + sym, n); chart.current.sel = null; chart.current.setShapes(n); setSel(null); buzz(); };

  return <div class={'ch' + (wide ? ' wide' : '')}>
    <div class="head">
      {mine && !wide ? <button class="ib" style="margin-left:-14px" aria-label="Back" onClick={() => window.__home()}><Icon n="back" /></button> : null}
      <button class="sy" onClick={() => open(() => <Find pick={(s, n) => { close(); openChart(s, n); }} />, { key: 'search' })}><b><span>{title}</span><Icon n="down" s={19} /></b><small>{title !== shortOf(sym) ? shortOf(sym) : ((n) => (n === shortOf(sym) ? srcOf(sym) : n))(name || nameOf(sym) || (kind === 'series' ? 'Data series' : ' '))}</small></button>
      <button class={'ib' + (starred ? ' on' : '')} aria-label={starred ? 'Remove from watchlist' : 'Add to watchlist'} onClick={() => { buzz('ok'); setStars(starred ? stars.filter((x) => x !== sym) : [...stars, sym]); toast(starred ? 'Removed from your list' : 'Added to your list'); }}><Icon n="star" style={starred ? { fill: 'currentColor', width: 24, height: 24 } : { width: 24, height: 24 }} /></button>
      {kind !== 'series' ? <button class="ib" aria-label="Price alert" onClick={() => open((p) => <AlertSheet sym={sym} px={pxNow} {...p} />, { low: true, title: 'Alert me at a price', key: 'alert' })}><Icon n="bell" s={24} /></button> : null}
      <button class="ib" aria-label="Full screen" onClick={() => turn(!wide)}><Icon n="turn" /></button>
    </div>
    <div class="quote">
      {pxNow != null ? <><span class="v n">{ho ? px(ho.close) : px(pxNow)}</span>
        {ho ? ho.was > 0 ? <span class={'c n ' + tone((ho.close / ho.was - 1) * 100)}>{pct((ho.close / ho.was - 1) * 100)}</span> : null : move != null ? <span class={'c n ' + tone(move)}>{pct(move)}</span> : null}
        {ho ? <span class="o n">{when(ho.time, daily)}<br />{ho.high !== ho.low ? `High ${px(ho.high)}, low ${px(ho.low)}` : ' '}</span> : shown && turnView ? <span class={'o n ' + tone(shown.close)}>{set.view === 'yoy' ? pct(shown.close, 1) : (shown.close > 0 ? '+' : '') + shown.close.toFixed(set.view === 'cop' ? 1 : 2)}<br />{when(shown.time, daily)}</span> : q && q.at ? <span class="o">{!daily && followOf(sym) ? <>Hours from {followOf(sym)}<br /></> : null}{fresh(q.at)}</span> : last ? <span class="o">{when(last.time, daily)}</span> : null}</> : null}
    </div>
    <div class={'plot' + (draw ? ' drawing' : '')}>
      <div class="lw" ref={plot} /><canvas class="ink" ref={inkEl} />
      <div class="leg">{set.inv ? <span class="inv" style="background:#ffb300;color:#000;font-weight:700;padding:0 5px;border-radius:4px">⇅ Inverted</span> : null}{turnView ? <><span>{{ cop: 'Coppock curve: a turn up below 0 is its buy signal', zs: 'Z-score vs its own history to date (prices against their long-run trend)', yzs: 'YoY Z-score vs its own history to date' }[set.view] || 'Change from a year ago'}</span>{turnView && chart.current && chart.current.off ? <span style="color:#f0b429">Off the scale: {chart.current.off.years}</span> : null}</> : (chart.current && chart.current.legend || []).slice(0, 4).map(([t, c]) => <span key={t}><i style={{ background: c }} />{t}</span>)}{!st.busy && set.view === 'px' && chart.current && chart.current.pat && chart.current.pat.live.length ? <span class="pt">{chart.current.pat.live[0].text}</span> : null}</div>
      {st.busy && !st.n ? <div class="wait"><span class="spin" /></div> : null}
      {st.err ? <div class="wait"><Empty title={st.err === 'none' ? 'No history for this one' : 'No answer right now'}>{st.err === 'none' ? <p>{intra && !daily ? 'Try a longer range.' : 'Search for it under another name.'}</p> : <button class="btn line" style="margin-top:14px" onClick={() => load()}>Try again</button>}</Empty></div> : null}
    </div>
    {draw ? <>
      <div class="pens">{PENS.map(([k, ic, l]) => <button key={k} aria-label={l} class={tool === k ? 'on' : ''} onClick={() => { buzz(); setTool(k); setSel(null); if (k !== 'pick') toast(l); }}>{k === 'pick' ? <svg class="i" viewBox="0 0 24 24"><path d="M6 3.500l12.500 9-6 .8-3 5.700z" /></svg> : k === 'arrow' ? <Icon n="arrow" /> : <Icon n={ic} />}</button>)}</div>
      <div class="pens" style="padding-top:0">{INKS.map((c) => <button key={c} aria-label="Colour" class={ink === c ? 'on' : ''} onClick={() => setInk(c)}><i class="c" style={{ background: c }} /></button>)}<i class="sp" /><button aria-label={sel != null ? 'Delete drawing' : 'Undo'} onClick={undo}><Icon n={sel != null ? 'bin' : 'undo'} /></button><span style="flex:1" /><button style="width:auto;padding:0 var(--pad);color:var(--gold);font-weight:620" onClick={() => setDraw(false)}>Done</button></div>
    </> : <>
      {mine && kind !== 'series' && kind !== 'fx' && !code ? <button class="depth" onClick={() => open(() => <ReadSheet sym={sym} name={name} />, { key: 'read' })}><Icon n="read" s={20} style="color:var(--gold)" /><span>{shortOf(sym)} in depth</span><Icon n="next" s={17} style="color:var(--dim)" /></button> : null}
      <div class="rng">{RANGES.filter(([k]) => intra || !['1D', '1W'].includes(k)).map(([k, i]) => <button key={k} class={r === k ? 'on' : ''} onClick={() => { buzz(); patch({ r: k, iv: !intra && k === '1M' ? '1d' : i }); }}>{k}</button>)}</div>
      <div class="kit">
        <button class="k" onClick={() => open((p) => <StyleSheet {...p} intra={intra} />, { low: true, title: 'Chart', key: 'style' })}><Icon n="style" /><span>Style</span></button>
        <button class={'k' + (set.inds.length ? ' on' : '')} onClick={() => open(() => <IndSheet />, { low: true, title: 'Indicators', key: 'inds' })}><Icon n="ind" /><span>Studies</span></button>
        <button class={'k' + (cmp.length ? ' on' : '')} onClick={() => open(() => <Find title="Compare with" pick={(s, n) => { learn(canon(s), n); setCmp((c) => [...new Set([...c, canon(s)])].filter((x) => x !== sym).slice(-3)); close(); }} extra={cmp.length ? <div class="hs" style="padding-bottom:12px">{cmp.map((s) => <button class="chip on" key={s} onClick={() => { setCmp((c) => c.filter((x) => x !== s)); close(); }}>{shortOf(s)} <Icon n="close" s={13} /></button>)}</div> : null} />, { key: 'cmp' })}><Icon n="vs" /><span>Compare</span></button>
        <button class="k" onClick={() => { buzz(); setDraw(true); }}><Icon n="pen" /><span>Draw</span></button>
        <button class="k go xp" aria-label="Post to X" onClick={share}><Icon n="xpost" /><span>Post to X</span></button>
      </div>
    </>}
  </div>;
}
const Find = (p) => (owns() ? <SearchSheet {...p} /> : <OpenList {...p} />);
const when = (t, daily) => new Date(t * 1000).toLocaleString('en-US', daily ? { timeZone: 'UTC', month: 'short', day: 'numeric', year: 'numeric' } : { timeZone: 'UTC', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
const srcOf = (sym) => (sym.startsWith('feed:') ? 'Open data' : /-USD$/.test(sym) ? 'In US dollars' : /=F$/.test(sym) ? 'Futures, US dollars' : /^\^/.test(sym) ? 'Index' : ' ');
// A day's bar carries only its day (midnight), not an hour.
const fresh = (at) => { if (at % 86400000 === 0) return Date.now() - at < 86400000 ? 'Today' : new Date(at).toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' }); return since(at); };
const since = (at) => { const m = (Date.now() - at) / 60000; return m < 3 ? 'Live' : m < 60 ? Math.round(m) + ' min ago' : new Date(at).toLocaleString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }); };

function askNote(done) {
  let v = '', ended = false;
  const end = (t) => { if (!ended) { ended = true; done(t); } };
  open(({ close: x }) => <div style="padding:0 var(--pad) 6px"><input class="fld" autofocus maxLength={40} placeholder="Your note" onInput={(e) => { v = e.target.value; }} ref={(el) => el && setTimeout(() => el.focus(), 250)} /><div style="height:12px" /><button class="btn gold" onClick={() => { end(v.trim()); x(); }}>Put it on the chart</button></div>, { low: true, title: 'Note', onClose: () => end('') });
}
function StyleSheet({ intra }) {
  const [s, set] = useStore('chart', {}), p = (o) => { buzz(); set((x) => ({ ...x, ...o })); };
  return <div class="scroll">
    <div class="lab">Style</div><div class="opt">{STYLES.map(([k, l]) => <button key={k} class={s.style === k ? 'on' : ''} onClick={() => p({ style: k })}>{l}</button>)}</div>
    <div class="lab">View</div><div class="opt">{VIEWS.map(([k, l]) => <button key={k} class={s.view === k ? 'on' : ''} onClick={() => p({ view: k })}>{l}</button>)}</div>
    <div class="lab">Each bar</div><div class="opt">{IVS.filter(([k]) => intra || ['1d', '1w', '1M'].includes(k)).map(([k, l]) => <button key={k} class={s.iv === k ? 'on' : ''} onClick={() => p({ iv: k, r: 'free' })}>{l}</button>)}</div>
    <div class="opt"><button class={s.log ? 'on' : ''} onClick={() => p({ log: !s.log })}>Log scale</button><button class={s.inv ? 'on' : ''} onClick={() => p({ inv: !s.inv })}>Invert scale</button></div>
  </div>;
}
function IndSheet() {
  const [s, set] = useStore('chart', {});
  return <div class="scroll"><div class="opt" style="grid-template-columns:1fr 1fr">{INDS.filter(([k]) => owns() || !['rs', 'vol', 'vwap'].includes(k)).map(([k, l]) => { const on = s.inds.includes(k); return <button key={k} class={on ? 'on' : ''} aria-pressed={on} onClick={() => { buzz(); set((x) => ({ ...x, inds: on ? x.inds.filter((i) => i !== k) : [...x.inds, k] })); }}>{l}</button>; })}</div><p class="note" style="padding-top:0">Patterns show only the clear, textbook ones, each with how often its target was reached since 1996.</p></div>;
}
