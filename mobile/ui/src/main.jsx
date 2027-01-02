// JustHodl on the phone: six tabs of data (Khalid, 2026-12-25: "about displaying data and moves more than tools"; 2026-12-31: the
// calendar, heat maps and key numbers; 2027-01-01: world markets, asset classes, money in and out, the bond indexes) and whatever is open on top of them. The chart is a screen of its own behind them: every market in the app opens it, back returns.
import { Component, render } from 'preact';
import { useEffect, useRef, useState } from 'preact/hooks';
import './style.css';
import { Icon, Stack, Toast, Empty, stack, close, page } from './lib/ui.jsx';
import { native, buzz, on } from './lib/native.js';
import { get, set as keep, useSignal, useStore } from './lib/store.js';
import { useLive } from './lib/market.js';
import { me, owns } from './lib/auth.js';
import { useNamesFresh } from './lib/names.js';
import { whoami } from './lib/floor.js';
import { at as place, note } from './lib/trace.js';
import { again, start } from './lib/renew.js';
import { TodayTab, openVideos } from './today.jsx';
import { shared, start as readVideos } from './lib/reader.js';
import { MapsTab } from './maps.jsx';
import { MarketsTab } from './markets.jsx';
import { NumbersTab } from './numbers.jsx';
import { toAuctions } from './treasuries.jsx';
import { openMoves } from './moves.jsx';
import { NewsTab } from './news.jsx';
import { ShareTab } from './share.jsx';
import { CalendarTab } from './calendar.jsx';
import { ChartTab, onTab, openChart, symbol } from './chart.jsx';
import { useComputer } from './computer.jsx';
import { You, YouTab, Welcome, saveAlerts, alertsList, checkAlerts } from './you.jsx';

const TABS = [['today', 'moves', 'Today', TodayTab], ['cal', 'cal', 'Calendar', CalendarTab], ['mkt', 'globe', 'Markets', MarketsTab], ['maps', 'heat', 'Maps', MapsTab], ['num', 'num', 'Numbers', NumbersTab], ['news', 'news', 'News', NewsTab], ['share', 'share', 'Share', ShareTab], ['chart', 'chart', 'Chart', ChartTab], ['you', 'you', 'You', YouTab]];
const MINE = ['today', 'cal', 'mkt', 'maps', 'num', 'news'], THEIRS = ['share', 'chart', 'you'];   // the buttons of the owner, of a member
const BEHIND = ['chart', 'share'];                                                          // screens without a button of their own for the owner
const OLD = { moves: 'today', more: 'today', tools: 'today', feed: 'share', money: 'mkt' };  // names a notice or an older link may still use
const PANE = { chart: ' fixed', cal: ' pane' };
const same = ((k) => OLD[k] || k)(again());           // the tab he was on when new screens took over
const account = () => page('Account', <You inPage />, { key: 'you' });
let trail = [];                 // where a chart was opened from, so "back" goes there and not home

// One screen that stumbles does not take the app with it.
class Safe extends Component {
  constructor() { super(); this.state = { bad: false }; }
  componentDidCatch(e) { note('screen', e && (e.stack || e.message)); this.setState({ bad: true }); }
  render() { return this.state.bad ? <Empty title="This screen stumbled"><p>It's been noted.</p><button class="btn line" style="margin-top:18px" onClick={() => this.setState({ bad: false })}>Open it again</button></Empty> : this.props.children; }
}
function App() {
  useNamesFresh(owns());
  const who = useSignal(me), all = owns(), home = all ? 'today' : 'share', keys = all ? MINE : THEIRS, tabs = TABS.filter(([k]) => keys.includes(k) || BEHIND.includes(k));
  const first = tabs.some(([k]) => k === same) ? same : home, begun = useRef(false);
  const [tab, setTab] = useState(first), [been, setBeen] = useState({ [first]: 1 }), [al] = useStore('alerts', []);
  const live = useLive(al.filter((a) => !a.hit).map((a) => a.sym));
  useComputer();
  useEffect(() => { checkAlerts(); }, [[...live.values()].map((q) => q.px).join()]);
  const show = (t) => { setBeen((b) => ({ ...b, [t]: 1 })); setTab(t); };
  const clear = () => { const l = stack.value; stack.set([]); for (const s of l) if (s.onClose) s.onClose(); trail = []; };
  const go = (t) => { const from = tab; clear(); if (t === 'money') toAuctions(); if (t === 'chart' && from !== 'chart') trail.push({ tab: from, up: [] }); show(OLD[t] || t); };
  const toChart = (_, was) => { const up = stack.value.filter((s) => !s.away).map((s) => s.id); if (tab !== 'chart' || up.length) { trail.push({ tab, up, sym: was }); trail = trail.slice(-12); stack.set((l) => l.map((s) => (up.includes(s.id) ? { ...s, away: true } : s))); } show('chart'); };
  const openAt = (t, k) => { for (const [a, b] of Object.entries(k)) keep(a, b); if (t === 'moves') { clear(); openMoves(); } else go(t); };
  window.__go = go; window.__open = openAt; window.__tab = () => tab; onTab(toChart); place.tab = tab;
  window.__home = () => {
    const t = tab === 'chart' && trail.pop();
    if (t) { if (t.sym) symbol.set(t.sym); stack.set((l) => l.map((s) => (t.up.includes(s.id) ? { ...s, away: false } : s))); show(t.tab); } else if (who && tab !== home) go(home); else native('leave').catch(() => {});
  };
  useEffect(() => { if (who) whoami().catch(() => {}); }, [who && who.email]);
  useEffect(() => { if (all) readVideos(); }, [all]);                                            // his YouTube list, while the app is on the screen
  useEffect(() => { if (all && !localStorage.getItem('jh:sym')) symbol.set('^GSPC'); }, [all]);          // the owner's first chart is the S&P 500
  useEffect(() => { if (who && (begun.current || !same)) go(home); begun.current = true; }, [who && who.role]);
  useEffect(() => {
    start();
    saveAlerts(alertsList());
    native('ready').catch(() => {});
    return on('open', (a) => { if (a && a.shared) { if (owns()) { shared.set((/https?:\/\/\S+/.exec(a.shared) || [a.shared])[0]); openVideos(); } } else if (a && a.sym) openChart(a.sym); else if (a && a.tab === 'you' && all) account(); else if (a && a.tab) go(a.tab); });
  }, []);
  if (!who) return <><Welcome /><Stack /><Toast /></>;
  return <>
    {tabs.map(([k, , , T]) => (been[k] ? <main key={k} class={'tab' + (tab === k ? ' on' : '') + (PANE[k] || '')}><Safe><T on={tab === k} account={account} /></Safe></main> : null))}
    <nav class="bar" hidden={all && tab === 'chart'}>{tabs.filter(([k]) => keys.includes(k)).map(([k, i, l]) => <button key={k} class={tab === k ? 'on' : ''} aria-current={tab === k ? 'page' : undefined} onClick={() => { buzz(); if (tab === k) { clear(); const el = document.querySelector('.tab.on .scroller') || document.querySelector('.tab.on'); if (el && k !== 'cal') el.scrollTo({ top: 0, behavior: 'smooth' }); } else go(k); }}><Icon n={!all && k === 'share' ? 'floor' : i} /><span>{!all && k === 'share' ? 'Feed' : l}</span></button>)}</nav>
    <Safe><Stack /></Safe><Toast />
  </>;
}
// The phone tells the page how much room its bars and the keyboard take.
// Turned on its side, a phone with three buttons keeps them at the edge, over the page: that strip is left free too.
let upright = 0, last = null;
const sides = () => { if (!last) return; const wide = innerWidth > innerHeight; if (!wide && last.bottom) upright = last.bottom; const strip = wide && upright >= 40 && last.bottom < 10 ? upright : 0, left = strip && (screen.orientation || {}).angle === 270, s = document.documentElement.style; s.setProperty('--sl', left ? strip + 'px' : '0px'); s.setProperty('--sr', strip && !left ? strip + 'px' : '0px'); };
addEventListener('resize', sides);
on('room', ({ top, bottom, keys }) => { last = { bottom }; sides(); const s = document.documentElement.style; s.setProperty('--st', top + 'px'); s.setProperty('--sb', bottom + 'px'); s.setProperty('--kb', Math.max(0, keys - bottom) + 'px'); const f = document.activeElement; if (keys && f && /INPUT|TEXTAREA/.test(f.tagName)) setTimeout(() => f.scrollIntoView({ block: 'center', behavior: 'smooth' }), 60); });
document.addEventListener('contextmenu', (e) => { if (!/INPUT|TEXTAREA/.test(e.target.tagName)) e.preventDefault(); });
// the reading page of the closed app (Behind.java) shows nothing and does one thing
if (window.__behind) { if (owns()) readVideos(); else native('behind', { again: 12 * 3600e3 }).catch(() => {}); } else render(<App />, document.getElementById('app'));
