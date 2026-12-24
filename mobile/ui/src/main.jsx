// JustHodl on the phone: five tabs and whatever is open on top of them.
import { render } from 'preact';
import { useEffect, useState } from 'preact/hooks';
import './style.css';
import { Icon, Stack, Toast, stack, close } from './lib/ui.jsx';
import { native, buzz, on } from './lib/native.js';
import { useSignal, useStore } from './lib/store.js';
import { useLive } from './lib/market.js';
import { me, owns } from './lib/auth.js';
import { whoami } from './lib/floor.js';
import { TodayTab } from './today.jsx';
import { ChartTab, onTab, openChart } from './chart.jsx';
import { FeedTab } from './feed.jsx';
import { ToolsTab } from './tools.jsx';
import { YouTab, Welcome, saveAlerts, alertsList, checkAlerts } from './you.jsx';

const TABS = [['today', 'today', 'Today', TodayTab], ['chart', 'chart', 'Chart', ChartTab], ['feed', 'floor', 'Feed', FeedTab], ['tools', 'tools', 'Tools', ToolsTab], ['you', 'you', 'You', YouTab]];
function App() {
  const who = useSignal(me), all = owns(), home = all ? 'today' : 'feed', tabs = TABS.filter(([k]) => all || ['feed', 'chart', 'you'].includes(k));
  const [tab, setTab] = useState(home), [been, setBeen] = useState({ [home]: 1 }), [al] = useStore('alerts', []);
  const live = useLive(al.filter((a) => !a.hit).map((a) => a.sym));
  useEffect(() => { checkAlerts(); }, [[...live.values()].map((q) => q.px).join()]);
  const go = (t) => { while (stack.value.length) close(); setBeen((b) => ({ ...b, [t]: 1 })); setTab(t); };
  window.__go = go; onTab(go);
  window.__home = () => { if (who && tab !== home) go(home); else native('leave').catch(() => {}); };
  useEffect(() => { if (who) whoami().catch(() => {}); }, [who && who.email]);
  useEffect(() => { if (who) go(home); }, [who && who.role]);
  useEffect(() => {
    saveAlerts(alertsList());
    native('ready').catch(() => {});
    return on('open', (a) => { if (a && a.sym) openChart(a.sym); else if (a && a.tab) go(a.tab); });
  }, []);
  if (!who) return <><Welcome /><Stack /><Toast /></>;
  return <>
    {tabs.map(([k, , , T]) => (been[k] ? <main key={k} class={'tab' + (tab === k ? ' on' : '') + (k === 'chart' ? ' fixed' : '')}><T on={tab === k} /></main> : null))}
    <nav class="bar">{tabs.map(([k, i, l]) => <button key={k} class={tab === k ? 'on' : ''} aria-current={tab === k ? 'page' : undefined} onClick={() => { buzz(); if (tab === k) { const el = document.querySelector('.tab.on'); if (el) el.scrollTo({ top: 0, behavior: 'smooth' }); } else go(k); }}><Icon n={i} /><span>{l}</span></button>)}</nav>
    <Stack /><Toast />
  </>;
}
// The phone tells the page how much room its bars and the keyboard take.
on('room', ({ top, bottom, keys }) => { const s = document.documentElement.style; s.setProperty('--st', top + 'px'); s.setProperty('--sb', bottom + 'px'); s.setProperty('--kb', Math.max(0, keys - bottom) + 'px'); const f = document.activeElement; if (keys && f && /INPUT|TEXTAREA/.test(f.tagName)) setTimeout(() => f.scrollIntoView({ block: 'center', behavior: 'smooth' }), 60); });
document.addEventListener('contextmenu', (e) => { if (!/INPUT|TEXTAREA/.test(e.target.tagName)) e.preventDefault(); });
render(<App />, document.getElementById('app'));

