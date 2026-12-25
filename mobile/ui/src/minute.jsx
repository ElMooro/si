// The day in a minute, on screen: one card at a time, turned by a tap or by itself, held by a finger.
import { useEffect, useRef, useState } from 'preact/hooks';
import { Icon, close, open } from './lib/ui.jsx';
import { useDoc } from './lib/net.js';
import { buzz } from './lib/native.js';
import { session } from './lib/session.js';
import { minute } from './lib/minute.js';
import { useCal, openRelease } from './calendar.jsx';
import { openChart } from './chart.jsx';
import { Detail, Trail, named } from './moves.jsx';
import { page } from './lib/ui.jsx';
import * as M from './lib/moves.js';

const EACH = 7000, hue = (t) => (t > 0 ? 'var(--up)' : t < 0 ? 'var(--dn)' : 'var(--gold)');
const today = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Chicago' });
function useMinute(on, band) {
  const [moves] = useDoc('data/moves.json'), [money] = useDoc('data/moves/money.json'), { list, now } = useCal(on);
  return band && band.items.length && moves ? minute({ band, moves, money, list, now, today: today(), open: session().open }) : null;
}
export function MinuteCard({ on, band }) {
  const d = useMinute(on, band); if (!d || d.cards.length < 3) return null;
  return <button class="card mnt" onClick={() => { buzz(); open(() => <Story d={d} />, { key: 'minute' }); }}><span class="pl"><svg viewBox="0 0 24 24"><path d="M8 5.500v13l11-6.500z" /></svg></span><span class="m"><b>{d.title}</b><small>{d.cards.length} cards: {d.cards.slice(0, 2).map((c) => c.k.replace(/,.*/, '')).join(', ').replace(/^./, (c) => c)} and more</small></span></button>;
}
function Story({ d }) {
  const [i, set] = useState(0), [held, hold] = useState(false), left = useRef(EACH), t0 = useRef(0), n = d.cards.length, c = d.cards[i];
  const turn = (by) => { left.current = EACH; if (i + by >= n) { close(); return; } set(Math.max(0, i + by)); };
  useEffect(() => { if (held) return undefined; t0.current = Date.now(); const t = setTimeout(() => turn(1), left.current); return () => { clearTimeout(t); left.current = Math.max(400, left.current - (Date.now() - t0.current)); }; }, [i, held]);
  useEffect(() => { const f = () => hold(document.hidden); document.addEventListener('visibilitychange', f); return () => document.removeEventListener('visibilitychange', f); }, []);
  const go = () => { const g = c.go; close(); if (g.sym) openChart(g.sym); else if (g.move) page(named(g.move), <Detail m={g.move} />, { sub: M.dayName(g.move.day, today()), key: 'move' }); else if (g.release) openRelease(g.release); else window.__go(g.tab); };
  // A tap turns, a finger that rests only holds. The turn waits for the click itself, or that click would land on what lies under the last card.
  const start = useRef(null), short = useRef(false), down = (e) => { start.current = [e.clientX, Date.now()]; hold(true); }, up = (e) => { const s = start.current; start.current = null; hold(false); short.current = !!s && Date.now() - s[1] < 350 && Math.abs(e.clientX - s[0]) < 40; if (s && Math.abs(e.clientX - s[0]) >= 40) { buzz(); turn(e.clientX < s[0] ? 1 : -1); } }, tap = (e) => { if (!short.current) return; short.current = false; buzz(); turn(e.clientX < innerWidth * 0.33 ? -1 : 1); };
  return <div class="story"><div class="bars">{d.cards.map((x, j) => <i key={x.id}><u key={x.id + (j === i)} class={j < i ? 'full' : j === i ? 'run' : ''} style={{ animationDuration: EACH + 'ms', animationPlayState: held ? 'paused' : 'running' }} /></i>)}</div>
    <div class="top"><h1 style="font-size:17px;font-weight:600;color:var(--mut)">{d.title}</h1><button class="ib" aria-label="Close" onClick={() => close()}><Icon n="close" /></button></div>
    <div class="body" key={c.id} onPointerDown={down} onPointerUp={up} onClick={tap} onPointerCancel={() => { start.current = null; hold(false); }}><span class="k">{c.k}</span><strong style={{ color: c.id === 'spx' || c.id === 'far' || c.id === 'repo' ? hue(c.tone) : 'var(--tx)' }}>{c.big}</strong><p>{c.t}</p>{c.sub ? <p class="mut">{c.sub}</p> : null}{c.spark ? <Trail v={c.spark} h={130} color={hue(c.tone)} wide /> : null}</div>
    <div class="acts" style="padding-bottom:20px"><button class="btn line" onClick={go}>{c.go.sym ? 'Open the chart' : c.go.tab ? 'Open Money' : 'Read more'}</button></div></div>;
}
