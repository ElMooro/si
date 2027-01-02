// Every screen in one place (Khalid, 2027-01-01: "easy icons to find them"): pictures to tap, and the same list in the search.
import { Icon, Sec, close, page } from './lib/ui.jsx';
import { buzz } from './lib/native.js';
import { openPage } from './lib/go.js';
import { GROUPS } from './lib/places.js';
import { openLists } from './lists.jsx';
import { openJournal } from './journal.jsx';

const COLOR = { blue: '#4db6ff', violet: '#b69cff', green: 'var(--up)', gold: 'var(--gold)', red: 'var(--dn)', pink: '#ff8fc7' };
export function openPlace(p) { if (p.own) return p.own === 'lists' ? openLists() : openJournal(); buzz(); if (p.page) openPage(p.page, p.n); else window.__open(p.tab, p.keep || {}); }
export const Places = () => <>{GROUPS.map(([g, c, l]) => <Sec key={g} title={g}><div class="all">{l.map((p) => <button key={p.n} onClick={() => openPlace(p)}><i><Icon n={p.i} style={{ color: COLOR[c] }} /></i><span>{p.n}</span></button>)}</div></Sec>)}<div style="height:26px" /></>;
export const openAll = () => { buzz(); page('All screens', <Places />, { key: 'all' }); };
