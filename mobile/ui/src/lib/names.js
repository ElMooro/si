// The names Khalid gave his tickers and lists (2026-12-28: "make sure i can edit the name and once i do.it shoild change it even in my
// watchlist"). He edits them on his list pages, which this app opens too; the site's door keeps them once for all his devices
// (/_door/names) and this app shows them on the chart, in the search and on the colors under Moves. Same rules as the site: jh-names.js.
import { useEffect } from 'preact/hooks';
import { names as N } from 'site:names';
import { native } from './native.js';
import { get, set, useStore } from './store.js';

let from, book = N.book(N.tidy(null)), by = new Map(), spell = (s) => s;
// The chart here opens the S&P 500 as ^GSPC and gold as GC=F, whatever a list calls them: his name follows the thing, not its spelling.
export const spelling = (f) => { spell = f; from = undefined; };
function ready() {
  const d = get('names', null); if (d === from) return book;
  from = d; const doc = N.tidy(d); book = N.book(doc); by = new Map();
  for (const x of book.all()) if (x.k === 't') { const c = spell(x.id), at = doc.m['t:' + x.id].at; if (!by.has(c) || at > by.get(c).at) by.set(c, { n: x.n, at }); }
  return book;
}
export const mine = (sym) => { const b = ready(); return b.t(sym) || (by.get(spell(sym)) || {}).n || ''; };
export const mineList = (id) => ready().l(String(id));
export const findMine = (q) => { const seen = new Set(); return ready().find(q).filter((x) => x.k === 't').map((x) => ({ id: spell(x.id), n: x.n })).filter((x) => !seen.has(x.id) && seen.add(x.id)); };
export const useNames = () => useStore('names', null)[0];

let last = 0;
export async function pullNames(now) {
  if (!now && Date.now() - last < 60000) return; last = Date.now();
  try {
    const r = await native('post', { url: 'https://justhodl.ai/_door/names', method: 'GET', headers: {}, body: '' });
    const got = r && r.status === 200 ? JSON.parse(r.body) : null; if (!got || !got.m) return;
    const was = N.tidy(get('names', null)), next = N.merge(was, got); if (!N.same(was, next)) set('names', next);
  } catch (e) { /* no connection: the names of last time stay */ }
}
export function useNamesFresh(on) {
  useEffect(() => {
    if (!on) return undefined;
    const go = () => { if (!document.hidden) pullNames(); };
    go(); document.addEventListener('visibilitychange', go); const t = setInterval(go, 300000);
    return () => { document.removeEventListener('visibilitychange', go); clearInterval(t); };
  }, [on]);
}
