// The app keeps itself current while it is open or comes back to the front: it looks, fetches, checks the signature and starts
// the new screens by itself, at a moment when nothing is half done. Closing the app is never needed.
import { keep, signed, tried, tries } from './bundle.js';
import { get, set, signal } from './store.js';
import { native, on } from './native.js';
import { stack, toast } from './ui.jsx';
import { note } from './trace.js';

export const VERSION = +__UI_VERSION__, SHELL = 1, NOTE = '/_jh/b/data/desktop/phone/latest.json';
export const news = signal({ next: 0, looked: get('looked', 0), busy: false });
let at = 0, touched = 0, left = 0, back = Date.now();       // a start counts as coming back

export async function look(force) {
  if (news.value.busy || (!force && Date.now() - at < 60000)) return news.value;
  at = Date.now(); news.set((x) => ({ ...x, busy: true }));
  let next = news.value.next, fine = false;
  try {
    const r = await fetch(NOTE, { cache: 'no-store' });
    if (!r.ok || r.headers.get('X-JH-Stale') === '1') throw new Error('no word');
    const { ui } = await r.json(); fine = true;
    if (ui && ui.version > Math.max(VERSION, next) && ui.needs <= SHELL && VERSION && tries(ui.version) < 2) {
      const b = await fetch('/_jh/b/' + ui.url, { cache: 'no-store' }); if (!b.ok) throw new Error('screens ' + b.status);
      const bytes = await b.arrayBuffer(); if (!(await signed(bytes, ui.sig))) throw new Error('screens not signed by us');
      await keep({ v: ui.version, sig: ui.sig, bytes }); next = ui.version;
    }
  } catch (e) { if (fine) note('update', e.message); }
  if (fine) set('looked', Date.now());
  news.set({ next, looked: get('looked', 0), busy: false, fine });
  turnOver();
  return news.value;
}

// Something half made: a drawing, a view, a message, a sign-in, a question on a card, the turned chart.
export function halfDone() {
  if (window.__tube && window.__tube.busy()) return true;                                       // a video is being read behind the screens
  return stack.value.some((s) => s.low || ['compose', 'share', 'talk', 'words', 'signin'].includes(s.key)) || !!document.querySelector('.plot.drawing,.ch.wide') || [...document.querySelectorAll('input,textarea')].some((e) => e.value.trim() && e.offsetParent !== null);
}
// Back at the front within the last seconds and not touched yet, or left alone for a while.
function calm() { const now = Date.now(), fresh = back && now - back < 12000 && touched < back; return (fresh && (!stack.value.length || back - left > 300000)) || (now - touched > 90000 && !stack.value.length); }
export function turnOver(force) {
  if (!news.value.next || document.hidden || halfDone() || !(force || calm())) return false;
  try { sessionStorage.setItem('jh:again', JSON.stringify({ at: Date.now(), tab: window.__tab ? window.__tab() : '' })); } catch (e) { /* it starts on Today */ }
  location.reload();
  return true;
}
// A new version of the app itself (the part Android puts in and he confirms). It was offered on the account page alone, and only when that page was
// open at the start, so it never showed (Khalid, 2026-12-28: "i added it but its not read"). Now every page that needs it asks for itself.
export const waits = signal(null);                                                              // { version } or null
export const askShell = () => native('update').then((n) => { waits.set(n && n.version ? n : null); }, () => {});
on('update', (n) => { if (n && n.version) waits.set(n); });
let going = false;
export async function putOn() { if (going) return; going = true; toast('Getting the update'); try { await native('update', { go: true }); } catch (e) { toast(e.message); } going = false; }

export const again = () => { try { const a = JSON.parse(sessionStorage.getItem('jh:again') || 'null'); sessionStorage.removeItem('jh:again'); return a && Date.now() - a.at < 60000 ? a.tab : ''; } catch (e) { return ''; } };

export function start() {
  window.__jhup = () => VERSION;
  if (VERSION) { if (tries(VERSION)) tried(VERSION, 0); const was = get('ran', 0); if (was !== VERSION) note('version', `${VERSION} runs, before it ${was || 'none'}`); if (was && was < VERSION) setTimeout(() => toast(`Updated by itself. This is version ${VERSION}.`), 1200); set('ran', VERSION); }
  for (const e of ['pointerdown', 'keydown']) addEventListener(e, () => { touched = Date.now(); }, { passive: true, capture: true });
  document.addEventListener('visibilitychange', () => { if (document.hidden) { left = Date.now(); return; } back = Date.now(); setTimeout(() => { if (!turnOver()) look(); }, 500); });
  setTimeout(look, 4000); setTimeout(askShell, 2500); document.addEventListener('visibilitychange', () => { if (!document.hidden) setTimeout(askShell, 1500); });
  setInterval(() => { if (document.hidden) return; if (!turnOver() && Date.now() - at > 300000) look(); }, 20000);
}
export const askNow = async () => { const r = await look(true); if (!r.fine) toast('No answer right now. Check your connection.'); else if (!turnOver(true)) toast(r.next ? 'The new version starts when you finish this.' : 'You have the newest version.'); };
