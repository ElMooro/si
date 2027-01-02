// The way to the phone: the Java shell puts window.JHNative into this page only (never into the site's pages).
// Every call is answered through window.__jhn(id, ok, value). In a plain browser (tests) a small stand-in answers.
const N = window.JHNative;
export const inApp = !!N;
if (N && /[?&]behind=1/.test(location.search)) window.__behind = true;           // while the app is closed (Behind.java)
let seq = 0;
const wait = new Map();
const heard = new Map();

window.__jhn = (id, ok, value) => {
  const w = wait.get(id);
  if (!w) return;
  wait.delete(id);
  ok ? w.yes(value) : w.no(new Error(typeof value === 'string' ? value : 'failed'));
};
// Things the phone says by itself: back button, an address that opened the app, safe areas, an update that is ready.
window.__jhsay = (name, value) => { for (const f of heard.get(name) || []) { try { f(value); } catch (e) { console.error(e); } } };
export function on(name, f) {
  if (!heard.has(name)) heard.set(name, new Set());
  heard.get(name).add(f);
  return () => heard.get(name).delete(f);
}

const LS = 'jhkey:';
const standIn = {
  info: async () => ({ version: 'browser', code: 0, sdk: 0, device: 'browser' }),
  keyGet: async ({ name }) => localStorage.getItem(LS + name) || '',
  keySet: async ({ name, value }) => { value ? localStorage.setItem(LS + name, value) : localStorage.removeItem(LS + name); return true; },
  post: async ({ url, method, headers, body }) => {
    const r = await fetch('/_jh/x', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ url, method, headers, body }) });
    return r.json();
  },
  buzz: async () => true,
  site: async (a) => { (window.__opened = window.__opened || []).push(a); return true; },
  tab: async (a) => { (window.__opened = window.__opened || []).push(a); return true; },
  share: async (a) => { (window.__shared = window.__shared || []).push({ text: a.text, bytes: (a.image || '').length }); return true; },
  save: async () => true,
  alerts: async () => true,
  notify: async () => 'granted',
  ready: async () => true,
  turn: async () => true,
  update: async () => null,
};
export function native(method, args = {}) {
  if (!N) return standIn[method] ? standIn[method](args) : Promise.reject(new Error('not in the app'));
  const id = ++seq;
  return new Promise((yes, no) => {
    wait.set(id, { yes, no });
    N.call(id, method, JSON.stringify(args));
  });
}
export const buzz = (kind = 'tick') => { native('buzz', { kind }).catch(() => {}); };
