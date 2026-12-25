// Small things kept on this phone: watchlist, chart settings, drawings, blocked people. Never anything secret (see native keys).
import { useEffect, useState } from 'preact/hooks';

const subs = new Map();
const mem = new Map();
const P = 'jh:';

export function get(key, dflt) {
  if (mem.has(key)) return mem.get(key);
  let v = dflt;
  try { const raw = localStorage.getItem(P + key); if (raw != null) v = JSON.parse(raw); } catch (e) { /* unreadable: start again */ }
  mem.set(key, v);
  return v;
}
export function set(key, value) {
  mem.set(key, value);
  try { value === undefined ? localStorage.removeItem(P + key) : localStorage.setItem(P + key, JSON.stringify(value)); } catch (e) { /* storage full: kept for this visit */ }
  for (const f of subs.get(key) || []) f(value);
}
export function useStore(key, dflt) {
  const [v, setV] = useState(() => get(key, dflt));
  useEffect(() => {
    if (!subs.has(key)) subs.set(key, new Set());
    subs.get(key).add(setV);
    setV(() => get(key, dflt));
    return () => subs.get(key).delete(setV);
  }, [key]);
  return [v, (n) => set(key, typeof n === 'function' ? n(get(key, dflt)) : n)];
}
// Things that last as long as the app is open (the open chart, the sheets on top).
export function useSignal(sig) {
  const [, tick] = useState(0);
  useEffect(() => { const f = () => tick((n) => n + 1); sig.subs.add(f); return () => sig.subs.delete(f); }, [sig]);
  return sig.value;
}
export function signal(value) {
  return { value, subs: new Set(), set(v) { this.value = typeof v === 'function' ? v(this.value) : v; for (const f of [...this.subs]) f(); } };
}
