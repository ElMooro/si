// What goes wrong on his phone is noted for repair: the screen, the step and the message. Nothing he typed, no figures of his.
// Sent to his own feed engine, readable by the system alone, gone after three weeks (aws/lambdas/justhodl-community op_trace).
export const at = { tab: '' };
let rows = [], sent = 0, t = 0, seen = new Map(), out = null;
export const carry = (f) => { out = f; };
const clean = (s) => String(s == null ? '' : s).replace(/https?:\/\/[^\s)]*\?[^\s)]*/g, (u) => u.split('?')[0]).replace(/[\w.+-]+@[\w-]+\.[\w.]+/g, 'mail').replace(/eyJ[\w.-]{20,}/g, 'token').slice(0, 380);
export function note(kind, what) {
  const w = clean(what), k = kind + w.slice(0, 80), n = (seen.get(k) || 0) + 1; seen.set(k, n);
  if (n > 3 || sent > 60) return;                       // the same stumble again and again says nothing new
  rows.push({ at: new Date().toISOString(), kind, where: at.tab, what: w }); sent++;
  clearTimeout(t); t = setTimeout(send, 5000);
}
async function send() { if (!rows.length || !out) return; const l = rows.splice(0, 20); try { await out(l); } catch (e) { if (rows.length < 40) rows.unshift(...l); } }
window.addEventListener('error', (e) => note('error', e.error ? e.error.stack || e.error.message : e.message));
window.addEventListener('unhandledrejection', (e) => note('promise', e.reason && (e.reason.stack || e.reason.message || e.reason)));
// Long stops of the screen: where, and how long.
try { new PerformanceObserver((l) => { for (const e of l.getEntries()) if (e.duration > 400) note('stuck', Math.round(e.duration / 100) * 100 + ' ms'); }).observe({ entryTypes: ['longtask'] }); } catch (e) { /* not on this phone */ }
