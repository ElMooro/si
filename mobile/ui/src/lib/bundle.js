// A newer set of screens, kept on the phone by the screens themselves (lib/renew.js) and started by boot.js.
// It counts only when it is signed with the app's own key, the one Android checked when the app was installed: KEY is the
// public half, as it stands in the released app's certificate (test/renew.test.mjs holds it against what is published).
export const KEY = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEArmh9jyxR5+PS5Wiz15ThbFrUNgdZdmR2tWhGzop1ewqRnmtGmEtFzMWM4eVK2I7PEfKvm1w+HBQTV7MRnSLYi9v3DyqqkPu0dcFKphuU6YahObUOoNXpVBvcRnHryE5XfvDLCGWQIsAh8Id4i1h4S1tIIZBXjmAD6EgQo+ITGwieblZh8hocrNcxXInaIm/KBwJq6KgqmWagvMxPUGXBfTxuxOBew3dtzGnQJIotpgsZki6JC0X/yhM0jxXNnvfOGHmw81n9BpU2nxd99KG9cYGgsOsDKFlWFVjt7pPOOLKOHm3UX9wt2aC46+CKFgbaMtfxhgrLwPM5bhGU9WhaeQIDAQAB';
const raw = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
export async function signed(bytes, sig, key = KEY) {
  const k = await crypto.subtle.importKey('spki', raw(key), { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['verify']);
  return crypto.subtle.verify('RSASSA-PKCS1-v1_5', k, raw(sig.replace(/\s/g, '')), bytes);
}
const base = () => new Promise((yes, no) => { const q = indexedDB.open('jh-screens', 1); q.onupgradeneeded = () => q.result.createObjectStore('b'); q.onsuccess = () => yes(q.result); q.onerror = () => no(q.error); });
const step = async (mode, f) => { const d = await base(); try { return await new Promise((yes, no) => { const t = d.transaction('b', mode), q = f(t.objectStore('b')); t.oncomplete = () => yes(q.result); t.onerror = t.onabort = () => no(t.error); }); } finally { d.close(); } };
export const kept = () => step('readonly', (s) => s.get('next'));
export const keep = (v) => step('readwrite', (s) => s.put(v, 'next'));
export const drop = () => step('readwrite', (s) => s.delete('next'));
// How often this one was started without coming up; two are enough to leave it alone.
export const tries = (v) => { try { const t = JSON.parse(localStorage.getItem('jh-try') || '{}'); return t.v === v ? t.n : 0; } catch (e) { return 0; } };
export const tried = (v, n) => { try { localStorage.setItem('jh-try', JSON.stringify({ v, n })); } catch (e) { /* full: it is tried again */ } };
