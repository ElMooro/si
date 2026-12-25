// The first thing that runs. If the phone holds newer screens than these, signed by us, they are started instead; if they do
// not come up twice, these stay. lib/renew.js fetches them while the app is open.
import { drop, kept, signed, tried, tries } from './lib/bundle.js';

const add = (tag, o) => new Promise((yes, no) => { const e = document.createElement(tag); Object.assign(e, o, { onload: yes, onerror: no }); document.head.appendChild(e); });
const own = () => { add('link', { rel: 'stylesheet', href: 'app.css' }); return add('script', { src: 'app.js' }); };
const file = (b64, type) => URL.createObjectURL(new Blob([Uint8Array.from(atob(b64), (c) => c.charCodeAt(0))], { type }));
async function newer() {
  const n = await Promise.race([kept(), new Promise((yes) => setTimeout(yes, 1500))]);
  if (!n) return false;
  if (!(n.v > +__UI_VERSION__) || tries(n.v) >= 2 || !(await signed(n.bytes, n.sig))) { await drop(); return false; }
  const all = JSON.parse(new TextDecoder().decode(n.bytes)), css = new TextDecoder().decode(Uint8Array.from(atob(all['app.css']), (c) => c.charCodeAt(0)));
  tried(n.v, tries(n.v) + 1);
  const look = css.replace(/url\(["']?(?:\.\/)?([\w.-]+\.woff2)["']?\)/g, (m, f) => (all[f] ? `url(${file(all[f], 'font/woff2')})` : m));
  await add('link', { rel: 'stylesheet', href: URL.createObjectURL(new Blob([look], { type: 'text/css' })) });
  await add('script', { src: file(all['app.js'], 'text/javascript') });
  setTimeout(() => { if (!window.__jhup) { tried(n.v, 2); location.reload(); } }, 5000);
  return true;
}
newer().catch(() => false).then((ok) => { if (!ok && !window.__jhup) own(); });
