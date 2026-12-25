// A page of the system, inside the app; anything else on the web in the phone's own browser tab.
import { native } from './native.js';
import { get, set as keep } from './store.js';
import { openChart } from '../chart.jsx';

export function openPage(href, title) {
  if (!href) return;
  const u = new URL(href, 'https://justhodl.ai/');
  if (u.protocol !== 'https:') return;
  const s = u.searchParams.get('symbol') || u.searchParams.get('t');
  if (u.hostname === 'justhodl.ai' && /^\/chart(\.html)?$/.test(u.pathname) && s) { openChart(s); return; }
  if (u.hostname === 'justhodl.ai') { keep('pages', [[u.pathname + u.hash, title || ''], ...get('pages', []).filter((p) => p[0] !== u.pathname + u.hash)].slice(0, 6)); native('site', { url: u.href, title: String(title || '').split(':')[0] }); } else native('tab', { url: u.href });
}
