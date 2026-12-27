// pictures of the page with invented answers (no private data)
import { chromium } from 'playwright'; import fs from 'node:fs'; const OUT = process.argv[2];
const F = JSON.parse(fs.readFileSync('lab/shots.json')), b = await chromium.launch(), R = (f, t) => (r) => r.fulfill({ status: 200, contentType: t, body: fs.readFileSync(f) });
for (const [w, h, tagn] of [[1360, 860, 'wide'], [420, 860, 'phone']]) for (const v of F.views) {
  const c = await b.newContext({ viewport: { width: w, height: h } }), p = await c.newPage(); p.on('pageerror', (e) => console.log(v.name, 'ERR', e.message));
  await p.route('**/*', (r) => r.fulfill({ status: 200, contentType: 'text/javascript', body: '' })); await p.route('https://justhodl.ai/assistant.html*', R('assistant.html', 'text/html')); await p.route('**/jh-assistant.js*', R('jh-assistant.js', 'text/javascript'));
  await p.addInitScript((x) => { const S = x.state, say = (v) => async () => v; window.jhDesktop = { openPage() {}, openChart() {}, assistant: { state: say(S), on(f) { window.tell = f; }, ask: () => (x.busy ? new Promise(() => {}) : Promise.resolve({ chat: 'c', n: 0, a: x.answer })), chat: say({ id: 'c', title: x.q, turns: [{ q: x.q, a: x.answer }] }), project: say(x.project), thumb: say(true) } }; }, { ...F, ...v, state: { ...F.state, ...(v.state || {}) } });
  await p.goto('https://justhodl.ai/assistant.html' + (v.hash || '')); await p.waitForTimeout(400); if (v.ask) { await p.fill('#as-text', F.q); await p.press('#as-text', 'Enter'); await p.waitForTimeout(300); } if (v.tell) { for (const t of v.tell) await p.evaluate((y) => window.tell(y), t); } if (v.click) for (const s of v.click) { await p.click(s).catch((e) => console.log('click', s, e.message.slice(0, 80))); await p.waitForTimeout(150); }
  await p.waitForTimeout(200); await p.screenshot({ path: `${OUT}/${tagn}-${v.name}.png` }); console.log(tagn, v.name, await p.evaluate(() => document.documentElement.scrollWidth > innerWidth ? 'TOO WIDE ' + document.documentElement.scrollWidth : 'fits')); await c.close();
}
await b.close();
