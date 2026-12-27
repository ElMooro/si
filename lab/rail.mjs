// the left bar in the real app at laptop sizes: first places, and over an order he made earlier
import { _electron as electron } from 'playwright'; import fs from 'node:fs'; import os from 'node:os'; import path from 'node:path';
const out = 'e2e/out-assistant'; fs.mkdirSync(out, { recursive: true }); const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
for (const [name, order] of [['first', null], ['his', { order: ['go', 'home', 'heatmaps', 'strategies', '_watch', '_fav', 'calendar', 'news', 'scanner', 'analysis', 't-buy', 't-curves', 't-famous', 't-model', 't-assist', 'desks', 'pages', 'engines'], ts: Date.UTC(2026, 11, 25) }]]) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'jh-rail-')); if (order) fs.writeFileSync(path.join(dir, 'settings.json'), JSON.stringify({ iconOrder: order }));
  const app = await electron.launch({ args: ['.'], env: { ...process.env, JH_E2E: '1', JH_USER_DATA: dir, JH_NO_UPDATES: '1' }, timeout: 90000 }); let shell; for (let i = 0; i < 60 && !(shell = app.windows().find((p) => /shell\.html/.test(p.url()))); i++) await sleep(500);
  await sleep(15000);
  for (const [w, h] of [[1366, 728], [1280, 650]]) {
    await app.evaluate(({ BrowserWindow }, s) => { const b = BrowserWindow.getAllWindows().find((x) => /shell/.test(x.webContents.getURL())); if (b.isMaximized()) b.unmaximize(); b.setBounds({ x: 0, y: 0, width: s[0], height: s[1] }); }, [w, h]); await sleep(2500);
    const r = await shell.evaluate(() => { const s = document.getElementById('side-scroll').getBoundingClientRect(); return { inner: innerHeight, bottom: Math.round(s.bottom), icons: [...document.querySelectorAll('#quick-items > *')].slice(0, 18).map((e) => [e.dataset.icon, Math.round(e.getBoundingClientRect().bottom)]) }; });
    console.log(name, w, h, JSON.stringify(r)); fs.appendFileSync(out + '/log.txt', `${name} ${w}x${h} ${JSON.stringify(r)}\n`);
    try { const b = await app.evaluate(() => global.jhTest.captureWindow()); fs.writeFileSync(`${out}/rail-${name}-${h}.png`, Buffer.from(b, 'base64')); } catch (e) { fs.appendFileSync(out + '/log.txt', 'no picture ' + e.message + '\n'); }
  }
  await app.close().catch(() => {});
}
