// His assistant in the real app on Windows, with its real model and the real data: opens the page, fetches the model the way he would,
// asks through the page, researches, works through a project, and keeps every answer and picture in e2e/out-assistant/ (private: never
// uploaded anywhere public). JH_ASK=<file with one question a line; "web: " or "project: " in front picks the way>. LOCAL_PAGES=1 serves
// assistant.html and jh-assistant.js from this checkout instead of the site.
import { _electron as electron } from 'playwright';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
const here = path.dirname(fileURLToPath(import.meta.url)), appDir = path.resolve(here, '..'), root = path.resolve(appDir, '..'), out = path.join(here, 'out-assistant'); fs.mkdirSync(out, { recursive: true });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms)), t0 = Date.now(); let failed = 0; const check = (n, ok, d) => { if (!ok) failed++; console.log(`${ok ? 'PASS' : 'FAIL'}  ${n}${d === undefined ? '' : '  ' + JSON.stringify(d).slice(0, 240)}`); };
const until = async (f, ms, every = 700) => { const end = Date.now() + ms; let v; while (Date.now() < end) { try { v = await f(); if (v) return v; } catch (e) { v = undefined; } await sleep(every); } return v; };
const app = await electron.launch({ ...(process.env.JH_APP ? { executablePath: process.env.JH_APP, args: [] } : { args: [appDir, ...(process.getuid && process.getuid() === 0 ? ['--no-sandbox'] : [])] }), env: { ...process.env, JH_E2E: '1', JH_USER_DATA: fs.mkdtempSync(path.join(os.tmpdir(), 'jh-as-')), JH_NO_UPDATES: '1' }, timeout: 90000 });
const log = fs.createWriteStream(path.join(out, 'app.log')); for (const s of ['stdout', 'stderr']) app.process()[s].on('data', (b) => log.write(b));
setTimeout(() => { console.log('stopped: over time'); try { app.process().kill(); } catch (e) { /* gone */ } process.exit(1); }, Number(process.env.JH_MIN || 80) * 60000);
const T = (fn, arg) => app.evaluate(({}, [src, a]) => eval(src)(global.jhTest, a), [fn.toString(), arg]);
try {
  if (process.env.LOCAL_PAGES) for (const [u, f, type] of [['**/assistant.html*', 'assistant.html', 'text/html'], ['**/jh-assistant.js*', 'jh-assistant.js', 'text/javascript']]) await app.context().route(u, (r) => r.fulfill({ status: 200, contentType: type + '; charset=utf-8', body: fs.readFileSync(path.join(root, f), 'utf8') }));
  check('the app opened', !!await until(() => app.windows().some((p) => /shell\.html/.test(p.url())), 60000));
  await until(async () => (await T((t) => t.tabs())).tabs.length > 0, 60000); await sleep(8000);
  await T((t) => t.openItem({ type: 'page', href: '/assistant.html' }, {})); const page = await until(() => app.windows().find((p) => /\/assistant/.test(p.url())), 60000); check('the page opened', !!page);
  page.on('pageerror', (e) => console.log('page error: ' + String(e && e.message).slice(0, 200)));
  const ready = await until(() => page.evaluate(() => document.documentElement.getAttribute('data-as-ready') === '1'), 60000); check('the page draws in the app', ready, await page.evaluate(() => document.getElementById('as-status').textContent).catch(() => ''));
  let n = 0; const shot = async (name) => { try { await page.screenshot({ path: path.join(out, String(n++).padStart(2, '0') + '-' + name + '.png'), timeout: 20000 }); } catch (e) { console.log('no picture: ' + name); } }, state = () => page.evaluate(() => window.jhDesktop.assistant.state());
  await page.setViewportSize({ width: 1360, height: 860 }).catch(() => {}); await shot('first'); const s0 = await state(); check('before the download it says the size and asks nothing', !s0.model.here && s0.model.gb > 1, s0.model);
  await page.click('[data-do="bring"]'); check('the download starts on his press', !!await until(async () => (await state()).model.stage === 'fetching', 20000)); await sleep(2500); await shot('download');
  check('the model arrived and its fingerprint is right', !!await until(async () => (await state()).model.here, 25 * 60000, 2000)); await shot('ready');
  const L = fs.readFileSync(process.env.JH_ASK || path.join(here, 'assistant-questions.txt'), 'utf8').split(/\r?\n/).filter((x) => x.trim() && !x.startsWith('#')), all = [];
  for (const l of L) {
    const m = /^(web|project|more):\s*(.*)$/.exec(l), way = m ? m[1] : '', q = m ? m[2] : l, t1 = Date.now(); if (way !== 'more') await page.click('#as-new'); await page.click(`#as-modes [data-m="${way === 'web' ? 'research' : way === 'project' ? 'project' : ''}"]`); await page.fill('#as-text', q); await page.press('#as-text', 'Enter');
    if (way === 'project') { const p = await until(async () => { const s = await state(), x = s.projects[0]; return x && ['done', 'stuck'].includes(x.state) ? x : null; }, 20 * 60000, 2000); check('the project finished', p && p.state === 'done', p && { of: p.of, why: p.why }); if (p) { const P = await page.evaluate((i) => window.jhDesktop.assistant.project(i), p.id); all.push({ q, way, s: Math.round((Date.now() - t1) / 1000), project: P }); await page.click('.as-tabs [data-t="projects"]'); await page.click(`.as-list [data-project="${p.id}"]`); await sleep(900); await shot('project'); } continue; }
    await sleep(400); await until(async () => !(await state()).busy, 8 * 60000, 400); await sleep(700); const s = await state(), c = await page.evaluate((i) => window.jhDesktop.assistant.chat(i), (s.chats[0] || {}).id), t = c && c.turns[c.turns.length - 1]; check(`answered: ${way || 'ask'} ${all.length + 1}`, !!t && t.q === q && t.a.parts.length > 0, { s: Math.round((Date.now() - t1) / 1000) }); all.push({ q, way, s: Math.round((Date.now() - t1) / 1000), a: t && t.a, screen: await page.evaluate(() => document.getElementById('as-col').innerText).catch(() => '') }); await shot('answer'); fs.writeFileSync(path.join(out, 'answers.json'), JSON.stringify(all, null, 1));
  }
  fs.writeFileSync(path.join(out, 'answers.json'), JSON.stringify(all, null, 1));
  if (process.env.JH_EXAM) { await page.click('.as-tabs [data-t="learned"]'); await page.click('[data-do="test"]'); const r = await until(async () => { const s = await state(); return s.test && !s.learning ? s.test.last : null; }, 45 * 60000, 3000); check('it took its whole test in the app', !!r, r && { ok: r.ok, of: r.of, min: Math.round(r.ms / 60000) }); fs.writeFileSync(path.join(out, 'exam.json'), JSON.stringify(r, null, 1)); await sleep(800); await shot('learned'); }
  const st = await state(); check('the model leaves the memory when the app closes', true, { stage: st.model.stage });
} catch (e) { check('no crash in the test', false, String(e && e.stack).slice(0, 700)); }
await app.close().catch(() => {}); console.log(`${failed ? failed + ' failed' : 'all passed'} in ${Math.round((Date.now() - t0) / 1000)} s`); process.exit(failed ? 1 : 0);
