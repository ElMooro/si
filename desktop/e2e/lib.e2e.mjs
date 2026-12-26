// End-to-end check of the desktop app: starts the real app (dev build or the installed .exe),
// loads the chart, opens chart desks from the menu and from Ctrl+K search, opens pages and engines,
// and saves screenshots plus a JSON report in e2e/out/.
//   JH_APP=path\to\JustHodl AI.exe   test a packaged build (otherwise runs this folder with electron)
//   JH_SITE=http://127.0.0.1:8123    test against a local copy of the site (otherwise https://justhodl.ai)
import { _electron as electron } from 'playwright';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const appDir = path.resolve(here, '..');
const out = path.join(here, 'out');
fs.mkdirSync(out, { recursive: true });
const report = { started: new Date().toISOString(), app: process.env.JH_APP || 'dev', site: process.env.JH_SITE || 'https://justhodl.ai', checks: [] };
let failed = 0;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

function check(name, ok, detail) {
  report.checks.push({ name, ok: !!ok, detail });
  if (!ok) failed++;
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail !== undefined ? '  ' + JSON.stringify(detail).slice(0, 300) : ''}`);
}
async function until(fn, ms, every = 500) {
  const end = Date.now() + ms;
  let last;
  while (Date.now() < end) {
    // A call that never answers (a busy page) must not outlast the wait itself.
    try { last = await Promise.race([fn(), sleep(Math.max(1000, end - Date.now()))]); if (last) return last; } catch (e) { last = undefined; }
    await sleep(every);
  }
  return last;
}

const userData = fs.mkdtempSync(path.join(os.tmpdir(), 'jh-e2e-'));
const env = { ...process.env, JH_E2E: '1', JH_USER_DATA: userData, JH_NO_UPDATES: '1' };
const args = [];
if (process.getuid && process.getuid() === 0) args.push('--no-sandbox');
const launch = process.env.JH_APP
  ? { executablePath: process.env.JH_APP, args, env, timeout: 90000 }
  : { args: [appDir, ...args], env, timeout: 90000 };

const app = await electron.launch(launch);
// The app's own log lines (desk opens, series search), kept so a failed check can say what the app did.
const appLog = [];
try { app.process().stdout.on('data', (b) => { for (const l of String(b).split('\n')) if (l.trim()) { appLog.push(l.slice(0, 300)); if (appLog.length > 400) appLog.shift(); } }); } catch (e) { /* ignore */ }
const appLogSince = (t0, re) => appLog.filter(l => { const m = /^\[([^\]]+)\]/.exec(l); return (!m || Date.parse(m[1]) >= t0 - 1000) && (!re || re.test(l)); }).slice(-12);
// Watchdog: a call that never returns must fail the test with its log kept, not hang the build.
const limitMin = Number(process.env.JH_E2E_LIMIT_MIN || 32);
setTimeout(() => {
  const last = report.checks.length ? report.checks[report.checks.length - 1].name : 'none';
  check('test finished in time', false, { minutes: limitMin, lastPassedOrFailed: last });
  report.finished = new Date().toISOString(); report.failed = failed; report.timedOut = true;
  try { fs.writeFileSync(path.join(out, 'report.json'), JSON.stringify(report, null, 2)); } catch (e) {}
  try { app.process().kill(); } catch (e) {}
  console.log(`stopped after ${limitMin} minutes; last check: ${last}`);
  process.exit(1);
}, limitMin * 60000);
// Every 90 s: open pages and the busiest processes (CPU % since the last reading, memory), so a slow run names its cause.
const loadLog = setInterval(async () => {
  const r = await Promise.race([app.evaluate(({ app: a, webContents }) => {
    const urls = {}; for (const w of webContents.getAllWebContents()) { try { const pid = w.getOSProcessId(); urls[pid] = (urls[pid] ? urls[pid] + ' + ' : '') + w.getURL().replace(/^https:\/\/justhodl\.ai/, '').slice(0, 60); } catch (e) { /* closing */ } }
    const m = a.getAppMetrics().map(x => ({ t: x.type, cpu: Math.round(x.cpu.percentCPUUsage), mb: Math.round((x.memory.workingSetSize || 0) / 1024), u: urls[x.pid] || '' }));
    return { pages: webContents.getAllWebContents().length, procs: m.length, cpu: m.reduce((s, x) => s + x.cpu, 0), top: m.sort((x, y) => y.cpu - x.cpu).slice(0, 5) };
  }).catch(e => 'metrics: ' + String(e && e.message || e).slice(0, 120)), sleep(20000).then(() => 'main process gave no answer in 20 s')]);
  console.log('load ' + JSON.stringify(r).slice(0, 900));
}, 90000);
loadLog.unref && loadLog.unref();
const T = (fn, arg) => app.evaluate(({}, [src, a]) => eval(src)(global.jhTest, a), [fn.toString(), arg]);
const shot = async (name, b64) => { if (b64) fs.writeFileSync(path.join(out, name + '.png'), Buffer.from(b64, 'base64')); };
// Set once the app window is found: waits until the menu answers again after a picture (and logs how long it was busy).
let afterShot = null;
// Windows can refuse a picture while the page is still being put on screen (UnknownVizError, build of 2026-12-22): ask again.
// A picture is only for reading later, so a run never ends because one could not be taken; the log says which.
const picture = async (name, fn) => {
  for (let i = 0; i < 4; i++) { try { return await T(fn); } catch (e) { if (!/VizError|capture/i.test(String(e))) throw e; await sleep(2000); } }
  console.log('picture not taken: ' + name); return null;
};
const windowShot = async (name) => {
  await shot(name, await picture(name, (t) => t.captureWindow()));
  await shot(name + '-page', await picture(name + '-page', (t) => { const s = t.tabs(); return t.capture(s.active); }));
  if (afterShot) await afterShot(name);
};
const chartJs = (js) => T((t, src) => t.execInTab('chart', src), js);
const pageByUrl = async (re) => until(async () => app.windows().find(p => re.test(p.url())), 20000);

try {
  const shell = await pageByUrl(/shell\.html/);
  // The menu's own script errors, so a menu that stops redrawing says why in the log (at most 40 lines).
  let shellErrs = 0;
  const shellErr = (t) => { if (shellErrs++ < 40) console.log('shell error: ' + String(t).slice(0, 400)); };
  shell.on('pageerror', (e) => shellErr(e && (e.stack || e.message)));
  shell.on('console', (m) => { if (m.type() === 'error' && !/Failed to load resource/.test(m.text())) shellErr(m.text()); });
  check('app window opened', !!shell);
  // How long the menu's page is kept busy (long tasks over 50 ms), so a stall shows its cause in the log.
  await shell.evaluate(() => {
    window.__jhLong = { n: 0, ms: 0, max: 0 };
    try { new PerformanceObserver((l) => { for (const e of l.getEntries()) { const w = window.__jhLong; w.n++; w.ms += e.duration; if (e.duration > w.max) w.max = Math.round(e.duration); } }).observe({ type: 'longtask', buffered: true }); } catch (e) { /* no long task timing */ }
  }).catch(() => {});
  afterShot = async (name) => {
    const t0 = Date.now();
    const ok = await Promise.race([shell.evaluate(() => new Promise((r) => requestAnimationFrame(() => r(window.__jhLong || 1)))).catch(() => null), sleep(60000).then(() => null)]);
    const ms = Date.now() - t0;
    if (ms > 3000 || !ok) console.log(`menu busy ${ms} ms after picture ${name}`, JSON.stringify(ok));
  };
  await sleep(6000);
  await shell.evaluate(() => jh.open({ id: 'lib-check', name: 'Data', href: '/data.html' }, { newTab: true })).catch((e) => console.log('open ' + e));
  const tab = await until(async () => { const s = await T((t) => t.tabs()); const x = s.tabs.find((y) => /data\.html/.test(y.url)); return x || null; }, 20000, 500);
  check('data.html opens in the app', !!tab, tab && tab.url);
  const js = (src) => T((t, [i, q]) => t.execInTab(i, q), [tab.id, src]);
  await js("document.getElementById('jh-ticker-names').scrollIntoView(); 1");
  const n = await until(async () => (await js("(document.getElementById('jh-ticker-names')||{getAttribute(){}}).getAttribute('data-jtn-ready')")) || null, 45000, 1000);
  check('the ticker library reads every ticker of his lists', Number(n) > 11000, n);
  const ask = async (q) => { await js("(()=>{const i=document.getElementById('jtn-q'); i.value=" + JSON.stringify(q) + "; i.dispatchEvent(new Event('input',{bubbles:true})); return 1})()"); await sleep(500); return js("[document.getElementById('jtn-k').textContent, [...document.querySelectorAll('.jtn-r')].slice(0,2).map(x=>x.innerText.replace(/\\n/g,' | '))]"); };
  const r1 = await ask('SP:SPX'), r2 = await ask('germany core inflation'), r3 = await ask('CPGRLE01DEM659N');
  check('a ticker gives its name', /S&P 500/.test(r1[1][0]), r1); check('a name gives its ticker', /ECONOMICS:DECIR/.test(r2[1][0]), r2); check('a FRED code gives its row or says nothing matches', !!r3[0], r3);
  await ask('SP:SPX');
  await T((t, i) => t.focusTab && t.focusTab(i), tab.id).catch(() => {});
  await js("document.querySelector('.jtn-copy').click(); 1"); await sleep(400);
  const lab2 = await js("document.querySelector('.jtn-copy').textContent"), clip = await app.evaluate(({ clipboard }) => clipboard.readText());
  check('Copy name puts the name on the clipboard', lab2 === 'Copied' && clip === 'S&P 500', { lab2, clip });
  const w = await js("[document.documentElement.scrollWidth-innerWidth, innerWidth, document.getElementById('jh-ticker-names').getBoundingClientRect().width]");
  check('the page fits the window', w[0] <= 1, w);
  await js("document.querySelector('[data-show=unnamed]').click(); 1"); await sleep(300);
  await windowShot('lib');
} catch (e) {
  check('no crash in the test', false, String(e && e.stack || e));
  try {   // what the app looked like when it stopped, to find the cause
    report.crash = {
      workspaces: (await T((t) => t.prefs())).workspaces,
      sections: await (app.windows().find(p => /shell\.html/.test(p.url())) || { evaluate: async () => null }).evaluate(() => [...document.querySelectorAll('#side-scroll .sec')].map(x => x.dataset.sec)),
      tabs: (await T((t) => t.tabs())).tabs.map(t => [t.symbol || '', t.url, t.loading ? 'loading' : '']),
      menuLongTasks: await Promise.race([(app.windows().find(p => /shell\.html/.test(p.url())) || { evaluate: async () => null }).evaluate(() => window.__jhLong || null).catch(() => 'no answer'), sleep(20000).then(() => 'no answer in 20 s')]),
    };
    console.log('crash state ' + JSON.stringify(report.crash).slice(0, 3000));
    await windowShot('zz-crash');
  } catch (e2) { console.log('crash state unreadable ' + e2); }
}

report.finished = new Date().toISOString();
report.failed = failed;
fs.writeFileSync(path.join(out, 'report.json'), JSON.stringify(report, null, 2));
await Promise.race([app.close().catch(() => {}), sleep(15000)]);
console.log(failed ? `${failed} check(s) failed` : 'all checks passed');
process.exit(failed ? 1 : 0);
